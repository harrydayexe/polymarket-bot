//! Groups of prints on their way to a Tier 1 decision.
//!
//! 1. A print opens a group: the books, trust and volume from before it are captured at once
//!    ([Capture]). Waiting until the group closes would be too late: a long sweep outlives the
//!    ring of book versions.
//! 2. Every print that joins schedules `CloseGroups` a window later. Timers fire before the
//!    event that reveals the time is applied, so the books are then exactly those at the
//!    closing time.
//! 3. A closed group whose bought token has a version stamped at or after its last trade is
//!    measured. Otherwise it is parked until such a version is applied, or until `PostBook`
//!    fires and it is measured on the current book (`no_post_update`).
//! 4. A measured group is stored with one evaluation per detector. If any detector makes it a
//!    candidate, its two books are stored too and its marks scheduled ([super::marks]).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::TimeDelta;
use marcasite::types::{ConditionId, TokenId};
use pm_core::{
    invariant,
    invariant::InvariantViolation,
    normalize::{Grouper, GrouperConfig, NormalisedPrint, PrintGroup},
    units::{Usd, UtcMicros},
};

use super::{Engine, Timer, books::BookVersion, delta};
use crate::{
    action::{Action, BookSnapshot, Record, SnapshotPurpose},
    detect::{GroupContext, MeasureConfig, Tier1Eval, evaluate, measure},
};

/// What stood before a group's first trade, captured when it opened.
#[derive(Debug, Clone)]
pub struct Capture {
    pub condition_id: ConditionId,
    pub bought_token: TokenId,
    pub sibling_token: TokenId,
    /// The earliest exchange time of the group's prints so far.
    pub first_exchange_ts: UtcMicros,
    /// The bought token's book.
    pub before: Option<BookVersion>,
    /// The other token's book: C4 measures on it if the side turns out to be wrong (D4).
    pub sibling_before: Option<BookVersion>,
    /// Whether the bought token's book was trusted when the group opened, and events have kept
    /// coming since.
    pub trusted: bool,
    /// The bought token's [trust epoch](super::books::TokenBook::trust_epoch) then.
    pub trust_epoch: u64,
    /// The market's volume over the window ending just before the first trade, and whether
    /// that window is complete; `None` if the trade is too old to look it up.
    pub baseline: Option<(Usd, bool)>,
}

/// A closed group waiting for a book update.
#[derive(Debug)]
struct Parked {
    group: PrintGroup,
    capture: Capture,
}

/// The groups not measured yet.
#[derive(Debug)]
pub(super) struct Groups {
    grouper: Grouper,
    /// By [PrintGroup::seq], one for each group open in the grouper.
    open: BTreeMap<u64, Capture>,
    /// By [PrintGroup::seq].
    parked: BTreeMap<u64, Parked>,
    /// The parked groups of each bought token.
    parked_on: HashMap<TokenId, BTreeSet<u64>>,
}

impl Groups {
    pub fn new(config: GrouperConfig) -> Result<Self, InvariantViolation> {
        Ok(Self {
            grouper: Grouper::new(config)?,
            open: BTreeMap::new(),
            parked: BTreeMap::new(),
            parked_on: HashMap::new(),
        })
    }

    /// Drops the groups of a market no longer tracked. Returns how many there were.
    pub fn forget(&mut self, condition: &ConditionId) -> usize {
        self.grouper.forget(condition);
        let before = self.open.len() + self.parked.len();
        self.open.retain(|_, c| c.condition_id != *condition);
        self.parked
            .retain(|_, p| p.capture.condition_id != *condition);
        let parked = &self.parked;
        self.parked_on.retain(|_, seqs| {
            seqs.retain(|seq| parked.contains_key(seq));
            !seqs.is_empty()
        });
        before - self.open.len() - self.parked.len()
    }

    /// The books may have missed something since these groups opened: none is trusted.
    pub fn distrust(&mut self) {
        let parked = self.parked.values_mut().map(|p| &mut p.capture);
        for capture in self.open.values_mut().chain(parked) {
            capture.trusted = false;
        }
    }

    /// Drops every group. Returns how many there were.
    pub fn clear(&mut self) -> usize {
        self.grouper.flush();
        let dropped = self.open.len() + self.parked.len();
        self.open.clear();
        self.parked.clear();
        self.parked_on.clear();
        dropped
    }

    fn park(&mut self, group: PrintGroup, capture: Capture) {
        self.parked_on
            .entry(group.bought_token.clone())
            .or_default()
            .insert(group.seq);
        self.parked.insert(group.seq, Parked { group, capture });
    }

    fn unpark(&mut self, seq: u64) -> Option<Parked> {
        let parked = self.parked.remove(&seq)?;
        let token = &parked.group.bought_token;
        if let Some(seqs) = self.parked_on.get_mut(token) {
            seqs.remove(&seq);
            if seqs.is_empty() {
                self.parked_on.remove(token);
            }
        }
        Some(parked)
    }
}

impl Engine {
    /// The captures of the groups still open, by group sequence number.
    pub fn open_groups(&self) -> &BTreeMap<u64, Capture> {
        &self.groups.open
    }

    /// Adds a live print to its group, capturing what stood before it if it opens one.
    pub(super) fn group_print(
        &mut self,
        print: &NormalisedPrint,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let pushed = self.groups.grouper.push(print.clone());
        // The timers due by now have closed these already.
        for group in pushed.closed {
            self.on_group_closed(group, now, actions)?;
        }
        let Some(joined) = pushed.joined else {
            self.counters.add("trades_cross_token_duplicate", "", 1);
            return Ok(());
        };
        if joined.opened {
            let capture = self.capture(print, now)?;
            self.groups.open.insert(joined.seq, capture);
        } else {
            self.extend_back(joined.seq, print.exchange_ts, now)?;
        }
        invariant!(
            self.groups.open.len() == self.groups.grouper.open_groups(),
            Err(InvariantViolation("every open group has its capture"))
        );
        self.schedule(now + delta(self.config.group_window), Timer::CloseGroups);
        Ok(())
    }

    /// What stands before `print`, which opens a group at `now`.
    fn capture(
        &self,
        print: &NormalisedPrint,
        now: UtcMicros,
    ) -> Result<Capture, InvariantViolation> {
        let Some(market) = self.markets.get(&print.condition_id) else {
            return Err(InvariantViolation(
                "a print is grouped only for a tracked market",
            ));
        };
        let tokens = &market.info.tokens;
        let sibling = if print.bought_token == tokens.yes {
            &tokens.no
        } else {
            &tokens.yes
        };
        invariant!(
            print.bought_token != *sibling,
            Err(InvariantViolation("a market's two tokens differ"))
        );
        let first = print.exchange_ts;
        let book = self.books.get(&print.bought_token);
        Ok(Capture {
            condition_id: print.condition_id.clone(),
            bought_token: print.bought_token.clone(),
            sibling_token: sibling.clone(),
            first_exchange_ts: first,
            before: self.book_before(&print.bought_token, first),
            sibling_before: self.book_before(sibling, first),
            trusted: book.is_some_and(|b| b.is_trusted()),
            trust_epoch: book.map_or(0, |b| b.trust_epoch()),
            baseline: self.baseline(&print.condition_id, first, now)?,
        })
    }

    /// A print stamped `at` joined open group `seq`. If that is earlier than the group's first
    /// (it joined by its transaction), what stood before the group is looked up again; a book
    /// stays as it was if the ring holds nothing older.
    fn extend_back(
        &mut self,
        seq: u64,
        at: UtcMicros,
        now: UtcMicros,
    ) -> Result<(), InvariantViolation> {
        let Some(capture) = self.groups.open.get(&seq) else {
            return Err(InvariantViolation("a print joins a captured group"));
        };
        if at >= capture.first_exchange_ts {
            return Ok(());
        }
        let before = self.book_before(&capture.bought_token, at);
        let sibling_before = self.book_before(&capture.sibling_token, at);
        let baseline = self.baseline(&capture.condition_id, at, now)?;
        if let Some(capture) = self.groups.open.get_mut(&seq) {
            capture.first_exchange_ts = at;
            capture.before = before.or(capture.before.take());
            capture.sibling_before = sibling_before.or(capture.sibling_before.take());
            capture.baseline = baseline;
        }
        Ok(())
    }

    fn book_before(&self, token: &TokenId, at: UtcMicros) -> Option<BookVersion> {
        self.books.get(token)?.version_before(at).cloned()
    }

    /// The market's volume over the window ending just before a trade stamped `first`: the
    /// volume includes trades stamped exactly at the time asked for. `None` if that is further
    /// back than the volume keeps prints for, which it would refuse with an error.
    fn baseline(
        &self,
        condition: &ConditionId,
        first: UtcMicros,
        now: UtcMicros,
    ) -> Result<Option<(Usd, bool)>, InvariantViolation> {
        let at = first.checked_sub_signed(TimeDelta::microseconds(1));
        let oldest = now.checked_sub_signed(delta(self.config.volume_slack));
        let Some(at) = at.filter(|at| oldest.is_none_or(|oldest| *at >= oldest)) else {
            return Ok(None);
        };
        let Some(volume) = self.volumes.get(condition) else {
            return Err(InvariantViolation("every tracked market has a volume"));
        };
        volume.total(at).map(Some)
    }

    /// Closes the groups quiet for a window at `now`.
    pub(super) fn close_groups(
        &mut self,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        for group in self.groups.grouper.advance(now) {
            self.on_group_closed(group, now, actions)?;
        }
        Ok(())
    }

    /// Measures a group that just closed, or parks it until its bought token has a book from
    /// after its last trade.
    fn on_group_closed(
        &mut self,
        group: PrintGroup,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let Some(capture) = self.groups.open.remove(&group.seq) else {
            return Err(InvariantViolation("every closed group was captured"));
        };
        if self.has_post_book(&group) {
            return self.on_measurable(group, capture, false, now, actions);
        }
        let (seq, due) = (
            group.seq,
            group.closed_at + delta(self.config.post_book_wait),
        );
        self.groups.park(group, capture);
        self.schedule(due, Timer::PostBook { seq });
        Ok(())
    }

    fn has_post_book(&self, group: &PrintGroup) -> bool {
        self.books
            .get(&group.bought_token)
            .is_some_and(|book| book.has_version_since(group.last_exchange_ts()))
    }

    /// `token`'s book has just changed: measures the groups that were waiting for it.
    pub(super) fn measure_parked(
        &mut self,
        token: &TokenId,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let Some(seqs) = self.groups.parked_on.get(token) else {
            return Ok(());
        };
        let ready: Vec<u64> = seqs
            .iter()
            .copied()
            .filter(|seq| {
                self.groups
                    .parked
                    .get(seq)
                    .is_some_and(|parked| self.has_post_book(&parked.group))
            })
            .collect();
        for seq in ready {
            if let Some(Parked { group, capture }) = self.groups.unpark(seq) {
                self.on_measurable(group, capture, false, now, actions)?;
            }
        }
        Ok(())
    }

    /// Group `seq` has waited long enough: measures it on the current book, if it still waits.
    pub(super) fn post_book_due(
        &mut self,
        seq: u64,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        match self.groups.unpark(seq) {
            Some(Parked { group, capture }) => {
                self.on_measurable(group, capture, true, now, actions)
            }
            None => Ok(()),
        }
    }

    /// Measures a group on the current book, evaluates it with every detector and stores the
    /// result.
    fn on_measurable(
        &mut self,
        group: PrintGroup,
        capture: Capture,
        no_post_update: bool,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let Some(market) = self.markets.get(&group.condition_id) else {
            return Err(InvariantViolation(
                "a removed market's groups were dropped with it",
            ));
        };
        let book = self.books.get(&group.bought_token);
        let stale_print = capture.baseline.is_none();
        let trusted = capture.trusted
            && !stale_print
            && book.is_some_and(|b| b.is_trusted() && b.trust_epoch() == capture.trust_epoch);
        let (vol24h, vol_window_complete) = capture.baseline.unwrap_or((Usd::ZERO, false));
        let context = GroupContext {
            before: capture.before,
            after: book.and_then(|b| b.current()).cloned(),
            trusted,
            no_post_update,
            stale_print,
            vol24h,
            vol_window_complete,
        };
        let config = MeasureConfig {
            depth_cents: self.config.depth_cents,
        };
        let measurement = measure(&group, &context, &market.info, &config)?;
        let evals: Vec<(String, Tier1Eval)> = self
            .detectors
            .iter()
            .map(|d| (d.id.clone(), evaluate(&measurement, &d.tier1)))
            .collect();
        let candidate = evals.iter().any(|(_, eval)| eval.outcome.is_candidate());

        let snapshot = |kind: &str, purpose, version: &Option<BookVersion>| {
            let version = version.as_ref().filter(|_| candidate)?;
            let id = self.ids.id(kind, group.seq, now);
            Some(BookSnapshot::new(id, purpose, version))
        };
        let before = snapshot(
            "book_snapshot.before",
            SnapshotPurpose::GroupBefore,
            &context.before,
        );
        let after = snapshot(
            "book_snapshot.after",
            SnapshotPurpose::GroupAfter,
            &context.after,
        );
        invariant!(
            !candidate || (before.is_some() && after.is_some()),
            Err(InvariantViolation(
                "a candidate has books from before and after it"
            ))
        );
        let group_id = self.ids.id("print_group", group.seq, now);
        actions.push(Action::Persist(Record::PrintGroup {
            group_id,
            measurement: Box::new(measurement),
            before_snapshot_id: before.as_ref().map(|s| s.snapshot_id),
            after_snapshot_id: after.as_ref().map(|s| s.snapshot_id),
        }));
        for (detector_id, eval) in evals {
            self.counters.add("tier1_evals", eval.outcome.as_str(), 1);
            actions.push(Action::Persist(Record::Tier1Eval {
                group_id,
                detector_id,
                eval,
            }));
        }
        for snapshot in [before, after].into_iter().flatten() {
            actions.push(Action::Persist(Record::BookSnapshot(Box::new(snapshot))));
        }
        if candidate {
            self.schedule_marks(
                (group.seq, group_id),
                &group.condition_id,
                &group.bought_token,
                group.closed_at,
                now,
                actions,
            )?;
        }
        Ok(())
    }
}
