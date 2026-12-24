//! Forward marks: the price of a candidate's token at fixed times after it, and what it paid
//! out in the end.
//!
//! A group that is a candidate for any detector gets one set of five marks on its bought
//! token. Four are due at fixed times after the group closed and are read off the engine's own
//! book at that moment; what cannot be read then is never filled in from later data. The fifth
//! waits for the market's resolution, which comes from the websocket or, because that message
//! is missed while the process is down or once the market has left the universe, from an hourly
//! poll of the Data API ([Action::PollResolutions]). The first of the two wins.

use std::collections::{BTreeMap, BTreeSet};

use chrono::TimeDelta;
use marcasite::{
    data::ResolutionStatus,
    types::{ConditionId, TokenId},
    ws::MarketResolvedEvent,
};
use pm_core::{
    book::OrderBook,
    invariant,
    invariant::InvariantViolation,
    market::{MarketTokens, OutcomeOrder},
    units::{Price, UtcMicros},
};
use rust_decimal::Decimal;
use uuid::Uuid;

use super::{Engine, Timer, delta};
use crate::{
    action::{
        Action, Horizon, Mark, MarkResult, MarkStatus, Record, RegistryHint, ResolvedBy,
        SubjectKind,
    },
    detect::measure::price_of,
    event::{ResolutionRow, RestoredMarket, RestoredMarks},
};

/// Longest time between two events for the books to count as watched throughout. Ticks come
/// every 100 ms, so anything longer means the process was stopped or the machine asleep.
const MAX_SILENCE: TimeDelta = TimeDelta::seconds(5);

/// What a share of each outcome paid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Payouts {
    yes: Price,
    no: Price,
    source: ResolvedBy,
}

impl Payouts {
    /// The payouts of a resolved row, `None` if they are not two shares of one dollar (give or
    /// take the rounding of each to a micro-dollar).
    fn from_micros(payouts: &[i64], order: OutcomeOrder) -> Option<(Price, Price)> {
        let &[first, second] = payouts else {
            return None;
        };
        let price = |micros: i64| Price::new(Decimal::new(micros, 6)).ok();
        let (yes, no) = order.yes_no([price(first)?, price(second)?]);
        let short = (Decimal::ONE - yes.value() - no.value()).abs();
        (short <= Decimal::new(1, 6)).then_some((yes, no))
    }
}

/// A market whose resolution something waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Awaiting {
    tokens: MarketTokens,
    order: Option<OutcomeOrder>,
    /// The resolution marks to take; none if only the resolution itself is wanted.
    marks: BTreeSet<Uuid>,
}

/// Marks not taken yet, and resolutions.
#[derive(Debug, Default)]
pub(super) struct Marks {
    /// Every mark not taken yet.
    pending: BTreeMap<Uuid, Mark>,
    /// The markets still to be polled. One can outlive its market's place in the universe.
    awaiting: BTreeMap<ConditionId, Awaiting>,
    /// Markets whose websocket message has been acted on: every connection carries a copy.
    announced: BTreeSet<ConditionId>,
    /// Resolutions stored in this run.
    known: BTreeMap<ConditionId, Payouts>,
    next_poll_at: Option<UtcMicros>,
}

impl Engine {
    /// The marks not taken yet.
    pub fn pending_marks(&self) -> impl Iterator<Item = &Mark> {
        self.marks.pending.values()
    }

    /// Schedules the marks of candidate group `seq`, which closed at `closed_at`.
    pub(super) fn schedule_marks(
        &mut self,
        (seq, group_id): (u64, Uuid),
        condition: &ConditionId,
        token: &TokenId,
        closed_at: UtcMicros,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        for horizon in Horizon::ALL {
            let mark = Mark {
                mark_id: self.ids.id(&format!("mark.{}", horizon.as_str()), seq, now),
                subject_kind: SubjectKind::Group,
                subject_id: group_id,
                condition_id: condition.clone(),
                token_id: token.clone(),
                horizon,
                anchor_at: closed_at,
                due_at: horizon.after().map(|after| closed_at + after),
            };
            invariant!(
                !self.marks.pending.contains_key(&mark.mark_id),
                Err(InvariantViolation("a mark is scheduled once"))
            );
            actions.push(Action::Persist(Record::MarkScheduled(mark.clone())));
            let market = self.markets.get(condition);
            let outcomes = market.map(|m| (m.info.tokens.clone(), m.outcome_order));
            self.watch_mark(mark, outcomes, now, actions)?;
        }
        Ok(())
    }

    /// Takes over the marks an earlier run left pending. Those due since then were missed: the
    /// process was down.
    pub(super) fn on_marks_restored(
        &mut self,
        RestoredMarks { marks, markets }: RestoredMarks,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let markets: BTreeMap<ConditionId, RestoredMarket> = markets
            .into_iter()
            .map(|market| (market.condition_id.clone(), market))
            .collect();
        for mark in marks {
            if self.marks.pending.contains_key(&mark.mark_id) {
                self.counters.add("marks_restored", "duplicate", 1);
                continue;
            }
            if mark.due_at.is_some_and(|due| due <= now) {
                self.counters.add("marks_restored", "overdue", 1);
                let missed = MarkResult::missed(MarkStatus::Untrusted);
                self.store_mark(mark.mark_id, missed, now, actions);
                continue;
            }
            let outcomes = markets
                .get(&mark.condition_id)
                .filter(|m| m.tokens.yes == mark.token_id || m.tokens.no == mark.token_id)
                .map(|m| (m.tokens.clone(), m.outcome_order));
            if mark.due_at.is_none() && outcomes.is_none() {
                // It stays pending in the database, for a run that finds its market there.
                tracing::warn!(mark = %mark.mark_id, condition = %mark.condition_id, "a resolution mark's market is not in the database");
                self.counters.add("marks_restored", "unknown_market", 1);
                continue;
            }
            self.counters.add("marks_restored", "pending", 1);
            self.watch_mark(mark, outcomes, now, actions)?;
        }
        Ok(())
    }

    /// Starts waiting for the time or the resolution `mark` is due at. `outcomes` are its
    /// market's tokens and their order.
    fn watch_mark(
        &mut self,
        mark: Mark,
        outcomes: Option<(MarketTokens, Option<OutcomeOrder>)>,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let mark_id = mark.mark_id;
        if let Some(due) = mark.due_at {
            self.marks.pending.insert(mark_id, mark);
            self.schedule(due, Timer::Mark { mark_id });
            return Ok(());
        }
        let Some((tokens, order)) = outcomes else {
            return Err(InvariantViolation("a marked market's tokens are known"));
        };
        invariant!(
            mark.token_id == tokens.yes || mark.token_id == tokens.no,
            Err(InvariantViolation(
                "a mark is on one of its market's two tokens"
            ))
        );
        let condition = mark.condition_id.clone();
        self.marks.pending.insert(mark_id, mark);
        let awaiting = self.marks.awaiting.entry(condition.clone());
        awaiting
            .or_insert_with(|| Awaiting {
                tokens,
                order,
                marks: BTreeSet::new(),
            })
            .marks
            .insert(mark_id);
        // The market can still print after it has resolved.
        if let Some(payouts) = self.marks.known.get(&condition).copied() {
            self.settle(&condition, payouts, now, actions)?;
        }
        Ok(())
    }

    /// The time of `mark_id` has come: reads the token's book.
    pub(super) fn take_mark(&mut self, mark_id: Uuid, now: UtcMicros, actions: &mut Vec<Action>) {
        let Some(mark) = self.marks.pending.remove(&mark_id) else {
            return;
        };
        let result = match self.books.get(&mark.token_id) {
            // Until the registry has reported, no market is tracked: that says nothing about
            // this one.
            None if self.registry_seen => MarkResult::missed(MarkStatus::Unsubscribed),
            Some(book) if book.is_trusted() && !self.silent => match book.current() {
                Some(version) => read_book(&version.book),
                None => MarkResult::missed(MarkStatus::Untrusted),
            },
            _ => MarkResult::missed(MarkStatus::Untrusted),
        };
        self.store_mark(mark_id, result, now, actions);
    }

    fn store_mark(
        &mut self,
        mark_id: Uuid,
        result: MarkResult,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) {
        self.counters.add("marks", result.status.as_str(), 1);
        actions.push(Action::Persist(Record::MarkTaken {
            mark_id,
            taken_at: now,
            result,
        }));
    }

    /// Whether nothing arrived for so long before `now` that the books may be out of date.
    pub(super) fn was_silent(&self, now: UtcMicros) -> bool {
        self.now.is_some_and(|before| now - before > MAX_SILENCE)
    }

    /// A market resolved, according to the websocket. Every connection carries the message, for
    /// every market.
    pub(super) fn on_resolved(
        &mut self,
        resolved: &MarketResolvedEvent,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let condition = &resolved.market;
        let tracked = self.markets.get(condition);
        let awaited = self.marks.awaiting.get(condition);
        let outcomes = tracked
            .map(|m| (m.info.tokens.clone(), m.outcome_order))
            .or_else(|| awaited.map(|a| (a.tokens.clone(), a.order)));
        let Some((tokens, order)) = outcomes else {
            self.counters
                .add("ws_untracked_market", "market_resolved", 1);
            return Ok(());
        };
        let tracked = tracked.is_some();
        if !self.marks.announced.insert(condition.clone()) {
            self.counters.add("ws_duplicate", "market_resolved", 1);
            return Ok(());
        }
        // An exchange time from the future must not hold the market in its grace period.
        let at = resolved.timestamp_millis().map_or(now, |at| at.min(now));
        if tracked {
            actions.push(Action::RegistryHint(RegistryHint::Resolved {
                condition_id: condition.clone(),
                at,
            }));
        }
        let (yes, no) = if resolved.winning_asset_id == tokens.yes {
            (Price::ONE, Price::ZERO)
        } else if resolved.winning_asset_id == tokens.no {
            (Price::ZERO, Price::ONE)
        } else {
            // No single winner, as in a split: the poll has the payouts.
            self.counters.add("resolutions", "no_winner", 1);
            if !self.marks.known.contains_key(condition) {
                let marks = BTreeSet::new();
                self.marks
                    .awaiting
                    .entry(condition.clone())
                    .or_insert(Awaiting {
                        tokens,
                        order,
                        marks,
                    });
            }
            return Ok(());
        };
        let source = ResolvedBy::Websocket;
        self.resolve(condition, Payouts { yes, no, source }, at, now, actions)
    }

    /// One answer to a poll of the markets something waits for.
    pub(super) fn on_resolutions(
        &mut self,
        rows: Vec<ResolutionRow>,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        for row in rows {
            let Some(awaiting) = self.marks.awaiting.get(&row.condition_id) else {
                // The websocket was first, or it was not asked for.
                self.counters.add("resolutions", "not_awaited", 1);
                continue;
            };
            if row.status != ResolutionStatus::Resolved {
                self.counters.add("resolutions", "unresolved", 1);
                continue;
            }
            let payouts = awaiting
                .order
                .and_then(|order| Payouts::from_micros(&row.payouts, order));
            let Some((yes, no)) = payouts else {
                tracing::warn!(condition = %row.condition_id, payouts = ?row.payouts, order = ?awaiting.order, "resolved with unusable payouts");
                self.counters.add("resolutions", "unusable", 1);
                continue;
            };
            let source = ResolvedBy::DataApi;
            let at = row.resolved_at.map_or(now, |at| at.min(now));
            self.resolve(
                &row.condition_id,
                Payouts { yes, no, source },
                at,
                now,
                actions,
            )?;
        }
        Ok(())
    }

    /// Stores a market's resolution, if it is the first word of it, and takes the marks that
    /// waited for it.
    fn resolve(
        &mut self,
        condition: &ConditionId,
        payouts: Payouts,
        resolved_at: UtcMicros,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        if self.marks.known.contains_key(condition) {
            self.counters.add("resolutions", "known", 1);
            return Ok(());
        }
        let tracked = self.markets.get(condition).map(|m| &m.info.tokens);
        let awaited = self.marks.awaiting.get(condition).map(|a| &a.tokens);
        let Some(tokens) = tracked.or(awaited) else {
            return Err(InvariantViolation("a resolved market's tokens are known"));
        };
        let winning_token = if payouts.yes == Price::ONE {
            Some(tokens.yes.clone())
        } else if payouts.no == Price::ONE {
            Some(tokens.no.clone())
        } else {
            None
        };
        actions.push(Action::Persist(Record::Resolution {
            condition_id: condition.clone(),
            winning_token,
            payout_yes: payouts.yes,
            payout_no: payouts.no,
            resolved_at,
            source: payouts.source,
        }));
        self.marks.known.insert(condition.clone(), payouts);
        self.settle(condition, payouts, now, actions)
    }

    /// Takes the marks that waited for `condition` to resolve.
    fn settle(
        &mut self,
        condition: &ConditionId,
        payouts: Payouts,
        now: UtcMicros,
        actions: &mut Vec<Action>,
    ) -> Result<(), InvariantViolation> {
        let Some(awaiting) = self.marks.awaiting.remove(condition) else {
            return Ok(());
        };
        for mark_id in awaiting.marks {
            let Some(mark) = self.marks.pending.remove(&mark_id) else {
                return Err(InvariantViolation("an awaited mark is pending"));
            };
            let payout = if mark.token_id == awaiting.tokens.yes {
                payouts.yes
            } else {
                payouts.no
            };
            let result = MarkResult {
                payout: Some(payout),
                source: Some(payouts.source),
                ..MarkResult::missed(MarkStatus::Ok)
            };
            self.store_mark(mark_id, result, now, actions);
        }
        Ok(())
    }

    /// Asks about every market something waits for, once per `resolution_poll_interval`.
    pub(super) fn poll_resolutions(&mut self, now: UtcMicros, actions: &mut Vec<Action>) {
        if self.marks.awaiting.is_empty() || self.marks.next_poll_at.is_some_and(|at| now < at) {
            return;
        }
        self.marks.next_poll_at = Some(now + delta(self.config.resolution_poll_interval));
        actions.push(Action::PollResolutions {
            conditions: self.marks.awaiting.keys().cloned().collect(),
        });
    }
}

/// A mark read off a trusted book.
fn read_book(book: &OrderBook) -> MarkResult {
    let mid = book.mid().map(Price::rounded);
    let status = if mid.is_some() {
        MarkStatus::Ok
    } else {
        MarkStatus::OneSided
    };
    MarkResult {
        mid,
        best_bid: price_of(book.best_bid()),
        best_ask: price_of(book.best_ask()),
        ..MarkResult::missed(status)
    }
}
