//! Forward marks and resolutions through [Engine::step].

use marcasite::{data::ResolutionStatus, types::TokenId};
use pm_core::{market::OutcomeOrder, test_util::t, units::Price};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use uuid::Uuid;

use super::tests::{Harness, metrics, persisted, slot};
use super::*;
use crate::{
    action::{Horizon, Mark, MarkResult, MarkStatus, ResolvedBy, SubjectKind},
    event::{ResolutionRow, RestoredMarket, RestoredMarks},
    test_support::{book, condition, live_market, no, trade, yes},
};

pub(crate) const MIN: i64 = 60_000;
pub(crate) const HOUR: i64 = 60 * MIN;
/// When the candidate trades; its group closes 270 ms later.
const T0: i64 = 30 * HOUR;
pub(crate) const CLOSED: i64 = T0 + 270;

/// A tick shortly before `at` and one at it, as the 100 ms ticker would send: a jump would read
/// as the process having been down.
pub(crate) fn tick(h: &mut Harness, at: i64) -> Vec<Action> {
    let mut actions = h.feed(at - 100, Event::Tick);
    actions.extend(h.feed(at, Event::Tick));
    actions
}

pub(crate) fn snapshot(h: &mut Harness, token: &TokenId, bid: &str, ask: Option<&str>, at: i64) {
    let asks: Vec<(&str, &str)> = ask
        .map(|p| vec![(p, "1000"), ("0.99", "1")])
        .unwrap_or_default();
    let book = book(token, &[(bid, "500")], &asks, at);
    h.feed(at, Event::WsBook { slot: slot(), book });
}

/// Trades that make a candidate of market 1's YES at [T0], if `size` is 1000. Returns what the
/// group's closing gave.
pub(crate) fn sweep(h: &mut Harness, size: &str) -> Vec<Action> {
    sweep_of(h, 1, &yes(1), size)
}

fn sweep_of(h: &mut Harness, n: u8, token: &TokenId, size: &str) -> Vec<Action> {
    snapshot(h, token, "0.19", Some("0.21"), T0 - 100);
    h.feed(
        T0 + 20,
        Event::WsTrade {
            slot: slot(),
            trade: trade(&condition(n), token, "BUY", "0.21", size, "0xa", T0),
        },
    );
    snapshot(h, token, "0.22", Some("0.24"), T0 + 25);
    h.feed(CLOSED, Event::Tick)
}

fn ready() -> Harness {
    ready_with(vec![live_market(1)])
}

fn ready_with(add: Vec<LiveMarket>) -> Harness {
    let mut h = Harness::new();
    track(&mut h, add, T0 - 2000);
    h
}

/// Tracks `add` from `at`, with its connection up a second later.
pub(crate) fn track(h: &mut Harness, add: Vec<LiveMarket>, at: i64) {
    let tokens: Vec<TokenId> = add
        .iter()
        .flat_map(|m| [m.info.tokens.yes.clone(), m.info.tokens.no.clone()])
        .collect();
    h.feed(
        at,
        Event::RegistryUpdate {
            add,
            remove: vec![],
            changed: vec![],
        },
    );
    h.up(at + 1000, &tokens);
}

fn scheduled(actions: &[Action]) -> Vec<&Mark> {
    persisted(actions)
        .into_iter()
        .filter_map(|r| match r {
            Record::MarkScheduled(mark) => Some(mark),
            _ => None,
        })
        .collect()
}

pub(crate) fn taken(actions: &[Action]) -> Vec<(Uuid, UtcMicros, &MarkResult)> {
    persisted(actions)
        .into_iter()
        .filter_map(|r| match r {
            Record::MarkTaken {
                mark_id,
                taken_at,
                result,
            } => Some((*mark_id, *taken_at, result)),
            _ => None,
        })
        .collect()
}

/// The statuses of the marks taken, most often one.
fn statuses(actions: &[Action]) -> Vec<MarkStatus> {
    taken(actions).iter().map(|(_, _, r)| r.status).collect()
}

fn price(p: Decimal) -> Option<Price> {
    Some(Price::new(p).unwrap())
}

fn polls(actions: &[Action]) -> Vec<Vec<ConditionId>> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::PollResolutions { conditions } => Some(conditions.clone()),
            _ => None,
        })
        .collect()
}

/// `(winner, payouts, source)` of the resolutions stored.
fn resolutions(actions: &[Action]) -> Vec<(Option<TokenId>, (Price, Price), ResolvedBy)> {
    persisted(actions)
        .into_iter()
        .filter_map(|r| match r {
            Record::Resolution {
                winning_token,
                payout_yes,
                payout_no,
                source,
                ..
            } => Some((winning_token.clone(), (*payout_yes, *payout_no), *source)),
            _ => None,
        })
        .collect()
}

fn ws_resolved(n: u8, winner: &str) -> Event {
    Event::WsMarketResolved {
        slot: slot(),
        resolved: Box::new(
            serde_json::from_value(json!({
                "id": "1",
                "market": condition(n),
                "assets_ids": [yes(n), no(n)],
                "winning_asset_id": winner,
                "winning_outcome": "Yes",
                "timestamp": T0.to_string(),
            }))
            .unwrap(),
        ),
    }
}

pub(crate) fn answer(n: u8, status: ResolutionStatus, payouts: &[i64]) -> Event {
    Event::Resolutions {
        rows: vec![ResolutionRow {
            condition_id: condition(n),
            status,
            payouts: payouts.to_vec(),
            resolved_at: Some(t(T0 + MIN)),
        }],
    }
}

fn remove(n: u8) -> Event {
    Event::RegistryUpdate {
        add: vec![],
        remove: vec![RemovedMarket {
            condition_id: condition(n),
            tokens: MarketTokens {
                yes: yes(n),
                no: no(n),
            },
        }],
        changed: vec![],
    }
}

#[test]
fn a_candidate_gets_five_marks_taken_in_order() {
    let mut h = ready();
    let actions = sweep(&mut h, "1000");
    let marks = scheduled(&actions);
    let dues: Vec<(Horizon, Option<UtcMicros>)> =
        marks.iter().map(|m| (m.horizon, m.due_at)).collect();
    assert_eq!(
        dues,
        [
            (Horizon::M15, Some(t(CLOSED + 15 * MIN))),
            (Horizon::H1, Some(t(CLOSED + HOUR))),
            (Horizon::H6, Some(t(CLOSED + 6 * HOUR))),
            (Horizon::H24, Some(t(CLOSED + 24 * HOUR))),
            (Horizon::Resolution, None),
        ]
    );
    let group = persisted(&actions)
        .into_iter()
        .find_map(|r| match r {
            Record::PrintGroup { group_id, .. } => Some(*group_id),
            _ => None,
        })
        .unwrap();
    for mark in &marks {
        assert_eq!(
            (mark.subject_kind, mark.subject_id),
            (SubjectKind::Group, group)
        );
        assert_eq!((&mark.token_id, mark.anchor_at), (&yes(1), t(CLOSED)));
    }
    let ids: Vec<Uuid> = marks.iter().map(|m| m.mark_id).collect();
    assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), 5);

    // Not a moment early, and then from the book of that moment.
    for (i, (minutes, bid, ask, mid)) in [
        (15, "0.24", "0.28", dec!(0.26)),
        (60, "0.30", "0.31", dec!(0.305)),
        (360, "0.35", "0.41", dec!(0.38)),
        (1440, "0.09", "0.11", dec!(0.1)),
    ]
    .into_iter()
    .enumerate()
    {
        let due = CLOSED + minutes * MIN;
        snapshot(&mut h, &yes(1), bid, Some(ask), due - 1000);
        assert!(taken(&h.feed(due - 1, Event::Tick)).is_empty());
        let actions = h.feed(due, Event::Tick);
        let marks = taken(&actions);
        let [(id, at, result)] = marks[..] else {
            panic!("one mark at {minutes} minutes, not {}", marks.len());
        };
        assert_eq!((id, at), (ids[i], t(due)));
        assert_eq!(result.status, MarkStatus::Ok);
        assert_eq!(result.mid, price(mid));
        assert_eq!(result.best_bid, price(bid.parse().unwrap()));
        assert_eq!(result.best_ask, price(ask.parse().unwrap()));
        assert_eq!((result.payout, result.source), (None, None));
    }
    let left: Vec<Horizon> = h.engine.pending_marks().map(|m| m.horizon).collect();
    assert_eq!(left, [Horizon::Resolution]);
}

#[test]
fn a_failed_group_gets_no_marks() {
    let mut h = ready();
    let actions = sweep(&mut h, "1");
    assert!(
        persisted(&actions)
            .iter()
            .any(|r| matches!(r, Record::PrintGroup { .. }))
    );
    assert!(scheduled(&actions).is_empty());
    assert_eq!(h.engine.pending_marks().count(), 0);
    assert!(polls(&actions).is_empty(), "and nothing to poll for");
}

#[test]
fn several_detectors_share_one_set_of_marks() {
    let mut other = super::tests::d1();
    other.id = "d2".into();
    let mut h = Harness::with_detectors(EngineConfig::default(), vec![super::tests::d1(), other]);
    h.add(T0 - 2000, &[1]);
    h.up(T0 - 1000, &[yes(1), no(1)]);
    assert_eq!(scheduled(&sweep(&mut h, "1000")).len(), 5);
}

#[test]
fn a_book_without_two_trusted_sides_gives_no_midpoint() {
    let mut h = ready();
    sweep(&mut h, "1000");
    // No asks at 15 minutes.
    let due = CLOSED + 15 * MIN;
    snapshot(&mut h, &yes(1), "0.24", None, due - 1000);
    let actions = h.feed(due, Event::Tick);
    let [(_, _, result)] = taken(&actions)[..] else {
        panic!("one mark");
    };
    assert_eq!(result.status, MarkStatus::OneSided);
    assert_eq!((result.mid, result.best_ask), (None, None));
    assert_eq!(result.best_bid, price(dec!(0.24)));
    // The connection is down at 1 hour, and back a moment later: too late.
    let due = CLOSED + HOUR;
    h.feed(due - 1000, Event::Tick);
    h.feed(
        due - 500,
        Event::ConnDown {
            slot: slot(),
            tokens: vec![yes(1), no(1)],
            reason: None,
        },
    );
    let actions = h.up(due, &[yes(1), no(1)]);
    assert_eq!(statuses(&actions), [MarkStatus::Untrusted]);
    let [(_, _, result)] = taken(&actions)[..] else {
        panic!("one mark");
    };
    assert_eq!(*result, MarkResult::missed(MarkStatus::Untrusted));
    snapshot(&mut h, &yes(1), "0.24", Some("0.26"), due + 100);
    assert!(taken(&tick(&mut h, due + 1000)).is_empty());
}

#[test]
fn marks_due_while_nothing_arrived_are_untrusted() {
    let mut h = ready();
    sweep(&mut h, "1000");
    let due = CLOSED + 15 * MIN;
    // The machine sleeps from a minute before the mark to a moment after it.
    h.feed(due - MIN, Event::Tick);
    let actions = h.feed(due + 10, Event::Tick);
    assert_eq!(statuses(&actions), [MarkStatus::Untrusted]);
    // The next one is fine.
    assert_eq!(
        statuses(&tick(&mut h, CLOSED + HOUR)),
        [MarkStatus::Ok],
        "the book is still trusted"
    );
}

#[test]
fn a_market_no_longer_tracked_is_unsubscribed() {
    let mut h = ready();
    sweep(&mut h, "1000");
    assert_eq!(
        statuses(&tick(&mut h, CLOSED + 15 * MIN)),
        [MarkStatus::Ok],
        "still tracked"
    );
    h.feed(CLOSED + 20 * MIN, remove(1));
    for hours in [1, 6, 24] {
        let actions = tick(&mut h, CLOSED + hours * HOUR);
        assert_eq!(statuses(&actions), [MarkStatus::Unsubscribed]);
    }
    let left: Vec<Horizon> = h.engine.pending_marks().map(|m| m.horizon).collect();
    assert_eq!(left, [Horizon::Resolution], "which the poll can still give");
    // It resolves, says the websocket, which sends the message for every market.
    let actions = h.feed(CLOSED + 25 * HOUR, ws_resolved(1, yes(1).as_ref()));
    assert_eq!(taken(&actions)[0].2.payout, Some(Price::ONE));
    assert!(
        !actions
            .iter()
            .any(|a| matches!(a, Action::RegistryHint(RegistryHint::Resolved { .. }))),
        "the registry no longer has it"
    );
    assert_eq!(h.engine.pending_marks().count(), 0);
}

#[test]
fn the_first_report_of_a_resolution_wins() {
    let mut h = ready();
    sweep(&mut h, "1000");
    let actions = h.feed(T0 + MIN, ws_resolved(1, yes(1).as_ref()));
    let source = ResolvedBy::Websocket;
    assert_eq!(
        resolutions(&actions),
        [(Some(yes(1)), (Price::ONE, Price::ZERO), source)]
    );
    let marks = taken(&actions);
    let [(_, at, result)] = marks[..] else {
        panic!("one resolution mark");
    };
    assert_eq!((result.status, at), (MarkStatus::Ok, t(T0 + MIN)));
    assert_eq!(
        (result.payout, result.source),
        (Some(Price::ONE), Some(source))
    );
    assert_eq!((result.mid, result.best_bid), (None, None));
    // The poll was already under way, and says otherwise.
    let late = h.feed(
        T0 + 2 * MIN,
        answer(1, ResolutionStatus::Resolved, &[0, 1_000_000]),
    );
    assert!(resolutions(&late).is_empty() && taken(&late).is_empty());

    // The other way round.
    let mut h = ready();
    sweep(&mut h, "1000");
    let actions = h.feed(
        T0 + MIN,
        answer(1, ResolutionStatus::Resolved, &[0, 1_000_000]),
    );
    let source = ResolvedBy::DataApi;
    assert_eq!(
        resolutions(&actions),
        [(Some(no(1)), (Price::ZERO, Price::ONE), source)]
    );
    assert_eq!(taken(&actions)[0].2.payout, Some(Price::ZERO));
    let late = h.feed(T0 + 2 * MIN, ws_resolved(1, yes(1).as_ref()));
    assert!(resolutions(&late).is_empty() && taken(&late).is_empty());
    assert!(
        late.iter()
            .any(|a| matches!(a, Action::RegistryHint(RegistryHint::Resolved { .. }))),
        "the registry still starts its grace period"
    );
}

#[test]
fn a_candidate_after_the_resolution_is_marked_at_once() {
    let mut h = ready();
    h.feed(T0 - 500, ws_resolved(1, no(1).as_ref()));
    let actions = sweep(&mut h, "1000");
    assert_eq!(scheduled(&actions).len(), 5);
    let marks = taken(&actions);
    let [(_, _, result)] = marks[..] else {
        panic!("the resolution mark");
    };
    assert_eq!(result.payout, Some(Price::ZERO));
    assert!(polls(&actions).is_empty());
}

#[test]
fn a_split_pays_half() {
    let mut h = ready();
    sweep(&mut h, "1000");
    // The websocket names no winner of the market; the poll settles it.
    let actions = h.feed(T0 + MIN, ws_resolved(1, ""));
    assert!(resolutions(&actions).is_empty() && taken(&actions).is_empty());
    let actions = h.feed(
        T0 + HOUR,
        answer(1, ResolutionStatus::Resolved, &[500_000, 500_000]),
    );
    let half = Price::new(dec!(0.5)).unwrap();
    assert_eq!(
        resolutions(&actions),
        [(None, (half, half), ResolvedBy::DataApi)]
    );
    let settled = taken(&actions);
    assert_eq!(settled.last().unwrap().2.payout, Some(half));
}

#[test]
fn payouts_follow_the_outcome_order_of_the_market() {
    // Market 1 lists Yes first and market 2 No first. Both answer [1, 0].
    let mut reversed = live_market(2);
    reversed.outcome_order = Some(OutcomeOrder::NoYes);
    for (n, winner, payout) in [(1, yes(1), Price::ONE), (2, no(2), Price::ZERO)] {
        let mut h = ready_with(vec![live_market(1), reversed.clone()]);
        assert_eq!(scheduled(&sweep_of(&mut h, n, &yes(n), "1000")).len(), 5);
        let paid = answer(n, ResolutionStatus::Resolved, &[1_000_000, 0]);
        let actions = h.feed(T0 + MIN, paid);
        assert_eq!(resolutions(&actions)[0].0, Some(winner), "market {n}");
        assert_eq!(taken(&actions)[0].2.payout, Some(payout), "market {n}");
    }
}

#[test]
fn unresolved_and_unusable_answers_leave_the_mark_pending() {
    let mut h = ready();
    sweep(&mut h, "1000");
    for (i, event) in [
        answer(1, ResolutionStatus::Proposed, &[]),
        answer(1, ResolutionStatus::Resolved, &[]),
        answer(1, ResolutionStatus::Resolved, &[1_000_000]),
        answer(1, ResolutionStatus::Resolved, &[1_000_000, 1_000_000]),
        answer(1, ResolutionStatus::Resolved, &[1_500_000, -500_000]),
        // Not asked for.
        answer(2, ResolutionStatus::Resolved, &[1_000_000, 0]),
    ]
    .into_iter()
    .enumerate()
    {
        let actions = h.feed(T0 + 1000 + i as i64, event);
        assert!(resolutions(&actions).is_empty() && taken(&actions).is_empty());
    }
    assert_eq!(h.engine.pending_marks().count(), 5);
    let counted = h.engine.finish();
    let by_kind = |kind: &str| {
        metrics(&counted, "resolutions")
            .iter()
            .find(|m| m.labels["kind"] == kind)
            .unwrap()
            .value
    };
    assert_eq!(by_kind("unresolved"), 1.0);
    assert_eq!(by_kind("unusable"), 4.0);
    assert_eq!(by_kind("not_awaited"), 1.0);
}

#[test]
fn markets_awaiting_a_resolution_are_polled_every_hour() {
    let mut h = ready();
    assert!(polls(&h.feed(T0 - 500, Event::Tick)).is_empty());
    let first = sweep(&mut h, "1000");
    assert_eq!(polls(&first), [vec![condition(1)]]);
    assert!(polls(&tick(&mut h, CLOSED + HOUR - 1)).is_empty());
    // Still once it has left the universe.
    h.feed(CLOSED + HOUR - 1, remove(1));
    assert_eq!(
        polls(&tick(&mut h, CLOSED + HOUR)),
        [vec![condition(1)]],
        "an hour later"
    );
    h.feed(
        CLOSED + HOUR + 10,
        answer(1, ResolutionStatus::Resolved, &[1_000_000, 0]),
    );
    assert!(polls(&tick(&mut h, CLOSED + 3 * HOUR)).is_empty(), "done");
}

#[test]
fn a_replay_repeats_the_marks() {
    let run = || {
        let mut h = ready();
        let mut actions = sweep(&mut h, "1000");
        snapshot(&mut h, &yes(1), "0.30", None, CLOSED + 10 * MIN);
        actions.extend(tick(&mut h, CLOSED + 15 * MIN));
        actions.extend(h.feed(CLOSED + 2 * HOUR, Event::Tick));
        actions.extend(h.feed(CLOSED + 2 * HOUR + 1, remove(1)));
        actions.extend(tick(&mut h, CLOSED + 6 * HOUR));
        actions.extend(h.feed(CLOSED + 7 * HOUR, ws_resolved(1, yes(1).as_ref())));
        actions
    };
    let (first, second) = (run(), run());
    assert_eq!(first, second);
    assert_eq!(
        statuses(&first),
        [
            MarkStatus::OneSided,
            MarkStatus::Untrusted,
            MarkStatus::Unsubscribed,
            MarkStatus::Ok,
        ]
    );
}

/// What a database would hold after `actions`: the marks scheduled and not taken.
fn left_pending(actions: &[Action], market: &LiveMarket) -> RestoredMarks {
    let done: Vec<Uuid> = taken(actions).iter().map(|(id, _, _)| *id).collect();
    RestoredMarks {
        marks: scheduled(actions)
            .into_iter()
            .filter(|mark| !done.contains(&mark.mark_id))
            .cloned()
            .collect(),
        markets: vec![RestoredMarket {
            condition_id: market.info.condition_id.clone(),
            tokens: market.info.tokens.clone(),
            outcome_order: market.outcome_order,
        }],
    }
}

/// Stopped at T + 30 min, started again at T + 2 h.
#[test]
fn a_restart_takes_over_the_pending_marks() {
    let mut first = ready();
    let mut actions = sweep(&mut first, "1000");
    actions.extend(tick(&mut first, CLOSED + 15 * MIN));
    actions.extend(first.feed(CLOSED + 30 * MIN, Event::Tick));
    let mut restored = left_pending(&actions, &live_market(1));
    assert_eq!(restored.marks.len(), 4);
    // One whose market is not known: left for another run.
    let mut stray = restored.marks[3].clone();
    stray.mark_id = Uuid::from_u128(1);
    stray.condition_id = condition(9);
    restored.marks.push(stray);

    let run = |events: &mut dyn FnMut(Envelope)| {
        let mut h = Harness::of_run("r-next", EngineConfig::default(), vec![super::tests::d1()]);
        let start = CLOSED + 2 * HOUR;
        let mut actions = Vec::new();
        let mut feed = |h: &mut Harness, at: i64, event: Event| {
            let envelope = h.engine.accept(Stamped::at(t(at), event));
            events(envelope.clone());
            actions.extend(h.engine.step(envelope).unwrap());
        };
        feed(&mut h, start, Event::MarksRestored(restored.clone()));
        feed(
            &mut h,
            start + 1000,
            Event::RegistryUpdate {
                add: vec![live_market(1)],
                remove: vec![],
                changed: vec![],
            },
        );
        let tokens = vec![yes(1), no(1)];
        let up = Event::ConnUp {
            slot: slot(),
            tokens,
            attempt: 1,
        };
        feed(&mut h, start + 2000, up);
        let due = CLOSED + 6 * HOUR;
        let book = book(&yes(1), &[("0.40", "1")], &[("0.44", "1")], due - 1000);
        feed(&mut h, due - 1000, Event::WsBook { slot: slot(), book });
        feed(&mut h, due, Event::Tick);
        let paid = answer(1, ResolutionStatus::Resolved, &[1_000_000, 0]);
        feed(&mut h, due + HOUR, paid);
        (actions, h)
    };
    let mut log = Vec::new();
    let (actions, h) = run(&mut |envelope| log.push(serde_json::to_string(&envelope).unwrap()));
    assert!(scheduled(&actions).is_empty(), "they are in the database");
    let results = taken(&actions);
    let ids: Vec<Uuid> = results.iter().map(|(id, _, _)| *id).collect();
    let [h1, h6, _, resolution, _] = &restored.marks[..] else {
        panic!("five marks");
    };
    assert_eq!(ids, [h1.mark_id, h6.mark_id, resolution.mark_id]);
    assert_eq!(
        (results[0].1, results[0].2.status),
        (t(CLOSED + 2 * HOUR), MarkStatus::Untrusted),
        "due while the process was down"
    );
    assert_eq!(
        (results[1].1, results[1].2.mid),
        (t(CLOSED + 6 * HOUR), price(dec!(0.42))),
        "on time"
    );
    assert_eq!(results[2].2.payout, Some(Price::ONE));
    assert_eq!(
        polls(&actions)[0],
        [condition(1)],
        "asked about right after the start"
    );
    let left: Vec<Horizon> = h.engine.pending_marks().map(|m| m.horizon).collect();
    assert_eq!(left, [Horizon::H24]);

    // A replay needs the log only.
    let mut replay = Harness::of_run("r-next", EngineConfig::default(), vec![super::tests::d1()]);
    let replayed: Vec<Action> = log
        .iter()
        .flat_map(|line| {
            let envelope: Envelope = serde_json::from_str(line).unwrap();
            replay.engine.step(envelope).unwrap()
        })
        .collect();
    assert_eq!(replayed, actions);
}
