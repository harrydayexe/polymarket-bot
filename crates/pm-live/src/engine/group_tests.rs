//! Groups of prints through [Engine::step]: capture, closing, measuring and what is stored.

use chrono::TimeDelta;
use marcasite::types::TokenId;
use pm_core::{
    normalize::{Outcome, TakerSide, TxHash},
    test_util::t,
    units::{Price, Shares, Usd},
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use super::tests::{Harness, d1, metrics, persisted, slot};
use super::*;
use crate::{
    action::{BookSnapshot, SnapshotPurpose},
    detect::{Measurement, MeasurementFlag, Tier1Outcome},
    event::BackfillPrint,
    test_support::{book, condition, no, price_change, trade, yes},
};

/// When the harness is ready: a complete day of volume ($10,000) and trusted books.
const T0: i64 = 30 * 3_600_000;

/// Market 1's YES book as in the plan's worked example, with a mirrored NO book.
fn ready() -> Harness {
    ready_with(vec![d1()])
}

fn ready_with(detectors: Vec<Detector>) -> Harness {
    let mut h = Harness::with_detectors(EngineConfig::default(), detectors);
    h.add(0, &[1]);
    let actions = h.up(T0 - 10_000, &[yes(1), no(1)]);
    let (from, until) = actions
        .iter()
        .find_map(|a| match a {
            Action::RequestBackfill { from, until, .. } => Some((*from, *until)),
            _ => None,
        })
        .expect("a backfill is requested");
    h.feed(
        T0 - 9000,
        Event::VolumeBackfill {
            condition: condition(1),
            prints: vec![BackfillPrint {
                token: yes(1),
                side: TakerSide::Buy,
                price: Price::new(dec!(0.5)).unwrap(),
                size: Shares::new(dec!(20000)).unwrap(),
                tx_hash: TxHash::new("0xold"),
                timestamp: t(T0 - 3_600_000),
            }],
            complete: true,
            from,
            until,
        },
    );
    books(&mut h, T0 - 1000);
    h
}

fn books(h: &mut Harness, at: i64) {
    let asks = [("0.21", "1000"), ("0.24", "1000"), ("0.26", "1000")];
    let bids = [("0.79", "1000"), ("0.76", "1000"), ("0.74", "1000")];
    for book in [
        book(&yes(1), &[("0.19", "500")], &asks, at),
        book(&no(1), &bids, &[("0.81", "500")], at),
    ] {
        h.feed(at + 5, Event::WsBook { slot: slot(), book });
    }
}

fn buy(h: &mut Harness, price: &str, size: &str, tx: &str, exchange: i64, at: i64) -> Vec<Action> {
    print(h, &yes(1), "BUY", (price, size), tx, (exchange, at))
}

fn print(
    h: &mut Harness,
    token: &TokenId,
    side: &str,
    (price, size): (&str, &str),
    tx: &str,
    (exchange, at): (i64, i64),
) -> Vec<Action> {
    h.feed(
        at,
        Event::WsTrade {
            slot: slot(),
            trade: trade(&condition(1), token, side, price, size, tx, exchange),
        },
    )
}

/// The YES book after a buy cleared its best ask: 0.22 bid, 0.24 offered.
fn swept(h: &mut Harness, exchange: i64, at: i64) -> Vec<Action> {
    h.feed(
        at,
        Event::WsPriceChange {
            slot: slot(),
            change: price_change(
                &[
                    (&yes(1), "0.21", "0", "SELL"),
                    (&yes(1), "0.22", "500", "BUY"),
                ],
                exchange,
            ),
        },
    )
}

/// The rows of one measured group.
struct Stored<'a> {
    group_id: Uuid,
    m: &'a Measurement,
    outcomes: Vec<(&'a str, Tier1Outcome)>,
    snapshots: Vec<&'a BookSnapshot>,
}

/// The one group stored by `actions`, with its evaluations and snapshots checked to belong to
/// it.
fn stored(actions: &[Action]) -> Stored<'_> {
    let records = persisted(actions);
    let groups: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Record::PrintGroup {
                group_id,
                measurement,
                before_snapshot_id,
                after_snapshot_id,
            } => Some((
                *group_id,
                measurement.as_ref(),
                [*before_snapshot_id, *after_snapshot_id],
            )),
            _ => None,
        })
        .collect();
    let [(group_id, m, ids)] = groups[..] else {
        panic!("expected one group, got {}", groups.len());
    };
    let outcomes = records
        .iter()
        .filter_map(|r| match r {
            Record::Tier1Eval {
                group_id: of,
                detector_id,
                eval,
            } => {
                assert_eq!(*of, group_id);
                Some((detector_id.as_str(), eval.outcome))
            }
            _ => None,
        })
        .collect();
    let snapshots: Vec<&BookSnapshot> = records
        .iter()
        .filter_map(|r| match r {
            Record::BookSnapshot(snapshot) => Some(snapshot.as_ref()),
            _ => None,
        })
        .collect();
    let taken: Vec<Uuid> = snapshots.iter().map(|s| s.snapshot_id).collect();
    assert_eq!(ids.into_iter().flatten().collect::<Vec<_>>(), taken);
    Stored {
        group_id,
        m,
        outcomes,
        snapshots,
    }
}

fn measurements(actions: &[Action]) -> Vec<&Measurement> {
    actions
        .iter()
        .filter_map(|action| match action {
            Action::Persist(Record::PrintGroup { measurement, .. }) => Some(&**measurement),
            _ => None,
        })
        .collect()
}

fn no_groups(actions: &[Action]) -> bool {
    !persisted(actions)
        .iter()
        .any(|r| matches!(r, Record::PrintGroup { .. } | Record::Tier1Eval { .. }))
}

fn price(p: Decimal) -> Option<Price> {
    Some(Price::new(p).unwrap())
}

#[test]
fn a_qualifying_buy_is_queued_with_its_books() {
    let mut h = ready();
    assert!(no_groups(&buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20)));
    assert!(no_groups(&swept(&mut h, T0 + 1, T0 + 25)));
    assert!(no_groups(&h.feed(T0 + 269, Event::Tick)), "still open");
    let actions = h.feed(T0 + 270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Queued)]);
    assert_eq!(group.group_id.get_version_num(), 7);
    assert_eq!(group.m.closed_at, t(T0 + 270));
    assert_eq!(group.m.notional, Usd::new(dec!(210)));
    assert_eq!(group.m.depth5c_before, Some(Usd::new(dec!(710))));
    assert_eq!(
        (group.m.mid_before, group.m.mid_after),
        (price(dec!(0.2)), price(dec!(0.23)))
    );
    assert_eq!(group.m.vol24h, Usd::new(dec!(10000)));
    assert!(group.m.vol_window_complete && group.m.trusted);
    assert!(group.m.flags.is_empty());

    let [before, after] = group.snapshots[..] else {
        panic!("a snapshot before and one after");
    };
    assert_eq!(before.purpose, SnapshotPurpose::GroupBefore);
    assert_eq!(after.purpose, SnapshotPurpose::GroupAfter);
    assert_eq!(
        (before.exchange_ts, before.recv_ts),
        (Some(t(T0 - 1000)), t(T0 - 995))
    );
    assert_eq!(before.asks.len(), 3);
    assert_eq!(before.asks[0].price, dec!(0.21), "best first");
    assert_eq!(after.exchange_ts, Some(t(T0 + 1)));
    assert_eq!(after.bids[0].price, dec!(0.22), "best first");
    assert_eq!(after.token_id, yes(1));
}

#[test]
fn a_price_change_before_its_trade_is_not_the_before_book() {
    let mut h = ready();
    swept(&mut h, T0, T0 + 10);
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    let actions = h.feed(T0 + 270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.mid_before, price(dec!(0.2)));
    assert_eq!(group.m.mid_after, price(dec!(0.23)));
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Queued)]);
}

#[test]
fn a_group_waits_for_the_update_after_its_trade() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    assert!(no_groups(&h.feed(T0 + 300, Event::Tick)), "parked");
    // An update from before the trade does not end the wait, nor does the other token's.
    let early = h.feed(
        T0 + 400,
        Event::WsPriceChange {
            slot: slot(),
            change: price_change(&[(&yes(1), "0.18", "5", "BUY")], T0 - 1),
        },
    );
    assert!(no_groups(&early));
    let sibling = h.feed(
        T0 + 450,
        Event::WsPriceChange {
            slot: slot(),
            change: price_change(&[(&no(1), "0.79", "0", "BUY")], T0 + 1),
        },
    );
    assert!(no_groups(&sibling));
    let actions = swept(&mut h, T0 + 1, T0 + 500);
    let group = stored(&actions);
    assert_eq!(group.m.mid_after, price(dec!(0.23)));
    assert!(!group.m.has_flag(MeasurementFlag::NoPostUpdate));
    assert_eq!(group.m.closed_at, t(T0 + 270));
    // The wait's timer finds nothing left to do.
    assert!(no_groups(&h.feed(T0 + 3000, Event::Tick)));
}

#[test]
fn a_snapshot_ends_the_wait_too() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    h.feed(T0 + 300, Event::Tick);
    let after = book(&yes(1), &[("0.22", "500")], &[("0.24", "1000")], T0 + 2);
    let actions = h.feed(
        T0 + 600,
        Event::WsBook {
            slot: slot(),
            book: after,
        },
    );
    assert_eq!(stored(&actions).m.mid_after, price(dec!(0.23)));
}

#[test]
fn without_an_update_the_current_book_is_used_after_two_seconds() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    assert!(no_groups(&h.feed(T0 + 270, Event::Tick)));
    assert!(no_groups(&h.feed(T0 + 2269, Event::Tick)));
    let actions = h.feed(T0 + 2270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.flags, [MeasurementFlag::NoPostUpdate]);
    assert_eq!(group.m.mid_after, group.m.mid_before);
    assert_eq!(group.m.impact_logit, Some(0.0));
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Failed)]);
}

#[test]
fn both_waits_end_in_one_quiet_stretch() {
    // Nothing arrives from the trade until long after both timers are due.
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    let actions = h.feed(T0 + 60_000, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.closed_at, t(T0 + 270));
    assert_eq!(group.m.flags, [MeasurementFlag::NoPostUpdate]);
}

#[test]
fn the_event_that_reveals_the_closing_time_does_not_change_the_measured_book() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    swept(&mut h, T0 + 1, T0 + 25);
    let late = h.feed(
        T0 + 400,
        Event::WsPriceChange {
            slot: slot(),
            change: price_change(&[(&yes(1), "0.24", "0", "SELL")], T0 + 380),
        },
    );
    assert_eq!(stored(&late).m.mid_after, price(dec!(0.23)));
}

#[test]
fn a_long_sweep_keeps_the_book_from_its_opening() {
    let mut h = ready();
    for i in 0..40 {
        let at = T0 + i * 200;
        // One transaction's worth of prints at the best ask, the book refilled each time.
        assert!(no_groups(&buy(&mut h, "0.21", "50", "0xa", at, at + 20)));
        let size = (900 - i).to_string();
        let change = price_change(&[(&yes(1), "0.21", &size, "SELL")], at + 1);
        h.feed(
            at + 25,
            Event::WsPriceChange {
                slot: slot(),
                change,
            },
        );
    }
    let first = t(T0);
    let ring = h.engine.book(&yes(1)).unwrap();
    assert!(ring.version_before(first).is_none(), "out of the ring");
    let actions = h.feed(T0 + 39 * 200 + 300, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.n_prints, 40);
    assert_eq!(group.m.first_exchange_ts, first);
    assert_eq!(
        group.m.depth5c_before,
        Some(Usd::new(dec!(710))),
        "1000 at the best ask, as before the first print"
    );
    assert_eq!(
        group.m.vol24h,
        Usd::new(dec!(10000)),
        "without any of the group's own prints"
    );
}

#[test]
fn the_baseline_has_earlier_prints_but_none_stamped_with_the_group() {
    let mut h = ready();
    // A group of its own ($2.10), then two of one transaction at the same moment.
    buy(&mut h, "0.21", "10", "0xb", T0 - 500, T0 - 480);
    h.feed(T0 - 100, Event::Tick);
    buy(&mut h, "0.21", "600", "0xa", T0, T0 + 20);
    buy(&mut h, "0.24", "400", "0xa", T0, T0 + 21);
    swept(&mut h, T0 + 1, T0 + 25);
    let actions = h.feed(T0 + 400, Event::Tick);
    let of_a = persisted(&actions).into_iter().find_map(|r| match r {
        Record::PrintGroup { measurement, .. } if measurement.n_prints == 2 => Some(measurement),
        _ => None,
    });
    assert_eq!(of_a.unwrap().vol24h, Usd::new(dec!(10002.1)));
}

#[test]
fn a_connection_lost_and_recovered_while_waiting_makes_the_group_untrusted() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    assert!(no_groups(&h.feed(T0 + 300, Event::Tick)), "parked");
    h.feed(
        T0 + 400,
        Event::ConnDown {
            slot: slot(),
            tokens: vec![yes(1), no(1)],
            reason: None,
        },
    );
    h.up(T0 + 500, &[yes(1), no(1)]);
    let after = book(&yes(1), &[("0.22", "500")], &[("0.24", "1000")], T0 + 450);
    let actions = h.feed(
        T0 + 600,
        Event::WsBook {
            slot: slot(),
            book: after,
        },
    );
    assert!(h.engine.book(&yes(1)).unwrap().is_trusted(), "again");
    let group = stored(&actions);
    assert!(!group.m.trusted);
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Untrusted)]);
    assert!(group.snapshots.is_empty());
}

#[test]
fn a_stale_trade_is_untrusted_and_the_run_goes_on() {
    let mut h = ready();
    // Eviction has moved the volume's horizon up to the slack.
    h.feed(T0, Event::Tick);
    buy(&mut h, "0.21", "1000", "0xa", T0 - 660_000, T0 + 20);
    let actions = h.feed(T0 + 270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.flags, [MeasurementFlag::StalePrint]);
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Untrusted)]);
    // Exactly at the slack the volume still answers.
    let slack = 600_000;
    let edge = T0 + 1000;
    buy(&mut h, "0.21", "10", "0xb", edge - slack + 1, edge);
    let actions = h.feed(edge + 250, Event::Tick);
    assert!(!stored(&actions).m.has_flag(MeasurementFlag::StalePrint));
    // Later groups are measured as usual.
    buy(&mut h, "0.21", "1000", "0xc", T0 + 5000, T0 + 5020);
    swept(&mut h, T0 + 5001, T0 + 5025);
    let actions = h.feed(T0 + 5300, Event::Tick);
    assert_eq!(stored(&actions).outcomes, [("d1", Tier1Outcome::Queued)]);
}

#[test]
fn a_removed_markets_groups_are_dropped_and_counted() {
    let mut h = ready();
    // One parked, one open.
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    h.feed(T0 + 300, Event::Tick);
    buy(&mut h, "0.21", "1000", "0xb", T0 + 400, T0 + 420);
    let actions = h.feed(
        T0 + 500,
        Event::RegistryUpdate {
            add: vec![],
            remove: vec![RemovedMarket {
                condition_id: condition(1),
                tokens: MarketTokens {
                    yes: yes(1),
                    no: no(1),
                },
            }],
            changed: vec![],
        },
    );
    assert!(no_groups(&actions));
    let mut later = h.feed(T0 + 10_000, Event::Tick);
    later.extend(h.feed(T0 + 100_000, Event::Tick));
    assert!(no_groups(&later));
    let dropped = metrics(&later, "groups_dropped");
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].value, 2.0);
    assert_eq!(dropped[0].labels["kind"], "market_removed");
    // The market can come back and trade.
    h.add(T0 + 100_100, &[1]);
}

#[test]
fn a_failed_group_is_stored_without_snapshots() {
    let mut h = ready();
    buy(&mut h, "0.21", "1", "0xa", T0, T0 + 20);
    swept(&mut h, T0 + 1, T0 + 25);
    let actions = h.feed(T0 + 270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Failed)]);
    assert!(group.snapshots.is_empty());
}

#[test]
fn every_detector_evaluates_the_one_measurement() {
    let mut strict = d1();
    strict.id = "strict".into();
    strict.tier1.theta_depth = dec!(0.5);
    let mut h = ready_with(vec![strict, d1()]);
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    swept(&mut h, T0 + 1, T0 + 25);
    let actions = h.feed(T0 + 270, Event::Tick);
    let group = stored(&actions);
    assert_eq!(
        group.outcomes,
        [
            ("strict", Tier1Outcome::Failed),
            ("d1", Tier1Outcome::Queued)
        ],
        "in the order of the file"
    );
    assert_eq!(group.snapshots.len(), 2, "taken once, for any detector");
}

#[test]
fn a_sell_of_yes_is_measured_on_the_no_book() {
    let mut h = ready();
    let cheap_no = book(
        &no(1),
        &[("0.17", "100")],
        &[("0.18", "2000"), ("0.25", "9")],
        T0 - 500,
    );
    h.feed(
        T0 - 490,
        Event::WsBook {
            slot: slot(),
            book: cheap_no,
        },
    );
    print(
        &mut h,
        &yes(1),
        "SELL",
        ("0.82", "1500"),
        "0xa",
        (T0, T0 + 20),
    );
    let capture = h.engine.open_groups().values().next().unwrap();
    assert_eq!(capture.sibling_token, yes(1));
    let best_ask = |v: &Option<books::BookVersion>| v.as_ref().unwrap().book.best_ask().unwrap();
    assert_eq!(best_ask(&capture.before).price, dec!(0.18));
    assert_eq!(
        best_ask(&capture.sibling_before).price,
        dec!(0.21),
        "the other token's book is captured too, for C4"
    );
    let actions = h.feed(T0 + 5000, Event::Tick);
    let group = stored(&actions);
    assert_eq!(group.m.outcome, Outcome::No);
    assert_eq!(group.m.bought_token, no(1));
    assert_eq!(group.m.side_ws, TakerSide::Sell);
    assert_eq!(group.m.notional, Usd::new(dec!(270)));
    assert_eq!(group.m.depth5c_before, Some(Usd::new(dec!(360))));
}

#[test]
fn an_earlier_print_joining_moves_the_capture_back() {
    let mut h = ready();
    // The book moves between the two prints' times.
    let moved = price_change(&[(&yes(1), "0.20", "5", "BUY")], T0 + 50);
    h.feed(
        T0 + 55,
        Event::WsPriceChange {
            slot: slot(),
            change: moved,
        },
    );
    buy(&mut h, "0.21", "500", "0xa", T0 + 100, T0 + 110);
    let bid = |h: &Harness| {
        let capture = h.engine.open_groups().values().next().unwrap();
        let before = capture.before.as_ref().unwrap();
        (
            capture.first_exchange_ts,
            before.book.best_bid().unwrap().price,
        )
    };
    assert_eq!(bid(&h), (t(T0 + 100), dec!(0.2)));
    // Same transaction, stamped before the change.
    buy(&mut h, "0.21", "500", "0xa", T0 + 20, T0 + 120);
    assert_eq!(bid(&h), (t(T0 + 20), dec!(0.19)));
    // Earlier than anything in the ring: the book found last stays.
    buy(&mut h, "0.21", "10", "0xa", T0 - 5000, T0 + 130);
    assert_eq!(bid(&h), (t(T0 - 5000), dec!(0.19)));
    // A later one changes nothing.
    buy(&mut h, "0.21", "10", "0xa", T0 + 90, T0 + 140);
    assert_eq!(bid(&h), (t(T0 - 5000), dec!(0.19)));
}

#[test]
fn the_same_fill_reported_on_the_other_token_is_not_a_second_group() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    print(
        &mut h,
        &no(1),
        "SELL",
        ("0.79", "1000"),
        "0xa",
        (T0, T0 + 22),
    );
    swept(&mut h, T0 + 1, T0 + 25);
    let actions = h.feed(T0 + 300, Event::Tick);
    let group = stored(&actions);
    assert_eq!((group.m.n_prints, group.m.dup_cross_token), (1, 1));
    assert_eq!(group.outcomes, [("d1", Tier1Outcome::Queued)]);
}

#[test]
fn shutting_down_counts_the_groups_it_drops() {
    let mut h = ready();
    buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
    h.feed(T0 + 300, Event::Tick);
    buy(&mut h, "0.21", "1000", "0xb", T0 + 400, T0 + 420);
    let actions = h.engine.finish();
    assert!(no_groups(&actions));
    let dropped = metrics(&actions, "groups_dropped");
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].value, 2.0);
    assert_eq!(dropped[0].labels["kind"], "shutdown");
    assert!(h.engine.open_groups().is_empty());
}

#[test]
fn an_implausible_size_is_counted_not_grouped() {
    let mut h = ready();
    buy(
        &mut h,
        "0.21",
        "70000000000000000000000000000",
        "0xa",
        T0,
        T0 + 20,
    );
    assert!(h.engine.open_groups().is_empty());
    let actions = h.engine.finish();
    assert_eq!(metrics(&actions, "trades_implausible")[0].value, 1.0);
}

#[test]
fn envelope_times_are_cut_to_what_the_log_keeps() {
    let h = Harness::new();
    let fine = t(5) + TimeDelta::nanoseconds(1999);
    let envelope = h.engine.accept(Stamped::at(fine, Event::Tick));
    assert_eq!(envelope.available_at, t(5) + TimeDelta::microseconds(1));
    let line = serde_json::to_string(&envelope).unwrap();
    assert_eq!(serde_json::from_str::<Envelope>(&line).unwrap(), envelope);
}

#[test]
fn a_trade_naming_another_market_counts_for_the_market_of_its_token() {
    let shouted = ConditionId::new(condition(1).as_str().to_uppercase());
    for named in [condition(2), condition(9), shouted] {
        let mut h = ready();
        h.add(T0 - 500, &[2]);
        h.feed(
            T0 + 20,
            Event::WsTrade {
                slot: slot(),
                trade: trade(&named, &yes(1), "BUY", "0.21", "1000", "0xa", T0),
            },
        );
        let actions = h.feed(T0 + 5000, Event::Tick);
        let of: Vec<&ConditionId> = measurements(&actions)
            .iter()
            .map(|m| &m.condition_id)
            .collect();
        assert_eq!(of, [&condition(1)], "named {named}");
        let actions = h.engine.finish();
        assert_eq!(metrics(&actions, "trades_market_mismatch")[0].value, 1.0);
    }
}

/// The machine slept with a group open, or waiting for its book.
#[test]
fn a_group_that_sat_through_a_silence_is_untrusted() {
    for closed_first in [false, true] {
        let mut h = ready();
        buy(&mut h, "0.21", "1000", "0xa", T0, T0 + 20);
        if closed_first {
            assert!(no_groups(&h.feed(T0 + 400, Event::Tick)), "waits");
        }
        let mut actions = h.feed(T0 + 60_000, Event::Tick);
        actions.extend(h.feed(T0 + 63_000, Event::Tick));
        let measured = measurements(&actions);
        assert_eq!(measured.len(), 1);
        assert!(!measured[0].trusted);
    }
}
