//! Latency of one Tier 1 decision: `measure` plus `evaluate` for five detectors, on a 50-level
//! book. Fails if the p99 is 1 ms or more. Run with `just live bench`.

use std::{hint::black_box, sync::Arc, time::Instant};

use pm_core::{
    book::OrderBook,
    market::MarketInfo,
    normalize::{Grouper, GrouperConfig, NormalisedPrint, RawPrint, TakerSide, TxHash},
    test_util::{gamma_market, t},
    units::{Price, Shares, Usd},
};
use pm_live::{
    detect::{GroupContext, MeasureConfig, Tier1Config, Tier1Outcome, evaluate, measure},
    engine::books::BookVersion,
};
use rust_decimal::Decimal;
use serde_json::json;

const LEVELS: i64 = 50;
const ITERATIONS: usize = 100_000;
const P99_LIMIT_US: f64 = 1000.0;

/// 50 levels a side, 0.1 cents apart, best bid and ask one tick either side of `mid` (in
/// tenths of a cent).
fn version(info: &MarketInfo, mid: i64) -> BookVersion {
    let level = |price: i64| (Decimal::new(price, 3), Decimal::from(20));
    BookVersion {
        exchange_ts: Some(t(0)),
        recv_ts: t(0),
        book: Arc::new(OrderBook::from_levels(
            info.tokens.yes.clone(),
            (1..=LEVELS).map(|i| level(mid - i)),
            (1..=LEVELS).map(|i| level(mid + i)),
            t(0),
            Some(Decimal::new(1, 3)),
        )),
    }
}

fn main() {
    let info = MarketInfo::from_gamma(gamma_market(1, json!({})), t(0)).expect("a valid market");
    let mut grouper = Grouper::new(GrouperConfig::default()).expect("a valid config");
    for i in 0..5 {
        let raw = RawPrint {
            condition_id: info.condition_id.clone(),
            token: info.tokens.yes.clone(),
            side: TakerSide::Buy,
            price: Price::new(Decimal::new(201 + i, 3)).expect("a price"),
            size: Shares::new(Decimal::from(100)).expect("a size"),
            tx_hash: Some(TxHash::new("0xa")),
            exchange_ts: t(i),
            recv_ts: t(50 + i),
        };
        let _ =
            grouper.push(NormalisedPrint::new(&raw, &info.tokens).expect("a print of the market"));
    }
    let group = grouper.flush().remove(0);
    let context = GroupContext {
        before: Some(version(&info, 200)),
        after: Some(version(&info, 230)),
        trusted: true,
        no_post_update: false,
        stale_print: false,
        vol24h: Usd::new(Decimal::from(1000)),
        vol_window_complete: true,
    };
    let config = MeasureConfig::default();
    let detectors: Vec<Tier1Config> = (0..5)
        .map(|i| Tier1Config {
            theta_depth: Decimal::new(20 - i, 2),
            ..Tier1Config::default()
        })
        .collect();

    let mut micros = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let measurement = measure(black_box(&group), black_box(&context), &info, &config)
            .expect("a consistent group");
        for detector in &detectors {
            let eval = evaluate(&measurement, black_box(detector));
            assert_eq!(black_box(eval).outcome, Tier1Outcome::Queued);
        }
        micros.push(start.elapsed().as_nanos() as f64 / 1000.0);
    }
    micros.sort_by(f64::total_cmp);
    let at = |q: f64| micros[((ITERATIONS as f64 * q) as usize).min(ITERATIONS - 1)];
    println!(
        "tier1: measure + 5 evaluate, {LEVELS}-level book: p50 {:.1} us, p99 {:.1} us, max {:.1} us",
        at(0.5),
        at(0.99),
        at(1.0)
    );
    assert!(
        at(0.99) < P99_LIMIT_US,
        "p99 is {:.1} us, the limit is {P99_LIMIT_US} us",
        at(0.99)
    );
}
