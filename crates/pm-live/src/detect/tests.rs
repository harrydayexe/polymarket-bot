use std::{collections::BTreeMap, sync::Arc};

use chrono::{DateTime, Utc};
use marcasite::types::{ConditionId, EventId, TokenId};
use pm_core::{
    book::OrderBook,
    market::{MarketInfo, MarketTokens},
    normalize::{
        Grouper, GrouperConfig, NormalisedPrint, Outcome, PrintGroup, RawPrint, TakerSide, TxHash,
    },
    test_util::{gamma_market, t},
    units::{Price, Shares, Usd},
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::json;

use super::*;
use crate::engine::books::BookVersion;

// ---- Golden fixture: fixtures/tier1/measurement.json ----

#[derive(Deserialize)]
struct Fixture {
    schema: String,
    market: FixtureMarket,
    config: FixtureConfig,
    detectors: BTreeMap<String, Tier1Config>,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct FixtureMarket {
    condition_id: ConditionId,
    event_id: EventId,
    yes: TokenId,
    no: TokenId,
}

#[derive(Deserialize)]
struct FixtureConfig {
    window_ms: u64,
    dedup_retention_ms: u64,
    depth_cents: Decimal,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    tags: Vec<String>,
    prints: Vec<FixturePrint>,
    context: FixtureContext,
    expected: Expected,
}

#[derive(Deserialize)]
struct FixturePrint {
    token: TokenId,
    side: TakerSide,
    price: Price,
    size: Shares,
    tx: Option<TxHash>,
    exchange_ts: i64,
    recv_ts: i64,
}

#[derive(Deserialize)]
struct FixtureContext {
    before: Option<FixtureBook>,
    after: Option<FixtureBook>,
    trusted: bool,
    no_post_update: bool,
    stale_print: bool,
    vol24h: Usd,
    vol_window_complete: bool,
}

#[derive(Deserialize)]
struct FixtureBook {
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
}

#[derive(Deserialize)]
struct Expected {
    measurement: serde_json::Map<String, serde_json::Value>,
    evals: Vec<ExpectedEval>,
}

#[derive(Deserialize)]
struct ExpectedEval {
    detector: String,
    #[serde(flatten)]
    eval: Tier1Eval,
}

fn micros(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap()
}

fn market(condition: &ConditionId, tokens: &MarketTokens, tags: &[String]) -> MarketInfo {
    let mut info = MarketInfo::from_gamma(gamma_market(1, json!({})), t(0)).unwrap();
    info.condition_id = condition.clone();
    info.tokens = tokens.clone();
    info.tags = tags.to_vec();
    info
}

fn version(
    token: &TokenId,
    bids: &[(Decimal, Decimal)],
    asks: &[(Decimal, Decimal)],
) -> BookVersion {
    BookVersion {
        exchange_ts: Some(t(0)),
        recv_ts: t(0),
        book: Arc::new(OrderBook::from_levels(
            token.clone(),
            bids.iter().copied(),
            asks.iter().copied(),
            t(0),
            None,
        )),
    }
}

#[test]
fn golden_measurement_cases() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/tier1/measurement.json"
    );
    let fixture: Fixture =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).expect("fixture parses");
    assert_eq!(fixture.schema, "tier1-measurement.v1");
    assert_eq!(fixture.detectors["d1"], Tier1Config::default());
    assert!(fixture.cases.len() >= 15, "every case of the plan is there");
    let tokens = MarketTokens {
        yes: fixture.market.yes.clone(),
        no: fixture.market.no.clone(),
    };
    let config = MeasureConfig {
        depth_cents: fixture.config.depth_cents,
    };
    for case in &fixture.cases {
        let name = &case.name;
        let mut info = market(&fixture.market.condition_id, &tokens, &case.tags);
        info.event_id = Some(fixture.market.event_id.clone());

        let mut grouper = Grouper::new(GrouperConfig {
            window: std::time::Duration::from_millis(fixture.config.window_ms),
            dedup_retention: std::time::Duration::from_millis(fixture.config.dedup_retention_ms),
        })
        .unwrap();
        for p in &case.prints {
            let raw = RawPrint {
                condition_id: fixture.market.condition_id.clone(),
                token: p.token.clone(),
                side: p.side,
                price: p.price,
                size: p.size,
                tx_hash: p.tx.clone(),
                exchange_ts: micros(p.exchange_ts),
                recv_ts: micros(p.recv_ts),
            };
            let _ = grouper.push(NormalisedPrint::new(&raw, &tokens).unwrap());
        }
        let groups = grouper.flush();
        assert_eq!(groups.len(), 1, "{name}: the prints are one group");
        let group = &groups[0];

        let book = |book: &Option<FixtureBook>| {
            book.as_ref()
                .map(|b| version(&group.bought_token, &b.bids, &b.asks))
        };
        let context = GroupContext {
            before: book(&case.context.before),
            after: book(&case.context.after),
            trusted: case.context.trusted,
            no_post_update: case.context.no_post_update,
            stale_print: case.context.stale_print,
            vol24h: case.context.vol24h,
            vol_window_complete: case.context.vol_window_complete,
        };
        let got = measure(group, &context, &info, &config).unwrap();

        // The expected values are a stored row without the market's own ids. The one float is
        // compared with a tolerance, everything else exactly.
        let mut want = case.expected.measurement.clone();
        want.insert("condition_id".into(), json!(fixture.market.condition_id));
        want.insert("event_id".into(), json!(fixture.market.event_id));
        let mut want: Measurement = serde_json::from_value(want.into()).unwrap();
        match (got.impact_logit, want.impact_logit) {
            (Some(got), Some(want)) => {
                assert!((got - want).abs() < 1e-9, "{name}: impact {got} {want}")
            }
            (got, want) => assert_eq!(got, want, "{name}: impact"),
        }
        want.impact_logit = got.impact_logit;
        assert_eq!(got, want, "{name}");

        assert!(!case.expected.evals.is_empty(), "{name}: has results");
        for expected in &case.expected.evals {
            let detector = &fixture.detectors[&expected.detector];
            let eval = evaluate(&got, detector);
            assert_eq!(eval, expected.eval, "{name}: {}", expected.detector);
        }

        // A stored measurement gives the same decision.
        let stored: Measurement =
            serde_json::from_str(&serde_json::to_string(&got).unwrap()).unwrap();
        assert_eq!(stored, got, "{name}: the row reads back equal");
    }
}

// ---- Boundaries and errors the fixture leaves out ----

/// One buy of YES: 1000 at 0.21.
fn group(tokens: &MarketTokens) -> PrintGroup {
    let raw = RawPrint {
        condition_id: ConditionId::new("0xc1"),
        token: tokens.yes.clone(),
        side: TakerSide::Buy,
        price: Price::new(dec!(0.21)).unwrap(),
        size: Shares::new(dec!(1000)).unwrap(),
        tx_hash: Some(TxHash::new("0xa")),
        exchange_ts: t(0),
        recv_ts: t(50),
    };
    let mut grouper = Grouper::new(GrouperConfig::default()).unwrap();
    let _ = grouper.push(NormalisedPrint::new(&raw, tokens).unwrap());
    grouper.flush().remove(0)
}

fn tokens() -> MarketTokens {
    MarketTokens {
        yes: TokenId::new("1111"),
        no: TokenId::new("1222"),
    }
}

fn context(token: &TokenId) -> GroupContext {
    GroupContext {
        before: Some(version(
            token,
            &[(dec!(0.19), dec!(10))],
            &[(dec!(0.21), dec!(1000))],
        )),
        after: Some(version(
            token,
            &[(dec!(0.22), dec!(10))],
            &[(dec!(0.24), dec!(1000))],
        )),
        trusted: true,
        no_post_update: false,
        stale_print: false,
        vol24h: Usd::new(dec!(1000)),
        vol_window_complete: true,
    }
}

fn qualifying() -> Measurement {
    let tokens = tokens();
    let info = market(
        &ConditionId::new("0xc1"),
        &tokens,
        &["politics".to_string()],
    );
    measure(
        &group(&tokens),
        &context(&tokens.yes),
        &info,
        &MeasureConfig::default(),
    )
    .unwrap()
}

fn with_impact(impact: f64) -> Tier1Eval {
    let m = Measurement {
        impact_logit: Some(impact),
        ..qualifying()
    };
    evaluate(&m, &Tier1Config::default())
}

#[test]
fn both_impact_bounds_are_inclusive() {
    for impact in [0.15, 0.90, -0.15, -0.90, 0.5] {
        assert_eq!(
            with_impact(impact).outcome,
            Tier1Outcome::Queued,
            "{impact}"
        );
    }
    for impact in [0.149_999, -0.149_999, 0.0] {
        let eval = with_impact(impact);
        assert_eq!(eval.outcome, Tier1Outcome::Failed, "{impact}");
        assert_eq!(eval.conditions[4], Some(false));
    }
    for impact in [0.900_001, -0.900_001] {
        let eval = with_impact(impact);
        assert_eq!(eval.outcome, Tier1Outcome::OverUpperBound, "{impact}");
        assert_eq!(eval.conditions[4], Some(false));
    }
}

#[test]
fn the_volume_threshold_is_inclusive_and_c4_strict() {
    let config = Tier1Config::default();
    // Notional 210: 2% of 10,500.
    let at = |vol| Measurement {
        vol24h: Usd::new(vol),
        ..qualifying()
    };
    assert_eq!(
        evaluate(&at(dec!(10500)), &config).conditions[1],
        Some(true)
    );
    assert_eq!(
        evaluate(&at(dec!(10500.000001)), &config).conditions[1],
        Some(false)
    );
    let mid = |p| Measurement {
        mid_before: Some(Price::new(p).unwrap()),
        ..qualifying()
    };
    assert_eq!(
        evaluate(&mid(dec!(0.249999)), &config).conditions[3],
        Some(true)
    );
    assert_eq!(
        evaluate(&mid(dec!(0.25)), &config).conditions[3],
        Some(false)
    );
}

#[test]
fn candidates_are_the_groups_worth_marking() {
    use Tier1Outcome::*;
    let candidates: Vec<Tier1Outcome> = [
        Untrusted,
        NoPreBook,
        Failed,
        OneSidedBook,
        OverUpperBound,
        Queued,
    ]
    .into_iter()
    .filter(|outcome| outcome.is_candidate())
    .collect();
    assert_eq!(candidates, [OneSidedBook, OverUpperBound, Queued]);
}

#[test]
fn amounts_are_rounded_to_six_places() {
    let tokens = tokens();
    let info = market(&ConditionId::new("0xc1"), &tokens, &[]);
    let mut context = context(&tokens.yes);
    context.vol24h = Usd::new(dec!(0.0000005));
    context.before = Some(version(
        &tokens.yes,
        &[(dec!(0.19), dec!(1))],
        &[(dec!(0.21), dec!(0.33333333))],
    ));
    let m = measure(&group(&tokens), &context, &info, &MeasureConfig::default()).unwrap();
    assert_eq!(m.vol24h, Usd::ZERO, "half to even");
    assert_eq!(m.depth5c_before, Some(Usd::new(dec!(0.07))));
    assert_eq!(m.category, None);
    assert_eq!(m.outcome, Outcome::Yes);
}

#[test]
fn mismatched_inputs_are_refused() {
    let tokens = tokens();
    let info = market(&ConditionId::new("0xc1"), &tokens, &[]);
    let config = MeasureConfig::default();
    let group = group(&tokens);
    // The sibling's book.
    assert!(measure(&group, &context(&tokens.no), &info, &config).is_err());
    // Another market.
    let other = market(&ConditionId::new("0xc2"), &tokens, &[]);
    assert!(measure(&group, &context(&tokens.yes), &other, &config).is_err());
    // A group without prints.
    let empty = PrintGroup {
        prints: vec![],
        ..group
    };
    assert!(measure(&empty, &context(&tokens.yes), &info, &config).is_err());
}
