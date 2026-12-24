//! Against a real Postgres, the one of `DATABASE_URL` (`just live test-db`); skipped without
//! one. Every test works in a schema of its own, so whatever else the database holds is safe.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io::Write,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use futures_util::FutureExt;
use marcasite::{data::ResolutionStatus, types::EventId};
use pm_core::{
    book::Level,
    normalize::{Outcome, TakerSide, TxHash},
    random::{RandomSource, SystemRandom},
    test_util::t,
    units::{FeeParams, FeeSource, Price, Shares, Usd},
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use sqlx::Executor;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{sleep, timeout},
};

use super::{
    import::{ImportError, Imported, import},
    *,
};
use crate::{
    action::{
        Action, BookSnapshot, Horizon, MarkResult, MarkStatus, Metric, Record, ResolvedBy, RunInfo,
        RunMode, SnapshotPurpose, SubjectKind,
    },
    config::EngineConfig,
    detect::{Category, Measurement, MeasurementFlag, Tier1Eval, Tier1Outcome},
    engine::{
        mark_tests::{CLOSED, HOUR, MIN, answer, snapshot, sweep, tick, track},
        tests::{Harness, d1},
    },
    event::Event,
    sink::{JsonlSink, RecordSink, TeeSink},
    test_support::{condition, live_market, no, yes},
};

struct TestDb {
    db: Db,
    /// Connect here for the test's schema.
    options: PgConnectOptions,
}

/// Runs `test` on an empty schema with the tables, and drops it whatever happens.
async fn with_db<F: Future<Output = ()>>(test: impl FnOnce(TestDb) -> F) {
    let Some(url) = url_from_env() else {
        // Not `eprintln!`, which the test harness hides when a test passes.
        let _ = writeln!(
            std::io::stderr(),
            "SKIPPED a database test: {URL_VAR} is not set (see `just live test-db`)"
        );
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    let schema = format!("pmlive_test_{}", SystemRandom.random_id(12).to_lowercase());
    let mut admin = PgConnection::connect_with(&options)
        .await
        .expect("Postgres is reachable");
    let statement = |text: String| sqlx::query(sqlx::AssertSqlSafe(text));
    statement(format!("CREATE SCHEMA {schema}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let options = options.options([("search_path", schema.as_str())]);
    let db = Db::open_with(options.clone()).await.unwrap();
    let pool = db.pool().clone();
    let outcome = AssertUnwindSafe(test(TestDb { db, options }))
        .catch_unwind()
        .await;
    pool.close().await;
    statement(format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&mut admin)
        .await
        .unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

async fn count(db: &Db, statement: &'static str) -> i64 {
    sqlx::query_scalar(statement)
        .fetch_one(db.pool())
        .await
        .unwrap()
}

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn price(p: Decimal) -> Price {
    Price::new(p).unwrap()
}

fn run_info(run_id: &str, at: i64) -> Record {
    Record::Run(Box::new(RunInfo {
        run_id: run_id.into(),
        started_at: t(at),
        mode: RunMode::Shadow,
        code_version: "abc-dirty".into(),
        config_hash: "00ff".into(),
        config: json!({"pmlive": {"z": 1, "a": [1.5, "x"]}, "variants": {"d": null}}),
    }))
}

fn metric(n: i64) -> Record {
    Record::Metric(Metric::new("n", t(n), n as f64).label("kind", "k"))
}

fn mark(n: u128, horizon: Horizon) -> Mark {
    Mark {
        mark_id: id(n),
        subject_kind: SubjectKind::Group,
        subject_id: id(1000 + n),
        condition_id: condition(1),
        token_id: yes(1),
        horizon,
        anchor_at: t(CLOSED),
        due_at: horizon.after().map(|after| t(CLOSED) + after),
    }
}

fn took(n: u128, at: i64, status: MarkStatus) -> Record {
    Record::MarkTaken {
        mark_id: id(n),
        taken_at: t(at),
        result: MarkResult::missed(status),
    }
}

fn numbered(records: &[Record]) -> Vec<(u64, Record)> {
    (0..).zip(records.iter().cloned()).collect()
}

/// A measurement with every field set, to more digits than a float holds.
fn full_measurement() -> Measurement {
    Measurement {
        condition_id: condition(1),
        event_id: Some(EventId::new("77")),
        category: Some(Category::Geopolitics),
        bought_token: no(1),
        outcome: Outcome::No,
        side_ws: TakerSide::Sell,
        tx_hashes: vec![TxHash::new("0xa"), TxHash::new("0xb")],
        first_exchange_ts: t(1) + chrono::TimeDelta::microseconds(1),
        last_exchange_ts: t(2) + chrono::TimeDelta::microseconds(999),
        first_recv_ts: t(3),
        last_recv_ts: t(4),
        closed_at: t(1_790_000_000_123) + chrono::TimeDelta::microseconds(456),
        n_prints: 7,
        shares: Shares::new(dec!(12345678901234.654321)).unwrap(),
        notional: Usd::new(dec!(99999999999999.999999)),
        vwap: Some(price(dec!(0.123457))),
        mid_before: Some(price(dec!(0.2))),
        mid_after: Some(price(dec!(0.2345))),
        best_bid_before: Some(price(dec!(0.19))),
        best_ask_before: Some(price(dec!(0.21))),
        depth5c_before: Some(Usd::new(dec!(710.000001))),
        vol24h: Usd::new(dec!(10000.1)),
        vol_window_complete: true,
        impact_logit: Some(0.1 + 0.2),
        impact_cents: Some(dec!(-3.45)),
        trusted: true,
        dup_cross_token: 2,
        direction_conflict: 1,
        flags: vec![
            MeasurementFlag::DirectionConflict,
            MeasurementFlag::NoPostUpdate,
        ],
    }
}

/// Every kind of record, with every optional field both set and not.
fn one_of_each() -> Vec<Record> {
    let mut bare = full_measurement();
    bare.event_id = None;
    bare.category = None;
    bare.vwap = None;
    bare.mid_before = None;
    bare.mid_after = None;
    bare.best_bid_before = None;
    bare.best_ask_before = None;
    bare.depth5c_before = None;
    bare.impact_logit = None;
    bare.impact_cents = None;
    bare.flags = vec![];
    let mut market = live_market(1);
    market.info.event_id = Some(EventId::new("77"));
    market.info.tags = vec!["politics".into(), "a \"quoted\", tag".into()];
    market.info.start_date = Some(t(5));
    market.info.end_date = Some(t(6));
    market.info.tick_size = Some(dec!(0.001));
    let snapshot = |n, purpose, exchange_ts| {
        Record::BookSnapshot(Box::new(BookSnapshot {
            snapshot_id: id(n),
            token_id: no(1),
            purpose,
            exchange_ts,
            recv_ts: t(9),
            bids: vec![Level {
                price: dec!(0.19),
                size: dec!(500.123456789012345),
            }],
            asks: vec![],
        }))
    };
    let conditions = [Some(true), Some(false), None, Some(true), None];
    vec![
        run_info("r-1", 0),
        Record::Market {
            seen_at: t(10),
            market: Box::new(market),
        },
        Record::Market {
            seen_at: t(11),
            market: Box::new({
                let mut bare = live_market(2);
                bare.outcome_order = None;
                bare.fees_enabled = None;
                bare.info.slug = None;
                bare.info.tick_size = None;
                bare.info.liquidity_usd = None;
                bare
            }),
        },
        Record::MarketFees {
            condition_id: condition(1),
            fees: FeeParams {
                rate: dec!(0.040001),
                exponent: 2,
                source: FeeSource::FallbackConservative,
                seen_at: t(12),
            },
            fee_exponent_unverified: true,
        },
        Record::PrintGroup {
            group_id: id(1),
            measurement: Box::new(full_measurement()),
            before_snapshot_id: Some(id(3)),
            after_snapshot_id: Some(id(4)),
        },
        Record::PrintGroup {
            group_id: id(2),
            measurement: Box::new(bare),
            before_snapshot_id: None,
            after_snapshot_id: None,
        },
        Record::Tier1Eval {
            group_id: id(1),
            detector_id: "d1".into(),
            eval: Tier1Eval {
                outcome: Tier1Outcome::OverUpperBound,
                conditions,
            },
        },
        Record::Tier1Eval {
            group_id: id(1),
            detector_id: "d2".into(),
            eval: Tier1Eval {
                outcome: Tier1Outcome::Queued,
                conditions: [Some(true); 5],
            },
        },
        snapshot(3, SnapshotPurpose::GroupBefore, Some(t(8))),
        snapshot(4, SnapshotPurpose::GroupAfter, None),
        Record::MarkScheduled(mark(5, Horizon::M15)),
        Record::MarkScheduled(mark(6, Horizon::Resolution)),
        Record::MarkScheduled(mark(7, Horizon::H24)),
        Record::MarkTaken {
            mark_id: id(5),
            taken_at: t(CLOSED + 15 * MIN),
            result: MarkResult {
                mid: Some(price(dec!(0.2345))),
                best_bid: Some(price(dec!(0.234))),
                best_ask: Some(price(dec!(0.235))),
                ..MarkResult::missed(MarkStatus::Ok)
            },
        },
        Record::MarkTaken {
            mark_id: id(6),
            taken_at: t(CLOSED + 16 * MIN),
            result: MarkResult {
                payout: Some(price(dec!(0.5))),
                source: Some(ResolvedBy::DataApi),
                ..MarkResult::missed(MarkStatus::Ok)
            },
        },
        Record::Resolution {
            condition_id: condition(1),
            winning_token: None,
            payout_yes: price(dec!(0.5)),
            payout_no: price(dec!(0.5)),
            resolved_at: t(13),
            source: ResolvedBy::DataApi,
        },
        Record::Resolution {
            condition_id: condition(2),
            winning_token: Some(yes(2)),
            payout_yes: Price::ONE,
            payout_no: Price::ZERO,
            resolved_at: t(14),
            source: ResolvedBy::Websocket,
        },
        Record::Metric(
            Metric::new("ws_trade_vs_price_change_ms", t(15), 0.1 + 0.2).label("order", "x"),
        ),
        Record::Metric(Metric::new("events", t(16), -1e300)),
    ]
}

/// The rows of `run_id` read back as records, in the order of [one_of_each].
async fn read_back(db: &Db, run_id: &str) -> Vec<Record> {
    async fn rows(db: &Db, statement: &'static str, run_id: &str) -> Vec<PgRow> {
        sqlx::query(statement)
            .bind(run_id)
            .fetch_all(db.pool())
            .await
            .unwrap()
    }
    fn optional<T: DeserializeOwned>(row: &PgRow, column: &'static str) -> Option<T> {
        let name: Option<String> = row.get(column);
        name.map(|name| serde_json::from_value(name.into()).unwrap())
    }
    fn opt_price(row: &PgRow, column: &str) -> Option<Price> {
        row.get::<Option<Decimal>, _>(column).map(price)
    }
    fn texts(row: &PgRow, column: &str) -> Vec<String> {
        row.get(column)
    }
    let mut records = Vec::new();
    for r in rows(db, "SELECT * FROM runs WHERE run_id = $1", run_id).await {
        records.push(Record::Run(Box::new(RunInfo {
            run_id: r.get("run_id"),
            started_at: r.get("started_at"),
            mode: named(&r, "mode").unwrap(),
            code_version: r.get("code_version"),
            config_hash: r.get("config_hash"),
            config: r.get("config"),
        })));
    }
    for r in rows(
        db,
        "SELECT * FROM markets WHERE run_id = $1 ORDER BY seen_at",
        run_id,
    )
    .await
    {
        let market: LiveMarket = serde_json::from_value(r.get("details")).unwrap();
        // The columns say the same as the details.
        let info = &market.info;
        assert_eq!(
            r.get::<String, _>("condition_id"),
            info.condition_id.as_str()
        );
        assert_eq!(r.get::<String, _>("question"), info.question);
        assert_eq!(r.get::<Option<String>, _>("slug"), info.slug);
        assert_eq!(
            r.get::<Option<String>, _>("event_id"),
            info.event_id.as_ref().map(|e| e.as_str().to_owned())
        );
        assert_eq!(texts(&r, "tags"), info.tags);
        assert_eq!(r.get::<String, _>("yes_token"), info.tokens.yes.as_str());
        assert_eq!(r.get::<String, _>("no_token"), info.tokens.no.as_str());
        assert_eq!(optional(&r, "outcome_order"), market.outcome_order);
        assert_eq!(r.get::<Option<UtcMicros>, _>("start_date"), info.start_date);
        assert_eq!(r.get::<Option<UtcMicros>, _>("end_date"), info.end_date);
        assert_eq!(r.get::<bool, _>("neg_risk"), info.neg_risk);
        assert_eq!(r.get::<Option<Decimal>, _>("tick_size"), info.tick_size);
        assert_eq!(
            r.get::<Option<Decimal>, _>("liquidity_usd"),
            info.liquidity_usd
        );
        assert_eq!(
            r.get::<Option<bool>, _>("fees_enabled"),
            market.fees_enabled
        );
        assert_eq!(
            r.get::<UtcMicros, _>("first_seen_at"),
            r.get::<UtcMicros, _>("seen_at")
        );
        records.push(Record::Market {
            seen_at: r.get("seen_at"),
            market: Box::new(market),
        });
    }
    for r in rows(
        db,
        "SELECT * FROM market_fees WHERE run_id = $1 ORDER BY seen_at",
        run_id,
    )
    .await
    {
        records.push(Record::MarketFees {
            condition_id: ConditionId::new(r.get::<String, _>("condition_id")),
            fees: FeeParams {
                rate: r.get("rate"),
                exponent: r.get::<i64, _>("exponent") as u32,
                source: named(&r, "source").unwrap(),
                seen_at: r.get("seen_at"),
            },
            fee_exponent_unverified: r.get("fee_exponent_unverified"),
        });
    }
    for r in rows(
        db,
        "SELECT * FROM print_groups WHERE run_id = $1 ORDER BY group_id",
        run_id,
    )
    .await
    {
        records.push(Record::PrintGroup {
            group_id: r.get("group_id"),
            measurement: Box::new(Measurement {
                condition_id: ConditionId::new(r.get::<String, _>("condition_id")),
                event_id: r.get::<Option<String>, _>("event_id").map(EventId::new),
                category: optional(&r, "category"),
                bought_token: TokenId::new(r.get::<String, _>("bought_token")),
                outcome: named(&r, "outcome").unwrap(),
                side_ws: named(&r, "side_ws").unwrap(),
                tx_hashes: texts(&r, "tx_hashes")
                    .into_iter()
                    .map(TxHash::new)
                    .collect(),
                first_exchange_ts: r.get("first_exchange_ts"),
                last_exchange_ts: r.get("last_exchange_ts"),
                first_recv_ts: r.get("first_recv_ts"),
                last_recv_ts: r.get("last_recv_ts"),
                closed_at: r.get("closed_at"),
                n_prints: r.get::<i32, _>("n_prints") as u32,
                shares: Shares::new(r.get("shares")).unwrap(),
                notional: Usd::new(r.get("notional")),
                vwap: opt_price(&r, "vwap"),
                mid_before: opt_price(&r, "mid_before"),
                mid_after: opt_price(&r, "mid_after"),
                best_bid_before: opt_price(&r, "best_bid_before"),
                best_ask_before: opt_price(&r, "best_ask_before"),
                depth5c_before: r.get::<Option<Decimal>, _>("depth5c_before").map(Usd::new),
                vol24h: Usd::new(r.get("vol24h")),
                vol_window_complete: r.get("vol_window_complete"),
                impact_logit: r.get("impact_logit"),
                impact_cents: r.get("impact_cents"),
                trusted: r.get("trusted"),
                dup_cross_token: r.get::<i32, _>("dup_cross_token") as u32,
                direction_conflict: r.get::<i32, _>("direction_conflict") as u32,
                flags: texts(&r, "flags")
                    .into_iter()
                    .map(|flag| serde_json::from_value(flag.into()).unwrap())
                    .collect(),
            }),
            before_snapshot_id: r.get("before_snapshot_id"),
            after_snapshot_id: r.get("after_snapshot_id"),
        });
    }
    for r in rows(
        db,
        "SELECT * FROM tier1_evals WHERE run_id = $1 ORDER BY group_id, detector_id",
        run_id,
    )
    .await
    {
        records.push(Record::Tier1Eval {
            group_id: r.get("group_id"),
            detector_id: r.get("detector_id"),
            eval: Tier1Eval {
                outcome: named(&r, "outcome").unwrap(),
                conditions: ["c1", "c2", "c3", "c4", "c5"].map(|c| r.get(c)),
            },
        });
    }
    for r in rows(
        db,
        "SELECT * FROM book_snapshots WHERE run_id = $1 ORDER BY snapshot_id",
        run_id,
    )
    .await
    {
        records.push(Record::BookSnapshot(Box::new(BookSnapshot {
            snapshot_id: r.get("snapshot_id"),
            token_id: TokenId::new(r.get::<String, _>("token_id")),
            purpose: named(&r, "purpose").unwrap(),
            exchange_ts: r.get("exchange_ts"),
            recv_ts: r.get("recv_ts"),
            bids: serde_json::from_value(r.get("bids")).unwrap(),
            asks: serde_json::from_value(r.get("asks")).unwrap(),
        })));
    }
    let marks = rows(
        db,
        "SELECT * FROM marks WHERE run_id = $1 ORDER BY mark_id",
        run_id,
    )
    .await;
    records.extend(
        marks
            .iter()
            .map(|r| Record::MarkScheduled(read_mark(r).unwrap())),
    );
    for r in rows(
        db,
        "SELECT * FROM marks WHERE taken_run_id = $1 ORDER BY mark_id",
        run_id,
    )
    .await
    {
        records.push(Record::MarkTaken {
            mark_id: r.get("mark_id"),
            taken_at: r.get("taken_at"),
            result: MarkResult {
                status: named(&r, "status").unwrap(),
                mid: opt_price(&r, "mid"),
                best_bid: opt_price(&r, "best_bid"),
                best_ask: opt_price(&r, "best_ask"),
                payout: opt_price(&r, "payout"),
                source: optional(&r, "source"),
            },
        });
    }
    for r in rows(
        db,
        "SELECT * FROM resolutions WHERE run_id = $1 ORDER BY resolved_at",
        run_id,
    )
    .await
    {
        records.push(Record::Resolution {
            condition_id: ConditionId::new(r.get::<String, _>("condition_id")),
            winning_token: r
                .get::<Option<String>, _>("winning_token")
                .map(TokenId::new),
            payout_yes: price(r.get("payout_yes")),
            payout_no: price(r.get("payout_no")),
            resolved_at: r.get("resolved_at"),
            source: named(&r, "source").unwrap(),
        });
    }
    for r in rows(
        db,
        "SELECT * FROM metrics WHERE run_id = $1 ORDER BY record_no",
        run_id,
    )
    .await
    {
        records.push(Record::Metric(Metric {
            name: r.get("name"),
            at: r.get("at"),
            value: r.get("value"),
            labels: serde_json::from_value::<BTreeMap<String, String>>(r.get("labels")).unwrap(),
        }));
    }
    records
}

#[tokio::test]
async fn the_migrations_apply_undo_and_apply_again() {
    with_db(|TestDb { db, .. }| async move {
        let tables = async || -> BTreeSet<String> {
            let names: Vec<String> = sqlx::query_scalar(
                "SELECT table_name::text FROM information_schema.tables
                 WHERE table_schema = current_schema() AND table_name <> '_sqlx_migrations'",
            )
            .fetch_all(db.pool())
            .await
            .unwrap();
            names.into_iter().collect()
        };
        let all = tables().await;
        let expected = [
            "runs",
            "markets",
            "market_fees",
            "print_groups",
            "tier1_evals",
            "book_snapshots",
            "marks",
            "resolutions",
            "metrics",
        ];
        assert_eq!(all, expected.map(String::from).into());
        MIGRATIONS.undo(db.pool(), 0).await.unwrap();
        assert!(tables().await.is_empty());
        MIGRATIONS.run(db.pool()).await.unwrap();
        assert_eq!(tables().await, all);
        // Every table says which run wrote a row.
        let with_run = count(
            &db,
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema = current_schema() AND column_name = 'run_id'",
        )
        .await;
        assert_eq!(with_run, 9);
    })
    .await;
}

#[tokio::test]
async fn every_record_reads_back_equal() {
    with_db(|TestDb { db, .. }| async move {
        let records = one_of_each();
        let batch = numbered(&records);
        assert_eq!(
            write_batch(db.pool(), "r-1", &batch).await.unwrap(),
            Written::default()
        );
        assert_eq!(read_back(&db, "r-1").await, records);
        // Again: nothing changes, nothing doubles.
        write_batch(db.pool(), "r-1", &batch).await.unwrap();
        assert_eq!(read_back(&db, "r-1").await, records);
        // Decimals are stored as given, not as something that prints like it.
        let shares = count(
            &db,
            "SELECT count(*) FROM print_groups
             WHERE shares = 12345678901234.654321 AND notional = 99999999999999.999999",
        )
        .await;
        assert_eq!(shares, 2);
    })
    .await;
}

/// The records file is the recovery copy: whatever is stored must also survive it.
#[test]
fn every_record_survives_the_records_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = JsonlSink::create(dir.path(), "r-1").unwrap();
    let records = one_of_each();
    for record in &records {
        sink.write(record).unwrap();
    }
    sink.flush().unwrap();
    let text = std::fs::read_to_string(sink.path()).unwrap();
    let read: Vec<Record> = text
        .lines()
        .map(|line| {
            let line: crate::sink::StoredLine = serde_json::from_str(line).unwrap();
            assert_eq!(line.run_id, "r-1");
            line.record
        })
        .collect();
    assert_eq!(read, records);
}

#[tokio::test]
async fn a_market_keeps_its_first_sighting_and_latest_details() {
    with_db(|TestDb { db, .. }| async move {
        let seen = |at: i64, question: &str| {
            let mut market = live_market(1);
            market.info.question = question.into();
            Record::Market {
                seen_at: t(at),
                market: Box::new(market),
            }
        };
        let state = async || -> (UtcMicros, UtcMicros, String, String) {
            sqlx::query_as("SELECT first_seen_at, seen_at, question, run_id FROM markets")
                .fetch_one(db.pool())
                .await
                .unwrap()
        };
        // Two in one batch, then an older one, then a newer one.
        let batch = numbered(&[seen(20, "b"), seen(30, "c"), seen(25, "x")]);
        write_batch(db.pool(), "r-2", &batch).await.unwrap();
        assert_eq!(state().await, (t(20), t(30), "c".into(), "r-2".into()));
        write_batch(db.pool(), "r-1", &numbered(&[seen(10, "a")]))
            .await
            .unwrap();
        assert_eq!(state().await, (t(10), t(30), "c".into(), "r-2".into()));
        // A question with a character Postgres has no place for.
        write_batch(db.pool(), "r-3", &numbered(&[seen(40, "d\0")]))
            .await
            .unwrap();
        assert_eq!(
            state().await,
            (t(10), t(40), "d\u{fffd}".into(), "r-3".into())
        );
    })
    .await;
}

#[tokio::test]
async fn nonsense_from_a_remote_service_is_stored_as_near_as_it_fits() {
    with_db(|TestDb { db, .. }| async move {
        let mut market = live_market(1);
        market.info.liquidity_usd = Some(Decimal::MAX);
        market.info.tick_size = Some(Decimal::MIN);
        market.info.end_date = Some(UtcMicros::MAX_UTC);
        market.info.start_date = Some(UtcMicros::MIN_UTC);
        let mut group = full_measurement();
        group.vol24h = Usd::new(Decimal::MAX);
        group.first_exchange_ts = UtcMicros::MAX_UTC;
        let records = [
            Record::Market {
                seen_at: t(1),
                market: Box::new(market),
            },
            Record::MarketFees {
                condition_id: condition(1),
                fees: FeeParams {
                    rate: dec!(1e20),
                    exponent: u32::MAX,
                    source: FeeSource::Clob,
                    seen_at: t(1),
                },
                fee_exponent_unverified: true,
            },
            Record::PrintGroup {
                group_id: id(1),
                measurement: Box::new(group),
                before_snapshot_id: None,
                after_snapshot_id: None,
            },
        ];
        write_batch(db.pool(), "r-1", &numbered(&records))
            .await
            .unwrap();
        let stored: Vec<Decimal> = sqlx::query_scalar(
            "SELECT liquidity_usd FROM markets UNION ALL SELECT tick_size FROM markets
             UNION ALL SELECT rate FROM market_fees UNION ALL SELECT vol24h FROM print_groups",
        )
        .fetch_all(db.pool())
        .await
        .unwrap();
        let most = dec!(99999999999999.999999);
        assert_eq!(stored, [most, -most, dec!(9999.999999), most]);
    })
    .await;
}

#[tokio::test]
async fn the_earliest_result_of_a_mark_wins() {
    with_db(|TestDb { db, .. }| async move {
        let state = async || -> (String, Option<String>, Option<UtcMicros>) {
            sqlx::query_as("SELECT status, taken_run_id, taken_at FROM marks")
                .fetch_one(db.pool())
                .await
                .unwrap()
        };
        let scheduled = Record::MarkScheduled(mark(1, Horizon::H1));
        write_batch(
            db.pool(),
            "r-1",
            &numbered(std::slice::from_ref(&scheduled)),
        )
        .await
        .unwrap();
        assert_eq!(state().await, ("pending".into(), None, None));
        // The next run found it overdue; the first run's file is imported later.
        let missed = [took(1, 90, MarkStatus::Untrusted)];
        write_batch(db.pool(), "r-2", &numbered(&missed))
            .await
            .unwrap();
        let first = [scheduled, took(1, 60, MarkStatus::OneSided)];
        write_batch(db.pool(), "r-1", &numbered(&first))
            .await
            .unwrap();
        let expected = ("one_sided".into(), Some("r-1".into()), Some(t(60)));
        assert_eq!(state().await, expected);
        write_batch(db.pool(), "r-2", &numbered(&missed))
            .await
            .unwrap();
        assert_eq!(state().await, expected);
        // A result for a mark that is not there is reported.
        let stray = [
            took(1, 60, MarkStatus::OneSided),
            took(9, 1, MarkStatus::Ok),
        ];
        let written = write_batch(db.pool(), "r-2", &numbered(&stray))
            .await
            .unwrap();
        assert_eq!(written.unknown_marks, 1);
    })
    .await;
}

#[tokio::test]
async fn ten_thousand_records_are_all_stored_by_a_clean_shutdown() {
    with_db(|TestDb { db, .. }| async move {
        let mut sink = PgSink::start(db.clone(), "r-1");
        for n in 0..10_000 {
            sink.write(&metric(n)).unwrap();
        }
        let started = Instant::now();
        timeout(crate::runtime::SHUTDOWN_LIMIT, sink.close())
            .await
            .expect("within the shutdown limit")
            .unwrap();
        tracing::info!(elapsed = ?started.elapsed(), "drained");
        let stored = count(
            &db,
            "SELECT count(*) FROM metrics WHERE record_no = value AND run_id = 'r-1'",
        )
        .await;
        assert_eq!(stored, 10_000);
        assert!(sink.write(&metric(0)).is_err(), "closed is closed");
    })
    .await;
}

#[tokio::test]
async fn rows_do_not_wait_for_a_full_batch() {
    with_db(|TestDb { db, .. }| async move {
        let mut sink = PgSink::start(db.clone(), "r-1");
        sink.write(&metric(0)).unwrap();
        let started = Instant::now();
        while count(&db, "SELECT count(*) FROM metrics").await == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "never stored");
            sleep(Duration::from_millis(20)).await;
        }
        sink.close().await.unwrap();
    })
    .await;
}

/// A Postgres that can be cut off.
struct Proxy {
    port: u16,
    up: watch::Sender<bool>,
    /// Connections made to it, whether it was up or not.
    connections: Arc<AtomicUsize>,
}

impl Proxy {
    async fn start(options: &PgConnectOptions) -> Self {
        assert!(
            options.get_socket().is_none(),
            "the outage tests need a TCP address in {URL_VAR}"
        );
        let target = (options.get_host().to_owned(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (up, state) = watch::channel(true);
        let connections = Arc::new(AtomicUsize::new(0));
        let counter = connections.clone();
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let mut state = state.clone();
                let target = target.clone();
                tokio::spawn(async move {
                    if !*state.borrow_and_update() {
                        return;
                    }
                    let Ok(mut server) = TcpStream::connect(target).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = state.wait_for(|up| !up) => {}
                    }
                });
            }
        });
        Self {
            port,
            up,
            connections,
        }
    }

    async fn open(&self, options: PgConnectOptions) -> Db {
        Db::open_with(options.host("127.0.0.1").port(self.port))
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn the_writer_catches_up_after_an_outage_without_duplicates() {
    with_db(|TestDb { db, options }| async move {
        let proxy = Proxy::start(&options).await;
        let mut sink = PgSink::start(proxy.open(options).await, "r-1");
        let connections = || proxy.connections.load(Ordering::SeqCst);
        let before = connections();
        let mut written = 0;
        let mut write = |sink: &mut PgSink, rows: i64| {
            for _ in 0..rows {
                sink.write(&metric(written)).unwrap();
                written += 1;
            }
        };
        // Cut off five times, at different moments of a batch being written.
        for pause in [5, 260, 265, 280, 300] {
            write(&mut sink, 1500);
            sleep(Duration::from_millis(pause)).await;
            proxy.up.send_replace(false);
            write(&mut sink, 500);
            sleep(Duration::from_millis(150)).await;
            sink.flush().expect("an outage is no failure");
            proxy.up.send_replace(true);
        }
        timeout(Duration::from_secs(20), sink.close())
            .await
            .expect("caught up")
            .unwrap();
        assert!(
            connections() >= before + 5,
            "every cut was noticed: {} connections",
            connections() - before
        );
        let distinct = count(&db, "SELECT count(DISTINCT value) FROM metrics").await;
        assert_eq!(distinct, written);
        assert_eq!(count(&db, "SELECT count(*) FROM metrics").await, written);
    })
    .await;
}

#[tokio::test]
async fn a_full_queue_refuses_rows_and_the_file_has_them() {
    with_db(|TestDb { db, options }| async move {
        let proxy = Proxy::start(&options).await;
        let through = proxy.open(options).await;
        proxy.up.send_replace(false);
        let dir = tempfile::tempdir().unwrap();
        let file = JsonlSink::create(dir.path(), "r-1").unwrap();
        let path = file.path().to_owned();
        let mut sink = TeeSink {
            file,
            other: Box::new(PgSink::with_queue(through, "r-1", 100)),
        };
        sink.write(&run_info("r-1", 0)).unwrap();
        // The writer holds up to a batch; the queue is full soon after.
        let refused = async {
            for n in 0.. {
                if let Err(error) = sink.write(&metric(n)) {
                    return (n, error);
                }
                tokio::task::yield_now().await;
            }
            unreachable!()
        };
        let (n, error) = timeout(Duration::from_secs(10), refused).await.unwrap();
        assert!(n >= 100, "refused at {n}");
        // Later rows are refused too, though there may be room again: no hole.
        proxy.up.send_replace(true);
        sleep(Duration::from_secs(1)).await;
        assert!(sink.write(&metric(n + 1)).is_err());
        assert_eq!(
            count(&db, "SELECT max(record_no) + 1 - count(*) FROM metrics").await,
            1,
            "from the row after the run's own to the last before the refused one"
        );
        assert!(error.to_string().contains("pmlive import"), "{error}");
        assert!(sink.close().await.is_err(), "some rows are missing");
        // Every row, the refused ones too, is in the file.
        let imported = import(&db, &[path]).await.unwrap();
        let metrics = imported
            .counts
            .iter()
            .find(|c| c.rows == "metrics")
            .unwrap();
        assert_eq!(
            (metrics.in_files, metrics.in_database),
            (n as u64 + 2, n as u64 + 2)
        );
    })
    .await;
}

#[tokio::test]
async fn giving_up_on_closing_stops_the_writer() {
    with_db(|TestDb { db, options }| async move {
        let proxy = Proxy::start(&options).await;
        let mut sink = PgSink::start(proxy.open(options).await, "r-1");
        proxy.up.send_replace(false);
        sink.write(&metric(0)).unwrap();
        let closing = timeout(Duration::from_millis(400), sink.close()).await;
        assert!(closing.is_err(), "nothing can be stored");
        drop(sink);
        proxy.up.send_replace(true);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(count(&db, "SELECT count(*) FROM metrics").await, 0);
    })
    .await;
}

#[tokio::test]
async fn a_cancelled_statement_is_retried() {
    with_db(|TestDb { db, .. }| async move {
        // A lock held for a while, on a connection that gives up on it at once.
        let mut held = db.pool().begin().await.unwrap();
        held.execute("LOCK TABLE metrics").await.unwrap();
        for limit in ["lock_timeout", "statement_timeout"] {
            let mut tx = db.pool().begin().await.unwrap();
            let set: &'static str = match limit {
                "lock_timeout" => "SET LOCAL lock_timeout = '10ms'",
                _ => "SET LOCAL statement_timeout = '10ms'",
            };
            tx.execute(set).await.unwrap();
            let refusal = tx.execute("SELECT * FROM metrics").await.unwrap_err();
            assert!(DbError::Sql(refusal).is_transient(), "{limit}");
        }
    })
    .await;
}

#[tokio::test]
async fn a_refused_statement_stops_the_writer() {
    with_db(|TestDb { db, .. }| async move {
        db.pool().execute("DROP TABLE metrics").await.unwrap();
        let mut sink = PgSink::start(db, "r-1");
        sink.write(&metric(0)).unwrap();
        let started = Instant::now();
        let error = loop {
            if let Err(error) = sink.flush() {
                break error;
            }
            assert!(started.elapsed() < Duration::from_secs(5), "never noticed");
            sleep(Duration::from_millis(20)).await;
        };
        assert!(error.to_string().contains("metrics"), "{error}");
        assert!(sink.write(&metric(1)).is_err());
        assert!(sink.close().await.is_err());
    })
    .await;
}

#[test]
fn only_outages_are_retried() {
    for error in [
        sqlx::Error::PoolTimedOut,
        sqlx::Error::Io(std::io::Error::other("reset")),
        sqlx::Error::WorkerCrashed,
    ] {
        assert!(DbError::Sql(error).is_transient());
    }
    for error in [sqlx::Error::RowNotFound, sqlx::Error::PoolClosed] {
        assert!(!DbError::Sql(error).is_transient());
    }
}

#[tokio::test]
async fn a_bad_url_is_refused_without_repeating_it() {
    let error = Db::open("postgres://user:hunter2@host:port/db")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(URL_VAR), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
}

/// Writes a records file; `tail` follows the last line as it is.
fn records_file(dir: &Path, run_id: &str, records: &[Record], tail: &str) -> PathBuf {
    let mut sink = JsonlSink::create(dir, run_id).unwrap();
    for record in records {
        sink.write(record).unwrap();
    }
    sink.flush().unwrap();
    let path = sink.path().to_owned();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(tail.as_bytes()).unwrap();
    path
}

fn in_files_and_database(imported: &Imported) -> BTreeMap<&'static str, (u64, u64)> {
    imported
        .counts
        .iter()
        .map(|c| (c.rows, (c.in_files, c.in_database)))
        .collect()
}

#[tokio::test]
async fn importing_twice_changes_nothing() {
    with_db(|TestDb { db, .. }| async move {
        let dir = tempfile::tempdir().unwrap();
        let first = one_of_each();
        // The second run took a mark the first left, and saw the same market again.
        let second = [
            run_info("r-2", 1000),
            took(7, CLOSED + 24 * HOUR, MarkStatus::OneSided),
            Record::Market {
                seen_at: t(5000),
                market: Box::new(live_market(1)),
            },
            metric(1),
        ];
        let paths = [
            // In the wrong order, and one cut off in the middle of a line.
            records_file(dir.path(), "r-2", &second, "{\"run_id\":\"r-2\",\"rec"),
            records_file(dir.path(), "r-1", &first, ""),
            records_file(dir.path(), "r-3", &[], ""),
        ];
        let once = import(&db, &paths).await.unwrap();
        assert_eq!(once.run_ids, ["r-1", "r-2"]);
        assert_eq!(once.unknown_marks, 0);
        let counts = in_files_and_database(&once);
        assert_eq!(counts["runs"], (2, 2));
        assert_eq!(counts["markets"], (3, 2), "one row per market");
        assert_eq!(counts["market_fees"], (1, 1));
        assert_eq!(counts["print_groups"], (2, 2));
        assert_eq!(counts["tier1_evals"], (2, 2));
        assert_eq!(counts["book_snapshots"], (2, 2));
        assert_eq!(counts["marks"], (3, 3));
        assert_eq!(counts["marks taken"], (3, 3));
        assert_eq!(counts["resolutions"], (2, 2));
        assert_eq!(counts["metrics"], (3, 3));
        assert_eq!(import(&db, &paths).await.unwrap(), once);
    })
    .await;
}

#[tokio::test]
async fn more_rows_than_a_batch_are_imported() {
    with_db(|TestDb { db, .. }| async move {
        let dir = tempfile::tempdir().unwrap();
        let records: Vec<Record> = std::iter::once(run_info("r-1", 0))
            .chain((1..2500).map(metric))
            .collect();
        let path = records_file(dir.path(), "r-1", &records, "");
        let counts = in_files_and_database(&import(&db, &[path]).await.unwrap());
        assert_eq!(counts["metrics"], (2499, 2499));
        // Numbered as the live writer numbers them.
        let same = count(&db, "SELECT count(*) FROM metrics WHERE record_no = value").await;
        assert_eq!(same, 2499);
    })
    .await;
}

#[tokio::test]
async fn files_that_are_not_whole_records_files_are_refused() {
    with_db(|TestDb { db, .. }| async move {
        let dir = tempfile::tempdir().unwrap();
        let run = run_info("r-1", 0);
        let garbled = records_file(dir.path(), "r-1", std::slice::from_ref(&run), "{\n{}\n");
        assert!(matches!(
            import(&db, &[garbled]).await,
            Err(ImportError::Line { line: 2, .. })
        ));
        let old = records_file(dir.path(), "r-0", &[metric(0)], "");
        assert!(matches!(
            import(&db, &[old]).await,
            Err(ImportError::NoRun { .. })
        ));
        let text = json!({"run_id": "r-9", "record": metric(0)}).to_string() + "\n";
        let mixed = records_file(dir.path(), "r-2", &[run_info("r-2", 0)], &text);
        assert!(matches!(
            import(&db, &[mixed]).await,
            Err(ImportError::OtherRun { line: 2, .. })
        ));
    })
    .await;
}

fn records_of(actions: Vec<Action>) -> impl Iterator<Item = Record> {
    actions.into_iter().filter_map(|action| match action {
        Action::Persist(record) => Some(record),
        _ => None,
    })
}

/// Stopped 30 minutes after a candidate, started again after 2 hours.
#[tokio::test]
async fn a_restart_keeps_the_marks_still_to_come() {
    with_db(|TestDb { db, .. }| async move {
        // Everything an engine asks to store while `during` runs goes through a live writer.
        async fn run(db: &Db, run_id: &str, during: impl FnOnce(&mut Harness) -> Vec<Action>) {
            let mut h = Harness::of_run(run_id, EngineConfig::default(), vec![d1()]);
            let mut sink = PgSink::start(db.clone(), run_id);
            for record in records_of(during(&mut h)) {
                sink.write(&record).unwrap();
            }
            sink.close().await.unwrap();
        }
        run(&db, "r-1", |h| {
            let mut actions = Vec::new();
            actions.extend(h.add(CLOSED - 2000, &[1]));
            actions.extend(h.up(CLOSED - 1500, &[yes(1), no(1)]));
            actions.extend(sweep(h, "1000"));
            actions.extend(tick(h, CLOSED + 15 * MIN));
            actions.extend(h.feed(CLOSED + 30 * MIN, Event::Tick));
            actions
        })
        .await;

        let restored = db.pending_marks().await.unwrap();
        let horizons: Vec<Horizon> = restored.marks.iter().map(|m| m.horizon).collect();
        assert_eq!(
            horizons,
            [Horizon::H1, Horizon::H6, Horizon::H24, Horizon::Resolution],
            "in the order they are due"
        );
        assert_eq!(
            restored.markets,
            [RestoredMarket {
                condition_id: condition(1),
                tokens: live_market(1).info.tokens,
                outcome_order: live_market(1).outcome_order,
            }]
        );
        run(&db, "r-2", |h| {
            let start = CLOSED + 2 * HOUR;
            let mut actions = h.feed(start, Event::MarksRestored(restored));
            track(h, vec![live_market(1)], start + 1000);
            snapshot(h, &yes(1), "0.40", Some("0.44"), CLOSED + 6 * HOUR - 500);
            actions.extend(tick(h, CLOSED + 6 * HOUR));
            let paid = answer(1, ResolutionStatus::Resolved, &[1_000_000, 0]);
            actions.extend(h.feed(CLOSED + 6 * HOUR + 1000, paid));
            actions
        })
        .await;

        type Row = (
            String,
            String,
            Option<String>,
            Option<Decimal>,
            Option<Decimal>,
        );
        let marks: Vec<Row> = sqlx::query_as(
            "SELECT horizon, status, taken_run_id, mid, payout FROM marks
                 ORDER BY due_at NULLS LAST",
        )
        .fetch_all(db.pool())
        .await
        .unwrap();
        let row = |horizon: &str, status: &str, by: Option<&str>, mid, payout| {
            (
                horizon.into(),
                status.into(),
                by.map(String::from),
                mid,
                payout,
            )
        };
        assert_eq!(
            marks,
            [
                row("15m", "ok", Some("r-1"), Some(dec!(0.23)), None),
                row("1h", "untrusted", Some("r-2"), None, None),
                row("6h", "ok", Some("r-2"), Some(dec!(0.42)), None),
                row("24h", "pending", None, None, None),
                row("resolution", "ok", Some("r-2"), None, Some(dec!(1))),
            ]
        );
        let left = db.pending_marks().await.unwrap();
        assert_eq!(left.marks.len(), 1);
        assert!(left.markets.is_empty(), "nothing waits for its resolution");
    })
    .await;
}

#[test]
fn records_never_carry_the_connection_string() {
    // `runs.config` is the config files; this is what would put a secret in it.
    let config = serde_json::to_value(crate::config::Config::default()).unwrap();
    fn keys(value: &Value, out: &mut Vec<String>) {
        if let Value::Object(fields) = value {
            for (key, value) in fields {
                out.push(key.to_lowercase());
                keys(value, out);
            }
        }
    }
    let mut names = Vec::new();
    keys(&config, &mut names);
    assert!(names.len() > 20);
    for word in ["database", "postgres", "password", "url", "secret"] {
        assert!(names.iter().all(|name| !name.contains(word)), "{word}");
    }
}
