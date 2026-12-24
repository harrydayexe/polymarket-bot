//! End to end on real sockets and real time (short timings): a fake market channel, fake
//! Gamma and CLOB, and a Data API stub.

use std::sync::Mutex;

use async_trait::async_trait;
use marcasite::{gamma::Market, types::ConditionId};
use pm_core::{
    book::{LevelChange, OrderBook},
    test_util::{
        fake_ws::{FakeConn, FakeServer, TIMEOUT},
        gamma_market,
    },
    units::Price,
};
use rust_decimal::Decimal;
use serde_json::json;
use tokio::time::{sleep, timeout};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

use super::*;
use crate::{
    action::{Horizon, Mark, MarkStatus, Metric, RegistryHint, ResolvedBy, SubjectKind},
    detect::{MeasurementFlag, Tier1Outcome},
    engine::books::Distrust,
    engine_log::LogReader,
    event::Envelope,
    sink::{JsonlSink, MemorySink, StoredLine, TeeSink},
    test_support::{book_json, no, price_change_json, yes},
};

struct OneMarket(Mutex<Vec<Market>>);

#[async_trait]
impl MarketSource for OneMarket {
    async fn open_markets(&self) -> Result<Vec<Market>> {
        Ok(self.0.lock().unwrap().clone())
    }
    async fn markets(&self, _: &[ConditionId]) -> Result<Vec<Market>> {
        Ok(vec![])
    }
}

struct NoClob;

#[async_trait]
impl ClobFees for NoClob {
    async fn fee_details(&self, _: &ConditionId) -> Result<Option<(Decimal, u32)>> {
        Ok(None)
    }
}

async fn data_api() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(path("/v2/trades"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"data": [], "pagination": {"limit": 1000, "offset": 0, "has_more": false}}),
        ))
        .mount(&server)
        .await;
    // Market 1 resolved to No, says the first poll.
    Mock::given(path("/v2/resolutions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [{
            "condition_id": pm_core::test_util::condition_id(1),
            "status": "resolved",
            "extended_review": false, "was_disputed": false, "new_version_q": false,
            "transaction_hash": "", "log_index": "",
            "last_update_timestamp": "2026-12-01T00:00:00Z",
            "payouts": [0, 1_000_000],
            "resolved_at": "2026-12-01T00:00:00Z",
        }]})))
        .mount(&server)
        .await;
    server
}

fn config(server: &FakeServer, data_dir: &std::path::Path) -> Config {
    let mut config = Config::default();
    config.run.data_dir = data_dir.into();
    config.endpoints.ws = server.url();
    config.ingest.min_liquidity_usd = Decimal::from(1000);
    config.ingest.reconnect_initial_backoff = Duration::from_millis(20);
    config.ingest.reconnect_max_backoff = Duration::from_millis(50);
    config.ingest.reconnect_stable_after = Duration::from_millis(100);
    config.ingest.heartbeat_interval = Duration::from_millis(500);
    config.ingest.idle_timeout = Duration::from_secs(3);
    config.ingest.resnapshot_after_decode_error = Duration::from_millis(300);
    config.sync();
    config
}

/// The next message from the client that is not a subscription snapshot request we ignore.
async fn recv(conn: &mut FakeConn) -> serde_json::Value {
    timeout(TIMEOUT, conn.recv_json())
        .await
        .expect("a client message in time")
}

fn send_books(conn: &FakeConn, at_ms: i64) {
    conn.send(
        &json!([
            book_json(&yes(1), &[("0.40", "100")], &[("0.42", "80")], at_ms),
            book_json(&no(1), &[("0.58", "80")], &[("0.60", "100")], at_ms),
        ])
        .to_string(),
    );
}

#[tokio::test]
async fn ingest_end_to_end_with_a_decode_error_a_reconnect_and_a_replay() {
    let mut server = FakeServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(config(&server, dir.path()));
    let engine_config = config.engine.clone();
    let variants = Variants::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/variants.toml"),
    )
    .unwrap();
    let data = data_api().await;
    let sources = Sources {
        markets: Arc::new(OneMarket(Mutex::new(vec![gamma_market(
            1,
            json!({"feeSchedule": {"rate": 0.04, "exponent": 1}}),
        )]))),
        clob: Arc::new(NoClob),
        data_bulk: DataClient::builder().base_url(data.uri()).build().unwrap(),
    };
    let table = FeeTable::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/fee_schedule_history.toml"),
    )
    .unwrap();
    let sink = MemorySink::default();
    let token = CancellationToken::new();
    let clock: SharedClock = Arc::new(pm_core::clock::SystemClock);
    // Left pending by a run before this one, and due while nothing ran.
    let overdue = Mark {
        mark_id: uuid::Uuid::from_u128(1),
        subject_kind: SubjectKind::Group,
        subject_id: uuid::Uuid::from_u128(2),
        condition_id: crate::test_support::condition(7),
        token_id: yes(7),
        horizon: Horizon::H1,
        anchor_at: pm_core::test_util::t(0),
        due_at: Some(pm_core::test_util::t(3_600_000)),
    };
    let setup = RunSetup {
        run_id: "r-test".into(),
        mode: RunMode::Shadow,
        config,
        variants: variants.clone(),
        fee_table: table,
        restored: RestoredMarks {
            marks: vec![overdue.clone()],
            markets: vec![],
        },
    };
    let run = tokio::spawn(run(
        setup,
        clock,
        sources,
        Box::new(sink.clone()),
        token.clone(),
    ));

    // Subscribed to both tokens with custom features.
    let mut conn = server.accept().await;
    let subscription = recv(&mut conn).await;
    assert_eq!(subscription["assets_ids"], json!([yes(1), no(1)]));

    // Snapshots, then 50 changes to the YES book.
    send_books(&conn, 1000);
    let mut expected = OrderBook::from_ws_book(
        &serde_json::from_value(book_json(
            &yes(1),
            &[("0.40", "100")],
            &[("0.42", "80")],
            1000,
        ))
        .unwrap(),
    );
    for i in 0..50i64 {
        let price = format!("0.{}", 30 + (i % 20));
        let size = (i * 2 % 9).to_string();
        let side = if i % 20 < 11 { "BUY" } else { "SELL" };
        let frame = price_change_json(&[(&yes(1), &price, &size, side)], 1001 + i);
        let event: marcasite::ws::PriceChangeEvent = serde_json::from_value(frame.clone()).unwrap();
        for change in &event.price_changes {
            expected
                .apply_in_place(&LevelChange::from_price_change(change, event.timestamp).unwrap());
        }
        conn.send(&frame.to_string());
    }

    // An undecodable frame: no book follows within the delay, so the engine resubscribes.
    conn.send(r#"{"event_type":"price_change","market":"0xabc","price_changes":"lost","timestamp":"1060"}"#);
    let unsubscribe = recv(&mut conn).await;
    assert_eq!(unsubscribe["operation"], "unsubscribe", "{unsubscribe}");
    let resubscribe = recv(&mut conn).await;
    assert_eq!(resubscribe["operation"], "subscribe", "{resubscribe}");
    let mut tokens: Vec<String> =
        serde_json::from_value(resubscribe["assets_ids"].clone()).unwrap();
    tokens.sort();
    assert_eq!(tokens, [yes(1).to_string(), no(1).to_string()]);
    // The snapshots the server sends on resubscribing restore trust.
    send_books(&conn, 2000);
    for i in 0..50i64 {
        let frame = price_change_json(
            &[(
                &yes(1),
                &format!("0.{}", 30 + (i % 20)),
                &(i * 2 % 9).to_string(),
                if i % 20 < 11 { "BUY" } else { "SELL" },
            )],
            2001 + i,
        );
        conn.send(&frame.to_string());
    }

    // The connection drops; the channel reconnects and the books arrive a moment later.
    sleep(Duration::from_millis(200)).await;
    conn.close();
    let mut conn = server.accept().await;
    let subscription = recv(&mut conn).await;
    assert_eq!(subscription["assets_ids"], json!([yes(1), no(1)]));
    sleep(Duration::from_millis(300)).await;
    send_books(&conn, 3000);
    sleep(Duration::from_millis(300)).await;

    // A sweep of the best ask at today's times, the book it leaves, and a trade from 1970.
    let now = chrono::Utc::now().timestamp_millis();
    let market = pm_core::test_util::condition_id(1);
    let trade = |price: &str, size: &str, tx: &str, at_ms: i64| {
        json!({
            "event_type": "last_trade_price", "asset_id": yes(1), "market": market,
            "price": price, "size": size, "side": "BUY",
            "timestamp": at_ms.to_string(), "transaction_hash": tx,
        })
        .to_string()
    };
    let asks = [("0.21", "1000"), ("0.24", "1000"), ("0.26", "1000")];
    conn.send(&json!([book_json(&yes(1), &[("0.19", "500")], &asks, now)]).to_string());
    conn.send(&trade("0.21", "1000", "0xa", now + 10));
    conn.send(&trade("0.24", "500", "0xa", now + 11));
    conn.send(
        &price_change_json(
            &[
                (&yes(1), "0.21", "0", "SELL"),
                (&yes(1), "0.24", "500", "SELL"),
                (&yes(1), "0.22", "500", "BUY"),
            ],
            now + 12,
        )
        .to_string(),
    );
    conn.send(&trade("0.24", "10", "0xb", 4000));
    sleep(Duration::from_millis(600)).await;

    token.cancel();
    let outcome = timeout(SHUTDOWN_LIMIT + TIMEOUT, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let engine = &outcome.engine;
    assert!(
        engine.book(&yes(1)).unwrap().is_trusted() && engine.book(&no(1)).unwrap().is_trusted()
    );

    // Replay the engine log through a fresh engine, checking trust along the way.
    let envelopes: Vec<Envelope> = LogReader::open(outcome.log_files.clone())
        .map(Result::unwrap)
        .collect();
    assert_eq!(envelopes.len() as u64, engine.seq());
    assert_eq!(envelopes[0].event.name(), "marks_restored");
    let engine_like_the_run =
        || Engine::new(engine_config.clone(), "r-test", variants.detectors.clone()).unwrap();
    let mut replay = engine_like_the_run();
    let mut second = engine_like_the_run();
    let mut replayed = Vec::new();
    let mut saw = Vec::new();
    let mut resnapshots = 0;
    for envelope in envelopes {
        let name = envelope.event.name();
        if name == "conn_decode_error" {
            // The book after the first 50 changes equals one rebuilt from the same messages.
            let book = &replay.book(&yes(1)).unwrap().current().unwrap().book;
            assert!(
                book.same_levels(&expected),
                "{:?}",
                book.differences(&expected)
            );
        }
        let a = replay.step(envelope.clone()).unwrap();
        let b = second.step(envelope).unwrap();
        assert_eq!(a, b, "replays are deterministic");
        replayed.extend(a.clone());
        resnapshots += a
            .iter()
            .filter(|action| matches!(action, Action::Resnapshot { .. }))
            .count();
        let distrust = replay.book(&yes(1)).and_then(|book| book.distrust());
        if matches!(
            name,
            "conn_up" | "conn_down" | "conn_decode_error" | "ws_book"
        ) {
            saw.push((name, distrust));
        }
    }
    assert_eq!(
        resnapshots, 1,
        "the replay asks for the same resnapshot as the run"
    );
    assert!(
        replay
            .book(&yes(1))
            .unwrap()
            .current()
            .unwrap()
            .book
            .same_levels(&engine.book(&yes(1)).unwrap().current().unwrap().book)
    );
    let trust: Vec<_> = saw.iter().map(|(name, d)| (*name, *d)).collect();
    let decode = trust
        .iter()
        .position(|(n, _)| *n == "conn_decode_error")
        .unwrap();
    assert_eq!(trust[decode].1, Some(Distrust::DecodeError));
    let down = trust.iter().position(|(n, _)| *n == "conn_down").unwrap();
    assert_eq!(trust[down].1, Some(Distrust::Disconnected));
    assert_eq!(
        trust[down + 1],
        ("conn_up", Some(Distrust::AwaitingSnapshot))
    );
    assert_eq!(
        trust.last().unwrap().1,
        None,
        "trusted again on the snapshot"
    );

    // Rows: the run first, then exactly those of the replay, ids included.
    let records = sink.records();
    let Record::Run(info) = &records[0] else {
        panic!("the first row is the run, not {:?}", records[0]);
    };
    assert_eq!(
        (info.run_id.as_str(), info.mode),
        ("r-test", RunMode::Shadow)
    );
    assert_eq!(info.config["variants"]["detector"][0]["id"], "d1");
    assert_eq!(info.config["pmlive"]["engine"]["group_window"], "250ms");
    assert_eq!(info.config_hash.len(), 64);
    assert!(!info.code_version.is_empty());
    replayed.extend(replay.finish());
    let rows = |records: Vec<&Record>| -> Vec<serde_json::Value> {
        records
            .into_iter()
            .map(|r| serde_json::to_value(r).unwrap())
            .collect()
    };
    let replayed = replayed.iter().filter_map(|action| match action {
        Action::Persist(record) => Some(record),
        _ => None,
    });
    assert_eq!(
        rows(records[1..].iter().collect()),
        rows(replayed.collect())
    );

    // The sweep was queued, with both books; the stale trade was stored and stopped nothing.
    let groups: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Record::PrintGroup {
                measurement,
                before_snapshot_id,
                after_snapshot_id,
                ..
            } => Some((measurement, before_snapshot_id, after_snapshot_id)),
            _ => None,
        })
        .collect();
    let outcomes: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Record::Tier1Eval { eval, .. } => Some(eval.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [Tier1Outcome::Queued, Tier1Outcome::Untrusted]);
    let (sweep, before, after) = groups[0];
    assert_eq!((sweep.n_prints, sweep.notional.value()), (2, 330.into()));
    assert!(before.is_some() && after.is_some());
    let (stale, before, after) = groups[1];
    assert!(stale.has_flag(MeasurementFlag::StalePrint));
    assert!(before.is_none() && after.is_none());

    // One set of marks, for the candidate; the poll of its market has settled the last.
    let marks: Vec<&Mark> = records
        .iter()
        .filter_map(|r| match r {
            Record::MarkScheduled(mark) => Some(mark),
            _ => None,
        })
        .collect();
    let horizons: Vec<Horizon> = marks.iter().map(|m| m.horizon).collect();
    assert_eq!(horizons, Horizon::ALL);
    let taken: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Record::MarkTaken {
                mark_id, result, ..
            } => Some((*mark_id, result.status, result.payout, result.source)),
            _ => None,
        })
        .collect();
    let paid = (
        marks[4].mark_id,
        MarkStatus::Ok,
        Some(Price::ZERO),
        Some(ResolvedBy::DataApi),
    );
    let missed = (overdue.mark_id, MarkStatus::Untrusted, None, None);
    assert_eq!(taken, [missed, paid]);
    assert!(
        records
            .iter()
            .any(|r| matches!(r, Record::Resolution { winning_token: Some(w), .. } if *w == no(1)))
    );
    assert_eq!(replay.pending_marks().count(), 4);

    // `pmlive replay` finds the same from the files alone, and notices a changed row.
    let store = |run_dir: &std::path::Path, records: &[Record]| {
        let mut file = JsonlSink::create(run_dir, "r-test").unwrap();
        for record in records {
            file.write(record).unwrap();
        }
        file.flush().unwrap();
        file.path().to_owned()
    };
    let engine_log = dir.path().join("engine_log");
    let whole = crate::replay::replay(&store(dir.path(), &records), &engine_log).unwrap();
    assert_eq!(
        (whole.events, whole.rows, whole.groups),
        (engine.seq(), records.len() as u64 - 1, 2)
    );
    assert_eq!(whole.beyond_the_file, 0);
    let other = tempfile::tempdir().unwrap();
    let mut changed = records.clone();
    let Some(Record::Tier1Eval { eval, .. }) = changed
        .iter_mut()
        .find(|r| matches!(r, Record::Tier1Eval { .. }))
    else {
        panic!("an evaluation was stored");
    };
    eval.outcome = Tier1Outcome::Failed;
    let error = crate::replay::replay(&store(other.path(), &changed), &engine_log).unwrap_err();
    assert!(error.to_string().contains("differs"), "{error:#}");
    let killed = tempfile::tempdir().unwrap();
    let cut = store(killed.path(), &records[..records.len() - 3]);
    let short = crate::replay::replay(&cut, &engine_log).unwrap();
    assert_eq!(short.beyond_the_file, 3);

    // And the market and its fees, a complete (empty) backfill, and metrics.
    assert!(records.iter().any(|r| matches!(r, crate::action::Record::MarketFees { fees, .. } if fees.source == pm_core::units::FeeSource::Gamma)));
    assert!(
        records
            .iter()
            .any(|r| matches!(r, crate::action::Record::Metric(m) if m.name == "decode_errors"))
    );
}

/// A second sink that refuses its second row and every later one.
struct Refuses(usize);

#[async_trait]
impl RecordSink for Refuses {
    fn write(&mut self, _: &Record) -> std::io::Result<()> {
        self.0 += 1;
        if self.0 < 2 {
            return Ok(());
        }
        Err(std::io::Error::other(format!("refused row {}", self.0)))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn the_file_gets_every_row_of_a_step_whose_second_sink_fails() {
    let dir = tempfile::tempdir().unwrap();
    let file = JsonlSink::create(dir.path(), "r-1").unwrap();
    let path = file.path().to_owned();
    let (events, _events) = mpsc::channel(8);
    let (hints, mut hinted) = mpsc::unbounded_channel();
    let (backfill, _backfill) = mpsc::unbounded_channel();
    let (polls, _polls) = mpsc::unbounded_channel();
    let mut executor = Executor {
        config: Arc::new(Config::default()),
        clock: Arc::new(pm_core::clock::SystemClock),
        events,
        slots: BTreeMap::new(),
        tracker: TaskTracker::new(),
        token: CancellationToken::new(),
        failed: Arc::new(AtomicBool::new(false)),
        hints,
        backfill,
        polls,
        sink: Box::new(TeeSink {
            file,
            other: Box::new(Refuses(0)),
        }),
    };
    let rows: Vec<Record> = (0..9)
        .map(|n| Record::Metric(Metric::new("row", pm_core::test_util::t(n), n as f64)))
        .collect();
    let mut step: Vec<Action> = rows.iter().cloned().map(Action::Persist).collect();
    step.insert(5, Action::RegistryHint(RegistryHint::NewMarket));
    let error = format!("{:#}", executor.execute(step).unwrap_err());
    assert!(error.contains("refused row 2"), "the first cause: {error}");
    assert!(hinted.try_recv().is_err(), "nothing else is carried out");
    executor.sink.close().await.unwrap();
    let stored: Vec<Record> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<StoredLine>(line).unwrap().record)
        .collect();
    assert_eq!(stored, rows);
}
