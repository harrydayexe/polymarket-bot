//! Records to rows.
//!
//! A batch is one transaction with at most a few statements per table. Each sends the table's
//! new rows as one JSON array and lets Postgres turn it into rows of that table by column name
//! (`jsonb_populate_recordset`): decimals and times travel as text, so they arrive exactly.
//!
//! Everything here can be repeated: a batch whose commit was lost with the connection is sent
//! again, and a records file can be imported twice.

use std::collections::BTreeMap;

use chrono::{DateTime, Datelike, SecondsFormat};
use marcasite::types::ConditionId;
use pm_core::units::UtcMicros;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use uuid::Uuid;

use super::DbError;
use crate::{
    action::{Mark, MarkResult, MarkStatus, Record},
    detect::Measurement,
    event::LiveMarket,
};

/// What a batch did that its caller may want to know.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Written {
    /// Results for marks the database does not have: they are lost.
    pub unknown_marks: u64,
}

/// RFC 3339 to the microsecond, which is what a timestamptz holds and what the records file has.
/// A remote time outside the years 1 to 9999 becomes the nearest inside: Postgres would refuse
/// to read it.
fn time(at: UtcMicros) -> String {
    const FIRST: Option<UtcMicros> = DateTime::from_timestamp(-62_135_596_800, 0);
    const LAST: Option<UtcMicros> = DateTime::from_timestamp(253_402_300_799, 0);
    let bound = match at.year() {
        ..1 => FIRST,
        10_000.. => LAST,
        _ => None,
    };
    let at = bound.unwrap_or(at);
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// `value`, or the nearest a numeric with `digits` digits, six of them decimals, can hold. Only
/// nonsense from a remote service is out of range, and it must not stop the run.
fn numeric(value: Decimal, digits: u32) -> Decimal {
    let limit = Decimal::from_i128_with_scale(10_i128.pow(digits) - 1, 6);
    if value.abs() <= limit {
        return value;
    }
    tracing::warn!(%value, %limit, "storing the nearest value its column can hold");
    if value.is_sign_negative() {
        -limit
    } else {
        limit
    }
}

/// For a numeric(20, 6).
fn amount(value: Decimal) -> Decimal {
    numeric(value, 20)
}

/// A batch's rows, by table.
#[derive(Default)]
struct Rows {
    runs: Vec<Value>,
    /// One per market: a statement cannot update a row twice.
    markets: BTreeMap<ConditionId, MarketRow>,
    market_fees: Vec<Value>,
    print_groups: Vec<Value>,
    tier1_evals: Vec<Value>,
    book_snapshots: Vec<Value>,
    marks: Vec<Value>,
    /// The earliest result of each mark.
    taken: BTreeMap<Uuid, (UtcMicros, Value)>,
    resolutions: Vec<Value>,
    metrics: Vec<Value>,
}

struct MarketRow {
    first_seen_at: UtcMicros,
    seen_at: UtcMicros,
    row: Value,
}

impl Rows {
    fn add(&mut self, run_id: &str, record_no: u64, record: &Record) -> Result<(), DbError> {
        match record {
            Record::Run(run) => self.runs.push(json!({
                "run_id": run.run_id,
                "started_at": time(run.started_at),
                "mode": run.mode,
                "code_version": run.code_version,
                "config_hash": run.config_hash,
                "config": run.config,
            })),
            Record::Market { seen_at, market } => self.add_market(run_id, *seen_at, market)?,
            Record::MarketFees {
                condition_id,
                fees,
                fee_exponent_unverified,
            } => self.market_fees.push(json!({
                "condition_id": condition_id,
                "seen_at": time(fees.seen_at),
                "run_id": run_id,
                "rate": numeric(fees.rate, 10),
                "exponent": fees.exponent,
                "source": fees.source,
                "fee_exponent_unverified": fee_exponent_unverified,
            })),
            Record::Resolution {
                condition_id,
                winning_token,
                payout_yes,
                payout_no,
                resolved_at,
                source,
            } => self.resolutions.push(json!({
                "condition_id": condition_id,
                "run_id": run_id,
                "winning_token": winning_token,
                "payout_yes": payout_yes,
                "payout_no": payout_no,
                "resolved_at": time(*resolved_at),
                "source": source,
            })),
            Record::PrintGroup {
                group_id,
                measurement,
                before_snapshot_id,
                after_snapshot_id,
            } => self.print_groups.push(group_row(
                run_id,
                *group_id,
                measurement,
                (*before_snapshot_id, *after_snapshot_id),
            )),
            Record::Tier1Eval {
                group_id,
                detector_id,
                eval,
            } => {
                let [c1, c2, c3, c4, c5] = eval.conditions;
                self.tier1_evals.push(json!({
                    "group_id": group_id,
                    "detector_id": detector_id,
                    "run_id": run_id,
                    "outcome": eval.outcome,
                    "c1": c1, "c2": c2, "c3": c3, "c4": c4, "c5": c5,
                }));
            }
            Record::BookSnapshot(snapshot) => self.book_snapshots.push(json!({
                "snapshot_id": snapshot.snapshot_id,
                "run_id": run_id,
                "token_id": snapshot.token_id,
                "purpose": snapshot.purpose,
                "exchange_ts": snapshot.exchange_ts.map(time),
                "recv_ts": time(snapshot.recv_ts),
                "bids": snapshot.bids,
                "asks": snapshot.asks,
            })),
            Record::MarkScheduled(mark) => self.marks.push(mark_row(run_id, mark)),
            Record::MarkTaken {
                mark_id,
                taken_at,
                result,
            } => {
                let row = result_row(run_id, *mark_id, *taken_at, result);
                let earliest = self
                    .taken
                    .entry(*mark_id)
                    .or_insert((*taken_at, row.clone()));
                if *taken_at < earliest.0 {
                    *earliest = (*taken_at, row);
                }
            }
            Record::Metric(metric) => self.metrics.push(json!({
                "run_id": run_id,
                "record_no": record_no,
                "name": metric.name,
                "at": time(metric.at),
                "value": metric.value,
                "labels": metric.labels,
            })),
        }
        Ok(())
    }

    fn add_market(
        &mut self,
        run_id: &str,
        seen_at: UtcMicros,
        market: &LiveMarket,
    ) -> Result<(), DbError> {
        let info = &market.info;
        let earlier = self.markets.get(&info.condition_id);
        let first_seen_at = earlier.map_or(seen_at, |m| m.first_seen_at.min(seen_at));
        if let Some(newer) = earlier.filter(|m| m.seen_at > seen_at) {
            let row = MarketRow {
                first_seen_at,
                seen_at: newer.seen_at,
                row: newer.row.clone(),
            };
            self.markets.insert(info.condition_id.clone(), row);
            return Ok(());
        }
        let row = json!({
            "condition_id": info.condition_id,
            "run_id": run_id,
            "seen_at": time(seen_at),
            "question": info.question,
            "slug": info.slug,
            "event_id": info.event_id,
            "tags": info.tags,
            "yes_token": info.tokens.yes,
            "no_token": info.tokens.no,
            "outcome_order": market.outcome_order,
            "start_date": info.start_date.map(time),
            "end_date": info.end_date.map(time),
            "neg_risk": info.neg_risk,
            "tick_size": info.tick_size.map(amount),
            "liquidity_usd": info.liquidity_usd.map(amount),
            "fees_enabled": market.fees_enabled,
            "details": serde_json::to_value(market)?,
        });
        self.markets.insert(
            info.condition_id.clone(),
            MarketRow {
                first_seen_at,
                seen_at,
                row,
            },
        );
        Ok(())
    }
}

fn group_row(
    run_id: &str,
    group_id: Uuid,
    m: &Measurement,
    (before_snapshot_id, after_snapshot_id): (Option<Uuid>, Option<Uuid>),
) -> Value {
    json!({
        "group_id": group_id,
        "run_id": run_id,
        "condition_id": m.condition_id,
        "event_id": m.event_id,
        "category": m.category,
        "bought_token": m.bought_token,
        "outcome": m.outcome,
        "side_ws": m.side_ws,
        "tx_hashes": m.tx_hashes,
        "first_exchange_ts": time(m.first_exchange_ts),
        "last_exchange_ts": time(m.last_exchange_ts),
        "first_recv_ts": time(m.first_recv_ts),
        "last_recv_ts": time(m.last_recv_ts),
        "closed_at": time(m.closed_at),
        "n_prints": m.n_prints,
        "shares": amount(m.shares.value()),
        "notional": amount(m.notional.value()),
        "vwap": m.vwap,
        "mid_before": m.mid_before,
        "mid_after": m.mid_after,
        "best_bid_before": m.best_bid_before,
        "best_ask_before": m.best_ask_before,
        "depth5c_before": m.depth5c_before.map(|depth| amount(depth.value())),
        "vol24h": amount(m.vol24h.value()),
        "vol_window_complete": m.vol_window_complete,
        "impact_logit": m.impact_logit,
        "impact_cents": m.impact_cents,
        "trusted": m.trusted,
        "dup_cross_token": m.dup_cross_token,
        "direction_conflict": m.direction_conflict,
        "flags": m.flags,
        "before_snapshot_id": before_snapshot_id,
        "after_snapshot_id": after_snapshot_id,
    })
}

fn mark_row(run_id: &str, mark: &Mark) -> Value {
    json!({
        "mark_id": mark.mark_id,
        "run_id": run_id,
        "subject_kind": mark.subject_kind,
        "subject_id": mark.subject_id,
        "condition_id": mark.condition_id,
        "token_id": mark.token_id,
        "horizon": mark.horizon,
        "anchor_at": time(mark.anchor_at),
        "due_at": mark.due_at.map(time),
        "status": MarkStatus::Pending,
    })
}

fn result_row(run_id: &str, mark_id: Uuid, taken_at: UtcMicros, result: &MarkResult) -> Value {
    json!({
        "mark_id": mark_id,
        "status": result.status,
        "taken_run_id": run_id,
        "taken_at": time(taken_at),
        "mid": result.mid,
        "best_bid": result.best_bid,
        "best_ask": result.best_ask,
        "payout": result.payout,
        "source": result.source,
    })
}

/// Replaces the one character Postgres text cannot hold, so that no string a remote service
/// sends can stop the run.
fn without_nul(value: &mut Value) {
    match value {
        Value::String(text) if text.contains('\0') => *text = text.replace('\0', "\u{fffd}"),
        Value::Array(items) => items.iter_mut().for_each(without_nul),
        Value::Object(fields) => fields.values_mut().for_each(without_nul),
        _ => {}
    }
}

/// Runs `statement` with `rows` as its one parameter. Returns how many rows it wrote.
async fn send(
    tx: &mut Transaction<'_, Postgres>,
    statement: &'static str,
    rows: &mut [Value],
) -> Result<u64, sqlx::Error> {
    if rows.is_empty() {
        return Ok(0);
    }
    rows.iter_mut().for_each(without_nul);
    let done = sqlx::query(statement)
        .bind(Json(&*rows))
        .execute(&mut **tx)
        .await?;
    Ok(done.rows_affected())
}

/// `INSERT` of the rows not in `$table` yet.
macro_rules! insert_new {
    ($table:literal) => {
        concat!(
            "INSERT INTO ",
            $table,
            " SELECT * FROM jsonb_populate_recordset(NULL::",
            $table,
            ", $1) ON CONFLICT DO NOTHING"
        )
    };
}

/// The latest details and the earliest `first_seen_at` win, whatever order rows come in.
const UPSERT_MARKETS: &str = "
    INSERT INTO markets AS m
    SELECT * FROM jsonb_populate_recordset(NULL::markets, $1)
    ON CONFLICT (condition_id) DO UPDATE SET
        (run_id, first_seen_at, seen_at, question, slug, event_id, tags, yes_token, no_token,
         outcome_order, start_date, end_date, neg_risk, tick_size, liquidity_usd, fees_enabled,
         details)
      = (excluded.run_id, least(m.first_seen_at, excluded.first_seen_at), excluded.seen_at,
         excluded.question, excluded.slug, excluded.event_id, excluded.tags,
         excluded.yes_token, excluded.no_token, excluded.outcome_order, excluded.start_date,
         excluded.end_date, excluded.neg_risk, excluded.tick_size, excluded.liquidity_usd,
         excluded.fees_enabled, excluded.details)
      WHERE excluded.seen_at >= m.seen_at";
const FIRST_SEEN: &str = "
    UPDATE markets m SET first_seen_at = r.first_seen_at
    FROM jsonb_populate_recordset(NULL::markets, $1) r
    WHERE m.condition_id = r.condition_id AND r.first_seen_at < m.first_seen_at";
/// A mark is taken once; if two runs report it, the first was there at the time and the other
/// only found it missing.
const TAKE_MARKS: &str = "
    UPDATE marks m SET
        (status, taken_run_id, taken_at, mid, best_bid, best_ask, payout, source)
      = (r.status, r.taken_run_id, r.taken_at, r.mid, r.best_bid, r.best_ask, r.payout,
         r.source)
    FROM jsonb_populate_recordset(NULL::marks, $1) r
    WHERE m.mark_id = r.mark_id AND (m.status = 'pending' OR r.taken_at < m.taken_at)";
const UNKNOWN_MARKS: &str = "
    SELECT count(*) FROM jsonb_populate_recordset(NULL::marks, $1) r
    WHERE NOT EXISTS (SELECT FROM marks m WHERE m.mark_id = r.mark_id)";

/// Stores `records` of run `run_id`, each with its place in the run's records, in one
/// transaction. Rows already there stay as they are.
///
/// # Errors
///
/// If the transaction failed, or its commit was not confirmed; the batch can be sent again.
pub async fn write_batch(
    pool: &PgPool,
    run_id: &str,
    records: &[(u64, Record)],
) -> Result<Written, DbError> {
    let mut rows = Rows::default();
    for (record_no, record) in records {
        rows.add(run_id, *record_no, record)?;
    }
    let mut markets: Vec<Value> = rows
        .markets
        .into_values()
        .map(|mut market| {
            market.row["first_seen_at"] = time(market.first_seen_at).into();
            market.row
        })
        .collect();
    let mut taken: Vec<Value> = rows.taken.into_values().map(|(_, row)| row).collect();

    let mut tx = pool.begin().await?;
    for (statement, rows) in [
        (insert_new!("runs"), &mut rows.runs),
        (UPSERT_MARKETS, &mut markets),
        (insert_new!("market_fees"), &mut rows.market_fees),
        (insert_new!("print_groups"), &mut rows.print_groups),
        (insert_new!("tier1_evals"), &mut rows.tier1_evals),
        (insert_new!("book_snapshots"), &mut rows.book_snapshots),
        // A mark before its result: both can be in one batch.
        (insert_new!("marks"), &mut rows.marks),
        (TAKE_MARKS, &mut taken),
        (insert_new!("resolutions"), &mut rows.resolutions),
        (insert_new!("metrics"), &mut rows.metrics),
    ] {
        send(&mut tx, statement, rows).await?;
    }
    send(&mut tx, FIRST_SEEN, &mut markets).await?;
    let unknown_marks: i64 = if taken.is_empty() {
        0
    } else {
        sqlx::query_scalar(UNKNOWN_MARKS)
            .bind(Json(&taken))
            .fetch_one(&mut *tx)
            .await?
    };
    tx.commit().await?;
    if unknown_marks > 0 {
        tracing::warn!(
            run_id,
            unknown_marks,
            "results for marks the database does not have were not stored"
        );
    }
    Ok(Written {
        unknown_marks: unknown_marks.unsigned_abs(),
    })
}
