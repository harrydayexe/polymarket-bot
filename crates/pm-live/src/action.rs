//! What the engine asks the I/O side to do ([Action]) and the rows it stores ([Record]).

use std::collections::BTreeMap;

use marcasite::types::{ConditionId, TokenId};
use pm_core::{
    archive::record::ConnSlotId,
    book::{Level, OrderBook},
    units::{FeeParams, UtcMicros, micros, micros_option},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    detect::{Measurement, Tier1Eval},
    engine::books::BookVersion,
    event::LiveMarket,
};

/// An effect requested by [crate::engine::Engine::step]. Executed in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    /// Start a new connection slot subscribed to `tokens`.
    OpenSlot {
        slot: ConnSlotId,
        tokens: Vec<TokenId>,
    },
    /// Add tokens to a slot's subscription (applied on reconnect if it is down).
    Subscribe {
        slot: ConnSlotId,
        tokens: Vec<TokenId>,
    },
    /// Remove tokens from a slot's subscription.
    Unsubscribe {
        slot: ConnSlotId,
        tokens: Vec<TokenId>,
    },
    /// Close a slot that has no tokens left.
    CloseSlot { slot: ConnSlotId },
    /// Unsubscribe and resubscribe `tokens` to force fresh `book` snapshots (§3.4).
    Resnapshot {
        slot: ConnSlotId,
        tokens: Vec<TokenId>,
    },
    /// Fetch Data API taker prints of `conditions` in `[from, until)`.
    RequestBackfill {
        conditions: Vec<ConditionId>,
        #[serde(with = "micros")]
        from: UtcMicros,
        #[serde(with = "micros")]
        until: UtcMicros,
    },
    /// Tell the registry task something it should act on.
    RegistryHint(RegistryHint),
    /// Store a row.
    Persist(Record),
}

/// Websocket news the registry task acts on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RegistryHint {
    /// A `new_market` arrived: poll Gamma early.
    NewMarket,
    /// A market resolved on the websocket: start its grace period.
    Resolved {
        condition_id: ConditionId,
        #[serde(with = "micros")]
        at: UtcMicros,
    },
}

/// A stored row. These are the rows C8 puts in Postgres; until then they go to a JSONL file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "table", rename_all = "snake_case")]
pub enum Record {
    /// `runs`: the run itself, its first row.
    Run(Box<RunInfo>),
    /// `markets`: a market as first seen or after its details changed.
    Market {
        #[serde(with = "micros")]
        seen_at: UtcMicros,
        market: Box<LiveMarket>,
    },
    /// `market_fees`: the fee parameters of a market from `fees.seen_at`, one row per change.
    MarketFees {
        condition_id: ConditionId,
        fees: FeeParams,
        /// The exponent is not one live markets have been seen to send (§3.7).
        fee_exponent_unverified: bool,
    },
    /// `resolutions`.
    Resolution {
        condition_id: ConditionId,
        winning_token: TokenId,
        #[serde(with = "micros")]
        resolved_at: UtcMicros,
        source: String,
    },
    /// `print_groups`: every closed group of prints, measured.
    PrintGroup {
        group_id: Uuid,
        measurement: Box<Measurement>,
        /// The books it was measured on, for candidates.
        before_snapshot_id: Option<Uuid>,
        after_snapshot_id: Option<Uuid>,
    },
    /// `tier1_evals`: one detector's verdict on a group.
    Tier1Eval {
        group_id: Uuid,
        detector_id: String,
        #[serde(flatten)]
        eval: Tier1Eval,
    },
    /// `book_snapshots`.
    BookSnapshot(Box<BookSnapshot>),
    /// `metrics`.
    Metric(Metric),
}

/// What a run does with its candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    /// Detectors, scoring, marks and strategy intents logged; no paper fills.
    Shadow,
    /// Shadow plus the paper broker (needs C7).
    Paper,
}

/// One run of `pmlive`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunInfo {
    pub run_id: String,
    #[serde(with = "micros")]
    pub started_at: UtcMicros,
    pub mode: RunMode,
    /// The git commit the binary was built from, with `-dirty` if its sources had changes.
    pub code_version: String,
    /// SHA-256 of `config`, in hex.
    pub config_hash: String,
    /// `{"pmlive": …, "variants": …}`: both config files with every default filled in.
    pub config: serde_json::Value,
}

/// What a [BookSnapshot] was taken for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotPurpose {
    /// A candidate's book before its first trade.
    GroupBefore,
    /// A candidate's book after its last trade.
    GroupAfter,
}

impl SnapshotPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            SnapshotPurpose::GroupBefore => "group_before",
            SnapshotPurpose::GroupAfter => "group_after",
        }
    }
}

/// Levels per side kept in a [BookSnapshot].
pub const SNAPSHOT_LEVELS: usize = 20;

/// The top of one token's book at a moment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub snapshot_id: Uuid,
    pub token_id: TokenId,
    pub purpose: SnapshotPurpose,
    /// Exchange time of the message that produced the book, if it had one.
    #[serde(with = "micros_option")]
    pub exchange_ts: Option<UtcMicros>,
    #[serde(with = "micros")]
    pub recv_ts: UtcMicros,
    /// The best [SNAPSHOT_LEVELS] bids, best first.
    pub bids: Vec<Level>,
    /// The best [SNAPSHOT_LEVELS] asks, best first.
    pub asks: Vec<Level>,
}

impl BookSnapshot {
    pub fn new(snapshot_id: Uuid, purpose: SnapshotPurpose, version: &BookVersion) -> Self {
        let book: &OrderBook = &version.book;
        Self {
            snapshot_id,
            token_id: book.token().clone(),
            purpose,
            exchange_ts: version.exchange_ts,
            recv_ts: version.recv_ts,
            bids: book.bids().take(SNAPSHOT_LEVELS).collect(),
            asks: book.asks().take(SNAPSHOT_LEVELS).collect(),
        }
    }
}

/// One measurement: `metrics(name, at, value, labels)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Metric {
    pub name: String,
    #[serde(with = "micros")]
    pub at: UtcMicros,
    pub value: f64,
    pub labels: BTreeMap<String, String>,
}

impl Metric {
    pub fn new(name: &str, at: UtcMicros, value: f64) -> Self {
        Self {
            name: name.into(),
            at,
            value,
            labels: BTreeMap::new(),
        }
    }

    pub fn label(mut self, key: &str, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}
