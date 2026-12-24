//! What a group of prints did, and what the bought token's book looked like around it.
//!
//! Notionals are in dollars of the outcome bought (D2) and every book is the bought token's
//! own. "Before" is the newest version stamped strictly before the group's first print (D3).

use marcasite::types::{ConditionId, EventId, TokenId};
use pm_core::{
    book::{BookSide, Level, OrderBook},
    invariant,
    invariant::InvariantViolation,
    market::MarketInfo,
    normalize::{GroupFlag, Outcome, PrintGroup, TakerSide, TxHash},
    units::{Price, Shares, Usd, UtcMicros, logit, micros, round_money},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::engine::books::BookVersion;

/// Measurement settings, shared by every detector: each group is measured once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MeasureConfig {
    /// How far above the best ask the depth reaches, in cents (5).
    pub depth_cents: Decimal,
}

impl Default for MeasureConfig {
    fn default() -> Self {
        Self {
            depth_cents: Decimal::from(5),
        }
    }
}

/// What the engine captured around one group.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupContext {
    /// Bought token's book strictly before the first trade.
    pub before: Option<BookVersion>,
    /// Bought token's book after the last trade.
    pub after: Option<BookVersion>,
    /// Trusted continuously from group open to measurement.
    pub trusted: bool,
    /// No book update stamped at or after the last trade came in time: `after` is the book as
    /// it stood when the wait ended.
    pub no_post_update: bool,
    /// The group's first trade is older than the volume can answer for, so `vol24h` was not
    /// looked up.
    pub stale_print: bool,
    /// Volume of the YES/NO pair over the window ending just before the first trade.
    pub vol24h: Usd,
    pub vol_window_complete: bool,
}

/// The categories Tier 1 knows, as Gamma tag slugs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Politics,
    Geopolitics,
}

impl Category {
    /// The one category stored for a market: geopolitics if it has that tag (markets can carry
    /// both), otherwise politics; `None` if it has neither.
    pub fn from_tags(tags: &[String]) -> Option<Self> {
        [Category::Geopolitics, Category::Politics]
            .into_iter()
            .find(|category| tags.iter().any(|tag| tag == category.as_str()))
    }

    /// The tag slug.
    pub fn as_str(self) -> &'static str {
        match self {
            Category::Politics => "politics",
            Category::Geopolitics => "geopolitics",
        }
    }
}

/// Something unusual about a measurement, stored with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MeasurementFlag {
    /// A print of one of the group's transactions normalised to the other outcome.
    DirectionConflict,
    /// See [GroupContext::no_post_update].
    NoPostUpdate,
    /// See [GroupContext::stale_print].
    StalePrint,
}

impl MeasurementFlag {
    pub fn as_str(self) -> &'static str {
        match self {
            MeasurementFlag::DirectionConflict => "direction_conflict",
            MeasurementFlag::NoPostUpdate => "no_post_update",
            MeasurementFlag::StalePrint => "stale_print",
        }
    }
}

/// One group, measured: everything Tier 1 decides on. Amounts are rounded half-even to 6
/// places.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Measurement {
    pub condition_id: ConditionId,
    pub event_id: Option<EventId>,
    /// `None` for a market tagged neither politics nor geopolitics.
    pub category: Option<Category>,
    pub bought_token: TokenId,
    pub outcome: Outcome,
    /// The first print's side as the websocket reported it, provisional until the Data API's
    /// corrects it in C4 (D4).
    pub side_ws: TakerSide,
    pub tx_hashes: Vec<TxHash>,
    #[serde(with = "micros")]
    pub first_exchange_ts: UtcMicros,
    #[serde(with = "micros")]
    pub last_exchange_ts: UtcMicros,
    #[serde(with = "micros")]
    pub first_recv_ts: UtcMicros,
    #[serde(with = "micros")]
    pub last_recv_ts: UtcMicros,
    #[serde(with = "micros")]
    pub closed_at: UtcMicros,
    pub n_prints: u32,
    pub shares: Shares,
    pub notional: Usd,
    /// `None` if the group has no shares.
    pub vwap: Option<Price>,
    /// `None` if either side is empty, or there is no before book.
    pub mid_before: Option<Price>,
    /// `None` if either side is empty, or there is no after book.
    pub mid_after: Option<Price>,
    pub best_bid_before: Option<Price>,
    pub best_ask_before: Option<Price>,
    /// Value of the asks within [MeasureConfig::depth_cents] of the best: zero for an empty
    /// ask side, `None` only if there is no before book.
    pub depth5c_before: Option<Usd>,
    pub vol24h: Usd,
    pub vol_window_complete: bool,
    /// logit(`mid_after`) − logit(`mid_before`).
    pub impact_logit: Option<f64>,
    /// (`mid_after` − `mid_before`) × 100.
    pub impact_cents: Option<Decimal>,
    pub trusted: bool,
    pub dup_cross_token: u32,
    pub direction_conflict: u32,
    pub flags: Vec<MeasurementFlag>,
}

impl Measurement {
    pub fn has_flag(&self, flag: MeasurementFlag) -> bool {
        self.flags.contains(&flag)
    }
}

/// A level's price; `None` (as for a missing level) if it is outside [0, 1], which only a
/// corrupt book holds.
pub(crate) fn price_of(level: Option<Level>) -> Option<Price> {
    Price::new(level?.price).ok().map(Price::rounded)
}

fn mid_of(book: Option<&BookVersion>) -> Option<Price> {
    book?.book.mid().map(Price::rounded)
}

/// logit(`after`) − logit(`before`), or `None` at a midpoint of 0 or 1, where it is infinite
/// (exchange prices are strictly between them).
fn logit_change(before: Price, after: Price) -> Option<f64> {
    let before = logit(before.to_probability()).ok()?;
    let after = logit(after.to_probability()).ok()?;
    Some((after - before).value())
}

/// Measures one closed group.
///
/// # Errors
///
/// If the group, its market and the captured books do not belong together, or the group is
/// malformed.
pub fn measure(
    group: &PrintGroup,
    context: &GroupContext,
    market: &MarketInfo,
    config: &MeasureConfig,
) -> Result<Measurement, InvariantViolation> {
    invariant!(
        !group.prints.is_empty(),
        Err(InvariantViolation("a closed group has prints"))
    );
    invariant!(
        group.condition_id == market.condition_id,
        Err(InvariantViolation(
            "a group is measured with its own market"
        ))
    );
    let bought = match group.outcome {
        Outcome::Yes => &market.tokens.yes,
        Outcome::No => &market.tokens.no,
    };
    invariant!(
        group.bought_token == *bought,
        Err(InvariantViolation(
            "the bought token is the market's token for the outcome"
        ))
    );
    let own_book = |version: &Option<BookVersion>| {
        version
            .as_ref()
            .is_none_or(|v| *v.book.token() == group.bought_token)
    };
    invariant!(
        own_book(&context.before) && own_book(&context.after),
        Err(InvariantViolation(
            "a group is measured on the bought token's own books"
        ))
    );

    let before: Option<&OrderBook> = context.before.as_ref().map(|v| v.book.as_ref());
    let mid_before = mid_of(context.before.as_ref());
    let mid_after = mid_of(context.after.as_ref());
    let mids = mid_before.zip(mid_after);
    let impact_logit = mids.and_then(|(before, after)| logit_change(before, after));
    let impact_cents = mids.map(|(before, after)| {
        round_money((after.value() - before.value()) * Decimal::ONE_HUNDRED)
    });

    let conflict = group.flags.contains(&GroupFlag::DirectionConflict);
    let flags = [
        (conflict, MeasurementFlag::DirectionConflict),
        (context.no_post_update, MeasurementFlag::NoPostUpdate),
        (context.stale_print, MeasurementFlag::StalePrint),
    ]
    .into_iter()
    .filter_map(|(set, flag)| set.then_some(flag))
    .collect();

    // Prints are in the order they joined, which is receive order.
    let (first_recv_ts, last_recv_ts) = (group.first_print().recv_ts, group.last_print().recv_ts);
    invariant!(
        first_recv_ts <= last_recv_ts && last_recv_ts <= group.closed_at,
        Err(InvariantViolation(
            "a group closes after its last print was received"
        ))
    );
    Ok(Measurement {
        condition_id: group.condition_id.clone(),
        event_id: market.event_id.clone(),
        category: Category::from_tags(&market.tags),
        bought_token: group.bought_token.clone(),
        outcome: group.outcome,
        side_ws: group.first_print().side_ws,
        tx_hashes: group.tx_hashes.clone(),
        first_exchange_ts: group.first_exchange_ts(),
        last_exchange_ts: group.last_exchange_ts(),
        first_recv_ts,
        last_recv_ts,
        closed_at: group.closed_at,
        n_prints: u32::try_from(group.n_prints())
            .map_err(|_| InvariantViolation("a group's print count fits 32 bits"))?,
        shares: group.shares().rounded(),
        notional: group.notional().rounded(),
        vwap: group.vwap(),
        mid_before,
        mid_after,
        best_bid_before: price_of(before.and_then(OrderBook::best_bid)),
        best_ask_before: price_of(before.and_then(OrderBook::best_ask)),
        depth5c_before: before.map(|book| {
            book.depth_within(BookSide::Ask, config.depth_cents)
                .rounded()
        }),
        vol24h: context.vol24h.rounded(),
        vol_window_complete: context.vol_window_complete,
        impact_logit,
        impact_cents,
        trusted: context.trusted,
        dup_cross_token: group.dup_cross_token,
        direction_conflict: group.direction_conflict,
        flags,
    })
}
