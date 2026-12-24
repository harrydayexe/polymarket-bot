//! The five Tier 1 conditions and what they add up to, for one detector's thresholds.

use pm_core::{invariant, units::Usd};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::detect::measure::{Category, Measurement, MeasurementFlag};

/// One detector's thresholds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tier1Config {
    /// c1: the notional is at least this fraction of the depth before.
    pub theta_depth: Decimal,
    /// c2: the notional is at least this fraction of the 24 h volume.
    pub theta_vol: Decimal,
    /// c3: the market's category is one of these.
    pub categories: Vec<Category>,
    /// c4: the midpoint before is below this.
    pub p_max: Decimal,
    /// c5: the size of the impact in logits is between these.
    pub impact_min: f64,
    pub impact_max: f64,
}

impl Default for Tier1Config {
    /// Detector `d1`.
    fn default() -> Self {
        Self {
            theta_depth: Decimal::new(20, 2),
            theta_vol: Decimal::new(2, 2),
            categories: vec![Category::Politics, Category::Geopolitics],
            p_max: Decimal::new(25, 2),
            impact_min: 0.15,
            impact_max: 0.90,
        }
    }
}

/// What a group is to a detector: the first of these that applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier1Outcome {
    /// The book was untrusted at some point between the group's opening and its measurement.
    Untrusted,
    /// No book from before the group's first trade.
    NoPreBook,
    /// A condition is false (other than c5 through its upper bound alone).
    Failed,
    /// A condition could not be evaluated, for want of a midpoint; every other one holds.
    OneSidedBook,
    /// Only the upper bound of the impact failed.
    OverUpperBound,
    /// All five conditions hold.
    Queued,
}

impl Tier1Outcome {
    /// Whether the group gets book snapshots and forward marks.
    pub fn is_candidate(self) -> bool {
        matches!(
            self,
            Tier1Outcome::OneSidedBook | Tier1Outcome::OverUpperBound | Tier1Outcome::Queued
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Tier1Outcome::Untrusted => "untrusted",
            Tier1Outcome::NoPreBook => "no_pre_book",
            Tier1Outcome::Failed => "failed",
            Tier1Outcome::OneSidedBook => "one_sided_book",
            Tier1Outcome::OverUpperBound => "over_upper_bound",
            Tier1Outcome::Queued => "queued",
        }
    }
}

/// One detector's verdict on one group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tier1Eval {
    pub outcome: Tier1Outcome,
    /// c1..c5; `None` where the condition could not be evaluated. Filled in from what was
    /// measured whatever the outcome.
    pub conditions: [Option<bool>; 5],
}

/// Whether `notional ≥ theta × base`: inclusive, on the measurement's rounded amounts with an
/// exact product.
fn at_least(notional: Usd, theta: Decimal, base: Usd) -> bool {
    notional.value() >= theta * base.value()
}

/// Checks one detector's conditions. Reads only the measurement.
pub fn evaluate(m: &Measurement, config: &Tier1Config) -> Tier1Eval {
    let over = m
        .impact_logit
        .is_some_and(|impact| impact.abs() > config.impact_max);
    let volume_known = !m.has_flag(MeasurementFlag::StalePrint);
    let conditions = [
        m.depth5c_before
            .map(|depth| at_least(m.notional, config.theta_depth, depth)),
        volume_known.then(|| at_least(m.notional, config.theta_vol, m.vol24h)),
        Some(m.category.is_some_and(|c| config.categories.contains(&c))),
        m.mid_before.map(|mid| mid.value() < config.p_max),
        m.impact_logit
            .map(|impact| impact.abs() >= config.impact_min && !over),
    ];
    let eval = |outcome| Tier1Eval {
        outcome,
        conditions,
    };
    if !m.trusted {
        return eval(Tier1Outcome::Untrusted);
    }
    if m.depth5c_before.is_none() {
        return eval(Tier1Outcome::NoPreBook);
    }
    let failed = conditions[..4].contains(&Some(false)) || (conditions[4] == Some(false) && !over);
    let outcome = if failed {
        Tier1Outcome::Failed
    } else if conditions.contains(&None) {
        Tier1Outcome::OneSidedBook
    } else if over {
        Tier1Outcome::OverUpperBound
    } else {
        Tier1Outcome::Queued
    };
    invariant!(
        (outcome == Tier1Outcome::Queued) == (conditions == [Some(true); 5]),
        eval(Tier1Outcome::Failed)
    );
    eval(outcome)
}
