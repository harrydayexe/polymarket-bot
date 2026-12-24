//! Tier 1 (component C3): deciding which groups of prints are worth a closer look.
//!
//! [measure] turns one closed group and the books around it into a [Measurement]; [evaluate]
//! checks a detector's five conditions against it. Both are pure, and `evaluate` reads only
//! the measurement, so any decision can be recomputed later from the stored row. The golden
//! cases shared with the Python research code are in `fixtures/tier1/measurement.json`.

pub mod measure;
pub mod tier1;

pub use measure::{Category, GroupContext, MeasureConfig, Measurement, MeasurementFlag, measure};
pub use tier1::{Tier1Config, Tier1Eval, Tier1Outcome, evaluate};

#[cfg(test)]
mod tests;
