//! `variants.toml`: the detectors a run evaluates every group with. The Python funnel estimate
//! reads the same file.

use std::{collections::BTreeSet, path::Path};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{config::ConfigError, detect::Tier1Config};

/// The whole file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Variants {
    #[serde(rename = "detector")]
    pub detectors: Vec<Detector>,
}

/// One detector: a name, stored with every decision it makes, and its thresholds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Detector {
    pub id: String,
    pub tier1: Tier1Config,
}

impl Variants {
    /// # Errors
    ///
    /// If the file cannot be read or parsed, or a detector is invalid ([Self::validate]).
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.into(),
            source,
        })?;
        Self::from_toml_str(&text, path)
    }

    /// # Errors
    ///
    /// As [Self::load].
    pub fn from_toml_str(text: &str, path: &Path) -> Result<Self, ConfigError> {
        let variants: Self = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: path.into(),
            source,
        })?;
        variants.validate()?;
        Ok(variants)
    }

    /// # Errors
    ///
    /// The first problem found.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut ids = BTreeSet::new();
        if self.detectors.is_empty() {
            return Err(ConfigError::Invalid("there is no [[detector]]".into()));
        }
        for Detector { id, tier1 } in &self.detectors {
            let invalid =
                |message: &str| Err(ConfigError::Invalid(format!("detector {id:?}: {message}")));
            if id.is_empty() {
                return invalid("the id is empty");
            }
            if !ids.insert(id) {
                return invalid("the id is used twice");
            }
            if tier1.theta_depth < Decimal::ZERO || tier1.theta_vol < Decimal::ZERO {
                return invalid("theta_depth and theta_vol are not negative");
            }
            if tier1.categories.is_empty() {
                return invalid("categories is empty");
            }
            if tier1.p_max <= Decimal::ZERO || tier1.p_max > Decimal::ONE {
                return invalid("p_max is in (0, 1]");
            }
            // Written so that a NaN fails it.
            let ordered = tier1.impact_min >= 0.0 && tier1.impact_min <= tier1.impact_max;
            if !ordered || !tier1.impact_max.is_finite() {
                return invalid("impact_min and impact_max are not negative and in order");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const D1: &str = r#"
        [[detector]]
        id = "d1"
        tier1 = { theta_depth = 0.20, theta_vol = 0.02, categories = ["politics", "geopolitics"], p_max = 0.25, impact_min = 0.15, impact_max = 0.90 }
    "#;

    fn parse(text: &str) -> Result<Variants, ConfigError> {
        Variants::from_toml_str(text, Path::new("test.toml"))
    }

    #[test]
    fn the_repository_file_holds_d1_with_the_default_thresholds() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/variants.toml");
        let variants = Variants::load(&path).unwrap();
        assert_eq!(
            variants.detectors,
            [Detector {
                id: "d1".into(),
                tier1: Tier1Config::default(),
            }]
        );
        assert_eq!(variants, parse(D1).unwrap());
    }

    #[test]
    fn bad_files_are_refused() {
        assert!(matches!(
            parse("detector = []"),
            Err(ConfigError::Invalid(_))
        ));
        assert!(matches!(
            parse(&format!("{D1}{D1}")),
            Err(ConfigError::Invalid(_))
        ));
        for (from, to) in [
            ("theta_vol = 0.02", "theta_vol = -0.02"),
            ("p_max = 0.25", "p_max = 1.25"),
            ("impact_min = 0.15", "impact_min = 0.95"),
            ("impact_max = 0.90", "impact_max = nan"),
            ("impact_max = 0.90", "impact_max = inf"),
            (r#"id = "d1""#, r#"id = """#),
            (r#"["politics", "geopolitics"]"#, "[]"),
        ] {
            let text = D1.replace(from, to);
            assert_ne!(text, D1);
            assert!(
                matches!(parse(&text), Err(ConfigError::Invalid(_))),
                "{to} is refused"
            );
        }
        for (from, to) in [("p_max", "pmax"), ("\"politics\"", "\"sports\"")] {
            assert!(matches!(
                parse(&D1.replace(from, to)),
                Err(ConfigError::Parse { .. })
            ));
        }
    }
}
