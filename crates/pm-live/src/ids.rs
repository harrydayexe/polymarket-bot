//! Ids of stored rows: UUIDv7s that are unique across runs and the same when a run is replayed.

use pm_core::units::UtcMicros;
use sha2::{Digest, Sha256};
use uuid::{Builder, Uuid};

/// Makes ids for one run's rows.
#[derive(Debug, Clone)]
pub struct IdSource {
    run_id: String,
}

impl IdSource {
    pub fn new(run_id: impl Into<String>) -> Self {
        Self {
            run_id: run_id.into(),
        }
    }

    /// The id of the `seq`th row of `kind`, made at engine time `at`. The time (in
    /// milliseconds) fills the UUIDv7's timestamp, and the first 10 bytes of
    /// SHA-256(run id, kind, seq) its random part.
    pub fn id(&self, kind: &str, seq: u64, at: UtcMicros) -> Uuid {
        let mut hash = Sha256::new();
        // A zero byte after each name: ("ab", "c") and ("a", "bc") differ.
        for name in [self.run_id.as_str(), kind] {
            hash.update(name.as_bytes());
            hash.update([0]);
        }
        hash.update(seq.to_be_bytes());
        let digest = hash.finalize();
        let mut random = [0; 10];
        random.copy_from_slice(&digest[..10]);
        // Before 1970 only in tests.
        let millis = u64::try_from(at.timestamp_millis()).unwrap_or(0);
        Builder::from_unix_timestamp_millis(millis, &random).into_uuid()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use pm_core::test_util::t;

    use super::*;

    #[test]
    fn ids_are_reproducible_and_distinct() {
        let ids = IdSource::new("r-1");
        let id = ids.id("print_group", 7, t(1_790_000_000_123));
        assert_eq!(
            id,
            IdSource::new("r-1").id("print_group", 7, t(1_790_000_000_123))
        );
        assert_eq!(id.get_version_num(), 7);
        assert_eq!(id.get_variant(), uuid::Variant::RFC4122);
        let (secs, nanos) = id.get_timestamp().unwrap().to_unix();
        assert_eq!((secs, nanos), (1_790_000_000, 123_000_000));

        let at = t(1_790_000_000_123);
        let others = [
            ids.id("print_group", 8, at),
            ids.id("book_snapshot", 7, at),
            IdSource::new("r-2").id("print_group", 7, at),
            // The names are kept apart.
            IdSource::new("r-1p").id("rint_group", 7, at),
        ];
        let distinct: BTreeSet<Uuid> = others.into_iter().chain([id]).collect();
        assert_eq!(distinct.len(), 5);
    }
}
