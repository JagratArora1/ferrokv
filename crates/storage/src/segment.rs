//! WAL segment file names.
//!
//! The WAL is split into segment files. Each file is named after the index of
//! its first entry, zero-padded to 20 digits (enough for any `u64`) so that a
//! plain lexicographic directory listing is also index order:
//! `00000000000000000001.wal`, `00000000000000004097.wal`, and so on.
//! Compaction deletes whole segments whose entries are all covered by a
//! snapshot.

use std::fmt;

use ferrokv_raft::LogIndex;
use thiserror::Error;

const EXTENSION: &str = ".wal";
const DIGITS: usize = 20;

/// The name of one WAL segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentName {
    first_index: LogIndex,
}

/// A file name that is not a WAL segment name.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("not a WAL segment file name: {0:?}")]
pub struct SegmentNameError(pub String);

impl SegmentName {
    /// The segment whose first entry is `first_index`.
    #[must_use]
    pub fn new(first_index: LogIndex) -> Self {
        Self { first_index }
    }

    /// The index of the first entry stored in this segment.
    #[must_use]
    pub fn first_index(&self) -> LogIndex {
        self.first_index
    }

    /// Parses a file name such as `00000000000000000001.wal`.
    ///
    /// # Errors
    ///
    /// Returns an error unless the name is exactly 20 ASCII digits followed by
    /// `.wal`. Recovery skips such files instead of guessing.
    pub fn parse(file_name: &str) -> Result<Self, SegmentNameError> {
        let err = || SegmentNameError(file_name.to_owned());
        let digits = file_name.strip_suffix(EXTENSION).ok_or_else(err)?;
        if digits.len() != DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err());
        }
        let index = digits.parse::<u64>().map_err(|_| err())?;
        Ok(Self::new(LogIndex(index)))
    }
}

impl fmt::Display for SegmentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:0width$}{EXTENSION}",
            self.first_index.0,
            width = DIGITS
        )
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn formats_with_fixed_width() {
        assert_eq!(
            SegmentName::new(LogIndex(1)).to_string(),
            "00000000000000000001.wal"
        );
        assert_eq!(
            SegmentName::new(LogIndex(u64::MAX)).to_string(),
            "18446744073709551615.wal"
        );
    }

    #[test]
    fn rejects_names_that_are_not_segments() {
        for bad in [
            "1.wal",
            "00000000000000000001.log",
            "0000000000000000000a.wal",
            "99999999999999999999.wal", // overflows u64
            "snapshot.bin",
            "",
        ] {
            assert!(
                SegmentName::parse(bad).is_err(),
                "{bad:?} should be rejected"
            );
        }
    }

    proptest! {
        #[test]
        fn parse_inverts_display(index: u64) {
            let name = SegmentName::new(LogIndex(index));
            prop_assert_eq!(SegmentName::parse(&name.to_string()), Ok(name));
        }

        #[test]
        fn lexicographic_order_matches_index_order(a: u64, b: u64) {
            let (na, nb) = (SegmentName::new(LogIndex(a)), SegmentName::new(LogIndex(b)));
            prop_assert_eq!(na.to_string().cmp(&nb.to_string()), a.cmp(&b));
        }
    }
}
