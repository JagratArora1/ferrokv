//! Identifier types shared by every Raft component.
//!
//! They are newtypes rather than bare `u64`s so that a term can never be
//! passed where a log index is expected.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Identifies a node in the cluster. An id is never reused after the node is
/// removed from the configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "n{}", self.0)
    }
}

/// A Raft term (§5.1). Terms only ever increase on a given node.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Term(pub u64);

impl Term {
    /// The term every node starts in before any election.
    pub const ZERO: Term = Term(0);

    /// The term that follows this one.
    #[must_use]
    pub fn next(self) -> Term {
        Term(self.0 + 1)
    }
}

impl fmt::Display for Term {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t{}", self.0)
    }
}

/// A position in the replicated log (§5.3).
///
/// As in the paper, real entries start at index 1. Index 0 is the empty
/// position before the first entry and is what an empty log reports as its
/// last index.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct LogIndex(pub u64);

impl LogIndex {
    /// The position before the first entry.
    pub const ZERO: LogIndex = LogIndex(0);

    /// The index that follows this one.
    #[must_use]
    pub fn next(self) -> LogIndex {
        LogIndex(self.0 + 1)
    }

    /// The index before this one, or `None` for index 0.
    #[must_use]
    pub fn prev(self) -> Option<LogIndex> {
        self.0.checked_sub(1).map(LogIndex)
    }
}

impl fmt::Display for LogIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "i{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terms_and_indexes_step_forward() {
        assert_eq!(Term::ZERO.next(), Term(1));
        assert_eq!(LogIndex::ZERO.next(), LogIndex(1));
        assert_eq!(LogIndex(5).prev(), Some(LogIndex(4)));
        assert_eq!(LogIndex::ZERO.prev(), None);
    }

    #[test]
    fn ordering_follows_the_inner_value() {
        assert!(Term(2) > Term(1));
        assert!(LogIndex(10) > LogIndex(9));
    }

    #[test]
    fn display_is_compact_for_logs() {
        assert_eq!(NodeId(3).to_string(), "n3");
        assert_eq!(Term(7).to_string(), "t7");
        assert_eq!(LogIndex(42).to_string(), "i42");
    }
}
