//! Error types for the Raft core.

use thiserror::Error;

use crate::types::LogIndex;

/// A Raft configuration value or the recovered state was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    /// The election timeout must be at least one tick.
    #[error("election timeout must be at least 1 tick")]
    ZeroElectionTimeout,
    /// `base * 2` would overflow `u64`.
    #[error("election timeout of {0} ticks is too large")]
    ElectionTimeoutTooLarge(u64),
    /// Heartbeats must be sent at least every tick and more often than the
    /// election timeout, or followers would keep starting elections (§5.6).
    #[error("heartbeat interval of {heartbeat} ticks must be in 1..{election}")]
    BadHeartbeat {
        /// Configured heartbeat interval.
        heartbeat: u64,
        /// Configured election timeout.
        election: u64,
    },
    /// The lease must end before a follower may vote again (thesis §6.4.1).
    #[error("lease of {lease} ticks must be in 1..{election}")]
    BadLease {
        /// Configured lease.
        lease: u64,
        /// Configured election timeout.
        election: u64,
    },
    /// A size or count limit is zero, so nothing could ever be sent.
    #[error("{0} must be at least 1")]
    ZeroLimit(&'static str),
    /// The recovered log has a gap or does not start right after the snapshot.
    #[error("recovered log has entry {found} where {expected} belongs")]
    LogNotContiguous {
        /// Index that should come next.
        expected: LogIndex,
        /// Index found there.
        found: LogIndex,
    },
}
