//! Error types for the Raft core.

use thiserror::Error;

/// A Raft configuration value was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    /// The election timeout must be at least one tick.
    #[error("election timeout must be at least 1 tick")]
    ZeroElectionTimeout,
    /// `base * 2` would overflow `u64`.
    #[error("election timeout of {0} ticks is too large")]
    ElectionTimeoutTooLarge(u64),
}
