//! Errors of the storage layer.

use std::io;
use std::path::{Path, PathBuf};

use thiserror::Error;

/// Why a storage operation failed.
#[derive(Debug, Error)]
pub enum StorageError {
    /// The operating system reported an error. During a write this is fatal:
    /// the state of the page cache is unknown, so the node must exit.
    #[error("cannot {op} {}: {source}", path.display())]
    Io {
        /// What was attempted, e.g. `"fsync"`.
        op: &'static str,
        /// The file or directory.
        path: PathBuf,
        /// The underlying error.
        source: io::Error,
    },
    /// Another process (or another `Storage`) uses the data directory.
    #[error("data directory {} is in use by another process", .0.display())]
    Locked(PathBuf),
    /// Data that was once durable is damaged or missing. The node must not
    /// start: wipe it and let it rejoin from its peers.
    #[error("corrupt storage: {} at byte {offset}: {reason}", path.display())]
    Corrupt {
        /// The damaged file, or the directory that lacks one.
        path: PathBuf,
        /// Where in the file the damage was noticed.
        offset: u64,
        /// What is wrong.
        reason: String,
    },
    /// The caller broke the API contract. Nothing was written and the storage
    /// stays usable.
    #[error("invalid storage request: {0}")]
    InvalidRequest(String),
    /// An earlier write failed, so what is on disk is unknown. Only reopening
    /// the directory (normally: restarting the process) helps.
    #[error("storage is unusable after an earlier write failure")]
    Poisoned,
}

/// Shorthand for storage results.
pub type Result<T> = std::result::Result<T, StorageError>;

impl StorageError {
    pub(crate) fn corrupt(path: &Path, offset: usize, reason: impl Into<String>) -> Self {
        Self::Corrupt {
            path: path.to_owned(),
            offset: offset as u64,
            reason: reason.into(),
        }
    }
}

/// Adds the operation and path to an [`io::Error`].
pub(crate) trait IoContext<T> {
    fn during(self, op: &'static str, path: &Path) -> Result<T>;
}

impl<T> IoContext<T> for io::Result<T> {
    fn during(self, op: &'static str, path: &Path) -> Result<T> {
        self.map_err(|source| StorageError::Io {
            op,
            path: path.to_owned(),
            source,
        })
    }
}
