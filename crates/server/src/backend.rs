//! The seam between client connections and the key-value store.
//!
//! Connections talk only to a [`Backend`]. [`MemoryBackend`] applies commands
//! directly to a local [`KvStore`]; [`crate::cluster::RaftBackend`] proposes
//! them to the cluster and applies them once committed.

use std::future::{Future, pending};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::command::{AdminCommand, CommandError, WriteRequest};
use crate::kv::{KvCommand, KvQuery, KvStore, Reply};

/// Why a backend did not confirm a command. `Display` is the complete error
/// reply. Failures of the command itself are [`Reply::Error`].
///
/// Clients (and the linearizability checker) rely on the difference between
/// [`BackendError::Unknown`] and the rest: every other error promises that the
/// command had no effect and never will.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
pub enum BackendError {
    /// The command is invalid. Holds the complete error reply.
    #[error("{0}")]
    Rejected(String),
    /// No leader could take the command. It had no effect. The chaos harness
    /// relies on this exact text.
    #[error("TRYAGAIN no leader")]
    NoLeader,
    /// Too much work is waiting. The command had no effect.
    #[error("BUSY too many requests are waiting, the command was not executed")]
    Busy,
    /// The write was handed to the cluster but its fate was not learned in
    /// time. It may have taken effect, or may still do so later.
    #[error("UNKNOWN outcome unknown, the write may or may not take effect")]
    Unknown,
    /// Another node leads and this one is configured to redirect. Holds the
    /// leader's client address. The command had no effect.
    #[error("MOVED 0 {0}")]
    Moved(String),
}

impl From<CommandError> for BackendError {
    fn from(error: CommandError) -> Self {
        BackendError::Rejected(error.to_string())
    }
}

/// The backend cannot go on, for example after a disk error. The node must
/// stop; running on could break promises made to other nodes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct BackendFailure(pub String);

/// One command's outcome.
pub type BackendResult = Result<Reply, BackendError>;

/// One `# Name` section of the `INFO` reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InfoSection {
    /// The section's name, such as `Keyspace`.
    pub name: &'static str,
    /// Field names and values.
    pub fields: Vec<(String, String)>,
}

/// Executes reads and writes for client connections.
///
/// Both operations take a batch: the consecutive writes, or reads, that one
/// client pipelined. A replicated backend can then propose a whole batch at
/// once, or cover it with a single ReadIndex round, instead of paying a round
/// trip per command. Every batch must produce exactly one result per command,
/// in order.
pub trait Backend: Send + Sync + 'static {
    /// Executes writes in order. When the future completes, every write that
    /// succeeded is visible to later reads.
    fn write(&self, requests: Vec<WriteRequest>)
    -> impl Future<Output = Vec<BackendResult>> + Send;

    /// Executes reads.
    fn read(&self, queries: Vec<KvQuery>) -> impl Future<Output = Vec<BackendResult>> + Send;

    /// Background work, such as expiring keys. The server polls it for as long
    /// as it runs and drops it on shutdown. It completes only if the backend
    /// fails, which stops the server.
    fn run(&self) -> impl Future<Output = BackendFailure> + Send {
        pending()
    }

    /// Stops the backend and releases what it holds, such as the data
    /// directory. The server calls it last, after every client is gone.
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Changes the cluster itself.
    fn admin(&self, command: AdminCommand) -> impl Future<Output = BackendResult> + Send {
        let _ = command;
        async { Err(BackendError::Rejected(NO_RAFT.into())) }
    }

    /// The members for `RAFT.MEMBERS`, each a list of fields, or `None`
    /// without Raft.
    fn raft_members(&self) -> Option<Vec<Vec<(&'static str, String)>>> {
        None
    }

    /// The fields of `RAFT.STATUS`, or `None` without Raft.
    fn raft_status(&self) -> Option<Vec<(&'static str, String)>> {
        None
    }

    /// Whether this node accepts writes itself; `HELLO` reports it as the role.
    fn is_leader(&self) -> bool {
        true
    }

    /// Extra sections for `INFO`.
    fn info(&self) -> Vec<InfoSection> {
        Vec::new()
    }
}

/// The reply to `RAFT.*` commands on a node without Raft.
pub(crate) const NO_RAFT: &str = "ERR this node runs without Raft";

/// How often expired keys are reclaimed, as in Redis (`hz 10`).
pub(crate) const SWEEP_INTERVAL: Duration = Duration::from_millis(100);

/// Most keys reclaimed in one step.
pub(crate) const SWEEP_BATCH: usize = 256;

/// About the most bytes of keys reclaimed in one step. With Raft, a step is
/// one log entry, which must fit in a peer frame.
pub(crate) const SWEEP_BYTES: usize = 1024 * 1024;

/// This node's wall clock in Unix milliseconds.
#[must_use]
pub fn unix_now_ms() -> u64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX)
}

/// A single node that keeps everything in memory.
#[derive(Debug, Default)]
pub struct MemoryBackend {
    /// Held only for short, synchronous sections, never across an `await`.
    store: Mutex<KvStore>,
}

impl MemoryBackend {
    /// An empty backend.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn store(&self) -> MutexGuard<'_, KvStore> {
        // No operation can leave the store half-changed except by a bug that
        // also panicked, so a poisoned lock adds no information.
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reclaims up to one batch of expired keys. Returns how many it found.
    fn sweep(&self) -> usize {
        let mut store = self.store();
        let now_ms = unix_now_ms().max(store.clock_ms());
        let keys = store.due_keys(now_ms, SWEEP_BATCH, SWEEP_BYTES);
        let found = keys.len();
        if found > 0 {
            store.apply(KvCommand::ExpireDue { keys }, now_ms);
        }
        found
    }
}

impl Backend for MemoryBackend {
    async fn write(&self, requests: Vec<WriteRequest>) -> Vec<BackendResult> {
        let mut store = self.store();
        let now_ms = unix_now_ms().max(store.clock_ms());
        requests
            .into_iter()
            .map(|request| {
                let stamped = request.stamp(now_ms)?;
                Ok(store.apply(stamped.command, stamped.now_ms))
            })
            .collect()
    }

    async fn read(&self, queries: Vec<KvQuery>) -> Vec<BackendResult> {
        let store = self.store();
        let now_ms = unix_now_ms();
        queries
            .iter()
            .map(|query| Ok(store.query(query, now_ms)))
            .collect()
    }

    async fn run(&self) -> BackendFailure {
        let mut ticks = tokio::time::interval(SWEEP_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let mut total = 0;
            loop {
                let found = self.sweep();
                total += found;
                if found == 0 {
                    break;
                }
                // Let connections in between batches.
                tokio::task::yield_now().await;
            }
            if total > 0 {
                tracing::debug!(keys = total, "reclaimed expired keys");
            }
        }
    }

    fn info(&self) -> Vec<InfoSection> {
        let store = self.store();
        let mut fields = Vec::new();
        if !store.is_empty() {
            let counts = format!(
                "keys={},expires={},avg_ttl=0",
                store.len(),
                store.expiring_len()
            );
            fields.push(("db0".to_owned(), counts));
        }
        vec![InfoSection {
            name: "Keyspace",
            fields,
        }]
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::command::Command;

    fn write(args: &[&str]) -> WriteRequest {
        let args = args.iter().map(|a| Bytes::copy_from_slice(a.as_bytes()));
        match Command::parse(args.collect()) {
            Ok(Command::Write(request)) => request,
            other => panic!("not a write: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_batch_reports_each_result_in_order() {
        let backend = MemoryBackend::new();
        let max = i64::MAX.to_string();
        let results = backend
            .write(vec![
                write(&["SET", "k", "1"]),
                write(&["PEXPIRE", "k", &max]),
                write(&["INCR", "k"]),
            ])
            .await;
        let invalid = CommandError::InvalidExpireTime("pexpire");
        assert_eq!(
            results,
            [Ok(Reply::Ok), Err(invalid.into()), Ok(Reply::Integer(2))]
        );
    }

    #[tokio::test]
    async fn expired_keys_are_reclaimed_without_being_read() {
        let backend = MemoryBackend::new();
        let keys = 2 * SWEEP_BATCH + 1;
        let mut batch: Vec<_> = (0..keys)
            .map(|i| write(&["SET", &i.to_string(), "v", "PX", "1"]))
            .collect();
        batch.push(write(&["SET", "keep", "v", "EX", "100"]));
        backend.write(batch).await;
        assert_eq!(backend.store().len(), keys + 1);
        let swept = async {
            while backend.store().len() > 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            failure = backend.run() => panic!("the sweeper stopped: {failure}"),
            result = tokio::time::timeout(Duration::from_secs(10), swept) => result.unwrap(),
        }
        assert_eq!(backend.store().expiring_len(), 1);
    }
}
