//! What the dashboard needs from a cluster, separate from how it is run.

use std::future::Future;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// One node as shown on the page. The status fields are absent while the node
/// does not answer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct NodeSnapshot {
    /// Raft id.
    pub id: u64,
    /// Whether its process runs.
    pub up: bool,
    /// Whether it exited without being killed.
    pub crashed: bool,
    /// Address for Redis clients.
    pub client_addr: String,
    /// Raft role.
    pub role: Option<String>,
    /// Current term.
    pub term: Option<u64>,
    /// The leader it knows of.
    pub leader: Option<u64>,
    /// Highest committed index it knows of.
    pub commit_index: Option<u64>,
    /// Highest applied index.
    pub applied_index: Option<u64>,
    /// Entries in its log after its snapshot.
    pub log_len: Option<u64>,
}

/// The state of the whole cluster, sent as one server-sent event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Snapshot {
    /// Every node, by id.
    pub nodes: Vec<NodeSnapshot>,
    /// Links that are cut, as `[from, to]` ids.
    pub cuts: Vec<[u64; 2]>,
}

/// The body of `POST /partition`, such as `{"isolate": 3}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum PartitionRequest {
    /// Cut every link to and from one node, on top of existing cuts.
    Isolate(u64),
    /// Cut one direction of one link, on top of existing cuts.
    OneWay {
        /// The sender that is no longer heard.
        from: u64,
        /// The node that no longer hears it.
        to: u64,
    },
    /// Replace all cuts: only nodes in the same group can talk, and a node in
    /// no group is isolated.
    Groups(Vec<Vec<u64>>),
}

/// A control request could not be carried out.
#[derive(Debug, Error)]
pub enum ControlError {
    /// No such node.
    #[error("there is no node {0}")]
    NoSuchNode(u64),
    /// The request makes no sense, for example a node in two groups.
    #[error("{0}")]
    Invalid(&'static str),
    /// The node is not in the right state, for example already running.
    #[error("{0}")]
    Conflict(String),
    /// The harness failed.
    #[error("{0}")]
    Failed(String),
}

/// A cluster the dashboard can watch and break. The control methods may block
/// briefly; the server calls them off the async threads.
pub trait Control: Send + Sync + 'static {
    /// The current state.
    fn snapshot(&self) -> impl Future<Output = Snapshot> + Send;

    /// Kills a node.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node, or it is not running.
    fn kill(&self, id: u64) -> Result<(), ControlError>;

    /// Starts a node that is down.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node, or it is running.
    fn restart(&self, id: u64) -> Result<(), ControlError>;

    /// Cuts links.
    ///
    /// # Errors
    ///
    /// Returns an error if the request names a node that does not exist or
    /// contradicts itself.
    fn partition(&self, request: &PartitionRequest) -> Result<(), ControlError>;

    /// Restores every link.
    fn heal(&self);
}
