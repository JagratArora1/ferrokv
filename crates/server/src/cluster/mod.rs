//! The replicated backend: a Raft node with its disk, its peers and its
//! key-value store.
//!
//! - `driver.rs` runs the node on a thread of its own.
//! - `outbox.rs` merges Raft outputs so that one fsync covers many commands.
//! - `requests.rs` tracks clients waiting for an answer.
//! - `transport.rs` connects the nodes.
//! - `budget.rs` bounds the memory of all queues.
//!
//! Writes are proposed by the leader and answered once the entry with the same
//! index and term is committed and applied. Reads are linearizable: one
//! ReadIndex round (thesis §6.4) covers all reads that arrived together. A
//! node that does not lead forwards commands to the leader, or redirects the
//! client if configured so.

mod budget;
mod driver;
mod outbox;
mod requests;
mod transport;

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ferrokv_raft::{ConfigError, Membership, NodeId, RaftNode, Role, Status, rng_from_seed};
use ferrokv_storage::{Options, Storage, StorageError};
use rand::TryRng;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::auth::{PeerSecret, SecretError};
use crate::backend::{Backend, BackendError, BackendFailure, BackendResult, InfoSection};
use crate::command::{AdminCommand, WriteRequest};
use crate::config::{Config, PeersError};
use crate::kv::{KvCodecError, KvQuery, KvStore};
use crate::peer::Commands;
use budget::Budget;
use driver::{Driver, DriverConfig, Event, SharedView, View};
use requests::Responder;
use transport::{Identity, Inbound, Links};

/// Most bytes of client commands waiting for the cluster, counting at least
/// 1 KiB per command. More are refused with `-BUSY`.
const CLIENT_QUEUE: usize = 64 * 1024 * 1024;

/// Segments are deleted whole, so a snapshot interval should span several.
const SEGMENTS_PER_SNAPSHOT: u64 = 4;

/// Everything a [`RaftBackend`] needs to start.
#[derive(Debug)]
pub struct ClusterConfig {
    /// This node.
    pub node_id: NodeId,
    /// Must be the same on every node.
    pub cluster_id: String,
    /// Must be the same on every node, or `None` on every node. Without it,
    /// peers are not authenticated.
    pub peer_secret: Option<PeerSecret>,
    /// The other nodes and where to dial them. These addresses win over the
    /// ones in the replicated membership.
    pub peers: BTreeMap<NodeId, String>,
    /// Start without a membership and wait to be added to a running cluster.
    /// Without effect if the data directory already holds one.
    pub join: bool,
    /// Accepts connections from peers. `None` only for a cluster of one.
    pub peer_listener: Option<TcpListener>,
    /// Where clients reach this node, for redirects.
    pub client_addr: String,
    /// Holds the WAL and snapshots.
    pub data_dir: PathBuf,
    /// Whether to fsync. **Unsafe when false**; see [`Options::fsync`].
    pub fsync: bool,
    /// Take a snapshot after this many bytes of new log.
    pub snapshot_bytes: u64,
    /// Length of one tick.
    pub tick: Duration,
    /// Shortest election timeout, in ticks.
    pub election_ticks: u64,
    /// Ticks between heartbeats.
    pub heartbeat_ticks: u64,
    /// How long a client waits before it gets an error.
    pub request_timeout: Duration,
    /// Redirect clients to the leader instead of forwarding their commands.
    pub redirect: bool,
    /// Serve reads as a follower, after asking the leader.
    pub follower_reads: bool,
}

/// The node could not start.
#[derive(Debug, Error)]
pub enum StartError {
    /// `--peers` is not valid.
    #[error("{0}")]
    Peers(#[from] PeersError),
    /// The peer secret cannot be used.
    #[error("{0}")]
    Secret(#[from] SecretError),
    /// There are peers but no address for them to connect to.
    #[error("--peers needs --peer-listen, so that the peers can connect back")]
    NoPeerListen,
    /// The peer address cannot be bound.
    #[error("cannot listen for peers on {addr}: {source}")]
    Listen {
        /// The address.
        addr: SocketAddr,
        /// Why it failed.
        source: io::Error,
    },
    /// The data directory cannot be opened.
    #[error("{0}")]
    Storage(#[from] StorageError),
    /// The snapshot is intact on disk but not readable by this version.
    #[error("cannot restore the snapshot: {0}")]
    Snapshot(#[from] KvCodecError),
    /// A Raft setting is not valid.
    #[error("{0}")]
    Raft(#[from] ConfigError),
    /// The operating system refused a thread or random numbers.
    #[error("cannot start the node: {0}")]
    System(#[from] io::Error),
}

impl ClusterConfig {
    /// Checks the command line and binds the peer address.
    ///
    /// # Errors
    ///
    /// Returns an error if `--peers` is invalid or lacks `--peer-listen`, if
    /// the secret cannot be used, or if the address cannot be bound.
    pub async fn from_config(config: &Config) -> Result<Self, StartError> {
        let peers = config.peer_addrs()?;
        let secret_file = config.peer_secret_file.as_deref();
        let peer_secret = secret_file.map(PeerSecret::read).transpose()?;
        let peer_listener = match config.peer_listen {
            Some(addr) => Some(
                TcpListener::bind(addr)
                    .await
                    .map_err(|source| StartError::Listen { addr, source })?,
            ),
            None if peers.is_empty() => None,
            None => return Err(StartError::NoPeerListen),
        };
        Ok(Self {
            node_id: config.node_id(),
            cluster_id: config.cluster_id.clone(),
            peer_secret,
            peers,
            join: config.join,
            peer_listener,
            client_addr: config.listen.to_string(),
            data_dir: config.data_dir.clone(),
            fsync: !config.unsafe_no_fsync,
            snapshot_bytes: config.snapshot_bytes,
            tick: Duration::from_millis(config.tick_ms.max(1)),
            election_ticks: config.election_ticks,
            heartbeat_ticks: config.heartbeat_ticks,
            request_timeout: Duration::from_millis(config.request_timeout_ms),
            redirect: config.redirect,
            follower_reads: config.follower_reads,
        })
    }

    fn raft(&self) -> ferrokv_raft::Config {
        if self.join {
            return self.raft_with(Membership::default());
        }
        let mut voters = self.peers.clone();
        let own_addr = self
            .peer_listener
            .as_ref()
            .and_then(|listener| listener.local_addr().ok())
            .map(|addr| addr.to_string());
        voters.insert(self.node_id, own_addr.unwrap_or_default());
        self.raft_with(Membership {
            voters,
            ..Membership::default()
        })
    }

    fn raft_with(&self, membership: Membership) -> ferrokv_raft::Config {
        ferrokv_raft::Config {
            election_timeout_ticks: self.election_ticks,
            heartbeat_ticks: self.heartbeat_ticks,
            // Lease reads (thesis §6.4.1) must stay off, and there is no
            // setting for them: they need ticks that keep pace with real
            // time, but the driver skips ticks it missed during a slow fsync.
            // A leader could then trust its lease after another node was
            // elected, and serve stale reads.
            lease_ticks: None,
            follower_reads: self.follower_reads,
            ..ferrokv_raft::Config::new(self.node_id, membership)
        }
    }
}

/// How the driver ended; `None` while it runs.
type Outcome = Option<Result<(), BackendFailure>>;

/// A [`Backend`] that replicates through Raft.
#[derive(Debug)]
pub struct RaftBackend {
    events: Sender<Event>,
    client_budget: Budget,
    view: SharedView,
    links: Arc<Links>,
    outcome: watch::Receiver<Outcome>,
    /// Accepts connections from peers. Aborted when dropped.
    tasks: Mutex<JoinSet<()>>,
}

impl RaftBackend {
    /// Recovers the node from its data directory and starts it. Must be
    /// called within a Tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns an error if the data directory cannot be used or a setting is
    /// invalid.
    pub async fn start(config: ClusterConfig) -> Result<Self, StartError> {
        if !config.fsync {
            tracing::warn!("fsync is off: a power loss can lose acknowledged writes");
        }
        let options = Options {
            segment_size: (config.snapshot_bytes / SEGMENTS_PER_SNAPSHOT)
                .clamp(4 * 1024, Options::default().segment_size),
            fsync: config.fsync,
        };
        let dir = config.data_dir.clone();
        let (storage, durable) = tokio::task::spawn_blocking(move || Storage::open(dir, options))
            .await
            .map_err(io::Error::other)??;
        let kv = match &durable.snapshot {
            Some(snapshot) => KvStore::from_snapshot(&snapshot.data)?,
            None => KvStore::new(),
        };
        tracing::info!(
            node = %config.node_id,
            term = %durable.hard_state.term,
            entries = durable.entries.len(),
            keys = kv.len(),
            "recovered the node"
        );
        let node = RaftNode::new(config.raft(), durable, rng_from_seed(random()?))?;

        let (events, queue) = mpsc::channel();
        let mut tasks = JoinSet::new();
        let me = Identity {
            node_id: config.node_id,
            cluster_id: config.cluster_id,
            client_addr: config.client_addr,
            secret: config.peer_secret,
        };
        let links = Arc::new(Links::new(me.clone(), config.peers, events.clone()));
        let client_budget = Budget::new(CLIENT_QUEUE);
        if let Some(listener) = config.peer_listener {
            let inbound = Inbound {
                me,
                links: Arc::clone(&links),
                client_budget: client_budget.clone(),
                events: events.clone(),
            };
            tasks.spawn(inbound.accept_all(listener));
        }

        let driver_config = DriverConfig {
            tick: config.tick,
            request_timeout: config.request_timeout,
            election_timeout: config.tick
                * u32::try_from(config.election_ticks).unwrap_or(u32::MAX),
            redirect: config.redirect,
            follower_reads: config.follower_reads,
            snapshot_bytes: config.snapshot_bytes,
            random: random()?,
        };
        let mut driver = Driver::new(
            driver_config,
            (node, storage, kv),
            (events.clone(), queue),
            Arc::clone(&links),
        );
        let view = driver.view();
        let (ended, outcome) = watch::channel(None);
        std::thread::Builder::new()
            .name(format!("raft-{}", config.node_id.0))
            .spawn(move || {
                let result = driver
                    .run()
                    .map_err(|error| BackendFailure(error.to_string()));
                // Release the data directory before anyone is told.
                drop(driver);
                ended.send_replace(Some(result));
            })?;
        Ok(Self {
            events,
            client_budget,
            view,
            links,
            outcome,
            tasks: Mutex::new(tasks),
        })
    }

    /// Hands commands to the driver and waits for their results.
    async fn execute(&self, commands: Commands) -> Vec<BackendResult> {
        let count = commands.len();
        let share = self.client_budget.try_take(commands.payload_len(), count);
        let Some(permit) = share else {
            return vec![Err(BackendError::Busy); count];
        };
        // If the driver stops, nobody knows how far a write got.
        let lost = if commands.is_write() {
            BackendError::Unknown
        } else {
            BackendError::NoLeader
        };
        let (reply, results) = oneshot::channel();
        let event = Event::Client {
            commands,
            responder: Responder::Local { reply, permit },
        };
        if self.events.send(event).is_err() {
            return vec![Err(BackendError::NoLeader); count];
        }
        results.await.unwrap_or_else(|_| vec![Err(lost); count])
    }

    fn view(&self) -> View {
        self.view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// A random number from the operating system.
fn random() -> io::Result<u64> {
    rand::rngs::SysRng.try_next_u64().map_err(io::Error::other)
}

impl Backend for RaftBackend {
    async fn write(&self, requests: Vec<WriteRequest>) -> Vec<BackendResult> {
        self.execute(Commands::Writes(requests)).await
    }

    async fn read(&self, queries: Vec<KvQuery>) -> Vec<BackendResult> {
        self.execute(Commands::Reads(queries)).await
    }

    async fn admin(&self, command: AdminCommand) -> BackendResult {
        let Some(permit) = self.client_budget.try_take(0, 1) else {
            return Err(BackendError::Busy);
        };
        let (reply, results) = oneshot::channel();
        let event = Event::Admin {
            command,
            responder: Responder::Local { reply, permit },
        };
        let _ = self.events.send(event);
        let result = results.await.ok().and_then(|mut results| results.pop());
        result.unwrap_or(Err(BackendError::Unknown))
    }

    async fn run(&self) -> BackendFailure {
        let mut outcome = self.outcome.clone();
        match outcome.wait_for(Option::is_some).await.as_deref() {
            Ok(Some(Err(failure))) => failure.clone(),
            Ok(_) => BackendFailure("the node was stopped".into()),
            Err(_) => BackendFailure("the driver thread panicked".into()),
        }
    }

    async fn shutdown(&self) {
        let _ = self.events.send(Event::Stop);
        let mut tasks =
            std::mem::take(&mut *self.tasks.lock().unwrap_or_else(PoisonError::into_inner));
        tasks.shutdown().await;
        // An error means that the thread is gone already.
        let _ = self.outcome.clone().wait_for(Option::is_some).await;
        self.links.close();
    }

    fn is_leader(&self) -> bool {
        self.view().status.role == Role::Leader
    }

    fn raft_members(&self) -> Option<Vec<Vec<(&'static str, String)>>> {
        let status = self.view().status;
        let membership = &status.membership;
        let member = |(id, addr): (NodeId, &String)| {
            let kind = if membership.voters.contains_key(&id) {
                "voter"
            } else if membership.is_voter(id) {
                // Until the joint change under way is over.
                "outgoing"
            } else {
                "learner"
            };
            let mut fields = vec![
                ("id", id.0.to_string()),
                ("kind", kind.to_owned()),
                ("addr", addr.clone()),
            ];
            // Only the leader knows how far the others are.
            if let Some((_, index)) = status.match_index.iter().find(|(peer, _)| *peer == id) {
                fields.push(("match_index", index.0.to_string()));
            }
            fields
        };
        Some(membership.addresses().map(member).collect())
    }

    fn raft_status(&self) -> Option<Vec<(&'static str, String)>> {
        Some(status_fields(&self.view().status))
    }

    fn info(&self) -> Vec<InfoSection> {
        let View {
            status,
            wal_bytes,
            keys,
            expiring_keys,
        } = self.view();
        let leads = status.role == Role::Leader;
        let mut replication = vec![
            ("role", if leads { "master" } else { "slave" }.to_owned()),
            ("connected_peers", self.links.connected().to_string()),
        ];
        if let Some(leader) = status.leader.filter(|_| !leads) {
            if let Some((host, port)) = self
                .links
                .client_addr(leader)
                .as_deref()
                .and_then(|addr| addr.rsplit_once(':'))
            {
                replication.push(("master_host", host.to_owned()));
                replication.push(("master_port", port.to_owned()));
            }
            replication.push(("master_link_status", "up".to_owned()));
        }
        for (peer, index) in &status.match_index {
            // One line per follower, as in Redis.
            let state = format!("id={},match_index={}", peer.0, index.0);
            replication.push(("follower", state));
        }
        let mut raft = status_fields(&status);
        raft.push((
            "log_entries",
            (status.last_index.0 - status.snapshot_index.0).to_string(),
        ));
        raft.push(("wal_bytes", wal_bytes.to_string()));
        let keyspace = (keys > 0).then(|| {
            let counts = format!("keys={keys},expires={expiring_keys},avg_ttl=0");
            ("db0", counts)
        });
        [
            ("Replication", replication),
            ("Raft", raft),
            ("Keyspace", keyspace.into_iter().collect()),
        ]
        .into_iter()
        .map(|(name, fields)| InfoSection {
            name,
            fields: fields
                .into_iter()
                .map(|(field, value)| (field.to_owned(), value))
                .collect(),
        })
        .collect()
    }
}

impl Drop for RaftBackend {
    fn drop(&mut self) {
        // The thread ends by itself; nobody can wait for it here.
        let _ = self.events.send(Event::Stop);
        self.links.close();
    }
}

/// The fields of `RAFT.STATUS`. The chaos harness parses them.
fn status_fields(status: &Status) -> Vec<(&'static str, String)> {
    let role = match status.role {
        Role::Follower => "follower",
        Role::PreCandidate => "precandidate",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    };
    let ids = |members: &BTreeMap<NodeId, String>| {
        let ids: Vec<String> = members.keys().map(|id| id.0.to_string()).collect();
        ids.join(",")
    };
    vec![
        ("node_id", status.id.0.to_string()),
        ("role", role.to_owned()),
        ("term", status.term.0.to_string()),
        ("leader", status.leader.map_or(0, |id| id.0).to_string()),
        ("commit_index", status.commit_index.0.to_string()),
        ("applied_index", status.applied_index.0.to_string()),
        ("last_index", status.last_index.0.to_string()),
        ("snapshot_index", status.snapshot_index.0.to_string()),
        ("voters", ids(&status.membership.voters)),
        ("learners", ids(&status.membership.learners)),
        // Empty unless a joint change is under way.
        ("outgoing", ids(&status.membership.outgoing)),
    ]
}
