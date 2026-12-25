//! A local cluster of real processes behind the proxy mesh.
//!
//! Both the chaos runner and the dashboard drive a [`ChaosCluster`]. Nodes are
//! addressed by index `0..n`; node `i` has Raft id `i + 1`.

use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use thiserror::Error;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use crate::client::{Client, ClientError};
use crate::links::LinkTable;
use crate::ports::free_loopback_addrs;
use crate::process::{Launcher, NodeProcess, NodeSpec, ProcessError, ProcessState};
use crate::proxy::ProxyMesh;
use crate::schedule::Fault;
use crate::status::{NodeStatus, Role, StatusError};

/// Largest cluster the harness will start.
pub const MAX_NODES: usize = 9;

/// How long one node may take to answer `RAFT.STATUS`.
const STATUS_TIMEOUT: Duration = Duration::from_millis(200);

/// Pause between polls while waiting for the cluster.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What to start.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// Number of nodes, `1..=MAX_NODES`.
    pub nodes: usize,
    /// How to launch each one.
    pub launcher: Launcher,
    /// Holds `node-<id>.log` and `data/node-<id>/`.
    pub dir: PathBuf,
}

/// The cluster could not be started or controlled.
#[derive(Debug, Error)]
pub enum ClusterError {
    /// The number of nodes is out of range.
    #[error("a cluster needs 1 to {MAX_NODES} nodes, not {0}")]
    Size(usize),
    /// No such node.
    #[error("there is no node {0}")]
    NoSuchNode(usize),
    /// Ports or proxy listeners could not be set up.
    #[error("cannot set up the network: {0}")]
    Network(#[from] io::Error),
    /// A node process could not be started or killed.
    #[error(transparent)]
    Process(#[from] ProcessError),
    /// A node exited by itself while the harness waited for the cluster.
    #[error("node {id} exited by itself ({status}); see {log}", log = .log.display())]
    Exited {
        /// The node.
        id: u64,
        /// Its exit status.
        status: ExitStatus,
        /// Its log file.
        log: PathBuf,
    },
    /// The cluster did not become ready.
    #[error("{waiting_for} did not happen within {limit:?}")]
    NotReady {
        /// What was awaited.
        waiting_for: &'static str,
        /// For how long.
        limit: Duration,
    },
}

/// A status request failed.
#[derive(Debug, Error)]
enum PollError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Status(#[from] StatusError),
}

/// One node as seen from outside.
#[derive(Debug, Clone)]
pub struct NodeView {
    /// Raft id.
    pub id: u64,
    /// Whether its process runs.
    pub process: ProcessState,
    /// Its `RAFT.STATUS`, or `None` if it did not answer.
    pub status: Option<NodeStatus>,
}

/// N node processes, one proxy per directed link. Dropping it kills the nodes.
#[derive(Debug)]
pub struct ChaosCluster {
    nodes: Vec<Mutex<NodeProcess>>,
    clients: Vec<SocketAddr>,
    mesh: ProxyMesh,
}

impl ChaosCluster {
    /// Sets up the proxies and starts every node.
    ///
    /// # Errors
    ///
    /// Returns an error if the size is out of range, or if a port, file or
    /// process cannot be set up. Nodes already started are killed.
    pub async fn start(config: &ClusterConfig) -> Result<Self, ClusterError> {
        let n = config.nodes;
        if !(1..=MAX_NODES).contains(&n) {
            return Err(ClusterError::Size(n));
        }
        let mut clients = free_loopback_addrs(2 * n)?;
        let peers = clients.split_off(n);
        let mesh = ProxyMesh::start(&peers).await?;
        let dir = std::path::absolute(&config.dir)?;
        let mut nodes = Vec::with_capacity(n);
        for (i, id) in (0..n).zip(1u64..) {
            let spec = NodeSpec {
                id,
                cluster_id: "ferrokv-chaos".to_owned(),
                listen: clients[i],
                peer_listen: peers[i],
                peers: (0..n)
                    .zip(1u64..)
                    .filter_map(|(j, peer)| Some((peer, mesh.addr(i, j)?)))
                    .collect(),
                data_dir: dir.join("data").join(format!("node-{id}")),
                log_path: dir.join(format!("node-{id}.log")),
            };
            let mut node = NodeProcess::new(config.launcher.clone(), spec);
            node.start()?;
            nodes.push(Mutex::new(node));
        }
        Ok(Self {
            nodes,
            clients,
            mesh,
        })
    }

    /// Number of nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether the cluster has no nodes (it never does).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// The nodes' client addresses, by index.
    #[must_use]
    pub fn client_addrs(&self) -> &[SocketAddr] {
        &self.clients
    }

    fn node(&self, index: usize) -> Result<MutexGuard<'_, NodeProcess>, ClusterError> {
        let node = self
            .nodes
            .get(index)
            .ok_or(ClusterError::NoSuchNode(index + 1))?;
        // A panic elsewhere cannot leave a NodeProcess half updated.
        Ok(node.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Kills a node outright. Returns whether it was running.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node or it cannot be killed.
    pub fn kill(&self, index: usize) -> Result<bool, ClusterError> {
        Ok(self.node(index)?.kill()?)
    }

    /// Starts a node that is down, with its old data directory.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node, it is running, or it cannot
    /// be started.
    pub fn restart(&self, index: usize) -> Result<(), ClusterError> {
        Ok(self.node(index)?.start()?)
    }

    /// Changes which links carry traffic.
    pub fn update_links(&self, change: impl FnOnce(&mut LinkTable)) {
        self.mesh.update(change);
    }

    /// A copy of the link table.
    #[must_use]
    pub fn links(&self) -> LinkTable {
        self.mesh.links()
    }

    /// Applies a fault. "The leader" is `leader`; without one, leader faults
    /// do nothing. Returns what was done, for the report.
    ///
    /// # Errors
    ///
    /// Returns an error if a node cannot be killed.
    pub fn inject(&self, fault: &Fault, leader: Option<usize>) -> Result<String, ClusterError> {
        let mut text = fault.to_string();
        match fault {
            Fault::KillLeader | Fault::IsolateLeader | Fault::DeafLeader => {
                let Some(leader) = leader else {
                    return Ok(format!("{text}: skipped, no leader"));
                };
                text = format!("{text} (n{})", leader + 1);
                match fault {
                    Fault::KillLeader => {
                        self.kill(leader)?;
                    }
                    Fault::IsolateLeader => self.update_links(|links| links.isolate(leader)),
                    _ => self.update_links(|links| {
                        for other in 0..links.len() {
                            links.set(other, leader, false);
                        }
                    }),
                }
            }
            Fault::Kill { nodes } => {
                for &node in nodes {
                    self.kill(node)?;
                }
            }
            Fault::Partition { minority } => {
                let majority: Vec<usize> = (0..self.len())
                    .filter(|node| !minority.contains(node))
                    .collect();
                self.update_links(|links| links.partition(&[minority, &majority]));
            }
            Fault::OneWay { from, to } => {
                self.update_links(|links| links.set(*from, *to, false));
            }
            Fault::Slow { node, delay_ms } => {
                let delay = Duration::from_millis(*delay_ms);
                self.update_links(|links| links.delay_node(*node, delay));
            }
        }
        Ok(text)
    }

    /// Heals every link and starts every node that is down.
    ///
    /// # Errors
    ///
    /// Returns an error if a node cannot be started.
    pub fn repair(&self) -> Result<(), ClusterError> {
        self.update_links(LinkTable::heal);
        for index in 0..self.len() {
            let mut node = self.node(index)?;
            if node.state() != ProcessState::Up {
                node.start()?;
            }
        }
        Ok(())
    }

    /// Exits the harness did not cause, as `(node id, exit status)`.
    #[must_use]
    pub fn crashes(&self) -> Vec<(u64, String)> {
        let mut crashes = Vec::new();
        for index in 0..self.len() {
            if let Ok(mut node) = self.node(index) {
                node.state();
                let id = node.spec().id;
                crashes.extend(node.crashes().iter().map(|status| (id, status.clone())));
            }
        }
        crashes
    }

    /// Asks every running node for its status, all at once.
    pub async fn view(&self) -> Vec<NodeView> {
        let mut views = Vec::with_capacity(self.len());
        let mut polls = JoinSet::new();
        for index in 0..self.len() {
            let Ok(mut node) = self.node(index) else {
                continue;
            };
            let process = node.state();
            views.push(NodeView {
                id: node.spec().id,
                process,
                status: None,
            });
            if process == ProcessState::Up {
                let addr = self.clients[index];
                polls.spawn(async move { (index, poll(addr).await) });
            }
        }
        while let Some(joined) = polls.join_next().await {
            match joined {
                Ok((index, Ok(status))) => views[index].status = Some(status),
                Ok((index, Err(error))) => {
                    tracing::debug!(node = index + 1, %error, "no status");
                }
                Err(error) => tracing::warn!(%error, "status poll failed"),
            }
        }
        views
    }

    /// The index of the node that claims to lead the highest term, if any. A
    /// deposed leader that has not noticed yet has a lower term.
    pub async fn leader(&self) -> Option<usize> {
        leader_of(&self.view().await)
    }

    /// Waits until every node answers, one leads, and all have applied
    /// everything that the leader has committed.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::NotReady`] after `limit`, or
    /// [`ClusterError::Exited`] as soon as a node is found to have crashed.
    pub async fn wait_until_settled(&self, limit: Duration) -> Result<(), ClusterError> {
        let deadline = Instant::now() + limit;
        loop {
            let views = self.view().await;
            if is_settled(&views) {
                return Ok(());
            }
            for (index, view) in views.iter().enumerate() {
                if let ProcessState::Crashed(status) = view.process {
                    return Err(ClusterError::Exited {
                        id: view.id,
                        status,
                        log: self.node(index)?.spec().log_path.clone(),
                    });
                }
            }
            if Instant::now() >= deadline {
                return Err(ClusterError::NotReady {
                    waiting_for: "agreement of all nodes on a leader and commit index",
                    limit,
                });
            }
            sleep(POLL_INTERVAL).await;
        }
    }
}

async fn poll(addr: SocketAddr) -> Result<NodeStatus, PollError> {
    let mut client = Client::connect(addr, STATUS_TIMEOUT).await?;
    let command = vec![Bytes::from_static(b"RAFT.STATUS")];
    let reply = client.request(command, STATUS_TIMEOUT).await?;
    Ok(NodeStatus::from_frame(&reply)?)
}

/// See [`ChaosCluster::leader`].
fn leader_of(views: &[NodeView]) -> Option<usize> {
    views
        .iter()
        .enumerate()
        .filter_map(|(index, view)| Some((index, view.status.as_ref()?)))
        .filter(|(_, status)| status.role == Role::Leader)
        .max_by_key(|(_, status)| status.term)
        .map(|(index, _)| index)
}

fn is_settled(views: &[NodeView]) -> bool {
    let Some(leader) = leader_of(views).and_then(|index| views[index].status.as_ref()) else {
        return false;
    };
    views.iter().all(|view| {
        view.status.as_ref().is_some_and(|status| {
            status.term == leader.term
                && status.leader == Some(leader.node_id)
                && status.applied_index >= leader.commit_index
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(id: u64, role: Role, term: u64, leader: u64, index: u64) -> NodeView {
        NodeView {
            id,
            process: ProcessState::Up,
            status: Some(NodeStatus {
                node_id: id,
                role,
                term,
                leader: Some(leader).filter(|&id| id != 0),
                commit_index: index,
                applied_index: index,
                last_index: index,
                snapshot_index: 0,
                voters: vec![1, 2, 3],
                learners: vec![],
            }),
        }
    }

    #[test]
    fn deposed_leader_loses_to_the_higher_term() {
        let views = [
            view(1, Role::Leader, 3, 1, 9),
            view(2, Role::Leader, 4, 2, 9),
            view(3, Role::Follower, 4, 2, 9),
        ];
        assert_eq!(leader_of(&views), Some(1));
        assert!(!is_settled(&views));
        assert_eq!(leader_of(&views[2..]), None);
    }

    #[test]
    fn settled_needs_every_node_caught_up() {
        let mut views = vec![
            view(1, Role::Leader, 4, 1, 9),
            view(2, Role::Follower, 4, 1, 9),
        ];
        assert!(is_settled(&views));
        views.push(view(3, Role::Follower, 4, 1, 8));
        assert!(!is_settled(&views));
        views[2].status = None;
        assert!(!is_settled(&views));
    }

    #[tokio::test]
    async fn rejects_bad_sizes() {
        for nodes in [0, MAX_NODES + 1] {
            let config = ClusterConfig {
                nodes,
                launcher: Launcher::new("unused"),
                dir: PathBuf::new(),
            };
            let error = ChaosCluster::start(&config).await.unwrap_err();
            assert!(matches!(error, ClusterError::Size(_)));
        }
    }
}
