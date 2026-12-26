//! Command-line and environment configuration for a node.
//!
//! Every flag can also be set through the environment variable named in its
//! `env` attribute; `.env.example` lists them all. ferrokv does not load `.env`
//! files itself, so export the variables in your shell or pass flags.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use ferrokv_raft::NodeId;

/// The default client (RESP) port. It is not Redis's 6379 so that ferrokv and
/// a real Redis can run side by side for benchmark comparisons.
pub const DEFAULT_CLIENT_ADDR: &str = "127.0.0.1:7379";

/// The default limit on simultaneous client connections.
pub const DEFAULT_MAX_CLIENTS: usize = 1024;

/// The default cluster name.
pub const DEFAULT_CLUSTER_ID: &str = "ferrokv";

/// The default tick length (ARCHITECTURE §3.3).
pub const DEFAULT_TICK_MS: u64 = 10;

/// The default election timeout: 500 ms to 1 s. An fsync blocks the driver, and
/// several nodes may share one laptop disk, so the 100 ms of the Raft core's
/// own default would cause needless elections.
pub const DEFAULT_ELECTION_TICKS: u64 = 50;

/// The default heartbeat interval: 50 ms.
pub const DEFAULT_HEARTBEAT_TICKS: u64 = 5;

/// The default time limit for a client command.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 5_000;

/// The default amount of new log between snapshots.
pub const DEFAULT_SNAPSHOT_BYTES: u64 = 64 * 1024 * 1024;

/// Configuration for one ferrokv node.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(name = "ferrokv-server", version, about = "A ferrokv node")]
pub struct Config {
    /// This node's Raft id. Must be unique in the cluster and never reused.
    /// 0 is reserved for "no node".
    #[arg(long, env = "FERROKV_NODE_ID", default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..))]
    pub node_id: u64,

    /// Address for Redis clients (RESP).
    #[arg(long, env = "FERROKV_LISTEN", default_value = DEFAULT_CLIENT_ADDR)]
    pub listen: SocketAddr,

    /// Address for Raft traffic from peers. Required with --peers. Without
    /// --peer-secret-file, whoever reaches it can corrupt the cluster. Never
    /// encrypted: keep it on a trusted network.
    #[arg(long, env = "FERROKV_PEER_LISTEN")]
    pub peer_listen: Option<SocketAddr>,

    /// The other nodes as comma-separated `id=host:port` pairs, each with the
    /// peer address this node dials. Empty for a cluster of one.
    #[arg(long, env = "FERROKV_PEERS", value_delimiter = ',')]
    pub peers: Vec<String>,

    /// Start as a new node that waits to be added to a running cluster with
    /// `RAFT.ADDLEARNER`. `--peers` then only says where to reach its nodes.
    /// Has no effect once the node has been added.
    #[arg(long, env = "FERROKV_JOIN", requires = "peers")]
    pub join: bool,

    /// Names the cluster. Nodes refuse peers from another cluster.
    #[arg(long, env = "FERROKV_CLUSTER_ID", default_value = DEFAULT_CLUSTER_ID)]
    pub cluster_id: String,

    /// File with a secret that all nodes share, to refuse peers that do not
    /// know it. At least 32 random bytes, for example from
    /// `openssl rand -hex 32`. Needed on every node or on none.
    #[arg(long, env = "FERROKV_PEER_SECRET_FILE")]
    pub peer_secret_file: Option<PathBuf>,

    /// Directory for the WAL and snapshots.
    #[arg(long, env = "FERROKV_DATA_DIR", default_value = "./data")]
    pub data_dir: PathBuf,

    /// Most client connections served at once; more are refused with an error.
    #[arg(long, env = "FERROKV_MAX_CLIENTS", default_value_t = DEFAULT_MAX_CLIENTS)]
    pub max_clients: usize,

    /// Answer clients with `-MOVED 0 <leader>` instead of forwarding their
    /// commands when another node leads.
    #[arg(long, env = "FERROKV_REDIRECT")]
    pub redirect: bool,

    /// As a follower, serve reads from this node after asking the leader how
    /// far it must have applied, instead of forwarding them. Reads stay
    /// linearizable, but whether a key has expired then depends on this node's
    /// clock.
    #[arg(long, env = "FERROKV_FOLLOWER_READS")]
    pub follower_reads: bool,

    /// Length of one Raft clock tick in milliseconds.
    #[arg(long, env = "FERROKV_TICK_MS", default_value_t = DEFAULT_TICK_MS)]
    pub tick_ms: u64,

    /// Shortest election timeout in ticks; the actual one is random, up to
    /// twice as long.
    #[arg(long, env = "FERROKV_ELECTION_TICKS", default_value_t = DEFAULT_ELECTION_TICKS)]
    pub election_ticks: u64,

    /// Ticks between a leader's heartbeats.
    #[arg(long, env = "FERROKV_HEARTBEAT_TICKS", default_value_t = DEFAULT_HEARTBEAT_TICKS)]
    pub heartbeat_ticks: u64,

    /// How long a client waits for the cluster before it gets an error.
    #[arg(long, env = "FERROKV_REQUEST_TIMEOUT_MS", default_value_t = DEFAULT_REQUEST_TIMEOUT_MS)]
    pub request_timeout_ms: u64,

    /// Take a snapshot and shorten the WAL after this many bytes of new log.
    #[arg(long, env = "FERROKV_SNAPSHOT_BYTES", default_value_t = DEFAULT_SNAPSHOT_BYTES)]
    pub snapshot_bytes: u64,

    /// Keep everything in memory on a single node, without Raft or a WAL. For
    /// benchmarks; all data is lost on exit.
    #[arg(long, conflicts_with_all = ["peers", "peer_listen", "peer_secret_file"])]
    pub in_memory: bool,

    /// Do not fsync the WAL. UNSAFE: a power loss can lose acknowledged
    /// writes and break Raft's guarantees. For benchmarks only.
    #[arg(long)]
    pub unsafe_no_fsync: bool,
}

/// One entry of `--peers` is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PeersError {
    /// Not of the form `id=host:port`.
    #[error("peer {0:?} is not of the form id=host:port")]
    Malformed(String),
    /// The same id twice.
    #[error("peer id {0} is listed twice")]
    Duplicate(NodeId),
    /// The node itself is listed.
    #[error("--peers lists this node itself ({0}); it must hold only the others")]
    Itself(NodeId),
}

/// Longest `host:port`: DNS names have at most 253 characters.
pub(crate) const MAX_ADDR_LEN: usize = 253 + 1 + 5;

/// Whether `addr` has the form `host:port`.
pub(crate) fn is_host_port(addr: &str) -> bool {
    addr.len() <= MAX_ADDR_LEN
        && addr
            .rsplit_once(':')
            .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok())
}

impl Default for Config {
    /// The same defaults as the command line, ignoring the environment.
    fn default() -> Self {
        Self {
            node_id: 1,
            listen: SocketAddr::from(([127, 0, 0, 1], 7379)),
            peer_listen: None,
            peers: Vec::new(),
            peer_secret_file: None,
            join: false,
            data_dir: PathBuf::from("./data"),
            max_clients: DEFAULT_MAX_CLIENTS,
            cluster_id: DEFAULT_CLUSTER_ID.to_owned(),
            redirect: false,
            follower_reads: false,
            tick_ms: DEFAULT_TICK_MS,
            election_ticks: DEFAULT_ELECTION_TICKS,
            heartbeat_ticks: DEFAULT_HEARTBEAT_TICKS,
            request_timeout_ms: DEFAULT_REQUEST_TIMEOUT_MS,
            snapshot_bytes: DEFAULT_SNAPSHOT_BYTES,
            in_memory: false,
            unsafe_no_fsync: false,
        }
    }
}

impl Config {
    /// This node's id as the Raft core's type.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        NodeId(self.node_id)
    }

    /// The parsed `--peers`: every other node and the address to dial it at.
    ///
    /// # Errors
    ///
    /// Returns an error for a malformed pair, a duplicate, or this node's id.
    pub fn peer_addrs(&self) -> Result<BTreeMap<NodeId, String>, PeersError> {
        let mut peers = BTreeMap::new();
        for pair in self.peers.iter().filter(|pair| !pair.is_empty()) {
            let malformed = || PeersError::Malformed(pair.clone());
            let (id, addr) = pair.split_once('=').ok_or_else(malformed)?;
            let id = NodeId(id.trim().parse().map_err(|_| malformed())?);
            let addr = addr.trim();
            if id.0 == 0 || !is_host_port(addr) {
                return Err(malformed());
            }
            if id == self.node_id() {
                return Err(PeersError::Itself(id));
            }
            if peers.insert(id, addr.to_owned()).is_some() {
                return Err(PeersError::Duplicate(id));
            }
        }
        Ok(peers)
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_definition_is_valid() {
        Config::command().debug_assert();
    }

    #[test]
    fn defaults_bind_to_localhost() {
        let config = Config::try_parse_from(["ferrokv-server"]).unwrap();
        assert_eq!(config.listen, DEFAULT_CLIENT_ADDR.parse().unwrap());
        assert!(config.listen.ip().is_loopback());
        assert_eq!(config.node_id(), NodeId(1));
        assert!(config.peers.is_empty());
        assert_eq!(config, Config::default());
    }

    #[test]
    fn parses_flags() {
        let config = Config::try_parse_from([
            "ferrokv-server",
            "--node-id",
            "2",
            "--listen",
            "127.0.0.1:7002",
            "--peers",
            "1=127.0.0.1:7101,3=127.0.0.1:7103",
        ])
        .unwrap();
        assert_eq!(config.node_id(), NodeId(2));
        assert_eq!(config.listen.port(), 7002);
        assert_eq!(config.peers, ["1=127.0.0.1:7101", "3=127.0.0.1:7103"]);
    }

    #[test]
    fn peers_are_checked() {
        let peers = |pairs: &[&str]| {
            Config {
                peers: pairs.iter().map(|p| (*p).to_owned()).collect(),
                ..Config::default()
            }
            .peer_addrs()
        };
        assert_eq!(peers(&[]), Ok(BTreeMap::new()));
        assert_eq!(
            peers(&["2=localhost:7102", "3=[::1]:7103"]),
            Ok(BTreeMap::from([
                (NodeId(2), "localhost:7102".to_owned()),
                (NodeId(3), "[::1]:7103".to_owned())
            ]))
        );
        for bad in ["2", "0=h:1", "x=h:1", "2=h", "2=:1", "2=h:x"] {
            assert_eq!(peers(&[bad]), Err(PeersError::Malformed(bad.to_owned())));
        }
        assert_eq!(peers(&["1=h:1"]), Err(PeersError::Itself(NodeId(1))));
        assert_eq!(
            peers(&["2=h:1", "2=h:2"]),
            Err(PeersError::Duplicate(NodeId(2)))
        );
    }
}
