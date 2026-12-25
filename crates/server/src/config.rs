//! Command-line and environment configuration for a node.
//!
//! Every flag can also be set through the environment variable named in its
//! `env` attribute; `.env.example` lists them all. ferrokv does not load `.env`
//! files itself, so export the variables in your shell or pass flags.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use ferrokv_raft::NodeId;

/// The default client (RESP) port. It is not Redis's 6379 so that ferrokv and
/// a real Redis can run side by side for benchmark comparisons.
pub const DEFAULT_CLIENT_ADDR: &str = "127.0.0.1:7379";

/// The default limit on simultaneous client connections.
pub const DEFAULT_MAX_CLIENTS: usize = 1024;

/// Configuration for one ferrokv node.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(name = "ferrokv-server", version, about = "A ferrokv node")]
pub struct Config {
    /// This node's Raft id. Must be unique in the cluster and never reused.
    #[arg(long, env = "FERROKV_NODE_ID", default_value_t = 1)]
    pub node_id: u64,

    /// Address for Redis clients (RESP).
    #[arg(long, env = "FERROKV_LISTEN", default_value = DEFAULT_CLIENT_ADDR)]
    pub listen: SocketAddr,

    /// Address for Raft traffic from peers (used from M5).
    #[arg(long, env = "FERROKV_PEER_LISTEN")]
    pub peer_listen: Option<SocketAddr>,

    /// Peers as comma-separated `id=host:port` pairs (used from M5).
    #[arg(long, env = "FERROKV_PEERS", value_delimiter = ',')]
    pub peers: Vec<String>,

    /// Directory for the WAL and snapshots (used from M4).
    #[arg(long, env = "FERROKV_DATA_DIR", default_value = "./data")]
    pub data_dir: PathBuf,

    /// Most client connections served at once; more are refused with an error.
    #[arg(long, env = "FERROKV_MAX_CLIENTS", default_value_t = DEFAULT_MAX_CLIENTS)]
    pub max_clients: usize,
}

impl Default for Config {
    /// The same defaults as the command line, ignoring the environment.
    fn default() -> Self {
        Self {
            node_id: 1,
            listen: SocketAddr::from(([127, 0, 0, 1], 7379)),
            peer_listen: None,
            peers: Vec::new(),
            data_dir: PathBuf::from("./data"),
            max_clients: DEFAULT_MAX_CLIENTS,
        }
    }
}

impl Config {
    /// This node's id as the Raft core's type.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        NodeId(self.node_id)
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
}
