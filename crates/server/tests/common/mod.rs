//! Starts in-process servers for tests.

// Each test binary uses only a part of this module.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ferrokv_raft::NodeId;
use ferrokv_server::auth::PeerSecret;
use ferrokv_server::backend::{Backend, BackendFailure, MemoryBackend};
use ferrokv_server::cluster::{ClusterConfig, RaftBackend};
use ferrokv_server::config::Config;
use ferrokv_server::server::{ConnectionLimits, Server};
use redis::aio::MultiplexedConnection;
use redis::{RedisResult, Value, cmd};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

pub const PATIENCE: Duration = Duration::from_secs(20);

pub struct TestServer {
    pub addr: SocketAddr,
    stop: oneshot::Sender<()>,
    running: JoinHandle<Result<(), BackendFailure>>,
}

impl TestServer {
    /// Starts an in-memory server on an ephemeral port.
    pub async fn start() -> Self {
        Self::start_with(Config::default(), ConnectionLimits::default()).await
    }

    /// Like `start`, whatever `config.listen` says.
    pub async fn start_with(config: Config, limits: ConnectionLimits) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::serve(listener, config, limits, MemoryBackend::new())
    }

    pub fn serve<B: Backend>(
        listener: TcpListener,
        config: Config,
        limits: ConnectionLimits,
        backend: B,
    ) -> Self {
        let server = Server::from_listener(listener, config, Arc::new(backend)).unwrap();
        let addr = server.local_addr();
        let (stop, stopped) = oneshot::channel();
        let running = tokio::spawn(server.with_limits(limits).run_until(async {
            let _ = stopped.await;
        }));
        Self {
            addr,
            stop,
            running,
        }
    }

    /// Shuts the server down and checks that it stops cleanly.
    pub async fn stop(self) {
        let _ = self.stop.send(());
        self.running.await.unwrap().unwrap();
    }
}

/// Settings of a test cluster.
#[derive(Clone)]
pub struct Options {
    pub nodes: u64,
    pub redirect: bool,
    pub follower_reads: bool,
    pub snapshot_bytes: u64,
    pub request_timeout: Duration,
    /// In ticks of 5 ms.
    pub election_ticks: u64,
    pub peer_secret: Option<PeerSecret>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            nodes: 3,
            redirect: false,
            follower_reads: false,
            snapshot_bytes: 64 << 20,
            request_timeout: Duration::from_secs(5),
            election_ticks: 40,
            peer_secret: None,
        }
    }
}

/// A cluster of in-process nodes with real sockets and disks.
pub struct TestCluster {
    options: Options,
    dir: tempfile::TempDir,
    /// Client and peer address of each node; kept across restarts.
    addrs: BTreeMap<u64, (SocketAddr, SocketAddr)>,
    pub nodes: BTreeMap<u64, TestServer>,
}

impl TestCluster {
    pub async fn start(options: Options) -> Self {
        let mut listeners = Vec::new();
        for id in 1..=options.nodes {
            let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listeners.push((id, client, peer));
        }
        let addrs = listeners
            .iter()
            .map(|(id, client, peer)| {
                let addrs = (client.local_addr().unwrap(), peer.local_addr().unwrap());
                (*id, addrs)
            })
            .collect();
        let mut cluster = Self {
            options,
            dir: tempfile::tempdir().unwrap(),
            addrs,
            nodes: BTreeMap::new(),
        };
        for (id, client, peer) in listeners {
            cluster.launch(id, client, peer, false).await;
        }
        cluster
    }

    async fn launch(&mut self, id: u64, client: TcpListener, peer: TcpListener, join: bool) {
        let peers = self
            .addrs
            .iter()
            .filter(|(other, _)| **other != id)
            .map(|(other, (_, peer))| (NodeId(*other), peer.to_string()))
            .collect();
        let backend = RaftBackend::start(ClusterConfig {
            node_id: NodeId(id),
            cluster_id: "test".into(),
            peer_secret: self.options.peer_secret.clone(),
            peers,
            join,
            peer_listener: Some(peer),
            client_addr: client.local_addr().unwrap().to_string(),
            data_dir: self.data_dir(id),
            fsync: true,
            snapshot_bytes: self.options.snapshot_bytes,
            tick: Duration::from_millis(5),
            election_ticks: self.options.election_ticks,
            heartbeat_ticks: 4,
            request_timeout: self.options.request_timeout,
            redirect: self.options.redirect,
            follower_reads: self.options.follower_reads,
        })
        .await
        .unwrap();
        let limits = ConnectionLimits::default();
        let server = TestServer::serve(client, Config::default(), limits, backend);
        self.nodes.insert(id, server);
    }

    pub fn data_dir(&self, id: u64) -> PathBuf {
        self.dir.path().join(id.to_string())
    }

    /// Stops a node. Its data directory stays.
    pub async fn stop_node(&mut self, id: u64) {
        self.nodes.remove(&id).unwrap().stop().await;
    }

    /// Starts a stopped node again from its data directory.
    pub async fn restart_node(&mut self, id: u64) {
        let (client, peer) = self.addrs[&id];
        let client = TcpListener::bind(client).await.unwrap();
        let peer = TcpListener::bind(peer).await.unwrap();
        self.launch(id, client, peer, false).await;
    }

    /// Starts a new node that waits to be added. The running nodes learn its
    /// address only from the membership.
    pub async fn join_node(&mut self, id: u64) -> SocketAddr {
        let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = peer.local_addr().unwrap();
        self.addrs.insert(id, (client.local_addr().unwrap(), addr));
        self.launch(id, client, peer, true).await;
        addr
    }

    pub async fn connect(&self, id: u64) -> MultiplexedConnection {
        connect(self.nodes[&id].addr, "").await
    }

    /// Waits until every running voter agrees on a leader; returns its id.
    pub async fn leader(&self) -> u64 {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let mut leaders = Vec::new();
            for &id in self.nodes.keys() {
                let status = self.status(id).await;
                // New and removed nodes may not know the leader.
                if status["voters"].split(',').any(|v| v == id.to_string()) {
                    leaders.push(status["leader"].parse::<u64>().unwrap());
                }
            }
            leaders.dedup();
            if let [leader] = leaders[..]
                && self.nodes.contains_key(&leader)
            {
                return leader;
            }
            assert!(Instant::now() < deadline, "no leader: {leaders:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    pub async fn status(&self, id: u64) -> BTreeMap<String, String> {
        let mut con = self.connect(id).await;
        let fields: Vec<(String, String)> = cmd("RAFT.STATUS").query_async(&mut con).await.unwrap();
        fields.into_iter().collect()
    }

    /// Some running node that is not `id`.
    pub fn other_than(&self, id: u64) -> u64 {
        *self.nodes.keys().find(|other| **other != id).unwrap()
    }

    pub async fn stop(mut self) {
        for (_, node) in std::mem::take(&mut self.nodes) {
            node.stop().await;
        }
    }
}

pub async fn connect(addr: SocketAddr, query: &str) -> MultiplexedConnection {
    let client = redis::Client::open(format!("redis://{addr}/{query}")).unwrap();
    // The server decides when a command has taken too long.
    let config = redis::AsyncConnectionConfig::new().set_response_timeout(Some(PATIENCE));
    client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .unwrap()
}

/// Runs a command written as a space-separated line.
pub async fn run(con: &mut MultiplexedConnection, line: &str) -> RedisResult<Value> {
    let mut args = line.split(' ');
    let mut command = cmd(args.next().unwrap());
    for arg in args {
        command.arg(arg);
    }
    command.query_async(con).await
}

pub fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}
