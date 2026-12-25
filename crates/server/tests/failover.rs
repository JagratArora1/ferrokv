//! Measures how long writes fail after the leader is killed. This is a
//! measurement, not a check, so it only runs when asked for:
//!
//! ```text
//! cargo test --release -p ferrokv-server --test failover -- --ignored --nocapture
//! ```
//!
//! `FAILOVER_ROUNDS` sets the number of kills (default 20).

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::{PATIENCE, connect, run};
use redis::cmd;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

/// A node in its own process, with default settings.
struct Node {
    process: Child,
    client: SocketAddr,
}

impl Drop for Node {
    fn drop(&mut self) {
        // SIGKILL, or TerminateProcess: no goodbye to anybody.
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

type Addrs = BTreeMap<u64, (SocketAddr, SocketAddr)>;

fn spawn(id: u64, addrs: &Addrs, dir: &Path) -> Node {
    let (client, peer) = addrs[&id];
    let peers: Vec<String> = addrs
        .iter()
        .filter(|(other, _)| **other != id)
        .map(|(other, (_, peer))| format!("{other}={peer}"))
        .collect();
    let mut command = Command::new(env!("CARGO_BIN_EXE_ferrokv-server"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("FERROKV_")) {
        command.env_remove(name);
    }
    let process = command
        .args(["--node-id", &id.to_string()])
        .args(["--listen", &client.to_string()])
        .args(["--peer-listen", &peer.to_string()])
        .args(["--peers", &peers.join(",")])
        .arg("--data-dir")
        .arg(dir.join(id.to_string()))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    Node { process, client }
}

async fn leader_seen_by(addr: SocketAddr) -> Option<u64> {
    // The node may still be starting.
    tokio::net::TcpStream::connect(addr).await.ok()?;
    let mut con = connect(addr, "").await;
    let status: BTreeMap<String, String> = cmd("RAFT.STATUS").query_async(&mut con).await.unwrap();
    status["leader"].parse().ok().filter(|id| *id != 0)
}

/// Waits until all nodes run and agree on a leader.
async fn settled(nodes: &BTreeMap<u64, Node>) -> u64 {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let mut leaders = Vec::new();
        for node in nodes.values() {
            leaders.push(leader_seen_by(node.client).await);
        }
        leaders.dedup();
        if let [Some(leader)] = leaders[..] {
            return leader;
        }
        assert!(Instant::now() < deadline, "no leader: {leaders:?}");
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement; see the top of the file"]
async fn time_from_killing_the_leader_to_the_next_write() {
    let rounds: usize =
        std::env::var("FAILOVER_ROUNDS").map_or(20, |rounds| rounds.parse().unwrap());
    let dir = tempfile::tempdir().unwrap();
    // All bound at once so that they differ, then released for the nodes.
    let listeners: Vec<_> = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addr = |i: usize| listeners[i].local_addr().unwrap();
    let addrs: Addrs = (1..=3)
        .zip((0..6).step_by(2))
        .map(|(id, i)| (id, (addr(i), addr(i + 1))))
        .collect();
    drop(listeners);
    let mut nodes: BTreeMap<u64, Node> = (1..=3)
        .map(|id| (id, spawn(id, &addrs, dir.path())))
        .collect();

    let mut times = Vec::new();
    for round in 1..=rounds {
        settled(&nodes).await;
        // Let the node that came back catch up, so that rounds are alike.
        sleep(Duration::from_secs(1)).await;
        let leader = settled(&nodes).await;
        let mut clients = Vec::new();
        for node in nodes.iter().filter(|(id, _)| **id != leader) {
            let mut con = connect(node.1.client, "").await;
            run(&mut con, "SET before kill").await.unwrap();
            clients.push(con);
        }

        // Clients of both survivors write until one succeeds.
        let killed = Instant::now();
        drop(nodes.remove(&leader));
        let mut writers = JoinSet::new();
        for mut con in clients {
            writers.spawn(async move {
                while run(&mut con, &format!("SET after {round}")).await.is_err() {
                    assert!(killed.elapsed() < PATIENCE, "no new leader");
                    sleep(Duration::from_millis(1)).await;
                }
                killed.elapsed()
            });
        }
        let time = writers.join_next().await.unwrap().unwrap();
        println!("round {round}: killed node {leader}, next write after {time:.0?}");
        times.push(time);
        nodes.insert(leader, spawn(leader, &addrs, dir.path()));
    }
    times.sort_unstable();
    println!(
        "{rounds} rounds: min {:.0?}, median {:.0?}, max {:.0?}",
        times[0],
        times[rounds / 2],
        times[rounds - 1],
    );
}
