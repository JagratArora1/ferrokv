//! The harness against stand-in nodes.
//!
//! A stand-in is this test binary started again to run only [`stand_in_node`].
//! It takes the `ferrokv-server` flags, answers `RAFT.STATUS` as if node 1 led,
//! and passes every other command to one store inside the test. The store
//! survives kills, so the "cluster" is linearizable by construction and the
//! tests exercise the harness, not Raft.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers may panic; clippy.toml only exempts #[test] functions"
)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use ferrokv_chaos::check::{Verdict, apply};
use ferrokv_chaos::client::Client;
use ferrokv_chaos::cluster::{ChaosCluster, ClusterConfig, ClusterError};
use ferrokv_chaos::ports::free_loopback_addrs;
use ferrokv_chaos::process::{Launcher, NodeProcess, NodeSpec, ProcessError, ProcessState};
use ferrokv_chaos::record::{KeyOp, Reply};
use ferrokv_chaos::report::Overall;
use ferrokv_chaos::runner::{RunConfig, run};
use ferrokv_chaos::schedule::Fault;
use ferrokv_chaos::workload::WorkloadConfig;
use ferrokv_server::resp::{self, Frame, Limits};

const STORE_ENV: &str = "STAND_IN_STORE";
const LIMIT: Duration = Duration::from_secs(5);

// ---- the stand-in node ----

/// Not a test: the body of a stand-in process. Ignored, and does nothing
/// without node flags, so running ignored tests is harmless.
#[test]
#[ignore = "runs only as a child process of the other tests"]
fn stand_in_node() {
    let args: Vec<String> = std::env::args().collect();
    let flag = |name: &str| {
        let at = args.iter().position(|arg| arg == name)?;
        args.get(at + 1).cloned()
    };
    let (Some(id), Some(listen)) = (flag("--node-id"), flag("--listen")) else {
        return;
    };
    println!("stand-in {id} started");
    let store = std::env::var(STORE_ENV).ok();
    let listener = TcpListener::bind(listen).unwrap();
    // Never outlive a test run that was itself killed.
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(120));
        std::process::exit(0);
    });
    for stream in listener.incoming() {
        let (id, store) = (id.clone(), store.clone());
        thread::spawn(move || {
            let mut upstream = None;
            serve(stream.unwrap(), |command| match command[0].as_str() {
                "RAFT.STATUS" => status(&id),
                "CRASH" => std::process::exit(7),
                _ => {
                    let store = store.as_ref().expect("no store");
                    let upstream =
                        upstream.get_or_insert_with(|| TcpStream::connect(store).unwrap());
                    ask(upstream, command)
                }
            });
        });
    }
}

fn status(id: &str) -> Frame {
    let role = if id == "1" { "leader" } else { "follower" };
    let fields = [
        ("node_id", id),
        ("role", role),
        ("term", "1"),
        ("leader", "1"),
        ("commit_index", "1"),
        ("applied_index", "1"),
        ("last_index", "1"),
        ("snapshot_index", "0"),
        ("voters", "1,2,3"),
        ("learners", ""),
    ];
    Frame::command(
        fields
            .into_iter()
            .flat_map(|(name, value)| [name.to_owned(), value.to_owned()]),
    )
}

fn read_frame(stream: &mut TcpStream, buf: &mut BytesMut) -> Option<Frame> {
    let mut chunk = [0; 4096];
    loop {
        if let Some((frame, used)) = resp::parse(buf, &Limits::default()).unwrap() {
            buf.advance(used);
            return Some(frame);
        }
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return None,
            Ok(len) => buf.extend_from_slice(&chunk[..len]),
        }
    }
}

fn serve(mut stream: TcpStream, mut answer: impl FnMut(Vec<String>) -> Frame) {
    let mut buf = BytesMut::new();
    while let Some(frame) = read_frame(&mut stream, &mut buf) {
        let args = frame.command_args().unwrap();
        let command = args
            .iter()
            .map(|arg| String::from_utf8(arg.to_vec()).unwrap())
            .collect();
        let mut out = BytesMut::new();
        resp::encode(&answer(command), &mut out);
        if stream.write_all(&out).is_err() {
            return;
        }
    }
}

fn ask(stream: &mut TcpStream, command: Vec<String>) -> Frame {
    let mut out = BytesMut::new();
    resp::encode(&Frame::command(command), &mut out);
    stream.write_all(&out).unwrap();
    read_frame(stream, &mut BytesMut::new()).unwrap()
}

// ---- helpers ----

/// Starts the shared store and returns its address. A store that loses writes
/// acknowledges every 50th one without applying it.
fn store(loses_writes: bool) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let data: Arc<Mutex<HashMap<String, Option<String>>>> = Arc::default();
    let writes = Arc::new(AtomicU64::new(1));
    thread::spawn(move || {
        for stream in listener.incoming() {
            let (data, writes) = (Arc::clone(&data), Arc::clone(&writes));
            thread::spawn(move || {
                serve(stream.unwrap(), |command| {
                    let op = match command[0].as_str() {
                        "GET" => KeyOp::Get,
                        "SET" => KeyOp::Set(command[2].clone()),
                        "DEL" => KeyOp::Del,
                        "INCR" => KeyOp::Incr,
                        other => return Frame::Error(format!("ERR unknown command {other}")),
                    };
                    let mut data = data.lock().unwrap();
                    let state = data.entry(command[1].clone()).or_default();
                    let (next, reply) = apply(state, &op).unwrap();
                    let lost = loses_writes
                        && op != KeyOp::Get
                        && writes.fetch_add(1, Ordering::Relaxed).is_multiple_of(50);
                    if !lost {
                        *state = next;
                    }
                    match reply {
                        Reply::Ok => Frame::Simple("OK".into()),
                        Reply::Integer(n) => Frame::Integer(n),
                        Reply::Value(None) => Frame::Null,
                        Reply::Value(Some(value)) => Frame::Bulk(Bytes::from(value)),
                    }
                });
            });
        }
    });
    addr
}

/// Runs this binary as a stand-in. Everything after `--` is only a test name
/// filter to the test harness, so the node flags pass through untouched.
fn stand_in(store: Option<SocketAddr>) -> Launcher {
    let mut launcher = Launcher::new(std::env::current_exe().unwrap());
    launcher.leading_args = ["--ignored", "--exact", "--nocapture", "stand_in_node", "--"]
        .map(str::to_owned)
        .to_vec();
    if let Some(store) = store {
        launcher.env.push((STORE_ENV.to_owned(), store.to_string()));
    }
    launcher
}

fn node(dir: &Path) -> NodeProcess {
    let addrs = free_loopback_addrs(2).unwrap();
    let spec = NodeSpec {
        id: 1,
        cluster_id: "test".into(),
        listen: addrs[0],
        peer_listen: addrs[1],
        peers: vec![],
        data_dir: dir.join("data"),
        log_path: dir.join("logs").join("node-1.log"),
    };
    NodeProcess::new(stand_in(None), spec)
}

fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !check() {
        assert!(Instant::now() < deadline, "{what} did not happen");
        thread::sleep(Duration::from_millis(20));
    }
}

fn listens(addr: SocketAddr) -> bool {
    TcpStream::connect(addr).is_ok()
}

// ---- process control ----

#[test]
fn kill_and_restart_keep_the_address_and_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = node(dir.path());
    let addr = node.spec().listen;
    assert_eq!(node.state(), ProcessState::Down);
    node.start().unwrap();
    assert!(matches!(
        node.start(),
        Err(ProcessError::AlreadyRunning { id: 1 })
    ));
    eventually("listening", || listens(addr));

    assert!(node.kill().unwrap());
    assert_eq!(node.state(), ProcessState::Down);
    assert!(!listens(addr));
    assert!(!node.kill().unwrap(), "already dead");

    node.start().unwrap();
    eventually("listening again", || listens(addr));
    assert!(node.spec().data_dir.is_dir());
    assert!(node.crashes().is_empty(), "a kill is not a crash");
    let log = std::fs::read_to_string(&node.spec().log_path).unwrap();
    assert_eq!(log.matches("stand-in 1 started").count(), 2, "{log}");
}

#[test]
fn dropping_a_node_kills_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = node(dir.path());
    let addr = node.spec().listen;
    node.start().unwrap();
    eventually("listening", || listens(addr));
    drop(node);
    assert!(!listens(addr));
}

#[tokio::test]
async fn an_exit_the_harness_did_not_cause_is_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = node(dir.path());
    let addr = node.spec().listen;
    node.start().unwrap();
    eventually("listening", || listens(addr));
    let mut client = Client::connect(addr, LIMIT).await.unwrap();
    let error = client.request(vec![Bytes::from("CRASH")], LIMIT).await;
    assert!(!error.unwrap_err().never_sent());
    eventually("crash", || matches!(node.state(), ProcessState::Crashed(_)));
    assert_eq!(node.crashes().len(), 1);
    node.start().unwrap();
    assert_eq!(node.state(), ProcessState::Up);
    assert_eq!(node.crashes().len(), 1, "the crash stays on record");
}

// ---- the cluster and a whole run ----

#[tokio::test]
async fn waiting_for_a_cluster_reports_a_crash_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut launcher = stand_in(None);
    // Runs no test at all, so the "node" exits immediately.
    launcher.leading_args = vec!["--exact".into(), "no_such_test".into(), "--".into()];
    let config = ClusterConfig {
        nodes: 1,
        launcher,
        dir: dir.path().to_owned(),
    };
    let cluster = ChaosCluster::start(&config).await.unwrap();
    let error = cluster.wait_until_settled(LIMIT).await.unwrap_err();
    assert!(
        matches!(error, ClusterError::Exited { id: 1, .. }),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn faults_hit_the_leader_and_repair_undoes_them() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ChaosCluster::start(&ClusterConfig {
        nodes: 3,
        launcher: stand_in(None),
        dir: dir.path().to_owned(),
    })
    .await
    .unwrap();
    cluster.wait_until_settled(LIMIT).await.unwrap();
    let leader = cluster.leader().await;
    assert_eq!(leader, Some(0));

    let what = cluster.inject(&Fault::DeafLeader, leader).unwrap();
    assert_eq!(what, "cut all links into the leader (n1)");
    let links = cluster.links();
    assert!(!links.allows(1, 0) && !links.allows(2, 0) && links.allows(0, 1));

    cluster.inject(&Fault::KillLeader, leader).unwrap();
    let views = cluster.view().await;
    assert_eq!(views[0].process, ProcessState::Down);
    assert!(views[0].status.is_none() && views[1].status.is_some());
    assert_eq!(cluster.leader().await, None);
    let skipped = cluster.inject(&Fault::KillLeader, None).unwrap();
    assert!(skipped.ends_with("skipped, no leader"));

    cluster.repair().unwrap();
    cluster.wait_until_settled(LIMIT).await.unwrap();
    assert!(cluster.links().allows(1, 0));
    assert!(cluster.crashes().is_empty());
    assert!(cluster.kill(3).is_err() && cluster.restart(1).is_err());
}

fn run_config(out: &Path, store: SocketAddr, secs: u64) -> RunConfig {
    RunConfig {
        nodes: 3,
        launcher: stand_in(Some(store)),
        out: out.to_owned(),
        seed: 5,
        duration: Duration::from_secs(secs),
        workload: WorkloadConfig {
            workers: 6,
            registers: 3,
            counters: 2,
            timeout: Duration::from_millis(500),
            think: Duration::from_millis(5),
        },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_correct_cluster_passes_under_faults() {
    let out = tempfile::tempdir().unwrap();
    let config = run_config(out.path(), store(false), 12);
    let finished = run(&config).await.unwrap();
    let report = &finished.report;
    assert_eq!(report.overall(), Overall::Pass, "{}", report.to_markdown());
    assert_eq!(report.verdict, Verdict::Linearizable);
    assert!(report.operations.done > 500, "{:?}", report.operations);
    assert!(report.events.iter().any(|event| event.what == "repair"));

    let read = |name: &str| std::fs::read_to_string(finished.dir.join(name)).unwrap();
    assert!(read("report.md").contains("Verdict: linearizable"));
    let json: serde_json::Value = serde_json::from_str(&read("report.json")).unwrap();
    assert_eq!(json["seed"], 5);
    let lines = read("history.jsonl").lines().count();
    assert_eq!(lines as u64, report.operations.total);
    assert!(read("node-1.log").contains("stand-in 1 started"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_that_loses_writes_is_caught() {
    let out = tempfile::tempdir().unwrap();
    let finished = run(&run_config(out.path(), store(true), 3)).await.unwrap();
    let report = &finished.report;
    assert_eq!(report.overall(), Overall::Fail);
    let Verdict::Violation { detail, .. } = &report.verdict else {
        panic!("not caught: {:?}", report.verdict);
    };
    assert!(detail.contains("NOT LINEARIZABLE"), "{detail}");
}
