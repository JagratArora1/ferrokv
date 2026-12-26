//! Growing and shrinking a running cluster.

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{Options, PATIENCE, TestCluster, bulk, connect, run};
use redis::Value;
use tokio::time::{Instant, sleep};

/// Repeats an admin command until it succeeds: a learner may need time to
/// catch up, and a new leader must commit an entry first.
async fn admin(cluster: &TestCluster, line: &str) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let leader = cluster.leader().await;
        let result = run(&mut cluster.connect(leader).await, line).await;
        let Err(error) = result else { return };
        assert!(Instant::now() < deadline, "{line}: {error}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// The PLAN M8 acceptance test.
#[tokio::test]
async fn replacing_the_leader_under_load_loses_no_writes() {
    let mut cluster = TestCluster::start(Options::default()).await;
    let old = cluster.leader().await;

    // Writers go through every original node and remember what was confirmed.
    let done = Arc::new(AtomicBool::new(false));
    let mut writers = tokio::task::JoinSet::new();
    for id in 1..=3 {
        let (addr, done) = (cluster.nodes[&id].addr, Arc::clone(&done));
        writers.spawn(async move {
            let mut con = connect(addr, "").await;
            let (mut confirmed, mut uncertain) = (Vec::new(), 0);
            for i in 0.. {
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let key = format!("w{id}-{i}");
                match run(&mut con, &format!("SET {key} {i}")).await {
                    Ok(_) => confirmed.push((key, i)),
                    Err(_) => uncertain += 1,
                }
            }
            (confirmed, uncertain)
        });
    }

    let addr = cluster.join_node(4).await;
    admin(&cluster, &format!("RAFT.ADDLEARNER 4 {addr}")).await;
    assert_eq!(cluster.status(old).await["learners"], "4");
    admin(&cluster, "RAFT.PROMOTE 4").await;
    assert_eq!(cluster.status(old).await["voters"], "1,2,3,4");
    admin(&cluster, &format!("RAFT.REMOVE {old}")).await;

    // The others go on without the old leader, which idles.
    let voters: Vec<String> = (1..=4u64)
        .filter(|id| *id != old)
        .map(|id| id.to_string())
        .collect();
    let deadline = Instant::now() + PATIENCE;
    for id in (1..=4).filter(|id| *id != old) {
        loop {
            let status = cluster.status(id).await;
            if status["voters"] == voters.join(",") && status["leader"] != old.to_string() {
                break;
            }
            assert!(Instant::now() < deadline, "node {id}: {status:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }
    sleep(Duration::from_millis(300)).await;
    done.store(true, Ordering::Relaxed);
    let mut confirmed = Vec::new();
    while let Some(writer) = writers.join_next().await {
        let (keys, uncertain) = writer.unwrap();
        println!("{} confirmed, {uncertain} not", keys.len());
        assert!(!keys.is_empty());
        confirmed.extend(keys);
    }
    let removed = cluster.status(old).await;
    assert_ne!(removed["role"], "leader");
    let term = cluster.status(4).await["term"].clone();
    cluster.stop_node(old).await;

    let mut con = cluster.connect(4).await;
    for (key, value) in confirmed {
        let got = run(&mut con, &format!("GET {key}")).await;
        assert_eq!(got, Ok(bulk(&value.to_string())), "{key}");
    }
    // The removed node did not disturb the cluster with elections.
    assert_eq!(cluster.status(4).await["term"], term);

    // Node 4 finds its way back after a restart.
    cluster.stop_node(4).await;
    cluster.restart_node(4).await;
    let mut con = cluster.connect(4).await;
    cluster.leader().await;
    run(&mut con, "SET after restart").await.unwrap();
    assert_eq!(cluster.status(4).await["voters"], voters.join(","));
    cluster.stop().await;
}

#[tokio::test]
async fn transfer_and_refusals() {
    let cluster = TestCluster::start(Options::default()).await;
    let leader = cluster.leader().await;
    let target = cluster.other_than(leader);
    let mut con = cluster.connect(leader).await;
    let mut at_follower = cluster.connect(target).await;
    // Also makes sure that the leader has committed an entry in its term.
    run(&mut con, "SET k v").await.unwrap();

    for (line, detail) in [
        ("RAFT.TRANSFER 9", "node 9 is not a voter"),
        ("RAFT.PROMOTE 9", "invalid membership change"),
        ("RAFT.REMOVE 9", "invalid membership change"),
        ("RAFT.ADDLEARNER 1 h:1", "invalid membership change"),
    ] {
        let error = run(&mut con, line).await.unwrap_err();
        assert_eq!(error.detail(), Some(detail), "{line}");
    }
    let error = run(&mut at_follower, "RAFT.REMOVE 1").await.unwrap_err();
    let addr = cluster.nodes[&leader].addr;
    let expected = format!("not the leader, ask node {leader} at {addr}");
    assert_eq!(error.detail(), Some(expected.as_str()));

    let Ok(Value::Array(members)) = run(&mut at_follower, "RAFT.MEMBERS").await else {
        panic!("not an array");
    };
    assert_eq!(members.len(), 3);

    let line = format!("RAFT.TRANSFER {target}");
    assert_eq!(run(&mut con, &line).await, Ok(Value::Okay));
    assert_eq!(cluster.leader().await, target);
    assert_eq!(run(&mut con, "GET k").await, Ok(bulk("v")));
    cluster.stop().await;
}

#[tokio::test]
async fn a_dead_learner_is_not_promoted() {
    let cluster = TestCluster::start(Options::default()).await;
    let leader = cluster.leader().await;
    // Nothing listens on port 1.
    admin(&cluster, "RAFT.ADDLEARNER 4 127.0.0.1:1").await;
    let mut con = cluster.connect(leader).await;
    let error = run(&mut con, "RAFT.PROMOTE 4").await.unwrap_err();
    assert_eq!(error.detail(), Some("learner has not caught up yet"));
    // A learner does not count toward the quorum.
    run(&mut con, "SET k v").await.unwrap();
    admin(&cluster, "RAFT.REMOVE 4").await;
    assert_eq!(cluster.status(leader).await["learners"], "");
    cluster.stop().await;
}

/// Two of three voters, the leader among them, are replaced in one step while
/// clients write.
#[tokio::test]
async fn a_joint_change_replaces_most_voters_under_load() {
    let mut cluster = TestCluster::start(Options::default()).await;
    let old = cluster.leader().await;
    let stays = cluster.other_than(old);
    for id in [4, 5] {
        let addr = cluster.join_node(id).await;
        admin(&cluster, &format!("RAFT.ADDLEARNER {id} {addr}")).await;
    }
    let mut con = cluster.connect(stays).await;
    let writer = tokio::spawn(async move {
        let mut confirmed = Vec::new();
        for i in 0..300 {
            // The outcome may be unknown while the leader changes.
            if run(&mut con, &format!("SET k{i} {i}")).await.is_ok() {
                confirmed.push(i);
            }
        }
        (con, confirmed)
    });
    admin(&cluster, &format!("RAFT.SETVOTERS {stays} 4 5")).await;

    let voters = format!("{stays},4,5");
    let deadline = Instant::now() + PATIENCE;
    for id in [stays, 4, 5] {
        loop {
            let status = cluster.status(id).await;
            let led = ["0".to_owned(), old.to_string()];
            if status["voters"] == voters
                && status["outgoing"].is_empty()
                && !led.contains(&status["leader"])
            {
                break;
            }
            assert!(Instant::now() < deadline, "node {id}: {status:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }
    let (mut con, confirmed) = writer.await.unwrap();
    assert!(!confirmed.is_empty());

    // The old voters are not needed any more.
    for id in (1..=3).filter(|&id| id != stays) {
        cluster.stop_node(id).await;
    }
    run(&mut con, "SET after change").await.unwrap();
    for i in confirmed {
        let value = run(&mut con, &format!("GET k{i}")).await;
        assert_eq!(value, Ok(bulk(&i.to_string())), "k{i}");
    }
    cluster.stop().await;
}
