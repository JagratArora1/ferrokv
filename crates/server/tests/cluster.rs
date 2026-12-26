//! Clusters of in-process nodes with real sockets, disks and Raft.

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::{Options, PATIENCE, TestCluster, bulk, connect, run};
use ferrokv_server::auth::PeerSecret;
use redis::{Value, cmd, pipe};
use tokio::time::{Instant, sleep};

#[tokio::test]
async fn a_single_node_survives_restarts() {
    let options = Options {
        nodes: 1,
        ..Options::default()
    };
    let mut cluster = TestCluster::start(options).await;
    for round in 1..=3 {
        let mut con = cluster.connect(1).await;
        assert_eq!(run(&mut con, "INCR n").await, Ok(Value::Int(round)));
        run(&mut con, "SET gone v PX 1").await.unwrap();
        cluster.stop_node(1).await;
        cluster.restart_node(1).await;
    }
    let mut con = cluster.connect(1).await;
    assert_eq!(run(&mut con, "GET n").await, Ok(bulk("3")));
    assert_eq!(run(&mut con, "GET gone").await, Ok(Value::Nil));
    let status = cluster.status(1).await;
    assert_eq!(status["role"], "leader");
    assert_eq!(status["voters"], "1");
    cluster.stop().await;
}

#[tokio::test]
async fn data_survives_the_loss_of_the_leader() {
    let mut cluster = TestCluster::start(Options::default()).await;
    let old = cluster.leader().await;
    let mut con = cluster.connect(old).await;
    for i in 0..50 {
        run(&mut con, &format!("SET k{i} v{i}")).await.unwrap();
    }
    cluster.stop_node(old).await;
    let new = cluster.leader().await;
    assert_ne!(new, old);
    let mut con = cluster.connect(new).await;
    for i in 0..50 {
        let value = run(&mut con, &format!("GET k{i}")).await;
        assert_eq!(value, Ok(bulk(&format!("v{i}"))));
    }
    run(&mut con, "SET after 1").await.unwrap();

    // The old leader catches up once it is back.
    cluster.restart_node(old).await;
    wait_until_equal(&cluster).await;
    let mut con = cluster.connect(old).await;
    assert_eq!(run(&mut con, "GET after").await, Ok(bulk("1")));
    cluster.stop().await;
}

/// Waits until every node has applied everything the leader committed.
async fn wait_until_equal(cluster: &TestCluster) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let leader = cluster.leader().await;
        let commit = cluster.status(leader).await["commit_index"].clone();
        let mut behind = Vec::new();
        for &id in cluster.nodes.keys() {
            let applied = cluster.status(id).await["applied_index"].clone();
            if applied != commit {
                behind.push((id, applied));
            }
        }
        if behind.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "{behind:?} not at {commit}");
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn data_survives_a_full_restart() {
    let mut cluster = TestCluster::start(Options::default()).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(leader).await;
    let mut pipeline = pipe();
    for i in 0..500 {
        pipeline.cmd("SET").arg(format!("k{i}")).arg(i).ignore();
    }
    let () = pipeline.query_async(&mut con).await.unwrap();
    for id in 1..=3 {
        cluster.stop_node(id).await;
    }
    for id in 1..=3 {
        cluster.restart_node(id).await;
    }
    cluster.leader().await;
    let mut con = cluster.connect(1).await;
    let mut mget = cmd("MGET");
    for i in 0..500 {
        mget.arg(format!("k{i}"));
    }
    let values: Vec<i64> = mget.query_async(&mut con).await.unwrap();
    assert_eq!(values, (0..500).collect::<Vec<_>>());
    cluster.stop().await;
}

#[tokio::test]
async fn followers_forward_reads_and_writes() {
    let cluster = TestCluster::start(Options::default()).await;
    let leader = cluster.leader().await;
    let follower = cluster.other_than(leader);
    let mut at_leader = cluster.connect(leader).await;
    let mut at_follower = cluster.connect(follower).await;
    for i in 0..20 {
        // A read through one node sees a write through another at once.
        run(&mut at_leader, &format!("SET a {i}")).await.unwrap();
        assert_eq!(
            run(&mut at_follower, "GET a").await,
            Ok(bulk(&i.to_string()))
        );
        run(&mut at_follower, &format!("SET b {i}")).await.unwrap();
        assert_eq!(run(&mut at_leader, "GET b").await, Ok(bulk(&i.to_string())));
    }
    // Errors and TTLs cross the wire too.
    run(&mut at_follower, "SET t x PX 50").await.unwrap();
    let error = run(&mut at_follower, "INCR t").await.unwrap_err();
    assert_eq!(
        error.detail(),
        Some("value is not an integer or out of range")
    );
    sleep(Duration::from_millis(60)).await;
    assert_eq!(run(&mut at_follower, "GET t").await, Ok(Value::Nil));

    let status = cluster.status(follower).await;
    assert_eq!(status["role"], "follower");
    assert_eq!(status["leader"], leader.to_string());
    let info: String = cmd("INFO")
        .arg("replication")
        .query_async(&mut at_follower)
        .await
        .unwrap();
    assert!(info.contains("role:slave\r\n"), "{info}");
    cluster.stop().await;
}

#[tokio::test]
async fn increments_through_all_nodes_add_up() {
    let cluster = TestCluster::start(Options::default()).await;
    cluster.leader().await;
    let mut clients = tokio::task::JoinSet::new();
    for client in 0..9 {
        let mut con = cluster.connect(client % 3 + 1).await;
        clients.spawn(async move {
            for _ in 0..10 {
                let mut pipeline = pipe();
                for _ in 0..10 {
                    pipeline.cmd("INCR").arg("n");
                }
                let replies: Vec<i64> = pipeline.query_async(&mut con).await.unwrap();
                assert!(replies.is_sorted_by(|a, b| a < b), "{replies:?}");
            }
        });
    }
    while let Some(done) = clients.join_next().await {
        done.unwrap();
    }
    for id in 1..=3 {
        let mut con = cluster.connect(id).await;
        assert_eq!(run(&mut con, "GET n").await, Ok(bulk("900")), "node {id}");
    }
    cluster.stop().await;
}

#[tokio::test]
async fn without_a_quorum_a_new_write_is_refused_and_a_started_one_is_unknown() {
    let options = Options {
        request_timeout: Duration::from_millis(500),
        ..Options::default()
    };
    let mut cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(leader).await;
    run(&mut con, "SET k before").await.unwrap();
    for id in 1..=3 {
        if id != leader {
            cluster.stop_node(id).await;
        }
    }
    // The leader does not know yet, so it appends this to its log.
    let error = run(&mut con, "SET k maybe").await.unwrap_err();
    assert_eq!(error.code(), Some("UNKNOWN"), "{error}");
    // By now it has stepped down, and there is nobody to take this one.
    let deadline = Instant::now() + PATIENCE;
    while cluster.status(leader).await["role"] == "leader" {
        assert!(Instant::now() < deadline, "still leading");
        sleep(Duration::from_millis(10)).await;
    }
    for line in ["SET k never", "GET k"] {
        let error = run(&mut con, line).await.unwrap_err();
        let text = (error.code(), error.detail());
        assert_eq!(text, (Some("TRYAGAIN"), Some("no leader")), "{line}");
    }
    // The refused write must not appear later.
    for id in 1..=3 {
        if id != leader {
            cluster.restart_node(id).await;
        }
    }
    cluster.leader().await;
    let value = run(&mut con, "GET k").await.unwrap();
    assert!(
        value == bulk("before") || value == bulk("maybe"),
        "{value:?}"
    );
    cluster.stop().await;
}

#[tokio::test]
async fn redirect_mode_names_the_leader() {
    let options = Options {
        redirect: true,
        ..Options::default()
    };
    let cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(cluster.other_than(leader)).await;
    for line in ["SET k v", "GET k"] {
        let error = run(&mut con, line).await.unwrap_err();
        assert_eq!(error.code(), Some("MOVED"), "{error}");
        let addr = cluster.nodes[&leader].addr.to_string();
        assert_eq!(error.redirect_node(), Some((addr.as_str(), 0)));
    }
    cluster.stop().await;
}

/// With redirects on, a value can only come from the follower itself.
#[tokio::test]
async fn followers_serve_fresh_reads_themselves() {
    let options = Options {
        redirect: true,
        follower_reads: true,
        ..Options::default()
    };
    let mut cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    let follower = cluster.other_than(leader);
    let mut at_leader = cluster.connect(leader).await;
    let mut at_follower = cluster.connect(follower).await;
    for i in 0..200 {
        run(&mut at_leader, &format!("SET k {i}")).await.unwrap();
        let value = run(&mut at_follower, "GET k").await;
        assert_eq!(value, Ok(bulk(&i.to_string())));
    }
    let error = run(&mut at_follower, "SET k v").await.unwrap_err();
    assert_eq!(error.code(), Some("MOVED"));

    // Without a leader it must not answer from what it has.
    for id in 1..=3 {
        if id != follower {
            cluster.stop_node(id).await;
        }
    }
    let error = run(&mut at_follower, "GET k").await.unwrap_err();
    assert_eq!(error.code(), Some("TRYAGAIN"));
    cluster.stop().await;
}

#[tokio::test]
async fn the_largest_accepted_write_is_replicated() {
    replicate_the_largest_write(None).await;
}

/// The tag must fit in the frame too.
#[tokio::test]
async fn the_largest_accepted_write_is_replicated_with_a_secret() {
    replicate_the_largest_write(secret()).await;
}

fn secret() -> Option<PeerSecret> {
    Some(PeerSecret::new(b"for tests only, 32 bytes or more").unwrap())
}

async fn replicate_the_largest_write(peer_secret: Option<PeerSecret>) {
    // Unoptimized builds need a while to encode this much.
    let options = Options {
        election_ticks: 300,
        request_timeout: PATIENCE,
        peer_secret,
        ..Options::default()
    };
    let cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    // Through a follower, so it must also fit in a forwarded request.
    let mut con = cluster.connect(cluster.other_than(leader)).await;
    // The limits are 8 MiB per value and 12 MiB per request.
    let (big, rest) = (vec![b'x'; 8 << 20], vec![b'y'; (4 << 20) - 6]);
    let mut write = cmd("MSET");
    write.arg("a").arg(&big).arg("b").arg(&rest);
    // A slow machine can lose the leader while it encodes this. TRYAGAIN
    // promises that nothing happened, so a client may simply repeat it.
    let give_up = Instant::now() + PATIENCE;
    loop {
        match write.query_async::<()>(&mut con).await {
            Ok(()) => break,
            Err(error) if error.code() == Some("TRYAGAIN") && Instant::now() < give_up => {}
            Err(error) => panic!("{error}"),
        }
    }
    wait_until_equal(&cluster).await;
    // The reply needs more than one frame's worth of room.
    let mut pipeline = pipe();
    for key in ["a", "b", "a"] {
        pipeline.cmd("GET").arg(key);
    }
    let values: Vec<Vec<u8>> = pipeline.query_async(&mut con).await.unwrap();
    assert!(values == [big.clone(), rest, big]);
    cluster.stop().await;
}

#[tokio::test]
async fn expired_keys_are_removed_on_every_node() {
    let cluster = TestCluster::start(Options::default()).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(leader).await;
    let mut pipeline = pipe();
    for i in 0..600 {
        pipeline
            .cmd("SET")
            .arg(i)
            .arg("v")
            .arg("PX")
            .arg(20)
            .ignore();
    }
    let () = pipeline.query_async(&mut con).await.unwrap();
    let deadline = Instant::now() + PATIENCE;
    for id in 1..=3 {
        loop {
            let mut con = connect(cluster.nodes[&id].addr, "").await;
            let info: String = cmd("INFO")
                .arg("keyspace")
                .query_async(&mut con)
                .await
                .unwrap();
            if info == "# Keyspace\r\n" {
                break;
            }
            assert!(Instant::now() < deadline, "node {id}: {info}");
            sleep(Duration::from_millis(10)).await;
        }
    }
    cluster.stop().await;
}

/// The PLAN M7 acceptance test: the log does not grow with the writes.
#[tokio::test]
async fn the_log_stays_bounded_under_sustained_writes() {
    const INTERVAL: u64 = 256 * 1024;
    // A sync blocks the driver, and a slow CI disk can hold it for longer than
    // the short default here. This test is about the log, not about elections.
    let options = Options {
        snapshot_bytes: INTERVAL,
        election_ticks: 300,
        ..Options::default()
    };
    let cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(leader).await;
    let value = "x".repeat(1000);
    let (mut written, mut largest) = (0, 0);
    // Many times what the log may hold.
    while written < 32 * INTERVAL {
        let mut pipeline = pipe();
        for i in 0..100 {
            pipeline.cmd("SET").arg(i).arg(&value).ignore();
            written += 1000;
        }
        let () = pipeline.query_async(&mut con).await.unwrap();
        for &id in cluster.nodes.keys() {
            let info: String = cmd("INFO")
                .arg("raft")
                .query_async(&mut cluster.connect(id).await)
                .await
                .unwrap();
            let bytes = info.lines().find_map(|l| l.strip_prefix("wal_bytes:"));
            largest = largest.max(bytes.unwrap().parse::<u64>().unwrap());
        }
    }
    println!("wrote {written} bytes, the log had at most {largest}");
    // One interval, what deleting whole segments leaves over, and what is
    // written while a snapshot is being taken.
    assert!(largest < 4 * INTERVAL, "{largest}");
    cluster.stop().await;
}

#[tokio::test]
async fn a_node_that_fell_behind_catches_up_from_a_snapshot() {
    let options = Options {
        // So that reconnecting and snapshots are tested with one, too.
        peer_secret: secret(),
        snapshot_bytes: 64 * 1024,
        ..Options::default()
    };
    let mut cluster = TestCluster::start(options).await;
    let leader = cluster.leader().await;
    let lagging = cluster.other_than(leader);
    let mut con = cluster.connect(leader).await;
    run(&mut con, "SET first 1").await.unwrap();
    cluster.stop_node(lagging).await;
    let behind = cluster.status(leader).await["last_index"]
        .parse::<u64>()
        .unwrap();
    let value = "x".repeat(1000);
    for _ in 0..10 {
        let mut pipeline = pipe();
        for i in 0..50 {
            pipeline
                .cmd("SET")
                .arg(format!("k{i}"))
                .arg(&value)
                .ignore();
            pipeline.cmd("INCR").arg("n").ignore();
        }
        let () = pipeline.query_async(&mut con).await.unwrap();
    }
    let snapshot = |status: &std::collections::BTreeMap<String, String>| {
        status["snapshot_index"].parse::<u64>().unwrap()
    };
    // Snapshots are taken in the background.
    let give_up = Instant::now() + PATIENCE;
    while snapshot(&cluster.status(leader).await) <= behind {
        assert!(Instant::now() < give_up, "no snapshot");
        sleep(Duration::from_millis(10)).await;
    }

    cluster.restart_node(lagging).await;
    wait_until_equal(&cluster).await;
    assert!(snapshot(&cluster.status(lagging).await) > behind);

    // Its own state is complete: it can lead after the others restart, and
    // every node recovers from snapshot plus log.
    for id in 1..=3 {
        cluster.stop_node(id).await;
    }
    for id in 1..=3 {
        cluster.restart_node(id).await;
    }
    cluster.leader().await;
    let mut con = cluster.connect(lagging).await;
    assert_eq!(run(&mut con, "GET n").await, Ok(bulk("500")));
    assert_eq!(run(&mut con, "GET k49").await, Ok(bulk(&value)));
    assert_eq!(run(&mut con, "GET first").await, Ok(bulk("1")));
    cluster.stop().await;
}
