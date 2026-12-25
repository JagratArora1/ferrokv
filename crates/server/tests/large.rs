//! Keys and values so large that they strain the links between nodes.

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::{Options, PATIENCE, TestCluster, run};
use redis::aio::MultiplexedConnection;
use redis::cmd;
use tokio::time::{Instant, sleep};

const LARGE: usize = 6 << 20;

/// Unoptimized builds need a while to encode this much.
fn patient() -> Options {
    Options {
        election_ticks: 300,
        request_timeout: PATIENCE,
        ..Options::default()
    }
}

/// Repeats a write while there is no leader: a slow machine can lose it over
/// this much data.
async fn write(con: &mut MultiplexedConnection, command: &redis::Cmd) {
    let give_up = Instant::now() + PATIENCE;
    while let Err(error) = command.query_async::<()>(con).await {
        let again = error.code() == Some("TRYAGAIN") && Instant::now() < give_up;
        assert!(again, "{error}");
    }
}

/// Removing all of them with one log entry would make an entry that fits in
/// no peer frame, and nothing could be committed after it.
#[tokio::test]
#[cfg_attr(debug_assertions, ignore = "slow without optimization")]
async fn large_keys_that_expire_together_do_not_block_the_log() {
    let cluster = TestCluster::start(patient()).await;
    let leader = cluster.leader().await;
    let mut con = cluster.connect(leader).await;
    // On a slow machine the first may be gone before the last is written. The
    // test then proves less, but does not fail.
    let deadline = Instant::now() + Duration::from_secs(4);
    for i in 0..3u8 {
        let left = deadline.saturating_duration_since(Instant::now());
        let mut set = cmd("SET");
        set.arg(vec![i; LARGE]).arg("v").arg("PX");
        set.arg(left.as_millis().max(1).to_string());
        write(&mut con, &set).await;
    }
    let give_up = Instant::now() + PATIENCE;
    loop {
        let info: String = cmd("INFO").query_async(&mut con).await.unwrap();
        if !info.contains("db0:") {
            break;
        }
        assert!(Instant::now() < give_up, "expired keys are still there");
        sleep(Duration::from_millis(50)).await;
    }
    run(&mut con, "SET after expiry").await.unwrap();
    cluster.stop().await;
}
