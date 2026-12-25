//! `ferrokv-loadgen`: drives a ferrokv cluster (or a real Redis, for
//! comparison) with a configurable GET/SET mix and reports throughput and
//! latency percentiles.
//!
//! Two modes, and the output always says which one ran:
//!
//! - **Closed loop** (default): every connection keeps `--pipeline` requests in
//!   flight and starts the next one when a reply arrives. Good for peak
//!   throughput. When the server stalls, the load stalls with it, so few
//!   requests see the stall and latencies come out too low ("coordinated
//!   omission").
//! - **Open loop** (`--rate`): requests are due on a fixed schedule and latency
//!   counts from the scheduled time, so a stall is charged to every request
//!   that was due during it. Use this for latency claims.

use anyhow::{Context, ensure};
use clap::Parser;

mod args;
mod connection;
mod report;
mod run;
mod schedule;
mod stats;
#[cfg(test)]
mod testing;
mod workload;

use args::Args;
use report::Report;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = args.config()?;
    let stats = run::run(&config).await?;
    let report = Report::new(&config, args.git_commit, &stats)?;
    let text = if args.markdown {
        report.markdown()
    } else {
        report.table()
    };
    print!("{text}");
    if let Some(path) = &args.json {
        let mut json = serde_json::to_string_pretty(&report)?;
        json.push('\n');
        std::fs::write(path, json).with_context(|| format!("writing {}", path.display()))?;
    }
    ensure!(report.successes() > 0, "no request succeeded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::run::run;
    use crate::testing::{Behaviour, TestServer, config};

    #[tokio::test(flavor = "multi_thread")]
    async fn closed_loop_counts_exactly_what_the_server_did() {
        let server = TestServer::start(Behaviour::Normal).await;
        let mut config = config(vec![server.addr]);
        config.warmup = Duration::ZERO;
        let stats = run(&config).await.unwrap();
        assert_eq!(stats.successes(), server.requests());
        assert_eq!(stats.errors.failed_requests() + stats.warmup_errors, 0);
        assert!(!stats.get.is_empty() && !stats.set.is_empty());
        assert!(stats.misses > 0, "the store starts empty");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn warm_up_is_not_measured() {
        let server = TestServer::start(Behaviour::Normal).await;
        let stats = run(&config(vec![server.addr])).await.unwrap();
        assert!(stats.successes() > 0);
        assert!(stats.successes() < server.requests());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn prefill_writes_every_key() {
        let server = TestServer::start(Behaviour::Normal).await;
        let mut config = config(vec![server.addr]);
        config.prefill = true;
        config.keys = 300;
        config.read_ratio = 1.0;
        let stats = run(&config).await.unwrap();
        assert_eq!(server.stored_keys(), 300);
        assert_eq!((stats.misses, stats.set.len()), (0, 0));
        assert!(!stats.get.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn large_values_and_deep_pipelines_do_not_deadlock() {
        let server = TestServer::start(Behaviour::Normal).await;
        let mut config = config(vec![server.addr]);
        config.pipeline = 64;
        config.value_size = 256 * 1024;
        config.keys = 4;
        // No warm-up: one slow pipeline could span the whole short window.
        config.warmup = Duration::ZERO;
        let stats = run(&config).await.unwrap();
        assert!(stats.successes() > 0, "{stats:?}");
        assert_eq!(stats.errors.failed_requests(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn error_replies_are_not_successes() {
        let server = TestServer::start(Behaviour::ErrorEvery(3)).await;
        let mut config = config(vec![server.addr]);
        config.warmup = Duration::ZERO;
        let stats = run(&config).await.unwrap();
        assert_eq!(stats.errors.server["TRYAGAIN"], server.requests() / 3);
        assert_eq!(
            stats.successes() + stats.errors.failed_requests(),
            server.requests()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn wrong_replies_and_garbage_are_failures() {
        let server = TestServer::start(Behaviour::WrongType).await;
        let stats = run(&config(vec![server.addr])).await.unwrap();
        assert_eq!(stats.successes(), 0);
        assert!(stats.errors.unexpected_reply > 0);

        let server = TestServer::start(Behaviour::Garbage).await;
        let stats = run(&config(vec![server.addr])).await.unwrap();
        assert_eq!(stats.successes(), 0);
        assert!(stats.errors.protocol > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reconnects_after_losing_connections() {
        let server = TestServer::start(Behaviour::HangUpEvery(50)).await;
        let stats = run(&config(vec![server.addr])).await.unwrap();
        assert!(stats.errors.connection_lost > 0);
        // More than the first connections could have done.
        assert!(stats.successes() > 200, "{}", stats.successes());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_node_does_not_stop_the_run() {
        let server = TestServer::start(Behaviour::Normal).await;
        let dead = unused_addr();
        let mut config = config(vec![dead, server.addr]);
        config.connections = 2;
        let stats = run(&config).await.unwrap();
        assert!(stats.successes() > 0);
        assert!(stats.warmup_errors > 0);

        config.addrs = vec![dead];
        let error = run(&config).await.unwrap_err().to_string();
        assert!(error.contains("could not connect"), "{error}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_silent_server_causes_timeouts() {
        let server = TestServer::start(Behaviour::Silent).await;
        let mut config = config(vec![server.addr]);
        config.warmup = Duration::ZERO;
        config.timeout = Duration::from_millis(100);
        let stats = run(&config).await.unwrap();
        assert_eq!(stats.successes(), 0);
        assert!(stats.errors.timeout >= 16);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn open_loop_follows_the_schedule() {
        let server = TestServer::start(Behaviour::Normal).await;
        let mut config = config(vec![server.addr]);
        config.rate = Some(1000.0);
        config.warmup = Duration::from_millis(100);
        config.duration = Duration::from_millis(500);
        let stats = run(&config).await.unwrap();
        // Every request due in the window is accounted for, sent or not.
        let due = stats.successes() + stats.never_sent;
        assert!((499..=501).contains(&due), "{due}");
        assert_eq!(stats.send_delay.len(), stats.successes());
    }

    /// The reason for `--rate`: the same 300 ms stall, seen by both modes.
    #[tokio::test(flavor = "multi_thread")]
    async fn open_loop_charges_a_stall_to_every_request_due_during_it() {
        let stall = Duration::from_millis(300);
        let slow_requests = async |rate| {
            let server = TestServer::start(Behaviour::StallOnce(100, stall)).await;
            let mut config = config(vec![server.addr]);
            config.connections = 1;
            config.pipeline = 1;
            config.warmup = Duration::ZERO;
            config.duration = Duration::from_millis(1200);
            config.rate = rate;
            let mut stats = run(&config).await.unwrap();
            stats.get.add(&stats.set).unwrap();
            stats.get.count_between(100_000_000, u64::MAX)
        };
        // Usually exactly one; a busy test machine may add a few.
        let closed = slow_requests(None).await;
        assert!((1..20).contains(&closed), "{closed}");
        // At 500/s, those due in the stall's first 200 ms wait 100 ms or more.
        let open = slow_requests(Some(500.0)).await;
        assert!(open >= 90, "{open}");
    }

    fn unused_addr() -> std::net::SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }
}
