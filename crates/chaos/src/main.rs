//! `ferrokv-chaos`: runs a local cluster, breaks it, and checks that clients
//! never saw a non-linearizable result.
//!
//! Exit status: 0 pass, 1 fail, 2 undecided, 3 the harness itself failed.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, ensure};
use clap::Parser;
use ferrokv_chaos::process::Launcher;
use ferrokv_chaos::report::Overall;
use ferrokv_chaos::runner::{RunConfig, run};
use ferrokv_chaos::server_bin;
use ferrokv_chaos::workload::WorkloadConfig;
use tracing_subscriber::EnvFilter;

/// Break a local ferrokv cluster and check it for linearizability.
#[derive(Debug, Parser)]
#[command(name = "ferrokv-chaos", version)]
struct Args {
    /// Number of nodes.
    #[arg(long, default_value_t = 5)]
    nodes: usize,
    /// Length of the fault phase in seconds.
    #[arg(long, default_value_t = 60)]
    duration: u64,
    /// Seed of the fault schedule and workload; from the clock if absent.
    #[arg(long)]
    seed: Option<u64>,
    /// Concurrent clients.
    #[arg(long, default_value_t = 10)]
    clients: usize,
    /// String keys in use at a time.
    #[arg(long, default_value_t = 5)]
    registers: usize,
    /// Counter keys in use at a time.
    #[arg(long, default_value_t = 3)]
    counters: usize,
    /// Milliseconds after which a request's outcome counts as unknown.
    #[arg(long, default_value_t = 1000)]
    timeout_ms: u64,
    /// Milliseconds each client pauses between operations.
    #[arg(long, default_value_t = 20)]
    think_ms: u64,
    /// The node binary; by default `ferrokv-server` next to this program.
    #[arg(long)]
    server_bin: Option<PathBuf>,
    /// Log filter for the nodes (their RUST_LOG).
    #[arg(long, default_value = "info")]
    node_log: String,
    /// New log bytes after which a node takes a snapshot. Far below the
    /// server's default, so that snapshots and log compaction happen under
    /// faults too: the workload writes only a few hundred kilobytes a minute.
    #[arg(long, default_value_t = 50_000)]
    snapshot_bytes: u64,
    /// Let followers serve reads (the nodes' `--follower-reads`).
    #[arg(long)]
    follower_reads: bool,
    /// Run the nodes with this peer secret (their `--peer-secret-file`).
    #[arg(long)]
    peer_secret_file: Option<PathBuf>,
    /// Directory that receives one subdirectory per run.
    #[arg(long, default_value = "chaos-runs")]
    out: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    match execute(Args::parse()).await {
        Ok(Overall::Pass) => ExitCode::SUCCESS,
        Ok(Overall::Fail) => ExitCode::from(1),
        Ok(Overall::Undecided) => ExitCode::from(2),
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::from(3)
        }
    }
}

/// A different seed each time. It is in the report, so any run can be repeated.
fn clock_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |age| age.as_secs())
}

async fn execute(args: Args) -> anyhow::Result<Overall> {
    ensure!(args.clients > 0, "--clients must be at least 1");
    ensure!(
        args.registers + args.counters > 0,
        "--registers and --counters cannot both be 0"
    );
    let mut launcher = Launcher::new(server_bin::find(args.server_bin)?);
    launcher.env.push(("RUST_LOG".to_owned(), args.node_log));
    launcher.env.push((
        "FERROKV_SNAPSHOT_BYTES".to_owned(),
        args.snapshot_bytes.to_string(),
    ));
    if args.follower_reads {
        launcher
            .env
            .push(("FERROKV_FOLLOWER_READS".to_owned(), "true".to_owned()));
    }
    if let Some(path) = args.peer_secret_file {
        launcher.env.push((
            "FERROKV_PEER_SECRET_FILE".to_owned(),
            path.display().to_string(),
        ));
    }
    let config = RunConfig {
        nodes: args.nodes,
        launcher,
        out: args.out,
        seed: args.seed.unwrap_or_else(clock_seed),
        duration: Duration::from_secs(args.duration),
        workload: WorkloadConfig {
            workers: args.clients,
            registers: args.registers,
            counters: args.counters,
            timeout: Duration::from_millis(args.timeout_ms),
            think: Duration::from_millis(args.think_ms),
        },
    };
    let finished = tokio::select! {
        finished = run(&config) => finished.context("chaos run failed")?,
        // Dropping the run kills its nodes.
        _ = tokio::signal::ctrl_c() => anyhow::bail!("interrupted"),
    };
    println!("{}", finished.report.to_markdown());
    println!("Files: {}", finished.dir.display());
    Ok(finished.report.overall())
}
