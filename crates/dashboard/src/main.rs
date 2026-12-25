//! `ferrokv-dashboard`: starts a local cluster behind the chaos proxies and
//! serves the live dashboard for it.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use ferrokv_chaos::cluster::{ChaosCluster, ClusterConfig};
use ferrokv_chaos::process::Launcher;
use ferrokv_chaos::server_bin;
use ferrokv_dashboard::{ClusterControl, server};
use tracing_subscriber::EnvFilter;

/// Run a local ferrokv cluster with a live dashboard.
#[derive(Debug, Parser)]
#[command(name = "ferrokv-dashboard", version)]
struct Args {
    /// Number of nodes.
    #[arg(long, default_value_t = 3)]
    nodes: usize,
    /// Address of the dashboard. Must be loopback.
    #[arg(long, default_value = "127.0.0.1:7400")]
    listen: SocketAddr,
    /// The node binary; by default `ferrokv-server` next to this program.
    #[arg(long)]
    server_bin: Option<PathBuf>,
    /// Log filter for the nodes (their RUST_LOG).
    #[arg(long, default_value = "info")]
    node_log: String,
    /// Holds the nodes' data and logs, in one subdirectory per cluster size.
    /// Kept between runs; delete it to start with an empty cluster.
    #[arg(long, default_value = "data-dashboard")]
    dir: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    let args = Args::parse();

    // Before starting any node, so that a bad address costs nothing.
    let listener = server::bind(args.listen).await.context("cannot listen")?;
    let mut launcher = Launcher::new(server_bin::find(args.server_bin)?);
    launcher.env.push(("RUST_LOG".to_owned(), args.node_log));
    let cluster = ChaosCluster::start(&ClusterConfig {
        nodes: args.nodes,
        launcher,
        dir: args.dir.join(format!("{}-nodes", args.nodes)),
    })
    .await
    .context("cannot start the cluster")?;
    for (addr, id) in cluster.client_addrs().iter().zip(1..) {
        tracing::info!(node = id, %addr, "node accepts Redis clients");
    }

    let control = Arc::new(ClusterControl::new(cluster));
    tracing::info!("dashboard at http://{}", listener.local_addr()?);
    let result = tokio::select! {
        result = server::serve(listener, Arc::clone(&control)) => result.context("dashboard failed"),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    control.shut_down();
    result
}
