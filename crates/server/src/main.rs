//! `ferrokv-server`: starts one ferrokv node and serves Redis clients until
//! Ctrl+C.

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use ferrokv_server::backend::{Backend, MemoryBackend};
use ferrokv_server::cluster::{ClusterConfig, RaftBackend};
use ferrokv_server::config::Config;
use ferrokv_server::server::Server;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::parse();
    for addr in [Some(config.listen), config.peer_listen]
        .into_iter()
        .flatten()
    {
        if !addr.ip().is_loopback() {
            tracing::warn!(
                %addr,
                "listening beyond localhost: ferrokv has no authentication or encryption"
            );
        }
    }
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("cannot listen for clients on {}", config.listen))?;
    if config.in_memory {
        tracing::warn!("--in-memory: no Raft and no WAL, all data is lost on exit");
        return serve(listener, config, Arc::new(MemoryBackend::new())).await;
    }
    let cluster = ClusterConfig::from_config(&config).await?;
    let backend = RaftBackend::start(cluster).await?;
    serve(listener, config, Arc::new(backend)).await
}

async fn serve<B: Backend>(
    listener: TcpListener,
    config: Config,
    backend: Arc<B>,
) -> anyhow::Result<()> {
    Server::from_listener(listener, config, backend)?
        .run_until(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!(%error, "cannot wait for Ctrl+C; shutting down");
            }
        })
        .await
        .context("the node failed")
}
