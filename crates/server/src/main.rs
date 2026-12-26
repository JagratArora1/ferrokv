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
    if !config.listen.ip().is_loopback() {
        tracing::warn!(
            addr = %config.listen,
            "serving clients beyond localhost: they are not authenticated, and nothing is encrypted"
        );
    }
    if let Some(addr) = config.peer_listen.filter(|addr| !addr.ip().is_loopback()) {
        if config.peer_secret_file.is_some() {
            tracing::warn!(%addr, "peer traffic beyond localhost is not encrypted");
        } else {
            tracing::warn!(
                %addr,
                "accepting peers beyond localhost without authentication; use --peer-secret-file"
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
