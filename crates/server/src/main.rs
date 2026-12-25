//! `ferrokv-server`: starts one ferrokv node and serves Redis clients until
//! Ctrl+C.

use anyhow::Context;
use clap::Parser;
use ferrokv_server::config::Config;
use ferrokv_server::server::Server;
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
            listen = %config.listen,
            "listening beyond localhost: ferrokv has no authentication or encryption"
        );
    }
    let listen = config.listen;
    let server = Server::bind(config)
        .await
        .with_context(|| format!("cannot listen on {listen}"))?;
    server
        .run_until(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!(%error, "cannot wait for Ctrl+C; shutting down");
            }
        })
        .await;
    Ok(())
}
