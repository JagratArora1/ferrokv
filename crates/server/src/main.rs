//! `ferrokv-server`: starts one ferrokv node.
//!
//! Status: M0 scaffold. It parses its configuration, sets up logging and
//! exits. The RESP listener arrives in M1.

use clap::Parser;
use ferrokv_server::config::Config;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::parse();
    tracing::info!(
        node_id = %config.node_id(),
        listen = %config.listen,
        data_dir = %config.data_dir.display(),
        "ferrokv-server starting"
    );
    tracing::warn!("M0 scaffold: the RESP server is not implemented yet (milestone M1); exiting");
    Ok(())
}
