//! `ferrokv-loadgen`: drives a ferrokv cluster (or a real Redis, for
//! comparison) with a configurable GET/SET mix and reports throughput and
//! latency percentiles.
//!
//! Status: M0 scaffold. Only the command-line interface exists; the load loop
//! lands in M10 (see `docs/PLAN.md`).

use std::net::SocketAddr;

use anyhow::bail;
use clap::Parser;

/// Command-line options.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "ferrokv-loadgen",
    version,
    about = "Load generator for ferrokv"
)]
struct Args {
    /// Server addresses. With several, each connection picks one round-robin.
    #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:7379")]
    addrs: Vec<SocketAddr>,

    /// Number of concurrent client connections.
    #[arg(long, default_value_t = 32)]
    connections: usize,

    /// Requests each connection keeps in flight (pipelining depth).
    #[arg(long, default_value_t = 1)]
    pipeline: usize,

    /// Fraction of requests that are GETs; the rest are SETs.
    #[arg(long, default_value_t = 0.5)]
    read_ratio: f64,

    /// Number of distinct keys.
    #[arg(long, default_value_t = 10_000)]
    keys: u64,

    /// Value size in bytes for SETs.
    #[arg(long, default_value_t = 64)]
    value_size: usize,

    /// Warm-up seconds (not measured), then measured seconds.
    #[arg(long, default_value_t = 5)]
    warmup_secs: u64,

    /// Measured duration in seconds.
    #[arg(long, default_value_t = 30)]
    duration_secs: u64,
}

impl Args {
    fn validate(&self) -> anyhow::Result<()> {
        if !(0.0..=1.0).contains(&self.read_ratio) {
            bail!("--read-ratio must be between 0 and 1");
        }
        if self.connections == 0 || self.pipeline == 0 || self.keys == 0 {
            bail!("--connections, --pipeline and --keys must be at least 1");
        }
        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    args.validate()?;
    bail!("ferrokv-loadgen is an M0 scaffold; the load loop lands in milestone M10")
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_definition_is_valid() {
        Args::command().debug_assert();
    }

    #[test]
    fn parses_a_three_node_run() {
        let args = Args::try_parse_from([
            "ferrokv-loadgen",
            "--addrs",
            "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003",
            "--read-ratio",
            "0.9",
            "--pipeline",
            "16",
        ])
        .unwrap();
        assert_eq!(args.addrs.len(), 3);
        assert_eq!(args.pipeline, 16);
        args.validate().unwrap();
    }

    #[test]
    fn rejects_impossible_mixes() {
        let args = Args::try_parse_from(["ferrokv-loadgen", "--read-ratio", "1.5"]).unwrap();
        assert!(args.validate().is_err());
        let args = Args::try_parse_from(["ferrokv-loadgen", "--connections", "0"]).unwrap();
        assert!(args.validate().is_err());
    }
}
