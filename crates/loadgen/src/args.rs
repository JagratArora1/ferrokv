//! Command-line options and the validated run configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::ensure;
use clap::Parser;
use ferrokv_server::resp::Limits;

/// Command-line options.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "ferrokv-loadgen",
    version,
    about = "Load generator for ferrokv and Redis: throughput and latency percentiles"
)]
pub(crate) struct Args {
    /// Server addresses. With several, connections are spread round-robin, and
    /// a connection that fails moves on to the next address.
    #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:7379")]
    pub(crate) addrs: Vec<SocketAddr>,

    /// Number of concurrent client connections.
    #[arg(long, default_value_t = 32)]
    pub(crate) connections: usize,

    /// Most requests each connection keeps in flight (pipelining depth).
    #[arg(long, default_value_t = 1)]
    pub(crate) pipeline: usize,

    /// Fraction of requests that are GETs; the rest are SETs.
    #[arg(long, default_value_t = 0.5)]
    pub(crate) read_ratio: f64,

    /// Number of distinct keys, chosen uniformly.
    #[arg(long, default_value_t = 10_000)]
    pub(crate) keys: u64,

    /// Value size in bytes for SETs.
    #[arg(long, default_value_t = 64)]
    pub(crate) value_size: usize,

    /// Warm-up in seconds, before the measured window. Not measured.
    #[arg(long, default_value_t = 5)]
    pub(crate) warmup_secs: u64,

    /// Measured duration in seconds.
    #[arg(long, default_value_t = 30)]
    pub(crate) duration_secs: u64,

    /// Open-loop mode: start this many requests per second in total, on a
    /// fixed schedule, and measure latency from each scheduled time. Without
    /// it the load is closed-loop: each reply triggers the next request.
    #[arg(long)]
    pub(crate) rate: Option<f64>,

    /// Seed for the choice of keys, operations and values.
    #[arg(long, default_value_t = 1)]
    pub(crate) seed: u64,

    /// Give up on a request (and its connection) after this many milliseconds
    /// without a reply.
    #[arg(long, default_value_t = 5_000)]
    pub(crate) timeout_ms: u64,

    /// SET every key once before the warm-up, so that GETs find a value.
    #[arg(long)]
    pub(crate) prefill: bool,

    /// Also write the full result to this file as JSON.
    #[arg(long, value_name = "FILE")]
    pub(crate) json: Option<PathBuf>,

    /// Print Markdown instead of the plain table.
    #[arg(long)]
    pub(crate) markdown: bool,

    /// Commit of the server under test, copied into the output.
    #[arg(long, value_name = "HASH")]
    pub(crate) git_commit: Option<String>,
}

/// What to run, checked.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    pub(crate) addrs: Vec<SocketAddr>,
    pub(crate) connections: usize,
    pub(crate) pipeline: usize,
    pub(crate) read_ratio: f64,
    pub(crate) keys: u64,
    pub(crate) value_size: usize,
    pub(crate) warmup: Duration,
    pub(crate) duration: Duration,
    /// Requests per second over all connections; `None` is closed-loop.
    pub(crate) rate: Option<f64>,
    pub(crate) seed: u64,
    pub(crate) timeout: Duration,
    pub(crate) prefill: bool,
}

impl Args {
    /// Checks the options and converts them.
    pub(crate) fn config(&self) -> anyhow::Result<Config> {
        ensure!(!self.addrs.is_empty(), "--addrs must name a server");
        ensure!(
            (0.0..=1.0).contains(&self.read_ratio),
            "--read-ratio must be between 0 and 1"
        );
        ensure!(
            self.connections > 0 && self.pipeline > 0 && self.keys > 0,
            "--connections, --pipeline and --keys must be at least 1"
        );
        ensure!(
            self.duration_secs > 0 && self.timeout_ms > 0,
            "--duration-secs and --timeout-ms must be at least 1"
        );
        let max_value = Limits::default().max_bulk_len;
        ensure!(
            self.value_size <= max_value,
            "--value-size must be at most {max_value}"
        );
        if let Some(rate) = self.rate {
            ensure!(
                (0.001..=1e8).contains(&rate),
                "--rate must be between 0.001 and 100000000"
            );
        }
        Ok(Config {
            addrs: self.addrs.clone(),
            connections: self.connections,
            pipeline: self.pipeline,
            read_ratio: self.read_ratio,
            keys: self.keys,
            value_size: self.value_size,
            warmup: Duration::from_secs(self.warmup_secs),
            duration: Duration::from_secs(self.duration_secs),
            rate: self.rate,
            seed: self.seed,
            timeout: Duration::from_millis(self.timeout_ms),
            prefill: self.prefill,
        })
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn config(args: &[&str]) -> anyhow::Result<Config> {
        Args::try_parse_from([&["ferrokv-loadgen"], args].concat())?.config()
    }

    #[test]
    fn cli_definition_is_valid() {
        Args::command().debug_assert();
    }

    #[test]
    fn parses_a_three_node_run() {
        let config = config(&[
            "--addrs",
            "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003",
            "--read-ratio",
            "0.9",
            "--pipeline",
            "16",
            "--rate",
            "5000",
        ])
        .unwrap();
        assert_eq!(config.addrs.len(), 3);
        assert_eq!(config.pipeline, 16);
        assert_eq!(config.rate, Some(5000.0));
    }

    #[test]
    fn rejects_impossible_options() {
        for args in [
            ["--read-ratio", "1.5"],
            ["--read-ratio", "NaN"],
            ["--connections", "0"],
            ["--pipeline", "0"],
            ["--keys", "0"],
            ["--duration-secs", "0"],
            ["--rate", "0"],
            ["--rate", "inf"],
            ["--value-size", "99999999999"],
        ] {
            assert!(config(&args).is_err(), "{args:?}");
        }
    }
}
