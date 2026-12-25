//! The result of a run, as JSON, a plain table or Markdown.

use std::fmt::Write as _;

use hdrhistogram::Histogram;
use serde::Serialize;

use crate::args::Config;
use crate::stats::{Errors, Stats};

/// Everything needed to read or repeat a result.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Report {
    mode: Mode,
    /// What a latency is measured from in this mode.
    latency_measured_from: &'static str,
    parameters: Parameters,
    environment: Environment,
    /// Successful requests only.
    successes: u64,
    gets: u64,
    get_misses: u64,
    sets: u64,
    /// The measured window, extended to the last reply if that came later.
    elapsed_secs: f64,
    /// `successes / elapsed_secs`.
    throughput_per_sec: f64,
    failed_requests: u64,
    errors: Errors,
    warmup_errors: u64,
    /// Successful requests only, in microseconds.
    latency_us: Latencies,
    open_loop: Option<OpenLoop>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Mode {
    ClosedLoop,
    OpenLoop,
}

#[derive(Debug, Clone, Serialize)]
struct Parameters {
    addrs: Vec<String>,
    connections: usize,
    pipeline: usize,
    read_ratio: f64,
    keys: u64,
    value_size: usize,
    warmup_secs: f64,
    duration_secs: f64,
    rate: Option<f64>,
    seed: u64,
    timeout_ms: u128,
    prefill: bool,
}

#[derive(Debug, Clone, Serialize)]
struct Environment {
    loadgen_version: &'static str,
    /// Whether the load generator itself was built with optimizations.
    loadgen_optimized: bool,
    git_commit: Option<String>,
    os: &'static str,
    arch: &'static str,
}

#[derive(Debug, Clone, Serialize)]
struct Latencies {
    all: Summary,
    get: Summary,
    set: Summary,
}

/// Percentiles in microseconds; `None` without samples.
#[derive(Debug, Clone, Serialize)]
struct Summary {
    count: u64,
    #[serde(flatten)]
    values: Option<Percentiles>,
}

#[derive(Debug, Clone, Serialize)]
struct Percentiles {
    min: f64,
    mean: f64,
    p50: f64,
    p90: f64,
    p99: f64,
    p999: f64,
    max: f64,
}

#[derive(Debug, Clone, Serialize)]
struct OpenLoop {
    target_rate_per_sec: f64,
    /// Requests due in the window that were never sent, because every slot in
    /// the pipeline was taken or the connection was down. They have no latency,
    /// so if there are any, the percentiles are too low.
    never_sent: u64,
    /// How long after its scheduled time a request was sent, in microseconds.
    /// Part of its latency.
    send_delay_us: Summary,
}

impl Summary {
    fn new(histogram: &Histogram<u64>) -> Self {
        // Nanoseconds fit an f64 exactly for the first 100 days.
        #[allow(clippy::cast_precision_loss)]
        let us = |nanos: u64| nanos as f64 / 1000.0;
        let at = |quantile| us(histogram.value_at_quantile(quantile));
        Self {
            count: histogram.len(),
            values: (!histogram.is_empty()).then(|| Percentiles {
                min: us(histogram.min()),
                mean: histogram.mean() / 1000.0,
                p50: at(0.5),
                p90: at(0.9),
                p99: at(0.99),
                p999: at(0.999),
                max: us(histogram.max()),
            }),
        }
    }

    /// Cells in the order of [`COLUMNS`].
    fn cells(&self, name: &str) -> Vec<String> {
        let mut cells = vec![name.to_owned(), self.count.to_string()];
        match &self.values {
            Some(v) => cells.extend(
                [v.min, v.mean, v.p50, v.p90, v.p99, v.p999, v.max].map(|v| format!("{v:.1}")),
            ),
            None => cells.extend((0..7).map(|_| "-".to_owned())),
        }
        cells
    }
}

const COLUMNS: [&str; 9] = [
    "latency (µs)",
    "count",
    "min",
    "mean",
    "p50",
    "p90",
    "p99",
    "p99.9",
    "max",
];

impl Report {
    pub(crate) fn new(
        config: &Config,
        git_commit: Option<String>,
        stats: &Stats,
    ) -> anyhow::Result<Self> {
        let mut all = stats.get.clone();
        all.add(&stats.set)?;
        let successes = stats.successes();
        let elapsed_secs = stats.elapsed().as_secs_f64();
        #[allow(clippy::cast_precision_loss)] // Far below 2^53 requests.
        let throughput_per_sec = successes as f64 / elapsed_secs;
        let (mode, latency_measured_from) = match config.rate {
            None => (Mode::ClosedLoop, "actual send time"),
            Some(_) => (Mode::OpenLoop, "intended (scheduled) send time"),
        };
        Ok(Self {
            mode,
            latency_measured_from,
            parameters: Parameters {
                addrs: config.addrs.iter().map(ToString::to_string).collect(),
                connections: config.connections,
                pipeline: config.pipeline,
                read_ratio: config.read_ratio,
                keys: config.keys,
                value_size: config.value_size,
                warmup_secs: config.warmup.as_secs_f64(),
                duration_secs: config.duration.as_secs_f64(),
                rate: config.rate,
                seed: config.seed,
                timeout_ms: config.timeout.as_millis(),
                prefill: config.prefill,
            },
            environment: Environment {
                loadgen_version: env!("CARGO_PKG_VERSION"),
                loadgen_optimized: !cfg!(debug_assertions),
                git_commit,
                os: std::env::consts::OS,
                arch: std::env::consts::ARCH,
            },
            successes,
            gets: stats.get.len(),
            get_misses: stats.misses,
            sets: stats.set.len(),
            elapsed_secs,
            throughput_per_sec,
            failed_requests: stats.errors.failed_requests(),
            errors: stats.errors.clone(),
            warmup_errors: stats.warmup_errors,
            latency_us: Latencies {
                all: Summary::new(&all),
                get: Summary::new(&stats.get),
                set: Summary::new(&stats.set),
            },
            open_loop: config.rate.map(|rate| OpenLoop {
                target_rate_per_sec: rate,
                never_sent: stats.never_sent,
                send_delay_us: Summary::new(&stats.send_delay),
            }),
        })
    }

    pub(crate) fn successes(&self) -> u64 {
        self.successes
    }

    /// Label and value pairs shown above the latency table.
    fn facts(&self) -> Vec<(&'static str, String)> {
        let (p, env) = (&self.parameters, &self.environment);
        let mode = match (&self.mode, &self.open_loop) {
            (Mode::OpenLoop, Some(open)) => {
                format!("open loop at {} requests/s", open.target_rate_per_sec)
            }
            _ => "closed loop".to_owned(),
        };
        let mut errors: Vec<String> = [
            ("unexpected reply", self.errors.unexpected_reply),
            ("protocol", self.errors.protocol),
            ("connection lost", self.errors.connection_lost),
            ("timeout", self.errors.timeout),
        ]
        .into_iter()
        .filter(|(_, n)| *n > 0)
        .map(|(name, n)| format!("{name} {n}"))
        .collect();
        errors.extend(
            self.errors
                .server
                .iter()
                .map(|(code, n)| format!("server {code} {n}")),
        );
        let detail = if errors.is_empty() {
            String::new()
        } else {
            format!(" ({})", errors.join(", "))
        };
        let mut facts = vec![
            ("mode", mode),
            (
                "latency measured from",
                self.latency_measured_from.to_owned(),
            ),
            ("servers", p.addrs.join(", ")),
            (
                "load",
                format!(
                    "{} connections, pipeline {}, {} GET ratio, {} keys, {} B values, seed {}{}",
                    p.connections,
                    p.pipeline,
                    p.read_ratio,
                    p.keys,
                    p.value_size,
                    p.seed,
                    if p.prefill { ", prefilled" } else { "" },
                ),
            ),
            (
                "time",
                format!(
                    "{} s warm-up, {} s measured, {} ms timeout",
                    p.warmup_secs, p.duration_secs, p.timeout_ms
                ),
            ),
            (
                "environment",
                format!(
                    "{} {}, commit {}, loadgen {}{}",
                    env.os,
                    env.arch,
                    env.git_commit.as_deref().unwrap_or("not given"),
                    env.loadgen_version,
                    if env.loadgen_optimized {
                        ""
                    } else {
                        " (DEBUG BUILD)"
                    },
                ),
            ),
            (
                "throughput",
                format!(
                    "{:.0} successful requests/s ({} in {:.3} s)",
                    self.throughput_per_sec, self.successes, self.elapsed_secs
                ),
            ),
            (
                "requests",
                format!(
                    "{} GET ({} misses), {} SET",
                    self.gets, self.get_misses, self.sets
                ),
            ),
            (
                "failed requests",
                format!("{}{detail}", self.failed_requests),
            ),
            ("failed connects", self.errors.connect_failures.to_string()),
            ("errors in warm-up", self.warmup_errors.to_string()),
        ];
        if let Some(open) = &self.open_loop {
            facts.push(("due but never sent", open.never_sent.to_string()));
        }
        facts
    }

    fn latency_rows(&self) -> Vec<Vec<String>> {
        let mut rows = vec![
            self.latency_us.all.cells("all"),
            self.latency_us.get.cells("GET"),
            self.latency_us.set.cells("SET"),
        ];
        if let Some(open) = &self.open_loop {
            rows.push(open.send_delay_us.cells("send delay"));
        }
        rows
    }

    /// What a reader must know to not misread the numbers.
    fn notes(&self) -> Vec<&'static str> {
        let mut notes = vec!["Latencies cover successful requests only."];
        match &self.open_loop {
            None => notes.push(
                "Closed loop: a slow server also slows the load down, so latencies here \
                 understate what users arriving independently would see (coordinated \
                 omission). Use --rate to measure that.",
            ),
            Some(open) => {
                notes.push(
                    "Send delay is the part of the latency spent waiting to be sent: the \
                     generator's own timer error, plus waiting for a pipeline slot.",
                );
                if open.never_sent > 0 {
                    notes.push(
                        "The server did not keep up with the target rate: some requests were \
                         never sent and have no latency, so the percentiles are too low.",
                    );
                }
            }
        }
        if !self.environment.loadgen_optimized {
            notes.push("The load generator is a debug build; do not publish these numbers.");
        }
        notes
    }

    /// A plain-text table.
    pub(crate) fn table(&self) -> String {
        let mut out = String::new();
        // Writing to a String cannot fail.
        for (label, value) in self.facts() {
            let _ = writeln!(out, "{label:<22} {value}");
        }
        out.push('\n');
        let header = COLUMNS.map(str::to_owned).to_vec();
        for row in std::iter::once(header).chain(self.latency_rows()) {
            for (column, cell) in row.iter().enumerate() {
                let _ = if column == 0 {
                    write!(out, "{cell:<12}")
                } else {
                    write!(out, " {cell:>11}")
                };
            }
            out.push('\n');
        }
        out.push('\n');
        for note in self.notes() {
            let _ = writeln!(out, "note: {note}");
        }
        out
    }

    /// The same content as Markdown.
    pub(crate) fn markdown(&self) -> String {
        let mut out = String::from("| | |\n|---|---|\n");
        for (label, value) in self.facts() {
            let _ = writeln!(out, "| {label} | {} |", value.replace('|', "\\|"));
        }
        let _ = writeln!(out, "\n| {} |", COLUMNS.join(" | "));
        let _ = writeln!(out, "|---|{}", "---:|".repeat(COLUMNS.len() - 1));
        for row in self.latency_rows() {
            let _ = writeln!(out, "| {} |", row.join(" | "));
        }
        out.push('\n');
        for note in self.notes() {
            let _ = writeln!(out, "- {note}");
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::stats::{Loss, Window};
    use crate::testing::config;
    use crate::workload::{Kind, Reply};

    fn report(rate: Option<f64>) -> Report {
        let start = Instant::now();
        let mut config = config(vec!["127.0.0.1:7379".parse().unwrap()]);
        config.rate = rate;
        config.duration = Duration::from_secs(2);
        let end = start + config.duration;
        let mut stats = Stats::new(Window { start, end }).unwrap();
        for ms in 1..=100 {
            let reply = Reply::Success { miss: false };
            stats.reply(Kind::Set, reply, start, start + Duration::from_millis(ms));
        }
        stats.reply(Kind::Set, Reply::ServerError("MOVED".into()), start, start);
        stats.lost(Loss::Timeout, start);
        stats.never_sent(start);
        Report::new(&config, Some("abc123".into()), &stats).unwrap()
    }

    #[test]
    fn json_has_the_numbers_and_the_context() {
        let json = serde_json::to_value(report(None)).unwrap();
        assert_eq!(json["mode"], "closed-loop");
        assert_eq!(json["latency_measured_from"], "actual send time");
        assert_eq!(json["successes"], 100);
        assert_eq!(json["throughput_per_sec"], 50.0);
        assert_eq!(json["failed_requests"], 2);
        assert_eq!(json["errors"]["server"]["MOVED"], 1);
        assert_eq!(json["errors"]["timeout"], 1);
        assert_eq!(json["environment"]["git_commit"], "abc123");
        assert_eq!(json["environment"]["os"], std::env::consts::OS);
        assert_eq!(json["parameters"]["seed"], 1);
        assert_eq!(json["latency_us"]["get"]["count"], 0);
        assert!(json["open_loop"].is_null());
        // Within the histogram's 0.1%.
        for (name, us) in [("min", 1e3), ("p50", 50e3), ("p99", 99e3), ("max", 100e3)] {
            let got = json["latency_us"]["set"][name].as_f64().unwrap();
            assert!((got / us - 1.0).abs() < 0.001, "{name}: {got}");
        }
    }

    #[test]
    fn text_output_states_the_mode_and_the_errors() {
        for (rate, mode, warning) in [
            (None, "closed loop", "coordinated omission"),
            (Some(50.0), "open loop at 50 requests/s", "did not keep up"),
        ] {
            let report = report(rate);
            for text in [report.table(), report.markdown()] {
                assert!(text.contains(mode), "{text}");
                assert!(text.contains(warning), "{text}");
                assert!(text.contains("2 (timeout 1, server MOVED 1)"), "{text}");
                assert!(text.contains("commit abc123"), "{text}");
            }
        }
    }
}
