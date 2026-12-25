//! The files a run leaves behind in `chaos-runs/<timestamp>/`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write as _};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::check::Verdict;
use crate::record::{Outcome, Record};
use crate::schedule::Episode;

/// Something the harness did to the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    /// Milliseconds since the workload started.
    pub at_ms: u64,
    /// What was done.
    pub what: String,
}

/// How the recorded operations ended.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Tally {
    /// Operations issued.
    pub total: u64,
    /// With a proper reply.
    pub done: u64,
    /// Certainly without effect.
    pub failed: u64,
    /// With an unknown outcome.
    pub unknown: u64,
    /// With a reply of the wrong shape.
    pub nonsense: u64,
    /// How often each error was seen.
    pub errors: BTreeMap<String, u64>,
    /// Longest time in which no operation completed.
    pub longest_stall_ms: u64,
}

impl Tally {
    /// Counts the records.
    #[must_use]
    pub fn of(records: &[Record]) -> Self {
        let mut tally = Self::default();
        let mut completions = Vec::new();
        for record in records {
            tally.total += 1;
            let error = match &record.outcome {
                Outcome::Done { .. } => {
                    tally.done += 1;
                    completions.push(record.end_ns);
                    continue;
                }
                Outcome::Failed { error } => {
                    tally.failed += 1;
                    error
                }
                Outcome::Unknown { error } => {
                    tally.unknown += 1;
                    error
                }
                Outcome::Nonsense { error } => {
                    tally.nonsense += 1;
                    error
                }
            };
            *tally.errors.entry(error.clone()).or_default() += 1;
        }
        completions.sort_unstable();
        let longest = completions.windows(2).map(|pair| pair[1] - pair[0]).max();
        tally.longest_stall_ms = longest.unwrap_or(0) / 1_000_000;
        tally
    }
}

/// Everything worth knowing about a run.
#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    /// When the run started, UTC.
    pub started_at: String,
    /// The node binary.
    pub server: String,
    /// Seed of the fault schedule and the workload.
    pub seed: u64,
    /// Number of nodes.
    pub nodes: usize,
    /// Concurrent clients.
    pub clients: usize,
    /// Planned length of the fault phase.
    pub duration_s: u64,
    /// The planned episodes.
    pub schedule: Vec<Episode>,
    /// What was actually done, and when.
    pub events: Vec<Event>,
    /// How the operations ended.
    pub operations: Tally,
    /// Failed connection attempts.
    pub connect_failures: u64,
    /// Number of keys used.
    pub keys: usize,
    /// Keys that could not be read back after the faults stopped.
    pub unread_keys: Vec<String>,
    /// Whether all nodes agreed again after the last repair.
    pub settled: bool,
    /// Nodes that exited by themselves, with their exit status.
    pub crashes: Vec<(u64, String)>,
    /// The linearizability verdict.
    pub verdict: Verdict,
}

/// Overall result of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overall {
    /// Linearizable, and the cluster stayed healthy.
    Pass,
    /// A violation, a crash, a nonsense reply, or no recovery.
    Fail,
    /// Nothing wrong was seen, but linearizability was not decided.
    Undecided,
}

impl RunReport {
    /// Combines the verdict with the health checks.
    #[must_use]
    pub fn overall(&self) -> Overall {
        let healthy = self.settled
            && self.crashes.is_empty()
            && self.unread_keys.is_empty()
            && self.operations.nonsense == 0
            // A run in which nothing worked is trivially linearizable.
            && self.operations.done > 0;
        match &self.verdict {
            _ if !healthy => Overall::Fail,
            Verdict::Violation { .. } => Overall::Fail,
            Verdict::Undecided { .. } => Overall::Undecided,
            Verdict::Linearizable => Overall::Pass,
        }
    }

    /// A readable summary in Markdown.
    #[must_use]
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        // Writing to a String cannot fail.
        let _ = self.render(&mut out);
        out
    }

    fn render(&self, out: &mut String) -> std::fmt::Result {
        let overall = match self.overall() {
            Overall::Pass => "PASS",
            Overall::Fail => "FAIL",
            Overall::Undecided => "UNDECIDED",
        };
        writeln!(out, "# Chaos run {}: {overall}\n", self.started_at)?;
        match &self.verdict {
            Verdict::Linearizable => writeln!(out, "Verdict: linearizable\n")?,
            Verdict::Violation { key, detail } => {
                writeln!(out, "Verdict: **not linearizable** (key `{key}`)\n")?;
                writeln!(out, "```text\n{detail}\n```\n")?;
            }
            Verdict::Undecided { reason } => writeln!(out, "Verdict: undecided ({reason})\n")?,
        }
        let ops = &self.operations;
        writeln!(out, "| | |\n|---|---|")?;
        writeln!(out, "| Seed | {} |", self.seed)?;
        writeln!(out, "| Nodes | {} |", self.nodes)?;
        writeln!(out, "| Clients | {} |", self.clients)?;
        writeln!(out, "| Fault phase | {} s |", self.duration_s)?;
        writeln!(out, "| Operations | {} |", ops.total)?;
        writeln!(out, "| Completed | {} |", ops.done)?;
        writeln!(out, "| Failed (no effect) | {} |", ops.failed)?;
        writeln!(out, "| Unknown outcome | {} |", ops.unknown)?;
        writeln!(out, "| Nonsense replies | {} |", ops.nonsense)?;
        writeln!(out, "| Failed connects | {} |", self.connect_failures)?;
        writeln!(out, "| Longest stall | {} ms |", ops.longest_stall_ms)?;
        writeln!(out, "| Keys | {} |", self.keys)?;
        writeln!(out, "| Keys not read back | {} |", self.unread_keys.len())?;
        let settled = if self.settled { "yes" } else { "no" };
        writeln!(out, "| Nodes agreed at the end | {settled} |")?;
        writeln!(out, "| Unexpected exits | {} |", self.crashes.len())?;
        for (id, status) in &self.crashes {
            writeln!(out, "\nNode n{id} exited by itself: {status}")?;
        }
        if !ops.errors.is_empty() {
            writeln!(out, "\n## Errors\n")?;
            for (error, count) in &ops.errors {
                writeln!(out, "- {count} x `{error}`")?;
            }
        }
        writeln!(out, "\n## Events\n")?;
        for event in &self.events {
            let (s, ms) = (event.at_ms / 1000, event.at_ms % 1000);
            writeln!(out, "- {s}.{ms:03} s: {}", event.what)?;
        }
        Ok(())
    }

    /// Writes `report.json`, `report.md` and `history.jsonl` into `dir`.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be written.
    pub fn write(&self, dir: &Path, records: &[Record]) -> io::Result<()> {
        fs::write(dir.join("report.json"), serde_json::to_vec_pretty(self)?)?;
        fs::write(dir.join("report.md"), self.to_markdown())?;
        let mut history = BufWriter::new(File::create(dir.join("history.jsonl"))?);
        for record in records {
            serde_json::to_writer(&mut history, record)?;
            history.write_all(b"\n")?;
        }
        history.flush()
    }
}

/// `time` as `20261225T183000Z`, which sorts by time and is a valid file name
/// everywhere.
#[must_use]
pub fn timestamp(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs();
    let (mut days, rest) = (secs / 86_400, secs % 86_400);
    let is_leap = |y: u64| y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
    let mut year = 1970;
    loop {
        let length = if is_leap(year) { 366 } else { 365 };
        if days < length {
            break;
        }
        days -= length;
        year += 1;
    }
    let february = if is_leap(year) { 29 } else { 28 };
    let mut month = 1;
    for length in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        if days < length {
            break;
        }
        days -= length;
        month += 1;
    }
    let (hour, minute, second) = (rest / 3600, rest / 60 % 60, rest % 60);
    format!(
        "{year:04}{month:02}{:02}T{hour:02}{minute:02}{second:02}Z",
        days + 1
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{KeyOp, Reply};

    fn report(verdict: Verdict) -> RunReport {
        RunReport {
            started_at: "20261225T183000Z".into(),
            server: "ferrokv-server".into(),
            seed: 1,
            nodes: 3,
            clients: 2,
            duration_s: 10,
            schedule: vec![],
            events: vec![Event {
                at_ms: 1050,
                what: "kill the leader (n2)".into(),
            }],
            operations: Tally {
                total: 3,
                done: 3,
                ..Tally::default()
            },
            connect_failures: 0,
            keys: 1,
            unread_keys: vec![],
            settled: true,
            crashes: vec![],
            verdict,
        }
    }

    #[test]
    fn timestamps_are_correct_utc() {
        let at = |secs| timestamp(UNIX_EPOCH + Duration::from_secs(secs));
        assert_eq!(at(0), "19700101T000000Z");
        assert_eq!(at(951_827_696), "20000229T123456Z");
        assert_eq!(at(1_735_689_599), "20241231T235959Z");
        assert_eq!(at(1_772_323_200), "20260301T000000Z");
    }

    #[test]
    fn overall_needs_health_as_well_as_a_verdict() {
        let good = report(Verdict::Linearizable);
        assert_eq!(good.overall(), Overall::Pass);
        let undecided = report(Verdict::Undecided { reason: "x".into() });
        assert_eq!(undecided.overall(), Overall::Undecided);
        let violation = report(Verdict::Violation {
            key: "k".into(),
            detail: "stale read".into(),
        });
        assert_eq!(violation.overall(), Overall::Fail);

        let mut crashed = good.clone();
        crashed.crashes.push((2, "exit status: 101".into()));
        let mut stuck = good.clone();
        stuck.settled = false;
        let mut idle = good.clone();
        idle.operations.done = 0;
        for bad in [crashed, stuck, idle] {
            assert_eq!(bad.overall(), Overall::Fail);
        }
    }

    #[test]
    fn markdown_states_the_result_and_the_faults() {
        let text = report(Verdict::Linearizable).to_markdown();
        assert!(text.starts_with("# Chaos run 20261225T183000Z: PASS\n"));
        assert!(text.contains("- 1.050 s: kill the leader (n2)"), "{text}");
    }

    #[test]
    fn tally_counts_outcomes_and_finds_the_longest_stall() {
        let record = |end_ns, outcome| Record {
            client_id: 1,
            key: "k".into(),
            op: KeyOp::Get,
            call_ns: 0,
            end_ns,
            outcome,
        };
        let done = || Outcome::Done {
            reply: Reply::Value(None),
        };
        let unknown = Outcome::Unknown {
            error: "no reply in time".into(),
        };
        let tally = Tally::of(&[
            record(900_000_000, done()),
            record(1_000_000, done()),
            record(500_000_000, unknown),
            record(901_000_000, done()),
        ]);
        assert_eq!((tally.total, tally.done, tally.unknown), (4, 3, 1));
        assert_eq!(tally.longest_stall_ms, 899);
        assert_eq!(tally.errors["no reply in time"], 1);
    }
}
