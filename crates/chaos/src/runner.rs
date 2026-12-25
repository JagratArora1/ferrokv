//! One chaos run, from starting the cluster to the report.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use ferrokv_linearizability::HistoryError;
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep, sleep_until};

use crate::check::{check_key, histories, judge};
use crate::cluster::{ChaosCluster, ClusterConfig, ClusterError};
use crate::process::Launcher;
use crate::record::Record;
use crate::report::{Event, RunReport, Tally, timestamp};
use crate::schedule::{Episode, generate};
use crate::workload::{Shared, WorkloadConfig, final_reads, worker};

/// How long the cluster may take to settle at the start and after the last
/// repair.
const SETTLE_LIMIT: Duration = Duration::from_secs(30);

/// How long a fault aimed at the leader waits for one to exist.
const LEADER_WAIT: Duration = Duration::from_secs(2);

/// How long reading every key back may take.
const FINAL_READ_LIMIT: Duration = Duration::from_secs(60);

/// Everything that defines a run.
#[derive(Debug, Clone)]
pub struct RunConfig {
    /// Number of nodes.
    pub nodes: usize,
    /// How to launch a node.
    pub launcher: Launcher,
    /// The run's files go to `<out>/<timestamp>/`.
    pub out: PathBuf,
    /// Seed of the fault schedule and the workload.
    pub seed: u64,
    /// Length of the fault phase.
    pub duration: Duration,
    /// The clients.
    pub workload: WorkloadConfig,
}

/// The harness itself failed, so there is no verdict.
#[derive(Debug, Error)]
pub enum RunError {
    /// The cluster could not be started or controlled.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
    /// A file could not be written.
    #[error("cannot write the run's files: {0}")]
    Files(#[from] io::Error),
    /// The recorder produced an impossible history.
    #[error("the recorded history is invalid: {0}")]
    History(#[from] HistoryError),
    /// A worker or the checker panicked.
    #[error("a harness task failed: {0}")]
    Worker(#[from] JoinError),
}

/// A finished run.
#[derive(Debug)]
pub struct Finished {
    /// The report, as written to disk.
    pub report: RunReport,
    /// Where the files are.
    pub dir: PathBuf,
}

/// Creates a directory for this run and never reuses one: runs that start in
/// the same second get `<name>-2`, `<name>-3` and so on.
fn new_run_dir(out: &Path, name: &str) -> std::io::Result<PathBuf> {
    let mut dir = out.join(name);
    let mut next = 2;
    loop {
        match std::fs::create_dir(&dir) {
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                dir = out.join(format!("{name}-{next}"));
                next += 1;
            }
            result => return result.map(|()| dir),
        }
    }
}

/// Runs the whole thing. Dropping the future kills every node.
///
/// # Errors
///
/// Returns an error if the harness fails. A misbehaving cluster is not an
/// error; the report describes it.
pub async fn run(config: &RunConfig) -> Result<Finished, RunError> {
    let started_at = timestamp(SystemTime::now());
    std::fs::create_dir_all(&config.out)?;
    let dir = new_run_dir(&config.out, &started_at)?;

    let cluster = ChaosCluster::start(&ClusterConfig {
        nodes: config.nodes,
        launcher: config.launcher.clone(),
        dir: dir.clone(),
    })
    .await?;
    cluster.wait_until_settled(SETTLE_LIMIT).await?;
    tracing::info!(nodes = config.nodes, seed = config.seed, "cluster ready");

    let shared = Arc::new(Shared::new(cluster.client_addrs().to_vec()));
    let mut workers = JoinSet::new();
    for (_, lane) in (0..config.workload.workers).zip(1u64..) {
        // Far enough apart that runs with neighbouring seeds share no worker.
        let seed = config.seed.wrapping_add(lane << 32);
        workers.spawn(worker(Arc::clone(&shared), config.workload.clone(), seed));
    }
    let schedule = generate(config.seed, config.nodes, config.duration);
    let mut events = play(&cluster, &schedule, config.duration).await?;

    shared.stop.store(true, Ordering::Relaxed);
    let mut records: Vec<Record> = Vec::new();
    while let Some(joined) = workers.join_next().await {
        records.extend(joined?);
    }
    let settled = match cluster.wait_until_settled(SETTLE_LIMIT).await {
        Ok(()) => true,
        Err(error) => {
            tracing::error!(%error, "the cluster did not recover");
            false
        }
    };
    let keys: BTreeSet<String> = records.iter().map(|record| record.key.clone()).collect();
    let key_count = keys.len();
    let limit = u64::try_from(FINAL_READ_LIMIT.as_nanos()).unwrap_or(u64::MAX);
    let deadline = shared.clock.now_ns().saturating_add(limit);
    let keys = keys.into_iter().collect();
    let (reads, unread_keys) = final_reads(&shared, keys, config.workload.timeout, deadline).await;
    records.extend(reads);
    records.sort_by_key(|record| record.call_ns);
    events.push(Event {
        at_ms: shared.clock.now_ns() / 1_000_000,
        what: "read every key back".to_owned(),
    });

    let crashes = cluster.crashes();
    drop(cluster);

    // Checking is pure computation and may take a while.
    let histories = histories(&records)?;
    let verdict = tokio::task::spawn_blocking(move || judge(&histories, check_key)).await?;
    let report = RunReport {
        started_at,
        server: config.launcher.program.display().to_string(),
        seed: config.seed,
        nodes: config.nodes,
        clients: config.workload.workers,
        duration_s: config.duration.as_secs(),
        schedule,
        events,
        operations: Tally::of(&records),
        connect_failures: shared.connect_failures.count(),
        keys: key_count,
        unread_keys,
        settled,
        crashes,
        verdict,
    };
    report.write(&dir, &records)?;
    Ok(Finished { report, dir })
}

/// Plays the schedule and returns what was done. Everything is repaired when
/// it returns.
async fn play(
    cluster: &ChaosCluster,
    schedule: &[Episode],
    duration: Duration,
) -> Result<Vec<Event>, RunError> {
    let start = Instant::now();
    let mut events = Vec::new();
    let mut note = |what: String| {
        tracing::info!("{what}");
        events.push(Event {
            at_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
            what,
        });
    };
    for episode in schedule {
        sleep_until(start + Duration::from_millis(episode.start_ms)).await;
        let leader = find_leader(cluster).await;
        note(cluster.inject(&episode.fault, leader)?);
        sleep_until(start + Duration::from_millis(episode.end_ms)).await;
        cluster.repair()?;
        note("repair".to_owned());
    }
    sleep_until(start + duration).await;
    cluster.repair()?;
    Ok(events)
}

async fn find_leader(cluster: &ChaosCluster) -> Option<usize> {
    let deadline = Instant::now() + LEADER_WAIT;
    loop {
        let leader = cluster.leader().await;
        if leader.is_some() || Instant::now() >= deadline {
            return leader;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_in_the_same_second_get_their_own_directories() {
        let out = tempfile::tempdir().unwrap();
        let names: Vec<_> = (0..3)
            .map(|_| new_run_dir(out.path(), "run").unwrap())
            .map(|dir| dir.file_name().unwrap().to_owned())
            .collect();
        assert_eq!(names, ["run", "run-2", "run-3"]);
    }
}
