//! Running one seed from start to verdict: faults, recovery, final checks.

use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};

use ferrokv_raft::LogIndex;

use crate::clients::{ClientInput, Outcome};
use crate::config::ScenarioConfig;
use crate::invariants::{Checked, ViolationKind};
use crate::world::{Stats, World, WorldError};

/// What a passing run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunReport {
    /// Hash over every event.
    pub trace_hash: u64,
    /// Number of events.
    pub events: u64,
    /// Terms that had a leader.
    pub elections: u64,
    /// Highest committed index.
    pub committed: LogIndex,
    /// Fault and traffic counts.
    pub stats: Stats,
}

/// Runs `config` with `seed`: random faults for their configured duration,
/// then a healed cluster that must make progress within its budget, as many
/// rounds of both as configured.
///
/// # Errors
///
/// Returns a report with the violation (or the panic of the core) and the
/// last events. `run_seeds` adds the seed and the replay command.
pub fn run_scenario(seed: u64, config: ScenarioConfig) -> Result<RunReport, String> {
    let mut world = World::new(seed, config).map_err(|e| e.to_string())?;
    run_world(&mut world)
}

/// Like [`run_scenario`], on a world the caller has prepared and keeps.
///
/// # Errors
///
/// See [`run_scenario`].
pub fn run_world(world: &mut World) -> Result<RunReport, String> {
    // The world is only read after a panic, to print what led to it.
    let outcome = catch_unwind(AssertUnwindSafe(|| drive(world)));
    let problem = match outcome {
        Ok(Ok(())) => {
            return Ok(RunReport {
                trace_hash: world.trace_hash(),
                events: world.event_count(),
                elections: world.checker().elections(),
                committed: world.checker().committed_index(),
                stats: world.stats(),
            });
        }
        Ok(Err(error)) => error.to_string(),
        Err(payload) => format!("the core panicked: {}", crate::seeds::panic_text(&*payload)),
    };
    Err(failure_report(world, &problem))
}

fn drive(world: &mut World) -> Result<(), WorldError> {
    let faults = world.config().faults;
    for round in 0..faults.rounds.max(1) {
        if round > 0 {
            world.begin_faults();
        }
        world.run_for(faults.duration_ms)?;
        world.end_faults()?;
        check_progress(world)?;
    }
    world.check_all_logs()?;
    Ok(world.check_history()?)
}

/// Liveness: runs until the healed cluster has one leader every voter
/// follows, a write sent after now has succeeded (if there are clients) and
/// every voter has applied it and everything committed before now.
///
/// # Errors
///
/// Returns a liveness violation if that takes longer than
/// `liveness_budget_ms`, or any other violation on the way.
pub fn check_progress(world: &mut World) -> Checked {
    let healed_at = world.event_count();
    let deadline = world.now() + world.config().liveness_budget_ms;
    let first_op = world.clients().ops().len();
    let committed = world.checker().committed_index();
    while world.now() < deadline {
        let step = world.config().tick_ms;
        world.run_for(step)?;
        let Some(target) = progress_index(world, first_op) else {
            continue;
        };
        if everyone_reached(world, target.max(committed)) {
            return Ok(());
        }
    }
    let nodes: Vec<String> = world
        .nodes()
        .map(|n| match n.status {
            Some(s) => format!(
                "{} {:?} {} leader={:?} last={} commit={} applied={}",
                s.id, s.role, s.term, s.leader, s.last_index, s.commit_index, s.applied_index
            ),
            None => format!("{} down", n.id),
        })
        .collect();
    Err(ViolationKind::Liveness.because(format!(
        "no progress within {} ms after faults ended at event #{healed_at}\n  {}",
        world.config().liveness_budget_ms,
        nodes.join("\n  ")
    )))
}

/// The index every voter must reach, once a write newer than `first_op` has
/// succeeded. Without clients there is nothing new to wait for.
fn progress_index(world: &World, first_op: usize) -> Option<LogIndex> {
    if world.config().clients.count == 0 {
        return Some(LogIndex::ZERO);
    }
    world.clients().ops()[first_op..]
        .iter()
        .find(|op| {
            matches!(op.input, ClientInput::Put { .. })
                && matches!(op.outcome, Outcome::Done { .. })
        })
        .and_then(|op| op.committed)
}

fn everyone_reached(world: &World, index: LogIndex) -> bool {
    let Some(leader) = world.leader() else {
        return false;
    };
    let Some(status) = world.node(leader).and_then(|n| n.status) else {
        return false;
    };
    // A joint change must not stay half done.
    !status.membership.is_joint()
        && status.membership.voters.keys().all(|id| {
            world.node(*id).is_some_and(|n| {
                n.status.is_some_and(|s| s.leader == Some(leader))
                    && n.machine.is_some_and(|m| m.applied() >= index)
            })
        })
}

/// `problem` followed by the last events of the run.
#[must_use]
pub fn failure_report(world: &World, problem: &str) -> String {
    let mut text = format!(
        "{problem}\nat {} ms, event #{}, trace hash {:016x}; last events:",
        world.now(),
        world.event_count(),
        world.trace_hash()
    );
    for event in world.recent_events() {
        // Writing to a String cannot fail.
        let _ = write!(text, "\n  {event}");
    }
    text
}
