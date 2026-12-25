//! Breaks the Raft core on purpose, one rule at a time, and requires the
//! simulator to notice. A checker that has never failed proves nothing.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::fault::Fault;
use ferrokv_raft::{NodeId, RaftNode};
use ferrokv_sim::config::Checks;
use ferrokv_sim::scenario::{check_progress, run_world};
use ferrokv_sim::{ScenarioConfig, ViolationKind, World};

/// Seeds to try before a bug counts as missed.
const SEEDS: u64 = 300;

const ALL_CHECKS: Checks = Checks {
    votes: true,
    commit_rules: true,
};

/// Without the early checks, which report some bugs before they do harm, the
/// five properties of Figure 3 are on their own.
const FIGURE_3_ONLY: Checks = Checks {
    votes: false,
    commit_rules: false,
};

/// Runs `seed` with the bug and returns the violation kind and trace hash.
fn run(seed: u64, bug: fn(&mut RaftNode), checks: Checks) -> (Option<ViolationKind>, u64) {
    let nodes = if seed.is_multiple_of(2) { 5 } else { 3 };
    let mut config = ScenarioConfig::replication(nodes).swarm(seed);
    config.checks = checks;
    let mut world = World::with_node_setup(seed, config, bug).unwrap();
    let result = run_world(&mut world);
    let kind = world.violation().map(|v| v.kind);
    if let Some(violation) = world.violation() {
        let report = result.unwrap_err();
        assert!(report.starts_with(&violation.to_string()), "{report}");
    }
    (kind, world.trace_hash())
}

/// Some seed must expose the bug as `expected`, and replaying that seed must
/// reproduce the identical run.
#[track_caller]
fn assert_caught(bug: fn(&mut RaftNode), checks: Checks, expected: ViolationKind) {
    let found = (0..SEEDS)
        .map(|seed| (seed, run(seed, bug, checks)))
        .find(|(_, (kind, _))| *kind == Some(expected));
    let Some((seed, first)) = found else {
        panic!("no seed below {SEEDS} shows a violation of {expected}");
    };
    assert_eq!(run(seed, bug, checks), first, "seed {seed} must replay");
}

#[test]
fn granting_two_votes_breaks_election_safety() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::GrantTwoVotesPerTerm);
    assert_caught(bug, FIGURE_3_ONLY, ViolationKind::ElectionSafety);
    assert_caught(bug, ALL_CHECKS, ViolationKind::DoubleVote);
}

#[test]
fn a_leader_that_overwrites_its_log_breaks_append_only() {
    assert_caught(
        |n| n.inject_fault(Fault::LeaderOverwritesOwnLog),
        FIGURE_3_ONLY,
        ViolationKind::LeaderAppendOnly,
    );
}

#[test]
fn skipping_the_prev_log_check_breaks_log_matching() {
    assert_caught(
        |n| n.inject_fault(Fault::SkipPrevLogCheck),
        FIGURE_3_ONLY,
        ViolationKind::LogMatching,
    );
}

#[test]
fn skipping_the_prev_log_check_breaks_state_machine_safety() {
    assert_caught(
        |n| n.inject_fault(Fault::SkipPrevLogCheck),
        FIGURE_3_ONLY,
        ViolationKind::StateMachineSafety,
    );
}

#[test]
fn voting_for_a_stale_log_breaks_leader_completeness() {
    assert_caught(
        |n| n.inject_fault(Fault::SkipLogUpToDateCheck),
        FIGURE_3_ONLY,
        ViolationKind::LeaderCompleteness,
    );
}

#[test]
fn truncating_without_a_conflict_breaks_leader_completeness() {
    assert_caught(
        |n| n.inject_fault(Fault::TruncateWithoutConflict),
        FIGURE_3_ONLY,
        ViolationKind::LeaderCompleteness,
    );
}

/// The harm this bug does needs the exact schedule of Figure 8, which random
/// runs hardly ever hit (see `figure_8.rs`); the rule itself is checked on
/// every commit and breaks at once.
#[test]
fn committing_an_old_term_by_counting_breaks_the_commit_rule() {
    assert_caught(
        |n| n.inject_fault(Fault::CommitPreviousTermByCount),
        ALL_CHECKS,
        ViolationKind::CommitRule,
    );
}

/// A leader that answers reads without asking anyone returns stale values
/// once it is deposed. The report shows the operations that cannot be ordered.
#[test]
fn reading_without_a_quorum_breaks_linearizability() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::ReadWithoutQuorum);
    let run = |seed| {
        let config = ScenarioConfig::replication(3)
            .with_reads()
            .with_stale_read_pressure()
            .swarm(seed);
        let mut world = World::with_node_setup(seed, config, bug).unwrap();
        let report = run_world(&mut world).err();
        (world.violation().cloned(), report, world.trace_hash())
    };
    let found = (0..SEEDS)
        .map(|seed| (seed, run(seed)))
        .find(|(_, r)| (r.0.as_ref()).is_some_and(|v| v.kind == ViolationKind::Linearizability));
    let Some((seed, first)) = found else {
        panic!("no seed below {SEEDS} shows a stale read");
    };
    assert_eq!(run(seed), first, "seed {seed} must replay");
    let report = first.1.unwrap();
    println!("seed {seed}: {report}");
    assert!(report.contains("GET"), "{report}");
}

#[test]
fn a_cluster_without_a_majority_fails_the_liveness_check() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.kill(NodeId(1)).unwrap();
    world.kill(NodeId(2)).unwrap();
    let violation = check_progress(&mut world).unwrap_err();
    assert_eq!(violation.kind, ViolationKind::Liveness);
    assert!(violation.detail.contains("n1 down"), "{violation}");
}
