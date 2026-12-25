//! Seeded runs of whole scenarios against the real Raft core.
//!
//! `FERROKV_SIM_SEEDS=10000 cargo test -p ferrokv-sim --release` soaks;
//! `FERROKV_SIM_SEED=<seed>` replays one seed.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::Role;
use ferrokv_sim::{Outcome, ScenarioConfig, SeedPlan, World, run_scenario, run_seeds};

/// Runs `config(seed)` for every planned seed and returns totals of
/// (elections, commits, answered operations).
#[track_caller]
fn soak(default_seeds: u64, config: impl Fn(u64) -> ScenarioConfig) -> (u64, u64, u64) {
    let plan = SeedPlan::from_env(default_seeds).unwrap();
    let mut totals = (0, 0, 0);
    let result = run_seeds(&plan, |seed| {
        let report = run_scenario(seed, config(seed).swarm(seed))?;
        totals.0 += report.elections;
        totals.1 += report.committed.0;
        totals.2 += report.stats.answered;
        Ok(())
    });
    if let Err(failure) = result {
        panic!("{failure}");
    }
    totals
}

fn three_or_five(seed: u64) -> u64 {
    if seed.is_multiple_of(2) { 5 } else { 3 }
}

#[test]
#[ignore = "needs the M2 core"]
fn a_quiet_cluster_elects_one_leader_and_keeps_it() {
    let mut world = World::new(1, ScenarioConfig::quiet(5)).unwrap();
    world.run_until(5_000).unwrap();
    let leaders = world
        .nodes()
        .filter(|n| n.status.is_some_and(|s| s.role == Role::Leader))
        .count();
    assert_eq!(leaders, 1);
    assert_eq!(world.checker().elections(), 1);
}

#[test]
#[ignore = "needs the M2 core"]
fn elections_survive_faults() {
    let (elections, _, _) = soak(300, |seed| ScenarioConfig::elections(three_or_five(seed)));
    assert!(elections > 0);
}

#[test]
#[ignore = "needs the M3 core"]
fn a_proposal_commits_on_every_node() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.run_until(1_000).unwrap();
    let leader = world.leader().unwrap();
    let op = world.propose(leader, 7).unwrap();
    world.run_for(200).unwrap();
    let record = world.clients().op(op).unwrap();
    assert!(matches!(record.outcome, Outcome::Done { .. }));
    for node in world.nodes() {
        assert_eq!(node.machine.unwrap().get(7), Some(op.0));
    }
}

#[test]
#[ignore = "needs the M3 core"]
fn replication_survives_faults() {
    let (_, commits, answered) = soak(300, |seed| ScenarioConfig::replication(three_or_five(seed)));
    assert!(commits > 0 && answered > 0);
}

#[test]
#[ignore = "needs the M6 core"]
fn reads_survive_faults() {
    let (_, _, answered) = soak(100, |seed| {
        ScenarioConfig::replication(three_or_five(seed)).with_reads()
    });
    assert!(answered > 0);
}

#[test]
#[ignore = "needs the M7 core"]
fn compaction_survives_faults() {
    soak(100, |seed| {
        ScenarioConfig::replication(three_or_five(seed)).with_compaction()
    });
}

#[test]
#[ignore = "needs the M8 core"]
fn membership_changes_survive_faults() {
    soak(100, |_| {
        ScenarioConfig::replication(3)
            .with_reads()
            .with_compaction()
            .with_membership_changes()
            .with_transfers()
    });
}
