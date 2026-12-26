//! Seeded runs of whole scenarios against the real Raft core.
//!
//! `FERROKV_SIM_SEEDS=10000 cargo test -p ferrokv-sim --release` soaks, from
//! `FERROKV_SIM_SEED_START` on; `FERROKV_SIM_SEED=<seed>` replays one seed.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::Role;
use ferrokv_sim::{Outcome, ScenarioConfig, SeedPlan, World, run_scenario, run_seeds};

/// What all runs of a soak did together.
#[derive(Debug, Default)]
struct Totals {
    seeds: u64,
    events: u64,
    elections: u64,
    commits: u64,
    answered: u64,
    crashes: u64,
    torn_writes: u64,
    lost_messages: u64,
    compactions: u64,
    snapshots_installed: u64,
    torn_installs: u64,
    conf_changes: u64,
    joint_changes: u64,
    reads_by_deposed: u64,
    follower_reads: u64,
}

/// Runs `config(seed)`, with its fault mix redrawn per seed, for every planned
/// seed.
#[track_caller]
fn soak(default_seeds: u64, config: impl Fn(u64) -> ScenarioConfig) -> Totals {
    soak_as_is(default_seeds, |seed| config(seed).swarm(seed))
}

/// Runs exactly `config(seed)` for every planned seed.
#[track_caller]
fn soak_as_is(default_seeds: u64, config: impl Fn(u64) -> ScenarioConfig) -> Totals {
    let plan = SeedPlan::from_env(default_seeds).unwrap();
    let mut t = Totals::default();
    let result = run_seeds(&plan, |seed| {
        let report = run_scenario(seed, config(seed))?;
        t.events += report.events;
        t.elections += report.elections;
        t.commits += report.committed.0;
        t.answered += report.stats.answered;
        t.crashes += report.stats.crashes;
        t.torn_writes += report.stats.torn_writes;
        t.lost_messages += report.stats.lost;
        t.compactions += report.stats.compactions;
        t.snapshots_installed += report.stats.snapshots_installed;
        t.torn_installs += report.stats.torn_installs;
        t.conf_changes += report.stats.conf_changes;
        t.joint_changes += report.stats.joint_changes;
        t.reads_by_deposed += report.stats.reads_by_deposed;
        t.follower_reads += report.stats.follower_reads;
        Ok(())
    });
    match result {
        Ok(seeds) => t.seeds = seeds,
        Err(failure) => panic!("{failure}"),
    }
    println!("{plan:?}: {t:?}");
    t
}

fn three_or_five(seed: u64) -> u64 {
    if seed.is_multiple_of(2) { 5 } else { 3 }
}

#[test]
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
fn elections_survive_faults() {
    let t = soak(500, |seed| ScenarioConfig::elections(three_or_five(seed)));
    assert!(t.elections > t.seeds, "faults must depose leaders: {t:?}");
}

#[test]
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
fn replication_survives_faults() {
    let t = soak(500, |seed| ScenarioConfig::replication(three_or_five(seed)));
    assert!(t.elections > t.seeds && t.answered > t.seeds, "{t:?}");
}

/// Every history of reads and writes must be linearizable.
#[test]
fn reads_survive_faults() {
    let t = soak(300, |seed| {
        ScenarioConfig::replication(three_or_five(seed)).with_reads()
    });
    assert!(t.answered > t.seeds, "{t:?}");
}

/// Followers serve reads, too; every second seed with everything else that
/// could get in the way, every sixth with leases on top.
#[test]
fn follower_reads_survive_faults() {
    let t = soak(400, |seed| {
        let config = ScenarioConfig::replication(3).with_follower_reads();
        if seed.is_multiple_of(2) {
            return config;
        }
        let config = config
            .with_compaction()
            .with_joint_changes()
            .with_transfers();
        if seed.is_multiple_of(3) {
            config.with_leases()
        } else {
            config
        }
    });
    assert!(t.follower_reads > 3 * t.seeds, "{t:?}");
}

/// Acknowledgements arrive late and leaders are deposed often, so reads meet
/// heartbeat rounds that say nothing about the present any more.
#[test]
fn reads_survive_late_acknowledgements() {
    let t = soak(200, |seed| {
        ScenarioConfig::replication(three_or_five(seed))
            .with_reads()
            .with_stale_read_pressure()
    });
    assert!(t.answered > t.seeds, "{t:?}");
}

/// Leases are safe as long as clocks drift no more than assumed.
#[test]
fn lease_reads_survive_faults() {
    let t = soak(200, |seed| {
        ScenarioConfig::replication(three_or_five(seed))
            .with_stale_read_pressure()
            .with_leases()
    });
    assert!(t.answered > t.seeds, "{t:?}");
}

#[test]
fn compaction_survives_faults() {
    let t = soak(300, |seed| {
        ScenarioConfig::replication(three_or_five(seed)).with_compaction()
    });
    assert!(
        t.compactions > t.seeds && t.snapshots_installed > t.seeds,
        "{t:?}"
    );
}

/// Elections race with a leader that still holds a lease. On the core as of
/// commit f8058ec this finds that a lease promise was void for a vote request
/// in the voter's own term: seeds 12004, 36884 and 39392 of the first 40,000.
#[test]
fn leases_survive_uneven_elections() {
    let t = soak_as_is(60, |_| ScenarioConfig::replication(5).with_lease_pressure());
    assert!(t.elections > t.seeds && t.answered > t.seeds, "{t:?}");
}

/// Leaders die during snapshot transfers, and all voters must catch up after
/// every burst of faults.
#[test]
fn snapshot_transfers_survive_faults() {
    let t = soak_as_is(200, |seed| {
        ScenarioConfig::replication(three_or_five(seed)).with_snapshot_pressure()
    });
    assert!(
        t.snapshots_installed > t.seeds && t.torn_installs > 0,
        "{t:?}"
    );
}

/// Clusters grow and shrink between 3 and 5 voters.
#[test]
fn membership_changes_survive_faults() {
    let t = soak(300, |_| {
        ScenarioConfig::replication(3)
            .with_reads()
            .with_membership_changes()
    });
    assert!(t.conf_changes > t.seeds, "{t:?}");
}

/// Up to all voters are replaced at once with joint consensus, together with
/// everything that can go wrong on the way; leases on every third seed.
#[test]
fn joint_changes_survive_faults() {
    let t = soak(400, |seed| {
        let config = ScenarioConfig::replication(3)
            .with_reads()
            .with_compaction()
            .with_joint_changes()
            .with_transfers();
        if seed.is_multiple_of(3) {
            config.with_leases()
        } else {
            config
        }
    });
    assert!(t.joint_changes > t.seeds / 4, "{t:?}");
}

/// Everything at once; leases on every third seed.
#[test]
fn everything_together_survives_faults() {
    let t = soak(400, |seed| {
        let config = ScenarioConfig::replication(3)
            .with_reads()
            .with_compaction()
            .with_membership_changes()
            .with_transfers();
        if seed.is_multiple_of(3) {
            config.with_leases()
        } else {
            config
        }
    });
    assert!(t.compactions > t.seeds && t.answered > t.seeds, "{t:?}");
    assert!(t.conf_changes > t.seeds, "{t:?}");
}
