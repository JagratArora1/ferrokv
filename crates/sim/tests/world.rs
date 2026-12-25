//! The simulated world itself: faults, storage, determinism, reports. These
//! pass with any core, even one that does nothing.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::{LogIndex, NodeId};
use ferrokv_sim::trace::EventKind;
use ferrokv_sim::{Outcome, ScenarioConfig, World, WorldError};

const N1: NodeId = NodeId(1);
const N2: NodeId = NodeId(2);

fn everything(nodes: u64) -> ScenarioConfig {
    ScenarioConfig::replication(nodes)
        .with_reads()
        .with_compaction()
        .with_membership_changes()
        .with_transfers()
}

#[test]
fn same_seed_gives_the_same_trace_hash() {
    let run = |seed: u64| {
        let mut world = World::new(seed, everything(5).swarm(seed)).unwrap();
        world.run_until(3_000).unwrap();
        (world.trace_hash(), world.event_count(), world.stats())
    };
    let hashes: Vec<_> = (0..20).map(run).collect();
    assert_eq!(hashes, (0..20).map(run).collect::<Vec<_>>());
    let mut distinct: Vec<u64> = hashes.iter().map(|h| h.0).collect();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), 20, "different seeds must differ");
}

#[test]
fn rejects_unusable_configurations() {
    let world = |change: fn(&mut ScenarioConfig)| {
        let mut config = ScenarioConfig::quiet(3);
        change(&mut config);
        World::new(1, config).map(|_| ())
    };
    assert_eq!(world(|c| c.nodes = 1), Err(WorldError::TooFewNodes(1)));
    assert_eq!(world(|c| c.clock_drift_ms = 10), Err(WorldError::BadTick));
    assert!(matches!(
        world(|c| c.election_timeout_ticks = 0),
        Err(WorldError::Raft(_))
    ));
}

#[test]
fn killed_nodes_are_down_until_restarted() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.kill(N1).unwrap();
    assert!(world.node(N1).unwrap().status.is_none());
    assert_eq!(world.propose(N1, 0), Err(WorldError::NotRunning(N1)));
    world.run_for(100).unwrap();
    world.restart(N1).unwrap();
    assert!(world.node(N1).unwrap().status.is_some());
    assert!(world.propose(NodeId(9), 0).is_err());
}

fn ticks_of(world: &mut World, node: NodeId, ms: u64) -> u64 {
    // Ticks are not kept in the recent events, so count hash-visible events
    // while every other node is down.
    for id in world.node_ids() {
        if id != node {
            world.kill(id).unwrap();
        }
    }
    let before = world.event_count();
    world.run_for(ms).unwrap();
    world.event_count() - before
}

#[test]
fn a_paused_clock_does_not_tick_and_resumes_at_the_normal_rate() {
    // A lone survivor may campaign, which adds events, so compare against
    // half the period in which no election can start.
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.pause_clock(N1, 10_000);
    assert_eq!(ticks_of(&mut world, N1, 200), 0);
    world.resume_clock(N1);
    let ticks = ticks_of(&mut world, N1, 49);
    assert!((5..=6).contains(&ticks), "{ticks} ticks in 49 ms");
}

#[test]
fn partitions_are_directed_and_heal() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.cut(N1, N2);
    assert_eq!(world.cut_links().collect::<Vec<_>>(), [(N1, N2)]);
    world.isolate(&[N1]);
    assert_eq!(world.cut_links().count(), 4);
    world.heal();
    assert_eq!(world.cut_links().count(), 0);
}

#[test]
fn every_kind_of_random_fault_happens() {
    let mut crashes = 0;
    let (mut cuts, mut pauses) = (0, 0);
    for seed in 0..20 {
        let mut config = everything(5);
        config.trace_len = 100_000;
        let mut world = World::new(seed, config).unwrap();
        world.run_until(3_000).unwrap();
        crashes += world.stats().crashes;
        for event in world.recent_events() {
            match event.kind {
                EventKind::Cut { .. } => cuts += 1,
                EventKind::PauseClock { .. } => pauses += 1,
                _ => {}
            }
        }
        world.end_faults().unwrap();
        assert!(world.nodes().all(|n| n.status.is_some()));
        assert_eq!(world.cut_links().count(), 0);
    }
    assert!(crashes > 20 && cuts > 20 && pauses > 5);
}

#[test]
fn clients_keep_calling_and_leave_a_valid_history() {
    let mut world = World::new(3, everything(3)).unwrap();
    world.run_until(3_000).unwrap();
    assert!(world.clients().ops().len() > 5);
    world.clients().history().unwrap();
}

#[test]
fn failure_reports_show_the_problem_and_the_last_events() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    world.kill(N2).unwrap();
    let report = ferrokv_sim::scenario::failure_report(&world, "it broke");
    assert!(report.starts_with("it broke\n"));
    assert!(report.contains(&format!("{:016x}", world.trace_hash())));
    assert!(report.contains("Crash { node: NodeId(2)"), "{report}");
}

#[test]
fn an_unanswered_proposal_stays_pending_or_fails() {
    let mut world = World::new(1, ScenarioConfig::quiet(3)).unwrap();
    let op = world.propose(N1, 0).unwrap();
    let record = world.clients().op(op).unwrap();
    assert!(matches!(record.outcome, Outcome::Pending | Outcome::Failed));
    assert_eq!(world.checker().committed_index(), LogIndex::ZERO);
}
