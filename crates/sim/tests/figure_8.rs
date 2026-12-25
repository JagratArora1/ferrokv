//! Figure 8 of the Raft paper (§5.4.2) as a scripted scenario: an entry of an
//! old term sits on a majority and is still overwritten, so a leader must not
//! commit it by counting replicas.
//!
//! Every clock is stopped and the script ticks one node at a time, which
//! decides who campaigns. Index 1 is the first leader's no-op, so the
//! figure's contested index 2 is index 2 here as well; the terms are one
//! lower than in the figure.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::fault::Fault;
use ferrokv_raft::{LogIndex, NodeId, RaftNode, Term};
use ferrokv_sim::config::Checks;
use ferrokv_sim::scenario::check_progress;
use ferrokv_sim::{ScenarioConfig, Violation, ViolationKind, World};

const S1: NodeId = NodeId(1);
const S2: NodeId = NodeId(2);
const S3: NodeId = NodeId(3);
const S4: NodeId = NodeId(4);
const S5: NodeId = NodeId(5);

const FOREVER_MS: u64 = 1_000_000_000;

/// Ticks only `node` until it leads. Returns within a millisecond of that,
/// before its first message can arrive anywhere: the shortest fsync and the
/// shortest delay take 1 ms each.
fn elect(world: &mut World, node: NodeId) -> Result<Term, Violation> {
    for _ in 0..500 {
        world.tick(node)?;
        for _ in 0..20 {
            if world.leader() == Some(node) {
                return Ok(world.node(node).unwrap().status.unwrap().term);
            }
            world.run_for(1)?;
        }
    }
    panic!("{node} was not elected");
}

/// Restarting makes a node forget that it heard from a leader, so it votes
/// without waiting for a timeout (thesis §4.2.3).
fn forget_leader(world: &mut World, node: NodeId) {
    world.kill(node).unwrap();
    world.restart(node).unwrap();
}

fn stores(world: &World, node: NodeId, index: u64, term: Term) -> bool {
    let disk = world.node(node).unwrap().disk;
    disk.last_index() >= LogIndex(index) && disk.holds(LogIndex(index), term)
}

fn commit_index(world: &World, node: NodeId) -> LogIndex {
    world.node(node).unwrap().status.unwrap().commit_index
}

/// Steps (a) to (c): S1 leads again, and its old entry `(2, returned term)`
/// is on S1, S2 and S3, but the entry of its current term is not on S3.
fn up_to_c(bug: fn(&mut RaftNode), checks: Checks) -> Result<(World, Term), Violation> {
    let mut config = ScenarioConfig::quiet(5);
    // One entry per message, so that (c) can stop between two entries.
    config.max_append_entries = 1;
    config.checks = checks;
    let mut world = World::with_node_setup(8, config, bug).unwrap();
    for id in world.node_ids() {
        world.pause_clock(id, FOREVER_MS);
    }

    // (a) S1 leads and gets index 2 onto S2 only.
    let old_term = elect(&mut world, S1)?;
    world.run_for(50)?;
    assert_eq!(commit_index(&world, S1), LogIndex(1));
    world.isolate(&[S1, S2]);
    world.propose(S1, 0).unwrap();
    world.run_for(50)?;
    assert!(stores(&world, S2, 2, old_term));
    assert!(!stores(&world, S3, 2, old_term));

    // (b) S1 crashes. S5 wins with S3 and S4 and stores another entry at
    // index 2, but crashes before anyone else gets it.
    world.kill(S1)?;
    world.heal();
    for id in [S3, S4] {
        forget_leader(&mut world, id);
    }
    let middle_term = elect(&mut world, S5)?;
    world.isolate(&[S5]);
    world.run_for(50)?;
    assert!(middle_term > old_term && stores(&world, S5, 2, middle_term));
    assert!(!stores(&world, S4, 2, middle_term));
    world.kill(S5)?;

    // (c) S1 restarts, wins, and goes on replicating its old entry to S3.
    world.heal();
    world.restart(S1).unwrap();
    for id in [S2, S3, S4] {
        forget_leader(&mut world, id);
    }
    let new_term = elect(&mut world, S1)?;
    world.partition(S1, S4);
    for _ in 0..500 {
        if stores(&world, S3, 2, old_term) {
            break;
        }
        world.run_for(1)?;
        world.tick(S1)?;
    }
    assert!(new_term > middle_term);
    assert!([S1, S2, S3].iter().all(|s| stores(&world, *s, 2, old_term)));
    assert!(!stores(&world, S3, 3, new_term));
    Ok((world, old_term))
}

/// Steps (c) to (d): S3's acknowledgement reaches S1, S1 crashes, and S5 wins
/// with S3 and S4 and overwrites index 2 everywhere.
fn run_to_d(bug: fn(&mut RaftNode), checks: Checks) -> Result<(World, Term), Violation> {
    let (mut world, old_term) = up_to_c(bug, checks)?;
    // S3 can answer S1 but gets nothing more from it.
    world.cut(S1, S3);
    world.run_for(50)?;
    world.kill(S1)?;
    world.heal();
    for id in [S3, S4] {
        forget_leader(&mut world, id);
    }
    world.restart(S5).unwrap();
    elect(&mut world, S5)?;
    world.run_for(50)?;
    Ok((world, old_term))
}

const FIGURE_3_ONLY: Checks = Checks {
    votes: false,
    commit_rules: false,
};

const ALL_CHECKS: Checks = Checks {
    votes: true,
    commit_rules: true,
};

#[test]
fn an_old_entry_on_a_majority_is_not_committed_and_may_be_overwritten() {
    let (mut world, old_term) = run_to_d(|_| {}, ALL_CHECKS).unwrap();
    // The entry was on three of five nodes, and is gone now.
    assert!(!stores(&world, S3, 2, old_term));
    assert!(commit_index(&world, S5) >= LogIndex(2));
    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
    assert!(
        world
            .node_ids()
            .iter()
            .all(|s| !stores(&world, *s, 2, old_term))
    );
}

#[test]
fn committing_it_by_count_loses_a_committed_entry() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::CommitPreviousTermByCount);
    let harm = run_to_d(bug, FIGURE_3_ONLY).unwrap_err();
    assert_eq!(harm.kind, ViolationKind::LeaderCompleteness, "{harm}");
    let cause = run_to_d(bug, ALL_CHECKS).unwrap_err();
    assert_eq!(cause.kind, ViolationKind::CommitRule, "{cause}");
}

/// Step (e): once an entry of the current term is on a majority, both are
/// committed and S5 cannot win any more.
#[test]
fn a_current_entry_on_a_majority_commits_the_old_one_too() {
    let (mut world, old_term) = up_to_c(|_| {}, ALL_CHECKS).unwrap();
    for _ in 0..20 {
        world.tick(S1).unwrap();
        world.run_for(10).unwrap();
    }
    assert_eq!(commit_index(&world, S1), LogIndex(3));
    world.kill(S1).unwrap();
    world.heal();
    for id in [S2, S3, S4] {
        forget_leader(&mut world, id);
    }
    world.restart(S5).unwrap();
    for _ in 0..200 {
        world.tick(S5).unwrap();
        world.run_for(10).unwrap();
        assert_ne!(world.leader(), Some(S5));
    }
    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
    assert!(
        world
            .node_ids()
            .iter()
            .all(|s| stores(&world, *s, 2, old_term))
    );
}
