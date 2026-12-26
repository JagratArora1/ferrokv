//! The rules that keep membership changes safe (§6, thesis ch. 4), each as a
//! schedule that breaks a safety property once the rule is switched off. Random runs find these bugs too, but need thousands of seeds.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

mod common;

use common::{elect, forget_leader, stop_clocks};
use ferrokv_raft::fault::Fault;
use ferrokv_raft::{ConfChange, LogIndex, NodeId, RaftNode};
use ferrokv_sim::scenario::check_progress;
use ferrokv_sim::world::WorldError;
use ferrokv_sim::{ScenarioConfig, Violation, ViolationKind, World};

const S1: NodeId = NodeId(1);
const S2: NodeId = NodeId(2);
const S3: NodeId = NodeId(3);
const S4: NodeId = NodeId(4);
const S5: NodeId = NodeId(5);

/// `nodes` voters with stopped clocks, led by S1, whose first entry is
/// committed.
fn led_by_s1(nodes: u64, bug: fn(&mut RaftNode)) -> Result<World, Violation> {
    led_by_s1_in(ScenarioConfig::quiet(nodes), bug)
}

fn led_by_s1_in(config: ScenarioConfig, bug: fn(&mut RaftNode)) -> Result<World, Violation> {
    let mut world = World::with_node_setup(2, config, bug).unwrap();
    stop_clocks(&mut world);
    elect(&mut world, S1)?;
    world.run_for(100)?;
    assert_eq!(world.checker().committed_index(), LogIndex(1));
    Ok(world)
}

/// Two changes at once: S1 and S2 are a majority of the three voters left,
/// S3, S4 and S5 are one of the original five.
fn two_changes_at_once(bug: fn(&mut RaftNode)) -> Result<World, Violation> {
    let mut world = led_by_s1(5, bug)?;
    world.isolate(&[S1, S2]);
    for id in [S3, S4] {
        world.change_membership(S1, ConfChange::Remove(id)).unwrap();
    }
    world.run_for(100)?;
    for id in [S4, S5] {
        forget_leader(&mut world, id);
    }
    elect(&mut world, S3)?;
    Ok(world)
}

/// The bug reported on raft-dev in July 2015: S1 and S2 each remove the other
/// without knowing of the other's change. {S2, S4} commit, and {S1, S3} elect
/// a leader that has never heard of it.
fn change_before_a_commit(bug: fn(&mut RaftNode)) -> Result<World, Violation> {
    let mut world = led_by_s1(4, bug)?;
    world.isolate(&[S1]);
    world.change_membership(S1, ConfChange::Remove(S2)).unwrap();
    world.run_for(20)?;

    for id in [S3, S4] {
        forget_leader(&mut world, id);
    }
    elect(&mut world, S2)?;
    world.heal();
    world.isolate(&[S2, S4]);
    world.change_membership(S2, ConfChange::Remove(S1)).unwrap();
    world.run_for(100)?;

    forget_leader(&mut world, S3);
    elect(&mut world, S1)?;
    Ok(world)
}

#[test]
fn a_second_change_waits_for_the_first() {
    let mut world = two_changes_at_once(|_| {}).unwrap();
    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
}

#[test]
fn concurrent_changes_lose_a_committed_entry() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::ConcurrentConfChanges);
    let violation = two_changes_at_once(bug).unwrap_err();
    assert_eq!(violation.kind, ViolationKind::LeaderCompleteness);
}

#[test]
fn a_change_waits_for_a_commit_in_the_leaders_term() {
    let mut world = change_before_a_commit(|_| {}).unwrap();
    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
}

#[test]
fn a_change_before_a_commit_loses_a_committed_entry() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::ConfChangeBeforeTermCommit);
    let violation = change_before_a_commit(bug).unwrap_err();
    assert_eq!(violation.kind, ViolationKind::LeaderCompleteness);
}

/// Five voters shrink to S1 and S2 in one step, while those two are cut off.
/// The other three then elect S3.
fn shrink_while_cut_off(
    config: ScenarioConfig,
    bug: fn(&mut RaftNode),
) -> Result<World, Violation> {
    let mut world = led_by_s1_in(config, bug)?;
    world.isolate(&[S1, S2]);
    let change = ConfChange::SetVoters([S1, S2].into());
    match world.change_membership(S1, change) {
        Err(WorldError::Violation(violation)) => return Err(violation),
        result => result.unwrap(),
    }
    world.run_for(100)?;
    for id in [S3, S4, S5] {
        forget_leader(&mut world, id);
    }
    elect(&mut world, S3)?;
    Ok(world)
}

#[test]
fn a_joint_change_needs_the_old_majority_too() {
    let mut world = shrink_while_cut_off(ScenarioConfig::quiet(5), |_| {}).unwrap();
    // The change had not committed, so it may be lost.
    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
    let status = world.node(S1).unwrap().status.unwrap();
    assert_eq!(status.membership.voters.len(), 5);
    assert!(!status.membership.is_joint());
}

#[test]
fn a_joint_change_that_ignores_the_old_majority_is_caught() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::IgnoreOutgoingVoters);
    let violation = shrink_while_cut_off(ScenarioConfig::quiet(5), bug).unwrap_err();
    assert_eq!(violation.kind, ViolationKind::CommitRule);
    // The harm that the rule prevents.
    let mut config = ScenarioConfig::quiet(5);
    config.checks.commit_rules = false;
    let violation = shrink_while_cut_off(config, bug).unwrap_err();
    assert_eq!(violation.kind, ViolationKind::LeaderCompleteness);
}
