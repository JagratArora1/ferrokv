//! Two core bugs found in review by reading the code, as schedules in the
//! simulator. Both need several rare events in a row; see `scenarios.rs` for
//! how often random runs hit them.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

mod common;

use common::{elect, forget_leader, stop_clocks, tick_until};
use ferrokv_raft::{NodeId, Role};
use ferrokv_sim::scenario::check_progress;
use ferrokv_sim::trace::{EventKind, MessageKind};
use ferrokv_sim::{Outcome, ScenarioConfig, World};

const S1: NodeId = NodeId(1);
const S2: NodeId = NodeId(2);
const S3: NodeId = NodeId(3);
const S4: NodeId = NodeId(4);
const S5: NodeId = NodeId(5);

fn write(world: &mut World, node: NodeId, key: u64) {
    let op = world.propose(node, key).unwrap();
    world.run_for(100).unwrap();
    let outcome = world.clients().op(op).unwrap().outcome;
    assert!(matches!(outcome, Outcome::Done { .. }), "{outcome:?}");
}

fn role(world: &World, node: NodeId) -> Role {
    world.node(node).unwrap().status.unwrap().role
}

/// A follower that holds part of a snapshot starts an election of its own on
/// delayed pre-votes, but another node wins that same term. The part must not
/// outlive the change of leader: the new leader's snapshot is older, and
/// refusing it as outdated would leave the follower behind for good.
#[test]
#[ignore = "needs the core to drop a partial snapshot when it campaigns"]
fn a_partial_snapshot_does_not_block_the_next_leaders_older_one() {
    let mut config = ScenarioConfig::quiet(5);
    config.snapshot_chunk_bytes = 8;
    let mut world = World::new(3, config).unwrap();
    stop_clocks(&mut world);

    // S1 campaigns; the votes for it are slow.
    tick_until(&mut world, S1, Role::Candidate);
    for voter in [S2, S3, S4, S5] {
        world.slow_down(voter, S1, 300);
    }
    world.run_for(20).unwrap();
    // S5 asks about the next term. S3 and S4 agree, but that takes 10 s.
    world.partition(S5, S1);
    world.cut(S5, S2);
    world.slow_down(S3, S5, 10_000);
    world.slow_down(S4, S5, 10_000);
    tick_until(&mut world, S5, Role::PreCandidate);
    world.run_for(20).unwrap();
    let grants_arrive = world.now() + 10_000;
    world.cut(S3, S5);
    world.cut(S4, S5);
    world.cut(S5, S3);
    world.cut(S5, S4);

    // S1 wins. S2 snapshots early, S1 late; S5 misses all of it.
    world.run_for(500).unwrap();
    assert_eq!(world.leader(), Some(S1));
    for voter in [S2, S3, S4] {
        world.mend(voter, S1);
    }
    write(&mut world, S1, 0);
    // Followers learn about the commit with a heartbeat.
    for _ in 0..3 {
        world.tick(S1).unwrap();
    }
    world.run_for(20).unwrap();
    world.compact(S2).unwrap();
    for key in 1..5 {
        write(&mut world, S1, key);
    }
    world.compact(S1).unwrap();
    world.run_for(20).unwrap();
    let snapshot_index = |w: &World, id| w.node(id).unwrap().disk.snapshot_index();
    assert!(snapshot_index(&world, S2) < snapshot_index(&world, S1));

    // S5 gets the first chunks of S1's snapshot, then S1 dies.
    world.mend(S1, S5);
    world.mend(S5, S1);
    let first_chunk = |w: &World| {
        w.recent_events().any(|e| {
            matches!(e.kind, EventKind::Deliver(m)
                if m.to == S5 && m.kind == MessageKind::InstallSnapshot)
        })
    };
    for _ in 0..500 {
        if first_chunk(&world) {
            break;
        }
        world.tick(S1).unwrap();
        world.run_for(1).unwrap();
    }
    assert!(first_chunk(&world));
    world.kill(S1).unwrap();

    // S5 campaigns on the old grants while nobody can hear it...
    world.partition(S5, S2);
    tick_until(&mut world, S5, Role::PreCandidate);
    world.mend(S3, S5);
    world.mend(S4, S5);
    world.run_until(grants_arrive + 20).unwrap();
    assert_eq!(role(&world, S5), Role::Candidate);
    // ... and S2 wins the same term.
    forget_leader(&mut world, S3);
    forget_leader(&mut world, S4);
    let term = elect(&mut world, S2).unwrap();
    assert_eq!(world.node(S5).unwrap().status.unwrap().term, term);

    world.end_faults().unwrap();
    check_progress(&mut world).unwrap();
}

/// With leases on, a voter promises not to help replace a leader it has just
/// heard from. Learning the new term from a third node first must not void
/// the promise when the vote request itself arrives.
#[test]
#[ignore = "needs the core to keep the lease promise for votes in its own term"]
fn a_lease_promise_holds_for_a_vote_request_in_the_voters_own_term() {
    let mut config = ScenarioConfig::quiet(5);
    config.lease_ticks = Some(9);
    let mut world = World::new(5, config).unwrap();
    stop_clocks(&mut world);
    elect(&mut world, S1).unwrap();
    world.run_for(100).unwrap();
    write(&mut world, S1, 0);

    // Everyone loses S1, and S2 campaigns with the consent of S3 and S4.
    world.isolate(&[S1]);
    for voter in [S3, S4] {
        for _ in 0..10 {
            world.tick(voter).unwrap();
        }
    }
    world.run_for(20).unwrap();
    tick_until(&mut world, S2, Role::Candidate);
    // Its vote request to S4 is slow.
    world.slow_down(S2, S4, 200);
    world.cut(S2, S5);
    world.run_for(20).unwrap();

    // S4 times out too and asks S3, whose refusal, slow as well, names the
    // new term.
    world.cut(S4, S2);
    world.slow_down(S3, S4, 100);
    if role(&world, S4) != Role::PreCandidate {
        tick_until(&mut world, S4, Role::PreCandidate);
    } else {
        for _ in 0..20 {
            world.tick(S4).unwrap();
        }
    }
    world.run_for(20).unwrap();

    // S4 and S5 hear from S1 again and renew its lease.
    for follower in [S4, S5] {
        world.mend(S1, follower);
        world.mend(follower, S1);
    }
    world.tick(S1).unwrap();
    world.tick(S1).unwrap();
    world.run_for(20).unwrap();
    assert_eq!(role(&world, S4), Role::Follower);
    world.isolate(&[S1]);

    // First the refusal reaches S4, then the vote request.
    world.mend(S4, S2);
    world.run_for(400).unwrap();
    world.mend(S2, S4);
    world.mend(S3, S4);
    if world.leader() == Some(S2) {
        write(&mut world, S2, 0);
    }
    let read = world.read(S1, 0).unwrap();
    world.run_for(20).unwrap();
    let outcome = world.clients().op(read).unwrap().outcome;
    assert!(matches!(outcome, Outcome::Done { .. }), "S1 has a lease");
    world.check_history().unwrap();
    assert_eq!(world.leader(), Some(S1), "S4 broke its promise");
}
