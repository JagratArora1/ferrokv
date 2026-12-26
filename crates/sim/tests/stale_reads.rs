//! Scripted attempts to get a stale read out of a deposed leader (thesis
//! §6.4). Each deposes S1 without telling it, writes through S2, and then
//! reads from S1.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

mod common;

use common::{elect, forget_leader, stop_clocks};
use ferrokv_raft::fault::Fault;
use ferrokv_raft::{NodeId, RaftNode, Role};
use ferrokv_sim::{ClientOutput, OpId, Outcome, ScenarioConfig, ViolationKind, World};

const S1: NodeId = NodeId(1);
const S2: NodeId = NodeId(2);
const S3: NodeId = NodeId(3);
const S4: NodeId = NodeId(4);
const S5: NodeId = NodeId(5);
const KEY: u64 = 0;

fn outcome(world: &World, op: OpId) -> Outcome {
    world.clients().op(op).unwrap().outcome
}

fn value_read(world: &World, op: OpId) -> Option<u64> {
    match outcome(world, op) {
        Outcome::Done {
            output: ClientOutput::Value(value),
            ..
        } => value,
        other => panic!("the read did not succeed: {other:?}"),
    }
}

fn write(world: &mut World, node: NodeId) -> OpId {
    let op = world.propose(node, KEY).unwrap();
    world.run_for(100).unwrap();
    let done = matches!(outcome(world, op), Outcome::Done { .. });
    assert!(done, "the write through {node} must succeed");
    op
}

/// S1 leads with stopped clocks everywhere, one write is committed,
/// and a read has been served.
fn led_by_s1(lease_ticks: Option<u64>) -> (World, OpId) {
    let mut config = ScenarioConfig::quiet(3);
    config.lease_ticks = lease_ticks;
    let mut world = World::new(5, config).unwrap();
    stop_clocks(&mut world);
    elect(&mut world, S1).unwrap();
    world.run_for(100).unwrap();
    let op = write(&mut world, S1);
    // Confirms a heartbeat round, which starts the lease if there is one.
    let read = world.read(S1, KEY).unwrap();
    world.run_for(100).unwrap();
    assert_eq!(value_read(&world, read), Some(op.0));
    (world, op)
}

/// Acknowledgements of a heartbeat round are still on their way when a new
/// leader takes over. They confirm the read that started the round, but not
/// one that arrives later, even though the round is still open.
#[test]
fn a_read_must_not_join_a_round_already_under_way() {
    let (mut world, old) = led_by_s1(None);
    for follower in [S2, S3] {
        world.slow_down(follower, S1, 20_000);
    }
    let early = world.read(S1, KEY).unwrap();
    world.run_for(100).unwrap();
    assert_eq!(outcome(&world, early), Outcome::Pending);

    // S1 is silenced but still hears the slow acknowledgements.
    world.cut(S1, S2);
    world.cut(S1, S3);
    forget_leader(&mut world, S3);
    elect(&mut world, S2).unwrap();
    write(&mut world, S2);

    let late = world.read(S1, KEY).unwrap();
    world.run_for(30_000).unwrap();
    // The first read was called before the second write, so the old value is
    // a correct answer for it.
    assert_eq!(value_read(&world, early), Some(old.0));
    assert!(!matches!(outcome(&world, late), Outcome::Done { .. }));
    world.check_history().unwrap();
}

/// With leases on, a voter keeps its promise not to elect anyone else for an
/// election timeout, even if it restarts in between.
#[test]
fn a_restarted_voter_keeps_its_lease_promise() {
    let (mut world, _) = led_by_s1(Some(9));
    world.isolate(&[S1]);
    forget_leader(&mut world, S3);
    for _ in 0..100 {
        world.tick(S2).unwrap();
        world.run_for(10).unwrap();
        assert_eq!(world.leader(), Some(S1), "S3 broke its promise");
    }
    // The promise ends after an election timeout on S3's own clock.
    for _ in 0..10 {
        world.tick(S3).unwrap();
    }
    elect(&mut world, S2).unwrap();
}

/// A lease counts from when its heartbeat round was sent. If S1 dated it from
/// the slow acknowledgements instead, it would outlast the voters' promise.
#[test]
fn slow_acknowledgements_do_not_stretch_the_lease() {
    const LEASE: u64 = 3;
    let (mut world, _) = led_by_s1(Some(LEASE));
    // Let the lease run out, then renew it with slow acknowledgements.
    world.isolate(&[S1]);
    for _ in 0..LEASE {
        world.tick(S1).unwrap();
    }
    world.run_for(20).unwrap();
    world.heal();
    for follower in [S2, S3] {
        world.slow_down(follower, S1, 20_000);
    }
    let early = world.read(S1, KEY).unwrap();
    world.run_for(100).unwrap();
    assert_eq!(outcome(&world, early), Outcome::Pending);
    world.cut(S1, S2);
    world.cut(S1, S3);
    for _ in 0..LEASE {
        world.tick(S1).unwrap();
    }

    for _ in 0..10 {
        world.tick(S3).unwrap();
    }
    elect(&mut world, S2).unwrap();
    write(&mut world, S2);
    // The acknowledgements arrive, in the order they were sent, before any
    // news of S2.
    while outcome(&world, early) == Outcome::Pending {
        world.run_for(1).unwrap();
    }
    let status = world.node(S1).unwrap().status.unwrap();
    assert_eq!(status.role, Role::Leader);
    let late = world.read(S1, KEY).unwrap();
    world.run_for(1_000).unwrap();
    assert!(!matches!(outcome(&world, late), Outcome::Done { .. }));
    world.check_history().unwrap();
}

/// Leases trust clocks. Here S1's clock stands still while the others count
/// out an election timeout: S1 believes in its lease and returns a value that
/// was overwritten long ago. This is why leases are off by default.
#[test]
fn clock_drift_beyond_the_bound_makes_lease_reads_stale() {
    let (mut world, old) = led_by_s1(Some(9));
    world.isolate(&[S1]);
    for _ in 0..10 {
        world.tick(S3).unwrap();
    }
    elect(&mut world, S2).unwrap();
    let new = write(&mut world, S2);
    assert_ne!(old, new);

    let read = world.read(S1, KEY).unwrap();
    assert_eq!(value_read(&world, read), Some(old.0));
    let violation = world.check_history().unwrap_err();
    assert_eq!(violation.kind, ViolationKind::Linearizability);
    println!("{violation}");
}

/// The same schedule without leases: S1 has to ask, gets no answer, and the
/// read is not served.
#[test]
fn read_index_survives_the_same_clock_drift() {
    let (mut world, _) = led_by_s1(None);
    world.isolate(&[S1]);
    for _ in 0..10 {
        world.tick(S3).unwrap();
    }
    elect(&mut world, S2).unwrap();
    write(&mut world, S2);
    let read = world.read(S1, KEY).unwrap();
    world.run_for(1_000).unwrap();
    assert!(!matches!(outcome(&world, read), Outcome::Done { .. }));
    world.check_history().unwrap();
}

/// S1 is deposed without noticing, and S5 still follows it. S5 is asked for a
/// value that S2 has overwritten; returns the read.
fn read_at_a_follower_of_a_deposed_leader(bug: fn(&mut RaftNode)) -> (World, OpId) {
    let config = ScenarioConfig::quiet(5).with_follower_reads();
    let mut world = World::with_node_setup(5, config, bug).unwrap();
    stop_clocks(&mut world);
    elect(&mut world, S1).unwrap();
    world.run_for(100).unwrap();
    let old = write(&mut world, S1);
    // A heartbeat tells S5 that the write has committed.
    for _ in 0..2 {
        world.tick(S1).unwrap();
    }
    world.run_for(100).unwrap();
    let read = world.read(S5, KEY).unwrap();
    world.run_for(100).unwrap();
    assert_eq!(value_read(&world, read), Some(old.0), "S5 serves reads");

    world.isolate(&[S1, S5]);
    for id in [S3, S4] {
        forget_leader(&mut world, id);
    }
    elect(&mut world, S2).unwrap();
    write(&mut world, S2);
    let read = world.read(S5, KEY).unwrap();
    world.run_for(1_000).unwrap();
    (world, read)
}

#[test]
fn a_deposed_leader_confirms_no_reads_for_its_followers() {
    let (mut world, read) = read_at_a_follower_of_a_deposed_leader(|_| {});
    assert!(!matches!(outcome(&world, read), Outcome::Done { .. }));
    world.check_history().unwrap();
}

#[test]
fn a_leader_that_confirms_follower_reads_alone_is_caught() {
    let bug = |n: &mut RaftNode| n.inject_fault(Fault::ReadWithoutQuorum);
    let (mut world, read) = read_at_a_follower_of_a_deposed_leader(bug);
    assert!(matches!(outcome(&world, read), Outcome::Done { .. }));
    let violation = world.check_history().unwrap_err();
    assert_eq!(violation.kind, ViolationKind::Linearizability);
}
