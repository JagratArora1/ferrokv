//! Helpers for scripted scenarios, in which every clock is stopped and the
//! test ticks one node at a time. That decides who campaigns.

// Each test binary uses its own subset.
#![allow(dead_code)]

use ferrokv_raft::{NodeId, Role, Term};
use ferrokv_sim::{Violation, World};

const FOREVER_MS: u64 = 1_000_000_000;

/// Stops every clock for good.
pub fn stop_clocks(world: &mut World) {
    for id in world.node_ids() {
        world.pause_clock(id, FOREVER_MS);
    }
}

/// Ticks only `node` until it leads. Returns within a millisecond of that,
/// before its first message can arrive anywhere: the shortest fsync and the
/// shortest delay take 1 ms each.
pub fn elect(world: &mut World, node: NodeId) -> Result<Term, Violation> {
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

/// Ticks only `node` until it has `role`, and returns within a millisecond of
/// that.
pub fn tick_until(world: &mut World, node: NodeId, role: Role) {
    for _ in 0..500 {
        world.tick(node).unwrap();
        for _ in 0..10 {
            if world.node(node).unwrap().status.unwrap().role == role {
                return;
            }
            world.run_for(1).unwrap();
        }
    }
    panic!("{node} never became {role:?}");
}

/// Restarting makes a node forget that it heard from a leader, so it votes
/// without waiting for a timeout (thesis §4.2.3), unless leases are on.
pub fn forget_leader(world: &mut World, node: NodeId) {
    world.kill(node).unwrap();
    world.restart(node).unwrap();
}
