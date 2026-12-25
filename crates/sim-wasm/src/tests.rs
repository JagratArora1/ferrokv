// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use ferrokv_raft::fault::Fault;

use super::*;

fn sim(seed: u64, nodes: u64, scenario: Scenario) -> Sim {
    Sim::new(seed, nodes, scenario).unwrap()
}

/// A calm cluster that has a leader.
fn led(seed: u64, nodes: u64) -> (Sim, u64) {
    let mut sim = sim(seed, nodes, Scenario::Calm);
    assert!(sim.run_for(1_000));
    let leader = sim.state().leader.unwrap();
    (sim, leader)
}

fn cut_off(sim: &mut Sim, node: u64) {
    for other in (1..=5).filter(|n| *n != node) {
        sim.partition(node, other).unwrap();
    }
}

#[test]
fn slicing_time_does_not_change_the_run() {
    for scenario in [Scenario::Calm, Scenario::Faults] {
        let mut by_time = sim(3, 5, scenario);
        for ms in [1, 16, 7, 400, 976] {
            assert!(by_time.run_for(ms));
        }
        let end = by_time.state();
        let mut by_event = sim(3, 5, scenario);
        while by_event.world().event_count() < end.events {
            assert!(by_event.step(1));
        }
        assert_eq!(by_event.state().hash, end.hash);
        assert_eq!(by_event.world().event_count(), end.events);
        assert!(!end.intervened);
    }
}

#[test]
fn killing_the_leader_gets_a_new_one_elected() {
    for seed in 0..20 {
        let (mut sim, old) = led(seed, 5);
        sim.kill(old).unwrap();
        assert!(sim.run_for(2_000));
        let state = sim.state();
        let new = state.leader.unwrap();
        assert_ne!(new, old, "seed {seed}");
        assert!(state.intervened);
        assert_eq!(state.nodes[old as usize - 1].role, "down");
        assert_eq!(state.nodes[old as usize - 1].commit, None);
        sim.restart(old).unwrap();
        assert!(sim.run_for(1_000));
        assert_eq!(sim.state().nodes[old as usize - 1].role, "follower");
    }
}

/// What the page tells visitors to try: a leader without a majority takes a
/// write but never commits it, and after healing the write is gone.
#[test]
fn a_cut_off_leader_cannot_commit() {
    for seed in 0..20 {
        let (mut sim, old) = led(seed, 5);
        cut_off(&mut sim, old);
        let value = sim.propose(old, 1).unwrap();
        assert!(sim.run_for(2_000));
        let state = sim.state();
        assert_eq!(state.cuts.len(), 8);
        assert_eq!(state.writes[0].value, value);
        assert_eq!(state.writes[0].committed, None, "seed {seed}");
        assert_ne!(state.leader, Some(old));
        sim.heal();
        assert!(sim.run_for(2_000));
        let state = sim.state();
        assert_eq!(state.writes[0].committed, None, "seed {seed}");
        assert_eq!(state.writes[0].outcome, "failed", "seed {seed}");
        assert!(state.cuts.is_empty());
    }
}

#[test]
fn a_write_to_the_leader_commits_and_one_to_a_follower_is_refused() {
    let (mut sim, leader) = led(1, 3);
    let follower = (1..=3).find(|n| *n != leader).unwrap();
    sim.propose(leader, 0).unwrap();
    sim.propose(follower, 0).unwrap();
    assert!(sim.run_for(500));
    let writes = sim.state().writes;
    assert_eq!(writes[0].outcome, "done");
    assert!(writes[0].committed.is_some());
    assert_eq!(writes[1].outcome, "failed");
    assert_eq!(writes[1].committed, None);
}

#[test]
fn requests_that_change_nothing_are_not_interventions() {
    let (mut sim, _) = led(1, 3);
    let hash = sim.state().hash;
    sim.restart(1).unwrap();
    assert_eq!(sim.kill(9), Err(SimError::UnknownNode(9)));
    assert_eq!(sim.partition(2, 2), Err(SimError::SelfLink));
    assert!(!sim.intervened());
    assert_eq!(sim.state().hash, hash);
    sim.kill(1).unwrap();
    assert!(matches!(sim.propose(1, 0), Err(SimError::World(_))));
}

#[test]
fn rejects_bad_settings() {
    assert_eq!(
        Sim::new(1, 2, Scenario::Calm).unwrap_err(),
        SimError::BadNodes(2)
    );
    assert_eq!(
        Sim::new(1, 6, Scenario::Calm).unwrap_err(),
        SimError::BadNodes(6)
    );
    assert!("chaos".parse::<Scenario>().is_err());
    for scenario in [Scenario::Calm, Scenario::Faults] {
        assert_eq!(scenario.name().parse(), Ok(scenario));
    }
}

#[test]
fn the_state_tells_a_story_and_stays_small() {
    let mut sim = sim(4, 5, Scenario::Faults);
    assert!(sim.run_for(5_000));
    let state = sim.state();
    assert!(state.log.iter().any(|e| e.text.contains("became leader")));
    assert!(state.log.iter().any(|e| e.text.contains("crashed")));
    assert!(state.log.windows(2).all(|w| w[0].seq < w[1].seq));
    let json = serde_json::to_string(&state).unwrap();
    assert!(json.contains(r#""seed":"4""#));
    assert!(json.len() < 64 * 1024, "{} bytes", json.len());
}

/// The panel must be able to turn red: a core that votes twice per term
/// elects two leaders, and the state says so and stands still.
#[test]
fn a_broken_invariant_reaches_the_state() {
    let found = (0..300).find_map(|seed| {
        let mut config = Scenario::Faults.config(5);
        config.checks.votes = false;
        let world = World::with_node_setup(seed, config, |n| {
            n.inject_fault(Fault::GrantTwoVotesPerTerm);
        })
        .unwrap();
        let mut sim = Sim::with_world(seed, Scenario::Faults, world);
        (!sim.run_for(3_000)).then_some(sim)
    });
    let mut sim = found.unwrap();
    let state = sim.state();
    assert_eq!(state.violation.unwrap().kind, "ElectionSafety");
    assert!(!sim.step(1));
    assert_eq!(sim.state().events, state.events);
}
