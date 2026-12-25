//! # ferrokv-sim-wasm
//!
//! The simulator behind the project site's `/sim` page. [`Sim`] wraps
//! `ferrokv_sim::World` with the few calls a visitor needs and a JSON view of
//! the cluster ([`state`]); [`bindings`](self) exports it to JavaScript when
//! the target is WebAssembly. It adds no behaviour of its own, so an
//! untouched run replays natively from its seed:
//!
//! `FERROKV_SIM_SEED=<seed> cargo run -p ferrokv-sim-wasm --example replay`

pub mod state;

#[cfg(target_arch = "wasm32")]
mod bindings;

use std::collections::VecDeque;
use std::str::FromStr;

use ferrokv_raft::NodeId;
use ferrokv_sim::{OpId, ScenarioConfig, World, WorldError};
use thiserror::Error;

use crate::state::Notable;

/// Cluster sizes the page offers.
pub const NODES: std::ops::RangeInclusive<u64> = 3..=5;

/// How many notable events and visitor writes [`Sim`] remembers.
const REMEMBERED: usize = 40;

/// Trace events the world keeps; more than one virtual millisecond produces,
/// so that no notable event is missed. Does not influence the run.
const TRACE_LEN: usize = 512;

/// A request that makes no sense. Broken invariants are not errors here: they
/// are part of the state.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SimError {
    /// Unsupported cluster size.
    #[error("the simulator runs 3 to 5 nodes, got {0}")]
    BadNodes(u64),
    /// Not a scenario name.
    #[error("unknown scenario {0:?}, expected \"calm\" or \"faults\"")]
    UnknownScenario(String),
    /// No node has this id.
    #[error("there is no node {0}")]
    UnknownNode(u64),
    /// A link needs two different ends.
    #[error("a node has no link to itself")]
    SelfLink,
    /// The world refused.
    #[error(transparent)]
    World(#[from] WorldError),
}

/// What happens in a run without a visitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scenario {
    /// Two clients write; nothing fails on its own.
    Calm,
    /// The simulator tests' replication scenario: crashes, partitions, clock
    /// pauses, and lost, late and duplicated messages, all drawn from the
    /// seed. They go on for as long as the run does.
    Faults,
}

impl Scenario {
    /// The simulator settings for a cluster of `nodes`.
    #[must_use]
    pub fn config(self, nodes: u64) -> ScenarioConfig {
        let mut config = match self {
            Self::Calm => {
                let mut config = ScenarioConfig::quiet(nodes);
                // Slow enough to watch messages travel, still well below the
                // election timeout of 100 to 200 ms.
                config.network.min_delay_ms = 5;
                config.network.max_delay_ms = 15;
                config.heartbeat_ticks = 3;
                config.clients.count = 2;
                config.clients.keys = 3;
                config.clients.max_think_ms = 200;
                config
            }
            Self::Faults => ScenarioConfig::replication(nodes),
        };
        config.trace_len = TRACE_LEN;
        config
    }

    /// Its name in URLs and on the command line.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Calm => "calm",
            Self::Faults => "faults",
        }
    }
}

impl FromStr for Scenario {
    type Err = SimError;

    fn from_str(name: &str) -> Result<Self, SimError> {
        match name {
            "calm" => Ok(Self::Calm),
            "faults" => Ok(Self::Faults),
            other => Err(SimError::UnknownScenario(other.to_owned())),
        }
    }
}

/// One run that a visitor watches and may interfere with.
#[derive(Debug)]
pub struct Sim {
    seed: u64,
    scenario: Scenario,
    world: World,
    intervened: bool,
    /// The visitor's writes, oldest first.
    writes: VecDeque<OpId>,
    notable: VecDeque<Notable>,
    /// Every trace event before this one has been looked at.
    seen: u64,
}

impl Sim {
    /// Starts the run of `seed`.
    ///
    /// # Errors
    ///
    /// Returns an error for an unsupported cluster size.
    pub fn new(seed: u64, nodes: u64, scenario: Scenario) -> Result<Self, SimError> {
        if !NODES.contains(&nodes) {
            return Err(SimError::BadNodes(nodes));
        }
        let world = World::new(seed, scenario.config(nodes))?;
        Ok(Self::with_world(seed, scenario, world))
    }

    fn with_world(seed: u64, scenario: Scenario, world: World) -> Self {
        let mut sim = Self {
            seed,
            scenario,
            world,
            intervened: false,
            writes: VecDeque::new(),
            notable: VecDeque::new(),
            seen: 0,
        };
        sim.look();
        sim
    }

    /// Handles the next `n` simulator events. Returns `false` once an
    /// invariant is broken; the run then stands still.
    pub fn step(&mut self, n: u32) -> bool {
        for _ in 0..n {
            // The world keeps the violation, and the state shows it.
            let going = matches!(self.world.step(), Ok(true));
            self.look();
            if !going {
                return false;
            }
        }
        true
    }

    /// Runs for `ms` virtual milliseconds. Returns `false` like
    /// [`Sim::step`].
    pub fn run_for(&mut self, ms: u32) -> bool {
        for _ in 0..ms {
            let going = self.world.run_for(1).is_ok();
            self.look();
            if !going {
                return false;
            }
        }
        true
    }

    /// Crashes a node: it loses everything it had not fsynced. Does nothing
    /// if it is down.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node.
    pub fn kill(&mut self, node: u64) -> Result<(), SimError> {
        let id = self.known(node)?;
        if self.is_up(id) {
            self.intervened = true;
            // A violation is kept by the world and shown in the state.
            let _ = self.world.kill(id);
            self.look();
        }
        Ok(())
    }

    /// Starts a node from its simulated disk. Does nothing if it is up.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such node or it cannot start.
    pub fn restart(&mut self, node: u64) -> Result<(), SimError> {
        let id = self.known(node)?;
        if !self.is_up(id) {
            self.intervened = true;
            let result = self.world.restart(id);
            self.look();
            result?;
        }
        Ok(())
    }

    /// Cuts the link between two nodes, in both directions.
    ///
    /// # Errors
    ///
    /// Returns an error if either node does not exist or both are the same.
    pub fn partition(&mut self, a: u64, b: u64) -> Result<(), SimError> {
        let (a, b) = (self.known(a)?, self.known(b)?);
        if a == b {
            return Err(SimError::SelfLink);
        }
        self.intervened = true;
        self.world.partition(a, b);
        self.look();
        Ok(())
    }

    /// Restores every link.
    pub fn heal(&mut self) {
        self.intervened = true;
        self.world.heal();
        self.look();
    }

    /// Sends a write of a new, unique value to `node`, whatever its role.
    /// Returns the operation id, which is also the value.
    ///
    /// # Errors
    ///
    /// Returns an error if the node does not exist or is down.
    pub fn propose(&mut self, node: u64, key: u64) -> Result<u64, SimError> {
        let id = self.known(node)?;
        if !self.is_up(id) {
            return Err(WorldError::NotRunning(id).into());
        }
        self.intervened = true;
        let result = self.world.propose(id, key);
        self.look();
        let op = result?;
        if self.writes.len() == REMEMBERED {
            self.writes.pop_front();
        }
        self.writes.push_back(op);
        Ok(op.0)
    }

    /// The seed.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The scenario.
    #[must_use]
    pub fn scenario(&self) -> Scenario {
        self.scenario
    }

    /// Whether the visitor changed anything, so that the seed alone no longer
    /// reproduces the run.
    #[must_use]
    pub fn intervened(&self) -> bool {
        self.intervened
    }

    /// The simulated cluster.
    #[must_use]
    pub fn world(&self) -> &World {
        &self.world
    }

    fn known(&self, node: u64) -> Result<NodeId, SimError> {
        match self.world.node(NodeId(node)) {
            Some(view) => Ok(view.id),
            None => Err(SimError::UnknownNode(node)),
        }
    }

    fn is_up(&self, id: NodeId) -> bool {
        self.world.node(id).is_some_and(|n| n.status.is_some())
    }

    /// Remembers what is worth telling about the events since the last look.
    fn look(&mut self) {
        let count = self.world.event_count();
        if count == self.seen {
            return;
        }
        for event in self.world.recent_events().filter(|e| e.seq >= self.seen) {
            Notable::add(&mut self.notable, event);
        }
        while self.notable.len() > REMEMBERED {
            self.notable.pop_front();
        }
        self.seen = count;
    }
}

#[cfg(test)]
mod tests;
