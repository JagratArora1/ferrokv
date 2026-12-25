//! # ferrokv-sim
//!
//! A deterministic simulator for the Raft core. One seed fixes everything: the
//! fake network's drops, delays and reordering, partitions, node crashes and
//! restarts, client operations, and every node's election timeouts. After each
//! step the simulator checks Raft's safety properties (election safety, log
//! matching, leader completeness and state machine safety). A failing run
//! prints its seed, and setting `FERROKV_SIM_SEED` to that seed replays it
//! exactly.
//!
//! How a run works:
//! - [`World`] holds the nodes, their disks, the network, the clients and the
//!   virtual clock. [`World::step`] handles one event and checks every
//!   invariant it could have broken ([`invariants`]).
//! - [`ScenarioConfig`] says which faults and features are on.
//! - [`run_scenario`] runs one seed to a verdict: faults, then a healed
//!   cluster that must make progress. [`run_seeds`] does that for many seeds.
//!
//! The library uses no threads, no OS randomness and no wall clock, and never
//! iterates a hash map, so it also runs the same way as WebAssembly (M12).

pub mod clients;
pub mod clock;
pub mod config;
pub mod disk;
pub mod driver;
pub mod invariants;
pub mod machine;
pub mod network;
pub mod queue;
pub mod rng;
pub mod scenario;
pub mod seeds;
pub mod trace;
pub mod world;

pub use clients::{ClientInput, ClientOutput, OpId, Outcome};
pub use clock::SimClock;
pub use config::ScenarioConfig;
pub use invariants::{Checker, Violation, ViolationKind};
pub use scenario::{RunReport, run_scenario};
pub use seeds::{SeedError, SeedPlan, SimFailure, run_seeds};
pub use world::{NodeView, World, WorldError};
