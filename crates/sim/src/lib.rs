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
//! Status: M0 scaffold. The seed plan, the seed runner and the virtual clock
//! exist. The simulated network, nodes and invariant checks land in M2–M4
//! (see `docs/PLAN.md`).

pub mod clock;
pub mod seeds;

pub use clock::SimClock;
pub use seeds::{SeedError, SeedPlan, SimFailure, run_seeds};
