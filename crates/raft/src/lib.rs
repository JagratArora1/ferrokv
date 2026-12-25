//! # ferrokv-raft
//!
//! A from-scratch implementation of the Raft consensus algorithm, written as a
//! pure, deterministic state machine ("sans-I/O").
//!
//! The core never touches the network, the disk or the wall clock. A driver
//! feeds it inputs (peer messages, client proposals and logical clock ticks)
//! and receives outputs (messages to send, entries and hard state to persist,
//! and committed entries to apply). The same core runs inside the real server
//! (`ferrokv-server`) and inside the deterministic simulator (`ferrokv-sim`),
//! which is what makes seeded, reproducible simulation testing possible.
//!
//! References: the extended Raft paper (Ongaro and Ousterhout, "In Search of
//! an Understandable Consensus Algorithm") and Diego Ongaro's PhD thesis
//! ("Consensus: Bridging Theory and Practice"). Section numbers in comments
//! refer to those documents.
//!
//! Status: M0 scaffold. Only the identifier types and the randomized election
//! timeout exist so far. Leader election lands in M2 and log replication in M3
//! (see `docs/PLAN.md`).

pub mod error;
pub mod message;
pub mod node;
pub mod rng;
pub mod timer;
pub mod types;

pub use error::ConfigError;
pub use message::{
    AppendResult, ConfChange, DurableState, Entry, EntryPayload, Envelope, HardState, Membership,
    Message, Snapshot, SnapshotMeta,
};
pub use node::{
    AcceptedProposal, Config, DropReason, Input, ProposalId, RaftNode, ReadId, ReadState, Ready,
    Role, Status,
};
pub use rng::{DeterministicRng, rng_from_seed};
pub use timer::ElectionTimeout;
pub use types::{LogIndex, NodeId, Term};
