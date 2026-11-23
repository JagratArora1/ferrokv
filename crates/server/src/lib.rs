//! # ferrokv-server
//!
//! One ferrokv node. It accepts Redis clients over RESP, applies commands to an
//! in-memory key-value state machine with TTLs, and (from M5) replicates every
//! write through the Raft core in `ferrokv-raft` over TCP to its peers.
//!
//! The binary in `src/main.rs` is a thin wrapper; everything testable lives in
//! this library so integration tests can start a node in-process.
//!
//! Status: M0 scaffold. The RESP frame parser and encoder, the CLI config and
//! the peer payload codec exist. The TCP server, command execution and TTLs
//! land in M1 (see `docs/PLAN.md`).

pub mod config;
pub mod peer;
pub mod resp;
