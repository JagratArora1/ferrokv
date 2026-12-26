//! # ferrokv-server
//!
//! One ferrokv node. It accepts Redis clients over RESP, applies commands to an
//! in-memory key-value state machine with TTLs, and (from M5) replicates every
//! write through the Raft core in `ferrokv-raft` over TCP to its peers.
//!
//! The binary in `src/main.rs` is a thin wrapper; everything testable lives in
//! this library so integration tests can start a node in-process.
//!
//! A request flows through these modules:
//!
//! 1. [`codec`] turns bytes into argument lists ([`resp`] holds the frame
//!    types, shared with clients).
//! 2. [`command`] parses arguments into typed commands with Redis's error
//!    texts.
//! 3. `connection` answers local commands itself and hands reads and writes,
//!    in batches, to a [`backend::Backend`].
//! 4. [`cluster::RaftBackend`] replicates writes through Raft, confirms reads
//!    with the leader, and applies both to a [`kv::KvStore`].
//!    [`backend::MemoryBackend`] applies them directly, for tests and
//!    benchmarks.

pub mod auth;
pub mod backend;
pub mod cluster;
pub mod codec;
pub mod command;
pub mod config;
mod connection;
mod inline;
pub mod kv;
mod number;
pub mod peer;
pub mod resp;
pub mod server;
mod session;
