//! # ferrokv-storage
//!
//! Durable storage for the Raft log: a segmented write-ahead log (WAL) with
//! per-record checksums, `fsync` and crash recovery, plus snapshot files used
//! for log compaction.
//!
//! The Raft core (`ferrokv-raft`) never calls into this crate. The server's
//! driver takes the entries and hard state the core asks it to persist, writes
//! them here, waits for `fsync`, and only then sends the messages that depend
//! on them.
//!
//! Status: M0 scaffold. Only WAL segment file naming exists. The WAL itself
//! lands in M4 and snapshots in M7 (see `docs/PLAN.md`).

pub mod segment;

pub use segment::{SegmentName, SegmentNameError};
