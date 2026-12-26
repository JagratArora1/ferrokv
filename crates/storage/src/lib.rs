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
//! [`Storage`] is the entry point. On disk, a data directory holds:
//!
//! | Path | Contents |
//! |---|---|
//! | `LOCK` | locked while a process uses the directory |
//! | `hardstate` | current term and vote, replaced atomically |
//! | `wal/<first index>.wal` | log segments: a header, then checksummed records |
//! | `snapshots/<index>-<term>.snap` | the latest snapshot |
//!
//! The file formats are described in `record.rs`, `header.rs`,
//! `hard_state.rs` and `snapshot.rs`; how damage is told from a torn write in
//! `recovery.rs`; what fsync means on each platform in `disk.rs`.

mod disk;
mod error;
mod format1;
mod hard_state;
mod header;
mod layout;
mod record;
mod recovery;
pub mod segment;
mod snapshot;
mod storage;
mod terms;

pub use error::{Result, StorageError};
pub use segment::{SegmentName, SegmentNameError};
pub use snapshot::{SnapshotWriter, WrittenSnapshot};
pub use storage::{Options, Storage};
