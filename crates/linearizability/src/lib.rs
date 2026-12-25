//! # ferrokv-linearizability
//!
//! Checks whether a recorded history of concurrent client operations is
//! linearizable: whether every operation can be placed at a single instant
//! between its call and its return so that the resulting sequential order is
//! legal for a model of the system (here, a key-value map).
//!
//! The algorithm is Wing and Gong's backtracking search with Lowe's
//! memoization of `(linearized set, model state)` pairs, the approach
//! Porcupine uses, plus partitioning the history by key, since operations on
//! different keys are independent in a key-value model.
//!
//! The checker is generic over the [`Model`] trait. For a key-value store use
//! the ready-made [`kv`] module:
//!
//! ```
//! use ferrokv_linearizability::kv::{self, KvInput, KvOp, KvOutput};
//! use ferrokv_linearizability::{CheckLimits, History, Operation};
//!
//! let history = History::new(vec![
//!     Operation {
//!         client_id: 1,
//!         input: KvInput::new("x", KvOp::Set("1".into())),
//!         call: 0,
//!         ret: Some((KvOutput::Ok, 10)),
//!     },
//!     // Starts after the write returned but does not see it: a stale read.
//!     Operation {
//!         client_id: 2,
//!         input: KvInput::new("x", KvOp::Get),
//!         call: 20,
//!         ret: Some((KvOutput::Value(None), 30)),
//!     },
//! ])?;
//! let report = kv::check_kv(&history, &CheckLimits::default());
//! assert!(!report.is_linearizable());
//! println!("{}", report.render(&history));
//! # Ok::<(), ferrokv_linearizability::HistoryError>(())
//! ```
//!
//! The library uses no threads, clocks or I/O, so it also builds for wasm.

pub mod history;
pub mod kv;
mod linked;
mod memo;
pub mod model;
mod search;
pub mod verdict;

pub use history::{History, HistoryError, Operation};
pub use model::Model;
pub use search::{CheckLimits, check, check_partitioned};
pub use verdict::{Counterexample, PartitionedReport, Verdict};
