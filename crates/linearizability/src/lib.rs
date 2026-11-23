//! # ferrokv-linearizability
//!
//! Checks whether a recorded history of concurrent client operations is
//! linearizable: whether every operation can be placed at a single instant
//! between its call and its return so that the resulting sequential order is
//! legal for a model of the system (here, a key-value map).
//!
//! The planned algorithm (M6) is Wing and Gong's backtracking search with
//! Lowe's memoization of `(linearized set, model state)` pairs, the approach
//! Porcupine uses, plus partitioning the history by key, since operations on
//! different keys are independent in a key-value model.
//!
//! The checker is generic over the [`Model`] trait so that it can be tested
//! against tiny models (a register) before it checks the KV store.
//!
//! Status: M0 scaffold. The history types, well-formedness validation and the
//! `Model` trait exist. The search lands in M6 (see `docs/PLAN.md`).

pub mod history;
pub mod model;

pub use history::{History, HistoryError, Operation};
pub use model::Model;
