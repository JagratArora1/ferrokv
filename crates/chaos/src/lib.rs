//! # ferrokv-chaos
//!
//! A chaos harness for real processes. It starts N `ferrokv-server` processes
//! and routes every directed peer link through an in-process TCP proxy, so it
//! can cut, delay or heal any link without Docker or iptables; that keeps it
//! working on Windows. It kills (hard-terminates) and restarts nodes on a
//! seeded schedule while concurrent clients record what they see, then checks
//! the recorded history for linearizability.
//!
//! | Module | What it holds |
//! |---|---|
//! | [`links`] | which directed links pass, drop or delay traffic |
//! | [`proxy`] | the TCP proxy mesh that obeys the link table |
//! | [`process`] | one node process: start, kill, restart, logs |
//! | [`ports`], [`server_bin`] | loopback ports and the node binary |
//! | [`client`], [`status`] | a small RESP client; `RAFT.STATUS` |
//! | [`cluster`] | nodes and proxies together; also used by the dashboard |
//! | [`schedule`] | seeded fault schedules |
//! | [`record`], [`workload`] | operations, outcomes and the clients |
//! | [`check`] | per-key histories, the key model and the verdict |
//! | [`report`], [`runner`] | the run and the files it leaves |
//!
//! The `ferrokv-chaos` binary is a thin wrapper around
//! [`runner::run`].

pub mod check;
pub mod client;
pub mod cluster;
pub mod links;
pub mod ports;
pub mod process;
pub mod proxy;
pub mod record;
pub mod report;
pub mod runner;
pub mod schedule;
pub mod server_bin;
pub mod status;
pub mod workload;

pub use cluster::ChaosCluster;
pub use links::LinkTable;
