//! # ferrokv-chaos
//!
//! A chaos harness for real processes. It starts N `ferrokv-server` processes
//! and routes every peer link through an in-process TCP proxy, so it can cut,
//! delay or heal any link without Docker or iptables; that keeps it working on
//! Windows. It kills (hard-terminates) and restarts nodes, runs client
//! workloads, records their history, and checks it for linearizability.
//!
//! Status: M0 scaffold. Only the link table that decides which proxied links
//! carry traffic exists. The proxy and process control land in M9 (see
//! `docs/PLAN.md`).

pub mod links;

pub use links::LinkTable;
