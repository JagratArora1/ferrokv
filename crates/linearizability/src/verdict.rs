//! What the checker concludes, and how to print it.

use std::collections::BTreeMap;
use std::fmt::{Debug, Write as _};

use crate::history::{History, Operation};

/// Placed operations printed before the older ones are elided.
const SHOWN_PLACED: usize = 20;
/// Entries printed from each of the other lists.
const SHOWN_OTHERS: usize = 20;

/// The result of checking one history.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "a history that was not proven linearizable is a failure"]
pub enum Verdict<S> {
    /// A legal order exists.
    Linearizable {
        /// Such an order, as indices into the history. Operations with unknown
        /// outcomes appear only if they had to take effect.
        order: Vec<usize>,
    },
    /// No legal order exists: the system broke linearizability.
    NotLinearizable(Counterexample<S>),
    /// The search ran out of its budget. This proves nothing either way and
    /// must not be treated as a pass.
    GaveUp {
        /// Steps taken.
        steps: u64,
    },
}

impl<S> Verdict<S> {
    /// Whether the history was *proven* linearizable; `false` if the checker
    /// gave up.
    #[must_use]
    pub fn is_linearizable(&self) -> bool {
        matches!(self, Self::Linearizable { .. })
    }

    /// The counterexample, if the history is not linearizable.
    #[must_use]
    pub fn counterexample(&self) -> Option<&Counterexample<S>> {
        match self {
            Self::NotLinearizable(counterexample) => Some(counterexample),
            _ => None,
        }
    }

    /// Describes the verdict in plain text. `history` must be the one checked.
    #[must_use]
    pub fn render<I: Debug, O: Debug>(&self, history: &History<I, O>) -> String
    where
        S: Debug,
    {
        match self {
            Self::Linearizable { order } => {
                format!("linearizable ({} operations placed)\n", order.len())
            }
            Self::NotLinearizable(counterexample) => counterexample.render(history),
            Self::GaveUp { steps } => {
                format!("UNDECIDED: gave up after {steps} search steps; this is not a pass\n")
            }
        }
    }
}

/// Why a history is not linearizable: the furthest any order got.
///
/// All operation numbers are indices into the checked history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Counterexample<S> {
    /// The longest legal order found (by operations with known outcomes).
    pub linearized: Vec<usize>,
    /// The model state after it.
    pub state: S,
    /// Operations that real time allows next, none of whose outputs is
    /// possible in `state`.
    pub blocked: Vec<usize>,
    /// Operations with known outcomes that cannot come next, because an
    /// operation in `blocked` finished before they started.
    pub unreached: Vec<usize>,
}

impl<S: Debug> Counterexample<S> {
    /// Prints the counterexample as text. `history` must be the one checked.
    #[must_use]
    pub fn render<I: Debug, O: Debug>(&self, history: &History<I, O>) -> String {
        let ops = history.operations();
        let mut out = String::from("NOT LINEARIZABLE\n");
        // Writing to a String cannot fail.
        let _ = writeln!(
            out,
            "longest legal order ({} operations):",
            self.linearized.len()
        );
        let hidden = self.linearized.len().saturating_sub(SHOWN_PLACED);
        if hidden > 0 {
            let _ = writeln!(out, "  ... {hidden} earlier operations");
        }
        for (position, &index) in self.linearized.iter().enumerate().skip(hidden) {
            let _ = writeln!(out, "  {:>4}. {}", position + 1, line(ops, index));
        }
        let _ = writeln!(out, "state after it: {:?}", self.state);
        let _ = writeln!(out, "none of these can come next:");
        list(&mut out, ops, &self.blocked);
        if !self.unreached.is_empty() {
            let _ = writeln!(out, "not reached ({} operations):", self.unreached.len());
            list(&mut out, ops, &self.unreached);
        }
        out
    }
}

fn list<I: Debug, O: Debug>(out: &mut String, ops: &[Operation<I, O>], indices: &[usize]) {
    for &index in indices.iter().take(SHOWN_OTHERS) {
        let _ = writeln!(out, "        {}", line(ops, index));
    }
    if indices.len() > SHOWN_OTHERS {
        let _ = writeln!(out, "        ... {} more", indices.len() - SHOWN_OTHERS);
    }
}

fn line<I: Debug, O: Debug>(ops: &[Operation<I, O>], index: usize) -> String {
    let Some(op) = ops.get(index) else {
        return format!("#{index} (not in this history)");
    };
    let (client, input, call) = (op.client_id, &op.input, op.call);
    match &op.ret {
        Some((output, ret)) => {
            format!("#{index} client {client} [{call}, {ret}] {input:?} -> {output:?}")
        }
        None => format!("#{index} client {client} [{call}, ?] {input:?} -> unknown"),
    }
}

/// The verdict for each independent part (key) of a history.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "a history that was not proven linearizable is a failure"]
pub struct PartitionedReport<K, S> {
    /// One verdict per key.
    pub verdicts: BTreeMap<K, Verdict<S>>,
}

impl<K, S> PartitionedReport<K, S> {
    /// Whether *every* key was proven linearizable; `false` if any check gave
    /// up.
    #[must_use]
    pub fn is_linearizable(&self) -> bool {
        self.verdicts.values().all(Verdict::is_linearizable)
    }

    /// Keys that broke linearizability, in key order.
    pub fn violations(&self) -> impl Iterator<Item = (&K, &Counterexample<S>)> {
        self.verdicts
            .iter()
            .filter_map(|(key, verdict)| Some((key, verdict.counterexample()?)))
    }

    /// Keys the checker could not decide within its limits, in key order.
    pub fn undecided(&self) -> impl Iterator<Item = &K> {
        self.verdicts
            .iter()
            .filter(|(_, verdict)| matches!(verdict, Verdict::GaveUp { .. }))
            .map(|(key, _)| key)
    }

    /// A summary line, then the details of every key that did not pass.
    #[must_use]
    pub fn render<I: Debug, O: Debug>(&self, history: &History<I, O>) -> String
    where
        K: Debug,
        S: Debug,
    {
        let (total, bad) = (self.verdicts.len(), self.violations().count());
        let undecided = self.undecided().count();
        let mut out = if bad > 0 {
            format!("NOT LINEARIZABLE: {bad} of {total} keys violated, {undecided} undecided\n")
        } else if undecided > 0 {
            format!("UNDECIDED: gave up on {undecided} of {total} keys; this is not a pass\n")
        } else {
            format!(
                "linearizable: {} operations on {total} keys\n",
                history.len()
            )
        };
        for (key, verdict) in &self.verdicts {
            if !verdict.is_linearizable() {
                let _ = write!(out, "\nkey {key:?}: {}", verdict.render(history));
            }
        }
        out
    }
}
