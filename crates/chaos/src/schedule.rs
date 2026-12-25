//! Seeded fault schedules.
//!
//! A schedule is a list of episodes: a fault is injected, held for a while,
//! then repaired. The same seed always gives the same schedule. A run is still
//! not reproducible bit for bit, because the operating system schedules the
//! processes and because "the leader" is whoever leads at that moment.

use std::fmt;
use std::time::Duration;

use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::Serialize;

/// Calm before each episode, so the cluster also makes progress, in ms.
const CALM_MS: std::ops::Range<u64> = 1_000..3_000;
/// How long a fault is held, in ms. Several election timeouts.
const HOLD_MS: std::ops::Range<u64> = 1_500..5_000;
/// Added one-way delay of a slow node, in ms.
const SLOW_MS: std::ops::Range<u64> = 20..200;

/// Something that goes wrong. Nodes are indexes `0..n`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fault {
    /// Kill whichever node leads when the episode starts.
    KillLeader,
    /// Kill these nodes at once; all of them is a full power loss.
    Kill {
        /// The nodes.
        nodes: Vec<usize>,
    },
    /// Cut the current leader off in both directions.
    IsolateLeader,
    /// Split the cluster in two.
    Partition {
        /// The smaller side.
        minority: Vec<usize>,
    },
    /// Cut one direction of one link.
    OneWay {
        /// The sender that is no longer heard.
        from: usize,
        /// The node that no longer hears it.
        to: usize,
    },
    /// The current leader can send but hears nobody.
    DeafLeader,
    /// Delay all of one node's peer traffic.
    Slow {
        /// The node.
        node: usize,
        /// Added delay each way.
        delay_ms: u64,
    },
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KillLeader => write!(f, "kill the leader"),
            Self::Kill { nodes } => write!(f, "kill {}", names(nodes)),
            Self::IsolateLeader => write!(f, "isolate the leader"),
            Self::Partition { minority } => write!(f, "cut {} off from the rest", names(minority)),
            Self::OneWay { from, to } => {
                write!(f, "cut {} -> {}", names(&[*from]), names(&[*to]))
            }
            Self::DeafLeader => write!(f, "cut all links into the leader"),
            Self::Slow { node, delay_ms } => {
                write!(f, "delay {} by {delay_ms} ms each way", names(&[*node]))
            }
        }
    }
}

/// Node indexes as the ids people see: `n1, n3`.
fn names(nodes: &[usize]) -> String {
    let names: Vec<String> = nodes.iter().map(|node| format!("n{}", node + 1)).collect();
    names.join(", ")
}

/// One fault and when it starts and is repaired, from the start of the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Episode {
    /// Injection time.
    pub start_ms: u64,
    /// Repair time.
    pub end_ms: u64,
    /// The fault.
    pub fault: Fault,
}

/// Generates the episodes for a run of `duration` on `nodes` nodes. Everything
/// is repaired before `duration` is over.
#[must_use]
pub fn generate(seed: u64, nodes: usize, duration: Duration) -> Vec<Episode> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let total = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    let mut episodes = Vec::new();
    let mut kinds: Vec<Kind> = Vec::new();
    let mut now = 0;
    loop {
        // Deal every kind once before repeating any, so that short runs still
        // cover as much as they can.
        let kind = match kinds.pop() {
            Some(kind) => kind,
            None => {
                kinds = Kind::available(nodes);
                kinds.shuffle(&mut rng);
                match kinds.pop() {
                    Some(kind) => kind,
                    None => return episodes,
                }
            }
        };
        let start_ms = now + rng.random_range(CALM_MS);
        let end_ms = start_ms + rng.random_range(HOLD_MS);
        if end_ms >= total {
            return episodes;
        }
        episodes.push(Episode {
            start_ms,
            end_ms,
            fault: kind.fault(nodes, &mut rng),
        });
        now = end_ms;
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    KillLeader,
    KillSome,
    KillAll,
    IsolateLeader,
    Partition,
    OneWay,
    DeafLeader,
    Slow,
}

impl Kind {
    fn available(nodes: usize) -> Vec<Self> {
        match nodes {
            0 => Vec::new(),
            1 => vec![Self::KillAll],
            _ => vec![
                Self::KillLeader,
                Self::KillSome,
                Self::KillAll,
                Self::IsolateLeader,
                Self::Partition,
                Self::OneWay,
                Self::DeafLeader,
                Self::Slow,
            ],
        }
    }

    fn fault(self, nodes: usize, rng: &mut ChaCha8Rng) -> Fault {
        match self {
            Self::KillLeader => Fault::KillLeader,
            Self::KillSome => Fault::Kill {
                nodes: minority(nodes, rng),
            },
            Self::KillAll => Fault::Kill {
                nodes: (0..nodes).collect(),
            },
            Self::IsolateLeader => Fault::IsolateLeader,
            Self::Partition => Fault::Partition {
                minority: minority(nodes, rng),
            },
            Self::OneWay => {
                let from = rng.random_range(0..nodes);
                let to = (from + rng.random_range(1..nodes)) % nodes;
                Fault::OneWay { from, to }
            }
            Self::DeafLeader => Fault::DeafLeader,
            Self::Slow => Fault::Slow {
                node: rng.random_range(0..nodes),
                delay_ms: rng.random_range(SLOW_MS),
            },
        }
    }
}

/// A random non-empty set of nodes whose loss leaves a majority, where the
/// cluster is large enough to have one.
fn minority(nodes: usize, rng: &mut ChaCha8Rng) -> Vec<usize> {
    let most = (nodes.saturating_sub(1) / 2).max(1);
    let size = rng.random_range(1..=most);
    let mut all: Vec<usize> = (0..nodes).collect();
    all.shuffle(rng);
    all.truncate(size);
    all.sort_unstable();
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: Duration = Duration::from_secs(300);

    #[test]
    fn same_seed_same_schedule() {
        assert_eq!(generate(7, 5, RUN), generate(7, 5, RUN));
        assert_ne!(generate(7, 5, RUN), generate(8, 5, RUN));
    }

    #[test]
    fn episodes_are_ordered_disjoint_and_repaired_in_time() {
        for seed in 0..50 {
            let episodes = generate(seed, 5, RUN);
            assert!(episodes.len() > 20, "{}", episodes.len());
            let mut now = 0;
            for episode in &episodes {
                assert!(episode.start_ms > now && episode.end_ms > episode.start_ms);
                now = episode.end_ms;
            }
            assert!(now < 300_000);
        }
    }

    #[test]
    fn every_kind_of_fault_appears_early() {
        for seed in 0..50 {
            let first: Vec<Fault> = generate(seed, 5, RUN)
                .into_iter()
                .take(8)
                .map(|episode| episode.fault)
                .collect();
            let kinds: std::collections::BTreeSet<String> = first
                .iter()
                .map(|fault| serde_json::to_value(fault).unwrap()["kind"].to_string())
                .collect();
            // Killing some and killing all are the same kind of fault.
            assert_eq!(kinds.len(), 7, "{first:?}");
            assert!(first.contains(&Fault::Kill {
                nodes: (0..5).collect()
            }));
        }
    }

    #[test]
    fn faults_name_valid_nodes() {
        for nodes in 1..=5 {
            for episode in generate(3, nodes, RUN) {
                match episode.fault {
                    Fault::Kill { nodes: killed } => {
                        assert!(!killed.is_empty() && killed.iter().all(|&node| node < nodes));
                    }
                    Fault::Partition { minority } => {
                        assert!(!minority.is_empty() && minority.len() < nodes);
                    }
                    Fault::OneWay { from, to } => assert!(from != to && from.max(to) < nodes),
                    Fault::Slow { node, .. } => assert!(node < nodes),
                    Fault::KillLeader | Fault::IsolateLeader | Fault::DeafLeader => {}
                }
            }
        }
        assert!(generate(3, 0, RUN).is_empty());
    }
}
