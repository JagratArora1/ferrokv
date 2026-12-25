//! Helpers shared by the unit tests.

use crate::message::{
    AppendResult, DurableState, Entry, EntryPayload, Envelope, HardState, Membership, Message,
};
use crate::node::{Config, Input, RaftNode, Ready, Role};
use crate::rng::rng_from_seed;
use crate::types::{LogIndex, NodeId, Term};

/// Entries starting at `first`, one per term given.
pub(crate) fn entries(first: u64, terms: &[u64]) -> Vec<Entry> {
    (first..)
        .zip(terms)
        .map(|(index, &term)| Entry {
            term: Term(term),
            index: LogIndex(index),
            payload: EntryPayload::Command(vec![term as u8, index as u8]),
        })
        .collect()
}

/// Settings for node `id` in a cluster of voters `1..=size`.
pub(crate) fn config(id: u64, size: u64) -> Config {
    Config::new(NodeId(id), Membership::from_voters((1..=size).map(NodeId)))
}

/// A fresh node.
pub(crate) fn node(id: u64, size: u64) -> RaftNode {
    node_with_log(id, size, 0, None, &[])
}

/// A node restarted with a term, a vote and a log.
pub(crate) fn node_with_log(
    id: u64,
    size: u64,
    term: u64,
    voted_for: Option<u64>,
    terms: &[u64],
) -> RaftNode {
    let durable = DurableState {
        hard_state: HardState {
            term: Term(term),
            voted_for: voted_for.map(NodeId),
        },
        snapshot: None,
        entries: entries(1, terms),
    };
    RaftNode::new(config(id, size), durable, rng_from_seed(id)).unwrap()
}

pub(crate) fn msg(from: u64, to: u64, term: u64, message: Message) -> Envelope {
    Envelope {
        from: NodeId(from),
        to: NodeId(to),
        term: Term(term),
        message,
    }
}

pub(crate) fn recv(node: &mut RaftNode, envelope: Envelope) -> Ready {
    node.step(Input::Message(envelope))
}

/// An append of `new` entries (given by term) after (`prev`, `prev_term`).
pub(crate) fn append(
    from: u64,
    to: u64,
    term: u64,
    (prev, prev_term): (u64, u64),
    new: &[u64],
    commit: u64,
) -> Envelope {
    msg(
        from,
        to,
        term,
        Message::AppendEntries {
            prev_log_index: LogIndex(prev),
            prev_log_term: Term(prev_term),
            entries: entries(prev.wrapping_add(1), new),
            leader_commit: LogIndex(commit),
            read_seq: 0,
        },
    )
}

pub(crate) fn heartbeat(from: u64, to: u64, term: u64) -> Envelope {
    append(from, to, term, (0, 0), &[], 0)
}

pub(crate) fn accepted(from: u64, to: u64, term: u64, match_index: u64) -> Envelope {
    msg(
        from,
        to,
        term,
        Message::AppendEntriesResponse {
            result: AppendResult::Accepted {
                match_index: LogIndex(match_index),
            },
            read_seq: 0,
        },
    )
}

pub(crate) fn tick_until(node: &mut RaftNode, done: impl Fn(&Ready) -> bool) -> Ready {
    for _ in 0..100 {
        let ready = node.step(Input::Tick);
        if done(&ready) {
            return ready;
        }
    }
    panic!("nothing happened in 100 ticks");
}

/// Reports the entries of `ready` as durable.
pub(crate) fn persist(node: &mut RaftNode, ready: &Ready) -> Ready {
    let last = ready.entries.last().expect("entries to persist");
    node.step(Input::Persisted {
        index: last.index,
        term: last.term,
    })
}

/// Runs an election for a restarted node; returns the `Ready` that made it
/// leader.
pub(crate) fn elect(node: &mut RaftNode) -> Ready {
    let me = node.status().id;
    let term = node.status().term.next();
    let peers: Vec<NodeId> = node
        .status()
        .membership
        .voters
        .keys()
        .copied()
        .filter(|&id| id != me)
        .collect();
    let mut ready = tick_until(node, |r| !r.messages.is_empty());
    for granted in [
        Message::PreVoteResponse { granted: true },
        Message::RequestVoteResponse { granted: true },
    ] {
        for &from in &peers {
            let next = recv(node, msg(from.0, me.0, term.0, granted.clone()));
            if next != Ready::default() {
                ready = next;
            }
        }
    }
    assert_eq!(node.status().role, Role::Leader);
    ready
}

/// A leader of term 1 whose no-op (index 1) is durable on itself only.
pub(crate) fn leader(id: u64, size: u64) -> RaftNode {
    let mut node = node(id, size);
    let ready = elect(&mut node);
    persist(&mut node, &ready);
    node
}
