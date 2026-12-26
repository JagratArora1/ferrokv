//! Log entries, cluster membership, snapshots and the messages nodes exchange.
//!
//! Everything here is plain data. `serde` derives let the server put
//! [`Envelope`]s on the wire and [`Entry`]s in the WAL.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::types::{LogIndex, NodeId, Term};

/// The set of servers a configuration contains (thesis ch. 4).
///
/// Each member maps to an opaque address string that the core carries but
/// never reads; the server uses it to reach nodes added at runtime.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Membership {
    /// Members that vote and count toward quorums.
    pub voters: BTreeMap<NodeId, String>,
    /// Non-voting members that only receive the log (thesis §4.2.1).
    pub learners: BTreeMap<NodeId, String>,
    /// While a joint change is under way, the voters from before it; otherwise
    /// empty. Every decision then needs a majority of these **and** of
    /// `voters` (§6, thesis §4.3). Some nodes are usually in both.
    pub outgoing: BTreeMap<NodeId, String>,
}

impl Membership {
    /// A configuration of voters with empty addresses, handy in tests.
    pub fn from_voters(ids: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            voters: ids.into_iter().map(|id| (id, String::new())).collect(),
            learners: BTreeMap::new(),
            outgoing: BTreeMap::new(),
        }
    }

    /// Whether this is the first half of a joint change (§6).
    #[must_use]
    pub fn is_joint(&self) -> bool {
        !self.outgoing.is_empty()
    }

    /// Whether the nodes for which `agrees` holds are enough to elect a leader
    /// or commit an entry: a majority of the voters, and in a joint
    /// configuration also a majority of the outgoing ones.
    #[must_use]
    pub fn is_quorum(&self, agrees: impl Fn(NodeId) -> bool) -> bool {
        let majority = |voters: &BTreeMap<NodeId, String>| {
            2 * voters.keys().filter(|&&id| agrees(id)).count() > voters.len()
        };
        majority(&self.voters) && (!self.is_joint() || majority(&self.outgoing))
    }

    /// Whether `id` votes in this configuration, be it only until the joint
    /// change under way is over.
    #[must_use]
    pub fn is_voter(&self, id: NodeId) -> bool {
        self.voters.contains_key(&id) || self.outgoing.contains_key(&id)
    }

    /// Whether `id` is a voter or a learner.
    #[must_use]
    pub fn contains(&self, id: NodeId) -> bool {
        self.is_voter(id) || self.learners.contains_key(&id)
    }

    /// Every member once, with its address: voters, then outgoing ones that
    /// will not stay, then learners, each group in id order.
    pub fn addresses(&self) -> impl Iterator<Item = (NodeId, &String)> + '_ {
        let leaving = self
            .outgoing
            .iter()
            .filter(|(id, _)| !self.voters.contains_key(id));
        self.voters
            .iter()
            .chain(leaving)
            .chain(&self.learners)
            .map(|(&id, addr)| (id, addr))
    }

    /// Every member once, in the order of [`Self::addresses`].
    pub fn members(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.addresses().map(|(id, _)| id)
    }
}

/// A membership change. All but [`ConfChange::SetVoters`] change a single
/// server (thesis §4.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChange {
    /// Adds a non-voting member.
    AddLearner {
        /// The new node.
        id: NodeId,
        /// Its address, opaque to the core.
        addr: String,
    },
    /// Turns a caught-up learner into a voter.
    Promote(NodeId),
    /// Removes a voter or a learner.
    Remove(NodeId),
    /// Makes exactly these nodes the voters, however many differ from now, with
    /// joint consensus (§6, thesis §4.3). New voters must be caught-up
    /// learners; voters that are not listed leave the cluster. Once the joint
    /// configuration has committed, the leader ends it by itself.
    SetVoters(BTreeSet<NodeId>),
}

/// What a log entry carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryPayload {
    /// Appended by every new leader so it can commit earlier terms (§5.4.2).
    Noop,
    /// A state machine command, opaque to the core.
    Command(Vec<u8>),
    /// The complete configuration in effect from this entry on.
    Config(Membership),
}

/// One replicated log entry (§5.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// Term in which a leader created the entry.
    pub term: Term,
    /// Position in the log.
    pub index: LogIndex,
    /// Contents.
    pub payload: EntryPayload,
}

/// State that must be durable before the node answers any RPC (Figure 2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    /// Latest term the node has seen.
    pub term: Term,
    /// Candidate that got this node's vote in `term`.
    pub voted_for: Option<NodeId>,
}

/// Describes the log prefix a snapshot replaces (§7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    /// Last entry the snapshot covers.
    pub last_index: LogIndex,
    /// Term of that entry.
    pub last_term: Term,
    /// Configuration in effect at `last_index`.
    pub membership: Membership,
}

/// A state machine snapshot. The data is opaque to the core and shared, so
/// cloning is cheap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// What the snapshot covers.
    pub meta: SnapshotMeta,
    /// Encoded state machine.
    pub data: Arc<Vec<u8>>,
}

/// Everything a node recovers from disk when it starts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DurableState {
    /// Term and vote.
    pub hard_state: HardState,
    /// Latest snapshot, if the log was ever compacted.
    pub snapshot: Option<Snapshot>,
    /// Entries after the snapshot, contiguous and in order.
    pub entries: Vec<Entry>,
}

/// A message between two nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Sender.
    pub from: NodeId,
    /// Receiver.
    pub to: NodeId,
    /// Sender's term, except for a pre-vote request and a granted pre-vote
    /// response, which carry the term the candidate would move to.
    pub term: Term,
    /// Contents.
    pub message: Message,
}

/// Raft RPCs and their replies, sent as independent one-way messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// "Would you vote for me?" without changing any term (thesis §9.6).
    PreVote {
        /// Index of the candidate's last entry.
        last_log_index: LogIndex,
        /// Term of the candidate's last entry.
        last_log_term: Term,
    },
    /// Reply to `PreVote`.
    PreVoteResponse {
        /// Whether the node would vote for the candidate.
        granted: bool,
    },
    /// Requests a vote (§5.2).
    RequestVote {
        /// Index of the candidate's last entry.
        last_log_index: LogIndex,
        /// Term of the candidate's last entry.
        last_log_term: Term,
        /// Set when the leader asked for this election through `TimeoutNow`,
        /// so voters skip the "leader is alive" check (thesis §3.10, §4.2.3).
        transfer: bool,
    },
    /// Reply to `RequestVote`.
    RequestVoteResponse {
        /// Whether the vote was granted.
        granted: bool,
    },
    /// Replicates entries; empty for heartbeats (§5.3).
    AppendEntries {
        /// Index of the entry just before `entries`.
        prev_log_index: LogIndex,
        /// Term of that entry.
        prev_log_term: Term,
        /// Entries to store.
        entries: Vec<Entry>,
        /// Leader's commit index.
        leader_commit: LogIndex,
        /// Read round this message belongs to, echoed back (thesis §6.4).
        read_seq: u64,
    },
    /// Reply to `AppendEntries`.
    AppendEntriesResponse {
        /// Whether the entries were stored.
        result: AppendResult,
        /// Copied from the request.
        read_seq: u64,
    },
    /// One chunk of a snapshot (§7).
    InstallSnapshot {
        /// What the snapshot covers.
        meta: SnapshotMeta,
        /// Byte offset of `data` in the snapshot.
        offset: u64,
        /// The chunk.
        data: Vec<u8>,
        /// Whether this is the last chunk.
        done: bool,
    },
    /// Reply to `InstallSnapshot`.
    InstallSnapshotResponse {
        /// Last index of the snapshot being received.
        last_index: LogIndex,
        /// Bytes received so far: the offset the leader should send next.
        next_offset: u64,
        /// Whether the follower now has everything up to `last_index`.
        done: bool,
    },
    /// Tells the receiver to start an election at once (thesis §3.10).
    TimeoutNow,
    /// A follower asks the leader which index a read must wait for (thesis
    /// §6.4).
    ReadIndex {
        /// The asking process; see [`Message::ReadIndexResponse`].
        nonce: u64,
        /// Names the read within that process.
        id: u64,
    },
    /// Reply to `ReadIndex`, once a majority has confirmed the leader.
    ReadIndexResponse {
        /// Copied from the request. Random per process, because an answer that
        /// is still on its way when the follower restarts must not be taken
        /// for the answer to a new read with the same id.
        nonce: u64,
        /// Copied from the request.
        id: u64,
        /// The read is linearizable once the follower has applied this index.
        /// `None` if the leader cannot tell yet.
        index: Option<LogIndex>,
    },
}

/// Outcome of an `AppendEntries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppendResult {
    /// The follower's log matches the leader's up to `match_index`, durably.
    Accepted {
        /// Last index known to match.
        match_index: LogIndex,
    },
    /// The entry before `entries` did not match. The hint lets the leader skip
    /// a whole term per round trip (§5.3).
    Rejected {
        /// `prev_log_index` of the rejected request, to spot stale replies.
        rejected_prev: LogIndex,
        /// Term of the conflicting entry, or `None` if the log is too short.
        conflict_term: Option<Term>,
        /// First index of `conflict_term`, or one past the follower's log end.
        conflict_index: LogIndex,
    },
}
