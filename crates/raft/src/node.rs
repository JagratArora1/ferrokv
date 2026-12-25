//! The Raft state machine: [`Input`] in, [`Ready`] out.
//!
//! Status: the interface is final enough to build on; the behaviour lands in
//! M2 and M3. Until then [`RaftNode::step`] does nothing.

use crate::error::ConfigError;
use crate::message::{ConfChange, DurableState, Entry, Envelope, HardState, Membership, Snapshot};
use crate::rng::DeterministicRng;
use crate::types::{LogIndex, NodeId, Term};

/// Names a client proposal so its outcome can be reported. Unique per node
/// and process lifetime; chosen by the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProposalId(pub u64);

/// Names a linearizable read request. Chosen by the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReadId(pub u64);

/// Settings for one node.
#[derive(Debug, Clone)]
pub struct Config {
    /// This node.
    pub id: NodeId,
    /// Configuration used when the durable state holds none (first start).
    /// Empty for a node that waits to be added to a running cluster.
    pub initial_membership: Membership,
    /// Lower bound of the randomized election timeout, in ticks (§5.2).
    pub election_timeout_ticks: u64,
    /// Ticks between heartbeats. Must be below the election timeout.
    pub heartbeat_ticks: u64,
    /// Most entries in one `AppendEntries`.
    pub max_append_entries: usize,
    /// Rough cap on command bytes in one `AppendEntries` (one entry always
    /// fits, however large).
    pub max_append_bytes: usize,
    /// Most unacknowledged `AppendEntries` with entries per follower.
    pub max_inflight_appends: usize,
    /// Largest `InstallSnapshot` chunk in bytes.
    pub snapshot_chunk_bytes: usize,
    /// Serve reads from a leader lease of this many ticks instead of a
    /// heartbeat round (thesis §6.4.1). Unsafe if clocks drift by more than
    /// the margin to the election timeout; `None` turns it off.
    pub lease_ticks: Option<u64>,
}

impl Config {
    /// Defaults from ARCHITECTURE §3.3 for `id` in `membership`.
    #[must_use]
    pub fn new(id: NodeId, membership: Membership) -> Self {
        Self {
            id,
            initial_membership: membership,
            election_timeout_ticks: 10,
            heartbeat_ticks: 1,
            max_append_entries: 1024,
            max_append_bytes: 1024 * 1024,
            max_inflight_appends: 16,
            snapshot_chunk_bytes: 1024 * 1024,
            lease_ticks: None,
        }
    }
}

/// Something that happened, for the core to react to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    /// One logical clock tick passed.
    Tick,
    /// A message arrived from a peer.
    Message(Envelope),
    /// A client command to replicate.
    Propose {
        /// Reported back in [`Ready`].
        id: ProposalId,
        /// Encoded command.
        data: Vec<u8>,
    },
    /// A membership change to replicate (thesis §4.1).
    ProposeConfChange {
        /// Reported back in [`Ready`].
        id: ProposalId,
        /// The change.
        change: ConfChange,
    },
    /// A linearizable read request (thesis §6.4).
    ReadIndex {
        /// Reported back in [`Ready`].
        id: ReadId,
    },
    /// Entries up to `index`, whose last entry has `term`, are durable.
    Persisted {
        /// Last durable index.
        index: LogIndex,
        /// Its term, so an ack for a since-truncated entry is ignored.
        term: Term,
    },
    /// The state machine applied everything up to `index`.
    Applied {
        /// Last applied index.
        index: LogIndex,
    },
    /// The state machine was snapshotted at `index` (already applied) and the
    /// snapshot is durable: drop the log up to there (§7).
    Compact {
        /// Last index the snapshot covers.
        index: LogIndex,
        /// Encoded state machine, kept to send to lagging followers.
        data: Vec<u8>,
    },
    /// Hand leadership to `to` (thesis §3.10).
    TransferLeader {
        /// The node that should take over.
        to: NodeId,
    },
}

/// Why a proposal or read was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DropReason {
    /// This node is not the leader.
    #[error("not the leader")]
    NotLeader {
        /// The leader, if known.
        leader_hint: Option<NodeId>,
    },
    /// The leader has not committed an entry in its term yet (thesis §6.4,
    /// §4.1); try again shortly.
    #[error("leader has not committed an entry in its term yet")]
    LeaderNotReady,
    /// Another membership change is still uncommitted (thesis §4.1).
    #[error("another membership change is in progress")]
    ConfChangeInProgress,
    /// The membership change makes no sense in the current configuration.
    #[error("invalid membership change")]
    InvalidConfChange,
    /// Leadership is being handed over.
    #[error("leadership transfer in progress")]
    TransferInProgress,
}

/// A proposal that was appended to the leader's log. It has not committed: the
/// client may only be answered once an entry with this index **and** term is
/// in [`Ready::committed`]. A different term at that index means it was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcceptedProposal {
    /// The proposal.
    pub id: ProposalId,
    /// Where it was appended.
    pub index: LogIndex,
    /// The leader's term.
    pub term: Term,
}

/// A read that is confirmed linearizable once the state machine has applied
/// `index`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadState {
    /// The read.
    pub id: ReadId,
    /// Serve it at or after this applied index.
    pub index: LogIndex,
}

/// What the driver must do after a step.
///
/// The persistence contract, in order:
/// 1. If `snapshot` is set, store it durably, drop the whole stored log, and
///    replace the state machine with it.
/// 2. Store `hard_state`, drop stored entries from `truncate_from` on, append
///    `entries`, and make all of it durable.
/// 3. Only then send `messages`.
/// 4. If `entries` was not empty, feed back [`Input::Persisted`] with the last
///    one's index and term.
/// 5. Apply `committed` in order, then feed back [`Input::Applied`].
///
/// Outputs of successive steps must be handled in order. A driver may merge
/// several steps' outputs into one fsync as long as the end state is the same
/// and no message leaves before the state it depends on is durable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ready {
    /// New term or vote to persist.
    pub hard_state: Option<HardState>,
    /// A snapshot received from the leader, to persist and restore.
    pub snapshot: Option<Snapshot>,
    /// Drop stored entries from this index on, before appending `entries`.
    pub truncate_from: Option<LogIndex>,
    /// Entries to append to the durable log.
    pub entries: Vec<Entry>,
    /// Messages to send once the above is durable.
    pub messages: Vec<Envelope>,
    /// Entries to apply, each exactly once and in order.
    pub committed: Vec<Entry>,
    /// Reads that may be served once their index is applied.
    pub read_states: Vec<ReadState>,
    /// Proposals appended to the log in this step.
    pub accepted: Vec<AcceptedProposal>,
    /// Proposals refused in this step; they will never take effect.
    pub dropped_proposals: Vec<(ProposalId, DropReason)>,
    /// Reads refused or abandoned (leadership lost); clients should retry.
    pub dropped_reads: Vec<(ReadId, DropReason)>,
}

/// What a node currently is (§5.1, thesis §9.6, §4.2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Follows a leader or waits for one. Learners stay in this role.
    Follower,
    /// Asks whether an election could succeed.
    PreCandidate,
    /// Runs an election.
    Candidate,
    /// Replicates the log.
    Leader,
}

/// A point-in-time view of a node for operators and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// The node.
    pub id: NodeId,
    /// Its role.
    pub role: Role,
    /// Its term.
    pub term: Term,
    /// Who it voted for in `term`.
    pub voted_for: Option<NodeId>,
    /// The leader it knows of, itself included.
    pub leader: Option<NodeId>,
    /// Highest index known committed.
    pub commit_index: LogIndex,
    /// Highest index the driver reported applied.
    pub applied_index: LogIndex,
    /// Last index covered by the snapshot; the log starts after it.
    pub snapshot_index: LogIndex,
    /// Last index in the log.
    pub last_index: LogIndex,
    /// Term of the last entry.
    pub last_term: Term,
    /// Configuration in effect.
    pub membership: Membership,
    /// Per-follower match index; empty unless leader.
    pub match_index: Vec<(NodeId, LogIndex)>,
}

/// One Raft node.
#[derive(Debug)]
pub struct RaftNode {
    config: Config,
    durable: DurableState,
    _rng: DeterministicRng,
}

impl RaftNode {
    /// Starts a node from its durable state. All volatile state is rebuilt:
    /// it begins as a follower with the commit index at its snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if a timeout setting is invalid.
    pub fn new(
        config: Config,
        durable: DurableState,
        rng: DeterministicRng,
    ) -> Result<Self, ConfigError> {
        crate::timer::ElectionTimeout::new(config.election_timeout_ticks)?;
        Ok(Self {
            config,
            durable,
            _rng: rng,
        })
    }

    /// Feeds one input to the node and returns what the driver must do.
    pub fn step(&mut self, _input: Input) -> Ready {
        Ready::default()
    }

    /// The node's current view of itself and the cluster.
    #[must_use]
    pub fn status(&self) -> Status {
        Status {
            id: self.config.id,
            role: Role::Follower,
            term: self.durable.hard_state.term,
            voted_for: self.durable.hard_state.voted_for,
            leader: None,
            commit_index: LogIndex::ZERO,
            applied_index: LogIndex::ZERO,
            snapshot_index: LogIndex::ZERO,
            last_index: LogIndex::ZERO,
            last_term: Term::ZERO,
            membership: self.config.initial_membership.clone(),
            match_index: Vec::new(),
        }
    }

    /// The log entries after the snapshot, for invariant checks.
    #[must_use]
    pub fn log_entries(&self) -> &[Entry] {
        &self.durable.entries
    }
}
