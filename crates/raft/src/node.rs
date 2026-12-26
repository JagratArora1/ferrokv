//! The Raft state machine: [`Input`] in, [`Ready`] out.
//!
//! This module holds the public interface, the node's state and the term rules
//! (§5.1). Elections live in `election.rs`, log replication in
//! `replication.rs`, reads in `read.rs`, snapshots in `snapshot.rs`,
//! membership changes and leadership transfer in `membership.rs`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use rand::RngExt;

use crate::error::ConfigError;
use crate::log::RaftLog;
use crate::membership::Handover;
use crate::message::{
    ConfChange, DurableState, Entry, Envelope, HardState, Membership, Message, Snapshot,
    SnapshotMeta,
};
use crate::progress::Progress;
use crate::read::{AskedRead, PendingRead, Round};
use crate::rng::DeterministicRng;
use crate::snapshot::Incoming;
use crate::timer::ElectionTimeout;
use crate::types::{LogIndex, NodeId, Term};

/// Whether an injected bug is active. Constant `false` without the
/// `fault-injection` feature.
#[cfg(feature = "fault-injection")]
macro_rules! fault {
    ($node:expr, $fault:ident) => {
        $node.faults.contains(&crate::fault::Fault::$fault)
    };
}
#[cfg(not(feature = "fault-injection"))]
macro_rules! fault {
    ($node:expr, $fault:ident) => {
        false
    };
}
pub(crate) use fault;

/// Terms and indexes above this never occur in practice (it takes centuries
/// to get there) and are treated as garbage, so arithmetic cannot overflow.
const MAX_PLAUSIBLE: u64 = u64::MAX / 2;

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
    /// Largest snapshot this node accepts from a leader; it is assembled in
    /// memory. A node whose limit is below the cluster's snapshots cannot
    /// catch up through one.
    pub max_snapshot_bytes: usize,
    /// Serve reads from a leader lease of this many ticks instead of a
    /// heartbeat round (thesis §6.4.1). Unsafe if clocks drift by more than
    /// the margin to the election timeout; `None` turns it off.
    /// Every node must agree on whether leases are on: they rest on voters
    /// refusing to vote for an election timeout after hearing from a leader
    /// or restarting.
    pub lease_ticks: Option<u64>,
    /// As a follower, ask the leader to confirm reads instead of refusing them
    /// (thesis §6.4). Leaders answer such requests in any case.
    pub follower_reads: bool,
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
            max_snapshot_bytes: 1024 * 1024 * 1024,
            lease_ticks: None,
            follower_reads: false,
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
    /// Hand leadership to `to` (thesis §3.10). Ignored unless this node leads
    /// and `to` is another voter. Proposals are refused until it succeeds or
    /// an election timeout passes; watch [`Status`] for the outcome.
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
    /// Another membership change is still uncommitted (thesis §4.1), or a
    /// joint one is not over yet.
    #[error("another membership change is in progress")]
    ConfChangeInProgress,
    /// The membership change makes no sense in the current configuration.
    #[error("invalid membership change")]
    InvalidConfChange,
    /// A learner to be made a voter has not caught up with the log, or does not
    /// answer (thesis §4.2.1); try again later.
    #[error("learner has not caught up yet")]
    LearnerBehind,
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
    pub(crate) config: Config,
    pub(crate) timeout: ElectionTimeout,
    pub(crate) rng: DeterministicRng,

    // Durable state (Figure 2), and what the driver was last told to store.
    pub(crate) term: Term,
    pub(crate) voted_for: Option<NodeId>,
    stored_hard_state: HardState,
    pub(crate) log: RaftLog,

    /// Configuration in effect, and the index of the entry that set it.
    pub(crate) membership: Membership,
    pub(crate) config_index: LogIndex,

    pub(crate) role: Role,
    pub(crate) leader: Option<NodeId>,
    pub(crate) commit_index: LogIndex,
    pub(crate) applied_index: LogIndex,
    /// Last index this node's own disk is known to hold.
    pub(crate) persisted_index: LogIndex,

    /// Ticks since the leader was heard from, a vote was granted or an
    /// election began, and the random limit (§5.2).
    pub(crate) election_elapsed: u64,
    pub(crate) election_deadline: u64,
    /// Ticks since a leader was last heard from, for the promise behind
    /// leader leases (thesis §6.4.1).
    pub(crate) since_leader: u64,
    /// A snapshot arriving from the leader of this term.
    pub(crate) incoming: Option<Incoming>,
    /// Who granted a (pre-)vote in the election this node runs.
    pub(crate) votes: BTreeSet<NodeId>,

    // Leader only.
    pub(crate) progress: BTreeMap<NodeId, Progress>,
    pub(crate) heartbeat_elapsed: u64,
    /// Leadership transfer under way (thesis §3.10).
    pub(crate) handover: Option<Handover>,
    /// Set once this leader told another node to run: from then on leases
    /// prove nothing in this term.
    pub(crate) lease_revoked: bool,
    /// Ticks this node has spent leading; the clock for leases.
    pub(crate) leader_ticks: u64,
    /// Number of the latest heartbeat round (thesis §6.4). It never goes
    /// back while the process lives.
    pub(crate) read_seq: u64,
    pub(crate) rounds: VecDeque<Round>,
    pub(crate) pending_reads: VecDeque<PendingRead>,
    /// This node's reads that a leader was asked about.
    pub(crate) asked_reads: BTreeMap<ReadId, AskedRead>,
    /// Marks this process's questions; see [`Message::ReadIndexResponse`].
    pub(crate) read_nonce: u64,
    /// When the latest confirmed round began, in `leader_ticks`.
    pub(crate) lease_start: Option<u64>,

    /// Outputs of the step being processed.
    pub(crate) out: Ready,

    #[cfg(feature = "fault-injection")]
    pub(crate) faults: BTreeSet<crate::fault::Fault>,
}

impl RaftNode {
    /// Starts a node from its durable state. All volatile state is rebuilt:
    /// it begins as a follower with the commit index at its snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if a setting is invalid or the recovered log has a
    /// gap.
    pub fn new(
        config: Config,
        durable: DurableState,
        mut rng: DeterministicRng,
    ) -> Result<Self, ConfigError> {
        let timeout = ElectionTimeout::new(config.election_timeout_ticks)?;
        validate(&config)?;
        let log = RaftLog::new(
            config.initial_membership.clone(),
            durable.snapshot.as_ref(),
            durable.entries,
        )?;
        let mut hard_state = durable.hard_state;
        // A crash can fall between storing entries or a snapshot of a newer
        // term and storing that term. No vote was sent in it, because
        // messages wait for both.
        if log.last_term() > hard_state.term {
            hard_state = HardState {
                term: log.last_term(),
                voted_for: None,
            };
        }
        let (config_index, membership) = log.membership_at(log.last_index());
        let membership = membership.clone();
        let election_deadline = timeout.sample(&mut rng);
        let read_nonce = if config.follower_reads {
            rng.random()
        } else {
            0
        };
        Ok(Self {
            term: hard_state.term,
            voted_for: hard_state.voted_for,
            stored_hard_state: durable.hard_state,
            membership,
            config_index,
            role: Role::Follower,
            leader: None,
            commit_index: log.base_index(),
            applied_index: log.base_index(),
            persisted_index: log.last_index(),
            election_elapsed: 0,
            election_deadline,
            // A restarted node may have answered a leader just before.
            since_leader: if hard_state.term == Term::ZERO {
                u64::MAX
            } else {
                0
            },
            incoming: None,
            votes: BTreeSet::new(),
            progress: BTreeMap::new(),
            heartbeat_elapsed: 0,
            handover: None,
            lease_revoked: false,
            leader_ticks: 0,
            read_seq: 0,
            rounds: VecDeque::new(),
            pending_reads: VecDeque::new(),
            asked_reads: BTreeMap::new(),
            read_nonce,
            lease_start: None,
            out: Ready::default(),
            #[cfg(feature = "fault-injection")]
            faults: BTreeSet::new(),
            config,
            timeout,
            rng,
            log,
        })
    }

    /// Switches on a deliberate bug, so tests can prove they would notice it.
    #[cfg(feature = "fault-injection")]
    pub fn inject_fault(&mut self, fault: crate::fault::Fault) {
        self.faults.insert(fault);
    }

    /// Feeds one input to the node and returns what the driver must do.
    pub fn step(&mut self, input: Input) -> Ready {
        match input {
            Input::Tick => self.on_tick(),
            Input::Message(envelope) => self.on_message(envelope),
            Input::Propose { id, data } => self.on_propose(id, data),
            Input::Persisted { index, term } => self.on_persisted(index, term),
            Input::Applied { index } => {
                self.applied_index = self.applied_index.max(index.min(self.commit_index));
            }
            Input::ReadIndex { id } => self.on_read_index(id),
            Input::Compact { index, data } => self.on_compact(index, data),
            Input::ProposeConfChange { id, change } => self.on_propose_conf_change(id, change),
            Input::TransferLeader { to } => self.on_transfer_leader(to),
        }
        let hard_state = HardState {
            term: self.term,
            voted_for: self.voted_for,
        };
        if hard_state != self.stored_hard_state {
            self.stored_hard_state = hard_state;
            self.out.hard_state = Some(hard_state);
        }
        std::mem::take(&mut self.out)
    }

    fn on_tick(&mut self) {
        if self.role == Role::Leader {
            self.leader_ticks += 1;
            self.tick_check_quorum();
        } else {
            self.tick_election();
        }
        self.tick_asked_reads();
        if self.role == Role::Leader {
            self.tick_heartbeat();
            self.tick_transfers();
            self.tick_handover();
        }
    }

    /// Applies the term rules (§5.1), then hands the message to its handler.
    fn on_message(&mut self, envelope: Envelope) {
        if !self.is_plausible(&envelope) {
            tracing::warn!(
                node = %self.config.id, from = %envelope.from, term = %envelope.term,
                "ignoring a malformed message"
            );
            return;
        }
        let Envelope {
            from,
            term,
            message,
            ..
        } = envelope;

        // Pre-votes carry a term nobody is in yet, so they skip the rules.
        match message {
            Message::PreVote {
                last_log_index,
                last_log_term,
            } => return self.on_pre_vote(from, term, last_log_index, last_log_term),
            Message::PreVoteResponse { granted: true } => {
                return self.on_pre_vote_response(from, term, true);
            }
            // Checked before the term is adopted: a removed or partitioned
            // server must not depose a working leader (thesis §4.2.3). It
            // holds for the current term too: this node may have learned of
            // that term from another message while its promise to the old
            // leader, which may be serving lease reads, still stands. The
            // promise expires on its own, so the candidate is only delayed.
            Message::RequestVote {
                transfer: false, ..
            } if term >= self.term && self.leader_is_alive() => return,
            _ => {}
        }

        if term > self.term {
            self.become_follower(term, None);
        } else if term < self.term {
            return self.refuse_stale(from, message);
        }

        match message {
            Message::RequestVote {
                last_log_index,
                last_log_term,
                ..
            } => self.on_request_vote(from, last_log_index, last_log_term),
            Message::RequestVoteResponse { granted } => {
                self.on_request_vote_response(from, granted);
            }
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_seq,
            } => {
                if self.follow(from) {
                    self.on_append_entries(
                        from,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                        read_seq,
                    );
                }
            }
            Message::AppendEntriesResponse { result, read_seq } => {
                if self.role == Role::Leader {
                    self.mark_active(from);
                    self.on_round_ack(from, read_seq);
                    self.on_append_response(from, result);
                }
            }
            Message::InstallSnapshot {
                meta,
                offset,
                data,
                done,
            } => {
                if self.follow(from) {
                    self.on_install_snapshot(from, meta, offset, &data, done);
                }
            }
            Message::InstallSnapshotResponse {
                last_index,
                next_offset,
                done,
            } => {
                if self.role == Role::Leader {
                    self.mark_active(from);
                    self.on_snapshot_response(from, last_index, next_offset, done);
                }
            }
            Message::TimeoutNow => self.on_timeout_now(),
            Message::ReadIndex { nonce, id } => self.on_read_question(from, nonce, id),
            Message::ReadIndexResponse { nonce, id, index } => {
                self.on_read_answer(nonce, ReadId(id), index);
            }
            // A refused pre-vote matters only for its term.
            Message::PreVote { .. } | Message::PreVoteResponse { .. } => {}
        }
    }

    /// Notes for check-quorum that a follower answered.
    fn mark_active(&mut self, from: NodeId) {
        if let Some(progress) = self.progress.get_mut(&from) {
            progress.silent_ticks = 0;
        }
    }

    /// Whether a message could come from a correct peer. Everything later on
    /// relies on these bounds.
    fn is_plausible(&self, envelope: &Envelope) -> bool {
        let me = self.config.id;
        if envelope.to != me || envelope.from == me || envelope.term.0 > MAX_PLAUSIBLE {
            return false;
        }
        let (prev_log_index, prev_log_term, entries) = match &envelope.message {
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                ..
            } => (prev_log_index, prev_log_term, entries),
            Message::InstallSnapshot { meta, .. } => {
                return (1..=MAX_PLAUSIBLE).contains(&meta.last_index.0)
                    && meta.last_term <= envelope.term;
            }
            _ => return true,
        };
        if prev_log_index.0 > MAX_PLAUSIBLE {
            return false;
        }
        // Indexes are contiguous and terms never go back (§5.3).
        let (mut index, mut term) = (*prev_log_index, *prev_log_term);
        for entry in entries {
            if entry.index != index.next() || entry.term < term || entry.term > envelope.term {
                return false;
            }
            (index, term) = (entry.index, entry.term);
        }
        true
    }

    /// Answers a request from an older term with the current one, so its
    /// sender steps down (§5.1). Old replies are dropped.
    fn refuse_stale(&mut self, from: NodeId, message: Message) {
        match message {
            Message::RequestVote { .. } => {
                self.send(from, Message::RequestVoteResponse { granted: false });
            }
            Message::AppendEntries {
                prev_log_index,
                read_seq,
                ..
            } => self.refuse_stale_append(from, prev_log_index, read_seq),
            Message::InstallSnapshot { meta, .. } => {
                self.reply_to_chunk(from, meta.last_index, 0, false);
            }
            _ => {}
        }
    }

    /// Accepts `from` as the leader of the current term. False if this node
    /// leads the term itself, which election safety rules out (§5.2).
    fn follow(&mut self, from: NodeId) -> bool {
        if self.role == Role::Leader {
            tracing::error!(
                node = %self.config.id, term = %self.term, other = %from,
                "another node claims to lead this term"
            );
            return false;
        }
        if self.role != Role::Follower || self.leader != Some(from) {
            self.become_follower(self.term, Some(from));
        }
        self.reset_election_timer();
        self.since_leader = 0;
        true
    }

    /// Moves to a later term. The only place that changes the term, so nothing
    /// tied to the old one survives: not the vote (§5.2), and not a partial
    /// snapshot, whose rest only that term's leader could send.
    pub(crate) fn enter_term(&mut self, term: Term, voted_for: Option<NodeId>) {
        self.term = term;
        self.voted_for = voted_for;
        self.incoming = None;
    }

    /// Becomes a follower in `term`, which is never below the current one.
    ///
    /// The election timer keeps running unless this node was leading: only a
    /// live leader or a granted vote restarts it (§5.2).
    pub(crate) fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.term {
            self.enter_term(term, None);
        }
        let was_leader = self.role == Role::Leader;
        if self.role != Role::Follower || self.leader != leader {
            tracing::info!(node = %self.config.id, term = %self.term, ?leader, "following");
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.progress.clear();
        if was_leader {
            self.reset_election_timer();
            self.abandon_reads();
            self.handover = None;
        }
    }

    /// Queues a message in the current term.
    pub(crate) fn send(&mut self, to: NodeId, message: Message) {
        self.send_in_term(to, self.term, message);
    }

    /// Queues a message with an explicit term (pre-votes only).
    pub(crate) fn send_in_term(&mut self, to: NodeId, term: Term, message: Message) {
        self.out.messages.push(Envelope {
            from: self.config.id,
            to,
            term,
            message,
        });
    }

    /// The node's current view of itself and the cluster.
    #[must_use]
    pub fn status(&self) -> Status {
        Status {
            id: self.config.id,
            role: self.role,
            term: self.term,
            voted_for: self.voted_for,
            leader: self.leader,
            commit_index: self.commit_index,
            applied_index: self.applied_index,
            snapshot_index: self.log.base_index(),
            last_index: self.log.last_index(),
            last_term: self.log.last_term(),
            membership: self.membership.clone(),
            match_index: self
                .progress
                .iter()
                .map(|(&id, p)| (id, p.match_index))
                .collect(),
        }
    }

    /// The log entries after the snapshot, for invariant checks.
    #[must_use]
    pub fn log_entries(&self) -> &[Entry] {
        self.log.entries()
    }

    /// Describes a snapshot of the state machine at `index`, for the driver
    /// to store before it feeds [`Input::Compact`]. `None` if `index` is not
    /// committed or already compacted away.
    #[must_use]
    pub fn snapshot_meta(&self, index: LogIndex) -> Option<SnapshotMeta> {
        if index > self.commit_index {
            return None;
        }
        self.log.snapshot_meta(index)
    }
}

/// Rejects settings that could never work.
fn validate(config: &Config) -> Result<(), ConfigError> {
    let election = config.election_timeout_ticks;
    if config.heartbeat_ticks == 0 || config.heartbeat_ticks >= election {
        return Err(ConfigError::BadHeartbeat {
            heartbeat: config.heartbeat_ticks,
            election,
        });
    }
    if let Some(lease) = config.lease_ticks
        && (lease == 0 || lease >= election)
    {
        return Err(ConfigError::BadLease { lease, election });
    }
    for (value, name) in [
        (config.max_append_entries, "max_append_entries"),
        (config.max_inflight_appends, "max_inflight_appends"),
        (config.snapshot_chunk_bytes, "snapshot_chunk_bytes"),
        (config.max_snapshot_bytes, "max_snapshot_bytes"),
    ] {
        if value == 0 {
            return Err(ConfigError::ZeroLimit(name));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::rng_from_seed;
    use crate::testutil::{config, entries};

    #[test]
    fn invalid_settings_are_refused() {
        type Edit = fn(&mut Config);
        let edits: [(Edit, ConfigError); 5] = [
            (
                |c| c.election_timeout_ticks = 0,
                ConfigError::ZeroElectionTimeout,
            ),
            (
                |c| c.heartbeat_ticks = 10,
                ConfigError::BadHeartbeat {
                    heartbeat: 10,
                    election: 10,
                },
            ),
            (
                |c| c.heartbeat_ticks = 0,
                ConfigError::BadHeartbeat {
                    heartbeat: 0,
                    election: 10,
                },
            ),
            (
                |c| c.lease_ticks = Some(10),
                ConfigError::BadLease {
                    lease: 10,
                    election: 10,
                },
            ),
            (
                |c| c.max_append_entries = 0,
                ConfigError::ZeroLimit("max_append_entries"),
            ),
        ];
        for (edit, expected) in edits {
            let mut settings = config(1, 3);
            edit(&mut settings);
            let got = RaftNode::new(settings, DurableState::default(), rng_from_seed(0));
            assert_eq!(got.err(), Some(expected));
        }
    }

    #[test]
    fn a_term_lost_in_a_crash_is_recovered_from_the_log() {
        let durable = DurableState {
            hard_state: HardState {
                term: Term(2),
                voted_for: Some(NodeId(2)),
            },
            snapshot: None,
            entries: entries(1, &[2, 4]),
        };
        let mut node = RaftNode::new(config(1, 3), durable, rng_from_seed(0)).unwrap();
        assert_eq!(node.status().term, Term(4));
        assert_eq!(node.status().voted_for, None);
        let ready = node.step(Input::Tick);
        assert_eq!(ready.hard_state.map(|h| h.term), Some(Term(4)));
    }

    #[test]
    fn applied_never_passes_commit() {
        let mut node =
            RaftNode::new(config(1, 3), DurableState::default(), rng_from_seed(0)).unwrap();
        node.step(Input::Applied { index: LogIndex(9) });
        assert_eq!(node.status().applied_index, LogIndex::ZERO);
        assert_eq!(node.snapshot_meta(LogIndex(1)), None);
    }
}
