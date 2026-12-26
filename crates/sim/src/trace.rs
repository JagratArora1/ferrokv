//! The event trace: a hash over everything that happened, and the last few
//! events for failure reports.

use std::collections::VecDeque;
use std::fmt;
use std::hash::{Hash, Hasher};

use ferrokv_raft::{AppendResult, Envelope, LogIndex, Message, NodeId, Role, Term};

/// A hasher whose result is the same on every platform and Rust release,
/// unlike `DefaultHasher`. All integers are widened to 64 bits first, so
/// 32-bit targets agree with 64-bit ones. Not for untrusted keys.
#[derive(Debug, Clone)]
pub struct StableHasher(u64);

impl Default for StableHasher {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl StableHasher {
    /// Continues from an earlier [`Hasher::finish`] value.
    #[must_use]
    pub fn resume(state: u64) -> Self {
        Self(state)
    }
}

impl Hasher for StableHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b));
        }
    }

    fn write_u64(&mut self, value: u64) {
        // FNV-1a on 64-bit words, plus a shift so high bits reach low ones.
        let mixed = (self.0 ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 = mixed ^ (mixed >> 29);
    }

    fn write_u8(&mut self, value: u8) {
        self.write_u64(u64::from(value));
    }

    fn write_u16(&mut self, value: u16) {
        self.write_u64(u64::from(value));
    }

    fn write_u32(&mut self, value: u32) {
        self.write_u64(u64::from(value));
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    // Derived `Hash` impls write enum discriminants as `isize`.
    fn write_isize(&mut self, value: isize) {
        self.write_u64(value as i64 as u64);
    }
}

/// Which RPC a message is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MessageKind {
    /// `a` = last log index, `b` = last log term.
    PreVote,
    /// `ok` = granted.
    PreVoteResponse,
    /// `a` = last log index, `b` = last log term, `ok` = transfer.
    RequestVote,
    /// `ok` = granted.
    RequestVoteResponse,
    /// `a` = prev index, `b` = prev term, `c` = number of entries, `d` =
    /// leader commit.
    AppendEntries,
    /// `ok` = accepted, `a` = match index or conflict index.
    AppendEntriesResponse,
    /// `a` = last index, `b` = offset, `c` = bytes, `ok` = last chunk.
    InstallSnapshot,
    /// `a` = last index, `b` = next offset, `ok` = done.
    InstallSnapshotResponse,
    /// No fields.
    TimeoutNow,
    /// `a` = id of the read.
    ReadIndex,
    /// `a` = id of the read, `b` = index, `ok` = whether there is one.
    ReadIndexResponse,
}

/// The parts of a message worth tracing; `Copy`, so tracing is cheap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MessageSummary {
    /// Sender.
    pub from: NodeId,
    /// Receiver.
    pub to: NodeId,
    /// Term the envelope carries.
    pub term: Term,
    /// Which RPC; its docs say what the other fields hold.
    pub kind: MessageKind,
    /// See `kind`.
    pub a: u64,
    /// See `kind`.
    pub b: u64,
    /// See `kind`.
    pub c: u64,
    /// See `kind`.
    pub d: u64,
    /// See `kind`.
    pub ok: bool,
}

impl From<&Envelope> for MessageSummary {
    fn from(envelope: &Envelope) -> Self {
        let mut s = Self {
            from: envelope.from,
            to: envelope.to,
            term: envelope.term,
            kind: MessageKind::TimeoutNow,
            a: 0,
            b: 0,
            c: 0,
            d: 0,
            ok: false,
        };
        match &envelope.message {
            Message::PreVote {
                last_log_index,
                last_log_term,
            } => {
                s.kind = MessageKind::PreVote;
                (s.a, s.b) = (last_log_index.0, last_log_term.0);
            }
            Message::PreVoteResponse { granted } => {
                s.kind = MessageKind::PreVoteResponse;
                s.ok = *granted;
            }
            Message::RequestVote {
                last_log_index,
                last_log_term,
                transfer,
            } => {
                s.kind = MessageKind::RequestVote;
                (s.a, s.b, s.ok) = (last_log_index.0, last_log_term.0, *transfer);
            }
            Message::RequestVoteResponse { granted } => {
                s.kind = MessageKind::RequestVoteResponse;
                s.ok = *granted;
            }
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                ..
            } => {
                s.kind = MessageKind::AppendEntries;
                (s.a, s.b) = (prev_log_index.0, prev_log_term.0);
                (s.c, s.d) = (entries.len() as u64, leader_commit.0);
            }
            Message::AppendEntriesResponse { result, .. } => {
                s.kind = MessageKind::AppendEntriesResponse;
                (s.a, s.ok) = match result {
                    AppendResult::Accepted { match_index } => (match_index.0, true),
                    AppendResult::Rejected { conflict_index, .. } => (conflict_index.0, false),
                };
            }
            Message::InstallSnapshot {
                meta,
                offset,
                data,
                done,
            } => {
                s.kind = MessageKind::InstallSnapshot;
                (s.a, s.b) = (meta.last_index.0, *offset);
                (s.c, s.ok) = (data.len() as u64, *done);
            }
            Message::InstallSnapshotResponse {
                last_index,
                next_offset,
                done,
            } => {
                s.kind = MessageKind::InstallSnapshotResponse;
                (s.a, s.b, s.ok) = (last_index.0, *next_offset, *done);
            }
            Message::TimeoutNow => {}
            Message::ReadIndex { id, .. } => {
                s.kind = MessageKind::ReadIndex;
                s.a = *id;
            }
            Message::ReadIndexResponse { id, index, .. } => {
                s.kind = MessageKind::ReadIndexResponse;
                (s.a, s.b, s.ok) = (*id, index.unwrap_or_default().0, index.is_some());
            }
        }
        s
    }
}

impl fmt::Display for MessageSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { a, b, c, d, ok, .. } = self;
        write!(
            f,
            "{}->{} {} {:?}",
            self.from, self.to, self.term, self.kind
        )?;
        match self.kind {
            MessageKind::PreVote => write!(f, " last=({a},t{b})"),
            MessageKind::RequestVote => write!(f, " last=({a},t{b}) transfer={ok}"),
            MessageKind::PreVoteResponse | MessageKind::RequestVoteResponse => {
                write!(f, " granted={ok}")
            }
            MessageKind::AppendEntries => {
                write!(f, " prev=({a},t{b}) entries={c} commit={d}")
            }
            MessageKind::AppendEntriesResponse if *ok => write!(f, " match={a}"),
            MessageKind::AppendEntriesResponse => write!(f, " rejected conflict={a}"),
            MessageKind::InstallSnapshot => {
                write!(f, " last={a} offset={b} bytes={c} done={ok}")
            }
            MessageKind::InstallSnapshotResponse => write!(f, " last={a} next={b} done={ok}"),
            MessageKind::TimeoutNow => Ok(()),
            MessageKind::ReadIndex => write!(f, " read={a}"),
            MessageKind::ReadIndexResponse => write!(f, " read={a} index={b} ok={ok}"),
        }
    }
}

/// Something that happened in the world.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    /// A node's clock ticked. Hashed, but left out of failure reports.
    Tick {
        /// The node.
        node: NodeId,
    },
    /// A message arrived.
    Deliver(MessageSummary),
    /// A message was lost (random loss, cut link or dead receiver).
    Lose(MessageSummary),
    /// A write became durable.
    Synced {
        /// The node.
        node: NodeId,
        /// Operations in the write.
        ops: u64,
    },
    /// A node lost its volatile state.
    Crash {
        /// The node.
        node: NodeId,
        /// Operations of the interrupted write that reached the disk.
        kept: u64,
        /// Operations of the interrupted write that did not.
        lost: u64,
    },
    /// A node started from its durable state.
    Start {
        /// The node.
        node: NodeId,
    },
    /// A node changed role or term.
    Became {
        /// The node.
        node: NodeId,
        /// Its new role.
        role: Role,
        /// Its new term.
        term: Term,
    },
    /// A node's commit index moved.
    Commit {
        /// The node.
        node: NodeId,
        /// The new commit index.
        index: LogIndex,
    },
    /// A node applied an entry.
    Apply {
        /// The node.
        node: NodeId,
        /// The entry's index.
        index: LogIndex,
        /// The entry's term.
        term: Term,
    },
    /// A node replaced its state machine with a received snapshot.
    Restore {
        /// The node.
        node: NodeId,
        /// Last index covered.
        index: LogIndex,
    },
    /// A node compacted its log.
    Compact {
        /// The node.
        node: NodeId,
        /// Last index covered.
        index: LogIndex,
    },
    /// A client sent an operation.
    Call {
        /// Operation id.
        op: u64,
        /// Node it was sent to.
        node: NodeId,
        /// Whether it is a read.
        read: bool,
    },
    /// An operation succeeded.
    Return {
        /// Operation id.
        op: u64,
        /// Value read, or the value written.
        value: u64,
    },
    /// An operation certainly had no effect.
    Refused {
        /// Operation id.
        op: u64,
    },
    /// A client gave up; the operation may or may not take effect.
    Unknown {
        /// Operation id.
        op: u64,
    },
    /// A directed link stopped working.
    Cut {
        /// Sender side.
        from: NodeId,
        /// Receiver side.
        to: NodeId,
    },
    /// A directed link became slower.
    SlowDown {
        /// Sender side.
        from: NodeId,
        /// Receiver side.
        to: NodeId,
        /// Extra delay.
        ms: u64,
    },
    /// A directed link works again.
    Mend {
        /// Sender side.
        from: NodeId,
        /// Receiver side.
        to: NodeId,
    },
    /// Every link works again.
    Heal,
    /// A node's clock stopped.
    PauseClock {
        /// The node.
        node: NodeId,
        /// When it resumes.
        until: u64,
    },
    /// The leader was asked to hand over.
    Transfer {
        /// The leader.
        from: NodeId,
        /// The target.
        to: NodeId,
    },
    /// A membership change was proposed.
    ConfChange {
        /// Node it was proposed to.
        node: NodeId,
        /// Node it is about; for new voters, the first of them.
        subject: NodeId,
        /// 0 = add learner, 1 = promote, 2 = remove, 3 = set the voters.
        change: u8,
    },
    /// Random faults start again.
    FaultsBegin,
    /// Random faults are over.
    FaultsEnd,
}

/// `Role` has no `Hash`, so events are hashed by hand through this mirror.
impl Hash for EventKind {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut put = |tag: u64, a: u64, b: u64, c: u64| {
            state.write_u64(tag);
            state.write_u64(a);
            state.write_u64(b);
            state.write_u64(c);
        };
        match *self {
            Self::Tick { node } => put(0, node.0, 0, 0),
            Self::Deliver(m) => {
                put(1, 0, 0, 0);
                m.hash(state);
            }
            Self::Lose(m) => {
                put(2, 0, 0, 0);
                m.hash(state);
            }
            Self::Synced { node, ops } => put(3, node.0, ops, 0),
            Self::Crash { node, kept, lost } => put(4, node.0, kept, lost),
            Self::Start { node } => put(5, node.0, 0, 0),
            Self::Became { node, role, term } => {
                let role = match role {
                    Role::Follower => 0,
                    Role::PreCandidate => 1,
                    Role::Candidate => 2,
                    Role::Leader => 3,
                };
                put(6, node.0, role, term.0);
            }
            Self::Commit { node, index } => put(7, node.0, index.0, 0),
            Self::Apply { node, index, term } => put(8, node.0, index.0, term.0),
            Self::Restore { node, index } => put(9, node.0, index.0, 0),
            Self::Compact { node, index } => put(10, node.0, index.0, 0),
            Self::Call { op, node, read } => put(11, op, node.0, u64::from(read)),
            Self::Return { op, value } => put(12, op, value, 0),
            Self::Refused { op } => put(13, op, 0, 0),
            Self::Unknown { op } => put(14, op, 0, 0),
            Self::Cut { from, to } => put(15, from.0, to.0, 0),
            Self::Heal => put(16, 0, 0, 0),
            Self::PauseClock { node, until } => put(17, node.0, until, 0),
            Self::Transfer { from, to } => put(18, from.0, to.0, 0),
            Self::ConfChange {
                node,
                subject,
                change,
            } => put(19, node.0, subject.0, u64::from(change)),
            Self::SlowDown { from, to, ms } => put(21, from.0, to.0, ms),
            Self::Mend { from, to } => put(23, from.0, to.0, 0),
            Self::FaultsBegin => put(22, 0, 0, 0),
            Self::FaultsEnd => put(20, 0, 0, 0),
        }
    }
}

/// An event with its position and virtual time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    /// Position in the run, counting every event.
    pub seq: u64,
    /// Virtual time in ms.
    pub at: u64,
    /// What happened.
    pub kind: EventKind,
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{:<6} {:>6}ms  ", self.seq, self.at)?;
        match &self.kind {
            EventKind::Deliver(m) => write!(f, "deliver {m}"),
            EventKind::Lose(m) => write!(f, "lose    {m}"),
            other => write!(f, "{other:?}"),
        }
    }
}

/// Records events: a running hash of all, and the last `capacity` in full.
#[derive(Debug)]
pub struct Trace {
    count: u64,
    hasher: StableHasher,
    recent: VecDeque<Event>,
    capacity: usize,
}

impl Trace {
    /// An empty trace that keeps the last `capacity` events.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            count: 0,
            hasher: StableHasher::default(),
            recent: VecDeque::new(),
            capacity,
        }
    }

    /// Records one event and returns its sequence number.
    pub fn record(&mut self, at: u64, kind: EventKind) -> u64 {
        let seq = self.count;
        self.count += 1;
        self.hasher.write_u64(at);
        kind.hash(&mut self.hasher);
        if self.capacity > 0 && !matches!(kind, EventKind::Tick { .. }) {
            if self.recent.len() == self.capacity {
                self.recent.pop_front();
            }
            self.recent.push_back(Event { seq, at, kind });
        }
        seq
    }

    /// How many events were recorded.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Hash of every event so far. Two runs with equal hashes took the same
    /// steps.
    #[must_use]
    pub fn hash(&self) -> u64 {
        self.hasher.finish()
    }

    /// The most recent events, oldest first, without clock ticks.
    pub fn recent(&self) -> impl Iterator<Item = &Event> {
        self.recent.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_depends_on_events_order_and_time() {
        let hash = |events: &[(u64, u64)]| {
            let mut trace = Trace::new(4);
            for &(at, node) in events {
                trace.record(at, EventKind::Start { node: NodeId(node) });
            }
            trace.hash()
        };
        assert_eq!(hash(&[(1, 1), (2, 2)]), hash(&[(1, 1), (2, 2)]));
        assert_ne!(hash(&[(1, 1), (2, 2)]), hash(&[(1, 2), (2, 1)]));
        assert_ne!(hash(&[(1, 1)]), hash(&[(2, 1)]));
    }

    #[test]
    fn keeps_only_the_last_events_and_skips_ticks() {
        let mut trace = Trace::new(2);
        for i in 0..5 {
            trace.record(i, EventKind::Start { node: NodeId(i) });
            trace.record(i, EventKind::Tick { node: NodeId(i) });
        }
        let kept: Vec<u64> = trace.recent().map(|e| e.at).collect();
        assert_eq!(kept, [3, 4]);
        assert_eq!(trace.count(), 10);
    }

    /// Pins the hash function: a change would silently break the "native
    /// equals browser" comparison and recorded hashes.
    #[test]
    fn integers_hash_by_value_not_width() {
        let mut a = StableHasher::default();
        a.write_usize(7);
        let mut b = StableHasher::default();
        b.write_u64(7);
        assert_eq!(a.finish(), b.finish());
    }
}
