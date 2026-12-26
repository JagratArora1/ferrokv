//! Raft's safety properties (Figure 3), checked after every step.
//!
//! The checker keeps its own global record of the run (leaders, entries,
//! commits, applied entries) and compares each node with it, so a violation
//! is found even if the two nodes involved were never up at the same time.
//! Work per step is proportional to what changed, not to the log length: each
//! node's log is mirrored from its `Ready`s, and the mirror is compared with
//! the real log in full every [`FULL_CHECK_EVERY`] steps and at the end.
//!
//! Log matching is checked by induction: every entry seen anywhere is
//! registered under `(term, index)` with its contents and the term of the
//! entry before it. If all logs agree with that register, two logs that share
//! an entry share everything before it.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry as Slot;
use std::fmt;

use ferrokv_raft::{
    AppendResult, Entry, Envelope, LogIndex, Membership, Message, NodeId, Ready, Role, Status, Term,
};
use thiserror::Error;

use crate::config::Checks;
use crate::disk::Disk;

/// How many steps of a node pass between full comparisons of its log.
pub const FULL_CHECK_EVERY: u32 = 128;

/// Which property broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ViolationKind {
    /// Two leaders in one term (§5.2).
    ElectionSafety,
    /// A leader changed or dropped its own entries (§5.3).
    LeaderAppendOnly,
    /// Two logs share an entry but differ before or at it (§5.3).
    LogMatching,
    /// A leader lacks an entry committed in an earlier term (§5.4).
    LeaderCompleteness,
    /// Two nodes committed or applied different entries at one index
    /// (§5.4.3).
    StateMachineSafety,
    /// A node voted for two candidates in one term (§5.2).
    DoubleVote,
    /// An entry was declared committed without a durable majority, or by
    /// counting replicas of an old term's entry only (§5.4.2).
    CommitRule,
    /// The core broke its contract with the driver (docs on `Ready`).
    DriverContract,
    /// A client was told something false.
    ClientContract,
    /// No order of the client operations explains what they returned.
    Linearizability,
    /// No progress although faults have ended.
    Liveness,
}

impl ViolationKind {
    /// A violation of this kind with an explanation.
    #[must_use]
    pub fn because(self, detail: impl Into<String>) -> Violation {
        Violation {
            kind: self,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ViolationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ElectionSafety => "election safety",
            Self::LeaderAppendOnly => "leader append-only",
            Self::LogMatching => "log matching",
            Self::LeaderCompleteness => "leader completeness",
            Self::StateMachineSafety => "state machine safety",
            Self::DoubleVote => "one vote per term",
            Self::CommitRule => "commit rule",
            Self::DriverContract => "driver contract",
            Self::ClientContract => "client contract",
            Self::Linearizability => "linearizability",
            Self::Liveness => "liveness",
        })
    }
}

/// A property that did not hold.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind} violated: {detail}")]
pub struct Violation {
    /// Which property.
    pub kind: ViolationKind,
    /// What was observed.
    pub detail: String,
}

/// Result of a check.
pub type Checked = Result<(), Violation>;

/// The checker's copy of one running node.
#[derive(Debug, Default)]
struct Track {
    /// Last index covered by the node's snapshot.
    base: LogIndex,
    /// Terms of the entries after `base`.
    terms: Vec<Term>,
    term: Term,
    leading: bool,
    commit: LogIndex,
    /// Last index handed out in `Ready::committed` or a snapshot.
    delivered: LogIndex,
    applied: LogIndex,
    /// In effect after the last step. A leader that commits a joint
    /// configuration moves on to the final one in the same step, so the one
    /// after the step does not show which majorities it needed.
    membership: Membership,
    steps: u32,
}

impl Track {
    fn last_index(&self) -> LogIndex {
        LogIndex(self.base.0 + self.terms.len() as u64)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        term_at(self.base, &self.terms, index)
    }
}

/// Term at `index` in a log that starts after `base`.
fn term_at(base: LogIndex, terms: &[Term], index: LogIndex) -> Option<Term> {
    let offset = index.0.checked_sub(base.0 + 1)?;
    terms.get(usize::try_from(offset).ok()?).copied()
}

/// A leader and its log when it was elected.
#[derive(Debug)]
struct Reign {
    node: NodeId,
    base: LogIndex,
    terms: Vec<Term>,
}

#[derive(Debug)]
struct Registered {
    prev_term: Term,
    entry: Entry,
}

#[derive(Debug, Clone, Copy)]
struct Commit {
    /// Term of the entry.
    term: Term,
    /// Term of the leader that committed it.
    by: Term,
}

#[derive(Debug)]
struct Applied {
    entry: Entry,
    /// State machine digest after this entry.
    digest: u64,
}

/// Checks a whole run. Feed it every step of every node.
#[derive(Debug)]
pub struct Checker {
    checks: Checks,
    tracks: BTreeMap<NodeId, Track>,
    reigns: BTreeMap<Term, Reign>,
    entries: BTreeMap<(Term, LogIndex), Registered>,
    /// Committed entries; index `i` is at position `i - 1`.
    commits: Vec<Commit>,
    /// Applied entries; index `i` is at position `i - 1`.
    applied: Vec<Applied>,
    votes: BTreeMap<(NodeId, Term), NodeId>,
}

impl Checker {
    /// A checker for a run that starts from empty nodes.
    #[must_use]
    pub fn new(checks: Checks) -> Self {
        Self {
            checks,
            tracks: BTreeMap::new(),
            reigns: BTreeMap::new(),
            entries: BTreeMap::new(),
            commits: Vec::new(),
            applied: Vec::new(),
            votes: BTreeMap::new(),
        }
    }

    /// Highest index known committed anywhere.
    #[must_use]
    pub fn committed_index(&self) -> LogIndex {
        LogIndex(self.commits.len() as u64)
    }

    /// The leader of every term that had one.
    pub fn leaders(&self) -> impl Iterator<Item = (Term, NodeId)> + '_ {
        self.reigns.iter().map(|(term, reign)| (*term, reign.node))
    }

    /// How many terms had a leader.
    #[must_use]
    pub fn elections(&self) -> u64 {
        self.reigns.len() as u64
    }

    /// Term of the committed entry at `index` (0 at index 0).
    fn committed_term(&self, index: LogIndex) -> Option<Term> {
        match index.prev() {
            None => Some(Term::ZERO),
            Some(i) => Some(self.commits.get(usize::try_from(i.0).ok()?)?.term),
        }
    }

    /// A node started, or restarted, from `disk`.
    ///
    /// # Errors
    ///
    /// Reports a node that does not resume from its durable state.
    pub fn on_start(&mut self, status: &Status, log: &[Entry], disk: &Disk) -> Checked {
        let base = disk.snapshot_index();
        let durable = disk.state();
        if status.term != durable.hard_state.term
            || status.voted_for != durable.hard_state.voted_for
            || log != durable.entries.as_slice()
            || status.snapshot_index != base
        {
            return Err(ViolationKind::DriverContract.because(format!(
                "{} did not resume from its durable state: {status:?}",
                status.id
            )));
        }
        let mut track = Track {
            base,
            term: status.term,
            commit: base,
            delivered: base,
            applied: base,
            membership: status.membership.clone(),
            ..Track::default()
        };
        for entry in log {
            self.register(status.id, &mut track, entry)?;
        }
        self.tracks.insert(status.id, track);
        Ok(())
    }

    /// A node stopped. Its log is no longer compared until it restarts.
    pub fn on_crash(&mut self, node: NodeId) {
        self.tracks.remove(&node);
    }

    /// A node took one step, giving `ready` and leaving it at `status` with
    /// `log`. `durable(n, i, t)` says whether node `n` has the entry `(i, t)`
    /// on disk.
    ///
    /// # Errors
    ///
    /// Reports the first property this step broke.
    pub fn on_step(
        &mut self,
        status: &Status,
        log: &[Entry],
        ready: &Ready,
        durable: impl Fn(NodeId, LogIndex, Term) -> bool,
    ) -> Checked {
        // Taken out while in use, so the global records can be borrowed too.
        let Some(mut track) = self.tracks.remove(&status.id) else {
            return Err(ViolationKind::DriverContract
                .because(format!("{} stepped while it was down", status.id)));
        };
        let result = self.check_step(&mut track, status, log, ready, durable);
        self.tracks.insert(status.id, track);
        result
    }

    fn check_step(
        &mut self,
        track: &mut Track,
        status: &Status,
        log: &[Entry],
        ready: &Ready,
        durable: impl Fn(NodeId, LogIndex, Term) -> bool,
    ) -> Checked {
        let node = status.id;
        if status.term < track.term {
            return Err(ViolationKind::DriverContract.because(format!(
                "{node} went back from {} to {}",
                track.term, status.term
            )));
        }
        let leads = status.role == Role::Leader;
        let led = track.leading;
        let same_reign = led && leads && status.term == track.term;
        self.follow_log(track, status, ready, same_reign)?;
        track.steps += 1;
        if track.steps.is_multiple_of(FULL_CHECK_EVERY) {
            self.compare_log(track, node, log, same_reign)?;
        } else {
            check_shape(track, status, log, same_reign)?;
        }
        if leads && !same_reign {
            self.on_elected(track, status)?;
        }
        track.leading = leads;
        track.term = status.term;
        self.on_commit(track, status, led || leads, durable)?;
        if track.membership != status.membership {
            track.membership.clone_from(&status.membership);
        }
        self.check_delivery(track, node, ready)
    }

    /// Applies the log changes in `ready` to the mirror.
    fn follow_log(
        &mut self,
        track: &mut Track,
        status: &Status,
        ready: &Ready,
        same_reign: bool,
    ) -> Checked {
        let node = status.id;
        if let Some(snapshot) = &ready.snapshot {
            if same_reign {
                return Err(ViolationKind::LeaderAppendOnly
                    .because(format!("{node} installed a snapshot while leading")));
            }
            let (index, term) = (snapshot.meta.last_index, snapshot.meta.last_term);
            if self.committed_term(index) != Some(term) {
                return Err(ViolationKind::StateMachineSafety.because(format!(
                    "{node} got a snapshot up to ({index}, {term}), which never committed"
                )));
            }
            if index <= track.delivered {
                return Err(ViolationKind::DriverContract.because(format!(
                    "{node} installed a snapshot at {index}, behind its state at {}",
                    track.delivered
                )));
            }
            track.base = index;
            track.terms.clear();
            track.delivered = index;
        }
        if status.snapshot_index > track.base {
            let index = status.snapshot_index;
            if index > track.delivered || index > track.last_index() {
                return Err(ViolationKind::DriverContract.because(format!(
                    "{node} compacted up to {index}, past what it handed out"
                )));
            }
            let covered = usize::try_from(index.0 - track.base.0).unwrap_or(usize::MAX);
            track.terms.drain(..covered);
            track.base = index;
        }
        if let Some(from) = ready.truncate_from
            && from <= track.last_index()
        {
            if same_reign {
                return Err(ViolationKind::LeaderAppendOnly.because(format!(
                    "{node} dropped its entries from {from} on while leading {}",
                    status.term
                )));
            }
            if from <= track.commit {
                return Err(ViolationKind::StateMachineSafety.because(format!(
                    "{node} dropped entries from {from} on but had committed up to {}",
                    track.commit
                )));
            }
            let keep = usize::try_from(from.0 - track.base.0 - 1).unwrap_or(usize::MAX);
            track.terms.truncate(keep);
        }
        for entry in &ready.entries {
            self.register(node, track, entry)?;
        }
        Ok(())
    }

    /// Appends `entry` to the mirror and compares it with every log so far.
    fn register(&mut self, node: NodeId, track: &mut Track, entry: &Entry) -> Checked {
        let expected = track.last_index().next();
        if entry.index != expected {
            return Err(ViolationKind::DriverContract.because(format!(
                "{node} appended {} where {expected} was next",
                entry.index
            )));
        }
        let prev_term = match track.terms.last() {
            Some(term) => *term,
            None => self.committed_term(track.base).ok_or_else(|| {
                ViolationKind::StateMachineSafety.because(format!(
                    "{node} has a snapshot up to {}, which never committed",
                    track.base
                ))
            })?,
        };
        if entry.term < prev_term {
            return Err(ViolationKind::LogMatching.because(format!(
                "{node} has {} at {} after an entry of {prev_term}",
                entry.term, entry.index
            )));
        }
        match self.entries.entry((entry.term, entry.index)) {
            Slot::Vacant(slot) => {
                slot.insert(Registered {
                    prev_term,
                    entry: entry.clone(),
                });
            }
            Slot::Occupied(slot) => {
                let known = slot.get();
                if known.prev_term != prev_term || known.entry != *entry {
                    return Err(ViolationKind::LogMatching.because(format!(
                        "{node} has {entry:?} after {prev_term}, another log has {:?} after {}",
                        known.entry, known.prev_term
                    )));
                }
            }
        }
        track.terms.push(entry.term);
        Ok(())
    }

    /// Compares the mirror with the whole log.
    fn compare_log(&self, track: &Track, node: NodeId, log: &[Entry], same_reign: bool) -> Checked {
        let intact = log.len() == track.terms.len()
            && log.iter().zip(&track.terms).zip(1..).all(|((e, t), i)| {
                e.index.0 == track.base.0 + i
                    && e.term == *t
                    && self
                        .entries
                        .get(&(e.term, e.index))
                        .is_some_and(|known| known.entry == *e)
            });
        if intact {
            Ok(())
        } else {
            Err(silent_change(node, same_reign))
        }
    }

    /// Checks election safety and leader completeness for a new leader.
    fn on_elected(&mut self, track: &Track, status: &Status) -> Checked {
        let (node, term) = (status.id, status.term);
        if let Some(reign) = self.reigns.get(&term) {
            return Err(ViolationKind::ElectionSafety.because(format!(
                "{node} leads {term}, which {} already led",
                reign.node
            )));
        }
        let reign = Reign {
            node,
            base: track.base,
            terms: track.terms.clone(),
        };
        for (commit, i) in self.commits.iter().zip(1..) {
            if commit.by < term {
                reign.check_has(LogIndex(i), *commit, term)?;
            }
        }
        self.reigns.insert(term, reign);
        Ok(())
    }

    /// Follows the node's commit index and records new commits.
    fn on_commit(
        &mut self,
        track: &mut Track,
        status: &Status,
        may_commit: bool,
        durable: impl Fn(NodeId, LogIndex, Term) -> bool,
    ) -> Checked {
        let (node, new) = (status.id, status.commit_index);
        if new == track.commit {
            return Ok(());
        }
        if new < track.commit || new > track.last_index() {
            return Err(ViolationKind::DriverContract.because(format!(
                "{node} moved its commit index from {} to {new} with a log up to {}",
                track.commit,
                track.last_index()
            )));
        }
        let global = self.committed_index();
        for i in track.commit.0 + 1..=new.0 {
            let index = LogIndex(i);
            // Entries behind the snapshot were compared when it was made.
            let Some(term) = track.term_at(index) else {
                continue;
            };
            match self.committed_term(index) {
                Some(known) if known == term => {}
                Some(known) => {
                    return Err(ViolationKind::StateMachineSafety.because(format!(
                        "{node} committed {term} at {index}, where {known} had committed"
                    )));
                }
                None => {
                    if self.checks.commit_rules {
                        check_majority(
                            node,
                            &track.membership,
                            (index, term),
                            may_commit,
                            &durable,
                        )?;
                    }
                    self.record_commit(index, term, status.term)?;
                }
            }
        }
        if self.checks.commit_rules && new > global && track.term_at(new) != Some(status.term) {
            return Err(ViolationKind::CommitRule.because(format!(
                "{node} committed up to {new} in {}, but that entry is older (§5.4.2)",
                status.term
            )));
        }
        track.commit = new;
        Ok(())
    }

    fn record_commit(&mut self, index: LogIndex, term: Term, by: Term) -> Checked {
        let commit = Commit { term, by };
        // Leaders of later terms may already exist if this one is slow.
        for (later, reign) in self.reigns.range(by.next()..) {
            reign.check_has(index, commit, *later)?;
        }
        self.commits.push(commit);
        Ok(())
    }

    /// `Ready::committed` hands out each committed entry once, in order.
    fn check_delivery(&self, track: &mut Track, node: NodeId, ready: &Ready) -> Checked {
        for entry in &ready.committed {
            let expected = track.delivered.next();
            if entry.index != expected || entry.index > track.commit {
                return Err(ViolationKind::DriverContract.because(format!(
                    "{node} handed out {} to apply, expected {expected} with commit index {}",
                    entry.index, track.commit
                )));
            }
            if self.committed_term(entry.index) != Some(entry.term) {
                return Err(ViolationKind::StateMachineSafety.because(format!(
                    "{node} handed out {entry:?}, which is not what committed there"
                )));
            }
            track.delivered = entry.index;
        }
        Ok(())
    }

    /// A node applied `entry`, which left its state machine at `digest`.
    /// Returns whether it is the first node to apply this index.
    ///
    /// # Errors
    ///
    /// Reports state machine safety violations and gaps.
    pub fn on_apply(
        &mut self,
        node: NodeId,
        entry: &Entry,
        digest: u64,
    ) -> Result<bool, Violation> {
        if let Some(track) = self.tracks.get_mut(&node) {
            if entry.index != track.applied.next() {
                return Err(ViolationKind::DriverContract.because(format!(
                    "{node} applied {} after {}",
                    entry.index, track.applied
                )));
            }
            track.applied = entry.index;
        }
        let position = usize::try_from(entry.index.0.saturating_sub(1)).unwrap_or(usize::MAX);
        match self.applied.get(position) {
            Some(first) if first.entry == *entry && first.digest == digest => Ok(false),
            Some(first) => Err(ViolationKind::StateMachineSafety.because(format!(
                "{node} applied {entry:?}, another node applied {:?}",
                first.entry
            ))),
            None if position == self.applied.len() => {
                self.applied.push(Applied {
                    entry: entry.clone(),
                    digest,
                });
                Ok(true)
            }
            None => Err(ViolationKind::StateMachineSafety.because(format!(
                "{node} applied {} before anyone applied the entry in front of it",
                entry.index
            ))),
        }
    }

    /// A node restored its state machine from a snapshot up to `index`.
    ///
    /// # Errors
    ///
    /// Reports a snapshot whose state differs from applying the log.
    pub fn on_restore(&mut self, node: NodeId, index: LogIndex, digest: u64) -> Checked {
        let position = index.prev().and_then(|i| usize::try_from(i.0).ok());
        let expected = position.and_then(|p| self.applied.get(p)).map(|a| a.digest);
        if expected != Some(digest) {
            return Err(ViolationKind::StateMachineSafety.because(format!(
                "{node} restored a snapshot at {index} that differs from the applied log"
            )));
        }
        if let Some(track) = self.tracks.get_mut(&node) {
            track.applied = index;
        }
        Ok(())
    }

    /// A message is about to leave `envelope.from`, whose disk is `disk`.
    ///
    /// # Errors
    ///
    /// Reports a second vote in a term, and promises that are not durable.
    pub fn on_send(&mut self, envelope: &Envelope, disk: &Disk) -> Checked {
        let (from, to, term) = (envelope.from, envelope.to, envelope.term);
        let vote = match &envelope.message {
            // Asking for votes implies voting for oneself.
            Message::RequestVote { .. } => Some(from),
            Message::RequestVoteResponse { granted: true } => Some(to),
            _ => None,
        };
        let hard_state = disk.state().hard_state;
        // Pre-votes speak about a term the sender has not entered. A write
        // shared with later steps may have stored a newer state already.
        let durable = match &envelope.message {
            Message::PreVote { .. } | Message::PreVoteResponse { .. } => true,
            _ if hard_state.term != term => hard_state.term > term,
            Message::AppendEntriesResponse {
                result: AppendResult::Accepted { match_index },
                ..
            } => *match_index <= disk.last_index(),
            _ => vote.is_none() || hard_state.voted_for == vote,
        };
        if !durable {
            return Err(ViolationKind::DriverContract.because(format!(
                "{from} sent {envelope:?} but only {hard_state:?} and entries up to {} \
                 are durable",
                disk.last_index()
            )));
        }
        if self.checks.votes
            && let Some(candidate) = vote
        {
            let first = *self.votes.entry((from, term)).or_insert(candidate);
            if first != candidate {
                return Err(ViolationKind::DoubleVote.because(format!(
                    "{from} voted for {first} and {candidate} in {term}"
                )));
            }
        }
        Ok(())
    }

    /// Compares `node`'s whole log with the mirror now.
    ///
    /// # Errors
    ///
    /// Reports a log that changed without a matching `Ready`.
    pub fn check_full_log(&self, node: NodeId, log: &[Entry]) -> Checked {
        match self.tracks.get(&node) {
            Some(track) => self.compare_log(track, node, log, track.leading),
            None => Ok(()),
        }
    }
}

impl Reign {
    fn check_has(&self, index: LogIndex, commit: Commit, term: Term) -> Checked {
        if index <= self.base || term_at(self.base, &self.terms, index) == Some(commit.term) {
            return Ok(());
        }
        Err(ViolationKind::LeaderCompleteness.because(format!(
            "{} was elected in {term} without the entry ({index}, {}) committed in {}",
            self.node, commit.term, commit.by
        )))
    }
}

/// The cheap part of comparing mirror and log: length and last entry.
fn check_shape(track: &Track, status: &Status, log: &[Entry], same_reign: bool) -> Checked {
    let last = log.last().map(|e| (e.index, e.term));
    let expected = track.terms.last().map(|t| (track.last_index(), *t));
    if log.len() != track.terms.len()
        || last != expected
        || status.last_index != track.last_index()
        || status.snapshot_index != track.base
    {
        return Err(silent_change(status.id, same_reign));
    }
    Ok(())
}

fn silent_change(node: NodeId, same_reign: bool) -> Violation {
    if same_reign {
        ViolationKind::LeaderAppendOnly
            .because(format!("{node} changed existing entries while leading"))
    } else {
        ViolationKind::DriverContract
            .because(format!("{node} changed its log without telling the driver"))
    }
}

/// A leader may commit `(index, term)` only once a majority of its current
/// configuration, or of both halves of a joint one (§6), stores it durably
/// (§5.3, §5.4.2).
fn check_majority(
    node: NodeId,
    membership: &Membership,
    (index, term): (LogIndex, Term),
    may_commit: bool,
    durable: impl Fn(NodeId, LogIndex, Term) -> bool,
) -> Checked {
    if !may_commit {
        return Err(ViolationKind::CommitRule.because(format!(
            "{node} committed ({index}, {term}) without leading, before any leader did"
        )));
    }
    if !membership.is_quorum(|voter| durable(voter, index, term)) {
        let voters = membership.members().filter(|&id| membership.is_voter(id));
        let (holders, others): (Vec<_>, Vec<_>) = voters.partition(|&v| durable(v, index, term));
        return Err(ViolationKind::CommitRule.because(format!(
            "{node} committed ({index}, {term}) with durable copies on {holders:?} but not on \
             {others:?}"
        )));
    }
    Ok(())
}
