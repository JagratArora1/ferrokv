//! A small cluster under a random schedule of ticks, reordering, loss,
//! duplication, slow disks and crashes, checked against the safety properties
//! of Figure 3 after every step. The full simulator lives in `ferrokv-sim`;
//! this one keeps the core honest on its own.

use std::collections::BTreeMap;
use std::sync::Arc;

use ferrokv_raft::{
    ConfChange, Config, DurableState, Entry, Envelope, Input, LogIndex, Membership, Message,
    NodeId, ProposalId, RaftNode, ReadId, Ready, Role, Snapshot, Term, rng_from_seed,
};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Action {
    Tick(usize),
    Deliver(usize),
    Drop(usize),
    Duplicate(usize),
    Propose(usize),
    /// Reports the oldest unreported fsync of a node.
    Persisted(usize),
    Restart(usize),
    Read(usize),
    /// Snapshots a node's state machine and compacts its log.
    Compact(usize),
    /// Cuts one node off, or reconnects the one that is.
    Isolate(usize),
    /// Asks the leader for a membership change.
    Change(usize),
    /// Asks the leader to hand over to some node.
    Transfer(usize),
}

fn action() -> impl Strategy<Value = Action> {
    let n = any::<usize>();
    prop_oneof![
        30 => n.prop_map(Action::Tick),
        50 => n.prop_map(Action::Deliver),
        3 => n.prop_map(Action::Drop),
        3 => n.prop_map(Action::Duplicate),
        8 => n.prop_map(Action::Propose),
        10 => n.prop_map(Action::Persisted),
        1 => n.prop_map(Action::Restart),
        8 => n.prop_map(Action::Read),
        6 => n.prop_map(Action::Compact),
        1 => n.prop_map(Action::Isolate),
        4 => n.prop_map(Action::Change),
        1 => n.prop_map(Action::Transfer),
    ]
}

struct Cluster {
    /// Voters at the start. Two more nodes wait to be added.
    size: u64,
    seed: u64,
    nodes: Vec<RaftNode>,
    disks: Vec<DurableState>,
    acks: Vec<Vec<(LogIndex, Term)>>,
    applied: Vec<Vec<Entry>>,
    network: Vec<Envelope>,
    leaders: BTreeMap<Term, NodeId>,
    /// Every entry any node applied, by index.
    committed: Vec<Entry>,
    proposals: u64,
    /// How much was committed when each read arrived; it must see all of it.
    reads: Vec<usize>,
    reads_served: usize,
    isolated: Option<usize>,
    /// Turns leases on and ticks all nodes together: leases are only safe
    /// while clocks run at about the same speed (thesis §6.4.1).
    lease: Option<u64>,
    #[cfg(feature = "fault-injection")]
    fault: Option<ferrokv_raft::Fault>,
}

impl Cluster {
    fn new(size: u64, seed: u64, lease: Option<u64>) -> Self {
        let n = size as usize + 2;
        let mut cluster = Self {
            size,
            seed,
            nodes: Vec::new(),
            disks: vec![DurableState::default(); n],
            acks: vec![Vec::new(); n],
            applied: vec![Vec::new(); n],
            network: Vec::new(),
            leaders: BTreeMap::new(),
            committed: Vec::new(),
            proposals: 0,
            reads: Vec::new(),
            reads_served: 0,
            isolated: None,
            lease,
            #[cfg(feature = "fault-injection")]
            fault: None,
        };
        for i in 0..n {
            let node = cluster.boot(i);
            cluster.nodes.push(node);
        }
        cluster
    }

    fn boot(&mut self, i: usize) -> RaftNode {
        self.seed = self.seed.wrapping_add(1);
        let members = if (i as u64) < self.size {
            Membership::from_voters((1..=self.size).map(NodeId))
        } else {
            Membership::default()
        };
        let mut config = Config::new(NodeId(i as u64 + 1), members);
        config.max_append_entries = 3;
        config.max_inflight_appends = 2;
        config.snapshot_chunk_bytes = 5;
        config.lease_ticks = self.lease;
        #[allow(unused_mut, reason = "mutated only with fault-injection")]
        let mut node = RaftNode::new(config, self.disks[i].clone(), rng_from_seed(self.seed))
            .expect("what a node persisted is a valid state");
        #[cfg(feature = "fault-injection")]
        if let Some(fault) = self.fault {
            node.inject_fault(fault);
        }
        node
    }

    fn run(&mut self, action: &Action) {
        let n = self.nodes.len();
        match *action {
            Action::Tick(_) if self.lease.is_some() => {
                for i in 0..n {
                    self.step(i, Input::Tick);
                }
            }
            Action::Tick(i) => self.step(i % n, Input::Tick),
            Action::Deliver(k) if !self.network.is_empty() => {
                let envelope = self.network.swap_remove(k % self.network.len());
                self.deliver(envelope);
            }
            Action::Drop(k) if !self.network.is_empty() => {
                self.network.swap_remove(k % self.network.len());
            }
            Action::Duplicate(k) if !self.network.is_empty() => {
                let copy = self.network[k % self.network.len()].clone();
                self.network.push(copy);
            }
            Action::Propose(i) => {
                self.proposals += 1;
                let id = ProposalId(self.proposals);
                let data = self.proposals.to_le_bytes().to_vec();
                self.step(i % n, Input::Propose { id, data });
            }
            Action::Persisted(i) => self.report_fsync(i % n),
            Action::Restart(i) => {
                let i = i % n;
                self.acks[i].clear();
                let start = self.disks[i].snapshot.as_ref();
                self.applied[i].truncate(start.map_or(0, |s| s.meta.last_index.0 as usize));
                self.nodes[i] = self.boot(i);
            }
            Action::Read(i) => {
                self.reads.push(self.committed.len());
                let id = ReadId(self.reads.len() as u64 - 1);
                self.step(i % n, Input::ReadIndex { id });
            }
            Action::Compact(i) => self.compact(i % n),
            Action::Isolate(i) => {
                self.isolated = match self.isolated {
                    None => Some(i % n),
                    Some(_) => None,
                };
            }
            Action::Change(k) => {
                if let Some(leader) = self.leader() {
                    self.change(leader, k);
                }
            }
            Action::Transfer(k) => {
                if let Some(leader) = self.leader() {
                    let to = NodeId((k % n) as u64 + 1);
                    self.step(leader, Input::TransferLeader { to });
                }
            }
            _ => {}
        }
    }

    /// Adds, promotes or removes the node that `k` picks, whichever fits, or
    /// makes it and node 1 the only voters.
    fn change(&mut self, leader: usize, k: usize) {
        let id = NodeId((k % self.nodes.len()) as u64 + 1);
        let membership = self.nodes[leader].status().membership;
        let change = if membership.learners.contains_key(&id) && k / self.nodes.len() % 2 == 1 {
            ConfChange::SetVoters([NodeId(1), id].into())
        } else if membership.learners.contains_key(&id) {
            ConfChange::Promote(id)
        } else if membership.contains(id) {
            ConfChange::Remove(id)
        } else {
            let addr = String::new();
            ConfChange::AddLearner { id, addr }
        };
        let id = ProposalId(0);
        self.step(leader, Input::ProposeConfChange { id, change });
    }

    /// Snapshots half of what node `i` applied since its last snapshot, in
    /// the order the driver must follow: disk first, then the core.
    fn compact(&mut self, i: usize) {
        let base = self.nodes[i].status().snapshot_index.0 as usize;
        let index = (base + self.applied[i].len()).div_ceil(2);
        if index <= base {
            return;
        }
        let data = state_at(index);
        let index = LogIndex(index as u64);
        let meta = self.nodes[i]
            .snapshot_meta(index)
            .expect("applied entries can be snapshotted");
        self.disks[i].snapshot = Some(Snapshot {
            meta,
            data: Arc::new(data.clone()),
        });
        self.disks[i].entries.retain(|e| e.index > index);
        self.step(i, Input::Compact { index, data });
        assert_eq!(self.nodes[i].status().snapshot_index, index);
    }

    fn deliver(&mut self, envelope: Envelope) {
        let (from, to) = (envelope.from.0 as usize - 1, envelope.to.0 as usize - 1);
        if self.isolated == Some(from) || self.isolated == Some(to) {
            return;
        }
        self.step(to, Input::Message(envelope));
    }

    fn report_fsync(&mut self, i: usize) {
        if !self.acks[i].is_empty() {
            let (index, term) = self.acks[i].remove(0);
            self.step(i, Input::Persisted { index, term });
        }
    }

    fn step(&mut self, i: usize, input: Input) {
        let before = self.nodes[i].status();
        let ready = self.nodes[i].step(input);
        let after = self.nodes[i].status();
        // An append from a newer leader may depose this one and truncate its
        // log in the same step, so only a leader that stays one is bound.
        if (before.role, after.role) == (Role::Leader, Role::Leader) && before.term == after.term {
            assert_eq!(ready.truncate_from, None, "leader append-only");
        }
        self.handle(i, ready);
        self.check(i);
    }

    fn handle(&mut self, i: usize, ready: Ready) {
        let disk = &mut self.disks[i];
        if let Some(snapshot) = ready.snapshot {
            let index = snapshot.meta.last_index;
            let at = index.0 as usize;
            assert!(at > self.applied[i].len(), "snapshots only move forward");
            assert_eq!(*snapshot.data, state_at(at), "snapshot bytes are intact");
            assert_eq!(snapshot.meta.last_term, self.committed[at - 1].term);
            self.applied[i] = self.committed[..at].to_vec();
            disk.entries.clear();
            disk.snapshot = Some(snapshot);
        }
        if let Some(hard_state) = ready.hard_state {
            disk.hard_state = hard_state;
        }
        if let Some(from) = ready.truncate_from {
            let base = disk.snapshot.as_ref().map(|s| s.meta.last_index);
            assert!(Some(from) > base, "a snapshot is never truncated");
            disk.entries.retain(|e| e.index < from);
        }
        if let Some(last) = ready.entries.last() {
            self.acks[i].push((last.index, last.term));
        }
        disk.entries.extend(ready.entries);
        let newest = disk.entries.last().map_or(Term::ZERO, |e| e.term);
        assert!(newest <= disk.hard_state.term, "entries of an unknown term");
        self.network.extend(ready.messages);
        for entry in ready.committed {
            let applied = &mut self.applied[i];
            assert_eq!(entry.index.0, applied.len() as u64 + 1, "in order, once");
            // State machine safety: one entry per index, for ever.
            match self.committed.get(applied.len()) {
                Some(known) => assert_eq!(known, &entry, "state machine safety"),
                None => self.committed.push(entry.clone()),
            }
            applied.push(entry);
        }
        for read in ready.read_states {
            let must_see = self.reads[read.id.0 as usize];
            assert!(read.index.0 as usize >= must_see, "stale read");
            self.reads_served += 1;
        }
        let index = LogIndex(self.applied[i].len() as u64);
        self.nodes[i].step(Input::Applied { index });
    }

    fn check(&mut self, i: usize) {
        let status = self.nodes[i].status();
        let log = self.nodes[i].log_entries();
        assert_eq!(log, self.disks[i].entries, "memory and disk agree");
        if status.role == Role::Leader {
            let leader = *self.leaders.entry(status.term).or_insert(status.id);
            assert_eq!(leader, status.id, "election safety");
            // Entries applied anywhere were committed in an earlier or the
            // same term; only the newest leader must hold all of them.
            if self.leaders.keys().next_back() == Some(&status.term) {
                let base = status.snapshot_index.0 as usize;
                assert!(base <= self.committed.len(), "leader completeness");
                assert!(
                    log.starts_with(&self.committed[base..]),
                    "leader completeness"
                );
            }
        }
        for other in &self.nodes {
            // Compare from the first index both still hold.
            let first = |log: &[Entry]| log.first().map_or(0, |e| e.index.0);
            let theirs = other.log_entries();
            let start = first(log).max(first(theirs));
            let from_start = |log| tail(log, start);
            let (log, theirs) = (from_start(log), from_start(theirs));
            let shared = log.iter().zip(theirs).rposition(|(a, b)| a.term == b.term);
            if let Some(last) = shared {
                assert_eq!(log[..=last], theirs[..=last], "log matching");
            }
        }
    }

    /// A fair network and prompt disks for `ticks` ticks.
    fn settle(&mut self, ticks: usize) {
        self.isolated = None;
        for _ in 0..ticks {
            for i in 0..self.nodes.len() {
                self.step(i, Input::Tick);
            }
            for _ in 0..10 {
                for i in 0..self.nodes.len() {
                    while !self.acks[i].is_empty() {
                        self.report_fsync(i);
                    }
                }
                for envelope in std::mem::take(&mut self.network) {
                    self.deliver(envelope);
                }
            }
        }
    }

    fn leader(&self) -> Option<usize> {
        self.nodes
            .iter()
            .position(|n| n.status().role == Role::Leader)
    }
}

/// The state machine after `index` entries, long enough for several chunks.
fn state_at(index: usize) -> Vec<u8> {
    index.to_le_bytes().repeat(1 + index % 3)
}

/// The entries of `log` from index `start` on.
fn tail(log: &[Entry], start: u64) -> &[Entry] {
    let skip = log.iter().take_while(|e| e.index.0 < start).count();
    &log[skip..]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn safe_under_chaos_and_live_afterwards(
        size in prop::sample::select(vec![1u64, 2, 3, 5]),
        seed: u64,
        lease in prop::sample::select(vec![None, None, Some(9u64)]),
        actions in prop::collection::vec(action(), 0..1500),
    ) {
        let mut cluster = Cluster::new(size, seed, lease);
        for action in &actions {
            cluster.run(action);
        }
        cluster.settle(150);
        let leader = cluster.leader().expect("a leader after the faults end");
        cluster.run(&Action::Propose(leader));
        let served = cluster.reads_served;
        cluster.run(&Action::Read(leader));
        cluster.settle(10);
        prop_assert_eq!(cluster.reads_served, served + 1, "the read is answered");
        let expected = cluster.proposals.to_le_bytes().to_vec();
        let leader = cluster.leader().expect("the leader stays");
        for member in cluster.nodes[leader].status().membership.members() {
            let applied = &cluster.applied[member.0 as usize - 1];
            let last = applied.last().expect("the proposal is applied everywhere");
            prop_assert_eq!(&last.payload, &ferrokv_raft::EntryPayload::Command(expected.clone()));
            prop_assert_eq!(applied.len(), cluster.committed.len());
        }
    }

    #[test]
    fn garbage_from_peers_never_panics(
        messages in prop::collection::vec(garbage(), 0..60),
        seed: u64,
    ) {
        let members = Membership::from_voters((1..=3).map(NodeId));
        let config = Config::new(NodeId(1), members);
        let mut node = RaftNode::new(config, DurableState::default(), rng_from_seed(seed)).unwrap();
        for envelope in messages {
            for _ in 0..4 {
                node.step(Input::Tick);
            }
            node.step(Input::Message(envelope));
        }
    }
}

/// Each injected bug must trip a check above within a bounded number of random
/// schedules; otherwise the checks prove nothing.
#[cfg(feature = "fault-injection")]
mod faults {
    use ferrokv_raft::Fault;
    use proptest::test_runner::{Config as Settings, RngAlgorithm, TestRng, TestRunner};

    use super::*;

    /// Runs schedules until one fails, which must be in one of `checks`.
    fn assert_caught(fault: Fault, checks: &[&str]) {
        let settings = Settings {
            cases: 3000,
            max_shrink_iters: 0,
            failure_persistence: None,
            ..Settings::default()
        };
        let rng = TestRng::deterministic_rng(RngAlgorithm::ChaCha);
        let mut runner = TestRunner::new_with_rng(settings, rng);
        let schedules = (any::<u64>(), prop::collection::vec(action(), 500..1500));
        let outcome = runner.run(&schedules, |(seed, actions)| {
            let mut cluster = Cluster::new(3, seed, None);
            cluster.fault = Some(fault);
            for node in &mut cluster.nodes {
                node.inject_fault(fault);
            }
            for action in &actions {
                cluster.run(action);
            }
            Ok(())
        });
        let report = outcome.expect_err("the fault went unnoticed").to_string();
        let expected = checks.iter().any(|check| report.contains(check));
        assert!(expected, "{fault:?} caught as: {report:.300}");
    }

    #[test]
    fn two_votes_per_term() {
        assert_caught(Fault::GrantTwoVotesPerTerm, &["election safety"]);
    }

    #[test]
    fn votes_for_outdated_logs() {
        assert_caught(Fault::SkipLogUpToDateCheck, &["leader completeness"]);
    }

    #[test]
    fn truncation_without_conflict() {
        assert_caught(Fault::TruncateWithoutConflict, &["leader completeness"]);
    }

    #[test]
    fn unchecked_previous_entry() {
        // Diverging logs may be noticed only when a wrong entry is applied.
        assert_caught(
            Fault::SkipPrevLogCheck,
            &["log matching", "state machine safety"],
        );
    }

    #[test]
    fn leader_overwriting_its_log() {
        assert_caught(Fault::LeaderOverwritesOwnLog, &["leader append-only"]);
    }

    #[test]
    fn reads_without_a_quorum() {
        assert_caught(Fault::ReadWithoutQuorum, &["stale read"]);
    }

    #[test]
    fn concurrent_membership_changes() {
        let checks = [
            "election safety",
            "leader completeness",
            "state machine safety",
            "stale read",
        ];
        assert_caught(Fault::ConcurrentConfChanges, &checks);
    }
}

/// Small numbers collide with real state; extreme ones look for overflow.
fn number() -> impl Strategy<Value = u64> {
    prop_oneof![8 => 0u64..6, 1 => Just(u64::MAX), 1 => Just(u64::MAX / 2), 1 => any::<u64>()]
}

fn garbage() -> impl Strategy<Value = Envelope> {
    use ferrokv_raft::{AppendResult, EntryPayload, SnapshotMeta};
    let nums = prop::array::uniform6(number());
    (0u64..5, nums, 0u8..13, any::<bool>()).prop_map(|(from, [term, a, b, c, d, e], kind, flag)| {
        let message = match kind {
            0 => Message::PreVote {
                last_log_index: LogIndex(a),
                last_log_term: Term(b),
            },
            1 => Message::PreVoteResponse { granted: flag },
            2 => Message::RequestVote {
                last_log_index: LogIndex(a),
                last_log_term: Term(b),
                transfer: flag,
            },
            3 => Message::RequestVoteResponse { granted: flag },
            4 | 5 => Message::AppendEntries {
                prev_log_index: LogIndex(a),
                prev_log_term: Term(b),
                entries: (0..c % 4)
                    .map(|i| Entry {
                        term: Term(d),
                        index: LogIndex(a.wrapping_add(i).wrapping_add(1)),
                        payload: if flag {
                            EntryPayload::Config(Membership::default())
                        } else {
                            EntryPayload::Noop
                        },
                    })
                    .collect(),
                leader_commit: LogIndex(e),
                read_seq: c,
            },
            6 => Message::AppendEntriesResponse {
                result: AppendResult::Accepted {
                    match_index: LogIndex(a),
                },
                read_seq: b,
            },
            7 => Message::AppendEntriesResponse {
                result: AppendResult::Rejected {
                    rejected_prev: LogIndex(a),
                    conflict_term: flag.then_some(Term(b)),
                    conflict_index: LogIndex(c),
                },
                read_seq: d,
            },
            8 => Message::InstallSnapshot {
                meta: SnapshotMeta {
                    last_index: LogIndex(a),
                    last_term: Term(b),
                    membership: Membership::from_voters((1..=c % 4).map(NodeId)),
                },
                offset: d,
                data: vec![0; (e % 4) as usize],
                done: flag,
            },
            9 => Message::InstallSnapshotResponse {
                last_index: LogIndex(a),
                next_offset: b,
                done: flag,
            },
            10 => Message::ReadIndex { nonce: a, id: b },
            11 => Message::ReadIndexResponse {
                nonce: a,
                id: b,
                index: flag.then_some(LogIndex(c)),
            },
            _ => Message::TimeoutNow,
        };
        Envelope {
            from: NodeId(from),
            to: NodeId(1),
            term: Term(term),
            message,
        }
    })
}
