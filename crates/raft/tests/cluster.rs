//! A small cluster under a random schedule of ticks, reordering, loss,
//! duplication, slow disks and crashes, checked against the safety properties
//! of Figure 3 after every step. The full simulator lives in `ferrokv-sim`;
//! this one keeps the core honest on its own.

use std::collections::BTreeMap;

use ferrokv_raft::{
    Config, DurableState, Entry, Envelope, Input, LogIndex, Membership, Message, NodeId,
    ProposalId, RaftNode, Ready, Role, Term, rng_from_seed,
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
    ]
}

struct Cluster {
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
    #[cfg(feature = "fault-injection")]
    fault: Option<ferrokv_raft::Fault>,
}

impl Cluster {
    fn new(size: u64, seed: u64) -> Self {
        let n = size as usize;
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
        let members = Membership::from_voters((1..=self.size).map(NodeId));
        let mut config = Config::new(NodeId(i as u64 + 1), members);
        config.max_append_entries = 3;
        config.max_inflight_appends = 2;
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
                self.applied[i].clear();
                self.nodes[i] = self.boot(i);
            }
            _ => {}
        }
    }

    fn deliver(&mut self, envelope: Envelope) {
        let to = envelope.to.0 as usize - 1;
        self.step(to, Input::Message(envelope));
    }

    fn report_fsync(&mut self, i: usize) {
        if !self.acks[i].is_empty() {
            let (index, term) = self.acks[i].remove(0);
            self.step(i, Input::Persisted { index, term });
        }
    }

    fn step(&mut self, i: usize, input: Input) {
        let was_leader = self.nodes[i].status().role == Role::Leader;
        let ready = self.nodes[i].step(input);
        if was_leader {
            assert_eq!(ready.truncate_from, None, "leader append-only");
        }
        self.handle(i, ready);
        self.check(i);
    }

    fn handle(&mut self, i: usize, ready: Ready) {
        let disk = &mut self.disks[i];
        if let Some(hard_state) = ready.hard_state {
            disk.hard_state = hard_state;
        }
        if let Some(from) = ready.truncate_from {
            disk.entries.retain(|e| e.index < from);
        }
        if let Some(last) = ready.entries.last() {
            self.acks[i].push((last.index, last.term));
        }
        disk.entries.extend(ready.entries);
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
                assert!(log.starts_with(&self.committed), "leader completeness");
            }
        }
        for other in &self.nodes {
            let theirs = other.log_entries();
            let shared = log.iter().zip(theirs).rposition(|(a, b)| a.term == b.term);
            if let Some(last) = shared {
                assert_eq!(log[..=last], theirs[..=last], "log matching");
            }
        }
    }

    /// A fair network and prompt disks for `ticks` ticks.
    fn settle(&mut self, ticks: usize) {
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn safe_under_chaos_and_live_afterwards(
        size in prop::sample::select(vec![1u64, 2, 3, 5]),
        seed: u64,
        actions in prop::collection::vec(action(), 0..1500),
    ) {
        let mut cluster = Cluster::new(size, seed);
        for action in &actions {
            cluster.run(action);
        }
        cluster.settle(150);
        let leader = cluster.leader().expect("a leader after the faults end");
        cluster.run(&Action::Propose(leader));
        cluster.settle(10);
        let expected = cluster.proposals.to_le_bytes().to_vec();
        for applied in &cluster.applied {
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
#[test]
fn every_injected_fault_is_caught() {
    use ferrokv_raft::Fault;
    use proptest::test_runner::{Config as Settings, TestRunner};

    for fault in [
        Fault::GrantTwoVotesPerTerm,
        Fault::SkipLogUpToDateCheck,
        Fault::TruncateWithoutConflict,
        Fault::SkipPrevLogCheck,
        Fault::LeaderOverwritesOwnLog,
    ] {
        let mut runner = TestRunner::new_with_rng(
            Settings {
                cases: 3000,
                max_shrink_iters: 0,
                failure_persistence: None,
                ..Settings::default()
            },
            proptest::test_runner::TestRng::deterministic_rng(
                proptest::test_runner::RngAlgorithm::ChaCha,
            ),
        );
        let schedules = (any::<u64>(), prop::collection::vec(action(), 500..1500));
        let outcome = runner.run(&schedules, |(seed, actions)| {
            let mut cluster = Cluster::new(3, seed);
            cluster.fault = Some(fault);
            for i in 0..3 {
                cluster.nodes[i].inject_fault(fault);
            }
            for action in &actions {
                cluster.run(action);
            }
            Ok(())
        });
        assert!(outcome.is_err(), "{fault:?} went unnoticed");
        eprintln!(
            "caught {fault:?}: {}",
            outcome
                .unwrap_err()
                .to_string()
                .lines()
                .next()
                .unwrap_or_default()
        );
    }
}

/// Small numbers collide with real state; extreme ones look for overflow.
fn number() -> impl Strategy<Value = u64> {
    prop_oneof![8 => 0u64..6, 1 => Just(u64::MAX), 1 => Just(u64::MAX / 2), 1 => any::<u64>()]
}

fn garbage() -> impl Strategy<Value = Envelope> {
    use ferrokv_raft::{AppendResult, EntryPayload, SnapshotMeta};
    let nums = prop::array::uniform6(number());
    (0u64..5, nums, 0u8..11, any::<bool>()).prop_map(|(from, [term, a, b, c, d, e], kind, flag)| {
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
