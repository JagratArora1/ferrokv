//! The invariant checker catches hand-built bad states. None of this needs a
//! working Raft core: the states are written down directly.

// Helpers outside `#[test]` functions unwrap too; clippy.toml only exempts
// the test functions themselves.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use ferrokv_raft::{
    AppendResult, Entry, EntryPayload, Envelope, HardState, LogIndex, Membership, Message, NodeId,
    Ready, Role, Snapshot, SnapshotMeta, Status, Term,
};
use ferrokv_sim::config::Checks;
use ferrokv_sim::disk::{Disk, WriteOp};
use ferrokv_sim::invariants::{Checked, Checker, FULL_CHECK_EVERY, Violation, ViolationKind};

/// A cluster whose nodes do whatever the test says.
struct Lab {
    checker: Checker,
    nodes: BTreeMap<u64, Fake>,
}

struct Fake {
    status: Status,
    log: Vec<Entry>,
    disk: Disk,
}

fn entry(index: u64, term: u64) -> Entry {
    command(index, term, 0)
}

fn command(index: u64, term: u64, value: u8) -> Entry {
    Entry {
        term: Term(term),
        index: LogIndex(index),
        payload: EntryPayload::Command(vec![value]),
    }
}

fn snapshot(index: u64, term: u64) -> Snapshot {
    Snapshot {
        meta: SnapshotMeta {
            last_index: LogIndex(index),
            last_term: Term(term),
            membership: Membership::default(),
        },
        data: Arc::new(Vec::new()),
    }
}

impl Lab {
    fn new() -> Self {
        Self::with_checks(true)
    }

    /// `early` switches the checks that would fire before the property under
    /// test does.
    fn with_checks(early: bool) -> Self {
        let mut lab = Self {
            checker: Checker::new(Checks {
                votes: early,
                commit_rules: early,
            }),
            nodes: BTreeMap::new(),
        };
        for id in 1..=3 {
            let status = Status {
                id: NodeId(id),
                role: Role::Follower,
                term: Term::ZERO,
                voted_for: None,
                leader: None,
                commit_index: LogIndex::ZERO,
                applied_index: LogIndex::ZERO,
                snapshot_index: LogIndex::ZERO,
                last_index: LogIndex::ZERO,
                last_term: Term::ZERO,
                membership: Membership::from_voters((1..=3).map(NodeId)),
                match_index: Vec::new(),
            };
            let disk = Disk::default();
            lab.checker.on_start(&status, &[], &disk).unwrap();
            let log = Vec::new();
            lab.nodes.insert(id, Fake { status, log, disk });
        }
        lab
    }

    /// Changes node `id` with `change`, then reports the step.
    fn step(&mut self, id: u64, ready: Ready, change: impl FnOnce(&mut Fake)) -> Checked {
        let node = self.nodes.get_mut(&id).unwrap();
        if let Some(from) = ready.truncate_from {
            node.log.retain(|e| e.index < from);
        }
        node.log.extend(ready.entries.iter().cloned());
        change(node);
        let base = node.status.snapshot_index;
        node.status.last_index = node.log.last().map_or(base, |e| e.index);
        let node = &self.nodes[&id];
        self.checker
            .on_step(&node.status, &node.log, &ready, |n, i, t| {
                self.nodes[&n.0].disk.holds(i, t)
            })
    }

    fn lead(&mut self, id: u64, term: u64) -> Checked {
        self.step(id, Ready::default(), |n| {
            n.status.role = Role::Leader;
            n.status.term = Term(term);
        })
    }

    fn follow(&mut self, id: u64, term: u64) -> Checked {
        self.step(id, Ready::default(), |n| {
            n.status.role = Role::Follower;
            n.status.term = Term(term);
        })
    }

    /// Appends in memory and, at once, on disk.
    fn append(&mut self, id: u64, entries: &[Entry]) -> Checked {
        self.append_unsynced(id, entries)?;
        let ops = entries.iter().cloned().map(WriteOp::Append);
        self.nodes.get_mut(&id).unwrap().disk.write(ops).unwrap();
        Ok(())
    }

    fn append_unsynced(&mut self, id: u64, entries: &[Entry]) -> Checked {
        let ready = Ready {
            entries: entries.to_vec(),
            ..Ready::default()
        };
        self.step(id, ready, |_| {})
    }

    fn commit(&mut self, id: u64, index: u64) -> Checked {
        self.step(id, Ready::default(), |n| {
            n.status.commit_index = LogIndex(index);
        })
    }

    /// Node 1 leads term 1 with two entries that every node stores and that
    /// nodes 1 and 2 know to be committed.
    fn with_history(early: bool) -> Self {
        let mut lab = Self::with_checks(early);
        lab.lead(1, 1).unwrap();
        for id in 1..=3 {
            lab.append(id, &[entry(1, 1), entry(2, 1)]).unwrap();
        }
        lab.commit(1, 2).unwrap();
        lab.commit(2, 2).unwrap();
        lab
    }
}

#[track_caller]
fn assert_kind(result: Result<impl std::fmt::Debug, Violation>, kind: ViolationKind) {
    assert_eq!(result.unwrap_err().kind, kind);
}

#[test]
fn a_correct_history_passes() {
    let mut lab = Lab::with_history(true);
    lab.follow(1, 2).unwrap();
    lab.lead(2, 2).unwrap();
    lab.append(2, &[entry(3, 2)]).unwrap();
    lab.append(3, &[entry(3, 2)]).unwrap();
    lab.commit(2, 3).unwrap();
    assert_eq!(lab.checker.committed_index(), LogIndex(3));
    assert_eq!(lab.checker.elections(), 2);
}

#[test]
fn two_leaders_in_one_term() {
    let mut lab = Lab::new();
    lab.lead(1, 4).unwrap();
    lab.lead(2, 5).unwrap();
    assert_kind(lab.lead(3, 4), ViolationKind::ElectionSafety);
}

/// The two leaders of a term need not overlap in time.
#[test]
fn two_leaders_in_one_term_after_the_first_crashed() {
    let mut lab = Lab::new();
    lab.lead(1, 4).unwrap();
    lab.checker.on_crash(NodeId(1));
    assert_kind(lab.lead(3, 4), ViolationKind::ElectionSafety);
}

#[test]
fn leader_truncates_its_log() {
    let mut lab = Lab::with_history(true);
    lab.append(1, &[entry(3, 1)]).unwrap();
    let ready = Ready {
        truncate_from: Some(LogIndex(3)),
        ..Ready::default()
    };
    assert_kind(lab.step(1, ready, |_| {}), ViolationKind::LeaderAppendOnly);
}

#[test]
fn a_deposed_leader_may_truncate() {
    let mut lab = Lab::with_history(true);
    lab.append(1, &[entry(3, 1)]).unwrap();
    let ready = Ready {
        truncate_from: Some(LogIndex(3)),
        entries: vec![entry(3, 2)],
        ..Ready::default()
    };
    lab.step(1, ready, |n| {
        n.status.role = Role::Follower;
        n.status.term = Term(2);
    })
    .unwrap();
}

#[test]
fn leader_rewrites_an_entry_in_place() {
    let mut lab = Lab::with_history(true);
    lab.nodes.get_mut(&1).unwrap().log[0] = command(1, 1, 99);
    // Only the periodic full comparison can see this.
    let result = (0..FULL_CHECK_EVERY).try_for_each(|_| lab.step(1, Ready::default(), |_| {}));
    assert_kind(result, ViolationKind::LeaderAppendOnly);
}

#[test]
fn logs_share_an_entry_with_different_contents() {
    let mut lab = Lab::new();
    lab.append(1, &[command(1, 1, 7)]).unwrap();
    assert_kind(
        lab.append(2, &[command(1, 1, 8)]),
        ViolationKind::LogMatching,
    );
}

#[test]
fn logs_share_an_entry_but_differ_before_it() {
    let mut lab = Lab::new();
    lab.append(1, &[entry(1, 1), entry(2, 3)]).unwrap();
    assert_kind(
        lab.append(2, &[entry(1, 2), entry(2, 3)]),
        ViolationKind::LogMatching,
    );
}

#[test]
fn terms_in_a_log_go_backwards() {
    let mut lab = Lab::new();
    assert_kind(
        lab.append(1, &[entry(1, 3), entry(2, 2)]),
        ViolationKind::LogMatching,
    );
}

#[test]
fn new_leader_lacks_a_committed_entry() {
    let mut lab = Lab::new();
    lab.lead(1, 1).unwrap();
    lab.append(1, &[entry(1, 1)]).unwrap();
    lab.append(2, &[entry(1, 1)]).unwrap();
    lab.commit(1, 1).unwrap();
    assert_kind(lab.lead(3, 2), ViolationKind::LeaderCompleteness);
}

/// A slow leader commits after its successor was elected without the entry.
#[test]
fn old_leader_commits_what_the_next_leader_lacks() {
    let mut lab = Lab::new();
    lab.lead(1, 1).unwrap();
    lab.append(1, &[entry(1, 1)]).unwrap();
    lab.append(2, &[entry(1, 1)]).unwrap();
    lab.lead(3, 2).unwrap();
    assert_kind(lab.commit(1, 1), ViolationKind::LeaderCompleteness);
}

/// Figure 8 (d): an entry of term 2, committed by counting replicas in term
/// 4, is missing in the log of the leader of term 5.
#[test]
fn figure_8_without_the_commit_rule_check() {
    let mut lab = Lab::with_checks(false);
    lab.append(1, &[entry(1, 1), entry(2, 2)]).unwrap();
    lab.append(2, &[entry(1, 1), entry(2, 2)]).unwrap();
    lab.append(3, &[entry(1, 1), entry(2, 3)]).unwrap();
    lab.lead(1, 4).unwrap();
    lab.commit(1, 2).unwrap();
    assert_kind(lab.lead(3, 5), ViolationKind::LeaderCompleteness);
}

#[test]
fn commit_of_an_old_term_by_counting() {
    let mut lab = Lab::new();
    for id in 1..=3 {
        lab.append(id, &[entry(1, 1)]).unwrap();
    }
    lab.lead(1, 2).unwrap();
    assert_kind(lab.commit(1, 1), ViolationKind::CommitRule);
}

#[test]
fn commit_without_a_durable_majority() {
    let mut lab = Lab::new();
    lab.lead(1, 1).unwrap();
    lab.append(1, &[entry(1, 1)]).unwrap();
    // Node 2 has it in memory only.
    lab.append_unsynced(2, &[entry(1, 1)]).unwrap();
    assert_kind(lab.commit(1, 1), ViolationKind::CommitRule);
}

#[test]
fn follower_commits_before_any_leader() {
    let mut lab = Lab::new();
    lab.lead(1, 1).unwrap();
    for id in 1..=3 {
        lab.append(id, &[entry(1, 1)]).unwrap();
    }
    assert_kind(lab.commit(2, 1), ViolationKind::CommitRule);
}

#[test]
fn nodes_commit_different_entries() {
    let mut lab = Lab::with_checks(false);
    lab.lead(1, 1).unwrap();
    lab.append(1, &[entry(1, 1)]).unwrap();
    lab.commit(1, 1).unwrap();
    lab.append(2, &[entry(1, 2)]).unwrap();
    assert_kind(lab.commit(2, 1), ViolationKind::StateMachineSafety);
}

#[test]
fn nodes_apply_different_entries() {
    let mut lab = Lab::new();
    assert!(lab.checker.on_apply(NodeId(1), &entry(1, 1), 5).unwrap());
    assert!(!lab.checker.on_apply(NodeId(2), &entry(1, 1), 5).unwrap());
    assert_kind(
        lab.checker.on_apply(NodeId(3), &entry(1, 2), 6),
        ViolationKind::StateMachineSafety,
    );
}

#[test]
fn same_entries_but_diverged_state() {
    let mut lab = Lab::new();
    lab.checker.on_apply(NodeId(1), &entry(1, 1), 5).unwrap();
    assert_kind(
        lab.checker.on_apply(NodeId(2), &entry(1, 1), 6),
        ViolationKind::StateMachineSafety,
    );
}

#[test]
fn node_skips_or_repeats_an_entry() {
    let mut lab = Lab::new();
    lab.checker.on_apply(NodeId(1), &entry(1, 1), 5).unwrap();
    lab.checker.on_apply(NodeId(1), &entry(2, 1), 6).unwrap();
    assert_kind(
        lab.checker.on_apply(NodeId(2), &entry(2, 1), 6),
        ViolationKind::DriverContract,
    );
    assert_kind(
        lab.checker.on_apply(NodeId(1), &entry(2, 1), 6),
        ViolationKind::DriverContract,
    );
}

#[test]
fn committed_entries_are_dropped() {
    let mut lab = Lab::with_history(true);
    let ready = Ready {
        truncate_from: Some(LogIndex(2)),
        ..Ready::default()
    };
    assert_kind(
        lab.step(2, ready, |_| {}),
        ViolationKind::StateMachineSafety,
    );
}

#[test]
fn entries_are_handed_out_twice_or_too_early() {
    let hand_out = |entries: Vec<Entry>| Ready {
        committed: entries,
        ..Ready::default()
    };
    let mut lab = Lab::with_history(true);
    lab.step(1, hand_out(vec![entry(1, 1)]), |_| {}).unwrap();
    assert_kind(
        lab.step(1, hand_out(vec![entry(1, 1)]), |_| {}),
        ViolationKind::DriverContract,
    );
    // Node 3 has the entry but does not know that it is committed.
    assert_kind(
        lab.step(3, hand_out(vec![entry(1, 1)]), |_| {}),
        ViolationKind::DriverContract,
    );
}

#[test]
fn snapshots_must_match_what_committed() {
    let install = |index, term| Ready {
        snapshot: Some(snapshot(index, term)),
        ..Ready::default()
    };
    let after = |index| {
        move |n: &mut Fake| {
            n.log.clear();
            n.status.snapshot_index = LogIndex(index);
            n.status.commit_index = LogIndex(index);
        }
    };
    let mut lab = Lab::with_history(true);
    lab.step(3, install(2, 1), after(2)).unwrap();

    let mut lab = Lab::with_history(true);
    let uncommitted = lab.step(3, install(3, 1), after(3));
    assert_kind(uncommitted, ViolationKind::StateMachineSafety);
    let wrong_term = lab.step(2, install(2, 2), after(2));
    assert_kind(wrong_term, ViolationKind::StateMachineSafety);
}

#[test]
fn restored_state_must_match_the_applied_log() {
    let mut lab = Lab::new();
    lab.checker.on_apply(NodeId(1), &entry(1, 1), 5).unwrap();
    lab.checker.on_restore(NodeId(2), LogIndex(1), 5).unwrap();
    for (index, digest) in [(1, 6), (2, 5), (0, 0)] {
        assert_kind(
            lab.checker.on_restore(NodeId(3), LogIndex(index), digest),
            ViolationKind::StateMachineSafety,
        );
    }
}

#[test]
fn log_changes_behind_the_drivers_back() {
    let mut lab = Lab::new();
    let result = lab.step(2, Ready::default(), |n| n.log.push(entry(1, 1)));
    assert_kind(result, ViolationKind::DriverContract);
}

#[test]
fn term_goes_backwards() {
    let mut lab = Lab::new();
    lab.follow(1, 5).unwrap();
    assert_kind(lab.follow(1, 4), ViolationKind::DriverContract);
}

#[test]
fn restart_must_resume_from_disk() {
    let mut lab = Lab::new();
    let node = lab.nodes.get_mut(&1).unwrap();
    node.disk.write([WriteOp::Append(entry(1, 1))]).unwrap();
    let result = lab.checker.on_start(&node.status, &[], &node.disk);
    assert_kind(result, ViolationKind::DriverContract);
}

fn vote_for(candidate: u64, term: u64) -> Envelope {
    Envelope {
        from: NodeId(1),
        to: NodeId(candidate),
        term: Term(term),
        message: Message::RequestVoteResponse { granted: true },
    }
}

fn disk_with_vote(candidate: u64, term: u64) -> Disk {
    let mut disk = Disk::default();
    let hard_state = HardState {
        term: Term(term),
        voted_for: Some(NodeId(candidate)),
    };
    disk.write([WriteOp::HardState(hard_state)]).unwrap();
    disk
}

#[test]
fn two_votes_in_one_term() {
    let mut lab = Lab::new();
    let c = &mut lab.checker;
    c.on_send(&vote_for(2, 1), &disk_with_vote(2, 1)).unwrap();
    // Repeating a vote is fine: the first reply may have been lost.
    c.on_send(&vote_for(2, 1), &disk_with_vote(2, 1)).unwrap();
    c.on_send(&vote_for(3, 2), &disk_with_vote(3, 2)).unwrap();
    assert_kind(
        c.on_send(&vote_for(3, 1), &disk_with_vote(3, 1)),
        ViolationKind::DoubleVote,
    );
}

#[test]
fn promises_that_are_not_durable() {
    let mut lab = Lab::new();
    let c = &mut lab.checker;
    let vote = c.on_send(&vote_for(2, 1), &Disk::default());
    assert_kind(vote, ViolationKind::DriverContract);
    let ack = Envelope {
        message: Message::AppendEntriesResponse {
            result: AppendResult::Accepted {
                match_index: LogIndex(1),
            },
            read_seq: 0,
        },
        ..vote_for(2, 1)
    };
    assert_kind(
        c.on_send(&ack, &disk_with_vote(2, 1)),
        ViolationKind::DriverContract,
    );
}
