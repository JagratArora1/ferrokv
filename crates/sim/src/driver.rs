//! Turns `Ready`s into storage writes and follow-up actions, in the order the
//! contract on [`Ready`] demands.
//!
//! The core keeps running while a write is in flight, so `Ready`s queue up
//! here. The world decides how long each write takes, how many queued
//! `Ready`s share one, and where to crash; the driver only guarantees order:
//! nothing after a write happens before that write is durable.

use std::collections::VecDeque;
use std::sync::Arc;

use ferrokv_raft::{Entry, Envelope, LogIndex, Ready, Snapshot, Term};

use crate::disk::WriteOp;

/// One thing to do after the writes before it are durable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Replace the state machine.
    Restore(Snapshot),
    /// Hand messages to the network.
    Send(Vec<Envelope>),
    /// Feed `Input::Persisted` to the core.
    Persisted {
        /// Last durable index.
        index: LogIndex,
        /// Its term.
        term: Term,
    },
    /// Apply entries, then feed `Input::Applied`.
    Apply(Vec<Entry>),
    /// Feed `Input::Compact`.
    Compacted {
        /// Last index covered.
        index: LogIndex,
        /// Encoded state machine.
        data: Arc<Vec<u8>>,
    },
}

/// What the driver wants next.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    /// Nothing to do.
    Idle,
    /// Waiting for a write or a stall to end.
    Busy,
    /// Call [`Driver::begin_write`].
    Write,
    /// Do this, then ask again.
    Act(Action),
}

#[derive(Debug, Default)]
struct Work {
    writes: Vec<WriteOp>,
    actions: Vec<Action>,
}

/// The queue between one running node and its disk.
#[derive(Debug, Default)]
pub struct Driver {
    pending: VecDeque<Work>,
    writing: Option<Vec<WriteOp>>,
    actions: VecDeque<Action>,
    stalled: bool,
}

impl Driver {
    /// Queues the output of one core step. Returns at once if there is
    /// nothing to do for it.
    pub fn submit(&mut self, ready: Ready) {
        let mut work = Work::default();
        if let Some(snapshot) = ready.snapshot {
            work.writes.push(WriteOp::InstallSnapshot(snapshot.clone()));
            work.actions.push(Action::Restore(snapshot));
        }
        if let Some(hard_state) = ready.hard_state {
            work.writes.push(WriteOp::HardState(hard_state));
        }
        if let Some(from) = ready.truncate_from {
            work.writes.push(WriteOp::Truncate(from));
        }
        if !ready.messages.is_empty() {
            work.actions.push(Action::Send(ready.messages));
        }
        if let Some(last) = ready.entries.last() {
            work.actions.push(Action::Persisted {
                index: last.index,
                term: last.term,
            });
        }
        work.writes
            .extend(ready.entries.into_iter().map(WriteOp::Append));
        if !ready.committed.is_empty() {
            work.actions.push(Action::Apply(ready.committed));
        }
        if !work.writes.is_empty() || !work.actions.is_empty() {
            self.pending.push_back(work);
        }
    }

    /// Queues storing a snapshot of the node's own state machine.
    pub fn submit_compaction(&mut self, snapshot: Snapshot) {
        let action = Action::Compacted {
            index: snapshot.meta.last_index,
            data: Arc::clone(&snapshot.data),
        };
        self.pending.push_back(Work {
            writes: vec![WriteOp::Compact(snapshot)],
            actions: vec![action],
        });
    }

    /// What to do now.
    pub fn next_step(&mut self) -> Next {
        if self.stalled || self.writing.is_some() {
            return Next::Busy;
        }
        loop {
            if let Some(action) = self.actions.pop_front() {
                return Next::Act(action);
            }
            match self.pending.front_mut() {
                None => return Next::Idle,
                Some(work) if !work.writes.is_empty() => return Next::Write,
                Some(work) => {
                    self.actions.extend(work.actions.drain(..));
                    self.pending.pop_front();
                }
            }
        }
    }

    /// How many queued steps could share the next write.
    #[must_use]
    pub fn queued(&self) -> u64 {
        self.pending.len() as u64
    }

    /// Whether the next write stores a received snapshot.
    #[must_use]
    pub fn installs_next(&self) -> bool {
        self.pending
            .front()
            .is_some_and(|w| matches!(w.writes.first(), Some(WriteOp::InstallSnapshot(_))))
    }

    /// Starts one write covering the first `group` queued steps (group
    /// commit). Their actions follow, in order, once it is durable.
    pub fn begin_write(&mut self, group: u64) {
        let mut writes = Vec::new();
        for _ in 0..group.max(1) {
            let Some(work) = self.pending.pop_front() else {
                break;
            };
            writes.extend(work.writes);
            self.actions.extend(work.actions);
        }
        self.writing = Some(writes);
    }

    /// Ends the write in flight, or interrupts it when the node crashes, and
    /// returns its operations.
    pub fn take_write(&mut self) -> Vec<WriteOp> {
        self.writing.take().unwrap_or_default()
    }

    /// Puts `action` back and waits for [`Driver::resume`].
    pub fn stall(&mut self, action: Action) {
        self.actions.push_front(action);
        self.stalled = true;
    }

    /// Ends a stall.
    pub fn resume(&mut self) {
        self.stalled = false;
    }
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::{EntryPayload, HardState, Message, NodeId};

    use super::*;

    fn entry(index: u64) -> Entry {
        Entry {
            term: Term(1),
            index: LogIndex(index),
            payload: EntryPayload::Noop,
        }
    }

    fn message(term: u64) -> Envelope {
        Envelope {
            from: NodeId(1),
            to: NodeId(2),
            term: Term(term),
            message: Message::TimeoutNow,
        }
    }

    fn full_ready() -> Ready {
        Ready {
            hard_state: Some(HardState::default()),
            truncate_from: Some(LogIndex(2)),
            entries: vec![entry(2), entry(3)],
            messages: vec![message(1)],
            committed: vec![entry(1)],
            ..Ready::default()
        }
    }

    fn drain(driver: &mut Driver) -> Vec<Action> {
        let mut actions = Vec::new();
        while let Next::Act(action) = driver.next_step() {
            actions.push(action);
        }
        actions
    }

    #[test]
    fn nothing_leaves_before_the_write_is_durable() {
        let mut driver = Driver::default();
        driver.submit(full_ready());
        assert_eq!(driver.next_step(), Next::Write);
        driver.begin_write(1);
        assert_eq!(driver.next_step(), Next::Busy);
        assert_eq!(
            driver.take_write(),
            [
                WriteOp::HardState(HardState::default()),
                WriteOp::Truncate(LogIndex(2)),
                WriteOp::Append(entry(2)),
                WriteOp::Append(entry(3)),
            ]
        );
        assert_eq!(
            drain(&mut driver),
            [
                Action::Send(vec![message(1)]),
                Action::Persisted {
                    index: LogIndex(3),
                    term: Term(1)
                },
                Action::Apply(vec![entry(1)]),
            ]
        );
        assert_eq!(driver.next_step(), Next::Idle);
    }

    #[test]
    fn a_ready_without_writes_still_waits_for_earlier_ones() {
        let mut driver = Driver::default();
        driver.submit(full_ready());
        driver.submit(Ready {
            messages: vec![message(9)],
            ..Ready::default()
        });
        driver.begin_write(1);
        assert_eq!(driver.next_step(), Next::Busy);
        driver.take_write();
        let actions = drain(&mut driver);
        assert_eq!(actions.len(), 4);
        assert_eq!(actions[3], Action::Send(vec![message(9)]));
    }

    #[test]
    fn grouped_readies_share_a_write_and_keep_their_order() {
        let mut driver = Driver::default();
        for i in 1..=3 {
            driver.submit(Ready {
                entries: vec![entry(i)],
                messages: vec![message(i)],
                ..Ready::default()
            });
        }
        driver.begin_write(2);
        assert_eq!(driver.take_write().len(), 2);
        let terms: Vec<u64> = std::iter::from_fn(|| match driver.next_step() {
            Next::Act(Action::Send(m)) => Some(m[0].term.0),
            Next::Act(_) => Some(0),
            _ => None,
        })
        .collect();
        assert_eq!(terms, [1, 0, 2, 0]);
        assert_eq!(driver.next_step(), Next::Write);
    }

    #[test]
    fn a_stall_keeps_the_action() {
        let mut driver = Driver::default();
        driver.submit(Ready {
            messages: vec![message(1)],
            ..Ready::default()
        });
        let Next::Act(action) = driver.next_step() else {
            panic!("expected an action");
        };
        driver.stall(action.clone());
        assert_eq!(driver.next_step(), Next::Busy);
        driver.resume();
        assert_eq!(driver.next_step(), Next::Act(action));
        driver.submit(Ready::default());
        assert_eq!(driver.next_step(), Next::Idle);
    }
}
