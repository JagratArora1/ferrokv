//! Simulated durable storage.
//!
//! A write is a list of [`WriteOp`]s that becomes durable as a whole when its
//! fsync completes. A crash before that keeps some prefix of the list, from
//! nothing to everything, which is what a WAL that cuts off its torn tail
//! recovers to.

use ferrokv_raft::{DurableState, Entry, HardState, LogIndex, Snapshot, Term};

/// One step of a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
    /// Replace the snapshot and drop the whole log (step 1 of the contract on
    /// `Ready`). Atomic: a real store makes it so by ignoring, on recovery,
    /// log records older than the snapshot file.
    InstallSnapshot(Snapshot),
    /// Replace the term and vote.
    HardState(HardState),
    /// Drop entries from this index on.
    Truncate(LogIndex),
    /// Append one entry.
    Append(Entry),
    /// Store a snapshot of the node's own state machine and drop the log
    /// prefix it covers. Ignored if a newer snapshot is already there.
    Compact(Snapshot),
}

/// One node's disk. It survives crashes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Disk {
    state: DurableState,
}

impl Disk {
    /// What a restarting node recovers.
    #[must_use]
    pub fn state(&self) -> &DurableState {
        &self.state
    }

    /// Last index covered by the stored snapshot.
    #[must_use]
    pub fn snapshot_index(&self) -> LogIndex {
        self.state
            .snapshot
            .as_ref()
            .map_or(LogIndex::ZERO, |s| s.meta.last_index)
    }

    /// Last stored index, counting the snapshot.
    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        LogIndex(self.snapshot_index().0 + self.state.entries.len() as u64)
    }

    /// Whether the entry `(index, term)` is durable here. An index covered by
    /// the snapshot counts, since snapshots hold only committed entries.
    #[must_use]
    pub fn holds(&self, index: LogIndex, term: Term) -> bool {
        match index.0.checked_sub(self.snapshot_index().0 + 1) {
            None => true,
            Some(offset) => usize::try_from(offset)
                .ok()
                .and_then(|i| self.state.entries.get(i))
                .is_some_and(|e| e.term == term),
        }
    }

    /// Makes `ops` durable, in order.
    ///
    /// # Errors
    ///
    /// Describes the first operation that makes no sense, such as an append
    /// that leaves a gap. That is a bug in whoever produced it.
    pub fn write(&mut self, ops: impl IntoIterator<Item = WriteOp>) -> Result<(), String> {
        ops.into_iter().try_for_each(|op| self.apply(op))
    }

    fn apply(&mut self, op: WriteOp) -> Result<(), String> {
        match op {
            WriteOp::InstallSnapshot(snapshot) => {
                self.state.entries.clear();
                self.state.snapshot = Some(snapshot);
            }
            WriteOp::HardState(hard_state) => {
                if hard_state.term < self.state.hard_state.term {
                    return Err(format!(
                        "stored term goes back from {} to {}",
                        self.state.hard_state.term, hard_state.term
                    ));
                }
                self.state.hard_state = hard_state;
            }
            WriteOp::Truncate(from) => {
                let base = self.snapshot_index();
                let Some(keep) = from.0.checked_sub(base.0 + 1) else {
                    return Err(format!("truncation from {from} cuts into snapshot {base}"));
                };
                let keep = usize::try_from(keep).unwrap_or(usize::MAX);
                self.state.entries.truncate(keep);
            }
            WriteOp::Append(entry) => {
                let expected = self.last_index().next();
                if entry.index != expected {
                    return Err(format!("append at {} but expected {expected}", entry.index));
                }
                self.state.entries.push(entry);
            }
            WriteOp::Compact(snapshot) => {
                let index = snapshot.meta.last_index;
                let base = self.snapshot_index();
                if index <= base {
                    return Ok(());
                }
                if index > self.last_index() {
                    return Err(format!("compaction at {index} is past the stored log"));
                }
                let covered = usize::try_from(index.0 - base.0).unwrap_or(usize::MAX);
                self.state.entries.drain(..covered);
                self.state.snapshot = Some(snapshot);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ferrokv_raft::{EntryPayload, Membership, SnapshotMeta};

    use super::*;

    fn append(index: u64, term: u64) -> WriteOp {
        WriteOp::Append(Entry {
            term: Term(term),
            index: LogIndex(index),
            payload: EntryPayload::Noop,
        })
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

    #[test]
    fn appends_truncates_and_reports_what_it_holds() {
        let mut disk = Disk::default();
        disk.write([append(1, 1), append(2, 1), append(3, 1)])
            .unwrap();
        disk.write([WriteOp::Truncate(LogIndex(2)), append(2, 2)])
            .unwrap();
        assert_eq!(disk.last_index(), LogIndex(2));
        assert!(disk.holds(LogIndex(1), Term(1)));
        assert!(!disk.holds(LogIndex(2), Term(1)));
        assert!(disk.holds(LogIndex(2), Term(2)));
        assert!(!disk.holds(LogIndex(3), Term(1)));
    }

    #[test]
    fn compaction_drops_the_prefix_and_ignores_stale_snapshots() {
        let mut disk = Disk::default();
        disk.write((1..=5).map(|i| append(i, 1))).unwrap();
        disk.write([WriteOp::Compact(snapshot(3, 1))]).unwrap();
        disk.write([WriteOp::Compact(snapshot(2, 1))]).unwrap();
        assert_eq!(disk.snapshot_index(), LogIndex(3));
        assert_eq!(disk.last_index(), LogIndex(5));
        assert!(disk.holds(LogIndex(2), Term(1)));
        disk.write([WriteOp::InstallSnapshot(snapshot(9, 2)), append(10, 2)])
            .unwrap();
        assert_eq!(disk.state().entries.len(), 1);
        assert_eq!(disk.last_index(), LogIndex(10));
    }

    #[test]
    fn rejects_writes_that_make_no_sense() {
        let mut disk = Disk::default();
        assert!(disk.write([append(2, 1)]).is_err());
        disk.write([append(1, 1), WriteOp::Compact(snapshot(1, 1))])
            .unwrap();
        assert!(disk.write([WriteOp::Truncate(LogIndex(1))]).is_err());
        assert!(disk.write([WriteOp::Compact(snapshot(7, 1))]).is_err());
        let hard_state = |term| {
            WriteOp::HardState(HardState {
                term: Term(term),
                voted_for: None,
            })
        };
        assert!(disk.write([hard_state(3), hard_state(2)]).is_err());
    }
}
