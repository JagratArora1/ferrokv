//! Merges the outputs of several Raft steps so that one fsync covers them all
//! (group commit).

use ferrokv_raft::{DropReason, Entry, Envelope, HardState, LogIndex, ReadId, ReadState, Ready};

/// What the node must still do for the steps taken so far. Received snapshots
/// and the fate of proposals are handled by the driver at once, not here.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Outbox {
    pub hard_state: Option<HardState>,
    pub truncate_from: Option<LogIndex>,
    pub entries: Vec<Entry>,
    pub messages: Vec<Envelope>,
    pub committed: Vec<Entry>,
    pub read_states: Vec<ReadState>,
    pub dropped_reads: Vec<(ReadId, DropReason)>,
}

impl Outbox {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Adds the output of the next step.
    ///
    /// The stored state afterwards is the same as if each step had been
    /// persisted by itself. A crash before the fsync loses all of the steps,
    /// but none of their messages has left by then.
    pub fn merge(&mut self, ready: Ready) {
        self.hard_state = ready.hard_state.or(self.hard_state);
        if let Some(from) = ready.truncate_from {
            // Entries that never reached the disk are simply forgotten. If
            // the cut goes deeper than those, the disk must be cut as well.
            let deeper = self.entries.first().is_none_or(|first| from < first.index);
            self.entries.retain(|entry| entry.index < from);
            if deeper {
                self.truncate_from = Some(self.truncate_from.map_or(from, |old| old.min(from)));
            }
        }
        self.entries.extend(ready.entries);
        self.messages.extend(ready.messages);
        self.committed.extend(ready.committed);
        self.read_states.extend(ready.read_states);
        self.dropped_reads.extend(ready.dropped_reads);
    }
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::{EntryPayload, Term};
    use proptest::prelude::*;

    use super::*;

    fn entry(term: u64, index: u64) -> Entry {
        Entry {
            term: Term(term),
            index: LogIndex(index),
            payload: EntryPayload::Noop,
        }
    }

    /// What storage does with a truncation and entries.
    fn persist(log: &mut Vec<Entry>, truncate_from: Option<LogIndex>, entries: &[Entry]) {
        if let Some(from) = truncate_from {
            log.retain(|e| e.index < from);
        }
        for entry in entries {
            assert_eq!(entry.index.0, log.len() as u64 + 1, "gap in the log");
            log.push(entry.clone());
        }
    }

    proptest! {
        /// Merging any number of steps leaves the same log on disk as
        /// persisting them one by one.
        #[test]
        fn merging_equals_persisting_each_step(
            steps in proptest::collection::vec((any::<prop::sample::Index>(), 0usize..4, any::<bool>()), 1..12),
            stored in 0u64..5,
        ) {
            let mut one_by_one: Vec<Entry> = (1..=stored).map(|i| entry(1, i)).collect();
            let mut merged = one_by_one.clone();
            let mut outbox = Outbox::default();
            for (term, (cut, count, truncate)) in (2..).zip(steps) {
                let last = one_by_one.len() as u64;
                let from = 1 + cut.index(last as usize + 1) as u64;
                let truncate_from = (truncate && from <= last).then_some(LogIndex(from));
                let first = truncate_from.map_or(last + 1, |i| i.0);
                let entries: Vec<_> = (first..).take(count).map(|i| entry(term, i)).collect();
                persist(&mut one_by_one, truncate_from, &entries);
                outbox.merge(Ready { truncate_from, entries, ..Ready::default() });
            }
            persist(&mut merged, outbox.truncate_from, &outbox.entries);
            prop_assert_eq!(merged, one_by_one);
        }
    }
}
