//! The in-memory log: the entries after the last snapshot (§5.3, §7).

use crate::error::ConfigError;
use crate::message::{Entry, EntryPayload, Membership, Snapshot, SnapshotMeta};
use crate::types::{LogIndex, Term};

/// Log entries with a start offset. `base` is the last index the snapshot
/// covers (0 without one); `entries[0]` has index `base + 1`.
#[derive(Debug)]
pub(crate) struct RaftLog {
    base_index: LogIndex,
    base_term: Term,
    base_membership: Membership,
    /// The latest snapshot, kept to send to followers that lag behind it.
    snapshot: Option<Snapshot>,
    entries: Vec<Entry>,
}

impl RaftLog {
    /// Rebuilds the log from durable state. `initial` is the configuration
    /// before the first entry when there is no snapshot.
    pub(crate) fn new(
        initial: Membership,
        snapshot: Option<&Snapshot>,
        entries: Vec<Entry>,
    ) -> Result<Self, ConfigError> {
        let (base_index, base_term, base_membership) = match snapshot {
            Some(s) => (
                s.meta.last_index,
                s.meta.last_term,
                s.meta.membership.clone(),
            ),
            None => (LogIndex::ZERO, Term::ZERO, initial),
        };
        let mut expected = base_index;
        for entry in &entries {
            expected = expected.next();
            if entry.index != expected {
                return Err(ConfigError::LogNotContiguous {
                    expected,
                    found: entry.index,
                });
            }
        }
        Ok(Self {
            base_index,
            base_term,
            base_membership,
            snapshot: snapshot.cloned(),
            entries,
        })
    }

    /// Last index covered by the snapshot.
    pub(crate) fn base_index(&self) -> LogIndex {
        self.base_index
    }

    /// Index of the last entry, or of the snapshot if there is none.
    pub(crate) fn last_index(&self) -> LogIndex {
        self.entries.last().map_or(self.base_index, |e| e.index)
    }

    /// Term of the last entry, or of the snapshot if there is none.
    pub(crate) fn last_term(&self) -> Term {
        self.entries.last().map_or(self.base_term, |e| e.term)
    }

    /// All entries after the snapshot.
    pub(crate) fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// The latest snapshot.
    pub(crate) fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    /// Replaces the entries `snapshot` covers with it and keeps the rest
    /// (§7). Its last entry must be in the log.
    pub(crate) fn compact(&mut self, snapshot: Snapshot) {
        let covered = self
            .position(snapshot.meta.last_index)
            .map_or(0, |at| at + 1);
        self.entries.drain(..covered);
        self.set_base(snapshot);
    }

    /// Drops every entry and starts over after `snapshot`.
    pub(crate) fn reset(&mut self, snapshot: Snapshot) {
        self.entries.clear();
        self.set_base(snapshot);
    }

    fn set_base(&mut self, snapshot: Snapshot) {
        self.base_index = snapshot.meta.last_index;
        self.base_term = snapshot.meta.last_term;
        self.base_membership = snapshot.meta.membership.clone();
        self.snapshot = Some(snapshot);
    }

    /// Where `index` sits in `entries`, if it is there.
    fn position(&self, index: LogIndex) -> Option<usize> {
        let offset = index.0.checked_sub(self.base_index.0)?.checked_sub(1)?;
        usize::try_from(offset)
            .ok()
            .filter(|&at| at < self.entries.len())
    }

    /// The term at `index`; `None` if it was compacted or does not exist.
    pub(crate) fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.base_index {
            return Some(self.base_term);
        }
        self.position(index).map(|at| self.entries[at].term)
    }

    /// Entries after `after`, up to and including `up_to`.
    pub(crate) fn between(&self, after: LogIndex, up_to: LogIndex) -> &[Entry] {
        let start = self.position(after.next()).unwrap_or(self.entries.len());
        let end = self.position(up_to).map_or(start, |at| at + 1);
        &self.entries[start..end.max(start)]
    }

    /// Entries from `from` on, at most `max_entries` and about `max_bytes` of
    /// commands. One entry always fits, so a large command cannot block.
    pub(crate) fn batch(&self, from: LogIndex, max_entries: usize, max_bytes: usize) -> Vec<Entry> {
        let Some(start) = self.position(from) else {
            return Vec::new();
        };
        let mut bytes = 0usize;
        self.entries[start..]
            .iter()
            .take(max_entries)
            .enumerate()
            .take_while(|(n, entry)| {
                if let EntryPayload::Command(data) = &entry.payload {
                    bytes = bytes.saturating_add(data.len());
                }
                *n == 0 || bytes <= max_bytes
            })
            .map(|(_, entry)| entry.clone())
            .collect()
    }

    /// Adds an entry at the end. Its index must be `last_index() + 1`.
    pub(crate) fn append(&mut self, entry: Entry) {
        assert_eq!(
            entry.index,
            self.last_index().next(),
            "invariant: the log has no gaps"
        );
        self.entries.push(entry);
    }

    /// Drops the entry at `from` and everything after it.
    pub(crate) fn truncate_from(&mut self, from: LogIndex) {
        if let Some(at) = self.position(from) {
            self.entries.truncate(at);
        }
    }

    /// Where the run of entries sharing the term of `index` starts, as far
    /// back as the log goes. This is the conflict hint of §5.3.
    pub(crate) fn first_index_of_run(&self, index: LogIndex) -> LogIndex {
        let Some(at) = self.position(index) else {
            return index;
        };
        let term = self.entries[at].term;
        let run = self.entries[..=at]
            .iter()
            .rev()
            .take_while(|e| e.term == term)
            .count();
        self.entries[at + 1 - run].index
    }

    /// The last entry of `term` at or before `up_to`, if the log has one.
    pub(crate) fn last_index_of_term(&self, term: Term, up_to: LogIndex) -> Option<LogIndex> {
        self.between(self.base_index, up_to.min(self.last_index()))
            .iter()
            .rev()
            .take_while(|e| e.term >= term)
            .find(|e| e.term == term)
            .map(|e| e.index)
    }

    /// Whether a log ending in (`index`, `term`) is at least as up-to-date as
    /// this one (§5.4.1): the later last term wins, then the longer log.
    pub(crate) fn is_up_to_date(&self, index: LogIndex, term: Term) -> bool {
        (term, index) >= (self.last_term(), self.last_index())
    }

    /// The configuration in effect at `index` and where it was set. A
    /// configuration holds from the entry that carries it (thesis §4.1).
    pub(crate) fn membership_at(&self, index: LogIndex) -> (LogIndex, &Membership) {
        self.between(self.base_index, index.min(self.last_index()))
            .iter()
            .rev()
            .find_map(|e| match &e.payload {
                EntryPayload::Config(membership) => Some((e.index, membership)),
                _ => None,
            })
            .unwrap_or((self.base_index, &self.base_membership))
    }

    /// Describes a snapshot taken at `index`; `None` if the term there is
    /// unknown.
    pub(crate) fn snapshot_meta(&self, index: LogIndex) -> Option<SnapshotMeta> {
        Some(SnapshotMeta {
            last_index: index,
            last_term: self.term_at(index)?,
            membership: self.membership_at(index).1.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::testutil::entries;
    use crate::types::NodeId;

    /// Terms of the entries after `base`; `base` itself has term 1.
    fn log(base: u64, terms: &[u64]) -> RaftLog {
        let snapshot = (base > 0).then(|| Snapshot {
            meta: SnapshotMeta {
                last_index: LogIndex(base),
                last_term: Term(1),
                membership: Membership::default(),
            },
            data: Arc::new(Vec::new()),
        });
        RaftLog::new(
            Membership::default(),
            snapshot.as_ref(),
            entries(base + 1, terms),
        )
        .unwrap()
    }

    #[test]
    fn terms_are_known_from_the_snapshot_to_the_end() {
        let log = log(5, &[1, 2, 2]);
        let cases = [
            (0, None),
            (4, None),
            (5, Some(1)),
            (6, Some(1)),
            (8, Some(2)),
            (9, None),
            (u64::MAX, None),
        ];
        for (index, term) in cases {
            assert_eq!(log.term_at(LogIndex(index)), term.map(Term), "at {index}");
        }
        assert_eq!((log.last_index(), log.last_term()), (LogIndex(8), Term(2)));
    }

    #[test]
    fn up_to_date_compares_term_then_length() {
        let log = log(0, &[1, 2, 2]);
        for (index, term, expected) in [
            (3, 2, true),
            (4, 2, true),
            (2, 2, false),
            (1, 3, true),
            (9, 1, false),
        ] {
            assert_eq!(
                log.is_up_to_date(LogIndex(index), Term(term)),
                expected,
                "({index}, {term})"
            );
        }
    }

    #[test]
    fn term_runs_are_found_for_conflict_hints() {
        let log = log(2, &[1, 3, 3, 3, 5]);
        assert_eq!(log.first_index_of_run(LogIndex(6)), LogIndex(4));
        assert_eq!(log.first_index_of_run(LogIndex(3)), LogIndex(3));
        assert_eq!(
            log.last_index_of_term(Term(3), LogIndex(7)),
            Some(LogIndex(6))
        );
        assert_eq!(
            log.last_index_of_term(Term(3), LogIndex(5)),
            Some(LogIndex(5))
        );
        assert_eq!(log.last_index_of_term(Term(4), LogIndex(7)), None);
    }

    #[test]
    fn batches_respect_limits_but_always_carry_one_entry() {
        let mut log = log(0, &[]);
        for i in 1..=4 {
            log.append(Entry {
                term: Term(1),
                index: LogIndex(i),
                payload: EntryPayload::Command(vec![0; 10]),
            });
        }
        for (max_entries, max_bytes, expected) in [(9, 999, 4), (2, 999, 2), (9, 25, 2), (9, 1, 1)]
        {
            assert_eq!(
                log.batch(LogIndex(1), max_entries, max_bytes).len(),
                expected
            );
        }
        assert!(log.batch(LogIndex(5), 9, 999).is_empty());
    }

    #[test]
    fn ranges_and_truncation() {
        let mut log = log(2, &[1, 1, 1]);
        assert_eq!(log.between(LogIndex(2), LogIndex(4)).len(), 2);
        assert_eq!(log.between(LogIndex(5), LogIndex(5)).len(), 0);
        log.truncate_from(LogIndex(4));
        assert_eq!(log.last_index(), LogIndex(3));
        log.truncate_from(LogIndex(9));
        assert_eq!(log.last_index(), LogIndex(3));
    }

    #[test]
    fn membership_follows_the_last_config_entry() {
        let mut log = log(2, &[1]);
        let new = Membership::from_voters([NodeId(7)]);
        log.append(Entry {
            term: Term(1),
            index: LogIndex(4),
            payload: EntryPayload::Config(new.clone()),
        });
        assert_eq!(log.membership_at(LogIndex(3)).0, LogIndex(2));
        assert_eq!(log.membership_at(LogIndex(4)), (LogIndex(4), &new));
        assert_eq!(log.snapshot_meta(LogIndex(4)).unwrap().membership, new);
        assert_eq!(log.snapshot_meta(LogIndex(5)), None);
    }

    #[test]
    fn gaps_in_the_recovered_log_are_an_error() {
        let mut broken = entries(1, &[1, 1, 1]);
        broken.remove(1);
        assert_eq!(
            RaftLog::new(Membership::default(), None, broken).err(),
            Some(ConfigError::LogNotContiguous {
                expected: LogIndex(2),
                found: LogIndex(3),
            })
        );
    }
}
