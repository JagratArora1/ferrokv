//! Index-to-term map of the stored log, used to check requests.

use ferrokv_raft::{LogIndex, Term};

/// The terms of a log, as runs of equal terms, so its size follows the number
/// of elections and not the number of entries.
#[derive(Debug, Clone)]
pub(crate) struct TermRuns {
    /// First index of each run and its term, in order. The first run starts at
    /// the snapshot (index 0, term 0 without one).
    runs: Vec<(LogIndex, Term)>,
    last: LogIndex,
}

impl TermRuns {
    /// An empty log that follows a snapshot at `index`.
    pub(crate) fn starting_after(index: LogIndex, term: Term) -> Self {
        Self {
            runs: vec![(index, term)],
            last: index,
        }
    }

    pub(crate) fn last_index(&self) -> LogIndex {
        self.last
    }

    pub(crate) fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index > self.last {
            return None;
        }
        let after = self.runs.partition_point(|(start, _)| *start <= index);
        Some(self.runs.get(after.checked_sub(1)?)?.1)
    }

    /// Records the entry after the last one.
    pub(crate) fn push(&mut self, term: Term) {
        self.last = self.last.next();
        if self.runs.last().map(|(_, t)| *t) != Some(term) {
            self.runs.push((self.last, term));
        }
    }

    /// Forgets `from` and everything after it.
    pub(crate) fn truncate(&mut self, from: LogIndex) {
        self.runs.retain(|(start, _)| *start < from);
        self.last = self.last.min(LogIndex(from.0.saturating_sub(1)));
    }

    /// Forgets everything before `index`.
    pub(crate) fn compact(&mut self, index: LogIndex) {
        let after = self.runs.partition_point(|(start, _)| *start <= index);
        if let Some(run) = after.checked_sub(1) {
            self.runs.drain(..run);
            self.runs[0].0 = index;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_pushes_truncations_and_compactions() {
        let mut log = TermRuns::starting_after(LogIndex(0), Term(0));
        for term in [1, 1, 2, 4, 4] {
            log.push(Term(term));
        }
        let terms = |log: &TermRuns| -> Vec<Option<u64>> {
            (0..7)
                .map(|i| log.term_at(LogIndex(i)).map(|t| t.0))
                .collect()
        };
        let (a, b, c, d) = (Some(0), Some(1), Some(2), Some(4));
        assert_eq!(terms(&log), [a, b, b, c, d, d, None]);
        log.compact(LogIndex(2));
        assert_eq!(terms(&log), [None, None, b, c, d, d, None]);
        log.truncate(LogIndex(4));
        assert_eq!(terms(&log), [None, None, b, c, None, None, None]);
        log.push(Term(5));
        assert_eq!(terms(&log), [None, None, b, c, Some(5), None, None]);
    }
}
