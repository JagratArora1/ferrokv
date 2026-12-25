//! What a leader knows about one follower's log, and how fast it may send.

use std::collections::VecDeque;

use crate::message::Snapshot;
use crate::types::LogIndex;

/// How the leader sends entries to a follower.
#[derive(Debug)]
enum Pace {
    /// The match point is unknown: one append at a time until it is found.
    Probe {
        /// An append is out; wait for its reply or for a heartbeat's.
        waiting: bool,
    },
    /// The logs match up to `next_index`: send ahead without waiting.
    Replicate,
    /// The entries it needs are compacted away: send the snapshot, one chunk
    /// at a time (§7).
    Snapshot(Transfer),
}

/// A snapshot on its way to a follower.
#[derive(Debug)]
pub(crate) struct Transfer {
    pub(crate) snapshot: Snapshot,
    /// Start of the chunk in flight.
    pub(crate) offset: usize,
    /// Ticks since that chunk was sent.
    pub(crate) idle_ticks: u64,
}

/// A leader's view of one follower (Figure 2, volatile state on leaders).
#[derive(Debug)]
pub(crate) struct Progress {
    /// Highest index known to match and be durable on the follower.
    pub(crate) match_index: LogIndex,
    /// Next index to send; always above `match_index`.
    pub(crate) next_index: LogIndex,
    /// Ticks since the follower last answered.
    pub(crate) silent_ticks: u64,
    /// Latest heartbeat round the follower echoed (thesis §6.4).
    pub(crate) acked_round: u64,
    pace: Pace,
    /// Last index of each unacknowledged append, oldest first.
    inflight: VecDeque<LogIndex>,
}

impl Progress {
    /// A follower a new leader knows nothing about (§5.3).
    pub(crate) fn new(next_index: LogIndex) -> Self {
        Self {
            match_index: LogIndex::ZERO,
            next_index,
            silent_ticks: 0,
            acked_round: 0,
            pace: Pace::Probe { waiting: false },
            inflight: VecDeque::new(),
        }
    }

    /// Whether another append with entries may go out now.
    pub(crate) fn can_send(&self, max_inflight: usize) -> bool {
        match self.pace {
            Pace::Probe { waiting } => !waiting,
            Pace::Replicate => self.inflight.len() < max_inflight,
            Pace::Snapshot(_) => false,
        }
    }

    /// Whether the follower's log is known to match and it only needs new
    /// entries.
    pub(crate) fn is_replicating(&self) -> bool {
        matches!(self.pace, Pace::Replicate)
    }

    /// Records an append whose last entry is `last`.
    pub(crate) fn sent(&mut self, last: LogIndex) {
        match &mut self.pace {
            Pace::Probe { waiting } => *waiting = true,
            Pace::Replicate => {
                self.inflight.push_back(last);
                self.next_index = last.next();
            }
            Pace::Snapshot(_) => {}
        }
    }

    /// The follower matches up to `index`. Returns whether that is news.
    pub(crate) fn accepted(&mut self, index: LogIndex) -> bool {
        let advanced = index > self.match_index;
        self.match_index = self.match_index.max(index);
        if !matches!(self.pace, Pace::Replicate) && index.next() >= self.next_index {
            self.pace = Pace::Replicate;
            self.inflight.clear();
        }
        self.next_index = self.next_index.max(self.match_index.next());
        while self
            .inflight
            .front()
            .is_some_and(|&i| i <= self.match_index)
        {
            self.inflight.pop_front();
        }
        advanced
    }

    /// Whether a rejection of `rejected_prev` still says something: the
    /// network may deliver it late or twice.
    pub(crate) fn is_current_rejection(&self, rejected_prev: LogIndex) -> bool {
        rejected_prev > self.match_index
            && match self.pace {
                Pace::Probe { .. } => rejected_prev.next() == self.next_index,
                Pace::Replicate => rejected_prev < self.next_index,
                Pace::Snapshot(_) => false,
            }
    }

    /// Switches to sending `snapshot`. Entries resume right after it.
    pub(crate) fn start_transfer(&mut self, snapshot: Snapshot) {
        self.next_index = snapshot.meta.last_index.next();
        self.inflight.clear();
        self.pace = Pace::Snapshot(Transfer {
            snapshot,
            offset: 0,
            idle_ticks: 0,
        });
    }

    /// The snapshot transfer under way, if any.
    pub(crate) fn transfer_mut(&mut self) -> Option<&mut Transfer> {
        match &mut self.pace {
            Pace::Snapshot(transfer) => Some(transfer),
            _ => None,
        }
    }

    /// Goes back to probing at `next`, forgetting what was in flight.
    pub(crate) fn probe_from(&mut self, next: LogIndex) {
        self.next_index = next.max(self.match_index.next());
        self.pace = Pace::Probe { waiting: false };
        self.inflight.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probes_send_one_append_then_open_the_window() {
        let mut p = Progress::new(LogIndex(5));
        assert!(p.can_send(2));
        p.sent(LogIndex(6));
        assert!(!p.can_send(2));
        assert_eq!(p.next_index, LogIndex(5), "a probe is not optimistic");

        assert!(p.accepted(LogIndex(6)));
        p.sent(LogIndex(7));
        assert!(p.can_send(2));
        p.sent(LogIndex(8));
        assert!(!p.can_send(2), "window of 2 is full");
        assert!(p.accepted(LogIndex(7)));
        assert!(p.can_send(2));
    }

    #[test]
    fn a_later_ack_frees_the_earlier_appends() {
        let mut p = Progress::new(LogIndex(1));
        p.accepted(LogIndex(0));
        for i in 1..=3 {
            p.sent(LogIndex(i));
        }
        p.accepted(LogIndex(3));
        assert!(p.inflight.is_empty());
        assert!(!p.accepted(LogIndex(2)), "late ack is not news");
        assert_eq!(p.match_index, LogIndex(3));
    }

    #[test]
    fn stale_rejections_are_recognised() {
        let mut p = Progress::new(LogIndex(5));
        assert!(p.is_current_rejection(LogIndex(4)));
        assert!(!p.is_current_rejection(LogIndex(3)));
        p.accepted(LogIndex(4));
        assert!(!p.is_current_rejection(LogIndex(4)));
        p.sent(LogIndex(9));
        assert!(p.is_current_rejection(LogIndex(9)));
        assert!(!p.is_current_rejection(LogIndex(10)));
    }
}
