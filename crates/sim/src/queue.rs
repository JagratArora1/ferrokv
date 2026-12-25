//! The event queue, ordered by virtual time and then by insertion.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// An item due at some time.
#[derive(Debug)]
struct Scheduled<T> {
    at: u64,
    seq: u64,
    item: T,
}

impl<T> PartialEq for Scheduled<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T> Eq for Scheduled<T> {}

impl<T> PartialOrd for Scheduled<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for Scheduled<T> {
    /// Reversed, because `BinaryHeap` pops the greatest item.
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.seq).cmp(&(self.at, self.seq))
    }
}

/// A priority queue whose order is total and independent of `T`: items due at
/// the same time come out in the order they were scheduled.
#[derive(Debug)]
pub struct EventQueue<T> {
    heap: BinaryHeap<Scheduled<T>>,
    next_seq: u64,
}

impl<T> Default for EventQueue<T> {
    fn default() -> Self {
        Self {
            heap: BinaryHeap::new(),
            next_seq: 0,
        }
    }
}

impl<T> EventQueue<T> {
    /// Schedules `item` for time `at`.
    pub fn push(&mut self, at: u64, item: T) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.heap.push(Scheduled { at, seq, item });
    }

    /// Takes the next item and the time it is due.
    pub fn pop(&mut self) -> Option<(u64, T)> {
        self.heap.pop().map(|s| (s.at, s.item))
    }

    /// When the next item is due.
    #[must_use]
    pub fn next_at(&self) -> Option<u64> {
        self.heap.peek().map(|s| s.at)
    }

    /// Everything still queued, in the order it will come out.
    #[must_use]
    pub fn in_order(&self) -> Vec<(u64, &T)> {
        let mut items: Vec<&Scheduled<T>> = self.heap.iter().collect();
        items.sort_unstable_by_key(|s| (s.at, s.seq));
        items.into_iter().map(|s| (s.at, &s.item)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_by_time_then_insertion() {
        let mut queue = EventQueue::default();
        for (at, item) in [(5, 'c'), (1, 'a'), (5, 'd'), (1, 'b')] {
            queue.push(at, item);
        }
        assert_eq!(queue.next_at(), Some(1));
        let peeked: Vec<char> = queue.in_order().iter().map(|(_, c)| **c).collect();
        assert_eq!(peeked, ['a', 'b', 'c', 'd']);
        let popped: Vec<_> = std::iter::from_fn(|| queue.pop()).collect();
        assert_eq!(popped, [(1, 'a'), (1, 'b'), (5, 'c'), (5, 'd')]);
    }
}
