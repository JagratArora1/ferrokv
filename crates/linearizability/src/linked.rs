//! A doubly linked list over the indices `0..n` with O(1) removal and undo
//! (Knuth's "dancing links"), used to walk the not-yet-linearized operations.

/// The indices `0..n` in ascending order, minus those removed.
#[derive(Debug)]
pub(crate) struct LinkedIndices {
    /// `next[i]` for each index; `next[n]` is the head (`n` is the sentinel).
    next: Vec<usize>,
    prev: Vec<usize>,
}

impl LinkedIndices {
    /// All of `0..n`.
    pub(crate) fn new(n: usize) -> Self {
        Self {
            next: (1..=n).chain([0]).collect(),
            prev: [n].into_iter().chain(0..n).collect(),
        }
    }

    fn sentinel(&self) -> usize {
        self.next.len() - 1
    }

    /// The smallest index still present.
    pub(crate) fn head(&self) -> Option<usize> {
        self.after(self.sentinel())
    }

    /// The next present index after `i`, which must be present itself.
    pub(crate) fn after(&self, i: usize) -> Option<usize> {
        let next = self.next[i];
        (next != self.sentinel()).then_some(next)
    }

    /// Present indices in ascending order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        std::iter::successors(self.head(), |&i| self.after(i))
    }

    /// Unlinks `i`, which must be present.
    pub(crate) fn remove(&mut self, i: usize) {
        let (prev, next) = (self.prev[i], self.next[i]);
        self.next[prev] = next;
        self.prev[next] = prev;
    }

    /// Undoes `remove(i)`. Removals must be undone in reverse order.
    pub(crate) fn restore(&mut self, i: usize) {
        let (prev, next) = (self.prev[i], self.next[i]);
        self.next[prev] = i;
        self.prev[next] = i;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removes_and_restores_in_reverse_order() {
        let mut list = LinkedIndices::new(4);
        let all = |l: &LinkedIndices| l.iter().collect::<Vec<_>>();
        assert_eq!(all(&list), [0, 1, 2, 3]);
        list.remove(0);
        list.remove(2);
        list.remove(1);
        assert_eq!(all(&list), [3]);
        list.remove(3);
        assert_eq!(list.head(), None);
        for i in [3, 1, 2, 0] {
            list.restore(i);
        }
        assert_eq!(all(&list), [0, 1, 2, 3]);
        assert_eq!(LinkedIndices::new(0).head(), None);
    }
}
