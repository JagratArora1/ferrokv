//! Which directed peer links currently carry traffic.
//!
//! The proxy consults this table for every connection and every chunk it
//! forwards. Links are directed, so the harness can also model asymmetric
//! (one-way) partitions, which are a classic source of Raft liveness bugs.

/// Reachability between `n` nodes, numbered `0..n`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkTable {
    n: usize,
    /// `up[from * n + to]`.
    up: Vec<bool>,
}

impl LinkTable {
    /// A fully connected table for `n` nodes.
    #[must_use]
    pub fn new(n: usize) -> Self {
        Self {
            n,
            up: vec![true; n * n],
        }
    }

    /// Number of nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the table has no nodes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Whether traffic from `from` reaches `to`. A node always reaches itself;
    /// out-of-range nodes reach nothing.
    #[must_use]
    pub fn allows(&self, from: usize, to: usize) -> bool {
        if from >= self.n || to >= self.n {
            return false;
        }
        from == to || self.up[from * self.n + to]
    }

    /// Cuts or restores the one-way link `from -> to`.
    pub fn set(&mut self, from: usize, to: usize, up: bool) {
        if from < self.n && to < self.n && from != to {
            self.up[from * self.n + to] = up;
        }
    }

    /// Splits the cluster: nodes in the same group can talk, nodes in
    /// different groups cannot. Nodes listed in no group are isolated.
    pub fn partition(&mut self, groups: &[&[usize]]) {
        let mut group_of = vec![None; self.n];
        for (g, members) in groups.iter().enumerate() {
            for &m in *members {
                if m < self.n {
                    group_of[m] = Some(g);
                }
            }
        }
        for from in 0..self.n {
            for to in 0..self.n {
                let same = group_of[from].is_some() && group_of[from] == group_of[to];
                self.up[from * self.n + to] = same;
            }
        }
    }

    /// Cuts every link to and from `node`.
    pub fn isolate(&mut self, node: usize) {
        for other in 0..self.n {
            self.set(node, other, false);
            self.set(other, node, false);
        }
    }

    /// Restores every link.
    pub fn heal(&mut self) {
        self.up.fill(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_fully_connected() {
        let t = LinkTable::new(3);
        for a in 0..3 {
            for b in 0..3 {
                assert!(t.allows(a, b));
            }
        }
    }

    #[test]
    fn partition_separates_groups_and_heal_restores() {
        let mut t = LinkTable::new(5);
        t.partition(&[&[0, 1], &[2, 3, 4]]);
        assert!(t.allows(0, 1) && t.allows(3, 4));
        assert!(!t.allows(1, 2) && !t.allows(4, 0));
        t.heal();
        assert!(t.allows(1, 2));
    }

    #[test]
    fn one_way_links_model_asymmetric_partitions() {
        let mut t = LinkTable::new(3);
        t.set(0, 1, false);
        assert!(!t.allows(0, 1));
        assert!(t.allows(1, 0));
    }

    #[test]
    fn isolate_cuts_both_directions_but_not_self() {
        let mut t = LinkTable::new(3);
        t.isolate(2);
        assert!(!t.allows(2, 0) && !t.allows(1, 2));
        assert!(t.allows(2, 2) && t.allows(0, 1));
    }

    #[test]
    fn out_of_range_nodes_reach_nothing() {
        let t = LinkTable::new(2);
        assert!(!t.allows(0, 2));
        assert!(!t.allows(5, 5));
    }
}
