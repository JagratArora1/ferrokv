//! Which directed peer links currently carry traffic.
//!
//! The proxy consults this table for every connection and every chunk it
//! forwards. Links are directed, so the harness can also model asymmetric
//! (one-way) partitions, which are a classic source of Raft liveness bugs.
//!
//! Nodes are numbered `0..n` here; the harness maps index `i` to Raft node id
//! `i + 1`.

use std::time::Duration;

/// What the proxy does with bytes travelling over one directed link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkAction {
    /// Forward at once.
    Pass,
    /// Swallow silently: the sender sees no error, the receiver sees nothing.
    Blackhole,
    /// Forward, in order, after this long.
    Delay(Duration),
}

/// Reachability and delay between `n` nodes, numbered `0..n`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkTable {
    n: usize,
    /// `up[from * n + to]`.
    up: Vec<bool>,
    /// `delay[from * n + to]`; zero means no added delay.
    delay: Vec<Duration>,
}

impl LinkTable {
    /// A fully connected table for `n` nodes.
    #[must_use]
    pub fn new(n: usize) -> Self {
        Self {
            n,
            up: vec![true; n * n],
            delay: vec![Duration::ZERO; n * n],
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

    /// What to do with traffic from `from` to `to`. A cut link swallows
    /// traffic whatever its delay.
    #[must_use]
    pub fn action(&self, from: usize, to: usize) -> LinkAction {
        if !self.allows(from, to) {
            return LinkAction::Blackhole;
        }
        match self.delay[from * self.n + to] {
            Duration::ZERO => LinkAction::Pass,
            delay => LinkAction::Delay(delay),
        }
    }

    /// Sets the added delay of the one-way link `from -> to`.
    pub fn set_delay(&mut self, from: usize, to: usize, delay: Duration) {
        if from < self.n && to < self.n && from != to {
            self.delay[from * self.n + to] = delay;
        }
    }

    /// Sets the added delay of every link to and from `node`.
    pub fn delay_node(&mut self, node: usize, delay: Duration) {
        for other in 0..self.n {
            self.set_delay(node, other, delay);
            self.set_delay(other, node, delay);
        }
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

    /// Restores every link and removes every delay.
    pub fn heal(&mut self) {
        self.up.fill(true);
        self.delay.fill(Duration::ZERO);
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
    fn action_combines_cuts_and_delays() {
        let ms = Duration::from_millis(50);
        let mut t = LinkTable::new(3);
        assert_eq!(t.action(0, 1), LinkAction::Pass);
        t.delay_node(1, ms);
        assert_eq!(t.action(0, 1), LinkAction::Delay(ms));
        assert_eq!(t.action(1, 2), LinkAction::Delay(ms));
        assert_eq!(t.action(0, 2), LinkAction::Pass);
        t.set(0, 1, false);
        assert_eq!(t.action(0, 1), LinkAction::Blackhole);
        t.heal();
        assert_eq!(t, LinkTable::new(3));
    }

    #[test]
    fn out_of_range_nodes_reach_nothing() {
        let t = LinkTable::new(2);
        assert!(!t.allows(0, 2));
        assert!(!t.allows(5, 5));
    }
}
