//! Which directed links work, and what happens to each message.

use std::collections::{BTreeMap, BTreeSet};

use ferrokv_raft::NodeId;

use crate::config::NetworkConfig;
use crate::rng::SimRng;

/// The simulated network. Links are directed, so one-way failures are
/// possible.
#[derive(Debug)]
pub struct Network {
    config: NetworkConfig,
    cut: BTreeSet<(NodeId, NodeId)>,
    extra_delay_ms: BTreeMap<(NodeId, NodeId), u64>,
}

impl Network {
    /// A fully connected network.
    #[must_use]
    pub fn new(config: NetworkConfig) -> Self {
        Self {
            config,
            cut: BTreeSet::new(),
            extra_delay_ms: BTreeMap::new(),
        }
    }

    /// Cuts the link from `from` to `to`, in that direction only.
    pub fn cut(&mut self, from: NodeId, to: NodeId) {
        self.cut.insert((from, to));
    }

    /// Restores one direction of a link.
    pub fn mend(&mut self, from: NodeId, to: NodeId) {
        self.cut.remove(&(from, to));
        self.extra_delay_ms.remove(&(from, to));
    }

    /// Makes every later message from `from` to `to` take `ms` longer.
    pub fn slow_down(&mut self, from: NodeId, to: NodeId, ms: u64) {
        self.extra_delay_ms.insert((from, to), ms);
    }

    /// Restores every link, slowed ones too.
    pub fn heal(&mut self) {
        self.cut.clear();
        self.extra_delay_ms.clear();
    }

    /// Stops random loss, duplication and long delays. Ordinary delays stay.
    pub fn make_reliable(&mut self) {
        self.config.drop_permille = 0;
        self.config.duplicate_permille = 0;
        self.config.slow_permille = 0;
    }

    /// Undoes [`Network::make_reliable`].
    pub fn make_unreliable(&mut self, config: NetworkConfig) {
        self.config = config;
    }

    /// Whether messages from `from` can reach `to`.
    #[must_use]
    pub fn connected(&self, from: NodeId, to: NodeId) -> bool {
        self.cut.is_empty() || !self.cut.contains(&(from, to))
    }

    /// The cut links.
    pub fn cut_links(&self) -> impl Iterator<Item = (NodeId, NodeId)> + '_ {
        self.cut.iter().copied()
    }

    /// Decides the fate of one message: the delay of each copy delivered, so
    /// both `None` means it is lost.
    pub fn route(&self, from: NodeId, to: NodeId, rng: &mut SimRng) -> [Option<u64>; 2] {
        if !self.connected(from, to) || rng.chance(self.config.drop_permille) {
            return [None, None];
        }
        let extra = self.extra_delay_ms.get(&(from, to)).copied().unwrap_or(0);
        let first = extra + self.delay(rng);
        let second = rng
            .chance(self.config.duplicate_permille)
            .then(|| extra + self.delay(rng));
        [Some(first), second]
    }

    fn delay(&self, rng: &mut SimRng) -> u64 {
        let c = &self.config;
        if rng.chance(c.slow_permille) {
            rng.between(c.max_delay_ms, c.slow_max_ms)
        } else {
            rng.between(c.min_delay_ms, c.max_delay_ms)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ScenarioConfig;

    const A: NodeId = NodeId(1);
    const B: NodeId = NodeId(2);

    #[test]
    fn cuts_are_one_way_until_healed() {
        let mut net = Network::new(ScenarioConfig::quiet(3).network);
        let mut rng = SimRng::new(1);
        net.cut(A, B);
        assert_eq!(net.route(A, B, &mut rng), [None, None]);
        assert!(net.route(B, A, &mut rng)[0].is_some());
        net.heal();
        assert!(net.route(A, B, &mut rng)[0].is_some());
        net.slow_down(A, B, 1_000);
        assert!(net.route(A, B, &mut rng)[0].is_some_and(|d| d > 1_000));
        assert!(net.route(B, A, &mut rng)[0].is_some_and(|d| d < 10));
    }

    #[test]
    fn loss_duplication_and_slow_messages_happen_until_made_reliable() {
        let mut config = ScenarioConfig::quiet(3).network;
        config.drop_permille = 200;
        config.duplicate_permille = 200;
        config.slow_permille = 200;
        config.slow_max_ms = 500;
        let mut net = Network::new(config);
        let mut rng = SimRng::new(3);
        let fates: Vec<_> = (0..500).map(|_| net.route(A, B, &mut rng)).collect();
        assert!(fates.contains(&[None, None]));
        assert!(fates.iter().any(|f| f[1].is_some()));
        assert!(fates.iter().any(|f| f[0].is_some_and(|d| d > 100)));
        net.make_reliable();
        for _ in 0..500 {
            let fate = net.route(A, B, &mut rng);
            assert!(fate[0].is_some_and(|d| (1..=3).contains(&d)));
            assert_eq!(fate[1], None);
        }
    }
}
