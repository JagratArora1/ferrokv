//! The one source of randomness in a run.
//!
//! Only `u64` ranges are drawn: `usize` ranges could consume the stream
//! differently on 32-bit targets, and a seed must replay the same run in the
//! browser (`wasm32`) as natively.

use ferrokv_raft::{DeterministicRng, rng_from_seed};
use rand::RngExt;

/// Seeded random choices for the simulator.
#[derive(Debug)]
pub struct SimRng(DeterministicRng);

impl SimRng {
    /// The generator for `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self(rng_from_seed(seed))
    }

    /// A number in `low..=high` (`low` if the range is empty).
    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        if high <= low {
            return low;
        }
        self.0.random_range(low..=high)
    }

    /// A number in `0..n` (0 if `n` is 0).
    pub fn below(&mut self, n: u64) -> u64 {
        self.between(0, n.saturating_sub(1))
    }

    /// True with probability `permille / 1000`. Draws nothing when the answer
    /// is certain to be no, so disabled faults cost nothing.
    pub fn chance(&mut self, permille: u64) -> bool {
        permille > 0 && self.below(1000) < permille
    }

    /// A seed for a dependent generator, such as a node's election timer.
    pub fn next_seed(&mut self) -> u64 {
        self.0.random()
    }

    /// One element of `items`, or `None` if there are none.
    pub fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        let i = self.below(items.len() as u64);
        items.get(usize::try_from(i).unwrap_or(0)).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draws_stay_in_range_and_replay() {
        let draw = |seed| {
            let mut rng = SimRng::new(seed);
            (0..200).map(|_| rng.between(3, 9)).collect::<Vec<_>>()
        };
        assert!(draw(1).iter().all(|n| (3..=9).contains(n)));
        assert_eq!(draw(1), draw(1));
        assert_ne!(draw(1), draw(2));
    }

    #[test]
    fn degenerate_ranges_do_not_panic() {
        let mut rng = SimRng::new(0);
        assert_eq!(rng.between(5, 5), 5);
        assert_eq!(rng.between(5, 1), 5);
        assert_eq!(rng.below(0), 0);
        assert!(!rng.chance(0));
        assert!(rng.chance(1000));
        assert_eq!(rng.pick::<u64>(&[]), None);
    }
}
