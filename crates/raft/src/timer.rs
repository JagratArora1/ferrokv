//! Randomized election timeouts (§5.2).
//!
//! Each follower waits a random number of ticks before starting an election,
//! so that two followers rarely time out together and split the vote. ferrokv
//! draws the timeout uniformly from `[base, 2 * base)` ticks, the same interval
//! shape etcd's Raft uses.

use rand::{Rng, RngExt};

use crate::error::ConfigError;

/// The election timeout setting, in logical ticks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ElectionTimeout {
    base_ticks: u64,
}

impl ElectionTimeout {
    /// Creates a timeout whose samples fall in `[base_ticks, 2 * base_ticks)`.
    ///
    /// # Errors
    ///
    /// Returns an error if `base_ticks` is zero or `2 * base_ticks` overflows.
    pub fn new(base_ticks: u64) -> Result<Self, ConfigError> {
        if base_ticks == 0 {
            return Err(ConfigError::ZeroElectionTimeout);
        }
        if base_ticks.checked_mul(2).is_none() {
            return Err(ConfigError::ElectionTimeoutTooLarge(base_ticks));
        }
        Ok(Self { base_ticks })
    }

    /// The lower bound of the interval, in ticks.
    #[must_use]
    pub fn base_ticks(&self) -> u64 {
        self.base_ticks
    }

    /// Draws a fresh timeout in `[base, 2 * base)` ticks.
    pub fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> u64 {
        rng.random_range(self.base_ticks..self.base_ticks * 2)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::rng::rng_from_seed;

    fn samples(seed: u64, n: usize) -> Vec<u64> {
        let timeout = ElectionTimeout::new(10).unwrap();
        let mut rng = rng_from_seed(seed);
        (0..n).map(|_| timeout.sample(&mut rng)).collect()
    }

    #[test]
    fn same_seed_gives_the_same_timeouts() {
        assert_eq!(samples(42, 100), samples(42, 100));
    }

    #[test]
    fn different_seeds_give_different_timeouts() {
        assert_ne!(samples(1, 64), samples(2, 64));
    }

    #[test]
    fn rejects_bad_configuration() {
        assert_eq!(
            ElectionTimeout::new(0),
            Err(ConfigError::ZeroElectionTimeout)
        );
        assert_eq!(
            ElectionTimeout::new(u64::MAX),
            Err(ConfigError::ElectionTimeoutTooLarge(u64::MAX))
        );
    }

    proptest! {
        #[test]
        fn samples_stay_in_base_to_twice_base(base in 1u64..10_000, seed: u64) {
            let timeout = ElectionTimeout::new(base).unwrap();
            let mut rng = rng_from_seed(seed);
            for _ in 0..32 {
                let t = timeout.sample(&mut rng);
                prop_assert!(t >= base && t < base * 2, "{t} not in [{base}, {})", base * 2);
            }
        }
    }
}
