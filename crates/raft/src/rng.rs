//! The seedable random number generator used by the Raft core.
//!
//! Every source of randomness in the core (the election timeout and the mark on follower reads)
//! comes from one generator owned by the node. The simulator seeds it from the
//! scenario seed, so a failing run replays exactly; the server seeds it from
//! the operating system.

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

/// The PRNG type the core uses.
///
/// ChaCha8 is chosen over `rand::rngs::StdRng` because `rand_chacha` documents
/// its output stream as stable across platforms and releases, while `StdRng`'s
/// algorithm may change between `rand` versions. Reproducing a simulation
/// failure from its seed depends on that stability.
pub type DeterministicRng = ChaCha8Rng;

/// Builds the core's PRNG from a 64-bit seed.
#[must_use]
pub fn rng_from_seed(seed: u64) -> DeterministicRng {
    ChaCha8Rng::seed_from_u64(seed)
}
