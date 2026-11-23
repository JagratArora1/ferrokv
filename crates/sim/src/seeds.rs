//! Choosing which seeds to run, and running them.
//!
//! - `FERROKV_SIM_SEED=<u64>` runs exactly that seed, to reproduce a failure.
//! - `FERROKV_SIM_SEEDS=<count>` runs seeds `0..count`, for soak runs.
//! - Otherwise each test runs its own default count, kept small enough that
//!   `cargo test` stays fast.

use std::panic::{AssertUnwindSafe, catch_unwind};

use thiserror::Error;

/// Environment variable that pins a single seed.
pub const SEED_VAR: &str = "FERROKV_SIM_SEED";
/// Environment variable that sets how many seeds to run.
pub const COUNT_VAR: &str = "FERROKV_SIM_SEEDS";

/// Which seeds a simulation test runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedPlan {
    /// Exactly one seed.
    One(u64),
    /// `count` consecutive seeds starting at `start`.
    Range {
        /// First seed.
        start: u64,
        /// Number of seeds.
        count: u64,
    },
}

/// A seed environment variable could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SeedError {
    /// `FERROKV_SIM_SEED` is not a `u64`.
    #[error("{SEED_VAR} must be an unsigned 64-bit integer, got {0:?}")]
    InvalidSeed(String),
    /// `FERROKV_SIM_SEEDS` is not a `u64`.
    #[error("{COUNT_VAR} must be an unsigned 64-bit integer, got {0:?}")]
    InvalidCount(String),
}

impl SeedPlan {
    /// Reads the plan from `FERROKV_SIM_SEED` / `FERROKV_SIM_SEEDS`.
    ///
    /// # Errors
    ///
    /// Returns an error if a variable is set but is not a `u64`.
    pub fn from_env(default_count: u64) -> Result<Self, SeedError> {
        let seed = std::env::var(SEED_VAR).ok();
        let count = std::env::var(COUNT_VAR).ok();
        Self::from_values(seed.as_deref(), count.as_deref(), default_count)
    }

    /// Builds the plan from raw variable values. A pinned seed wins over a
    /// count.
    ///
    /// # Errors
    ///
    /// Returns an error if a value is present but is not a `u64`.
    pub fn from_values(
        seed: Option<&str>,
        count: Option<&str>,
        default_count: u64,
    ) -> Result<Self, SeedError> {
        if let Some(raw) = seed {
            return raw
                .trim()
                .parse()
                .map(SeedPlan::One)
                .map_err(|_| SeedError::InvalidSeed(raw.to_owned()));
        }
        let count = match count {
            Some(raw) => raw
                .trim()
                .parse()
                .map_err(|_| SeedError::InvalidCount(raw.to_owned()))?,
            None => default_count,
        };
        Ok(SeedPlan::Range { start: 0, count })
    }

    /// The seeds in this plan, in order.
    pub fn seeds(&self) -> impl Iterator<Item = u64> + use<> {
        let (start, count) = match *self {
            SeedPlan::One(seed) => (seed, 1),
            SeedPlan::Range { start, count } => (start, count),
        };
        (0..count).map(move |i| start.wrapping_add(i))
    }
}

/// A simulation run failed. The message says how to replay it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "simulation failed for seed {seed}: {message}\n\
     reproduce with: {SEED_VAR}={seed} cargo test -p ferrokv-sim"
)]
pub struct SimFailure {
    /// The seed that failed.
    pub seed: u64,
    /// What went wrong: an invariant violation or a panic message.
    pub message: String,
}

/// Runs `scenario` once per seed in `plan`, stopping at the first failure.
/// A panic inside the scenario counts as a failure of that seed.
///
/// Returns how many seeds passed.
///
/// # Errors
///
/// Returns the first failing seed and its message.
pub fn run_seeds<F>(plan: &SeedPlan, mut scenario: F) -> Result<u64, SimFailure>
where
    F: FnMut(u64) -> Result<(), String>,
{
    let mut passed = 0;
    for seed in plan.seeds() {
        let outcome = catch_unwind(AssertUnwindSafe(|| scenario(seed)));
        let message = match outcome {
            Ok(Ok(())) => {
                passed += 1;
                continue;
            }
            Ok(Err(message)) => message,
            Err(payload) => {
                let text = payload
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "non-string panic payload".to_owned());
                format!("panicked: {text}")
            }
        };
        return Err(SimFailure { seed, message });
    }
    Ok(passed)
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::{ElectionTimeout, rng_from_seed};

    use super::*;
    use crate::SimClock;

    #[test]
    fn pinned_seed_wins_over_count() {
        let plan = SeedPlan::from_values(Some("99"), Some("1000"), 10).unwrap();
        assert_eq!(plan, SeedPlan::One(99));
        assert_eq!(plan.seeds().collect::<Vec<_>>(), [99]);
    }

    #[test]
    fn count_and_default_give_a_range_from_zero() {
        let plan = SeedPlan::from_values(None, Some(" 3 "), 10).unwrap();
        assert_eq!(plan.seeds().collect::<Vec<_>>(), [0, 1, 2]);
        let plan = SeedPlan::from_values(None, None, 2).unwrap();
        assert_eq!(plan.seeds().collect::<Vec<_>>(), [0, 1]);
    }

    #[test]
    fn rejects_bad_values() {
        assert!(matches!(
            SeedPlan::from_values(Some("abc"), None, 1),
            Err(SeedError::InvalidSeed(_))
        ));
        assert!(matches!(
            SeedPlan::from_values(None, Some("-1"), 1),
            Err(SeedError::InvalidCount(_))
        ));
    }

    #[test]
    fn reports_the_first_failing_seed_with_a_repro_line() {
        let plan = SeedPlan::Range {
            start: 0,
            count: 100,
        };
        let err = run_seeds(&plan, |seed| {
            if seed == 7 {
                Err("election safety violated".into())
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(err.seed, 7);
        assert!(err.to_string().contains("FERROKV_SIM_SEED=7"));
    }

    #[test]
    fn a_panicking_scenario_is_a_failure_not_a_crash() {
        let err = run_seeds(&SeedPlan::One(5), |_| panic!("boom")).unwrap_err();
        assert_eq!(err.seed, 5);
        assert_eq!(err.message, "panicked: boom");
    }

    /// The property the whole simulator rests on: a seed fully determines a
    /// run. This toy scenario stands in for the real one until M2.
    #[test]
    fn same_seed_replays_the_same_run() {
        fn trace(seed: u64) -> Vec<u64> {
            let mut rng = rng_from_seed(seed);
            let timeout = ElectionTimeout::new(10).unwrap();
            let mut clock = SimClock::new();
            (0..50)
                .map(|_| clock.advance(timeout.sample(&mut rng)))
                .collect()
        }
        let plan = SeedPlan::Range {
            start: 0,
            count: 20,
        };
        let passed = run_seeds(&plan, |seed| {
            if trace(seed) == trace(seed) {
                Ok(())
            } else {
                Err("non-deterministic trace".into())
            }
        })
        .unwrap();
        assert_eq!(passed, 20);
        assert_ne!(trace(0), trace(1));
    }
}
