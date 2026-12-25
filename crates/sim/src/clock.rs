//! Virtual time.
//!
//! The simulator never reads the wall clock. Time is a counter of
//! virtual milliseconds that only the simulator advances, so a run takes the
//! same steps on every machine no matter how fast it is.

/// A virtual clock measured in milliseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct SimClock {
    now: u64,
}

impl SimClock {
    /// A clock at time 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The current time.
    #[must_use]
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Moves time forward by `ms` and returns the new time.
    pub fn advance(&mut self, ms: u64) -> u64 {
        self.now = self.now.saturating_add(ms);
        self.now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_at_zero_and_only_moves_forward() {
        let mut clock = SimClock::new();
        assert_eq!(clock.now(), 0);
        assert_eq!(clock.advance(5), 5);
        assert_eq!(clock.advance(0), 5);
        assert_eq!(clock.now(), 5);
    }
}
