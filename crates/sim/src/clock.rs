//! Virtual time.
//!
//! The simulator never reads the wall clock. Time is a tick counter that only
//! the simulator advances, so a run takes the same steps on every machine no
//! matter how fast it is.

/// A virtual clock measured in ticks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct SimClock {
    now: u64,
}

impl SimClock {
    /// A clock at tick 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The current tick.
    #[must_use]
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Moves time forward by `ticks` and returns the new time.
    pub fn advance(&mut self, ticks: u64) -> u64 {
        self.now = self.now.saturating_add(ticks);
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
