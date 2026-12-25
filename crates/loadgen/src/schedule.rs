//! The open-loop schedule: request `i` is due at `start + i / rate`, whatever
//! the server does, and belongs to connection `i % connections`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

/// Never sleep longer than this, so the pacer notices when the run is over.
const MAX_SLEEP: Duration = Duration::from_millis(100);

/// One connection's share of the schedule.
#[derive(Debug, Clone)]
pub(crate) struct Schedule {
    start: Instant,
    rate: f64,
    next: u64,
    step: u64,
}

impl Schedule {
    /// Connection number `first` out of `step`.
    pub(crate) fn new(start: Instant, rate: f64, first: u64, step: u64) -> Self {
        Self {
            start,
            rate,
            next: first,
            step,
        }
    }

    /// When the next request is due.
    pub(crate) fn due(&self) -> Instant {
        // A u64 this size is exact in an f64 for any realistic run.
        #[allow(clippy::cast_precision_loss)]
        let offset = self.next as f64 / self.rate;
        self.start + Duration::from_secs_f64(offset)
    }

    pub(crate) fn advance(&mut self) {
        self.next += self.step;
    }
}

/// Wakes each connection when its next request is due, until `end`. Blocks:
/// run it on its own thread.
///
/// Tokio's timers tick in milliseconds, which would add up to a millisecond to
/// every measured latency; the operating system's sleep is much finer.
pub(crate) fn pace(start: Instant, rate: f64, end: Instant, connections: &[Arc<Notify>]) {
    let mut schedule = Schedule::new(start, rate, 0, 1);
    for connection in connections.iter().cycle() {
        let due = schedule.due();
        if due >= end {
            return;
        }
        loop {
            let wait = due.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                break;
            }
            // The receivers are gone once the run was aborted.
            if Arc::strong_count(connection) == 1 {
                return;
            }
            std::thread::sleep(wait.min(MAX_SLEEP));
        }
        connection.notify_one();
        schedule.advance();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_share_the_rate_evenly() {
        let start = Instant::now();
        let mut offsets = Vec::new();
        for connection in 0..4 {
            let mut schedule = Schedule::new(start, 1000.0, connection, 4);
            for _ in 0..3 {
                offsets.push((schedule.due() - start).as_micros());
                schedule.advance();
            }
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (0..12).map(|i| i * 1000).collect::<Vec<_>>());
    }
}
