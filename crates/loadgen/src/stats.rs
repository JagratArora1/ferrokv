//! Counters and latency histograms. Each connection fills its own; they are
//! merged when the run ends, so connections never contend while measuring.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::Context;
use hdrhistogram::Histogram;
use serde::Serialize;

use crate::workload::{Kind, Reply};

/// Requests that did not succeed, and connection trouble.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Errors {
    /// Error replies by code.
    pub(crate) server: BTreeMap<String, u64>,
    /// Replies of the wrong type for the request.
    pub(crate) unexpected_reply: u64,
    /// Requests in flight when the server sent something that is not RESP.
    pub(crate) protocol: u64,
    /// Requests in flight when their connection broke.
    pub(crate) connection_lost: u64,
    /// Requests in flight when a reply took longer than the timeout.
    pub(crate) timeout: u64,
    /// Failed connection attempts (not requests).
    pub(crate) connect_failures: u64,
}

impl Errors {
    /// Requests that failed. Connection attempts are not requests.
    pub(crate) fn failed_requests(&self) -> u64 {
        self.server.values().sum::<u64>()
            + self.unexpected_reply
            + self.protocol
            + self.connection_lost
            + self.timeout
    }

    fn merge(&mut self, other: &Self) {
        for (code, n) in &other.server {
            *self.server.entry(code.clone()).or_default() += n;
        }
        self.unexpected_reply += other.unexpected_reply;
        self.protocol += other.protocol;
        self.connection_lost += other.connection_lost;
        self.timeout += other.timeout;
        self.connect_failures += other.connect_failures;
    }
}

/// Why a connection ended early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Loss {
    Protocol,
    Disconnected,
    Timeout,
}

/// The measured part of a run, `[start, end)`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Window {
    pub(crate) start: Instant,
    pub(crate) end: Instant,
}

/// Everything one connection (or, merged, the whole run) observed.
///
/// A request belongs to the window if it started in it: was sent (closed
/// loop) or was scheduled (open loop). Its reply may arrive after the end.
#[derive(Debug, Clone)]
pub(crate) struct Stats {
    window: Window,
    /// Latency of successful GETs and SETs, in nanoseconds.
    pub(crate) get: Histogram<u64>,
    pub(crate) set: Histogram<u64>,
    /// Successful GETs that found no value.
    pub(crate) misses: u64,
    pub(crate) errors: Errors,
    /// Requests that failed, and connection attempts, during warm-up.
    pub(crate) warmup_errors: u64,
    /// Open loop: nanoseconds from a request's scheduled time to its sending.
    pub(crate) send_delay: Histogram<u64>,
    /// Open loop: requests scheduled in the window but never sent.
    pub(crate) never_sent: u64,
    /// When the last measured success arrived.
    last_success: Option<Instant>,
}

impl Stats {
    pub(crate) fn new(window: Window) -> anyhow::Result<Self> {
        // Three significant digits (values within 0.1%), growing as needed.
        let histogram = Histogram::new(3).context("creating a histogram")?;
        Ok(Self {
            window,
            get: histogram.clone(),
            set: histogram.clone(),
            misses: 0,
            errors: Errors::default(),
            warmup_errors: 0,
            send_delay: histogram,
            never_sent: 0,
            last_success: None,
        })
    }

    pub(crate) fn window(&self) -> Window {
        self.window
    }

    /// Counts a reply that arrived at `now` to a request that started at
    /// `start`.
    pub(crate) fn reply(&mut self, kind: Kind, reply: Reply, start: Instant, now: Instant) {
        if start < self.window.start {
            self.warmup_errors += u64::from(!matches!(reply, Reply::Success { .. }));
            return;
        }
        match reply {
            Reply::Success { miss } => {
                let histogram = match kind {
                    Kind::Get => &mut self.get,
                    Kind::Set => &mut self.set,
                };
                record(histogram, now - start);
                self.misses += u64::from(miss);
                self.last_success = self.last_success.max(Some(now));
            }
            Reply::ServerError(code) => *self.errors.server.entry(code).or_default() += 1,
            Reply::Unexpected => self.errors.unexpected_reply += 1,
        }
    }

    /// Counts a request that started at `start` and will never get a reply.
    pub(crate) fn lost(&mut self, loss: Loss, start: Instant) {
        if start < self.window.start {
            self.warmup_errors += 1;
            return;
        }
        match loss {
            Loss::Protocol => self.errors.protocol += 1,
            Loss::Disconnected => self.errors.connection_lost += 1,
            Loss::Timeout => self.errors.timeout += 1,
        }
    }

    pub(crate) fn connect_failed(&mut self, now: Instant) {
        if now < self.window.start {
            self.warmup_errors += 1;
        } else {
            self.errors.connect_failures += 1;
        }
    }

    /// Records how late an open-loop request went out.
    pub(crate) fn sent(&mut self, scheduled: Instant, now: Instant) {
        if scheduled >= self.window.start {
            record(&mut self.send_delay, now - scheduled);
        }
    }

    pub(crate) fn never_sent(&mut self, scheduled: Instant) {
        self.never_sent += u64::from(scheduled >= self.window.start);
    }

    /// Adds another connection's observations of the same run.
    pub(crate) fn merge(&mut self, other: &Self) -> anyhow::Result<()> {
        for (mine, theirs) in [
            (&mut self.get, &other.get),
            (&mut self.set, &other.set),
            (&mut self.send_delay, &other.send_delay),
        ] {
            mine.add(theirs).context("merging histograms")?;
        }
        self.misses += other.misses;
        self.errors.merge(&other.errors);
        self.warmup_errors += other.warmup_errors;
        self.never_sent += other.never_sent;
        self.last_success = self.last_success.max(other.last_success);
        Ok(())
    }

    pub(crate) fn successes(&self) -> u64 {
        self.get.len() + self.set.len()
    }

    /// The time the measured successes took: the window, or longer if the last
    /// replies arrived after its end. Dividing by the window alone would
    /// overstate throughput.
    pub(crate) fn elapsed(&self) -> Duration {
        let end = self.last_success.max(Some(self.window.end));
        end.map_or(Duration::ZERO, |end| end - self.window.start)
    }
}

fn record(histogram: &mut Histogram<u64>, duration: Duration) {
    let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    // Not `saturating_record`: that clamps to the current range, and these
    // histograms start small and grow.
    histogram
        .record(nanos)
        .expect("invariant: a growing histogram accepts every value");
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn only_successes_that_started_in_the_window_are_measured() {
        let t0 = Instant::now();
        let window = Window {
            start: t0 + SECOND,
            end: t0 + 3 * SECOND,
        };
        let mut a = Stats::new(window).unwrap();
        let ok = || Reply::Success { miss: false };
        // Warm-up, although the reply lands in the window.
        a.reply(Kind::Set, ok(), t0, t0 + 2 * SECOND);
        a.reply(Kind::Set, Reply::Unexpected, t0, t0 + 2 * SECOND);
        a.lost(Loss::Timeout, t0);
        assert_eq!((a.successes(), a.errors.failed_requests()), (0, 0));
        assert_eq!(a.warmup_errors, 2);

        let at = window.start;
        a.reply(Kind::Set, ok(), at, at + SECOND);
        assert_eq!(a.elapsed(), 2 * SECOND);
        let mut b = Stats::new(window).unwrap();
        // Replied one second after the window closed.
        b.reply(
            Kind::Get,
            Reply::Success { miss: true },
            at,
            at + 3 * SECOND,
        );
        b.reply(Kind::Get, Reply::ServerError("ERR".into()), at, at);
        b.lost(Loss::Disconnected, at);
        a.merge(&b).unwrap();
        assert_eq!((a.get.len(), a.set.len(), a.misses), (1, 1, 1));
        assert_eq!(a.errors.failed_requests(), 2);
        assert_eq!(a.elapsed(), 3 * SECOND);
    }
}
