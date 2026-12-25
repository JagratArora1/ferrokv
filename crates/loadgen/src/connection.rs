//! One client connection: keeps requests in flight, matches replies to them,
//! and reconnects when the connection breaks.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use ferrokv_server::resp::{Limits, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::{sleep, sleep_until, timeout};

use crate::schedule::Schedule;
use crate::stats::{Loss, Stats};
use crate::workload::{Kind, Workload};

const FIRST_BACKOFF: Duration = Duration::from_millis(10);
const MAX_BACKOFF: Duration = Duration::from_millis(500);

/// When requests start.
#[derive(Debug)]
pub(crate) enum Pacing {
    /// As soon as there is room in the pipeline.
    Closed,
    /// On a schedule. The notification says a request may be due.
    Open(Schedule, Arc<Notify>),
}

/// A request waiting for its reply.
#[derive(Debug)]
struct Pending {
    kind: Kind,
    /// Where its latency is measured from: when it was sent (closed loop) or
    /// when it should have been (open loop).
    start: Instant,
    sent: Instant,
}

/// One connection's state for the whole run.
#[derive(Debug)]
pub(crate) struct Client {
    pub(crate) addrs: Vec<SocketAddr>,
    /// Index of the address in use.
    pub(crate) current: usize,
    pub(crate) pipeline: usize,
    pub(crate) timeout: Duration,
    pub(crate) workload: Workload,
    pub(crate) pacing: Pacing,
    pub(crate) stats: Stats,
}

/// Connects within `limit`.
pub(crate) async fn connect(addr: SocketAddr, limit: Duration) -> std::io::Result<TcpStream> {
    let stream = timeout(limit, TcpStream::connect(addr)).await??;
    stream.set_nodelay(true)?;
    Ok(stream)
}

impl Client {
    /// Generates load until the window ends, then waits for the replies still
    /// due. `stream` is the first connection, if it could be made.
    pub(crate) async fn run(mut self, mut stream: Option<TcpStream>) -> Stats {
        let end = self.stats.window().end;
        let mut backoff = FIRST_BACKOFF;
        loop {
            if let Some(stream) = stream.take() {
                let mut pending = VecDeque::new();
                let before = self.stats.successes();
                match self.drive(stream, &mut pending).await {
                    Ok(()) => break,
                    Err(loss) => {
                        for request in pending {
                            self.stats.lost(loss, request.start);
                        }
                    }
                }
                self.current += 1;
                if self.stats.successes() > before {
                    backoff = FIRST_BACKOFF;
                }
            }
            // Also after a connection that broke, so that a server that
            // accepts and hangs up is not hammered.
            let left = end.saturating_duration_since(Instant::now());
            sleep(backoff.min(left)).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            let addr = self.addrs[self.current % self.addrs.len()];
            match connect(addr, self.timeout.min(left)).await {
                Ok(connected) => stream = Some(connected),
                Err(_) => {
                    self.stats.connect_failed(Instant::now());
                    self.current += 1;
                }
            }
        }
        if let Pacing::Open(schedule, _) = &mut self.pacing {
            while schedule.due() < end {
                self.stats.never_sent(schedule.due());
                schedule.advance();
            }
        }
        self.stats
    }

    /// Uses one connection until the run is over (`Ok`) or it fails, leaving
    /// unanswered requests in `pending`.
    async fn drive(
        &mut self,
        mut stream: TcpStream,
        pending: &mut VecDeque<Pending>,
    ) -> Result<(), Loss> {
        let end = self.stats.window().end;
        let limits = Limits::default();
        let (mut reader, mut writer) = stream.split();
        let mut input = BytesMut::with_capacity(16 * 1024);
        let mut output = BytesMut::with_capacity(16 * 1024);
        loop {
            self.start_requests(pending, &mut output);
            let wake_at = match pending.front() {
                Some(oldest) => oldest.sent + self.timeout,
                None if Instant::now() >= end => return Ok(()),
                None => end,
            };
            let room = pending.len() < self.pipeline;
            // Reading and writing at once: with deep pipelines and large
            // values, a server may stop reading until its replies are taken.
            tokio::select! {
                read = reader.read_buf(&mut input) => {
                    if read.map_err(|_| Loss::Disconnected)? == 0 {
                        return Err(Loss::Disconnected);
                    }
                    self.take_replies(pending, &mut input, &limits)?;
                }
                written = writer.write_buf(&mut output), if !output.is_empty() => {
                    written.map_err(|_| Loss::Disconnected)?;
                }
                () = due(&self.pacing), if room => {}
                () = sleep_until(wake_at.into()) => {
                    if !pending.is_empty() {
                        return Err(Loss::Timeout);
                    }
                }
            }
        }
    }

    /// Encodes every request that may start now.
    fn start_requests(&mut self, pending: &mut VecDeque<Pending>, output: &mut BytesMut) {
        let now = Instant::now();
        if now >= self.stats.window().end {
            return;
        }
        while pending.len() < self.pipeline {
            let start = match &mut self.pacing {
                Pacing::Closed => now,
                Pacing::Open(schedule, _) => {
                    let scheduled = schedule.due();
                    if scheduled > now {
                        return;
                    }
                    schedule.advance();
                    self.stats.sent(scheduled, now);
                    scheduled
                }
            };
            pending.push_back(Pending {
                kind: self.workload.next(output),
                start,
                sent: now,
            });
        }
    }

    /// Matches complete replies to the oldest requests; RESP replies come in
    /// request order.
    fn take_replies(
        &mut self,
        pending: &mut VecDeque<Pending>,
        input: &mut BytesMut,
        limits: &Limits,
    ) -> Result<(), Loss> {
        let now = Instant::now();
        while let Some((frame, used)) = parse(input, limits).map_err(|_| Loss::Protocol)? {
            input.advance(used);
            let request = pending.pop_front().ok_or(Loss::Protocol)?;
            let reply = request.kind.judge(&frame);
            self.stats.reply(request.kind, reply, request.start, now);
        }
        Ok(())
    }
}

/// Waits for the next scheduled request; forever in a closed loop.
async fn due(pacing: &Pacing) {
    match pacing {
        Pacing::Closed => std::future::pending().await,
        Pacing::Open(_, notify) => notify.notified().await,
    }
}
