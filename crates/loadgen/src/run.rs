//! A whole run: prefill, connect, generate load, merge the statistics.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use bytes::{Buf, BytesMut};
use ferrokv_server::resp::{Limits, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::args::Config;
use crate::connection::{Client, Pacing, connect};
use crate::schedule::{Schedule, pace};
use crate::stats::{Stats, Window};
use crate::workload::{Kind, Reply, Workload};

/// SETs in flight while prefilling.
const PREFILL_BATCH: u64 = 128;

/// Runs the load described by `config`.
///
/// Fails if no server can be reached at the start. Later connection failures
/// are counted, not fatal.
pub(crate) async fn run(config: &Config) -> anyhow::Result<Stats> {
    if config.prefill {
        prefill(config).await.context("prefilling the keys")?;
    }

    // Connect first, so that connection set-up is not part of the load.
    let mut connecting = JoinSet::new();
    for id in 0..config.connections {
        let addr = config.addrs[id % config.addrs.len()];
        let limit = config.timeout;
        connecting.spawn(async move { (id, connect(addr, limit).await) });
    }
    let mut streams = Vec::new();
    let mut last_error = None;
    while let Some(joined) = connecting.join_next().await {
        let (id, result) = joined.context("a connecting task panicked")?;
        let stream = match result {
            Ok(stream) => Some(stream),
            Err(error) => {
                last_error = Some(error);
                None
            }
        };
        streams.push((id, stream));
    }
    if streams.iter().all(|(_, stream)| stream.is_none()) {
        let error = last_error.map_or_else(|| "no connections".into(), |e| e.to_string());
        bail!("could not connect to any of {:?}: {error}", config.addrs);
    }

    // Building the values takes a while when they are large, so do it before
    // the clock starts: set-up must not eat into the measured window.
    let clients: Vec<_> = streams
        .into_iter()
        .map(|(id, stream)| (id, stream, Workload::new(config, id as u64)))
        .collect();

    let begin = Instant::now();
    let start = begin + config.warmup;
    let window = Window {
        start,
        end: start + config.duration,
    };
    let mut total = Stats::new(window)?;
    let mut tasks = JoinSet::new();
    let notifies: Vec<Arc<Notify>> = (0..config.connections).map(|_| Arc::default()).collect();
    for (id, stream, workload) in clients {
        let mut stats = Stats::new(window)?;
        let mut current = id;
        if stream.is_none() {
            stats.connect_failed(begin);
            current += 1;
        }
        let pacing = match config.rate {
            None => Pacing::Closed,
            Some(rate) => Pacing::Open(
                Schedule::new(begin, rate, id as u64, config.connections as u64),
                notifies[id].clone(),
            ),
        };
        let client = Client {
            addrs: config.addrs.clone(),
            current,
            pipeline: config.pipeline,
            timeout: config.timeout,
            workload,
            pacing,
            stats,
        };
        tasks.spawn(client.run(stream));
    }
    let pacer = config
        .rate
        .map(|rate| std::thread::spawn(move || pace(begin, rate, window.end, &notifies)));

    while let Some(joined) = tasks.join_next().await {
        total.merge(&joined.context("a connection task panicked")?)?;
    }
    if let Some(pacer) = pacer {
        ensure!(pacer.join().is_ok(), "the pacer thread panicked");
    }
    Ok(total)
}

/// Writes every key once through one connection, trying each address in turn.
async fn prefill(config: &Config) -> anyhow::Result<()> {
    let mut last = None;
    for &addr in &config.addrs {
        match prefill_at(config, addr).await {
            Ok(()) => return Ok(()),
            Err(error) => last = Some(error.context(format!("server {addr}"))),
        }
    }
    last.map_or(Ok(()), Err)
}

async fn prefill_at(config: &Config, addr: std::net::SocketAddr) -> anyhow::Result<()> {
    let workload = Workload::new(config, u64::MAX);
    let mut stream = connect(addr, config.timeout).await?;
    let mut input = BytesMut::new();
    let mut output = BytesMut::new();
    let mut key = 0;
    while key < config.keys {
        let batch = PREFILL_BATCH.min(config.keys - key);
        for k in key..key + batch {
            workload.set(k, &mut output);
        }
        key += batch;
        let limit: Duration = config.timeout;
        tokio::time::timeout(limit, async {
            stream.write_all_buf(&mut output).await?;
            let mut left = batch;
            while left > 0 {
                while let Some((frame, used)) = parse(&input, &Limits::default())? {
                    input.advance(used);
                    match Kind::Set.judge(&frame) {
                        Reply::Success { .. } => left = left.saturating_sub(1),
                        _ => bail!("SET was answered with {frame:?}"),
                    }
                }
                if left > 0 && stream.read_buf(&mut input).await? == 0 {
                    bail!("the server closed the connection");
                }
            }
            Ok(())
        })
        .await
        .context("timed out")??;
    }
    Ok(())
}
