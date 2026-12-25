//! Concurrent clients that record everything they do.
//!
//! Each worker talks to one node at a time and moves to another now and then,
//! and after any error. Workers contend on a few keys at a time, and the set
//! of keys changes every [`KEY_LIFETIME`], which keeps each key's history
//! small enough to check. [`final_reads`] later reads every key once more, so
//! that a write lost after its key went out of use is still noticed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;
use tokio::time::sleep;

use crate::client::Client;
use crate::record::{Clock, Counter, KeyOp, Outcome, Record, classify};

/// How long a set of keys stays in use.
pub const KEY_LIFETIME: Duration = Duration::from_secs(10);

/// Pause after an error, so that a dead cluster is not hammered.
const ERROR_BACKOFF: Duration = Duration::from_millis(20);

/// Chance per operation of moving to another node.
const HOP_PROBABILITY: f64 = 0.05;

/// Shape of the workload.
#[derive(Debug, Clone)]
pub struct WorkloadConfig {
    /// Concurrent workers.
    pub workers: usize,
    /// String keys (`SET`, `GET`, `DEL`) in use at a time.
    pub registers: usize,
    /// Counter keys (`INCR`, `GET`) in use at a time.
    pub counters: usize,
    /// After this long without a reply the outcome is unknown.
    pub timeout: Duration,
    /// Pause between one worker's operations.
    pub think: Duration,
}

/// State shared by all workers of a run.
#[derive(Debug)]
pub struct Shared {
    /// Client addresses of the nodes.
    pub nodes: Vec<SocketAddr>,
    /// The run's clock.
    pub clock: Clock,
    /// Source of client ids.
    pub client_ids: Counter,
    /// Source of unique values.
    pub values: Counter,
    /// Failed attempts to connect, which are not operations.
    pub connect_failures: Counter,
    /// Set to stop the workers after their current operation.
    pub stop: AtomicBool,
}

impl Shared {
    /// Fresh state for a run against `nodes`.
    #[must_use]
    pub fn new(nodes: Vec<SocketAddr>) -> Self {
        Self {
            nodes,
            clock: Clock::start(),
            client_ids: Counter::default(),
            values: Counter::default(),
            connect_failures: Counter::default(),
            stop: AtomicBool::new(false),
        }
    }
}

/// Runs one worker until [`Shared::stop`] is set, and returns its records.
/// `seed` decides which operations it issues, but not their timing.
pub async fn worker(shared: Arc<Shared>, config: WorkloadConfig, seed: u64) -> Vec<Record> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut records = Vec::new();
    let mut client_id = shared.client_ids.next();
    let mut node = rng.random_range(0..shared.nodes.len());
    let mut connection: Option<Client> = None;
    while !shared.stop.load(Ordering::Relaxed) {
        if rng.random_bool(HOP_PROBABILITY) {
            node = rng.random_range(0..shared.nodes.len());
            connection = None;
        }
        let mut client = match connection.take() {
            Some(client) => client,
            None => match Client::connect(shared.nodes[node], config.timeout).await {
                Ok(client) => client,
                Err(_) => {
                    shared.connect_failures.next();
                    node = (node + 1) % shared.nodes.len();
                    sleep(ERROR_BACKOFF).await;
                    continue;
                }
            },
        };
        let (key, op) = next_op(&shared, &config, &mut rng);
        let record = perform(
            &mut client,
            &shared.clock,
            client_id,
            key,
            op,
            config.timeout,
        )
        .await;
        if record.outcome.is_open() {
            // Nothing may follow an unknown outcome under the same client id.
            client_id = shared.client_ids.next();
        }
        let done = matches!(record.outcome, Outcome::Done { .. });
        records.push(record);
        if done {
            connection = Some(client);
            sleep(config.think).await;
        } else {
            // The connection is dropped: a late reply must never be read as
            // the answer to a later request.
            node = (node + 1) % shared.nodes.len();
            sleep(ERROR_BACKOFF).await;
        }
    }
    records
}

/// Reads each key once, trying every node until one answers. Returns the
/// records and the keys that could not be read before `deadline_ns`.
pub async fn final_reads(
    shared: &Shared,
    keys: Vec<String>,
    timeout: Duration,
    deadline_ns: u64,
) -> (Vec<Record>, Vec<String>) {
    let mut records = Vec::new();
    let mut unread = Vec::new();
    let mut client_id = shared.client_ids.next();
    let mut node = 0;
    let mut connection: Option<Client> = None;
    'keys: for key in keys {
        while shared.clock.now_ns() < deadline_ns {
            let client = match connection.take() {
                Some(client) => Ok(client),
                None => Client::connect(shared.nodes[node], timeout).await,
            };
            if let Ok(mut client) = client {
                let clock = &shared.clock;
                let op = KeyOp::Get;
                let record = perform(&mut client, clock, client_id, key.clone(), op, timeout).await;
                let outcome = record.outcome.clone();
                records.push(record);
                if matches!(outcome, Outcome::Done { .. }) {
                    connection = Some(client);
                    continue 'keys;
                }
                if outcome.is_open() {
                    client_id = shared.client_ids.next();
                }
            }
            node = (node + 1) % shared.nodes.len();
            sleep(ERROR_BACKOFF).await;
        }
        unread.push(key);
    }
    (records, unread)
}

fn next_op(shared: &Shared, config: &WorkloadConfig, rng: &mut ChaCha8Rng) -> (String, KeyOp) {
    let era = u128::from(shared.clock.now_ns()) / KEY_LIFETIME.as_nanos();
    let slot = rng.random_range(0..config.registers + config.counters);
    let roll = rng.random_range(0..100);
    if slot < config.registers {
        let op = match roll {
            0..45 => KeyOp::Get,
            45..90 => KeyOp::Set(format!("v{}", shared.values.next())),
            _ => KeyOp::Del,
        };
        (format!("reg:{era}:{slot}"), op)
    } else {
        let op = if roll < 40 { KeyOp::Get } else { KeyOp::Incr };
        (format!("ctr:{era}:{}", slot - config.registers), op)
    }
}

async fn perform(
    client: &mut Client,
    clock: &Clock,
    client_id: u64,
    key: String,
    op: KeyOp,
    timeout: Duration,
) -> Record {
    let name: &'static str = match op {
        KeyOp::Get => "GET",
        KeyOp::Set(_) => "SET",
        KeyOp::Del => "DEL",
        KeyOp::Incr => "INCR",
    };
    let mut args = vec![
        Bytes::from_static(name.as_bytes()),
        Bytes::from(key.clone()),
    ];
    if let KeyOp::Set(value) = &op {
        args.push(Bytes::from(value.clone()));
    }
    let call_ns = clock.now_ns();
    let result = client.request(args, timeout).await;
    let end_ns = clock.now_ns();
    let outcome = match result {
        Ok(frame) => classify(&op, frame),
        Err(error) if error.never_sent() => Outcome::Failed {
            error: error.to_string(),
        },
        Err(error) => Outcome::Unknown {
            error: error.to_string(),
        },
    };
    Record {
        client_id,
        key,
        op,
        call_ns,
        end_ns,
        outcome,
    }
}
