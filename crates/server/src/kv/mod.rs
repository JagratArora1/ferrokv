//! The key-value state machine: a deterministic function of the commands
//! applied to it, with TTLs.
//!
//! # Time
//!
//! The store never reads a clock. Every write carries the time at which the
//! leader proposed it ([`StampedCommand`]), and the store keeps the largest
//! such time it has seen, its *logical clock* ([`KvStore::clock_ms`]). Expiry
//! during [`KvStore::apply`] is decided against the logical clock only, so
//! replicas that apply the same log at different wall-clock times, or replay
//! it after a restart, reach the same state.
//!
//! Taking the maximum matters after a failover. If the new leader's clock is
//! behind the old one's, a key that already expired for one write must not
//! come back for the next. The clock is part of the snapshot for the same
//! reason. The price is that a leader whose clock is far in the future drags
//! the logical clock there: keys with a TTL then expire early. That affects
//! TTL precision, never agreement between replicas.
//!
//! Reads take the serving node's clock, but never see a time before the
//! logical clock.

mod command;
mod shards;
mod snapshot;
mod wire;

use std::collections::BTreeSet;

use bytes::Bytes;

pub use command::{KvCodecError, KvCommand, KvError, KvQuery, Reply, SetCondition, StampedCommand};
use shards::Shards;
pub use snapshot::FrozenKv;

use crate::number::parse_i64;

/// A stored value.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Value {
    data: Bytes,
    expires_at_ms: Option<u64>,
}

impl Value {
    /// A key lives for exactly its TTL: it is gone once the clock reaches the
    /// deadline.
    fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms.is_some_and(|at| at <= now_ms)
    }
}

/// The key-value store. See the module documentation for how it treats time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KvStore {
    /// Never iterated where order could matter; snapshots sort it.
    entries: Shards,
    /// `(deadline, key)` for every entry with a deadline.
    deadlines: BTreeSet<(u64, Bytes)>,
    clock_ms: u64,
}

impl KvStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The logical clock: the largest leader time applied so far. A leader
    /// should stamp new commands with at least this value, so that a TTL set
    /// by a leader with a slow clock does not come out short.
    #[must_use]
    pub fn clock_ms(&self) -> u64 {
        self.clock_ms
    }

    /// Number of stored keys, including expired ones not yet reclaimed.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the store holds no keys at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of stored keys that have a deadline.
    #[must_use]
    pub fn expiring_len(&self) -> usize {
        self.deadlines.len()
    }

    /// Applies one write. `now_ms` must be the time the leader stamped on the
    /// command ([`StampedCommand::now_ms`]), never the local clock.
    pub fn apply(&mut self, command: KvCommand, now_ms: u64) -> Reply {
        self.clock_ms = self.clock_ms.max(now_ms);
        match command {
            KvCommand::Set {
                key,
                value,
                expires_at_ms,
                condition,
                get,
            } => {
                self.drop_if_expired(&key);
                let old = self.entries.get(&key).map(|v| v.data.clone());
                let allowed = match condition {
                    SetCondition::None => true,
                    SetCondition::Nx => old.is_none(),
                    SetCondition::Xx => old.is_some(),
                };
                if allowed {
                    self.insert(key, value, expires_at_ms);
                }
                match (get, allowed) {
                    (true, _) => old.into(),
                    (false, true) => Reply::Ok,
                    (false, false) => Reply::Nil,
                }
            }
            KvCommand::Del { keys } => {
                let mut deleted = 0;
                for key in &keys {
                    self.drop_if_expired(key);
                    deleted += usize::from(self.remove(key));
                }
                Reply::count(deleted)
            }
            KvCommand::IncrBy { key, delta } => {
                self.drop_if_expired(&key);
                let (current, expires_at_ms) = match self.entries.get(&key) {
                    Some(value) => (parse_i64(&value.data), value.expires_at_ms),
                    None => (Some(0), None),
                };
                let Some(current) = current else {
                    return Reply::Error(KvError::NotAnInteger);
                };
                let Some(next) = current.checked_add(delta) else {
                    return Reply::Error(KvError::Overflow);
                };
                self.insert(key, next.to_string().into(), expires_at_ms);
                Reply::Integer(next)
            }
            KvCommand::MSet { pairs } => {
                for (key, value) in pairs {
                    self.insert(key, value, None);
                }
                Reply::Ok
            }
            KvCommand::Expire { key, expires_at_ms } => {
                self.drop_if_expired(&key);
                Reply::count(usize::from(self.set_deadline(&key, expires_at_ms)))
            }
            KvCommand::ExpireDue { keys } => {
                let dropped = keys.iter().filter(|key| self.drop_if_expired(key)).count();
                Reply::count(dropped)
            }
        }
    }

    /// Answers a read as of `now_ms`, the serving node's clock. Expired keys
    /// count as missing but are not removed.
    #[must_use]
    pub fn query(&self, query: &KvQuery, now_ms: u64) -> Reply {
        let now_ms = now_ms.max(self.clock_ms);
        let live = |key: &Bytes| self.entries.get(key).filter(|v| !v.is_expired(now_ms));
        match query {
            KvQuery::Get { key } => live(key).map(|v| v.data.clone()).into(),
            KvQuery::MGet { keys } => Reply::Values(
                keys.iter()
                    .map(|key| live(key).map(|v| v.data.clone()))
                    .collect(),
            ),
            KvQuery::Exists { keys } => {
                Reply::count(keys.iter().filter(|key| live(key).is_some()).count())
            }
            KvQuery::Ttl { key, millis } => Reply::Integer(match live(key) {
                None => -2,
                Some(Value {
                    expires_at_ms: None,
                    ..
                }) => -1,
                Some(Value {
                    expires_at_ms: Some(at),
                    ..
                }) => {
                    let left = i64::try_from(at - now_ms).unwrap_or(i64::MAX);
                    if *millis {
                        left
                    } else {
                        // Redis rounds to the nearest second.
                        left.saturating_add(500) / 1000
                    }
                }
            }),
        }
    }

    /// Keys whose deadline has passed at `now_ms`, earliest first: the batch
    /// for the next [`KvCommand::ExpireDue`]. At most `limit` keys with
    /// `max_bytes` bytes altogether, but at least one key, however long.
    #[must_use]
    pub fn due_keys(&self, now_ms: u64, limit: usize, max_bytes: usize) -> Vec<Bytes> {
        let now_ms = now_ms.max(self.clock_ms);
        let mut bytes = 0usize;
        self.deadlines
            .iter()
            .take_while(|(at, _)| *at <= now_ms)
            .take(limit)
            .enumerate()
            .take_while(|(n, (_, key))| {
                bytes = bytes.saturating_add(key.len());
                *n == 0 || bytes <= max_bytes
            })
            .map(|(_, (_, key))| key.clone())
            .collect()
    }

    /// Writes a value, replacing any old value and deadline.
    fn insert(&mut self, key: Bytes, data: Bytes, expires_at_ms: Option<u64>) {
        if let Some(at) = expires_at_ms {
            self.deadlines.insert((at, key.clone()));
        }
        let value = Value {
            data,
            expires_at_ms,
        };
        let old = self.entries.insert(key.clone(), value);
        if let Some(at) = old.and_then(|v| v.expires_at_ms)
            && Some(at) != expires_at_ms
        {
            self.deadlines.remove(&(at, key));
        }
    }

    /// Removes a key. Returns whether it was present.
    fn remove(&mut self, key: &Bytes) -> bool {
        let Some(old) = self.entries.remove(key) else {
            return false;
        };
        if let Some(at) = old.expires_at_ms {
            self.deadlines.remove(&(at, key.clone()));
        }
        true
    }

    /// Removes a key if it has expired by the logical clock. Returns whether
    /// it did.
    fn drop_if_expired(&mut self, key: &Bytes) -> bool {
        let clock_ms = self.clock_ms;
        let expired = self
            .entries
            .get(key)
            .is_some_and(|v| v.is_expired(clock_ms));
        expired && self.remove(key)
    }

    /// Changes the deadline of a live key. Returns whether anything changed;
    /// clearing a deadline that is not set changes nothing.
    fn set_deadline(&mut self, key: &Bytes, expires_at_ms: Option<u64>) -> bool {
        let Some(value) = self.entries.get_mut(key) else {
            return false;
        };
        let old = value.expires_at_ms;
        if old.is_none() && expires_at_ms.is_none() {
            return false;
        }
        value.expires_at_ms = expires_at_ms;
        if let Some(at) = old {
            self.deadlines.remove(&(at, key.clone()));
        }
        if let Some(at) = expires_at_ms {
            self.deadlines.insert((at, key.clone()));
        }
        // A deadline in the past deletes the key, and still counts.
        self.drop_if_expired(key);
        true
    }
}

#[cfg(test)]
mod tests;
