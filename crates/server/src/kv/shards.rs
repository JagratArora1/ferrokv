//! A hash map that can be copied in no time, for snapshots in the background.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;

use super::Value;

/// Enough that copying one shard takes little time even with millions of
/// keys, few enough that sharing all of them does too.
const SHARDS: usize = 1024;

/// Keys and values, spread over shards that copies share until one of them
/// writes to it (copy on write). The bytes themselves are never copied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Shards {
    shards: Vec<Arc<HashMap<Bytes, Value>>>,
    len: usize,
}

impl Default for Shards {
    fn default() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Arc::default()).collect(),
            len: 0,
        }
    }
}

/// The same in every store, so that equal stores compare equal. Keys chosen to
/// share a shard only make copying it slower: within a shard, the map's own
/// randomly seeded hash applies.
fn shard_of(key: &Bytes) -> usize {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    // Below SHARDS, so the cast is exact.
    (hasher.finish() % SHARDS as u64) as usize
}

impl Shards {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, key: &Bytes) -> Option<&Value> {
        self.shards[shard_of(key)].get(key)
    }

    pub fn get_mut(&mut self, key: &Bytes) -> Option<&mut Value> {
        let shard = &mut self.shards[shard_of(key)];
        // Do not copy a shard for nothing.
        if !shard.contains_key(key) {
            return None;
        }
        Arc::make_mut(shard).get_mut(key)
    }

    pub fn insert(&mut self, key: Bytes, value: Value) -> Option<Value> {
        let shard = &mut self.shards[shard_of(&key)];
        let old = Arc::make_mut(shard).insert(key, value);
        self.len += usize::from(old.is_none());
        old
    }

    pub fn remove(&mut self, key: &Bytes) -> Option<Value> {
        let shard = &mut self.shards[shard_of(key)];
        if !shard.contains_key(key) {
            return None;
        }
        let old = Arc::make_mut(shard).remove(key);
        self.len -= usize::from(old.is_some());
        old
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &Value)> {
        self.shards.iter().flat_map(|shard| shard.iter())
    }
}
