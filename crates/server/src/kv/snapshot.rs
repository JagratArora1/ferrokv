//! Snapshots of the key-value store (used by log compaction in M7).
//!
//! The encoding is one postcard value: a format version, the logical clock,
//! and the entries sorted by key. Sorting makes equal stores encode to equal
//! bytes, so replicas can be compared by snapshot. Integrity (a checksum) is
//! the storage layer's job.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::command::decode_exact;
use super::shards::Shards;
use super::{KvCodecError, KvStore, wire};

/// Bumped on any incompatible change. It is the first byte of a snapshot.
const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Entry {
    #[serde(with = "wire::blob")]
    key: Bytes,
    #[serde(with = "wire::blob")]
    data: Bytes,
    expires_at_ms: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Image {
    clock_ms: u64,
    entries: Vec<Entry>,
}

/// The contents of a [`KvStore`] at one moment. It can be encoded on another
/// thread while the store goes on changing.
#[derive(Debug, Clone)]
pub struct FrozenKv {
    clock_ms: u64,
    entries: Shards,
}

impl FrozenKv {
    /// Encodes everything, including expired keys not yet reclaimed. Dropping
    /// those here would make a restored replica differ from one that applied
    /// the log.
    ///
    /// # Errors
    ///
    /// Returns an error if postcard fails to serialize the entries.
    pub fn encode(&self) -> Result<Vec<u8>, KvCodecError> {
        let mut entries: Vec<Entry> = self
            .entries
            .iter()
            .map(|(key, value)| Entry {
                key: key.clone(),
                data: value.data.clone(),
                expires_at_ms: value.expires_at_ms,
            })
            .collect();
        entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let image = Image {
            clock_ms: self.clock_ms,
            entries,
        };
        Ok(postcard::to_extend(&image, vec![VERSION])?)
    }
}

impl KvStore {
    /// Captures the store as it is now. Takes well under a millisecond
    /// however large the store is; the first writes afterwards are a little
    /// slower, because each copies the index (not the values) of its shard.
    #[must_use]
    pub fn freeze(&self) -> FrozenKv {
        FrozenKv {
            clock_ms: self.clock_ms,
            entries: self.entries.clone(),
        }
    }

    /// [`KvStore::freeze`] and [`FrozenKv::encode`] in one step.
    ///
    /// # Errors
    ///
    /// Returns an error if postcard fails to serialize the store.
    pub fn encode_snapshot(&self) -> Result<Vec<u8>, KvCodecError> {
        self.freeze().encode()
    }

    /// Rebuilds a store from [`KvStore::encode_snapshot`].
    ///
    /// # Errors
    ///
    /// Returns an error if `bytes` is not exactly one snapshot in a format
    /// this version knows.
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self, KvCodecError> {
        let (&version, body) = bytes
            .split_first()
            .ok_or(postcard::Error::DeserializeUnexpectedEnd)?;
        if version != VERSION {
            return Err(KvCodecError::UnsupportedVersion(version));
        }
        let image: Image = decode_exact(body)?;
        let mut store = KvStore {
            clock_ms: image.clock_ms,
            ..KvStore::default()
        };
        for entry in image.entries {
            store.insert(entry.key, entry.data, entry.expires_at_ms);
        }
        Ok(store)
    }
}
