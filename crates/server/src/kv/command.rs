//! What goes into the key-value state machine and what comes out.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::wire;
use crate::resp::Frame;

/// When `SET` may write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum SetCondition {
    /// Always.
    #[default]
    None,
    /// Only if the key does not exist.
    Nx,
    /// Only if the key exists.
    Xx,
}

/// A replicated write. TTLs are absolute Unix-millisecond deadlines, fixed by
/// the leader before the command enters the log (DECISIONS D-013).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvCommand {
    /// `SET`. Replies `Ok`, or `Nil` if the condition failed; with `get`, the
    /// old value or `Nil` instead.
    Set {
        /// The key.
        #[serde(with = "wire::blob")]
        key: Bytes,
        /// The new value.
        #[serde(with = "wire::blob")]
        value: Bytes,
        /// When the key expires; `None` clears any previous deadline.
        expires_at_ms: Option<u64>,
        /// `NX` or `XX`.
        condition: SetCondition,
        /// Reply with the old value.
        get: bool,
    },
    /// `DEL`. Replies with the number of keys that existed.
    Del {
        /// The keys.
        #[serde(with = "wire::blobs")]
        keys: Vec<Bytes>,
    },
    /// `INCR`, `DECR`, `INCRBY` and `DECRBY`. Keeps the key's deadline.
    IncrBy {
        /// The key; a missing key counts as 0.
        #[serde(with = "wire::blob")]
        key: Bytes,
        /// The amount to add.
        delta: i64,
    },
    /// `MSET`. Clears the deadline of every key.
    MSet {
        /// Keys and values; a repeated key takes its last value.
        #[serde(with = "wire::pairs")]
        pairs: Vec<(Bytes, Bytes)>,
    },
    /// `EXPIRE`, `PEXPIRE` and, with `None`, `PERSIST`. Replies 1 if the
    /// deadline was changed.
    Expire {
        /// The key.
        #[serde(with = "wire::blob")]
        key: Bytes,
        /// The new deadline. One that has already passed deletes the key.
        expires_at_ms: Option<u64>,
    },
    /// Reclaims expired keys. Proposed by the leader only; a key that got a
    /// new value or deadline in the meantime is left alone. Replies with the
    /// number of keys removed.
    ExpireDue {
        /// Candidate keys, from [`super::KvStore::due_keys`].
        #[serde(with = "wire::blobs")]
        keys: Vec<Bytes>,
    },
}

impl KvCommand {
    /// Bytes of keys and values, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            KvCommand::Set { key, value, .. } => key.len() + value.len(),
            KvCommand::Del { keys } | KvCommand::ExpireDue { keys } => total_len(keys),
            KvCommand::IncrBy { key, .. } | KvCommand::Expire { key, .. } => key.len(),
            KvCommand::MSet { pairs } => pairs.iter().map(|(k, v)| k.len() + v.len()).sum(),
        }
    }
}

fn total_len(keys: &[Bytes]) -> usize {
    keys.iter().map(Bytes::len).sum()
}

/// A [`KvCommand`] with the leader's clock reading: the unit that is encoded
/// into a Raft log entry.
///
/// Replicas apply the same entry at different wall-clock times, and again
/// after a restart. Whether a key has expired decides the outcome of `SET NX`,
/// `INCR`, `DEL` and others, so apply must never look at the local clock. It
/// uses `now_ms` from here, which is the same on every replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StampedCommand {
    /// Unix milliseconds on the leader when it proposed the command.
    pub now_ms: u64,
    /// The command.
    pub command: KvCommand,
}

/// A log entry or snapshot could not be encoded or decoded.
#[derive(Debug, Error)]
pub enum KvCodecError {
    /// postcard rejected the value or the bytes.
    #[error("postcard: {0}")]
    Postcard(#[from] postcard::Error),
    /// Valid data was followed by extra bytes.
    #[error("{0} unexpected trailing bytes")]
    TrailingBytes(usize),
    /// The snapshot was written in a format this version does not know.
    #[error("unsupported snapshot format version {0}")]
    UnsupportedVersion(u8),
}

/// Decodes a value that must fill `bytes` exactly.
pub(super) fn decode_exact<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, KvCodecError> {
    let (value, rest) = postcard::take_from_bytes(bytes)?;
    if rest.is_empty() {
        Ok(value)
    } else {
        Err(KvCodecError::TrailingBytes(rest.len()))
    }
}

impl StampedCommand {
    /// Encodes the command for a log entry.
    ///
    /// # Errors
    ///
    /// Returns an error if postcard fails to serialize it.
    pub fn encode(&self) -> Result<Vec<u8>, KvCodecError> {
        Ok(postcard::to_stdvec(self)?)
    }

    /// Decodes a log entry.
    ///
    /// # Errors
    ///
    /// Returns an error if `bytes` is not exactly one encoded command.
    pub fn decode(bytes: &[u8]) -> Result<Self, KvCodecError> {
        decode_exact(bytes)
    }
}

/// A command that is valid but cannot be applied to the stored value. The
/// outcome depends only on the state, so every replica agrees on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Error)]
pub enum KvError {
    /// `INCR` on a value that is not an integer.
    #[error("ERR value is not an integer or out of range")]
    NotAnInteger,
    /// `INCR` past the range of `i64`.
    #[error("ERR increment or decrement would overflow")]
    Overflow,
}

/// The result of a command. It is independent of the RESP version, and
/// serializable so that a leader can answer a forwarded request (M6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    /// `+OK`.
    Ok,
    /// No value.
    Nil,
    /// An integer.
    Integer(i64),
    /// One value.
    Value(#[serde(with = "wire::blob")] Bytes),
    /// One entry per requested key.
    Values(#[serde(with = "wire::optional_blobs")] Vec<Option<Bytes>>),
    /// The command failed.
    Error(KvError),
}

impl Reply {
    /// A count as an integer reply.
    pub(super) fn count(n: usize) -> Self {
        Reply::Integer(i64::try_from(n).unwrap_or(i64::MAX))
    }
}

impl Reply {
    /// Bytes of values in the reply, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            Reply::Value(data) => data.len(),
            // An absent value still takes a byte or two on the wire.
            Reply::Values(values) => values
                .iter()
                .map(|v| v.as_ref().map_or(0, Bytes::len) + 8)
                .sum(),
            Reply::Ok | Reply::Nil | Reply::Integer(_) | Reply::Error(_) => 0,
        }
    }
}

impl From<Option<Bytes>> for Reply {
    fn from(value: Option<Bytes>) -> Self {
        value.map_or(Reply::Nil, Reply::Value)
    }
}

impl From<Reply> for Frame {
    fn from(reply: Reply) -> Self {
        match reply {
            Reply::Ok => Frame::Simple("OK".into()),
            Reply::Nil => Frame::Null,
            Reply::Integer(n) => Frame::Integer(n),
            Reply::Value(data) => Frame::Bulk(data),
            Reply::Values(values) => Frame::Array(
                values
                    .into_iter()
                    .map(|v| v.map_or(Frame::Null, Frame::Bulk))
                    .collect(),
            ),
            Reply::Error(error) => Frame::Error(error.to_string()),
        }
    }
}

/// A read. Reads never change the store, so they are not replicated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvQuery {
    /// `GET`.
    Get {
        /// The key.
        #[serde(with = "wire::blob")]
        key: Bytes,
    },
    /// `MGET`.
    MGet {
        /// The keys.
        #[serde(with = "wire::blobs")]
        keys: Vec<Bytes>,
    },
    /// `EXISTS`. A key named twice counts twice.
    Exists {
        /// The keys.
        #[serde(with = "wire::blobs")]
        keys: Vec<Bytes>,
    },
    /// `TTL` and `PTTL`: -2 for a missing key, -1 for one without a deadline.
    Ttl {
        /// The key.
        #[serde(with = "wire::blob")]
        key: Bytes,
        /// Milliseconds (`PTTL`) instead of rounded seconds (`TTL`).
        millis: bool,
    },
}

impl KvQuery {
    /// Bytes of keys, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            KvQuery::Get { key } | KvQuery::Ttl { key, .. } => key.len(),
            KvQuery::MGet { keys } | KvQuery::Exists { keys } => total_len(keys),
        }
    }
}
