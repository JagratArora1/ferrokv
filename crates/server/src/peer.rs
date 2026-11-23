//! Peer (node-to-node) message payloads.
//!
//! Raft messages travel between nodes over TCP as length-prefixed frames. The
//! framing (a 4-byte big-endian length) will come from
//! `tokio_util::codec::LengthDelimitedCodec` in M5; this module owns what goes
//! inside a frame: a `serde` value encoded with `postcard`. See
//! docs/DECISIONS.md for why postcard was chosen over bincode and others.
//!
//! Decoding input from the network is untrusted, so [`decode`] refuses
//! payloads larger than the caller's limit before handing them to postcard.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The largest peer payload accepted by default. Snapshots are sent in chunks
/// below this size (M7).
pub const DEFAULT_MAX_PAYLOAD: usize = 16 * 1024 * 1024;

/// A peer payload could not be encoded or decoded.
#[derive(Debug, Error)]
pub enum WireError {
    /// The payload is larger than the configured limit.
    #[error("peer payload of {len} bytes exceeds the {max} byte limit")]
    TooLarge {
        /// Size of the rejected payload.
        len: usize,
        /// The limit it broke.
        max: usize,
    },
    /// postcard rejected the bytes or the value.
    #[error("postcard: {0}")]
    Postcard(#[from] postcard::Error),
}

/// The first message on every peer connection (M5). A node drops the
/// connection if the cluster id does not match its own, which stops two
/// clusters on one machine from talking to each other by mistake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    /// Identifies the cluster this node belongs to.
    pub cluster_id: String,
    /// The sending node's Raft id.
    pub node_id: u64,
    /// Wire protocol version, bumped on any incompatible change.
    pub protocol_version: u16,
}

/// Encodes a value as a postcard payload.
///
/// # Errors
///
/// Returns an error if serialization fails or the result exceeds `max`.
pub fn encode<T: Serialize>(value: &T, max: usize) -> Result<Vec<u8>, WireError> {
    let bytes = postcard::to_stdvec(value)?;
    if bytes.len() > max {
        return Err(WireError::TooLarge {
            len: bytes.len(),
            max,
        });
    }
    Ok(bytes)
}

/// Decodes a postcard payload received from a peer.
///
/// # Errors
///
/// Returns an error if the payload exceeds `max` or is not a valid `T`.
pub fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8], max: usize) -> Result<T, WireError> {
    if bytes.len() > max {
        return Err(WireError::TooLarge {
            len: bytes.len(),
            max,
        });
    }
    Ok(postcard::from_bytes(bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> Hello {
        Hello {
            cluster_id: "local-dev".into(),
            node_id: 3,
            protocol_version: 1,
        }
    }

    #[test]
    fn hello_round_trips() {
        let bytes = encode(&hello(), DEFAULT_MAX_PAYLOAD).unwrap();
        let back: Hello = decode(&bytes, DEFAULT_MAX_PAYLOAD).unwrap();
        assert_eq!(back, hello());
    }

    #[test]
    fn payloads_are_compact() {
        // postcard uses varints, so small ids cost one byte each. The string
        // is a length byte plus its UTF-8 bytes.
        let bytes = encode(&hello(), DEFAULT_MAX_PAYLOAD).unwrap();
        assert_eq!(bytes.len(), 1 + "local-dev".len() + 1 + 1);
    }

    #[test]
    fn rejects_oversized_payloads() {
        assert!(matches!(
            encode(&hello(), 4),
            Err(WireError::TooLarge { max: 4, .. })
        ));
        assert!(matches!(
            decode::<Hello>(&[0; 32], 16),
            Err(WireError::TooLarge { len: 32, max: 16 })
        ));
    }

    #[test]
    fn rejects_truncated_payloads() {
        let bytes = encode(&hello(), DEFAULT_MAX_PAYLOAD).unwrap();
        let cut = &bytes[..bytes.len() - 1];
        assert!(matches!(
            decode::<Hello>(cut, DEFAULT_MAX_PAYLOAD),
            Err(WireError::Postcard(_))
        ));
    }
}
