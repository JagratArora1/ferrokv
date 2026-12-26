//! Peer (node-to-node) message payloads.
//!
//! Raft messages travel between nodes over TCP as length-prefixed frames. The
//! framing (a 4-byte big-endian length) comes from
//! `tokio_util::codec::LengthDelimitedCodec` in `cluster/transport.rs`; this
//! module owns what goes inside a frame: a `serde` value encoded with `postcard`. See
//! docs/DECISIONS.md for why postcard was chosen over bincode and others.
//!
//! Decoding input from the network is untrusted, so [`decode`] refuses
//! payloads larger than the caller's limit before handing them to postcard.

use ferrokv_raft::{EntryPayload, Envelope, Message};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::auth::{NONCE_LEN, TAG_LEN};
use crate::backend::BackendResult;
use crate::command::WriteRequest;
use crate::kv::{KvQuery, Reply};

/// The largest peer payload accepted by default. Snapshots are sent in chunks
/// below this size (M7).
pub const DEFAULT_MAX_PAYLOAD: usize = 16 * 1024 * 1024;

/// The largest command that may enter the log. A larger one would fit in no
/// frame, so it could never be replicated, and neither could anything after
/// it. The difference is room for the rest of the message.
pub const MAX_COMMAND: usize = DEFAULT_MAX_PAYLOAD - 1024;

/// Most members of a cluster. A membership is a log entry too, and the core
/// does not count its size when it fills a message, so it must stay small.
pub const MAX_MEMBERS: usize = 16;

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

/// Version of the peer protocol, bumped on any incompatible change to
/// the handshake, [`PeerFrame`] or anything inside them.
pub const PROTOCOL_VERSION: u16 = 4;

/// The first frame on every peer connection, from the node that accepted it.
///
/// A connection starts with a handshake: `Challenge`, [`SignedHello`],
/// [`Welcome`]. After it, the connection carries [`PeerFrame`]s from the node
/// that dialed to the node that accepted, and nothing back. [`crate::auth`]
/// describes the proofs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    /// [`PROTOCOL_VERSION`] of the sender.
    pub protocol_version: u16,
    /// Whether the sender has a cluster secret. The dialing node hangs up
    /// unless the same is true for itself.
    pub has_secret: bool,
    /// Random, so that nobody can answer with a recorded [`SignedHello`].
    pub nonce: [u8; NONCE_LEN],
}

/// The dialing node's answer to [`Challenge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedHello {
    /// Who dials whom.
    pub hello: Hello,
    /// Shows that the sender knows the cluster secret; `None` without one.
    pub proof: Option<[u8; TAG_LEN]>,
}

/// The end of the handshake: the accepting node takes frames now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    /// Shows that the sender knows the cluster secret; `None` without one.
    pub proof: Option<[u8; TAG_LEN]>,
}

/// Introduces the dialing node.
///
/// The accepting node drops the connection if `cluster_id`, `to` or
/// `protocol_version` is not what it expects. That alone stops mistakes such
/// as two clusters on one machine talking to each other, not attackers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    /// Identifies the cluster this node belongs to.
    pub cluster_id: String,
    /// The sending node's Raft id.
    pub node_id: u64,
    /// The node the sender means to reach.
    pub to: u64,
    /// [`PROTOCOL_VERSION`] of the sender.
    pub protocol_version: u16,
    /// Where the sender accepts Redis clients, for `-MOVED` replies.
    pub client_addr: String,
    /// Random, so that nobody can answer with a recorded [`Welcome`].
    pub nonce: [u8; NONCE_LEN],
}

/// Every frame after the handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerFrame {
    /// A Raft message.
    Raft(Envelope),
    /// Client commands for the leader to execute.
    Forward {
        /// Chosen by the sender; names the request in the replies.
        id: u64,
        /// The commands.
        commands: Commands,
    },
    /// Results for a `Forward`. Large results are split over several frames.
    ForwardReply {
        /// From the `Forward`.
        id: u64,
        /// Position of the first result in the batch.
        start: u32,
        /// Results for the commands from `start` on.
        results: Vec<BackendResult>,
    },
}

/// A batch of client commands of one kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Commands {
    /// Writes, in order.
    Writes(Vec<WriteRequest>),
    /// Reads.
    Reads(Vec<KvQuery>),
}

impl Commands {
    /// Number of commands.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Commands::Writes(writes) => writes.len(),
            Commands::Reads(reads) => reads.len(),
        }
    }

    /// Whether these are writes.
    #[must_use]
    pub fn is_write(&self) -> bool {
        matches!(self, Commands::Writes(_))
    }

    /// Whether there are no commands.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of keys and values, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            Commands::Writes(writes) => writes.iter().map(WriteRequest::payload_len).sum(),
            Commands::Reads(reads) => reads.iter().map(KvQuery::payload_len).sum(),
        }
    }
}

impl PeerFrame {
    /// Bytes of keys, values and log entries, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        match self {
            PeerFrame::Raft(envelope) => match &envelope.message {
                Message::AppendEntries { entries, .. } => entries
                    .iter()
                    .map(|e| match &e.payload {
                        EntryPayload::Command(data) => data.len(),
                        EntryPayload::Noop | EntryPayload::Config(_) => 0,
                    })
                    .sum(),
                Message::InstallSnapshot { data, .. } => data.len(),
                _ => 0,
            },
            PeerFrame::Forward { commands, .. } => commands.payload_len(),
            PeerFrame::ForwardReply { results, .. } => results.iter().map(result_len).sum(),
        }
    }
}

/// Bytes of values in a result.
pub(crate) fn result_len(result: &BackendResult) -> usize {
    result.as_ref().map_or(0, Reply::payload_len)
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
    use std::collections::BTreeMap;

    use super::*;

    fn hello() -> Hello {
        Hello {
            cluster_id: "local-dev".into(),
            node_id: 3,
            to: 1,
            protocol_version: 1,
            client_addr: "h:1".into(),
            nonce: [7; NONCE_LEN],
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
        assert_eq!(
            bytes.len(),
            1 + "local-dev".len() + 1 + 1 + 1 + 1 + "h:1".len() + NONCE_LEN
        );
    }

    /// Whatever the core may put into one message must fit in one frame.
    #[test]
    fn the_largest_messages_fit_in_a_frame() {
        use crate::config::MAX_ADDR_LEN;
        use ferrokv_raft::{Config, Entry, LogIndex, Membership, NodeId, Term};

        let (node, term, index) = (NodeId(u64::MAX), Term(u64::MAX), LogIndex(u64::MAX));
        let entry = |payload| Entry {
            term,
            index,
            payload,
        };
        let size = |entries| {
            let frame = PeerFrame::Raft(Envelope {
                from: node,
                to: node,
                term,
                message: Message::AppendEntries {
                    prev_log_index: index,
                    prev_log_term: term,
                    entries,
                    leader_commit: index,
                    read_seq: u64::MAX,
                },
            });
            postcard::experimental::serialized_size(&frame).unwrap()
        };
        let command = |len| entry(EntryPayload::Command(vec![0; len]));
        assert!(size(vec![command(MAX_COMMAND)]) <= DEFAULT_MAX_PAYLOAD);

        let config = Config::new(node, Membership::default());
        let small = config.max_append_bytes / config.max_append_entries;
        let commands = vec![command(small); config.max_append_entries];
        assert!(size(commands) <= DEFAULT_MAX_PAYLOAD);

        let member = |i| (NodeId(u64::MAX - i), "x".repeat(MAX_ADDR_LEN));
        // The largest one: a joint change that keeps every voter but one.
        let voters: BTreeMap<_, _> = (0..MAX_MEMBERS as u64).map(member).collect();
        let membership = Membership {
            voters: voters.clone(),
            learners: BTreeMap::new(),
            outgoing: voters,
        };
        let mut entries = vec![entry(EntryPayload::Config(membership)); config.max_append_entries];
        entries[0] = command(config.max_append_bytes);
        assert!(size(entries) <= DEFAULT_MAX_PAYLOAD);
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
