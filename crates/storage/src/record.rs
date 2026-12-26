//! WAL records: `[len: u32 LE][crc32c: u32 LE][kind: u8][payload]`.
//!
//! `len` is the payload length; the checksum covers `kind` and `payload`. A
//! wrong `len` makes the checksum cover the wrong bytes, so it is caught too.
//!
//! | kind | record | payload |
//! |---|---|---|
//! | 1 | an entry, format 1 | postcard [`EntryV1`]; for commands and no-ops the same as [`Entry`] |
//! | 2 | drop entries from an index on | index, `u64` LE |
//! | 3 | start of a batch | segment id, own file offset, both `u64` LE |
//! | 4 | a configuration entry, format 2 | postcard [`Entry`] |
//!
//! Every batch starts with a batch record, and a batch is only written once
//! the one before it is synced. A batch record therefore proves that all bytes
//! before it were durable, which is how recovery tells damage from a torn
//! write (see `recovery.rs`).

use ferrokv_raft::{Entry, EntryPayload, LogIndex};

use crate::error::{Result, StorageError};
use crate::format1::EntryV1;

const PREFIX_LEN: usize = 9;
const KIND_ENTRY: u8 = 1;
const KIND_TRUNCATE: u8 = 2;
const KIND_BATCH: u8 = 3;
const KIND_CONFIG: u8 = 4;
const BATCH_PAYLOAD_LEN: usize = 16;

/// Size of an encoded batch record.
pub(crate) const BATCH_RECORD_LEN: usize = PREFIX_LEN + BATCH_PAYLOAD_LEN;

/// Largest payload written or accepted.
pub(crate) const MAX_PAYLOAD: usize = 1 << 30;

/// A decoded record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Record {
    Entry(Entry),
    Truncate { from: LogIndex },
    Batch { segment_id: u64, offset: u64 },
}

/// Why bytes are not a record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// Cut short or failing its checksum: what a torn write looks like.
    Damaged(&'static str),
    /// The checksum is right but the content makes no sense. Never a torn
    /// write.
    Invalid(&'static str),
}

/// Appends an entry record to `buf`.
pub(crate) fn encode_entry(buf: &mut Vec<u8>, entry: &Entry) -> Result<()> {
    let kind = match entry.payload {
        EntryPayload::Config(_) => KIND_CONFIG,
        EntryPayload::Noop | EntryPayload::Command(_) => KIND_ENTRY,
    };
    let start = begin(buf, kind);
    *buf = postcard::to_extend(entry, std::mem::take(buf))
        .map_err(|e| StorageError::InvalidRequest(format!("cannot encode entry: {e}")))?;
    finish(buf, start)
}

/// Appends a truncate record to `buf`.
pub(crate) fn encode_truncate(buf: &mut Vec<u8>, from: LogIndex) -> Result<()> {
    let start = begin(buf, KIND_TRUNCATE);
    buf.extend_from_slice(&from.0.to_le_bytes());
    finish(buf, start)
}

/// Encodes the batch record for a batch at `offset` of segment `segment_id`.
pub(crate) fn encode_batch(segment_id: u64, offset: u64) -> [u8; BATCH_RECORD_LEN] {
    let mut out = [0; BATCH_RECORD_LEN];
    out[..4].copy_from_slice(&(BATCH_PAYLOAD_LEN as u32).to_le_bytes());
    out[8] = KIND_BATCH;
    out[9..17].copy_from_slice(&segment_id.to_le_bytes());
    out[17..].copy_from_slice(&offset.to_le_bytes());
    let crc = crc32c::crc32c(&out[8..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    out
}

fn begin(buf: &mut Vec<u8>, kind: u8) -> usize {
    let start = buf.len();
    buf.extend_from_slice(&[0; PREFIX_LEN - 1]);
    buf.push(kind);
    start
}

fn finish(buf: &mut [u8], start: usize) -> Result<()> {
    let len = buf.len() - start - PREFIX_LEN;
    let len = u32::try_from(len)
        .ok()
        .filter(|_| len <= MAX_PAYLOAD)
        .ok_or_else(|| {
            StorageError::InvalidRequest(format!(
                "entry of {len} bytes is over the limit of {MAX_PAYLOAD}"
            ))
        })?;
    let crc = crc32c::crc32c(&buf[start + 8..]);
    buf[start..start + 4].copy_from_slice(&len.to_le_bytes());
    buf[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Decodes the record at the start of `buf`; returns it and its size.
pub(crate) fn decode(buf: &[u8]) -> std::result::Result<(Record, usize), DecodeError> {
    let (Some(len), Some(crc)) = (u32_at(buf, 0), u32_at(buf, 4)) else {
        return Err(DecodeError::Damaged("record header is cut short"));
    };
    let len = len as usize;
    if len > MAX_PAYLOAD {
        return Err(DecodeError::Damaged("record length is over the limit"));
    }
    let size = PREFIX_LEN + len;
    let Some(body) = buf.get(8..size) else {
        return Err(DecodeError::Damaged("record is cut short"));
    };
    if crc32c::crc32c(body) != crc {
        return Err(DecodeError::Damaged("record checksum mismatch"));
    }
    let payload = &body[1..];
    let record = match body[0] {
        KIND_ENTRY => match postcard::take_from_bytes::<EntryV1>(payload) {
            Ok((entry, [])) => Record::Entry(entry.into()),
            _ => return Err(DecodeError::Invalid("undecodable entry")),
        },
        KIND_CONFIG => match postcard::take_from_bytes::<Entry>(payload) {
            Ok((entry, [])) => Record::Entry(entry),
            _ => return Err(DecodeError::Invalid("undecodable configuration entry")),
        },
        KIND_TRUNCATE => match (u64_at(payload, 0), len) {
            (Some(from), 8) => Record::Truncate {
                from: LogIndex(from),
            },
            _ => return Err(DecodeError::Invalid("bad truncate record")),
        },
        KIND_BATCH => match (u64_at(payload, 0), u64_at(payload, 8), len) {
            (Some(segment_id), Some(offset), BATCH_PAYLOAD_LEN) => {
                Record::Batch { segment_id, offset }
            }
            _ => return Err(DecodeError::Invalid("bad batch record")),
        },
        _ => return Err(DecodeError::Invalid("unknown record kind")),
    };
    Ok((record, size))
}

/// Finds an intact batch record of this segment at or after `from`.
pub(crate) fn find_batch(bytes: &[u8], from: usize, segment_id: u64) -> Option<usize> {
    let last = bytes.len().checked_sub(BATCH_RECORD_LEN)?;
    (from..=last).find(|&at| {
        // The kind byte rules out nearly every position cheaply.
        bytes[at + 8] == KIND_BATCH
            && bytes[at..at + BATCH_RECORD_LEN] == encode_batch(segment_id, at as u64)
    })
}

/// Reads a little-endian `u32`, if it is there.
pub(crate) fn u32_at(buf: &[u8], at: usize) -> Option<u32> {
    let bytes = buf.get(at..)?.first_chunk()?;
    Some(u32::from_le_bytes(*bytes))
}

/// Reads a little-endian `u64`, if it is there.
pub(crate) fn u64_at(buf: &[u8], at: usize) -> Option<u64> {
    let bytes = buf.get(at..)?.first_chunk()?;
    Some(u64::from_le_bytes(*bytes))
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::{EntryPayload, Membership, NodeId, Term};
    use proptest::prelude::*;

    use super::*;

    fn payload() -> impl Strategy<Value = EntryPayload> {
        prop_oneof![
            Just(EntryPayload::Noop),
            prop::collection::vec(any::<u8>(), 0..200).prop_map(EntryPayload::Command),
            (
                prop::collection::vec(any::<u64>(), 0..5),
                prop::collection::vec(any::<u64>(), 0..5)
            )
                .prop_map(|(ids, outgoing)| EntryPayload::Config(Membership {
                    outgoing: Membership::from_voters(outgoing.into_iter().map(NodeId)).voters,
                    ..Membership::from_voters(ids.into_iter().map(NodeId))
                })),
        ]
    }

    proptest! {
        #[test]
        fn entries_round_trip_and_any_flipped_bit_is_caught(
            term: u64, index: u64, payload in payload(), at: prop::sample::Index, bit in 0..8_u8,
        ) {
            let entry = Entry { term: Term(term), index: LogIndex(index), payload };
            let mut buf = Vec::new();
            encode_entry(&mut buf, &entry).unwrap();
            prop_assert_eq!(decode(&buf), Ok((Record::Entry(entry), buf.len())));
            let at = at.index(buf.len());
            buf[at] ^= 1_u8 << bit;
            prop_assert!(matches!(decode(&buf), Err(DecodeError::Damaged(_))));
        }

        #[test]
        fn decode_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
            let _ = decode(&bytes);
        }
    }

    /// Bytes as builds before joint consensus wrote them.
    #[test]
    fn configurations_in_format_1_are_still_read() {
        let mut buf = Vec::new();
        let start = begin(&mut buf, KIND_ENTRY);
        // Term 3, index 2, a configuration: voter 1 at "a", learner 4 at "bc".
        buf.extend_from_slice(&[3, 2, 2, 1, 1, 1, b'a', 1, 4, 2, b'b', b'c']);
        finish(&mut buf, start).unwrap();
        let entry = Entry {
            term: Term(3),
            index: LogIndex(2),
            payload: EntryPayload::Config(Membership {
                voters: [(NodeId(1), "a".to_owned())].into(),
                learners: [(NodeId(4), "bc".to_owned())].into(),
                ..Membership::default()
            }),
        };
        assert_eq!(decode(&buf), Ok((Record::Entry(entry), buf.len())));
    }

    #[test]
    fn control_records_round_trip() {
        let mut buf = Vec::new();
        encode_truncate(&mut buf, LogIndex(7)).unwrap();
        let from = LogIndex(7);
        assert_eq!(decode(&buf), Ok((Record::Truncate { from }, buf.len())));
        let batch = Record::Batch {
            segment_id: 9,
            offset: 77,
        };
        assert_eq!(decode(&encode_batch(9, 77)), Ok((batch, BATCH_RECORD_LEN)));
    }

    #[test]
    fn rejects_zeros_huge_lengths_and_unknown_kinds() {
        assert!(matches!(decode(&[0; 64]), Err(DecodeError::Damaged(_))));
        assert!(matches!(decode(&[0xff; 64]), Err(DecodeError::Damaged(_))));
        let mut buf = Vec::new();
        let start = begin(&mut buf, 99);
        finish(&mut buf, start).unwrap();
        assert!(matches!(decode(&buf), Err(DecodeError::Invalid(_))));
    }

    #[test]
    fn find_batch_needs_the_right_segment_and_offset() {
        let mut bytes = vec![3; 40];
        bytes.extend_from_slice(&encode_batch(5, 40));
        assert_eq!(find_batch(&bytes, 0, 5), Some(40));
        assert_eq!(find_batch(&bytes, 41, 5), None);
        assert_eq!(find_batch(&bytes, 0, 6), None);
        bytes.insert(0, 0); // same record, wrong place
        assert_eq!(find_batch(&bytes, 0, 5), None);
    }
}
