//! The fixed header of a WAL segment file:
//! `[magic: 8][epoch: u64 LE][first index: u64 LE][segment id: u64 LE][crc32c: u32 LE]`.
//!
//! - The **epoch** counts snapshots installed from a leader. Installing one
//!   replaces the whole log, so segments of an older epoch than the snapshot's
//!   are leftovers and are deleted at recovery.
//! - The **segment id** is random. Batch records repeat it, so stale disk
//!   blocks or client data cannot pass for a batch record of this segment.

use std::hash::{BuildHasher, Hasher, RandomState};
use std::path::Path;

use ferrokv_raft::LogIndex;

use crate::error::{Result, StorageError};
use crate::record::{u32_at, u64_at};

const MAGIC: &[u8; 8] = b"FKVWAL\x00\x01";
const CRC_AT: usize = 32;

/// Size of the encoded header.
pub(crate) const HEADER_LEN: usize = CRC_AT + 4;

/// An unguessable number. `RandomState` is std's only source of OS randomness.
pub(crate) fn random_u64() -> u64 {
    RandomState::new().build_hasher().finish()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub(crate) epoch: u64,
    pub(crate) first_index: LogIndex,
    pub(crate) id: u64,
}

impl SegmentHeader {
    /// A header with a fresh random id.
    pub(crate) fn new(epoch: u64, first_index: LogIndex) -> Self {
        Self {
            epoch,
            first_index,
            id: random_u64(),
        }
    }

    pub(crate) fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0; HEADER_LEN];
        out[..8].copy_from_slice(MAGIC);
        out[8..16].copy_from_slice(&self.epoch.to_le_bytes());
        out[16..24].copy_from_slice(&self.first_index.0.to_le_bytes());
        out[24..32].copy_from_slice(&self.id.to_le_bytes());
        let crc = crc32c::crc32c(&out[..CRC_AT]);
        out[CRC_AT..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes the header of the segment at `path`. Segments only appear under
    /// their final name once the header is synced, so a bad header is always
    /// corruption, even in the last segment.
    pub(crate) fn decode(bytes: &[u8], path: &Path) -> Result<Self> {
        let corrupt = |reason| StorageError::corrupt(path, 0, reason);
        if bytes.len() < HEADER_LEN {
            return Err(corrupt("segment header is cut short"));
        }
        if &bytes[..8] != MAGIC {
            return Err(corrupt("not a WAL segment, or an unsupported version"));
        }
        if u32_at(bytes, CRC_AT) != Some(crc32c::crc32c(&bytes[..CRC_AT])) {
            return Err(corrupt("segment header checksum mismatch"));
        }
        match (u64_at(bytes, 8), u64_at(bytes, 16), u64_at(bytes, 24)) {
            (Some(epoch), Some(first), Some(id)) => Ok(Self {
                epoch,
                first_index: LogIndex(first),
                id,
            }),
            _ => Err(corrupt("segment header is cut short")),
        }
    }
}
