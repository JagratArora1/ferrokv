//! The `hardstate` file: current term and vote.
//!
//! `[magic: 8][term: u64 LE][has vote: u8][vote: u64 LE][crc32c: u32 LE]`,
//! replaced atomically on every change.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use ferrokv_raft::{HardState, NodeId, Term};

use crate::disk::Disk;
use crate::error::{IoContext, Result, StorageError};
use crate::record::{u32_at, u64_at};

const MAGIC: &[u8; 8] = b"FKVHS\x00\x00\x01";
const CRC_AT: usize = 25;
const LEN: usize = CRC_AT + 4;

pub(crate) fn save(disk: &Disk, path: &Path, state: &HardState) -> Result<()> {
    let mut out = [0; LEN];
    out[..8].copy_from_slice(MAGIC);
    out[8..16].copy_from_slice(&state.term.0.to_le_bytes());
    if let Some(node) = state.voted_for {
        out[16] = 1;
        out[17..25].copy_from_slice(&node.0.to_le_bytes());
    }
    let crc = crc32c::crc32c(&out[..CRC_AT]);
    out[CRC_AT..].copy_from_slice(&crc.to_le_bytes());
    disk.write_atomic(path, &[&out])
}

/// Reads the file; `None` if there is none.
pub(crate) fn load(path: &Path) -> Result<Option<HardState>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).during("read", path),
    };
    let corrupt = |reason| StorageError::corrupt(path, 0, reason);
    if bytes.len() != LEN || &bytes[..8] != MAGIC {
        return Err(corrupt("not a hard state file, or an unsupported version"));
    }
    if u32_at(&bytes, CRC_AT) != Some(crc32c::crc32c(&bytes[..CRC_AT])) {
        return Err(corrupt("hard state checksum mismatch"));
    }
    let (Some(term), Some(vote)) = (u64_at(&bytes, 8), u64_at(&bytes, 17)) else {
        return Err(corrupt("hard state is cut short"));
    };
    Ok(Some(HardState {
        term: Term(term),
        voted_for: (bytes[16] == 1).then_some(NodeId(vote)),
    }))
}
