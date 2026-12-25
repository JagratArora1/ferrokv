//! Snapshot files: `snapshots/<last index:020>-<last term:020>.snap`.
//!
//! `[magic: 8][crc32c: u32 LE][info len: u32 LE][info: postcard][data]`; the
//! checksum covers everything after itself. The file appears under its final
//! name only when complete and synced, and that rename is the commit point of
//! both [`Storage::install_snapshot`] and [`Storage::compact`].
//!
//! [`Storage::install_snapshot`]: crate::Storage::install_snapshot
//! [`Storage::compact`]: crate::Storage::compact

use std::fs;
use std::path::Path;
use std::sync::Arc;

use ferrokv_raft::{LogIndex, Snapshot, SnapshotMeta, Term};
use serde::{Deserialize, Serialize};

use crate::disk::Disk;
use crate::error::{IoContext, Result, StorageError};
use crate::record::u32_at;

const MAGIC: &[u8; 8] = b"FKVSNAP\x01";
const EXTENSION: &str = ".snap";
const DIGITS: usize = 20;
const INFO_AT: usize = 16;

/// Where a snapshot came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Origin {
    /// Taken here: the log around it stays valid.
    Local,
    /// Received from the leader: it replaced the whole log.
    Installed,
}

/// What recovery needs to know besides the state machine data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SnapshotInfo {
    pub(crate) meta: SnapshotMeta,
    /// Epoch of the WAL segments that belong with this snapshot.
    pub(crate) wal_epoch: u64,
    pub(crate) origin: Origin,
}

pub(crate) fn file_name(index: LogIndex, term: Term) -> String {
    format!(
        "{:0width$}-{:0width$}{EXTENSION}",
        index.0,
        term.0,
        width = DIGITS
    )
}

/// Parses a name made by [`file_name`].
pub(crate) fn parse_name(name: &str) -> Option<(LogIndex, Term)> {
    let number = |s: &str| {
        let plain = s.len() == DIGITS && s.bytes().all(|b| b.is_ascii_digit());
        plain.then(|| s.parse::<u64>().ok()).flatten()
    };
    let (index, term) = name.strip_suffix(EXTENSION)?.split_once('-')?;
    Some((LogIndex(number(index)?), Term(number(term)?)))
}

pub(crate) fn save(disk: &Disk, dir: &Path, info: &SnapshotInfo, data: &[u8]) -> Result<()> {
    let bad = |what: String| StorageError::InvalidRequest(what);
    let encoded = postcard::to_stdvec(info)
        .map_err(|e| bad(format!("cannot encode snapshot metadata: {e}")))?;
    let info_len = u32::try_from(encoded.len())
        .map_err(|_| bad("snapshot metadata is too large".to_owned()))?
        .to_le_bytes();
    let mut crc = crc32c::crc32c(&info_len);
    crc = crc32c::crc32c_append(crc, &encoded);
    crc = crc32c::crc32c_append(crc, data);
    let mut head = Vec::with_capacity(INFO_AT + encoded.len());
    head.extend_from_slice(MAGIC);
    head.extend_from_slice(&crc.to_le_bytes());
    head.extend_from_slice(&info_len);
    head.extend_from_slice(&encoded);
    let path = dir.join(file_name(info.meta.last_index, info.meta.last_term));
    disk.write_atomic(&path, &[&head, data])
}

pub(crate) fn load(path: &Path) -> Result<(SnapshotInfo, Snapshot)> {
    let mut bytes = fs::read(path).during("read", path)?;
    let corrupt = |reason| StorageError::corrupt(path, 0, reason);
    if bytes.len() < INFO_AT || &bytes[..8] != MAGIC {
        return Err(corrupt("not a snapshot, or an unsupported version"));
    }
    if u32_at(&bytes, 8) != Some(crc32c::crc32c(&bytes[12..])) {
        return Err(corrupt("snapshot checksum mismatch"));
    }
    let info_len = u32_at(&bytes, 12).unwrap_or(u32::MAX) as usize;
    let info = bytes
        .get(INFO_AT..INFO_AT.saturating_add(info_len))
        .ok_or_else(|| corrupt("snapshot metadata is cut short"))?;
    let info: SnapshotInfo =
        postcard::from_bytes(info).map_err(|_| corrupt("undecodable snapshot metadata"))?;
    bytes.drain(..INFO_AT + info_len);
    let snapshot = Snapshot {
        meta: info.meta.clone(),
        data: Arc::new(bytes),
    };
    Ok((info, snapshot))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_and_others_are_rejected() {
        let name = file_name(LogIndex(12), Term(3));
        assert_eq!(name, "00000000000000000012-00000000000000000003.snap");
        assert_eq!(parse_name(&name), Some((LogIndex(12), Term(3))));
        for bad in ["12-3.snap", "", ".snap", "x-y.snap", &name[1..]] {
            assert_eq!(parse_name(bad), None, "{bad:?}");
        }
    }
}
