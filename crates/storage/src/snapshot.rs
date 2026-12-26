//! Snapshot files: `snapshots/<last index:020>-<last term:020>.snap`.
//!
//! `[magic: 8][crc32c: u32 LE][info len: u32 LE][info: postcard][data]`; the
//! checksum covers everything after itself. The file appears under its final
//! name only when complete and synced, and that rename is the commit point of
//! both [`Storage::install_snapshot`] and [`Storage::finish_compaction`].
//!
//! [`Storage::install_snapshot`]: crate::Storage::install_snapshot
//! [`Storage::finish_compaction`]: crate::Storage::finish_compaction

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ferrokv_raft::{LogIndex, Snapshot, SnapshotMeta, Term};
use serde::{Deserialize, Serialize};

use crate::disk::{Disk, TMP_SUFFIX};
use crate::error::{IoContext, Result, StorageError};
use crate::format1::SnapshotInfoV1;
use crate::header::random_u64;
use crate::record::u32_at;

const MAGIC: &[u8; 8] = b"FKVSNAP\x02";
/// Still read, never written: the metadata is a [`SnapshotInfoV1`].
const MAGIC_V1: &[u8; 8] = b"FKVSNAP\x01";
const EXTENSION: &str = ".snap";
const DIGITS: usize = 20;
const INFO_AT: usize = 16;

/// How much a [`SnapshotWriter`] writes between syncs. One sync of the whole
/// file at the end would keep the drive busy for so long that WAL syncs queue
/// up behind it. Smaller pieces make the snapshot slower and the WAL faster;
/// 2 MiB kept writes fastest of 2, 8 and 32 MiB with 256 MiB of live data.
const SYNC_EVERY: usize = 2 << 20;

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

/// Everything in the file before `data`.
fn encode_head(info: &SnapshotInfo, data: &[u8]) -> Result<Vec<u8>> {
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
    Ok(head)
}

/// Writes a snapshot under its final name.
pub(crate) fn save(disk: &Disk, dir: &Path, info: &SnapshotInfo, data: &[u8]) -> Result<()> {
    let head = encode_head(info, data)?;
    let path = dir.join(file_name(info.meta.last_index, info.meta.last_term));
    disk.write_atomic(&path, &[&head, data])
}

/// Writes one snapshot file, on any thread, while the [`Storage`] it came from
/// stays in use. See [`Storage::begin_compaction`].
///
/// Dropping it, or the [`WrittenSnapshot`] it turns into, deletes the
/// unfinished file.
///
/// [`Storage`]: crate::Storage
/// [`Storage::begin_compaction`]: crate::Storage::begin_compaction
#[derive(Debug)]
pub struct SnapshotWriter {
    file: File,
    pending: WrittenSnapshot,
}

/// A complete, synced snapshot file that does not count yet. Hand it to
/// [`Storage::finish_compaction`].
///
/// [`Storage::finish_compaction`]: crate::Storage::finish_compaction
#[derive(Debug)]
pub struct WrittenSnapshot {
    pub(crate) info: SnapshotInfo,
    disk: Disk,
    tmp: PathBuf,
    /// Whether `tmp` is no longer ours to delete.
    moved: bool,
}

impl SnapshotWriter {
    /// Creates the temporary file. Its name is unique, so writers never touch
    /// each other's files, not even one that outlived its `Storage`. It is
    /// created here and not on the writing thread so that the next recovery is
    /// certain to find it.
    pub(crate) fn create(disk: &Disk, dir: &Path, info: SnapshotInfo) -> Result<Self> {
        let name = file_name(info.meta.last_index, info.meta.last_term);
        let tmp = dir.join(format!("{name}.{:016x}{TMP_SUFFIX}", random_u64()));
        let file = disk.create_new(&tmp)?;
        let pending = WrittenSnapshot {
            info,
            disk: disk.clone(),
            tmp,
            moved: false,
        };
        Ok(Self { file, pending })
    }

    /// Writes and syncs the encoded state machine. Slow; needs no lock and no
    /// access to the `Storage`.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] if writing or syncing fails. Treat it like a
    /// failed write of the `Storage` itself: the disk cannot be trusted, so
    /// the node must stop.
    pub fn write(mut self, data: &[u8]) -> Result<WrittenSnapshot> {
        let head = encode_head(&self.pending.info, data)?;
        let WrittenSnapshot { disk, tmp, .. } = &self.pending;
        disk.write(&mut self.file, tmp, &head)?;
        for (i, chunk) in data.chunks(SYNC_EVERY).enumerate() {
            if i > 0 {
                disk.sync_data(&self.file, tmp)?;
            }
            disk.write(&mut self.file, tmp, chunk)?;
        }
        disk.sync_all(&self.file, tmp)?;
        Ok(self.pending)
    }
}

impl WrittenSnapshot {
    /// Gives the file its final name, durably.
    pub(crate) fn publish(mut self, dir: &Path) -> Result<()> {
        let meta = &self.info.meta;
        let path = dir.join(file_name(meta.last_index, meta.last_term));
        self.disk.rename(&self.tmp, &path)?;
        self.moved = true;
        Ok(())
    }
}

impl Drop for WrittenSnapshot {
    fn drop(&mut self) {
        if !self.moved {
            // Best effort: recovery deletes what is left behind.
            let _ = self.disk.remove(&self.tmp);
        }
    }
}

pub(crate) fn load(path: &Path) -> Result<(SnapshotInfo, Snapshot)> {
    let mut bytes = fs::read(path).during("read", path)?;
    let corrupt = |reason| StorageError::corrupt(path, 0, reason);
    let format1 = bytes.starts_with(MAGIC_V1);
    if bytes.len() < INFO_AT || !(format1 || bytes.starts_with(MAGIC)) {
        return Err(corrupt("not a snapshot, or an unsupported version"));
    }
    if u32_at(&bytes, 8) != Some(crc32c::crc32c(&bytes[12..])) {
        return Err(corrupt("snapshot checksum mismatch"));
    }
    let info_len = u32_at(&bytes, 12).unwrap_or(u32::MAX) as usize;
    let info = bytes
        .get(INFO_AT..INFO_AT.saturating_add(info_len))
        .ok_or_else(|| corrupt("snapshot metadata is cut short"))?;
    let info = if format1 {
        postcard::from_bytes::<SnapshotInfoV1>(info).map(SnapshotInfo::from)
    } else {
        postcard::from_bytes(info)
    };
    let info = info.map_err(|_| corrupt("undecodable snapshot metadata"))?;
    bytes.drain(..INFO_AT + info_len);
    let snapshot = Snapshot {
        meta: info.meta.clone(),
        data: Arc::new(bytes),
    };
    Ok((info, snapshot))
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::{Membership, NodeId};

    use super::*;

    /// Bytes as builds before joint consensus wrote them.
    #[test]
    fn snapshots_in_format_1_are_still_read() {
        // Index 5, term 1, voter 1 at "a", no learners, epoch 9, installed.
        let info = [5, 1, 1, 1, 1, b'a', 0, 9, 1];
        let mut body = (info.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&info);
        body.extend_from_slice(b"data");
        let crc = crc32c::crc32c(&body).to_le_bytes();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.snap");
        fs::write(&path, [&MAGIC_V1[..], &crc, &body].concat()).unwrap();

        let (info, snapshot) = load(&path).unwrap();
        assert_eq!((info.wal_epoch, info.origin), (9, Origin::Installed));
        assert_eq!(*snapshot.data, b"data");
        let meta = SnapshotMeta {
            last_index: LogIndex(5),
            last_term: Term(1),
            membership: Membership {
                voters: [(NodeId(1), "a".to_owned())].into(),
                ..Membership::default()
            },
        };
        assert_eq!(snapshot.meta, meta);
    }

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
