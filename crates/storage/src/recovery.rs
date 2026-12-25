//! Reading a data directory back after a restart.
//!
//! Recovery first reads and checks everything without changing a byte, so a
//! node that refuses to start leaves the evidence as it was. [`Storage::open`]
//! then carries out the repairs listed in [`Recovered`].
//!
//! # Torn write or corruption?
//!
//! Only the last batch of the last segment can be torn: every batch is synced
//! before the next one starts, and a segment is complete before the next one
//! is created. So for a damaged record:
//! - in any segment but the last: corruption, refuse to start;
//! - in the last segment, with an intact batch record anywhere after it:
//!   that batch was only written once the damaged bytes were durable, so this
//!   is corruption of acknowledged data, refuse to start;
//! - otherwise: cut the file there. Intact entry records *after* the damage
//!   prove nothing, because a crash may persist the pages of one unsynced
//!   write in any order.
//!
//! What this cannot detect: damage inside the very last batch looks exactly
//! like a torn write even if the batch had been acknowledged, and a last
//! segment cut at a record boundary looks like a shorter log.
//!
//! [`Storage::open`]: crate::Storage::open

use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use ferrokv_raft::{Entry, HardState, LogIndex, Snapshot, Term};

use crate::disk::{TMP_SUFFIX, list};
use crate::error::{IoContext, Result, StorageError};
use crate::header::{HEADER_LEN, SegmentHeader};
use crate::layout::Layout;
use crate::record::{self, DecodeError, Record};
use crate::segment::SegmentName;
use crate::snapshot::{self, Origin, SnapshotInfo};

/// A segment that is part of the log.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Segment {
    pub(crate) header: SegmentHeader,
    /// Bytes in use.
    pub(crate) len: u64,
}

/// What is on disk, and what has to be repaired before use.
#[derive(Debug)]
pub(crate) struct Recovered {
    /// `None` on first start.
    pub(crate) hard_state: Option<HardState>,
    pub(crate) snapshot: Option<Snapshot>,
    pub(crate) epoch: u64,
    /// Entries after the snapshot.
    pub(crate) entries: Vec<Entry>,
    /// Live segments, oldest first. May be empty after a crash.
    pub(crate) segments: Vec<Segment>,
    /// Size on disk of the last segment if it ends in a torn write.
    pub(crate) torn_len: Option<u64>,
    /// Leftovers to delete: temporary files, replaced snapshots, segments that
    /// are covered by the snapshot or older than it.
    pub(crate) garbage: Vec<PathBuf>,
}

pub(crate) fn recover(layout: &Layout) -> Result<Recovered> {
    let mut garbage = Vec::new();
    for name in list(&layout.root)? {
        if name.ends_with(TMP_SUFFIX) && layout.root.join(&name) == layout.hard_state_tmp() {
            garbage.push(layout.root.join(name));
        }
    }
    let hard_state = crate::hard_state::load(&layout.hard_state)?;
    let snapshot = newest_snapshot(layout, &mut garbage)?;
    let (info, snapshot) = snapshot.unzip();
    let epoch = info.as_ref().map_or(0, |i| i.wal_epoch);
    let base = snapshot.as_ref().map_or((LogIndex::ZERO, Term::ZERO), |s| {
        (s.meta.last_index, s.meta.last_term)
    });

    let headers = live_segments(layout, epoch, base.0, &mut garbage)?;
    check_presence(layout, hard_state.as_ref(), info.as_ref(), &headers)?;

    let mut log = LogBuilder::default();
    let mut segments = Vec::with_capacity(headers.len());
    let mut torn_len = None;
    for (i, header) in headers.iter().enumerate() {
        let path = layout.segment(header.first_index);
        if i == 0 {
            if header.first_index == LogIndex::ZERO || header.first_index > base.0.next() {
                return Err(StorageError::corrupt(
                    &path,
                    0,
                    format!("entries between {} and this segment are missing", base.0),
                ));
            }
            log.first = header.first_index;
        } else if header.first_index != log.next() {
            return Err(StorageError::corrupt(
                &path,
                0,
                format!(
                    "segment starts at {} but the one before it ends before {}",
                    header.first_index,
                    log.next()
                ),
            ));
        }
        let bytes = fs::read(&path).during("read", &path)?;
        let is_last = i + 1 == headers.len();
        let len = replay(&path, &bytes, header, is_last, &mut log)?;
        if len < bytes.len() {
            torn_len = Some(bytes.len() as u64);
        }
        segments.push(Segment {
            header: *header,
            len: len as u64,
        });
    }

    let entries = if let Some(last) = segments.last() {
        let path = layout.segment(last.header.first_index);
        let end = usize::try_from(last.len).unwrap_or(usize::MAX);
        let corrupt = |reason: String| StorageError::corrupt(&path, end, reason);
        log.after(base, hard_state.unwrap_or_default().term)
            .map_err(corrupt)?
    } else {
        Vec::new()
    };
    Ok(Recovered {
        hard_state,
        snapshot,
        epoch,
        entries,
        segments,
        torn_len,
        garbage,
    })
}

/// Loads the newest snapshot. A damaged one is fatal: the log it replaced is
/// gone, so falling back to an older one would lose entries.
fn newest_snapshot(
    layout: &Layout,
    garbage: &mut Vec<PathBuf>,
) -> Result<Option<(SnapshotInfo, Snapshot)>> {
    let mut found = Vec::new();
    for name in list(&layout.snapshots)? {
        let path = layout.snapshots.join(&name);
        if let Some(position) = snapshot::parse_name(&name) {
            found.push((position, path));
        } else if name.ends_with(TMP_SUFFIX) {
            garbage.push(path);
        } else {
            tracing::warn!(path = %path.display(), "ignoring unknown file");
        }
    }
    found.sort_unstable();
    let Some((position, path)) = found.pop() else {
        return Ok(None);
    };
    garbage.extend(found.into_iter().map(|(_, path)| path));
    let (info, snapshot) = snapshot::load(&path)?;
    if (info.meta.last_index, info.meta.last_term) != position {
        return Err(StorageError::corrupt(
            &path,
            0,
            "snapshot metadata does not match its file name",
        ));
    }
    Ok(Some((info, snapshot)))
}

/// Headers of the segments that belong to the log, oldest first.
fn live_segments(
    layout: &Layout,
    epoch: u64,
    snapshot_index: LogIndex,
    garbage: &mut Vec<PathBuf>,
) -> Result<Vec<SegmentHeader>> {
    let mut live = Vec::new();
    for name in list(&layout.wal)? {
        let path = layout.wal.join(&name);
        let Ok(segment) = SegmentName::parse(&name) else {
            if name.ends_with(TMP_SUFFIX) {
                garbage.push(path);
            } else {
                tracing::warn!(path = %path.display(), "ignoring unknown file");
            }
            continue;
        };
        let mut bytes = Vec::with_capacity(HEADER_LEN);
        File::open(&path)
            .and_then(|f| f.take(HEADER_LEN as u64).read_to_end(&mut bytes))
            .during("read", &path)?;
        let header = SegmentHeader::decode(&bytes, &path)?;
        if header.first_index != segment.first_index() {
            return Err(StorageError::corrupt(
                &path,
                0,
                "segment header does not match its file name",
            ));
        }
        if header.epoch > epoch {
            return Err(StorageError::corrupt(
                &path,
                0,
                "the snapshot this segment follows is missing",
            ));
        }
        if header.epoch < epoch {
            garbage.push(path);
        } else {
            live.push(header);
        }
    }
    // A crash can persist any subset of the deletions of covered segments, so
    // drop them before looking for gaps.
    let covered = live
        .iter()
        .skip(1)
        .take_while(|next| next.first_index <= snapshot_index.next())
        .count();
    garbage.extend(live.drain(..covered).map(|h| layout.segment(h.first_index)));
    Ok(live)
}

/// Refuses to start when a file that must exist is gone.
fn check_presence(
    layout: &Layout,
    hard_state: Option<&HardState>,
    info: Option<&SnapshotInfo>,
    segments: &[SegmentHeader],
) -> Result<()> {
    if hard_state.is_none() {
        // First start creates segment 1, then the hard state. Anything beyond
        // an empty segment 1 means that a term and maybe a vote were lost.
        let empty = match segments {
            [] => true,
            [only] => {
                let path = layout.segment(only.first_index);
                let len = fs::metadata(&path).during("read", &path)?.len();
                only.first_index == LogIndex(1) && len == HEADER_LEN as u64
            }
            _ => false,
        };
        if info.is_some() || !empty {
            return Err(StorageError::corrupt(
                &layout.hard_state,
                0,
                "hard state file is missing",
            ));
        }
    } else if segments.is_empty() && info.map(|i| i.origin) != Some(Origin::Installed) {
        // Only a crash inside install_snapshot leaves no segment behind.
        return Err(StorageError::corrupt(
            &layout.wal,
            0,
            "all WAL segments are missing",
        ));
    }
    Ok(())
}

/// The log as rebuilt so far.
#[derive(Debug, Default)]
struct LogBuilder {
    first: LogIndex,
    entries: Vec<Entry>,
}

impl LogBuilder {
    fn next(&self) -> LogIndex {
        LogIndex(self.first.0.saturating_add(self.entries.len() as u64))
    }

    fn apply(&mut self, record: Record) -> std::result::Result<(), String> {
        match record {
            Record::Batch { .. } => Ok(()),
            Record::Truncate { from } => {
                let keep = from.0.checked_sub(self.first.0);
                match keep.and_then(|n| usize::try_from(n).ok()) {
                    Some(keep) if keep <= self.entries.len() => {
                        self.entries.truncate(keep);
                        Ok(())
                    }
                    _ => Err(format!("truncation at {from} is outside the log")),
                }
            }
            Record::Entry(entry) => {
                if entry.index != self.next() {
                    return Err(format!("expected {}, found {}", self.next(), entry.index));
                }
                if self.entries.last().is_some_and(|e| e.term > entry.term) {
                    return Err(format!("term goes backwards at {}", entry.index));
                }
                self.entries.push(entry);
                Ok(())
            }
        }
    }

    /// The entries after the snapshot at `base`, checked against it and
    /// against the current term.
    fn after(
        mut self,
        base: (LogIndex, Term),
        current_term: Term,
    ) -> std::result::Result<Vec<Entry>, String> {
        let (index, term) = base;
        if self.next() <= index {
            return Err(format!("the log ends before the snapshot at {index}"));
        }
        let covered = usize::try_from(index.next().0 - self.first.0).unwrap_or(usize::MAX);
        if covered > 0 && self.entries.get(covered - 1).map(|e| e.term) != Some(term) {
            return Err(format!("the log and the snapshot disagree at {index}"));
        }
        self.entries.drain(..covered);
        if self.entries.first().is_some_and(|e| e.term < term) {
            return Err(format!("term goes backwards after {index}"));
        }
        // Hard state is synced before the entries that need it.
        if self.entries.last().is_some_and(|e| e.term > current_term) {
            return Err("the log is ahead of the term in the hard state file".to_owned());
        }
        Ok(self.entries)
    }
}

/// Replays one segment into `log`; returns how many of its bytes are good.
fn replay(
    path: &Path,
    bytes: &[u8],
    header: &SegmentHeader,
    is_last: bool,
    log: &mut LogBuilder,
) -> Result<usize> {
    let mut at = HEADER_LEN;
    while at < bytes.len() {
        let (record, size) = match record::decode(&bytes[at..]) {
            Ok(decoded) => decoded,
            Err(DecodeError::Invalid(reason)) => {
                return Err(StorageError::corrupt(path, at, reason));
            }
            Err(DecodeError::Damaged(reason)) => {
                if !is_last {
                    return Err(StorageError::corrupt(path, at, reason));
                }
                if let Some(batch) = record::find_batch(bytes, at + 1, header.id) {
                    return Err(StorageError::corrupt(
                        path,
                        at,
                        format!("{reason}, in data synced before byte {batch} was written"),
                    ));
                }
                return Ok(at);
            }
        };
        if let Record::Batch { segment_id, offset } = record
            && (segment_id, offset) != (header.id, at as u64)
        {
            return Err(StorageError::corrupt(path, at, "misplaced batch record"));
        }
        log.apply(record)
            .map_err(|reason| StorageError::corrupt(path, at, reason))?;
        at += size;
    }
    Ok(at)
}
