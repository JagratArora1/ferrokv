//! [`Storage`]: the durable state of one node.

use std::fs::{File, TryLockError};
use std::path::Path;

use ferrokv_raft::{DurableState, Entry, HardState, LogIndex, Snapshot, SnapshotMeta, Term};

use crate::disk::{Disk, open_append};
use crate::error::{IoContext, Result, StorageError};
use crate::header::{HEADER_LEN, SegmentHeader};
use crate::layout::Layout;
use crate::record::{self, BATCH_RECORD_LEN};
use crate::recovery::{Segment, recover};
use crate::snapshot::{self, Origin, SnapshotInfo, SnapshotWriter, WrittenSnapshot};
use crate::terms::TermRuns;

#[cfg(test)]
mod tests;

/// Settings for [`Storage::open`].
#[derive(Debug, Clone)]
pub struct Options {
    /// Start a new WAL segment once the current one has this many bytes. A
    /// batch is never split, so segments can be larger by up to one batch.
    pub segment_size: u64,
    /// Whether to fsync. **Unsafe when false:** a power loss can then lose or
    /// damage acknowledged entries and votes, which breaks Raft. Only for
    /// benchmarks and tests that do not test durability.
    pub fsync: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_size: 64 * 1024 * 1024,
            fsync: true,
        }
    }
}

/// The durable state of one node: hard state, WAL and latest snapshot.
///
/// All calls block, so give it its own thread. When a method returns `Ok`, its
/// effect survives a crash. When it returns any error other than
/// [`StorageError::InvalidRequest`], the storage is poisoned: every later call
/// fails with [`StorageError::Poisoned`] and the process should exit.
#[derive(Debug)]
pub struct Storage {
    disk: Disk,
    layout: Layout,
    segment_size: u64,
    /// Holds the exclusive lock on the data directory.
    _lock: File,
    hard_state: HardState,
    snapshot_index: LogIndex,
    epoch: u64,
    /// Oldest first; the last one is being written.
    segments: Vec<Segment>,
    /// The last segment, open for appending. `None` only in the middle of an
    /// operation, or after one failed.
    active: Option<File>,
    log: TermRuns,
    poisoned: bool,
}

impl Storage {
    /// Opens a data directory, creating it if needed, and returns what the
    /// node had made durable.
    ///
    /// A torn write at the end of the log is cut off. Everything returned has
    /// been synced again, so the caller may rely on it at once.
    ///
    /// # Errors
    ///
    /// [`StorageError::Locked`] if the directory is in use,
    /// [`StorageError::Corrupt`] if durable data is damaged (nothing is
    /// changed on disk then), [`StorageError::Io`] otherwise.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<(Self, DurableState)> {
        Self::open_on(Disk::new(options.fsync), dir.as_ref(), &options)
    }

    fn open_on(disk: Disk, dir: &Path, options: &Options) -> Result<(Self, DurableState)> {
        let layout = Layout::new(dir);
        disk.create_dir_all(&layout.root)?;
        let lock = lock(&layout)?;
        disk.create_dir_all(&layout.wal)?;
        disk.create_dir_all(&layout.snapshots)?;

        let found = recover(&layout)?;
        let (base, base_term) = found
            .snapshot
            .as_ref()
            .map_or((LogIndex::ZERO, Term::ZERO), |s| {
                (s.meta.last_index, s.meta.last_term)
            });
        let mut log = TermRuns::starting_after(base, base_term);
        for entry in &found.entries {
            log.push(entry.term);
        }
        let mut storage = Self {
            disk,
            layout,
            segment_size: options.segment_size,
            _lock: lock,
            hard_state: found.hard_state.unwrap_or_default(),
            snapshot_index: base,
            epoch: found.epoch,
            segments: found.segments,
            active: None,
            log,
            poisoned: false,
        };

        // Repairs. The renames and appends that were found may still sit in
        // the page cache (if only the process died), so sync them as well.
        for path in &found.garbage {
            tracing::info!(path = %path.display(), "deleting leftover file");
            storage.disk.remove_leftover(path)?;
        }
        let layout = &storage.layout;
        for dir in [&layout.root, &layout.wal, &layout.snapshots] {
            storage.disk.sync_dir(dir)?;
        }
        if let Some(last) = storage.segments.last() {
            let path = layout.segment(last.header.first_index);
            let file = open_append(&path)?;
            if let Some(size) = found.torn_len {
                tracing::warn!(
                    path = %path.display(),
                    offset = last.len,
                    dropped_bytes = size - last.len,
                    "cutting off a torn write"
                );
                storage.disk.set_len(&file, &path, last.len)?;
            }
            storage.disk.sync_all(&file, &path)?;
            storage.active = Some(file);
        } else {
            storage.create_segment(base.next())?;
        }
        if found.hard_state.is_none() {
            storage.save_hard_state(HardState::default())?;
        }
        let durable = DurableState {
            hard_state: storage.hard_state,
            snapshot: found.snapshot,
            entries: found.entries,
        };
        Ok((storage, durable))
    }

    /// Makes new state durable: first `hard_state`, then the log change, which
    /// drops entries from `truncate_from` on and appends `entries`, with a
    /// single fsync. (Starting a segment, or truncating back into an older
    /// one, costs a few more.)
    ///
    /// A crash in between can leave the new hard state with the old log, but
    /// never entries of a term the hard state does not know. It can also leave
    /// a prefix of the log change.
    ///
    /// # Errors
    ///
    /// [`StorageError::InvalidRequest`] if term or vote go backwards, a
    /// truncation reaches into the snapshot, entries do not directly follow
    /// the log, or their terms decrease or exceed the current term.
    pub fn persist(
        &mut self,
        hard_state: Option<&HardState>,
        truncate_from: Option<LogIndex>,
        entries: &[Entry],
    ) -> Result<()> {
        self.check_usable()?;
        let truncate_from = truncate_from.filter(|from| *from <= self.log.last_index());
        self.check_persist(hard_state, truncate_from, entries)?;

        // The batch record goes first but needs the file offset, which is only
        // known after truncation.
        let mut batch = vec![0; BATCH_RECORD_LEN];
        if let Some(from) = truncate_from {
            record::encode_truncate(&mut batch, from)?;
        }
        for entry in entries {
            record::encode_entry(&mut batch, entry)?;
        }

        self.guarded(|s| {
            if let Some(new) = hard_state {
                s.save_hard_state_if_changed(*new)?;
            }
            if batch.len() == BATCH_RECORD_LEN {
                return Ok(());
            }
            if let Some(from) = truncate_from {
                s.drop_segments_from(from)?;
                s.log.truncate(from);
            } else {
                s.roll_if_full()?;
            }
            s.append(&mut batch)?;
            for entry in entries {
                s.log.push(entry.term);
            }
            Ok(())
        })
    }

    /// Stores a snapshot received from the leader. It replaces the whole log.
    ///
    /// The rename of the snapshot file is the commit point: a crash leaves
    /// either the old snapshot and log or the new snapshot and an empty log.
    /// Before it, the current term is raised to the snapshot's if it was
    /// lower, so the stored term is never behind the stored state. That is
    /// safe: this node cannot have voted in a term it had not stored.
    ///
    /// # Errors
    ///
    /// [`StorageError::InvalidRequest`] if the snapshot is not newer than the
    /// stored one.
    pub fn install_snapshot(&mut self, snapshot: &Snapshot) -> Result<()> {
        self.check_usable()?;
        self.check_newer(&snapshot.meta)?;
        let meta = &snapshot.meta;
        self.guarded(|s| {
            if s.hard_state.term < meta.last_term {
                s.save_hard_state(HardState {
                    term: meta.last_term,
                    voted_for: None,
                })?;
            }
            let epoch = s.epoch + 1;
            let info = SnapshotInfo {
                meta: meta.clone(),
                wal_epoch: epoch,
                origin: Origin::Installed,
            };
            snapshot::save(&s.disk, &s.layout.snapshots, &info, &snapshot.data)?;
            s.adopt_snapshot(meta.last_index)?;
            s.epoch = epoch;
            s.log = TermRuns::starting_after(meta.last_index, meta.last_term);
            // Close the file first: Windows keeps the name of an open file.
            s.active = None;
            for segment in std::mem::take(&mut s.segments) {
                s.disk
                    .remove(&s.layout.segment(segment.header.first_index))?;
            }
            s.disk.sync_dir(&s.layout.wal)?;
            s.create_segment(meta.last_index.next())
        })
    }

    /// Stores a snapshot of this node's own state machine, then deletes the
    /// WAL segments it covers completely. Entries after it are kept.
    ///
    /// Does all of [`begin_compaction`], [`SnapshotWriter::write`] and
    /// [`finish_compaction`] at once, so it blocks for as long as writing the
    /// snapshot takes.
    ///
    /// # Errors
    ///
    /// [`StorageError::InvalidRequest`] if the snapshot is not newer than the
    /// stored one, or its last entry is not in the log.
    ///
    /// [`begin_compaction`]: Self::begin_compaction
    /// [`finish_compaction`]: Self::finish_compaction
    pub fn compact(&mut self, snapshot: &Snapshot) -> Result<()> {
        let writer = self.begin_compaction(&snapshot.meta)?;
        let written = writer
            .write(&snapshot.data)
            .inspect_err(|_| self.poisoned = true)?;
        self.finish_compaction(written).map(drop)
    }

    /// Starts storing a snapshot of this node's own state machine without
    /// blocking: write it with the returned [`SnapshotWriter`] on any thread,
    /// then call [`finish_compaction`](Self::finish_compaction) here.
    ///
    /// Until then nothing changes, and every other operation may be used. More
    /// than one writer may exist; only one that is still newer than the stored
    /// snapshot when it is finished counts.
    ///
    /// # Errors
    ///
    /// As for [`compact`](Self::compact).
    pub fn begin_compaction(&mut self, meta: &SnapshotMeta) -> Result<SnapshotWriter> {
        self.check_usable()?;
        self.check_newer(meta)?;
        self.check_in_log(meta)?;
        let info = SnapshotInfo {
            meta: meta.clone(),
            wal_epoch: self.epoch,
            origin: Origin::Local,
        };
        self.guarded(|s| SnapshotWriter::create(&s.disk, &s.layout.snapshots, info))
    }

    /// Makes a written snapshot the stored one, then deletes the WAL segments
    /// it covers completely. Short: a rename, a few deletions and up to three
    /// directory syncs, whatever the size of the snapshot.
    ///
    /// The rename is the commit point. Returns `false`, and discards the file,
    /// if a snapshot from the leader or a newer one of this node was stored
    /// since [`begin_compaction`](Self::begin_compaction).
    ///
    /// # Errors
    ///
    /// [`StorageError::InvalidRequest`] if the snapshot's last entry was
    /// truncated from the log in the meantime, which Raft never does to an
    /// applied entry.
    pub fn finish_compaction(&mut self, written: WrittenSnapshot) -> Result<bool> {
        self.check_usable()?;
        let SnapshotInfo {
            meta, wal_epoch, ..
        } = &written.info;
        // Installing a snapshot replaced the log this one belongs to. With its
        // old epoch it would make recovery refuse the new log.
        if *wal_epoch != self.epoch || meta.last_index <= self.snapshot_index {
            return Ok(false);
        }
        self.check_in_log(meta)?;
        let index = meta.last_index;
        self.guarded(|s| {
            written.publish(&s.layout.snapshots)?;
            s.adopt_snapshot(index)?;
            s.log.compact(index);
            let covered = s
                .segments
                .iter()
                .skip(1)
                .take_while(|next| next.header.first_index <= index.next())
                .count();
            for segment in s.segments.drain(..covered) {
                s.disk
                    .remove(&s.layout.segment(segment.header.first_index))?;
            }
            s.disk.sync_dir(&s.layout.wal)?;
            Ok(true)
        })
    }

    /// The stored term and vote.
    #[must_use]
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    /// Index of the last stored entry, or of the snapshot if none follow it.
    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.log.last_index()
    }

    /// Last index covered by the stored snapshot; 0 without one.
    #[must_use]
    pub fn snapshot_index(&self) -> LogIndex {
        self.snapshot_index
    }

    /// Bytes in WAL segments, to decide when to compact.
    #[must_use]
    pub fn wal_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.len).sum()
    }

    fn check_usable(&self) -> Result<()> {
        if self.poisoned {
            return Err(StorageError::Poisoned);
        }
        Ok(())
    }

    /// Runs a change to the disk; any failure poisons the storage.
    fn guarded<T>(&mut self, change: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.poisoned = true;
        let done = change(self)?;
        self.poisoned = false;
        Ok(done)
    }

    fn check_persist(
        &self,
        hard_state: Option<&HardState>,
        truncate_from: Option<LogIndex>,
        entries: &[Entry],
    ) -> Result<()> {
        let old = self.hard_state;
        let new = hard_state.copied().unwrap_or(old);
        if new.term < old.term {
            return invalid(format!("term goes back from {} to {}", old.term, new.term));
        }
        if new.term == old.term && old.voted_for.is_some() && new.voted_for != old.voted_for {
            return invalid(format!("vote changes within {}", new.term));
        }
        let mut last = self.log.last_index();
        if let Some(from) = truncate_from {
            if from <= self.snapshot_index {
                return invalid(format!("truncation at {from} reaches into the snapshot"));
            }
            last = LogIndex(from.0 - 1);
        }
        let mut term = self.log.term_at(last).unwrap_or(Term::ZERO);
        for entry in entries {
            if Some(entry.index.0) != last.0.checked_add(1) {
                return invalid(format!("{} does not follow {last}", entry.index));
            }
            if entry.term < term || entry.term > new.term {
                return invalid(format!(
                    "{} at {} is not between {term} and the current {}",
                    entry.term, entry.index, new.term
                ));
            }
            (last, term) = (entry.index, entry.term);
        }
        Ok(())
    }

    fn check_newer(&self, meta: &SnapshotMeta) -> Result<()> {
        let index = meta.last_index;
        if index <= self.snapshot_index || index.0 == u64::MAX {
            return invalid(format!(
                "snapshot at {index} does not advance the one at {}",
                self.snapshot_index
            ));
        }
        Ok(())
    }

    fn check_in_log(&self, meta: &SnapshotMeta) -> Result<()> {
        let (index, term) = (meta.last_index, meta.last_term);
        if self.log.term_at(index) != Some(term) {
            return invalid(format!("no entry at {index} with {term} to compact to"));
        }
        Ok(())
    }

    fn save_hard_state_if_changed(&mut self, new: HardState) -> Result<()> {
        if new == self.hard_state {
            return Ok(());
        }
        self.save_hard_state(new)
    }

    fn save_hard_state(&mut self, new: HardState) -> Result<()> {
        crate::hard_state::save(&self.disk, &self.layout.hard_state, &new)?;
        self.hard_state = new;
        Ok(())
    }

    /// Counts the snapshot at `index`, which now has its final name, as the
    /// stored one and deletes those before it.
    fn adopt_snapshot(&mut self, index: LogIndex) -> Result<()> {
        self.snapshot_index = index;
        let dir = &self.layout.snapshots;
        let mut deleted = false;
        for name in crate::disk::list(dir)? {
            if snapshot::parse_name(&name).is_some_and(|(older, _)| older < index) {
                self.disk.remove(&dir.join(name))?;
                deleted = true;
            }
        }
        if deleted {
            self.disk.sync_dir(dir)?;
        }
        Ok(())
    }

    /// Creates the segment that will hold `first_index` and makes it the
    /// active one. It appears under its name only once its header is durable.
    fn create_segment(&mut self, first_index: LogIndex) -> Result<()> {
        let header = SegmentHeader::new(self.epoch, first_index);
        let path = self.layout.segment(first_index);
        self.disk.write_atomic(&path, &[&header.encode()])?;
        self.active = Some(open_append(&path)?);
        self.segments.push(Segment {
            header,
            len: HEADER_LEN as u64,
        });
        Ok(())
    }

    fn roll_if_full(&mut self) -> Result<()> {
        let next = self.log.last_index().next();
        match self.segments.last() {
            // A full segment can be empty of entries after truncations; its
            // successor would get the same name.
            Some(s) if s.len >= self.segment_size && s.header.first_index < next => {
                self.create_segment(next)
            }
            _ => Ok(()),
        }
    }

    /// Deletes the segments that only hold entries from `from` on, except the
    /// oldest one. What is left of the truncation is recorded in the segment
    /// that is active afterwards.
    ///
    /// Newest first, each deletion synced, so that a crash leaves a log
    /// without gaps. Losing part of a truncated suffix early is harmless: the
    /// leader has already overruled all of it.
    fn drop_segments_from(&mut self, from: LogIndex) -> Result<()> {
        let mut dropped = false;
        while self.segments.len() > 1 {
            let Some(last) = self.segments.pop_if(|s| s.header.first_index >= from) else {
                break;
            };
            self.active = None;
            self.disk
                .remove(&self.layout.segment(last.header.first_index))?;
            self.disk.sync_dir(&self.layout.wal)?;
            dropped = true;
        }
        if dropped && let Some(last) = self.segments.last() {
            self.active = Some(open_append(&self.layout.segment(last.header.first_index))?);
        }
        Ok(())
    }

    /// Fills in the batch record at the start of `batch`, writes and syncs it.
    fn append(&mut self, batch: &mut [u8]) -> Result<()> {
        let (Some(segment), Some(file)) = (self.segments.last_mut(), self.active.as_mut()) else {
            return Err(StorageError::Poisoned);
        };
        let marker = record::encode_batch(segment.header.id, segment.len);
        batch[..BATCH_RECORD_LEN].copy_from_slice(&marker);
        let path = self.layout.segment(segment.header.first_index);
        self.disk.write(file, &path, batch)?;
        self.disk.sync_data(file, &path)?;
        segment.len += batch.len() as u64;
        Ok(())
    }
}

fn invalid<T>(reason: String) -> Result<T> {
    Err(StorageError::InvalidRequest(reason))
}

/// Takes the exclusive lock on the data directory. The OS drops it when the
/// file is closed, so a crashed process leaves no stale lock.
fn lock(layout: &Layout) -> Result<File> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&layout.lock)
        .during("open", &layout.lock)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(StorageError::Locked(layout.root.clone())),
        Err(TryLockError::Error(e)) => Err(e).during("lock", &layout.lock),
    }
}
