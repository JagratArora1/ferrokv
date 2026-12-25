use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use ferrokv_raft::{EntryPayload, Membership, NodeId};
use tempfile::TempDir;

use super::*;

mod compaction;
mod corruption;
mod crash;
mod model;

/// A data directory and helpers to work on it.
struct Dir(TempDir);

impl Dir {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn try_open(&self, segment_size: u64) -> Result<(Storage, DurableState)> {
        let options = Options {
            segment_size,
            fsync: false,
        };
        Storage::open(self.0.path(), options)
    }

    fn open(&self, segment_size: u64) -> (Storage, DurableState) {
        self.try_open(segment_size).unwrap()
    }

    /// What a restart recovers.
    fn state(&self) -> DurableState {
        self.open(1 << 20).1
    }

    fn files(&self, sub: &str) -> Vec<PathBuf> {
        let dir = self.0.path().join(sub);
        let names = crate::disk::list(&dir).unwrap();
        names.into_iter().map(|n| dir.join(n)).collect()
    }

    fn temporary_files(&self) -> usize {
        let names = ["", "wal", "snapshots"].map(|sub| self.files(sub)).concat();
        let is_tmp = |path: &&PathBuf| path.to_string_lossy().ends_with(crate::disk::TMP_SUFFIX);
        names.iter().filter(is_tmp).count()
    }

    /// An exact copy, to try something destructive on.
    fn copy(&self) -> Self {
        let new = Self::new();
        for sub in ["", "wal", "snapshots"] {
            fs::create_dir_all(new.0.path().join(sub)).unwrap();
            for from in self.files(sub).iter().filter(|p| p.is_file()) {
                let to = new.0.path().join(from.strip_prefix(self.0.path()).unwrap());
                fs::copy(from, to).unwrap();
            }
        }
        new
    }
}

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        term: Term(term),
        index: LogIndex(index),
        payload: EntryPayload::Command(format!("command {index} of term {term}").into_bytes()),
    }
}

fn entries(indexes: std::ops::RangeInclusive<u64>, term: u64) -> Vec<Entry> {
    indexes.map(|i| entry(i, term)).collect()
}

fn hs(term: u64, vote: Option<u64>) -> HardState {
    HardState {
        term: Term(term),
        voted_for: vote.map(NodeId),
    }
}

fn snap(index: u64, term: u64) -> Snapshot {
    Snapshot {
        meta: SnapshotMeta {
            last_index: LogIndex(index),
            last_term: Term(term),
            membership: Membership::from_voters([NodeId(1), NodeId(2)]),
        },
        data: Arc::new(format!("state at {index}").into_bytes()),
    }
}

fn is_corrupt<T>(result: &Result<T>) -> bool {
    matches!(result, Err(StorageError::Corrupt { .. }))
}

fn is_invalid(result: &Result<()>) -> bool {
    matches!(result, Err(StorageError::InvalidRequest(_)))
}

#[test]
fn a_new_directory_is_empty_and_state_survives_reopening_with_fsync() {
    let dir = Dir::new();
    let nested = dir.0.path().join("a/b");
    let (mut s, state) = Storage::open(&nested, Options::default()).unwrap();
    assert_eq!(state, DurableState::default());
    s.persist(Some(&hs(2, Some(3))), None, &entries(1..=3, 2))
        .unwrap();
    s.persist(None, Some(LogIndex(3)), &entries(3..=4, 2))
        .unwrap();
    s.compact(&snap(2, 2)).unwrap();
    drop(s);
    let (mut s, state) = Storage::open(&nested, Options::default()).unwrap();
    let expected = DurableState {
        hard_state: hs(2, Some(3)),
        snapshot: Some(snap(2, 2)),
        entries: entries(3..=4, 2),
    };
    assert_eq!(state, expected);
    s.install_snapshot(&snap(9, 5)).unwrap();
    drop(s);
    let (s, state) = Storage::open(&nested, Options::default()).unwrap();
    assert_eq!(state.hard_state, hs(5, None));
    assert_eq!(state.snapshot, Some(snap(9, 5)));
    assert_eq!(state.entries, []);
    assert_eq!(
        (s.last_index(), s.snapshot_index()),
        (LogIndex(9), LogIndex(9))
    );
}

#[test]
fn a_directory_can_only_be_open_once() {
    let dir = Dir::new();
    let (first, _) = dir.open(100);
    assert!(matches!(dir.try_open(100), Err(StorageError::Locked(_))));
    drop(first);
    dir.open(100);
}

#[test]
fn truncating_across_segments_and_appending_again_recovers_the_new_log() {
    // Every batch fills a segment: 1.wal, 4.wal, 7.wal, 10.wal.
    for from in 1..=13 {
        let dir = Dir::new();
        let (mut s, _) = dir.open(40);
        s.persist(Some(&hs(1, None)), None, &[]).unwrap();
        for first in [1, 4, 7, 10] {
            s.persist(None, None, &entries(first..=first + 2, 1))
                .unwrap();
        }
        assert_eq!(dir.files("wal").len(), 4);
        s.persist(
            Some(&hs(2, None)),
            Some(LogIndex(from)),
            &entries(from..=from + 1, 2),
        )
        .unwrap();
        s.persist(None, None, &entries(from + 2..=from + 9, 2))
            .unwrap();
        s.persist(None, None, &entries(from + 10..=from + 11, 2))
            .unwrap();
        drop(s);
        let mut expected = entries(1..=from - 1, 1);
        expected.extend(entries(from..=from + 11, 2));
        assert_eq!(dir.state().entries, expected, "truncated from {from}");
    }
}

#[test]
fn compaction_deletes_covered_segments_and_the_replaced_snapshot() {
    let dir = Dir::new();
    let (mut s, _) = dir.open(40);
    s.persist(Some(&hs(1, None)), None, &[]).unwrap();
    for i in 1..=10 {
        s.persist(None, None, &[entry(i, 1)]).unwrap();
    }
    let before = s.wal_bytes();
    s.compact(&snap(4, 1)).unwrap();
    assert_eq!(dir.files("wal").len(), 6);
    assert!(s.wal_bytes() < before);
    s.compact(&snap(10, 1)).unwrap();
    assert_eq!(dir.files("wal").len(), 1);
    assert_eq!(dir.files("snapshots").len(), 1);
    s.persist(None, None, &[entry(11, 1)]).unwrap();
    drop(s);
    let state = dir.state();
    assert_eq!(state.snapshot, Some(snap(10, 1)));
    assert_eq!(state.entries, [entry(11, 1)]);
}

#[test]
fn invalid_requests_change_nothing_and_do_not_poison() {
    let dir = Dir::new();
    let (mut s, _) = dir.open(100);
    s.persist(Some(&hs(3, Some(1))), None, &entries(1..=5, 2))
        .unwrap();
    s.compact(&snap(2, 2)).unwrap();
    let new = |s: &mut Storage, e: Entry| s.persist(None, None, &[e]);
    assert!(is_invalid(&s.persist(Some(&hs(2, None)), None, &[])));
    assert!(is_invalid(&s.persist(Some(&hs(3, Some(2))), None, &[])));
    assert!(is_invalid(&s.persist(Some(&hs(3, None)), None, &[])));
    assert!(is_invalid(&s.persist(None, Some(LogIndex(2)), &[])));
    assert!(is_invalid(&new(&mut s, entry(5, 3)))); // overlap
    assert!(is_invalid(&new(&mut s, entry(7, 3)))); // gap
    assert!(is_invalid(&new(&mut s, entry(6, 1)))); // older term
    assert!(is_invalid(&new(&mut s, entry(6, 4)))); // unknown term
    assert!(is_invalid(&s.compact(&snap(2, 2)))); // not newer
    assert!(is_invalid(&s.compact(&snap(6, 2)))); // not in the log
    assert!(is_invalid(&s.compact(&snap(4, 1)))); // wrong term
    assert!(is_invalid(&s.install_snapshot(&snap(1, 9))));
    // Truncating past the end is a no-op.
    s.persist(None, Some(LogIndex(6)), &[entry(6, 3)]).unwrap();
    drop(s);
    let state = dir.state();
    assert_eq!(state.hard_state, hs(3, Some(1)));
    let mut expected = entries(3..=5, 2);
    expected.push(entry(6, 3));
    assert_eq!(state.entries, expected);
}

#[test]
fn unknown_files_are_left_alone() {
    let dir = Dir::new();
    drop(dir.open(100));
    for name in [".DS_Store", "wal/notes.txt", "snapshots/x.snap"] {
        fs::write(dir.0.path().join(name), "?").unwrap();
    }
    dir.state();
    assert!(dir.0.path().join("wal/notes.txt").exists());
}
