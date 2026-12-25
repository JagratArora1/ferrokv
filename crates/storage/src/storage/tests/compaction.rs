//! Compaction in steps, with other operations while the snapshot is written.

use std::thread;

use super::crash::{SEGMENT, crash_points, sample};
use super::*;

fn write(s: &mut Storage, snapshot: &Snapshot) -> Result<WrittenSnapshot> {
    s.begin_compaction(&snapshot.meta)?.write(&snapshot.data)
}

#[test]
fn the_log_moves_on_while_another_thread_writes() {
    let dir = sample();
    let (mut s, old) = dir.open(SEGMENT);
    let new = snap(8, 2);
    let writer = s.begin_compaction(&new.meta).unwrap();
    s.persist(Some(&hs(3, None)), None, &entries(13..=14, 3))
        .unwrap();
    let data = Arc::clone(&new.data);
    let written = thread::spawn(move || writer.write(&data)).join().unwrap();
    let written = written.unwrap();
    // A written snapshot does not count yet, neither here nor after a crash.
    assert_eq!(s.snapshot_index(), LogIndex(2));
    assert_eq!(dir.copy().state().snapshot, old.snapshot);
    s.persist(None, None, &entries(15..=16, 3)).unwrap();

    assert!(s.finish_compaction(written).unwrap());
    assert_eq!(
        (s.snapshot_index(), s.last_index()),
        (LogIndex(8), LogIndex(16))
    );
    assert_eq!(dir.temporary_files(), 0);
    drop(s);
    let state = dir.state();
    assert_eq!(state.snapshot, Some(new));
    let mut expected = entries(9..=12, 2);
    expected.extend(entries(13..=16, 3));
    assert_eq!(state.entries, expected);
}

#[test]
fn a_snapshot_from_the_leader_makes_a_running_writer_stale() {
    // The installed one can be behind or ahead of the one being written.
    for (installed, finish_writing_first) in [(5, true), (5, false), (30, true), (30, false)] {
        let dir = sample();
        let (mut s, _) = dir.open(SEGMENT);
        let new = snap(8, 2);
        let mut writer = Some(s.begin_compaction(&new.meta).unwrap());
        let mut written = None;
        if finish_writing_first {
            written = writer.take().map(|w| w.write(&new.data).unwrap());
        }
        s.install_snapshot(&snap(installed, 3)).unwrap();
        let next = entries(installed + 1..=installed + 9, 3);
        s.persist(None, None, &next).unwrap();
        let written = written.unwrap_or_else(|| writer.unwrap().write(&new.data).unwrap());
        assert!(!s.finish_compaction(written).unwrap());
        assert_eq!(dir.temporary_files(), 0);
        // The storage is fine, and the next compaction works.
        let last = snap(installed + 4, 3);
        s.compact(&last).unwrap();
        drop(s);
        let state = dir.state();
        assert_eq!(state.snapshot, Some(last));
        assert_eq!(state.entries, next[4..]);
    }
}

#[test]
fn of_two_writers_the_newest_wins_in_any_order() {
    for newest_first in [false, true] {
        let dir = sample();
        let (mut s, _) = dir.open(SEGMENT);
        let older = write(&mut s, &snap(5, 2)).unwrap();
        let twin = write(&mut s, &snap(9, 2)).unwrap();
        let newer = write(&mut s, &snap(9, 2)).unwrap();
        if newest_first {
            assert!(s.finish_compaction(newer).unwrap());
            assert!(!s.finish_compaction(older).unwrap());
        } else {
            assert!(s.finish_compaction(older).unwrap());
            assert!(s.finish_compaction(newer).unwrap());
        }
        assert!(!s.finish_compaction(twin).unwrap());
        assert_eq!(dir.temporary_files(), 0);
        drop(s);
        let state = dir.state();
        assert_eq!(state.snapshot, Some(snap(9, 2)));
        assert_eq!(state.entries, entries(10..=12, 2));
    }
}

#[test]
fn a_writer_that_outlives_its_storage_does_no_harm() {
    let dir = sample();
    let (mut s, old) = dir.open(SEGMENT);
    let new = snap(8, 2);
    let writer = s.begin_compaction(&new.meta).unwrap();
    drop(s);
    let (mut s, state) = dir.open(SEGMENT);
    assert_eq!(state, old);
    // The same snapshot again: the two must not share a file.
    let again = write(&mut s, &new).unwrap();
    drop(writer.write(b"something else"));
    assert!(s.finish_compaction(again).unwrap());
    assert_eq!(dir.temporary_files(), 0);
    drop(s);
    assert_eq!(dir.state().snapshot, Some(new));
}

/// A node that restarts within one process: the old writer deletes its file
/// while the new recovery does the same.
#[test]
fn a_writer_may_clean_up_while_the_directory_is_reopened() {
    let dir = sample();
    let new = snap(8, 2);
    for _ in 0..300 {
        let (mut s, _) = dir.open(SEGMENT);
        let writers: Vec<_> = (0..4)
            .map(|_| s.begin_compaction(&new.meta).unwrap())
            .collect();
        drop(s);
        let cleaning = thread::spawn(move || drop(writers));
        let reopened = dir.try_open(SEGMENT);
        cleaning.join().unwrap();
        reopened.unwrap();
    }
}

#[test]
fn an_abandoned_or_failed_writer_leaves_the_stored_state_alone() {
    let dir = sample();
    let (mut s, old) = dir.open(SEGMENT);
    let new = snap(8, 2);
    drop(s.begin_compaction(&new.meta).unwrap());
    drop(write(&mut s, &new).unwrap());
    assert_eq!(dir.temporary_files(), 0);

    // Header, data and sync can each fail.
    for step in 0..3 {
        let writer = s.begin_compaction(&new.meta).unwrap();
        s.disk.crash_after.set(Some(step));
        let failed = writer.write(&new.data);
        s.disk.crash_after.set(None);
        assert!(matches!(failed, Err(StorageError::Io { .. })));
    }
    drop(s);
    assert_eq!(dir.state(), old);
    assert_eq!(dir.temporary_files(), 0);
}

#[test]
fn a_truncated_snapshot_position_is_refused() {
    let dir = sample();
    let (mut s, _) = dir.open(SEGMENT);
    let written = write(&mut s, &snap(8, 2)).unwrap();
    s.persist(Some(&hs(3, None)), Some(LogIndex(8)), &entries(8..=9, 3))
        .unwrap();
    let result = s.finish_compaction(written);
    assert!(matches!(result, Err(StorageError::InvalidRequest(_))));
    s.compact(&snap(8, 3)).unwrap();
}

#[test]
fn crashes_while_the_log_moves_on() {
    let dir = sample();
    let old = dir.state();
    let new = snap(8, 2);
    let steps = crash_points(
        &dir,
        |s| {
            let writer = s.begin_compaction(&new.meta)?;
            s.persist(None, None, &[entry(13, 2)])?;
            let written = writer.write(&new.data)?;
            s.persist(None, None, &[entry(14, 2)])?;
            assert!(s.finish_compaction(written)?);
            Ok(())
        },
        |state| {
            let compacted = state.snapshot.as_ref() == Some(&new);
            assert!(compacted || state.snapshot == old.snapshot);
            let first = if compacted { 9 } else { 3 };
            let last = first + state.entries.len() as u64 - 1;
            assert_eq!(state.entries, entries(first..=last, 2));
            // Once it counts, everything persisted before it is there.
            assert!((if compacted { 14..=14 } else { 12..=14 }).contains(&last));
        },
    );
    assert!(steps > 12);
}

#[test]
fn crashes_around_an_install_during_the_write() {
    let dir = sample();
    let old = dir.state();
    let (new, installed) = (snap(8, 2), snap(5, 3));
    crash_points(
        &dir,
        |s| {
            let writer = s.begin_compaction(&new.meta)?;
            s.install_snapshot(&installed)?;
            let written = writer.write(&new.data)?;
            s.persist(None, None, &[entry(6, 3)])?;
            assert!(!s.finish_compaction(written)?);
            Ok(())
        },
        |state| {
            if state.snapshot == old.snapshot {
                assert_eq!(state.entries, old.entries);
            } else {
                assert_eq!(state.snapshot.as_ref(), Some(&installed));
                assert!(entries(6..=6, 3).starts_with(&state.entries));
            }
        },
    );
}

#[test]
fn crashes_with_two_writers() {
    let dir = sample();
    let old = dir.state();
    crash_points(
        &dir,
        |s| {
            let older = s.begin_compaction(&snap(5, 2).meta)?;
            let newer = s.begin_compaction(&snap(9, 2).meta)?;
            let newer = newer.write(&snap(9, 2).data)?;
            let older = older.write(&snap(5, 2).data)?;
            assert!(s.finish_compaction(older)?);
            assert!(s.finish_compaction(newer)?);
            Ok(())
        },
        |state| {
            let at = state.snapshot.as_ref().unwrap().meta.last_index.0;
            assert!([2, 5, 9].contains(&at));
            assert_eq!(state.entries, old.entries[(at - 2) as usize..]);
        },
    );
}
