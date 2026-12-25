//! Crashes before every single file system step of every operation.

use super::*;

pub(super) const SEGMENT: u64 = 150;

fn open_crashing(dir: &Dir, steps: u64) -> Result<(Storage, DurableState)> {
    let disk = Disk::new(false);
    disk.crash_after.set(Some(steps));
    let options = Options {
        segment_size: SEGMENT,
        fsync: false,
    };
    Storage::open_on(disk, dir.0.path(), &options)
}

/// Term 2 log of 12 entries in several segments, snapshot at 2.
pub(super) fn sample() -> Dir {
    let dir = Dir::new();
    let (mut s, _) = dir.open(SEGMENT);
    s.persist(Some(&hs(2, Some(1))), None, &[]).unwrap();
    for first in [1, 3, 5, 7, 9, 11] {
        s.persist(None, None, &entries(first..=first + 1, 2))
            .unwrap();
    }
    s.compact(&snap(2, 2)).unwrap();
    assert!(s.segments.len() >= 3);
    drop(s);
    dir
}

/// Like [`crash_points`], for a single call: a failure must poison.
fn crash_everywhere(
    dir: &Dir,
    op: impl Fn(&mut Storage) -> Result<()>,
    check: impl Fn(&DurableState),
) -> u64 {
    let poisoning = |s: &mut Storage| {
        let result = op(s);
        if result.is_err() {
            assert!(matches!(op(s), Err(StorageError::Poisoned)));
            assert!(matches!(
                s.persist(None, None, &[]),
                Err(StorageError::Poisoned)
            ));
        }
        result
    };
    crash_points(dir, poisoning, check)
}

/// Crashes `op` before each of its steps, then crashes the recovery from that
/// before each of *its* steps, and passes every state a restart can see to
/// `check`. Returns the number of steps `op` took.
pub(super) fn crash_points(
    dir: &Dir,
    op: impl Fn(&mut Storage) -> Result<()>,
    check: impl Fn(&DurableState),
) -> u64 {
    for steps in 0.. {
        let copy = dir.copy();
        let (mut s, _) = copy.open(SEGMENT);
        s.disk.crash_after.set(Some(steps));
        let done = match op(&mut s) {
            Ok(()) => true,
            // Any other failure would come back at every step, forever.
            Err(error) => {
                assert_eq!(s.disk.crash_after.get(), Some(0), "{error}");
                false
            }
        };
        drop(s);
        let restarted = copy.copy();
        let recovered = restarted.state();
        check(&recovered);
        assert_eq!(restarted.temporary_files(), 0);
        for steps in 0.. {
            let again = copy.copy();
            let finished = open_crashing(&again, steps).is_ok();
            assert_eq!(again.state(), recovered, "recovery must be repeatable");
            if finished {
                break;
            }
        }
        if done {
            return steps;
        }
    }
    unreachable!("the loop only ends by returning")
}

#[test]
fn first_start() {
    for steps in 0.. {
        let dir = Dir::new();
        let done = open_crashing(&dir, steps).is_ok();
        assert_eq!(dir.state(), DurableState::default());
        if done {
            assert!(steps > 5);
            return;
        }
    }
}

#[test]
fn persist_writes_hard_state_first_and_leaves_a_log_prefix() {
    let dir = sample();
    let old = dir.state();
    let new = entries(13..=16, 3);
    let steps = crash_everywhere(
        &dir,
        |s| s.persist(Some(&hs(3, Some(2))), None, &new),
        |state| {
            assert_eq!(state.snapshot, old.snapshot);
            let kept = old.entries.len();
            assert_eq!(state.entries[..kept], old.entries);
            let added = &state.entries[kept..];
            assert_eq!(added, &new[..added.len()]);
            if state.hard_state == old.hard_state {
                assert_eq!(added, []);
            } else {
                assert_eq!(state.hard_state, hs(3, Some(2)));
            }
        },
    );
    assert!(steps >= 6);
}

#[test]
fn truncation_leaves_no_gap_and_no_old_entry_after_a_new_one() {
    let dir = sample();
    let old = dir.state();
    for from in 3..=12 {
        let new = entries(from..=from + 2, 3);
        let kept = (from - 3) as usize;
        crash_everywhere(
            &dir,
            |s| s.persist(Some(&hs(3, None)), Some(LogIndex(from)), &new),
            |state| {
                let n = state.entries.len();
                assert!(n >= kept);
                let is_old = state.entries == old.entries[..n.min(old.entries.len())];
                let is_new = state.entries[..kept] == old.entries[..kept]
                    && n - kept <= new.len()
                    && state.entries[kept..] == new[..n - kept];
                assert!(is_old || is_new, "from {from}: {:?}", state.entries);
            },
        );
    }
}

#[test]
fn install_snapshot_is_all_or_nothing() {
    let dir = sample();
    let old = dir.state();
    // Behind, at and beyond the end of the log; one that keeps a file name.
    for index in [4, 8, 12, 30] {
        let new = DurableState {
            hard_state: hs(4, None),
            snapshot: Some(snap(index, 4)),
            entries: Vec::new(),
        };
        let steps = crash_everywhere(
            &dir,
            |s| s.install_snapshot(&snap(index, 4)),
            |state| {
                if state.snapshot == old.snapshot {
                    // Only the term may already have moved.
                    assert_eq!(state.entries, old.entries);
                    assert!([old.hard_state, hs(4, None)].contains(&state.hard_state));
                } else {
                    assert_eq!(*state, new);
                }
            },
        );
        assert!(steps > 10);
    }
}

#[test]
fn compact_is_all_or_nothing() {
    let dir = sample();
    let old = dir.state();
    for index in 3..=12 {
        let new = DurableState {
            hard_state: old.hard_state,
            snapshot: Some(snap(index, 2)),
            entries: old.entries[(index - 2) as usize..].to_vec(),
        };
        crash_everywhere(
            &dir,
            |s| s.compact(&snap(index, 2)),
            |state| assert!(*state == old || *state == new, "{state:?}"),
        );
    }
}

/// Without a directory sync, a crash may keep any subset of the deletions.
#[test]
fn any_subset_of_deletions_may_be_lost() {
    for install in [false, true] {
        let before = sample();
        let after = before.copy();
        let (mut s, _) = after.open(SEGMENT);
        if install {
            s.install_snapshot(&snap(12, 3)).unwrap();
        } else {
            s.compact(&snap(12, 2)).unwrap();
        }
        drop(s);
        let expected = after.state();
        let kept = after.files("wal");
        let deleted: Vec<PathBuf> = before
            .files("wal")
            .into_iter()
            .filter(|p| !kept.iter().any(|k| k.file_name() == p.file_name()))
            .collect();
        assert!(deleted.len() >= 2);
        for subset in 0..1_u32 << deleted.len() {
            let copy = after.copy();
            for (i, path) in deleted.iter().enumerate() {
                if subset & (1 << i) != 0 {
                    let to = copy.0.path().join("wal").join(path.file_name().unwrap());
                    fs::copy(path, to).unwrap();
                }
            }
            assert_eq!(copy.state(), expected);
        }
    }
}
