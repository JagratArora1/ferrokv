//! Damage to files at every byte offset.

use super::*;

/// Three segments; the last holds three batches. Returns the file offsets at
/// which the last segment's batches start.
fn sample() -> (Dir, [usize; 3]) {
    let dir = Dir::new();
    let (mut s, _) = dir.open(40);
    s.persist(Some(&hs(1, Some(2))), None, &entries(1..=2, 1))
        .unwrap();
    s.persist(None, None, &entries(3..=4, 1)).unwrap();
    drop(s);
    let (mut s, _) = dir.open(40);
    s.persist(None, None, &entries(5..=6, 1)).unwrap();
    drop(s);
    let (mut s, _) = dir.open(1 << 20);
    let second = s.segments.last().unwrap().len;
    s.persist(None, None, &entries(7..=8, 1)).unwrap();
    let third = s.segments.last().unwrap().len;
    s.persist(None, None, &entries(9..=12, 1)).unwrap();
    let starts = [HEADER_LEN, second as usize, third as usize];
    assert_eq!(dir.files("wal").len(), 3);
    (dir, starts)
}

/// Writes `bytes` over the file at `path` in a copy of `dir` and opens it.
fn open_with(dir: &Dir, path: &std::path::Path, bytes: &[u8]) -> (Dir, Result<DurableState>) {
    let copy = dir.copy();
    let target = copy.0.path().join(path.strip_prefix(dir.0.path()).unwrap());
    fs::write(&target, bytes).unwrap();
    let result = copy.try_open(1 << 20).map(|(_, state)| state);
    if result.is_err() {
        assert_eq!(fs::read(&target).unwrap(), bytes, "refusing must not write");
    }
    (copy, result)
}

fn assert_prefix(state: &DurableState, at_least: usize) {
    let all = entries(1..=12, 1);
    let n = state.entries.len();
    assert!(n >= at_least, "lost acknowledged entries: {n} < {at_least}");
    assert_eq!(state.entries, all[..n]);
    assert_eq!(state.hard_state, hs(1, Some(2)));
}

#[test]
fn last_segment_cut_at_every_offset_recovers_a_prefix() {
    let (dir, starts) = sample();
    let path = dir.files("wal").pop().unwrap();
    let bytes = fs::read(&path).unwrap();
    for cut in 0..=bytes.len() {
        let (copy, result) = open_with(&dir, &path, &bytes[..cut]);
        if cut < HEADER_LEN {
            assert!(is_corrupt(&result), "cut at {cut}");
            continue;
        }
        let complete = starts.iter().skip(1).filter(|s| **s <= cut).count();
        let state = result.unwrap();
        assert_prefix(&state, 4 + 2 * complete);
        // The repaired log takes new entries where the old one ended.
        let next = state.entries.len() as u64 + 1;
        let (mut s, _) = copy.open(1 << 20);
        s.persist(None, None, &[entry(next, 1)]).unwrap();
        drop(s);
        assert_eq!(copy.state().entries, entries(1..=next, 1));
    }
}

#[test]
fn last_segment_damaged_at_every_offset() {
    let (dir, starts) = sample();
    let path = dir.files("wal").pop().unwrap();
    let bytes = fs::read(&path).unwrap();
    for at in 0..bytes.len() {
        for mask in [0x01, 0xff] {
            let mut bad = bytes.clone();
            bad[at] ^= mask;
            let (_, result) = open_with(&dir, &path, &bad);
            if at < starts[2] {
                // Followed by a later batch, so it had been synced.
                assert!(is_corrupt(&result), "byte {at}");
            } else {
                assert_prefix(&result.unwrap(), 8);
            }
        }
    }
}

#[test]
fn older_segments_cut_or_damaged_at_every_offset_are_refused() {
    let (dir, _) = sample();
    for path in &dir.files("wal")[..2] {
        let bytes = fs::read(path).unwrap();
        for at in 0..bytes.len() {
            assert!(is_corrupt(&open_with(&dir, path, &bytes[..at]).1), "{at}");
            let mut bad = bytes.clone();
            bad[at] ^= 0x10;
            assert!(is_corrupt(&open_with(&dir, path, &bad).1), "{at}");
        }
    }
}

#[test]
fn hard_state_and_snapshot_damage_is_refused_at_every_offset() {
    let (dir, _) = sample();
    let (mut s, _) = dir.open(1 << 20);
    s.compact(&snap(6, 1)).unwrap();
    drop(s);
    for path in [
        dir.0.path().join("hardstate"),
        dir.files("snapshots").pop().unwrap(),
    ] {
        let bytes = fs::read(&path).unwrap();
        for at in 0..bytes.len() {
            assert!(is_corrupt(&open_with(&dir, &path, &bytes[..at]).1), "{at}");
            let mut bad = bytes.clone();
            bad[at] ^= 0x10;
            assert!(is_corrupt(&open_with(&dir, &path, &bad).1), "{at}");
        }
    }
}

#[test]
fn out_of_order_page_writes_in_the_last_batch_are_a_torn_write() {
    // The first entry of the last batch never hit the disk, later ones did.
    let (dir, starts) = sample();
    let path = dir.files("wal").pop().unwrap();
    let mut bytes = fs::read(&path).unwrap();
    let first_entry = starts[2] + BATCH_RECORD_LEN;
    bytes[first_entry..first_entry + 20].fill(0);
    let (_, result) = open_with(&dir, &path, &bytes);
    assert_eq!(result.unwrap().entries, entries(1..=8, 1));
}

#[test]
fn zero_filled_tail_is_a_torn_write() {
    let (dir, _) = sample();
    let path = dir.files("wal").pop().unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(&[0; 4096]);
    let (copy, result) = open_with(&dir, &path, &bytes);
    assert_eq!(result.unwrap().entries, entries(1..=12, 1));
    let repaired = copy.files("wal").pop().unwrap();
    assert_eq!(
        fs::metadata(repaired).unwrap().len() + 4096,
        bytes.len() as u64
    );
}

#[test]
fn missing_files_are_refused() {
    let (dir, _) = sample();
    let mut victims = dir.files("wal")[..2].to_vec();
    victims.push(dir.0.path().join("hardstate"));
    for victim in victims {
        let copy = dir.copy();
        fs::remove_file(
            copy.0
                .path()
                .join(victim.strip_prefix(dir.0.path()).unwrap()),
        )
        .unwrap();
        assert!(is_corrupt(&copy.try_open(100)), "{}", victim.display());
    }

    let no_wal = dir.copy();
    fs::remove_dir_all(no_wal.0.path().join("wal")).unwrap();
    assert!(is_corrupt(&no_wal.try_open(100)));

    // Without its snapshot, a compacted or replaced log is unusable.
    for install in [false, true] {
        let copy = dir.copy();
        let (mut s, _) = copy.open(100);
        if install {
            s.install_snapshot(&snap(20, 1)).unwrap();
        } else {
            s.compact(&snap(6, 1)).unwrap();
        }
        drop(s);
        fs::remove_file(copy.files("snapshots").pop().unwrap()).unwrap();
        assert!(is_corrupt(&copy.try_open(100)));
    }
}
