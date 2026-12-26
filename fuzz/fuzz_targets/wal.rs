//! Recovery of a data directory whose log is arbitrary.
//!
//! Random bytes would almost never pass a checksum, so the input describes
//! records instead, and this file frames them. The framing is written out here
//! rather than taken from the storage crate: it then also checks the format
//! documented in `crates/storage/src/record.rs`.
#![no_main]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use ferrokv_raft::{DurableState, Entry, EntryPayload, HardState, LogIndex, Term};
use ferrokv_storage::{Options, SegmentName, Storage, StorageError};
use libfuzzer_sys::arbitrary::{self, Arbitrary};
use libfuzzer_sys::fuzz_target;

const HEADER_LEN: usize = 36;
const TERM: Term = Term(5);

#[derive(Debug, Arbitrary)]
enum Item<'a> {
    /// The entry that would come next, or one a little off.
    Entry {
        skew: i8,
        term: u8,
        command: &'a [u8],
    },
    Truncate {
        from: u8,
    },
    /// A batch record, at the right offset or not.
    Batch {
        skew: i8,
    },
    /// Any record with a correct checksum.
    Record {
        kind: u8,
        payload: &'a [u8],
    },
    Raw(&'a [u8]),
}

#[derive(Debug, Arbitrary)]
struct Input<'a> {
    items: Vec<Item<'a>>,
    /// A second segment, starting where the first one is expected to end.
    second: Option<Vec<Item<'a>>>,
    /// Bytes missing at the end.
    cut: u8,
    /// A flipped bit.
    flip: Option<(u16, u8)>,
}

fn record(out: &mut Vec<u8>, kind: u8, payload: &[u8]) {
    let mut body = vec![kind];
    body.extend_from_slice(payload);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    out.extend_from_slice(&body);
}

fn header(first_index: u64, id: u64) -> Vec<u8> {
    let mut out = b"FKVWAL\x00\x01".to_vec();
    for field in [0, first_index, id] {
        out.extend_from_slice(&field.to_le_bytes());
    }
    out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    assert_eq!(out.len(), HEADER_LEN);
    out
}

fn segment(items: &[Item], next: &mut u64) -> Vec<u8> {
    let id = 7 + *next;
    let mut out = header(*next, id);
    for item in items {
        match item {
            Item::Entry {
                skew,
                term,
                command,
            } => {
                let entry = Entry {
                    term: Term(u64::from(*term % 8)),
                    // Mostly right: only a few skews are used as they are.
                    index: LogIndex(next.wrapping_add_signed(if skew % 16 == 1 {
                        i64::from(*skew)
                    } else {
                        0
                    })),
                    payload: if command.is_empty() {
                        EntryPayload::Noop
                    } else {
                        EntryPayload::Command(command.to_vec())
                    },
                };
                record(&mut out, 1, &postcard::to_stdvec(&entry).unwrap());
                *next += 1;
            }
            Item::Truncate { from } => {
                let from = u64::from(*from);
                record(&mut out, 2, &from.to_le_bytes());
                *next = from.clamp(1, *next);
            }
            Item::Batch { skew } => {
                let offset = (out.len() as u64).wrapping_add_signed(if skew % 16 == 1 {
                    i64::from(*skew)
                } else {
                    0
                });
                let mut payload = id.to_le_bytes().to_vec();
                payload.extend_from_slice(&offset.to_le_bytes());
                record(&mut out, 3, &payload);
            }
            Item::Record { kind, payload } => record(&mut out, *kind, payload),
            Item::Raw(bytes) => out.extend_from_slice(bytes),
        }
    }
    out
}

fn open(dir: &Path) -> Result<(Storage, DurableState), StorageError> {
    let options = Options {
        fsync: false, // the page cache is enough here
        ..Options::default()
    };
    Storage::open(dir, options)
}

/// A hard state file for [`TERM`], made by the storage crate itself.
fn hard_state() -> &'static [u8] {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    BYTES.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, _) = open(dir.path()).unwrap();
        let state = HardState {
            term: TERM,
            ..HardState::default()
        };
        storage.persist(Some(&state), None, &[]).unwrap();
        drop(storage);
        fs::read(dir.path().join("hardstate")).unwrap()
    })
}

fuzz_target!(|input: Input| {
    let mut next = 1;
    let mut files: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    let path = |first| PathBuf::from("wal").join(SegmentName::new(LogIndex(first)).to_string());
    files.push((path(1), segment(&input.items, &mut next)));
    if let Some(items) = &input.second
        && next > 1
    {
        let first = next;
        files.push((path(first), segment(items, &mut next)));
    }
    let (_, last) = files.last_mut().unwrap();
    last.truncate(last.len() - usize::from(input.cut).min(last.len()));
    if let Some((at, bit)) = input.flip
        && !last.is_empty()
    {
        let at = usize::from(at) % last.len();
        last[at] ^= 1 << (bit % 8);
    }
    files.push(("hardstate".into(), hard_state().to_vec()));

    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("wal")).unwrap();
    for (name, bytes) in &files {
        fs::write(dir.path().join(name), bytes).unwrap();
    }

    let (mut storage, found) = match open(dir.path()) {
        Ok(opened) => opened,
        Err(StorageError::Corrupt { .. }) => {
            // Refusing to start must leave the evidence as it was.
            for (name, bytes) in &files {
                assert_eq!(&fs::read(dir.path().join(name)).unwrap(), bytes);
            }
            return;
        }
        Err(other) => panic!("not a corruption error: {other}"),
    };
    // Whatever is recovered must be a log that Raft can use.
    for (entry, index) in found.entries.iter().zip(1..) {
        assert_eq!(entry.index, LogIndex(index));
    }
    assert!(found.entries.is_sorted_by_key(|e| e.term));
    assert!(found.entries.last().is_none_or(|e| e.term <= TERM));

    // It must accept writes, and give everything back the next time.
    let entry = Entry {
        term: TERM,
        index: LogIndex(found.entries.len() as u64 + 1),
        payload: EntryPayload::Noop,
    };
    storage
        .persist(None, None, std::slice::from_ref(&entry))
        .expect("a recovered log accepts the next entry");
    drop(storage);
    let (_storage, again) = open(dir.path()).expect("a repaired directory opens");
    let mut expected = found.entries;
    expected.push(entry);
    assert_eq!(again.entries, expected);
});
