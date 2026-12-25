//! How long `Storage::persist` takes per batch, fsync included, and how much
//! batching (group commit) buys.
//!
//! Run with `cargo bench -p ferrokv-storage --bench wal_append --locked`. The
//! data goes to the system temp directory; set `TMPDIR` to test another disk.

use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use ferrokv_raft::{Entry, EntryPayload, HardState, LogIndex, Term};
use ferrokv_storage::{Options, Storage};

const ENTRY_BYTES: usize = 100;

fn wal_append(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal_append_fsync");
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(10));
    for batch in [1_usize, 16, 256, 1024] {
        let dir = tempfile::tempdir().expect("create a temp dir");
        let (mut storage, _) = Storage::open(dir.path(), Options::default()).expect("open storage");
        let term = Term(1);
        let hard_state = HardState {
            term,
            voted_for: None,
        };
        storage
            .persist(Some(&hard_state), None, &[])
            .expect("persist the term");
        let mut entries: Vec<Entry> = (1..=batch as u64)
            .map(|index| Entry {
                term,
                index: LogIndex(index),
                payload: EntryPayload::Command(vec![0xab; ENTRY_BYTES]),
            })
            .collect();

        group.throughput(Throughput::Elements(batch as u64));
        group.bench_function(BenchmarkId::from_parameter(batch), |b| {
            b.iter_custom(|iterations| {
                let mut spent = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    storage.persist(None, None, &entries).expect("persist");
                    spent += start.elapsed();
                    for entry in &mut entries {
                        entry.index.0 += batch as u64;
                    }
                }
                spent
            });
        });
    }
    group.finish();
}

criterion_group!(benches, wal_append);
criterion_main!(benches);
