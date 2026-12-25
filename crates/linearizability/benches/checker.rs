//! Checker speed on fixed histories: 10 clients on one key, the worst case for
//! per-key partitioning.

use std::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use ferrokv_linearizability::kv::{Blob, KvInput, KvOp, KvOutput, check_kv};
use ferrokv_linearizability::{CheckLimits, History, Operation};

const CLIENTS: u64 = 10;

/// A small fixed generator (splitmix64), so every run checks the same history.
struct Mix(u64);

impl Mix {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// `n` operations by 10 clients that are always busy, half reads and half
/// writes; one write in 50 loses its reply. With `stale`, the last read
/// returns a value nobody wrote.
fn history(n: u64, stale: bool) -> History<KvInput, KvOutput> {
    let mut rng = Mix(7);
    let mut value: Option<Blob> = None;
    let mut free_at = [0u64; CLIENTS as usize];
    let mut ids: Vec<u64> = (0..CLIENTS).collect();
    let mut ops = Vec::new();
    for i in 0..n {
        // Operations take effect 100 apart, clients taking turns, each called
        // as soon as its client is free.
        let at = (i + CLIENTS) * 100;
        let c = (i % CLIENTS) as usize;
        let call = free_at[c] + 1 + rng.below(50);
        let ret = at + 1 + rng.below(800);
        free_at[c] = ret;
        let client_id = ids[c];
        let (op, output) = if i + 1 == n || rng.below(2) == 0 {
            let seen = if stale && i + 1 == n {
                Some("never written".into())
            } else {
                value.clone()
            };
            (KvOp::Get, Some(KvOutput::Value(seen)))
        } else {
            let new = Blob::from(i.to_string());
            value = Some(new.clone());
            let lost = rng.below(50) == 0;
            if lost {
                ids[c] += CLIENTS;
            }
            (KvOp::Set(new), (!lost).then_some(KvOutput::Ok))
        };
        ops.push(Operation {
            client_id,
            input: KvInput::new("k", op),
            call,
            ret: output.map(|output| (output, ret)),
        });
    }
    History::new(ops).expect("generated history is well formed")
}

fn bench(c: &mut Criterion) {
    let limits = CheckLimits {
        max_steps: 50_000_000,
    };
    let mut group = c.benchmark_group("checker");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4));
    for n in [1_000, 5_000] {
        group.throughput(Throughput::Elements(n));
        for (name, stale) in [("linearizable", false), ("violation", true)] {
            let history = history(n, stale);
            let report = check_kv(&history, &limits);
            assert_eq!(report.is_linearizable(), !stale);
            assert_eq!(report.undecided().count(), 0);
            group.bench_with_input(BenchmarkId::new(name, n), &history, |b, history| {
                b.iter(|| check_kv(black_box(history), &limits));
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
