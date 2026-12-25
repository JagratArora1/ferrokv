//! RESP parsing and encoding.
//!
//! `cargo bench -p ferrokv-server --bench resp`

use std::hint::black_box;
use std::time::Duration;

use bytes::BytesMut;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use ferrokv_server::resp::{Frame, Limits, encode, parse};

fn set_command(value_len: usize) -> Frame {
    Frame::command([
        b"SET".to_vec(),
        b"key:0000000042".to_vec(),
        vec![b'x'; value_len],
    ])
}

fn resp(c: &mut Criterion) {
    let limits = Limits::default();
    let mut group = c.benchmark_group("resp");
    group
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    for value_len in [64, 4096] {
        let frame = set_command(value_len);
        let mut wire = BytesMut::new();
        encode(&frame, &mut wire);
        group.throughput(Throughput::Bytes(wire.len() as u64));
        group.bench_function(format!("parse_set/{value_len}"), |b| {
            b.iter(|| parse(black_box(&wire), &limits));
        });
        group.bench_function(format!("encode_set/{value_len}"), |b| {
            let mut out = BytesMut::with_capacity(wire.len());
            b.iter(|| {
                out.clear();
                encode(black_box(&frame), &mut out);
                out.len()
            });
        });
    }
    group.finish();
}

criterion_group!(benches, resp);
criterion_main!(benches);
