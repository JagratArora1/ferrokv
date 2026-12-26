//! What a client can send to a node: the request codec, the command parser
//! and the key-value store behind them.
#![no_main]

use bytes::{Bytes, BytesMut};
use ferrokv_server::codec::RequestCodec;
use ferrokv_server::command::Command;
use ferrokv_server::kv::{KvStore, StampedCommand};
use ferrokv_server::resp::Limits;
use libfuzzer_sys::fuzz_target;
use tokio_util::codec::Decoder;

/// Small, so that the fuzzer reaches every limit.
const LIMITS: Limits = Limits {
    max_bulk_len: 256,
    max_array_len: 32,
    max_depth: 4,
    max_line_len: 128,
    max_frame_len: 1024,
};

fn requests<'a>(chunks: impl Iterator<Item = &'a [u8]>) -> (Vec<Vec<Bytes>>, Option<String>) {
    let mut codec = RequestCodec::new(LIMITS);
    let mut buf = BytesMut::new();
    let mut requests = Vec::new();
    for chunk in chunks {
        buf.extend_from_slice(chunk);
        loop {
            match codec.decode(&mut buf) {
                Ok(Some(args)) => requests.push(args),
                Ok(None) => break,
                Err(error) => return (requests, Some(error.to_string())),
            }
        }
    }
    (requests, None)
}

fuzz_target!(|input: (u8, u32, &[u8])| {
    let (size, step_ms, data) = input;
    let whole = requests(std::iter::once(data));
    let split = requests(data.chunks(usize::from(size) + 1));
    assert_eq!(whole, split, "the split over reads changed the requests");

    if whole.0.is_empty() {
        return;
    }
    let mut kv = KvStore::new();
    // Follows the log as another node would: from encoded entries.
    let mut replica = KvStore::new();
    let mut now_ms = 1_700_000_000_000;
    for args in whole.0 {
        now_ms += u64::from(step_ms);
        match Command::parse(args) {
            Ok(Command::Write(request)) => {
                let Ok(stamped) = request.stamp(now_ms) else {
                    continue;
                };
                let entry = stamped.encode().expect("a parsed command can be encoded");
                let decoded = StampedCommand::decode(&entry).expect("and decoded again");
                assert_eq!(decoded, stamped);
                let reply = kv.apply(stamped.command, stamped.now_ms);
                assert_eq!(reply, replica.apply(decoded.command, decoded.now_ms));
            }
            Ok(Command::Read(query)) => {
                assert_eq!(kv.query(&query, now_ms), replica.query(&query, now_ms));
            }
            Ok(Command::Local(_) | Command::Admin(_)) | Err(_) => {}
        }
    }
    assert_eq!(kv, replica);
    if kv.is_empty() {
        return; // building a store is the slow part
    }
    let snapshot = kv.encode_snapshot().expect("a store can be encoded");
    let restored = KvStore::from_snapshot(&snapshot).expect("and restored");
    assert_eq!(kv, restored);
});
