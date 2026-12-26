//! What arrives on the peer port, and snapshot data from a leader. Bytes that
//! decode must mean the same after a round trip.
#![no_main]

use std::fmt::Debug;

use ferrokv_server::kv::{KvStore, StampedCommand};
use ferrokv_server::peer::{Challenge, PeerFrame, SignedHello, Welcome, decode, encode};
use libfuzzer_sys::fuzz_target;

const MAX: usize = 1 << 20;

fuzz_target!(|input: (u8, &[u8])| {
    let (kind, data) = input;
    match kind % 6 {
        0 => {
            if let Ok(hello) = decode::<SignedHello>(data, MAX) {
                same(&hello, &decode(&encode(&hello, MAX).unwrap(), MAX).unwrap());
            }
        }
        1 => {
            if let Ok(frame) = decode::<PeerFrame>(data, MAX) {
                let _ = frame.payload_len();
                // Varints can be written longer than needed, never shorter.
                let bytes = encode(&frame, MAX).expect("no larger than the input");
                same(&frame, &decode(&bytes, MAX).unwrap());
            }
        }
        2 => {
            if let Ok(command) = StampedCommand::decode(data) {
                let mut kv = KvStore::new();
                kv.apply(command.command, command.now_ms);
            }
        }
        3 => {
            if let Ok(challenge) = decode::<Challenge>(data, MAX) {
                same(
                    &challenge,
                    &decode(&encode(&challenge, MAX).unwrap(), MAX).unwrap(),
                );
            }
        }
        4 => {
            if let Ok(welcome) = decode::<Welcome>(data, MAX) {
                same(
                    &welcome,
                    &decode(&encode(&welcome, MAX).unwrap(), MAX).unwrap(),
                );
            }
        }
        _ => {
            if let Ok(kv) = KvStore::from_snapshot(data) {
                let bytes = kv.encode_snapshot().expect("a store can be encoded");
                same(&kv, &KvStore::from_snapshot(&bytes).unwrap());
            }
        }
    }
});

fn same<T: PartialEq + Debug>(before: &T, after: &T) {
    assert_eq!(before, after, "changed by a round trip");
}
