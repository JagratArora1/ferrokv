//! What to send: a seeded stream of GETs and SETs, and what counts as a
//! successful reply to each.

use bytes::{Bytes, BytesMut};
use ferrokv_server::resp::{Frame, encode};
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::args::Config;

/// The kind of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Get,
    Set,
}

/// How a reply to a request is counted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reply {
    /// Success; `miss` for a GET of an absent key.
    Success { miss: bool },
    /// An error reply, by its first word (`ERR`, `MOVED`, `TRYAGAIN`).
    ServerError(String),
    /// Valid RESP that is not an answer to this kind of request.
    Unexpected,
}

impl Kind {
    /// Judges `reply`.
    pub(crate) fn judge(self, reply: &Frame) -> Reply {
        match (self, reply) {
            (_, Frame::Error(message)) => Reply::ServerError(error_code(message)),
            (Kind::Get, Frame::Bulk(_)) => Reply::Success { miss: false },
            (Kind::Get, Frame::Null) => Reply::Success { miss: true },
            (Kind::Set, Frame::Simple(text)) if text == "OK" => Reply::Success { miss: false },
            _ => Reply::Unexpected,
        }
    }
}

/// The error's first word if it looks like a code, so that error counts have a
/// bounded number of short labels.
fn error_code(message: &str) -> String {
    let word = message.split(' ').next().unwrap_or_default();
    let is_code = (1..=20).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_uppercase());
    if is_code { word } else { "other" }.to_owned()
}

/// One connection's request stream. The same seed and connection number give
/// the same requests in the same order.
#[derive(Debug)]
pub(crate) struct Workload {
    rng: ChaCha8Rng,
    read_ratio: f64,
    keys: u64,
    value: Bytes,
}

impl Workload {
    pub(crate) fn new(config: &Config, connection: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(config.seed);
        rng.set_stream(connection);
        let value = (0..config.value_size)
            .map(|_| rng.random_range(b'a'..=b'z'))
            .collect::<Vec<u8>>()
            .into();
        Self {
            rng,
            read_ratio: config.read_ratio,
            keys: config.keys,
            value,
        }
    }

    /// Appends the next request to `out`.
    pub(crate) fn next(&mut self, out: &mut BytesMut) -> Kind {
        let kind = if self.rng.random_bool(self.read_ratio) {
            Kind::Get
        } else {
            Kind::Set
        };
        let key = self.rng.random_range(0..self.keys);
        match kind {
            Kind::Get => encode(&Frame::command([GET, key_name(key)]), out),
            Kind::Set => self.set(key, out),
        }
        kind
    }

    /// Appends a SET of key number `key` to `out`.
    pub(crate) fn set(&self, key: u64, out: &mut BytesMut) {
        encode(
            &Frame::command([SET, key_name(key), self.value.clone()]),
            out,
        );
    }
}

const GET: Bytes = Bytes::from_static(b"GET");
const SET: Bytes = Bytes::from_static(b"SET");

fn key_name(key: u64) -> Bytes {
    format!("key:{key:012}").into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::config;

    #[test]
    fn requests_depend_only_on_seed_and_connection() {
        let stream = |seed, connection| {
            let mut config = config(vec![]);
            config.seed = seed;
            let mut workload = Workload::new(&config, connection);
            let mut out = BytesMut::new();
            for _ in 0..50 {
                workload.next(&mut out);
            }
            out
        };
        assert_eq!(stream(1, 0), stream(1, 0));
        assert_ne!(stream(1, 0), stream(1, 1));
        assert_ne!(stream(1, 0), stream(2, 0));
    }

    #[test]
    fn only_a_proper_answer_is_a_success() {
        let ok = Frame::Simple("OK".into());
        let bulk = Frame::Bulk("v".into());
        assert_eq!(Kind::Set.judge(&ok), Reply::Success { miss: false });
        assert_eq!(Kind::Get.judge(&bulk), Reply::Success { miss: false });
        assert_eq!(Kind::Get.judge(&Frame::Null), Reply::Success { miss: true });
        assert_eq!(Kind::Get.judge(&ok), Reply::Unexpected);
        assert_eq!(Kind::Set.judge(&bulk), Reply::Unexpected);
        assert_eq!(Kind::Set.judge(&Frame::Null), Reply::Unexpected);
        for (message, code) in [
            ("MOVED 1 127.0.0.1:1", "MOVED"),
            ("ERR no", "ERR"),
            ("something odd", "other"),
            ("", "other"),
        ] {
            assert_eq!(
                Kind::Get.judge(&Frame::Error(message.into())),
                Reply::ServerError(code.into())
            );
        }
    }
}
