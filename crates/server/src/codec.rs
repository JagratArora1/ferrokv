//! `tokio_util` codecs for both ends of a RESP connection.
//!
//! - [`RequestCodec`] is the server's end. It decodes client requests (arrays
//!   of bulk strings, or inline commands) straight into argument lists and
//!   encodes replies in the connection's protocol version. Its errors carry
//!   the text Redis uses for the same mistake.
//! - [`RespCodec`] is the client's end: any frame in, any frame out. The load
//!   generator, the chaos harness and tests use it.
//!
//! Both consume input as it arrives and keep their position between calls, so
//! a large request delivered in small pieces costs linear time.

use std::io;

use bytes::{Buf, Bytes, BytesMut};
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

use crate::inline::split_args;
use crate::number::parse_i64;
use crate::resp::{self, Frame, Limits, Parser, Protocol, RespError, find_crlf};

/// After a request larger than this, the read buffer is replaced so an idle
/// connection does not keep the memory.
const LARGE_REQUEST: usize = 1024 * 1024;

/// A request that breaks the protocol. `Display` gives the text that follows
/// `-ERR ` in the reply; the connection closes after sending it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProtocolError {
    /// The request's array header is not a number, or is over the limit.
    #[error("Protocol error: invalid multibulk length")]
    InvalidMultibulkLength,
    /// An argument's length is not a number, is negative, or is over the limit.
    #[error("Protocol error: invalid bulk length")]
    InvalidBulkLength,
    /// An argument does not start with `$`.
    #[error("Protocol error: expected '$', got '{}'", char::from(*.0))]
    ExpectedBulk(u8),
    /// An inline command has no line end within the limit.
    #[error("Protocol error: too big inline request")]
    InlineTooBig,
    /// The array header has no line end within the limit.
    #[error("Protocol error: too big mbulk count string")]
    MultibulkCountTooBig,
    /// An argument's length has no line end within the limit.
    #[error("Protocol error: too big bulk count string")]
    BulkCountTooBig,
    /// An inline command has unbalanced quotes.
    #[error("Protocol error: unbalanced quotes in request")]
    UnbalancedQuotes,
    /// An argument is not followed by `\r\n`. (Redis does not check this.)
    #[error("Protocol error: expected CRLF after bulk string")]
    MissingCrlf,
    /// The arguments together exceed [`Limits::max_frame_len`]. (Redis closes
    /// the connection without a reply in this case.)
    #[error("Protocol error: request too large")]
    RequestTooLarge,
}

/// Why a codec stopped.
#[derive(Debug, Error)]
pub enum CodecError {
    /// The socket failed, or closed in the middle of a frame.
    #[error("connection: {0}")]
    Io(#[from] io::Error),
    /// The client sent a malformed request ([`RequestCodec`]).
    #[error("{0}")]
    Protocol(#[from] ProtocolError),
    /// The peer sent a malformed frame ([`RespCodec`]).
    #[error("{0}")]
    Resp(#[from] RespError),
}

/// The server's codec: argument lists in, reply frames out.
#[derive(Debug)]
pub struct RequestCodec {
    limits: Limits,
    protocol: Protocol,
    /// Arguments still to come in the current array; 0 between requests.
    remaining: usize,
    args: Vec<Bytes>,
    /// Length of the argument whose header was read but whose body was not.
    bulk: Option<usize>,
    /// Bytes of the current line already searched for its end.
    scanned: usize,
    /// Argument bytes announced so far in the current request.
    request_len: usize,
}

impl RequestCodec {
    /// A codec for a new connection, speaking RESP2.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            protocol: Protocol::Resp2,
            remaining: 0,
            args: Vec::new(),
            bulk: None,
            scanned: 0,
            request_len: 0,
        }
    }

    /// The version replies are encoded in.
    #[must_use]
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    /// Switches the version of all later replies (`HELLO`).
    pub fn set_protocol(&mut self, protocol: Protocol) {
        self.protocol = protocol;
    }

    /// Reads a `<tag><number>\r\n` header, leaving `src` untouched if it is
    /// incomplete. The inner error is `None` if the number is malformed.
    fn header(
        &mut self,
        src: &mut BytesMut,
        too_long: ProtocolError,
    ) -> Result<Option<Option<i64>>, ProtocolError> {
        let line = find_crlf(src, &mut self.scanned);
        // Without a line end, the last byte may be the `\r` of one.
        if line.unwrap_or(src.len().saturating_sub(1)) > self.limits.max_line_len {
            return Err(too_long);
        }
        let Some(end) = line else {
            return Ok(None);
        };
        let number = parse_i64(&src[1..end]);
        src.advance(end + 2);
        Ok(Some(number))
    }

    /// Reads one inline command. An empty list means a blank line.
    fn inline(&mut self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        let from = self.scanned.min(src.len());
        let newline = src[from..].iter().position(|&b| b == b'\n');
        let end = newline.map(|at| from + at);
        if end.unwrap_or(src.len()) > self.limits.max_line_len {
            return Err(ProtocolError::InlineTooBig);
        }
        let Some(end) = end else {
            self.scanned = src.len();
            return Ok(None);
        };
        self.scanned = 0;
        let line = src[..end].strip_suffix(b"\r").unwrap_or(&src[..end]);
        let args = split_args(line).map_err(|_| ProtocolError::UnbalancedQuotes)?;
        src.advance(end + 1);
        Ok(Some(args))
    }

    fn next_request(&mut self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        loop {
            let Some(&first) = src.first() else {
                return Ok(None);
            };
            if let Some(len) = self.bulk {
                if src.len() < len + 2 {
                    return Ok(None);
                }
                if &src[len..len + 2] != b"\r\n" {
                    return Err(ProtocolError::MissingCrlf);
                }
                // Copy instead of sharing `src`: a stored key or value would
                // otherwise keep the whole read buffer alive.
                self.args.push(Bytes::copy_from_slice(&src[..len]));
                src.advance(len + 2);
                self.bulk = None;
                self.remaining -= 1;
                if self.remaining == 0 {
                    return Ok(Some(std::mem::take(&mut self.args)));
                }
            } else if self.remaining > 0 {
                if first != b'$' {
                    return Err(ProtocolError::ExpectedBulk(first));
                }
                let Some(len) = self.header(src, ProtocolError::BulkCountTooBig)? else {
                    return Ok(None);
                };
                let len = len
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|&n| n <= self.limits.max_bulk_len)
                    .ok_or(ProtocolError::InvalidBulkLength)?;
                self.request_len += len;
                if self.request_len > self.limits.max_frame_len {
                    return Err(ProtocolError::RequestTooLarge);
                }
                self.bulk = Some(len);
            } else if first == b'*' {
                let Some(len) = self.header(src, ProtocolError::MultibulkCountTooBig)? else {
                    return Ok(None);
                };
                let len = len.ok_or(ProtocolError::InvalidMultibulkLength)?;
                // Redis ignores empty and null arrays without a reply.
                let len = usize::try_from(len).unwrap_or(0);
                if len > self.limits.max_array_len {
                    return Err(ProtocolError::InvalidMultibulkLength);
                }
                self.remaining = len;
                self.request_len = 0;
                // Cap the reservation: the announced length is untrusted.
                self.args = Vec::with_capacity(len.min(64));
            } else {
                match self.inline(src)? {
                    Some(args) if args.is_empty() => {}
                    done => return Ok(done),
                }
            }
        }
    }
}

impl Decoder for RequestCodec {
    type Item = Vec<Bytes>;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, CodecError> {
        let request = self.next_request(src)?;
        if request.is_some() && self.request_len > LARGE_REQUEST {
            self.request_len = 0;
            if src.len() < LARGE_REQUEST {
                *src = BytesMut::from(&src[..]);
            }
        }
        Ok(request)
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, CodecError> {
        // A client that hangs up mid-request gets no reply, so the partial
        // request is dropped without an error.
        let request = self.decode(src)?;
        if request.is_none() {
            src.clear();
        }
        Ok(request)
    }
}

impl Encoder<Frame> for RequestCodec {
    type Error = CodecError;

    fn encode(&mut self, frame: Frame, out: &mut BytesMut) -> Result<(), CodecError> {
        resp::encode_as(&frame, self.protocol, out);
        Ok(())
    }
}

/// The client's codec: frames in both directions. Requests are plain arrays of
/// bulk strings ([`Frame::command`]), which are the same in RESP2 and RESP3.
#[derive(Debug)]
pub struct RespCodec {
    parser: Parser,
}

impl RespCodec {
    /// A codec that applies `limits` to incoming frames.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            parser: Parser::new(limits),
        }
    }
}

impl Default for RespCodec {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}

impl Decoder for RespCodec {
    type Item = Frame;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, CodecError> {
        let (used, frame) = self.parser.advance(src)?;
        src.advance(used);
        Ok(frame)
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, CodecError> {
        let frame = self.decode(src)?;
        if frame.is_none() && !(src.is_empty() && self.parser.is_idle()) {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(frame)
    }
}

impl Encoder<Frame> for RespCodec {
    type Error = CodecError;

    fn encode(&mut self, frame: Frame, out: &mut BytesMut) -> Result<(), CodecError> {
        resp::encode(&frame, out);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    use super::*;

    type Outcome = (Vec<Vec<Bytes>>, Option<String>);

    /// Feeds `chunks` to a fresh codec; returns every request and the error
    /// that ended the stream, if any.
    fn decode_chunks<'a>(chunks: impl IntoIterator<Item = &'a [u8]>, limits: Limits) -> Outcome {
        let mut codec = RequestCodec::new(limits);
        let mut src = BytesMut::new();
        let mut requests = Vec::new();
        for chunk in chunks {
            src.extend_from_slice(chunk);
            loop {
                match codec.decode(&mut src) {
                    Ok(Some(args)) => requests.push(args),
                    Ok(None) => break,
                    Err(error) => return (requests, Some(error.to_string())),
                }
            }
        }
        (requests, None)
    }

    fn decode_all(input: &[u8]) -> Outcome {
        decode_chunks([input], Limits::default())
    }

    #[test]
    fn requests_survive_a_split_at_every_byte() {
        let input: &[u8] = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\n\r\n\x00\xff\r\n\
            PING\r\n\r\n*0\r\n*-1\r\nECHO \"a b\"\n*2\r\n$3\r\nGET\r\n$0\r\n\r\n";
        let expected: Vec<Vec<Bytes>> = [
            vec![&b"SET"[..], b"k", b"\r\n\x00\xff"],
            vec![b"PING"],
            vec![b"ECHO", b"a b"],
            vec![b"GET", b""],
        ]
        .into_iter()
        .map(|args| args.into_iter().map(Bytes::from_static).collect())
        .collect();
        assert_eq!(decode_all(input), (expected.clone(), None));
        for cut in 0..=input.len() {
            let (a, b) = input.split_at(cut);
            let got = decode_chunks([a, b], Limits::default());
            assert_eq!(got, (expected.clone(), None), "cut at {cut}");
        }
        let got = decode_chunks(input.chunks(1), Limits::default());
        assert_eq!(got, (expected, None));
    }

    #[test]
    fn replies_survive_a_split_at_every_byte() {
        let input = b"+OK\r\n%1\r\n$1\r\nk\r\n*2\r\n:1\r\n_\r\n$-1\r\n-ERR x\r\n";
        let decode = |chunks: &[&[u8]]| {
            let mut codec = RespCodec::default();
            let (mut src, mut frames) = (BytesMut::new(), Vec::new());
            for chunk in chunks {
                src.extend_from_slice(chunk);
                while let Some(frame) = codec.decode(&mut src).unwrap() {
                    frames.push(frame);
                }
            }
            assert!(codec.decode_eof(&mut src).unwrap().is_none());
            frames
        };
        let expected = decode(&[input]);
        assert_eq!(expected.len(), 4);
        for cut in 0..=input.len() {
            let (a, b) = input.split_at(cut);
            assert_eq!(decode(&[a, b]), expected, "cut at {cut}");
        }
    }

    #[test]
    fn a_reply_cut_off_by_eof_is_an_error() {
        for input in [&b"$3\r\nab"[..], b"*1\r\n", b"+O"] {
            let mut codec = RespCodec::default();
            assert!(codec.decode_eof(&mut BytesMut::from(input)).is_err());
        }
    }

    #[test]
    fn protocol_errors_use_the_redis_text_at_every_split() {
        let cases: [(&[u8], &str); 8] = [
            (b"*x\r\n", "Protocol error: invalid multibulk length"),
            (b"*2000000\r\n", "Protocol error: invalid multibulk length"),
            (b"*1\r\n:1\r\n", "Protocol error: expected '$', got ':'"),
            (b"*1\r\n$-1\r\n", "Protocol error: invalid bulk length"),
            (b"*1\r\n$abc\r\n", "Protocol error: invalid bulk length"),
            (
                b"*1\r\n$67108865\r\n",
                "Protocol error: invalid bulk length",
            ),
            (
                b"SET \"k\r\n",
                "Protocol error: unbalanced quotes in request",
            ),
            (
                b"*1\r\n$1\r\nabc",
                "Protocol error: expected CRLF after bulk string",
            ),
        ];
        for (input, message) in cases {
            for cut in 0..=input.len() {
                let (a, b) = input.split_at(cut);
                let (requests, error) = decode_chunks([a, b], Limits::default());
                assert!(requests.is_empty());
                assert_eq!(error.as_deref(), Some(message), "cut at {cut}");
            }
        }
    }

    #[test]
    fn requests_before_an_error_are_still_delivered() {
        let (requests, error) = decode_all(b"PING\r\n*1\r\n+x\r\n");
        assert_eq!(requests, [[Bytes::from_static(b"PING")]]);
        assert!(error.is_some());
    }

    #[test]
    fn limits_apply_before_the_data_arrives() {
        let limits = Limits {
            max_bulk_len: 8,
            max_line_len: 16,
            max_frame_len: 12,
            ..Limits::default()
        };
        let long = [b'1'; 32];
        let mut count = b"*".to_vec();
        count.extend_from_slice(&long);
        let mut bulk = b"*1\r\n$".to_vec();
        bulk.extend_from_slice(&long);
        let cases: [(&[u8], &str); 4] = [
            (&long, "Protocol error: too big inline request"),
            (&count, "Protocol error: too big mbulk count string"),
            (&bulk, "Protocol error: too big bulk count string"),
            (
                b"*2\r\n$8\r\nabcdefgh\r\n$8\r\n",
                "Protocol error: request too large",
            ),
        ];
        for (input, message) in cases {
            let (_, error) = decode_chunks([input], limits);
            assert_eq!(error.as_deref(), Some(message));
        }
    }

    #[test]
    fn a_large_request_in_small_pieces_takes_linear_time() {
        // 200,000 arguments in 64-byte reads. Re-parsing from the start on
        // every read would need about 10^10 steps.
        let mut input = b"*200000\r\n".to_vec();
        for _ in 0..200_000 {
            input.extend_from_slice(b"$3\r\nabc\r\n");
        }
        let started = Instant::now();
        let (requests, error) = decode_chunks(input.chunks(64), Limits::default());
        assert_eq!((requests[0].len(), error), (200_000, None));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn a_large_request_does_not_pin_the_read_buffer() {
        let len = 4 * LARGE_REQUEST;
        let mut src = BytesMut::from(format!("*1\r\n${len}\r\n").as_bytes());
        src.resize(src.len() + len, b'x');
        src.extend_from_slice(b"\r\nPI");
        let mut codec = RequestCodec::new(Limits::default());
        assert_eq!(codec.decode(&mut src).unwrap().unwrap()[0].len(), len);
        assert_eq!(&src[..], b"PI");
        assert!(src.capacity() < LARGE_REQUEST);
    }

    proptest! {
        #[test]
        fn arbitrary_bytes_never_panic_and_splits_do_not_matter(
            input in proptest::collection::vec(
                prop_oneof![
                    3 => proptest::sample::select(&b"*$\r\n0123-\"' PING"[..]),
                    1 => any::<u8>(),
                ],
                0..96,
            ),
            chunk in 1usize..16,
        ) {
            let whole = decode_all(&input);
            prop_assert_eq!(decode_chunks(input.chunks(chunk), Limits::default()), whole);
        }

        #[test]
        fn encoded_commands_decode_to_their_arguments(
            args in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 0..24).prop_map(Bytes::from), 1..8),
            chunk in 1usize..16,
        ) {
            let mut wire = BytesMut::new();
            RespCodec::default().encode(Frame::command(args.clone()), &mut wire).unwrap();
            let got = decode_chunks(wire.chunks(chunk), Limits::default());
            prop_assert_eq!(got, (vec![args], None));
        }
    }
}
