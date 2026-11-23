//! RESP (REdis Serialization Protocol) frames: an incremental parser and an
//! encoder.
//!
//! The parser works on a byte slice and either returns a complete frame plus
//! the number of bytes it used, or `Ok(None)` when more bytes are needed. That
//! shape plugs straight into a `tokio_util::codec::Decoder` in M1. Every length
//! read off the wire is checked against [`Limits`] before any allocation, so a
//! client cannot make the server reserve memory by announcing a huge frame.
//!
//! Supported today: the RESP2 types (simple string, error, integer, bulk
//! string, array, and the `$-1` / `*-1` nulls). Inline commands and the RESP3
//! types negotiated by `HELLO 3` are M1 tasks. Protocol reference:
//! <https://redis.io/docs/latest/develop/reference/protocol-spec/>.

use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;

/// One RESP value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR message\r\n`
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$5\r\nhello\r\n`
    Bulk(Bytes),
    /// `$-1\r\n` (the RESP2 null bulk string; `*-1\r\n` also parses to this).
    Null,
    /// `*2\r\n...` with each element encoded in turn.
    Array(Vec<Frame>),
}

impl Frame {
    /// Builds an array of bulk strings, the shape every client command uses.
    #[must_use]
    pub fn command<I, A>(args: I) -> Frame
    where
        I: IntoIterator<Item = A>,
        A: Into<Bytes>,
    {
        Frame::Array(args.into_iter().map(|a| Frame::Bulk(a.into())).collect())
    }

    /// If this frame is a client command (a non-empty array of bulk strings),
    /// returns its arguments, name first.
    #[must_use]
    pub fn command_args(&self) -> Option<Vec<&[u8]>> {
        let Frame::Array(items) = self else {
            return None;
        };
        if items.is_empty() {
            return None;
        }
        items
            .iter()
            .map(|item| match item {
                Frame::Bulk(b) => Some(b.as_ref()),
                _ => None,
            })
            .collect()
    }
}

/// Size limits applied while parsing untrusted input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest bulk string accepted, in bytes.
    pub max_bulk_len: usize,
    /// Largest number of elements accepted in one array.
    pub max_array_len: usize,
    /// Deepest nesting of arrays accepted.
    pub max_depth: usize,
    /// Longest simple string, error or integer line, in bytes.
    pub max_line_len: usize,
}

impl Default for Limits {
    /// Defaults sized for a key-value store, smaller than Redis's 512 MB bulk
    /// limit. See docs/DECISIONS.md.
    fn default() -> Self {
        Self {
            max_bulk_len: 64 * 1024 * 1024,
            max_array_len: 1024 * 1024,
            max_depth: 8,
            max_line_len: 64 * 1024,
        }
    }
}

/// The input is not valid RESP, or breaks a [`Limits`] bound. The connection
/// should reply with an error and close, as Redis does on protocol errors.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RespError {
    /// The first byte is not a known RESP type marker.
    #[error("unknown RESP type byte 0x{0:02x}")]
    UnknownType(u8),
    /// A length or integer field is not a valid number.
    #[error("invalid number in RESP header")]
    InvalidNumber,
    /// A negative length other than -1.
    #[error("invalid RESP length {0}")]
    InvalidLength(i64),
    /// A bulk string is not followed by `\r\n`.
    #[error("bulk string not terminated by CRLF")]
    MissingCrlf,
    /// A simple string or error is not valid UTF-8.
    #[error("RESP line is not valid UTF-8")]
    InvalidUtf8,
    /// A bulk string is longer than [`Limits::max_bulk_len`].
    #[error("bulk string of {0} bytes exceeds the limit")]
    BulkTooLarge(i64),
    /// An array has more elements than [`Limits::max_array_len`].
    #[error("array of {0} elements exceeds the limit")]
    ArrayTooLarge(i64),
    /// Arrays nest deeper than [`Limits::max_depth`].
    #[error("arrays nested too deeply")]
    TooDeep,
    /// A line has no `\r\n` within [`Limits::max_line_len`] bytes.
    #[error("RESP line exceeds the limit")]
    LineTooLong,
}

/// Parses one frame from the start of `buf`.
///
/// Returns `Ok(Some((frame, consumed)))` for a complete frame, `Ok(None)` if
/// `buf` holds only part of a frame, or an error for malformed input.
///
/// # Errors
///
/// Returns a [`RespError`] if the bytes are not valid RESP or exceed `limits`.
pub fn parse(buf: &[u8], limits: &Limits) -> Result<Option<(Frame, usize)>, RespError> {
    let mut cursor = Cursor { buf, pos: 0 };
    Ok(parse_frame(&mut cursor, limits, 0)?.map(|frame| (frame, cursor.pos)))
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    /// Reads up to the next `\r\n` and moves past it. `Ok(None)` if no full
    /// line is buffered yet.
    fn line(&mut self, limits: &Limits) -> Result<Option<&'a [u8]>, RespError> {
        let rest = &self.buf[self.pos..];
        match rest.windows(2).position(|w| w == b"\r\n") {
            Some(end) if end > limits.max_line_len => Err(RespError::LineTooLong),
            Some(end) => {
                self.pos += end + 2;
                Ok(Some(&rest[..end]))
            }
            None if rest.len() > limits.max_line_len + 1 => Err(RespError::LineTooLong),
            None => Ok(None),
        }
    }

    fn number(&mut self, limits: &Limits) -> Result<Option<i64>, RespError> {
        let Some(line) = self.line(limits)? else {
            return Ok(None);
        };
        let text = std::str::from_utf8(line).map_err(|_| RespError::InvalidNumber)?;
        text.parse::<i64>()
            .map(Some)
            .map_err(|_| RespError::InvalidNumber)
    }
}

fn parse_frame(
    c: &mut Cursor<'_>,
    limits: &Limits,
    depth: usize,
) -> Result<Option<Frame>, RespError> {
    let Some(&tag) = c.buf.get(c.pos) else {
        return Ok(None);
    };
    c.pos += 1;
    match tag {
        b'+' | b'-' => {
            let Some(line) = c.line(limits)? else {
                return Ok(None);
            };
            let text = std::str::from_utf8(line)
                .map_err(|_| RespError::InvalidUtf8)?
                .to_owned();
            Ok(Some(if tag == b'+' {
                Frame::Simple(text)
            } else {
                Frame::Error(text)
            }))
        }
        b':' => Ok(c.number(limits)?.map(Frame::Integer)),
        b'$' => {
            let Some(len) = c.number(limits)? else {
                return Ok(None);
            };
            if len == -1 {
                return Ok(Some(Frame::Null));
            }
            let announced = len;
            let len = checked_len(len, limits.max_bulk_len, RespError::BulkTooLarge)?;
            let needed = len
                .checked_add(2)
                .ok_or(RespError::BulkTooLarge(announced))?;
            let rest = &c.buf[c.pos..];
            if rest.len() < needed {
                return Ok(None);
            }
            if &rest[len..len + 2] != b"\r\n" {
                return Err(RespError::MissingCrlf);
            }
            let data = Bytes::copy_from_slice(&rest[..len]);
            c.pos += len + 2;
            Ok(Some(Frame::Bulk(data)))
        }
        b'*' => {
            let Some(len) = c.number(limits)? else {
                return Ok(None);
            };
            if len == -1 {
                return Ok(Some(Frame::Null));
            }
            let len = checked_len(len, limits.max_array_len, RespError::ArrayTooLarge)?;
            if depth >= limits.max_depth {
                return Err(RespError::TooDeep);
            }
            // Cap the up-front reservation: the announced length is untrusted.
            let mut items = Vec::with_capacity(len.min(64));
            for _ in 0..len {
                match parse_frame(c, limits, depth + 1)? {
                    Some(item) => items.push(item),
                    None => return Ok(None),
                }
            }
            Ok(Some(Frame::Array(items)))
        }
        other => Err(RespError::UnknownType(other)),
    }
}

fn checked_len(len: i64, max: usize, too_large: fn(i64) -> RespError) -> Result<usize, RespError> {
    let as_usize = usize::try_from(len).map_err(|_| RespError::InvalidLength(len))?;
    if as_usize > max {
        return Err(too_large(len));
    }
    Ok(as_usize)
}

/// Appends the RESP encoding of `frame` to `out`.
///
/// Simple strings and errors cannot contain `\r` or `\n` on the wire; any such
/// bytes are replaced with spaces rather than corrupting the stream.
pub fn encode(frame: &Frame, out: &mut BytesMut) {
    match frame {
        Frame::Simple(s) => encode_line(b'+', s, out),
        Frame::Error(s) => encode_line(b'-', s, out),
        Frame::Integer(n) => {
            out.put_u8(b':');
            out.put_slice(n.to_string().as_bytes());
            out.put_slice(b"\r\n");
        }
        Frame::Bulk(data) => {
            out.put_u8(b'$');
            out.put_slice(data.len().to_string().as_bytes());
            out.put_slice(b"\r\n");
            out.put_slice(data);
            out.put_slice(b"\r\n");
        }
        Frame::Null => out.put_slice(b"$-1\r\n"),
        Frame::Array(items) => {
            out.put_u8(b'*');
            out.put_slice(items.len().to_string().as_bytes());
            out.put_slice(b"\r\n");
            for item in items {
                encode(item, out);
            }
        }
    }
}

fn encode_line(tag: u8, text: &str, out: &mut BytesMut) {
    out.put_u8(tag);
    for b in text.bytes() {
        out.put_u8(if b == b'\r' || b == b'\n' { b' ' } else { b });
    }
    out.put_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn parse_all(input: &[u8]) -> Result<Option<(Frame, usize)>, RespError> {
        parse(input, &Limits::default())
    }

    fn to_bytes(frame: &Frame) -> BytesMut {
        let mut out = BytesMut::new();
        encode(frame, &mut out);
        out
    }

    #[test]
    fn parses_ping_command() {
        let input = b"*1\r\n$4\r\nPING\r\n";
        let (frame, used) = parse_all(input).unwrap().unwrap();
        assert_eq!(used, input.len());
        assert_eq!(frame, Frame::command(["PING"]));
        assert_eq!(frame.command_args(), Some(vec![&b"PING"[..]]));
    }

    #[test]
    fn parses_set_command_with_options() {
        let input = b"*5\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$2\r\nEX\r\n$2\r\n10\r\n";
        let (frame, used) = parse_all(input).unwrap().unwrap();
        assert_eq!(used, input.len());
        let args = frame.command_args().unwrap();
        assert_eq!(args, [&b"SET"[..], b"key", b"value", b"EX", b"10"]);
    }

    #[test]
    fn bulk_strings_are_binary_safe() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\n\r\n\x00\xff\r\n";
        let (frame, _) = parse_all(input).unwrap().unwrap();
        assert_eq!(frame.command_args().unwrap()[2], b"\r\n\x00\xff");
    }

    #[test]
    fn reports_incomplete_input_as_none() {
        let input = b"*2\r\n$3\r\nGET\r\n$3\r\nke";
        assert_eq!(parse_all(input), Ok(None));
        assert_eq!(parse_all(b""), Ok(None));
        assert_eq!(parse_all(b"+OK\r"), Ok(None));
    }

    #[test]
    fn leaves_pipelined_bytes_for_the_next_call() {
        let input = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (_, used) = parse_all(input).unwrap().unwrap();
        assert_eq!(used, input.len() / 2);
        let (second, used2) = parse_all(&input[used..]).unwrap().unwrap();
        assert_eq!(second, Frame::command(["PING"]));
        assert_eq!(used + used2, input.len());
    }

    #[test]
    fn parses_reply_types() {
        assert_eq!(
            parse_all(b"+PONG\r\n").unwrap().unwrap().0,
            Frame::Simple("PONG".into())
        );
        assert_eq!(
            parse_all(b"-ERR nope\r\n").unwrap().unwrap().0,
            Frame::Error("ERR nope".into())
        );
        assert_eq!(
            parse_all(b":-7\r\n").unwrap().unwrap().0,
            Frame::Integer(-7)
        );
        assert_eq!(parse_all(b"$-1\r\n").unwrap().unwrap().0, Frame::Null);
        assert_eq!(parse_all(b"*-1\r\n").unwrap().unwrap().0, Frame::Null);
        assert_eq!(
            parse_all(b"*0\r\n").unwrap().unwrap().0,
            Frame::Array(vec![])
        );
    }

    #[test]
    fn rejects_malformed_input() {
        assert_eq!(parse_all(b"!oops\r\n"), Err(RespError::UnknownType(b'!')));
        assert_eq!(parse_all(b":abc\r\n"), Err(RespError::InvalidNumber));
        assert_eq!(parse_all(b"$-2\r\n"), Err(RespError::InvalidLength(-2)));
        assert_eq!(parse_all(b"$3\r\nabcXY"), Err(RespError::MissingCrlf));
        assert_eq!(parse_all(b"+\xff\r\n"), Err(RespError::InvalidUtf8));
    }

    #[test]
    fn enforces_limits_before_allocating() {
        let limits = Limits {
            max_bulk_len: 4,
            max_array_len: 2,
            max_depth: 1,
            max_line_len: 8,
        };
        assert_eq!(parse(b"$5\r\n", &limits), Err(RespError::BulkTooLarge(5)));
        assert_eq!(parse(b"*3\r\n", &limits), Err(RespError::ArrayTooLarge(3)));
        assert_eq!(parse(b"*1\r\n*1\r\n", &limits), Err(RespError::TooDeep));
        assert_eq!(parse(b"+0123456789", &limits), Err(RespError::LineTooLong));
        // A huge announced length is rejected, not reserved.
        assert_eq!(
            parse_all(b"$9223372036854775807\r\n"),
            Err(RespError::BulkTooLarge(i64::MAX))
        );
    }

    #[test]
    fn command_args_requires_an_array_of_bulk_strings() {
        assert_eq!(Frame::Simple("PING".into()).command_args(), None);
        assert_eq!(Frame::Array(vec![]).command_args(), None);
        assert_eq!(Frame::Array(vec![Frame::Integer(1)]).command_args(), None);
    }

    #[test]
    fn encodes_replies() {
        assert_eq!(&to_bytes(&Frame::Simple("OK".into()))[..], b"+OK\r\n");
        assert_eq!(&to_bytes(&Frame::Integer(10))[..], b":10\r\n");
        assert_eq!(&to_bytes(&Frame::Null)[..], b"$-1\r\n");
        assert_eq!(
            &to_bytes(&Frame::Error("ERR a\r\nb".into()))[..],
            b"-ERR a  b\r\n"
        );
    }

    fn arb_line() -> impl Strategy<Value = String> {
        "[^\r\n]{0,16}"
    }

    fn arb_frame() -> impl Strategy<Value = Frame> {
        let leaf = prop_oneof![
            arb_line().prop_map(Frame::Simple),
            arb_line().prop_map(Frame::Error),
            any::<i64>().prop_map(Frame::Integer),
            proptest::collection::vec(any::<u8>(), 0..32).prop_map(|v| Frame::Bulk(v.into())),
            Just(Frame::Null),
        ];
        leaf.prop_recursive(3, 32, 6, |inner| {
            proptest::collection::vec(inner, 0..6).prop_map(Frame::Array)
        })
    }

    proptest! {
        #[test]
        fn parse_inverts_encode(frame in arb_frame()) {
            let bytes = to_bytes(&frame);
            prop_assert_eq!(parse_all(&bytes), Ok(Some((frame, bytes.len()))));
        }

        #[test]
        fn every_strict_prefix_is_incomplete(frame in arb_frame()) {
            let bytes = to_bytes(&frame);
            for cut in 0..bytes.len() {
                prop_assert_eq!(parse_all(&bytes[..cut]), Ok(None), "cut at {}", cut);
            }
        }

        #[test]
        fn arbitrary_bytes_never_panic(input in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = parse_all(&input);
        }
    }
}
