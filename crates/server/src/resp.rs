//! RESP (REdis Serialization Protocol) frames: an incremental parser and an
//! encoder.
//!
//! [`Parser`] consumes input as it arrives and remembers where it stopped, so
//! a large frame delivered in many small pieces costs linear time. [`parse`]
//! is the one-shot form for a complete buffer. Every length read off the wire
//! is checked against [`Limits`] before any allocation, so a peer cannot make
//! this process reserve memory by announcing a huge frame.
//!
//! Supported: the RESP2 types (simple string, error, integer, bulk string,
//! array, and the `$-1` / `*-1` nulls) and the RESP3 types ferrokv replies
//! with after `HELLO 3` (null `_`, map `%`, boolean `#`, double `,`). Client
//! *requests* follow a narrower grammar with inline commands; see
//! [`crate::codec::RequestCodec`]. Protocol reference:
//! <https://redis.io/docs/latest/develop/reference/protocol-spec/>.

use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;

/// The protocol version a connection speaks. Connections start in RESP2 and
/// switch with `HELLO`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Protocol {
    /// RESP2, the default.
    #[default]
    Resp2,
    /// RESP3, after `HELLO 3`.
    Resp3,
}

impl Protocol {
    /// The version number as `HELLO` reports it.
    #[must_use]
    pub fn number(self) -> i64 {
        match self {
            Protocol::Resp2 => 2,
            Protocol::Resp3 => 3,
        }
    }
}

/// One RESP value.
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR message\r\n`
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$5\r\nhello\r\n`
    Bulk(Bytes),
    /// `$-1\r\n` in RESP2 (`*-1\r\n` also parses to this), `_\r\n` in RESP3.
    Null,
    /// `*2\r\n...` with each element encoded in turn.
    Array(Vec<Frame>),
    /// `%1\r\n...` in RESP3; a flat array of keys and values in RESP2.
    Map(Vec<(Frame, Frame)>),
    /// `#t\r\n` in RESP3; the integers 1 and 0 in RESP2.
    Boolean(bool),
    /// `,1.5\r\n` in RESP3; a bulk string in RESP2.
    Double(f64),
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
    /// Largest whole frame accepted, in bytes. Without it, an array of many
    /// maximum-size bulk strings would be bounded only by their product.
    pub max_frame_len: usize,
}

impl Default for Limits {
    /// Defaults sized so that any accepted write, encoded as a log entry, fits
    /// in one peer frame ([`crate::peer::DEFAULT_MAX_PAYLOAD`]). Smaller than
    /// Redis's 512 MB bulk limit. See docs/DECISIONS.md.
    fn default() -> Self {
        Self {
            max_bulk_len: 8 * 1024 * 1024,
            max_array_len: 1024 * 1024,
            max_depth: 8,
            max_line_len: 64 * 1024,
            max_frame_len: 12 * 1024 * 1024,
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
    /// The frame as a whole is larger than [`Limits::max_frame_len`].
    #[error("RESP frame exceeds the size limit")]
    FrameTooLarge,
    /// A RESP3 boolean that is neither `t` nor `f`, a double that is not a
    /// number, or a null with a body.
    #[error("invalid RESP3 value")]
    InvalidValue,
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
    let (used, frame) = Parser::new(*limits).advance(buf)?;
    Ok(frame.map(|frame| (frame, used)))
}

/// Finds the first `\r\n` in `buf`, skipping the `scanned` bytes that earlier
/// calls already searched. On a miss it updates `scanned`; on a hit it resets
/// it for the next line.
pub(crate) fn find_crlf(buf: &[u8], scanned: &mut usize) -> Option<usize> {
    let from = (*scanned).min(buf.len());
    if let Some(at) = buf[from..].windows(2).position(|w| w == b"\r\n") {
        *scanned = 0;
        return Some(from + at);
    }
    // The last byte may be the `\r` of a terminator split across reads.
    *scanned = buf.len().saturating_sub(1);
    None
}

/// An array or map whose elements are still arriving.
#[derive(Debug)]
struct Partial {
    is_map: bool,
    remaining: usize,
    items: Vec<Frame>,
}

impl Partial {
    fn finish(self) -> Frame {
        if !self.is_map {
            return Frame::Array(self.items);
        }
        let mut pairs = Vec::with_capacity(self.items.len() / 2);
        let mut items = self.items.into_iter();
        while let (Some(key), Some(value)) = (items.next(), items.next()) {
            pairs.push((key, value));
        }
        Frame::Map(pairs)
    }
}

/// An incremental frame parser. It uses an explicit stack, not recursion.
#[derive(Debug)]
pub struct Parser {
    limits: Limits,
    /// Open arrays and maps, outermost first.
    stack: Vec<Partial>,
    /// A bulk string whose header was read but whose body was not.
    bulk: Option<usize>,
    /// Bytes of the current line already searched for its terminator.
    scanned: usize,
    /// Bytes of the current top-level frame consumed so far.
    frame_len: usize,
}

impl Parser {
    /// A parser positioned at the start of a frame.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            stack: Vec::new(),
            bulk: None,
            scanned: 0,
            frame_len: 0,
        }
    }

    /// Whether the parser is between frames, so end of input is clean here.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.stack.is_empty() && self.bulk.is_none()
    }

    /// Consumes as much of `buf` as possible, up to the end of one frame.
    ///
    /// Returns the number of bytes used, which the caller must drop from the
    /// front of its buffer before the next call, and the frame if it is now
    /// complete.
    ///
    /// # Errors
    ///
    /// Returns a [`RespError`] if the bytes are not valid RESP or exceed the
    /// limits. The parser must not be used after an error.
    pub fn advance(&mut self, buf: &[u8]) -> Result<(usize, Option<Frame>), RespError> {
        let mut pos = 0;
        loop {
            let start = pos;
            let step = self.step(buf, &mut pos)?;
            self.frame_len += pos - start;
            if self.frame_len > self.limits.max_frame_len {
                return Err(RespError::FrameTooLarge);
            }
            match step {
                Step::NeedMore => return Ok((pos, None)),
                Step::Header => {}
                Step::Value(value) => {
                    if let Some(frame) = self.complete(value) {
                        self.frame_len = 0;
                        return Ok((pos, Some(frame)));
                    }
                }
            }
        }
    }

    /// Adds a finished value to the innermost open aggregate, closing every
    /// aggregate it completes. Returns the frame if nothing is left open.
    fn complete(&mut self, mut value: Frame) -> Option<Frame> {
        while let Some(mut top) = self.stack.pop() {
            top.items.push(value);
            top.remaining -= 1;
            if top.remaining > 0 {
                self.stack.push(top);
                return None;
            }
            value = top.finish();
        }
        Some(value)
    }

    fn step(&mut self, buf: &[u8], pos: &mut usize) -> Result<Step, RespError> {
        let rest = &buf[*pos..];
        if let Some(len) = self.bulk {
            if rest.len() < len + 2 {
                return Ok(Step::NeedMore);
            }
            if &rest[len..len + 2] != b"\r\n" {
                return Err(RespError::MissingCrlf);
            }
            self.bulk = None;
            *pos += len + 2;
            return Ok(Step::Value(Frame::Bulk(Bytes::copy_from_slice(
                &rest[..len],
            ))));
        }
        let Some((&tag, body)) = rest.split_first() else {
            return Ok(Step::NeedMore);
        };
        if !b"+-:$*_%#,".contains(&tag) {
            return Err(RespError::UnknownType(tag));
        }
        let Some(end) = find_crlf(body, &mut self.scanned) else {
            if body.len() > self.limits.max_line_len + 1 {
                return Err(RespError::LineTooLong);
            }
            return Ok(Step::NeedMore);
        };
        if end > self.limits.max_line_len {
            return Err(RespError::LineTooLong);
        }
        let line = &body[..end];
        *pos += 1 + end + 2;
        self.line(tag, line)
    }

    /// Interprets one complete `<tag><line>\r\n`.
    fn line(&mut self, tag: u8, line: &[u8]) -> Result<Step, RespError> {
        let value = match tag {
            b'+' => Frame::Simple(text(line)?.to_owned()),
            b'-' => Frame::Error(text(line)?.to_owned()),
            b':' => Frame::Integer(number(line)?),
            b'_' if line.is_empty() => Frame::Null,
            b'#' if line == b"t" => Frame::Boolean(true),
            b'#' if line == b"f" => Frame::Boolean(false),
            b',' => Frame::Double(text(line)?.parse().map_err(|_| RespError::InvalidValue)?),
            b'$' => {
                let announced = number(line)?;
                if announced == -1 {
                    return Ok(Step::Value(Frame::Null));
                }
                let len =
                    checked_len(announced, self.limits.max_bulk_len, RespError::BulkTooLarge)?;
                if len > self.limits.max_frame_len.saturating_sub(self.frame_len) {
                    return Err(RespError::FrameTooLarge);
                }
                self.bulk = Some(len);
                return Ok(Step::Header);
            }
            b'*' | b'%' => {
                let announced = number(line)?;
                if announced == -1 && tag == b'*' {
                    return Ok(Step::Value(Frame::Null));
                }
                let is_map = tag == b'%';
                let max = self.limits.max_array_len / if is_map { 2 } else { 1 };
                let len = checked_len(announced, max, RespError::ArrayTooLarge)?;
                if self.stack.len() >= self.limits.max_depth {
                    return Err(RespError::TooDeep);
                }
                let remaining = if is_map { len * 2 } else { len };
                let partial = Partial {
                    is_map,
                    remaining,
                    // Cap the reservation: the announced length is untrusted.
                    items: Vec::with_capacity(remaining.min(64)),
                };
                if remaining == 0 {
                    return Ok(Step::Value(partial.finish()));
                }
                self.stack.push(partial);
                return Ok(Step::Header);
            }
            _ => return Err(RespError::InvalidValue),
        };
        Ok(Step::Value(value))
    }
}

/// What one step of [`Parser::advance`] produced.
enum Step {
    /// The buffer ends before the next token does.
    NeedMore,
    /// A bulk, array or map header; the contents follow.
    Header,
    /// A complete value.
    Value(Frame),
}

fn text(line: &[u8]) -> Result<&str, RespError> {
    std::str::from_utf8(line).map_err(|_| RespError::InvalidUtf8)
}

fn number(line: &[u8]) -> Result<i64, RespError> {
    std::str::from_utf8(line)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(RespError::InvalidNumber)
}

fn checked_len(len: i64, max: usize, too_large: fn(i64) -> RespError) -> Result<usize, RespError> {
    let as_usize = usize::try_from(len).map_err(|_| RespError::InvalidLength(len))?;
    if as_usize > max {
        return Err(too_large(len));
    }
    Ok(as_usize)
}

/// Appends the RESP2 encoding of `frame` to `out`. See [`encode_as`].
pub fn encode(frame: &Frame, out: &mut BytesMut) {
    encode_as(frame, Protocol::Resp2, out);
}

/// Appends the encoding of `frame` in the given protocol version to `out`.
/// RESP3-only types are downgraded for RESP2 the way Redis does it.
///
/// Simple strings and errors cannot contain `\r` or `\n` on the wire; any such
/// bytes are replaced with spaces rather than corrupting the stream.
pub fn encode_as(frame: &Frame, protocol: Protocol, out: &mut BytesMut) {
    let resp3 = protocol == Protocol::Resp3;
    match frame {
        Frame::Simple(s) => encode_line(b'+', s, out),
        Frame::Error(s) => encode_line(b'-', s, out),
        Frame::Integer(n) => encode_number(b':', *n, out),
        Frame::Bulk(data) => encode_bulk(data, out),
        Frame::Null if resp3 => out.put_slice(b"_\r\n"),
        Frame::Null => out.put_slice(b"$-1\r\n"),
        Frame::Array(items) => {
            encode_number(b'*', items.len(), out);
            for item in items {
                encode_as(item, protocol, out);
            }
        }
        Frame::Map(pairs) => {
            if resp3 {
                encode_number(b'%', pairs.len(), out);
            } else {
                encode_number(b'*', pairs.len() * 2, out);
            }
            for (key, value) in pairs {
                encode_as(key, protocol, out);
                encode_as(value, protocol, out);
            }
        }
        Frame::Boolean(b) if resp3 => out.put_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        Frame::Boolean(b) => encode_number(b':', u8::from(*b), out),
        Frame::Double(d) => {
            // `inf`, `-inf` and `nan` in lower case, as the RESP3 spec asks.
            let text = d.to_string().to_ascii_lowercase();
            if resp3 {
                encode_line(b',', &text, out);
            } else {
                encode_bulk(text.as_bytes(), out);
            }
        }
    }
}

/// An upper bound on the encoded size of `frame`, computed without encoding
/// it, so a reply can be checked against an output limit first.
#[must_use]
pub fn encoded_len_bound(frame: &Frame) -> usize {
    /// A type byte, up to 20 digits and sign, and two line ends.
    const HEADER: usize = 1 + 21 + 2 + 2;
    match frame {
        Frame::Simple(s) | Frame::Error(s) => HEADER + s.len(),
        Frame::Bulk(data) => HEADER + data.len(),
        Frame::Integer(_) | Frame::Null | Frame::Boolean(_) => HEADER,
        // The longest finite f64 prints as about 330 characters.
        Frame::Double(_) => HEADER + 400,
        Frame::Array(items) => items
            .iter()
            .map(encoded_len_bound)
            .fold(HEADER, usize::saturating_add),
        Frame::Map(pairs) => pairs
            .iter()
            .map(|(k, v)| encoded_len_bound(k).saturating_add(encoded_len_bound(v)))
            .fold(HEADER, usize::saturating_add),
    }
}

fn encode_number(tag: u8, n: impl std::fmt::Display, out: &mut BytesMut) {
    out.put_u8(tag);
    out.put_slice(n.to_string().as_bytes());
    out.put_slice(b"\r\n");
}

fn encode_bulk(data: &[u8], out: &mut BytesMut) {
    encode_number(b'$', data.len(), out);
    out.put_slice(data);
    out.put_slice(b"\r\n");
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
            max_frame_len: 16,
        };
        assert_eq!(parse(b"$5\r\n", &limits), Err(RespError::BulkTooLarge(5)));
        assert_eq!(parse(b"*3\r\n", &limits), Err(RespError::ArrayTooLarge(3)));
        assert_eq!(parse(b"*1\r\n*1\r\n", &limits), Err(RespError::TooDeep));
        assert_eq!(parse(b"+0123456789", &limits), Err(RespError::LineTooLong));
        assert_eq!(
            parse(b"*2\r\n$4\r\nabcd\r\n$4\r\n", &limits),
            Err(RespError::FrameTooLarge)
        );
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

    #[test]
    fn resp3_types_encode_natively_and_downgrade_for_resp2() {
        let cases: [(Frame, &[u8], &[u8]); 6] = [
            (Frame::Null, b"_\r\n", b"$-1\r\n"),
            (Frame::Boolean(true), b"#t\r\n", b":1\r\n"),
            (Frame::Boolean(false), b"#f\r\n", b":0\r\n"),
            (Frame::Double(1.5), b",1.5\r\n", b"$3\r\n1.5\r\n"),
            (
                Frame::Double(f64::NEG_INFINITY),
                b",-inf\r\n",
                b"$4\r\n-inf\r\n",
            ),
            (
                Frame::Map(vec![(Frame::Integer(1), Frame::Null)]),
                b"%1\r\n:1\r\n_\r\n",
                b"*2\r\n:1\r\n$-1\r\n",
            ),
        ];
        for (frame, resp3, resp2) in cases {
            let mut out = BytesMut::new();
            encode_as(&frame, Protocol::Resp3, &mut out);
            assert_eq!(&out[..], resp3);
            assert_eq!(parse_all(&out), Ok(Some((frame.clone(), out.len()))));
            assert_eq!(&to_bytes(&frame)[..], resp2);
        }
    }

    #[test]
    fn rejects_malformed_resp3() {
        for input in [&b"#x\r\n"[..], b"_1\r\n", b",one\r\n"] {
            assert_eq!(parse_all(input), Err(RespError::InvalidValue));
        }
        assert_eq!(parse_all(b"%-1\r\n"), Err(RespError::InvalidLength(-1)));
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

    fn arb_resp3_frame() -> impl Strategy<Value = Frame> {
        let leaf = prop_oneof![
            arb_line().prop_map(Frame::Simple),
            any::<bool>().prop_map(Frame::Boolean),
            (-1e9..1e9f64).prop_map(Frame::Double),
            Just(Frame::Null),
        ];
        leaf.prop_recursive(3, 32, 6, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Frame::Array),
                proptest::collection::vec((inner.clone(), inner), 0..4).prop_map(Frame::Map),
            ]
        })
    }

    proptest! {
        #[test]
        fn parse_inverts_encode(frame in arb_frame()) {
            let bytes = to_bytes(&frame);
            prop_assert_eq!(parse_all(&bytes), Ok(Some((frame, bytes.len()))));
        }

        #[test]
        fn parse_inverts_encode_in_resp3(frame in arb_resp3_frame()) {
            let mut bytes = BytesMut::new();
            encode_as(&frame, Protocol::Resp3, &mut bytes);
            prop_assert!(bytes.len() <= encoded_len_bound(&frame));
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
