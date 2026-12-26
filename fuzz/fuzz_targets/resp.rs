//! The client-side RESP parser: how the bytes are split over reads must not
//! matter, and a parsed frame must survive encoding.
#![no_main]

use bytes::BytesMut;
use ferrokv_server::resp::{Frame, Limits, Parser, Protocol, RespError, encode_as};
use libfuzzer_sys::fuzz_target;

/// Small, so that the fuzzer reaches every limit.
const LIMITS: Limits = Limits {
    max_bulk_len: 256,
    max_array_len: 32,
    max_depth: 4,
    max_line_len: 64,
    max_frame_len: 1024,
};

/// Feeds `chunks` to one parser. Returns the frames, and the error that ended
/// the input, if any.
fn parse<'a>(chunks: impl Iterator<Item = &'a [u8]>) -> (Vec<Frame>, Option<RespError>) {
    let mut parser = Parser::new(LIMITS);
    let mut buf = BytesMut::new();
    let mut frames = Vec::new();
    for chunk in chunks {
        buf.extend_from_slice(chunk);
        loop {
            match parser.advance(&buf) {
                Ok((used, frame)) => {
                    let _ = buf.split_to(used);
                    match frame {
                        Some(frame) => frames.push(frame),
                        None => break,
                    }
                }
                Err(error) => return (frames, Some(error)),
            }
        }
    }
    (frames, None)
}

/// NaN is not equal to itself, so frames are compared by their encoding.
fn encoded(frames: &[Frame]) -> BytesMut {
    let mut out = BytesMut::new();
    for frame in frames {
        encode_as(frame, Protocol::Resp3, &mut out);
    }
    out
}

fuzz_target!(|input: (u8, &[u8])| {
    let (size, data) = input;
    let (frames, error) = parse(std::iter::once(data));
    let (split, split_error) = parse(data.chunks(usize::from(size) + 1));
    assert_eq!(encoded(&frames), encoded(&split));
    assert_eq!(error, split_error);

    for frame in &frames {
        let bytes = encoded(std::slice::from_ref(frame));
        // The canonical encoding can be longer than what was read, so it is
        // read back without the small limits.
        let (used, back) = Parser::new(Limits::default())
            .advance(&bytes)
            .expect("an encoded frame is valid");
        assert_eq!(used, bytes.len());
        assert_eq!(encoded(back.as_slice()), bytes);
    }
});
