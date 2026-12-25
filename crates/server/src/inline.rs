//! Inline commands: the space-separated form people type into telnet.
//!
//! The quoting rules follow Redis's `sdssplitargs`: double quotes with
//! backslash escapes (`\n`, `\r`, `\t`, `\b`, `\a`, `\xHH`), single quotes in
//! which only `\'` is an escape, and a closing quote must end the argument.

use bytes::Bytes;

/// The line has an unterminated quote, or text right after a closing quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnbalancedQuotes;

/// C's `isspace` in the default locale (`is_ascii_whitespace` lacks `\v`).
fn is_space(b: u8) -> bool {
    b.is_ascii_whitespace() || b == 0x0b
}

/// Splits one line (without its line end) into arguments. A blank line gives
/// no arguments.
pub(crate) fn split_args(line: &[u8]) -> Result<Vec<Bytes>, UnbalancedQuotes> {
    // Redis treats the line as a C string, so a NUL byte ends it.
    let end = line.iter().position(|&b| b == 0).unwrap_or(line.len());
    let line = &line[..end];
    let mut args = Vec::new();
    let mut pos = 0;
    loop {
        while line.get(pos).copied().is_some_and(is_space) {
            pos += 1;
        }
        if pos == line.len() {
            return Ok(args);
        }
        let mut arg = Vec::new();
        while let Some(&b) = line.get(pos) {
            match b {
                b' ' | b'\n' | b'\r' | b'\t' => break,
                b'"' | b'\'' => {
                    pos = quoted(line, pos + 1, b, &mut arg)?;
                    break;
                }
                _ => {
                    arg.push(b);
                    pos += 1;
                }
            }
        }
        args.push(arg.into());
    }
}

/// Reads a quoted section whose body starts at `pos` into `arg`. Returns the
/// position after the closing quote.
fn quoted(
    line: &[u8],
    mut pos: usize,
    quote: u8,
    arg: &mut Vec<u8>,
) -> Result<usize, UnbalancedQuotes> {
    loop {
        let b = *line.get(pos).ok_or(UnbalancedQuotes)?;
        let next = line.get(pos + 1).copied();
        if b == quote {
            return match next {
                Some(after) if !is_space(after) => Err(UnbalancedQuotes),
                _ => Ok(pos + 1),
            };
        }
        match (b, next) {
            (b'\\', Some(b'\'')) if quote == b'\'' => {
                arg.push(b'\'');
                pos += 2;
            }
            (b'\\', Some(escaped)) if quote == b'"' => {
                if let (b'x', Some(byte)) = (escaped, hex_byte(line, pos + 2)) {
                    arg.push(byte);
                    pos += 4;
                } else {
                    arg.push(match escaped {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    });
                    pos += 2;
                }
            }
            _ => {
                arg.push(b);
                pos += 1;
            }
        }
    }
}

fn hex_byte(line: &[u8], pos: usize) -> Option<u8> {
    let digit = |at: usize| char::from(*line.get(at)?).to_digit(16);
    u8::try_from(digit(pos)? * 16 + digit(pos + 1)?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_and_unquotes_like_redis() {
        let cases: [(&[u8], &[&[u8]]); 10] = [
            (b"", &[]),
            (b"  \t ", &[]),
            (b"PING", &[b"PING"]),
            (b"  SET  k\tv ", &[b"SET", b"k", b"v"]),
            (br#"SET k "a b""#, &[b"SET", b"k", b"a b"]),
            (br#""\x41\n\r\t\b\a\q\"""#, &[b"A\n\r\t\x08\x07q\""]),
            (br#""\xZZ""#, &[b"xZZ"]),
            (br"'a\'b\n'", &[br"a'b\n"]),
            (br#"ECHO """#, &[b"ECHO", b""]),
            (b"PING\0junk", &[b"PING"]),
        ];
        for (line, expected) in cases {
            let args = split_args(line).unwrap();
            assert_eq!(args, expected, "line {:?}", line.escape_ascii().to_string());
        }
    }

    #[test]
    fn rejects_unbalanced_quotes() {
        for line in [
            &b"\"abc"[..],
            b"'abc",
            br#""abc"def"#,
            b"'abc'def",
            br#""abc\"#,
            br"'abc\'",
        ] {
            assert_eq!(split_args(line), Err(UnbalancedQuotes));
        }
    }
}
