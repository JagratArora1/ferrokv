use proptest::prelude::*;

use super::*;
use crate::inline::split_args;

/// Parses a command written as an inline line.
fn parse(line: &str) -> Result<Command, CommandError> {
    Command::parse(split_args(line.as_bytes()).unwrap())
}

fn error(line: &str) -> String {
    parse(line).unwrap_err().to_string()
}

fn stamp(line: &str, now_ms: u64) -> Result<KvCommand, CommandError> {
    match parse(line).unwrap() {
        Command::Write(request) => {
            let stamped = request.stamp(now_ms)?;
            assert_eq!(stamped.now_ms, now_ms);
            Ok(stamped.command)
        }
        other => panic!("{line} is not a write: {other:?}"),
    }
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

#[test]
fn the_table_has_no_duplicates_and_every_entry_parses() {
    for (i, spec) in COMMANDS.iter().enumerate() {
        assert!(
            COMMANDS[i + 1..]
                .iter()
                .all(|other| other.name != spec.name)
        );
        assert_eq!(lookup(spec.name.to_uppercase().as_bytes()), Some(spec));
        // With the fewest arguments allowed, the parser must know the name.
        let args =
            vec![Bytes::from_static(spec.name.as_bytes()); spec.arity.unsigned_abs() as usize];
        let parsed = Command::parse(args);
        assert!(
            !matches!(parsed, Err(CommandError::Unknown { .. })),
            "{}",
            spec.name
        );
        if let Ok(command) = parsed {
            assert_eq!(
                spec.write,
                matches!(command, Command::Write(_)),
                "{}",
                spec.name
            );
        }
    }
}

#[test]
fn error_texts_match_redis() {
    let cases = [
        ("GET", "ERR wrong number of arguments for 'get' command"),
        ("GeT a b", "ERR wrong number of arguments for 'get' command"),
        ("SET k", "ERR wrong number of arguments for 'set' command"),
        (
            "MSET a 1 b",
            "ERR wrong number of arguments for 'mset' command",
        ),
        (
            "PING a b",
            "ERR wrong number of arguments for 'ping' command",
        ),
        (
            "CLIENT",
            "ERR wrong number of arguments for 'client' command",
        ),
        (
            "CLIENT SETNAME",
            "ERR wrong number of arguments for 'client|setname' command",
        ),
        (
            "CLIENT nope",
            "ERR unknown subcommand 'nope'. Try CLIENT HELP.",
        ),
        (
            "COMMAND nope",
            "ERR unknown subcommand 'nope'. Try COMMAND HELP.",
        ),
        (
            "NOPE",
            "ERR unknown command 'NOPE', with args beginning with: ",
        ),
        (
            "NOPE a b",
            "ERR unknown command 'NOPE', with args beginning with: 'a' 'b' ",
        ),
        ("SET k v NOPE", "ERR syntax error"),
        ("SET k v NX XX", "ERR syntax error"),
        ("SET k v EX", "ERR syntax error"),
        ("SET k v EX 1 PX 1", "ERR syntax error"),
        (
            "SET k v EX one",
            "ERR value is not an integer or out of range",
        ),
        ("SET k v EX 0", "ERR invalid expire time in 'set' command"),
        ("SET k v PX -1", "ERR invalid expire time in 'set' command"),
        (
            "SET k v EX 9223372036854775807",
            "ERR invalid expire time in 'set' command",
        ),
        (
            "EXPIRE k one",
            "ERR value is not an integer or out of range",
        ),
        (
            "EXPIRE k 9223372036854775807",
            "ERR invalid expire time in 'expire' command",
        ),
        ("EXPIRE k 1 NOPE", "ERR Unsupported option NOPE"),
        (
            "INCRBY k 1.5",
            "ERR value is not an integer or out of range",
        ),
        (
            "DECRBY k -9223372036854775808",
            "ERR decrement would overflow",
        ),
        ("SELECT 1", "ERR DB index is out of range"),
        ("SELECT x", "ERR value is not an integer or out of range"),
        (
            "SELECT 4294967296",
            "ERR value is out of range, value must between -2147483648 and 2147483647",
        ),
        (
            "HELLO x",
            "ERR Protocol version is not an integer or out of range",
        ),
        ("HELLO 4", "NOPROTO unsupported protocol version"),
        ("HELLO 3 NOPE", "ERR Syntax error in HELLO option 'NOPE'"),
        (
            "HELLO 3 AUTH user",
            "ERR Syntax error in HELLO option 'AUTH'",
        ),
        (
            "CLIENT SETNAME 'a b'",
            "ERR Client names cannot contain spaces, newlines or special characters.",
        ),
        ("RAFT.REMOVE 0", "ERR node id must be a positive integer"),
        (
            "RAFT.SETVOTERS 1 x",
            "ERR node id must be a positive integer",
        ),
        ("RAFT.PROMOTE x", "ERR node id must be a positive integer"),
        (
            "RAFT.ADDLEARNER 4 nowhere",
            "ERR peer address must have the form host:port",
        ),
        (
            "RAFT.ADDLEARNER 4",
            "ERR wrong number of arguments for 'raft.addlearner' command",
        ),
        ("CLIENT SETINFO x y", "ERR Unrecognized option 'x'"),
        (
            "CLIENT SETINFO lib-name 'a b'",
            "ERR lib-name cannot contain spaces, newlines or special characters.",
        ),
    ];
    for (line, expected) in cases {
        assert_eq!(error(line), expected, "{line}");
    }
}

#[test]
fn echoed_input_is_bounded() {
    let long = Bytes::from(vec![b'x'; 10_000]);
    let error = Command::parse(vec![long; 50]).unwrap_err().to_string();
    assert!(error.len() < 400, "{}", error.len());
}

#[test]
fn set_options_in_any_order_and_case() {
    let expected = KvCommand::Set {
        key: b("k"),
        value: b("v"),
        expires_at_ms: Some(3_000),
        condition: SetCondition::Nx,
        get: true,
    };
    assert_eq!(stamp("SET k v EX 2 NX GET", 1_000), Ok(expected.clone()));
    assert_eq!(stamp("set k v get nx px 2000", 1_000), Ok(expected));
}

#[test]
fn relative_ttls_become_deadlines_when_stamped() {
    let deadline = |line: &str, now| match stamp(line, now) {
        Ok(KvCommand::Set { expires_at_ms, .. } | KvCommand::Expire { expires_at_ms, .. }) => {
            Ok(expires_at_ms)
        }
        Ok(other) => panic!("{other:?}"),
        Err(error) => Err(error.to_string()),
    };
    assert_eq!(deadline("SET k v", 500), Ok(None));
    assert_eq!(deadline("SET k v PX 7", 500), Ok(Some(507)));
    assert_eq!(deadline("EXPIRE k 2", 500), Ok(Some(2_500)));
    assert_eq!(deadline("PEXPIRE k -100", 500), Ok(Some(400)));
    assert_eq!(deadline("PEXPIRE k -900", 500), Ok(Some(0)));
    assert_eq!(deadline("PERSIST k", 500), Ok(None));
    let max = i64::MAX;
    assert_eq!(
        deadline(&format!("SET k v PX {max}"), 500),
        Err("ERR invalid expire time in 'set' command".into())
    );
    assert_eq!(
        deadline(&format!("PEXPIRE k {max}"), 500),
        Err("ERR invalid expire time in 'pexpire' command".into())
    );
}

#[test]
fn a_write_request_round_trips_for_forwarding() {
    let Command::Write(request) = parse("SET k v PX 7 XX").unwrap() else {
        panic!("not a write");
    };
    let bytes = postcard::to_stdvec(&request).unwrap();
    assert_eq!(postcard::from_bytes::<WriteRequest>(&bytes), Ok(request));
}

proptest! {
    #[test]
    fn arbitrary_arguments_never_panic(
        index in 0..COMMANDS.len(),
        mut args in proptest::collection::vec(
            prop_oneof![
                proptest::collection::vec(any::<u8>(), 0..6).prop_map(Bytes::from),
                proptest::sample::select(vec![
                    b("EX"), b("PX"), b("NX"), b("XX"), b("GET"), b("AUTH"), b("SETNAME"),
                    b("SETINFO"), b("DOCS"), b("INFO"), b("0"), b("-1"), b("3"),
                    b("9223372036854775807"), b("-9223372036854775808"),
                ]),
            ],
            0..8,
        ),
        now in any::<u64>(),
    ) {
        args.insert(0, Bytes::from_static(COMMANDS[index].name.as_bytes()));
        if let Ok(Command::Write(request)) = Command::parse(args) {
            let _ = request.stamp(now);
        }
    }
}
