//! The command table: names, arity and documentation, used for arity checks
//! and to answer `COMMAND`.

/// One supported command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSpec {
    /// Lower-case name.
    pub name: &'static str,
    /// Number of arguments including the name; negative means "at least".
    pub arity: i64,
    /// Whether the command changes keys.
    pub write: bool,
    /// Position of the first key argument, 0 if the command takes no keys.
    pub first_key: i64,
    /// Position of the last key argument; -1 is the last argument.
    pub last_key: i64,
    /// Distance between key arguments.
    pub key_step: i64,
    /// Redis's documentation group.
    pub group: &'static str,
    /// One-line description.
    pub summary: &'static str,
}

const fn spec(
    name: &'static str,
    arity: i64,
    write: bool,
    (first_key, last_key, key_step): (i64, i64, i64),
    group: &'static str,
    summary: &'static str,
) -> CommandSpec {
    CommandSpec {
        name,
        arity,
        write,
        first_key,
        last_key,
        key_step,
        group,
        summary,
    }
}

const NO_KEYS: (i64, i64, i64) = (0, 0, 0);
const ONE_KEY: (i64, i64, i64) = (1, 1, 1);
const ALL_KEYS: (i64, i64, i64) = (1, -1, 1);
const KEY_VALUES: (i64, i64, i64) = (1, -1, 2);

/// Every supported command. Arity and key positions match Redis. The most
/// frequent commands come first because lookup is a linear scan.
#[rustfmt::skip]
pub const COMMANDS: &[CommandSpec] = &[
    spec("get", 2, false, ONE_KEY, "string", "Returns the string value of a key."),
    spec("set", -3, true, ONE_KEY, "string", "Sets the string value of a key, with optional expiry and conditions."),
    spec("del", -2, true, ALL_KEYS, "generic", "Deletes one or more keys."),
    spec("incr", 2, true, ONE_KEY, "string", "Increments the integer value of a key by one."),
    spec("ping", -1, false, NO_KEYS, "connection", "Returns PONG, or the given message."),
    spec("mget", -2, false, ALL_KEYS, "string", "Returns the values of one or more keys."),
    spec("mset", -3, true, KEY_VALUES, "string", "Sets the values of one or more keys."),
    spec("exists", -2, false, ALL_KEYS, "generic", "Counts how many of the given keys exist."),
    spec("expire", -3, true, ONE_KEY, "generic", "Sets the time to live of a key in seconds."),
    spec("pexpire", -3, true, ONE_KEY, "generic", "Sets the time to live of a key in milliseconds."),
    spec("ttl", 2, false, ONE_KEY, "generic", "Returns the remaining time to live of a key in seconds."),
    spec("pttl", 2, false, ONE_KEY, "generic", "Returns the remaining time to live of a key in milliseconds."),
    spec("persist", 2, true, ONE_KEY, "generic", "Removes the time to live of a key."),
    spec("decr", 2, true, ONE_KEY, "string", "Decrements the integer value of a key by one."),
    spec("incrby", 3, true, ONE_KEY, "string", "Increments the integer value of a key by a number."),
    spec("decrby", 3, true, ONE_KEY, "string", "Decrements the integer value of a key by a number."),
    spec("echo", 2, false, NO_KEYS, "connection", "Returns the given message."),
    spec("hello", -1, false, NO_KEYS, "connection", "Handshakes with the server and selects the RESP version."),
    spec("client", -2, false, NO_KEYS, "connection", "Reads or sets properties of the current connection."),
    spec("select", 2, false, NO_KEYS, "connection", "Selects the database; only database 0 exists."),
    spec("command", -1, false, NO_KEYS, "server", "Describes the supported commands."),
    spec("info", -1, false, NO_KEYS, "server", "Returns information about the server."),
    spec("raft.status", 1, false, NO_KEYS, "server", "Returns this node's view of the Raft cluster."),
    spec("raft.members", 1, false, NO_KEYS, "server", "Lists the voters and learners of the cluster."),
    spec("raft.addlearner", 3, false, NO_KEYS, "server", "Adds a non-voting node: id and peer address."),
    spec("raft.promote", 2, false, NO_KEYS, "server", "Turns a caught-up learner into a voter."),
    spec("raft.remove", 2, false, NO_KEYS, "server", "Removes a node from the cluster."),
    spec("raft.setvoters", -2, false, NO_KEYS, "server", "Replaces all voters at once: the ids of the new ones."),
    spec("raft.transfer", 2, false, NO_KEYS, "server", "Hands leadership to another voter."),
    spec("quit", -1, false, NO_KEYS, "connection", "Closes the connection."),
];

/// Finds a command by name, ignoring case.
#[must_use]
pub fn lookup(name: &[u8]) -> Option<&'static CommandSpec> {
    COMMANDS
        .iter()
        .find(|c| c.name.as_bytes().eq_ignore_ascii_case(name))
}

/// Whether `argc` arguments (including the name) satisfy `arity`.
#[must_use]
pub fn arity_ok(arity: i64, argc: usize) -> bool {
    let argc = i64::try_from(argc).unwrap_or(i64::MAX);
    if arity >= 0 {
        argc == arity
    } else {
        argc >= -arity
    }
}
