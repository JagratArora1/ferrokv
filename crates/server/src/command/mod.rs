//! Parses argument lists into typed commands.
//!
//! Error texts, and the order in which mistakes are reported, follow the Redis
//! 7.4 sources (`t_string.c`, `expire.c`, `networking.c`, `server.c`).

mod spec;

use bytes::Bytes;
use ferrokv_raft::{ConfChange, NodeId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use spec::{COMMANDS, CommandSpec, arity_ok, lookup};

use crate::config::is_host_port;
use crate::kv::{KvCommand, KvQuery, SetCondition, StampedCommand};
use crate::number::parse_i64;
use crate::resp::Protocol;

/// A command the server understands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Answered from connection or server state.
    Local(LocalCommand),
    /// Goes to [`crate::backend::Backend::read`].
    Read(KvQuery),
    /// Goes to [`crate::backend::Backend::write`].
    Write(WriteRequest),
    /// Goes to [`crate::backend::Backend::admin`].
    Admin(AdminCommand),
}

/// A change to the cluster itself. Only the leader accepts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminCommand {
    /// `RAFT.ADDLEARNER`, `RAFT.PROMOTE`, `RAFT.REMOVE` and `RAFT.SETVOTERS`.
    /// Answered once the change has committed; for `RAFT.SETVOTERS`, once the
    /// joint configuration has, after which the leader finishes the change.
    Change(ConfChange),
    /// `RAFT.TRANSFER`. Answered once the other node leads.
    Transfer(NodeId),
}

/// A command that does not touch the key-value store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalCommand {
    /// `PING [message]`.
    Ping(Option<Bytes>),
    /// `ECHO message`.
    Echo(Bytes),
    /// `HELLO [version [AUTH user password] [SETNAME name]]`.
    Hello {
        /// The version to switch to, if given.
        protocol: Option<Protocol>,
        /// The `AUTH` user name. ferrokv has no passwords, so the password is
        /// dropped here.
        user: Option<Bytes>,
        /// The `SETNAME` name.
        name: Option<Bytes>,
    },
    /// `CLIENT SETNAME name`; an empty name clears it.
    ClientSetName(Bytes),
    /// `CLIENT GETNAME`.
    ClientGetName,
    /// `CLIENT ID`.
    ClientId,
    /// `CLIENT SETINFO`. The value is checked and then ignored.
    ClientSetInfo,
    /// `SELECT 0`.
    Select,
    /// `COMMAND`, or `COMMAND INFO [name...]`. `None` means every command.
    CommandInfo(Option<Vec<Bytes>>),
    /// `COMMAND COUNT`.
    CommandCount,
    /// `COMMAND DOCS [name...]`; no names means every command.
    CommandDocs(Vec<Bytes>),
    /// `INFO [section...]`.
    Info(Vec<Bytes>),
    /// `RAFT.STATUS`.
    RaftStatus,
    /// `RAFT.MEMBERS`.
    RaftMembers,
    /// `QUIT`.
    Quit,
}

/// A write as the client asked for it, before the leader fixes its deadline.
///
/// The TTL stays relative until [`WriteRequest::stamp`], so the deadline comes
/// from the leader's clock even if another node parsed the command and
/// forwarded it (M6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteRequest {
    /// The command. If `ttl` is set, its deadline is not filled in yet.
    command: KvCommand,
    ttl: Option<RelativeTtl>,
}

/// A TTL as the client sent it, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct RelativeTtl {
    ms: i64,
    /// Which command to name if the deadline overflows.
    origin: TtlOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TtlOrigin {
    Set,
    Expire,
    PExpire,
}

impl TtlOrigin {
    fn invalid(self) -> CommandError {
        CommandError::InvalidExpireTime(match self {
            TtlOrigin::Set => "set",
            TtlOrigin::Expire => "expire",
            TtlOrigin::PExpire => "pexpire",
        })
    }
}

impl From<KvCommand> for WriteRequest {
    /// A write without a relative TTL.
    fn from(command: KvCommand) -> Self {
        Self { command, ttl: None }
    }
}

impl WriteRequest {
    /// Bytes of keys and values, to account for memory.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        self.command.payload_len()
    }

    /// Turns the request into a replicable command as of `now_ms`, the
    /// leader's clock. Call this once, on the leader, when proposing.
    ///
    /// `now_ms` should be at least [`crate::kv::KvStore::clock_ms`].
    ///
    /// # Errors
    ///
    /// Returns [`CommandError::InvalidExpireTime`] if the deadline does not
    /// fit Redis's signed 64-bit milliseconds.
    pub fn stamp(self, now_ms: u64) -> Result<StampedCommand, CommandError> {
        let Self { mut command, ttl } = self;
        if let Some(ttl) = ttl {
            let deadline = i64::try_from(now_ms)
                .ok()
                .and_then(|now| now.checked_add(ttl.ms))
                .ok_or_else(|| ttl.origin.invalid())?;
            if let KvCommand::Set { expires_at_ms, .. } | KvCommand::Expire { expires_at_ms, .. } =
                &mut command
            {
                // A deadline before 1970 is as expired as one at 0.
                *expires_at_ms = Some(deadline.max(0).unsigned_abs());
            }
        }
        Ok(StampedCommand { now_ms, command })
    }
}

/// Why a command was rejected. `Display` is the complete error reply.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CommandError {
    /// No such command. Holds the name and the start of the arguments.
    #[error("ERR unknown command '{name}', with args beginning with: {args}")]
    Unknown {
        /// The name as sent, cut to 128 bytes.
        name: String,
        /// The first arguments, each quoted and followed by a space.
        args: String,
    },
    /// No such subcommand.
    #[error("ERR unknown subcommand '{subcommand}'. Try {command} HELP.")]
    UnknownSubcommand {
        /// The parent command in upper case.
        command: &'static str,
        /// The subcommand as sent, cut to 128 bytes.
        subcommand: String,
    },
    /// Too many or too few arguments. Holds the full command name.
    #[error("ERR wrong number of arguments for '{0}' command")]
    WrongArity(&'static str),
    /// Unknown or conflicting options.
    #[error("ERR syntax error")]
    Syntax,
    /// An argument is not a 64-bit integer.
    #[error("ERR value is not an integer or out of range")]
    NotAnInteger,
    /// A `SELECT` index that fits 64 bits but not 32.
    #[error("ERR value is out of range, value must between -2147483648 and 2147483647")]
    OutOfIntRange,
    /// `DECRBY` with the one number that has no negation.
    #[error("ERR decrement would overflow")]
    DecrementOverflow,
    /// A TTL that is not allowed or overflows. Holds the command name.
    #[error("ERR invalid expire time in '{0}' command")]
    InvalidExpireTime(&'static str),
    /// `EXPIRE` with options (Redis's `NX`, `XX`, `GT`, `LT` are not
    /// supported by ferrokv).
    #[error("ERR Unsupported option {0}")]
    UnsupportedExpireOption(String),
    /// `SELECT` of a database other than 0.
    #[error("ERR DB index is out of range")]
    DbIndex,
    /// `HELLO` with a version that is not a number.
    #[error("ERR Protocol version is not an integer or out of range")]
    ProtocolVersion,
    /// `HELLO` with a version other than 2 or 3.
    #[error("NOPROTO unsupported protocol version")]
    NoProto,
    /// `HELLO` with an unknown option.
    #[error("ERR Syntax error in HELLO option '{0}'")]
    HelloOption(String),
    /// `HELLO AUTH` for a user other than `default`.
    #[error("WRONGPASS invalid username-password pair or user is disabled.")]
    WrongPass,
    /// A connection name with spaces or control characters.
    #[error("ERR Client names cannot contain spaces, newlines or special characters.")]
    ClientName,
    /// A `RAFT.*` command with something other than a node id.
    #[error("ERR node id must be a positive integer")]
    NodeId,
    /// `RAFT.ADDLEARNER` with something other than `host:port`.
    #[error("ERR peer address must have the form host:port")]
    PeerAddress,
    /// `CLIENT SETINFO` with an unknown attribute.
    #[error("ERR Unrecognized option '{0}'")]
    ClientInfoOption(String),
    /// A `CLIENT SETINFO` value with spaces or control characters.
    #[error("ERR {0} cannot contain spaces, newlines or special characters.")]
    ClientInfoValue(String),
}

/// Longest piece of client input echoed in an error, as in Redis.
const MAX_ECHO: usize = 128;

fn echo(arg: &[u8]) -> String {
    String::from_utf8_lossy(&arg[..arg.len().min(MAX_ECHO)]).into_owned()
}

fn is(arg: &[u8], word: &str) -> bool {
    arg.eq_ignore_ascii_case(word.as_bytes())
}

fn integer(arg: &[u8]) -> Result<i64, CommandError> {
    parse_i64(arg).ok_or(CommandError::NotAnInteger)
}

fn unknown(args: &[Bytes]) -> CommandError {
    let mut shown = String::new();
    for arg in args.iter().skip(1) {
        if shown.len() >= MAX_ECHO {
            break;
        }
        let room = (MAX_ECHO - shown.len()).min(arg.len());
        shown.push_str(&format!("'{}' ", String::from_utf8_lossy(&arg[..room])));
    }
    CommandError::Unknown {
        name: args.first().map(|name| echo(name)).unwrap_or_default(),
        args: shown,
    }
}

impl Command {
    /// Parses a request: the command name, then its arguments.
    ///
    /// # Errors
    ///
    /// Returns the error to send to the client.
    pub fn parse(args: Vec<Bytes>) -> Result<Command, CommandError> {
        let Some(spec) = args.first().and_then(|name| lookup(name)) else {
            return Err(unknown(&args));
        };
        if !arity_ok(spec.arity, args.len()) {
            return Err(CommandError::WrongArity(spec.name));
        }
        let mut rest = args;
        rest.remove(0);
        parse_args(spec.name, rest)
    }
}

/// Parses the arguments after the name. The arity has been checked.
fn parse_args(name: &'static str, args: Vec<Bytes>) -> Result<Command, CommandError> {
    let arity = CommandError::WrongArity(name);
    let first = args.first().cloned().ok_or(arity.clone());
    let write = |command: KvCommand| Ok(Command::Write(command.into()));
    let incr = |key, delta| write(KvCommand::IncrBy { key, delta });
    match name {
        "get" => Ok(Command::Read(KvQuery::Get { key: first? })),
        "mget" => Ok(Command::Read(KvQuery::MGet { keys: args })),
        "exists" => Ok(Command::Read(KvQuery::Exists { keys: args })),
        "ttl" | "pttl" => Ok(Command::Read(KvQuery::Ttl {
            key: first?,
            millis: name == "pttl",
        })),
        "set" => parse_set(args),
        "del" => write(KvCommand::Del { keys: args }),
        "incr" => incr(first?, 1),
        "decr" => incr(first?, -1),
        "incrby" => incr(first?, integer(args.get(1).ok_or(arity)?)?),
        "decrby" => {
            let delta = integer(args.get(1).ok_or(arity)?)?
                .checked_neg()
                .ok_or(CommandError::DecrementOverflow)?;
            incr(first?, delta)
        }
        "mset" => {
            if !args.len().is_multiple_of(2) {
                return Err(arity);
            }
            let mut pairs = Vec::with_capacity(args.len() / 2);
            let mut args = args.into_iter();
            while let (Some(key), Some(value)) = (args.next(), args.next()) {
                pairs.push((key, value));
            }
            write(KvCommand::MSet { pairs })
        }
        "expire" | "pexpire" => parse_expire(name, &args),
        "persist" => write(KvCommand::Expire {
            key: first?,
            expires_at_ms: None,
        }),
        "raft.addlearner" => {
            let addr = args.get(1).ok_or(arity)?;
            let addr = std::str::from_utf8(addr)
                .ok()
                .filter(|addr| is_plain(addr.as_bytes()) && is_host_port(addr))
                .ok_or(CommandError::PeerAddress)?
                .to_owned();
            let id = node_id(&first?)?;
            Ok(Command::Admin(AdminCommand::Change(
                ConfChange::AddLearner { id, addr },
            )))
        }
        "raft.promote" => {
            let change = ConfChange::Promote(node_id(&first?)?);
            Ok(Command::Admin(AdminCommand::Change(change)))
        }
        "raft.remove" => {
            let change = ConfChange::Remove(node_id(&first?)?);
            Ok(Command::Admin(AdminCommand::Change(change)))
        }
        "raft.setvoters" => {
            let ids = first.iter().chain(&args).map(|id| node_id(id));
            let change = ConfChange::SetVoters(ids.collect::<Result<_, _>>()?);
            Ok(Command::Admin(AdminCommand::Change(change)))
        }
        "raft.transfer" => Ok(Command::Admin(AdminCommand::Transfer(node_id(&first?)?))),
        _ => parse_local(name, args).map(Command::Local),
    }
}

/// A node id: a positive integer, because 0 stands for "no node".
fn node_id(arg: &[u8]) -> Result<NodeId, CommandError> {
    let id = parse_i64(arg).and_then(|id| u64::try_from(id).ok());
    id.filter(|&id| id > 0)
        .map(NodeId)
        .ok_or(CommandError::NodeId)
}

/// `SET key value [NX | XX] [GET] [EX seconds | PX milliseconds]`, with the
/// options in any order.
fn parse_set(args: Vec<Bytes>) -> Result<Command, CommandError> {
    let mut args = args.into_iter();
    let (Some(key), Some(value)) = (args.next(), args.next()) else {
        return Err(CommandError::WrongArity("set"));
    };
    let mut condition = SetCondition::None;
    let mut get = false;
    // The amount as sent and the milliseconds per unit.
    let mut ttl: Option<(Bytes, i64)> = None;
    while let Some(option) = args.next() {
        if is(&option, "nx") && condition != SetCondition::Xx {
            condition = SetCondition::Nx;
        } else if is(&option, "xx") && condition != SetCondition::Nx {
            condition = SetCondition::Xx;
        } else if is(&option, "get") {
            get = true;
        } else if is(&option, "ex") || is(&option, "px") {
            let unit = if is(&option, "ex") { 1000 } else { 1 };
            // Redis accepts a repeated EX or PX but not a mix of the two.
            if ttl.as_ref().is_some_and(|(_, other)| *other != unit) {
                return Err(CommandError::Syntax);
            }
            ttl = Some((args.next().ok_or(CommandError::Syntax)?, unit));
        } else {
            return Err(CommandError::Syntax);
        }
    }
    let origin = TtlOrigin::Set;
    let ttl = match ttl {
        None => None,
        Some((amount, unit)) => Some(RelativeTtl {
            ms: integer(&amount)?
                .checked_mul(unit)
                .filter(|&ms| ms > 0)
                .ok_or_else(|| origin.invalid())?,
            origin,
        }),
    };
    Ok(Command::Write(WriteRequest {
        command: KvCommand::Set {
            key,
            value,
            expires_at_ms: None,
            condition,
            get,
        },
        ttl,
    }))
}

/// `EXPIRE key seconds` and `PEXPIRE key milliseconds`. Unlike `SET`, zero and
/// negative TTLs are allowed; they delete the key.
fn parse_expire(name: &'static str, args: &[Bytes]) -> Result<Command, CommandError> {
    let [key, amount, options @ ..] = args else {
        return Err(CommandError::WrongArity(name));
    };
    if let Some(option) = options.first() {
        return Err(CommandError::UnsupportedExpireOption(echo(option)));
    }
    let (unit, origin) = if name == "expire" {
        (1000, TtlOrigin::Expire)
    } else {
        (1, TtlOrigin::PExpire)
    };
    let ms = integer(amount)?
        .checked_mul(unit)
        .ok_or_else(|| origin.invalid())?;
    Ok(Command::Write(WriteRequest {
        command: KvCommand::Expire {
            key: key.clone(),
            expires_at_ms: None,
        },
        ttl: Some(RelativeTtl { ms, origin }),
    }))
}

fn parse_local(name: &'static str, args: Vec<Bytes>) -> Result<LocalCommand, CommandError> {
    let mut rest = args.iter().cloned();
    match name {
        "ping" if args.len() > 1 => Err(CommandError::WrongArity("ping")),
        "ping" => Ok(LocalCommand::Ping(rest.next())),
        "echo" => Ok(LocalCommand::Echo(rest.next().unwrap_or_default())),
        "hello" => parse_hello(&args),
        "client" => parse_client(&args),
        "select" => {
            let index = integer(&rest.next().unwrap_or_default())?;
            match i32::try_from(index) {
                Ok(0) => Ok(LocalCommand::Select),
                Ok(_) => Err(CommandError::DbIndex),
                Err(_) => Err(CommandError::OutOfIntRange),
            }
        }
        "command" => match rest.next() {
            None => Ok(LocalCommand::CommandInfo(None)),
            Some(sub) if is(&sub, "count") && args.len() == 1 => Ok(LocalCommand::CommandCount),
            Some(sub) if is(&sub, "count") => Err(CommandError::WrongArity("command|count")),
            Some(sub) if is(&sub, "docs") => Ok(LocalCommand::CommandDocs(rest.collect())),
            Some(sub) if is(&sub, "info") => Ok(LocalCommand::CommandInfo(
                (args.len() > 1).then(|| rest.collect()),
            )),
            Some(sub) => Err(CommandError::UnknownSubcommand {
                command: "COMMAND",
                subcommand: echo(&sub),
            }),
        },
        "info" => Ok(LocalCommand::Info(args)),
        "raft.members" => Ok(LocalCommand::RaftMembers),
        "raft.status" => Ok(LocalCommand::RaftStatus),
        "quit" => Ok(LocalCommand::Quit),
        _ => Err(CommandError::Unknown {
            name: name.to_owned(),
            args: String::new(),
        }),
    }
}

/// Whether a name can be shown in space-separated listings.
fn is_plain(name: &[u8]) -> bool {
    name.iter().all(u8::is_ascii_graphic)
}

fn parse_hello(args: &[Bytes]) -> Result<LocalCommand, CommandError> {
    let mut args = args.iter();
    let protocol = match args.next() {
        None => None,
        Some(version) => Some(
            match parse_i64(version).ok_or(CommandError::ProtocolVersion)? {
                2 => Protocol::Resp2,
                3 => Protocol::Resp3,
                _ => return Err(CommandError::NoProto),
            },
        ),
    };
    let (mut user, mut name) = (None, None);
    while let Some(option) = args.next() {
        if is(option, "auth") && args.len() >= 2 {
            user = args.next().cloned();
            args.next();
        } else if is(option, "setname") && args.len() >= 1 {
            name = args.next().cloned();
            if !name.as_deref().is_some_and(is_plain) {
                return Err(CommandError::ClientName);
            }
        } else {
            return Err(CommandError::HelloOption(echo(option)));
        }
    }
    Ok(LocalCommand::Hello {
        protocol,
        user,
        name,
    })
}

fn parse_client(args: &[Bytes]) -> Result<LocalCommand, CommandError> {
    let Some((sub, args)) = args.split_first() else {
        return Err(CommandError::WrongArity("client"));
    };
    if is(sub, "setname") {
        let [name] = args else {
            return Err(CommandError::WrongArity("client|setname"));
        };
        if !is_plain(name) {
            return Err(CommandError::ClientName);
        }
        Ok(LocalCommand::ClientSetName(name.clone()))
    } else if is(sub, "getname") {
        match args {
            [] => Ok(LocalCommand::ClientGetName),
            _ => Err(CommandError::WrongArity("client|getname")),
        }
    } else if is(sub, "id") {
        match args {
            [] => Ok(LocalCommand::ClientId),
            _ => Err(CommandError::WrongArity("client|id")),
        }
    } else if is(sub, "setinfo") {
        let [attribute, value] = args else {
            return Err(CommandError::WrongArity("client|setinfo"));
        };
        if !is(attribute, "lib-name") && !is(attribute, "lib-ver") {
            return Err(CommandError::ClientInfoOption(echo(attribute)));
        }
        if !is_plain(value) {
            return Err(CommandError::ClientInfoValue(echo(attribute)));
        }
        Ok(LocalCommand::ClientSetInfo)
    } else {
        Err(CommandError::UnknownSubcommand {
            command: "CLIENT",
            subcommand: echo(sub),
        })
    }
}

#[cfg(test)]
mod tests;
