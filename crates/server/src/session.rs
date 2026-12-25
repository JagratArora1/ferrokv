//! Per-connection state, and the commands answered from it without touching
//! the key-value store.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;

use crate::backend::{Backend, NO_RAFT};
use crate::command::{COMMANDS, CommandError, CommandSpec, LocalCommand, lookup};
use crate::resp::{Frame, Protocol};

/// The Redis version whose behaviour ferrokv follows. `INFO` reports it as
/// `redis_version` because client libraries use that field to pick features.
const REDIS_COMPAT_VERSION: &str = "7.4.0";

/// Facts about the node that every connection can report.
#[derive(Debug)]
pub(crate) struct NodeInfo {
    pub node_id: u64,
    pub tcp_port: u16,
    pub max_clients: usize,
    pub started: Instant,
    pub connected_clients: AtomicUsize,
}

/// One connection's state.
#[derive(Debug)]
pub(crate) struct Session {
    id: i64,
    name: Bytes,
    protocol: Protocol,
}

/// What to do besides sending the reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    Continue,
    Close,
}

impl Session {
    pub fn new(id: i64) -> Self {
        Self {
            id,
            name: Bytes::new(),
            protocol: Protocol::Resp2,
        }
    }

    /// The version to encode replies in, including the reply to the `HELLO`
    /// that changed it.
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn execute<B: Backend>(
        &mut self,
        command: LocalCommand,
        node: &NodeInfo,
        backend: &B,
    ) -> (Frame, Next) {
        let reply = match command {
            LocalCommand::Ping(None) => Frame::Simple("PONG".into()),
            LocalCommand::Ping(Some(message)) | LocalCommand::Echo(message) => Frame::Bulk(message),
            LocalCommand::Hello {
                protocol,
                user,
                name,
            } => {
                // Like a Redis whose `default` user has no password: any
                // password is accepted for it, and there are no other users.
                if user.is_some_and(|user| user != "default") {
                    Frame::Error(CommandError::WrongPass.to_string())
                } else {
                    self.name = name.unwrap_or(std::mem::take(&mut self.name));
                    self.protocol = protocol.unwrap_or(self.protocol);
                    self.hello(backend.is_leader())
                }
            }
            LocalCommand::ClientSetName(name) => {
                self.name = name;
                ok()
            }
            LocalCommand::ClientGetName if self.name.is_empty() => Frame::Null,
            LocalCommand::ClientGetName => Frame::Bulk(self.name.clone()),
            LocalCommand::ClientId => Frame::Integer(self.id),
            LocalCommand::ClientSetInfo | LocalCommand::Select => ok(),
            LocalCommand::CommandInfo(None) => {
                Frame::Array(COMMANDS.iter().map(command_info).collect())
            }
            LocalCommand::CommandInfo(Some(names)) => Frame::Array(
                names
                    .iter()
                    .map(|name| lookup(name).map_or(Frame::Null, command_info))
                    .collect(),
            ),
            LocalCommand::CommandCount => {
                Frame::Integer(i64::try_from(COMMANDS.len()).unwrap_or(i64::MAX))
            }
            LocalCommand::CommandDocs(names) if names.is_empty() => {
                Frame::Map(COMMANDS.iter().map(command_docs).collect())
            }
            LocalCommand::CommandDocs(names) => Frame::Map(
                names
                    .iter()
                    .filter_map(|name| lookup(name))
                    .map(command_docs)
                    .collect(),
            ),
            LocalCommand::Info(sections) => Frame::Bulk(info(&sections, node, backend).into()),
            LocalCommand::RaftStatus => match backend.raft_status() {
                Some(fields) => text_fields(fields),
                None => Frame::Error(NO_RAFT.into()),
            },
            LocalCommand::RaftMembers => match backend.raft_members() {
                Some(members) => Frame::Array(members.into_iter().map(text_fields).collect()),
                None => Frame::Error(NO_RAFT.into()),
            },
            LocalCommand::Quit => return (ok(), Next::Close),
        };
        (reply, Next::Continue)
    }

    fn hello(&self, is_leader: bool) -> Frame {
        let role = if is_leader { "master" } else { "replica" };
        Frame::Map(vec![
            (bulk("server"), bulk("ferrokv")),
            (bulk("version"), bulk(env!("CARGO_PKG_VERSION"))),
            (bulk("proto"), Frame::Integer(self.protocol.number())),
            (bulk("id"), Frame::Integer(self.id)),
            (bulk("mode"), bulk("standalone")),
            (bulk("role"), bulk(role)),
            (bulk("modules"), Frame::Array(Vec::new())),
        ])
    }
}

fn ok() -> Frame {
    Frame::Simple("OK".into())
}

/// Names and values as one flat array of text, in both protocol versions.
fn text_fields(fields: Vec<(&'static str, String)>) -> Frame {
    let pairs = fields
        .into_iter()
        .flat_map(|(name, value)| [bulk(name), Frame::Bulk(value.into())]);
    Frame::Array(pairs.collect())
}

fn bulk(text: &'static str) -> Frame {
    Frame::Bulk(Bytes::from_static(text.as_bytes()))
}

/// The first six fields of a `COMMAND INFO` entry, the ones every Redis
/// version has.
fn command_info(spec: &CommandSpec) -> Frame {
    let mut flags = Vec::new();
    if spec.write {
        flags.push(Frame::Simple("write".into()));
    } else if spec.first_key > 0 {
        flags.push(Frame::Simple("readonly".into()));
    }
    Frame::Array(vec![
        bulk(spec.name),
        Frame::Integer(spec.arity),
        Frame::Array(flags),
        Frame::Integer(spec.first_key),
        Frame::Integer(spec.last_key),
        Frame::Integer(spec.key_step),
    ])
}

fn command_docs(spec: &CommandSpec) -> (Frame, Frame) {
    let docs = vec![
        (bulk("summary"), bulk(spec.summary)),
        (bulk("group"), bulk(spec.group)),
    ];
    (bulk(spec.name), Frame::Map(docs))
}

/// Builds the `INFO` text. With no arguments, or `default`, `all` or
/// `everything`, it has every section; unknown names add nothing.
fn info<B: Backend>(wanted: &[Bytes], node: &NodeInfo, backend: &B) -> String {
    let uptime = node.started.elapsed().as_secs();
    let mut sections = vec![
        (
            "Server",
            vec![
                ("redis_version".to_owned(), REDIS_COMPAT_VERSION.to_owned()),
                (
                    "ferrokv_version".to_owned(),
                    env!("CARGO_PKG_VERSION").to_owned(),
                ),
                ("redis_mode".to_owned(), "standalone".to_owned()),
                ("node_id".to_owned(), node.node_id.to_string()),
                ("os".to_owned(), std::env::consts::OS.to_owned()),
                ("arch_bits".to_owned(), usize::BITS.to_string()),
                ("process_id".to_owned(), std::process::id().to_string()),
                ("tcp_port".to_owned(), node.tcp_port.to_string()),
                ("uptime_in_seconds".to_owned(), uptime.to_string()),
                ("uptime_in_days".to_owned(), (uptime / 86_400).to_string()),
            ],
        ),
        (
            "Clients",
            vec![
                (
                    "connected_clients".to_owned(),
                    node.connected_clients.load(Ordering::Relaxed).to_string(),
                ),
                ("maxclients".to_owned(), node.max_clients.to_string()),
            ],
        ),
    ];
    sections.extend(backend.info().into_iter().map(|s| (s.name, s.fields)));

    let is_wanted = |section: &str| {
        wanted.is_empty()
            || wanted.iter().any(|w| {
                [section, "default", "all", "everything"]
                    .iter()
                    .any(|name| w.eq_ignore_ascii_case(name.as_bytes()))
            })
    };
    let mut text = String::new();
    for (name, fields) in sections.iter().filter(|(name, _)| is_wanted(name)) {
        if !text.is_empty() {
            text.push_str("\r\n");
        }
        // Writing to a `String` cannot fail.
        let _ = write!(text, "# {name}\r\n");
        for (field, value) in fields {
            let _ = write!(text, "{field}:{value}\r\n");
        }
    }
    text
}
