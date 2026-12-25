//! The JSON view of a run that the page draws.

use std::collections::VecDeque;

use ferrokv_raft::{Entry, EntryPayload, Role};
use ferrokv_sim::machine::Command;
use ferrokv_sim::trace::{Event, EventKind, MessageKind, MessageSummary};
use ferrokv_sim::{ClientInput, Outcome};
use serde::Serialize;

use crate::Sim;

/// How many of its last entries each node shows.
const LOG_TAIL: usize = 8;

/// Everything the page shows.
#[derive(Debug, Clone, Serialize)]
pub struct State {
    /// The seed, as text: JavaScript numbers cannot hold every `u64`.
    pub seed: String,
    /// Scenario name.
    pub scenario: &'static str,
    /// Virtual time in ms.
    pub now: u64,
    /// Number of trace events; names a position in the run exactly.
    pub events: u64,
    /// Hash over all of them, as 16 hex digits.
    pub hash: String,
    /// Whether the visitor changed the run.
    pub intervened: bool,
    /// The running leader with the highest term.
    pub leader: Option<u64>,
    /// Terms that had a leader.
    pub elections: u64,
    /// Highest index known committed anywhere.
    pub committed: u64,
    /// The broken invariant, if any.
    pub violation: Option<ViolationView>,
    /// Every node, up or down.
    pub nodes: Vec<NodeState>,
    /// Messages on their way, soonest first.
    pub messages: Vec<MessageView>,
    /// Links that are cut, as (sender, receiver).
    pub cuts: Vec<(u64, u64)>,
    /// The visitor's writes, oldest first.
    pub writes: Vec<WriteView>,
    /// Recent notable events, oldest first.
    pub log: Vec<Notable>,
}

/// A broken invariant.
#[derive(Debug, Clone, Serialize)]
pub struct ViolationView {
    /// `ViolationKind` variant name.
    pub kind: String,
    /// What was observed.
    pub detail: String,
}

/// One node. While it is down, the term and log are those on its disk.
#[derive(Debug, Clone, Serialize)]
pub struct NodeState {
    /// Node id.
    pub id: u64,
    /// `follower`, `pre-candidate`, `candidate`, `leader` or `down`.
    pub role: &'static str,
    /// Current term.
    pub term: u64,
    /// Highest index it knows committed; `None` while it is down.
    pub commit: Option<u64>,
    /// Highest index its state machine applied; `None` while it is down.
    pub applied: Option<u64>,
    /// Index of its last entry.
    pub last: u64,
    /// Its last entries.
    pub log: Vec<EntryView>,
}

/// One log entry.
#[derive(Debug, Clone, Serialize)]
pub struct EntryView {
    /// Position in the log.
    pub index: u64,
    /// Term it was created in.
    pub term: u64,
    /// Value written, or `None` if it is not a client write.
    pub value: Option<u64>,
}

/// One message in flight.
#[derive(Debug, Clone, Serialize)]
pub struct MessageView {
    /// Sender.
    pub from: u64,
    /// Receiver.
    pub to: u64,
    /// `vote`, `append`, `heartbeat`, `snapshot` or `other`.
    pub class: &'static str,
    /// Whether it answers a request.
    pub reply: bool,
    /// Arrival time in ms.
    pub at: u64,
    /// One line about it; with `at` it also tells messages apart.
    pub text: String,
}

/// One write the visitor sent.
#[derive(Debug, Clone, Serialize)]
pub struct WriteView {
    /// The value written.
    pub value: u64,
    /// Node it was sent to.
    pub node: u64,
    /// `pending`, `done`, `failed` or `unknown`.
    pub outcome: &'static str,
    /// Where it committed, whatever its client heard.
    pub committed: Option<u64>,
}

/// An event worth a line on the page.
#[derive(Debug, Clone, Serialize)]
pub struct Notable {
    /// Position in the trace.
    pub seq: u64,
    /// Virtual time in ms.
    pub at: u64,
    /// What happened.
    pub text: String,
    #[serde(skip)]
    cut: bool,
}

impl Notable {
    /// Appends `event` if it is worth telling. Cuts made at the same moment
    /// share a line.
    pub(crate) fn add(list: &mut VecDeque<Self>, event: &Event) {
        let (seq, at) = (event.seq, event.at);
        if let EventKind::Cut { from, to } = event.kind {
            let link = format!("{} to {}", from.0, to.0);
            match list.back_mut() {
                Some(last) if last.cut && last.at == at => {
                    last.text.push_str(", ");
                    last.text.push_str(&link);
                }
                _ => list.push_back(Self {
                    seq,
                    at,
                    text: format!("Links cut: {link}"),
                    cut: true,
                }),
            }
            return;
        }
        let text = match event.kind {
            EventKind::Crash { node, lost: 0, .. } => format!("Node {} crashed", node.0),
            EventKind::Crash { node, .. } => {
                format!("Node {} crashed in the middle of a disk write", node.0)
            }
            // The initial start of every node is not news.
            EventKind::Start { node } if at > 0 => {
                format!("Node {} restarted from its disk", node.0)
            }
            EventKind::Became {
                node,
                role: Role::Leader,
                term,
            } => format!("Node {} became leader of term {}", node.0, term.0),
            EventKind::Became {
                node,
                role: Role::Candidate,
                term,
            } => format!("Node {} asks for votes in term {}", node.0, term.0),
            EventKind::Heal => "All links work again".to_owned(),
            EventKind::PauseClock { node, .. } => format!("The clock of node {} stopped", node.0),
            _ => return,
        };
        list.push_back(Self {
            seq,
            at,
            text,
            cut: false,
        });
    }
}

impl Sim {
    /// The state to draw.
    #[must_use]
    pub fn state(&self) -> State {
        let world = self.world();
        State {
            seed: self.seed.to_string(),
            scenario: self.scenario.name(),
            now: world.now(),
            events: world.event_count(),
            hash: format!("{:016x}", world.trace_hash()),
            intervened: self.intervened,
            leader: world.leader().map(|id| id.0),
            elections: world.checker().elections(),
            committed: world.checker().committed_index().0,
            violation: world.violation().map(|v| ViolationView {
                kind: format!("{:?}", v.kind),
                detail: v.detail.clone(),
            }),
            nodes: world.nodes().map(|n| node_state(&n)).collect(),
            messages: world
                .in_flight()
                .into_iter()
                .map(|(at, m)| message_view(at, &m))
                .collect(),
            cuts: world.cut_links().map(|(a, b)| (a.0, b.0)).collect(),
            writes: self
                .writes
                .iter()
                .filter_map(|id| world.clients().op(*id))
                .filter_map(|op| match op.input {
                    ClientInput::Put { value, .. } => Some(WriteView {
                        value,
                        node: op.node.0,
                        outcome: match op.outcome {
                            Outcome::Pending => "pending",
                            Outcome::Done { .. } => "done",
                            Outcome::Failed => "failed",
                            Outcome::Unknown => "unknown",
                        },
                        committed: op.committed.map(|i| i.0),
                    }),
                    ClientInput::Get { .. } => None,
                })
                .collect(),
            log: self.notable.iter().cloned().collect(),
        }
    }
}

fn node_state(node: &ferrokv_sim::NodeView<'_>) -> NodeState {
    let durable = node.disk.state();
    let (role, term, last, log) = match node.status {
        Some(s) => {
            let role = match s.role {
                Role::Follower => "follower",
                Role::PreCandidate => "pre-candidate",
                Role::Candidate => "candidate",
                Role::Leader => "leader",
            };
            (role, s.term, s.last_index, node.log)
        }
        None => (
            "down",
            durable.hard_state.term,
            node.disk.last_index(),
            durable.entries.as_slice(),
        ),
    };
    NodeState {
        id: node.id.0,
        role,
        term: term.0,
        commit: node.status.map(|s| s.commit_index.0),
        applied: node.machine.map(|m| m.applied().0),
        last: last.0,
        log: log[log.len().saturating_sub(LOG_TAIL)..]
            .iter()
            .map(entry_view)
            .collect(),
    }
}

fn entry_view(entry: &Entry) -> EntryView {
    EntryView {
        index: entry.index.0,
        term: entry.term.0,
        value: match &entry.payload {
            EntryPayload::Command(data) => Command::decode(data).map(|c| c.op),
            EntryPayload::Config(_) | EntryPayload::Noop => None,
        },
    }
}

fn message_view(at: u64, m: &MessageSummary) -> MessageView {
    let (class, reply) = match m.kind {
        MessageKind::PreVote | MessageKind::RequestVote => ("vote", false),
        MessageKind::PreVoteResponse | MessageKind::RequestVoteResponse => ("vote", true),
        MessageKind::AppendEntries if m.c == 0 => ("heartbeat", false),
        MessageKind::AppendEntries => ("append", false),
        MessageKind::AppendEntriesResponse => ("append", true),
        MessageKind::InstallSnapshot => ("snapshot", false),
        MessageKind::InstallSnapshotResponse => ("snapshot", true),
        _ => ("other", false),
    };
    MessageView {
        from: m.from.0,
        to: m.to.0,
        class,
        reply,
        at,
        text: m.to_string(),
    }
}
