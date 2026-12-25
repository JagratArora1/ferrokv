//! Client operations and what became of them.

use ferrokv_linearizability::kv::{KvInput, KvOp, KvOutput, check_kv};
use ferrokv_linearizability::{CheckLimits, History, HistoryError, Operation};
use ferrokv_raft::{LogIndex, NodeId};

use crate::invariants::{Violation, ViolationKind};

/// Names an operation; also its proposal or read id, and the value a write
/// stores. Starts at 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OpId(pub u64);

/// What a client asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientInput {
    /// Set `key` to `value`.
    Put {
        /// The key.
        key: u64,
        /// The value, unique in the run.
        value: u64,
    },
    /// Read `key`.
    Get {
        /// The key.
        key: u64,
    },
}

impl ClientInput {
    /// The key it is about, for checking each key on its own.
    #[must_use]
    pub fn key(self) -> u64 {
        match self {
            Self::Put { key, .. } | Self::Get { key } => key,
        }
    }
}

/// What a client gets back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientOutput {
    /// The write took effect.
    Written,
    /// The value read.
    Value(Option<u64>),
}

impl From<ClientInput> for KvInput {
    fn from(input: ClientInput) -> Self {
        let op = match input {
            ClientInput::Put { value, .. } => KvOp::Set(value.to_string().into()),
            ClientInput::Get { .. } => KvOp::Get,
        };
        Self::new(input.key().to_string(), op)
    }
}

impl From<ClientOutput> for KvOutput {
    fn from(output: ClientOutput) -> Self {
        match output {
            ClientOutput::Written => Self::Ok,
            ClientOutput::Value(value) => Self::Value(value.map(|v| v.to_string().into())),
        }
    }
}

/// What is known about an operation's result. Times are event sequence
/// numbers, which order events within one virtual millisecond too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// In flight.
    Pending,
    /// Answered.
    Done {
        /// The answer.
        output: ClientOutput,
        /// When it arrived.
        at: u64,
    },
    /// Refused or lost; it must never take effect.
    Failed,
    /// The client gave up. It may take effect at any time, or never.
    Unknown,
}

/// One operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpRecord {
    /// The simulated client, or `None` for one issued through the world's
    /// API.
    pub client: Option<u64>,
    /// Sequential process it belongs to in the history. A client becomes a
    /// new process after an unknown outcome.
    pub process: u64,
    /// The node it was sent to.
    pub node: NodeId,
    /// The request.
    pub input: ClientInput,
    /// When it was sent.
    pub call: u64,
    /// Its result.
    pub outcome: Outcome,
    /// Where it committed, seen from outside the client.
    pub committed: Option<LogIndex>,
}

#[derive(Debug, Clone, Default)]
struct Client {
    process: u64,
    current: Option<OpId>,
    leader_hint: Option<NodeId>,
}

/// Every client and every operation of a run.
#[derive(Debug, Default)]
pub struct Clients {
    clients: Vec<Client>,
    ops: Vec<OpRecord>,
    next_process: u64,
}

impl Clients {
    /// `count` idle clients.
    #[must_use]
    pub fn new(count: u64) -> Self {
        Self {
            clients: (0..count)
                .map(|process| Client {
                    process,
                    ..Client::default()
                })
                .collect(),
            ops: Vec::new(),
            next_process: count,
        }
    }

    /// Every operation so far; `OpId(n)` is at position `n - 1`.
    #[must_use]
    pub fn ops(&self) -> &[OpRecord] {
        &self.ops
    }

    /// One operation.
    #[must_use]
    pub fn op(&self, id: OpId) -> Option<&OpRecord> {
        self.ops.get(position(id)?)
    }

    fn op_mut(&mut self, id: OpId) -> Option<&mut OpRecord> {
        self.ops.get_mut(position(id)?)
    }

    fn client_mut(&mut self, client: Option<u64>) -> Option<&mut Client> {
        self.clients.get_mut(usize::try_from(client?).ok()?)
    }

    /// Whether `client` waits for an answer.
    #[must_use]
    pub fn is_busy(&self, client: u64) -> bool {
        usize::try_from(client)
            .ok()
            .and_then(|i| self.clients.get(i))
            .is_some_and(|c| c.current.is_some())
    }

    /// Takes the node `client` believes to be the leader. Taken, not read:
    /// if the hint is wrong the client falls back to a random node.
    pub fn take_leader_hint(&mut self, client: u64) -> Option<NodeId> {
        self.client_mut(Some(client))?.leader_hint.take()
    }

    /// Remembers which node `client` should try next.
    pub fn set_leader_hint(&mut self, client: Option<u64>, hint: Option<NodeId>) {
        if let Some(client) = self.client_mut(client) {
            client.leader_hint = hint;
        }
    }

    /// Id the next operation will get.
    #[must_use]
    pub fn next_op(&self) -> OpId {
        OpId(self.ops.len() as u64 + 1)
    }

    /// Records a new operation sent at `call`.
    pub fn begin(
        &mut self,
        client: Option<u64>,
        node: NodeId,
        input: ClientInput,
        call: u64,
    ) -> OpId {
        let id = self.next_op();
        let process = match self.client_mut(client) {
            Some(client) => {
                client.current = Some(id);
                client.process
            }
            None => self.fresh_process(),
        };
        self.ops.push(OpRecord {
            client,
            process,
            node,
            input,
            call,
            outcome: Outcome::Pending,
            committed: None,
        });
        id
    }

    fn fresh_process(&mut self) -> u64 {
        self.next_process += 1;
        self.next_process - 1
    }

    /// Sets the outcome of a pending operation and frees its client. Returns
    /// `false` if the operation was not pending any more.
    ///
    /// # Errors
    ///
    /// Reports an operation that is declared failed although it committed.
    pub fn finish(&mut self, id: OpId, outcome: Outcome) -> Result<bool, Violation> {
        let Some(op) = self.op_mut(id) else {
            return Ok(false);
        };
        if let (Outcome::Failed, Some(index)) = (outcome, op.committed) {
            return Err(ViolationKind::ClientContract.because(format!(
                "operation {} was reported as lost but committed at {index}",
                id.0
            )));
        }
        // A definite "never" also settles an outcome the client gave up on.
        let settles = outcome == Outcome::Failed && op.outcome == Outcome::Unknown;
        if op.outcome != Outcome::Pending {
            if settles {
                op.outcome = outcome;
            }
            return Ok(false);
        }
        op.outcome = outcome;
        let client = op.client;
        let next = (outcome == Outcome::Unknown).then(|| self.fresh_process());
        if let Some(client) = self.client_mut(client) {
            client.current = None;
            if let Some(process) = next {
                client.process = process;
            }
        }
        Ok(true)
    }

    /// Notes that the command of operation `id` was applied for the first
    /// time, at `index`.
    ///
    /// # Errors
    ///
    /// Reports a command nobody sent, one that commits twice, and one whose
    /// client was told it would never take effect.
    pub fn committed(&mut self, id: OpId, index: LogIndex) -> Result<(), Violation> {
        let broken = |what: String| Err(ViolationKind::ClientContract.because(what));
        let Some(op) = self.op_mut(id) else {
            return broken(format!("unknown command {} at {index}", id.0));
        };
        if let Some(first) = op.committed {
            return broken(format!(
                "operation {} committed twice, at {first} and {index}",
                id.0
            ));
        }
        if op.outcome == Outcome::Failed {
            return broken(format!(
                "operation {} committed at {index} after it was reported as lost",
                id.0
            ));
        }
        op.committed = Some(index);
        Ok(())
    }

    /// Pending operations sent to `node`.
    #[must_use]
    pub fn pending_at(&self, node: NodeId) -> Vec<OpId> {
        // Client operations are found through the clients, so this stays
        // cheap in long runs; operations from the API are never timed out.
        self.clients
            .iter()
            .filter_map(|c| c.current)
            .filter(|&id| self.op(id).is_some_and(|op| op.node == node))
            .collect()
    }

    /// The run as a history for the linearizability checker. Failed
    /// operations and unanswered reads are left out: neither has an effect
    /// anyone could observe.
    ///
    /// # Errors
    ///
    /// Returns an error if the recorded times are inconsistent, which would
    /// be a simulator bug.
    pub fn history(&self) -> Result<History<KvInput, KvOutput>, HistoryError> {
        let ops = self
            .ops
            .iter()
            .filter_map(|op| {
                let ret = match op.outcome {
                    Outcome::Done { output, at } => Some((output.into(), at)),
                    Outcome::Failed => return None,
                    Outcome::Pending | Outcome::Unknown => match op.input {
                        ClientInput::Get { .. } => return None,
                        ClientInput::Put { .. } => None,
                    },
                };
                Some(Operation {
                    client_id: op.process,
                    input: op.input.into(),
                    call: op.call,
                    ret,
                })
            })
            .collect();
        History::new(ops)
    }

    /// Checks that the history of the run so far is linearizable.
    ///
    /// # Errors
    ///
    /// Returns a violation with the counterexample. A search that ran out of
    /// steps is a violation too: it proves nothing.
    pub fn check_linearizable(&self) -> Result<(), Violation> {
        let kind = ViolationKind::Linearizability;
        let history = self
            .history()
            .map_err(|e| kind.because(format!("the recorded history is malformed: {e}")))?;
        let report = check_kv(&history, &CheckLimits::default());
        if report.is_linearizable() {
            Ok(())
        } else {
            Err(kind.because(report.render(&history)))
        }
    }
}

fn position(id: OpId) -> Option<usize> {
    usize::try_from(id.0.checked_sub(1)?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const N1: NodeId = NodeId(1);

    fn put(key: u64, value: u64) -> ClientInput {
        ClientInput::Put { key, value }
    }

    #[test]
    fn unknown_outcomes_start_a_new_process_so_the_history_is_valid() {
        let mut clients = Clients::new(1);
        let a = clients.begin(Some(0), N1, put(1, 1), 10);
        assert!(clients.is_busy(0));
        assert_eq!(clients.pending_at(N1), [a]);
        assert!(clients.finish(a, Outcome::Unknown).unwrap());
        let b = clients.begin(Some(0), N1, ClientInput::Get { key: 1 }, 20);
        let done = Outcome::Done {
            output: ClientOutput::Value(Some(1)),
            at: 30,
        };
        assert!(clients.finish(b, done).unwrap());
        assert!(!clients.finish(b, Outcome::Unknown).unwrap());
        let history = clients.history().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history.operations()[0].ret, None);
        assert_ne!(
            history.operations()[0].client_id,
            history.operations()[1].client_id
        );
    }

    #[test]
    fn a_stale_read_is_reported_with_a_counterexample() {
        let mut clients = Clients::new(0);
        let written = |at| Outcome::Done {
            output: ClientOutput::Written,
            at,
        };
        let read = |value, at| Outcome::Done {
            output: ClientOutput::Value(value),
            at,
        };
        let a = clients.begin(None, N1, put(1, 1), 1);
        clients.finish(a, written(2)).unwrap();
        let b = clients.begin(None, N1, put(1, 2), 3);
        clients.finish(b, written(4)).unwrap();
        let fresh = clients.begin(None, N1, ClientInput::Get { key: 1 }, 5);
        clients.finish(fresh, read(Some(2), 6)).unwrap();
        clients.check_linearizable().unwrap();
        let stale = clients.begin(None, N1, ClientInput::Get { key: 1 }, 7);
        clients.finish(stale, read(Some(1), 8)).unwrap();
        let violation = clients.check_linearizable().unwrap_err();
        assert_eq!(violation.kind, ViolationKind::Linearizability);
        assert!(violation.detail.contains("GET"), "{violation}");
    }

    #[test]
    fn failed_operations_leave_no_trace_in_the_history() {
        let mut clients = Clients::new(1);
        let a = clients.begin(Some(0), N1, put(1, 1), 1);
        clients.finish(a, Outcome::Failed).unwrap();
        assert!(clients.history().unwrap().is_empty());
    }

    #[test]
    fn catches_a_failed_operation_that_commits() {
        let mut clients = Clients::new(1);
        let a = clients.begin(Some(0), N1, put(1, 1), 1);
        // Giving up first must not hide the contradiction.
        clients.finish(a, Outcome::Unknown).unwrap();
        clients.finish(a, Outcome::Failed).unwrap();
        let err = clients.committed(a, LogIndex(4)).unwrap_err();
        assert_eq!(err.kind, ViolationKind::ClientContract);

        let b = clients.begin(Some(0), N1, put(1, 2), 5);
        clients.committed(b, LogIndex(5)).unwrap();
        assert!(clients.finish(b, Outcome::Failed).is_err());
    }

    #[test]
    fn catches_duplicate_and_invented_commands() {
        let mut clients = Clients::new(1);
        let a = clients.begin(Some(0), N1, put(1, 1), 1);
        clients.committed(a, LogIndex(1)).unwrap();
        assert!(clients.committed(a, LogIndex(2)).is_err());
        assert!(clients.committed(OpId(99), LogIndex(3)).is_err());
        assert!(clients.committed(OpId(0), LogIndex(3)).is_err());
    }
}
