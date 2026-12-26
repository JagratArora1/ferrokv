//! Client requests on their way through the cluster, and who waits for them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use ferrokv_raft::{LogIndex, NodeId, Term};
use tokio::sync::oneshot;

use super::budget::Permit;
use super::transport::Links;
use crate::backend::{BackendError, BackendResult};
use crate::peer::{Commands, result_len};

/// Results are split into reply frames of about this many bytes.
const REPLY_CHUNK: usize = 4 * 1024 * 1024;

/// Largest single result that is sure to fit in a peer frame.
const MAX_FORWARDED_RESULT: usize = 15 * 1024 * 1024;

/// Who gets the results. The permit is the request's share of the budget for
/// client commands, held until its results are on their way.
#[derive(Debug)]
pub(super) enum Responder {
    /// A client connected to this node.
    Local {
        reply: oneshot::Sender<Vec<BackendResult>>,
        permit: Permit,
    },
    /// Another node that forwarded its client's commands.
    Peer {
        node: NodeId,
        id: u64,
        is_write: bool,
        permit: Permit,
    },
}

impl Responder {
    pub fn send(self, results: Vec<BackendResult>, links: &Links) {
        match self {
            // The client may be gone already.
            Responder::Local { reply, permit } => {
                let _ = reply.send(results);
                drop(permit);
            }
            Responder::Peer {
                node,
                id,
                is_write,
                permit,
            } => links.reply(node, id, is_write, chunks(results), permit),
        }
    }
}

/// Splits results so that each part fits in a peer frame.
fn chunks(results: Vec<BackendResult>) -> Vec<(u32, Vec<BackendResult>)> {
    let mut chunks = Vec::new();
    let mut chunk = Vec::new();
    let (mut size, mut start) = (0, 0);
    for (slot, mut result) in (0u32..).zip(results) {
        let mut len = result_len(&result);
        if len > MAX_FORWARDED_RESULT {
            // Only `MGET` can get here: a single value is far smaller.
            result = Err(BackendError::Rejected(
                "ERR reply is too large to forward; ask the leader directly".into(),
            ));
            len = 0;
        }
        if size + len > REPLY_CHUNK && !chunk.is_empty() {
            chunks.push((start, std::mem::take(&mut chunk)));
            (size, start) = (0, slot);
        }
        size += len;
        chunk.push(result);
    }
    if !chunk.is_empty() {
        chunks.push((start, chunk));
    }
    chunks
}

/// Commands that have not been handed to anyone yet, so refusing them is
/// honest: they had no effect and never will.
#[derive(Debug)]
pub(super) struct Op {
    pub commands: Commands,
    pub responder: Responder,
    /// Stop looking for a leader (or a read quorum) at this time.
    pub give_up: Instant,
}

impl Op {
    pub fn refuse(self, error: BackendError, links: &Links) {
        let results = vec![Err(error); self.commands.len()];
        self.responder.send(results, links);
    }
}

/// Commands that were proposed or forwarded; results arrive one by one.
#[derive(Debug)]
pub(super) struct Pending {
    results: Vec<Option<BackendResult>>,
    missing: usize,
    responder: Responder,
    deadline: Instant,
    /// Whether an unanswered command may have changed something.
    is_write: bool,
    /// The node that executes the commands, if not this one.
    forwarded_to: Option<NodeId>,
}

impl Pending {
    pub fn new(
        (count, is_write): (usize, bool),
        responder: Responder,
        deadline: Instant,
        forwarded_to: Option<NodeId>,
    ) -> Self {
        Self {
            results: vec![None; count],
            missing: count,
            responder,
            deadline,
            is_write,
            forwarded_to,
        }
    }
}

/// Everything that was proposed or forwarded and not answered yet.
#[derive(Debug)]
pub(super) struct PendingTable {
    links: Arc<Links>,
    last_id: u64,
    /// In order of id, and so of deadline: every request waits equally long.
    pending: BTreeMap<u64, Pending>,
    /// Which command waits for which log entry.
    proposals: BTreeMap<(LogIndex, Term), (u64, usize)>,
}

impl PendingTable {
    /// `random` keeps the ids of two runs of a node apart. After a restart, a
    /// late reply meant for the previous run could otherwise be taken for the
    /// answer to a new request.
    pub fn new(links: Arc<Links>, random: u64) -> Self {
        Self {
            links,
            // Leave room to count up.
            last_id: random >> 1,
            pending: BTreeMap::new(),
            proposals: BTreeMap::new(),
        }
    }

    /// An unused id, larger than all before it.
    pub fn next_id(&mut self) -> u64 {
        self.last_id += 1;
        self.last_id
    }

    /// Registers a batch under an id from [`PendingTable::next_id`].
    pub fn insert(&mut self, id: u64, pending: Pending) {
        self.pending.insert(id, pending);
    }

    /// Records one result and answers the batch if it was the last.
    pub fn fill(&mut self, id: u64, slot: usize, result: BackendResult) {
        let Some(pending) = self.pending.get_mut(&id) else {
            return;
        };
        if let Some(empty @ None) = pending.results.get_mut(slot) {
            *empty = Some(result);
            pending.missing -= 1;
        }
        if pending.missing == 0 {
            self.close(id);
        }
    }

    /// Records results that `from` sent for a batch forwarded to it.
    pub fn fill_forwarded(
        &mut self,
        from: NodeId,
        id: u64,
        start: u32,
        results: Vec<BackendResult>,
    ) {
        let expected = self.pending.get(&id).and_then(|p| p.forwarded_to);
        if expected != Some(from) {
            return;
        }
        for (slot, result) in (start as usize..).zip(results) {
            self.fill(id, slot, result);
        }
    }

    /// Notes that a command waits for the entry at `index` with `term`.
    pub fn await_entry(&mut self, index: LogIndex, term: Term, id: u64, slot: usize) {
        self.proposals.insert((index, term), (id, slot));
    }

    /// The entry at `index` with `term` was committed and applied.
    pub fn on_applied(&mut self, index: LogIndex, term: Term, reply: crate::kv::Reply) {
        self.resolve_up_to(index, |key| {
            if key == (index, term) {
                Ok(reply.clone())
            } else if key.0 == index {
                // Another entry was committed in its place, so this one never
                // will be: a definite failure.
                Err(BackendError::NoLeader)
            } else {
                Err(BackendError::Unknown)
            }
        });
    }

    /// A snapshot replaced the log up to `index`. Whether proposals in that
    /// range were committed can no longer be told.
    pub fn on_snapshot(&mut self, index: LogIndex) {
        self.resolve_up_to(index, |_| Err(BackendError::Unknown));
    }

    fn resolve_up_to(
        &mut self,
        index: LogIndex,
        result: impl Fn((LogIndex, Term)) -> BackendResult,
    ) {
        while let Some((&key, &(id, slot))) = self.proposals.first_key_value()
            && key.0 <= index
        {
            self.proposals.remove(&key);
            self.fill(id, slot, result(key));
        }
    }

    /// The connection to `node` broke: requests sent over it may be lost.
    pub fn on_peer_down(&mut self, node: NodeId) {
        let lost: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| p.forwarded_to == Some(node))
            .map(|(&id, _)| id)
            .collect();
        for id in lost {
            self.close(id);
        }
    }

    /// Answers every batch whose time is up.
    pub fn expire(&mut self, now: Instant) {
        while let Some((&id, pending)) = self.pending.first_key_value()
            && pending.deadline <= now
        {
            self.close(id);
        }
    }

    /// Answers a batch. Commands without a result get the honest error: a
    /// write may have happened, a read can simply be repeated.
    fn close(&mut self, id: u64) {
        let Some(pending) = self.pending.remove(&id) else {
            return;
        };
        let fallback = if pending.is_write {
            BackendError::Unknown
        } else {
            BackendError::NoLeader
        };
        let results = pending
            .results
            .into_iter()
            .map(|result| result.unwrap_or_else(|| Err(fallback.clone())))
            .collect();
        pending.responder.send(results, &self.links);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::cluster::budget::Budget;
    use crate::cluster::transport::Identity;
    use crate::kv::Reply;

    type Results = oneshot::Receiver<Vec<BackendResult>>;

    struct Fixture {
        table: PendingTable,
        budget: Budget,
        now: Instant,
    }

    fn links() -> Links {
        let me = Identity {
            node_id: NodeId(1),
            cluster_id: String::new(),
            client_addr: String::new(),
            secret: None,
        };
        Links::new(me, BTreeMap::new(), std::sync::mpsc::channel().0)
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                table: PendingTable::new(Arc::new(links()), u64::MAX),
                budget: Budget::new(1 << 20),
                now: Instant::now(),
            }
        }

        fn open(&mut self, writes: usize, forwarded_to: Option<NodeId>) -> (u64, Results) {
            let (reply, results) = oneshot::channel();
            let pending = Pending::new(
                (writes, true),
                Responder::Local {
                    reply,
                    permit: self.budget.try_take(0, writes).unwrap(),
                },
                self.now + Duration::from_secs(1),
                forwarded_to,
            );
            let id = self.table.next_id();
            self.table.insert(id, pending);
            (id, results)
        }
    }

    #[tokio::test]
    async fn only_the_entry_with_the_same_term_confirms_a_proposal() {
        let mut f = Fixture::new();
        let (id, mut results) = f.open(2, None);
        f.table.await_entry(LogIndex(7), Term(2), id, 0);
        f.table.await_entry(LogIndex(8), Term(2), id, 1);
        f.table.on_applied(LogIndex(6), Term(2), Reply::Ok);
        f.table.on_applied(LogIndex(7), Term(2), Reply::Integer(1));
        assert!(results.try_recv().is_err());
        f.table.on_applied(LogIndex(8), Term(3), Reply::Integer(2));
        assert_eq!(
            results.try_recv().unwrap(),
            [Ok(Reply::Integer(1)), Err(BackendError::NoLeader)]
        );
    }

    #[tokio::test]
    async fn unresolved_writes_are_reported_as_unknown() {
        let mut f = Fixture::new();
        let unknown = Err(BackendError::Unknown);
        let (id, mut by_timeout) = f.open(2, None);
        f.table.await_entry(LogIndex(1), Term(1), id, 0);
        f.table.await_entry(LogIndex(2), Term(1), id, 1);
        f.table.on_applied(LogIndex(1), Term(1), Reply::Ok);
        f.table.expire(f.now);
        assert!(by_timeout.try_recv().is_err());
        f.table.expire(f.now + Duration::from_secs(1));
        assert_eq!(
            by_timeout.try_recv().unwrap(),
            [Ok(Reply::Ok), unknown.clone()]
        );

        let (id, mut by_snapshot) = f.open(1, None);
        f.table.await_entry(LogIndex(5), Term(1), id, 0);
        f.table.on_snapshot(LogIndex(9));
        assert_eq!(
            by_snapshot.try_recv().unwrap(),
            std::slice::from_ref(&unknown)
        );

        let (_, mut by_disconnect) = f.open(1, Some(NodeId(2)));
        f.table.on_peer_down(NodeId(3));
        assert!(by_disconnect.try_recv().is_err());
        f.table.on_peer_down(NodeId(2));
        assert_eq!(by_disconnect.try_recv().unwrap(), [unknown]);
    }

    #[tokio::test]
    async fn forwarded_results_must_come_from_the_right_node() {
        let mut f = Fixture::new();
        let (id, mut results) = f.open(3, Some(NodeId(2)));
        let ok = vec![Ok(Reply::Ok); 9];
        f.table.fill_forwarded(NodeId(3), id, 0, ok.clone());
        f.table.fill_forwarded(NodeId(2), id + 1, 0, ok);
        f.table
            .fill_forwarded(NodeId(2), id, 1, vec![Ok(Reply::Nil); 2]);
        assert!(results.try_recv().is_err());
        f.table
            .fill_forwarded(NodeId(2), id, 0, vec![Ok(Reply::Ok)]);
        assert_eq!(
            results.try_recv().unwrap(),
            [Ok(Reply::Ok), Ok(Reply::Nil), Ok(Reply::Nil)]
        );
    }

    #[test]
    fn large_results_are_split() {
        let value = |len: usize| Ok(Reply::Value(vec![0; len].into()));
        let results = vec![
            value(3 << 20),
            value(3 << 20),
            Ok(Reply::Ok),
            value(8 << 20),
            value(16 << 20),
        ];
        let parts = chunks(results.clone());
        let starts: Vec<u32> = parts.iter().map(|(start, _)| *start).collect();
        assert_eq!(starts, [0, 1, 3, 4]);
        let joined: Vec<_> = parts.into_iter().flat_map(|(_, part)| part).collect();
        assert!(joined[..4] == results[..4]);
        assert!(matches!(joined[4], Err(BackendError::Rejected(_))));
    }
}
