//! The thread that runs a node: it owns the Raft core, the storage and the
//! key-value store, and does everything that must happen in order.
//!
//! One thread for all of it keeps the persistence contract of
//! [`ferrokv_raft::Ready`] easy to see: nothing is sent or applied before the
//! fsync that covers it returned, because the next line of code has not run.
//! While an fsync is in progress, new events queue up; the next round takes
//! all of them and makes them durable with a single fsync (group commit).

use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use ferrokv_raft::{
    ConfChange, DropReason, Entry, EntryPayload, Envelope, Input, LogIndex, Membership, NodeId,
    ProposalId, RaftNode, ReadId, Ready, Role, Status, Term,
};
use ferrokv_storage::{SnapshotWriter, Storage, StorageError, WrittenSnapshot};

use super::budget::Permit;
use super::outbox::Outbox;
use super::requests::{Op, Pending, PendingTable, Responder};
use super::transport::Links;
use crate::backend::{
    BackendError, BackendResult, SWEEP_BATCH, SWEEP_BYTES, SWEEP_INTERVAL, unix_now_ms,
};
use crate::command::{AdminCommand, WriteRequest};
use crate::kv::{FrozenKv, KvCodecError, KvCommand, KvStore, Reply, StampedCommand};
use crate::peer::{Commands, MAX_COMMAND, MAX_MEMBERS, PeerFrame};

/// Most events handled between two fsyncs.
const MAX_ROUND: usize = 4096;

/// How long a command may wait for a leader to appear before it is refused.
const LEADER_WAIT: Duration = Duration::from_secs(1);

/// Something for the driver to react to. The queue is unbounded, but every
/// event that holds data also holds a share of a budget.
#[derive(Debug)]
pub(super) enum Event {
    /// A Raft message from a peer.
    Raft(Envelope, Permit),
    /// Commands from a client connected to this node.
    Client {
        commands: Commands,
        responder: Responder,
    },
    /// Commands from a client of another node.
    Forwarded {
        from: NodeId,
        id: u64,
        commands: Commands,
        permit: Permit,
    },
    /// Results of commands this node forwarded.
    ForwardReply {
        from: NodeId,
        id: u64,
        start: u32,
        results: Vec<BackendResult>,
        permit: Permit,
    },
    /// An operator's command.
    Admin {
        command: AdminCommand,
        responder: Responder,
    },
    /// Another thread encoded and wrote a snapshot, or failed to.
    Snapshot(Result<SnapshotFile, DriverError>),
    /// The outgoing connection to a peer broke.
    PeerDown(NodeId),
    /// Stop the driver.
    Stop,
}

/// A snapshot that is on disk but not in use yet.
#[derive(Debug)]
pub(super) struct SnapshotFile {
    index: LogIndex,
    data: Vec<u8>,
    written: WrittenSnapshot,
}

/// Why the driver cannot go on. The node must stop.
#[derive(Debug, thiserror::Error)]
pub(super) enum DriverError {
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
    #[error("cannot decode the entry at {index}: {source}")]
    Entry {
        index: LogIndex,
        source: KvCodecError,
    },
    #[error("cannot encode or decode the snapshot at {index}: {source}")]
    Snapshot {
        index: LogIndex,
        source: KvCodecError,
    },
    #[error("the entry at {found} was committed where {expected} belongs")]
    OutOfOrder { expected: LogIndex, found: LogIndex },
}

/// Settings of the driver.
#[derive(Debug, Clone)]
pub(super) struct DriverConfig {
    pub tick: Duration,
    pub request_timeout: Duration,
    pub redirect: bool,
    /// Serve reads as a follower, after asking the leader.
    pub follower_reads: bool,
    /// Take a snapshot after this many bytes of new log.
    pub snapshot_bytes: u64,
    /// How long the core tries to hand over leadership.
    pub election_timeout: Duration,
    /// Keeps request ids of different runs apart.
    pub random: u64,
}

/// What other threads can see of the node.
#[derive(Debug, Clone)]
pub(super) struct View {
    pub status: Status,
    pub wal_bytes: u64,
    pub keys: usize,
    pub expiring_keys: usize,
}

struct Transfer {
    to: NodeId,
    responder: Responder,
    deadline: Instant,
}

pub(super) type SharedView = Arc<Mutex<View>>;

pub(super) struct Driver {
    config: DriverConfig,
    node: RaftNode,
    storage: Storage,
    kv: KvStore,
    applied: LogIndex,
    events: Receiver<Event>,
    links: Arc<Links>,
    view: SharedView,

    outbox: Outbox,
    pending: PendingTable,
    /// Commands waiting for a leader.
    unrouted: Vec<Op>,
    /// Reads for the next ReadIndex round. One round serves all of them.
    new_reads: Vec<Op>,
    /// Reads whose round is under way.
    unconfirmed: BTreeMap<ReadId, Vec<Op>>,
    /// Reads that wait for the state machine to reach an index.
    confirmed: Vec<(LogIndex, Vec<Op>)>,
    last_read: u64,
    /// A leadership transfer an operator waits for.
    transfer: Option<Transfer>,

    /// The membership the connections were last matched with.
    linked: Membership,
    /// Whether some connection is waiting to be closed.
    links_outdated: bool,

    /// The last time stamped on a command, so stamps never go back.
    last_stamp: u64,
    next_sweep: Instant,
    /// The `ExpireDue` entry that is not applied yet.
    sweep: Option<LogIndex>,
    /// Whether another thread is encoding and writing a snapshot.
    snapshotting: bool,
    /// Hands results of background work to this driver.
    to_self: Sender<Event>,
    /// Take the next snapshot when the log has this many bytes. Deleting
    /// whole segments leaves a rest, so this moves up with what is left.
    compact_at: u64,
}

impl Driver {
    /// `kv` must hold exactly what the core counts as applied: the snapshot it
    /// was started from.
    pub fn new(
        config: DriverConfig,
        (node, storage, kv): (RaftNode, Storage, KvStore),
        (to_self, events): (Sender<Event>, Receiver<Event>),
        links: Arc<Links>,
    ) -> Self {
        let status = node.status();
        let view = View {
            status: status.clone(),
            wal_bytes: storage.wal_bytes(),
            keys: kv.len(),
            expiring_keys: kv.expiring_len(),
        };
        Self {
            applied: status.applied_index,
            node,
            storage,
            kv,
            events,
            pending: PendingTable::new(Arc::clone(&links), config.random),
            links,
            view: Arc::new(Mutex::new(view)),
            outbox: Outbox::default(),
            unrouted: Vec::new(),
            new_reads: Vec::new(),
            unconfirmed: BTreeMap::new(),
            confirmed: Vec::new(),
            last_read: 0,
            transfer: None,
            linked: Membership::default(),
            // Nobody has been dialed yet.
            links_outdated: true,
            last_stamp: 0,
            next_sweep: Instant::now(),
            sweep: None,
            snapshotting: false,
            to_self,
            compact_at: config.snapshot_bytes,
            config,
        }
    }

    pub fn view(&self) -> SharedView {
        Arc::clone(&self.view)
    }

    /// Runs until [`Event::Stop`] or a failure.
    pub fn run(&mut self) -> Result<(), DriverError> {
        self.lead_if_alone()?;
        let mut next_tick = Instant::now() + self.config.tick;
        loop {
            let wait = next_tick.saturating_duration_since(Instant::now());
            let mut event = match self.events.recv_timeout(wait) {
                Ok(event) => Some(event),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            };
            let mut handled = 0;
            while let Some(next) = event.take() {
                if matches!(next, Event::Stop) {
                    return Ok(());
                }
                self.handle(next)?;
                handled += 1;
                if handled < MAX_ROUND {
                    event = self.events.try_recv().ok();
                }
            }
            // Messages first, then the clock: after a slow fsync, heartbeats
            // that arrived meanwhile must count before the election timer
            // does. Missed ticks are skipped for the same reason.
            let now = Instant::now();
            if now >= next_tick {
                next_tick = (next_tick + self.config.tick).max(now);
                self.on_tick(now)?;
            }
            self.start_reads()?;
            self.settle()?;
            self.compact_if_due()?;
            self.publish();
        }
    }

    /// A cluster of one need not wait for its election timeout.
    fn lead_if_alone(&mut self) -> Result<(), DriverError> {
        let Status { id, membership, .. } = self.node.status();
        if membership.is_quorum(|voter| voter == id) {
            // Far more ticks than any sensible timeout, but not endless.
            for _ in 0..1_000_000 {
                if self.is_leader() {
                    break;
                }
                self.step(Input::Tick)?;
            }
        }
        self.settle()?;
        self.publish();
        Ok(())
    }

    fn is_leader(&self) -> bool {
        self.node.status().role == Role::Leader
    }

    fn handle(&mut self, event: Event) -> Result<(), DriverError> {
        match event {
            Event::Raft(envelope, _permit) => self.step(Input::Message(envelope))?,
            Event::Client {
                commands,
                responder,
            } => self.start(commands, responder)?,
            Event::Forwarded {
                from,
                id,
                commands,
                permit,
            } => {
                let responder = Responder::Peer {
                    node: from,
                    id,
                    is_write: commands.is_write(),
                    permit,
                };
                self.start(commands, responder)?;
            }
            Event::ForwardReply {
                from,
                id,
                start,
                results,
                permit: _permit,
            } => self.pending.fill_forwarded(from, id, start, results),
            Event::Admin { command, responder } => self.administer(command, responder)?,
            Event::Snapshot(result) => self.compact(result?)?,
            Event::PeerDown(node) => self.pending.on_peer_down(node),
            // Handled by the caller.
            Event::Stop => {}
        }
        Ok(())
    }

    fn start(&mut self, commands: Commands, responder: Responder) -> Result<(), DriverError> {
        self.route(Op {
            commands,
            responder,
            give_up: Instant::now() + LEADER_WAIT.min(self.config.request_timeout),
        })
    }

    /// Takes the next step for commands that nobody works on yet.
    fn route(&mut self, op: Op) -> Result<(), DriverError> {
        let Status { role, leader, .. } = self.node.status();
        if role == Role::Leader && self.transfer.is_some() {
            // The core refuses new writes until the handover is decided.
            // Waiting is better than failing, and usually short.
            self.unrouted.push(op);
            return Ok(());
        }
        if role == Role::Leader {
            match op.commands {
                Commands::Reads(_) => self.new_reads.push(op),
                Commands::Writes(writes) => {
                    self.propose_all(writes, op.responder)?;
                }
            }
            return Ok(());
        }
        if matches!(op.responder, Responder::Peer { .. }) {
            // Never pass a request on twice: nodes that disagree about the
            // leader could send it in circles.
            op.refuse(BackendError::NoLeader, &self.links);
            return Ok(());
        }
        match leader {
            None => self.unrouted.push(op),
            Some(_) if self.config.follower_reads && !op.commands.is_write() => {
                self.new_reads.push(op);
            }
            Some(leader) if self.config.redirect => match self.links.client_addr(leader) {
                Some(addr) => op.refuse(BackendError::Moved(addr), &self.links),
                None => self.unrouted.push(op),
            },
            Some(leader) => self.forward(leader, op),
        }
        Ok(())
    }

    /// Carries out an operator's command, if this node leads.
    fn administer(
        &mut self,
        command: AdminCommand,
        responder: Responder,
    ) -> Result<(), DriverError> {
        let status = self.node.status();
        let refusal = match &command {
            _ if status.role != Role::Leader => Some(self.not_leader(status.leader)),
            _ if self.transfer.is_some() => Some(DropReason::TransferInProgress.to_string()),
            AdminCommand::Transfer(to) if !status.membership.voters.contains_key(to) => {
                Some(format!("node {} is not a voter", to.0))
            }
            AdminCommand::Change(ConfChange::AddLearner { .. })
                if status.membership.members().count() >= MAX_MEMBERS =>
            {
                Some(format!("a cluster has at most {MAX_MEMBERS} members"))
            }
            _ => None,
        };
        if let Some(refusal) = refusal {
            let error = BackendError::Rejected(format!("ERR {refusal}"));
            responder.send(vec![Err(error)], &self.links);
            return Ok(());
        }
        let now = Instant::now();
        match command {
            AdminCommand::Transfer(to) => {
                self.transfer = Some(Transfer {
                    to,
                    responder,
                    // The core gives up after one election timeout, but the
                    // target may be winning its election just then.
                    deadline: now + 2 * self.config.election_timeout,
                });
                self.step(Input::TransferLeader { to })
            }
            AdminCommand::Change(change) => {
                let deadline = now + self.config.request_timeout;
                let id = self.pending.next_id();
                let pending = Pending::new((1, true), responder, deadline, None);
                self.pending.insert(id, pending);
                let ready = self.node.step(Input::ProposeConfChange {
                    id: ProposalId(0),
                    change,
                });
                if let Some(entry) = ready.accepted.first() {
                    self.pending.await_entry(entry.index, entry.term, id, 0);
                }
                if let Some((_, reason)) = ready.dropped_proposals.first() {
                    let error = BackendError::Rejected(format!("ERR {reason}"));
                    self.pending.fill(id, 0, Err(error));
                }
                self.absorb(ready)
            }
        }
    }

    fn not_leader(&self, leader: Option<NodeId>) -> String {
        match leader {
            Some(id) => {
                let addr = self.links.client_addr(id);
                let addr = addr.map_or(String::new(), |addr| format!(" at {addr}"));
                format!("not the leader, ask node {}{addr}", id.0)
            }
            None => "not the leader, and no leader is known".to_owned(),
        }
    }

    /// Answers the operator once a transfer is decided.
    fn check_transfer(&mut self, now: Instant) {
        let Status { id: me, leader, .. } = self.node.status();
        let decided = self.transfer.take_if(|t| {
            let moved = leader.is_some_and(|id| id != me);
            moved || t.to == me || t.deadline <= now
        });
        if let Some(Transfer { to, responder, .. }) = decided {
            let result = if leader == Some(to) {
                Ok(Reply::Ok)
            } else {
                let error = "ERR leadership transfer did not complete";
                Err(BackendError::Rejected(error.into()))
            };
            responder.send(vec![result], &self.links);
        }
    }

    /// Hands commands to the leader. From here on they may take effect, so
    /// they are never sent a second time.
    fn forward(&mut self, leader: NodeId, op: Op) {
        let kind = (op.commands.len(), op.commands.is_write());
        let id = self.pending.next_id();
        let commands = op.commands;
        match self.links.send(leader, PeerFrame::Forward { id, commands }) {
            Ok(()) => {
                let deadline = Instant::now() + self.config.request_timeout;
                let pending = Pending::new(kind, op.responder, deadline, Some(leader));
                self.pending.insert(id, pending);
            }
            Err(PeerFrame::Forward { commands, .. }) => {
                // It never left this node, so it may be tried again later.
                self.unrouted.push(Op { commands, ..op });
            }
            // `send` returns the frame it was given.
            Err(_) => {}
        }
    }

    /// Stamps writes with this leader's clock and appends them to the log.
    fn propose_all(
        &mut self,
        writes: Vec<WriteRequest>,
        responder: Responder,
    ) -> Result<(), DriverError> {
        let deadline = Instant::now() + self.config.request_timeout;
        let pending = Pending::new((writes.len(), true), responder, deadline, None);
        let id = self.pending.next_id();
        self.pending.insert(id, pending);
        let now_ms = self.stamp();
        for (slot, write) in writes.into_iter().enumerate() {
            match self.propose(write, now_ms)? {
                Ok((index, term)) => self.pending.await_entry(index, term, id, slot),
                Err(error) => self.pending.fill(id, slot, Err(error)),
            }
        }
        Ok(())
    }

    /// The time to stamp on new commands: this node's clock, unless an earlier
    /// stamp or another leader's was ahead of it.
    fn stamp(&mut self) -> u64 {
        self.last_stamp = unix_now_ms().max(self.last_stamp).max(self.kv.clock_ms());
        self.last_stamp
    }

    /// Proposes one write. The inner error means it had no effect.
    fn propose(
        &mut self,
        write: WriteRequest,
        now_ms: u64,
    ) -> Result<Result<(LogIndex, Term), BackendError>, DriverError> {
        let command = match write.stamp(now_ms) {
            Ok(command) => command,
            Err(error) => return Ok(Err(error.into())),
        };
        let data = match encode(&command) {
            Ok(data) => data,
            Err(error) => return Ok(Err(error)),
        };
        // The answer is part of this step's output, so the id is not needed.
        let id = ProposalId(0);
        let ready = self.node.step(Input::Propose { id, data });
        let accepted = ready.accepted.first().map(|a| (a.index, a.term));
        self.absorb(ready)?;
        Ok(accepted.ok_or(BackendError::NoLeader))
    }

    /// Asks for one ReadIndex round on behalf of all new reads.
    fn start_reads(&mut self) -> Result<(), DriverError> {
        if self.new_reads.is_empty() {
            return Ok(());
        }
        self.last_read += 1;
        let id = ReadId(self.last_read);
        let reads = std::mem::take(&mut self.new_reads);
        self.unconfirmed.insert(id, reads);
        self.step(Input::ReadIndex { id })
    }

    fn on_tick(&mut self, now: Instant) -> Result<(), DriverError> {
        self.step(Input::Tick)?;
        self.pending.expire(now);
        self.check_transfer(now);
        let confirmed = self.confirmed.iter_mut().map(|(_, reads)| reads);
        for reads in self.unconfirmed.values_mut().chain(confirmed) {
            for op in reads.extract_if(.., |op| op.give_up <= now) {
                op.refuse(BackendError::NoLeader, &self.links);
            }
        }
        self.unconfirmed.retain(|_, reads| !reads.is_empty());
        for op in std::mem::take(&mut self.unrouted) {
            if op.give_up <= now {
                op.refuse(BackendError::NoLeader, &self.links);
            } else {
                self.route(op)?;
            }
        }
        self.sweep_expired(now)
    }

    /// As the leader, proposes the removal of expired keys, one batch at a
    /// time.
    fn sweep_expired(&mut self, now: Instant) -> Result<(), DriverError> {
        if !self.is_leader() {
            self.sweep = None;
            return Ok(());
        }
        if self.sweep.is_some() || now < self.next_sweep {
            return Ok(());
        }
        self.next_sweep = now + SWEEP_INTERVAL;
        let now_ms = self.stamp();
        let keys = self.kv.due_keys(now_ms, SWEEP_BATCH, SWEEP_BYTES);
        if !keys.is_empty() {
            let sweep = KvCommand::ExpireDue { keys };
            let proposed = self.propose(sweep.into(), now_ms)?;
            self.sweep = proposed.ok().map(|(index, _)| index);
        }
        Ok(())
    }

    fn step(&mut self, input: Input) -> Result<(), DriverError> {
        let ready = self.node.step(input);
        self.absorb(ready)
    }

    /// Queues the output of a step.
    fn absorb(&mut self, mut ready: Ready) -> Result<(), DriverError> {
        let Some(snapshot) = ready.snapshot.take() else {
            self.outbox.merge(ready);
            return Ok(());
        };
        // It replaces the stored log, so what came before goes first.
        self.settle()?;
        let index = snapshot.meta.last_index;
        let kv = KvStore::from_snapshot(&snapshot.data)
            .map_err(|source| DriverError::Snapshot { index, source })?;
        self.storage.install_snapshot(&snapshot)?;
        tracing::info!(node = %self.node.status().id, %index, "installed a snapshot");
        self.kv = kv;
        self.applied = index;
        self.sweep = None;
        self.pending.on_snapshot(index);
        self.compact_at = self.storage.wal_bytes() + self.config.snapshot_bytes;
        self.outbox.merge(ready);
        self.step(Input::Applied { index })
    }

    /// Carries out everything queued, in the order the contract asks for:
    /// persist, send, report, apply. Reporting back can queue more.
    fn settle(&mut self) -> Result<(), DriverError> {
        while !self.outbox.is_empty() {
            let out = std::mem::take(&mut self.outbox);
            if out.hard_state.is_some() || out.truncate_from.is_some() || !out.entries.is_empty() {
                self.storage
                    .persist(out.hard_state.as_ref(), out.truncate_from, &out.entries)?;
            }
            for envelope in out.messages {
                // Raft copes with lost messages.
                let _ = self.links.send(envelope.to, PeerFrame::Raft(envelope));
            }
            if let Some(last) = out.entries.last() {
                let (index, term) = (last.index, last.term);
                self.step(Input::Persisted { index, term })?;
            }
            if !out.committed.is_empty() {
                for entry in out.committed {
                    self.apply(entry)?;
                }
                let index = self.applied;
                self.step(Input::Applied { index })?;
            }
            for state in out.read_states {
                if let Some(reads) = self.unconfirmed.remove(&state.id) {
                    self.confirmed.push((state.index, reads));
                }
            }
            for (id, _reason) in out.dropped_reads {
                // Reads are safe to repeat, so they start over: with the new
                // leader, or with this one once it is ready.
                let reads = self.unconfirmed.remove(&id).unwrap_or_default();
                self.unrouted.extend(reads);
            }
            self.serve_reads();
        }
        Ok(())
    }

    fn apply(&mut self, entry: Entry) -> Result<(), DriverError> {
        let index = entry.index;
        let expected = self.applied.next();
        if index != expected {
            let found = index;
            return Err(DriverError::OutOfOrder { expected, found });
        }
        let reply = match &entry.payload {
            EntryPayload::Command(data) => {
                let stamped = StampedCommand::decode(data)
                    .map_err(|source| DriverError::Entry { index, source })?;
                self.kv.apply(stamped.command, stamped.now_ms)
            }
            EntryPayload::Noop | EntryPayload::Config(_) => Reply::Ok,
        };
        self.applied = index;
        self.pending.on_applied(index, entry.term, reply);
        if self.sweep.is_some_and(|at| at <= index) {
            self.sweep = None;
        }
        Ok(())
    }

    /// Answers confirmed reads the state machine has caught up with.
    fn serve_reads(&mut self) {
        let applied = self.applied;
        let now_ms = unix_now_ms();
        let ready = self.confirmed.extract_if(.., |(at, _)| *at <= applied);
        for op in ready.flat_map(|(_, reads)| reads) {
            if let Commands::Reads(queries) = &op.commands {
                let results = queries
                    .iter()
                    .map(|query| Ok(self.kv.query(query, now_ms)))
                    .collect();
                op.responder.send(results, &self.links);
            }
        }
    }

    /// Starts a snapshot if the log is long enough. Only this thread writes
    /// to the state machine, so it is captured exactly as of `applied`.
    /// Encoding, writing and syncing it can take longer than an election
    /// timeout, so another thread does that.
    fn compact_if_due(&mut self) -> Result<(), DriverError> {
        let index = self.applied;
        if self.snapshotting
            || self.storage.wal_bytes() < self.compact_at
            || index <= self.storage.snapshot_index()
        {
            return Ok(());
        }
        let Some(meta) = self.node.snapshot_meta(index) else {
            return Ok(());
        };
        let writer = self.storage.begin_compaction(&meta)?;
        let (kv, done) = (self.kv.freeze(), self.to_self.clone());
        let worker = std::thread::Builder::new().name("snapshot".into());
        let started = worker.spawn(move || {
            let result = write_snapshot(kv, writer, index);
            // The driver may have stopped; nobody needs the snapshot then.
            let _ = done.send(Event::Snapshot(result));
        });
        match started {
            Ok(_) => self.snapshotting = true,
            Err(error) => {
                tracing::warn!(%error, "cannot start a snapshot, trying again later");
                self.compact_at = self.storage.wal_bytes() + self.config.snapshot_bytes / 4;
            }
        }
        Ok(())
    }

    /// Replaces the log up to a written snapshot (§7).
    fn compact(&mut self, snapshot: SnapshotFile) -> Result<(), DriverError> {
        self.snapshotting = false;
        self.settle()?;
        let started = Instant::now();
        let SnapshotFile {
            index,
            data,
            written,
        } = snapshot;
        if !self.storage.finish_compaction(written)? {
            tracing::info!(%index, "dropped a snapshot, the leader sent one meanwhile");
            return Ok(());
        }
        // The core forgets the entries only now that the snapshot counts.
        let bytes = data.len();
        self.step(Input::Compact { index, data })?;
        self.compact_at = self.storage.wal_bytes() + self.config.snapshot_bytes;
        let elapsed = started.elapsed();
        tracing::info!(node = %self.node.status().id, %index, bytes, ?elapsed, "stored a snapshot");
        self.settle()
    }

    /// Shows the new state to other threads and dials new members.
    fn publish(&mut self) {
        let status = self.node.status();
        if self.links_outdated || status.membership != self.linked {
            self.links_outdated = self.links.follow(&status.membership);
            self.linked = status.membership.clone();
        }
        let view = View {
            status,
            wal_bytes: self.storage.wal_bytes(),
            keys: self.kv.len(),
            expiring_keys: self.kv.expiring_len(),
        };
        *self.view.lock().unwrap_or_else(PoisonError::into_inner) = view;
    }
}

/// The slow part of taking a snapshot. Runs on its own thread.
fn write_snapshot(
    kv: FrozenKv,
    writer: SnapshotWriter,
    index: LogIndex,
) -> Result<SnapshotFile, DriverError> {
    let started = Instant::now();
    let data = kv
        .encode()
        .map_err(|source| DriverError::Snapshot { index, source })?;
    // Freeing the captured state can take a while, too.
    drop(kv);
    let encoded = started.elapsed();
    let written = writer.write(&data)?;
    let total = started.elapsed();
    tracing::debug!(%index, ?encoded, ?total, "wrote a snapshot");
    Ok(SnapshotFile {
        index,
        data,
        written,
    })
}

/// Encodes a command for the log. Every command goes through here, because
/// one that fits in no peer frame would block the log for good.
fn encode(command: &StampedCommand) -> Result<Vec<u8>, BackendError> {
    let data = command
        .encode()
        .map_err(|error| BackendError::Rejected(format!("ERR {error}")))?;
    if data.len() > MAX_COMMAND {
        let error = "ERR the command is too large to be replicated";
        return Err(BackendError::Rejected(error.into()));
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_that_fit_in_no_frame_are_refused() {
        let encode_keys = |count: usize| {
            encode(&StampedCommand {
                now_ms: u64::MAX,
                command: KvCommand::ExpireDue {
                    keys: vec![vec![0; 5 << 20].into(); count],
                },
            })
        };
        assert!(encode_keys(3).is_ok());
        assert!(matches!(encode_keys(4), Err(BackendError::Rejected(_))));
    }
}
