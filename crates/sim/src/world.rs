//! The simulated cluster: nodes, network, disks and clients under one virtual
//! clock.
//!
//! [`World::step`] handles exactly one event and then checks every invariant
//! that event could have broken. The world is single-threaded and touches no
//! clock, file or OS randomness, so `(seed, config)` and the calls made on it
//! fix the run completely, natively and in a browser.

use std::collections::{BTreeMap, BTreeSet};

use ferrokv_raft::{
    ConfChange, Config, ConfigError, DropReason, Entry, EntryPayload, Envelope, Input, LogIndex,
    Membership, NodeId, ProposalId, RaftNode, ReadId, Ready, Role, Status, Term, rng_from_seed,
};
use thiserror::Error;

use crate::clients::{ClientInput, ClientOutput, Clients, OpId, Outcome};
use crate::clock::SimClock;
use crate::config::ScenarioConfig;
use crate::disk::{Disk, WriteOp};
use crate::driver::{Action, Driver, Next};
use crate::invariants::{Checked, Checker, Violation, ViolationKind};
use crate::machine::{Command, Machine};
use crate::network::Network;
use crate::queue::EventQueue;
use crate::rng::SimRng;
use crate::trace::{Event, EventKind, MessageSummary, Trace};

/// A world cannot be built or a request makes no sense.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorldError {
    /// Fewer than 2 nodes. A lone node can lead the same term twice without
    /// harm, which the checks would report.
    #[error("a simulated cluster needs at least 2 nodes, got {0}")]
    TooFewNodes(u64),
    /// The Raft core rejected the settings.
    #[error(transparent)]
    Raft(#[from] ConfigError),
    /// Time per tick must be positive after clock drift.
    #[error("tick_ms must be larger than clock_drift_ms")]
    BadTick,
    /// No such node, or it is down.
    #[error("{0} is not running")]
    NotRunning(NodeId),
    /// An earlier step or this request broke an invariant.
    #[error(transparent)]
    Violation(#[from] Violation),
}

/// Something due at a later time. `life` guards against acting on a node that
/// has crashed since.
#[derive(Debug)]
enum Due {
    /// `epoch` tells the node's current chain of ticks from abandoned ones.
    Tick {
        node: NodeId,
        epoch: u64,
    },
    Deliver(Envelope),
    Synced {
        node: NodeId,
        life: u64,
    },
    Resume {
        node: NodeId,
        life: u64,
    },
    Restart {
        node: NodeId,
    },
    Fault,
    ConfChange,
    Flap {
        a: NodeId,
        b: NodeId,
        up: bool,
    },
    ClientTurn {
        client: u64,
    },
    ClientTimeout {
        op: OpId,
    },
}

/// Volatile state: everything a crash destroys.
#[derive(Debug)]
struct Running {
    raft: RaftNode,
    /// Status after the last step.
    status: Status,
    driver: Driver,
    machine: Machine,
    /// Writes this node appended as leader, by index.
    waiting_writes: BTreeMap<LogIndex, (Term, OpId)>,
    /// Confirmed reads that wait for the state machine.
    waiting_reads: Vec<(LogIndex, OpId)>,
    /// A snapshot is queued for the disk.
    compacting: bool,
}

/// What survives a crash, plus the running process if there is one.
#[derive(Debug)]
struct Node {
    id: NodeId,
    initial: Membership,
    disk: Disk,
    tick_ms: u64,
    clock_stopped_until: u64,
    /// Names the one live chain of tick events.
    tick_epoch: u64,
    /// Counts starts.
    life: u64,
    running: Option<Running>,
}

/// Counts of what a run actually did, to check that it exercised anything.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Messages delivered.
    pub delivered: u64,
    /// Messages lost.
    pub lost: u64,
    /// Crashes.
    pub crashes: u64,
    /// Crashes that interrupted a write.
    pub torn_writes: u64,
    /// Crashes that interrupted storing a received snapshot.
    pub torn_installs: u64,
    /// Snapshots received and restored.
    pub snapshots_installed: u64,
    /// Local compactions.
    pub compactions: u64,
    /// Membership changes that committed.
    pub conf_changes: u64,
    /// Those of them that began a joint change.
    pub joint_changes: u64,
    /// Reads answered by a leader of an old term while a newer one led.
    /// Correct with ReadIndex only if the read began before the newer
    /// leader's first write.
    pub reads_by_deposed: u64,
    /// Reads answered by a node that did not lead, after asking the leader.
    pub follower_reads: u64,
    /// Client operations answered.
    pub answered: u64,
}

/// A read-only view of one node.
#[derive(Debug, Clone, Copy)]
pub struct NodeView<'a> {
    /// The node.
    pub id: NodeId,
    /// Its Raft status, or `None` while it is down.
    pub status: Option<&'a Status>,
    /// Its state machine, or `None` while it is down.
    pub machine: Option<&'a Machine>,
    /// Its log in memory after the snapshot; empty while it is down.
    pub log: &'a [Entry],
    /// Its durable state.
    pub disk: &'a Disk,
}

/// A deterministic simulated cluster.
#[derive(Debug)]
pub struct World {
    config: ScenarioConfig,
    rng: SimRng,
    clock: SimClock,
    queue: EventQueue<Due>,
    network: Network,
    nodes: Vec<Node>,
    clients: Clients,
    checker: Checker,
    trace: Trace,
    stats: Stats,
    faults_active: bool,
    /// See `FaultConfig::shaky_leader_weight`.
    flap_on_election: Option<(NodeId, NodeId)>,
    /// Ids whose removal was proposed; they are never added again.
    retired: Vec<NodeId>,
    violation: Option<Violation>,
    setup: fn(&mut RaftNode),
}

impl World {
    /// Builds the cluster of `config` with every node running and an empty
    /// log.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is unusable.
    pub fn new(seed: u64, config: ScenarioConfig) -> Result<Self, WorldError> {
        Self::with_node_setup(seed, config, |_| {})
    }

    /// Like [`World::new`], calling `setup` on every node each time it
    /// starts. Tests use it to inject protocol bugs, which a restart clears.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is unusable.
    pub fn with_node_setup(
        seed: u64,
        config: ScenarioConfig,
        setup: fn(&mut RaftNode),
    ) -> Result<Self, WorldError> {
        if config.nodes < 2 {
            return Err(WorldError::TooFewNodes(config.nodes));
        }
        if config.tick_ms <= config.clock_drift_ms {
            return Err(WorldError::BadTick);
        }
        let mut rng = SimRng::new(seed);
        let voters = Membership::from_voters((1..=config.nodes).map(NodeId));
        let nodes = (1..=config.nodes + config.spare_nodes)
            .map(|id| Node {
                id: NodeId(id),
                initial: if id <= config.nodes {
                    voters.clone()
                } else {
                    Membership::default()
                },
                disk: Disk::default(),
                tick_ms: rng.between(
                    config.tick_ms - config.clock_drift_ms,
                    config.tick_ms + config.clock_drift_ms,
                ),
                clock_stopped_until: 0,
                tick_epoch: 0,
                life: 0,
                running: None,
            })
            .collect();
        let mut world = Self {
            rng,
            clock: SimClock::new(),
            queue: EventQueue::default(),
            network: Network::new(config.network),
            nodes,
            clients: Clients::new(config.clients.count),
            checker: Checker::new(config.checks),
            trace: Trace::new(config.trace_len),
            stats: Stats::default(),
            faults_active: config.faults.duration_ms > 0,
            flap_on_election: None,
            retired: Vec::new(),
            violation: None,
            setup,
            config,
        };
        for id in world.node_ids() {
            world.start(id)?;
        }
        for client in 0..world.config.clients.count {
            world.schedule_client(client);
        }
        world.schedule_fault();
        Ok(world)
    }

    /// Handles the next event. Returns `false` if nothing is scheduled.
    ///
    /// # Errors
    ///
    /// Returns the violation this event caused, and the same one on every
    /// later call.
    pub fn step(&mut self) -> Result<bool, Violation> {
        if let Some(violation) = &self.violation {
            return Err(violation.clone());
        }
        let Some((at, due)) = self.queue.pop() else {
            return Ok(false);
        };
        self.clock.advance(at.saturating_sub(self.clock.now()));
        let result = self.handle(due);
        self.remember(result)?;
        Ok(true)
    }

    /// Steps until virtual time `until` (events due at it included).
    ///
    /// # Errors
    ///
    /// Returns the first violation.
    pub fn run_until(&mut self, until: u64) -> Checked {
        while self.queue.next_at().is_some_and(|at| at <= until) {
            self.step()?;
        }
        self.clock.advance(until.saturating_sub(self.clock.now()));
        Ok(())
    }

    /// Runs for `ms` more virtual milliseconds.
    ///
    /// # Errors
    ///
    /// Returns the first violation.
    pub fn run_for(&mut self, ms: u64) -> Checked {
        self.run_until(self.clock.now().saturating_add(ms))
    }

    fn remember(&mut self, result: Checked) -> Checked {
        if let Err(violation) = &result
            && self.violation.is_none()
        {
            self.violation = Some(violation.clone());
        }
        result
    }

    // ---- Faults and requests from outside -------------------------------

    /// Crashes a node: volatile state is gone, and of a write in flight only
    /// a random prefix survives. Does nothing if it is down.
    ///
    /// # Errors
    ///
    /// Returns a violation if the interrupted write was malformed.
    pub fn kill(&mut self, node: NodeId) -> Checked {
        let result = self.crash(node);
        self.remember(result)
    }

    /// Starts a node from its durable state. Does nothing if it is up.
    ///
    /// # Errors
    ///
    /// Returns an error if the core refuses to start or does not resume from
    /// its durable state.
    pub fn restart(&mut self, node: NodeId) -> Result<(), WorldError> {
        let result = self.start(node);
        if let Err(WorldError::Violation(violation)) = &result {
            self.violation.get_or_insert_with(|| violation.clone());
        }
        result
    }

    /// Cuts the link from `from` to `to`, in that direction only. Messages
    /// already on their way are lost too.
    pub fn cut(&mut self, from: NodeId, to: NodeId) {
        self.network.cut(from, to);
        self.record(EventKind::Cut { from, to });
    }

    /// Makes later messages from `from` to `to` take `ms` longer, until the
    /// next [`World::heal`].
    pub fn slow_down(&mut self, from: NodeId, to: NodeId, ms: u64) {
        self.network.slow_down(from, to, ms);
        self.record(EventKind::SlowDown { from, to, ms });
    }

    /// Makes one direction of a link work normally again.
    pub fn mend(&mut self, from: NodeId, to: NodeId) {
        self.network.mend(from, to);
        self.record(EventKind::Mend { from, to });
    }

    /// Cuts both directions between `a` and `b`.
    pub fn partition(&mut self, a: NodeId, b: NodeId) {
        self.cut(a, b);
        self.cut(b, a);
    }

    /// Separates `group` from every other node.
    pub fn isolate(&mut self, group: &[NodeId]) {
        for other in self.node_ids() {
            if !group.contains(&other) {
                for &member in group {
                    self.partition(member, other);
                }
            }
        }
    }

    /// Restores every link.
    pub fn heal(&mut self) {
        self.network.heal();
        self.flap_on_election = None;
        self.record(EventKind::Heal);
    }

    /// Stops a node's clock for `ms`; it still handles messages.
    pub fn pause_clock(&mut self, node: NodeId, ms: u64) {
        let until = self.clock.now().saturating_add(ms);
        if let Some(n) = self.node_mut(node) {
            n.clock_stopped_until = until;
            self.record(EventKind::PauseClock { node, until });
        }
    }

    /// Lets a stopped clock run again. Its next tick comes at once.
    pub fn resume_clock(&mut self, node: NodeId) {
        let now = self.clock.now();
        let Some(n) = self.node_mut(node) else { return };
        if n.clock_stopped_until > now {
            n.clock_stopped_until = 0;
            // The pending tick waits for the old end of the pause: replace it.
            n.tick_epoch += 1;
            let epoch = n.tick_epoch;
            self.queue.push(now, Due::Tick { node, epoch });
        }
    }

    /// Feeds one extra clock tick to a node, also while its clock is
    /// stopped. For scripted scenarios that decide who times out.
    ///
    /// # Errors
    ///
    /// Returns the violation this caused.
    pub fn tick(&mut self, node: NodeId) -> Checked {
        self.record(EventKind::Tick { node });
        let result = self.input(node, Input::Tick);
        self.remember(result)
    }

    /// Proposes writing a new, unique value to `key` at `node`.
    ///
    /// # Errors
    ///
    /// Returns an error if the node is down, or the violation this caused.
    pub fn propose(&mut self, node: NodeId, key: u64) -> Result<OpId, WorldError> {
        self.require_running(node)?;
        let value = self.clients.next_op().0;
        let (op, result) = self.call(None, node, ClientInput::Put { key, value });
        self.remember(result)?;
        Ok(op)
    }

    /// Asks `node` for a linearizable read of `key`.
    ///
    /// # Errors
    ///
    /// Returns an error if the node is down, or the violation this caused.
    pub fn read(&mut self, node: NodeId, key: u64) -> Result<OpId, WorldError> {
        self.require_running(node)?;
        let (op, result) = self.call(None, node, ClientInput::Get { key });
        self.remember(result)?;
        Ok(op)
    }

    /// Proposes a membership change at `node`.
    ///
    /// # Errors
    ///
    /// Returns an error if the node is down, or the violation this caused.
    pub fn change_membership(
        &mut self,
        node: NodeId,
        change: ConfChange,
    ) -> Result<(), WorldError> {
        self.require_running(node)?;
        let result = self.propose_change(node, change);
        Ok(self.remember(result)?)
    }

    /// Asks the leader `from` to hand over to `to`.
    ///
    /// # Errors
    ///
    /// Returns an error if `from` is down, or the violation this caused.
    pub fn transfer_leader(&mut self, from: NodeId, to: NodeId) -> Result<(), WorldError> {
        self.require_running(from)?;
        self.record(EventKind::Transfer { from, to });
        let result = self.input(from, Input::TransferLeader { to });
        Ok(self.remember(result)?)
    }

    /// Snapshots `node`'s state machine and compacts its log up to there.
    ///
    /// # Errors
    ///
    /// Returns an error if the node is down, or the violation this caused.
    pub fn compact(&mut self, node: NodeId) -> Result<(), WorldError> {
        self.require_running(node)?;
        self.queue_compaction(node, 1);
        let result = self.pump(node);
        Ok(self.remember(result)?)
    }

    /// Starts another round of random faults after [`World::end_faults`].
    pub fn begin_faults(&mut self) {
        if !self.faults_active {
            self.faults_active = true;
            self.record(EventKind::FaultsBegin);
            self.network.make_unreliable(self.config.network);
            self.schedule_fault();
        }
    }

    /// Ends all faults: no more random ones, every link works and is
    /// reliable, stopped clocks run and every node is up. Clients go on.
    ///
    /// # Errors
    ///
    /// Returns an error if a node does not start.
    pub fn end_faults(&mut self) -> Result<(), WorldError> {
        self.faults_active = false;
        self.record(EventKind::FaultsEnd);
        self.network.make_reliable();
        self.heal();
        for id in self.node_ids() {
            self.resume_clock(id);
            self.restart(id)?;
        }
        Ok(())
    }

    // ---- Inspection ------------------------------------------------------

    /// Virtual time in ms.
    #[must_use]
    pub fn now(&self) -> u64 {
        self.clock.now()
    }

    /// The configuration of this run.
    #[must_use]
    pub fn config(&self) -> &ScenarioConfig {
        &self.config
    }

    /// Ids of every node, up or down.
    #[must_use]
    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.iter().map(|n| n.id).collect()
    }

    /// One node's state.
    #[must_use]
    pub fn node(&self, id: NodeId) -> Option<NodeView<'_>> {
        self.node_ref(id).map(view)
    }

    /// Every node's state, in id order.
    pub fn nodes(&self) -> impl Iterator<Item = NodeView<'_>> {
        self.nodes.iter().map(view)
    }

    /// The running leader with the highest term, if any.
    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter_map(|n| n.running.as_ref())
            .filter(|r| r.status.role == Role::Leader)
            .max_by_key(|r| r.status.term)
            .map(|r| r.status.id)
    }

    /// Messages on their way, with their delivery times, soonest first.
    #[must_use]
    pub fn in_flight(&self) -> Vec<(u64, MessageSummary)> {
        self.queue
            .in_order()
            .into_iter()
            .filter_map(|(at, due)| match due {
                Due::Deliver(envelope) => Some((at, envelope.into())),
                _ => None,
            })
            .collect()
    }

    /// Links that are cut, as (sender, receiver).
    pub fn cut_links(&self) -> impl Iterator<Item = (NodeId, NodeId)> + '_ {
        self.network.cut_links()
    }

    /// Every client operation and its outcome.
    #[must_use]
    pub fn clients(&self) -> &Clients {
        &self.clients
    }

    /// The invariant checker's global record.
    #[must_use]
    pub fn checker(&self) -> &Checker {
        &self.checker
    }

    /// The violation that stopped the run, if any.
    #[must_use]
    pub fn violation(&self) -> Option<&Violation> {
        self.violation.as_ref()
    }

    /// What the run did so far.
    #[must_use]
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Hash over every event so far: equal hashes mean identical runs.
    #[must_use]
    pub fn trace_hash(&self) -> u64 {
        self.trace.hash()
    }

    /// Number of events so far.
    #[must_use]
    pub fn event_count(&self) -> u64 {
        self.trace.count()
    }

    /// The last events, oldest first.
    pub fn recent_events(&self) -> impl Iterator<Item = &Event> {
        self.trace.recent()
    }

    /// Compares every running node's whole log with the checker's copy.
    ///
    /// # Errors
    ///
    /// Returns the first difference.
    pub fn check_all_logs(&mut self) -> Checked {
        let result = self.nodes.iter().try_for_each(|n| match &n.running {
            Some(r) => self.checker.check_full_log(n.id, r.raft.log_entries()),
            None => Ok(()),
        });
        self.remember(result)
    }

    /// Checks that everything clients saw so far is linearizable.
    ///
    /// # Errors
    ///
    /// Returns the counterexample.
    pub fn check_history(&mut self) -> Checked {
        let result = self.clients.check_linearizable();
        self.remember(result)
    }

    // ---- Events ----------------------------------------------------------

    fn handle(&mut self, due: Due) -> Checked {
        match due {
            Due::Tick { node, epoch } => self.on_tick(node, epoch),
            Due::Deliver(envelope) => self.on_deliver(envelope),
            Due::Synced { node, life } => {
                let Some(n) = self.node_in_life(node, life) else {
                    return Ok(());
                };
                let ops = n
                    .running
                    .as_mut()
                    .map(|r| r.driver.take_write())
                    .unwrap_or_default();
                let count = ops.len() as u64;
                write(n, ops)?;
                self.record(EventKind::Synced { node, ops: count });
                self.pump(node)
            }
            Due::Resume { node, life } => {
                let Some(n) = self.node_in_life(node, life) else {
                    return Ok(());
                };
                if let Some(r) = &mut n.running {
                    r.driver.resume();
                }
                self.pump(node)
            }
            Due::Restart { node } => match self.start(node) {
                Err(WorldError::Violation(violation)) => Err(violation),
                Err(other) => Err(ViolationKind::DriverContract.because(other.to_string())),
                Ok(()) => Ok(()),
            },
            Due::Flap { .. } if !self.faults_active => Ok(()),
            Due::Flap { a, b, up: false } => {
                self.partition(a, b);
                Ok(())
            }
            Due::Flap { a, b, up: true } => {
                self.mend(a, b);
                self.mend(b, a);
                Ok(())
            }
            Due::Fault | Due::ConfChange if !self.faults_active => Ok(()),
            Due::ConfChange => self.random_conf_change(self.leader()),
            Due::Fault => {
                self.schedule_fault();
                self.random_fault()
            }
            Due::ClientTurn { client } => self.client_turn(client),
            Due::ClientTimeout { op } => self.give_up(op),
        }
    }

    fn on_tick(&mut self, node: NodeId, epoch: u64) -> Checked {
        let now = self.clock.now();
        let Some(n) = self
            .node_mut(node)
            .filter(|n| n.tick_epoch == epoch && n.running.is_some())
        else {
            return Ok(());
        };
        if n.clock_stopped_until > now {
            let at = n.clock_stopped_until;
            self.queue.push(at, Due::Tick { node, epoch });
            return Ok(());
        }
        let at = now + n.tick_ms;
        self.queue.push(at, Due::Tick { node, epoch });
        self.record(EventKind::Tick { node });
        self.input(node, Input::Tick)
    }

    fn on_deliver(&mut self, envelope: Envelope) -> Checked {
        let summary = MessageSummary::from(&envelope);
        let (from, to) = (envelope.from, envelope.to);
        let up = self.node_ref(to).is_some_and(|n| n.running.is_some());
        if !up || !self.network.connected(from, to) {
            self.stats.lost += 1;
            self.record(EventKind::Lose(summary));
            return Ok(());
        }
        self.stats.delivered += 1;
        self.record(EventKind::Deliver(summary));
        self.input(to, Input::Message(envelope))
    }

    // ---- Nodes -----------------------------------------------------------

    fn start(&mut self, id: NodeId) -> Result<(), WorldError> {
        let seed = self.rng.next_seed();
        let phase = self.rng.below(self.config.tick_ms);
        let c = &self.config;
        let Some(node) = node_mut(&mut self.nodes, id) else {
            return Err(WorldError::NotRunning(id));
        };
        if node.running.is_some() {
            return Ok(());
        }
        let raft_config = Config {
            election_timeout_ticks: c.election_timeout_ticks,
            heartbeat_ticks: c.heartbeat_ticks,
            max_append_entries: c.max_append_entries,
            max_inflight_appends: c.max_inflight_appends,
            snapshot_chunk_bytes: c.snapshot_chunk_bytes,
            lease_ticks: c.lease_ticks,
            follower_reads: c.follower_reads,
            ..Config::new(id, node.initial.clone())
        };
        let machine = match &node.disk.state().snapshot {
            None => Machine::new(node.initial.clone()),
            Some(snapshot) => Machine::restore(snapshot).ok_or_else(|| {
                ViolationKind::StateMachineSafety
                    .because(format!("{id} has a damaged snapshot on disk"))
            })?,
        };
        let mut raft = RaftNode::new(raft_config, node.disk.state().clone(), rng_from_seed(seed))?;
        (self.setup)(&mut raft);
        let status = raft.status();
        self.checker
            .on_start(&status, raft.log_entries(), &node.disk)?;
        node.life += 1;
        node.running = Some(Running {
            raft,
            status,
            driver: Driver::default(),
            machine,
            waiting_writes: BTreeMap::new(),
            waiting_reads: Vec::new(),
            compacting: false,
        });
        node.tick_epoch += 1;
        let epoch = node.tick_epoch;
        let at = self.clock.now() + phase;
        self.queue.push(at, Due::Tick { node: id, epoch });
        self.record(EventKind::Start { node: id });
        Ok(())
    }

    fn crash(&mut self, id: NodeId) -> Checked {
        let Some(node) = node_mut(&mut self.nodes, id) else {
            return Ok(());
        };
        let Some(mut running) = node.running.take() else {
            return Ok(());
        };
        let mut ops = running.driver.take_write();
        let total = ops.len() as u64;
        let installing = ops
            .iter()
            .any(|op| matches!(op, WriteOp::InstallSnapshot(_)));
        // Losing nothing or everything are the most telling cases.
        let kept = match self.rng.below(3) {
            0 => 0,
            1 => total,
            _ => self.rng.between(0, total),
        };
        ops.truncate(usize::try_from(kept).unwrap_or(usize::MAX));
        write(node, ops)?;
        self.checker.on_crash(id);
        self.stats.crashes += 1;
        self.stats.torn_writes += u64::from(total > 0);
        self.stats.torn_installs += u64::from(installing);
        self.record(EventKind::Crash {
            node: id,
            kept,
            lost: total - kept,
        });
        for op in self.clients.pending_at(id) {
            self.finish(op, Outcome::Unknown)?;
        }
        Ok(())
    }

    /// Crashes a node as part of a random fault and schedules its restart.
    fn crash_for_a_while(&mut self, node: NodeId) -> Checked {
        self.crash(node)?;
        let downtime = self.rng.between(0, self.config.faults.max_downtime_ms);
        self.queue
            .push(self.clock.now() + downtime, Due::Restart { node });
        Ok(())
    }

    fn crash_point(&mut self) -> bool {
        self.faults_active && self.rng.chance(self.config.faults.crash_point_permille)
    }

    /// Feeds one input to a node and does everything that can happen at once.
    fn input(&mut self, id: NodeId, input: Input) -> Checked {
        self.raft_step(id, input)?;
        self.pump(id)
    }

    /// Runs the core for one input, checks the result and queues its output.
    fn raft_step(&mut self, id: NodeId, input: Input) -> Checked {
        let Some(running) = running_mut(&mut self.nodes, id) else {
            return Ok(());
        };
        let mut ready = running.raft.step(input);
        let status = running.raft.status();
        let before = std::mem::replace(&mut running.status, status);

        let nodes = &self.nodes;
        let Some(running) = node_ref(nodes, id).and_then(|n| n.running.as_ref()) else {
            return Ok(());
        };
        let status = &running.status;
        let (role, term, commit) = (status.role, status.term, status.commit_index);
        if (role, term) != (before.role, before.term) {
            self.trace.record(
                self.clock.now(),
                EventKind::Became {
                    node: id,
                    role,
                    term,
                },
            );
        }
        if commit != before.commit_index {
            self.trace.record(
                self.clock.now(),
                EventKind::Commit {
                    node: id,
                    index: commit,
                },
            );
        }
        self.checker
            .on_step(status, running.raft.log_entries(), &ready, |n, i, t| {
                node_ref(nodes, n).is_some_and(|n| n.disk.holds(i, t))
            })?;
        // Before a new leader has committed anything, changes are dangerous
        // (thesis §4.1, the bug found in 2015).
        if role == Role::Leader
            && before.role != Role::Leader
            && self.config.faults.conf_change_weight > 0
            && self.rng.chance(500)
        {
            self.queue.push(self.clock.now(), Due::ConfChange);
        }
        if role == Role::PreCandidate && self.flap_on_election.is_some_and(|(_, b)| b == id) {
            self.flap_link();
        }
        self.take_answers(id, &mut ready)?;
        if let Some(running) = running_mut(&mut self.nodes, id) {
            running.driver.submit(ready);
        }
        Ok(())
    }

    /// Handles what a step says about proposals and reads. None of it waits
    /// for the disk.
    fn take_answers(&mut self, id: NodeId, ready: &mut Ready) -> Checked {
        for accepted in std::mem::take(&mut ready.accepted) {
            let op = OpId(accepted.id.0);
            let Some(running) = running_mut(&mut self.nodes, id) else {
                return Ok(());
            };
            let base = running.status.snapshot_index.0;
            let entry = accepted
                .index
                .0
                .checked_sub(base + 1)
                .and_then(|i| running.raft.log_entries().get(usize::try_from(i).ok()?));
            let right = entry.is_some_and(|e| {
                e.term == accepted.term
                    && match &e.payload {
                        EntryPayload::Command(data) => {
                            Command::decode(data).is_some_and(|c| c.op == op.0)
                        }
                        EntryPayload::Config(_) => self.clients.op(op).is_none(),
                        EntryPayload::Noop => false,
                    }
            });
            if !right {
                return Err(ViolationKind::DriverContract.because(format!(
                    "{id} reported {accepted:?}, but its log has {entry:?} there"
                )));
            }
            running
                .waiting_writes
                .insert(accepted.index, (accepted.term, op));
        }
        for (proposal, reason) in std::mem::take(&mut ready.dropped_proposals) {
            self.refuse(OpId(proposal.0), reason)?;
        }
        for (read, reason) in std::mem::take(&mut ready.dropped_reads) {
            self.refuse(OpId(read.0), reason)?;
        }
        if !ready.read_states.is_empty() {
            if let Some(running) = running_mut(&mut self.nodes, id) {
                let reads = std::mem::take(&mut ready.read_states);
                running
                    .waiting_reads
                    .extend(reads.into_iter().map(|r| (r.index, OpId(r.id.0))));
            }
            self.serve_reads(id)?;
        }
        Ok(())
    }

    /// Lets a node's driver work until it has to wait.
    fn pump(&mut self, id: NodeId) -> Checked {
        loop {
            let Some(running) = running_mut(&mut self.nodes, id) else {
                return Ok(());
            };
            let next = running.driver.next_step();
            match next {
                Next::Idle | Next::Busy => return Ok(()),
                Next::Write => {
                    let installs = running.driver.installs_next();
                    let group = self.rng.between(1, running.driver.queued());
                    running.driver.begin_write(group);
                    let install_crash = installs
                        && self.faults_active
                        && self.rng.chance(self.config.faults.install_crash_permille);
                    if install_crash || self.crash_point() {
                        return self.crash_for_a_while(id);
                    }
                    let d = &self.config.disk;
                    let done = self.rng.between(d.min_fsync_ms, d.max_fsync_ms);
                    let life = self.life(id);
                    self.queue
                        .push(self.clock.now() + done, Due::Synced { node: id, life });
                    return Ok(());
                }
                Next::Act(action) => {
                    if self.crash_point() {
                        return self.crash_for_a_while(id);
                    }
                    if self.rng.chance(self.config.disk.stall_permille) {
                        let stall = self.rng.between(0, self.config.disk.max_stall_ms);
                        let life = self.life(id);
                        self.queue
                            .push(self.clock.now() + stall, Due::Resume { node: id, life });
                        if let Some(running) = running_mut(&mut self.nodes, id) {
                            running.driver.stall(action);
                        }
                        return Ok(());
                    }
                    self.act(id, action)?;
                }
            }
        }
    }

    fn act(&mut self, id: NodeId, action: Action) -> Checked {
        match action {
            Action::Restore(snapshot) => {
                let Some(machine) = Machine::restore(&snapshot) else {
                    return Err(ViolationKind::StateMachineSafety
                        .because(format!("{id} received a damaged snapshot")));
                };
                let (index, digest) = (machine.applied(), machine.digest());
                self.record(EventKind::Restore { node: id, index });
                self.checker.on_restore(id, index, digest)?;
                self.stats.snapshots_installed += 1;
                if let Some(running) = running_mut(&mut self.nodes, id) {
                    running.machine = machine;
                    // The outcome of writes the snapshot jumped over cannot
                    // be told; their clients time out.
                    running.waiting_writes = running.waiting_writes.split_off(&index.next());
                }
                self.serve_reads(id)
            }
            Action::Send(messages) => messages
                .into_iter()
                .try_for_each(|envelope| self.send(id, envelope)),
            Action::Persisted { index, term } => {
                self.raft_step(id, Input::Persisted { index, term })
            }
            Action::Apply(entries) => self.apply(id, &entries),
            Action::Compacted { index, data } => {
                let Some(running) = running_mut(&mut self.nodes, id) else {
                    return Ok(());
                };
                running.compacting = false;
                if running.status.snapshot_index >= index {
                    // A snapshot from the leader overtook this one.
                    return Ok(());
                }
                self.stats.compactions += 1;
                self.record(EventKind::Compact { node: id, index });
                let data = std::sync::Arc::unwrap_or_clone(data);
                self.raft_step(id, Input::Compact { index, data })
            }
        }
    }

    fn send(&mut self, id: NodeId, envelope: Envelope) -> Checked {
        let (from, to) = (envelope.from, envelope.to);
        let Some(node) = node_ref(&self.nodes, id) else {
            return Ok(());
        };
        if from != id || to == id || node_ref(&self.nodes, to).is_none() {
            return Err(ViolationKind::DriverContract
                .because(format!("{id} sent a message to nowhere: {envelope:?}")));
        }
        self.checker.on_send(&envelope, &node.disk)?;
        let now = self.clock.now();
        match self.network.route(from, to, &mut self.rng) {
            [None, None] => {
                self.stats.lost += 1;
                self.record(EventKind::Lose((&envelope).into()));
            }
            [first, second] => {
                if let (Some(_), Some(delay)) = (first, second) {
                    self.queue.push(now + delay, Due::Deliver(envelope.clone()));
                }
                if let Some(delay) = first.or(second) {
                    self.queue.push(now + delay, Due::Deliver(envelope));
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, id: NodeId, entries: &[Entry]) -> Checked {
        for entry in entries {
            let Some(running) = running_mut(&mut self.nodes, id) else {
                return Ok(());
            };
            running.machine.apply(entry);
            let digest = running.machine.digest();
            let waiting = running.waiting_writes.remove(&entry.index);
            self.record(EventKind::Apply {
                node: id,
                index: entry.index,
                term: entry.term,
            });
            let first = self.checker.on_apply(id, entry, digest)?;
            if first && matches!(entry.payload, EntryPayload::Config(_)) {
                self.stats.conf_changes += 1;
            }
            if first && matches!(&entry.payload, EntryPayload::Config(m) if m.is_joint()) {
                self.stats.joint_changes += 1;
            }
            if first && let EntryPayload::Command(data) = &entry.payload {
                let Some(command) = Command::decode(data) else {
                    return Err(ViolationKind::ClientContract
                        .because(format!("damaged command in {entry:?}")));
                };
                self.clients.committed(OpId(command.op), entry.index)?;
            }
            if let Some((term, op)) = waiting {
                if term == entry.term {
                    self.answer(op, ClientOutput::Written)?;
                    let client = self.clients.op(op).and_then(|o| o.client);
                    self.clients.set_leader_hint(client, Some(id));
                } else {
                    self.finish(op, Outcome::Failed)?;
                }
            }
            self.serve_reads(id)?;
        }
        if let Some(last) = entries.last() {
            self.raft_step(id, Input::Applied { index: last.index })?;
        }
        if let Some(after) = self.config.compact_after {
            // A random threshold moves the compaction points around.
            let after = self.rng.between(1, after.saturating_mul(2));
            self.queue_compaction(id, after);
        }
        Ok(())
    }

    /// Queues a snapshot if at least `after` entries were applied since the
    /// last one.
    fn queue_compaction(&mut self, id: NodeId, after: u64) {
        let Some(node) = node_mut(&mut self.nodes, id) else {
            return;
        };
        let durable = node.disk.snapshot_index().0;
        let Some(running) = &mut node.running else {
            return;
        };
        let applied = running.machine.applied().0;
        if !running.compacting && applied >= durable.saturating_add(after.max(1)) {
            running.compacting = true;
            running.driver.submit_compaction(running.machine.snapshot());
        }
    }

    // ---- Clients ---------------------------------------------------------

    fn schedule_client(&mut self, client: u64) {
        let think = self.rng.between(0, self.config.clients.max_think_ms);
        self.queue
            .push(self.clock.now() + think, Due::ClientTurn { client });
    }

    fn client_turn(&mut self, client: u64) -> Checked {
        if self.clients.is_busy(client) {
            return Ok(());
        }
        let up: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|n| n.running.is_some())
            .map(|n| n.id)
            .collect();
        let hint = self.clients.take_leader_hint(client);
        let target = match hint.filter(|h| up.contains(h)) {
            Some(node) => Some(node),
            None => self.rng.pick(&up),
        };
        let Some(node) = target else {
            self.schedule_client(client);
            return Ok(());
        };
        let key = self.rng.below(self.config.clients.keys);
        let only_reads = client < self.config.clients.readers;
        let input = if only_reads || self.rng.chance(self.config.clients.read_permille) {
            ClientInput::Get { key }
        } else {
            let value = self.clients.next_op().0;
            ClientInput::Put { key, value }
        };
        // The hint is about writes; any node can serve these.
        let spread = self.config.follower_reads && matches!(input, ClientInput::Get { .. });
        let node = if spread {
            self.rng.pick(&up).unwrap_or(node)
        } else {
            node
        };
        let (op, result) = self.call(Some(client), node, input);
        result?;
        if self.clients.op(op).map(|o| o.outcome) == Some(Outcome::Pending) {
            let at = self.clock.now() + self.config.clients.timeout_ms;
            self.queue.push(at, Due::ClientTimeout { op });
        }
        Ok(())
    }

    fn call(&mut self, client: Option<u64>, node: NodeId, input: ClientInput) -> (OpId, Checked) {
        let op = self.clients.next_op();
        let read = matches!(input, ClientInput::Get { .. });
        let at = self.record(EventKind::Call {
            op: op.0,
            node,
            read,
        });
        self.clients.begin(client, node, input, at);
        let request = match input {
            ClientInput::Put { key, .. } => Input::Propose {
                id: ProposalId(op.0),
                data: Command { op: op.0, key }.encode(),
            },
            ClientInput::Get { .. } => Input::ReadIndex { id: ReadId(op.0) },
        };
        (op, self.input(node, request))
    }

    fn give_up(&mut self, op: OpId) -> Checked {
        if self.clients.op(op).map(|o| o.outcome) == Some(Outcome::Pending) {
            self.finish(op, Outcome::Unknown)?;
        }
        Ok(())
    }

    fn refuse(&mut self, op: OpId, reason: DropReason) -> Checked {
        let client = self.clients.op(op).and_then(|o| o.client);
        if let DropReason::NotLeader { leader_hint } = reason {
            self.clients.set_leader_hint(client, leader_hint);
        }
        self.finish(op, Outcome::Failed)
    }

    fn answer(&mut self, op: OpId, output: ClientOutput) -> Checked {
        let value = match output {
            ClientOutput::Written => op.0,
            ClientOutput::Value(value) => value.unwrap_or(0),
        };
        let at = self.record(EventKind::Return { op: op.0, value });
        if self.settle(op, Outcome::Done { output, at })? {
            self.stats.answered += 1;
        }
        Ok(())
    }

    fn finish(&mut self, op: OpId, outcome: Outcome) -> Checked {
        match outcome {
            Outcome::Failed => {
                self.record(EventKind::Refused { op: op.0 });
            }
            Outcome::Unknown => {
                self.record(EventKind::Unknown { op: op.0 });
            }
            Outcome::Pending | Outcome::Done { .. } => {}
        }
        self.settle(op, outcome).map(|_| ())
    }

    fn settle(&mut self, op: OpId, outcome: Outcome) -> Result<bool, Violation> {
        let was_pending = self.clients.finish(op, outcome)?;
        if was_pending && let Some(client) = self.clients.op(op).and_then(|o| o.client) {
            self.schedule_client(client);
        }
        Ok(was_pending)
    }

    /// Answers the confirmed reads whose index the state machine has reached.
    fn serve_reads(&mut self, id: NodeId) -> Checked {
        let Some(running) = running_mut(&mut self.nodes, id) else {
            return Ok(());
        };
        if running.waiting_reads.is_empty() {
            return Ok(());
        }
        let applied = running.machine.applied();
        let follower = self.config.follower_reads && running.status.role != Role::Leader;
        let mut answers = Vec::new();
        let (machine, clients) = (&running.machine, &self.clients);
        running.waiting_reads.retain(|&(index, op)| {
            if index > applied {
                return true;
            }
            if let Some(record) = clients.op(op) {
                answers.push((op, machine.get(record.input.key())));
            }
            false
        });
        if follower {
            self.stats.follower_reads += answers.len() as u64;
        } else if self.leader().is_some_and(|leader| leader != id) {
            self.stats.reads_by_deposed += answers.len() as u64;
        }
        for (op, value) in answers {
            self.answer(op, ClientOutput::Value(value))?;
            if !follower {
                let client = self.clients.op(op).and_then(|o| o.client);
                self.clients.set_leader_hint(client, Some(id));
            }
        }
        Ok(())
    }

    // ---- Random faults ---------------------------------------------------

    fn schedule_fault(&mut self) {
        if self.faults_active {
            let gap = self.rng.between(1, self.config.faults.max_gap_ms);
            self.queue.push(self.clock.now() + gap, Due::Fault);
        }
    }

    fn random_fault(&mut self) -> Checked {
        let f = self.config.faults;
        let weights = [
            f.crash_weight,
            f.partition_weight,
            f.pause_weight,
            f.transfer_weight,
            f.conf_change_weight,
            f.shaky_leader_weight,
        ];
        let total = weights.iter().sum();
        if total == 0 {
            return Ok(());
        }
        let mut roll = self.rng.below(total);
        let mut choice = 0;
        for weight in weights {
            if roll < weight {
                break;
            }
            roll -= weight;
            choice += 1;
        }
        let ids = self.node_ids();
        let leader = self.leader();
        // Faults that hit the leader are the interesting ones.
        let victim = if self.rng.chance(500) { leader } else { None };
        let Some(victim) = victim.or_else(|| self.rng.pick(&ids)) else {
            return Ok(());
        };
        match choice {
            0 => self.crash_for_a_while(victim),
            1 => {
                self.random_partition(victim, &ids);
                Ok(())
            }
            2 => {
                let ms = self.rng.between(1, f.max_pause_ms);
                self.pause_clock(victim, ms);
                Ok(())
            }
            3 => {
                let to = self.rng.pick(&ids);
                match (leader, to) {
                    (Some(from), Some(to)) if from != to => {
                        self.record(EventKind::Transfer { from, to });
                        self.input(from, Input::TransferLeader { to })
                    }
                    _ => Ok(()),
                }
            }
            4 => {
                // The second one must wait for the first (thesis §4.1).
                if self.rng.chance(500) {
                    self.queue.push(self.clock.now(), Due::ConfChange);
                }
                self.random_conf_change(leader)
            }
            _ => {
                self.shake_leader(leader.unwrap_or(victim), ids);
                Ok(())
            }
        }
    }

    fn random_partition(&mut self, victim: NodeId, ids: &[NodeId]) {
        match self.rng.below(6) {
            0 => self.heal(),
            1 => {
                self.heal();
                self.isolate(&[victim]);
            }
            2 => {
                self.heal();
                let group: Vec<NodeId> = ids
                    .iter()
                    .copied()
                    .filter(|_| self.rng.chance(500))
                    .collect();
                self.isolate(&group);
            }
            // One-way failures add up until the next heal.
            3 => {
                if let Some(to) = self.rng.pick(ids).filter(|to| *to != victim) {
                    self.cut(victim, to);
                }
            }
            // Every direction of every link on its own.
            4 => {
                self.heal();
                for &from in ids {
                    for &to in ids.iter().filter(|to| **to != from) {
                        if self.rng.chance(300) {
                            self.cut(from, to);
                        }
                    }
                }
            }
            _ => {
                let outgoing = self.rng.chance(500);
                for &other in ids.iter().filter(|id| **id != victim) {
                    if outgoing {
                        self.cut(victim, other);
                    } else {
                        self.cut(other, victim);
                    }
                }
            }
        }
    }

    /// See `FaultConfig::shaky_leader_weight`.
    fn shake_leader(&mut self, leader: NodeId, mut others: Vec<NodeId>) {
        others.retain(|id| *id != leader);
        self.heal();
        for _ in 0..others.len() / 2 {
            if let Some(cut_off) = self.rng.pick(&others) {
                others.retain(|id| *id != cut_off);
                self.partition(leader, cut_off);
            }
        }
        let Some(flapping) = self.rng.pick(&others) else {
            return;
        };
        self.partition(leader, flapping);
        self.flap_on_election = Some((leader, flapping));
    }

    /// The cut-off follower campaigns: lets the link that was waiting for it
    /// work for about one heartbeat.
    fn flap_link(&mut self) {
        let Some((a, b)) = self.flap_on_election.take() else {
            return;
        };
        let delay = self.config.network.max_delay_ms;
        let up = self.clock.now() + self.rng.between(0, delay);
        // Long enough for one heartbeat, rarely for the answer to the next.
        let heartbeat = self.config.heartbeat_ticks * self.config.tick_ms;
        let down = up + delay + self.rng.between(heartbeat, 2 * heartbeat);
        self.queue.push(up, Due::Flap { a, b, up: true });
        self.queue.push(down, Due::Flap { a, b, up: false });
    }

    /// Proposes a change that keeps the cluster between 3 and 5 voters.
    fn random_conf_change(&mut self, leader: Option<NodeId>) -> Checked {
        let Some(leader) = leader else { return Ok(()) };
        let Some(status) = self.node(leader).and_then(|n| n.status) else {
            return Ok(());
        };
        let voters: Vec<NodeId> = status.membership.voters.keys().copied().collect();
        let learners: Vec<NodeId> = status.membership.learners.keys().copied().collect();
        let joint = self.config.faults.joint_permille;
        // Like an operator, choose among nodes that keep up. Learners that do
        // not are proposed for promotion below, and refused.
        let mut members = voters.clone();
        members.extend(learners.iter().filter(|&id| {
            let index = status.match_index.iter().find(|(peer, _)| peer == id);
            index.is_some_and(|(_, index)| index.0 + 8 >= status.last_index.0)
        }));
        // Three voters alone leave nothing to choose.
        if joint > 0 && members.len() > 3 && self.rng.chance(joint) {
            // Any 3 to 5 of them, so sometimes nobody stays.
            let mut ids = BTreeSet::new();
            for _ in 0..self.rng.between(3, 5) {
                if let Some(id) = self.rng.pick(&members) {
                    members.retain(|&other| other != id);
                    ids.insert(id);
                }
            }
            return self.propose_change(leader, ConfChange::SetVoters(ids));
        }
        let fresh: Vec<NodeId> = self
            .nodes
            .iter()
            .map(|n| n.id)
            .filter(|id| {
                !voters.contains(id) && !learners.contains(id) && !self.retired.contains(id)
            })
            .collect();
        let grow = voters.len() < 5 && (voters.len() <= 3 || self.rng.chance(500));
        // Several learners at a time only help joint changes.
        let more = joint > 0 && learners.len() < 3 && !fresh.is_empty() && self.rng.chance(700);
        let change = if let Some(id) = self.rng.pick(&learners).filter(|_| !more) {
            if voters.len() < 5 && self.rng.chance(800) {
                Some(ConfChange::Promote(id))
            } else {
                Some(ConfChange::Remove(id))
            }
        } else if (grow || more) && !fresh.is_empty() {
            self.rng.pick(&fresh).map(|id| ConfChange::AddLearner {
                id,
                addr: format!("sim-{}", id.0),
            })
        } else if voters.len() > 3 {
            self.rng.pick(&voters).map(ConfChange::Remove)
        } else {
            None
        };
        match change {
            Some(change) => self.propose_change(leader, change),
            None => Ok(()),
        }
    }

    fn propose_change(&mut self, node: NodeId, change: ConfChange) -> Checked {
        let (subject, code) = match &change {
            ConfChange::AddLearner { id, .. } => (*id, 0),
            ConfChange::Promote(id) => (*id, 1),
            ConfChange::Remove(id) => (*id, 2),
            ConfChange::SetVoters(ids) => (ids.first().copied().unwrap_or(NodeId(0)), 3),
        };
        let leaving: Vec<NodeId> = match &change {
            ConfChange::Remove(id) => vec![*id],
            ConfChange::SetVoters(ids) => {
                let status = self.node(node).and_then(|n| n.status);
                let voters = status.iter().flat_map(|s| s.membership.voters.keys());
                voters.copied().filter(|id| !ids.contains(id)).collect()
            }
            ConfChange::AddLearner { .. } | ConfChange::Promote(_) => vec![],
        };
        for id in leaving {
            if !self.retired.contains(&id) {
                self.retired.push(id);
            }
        }
        let seq = self.record(EventKind::ConfChange {
            node,
            subject,
            change: code,
        });
        // Far above every operation id, so the two never meet.
        let id = ProposalId(u64::MAX - seq);
        self.input(node, Input::ProposeConfChange { id, change })
    }

    // ---- Helpers ---------------------------------------------------------

    fn record(&mut self, kind: EventKind) -> u64 {
        self.trace.record(self.clock.now(), kind)
    }

    fn require_running(&self, id: NodeId) -> Result<(), WorldError> {
        if let Some(violation) = &self.violation {
            return Err(violation.clone().into());
        }
        match self.node_ref(id) {
            Some(node) if node.running.is_some() => Ok(()),
            _ => Err(WorldError::NotRunning(id)),
        }
    }

    fn node_ref(&self, id: NodeId) -> Option<&Node> {
        node_ref(&self.nodes, id)
    }

    fn node_mut(&mut self, id: NodeId) -> Option<&mut Node> {
        node_mut(&mut self.nodes, id)
    }

    fn node_in_life(&mut self, id: NodeId, life: u64) -> Option<&mut Node> {
        self.node_mut(id)
            .filter(|n| n.life == life && n.running.is_some())
    }

    fn life(&self, id: NodeId) -> u64 {
        self.node_ref(id).map_or(0, |n| n.life)
    }
}

/// Node ids are `1..=n`, in order.
fn node_ref(nodes: &[Node], id: NodeId) -> Option<&Node> {
    nodes.get(usize::try_from(id.0.checked_sub(1)?).ok()?)
}

fn node_mut(nodes: &mut [Node], id: NodeId) -> Option<&mut Node> {
    nodes.get_mut(usize::try_from(id.0.checked_sub(1)?).ok()?)
}

fn running_mut(nodes: &mut [Node], id: NodeId) -> Option<&mut Running> {
    node_mut(nodes, id)?.running.as_mut()
}

fn write(node: &mut Node, ops: Vec<WriteOp>) -> Checked {
    node.disk.write(ops).map_err(|what| {
        ViolationKind::DriverContract.because(format!("{} wrote nonsense: {what}", node.id))
    })
}

fn view(node: &Node) -> NodeView<'_> {
    let running = node.running.as_ref();
    NodeView {
        id: node.id,
        status: running.map(|r| &r.status),
        machine: running.map(|r| &r.machine),
        log: running.map_or(&[], |r| r.raft.log_entries()),
        disk: &node.disk,
    }
}
