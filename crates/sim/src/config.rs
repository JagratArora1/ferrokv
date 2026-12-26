//! What a simulated run looks like: cluster size, timing, faults, clients.
//!
//! Every feature is a field, so later milestones (compaction, membership
//! changes, reads) switch on in the same world instead of needing their own.
//! Probabilities are in permille (1/1000).

use crate::rng::SimRng;

/// Message delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetworkConfig {
    /// Shortest delivery delay in ms.
    pub min_delay_ms: u64,
    /// Longest ordinary delay in ms. A range wider than a tick reorders
    /// messages.
    pub max_delay_ms: u64,
    /// Chance that a message is held back much longer than usual.
    pub slow_permille: u64,
    /// Longest delay of a held-back message in ms. Above the election
    /// timeout, messages of past terms arrive in later ones.
    pub slow_max_ms: u64,
    /// Chance that a message is lost.
    pub drop_permille: u64,
    /// Chance that a message is delivered twice.
    pub duplicate_permille: u64,
}

/// Storage timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskConfig {
    /// Shortest fsync in ms.
    pub min_fsync_ms: u64,
    /// Longest fsync in ms.
    pub max_fsync_ms: u64,
    /// Chance that the driver stalls before any one step of the persistence
    /// contract, so other inputs reach the core in between.
    pub stall_permille: u64,
    /// Longest stall in ms.
    pub max_stall_ms: u64,
}

/// Random faults, drawn from the seed until `duration_ms`.
///
/// The `*_weight` fields say how often each fault is picked relative to the
/// others; 0 turns a fault off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultConfig {
    /// How long faults keep happening in each round. The network and crash
    /// points turn reliable afterwards.
    pub duration_ms: u64,
    /// How often faults happen and then end, with a progress check each time.
    /// A node that is stuck only until the next election is seen only if the
    /// cluster calms down before that.
    pub rounds: u64,
    /// Longest gap between two scheduled faults in ms.
    pub max_gap_ms: u64,
    /// Kill a node (half the time the leader).
    pub crash_weight: u64,
    /// Change which links work.
    pub partition_weight: u64,
    /// Cut the leader off from all but too few followers to form a majority,
    /// and restore one more link for a moment when the follower behind it
    /// campaigns. That follower meets the old leader and an election at once.
    pub shaky_leader_weight: u64,
    /// Stop a node's clock while it keeps handling messages.
    pub pause_weight: u64,
    /// Ask the leader to hand over (thesis §3.10).
    pub transfer_weight: u64,
    /// Propose membership changes (thesis §4.1), often two in a row. If this
    /// is on, new leaders often get one at once, too.
    pub conf_change_weight: u64,
    /// Chance that a membership change replaces several voters at once with
    /// joint consensus (thesis §4.3).
    pub joint_permille: u64,
    /// Chance of a crash right before any one step of the persistence
    /// contract, or in the middle of a write.
    pub crash_point_permille: u64,
    /// Chance of a crash while a received snapshot is being stored. Separate,
    /// because these writes are rare.
    pub install_crash_permille: u64,
    /// Longest downtime after a crash in ms.
    pub max_downtime_ms: u64,
    /// Longest clock pause in ms.
    pub max_pause_ms: u64,
}

/// Simulated clients. Each has one operation in flight at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfig {
    /// Number of clients.
    pub count: u64,
    /// How many of them only read. A client stays with a node that answers,
    /// so these keep asking a deposed leader for as long as it replies.
    pub readers: u64,
    /// Number of distinct keys they use.
    pub keys: u64,
    /// Share of operations that are linearizable reads (needs `ReadIndex`).
    pub read_permille: u64,
    /// Longest pause between two operations of one client in ms.
    pub max_think_ms: u64,
    /// When a client gives up; the outcome is then unknown.
    pub timeout_ms: u64,
}

/// Which optional checks run. Raft's five safety properties (Figure 3) are
/// always checked and have no switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checks {
    /// One vote per node and term, seen in the messages sent (§5.2).
    pub votes: bool,
    /// A new commit is durable on a majority and ends in the leader's term
    /// (§5.4.2).
    pub commit_rules: bool,
}

/// Everything about a run except its seed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScenarioConfig {
    /// Voters the cluster starts with (ids `1..=nodes`), at least 2.
    pub nodes: u64,
    /// Further nodes that start empty and can be added at runtime.
    pub spare_nodes: u64,
    /// Virtual milliseconds per Raft tick.
    pub tick_ms: u64,
    /// Each node's tick lasts `tick_ms` plus or minus up to this much, fixed
    /// for the run: bounded clock drift.
    pub clock_drift_ms: u64,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub election_timeout_ticks: u64,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub heartbeat_ticks: u64,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub max_append_entries: usize,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub max_inflight_appends: usize,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub snapshot_chunk_bytes: usize,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub lease_ticks: Option<u64>,
    /// Raft setting, see `ferrokv_raft::Config`.
    pub follower_reads: bool,
    /// Message delivery.
    pub network: NetworkConfig,
    /// Storage timing.
    pub disk: DiskConfig,
    /// Random faults.
    pub faults: FaultConfig,
    /// Simulated clients.
    pub clients: ClientConfig,
    /// Snapshot and compact once about this many entries were applied since
    /// the last snapshot (§7): a random number up to twice as many. `None`
    /// never compacts.
    pub compact_after: Option<u64>,
    /// After faults end, how long the cluster has to make progress.
    pub liveness_budget_ms: u64,
    /// Optional checks.
    pub checks: Checks,
    /// How many recent events a failure report shows.
    pub trace_len: usize,
}

impl ScenarioConfig {
    /// A healthy cluster without random faults or clients: the base for
    /// hand-written scenarios and for driving the world by hand.
    #[must_use]
    pub fn quiet(nodes: u64) -> Self {
        Self {
            nodes,
            spare_nodes: 0,
            tick_ms: 10,
            clock_drift_ms: 0,
            election_timeout_ticks: 10,
            heartbeat_ticks: 2,
            max_append_entries: 16,
            max_inflight_appends: 4,
            snapshot_chunk_bytes: 24,
            lease_ticks: None,
            follower_reads: false,
            network: NetworkConfig {
                min_delay_ms: 1,
                max_delay_ms: 3,
                slow_permille: 0,
                slow_max_ms: 0,
                drop_permille: 0,
                duplicate_permille: 0,
            },
            disk: DiskConfig {
                min_fsync_ms: 1,
                max_fsync_ms: 3,
                stall_permille: 0,
                max_stall_ms: 0,
            },
            faults: FaultConfig {
                duration_ms: 0,
                rounds: 1,
                max_gap_ms: 0,
                crash_weight: 0,
                partition_weight: 0,
                shaky_leader_weight: 0,
                pause_weight: 0,
                transfer_weight: 0,
                conf_change_weight: 0,
                joint_permille: 0,
                crash_point_permille: 0,
                install_crash_permille: 0,
                max_downtime_ms: 0,
                max_pause_ms: 0,
            },
            clients: ClientConfig {
                count: 0,
                readers: 0,
                keys: 1,
                read_permille: 0,
                max_think_ms: 20,
                timeout_ms: 400,
            },
            compact_after: None,
            liveness_budget_ms: 5_000,
            checks: Checks {
                votes: true,
                commit_rules: true,
            },
            trace_len: 60,
        }
    }

    /// Leader elections under every fault, without client traffic (M2).
    #[must_use]
    pub fn elections(nodes: u64) -> Self {
        let mut config = Self::quiet(nodes);
        config.clock_drift_ms = 1;
        config.network = NetworkConfig {
            min_delay_ms: 1,
            max_delay_ms: 15,
            slow_permille: 20,
            slow_max_ms: 400,
            drop_permille: 50,
            duplicate_permille: 30,
        };
        config.disk = DiskConfig {
            min_fsync_ms: 0,
            max_fsync_ms: 15,
            stall_permille: 30,
            max_stall_ms: 20,
        };
        config.faults = FaultConfig {
            duration_ms: 3_000,
            rounds: 1,
            max_gap_ms: 300,
            crash_weight: 4,
            partition_weight: 4,
            shaky_leader_weight: 0,
            pause_weight: 1,
            transfer_weight: 0,
            conf_change_weight: 0,
            joint_permille: 0,
            crash_point_permille: 2,
            install_crash_permille: 100,
            max_downtime_ms: 400,
            max_pause_ms: 400,
        };
        config
    }

    /// Elections and log replication with clients under every fault (M3, M4).
    #[must_use]
    pub fn replication(nodes: u64) -> Self {
        let mut config = Self::elections(nodes);
        config.clients.count = 3;
        config.clients.keys = 3;
        config
    }

    /// Adds linearizable reads to the client mix (M6).
    #[must_use]
    pub fn with_reads(mut self) -> Self {
        self.clients.read_permille = 500;
        self
    }

    /// Adds reads that followers serve after asking the leader (M11).
    #[must_use]
    pub fn with_follower_reads(mut self) -> Self {
        self = self.with_reads();
        self.follower_reads = true;
        self
    }

    /// Adds reads served from a leader lease (thesis §6.4.1), with the
    /// longest lease that is safe for this clock drift.
    ///
    /// Clocks never stop here: a stopped clock is unbounded drift, which
    /// leases do not survive.
    #[must_use]
    pub fn with_leases(mut self) -> Self {
        self = self.with_reads();
        self.faults.pause_weight = 0;
        self.lease_ticks = Some(self.longest_safe_lease());
        self
    }

    /// The most ticks a lease may last if the leader's clock is as slow and
    /// a voter's as fast as `clock_drift_ms` allows.
    ///
    /// A voter's first tick may come right after it hears from the leader,
    /// so an election timeout of `n` ticks can pass in `n - 1` tick lengths.
    #[must_use]
    pub fn longest_safe_lease(&self) -> u64 {
        let shortest_tick = self.tick_ms.saturating_sub(self.clock_drift_ms);
        let longest_tick = self.tick_ms + self.clock_drift_ms;
        let promise_ms = self.election_timeout_ticks.saturating_sub(1) * shortest_tick;
        promise_ms / longest_tick.max(1)
    }

    /// Makes stale reads likely if the core allows them: many messages arrive
    /// after a new leader was elected, leaders are often cut off, and clients
    /// crowd on one key.
    #[must_use]
    pub fn with_stale_read_pressure(mut self) -> Self {
        self.network.slow_permille = 100;
        self.network.slow_max_ms = 300;
        self.faults.max_gap_ms = 150;
        self.faults.partition_weight = 8;
        self.clients.count = 5;
        self.clients.keys = 1;
        self.clients.max_think_ms = 5;
        self
    }

    /// Leases under uneven delays: an election timeout is long compared to an
    /// ordinary delay, so a new leader can win and commit within an old
    /// leader's lease if any voter breaks its promise.
    #[must_use]
    pub fn with_lease_pressure(mut self) -> Self {
        self.clock_drift_ms = 0;
        self.election_timeout_ticks = 30;
        self.heartbeat_ticks = 3;
        self.network = NetworkConfig {
            min_delay_ms: 1,
            max_delay_ms: 5,
            slow_permille: 250,
            slow_max_ms: 240,
            drop_permille: 0,
            duplicate_permille: 30,
        };
        self.disk.max_fsync_ms = 2;
        self.faults.duration_ms = 8_000;
        self.faults.max_gap_ms = 1_800;
        self.faults.crash_weight = 0;
        self.faults.partition_weight = 0;
        self.faults.shaky_leader_weight = 1;
        self.clients = ClientConfig {
            count: 8,
            readers: 4,
            keys: 1,
            read_permille: 200,
            max_think_ms: 10,
            timeout_ms: 100,
        };
        self.with_leases()
    }

    /// Snapshots under pressure: they take many small chunks, nodes compact
    /// often and at different points, leaders die during transfers, and after
    /// every short burst of faults all voters must catch up.
    #[must_use]
    pub fn with_snapshot_pressure(mut self) -> Self {
        self = self.with_compaction();
        self.compact_after = Some(2);
        self.snapshot_chunk_bytes = 8;
        self.network.max_delay_ms = 5;
        self.network.slow_permille = 100;
        self.network.slow_max_ms = 800;
        self.disk.max_fsync_ms = 3;
        self.faults.duration_ms = 800;
        self.faults.rounds = 4;
        self.faults.max_gap_ms = 150;
        self.faults.crash_point_permille = 10;
        self.clients.max_think_ms = 5;
        self.clients.timeout_ms = 100;
        self
    }

    /// Adds snapshots and log compaction (M7). More keys make snapshots span
    /// several chunks, so crashes also hit half-finished transfers.
    #[must_use]
    pub fn with_compaction(mut self) -> Self {
        self.compact_after = Some(8);
        self.clients.keys = self.clients.keys.max(8);
        self
    }

    /// Adds membership changes between 3 and 5 voters (M8).
    #[must_use]
    pub fn with_membership_changes(mut self) -> Self {
        self.spare_nodes = 4;
        self.faults.conf_change_weight = 8;
        self
    }

    /// Adds membership changes that replace up to all voters at once (M11).
    #[must_use]
    pub fn with_joint_changes(mut self) -> Self {
        self = self.with_membership_changes();
        self.spare_nodes = 6;
        self.faults.conf_change_weight = 24;
        self.faults.joint_permille = 700;
        self
    }

    /// Adds leadership transfers (thesis §3.10).
    #[must_use]
    pub fn with_transfers(mut self) -> Self {
        self.faults.transfer_weight = 2;
        self
    }

    /// Redraws the fault mix and timing from `seed`, keeping which features
    /// are on. One fixed mix hides bugs that need, say, crashes without
    /// message loss; varying it per seed ("swarm testing") covers more.
    #[must_use]
    pub fn swarm(mut self, seed: u64) -> Self {
        // A separate stream from the world's, so the two stay independent.
        let mut rng = SimRng::new(seed ^ 0x5377_6172_6d21_0000);
        let mut vary = |value: &mut u64| {
            *value = match rng.below(4) {
                0 => 0,
                1 => *value,
                2 => *value * 2,
                _ => *value * 4,
            };
        };
        vary(&mut self.network.slow_permille);
        vary(&mut self.network.drop_permille);
        vary(&mut self.network.duplicate_permille);
        vary(&mut self.disk.stall_permille);
        vary(&mut self.faults.crash_weight);
        vary(&mut self.faults.partition_weight);
        vary(&mut self.faults.pause_weight);
        vary(&mut self.faults.crash_point_permille);
        self.network.max_delay_ms = rng.between(self.network.min_delay_ms, 40);
        self.disk.max_fsync_ms = rng.between(self.disk.min_fsync_ms, 40);
        self.max_append_entries = if rng.chance(300) { 1 } else { 16 };
        self.max_inflight_appends = if rng.chance(300) { 1 } else { 4 };
        self.heartbeat_ticks = rng.between(1, 3);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swarm_is_a_function_of_the_seed() {
        let base = ScenarioConfig::replication(5);
        assert_eq!(base.clone().swarm(7), base.clone().swarm(7));
        assert_ne!(base.clone().swarm(7), base.swarm(8));
    }

    #[test]
    fn safe_leases_shrink_with_drift() {
        let mut config = ScenarioConfig::quiet(3);
        assert_eq!(config.longest_safe_lease(), 9);
        config.clock_drift_ms = 1;
        // 9 ticks of 9 ms are 81 ms; 7 ticks of 11 ms are 77 ms.
        assert_eq!(config.longest_safe_lease(), 7);
        config.clock_drift_ms = 5;
        assert_eq!(config.longest_safe_lease(), 3);
    }

    #[test]
    fn swarm_keeps_switched_off_features_off() {
        for seed in 0..50 {
            let config = ScenarioConfig::replication(3).swarm(seed);
            assert_eq!(config.faults.transfer_weight, 0);
            assert_eq!(config.faults.conf_change_weight, 0);
            assert_eq!(config.compact_after, None);
            assert_eq!(config.clients.read_permille, 0);
        }
    }
}
