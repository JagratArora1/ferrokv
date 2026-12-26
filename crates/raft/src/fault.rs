//! Deliberate protocol bugs, compiled only with the `fault-injection` feature.
//!
//! Each one breaks a rule the paper's safety argument rests on (§5.4,
//! Figure 3). The simulator injects them to prove its checks catch the damage.

/// A bug to switch on with [`RaftNode::inject_fault`](crate::RaftNode::inject_fault).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Fault {
    /// Vote for every candidate that asks, even twice in one term. Breaks
    /// election safety (§5.2).
    GrantTwoVotesPerTerm,
    /// Commit entries of earlier terms by counting replicas (§5.4.2,
    /// Figure 8). Breaks leader completeness.
    CommitPreviousTermByCount,
    /// Vote for candidates whose log is behind (§5.4.1). Breaks leader
    /// completeness.
    SkipLogUpToDateCheck,
    /// Drop everything after `prev_log_index` on every `AppendEntries`, even
    /// entries that match (§5.3). Loses acknowledged entries.
    TruncateWithoutConflict,
    /// Store entries without checking that the one before them matches
    /// (§5.3). Breaks log matching.
    SkipPrevLogCheck,
    /// A leader replaces its last uncommitted entry on a new proposal instead
    /// of appending (§5.3). Breaks leader append-only.
    LeaderOverwritesOwnLog,
    /// A leader serves reads without checking that it still leads (thesis
    /// §6.4). Breaks linearizability: a deposed leader returns stale data.
    ReadWithoutQuorum,
    /// Accept a membership change while another is uncommitted (thesis §4.1).
    /// Majorities of the two configurations need not overlap, which breaks
    /// election safety.
    ConcurrentConfChanges,
    /// Accept a membership change before an entry of the leader's term has
    /// committed (the bug reported on raft-dev in 2015). Breaks election
    /// safety the same way.
    ConfChangeBeforeTermCommit,
    /// During a joint change, count only the new voters (§6). The old ones can
    /// then elect a leader of their own, which breaks election safety and
    /// leader completeness.
    IgnoreOutgoingVoters,
}
