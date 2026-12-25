//! Linearizable reads: ReadIndex and leader leases (thesis §6.4).
//!
//! Every heartbeat round has a number, `read_seq`, that all appends carry and
//! followers echo. An echo of round `n` proves that its sender still followed
//! this leader after round `n` began, so a majority of them confirms every
//! read that arrived before that.

use crate::node::{DropReason, RaftNode, ReadId, ReadState, Role, fault};
use crate::types::{LogIndex, NodeId};

/// A read waiting for its round to be confirmed.
#[derive(Debug)]
pub(crate) struct PendingRead {
    id: ReadId,
    /// The commit index when the read arrived.
    index: LogIndex,
    /// The first round that started after the read arrived.
    round: u64,
}

/// When a round began, to date the lease it grants.
#[derive(Debug)]
pub(crate) struct Round {
    seq: u64,
    started: u64,
}

impl RaftNode {
    /// Handles a read request (thesis §6.4).
    pub(crate) fn on_read_index(&mut self, id: ReadId) {
        if self.role != Role::Leader {
            let reason = self.not_leader();
            self.out.dropped_reads.push((id, reason));
            return;
        }
        let index = self.commit_index;
        if fault!(self, ReadWithoutQuorum) {
            self.out.read_states.push(ReadState { id, index });
            return;
        }
        // Until an entry of its own term commits, a leader may not know the
        // latest commit index.
        if self.log.term_at(index) != Some(self.term) {
            self.out
                .dropped_reads
                .push((id, DropReason::LeaderNotReady));
            return;
        }
        if self.has_lease() {
            self.out.read_states.push(ReadState { id, index });
            return;
        }
        // While a round is out for earlier reads, later ones share the next.
        let busy = self
            .pending_reads
            .front()
            .is_some_and(|read| read.round <= self.read_seq);
        self.pending_reads.push_back(PendingRead {
            id,
            index,
            round: self.read_seq + 1,
        });
        if !busy {
            self.heartbeat_elapsed = 0;
            self.start_round();
            self.confirm_reads();
        }
    }

    /// Begins a new round and sends its heartbeats.
    pub(crate) fn start_round(&mut self) {
        self.read_seq += 1;
        self.rounds.push_back(Round {
            seq: self.read_seq,
            started: self.leader_ticks,
        });
        self.send_heartbeats();
    }

    /// Records that `from` echoed round `seq` in the current term. Rejected
    /// appends count too: the follower still recognised this leader.
    pub(crate) fn on_round_ack(&mut self, from: NodeId, seq: u64) {
        let current = self.read_seq;
        if let Some(progress) = self.progress.get_mut(&from)
            && seq <= current
            && seq > progress.acked_round
        {
            progress.acked_round = seq;
            self.confirm_reads();
        }
    }

    /// Releases the reads whose round a majority of voters has confirmed.
    pub(crate) fn confirm_reads(&mut self) {
        let confirmed = self.quorum_value(self.read_seq, |p| p.acked_round);
        while let Some(round) = self.rounds.pop_front_if(|r| r.seq <= confirmed) {
            // The lease counts from when the round was sent, the earliest
            // moment a follower can have restarted its election timer.
            self.lease_start = Some(round.started);
        }
        while let Some(read) = self.pending_reads.pop_front_if(|r| r.round <= confirmed) {
            self.out.read_states.push(ReadState {
                id: read.id,
                index: read.index,
            });
        }
        if self
            .pending_reads
            .front()
            .is_some_and(|read| read.round > self.read_seq)
        {
            self.start_round();
        }
    }

    /// Whether no other leader can exist yet, judging by the clock alone
    /// (thesis §6.4.1). Always false unless leases are configured.
    fn has_lease(&self) -> bool {
        match (self.config.lease_ticks, self.lease_start) {
            (Some(lease), Some(start)) => {
                !self.lease_revoked && self.leader_ticks < start.saturating_add(lease)
            }
            _ => false,
        }
    }

    /// Forgets rounds and leases, and refuses the reads still waiting.
    pub(crate) fn abandon_reads(&mut self) {
        self.rounds.clear();
        self.lease_start = None;
        let reason = self.not_leader();
        let reads = self.pending_reads.drain(..).map(|read| (read.id, reason));
        self.out.dropped_reads.extend(reads);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{AppendResult, DurableState, Envelope, Message};
    use crate::node::{Input, Ready};
    use crate::rng::rng_from_seed;
    use crate::testutil::*;
    use crate::types::Term;

    fn read(node: &mut RaftNode, id: u64) -> Ready {
        node.step(Input::ReadIndex { id: ReadId(id) })
    }

    fn echo(from: u64, term: u64, seq: u64) -> Envelope {
        let message = Message::AppendEntriesResponse {
            result: AppendResult::Accepted {
                match_index: LogIndex(1),
            },
            read_seq: seq,
        };
        msg(from, 1, term, message)
    }

    /// The round carried by the messages of `ready`.
    fn round(ready: &Ready) -> Option<u64> {
        ready.messages.iter().find_map(|m| match m.message {
            Message::AppendEntries { read_seq, .. } => Some(read_seq),
            _ => None,
        })
    }

    fn served(ready: &Ready) -> Vec<(u64, u64)> {
        let states = ready.read_states.iter();
        states.map(|s| (s.id.0, s.index.0)).collect()
    }

    /// A leader of `size` nodes that committed its no-op at index 1.
    fn ready_leader(size: u64, lease: Option<u64>) -> RaftNode {
        let mut settings = config(1, size);
        settings.lease_ticks = lease;
        let mut node = RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let ready = elect(&mut node);
        persist(&mut node, &ready);
        for from in 2..=size {
            recv(&mut node, echo(from, 1, 0));
        }
        assert_eq!(node.status().commit_index, LogIndex(1));
        node
    }

    #[test]
    fn a_read_needs_a_majority_of_its_own_round() {
        let mut node = ready_leader(5, None);
        let before = round(&node.step(Input::Tick)).unwrap();
        let ready = read(&mut node, 7);
        let seq = round(&ready).unwrap();
        assert!(seq > before, "a round that began after the read");
        assert!(served(&ready).is_empty());
        for (name, ack) in [
            ("earlier round", echo(2, 1, before)),
            ("earlier round, second node", echo(3, 1, before)),
            ("round that never started", echo(4, 1, seq + 9)),
            ("one follower", echo(2, 1, seq)),
            ("the same follower again", echo(2, 1, seq)),
            ("not a member", echo(9, 1, seq)),
        ] {
            assert!(served(&recv(&mut node, ack)).is_empty(), "{name}");
        }
        assert_eq!(served(&recv(&mut node, echo(3, 1, seq))), [(7, 1)]);
        assert!(served(&recv(&mut node, echo(4, 1, seq))).is_empty(), "once");
    }

    #[test]
    fn a_rejected_append_still_confirms_the_round() {
        let mut node = ready_leader(3, None);
        let seq = round(&read(&mut node, 1)).unwrap();
        let message = Message::AppendEntriesResponse {
            result: AppendResult::Rejected {
                rejected_prev: LogIndex(1),
                conflict_term: None,
                conflict_index: LogIndex(1),
            },
            read_seq: seq,
        };
        assert_eq!(served(&recv(&mut node, msg(2, 1, 1, message))), [(1, 1)]);
    }

    #[test]
    fn reads_during_a_round_share_the_next_one() {
        let mut node = ready_leader(3, None);
        let first = round(&read(&mut node, 1)).unwrap();
        assert!(read(&mut node, 2).messages.is_empty());
        assert!(read(&mut node, 3).messages.is_empty());
        let ready = recv(&mut node, echo(2, 1, first));
        assert_eq!(served(&ready), [(1, 1)], "later reads are not covered");
        let second = round(&ready).unwrap();
        assert!(second > first);
        let ready = recv(&mut node, echo(3, 1, second));
        assert_eq!(served(&ready), [(2, 1), (3, 1)]);
    }

    #[test]
    fn a_lost_round_is_covered_by_the_next_heartbeat() {
        let mut node = ready_leader(3, None);
        read(&mut node, 1);
        let seq = round(&node.step(Input::Tick)).unwrap();
        assert_eq!(served(&recv(&mut node, echo(2, 1, seq))), [(1, 1)]);
    }

    #[test]
    fn a_lone_voter_reads_at_once() {
        let mut node = node(1, 1);
        let ready = tick_until(&mut node, |r| !r.entries.is_empty());
        assert_eq!(
            read(&mut node, 1).dropped_reads,
            [(ReadId(1), DropReason::LeaderNotReady)]
        );
        persist(&mut node, &ready);
        assert_eq!(served(&read(&mut node, 2)), [(2, 1)]);
    }

    #[test]
    fn learners_do_not_confirm_reads() {
        let mut settings = config(1, 3);
        let learners = &mut settings.initial_membership.learners;
        learners.insert(NodeId(4), String::new());
        learners.insert(NodeId(5), String::new());
        let mut node = RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let ready = elect(&mut node);
        for id in [4, 5] {
            recv(&mut node, echo(id, 1, 0));
        }
        assert!(persist(&mut node, &ready).committed.is_empty());
        recv(&mut node, echo(2, 1, 0));
        assert_eq!(node.status().commit_index, LogIndex(1));
        let seq = round(&read(&mut node, 1)).unwrap();
        for id in [4, 5] {
            assert!(served(&recv(&mut node, echo(id, 1, seq))).is_empty());
        }
        assert_eq!(served(&recv(&mut node, echo(3, 1, seq))), [(1, 1)]);
    }

    #[test]
    fn reads_are_refused_without_a_ready_leader() {
        let mut follower = node(1, 3);
        recv(&mut follower, heartbeat(2, 1, 1));
        let not_leader = |id: Option<u64>| DropReason::NotLeader {
            leader_hint: id.map(NodeId),
        };
        assert_eq!(
            read(&mut follower, 1).dropped_reads,
            [(ReadId(1), not_leader(Some(2)))]
        );

        let mut unready = leader(1, 3);
        assert_eq!(
            read(&mut unready, 1).dropped_reads,
            [(ReadId(1), DropReason::LeaderNotReady)]
        );

        let mut deposed = ready_leader(3, None);
        let seq = round(&read(&mut deposed, 1)).unwrap();
        read(&mut deposed, 2);
        let ready = recv(&mut deposed, echo(2, 9, seq));
        assert_eq!(
            ready.dropped_reads,
            [(ReadId(1), not_leader(None)), (ReadId(2), not_leader(None))]
        );
        assert!(ready.read_states.is_empty());
    }

    #[test]
    fn a_lease_runs_from_the_start_of_the_confirmed_round() {
        let mut node = ready_leader(3, Some(5));
        let seq = round(&node.step(Input::Tick)).unwrap();
        assert!(served(&read(&mut node, 1)).is_empty(), "no lease yet");
        node.step(Input::Tick);
        node.step(Input::Tick);
        // The round began two ticks ago, so three of the five are left.
        recv(&mut node, echo(2, 1, seq));
        for id in 2..5 {
            let ready = read(&mut node, id);
            assert_eq!(served(&ready), [(id, 1)]);
            assert!(ready.messages.is_empty());
            node.step(Input::Tick);
        }
        assert!(served(&read(&mut node, 9)).is_empty(), "expired");
    }

    #[test]
    fn leases_bind_voters_across_restarts_and_new_terms() {
        let vote = |term| {
            let message = Message::RequestVote {
                last_log_index: LogIndex(9),
                last_log_term: Term(1),
                transfer: false,
            };
            msg(3, 1, term, message)
        };
        let restarted = |lease| {
            let mut settings = config(1, 3);
            settings.lease_ticks = lease;
            let mut durable = DurableState::default();
            durable.hard_state.term = Term(1);
            RaftNode::new(settings, durable, rng_from_seed(1)).unwrap()
        };
        // It may have acknowledged a leader just before it crashed.
        let mut node = restarted(Some(5));
        assert_eq!(recv(&mut node, vote(2)), Ready::default());
        for _ in 0..10 {
            node.step(Input::Tick);
        }
        assert_eq!(recv(&mut node, vote(2)).messages.len(), 1);
        assert_eq!(recv(&mut restarted(None), vote(2)).messages.len(), 1);

        // Learning of a newer term does not release it either.
        let mut node = restarted(Some(5));
        for _ in 0..10 {
            node.step(Input::Tick);
        }
        recv(&mut node, heartbeat(2, 1, 1));
        let refused = Message::RequestVoteResponse { granted: false };
        recv(&mut node, msg(3, 1, 4, refused));
        assert_eq!(node.status().term, Term(4));
        assert_eq!(recv(&mut node, vote(5)), Ready::default());
        assert_eq!(recv(&mut node, vote(4)), Ready::default(), "equal term");
        // The promise ends, so the candidate is only delayed.
        for _ in 0..10 {
            node.step(Input::Tick);
        }
        assert_eq!(recv(&mut node, vote(4)).messages.len(), 1);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn the_read_fault_skips_the_round() {
        let mut node = ready_leader(3, None);
        node.inject_fault(crate::Fault::ReadWithoutQuorum);
        assert_eq!(served(&read(&mut node, 1)), [(1, 1)]);
    }
}
