//! Linearizable reads: ReadIndex and leader leases (thesis §6.4).
//!
//! Every heartbeat round has a number, `read_seq`, that all appends carry and
//! followers echo. An echo of round `n` proves that its sender still followed
//! this leader after round `n` began, so a majority of them confirms every
//! read that arrived before that.
//!
//! A follower can serve reads too: it asks the leader for the index and waits
//! until it has applied it. The leader confirms such a read like its own.

use crate::message::Message;
use crate::node::{DropReason, RaftNode, ReadId, ReadState, Role, fault};
use crate::types::{LogIndex, NodeId, Term};

/// A read waiting for its round to be confirmed.
#[derive(Debug)]
pub(crate) struct PendingRead {
    reader: Reader,
    /// The commit index when the read arrived.
    index: LogIndex,
    /// The first round that started after the read arrived.
    round: u64,
}

/// Who waits for a read to be confirmed.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Reader {
    /// The driver of this node.
    Local(ReadId),
    /// A follower.
    Peer { from: NodeId, nonce: u64, id: u64 },
}

/// A read that a leader was asked about.
#[derive(Debug)]
pub(crate) struct AskedRead {
    leader: NodeId,
    term: Term,
    elapsed: u64,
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
        if self.role == Role::Leader {
            return self.confirm_read(Reader::Local(id));
        }
        let Some(leader) = self.leader.filter(|_| self.config.follower_reads) else {
            let reason = self.not_leader();
            self.out.dropped_reads.push((id, reason));
            return;
        };
        let asked = AskedRead {
            leader,
            term: self.term,
            elapsed: 0,
        };
        self.asked_reads.insert(id, asked);
        let nonce = self.read_nonce;
        self.send(leader, Message::ReadIndex { nonce, id: id.0 });
    }

    /// Handles a follower's question. A node that does not lead stays silent:
    /// the follower gives up once it notices.
    pub(crate) fn on_read_question(&mut self, from: NodeId, nonce: u64, id: u64) {
        if self.role == Role::Leader {
            self.confirm_read(Reader::Peer { from, nonce, id });
        }
    }

    /// Handles the leader's answer. Its term does not matter: the leader was
    /// confirmed after this read had arrived.
    pub(crate) fn on_read_answer(&mut self, nonce: u64, id: ReadId, index: Option<LogIndex>) {
        if nonce != self.read_nonce || self.asked_reads.remove(&id).is_none() {
            return;
        }
        match index {
            Some(index) => self.out.read_states.push(ReadState { id, index }),
            None => self
                .out
                .dropped_reads
                .push((id, DropReason::LeaderNotReady)),
        }
    }

    /// Gives up on questions that will not be answered: the message was lost,
    /// or the leader is not the leader any more.
    pub(crate) fn tick_asked_reads(&mut self) {
        let (leader, term) = (self.leader, self.term);
        let limit = self.config.election_timeout_ticks;
        let lost = self.asked_reads.extract_if(.., |_, asked| {
            asked.elapsed += 1;
            asked.elapsed >= limit || leader != Some(asked.leader) || term != asked.term
        });
        let lost: Vec<ReadId> = lost.map(|(id, _)| id).collect();
        let reason = self.not_leader();
        let dropped = lost.into_iter().map(|id| (id, reason));
        self.out.dropped_reads.extend(dropped);
    }

    /// Tells the reader which index to wait for, or that it cannot be told.
    fn answer_read(&mut self, reader: Reader, index: Option<LogIndex>) {
        match (reader, index) {
            (Reader::Local(id), Some(index)) => {
                self.out.read_states.push(ReadState { id, index });
            }
            (Reader::Local(id), None) => {
                self.out
                    .dropped_reads
                    .push((id, DropReason::LeaderNotReady));
            }
            (Reader::Peer { from, nonce, id }, index) => {
                self.send(from, Message::ReadIndexResponse { nonce, id, index });
            }
        }
    }

    /// Confirms as the leader that a read may be served, now or after a
    /// heartbeat round.
    fn confirm_read(&mut self, reader: Reader) {
        let index = self.commit_index;
        if fault!(self, ReadWithoutQuorum) {
            return self.answer_read(reader, Some(index));
        }
        // Until an entry of its own term commits, a leader may not know the
        // latest commit index.
        if self.log.term_at(index) != Some(self.term) {
            return self.answer_read(reader, None);
        }
        if self.has_lease() {
            return self.answer_read(reader, Some(index));
        }
        // While a round is out for earlier reads, later ones share the next.
        let busy = self
            .pending_reads
            .front()
            .is_some_and(|read| read.round <= self.read_seq);
        self.pending_reads.push_back(PendingRead {
            reader,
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
            self.answer_read(read.reader, Some(read.index));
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
        for read in self.pending_reads.drain(..) {
            // Followers notice by themselves.
            if let Reader::Local(id) = read.reader {
                self.out.dropped_reads.push((id, reason));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{AppendResult, DurableState, Envelope};
    use crate::node::{Input, Ready};
    use crate::rng::rng_from_seed;
    use crate::testutil::*;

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

    /// Follower 2 of three, with follower reads, in term 1 of leader 1.
    fn asking_follower(seed: u64) -> RaftNode {
        let mut settings = config(2, 3);
        settings.follower_reads = true;
        let mut node =
            RaftNode::new(settings, DurableState::default(), rng_from_seed(seed)).unwrap();
        recv(&mut node, append(1, 2, 1, (0, 0), &[1], 1));
        node
    }

    fn question(ready: &Ready) -> Envelope {
        let is_question = |m: &&Envelope| matches!(m.message, Message::ReadIndex { .. });
        ready.messages.iter().find(is_question).unwrap().clone()
    }

    fn answers(ready: &Ready) -> Vec<Envelope> {
        let is_answer = |m: &&Envelope| matches!(m.message, Message::ReadIndexResponse { .. });
        ready.messages.iter().filter(is_answer).cloned().collect()
    }

    #[test]
    fn a_follower_asks_the_leader_which_confirms_a_round_first() {
        let mut follower = asking_follower(1);
        let mut leader = ready_leader(3, None);
        let asked = read(&mut follower, 7);
        assert!(served(&asked).is_empty());
        let started = recv(&mut leader, question(&asked));
        assert!(answers(&started).is_empty(), "not confirmed yet");
        let confirmed = recv(&mut leader, echo(3, 1, round(&started).unwrap()));
        let answer = answers(&confirmed).remove(0);
        assert_eq!(served(&recv(&mut follower, answer.clone())), [(7, 1)]);
        let again = recv(&mut follower, answer);
        assert!(served(&again).is_empty(), "a duplicate");
    }

    #[test]
    fn a_leader_that_is_not_ready_says_so() {
        let mut follower = asking_follower(1);
        let mut leader = leader(1, 3);
        let ready = recv(&mut leader, question(&read(&mut follower, 7)));
        let ready = recv(&mut follower, answers(&ready).remove(0));
        assert_eq!(
            ready.dropped_reads,
            [(ReadId(7), DropReason::LeaderNotReady)]
        );
    }

    #[test]
    fn an_answer_to_an_earlier_life_is_ignored() {
        let mut leader = ready_leader(3, None);
        let old = question(&read(&mut asking_follower(1), 7));
        let seq = round(&recv(&mut leader, old)).unwrap();
        let answer = answers(&recv(&mut leader, echo(3, 1, seq))).remove(0);
        // Restarted, the driver counts from the same number again.
        let mut follower = asking_follower(2);
        read(&mut follower, 7);
        assert!(served(&recv(&mut follower, answer)).is_empty());
    }

    #[test]
    fn a_follower_gives_up_on_lost_questions_and_old_leaders() {
        let mut follower = asking_follower(1);
        read(&mut follower, 7);
        let mut ticks = 0;
        let ready = loop {
            ticks += 1;
            let ready = follower.step(Input::Tick);
            if !ready.dropped_reads.is_empty() {
                break ready;
            }
            recv(&mut follower, heartbeat(1, 2, 1));
        };
        assert_eq!((ticks, ready.dropped_reads.len()), (10, 1));

        read(&mut follower, 8);
        recv(&mut follower, heartbeat(3, 2, 2));
        let ready = follower.step(Input::Tick);
        let leader_hint = Some(NodeId(3));
        let reason = DropReason::NotLeader { leader_hint };
        assert_eq!(ready.dropped_reads, [(ReadId(8), reason)]);
    }

    #[test]
    fn followers_refuse_reads_unless_told_otherwise() {
        let mut follower = node(2, 3);
        recv(&mut follower, heartbeat(1, 2, 1));
        let ready = read(&mut follower, 7);
        assert_eq!((ready.messages.len(), ready.dropped_reads.len()), (0, 1));
    }
}
