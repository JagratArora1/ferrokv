//! Leader election: pre-vote, votes, check-quorum (§5.2, §5.4.1, thesis §9.6).

use crate::message::Message;
use crate::node::{RaftNode, Role, fault};
use crate::types::{LogIndex, NodeId, Term};

impl RaftNode {
    /// Advances the election timer of a node that is not the leader.
    pub(crate) fn tick_election(&mut self) {
        self.since_leader = self.since_leader.saturating_add(1);
        self.election_elapsed = self.election_elapsed.saturating_add(1);
        // Learners and removed nodes never start elections (thesis §4.2.1).
        if self.election_elapsed >= self.election_deadline
            && self.membership.is_voter(self.config.id)
        {
            self.start_pre_vote();
        }
    }

    /// Check-quorum: a leader that no majority answered for an election
    /// timeout steps down, so that clients and peers stop trusting it
    /// (thesis §6.2).
    pub(crate) fn tick_check_quorum(&mut self) {
        self.quorum_elapsed += 1;
        if self.quorum_elapsed < self.config.election_timeout_ticks {
            return;
        }
        self.quorum_elapsed = 0;
        let me = self.config.id;
        let active = self
            .membership
            .voters
            .keys()
            .filter(|&&id| id == me || self.progress.get(&id).is_some_and(|p| p.recently_active))
            .count();
        for progress in self.progress.values_mut() {
            progress.recently_active = false;
        }
        if active < self.membership.quorum() {
            tracing::info!(node = %me, term = %self.term, "leader lost contact with a majority");
            self.become_follower(self.term, None);
        }
    }

    /// Restarts the election timer with a fresh random timeout (§5.2).
    pub(crate) fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_deadline = self.timeout.sample(&mut self.rng);
    }

    /// Whether a current leader is alive as far as this node knows: it leads
    /// itself, or heard from the leader within the minimum election timeout.
    /// Such a node does not help to replace the leader (thesis §4.2.3).
    ///
    /// With leases on, the promise must hold whatever happened since: the
    /// leader serves reads on the strength of it (thesis §6.4.1). Learning of
    /// a newer term or restarting does not cancel it.
    pub(crate) fn leader_is_alive(&self) -> bool {
        let base = self.timeout.base_ticks();
        self.role == Role::Leader
            || (self.leader.is_some() && self.election_elapsed < base)
            || (self.config.lease_ticks.is_some() && self.since_leader < base)
    }

    /// Asks whether an election could succeed, without touching any term, so
    /// that a node cut off from the cluster cannot disrupt it (thesis §9.6).
    fn start_pre_vote(&mut self) {
        self.role = Role::PreCandidate;
        self.leader = None;
        self.votes = [self.config.id].into();
        self.reset_election_timer();
        tracing::debug!(node = %self.config.id, term = %self.term, "starting pre-vote");
        if self.has_won() {
            self.start_election(false);
            return;
        }
        let message = Message::PreVote {
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        self.send_to_voters(self.term.next(), &message);
    }

    /// Moves to the next term and asks for votes (§5.2).
    pub(crate) fn start_election(&mut self, transfer: bool) {
        self.term = self.term.next();
        self.voted_for = Some(self.config.id);
        self.role = Role::Candidate;
        self.leader = None;
        self.votes = [self.config.id].into();
        self.reset_election_timer();
        tracing::info!(node = %self.config.id, term = %self.term, "starting election");
        if self.has_won() {
            self.become_leader();
            return;
        }
        let message = Message::RequestVote {
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
            transfer,
        };
        self.send_to_voters(self.term, &message);
    }

    fn send_to_voters(&mut self, term: Term, message: &Message) {
        let me = self.config.id;
        let peers: Vec<NodeId> = self.membership.voters.keys().copied().collect();
        for to in peers.into_iter().filter(|&id| id != me) {
            self.send_in_term(to, term, message.clone());
        }
    }

    /// Whether the votes form a majority. Only voters of the current
    /// configuration count (thesis §4.2.1).
    fn has_won(&self) -> bool {
        let votes = self
            .votes
            .iter()
            .filter(|&&id| self.membership.is_voter(id))
            .count();
        votes >= self.membership.quorum()
    }

    /// Whether this node may back `from` in `term`, for both kinds of vote.
    fn may_vote_for(&self, from: NodeId, term: Term, index: LogIndex, log_term: Term) -> bool {
        // One vote per term, first come first served (§5.2). A pre-vote for a
        // later term is not bound by the vote cast in this one.
        let free = term > self.term
            || self.voted_for == Some(from)
            || (self.voted_for.is_none() && self.leader.is_none())
            || fault!(self, GrantTwoVotesPerTerm);
        // The election restriction (§5.4.1): a leader must hold every
        // committed entry.
        let up_to_date =
            self.log.is_up_to_date(index, log_term) || fault!(self, SkipLogUpToDateCheck);
        free && up_to_date
    }

    /// Answers a pre-vote request. Never changes this node's state.
    pub(crate) fn on_pre_vote(
        &mut self,
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        let granted = term >= self.term
            && !self.leader_is_alive()
            && self.may_vote_for(from, term, last_log_index, last_log_term);
        // A refusal carries this node's own term, so that a candidate that
        // fell behind catches up instead of asking forever.
        let reply_term = if granted { term } else { self.term };
        self.send_in_term(from, reply_term, Message::PreVoteResponse { granted });
    }

    /// Counts a pre-vote.
    pub(crate) fn on_pre_vote_response(&mut self, from: NodeId, term: Term, granted: bool) {
        if self.role != Role::PreCandidate || !granted || term != self.term.next() {
            return;
        }
        self.votes.insert(from);
        if self.has_won() {
            self.start_election(false);
        }
    }

    /// Answers a vote request of the current term (§5.2, §5.4.1).
    pub(crate) fn on_request_vote(
        &mut self,
        from: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        let granted = self.may_vote_for(from, self.term, last_log_index, last_log_term);
        if granted {
            self.voted_for = Some(from);
            if self.role != Role::Leader {
                self.reset_election_timer();
            }
        }
        self.send(from, Message::RequestVoteResponse { granted });
    }

    /// Counts a vote of the current term.
    pub(crate) fn on_request_vote_response(&mut self, from: NodeId, granted: bool) {
        if self.role != Role::Candidate || !granted {
            return;
        }
        self.votes.insert(from);
        if self.has_won() {
            self.become_leader();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::message::{AppendResult, Envelope, Message};
    use crate::node::{Input, Ready, Role};
    use crate::testutil::*;
    use crate::types::{LogIndex, NodeId, Term};

    fn vote_reply(ready: &Ready) -> Option<(u64, bool)> {
        ready.messages.iter().find_map(|m| match m.message {
            Message::RequestVoteResponse { granted } | Message::PreVoteResponse { granted } => {
                Some((m.term.0, granted))
            }
            _ => None,
        })
    }

    fn request(term: u64, last_index: u64, last_term: u64, transfer: bool) -> Envelope {
        msg(
            2,
            1,
            term,
            Message::RequestVote {
                last_log_index: LogIndex(last_index),
                last_log_term: Term(last_term),
                transfer,
            },
        )
    }

    fn pre_vote(term: u64, last_index: u64, last_term: u64) -> Envelope {
        msg(
            2,
            1,
            term,
            Message::PreVote {
                last_log_index: LogIndex(last_index),
                last_log_term: Term(last_term),
            },
        )
    }

    #[test]
    fn a_lone_voter_elects_itself_and_commits_once_durable() {
        let mut node = node(1, 1);
        let ready = tick_until(&mut node, |r| !r.entries.is_empty());
        assert_eq!(node.status().role, Role::Leader);
        assert_eq!(ready.hard_state.unwrap().term, Term(1));
        assert!(ready.committed.is_empty(), "the no-op is not durable yet");
        let ready = persist(&mut node, &ready);
        assert_eq!(ready.committed.len(), 1);
    }

    #[test]
    fn timeout_starts_a_pre_vote_without_a_new_term() {
        let mut node = node(1, 3);
        for _ in 0..9 {
            assert_eq!(node.step(Input::Tick), Ready::default());
        }
        let ready = tick_until(&mut node, |r| !r.messages.is_empty());
        assert_eq!(ready.hard_state, None);
        assert_eq!(ready.messages.len(), 2);
        assert!(
            ready
                .messages
                .iter()
                .all(|m| m.term == Term(1) && matches!(m.message, Message::PreVote { .. }))
        );
        assert_eq!(node.status().role, Role::PreCandidate);
        assert_eq!(node.status().term, Term(0));
    }

    #[test]
    fn the_whole_election_path() {
        let mut node = node(1, 5);
        tick_until(&mut node, |r| !r.messages.is_empty());
        let grant = |from, term| msg(from, 1, term, Message::PreVoteResponse { granted: true });
        assert!(recv(&mut node, grant(2, 1)).messages.is_empty());
        assert!(recv(&mut node, grant(2, 1)).messages.is_empty(), "twice");
        let ready = recv(&mut node, grant(3, 1));
        assert_eq!(node.status().role, Role::Candidate);
        let hard = ready.hard_state.unwrap();
        assert_eq!((hard.term, hard.voted_for), (Term(1), Some(NodeId(1))));
        assert_eq!(ready.messages.len(), 4);

        let vote = |from| msg(from, 1, 1, Message::RequestVoteResponse { granted: true });
        assert!(recv(&mut node, vote(4)).messages.is_empty());
        assert!(recv(&mut node, vote(9)).messages.is_empty(), "not a voter");
        let ready = recv(&mut node, vote(5));
        assert_eq!(node.status().role, Role::Leader);
        assert_eq!(node.status().leader, Some(NodeId(1)));
        assert_eq!(ready.entries.len(), 1, "no-op (§5.4.2)");
        assert_eq!(ready.messages.len(), 4);
    }

    #[test]
    fn votes_follow_the_log_and_one_vote_rules() {
        // Our log: (1, t1), (2, t2); term 2.
        struct Case {
            name: &'static str,
            voted_for: Option<u64>,
            request: Envelope,
            reply: (u64, bool),
        }
        let case = |name, voted_for, request, reply| Case {
            name,
            voted_for,
            request,
            reply,
        };
        for c in [
            case("equal log", None, request(3, 2, 2, false), (3, true)),
            case("longer log", None, request(3, 5, 2, false), (3, true)),
            case("later last term", None, request(3, 1, 3, false), (3, true)),
            case("shorter log", None, request(3, 1, 2, false), (3, false)),
            case("older term", None, request(3, 9, 1, false), (3, false)),
            case("stale candidate", None, request(1, 9, 9, false), (2, false)),
            case("voted other", Some(3), request(2, 2, 2, false), (2, false)),
            case("voted same", Some(2), request(2, 2, 2, false), (2, true)),
            case("new term", Some(3), request(3, 2, 2, false), (3, true)),
            case("pre: next term", Some(3), pre_vote(3, 2, 2), (3, true)),
            case("pre: short log", None, pre_vote(3, 1, 2), (2, false)),
            case("pre: same, free", None, pre_vote(2, 2, 2), (2, true)),
            case("pre: same, voted", Some(3), pre_vote(2, 2, 2), (2, false)),
            case("pre: stale", None, pre_vote(1, 9, 9), (2, false)),
        ] {
            let mut node = node_with_log(1, 3, 2, c.voted_for, &[1, 2]);
            let ready = recv(&mut node, c.request.clone());
            assert_eq!(vote_reply(&ready), Some(c.reply), "{}", c.name);
            if matches!(c.request.message, Message::PreVote { .. }) {
                assert_eq!(ready.hard_state, None, "{}", c.name);
            } else if c.reply.1 && c.voted_for != Some(2) {
                let hard = ready.hard_state.expect("a vote must be persisted");
                assert_eq!(hard.voted_for, Some(NodeId(2)), "{}", c.name);
            }
        }
    }

    #[test]
    fn a_live_leader_protects_against_votes() {
        let mut node = node(1, 3);
        recv(&mut node, heartbeat(3, 1, 1));
        for _ in 0..9 {
            node.step(Input::Tick);
        }
        assert_eq!(recv(&mut node, request(7, 9, 9, false)), Ready::default());
        assert_eq!(
            vote_reply(&recv(&mut node, pre_vote(7, 9, 9))),
            Some((1, false))
        );
        assert_eq!(node.status().term, Term(1));

        let mut transferred = node_after_heartbeat();
        let ready = recv(&mut transferred, request(2, 9, 9, true));
        assert_eq!(vote_reply(&ready), Some((2, true)), "transfer overrides");

        let mut expired = node_after_heartbeat();
        for _ in 0..10 {
            expired.step(Input::Tick);
        }
        let ready = recv(&mut expired, request(2, 9, 9, false));
        assert_eq!(vote_reply(&ready), Some((2, true)));
    }

    fn node_after_heartbeat() -> crate::RaftNode {
        let mut node = node(1, 3);
        recv(&mut node, heartbeat(3, 1, 1));
        node
    }

    #[test]
    fn higher_terms_turn_any_role_into_a_follower() {
        let mut leader = leader(1, 3);
        let reply = Message::AppendEntriesResponse {
            result: AppendResult::Accepted {
                match_index: LogIndex(1),
            },
            read_seq: 0,
        };
        let ready = recv(&mut leader, msg(2, 1, 8, reply));
        assert_eq!(leader.status().role, Role::Follower);
        let hard = ready.hard_state.unwrap();
        assert_eq!((hard.term, hard.voted_for), (Term(8), None));
    }

    #[test]
    fn a_stale_leader_is_told_the_new_term() {
        let mut node = node_with_log(1, 3, 5, None, &[1]);
        let ready = recv(&mut node, heartbeat(2, 1, 3));
        assert_eq!(ready.messages[0].term, Term(5));
        assert_eq!(node.status().leader, None);
    }

    #[test]
    fn a_refused_pre_vote_with_a_higher_term_is_adopted() {
        let mut node = node(1, 3);
        tick_until(&mut node, |r| !r.messages.is_empty());
        let refused = Message::PreVoteResponse { granted: false };
        recv(&mut node, msg(2, 1, 6, refused));
        assert_eq!(node.status().term, Term(6));
        assert_eq!(node.status().role, Role::Follower);
    }

    #[test]
    fn check_quorum_steps_down_only_without_a_majority() {
        let mut silent = leader(1, 3);
        for _ in 0..10 {
            silent.step(Input::Tick);
        }
        assert_eq!(silent.status().role, Role::Follower);
        assert_eq!(silent.status().leader, None);

        let mut healthy = leader(1, 3);
        for _ in 0..50 {
            healthy.step(Input::Tick);
            recv(&mut healthy, accepted(2, 1, 1, 1));
        }
        assert_eq!(healthy.status().role, Role::Leader);
    }

    #[test]
    fn nodes_outside_the_configuration_never_campaign() {
        let mut node = node(9, 3);
        for _ in 0..100 {
            assert_eq!(node.step(Input::Tick), Ready::default());
        }
    }

    #[test]
    fn a_restarted_node_keeps_its_vote() {
        let mut node = node_with_log(1, 3, 4, Some(3), &[]);
        let ready = recv(&mut node, request(4, 0, 0, false));
        assert_eq!(vote_reply(&ready), Some((4, false)));
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn faults_break_the_vote_rules() {
        use crate::Fault;
        let mut node = node_with_log(1, 3, 2, Some(3), &[1, 2]);
        node.inject_fault(Fault::GrantTwoVotesPerTerm);
        let ready = recv(&mut node, request(2, 2, 2, false));
        assert_eq!(vote_reply(&ready), Some((2, true)));

        let mut node = node_with_log(1, 3, 2, None, &[1, 2]);
        node.inject_fault(Fault::SkipLogUpToDateCheck);
        let ready = recv(&mut node, request(3, 0, 0, false));
        assert_eq!(vote_reply(&ready), Some((3, true)));
    }
}
