//! Membership changes (§6, thesis ch. 4) and leadership transfer (thesis
//! §3.10).
//!
//! A configuration entry holds the complete new configuration and takes
//! effect as soon as it is in the log. Adding or removing one voter at a time
//! keeps every old majority overlapping every new one, so two leaders can
//! never be elected in one term (thesis §4.1).
//!
//! A change of several voters goes through a joint configuration, in which
//! every decision needs a majority of the old voters and one of the new (§6,
//! thesis §4.3). Once it has committed, neither group can decide anything
//! alone, so the leader appends the final configuration. If the leader is lost
//! in between, the next one finds the joint configuration in its log and
//! finishes the change.

use std::borrow::Cow;
use std::collections::BTreeSet;

use crate::message::{ConfChange, EntryPayload, Membership, Message};
use crate::node::{AcceptedProposal, DropReason, ProposalId, RaftNode, Role, fault};
use crate::progress::Progress;
use crate::types::{LogIndex, NodeId};

/// A handover under way.
#[derive(Debug)]
pub(crate) struct Handover {
    to: NodeId,
    elapsed: u64,
}

impl RaftNode {
    /// The configuration whose majorities decide.
    pub(crate) fn counted_membership(&self) -> Cow<'_, Membership> {
        let mut membership = Cow::Borrowed(&self.membership);
        if fault!(self, IgnoreOutgoingVoters) && membership.is_joint() {
            membership.to_mut().outgoing.clear();
        }
        membership
    }

    /// Handles a membership change (thesis ch. 4).
    pub(crate) fn on_propose_conf_change(&mut self, id: ProposalId, change: ConfChange) {
        match self.plan_conf_change(change) {
            Ok(membership) => {
                let index = self.change_membership(membership);
                self.out.accepted.push(AcceptedProposal {
                    id,
                    index,
                    term: self.term,
                });
            }
            Err(reason) => self.out.dropped_proposals.push((id, reason)),
        }
    }

    /// Appends a configuration, which takes effect at once.
    fn change_membership(&mut self, membership: Membership) -> LogIndex {
        let index = self.append_as_leader(EntryPayload::Config(membership));
        for member in self.membership.members() {
            if member != self.config.id {
                self.progress
                    .entry(member)
                    .or_insert_with(|| Progress::new(index));
            }
        }
        // A removed node stays in `progress` until the change commits, so it
        // usually learns that it is out.
        self.replicate_to_all();
        index
    }

    /// Whether an entry of this leader's term has committed.
    fn term_committed(&self) -> bool {
        self.log.term_at(self.commit_index) == Some(self.term)
    }

    /// Checks that `change` is allowed now and works out its result.
    fn plan_conf_change(&self, change: ConfChange) -> Result<Membership, DropReason> {
        if self.role != Role::Leader {
            return Err(self.not_leader());
        }
        if self.handover.is_some() {
            return Err(DropReason::TransferInProgress);
        }
        // Until an entry of its term commits, a leader may not know of a
        // change that an earlier leader committed or could still commit. Two
        // such changes together need not overlap: the bug Ongaro reported on
        // raft-dev in July 2015.
        if !self.term_committed() && !fault!(self, ConfChangeBeforeTermCommit) {
            return Err(DropReason::LeaderNotReady);
        }
        if self.config_index > self.commit_index && !fault!(self, ConcurrentConfChanges) {
            return Err(DropReason::ConfChangeInProgress);
        }
        if self.membership.is_joint() {
            // Committed, but the leader has yet to end it.
            return Err(DropReason::ConfChangeInProgress);
        }
        let mut next = self.membership.clone();
        match change {
            ConfChange::AddLearner { id, addr } => {
                if next.contains(id) {
                    return Err(DropReason::InvalidConfChange);
                }
                next.learners.insert(id, addr);
            }
            ConfChange::Promote(id) => {
                let Some(addr) = next.learners.remove(&id) else {
                    return Err(DropReason::InvalidConfChange);
                };
                if !self.is_caught_up(id) {
                    return Err(DropReason::LearnerBehind);
                }
                next.voters.insert(id, addr);
            }
            ConfChange::Remove(id) => {
                let removed = next
                    .voters
                    .remove(&id)
                    .or_else(|| next.learners.remove(&id));
                if removed.is_none() || next.voters.is_empty() {
                    return Err(DropReason::InvalidConfChange);
                }
            }
            ConfChange::SetVoters(ids) => next = self.plan_joint(&ids)?,
        }
        Ok(next)
    }

    /// The joint configuration on the way to the voters `ids` (§6).
    fn plan_joint(&self, ids: &BTreeSet<NodeId>) -> Result<Membership, DropReason> {
        let mut next = self.membership.clone();
        if ids.is_empty() || ids.iter().eq(next.voters.keys()) {
            return Err(DropReason::InvalidConfChange);
        }
        next.outgoing = std::mem::take(&mut next.voters);
        let mut behind = false;
        for id in ids {
            let addr = if let Some(addr) = next.outgoing.get(id) {
                addr.clone()
            } else if let Some(addr) = next.learners.remove(id) {
                behind |= !self.is_caught_up(*id);
                addr
            } else {
                return Err(DropReason::InvalidConfChange);
            };
            next.voters.insert(*id, addr);
        }
        if behind {
            return Err(DropReason::LearnerBehind);
        }
        Ok(next)
    }

    /// Whether promoting `id` would leave the cluster able to commit right
    /// away (thesis §4.2.1): the learner answers, it has everything from
    /// before it joined, and at most one append's worth of entries is missing.
    fn is_caught_up(&self, id: NodeId) -> bool {
        self.progress.get(&id).is_some_and(|p| {
            let missing = self.log.last_index().0.saturating_sub(p.match_index.0);
            p.is_replicating()
                && p.silent_ticks < self.config.election_timeout_ticks
                && p.match_index >= self.config_index
                && missing <= self.config.max_append_entries as u64
        })
    }

    /// Finishes a change once its entry has committed: ends a joint
    /// configuration, or spreads the news, forgets removed nodes, and steps
    /// down if this node is one of them (thesis §4.2.2).
    pub(crate) fn settle_membership(&mut self) {
        let settled = self.config_index <= self.commit_index;
        if self.membership.is_joint() {
            // During a transfer the log must not grow, so the change waits for
            // the new leader, or for the transfer to be given up. As with any
            // change, the leader first commits an entry of its own term.
            let may_append = self.role == Role::Leader && self.handover.is_none();
            if settled && may_append && self.term_committed() {
                let mut last = self.membership.clone();
                last.outgoing.clear();
                self.change_membership(last);
            }
            return;
        }
        let me = self.config.id;
        let leaving = self
            .progress
            .keys()
            .any(|&id| !self.membership.contains(id));
        let deposed = !self.membership.is_voter(me);
        if self.role != Role::Leader || !settled || !(leaving || deposed) {
            return;
        }
        // Heartbeats carry the commit index, so the removed node stops
        // campaigning and the others know the change is final.
        self.start_round();
        let membership = &self.membership;
        self.progress.retain(|&id, _| membership.contains(id));
        if deposed {
            // Let the best-informed voter take over without a timeout.
            let heir = self
                .progress
                .iter()
                .filter(|(id, _)| self.membership.is_voter(**id))
                .max_by_key(|(_, p)| p.match_index)
                .map(|(&id, _)| id);
            if let Some(heir) = heir {
                self.send(heir, Message::TimeoutNow);
            }
            tracing::info!(node = %me, term = %self.term, "stepping down: removed from the cluster");
            self.become_follower(self.term, None);
        }
    }

    /// Whether this node may start elections. Voters may; so may a node whose
    /// own removal is not known to have committed, because it can be the only
    /// one able to finish that change (thesis §4.2.2). Learners, removed
    /// nodes and nodes still waiting to be added may not.
    pub(crate) fn may_campaign(&self) -> bool {
        let me = self.config.id;
        if self.membership.is_voter(me) {
            return true;
        }
        self.config_index > self.commit_index
            && self
                .config_index
                .prev()
                .is_some_and(|before| self.log.membership_at(before).1.is_voter(me))
    }

    /// Starts handing leadership to `to` (thesis §3.10). Ignored unless this
    /// node leads and `to` is another voter that is going to stay.
    pub(crate) fn on_transfer_leader(&mut self, to: NodeId) {
        let valid = self.role == Role::Leader
            && to != self.config.id
            && self.membership.voters.contains_key(&to);
        if !valid || self.handover.as_ref().is_some_and(|h| h.to == to) {
            tracing::debug!(node = %self.config.id, %to, "ignoring a leadership transfer");
            return;
        }
        tracing::info!(node = %self.config.id, term = %self.term, %to, "transferring leadership");
        // New proposals are refused from here on, so the target can catch up.
        self.handover = Some(Handover { to, elapsed: 0 });
        self.replicate_to(to);
        self.advance_handover(to);
    }

    /// Tells the target to run once it holds the whole log. Repeated on every
    /// reply from it, in case the message is lost.
    pub(crate) fn advance_handover(&mut self, from: NodeId) {
        let last_index = self.log.last_index();
        let ready = self.handover.as_ref().is_some_and(|h| h.to == from)
            && (self.progress.get(&from)).is_some_and(|p| p.match_index == last_index);
        if ready {
            // The target may now win an election at any moment, even after
            // this node gives up, so time alone proves nothing any more
            // (thesis §6.4.1).
            self.lease_revoked = true;
            self.send(from, Message::TimeoutNow);
        }
    }

    /// Gives up on a transfer after an election timeout (thesis §3.10).
    pub(crate) fn tick_handover(&mut self) {
        if let Some(handover) = &mut self.handover {
            handover.elapsed += 1;
            if handover.elapsed >= self.config.election_timeout_ticks {
                tracing::info!(node = %self.config.id, to = %handover.to, "transfer timed out");
                self.handover = None;
                // A joint change may have waited for this.
                self.settle_membership();
            }
        }
    }

    /// The leader asks this node to take over: run now, without a pre-vote
    /// (thesis §3.10).
    pub(crate) fn on_timeout_now(&mut self) {
        if self.role != Role::Leader && self.may_campaign() {
            self.start_election(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::message::{DurableState, Envelope, Snapshot, SnapshotMeta};
    use crate::node::{Input, ReadId, Ready};
    use crate::rng::rng_from_seed;
    use crate::testutil::*;
    use crate::types::Term;

    fn change(node: &mut RaftNode, change: ConfChange) -> Ready {
        node.step(Input::ProposeConfChange {
            id: ProposalId(1),
            change,
        })
    }

    fn add(id: u64) -> ConfChange {
        ConfChange::AddLearner {
            id: NodeId(id),
            addr: format!("host{id}"),
        }
    }

    fn remove(id: u64) -> ConfChange {
        ConfChange::Remove(NodeId(id))
    }

    fn promote(id: u64) -> ConfChange {
        ConfChange::Promote(NodeId(id))
    }

    fn refused(ready: &Ready) -> Option<DropReason> {
        ready.dropped_proposals.first().map(|(_, reason)| *reason)
    }

    fn voters(node: &RaftNode) -> Vec<u64> {
        node.status()
            .membership
            .voters
            .keys()
            .map(|id| id.0)
            .collect()
    }

    fn propose(node: &mut RaftNode) -> Ready {
        node.step(Input::Propose {
            id: ProposalId(2),
            data: vec![1],
        })
    }

    fn sent_timeout_now(ready: &Ready) -> Vec<u64> {
        let messages = ready.messages.iter();
        messages
            .filter(|m| m.message == Message::TimeoutNow)
            .map(|m| m.to.0)
            .collect()
    }

    /// Persists `ready` and lets followers `from` acknowledge everything.
    fn commit(node: &mut RaftNode, ready: &Ready, from: &[u64]) -> Ready {
        let mut merged = persist(node, ready);
        for &id in from {
            let (term, last) = (node.status().term.0, node.status().last_index.0);
            let next = recv(node, accepted(id, 1, term, last));
            merged.messages.extend(next.messages);
            merged.committed.extend(next.committed);
        }
        merged
    }

    /// A leader of `1..=size` whose no-op is committed and known everywhere.
    fn settled(size: u64) -> RaftNode {
        let mut node = node(1, size);
        if size == 1 {
            let ready = tick_until(&mut node, |r| !r.entries.is_empty());
            persist(&mut node, &ready);
        } else {
            let ready = elect(&mut node);
            commit(&mut node, &ready, &(2..=size).collect::<Vec<_>>());
        }
        assert_eq!(node.status().commit_index, LogIndex(1));
        node
    }

    /// An append from node `from` carrying a configuration of `ids`.
    fn config_append(from: u64, term: u64, prev: (u64, u64), ids: &[u64], commit: u64) -> Envelope {
        let mut message = append(from, 1, term, prev, &[term], commit);
        if let Message::AppendEntries { entries, .. } = &mut message.message {
            let ids = ids.iter().copied().map(NodeId);
            entries[0].payload = EntryPayload::Config(Membership::from_voters(ids));
        }
        message
    }

    #[test]
    fn a_node_joins_as_learner_and_is_promoted_once_caught_up() {
        let mut node = settled(3);
        let ready = change(&mut node, add(4));
        assert_eq!(ready.accepted.len(), 1);
        let status = node.status();
        assert_eq!(status.membership.learners[&NodeId(4)], "host4");
        assert!(ready.messages.iter().any(|m| m.to == NodeId(4)));

        // The learner's acknowledgement does not count toward the quorum.
        persist(&mut node, &ready);
        recv(&mut node, accepted(4, 1, 1, 2));
        assert_eq!(node.status().commit_index, LogIndex(1));
        recv(&mut node, accepted(2, 1, 1, 2));
        assert_eq!(node.status().commit_index, LogIndex(2));

        let ready = change(&mut node, promote(4));
        assert_eq!(voters(&node), [1, 2, 3, 4], "in effect at once");
        assert!(node.status().membership.learners.is_empty());
        // Three of four are needed now.
        commit(&mut node, &ready, &[2]);
        assert_eq!(node.status().commit_index, LogIndex(2));
        recv(&mut node, accepted(4, 1, 1, 3));
        assert_eq!(node.status().commit_index, LogIndex(3));
    }

    #[test]
    fn a_learner_that_is_behind_or_silent_is_not_promoted() {
        let mut node = settled(1);
        let ready = change(&mut node, add(2));
        persist(&mut node, &ready);
        let behind = Some(DropReason::LearnerBehind);
        assert_eq!(refused(&change(&mut node, promote(2))), behind, "unheard");
        recv(&mut node, accepted(2, 1, 1, 1));
        assert_eq!(refused(&change(&mut node, promote(2))), behind, "behind");
        recv(&mut node, accepted(2, 1, 1, 2));
        for _ in 0..10 {
            node.step(Input::Tick);
        }
        assert_eq!(refused(&change(&mut node, promote(2))), behind, "silent");
        recv(&mut node, accepted(2, 1, 1, 2));
        assert_eq!(refused(&change(&mut node, promote(2))), None);
    }

    #[test]
    fn changes_are_refused_when_they_are_unsafe_or_make_no_sense() {
        let mut unready = leader(1, 3);
        assert_eq!(
            refused(&change(&mut unready, add(4))),
            Some(DropReason::LeaderNotReady)
        );
        let mut follower = node(1, 3);
        recv(&mut follower, heartbeat(2, 1, 1));
        assert_eq!(
            refused(&change(&mut follower, add(4))),
            Some(DropReason::NotLeader {
                leader_hint: Some(NodeId(2))
            })
        );
        let mut lone = settled(1);
        let invalid = Some(DropReason::InvalidConfChange);
        assert_eq!(
            refused(&change(&mut lone, remove(1))),
            invalid,
            "last voter"
        );

        let mut node = settled(3);
        for (name, wrong) in [
            ("already a member", add(2)),
            ("not a learner", promote(2)),
            ("unknown learner", promote(9)),
            ("unknown member", remove(9)),
        ] {
            assert_eq!(refused(&change(&mut node, wrong)), invalid, "{name}");
        }
        let first = change(&mut node, add(4));
        assert_eq!(
            refused(&change(&mut node, add(5))),
            Some(DropReason::ConfChangeInProgress)
        );
        commit(&mut node, &first, &[2]);
        assert_eq!(refused(&change(&mut node, add(5))), None);
    }

    #[test]
    fn a_removed_node_is_told_then_forgotten() {
        let mut node = settled(3);
        let ready = change(&mut node, remove(3));
        assert_eq!(voters(&node), [1, 2]);
        assert!(
            ready.messages.iter().any(|m| m.to == NodeId(3)),
            "best effort: it hears of its removal"
        );
        persist(&mut node, &ready);
        // Its acknowledgement no longer counts.
        recv(&mut node, accepted(3, 1, 1, 2));
        assert_eq!(node.status().commit_index, LogIndex(1));
        let ready = recv(&mut node, accepted(2, 1, 1, 2));
        let told = ready.messages.iter().any(|m| {
            m.to == NodeId(3)
                && matches!(m.message, Message::AppendEntries { leader_commit, .. }
                    if leader_commit == LogIndex(2))
        });
        assert!(told, "the commit reaches it too");
        let peers: Vec<u64> = node.status().match_index.iter().map(|p| p.0.0).collect();
        assert_eq!(peers, [2]);
        let ready = node.step(Input::Tick);
        assert!(ready.messages.iter().all(|m| m.to == NodeId(2)));
    }

    #[test]
    fn a_leader_removing_itself_does_not_count_and_steps_down() {
        let mut node = settled(3);
        let ready = change(&mut node, remove(1));
        assert_eq!(node.status().role, Role::Leader, "until it commits");
        persist(&mut node, &ready);
        recv(&mut node, accepted(2, 1, 1, 2));
        assert_eq!(
            node.status().commit_index,
            LogIndex(1),
            "one of the two remaining voters is no majority"
        );
        let ready = recv(&mut node, accepted(3, 1, 1, 2));
        assert_eq!(ready.committed.len(), 1);
        assert_eq!(node.status().role, Role::Follower);
        assert_eq!(sent_timeout_now(&ready).len(), 1);
        for _ in 0..100 {
            assert_eq!(node.step(Input::Tick), Ready::default(), "stays quiet");
        }
    }

    #[test]
    fn check_quorum_uses_the_current_voters() {
        // Leader 1 of {1, 2, 3} removes 3; only node 3 keeps answering.
        let mut node = settled(3);
        change(&mut node, remove(3));
        for _ in 0..10 {
            node.step(Input::Tick);
            recv(&mut node, accepted(3, 1, 1, 1));
        }
        assert_eq!(node.status().role, Role::Follower);
    }

    #[test]
    fn a_node_removed_by_an_uncommitted_entry_can_still_finish_the_change() {
        // Thesis Figure 4.6: only node 1 holds the entry that removes it.
        // Node 2 cannot win without node 1, whose log is longer.
        let mut node = node(1, 2);
        recv(&mut node, append(2, 1, 1, (0, 0), &[1], 1));
        recv(&mut node, config_append(2, 1, (1, 1), &[2], 1));
        assert_eq!(voters(&node), [2]);
        let ready = tick_until(&mut node, |r| !r.messages.is_empty());
        assert_eq!(ready.messages.len(), 1);
        assert_eq!(node.status().role, Role::PreCandidate, "needs node 2");
        recv(
            &mut node,
            msg(2, 1, 2, Message::PreVoteResponse { granted: true }),
        );
        assert_eq!(node.status().role, Role::Candidate);
        let vote = Message::RequestVoteResponse { granted: true };
        let ready = recv(&mut node, msg(2, 1, 2, vote));
        assert_eq!(node.status().role, Role::Leader);
        persist(&mut node, &ready);
        assert_eq!(node.status().commit_index, LogIndex(1));
        recv(&mut node, accepted(2, 1, 2, 3));
        assert_eq!(node.status().commit_index, LogIndex(3));
        assert_eq!(node.status().role, Role::Follower);
    }

    #[test]
    fn nodes_without_a_configuration_wait_but_take_part() {
        let mut settings = config(1, 0);
        settings.initial_membership = Membership::default();
        let start =
            |settings| RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let mut node = start(settings.clone());
        for _ in 0..100 {
            assert_eq!(node.step(Input::Tick), Ready::default());
        }
        // It votes for a candidate and follows a leader it has never heard
        // of: its configuration may simply be out of date (thesis §4.2).
        let request = Message::RequestVote {
            last_log_index: LogIndex(1),
            last_log_term: Term(1),
            transfer: false,
        };
        let ready = recv(&mut node, msg(8, 1, 2, request));
        let granted = Message::RequestVoteResponse { granted: true };
        assert_eq!(ready.messages[0].message, granted);
        let ready = recv(&mut node, append(9, 1, 3, (0, 0), &[1, 3], 1));
        assert_eq!((ready.entries.len(), ready.committed.len()), (2, 1));
        assert_eq!(node.status().leader, Some(NodeId(9)));
        let ready = recv(&mut node, msg(9, 1, 3, Message::TimeoutNow));
        assert_eq!(ready, Ready::default(), "not a voter");
    }

    #[test]
    fn an_outsider_does_not_disturb_the_cluster() {
        let mut node = settled(3);
        let ask = |transfer| Message::RequestVote {
            last_log_index: LogIndex(99),
            last_log_term: Term(9),
            transfer,
        };
        assert_eq!(recv(&mut node, msg(9, 1, 50, ask(false))), Ready::default());
        let pre_vote = Message::PreVote {
            last_log_index: LogIndex(99),
            last_log_term: Term(9),
        };
        recv(&mut node, msg(9, 1, 50, pre_vote));
        recv(&mut node, accepted(9, 1, 1, 1));
        assert_eq!(node.status().role, Role::Leader);
        assert_eq!(node.status().term, Term(1));
    }

    #[test]
    fn truncation_rolls_back_to_the_snapshots_configuration() {
        let membership = Membership::from_voters((1..=4).map(NodeId));
        let durable = DurableState {
            snapshot: Some(Snapshot {
                meta: SnapshotMeta {
                    last_index: LogIndex(5),
                    last_term: Term(1),
                    membership: membership.clone(),
                },
                data: Arc::new(Vec::new()),
            }),
            ..DurableState::default()
        };
        let mut node = RaftNode::new(config(1, 3), durable, rng_from_seed(1)).unwrap();
        recv(&mut node, config_append(2, 2, (5, 1), &[1, 2, 3, 4, 5], 5));
        assert_eq!(voters(&node), [1, 2, 3, 4, 5]);
        let ready = recv(&mut node, append(3, 1, 3, (5, 1), &[3], 5));
        assert_eq!(ready.truncate_from, Some(LogIndex(6)));
        assert_eq!(node.status().membership, membership);
    }

    #[test]
    fn a_snapshot_brings_its_configuration() {
        // Node 1 waits outside; the snapshot makes it a voter.
        let mut settings = config(1, 0);
        settings.initial_membership = Membership::default();
        let mut node = RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let message = Message::InstallSnapshot {
            meta: SnapshotMeta {
                last_index: LogIndex(7),
                last_term: Term(2),
                membership: Membership::from_voters([1, 2].map(NodeId)),
            },
            offset: 0,
            data: vec![1],
            done: true,
        };
        assert!(recv(&mut node, msg(2, 1, 2, message)).snapshot.is_some());
        assert_eq!(voters(&node), [1, 2]);
        let ready = tick_until(&mut node, |r| !r.messages.is_empty());
        assert!(matches!(ready.messages[0].message, Message::PreVote { .. }));
    }

    #[test]
    fn transfer_waits_for_the_target_and_refuses_proposals() {
        let mut node = settled(3);
        let ready = propose(&mut node);
        persist(&mut node, &ready);
        let transfer = Input::TransferLeader { to: NodeId(2) };
        assert!(sent_timeout_now(&node.step(transfer)).is_empty(), "behind");
        let busy = Some(DropReason::TransferInProgress);
        assert_eq!(refused(&propose(&mut node)), busy);
        assert_eq!(refused(&change(&mut node, add(4))), busy);
        assert!(sent_timeout_now(&recv(&mut node, accepted(3, 1, 1, 2))).is_empty());
        assert_eq!(
            sent_timeout_now(&recv(&mut node, accepted(2, 1, 1, 2))),
            [2]
        );
        assert_eq!(
            sent_timeout_now(&recv(&mut node, accepted(2, 1, 1, 2))),
            [2],
            "repeated in case it was lost"
        );
        for _ in 0..10 {
            node.step(Input::Tick);
            recv(&mut node, accepted(3, 1, 1, 2));
        }
        assert_eq!(refused(&propose(&mut node)), None, "aborted");
        assert!(sent_timeout_now(&recv(&mut node, accepted(2, 1, 1, 3))).is_empty());
    }

    #[test]
    fn transfer_to_a_non_voter_or_from_a_follower_is_ignored() {
        let mut node = settled(3);
        for to in [1, 9] {
            node.step(Input::TransferLeader { to: NodeId(to) });
            assert_eq!(refused(&propose(&mut node)), None);
        }
        let mut follower = self::node(1, 3);
        let transfer = Input::TransferLeader { to: NodeId(2) };
        assert_eq!(follower.step(transfer), Ready::default());
    }

    #[test]
    fn timeout_now_skips_the_pre_vote() {
        let mut node = node(1, 3);
        recv(&mut node, heartbeat(2, 1, 1));
        let ready = recv(&mut node, msg(2, 1, 1, Message::TimeoutNow));
        assert_eq!(node.status().term, Term(2));
        assert_eq!(ready.messages.len(), 2);
        assert!(
            ready
                .messages
                .iter()
                .all(|m| matches!(m.message, Message::RequestVote { transfer: true, .. }))
        );
        let again = recv(&mut node, msg(2, 1, 1, Message::TimeoutNow));
        assert_eq!(again, Ready::default(), "a late copy has an old term");
    }

    #[test]
    fn a_transfer_revokes_the_lease_for_good() {
        let mut settings = config(1, 3);
        settings.lease_ticks = Some(9);
        let mut node = RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let ready = elect(&mut node);
        commit(&mut node, &ready, &[2, 3]);
        let mut read = |id, transfer: bool| {
            // Confirm the round of a fresh heartbeat, then read.
            let seq = node.step(Input::Tick).messages.iter().find_map(|m| {
                if let Message::AppendEntries { read_seq, .. } = m.message {
                    Some(read_seq)
                } else {
                    None
                }
            });
            let mut echo = accepted(3, 1, 1, 1);
            if let Message::AppendEntriesResponse { read_seq, .. } = &mut echo.message {
                *read_seq = seq.expect("a heartbeat");
            }
            recv(&mut node, echo);
            if transfer {
                node.step(Input::TransferLeader { to: NodeId(2) });
            }
            node.step(Input::ReadIndex { id: ReadId(id) })
                .read_states
                .len()
        };
        assert_eq!(read(1, false), 1, "the lease works");
        assert_eq!(read(2, true), 0);
        for id in 3..15 {
            assert_eq!(read(id, false), 0, "even after the transfer timed out");
        }
    }

    fn set(ids: &[u64]) -> ConfChange {
        ConfChange::SetVoters(ids.iter().copied().map(NodeId).collect())
    }

    fn outgoing(node: &RaftNode) -> Vec<u64> {
        let membership = node.status().membership;
        membership.outgoing.keys().map(|id| id.0).collect()
    }

    /// Leader 1 of {1, 2, 3} with caught-up learners 4 and 5; everything is
    /// committed, up to index 3.
    fn with_two_learners() -> RaftNode {
        let mut node = settled(3);
        for id in [4, 5] {
            let ready = change(&mut node, add(id));
            commit(&mut node, &ready, &[2, id]);
        }
        recv(&mut node, accepted(4, 1, 1, 3));
        assert_eq!(node.status().commit_index, LogIndex(3));
        node
    }

    #[test]
    fn a_joint_change_needs_both_majorities_and_ends_by_itself() {
        let mut node = with_two_learners();
        let ready = change(&mut node, set(&[1, 4, 5]));
        assert_eq!(ready.accepted[0].index, LogIndex(4));
        assert_eq!(voters(&node), [1, 4, 5], "in effect at once");
        assert_eq!(outgoing(&node), [1, 2, 3]);
        assert!(node.status().membership.learners.is_empty());

        persist(&mut node, &ready);
        recv(&mut node, accepted(4, 1, 1, 4));
        recv(&mut node, accepted(5, 1, 1, 4));
        assert_eq!(node.status().commit_index, LogIndex(3), "only the new ones");
        let busy = Some(DropReason::ConfChangeInProgress);
        assert_eq!(refused(&change(&mut node, remove(4))), busy);

        // Node 2 completes the old majority; the final configuration follows.
        let ready = recv(&mut node, accepted(2, 1, 1, 4));
        assert_eq!(ready.committed.len(), 1);
        assert_eq!(ready.entries.len(), 1);
        assert_eq!(voters(&node), [1, 4, 5]);
        assert!(!node.status().membership.is_joint());
        assert!(ready.messages.iter().any(|m| m.to == NodeId(3)), "is told");
        assert_eq!(refused(&change(&mut node, remove(4))), busy);

        // The old voters do not count any more, and are forgotten.
        persist(&mut node, &ready);
        recv(&mut node, accepted(2, 1, 1, 5));
        recv(&mut node, accepted(3, 1, 1, 5));
        assert_eq!(node.status().commit_index, LogIndex(4));
        recv(&mut node, accepted(4, 1, 1, 5));
        assert_eq!(node.status().commit_index, LogIndex(5));
        let peers: Vec<u64> = node.status().match_index.iter().map(|p| p.0.0).collect();
        assert_eq!(peers, [4, 5]);
        assert_eq!(refused(&change(&mut node, remove(4))), None);
    }

    #[test]
    fn a_leader_replaced_by_a_joint_change_finishes_it_first() {
        let mut node = with_two_learners();
        let ready = change(&mut node, set(&[4, 5]));
        persist(&mut node, &ready);
        for from in [2, 4] {
            recv(&mut node, accepted(from, 1, 1, 4));
        }
        assert_eq!(
            node.status().commit_index,
            LogIndex(3),
            "one of two is no majority"
        );
        let ready = recv(&mut node, accepted(5, 1, 1, 4));
        assert_eq!(node.status().commit_index, LogIndex(4));
        assert_eq!(node.status().role, Role::Leader);
        persist(&mut node, &ready);
        recv(&mut node, accepted(4, 1, 1, 5));
        assert_eq!(node.status().role, Role::Leader, "until the change commits");
        let ready = recv(&mut node, accepted(5, 1, 1, 5));
        assert_eq!(node.status().role, Role::Follower);
        assert_eq!(sent_timeout_now(&ready).len(), 1);
        for _ in 0..100 {
            assert_eq!(node.step(Input::Tick), Ready::default(), "stays quiet");
        }
    }

    /// Node 1, a voter of {1, 2, 3}, holds a joint entry towards {1, 4, 5}.
    fn in_joint(commit: u64) -> RaftNode {
        let mut node = node(1, 3);
        recv(&mut node, append(2, 1, 1, (0, 0), &[1], 1));
        let mut message = config_append(2, 1, (1, 1), &[1, 4, 5], commit);
        if let Message::AppendEntries { entries, .. } = &mut message.message
            && let EntryPayload::Config(membership) = &mut entries[0].payload
        {
            membership.outgoing = Membership::from_voters([1, 2, 3].map(NodeId)).voters;
        }
        let ready = recv(&mut node, message);
        persist(&mut node, &ready);
        assert!(node.status().membership.is_joint());
        node
    }

    #[test]
    fn an_election_in_a_joint_configuration_needs_both_majorities() {
        for (granting, wins) in [(&[4, 5][..], false), (&[2, 3], false), (&[3, 5], true)] {
            let mut node = in_joint(1);
            let ready = tick_until(&mut node, |r| !r.messages.is_empty());
            let mut asked: Vec<u64> = ready.messages.iter().map(|m| m.to.0).collect();
            asked.sort_unstable();
            assert_eq!(asked, [2, 3, 4, 5], "everybody once");
            for &from in granting {
                recv(
                    &mut node,
                    msg(from, 1, 2, Message::PreVoteResponse { granted: true }),
                );
            }
            let role = node.status().role;
            assert_eq!(role == Role::Candidate, wins, "{granting:?}: {role:?}");
        }
    }

    #[test]
    fn the_next_leader_finishes_a_joint_change() {
        // Whether or not it already knew that the joint entry is committed.
        for commit_index in [1, 2] {
            let mut node = in_joint(commit_index);
            tick_until(&mut node, |r| !r.messages.is_empty());
            for granted in [
                Message::PreVoteResponse { granted: true },
                Message::RequestVoteResponse { granted: true },
            ] {
                for from in [2, 4] {
                    recv(&mut node, msg(from, 1, 2, granted.clone()));
                }
            }
            assert_eq!(node.status().role, Role::Leader);
            assert!(node.status().membership.is_joint(), "nothing of term 2 yet");
            node.step(Input::Persisted {
                index: LogIndex(3),
                term: Term(2),
            });
            for from in [2, 4] {
                recv(&mut node, accepted(from, 1, 2, 3));
            }
            assert_eq!(node.status().commit_index, LogIndex(3));
            assert!(!node.status().membership.is_joint());
            assert_eq!(voters(&node), [1, 4, 5]);
        }
    }

    #[test]
    fn a_joint_change_waits_for_a_transfer_to_end() {
        let mut node = with_two_learners();
        let ready = change(&mut node, set(&[1, 4, 5]));
        persist(&mut node, &ready);
        node.step(Input::TransferLeader { to: NodeId(2) });
        assert_ne!(
            refused(&propose(&mut node)),
            Some(DropReason::TransferInProgress),
            "node 2 leaves"
        );
        // That proposal was accepted, at index 5.
        node.step(Input::TransferLeader { to: NodeId(4) });
        for from in [2, 5] {
            recv(&mut node, accepted(from, 1, 1, 4));
        }
        assert_eq!(node.status().commit_index, LogIndex(4));
        assert!(node.status().membership.is_joint(), "the log must not grow");
        for _ in 0..10 {
            node.step(Input::Tick);
            for from in [2, 5] {
                recv(&mut node, accepted(from, 1, 1, 4));
            }
        }
        assert!(
            !node.status().membership.is_joint(),
            "the transfer timed out"
        );
    }

    #[test]
    fn joint_changes_that_make_no_sense_are_refused() {
        let mut node = with_two_learners();
        let invalid = Some(DropReason::InvalidConfChange);
        for (name, ids) in [
            ("nobody", &[][..]),
            ("no change", &[1, 2, 3]),
            ("a stranger", &[1, 2, 9]),
        ] {
            assert_eq!(refused(&change(&mut node, set(ids))), invalid, "{name}");
        }
        for _ in 0..9 {
            node.step(Input::Tick);
            recv(&mut node, accepted(2, 1, 1, 3));
            recv(&mut node, accepted(4, 1, 1, 3));
        }
        node.step(Input::Tick);
        let behind = Some(DropReason::LearnerBehind);
        assert_eq!(refused(&change(&mut node, set(&[1, 5]))), behind, "silent");
        assert_eq!(refused(&change(&mut node, set(&[1, 4]))), None);
        assert_eq!(
            node.status().membership.learners.len(),
            1,
            "5 stays a learner"
        );
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn faults_allow_unsafe_changes() {
        use crate::Fault;
        let mut node = leader(1, 3);
        node.inject_fault(Fault::ConfChangeBeforeTermCommit);
        assert_eq!(refused(&change(&mut node, add(4))), None);

        let mut node = settled(3);
        node.inject_fault(Fault::ConcurrentConfChanges);
        change(&mut node, remove(3));
        assert_eq!(refused(&change(&mut node, remove(2))), None);
        assert_eq!(voters(&node), [1]);
    }
}
