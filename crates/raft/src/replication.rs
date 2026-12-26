//! Log replication and commit (§5.3, §5.4.2).

use std::collections::BTreeMap;

use crate::message::{AppendResult, Entry, EntryPayload, Message};
use crate::node::{AcceptedProposal, DropReason, ProposalId, RaftNode, Role, fault};
use crate::progress::Progress;
use crate::types::{LogIndex, NodeId, Term};

impl RaftNode {
    /// Takes over after winning an election.
    pub(crate) fn become_leader(&mut self) {
        tracing::info!(node = %self.config.id, term = %self.term, "became leader");
        self.role = Role::Leader;
        self.leader = Some(self.config.id);
        self.votes.clear();
        self.heartbeat_elapsed = 0;
        self.handover = None;
        self.lease_revoked = false;
        let next = self.log.last_index().next();
        self.progress = self
            .membership
            .members()
            .filter(|&id| id != self.config.id)
            .map(|id| (id, Progress::new(next)))
            .collect();
        // An entry of its own term lets the leader commit what earlier
        // leaders left behind (§5.4.2) and learn the commit index (§8).
        self.append_as_leader(EntryPayload::Noop);
        self.replicate_to_all();
    }

    /// Sends heartbeats when they are due (§5.2).
    pub(crate) fn tick_heartbeat(&mut self) {
        self.heartbeat_elapsed += 1;
        if self.heartbeat_elapsed >= self.config.heartbeat_ticks {
            self.heartbeat_elapsed = 0;
            self.start_round();
            // Settles reads that need nobody else's word.
            self.confirm_reads();
        }
    }

    /// Sends every follower an empty append. It names the entry before the
    /// next one to send, so the follower's answer also reveals whether
    /// appends (or their replies) were lost: a rejection restarts probing, an
    /// acceptance frees the whole window.
    pub(crate) fn send_heartbeats(&mut self) {
        let targets: Vec<(NodeId, LogIndex)> = self
            .progress
            .iter()
            .map(|(&id, p)| (id, p.next_index.prev().unwrap_or_default()))
            .collect();
        for (to, prev) in targets {
            // The entry may be compacted away. Position 0 matches every log.
            let (prev_log_index, prev_log_term) = match self.log.term_at(prev) {
                Some(term) => (prev, term),
                None => (LogIndex::ZERO, Term::ZERO),
            };
            self.send(
                to,
                Message::AppendEntries {
                    prev_log_index,
                    prev_log_term,
                    entries: Vec::new(),
                    leader_commit: self.commit_index,
                    read_seq: self.read_seq,
                },
            );
        }
    }

    pub(crate) fn replicate_to_all(&mut self) {
        let peers: Vec<NodeId> = self.progress.keys().copied().collect();
        for to in peers {
            self.replicate_to(to);
        }
    }

    /// Sends `to` the entries it is missing, as far as flow control allows.
    pub(crate) fn replicate_to(&mut self, to: NodeId) {
        while let Some(progress) = self.progress.get_mut(&to) {
            if progress.transfer_mut().is_some() {
                return;
            }
            let next = progress.next_index;
            let prev = next.prev().unwrap_or_default();
            let Some(prev_log_term) = self.log.term_at(prev) else {
                // Compacted away: this follower needs the snapshot (§7).
                self.start_transfer(to);
                return;
            };
            if !progress.can_send(self.config.max_inflight_appends) {
                return;
            }
            let entries = self.log.batch(
                next,
                self.config.max_append_entries,
                self.config.max_append_bytes,
            );
            let Some(last) = entries.last().map(|e| e.index) else {
                return;
            };
            progress.sent(last);
            self.send(
                to,
                Message::AppendEntries {
                    prev_log_index: prev,
                    prev_log_term,
                    entries,
                    leader_commit: self.commit_index,
                    read_seq: self.read_seq,
                },
            );
        }
    }

    /// Handles a client command (§5.3).
    pub(crate) fn on_propose(&mut self, id: ProposalId, data: Vec<u8>) {
        if self.role != Role::Leader {
            let reason = self.not_leader();
            self.out.dropped_proposals.push((id, reason));
            return;
        }
        if self.handover.is_some() {
            let reason = DropReason::TransferInProgress;
            self.out.dropped_proposals.push((id, reason));
            return;
        }
        if fault!(self, LeaderOverwritesOwnLog) && self.log.last_index() > self.commit_index {
            self.truncate_log(self.log.last_index());
        }
        let index = self.append_as_leader(EntryPayload::Command(data));
        self.out.accepted.push(AcceptedProposal {
            id,
            index,
            term: self.term,
        });
        self.replicate_to_all();
    }

    /// The refusal for requests only a leader can serve.
    pub(crate) fn not_leader(&self) -> DropReason {
        DropReason::NotLeader {
            leader_hint: self.leader,
        }
    }

    /// Appends an entry of the current term to the leader's own log. It
    /// counts toward the commit quorum only once `Persisted` says so.
    pub(crate) fn append_as_leader(&mut self, payload: EntryPayload) -> LogIndex {
        let index = self.log.last_index().next();
        self.append_entry(Entry {
            term: self.term,
            index,
            payload,
        });
        index
    }

    /// Appends to the log and to the entries the driver must persist.
    fn append_entry(&mut self, entry: Entry) {
        if let EntryPayload::Config(membership) = &entry.payload {
            // In effect as soon as it is in the log (thesis §4.1).
            self.membership = membership.clone();
            self.config_index = entry.index;
        }
        self.out.entries.push(entry.clone());
        self.log.append(entry);
    }

    /// Drops the log from `from` on, with any configuration set there.
    fn truncate_log(&mut self, from: LogIndex) {
        self.log.truncate_from(from);
        self.persisted_index = self.persisted_index.min(self.log.last_index());
        if self.config_index >= from {
            let (index, membership) = self.log.membership_at(self.log.last_index());
            self.membership = membership.clone();
            self.config_index = index;
        }
        self.out.truncate_from = Some(from);
    }

    /// Stores entries from the leader (§5.3, Figure 2 "AppendEntries").
    pub(crate) fn on_append_entries(
        &mut self,
        from: NodeId,
        prev: LogIndex,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
        read_seq: u64,
    ) {
        let result = self.store_entries(prev, prev_term, entries, leader_commit);
        if let Some(result) = result {
            self.send(from, Message::AppendEntriesResponse { result, read_seq });
        }
    }

    fn store_entries(
        &mut self,
        prev: LogIndex,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
    ) -> Option<AppendResult> {
        // Whatever the snapshot covers is committed, so it matches the
        // leader's log (leader completeness, §5.4.3).
        let matches = prev < self.log.base_index() || self.log.term_at(prev) == Some(prev_term);
        let skip_check = fault!(self, SkipPrevLogCheck) && prev <= self.log.last_index();
        if !matches && !skip_check {
            return Some(self.reject(prev));
        }

        // The last index this message proves to match: not our last index,
        // which may lie in a suffix the leader knows nothing about.
        let last_new = entries.last().map_or(prev, |e| e.index);

        // Only a real conflict may truncate. A delayed or duplicated append
        // is a prefix of what we hold, and the rest may be acknowledged.
        let mut first_new = entries
            .iter()
            .find(|e| e.index > self.log.base_index() && self.log.term_at(e.index) != Some(e.term))
            .map(|e| e.index);
        if fault!(self, TruncateWithoutConflict) && self.log.last_index() > prev {
            first_new = Some(prev.max(self.commit_index).next());
        }
        if let Some(first_new) = first_new {
            if first_new <= self.commit_index {
                // Cannot happen between correct nodes (§5.4.3).
                tracing::error!(
                    node = %self.config.id, term = %self.term, index = %first_new,
                    "refusing an append that conflicts with a committed entry"
                );
                return None;
            }
            if first_new <= self.log.last_index() {
                self.truncate_log(first_new);
            }
            for entry in entries.into_iter().filter(|e| e.index >= first_new) {
                self.append_entry(entry);
            }
        }

        self.advance_commit(leader_commit.min(last_new));
        Some(AppendResult::Accepted {
            match_index: last_new,
        })
    }

    /// Refuses an append whose previous entry is missing or different, with a
    /// hint that lets the leader skip a whole term (§5.3).
    fn reject(&self, prev: LogIndex) -> AppendResult {
        let conflict_term = self.log.term_at(prev);
        AppendResult::Rejected {
            rejected_prev: prev,
            conflict_term,
            conflict_index: if conflict_term.is_some() {
                self.log.first_index_of_run(prev)
            } else {
                self.log.last_index().next()
            },
        }
    }

    /// Tells the leader of an older term about the current one (§5.1).
    pub(crate) fn refuse_stale_append(&mut self, from: NodeId, prev: LogIndex, read_seq: u64) {
        let result = AppendResult::Rejected {
            rejected_prev: prev,
            conflict_term: None,
            conflict_index: self.log.last_index().next(),
        };
        self.send(from, Message::AppendEntriesResponse { result, read_seq });
    }

    /// Records that `from` durably matches this log up to `index`, and sends
    /// what comes next.
    pub(crate) fn on_accepted(&mut self, from: NodeId, index: LogIndex) {
        if index > self.log.last_index() {
            tracing::warn!(peer = %from, %index, "ignoring an impossible ack");
            return;
        }
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };
        if progress.accepted(index) {
            self.maybe_commit();
        }
        self.replicate_to(from);
        self.advance_handover(from);
    }

    /// Digests a follower's reply.
    pub(crate) fn on_append_response(&mut self, from: NodeId, result: AppendResult) {
        match result {
            AppendResult::Accepted { match_index } => self.on_accepted(from, match_index),
            AppendResult::Rejected {
                rejected_prev,
                conflict_term,
                conflict_index,
            } => {
                let Some(progress) = self.progress.get_mut(&from) else {
                    return;
                };
                if !progress.is_current_rejection(rejected_prev) {
                    return;
                }
                // If we have the follower's conflicting term, the logs may
                // agree up to our last entry of it; otherwise skip that term
                // entirely (§5.3).
                let hint = conflict_term
                    .and_then(|term| self.log.last_index_of_term(term, rejected_prev))
                    .map_or(conflict_index, LogIndex::next);
                // Never past the rejected position, so probing always ends.
                progress.probe_from(hint.min(rejected_prev));
                self.replicate_to(from);
            }
        }
    }

    /// Records that the driver made the log durable up to `index`.
    pub(crate) fn on_persisted(&mut self, index: LogIndex, term: Term) {
        // A different term means the entry was truncated meanwhile.
        if index <= self.persisted_index || self.log.term_at(index) != Some(term) {
            return;
        }
        self.persisted_index = index;
        if self.role == Role::Leader {
            self.maybe_commit();
        }
    }

    /// Commits what a majority of voters has stored durably (§5.3, §5.4.2).
    pub(crate) fn maybe_commit(&mut self) {
        let index = self.quorum_value(self.persisted_index, |p| p.match_index);
        // Only entries of the current term are committed by counting; earlier
        // ones follow along (§5.4.2, Figure 8).
        let current = self.log.term_at(index) == Some(self.term);
        if current || fault!(self, CommitPreviousTermByCount) {
            self.advance_commit(index);
            self.settle_membership();
        }
    }

    /// The highest value that a majority of voters has reached, given this
    /// node's own and a way to read the others'. Learners never count, and
    /// neither does this node if it is not a voter (thesis §4.2). A joint
    /// configuration needs both majorities, so the lower value holds (§6).
    pub(crate) fn quorum_value<T: Ord + Default + Copy>(
        &self,
        own: T,
        of_peer: impl Fn(&Progress) -> T,
    ) -> T {
        let reached = |voters: &BTreeMap<NodeId, String>| {
            let mut values: Vec<T> = voters
                .keys()
                .map(|id| {
                    if *id == self.config.id {
                        own
                    } else {
                        self.progress.get(id).map_or_else(T::default, &of_peer)
                    }
                })
                .collect();
            values.sort_unstable_by(|a, b| b.cmp(a));
            values.get(voters.len() / 2).copied().unwrap_or_default()
        };
        let membership = self.counted_membership();
        let value = reached(&membership.voters);
        if membership.is_joint() {
            value.min(reached(&membership.outgoing))
        } else {
            value
        }
    }

    /// Moves the commit index forward and hands out the entries to apply.
    pub(crate) fn advance_commit(&mut self, to: LogIndex) {
        let to = to.min(self.log.last_index());
        if to <= self.commit_index {
            return;
        }
        let committed = self.log.between(self.commit_index, to);
        self.out.committed.extend_from_slice(committed);
        self.commit_index = to;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::Envelope;
    use crate::node::{Input, Ready};
    use crate::testutil::*;

    fn result(ready: &Ready) -> AppendResult {
        ready
            .messages
            .iter()
            .find_map(|m| match m.message {
                Message::AppendEntriesResponse { result, .. } => Some(result),
                _ => None,
            })
            .expect("a reply to the append")
    }

    fn ok(match_index: u64) -> AppendResult {
        AppendResult::Accepted {
            match_index: LogIndex(match_index),
        }
    }

    fn no(prev: u64, term: Option<u64>, index: u64) -> AppendResult {
        AppendResult::Rejected {
            rejected_prev: LogIndex(prev),
            conflict_term: term.map(Term),
            conflict_index: LogIndex(index),
        }
    }

    fn rejected(from: u64, term: u64, result: AppendResult) -> Envelope {
        let message = Message::AppendEntriesResponse {
            result,
            read_seq: 0,
        };
        msg(from, 1, term, message)
    }

    fn terms(node: &RaftNode) -> Vec<u64> {
        node.log_entries().iter().map(|e| e.term.0).collect()
    }

    /// (previous index, entries) of every append sent to `to`.
    fn appends(ready: &Ready, to: u64) -> Vec<(u64, usize)> {
        ready
            .messages
            .iter()
            .filter(|m| m.to == NodeId(to))
            .filter_map(|m| match &m.message {
                Message::AppendEntries {
                    prev_log_index,
                    entries,
                    ..
                } => Some((prev_log_index.0, entries.len())),
                _ => None,
            })
            .collect()
    }

    fn propose(node: &mut RaftNode, id: u64) -> Ready {
        node.step(Input::Propose {
            id: ProposalId(id),
            data: vec![id as u8; 10],
        })
    }

    #[test]
    fn follower_append_rules() {
        struct Case {
            name: &'static str,
            log: &'static [u64],
            append: Envelope,
            result: AppendResult,
            log_after: &'static [u64],
            truncated: Option<u64>,
            commit: u64,
        }
        // Everything is sent by node 2, the leader of term 5.
        let send = |prev, new: &[u64], commit| append(2, 1, 5, prev, new, commit);
        for c in [
            Case {
                name: "first entries",
                log: &[],
                append: send((0, 0), &[1, 2], 0),
                result: ok(2),
                log_after: &[1, 2],
                truncated: None,
                commit: 0,
            },
            Case {
                name: "log too short",
                log: &[1],
                append: send((4, 2), &[5], 9),
                result: no(4, None, 2),
                log_after: &[1],
                truncated: None,
                commit: 0,
            },
            Case {
                name: "previous entry differs: hint names the whole term",
                log: &[1, 3, 3, 3],
                append: send((4, 4), &[5], 9),
                result: no(4, Some(3), 2),
                log_after: &[1, 3, 3, 3],
                truncated: None,
                commit: 0,
            },
            Case {
                name: "real conflict truncates",
                log: &[1, 2, 2, 2],
                append: send((1, 1), &[2, 4], 0),
                result: ok(3),
                log_after: &[1, 2, 4],
                truncated: Some(3),
                commit: 0,
            },
            Case {
                name: "delayed append keeps later entries",
                log: &[1, 2, 2, 5],
                append: send((1, 1), &[2], 0),
                result: ok(2),
                log_after: &[1, 2, 2, 5],
                truncated: None,
                commit: 0,
            },
            Case {
                name: "overlap appends only what is new",
                log: &[1, 2],
                append: send((0, 0), &[1, 2, 5], 0),
                result: ok(3),
                log_after: &[1, 2, 5],
                truncated: None,
                commit: 0,
            },
            Case {
                name: "commit stops at the last new entry",
                log: &[1, 2, 2, 2],
                append: send((1, 1), &[2], 4),
                result: ok(2),
                log_after: &[1, 2, 2, 2],
                truncated: None,
                commit: 2,
            },
            Case {
                name: "heartbeat commits only up to prev",
                log: &[1, 2, 2],
                append: send((1, 1), &[], 3),
                result: ok(1),
                log_after: &[1, 2, 2],
                truncated: None,
                commit: 1,
            },
            Case {
                name: "commit follows the leader when it is behind",
                log: &[1],
                append: send((1, 1), &[5, 5], 2),
                result: ok(3),
                log_after: &[1, 5, 5],
                truncated: None,
                commit: 2,
            },
        ] {
            let mut node = node_with_log(1, 3, 5, None, c.log);
            let ready = recv(&mut node, c.append);
            assert_eq!(result(&ready), c.result, "{}", c.name);
            assert_eq!(terms(&node), c.log_after, "{}", c.name);
            assert_eq!(ready.truncate_from, c.truncated.map(LogIndex), "{}", c.name);
            assert_eq!(node.status().commit_index, LogIndex(c.commit), "{}", c.name);
            assert_eq!(ready.committed.len() as u64, c.commit, "{}", c.name);
        }
    }

    #[test]
    fn duplicated_appends_change_nothing() {
        let mut node = node(1, 3);
        let message = append(2, 1, 1, (0, 0), &[1, 1], 2);
        let first = recv(&mut node, message.clone());
        assert_eq!((first.entries.len(), first.committed.len()), (2, 2));
        let second = recv(&mut node, message);
        assert_eq!(result(&second), ok(2));
        assert!(second.entries.is_empty() && second.committed.is_empty());
        assert_eq!(second.truncate_from, None);
    }

    #[test]
    fn a_committed_entry_is_never_replaced() {
        let mut node = node(1, 3);
        recv(&mut node, append(2, 1, 1, (0, 0), &[1, 1], 2));
        let ready = recv(&mut node, append(3, 1, 4, (0, 0), &[3], 0));
        assert_eq!(terms(&node), [1, 1]);
        assert!(ready.messages.is_empty());
    }

    #[test]
    fn malformed_appends_are_ignored() {
        let gap = |term, prev, index, entry_term| {
            let mut m = append(2, 1, term, (prev, 0), &[entry_term], 0);
            if let Message::AppendEntries { entries, .. } = &mut m.message {
                entries[0].index = LogIndex(index);
            }
            m
        };
        for (name, message) in [
            ("gap after prev", gap(1, 0, 2, 1)),
            ("entry from a later term", gap(1, 0, 1, 2)),
            ("index overflow", gap(1, u64::MAX, 0, 1)),
            ("term overflow", append(2, 1, u64::MAX, (0, 0), &[], 0)),
            ("not for us", append(2, 3, 1, (0, 0), &[1], 0)),
            ("from ourselves", append(1, 1, 1, (0, 0), &[1], 0)),
            ("entry terms go back", append(2, 1, 5, (0, 0), &[3, 2], 0)),
        ] {
            let mut node = node(1, 3);
            assert_eq!(recv(&mut node, message), Ready::default(), "{name}");
        }
    }

    #[test]
    fn leader_commits_with_a_durable_majority_only() {
        // Our own copy does not count before `Persisted`.
        let mut node = node(1, 3);
        let ready = elect(&mut node);
        assert!(recv(&mut node, accepted(2, 1, 1, 1)).committed.is_empty());
        assert_eq!(persist(&mut node, &ready).committed.len(), 1);

        // Two followers are a majority without us.
        let mut node = self::node(1, 3);
        elect(&mut node);
        recv(&mut node, accepted(2, 1, 1, 1));
        assert_eq!(recv(&mut node, accepted(3, 1, 1, 1)).committed.len(), 1);
    }

    #[test]
    fn earlier_terms_commit_only_through_the_current_one() {
        // Figure 8: entry 1 is from term 1, the leader is in term 3.
        let mut node = node_with_log(1, 3, 2, None, &[1]);
        let ready = elect(&mut node);
        persist(&mut node, &ready);
        assert!(recv(&mut node, accepted(2, 1, 3, 1)).committed.is_empty());
        assert_eq!(recv(&mut node, accepted(2, 1, 3, 2)).committed.len(), 2);
    }

    #[test]
    fn stale_persisted_acks_are_ignored() {
        let mut node = node(1, 3);
        recv(&mut node, append(2, 1, 1, (0, 0), &[1, 1], 0));
        recv(&mut node, append(3, 1, 2, (0, 0), &[2], 0));
        for (index, term) in [(2, 1), (1, 1), (9, 2)] {
            node.step(Input::Persisted {
                index: LogIndex(index),
                term: Term(term),
            });
            assert_eq!(node.persisted_index, LogIndex(0));
        }
        node.step(Input::Persisted {
            index: LogIndex(1),
            term: Term(2),
        });
        assert_eq!(node.persisted_index, LogIndex(1));
    }

    #[test]
    fn proposals_go_to_the_leader() {
        let mut follower = node(1, 3);
        recv(&mut follower, heartbeat(2, 1, 1));
        let ready = propose(&mut follower, 7);
        let reason = DropReason::NotLeader {
            leader_hint: Some(NodeId(2)),
        };
        assert_eq!(ready.dropped_proposals, [(ProposalId(7), reason)]);

        let mut leader = leader(1, 3);
        let ready = propose(&mut leader, 7);
        assert_eq!(
            ready.accepted,
            [AcceptedProposal {
                id: ProposalId(7),
                index: LogIndex(2),
                term: Term(1),
            }]
        );
        assert_eq!(ready.entries.len(), 1);
    }

    #[test]
    fn conflict_hints_skip_whole_terms() {
        // Leader log: 1 1 4 4 5 5 + no-op of term 7 at index 7.
        for (name, reply, next) in [
            ("too short", no(6, None, 3), 3),
            ("term we have", no(6, Some(4), 2), 5),
            ("term we lack", no(6, Some(3), 2), 2),
            ("nonsense hint", no(6, None, u64::MAX), 6),
            ("zero hint", no(6, None, 0), 1),
        ] {
            let mut node = node_with_log(1, 3, 6, None, &[1, 1, 4, 4, 5, 5]);
            elect(&mut node);
            let ready = recv(&mut node, rejected(2, 7, reply));
            assert_eq!(
                appends(&ready, 2),
                [(next - 1, 8 - next as usize)],
                "{name}"
            );
        }
    }

    #[test]
    fn stale_rejections_do_not_move_the_leader_back() {
        let mut node = leader(1, 3);
        recv(&mut node, accepted(2, 1, 1, 1));
        let ready = recv(&mut node, rejected(2, 1, no(1, None, 1)));
        assert!(ready.messages.is_empty());
        assert_eq!(node.status().match_index[0], (NodeId(2), LogIndex(1)));
        let ready = recv(&mut node, accepted(2, 1, 1, 99));
        assert_eq!(ready, Ready::default(), "impossible ack");
    }

    #[test]
    fn window_limits_and_recovers_from_loss() {
        let mut settings = config(1, 3);
        settings.max_inflight_appends = 2;
        settings.max_append_entries = 2;
        let mut node =
            RaftNode::new(settings, Default::default(), crate::rng_from_seed(1)).unwrap();
        elect(&mut node);
        recv(&mut node, accepted(2, 1, 1, 1));
        let sent: Vec<usize> = (0..5)
            .map(|id| appends(&propose(&mut node, id), 2).len())
            .collect();
        assert_eq!(sent, [1, 1, 0, 0, 0], "two in flight at most");

        // Both appends are lost. The heartbeat names index 3, which the
        // follower lacks, so replication restarts from what it has.
        let beat = node.step(Input::Tick);
        assert_eq!(appends(&beat, 2), [(3, 0)]);
        let ready = recv(&mut node, rejected(2, 1, no(3, None, 2)));
        assert_eq!(appends(&ready, 2), [(1, 2)], "probe with a full batch");
        let ready = recv(&mut node, accepted(2, 1, 1, 3));
        assert_eq!(appends(&ready, 2), [(3, 2), (5, 1)]);

        // The appends arrive but the replies are lost: the heartbeat's own
        // acceptance opens the window again.
        assert!(appends(&propose(&mut node, 9), 2).is_empty());
        let ready = recv(&mut node, accepted(2, 1, 1, 6));
        assert_eq!(appends(&ready, 2), [(6, 1)]);
    }

    #[test]
    fn a_lost_probe_is_sent_again_after_a_heartbeat() {
        let mut node = leader(1, 3);
        assert!(appends(&propose(&mut node, 1), 2).is_empty(), "probing");
        assert_eq!(appends(&node.step(Input::Tick), 2), [(0, 0)]);
        let ready = recv(&mut node, accepted(2, 1, 1, 0));
        assert_eq!(appends(&ready, 2), [(0, 2)]);
    }

    #[test]
    fn truncation_rolls_the_configuration_back() {
        use crate::message::Membership;
        let mut node = node(1, 3);
        let mut message = append(2, 1, 1, (0, 0), &[1, 1], 0);
        let bigger = Membership::from_voters((1..=4).map(NodeId));
        if let Message::AppendEntries { entries, .. } = &mut message.message {
            entries[1].payload = EntryPayload::Config(bigger.clone());
        }
        recv(&mut node, message);
        assert_eq!(node.status().membership, bigger);
        recv(&mut node, append(3, 1, 2, (1, 1), &[2], 0));
        assert_eq!(node.status().membership.voters.len(), 3);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn faults_break_the_replication_rules() {
        use crate::Fault;
        let mut node = node_with_log(1, 3, 2, None, &[1]);
        node.inject_fault(Fault::CommitPreviousTermByCount);
        elect(&mut node);
        assert_eq!(recv(&mut node, accepted(2, 1, 3, 1)).committed.len(), 1);

        let mut node = node_with_log(1, 3, 5, None, &[1, 2, 2]);
        node.inject_fault(Fault::TruncateWithoutConflict);
        recv(&mut node, append(2, 1, 5, (1, 1), &[2], 0));
        assert_eq!(terms(&node), [1, 2]);

        let mut node = node_with_log(1, 3, 5, None, &[1, 2]);
        node.inject_fault(Fault::SkipPrevLogCheck);
        recv(&mut node, append(2, 1, 5, (2, 4), &[5], 0));
        assert_eq!(terms(&node), [1, 2, 5]);

        let mut node = leader(1, 3);
        node.inject_fault(Fault::LeaderOverwritesOwnLog);
        let ready = propose(&mut node, 1);
        assert_eq!(ready.truncate_from, Some(LogIndex(1)));
        assert_eq!(node.status().last_index, LogIndex(1));
    }
}
