//! Log compaction and snapshot transfer (§7, thesis ch. 5).

use std::sync::Arc;

use crate::message::{Message, Snapshot, SnapshotMeta};
use crate::node::RaftNode;
use crate::types::{LogIndex, NodeId, Term};

/// A snapshot being received, up to `data.len()` bytes so far. All of it comes
/// from the leader of `term`: another leader may encode the same state
/// differently, so their chunks must never be joined.
#[derive(Debug)]
pub(crate) struct Incoming {
    term: Term,
    meta: SnapshotMeta,
    data: Vec<u8>,
}

impl RaftNode {
    /// Drops the log the driver's snapshot covers (§7). An index that is
    /// already covered changes nothing.
    pub(crate) fn on_compact(&mut self, index: LogIndex, data: Vec<u8>) {
        if index <= self.log.base_index() {
            return;
        }
        let Some(meta) = self.snapshot_meta(index) else {
            tracing::warn!(node = %self.config.id, %index, "ignoring a snapshot of uncommitted state");
            return;
        };
        let data = Arc::new(data);
        self.log.compact(Snapshot { meta, data });
    }

    /// Starts sending `to` the latest snapshot, because the entries it needs
    /// are gone.
    pub(crate) fn start_transfer(&mut self, to: NodeId) {
        let Some(snapshot) = self.log.snapshot().cloned() else {
            return;
        };
        if let Some(progress) = self.progress.get_mut(&to) {
            tracing::info!(
                node = %self.config.id, peer = %to, index = %snapshot.meta.last_index,
                "sending a snapshot"
            );
            // The transfer keeps this snapshot even if the log is compacted
            // again meanwhile; otherwise it might never finish.
            progress.start_transfer(snapshot);
            self.send_chunk(to);
        }
    }

    /// Sends the chunk the follower needs next.
    fn send_chunk(&mut self, to: NodeId) {
        let Some(transfer) = self.progress.get_mut(&to).and_then(|p| p.transfer_mut()) else {
            return;
        };
        transfer.idle_ticks = 0;
        let data = &transfer.snapshot.data;
        let start = transfer.offset.min(data.len());
        let end = start
            .saturating_add(self.config.snapshot_chunk_bytes)
            .min(data.len());
        let message = Message::InstallSnapshot {
            meta: transfer.snapshot.meta.clone(),
            offset: start as u64,
            data: data[start..end].to_vec(),
            done: end == data.len(),
        };
        self.send(to, message);
    }

    /// Repeats chunks that got no answer for an election timeout, as long as
    /// the follower answers heartbeats.
    pub(crate) fn tick_transfers(&mut self) {
        let patience = self.config.election_timeout_ticks;
        let mut stalled = Vec::new();
        for (&id, progress) in &mut self.progress {
            let active = progress.silent_ticks < patience;
            if let Some(transfer) = progress.transfer_mut() {
                transfer.idle_ticks += 1;
                if transfer.idle_ticks >= patience && active {
                    stalled.push(id);
                }
            }
        }
        for to in stalled {
            self.send_chunk(to);
        }
    }

    /// Digests a follower's reply to a chunk.
    pub(crate) fn on_snapshot_response(
        &mut self,
        from: NodeId,
        last_index: LogIndex,
        next_offset: u64,
        done: bool,
    ) {
        if done {
            // It holds everything up to there, just as if it had accepted
            // the entries.
            self.on_accepted(from, last_index);
            return;
        }
        let Some(transfer) = self.progress.get_mut(&from).and_then(|p| p.transfer_mut()) else {
            return;
        };
        let Ok(next) = usize::try_from(next_offset) else {
            return;
        };
        // The same offset again is a duplicate; answering it would double
        // the traffic. A lower one means the follower lost its buffer.
        if transfer.snapshot.meta.last_index == last_index
            && next != transfer.offset
            && next <= transfer.snapshot.data.len()
        {
            transfer.offset = next;
            self.send_chunk(from);
        }
    }

    /// Receives one chunk from the leader (§7, Figure 13).
    pub(crate) fn on_install_snapshot(
        &mut self,
        from: NodeId,
        meta: SnapshotMeta,
        offset: u64,
        data: &[u8],
        done: bool,
    ) {
        let last_index = meta.last_index;
        // If our log already holds the last entry covered, it matches up to
        // there and the entries after it must stay: they may have been
        // acknowledged (Figure 13, step 6). Installing would make the driver
        // drop them, so only take the news that this prefix is committed.
        if last_index <= self.commit_index || self.log.term_at(last_index) == Some(meta.last_term) {
            self.advance_commit(last_index);
            if (self.incoming.as_ref()).is_some_and(|i| i.meta.last_index <= last_index) {
                self.incoming = None;
            }
            let end = offset.saturating_add(data.len() as u64);
            self.reply_to_chunk(from, last_index, end, true);
            return;
        }

        self.incoming.take_if(|i| i.term != self.term);
        if let Some(current) = &self.incoming
            && current.meta.last_index > last_index
        {
            // A late chunk of a snapshot the leader has given up on.
            return;
        }
        if self.incoming.as_ref().is_none_or(|i| i.meta != meta) {
            self.incoming = Some(Incoming {
                term: self.term,
                meta,
                data: Vec::new(),
            });
        }
        let Some(incoming) = &mut self.incoming else {
            return;
        };
        // Anything but the next chunk is late, repeated or early. The reply
        // says where to go on.
        if offset == incoming.data.len() as u64 {
            if incoming.data.len().saturating_add(data.len()) > self.config.max_snapshot_bytes {
                // Asking for more would only repeat this. The operator has to
                // raise the limit.
                tracing::error!(
                    node = %self.config.id, index = %last_index,
                    limit = self.config.max_snapshot_bytes,
                    "refusing a snapshot above the size limit"
                );
                self.incoming = None;
                return;
            }
            incoming.data.extend_from_slice(data);
            if done && let Some(complete) = self.incoming.take() {
                self.install(complete);
                self.reply_to_chunk(from, last_index, offset + data.len() as u64, true);
                return;
            }
        }
        let received = self.incoming.as_ref().map_or(0, |i| i.data.len() as u64);
        self.reply_to_chunk(from, last_index, received, false);
    }

    pub(crate) fn reply_to_chunk(
        &mut self,
        to: NodeId,
        last_index: LogIndex,
        next_offset: u64,
        done: bool,
    ) {
        let message = Message::InstallSnapshotResponse {
            last_index,
            next_offset,
            done,
        };
        self.send(to, message);
    }

    /// Replaces the state and the whole log with a snapshot. The log is
    /// known to conflict with it or to end before it.
    fn install(&mut self, incoming: Incoming) {
        let last_index = incoming.meta.last_index;
        tracing::info!(node = %self.config.id, index = %last_index, "installing a snapshot");
        let snapshot = Snapshot {
            meta: incoming.meta,
            data: Arc::new(incoming.data),
        };
        self.membership = snapshot.meta.membership.clone();
        self.config_index = last_index;
        self.commit_index = last_index;
        self.applied_index = last_index;
        self.persisted_index = last_index;
        self.log.reset(snapshot.clone());
        self.out.snapshot = Some(snapshot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{DurableState, Envelope, HardState, Membership};
    use crate::node::{Input, ProposalId, Ready};
    use crate::rng::rng_from_seed;
    use crate::testutil::*;

    const DATA: &[u8] = b"0123456789";

    fn meta(index: u64, term: u64) -> SnapshotMeta {
        SnapshotMeta {
            last_index: LogIndex(index),
            last_term: Term(term),
            membership: Membership::from_voters((1..=4).map(NodeId)),
        }
    }

    /// Bytes `range` of a snapshot at `index`, sent by node 2 in term 5.
    fn chunk(index: u64, range: std::ops::Range<usize>) -> Envelope {
        let message = Message::InstallSnapshot {
            meta: meta(index, 3),
            offset: range.start as u64,
            data: DATA[range.clone()].to_vec(),
            done: range.end == DATA.len(),
        };
        msg(2, 1, 5, message)
    }

    /// (last index, next offset, done) of the reply.
    fn reply(ready: &Ready) -> Option<(u64, u64, bool)> {
        ready.messages.iter().find_map(|m| match m.message {
            Message::InstallSnapshotResponse {
                last_index,
                next_offset,
                done,
            } => Some((last_index.0, next_offset, done)),
            _ => None,
        })
    }

    /// (last index, offset, length, done) of the chunks sent.
    fn chunks(ready: &Ready) -> Vec<(u64, u64, usize, bool)> {
        let messages = ready.messages.iter();
        messages
            .filter_map(|m| match &m.message {
                Message::InstallSnapshot {
                    meta,
                    offset,
                    data,
                    done,
                } => Some((meta.last_index.0, *offset, data.len(), *done)),
                _ => None,
            })
            .collect()
    }

    fn response(last_index: u64, next_offset: u64, done: bool) -> Envelope {
        let message = Message::InstallSnapshotResponse {
            last_index: LogIndex(last_index),
            next_offset,
            done,
        };
        msg(2, 1, 1, message)
    }

    fn compact(node: &mut RaftNode, index: u64) -> Ready {
        node.step(Input::Compact {
            index: LogIndex(index),
            data: DATA.to_vec(),
        })
    }

    #[test]
    fn chunks_assemble_in_any_order_with_repeats() {
        let mut node = node_with_log(1, 3, 5, None, &[1, 2]);
        for (name, range, expected) in [
            ("early", 4..8, (9, 0, false)),
            ("first", 0..4, (9, 4, false)),
            ("repeated", 0..4, (9, 4, false)),
            ("skipping ahead", 8..10, (9, 4, false)),
            ("second", 4..8, (9, 8, false)),
        ] {
            let ready = recv(&mut node, chunk(9, range));
            assert_eq!(reply(&ready), Some(expected), "{name}");
            assert_eq!(ready.snapshot, None, "{name}");
        }
        let ready = recv(&mut node, chunk(9, 8..10));
        assert_eq!(reply(&ready), Some((9, 10, true)));
        let snapshot = ready.snapshot.expect("the snapshot is complete");
        assert_eq!((&snapshot.meta, &snapshot.data[..]), (&meta(9, 3), DATA));
        let status = node.status();
        assert_eq!(
            [status.commit_index, status.applied_index, status.last_index],
            [LogIndex(9); 3]
        );
        assert_eq!(
            (status.last_term, status.membership.voters.len()),
            (Term(3), 4)
        );
        assert!(node.log_entries().is_empty());

        // The final chunk again: nothing to install, but the leader hears it.
        let ready = recv(&mut node, chunk(9, 8..10));
        assert_eq!((reply(&ready), ready.snapshot), (Some((9, 10, true)), None));

        // Replication goes on right after the snapshot.
        let ready = recv(&mut node, append(2, 1, 5, (9, 3), &[5], 10));
        assert_eq!((ready.entries.len(), ready.committed.len()), (1, 1));
    }

    #[test]
    fn chunks_of_different_snapshots_do_not_mix() {
        let mut node = node_with_log(1, 3, 5, None, &[]);
        recv(&mut node, chunk(9, 0..4));
        let ready = recv(&mut node, chunk(12, 4..8));
        assert_eq!(reply(&ready), Some((12, 0, false)), "newer: start over");
        recv(&mut node, chunk(12, 0..8));
        assert_eq!(reply(&recv(&mut node, chunk(9, 4..8))), None, "older");
        let ready = recv(&mut node, chunk(12, 8..10));
        assert_eq!(ready.snapshot.unwrap().data[..], *DATA);
    }

    #[test]
    fn a_snapshot_above_the_limit_is_refused() {
        let mut settings = config(1, 3);
        for (limit, fits) in [(DATA.len(), true), (DATA.len() - 1, false)] {
            settings.max_snapshot_bytes = limit;
            let mut node =
                RaftNode::new(settings.clone(), DurableState::default(), rng_from_seed(1)).unwrap();
            recv(&mut node, chunk(9, 0..8));
            let ready = recv(&mut node, chunk(9, 8..10));
            assert_eq!(ready.snapshot.is_some(), fits);
            assert_eq!(reply(&ready).is_some(), fits);
            assert!(node.incoming.is_none());
        }
    }

    #[test]
    fn a_new_term_discards_a_partial_snapshot() {
        let mut node = node_with_log(1, 3, 5, None, &[]);
        recv(&mut node, chunk(9, 0..4));
        let mut next = chunk(9, 4..8);
        next.term = Term(6);
        assert_eq!(reply(&recv(&mut node, next)), Some((9, 0, false)));
    }

    #[test]
    fn campaigning_discards_a_partial_snapshot() {
        // Half of node 2's snapshot has arrived when node 1 runs in term 6
        // and loses to node 3, whose own snapshot may be older or may cover
        // the same entries with other bytes.
        for index in [7, 9] {
            let mut node = node_with_log(1, 3, 5, None, &[]);
            recv(&mut node, chunk(9, 0..4));
            tick_until(&mut node, |r| !r.messages.is_empty());
            let granted = Message::PreVoteResponse { granted: true };
            recv(&mut node, msg(3, 1, 6, granted));
            assert_eq!(node.status().term, Term(6));

            let from_new_leader = |range| {
                let mut message = chunk(index, range);
                (message.from, message.term) = (NodeId(3), Term(6));
                message
            };
            let ready = recv(&mut node, from_new_leader(4..8));
            assert_eq!(reply(&ready), Some((index, 0, false)), "starts over");
            let ready = recv(&mut node, from_new_leader(0..10));
            assert!(ready.snapshot.is_some());
        }
    }

    #[test]
    fn a_matching_log_is_kept() {
        let mut node = node_with_log(1, 3, 5, None, &[1, 3, 3, 4]);
        let ready = recv(&mut node, chunk(3, 0..4));
        assert_eq!(reply(&ready), Some((3, 4, true)), "no need for the rest");
        assert_eq!((ready.snapshot, ready.truncate_from), (None, None));
        assert_eq!(ready.committed.len(), 3);
        assert_eq!(node.status().last_index, LogIndex(4));
    }

    #[test]
    fn a_conflicting_log_is_replaced() {
        let mut node = node_with_log(1, 3, 5, None, &[1, 1, 1, 1]);
        let ready = recv(&mut node, chunk(3, 0..10));
        assert!(ready.snapshot.is_some() && ready.committed.is_empty());
        assert_eq!(node.status().last_index, LogIndex(3));
    }

    #[test]
    fn a_stale_leader_learns_the_term_from_its_snapshot() {
        let mut node = node_with_log(1, 3, 8, None, &[]);
        let ready = recv(&mut node, chunk(9, 0..10));
        assert_eq!(ready.messages[0].term, Term(8));
        assert_eq!((reply(&ready), ready.snapshot), (Some((9, 0, false)), None));
    }

    #[test]
    fn restart_begins_at_the_snapshot() {
        let durable = DurableState {
            hard_state: HardState {
                term: Term(4),
                voted_for: None,
            },
            snapshot: Some(Snapshot {
                meta: meta(5, 3),
                data: Arc::new(DATA.to_vec()),
            }),
            entries: entries(6, &[3, 4]),
        };
        let mut node = RaftNode::new(config(1, 3), durable, rng_from_seed(1)).unwrap();
        let status = node.status();
        assert_eq!(status.commit_index, LogIndex(5));
        assert_eq!(status.applied_index, LogIndex(5));
        assert_eq!(status.last_index, LogIndex(7));
        assert_eq!(status.membership.voters.len(), 4);
        let ready = recv(&mut node, append(2, 1, 4, (7, 4), &[], 7));
        let committed: Vec<u64> = ready.committed.iter().map(|e| e.index.0).collect();
        assert_eq!(committed, [6, 7]);
    }

    /// A leader with entries 1 to 6 committed by node 3; node 2 is silent.
    fn compacting_leader(chunk_bytes: usize) -> RaftNode {
        let mut settings = config(1, 3);
        settings.snapshot_chunk_bytes = chunk_bytes;
        let mut node = RaftNode::new(settings, DurableState::default(), rng_from_seed(1)).unwrap();
        let mut ready = elect(&mut node);
        for id in 1..=5 {
            persist(&mut node, &ready);
            ready = node.step(Input::Propose {
                id: ProposalId(id),
                data: vec![1],
            });
        }
        persist(&mut node, &ready);
        recv(&mut node, accepted(3, 1, 1, 6));
        assert_eq!(node.status().commit_index, LogIndex(6));
        node
    }

    #[test]
    fn compaction_keeps_the_tail_and_ignores_bad_indexes() {
        let mut node = compacting_leader(4);
        assert_eq!(compact(&mut node, 7), Ready::default(), "not committed");
        assert_eq!(node.status().snapshot_index, LogIndex(0));
        compact(&mut node, 4);
        compact(&mut node, 3);
        compact(&mut node, 4);
        let status = node.status();
        assert_eq!(status.snapshot_index, LogIndex(4));
        assert_eq!(status.last_index, LogIndex(6));
        assert_eq!(node.log_entries()[0].index, LogIndex(5));
        assert_eq!(node.snapshot_meta(LogIndex(3)), None);
    }

    #[test]
    fn a_follower_behind_the_log_gets_the_snapshot_then_entries() {
        let mut node = compacting_leader(4);
        compact(&mut node, 4);
        // Node 2 answers the position-0 heartbeat.
        let ready = recv(&mut node, accepted(2, 1, 1, 0));
        assert_eq!(chunks(&ready), [(4, 0, 4, false)]);
        // Compacting further does not disturb the transfer.
        compact(&mut node, 5);
        let ready = recv(&mut node, response(4, 4, false));
        assert_eq!(chunks(&ready), [(4, 4, 4, false)]);
        for stale in [
            response(4, 4, false),
            response(3, 8, false),
            response(4, 99, false),
        ] {
            assert!(chunks(&recv(&mut node, stale)).is_empty());
        }
        let ready = recv(&mut node, response(4, 0, false));
        assert_eq!(chunks(&ready), [(4, 0, 4, false)], "follower restarted");
        let ready = recv(&mut node, response(4, 8, false));
        assert_eq!(chunks(&ready), [(4, 8, 2, true)]);
        // Entry 5 is gone too by now, so the newer snapshot follows.
        let ready = recv(&mut node, response(4, 10, true));
        assert_eq!(chunks(&ready), [(5, 0, 4, false)]);
        let ready = recv(&mut node, response(5, 10, true));
        assert!(ready.messages.iter().any(|m| matches!(
            &m.message,
            Message::AppendEntries { prev_log_index, entries, .. }
                if *prev_log_index == LogIndex(5) && entries.len() == 1
        )));
        assert_eq!(node.status().match_index[0], (NodeId(2), LogIndex(5)));
    }

    #[test]
    fn a_lost_chunk_is_repeated_while_the_follower_is_alive() {
        let mut node = compacting_leader(4);
        compact(&mut node, 4);
        recv(&mut node, accepted(2, 1, 1, 0));
        let mut sent = Vec::new();
        for _ in 0..15 {
            sent.extend(chunks(&node.step(Input::Tick)));
            recv(&mut node, accepted(3, 1, 1, 6));
        }
        assert_eq!(sent, [], "a silent follower is left alone");
        recv(&mut node, accepted(2, 1, 1, 0));
        assert_eq!(chunks(&node.step(Input::Tick)), [(4, 0, 4, false)]);
        assert_eq!(chunks(&node.step(Input::Tick)), []);
    }
}
