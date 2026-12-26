//! The parts of storage format 1 that differ from today's types. Builds from
//! before joint consensus wrote them; they are still read, never written,
//! except that entries without a configuration look the same in both formats.
//!
//! postcard does not mark where a struct ends, so a field added to
//! [`Membership`] makes older bytes unreadable for the new type.

use std::collections::BTreeMap;

use ferrokv_raft::{Entry, EntryPayload, LogIndex, Membership, NodeId, SnapshotMeta, Term};
use serde::Deserialize;

use crate::snapshot::{Origin, SnapshotInfo};

/// [`Membership`] without outgoing voters.
#[derive(Debug, Deserialize)]
struct MembershipV1 {
    voters: BTreeMap<NodeId, String>,
    learners: BTreeMap<NodeId, String>,
}

impl From<MembershipV1> for Membership {
    fn from(old: MembershipV1) -> Self {
        Self {
            voters: old.voters,
            learners: old.learners,
            outgoing: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
enum PayloadV1 {
    Noop,
    Command(Vec<u8>),
    Config(MembershipV1),
}

/// [`Entry`] in format 1.
#[derive(Debug, Deserialize)]
pub(crate) struct EntryV1 {
    term: Term,
    index: LogIndex,
    payload: PayloadV1,
}

impl From<EntryV1> for Entry {
    fn from(old: EntryV1) -> Self {
        Self {
            term: old.term,
            index: old.index,
            payload: match old.payload {
                PayloadV1::Noop => EntryPayload::Noop,
                PayloadV1::Command(data) => EntryPayload::Command(data),
                PayloadV1::Config(membership) => EntryPayload::Config(membership.into()),
            },
        }
    }
}

/// [`SnapshotInfo`] in format 1.
#[derive(Debug, Deserialize)]
pub(crate) struct SnapshotInfoV1 {
    last_index: LogIndex,
    last_term: Term,
    membership: MembershipV1,
    wal_epoch: u64,
    origin: Origin,
}

impl From<SnapshotInfoV1> for SnapshotInfo {
    fn from(old: SnapshotInfoV1) -> Self {
        Self {
            meta: SnapshotMeta {
                last_index: old.last_index,
                last_term: old.last_term,
                membership: old.membership.into(),
            },
            wal_epoch: old.wal_epoch,
            origin: old.origin,
        }
    }
}
