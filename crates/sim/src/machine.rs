//! The replicated state machine the simulator runs: a small map.
//!
//! It is volatile. A restarted node rebuilds it from its snapshot and the
//! entries the core commits again.

use std::collections::BTreeMap;
use std::hash::Hasher;
use std::sync::Arc;

use ferrokv_raft::{Entry, EntryPayload, LogIndex, Membership, Snapshot, SnapshotMeta, Term};

use crate::trace::StableHasher;

/// A write command. The value written is the operation id, so every value in
/// a run is distinct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Command {
    /// Operation id, also the value.
    pub op: u64,
    /// Key to set.
    pub key: u64,
}

impl Command {
    /// Bytes for the log.
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        [self.op.to_le_bytes(), self.key.to_le_bytes()].concat()
    }

    /// Reads a command back; `None` if the bytes are not one.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        match words(bytes)?.as_slice() {
            &[op, key] => Some(Self { op, key }),
            _ => None,
        }
    }
}

fn words(bytes: &[u8]) -> Option<Vec<u64>> {
    let (chunks, rest) = bytes.as_chunks::<8>();
    rest.is_empty()
        .then(|| chunks.iter().map(|c| u64::from_le_bytes(*c)).collect())
}

fn membership_hash(membership: &Membership) -> u64 {
    let mut hasher = StableHasher::default();
    for id in membership.members() {
        hasher.write_u64(id.0);
        hasher.write_u64(u64::from(membership.is_voter(id)));
    }
    if membership.is_joint() {
        hasher.write_u64(u64::MAX);
        for id in membership.outgoing.keys() {
            hasher.write_u64(id.0);
        }
    }
    hasher.finish()
}

/// One node's state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Machine {
    map: BTreeMap<u64, u64>,
    last_index: LogIndex,
    last_term: Term,
    membership: Membership,
    digest: u64,
}

impl Machine {
    /// The empty state machine of a node starting with `membership`.
    #[must_use]
    pub fn new(membership: Membership) -> Self {
        Self {
            map: BTreeMap::new(),
            last_index: LogIndex::ZERO,
            last_term: Term::ZERO,
            membership,
            digest: 0,
        }
    }

    /// Rebuilds the state machine from a snapshot; `None` if its data is
    /// damaged or its metadata names another membership.
    #[must_use]
    pub fn restore(snapshot: &Snapshot) -> Option<Self> {
        let words = words(&snapshot.data)?;
        let (&[digest, members], pairs) = words.split_first_chunk::<2>()?;
        // The membership travels in the metadata, which the core assembles on
        // its own; the copy in the data shows whether it got it right.
        if members != membership_hash(&snapshot.meta.membership) {
            return None;
        }
        let (pairs, rest) = pairs.as_chunks::<2>();
        rest.is_empty().then(|| Self {
            map: pairs.iter().map(|&[k, v]| (k, v)).collect(),
            last_index: snapshot.meta.last_index,
            last_term: snapshot.meta.last_term,
            membership: snapshot.meta.membership.clone(),
            digest,
        })
    }

    /// A snapshot of the current state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let mut data = self.digest.to_le_bytes().to_vec();
        data.extend(membership_hash(&self.membership).to_le_bytes());
        for (key, value) in &self.map {
            data.extend(key.to_le_bytes());
            data.extend(value.to_le_bytes());
        }
        Snapshot {
            meta: SnapshotMeta {
                last_index: self.last_index,
                last_term: self.last_term,
                membership: self.membership.clone(),
            },
            data: Arc::new(data),
        }
    }

    /// Applies a committed entry. The caller checks that it is the next one.
    pub fn apply(&mut self, entry: &Entry) {
        let mut hasher = StableHasher::resume(self.digest);
        hasher.write_u64(entry.term.0);
        match &entry.payload {
            EntryPayload::Noop => hasher.write_u64(0),
            EntryPayload::Command(data) => {
                hasher.write_u64(1);
                hasher.write(data);
                if let Some(command) = Command::decode(data) {
                    self.map.insert(command.key, command.op);
                }
            }
            EntryPayload::Config(membership) => {
                hasher.write_u64(2);
                hasher.write_u64(membership_hash(membership));
                self.membership = membership.clone();
            }
        }
        self.digest = hasher.finish();
        self.last_index = entry.index;
        self.last_term = entry.term;
    }

    /// The value stored under `key`.
    #[must_use]
    pub fn get(&self, key: u64) -> Option<u64> {
        self.map.get(&key).copied()
    }

    /// Every key and value, in key order.
    #[must_use]
    pub fn contents(&self) -> &BTreeMap<u64, u64> {
        &self.map
    }

    /// Last applied index.
    #[must_use]
    pub fn applied(&self) -> LogIndex {
        self.last_index
    }

    /// A hash over every entry applied since the beginning of the log, also
    /// across snapshots. Equal state at equal indexes means equal digests.
    #[must_use]
    pub fn digest(&self) -> u64 {
        self.digest
    }
}

#[cfg(test)]
mod tests {
    use ferrokv_raft::NodeId;

    use super::*;

    fn entry(index: u64, payload: EntryPayload) -> Entry {
        Entry {
            term: Term(1),
            index: LogIndex(index),
            payload,
        }
    }

    #[test]
    fn commands_round_trip_and_reject_other_lengths() {
        let command = Command { op: 9, key: 2 };
        assert_eq!(Command::decode(&command.encode()), Some(command));
        assert_eq!(Command::decode(&[0; 15]), None);
        assert_eq!(Command::decode(&[0; 24]), None);
        assert_eq!(Command::decode(&[]), None);
    }

    #[test]
    fn a_restored_machine_equals_the_original() {
        let voters = Membership::from_voters([NodeId(1), NodeId(2)]);
        let mut machine = Machine::new(Membership::default());
        let put = |op, key| EntryPayload::Command(Command { op, key }.encode());
        machine.apply(&entry(1, EntryPayload::Noop));
        machine.apply(&entry(2, put(10, 1)));
        machine.apply(&entry(3, EntryPayload::Config(voters.clone())));
        machine.apply(&entry(4, put(11, 1)));
        assert_eq!(machine.get(1), Some(11));
        let snapshot = machine.snapshot();
        assert_eq!(snapshot.meta.membership, voters);
        assert_eq!(Machine::restore(&snapshot), Some(machine));
    }

    #[test]
    fn damaged_snapshots_are_refused() {
        let mut snapshot = Machine::new(Membership::default()).snapshot();
        snapshot.data = Arc::new(vec![1; 12]);
        assert_eq!(Machine::restore(&snapshot), None);
        snapshot.data = Arc::new(Vec::new());
        assert_eq!(Machine::restore(&snapshot), None);
        let mut snapshot = Machine::new(Membership::default()).snapshot();
        snapshot.meta.membership = Membership::from_voters([NodeId(1)]);
        assert_eq!(Machine::restore(&snapshot), None);
    }

    #[test]
    fn digest_depends_on_order() {
        let digest = |ops: [u64; 2]| {
            let mut m = Machine::new(Membership::default());
            for (i, op) in ops.into_iter().enumerate() {
                let data = Command { op, key: op }.encode();
                m.apply(&entry(i as u64 + 1, EntryPayload::Command(data)));
            }
            m.digest()
        };
        assert_ne!(digest([1, 2]), digest([2, 1]));
    }
}
