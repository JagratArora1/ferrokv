//! A ready-made model of a key-value store, checked one key at a time.
//!
//! Every operation touches one key, so [`check_kv`] splits the history by key.
//! Record a multi-key command (`MGET`, `DEL a b`) as one operation per key;
//! that checks each key but not the atomicity of the command as a whole.
//!
//! The model has no notion of time: do not record keys that have a TTL.

use std::fmt;
use std::sync::Arc;

use crate::history::History;
use crate::model::Model;
use crate::search::{CheckLimits, check_partitioned};
use crate::verdict::PartitionedReport;

/// A key or value: cheap to clone, printed as text where it can be.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Blob(Arc<[u8]>);

impl Blob {
    /// The raw bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<&[u8]> for Blob {
    fn from(bytes: &[u8]) -> Self {
        Self(bytes.into())
    }
}

impl From<Vec<u8>> for Blob {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

impl From<&str> for Blob {
    fn from(text: &str) -> Self {
        text.as_bytes().into()
    }
}

impl From<String> for Blob {
    fn from(text: String) -> Self {
        text.into_bytes().into()
    }
}

impl fmt::Debug for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0.escape_ascii())
    }
}

/// What a client asked of one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvOp {
    /// `GET`. Output: [`KvOutput::Value`].
    Get,
    /// `SET`. Output: [`KvOutput::Ok`].
    Set(Blob),
    /// `DEL` of this key. Output: [`KvOutput::Applied`], true if it existed.
    Delete,
    /// `INCRBY` (`INCR` is 1, `DECR` is -1). Output: [`KvOutput::Integer`], or
    /// [`KvOutput::Rejected`] if the value is not an integer or overflows.
    IncrBy(i64),
    /// Writes `new` only if the current value is `expected` (`None`: the key
    /// is absent, which makes this `SET NX`). Output: [`KvOutput::Applied`].
    CompareAndSet {
        /// The value required for the write to happen.
        expected: Option<Blob>,
        /// The value written.
        new: Blob,
    },
}

/// One operation on one key.
#[derive(Clone, PartialEq, Eq)]
pub struct KvInput {
    /// The key.
    pub key: Blob,
    /// What to do with it.
    pub op: KvOp,
}

impl KvInput {
    /// `op` applied to `key`.
    pub fn new(key: impl Into<Blob>, op: KvOp) -> Self {
        Self {
            key: key.into(),
            op,
        }
    }
}

impl fmt::Debug for KvInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key = &self.key;
        match &self.op {
            KvOp::Get => write!(f, "GET {key:?}"),
            KvOp::Set(value) => write!(f, "SET {key:?} {value:?}"),
            KvOp::Delete => write!(f, "DEL {key:?}"),
            KvOp::IncrBy(by) => write!(f, "INCRBY {key:?} {by}"),
            KvOp::CompareAndSet { expected, new } => {
                write!(f, "CAS {key:?} {expected:?} => {new:?}")
            }
        }
    }
}

/// What a client saw. Record a failure that leaves open whether the operation
/// ran (timeout, lost connection) as an unknown outcome instead, and leave out
/// operations the server definitely refused to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvOutput {
    /// A `SET` succeeded.
    Ok,
    /// The value read, `None` if the key was absent.
    Value(Option<Blob>),
    /// The new value of a counter.
    Integer(i64),
    /// Whether a delete or compare-and-set changed anything.
    Applied(bool),
    /// An increment was refused because of the value stored.
    Rejected,
}

/// The sequential specification of a single key. Its state is the value, or
/// `None` while the key is absent. [`KvInput::key`] is ignored: partition
/// first, or use [`check_kv`].
#[derive(Debug, Clone, Copy, Default)]
pub struct KvModel;

impl KvModel {
    /// Runs `op`; the store is deterministic, so this defines the model.
    fn apply(state: &Option<Blob>, op: &KvOp) -> (Option<Blob>, KvOutput) {
        match op {
            KvOp::Get => (state.clone(), KvOutput::Value(state.clone())),
            KvOp::Set(value) => (Some(value.clone()), KvOutput::Ok),
            KvOp::Delete => (None, KvOutput::Applied(state.is_some())),
            KvOp::IncrBy(by) => {
                let current = state.as_ref().map_or(Some(0), parse_integer);
                match current.and_then(|n| n.checked_add(*by)) {
                    Some(n) => (Some(n.to_string().into()), KvOutput::Integer(n)),
                    None => (state.clone(), KvOutput::Rejected),
                }
            }
            KvOp::CompareAndSet { expected, new } if state == expected => {
                (Some(new.clone()), KvOutput::Applied(true))
            }
            KvOp::CompareAndSet { .. } => (state.clone(), KvOutput::Applied(false)),
        }
    }
}

/// Parses an integer as Redis does: canonical decimal only (no `+`, leading
/// zeros or spaces).
fn parse_integer(value: &Blob) -> Option<i64> {
    let text = std::str::from_utf8(value.as_bytes()).ok()?;
    let n: i64 = text.parse().ok()?;
    (n.to_string() == text).then_some(n)
}

impl Model for KvModel {
    type State = Option<Blob>;
    type Input = KvInput;
    type Output = KvOutput;

    fn init(&self) -> Self::State {
        None
    }

    fn step(
        &self,
        state: &Self::State,
        input: &Self::Input,
        output: &Self::Output,
    ) -> Option<Self::State> {
        let (next, expected) = Self::apply(state, &input.op);
        (expected == *output).then_some(next)
    }

    fn step_unknown(&self, state: &Self::State, input: &Self::Input) -> Vec<Self::State> {
        vec![Self::apply(state, &input.op).0]
    }

    fn is_read_only(&self, input: &Self::Input) -> bool {
        input.op == KvOp::Get
    }

    fn is_overwrite(&self, input: &Self::Input) -> bool {
        // Not `Delete`: its output depends on whether the key existed.
        matches!(input.op, KvOp::Set(_))
    }
}

/// The result of [`check_kv`], by key.
pub type KvReport = PartitionedReport<Blob, Option<Blob>>;

/// Checks a key-value history, each key separately, starting from an empty
/// store.
pub fn check_kv(history: &History<KvInput, KvOutput>, limits: &CheckLimits) -> KvReport {
    check_partitioned(&KvModel, history, |input| input.key.clone(), limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(ops: &[KvOp]) -> (Option<Blob>, Vec<KvOutput>) {
        let mut state = KvModel.init();
        let mut outputs = Vec::new();
        for op in ops {
            let (next, output) = KvModel::apply(&state, op);
            let input = KvInput::new("k", op.clone());
            assert_eq!(KvModel.step(&state, &input, &output), Some(next.clone()));
            assert_eq!(KvModel.step_unknown(&state, &input), vec![next.clone()]);
            state = next;
            outputs.push(output);
        }
        (state, outputs)
    }

    #[test]
    fn increments_follow_redis_rules() {
        let (state, out) = run(&[
            KvOp::IncrBy(5),
            KvOp::IncrBy(-7),
            KvOp::Set("007".into()),
            KvOp::IncrBy(1),
            KvOp::Set(i64::MAX.to_string().into()),
            KvOp::IncrBy(1),
        ]);
        assert_eq!(state, Some(i64::MAX.to_string().into()));
        assert_eq!(
            out,
            [
                KvOutput::Integer(5),
                KvOutput::Integer(-2),
                KvOutput::Ok,
                KvOutput::Rejected,
                KvOutput::Ok,
                KvOutput::Rejected,
            ]
        );
    }

    #[test]
    fn delete_and_compare_and_set_report_whether_they_applied() {
        let cas = |expected: Option<&str>, new: &str| KvOp::CompareAndSet {
            expected: expected.map(Into::into),
            new: new.into(),
        };
        let (state, out) = run(&[
            KvOp::Delete,
            cas(None, "a"),
            cas(None, "b"),
            cas(Some("a"), "c"),
            KvOp::Get,
            KvOp::Delete,
        ]);
        assert_eq!(state, None);
        assert_eq!(
            out,
            [
                KvOutput::Applied(false),
                KvOutput::Applied(true),
                KvOutput::Applied(false),
                KvOutput::Applied(true),
                KvOutput::Value(Some("c".into())),
                KvOutput::Applied(true),
            ]
        );
    }

    #[test]
    fn debug_output_is_readable() {
        assert_eq!(
            format!("{:?}", KvInput::new("k", KvOp::Set(vec![b'a', 0].into()))),
            r#"SET "k" "a\x00""#
        );
    }
}
