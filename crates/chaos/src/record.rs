//! What the workload does and what it records.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use ferrokv_server::resp::Frame;
use serde::Serialize;

/// One operation on one key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "value", rename_all = "lowercase")]
pub enum KeyOp {
    /// `GET key`.
    Get,
    /// `SET key value`. Every written value is unique within a run.
    Set(String),
    /// `DEL key`.
    Del,
    /// `INCR key`, which exposes a command that was applied twice.
    Incr,
}

/// A reply that has the right shape for its operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Reply {
    /// `GET`: the value, or none.
    Value(Option<String>),
    /// `SET`.
    Ok,
    /// `DEL`: keys removed. `INCR`: the new value.
    Integer(i64),
}

/// How an operation ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "outcome", rename_all = "lowercase")]
pub enum Outcome {
    /// It took effect and returned this.
    Done {
        /// The reply.
        reply: Reply,
    },
    /// It certainly did not take effect.
    Failed {
        /// Why.
        error: String,
    },
    /// It may or may not have taken effect, now or later.
    Unknown {
        /// Why.
        error: String,
    },
    /// The reply makes no sense for the operation: a server bug. The effect
    /// is unknown as well.
    Nonsense {
        /// The reply.
        error: String,
    },
}

impl Outcome {
    /// Whether the client may not issue another operation under the same id.
    #[must_use]
    pub fn is_open(&self) -> bool {
        matches!(self, Self::Unknown { .. } | Self::Nonsense { .. })
    }
}

/// One recorded operation. Times are nanoseconds on the run's [`Clock`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Record {
    /// Logical client: a new one after every unknown outcome.
    pub client_id: u64,
    /// The key.
    pub key: String,
    /// What was asked.
    #[serde(flatten)]
    pub op: KeyOp,
    /// Just before the request was sent.
    pub call_ns: u64,
    /// Just after the reply or the error arrived.
    pub end_ns: u64,
    /// How it ended.
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// Error replies whose text guarantees that nothing was or will be applied.
///
/// This list is deliberately short. Calling an applied write "failed" makes a
/// correct cluster look broken, while calling a failed write "unknown" only
/// makes the check a little weaker. In particular a bare `TRYAGAIN` is not
/// enough: a leader that loses its quorum may answer that for a proposal that
/// its successor then commits.
#[must_use]
pub fn guarantees_no_effect(error: &str) -> bool {
    error == "TRYAGAIN no leader" || error.starts_with("MOVED ")
}

/// Interprets the reply to `op`.
#[must_use]
pub fn classify(op: &KeyOp, frame: Frame) -> Outcome {
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let reply = match (op, frame) {
        (_, Frame::Error(error)) if guarantees_no_effect(&error) => {
            return Outcome::Failed { error };
        }
        (_, Frame::Error(error)) => return Outcome::Unknown { error },
        (KeyOp::Get, Frame::Bulk(value)) => Reply::Value(Some(text(&value))),
        (KeyOp::Get, Frame::Null) => Reply::Value(None),
        (KeyOp::Set(_), Frame::Simple(ok)) if ok == "OK" => Reply::Ok,
        (KeyOp::Del | KeyOp::Incr, Frame::Integer(n)) => Reply::Integer(n),
        (op, frame) => {
            return Outcome::Nonsense {
                error: format!("{op:?} was answered with {frame:?}"),
            };
        }
    };
    Outcome::Done { reply }
}

/// The run's one monotonic clock, shared by every client.
#[derive(Debug, Clone, Copy)]
pub struct Clock(Instant);

impl Clock {
    /// Starts at zero now.
    #[must_use]
    pub fn start() -> Self {
        Self(Instant::now())
    }

    /// Nanoseconds since the start.
    #[must_use]
    pub fn now_ns(&self) -> u64 {
        u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

/// Hands out numbers that are unique within a run.
#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    /// The next number, from 1.
    pub fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// How many numbers were handed out.
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn classifies_well_formed_replies() {
        let done = |reply| Outcome::Done { reply };
        let set = KeyOp::Set("v".into());
        assert_eq!(
            classify(&KeyOp::Get, Frame::Bulk(Bytes::from("v"))),
            done(Reply::Value(Some("v".into())))
        );
        assert_eq!(classify(&KeyOp::Get, Frame::Null), done(Reply::Value(None)));
        assert_eq!(classify(&set, Frame::Simple("OK".into())), done(Reply::Ok));
        assert_eq!(
            classify(&KeyOp::Incr, Frame::Integer(3)),
            done(Reply::Integer(3))
        );
    }

    #[test]
    fn only_explicit_guarantees_count_as_failed() {
        let outcome = |error: &str| classify(&KeyOp::Del, Frame::Error(error.into()));
        assert!(!outcome("TRYAGAIN no leader").is_open());
        assert!(!outcome("MOVED 0 127.0.0.1:7001").is_open());
        for error in ["TRYAGAIN", "TRYAGAIN leadership lost", "ERR timeout"] {
            assert!(matches!(outcome(error), Outcome::Unknown { .. }), "{error}");
        }
    }

    #[test]
    fn wrong_shapes_are_nonsense() {
        for (op, frame) in [
            (KeyOp::Get, Frame::Integer(1)),
            (KeyOp::Set("v".into()), Frame::Null),
            (KeyOp::Incr, Frame::Simple("OK".into())),
        ] {
            let outcome = classify(&op, frame);
            assert!(matches!(outcome, Outcome::Nonsense { .. }) && outcome.is_open());
        }
    }

    #[test]
    fn records_serialize_flat() {
        let record = Record {
            client_id: 1,
            key: "k".into(),
            op: KeyOp::Set("v1".into()),
            call_ns: 5,
            end_ns: 9,
            outcome: Outcome::Done { reply: Reply::Ok },
        };
        assert_eq!(
            serde_json::to_string(&record).unwrap(),
            r#"{"client_id":1,"key":"k","op":"set","value":"v1","call_ns":5,"end_ns":9,"outcome":"done","reply":"ok"}"#
        );
    }
}
