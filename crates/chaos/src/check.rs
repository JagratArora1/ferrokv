//! From recorded operations to a verdict.
//!
//! Operations on different keys are independent, so each key's history is
//! checked by itself (P-compositionality). [`check_key`] is the only place
//! that calls the linearizability checker.

use std::collections::BTreeMap;

use ferrokv_linearizability::{History, HistoryError, Operation};
use serde::Serialize;

use crate::record::{KeyOp, Outcome, Record, Reply};

/// The history of one key.
pub type KeyHistory = History<KeyOp, Reply>;

/// The sequential specification of one key, a string that may be absent: the
/// state after `op` and the only reply it can give. `None` if a correct
/// server would have answered with an error (`INCR` on a non-integer).
#[must_use]
pub fn apply(state: &Option<String>, op: &KeyOp) -> Option<(Option<String>, Reply)> {
    Some(match op {
        KeyOp::Get => (state.clone(), Reply::Value(state.clone())),
        KeyOp::Set(value) => (Some(value.clone()), Reply::Ok),
        KeyOp::Del => (None, Reply::Integer(i64::from(state.is_some()))),
        KeyOp::Incr => {
            let old = state.as_deref().map_or(Ok(0), str::parse::<i64>).ok()?;
            let new = old.checked_add(1)?;
            (Some(new.to_string()), Reply::Integer(new))
        }
    })
}

/// The result of checking a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum Verdict {
    /// Every key's history is linearizable.
    Linearizable,
    /// Some key's history is not.
    Violation {
        /// The key.
        key: String,
        /// The checker's explanation.
        detail: String,
    },
    /// No violation was found, but not every key was decided.
    Undecided {
        /// Why.
        reason: String,
    },
}

/// The answer for one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyVerdict {
    /// Linearizable.
    Ok,
    /// Not linearizable, with an explanation.
    Violation(String),
    /// Not decided, with the reason.
    Undecided(String),
}

/// Checks one key's history against [`apply`].
///
/// The checker (milestone M6) is not on this branch yet, so this reports
/// "undecided", which fails the run: a history nobody checked must never be
/// presented as linearizable.
#[must_use]
pub fn check_key(_history: &KeyHistory) -> KeyVerdict {
    KeyVerdict::Undecided("the linearizability checker is not wired in yet".to_owned())
}

/// Splits the records into one history per key.
///
/// Operations that certainly had no effect are left out. So are reads with an
/// unknown outcome: they saw nothing and changed nothing, and would only slow
/// the search down.
///
/// # Errors
///
/// Returns an error if the recorder broke a history rule, which is a bug in
/// the harness.
pub fn histories(records: &[Record]) -> Result<BTreeMap<String, KeyHistory>, HistoryError> {
    let mut by_key: BTreeMap<&str, Vec<Operation<KeyOp, Reply>>> = BTreeMap::new();
    for record in records {
        let ret = match &record.outcome {
            Outcome::Done { reply } => Some((reply.clone(), record.end_ns)),
            Outcome::Failed { .. } => continue,
            Outcome::Unknown { .. } | Outcome::Nonsense { .. } if record.op == KeyOp::Get => {
                continue;
            }
            Outcome::Unknown { .. } | Outcome::Nonsense { .. } => None,
        };
        by_key.entry(&record.key).or_default().push(Operation {
            client_id: record.client_id,
            input: record.op.clone(),
            call: record.call_ns,
            ret,
        });
    }
    by_key
        .into_iter()
        .map(|(key, ops)| Ok((key.to_owned(), History::new(ops)?)))
        .collect()
}

/// Checks every key with `check`, normally [`check_key`]. A violation on any
/// key outweighs undecided keys.
#[must_use]
pub fn judge(
    histories: &BTreeMap<String, KeyHistory>,
    check: impl Fn(&KeyHistory) -> KeyVerdict,
) -> Verdict {
    let mut undecided = None;
    for (key, history) in histories {
        match check(history) {
            KeyVerdict::Ok => {}
            KeyVerdict::Violation(detail) => {
                return Verdict::Violation {
                    key: key.clone(),
                    detail,
                };
            }
            KeyVerdict::Undecided(reason) => {
                undecided.get_or_insert_with(|| format!("{key}: {reason}"));
            }
        }
    }
    undecided.map_or(Verdict::Linearizable, |reason| Verdict::Undecided {
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(client_id: u64, key: &str, op: KeyOp, call: u64, outcome: Outcome) -> Record {
        Record {
            client_id,
            key: key.to_owned(),
            op,
            call_ns: call,
            end_ns: call + 5,
            outcome,
        }
    }

    fn done(reply: Reply) -> Outcome {
        Outcome::Done { reply }
    }

    fn unknown() -> Outcome {
        Outcome::Unknown {
            error: "timeout".into(),
        }
    }

    #[test]
    fn specification_follows_redis_semantics() {
        let a = Some("a".to_owned());
        let set = KeyOp::Set("a".into());
        assert_eq!(apply(&None, &set), Some((a.clone(), Reply::Ok)));
        let read = Reply::Value(a.clone());
        assert_eq!(apply(&a, &KeyOp::Get), Some((a.clone(), read)));
        assert_eq!(apply(&a, &KeyOp::Del), Some((None, Reply::Integer(1))));
        assert_eq!(apply(&None, &KeyOp::Del), Some((None, Reply::Integer(0))));
        let one = Some("1".to_owned());
        assert_eq!(apply(&None, &KeyOp::Incr), Some((one, Reply::Integer(1))));
        assert_eq!(apply(&a, &KeyOp::Incr), None);
        let max = Some(i64::MAX.to_string());
        assert_eq!(apply(&max, &KeyOp::Incr), None);
    }

    #[test]
    fn histories_drop_what_cannot_matter() {
        let failed = Outcome::Failed {
            error: "TRYAGAIN no leader".into(),
        };
        let records = [
            record(1, "a", KeyOp::Incr, 0, done(Reply::Integer(1))),
            record(1, "b", KeyOp::Incr, 10, failed),
            record(1, "a", KeyOp::Get, 20, unknown()),
            record(2, "a", KeyOp::Incr, 30, unknown()),
        ];
        let histories = histories(&records).unwrap();
        assert_eq!(histories.len(), 1);
        let ops = histories["a"].operations();
        assert_eq!(ops.len(), 2);
        assert!(ops[0].ret.is_some() && ops[1].ret.is_none());
    }

    #[test]
    fn reusing_a_client_after_an_unknown_outcome_is_caught() {
        let records = [
            record(1, "a", KeyOp::Incr, 0, unknown()),
            record(1, "a", KeyOp::Incr, 10, done(Reply::Integer(1))),
        ];
        assert!(histories(&records).is_err());
    }

    #[test]
    fn verdict_prefers_a_violation_over_undecided() {
        let records = [
            record(1, "a", KeyOp::Incr, 0, done(Reply::Integer(1))),
            record(1, "b", KeyOp::Incr, 10, done(Reply::Integer(2))),
        ];
        let histories = histories(&records).unwrap();
        assert_eq!(judge(&histories, |_| KeyVerdict::Ok), Verdict::Linearizable);
        // Without a checker the verdict must not be "linearizable".
        assert!(matches!(
            judge(&histories, check_key),
            Verdict::Undecided { .. }
        ));
        let wrong = |history: &KeyHistory| match &history.operations()[0].ret {
            Some((Reply::Integer(2), _)) => KeyVerdict::Violation("skipped 1".into()),
            _ => KeyVerdict::Undecided("slow".into()),
        };
        assert_eq!(
            judge(&histories, wrong),
            Verdict::Violation {
                key: "b".into(),
                detail: "skipped 1".into()
            }
        );
    }
}
