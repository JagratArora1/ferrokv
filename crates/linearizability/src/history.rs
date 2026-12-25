//! Recorded client histories.
//!
//! Times are opaque, monotonic `u64`s taken from one clock per history (the
//! simulator's virtual clock, or a monotonic clock in the chaos harness). Only
//! their order matters. Two events at the same time count as concurrent, except
//! that one client's operations always happen in sequence. A coarse clock
//! therefore weakens the check (it never causes a false alarm), so recorders
//! should give events that they know to be ordered distinct times.
//!
//! A client whose operation has an unknown outcome must not issue another one:
//! the recorder continues under a fresh client id, as Jepsen does.

use thiserror::Error;

/// One client operation as observed from outside the system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation<I, O> {
    /// The client that issued the operation. A client has at most one
    /// operation in flight at a time.
    pub client_id: u64,
    /// What was asked.
    pub input: I,
    /// When the request was sent.
    pub call: u64,
    /// What came back and when, or `None` if the outcome is unknown (the
    /// client timed out or the connection dropped). An unknown operation may
    /// or may not have taken effect, at any time after `call`.
    pub ret: Option<(O, u64)>,
}

/// A history is structurally invalid, so checking it would be meaningless.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HistoryError {
    /// An operation returned before it was called.
    #[error("operation {index} returns at {ret} before its call at {call}")]
    ReturnBeforeCall {
        /// Position in the history.
        index: usize,
        /// Call time.
        call: u64,
        /// Return time.
        ret: u64,
    },
    /// A client started an operation while its previous one was in flight.
    #[error("client {client_id} has overlapping operations at index {index}")]
    OverlappingClientOps {
        /// The client.
        client_id: u64,
        /// Position of the second operation.
        index: usize,
    },
}

/// A set of operations recorded from concurrent clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct History<I, O> {
    ops: Vec<Operation<I, O>>,
}

impl<I, O> History<I, O> {
    /// Validates and wraps recorded operations.
    ///
    /// # Errors
    ///
    /// Returns an error if any operation returns before its call, or if one
    /// client's operations overlap in time.
    pub fn new(ops: Vec<Operation<I, O>>) -> Result<Self, HistoryError> {
        for (index, op) in ops.iter().enumerate() {
            if let Some((_, ret)) = &op.ret
                && *ret < op.call
            {
                return Err(HistoryError::ReturnBeforeCall {
                    index,
                    call: op.call,
                    ret: *ret,
                });
            }
        }
        let mut by_client: Vec<(u64, u64, Option<u64>, usize)> = ops
            .iter()
            .enumerate()
            .map(|(i, op)| (op.client_id, op.call, op.ret.as_ref().map(|(_, t)| *t), i))
            .collect();
        // Break ties on the call time by return time (unknown last), so that an
        // instantaneous operation sorts before one that starts as it ends.
        by_client.sort_unstable_by_key(|&(client, call, ret, index)| {
            (client, call, ret.is_none(), ret, index)
        });
        for pair in by_client.windows(2) {
            let (client_a, _, ret_a, _) = pair[0];
            let (client_b, call_b, _, index) = pair[1];
            // An unknown outcome never ends, so nothing may follow it.
            if client_a == client_b && ret_a.is_none_or(|ret| ret > call_b) {
                return Err(HistoryError::OverlappingClientOps {
                    client_id: client_b,
                    index,
                });
            }
        }
        Ok(Self { ops })
    }

    /// The operations, in recorded order.
    #[must_use]
    pub fn operations(&self) -> &[Operation<I, O>] {
        &self.ops
    }

    /// Number of operations.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Whether the history is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(client_id: u64, call: u64, ret: Option<u64>) -> Operation<&'static str, ()> {
        Operation {
            client_id,
            input: "op",
            call,
            ret: ret.map(|t| ((), t)),
        }
    }

    #[test]
    fn accepts_concurrent_clients() {
        let history =
            History::new(vec![op(1, 0, Some(10)), op(2, 5, Some(8)), op(1, 11, None)]).unwrap();
        assert_eq!(history.len(), 3);
    }

    #[test]
    fn accepts_back_to_back_ops_in_any_recorded_order() {
        // The second operation starts at the instant the first one, which took
        // no time, ends.
        assert!(History::new(vec![op(1, 5, Some(9)), op(1, 5, Some(5))]).is_ok());
        assert!(History::new(vec![op(1, 5, None), op(1, 5, Some(5))]).is_ok());
    }

    #[test]
    fn rejects_return_before_call() {
        assert_eq!(
            History::new(vec![op(1, 10, Some(3))]),
            Err(HistoryError::ReturnBeforeCall {
                index: 0,
                call: 10,
                ret: 3
            })
        );
    }

    #[test]
    fn rejects_overlapping_ops_from_one_client() {
        assert!(matches!(
            History::new(vec![op(1, 0, Some(10)), op(1, 5, Some(12))]),
            Err(HistoryError::OverlappingClientOps { client_id: 1, .. })
        ));
        // Nothing may follow an operation whose outcome is unknown.
        assert!(matches!(
            History::new(vec![op(1, 0, None), op(1, 50, Some(60))]),
            Err(HistoryError::OverlappingClientOps { client_id: 1, .. })
        ));
    }
}
