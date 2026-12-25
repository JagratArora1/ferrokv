//! Sequential specifications that histories are checked against.

/// A sequential specification of the system under test.
///
/// `step` answers one question: starting from `state`, could the operation
/// `input` have returned `output`? If so it returns the state afterwards.
pub trait Model {
    /// The model's state. `Clone + Eq + Hash` so the checker can memoize it.
    type State: Clone + Eq + std::hash::Hash;
    /// What a client asked for. `PartialEq` lets the checker recognise
    /// interchangeable operations; equal inputs must behave identically.
    type Input: PartialEq;
    /// What the client saw.
    type Output;

    /// The state before any operation.
    fn init(&self) -> Self::State;

    /// Applies `input` to `state`; `None` if `output` is impossible there.
    fn step(
        &self,
        state: &Self::State,
        input: &Self::Input,
        output: &Self::Output,
    ) -> Option<Self::State>;

    /// Every state that applying `input` to `state` could lead to when nobody
    /// saw the output (the client timed out or was disconnected).
    ///
    /// Return the state after each output that [`Model::step`] would accept
    /// here: a deterministic operation has exactly one, and an operation that
    /// fails in this state leaves it unchanged. Do **not** add the unchanged
    /// state just because the request may have been lost; the checker covers
    /// "never took effect" itself by leaving the operation out.
    ///
    /// Omitting a reachable state can make the checker reject a correct
    /// history; adding an unreachable one can make it accept a wrong one.
    fn step_unknown(&self, state: &Self::State, input: &Self::Input) -> Vec<Self::State>;

    /// Whether `input` never changes the state, whatever the state and output.
    ///
    /// Purely an optimization, and `false` is always safe: the checker places
    /// a legal read-only operation at once instead of trying it in every
    /// position. Returning `true` for an operation that can write is a bug.
    fn is_read_only(&self, _input: &Self::Input) -> bool {
        false
    }

    /// Whether `input` ignores the state it runs in: the same outputs are
    /// possible, leading to the same states, wherever it is applied (an
    /// unconditional overwrite).
    ///
    /// Purely an optimization, and `false` is always safe: the checker does
    /// not try unknown operations whose effect only such an operation could
    /// follow, because it would hide them.
    fn is_overwrite(&self, _input: &Self::Input) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A single read/write register, the smallest useful model. The
    /// KV model in `kv.rs` is the one the harnesses use.
    struct Register;

    #[derive(PartialEq)]
    enum Op {
        Read,
        Write(u32),
    }

    impl Model for Register {
        type State = u32;
        type Input = Op;
        type Output = Option<u32>;

        fn init(&self) -> u32 {
            0
        }

        fn step(&self, state: &u32, input: &Op, output: &Option<u32>) -> Option<u32> {
            match input {
                Op::Read => (*output == Some(*state)).then_some(*state),
                Op::Write(v) => Some(*v),
            }
        }

        fn step_unknown(&self, state: &u32, input: &Op) -> Vec<u32> {
            match input {
                Op::Read => vec![*state],
                Op::Write(v) => vec![*v],
            }
        }
    }

    #[test]
    fn register_model_accepts_legal_steps_and_rejects_stale_reads() {
        let m = Register;
        let s = m.step(&m.init(), &Op::Write(5), &None).unwrap();
        assert_eq!(m.step(&s, &Op::Read, &Some(5)), Some(5));
        assert_eq!(m.step(&s, &Op::Read, &Some(0)), None);
        assert_eq!(m.step_unknown(&s, &Op::Write(9)), vec![9]);
        assert_eq!(m.step_unknown(&s, &Op::Read), vec![5]);
    }
}
