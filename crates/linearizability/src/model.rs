//! Sequential specifications that histories are checked against.

/// A sequential specification of the system under test.
///
/// `step` answers one question: starting from `state`, could the operation
/// `input` have returned `output`? If so it returns the state afterwards.
pub trait Model {
    /// The model's state. `Clone + Eq + Hash` so the checker can memoize it.
    type State: Clone + Eq + std::hash::Hash;
    /// What a client asked for.
    type Input;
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
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A single read/write register, the smallest useful model. The real
    /// checker's first tests (M6) use it.
    struct Register;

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
    }

    #[test]
    fn register_model_accepts_legal_steps_and_rejects_stale_reads() {
        let m = Register;
        let s = m.step(&m.init(), &Op::Write(5), &None).unwrap();
        assert_eq!(m.step(&s, &Op::Read, &Some(5)), Some(5));
        assert_eq!(m.step(&s, &Op::Read, &Some(0)), None);
    }
}
