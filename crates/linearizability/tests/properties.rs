//! Generated histories: ones that are linearizable by construction, and small
//! arbitrary ones checked against a brute-force oracle.

use ferrokv_linearizability::kv::{Blob, KvInput, KvModel, KvOp, KvOutput, check_kv};
use ferrokv_linearizability::{CheckLimits, History, Model, Operation, Verdict, check};
use proptest::prelude::*;

type Op = Operation<KvInput, KvOutput>;

fn any_op() -> impl Strategy<Value = KvOp> {
    let value = || (0..3u8).prop_map(|v| Blob::from(v.to_string()));
    prop_oneof![
        3 => Just(KvOp::Get),
        2 => value().prop_map(KvOp::Set),
        1 => Just(KvOp::Delete),
        1 => (1..3i64).prop_map(KvOp::IncrBy),
        1 => (prop::option::of(value()), value())
            .prop_map(|(expected, new)| KvOp::CompareAndSet { expected, new }),
    ]
}

fn any_output(op: &KvOp) -> BoxedStrategy<KvOutput> {
    match op {
        KvOp::Get => prop::option::of(0..4u8)
            .prop_map(|v| KvOutput::Value(v.map(|v| v.to_string().into())))
            .boxed(),
        KvOp::Set(_) => Just(KvOutput::Ok).boxed(),
        KvOp::Delete | KvOp::CompareAndSet { .. } => {
            any::<bool>().prop_map(KvOutput::Applied).boxed()
        }
        KvOp::IncrBy(_) => (1..5i64).prop_map(KvOutput::Integer).boxed(),
    }
}

/// Checks that `order` is what the checker claims: it respects real time and
/// each client's order, contains every known operation once, and is legal.
fn assert_valid_witness(ops: &[Op], order: &[usize]) {
    let mut placed = vec![false; ops.len()];
    let mut state = KvModel.init();
    for &i in order {
        assert!(!placed[i], "placed twice");
        for (j, other) in ops.iter().enumerate() {
            if let Some((_, ret)) = &other.ret
                && *ret < ops[i].call
            {
                assert!(placed[j], "#{j} finished before #{i} started");
            }
        }
        placed[i] = true;
        state = match &ops[i].ret {
            Some((output, _)) => KvModel
                .step(&state, &ops[i].input, output)
                .expect("witness step is legal"),
            None => KvModel.step_unknown(&state, &ops[i].input).remove(0),
        };
    }
    for (i, op) in ops.iter().enumerate() {
        assert!(placed[i] || op.ret.is_none(), "#{i} missing");
    }
}

/// The oracle: tries every order of every subset that contains all known
/// operations, straight from the definition.
fn brute_force(ops: &[Op], placed: &mut Vec<usize>, state: &Option<Blob>) -> bool {
    let open = |i: &usize| !placed.contains(i);
    if (0..ops.len()).filter(open).all(|i| ops[i].ret.is_none()) {
        return true;
    }
    let candidates: Vec<usize> = (0..ops.len()).filter(open).collect();
    for &i in &candidates {
        let must_wait = candidates.iter().any(|&j| {
            j != i
                && ops[j].ret.as_ref().is_some_and(|(_, ret)| {
                    *ret < ops[i].call
                        || (ops[j].client_id == ops[i].client_id && ops[j].call < ops[i].call)
                })
        });
        if must_wait {
            continue;
        }
        let next = match &ops[i].ret {
            Some((output, _)) => KvModel.step(state, &ops[i].input, output),
            None => KvModel.step_unknown(state, &ops[i].input).pop(),
        };
        if let Some(next) = next {
            placed.push(i);
            let found = brute_force(ops, placed, &next);
            placed.pop();
            if found {
                return true;
            }
        }
    }
    false
}

/// Up to 7 operations with arbitrary short intervals and mostly plausible
/// outputs. Each client's operations are laid end to end, sometimes touching.
fn small_history() -> impl Strategy<Value = Vec<Op>> {
    let step = any_op().prop_flat_map(|op| {
        let output = prop::option::weighted(0.8, any_output(&op));
        (0..4u64, Just(op), output, 0..3u64, 1..8u64)
    });
    prop::collection::vec(step, 1..8).prop_map(|steps| {
        let mut free_at = [0u64; 4];
        let mut fresh_client = 100;
        steps
            .into_iter()
            .map(|(client, op, output, gap, length)| {
                let call = free_at[client as usize] + gap;
                let input = KvInput::new("k", op);
                let (client_id, ret) = match output {
                    Some(output) => {
                        free_at[client as usize] = call + length;
                        (client, Some((output, call + length)))
                    }
                    None => {
                        fresh_client += 1;
                        (fresh_client, None)
                    }
                };
                Operation {
                    client_id,
                    input,
                    call,
                    ret,
                }
            })
            .collect()
    })
}

/// A history made by running operations one at a time and then widening each
/// one's interval around the instant it ran, so it is linearizable by
/// construction. Lost operations either ran (output discarded) or did not.
fn widened_history(max_ops: usize) -> impl Strategy<Value = Vec<Op>> {
    let step = (
        any_op(),
        0..3u8,
        0..8u64,
        (0..300u64, 0..300u64),
        prop::option::weighted(0.05, any::<bool>()),
    );
    prop::collection::vec(step, 1..max_ops).prop_map(|steps| {
        let mut states = [None, None, None];
        let mut free_at = [0u64; 8];
        let mut fresh_client = 100;
        let mut ops = Vec::new();
        for (i, (op, key, client, (before, after), lost)) in steps.into_iter().enumerate() {
            // Each operation runs at its own instant, 40 apart.
            let at = (i as u64 + 1) * 40;
            let c = client as usize;
            let input = KvInput::new(key.to_string(), op);
            if free_at[c] >= at {
                continue; // This client is still busy.
            }
            let call = at.saturating_sub(before).max(free_at[c] + 1);
            let state = &mut states[usize::from(key)];
            let ran = lost != Some(false);
            let output = only_output(state, &input);
            if ran {
                *state = KvModel.step_unknown(state, &input).remove(0);
            }
            let (client_id, ret) = if lost.is_some() {
                fresh_client += 1;
                (fresh_client, None)
            } else {
                free_at[c] = at + after;
                (client, Some((output, at + after)))
            };
            ops.push(Operation {
                client_id,
                input,
                call,
                ret,
            });
        }
        ops
    })
}

/// The one output the model accepts for `input` in `state`.
fn only_output(state: &Option<Blob>, input: &KvInput) -> KvOutput {
    let mut candidates = vec![
        KvOutput::Ok,
        KvOutput::Value(state.clone()),
        KvOutput::Applied(true),
        KvOutput::Applied(false),
        KvOutput::Rejected,
    ];
    if let Some(next) = KvModel.step_unknown(state, input).remove(0)
        && let Ok(n) = String::from_utf8_lossy(next.as_bytes()).parse()
    {
        candidates.push(KvOutput::Integer(n));
    }
    candidates.retain(|output| KvModel.step(state, input, output).is_some());
    assert_eq!(candidates.len(), 1);
    candidates.remove(0)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4000))]

    #[test]
    fn agrees_with_brute_force(ops in small_history()) {
        let expected = brute_force(&ops, &mut Vec::new(), &None);
        let history = History::new(ops).unwrap();
        match check(&KvModel, &history, &CheckLimits::default()) {
            Verdict::Linearizable { order } => {
                prop_assert!(expected, "accepted a bad history");
                assert_valid_witness(history.operations(), &order);
            }
            Verdict::NotLinearizable(found) => {
                prop_assert!(!expected, "rejected a good history");
                prop_assert!(!found.blocked.is_empty());
                let known = history.operations().iter().filter(|o| o.ret.is_some()).count();
                let placed = found.linearized.iter()
                    .filter(|&&i| history.operations()[i].ret.is_some())
                    .count();
                prop_assert_eq!(placed + found.blocked.len() + found.unreached.len(), known);
            }
            Verdict::GaveUp { .. } => prop_assert!(false, "gave up on a tiny history"),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    #[test]
    fn widened_sequential_histories_are_linearizable(ops in widened_history(400)) {
        let history = History::new(ops).unwrap();
        let report = check_kv(&history, &CheckLimits::default());
        prop_assert!(report.is_linearizable(), "{}", report.render(&history));
    }
}

/// The cross-check is only worth something if both verdicts are common.
#[test]
fn small_histories_cover_both_verdicts() {
    use proptest::strategy::ValueTree;
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let good = (0..1000)
        .filter(|_| {
            let ops = small_history().new_tree(&mut runner).unwrap().current();
            brute_force(&ops, &mut Vec::new(), &None)
        })
        .count();
    assert!(
        (150..850).contains(&good),
        "{good} of 1000 are linearizable"
    );
}
