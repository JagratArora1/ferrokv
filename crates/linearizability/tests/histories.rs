//! Hand-written histories with known verdicts.

use ferrokv_linearizability::kv::{Blob, KvInput, KvModel, KvOp, KvOutput, check_kv};
use ferrokv_linearizability::{CheckLimits, History, Operation, Verdict, check};

type Op = Operation<KvInput, KvOutput>;

fn op(client_id: u64, call: u64, op: KvOp, ret: Option<(KvOutput, u64)>) -> Op {
    Operation {
        client_id,
        input: KvInput::new("x", op),
        call,
        ret,
    }
}

fn set(client: u64, call: u64, ret: u64, v: &str) -> Op {
    op(client, call, KvOp::Set(v.into()), Some((KvOutput::Ok, ret)))
}

fn lost_set(client: u64, call: u64, v: &str) -> Op {
    op(client, call, KvOp::Set(v.into()), None)
}

fn get(client: u64, call: u64, ret: u64, v: Option<&str>) -> Op {
    let seen = KvOutput::Value(v.map(Into::into));
    op(client, call, KvOp::Get, Some((seen, ret)))
}

fn verdict(ops: Vec<Op>) -> (Verdict<Option<Blob>>, History<KvInput, KvOutput>) {
    let history = History::new(ops).expect("well-formed history");
    let verdict = check(&KvModel, &history, &CheckLimits::default());
    assert!(!matches!(verdict, Verdict::GaveUp { .. }));
    (verdict, history)
}

fn passes(ops: Vec<Op>) -> bool {
    verdict(ops).0.is_linearizable()
}

#[test]
fn empty_and_sequential_histories_pass() {
    assert!(passes(vec![]));
    assert!(passes(vec![
        get(1, 0, 1, None),
        set(1, 2, 3, "a"),
        get(1, 4, 5, Some("a")),
    ]));
}

#[test]
fn a_concurrent_read_may_see_either_value() {
    for seen in [None, Some("a")] {
        assert!(passes(vec![set(1, 0, 10, "a"), get(2, 2, 8, seen)]));
    }
}

#[test]
fn stale_read_is_caught_and_explained() {
    let (verdict, history) = verdict(vec![
        set(1, 0, 10, "a"),
        set(1, 20, 30, "b"),
        get(2, 40, 50, Some("a")),
        get(2, 60, 70, Some("b")),
    ]);
    let found = verdict.counterexample().unwrap();
    assert_eq!(found.linearized, [0, 1]);
    assert_eq!(found.state, Some("b".into()));
    assert_eq!(found.blocked, [2]);
    assert_eq!(found.unreached, [3]);
    assert_eq!(
        verdict.render(&history),
        r#"NOT LINEARIZABLE
longest legal order (2 operations):
     1. #0 client 1 [0, 10] SET "x" "a" -> Ok
     2. #1 client 1 [20, 30] SET "x" "b" -> Ok
state after it: Some("b")
none of these can come next:
        #2 client 2 [40, 50] GET "x" -> Value(Some("a"))
not reached (1 operations):
        #3 client 2 [60, 70] GET "x" -> Value(Some("b"))
"#
    );
}

#[test]
fn reads_that_go_back_in_time_are_caught() {
    // Both reads overlap the write, but the second starts after the first.
    assert!(!passes(vec![
        set(1, 0, 100, "a"),
        get(2, 10, 20, Some("a")),
        get(3, 30, 40, None),
    ]));
}

#[test]
fn lost_write_is_caught() {
    // Two increments both answer 1: one of them was lost.
    let incr = |client, call, ret| {
        op(
            client,
            call,
            KvOp::IncrBy(1),
            Some((KvOutput::Integer(1), ret)),
        )
    };
    assert!(!passes(vec![incr(1, 0, 10), incr(2, 5, 15)]));
    // An acknowledged write that nobody ever sees.
    assert!(!passes(vec![set(1, 0, 10, "a"), get(2, 20, 30, None)]));
}

#[test]
fn read_your_own_write_violation_is_caught() {
    assert!(!passes(vec![set(1, 0, 10, "a"), get(1, 11, 20, None)]));
    // Also when the clock is too coarse to separate the two.
    assert!(!passes(vec![set(1, 0, 10, "a"), get(1, 10, 20, None)]));
}

#[test]
fn events_at_the_same_time_from_different_clients_are_concurrent() {
    assert!(passes(vec![set(1, 0, 10, "a"), get(2, 10, 20, None)]));
}

#[test]
fn unknown_write_may_have_happened_or_not() {
    for seen in [None, Some("a")] {
        assert!(passes(vec![lost_set(1, 0, "a"), get(2, 50, 60, seen)]));
    }
}

#[test]
fn unknown_write_may_take_effect_late() {
    let (verdict, _) = verdict(vec![
        lost_set(1, 0, "a"),
        get(2, 50, 60, None),
        set(2, 70, 80, "b"),
        get(2, 90, 100, Some("a")),
    ]);
    assert_eq!(
        verdict,
        Verdict::Linearizable {
            order: vec![1, 2, 0, 3]
        }
    );
}

#[test]
fn unknown_write_cannot_take_effect_before_its_call() {
    assert!(!passes(vec![
        get(2, 0, 10, Some("a")),
        lost_set(1, 20, "a")
    ]));
}

#[test]
fn unknown_write_cannot_be_unobserved_or_applied_twice() {
    assert!(!passes(vec![
        lost_set(1, 0, "a"),
        get(2, 50, 60, Some("a")),
        get(2, 70, 80, None),
    ]));
    let twice = |lost: Vec<Op>| {
        let mut ops = lost;
        ops.extend([
            get(2, 50, 60, Some("a")),
            set(2, 70, 80, "b"),
            get(2, 90, 100, Some("a")),
        ]);
        passes(ops)
    };
    assert!(!twice(vec![lost_set(1, 0, "a")]));
    // Two separate lost writes of the same value explain it.
    assert!(twice(vec![lost_set(1, 0, "a"), lost_set(3, 0, "a")]));
}

#[test]
fn many_unknown_operations_stay_cheap() {
    // 40 lost increments and 40 lost writes would be 2^80 subsets if tried
    // blindly.
    let lost = |n: u64, make: &dyn Fn(u64) -> KvOp| -> Vec<Op> {
        (0..n).map(|i| op(100 + i, i, make(i), None)).collect()
    };
    let counter = |seen: i64| {
        let mut ops = lost(40, &|_| KvOp::IncrBy(1));
        ops.push(op(
            1,
            100,
            KvOp::IncrBy(1),
            Some((KvOutput::Integer(seen), 110)),
        ));
        passes(ops)
    };
    assert!(counter(41));
    assert!(!counter(42));
    let mut ops = lost(40, &|i| KvOp::Set(i.to_string().into()));
    ops.push(get(1, 100, 110, Some("39")));
    ops.push(get(1, 120, 130, Some("nobody wrote this")));
    assert!(!passes(ops));
}

#[test]
fn exhausting_the_budget_is_not_a_pass() {
    let history = History::new(vec![set(1, 0, 10, "a"), get(1, 20, 30, Some("a"))]).unwrap();
    let report = check_kv(&history, &CheckLimits { max_steps: 1 });
    assert!(!report.is_linearizable());
    assert_eq!(report.violations().count(), 0);
    assert_eq!(report.undecided().count(), 1);
    assert!(report.render(&history).starts_with("UNDECIDED"));
    assert!(check_kv(&history, &CheckLimits { max_steps: 2 }).is_linearizable());
}

#[test]
fn keys_are_checked_separately_and_keep_history_indices() {
    let on = |key: &str, mut op: Op| {
        op.input.key = key.into();
        op
    };
    let history = History::new(vec![
        on("a", set(1, 0, 10, "1")),
        on("b", set(1, 20, 30, "2")),
        on("a", get(2, 40, 50, Some("1"))),
        on("b", get(2, 60, 70, None)),
    ])
    .unwrap();
    let report = check_kv(&history, &CheckLimits::default());
    let bad: Vec<_> = report.violations().collect();
    assert_eq!(bad.len(), 1);
    assert_eq!(bad[0].0, &Blob::from("b"));
    assert_eq!(bad[0].1.linearized, [1]);
    assert_eq!(bad[0].1.blocked, [3]);
    let text = report.render(&history);
    assert!(text.starts_with("NOT LINEARIZABLE: 1 of 2 keys violated, 0 undecided\n"));
    assert!(text.contains("key \"b\": NOT LINEARIZABLE"));
}
