//! Random operations against an in-memory model.

use proptest::prelude::*;

use super::*;

/// Numbers are reduced to valid ones when an operation runs.
#[derive(Debug, Clone)]
enum Op {
    Append(u64),
    Overwrite { back: u64, count: u64 },
    NewTerm { vote: Option<u64>, count: u64 },
    Compact(u64),
    BeginCompaction(u64),
    FinishCompaction,
    Install { ahead: u64, newer_term: bool },
    Reopen { segment_size: u64 },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (1..6_u64).prop_map(Op::Append),
        2 => (0..12_u64, 0..5_u64).prop_map(|(back, count)| Op::Overwrite { back, count }),
        1 => (prop::option::of(1..4_u64), 0..3_u64)
            .prop_map(|(vote, count)| Op::NewTerm { vote, count }),
        1 => any::<u64>().prop_map(Op::Compact),
        1 => any::<u64>().prop_map(Op::BeginCompaction),
        1 => Just(Op::FinishCompaction),
        1 => (1..20_u64, any::<bool>())
            .prop_map(|(ahead, newer_term)| Op::Install { ahead, newer_term }),
        2 => (1..400_u64).prop_map(|segment_size| Op::Reopen { segment_size }),
    ]
}

fn snapshot_index(model: &DurableState) -> u64 {
    model.snapshot.as_ref().map_or(0, |s| s.meta.last_index.0)
}

/// A snapshot that is written but not finished.
struct Pending {
    snapshot: Snapshot,
    written: WrittenSnapshot,
    /// Whether the leader's snapshot replaced the log since.
    replaced: bool,
}

/// The snapshot of a random entry in the log.
fn pick_snapshot(model: &DurableState, pick: u64) -> Option<Snapshot> {
    let at = pick.checked_rem(model.entries.len() as u64)?;
    let last = &model.entries[at as usize];
    Some(snap(last.index.0, last.term.0))
}

fn compact_model(model: &mut DurableState, snapshot: Snapshot) {
    let index = snapshot.meta.last_index;
    model.entries.retain(|e| e.index > index);
    model.snapshot = Some(snapshot);
}

/// Runs `op` on both; returns the storage's result.
fn run(
    s: &mut Storage,
    model: &mut DurableState,
    pending: &mut Option<Pending>,
    op: &Op,
) -> Result<()> {
    let base = snapshot_index(model);
    let last = base + model.entries.len() as u64;
    let term = model.hard_state.term.0;
    match *op {
        Op::Append(count) => {
            let new = entries(last + 1..=last + count, term);
            model.entries.extend(new.clone());
            s.persist(None, None, &new)
        }
        Op::Overwrite { back, count } => {
            let from = (last + 1).saturating_sub(back).max(base + 1);
            // What a snapshot covers is committed and never truncated.
            let applied = pending.as_ref().filter(|p| !p.replaced);
            let applied = applied.map_or(0, |p| p.snapshot.meta.last_index.0);
            let from = from.max(applied + 1);
            // A conflict always comes from a newer leader.
            model.hard_state = hs(term + 1, None);
            let new = entries(from..=from - 1 + count, term + 1);
            model.entries.truncate((from - base - 1) as usize);
            model.entries.extend(new.clone());
            s.persist(Some(&hs(term + 1, None)), Some(LogIndex(from)), &new)
        }
        Op::NewTerm { vote, count } => {
            let new = entries(last + 1..=last + count, term + 1);
            model.hard_state = hs(term + 1, vote);
            model.entries.extend(new.clone());
            s.persist(Some(&hs(term + 1, vote)), None, &new)
        }
        Op::Compact(pick) => {
            let Some(new) = pick_snapshot(model, pick) else {
                return Ok(());
            };
            compact_model(model, new.clone());
            s.compact(&new)
        }
        Op::BeginCompaction(pick) => {
            let Some(snapshot) = pick_snapshot(model, pick) else {
                return Ok(());
            };
            let writer = s.begin_compaction(&snapshot.meta)?;
            *pending = Some(Pending {
                written: writer.write(&snapshot.data)?,
                snapshot,
                replaced: false,
            });
            Ok(())
        }
        Op::FinishCompaction => {
            let Some(pending) = pending.take() else {
                return Ok(());
            };
            let counts = !pending.replaced && pending.snapshot.meta.last_index.0 > base;
            if counts {
                compact_model(model, pending.snapshot);
            }
            let counted = s.finish_compaction(pending.written)?;
            assert_eq!(counted, counts);
            Ok(())
        }
        Op::Install { ahead, newer_term } => {
            let new = snap(base + ahead, term + u64::from(newer_term));
            if newer_term {
                model.hard_state = hs(term + 1, None);
            }
            model.snapshot = Some(new.clone());
            model.entries.clear();
            if let Some(pending) = pending {
                pending.replaced = true;
            }
            s.install_snapshot(&new)
        }
        Op::Reopen { .. } => Ok(()),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn matches_the_model(ops in prop::collection::vec(op(), 1..60)) {
        let dir = Dir::new();
        let (mut s, mut model) = dir.open(100);
        let mut pending = None;
        for op in &ops {
            run(&mut s, &mut model, &mut pending, op).unwrap();
            let last = snapshot_index(&model) + model.entries.len() as u64;
            prop_assert_eq!(s.last_index(), LogIndex(last));
            prop_assert_eq!(s.hard_state(), model.hard_state);
            if let Op::Reopen { segment_size } = op {
                drop(s);
                pending = None;
                let (reopened, state) = dir.open(*segment_size);
                prop_assert_eq!(&state, &model);
                s = reopened;
            }
        }
        drop(s);
        prop_assert_eq!(dir.state(), model);
    }

    /// Crashes at a random step, keeps working on what was recovered, repeats.
    #[test]
    fn acknowledged_state_survives_crashes(
        rounds in prop::collection::vec((prop::collection::vec(op(), 1..15), 0..60_u64), 1..6),
    ) {
        let dir = Dir::new();
        let mut model = DurableState::default();
        for (ops, steps) in rounds {
            let (mut s, state) = dir.open(120);
            prop_assert_eq!(&state, &model);
            s.disk.crash_after.set(Some(steps));
            let mut pending = None;
            for op in &ops {
                let before = model.clone();
                if run(&mut s, &mut model, &mut pending, op).is_ok() {
                    continue;
                }
                drop(s);
                let state = dir.state();
                prop_assert!(
                    allowed_after_crash(&state, &before, &model),
                    "{op:?}\nbefore {before:?}\nafter {model:?}\nfound {state:?}"
                );
                model = state;
                break;
            }
        }
    }
}

/// Whether `found` is `before`, `after`, or on the documented way between.
fn allowed_after_crash(found: &DurableState, before: &DurableState, after: &DurableState) -> bool {
    let prefix = |of: &DurableState| of.entries.starts_with(&found.entries);
    let hard_state_ok =
        found.hard_state == before.hard_state || found.hard_state == after.hard_state;
    if before.snapshot != after.snapshot {
        let old = found.snapshot == before.snapshot && found.entries == before.entries;
        return hard_state_ok && (old || found == after);
    }
    let common = before
        .entries
        .iter()
        .zip(&after.entries)
        .take_while(|(a, b)| a == b)
        .count();
    hard_state_ok
        && found.snapshot == before.snapshot
        && found.entries.len() >= common
        && (prefix(before) || prefix(after))
        && (found.hard_state == after.hard_state || found.entries == before.entries)
}
