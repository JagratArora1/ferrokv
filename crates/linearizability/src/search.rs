//! The search: Wing and Gong's algorithm with Lowe's memoization.
//!
//! Keep a sequence of placed operations and the model state it leads to.
//! Repeatedly pick an operation that may come next, meaning no unplaced
//! operation returned before it was called, and place it if the model allows
//! its output. When nothing fits, undo the last placement and try another.
//! Never explore the same (placed set, state) twice.
//!
//! **Unknown outcomes.** An operation whose output nobody saw is optional. It
//! may be placed at any point after its call, moving the state to any of
//! [`Model::step_unknown`]'s results, and the search succeeds once every
//! operation with a *known* outcome is placed.
//!
//! **Prunings.** Each keeps at least one valid order whenever one exists:
//!
//! - A read-only operation that is legal now is placed now. Taking it out of
//!   a later position changes no state, and here it is legal.
//! - A configuration is skipped if an earlier one had the same known set and
//!   state but used a subset of its unknown operations (see `memo.rs`).
//! - Among unknown operations with equal inputs, the earliest called goes
//!   first: in any order that uses a later one instead, the two can swap.
//! - An unknown operation must matter to whatever is placed right after it. If
//!   the follower would have been legal and led to the same state without it
//!   (a lost write that is overwritten at once), leaving it out is as good.
//!
//! The search is iterative, so long histories cannot overflow the stack.

use std::collections::BTreeMap;

use crate::history::{History, Operation};
use crate::linked::LinkedIndices;
use crate::memo::{Bits, Memo};
use crate::model::Model;
use crate::verdict::{Counterexample, PartitionedReport, Verdict};

/// Bounds on the work spent on one search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckLimits {
    /// Give up after this many steps. One step is one operation tentatively
    /// placed or one memoized set compared; memory use is bounded by it too.
    /// Checking linearizability is NP-complete, so some bound is needed.
    pub max_steps: u64,
}

impl Default for CheckLimits {
    /// Five million steps. A linearizable history needs a few per operation; a
    /// violation must rule out every order up to it, which takes hundreds per
    /// operation when 10 clients hammer one key.
    fn default() -> Self {
        Self {
            max_steps: 5_000_000,
        }
    }
}

/// Checks a whole history against `model`.
///
/// If operations fall into independent groups (keys), prefer
/// [`check_partitioned`], which is exponentially cheaper in the worst case.
pub fn check<M: Model>(
    model: &M,
    history: &History<M::Input, M::Output>,
    limits: &CheckLimits,
) -> Verdict<M::State> {
    let all: Vec<usize> = (0..history.len()).collect();
    Search::new(model, history.operations(), &all).run(limits)
}

/// Splits a history by `key_of` and checks each part on its own.
///
/// Sound only if operations with different keys are independent in the
/// system's specification, and `model` describes a single key
/// (P-compositionality). `limits` applies to each key separately. Operation
/// indices in the verdicts refer to the original history.
pub fn check_partitioned<M, K, F>(
    model: &M,
    history: &History<M::Input, M::Output>,
    key_of: F,
    limits: &CheckLimits,
) -> PartitionedReport<K, M::State>
where
    M: Model,
    K: Ord,
    F: Fn(&M::Input) -> K,
{
    let ops = history.operations();
    let mut parts: BTreeMap<K, Vec<usize>> = BTreeMap::new();
    for (index, op) in ops.iter().enumerate() {
        parts.entry(key_of(&op.input)).or_default().push(index);
    }
    PartitionedReport {
        verdicts: parts
            .into_iter()
            .map(|(key, part)| (key, Search::new(model, ops, &part).run(limits)))
            .collect(),
    }
}

/// An operation in the search's own numbering: known and unknown operations
/// are numbered separately, each by call time.
#[derive(Debug, Clone, Copy)]
enum Slot {
    Known(usize),
    Unknown(usize),
}

struct Known<'a, M: Model> {
    index: usize,
    input: &'a M::Input,
    output: &'a M::Output,
    call: u64,
    ret: u64,
    /// The same client's previous operation, which must be placed first.
    previous: Option<usize>,
    read_only: bool,
}

struct Unknown<'a, M: Model> {
    index: usize,
    input: &'a M::Input,
    call: u64,
    previous: Option<usize>,
    /// The closest earlier-called unknown operation with an equal input.
    twin: Option<usize>,
    overwrites: bool,
}

/// Which alternatives of a [`Frame`] have been generated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Known operations are in `moves`; unknown ones come after them.
    Known,
    /// Nothing left beyond `moves`.
    Last,
}

/// One configuration on the current path.
struct Frame<S> {
    /// The operation whose placement led here (`None` for the root).
    placed: Option<Slot>,
    state: S,
    /// Untried next placements, best last.
    moves: Vec<(Slot, S)>,
    stage: Stage,
    /// One past the highest known operation placed.
    known_end: usize,
}

struct Search<'a, M: Model> {
    model: &'a M,
    known: Vec<Known<'a, M>>,
    unknown: Vec<Unknown<'a, M>>,
    /// Known operations not placed, by call time.
    open: LinkedIndices,
    /// The same operations by return time (as ranks).
    open_by_ret: LinkedIndices,
    ret_order: Vec<usize>,
    ret_rank: Vec<usize>,
    placed_known: Bits,
    placed_unknown: Bits,
}

impl<'a, M: Model> Search<'a, M> {
    /// Prepares a search over `ops[i]` for each `i` in `part`.
    fn new(model: &'a M, ops: &'a [Operation<M::Input, M::Output>], part: &[usize]) -> Self {
        let mut order: Vec<usize> = part.to_vec();
        // The last two components keep one client's back-to-back operations in
        // sequence when an instantaneous one shares its call time with the next.
        order.sort_by_key(|&i| {
            let ret = ops[i].ret.as_ref().map(|(_, at)| *at);
            (ops[i].call, ret.is_none(), ret)
        });

        let mut known: Vec<Known<'a, M>> = Vec::new();
        let mut unknown: Vec<Unknown<'a, M>> = Vec::new();
        let mut last_of_client: BTreeMap<u64, usize> = BTreeMap::new();
        for index in order {
            let op = &ops[index];
            let previous = last_of_client.get(&op.client_id).copied();
            if let Some((output, ret)) = &op.ret {
                last_of_client.insert(op.client_id, known.len());
                known.push(Known {
                    index,
                    input: &op.input,
                    output,
                    call: op.call,
                    ret: *ret,
                    previous,
                    read_only: model.is_read_only(&op.input),
                });
            } else if !model.is_read_only(&op.input) {
                // An unseen read constrains nothing, so those are dropped.
                let twin = unknown.iter().rposition(|u| *u.input == op.input);
                unknown.push(Unknown {
                    index,
                    input: &op.input,
                    call: op.call,
                    previous,
                    twin,
                    overwrites: model.is_overwrite(&op.input),
                });
            }
        }

        let mut ret_order: Vec<usize> = (0..known.len()).collect();
        ret_order.sort_by_key(|&k| (known[k].ret, k));
        let mut ret_rank = vec![0; known.len()];
        for (rank, &k) in ret_order.iter().enumerate() {
            ret_rank[k] = rank;
        }
        Self {
            model,
            open: LinkedIndices::new(known.len()),
            open_by_ret: LinkedIndices::new(known.len()),
            ret_order,
            ret_rank,
            placed_known: Bits::new(known.len()),
            placed_unknown: Bits::new(unknown.len()),
            known,
            unknown,
        }
    }

    fn run(mut self, limits: &CheckLimits) -> Verdict<M::State> {
        let mut memo = Memo::new();
        let mut steps: u64 = 0;
        let mut placed_count = 0;
        let mut longest: Option<(usize, Counterexample<M::State>)> = None;
        let mut path = vec![self.frame(None, self.model.init(), 0)];

        while let Some(top) = path.last_mut() {
            if self.open.head().is_none() {
                return Verdict::Linearizable {
                    order: self.indices(&path),
                };
            }
            if top.moves.is_empty() && top.stage == Stage::Known {
                top.stage = Stage::Last;
                top.moves = self.unknown_moves(&top.state);
            }
            let Some((slot, state)) = top.moves.pop() else {
                // Dead end. The deepest one makes the best explanation.
                if longest.as_ref().is_none_or(|(n, _)| placed_count > *n) {
                    longest = Some((placed_count, self.explain(&path)));
                }
                if let Some(frame) = path.pop()
                    && let Some(slot) = frame.placed
                {
                    self.undo(slot);
                    placed_count -= usize::from(matches!(slot, Slot::Known(_)));
                }
                continue;
            };
            let known_end = match slot {
                Slot::Known(k) => top.known_end.max(k + 1),
                Slot::Unknown(_) => top.known_end,
            };

            if steps >= limits.max_steps {
                return Verdict::GaveUp { steps };
            }
            if let [.., before, tip] = path.as_slice()
                && matches!(tip.placed, Some(Slot::Unknown(_)))
                && self.can_lead_to(&before.state, slot, &state)
            {
                steps += 1;
                continue;
            }
            self.place(slot);
            let first_open = self.open.head().unwrap_or(self.known.len());
            let entered = memo.enter(
                &self.placed_known,
                first_open,
                known_end,
                &self.placed_unknown,
                &state,
            );
            steps = steps.saturating_add(1 + entered.compared);
            if entered.is_new {
                placed_count += usize::from(matches!(slot, Slot::Known(_)));
                let frame = self.frame(Some(slot), state, known_end);
                path.push(frame);
            } else {
                self.undo(slot);
            }
        }

        // The root frame was exhausted, so a dead end was recorded.
        let (_, counterexample) =
            longest.expect("invariant: an exhausted search has at least one dead end");
        Verdict::NotLinearizable(counterexample)
    }

    /// Whether placing `slot` in state `from` can result in state `to`.
    fn can_lead_to(&self, from: &M::State, slot: Slot, to: &M::State) -> bool {
        match slot {
            Slot::Known(k) => {
                let op = &self.known[k];
                self.model.step(from, op.input, op.output).as_ref() == Some(to)
            }
            Slot::Unknown(u) => self
                .model
                .step_unknown(from, self.unknown[u].input)
                .contains(to),
        }
    }

    fn place(&mut self, slot: Slot) {
        match slot {
            Slot::Known(k) => {
                self.placed_known.insert(k);
                self.open.remove(k);
                self.open_by_ret.remove(self.ret_rank[k]);
            }
            Slot::Unknown(u) => self.placed_unknown.insert(u),
        }
    }

    fn undo(&mut self, slot: Slot) {
        match slot {
            Slot::Known(k) => {
                self.placed_known.remove(k);
                self.open.restore(k);
                self.open_by_ret.restore(self.ret_rank[k]);
            }
            Slot::Unknown(u) => self.placed_unknown.remove(u),
        }
    }

    /// The earliest return among unplaced known operations. Whatever comes
    /// next must have been called by then.
    fn deadline(&self) -> u64 {
        self.open_by_ret
            .head()
            .map_or(u64::MAX, |rank| self.known[self.ret_order[rank]].ret)
    }

    fn is_done(&self, previous: Option<usize>) -> bool {
        previous.is_none_or(|k| self.placed_known.contains(k))
    }

    /// Known operations that real time allows next, legal or not.
    fn eligible_known(&self) -> impl Iterator<Item = usize> + '_ {
        let deadline = self.deadline();
        self.open
            .iter()
            .take_while(move |&k| self.known[k].call <= deadline)
            .filter(|&k| self.is_done(self.known[k].previous))
    }

    /// Builds the configuration reached by placing `placed`, which must
    /// already be recorded in `self`.
    fn frame(&self, placed: Option<Slot>, state: M::State, known_end: usize) -> Frame<M::State> {
        let mut moves = Vec::new();
        let mut stage = Stage::Known;
        for k in self.eligible_known() {
            let op = &self.known[k];
            if let Some(next) = self.model.step(&state, op.input, op.output) {
                if op.read_only {
                    moves = vec![(Slot::Known(k), next)];
                    stage = Stage::Last;
                    break;
                }
                moves.push((Slot::Known(k), next));
            }
        }
        // Moves are taken from the back: try the most urgent operation first.
        moves.sort_by_key(|(slot, _)| match slot {
            Slot::Known(k) => std::cmp::Reverse(self.ret_rank[*k]),
            Slot::Unknown(_) => std::cmp::Reverse(usize::MAX),
        });
        Frame {
            placed,
            state,
            moves,
            stage,
            known_end,
        }
    }

    /// Placements of unknown operations that would change the state in a way
    /// that something placed next can notice. They are tried only after every
    /// known operation, since most never matter.
    fn unknown_moves(&self, state: &M::State) -> Vec<(Slot, M::State)> {
        let deadline = self.deadline();
        let usable =
            |u: usize| !self.placed_unknown.contains(u) && self.is_done(self.unknown[u].previous);
        let known: Vec<usize> = self.eligible_known().collect();
        // An unknown operation whose own effect depends on the state could
        // follow any other, so then nothing can be ruled out here.
        let any_follower = self
            .unknown
            .iter()
            .enumerate()
            .take_while(|(_, op)| op.call <= deadline)
            .any(|(u, op)| !op.overwrites && usable(u));
        let noticed = |next: &M::State| {
            any_follower
                || known.iter().any(|&k| {
                    let op = &self.known[k];
                    let after = self.model.step(next, op.input, op.output);
                    after.is_some() && after != self.model.step(state, op.input, op.output)
                })
        };
        let mut moves = Vec::new();
        for (u, op) in self.unknown.iter().enumerate() {
            if op.call > deadline {
                break;
            }
            if !usable(u) || op.twin.is_some_and(usable) {
                continue;
            }
            for next in self.model.step_unknown(state, op.input) {
                if next != *state && noticed(&next) {
                    moves.push((Slot::Unknown(u), next));
                }
            }
        }
        moves
    }

    fn index_of(&self, slot: Slot) -> usize {
        match slot {
            Slot::Known(k) => self.known[k].index,
            Slot::Unknown(u) => self.unknown[u].index,
        }
    }

    fn indices(&self, path: &[Frame<M::State>]) -> Vec<usize> {
        path.iter()
            .filter_map(|frame| frame.placed)
            .map(|slot| self.index_of(slot))
            .collect()
    }

    /// Describes the dead end at the tip of `path`.
    fn explain(&self, path: &[Frame<M::State>]) -> Counterexample<M::State> {
        let blocked: Vec<usize> = self.eligible_known().collect();
        let state = path
            .last()
            .map_or_else(|| self.model.init(), |frame| frame.state.clone());
        Counterexample {
            linearized: self.indices(path),
            state,
            unreached: self
                .open
                .iter()
                .filter(|k| !blocked.contains(k))
                .map(|k| self.known[k].index)
                .collect(),
            blocked: blocked.into_iter().map(|k| self.known[k].index).collect(),
        }
    }
}
