//! Lowe's memoization: the configurations the search has already entered.
//!
//! A configuration is (known operations placed, unknown operations placed,
//! model state). Two refinements over a plain set:
//!
//! - The known set is stored without its leading all-placed words and trailing
//!   empty words, so an entry's size depends on how many operations overlap,
//!   not on the length of the history.
//! - Unknown operations are optional, so a configuration that used *fewer* of
//!   them, with everything else equal, can do anything this one can. Such a
//!   configuration dominates, and only undominated sets are kept.

use std::collections::HashMap;
use std::hash::Hash;

const WORD: usize = 64;

/// A fixed-capacity set of small indices.
#[derive(Debug)]
pub(crate) struct Bits(Vec<u64>);

impl Bits {
    /// An empty set able to hold `0..n`.
    pub(crate) fn new(n: usize) -> Self {
        Self(vec![0; n.div_ceil(WORD)])
    }

    /// Adds `i`.
    pub(crate) fn insert(&mut self, i: usize) {
        self.0[i / WORD] |= 1 << (i % WORD);
    }

    /// Removes `i`.
    pub(crate) fn remove(&mut self, i: usize) {
        self.0[i / WORD] &= !(1 << (i % WORD));
    }

    /// Whether `i` is in the set.
    pub(crate) fn contains(&self, i: usize) -> bool {
        self.0[i / WORD] & (1 << (i % WORD)) != 0
    }

    /// The words from `from_word` up to `end` (exclusive index of the highest
    /// member), without trailing zero words.
    fn window(&self, from_word: usize, end: usize) -> Box<[u64]> {
        let to = end.div_ceil(WORD).max(from_word);
        let mut words = &self.0[from_word..to];
        while let [rest @ .., 0] = words {
            words = rest;
        }
        words.into()
    }
}

/// `a ⊆ b`, for sets with trailing zero words trimmed.
fn is_subset(a: &[u64], b: &[u64]) -> bool {
    a.len() <= b.len() && a.iter().zip(b).all(|(x, y)| x & !y == 0)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Key<S> {
    /// Words before this one are all ones.
    first_word: usize,
    known: Box<[u64]>,
    state: S,
}

/// The set of configurations entered so far.
#[derive(Debug)]
pub(crate) struct Memo<S> {
    seen: HashMap<Key<S>, Vec<Box<[u64]>>>,
}

/// What [`Memo::enter`] found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Entered {
    /// Nothing entered before dominates this configuration: explore it.
    pub(crate) is_new: bool,
    /// Stored sets compared against, for the caller's work budget.
    pub(crate) compared: u64,
}

impl<S: Clone + Eq + Hash> Memo<S> {
    pub(crate) fn new() -> Self {
        Self {
            seen: HashMap::new(),
        }
    }

    /// Records a configuration unless an earlier one dominates it.
    ///
    /// `first_open` is the lowest known operation not placed yet and
    /// `known_end` is one past the highest placed one.
    pub(crate) fn enter(
        &mut self,
        known: &Bits,
        first_open: usize,
        known_end: usize,
        unknown: &Bits,
        state: &S,
    ) -> Entered {
        let first_word = first_open / WORD;
        let key = Key {
            first_word,
            known: known.window(first_word, known_end),
            state: state.clone(),
        };
        let used = unknown.window(0, unknown.0.len() * WORD);
        let sets = self.seen.entry(key).or_default();
        let compared = sets.len() as u64;
        let is_new = !sets.iter().any(|s| is_subset(s, &used));
        if is_new {
            sets.retain(|s| !is_subset(&used, s));
            sets.push(used);
        }
        Entered { is_new, compared }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits(n: usize, members: &[usize]) -> Bits {
        let mut b = Bits::new(n);
        for &i in members {
            b.insert(i);
        }
        b
    }

    #[test]
    fn fewer_unknown_operations_dominate() {
        let mut memo = Memo::new();
        let known = bits(200, &[0, 1, 130]);
        let mut enter = |unknown: &[usize], state: u8| {
            memo.enter(&known, 2, 131, &bits(100, unknown), &state)
                .is_new
        };
        assert!(enter(&[1, 70], 0));
        assert!(!enter(&[1, 70], 0));
        assert!(!enter(&[1, 2, 70], 0), "superset is dominated");
        assert!(enter(&[1, 70], 1), "different state");
        assert!(enter(&[2], 0), "incomparable");
        assert!(enter(&[1], 0), "subset is not dominated");
        assert!(!enter(&[1, 70], 0));
    }

    #[test]
    fn known_sets_differing_far_apart_are_distinct() {
        let mut memo = Memo::new();
        let none = Bits::new(0);
        assert!(memo.enter(&bits(300, &[1]), 0, 2, &none, &0).is_new);
        assert!(memo.enter(&bits(300, &[1, 299]), 0, 300, &none, &0).is_new);
        assert!(!memo.enter(&bits(300, &[1]), 0, 2, &none, &0).is_new);
        // A loose upper bound does not change the key.
        assert!(!memo.enter(&bits(300, &[1]), 0, 300, &none, &0).is_new);
        // 0..64 placed versus 64..128 placed.
        let low: Vec<_> = (0..64).collect();
        let high: Vec<_> = (64..128).collect();
        assert!(memo.enter(&bits(300, &low), 64, 64, &none, &0).is_new);
        assert!(memo.enter(&bits(300, &high), 0, 128, &none, &0).is_new);
    }
}
