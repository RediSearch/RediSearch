/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Compile a BM25STD score floor into bitwise operations on text term masks.
//! A rejected candidate still contributes to the exact hit count.

use inverted_index::WINDOW_WORDS;

use super::{MinCompetitiveScore, can_drop};
use crate::text_batch::{MAX_TERMS, TextTerm};

/// The built-in logarithm on 64-bit counts is at most ln(1 + 2^65).
/// Leave headroom while excluding inputs that could overflow scoring.
const MAX_BM25_IDF: f64 = 256.0;
/// Bound compiler work even when many paths collapse to the same decision.
const MAX_BRANCHES: usize = 512;
/// Limit both per-window operations and their temporary masks.
const MAX_NODES: usize = 32;

/// One complete text window in the same bit order as [`TextTerm::mask`].
type Mask = [u64; WINDOW_WORDS];

/// One occurrence of a term. Equal or repeated terms contribute independently.
#[derive(Clone, Copy)]
struct Bound {
    /// Original index in the drain's stable term order.
    slot: usize,
    /// Stored statistic that must still match this slot at evaluation.
    idf: f64,
    /// Maximum contribution of this term at any frequency.
    upper: f64,
    /// Sum of upper bounds from this term through the end in descending order.
    suffix: f64,
}

/// A source of bits for a decision or the final result.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    /// No candidate can reach the floor.
    None,
    /// All candidates remain eligible, including unresolved branches.
    All,
    /// Membership in one original term slot.
    Term(usize),
    /// Result of an earlier decision in this window.
    Node(usize),
}

impl Source {
    /// Borrow only the already evaluated prefix of scratch storage.
    const fn mask<'window>(
        self,
        terms: &'window [TextTerm],
        done: &'window [Mask],
    ) -> &'window Mask {
        match self {
            Self::None => &[0; WINDOW_WORDS],
            Self::All => &[u64::MAX; WINDOW_WORDS],
            Self::Term(slot) => &terms[slot].mask,
            Self::Node(index) => &done[index],
        }
    }
}

/// Adding a term never decreases a score bound, so any bit admitted without
/// this term can stay set even when the term is present.
#[derive(PartialEq, Eq)]
struct Node {
    /// Slot whose membership selects the additional bits.
    slot: usize,
    /// Candidates that can compete without this term.
    absent: Source,
    /// Candidates that can compete with this term.
    present: Source,
}

/// A decision remains conservative at any higher floor. Rebuild only once
/// some previously successful partial sum can be ruled out.
struct Program {
    /// Floor at compilation. A lower floor can bring rejected candidates back.
    floor: MinCompetitiveScore,
    /// Smallest partial sum that reached the floor.
    through: f64,
    /// Source of the final mask.
    root: Source,
}

/// A scoring filter for one unit-weight, unit-document-score BM25STD text union.
/// Keep the original match masks for visibility and counting.
pub struct Bm25Filter {
    /// Largest contribution first to settle branches early.
    bounds: Vec<Bound>,
    /// Compiled only after the sorter supplies a usable floor.
    program: Option<Program>,
    /// Shared subexpressions in evaluation order.
    nodes: Vec<Node>,
    /// One reusable output mask per decision.
    scratch: Vec<Mask>,
}

impl Bm25Filter {
    /// Bind [term statistics](crate::text_batch::TextDrain::bm25_idfs) and the
    /// binary32 value of `k1 + 1` used by `BM25Std_TermScore`. Require a factor
    /// greater than one with a finite successor and normal positive IDFs.
    ///
    /// For positive frequency `f`, even the rounded denominator is at least `f`.
    /// The two numerator products stay normal for the accepted IDFs. A division
    /// that underflows already fits below the normal `idf * saturation`. Zero
    /// frequency contributes zero.
    ///
    /// Each summand sees at most 24 binary64 roundings in either computation,
    /// including the products, division and additions in any order (also the
    /// compiler's prefix plus suffix). Positive sums stay finite and additions
    /// with subnormal results are exact. For unit roundoff `u = 2^-53`, one
    /// binary32 step increases saturation by a factor of at least `1 + 2^-24`,
    /// greater than `((1 + u) / (1 - u))^24`. This covers rounding up in the
    /// scorer and down in the bound, even with different contributor orders.
    pub fn new(idfs: impl Iterator<Item = f64>, saturation: f32) -> Option<Self> {
        const { assert!(MAX_TERMS + 3 <= 24) };
        let factor = f64::from(saturation.next_up());
        if saturation <= 1.0 || !factor.is_finite() {
            return None;
        }
        let mut bounds = Vec::with_capacity(idfs.size_hint().0.min(MAX_TERMS));
        for (slot, idf) in idfs.enumerate() {
            if slot == MAX_TERMS || !(f64::MIN_POSITIVE..=MAX_BM25_IDF).contains(&idf) {
                return None;
            }
            bounds.push(Bound {
                slot,
                idf,
                upper: idf * factor,
                suffix: 0.0,
            });
        }
        if bounds.len() < 2 {
            return None;
        }
        bounds.sort_unstable_by(|a, b| b.upper.total_cmp(&a.upper));
        let mut suffix = 0.0;
        for bound in bounds.iter_mut().rev() {
            suffix += bound.upper;
            bound.suffix = suffix;
        }
        Some(Self {
            bounds,
            program: None,
            nodes: Vec::new(),
            scratch: Vec::new(),
        })
    }

    /// Intersect the result with visible matches to select rows to score.
    /// Without a usable floor or matching term statistics, keep every bit.
    pub fn competitive(
        &mut self,
        terms: &[TextTerm],
        floor: Option<MinCompetitiveScore>,
    ) -> [u64; WINDOW_WORDS] {
        let Some(floor) = floor.filter(|min| min.get().is_normal()) else {
            return [u64::MAX; WINDOW_WORDS];
        };
        if self.bounds.len() != terms.len()
            || self.bounds.iter().any(|b| b.idf != terms[b.slot].bm25_idf)
        {
            return [u64::MAX; WINDOW_WORDS];
        }

        let root = self.compile(floor);
        for (index, node) in self.nodes.iter().enumerate() {
            let (done, pending) = self.scratch.split_at_mut(index);
            let absent = node.absent.mask(terms, done);
            let present = node.present.mask(terms, done);
            let term = &terms[node.slot].mask;
            let output = &mut pending[0];
            for word in 0..WINDOW_WORDS {
                output[word] = absent[word] | (term[word] & present[word]);
            }
        }
        *root.mask(terms, &self.scratch)
    }

    /// Reuse decisions between windows, never their evaluated bits.
    fn compile(&mut self, floor: MinCompetitiveScore) -> Source {
        if let Some(program) = &self.program
            && floor >= program.floor
            && !can_drop(program.through, floor)
        {
            return program.root;
        }

        self.nodes.clear();
        let mut compiler = Compiler {
            bounds: &self.bounds,
            nodes: &mut self.nodes,
            floor,
            through: f64::INFINITY,
            remaining: MAX_BRANCHES,
        };
        let root = compiler.branch(0, 0.0);
        self.program = Some(Program {
            floor,
            through: compiler.through,
            root,
        });
        if self.nodes.len() > self.scratch.len() {
            // Grow to the largest program seen, without doubling beyond the node limit.
            self.scratch
                .reserve_exact(self.nodes.len() - self.scratch.len());
            self.scratch.resize(self.nodes.len(), [0; WINDOW_WORDS]);
        }
        root
    }
}

/// Construction state shared by both branches of each decision.
struct Compiler<'filter> {
    /// Terms sorted by decreasing contribution.
    bounds: &'filter [Bound],
    /// Decisions already emitted, available for reuse.
    nodes: &'filter mut Vec<Node>,
    /// Only a strict shortfall can reject a candidate.
    floor: MinCompetitiveScore,
    /// Earliest successful cutoff for the next compilation.
    through: f64,
    /// Branch expansions left across the whole tree.
    remaining: usize,
}

impl Compiler<'_> {
    /// Decide the suffix starting at `depth`, given `sum` from present terms
    /// in the prefix. Unresolved branches may only add candidates.
    fn branch(&mut self, depth: usize, sum: f64) -> Source {
        if !can_drop(sum, self.floor) {
            self.through = self.through.min(sum);
            return Source::All;
        }
        let Some(&bound) = self.bounds.get(depth) else {
            return Source::None;
        };
        if can_drop(sum + bound.suffix, self.floor) {
            return Source::None;
        }
        // Reserve one slot per ancestor. Both children reserve this node's
        // slot too, so the push still fits when recursion unwinds.
        if self.remaining == 0 || self.nodes.len() + depth >= MAX_NODES {
            return Source::All;
        }
        self.remaining -= 1;
        let absent = self.branch(depth + 1, sum);
        if absent == Source::All {
            return Source::All;
        }
        let present = self.branch(depth + 1, sum + bound.upper);
        if absent == present {
            return absent;
        }
        if absent == Source::None && present == Source::All {
            return Source::Term(bound.slot);
        }
        let node = Node {
            slot: bound.slot,
            absent,
            present,
        };
        if let Some(index) = self.nodes.iter().rposition(|other| *other == node) {
            return Source::Node(index);
        }
        let index = self.nodes.len();
        self.nodes.push(node);
        Source::Node(index)
    }
}
