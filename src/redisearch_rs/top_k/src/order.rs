/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Score orderings for [`TopKHeap`](crate::TopKHeap).

use std::cmp::Ordering;

use crate::ScoredResult;

/// The rank of a scored result, including its tie-break.
///
/// Implementers are [`Copy`] and carry nothing but the direction, so
/// [`compare`](Self::compare) inlines into the heap's sift loops.
pub trait ScoreOrdering: Copy {
    /// Returns [`Ordering::Less`] when `a` ranks ahead of `b`.
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering;
}

/// Lower score first, then lower document ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ascending;

impl ScoreOrdering for Ascending {
    #[inline]
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering {
        a.score
            .total_cmp(&b.score)
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    }
}

/// Higher score first, then lower document ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Descending;

impl ScoreOrdering for Descending {
    #[inline]
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    }
}

/// Numeric `SORTBY` applies its runtime direction to both the value and the
/// document-ID tie-break, matching the standard field sorter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeOrder {
    ascending: bool,
}

impl RuntimeOrder {
    /// Orders ascending when `ascending` is set, descending otherwise.
    pub const fn new(ascending: bool) -> Self {
        Self { ascending }
    }
}

impl ScoreOrdering for RuntimeOrder {
    #[inline]
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering {
        if self.ascending {
            Ascending.compare(a, b)
        } else {
            Ascending.compare(b, a)
        }
    }
}
