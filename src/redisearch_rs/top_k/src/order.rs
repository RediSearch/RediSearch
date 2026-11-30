/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Ranking policies for [`TopKHeap`](crate::TopKHeap).

use std::cmp::Ordering;

use crate::ScoredResult;

/// Total ordering of scored documents, including ties.
pub trait RankOrder: Copy {
    /// Compares two results with the best ranking first ([`Ordering::Less`]).
    /// The heap uses the same comparison for admission, eviction and output.
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering;
}

/// Lower score first (e.g. vector distance), then lower document ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ascending;

impl RankOrder for Ascending {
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

impl RankOrder for Descending {
    #[inline]
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    }
}
