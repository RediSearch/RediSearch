/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Distance divisor for scorers that penalize wide gaps between matching terms.

use super::{OffsetIterator, RSIndexResult, RawResultData};
use crate::{RSResultKind, RSResultKindMask};

impl RSIndexResult<'_> {
    /// Return the scoring distance between consecutive children with offsets.
    ///
    /// The divisor is the truncated square root of the sum of squared pair distances, capped
    /// at the maximum [`i32`]. If that sum is zero, use the aggregate's child count minus one.
    /// A result without at least two children has a divisor of one.
    pub fn min_offset_delta(&self) -> i32 {
        let Some(agg) = self.as_aggregate().filter(|agg| agg.len() > 1) else {
            return 1;
        };

        let mut sum = 0u64;
        let mut children = agg.iter().filter(|child| has_scoring_offsets(child));
        if let Some(mut left) = children.next() {
            for right in children {
                let delta = u64::from(pair_delta(
                    OffsetIterator::new(left),
                    OffsetIterator::new(right),
                ));
                sum = sum.saturating_add(delta * delta);
                left = right;
            }
        }
        let distance = if sum == 0 {
            (agg.len() - 1) as u64
        } else {
            sum.isqrt()
        };
        i32::try_from(distance).unwrap_or(i32::MAX)
    }
}

/// Scoring uses the immediate aggregate mask, not the phrase filter's recursive offset check.
fn has_scoring_offsets(result: &RSIndexResult<'_>) -> bool {
    match &result.data {
        RawResultData::Term(term) => !term.offsets().is_empty(),
        RawResultData::Intersection(agg) | RawResultData::Union(agg) => {
            let mask = agg.kind_mask();
            let numeric_and_metric =
                RSResultKindMask::from_iter([RSResultKind::Numeric, RSResultKind::Metric]);
            mask != RSResultKind::Virtual && mask != numeric_and_metric
        }
        _ => false,
    }
}

/// Scan sorted positions until an adjacent or shared position suffices for scoring.
fn pair_delta(mut left: OffsetIterator<'_>, mut right: OffsetIterator<'_>) -> u32 {
    let position = |it: &mut OffsetIterator<'_>| it.next().map(|item| item.position);
    let (mut l, mut r) = match (position(&mut left), position(&mut right)) {
        (Some(l), Some(r)) => (l, r),
        // When only one stream has positions, its first position `pos` contributes the
        // magnitude of `pos + 1` read as a wrapping `i32`, which keeps existing scores stable.
        // Two streams without positions contribute zero.
        (Some(pos), None) | (None, Some(pos)) => {
            return (pos.wrapping_add(1) as i32).unsigned_abs();
        }
        (None, None) => return 0,
    };

    let mut best = l.abs_diff(r);
    while best > 1 {
        let (next, slot) = if l.cmp(&r).is_lt() {
            (position(&mut left), &mut l)
        } else {
            (position(&mut right), &mut r)
        };
        let Some(next) = next else { break };
        *slot = next;
        best = best.min(l.abs_diff(r));
    }
    best
}
