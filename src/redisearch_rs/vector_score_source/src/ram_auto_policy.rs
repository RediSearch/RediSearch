/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Fitted policy for filtered RAM HNSW AUTO queries.

use rqe_iterators::IteratorType;

pub(crate) fn supports(size: usize, k: usize, filter: IteratorType) -> bool {
    (1_000_000..=50_000_000).contains(&size)
        && matches!(k, 1 | 5 | 10 | 50 | 100)
        && matches!(
            filter,
            IteratorType::InvIdxTag
                | IteratorType::Not
                | IteratorType::NotOptimized
                | IteratorType::Intersect
                | IteratorType::Union
        )
}

#[derive(Clone, Copy)]
pub(crate) struct QueryFeatures {
    dim: usize,
    estimate_quarter_pct: usize,
    is_union: usize,
    k: usize,
    size: usize,
}

impl QueryFeatures {
    pub(crate) fn new(
        size: usize,
        dim: usize,
        k: usize,
        ef: usize,
        estimate: usize,
        filter: IteratorType,
    ) -> Option<Self> {
        if estimate == 0
            || !matches!(dim, 128 | 256 | 512 | 1_024)
            || !matches!(ef, 8 | 16 | 32 | 64 | 128 | 256 | 512)
        {
            return None;
        }
        Some(Self {
            dim,
            estimate_quarter_pct: ((estimate as u64 * 400) / size as u64) as usize,
            is_union: usize::from(filter == IteratorType::Union),
            k,
            size,
        })
    }
}

/// Prefer starting in ADHOC_BF when stock AUTO would start in BATCHES.
pub(crate) fn prefer_adhoc(query: QueryFeatures) -> bool {
    if query.estimate_quarter_pct <= 69 {
        if query.estimate_quarter_pct <= 2 {
            query.size <= 5_500_000 || {
                query.k > 3 && { query.dim > 768 || { query.size <= 17_500_000 } }
            }
        } else {
            query.estimate_quarter_pct > 53 && {
                query.size <= 5_500_000 && {
                    query.k > 30 || { query.estimate_quarter_pct <= 68 && { query.k > 3 } }
                }
            }
        }
    } else {
        query.estimate_quarter_pct <= 226 && {
            query.is_union > 0 && {
                query.estimate_quarter_pct > 150 && {
                    query.size <= 37_500_000 && {
                        if query.estimate_quarter_pct <= 201 {
                            query.estimate_quarter_pct > 200 && {
                                query.size <= 17_500_000 && {
                                    query.size > 5_500_000 || { query.k > 30 }
                                }
                            }
                        } else {
                            query.estimate_quarter_pct > 210 && {
                                query.estimate_quarter_pct <= 219 && { query.size <= 5_500_000 }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Upper bound on the additional batches observed in the selected archived runs.
pub(crate) const MAX_EXTRA_BATCHES: usize = 4;

/// Defer the first switch when the fitted tree prefers more batches.
pub(crate) fn keep_batches(query: QueryFeatures, batches: usize) -> bool {
    // Mid-query comparisons covered 128D and 512D with 1–11 batches at the switch.
    if !matches!(query.dim, 128 | 512) || !(1..=11).contains(&batches) {
        return false;
    }
    batches > 6
}
