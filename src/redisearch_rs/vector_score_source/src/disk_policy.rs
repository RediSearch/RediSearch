/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Hybrid-policy decision tree for filtered KNN on a disk HNSW index.
//!
//! [`VecSimIndex_PreferAdHocSearch`] always prefers ad-hoc brute force on a
//! disk index. [`prefers_adhoc`] answers the same question from measurements
//! instead, and is asked before every batch, the first included: run the
//! batch, or leave batches for ad-hoc brute force?
//!
//! On disk a batch costs far more than proportionally to the number of vectors
//! it asks for, while ad-hoc brute force costs about the same whenever it
//! starts. The answer therefore turns on the size of the batch the query
//! calls for next, which grows as the filter's estimate shrinks and after
//! every batch that finds little.
//!
//! The thresholds are constants rather than configuration: a decision-tree
//! learner fitted them together on measured queries, and changing one alone
//! has no measured meaning.
//!
//! [`VecSimIndex_PreferAdHocSearch`]: ffi::VecSimIndex_PreferAdHocSearch

/// The batch a filtered KNN query calls for next, and what the batches before
/// it found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextBatch {
    /// Vectors a batch has to ask the index for to be expected to hold the
    /// results still missing.
    ///
    /// This follows from the filter alone. A `BATCH_SIZE` pinned by the query
    /// sizes the batches that run and has no part in choosing the mode, as
    /// for a RAM index.
    pub size: usize,
    /// The number of results the query asks for.
    pub k: usize,
    /// Results that passed the filter in the batches run so far.
    pub found: usize,
}

/// A query never stays in batches for a [`NextBatch::size`] above this.
const LARGEST_BATCH: usize = 1028;
/// A query stays in batches for a [`NextBatch::size`] above this only when
/// the batches before it found more than [`UNPRODUCTIVE_PERCENT_OF_K`] of the
/// results. A query that has run no batch has found nothing, so this bounds
/// its first batch.
const LARGEST_UNPRODUCTIVE_BATCH: usize = 784;
/// The percentage of `k` that [`LARGEST_UNPRODUCTIVE_BATCH`] compares with.
const UNPRODUCTIVE_PERCENT_OF_K: u128 = 11;

/// Whether a query should run ad-hoc brute force instead of `next`.
pub const fn prefers_adhoc(next: &NextBatch) -> bool {
    if next.size > LARGEST_BATCH {
        return true;
    }
    // Widened so that neither product can overflow.
    next.size > LARGEST_UNPRODUCTIVE_BATCH
        && next.found as u128 * 100 <= UNPRODUCTIVE_PERCENT_OF_K * next.k as u128
}

#[cfg(test)]
mod tests {
    use super::{NextBatch, prefers_adhoc};

    /// The first batch of a `k = 100` query: nothing found yet.
    const fn first(size: usize) -> NextBatch {
        NextBatch {
            size,
            k: 100,
            found: 0,
        }
    }

    #[test]
    fn a_small_batch_runs_whatever_was_found() {
        assert!(!prefers_adhoc(&first(1)));
        assert!(!prefers_adhoc(&first(784)));
        assert!(!prefers_adhoc(&NextBatch {
            found: 99,
            ..first(784)
        }));
    }

    #[test]
    fn a_large_batch_never_runs() {
        assert!(prefers_adhoc(&first(1029)));
        assert!(prefers_adhoc(&NextBatch {
            found: 99,
            ..first(1029)
        }));
        assert!(prefers_adhoc(&first(usize::MAX)));
    }

    #[test]
    fn a_medium_batch_runs_only_after_productive_batches() {
        for size in [785, 1028] {
            assert!(prefers_adhoc(&first(size)));
            assert!(prefers_adhoc(&NextBatch {
                found: 11,
                ..first(size)
            }));
            assert!(!prefers_adhoc(&NextBatch {
                found: 12,
                ..first(size)
            }));
        }
    }

    #[test]
    fn the_found_share_is_taken_of_k() {
        let medium = NextBatch {
            size: 900,
            k: 10,
            found: 1,
        };
        assert!(prefers_adhoc(&medium));
        assert!(!prefers_adhoc(&NextBatch { found: 2, ..medium }));
        // A single result is all of `k = 1`, and none found is none of it.
        assert!(prefers_adhoc(&NextBatch {
            size: 900,
            k: 1,
            found: 0,
        }));
    }

    #[test]
    fn the_found_share_does_not_overflow() {
        let huge = NextBatch {
            size: 900,
            k: usize::MAX,
            found: usize::MAX / 2,
        };
        assert!(!prefers_adhoc(&huge));
        assert!(prefers_adhoc(&NextBatch {
            found: usize::MAX / 10,
            ..huge
        }));
    }
}
