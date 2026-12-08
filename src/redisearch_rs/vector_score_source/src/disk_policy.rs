/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Hybrid-policy decision tree for filtered KNN on a disk HNSW index.

/// What a query running in batches has done so far, as seen when it is asked
/// whether to switch to ad-hoc brute force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchProgress {
    /// The number of results the query asks for.
    pub k: usize,
    /// Dimension of the indexed vectors.
    pub dim: usize,
    /// Batches run so far.
    pub batches_run: usize,
    /// Vectors the batches have retrieved so far, before the filter is applied.
    pub retrieved: usize,
    /// Results that passed the filter so far.
    pub found: usize,
    /// The estimate of matching documents, refined from the batches' hit rate.
    pub refined_estimate: usize,
}

/// Chooses between ad-hoc brute force and batches for a filtered KNN query on a
/// disk HNSW index, in place of [`VecSimIndex_PreferAdHocSearch`], which always
/// prefers ad-hoc brute force there.
///
/// Ad-hoc brute force reads every matching vector from disk, so it is worth
/// choosing only while the filter matches few documents, or once batches have
/// shown that they will not finish cheaply. The two decisions were fitted by a
/// decision-tree learner on measured queries:
///
/// - At query start only the filter's estimate is known, and it is compared
///   with the index size: a narrow filter makes each batch large, and brute
///   force over its few matches is cheaper than one such batch.
/// - After a batch, [`switches_to_adhoc`](Self::switches_to_adhoc) reads the
///   [`BatchProgress`]. Its thresholds are constants rather than configuration:
///   they were fitted together, and changing one alone has no measured meaning.
///
/// [`VecSimIndex_PreferAdHocSearch`]: ffi::VecSimIndex_PreferAdHocSearch
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskHybridPolicy {
    /// Start in ad-hoc brute force when the filter's estimate is at most this
    /// share of the index, in units of
    /// 1/[`RATIO_DENOMINATOR`](Self::RATIO_DENOMINATOR).
    pub start_ratio: u32,
}

impl DiskHybridPolicy {
    /// The denominator of [`start_ratio`](Self::start_ratio).
    pub const RATIO_DENOMINATOR: u32 = 10_000;

    /// Batches that have retrieved more vectors than this without finishing are
    /// abandoned for ad-hoc brute force, whatever else is known.
    const RETRIEVED_BUDGET: usize = 9_996;
    /// Below the [`RETRIEVED_BUDGET`](Self::RETRIEVED_BUDGET), a switch is only
    /// considered once the refined estimate is at most this many documents.
    const SMALL_ESTIMATE: usize = 48_826;
    /// With a small estimate, batches still get to retrieve this many vectors
    /// before a switch is considered.
    const MIN_RETRIEVED: usize = 988;
    /// Past [`MIN_RETRIEVED`](Self::MIN_RETRIEVED), batches that found at most
    /// this percentage of `k` are abandoned.
    const FOUND_PERCENT_OF_K: usize = 19;
    /// Batches that found more than
    /// [`FOUND_PERCENT_OF_K`](Self::FOUND_PERCENT_OF_K) are kept for a `k` up to
    /// this.
    const SMALL_K: usize = 7;
    /// For a larger `k`, such batches are abandoned when the vectors are wider
    /// than this, where each further batch costs more.
    const LOW_DIM: usize = 384;
    /// For narrower vectors, such batches are abandoned only while at most this
    /// many have run.
    const MANY_BATCHES: usize = 15;

    /// Whether a query whose filter is estimated to match `estimate` of the
    /// `index_size` documents starts in ad-hoc brute force.
    pub fn starts_in_adhoc(&self, index_size: usize, estimate: usize) -> bool {
        // Widened so that neither product can overflow.
        estimate as u128 * u128::from(Self::RATIO_DENOMINATOR)
            <= u128::from(self.start_ratio) * index_size as u128
    }

    /// Whether a query running in batches switches to ad-hoc brute force after
    /// the batch that left it at `progress`.
    pub const fn switches_to_adhoc(progress: &BatchProgress) -> bool {
        if progress.retrieved > Self::RETRIEVED_BUDGET {
            return true;
        }
        if progress.refined_estimate > Self::SMALL_ESTIMATE
            || progress.retrieved <= Self::MIN_RETRIEVED
        {
            return false;
        }
        if progress.found.saturating_mul(100) <= Self::FOUND_PERCENT_OF_K.saturating_mul(progress.k)
        {
            return true;
        }
        if progress.k <= Self::SMALL_K {
            return false;
        }
        progress.dim > Self::LOW_DIM || progress.batches_run <= Self::MANY_BATCHES
    }
}

#[cfg(test)]
mod tests {
    use super::{BatchProgress, DiskHybridPolicy};

    const POLICY: DiskHybridPolicy = DiskHybridPolicy { start_ratio: 550 };

    /// A query past the minimum retrieval with a small estimate and no result
    /// found: the point from which each test moves one input.
    const STALLED: BatchProgress = BatchProgress {
        k: 10,
        dim: 256,
        batches_run: 4,
        retrieved: 2_000,
        found: 0,
        refined_estimate: 40_000,
    };

    #[test]
    fn starts_in_adhoc_up_to_the_ratio() {
        assert!(POLICY.starts_in_adhoc(1_000_000, 0));
        assert!(POLICY.starts_in_adhoc(1_000_000, 55_000));
        assert!(!POLICY.starts_in_adhoc(1_000_000, 55_001));
    }

    #[test]
    fn start_scales_with_the_index_size() {
        assert!(POLICY.starts_in_adhoc(50_000_000, 2_750_000));
        assert!(!POLICY.starts_in_adhoc(10_000_000, 2_750_000));
    }

    #[test]
    fn start_does_not_overflow() {
        assert!(!POLICY.starts_in_adhoc(usize::MAX, usize::MAX));
        assert!(POLICY.starts_in_adhoc(usize::MAX, usize::MAX / 20));
    }

    #[test]
    fn a_zero_start_ratio_only_accepts_an_empty_filter() {
        let never = DiskHybridPolicy { start_ratio: 0 };
        assert!(never.starts_in_adhoc(1_000_000, 0));
        assert!(!never.starts_in_adhoc(1_000_000, 1));
    }

    #[test]
    fn switches_once_the_retrieval_budget_is_spent() {
        let productive = BatchProgress {
            found: 9,
            refined_estimate: 5_000_000,
            ..STALLED
        };
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            retrieved: 9_996,
            ..productive
        }));
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            retrieved: 9_997,
            ..productive
        }));
    }

    #[test]
    fn a_large_estimate_keeps_batches_within_the_budget() {
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            refined_estimate: 48_826,
            ..STALLED
        }));
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            refined_estimate: 48_827,
            ..STALLED
        }));
    }

    #[test]
    fn a_small_estimate_waits_for_the_minimum_retrieval() {
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            retrieved: 988,
            ..STALLED
        }));
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            retrieved: 989,
            ..STALLED
        }));
    }

    #[test]
    fn few_results_found_switch() {
        let k100 = BatchProgress { k: 100, ..STALLED };
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            found: 19,
            ..k100
        }));
        // More than the share found, narrow vectors, few batches: still a switch.
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            found: 20,
            ..k100
        }));
    }

    #[test]
    fn productive_batches_are_kept_for_a_small_k() {
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            k: 7,
            found: 2,
            ..STALLED
        }));
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            k: 8,
            found: 2,
            ..STALLED
        }));
    }

    #[test]
    fn productive_batches_on_narrow_vectors_are_kept_after_many_batches() {
        let productive = BatchProgress {
            found: 5,
            ..STALLED
        };
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            batches_run: 15,
            ..productive
        }));
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            batches_run: 16,
            ..productive
        }));
        // Wide vectors switch however many batches have run.
        assert!(DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            dim: 385,
            batches_run: 16,
            ..productive
        }));
        assert!(!DiskHybridPolicy::switches_to_adhoc(&BatchProgress {
            dim: 384,
            batches_run: 16,
            ..productive
        }));
    }
}
