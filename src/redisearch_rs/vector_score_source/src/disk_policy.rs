/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Hybrid-policy decision tree for filtered KNN on a disk HNSW index.

/// Chooses between ad-hoc brute force and batches for a filtered KNN query on a
/// disk HNSW index, in place of [`VecSimIndex_PreferAdHocSearch`], which always
/// prefers ad-hoc brute force there.
///
/// A disk filter's estimate at query start is the doc-id span of its postings,
/// which is close to the index size whatever the filter's selectivity. The
/// starting choice therefore depends on `k` alone; selectivity only becomes
/// visible through the hit rate of the batches already consumed, which is what
/// the mid-run check reads.
///
/// [`VecSimIndex_PreferAdHocSearch`]: ffi::VecSimIndex_PreferAdHocSearch
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskHybridPolicy {
    /// Start in ad-hoc brute force when `k` is greater than this.
    pub adhoc_above_k: usize,
    /// Switch to ad-hoc brute force mid-run once the refined estimate of
    /// filter-passing documents is at most this share of the index, in units of
    /// 1/[`RATIO_DENOMINATOR`](Self::RATIO_DENOMINATOR).
    pub switch_ratio: u32,
}

impl DiskHybridPolicy {
    /// The denominator of [`switch_ratio`](Self::switch_ratio).
    pub const RATIO_DENOMINATOR: u32 = 10_000;

    /// Whether ad-hoc brute force is preferred over batches.
    ///
    /// `initial_check` is `true` when choosing the starting mode. It is `false`
    /// when re-checking after a batch, where `subset_size` is the estimate of
    /// filter-passing documents refined from the batches' hit rate.
    pub fn prefer_adhoc(
        &self,
        index_size: usize,
        subset_size: usize,
        k: usize,
        initial_check: bool,
    ) -> bool {
        if initial_check {
            return k > self.adhoc_above_k;
        }
        // Widened so that neither product can overflow.
        subset_size as u128 * u128::from(Self::RATIO_DENOMINATOR)
            <= u128::from(self.switch_ratio) * index_size as u128
    }
}

#[cfg(test)]
mod tests {
    use super::DiskHybridPolicy;

    const POLICY: DiskHybridPolicy = DiskHybridPolicy {
        adhoc_above_k: 75,
        switch_ratio: 5_000,
    };

    #[test]
    fn starting_mode_depends_on_k_only() {
        for subset_size in [0, 1, 500_000, 1_000_000] {
            assert!(!POLICY.prefer_adhoc(1_000_000, subset_size, 75, true));
            assert!(POLICY.prefer_adhoc(1_000_000, subset_size, 76, true));
        }
    }

    #[test]
    fn mid_run_switches_at_the_ratio() {
        assert!(POLICY.prefer_adhoc(1_000_000, 500_000, 10, false));
        assert!(!POLICY.prefer_adhoc(1_000_000, 500_001, 10, false));
    }

    #[test]
    fn mid_run_ignores_k() {
        assert!(!POLICY.prefer_adhoc(1_000_000, 900_000, 1_000, false));
    }

    #[test]
    fn mid_run_does_not_overflow() {
        assert!(!POLICY.prefer_adhoc(usize::MAX, usize::MAX, 10, false));
        assert!(POLICY.prefer_adhoc(usize::MAX, usize::MAX / 2, 10, false));
    }
}
