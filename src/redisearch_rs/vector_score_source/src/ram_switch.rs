/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Experimental starting policy and cost-based switch for RAM HNSW.

#[path = "ram_switch/calibration.rs"]
mod calibration;

use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    BruteForce,
    Batches,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FilterKind {
    Tag,
    Not,
    Intersect,
    Union,
}

pub(crate) struct RamAutoPolicy {
    pub(crate) start: Start,
    pub(crate) cost: Option<BatchCost>,
    pub(crate) estimated_matches: usize,
}

impl RamAutoPolicy {
    pub(crate) fn new(
        kind: FilterKind,
        n: usize,
        dim: usize,
        estimated_matches: usize,
        k: usize,
    ) -> Self {
        let start = calibration::initial(n, estimated_matches);
        let cost =
            (start == Start::Batches).then(|| BatchCost::new(kind, n, dim, estimated_matches, k));
        Self {
            start,
            cost,
            estimated_matches,
        }
    }
}

#[derive(Default)]
struct Observed {
    started: Option<Instant>,
    recent_candidates: usize,
    candidates: usize,
    accepted: usize,
    batches: usize,
    elapsed_ms: f64,
}

pub(crate) struct BatchCost {
    index_size: usize,
    estimated_fraction: f64,
    cardinality_is_exact: bool,
    log_bf_base: f64,
    bf_fraction_coefficient: f64,
    observed: Observed,
    pub(crate) last_estimate_ms: Option<(f64, f64)>,
}

impl BatchCost {
    fn new(kind: FilterKind, n: usize, dim: usize, estimated_matches: usize, k: usize) -> Self {
        let [intercept, size, dimensions, fraction, count] =
            calibration::brute_force_coefficients(kind);
        Self {
            index_size: n,
            estimated_fraction: estimated_matches as f64 / n as f64,
            cardinality_is_exact: kind == FilterKind::Tag,
            log_bf_base: intercept
                + size * (n as f64 / 1_000_000.0).ln()
                + dimensions * (dim as f64 / 128.0).ln()
                + count * (k as f64).ln(),
            bf_fraction_coefficient: fraction,
            observed: Observed::default(),
            last_estimate_ms: None,
        }
    }

    pub(crate) fn start_batch(&mut self) {
        self.observed.started = Some(Instant::now());
        self.observed.recent_candidates = 0;
    }

    pub(crate) fn set_candidate_count(&mut self, candidates: usize) {
        self.observed.recent_candidates = candidates;
    }

    pub(crate) fn finish_batch(&mut self, accepted: usize, remaining: usize) -> bool {
        let Some(start) = self.observed.started.take() else {
            return false;
        };
        self.observe(
            self.observed.recent_candidates,
            accepted,
            remaining,
            start.elapsed().as_secs_f64() * 1000.0,
        )
    }

    pub(crate) fn reset(&mut self) {
        self.observed = Observed::default();
        self.last_estimate_ms = None;
    }

    fn observe(&mut self, candidates: usize, accepted: usize, remaining: usize, ms: f64) -> bool {
        let observed = &mut self.observed;
        observed.candidates = observed.candidates.saturating_add(candidates);
        observed.accepted = observed.accepted.saturating_add(accepted);
        observed.batches += 1;
        observed.elapsed_ms += ms;
        let unreturned = self.index_size.saturating_sub(observed.candidates);
        if remaining == 0
            || unreturned == 0
            || candidates == 0
            || observed.batches < 2
            || (observed.candidates < 32 && observed.batches < 4)
        {
            return false;
        }

        // Prefer the more optimistic of recent and cumulative yield. Far filters can
        // become much denser as the vector search moves away from the query.
        let cumulative_rate = (observed.accepted as f64 + 1.0) / (observed.candidates as f64 + 2.0);
        let recent_rate = (accepted as f64 + 1.0) / (candidates as f64 + 2.0);
        let yield_rate = cumulative_rate.max(recent_rate);
        let candidates_needed = (remaining as f64 / yield_rate).min(unreturned as f64);
        let ms_per_candidate =
            (observed.elapsed_ms / observed.candidates as f64).min(ms / candidates as f64);
        let batch_ms = candidates_needed * ms_per_candidate;

        // The local pass rate is only a hint for Boolean filters. Discount their
        // upper-bound estimates cautiously and keep the exact tag posting count.
        let bf_fraction = if self.cardinality_is_exact {
            self.estimated_fraction
        } else {
            self.estimated_fraction
                .min((4.0 * yield_rate).max(self.estimated_fraction * 0.02))
        };
        let bf_ms =
            (self.log_bf_base + self.bf_fraction_coefficient * bf_fraction.max(0.001).ln()).exp();
        self.last_estimate_ms = Some((batch_ms, bf_ms));
        batch_ms > bf_ms * 1.35 + 0.10
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_expensive_batches_switch_after_enough_observations() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000_000, 128, 1_000, 10);
        assert!(!cost.observe(80, 0, 10, 6.0));
        assert!(cost.observe(160, 0, 10, 8.0));
        cost.reset();
        assert!(!cost.observe(160, 0, 10, 8.0));
    }

    #[test]
    fn recent_hits_raise_the_projected_yield() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000_000, 128, 100_000, 20);
        assert!(!cost.observe(80, 0, 20, 1.0));
        assert!(!cost.observe(160, 16, 4, 1.0));
        assert!(cost.last_estimate_ms.unwrap().0 < 1.0);
    }

    #[test]
    fn initial_tree_uses_the_planner_estimate() {
        let sparse = RamAutoPolicy::new(FilterKind::Tag, 1_000_000, 128, 10_000, 10);
        assert_eq!(sparse.start, Start::BruteForce);
        assert!(sparse.cost.is_none());
        let broad = RamAutoPolicy::new(FilterKind::Tag, 1_000_000, 128, 900_000, 10);
        assert_eq!(broad.start, Start::Batches);
        assert!(broad.cost.is_some());
    }

    #[test]
    fn enough_results_or_exhausted_candidates_skip_the_switch() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000, 128, 1_000, 10);
        assert!(!cost.observe(500, 0, 10, 5.0));
        assert!(!cost.observe(300, 10, 0, 7.0));
        assert!(!cost.observe(200, 0, 10, 9.0));
        assert!(cost.last_estimate_ms.is_none());
    }
}
