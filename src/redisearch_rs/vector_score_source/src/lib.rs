/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! VecSim-backed [`top_k::ScoreSource`] and [`VectorTopKIterator`] for top-k hybrid queries.
//!
//! # Overview
//!
//! This crate provides the concrete [`VectorScoreSource`] implementation of
//! [`top_k::ScoreSource`] that drives [`TopKIterator`] against a VecSim index.

// Force-link the umbrella `redisearch_rs` crate so the `QueryError_*` (and other)
// Rust FFI symbols that `libredisearch_c_bundle.a` calls back into are retained in the
// lib unit-test binary, which links the C archive via the `unittest` feature.
#[cfg(test)]
extern crate redisearch_rs;
// Stub the C symbols (e.g. OpenSSL) that the linked archive references but these
// unit tests never exercise, so the binary links without pulling in those libs.
#[cfg(test)]
redis_mock::mock_or_stub_missing_redis_c_symbols!();

pub mod reducer;
pub mod score_batch;
pub mod source;
#[cfg(feature = "unittest")]
pub mod test_utils;

pub use reducer::{NewVectorTopK, new_vector_top_k};
use rqe_iterators::c2rust::CRQEIterator;
use rqe_iterators::profile_print::ProfilePrint;
pub use score_batch::VecSimScoreBatch;
pub use source::VectorScoreSource;

use std::{ffi::CStr, num::NonZeroUsize};

use ffi::{
    VecSearchMode, VecSearchMode_HYBRID_ADHOC_BF, VecSearchMode_HYBRID_BATCHES,
    VecSearchMode_HYBRID_BATCHES_TO_ADHOC_BF, VecSearchMode_STANDARD_KNN,
    VecSimSearchMode_ToString,
};
use redis_reply::MapBuilder;
use rqe_iterators::profile_print::ProfilePrintCtx;
use rqe_iterators::{ExpirationChecker, FieldExpirationChecker, RQEIterator};
use top_k::{Ascending, TopKIterator, TopKMetrics, TopKMode, TopKSourceProfile};

/// A [`TopKIterator`] parameterised over [`VectorScoreSource`].
///
/// Use [`new_vector_top_k_unfiltered`] or [`new_vector_top_k_filtered`]
/// to construct one; these constructors encode the mode-selection logic.
///
/// `E` is the [`ExpirationChecker`] strategy, defaulting to the production
/// [`FieldExpirationChecker`].
///
/// `I` is the filter child iterator type.
/// A pure-KNN iterator carries no child, so `I` is then an unused
/// phantom.
pub type VectorTopKIterator<'index, E = FieldExpirationChecker, I = CRQEIterator> =
    TopKIterator<'index, VectorScoreSource<'index, E>, I>;

/// Install a complete numeric predicate on a newly constructed vector iterator.
/// The regular child remains available for unsupported indexes and incomplete coverage.
///
/// # Safety
/// 1. The predicate covers the whole metric-free child under the spec read lock.
///    The iterator must be suspended before releasing that lock.
/// 2. No label in the locked index exceeds label_bound.
/// 3. Non-inline descriptors point into owner, including fieldCount initialized
///    field indices. The callback only reads the supplied slot under its tier guard.
pub unsafe fn set_slot_filter(
    it: &mut VectorTopKIterator<'_>,
    filter: ffi::VecSimFlatFilter,
    label_bound: usize,
    owner: Option<std::sync::Arc<dyn Send + Sync>>,
) -> bool {
    if !it.source().is_ram_hnsw() {
        // Explicit policies and fixed batch sizes keep the normal child path.
        if it.source().automatic_flat() {
            it.source_mut().membership = owner;
            // SAFETY: Conditions 1 and 3 pin both the index and callback.
            unsafe { it.source_mut().set_flat_filter(filter) };
            return true;
        }
        return false;
    }
    // SAFETY: Condition 3 pins the full field list and restricts reads to the locked slot.
    if unsafe { it.source().slot_mask(&filter, &[]) }.is_none() {
        return false;
    }
    it.source_mut().membership = owner;
    it.source_mut().hnsw_filter = Some((filter, label_bound));
    it.set_source_batch_filter(move |source, rows| {
        let mut labels = [0usize; u64::BITS as usize];
        if rows.len() > labels.len() {
            return None;
        }
        for (out, &(id, _)) in labels.iter_mut().zip(rows.iter()) {
            *out = usize::try_from(id).ok()?;
        }
        let (filter, _) = source.hnsw_filter.as_ref()?;
        // SAFETY: The source retains the immutable owner and callback from 3.
        let mut mask = unsafe { source.slot_mask(filter, &labels[..rows.len()]) }?;
        let mut kept = 0;
        while mask != 0 {
            rows[kept] = rows[mask.trailing_zeros() as usize];
            mask &= mask - 1;
            kept += 1;
        }
        Some(kept)
    });
    true
}

/// Lower distance score is better (vector L2/IP/Cosine).
const fn asc() -> Ascending {
    Ascending
}

/// Map a [`TopKMode`] and its mid-run switch count to the [`VecSearchMode`]
/// that names it in profile output.
///
/// [`TopKMode::AdhocBF`] covers both a pure ad-hoc run and a batches run that
/// switched to ad-hoc; `switches > 0` distinguishes the latter.
fn top_k_mode_to_vecsim(mode: TopKMode, switches: usize) -> VecSearchMode {
    match mode {
        TopKMode::Unfiltered => VecSearchMode_STANDARD_KNN,
        TopKMode::Batches | TopKMode::ForcedBatches => VecSearchMode_HYBRID_BATCHES,
        TopKMode::AdhocBF if switches > 0 => VecSearchMode_HYBRID_BATCHES_TO_ADHOC_BF,
        TopKMode::AdhocBF => VecSearchMode_HYBRID_ADHOC_BF,
    }
}

/// Construct a pure KNN [`VectorTopKIterator`] (no filter child).
///
/// Results are streamed directly from the VecSim batch without a heap,
/// using the [`TopKMode::Unfiltered`] path.
pub fn new_vector_top_k_unfiltered<'index, E: ExpirationChecker + 'index>(
    source: VectorScoreSource<'index, E>,
    k: NonZeroUsize,
) -> VectorTopKIterator<'index, E> {
    TopKIterator::new_with_mode(source, None, k, asc(), TopKMode::Unfiltered)
}

/// Construct a hybrid [`TopKIterator`] with a filter child, preserving the
/// child's concrete type `C`.
///
/// When the user pinned a policy via the `HYBRID_POLICY` query attribute
/// (reflected in [`VectorScoreSource::requested_search_mode`]), that policy is
/// honored. Otherwise the initial mode (Batches vs AdhocBF) is chosen via
/// [`VectorScoreSource::starts_in_adhoc`] using the child's estimated result count,
/// and the source may switch modes mid-execution via
/// [`BatchStrategy::SwitchToAdhoc`].
///
/// Pass a [`CRQEIterator`] for the production FFI path (yielding a
/// [`VectorTopKIterator`]); tests may pass any [`RQEIterator`].
///
/// Delegates mode selection to source.
///
/// When `can_trim_deep_results` is `true`, the pipeline needs no rich results,
/// so matches yield the child's yielded values with the vector score attached instead
/// of its deep-copied scoring subtree.
///
/// [`VectorScoreSource::requested_search_mode`]: source::VectorScoreSource::requested_search_mode
/// [`VectorScoreSource::starts_in_adhoc`]: source::VectorScoreSource::starts_in_adhoc
/// [`BatchStrategy::SwitchToAdhoc`]: top_k::BatchStrategy::SwitchToAdhoc
pub fn new_vector_top_k_filtered<'index, E, C>(
    source: VectorScoreSource<'index, E>,
    child: C,
    k: NonZeroUsize,
    can_trim_deep_results: bool,
) -> TopKIterator<'index, VectorScoreSource<'index, E>, C>
where
    E: ExpirationChecker + 'index,
    C: RQEIterator<'index> + 'index,
{
    // The user pinned a policy via HYBRID_POLICY: honor it verbatim. HYBRID_BATCHES
    // also suppresses the mid-run switch to adhoc — the C reader's
    // `reviewHybridSearchPolicy` returns false for it — which is exactly what
    // `ForcedBatches` (vs `Batches`) encodes. An unset policy falls back to the
    // cost heuristic, which can still switch to adhoc mid-run.
    let requested = source.requested_search_mode();
    let mode = if requested == VecSearchMode_HYBRID_ADHOC_BF {
        TopKMode::AdhocBF
    } else if requested == VecSearchMode_HYBRID_BATCHES {
        TopKMode::ForcedBatches
    } else {
        let child_est = child.num_estimated().min(source.index_size());
        if source.starts_in_adhoc(child_est, k.get()) {
            TopKMode::AdhocBF
        } else {
            TopKMode::Batches
        }
    };
    TopKIterator::new_with_mode(source, Some(child), k, asc(), mode)
        .with_trim_deep_results(can_trim_deep_results)
}

impl<E: ExpirationChecker> TopKSourceProfile for VectorScoreSource<'_, E> {
    fn print_profile(
        &self,
        mode: TopKMode,
        metrics: &TopKMetrics,
        map: &mut MapBuilder<'_>,
        ctx: &mut ProfilePrintCtx<'_>,
        child: Option<&dyn ProfilePrint>,
    ) {
        map.kv_simple_string(c"Type", c"VECTOR");
        ctx.print_optional_counters(map);

        if (self.used_flat_filter || self.used_slot_scan || self.fused_candidates > 0)
            && self.membership_fields() > 0
        {
            map.kv_long_long(c"VecSim AST fields", self.membership_fields() as i64);
        }
        if self.used_flat_filter {
            map.kv_simple_string(c"Vector search mode", c"FLAT-DENSE-NUMERIC");
            return;
        }

        if self.used_slot_scan {
            map.kv_long_long(c"VecSim numeric scans", 1);
        }
        if self.fused_candidates > 0 {
            map.kv_long_long(c"VecSim fused candidates", self.fused_candidates as i64);
        }
        let switches = metrics.strategy_switches;
        let mode_enum = top_k_mode_to_vecsim(mode, switches);
        // SAFETY: `mode_enum` is one of the four VecSearchMode values above, each
        // of which VecSimSearchMode_ToString maps to a non-null static C string.
        let mode_cstr: &CStr = unsafe { CStr::from_ptr(VecSimSearchMode_ToString(mode_enum)) };
        map.kv_simple_string(c"Vector search mode", mode_cstr);

        let is_batch_mode = matches!(mode, TopKMode::Batches | TopKMode::ForcedBatches)
            || (matches!(mode, TopKMode::AdhocBF) && switches > 0);
        if is_batch_mode {
            map.kv_long_long(c"Batches number", self.num_iterations as i64);
            if metrics.batch_filter_probes > 0 {
                let label = c"VecSim numeric probes";
                map.kv_long_long(label, metrics.batch_filter_probes as i64);
            }
            map.kv_long_long(c"Largest batch size", self.max_batch_size as i64);
            map.kv_long_long(
                c"Largest batch iteration (zero based)",
                self.max_batch_iteration as i64,
            );
        }

        // Render the filter subtree through the iterator's own (profile-wrapped)
        // child, so its reported read counts reflect what we actually read —
        // not a separate unprofiled handle.
        if let Some(child) = child {
            let mut child_map = map.kv_map(c"Child iterator");
            let mut child_ctx = ctx.child_ctx();
            child.print_profile(&mut child_map, &mut child_ctx);
        }
    }
}
