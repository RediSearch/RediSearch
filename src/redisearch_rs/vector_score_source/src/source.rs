/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`VectorScoreSource`] — [`ScoreSource`] implementation backed by VecSim.

use std::{
    borrow::Cow,
    ffi::c_void,
    num::NonZeroUsize,
    ptr::{self, NonNull},
};

use ffi::{
    QueryRequestLimits, RS_VecSimCheckMemory, RS_VecSimCheckMemoryEvery, RS_VecSimCheckTimeout,
    VecSearchMode, VecSearchMode_HYBRID_BATCHES, VecSimIndex, VecSimQueryParams,
};
use index_result::RSIndexResult;
use rlookup::{KeyHandleSlot, RLookupKey, RLookupKeyHandle};
use rqe_core::DocId;
use rqe_iterators::{ExpirationChecker, RQEIteratorError};
use top_k::{BatchStrategy, ScoreSource, ScoredResult};
use vecsim::{
    AdhocBfCtx, BatchIterator, IndexRef, QueryError, QueryReply, QueryVector, ReplyOrder,
    SharedLockGuard,
};

use crate::score_batch::VecSimScoreBatch;

/// Dispatch once per batch or exact scan so VecSim receives a concrete label test.
/// Use [`Option::as_deref`] at both call sites. Dispatching on the [`Box`] would
/// call its inner predicate through the vtable on every probe.
trait LabelPredicate: Fn(usize) -> bool + Send {
    /// Fetch the next batch and count each label tested, including rejected labels.
    ///
    /// # Safety
    /// 1. The predicate must satisfy [`BatchIterator::next_filtered`]'s callback contract.
    unsafe fn next_filtered_batch(
        &self,
        iter: &mut BatchIterator<'_, '_>,
        size: NonZeroUsize,
        probes: &mut usize,
    ) -> Result<Option<QueryReply>, QueryError> {
        // SAFETY: (1) covers the predicate. Only this synchronous callback borrows the counter.
        unsafe {
            iter.next_filtered(size, ReplyOrder::ById, |label| {
                *probes += 1;
                self(label)
            })
        }
    }

    /// Run one exact scan with this predicate across all eligible tiers.
    ///
    /// # Safety
    /// The caller must uphold conditions 1–4 of [`IndexRef::filtered_knn`] for
    /// the supplied arguments and this predicate.
    unsafe fn filtered_knn<'index>(
        &self,
        index: IndexRef<'index>,
        query: &QueryVector<'index>,
        k: usize,
        max_doc_id: DocId,
        stop_ctx: *mut c_void,
        after_batches: bool,
    ) -> Result<Option<QueryReply>, QueryError> {
        // SAFETY: (1–4) The caller covers the same index, query, stop context and
        // predicate passed unchanged to the synchronous scan.
        unsafe { index.filtered_knn(query, k, max_doc_id, stop_ctx, after_batches, self) }
    }
}

impl<F: Fn(usize) -> bool + Send> LabelPredicate for F {}

/// Adhoc-BF path selection and the scan-scoped state owned by each path.
///
/// State inside a variant is live only between
/// [`VectorScoreSource::begin_adhoc`] and [`VectorScoreSource::end_adhoc`].
enum AdhocPathState<'index> {
    /// RAM index: adhoc-BF uses the unsafe RAM distance lookup under
    /// tiered-index shared locks acquired once per scan.
    Ram {
        /// `Some` while the shared locks are held; cleared by `end_adhoc`.
        guard: Option<SharedLockGuard<'index>>,
    },
    /// Disk index: adhoc-BF uses a one-shot [`AdhocBfCtx`] created by
    /// `begin_adhoc` and freed by `end_adhoc`.
    Disk {
        /// `Some` between `begin_adhoc` and `end_adhoc`; `None` outside.
        ctx: Option<AdhocBfCtx<'index>>,
    },
}

/// A [`ScoreSource`] that drives top-k collection against a VecSim index.
///
/// Two adhoc-BF execution paths are supported:
///
/// - RAM uses the unsafe RAM distance lookup under shared locks
/// - Disk uses a preprocessed [`AdhocBfCtx`] per scan.
pub struct VectorScoreSource<'index, E: ExpirationChecker> {
    /// Non-owning reference to the VecSim index.
    ///
    /// `'index` reflects the [`VectorScoreSource::new`] safety contract: the C
    /// caller keeps the index alive for at least `'index`, which outlives this
    /// struct.
    index: IndexRef<'index>,
    /// Query vector reused by every query path.
    query_vector: QueryVector<'index>,
    query_params: VecSimQueryParams,
    k: usize,
    /// Request-owned timeout passed directly to VecSim.
    ///
    /// Its validity is guaranteed by [`VectorScoreSource::new`]. Keeping it as a raw-pointer
    /// wrapper avoids creating a Rust reference while C may atomically publish a timeout.
    timeout: NonNull<QueryRequestLimits>,
    /// Adhoc-BF path selection and scan-scoped state.
    adhoc_state: AdhocPathState<'index>,
    /// Whether the disk adhoc-BF scan should rescore its top-k with exact
    /// distances once collection finishes. Always `false` on the RAM path,
    /// whose scores are already exact. Immutable after construction.
    should_rerank: bool,

    /// Fixed batch size; `0` means compute dynamically per batch. Immutable
    /// after construction.
    fixed_batch_size: usize,
    /// Seed for [`child_num_estimated`](Self::child_num_estimated); restored
    /// on rewind. Immutable after construction.
    initial_child_num_estimated: usize,

    /// Batch iterator, lazily created on the first `next_batch` call. Reset
    /// on rewind.
    ///
    /// Both lifetime slots are `'index`: the iterator borrows the index and may read the
    /// request-owned timeout referenced by [`VecSimQueryParams::stopCtx`]. The
    /// [`VectorScoreSource::new`] contract guarantees that both outlive this iterator.
    batch_iter: Option<BatchIterator<'index, 'index>>,
    /// Optional complete membership predicate, dropped before the specification unlocks.
    label_predicate: Option<Box<dyn LabelPredicate>>,
    /// Predicate invocations across batches. A migrating label can be tested in both tiers.
    pub(crate) predicate_probes: usize,
    /// Exact scans started, including stopped scans and excluding unsupported requests.
    pub(crate) predicate_scans: usize,
    /// Number of batches consumed over the whole evaluation.
    pub num_iterations: usize,
    /// Largest batch size used over the whole evaluation; only ever grows. Read
    /// by the profile printer.
    pub max_batch_size: usize,
    /// Zero-based iteration index at which the current
    /// [`max_batch_size`](Self::max_batch_size) was reached.
    /// Read by the profile printer.
    pub max_batch_iteration: usize,
    /// Rolling estimate of how many child docs pass the filter; seeded from
    /// [`initial_child_num_estimated`](Self::initial_child_num_estimated) and
    /// refined after raw candidate batches. Reset on rewind.
    child_num_estimated: usize,
    /// `k - heap_count`, updated by `batch_strategy`. Reset on rewind.
    k_remaining: usize,

    /// Field-expiration filter for the vector field, consulted at yield time
    /// via [`ScoreSource::is_expired`]. Use [`NoOpChecker`](rqe_iterators::NoOpChecker) to disable.
    expiration: E,
    /// `true` once the unfiltered top-k query has succeeded; subsequent calls
    /// short-circuit to `Ok(None)` so the source honors the single-shot
    /// contract without re-issuing the HNSW query (which would also re-poll
    /// the timeout context and could spuriously fail). A timed-out query
    /// leaves this clear so a retry re-issues it. Reset by `rewind`.
    unfiltered_consumed: bool,
    /// Highest doc id a candidate may have to take a heap slot. Set by
    /// [`with_max_doc_id`](Self::with_max_doc_id).
    max_doc_id: DocId,

    /// Score key for this iterator's yielded value. The yielded values loader writes
    /// through the address returned by [`key_mut_ref`](Self::key_mut_ref). Boxed so
    /// that address stays stable across iterator moves (e.g. the rebox performed
    /// during `FT.PROFILE`), keeping the key handle valid. Holds a null pointer
    /// until the loader sets it.
    own_key: Box<*mut RLookupKey<'index>>,
    /// Back-reference to the handle that points to [`own_key`](Self::own_key),
    /// so dropping this source, or replacing the handle, marks the key slot
    /// dead. Empty until [`set_handle`](Self::set_handle) installs one.
    key_handle: KeyHandleSlot<'index>,
}

// SAFETY: VectorScoreSource is used from a single thread (the query execution
// thread). The `index`, `timeout`, `own_key` and `key_handle` pointers are non-owning; the
// constructor contract requires the first two to outlive the source, and the caller keeps the
// key pointers valid for as long. The query vector is owned or immutably borrowed for the
// source's lifetime.
unsafe impl<E: ExpirationChecker + Send> Send for VectorScoreSource<'_, E> {}

impl<'index, E: ExpirationChecker> VectorScoreSource<'index, E> {
    /// Install a document predicate on a newly constructed hybrid iterator.
    ///
    /// # Safety
    /// 1. The predicate covers the entire child, which has no yielded values
    ///    or scoring records to preserve.
    /// 2. Keep the spec read lock from binding through the last possible probe.
    ///    Suspend before unlocking if the iterator may be used again. Dropping
    ///    an unused plan after unlock must not access the borrowed data. The
    ///    predicate may only read data protected by the lock and must not
    ///    unwind, reenter VecSim or touch the stop context.
    pub unsafe fn set_label_predicate(
        &mut self,
        predicate: impl Fn(usize) -> bool + Send + 'static,
    ) {
        if self.index.supports_label_filter() {
            self.label_predicate = Some(Box::new(predicate));
        }
    }

    /// Create a new `VectorScoreSource`.
    ///
    /// `timeout` points to request-owned state that is consulted dynamically, so a cursor may
    /// select a different timeout source between uses of the returned source. Standalone users
    /// that do not have a query request must supply an UNARMED timeout.
    ///
    /// # Safety
    ///
    /// 1. `index` must remain valid for `'index`, which outlives the returned
    ///    `VectorScoreSource<'index>`.
    /// 2. `query_vector` must satisfy the requirements of [`QueryVector::new`] for `index`.
    /// 3. `timeout` must remain valid for the returned source's lifetime. Its active source may
    ///    change only while no operation on the returned source is running. Operations on one
    ///    source must remain serialized because clock checks mutate the request-owned counter;
    ///    only the C atomic blocked-client marker and the memory stop flag may be changed
    ///    concurrently.
    #[expect(clippy::too_many_arguments)]
    pub unsafe fn new(
        index: NonNull<VecSimIndex>,
        query_vector: impl Into<Cow<'index, [u8]>>,
        query_params: VecSimQueryParams,
        k: usize,
        timeout: NonNull<QueryRequestLimits>,
        child_num_estimated: usize,
        fixed_batch_size: usize,
        expiration: E,
    ) -> Self {
        // SAFETY: caller-upheld: `index` is valid for the struct's lifetime.
        let index = unsafe { IndexRef::from_raw(index) };
        // SAFETY: 2 guarantees the input length and layout.
        let query_vector = unsafe { QueryVector::new(index, query_vector) };
        let is_disk = index.is_disk();
        let should_rerank = index.disk_rerank(&query_params) == Some(true);
        let adhoc_state = if is_disk {
            AdhocPathState::Disk { ctx: None }
        } else {
            AdhocPathState::Ram { guard: None }
        };
        // `child_num_estimated` is the child's `NumEstimated`, an upper bound
        // that can exceed the index size. Clamp it.
        let child_num_estimated = child_num_estimated.min(index.size());
        Self {
            index,
            query_vector,
            query_params,
            k,
            timeout,
            adhoc_state,
            should_rerank,
            batch_iter: None,
            label_predicate: None,
            predicate_probes: 0,
            predicate_scans: 0,
            fixed_batch_size,
            num_iterations: 0,
            max_batch_size: 0,
            max_batch_iteration: 0,
            child_num_estimated,
            initial_child_num_estimated: child_num_estimated,
            k_remaining: k,
            expiration,
            unfiltered_consumed: false,
            max_doc_id: DocId::MAX,
            own_key: Box::new(ptr::null_mut()),
            key_handle: KeyHandleSlot::new(),
        }
    }

    /// Reject candidates above `max_doc_id`, so documents added after the
    /// caller's view of the index cannot take one of the k places.
    pub fn with_max_doc_id(mut self, max_doc_id: DocId) -> Self {
        self.max_doc_id = max_doc_id;
        self
    }

    /// Return the slot holding this source's vector-score [`RLookupKey`],
    /// initially null. Its address survives moves of the source.
    pub fn key_mut_ref(&mut self) -> &mut *mut RLookupKey<'index> {
        &mut self.own_key
    }

    /// Attach the [`RLookupKeyHandle`] tracking the
    /// [`key_mut_ref`](Self::key_mut_ref) slot, invalidating any different
    /// previously attached handle. [`None`] detaches it.
    ///
    /// # Safety
    ///
    /// 1. `key_handle` is [`None`], or points to an initialized [`RLookupKeyHandle`]
    ///    that remains alive until this source is dropped or the handle is
    ///    replaced.
    /// 2. The `is_valid` field of the previously attached handle, if it differs
    ///    from `key_handle`, must be writable exclusively during this call.
    /// 3. The `is_valid` field of `key_handle` must be writable exclusively whenever
    ///    this source invalidates it: when the source is dropped or the handle
    ///    is replaced.
    pub unsafe fn set_handle(&mut self, key_handle: Option<NonNull<RLookupKeyHandle<'index>>>) {
        // SAFETY: (1), (2) and (3) are [`KeyHandleSlot::set`]'s (1), (2) and (3) for
        // the slot this source owns.
        unsafe { self.key_handle.set(key_handle) };
    }

    /// Return the request-owned timeout as the opaque context expected by VecSim.
    fn stop_ctx_ptr(&self) -> *mut c_void {
        self.timeout.as_ptr().cast()
    }

    /// Return the number of vectors currently in the index.
    pub fn index_size(&self) -> usize {
        self.index.size()
    }

    /// Whether a query starts in adhoc-BF, given the filter-subset size and k.
    ///
    /// The index's heuristic decides. It is told the batch the query would
    /// start with.
    pub fn starts_in_adhoc(&self, subset_size: usize, k: usize) -> bool {
        let next_batch_size = self.expected_batch_size(k, subset_size);
        self.index
            .prefer_adhoc_over_batch(subset_size, k, true, next_batch_size, 0)
    }

    /// Whether a query running in batches switches to adhoc-BF after a batch
    /// that left `heap_count` of the `k` results collected.
    ///
    /// Call it once `batch_strategy` has brought
    /// [`k_remaining`](Self::k_remaining) and
    /// [`child_num_estimated`](Self::child_num_estimated) up to date with that
    /// batch: the index's heuristic judges the batch they call for next.
    fn switches_to_adhoc(&self, heap_count: usize, k: usize) -> bool {
        let next_batch_size = self.expected_batch_size(self.k_remaining, self.child_num_estimated);
        self.index.prefer_adhoc_over_batch(
            self.child_num_estimated,
            k,
            false,
            next_batch_size,
            heap_count,
        )
    }

    /// The hybrid search policy the user pinned explicitly via the
    /// `HYBRID_POLICY` query attribute, or [`VecSearchMode_EMPTY_MODE`] when no
    /// policy was given and the mode is left to the cost heuristic.
    ///
    /// [`VecSearchMode_EMPTY_MODE`]: ffi::VecSearchMode_EMPTY_MODE
    pub fn requested_search_mode(&self) -> VecSearchMode {
        self.query_params.searchMode
    }

    /// Only tiered HNSW and FLAT accept a label predicate. HNSW fills batches
    /// with matches from both tiers, while standalone FLAT filters a raw batch.
    fn filters_during_traversal(&self) -> bool {
        self.label_predicate.is_some() && !self.index.is_flat()
    }

    /// Returns the size to request for the next batch, capped at the index
    /// size and never below 1.
    fn compute_next_batch_size(&self) -> NonZeroUsize {
        let requested = if self.fixed_batch_size != 0 {
            self.fixed_batch_size
        } else if self.filters_during_traversal() {
            // VecSim already searches for matches. Inflating this by selectivity
            // would also raise HNSW's ef to the inflated request size.
            self.k_remaining
        } else {
            self.expected_batch_size(self.k_remaining, self.child_num_estimated)
        };
        // An index cannot return more than it holds, and a backend may reserve
        // result memory for the full requested size up front. The floor keeps
        // the size non-zero for an empty index.
        NonZeroUsize::new(requested.min(self.index_size())).unwrap_or(NonZeroUsize::MIN)
    }

    /// Raw candidates expected to produce `k_remaining` matches. Used by
    /// the planner and by batches whose candidates still need filtering.
    ///
    /// It follows from the filter alone: neither a pinned `BATCH_SIZE` nor the
    /// index size bounds it.
    fn expected_batch_size(&self, k_remaining: usize, child_est: usize) -> usize {
        // `max(1)` guards the divide; `k_remaining` can reach MAX_KNN_K, so form
        // the ratio in floating point first to keep the product from overflowing
        // `usize` before the divide brings it back down.
        let child_est = child_est.max(1);
        let estimate = k_remaining as f64 * (self.index_size() as f64 / child_est as f64);
        // Saturating cast clamps an oversized estimate into `usize`.
        (estimate as usize).saturating_add(1)
    }
}

impl<'index, E: ExpirationChecker> ScoreSource for VectorScoreSource<'index, E> {
    type Batch = VecSimScoreBatch;
    fn all_results_unfiltered_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
        // Single-shot top-k query for the unfiltered path; called exactly once
        // per evaluation by `prepare_unfiltered_direct`.
        if self.unfiltered_consumed {
            return Ok(None);
        }
        self.query_params.stopCtx = self.stop_ctx_ptr();
        let reply = self
            .index
            .top_k_query(
                &self.query_vector,
                self.k,
                &mut self.query_params,
                ReplyOrder::ByScore,
            )
            .map_err(|QueryError::Stopped| RQEIteratorError::Stopped)?;
        // Mark consumed only after the query succeeds: a timeout above propagates
        // with the flag still clear, so a retry re-issues the query instead of
        // taking the fast path and returning EOF.
        self.unfiltered_consumed = true;
        Ok(reply
            .and_then(|r| r.into_results())
            .map(VecSimScoreBatch::new))
    }

    fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
        // The stop context is propagated via self.query_params.stopCtx. VecSim checks it
        // internally and returns VecSim_QueryReply_Stopped from Next/New.

        let further_batch = self.batch_iter.is_some();
        // Lazily create the batch iterator on first call.
        if self.batch_iter.is_none() {
            if self.initial_child_num_estimated == 0 {
                return Ok(None);
            }
            // Pass the stop context via query params so VecSim handles it.
            self.query_params.stopCtx = self.stop_ctx_ptr();
            // Raw pointer rather than `&mut self.query_params`: the iterator is
            // stored back into `self`, so a `'params` borrow of our own field
            // would be self-referential. `batch_iterator_unchecked` lets us pick
            // `'params = 'index` instead.
            let params: *mut VecSimQueryParams = &mut self.query_params;
            // SAFETY:
            // - `params` points to `self.query_params`, valid for this call.
            // - The returned iterator's `'params` is unified with `'index`. The constructor
            //   contract guarantees that the request-owned timeout referenced by `stopCtx`
            //   outlives the iterator despite the widened `'index`.
            self.batch_iter = unsafe {
                self.index
                    .batch_iterator_unchecked(&self.query_vector, params)
            };
            if self.batch_iter.is_none() {
                return Ok(None);
            }
            // Seed the largest-batch tracker. A user-pinned size is constant, so
            // it is also the maximum; a dynamic size starts at 0 and grows below.
            // Raise only, so a scan restarted mid-evaluation cannot lower it.
            self.max_batch_size = self.max_batch_size.max(self.fixed_batch_size);
        }

        if !self
            .batch_iter
            .as_ref()
            .expect("just initialised above")
            .has_next()
        {
            return Ok(None);
        }

        // A further batch of this scan is more VecSim work, and what the batch iterator retains
        // across batches can reach the index size under a weak filter.
        // SAFETY: the constructor contract keeps the request timeout valid; the callee reads its
        // flags, may request a stop atomically, and does not retain the pointer.
        if further_batch && unsafe { RS_VecSimCheckMemory(self.timeout.as_ptr()) } != 0 {
            return Err(RQEIteratorError::Stopped);
        }

        let batch_size = self.compute_next_batch_size();
        self.num_iterations += 1;

        // Track the largest dynamically-computed batch and the (zero-based)
        // iteration that produced it. A user-pinned size never varies, so the
        // maximum stays at the seed above and the iteration index stays at 0.
        if self.fixed_batch_size == 0 && batch_size.get() > self.max_batch_size {
            self.max_batch_size = batch_size.get();
            self.max_batch_iteration = self.num_iterations - 1;
        }

        let batch_iter = self.batch_iter.as_mut().expect("just initialised above");
        let reply = if let Some(predicate) = self.label_predicate.as_deref() {
            // SAFETY: (1) set_label_predicate requires a read-only, non-reentrant
            // predicate that cannot unwind or access the stop context.
            unsafe {
                predicate.next_filtered_batch(batch_iter, batch_size, &mut self.predicate_probes)
            }
        } else {
            batch_iter.next(batch_size, ReplyOrder::ById)
        }
        .map_err(|QueryError::Stopped| RQEIteratorError::Stopped)?;
        Ok(reply
            .and_then(|r| r.into_results())
            .map(VecSimScoreBatch::new))
    }

    fn accept_candidate(&mut self, doc_id: DocId, _score: f64) -> Result<bool, RQEIteratorError> {
        Ok(doc_id <= self.max_doc_id)
    }

    fn lookup_score(&mut self, doc_id: DocId) -> Option<f64> {
        match &self.adhoc_state {
            AdhocPathState::Ram { guard: Some(g) } => g.get_distance_from(doc_id),
            AdhocPathState::Ram { guard: None } => None,
            AdhocPathState::Disk { ctx: Some(ctx) } => ctx.get_distance_from(doc_id),
            AdhocPathState::Disk { ctx: None } => None,
        }
    }

    fn is_expired(&self, result: &RSIndexResult) -> bool {
        self.expiration.has_expiration() && self.expiration.is_expired(result)
    }

    fn begin_adhoc(&mut self) {
        // Release the batch iterator before acquiring adhoc resources: it and the
        // adhoc locks contend for the same index lock, which cannot be held twice.
        self.batch_iter = None;
        match &mut self.adhoc_state {
            AdhocPathState::Ram { guard } => {
                debug_assert!(
                    guard.is_none(),
                    "begin_adhoc called twice without end_adhoc"
                );
                // SAFETY: discharges `acquire_shared_locks`' conditions for the
                // guard's lifetime, which `begin_adhoc`/`end_adhoc` bound. The
                // blob is either immutably borrowed or owned in a heap allocation,
                // and we neither replace nor mutate it while the guard is held.
                *guard = Some(unsafe { self.index.acquire_shared_locks(&self.query_vector) });
            }
            AdhocPathState::Disk { ctx } => {
                debug_assert!(ctx.is_none(), "begin_adhoc called twice without end_adhoc");
                let new_ctx = self.index.adhoc_bf_ctx(&self.query_vector);
                debug_assert!(
                    new_ctx.is_some(),
                    "VecSimIndex_AdhocBfCtx_New returned null on disk path"
                );
                if new_ctx.is_none() {
                    // Invariant broken in a release build: without a context every
                    // `lookup_score` returns `None`, so the scan silently yields no
                    // results. Log once per scan so the failure is diagnosable.
                    tracing::error!(
                        "VecSimIndex_AdhocBfCtx_New returned null on disk path; adhoc scan will yield no results"
                    );
                }
                *ctx = new_ctx;
            }
        }
    }

    fn end_adhoc(&mut self) {
        match &mut self.adhoc_state {
            AdhocPathState::Ram { guard } => {
                // Drop the guard, which releases the locks via `SharedLockGuard::Drop`.
                *guard = None;
            }
            AdhocPathState::Disk { ctx } => {
                // Drop the context, which frees it via `AdhocBfCtx::Drop`.
                *ctx = None;
            }
        }
    }

    fn should_rerank(&self) -> bool {
        self.should_rerank
    }

    /// Replace the adhoc-BF top-k scores with exact distances.
    ///
    /// The disk adhoc-BF scan scores each candidate from SQ8-quantized data,
    /// which is fast but approximate. This second pass fetches the exact
    /// full-precision distance for each retained document and overwrites its
    /// score, so the final ordering and the reported `$score` reflect exact
    /// distances rather than the quantized estimates.
    ///
    /// A document deleted between the scan and this pass has no exact distance
    /// (VecSim reports `NaN`); its approximate score is kept unchanged.
    fn rerank(&mut self, results: &mut [ScoredResult]) {
        // `should_rerank` is only set on the disk path, so the context is the
        // one created by `begin_adhoc` and not yet freed by `end_adhoc`.
        let AdhocPathState::Disk { ctx: Some(ctx) } = &self.adhoc_state else {
            return;
        };

        let labels: Vec<usize> = results.iter().map(|r| r.doc_id as usize).collect();
        // Seed with NaN so any entry VecSim leaves untouched keeps its
        // approximate score below rather than reading uninitialized memory.
        let mut exact = vec![f64::NAN; results.len()];
        ctx.get_exact_distances(&labels, &mut exact);

        for (result, &distance) in results.iter_mut().zip(exact.iter()) {
            if !distance.is_nan() {
                result.score = distance;
            }
        }
    }

    fn num_estimated(&self) -> usize {
        self.k.min(self.index_size())
    }

    fn finish_collection(&mut self) {
        // A cursor can retain the buffered results between commands. VecSim's traversal and
        // its index locks are no longer needed once collection is complete.
        self.batch_iter = None;
    }

    /// Restarts the scan from the beginning. The profile counters are
    /// evaluation-scoped and left untouched: this also runs when the iterator
    /// discards a partially collected scan, whose profile still has to report
    /// the batches that scan consumed.
    fn rewind(&mut self) {
        self.batch_iter = None;
        self.k_remaining = self.k;
        self.child_num_estimated = self.initial_child_num_estimated;
        self.unfiltered_consumed = false;
    }

    fn build_result<'r>(&self, doc_id: DocId, score: f64) -> RSIndexResult<'r>
    where
        Self: 'r,
    {
        let mut result = RSIndexResult::build_metric(score).doc_id(doc_id).build();
        if !(*self.own_key).is_null() {
            // SAFETY: when non-null, `own_key` points to a live `RLookupKey` that the query
            // set up before reading any results and keeps alive for at least `'r`. The cast
            // is valid because `RLookupKey<'idx>` starts with a `#[repr(C)]` `ffi::RLookupKey`.
            let key: &'r ffi::RLookupKey = unsafe { &*(*self.own_key as *const ffi::RLookupKey) };
            result.yielded_values.push_with_key(key, score);
        }
        result
    }

    fn attach_yielded_score<'r>(&self, result: &mut RSIndexResult<'r>, score: f64)
    where
        Self: 'r,
    {
        if (*self.own_key).is_null() {
            return;
        }
        // SAFETY: `own_key` is set by `getYieldedValuesLoaderRP` in pipeline_construction.c
        // before any reads occur, and the key lives in the query's RLookup structure for
        // at least `'index` (the query lifetime).
        let key: &'r ffi::RLookupKey = unsafe { &*(*self.own_key as *const ffi::RLookupKey) };

        // The child reuses one storage slot across yields, so an entry from a
        // previous yield may already exist for our key. Update in place when
        // present; push otherwise. Any non-matching yielded values from the child's
        // own subtree are left untouched.
        if let Some(entry) = result.yielded_values.find_by_key_mut(key) {
            entry.set_value(score);
        } else {
            result.yielded_values.push_with_key(key, score);
        }
    }

    fn yields_child_record(&self) -> bool {
        // A hybrid query scores relevance from the child's term records, so the
        // child's result is what must reach the scorer; the vector distance
        // rides along as a yielded value.
        true
    }

    fn iterator_type(&self) -> rqe_iterators::IteratorType {
        // TODO: MOD-14206: Rename.
        rqe_iterators::IteratorType::Hybrid
    }

    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        // SAFETY: the constructor contract keeps the request timeout valid while the source and
        // retained VecSim work can use it. The callee may update the clock counter but does not
        // retain the pointer.
        let timeout = unsafe { RS_VecSimCheckTimeout(self.timeout.as_ptr()) };
        if timeout != 0 {
            return Err(RQEIteratorError::Stopped);
        }
        Ok(())
    }

    fn check_memory(&mut self) -> Result<(), RQEIteratorError> {
        // SAFETY: the constructor contract keeps the request timeout valid; the callee reads its
        // flags, updates its relaxed atomic call counter, may request a stop atomically, and does
        // not retain the pointer.
        let stop = unsafe { RS_VecSimCheckMemoryEvery(self.timeout.as_ptr()) };
        if stop != 0 {
            return Err(RQEIteratorError::Stopped);
        }
        Ok(())
    }

    fn check_memory_now(&mut self) -> Result<(), RQEIteratorError> {
        // SAFETY: as in `check_memory`; this variant has no counter.
        if unsafe { RS_VecSimCheckMemory(self.timeout.as_ptr()) } != 0 {
            return Err(RQEIteratorError::Stopped);
        }
        Ok(())
    }

    fn batch_strategy(&mut self, heap_count: usize, k: usize) -> BatchStrategy {
        // Results still needed at the start of this batch.
        let n_res_left = self.k_remaining;
        // Persist for next call of `batch_strategy`: how many results will still be needed after this batch.
        self.k_remaining = k.saturating_sub(heap_count);
        if heap_count >= k {
            return BatchStrategy::Stop;
        }

        // A filtered HNSW reply says nothing about the rejected nodes visited.
        // Keep AUTO's initial choice and let next_batch detect exhaustion instead
        // of treating a short batch as a reason to rescan the index.
        if self.filters_during_traversal()
            || (self.requested_search_mode() == VecSearchMode_HYBRID_BATCHES
                && self.fixed_batch_size != 0)
        {
            return BatchStrategy::Continue;
        }

        // Refine `child_num_estimated` from actual batch hit rate so subsequent heuristic
        // calls reflect observed selectivity rather than the initial guess. This runs in
        // forced-batches mode too: the C reader's `reviewHybridSearchPolicy` updates the
        // estimate even when it declines to switch, which is what makes a zero-hit batch
        // shrink the estimate and so grow (double) the next computed batch size.
        // n_res_left > 0 is guaranteed: heap_count < k (checked above) and k_remaining >= 1.
        let new_results_cur_batch = heap_count.saturating_sub(k.saturating_sub(n_res_left));
        self.child_num_estimated = refine_child_estimated(
            self.child_num_estimated,
            new_results_cur_batch,
            n_res_left,
            self.index_size(),
        );
        if self.requested_search_mode() == VecSearchMode_HYBRID_BATCHES {
            return BatchStrategy::Continue;
        }

        if self.switches_to_adhoc(heap_count, k) {
            BatchStrategy::SwitchToAdhoc
        } else {
            BatchStrategy::Continue
        }
    }
    fn can_collect_after_lock_release(&self) -> bool {
        // `release_index_handles` dropped the batch iterator, which the next
        // collection rebuilds lazily; the VecSim index itself lives as long
        // as the index spec, and the query vector is owned by the query.
        true
    }

    fn try_filtered_top_k(
        &mut self,
        mode: top_k::TopKMode,
    ) -> Result<Option<Self::Batch>, RQEIteratorError> {
        let Some(predicate) = self.label_predicate.as_deref() else {
            return Ok(None);
        };
        // A caller already in an ad-hoc scope owns the tier guards. Never
        // reacquire them recursively or disturb that caller's active scope.
        if !matches!(&self.adhoc_state, AdhocPathState::Ram { guard: None }) {
            return Ok(None);
        }
        // Preserve forced batches and the planner's HNSW traversal decision.
        // FLAT AUTO can reject labels before computing any distances.
        if mode != top_k::TopKMode::AdhocBF
            && !(mode == top_k::TopKMode::Batches
                && self.fixed_batch_size == 0
                && self.index.is_flat())
        {
            return Ok(None);
        }
        // An AUTO switch can leave a tier guard in the batch iterator. Drop it
        // before the exact scan acquires all guards in ad-hoc order.
        let after_batches = self.batch_iter.take().is_some();
        let stop_ctx = self.stop_ctx_ptr();
        // SAFETY: (1) The caller holds the spec lock and the iterator above
        // released any tier guards. (2, 3) The constructor pins this index's
        // query and request stop context. (4) The installer forbids reentrancy,
        // unwinding and stop-context access during the synchronous predicate.
        let reply = unsafe {
            predicate.filtered_knn(
                self.index,
                &self.query_vector,
                self.k,
                self.max_doc_id,
                stop_ctx,
                after_batches,
            )
        };
        // A stopped scan entered VecSim's exact path. Only a declined scan
        // leaves the original strategy in effect.
        if !matches!(&reply, Ok(None)) {
            self.predicate_scans += 1;
        }
        Ok(reply
            .map_err(|QueryError::Stopped| RQEIteratorError::Stopped)?
            .and_then(|r| r.into_results())
            .map(VecSimScoreBatch::new))
    }

    fn batch_is_filtered(&self) -> bool {
        self.label_predicate.is_some()
    }

    fn release_index_handles(&mut self) {
        self.label_predicate = None;
        // The batch iterator is the one thing here that outlives its guarantee:
        // it stores a raw VecSim index pointer and dereferences it on `next`
        // *and* on `Drop`, so carrying it across a lock release makes even
        // discarding the suspended top-k a use-after-free if the index went
        // away. Dropping it costs nothing at this point — a suspend can only
        // happen with collection finished or not yet started, so there is no
        // batch sequence left to continue, and `rewind` would clear it anyway.
        self.batch_iter = None;

        // The adhoc paths hold index state too — tiered-index shared locks, or a
        // one-shot disk context — but only between `begin_adhoc` and
        // `end_adhoc`, both of which run inside a single collection call. If one
        // is live here, collection did not finish and the caller suspended from
        // a state that should not exist.
        debug_assert!(
            match &self.adhoc_state {
                AdhocPathState::Ram { guard } => guard.is_none(),
                AdhocPathState::Disk { ctx } => ctx.is_none(),
            },
            "adhoc index state is live at a suspend boundary: collection left it \
             un-ended",
        );
    }
}

/// Smoothed update of the child-results estimate, averaging the previous
/// estimate with the one implied by this batch's hit rate. Capped at `old_est`,
/// so the estimate never increases across batches.
fn refine_child_estimated(
    old_est: usize,
    new_results_cur_batch: usize,
    n_res_left: usize,
    index_size: usize,
) -> usize {
    let cur_ratio = new_results_cur_batch as f64 / n_res_left as f64;
    let cur_child_est = (cur_ratio * index_size as f64) as usize;
    ((old_est + cur_child_est) / 2).min(old_est)
}

#[cfg(test)]
mod tests {
    use rqe_iterators::NoOpChecker;
    use top_k::ScoreSource;

    use ffi::QueryRequestLimits;

    use super::refine_child_estimated;
    use crate::{
        VectorScoreSource,
        test_utils::{TestIndex, uniform_blob},
    };

    #[test]
    fn never_increases_above_previous() {
        assert_eq!(refine_child_estimated(10, 5, 10, 100), 10);
    }

    #[test]
    fn zero_hit_batch_halves() {
        assert_eq!(refine_child_estimated(80, 0, 10, 1_000), 40);
    }

    #[test]
    fn high_hit_batch_clamped_at_previous() {
        assert_eq!(refine_child_estimated(500, 10, 10, 1_000), 500);
    }

    #[test]
    fn cannot_recover_from_zero() {
        assert_eq!(refine_child_estimated(0, 1, 10, 1_000), 0);
    }

    /// A dim-1 FLAT source over `n` docs; `0.0` query blob, no pinned policy.
    fn flat_source(
        index: &TestIndex,
        k: usize,
        child_est: usize,
    ) -> VectorScoreSource<'_, NoOpChecker> {
        index.source(uniform_blob(0.0, 1), 0, k, child_est)
    }

    /// Entering adhoc must release the batch iterator before acquiring the adhoc
    /// index locks: on a tiered index the two contend for the same lock, which
    /// cannot be held twice. Asserted here on a FLAT index, where the invariant
    /// holds backend-independently and is observable without provoking a deadlock.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn begin_adhoc_releases_batch_iterator() {
        let index = TestIndex::flat(3, 1);
        let mut source = flat_source(&index, 3, 3);

        // Consume one batch so the iterator is lazily created and held.
        source.next_batch().unwrap();
        assert!(source.batch_iter.is_some(), "batch iterator should be live");

        source.begin_adhoc();
        assert!(
            source.batch_iter.is_none(),
            "begin_adhoc must drop the batch iterator before taking adhoc locks"
        );
        source.end_adhoc();
    }

    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn filtered_collection_releases_batch_iterator_before_yielding() {
        use std::num::NonZeroUsize;

        use rqe_iterators::{IdList, RQEIterator};
        use top_k::{Ascending, TopKIterator, TopKMode};

        let index = TestIndex::flat(20, 1);
        let mut source = flat_source(&index, 3, 20);
        source.fixed_batch_size = 2;
        source.query_params.searchMode = ffi::VecSearchMode_HYBRID_BATCHES;
        let child = IdList::<true>::new((1..=20).collect::<Vec<_>>());
        let mut iterator = TopKIterator::new_with_mode(
            source,
            Some(child),
            NonZeroUsize::new(3).unwrap(),
            Ascending,
            TopKMode::ForcedBatches,
        );

        // The first read collects through multiple VecSim batches, then serves buffered rows.
        assert_eq!(iterator.read().unwrap().unwrap().doc_id, 1);
        assert_eq!(iterator.source().num_iterations, 2);
        assert!(iterator.source().batch_iter.is_none());
        assert!(!iterator.at_eof());
        assert_eq!(iterator.read().unwrap().unwrap().doc_id, 2);
        assert_eq!(iterator.read().unwrap().unwrap().doc_id, 3);
        assert!(iterator.read().unwrap().is_none());
        assert_eq!(iterator.source().num_iterations, 2);

        // A later rewind must still start a fresh scan and release its iterator at completion.
        iterator.rewind();
        assert_eq!(iterator.read().unwrap().unwrap().doc_id, 1);
        assert!(iterator.source().batch_iter.is_none());
    }

    /// A suspended top-k must not keep the batch iterator: it dereferences its
    /// index on drop, and the index may be gone by then. A later collection
    /// rebuilds it lazily.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn release_index_handles_drops_batch_iterator() {
        let index = TestIndex::flat(3, 1);
        let mut source = flat_source(&index, 3, 3);

        source.next_batch().unwrap();
        assert!(source.batch_iter.is_some(), "batch iterator should be live");

        source.release_index_handles();
        assert!(
            source.batch_iter.is_none(),
            "release_index_handles must drop the batch iterator"
        );

        source.rewind();
        let batch = source.next_batch().unwrap();
        assert!(batch.is_some(), "a new collection rebuilds the iterator");
        assert!(source.batch_iter.is_some());
    }

    /// `NumEstimated(child)` is an upper bound that can exceed the index size;
    /// `new` must clamp the seed (and its rewind reset) to the index size, as
    /// the C hybrid reader caps `child_num_estimated`/`child_upper_bound` before
    /// the batches loop.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn child_estimate_clamped_to_index_size() {
        let index = TestIndex::flat(3, 1);
        // Child estimate (100) exceeds the index size (3).
        let mut source = flat_source(&index, 3, 100);

        assert_eq!(source.child_num_estimated, 3, "seed clamped to index size");
        assert_eq!(
            source.initial_child_num_estimated, 3,
            "rewind seed clamped to index size"
        );
        // The clamped refine cap (`initial_child_num_estimated`) survives a rewind.
        source.rewind();
        assert_eq!(
            source.child_num_estimated, 3,
            "rewind restores clamped seed"
        );
    }

    /// The largest-batch profile metrics track each dynamically-computed batch
    /// (size plus its zero-based iteration) and survive a rewind.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn largest_batch_metrics_track_and_survive_rewind() {
        let index = TestIndex::flat(20, 1);
        let mut source = flat_source(&index, 3, 20);

        // drive two batches, shrinking the child estimate between them so
        // the second computed size is larger, then rewind.
        source.next_batch().unwrap();
        let first = source.max_batch_size;
        source.child_num_estimated = 5;
        source.next_batch().unwrap();
        let (grown_size, grown_iter) = (source.max_batch_size, source.max_batch_iteration);
        source.rewind();

        assert!(first > 0, "first batch seeds the maximum");
        assert!(
            grown_size > first,
            "the larger second batch raises the maximum"
        );
        assert_eq!(grown_iter, 1, "recorded at its iteration");
        assert_eq!(
            (
                source.num_iterations,
                source.max_batch_size,
                source.max_batch_iteration
            ),
            (2, grown_size, grown_iter),
            "rewind preserves the metrics"
        );

        // The scan restarted by the rewind re-seeds the tracker without lowering it.
        source.next_batch().unwrap();
        assert_eq!(source.max_batch_size, grown_size, "re-seed only raises");
        assert_eq!(source.num_iterations, 3, "batches keep accumulating");
    }

    /// The source borrows the request-owned timeout rather than copying it, and
    /// hands VecSim that same storage — so a later change to the request's
    /// timeout state is observed by work already in flight.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn borrows_the_request_timeout() {
        let index = TestIndex::flat(3, 1);
        let mut source = flat_source(&index, 3, 3);

        assert_eq!(
            source.timeout.as_ptr(),
            index.timeout_ptr(),
            "the source must hold the caller's timeout, not a copy"
        );

        source.next_batch().unwrap();
        assert_eq!(
            source.query_params.stopCtx.cast::<QueryRequestLimits>(),
            index.timeout_ptr(),
            "VecSim must be handed the same timeout storage"
        );
    }

    /// A RAM index has no disk rerank setting, for either algorithm.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn ram_indexes_have_no_disk_rerank() {
        for index in [TestIndex::flat(4, 1), TestIndex::hnsw(4, 1)] {
            let source = flat_source(&index, 1, 4);
            assert_eq!(source.index.disk_rerank(&source.query_params), None);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn filtered_traversal_requests_only_the_remaining_matches() {
        let index = TestIndex::hnsw(100, 1);
        let mut source = index.source(uniform_blob(0.0, 1), 8, 4, 4);
        // Exercise the planner with the graph alone. Production installs this
        // predicate on the tiered index, which uses the same graph iterator.
        source.label_predicate = Some(Box::new(|label| label <= 4));
        assert_eq!(source.compute_next_batch_size().get(), 4);
        assert_eq!(source.batch_strategy(2, 4), top_k::BatchStrategy::Continue);
        assert_eq!(source.compute_next_batch_size().get(), 2);
        assert_eq!(source.batch_strategy(4, 4), top_k::BatchStrategy::Stop);

        // Suspension drops the binding. A fresh scan must size raw candidates again.
        source.release_index_handles();
        source.rewind();
        assert_eq!(source.compute_next_batch_size().get(), 100);
    }

    /// A pinned `BATCH_SIZE` overrides the dynamic estimate: every batch
    /// requests exactly that size (up to the index size), whatever the child estimate does, and the
    /// profile metrics report it at the first iteration.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn pinned_batch_size_overrides_estimate() {
        let index = TestIndex::flat(20, 1);
        let mut source = flat_source(&index, 3, 20);
        let dynamic = source.compute_next_batch_size().get();
        source.fixed_batch_size = 7;

        source.next_batch().unwrap();
        let first = source.compute_next_batch_size().get();
        // A shrinking child estimate would grow a dynamic size; a pinned one holds.
        source.child_num_estimated = 1;
        source.next_batch().unwrap();

        assert_ne!(dynamic, 7, "fixture must not coincide with the pinned size");
        assert_eq!((first, source.compute_next_batch_size().get()), (7, 7));
        assert_eq!(
            (source.max_batch_size, source.max_batch_iteration),
            (7, 0),
            "a constant size is its own maximum, recorded at the first iteration"
        );
    }

    /// Both a pinned `BATCH_SIZE` and the dynamic estimate are bounded by the
    /// index size, while sizes within it are left untouched.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn batch_size_is_bounded_by_index_size() {
        let index = TestIndex::flat(20, 1);
        let mut source = flat_source(&index, 3, 20);
        assert_eq!(source.index_size(), 20);

        source.fixed_batch_size = 1_000_000;
        assert_eq!(source.compute_next_batch_size().get(), 20);
        source.fixed_batch_size = 20;
        assert_eq!(source.compute_next_batch_size().get(), 20);
        source.fixed_batch_size = 7;
        assert_eq!(source.compute_next_batch_size().get(), 7);

        // A tiny filter estimate drives the dynamic size far above the index size.
        source.fixed_batch_size = 0;
        source.k_remaining = 1_000_000;
        source.child_num_estimated = 1;
        assert_eq!(source.compute_next_batch_size().get(), 20);
    }

    /// The batch size handed to the index's heuristic is the same whatever
    /// `BATCH_SIZE` the query pins, and may exceed the index size.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn expected_batch_size_follows_the_filter_alone() {
        let index = TestIndex::flat(20, 1);
        let mut source = flat_source(&index, 3, 20);
        // Three results from a filter that two of the twenty vectors pass.
        assert_eq!(source.expected_batch_size(3, 2), 31);

        source.fixed_batch_size = 7;
        assert_eq!(source.expected_batch_size(3, 2), 31);
        assert_eq!(source.compute_next_batch_size().get(), 7);
    }

    /// The floor on the batch size keeps it non-zero for an empty index, e.g.
    /// one emptied between cursor reads.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn batch_size_floor_on_empty_index() {
        let index = TestIndex::flat(0, 1);
        let mut source = flat_source(&index, 3, 0);
        source.fixed_batch_size = 1_000_000;

        assert_eq!(
            source.compute_next_batch_size().get(),
            1,
            "an empty index still requests a non-zero batch"
        );
    }

    /// A zero seeded child estimate means no doc can match: `next_batch` must
    /// short-circuit with no results and without opening a batch iterator,
    /// matching the C hybrid reader's `NumEstimated(child) == 0` early return.
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
    fn zero_child_estimate_skips_batch_iterator() {
        let index = TestIndex::flat(3, 1);
        let mut source = flat_source(&index, 3, 0);

        assert!(source.next_batch().unwrap().is_none(), "expected no batch");
        assert!(
            source.batch_iter.is_none(),
            "batch iterator must not be created for a zero child estimate"
        );
    }
}
