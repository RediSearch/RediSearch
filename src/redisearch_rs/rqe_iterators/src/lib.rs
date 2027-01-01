/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Stub `QueryIterator_IsBlockedClientTimedOut` for lib unit tests so the linker doesn't pull
// `query.c.o` (and its C/coord/SSL transitive closure) from
// `libredisearch_c_bundle.a`. The flag is only ever set by Redis on the main
// thread, which doesn't exist here. Integration tests use the real symbol.
#[cfg(test)]
#[unsafe(no_mangle)]
unsafe extern "C" fn QueryIterator_IsBlockedClientTimedOut(
    _timeout: *const ffi::QueryRequestLimits,
) -> bool {
    false
}

use std::ptr::NonNull;
use std::sync::OnceLock;

use ref_mode::{Active, Ref};
use rqe_core::{DocId, FieldIndex};
use thiserror::Error;

use ::inverted_index::{FieldMask, NumericFilter};
use index_result::{RSIndexResult, RawIndexResult};
pub use query_error::QueryError;
use query_term::{RSQueryTerm, YieldTarget};
use query_types::scorers::BuiltInScorer;

pub mod alive_token;
pub mod boxed;
pub mod c2rust;
mod composite;
pub mod config;
pub mod constant_bound;
pub mod deferred;
pub mod disk_numeric_ranges;
pub mod empty;
pub mod expiration_checker;
pub mod geo_shape;
pub mod id_list;
pub mod id_list_lazy;
pub mod index_load;
pub mod interop;
pub mod intersection;
pub mod inverted_index;
pub mod maybe_empty;
pub mod metric;
pub mod metric_lazy;
pub mod not;
pub mod not_optimized;
pub mod not_reducer;
pub mod optional;
pub mod optional_optimized;
pub mod optional_reducer;
pub mod profile;
pub mod profile_print;
pub mod resume_outcome;
pub mod score_batch;
pub mod score_bound;
pub mod union;
mod union_flat;
mod union_heap;
pub mod union_opaque;
pub mod union_reducer;
mod union_trimmed;
pub mod utils;
pub mod wildcard;

pub use alive_token::AliveToken;
pub use boxed::{
    RQEDynIterator, RQEDynSuspendedIterator, RQESuspendedIterator, TypeErasedRQEIterator,
    TypeErasedRQESuspendedIterator,
};
pub use config::IteratorsConfig;
pub use constant_bound::ConstantBound;
pub use empty::Empty;
pub use expiration_checker::{ExpirationChecker, FieldExpirationChecker, NoOpChecker};
pub use geo_shape::{GeoShape, MemTracker, NoTracker};
pub use id_list::IdList;
pub use id_list_lazy::IdListLazy;
pub use intersection::{Intersection, NewIntersectionIterator, new_intersection_iterator};
pub use inverted_index::{
    GeoRangeError, InvalidGeoInput, Missing, Numeric, NumericIteratorVariant, RangeSource, Tag,
    Term, TermIndexReader, build_geo_numeric_filters, build_geo_range_iterator,
    build_numeric_filter_iterator, build_term_iterator, extract_geo_unit_factor,
    free_geo_numeric_filters, new_geo_range_iterator, open_numeric_or_geo_index,
    validate_geo_radius,
};
pub use metric::Metric;
pub use metric_lazy::MetricLazy;
pub use resume_outcome::ResumeOutcome;
pub use rqe_iterator_type::IteratorType;
pub use union::{
    Union, UnionFlat, UnionFullFlat, UnionFullHeap, UnionHeap, UnionQuickFlat, UnionQuickHeap,
    UnionTrimmed,
};
pub use union_opaque::{UnionOpaque, UnionVariant};
pub use wildcard::{NewWildcardIterator, Wildcard, WildcardIterator};

#[derive(Debug)]
/// The outcome of [`RQEIterator::skip_to`], generic over the [`Ref`] mode.
pub enum SkipToOutcomeRaw<'iterator, 'query, Rf: Ref> {
    /// The iterator has a valid entry for the requested `doc_id`.
    Found(&'iterator mut RawIndexResult<'query, Rf>),

    /// The iterator doesn't have an entry for the requested `doc_id`, but there are entries with an id greater than the requested one.
    NotFound(&'iterator mut RawIndexResult<'query, Rf>),
}

/// Manual `PartialEq` impl with a transitive bound on
/// `RawIndexResult<'query, Rf>: PartialEq` — only [`Active`] satisfies this
/// (see [`ref_mode`]).
impl<'iterator, 'query, Rf: Ref> PartialEq for SkipToOutcomeRaw<'iterator, 'query, Rf>
where
    RawIndexResult<'query, Rf>: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Found(a), Self::Found(b)) => a == b,
            (Self::NotFound(a), Self::NotFound(b)) => a == b,
            _ => false,
        }
    }
}

/// The outcome of [`RQEIterator::skip_to`] when the iterator holds [`Active`]
/// references into the index. This is the only instantiation that's
/// constructible from trait-impl code today; the more general
/// [`SkipToOutcomeRaw`] exists so the iterator structs can store function
/// pointers whose signatures are uniform across `Active`/`Suspended`
/// instantiations.
pub type SkipToOutcome<'iterator, 'index> = SkipToOutcomeRaw<'iterator, 'index, Active<'index>>;

#[derive(Debug, Error)]
/// An iterator failure indications
pub enum RQEIteratorError {
    /// The iterator ended early on a timeout or memory pressure.
    #[error("iterator stopped")]
    Stopped,
    /// Iterator failed to read from the inverted index.
    #[error("failed to read from inverted index")]
    IoError(#[from] std::io::Error),
}

/// Trait providing the iterators API.
///
/// Every iterator is also [`ProfilePrint`](profile_print::ProfilePrint), so a
/// type-erased iterator can report its real `FT.PROFILE` output through the
/// [`RQEDynIterator`] vtable rather than a generic placeholder.
pub trait RQEIterator<'index>: profile_print::ProfilePrint + 'index {
    /// The suspended counterpart of this iterator. Carries no live
    /// references into the *index* (those are weakened to raw pointers on
    /// suspend), but may still borrow query-pipeline data for `'index` — see
    /// the `'query` parameter on [`RQESuspendedIterator`]. It can therefore be
    /// held across a lock release/reacquire cycle: the index pointers are
    /// re-validated on resume, while the query-pipeline borrows stay live.
    type Suspended: RQESuspendedIterator<'index> + 'index;

    /// Transition to the suspended state.
    ///
    /// Must be called while the spec read lock is still held: an implementation may still read
    /// index memory, as [`CRQEIterator`](c2rust::CRQEIterator) does to snapshot its estimate.
    ///
    /// # Implementation
    ///
    /// Implementations must reuse the heap allocation: preserving its address
    /// is what keeps composite aggregate-result pointers valid across the
    /// cycle. How depends on what the iterator holds:
    ///
    /// - A leaf whose `Rf`-dependent fields are all
    ///   [`SharedPtr`](ref_mode::SharedPtr) (a `#[repr(transparent)]` `NonNull`)
    ///   relabels the box as its suspended type with a pointer cast, backed by a
    ///   compile-time proof that the two layouts match.
    /// - A composite must first suspend each child in place with
    ///   [`suspend_child_slot_in_place`](boxed::suspend_child_slot_in_place),
    ///   and only then relabel the box. A bare cast would leave a type-erased
    ///   child carrying its active vtable, and the resume would then dispatch
    ///   through the wrong one.
    fn suspend(self: Box<Self>) -> Box<Self::Suspended>;

    /// Return the current [`RSIndexResult`] stored within this [`RQEIterator`].
    ///
    /// Calls to [`read`](Self::read) and [`skip_to`](Self::skip_to) also return
    /// this reference.
    /// Sometimes however, especially in the case of wrapper iterators, you might
    /// not have an immediate use for the actual result, and would instead want to keep it aside
    /// for later in time. The child iterator already has that result anyway,
    /// and it is this method which provides the ability to expose it (for later use).
    ///
    /// # Contract
    ///
    /// This is a *has-current* oracle: `Some(&mut result)` while the iterator is
    /// positioned on a result, `None` once a [`read`](Self::read) or
    /// [`skip_to`](Self::skip_to) found nothing and left it positioned *past* its
    /// last result. Never a stale result once exhausted — that is what lets
    /// resume-path callers detect a move that landed at EOF.
    ///
    /// [`at_eof`](Self::at_eof) reports the same state inverted, so both are
    /// driven by one piece of information: whether the iterator has run past its
    /// last result. An iterator positioned on its final result has not, and still
    /// owes that result to its caller. The unread state is the one exception —
    /// see `# Usage` below.
    ///
    /// # Usage
    ///
    /// Before the first [`read`](Self::read) or [`skip_to`](Self::skip_to), and
    /// directly after a [`rewind`](Self::rewind), the iterator is positioned
    /// nowhere. Implementations that own a reusable result hand that back,
    /// carrying no meaningful data; ones that materialise a result only on a read
    /// — [`Empty`], or `TopKIterator` — answer `None`. Neither form says anything
    /// about whether there are results to come, and
    /// [`at_eof`](Self::at_eof) is `false` for both.
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>>;

    /// Read the next entry from the iterator.
    ///
    /// On a successful read, the iterator must set its [`last_doc_id`](Self::last_doc_id) property to the new current result id.
    /// This function returns Ok with the current result for valid results, or None if the iterator is depleted.
    /// The function will return Err(RQEIteratorError) for any error.
    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError>;

    /// Skip to the next record in the iterator with an ID greater or equal to the given `docId`.
    ///
    /// It is assumed that when [`skip_to`](Self::skip_to) is called, `self.last_doc_id() < doc_id`.
    ///
    /// On a successful read, the iterator must set its [`last_doc_id`](Self::last_doc_id) property to the new current result id.
    ///
    /// Conversely, a call that carries no result — `None`, or an
    /// [`RQEIteratorError`] — must not leave
    /// [`last_doc_id`](Self::last_doc_id) equal to `doc_id`: an iterator may not
    /// claim the probed document as its position without a result to back it.
    /// Parents pair the two, reading a position equal to the id they asked for as
    /// "the child holds this document, so [`current`](Self::current) has it" —
    /// which a bare position turns into a lie.
    ///
    /// Return `Ok(`[`SkipToOutcome::Found`]`)` if the iterator has found a record with the `docId` and `Ok(`[`SkipToOutcome::NotFound`]`)`
    /// if the iterator found a result greater than `docId`. `None` will be returned if the iterator has reached the end of the index.
    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError>;

    /// Rewind the iterator to the beginning and reset its properties.
    fn rewind(&mut self);

    /// Returns an upper-bound estimation for the number of results the iterator is going to yield.
    fn num_estimated(&self) -> usize;

    /**************** properties ****************/

    /// Returns the last doc id that was read or skipped to.
    fn last_doc_id(&self) -> DocId;

    /// Returns `true` once the iterator has run *past* its last result.
    ///
    /// The negation of [`current`](Self::current), whose contract defines the
    /// state both report. Callers that select the live members of a set rely on
    /// that boundary: a composite rebuilding its active children after a resume
    /// keeps every child that still owes a result, and drops only those with
    /// nothing left.
    ///
    /// Before the first [`read`](Self::read) or [`skip_to`](Self::skip_to), and
    /// directly after a [`rewind`](Self::rewind), an iterator has run past
    /// nothing, so this is `false` — including when its data turns out to be empty
    /// and the first read will find nothing. Only an iterator that cannot yield
    /// anything *by construction*, whatever the data, is at EOF from the start:
    /// [`Empty`] is one, an [`IdList`] over an empty list is not.
    ///
    /// That unread state is also the one place where the two answers stop being
    /// strict negations, for an implementation that materialises its result only
    /// on a read: [`current`](Self::current) already answers `None` there while
    /// this is still `false`, as its `# Usage` describes.
    ///
    /// # Exhaustion is terminal
    ///
    /// Once this is `true` it stays `true` until [`rewind`](Self::rewind), across
    /// [`resume`](RQESuspendedIterator::resume) included. Callers act on exhaustion
    /// irreversibly: a composite drops the children that report it, so one that comes
    /// back alive re-enters a parent that has already moved on without it, replaying
    /// documents from behind the position that parent now holds.
    fn at_eof(&self) -> bool;

    /// Returns the [`IteratorType`] of this iterator.
    fn type_(&self) -> IteratorType;

    /// Returns the sort weight for this iterator when used as a child of an [`Intersection`].
    ///
    /// [`Intersection`] uses this to order its children before execution: a lower value makes
    /// this iterator act as the pivot (minimising `SkipTo` calls). The final sort key is
    /// `num_estimated * intersection_sort_weight(...)`.
    ///
    /// `1.0` is neutral and is what leaf iterators return. Composites derive their own weight;
    /// see the implementations on [`Intersection`] and the union iterators.
    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64;

    /**************** score bounds ****************/

    /// Whether [`current_max_score`](Self::current_max_score) can ever be finite for this
    /// iterator.
    ///
    /// Fixed when the iterator is built, so callers check it once and take the plain
    /// [`read`](Self::read) path when it is `false`. A leaf reports bounds only for the scorers
    /// it knows how to bound; a composite only when every child does, since a single unbounded
    /// child makes the composed bound infinite.
    fn reports_score_bounds(&self) -> bool {
        false
    }

    /// Upper bound on the final score of the document the iterator is positioned on, under the
    /// query's scorer.
    ///
    /// Computed only from data the iterator already holds: it must not cost I/O, and must never be
    /// less than the score the scorer would compute. [`f64::INFINITY`] means "unknown" and is
    /// always correct.
    ///
    /// [`read_with_threshold`](Self::read_with_threshold) drops a document whose value cannot reach
    /// the threshold, so how tight it is decides how many candidates are dropped before their
    /// document is read. It covers this one document, where
    /// [`current_block_bound`](Self::current_block_bound) covers a whole block: any value from the
    /// exact score up is valid, and the block maximum is the loosest useful one. The block maximum
    /// drops nothing beyond what skipping blocks already does; a per-document bound, or the exact
    /// score when the iterator can compute it, also drops weak documents inside blocks that are
    /// kept. It only decides drops: a kept candidate is still read and scored as usual, even when
    /// the value is exact.
    ///
    /// Only meaningful while the iterator is positioned on a result.
    ///
    /// Composites build theirs from their children's, as their
    /// [`BoundComposition`](score_bound::BoundComposition) combines them: [`Intersection`] from
    /// all of them, [`Union`] from those positioned on the current document.
    fn current_max_score(&self) -> f64 {
        f64::INFINITY
    }

    /// Bound on the scores of every document the iterator can yield from its current position up
    /// to the end of the storage block that holds it, or `None` when it has no block to report.
    ///
    /// Computed, like [`current_max_score`](Self::current_max_score), without I/O, and only
    /// meaningful while the iterator is positioned on a result. Composites skip whole windows of
    /// documents with it inside [`read_with_threshold`](Self::read_with_threshold), so an
    /// implementation must return `None` rather than a guess when it is not positioned.
    ///
    /// Composites build theirs from their children's, and only when every child they consult
    /// reports one: the block ends at the earliest
    /// [`last_doc_id`](score_bound::BlockBound::last_doc_id) among them and its
    /// [`max_score`](score_bound::BlockBound::max_score) combines theirs as their
    /// [`BoundComposition`](score_bound::BoundComposition) does.
    fn current_block_bound(&self) -> Option<score_bound::BlockBound> {
        None
    }

    /// Upper bound on the final score, under the query's scorer, of the document the iterator
    /// stands on and of every one it can still yield, or [`f64::INFINITY`] when unknown.
    ///
    /// Unlike [`current_max_score`](Self::current_max_score) and
    /// [`current_block_bound`](Self::current_block_bound), it holds whether or not the iterator
    /// is positioned, and never rises until the iterator is rewound or resumed. It must not cost
    /// I/O.
    ///
    /// Composites build theirs from their children's as their
    /// [`BoundComposition`](score_bound::BoundComposition) combines them: [`Intersection`] from
    /// all of them, [`Union`] from those live when it last refolded the bound, a superset of those
    /// that can still yield.
    fn max_score(&self) -> f64 {
        f64::INFINITY
    }

    /// Whether every bound the iterator reports, [`current_max_score`](Self::current_max_score)
    /// and [`current_block_bound`](Self::current_block_bound) included, is its
    /// [`max_score`](Self::max_score): no bound finer than the list's can drop a document.
    ///
    /// A composite that holds only such children can then check its list bound once per
    /// thresholded call and read plainly. Fixed when the iterator is built.
    fn bound_is_constant(&self) -> bool {
        false
    }

    /// [`read`](Self::read), except that the iterator may move past documents whose
    /// [`current_max_score`](Self::current_max_score) is below `min_competitive_score` without
    /// yielding them. It never moves past a document that could reach `min_competitive_score`,
    /// and never yields one whose [`current_max_score`](Self::current_max_score) cannot
    /// ([`score_bound::can_drop`]), so the caller takes every result as competitive.
    ///
    /// The default, a plain [`read`](Self::read), is only correct for an iterator that does not
    /// [report bounds](Self::reports_score_bounds), which is never given a threshold; one that
    /// does must override this.
    ///
    /// The caller passes the threshold its own score is measured against. A composite hands each
    /// child the residual: the score that child must reach for the composite to reach the
    /// threshold, whatever its other children add. [`Union`] also skips documents its children's
    /// bounds show cannot reach the threshold, by a Block-Max WAND pivot or, once some children
    /// cannot reach it on their own, by MaxScore; [`Intersection`] by whole windows of blocks.
    ///
    /// Every document passed over stays dropped for the rest of the query: a later move,
    /// thresholded or not, may resume past it, since the query's threshold only rises.
    fn read_with_threshold(
        &mut self,
        _min_competitive_score: score_bound::MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        self.read()
    }

    /// [`skip_to`](Self::skip_to), except that the iterator may move past documents whose
    /// [`current_max_score`](Self::current_max_score) is below `min_competitive_score`, as
    /// [`read_with_threshold`](Self::read_with_threshold) does, `doc_id` included. Reports
    /// [`SkipToOutcome::Found`] only when it lands on `doc_id`.
    ///
    /// The default skips to `doc_id` and, when the document it lands on cannot reach the
    /// threshold, reads on with [`read_with_threshold`](Self::read_with_threshold): correct for
    /// every iterator, and as cheap as a dedicated form for one that cannot skip by bound
    /// further than a thresholded read does.
    ///
    /// Unlike [`skip_to`](Self::skip_to), a call that carries no result may leave
    /// [`last_doc_id`](Self::last_doc_id) on `doc_id`: the default lands there and then reads
    /// past the end, or stops. After `Ok(None)` only [`at_eof`](Self::at_eof) is promised, so a
    /// caller that pairs a child's position with its result checks `at_eof` first.
    fn skip_to_with_threshold(
        &mut self,
        doc_id: DocId,
        min_competitive_score: score_bound::MinCompetitiveScore,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        skip_then_read_with_threshold(self, doc_id, min_competitive_score)
    }
}

/// The default [`RQEIterator::skip_to_with_threshold`]: [`skip_to`](RQEIterator::skip_to)
/// `doc_id`, then [`read_with_threshold`](RQEIterator::read_with_threshold) on when the document
/// it lands on cannot reach `min_competitive_score`. For an iterator that overrides the method
/// only to forward it, and falls back here when there is nothing to forward to.
pub(crate) fn skip_then_read_with_threshold<'it, 'index, I>(
    it: &'it mut I,
    doc_id: DocId,
    min_competitive_score: score_bound::MinCompetitiveScore,
) -> Result<Option<SkipToOutcome<'it, 'index>>, RQEIteratorError>
where
    I: RQEIterator<'index> + ?Sized,
{
    let found = match it.skip_to(doc_id)? {
        None => return Ok(None),
        Some(outcome) => matches!(outcome, SkipToOutcome::Found(_)),
    };
    if score_bound::can_drop(it.current_max_score(), min_competitive_score) {
        return Ok(it
            .read_with_threshold(min_competitive_score)?
            .map(SkipToOutcome::NotFound));
    }
    Ok(it.current().map(|result| {
        if found {
            SkipToOutcome::Found(result)
        } else {
            SkipToOutcome::NotFound(result)
        }
    }))
}

/// What a disk term iterator is told about how the query scores the term.
///
/// The term's own [`RSQueryTerm`] still carries both of its IDFs; this
/// context names the one [`scorer`](Self::scorer) applies, together with the
/// query- and index-level inputs the scorer combines it with.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TermScoringContext {
    /// The built-in scorer ranking the query's results, or [`None`] for a
    /// custom (extension) scorer, whose formula the disk index cannot know.
    pub scorer: Option<BuiltInScorer>,
    /// The term's IDF as [`scorer`](Self::scorer) applies it: [`RSQueryTerm::bm25_idf`] when
    /// [`BuiltInScorer::uses_bm25_idf`], [`RSQueryTerm::idf`] otherwise.
    pub idf: f64,
    /// The weight each document the iterator yields carries.
    pub weight: f64,
    /// The index's average document length when the iterator was created, as
    /// the C scorers read it ([`ffi::RSIndexStats::avgDocLen`]).
    pub avg_doc_len: f64,
}

impl TermScoringContext {
    /// The context for an index without score skipping. Its term iterators read the weight, and
    /// the scorer to choose the frequency they hand it, so the bound inputs are left unset.
    pub const fn without_bounds(scorer: Option<BuiltInScorer>, weight: f64) -> Self {
        Self {
            scorer,
            idf: 0.0,
            weight,
            avg_doc_len: 0.0,
        }
    }
}

/// Global holder for APIs to get iterators for SearchEnterprise. This allows `rqe_iterators`
/// to get access to iterators it does not know about.
pub static SEARCH_ENTERPRISE_ITERATORS: OnceLock<Box<dyn SearchEnterpriseIterators>> =
    OnceLock::new();

/// A trait to allow SearchEnterprise to provide iterators for on-disk search. The actual
/// implementation will provide iterators `rqe_iterators` does not know about.
///
/// Each iterator constructor requires a `view` handle: the query's disk read view, a
/// [`RedisSearchDiskQueryView`](ffi::RedisSearchDiskQueryView) returned from the disk API's
/// `createQueryView` for the same `index`, which must remain valid for the lifetime of the
/// returned iterator. It is what makes every iterator created for one query agree on which
/// documents the query can see; there is no fallback for reading without one.
///
/// Every returned iterator's suspended form must uphold the [`RQEIterator::Suspended`]
/// invariant: the query pipeline suspends disk iterators across spec read-lock releases, and
/// soundness rests on that backend's implementation.
pub trait SearchEnterpriseIterators: Send + Sync {
    /// Iterate over all the documents in the index. Each document in the iterator will have the
    /// given weight.
    ///
    /// On failure, the implementation populates `status` (when present) with the cause before
    /// returning `Err`.
    fn new_wildcard_on_disk<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        weight: f64,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
        status: Option<&mut QueryError>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over all the terms in the index, loading offset data for each document.
    ///
    /// Each document in the iterator will have the term inside the given `query_term` and will
    /// have the weight in `scoring`. The iterator will also filter the results according to the
    /// given field mask. Use this variant for phrase queries, slop constraints, or any query that needs
    /// term positions.
    ///
    /// `num_docs` is the term's document count from the terms trie, reported as the iterator's
    /// estimate; building the iterator reads nothing from disk.
    fn new_term_on_disk_with_offsets<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        query_term: Box<RSQueryTerm>,
        field_mask: FieldMask,
        scoring: TermScoringContext,
        num_docs: usize,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over all the terms in the index, skipping offset data for efficiency.
    ///
    /// Each document in the iterator will have the term inside the given `query_term` and will
    /// have the weight in `scoring`. The iterator will also filter the results according to the
    /// given field mask. Use this variant for BM25_STD queries or any query that doesn't need term
    /// positions.
    ///
    /// `num_docs` is the term's document count from the terms trie, reported as the iterator's
    /// estimate; building the iterator reads nothing from disk.
    fn new_term_on_disk_without_offsets<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        query_term: Box<RSQueryTerm>,
        field_mask: FieldMask,
        scoring: TermScoringContext,
        num_docs: usize,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over documents matching one tag value at the given field index.
    ///
    /// `yield_target` follows the contract of `yieldRequestIdx` / `yieldTagTermValueIdx` on
    /// `IndexDiskAPI`'s `newTagIterator` (`search_disk_api.h`): with one, every hit is a term
    /// record carrying a query term built from `token` with it, by
    /// [`RSQueryTerm::new_bytes_with_yield_target`].
    ///
    /// `num_docs` is the tag's document count from the TAG trie, reported as the iterator's
    /// estimate. Construction reads no postings from disk.
    ///
    /// A query can suspend the returned iterator without telling it, as it does the one
    /// [`new_wildcard_on_disk`](Self::new_wildcard_on_disk) returns, so it must meet that
    /// method's cached-state contract.
    #[expect(clippy::too_many_arguments)]
    fn new_tag_on_disk<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        token: &ffi::RSToken,
        yield_target: Option<YieldTarget>,
        field_index: FieldIndex,
        weight: f64,
        num_docs: usize,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over documents missing the given schema field.
    ///
    /// An unwritten field returns an empty iterator, not an error.
    fn new_missing_on_disk<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        field_index: FieldIndex,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over the entries of the numeric index at the given field index whose value
    /// matches `filter`.
    ///
    /// A query can suspend the returned iterator without telling it, as it does the one
    /// [`new_wildcard_on_disk`](Self::new_wildcard_on_disk) returns, so it must meet that
    /// method's cached-state contract.
    fn new_numeric_on_disk<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        filter: &NumericFilter,
        field_index: FieldIndex,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Iterate over the entries of one numeric terminal of a NESTED field whose value matches
    /// `filter`, as [`new_numeric_on_disk`](Self::new_numeric_on_disk) does for a NUMERIC field.
    ///
    /// `terminal_id` is the terminal's id within the field at `field_index`. A terminal with no
    /// values staged yet returns an empty iterator, not an error.
    ///
    /// The returned iterator meets the cached-state contract of
    /// [`new_wildcard_on_disk`](Self::new_wildcard_on_disk), as the one
    /// [`new_numeric_on_disk`](Self::new_numeric_on_disk) returns does.
    ///
    /// The default reports NESTED numeric terminals as unsupported, which fails the query.
    fn new_nested_numeric_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _filter: &NumericFilter,
        _field_index: FieldIndex,
        _terminal_id: u64,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        Err("NESTED numeric terminals are not supported on disk".into())
    }

    /// Iterate over the entries of the geo (numeric-encoded geohash) index at
    /// the given field index whose `(lon, lat)` falls within the radius
    /// described by `gf`.
    ///
    /// `gf` is mutated in place: [`build_geo_numeric_filters`] decomposes the
    /// circle into up to [`geo::GEO_RANGE_COUNT`] numeric range filters and
    /// stores them in `gf.numericFilters` (owned by `*gf`, freed by `GeoFilter_Free`).
    /// The disk path then runs each range through the numeric machinery and
    /// post-filters survivors by true great-circle distance.
    ///
    /// A query can suspend the returned iterator without telling it, as it does the one
    /// [`new_wildcard_on_disk`](Self::new_wildcard_on_disk) returns, so it must meet that
    /// method's cached-state contract.
    fn new_geo_on_disk<'index>(
        &self,
        index: &'index mut ffi::RedisSearchDiskIndexSpec,
        gf: &'index mut ffi::GeoFilter,
        field_index: ffi::t_fieldIndex,
        view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>>;

    /// Value-ordered access to the numeric index at the given field index,
    /// restricted to `filter`, for the numeric top-k optimizer.
    ///
    /// Called under the spec read lock, like the other iterator constructors;
    /// see [`DiskNumericRanges`](disk_numeric_ranges::DiskNumericRanges) for
    /// what the provider must capture before the lock is released.
    ///
    /// The default reports the optimizer as unsupported, which fails the query
    /// rather than silently scanning the whole field.
    fn numeric_ranges_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _field_index: FieldIndex,
        _filter: &::inverted_index::NumericFilter,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<
        Box<dyn disk_numeric_ranges::DiskNumericRanges<'index> + 'index>,
        Box<dyn std::error::Error>,
    > {
        Err("the numeric top-k optimizer is not supported on disk".into())
    }
}
