/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Numeric range filters for KNN on in-memory indexes.

use std::{
    ops::{Bound, RangeBounds},
    ptr::NonNull,
    sync::Arc,
};

use field_spec::{FieldSpec, FieldSpecType};
use index_result::{RSIndexResult, SuspendedIndexResult};
use index_spec::IndexSpecReadGuard;
use inverted_index::NumericFilter;
use redis_reply::MapBuilder;
use rqe_core::DocId;
use rqe_iterators::{
    IteratorType, RQEIterator, RQEIteratorBoxed, RQEIteratorError, RQESuspendedIterator,
    RQEValidateStatus, ResumeOutcome, SkipToOutcome,
    boxed::assert_layout_compatible,
    c2rust::{CRQEIterator, CRQESuspendedIterator},
    interop::RQEIteratorWrapper,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    utils::{AnyTimeoutContext, TimeoutContext},
};

use crate::{Evaluated, QueryEvalContext, QueryNode, QueryNodeRef};

mod membership;

pub(crate) use membership::SlotPlan;

enum Predicate<T = NumericFilter> {
    Single(T),
    And(T, T),
    Or(T, T),
}

impl Predicate {
    fn prepare<T>(self, prepare: impl Fn(NumericFilter) -> Option<T>) -> Option<Predicate<T>> {
        Some(match self {
            Self::Single(a) => Predicate::Single(prepare(a)?),
            Self::And(a, b) => Predicate::And(prepare(a)?, prepare(b)?),
            Self::Or(a, b) => Predicate::Or(prepare(a)?, prepare(b)?),
        })
    }
}

fn leaf(node: &QueryNodeRef) -> Option<NumericFilter> {
    match node.as_enum() {
        QueryNode::Numeric { nf } if nf.is_numeric_filter() => Some(*nf),
        _ => None,
    }
}

fn predicate(node: &QueryNodeRef) -> Option<Predicate> {
    let combine = match node.as_enum() {
        QueryNode::Phrase { exact: false } if node.num_children() == 2 => Predicate::And,
        QueryNode::Union if node.num_children() == 2 => Predicate::Or,
        _ => return leaf(node).map(Predicate::Single),
    };
    Some(combine(leaf(&node.child(0))?, leaf(&node.child(1))?))
}

struct Clause<T> {
    range: (Bound<f64>, Bound<f64>),
    values: T,
}

fn numeric_field(spec: &ffi::IndexSpec, field_idx: usize) -> Option<&FieldSpec> {
    if field_idx >= spec.numFields as usize {
        return None;
    }
    // SAFETY: the caller holds the read lock and the field index is in bounds.
    let field_ptr = unsafe { spec.fields.add(field_idx) };
    // SAFETY: 1. The read lock pins the field. 2. It also pins both name buffers.
    let field = unsafe { FieldSpec::from_raw(field_ptr) };
    if !field.types().contains(FieldSpecType::Numeric) {
        return None;
    }
    Some(field)
}

impl<T> Clause<T> {
    fn new(filter: NumericFilter, values: T) -> Self {
        // Store only the scalar bounds. NumericFilter also carries a raw Geo
        // pointer, which must never cross a thread boundary with this predicate.
        let bound = |value, inclusive| {
            if inclusive {
                Bound::Included(value)
            } else {
                Bound::Excluded(value)
            }
        };
        let range = (
            bound(filter.min, filter.min_inclusive),
            bound(filter.max, filter.max_inclusive),
        );
        Self { range, values }
    }
}

type PreparedPredicate = Predicate<Clause<Arc<numeric_range_tree::DenseColumn>>>;

impl PreparedPredicate {
    fn dense(spec: &ffi::IndexSpec, filter: QueryNodeRef, scan: bool) -> Option<Self> {
        predicate(&filter)?.prepare(|filter| {
            let tree = numeric_field(spec, filter.field_index as usize)?.tree()?;
            let values = tree.dense_values()?;
            if tree.has_multivalued_docs() || (scan && tree.find(&filter).len() < 4) {
                return None;
            }
            Some(Clause::new(filter, values))
        })
    }

    fn seek(&self, mut ids: std::ops::Range<usize>) -> Option<usize> {
        self.with_columns(|matches| ids.find(|&id| matches(id)))
    }

    // Lock each distinct field once per bounded chunk. Nothing borrowing a
    // column survives this call, including when both ranges name one field.
    fn with_columns<R>(&self, apply: impl FnOnce(&dyn Fn(usize) -> bool) -> R) -> R {
        match self {
            Self::Single(a) => {
                let values = a.values.read();
                apply(&|id| a.range.contains(&values.get(id)))
            }
            Self::And(a, b) | Self::Or(a, b) => {
                let left = a.values.read();
                // Two ranges can refer to the same field. Never lock it twice.
                let right = (!Arc::ptr_eq(&a.values, &b.values)).then(|| b.values.read());
                let right = right.as_deref().unwrap_or(&left);
                let lhs = |id| a.range.contains(&left.get(id));
                let rhs = |id| b.range.contains(&right.get(id));
                if matches!(self, Self::And(..)) {
                    apply(&|id| lhs(id) && rhs(id))
                } else {
                    apply(&|id| lhs(id) || rhs(id))
                }
            }
        }
    }
}

struct Sortable {
    slot: usize,
    compress_floats: bool,
}

impl Clause<Sortable> {
    fn matches(&self, row: &sorting_vector::RSSortingVector) -> bool {
        let Some(value) = row.get(self.values.slot).and_then(|v| v.as_num()) else {
            return false;
        };
        // Sorting retains the original double. Filtering compares the value
        // represented by this tree's encoder, including rounding at open bounds.
        if value.is_nan() {
            return false;
        }
        let stored =
            numeric_range_tree::NumericIndex::prepare_for(self.values.compress_floats, value);
        self.range.contains(&stored.stored_value().get())
    }
}

/// Prepare only complete scalar predicates. A partially indexed document
/// can have a sorting vector without the corresponding numeric posting.
pub(crate) fn sortable_filter(
    ctx: &QueryEvalContext,
    filter: QueryNodeRef,
    vq: &ffi::VectorQuery,
) -> Option<impl Fn(&sorting_vector::RSSortingVector) -> bool + Send + 'static + use<>> {
    let spec = ctx.spec();
    if !eligible(ctx, vq) || spec.sortablePostingsIncomplete || spec.numSortableFields == 0 {
        return None;
    }
    // SAFETY: The index read lock pins the schema rule when present.
    if unsafe { spec.rule.as_ref() }?.type_ != document::DocumentType::Hash {
        return None;
    }
    let prepared = predicate(&filter)?.prepare(|nf| {
        let field = numeric_field(spec, nf.field_index as usize)?;
        let slot = field.indexed_sort_slot()?;
        let tree = field.tree()?;
        if tree.has_multivalued_docs() || slot >= spec.numSortableFields as usize {
            return None;
        }
        Some(Clause::new(
            nf,
            Sortable {
                slot,
                compress_floats: tree.compress_floats(),
            },
        ))
    })?;
    Some(
        move |row: &sorting_vector::RSSortingVector| match &prepared {
            Predicate::Single(a) => a.matches(row),
            Predicate::And(a, b) => a.matches(row) && b.matches(row),
            Predicate::Or(a, b) => a.matches(row) || b.matches(row),
        },
    )
}

/// Batch candidates already carry document IDs. Their lookup cost is
/// independent of the gap between IDs and the posting list fragmentation.
pub(crate) fn batch_filter(
    ctx: &QueryEvalContext,
    filter: QueryNodeRef,
    vq: &ffi::VectorQuery,
) -> Option<impl Fn(&mut [(DocId, f64)]) -> usize + Send + 'static + use<>> {
    let spec = ctx.spec();
    if !spec.hasDenseNumeric || spec.hasVectorNumericSlots || !eligible(ctx, vq) {
        return None;
    }
    let predicate = PreparedPredicate::dense(spec, filter, false)?;
    Some(move |chunk: &mut [(DocId, f64)]| {
        predicate.with_columns(|matches| {
            let mut kept = 0;
            for i in 0..chunk.len() {
                if usize::try_from(chunk[i].0).is_ok_and(matches) {
                    chunk[kept] = chunk[i];
                    kept += 1;
                }
            }
            kept
        })
    })
}

pub(crate) struct DensePlan {
    predicate: PreparedPredicate,
    docs: usize,
    live: usize,
}

impl DensePlan {
    pub(crate) fn into_iterator(
        self,
        regular: Evaluated<'_>,
        timeout: AnyTimeoutContext,
    ) -> NonNull<ffi::QueryIterator> {
        // Keep the legacy estimate even when the dense lookup could count the exact
        // matches. The estimate also selects HNSW's initial strategy and batch sizes.
        // SAFETY: `into_c_iterator` returns an owning handle with the standard iterator
        // callbacks installed. The dense iterator takes ownership of that handle here.
        let regular = unsafe { CRQEIterator::new(regular.into_c_iterator()) };
        let estimated = regular.num_estimated();
        RQEIteratorWrapper::boxed_new(DenseIterator {
            plan: Some(self),
            regular: Some(Box::new(regular)),
            estimated,
            timeout,
            result: RSIndexResult::build_virt().weight(1.0).build(),
            first_doc: None,
            exhausted: false,
        })
    }
}

/// Resolve logical fields once. Slots and column addresses stay inside the locked scan.
pub(crate) fn slot_plan(
    ctx: &QueryEvalContext,
    filter: QueryNodeRef,
    vq: &ffi::VectorQuery,
) -> Option<SlotPlan> {
    if !ctx.spec().hasDenseNumeric || !ctx.spec().hasVectorNumericSlots || !eligible(ctx, vq) {
        return None;
    }
    let range = |nf: NumericFilter| {
        let i = nf.field_index as usize;
        if numeric_field(ctx.spec(), i)?.tree()?.has_multivalued_docs() {
            return None;
        }
        Some(ffi::VecSimNumericRange {
            field: i,
            min: nf.min,
            max: nf.max,
            includeMin: nf.min_inclusive,
            includeMax: nf.max_inclusive,
        })
    };
    // Keep the existing allocation-free path for the common filter shapes.
    let Some(simple) = predicate(&filter) else {
        return SlotPlan::from_tree(ctx.spec(), &filter);
    };
    let (a, b, union) = match simple {
        Predicate::Single(a) => (a, None, false),
        Predicate::And(a, b) => (a, Some(b), false),
        Predicate::Or(a, b) => (a, Some(b), true),
    };
    let first = range(a)?;
    Some(SlotPlan::inline(ffi::VecSimFlatFilter {
        first,
        second: match b {
            Some(b) => range(b)?,
            None => first,
        },
        hasSecond: b.is_some(),
        isUnion: union,
        context: std::ptr::null(),
        fields: std::ptr::null(),
        fieldCount: 0,
        test: None,
    }))
}

fn eligible(ctx: &QueryEvalContext, vq: &ffi::VectorQuery) -> bool {
    vq.type_ == ffi::VectorQueryType_VECSIM_QT_KNN
        && ctx.opts().flags & ffi::RSSearchFlags_Search_CanSkipRichResults != 0
        && ctx.spec().diskSpec.is_null()
        && ctx.doc_table().ttl.is_null()
        && ctx.doc_table().pendingSlotDeletions.is_null()
        // SAFETY: the discriminant check above establishes the KNN union variant.
        && (1..=128).contains(&unsafe {vq.__bindgen_anon_1.knn.k})
}

pub(crate) fn try_plan(
    ctx: &QueryEvalContext,
    filter: QueryNodeRef,
    vq: &ffi::VectorQuery,
) -> Option<DensePlan> {
    if !eligible(ctx, vq) {
        return None;
    }
    let docs = usize::try_from(ctx.max_doc_id()).ok()?;
    let live = ctx.spec().stats.scoring.numDocuments;
    if !(50_000..=1_000_000).contains(&live) || docs > numeric_range_tree::MAX_DENSE_DOC_ID {
        return None;
    }

    let predicate = PreparedPredicate::dense(ctx.spec(), filter, true)?;
    Some(DensePlan {
        predicate,
        docs,
        live,
    })
}

#[repr(C)]
struct RawDenseIterator<Result, Child> {
    plan: Option<DensePlan>,
    // Retain the untouched postings iterator for a query that releases its
    // read lock and resumes after the dense document domain has changed.
    regular: Option<Box<Child>>,
    estimated: usize,
    timeout: AnyTimeoutContext,
    result: Result,
    first_doc: Option<DocId>,
    exhausted: bool,
}

type DenseIterator<'index> = RawDenseIterator<RSIndexResult<'index>, CRQEIterator>;
type SuspendedDenseIterator<'query> =
    RawDenseIterator<SuspendedIndexResult<'query>, CRQESuspendedIterator>;

const _: () = assert_layout_compatible::<DenseIterator<'static>, SuspendedDenseIterator<'static>>();

impl<Result, Child> RawDenseIterator<Result, Child> {
    const fn valid_domain(&self, guard: &IndexSpecReadGuard) -> bool {
        let Some(plan) = &self.plan else { return false };
        let docs = plan.docs as DocId;
        // SAFETY: the guard holds the read lock for this live index spec.
        let state = unsafe { &*guard.as_ptr() };
        // A committed ALTER can detach document-ordered columns without a write.
        !state.hasVectorNumericSlots
            && state.docs.maxDocId == docs
            && state.stats.scoring.numDocuments == plan.live
            && state.docs.pendingSlotDeletions.is_null()
            && state.docs.ttl.is_null()
    }
}

impl<'index> DenseIterator<'index> {
    fn read_first(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        // BATCHES rewinds the filter for each batch. Postings can jump straight to
        // the first match even if the dense array has a long non-matching prefix.
        let id = match (self.first_doc, &mut self.regular) {
            (Some(id), _) => Some(id),
            (None, Some(regular)) => regular.read()?.map(|result| result.doc_id),
            (None, None) => return self.seek(1),
        };
        self.first_doc = id;
        match id {
            Some(id) => {
                self.result.doc_id = id;
                Ok(Some(&mut self.result))
            }
            None => {
                self.exhausted = true;
                Ok(None)
            }
        }
    }

    fn seek(
        &mut self,
        target: DocId,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let mut first = usize::try_from(target).unwrap_or(usize::MAX);
        let plan = self.plan.as_ref().expect("dense iteration requires a plan");
        let end = plan.docs + 1;
        while first < end {
            self.timeout.check_timeout()?;
            // Long stretches without a matching document still yield deadline probes.
            let limit = (first + 128).min(end);
            if let Some(id) = plan.predicate.seek(first..limit) {
                self.result.doc_id = id as DocId;
                return Ok(Some(&mut self.result));
            }
            first = limit;
        }
        self.exhausted = true;
        Ok(None)
    }
}

impl<'index> RQEIterator<'index> for DenseIterator<'index> {
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.exhausted {
            return None;
        }
        match self.plan {
            Some(_) => Some(&mut self.result),
            None => self.regular.as_mut()?.current(),
        }
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.exhausted {
            return Ok(None);
        }
        match self.plan {
            Some(_) if self.result.doc_id == 0 => self.read_first(),
            Some(_) => self.seek(self.result.doc_id + 1),
            None => self
                .regular
                .as_mut()
                .map_or(Ok(None), |regular| regular.read()),
        }
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        if self.exhausted {
            return Ok(None);
        }
        if self.plan.is_none() {
            return self
                .regular
                .as_mut()
                .map_or(Ok(None), |regular| regular.skip_to(doc_id));
        }
        Ok(self.seek(doc_id)?.map(|result| {
            if result.doc_id == doc_id {
                SkipToOutcome::Found(result)
            } else {
                SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn rewind(&mut self) {
        self.result.doc_id = 0;
        self.exhausted = false;
        if self.plan.is_none() {
            if let Some(regular) = &mut self.regular {
                regular.rewind();
            } else {
                self.exhausted = true;
            }
        }
    }

    fn num_estimated(&self) -> usize {
        self.estimated
    }

    fn last_doc_id(&self) -> DocId {
        if self.plan.is_none()
            && !self.exhausted
            && let Some(regular) = &self.regular
        {
            return regular.last_doc_id();
        }
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.exhausted
            || (self.plan.is_none() && self.regular.as_ref().is_none_or(|regular| regular.at_eof()))
    }

    fn revalidate(
        &mut self,
        spec: &IndexSpecReadGuard,
    ) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        if self.valid_domain(spec) {
            return Ok(RQEValidateStatus::Ok);
        }
        if self.exhausted {
            self.plan = None;
            return Ok(RQEValidateStatus::Ok);
        }
        if self.plan.is_none() {
            return self
                .regular
                .as_mut()
                .map_or(Ok(RQEValidateStatus::Aborted), |regular| {
                    regular.revalidate(spec)
                });
        }
        let Some(regular) = self.regular.as_mut() else {
            return Ok(RQEValidateStatus::Aborted);
        };
        if matches!(regular.revalidate(spec)?, RQEValidateStatus::Aborted) {
            return Ok(RQEValidateStatus::Aborted);
        }
        self.fall_back()
    }

    fn type_(&self) -> IteratorType {
        IteratorType::IdListSorted
    }

    fn intersection_sort_weight(&self, _: bool) -> f64 {
        1.0
    }
}

impl<'index> DenseIterator<'index> {
    fn fall_back(&mut self) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        self.plan = None;
        if self.exhausted {
            return Ok(RQEValidateStatus::Ok);
        }
        let Some(regular) = self.regular.as_mut() else {
            return Ok(RQEValidateStatus::Aborted);
        };
        let id = self.result.doc_id;
        if id == 0 {
            return Ok(RQEValidateStatus::Ok);
        }
        if regular.last_doc_id() < id && !regular.at_eof() {
            regular.skip_to(id)?;
        }
        if !regular.at_eof() && regular.last_doc_id() == id {
            return Ok(RQEValidateStatus::Ok);
        }
        Ok(RQEValidateStatus::Moved {
            current: regular.current(),
        })
    }
}

impl<'index> RQEIteratorBoxed<'index> for DenseIterator<'index> {
    type Suspended = SuspendedDenseIterator<'index>;

    fn suspend(mut self: Box<Self>) -> Box<Self::Suspended> {
        let regular = self.regular.take().map(|child| child.suspend());
        let raw = Box::into_raw(self);
        // SAFETY: the box just transferred exclusive ownership of this live iterator.
        let result = unsafe { NonNull::from(&mut (*raw).result) };
        // SAFETY: the only result stays in place until the suspended box owns it.
        unsafe { RSIndexResult::into_suspended_in_place(result) };
        // SAFETY: Both forms are `repr(C)` with matching field layouts. The child
        // slot is None and the result now holds the suspended form.
        let mut suspended = unsafe { Box::from_raw(raw.cast::<Self::Suspended>()) };
        suspended.regular = regular;
        suspended
    }
}

impl<'query> RQESuspendedIterator<'query> for SuspendedDenseIterator<'query> {
    type Resumed<'a>
        = DenseIterator<'a>
    where
        'query: 'a;

    fn resume<'a>(
        mut self: Box<Self>,
        guard: &IndexSpecReadGuard<'a>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'a>>>, RQEIteratorError>
    where
        'query: 'a,
    {
        let (regular, moved) = match self
            .regular
            .take()
            .map(|child| child.resume(guard))
            .transpose()?
        {
            Some(ResumeOutcome::Ok(child)) => (Some(child), false),
            Some(ResumeOutcome::Moved(child)) => (Some(child), true),
            None | Some(ResumeOutcome::Aborted) => (None, false),
        };
        let raw = Box::into_raw(self);
        // SAFETY: the box just transferred exclusive ownership of this suspended iterator.
        let result = unsafe { NonNull::from(&mut (*raw).result) };
        // SAFETY: the virtual result contains no index-backed borrows. The original
        // postings child was resumed separately under the spec lock.
        unsafe { SuspendedIndexResult::into_active_in_place(result) };
        // SAFETY: Both forms are `repr(C)` with matching field layouts. The child
        // slot is None and the result now holds the active form for `'a`.
        let mut active = unsafe { Box::from_raw(raw.cast::<Self::Resumed<'a>>()) };
        active.regular = regular;
        if active.valid_domain(guard) {
            return Ok(ResumeOutcome::Ok(active));
        }
        if active.plan.is_some() {
            return Ok(match active.fall_back()? {
                RQEValidateStatus::Ok => ResumeOutcome::Ok(active),
                RQEValidateStatus::Moved { .. } => ResumeOutcome::Moved(active),
                RQEValidateStatus::Aborted => ResumeOutcome::Aborted,
            });
        }
        Ok(if active.exhausted {
            ResumeOutcome::Ok(active)
        } else if active.regular.is_none() {
            ResumeOutcome::Aborted
        } else if moved {
            ResumeOutcome::Moved(active)
        } else {
            ResumeOutcome::Ok(active)
        })
    }

    fn last_doc_id(&self) -> DocId {
        if self.plan.is_none()
            && !self.exhausted
            && let Some(regular) = &self.regular
        {
            return regular.last_doc_id();
        }
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.estimated
    }
}

impl<Result, Child: ProfilePrint> ProfilePrint for RawDenseIterator<Result, Child> {
    fn print_profile(&self, map: &mut MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        if self.plan.is_some() {
            ctx.print_leaf(c"DENSE-NUMERIC-FILTER", map);
        } else if let Some(regular) = &self.regular {
            regular.print_profile(map, ctx);
        } else {
            ctx.print_leaf(c"EMPTY", map);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Clause, NumericFilter, Sortable};
    use sorting_vector::RSSortingVector;

    #[test]
    fn sortable_range_uses_the_posting_encoder_and_preserves_original_value() {
        let mut row = RSSortingVector::new(2);
        row.try_insert_num(1, 100.500001).unwrap();
        let make = |slot, compress_floats| {
            Clause::new(
                NumericFilter {
                    min: 100.5,
                    max: 101.0,
                    min_inclusive: false,
                    ..Default::default()
                },
                Sortable {
                    slot,
                    compress_floats,
                },
            )
        };
        assert!(make(1, false).matches(&row));
        assert!(!make(1, true).matches(&row));
        assert_eq!(row.get(1).unwrap().as_num(), Some(100.500001));
        assert!(!make(0, false).matches(&row));
        assert!(!make(2, false).matches(&row));
    }

    #[test]
    fn sortable_range_rejects_non_numbers_and_honors_infinite_bounds() {
        let mut row = RSSortingVector::new(1);
        for compress_floats in [false, true] {
            let make = |inclusive| {
                Clause::new(
                    NumericFilter {
                        min: f64::NEG_INFINITY,
                        max: f64::INFINITY,
                        min_inclusive: inclusive,
                        max_inclusive: inclusive,
                        ..Default::default()
                    },
                    Sortable {
                        slot: 0,
                        compress_floats,
                    },
                )
            };
            row.try_insert_string(0, b"42".to_vec()).unwrap();
            assert!(!make(true).matches(&row));
            row.try_insert_num(0, f64::NAN).unwrap();
            assert!(!make(true).matches(&row));
            for value in [f64::MIN, f64::MAX, f64::NEG_INFINITY, f64::INFINITY] {
                row.try_insert_num(0, value).unwrap();
                assert!(make(true).matches(&row));
                assert_eq!(make(false).matches(&row), value.is_finite());
            }
        }
    }
}
