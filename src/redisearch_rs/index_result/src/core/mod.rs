/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

mod proximity;
mod scoring;

use std::ptr::{self, NonNull};

pub use proximity::{OffsetIterator, PositionedTerm};

use super::aggregate::{RSAggregateResultIter, RawAggregateResult};
use super::kind::RSResultKind;
use super::offsets::{RSOffsetVector, RawOffsetSlice};
use super::result_data::RawResultData;
use super::term_record::RawTermRecord;
use super::yielded_values::YieldedValues;
use ffi::RSDocumentMetadata;
use query_term::RSQueryTerm;

use crate::SharedQueryTerm;
use ref_mode::{Active, Ref, Suspended};
use rqe_core::{DocId, FieldMask, RS_FIELDMASK_ALL};

/// Builder for creating [`RawIndexResult`] instances.
///
/// Constructed via `RawIndexResult::build_*` methods. For the
/// [`RSResultKind::Term`] kind, [`RawIndexResult::build_term`] returns a
/// specialized [`RawTermResultBuilder`] with additional setters for
/// term-specific fields.
pub struct RawIndexResultBuilder<'query, R: Ref> {
    doc_id: DocId,
    field_mask: FieldMask,
    freq: u32,
    data: RawResultData<'query, R>,
    weight: f64,
    has_field_expiration: bool,
}

/// Specialized builder for creating [`RawIndexResult`] instances of the
/// [`RSResultKind::Term`] kind.
///
/// Created via [`RawIndexResult::build_term`]. Use [`Self::borrowed_record`]
/// or [`Self::owned_record`] to set the term record data before calling
/// [`Self::build`].
pub struct RawTermResultBuilder<R: Ref> {
    doc_id: DocId,
    field_mask: FieldMask,
    freq: u32,
    weight: f64,
    record: RawTermRecord<R>,
    has_field_expiration: bool,
}

impl<'query, R: Ref> RawIndexResultBuilder<'query, R> {
    /// Set the document ID of this record
    pub const fn doc_id(mut self, doc_id: DocId) -> Self {
        self.doc_id = doc_id;
        self
    }

    /// Set the field mask of this record
    pub const fn field_mask(mut self, field_mask: FieldMask) -> Self {
        self.field_mask = field_mask;
        self
    }

    /// Set the weight of this record
    pub const fn weight(mut self, weight: f64) -> Self {
        self.weight = weight;
        self
    }

    /// Set the frequency of this record
    pub const fn frequency(mut self, frequency: u32) -> Self {
        self.freq = frequency;
        self
    }

    /// Set [`RawIndexResult::has_field_expiration`] for this record
    pub const fn has_field_expiration(mut self, has_field_expiration: bool) -> Self {
        self.has_field_expiration = has_field_expiration;
        self
    }

    /// Create a builder for a virtual index result
    const fn virt() -> Self {
        Self {
            doc_id: 0,
            field_mask: 0,
            freq: 0,
            data: RawResultData::Virtual,
            weight: 0.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for a numeric index result with the given number
    const fn numeric(num: f64) -> Self {
        Self {
            doc_id: 0,
            field_mask: RS_FIELDMASK_ALL,
            freq: 1,
            data: RawResultData::Numeric(num),
            weight: 1.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for a metric index result with the given number
    const fn metric(num: f64) -> Self {
        Self {
            doc_id: 0,
            field_mask: RS_FIELDMASK_ALL,
            freq: 0,
            data: RawResultData::Metric(num),
            weight: 1.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for a sparse vector score result with the given number
    const fn sparse_score(num: f64) -> Self {
        Self {
            doc_id: 0,
            field_mask: RS_FIELDMASK_ALL,
            freq: 0,
            data: RawResultData::SparseScore(num),
            weight: 1.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for an intersection index result with the given capacity
    fn intersect(cap: usize) -> Self {
        Self {
            doc_id: 0,
            field_mask: 0,
            freq: 0,
            data: RawResultData::Intersection(RawAggregateResult::borrowed_with_capacity(cap)),
            weight: 0.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for a union index result with the given capacity
    fn union(cap: usize) -> Self {
        Self {
            doc_id: 0,
            field_mask: 0,
            freq: 0,
            data: RawResultData::Union(RawAggregateResult::borrowed_with_capacity(cap)),
            weight: 0.0,
            has_field_expiration: false,
        }
    }

    /// Create a builder for a hybrid metric index result
    fn hybrid_metric() -> Self {
        Self {
            doc_id: 0,
            field_mask: 0,
            freq: 0,
            data: RawResultData::HybridMetric(RawAggregateResult::owned_with_capacity(2)),
            weight: 1.0,
            has_field_expiration: false,
        }
    }

    /// Build the final [`RawIndexResult`]
    #[inline]
    pub fn build(self) -> RawIndexResult<'query, R> {
        RawIndexResult {
            doc_id: self.doc_id,
            dmd: ptr::null(),
            field_mask: self.field_mask,
            freq: self.freq,
            data: self.data,
            yielded_values: YieldedValues::new(),
            weight: self.weight,
            has_field_expiration: self.has_field_expiration,
        }
    }
}

impl<R: Ref> RawTermResultBuilder<R> {
    /// Create a new term result builder
    const fn new() -> Self {
        Self {
            doc_id: 0,
            field_mask: 0,
            freq: 1,
            weight: 0.0,
            record: RawTermRecord::new(),
            has_field_expiration: false,
        }
    }

    /// Set the document ID of this record
    pub const fn doc_id(mut self, doc_id: DocId) -> Self {
        self.doc_id = doc_id;
        self
    }

    /// Set the field mask of this record
    pub const fn field_mask(mut self, field_mask: FieldMask) -> Self {
        self.field_mask = field_mask;
        self
    }

    /// Set the weight of this record
    pub const fn weight(mut self, weight: f64) -> Self {
        self.weight = weight;
        self
    }

    /// Set the frequency of this record
    pub const fn frequency(mut self, frequency: u32) -> Self {
        self.freq = frequency;
        self
    }

    /// Set [`RawIndexResult::has_field_expiration`] for this record
    pub const fn has_field_expiration(mut self, has_field_expiration: bool) -> Self {
        self.has_field_expiration = has_field_expiration;
        self
    }

    /// Set the term record data with borrowed offsets and an optional query term.
    ///
    /// Produces an [`RawTermRecord::Borrowed`] variant.
    #[inline]
    pub fn borrowed_record(
        mut self,
        term: Option<Box<RSQueryTerm>>,
        offsets: RawOffsetSlice<R>,
    ) -> Self {
        self.record = RawTermRecord::Borrowed {
            term: term.map(SharedQueryTerm::new),
            offsets,
        };
        self
    }

    /// Set the term record data with owned offsets and an optional query term.
    ///
    /// Produces an [`RawTermRecord::Owned`] variant. Use this when the offsets
    /// do not live long enough to be borrowed by the result, such as for
    /// readers that decode offsets from a transient source like a disk page.
    #[inline]
    pub fn owned_record(mut self, term: Option<Box<RSQueryTerm>>, offsets: RSOffsetVector) -> Self {
        self.record = RawTermRecord::Owned {
            term: term.map(SharedQueryTerm::new),
            offsets,
        };
        self
    }

    /// Build the final [`RawIndexResult`]
    #[inline]
    pub fn build<'query>(self) -> RawIndexResult<'query, R> {
        let data = RawResultData::Term(self.record);
        RawIndexResult {
            doc_id: self.doc_id,
            dmd: ptr::null(),
            field_mask: self.field_mask,
            freq: self.freq,
            data,
            yielded_values: YieldedValues::new(),
            weight: self.weight,
            has_field_expiration: self.has_field_expiration,
        }
    }
}

/// The result of an inverted index
///
/// The `R: Ref` parameter selects between [`Active<'index>`] mode (the
/// data references inside this result are valid for `'index` and the
/// inverted index read lock is held) and [`ref_mode::Suspended`] mode
/// (the data references are inert raw pointers that survive lock
/// release/reacquire cycles).
#[cheadergen::config(rename_all = "camelCase")]
#[derive(Debug)]
#[repr(C)]
pub struct RawIndexResult<'query, R: Ref> {
    /// The document ID of the result
    pub doc_id: DocId,

    /// Some metadata about the result document
    pub dmd: *const RSDocumentMetadata,

    /// The aggregate field mask of all the records in this result
    pub field_mask: FieldMask,

    /// The total frequency of all the records in this result
    pub freq: u32,

    /// The actual data of the result
    pub(super) data: RawResultData<'query, R>,

    /// The values the iterators in the AST yielded for this hit.
    ///
    /// Backed by [`ThinVec`](thin_vec::ThinVec) — pointer-sized, no
    /// allocation when empty.
    pub yielded_values: YieldedValues<'query>,

    /// Relative weight for scoring calculations. This is derived from the result's iterator weight
    pub weight: f64,

    /// Whether expiration-aware iterators must verify field-level expiration
    /// (HFE) for this result.
    pub has_field_expiration: bool,
}

/// The [`Active`] instantiation of [`RawIndexResult`].
///
/// This is the only mode that crosses the C boundary today; the suspended
/// counterpart is forthcoming.
#[cheadergen::config(export)]
pub type RSIndexResult<'a> = RawIndexResult<'a, Active<'a>>;

/// The [`Suspended`] instantiation of [`RawIndexResult`].
///
/// A result whose index-backed pointers have been weakened to inert raw
/// pointers, so it can survive inverted-index lock release/reacquire cycles.
/// Its query-pipeline pointers still live under `'query`.
pub type SuspendedIndexResult<'query> = RawIndexResult<'query, Suspended>;

// Compile-time proof that the [`Active`] and [`Suspended`] instantiations of
// [`RawIndexResult`] are layout-identical, which is what makes the
// `transmute`-based [`RSIndexResult::into_suspended`] /
// [`RawIndexResult::<Suspended>::into_active`] conversions sound.
//
// `RawIndexResult` is `#[repr(C)]`, so checking that every field shares an
// identical offset and that each `R`-dependent field type shares an identical
// size pins the layout down completely. If a future change makes the two
// instantiations diverge, this block fails to compile.
const _: () = {
    use std::mem::{align_of, offset_of, size_of};

    type A = RawIndexResult<'static, Active<'static>>;
    type S = RawIndexResult<'static, Suspended>;

    // Every field starts at the same offset.
    assert!(offset_of!(A, doc_id) == offset_of!(S, doc_id));
    assert!(offset_of!(A, dmd) == offset_of!(S, dmd));
    assert!(offset_of!(A, field_mask) == offset_of!(S, field_mask));
    assert!(offset_of!(A, freq) == offset_of!(S, freq));
    assert!(offset_of!(A, data) == offset_of!(S, data));
    assert!(offset_of!(A, yielded_values) == offset_of!(S, yielded_values));
    assert!(offset_of!(A, weight) == offset_of!(S, weight));

    // The only `R`-dependent field is `data`; check its two instantiations
    // have identical size. The `yielded_values` field does not depend on `R` (its
    // `RLookupKey` lives under `'query`, never weakened), so it is the same
    // `YieldedValues<'static>` type on both sides — nothing to assert there.
    assert!(
        size_of::<RawResultData<'static, Active<'static>>>()
            == size_of::<RawResultData<'static, Suspended>>()
    );

    // Whole-struct backstop: equal total size + alignment.
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'a> PartialEq for RSIndexResult<'a> {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            doc_id,
            dmd,
            field_mask,
            freq,
            data,
            yielded_values,
            weight,
            has_field_expiration,
        } = self;
        let Self {
            doc_id: o_doc_id,
            dmd: o_dmd,
            field_mask: o_field_mask,
            freq: o_freq,
            data: o_data,
            yielded_values: o_yielded_values,
            weight: o_weight,
            has_field_expiration: o_has_field_expiration,
        } = other;
        doc_id == o_doc_id
            && dmd == o_dmd
            && field_mask == o_field_mask
            && freq == o_freq
            && data == o_data
            && yielded_values == o_yielded_values
            && weight == o_weight
            && has_field_expiration == o_has_field_expiration
    }
}

impl<'a> Default for RSIndexResult<'a> {
    fn default() -> Self {
        Self::build_virt().build()
    }
}

impl<'a> RSIndexResult<'a> {
    /// Iterate over the query terms with strings under this result, in depth-first child order.
    ///
    /// Only unions and intersections are traversed; a term without a string
    /// ([`RSQueryTerm::as_bytes`] returns `None`) is skipped. A term reached through several
    /// children is yielded once per occurrence.
    pub fn matched_terms<'result>(&'result self) -> impl Iterator<Item = &'result RSQueryTerm> {
        let mut root = Some(self);
        let mut stack: Vec<RSAggregateResultIter<'result>> = Vec::new();
        std::iter::from_fn(move || {
            loop {
                let node = match root.take() {
                    Some(node) => node,
                    None => match stack.last_mut()?.next() {
                        Some(node) => node,
                        None => {
                            stack.pop();
                            continue;
                        }
                    },
                };
                match &node.data {
                    RawResultData::Union(agg) | RawResultData::Intersection(agg) => {
                        stack.push(agg.iter());
                    }
                    RawResultData::Term(record) => {
                        if let Some(term) =
                            record.query_term().filter(|term| term.as_bytes().is_some())
                        {
                            return Some(term);
                        }
                    }
                    _ => {}
                }
            }
        })
    }

    /// Fill `terms` with the query terms under this result that carry a
    /// [`yield_target`](RSQueryTerm::yield_target): each such term goes to the
    /// entry of `terms` at its
    /// [`yield_request_idx`](query_term::YieldTarget::yield_request_idx),
    /// if the entry is still empty. Terms without one, or whose request is past
    /// the end of `terms`, are skipped.
    ///
    /// Records are visited depth-first, each aggregate's children in the order
    /// it holds them. A union orders its children by its own iteration state,
    /// not by the query, so when several marked records share an index (a
    /// document matching more than one value of `{a|b}`) which one fills it is
    /// not specified.
    pub fn collect_loaded_terms<'s>(&'s self, terms: &mut [Option<&'s RSQueryTerm>]) {
        match &self.data {
            RawResultData::Term(record) => {
                let Some(term) = record.query_term() else {
                    return;
                };
                if let Some(entry @ None) = term
                    .yield_target()
                    .and_then(|target| terms.get_mut(target.yield_request_idx as usize))
                {
                    *entry = Some(term);
                }
            }
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => {
                for i in 0..agg.len() {
                    if let Some(child) = agg.get(i) {
                        child.collect_loaded_terms(terms);
                    }
                }
            }
            RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => {}
        }
    }
}

impl<'a> RSIndexResult<'a> {
    /// Convert this active result into its [`Suspended`] counterpart.
    pub const fn into_suspended(self) -> RawIndexResult<'a, Suspended> {
        // SAFETY: `RawIndexResult<'a, Active<'a>>` and `RawIndexResult<'a, Suspended>`
        // are layout-identical (enforced by the `const _` assertion block above).
        // Going Active -> Suspended is a widening transition: it only loosens
        // validity invariants (the index-backed `'a`-bound references become inert
        // raw pointers; the `'query`-bound query pointers are unchanged), so it is
        // sound. `transmute` moves `self`, so no destructor runs on the
        // logically-moved bytes.
        unsafe { std::mem::transmute(self) }
    }

    /// Convert the active result at `slot` into its suspended form in place,
    /// reusing the same slot so the surrounding allocation is never moved.
    ///
    /// This is the inverse of [`RawIndexResult::into_active_in_place`]. Because
    /// [`into_suspended`](Self::into_suspended) only *loosens* validity, this
    /// conversion has no lifetime or pointee precondition — the only obligations
    /// are the raw-pointer ones below.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that:
    ///
    /// 1. `slot` is aligned and points to an initialized [`RSIndexResult`].
    /// 2. `slot` must be unaliased for the duration of the call: no other
    ///    reference or pointer may be used to access the slot while this runs,
    ///    since the value is moved out and written back through `slot` alone.
    pub const unsafe fn into_suspended_in_place(
        slot: NonNull<Self>,
    ) -> NonNull<RawIndexResult<'a, Suspended>> {
        // SAFETY: `slot` is valid for reads and aligned (caller contract); `read`
        // moves the value out without dropping, leaving the slot logically uninit
        // until the `write` below re-initializes it.
        let active = unsafe { slot.read() };
        // Safe widening conversion — consumes the moved-out value.
        let suspended = active.into_suspended();
        let slot = slot.cast::<RawIndexResult<'a, Suspended>>();
        // SAFETY: `slot` is valid for writes and aligned; `Active<'a>` and
        // `Suspended` are layout-identical, so `Suspended` fits the slot exactly.
        // `write` does not drop the old bits — correct, `read` already moved them
        // out. Net drops across this fn: zero.
        unsafe { slot.write(suspended) };
        slot
    }
}

impl<'query> RawIndexResult<'query, Suspended> {
    /// Convert this suspended result back to an [`Active`] counterpart
    /// covering lifetime `'a`.
    ///
    /// Layout-compatibility is the same as for [`RSIndexResult::into_suspended`];
    /// this is the inverse direction. Promoting `Suspended` to `Active<'a>`
    /// narrows validity (asserting that every index-backed pointer inside this
    /// result is dereferenceable for `'a`), so the call is `unsafe`.
    ///
    /// # Invariants
    ///
    /// `into_active` never panics.
    ///
    /// # Safety
    ///
    /// This promotion only re-validates the **index-backed** pointers — the
    /// ones that were weakened when the result was suspended. The caller must
    /// guarantee that all of the following hold for the entire chosen lifetime
    /// `'a`:
    ///
    /// 1. Every index-backed slice pointer is valid for reads of its **entire
    ///    stored length**, with provenance covering the whole region — namely a
    ///    term record's offset slice ([`RawOffsetSlice`]), whose `*const u8`
    ///    must cover all `len` bytes.
    /// 2. No concurrent writer aliases any pointer covered by (1).
    /// 3. Every aggregate child pointer is itself valid for reads for `'a`: the
    ///    [`SharedPtr`](ref_mode::SharedPtr)/`Box` entry for each child of a
    ///    union / intersection / hybrid-metric result. The `SharedPtr` children
    ///    are index-mode and were weakened to raw pointers on suspension, so a
    ///    safe `RawAggregateResult::get` dereferences them; the caller must
    ///    ensure the child allocation was neither moved nor freed while
    ///    suspended before it is reached.
    /// 4. Conditions (1)–(3) hold recursively for every such child result.
    ///
    /// Typically the caller upholds these by holding the inverted-index read
    /// lock for the whole of `'a`, so that neither GC nor a writer can free or
    /// relocate a backing block; this method makes no specific lock assumption.
    ///
    /// Note that (1) is strictly stronger than per-pointee validity: a pointer
    /// valid for a single `u8` does *not* satisfy it. If a GC cycle has freed
    /// or relocated the backing block, the slice tail may be stale, and a safe
    /// call such as `RSOffsetSlice::as_bytes` (or anything built on it) would
    /// then read invalid memory — undefined behaviour reached through entirely
    /// safe code.
    ///
    /// The **query-pipeline** pointers — the `RLookupKey` in [`Self::yielded_values`]
    /// and a term record's borrowed query term — are *not* part of this
    /// obligation. They live under `'query`, were never weakened by
    /// suspension, and the `'query: 'a` bound guarantees they remain valid for
    /// all of `'a` independently of any lock.
    ///
    /// The document-metadata pointer ([`Self::dmd`]) is likewise **not** a
    /// precondition of this call. It is a lifetime-erased `*const` that this
    /// promotion carries through unchanged — it is never narrowed to a reference,
    /// and no safe method on the resulting [`Active`] value dereferences it. Its
    /// validity is the responsibility of whoever dereferences it, at the point of
    /// use (C under the inverted-index read lock, or explicit `unsafe` Rust), not
    /// of `into_active`.
    pub const unsafe fn into_active<'a>(self) -> RawIndexResult<'a, Active<'a>>
    where
        'query: 'a,
    {
        // SAFETY: layout-identical (see the `const _` assertion block above).
        // Narrowing the validity of the index-backed pointers from raw-pointer
        // to `&'a`-style references is sound under the caller's contract
        // documented on this method; the query-pipeline pointers are already
        // valid for `'a` thanks to the `'query: 'a` bound. `transmute` moves
        // `self`, so no destructor runs on the logically-moved bytes.
        unsafe { std::mem::transmute(self) }
    }

    /// Convert the suspended result at `slot` into its active form in place,
    /// reusing the same slot so the surrounding allocation is never moved.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that:
    ///
    /// 1. `slot` is aligned and points to an initialized
    ///    [`RawIndexResult`] in the [`Suspended`] state.
    /// 2. `slot` must be unaliased for the duration of the call: no other
    ///    reference or pointer may be used to access the slot while this runs,
    ///    since the value is moved out and written back through `slot` alone.
    /// 3. The safety preconditions of [`RawIndexResult::into_active`] must hold
    ///    for the chosen lifetime `'a`.
    pub const unsafe fn into_active_in_place<'a>(slot: NonNull<Self>) -> NonNull<RSIndexResult<'a>>
    where
        'query: 'a,
    {
        // SAFETY: `slot` is valid for reads and aligned (caller contract); `read`
        // moves the value out without dropping, leaving the slot logically uninit
        // until the `write` below re-initializes it.
        let suspended = unsafe { slot.read() };
        // SAFETY: `into_active`'s preconditions for `'a` are guaranteed by our
        // caller (forwarded via this fn's `# Safety`); consumes the moved-out value.
        let active: RSIndexResult<'a> = unsafe { suspended.into_active() };
        let slot = slot.cast::<RSIndexResult<'a>>();
        // SAFETY: `slot` is valid for writes and aligned; sizes/aligns asserted equal
        // above, so `Active<'a>` fits the slot exactly. `write` does not drop the old
        // bits — correct, `read` already moved them out. Net drops across this fn: zero.
        unsafe { slot.write(active) };
        slot
    }
}

impl<'query, R: Ref> RawIndexResult<'query, R> {
    /// Create a builder for a virtual index result
    pub const fn build_virt() -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::virt()
    }

    /// Create a builder for a numeric index result with the given number
    pub const fn build_numeric(num: f64) -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::numeric(num)
    }

    /// Create a builder for a metric index result with the given number
    pub const fn build_metric(num: f64) -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::metric(num)
    }

    /// Create a builder for a sparse vector score result with the given number
    pub const fn build_sparse_score(num: f64) -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::sparse_score(num)
    }

    /// Create a builder for an intersection index result with the given capacity
    pub fn build_intersect(cap: usize) -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::intersect(cap)
    }

    /// Create a builder for a union index result with the given capacity
    pub fn build_union(cap: usize) -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::union(cap)
    }

    /// Create a builder for a hybrid metric index result
    pub fn build_hybrid_metric() -> RawIndexResultBuilder<'query, R> {
        RawIndexResultBuilder::hybrid_metric()
    }

    /// Create a specialized builder for a term index result
    pub const fn build_term() -> RawTermResultBuilder<R> {
        RawTermResultBuilder::new()
    }

    /// Get the kind of this index result
    pub const fn kind(&self) -> RSResultKind {
        self.data.kind()
    }

    /// Reset an aggregate result for reuse, clearing children, frequency,
    /// field mask, and yielded values.
    pub fn reset_aggregate(&mut self) {
        self.doc_id = 0;
        self.freq = 0;
        self.field_mask = 0;
        match &mut self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => agg.reset(),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => {}
        }
        self.yielded_values.reset();
    }

    /// Get the numeric value of this record without checking its kind. The caller must ensure
    /// that this is a numeric record, else invoking this method will cause undefined behavior.
    ///
    /// # Safety
    ///
    /// 1. `Self::is_numeric()` must return `true` for `self`.
    pub unsafe fn as_numeric_unchecked(&self) -> f64 {
        debug_assert!(
            self.is_numeric(),
            "Invariant violation: `as_numeric_unchecked` was invoked on a non-numeric `RawIndexResult` \
             instance that didn't actually contain a numeric. It was a {}",
            self.kind()
        );

        match &self.data {
            RawResultData::Numeric(numeric)
            | RawResultData::Metric(numeric)
            | RawResultData::SparseScore(numeric) => *numeric,
            RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::HybridMetric(_) => {
                // SAFETY: unreachable because of safety condition 1
                unsafe { std::hint::unreachable_unchecked() }
            }
        }
    }

    /// Get a mutable reference to the numeric value of this record without checking its kind.
    /// The caller must ensure that this is a numeric record, else invoking this method will cause
    /// undefined behavior.
    ///
    /// # Safety
    ///
    /// 1. `Self::is_numeric()` must return `true` for `self`.
    pub unsafe fn as_numeric_unchecked_mut(&mut self) -> &mut f64 {
        debug_assert!(
            self.is_numeric(),
            "Invariant violation: `as_numeric_unchecked_mut` was invoked on a non-numeric `RawIndexResult` \
             instance that didn't actually contain a numeric. It was a {}",
            self.kind()
        );

        match &mut self.data {
            RawResultData::Numeric(numeric)
            | RawResultData::Metric(numeric)
            | RawResultData::SparseScore(numeric) => numeric,
            RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::HybridMetric(_) => {
                // SAFETY: unreachable because of safety condition 1
                unsafe { std::hint::unreachable_unchecked() }
            }
        }
    }

    /// Get this record as a numeric record if possible. If the record is not numeric, returns
    /// `None`.
    pub const fn as_numeric(&self) -> Option<f64> {
        match &self.data {
            RawResultData::Numeric(numeric)
            | RawResultData::Metric(numeric)
            | RawResultData::SparseScore(numeric) => Some(*numeric),
            RawResultData::HybridMetric(_)
            | RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Term(_)
            | RawResultData::Virtual => None,
        }
    }

    /// Get this record as a mutable numeric record if possible. If the record is not numeric,
    /// returns `None`.
    pub const fn as_numeric_mut(&mut self) -> Option<&mut f64> {
        match &mut self.data {
            RawResultData::Numeric(numeric)
            | RawResultData::Metric(numeric)
            | RawResultData::SparseScore(numeric) => Some(numeric),
            RawResultData::HybridMetric(_)
            | RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Term(_)
            | RawResultData::Virtual => None,
        }
    }

    /// Get a reference to the term record of this index result without checking its kind. The caller
    /// must ensure that this is a term record, else invoking this method will cause undefined
    /// behavior.
    ///
    /// # Safety
    ///
    /// 1. `Self::is_term()` must return `true` for `self`.
    pub unsafe fn as_term_unchecked_mut(&mut self) -> &mut RawTermRecord<R> {
        debug_assert!(
            self.is_term(),
            "Invariant violation: `as_term_unchecked_mut` was invoked on a non-term `RawIndexResult` \
             instance that didn't actually contain a term. It was a {}",
            self.kind()
        );

        match &mut self.data {
            RawResultData::Term(term) => term,
            RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_)
            | RawResultData::HybridMetric(_) => {
                // SAFETY: unreachable because of safety condition 1
                unsafe { std::hint::unreachable_unchecked() }
            }
        }
    }

    /// Get this record as a term record if possible. If the record is not term, returns
    /// `None`.
    pub const fn as_term(&self) -> Option<&RawTermRecord<R>> {
        match &self.data {
            RawResultData::Term(term) => Some(term),
            RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_)
            | RawResultData::HybridMetric(_) => None,
        }
    }

    /// Get this record as a mutable term record if possible. If the record is not term, returns
    /// `None`.
    pub const fn as_term_mut(&mut self) -> Option<&mut RawTermRecord<R>> {
        match &mut self.data {
            RawResultData::Term(term) => Some(term),
            RawResultData::Union(_)
            | RawResultData::Intersection(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_)
            | RawResultData::HybridMetric(_) => None,
        }
    }

    /// Get the aggregate result associated with this record
    /// **without checking the discriminant**.
    ///
    /// # Safety
    ///
    /// 1. `Self::is_aggregate` must return `true` for `self`.
    pub unsafe fn as_aggregate_unchecked(&self) -> Option<&RawAggregateResult<'query, R>> {
        debug_assert!(
            self.is_aggregate(),
            "Invariant violation: `as_aggregate_unchecked` was invoked on an `IndexResult` \
            instance that didn't actually contain an aggregate! It was a {}",
            self.kind()
        );
        match &self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => Some(agg),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => {
                // SAFETY:
                // - Thanks to safety precondition 1., we'll never reach this statement.
                unsafe { std::hint::unreachable_unchecked() }
            }
        }
    }

    /// Get this record as an aggregate result if possible. If the record is not an aggregate,
    /// returns `None`.
    pub const fn as_aggregate(&self) -> Option<&RawAggregateResult<'query, R>> {
        match &self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => Some(agg),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => None,
        }
    }

    /// Get this record as a mutable aggregate result if possible. If the record is not an
    /// aggregate, returns `None`.
    pub const fn as_aggregate_mut(&mut self) -> Option<&mut RawAggregateResult<'query, R>> {
        match &mut self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => Some(agg),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => None,
        }
    }

    /// Get the mutable aggregate result associated with this record
    /// **without checking the discriminant**.
    ///
    /// # Safety
    ///
    /// 1. `Self::is_aggregate` must return `true` for `self`.
    pub unsafe fn as_aggregate_mut_unchecked(
        &mut self,
    ) -> Option<&mut RawAggregateResult<'query, R>> {
        debug_assert!(
            self.is_aggregate(),
            "Invariant violation: `as_aggregate_mut_unchecked` was invoked on an `IndexResult` \
            instance that didn't actually contain an aggregate! It was a {}",
            self.kind()
        );
        match &mut self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => Some(agg),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => {
                // SAFETY:
                // - Thanks to safety precondition 1., we'll never reach this statement.
                unsafe { std::hint::unreachable_unchecked() }
            }
        }
    }

    /// True if this is an aggregate kind
    pub const fn is_aggregate(&self) -> bool {
        matches!(
            self.data,
            RawResultData::Intersection(_)
                | RawResultData::Union(_)
                | RawResultData::HybridMetric(_)
        )
    }

    /// True if this is a numeric kind
    const fn is_numeric(&self) -> bool {
        matches!(
            self.data,
            RawResultData::Numeric(_) | RawResultData::Metric(_) | RawResultData::SparseScore(_)
        )
    }

    /// True if this is a term kind
    pub const fn is_term(&self) -> bool {
        matches!(self.data, RawResultData::Term(_))
    }

    /// Returns a mutable reference to the yielded values.
    pub const fn yielded_values_mut(&mut self) -> &mut YieldedValues<'query> {
        &mut self.yielded_values
    }

    /// Returns a reference to the yielded values.
    pub const fn yielded_values(&self) -> &YieldedValues<'query> {
        &self.yielded_values
    }

    /// Is this result some copy type
    pub const fn is_copy(&self) -> bool {
        match self.data {
            RawResultData::Union(RawAggregateResult::Owned(_))
            | RawResultData::Intersection(RawAggregateResult::Owned(_))
            | RawResultData::HybridMetric(RawAggregateResult::Owned(_))
            | RawResultData::Term(RawTermRecord::Owned { .. }) => true,
            RawResultData::Union(RawAggregateResult::Borrowed(_))
            | RawResultData::Intersection(RawAggregateResult::Borrowed(_))
            | RawResultData::HybridMetric(RawAggregateResult::Borrowed(_))
            | RawResultData::Term(RawTermRecord::Borrowed { .. })
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => false,
        }
    }
}

impl<'a> RSIndexResult<'a> {
    /// Returns `true` when the term positions in this result satisfy the given
    /// proximity constraints.
    ///
    /// - `max_slop`: maximum allowed number of non-matched token slots between
    ///   consecutive terms. `None` disables the check entirely.
    /// - `in_order`: when `true`, terms must appear in the same order as the
    ///   child iterators.
    ///
    /// Returns `true` when `self` is not an aggregate, has ≤ 1 child, or ≤ 1
    /// child has meaningful offsets.
    ///
    /// # Preconditions
    ///
    /// At least one of `max_slop` or `in_order` must impose a constraint:
    /// `max_slop.is_some() || in_order` must hold.  If neither is set, the result
    /// is trivially `true` for every input and the call is pointless; callers are
    /// expected to short-circuit that case before invoking this function.
    pub fn is_within_range(&self, max_slop: Option<u32>, in_order: bool) -> bool {
        proximity::is_within_range(self, max_slop, in_order)
    }

    /// Debug-only assertion that `self.data == other.data`.
    ///
    /// This is a no-op in release builds.
    #[track_caller]
    pub fn assert_data(&self, other: &Self) {
        debug_assert_eq!(self.data, other.data);
    }

    /// If this is an aggregate result, then add a child to it. Also updates the following of this
    /// record:
    /// - `doc_id` is set to the child's doc_id (inherits, not accumulated)
    /// - `freq` is accumulated (`+=`) from the child's frequency
    /// - `field_mask` is OR'd with the child's field mask
    /// - `child_yielded_values` are concatenated (moved) into this result's yielded values
    ///
    /// If this is not an aggregate result, then nothing happens. Use [`Self::is_aggregate()`] first
    /// to make sure this is an aggregate result.
    ///
    /// The caller must drain the child's yielded values via
    /// `std::mem::take(&mut child.yielded_values)` before calling this method, and pass them as
    /// `child_yielded_values`.
    ///
    /// # Panics
    ///
    /// If this is an aggregate result that *owns* its children, which cannot take a
    /// borrowed one. Use [`Self::push_boxed`] for those, or ask
    /// [`Self::is_copy`] which kind this is.
    ///
    /// # Safety
    ///
    /// The given `child` has to stay valid for the lifetime of this index result. Else reading
    /// from this result will cause undefined behaviour.
    pub fn push_borrowed(
        &mut self,
        child: &'a RSIndexResult<'a>,
        mut child_yielded_values: YieldedValues<'a>,
    ) {
        debug_assert!(
            child.yielded_values.is_empty(),
            "child yielded values must be drained by caller via std::mem::take()"
        );
        if !self.is_aggregate() {
            return;
        }

        self.doc_id = child.doc_id;
        self.freq += child.freq;
        self.field_mask |= child.field_mask;

        if !child_yielded_values.is_empty() {
            self.yielded_values.concat(&mut child_yielded_values);
        }

        if let Some(agg) = self.as_aggregate_mut() {
            agg.as_borrowed_mut()
                .expect("Cannot push a borrowed child to an owned aggregate result")
                .push_borrowed(child);
        }
    }

    /// Get a child at the given index if this is an aggregate record. Returns `None` if this is not
    /// an aggregate record or if the index is out-of-bounds.
    pub fn get(&self, index: usize) -> Option<&RSIndexResult<'a>> {
        match &self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => agg.get(index),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => None,
        }
    }

    /// Create a copy of this index result that owns its offsets and shares ownership of its
    /// query terms.
    ///
    /// The copy borrows no term or offsets from `self`: it stays valid after `self` is
    /// dropped, and after the iterators holding the terms `self` points at are dropped. It
    /// still shares the [`yielded_values`](Self::yielded_values) keys, which belong to the query and are
    /// what the returned `'a` stands for, and the [`dmd`](Self::dmd) pointer, which it neither
    /// owns nor releases.
    pub fn to_owned(&self) -> RSIndexResult<'a> {
        RawIndexResult {
            doc_id: self.doc_id,
            dmd: self.dmd,
            field_mask: self.field_mask,
            freq: self.freq,
            data: self.data.to_owned(),
            yielded_values: self.yielded_values.clone(),
            weight: self.weight,
            has_field_expiration: self.has_field_expiration,
        }
    }

    /// If this is an aggregate result, then add a heap owned child to it. Also updates the
    /// following of this record:
    /// - The document ID will inherit the new child added
    /// - The child's frequency will contribute to this result
    /// - The child's field mask will contribute to this result's field mask
    /// - If the child has yielded values, then they will be concatenated to this result's own
    ///
    /// If this is not an aggregate result, then nothing happens. Use [`Self::is_aggregate()`] first
    /// to make sure this is an aggregate result.
    ///
    /// # Panics
    ///
    /// If this is an aggregate result that *borrows* its children, which cannot take
    /// ownership of one. Use [`Self::push_borrowed`] for those, or ask
    /// [`Self::is_copy`] which kind this is.
    pub fn push_boxed(&mut self, mut child: Box<RSIndexResult<'a>>) {
        if !self.is_aggregate() {
            return;
        }

        self.doc_id = child.doc_id;
        self.freq += child.freq;
        self.field_mask |= child.field_mask;

        let mut child_yielded_values = std::mem::take(&mut child.yielded_values);
        if !child_yielded_values.is_empty() {
            self.yielded_values.concat(&mut child_yielded_values);
        }

        if let Some(agg) = self.as_aggregate_mut() {
            agg.as_owned_mut()
                .expect("Cannot push an owned child to a borrowed aggregate result")
                .push_boxed(child);
        }
    }

    /// Get a mutable reference to the child at the given index, if it is an aggregate record.
    /// `None` is returned if this is not an aggregate record or if the index is out-of-bounds.
    ///
    /// # Panics
    ///
    /// If this is an aggregate record that *borrows* its children: those are shared
    /// with whoever owns them, so only an
    /// [`Owned`](RawAggregateResult::Owned) aggregate can hand out a `&mut` to one.
    pub fn get_mut(&mut self, index: usize) -> Option<&mut Self> {
        match &mut self.data {
            RawResultData::Union(agg)
            | RawResultData::Intersection(agg)
            | RawResultData::HybridMetric(agg) => agg
                .as_owned_mut()
                .expect("Cannot get a mutable reference to a borrowed aggregate result")
                .get_mut(index),
            RawResultData::Term(_)
            | RawResultData::Virtual
            | RawResultData::Numeric(_)
            | RawResultData::Metric(_)
            | RawResultData::SparseScore(_) => None,
        }
    }
}
