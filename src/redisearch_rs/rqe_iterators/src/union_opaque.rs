/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Dynamic dispatch wrapper over the concrete union variants.
//!
//! [`UnionOpaque`] is the type that sits behind every
//! [`RQEIteratorWrapper`] produced by the
//! FFI `NewUnionIterator` constructor. It holds one of the five concrete
//! union variants and forwards every [`RQEIterator`] call via match dispatch.
//!
//! This module lives in `rqe_iterators` (rather than in the FFI bridge crate)
//! so that [`c2rust::CRQEIterator`](crate::c2rust::CRQEIterator) can recover
//! the wrapper via
//! [`ref_from_header_ptr`](crate::interop::RQEIteratorWrapper::ref_from_header_ptr)
//! and call methods such as [`UnionOpaque::num_children_active`] directly,
//! without going through a C FFI trampoline.

use crate::score_bound::BoundComposition;
use crate::utils::TimeoutContext;
use std::ffi::CStr;
use std::ptr::NonNull;

use ffi::QueryIterator;
use index_result::RSIndexResult;
use query_types::QueryNodeType;
use ref_mode::{Active, Ref, Suspended};
use rqe_core::DocId;

use crate::{
    IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome, UnionFullFlat,
    c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    union_flat::RawUnionFlat,
    union_heap::RawUnionHeap,
    union_trimmed::RawUnionTrimmed,
};

use index_spec::IndexSpecReadGuard;

/// Enum holding all possible union iterator variants, parameterised over a
/// [`Ref`] mode. See [`UnionVariant`] for the [`Active`] instantiation.
///
/// # Invariants
///
/// 1. **Layout compatibility across the payload swap.** `RawUnionVariant` is a
///    `#[repr(C)]` enum, so its tag encoding and every payload's offset depend
///    only on the sizes and alignments of *all* its payloads. Every payload that
///    transitions is layout-identical across modes, which the slot helpers
///    that rewrite it ([`suspend_child_slot_in_place`] /
///    [`resume_child_slot_in_place`]) enforce at compile time.
///    A [`Trimmed`](Self::Trimmed) resume aborts without a slot helper, so
///    [`RawUnionOpaque`]'s [`resume`](RQESuspendedIterator::resume) checks that
///    payload with [`assert_layout_compatible`]. Hence
///    `RawUnionVariant<Active, I>` and `RawUnionVariant<Suspended, I::Suspended>`
///    are layout-identical, and a payload rewritten in place keeps its tag.
///
/// [`suspend_child_slot_in_place`]: crate::boxed::suspend_child_slot_in_place
/// [`resume_child_slot_in_place`]: crate::boxed::resume_child_slot_in_place
/// [`assert_layout_compatible`]: crate::boxed::assert_layout_compatible
#[repr(C)]
pub enum RawUnionVariant<'query, Rf: Ref, I> {
    FlatFull(RawUnionFlat<'query, Rf, I, false>),
    FlatQuick(RawUnionFlat<'query, Rf, I, true>),
    HeapFull(RawUnionHeap<'query, Rf, I, false>),
    HeapQuick(RawUnionHeap<'query, Rf, I, true>),
    Trimmed(RawUnionTrimmed<'query, Rf, I>),
}

/// Alias for an [`Active`] [`RawUnionVariant`] — the only instantiation
/// with a callable surface today.
pub type UnionVariant<'index, I> = RawUnionVariant<'index, Active<'index>, I>;

// Compile-time proof of invariant 1 on `RawUnionVariant`, for a representative
// concrete child.
//
// There is no per-variant `offset_of!`: naming an enum variant's field in
// `offset_of!` is still unstable.
const _: () = {
    use crate::Wildcard;
    use std::mem::{align_of, size_of};
    type AChild = Wildcard<'static>;
    type SChild = <Wildcard<'static> as RQEIterator<'static>>::Suspended;
    type A = RawUnionVariant<'static, Active<'static>, AChild>;
    type S = RawUnionVariant<'static, Suspended, SChild>;
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'index, I: RQEIterator<'index>> UnionVariant<'index, I> {
    /// Converts this variant in place to [`UnionVariant::Trimmed`], switching
    /// to unsorted sequential-read mode.
    ///
    /// # Panics
    ///
    /// Panics if the variant has fewer than 3 children.
    pub fn trim(&mut self, limit: usize, asc: bool) {
        // We need ownership of the inner value to call `into_trimmed`.
        // `FlatFull` with an empty Vec is a cheap, valid placeholder that is
        // immediately overwritten on success.
        let placeholder = Self::FlatFull(UnionFullFlat::new(Vec::new()));
        let prev = std::mem::replace(self, placeholder);
        let trimmed = match prev {
            Self::FlatFull(u) => u.into_trimmed(limit, asc),
            Self::FlatQuick(u) => u.into_trimmed(limit, asc),
            Self::HeapFull(u) => u.into_trimmed(limit, asc),
            Self::HeapQuick(u) => u.into_trimmed(limit, asc),
            Self::Trimmed(u) => u.into_trimmed(limit, asc),
        };
        match trimmed {
            Some(t) => *self = Self::Trimmed(t),
            // Should not happen: `trim_union_iterator` guards on >= 3 children.
            None => unreachable!("trim called with fewer than 3 children"),
        }
    }
}

// Delegate to the inner variant by shared reference.
macro_rules! delegate_variant_ref {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match &$self.variant {
            RawUnionVariant::FlatFull(it) => it.$method($($arg),*),
            RawUnionVariant::FlatQuick(it) => it.$method($($arg),*),
            RawUnionVariant::HeapFull(it) => it.$method($($arg),*),
            RawUnionVariant::HeapQuick(it) => it.$method($($arg),*),
            RawUnionVariant::Trimmed(it) => it.$method($($arg),*),
        }
    };
}

// Delegate to the inner variant by mutable reference.
macro_rules! delegate_variant_ref_mut {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match &mut $self.variant {
            UnionVariant::FlatFull(it) => it.$method($($arg),*),
            UnionVariant::FlatQuick(it) => it.$method($($arg),*),
            UnionVariant::HeapFull(it) => it.$method($($arg),*),
            UnionVariant::HeapQuick(it) => it.$method($($arg),*),
            UnionVariant::Trimmed(it) => it.$method($($arg),*),
        }
    };
}

/// FFI-facing union iterator holding the Rust variant and C-visible metadata
/// (query node type, query string) used by profile printing.
///
/// Parameterised over a [`Ref`] mode — see [`UnionOpaque`] for the
/// [`Active`] instantiation that implements [`RQEIterator`].
///
/// # Invariants
///
/// 1. **Layout compatibility across the variant swap.** `RawUnionOpaque` is
///    `#[repr(C)]` over a [`RawUnionVariant`] (layout-identical across modes by
///    its own invariant 1) and the `Rf`-free [`query_node_type`](Self::query_node_type)
///    and [`query_string`](Self::query_string). So
///    `RawUnionOpaque<Active, I>` and `RawUnionOpaque<Suspended, I::Suspended>`
///    are layout-identical, which is what lets
///    [`suspend`](RQEIterator::suspend) /
///    [`resume`](RQESuspendedIterator::resume) reuse the allocation.
#[repr(C)]
pub struct RawUnionOpaque<'query, Rf: Ref, I> {
    pub variant: RawUnionVariant<'query, Rf, I>,
    pub query_node_type: QueryNodeType,
    /// Borrowed C string describing the query (e.g. the search term), or
    /// [`None`] when the union has no associated query string.
    ///
    /// The string is owned by the query AST, not the index, so it borrows for
    /// `'query` rather than through `Rf`: it stays borrow-checked while the
    /// union is suspended, and needs no re-validation on resume.
    pub query_string: Option<&'query CStr>,
}

/// Alias for an [`Active`] [`RawUnionOpaque`] — the only instantiation
/// with an [`RQEIterator`] impl today.
pub type UnionOpaque<'index, I> = RawUnionOpaque<'index, Active<'index>, I>;

// Compile-time proof of invariant 1 on `RawUnionOpaque`, for a representative
// concrete child.
const _: () = {
    use crate::Wildcard;
    use std::mem::{align_of, offset_of, size_of};
    type AChild = Wildcard<'static>;
    type SChild = <Wildcard<'static> as RQEIterator<'static>>::Suspended;
    type A = RawUnionOpaque<'static, Active<'static>, AChild>;
    type S = RawUnionOpaque<'static, Suspended, SChild>;
    assert!(offset_of!(A, variant) == offset_of!(S, variant));
    assert!(offset_of!(A, query_node_type) == offset_of!(S, query_node_type));
    assert!(offset_of!(A, query_string) == offset_of!(S, query_string));
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'query, Rf: Ref, I> RawUnionOpaque<'query, Rf, I> {
    /// Returns the total number of children (including exhausted ones).
    pub const fn num_children_total(&self) -> usize {
        delegate_variant_ref!(self, num_children_total)
    }

    /// Returns the number of currently active (non-exhausted) children.
    pub const fn num_children_active(&self) -> usize {
        delegate_variant_ref!(self, num_children_active)
    }

    /// Returns a shared reference to the child at `idx` (across all children).
    /// Returns [`None`] if the index is out of range.
    pub fn child_at(&self, idx: usize) -> Option<&I> {
        delegate_variant_ref!(self, child_at, idx)
    }

    /// Returns every child still held, skipping removed ones.
    pub fn children(&self) -> Vec<&I> {
        delegate_variant_ref!(self, children)
    }
}

impl<'index, I: RQEIterator<'index>> UnionOpaque<'index, I> {
    /// Set the weight on the union's aggregate result.
    /// Must be called before the first read/skip.
    pub fn set_result_weight(&mut self, weight: f64) {
        if let Some(result) = self.current() {
            result.weight = weight;
        }
    }

    /// Returns a mutable iterator over all children (including exhausted ones).
    pub fn children_mut(&mut self) -> Box<dyn Iterator<Item = &mut I> + '_> {
        match &mut self.variant {
            UnionVariant::FlatFull(it) => Box::new(it.children_mut()),
            UnionVariant::FlatQuick(it) => Box::new(it.children_mut()),
            UnionVariant::HeapFull(it) => Box::new(it.children_mut()),
            UnionVariant::HeapQuick(it) => Box::new(it.children_mut()),
            UnionVariant::Trimmed(it) => Box::new(it.children_mut()),
        }
    }
}

/// Trim the union behind `it` to the children needed for the first `limit`
/// results in `asc` order, then switch it to unsorted sequential-read mode.
///
/// A union with fewer than 3 children is left as is, so it keeps its sorted
/// variant and can still skip to a document id.
///
/// # Safety
///
/// 1. `it` must be the header of a live [`RQEIteratorWrapper`] around a
///    [`UnionOpaque`] over [`CRQEIterator`] children, created via
///    [`RQEIteratorWrapper::boxed_new`] or
///    [`RQEIteratorWrapper::boxed_new_compound`]. A header reporting
///    [`IteratorType::Union`] is not enough: an [`IndexLoad`](crate::index_load::IndexLoad)
///    decorator reports its child's union type too.
/// 2. Nothing else may access the iterator for the duration of the call.
/// 3. The iterator must not be suspended, and the index data its children
///    read stays valid for the duration of the call: trimming reads each
///    child's estimate.
pub unsafe fn trim_union_iterator(it: NonNull<QueryIterator>, limit: usize, asc: bool) {
    // SAFETY: `it` is valid and aligned, being the header of a live iterator (1.),
    // and nothing mutates it concurrently (2.).
    debug_assert_union_header(unsafe { it.as_ref() });
    // SAFETY: 1. and 2. of `mut_ref_from_header_ptr` by 1. 3. by 2. 4. by 3.
    let wrapper =
        unsafe { RQEIteratorWrapper::<UnionOpaque<'_, CRQEIterator>>::mut_ref_from_header_ptr(it) };
    let union = wrapper.inner_mut();

    if union.num_children_total() < 3 {
        return;
    }

    // `trim` builds a fresh result with weight 0, so carry the weight over.
    let weight = union.current().map_or(0.0, |r| r.weight);
    union.variant.trim(limit, asc);
    union.set_result_weight(weight);

    // `trim` dropped the previous variant and its result, which the header
    // still points to.
    wrapper.sync_current();
}

/// Check the part of [`trim_union_iterator`]'s precondition 1 that can be
/// checked: the header reports a union. It cannot tell a union from an
/// [`IndexLoad`](crate::index_load::IndexLoad) decorator around one.
#[track_caller]
fn debug_assert_union_header(header: &QueryIterator) {
    debug_assert_eq!(
        header.type_,
        IteratorType::Union,
        "only a union iterator can be trimmed"
    );
}

impl<'index, I: RQEIterator<'index>> RQEIterator<'index> for UnionOpaque<'index, I>
where
    I: RQEIterator<'index>,
{
    type Suspended = RawUnionOpaque<'index, Suspended, I::Suspended>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        // The const proof on `RawUnionOpaque` fixes a representative child; the
        // whole-box cast below is generic over `I`, so check every instantiation.
        const {
            crate::boxed::assert_layout_compatible::<Self, Self::Suspended>();
        };

        let raw = Box::into_raw(self);

        // Each payload goes through the slot helper rather than being covered by
        // the whole-box cast alone: the inner union's own `suspend` is what
        // transitions its children. The tag is left untouched, so by invariant 1
        // on `RawUnionVariant` the cast below lands on the same variant.
        //
        // SAFETY: `raw` came from `Box::into_raw` (non-null, aligned,
        // initialised, exclusively owned); the `&mut` borrow is confined to the
        // match, and each payload is a valid, exclusively-owned value that the
        // helper leaves as its suspended counterpart at the same address.
        match unsafe { &mut (*raw).variant } {
            UnionVariant::FlatFull(it) => {
                // SAFETY: `it` is the valid, exclusively-owned payload.
                unsafe { crate::boxed::suspend_child_slot_in_place(NonNull::from(it)) }
            }
            UnionVariant::FlatQuick(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::suspend_child_slot_in_place(NonNull::from(it)) }
            }
            UnionVariant::HeapFull(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::suspend_child_slot_in_place(NonNull::from(it)) }
            }
            UnionVariant::HeapQuick(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::suspend_child_slot_in_place(NonNull::from(it)) }
            }
            UnionVariant::Trimmed(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::suspend_child_slot_in_place(NonNull::from(it)) }
            }
        }

        // SAFETY: the variant now holds its suspended form at the same offset
        // under the same tag; the other fields are `Rf`-free. `Self` and
        // `Self::Suspended` are layout-compatible per the guard above.
        // `Box::from_raw` reuses the same allocation, so the box and every
        // interior address survive the cycle.
        unsafe { Box::from_raw(raw as *mut RawUnionOpaque<'index, Suspended, I::Suspended>) }
    }

    #[inline(always)]
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        delegate_variant_ref_mut!(self, current)
    }

    #[inline(always)]
    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        delegate_variant_ref_mut!(self, read)
    }

    #[inline(always)]
    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        delegate_variant_ref_mut!(self, skip_to, doc_id)
    }

    #[inline(always)]
    fn rewind(&mut self) {
        delegate_variant_ref_mut!(self, rewind)
    }

    #[inline(always)]
    fn num_estimated(&self) -> usize {
        delegate_variant_ref!(self, num_estimated)
    }

    #[inline(always)]
    fn last_doc_id(&self) -> DocId {
        delegate_variant_ref!(self, last_doc_id)
    }

    #[inline(always)]
    fn at_eof(&self) -> bool {
        delegate_variant_ref!(self, at_eof)
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        IteratorType::Union
    }

    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        delegate_variant_ref!(self, intersection_sort_weight, prioritize_union_children)
    }

    fn reports_score_bounds(&self) -> bool {
        delegate_variant_ref!(self, reports_score_bounds)
    }

    fn current_max_score(&self) -> f64 {
        delegate_variant_ref!(self, current_max_score)
    }

    fn current_block_bound(&self) -> Option<crate::score_bound::BlockBound> {
        delegate_variant_ref!(self, current_block_bound)
    }

    fn max_score(&self) -> f64 {
        delegate_variant_ref!(self, max_score)
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: crate::score_bound::MinCompetitiveScore,
        timeout: &mut dyn TimeoutContext,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        delegate_variant_ref_mut!(self, read_with_threshold, min_competitive_score, timeout)
    }

    fn skip_to_with_threshold(
        &mut self,
        doc_id: DocId,
        min_competitive_score: crate::score_bound::MinCompetitiveScore,
        timeout: &mut dyn TimeoutContext,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        delegate_variant_ref_mut!(
            self,
            skip_to_with_threshold,
            doc_id,
            min_competitive_score,
            timeout
        )
    }
}

impl<'query, Rf: Ref, I> ProfilePrint for RawUnionOpaque<'query, Rf, I>
where
    I: ProfilePrint,
{
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        let node_type = self.query_node_type;
        // Union and Geo always print full children even in limited mode —
        // these types have few enough children that collapsing them would
        // lose useful information. An expansion, LexRange included, can have
        // up to `MAXPREFIXEXPANSIONS` of them, so it collapses.
        let print_full =
            !ctx.limited || matches!(node_type, QueryNodeType::Union | QueryNodeType::Geo);

        map.kv_simple_string(c"Type", c"UNION");

        let type_str = match node_type {
            QueryNodeType::Geo => "GEO",
            QueryNodeType::Tag => "TAG",
            QueryNodeType::Union => "UNION",
            QueryNodeType::Fuzzy => "FUZZY",
            QueryNodeType::Prefix => "PREFIX",
            QueryNodeType::Numeric => "NUMERIC",
            QueryNodeType::LexRange => "LEXRANGE",
            QueryNodeType::WildcardQuery => "WILDCARD",
            _ => unreachable!("Invalid type for union"),
        };

        match self.query_string {
            None => {
                let value = std::ffi::CString::new(type_str).unwrap();
                map.kv_simple_string(c"Query type", &value);
            }
            Some(q_str) => {
                let q_str_rust = q_str.to_string_lossy();
                let formatted = format!("{type_str} - {q_str_rust}");
                // Use string_buffer (bulk string) instead of simple_string: the
                // query string may contain \r\n which is invalid in RESP Simple
                // Strings.
                map.kv_string_buffer(c"Query type", formatted.as_bytes());
            }
        }

        ctx.print_optional_counters(map);

        let num_children = self.num_children_total();

        if print_full {
            print_union_children(map, ctx, self.children());
        } else {
            let msg = format!("The number of iterators in the union is {num_children}");
            let msg_cstr = std::ffi::CString::new(msg).unwrap();
            map.kv_simple_string(c"Child iterators", &msg_cstr);
        }
    }
}

/// Print the `Child iterators` array of a union profile, one entry per child.
pub(crate) fn print_union_children<'c, I: ProfilePrint + 'c>(
    map: &mut redis_reply::MapBuilder<'_>,
    ctx: &ProfilePrintCtx<'_>,
    children: impl IntoIterator<Item = &'c I>,
) {
    let mut arr = map.kv_array(c"Child iterators");
    for child in children {
        let mut child_map = arr.map();
        let mut child_ctx = ctx.child_ctx();
        child.print_profile(&mut child_map, &mut child_ctx);
    }
}

/// Print a bare union variant, for when it is printed outside a
/// [`UnionOpaque`]. The variant does not know the query node type, so it
/// prints no `Query type` and always lists its children in full.
pub(crate) fn print_union_variant<'c, I: ProfilePrint + 'c>(
    map: &mut redis_reply::MapBuilder<'_>,
    ctx: &mut ProfilePrintCtx<'_>,
    children: impl IntoIterator<Item = &'c I>,
) {
    map.kv_simple_string(c"Type", c"UNION");
    ctx.print_optional_counters(map);
    print_union_children(map, ctx, children);
}

/// Concrete [`RQEIteratorWrapper`] used to expose a [`UnionOpaque`] to C.
type UnionWrapper<'index> = RQEIteratorWrapper<'index, UnionOpaque<'index, CRQEIterator>>;

/// `ProfileChildren` callback for union iterators.
///
/// Profiles each child in-place via
/// [`CRQEIterator::into_profiled`](crate::c2rust::CRQEIterator::into_profiled),
/// preserving the `UnionOpaque<CRQEIterator>` type so the C-side optimizer and
/// profiler keep seeing the same layout. Returns the same pointer (mutation is
/// in-place).
///
/// # Safety
///
/// `base` must be a valid, owning pointer to a `UnionWrapper` created via
/// [`build_union`].
unsafe extern "C" fn union_profile_children(base: *mut QueryIterator) -> *mut QueryIterator {
    debug_assert!(!base.is_null());
    // SAFETY: the caller guarantees `base` is a valid owning pointer, so it is non-null.
    let base = unsafe { NonNull::new_unchecked(base) };
    // SAFETY: 1. and 2. the caller passes a union wrapper built by `build_union`. 3. The
    // pointer is owning, so nothing else borrows the wrapper. 4. The borrow ends within this
    // call, while the caller keeps the iterator alive.
    let wrapper = unsafe { UnionWrapper::mut_ref_from_header_ptr(base) };
    for child in wrapper.inner_mut().children_mut() {
        // Read the child's owning pointer without consuming the slot; ownership
        // is moved out here and handed back in place below.
        let it = child.as_raw();
        // SAFETY: `it` is a valid, uniquely-owned C iterator; it is consumed
        // here and replaced below, so it is neither leaked nor double-freed.
        let profiled = unsafe { CRQEIterator::new(it) }.into_profiled();
        // SAFETY: `child` is a valid, exclusively borrowed slot. The old value must not be
        // dropped: the profiled wrapper now owns its `QueryIterator`.
        unsafe { std::ptr::write(child, profiled) };
    }
    base.as_ptr()
}

/// Build a union iterator from a `Vec` of already-owned [`CRQEIterator`]
/// children, returning an owning [`NonNull`] pointer to the C-ABI
/// [`QueryIterator`]. Always succeeds: an empty child set reduces to an
/// [`Empty`](crate::empty::Empty) iterator rather than a NULL pointer.
///
/// This variant stores no borrowed data in the returned iterator, so it has no
/// caller preconditions and is safe. To attach a query string for profiling
/// output, use [`build_union_with_q_str`].
///
/// See [`build_union_with_q_str`] for the reduction and variant-selection logic.
pub fn build_union(
    children: Vec<CRQEIterator>,
    quick_exit: bool,
    min_union_iter_heap: usize,
    type_: QueryNodeType,
    weight: f64,
    composition: BoundComposition,
) -> NonNull<QueryIterator> {
    // SAFETY: `q_str` is `None`, so no borrow is stored in the returned
    // iterator; the `build_union_with_q_str` precondition is vacuously satisfied.
    unsafe {
        build_union_with_q_str_opt(
            children,
            quick_exit,
            min_union_iter_heap,
            type_,
            None,
            weight,
            composition,
        )
    }
}

/// Build a union iterator from a `Vec` of already-owned [`CRQEIterator`]
/// children, attaching `q_str` as the query string shown in profiling output.
/// Returns an owning [`NonNull`] pointer to the C-ABI [`QueryIterator`]; always
/// succeeds (an empty child set reduces to an [`Empty`](crate::empty::Empty)
/// iterator rather than a NULL pointer).
///
/// Applies the union reduction and variant-selection logic of
/// [`new_union_iterator`](crate::union_reducer::new_union_iterator): empty
/// children are removed, a single surviving child
/// is returned directly, and multiple children are placed in a flat or heap
/// union depending on `min_union_iter_heap`. The resulting wrapper carries the
/// [`union_profile_children`] callback so the still-C-driven profiler can
/// recurse into the children.
///
/// Callers with no query string should use the safe [`build_union`] instead.
///
/// # Safety
///
/// `q_str` must stay live and unchanged for as long as the returned iterator
/// exists. The borrow is stored in the [`UnionOpaque`] and read back when the
/// C-driven profiler prints the iterator, but its `'index` lifetime is erased
/// once the iterator is leaked to a raw `*mut QueryIterator`, so the borrow
/// checker cannot enforce this — the caller must guarantee the string outlives
/// the returned iterator.
pub unsafe fn build_union_with_q_str(
    children: Vec<CRQEIterator>,
    quick_exit: bool,
    min_union_iter_heap: usize,
    type_: QueryNodeType,
    q_str: &CStr,
    weight: f64,
    composition: BoundComposition,
) -> NonNull<QueryIterator> {
    // SAFETY: the caller guarantees `q_str` outlives the returned iterator.
    unsafe {
        build_union_with_q_str_opt(
            children,
            quick_exit,
            min_union_iter_heap,
            type_,
            Some(q_str),
            weight,
            composition,
        )
    }
}

/// Shared implementation of [`build_union`] and [`build_union_with_q_str`].
///
/// # Safety
///
/// `q_str`, when [`Some`], must outlive the returned iterator (see
/// [`build_union_with_q_str`]). `None` imposes no preconditions.
unsafe fn build_union_with_q_str_opt(
    children: Vec<CRQEIterator>,
    quick_exit: bool,
    min_union_iter_heap: usize,
    type_: QueryNodeType,
    q_str: Option<&CStr>,
    weight: f64,
    composition: BoundComposition,
) -> NonNull<QueryIterator> {
    use crate::union_reducer::{NewUnionIterator, new_union_iterator};

    let variant = match new_union_iterator(children, quick_exit, min_union_iter_heap) {
        NewUnionIterator::ReducedEmpty(empty) => return RQEIteratorWrapper::boxed_new(empty),
        NewUnionIterator::ReducedSingle(child) => return child.into_raw(),
        NewUnionIterator::Flat(flat) => {
            UnionVariant::FlatFull(flat.with_bound_composition(composition))
        }
        NewUnionIterator::FlatQuick(flat) => {
            UnionVariant::FlatQuick(flat.with_bound_composition(composition))
        }
        NewUnionIterator::Heap(heap) => {
            UnionVariant::HeapFull(heap.with_bound_composition(composition))
        }
        NewUnionIterator::HeapQuick(heap) => {
            UnionVariant::HeapQuick(heap.with_bound_composition(composition))
        }
    };

    let mut dispatch = UnionOpaque {
        variant,
        query_node_type: type_,
        query_string: q_str,
    };
    dispatch.set_result_weight(weight);
    RQEIteratorWrapper::boxed_new_inner(dispatch, Some(union_profile_children))
}

impl<'query, S> RQESuspendedIterator<'query> for RawUnionOpaque<'query, Suspended, S>
where
    S: RQESuspendedIterator<'query>,
{
    type Resumed<'a>
        = UnionOpaque<'a, S::Resumed<'a>>
    where
        'query: 'a;

    fn resume<'a>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'a>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'a>>>, RQEIteratorError>
    where
        'query: 'a,
    {
        // As in `suspend`, plus `Trimmed`'s payload, which skips the slot
        // helper: equal outer sizes alone do not pin its offset.
        const {
            crate::boxed::assert_layout_compatible::<Self, Self::Resumed<'a>>();
            crate::boxed::assert_layout_compatible::<
                RawUnionTrimmed<'query, Suspended, S>,
                RawUnionTrimmed<'a, Active<'a>, S::Resumed<'a>>,
            >();
        };

        // A trimmed union always aborts (see `RawUnionTrimmed`). Decided before
        // `Box::into_raw`, so the box drops normally.
        if let RawUnionVariant::Trimmed(it) = &self.variant {
            it.debug_assert_drained_on_resume();
            return Ok(ResumeOutcome::Aborted);
        }

        let raw = Box::into_raw(self);

        // The tag is left untouched, so by invariant 1 on `RawUnionVariant` the
        // cast below lands on the same variant.
        //
        // SAFETY: `raw` came from `Box::into_raw` (non-null, aligned,
        // initialised, exclusively owned); the `&mut` borrow is confined to the
        // match. On `Unchanged`/`Moved` the helper rewrites the payload as its
        // resumed form; on `Aborted`/`Err` it consumes the payload, leaving it
        // uninitialised (handled below).
        let outcome = match unsafe { &mut (*raw).variant } {
            RawUnionVariant::FlatFull(it) => {
                // SAFETY: `it` is the valid, exclusively-owned payload.
                unsafe { crate::boxed::resume_child_slot_in_place(NonNull::from(it), guard) }
            }
            RawUnionVariant::FlatQuick(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::resume_child_slot_in_place(NonNull::from(it), guard) }
            }
            RawUnionVariant::HeapFull(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::resume_child_slot_in_place(NonNull::from(it), guard) }
            }
            RawUnionVariant::HeapQuick(it) => {
                // SAFETY: as above.
                unsafe { crate::boxed::resume_child_slot_in_place(NonNull::from(it), guard) }
            }
            RawUnionVariant::Trimmed(_) => unreachable!("aborted before `Box::into_raw` above"),
        };

        // Only valid once the payload holds its resumed form.
        let rebox = |raw: *mut Self| {
            // SAFETY: the payload holds its resumed form at the same offset and
            // the tag is unchanged; the other fields are `Rf`-free, and
            // `query_string` only shortens from `'query` to `'a`. `Self` and `Self::Resumed<'a>` are layout-compatible per the guard
            // above. `Box::from_raw` reuses the same allocation, so the box address —
            // and the FFI's cached `header.current` into the payload's result —
            // stay valid.
            unsafe { Box::from_raw(raw.cast::<UnionOpaque<'a, S::Resumed<'a>>>()) }
        };

        // Free the reused allocation when the payload was consumed: only the tag
        // and the `Rf`-free fields remain live, none of which need dropping
        // (`query_string` is a shared borrow). Reboxing as
        // `MaybeUninit` frees through `Box` without running any drop glue.
        let free_shell = |raw: *mut Self| {
            // SAFETY: `raw` came from `Box::into_raw` on a box of the active
            // form, layout-compatible with `Self` per the guard above, so a
            // `Box<MaybeUninit<Self>>` owns exactly that allocation; dropping it
            // deallocates without touching the consumed payload.
            drop(unsafe { Box::from_raw(raw.cast::<std::mem::MaybeUninit<Self>>()) });
        };

        match outcome {
            Ok(crate::boxed::ResumeSlotOutcome::Unchanged) => Ok(ResumeOutcome::Ok(rebox(raw))),
            Ok(crate::boxed::ResumeSlotOutcome::Moved) => Ok(ResumeOutcome::Moved(rebox(raw))),
            Ok(crate::boxed::ResumeSlotOutcome::Aborted) => {
                free_shell(raw);
                Ok(ResumeOutcome::Aborted)
            }
            Err(e) => {
                free_shell(raw);
                Err(e)
            }
        }
    }

    fn last_doc_id(&self) -> DocId {
        match &self.variant {
            RawUnionVariant::FlatFull(it) => {
                <RawUnionFlat<'query, Suspended, S, false> as RQESuspendedIterator<'query>>::last_doc_id(it)
            }
            RawUnionVariant::FlatQuick(it) => {
                <RawUnionFlat<'query, Suspended, S, true> as RQESuspendedIterator<'query>>::last_doc_id(it)
            }
            RawUnionVariant::HeapFull(it) => {
                <RawUnionHeap<'query, Suspended, S, false> as RQESuspendedIterator<'query>>::last_doc_id(it)
            }
            RawUnionVariant::HeapQuick(it) => {
                <RawUnionHeap<'query, Suspended, S, true> as RQESuspendedIterator<'query>>::last_doc_id(it)
            }
            RawUnionVariant::Trimmed(it) => {
                <RawUnionTrimmed<'query, Suspended, S> as RQESuspendedIterator<'query>>::last_doc_id(it)
            }
        }
    }

    fn num_estimated(&self) -> usize {
        match &self.variant {
            RawUnionVariant::FlatFull(it) => {
                <RawUnionFlat<'query, Suspended, S, false> as RQESuspendedIterator<'query>>::num_estimated(it)
            }
            RawUnionVariant::FlatQuick(it) => {
                <RawUnionFlat<'query, Suspended, S, true> as RQESuspendedIterator<'query>>::num_estimated(it)
            }
            RawUnionVariant::HeapFull(it) => {
                <RawUnionHeap<'query, Suspended, S, false> as RQESuspendedIterator<'query>>::num_estimated(it)
            }
            RawUnionVariant::HeapQuick(it) => {
                <RawUnionHeap<'query, Suspended, S, true> as RQESuspendedIterator<'query>>::num_estimated(it)
            }
            RawUnionVariant::Trimmed(it) => {
                <RawUnionTrimmed<'query, Suspended, S> as RQESuspendedIterator<'query>>::num_estimated(it)
            }
        }
    }
}
