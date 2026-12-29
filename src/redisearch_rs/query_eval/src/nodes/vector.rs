/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Evaluation of `QN_VECTOR` query nodes.
//!
//! Field and distance-field names are binary-safe, so everything here handles
//! them as bytes. Decoding one as UTF-8 would have to be lossy, and the loss is
//! observable: two names differing only outside UTF-8 would compare equal once
//! both had decoded to the same replacement characters.

use std::{
    ffi::{CStr, CString},
    ptr::NonNull,
};

use hidden_string::HiddenString;
use query::YieldRequestId;
use query_error::QueryErrorCode;
use query_types::QueryNodeFlags;
use rlookup::{RLookupKey, RLookupKeyHandle};
use rqe_iterators::{
    IteratorType,
    c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
    metric_lazy::{MetricLazySortedById, MetricLazySortedByScore},
};
use vector_score_source::VectorTopKIterator;

use crate::{Config, Evaluated, QueryEvalContext, QueryNodeMut, eval_node};

/// `QN_VECTOR` — a KNN or range vector-similarity search, optionally filtered
/// by a child subquery (a *hybrid* query).
///
/// The similarity search itself stays in C: this resolves the field the
/// distance is yielded under, reserves the yield request that binds it to a
/// lookup key, evaluates the optional child, and asks
/// [`NewVectorIterator`](ffi::NewVectorIterator) for the iterator.
pub(crate) fn eval<'index>(
    ctx: &'index mut QueryEvalContext,
    mut node: QueryNodeMut<'_>,
    vq: *mut ffi::VectorQuery,
    config: Config,
) -> Option<Evaluated<'index>> {
    debug_assert!(!vq.is_null(), "a vector node must carry a vector query");
    // SAFETY: a well-formed vector node carries a valid, non-null
    // `VectorQuery`, exclusively owned for the duration of this evaluation
    // because `node` is held exclusively.
    let vq = unsafe { &mut *vq };

    resolve_score_field(ctx, &mut node, vq).ok()?;

    // Reserved before the child is evaluated, so that a nested vector node
    // lands *after* this one in the array. Paths out of here that never build
    // an iterator simply leave it unbound — see `add_yield_request`.
    let request_id = (!vq.scoreField.is_null()).then(|| {
        let is_internal = node
            .opts()
            .flags
            .contains(QueryNodeFlags::HideVectorDistanceField);
        // SAFETY: `scoreField` is non-null, per the guard above, and is the
        // NUL-terminated string the parser or the distance-field move left on
        // the query. The request borrows it rather than owning it, and its
        // owner is the vector query — hence the AST, which outlives the
        // yield-request array.
        unsafe { ctx.add_yield_request(vq.scoreField, is_internal) }
    });

    debug_assert!(
        node.num_children() <= 1,
        "a vector node has at most one (filter) child"
    );
    // The child may be rewritten by evaluation. Copy resolved bounds first.
    let predicate = if ctx.opts().denseNumericKnn && node.num_children() == 1 {
        crate::dense_numeric_knn::DocumentPredicate::prepare(ctx, &node.as_ref().child(0), vq)
    } else {
        None
    };
    let child = if node.num_children() == 0 {
        None
    } else {
        // A child that yields nothing leaves the hybrid query with nothing to
        // filter, so the whole node yields nothing. The offset requirement is
        // not inherited; see `OffsetRequirement`.
        Some(eval_node(ctx, node.child_mut(0), config)?.into_c_iterator())
    };

    // SAFETY: `ctx` wraps a valid, exclusively-held `QueryEvalCtx`, `vq` is a
    // valid `VectorQuery`, and `child` is either absent (null) or an owning
    // iterator that `NewVectorIterator` takes over on success. The context's
    // constructor requires the KNN blob to outlive every iterator that uses it.
    let it = unsafe {
        ffi::NewVectorIterator(
            ctx.as_non_null().as_ptr(),
            vq,
            child.map_or(std::ptr::null_mut(), NonNull::as_ptr),
        )
    };

    let Some(it) = NonNull::new(it) else {
        // `NewVectorIterator` does not take ownership of the child on its
        // failure paths, so the child is ours to release.
        if let Some(child) = child {
            // SAFETY: `child` is an owning `QueryIterator` handle with all its
            // callbacks populated, and nothing else holds it.
            drop(unsafe { CRQEIterator::new(child) });
        }
        return None;
    };

    if let Some(plan) = predicate {
        // SAFETY: NewVectorIterator returned a live, exclusively held header.
        if unsafe { it.as_ref() }.type_ == IteratorType::Hybrid {
            // SAFETY: (1, 2) NewVectorIterator builds a boxed RQEIteratorWrapper
            // for Hybrid KNN with VectorTopKIterator's default checker and C child.
            // (3) Nothing else holds the new wrapper yet. (4) The wrapper borrow
            // ends here, within the index lifetime guaranteed by QueryEvalContext.
            let wrapper = unsafe {
                RQEIteratorWrapper::<VectorTopKIterator<'_>>::mut_ref_from_header_ptr(it)
            };
            // SAFETY: (1) The callback runs synchronously under the binding's
            // spec lock. Suspension discards it before releasing that lock.
            let matches = move |id| unsafe { plan.matches(id) };
            // SAFETY: (1) Preparation accepted the complete child and ruled out
            // yielded values. (2) QueryEvalContext guarantees the spec lock
            // through every probe before suspension. Bound rows and ordinals
            // are valid throughout. The callback only reads them and cannot
            // unwind, touch the stop context or reenter VecSim.
            unsafe {
                wrapper
                    .inner_mut()
                    .source_mut()
                    .set_label_predicate(matches)
            };
        }
    }

    if let Some(id) = request_id {
        bind_yield_request(ctx, id, it);
    }
    Some(Evaluated::C(it))
}

/// The query named the distance field twice.
///
/// Carries nothing: the error is reported into the query status where it is
/// detected, since that is where both names are in hand.
struct DuplicateDistanceField;

/// Reconcile the two syntaxes that can name the distance field, leaving the
/// winner on the vector query's `scoreField`.
///
/// KNN can name the field as `…=>[KNN … AS <f>]`, which the parser stores on
/// the vector query (defaulting to [`default_score_field`] when the user names
/// none), or as `…=>{$YIELD_DISTANCE_AS:<f>}`, which it stores on the node's
/// options. When both are set and the stored one is not the default, the user
/// really did name the field twice and the query is rejected. Otherwise the
/// node's name wins and is *moved* onto the query.
///
/// On `Err` the AST is left exactly as it was — both names still owned where
/// they were — and the error is already reported into `ctx`'s status.
fn resolve_score_field(
    ctx: &mut QueryEvalContext,
    node: &mut QueryNodeMut<'_>,
    vq: &mut ffi::VectorQuery,
) -> Result<(), DuplicateDistanceField> {
    if node.opts().dist_field.is_null() {
        return Ok(());
    }

    if !vq.scoreField.is_null() {
        let spec = ctx.spec();
        debug_assert!(
            vq.fieldIndex < spec.numFields,
            "fieldIndex must be within the spec's current field count"
        );
        // SAFETY: `fieldIndex` is within `spec.numFields` (asserted above), so this stays
        // within the bounds of the `numFields`-sized array `spec.fields` points to.
        let field_ptr = unsafe { spec.fields.add(vq.fieldIndex as usize) };
        // SAFETY: `fieldIndex` was captured from the field's own stable index at parse
        // time. `IndexSpec.fields` only grows between then and now (existing indices stay
        // valid), and `spec` is the current field array, read under the lock evaluation
        // holds.
        let field = unsafe { &*field_ptr };
        let default = default_score_field(field);
        // SAFETY: the parser only ever stores a live, NUL-terminated string here.
        let score_field = unsafe { CStr::from_ptr(vq.scoreField) };

        if !score_field
            .to_bytes()
            .eq_ignore_ascii_case(default.to_bytes())
        {
            // SAFETY: as above, for the node's own name.
            let dist_field = unsafe { CStr::from_ptr(node.opts().dist_field) };
            report_duplicate(ctx, score_field, dist_field);
            return Err(DuplicateDistanceField);
        }

        // The stored name is the one the parser generated, so the user named
        // the field exactly once: the explicit name replaces it.
        //
        // SAFETY: this Redis API function pointer is set once during module
        // load and never mutated afterwards, so reading it during query
        // evaluation cannot race.
        let free = unsafe { redis_module::RedisModule_Free }.expect("RedisModule_Free unset");
        // SAFETY: `scoreField` is a live string owned by the vector query,
        // allocated with the module allocator and freed exactly once here; the
        // move below overwrites the dangling pointer before anything reads it.
        unsafe { free(vq.scoreField.cast()) };
    }

    vq.scoreField = node.take_dist_field();
    Ok(())
}

/// Report the duplicate-distance-field error into the query status.
fn report_duplicate(ctx: &mut QueryEvalContext, score_field: &CStr, dist_field: &CStr) {
    // Carries no user data, so it is safe to show even under obfuscation.
    let public = c"Distance field was specified twice for vector query";

    // Unlike `set_with_user_data`, `set_code_and_messages` prepends no error
    // code prefix of its own, so the private message is assembled here around
    // `prefix_c_str` — the single source of that prefix.
    let mut private = QueryErrorCode::DupField.prefix_c_str().to_bytes().to_vec();
    private.extend_from_slice(public.to_bytes());
    private.extend_from_slice(b": ");
    private.extend_from_slice(score_field.to_bytes());
    private.extend_from_slice(b" and ");
    private.extend_from_slice(dist_field.to_bytes());

    ctx.status().set_code_and_messages(
        QueryErrorCode::DupField,
        Some(public.to_owned()),
        Some(CString::new(private).expect("no interior NUL: every part is a CStr body")),
    );
}

/// The name a vector query on `field` yields its distance under when the user
/// names none: `__<field>_score`.
///
/// The name is read with [`HiddenString::secret_value`], so an interior NUL
/// truncates it — matching the `%s` formatting this reproduces rather than the
/// length-driven `VectorQuery_GetDefaultScoreFieldName`, which keeps it.
fn default_score_field(field: &ffi::FieldSpec) -> CString {
    debug_assert!(
        !field.fieldName.is_null(),
        "a field spec must carry a field name"
    );
    // SAFETY: a well-formed field spec's `fieldName` is a valid, non-null
    // `HiddenString` that is not mutated for the duration of the borrow.
    let name = unsafe { HiddenString::from_raw(field.fieldName) };

    let name = name.secret_value().to_bytes();
    let mut default = Vec::with_capacity(name.len() + b"___score".len());
    default.extend_from_slice(b"__");
    default.extend_from_slice(name);
    default.extend_from_slice(b"_score");

    CString::new(default).expect("no interior NUL: the name is read up to its first one")
}

/// Bind the yield request `id` to the freshly built iterator's own-key slot,
/// and hand the iterator the handle it invalidates when freed.
///
/// Iterators that yield no value leave the request unbound.
fn bind_yield_request(
    ctx: &mut QueryEvalContext,
    id: YieldRequestId,
    it: NonNull<ffi::QueryIterator>,
) {
    // SAFETY: `it` is a valid iterator freshly returned by `NewVectorIterator`.
    let iterator_type = unsafe { it.as_ref() }.type_;

    // `NewVectorIterator` returns a type-erased header, so the iterator is
    // recovered by downcasting on its type tag.
    //
    // SAFETY (every downcast below): (1) `it` was boxed by
    // `RQEIteratorWrapper::boxed_new` or `boxed_new_compound`. (2) It holds the
    // type its tag names: `Hybrid` is always a `VectorTopKIterator` with the
    // default type parameters. (3) Nothing else holds it yet. (4) The unbound
    // `'index` is discarded, see `bind_key`.
    //
    // SAFETY (every `set_handle` below): (1) the AST owns `handle` and
    // outlives the iterator. (2) The iterator is fresh, so has no previous
    // handle. (3) Only this iterator writes the handle's `is_valid`.
    match iterator_type {
        IteratorType::Hybrid => {
            // SAFETY: (1)-(4) above.
            let wrapper = unsafe {
                RQEIteratorWrapper::<VectorTopKIterator<'_>>::mut_ref_from_header_ptr(it)
            };
            let source = wrapper.inner_mut().source_mut();
            let handle = bind_key(ctx, id, source.key_mut_ref());
            // SAFETY: (1)-(3) above.
            unsafe { source.set_handle(Some(handle)) };
        }
        IteratorType::MetricLazySortedById => {
            // SAFETY: (1)-(4) above.
            let wrapper = unsafe {
                RQEIteratorWrapper::<MetricLazySortedById<'_>>::mut_ref_from_header_ptr(it)
            };
            let handle = bind_key(ctx, id, wrapper.inner_mut().key_mut_ref());
            // SAFETY: (1)-(3) above.
            unsafe { wrapper.inner_mut().set_handle(Some(handle)) };
        }
        IteratorType::MetricLazySortedByScore => {
            // SAFETY: (1)-(4) above.
            let wrapper = unsafe {
                RQEIteratorWrapper::<MetricLazySortedByScore<'_>>::mut_ref_from_header_ptr(it)
            };
            let handle = bind_key(ctx, id, wrapper.inner_mut().key_mut_ref());
            // SAFETY: (1)-(3) above.
            unsafe { wrapper.inner_mut().set_handle(Some(handle)) };
        }
        // No key slot to bind.
        IteratorType::Empty | IteratorType::IdListSorted | IteratorType::IdListUnsorted => {}
        // An unhandled yielding type would silently drop its value.
        other => debug_assert!(
            false,
            "vector iterator of unexpected type {other} cannot bind its yield request"
        ),
    }
}

/// Bind the yield request `id` to the iterator key slot `own_key`, returning
/// the handle the iterator must install.
///
/// `'index` comes from an unchecked downcast, so nothing constrains it. It is
/// harmless because the key only leaves as a raw pointer: no [`RLookupKey`]
/// reference is ever formed at that lifetime.
fn bind_key<'index>(
    ctx: &mut QueryEvalContext,
    id: YieldRequestId,
    own_key: &mut *mut RLookupKey<'index>,
) -> NonNull<RLookupKeyHandle<'index>> {
    // SAFETY: (1) `id` was reserved by `add_yield_request` on this context.
    // (2) `own_key` lives in the heap-allocated iterator, which clears the
    // handle's `is_valid` when freed, so pipeline construction never writes to
    // a dead slot. (3) Every caller installs the returned handle on that
    // iterator. (4) The AST, which owns the yield requests, outlives the
    // iterator tree.
    unsafe { ctx.bind_yield_request_key(id, own_key) }
}
