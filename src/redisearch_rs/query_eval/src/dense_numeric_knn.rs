/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Bind a complete resolved numeric child to a vector index.

use std::{ffi::c_void, sync::Arc};

use field_spec::{FieldSpec, FieldSpecType};
use vector_score_source::VectorTopKIterator;

use crate::{
    QueryEvalContext, QueryNodeRef,
    numeric_predicate::{NumericPredicate, NumericRange, SimplePredicate},
};

/// # Safety
/// 1. The score source pins an initialized NumericPredicate at context.
/// 2. The tier read guard pins one initialized column pointer per distinct field,
///    in field order, and slot belongs to every column until this call returns.
/// 3. The accessor reads a scalar from such a column at this slot and cannot unwind.
unsafe extern "C" fn matches_slot(
    context: *const c_void,
    columns: *const *const c_void,
    slot: usize,
    read: ffi::VecSimNumericRead,
) -> bool {
    // SAFETY: The immutable predicate is live by 1.
    let predicate = unsafe { &*context.cast::<NumericPredicate>() };
    let Some(read) = read else { return false };
    predicate.matches(|ordinal| {
        // SAFETY: By 2 every ordinal assigned during preparation is present.
        let column = unsafe { *columns.add(ordinal) };
        // SAFETY: 2 and 3 guarantee a readable slot for this invocation.
        unsafe { read(column, slot) }
    })
}

pub(crate) struct SlotPlan {
    descriptor: ffi::VecSimFlatFilter,
    owner: Option<Arc<NumericPredicate>>,
}

impl SlotPlan {
    pub(crate) fn prepare(
        ctx: &QueryEvalContext,
        node: &QueryNodeRef,
        vq: &ffi::VectorQuery,
    ) -> Option<Self> {
        let spec = ctx.spec();
        if !spec.hasDenseNumeric
            || !spec.hasVectorNumericSlots
            || vq.type_ != ffi::VectorQueryType_VECSIM_QT_KNN
            || ctx.opts().flags & ffi::RSSearchFlags_Search_CanSkipRichResults == 0
            || !spec.diskSpec.is_null()
            || !ctx.doc_table().ttl.is_null()
            || !ctx.doc_table().pendingSlotDeletions.is_null()
        {
            return None;
        }
        // SAFETY: The query type check establishes the active KNN variant.
        if !(1..=128).contains(&unsafe { vq.__bindgen_anon_1.knn.k }) {
            return None;
        }

        let eligible = |field: usize| -> Option<()> {
            if field >= spec.numFields as usize {
                return None;
            }
            // SAFETY: 1. The locked schema owns the initialized field array.
            // 2. The same read lock pins its path and name buffers.
            let field = unsafe { FieldSpec::from_raw(spec.fields.add(field)) };
            if !field.types().contains(FieldSpecType::Numeric)
                || !field.is_dense()
                || field.tree()?.has_multivalued_docs()
            {
                return None;
            }
            Some(())
        };
        let convert = |range: NumericRange| {
            eligible(range.field)?;
            Some(ffi::VecSimNumericRange {
                field: range.field,
                min: range.min,
                max: range.max,
                includeMin: range.include_min,
                includeMax: range.include_max,
            })
        };
        if let Some(simple) = SimplePredicate::from_node(node) {
            let (first, second, union) = match simple {
                SimplePredicate::Single(a) => (a, None, false),
                SimplePredicate::And(a, b) => (a, Some(b), false),
                SimplePredicate::Or(a, b) => (a, Some(b), true),
            };
            let first = convert(first)?;
            return Some(Self {
                descriptor: ffi::VecSimFlatFilter {
                    first,
                    second: match second {
                        Some(range) => convert(range)?,
                        None => first,
                    },
                    hasSecond: second.is_some(),
                    isUnion: union,
                    context: std::ptr::null(),
                    fields: std::ptr::null(),
                    fieldCount: 0,
                    test: None,
                },
                owner: None,
            });
        }

        let predicate = NumericPredicate::from_node(node)?;
        for &field in predicate.fields() {
            eligible(field)?;
        }
        let owner = Arc::new(predicate);
        let unused = ffi::VecSimNumericRange {
            field: 0,
            min: 0.,
            max: 0.,
            includeMin: false,
            includeMax: false,
        };
        Some(Self {
            descriptor: ffi::VecSimFlatFilter {
                first: unused,
                second: unused,
                hasSecond: false,
                isUnion: false,
                context: Arc::as_ptr(&owner).cast(),
                fields: owner.fields().as_ptr(),
                fieldCount: owner.fields().len(),
                test: Some(matches_slot),
            },
            owner: Some(owner),
        })
    }

    /// # Safety
    /// 1. The plan covers the iterator's entire metric-free child under the
    ///    index read lock. Suspend before releasing that lock.
    /// 2. The locked index contains no label above bound.
    pub(crate) unsafe fn install(self, it: &mut VectorTopKIterator<'_>, bound: usize) {
        // SAFETY: 1 and 2 follow from the caller. For 3, the descriptor is
        // either inline or points at the same immutable allocation we pass
        // as owner, including its full field array. VecSim invokes matches_slot
        // only after binding every column under the corresponding tier guard.
        unsafe {
            vector_score_source::set_slot_filter(
                it,
                self.descriptor,
                bound,
                self.owner.map(|x| x as Arc<dyn Send + Sync>),
            )
        };
    }
}
