/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Evaluation of `QN_COMPOSITE` query nodes: `@field[tag]…:[min max]` on a COMPOSITE field.
//!
//! The condition is one key range of the field's tuple range tree, planned by
//! [`CompositeIndex::plan_range`] and read through the same union a NUMERIC range builds.

use std::borrow::Cow;
use std::ptr::NonNull;

use composite_index::{CompositeIndex, NumberRange, PlanError};
use inverted_index::NumericFilter;
use query_error::QueryErrorCode;
use rqe_core::RS_INVALID_FIELD_INDEX;
use rqe_iterators::build_tuple_iterator;
use string_utils::{tag::unescape, unicode::tolower_bytes};

use crate::{Config, Evaluated, QueryEvalContext, QueryNodeRef, index_load};

/// `QN_COMPOSITE`: the records of a COMPOSITE field whose TAG attributes equal `tags` and
/// whose number is in `nf`'s range.
///
/// Returns `None` when the field has no index yet, a value is not one the field has indexed,
/// or no record is in range; and, with the failure reported via
/// [`status`](QueryEvalContext::status), when the node's `$as` alias is rejected or the number
/// of `tags` is not the field's number of TAG attributes, which the parser already reports
/// when it has the schema.
///
/// A node with a `$as` alias is otherwise wrapped by [`index_load::wrap_in_value_loader`], which
/// loads the NUMERIC attribute of the record each hit matched.
pub(crate) fn eval<'index>(
    ctx: &'index mut QueryEvalContext,
    node: &QueryNodeRef,
    nf: &NumericFilter,
    tags: &[ffi::QueryCompositeTag],
    config: Config,
) -> Option<Evaluated<'index>> {
    assert_ne!(
        nf.field_index, RS_INVALID_FIELD_INDEX,
        "a composite node must have a resolved field index"
    );
    let spec = ctx.spec();
    assert!(
        nf.field_index < spec.numFields,
        "field_index must be within the spec's current field count"
    );
    // SAFETY: `field_index` is within `spec.numFields` (checked above), so this stays within
    // the bounds of the `numFields`-sized array `spec.fields` points to.
    let field_ptr = unsafe { spec.fields.add(nf.field_index as usize) };
    // SAFETY: `field_ptr` points into the live spec's field array, which the query's spec
    // read lock keeps alive and unmodified throughout evaluation.
    let field = unsafe { &*field_ptr };
    assert!(
        field.types() & ffi::FieldType_INDEXFLD_T_COMPOSITE != 0,
        "a composite node must reference a COMPOSITE field"
    );
    // SAFETY: the field is a COMPOSITE field, so `compositeOpts` is the active union member.
    let opts = unsafe { &field.__bindgen_anon_1.compositeOpts };
    // SAFETY: a COMPOSITE field has its definition from the moment it is known to be one
    // (`FieldSpec_InitComposite`), and it lives as long as the field.
    let def = unsafe { opts.def.as_ref() }.expect("a COMPOSITE field has its definition");

    // A TAG value is matched as the index stored it: unescaped, and lower-cased unless the
    // attribute is CASESENSITIVE. `tags` follow the TAG attributes in schema order.
    let case_sensitive = def.attributes[..usize::from(def.numAttributes)]
        .iter()
        .filter(|attribute| attribute.type_ == ffi::FieldType_INDEXFLD_T_TAG)
        .map(|attribute| attribute.caseSensitive);
    let values: Vec<Cow<'_, [u8]>> = tags
        .iter()
        .zip(case_sensitive.chain(std::iter::repeat(false)))
        .map(|(tag, case_sensitive)| {
            let bytes: &[u8] = if tag.str_.is_null() {
                &[]
            } else {
                // SAFETY: a non-null tag string is `len` bytes the node owns, unmutated while
                // the node is borrowed.
                unsafe { std::slice::from_raw_parts(tag.str_.cast::<u8>(), tag.len) }
            };
            let unescaped = unescape(bytes);
            if case_sensitive {
                unescaped
            } else {
                Cow::Owned(tolower_bytes(&unescaped).into_owned())
            }
        })
        .collect();
    let values: Vec<&[u8]> = values.iter().map(AsRef::as_ref).collect();

    let load = index_load::reserve_alias_request(ctx, node)?;

    // A field no document has written to yet may have no index, and matches nothing.
    let index = NonNull::new(opts.compositeIndex.cast::<CompositeIndex>())?;
    let range = NumberRange {
        min: nf.min,
        min_inclusive: nf.min_inclusive,
        max: nf.max,
        max_inclusive: nf.max_inclusive,
    };
    // SAFETY: a non-null `compositeIndex` is the index built with the field, which lives as
    // long as the field and so as the query.
    let plan = unsafe { index.as_ref() }.plan_range(&values, range);
    let leaves = match plan {
        Ok(leaves) => leaves,
        Err(err @ PlanError::TagCount { .. }) => {
            ctx.status().set_error(
                QueryErrorCode::Syntax,
                &format!("A COMPOSITE field condition gives the wrong number of values: {err}"),
            );
            return None;
        }
    };

    // SAFETY: 1. `index` is the field's own pointer, valid as long as the field. 2. The
    // returned pointer is derived from it, not from a reference.
    let tree = unsafe { CompositeIndex::tree_ptr(index) };
    // SAFETY: 1. `tree` is valid for as long as the iterator lives: the field and its index
    // outlive the query, and it is the owner's pointer, not one derived from a reference.
    // 2. The tree is only written while iterators are parked across a lock release, which
    // the revalidation protocol covers. 3. Each leaf is a node `plan_range` found in this
    // tree, under the same read lock.
    unsafe { build_tuple_iterator(tree, leaves, config.min_union_iter_heap, 1.0) }
        .map(|it| index_load::wrap_in_value_loader(ctx, load, Evaluated::RustCompound(it)))
}
