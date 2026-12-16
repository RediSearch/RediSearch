/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

extern crate redisearch_rs;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

use std::ptr;

use field_spec::{FieldSpec, FieldSpecBuilder};
use pretty_assertions::assert_eq;

#[test]
#[cfg_attr(
    miri,
    ignore = "extern static `RedisModule_Alloc` is not supported by Miri"
)]
fn field_name_and_path() {
    let name = c"name";
    let path = c"path";
    let fs = FieldSpecBuilder::new(path).with_field_name(name).finish();

    let sut = unsafe { FieldSpec::from_raw(ptr::from_ref(&fs)) };

    assert_eq!(sut.field_name().secret_value(), name);
    assert_eq!(sut.field_path().secret_value(), path);

    unsafe {
        ffi::HiddenString_Free(fs.fieldName, true);
        ffi::HiddenString_Free(fs.fieldPath, true);
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "extern static `RedisModule_Alloc` is not supported by Miri"
)]
fn indexed_sort_slot_requires_an_indexed_sortable_field_and_a_valid_slot() {
    use field_spec::{
        FieldSpecOption::{NotIndexable, Sortable},
        FieldSpecOptions,
    };

    for (options, slot, expected) in [
        (FieldSpecOptions::empty(), 0, None),
        (Sortable | NotIndexable, 1, None),
        (Sortable.into(), -1, None),
        (Sortable.into(), 0, Some(0)),
        (Sortable.into(), 3, Some(3)),
    ] {
        let fs = FieldSpecBuilder::new(c"price")
            .with_options(options)
            .with_sort_idx(slot)
            .finish();
        // SAFETY: 1. fs lives through the assertion. 2. The builder's shared
        // field name and path allocation is unchanged until the borrow ends.
        let field = unsafe { FieldSpec::from_raw(ptr::from_ref(&fs)) };
        assert_eq!(field.indexed_sort_slot(), expected);
        // SAFETY: The builder allocated one owned, non-obfuscated string
        // for both names and no borrows remain.
        unsafe { ffi::HiddenString_Free(fs.fieldName, true) };
    }
}
