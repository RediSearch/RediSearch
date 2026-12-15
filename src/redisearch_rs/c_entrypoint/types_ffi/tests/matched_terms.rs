/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{mem::MaybeUninit, ptr};

use index_result::{RSIndexResult, RSOffsetSlice, RSQueryTerm, YieldedValues};
use types_ffi::IndexResult_GetMatchedTerms;

#[test]
fn fills_only_the_requested_prefix_with_borrowed_pointers() {
    let offsets = RSOffsetSlice::from_slice(&[]);
    let leaf = |name| {
        RSIndexResult::build_term()
            .borrowed_record(Some(RSQueryTerm::new(name, 0, 0)), offsets.clone())
            .build()
    };
    let (first, second) = (leaf("first"), leaf("second"));
    let mut result = RSIndexResult::build_intersect(2).build();
    for child in [&first, &second] {
        result.push_borrowed(child, YieldedValues::new());
    }
    let first_term = ptr::from_ref(first.as_term().unwrap().query_term().unwrap());
    let mut terms = [MaybeUninit::uninit(), MaybeUninit::new(ptr::null())];

    // SAFETY: (1, 3) the result and both leaves remain live; (2) a zero cap permits null.
    let empty = unsafe { IndexResult_GetMatchedTerms(&result, ptr::null_mut(), 0) };
    assert_eq!(empty, 0);
    // SAFETY: (1, 3) the result and leaves remain live; (2) terms holds two separate writable slots.
    let len = unsafe { IndexResult_GetMatchedTerms(&result, terms.as_mut_ptr().cast(), 1) };
    assert_eq!(len, 1);
    // SAFETY: the returned count includes slot zero, which the call initialized.
    assert_eq!(unsafe { terms[0].assume_init() }, first_term);
    // SAFETY: slot one was initialized above and lies outside the destination cap.
    assert!(unsafe { terms[1].assume_init() }.is_null());
}
