/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ptr;

use index_result::{RSIndexResult, RSOffsetSlice, YieldedValues};
use offset_vector_ffi::{RS_OFFSETVECTOR_EOF, RSIndexResult_IterateOffsets};
use query_term::RSQueryTerm;

#[test]
fn reads_with_or_without_term_output_and_frees_without_taking_the_result() {
    let named = RSIndexResult::build_term()
        .borrowed_record(
            Some(RSQueryTerm::new("token", 4, 0)),
            RSOffsetSlice::from_slice(&[3, 5]),
        )
        .build();
    let unnamed = RSIndexResult::build_term()
        .borrowed_record(None, RSOffsetSlice::from_slice(&[6]))
        .build();
    let mut result = RSIndexResult::build_union(2).build();
    result.push_borrowed(&named, YieldedValues::new());
    result.push_borrowed(&unnamed, YieldedValues::new());
    // SAFETY: 1. The result and its data outlive the iterator. 2. The callbacks use
    // the original context serially and free it exactly once. 3. Output is null or disjoint storage.
    let iter = unsafe { RSIndexResult_IterateOffsets(ptr::from_ref(&result)) };
    // SAFETY: 2. Release the original context once, with its merge children still buffered.
    unsafe { (iter.Free)(iter.ctx) };

    // SAFETY: 1. The result is still live and unchanged. 2. Use the new context serially
    // and free it exactly once. 3. Output is null or disjoint storage.
    let iter = unsafe { RSIndexResult_IterateOffsets(ptr::from_ref(&result)) };
    // SAFETY: 2. Original context, serial use. 3. No term output is requested.
    assert_eq!(unsafe { (iter.Next)(iter.ctx, ptr::null_mut()) }, 3);
    let expected = ptr::from_ref(named.as_term().unwrap().query_term().unwrap());
    let mut term: *const RSQueryTerm = expected;
    // SAFETY: 2. Original context, serial use. 3. `term` is disjoint writable storage.
    assert_eq!(unsafe { (iter.Next)(iter.ctx, &raw mut term) }, 6);
    assert!(term.is_null());
    // SAFETY: 2. Original context, serial use. 3. `term` is disjoint writable storage.
    assert_eq!(unsafe { (iter.Next)(iter.ctx, &raw mut term) }, 8);
    assert_eq!(term, expected);
    // SAFETY: 2. Original context, serial use. 3. `term` is disjoint writable storage.
    let eof = unsafe { (iter.Next)(iter.ctx, &raw mut term) };
    assert_eq!(eof, RS_OFFSETVECTOR_EOF);
    assert_eq!(term, expected);
    // SAFETY: 2. This is the original context's only release, after its last use.
    unsafe { (iter.Free)(iter.ctx) };
    assert!(named.as_term().unwrap().query_term().is_some());
}
