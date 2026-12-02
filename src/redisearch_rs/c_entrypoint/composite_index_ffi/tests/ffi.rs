/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The C entry points, driven as C drives them.

use std::ffi::{CStr, c_char};

use composite_index::CompositeIndex;
use composite_index_ffi::{
    CompositeAttributeKind, CompositeIndex_DistinctValues, CompositeIndex_Free,
    CompositeIndex_IndexDocument, CompositeIndex_New, CompositeIndex_Stats, CompositeIndexOutcome,
    CompositeRows, CompositeRows_DiscardRecord, CompositeRows_Free, CompositeRows_New,
    CompositeRows_PushNumeric, CompositeRows_PushTag,
};

extern crate redisearch_rs;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

use CompositeAttributeKind::{Numeric, Tag};

/// The NUL-terminated text in `err`.
fn error_text(err: &[c_char]) -> String {
    // SAFETY: the error buffer was written NUL-terminated, or left zeroed.
    unsafe { CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

fn new_index(kinds: &[CompositeAttributeKind]) -> Result<*mut CompositeIndex, String> {
    let mut err = [0 as c_char; 128];
    // SAFETY: the kinds and the error buffer are valid for their lengths.
    let index = unsafe {
        CompositeIndex_New(
            kinds.as_ptr(),
            kinds.len(),
            false,
            err.as_mut_ptr(),
            err.len(),
        )
    };
    if index.is_null() {
        Err(error_text(&err))
    } else {
        Ok(index)
    }
}

fn push_tag(rows: *mut CompositeRows, value: &str) {
    // SAFETY: `rows` is live, and `value` is valid for its length.
    unsafe { CompositeRows_PushTag(rows, value.as_ptr().cast(), value.len()) };
}

fn push_numeric(rows: *mut CompositeRows, value: f64) {
    // SAFETY: `rows` is live.
    unsafe { CompositeRows_PushNumeric(rows, value) };
}

/// Index `rows` as document `doc_id`, returning the outcome or the error text cut to
/// `err_len` bytes.
fn index_document(
    index: *mut CompositeIndex,
    doc_id: u64,
    rows: *const CompositeRows,
    err_len: usize,
) -> Result<CompositeIndexOutcome, String> {
    let mut outcome = CompositeIndexOutcome::default();
    let mut err = vec![0 as c_char; err_len.max(1)];
    // SAFETY: every pointer is live and valid for its length.
    let ok = unsafe {
        CompositeIndex_IndexDocument(index, doc_id, rows, &mut outcome, err.as_mut_ptr(), err_len)
    };
    if ok {
        Ok(outcome)
    } else {
        Err(error_text(&err))
    }
}

#[test]
fn rows_index_each_complete_record_and_skip_discarded_ones() {
    let index = new_index(&[Tag, Tag, Numeric]).unwrap();
    let rows = CompositeRows_New(3);
    for (metric, period, value) in [("a", "x", 1.0), ("a", "y", 2.0)] {
        push_tag(rows, metric);
        push_tag(rows, period);
        push_numeric(rows, value);
    }
    // A record the loader gives up on after two of its three values.
    push_tag(rows, "dropped");
    push_tag(rows, "dropped");
    // SAFETY: `rows` is live.
    unsafe { CompositeRows_DiscardRecord(rows) };

    let outcome = index_document(index, 1, rows, 128).unwrap();
    assert_eq!(outcome.records, 2);
    assert!(outcome.size_delta > 0);

    // SAFETY: `index` is live.
    let stats = unsafe { CompositeIndex_Stats(index) };
    assert_eq!((stats.records, stats.distinct_prefixes), (2, 2));
    assert!(stats.memory > 0);
    // SAFETY: `index` is live.
    unsafe {
        assert_eq!(CompositeIndex_DistinctValues(index, 0), 1);
        assert_eq!(CompositeIndex_DistinctValues(index, 1), 2);
        assert_eq!(
            CompositeIndex_DistinctValues(index, 2),
            0,
            "NUMERIC has none"
        );
        assert_eq!(
            CompositeIndex_DistinctValues(index, 9),
            0,
            "past the last attribute"
        );
        CompositeRows_Free(rows);
        CompositeIndex_Free(index);
    }
}

#[test]
fn a_rejected_document_is_reported_and_leaves_the_index_unchanged() {
    let index = new_index(&[Tag, Numeric]).unwrap();
    let cases: [(&str, fn(*mut CompositeRows)); 3] = [
        ("a number for a TAG", |rows| {
            push_numeric(rows, 1.0);
            push_numeric(rows, 1.0);
        }),
        ("NaN", |rows| {
            push_tag(rows, "a");
            push_numeric(rows, f64::NAN);
        }),
        ("an unfinished record", |rows| {
            push_tag(rows, "a");
        }),
    ];
    for (name, fill) in cases {
        let rows = CompositeRows_New(2);
        fill(rows);
        let message = index_document(index, 1, rows, 128).unwrap_err();
        assert!(!message.is_empty(), "{name}");
        // SAFETY: `rows` is live.
        unsafe { CompositeRows_Free(rows) };
    }
    // SAFETY: `index` is live.
    let stats = unsafe { CompositeIndex_Stats(index) };
    assert_eq!(stats.records, 0);
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompositeIndex_DistinctValues(index, 0) }, 0);
    // SAFETY: `index` is live.
    unsafe { CompositeIndex_Free(index) };
}

#[test]
fn error_text_is_cut_to_the_buffer_and_terminated() {
    let index = new_index(&[Numeric]).unwrap();
    let rows = CompositeRows_New(1);
    push_tag(rows, "a");
    let message = index_document(index, 1, rows, 8).unwrap_err();
    assert_eq!(message.len(), 7);
    // A zero-length buffer is left alone.
    let mut outcome = CompositeIndexOutcome::default();
    // SAFETY: the pointers are live; a zero length is never written through.
    let ok = unsafe {
        CompositeIndex_IndexDocument(index, 1, rows, &mut outcome, std::ptr::null_mut(), 0)
    };
    assert!(!ok);
    // SAFETY: both are live.
    unsafe {
        CompositeRows_Free(rows);
        CompositeIndex_Free(index);
    }
}

#[test]
fn a_schema_that_is_not_a_key_is_refused_with_a_reason() {
    assert!(new_index(&[]).is_err());
    assert!(new_index(&[Tag; 7]).is_err());
    let message = new_index(&[Numeric; 4]).unwrap_err();
    assert!(!message.is_empty());
    let index = new_index(&[Tag; 6]).unwrap();
    // SAFETY: `index` is live; freeing null is a no-op.
    unsafe {
        CompositeIndex_Free(index);
        CompositeIndex_Free(std::ptr::null_mut());
        CompositeRows_Free(std::ptr::null_mut());
    }
}
