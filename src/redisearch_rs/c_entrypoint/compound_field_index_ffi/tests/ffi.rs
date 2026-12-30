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

use inverted_index::opaque::InvertedIndex;

use compound_field_index_ffi::{
    CompoundFieldIndex_Free, CompoundFieldIndex_IndexDocument, CompoundFieldIndex_New,
    CompoundFieldIndex_NumTerminals, CompoundIndexOutcome, NestedRows_Check,
    NestedRows_DiscardElement, NestedRows_FinishNumeric, NestedRows_FinishTag, NestedRows_Free,
    NestedRows_New, NestedRows_PushTagKey, NestedTerminalKind,
};

extern crate redisearch_rs;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// A `color` tag level over a `terminal`.
fn new_index(terminal: NestedTerminalKind) -> *mut compound_field_index::CompoundFieldIndex {
    let mut err = [0 as c_char; 64];
    // SAFETY: the error buffer is valid for its length.
    let index = unsafe { CompoundFieldIndex_New(1, terminal, false, err.as_mut_ptr(), err.len()) };
    assert!(!index.is_null());
    index
}

/// The NUL-terminated text in `err`.
fn error_text(err: &[c_char]) -> String {
    // SAFETY: the error buffer was written NUL-terminated, or left zeroed.
    unsafe { CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

fn push_tag(rows: *mut compound_field_index_ffi::NestedRows, value: &str) {
    // SAFETY: `rows` is live, and `value` is valid for its length.
    unsafe { NestedRows_PushTagKey(rows, value.as_ptr().cast(), value.len()) };
}

/// Index `rows` as document `doc_id`, returning the outcome or the error text.
fn index_document(
    index: *mut compound_field_index::CompoundFieldIndex,
    doc_id: u64,
    rows: *const compound_field_index_ffi::NestedRows,
    err_len: usize,
) -> Result<CompoundIndexOutcome, String> {
    index_document_with(index, doc_id, rows, false, err_len)
}

/// [`index_document`], with tag terminals creating posting lists of raw doc ids when
/// `raw_doc_ids` is set.
fn index_document_with(
    index: *mut compound_field_index::CompoundFieldIndex,
    doc_id: u64,
    rows: *const compound_field_index_ffi::NestedRows,
    raw_doc_ids: bool,
    err_len: usize,
) -> Result<CompoundIndexOutcome, String> {
    let mut outcome = CompoundIndexOutcome::default();
    let mut err = vec![0 as c_char; err_len.max(1)];
    // SAFETY: every pointer is live and valid for its length.
    let ok = unsafe {
        CompoundFieldIndex_IndexDocument(
            index,
            doc_id,
            rows,
            0,
            raw_doc_ids,
            &mut outcome,
            err.as_mut_ptr(),
            err_len,
        )
    };
    if ok {
        Ok(outcome)
    } else {
        Err(error_text(&err))
    }
}

/// Check `rows` for a numeric field with one routing level, as [`new_index`] builds, returning
/// the error text on rejection.
fn check_document(rows: *const compound_field_index_ffi::NestedRows) -> Result<(), String> {
    let mut err = [0 as c_char; 128];
    // SAFETY: every pointer is live and valid for its length.
    let ok = unsafe {
        NestedRows_Check(
            rows,
            1,
            NestedTerminalKind::Numeric,
            err.as_mut_ptr(),
            err.len(),
        )
    };
    if ok { Ok(()) } else { Err(error_text(&err)) }
}

#[test]
fn rows_index_each_finished_element_and_skip_discarded_ones() {
    let index = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(2);
    push_tag(rows, "red");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, 20.0) };
    push_tag(rows, "blue");
    // A skipped element: its key is dropped, and it never reaches the index.
    // SAFETY: `rows` is live.
    unsafe { NestedRows_DiscardElement(rows) };
    push_tag(rows, "green");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, 5.0) };

    let outcome = index_document(index, 1, rows, 64).unwrap();
    assert_eq!(outcome.new_terminals, 2);
    assert_eq!(outcome.records, 2);
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NumTerminals(index) }, 2);
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn a_rejected_document_reports_why_and_changes_nothing() {
    let index = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(2);
    push_tag(rows, "red");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, f64::NAN) };

    let err = index_document(index, 1, rows, 64).unwrap_err();
    assert!(err.contains("NaN"), "{err}");
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NumTerminals(index) }, 0);
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn errors_are_truncated_to_the_buffer() {
    let index = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(2);
    // An element without its routing value.
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, 1.0) };

    // Four bytes leave room for three and the NUL.
    let err = index_document(index, 1, rows, 4).unwrap_err();
    assert_eq!(err.len(), 3);
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn a_tag_value_with_a_nul_byte_is_rejected() {
    let index = new_index(NestedTerminalKind::Tag);
    let rows = NestedRows_New(2);
    push_tag(rows, "red");
    let value = "st\0eel";
    // SAFETY: `rows` is live, and `value` is valid for its length.
    unsafe { NestedRows_FinishTag(rows, value.as_ptr().cast(), value.len()) };

    let err = index_document(index, 1, rows, 128).unwrap_err();
    assert!(err.contains("NUL"), "{err}");
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn invalid_levels_are_rejected_with_a_reason() {
    let cases = [
        ("no routing level", 0, "at least one routing level"),
        (
            "too many routing levels",
            compound_field_index::MAX_LEVELS + 1,
            "at most",
        ),
    ];
    for (name, num_levels, expected) in cases {
        let mut err = [0 as c_char; 128];
        // SAFETY: the error buffer is valid for its length.
        let index = unsafe {
            CompoundFieldIndex_New(
                num_levels,
                NestedTerminalKind::Numeric,
                false,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(index.is_null(), "{name}");
        let message = error_text(&err);
        assert!(message.contains(expected), "{name}: {message}");
    }
}

#[test]
fn raw_doc_ids_selects_the_encoding_of_new_tag_posting_lists() {
    for raw_doc_ids in [false, true] {
        let index = new_index(NestedTerminalKind::Tag);
        let rows = NestedRows_New(2);
        push_tag(rows, "red");
        let value = "steel";
        // SAFETY: `rows` is live, and `value` is valid for its length.
        unsafe { NestedRows_FinishTag(rows, value.as_ptr().cast(), value.len()) };
        index_document_with(index, 1, rows, raw_doc_ids, 64).unwrap();

        // SAFETY: `index` is live and not written concurrently.
        let terminal = unsafe { &*index }.routing().get(&[b"red".as_slice()]);
        let Some(tags) = terminal.and_then(compound_field_index::Terminal::tag) else {
            panic!("expected a tag terminal, got {terminal:?}");
        };
        let raw = matches!(
            tags.find_value(b"steel"),
            Some(InvertedIndex::RawDocIdsOnly(_))
        );
        assert_eq!(raw, raw_doc_ids);
        // SAFETY: both were created above and are freed once.
        unsafe {
            NestedRows_Free(rows);
            CompoundFieldIndex_Free(index);
        }
    }
}

#[test]
fn a_zero_length_error_buffer_is_left_untouched() {
    let index = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(2);
    push_tag(rows, "red");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, f64::NAN) };

    // `index_document` hands a one-byte zeroed buffer but says its length is zero.
    let err = index_document(index, 1, rows, 0).unwrap_err();
    assert_eq!(err, "");
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn an_element_without_one_key_per_level_is_rejected_not_a_panic() {
    let index = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(2);
    push_tag(rows, "red");
    push_tag(rows, "M");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishNumeric(rows, 1.0) };

    let err = index_document(index, 1, rows, 128).unwrap_err();
    assert_eq!(err, "element 0: expected 1 routing values, got 2");
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NumTerminals(index) }, 0);
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn a_tag_terminal_counts_its_records() {
    let index = new_index(NestedTerminalKind::Tag);
    let rows = NestedRows_New(2);
    for (key, value) in [("red", "steel"), ("red", "wood"), ("blue", "steel")] {
        push_tag(rows, key);
        // SAFETY: `rows` is live, and `value` is valid for its length.
        unsafe { NestedRows_FinishTag(rows, value.as_ptr().cast(), value.len()) };
    }

    let outcome = index_document(index, 1, rows, 64).unwrap();
    assert_eq!(outcome.new_terminals, 2);
    assert_eq!(outcome.records, 3);
    assert!(outcome.size_delta > 0);
    // SAFETY: both were created above and are freed once.
    unsafe {
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn check_document_agrees_with_index_document_and_writes_nothing() {
    let index = new_index(NestedTerminalKind::Numeric);
    let good = NestedRows_New(2);
    push_tag(good, "red");
    // SAFETY: `good` is live.
    unsafe { NestedRows_FinishNumeric(good, 1.0) };
    let bad = NestedRows_New(2);
    push_tag(bad, "red");
    // SAFETY: `bad` is live.
    unsafe { NestedRows_FinishNumeric(bad, f64::NAN) };

    check_document(good).unwrap();
    let err = check_document(bad).unwrap_err();
    assert_eq!(err, index_document(index, 1, bad, 128).unwrap_err());
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NumTerminals(index) }, 0);
    // SAFETY: all were created above and are freed once.
    unsafe {
        NestedRows_Free(good);
        NestedRows_Free(bad);
        CompoundFieldIndex_Free(index);
    }
}
