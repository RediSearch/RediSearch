/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The C entry points, driven as C drives them.

use std::ffi::{CStr, c_char, c_void};

use inverted_index::opaque::InvertedIndex;

use compound_field_index_ffi::{
    CompoundFieldIndex_ApplyStaged, CompoundFieldIndex_BeginNumericDrop,
    CompoundFieldIndex_DecrementDiskTag, CompoundFieldIndex_DiscardStaged,
    CompoundFieldIndex_FinishNumericDrop, CompoundFieldIndex_ForEachTerminalById,
    CompoundFieldIndex_Free, CompoundFieldIndex_IndexDocument, CompoundFieldIndex_IsOnDisk,
    CompoundFieldIndex_MarkNumericTerminalDrained, CompoundFieldIndex_New,
    CompoundFieldIndex_NextTerminalId, CompoundFieldIndex_NumTerminals,
    CompoundFieldIndex_RestoreNextTerminalId, CompoundFieldIndex_RestoreTerminal,
    CompoundFieldIndex_StageDocument, CompoundIndexOutcome, NestedNumericDrop_Id,
    NestedNumericDrop_Len, NestedNumericDrop_MarkDropped, NestedRows_Check,
    NestedRows_DiscardElement, NestedRows_FinishNumeric, NestedRows_FinishTag, NestedRows_Free,
    NestedRows_New, NestedRows_PushTagKey, NestedStagedDocument_Free,
    NestedStagedDocument_NumNumericTerminals, NestedStagedDocument_NumericTerminal,
    NestedStagedDocument_TagKeys, NestedTerminalKind,
};

extern crate redisearch_rs;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// A `color` tag level over a `terminal`.
fn new_index(terminal: NestedTerminalKind) -> *mut compound_field_index::CompoundFieldIndex {
    let mut err = [0 as c_char; 64];
    // SAFETY: the error buffer is valid for its length.
    let index =
        unsafe { CompoundFieldIndex_New(1, terminal, false, false, err.as_mut_ptr(), err.len()) };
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

/// Every terminal's id and path, as [`CompoundFieldIndex_ForEachTerminalById`] reports them.
fn terminals(index: *const compound_field_index::CompoundFieldIndex) -> Vec<(u64, Vec<Vec<u8>>)> {
    unsafe extern "C" fn visit(
        ctx: *mut c_void,
        id: u64,
        keys: *const *const c_char,
        key_lens: *const usize,
        num_keys: usize,
    ) {
        // SAFETY: `ctx` is the vector passed below, borrowed for the call.
        let out = unsafe { &mut *ctx.cast::<Vec<(u64, Vec<Vec<u8>>)>>() };
        // SAFETY: the callee passes `num_keys` entries in each array.
        let keys = unsafe { std::slice::from_raw_parts(keys, num_keys) };
        // SAFETY: as above.
        let key_lens = unsafe { std::slice::from_raw_parts(key_lens, num_keys) };
        let path = keys
            .iter()
            .zip(key_lens)
            .map(|(&key, &len)| {
                // SAFETY: each key is valid for its length.
                unsafe { std::slice::from_raw_parts(key.cast::<u8>(), len) }.to_vec()
            })
            .collect();
        out.push((id, path));
    }
    let mut out = Vec::new();
    // SAFETY: `index` is live and not written during the call; `visit` matches the visitor
    // contract and `ctx` points to `out`.
    unsafe {
        CompoundFieldIndex_ForEachTerminalById(index, visit, (&raw mut out).cast());
    }
    out
}

/// Restores a terminal at `path` with `id`, returning the error text on rejection.
fn restore_terminal(
    index: *mut compound_field_index::CompoundFieldIndex,
    path: &[&str],
    id: u64,
    err_len: usize,
) -> Result<(), String> {
    let keys: Vec<*const c_char> = path.iter().map(|key| key.as_ptr().cast()).collect();
    let lens: Vec<usize> = path.iter().map(|key| key.len()).collect();
    let mut err = vec![0 as c_char; err_len.max(1)];
    // SAFETY: `index` is live; `keys` and `lens` hold `path.len()` entries, each key valid for
    // its length; `err` is valid for `err_len` bytes.
    let ok = unsafe {
        CompoundFieldIndex_RestoreTerminal(
            index,
            keys.as_ptr(),
            lens.as_ptr(),
            path.len(),
            id,
            err.as_mut_ptr(),
            err_len,
        )
    };
    if ok { Ok(()) } else { Err(error_text(&err)) }
}

fn free_index(index: *mut compound_field_index::CompoundFieldIndex) {
    // SAFETY: `index` came from `CompoundFieldIndex_New` and is freed once.
    unsafe { CompoundFieldIndex_Free(index) };
}

#[test]
fn saved_terminals_restore_into_a_new_index_with_their_ids() {
    let source = new_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(1);
    for (color, price) in [("red", 1.0), ("blue", 2.0)] {
        push_tag(rows, color);
        // SAFETY: `rows` is live and holds one pushed key.
        unsafe { NestedRows_FinishNumeric(rows, price) };
    }
    index_document(source, 1, rows, 64).unwrap();
    // SAFETY: `rows` came from `NestedRows_New` and is freed once.
    unsafe { NestedRows_Free(rows) };
    let saved = terminals(source);
    assert_eq!(
        saved,
        vec![(0, vec![b"red".to_vec()]), (1, vec![b"blue".to_vec()])]
    );

    let restored = new_index(NestedTerminalKind::Numeric);
    for (id, path) in &saved {
        let path: Vec<&str> = path
            .iter()
            .map(|key| std::str::from_utf8(key).unwrap())
            .collect();
        restore_terminal(restored, &path, *id, 64).unwrap();
    }
    let mut err = [0 as c_char; 64];
    // SAFETY: both indexes are live and not written concurrently; `err` is valid for its length.
    let next = unsafe { CompoundFieldIndex_NextTerminalId(source) };
    // SAFETY: as above.
    let ok = unsafe {
        CompoundFieldIndex_RestoreNextTerminalId(restored, next, err.as_mut_ptr(), err.len())
    };
    assert!(ok, "{}", error_text(&err));
    assert_eq!(terminals(restored), saved);
    // SAFETY: `restored` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NextTerminalId(restored) }, 2);
    free_index(source);
    free_index(restored);
}

#[test]
fn restoring_a_path_longer_than_any_index_reads_none_of_it() {
    let index = new_index(NestedTerminalKind::Tag);
    let mut err = [0 as c_char; 64];
    // Five keys, over `MAX_LEVELS`: the dangling pointers prove nothing is read.
    let dangling = std::ptr::NonNull::<*const c_char>::dangling().as_ptr();
    let lens = std::ptr::NonNull::<usize>::dangling().as_ptr();
    // SAFETY: `index` is live and `err` valid for its length; the key arrays are not read
    // for a count above `MAX_LEVELS`.
    let ok = unsafe {
        CompoundFieldIndex_RestoreTerminal(index, dangling, lens, 5, 0, err.as_mut_ptr(), err.len())
    };
    assert!(!ok);
    assert!(
        error_text(&err).contains("5 values"),
        "{}",
        error_text(&err)
    );
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NumTerminals(index) }, 0);
    free_index(index);
}

#[test]
fn restoring_an_empty_path_is_rejected_for_a_routed_index() {
    let index = new_index(NestedTerminalKind::Tag);
    let mut err = [0 as c_char; 64];
    // SAFETY: `index` is live and `err` valid for its length; no keys are passed.
    let ok = unsafe {
        CompoundFieldIndex_RestoreTerminal(
            index,
            std::ptr::null(),
            std::ptr::null(),
            0,
            0,
            err.as_mut_ptr(),
            err.len(),
        )
    };
    assert!(!ok);
    assert!(
        error_text(&err).contains("0 values"),
        "{}",
        error_text(&err)
    );
    free_index(index);
}

#[test]
fn a_restore_error_is_truncated_to_the_buffer() {
    let index = new_index(NestedTerminalKind::Tag);
    restore_terminal(index, &["red"], 3, 64).unwrap();
    // The same id again, into a buffer of 8 bytes: 7 of text and the NUL.
    let error = restore_terminal(index, &["blue"], 3, 8).unwrap_err();
    assert_eq!(error, "termina");
    // A zero-length buffer is left alone.
    let mut err = [0 as c_char; 1];
    // SAFETY: `index` is live; an `err_len` of zero writes nothing.
    let ok = unsafe { CompoundFieldIndex_RestoreNextTerminalId(index, 0, err.as_mut_ptr(), 0) };
    assert!(!ok);
    assert_eq!(err[0], 0);
    free_index(index);
}

#[test]
fn a_saved_next_id_below_one_in_use_is_rejected() {
    let index = new_index(NestedTerminalKind::Tag);
    restore_terminal(index, &["red"], 3, 64).unwrap();
    let mut err = [0 as c_char; 128];
    // SAFETY: `index` is live and `err` valid for its length.
    let ok =
        unsafe { CompoundFieldIndex_RestoreNextTerminalId(index, 3, err.as_mut_ptr(), err.len()) };
    assert!(!ok);
    assert!(error_text(&err).contains("below 4"), "{}", error_text(&err));
    // SAFETY: `index` is live.
    assert_eq!(unsafe { CompoundFieldIndex_NextTerminalId(index) }, 4);
    free_index(index);
}

#[test]
fn a_drained_numeric_terminal_is_recorded_for_the_collector() {
    let index = new_index(NestedTerminalKind::Numeric);
    // SAFETY: `index` is live and not accessed concurrently.
    unsafe { CompoundFieldIndex_MarkNumericTerminalDrained(index, 4) };
    // SAFETY: `index` is live and not accessed concurrently.
    let drained = unsafe { &mut *index }.take_drained_numeric_terminals();
    assert_eq!(drained, [compound_field_index::TerminalId::new(4)]);
    free_index(index);
}

/// A `color` tag level over a `terminal`, keeping its postings on disk.
fn new_disk_index(terminal: NestedTerminalKind) -> *mut compound_field_index::CompoundFieldIndex {
    let mut err = [0 as c_char; 64];
    // SAFETY: the error buffer is valid for its length.
    let index =
        unsafe { CompoundFieldIndex_New(1, terminal, false, true, err.as_mut_ptr(), err.len()) };
    assert!(!index.is_null());
    index
}

/// Stage `rows` as document `doc_id`, returning the staged writes or the error text.
fn stage_document(
    index: *mut compound_field_index::CompoundFieldIndex,
    doc_id: u64,
    rows: *const compound_field_index_ffi::NestedRows,
) -> Result<*mut compound_field_index_ffi::NestedStagedDocument, String> {
    let mut err = [0 as c_char; 128];
    // SAFETY: every pointer is live and valid for its length.
    let staged = unsafe {
        CompoundFieldIndex_StageDocument(index, doc_id, rows, err.as_mut_ptr(), err.len())
    };
    if staged.is_null() {
        Err(error_text(&err))
    } else {
        Ok(staged)
    }
}

#[test]
fn a_disk_index_reports_its_storage() {
    let memory = new_index(NestedTerminalKind::Numeric);
    let disk = new_disk_index(NestedTerminalKind::Numeric);
    // SAFETY: both indexes are live.
    unsafe {
        assert!(!CompoundFieldIndex_IsOnDisk(memory));
        assert!(CompoundFieldIndex_IsOnDisk(disk));
        CompoundFieldIndex_Free(memory);
        CompoundFieldIndex_Free(disk);
    }
}

#[test]
fn staging_numerics_groups_the_values_per_terminal() {
    let index = new_disk_index(NestedTerminalKind::Numeric);
    let rows = NestedRows_New(1);
    for (color, value) in [("red", 1.0), ("blue", 2.0), ("red", 3.0)] {
        push_tag(rows, color);
        // SAFETY: `rows` is live.
        unsafe { NestedRows_FinishNumeric(rows, value) };
    }
    let staged = stage_document(index, 1, rows).unwrap();

    // SAFETY: `staged` is live, and every index is below the count.
    let terminals: Vec<(u64, Vec<f64>)> = unsafe {
        (0..NestedStagedDocument_NumNumericTerminals(staged))
            .map(|i| {
                let mut id = 0;
                let mut len = 0;
                let values = NestedStagedDocument_NumericTerminal(staged, i, &mut id, &mut len);
                (id, std::slice::from_raw_parts(values, len).to_vec())
            })
            .collect()
    };
    // `red` was routed first, so it holds the first id.
    assert_eq!(terminals, [(0, vec![1.0, 3.0]), (1, vec![2.0])]);

    let mut outcome = CompoundIndexOutcome::default();
    // SAFETY: every pointer is live.
    unsafe { CompoundFieldIndex_ApplyStaged(index, staged, &mut outcome) };
    // Numeric postings live on disk only, so they add no record in RAM.
    assert_eq!(outcome.records, 0);
    // SAFETY: every pointer is live, and freed once.
    unsafe {
        assert_eq!(CompoundFieldIndex_NumTerminals(index), 2);
        NestedStagedDocument_Free(staged);
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn staging_tags_lays_out_each_key_once_with_its_routing_prefix() {
    let index = new_disk_index(NestedTerminalKind::Tag);
    let rows = NestedRows_New(1);
    for (color, value) in [("red", "s"), ("red", "s"), ("red", "m"), ("blue", "s")] {
        push_tag(rows, color);
        // SAFETY: `rows` is live, and `value` is valid for its length.
        unsafe { NestedRows_FinishTag(rows, value.as_ptr().cast(), value.len()) };
    }
    let staged = stage_document(index, 1, rows).unwrap();

    let mut keys = std::ptr::null();
    let mut lens = std::ptr::null();
    // SAFETY: `staged` is live, and the returned arrays hold `count` entries.
    let mut tag_keys: Vec<Vec<u8>> = unsafe {
        let count = NestedStagedDocument_TagKeys(staged, &mut keys, &mut lens);
        (0..count)
            .map(|i| std::slice::from_raw_parts((*keys.add(i)).cast::<u8>(), *lens.add(i)).to_vec())
            .collect()
    };
    tag_keys.sort();
    assert_eq!(
        tag_keys,
        [b"blue\0s".to_vec(), b"red\0m".to_vec(), b"red\0s".to_vec()]
    );

    let mut outcome = CompoundIndexOutcome::default();
    // SAFETY: every pointer is live.
    unsafe { CompoundFieldIndex_ApplyStaged(index, staged, &mut outcome) };
    assert_eq!(outcome.new_terminals, 2);
    assert_eq!(outcome.records, 3);
    // SAFETY: every pointer is live, and freed once.
    unsafe {
        NestedStagedDocument_Free(staged);
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

/// Stage and apply `prices`, each under its color, as one document of a disk numeric index.
fn commit_prices(
    index: *mut compound_field_index::CompoundFieldIndex,
    doc_id: u64,
    prices: &[(&str, f64)],
) {
    let rows = NestedRows_New(1);
    for &(color, price) in prices {
        push_tag(rows, color);
        // SAFETY: `rows` is live.
        unsafe { NestedRows_FinishNumeric(rows, price) };
    }
    let staged = stage_document(index, doc_id, rows).unwrap();
    let mut outcome = CompoundIndexOutcome::default();
    // SAFETY: every pointer is live, and freed once.
    unsafe {
        CompoundFieldIndex_ApplyStaged(index, staged, &mut outcome);
        NestedStagedDocument_Free(staged);
        NestedRows_Free(rows);
    }
}

#[test]
fn a_numeric_drop_removes_the_terminals_the_disk_index_dropped() {
    let index = new_disk_index(NestedTerminalKind::Numeric);
    commit_prices(index, 1, &[("red", 1.0), ("blue", 2.0)]);
    // SAFETY: `index` is live.
    unsafe {
        CompoundFieldIndex_MarkNumericTerminalDrained(index, 0);
        CompoundFieldIndex_MarkNumericTerminalDrained(index, 1);
    }

    // SAFETY: `index` is live.
    let drop = unsafe { CompoundFieldIndex_BeginNumericDrop(index) };
    // SAFETY: `drop` is live, and every index is below its length.
    let ids: Vec<u64> = unsafe {
        (0..NestedNumericDrop_Len(drop))
            .map(|i| NestedNumericDrop_Id(drop, i))
            .collect()
    };
    assert_eq!(ids, [0, 1]);
    // The disk index frees red's storage and keeps blue's.
    // SAFETY: `drop` is live, and 0 is below its length.
    unsafe { NestedNumericDrop_MarkDropped(drop, 0) };
    // SAFETY: `drop` began on `index`, and is finished once.
    let removed = unsafe { CompoundFieldIndex_FinishNumericDrop(index, drop) };

    assert_eq!(removed, 1);
    // SAFETY: `index` is live, and freed once.
    unsafe {
        assert_eq!(CompoundFieldIndex_NumTerminals(index), 1);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn compaction_counts_a_disk_tag_down_and_drops_its_emptied_terminal() {
    let index = new_disk_index(NestedTerminalKind::Tag);
    let rows = NestedRows_New(1);
    push_tag(rows, "red");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishTag(rows, c"silk".as_ptr(), 4) };
    let staged = stage_document(index, 1, rows).unwrap();
    let mut outcome = CompoundIndexOutcome::default();
    let key = b"red\0silk";
    // SAFETY: every pointer is live, valid for its length, and freed once.
    unsafe {
        CompoundFieldIndex_ApplyStaged(index, staged, &mut outcome);
        assert!(CompoundFieldIndex_DecrementDiskTag(
            index,
            key.as_ptr().cast(),
            key.len(),
            1
        ));
        assert_eq!(CompoundFieldIndex_NumTerminals(index), 0);
        NestedStagedDocument_Free(staged);
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}

#[test]
fn discarding_an_aborted_document_removes_the_tag_terminals_it_created() {
    let index = new_disk_index(NestedTerminalKind::Tag);
    let rows = NestedRows_New(1);
    push_tag(rows, "red");
    // SAFETY: `rows` is live.
    unsafe { NestedRows_FinishTag(rows, c"silk".as_ptr(), 4) };
    let staged = stage_document(index, 1, rows).unwrap();
    // SAFETY: every pointer is live, and freed once.
    unsafe {
        assert_eq!(CompoundFieldIndex_NumTerminals(index), 1);
        CompoundFieldIndex_DiscardStaged(index, staged);
        assert_eq!(CompoundFieldIndex_NumTerminals(index), 0);
        NestedStagedDocument_Free(staged);
        NestedRows_Free(rows);
        CompoundFieldIndex_Free(index);
    }
}
