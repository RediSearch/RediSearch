/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ptr;
#[cfg(not(miri))]
use stopwords::MAX_STOPWORDLIST_SIZE as LIMIT;
use stopwords_ffi::*;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn list<'a>(words: impl IntoIterator<Item = &'a [u8]>) -> StopWordList {
    stopwords::StopWordList::new(words).into()
}

#[test]
#[cfg(not(miri))]
fn cursor_consumes_at_most_the_input_limit() {
    for (name, count, consumed, last) in [
        ("single", 1, 1, 1),
        ("limit", LIMIT, LIMIT, 1),
        ("over limit", LIMIT + 1, LIMIT, 0),
    ] {
        let mut words = vec![c"FOO".as_ptr().cast_mut().cast(); count + 1];
        words[0] = c"ignored".as_ptr().cast_mut().cast();
        words[count] = c"LAST".as_ptr().cast_mut().cast();
        let mut cursor = ffi::ArgsCursor {
            objs: words.as_mut_ptr(),
            type_: ffi::ACType_AC_TYPE_CHAR as i32,
            argc: words.len(),
            offset: 1,
        };
        // SAFETY: 1. The exclusive cursor borrows live C strings through words.
        let list = unsafe { NewStopWordListAC(&raw mut cursor) };
        assert_eq!(cursor.offset, 1 + consumed, "{name}");
        // SAFETY: 1, 2. list owns a live reference and the search buffer is readable.
        let found = unsafe { StopWordList_Contains(list, c"last".as_ptr(), 4) };
        assert_eq!(found, last, "{name}");
        // SAFETY: 1. Consumes the constructor's sole reference.
        unsafe { StopWordList_Unref(list) };
    }
}

// `strlen` would store the empty word instead.
#[test]
#[cfg(not(miri))]
fn cursor_words_keep_their_explicit_length() {
    let word = b"\0FOO";
    // SAFETY: The source bytes are readable for the supplied length.
    let string = unsafe { ffi::sdsnewlen(word.as_ptr().cast(), word.len()) };
    let mut object = string.cast();
    let mut cursor = ffi::ArgsCursor {
        objs: &raw mut object,
        type_: ffi::ACType_AC_TYPE_SDS as i32,
        argc: 1,
        offset: 0,
    };
    // SAFETY: 1. The exclusive cursor borrows the live SDS.
    let list = unsafe { NewStopWordListAC(&raw mut cursor) };
    // SAFETY: The list owns its normalized copy; release the input.
    unsafe { ffi::sdsfree(string) };
    for (term, expected) in [(word.as_slice(), 1), (b"", 0)] {
        // SAFETY: 1, 2. list is live and term is readable through its explicit length.
        let found = unsafe { StopWordList_Contains(list, term.as_ptr().cast(), term.len()) };
        assert_eq!(found, expected, "{term:?}");
    }
    // SAFETY: 1. Consumes the constructor's sole reference.
    unsafe { StopWordList_Unref(list) };
}

#[test]
fn shared_lists_survive_references() {
    let _lock = GLOBALS.lock().unwrap();
    let mut cursor = ffi::ArgsCursor {
        objs: ptr::null_mut(),
        type_: 0,
        argc: 0,
        offset: 0,
    };
    // SAFETY: 1. An empty cursor needs no argument buffers.
    let empty = unsafe { NewStopWordListAC(&raw mut cursor) };
    for (name, list, expected) in [("empty", empty, 0), ("default", DefaultStopWordList(), 1)] {
        // SAFETY: 1. The global owns this live list.
        unsafe { StopWordList_Ref(list) };
        // SAFETY: 1. Shared references are borrowed; neither unref consumes the global.
        unsafe { StopWordList_Unref(list) };
        // SAFETY: 1. The same shared pointer remains borrowed from its global.
        unsafe { StopWordList_Unref(list) };
        // SAFETY: 1, 2. The global still owns list; the search buffer is readable.
        let found = unsafe { StopWordList_Contains(list, c"THE".as_ptr(), 3) };
        assert_eq!(found, expected, "{name}");
    }
    // SAFETY: 1. The test mutex excludes other users; no pointer survives cleanup.
    unsafe { StopWordList_FreeGlobals() };
}

static GLOBALS: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn shared_list_pointers_stay_valid_after_later_requests() {
    let _lock = GLOBALS.lock().unwrap();
    let first = DefaultStopWordList();
    DefaultStopWordList();
    // SAFETY: 1, 2. The global still owns first; the search buffer is readable.
    let found = unsafe { StopWordList_Contains(first, c"the".as_ptr(), 3) };
    assert_eq!(found, 1);
    // SAFETY: 1. The test mutex excludes other users; no pointer survives cleanup.
    unsafe { StopWordList_FreeGlobals() };
}

#[test]
fn free_globals_allows_reinit() {
    let _lock = GLOBALS.lock().unwrap();
    DefaultStopWordList();
    // SAFETY: 1. No shared pointer is borrowed by this test or another global test.
    unsafe { StopWordList_FreeGlobals() };
    let recreated = DefaultStopWordList();
    // SAFETY: 1, 2. The newly initialized global owns list; the term is readable.
    let found = unsafe { StopWordList_Contains(recreated, c"the".as_ptr(), 3) };
    assert_eq!(found, 1);
    // SAFETY: 1. The test mutex excludes other users; no pointer survives cleanup.
    unsafe { StopWordList_FreeGlobals() };
}

// Miri reports a use after free if an early release frees the list, and a leak
// if the last release does not.
#[test]
fn custom_list_lives_until_last_unref() {
    let custom = owned(stopwords::StopWordList::new([b"CUSTOM".as_slice()]));
    // SAFETY: 1. custom holds its constructor's live reference.
    unsafe { StopWordList_Ref(custom) };
    // SAFETY: 1. Release one of the two live references.
    unsafe { StopWordList_Unref(custom) };
    // SAFETY: 1, 2. One reference keeps custom alive; the term is readable.
    let found = unsafe { StopWordList_Contains(custom, c"custom".as_ptr(), 6) };
    assert_eq!(found, 1);
    // SAFETY: 1. Release the final reference; custom is not used again.
    unsafe { StopWordList_Unref(custom) };
}

#[test]
fn retaining_null_disables_filtering() {
    // SAFETY: 1. Null is explicitly accepted.
    assert!(unsafe { RetainedStopWords::retain(ptr::null_mut()) }.is_none());
}

#[test]
fn retained_counted_list_holds_one_reference_until_dropped() {
    // SAFETY: 1 of Arc::from_raw: owned transfers the sole strong reference of an
    // Arc::into_raw pointer, reconstructed once with its original type.
    let custom = unsafe {
        std::sync::Arc::from_raw(owned(stopwords::StopWordList::new([b"custom".as_slice()])))
    };
    // SAFETY: 1. custom keeps this constructor list live through retention.
    let retained =
        unsafe { RetainedStopWords::retain(std::sync::Arc::as_ptr(&custom).cast_mut()) }.unwrap();
    assert_eq!(std::sync::Arc::strong_count(&custom), 2);
    assert!(retained.words().contains(b"custom"));
    drop(retained);
    assert_eq!(std::sync::Arc::strong_count(&custom), 1);
}

// Miri reports a use after free if dropping the handle frees the borrowed list.
#[test]
fn retained_borrowed_list_outlives_its_handle() {
    let mut words = list([b"word".as_slice()]);
    // SAFETY: 1. words is a borrowed constructor list that outlives the handle.
    let retained = unsafe { RetainedStopWords::retain(&raw mut words) }.unwrap();
    assert!(retained.words().contains(b"word"));
    drop(retained);
    // SAFETY: 1, 2. words is still live; the search buffer is readable.
    let found = unsafe { StopWordList_Contains(&raw mut words, c"word".as_ptr(), 4) };
    assert_eq!(found, 1);
}

#[test]
fn null_list_or_term_never_matches() {
    let mut list = list([b"word".as_slice()]);
    // SAFETY: 1, 2. A null term is explicitly accepted; list is live.
    let found = unsafe { StopWordList_Contains(&raw mut list, ptr::null(), 4) };
    assert_eq!(found, 0);
    // SAFETY: 1, 2. A null list is explicitly accepted; the search buffer is readable.
    let found = unsafe { StopWordList_Contains(ptr::null(), c"word".as_ptr(), 4) };
    assert_eq!(found, 0);
}

// Miri cannot write the extern static that holds the Redis INFO API.
#[cfg(not(miri))]
mod info {
    use super::*;
    use std::{
        ffi::{CStr, c_char, c_int},
        sync::Once,
    };

    /// Fields recorded by [`record_info_field`], as `(name, value)` pairs.
    type InfoFields = Vec<(Vec<u8>, Vec<u8>)>;

    /// Stand-in for the Redis INFO API that records each field it is given.
    ///
    /// # Safety
    /// 1. `ctx` must point to a live, exclusively borrowed [`InfoFields`].
    /// 2. `field` and `value` must point to valid NUL-terminated strings.
    unsafe extern "C" fn record_info_field(
        ctx: *mut redis_module::raw::RedisModuleInfoCtx,
        field: *const c_char,
        value: *const c_char,
    ) -> c_int {
        // SAFETY: 1.
        let fields =
            unsafe { ctx.cast::<InfoFields>().as_mut() }.expect("INFO context is non-null");
        // SAFETY: 2.
        let field = unsafe { CStr::from_ptr(field) };
        // SAFETY: 2.
        let value = unsafe { CStr::from_ptr(value) };
        fields.push((field.to_bytes().to_vec(), value.to_bytes().to_vec()));
        0
    }

    /// The fields [`AddStopWordsListToInfo`] adds for `list`.
    fn info_fields(list: *mut StopWordList) -> InfoFields {
        static INSTALL: Once = Once::new();
        // SAFETY: Only the INFO tests use this API, and `Once` orders the single write
        // before every test thread's read.
        INSTALL.call_once(|| unsafe {
            redis_module::RedisModule_InfoAddFieldCString = Some(record_info_field);
        });
        let mut fields = InfoFields::new();
        // SAFETY: 1. The recorder treats ctx as the live, exclusive `fields`.
        // 2. Callers pass null or a live list.
        unsafe { AddStopWordsListToInfo((&raw mut fields).cast(), list) };
        fields
    }

    #[test]
    fn info_adds_the_rendered_stop_words_field() {
        for (name, words, expected) in [
            ("empty", vec![], b"".as_slice()),
            (
                "two words",
                vec![b"zebra".as_slice(), b"APPLE"],
                b"\"apple\",\"zebra\"",
            ),
        ] {
            let mut list = list(words);
            assert_eq!(
                info_fields(&raw mut list),
                [(b"stop_words".to_vec(), expected.to_vec())],
                "{name}"
            );
        }
    }

    #[test]
    fn null_list_adds_no_info_field() {
        assert_eq!(info_fields(ptr::null_mut()), []);
    }
}

#[test]
#[cfg(not(miri))]
fn reply_lists_sorted_words_as_one_array() {
    use redis_mock::reply::{ReplyValue, capture_replies};
    redis_mock::init_redis_module_mock();
    let list = list([b"zebra".as_slice(), b"APPLE"]);
    let replies = capture_replies(|| {
        // SAFETY: 1. The reply mocks never dereference the context.
        // 2. list is live and immutable for the call.
        unsafe { ReplyWithStopWordsList(ptr::NonNull::dangling().as_ptr(), &raw const list) }
    });
    assert_eq!(
        replies,
        [ReplyValue::Array(vec![
            ReplyValue::StringBuffer("apple".to_owned()),
            ReplyValue::StringBuffer("zebra".to_owned()),
        ])]
    );
}

// The fingerprint is compared across cluster nodes, so it must not change between
// versions. The value is the leading eight bytes of the SHA1 of the count and the
// length-prefixed sorted words, all lengths as big-endian 64-bit integers.
#[test]
#[cfg(not(miri))]
fn fingerprint_is_stable_across_versions() {
    // SAFETY: 1. The temporary list lives through the synchronous hash call.
    let fingerprint = unsafe { StopWordList_Fingerprint(&list([b"zebra".as_slice(), b"APPLE"])) };
    assert_eq!(fingerprint, 0x4ec1_4b85_f805_590e);
}

#[test]
#[cfg(not(miri))]
fn fingerprints_depend_on_content() {
    for (name, first, second) in [
        (
            "word contents",
            vec![b"apple".as_slice(), b"zebra"],
            vec![b"apple".as_slice(), b"zebras"],
        ),
        (
            "word boundaries",
            vec![b"a".as_slice(), b"bc"],
            vec![b"ab".as_slice(), b"c"],
        ),
    ] {
        // SAFETY: 1. Each temporary list lives through its synchronous hash call.
        let first = unsafe { StopWordList_Fingerprint(&list(first)) };
        // SAFETY: 1. Each temporary list lives through its synchronous hash call.
        let second = unsafe { StopWordList_Fingerprint(&list(second)) };
        assert_ne!(first, second, "{name}");
    }
}

#[test]
#[cfg(not(miri))]
fn rdb_errors_return_null_and_warn_only_for_oversized_counts() {
    use redis_module::raw;
    use std::ffi::{CStr, c_char, c_int};
    #[repr(C)]
    struct TestRdb {
        count: u64,
        error: c_int,
        level: [c_char; 16],
        warning: [c_char; 128],
    }
    unsafe extern "C" {
        fn StopwordsTest_LoadUnsigned(io: *mut raw::RedisModuleIO) -> u64;
        fn StopwordsTest_LoadStringBuffer(
            io: *mut raw::RedisModuleIO,
            len: *mut usize,
        ) -> *mut c_char;
        fn StopwordsTest_IsIOError(io: *mut raw::RedisModuleIO) -> c_int;
        fn StopwordsTest_LogIOError(
            io: *mut raw::RedisModuleIO,
            level: *const c_char,
            fmt: *const c_char,
            ...
        );
    }
    // SAFETY: Only this test uses Redis RDB IO, with the layout-matched TestRdb.
    unsafe { raw::RedisModule_LoadUnsigned = Some(StopwordsTest_LoadUnsigned) };
    // SAFETY: Only this test uses Redis RDB IO, with the layout-matched TestRdb.
    unsafe { raw::RedisModule_LoadStringBuffer = Some(StopwordsTest_LoadStringBuffer) };
    // SAFETY: Only this test uses Redis RDB IO, with the layout-matched TestRdb.
    unsafe { raw::RedisModule_IsIOError = Some(StopwordsTest_IsIOError) };
    // SAFETY: Only this test uses Redis RDB IO, with a genuine C variadic callback.
    unsafe { raw::RedisModule_LogIOError = Some(StopwordsTest_LogIOError) };
    for (name, count, level, warning) in [
        (
            "oversized",
            LIMIT as u64 + 1,
            c"warning",
            format!(
                "RDB Load: Stopword list size ({}) exceeds maximum allowed ({LIMIT})",
                LIMIT + 1
            ),
        ),
        ("truncated", 1, c"", String::new()),
    ] {
        let mut io = TestRdb {
            count,
            error: 0,
            level: [0; 16],
            warning: [0; 128],
        };
        // SAFETY: 1. The callbacks exclusively access this live, layout-matched state.
        let loaded = unsafe { StopWordList_RdbLoad((&raw mut io).cast(), 0) };
        assert!(loaded.is_null(), "{name}");
        // SAFETY: The callbacks leave NUL-terminated strings in these fixed buffers.
        let logged_level = unsafe { CStr::from_ptr(io.level.as_ptr()) };
        assert_eq!(logged_level, level, "{name}");
        // SAFETY: The callbacks leave NUL-terminated strings in these fixed buffers.
        let logged_warning = unsafe { CStr::from_ptr(io.warning.as_ptr()) };
        assert_eq!(logged_warning.to_bytes(), warning.as_bytes(), "{name}");
    }
}
