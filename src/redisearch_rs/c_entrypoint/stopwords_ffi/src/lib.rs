/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Shared stopword lists and their C argument, persistence and rendering boundaries.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use redis_module::logging::{RedisLogLevel, log_io_error};
use redis_module::{RedisModule_InfoAddFieldCString, RedisModuleIO, raw};
use redis_reply::{RedisModuleCtx, Replier};
use std::{
    ffi::{c_char, c_int, c_void},
    ptr::{self, NonNull},
    slice,
    sync::{Arc, Mutex},
};

/// An immutable list, opaque to C.
///
/// Only [`owned`] creates a reference-counted list, because
/// [`StopWordList_Ref`] and [`StopWordList_Unref`] treat such a pointer as
/// coming from [`Arc::into_raw`]; any other list is left alone by them.
pub struct StopWordList {
    words: stopwords::StopWordList,
    ownership: Ownership,
}

/// Whether [`StopWordList_Ref`] and [`StopWordList_Unref`] manage the list's lifetime.
enum Ownership {
    /// Owned elsewhere, such as by a global until [`StopWordList_FreeGlobals`];
    /// reference counting leaves it alone.
    Borrowed,
    /// Released by the last [`StopWordList_Unref`].
    Counted,
}

impl From<stopwords::StopWordList> for StopWordList {
    /// Wrap `words` for a caller that keeps ownership; reference counting is a no-op on it.
    fn from(words: stopwords::StopWordList) -> Self {
        Self {
            words,
            ownership: Ownership::Borrowed,
        }
    }
}

/// One retained C list reference, released on replacement or destruction.
pub struct RetainedStopWords(NonNull<StopWordList>);

impl RetainedStopWords {
    /// Retain a non-null list; null means no filtering.
    ///
    /// # Safety
    /// 1. `list` is null or a live [`StopWordList`] constructor pointer. Borrowed lists
    ///    must outlive this handle; counted lists need one live reference during this call.
    pub unsafe fn retain(list: *mut StopWordList) -> Option<Self> {
        let pointer = NonNull::new(list)?;
        // SAFETY: 1. The caller keeps a constructor pointer alive through retention.
        unsafe { StopWordList_Ref(list) };
        Some(Self(pointer))
    }

    /// Borrow the native list while its retained reference is live.
    pub const fn words(&self) -> &stopwords::StopWordList {
        // SAFETY: 1 of retain: a constructor supplied the aligned, initialized list.
        // This handle retains its counted reference or borrows it for its entire lifetime;
        // neither path permits mutation while this shared reference exists.
        &unsafe { self.0.as_ref() }.words
    }
}

impl Drop for RetainedStopWords {
    fn drop(&mut self) {
        // SAFETY: 1 of StopWordList_Unref: retain acquired this handle's live constructor
        // reference. Drop consumes that reference once; a borrowed list still outlives it.
        unsafe { StopWordList_Unref(self.0.as_ptr()) };
    }
}

// Boxed so each list lives outside its slot: locking a slot borrows its contents
// exclusively, which would invalidate pointers to a list stored inline.
static DEFAULT: Mutex<Option<Box<StopWordList>>> = Mutex::new(None);
static EMPTY: Mutex<Option<Box<StopWordList>>> = Mutex::new(None);

/// Point to the [`Ownership::Borrowed`] list held in `slot`, building it from
/// `words` on first use.
///
/// Every call returns the same pointer until [`StopWordList_FreeGlobals`]
/// empties `slot`.
fn shared(
    slot: &Mutex<Option<Box<StopWordList>>>,
    words: impl FnOnce() -> stopwords::StopWordList,
) -> *mut StopWordList {
    let mut slot = slot.lock().expect("stopword globals poisoned");
    let list = slot.get_or_insert_with(|| Box::new(words().into()));
    // Borrow immutably: earlier callers still hold pointers to this list, and an
    // exclusive borrow would invalidate them. C never writes through the result.
    ptr::from_ref(list.as_ref()).cast_mut()
}

#[track_caller]
fn debug_assert_non_null<T>(pointer: *const T) -> *const T {
    debug_assert!(!pointer.is_null());
    pointer
}

/// Hand `words` to C as a reference-counted list, with the caller holding its
/// only reference, to be released by [`StopWordList_Unref`].
pub fn owned(words: stopwords::StopWordList) -> *mut StopWordList {
    Arc::into_raw(Arc::new(StopWordList {
        words,
        ownership: Ownership::Counted,
    }))
    .cast_mut()
}

/// Borrow the shared English list until [`StopWordList_FreeGlobals`].
#[unsafe(no_mangle)]
pub extern "C" fn DefaultStopWordList() -> *mut StopWordList {
    shared(&DEFAULT, stopwords::StopWordList::default)
}

/// Release shared lists. Later constructors may initialize them again.
///
/// # Safety
/// 1. No shared list pointers may be in use, including concurrently with this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_FreeGlobals() {
    for slot in [&DEFAULT, &EMPTY] {
        slot.lock().expect("stopword globals poisoned").take();
    }
}

/// Consume at most [`MAX_STOPWORDLIST_SIZE`](stopwords::MAX_STOPWORDLIST_SIZE) remaining cursor arguments.
/// An empty cursor returns the shared empty list; otherwise the caller owns one reference.
///
/// # Safety
/// 1. `cursor` must be aligned, [valid] and exclusively accessible, initialized as a C
///    string, Redis string or SDS cursor with readable arguments for the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewStopWordListAC(cursor: *mut ffi::ArgsCursor) -> *mut StopWordList {
    // SAFETY: 1. The caller supplies an initialized, exclusive cursor.
    let ac = unsafe { cursor.as_mut() }.expect("null cursor");
    let count = ac.argc - ac.offset;
    if count == 0 {
        return shared(&EMPTY, || stopwords::StopWordList::new([]));
    }
    let words = (0..count).map(|_| {
        let mut len = 0;
        // SAFETY: 1. count is bounded by the remaining readable arguments.
        let word = unsafe { ffi::AC_GetStringNC(ac, &raw mut len) };
        let word = debug_assert_non_null(word);
        // SAFETY: 1. The argument buffer remains readable for this construction.
        unsafe { slice::from_raw_parts(word.cast(), len) }
    });
    owned(stopwords::StopWordList::new(words))
}

/// Whether the `len` bytes at `term` are a stopword of `list`, as decided by
/// [`stopwords::StopWordList::contains`].
///
/// Returns `1` when they are, and `0` when they are not or when `list` or
/// `term` is null.
///
/// # Safety
/// 1. A non-null `list` must point to a [valid], immutably borrowed [`StopWordList`].
/// 2. A non-null `term` must be [valid] for reading `len` initialized bytes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_Contains(
    list: *const StopWordList,
    term: *const c_char,
    len: usize,
) -> c_int {
    if list.is_null() || term.is_null() {
        return 0;
    }
    // SAFETY: 1. The null case was handled above.
    let list = unsafe { list.as_ref().expect("list is non-null") };
    // SAFETY: 2. The caller provides initialized bytes for the explicit length.
    let term = unsafe { slice::from_raw_parts(term.cast(), len) };
    list.words.contains(term).into()
}

/// Retain a custom list; shared globals remain borrowed.
///
/// # Safety
/// 1. `list` must be a [valid] pointer obtained from a list constructor, with a live reference.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_Ref(list: *mut StopWordList) {
    // SAFETY: 1. The caller keeps the list alive throughout the ownership check.
    if let Ownership::Counted = unsafe { list.as_ref() }
        .expect("list is non-null")
        .ownership
    {
        // SAFETY: 1. Custom constructors return Arc::into_raw pointers with a live count.
        unsafe { Arc::increment_strong_count(list) };
    }
}

/// Release one custom reference; shared globals remain borrowed.
///
/// # Safety
/// 1. `list` must be a [valid] constructor pointer; this consumes one custom reference.
///    The pointer must not be used after its last custom reference is released.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_Unref(list: *mut StopWordList) {
    // SAFETY: 1. The caller transfers a live reference.
    if let Ownership::Counted = unsafe { list.as_ref() }
        .expect("list is non-null")
        .ownership
    {
        // SAFETY: 1. The caller transfers one live Arc reference.
        unsafe { Arc::decrement_strong_count(list) };
    }
}

/// Restore a list owned by the caller, or return null on an IO or count error.
///
/// # Safety
/// 1. `rdb` must be a [valid], exclusively accessible Redis RDB reader.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_RdbLoad(
    rdb: *mut raw::RedisModuleIO,
    _encver: c_int,
) -> *mut StopWordList {
    let rdb = debug_assert_non_null(rdb).cast_mut();
    match stopwords::StopWordList::load(&mut RedisModuleIO::new(rdb)) {
        Ok(list) => owned(list),
        Err(error @ stopwords::LoadError::TooManyWords(_)) => {
            log_io_error(rdb, RedisLogLevel::Warning, &error.to_string());
            ptr::null_mut()
        }
        Err(stopwords::LoadError::Io(_)) => ptr::null_mut(),
    }
}

/// Persist a list through Redis RDB IO.
///
/// # Safety
/// 1. `rdb` must be a [valid], exclusively accessible Redis RDB writer.
/// 2. `list` must point to a [valid], immutably borrowed [`StopWordList`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_RdbSave(
    rdb: *mut raw::RedisModuleIO,
    list: *mut StopWordList,
) {
    let rdb = debug_assert_non_null(rdb).cast_mut();
    // SAFETY: 2. The caller keeps the list alive and immutable.
    let list = unsafe { list.as_ref() }.expect("list is non-null");
    list.words.save(&mut RedisModuleIO::new(rdb));
}

/// Add the stopword field; a null list adds nothing.
///
/// # Safety
/// 1. `ctx` must be a [valid], exclusively accessible Redis INFO context.
/// 2. A non-null `list` must point to a [valid], immutably borrowed [`StopWordList`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn AddStopWordsListToInfo(
    ctx: *mut raw::RedisModuleInfoCtx,
    list: *mut StopWordList,
) {
    if list.is_null() {
        return;
    }
    let ctx = debug_assert_non_null(ctx).cast_mut();
    // SAFETY: 2. The null case was handled above.
    let list = unsafe { list.as_ref() }.expect("list is non-null");
    let mut words = list.words.info_string();
    words.push(0);
    // SAFETY: Redis initializes its API table before any module commands run.
    let add_field = unsafe { RedisModule_InfoAddFieldCString }.expect("INFO API unset");
    // SAFETY: 1. Both strings are NUL-terminated and live throughout the call.
    unsafe { add_field(ctx, c"stop_words".as_ptr(), words.as_ptr().cast()) };
}

/// Reply with the stored words as a single array, written directly through `ctx`.
///
/// The array bypasses any reply builder the caller holds, so the caller must
/// account for it there as one externally written element.
///
/// # Safety
/// 1. `ctx` must be a [valid] Redis module context that is building a reply.
/// 2. `list` must point to a [valid], immutably borrowed [`StopWordList`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ReplyWithStopWordsList(
    ctx: *mut RedisModuleCtx,
    list: *const StopWordList,
) {
    let ctx = NonNull::new(ctx).expect("ctx is non-null");
    // SAFETY: 2. The caller keeps the list alive and immutable.
    let list = unsafe { list.as_ref() }.expect("list is non-null");
    // SAFETY: 1.
    let mut replier = unsafe { Replier::new(ctx) };
    let mut array = replier.array();
    for word in list.words.iter() {
        array.string_buffer(&word);
    }
}

/// Hash the unique sorted stored keys with the shared SHA1 framing.
///
/// # Safety
/// 1. `list` must point to a [valid], immutably borrowed [`StopWordList`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn StopWordList_Fingerprint(list: *const StopWordList) -> u64 {
    /// # Safety
    /// 1. `hash` must be a live SHA1 context; `value` must borrow a live stopword list.
    unsafe extern "C" fn visit(hash: *mut ffi::Sha1Context, value: *const c_void) {
        let hash = debug_assert_non_null(hash).cast_mut();
        // SAFETY: 1. ComputeValue passes back the list pointer unchanged.
        let list = unsafe { value.cast::<StopWordList>().as_ref() }.expect("list is non-null");
        // SAFETY: 1. ComputeValue supplies a live context for the callback.
        unsafe { ffi::Sha1_UpdateU64(hash, list.words.len() as u64) };
        for word in list.words.iter() {
            // SAFETY: 1. The owned key stays readable throughout this update.
            unsafe { ffi::Sha1_UpdateBuffer(hash, word.as_ptr().cast(), word.len()) };
        }
    }
    // SAFETY: 1. visit borrows list only during this synchronous callback.
    unsafe { ffi::Sha1_ComputeValue(Some(visit), list.cast()) }
}
