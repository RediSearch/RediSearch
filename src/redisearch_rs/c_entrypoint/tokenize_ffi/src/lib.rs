/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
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

//! C tokenizer callbacks and GIL-protected pools; scanning lives in [`tokenize`].

use language_ffi::RSLanguage;
use std::{
    borrow::Cow,
    ffi::{c_char, c_void},
    ptr, slice,
};
use stemmer_ffi::Stemmer;
use stopwords_ffi::{RetainedStopWords, StopWordList};
use tokenize::Scanner;

/// Buffer-copy obligations for forward indexing.
#[repr(C)]
#[cheadergen::config(export)]
pub enum TokenFlags {
    #[cheadergen(rename = "Token_CopyRaw")]
    CopyRaw = 1,
    #[cheadergen(rename = "Token_CopyStem")]
    CopyStem = 2,
}

/// Output storage owned by the caller, with document and stemmer borrows.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct Token {
    pub tok: *const c_char,
    pub tokLen: u32,
    pub flags: u32,
    pub stem: *const c_char,
    pub phoneticsPrimary: *mut c_char,
    pub stemLen: u32,
    pub raw: *const c_char,
    pub rawLen: u32,
    pub pos: u32,
    pub allocatedTok: *mut c_char,
}

/// Shared prefix also embedded by the Chinese C implementation.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct TokenizerCtx {
    pub text: *mut c_char,
    pub len: usize,
    pub stopwords: *mut StopWordList,
    pub lastOffset: u32,
    pub options: u16,
    pub empty_input: bool,
}

/// Backend owning a tokenizer and its pool.
#[repr(C)]
#[cheadergen::config(export)]
pub enum TokenizerBackend {
    #[cheadergen(rename = "TokenizerBackend_Simple")]
    Simple,
    #[cheadergen(rename = "TokenizerBackend_Chinese")]
    Chinese,
}

/// A tokenizer accessed exclusively through its callbacks until released.
///
/// # Callback safety
/// 1. Every callback receives a non-null, aligned, live owner from the matching constructor,
///    with exclusive access to its initialized state. [`Self::Free`] consumes it exactly once
///    without accessing its borrowed document.
/// 2. [`Self::Start`]'s document pointer is non-null even when `len` is zero. It points to
///    `len` initialized, writable bytes within one live allocation, with `len <= isize::MAX`.
///    The buffer stays live through the last [`Self::Next`] call; callbacks have exclusive
///    access to the bytes they mutate. Document, owner, stemmer, and output do not overlap.
/// 3. For the Chinese backend, the document additionally has a NUL at offset `len`, readable
///    in the same allocation, and no earlier NUL. This backend scans to NUL rather than using
///    `len` as a bound; the simple backend scans at most `len` bytes and needs no terminator.
/// 4. Non-null stemmers are live, aligned constructor results, exclusively borrowed through
///    their last use by [`Self::Next`]. Stopwords satisfy [`RetainedStopWords::retain`]'s
///    requirements: the simple backend retains them on construction and [`Self::Reset`].
///    The Chinese backend borrows its constructor's stopwords until destruction.
/// 5. [`Self::Next`]'s output points to non-null, aligned, exclusively writable storage for
///    one [`Token`]. Fields may be uninitialized except [`Token::phoneticsPrimary`], which
///    must own a live Redis allocation or be null when phonetics is enabled. A successful
///    call initializes every other field; callers must not read uninitialized fields.
/// 6. Returned allocated tokens and phonetics belong to the caller; release allocated tokens
///    before reusing their output storage. Stems live until the next stemmer call, and token
///    bytes marked [`TokenFlags::CopyRaw`] must be copied before the next tokenizer callback.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct RSTokenizer {
    pub ctx: TokenizerCtx,
    pub backend: TokenizerBackend,
    pub Next: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut Token) -> u32>,
    pub Free: Option<unsafe extern "C" fn(*mut RSTokenizer)>,
    pub Start: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut c_char, usize, u16)>,
    pub Reset: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut Stemmer, *mut StopWordList, u16)>,
}

#[cheadergen::config(export)]
pub const TOKENIZE_DEFAULT_OPTIONS: u16 = 0;
#[cheadergen::config(export)]
pub const TOKENIZE_NOMODIFY: u16 = 1;
#[cheadergen::config(export)]
pub const TOKENIZE_NOSTEM: u16 = 2;
#[cheadergen::config(export)]
pub const TOKENIZE_PHONETICS: u16 = 4;
#[cheadergen::config(export)]
pub const STEM_TOKEN_FACTOR: f64 = 0.2;

#[repr(C)]
struct SimpleTokenizer {
    base: RSTokenizer,
    next: Option<usize>,
    stemmer: *mut Stemmer,
    words: Option<RetainedStopWords>,
}

#[track_caller]
fn debug_assert_non_null<T>(pointer: *mut T) -> *mut T {
    debug_assert!(!pointer.is_null());
    pointer
}

/// # Safety
/// 1. `base` is an exclusively accessible simple owner and inputs satisfy
///    [`RSTokenizer`]'s document borrowing requirements.
unsafe extern "C" fn start(base: *mut RSTokenizer, text: *mut c_char, len: usize, options: u16) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { &mut *base.cast::<SimpleTokenizer>() };
    owner.base.ctx.text = debug_assert_non_null(text);
    owner.base.ctx.len = len;
    owner.base.ctx.options = options;
    owner.base.ctx.empty_input = len == 0;
    owner.next = Some(0);
}

/// # Safety
/// 1. `base` is an exclusively accessible simple owner; resources satisfy
///    [`RSTokenizer`]'s reset borrowing and retention requirements.
unsafe extern "C" fn reset(
    base: *mut RSTokenizer,
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
    options: u16,
) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { &mut *base.cast::<SimpleTokenizer>() };
    // SAFETY: 1. The list is live; retain before replacing for same-list resets.
    owner.words = unsafe { RetainedStopWords::retain(words) };
    owner.stemmer = stemmer;
    owner.base.ctx.stopwords = words;
    owner.base.ctx.options = options;
    owner.base.ctx.lastOffset = 0;
}

/// # Safety
/// 1. `base` transfers exclusive ownership of a live [`NewSimpleTokenizer`] allocation.
unsafe extern "C" fn free(base: *mut RSTokenizer) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. Free consumes exactly the allocation created by NewSimpleTokenizer.
    drop(unsafe { Box::from_raw(base.cast::<SimpleTokenizer>()) });
}

/// # Safety
/// 1. `base` is an exclusively accessible simple owner started with a live document;
///    `output` satisfies [`RSTokenizer`]'s output initialization and ownership requirements.
#[expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "Raw output field projections and writes share one validity invariant without borrowing an uninitialized Token"
)]
unsafe extern "C" fn next(base: *mut RSTokenizer, output: *mut Token) -> u32 {
    let base = debug_assert_non_null(base);
    let output = debug_assert_non_null(output);
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { &mut *base.cast::<SimpleTokenizer>() };
    let ctx = &mut owner.base.ctx;
    debug_assert_eq!(ctx.options & TOKENIZE_NOMODIFY, 0);
    let Some(offset) = owner.next.take() else {
        return 0;
    };
    // SAFETY: 1. Start supplied this non-null writable document of ctx.len initialized
    // bytes, exclusively borrowed for Next; the caller keeps the allocation live.
    let text =
        unsafe { slice::from_raw_parts_mut(debug_assert_non_null(ctx.text).cast(), ctx.len) };
    // Keep no document reference between callbacks: the caller may drop it before Free.
    let mut scanner = Scanner::new(
        text.get_mut(offset..)
            .expect("cursor stays inside document"),
        owner.words.as_ref().map(RetainedStopWords::words),
    );
    let Some(term) = scanner.next() else {
        return 0;
    };
    owner.next = scanner.next_offset().map(|next| offset + next);
    let raw = offset + term.raw.start..offset + term.raw.end;
    let mut stem = ptr::null();
    let mut stem_len = 0;
    if ctx.options & TOKENIZE_NOSTEM == 0
        && !owner.stemmer.is_null()
        && term.normalized.len()
            // SAFETY: Configuration reads follow the indexing runtime's existing synchronization.
            >= unsafe { ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength } as usize
    {
        // SAFETY: Reset's non-null stemmer is live and exclusively borrowed through Next.
        let backend = unsafe { &mut *owner.stemmer };
        // SAFETY: 1. The borrowed stemmer was constructed by NewStemmer and remains live.
        if let Ok(Some(expansion)) = unsafe { backend.native() }.stem(&term.normalized) {
            stem = expansion.as_bytes().as_ptr().cast();
            stem_len = expansion.as_bytes().len() as u32;
        }
    }
    if ctx.options & TOKENIZE_PHONETICS != 0
        // SAFETY: This immutable configuration field is initialized before tokenizer use.
        && term.normalized.len() >= unsafe { ffi::RSGlobalConfig.minPhoneticTermLen }
    {
        // SAFETY: The caller initializes this field when enabling phonetics.
        let previous = unsafe { (&raw const (*output).phoneticsPrimary).read() };
        if !previous.is_null() {
            // SAFETY: The module initializes this immutable allocator callback before use.
            let release = unsafe { redis_module::raw::RedisModule_Free }
                .expect("Redis allocator initialized");
            // SAFETY: The caller transfers a live Redis allocation; the allocator is initialized.
            unsafe { release(previous.cast()) };
        }
        let code = phonetic_manager::expand_primary(&term.normalized)
            .map_or(ptr::null_mut(), |code| code.into_c_string().into_raw());
        // SAFETY: The caller supplies an exclusive writable output field.
        unsafe { (&raw mut (*output).phoneticsPrimary).write(code) };
    }
    let len = term.normalized.len() as u32;
    let (normalized, allocated) = match term.normalized {
        // Keep the document's raw provenance, not the temporary slice's borrow:
        // forward indexing retains earlier token pointers across subsequent Next calls.
        Cow::Borrowed(_) => (
            ctx.text.wrapping_add(raw.start).cast_const(),
            ptr::null_mut(),
        ),
        Cow::Owned(bytes) => {
            let pointer = Box::into_raw(bytes.into_boxed_slice())
                .cast::<u8>()
                .cast::<c_char>();
            (pointer.cast_const(), pointer)
        }
    };
    ctx.lastOffset = ctx.lastOffset.wrapping_add(1);
    // SAFETY: The caller supplies an exclusive writable Token, possibly uninitialized.
    // Raw projections leave phoneticsPrimary untouched unless the branch above replaces it.
    unsafe {
        (&raw mut (*output).tok).write(normalized);
        (&raw mut (*output).tokLen).write(len);
        (&raw mut (*output).flags).write(
            TokenFlags::CopyStem as u32
                | if allocated.is_null() {
                    0
                } else {
                    TokenFlags::CopyRaw as u32
                },
        );
        (&raw mut (*output).stem).write(stem);
        (&raw mut (*output).stemLen).write(stem_len);
        (&raw mut (*output).raw).write(ctx.text.wrapping_add(raw.start));
        (&raw mut (*output).rawLen).write((raw.end - raw.start) as u32);
        (&raw mut (*output).pos).write(ctx.lastOffset);
        (&raw mut (*output).allocatedTok).write(allocated);
    }
    ctx.lastOffset
}

/// Allocate a simple tokenizer; release it through [`RSTokenizer::Free`].
///
/// # Safety
/// 1. Non-null inputs satisfy [`RSTokenizer`]'s callback safety rules for borrowed resources.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewSimpleTokenizer(
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
    options: u16,
) -> *mut RSTokenizer {
    // SAFETY: 1. The list is a live constructor pointer, or null.
    let retained = unsafe { RetainedStopWords::retain(words) };
    Box::into_raw(Box::new(SimpleTokenizer {
        base: RSTokenizer {
            ctx: TokenizerCtx {
                text: ptr::null_mut(),
                len: 0,
                stopwords: words,
                lastOffset: 0,
                options,
                empty_input: false,
            },
            backend: TokenizerBackend::Simple,
            Next: Some(next),
            Free: Some(free),
            Start: Some(start),
            Reset: Some(reset),
        },
        next: None,
        stemmer,
        words: retained,
    }))
    .cast()
}

#[expect(
    improper_ctypes,
    reason = "The C backend only stores pointers to the opaque Rust stopword list"
)]
unsafe extern "C" {
    fn ChineseTokenizer_New(
        stemmer: *mut Stemmer,
        words: *mut StopWordList,
        options: u16,
    ) -> *mut RSTokenizer;
}

/// Construct the unchanged Chinese backend.
///
/// # Safety
/// 1. Inputs satisfy [`RSTokenizer`]'s callback safety rules and the Redis allocator is initialized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewChineseTokenizer(
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
    options: u16,
) -> *mut RSTokenizer {
    // SAFETY: 1. The caller supplies the C backend's live borrowed resources.
    unsafe { ChineseTokenizer_New(stemmer, words, options) }
}

static mut LATIN_POOL: *mut ffi::mempool_t = ptr::null_mut();
static mut CHINESE_POOL: *mut ffi::mempool_t = ptr::null_mut();

/// # Safety
/// 1. The GIL is held and the Redis allocator is initialized.
unsafe extern "C" fn alloc_latin() -> *mut c_void {
    // SAFETY: 1. Null resources require no lifetime; pool use holds the GIL.
    unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) }.cast()
}

/// # Safety
/// 1. The GIL is held and the Redis allocator is initialized.
unsafe extern "C" fn alloc_chinese() -> *mut c_void {
    // SAFETY: 1. Pool use holds the GIL with an initialized Redis allocator.
    unsafe { NewChineseTokenizer(ptr::null_mut(), ptr::null_mut(), 0) }.cast()
}

/// # Safety
/// 1. The GIL is held and `pointer` transfers a live tokenizer from its pool.
unsafe extern "C" fn free_pooled(pointer: *mut c_void) {
    let tokenizer = debug_assert_non_null(pointer).cast::<RSTokenizer>();
    // SAFETY: 1. The pool transfers a live, initialized tokenizer.
    let release = unsafe { (*tokenizer).Free }.expect("Free callback");
    // SAFETY: 1. The pool transfers one live tokenizer to its own destructor callback.
    unsafe { release(tokenizer) };
}

/// Retrieve a tokenizer from the language's pool.
///
/// # Safety
/// 1. The GIL is held and the Redis allocator is initialized.
/// 2. Inputs satisfy [`RSTokenizer`]'s callback safety rules for borrowed resources.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GetTokenizer(
    language: RSLanguage,
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
) -> *mut RSTokenizer {
    let (slot, alloc) = if language == RSLanguage::Chinese {
        (
            &raw mut CHINESE_POOL,
            alloc_chinese as unsafe extern "C" fn() -> *mut c_void,
        )
    } else {
        (
            &raw mut LATIN_POOL,
            alloc_latin as unsafe extern "C" fn() -> *mut c_void,
        )
    };
    // SAFETY: 1. GIL protects the global slot across initialization and access.
    if unsafe { slot.read() }.is_null() {
        let options = ffi::mempool_options {
            alloc: Some(alloc),
            free: Some(free_pooled),
            initialCap: 16,
            maxCap: 0,
        };
        // SAFETY: 1. C registers this pool for terminal module cleanup.
        unsafe { ffi::mempool_test_set_global(slot, &raw const options) };
    }
    // SAFETY: 1. GIL protects the initialized global slot.
    let pool = unsafe { slot.read() };
    // SAFETY: 1. The initialized pool returns a live tokenizer.
    let tokenizer = debug_assert_non_null(unsafe { ffi::mempool_get(pool) }.cast::<RSTokenizer>());
    // SAFETY: 1. The pool returned a live owner with initialized callbacks.
    let reset = unsafe { (*tokenizer).Reset }.expect("Reset callback");
    // SAFETY: 1, 2. The pool gives exclusive ownership and inputs satisfy Reset's contract.
    unsafe { reset(tokenizer, stemmer, words, 0) };
    tokenizer
}

/// Return a tokenizer to its pool, releasing retained stopwords before pooling or destruction.
///
/// # Safety
/// 1. The GIL is held and `tokenizer` exclusively transfers an owner retrieved from its pool.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn Tokenizer_Release(tokenizer: *mut RSTokenizer) {
    let tokenizer = debug_assert_non_null(tokenizer);
    // SAFETY: 1. The exclusively transferred tokenizer has an initialized backend tag.
    let pool = match unsafe { &(*tokenizer).backend } {
        TokenizerBackend::Simple => {
            // SAFETY: 1. The backend tag identifies an exclusively owned simple tokenizer.
            let owner = unsafe { &mut *tokenizer.cast::<SimpleTokenizer>() };
            owner.words.take();
            owner.base.ctx.stopwords = ptr::null_mut();
            // SAFETY: 1. GIL protects the Latin pool.
            unsafe { LATIN_POOL }
        }
        TokenizerBackend::Chinese => {
            // SAFETY: 1. GIL protects the Chinese pool.
            unsafe { CHINESE_POOL }
        }
    };
    // SAFETY: 1. Ownership transfers to the matching initialized pool.
    unsafe { ffi::mempool_release(pool, tokenizer.cast()) };
}
