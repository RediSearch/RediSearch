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

//! C tokenizer callbacks and GIL-protected pools.

use language_ffi::RSLanguage;
use std::{
    borrow::Cow,
    ffi::{c_char, c_void},
    ptr, slice,
};
use stemmer_ffi::Stemmer;
use stopwords_ffi::{RetainedStopWords, StopWordList};
use tokenize::{Config, Cursor, Options, PhoneticCode, Phonetics, Stemming};

/// Buffer-copy obligations for forward indexing.
#[repr(C)]
#[cheadergen::config(export)]
pub enum TokenFlags {
    /// [`Token::tok`] does not point into the document and must be copied before its
    /// backing storage is released or reused.
    #[cheadergen(rename = "Token_CopyRaw")]
    CopyRaw = 1,
    /// [`Token::stem`] is overwritten by the next stemmer call and must be copied.
    #[cheadergen(rename = "Token_CopyStem")]
    CopyStem = 2,
}

/// Output storage owned by the caller, with document and stemmer borrows.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct Token {
    /// Normalized term bytes, not NUL-terminated. Chinese terms borrow tokenizer storage;
    /// simple terms borrow the document or [`Self::allocatedTok`].
    pub tok: *const c_char,
    /// Length of [`Self::tok`] in bytes; zero only for an empty document.
    pub tokLen: u32,
    /// Bitwise OR of [`TokenFlags`] values.
    pub flags: u32,
    /// Stem expansion of [`Self::tok`], or null when the term has none.
    pub stem: *const c_char,
    /// Caller-owned, NUL-terminated primary phonetic code, or null. Replaced only when
    /// [`TOKENIZE_PHONETICS`] is set and the term is long enough; otherwise left unchanged.
    pub phoneticsPrimary: *mut c_char,
    /// Length of [`Self::stem`] in bytes; zero when it is null.
    pub stemLen: u32,
    /// Start of the term's raw span in the document, before normalization.
    pub raw: *const c_char,
    /// Length of the raw span in bytes.
    pub rawLen: u32,
    /// Position written to the inverted index; also returned by [`RSTokenizer::Next`].
    pub pos: u32,
    /// Caller-owned allocation backing [`Self::tok`], or null when the term is borrowed.
    pub allocatedTok: *mut c_char,
}

/// Tokenizer state exposed to C callers.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct TokenizerCtx {
    /// Document given to [`RSTokenizer::Start`], or null when there is none.
    pub text: *mut c_char,
    /// Length of [`Self::text`] in bytes.
    pub len: usize,
    /// Position of the last returned token. Callers may advance it between documents to
    /// leave a gap before the next token.
    pub lastOffset: u32,
}

/// Backend owning a tokenizer and its pool.
#[repr(C)]
#[cheadergen::config(export)]
pub enum TokenizerBackend {
    /// Separator-based tokenizer from [`NewSimpleTokenizer`].
    #[cheadergen(rename = "TokenizerBackend_Simple")]
    Simple,
    /// Dictionary-based Chinese tokenizer.
    #[cheadergen(rename = "TokenizerBackend_Chinese")]
    Chinese,
}

/// A tokenizer accessed exclusively through its callbacks until released.
///
/// # Callback safety
/// 1. Every callback receives a non-null, aligned, live owner from the matching constructor,
///    with exclusive access to its initialized state. [`Self::Free`] consumes it exactly once
///    without accessing its borrowed document.
/// 2. A [`Self::Start`] document is non-null, even when `len` is zero, except that the simple
///    backend accepts null to disable scanning. It points to `len` initialized, exclusively
///    writable bytes in one live allocation (`len <= isize::MAX`), live through the last
///    [`Self::Next`] call. Document, owner, stemmer, and output do not overlap.
/// 3. The Chinese backend requires a NUL at offset `len` and stops scanning at the first
///    NUL. The simple backend scans at most `len` bytes.
/// 4. Non-null stemmers are live, aligned constructor results, exclusively borrowed through
///    their last use by [`Self::Next`]. Stopwords satisfy [`RetainedStopWords::retain`]'s
///    requirements: the simple backend retains them on construction and [`Self::Reset`].
///    The Chinese backend ignores both resources.
/// 5. [`Self::Next`]'s output points to non-null, aligned, exclusively writable storage for
///    one [`Token`]. Fields may be uninitialized except [`Token::phoneticsPrimary`], which
///    must own a live Redis allocation or be null when the simple backend enables phonetics.
///    A successful call initializes every other field.
/// 6. Returned allocated tokens and phonetics belong to the caller; release allocated tokens
///    before reusing their output storage. Stems live until the next stemmer call, and token
///    bytes marked [`TokenFlags::CopyRaw`] must be copied before the next tokenizer callback.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct RSTokenizer {
    /// State shared by both backends.
    pub ctx: TokenizerCtx,
    /// Implementation behind the callbacks, which selects the pool it returns to.
    pub backend: TokenizerBackend,
    /// Write the next token to the output and return its position, or return 0 once the
    /// document is exhausted.
    pub Next: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut Token) -> u32>,
    /// Destroy the tokenizer.
    pub Free: Option<unsafe extern "C" fn(*mut RSTokenizer)>,
    /// Begin a document with `TOKENIZE_*` flags, continuing positions from the previous one.
    pub Start: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut c_char, usize, u16)>,
    /// Restart positions. The simple backend also forgets the document and replaces its
    /// stemmer, stopwords and options; the Chinese backend continues its current document.
    pub Reset: Option<unsafe extern "C" fn(*mut RSTokenizer, *mut Stemmer, *mut StopWordList, u16)>,
}

/// [`RSTokenizer::Start`] flags enabling stemming without phonetics.
#[cheadergen::config(export)]
pub const TOKENIZE_DEFAULT_OPTIONS: u16 = 0;
/// Request an unmodified document. Not honored: the simple backend rewrites token bytes in
/// place and debug-asserts this flag is unset in [`RSTokenizer::Start`].
#[cheadergen::config(export)]
pub const TOKENIZE_NOMODIFY: u16 = 1;
/// Do not produce [`Token::stem`]. Honored by the simple backend only.
#[cheadergen::config(export)]
pub const TOKENIZE_NOSTEM: u16 = 2;
/// Produce [`Token::phoneticsPrimary`]. Honored by the simple backend only.
#[cheadergen::config(export)]
pub const TOKENIZE_PHONETICS: u16 = 4;
/// Score multiplier applied to stem expansions in the forward index.
#[cheadergen::config(export)]
pub const STEM_TOKEN_FACTOR: f64 = 0.2;

#[repr(C)]
struct SimpleTokenizer {
    base: RSTokenizer,
    cursor: Cursor,
    stemmer: *mut Stemmer,
    words: Option<RetainedStopWords>,
}

const fn parse_options(bits: u16) -> Options {
    Options {
        stemming: if bits & TOKENIZE_NOSTEM == 0 {
            Stemming::Enabled
        } else {
            Stemming::Disabled
        },
        phonetics: if bits & TOKENIZE_PHONETICS == 0 {
            Phonetics::Disabled
        } else {
            Phonetics::Enabled
        },
    }
}

#[track_caller]
fn debug_assert_non_null<T>(pointer: *mut T) -> *mut T {
    debug_assert!(!pointer.is_null());
    pointer
}

/// Check that `base` is a non-null [`TokenizerBackend::Simple`] owner.
///
/// # Safety
/// 1. `base` is null or points to an initialized, readable [`RSTokenizer`].
#[track_caller]
unsafe fn debug_assert_simple(base: *mut RSTokenizer) -> *mut RSTokenizer {
    let base = debug_assert_non_null(base);
    // SAFETY: 1.
    let tokenizer = unsafe { base.as_ref() };
    debug_assert!(matches!(
        tokenizer.map(|tokenizer| &tokenizer.backend),
        Some(TokenizerBackend::Simple)
    ));
    base
}

/// # Safety
/// 1. `base` is an exclusive simple owner; inputs follow [`RSTokenizer`]'s callback rules.
unsafe extern "C" fn start(base: *mut RSTokenizer, text: *mut c_char, len: usize, options: u16) {
    debug_assert_eq!(options & TOKENIZE_NOMODIFY, 0);
    // SAFETY: 1. `base` is a live, initialized simple owner.
    let base = unsafe { debug_assert_simple(base) };
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { base.cast::<SimpleTokenizer>().as_mut() }.expect("live simple owner");
    owner.base.ctx.text = text;
    owner.base.ctx.len = len;
    owner.cursor.start(parse_options(options));
}

/// # Safety
/// 1. `base` is an exclusive simple owner; inputs follow [`RSTokenizer`]'s callback rules.
unsafe extern "C" fn reset(
    base: *mut RSTokenizer,
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
    options: u16,
) {
    // SAFETY: 1. `base` is a live, initialized simple owner.
    let base = unsafe { debug_assert_simple(base) };
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { base.cast::<SimpleTokenizer>().as_mut() }.expect("live simple owner");
    // SAFETY: 1. Retained before the old handle drops, so resetting to the same list is safe.
    owner.words = unsafe { RetainedStopWords::retain(words) };
    owner.stemmer = stemmer;
    // A pooled owner's previous document may be freed.
    owner.base.ctx.text = ptr::null_mut();
    owner.base.ctx.len = 0;
    owner.base.ctx.lastOffset = 0;
    owner.cursor.reset(parse_options(options));
}

/// # Safety
/// 1. `base` transfers exclusive ownership of a live [`NewSimpleTokenizer`] allocation.
unsafe extern "C" fn free(base: *mut RSTokenizer) {
    // SAFETY: 1. `base` is initialized until dropped below.
    let base = unsafe { debug_assert_simple(base) };
    // SAFETY: 1. The allocation came from `NewSimpleTokenizer`'s `Box`.
    drop(unsafe { Box::from_raw(base.cast::<SimpleTokenizer>()) });
}

/// # Safety
/// 1. `base` is an exclusive simple owner; its document and `output` follow
///    [`RSTokenizer`]'s callback rules.
/// 2. The Redis allocator is initialized when phonetics is enabled.
#[expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "Raw output field projections and writes share one validity invariant without borrowing an uninitialized Token"
)]
unsafe extern "C" fn next(base: *mut RSTokenizer, output: *mut Token) -> u32 {
    // SAFETY: 1. `base` is a live, initialized simple owner.
    let base = unsafe { debug_assert_simple(base) };
    let output = debug_assert_non_null(output);
    // SAFETY: 1. The callback contract gives exclusive access to this simple owner.
    let owner = unsafe { base.cast::<SimpleTokenizer>().as_mut() }.expect("live simple owner");
    let ctx = &mut owner.base.ctx;
    // An exhausted document may be freed: return before borrowing it.
    if ctx.text.is_null() || !owner.cursor.is_scanning() {
        return 0;
    }
    // SAFETY: 1. Start supplied this non-null, writable document; it is still being scanned,
    // so the caller keeps it live.
    let text = unsafe { slice::from_raw_parts_mut(ctx.text.cast(), ctx.len) };
    let stemmer = if owner.stemmer.is_null() {
        None
    } else {
        // SAFETY: 1. A non-null stemmer is live and exclusively borrowed through Next.
        let backend = unsafe { owner.stemmer.as_mut() }.expect("live stemmer");
        // SAFETY: 1. The stemmer came from `NewStemmer`.
        Some(unsafe { backend.native() })
    };
    let options = owner.cursor.options();
    let config = Config {
        min_stem_len: match options.stemming {
            Stemming::Enabled if stemmer.is_some() => global_config::min_stem_length() as usize,
            _ => 0,
        },
        min_phonetic_len: match options.phonetics {
            Phonetics::Enabled => global_config::min_phonetic_term_len(),
            Phonetics::Disabled => 0,
        },
    };
    // Callers insert gaps between multi-value fields through `lastOffset`.
    owner.cursor.set_position(ctx.lastOffset);
    let document = text.as_ptr();
    // The cursor keeps no document reference: the caller may drop it before Free.
    let Some(indexed) = owner.cursor.next(
        text,
        owner.words.as_ref().map(RetainedStopWords::words),
        stemmer,
        &config,
    ) else {
        return 0;
    };
    let term = indexed.term;
    let raw = term.raw;
    let (stem, stem_len) = indexed.stem.map_or((ptr::null(), 0), |expansion| {
        (
            expansion.as_bytes().as_ptr().cast(),
            expansion.as_bytes().len() as u32,
        )
    });
    if let PhoneticCode::Recomputed(code) = indexed.phonetic {
        // SAFETY: 1, RSTokenizer rule 5: with phonetics enabled this field is initialized.
        let previous = unsafe { (&raw const (*output).phoneticsPrimary).read() };
        if !previous.is_null() {
            // SAFETY: 2.
            let release = unsafe { redis_module::raw::RedisModule_Free }
                .expect("Redis allocator initialized");
            // SAFETY: 1, RSTokenizer rule 5: the caller owns this Redis allocation; the
            // field is overwritten below.
            unsafe { release(previous.cast()) };
        }
        let code = code.map_or(ptr::null_mut(), |code| code.into_c_string().into_raw());
        // SAFETY: 1, RSTokenizer rule 5: `output` is aligned and exclusively writable.
        unsafe { (&raw mut (*output).phoneticsPrimary).write(code) };
    }
    let len = term.normalized.len() as u32;
    let (normalized, allocated) = match term.normalized {
        // Derive from `ctx.text`, not the slice: callers keep token pointers across Next calls.
        Cow::Borrowed(bytes) => {
            debug_assert_eq!(bytes.as_ptr(), document.wrapping_add(raw.start));
            (
                ctx.text.wrapping_add(raw.start).cast_const(),
                ptr::null_mut(),
            )
        }
        Cow::Owned(bytes) => {
            let pointer = Box::into_raw(bytes.into_boxed_slice())
                .cast::<u8>()
                .cast::<c_char>();
            (pointer.cast_const(), pointer)
        }
    };
    ctx.lastOffset = indexed.position;
    // SAFETY: 1, RSTokenizer rule 5: `output` is aligned and exclusively writable; raw
    // field writes neither read nor drop uninitialized fields.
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
/// `_options` is ignored: pass `TOKENIZE_*` flags to [`RSTokenizer::Start`] instead.
///
/// # Safety
/// 1. Non-null inputs satisfy [`RSTokenizer`]'s callback safety rules for borrowed resources.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewSimpleTokenizer(
    stemmer: *mut Stemmer,
    words: *mut StopWordList,
    _options: u16,
) -> *mut RSTokenizer {
    // SAFETY: 1. The list is a live constructor pointer, or null.
    let retained = unsafe { RetainedStopWords::retain(words) };
    Box::into_raw(Box::new(SimpleTokenizer {
        base: RSTokenizer {
            ctx: TokenizerCtx {
                text: ptr::null_mut(),
                len: 0,
                lastOffset: 0,
            },
            backend: TokenizerBackend::Simple,
            Next: Some(next),
            Free: Some(free),
            Start: Some(start),
            Reset: Some(reset),
        },
        cursor: Cursor::default(),
        stemmer,
        words: retained,
    }))
    .cast()
}

/// Owner of the native scanner and normalized term storage for Chinese callbacks.
#[repr(C)]
struct ChineseTokenizer {
    /// Prefix exposed to C callers.
    base: RSTokenizer,
    /// Reusable Friso task that borrows the current document.
    task: friso::Task,
    /// Scratch storage for joining escaped segments.
    cursor: tokenize_cn::Cursor,
}

/// Begin a NUL-terminated document while keeping the caller's position offset.
///
/// # Safety
/// 1. The owner and document satisfy [`RSTokenizer`]'s Chinese callback rules.
unsafe extern "C" fn chinese_start(
    base: *mut RSTokenizer,
    text: *mut c_char,
    len: usize,
    _options: u16,
) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. The callback receives the exclusive prefix of a live Chinese owner.
    let owner = unsafe { base.cast::<ChineseTokenizer>().as_mut() }.expect("live Chinese owner");
    // SAFETY: 1. The document is readable through its first NUL and the task is exclusive.
    unsafe { owner.task.bind(text) };
    owner.base.ctx.text = text;
    owner.base.ctx.len = len;
}

/// Restart positions while retaining the current document and Friso cursor.
///
/// # Safety
/// 1. The owner satisfies [`RSTokenizer`]'s Chinese callback rules.
unsafe extern "C" fn chinese_reset(
    base: *mut RSTokenizer,
    _stemmer: *mut Stemmer,
    _words: *mut StopWordList,
    _options: u16,
) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. The callback receives the exclusive prefix of a live Chinese owner.
    let owner = unsafe { base.cast::<ChineseTokenizer>().as_mut() }.expect("live Chinese owner");
    owner.base.ctx.lastOffset = 0;
}

/// Destroy the owner without reading the previous document.
///
/// # Safety
/// 1. The owner satisfies [`RSTokenizer`]'s Chinese callback rules for destruction.
unsafe extern "C" fn chinese_free(base: *mut RSTokenizer) {
    let base = debug_assert_non_null(base);
    // SAFETY: 1. Free takes ownership of the original allocation exactly once.
    drop(unsafe { Box::from_raw(base.cast::<ChineseTokenizer>()) });
}

/// Lend one term to the caller without touching its phonetic storage.
///
/// # Safety
/// 1. The owner, current document, and output satisfy [`RSTokenizer`]'s Chinese callback rules.
#[expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "Output field writes share one invariant and leave phonetics untouched"
)]
unsafe extern "C" fn chinese_next(base: *mut RSTokenizer, output: *mut Token) -> u32 {
    let base = debug_assert_non_null(base);
    let output = debug_assert_non_null(output);
    // SAFETY: 1. The callback receives the exclusive prefix of a live Chinese owner.
    let owner = unsafe { base.cast::<ChineseTokenizer>().as_mut() }.expect("live Chinese owner");
    let ctx = &mut owner.base.ctx;
    if ctx.text.is_null() {
        return 0;
    }
    // SAFETY: 1. Start supplies a live, initialized document in a single allocation of
    // at least len bytes. Friso only reads the document.
    let text = unsafe { slice::from_raw_parts(ctx.text.cast::<u8>(), ctx.len) };
    // SAFETY: 1. Start bound this document, which remains live and unchanged during the scan.
    let mut source = unsafe { owner.task.source() };
    let Some(term) = owner.cursor.next(text, &mut source, ctx.lastOffset) else {
        return 0;
    };
    ctx.lastOffset = term.position;
    // SAFETY: 1. The output is aligned, disjoint and exclusively writable. Raw field writes
    // don't read potentially uninitialized fields. The term bytes stay in owner storage.
    unsafe {
        (&raw mut (*output).tok).write(term.word.as_ptr().cast());
        (&raw mut (*output).tokLen).write(term.word.len() as u32);
        (&raw mut (*output).flags).write(TokenFlags::CopyRaw as u32 | TokenFlags::CopyStem as u32);
        (&raw mut (*output).stem).write(ptr::null());
        (&raw mut (*output).stemLen).write(0);
        (&raw mut (*output).raw).write(ctx.text.wrapping_add(term.raw.start));
        (&raw mut (*output).rawLen).write((term.raw.end - term.raw.start) as u32);
        (&raw mut (*output).pos).write(term.position);
        (&raw mut (*output).allocatedTok).write(ptr::null_mut());
    }
    term.position
}

/// Allocate a Chinese tokenizer for the pool or query expansion.
///
/// # Safety
/// 1. The Redis allocator and immutable `FRISOINI` configuration are initialized.
unsafe fn new_chinese_tokenizer() -> *mut RSTokenizer {
    Box::into_raw(Box::new(ChineseTokenizer {
        base: RSTokenizer {
            ctx: TokenizerCtx {
                text: ptr::null_mut(),
                len: 0,
                lastOffset: 0,
            },
            backend: TokenizerBackend::Chinese,
            Next: Some(chinese_next),
            Free: Some(chinese_free),
            Start: Some(chinese_start),
            Reset: Some(chinese_reset),
        },
        task: friso::Task::new(global_config::friso_ini()),
        cursor: tokenize_cn::Cursor::default(),
    }))
    .cast()
}

/// Allocate a query-expansion tokenizer and keep its dictionary loaded between searches.
/// Release the shared dictionary with [`ChineseTokenizer_ReleaseQueryEngine`] at shutdown.
///
/// # Safety
/// 1. The Redis allocator and immutable `FRISOINI` configuration are initialized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewChineseQueryTokenizer() -> *mut RSTokenizer {
    // SAFETY: 1. Query expansion runs after module initialization.
    let base = unsafe { new_chinese_tokenizer() };
    // SAFETY: 1. The factory returned a live, exclusively owned ChineseTokenizer.
    let owner = unsafe { base.cast::<ChineseTokenizer>().as_ref() }.expect("live Chinese owner");
    owner.task.retain_for_queries();
    base
}

/// Release the query engine after query workers and pooled tokenizers have stopped.
#[unsafe(no_mangle)]
pub extern "C" fn ChineseTokenizer_ReleaseQueryEngine() {
    friso::release_query_engine();
}

static mut LATIN_POOL: *mut ffi::mempool_t = ptr::null_mut();
static mut CHINESE_POOL: *mut ffi::mempool_t = ptr::null_mut();

/// # Safety
/// 1. The GIL is held and the Redis allocator is initialized.
unsafe extern "C" fn alloc_latin() -> *mut c_void {
    // SAFETY: 1. Null resources need no borrow.
    unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) }.cast()
}

/// # Safety
/// 1. The GIL is held and the Redis allocator is initialized.
unsafe extern "C" fn alloc_chinese() -> *mut c_void {
    // SAFETY: 1. The Redis allocator and immutable configuration are initialized.
    unsafe { new_chinese_tokenizer() }.cast()
}

/// # Safety
/// 1. The GIL is held and `pointer` transfers a live tokenizer from its pool.
unsafe extern "C" fn free_pooled(pointer: *mut c_void) {
    let tokenizer = debug_assert_non_null(pointer).cast::<RSTokenizer>();
    // SAFETY: 1. The pool transfers a live, initialized tokenizer.
    let release = unsafe { tokenizer.as_ref() }
        .expect("live pooled tokenizer")
        .Free
        .expect("Free callback");
    // SAFETY: 1. Ownership passes to the tokenizer's own destructor.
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
    // SAFETY: 1. The GIL serializes access to the slot.
    if unsafe { slot.read() }.is_null() {
        let options = ffi::mempool_options {
            alloc: Some(alloc),
            free: Some(free_pooled),
            initialCap: 16,
            maxCap: 0,
        };
        // SAFETY: 1. `slot` is a GIL-protected static; `options` is copied during the call.
        unsafe { ffi::mempool_test_set_global(slot, &raw const options) };
    }
    // SAFETY: 1. The GIL serializes access to the slot.
    let pool = unsafe { slot.read() };
    // SAFETY: 1. `pool` is installed and lives until module unload; the GIL serializes it.
    let tokenizer = debug_assert_non_null(unsafe { ffi::mempool_get(pool) }.cast::<RSTokenizer>());
    // SAFETY: 1. The pool returned a live owner with initialized callbacks.
    let reset = unsafe { tokenizer.as_ref() }
        .expect("live pooled tokenizer")
        .Reset
        .expect("Reset callback");
    // SAFETY: 1, 2. The pool hands over exclusive ownership.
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
    // SAFETY: 1. A pooled tokenizer is initialized.
    let pool = match &unsafe { tokenizer.as_ref() }
        .expect("live pooled tokenizer")
        .backend
    {
        TokenizerBackend::Simple => {
            // SAFETY: 1. The tag identifies an exclusively owned simple tokenizer.
            let owner =
                unsafe { tokenizer.cast::<SimpleTokenizer>().as_mut() }.expect("live simple owner");
            owner.words.take();
            // The caller may free the document once the tokenizer is returned.
            owner.base.ctx.text = ptr::null_mut();
            owner.base.ctx.len = 0;
            // SAFETY: 1. GIL protects the Latin pool.
            unsafe { LATIN_POOL }
        }
        TokenizerBackend::Chinese => {
            // SAFETY: 1. The tag identifies an exclusively owned Chinese tokenizer.
            let owner = unsafe { tokenizer.cast::<ChineseTokenizer>().as_mut() }
                .expect("live Chinese owner");
            // The caller may free the document once the tokenizer is returned.
            owner.base.ctx.text = ptr::null_mut();
            owner.base.ctx.len = 0;
            owner.task.clear();
            // SAFETY: 1. GIL protects the Chinese pool.
            unsafe { CHINESE_POOL }
        }
    };
    // SAFETY: 1. `GetTokenizer` installed this backend's pool; the GIL serializes it.
    unsafe { ffi::mempool_release(debug_assert_non_null(pool), tokenizer.cast()) };
}
