/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::Dictionary;
use std::{
    ffi::CStr,
    mem::ManuallyDrop,
    ptr::NonNull,
    sync::{Mutex, MutexGuard, OnceLock},
};
use tokenize_cn::{Kind, Segment, Segments};

/// The process-lifetime native configuration and engine that owns its dictionary.
struct Engine {
    native: NonNull<ffi::friso_entry>,
    config: NonNull<ffi::friso_config_entry>,
}

// SAFETY: Engine owns both allocations. Native segmentation requires the mutex guard,
// so even mutations of shared lexicon entries remain exclusive to one thread.
unsafe impl Send for Engine {}

impl Engine {
    /// Construct the one process-wide engine, using the compiled dictionary when no file is set.
    #[expect(
        clippy::print_stderr,
        reason = "Preserve the native fatal configuration diagnostic"
    )]
    fn new(path: Option<&CStr>) -> Self {
        // SAFETY: 1. Redis initializes the Friso allocator before creating tokenizers.
        let native = unsafe { ffi::friso_new() };
        // SAFETY: 1. Redis initializes the Friso allocator before creating tokenizers.
        let config = unsafe { ffi::friso_new_config() };
        let engine = Self {
            native: NonNull::new(native).expect("Friso aborts on allocation failure"),
            config: NonNull::new(config).expect("Friso aborts on allocation failure"),
        };
        if let Some(path) = path.filter(|path| !path.is_empty()) {
            // SAFETY: 1. The new engine and configuration are initialized, disjoint and exclusive.
            // 2. Friso reads the live CStr without modifying or retaining it.
            if unsafe { ffi::friso_init_from_ifile(native, config, path.as_ptr().cast_mut()) } == 0
            {
                eprintln!("Failed to initialize friso. Abort");
                std::process::abort();
            }
        } else {
            let mut dictionary = Dictionary::default();
            if dictionary.load_builtin().is_err() {
                eprintln!("Failed to load the compiled Chinese dictionary");
                std::process::abort();
            }
            // SAFETY: 1. Both native allocations are live and exclusive to this engine.
            unsafe { ffi::ChineseDictConfigure(native, config) };
            // The native engine owns this allocation from here.
            let dictionary = ManuallyDrop::new(dictionary);
            // SAFETY: 1. This engine exclusively owns the initialized Friso instance.
            unsafe { (*native).dic = dictionary.as_ptr() };
        }
        // SAFETY: 1. The live, initialized configuration is still exclusive to this engine.
        unsafe { (*config).en_sseg = 0 };
        engine
    }
}

/// An owned segmentation task that is reused between documents.
pub struct Task {
    native: NonNull<ffi::friso_task_entry>,
    engine: &'static Mutex<Engine>,
}

impl Task {
    /// Allocate a task. The first task selects the configuration for the process.
    pub fn new(path: Option<&CStr>) -> Self {
        static ENGINE: OnceLock<Mutex<Engine>> = OnceLock::new();
        let engine = ENGINE.get_or_init(|| Mutex::new(Engine::new(path)));
        // SAFETY: 1. The Redis allocator used for Engine is still initialized.
        let native = unsafe { ffi::friso_new_task() };
        Self {
            native: NonNull::new(native).expect("Friso aborts on allocation failure"),
            engine,
        }
    }

    /// Reset the native cursor to the beginning of `text`.
    ///
    /// # Safety
    /// 1. `text` must be [valid], non-null, and readable through its first NUL during the call,
    ///    in one initialized allocation. See [`Self::source`] for stepping the binding later.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn bind(&mut self, text: *mut std::ffi::c_char) {
        debug_assert_text(text);
        // SAFETY: 1. The caller supplies the initialized NUL-terminated input. The task is
        // exclusive and friso_set_text replaces the old pointer without reading from it.
        unsafe { ffi::friso_set_text(self.native.as_ptr(), text) };
    }

    /// Forget the previous document without accessing its bytes.
    pub fn clear(&mut self) {
        // SAFETY: This task owns the native allocation exclusively; only its pointer field is written.
        unsafe { (*self.native.as_ptr()).text = std::ptr::null_mut() };
    }

    /// Obtain exclusive access to Friso while reading from this task.
    ///
    /// # Safety
    /// 1. The task is bound to a [valid] document from [`Self::bind`]. The same bytes remain
    ///    live, readable and unchanged until the returned source is released.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    #[inline]
    pub unsafe fn source(&mut self) -> Source<'_> {
        // SAFETY: 1. The live task was initialized by Friso and remains exclusive to self.
        let text = unsafe { (*self.native.as_ptr()).text };
        debug_assert_text(text);
        let engine = self.engine.lock().expect("Friso engine lock poisoned");
        Source { task: self, engine }
    }
}

/// Assert the locally checkable part of the text binding contract.
fn debug_assert_text(text: *mut std::ffi::c_char) {
    debug_assert!(!text.is_null());
}

impl Drop for Task {
    fn drop(&mut self) {
        // SAFETY: 1. This task exclusively owns the live allocation from friso_new_task.
        // friso_free_task never reads bound text.
        unsafe { ffi::friso_free_task(self.native.as_ptr()) };
    }
}

/// A borrow of a live document's native segmentation task and the shared engine.
pub struct Source<'task> {
    task: &'task mut Task,
    engine: MutexGuard<'task, Engine>,
}

impl Segments for Source<'_> {
    #[inline]
    fn next(&mut self) -> Option<Segment> {
        let config = self.engine.config.as_ptr();
        // SAFETY: 1. The guard holds the live, initialized config exclusively.
        let next = unsafe { (*config).next_token }.expect("Friso mode selects a scanner");
        // SAFETY: 1. The task is exclusive and its bound document lives for this source.
        // 2. The guard supplies the exclusive engine and config for the selected callback.
        let token = unsafe {
            next(
                self.engine.native.as_ptr(),
                config,
                self.task.native.as_ptr(),
            )
        };
        // SAFETY: 1. Friso returns null or the task's initialized token until the next step.
        let token = unsafe { token.as_ref() }?;
        let kind = match u32::from(token.type_) {
            ffi::friso_lex_t___LEX_STOPWORDS__
            | ffi::friso_lex_t___LEX_ENPUN_WORDS__
            | ffi::friso_lex_t___LEX_CJK_UNITS__
            | ffi::friso_lex_t___LEX_NCSYN_WORDS__ => Kind::Ignored,
            ffi::friso_lex_t___LEX_PUNC_WORDS__ => Kind::Punctuation,
            _ => Kind::Word,
        };
        let start = usize::try_from(token.offset).expect("Friso returns a document offset");
        let raw = start..start + usize::from(token.rlen);
        Some(Segment { kind, raw })
    }

    #[inline]
    fn word(&self) -> &[u8] {
        // SAFETY: 1. The live task owns an initialized token field, which is not mutated here.
        let token = unsafe { (*self.task.native.as_ptr()).token };
        // SAFETY: 1. The task allocated and initialized a token and retains it while borrowed.
        let token = unsafe { token.as_ref() }.expect("the task owns a token buffer");
        let word = token
            .word
            .get(..usize::from(token.length))
            .expect("Friso bounds token length");
        // SAFETY: 1. c_char and u8 have the same size, alignment and valid bit patterns, and
        // the borrowed Friso word is initialized and remains unchanged for the returned borrow.
        unsafe { std::slice::from_raw_parts(word.as_ptr().cast(), word.len()) }
    }

    #[inline]
    fn advance(&mut self, bytes: u8) -> usize {
        // SAFETY: 1. The live task owns an initialized idx field, exclusively borrowed here.
        let idx = unsafe { &mut (*self.task.native.as_ptr()).idx };
        *idx = idx.saturating_add(u32::from(bytes));
        *idx as usize
    }
}
