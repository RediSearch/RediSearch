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
    ptr::NonNull,
    sync::{Arc, Mutex, MutexGuard, Weak},
};
use tokenize_cn::{Kind, Segment, Segments};

/// The shared native configuration and engine that owns its dictionary.
struct Engine {
    native: NonNull<ffi::friso_entry>,
    config: NonNull<ffi::friso_config_entry>,
}

// SAFETY: Engine owns both allocations. Native segmentation requires the mutex guard,
// so even mutations of shared lexicon entries remain exclusive to one thread.
unsafe impl Send for Engine {}

impl Engine {
    /// Construct a shared engine, using the compiled dictionary when no file is set.
    #[expect(
        clippy::print_stderr,
        reason = "Preserve the native fatal configuration diagnostic"
    )]
    fn new(path: Option<&CStr>) -> Self {
        // SAFETY: 1. Redis initializes the Friso allocator before creating tokenizers.
        let native = unsafe { ffi::friso_new() };
        // SAFETY: 1. Redis initializes the Friso allocator before creating tokenizers.
        let config = unsafe { ffi::friso_new_config() };
        let mut engine = Self {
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
            // SAFETY: 1. This engine exclusively owns the initialized Friso instance.
            unsafe { engine.native.as_mut() }.dic = dictionary.into_raw().as_ptr();
        }
        // SAFETY: 1. The live, initialized configuration is still exclusive to this engine.
        unsafe { engine.config.as_mut() }.en_sseg = 0;
        engine
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // SAFETY: 1. Engine exclusively owns the initialized native allocation from friso_new;
        // friso_free releases it and the dictionary transferred to native.dic exactly once.
        unsafe { ffi::friso_free(self.native.as_ptr()) };
        // SAFETY: 1. Module initialization installed the Redis allocator; it remains live
        // until every task and the query engine have been released.
        let free =
            unsafe { redis_module::raw::RedisModule_Free }.expect("Redis allocator initialized");
        // SAFETY: 1. friso_new_config allocated this exclusive config through Redis's allocator;
        // friso_free_config is a macro for RedisModule_Free and no task still uses the config.
        unsafe { free(self.config.as_ptr().cast()) };
    }
}

// A weak handle lets concurrent tasks share a dictionary without keeping it alive after
// the last task is dropped. Query expansion retains it across short-lived tasks instead.
struct SharedEngine {
    /// The active engine, which does not keep the dictionary alive on its own.
    active: Weak<Mutex<Engine>>,
    /// A strong reference held between queries until module cleanup.
    query: Option<Arc<Mutex<Engine>>>,
}

static ENGINE: Mutex<SharedEngine> = Mutex::new(SharedEngine {
    active: Weak::new(),
    query: None,
});

/// Release the reference held between queries after all query workers have stopped.
pub fn release_query_engine() {
    let mut shared = ENGINE.lock().expect("Friso engine lock poisoned");
    shared.query = None;
}

/// An owned segmentation task that is reused between documents.
pub struct Task {
    native: NonNull<ffi::friso_task_entry>,
    engine: Arc<Mutex<Engine>>,
}

impl Task {
    /// Allocate a task. Concurrent tasks share the first task's configuration.
    pub fn new(path: Option<&CStr>) -> Self {
        let mut shared = ENGINE.lock().expect("Friso engine lock poisoned");
        let engine = shared.active.upgrade().unwrap_or_else(|| {
            let engine = Arc::new(Mutex::new(Engine::new(path)));
            shared.active = Arc::downgrade(&engine);
            engine
        });
        drop(shared);
        // SAFETY: 1. The Redis allocator used for Engine is still initialized.
        let native = unsafe { ffi::friso_new_task() };
        Self {
            native: NonNull::new(native).expect("Friso aborts on allocation failure"),
            engine,
        }
    }

    /// Keep the dictionary loaded across query-expansion tasks until [`release_query_engine`].
    pub fn retain_for_queries(&self) {
        let mut shared = ENGINE.lock().expect("Friso engine lock poisoned");
        shared.query.get_or_insert_with(|| Arc::clone(&self.engine));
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
    pub const fn clear(&mut self) {
        // SAFETY: This task owns the native allocation exclusively; only its pointer field is written.
        unsafe { self.native.as_mut() }.text = std::ptr::null_mut();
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
        let text = unsafe { self.native.as_ref() }.text;
        debug_assert_text(text);
        let engine = self.engine.lock().expect("Friso engine lock poisoned");
        Source {
            task: &mut self.native,
            engine,
        }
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
    task: &'task mut NonNull<ffi::friso_task_entry>,
    engine: MutexGuard<'task, Engine>,
}

impl Segments for Source<'_> {
    #[inline]
    fn next(&mut self) -> Option<Segment> {
        let config = self.engine.config.as_ptr();
        // SAFETY: 1. The guard holds the live, initialized config exclusively.
        let next = unsafe { self.engine.config.as_ref() }
            .next_token
            .expect("Friso mode selects a scanner");
        // SAFETY: 1. The task is exclusive and its bound document lives for this source.
        // 2. The guard supplies the exclusive engine and config for the selected callback.
        let token = unsafe { next(self.engine.native.as_ptr(), config, self.task.as_ptr()) };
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
        let token = unsafe { self.task.as_ref() }.token;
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
        let idx = &mut unsafe { self.task.as_mut() }.idx;
        *idx = idx.saturating_add(u32::from(bytes));
        *idx as usize
    }
}
