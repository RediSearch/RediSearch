/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Ownership of Friso dictionaries, configuration and segmentation tasks.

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

use cndict_loader::{LoadError, Record};
use std::{mem::ManuallyDrop, ptr::NonNull, slice};

mod segmentation;

pub use segmentation::{Source, Task, release_query_engine};

/// An owned native dictionary. Dropping it frees every inserted term and synonym.
pub struct Dictionary(NonNull<ffi::friso_hash_t>);

impl Dictionary {
    /// Borrow the native handle without transferring ownership.
    pub const fn as_ptr(&self) -> ffi::friso_dic_t {
        self.0.as_ptr()
    }

    /// Transfer ownership of the dictionary to a native Friso engine.
    pub(crate) const fn into_raw(self) -> NonNull<ffi::friso_hash_t> {
        let pointer = self.0;
        std::mem::forget(self);
        pointer
    }

    /// Decode the compiled dictionary with [`cndict_loader::load`] and insert every record.
    ///
    /// # Errors
    /// Returns [`LoadError`] if the compiled data cannot be decoded.
    pub fn load_builtin(&mut self) -> Result<(), LoadError> {
        let (input, maximum) = embedded_data();
        cndict_loader::load(input, maximum, |record| self.insert(record))
    }

    /// Copy one record into Friso; unsupported lexicons are ignored without allocation.
    /// An existing term in the same lexicon is replaced, freeing its old term and synonyms.
    pub fn insert(&mut self, record: Record<'_>) {
        if u32::from(record.lexicon) >= ffi::__FRISO_LEXICON_LENGTH__ {
            return;
        }
        // Resolve every fallible Rust operation before allocating C-owned buffers.
        // Native Friso allocations and the string copies below abort on OOM.
        let count = u32::try_from(record.synonyms.len()).expect("synonym count fits u32");
        // SAFETY: 1. Redis initializes this API before Friso and never changes it afterward.
        let duplicate =
            unsafe { redis_module::raw::RedisModule_Strdup }.expect("Redis allocator initialized");
        // C frees these strings with rm_free; Rust's global allocator is different in tests.
        let synonyms = if count == 0 {
            std::ptr::null_mut()
        } else {
            // SAFETY: 1. Redis initialized Friso's allocator. 2. count is nonzero and fits u32.
            let array = unsafe { ffi::new_array_list_with_opacity(count) };
            for value in &record.synonyms {
                // SAFETY: 1. CStr supplies initialized, NUL-terminated bytes live for this copy.
                // 2. The API above uses the initialized Redis allocator.
                let value = unsafe { duplicate(value.as_ptr()) };
                // SAFETY: 1. array is newly allocated, initialized and exclusive, with count slots.
                // 2. Each iteration transfers one Redis-allocated string; count bounds the loop.
                unsafe { ffi::array_list_add(array, value.cast()) };
            }
            array
        };
        // SAFETY: 1. record.term is a live, initialized, NUL-terminated CStr.
        // 2. The API above uses the initialized Redis allocator.
        let term = unsafe { duplicate(record.term.as_ptr()) };
        // SAFETY: 1. self owns an initialized dictionary; &mut self ensures exclusive access.
        // 2. The lexicon was checked above. 3. term and optional synonyms are initialized,
        // uniquely owned Friso allocations transferred by this synchronous call.
        // 4. Construction cannot unwind after allocation, so ownership is transferred once.
        unsafe {
            ffi::friso_dic_add_with_fre(
                self.as_ptr(),
                u32::from(record.lexicon),
                term.cast(),
                synonyms,
                record.frequency,
            )
        };
    }
}

impl Default for Dictionary {
    /// Create an empty dictionary using the initialized Redis allocator.
    fn default() -> Self {
        // SAFETY: 1. Redis initializes Friso's allocator before dictionary construction.
        let pointer = unsafe { ffi::friso_dic_new() };
        Self(NonNull::new(pointer).expect("Friso aborts on allocation failure"))
    }
}

impl Drop for Dictionary {
    fn drop(&mut self) {
        // SAFETY: 1. Default supplies this owner an initialized dictionary from Friso's allocator.
        // 2. Drop has exclusive access and releases it and its owned entries exactly once.
        unsafe { ffi::friso_dic_free(self.as_ptr()) };
    }
}

/// Load the compiled dictionary without taking ownership of the native handle.
///
/// # Safety
/// 1. `pointer` must be non-null, aligned and [valid], returned by friso_dic_new,
///    initialized and exclusively accessible for the duration of this call.
///    The caller keeps ownership and must keep the dictionary alive until return.
/// 2. The Redis allocator must be initialized and remain available during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
pub unsafe fn load_builtin_into(pointer: ffi::friso_dic_t) -> Result<(), LoadError> {
    // ManuallyDrop prevents freeing the caller's handle on return or unwind.
    // Preconditions 1 and 2 protect every native access made by load_builtin.
    let mut dictionary = ManuallyDrop::new(Dictionary(
        NonNull::new(pointer).expect("dictionary is non-null"),
    ));
    dictionary.load_builtin()
}

/// Borrow the immutable compiled blob and its decompression capacity.
pub fn embedded_data() -> (&'static [u8], usize) {
    // SAFETY: 1. The C static is initialized and immutable for the process lifetime.
    let compressed = unsafe { ffi::ChineseDictCompressedLength };
    // SAFETY: 1. The C static is initialized and immutable for the process lifetime.
    let maximum = unsafe { ffi::ChineseDictFullLength };
    // SAFETY: 1. The generated blob is non-null and aligned for u8, with four version bytes
    // followed by compressed initialized bytes in one allocation smaller than isize::MAX.
    // 2. This immutable C static outlives the returned slice and is never mutated.
    let bytes = unsafe {
        slice::from_raw_parts((&raw const ffi::ChineseDict).cast::<u8>(), compressed + 4)
    };
    (bytes, maximum)
}
