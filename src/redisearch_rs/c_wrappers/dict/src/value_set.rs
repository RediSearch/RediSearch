/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Reference-counted value keys with the C dictionary's hashing and equality.

use std::{ffi::c_void, mem::ManuallyDrop};

use value::{Array, SharedValue, Value};

use crate::{Dict, DictKeys};

/// The key-only dictionary used by the aggregation list reducer.
pub struct ValueSetType;

// SAFETY: The descriptor retains each inserted key and releases it on removal.
unsafe impl DictKeys for ValueSetType {
    type K<'a> = SharedValue;

    fn as_ptr() -> *mut ffi::dictType {
        &raw mut ffi::dictTypeRSValueSet
    }

    unsafe fn key_from_ptr<'a>(ptr: *mut c_void) -> Self::K<'a> {
        // SAFETY: The dictionary holds this reference. Clone it for the result.
        let borrowed = ManuallyDrop::new(unsafe { SharedValue::from_raw(ptr.cast()) });
        SharedValue::clone(&borrowed)
    }
}

impl Dict<ValueSetType> {
    /// Retains the key if the C dictionary accepts it as distinct.
    pub fn insert_key(&mut self, key: &SharedValue) {
        // SAFETY: keyDup retains the live key on insertion; the payload is unused.
        unsafe {
            ffi::RS_dictAdd(
                self.as_mut_ptr(),
                key.as_ptr().cast_mut().cast(),
                std::ptr::null_mut(),
            );
        }
    }

    /// Returns the retained keys in dictionary traversal order.
    pub fn to_array(&self) -> SharedValue {
        // SAFETY: Both tables belong to the live dictionary, including during rehash.
        let tables = unsafe { &(*self.as_ptr()).ht };
        let mut keys = Vec::with_capacity((tables[0].used + tables[1].used) as usize);
        keys.extend(self.iter().map(|entry| entry.key()));
        SharedValue::new(Value::Array(Array::new(keys.into_boxed_slice())))
    }
}
