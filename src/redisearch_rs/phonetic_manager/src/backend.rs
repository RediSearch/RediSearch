/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{
    ffi::{CStr, CString, c_char},
    ptr::{self, NonNull},
};

use crate::{PHONETIC_PREFIX, PhoneticCodes};

// Inline storage keeps the no-code case within the C benchmark's latency budget.
const INLINE_INPUT_CAPACITY: usize = 128;

/// A Double Metaphone code, before [`PHONETIC_PREFIX`] is added.
///
/// The code is allocated by the C implementation, whose capacity and layout Rust cannot assume,
/// and freed with its allocator on drop.
struct MetaphoneCode(NonNull<c_char>);

impl MetaphoneCode {
    /// Takes ownership of a code produced by [`ffi::DoubleMetaphone`].
    ///
    /// # Safety
    ///
    /// 1. `code` was written to an output slot by [`ffi::DoubleMetaphone`] and not freed since.
    /// 2. Nothing else reads, writes or frees `code` afterwards.
    const unsafe fn from_raw(code: NonNull<c_char>) -> Self {
        Self(code)
    }

    const fn as_c_str(&self) -> &CStr {
        // SAFETY: by `from_raw` 1 the code is a live NUL-terminated string, and by 2 nothing
        // mutates or frees it while `self` is borrowed.
        unsafe { CStr::from_ptr(self.0.as_ptr()) }
    }
}

impl Drop for MetaphoneCode {
    fn drop(&mut self) {
        // SAFETY: by `from_raw` 1 the code was allocated by the backend, whose destructor
        // uses the same allocator even when the C bundle is built without the Redis allocator;
        // by 2 this is its only owner.
        unsafe { ffi::DoubleMetaphone_Free(self.0.as_ptr()) };
    }
}

/// Which codes [`double_metaphone`] asks the backend for.
#[derive(Clone, Copy)]
enum Request {
    Primary,
    Both,
}

/// Runs the backend on the bytes of `input` before its first NUL.
///
/// Returns the primary and secondary codes in that order; a code not requested is [`None`].
fn double_metaphone(input: &[u8], request: Request) -> [Option<MetaphoneCode>; 2] {
    let mut bytes = smallvec::SmallVec::<[u8; INLINE_INPUT_CAPACITY]>::from_slice(input);
    bytes.push(0);
    let (mut primary, mut secondary) = (ptr::null_mut(), ptr::null_mut());
    let secondary_slot = match request {
        Request::Primary => ptr::null_mut(),
        Request::Both => &raw mut secondary,
    };
    // SAFETY: bytes has an appended NUL and is borrowed for the call. Output slots are initialized,
    // disjoint and writable; a NULL secondary slot is explicitly supported by DoubleMetaphone.
    unsafe { ffi::DoubleMetaphone(bytes.as_ptr().cast(), &raw mut primary, secondary_slot) };
    [primary, secondary].map(|code| {
        NonNull::new(code).map(|code| {
            // SAFETY: 1. the backend wrote this non-NULL code to its slot during the call above.
            // 2. The slots are locals consumed here, so the code has no other owner.
            unsafe { MetaphoneCode::from_raw(code) }
        })
    })
}

/// Returns `code` behind [`PHONETIC_PREFIX`].
// Keep prefix allocation out of the no-code path's stack frame.
#[inline(never)]
fn prefixed(code: &CStr) -> Box<CStr> {
    CString::from_vec_with_nul([&[PHONETIC_PREFIX], code.to_bytes_with_nul()].concat())
        .expect("the prefix is non-NUL and the code has exactly one trailing NUL")
        .into_boxed_c_str()
}

fn prefixed_code(code: Option<MetaphoneCode>) -> Option<Box<CStr>> {
    code.map(|code| prefixed(code.as_c_str()))
}

/// Returns the primary code of `input` behind [`PHONETIC_PREFIX`], or [`None`] if it has none.
///
/// Input need not be UTF-8 or terminated; only bytes before the first NUL within `input` reach
/// the backend. No input is retained.
pub fn expand_primary(input: &[u8]) -> Option<Box<CStr>> {
    let [primary, _] = double_metaphone(input, Request::Primary);
    prefixed_code(primary)
}

/// Returns both codes of `input`, each prefixed and reading `input` as [`expand_primary`] does.
pub fn expand_both(input: &[u8]) -> PhoneticCodes {
    let [primary, secondary] = double_metaphone(input, Request::Both);
    PhoneticCodes {
        primary: prefixed_code(primary),
        secondary: prefixed_code(secondary),
    }
}

#[cfg(test)]
mod tests {
    use super::prefixed;
    use crate::PHONETIC_PREFIX;
    use proptest::{collection::vec, prop_assert_eq, proptest};
    use std::ffi::CString;

    proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: if cfg!(miri) { 8 } else { 256 },
            failure_persistence: None,
            ..Default::default()
        })]
        #[test]
        fn prefixed_code_is_the_prefix_followed_by_the_code(code in vec(1u8..=u8::MAX, 0..16)) {
            let expected = [&[PHONETIC_PREFIX], code.as_slice()].concat();
            let code = CString::new(code).expect("the strategy excludes NUL");
            let prefixed = prefixed(&code);
            prop_assert_eq!(prefixed.to_bytes(), expected.as_slice());
        }
    }
}
