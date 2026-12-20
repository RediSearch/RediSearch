/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

// DoubleMetaphone is native C, which Miri cannot execute.
#[cfg(not(miri))]
#[test]
fn requested_outputs_are_independently_owned() {
    use phonetic_manager::expand_both;
    use phonetic_manager_ffi::PhoneticManager_ExpandPhonetics;
    use std::{ffi::CString, mem::MaybeUninit, ptr};

    for input in [b"Smith".as_slice(), b"1234"] {
        let expected = expand_both(input);
        let mut primary = MaybeUninit::uninit();
        let mut secondary = MaybeUninit::uninit();
        let (p, s) = (primary.as_mut_ptr(), secondary.as_mut_ptr());
        for (mode, primary, secondary, requested) in [
            (
                "both",
                p,
                s,
                &[(p, &expected.primary), (s, &expected.secondary)][..],
            ),
            ("primary", p, ptr::null_mut(), &[(p, &expected.primary)][..]),
            (
                "secondary",
                ptr::null_mut(),
                s,
                &[(s, &expected.secondary)][..],
            ),
        ] {
            // SAFETY: 1. input is a live bounded slice. 2. The requested slots are disjoint,
            // aligned and writable, deliberately uninitialized. 3. Tests substitute the system
            // allocator and reclaim transferred strings below through that same allocator.
            unsafe {
                PhoneticManager_ExpandPhonetics(
                    input.as_ptr().cast(),
                    input.len(),
                    primary,
                    secondary,
                )
            };
            for &(slot, expected) in requested {
                // SAFETY: the requested slot was initialized by expansion.
                let code = unsafe { slot.read() };
                let owned = (!code.is_null()).then(|| {
                    // SAFETY: expansion transferred a unique pointer from CString::into_raw.
                    // mock_allocator uses the system allocator, not rm_free.
                    unsafe { CString::from_raw(code) }
                });
                assert_eq!(owned.as_deref(), expected.as_deref(), "{mode}");
            }
        }
    }
}
