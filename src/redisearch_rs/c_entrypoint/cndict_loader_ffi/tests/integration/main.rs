/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Loading and inspecting a native Friso dictionary requires C, which Miri cannot execute.
#![cfg(not(miri))]

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn loads_the_builtin_dictionary_into_friso() {
    redis_mock::init_redis_module_mock();
    let dictionary = friso::Dictionary::default();
    assert_eq!(
        // SAFETY: 1. The constructor supplied a live, initialized dictionary with no
        // other active access. 2. The mock API was initialized above.
        unsafe { cndict_loader_ffi::ChineseDictLoad(dictionary.as_ptr()) },
        0
    );
    // SAFETY: The caller's dictionary remains live and initialized after loading.
    assert!(unsafe { ffi::friso_all_dic_size(dictionary.as_ptr()) } > 0);
    // Dictionary's native destructor releases the caller-owned handle and all loaded records.
}
