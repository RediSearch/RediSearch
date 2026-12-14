/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

fn main() {
    // The tests use real records, which call C; Miri does not run them.
    #[cfg(feature = "unittest")]
    if std::env::var_os("CARGO_CFG_MIRI").is_none() {
        build_utils::bind_foreign_c_symbols();
    }
}
