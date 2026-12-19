/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

fn main() {
    build_utils::bind_foreign_c_symbols();
    bindgen::Builder::default()
        .header("../../index_result/index_result.h")
        .clang_args(["-I../headers", "-I../..", "-I../../../deps/rmalloc"])
        .allowlist_function("IndexResult_(MinOffsetDelta|GetMatchedTerms)")
        .allowlist_recursively(false)
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .generate()
        .expect("index-result C headers are available")
        .write_to_file(
            std::path::Path::new(&std::env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR"))
                .join("bindings.rs"),
        )
        .expect("Cargo output directory is writable");
}
