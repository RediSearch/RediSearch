/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The defaults of [`SearchEnterpriseIterators`] methods an enterprise build may leave out.

use std::ptr::NonNull;

use inverted_index::NumericFilter;
use rqe_iterators::SearchEnterpriseIterators;

use crate::utils::MockEnterpriseIterators;

#[test]
fn nested_numeric_terminals_default_to_unsupported() {
    let mut disk_spec: ffi::RedisSearchDiskIndexSpec = std::ptr::null();
    let filter = NumericFilter::default();

    // The default never reads the spec or the view, so a dangling view is enough.
    let result = MockEnterpriseIterators.new_nested_numeric_on_disk(
        &mut disk_spec,
        &filter,
        0,
        7,
        NonNull::dangling(),
    );

    let Err(err) = result else {
        panic!("the default must not build an iterator");
    };
    assert_eq!(
        err.to_string(),
        "NESTED numeric terminals are not supported on disk"
    );
}
