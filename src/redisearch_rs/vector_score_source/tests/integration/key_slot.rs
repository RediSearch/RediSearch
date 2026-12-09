/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The vector-score key slot: [`VectorScoreSource::key_mut_ref`] and
//! [`VectorScoreSource::set_handle`].

use std::ptr::NonNull;

use rlookup::RLookupKey;
use rqe_iterators_test_utils::valid_key_handle;
use vector_score_source::{
    VectorScoreSource,
    test_utils::{TestIndex, uniform_blob},
};

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn key_mut_ref_is_the_sources_own_slot() {
    let index = TestIndex::flat(3, 1);
    let mut source = index.source(uniform_blob(0.0, 1), 0, 3, 3);
    // A stand-in for the key the pipeline resolves: never dereferenced.
    let mut key_storage = 0u64;
    let key_ptr = (&raw mut key_storage).cast::<RLookupKey<'_>>();

    assert!(
        source.key_mut_ref().is_null(),
        "a fresh source has no key yet"
    );
    *source.key_mut_ref() = key_ptr;
    let slot: *mut *mut RLookupKey<'_> = source.key_mut_ref();

    // A bound yield request keeps pointing at the slot across moves.
    let mut moved: Box<VectorScoreSource<'_, _>> = Box::new(source);
    assert_eq!(
        std::ptr::from_mut(moved.key_mut_ref()),
        slot,
        "the slot must not move with the source"
    );
    assert_eq!(*moved.key_mut_ref(), key_ptr, "the slot must keep the key");
    // The stand-in is not a real key: clear it before the source drops.
    *moved.key_mut_ref() = std::ptr::null_mut();
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn dropping_the_source_invalidates_the_handle_it_was_given() {
    let index = TestIndex::flat(3, 1);
    let mut handle = valid_key_handle();
    let mut source = index.source(uniform_blob(0.0, 1), 0, 3, 3);

    // SAFETY: `handle` outlives `source`, which is dropped just below, and
    // nothing else borrows it meanwhile.
    unsafe { source.set_handle(NonNull::new(&raw mut handle)) };
    assert!(handle.is_valid, "wiring a handle must not clear it");

    drop(source);
    assert!(
        !handle.is_valid,
        "dropping the source must invalidate its handle"
    );
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn replacing_and_detaching_handles_invalidates_previous_handles() {
    let index = TestIndex::flat(3, 1);
    let mut first = valid_key_handle();
    let mut second = valid_key_handle();
    let mut source = index.source(uniform_blob(0.0, 1), 0, 3, 3);

    // SAFETY: both handles outlive `source` and remain writable until they are
    // detached below.
    unsafe { source.set_handle(NonNull::new(&raw mut first)) };
    // SAFETY: the same handle remains attached and exclusively writable.
    unsafe { source.set_handle(NonNull::new(&raw mut first)) };
    assert!(first.is_valid, "reattaching the same handle preserves it");

    // SAFETY: both handles remain alive and exclusively writable.
    unsafe { source.set_handle(NonNull::new(&raw mut second)) };
    assert!(!first.is_valid, "replacement invalidates the old handle");
    assert!(second.is_valid, "replacement preserves the new handle");

    // SAFETY: the attached handle remains alive and exclusively writable.
    unsafe { source.set_handle(None) };
    assert!(!second.is_valid, "detachment invalidates the handle");
}
