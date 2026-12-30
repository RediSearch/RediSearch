/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use document_metadata::{OwnedDocumentMetadata, RowDmdState, RowDocumentMetadata};
use std::{cell::Cell, ptr::NonNull, rc::Rc};

// The mock destructor recovers this allocation through its first member.
#[repr(C)]
struct TestMetadata {
    metadata: ffi::RSDocumentMetadata,
    free_calls: Rc<Cell<usize>>,
}

// Only this integration binary supplies DMD_Free. It tests the wrapper's ownership
// handoff, not the production C destructor's handling of metadata subfields.
/// # Safety
///
/// `ptr` must point to the first member of a live [`TestMetadata`] allocated with
/// [`Box::into_raw`], retaining that allocation's provenance. Call exactly once,
/// on the fixture's owning thread, after releasing its last metadata reference.
#[unsafe(export_name = "DMD_Free")]
unsafe extern "C" fn free_metadata(ptr: *const ffi::RSDocumentMetadata) {
    debug_assert!(!ptr.is_null());
    // SAFETY: every wrapper in this binary owns a reference to a Box<TestMetadata>.
    // Its first member has the same address and the allocation is reclaimed only
    // when the wrapper releases the last reference.
    let allocation = unsafe { Box::from_raw(ptr.cast_mut().cast::<TestMetadata>()) };
    allocation.free_calls.set(allocation.free_calls.get() + 1);
}

#[test]
fn dropping_metadata_frees_only_after_the_last_owner() {
    let free_calls = Rc::new(Cell::new(0));
    // SAFETY: the bindgen struct contains only scalar values and raw pointers,
    // for which zero is valid. This test never borrows its document subfields;
    // only the reference count and the mock destructor are exercised.
    let mut metadata: ffi::RSDocumentMetadata = unsafe { std::mem::zeroed() };
    metadata.ref_count = 1;
    let allocation = Box::new(TestMetadata {
        metadata,
        free_calls: Rc::clone(&free_calls),
    });
    let ptr = NonNull::new(Box::into_raw(allocation).cast::<ffi::RSDocumentMetadata>()).unwrap();
    // SAFETY: the pointer is aligned and initialized, and its single reference
    // is transferred to the wrapper. The mock destructor owns its final release.
    let first = unsafe { OwnedDocumentMetadata::from_raw(ptr) };
    let last = first.clone();
    // SAFETY: both owners keep the allocation alive; no other thread accesses it.
    assert_eq!(unsafe { (*ptr.as_ptr()).ref_count }, 2);

    drop(first);
    assert_eq!(free_calls.get(), 0);
    // SAFETY: the remaining owner keeps the allocation alive, with no concurrent access.
    assert_eq!(unsafe { (*ptr.as_ptr()).ref_count }, 1);

    drop(last);
    assert_eq!(free_calls.get(), 1);
    assert_eq!(Rc::strong_count(&free_calls), 1);
}

/// A heap metadata block with `ref_count` 1, plus the counter its `DMD_Free` bumps.
fn new_metadata() -> (NonNull<ffi::RSDocumentMetadata>, Rc<Cell<usize>>) {
    let free_calls = Rc::new(Cell::new(0));
    // SAFETY: the fixture only contains scalar values and nullable raw pointers.
    let mut metadata: ffi::RSDocumentMetadata = unsafe { std::mem::zeroed() };
    metadata.ref_count = 1;
    let allocation = Box::new(TestMetadata {
        metadata,
        free_calls: Rc::clone(&free_calls),
    });
    let ptr = NonNull::new(Box::into_raw(allocation).cast::<ffi::RSDocumentMetadata>()).unwrap();
    (ptr, free_calls)
}

fn ref_count(ptr: NonNull<ffi::RSDocumentMetadata>) -> u16 {
    // SAFETY: each call retains an owner in this single-threaded fixture.
    unsafe { (*ptr.as_ptr()).ref_count }
}

#[test]
fn row_word_has_the_size_of_a_pointer() {
    assert_eq!(size_of::<RowDocumentMetadata>(), size_of::<usize>());
    assert_eq!(align_of::<RowDocumentMetadata>(), align_of::<usize>());
}

#[test]
fn empty_row_reads_as_none() {
    let row = RowDocumentMetadata::none();
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::None));
}

#[test]
fn unowned_metadata_is_never_released() {
    let (ptr, free_calls) = new_metadata();
    {
        let mut row = RowDocumentMetadata::none();
        // SAFETY: the fixture retains its reference until transfer to the owner.
        unsafe { row.set_unowned(ptr) };
        // SAFETY: no lock is involved, the fixture keeps the metadata alive.
        assert!(matches!(unsafe { row.state() }, RowDmdState::Unowned(_)));
        assert_eq!(ref_count(ptr), 1);
        row.clear();
        // SAFETY: no lock is involved, the fixture keeps the metadata alive.
        assert!(matches!(unsafe { row.state() }, RowDmdState::None));
        // SAFETY: the fixture retains its reference until transfer to the owner.
        unsafe { row.set_unowned(ptr) };
    }
    assert_eq!(ref_count(ptr), 1);
    assert_eq!(free_calls.get(), 0);
    // SAFETY: the fixture retains its reference until transfer to the owner.
    drop(unsafe { OwnedDocumentMetadata::from_raw(ptr) });
    assert_eq!(free_calls.get(), 1);
}

#[test]
fn admission_takes_one_reference_and_is_idempotent() {
    let (ptr, free_calls) = new_metadata();
    let mut row = RowDocumentMetadata::none();
    // SAFETY: the fixture retains its reference until transfer to the owner.
    unsafe { row.set_unowned(ptr) };

    // SAFETY: no lock is involved, the fixture keeps the metadata alive.

    unsafe { row.admit() };
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::Owned(_)));
    assert_eq!(ref_count(ptr), 2);
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    unsafe { row.admit() };
    assert_eq!(ref_count(ptr), 2);

    row.set_owned(None);
    assert_eq!(ref_count(ptr), 1);
    assert_eq!(free_calls.get(), 0);
    // SAFETY: the fixture retains its reference until transfer to the owner.
    drop(unsafe { OwnedDocumentMetadata::from_raw(ptr) });
    assert_eq!(free_calls.get(), 1);
}

#[test]
fn owned_metadata_is_released_on_drop() {
    let (ptr, free_calls) = new_metadata();
    {
        let mut row = RowDocumentMetadata::none();
        // SAFETY: the fixture retains its reference until transfer to the owner.
        row.set_owned(Some(unsafe { OwnedDocumentMetadata::from_raw(ptr) }));
        // SAFETY: no lock is involved, the fixture keeps the metadata alive.
        assert!(matches!(unsafe { row.state() }, RowDmdState::Owned(_)));
        assert_eq!(ref_count(ptr), 1);
    }
    assert_eq!(free_calls.get(), 1);
}

#[test]
fn id_only_and_none_admit_to_nothing() {
    let mut row = RowDocumentMetadata::none();
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    unsafe { row.admit() };
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::None));
    row.set_id_only();
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::IdOnly));
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    unsafe { row.admit() };
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::IdOnly));
    row.clear();
    // SAFETY: no lock is involved, the fixture keeps the metadata alive.
    assert!(matches!(unsafe { row.state() }, RowDmdState::None));
}

#[test]
fn replacing_owned_metadata_releases_the_old_reference() {
    let (first, first_frees) = new_metadata();
    let (second, second_frees) = new_metadata();
    let mut row = RowDocumentMetadata::none();
    // SAFETY: the fixture retains its reference until transfer to the owner.
    row.set_owned(Some(unsafe { OwnedDocumentMetadata::from_raw(first) }));
    // SAFETY: the fixture retains its reference until transfer to the owner.
    unsafe { row.set_unowned(second) };
    assert_eq!(first_frees.get(), 1);
    assert_eq!(second_frees.get(), 0);
    row.set_id_only();
    assert_eq!(second_frees.get(), 0);
    // SAFETY: the fixture retains its reference until transfer to the owner.
    drop(unsafe { OwnedDocumentMetadata::from_raw(second) });
    assert_eq!(second_frees.get(), 1);
}
