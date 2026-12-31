/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The C entry points, called as C calls them. The store's own behavior is
//! tested in the `doc_pages` crate.

use std::ffi::c_int;
use std::ptr;

use doc_pages_ffi::{
    DOC_PAGES_PAGE_IDS, DocExpiration, DocExpiration_InMetadata, DocExpiration_None, DocPageStore,
    DocPages_CanBatch, DocPages_ClearExpirations, DocPages_Free, DocPages_Get, DocPages_GetOnPage,
    DocPages_HasExpirations, DocPages_Insert, DocPages_LiveMask, DocPages_MemoryUsage,
    DocPages_New, DocPages_Remove, DocPages_SetExpiration, DocPages_Stats, DocPages_Update,
    DocPagesCurrentPage, DocScalars,
};

/// Scalars that differ in every field for different `n`.
fn scalars(n: u32, expiration: DocExpiration) -> DocScalars {
    DocScalars {
        score: n as f32 / 2.0,
        doc_len: n * 10,
        max_term_freq: n + 1,
        expiration,
    }
}

/// The scalars [filled] gives `id`.
fn initial(id: u64) -> DocScalars {
    scalars(
        u32::try_from(id).expect("test IDs are small"),
        DocExpiration_None,
    )
}

/// A store holding IDs `1..=count`, with [initial] scalars. The caller frees
/// it.
fn filled(count: u64) -> *mut DocPageStore {
    let store = DocPages_New();
    for id in 1..=count {
        // SAFETY: `store` is live, and this test owns it.
        assert!(unsafe { DocPages_Insert(store, id, initial(id)) });
    }
    store
}

/// The scalars of `id`, or `None` if it has no row.
fn get(store: *const DocPageStore, id: u64) -> Option<DocScalars> {
    let mut out = scalars(0, DocExpiration_None);
    // SAFETY: `store` is null or live, and `out` is a local.
    unsafe { DocPages_Get(store, id, &mut out) }.then_some(out)
}

/// [get] through [DocPages_GetOnPage].
fn get_on_page(
    store: *const DocPageStore,
    current: &mut DocPagesCurrentPage,
    id: u64,
) -> Option<DocScalars> {
    let mut out = scalars(0, DocExpiration_None);
    // SAFETY: `store` is null or live, `current` was zeroed or written only
    // for `store`, and `out` is a local.
    unsafe { DocPages_GetOnPage(store, current, id, &mut out) }.then_some(out)
}

/// A current page that remembers no page.
const fn no_page() -> DocPagesCurrentPage {
    DocPagesCurrentPage {
        page_number: 0,
        page: ptr::null(),
        generation: 0,
    }
}

#[test]
fn inserted_scalars_come_back_unchanged() {
    let store = filled(3);
    for id in 1..=3 {
        assert_eq!(get(store, id), Some(initial(id)));
    }
    assert_eq!(get(store, 4), None);
    // SAFETY: `store` is live, and this test owns it.
    assert!(!unsafe { DocPages_Insert(store, 2, scalars(9, DocExpiration_None)) });
    assert_eq!(get(store, 2), Some(initial(2)));
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn a_null_store_has_no_rows() {
    let null = ptr::null_mut();
    let mut out = scalars(7, DocExpiration_None);
    let mut current = no_page();
    // SAFETY: each function below accepts a null store, and `out` and
    // `current` are locals.
    assert!(!unsafe { DocPages_Get(null, 1, &mut out) });
    // SAFETY: as above.
    assert!(!unsafe { DocPages_GetOnPage(null, &mut current, 1, &mut out) });
    // SAFETY: as above.
    assert!(!unsafe { DocPages_Update(null, 1, scalars(1, DocExpiration_None)) });
    // SAFETY: as above.
    assert!(!unsafe { DocPages_Remove(null, 1, &mut out) });
    // SAFETY: as above.
    assert!(!unsafe { DocPages_SetExpiration(null, 1, DocExpiration_InMetadata) });
    // SAFETY: as above.
    unsafe { DocPages_ClearExpirations(null) };
    // SAFETY: as above.
    assert_eq!(unsafe { DocPages_MemoryUsage(null) }, 0);
    // SAFETY: as above.
    assert_eq!(unsafe { DocPages_Stats(null, 1) }.records, 0);
    // SAFETY: 1-2. Each lookup accepts a null store.
    assert_eq!(unsafe { DocPages_LiveMask(null, 1) }.words, [0; 4]);
    // SAFETY: 1-2. A null store is allowed.
    assert!(!unsafe { DocPages_CanBatch(null) });
    // SAFETY: 1-2. A null store is allowed.
    assert!(!unsafe { DocPages_HasExpirations(null) });
    // SAFETY: as above.
    unsafe { DocPages_Free(null) };
    assert_eq!(out, scalars(7, DocExpiration_None));
}

#[test]
fn live_masks_preserve_id_offsets_through_sealing_and_packing() {
    let page = DOC_PAGES_PAGE_IDS as u64;
    let store = filled(page);
    let mask = |id| {
        // SAFETY: 1. The store stays live. 2. This test has exclusive access.
        unsafe { DocPages_LiveMask(store, id) }.words
    };
    // Seal the first page and leave a missing page before the sparse tail.
    // SAFETY: 1. The store came from filled. 2. Only this test uses it.
    assert!(unsafe { DocPages_Insert(store, 3 * page, initial(2)) });
    assert_eq!(mask(0), [0; 4]);
    assert_eq!(mask(page + 1), [0; 4]);
    assert_eq!(mask(2 * page + 1), [0, 0, 0, 1 << 63]);
    assert_eq!(mask(u64::MAX), [0; 4]);
    let full = mask(1);
    for id in 1..=64 {
        // SAFETY: 1-2. This test owns the live store. 3. A null output is allowed.
        assert!(unsafe { DocPages_Remove(store, id, ptr::null_mut()) });
    }
    assert_eq!(full, [u64::MAX; 4]);
    assert_eq!(mask(1), [0, u64::MAX, u64::MAX, u64::MAX]);
    // SAFETY: 1-2. This test owns the live store.
    assert!(unsafe { DocPages_Insert(store, 64, initial(2)) });
    assert_eq!(mask(page), [1 << 63, u64::MAX, u64::MAX, u64::MAX]);
    // SAFETY: 1-2. The test owns the store and has finished all lookups.
    unsafe { DocPages_Free(store) };
}

#[test]
fn batch_scoring_requires_exactly_unit_scores_and_signed_lengths() {
    let store = DocPages_New();
    let max = c_int::MAX as u32;
    let unit = initial(2);
    // SAFETY: 1-2. This test owns the store returned by DocPages_New.
    assert!(unsafe { DocPages_Insert(store, 1, unit) });
    for (case, score, doc_len, eligible) in [
        ("max length", 1.0, max, true),
        ("oversized", 1.0, max + 1, false),
        ("both exceptions", 0.0, u32::MAX, false),
        ("zero length", 1.0, 0, true),
        ("below one", 1.0_f32.next_down(), 1, false),
        ("above one", 1.0_f32.next_up(), 1, false),
        ("nonfinite", f32::NAN, 1, false),
        ("positive infinity", f32::INFINITY, 1, false),
        ("negative infinity", f32::NEG_INFINITY, 1, false),
        ("restored", 1.0, 1, true),
    ] {
        let value = DocScalars {
            score,
            doc_len,
            ..unit
        };
        // SAFETY: 1-2. This test owns the live store.
        assert!(unsafe { DocPages_Update(store, 1, value) });
        // SAFETY: 1-2. This test owns the live store.
        assert_eq!(unsafe { DocPages_CanBatch(store) }, eligible, "{case}");
    }
    // SAFETY: 1-2. This test is the sole owner and is done with the store.
    unsafe { DocPages_Free(store) };
}

#[test]
fn only_successful_mutations_change_the_batch_checks() {
    let store = DocPages_New();
    let can_batch = || {
        // SAFETY: 1-2. This test owns the live store throughout the lookups.
        unsafe { DocPages_CanBatch(store) }
    };
    let expires = || {
        // SAFETY: 1-2. This test owns the live store throughout the lookups.
        unsafe { DocPages_HasExpirations(store) }
    };
    let unit = initial(2);
    let exception = scalars(1, DocExpiration_InMetadata);
    assert!(can_batch());
    assert!(!expires());
    // SAFETY: 1-2. This test owns the store returned by DocPages_New.
    assert!(unsafe { DocPages_Insert(store, 1, unit) });
    // SAFETY: 1-2. This test owns the live store.
    assert!(!unsafe { DocPages_Insert(store, 0, exception) });
    // SAFETY: 1-2. This test owns the live store.
    assert!(!unsafe { DocPages_Insert(store, 1, exception) });
    // SAFETY: 1-2. This test owns the live store.
    assert!(!unsafe { DocPages_Update(store, 2, exception) });
    assert!(can_batch());
    assert!(!expires());

    // SAFETY: 1-2. This test owns the live store.
    assert!(unsafe { DocPages_Insert(store, 2, exception) });
    assert!(!can_batch());
    assert!(expires());
    // SAFETY: 1-2. This test owns the live store.
    assert!(unsafe { DocPages_Update(store, 1, exception) });
    // SAFETY: 1-2. This test owns the live store. 3. A null output is allowed.
    assert!(unsafe { DocPages_Remove(store, 2, ptr::null_mut()) });
    // SAFETY: 1-2. This test owns the live store. 3. A null output is allowed.
    assert!(!unsafe { DocPages_Remove(store, 2, ptr::null_mut()) });
    assert!(!can_batch());
    assert!(expires());
    // SAFETY: 1-2. This test owns the live store.
    assert!(unsafe { DocPages_Update(store, 1, unit) });
    assert!(can_batch());
    assert!(!expires());
    // SAFETY: 1-2. This test owns the live store.
    assert!(unsafe { DocPages_SetExpiration(store, 1, DocExpiration_InMetadata) });
    assert!(can_batch());
    assert!(expires());
    // SAFETY: 1-2. The test is the sole owner and is done with the store.
    unsafe { DocPages_Free(store) };
}

#[test]
fn update_replaces_every_field_of_a_live_row_only() {
    let store = filled(2);
    let new = scalars(40, DocExpiration_InMetadata);
    // SAFETY: `store` is live, and this test owns it.
    assert!(unsafe { DocPages_Update(store, 2, new) });
    assert_eq!(get(store, 2), Some(new));
    // SAFETY: as above.
    assert!(!unsafe { DocPages_Update(store, 3, new) });
    assert_eq!(get(store, 3), None);
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn remove_hands_back_the_last_scalars() {
    let store = filled(2);
    // SAFETY: `store` is live, and this test owns it.
    assert!(unsafe { DocPages_SetExpiration(store, 1, DocExpiration_InMetadata) });
    let mut out = scalars(0, DocExpiration_None);
    // SAFETY: as above, and `out` is a local.
    assert!(unsafe { DocPages_Remove(store, 1, &mut out) });
    assert_eq!(out, scalars(1, DocExpiration_InMetadata));
    assert_eq!(get(store, 1), None);
    // SAFETY: 1-2. The remaining row has a unit score and the test owns the store.
    assert!(unsafe { DocPages_CanBatch(store) });
    // SAFETY: 1-2. The store is live and owned by the test.
    assert!(!unsafe { DocPages_HasExpirations(store) });
    // SAFETY: as above, and a null output is allowed.
    assert!(unsafe { DocPages_Remove(store, 2, ptr::null_mut()) });
    // SAFETY: as above.
    assert!(!unsafe { DocPages_Remove(store, 2, &mut out) });
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn expiration_flags_are_set_one_by_one_and_cleared_together() {
    use doc_pages_ffi::{DocExpiration_InMetadata as InMetadata, DocExpiration_None as None};
    let store = filled(3);
    let expires = || {
        // SAFETY: 1-2. This test owns the live store throughout the lookups.
        unsafe { DocPages_HasExpirations(store) }
    };
    assert!(!expires());
    for id in [1, 3, 3] {
        // SAFETY: `store` is live, and this test owns it.
        assert!(unsafe { DocPages_SetExpiration(store, id, InMetadata) });
        assert!(expires());
    }
    // SAFETY: as above.
    assert!(!unsafe { DocPages_SetExpiration(store, 4, InMetadata) });
    let flags = |store| [1, 2, 3].map(|id| get(store, id).map(|row| row.expiration));
    assert_eq!(
        flags(store),
        [Some(InMetadata), Some(None), Some(InMetadata)]
    );
    // SAFETY: as above.
    assert!(unsafe { DocPages_SetExpiration(store, 3, None) });
    // SAFETY: 1-2. The test owns the live store.
    assert!(unsafe { DocPages_SetExpiration(store, 3, None) });
    assert!(expires());
    assert_eq!(flags(store), [Some(InMetadata), Some(None), Some(None)]);
    // SAFETY: 1-2. The test owns the live store.
    assert!(unsafe { DocPages_SetExpiration(store, 1, None) });
    assert!(!expires());
    // SAFETY: 1-2. The test owns the live store.
    assert!(unsafe { DocPages_SetExpiration(store, 1, InMetadata) });
    // SAFETY: as above.
    unsafe { DocPages_ClearExpirations(store) };
    assert!(!expires());
    // SAFETY: 1-2. The test owns the live store.
    assert!(!unsafe { DocPages_CanBatch(store) });
    assert_eq!(flags(store), [Some(None); 3]);
    // The other fields are untouched.
    assert_eq!(get(store, 1), Some(initial(1)));
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn lookups_on_the_current_page_match_plain_lookups() {
    let page = DOC_PAGES_PAGE_IDS as u64;
    let store = filled(3 * page);
    // SAFETY: `store` is live, and this test owns it.
    assert!(unsafe { DocPages_Remove(store, page + 7, ptr::null_mut()) });
    let mut current = no_page();
    // In order, backwards across page boundaries, an absent ID on a
    // remembered page, an ID past the last page, then ID 0.
    let ids = (1..=3 * page)
        .chain((1..=3 * page).rev())
        .chain([page + 7, 1, 10 * page, 2, 0, 3]);
    for id in ids {
        assert_eq!(get_on_page(store, &mut current, id), get(store, id), "{id}");
    }
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn a_change_to_the_store_makes_the_current_page_stale() {
    let page = DOC_PAGES_PAGE_IDS as u64;
    let store = filled(page);
    let mut current = no_page();
    assert_eq!(get_on_page(store, &mut current, 1), Some(initial(1)));
    // Emptying and refilling the page frees its rows and descriptor and makes
    // new ones.
    for id in 1..=page {
        // SAFETY: `store` is live, and this test owns it.
        assert!(unsafe { DocPages_Remove(store, id, ptr::null_mut()) });
    }
    assert_eq!(get_on_page(store, &mut current, 2), None);
    let new = scalars(77, DocExpiration_InMetadata);
    // SAFETY: as above.
    assert!(unsafe { DocPages_Insert(store, 2, new) });
    assert_eq!(get_on_page(store, &mut current, 2), Some(new));
    // SAFETY: as above.
    assert!(unsafe { DocPages_Update(store, 2, initial(2)) });
    assert_eq!(get_on_page(store, &mut current, 2), Some(initial(2)));
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

#[test]
fn setting_an_expiration_keeps_the_current_page() {
    let store = filled(3);
    let mut current = no_page();
    assert_eq!(get_on_page(store, &mut current, 1), Some(initial(1)));
    let (page, generation) = (current.page, current.generation);
    // SAFETY: `store` is live, and this test owns it.
    assert!(unsafe { DocPages_SetExpiration(store, 2, DocExpiration_InMetadata) });
    let row = get_on_page(store, &mut current, 2).map(|row| row.expiration);
    assert_eq!(row, Some(DocExpiration_InMetadata));
    assert_eq!((current.page, current.generation), (page, generation));
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

/// Readers on other threads look up rows while this thread flips their
/// expiration flags, as queries on worker threads do while EXPIRE and PERSIST
/// run on the main thread, all under shared access.
#[test]
fn expiration_flags_change_under_concurrent_lookups() {
    let ids = 2 * DOC_PAGES_PAGE_IDS as u64;
    let store = filled(ids);
    // Raw pointers are not `Send`, so the threads receive the address.
    let address = store.expose_provenance();
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(move || {
                let store = ptr::with_exposed_provenance::<DocPageStore>(address);
                let mut current = no_page();
                for id in 1..=ids {
                    let row = get_on_page(store, &mut current, id).expect("every ID is live");
                    assert_eq!(row.doc_len, initial(id).doc_len);
                }
            });
        }
        for id in (1..=ids).step_by(3) {
            for expiration in [DocExpiration_InMetadata, DocExpiration_None] {
                // SAFETY: `store` is live, and every thread only has shared access.
                assert!(unsafe { DocPages_SetExpiration(store, id, expiration) });
            }
        }
    });
    // SAFETY: the threads have ended, and this test owns `store`.
    unsafe { DocPages_Free(store) };
}

#[test]
fn concurrent_setters_count_each_expiration_once() {
    let store = filled(2);
    // SAFETY: 1. The pointer is from DocPages_New. 2. Access stays shared
    // until all scoped threads have joined.
    let shared = unsafe { store.as_ref() }.unwrap();
    for expiration in [DocExpiration_InMetadata, DocExpiration_None] {
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(move || {
                    // SAFETY: 1. The owner outlives this scope. 2. All threads
                    // use only the shared setter.
                    assert!(unsafe { DocPages_SetExpiration(shared, 2, expiration) });
                });
            }
        });
        // SAFETY: 1-2. The store is live and all setters have finished.
        let expires = unsafe { DocPages_HasExpirations(shared) };
        assert_eq!(expires, expiration == DocExpiration_InMetadata);
    }
    // SAFETY: 1-2. The test owns the store and all threads have joined.
    unsafe { DocPages_Free(store) };
}

#[test]
fn an_empty_store_counts_its_whole_allocation() {
    let store = DocPages_New();
    // SAFETY: 1-2. This test owns the store returned by DocPages_New.
    assert_eq!(
        unsafe { DocPages_MemoryUsage(store) },
        size_of::<DocPageStore>()
    );
    // SAFETY: 1-2. This test owns the live store.
    assert_eq!(
        unsafe { DocPages_Stats(store, 0) }.bytes,
        size_of::<DocPageStore>()
    );
    // SAFETY: 1-2. The test is the sole owner and is done with the store.
    unsafe { DocPages_Free(store) };
}

#[test]
fn stats_describe_the_page_that_covers_an_id() {
    let store = filled(DOC_PAGES_PAGE_IDS as u64 + 1);
    // SAFETY: `store` is live, and this test owns it.
    let full = unsafe { DocPages_Stats(store, 1) };
    assert_eq!(full.pages, 2);
    assert_eq!(full.leaves, 1);
    assert_eq!(full.span_leaves, 1);
    assert_eq!(full.records, DOC_PAGES_PAGE_IDS + 1);
    // SAFETY: as above.
    assert_eq!(full.bytes, unsafe { DocPages_MemoryUsage(store) });
    assert!(!full.page_rows.is_null());
    assert_eq!(full.page_records, DOC_PAGES_PAGE_IDS);
    assert_eq!(full.page_capacity, DOC_PAGES_PAGE_IDS);

    // SAFETY: as above.
    let absent = unsafe { DocPages_Stats(store, 10 * DOC_PAGES_PAGE_IDS as u64) };
    assert!(absent.page_rows.is_null());
    assert_eq!(absent.page_records, 0);
    assert_eq!(absent.page_capacity, 0);
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}

/// An out-of-range value from C is not undefined behavior: it trips a debug
/// assertion, and in a release build it counts as an expiration in the
/// metadata. The debug assertion aborts the process across the C ABI, so only
/// the release behavior can be tested.
#[cfg(not(debug_assertions))]
#[test]
fn an_unknown_expiration_counts_as_in_metadata_in_release() {
    let store = filled(2);
    // SAFETY: `store` is live, and this test owns it.
    assert!(unsafe { DocPages_SetExpiration(store, 1, 7) });
    assert_eq!(
        get(store, 1).map(|row| row.expiration),
        Some(DocExpiration_InMetadata)
    );
    let mut odd = initial(2);
    odd.expiration = u32::MAX;
    // SAFETY: as above.
    assert!(unsafe { DocPages_Update(store, 2, odd) });
    assert_eq!(
        get(store, 2).map(|row| row.expiration),
        Some(DocExpiration_InMetadata)
    );
    // SAFETY: as above.
    unsafe { DocPages_Free(store) };
}
