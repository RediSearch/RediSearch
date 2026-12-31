/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

//! C entry points for a RAM index's per-document scalars: a
//! [doc_pages::Store] of 16-byte rows, one per live document ID.
//!
//! A row holds the [DocScalars] a query reads on every match. C passes them
//! by value and receives copies, so no row pointer reaches C or can outlive
//! a page change. The only store addresses C holds are a
//! [DocPagesCurrentPage], which C does not dereference, and the rows'
//! address in [DocPageStats], for the allocator.
//!
//! # Locking
//!
//! The store does no locking of its own; the caller's index lock provides
//! the access each function names. Functions that change the store's shape
//! or a row's scalars need exclusive access, as under the spec write lock.
//! Lookups and [DocPages_SetExpiration] need shared access, as under either
//! lock. The expiration flag and the count used by [DocPages_HasExpirations]
//! are the only fields written under shared access. Both are atomic.
//!
//! # Per-match lookups
//!
//! A query looks up each candidate with [DocPages_GetOnPage], which keeps the
//! last candidate's page in a [DocPagesCurrentPage] and reads the next
//! candidate on that page without the directory walk. That lookup and
//! [DocPages_Get] are small and cannot panic, so cross-language LTO can
//! inline them into the C caller. Two parts stay out-of-line calls: the
//! directory walk on a page change, which is cold, and the rank of a packed
//! page that is not full, which is common and not marked cold.
//!
//! # Row layout
//!
//! The three scalars a scorer reads keep their full 32-bit widths, and a
//! fourth word holds flags, of which one is used: the document has a
//! document-level expiration. Four 4-byte words make 16 bytes:
//! four rows per 64-byte cache line, none straddling two, and 256 rows in
//! exactly 4 KiB. A 12-byte row would save a quarter of the rows' memory but
//! would split one row in four across two cache lines and give full pages of
//! 3 KiB.

use std::ffi::{c_int, c_void};
use std::ptr;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use doc_pages::{Page, Store};
use rqe_core::DocId;

/// IDs per page, [doc_pages::PAGE_IDS]: 256. A full page of rows is one
/// allocation of this many 16-byte rows, 4 KiB.
#[cheadergen::config(export)]
pub const DOC_PAGES_PAGE_IDS: usize = doc_pages::PAGE_IDS;

/// Where a reader finds a document's expiration: [DocExpiration_None] or
/// [DocExpiration_InMetadata].
///
/// A plain integer, not an enum, because C passes it by value and a Rust enum
/// that receives an out-of-range value is undefined behavior. Any other value
/// is a caller bug: it trips a debug assertion, and in release builds it counts
/// as [DocExpiration_InMetadata], the value that makes a reader check the
/// document's metadata.
#[cheadergen::config(export)]
pub type DocExpiration = u32;

/// The [DocExpiration] of a document with no document-level expiration. Named
/// like the enum variant it replaces, so C callers keep their spelling.
#[cheadergen::config(export)]
#[expect(
    non_upper_case_globals,
    reason = "the C spelling of the former enum variant"
)]
pub const DocExpiration_None: DocExpiration = 0;

/// The [DocExpiration] of a document with a document-level expiration, kept in
/// its metadata. A reader that respects expiration reads the metadata for this
/// document.
#[cheadergen::config(export)]
#[expect(
    non_upper_case_globals,
    reason = "the C spelling of the former enum variant"
)]
pub const DocExpiration_InMetadata: DocExpiration = 1;

/// The scalars of one document, by value.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DocScalars {
    /// The document's a priori score, given at indexing.
    pub score: f32,
    /// The sum of the frequencies of all the document's terms.
    pub doc_len: u32,
    /// The highest frequency of any single term in the document.
    pub max_term_freq: u32,
    /// Whether the document's metadata holds a document-level expiration to
    /// check.
    pub expiration: DocExpiration,
}

/// One stored row: a document's [DocScalars].
#[derive(Default)]
struct Row {
    /// [DocScalars::score].
    score: f32,
    /// [DocScalars::doc_len].
    doc_len: u32,
    /// [DocScalars::max_term_freq].
    max_term_freq: u32,
    /// Flag bits: [TTL] and no other. Atomic, because
    /// [DocPages_SetExpiration] writes it under shared access.
    flags: AtomicU32,
}

/// The [Row::flags] bit of [DocExpiration_InMetadata]. The other 31 bits are
/// unused and always zero.
const TTL: u32 = 1;

/// The page geometry assumes 16-byte rows. See the crate docs' row layout.
const _: () = assert!(size_of::<Row>() == 16);

impl Row {
    /// A row holding `scalars`.
    fn new(scalars: DocScalars) -> Self {
        Self {
            score: scalars.score,
            doc_len: scalars.doc_len,
            max_term_freq: scalars.max_term_freq,
            flags: AtomicU32::new(flags(scalars.expiration)),
        }
    }

    /// A copy of the row's scalars.
    #[inline]
    fn load(&self) -> DocScalars {
        DocScalars {
            score: self.score,
            doc_len: self.doc_len,
            max_term_freq: self.max_term_freq,
            expiration: expiration(self.flags.load(Ordering::Relaxed)),
        }
    }
}

/// The [Row::flags] of `expiration`.
fn flags(expiration: DocExpiration) -> u32 {
    debug_assert!(
        expiration == DocExpiration_None || expiration == DocExpiration_InMetadata,
        "unknown DocExpiration {expiration}"
    );
    if expiration == DocExpiration_None {
        0
    } else {
        TTL
    }
}

/// The [DocExpiration] that [Row::flags] encode.
#[inline]
const fn expiration(flags: u32) -> DocExpiration {
    if flags & TTL != 0 {
        DocExpiration_InMetadata
    } else {
        DocExpiration_None
    }
}

/// The rows of one index. Opaque to C.
#[cheadergen::config(opaque)]
#[derive(Default)]
pub struct DocPageStore {
    /// Live scalars, addressed by document ID.
    rows: Store<Row>,
    /// Rows that prevent [DocPages_CanBatch] from proving the scoring assumptions.
    unsupported: usize,
    /// Rows with a TTL plus reservations held by [DocPages_SetExpiration].
    expirations: AtomicUsize,
}

impl DocPageStore {
    /// [Store::bytes] and [Store::stats] already include [Store] itself.
    /// Count the rest of the allocation, including alignment padding, once.
    const OVERHEAD: usize = size_of::<Self>() - size_of::<Store<Row>>();

    /// Account for one successful exclusive mutation. A row with both an
    /// unsupported score and an excessive length counts only once.
    fn update_counts(&mut self, old: Option<DocScalars>, new: Option<DocScalars>) {
        let unsupported = |row: DocScalars| row.score != 1.0 || row.doc_len > c_int::MAX as u32;
        let expires = |row: DocScalars| row.expiration != DocExpiration_None;
        self.unsupported -= usize::from(old.is_some_and(unsupported));
        self.unsupported += usize::from(new.is_some_and(unsupported));
        let expirations = self.expirations.get_mut();
        *expirations -= usize::from(old.is_some_and(expires));
        *expirations += usize::from(new.is_some_and(expires));
    }
}

/// Snapshot of the IDs with a row on a single page, before visibility checks.
#[cheadergen::config(export)]
#[repr(C)]
pub struct DocPageLiveMask {
    /// Bit `b` of word `w` denotes offset `64 * w + b` from the page's first ID.
    pub words: [u64; doc_pages::PAGE_WORDS],
}

/// Counts for diagnostics, and the rows' allocation of one requested page.
#[repr(C)]
pub struct DocPageStats {
    /// Nonempty pages.
    pub pages: usize,
    /// Leaves with at least one nonempty page.
    pub leaves: usize,
    /// Leaf numbers the leaf array covers, empty leaves included.
    pub span_leaves: usize,
    /// Live rows.
    pub records: usize,
    /// Requested allocation bytes; see [DocPages_MemoryUsage].
    pub bytes: usize,
    /// Start of the requested page's rows, for the allocator's usable-size
    /// query, or null when no nonempty page covers the requested ID.
    pub page_rows: *const c_void,
    /// Live rows in the requested page, 0 when [Self::page_rows] is null.
    pub page_records: usize,
    /// Allocated rows of the requested page, 0 when [Self::page_rows] is null.
    pub page_capacity: usize,
}

/// Check that a store pointer the caller must supply is not null.
#[track_caller]
fn debug_assert_store(store: *const DocPageStore) {
    debug_assert!(!store.is_null(), "expected a store from DocPages_New");
}

/// Allocate an empty store. Release it with [DocPages_Free].
#[unsafe(no_mangle)]
pub extern "C" fn DocPages_New() -> *mut DocPageStore {
    Box::into_raw(Box::<DocPageStore>::default())
}

/// Release a store and all its rows. A null `store` is a no-op.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it.
/// 2. The caller has exclusive access, and does not use `store` after this
///    call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Free(store: *mut DocPageStore) {
    if !store.is_null() {
        // SAFETY: 1. `store` came from `Box::into_raw` in `DocPages_New`.
        // 2. Nothing else uses it, so it is released exactly once.
        drop(unsafe { Box::from_raw(store) });
    }
}

/// Add the row of a nonzero ID that has none. Return false, and leave the
/// rows as they were, for ID 0 or an ID that already has a row.
///
/// # Safety
///
/// 1. `store` is non-null, came from [DocPages_New] and has not been freed. It
///    is properly aligned, as [DocPages_New] returns it, and valid for reads
///    and writes of a `DocPageStore`.
/// 2. The caller has exclusive access for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Insert(
    store: *mut DocPageStore,
    id: DocId,
    scalars: DocScalars,
) -> bool {
    debug_assert_store(store);
    // SAFETY: 1. `store` is a live store. 2. No other reference to it exists.
    let store = unsafe { store.as_mut() }.expect("expected a store from DocPages_New");
    if !store.rows.insert(id, Row::new(scalars)) {
        return false;
    }
    store.update_counts(None, Some(scalars));
    true
}

/// Replace the scalars of an ID that has a row. Return false, and leave the
/// rows as they were, if it has none.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads and writes of a `DocPageStore`. A null `store` has no
///    rows.
/// 2. The caller has exclusive access for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Update(
    store: *mut DocPageStore,
    id: DocId,
    scalars: DocScalars,
) -> bool {
    // SAFETY: 1. `store` is null or a live store. 2. No other reference to it
    // exists.
    let Some(store) = (unsafe { store.as_mut() }) else {
        return false;
    };
    let Some(row) = store.rows.get_mut(id) else {
        return false;
    };
    let old = std::mem::replace(row, Row::new(scalars));
    store.update_counts(Some(old.load()), Some(scalars));
    true
}

/// Remove the row of `id`. Return false, and leave the rows as they were, if
/// it has none. Otherwise write the removed scalars to `out`, unless `out` is
/// null.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads and writes of a `DocPageStore`. A null `store` has no
///    rows.
/// 2. The caller has exclusive access for the call.
/// 3. `out` is null, or non-null, properly aligned for a [DocScalars] and
///    [valid] for writes of one.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Remove(
    store: *mut DocPageStore,
    id: DocId,
    out: *mut DocScalars,
) -> bool {
    // SAFETY: 1. `store` is null or a live store. 2. No other reference to it
    // exists.
    let Some(store) = (unsafe { store.as_mut() }) else {
        return false;
    };
    let Some(row) = store.rows.remove(id) else {
        return false;
    };
    let scalars = row.load();
    store.update_counts(Some(scalars), None);
    if !out.is_null() {
        // SAFETY: 3. A non-null `out` is valid for writes.
        unsafe { out.write(scalars) };
    }
    true
}

/// Copy the scalars of `id` to `out`. Return false, and leave `out`
/// unchanged, if `id` has no row.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads of a `DocPageStore`. A null `store` has no rows.
/// 2. The caller has shared or exclusive access for the call.
/// 3. `out` is non-null, properly aligned for a [DocScalars] and [valid] for
///    writes of one.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Get(
    store: *const DocPageStore,
    id: DocId,
    out: *mut DocScalars,
) -> bool {
    debug_assert!(!out.is_null(), "DocPages_Get needs an output");
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes its
    // shape during the call.
    let Some(store) = (unsafe { store.as_ref() }) else {
        return false;
    };
    let Some(row) = store.rows.get(id) else {
        return false;
    };
    // SAFETY: 3. `out` is valid for writes.
    unsafe { out.write(row.load()) };
    true
}

/// Copy the live bits of the page covering `id`, even when `id` has no row.
/// Pages start at 1 and repeat every [DOC_PAGES_PAGE_IDS] IDs. ID 0, a
/// missing page or a null store gives an all-zero mask.
///
/// # Safety
///
/// 1. `store` is null or points to a live, properly aligned [DocPageStore]
///    from [DocPages_New], [valid] for reads.
/// 2. The caller has shared or exclusive access for the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_LiveMask(
    store: *const DocPageStore,
    id: DocId,
) -> DocPageLiveMask {
    // SAFETY: 1. A non-null store is live. 2. The lock pins its pages.
    let page = unsafe { store.as_ref() }.and_then(|store| store.rows.page(id));
    DocPageLiveMask {
        words: page.map_or([0; doc_pages::PAGE_WORDS], Page::live_mask),
    }
}

/// Whether the store exists and every live row has score 1 and a length
/// representable as a C `int`. The answer holds under continuous shared
/// access. Check [DocPages_HasExpirations] separately for visibility.
///
/// # Safety
///
/// 1. `store` is null or points to a live, properly aligned [DocPageStore]
///    from [DocPages_New], [valid] for reads.
/// 2. The caller has shared or exclusive access for the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_CanBatch(store: *const DocPageStore) -> bool {
    // SAFETY: 1. A non-null store is live. 2. Exclusive mutations are excluded.
    unsafe { store.as_ref() }.is_some_and(|store| store.unsupported == 0)
}

/// Whether any row may have a document-level expiration. A null store has
/// none. [DocPages_SetExpiration] can change the answer under shared access,
/// so recheck at each visibility checkpoint.
///
/// # Safety
///
/// 1. `store` is null or points to a live, properly aligned [DocPageStore]
///    from [DocPages_New], [valid] for reads.
/// 2. The caller has shared or exclusive access for the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_HasExpirations(store: *const DocPageStore) -> bool {
    // SAFETY: 1. A non-null store is live. 2. Concurrent setters use atomics.
    unsafe { store.as_ref() }.is_some_and(|store| store.expirations.load(Ordering::SeqCst) != 0)
}

/// The page of the last ID a query looked up, for [DocPages_GetOnPage].
///
/// All-zero bytes, as `{0}` in C, are a valid value that remembers no page.
/// Only [DocPages_GetOnPage] reads or writes the fields.
#[cheadergen::config(export)]
#[repr(C)]
pub struct DocPagesCurrentPage {
    /// The remembered page's [page number](doc_pages::page_number).
    pub page_number: u64,
    /// The remembered [Page], or null when no page is remembered.
    pub page: *const c_void,
    /// The store's [generation](Store::generation) when the page was
    /// remembered. A different generation means the store was borrowed
    /// exclusively since, and the page is not used again.
    pub generation: u64,
}

/// [DocPages_Get] for a sequence of lookups, mostly of nearby IDs: when `id` is
/// on the page `current` remembers and the store has not changed since,
/// read the row there without the directory walk. Otherwise look up `id`
/// through the directory and remember its page in `current`, or forget it if
/// no nonempty page covers `id`.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads of a `DocPageStore`. A null `store` has no rows.
/// 2. The caller has shared or exclusive access for the call.
/// 3. `current` is non-null, properly aligned for a [DocPagesCurrentPage] and
///    [valid] for reads and writes of one. The caller owns it exclusively for
///    the call, because this function writes it: no other thread reads or
///    writes it meanwhile. It holds all-zero bytes or was last written by this
///    function for this same `store`. After `store` is freed, a `current` it
///    wrote is zeroed before its next use.
/// 4. `out` is non-null, properly aligned for a [DocScalars] and [valid] for
///    writes of one.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_GetOnPage(
    store: *const DocPageStore,
    current: *mut DocPagesCurrentPage,
    id: DocId,
    out: *mut DocScalars,
) -> bool {
    debug_assert!(
        !current.is_null(),
        "DocPages_GetOnPage needs a current page"
    );
    debug_assert!(!out.is_null(), "DocPages_GetOnPage needs an output");
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes it during
    // the call.
    let Some(store_ref) = (unsafe { store.as_ref() }) else {
        return false;
    };
    // SAFETY: 3. `current` is valid for reads, and nothing writes it during
    // this shared borrow.
    let current_ref = unsafe { &*current };
    // The hit that nearly every call takes, kept small so C callers inline it:
    // the remembered page covers `id`, and it is full.
    if let Some(row) = remembered_full(store_ref, current_ref, id) {
        // SAFETY: 4. `out` is valid for writes.
        unsafe { out.write(row.load()) };
        return true;
    }
    // SAFETY: 1-4 are this function's own contract, passed through.
    unsafe { get_on_page_slow(store, current, id, out) }
}

/// The row of `id` when `current` remembers its page, `store` has not changed
/// since, and that page is full.
#[inline]
fn remembered_full<'store>(
    store: &'store DocPageStore,
    current: &DocPagesCurrentPage,
    id: DocId,
) -> Option<&'store Row> {
    if current.generation != store.rows.generation()
        || doc_pages::page_number(id) != Some(current.page_number)
    {
        return None;
    }
    // SAFETY: `DocPages_GetOnPage` (3): a non-null `current.page` was set by
    // `walk` from a page of this `store`, at the generation the store still
    // has. No exclusive borrow of the store was taken since, so the page is
    // still in place, unchanged, and the shared access the caller holds keeps
    // it so for `'store`.
    let page = unsafe { current.page.cast::<Page<Row>>().as_ref() }?;
    page.full_row(id)
}

/// [DocPages_GetOnPage] for everything its inline hit does not take: a packed
/// or not full remembered page, another page, a changed store, or no
/// remembered page. Out of line so the hit stays small enough to inline.
///
/// # Safety
///
/// The same as [DocPages_GetOnPage], with `current` non-null.
#[inline(never)]
unsafe fn get_on_page_slow(
    store: *const DocPageStore,
    current: *mut DocPagesCurrentPage,
    id: DocId,
    out: *mut DocScalars,
) -> bool {
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes it during
    // the call.
    let Some(store) = (unsafe { store.as_ref() }) else {
        return false;
    };
    // SAFETY: 3. `current` is valid for reads and writes, and nothing else
    // refers to it during the call.
    let Some(current) = (unsafe { current.as_mut() }) else {
        return false;
    };
    let row = match remembered(store, current, id) {
        Some(page) => page.row(id),
        None => walk(store, current, id),
    };
    let Some(row) = row else {
        return false;
    };
    // SAFETY: 4. `out` is valid for writes.
    unsafe { out.write(row.load()) };
    true
}

/// The page `current` remembers, if it covers `id` and `store` has not changed
/// since.
#[inline]
fn remembered<'store>(
    store: &'store DocPageStore,
    current: &DocPagesCurrentPage,
    id: DocId,
) -> Option<&'store Page<Row>> {
    if current.generation != store.rows.generation()
        || doc_pages::page_number(id) != Some(current.page_number)
    {
        return None;
    }
    // SAFETY: `DocPages_GetOnPage` (3): a non-null `current.page` was set by
    // `walk` from a page of this `store`, at the generation the store still
    // has. No exclusive borrow of the store was taken since, so the page is
    // still in place, unchanged, and the shared access the caller holds keeps
    // it so for `'store`.
    unsafe { current.page.cast::<Page<Row>>().as_ref() }
}

/// Look up `id` through the directory and remember its page in `current`.
#[cold]
#[inline(never)]
fn walk<'store>(
    store: &'store DocPageStore,
    current: &mut DocPagesCurrentPage,
    id: DocId,
) -> Option<&'store Row> {
    let Some(page) = store.rows.page(id) else {
        current.page = ptr::null();
        return None;
    };
    *current = DocPagesCurrentPage {
        page_number: doc_pages::page_number(id).expect("ID 0 is in no page"),
        page: ptr::from_ref(page).cast(),
        generation: store.rows.generation(),
    };
    page.row(id)
}

/// Set where a reader finds the expiration of `id`. Return false, and change
/// nothing, if `id` has no row.
///
/// Shared access suffices. Atomic updates to the flag and the count for
/// [DocPages_HasExpirations] leave the store's [generation](Store::generation)
/// unchanged, so a [DocPagesCurrentPage] that covers `id` stays valid.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads of a `DocPageStore`. A null `store` has no rows.
/// 2. The caller has shared or exclusive access for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_SetExpiration(
    store: *const DocPageStore,
    id: DocId,
    expiration: DocExpiration,
) -> bool {
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes its
    // shape during the call.
    let Some(store) = (unsafe { store.as_ref() }) else {
        return false;
    };
    let Some(row) = store.rows.get(id) else {
        return false;
    };
    // The count, the flag transitions and HasExpirations share one SeqCst
    // order. Every set bit owns a reservation from before it was set until
    // after it is cleared. An overlapping setter can only overcount, by at
    // most one per call in flight in addition to the live rows.
    let old = if flags(expiration) == 0 {
        row.flags.fetch_and(!TTL, Ordering::SeqCst)
    } else {
        store.expirations.fetch_add(1, Ordering::SeqCst);
        row.flags.fetch_or(TTL, Ordering::SeqCst)
    };
    if old & TTL != 0 {
        store.expirations.fetch_sub(1, Ordering::SeqCst);
    }
    true
}

/// Set every row's expiration to [DocExpiration_None].
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads and writes of a `DocPageStore`. A null `store` has no
///    rows.
/// 2. The caller has exclusive access for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_ClearExpirations(store: *mut DocPageStore) {
    // SAFETY: 1. `store` is null or a live store. 2. No other reference to it
    // exists.
    if let Some(store) = unsafe { store.as_mut() } {
        store.rows.visit(|row| *row.flags.get_mut() &= !TTL);
        *store.expirations.get_mut() = 0;
    }
}

/// Requested allocation bytes, the store itself included, without allocator
/// rounding. A null `store` uses none.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads of a `DocPageStore`.
/// 2. The caller has shared or exclusive access for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_MemoryUsage(store: *const DocPageStore) -> usize {
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes it during
    // the call.
    unsafe { store.as_ref() }.map_or(0, |store| store.rows.bytes() + DocPageStore::OVERHEAD)
}

/// Count the store's leaves, pages, rows and bytes by walking every page, and
/// describe the rows' allocation of the nonempty page that covers `id`. A null
/// `store` is empty.
///
/// # Safety
///
/// 1. `store` is null, or came from [DocPages_New] and has not been freed. A
///    non-null `store` is properly aligned, as [DocPages_New] returns it, and
///    valid for reads of a `DocPageStore`.
/// 2. The caller has shared or exclusive access for the call, and keeps it
///    while it passes [DocPageStats::page_rows] to the allocator.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocPages_Stats(store: *const DocPageStore, id: DocId) -> DocPageStats {
    let mut out = DocPageStats {
        pages: 0,
        leaves: 0,
        span_leaves: 0,
        records: 0,
        bytes: 0,
        page_rows: ptr::null(),
        page_records: 0,
        page_capacity: 0,
    };
    // SAFETY: 1. `store` is null or a live store. 2. Nothing changes it during
    // the call.
    let Some(store) = (unsafe { store.as_ref() }) else {
        return out;
    };
    let stats = store.rows.stats();
    out.pages = stats.pages;
    out.leaves = stats.leaves;
    out.span_leaves = stats.span_leaves;
    out.records = stats.records;
    out.bytes = stats.bytes + DocPageStore::OVERHEAD;
    if let Some(page) = store.rows.page_info(id) {
        out.page_rows = page.rows.cast();
        out.page_records = page.records;
        out.page_capacity = page.capacity;
    }
    out
}
