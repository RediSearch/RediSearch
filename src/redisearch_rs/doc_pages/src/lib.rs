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

//! Fixed-size rows addressed by document ID.
//!
//! A [Store] keeps one row per live document ID, for the few scalars a query
//! reads on every match. It is built for lookups by an ID that a query has
//! just produced: no search and no hashing, three dependent loads.
//!
//! # Geometry
//!
//! ID 0 is never stored. For any other ID let `x = id - 1`: the low byte of
//! `x` is the ID's offset in its page, the next byte its page in its leaf, and
//! `x >> 16` its leaf number. A page therefore covers [PAGE_IDS] consecutive
//! IDs and a leaf [LEAF_PAGES] pages.
//!
//! One array holds an entry for every leaf number from the oldest live ID to
//! the newest, empty leaves included. A leaf entry holds, by value, the
//! descriptors of its pages from its first nonempty page to its last, and a
//! descriptor owns its page's rows. A lookup reads the array entry, the
//! descriptor and the row.
//!
//! # Pages
//!
//! A page is one allocation of rows and nothing else; its live mask, row count
//! and addressing sit in its descriptor. A page of 16-byte rows is exactly
//! 4 KiB when full, the allocator's 4 KiB class with no header beside the rows,
//! and a full page finds a row at its offset with no division or rank.
//!
//! The page that receives new IDs keeps only its live rows, in offset order,
//! and grows by allocation classes of four per doubling. Once an ID in a later
//! page arrives, it is sealed: it becomes direct, with a row per offset, if its
//! live rows need the full width, and otherwise shrinks to its class. A direct
//! page that loses rows packs its live rows again once they fit a smaller
//! class. A packed page closes the gap of a removed row at once, so it never
//! holds a stale row.
//!
//! # Memory
//!
//! On 64-bit targets a page descriptor is 64 bytes, one cache line, and a leaf
//! entry is 32 bytes. With 16-byte rows, a densely filled store costs 16 bytes
//! per document in its rows, plus 64 bytes per 256 IDs for the descriptor and
//! 32 bytes per 65,536 IDs for the leaf entry. A lone live row in a page costs
//! its descriptor and one row. An empty page between two nonempty ones of the
//! same leaf keeps its 64-byte descriptor.
//!
//! # Limit of the leaf array
//!
//! The array spans every leaf number from the oldest live ID to the newest, at
//! 32 bytes per leaf of 65,536 IDs, so its cost follows the span of live IDs,
//! not their number. Under churn, one document that is never updated pins the
//! start of the span while new IDs extend its end: the array grows by 32 bytes
//! for every 65,536 IDs assigned until that document goes, about 4 MB a day at
//! 100,000 writes a second. A sparse map for the oldest leaves can be added if
//! that ever matters.
//!
//! # Access
//!
//! Every change needs `&mut Store`. Lookups need `&Store`, and the returned
//! references keep the store from changing. A row type with atomic fields can
//! still be updated through a shared reference.
//!
//! A reader that looks up many IDs in a row can keep the [Page] of the last
//! one and look up the next ID in it directly, if it is on the same page. A
//! reader that keeps the page as a pointer, beyond the borrow, compares
//! [Store::generation] before using it again.

mod page;

pub use page::Page;

/// Bits of an ID's offset within its page: the low byte of `id - 1`.
///
/// It sets the page size to `1 << 8` = 256 IDs, which with a 16-byte row is
/// exactly 4 KiB, and lets the offset be read as a `u8` with no masking.
const PAGE_SHIFT: u32 = 8;

/// Bits of an ID's position within its leaf, offset and page together: the low
/// two bytes of `id - 1`. The page number within the leaf is the second byte,
/// so it fits a `u8`, and the leaf number is the rest of the ID, `(id - 1) >> 16`.
const LEAF_SHIFT: u32 = 16;

/// IDs, and so offsets, per page: 256. A page of rows of one type holds at
/// most this many, and a page that holds this many is full.
pub const PAGE_IDS: usize = 1 << PAGE_SHIFT;

/// Words in the live mask of a [Page], one bit per ID.
pub const PAGE_WORDS: usize = PAGE_IDS / u64::BITS as usize;

/// Pages per leaf: 256, so a leaf covers 65,536 consecutive IDs and a page
/// number within a leaf fits a `u8`.
pub const LEAF_PAGES: usize = 1 << (LEAF_SHIFT - PAGE_SHIFT);

/// The message of a span that does not fit the address space, which would
/// need more memory than any process has: the leaf array costs 32 bytes per
/// leaf number.
const SPAN: &str = "the leaf array's span fits in memory";

/// Counts gathered by [Store::stats] from a walk over every page.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    /// Leaves with at least one nonempty page.
    pub leaves: usize,
    /// Leaf numbers the leaf array covers, empty leaves included.
    pub span_leaves: usize,
    /// Nonempty pages.
    pub pages: usize,
    /// Nonempty pages that keep a row for every offset.
    pub direct_pages: usize,
    /// Nonempty pages with a live row for every offset.
    pub full_pages: usize,
    /// Live rows.
    pub records: usize,
    /// Allocated row bytes.
    pub payload_bytes: usize,
    /// Requested allocation bytes, the store itself included. It always equals
    /// [Store::bytes], which keeps the same total without a walk.
    pub bytes: usize,
}

/// The rows' allocation of one page.
pub struct PageInfo<T> {
    /// Live rows.
    pub records: usize,
    /// Allocated rows.
    pub capacity: usize,
    /// Start of the allocation, for the allocator's usable-size query.
    pub rows: *const T,
}

/// The number of the page that covers a nonzero ID, counting from 0 for the
/// page of IDs 1 to [PAGE_IDS], that is `(id - 1) >> 8`. `None` for ID 0.
///
/// Two IDs are on the same page exactly when this is equal; a caller that
/// remembers a [Page] compares it before using [Page::row].
#[inline]
pub fn page_number(id: u64) -> Option<u64> {
    Some(id.checked_sub(1)? >> PAGE_SHIFT)
}

/// Where a nonzero ID's row belongs.
#[derive(Clone, Copy)]
struct Address {
    /// Leaf number.
    leaf: u64,
    /// Page within the leaf.
    page: u8,
    /// Offset within the page.
    offset: u8,
}

impl Address {
    /// The address of `id`, or `None` for ID 0. Subtracting one first puts
    /// IDs 1 to [PAGE_IDS] in the first page.
    #[inline]
    fn new(id: u64) -> Option<Self> {
        let x = id.checked_sub(1)?;
        Some(Self {
            leaf: x >> LEAF_SHIFT,
            page: (x >> PAGE_SHIFT) as u8,
            offset: x as u8,
        })
    }

    /// The page as a whole, ordered like the IDs it covers.
    const fn page_key(self) -> (u64, u8) {
        (self.leaf, self.page)
    }
}

/// The descriptors of one leaf number's pages, from its first nonempty page to
/// its last. An empty page in between keeps an empty descriptor.
struct Leaf<T> {
    /// Descriptors of pages `base..base + pages.len()`.
    pages: Vec<Page<T>>,
    /// Page number within the leaf of the first descriptor.
    base: u8,
    /// Nonempty pages.
    count: u16,
}

impl<T: Default> Leaf<T> {
    /// A leaf with no pages, which allocates nothing.
    const fn new() -> Self {
        Self {
            pages: Vec::new(),
            base: 0,
            count: 0,
        }
    }

    /// The descriptor of `page`, empty or not.
    #[inline]
    fn slot(&self, page: u8) -> Option<&Page<T>> {
        self.pages.get(usize::from(page.checked_sub(self.base)?))
    }

    /// Exclusive counterpart of [Self::slot].
    fn slot_mut(&mut self, page: u8) -> Option<&mut Page<T>> {
        self.pages
            .get_mut(usize::from(page.checked_sub(self.base)?))
    }

    /// Allocated descriptor bytes.
    const fn bytes(&self) -> usize {
        self.pages.capacity() * size_of::<Page<T>>()
    }

    /// Extend the descriptors to cover `page`, doubling their capacity when
    /// they grow.
    fn cover(&mut self, page: u8) {
        if self.pages.is_empty() {
            self.base = page;
        }
        let (front, back) = if page < self.base {
            (usize::from(self.base - page), 0)
        } else {
            let end = usize::from(page - self.base) + 1;
            (0, end.saturating_sub(self.pages.len()))
        };
        if front == 0 && back == 0 {
            return;
        }
        let len = self.pages.len();
        let wanted = len + front + back;
        if wanted > self.pages.capacity() {
            let target = wanted.max(self.pages.capacity() * 2).min(LEAF_PAGES);
            self.pages.reserve_exact(target - len);
        }
        if front > 0 {
            self.pages
                .splice(0..0, std::iter::repeat_with(Page::new).take(front));
            self.base = page;
        }
        self.pages.resize_with(wanted, Page::new);
    }

    /// Drop the empty descriptors at both ends of a leaf that still has a
    /// nonempty page, and give back the capacity once half of it is unused.
    fn trim(&mut self) {
        let lead = self.pages.iter().take_while(|page| page.is_empty()).count();
        let trail = self
            .pages
            .iter()
            .skip(lead)
            .rev()
            .take_while(|page| page.is_empty())
            .count();
        if lead == 0 && trail == 0 {
            return;
        }
        self.pages.truncate(self.pages.len() - trail);
        self.pages.drain(..lead);
        if self.pages.len() * 2 <= self.pages.capacity() {
            self.pages.shrink_to_fit();
        }
        self.base += u8::try_from(lead).expect("a nonempty leaf keeps one of its pages");
    }
}

/// Rows of type `T` addressed by nonzero document ID. See the [crate docs](crate).
///
/// A lookup reads only the first three fields. `repr(C)` keeps them first and
/// the alignment keeps them in one cache line, so every lookup touches the
/// same line of the store.
#[repr(C, align(64))]
pub struct Store<T> {
    /// Leaf number of the first array entry.
    leaf_base: u64,
    /// One entry per leaf number from [Self::leaf_base]. The first and the
    /// last entry have a nonempty page.
    leaves: Vec<Leaf<T>>,
    /// Bumped by every call that takes `&mut self`; see [Self::generation].
    generation: u64,
    /// The page of the highest ID inserted so far, which keeps receiving
    /// appends.
    tail: Option<Address>,
    /// Allocated descriptor and row bytes. The leaf array is counted from its
    /// capacity instead.
    allocated: usize,
    /// Live rows.
    records: usize,
}

impl<T: Default> Default for Store<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Default> Store<T> {
    /// An empty store, which allocates nothing.
    pub const fn new() -> Self {
        Self {
            leaf_base: 0,
            leaves: Vec::new(),
            generation: 0,
            tail: None,
            allocated: 0,
            records: 0,
        }
    }

    /// A number that changes with every call that takes `&mut self`:
    /// [insert](Self::insert), [remove](Self::remove),
    /// [get_mut](Self::get_mut) and [visit](Self::visit), whether or not they
    /// change anything.
    ///
    /// While it stays the same, no exclusive borrow of the store has been
    /// taken since it was read, so every [Page] borrowed from the store then
    /// is still in place, with the same rows.
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// The index in [Self::leaves] of a leaf number, if the array may cover
    /// it.
    #[inline]
    fn index(&self, leaf: u64) -> Option<usize> {
        usize::try_from(leaf.checked_sub(self.leaf_base)?).ok()
    }

    /// The array entry of a leaf number, empty or not.
    #[inline]
    fn leaf(&self, leaf: u64) -> Option<&Leaf<T>> {
        self.leaves.get(self.index(leaf)?)
    }

    /// The descriptor of the page at `addr`, empty or not.
    fn page_mut(&mut self, addr: Address) -> Option<&mut Page<T>> {
        let index = self.index(addr.leaf)?;
        self.leaves.get_mut(index)?.slot_mut(addr.page)
    }

    /// Extend the leaf array to cover `leaf` and return its index, doubling
    /// the array's capacity when it grows at the end.
    fn ensure_leaf(&mut self, leaf: u64) -> usize {
        if self.leaves.is_empty() {
            self.leaf_base = leaf;
        }
        if leaf < self.leaf_base {
            let front = usize::try_from(self.leaf_base - leaf).expect(SPAN);
            self.leaves
                .splice(0..0, std::iter::repeat_with(Leaf::new).take(front));
            self.leaf_base = leaf;
            return 0;
        }
        let index = usize::try_from(leaf - self.leaf_base).expect(SPAN);
        let len = self.leaves.len();
        if index >= len {
            let end = index + 1;
            if end > self.leaves.capacity() {
                let target = end.max(self.leaves.capacity() * 2);
                self.leaves.reserve_exact(target - len);
            }
            self.leaves.resize_with(end, Leaf::new);
        }
        index
    }

    /// Seal the page at `addr`, which stopped receiving appends.
    fn seal(&mut self, addr: Address) {
        let Some(page) = self.page_mut(addr) else {
            return;
        };
        let before = page.payload_bytes();
        page.seal();
        let after = page.payload_bytes();
        self.allocated = self.allocated + after - before;
    }

    /// Add the row of a nonzero ID that has none. Return false, and leave
    /// the rows as they were, for ID 0 or an ID that already has a row.
    ///
    /// IDs are expected in roughly increasing order: the page of the highest
    /// ID so far grows by appends, and an earlier page is sealed when a later
    /// one starts. Inserting into an earlier page is correct, only slower.
    pub fn insert(&mut self, id: u64, value: T) -> bool {
        self.generation += 1;
        let Some(addr) = Address::new(id) else {
            return false;
        };
        if self.contains_at(addr) {
            return false;
        }
        match self.tail {
            Some(tail) if addr.page_key() > tail.page_key() => {
                self.seal(tail);
                self.tail = Some(addr);
            }
            Some(_) => {}
            None => self.tail = Some(addr),
        }
        let index = self.ensure_leaf(addr.leaf);
        let leaf = self
            .leaves
            .get_mut(index)
            .expect("ensure_leaf covers the leaf");
        let descriptors_before = leaf.bytes();
        leaf.cover(addr.page);
        let page = leaf.slot_mut(addr.page).expect("cover covers the page");
        let fresh = page.is_empty();
        let rows_before = page.payload_bytes();
        let inserted = page.insert(addr.offset, value);
        debug_assert!(inserted, "the ID was checked to be absent");
        let rows_after = page.payload_bytes();
        if fresh {
            leaf.count += 1;
        }
        let descriptors_after = leaf.bytes();
        self.allocated =
            self.allocated + descriptors_after + rows_after - descriptors_before - rows_before;
        self.records += 1;
        true
    }

    /// Remove and return the row of `id`, or return `None` if it has none.
    /// Frees a page that empties, and gives back a leaf's descriptors and the
    /// leaf array's ends as they empty.
    pub fn remove(&mut self, id: u64) -> Option<T> {
        self.generation += 1;
        let addr = Address::new(id)?;
        let tail = self
            .tail
            .is_some_and(|tail| tail.page_key() == addr.page_key());
        let index = self.index(addr.leaf)?;
        let page = self.leaves.get_mut(index)?.slot_mut(addr.page)?;
        let before = page.payload_bytes();
        let value = page.remove(addr.offset, tail)?;
        self.records -= 1;
        if page.is_empty() {
            *page = Page::new();
            self.allocated -= before;
            self.release_page(index);
        } else {
            self.allocated = self.allocated + page.payload_bytes() - before;
        }
        Some(value)
    }

    /// Account for a page of the leaf at `index` that just emptied: free the
    /// leaf's descriptors if it was its last, or trim them, then drop the
    /// empty entries at both ends of the leaf array.
    fn release_page(&mut self, index: usize) {
        let leaf = self
            .leaves
            .get_mut(index)
            .expect("the emptied page's leaf is in the array");
        let before = leaf.bytes();
        leaf.count -= 1;
        if leaf.count == 0 {
            *leaf = Leaf::new();
        } else {
            leaf.trim();
        }
        self.allocated = self.allocated + leaf.bytes() - before;

        let lead = self
            .leaves
            .iter()
            .take_while(|leaf| leaf.count == 0)
            .count();
        self.leaves.drain(..lead);
        self.leaf_base += lead as u64;
        let trail = self
            .leaves
            .iter()
            .rev()
            .take_while(|leaf| leaf.count == 0)
            .count();
        self.leaves.truncate(self.leaves.len() - trail);
        if self.leaves.len() * 4 <= self.leaves.capacity() {
            self.leaves.shrink_to(self.leaves.len() * 2);
        }
    }

    /// Requested allocation bytes, the store itself included, without
    /// allocator rounding.
    pub const fn bytes(&self) -> usize {
        size_of::<Self>() + self.allocated + self.leaves.capacity() * size_of::<Leaf<T>>()
    }

    /// Number of live rows.
    pub const fn len(&self) -> usize {
        self.records
    }

    /// Whether the store has no live rows.
    pub const fn is_empty(&self) -> bool {
        self.records == 0
    }

    /// Apply `f` to every live row.
    pub fn visit(&mut self, mut f: impl FnMut(&mut T)) {
        self.generation += 1;
        for page in self
            .leaves
            .iter_mut()
            .flat_map(|leaf| leaf.pages.iter_mut())
        {
            page.visit(&mut f);
        }
    }

    /// Count the leaves, pages, rows and bytes by walking every page.
    pub fn stats(&self) -> Stats {
        let mut stats = Stats {
            span_leaves: self.leaves.len(),
            bytes: size_of::<Self>() + self.leaves.capacity() * size_of::<Leaf<T>>(),
            ..Stats::default()
        };
        for leaf in &self.leaves {
            stats.leaves += usize::from(leaf.count > 0);
            stats.bytes += leaf.bytes();
            for page in leaf.pages.iter().filter(|page| !page.is_empty()) {
                stats.pages += 1;
                stats.direct_pages += usize::from(page.direct());
                stats.full_pages += usize::from(page.len() == PAGE_IDS);
                stats.records += page.len();
                stats.payload_bytes += page.payload_bytes();
            }
        }
        stats.bytes += stats.payload_bytes;
        stats
    }

    /// Whether the ID at `addr` has a row.
    #[inline]
    fn contains_at(&self, addr: Address) -> bool {
        self.leaf(addr.leaf)
            .and_then(|leaf| leaf.slot(addr.page))
            .is_some_and(|page| page.contains(addr.offset))
    }

    /// Whether `id` has a row, without reading the row.
    #[inline]
    pub fn contains(&self, id: u64) -> bool {
        Address::new(id).is_some_and(|addr| self.contains_at(addr))
    }

    /// The row of `id`, if it has one.
    #[inline]
    pub fn get(&self, id: u64) -> Option<&T> {
        let addr = Address::new(id)?;
        self.leaf(addr.leaf)?.slot(addr.page)?.get(addr.offset)
    }

    /// The row of `id`, if it has one, for an exclusive update.
    pub fn get_mut(&mut self, id: u64) -> Option<&mut T> {
        self.generation += 1;
        let addr = Address::new(id)?;
        self.page_mut(addr)?.get_mut(addr.offset)
    }

    /// The nonempty page that covers `id`, whether or not `id` itself has a
    /// row.
    #[inline]
    pub fn page(&self, id: u64) -> Option<&Page<T>> {
        let addr = Address::new(id)?;
        let page = self.leaf(addr.leaf)?.slot(addr.page)?;
        (!page.is_empty()).then_some(page)
    }

    /// The rows' allocation of the nonempty page that covers `id`, whether or
    /// not `id` itself has a row.
    pub fn page_info(&self, id: u64) -> Option<PageInfo<T>> {
        let page = self.page(id)?;
        Some(PageInfo {
            records: page.len(),
            capacity: page.capacity(),
            rows: page.rows_ptr(),
        })
    }
}
