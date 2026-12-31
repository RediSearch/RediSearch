/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A forward-only [`BatchReader`] over an evaluated [full flat union](crate::UnionFullFlat).
//! Bind once under the spec read lock. The loan pins the tree while ordinary reads,
//! suspension and rewinding remain unavailable.

use std::{io, ptr::NonNull};

use index_spec::IndexSpecReadGuard;
use inverted_index::{FullWindowReader, WINDOW_SIZE, WINDOW_WORDS};
use rqe_core::DocId;

use crate::{BatchEnd, BatchReader, RQEIterator, RQEIteratorError};

/// Upper bound on scratch space, independent of the configured union heap threshold.
pub const MAX_TERMS: usize = 20;

/// One branch of the evaluated union. Repeated terms keep separate slots.
struct Leaf<'tree> {
    /// The active reader's view of its postings and field predicate.
    reader: FullWindowReader<'tree>,
    /// The weight component already computed on the query term.
    bm25_idf: f64,
}

/// Which iterator lifetimes the caller can establish.
enum Traversal {
    /// Only the lifetimes expressed in the Rust tree can support a loan.
    Native,
    /// The caller of [`TextDrain::bind_raw`] vouches for every C header and its backing data.
    PinnedTree,
}

// Keep the request type unnameable outside this crate. Only the implementations
// here can forward it, and each follows its own evaluated children. Otherwise
// an external iterator could redirect a pinned request to an unrelated C handle.
mod sealed {
    /// Opaque request for [`crate::RQEIterator::project_batch`].
    pub struct BatchRequest<'tree> {
        /// The authority granted at the root applies only to that tree.
        pub(super) traversal: super::Traversal,
        /// [`None`] requests the root. Once a flat union accepts it, only individual
        /// terms can be appended, so nested unions cannot flatten themselves.
        pub(super) leaves: Option<Vec<super::Leaf<'tree>>>,
    }
}

pub(crate) use sealed::BatchRequest;

impl<'tree> BatchRequest<'tree> {
    /// Check all children in the union's actual scan order before reading any.
    pub(crate) fn flat_union<'index, I: RQEIterator<'index> + 'tree>(
        &mut self,
        mut children: impl ExactSizeIterator<Item = &'tree I>,
    ) -> bool {
        let count = children.len();
        if self.leaves.is_some() || !(2..=MAX_TERMS).contains(&count) {
            return false;
        }
        self.leaves = Some(Vec::with_capacity(count));
        children.all(|child| child.project_batch(self))
    }

    /// Record a leaf only below a supported union.
    pub(crate) fn term(&mut self, reader: FullWindowReader<'tree>, bm25_idf: f64) -> bool {
        let Some(leaves) = &mut self.leaves else {
            return false;
        };
        // The ordinary flat union reserves this minimum for exhaustion.
        if reader.last_block_doc_id() == Some(DocId::MAX) {
            return false;
        }
        leaves.push(Leaf { reader, bm25_idf });
        true
    }

    /// Only the raw binding can vouch for wrappers whose Rust handle erases
    /// the postings' lifetime and allows changing the callbacks.
    pub(crate) const fn accepts_c_wrappers(&self) -> bool {
        matches!(self.traversal, Traversal::PinnedTree)
    }

    /// Dispatch using the callback belonging to the concrete wrapper.
    ///
    /// # Safety
    ///
    /// 1. `root` is the root or a child of the tree supplied to [`TextDrain::bind_raw`].
    ///    Its pointer covers the complete wrapper when a hook is present. The
    ///    header and index data meet that method's requirements for `'tree`.
    pub(crate) unsafe fn project_raw(&mut self, root: NonNull<ffi::QueryIterator>) -> bool {
        self.debug_assert_pinned_header(root);
        // SAFETY: 1. The caller pinned every initialized, aligned header in this tree.
        let header = unsafe { root.as_ref() };
        let Some(project) = header.ProjectBatch else {
            return false;
        };
        let request = NonNull::from(self).cast::<ffi::QueryBatchRequest>();
        // SAFETY: 1. Pass the original pointer with the pinned wrapper's full
        // provenance (1). The reference used to read the hook covers only the header.
        // 2. The opaque request comes from our exclusive borrow for this call.
        // 3. This node belongs to the same pinned tree (1).
        unsafe { project(root.as_ptr(), request.as_ptr()) }
    }

    /// Check the parts of [`Self::project_raw`]'s header contract visible here.
    #[track_caller]
    fn debug_assert_pinned_header(&self, root: NonNull<ffi::QueryIterator>) {
        debug_assert!(self.accepts_c_wrappers());
        debug_assert!(root.as_ptr().is_aligned());
    }
}

/// A synchronous loan of the leaves. Decoding and lookahead belong to this
/// drain alone. Once reading begins, finish it or stop the request. The
/// borrowed scalar tree stays at its original position throughout.
pub struct TextDrain<'tree> {
    /// Reader state in stable leaf order.
    leaves: Vec<Leaf<'tree>>,
    /// Slots still in the union, in the order its scalar scan would visit them.
    active: Vec<u8>,
    /// Check the request limits even while skipping filtered postings.
    should_stop: &'tree mut dyn FnMut() -> bool,
}

impl<'tree> TextDrain<'tree> {
    /// Borrow a native Rust tree under its read guard, or decline before reading.
    /// Any [`CRQEIterator`](crate::c2rust::CRQEIterator) in the tree requires
    /// [`Self::bind_raw`] because its backing data has no Rust lifetime.
    pub fn bind<'index>(
        root: &'tree impl RQEIterator<'index>,
        _guard: &'tree IndexSpecReadGuard<'_>,
        should_stop: &'tree mut dyn FnMut() -> bool,
    ) -> Option<Self> {
        Self::bind_with(Traversal::Native, should_stop, |request| {
            root.project_batch(request)
        })
    }

    /// Borrow an evaluated C iterator without taking ownership of its header.
    /// A suspended wrapper declines the probe without dereferencing index data.
    ///
    /// Projection bypasses `Read`. Wrappers that override `Read` or otherwise
    /// change result semantics must clear `ProjectBatch`. Other callbacks unused
    /// by the projection may be replaced before binding.
    ///
    /// # Safety
    ///
    /// 1. `root` and all C descendants point to [valid], aligned, initialized
    ///    [`ffi::QueryIterator`] headers. Every projection callback is either
    ///    null or the one installed for that exact wrapper by
    ///    [`RQEIteratorWrapper`](crate::interop::RQEIteratorWrapper). Each
    ///    pointer with a callback must have provenance over that entire
    ///    allocation. Use the original owning pointer, such as
    ///    [`CRQEIterator::as_raw`](crate::c2rust::CRQEIterator::as_raw).
    ///    Reborrowing a header reference would cover only the header.
    /// 2. The caller must hold the original spec read lock throughout `'tree`,
    ///    the lifetime of the `should_stop` borrow. The whole tree, its callbacks
    ///    and the postings and context data borrowed from every leaf must stay
    ///    [valid], shared and unchanged for that lifetime, including during
    ///    callbacks. A suspended wrapper may be probed only before the original
    ///    lock is released. No read, suspension, unlock or destruction can
    ///    intervene during the loan.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn bind_raw(
        root: NonNull<ffi::QueryIterator>,
        should_stop: &'tree mut dyn FnMut() -> bool,
    ) -> Option<Self> {
        Self::bind_with(Traversal::PinnedTree, should_stop, |request| {
            // SAFETY: 1. This is the root of the tree pinned by preconditions 1–2.
            unsafe { request.project_raw(root) }
        })
    }

    /// Seal the projection only after the root and every leaf have accepted.
    fn bind_with(
        traversal: Traversal,
        should_stop: &'tree mut dyn FnMut() -> bool,
        project: impl FnOnce(&mut BatchRequest<'tree>) -> bool,
    ) -> Option<Self> {
        let mut request = BatchRequest {
            traversal,
            leaves: None,
        };
        if !project(&mut request) {
            return None;
        }
        let leaves = request.leaves?;
        let count = u8::try_from(leaves.len()).expect("the flat union bounds its leaf count");
        Some(Self {
            leaves,
            active: (0..count).collect(),
            should_stop,
        })
    }

    /// Inspect the stored term statistics in stable slot order before committing to a drain.
    pub fn bm25_idfs(&self) -> impl ExactSizeIterator<Item = f64> + '_ {
        self.leaves.iter().map(|leaf| leaf.bm25_idf)
    }

    /// The first accepted posting selects the window. A field predicate can
    /// remove a whole term, in which case the scalar union swaps it out before
    /// building the first aggregate.
    fn next_start(&mut self) -> io::Result<Option<DocId>> {
        let mut start = None;
        let mut pos = 0;
        while pos < self.active.len() {
            let leaf = &mut self.leaves[usize::from(self.active[pos])];
            if let Some(next) = leaf.reader.next_window_start(self.should_stop)? {
                start = Some(start.map_or(next, |id: DocId| id.min(next)));
                pos += 1;
            } else {
                self.active.swap_remove(pos);
            }
        }
        Ok(start)
    }

    /// Publish only complete windows. A partial mask lacks other branches
    /// that may contribute to the same documents.
    fn fill(&mut self, batch: &mut TextBatch) -> io::Result<()> {
        // A sparse window can consist entirely of lookahead postings, with
        // no further physical reads to trigger the readers' own checks.
        if !self.active.is_empty() && (self.should_stop)() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let Some(start) = self.next_start()? else {
            return Ok(());
        };
        batch.mask.fill(0);
        batch.terms.resize_with(self.leaves.len(), TextTerm::empty);
        for (leaf, term) in self.leaves.iter_mut().zip(&mut batch.terms) {
            term.bm25_idf = leaf.bm25_idf;
            term.last =
                leaf.reader
                    .read_window(start, &mut term.mask, &mut term.freq, self.should_stop)?;
            for (word, bits) in batch.mask.iter_mut().zip(&term.mask) {
                *word |= bits;
            }
        }
        batch.record_orders(start, &mut self.active);
        batch.start = Some(start);
        Ok(())
    }
}

impl BatchReader<TextBatch> for TextDrain<'_> {
    fn read_batch(&mut self, output: &mut TextBatch) -> BatchEnd {
        output.start = None;
        match self.fill(output) {
            Ok(()) if self.active.is_empty() => BatchEnd::Eof,
            Ok(()) => BatchEnd::More,
            Err(error) => {
                self.active.clear();
                BatchEnd::Failed(if error.kind() == io::ErrorKind::Interrupted {
                    RQEIteratorError::Stopped
                } else {
                    RQEIteratorError::IoError(error)
                })
            }
        }
    }
}

/// Reusable storage for one window. The term arrays are allocated on the heap
/// on the first nonempty read. Only masks need clearing between windows.
#[derive(Default)]
pub struct TextBatch {
    /// Published only when every leaf has finished the window.
    start: Option<DocId>,
    /// The union of all term masks.
    mask: [u64; WINDOW_WORDS],
    /// One slot per leaf, including those exhausted in earlier windows.
    terms: Vec<TextTerm>,
    /// Successive scalar scan orders within the window.
    orders: Vec<ContributorOrder>,
}

impl TextBatch {
    /// Borrow the most recent complete window, including a final one returned
    /// with [`BatchEnd::Eof`].
    pub fn window(&self) -> Option<TextWindow<'_>> {
        Some(TextWindow {
            start: self.start?,
            mask: &self.mask,
            terms: &self.terms,
            orders: &self.orders,
        })
    }

    /// Apply retirements after each distinct final ID, even if the consumer
    /// will skip that ID. The incoming tail can itself end on the same ID, so
    /// inspect the replaced slot again before advancing the scan.
    fn record_orders(&mut self, start: DocId, active: &mut Vec<u8>) {
        self.orders.clear();
        self.orders.reserve(active.len());
        let end = start.saturating_add(WINDOW_SIZE as DocId - 1);
        while !active.is_empty() {
            let next = active
                .iter()
                .filter_map(|&slot| self.terms[usize::from(slot)].last)
                .min();
            let mut slots = [0; MAX_TERMS];
            slots[..active.len()].copy_from_slice(active);
            self.orders.push(ContributorOrder {
                through: next.unwrap_or(end),
                slots,
                len: active.len(),
            });
            let Some(last) = next else { break };
            let mut pos = 0;
            while pos < active.len() {
                if self.terms[usize::from(active[pos])].last == Some(last) {
                    active.swap_remove(pos);
                } else {
                    pos += 1;
                }
            }
            if last == end {
                break;
            }
        }
    }
}

/// One complete window, borrowed until the next read.
pub struct TextWindow<'batch> {
    /// Base for every set bit in this window.
    start: DocId,
    /// Union of the term masks for this base.
    mask: &'batch [u64; WINDOW_WORDS],
    /// One slot per projected leaf.
    terms: &'batch [TextTerm],
    /// Scalar scan order between successive leaf retirements.
    orders: &'batch [ContributorOrder],
}

impl<'batch> TextWindow<'batch> {
    /// One-based physical ID of the first possible match.
    pub const fn start(&self) -> DocId {
        self.start
    }

    /// Bit `i` denotes the candidate at `start + i`, before visibility checks.
    pub const fn mask(&self) -> &'batch [u64; WINDOW_WORDS] {
        self.mask
    }

    /// Contributions in the same stable order as [`TextDrain::bm25_idfs`].
    pub const fn terms(&self) -> &'batch [TextTerm] {
        self.terms
    }

    /// Use the first order whose [`ContributorOrder::through`] covers the ID.
    pub const fn orders(&self) -> &'batch [ContributorOrder] {
        self.orders
    }

    /// Flatten just the set bits in scalar read order, without expanding term data.
    pub fn ids(&self) -> impl Iterator<Item = DocId> + '_ {
        self.mask.iter().enumerate().flat_map(move |(word, &bits)| {
            let mut bits = bits;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let offset = word * u64::BITS as usize + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(self.start + offset as DocId)
            })
        })
    }
}

/// A branch's contribution to one [`TextWindow`].
pub struct TextTerm {
    /// Inverse document frequency from the bound query term.
    pub bm25_idf: f64,
    /// Authoritative membership bits, including zero-frequency postings.
    pub mask: [u64; WINDOW_WORDS],
    /// Frequencies for the set bits in [`Self::mask`]. Other entries can be stale.
    pub freq: [u32; WINDOW_SIZE],
    /// Last field-accepted ID if this leaf exhausts in this window.
    pub last: Option<DocId>,
}

impl TextTerm {
    /// Initialize a slot once on growth, leaving it reusable for later windows.
    const fn empty() -> Self {
        Self {
            bm25_idf: 0.0,
            mask: [0; WINDOW_WORDS],
            freq: [0; WINDOW_SIZE],
            last: None,
        }
    }
}

/// The active child slots up to and including a given document ID.
pub struct ContributorOrder {
    /// Inclusive last ID before the next swap-removal or the end of the window.
    pub through: DocId,
    /// Indices into [`TextWindow::terms()`] in scalar addition order.
    slots: [u8; MAX_TERMS],
    /// Length of the active prefix.
    len: usize,
}

impl ContributorOrder {
    /// Active slots. Only branches whose mask includes the document contribute.
    pub fn slots(&self) -> &[u8] {
        &self.slots[..self.len]
    }
}
