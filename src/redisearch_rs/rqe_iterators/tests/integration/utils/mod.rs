/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#![expect(dead_code, reason = "helpers shared by separate test binaries")]
#![allow(
    unused_imports,
    reason = "each test binary uses a different subset of these fixture re-exports"
)]

redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

pub(crate) mod blocked;
mod mock_enterprise_iterators;
mod mock_iterator;
mod wildcard_helper;
pub(crate) use mock_enterprise_iterators::{MOCK_DISK_WILDCARD_TOP_ID, init_enterprise_iterators};
pub(crate) use mock_iterator::{
    Mock, MockData, MockIteratorError, MockResumeResult, MockVec, ResumeFault,
};
pub(crate) use wildcard_helper::WildcardHelper;

use index_result::RSIndexResult;
use rqe_iterators::{
    IteratorType, RQEIterator, RQEIteratorError, SkipToOutcome, TypeErasedRQEIterator,
};

/// A mock iterator that produces results with a specific [`FieldMask`](inverted_index::FieldMask).
///
/// Each [`read`](RQEIterator::read) yields the next doc_id from the
/// pre-configured list with the fixed `mask` written into
/// `RSIndexResult::field_mask`.
///
/// `#[repr(C)]` so the layout matches [`FieldMaskMockSuspended`] for the
/// `suspend`/`resume` pointer relabel.
#[repr(C)]
pub(crate) struct FieldMaskMock<'index> {
    doc_ids: Vec<u64>,
    /// Index of the next document to serve, [`past_end_cursor`] once we ran past
    /// the last one.
    next: usize,
    result: RSIndexResult<'index>,
    mask: inverted_index::FieldMask,
}

impl FieldMaskMock<'_> {
    pub(crate) fn new(doc_ids: Vec<u64>, mask: inverted_index::FieldMask) -> Self {
        Self {
            doc_ids,
            next: 0,
            result: RSIndexResult::build_virt().build(),
            mask,
        }
    }
}

impl<'index> RQEIterator<'index> for FieldMaskMock<'index> {
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.next == past_end_cursor(self.doc_ids.len()) {
            return None;
        }
        Some(&mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.next >= self.doc_ids.len() {
            self.next = past_end_cursor(self.doc_ids.len());
            return Ok(None);
        }
        self.result.doc_id = self.doc_ids[self.next];
        self.result.field_mask = self.mask;
        self.next += 1;
        Ok(Some(&mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: u64,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        while self.next < self.doc_ids.len() && self.doc_ids[self.next] < doc_id {
            self.next += 1;
        }
        if self.next >= self.doc_ids.len() {
            self.next = past_end_cursor(self.doc_ids.len());
            return Ok(None);
        }
        self.result.doc_id = self.doc_ids[self.next];
        self.result.field_mask = self.mask;
        self.next += 1;
        if self.result.doc_id == doc_id {
            Ok(Some(SkipToOutcome::Found(&mut self.result)))
        } else {
            Ok(Some(SkipToOutcome::NotFound(&mut self.result)))
        }
    }

    fn rewind(&mut self) {
        self.result.doc_id = 0;
        self.next = 0;
    }

    fn num_estimated(&self) -> usize {
        self.doc_ids.len()
    }

    fn last_doc_id(&self) -> u64 {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.next == past_end_cursor(self.doc_ids.len())
    }

    fn type_(&self) -> IteratorType {
        IteratorType::Empty
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }
}

/// Suspended counterpart of [`FieldMaskMock`].
///
/// Layout-identical to [`FieldMaskMock`]. It keeps the active form's lifetime
/// as `'query`, so resuming only shortens it and never extends a borrow a
/// caller may have stored in `result`.
#[repr(C)]
pub(crate) struct FieldMaskMockSuspended<'query> {
    doc_ids: Vec<u64>,
    next: usize,
    result: RSIndexResult<'query>,
    mask: inverted_index::FieldMask,
}

// Compile-time proof that `FieldMaskMock` and `FieldMaskMockSuspended` are
// layout-identical.
const _: () = {
    use std::mem::offset_of;

    type A<'a> = FieldMaskMock<'a>;
    type S<'a> = FieldMaskMockSuspended<'a>;

    assert!(offset_of!(A, doc_ids) == offset_of!(S, doc_ids));
    assert!(offset_of!(A, next) == offset_of!(S, next));
    assert!(offset_of!(A, result) == offset_of!(S, result));
    assert!(offset_of!(A, mask) == offset_of!(S, mask));

    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'index> rqe_iterators::RQEIteratorBoxed<'index> for FieldMaskMock<'index> {
    type Suspended = FieldMaskMockSuspended<'index>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `FieldMaskMock<'index>` and `FieldMaskMockSuspended<'index>`
        // have identical layout (proven above) and the same lifetime, and
        // `Box::from_raw` reuses the same heap allocation.
        unsafe { Box::from_raw(raw as *mut FieldMaskMockSuspended<'index>) }
    }
}

impl<'query> rqe_iterators::RQESuspendedIterator<'query> for FieldMaskMockSuspended<'query> {
    type Resumed<'a>
        = FieldMaskMock<'a>
    where
        'query: 'a;

    fn resume<'a>(
        self: Box<Self>,
        _guard: &index_spec::IndexSpecReadGuard<'a>,
    ) -> Result<rqe_iterators::ResumeOutcome<Box<FieldMaskMock<'a>>>, RQEIteratorError>
    where
        'query: 'a,
    {
        let raw = Box::into_raw(self);
        // SAFETY: layout-identical (see the proof above), and `'query: 'a`
        // only shortens the lifetime of `result`.
        let active = unsafe { Box::from_raw(raw as *mut FieldMaskMock<'a>) };
        Ok(rqe_iterators::ResumeOutcome::Ok(active))
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.doc_ids.len()
    }
}

use rqe_core::DocId;
use std::collections::BTreeSet;

/// The cursor value the mock iterators in these tests use to record that a
/// `read`/`skip_to` ran past their last document, given the number of documents
/// they hold.
///
/// A cursor equal to `len` cannot express it: that is also the state while still
/// sitting on the last document, and [`RQEIterator::current`] has to tell the two
/// apart (it is `Some` on the last document, `None` past it).
pub(crate) fn past_end_cursor(len: usize) -> usize {
    len + 1
}

/// Drain all documents from an iterator and return their doc_ids.
pub(crate) fn drain_doc_ids<'index, I: RQEIterator<'index>>(it: &mut I) -> Vec<DocId> {
    let mut docs = Vec::new();
    while let Some(r) = it.read().unwrap() {
        docs.push(r.doc_id);
    }
    docs
}

/// Create `n` type-erased [`Mock`] children, the `i`-th (1-based) holding the
/// single document `i`.
pub(crate) fn erased_single_doc_children(n: DocId) -> Vec<TypeErasedRQEIterator<'static>> {
    (1..=n)
        .map(|doc_id| {
            let child: Mock<'_, 1> = Mock::new([doc_id]);
            TypeErasedRQEIterator::boxed(child)
        })
        .collect()
}

/// Create a single [`Mock`] child and return it as a [`TypeErasedRQEIterator`]
/// together with a handle to its [`MockData`].
pub(crate) fn create_mock_1<const N: usize>(
    doc_ids: [DocId; N],
) -> (TypeErasedRQEIterator<'static>, MockData) {
    let mock = Mock::new(doc_ids);
    let data = mock.data();
    (TypeErasedRQEIterator::boxed(mock), data)
}

/// Create two [`Mock`] children and return them as a `Vec` of
/// [`TypeErasedRQEIterator`]s together with a two-element array of
/// [`MockData`] handles.
pub(crate) fn create_mock_2<const A: usize, const B: usize>(
    a: [DocId; A],
    b: [DocId; B],
) -> (Vec<TypeErasedRQEIterator<'static>>, [MockData; 2]) {
    let m1 = Mock::new(a);
    let m2 = Mock::new(b);
    let data = [m1.data(), m2.data()];
    let children: Vec<TypeErasedRQEIterator<'static>> = vec![
        TypeErasedRQEIterator::boxed(m1),
        TypeErasedRQEIterator::boxed(m2),
    ];
    (children, data)
}

/// Create three [`Mock`] children and return them as a `Vec` of
/// [`TypeErasedRQEIterator`]s together with a three-element array of
/// [`MockData`] handles.
pub(crate) fn create_mock_3<const A: usize, const B: usize, const C: usize>(
    a: [DocId; A],
    b: [DocId; B],
    c: [DocId; C],
) -> (Vec<TypeErasedRQEIterator<'static>>, [MockData; 3]) {
    let m1 = Mock::new(a);
    let m2 = Mock::new(b);
    let m3 = Mock::new(c);
    let data = [m1.data(), m2.data(), m3.data()];
    let children: Vec<TypeErasedRQEIterator<'static>> = vec![
        TypeErasedRQEIterator::boxed(m1),
        TypeErasedRQEIterator::boxed(m2),
        TypeErasedRQEIterator::boxed(m3),
    ];
    (children, data)
}

/// Create `num_children` [`MockVec`] children whose document-id lists are
/// produced by multiplying each element in `base_result_set` by the child
/// index (1-based).  Returns the children and the sorted, deduplicated
/// expected output.
pub(crate) fn create_union_children(
    num_children: usize,
    base_result_set: &[u64],
) -> (Vec<TypeErasedRQEIterator<'static>>, Vec<DocId>) {
    // Keep a sparse tail and overlapping multiples, without quadratic rewind/seek
    // work over long lists under interpretation. The child-count cases stay intact.
    #[cfg(miri)]
    let base_result_set = &base_result_set
        .iter()
        .enumerate()
        .filter(|&(i, _)| i < 3 || i + 1 == base_result_set.len())
        .map(|(_, &id)| id)
        .collect::<Vec<_>>();
    let mut expected = BTreeSet::new();
    let children: Vec<TypeErasedRQEIterator<'static>> = (1..=num_children)
        .map(|i| {
            let doc_ids: Vec<DocId> = base_result_set.iter().map(|&x| x * i as u64).collect();
            expected.extend(doc_ids.iter().copied());
            MockVec::new_boxed(doc_ids)
        })
        .collect();
    (children, expected.into_iter().collect())
}

impl rqe_iterators::profile_print::ProfilePrint for FieldMaskMock<'_> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", c"FIELD MASK MOCK");
    }
}

impl rqe_iterators::profile_print::ProfilePrint for FieldMaskMockSuspended<'_> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", c"FIELD MASK MOCK");
    }
}
