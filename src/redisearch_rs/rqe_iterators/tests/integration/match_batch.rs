/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{collections::BTreeSet, io::ErrorKind};

use proptest::prelude::*;
use rqe_core::DocId;
use rqe_iterators::{
    BatchEnd, BatchReader, MatchBatch, RQEIterator, RQEIteratorError, SkipToOutcome,
    TypeErasedRQEIterator,
    id_list::{IdListSorted, IdListUnsorted},
};
use rqe_iterators_test_utils::{MockContext, ResumeOutcomeExt, revalidate_via_resume};

use crate::utils::{Mock, MockIteratorError, MockVec, blocked::Blocked, drain_doc_ids};

#[test]
fn empty_storage_cannot_start_a_read() {
    assert!(MatchBatch::new(&mut []).is_none());
}

/// Compare each full batch and the final prefix with the ordinary read stream.
fn check_batches<'index>(mut it: impl RQEIterator<'index>, ids: &[DocId], capacity: usize) {
    let scalar = drain_doc_ids(&mut it);
    assert_eq!(scalar, ids);
    it.rewind();

    let mut storage = vec![0; capacity];
    let mut batch = MatchBatch::new(&mut storage).unwrap();
    assert!(batch.ids().is_empty());
    let mut chunks = scalar.chunks_exact(capacity);
    for expected in chunks.by_ref() {
        assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
        assert_eq!(batch.ids(), expected);
        let last = *expected.last().unwrap();
        assert_eq!(it.last_doc_id(), last);
        assert_eq!(it.current().unwrap().doc_id, last);
        assert!(!it.at_eof());
    }
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::Eof));
    assert_eq!(batch.ids(), chunks.remainder());
    assert_eq!(it.last_doc_id(), ids.last().copied().unwrap_or_default());
    assert!(it.at_eof());
    assert!(it.current().is_none());

    assert!(matches!(it.read_batch(&mut batch), BatchEnd::Eof));
    assert!(batch.ids().is_empty());
    assert!(it.read().unwrap().is_none());
}

proptest! {
    #[test]
    fn changing_capacity_preserves_order_and_multiplicity(
        mut ids in prop::collection::vec(1u64..=64, 0..80),
        capacity in 1usize..=32,
    ) {
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        check_batches(MockVec::new(sorted.clone()), &sorted, capacity);

        // ID lists require unique IDs in both orders.
        sorted.dedup();
        check_batches(IdListSorted::new(sorted.clone()), &sorted, capacity);
        let mut seen = BTreeSet::new();
        ids.retain(|id| seen.insert(*id));
        check_batches(IdListUnsorted::new(ids.clone()), &ids, capacity);
    }
}

#[test]
fn single_slot_shares_position_with_seeks_scalar_reads_and_resume() {
    let ctx = MockContext::new(0, 0);
    let mut it = TypeErasedRQEIterator::boxed(IdListSorted::new(vec![4, 8, 12, 16, 20]));
    let mut storage = [0];
    let mut batch = MatchBatch::new(&mut storage).unwrap();
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [4]);

    let mut it = revalidate_via_resume(it, &ctx.spec_read())
        .unwrap()
        .expect_ok();
    assert!(matches!(it.skip_to(7), Ok(Some(SkipToOutcome::NotFound(hit))) if hit.doc_id == 8));
    assert_eq!(it.current().unwrap().doc_id, 8);
    assert_eq!(it.read().unwrap().unwrap().doc_id, 12);
    assert!(matches!(it.skip_to(16), Ok(Some(SkipToOutcome::Found(_)))));
    it.current().unwrap().weight = 2.0;
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [20]);
    assert_eq!(it.current().unwrap().doc_id, 20);
    assert_eq!(it.current().unwrap().weight, 2.0);
    assert!(!it.at_eof());

    assert!(matches!(it.read_batch(&mut batch), BatchEnd::Eof));
    let mut it = revalidate_via_resume(it, &ctx.spec_read())
        .unwrap()
        .expect_ok();
    it.rewind();
    assert_eq!(it.last_doc_id(), 0);
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [4]);
    assert_eq!(it.read().unwrap().unwrap().doc_id, 8);
}

#[test]
fn type_erasure_forwards_short_nonterminal_reads() {
    let leaf = Blocked::single([1, 2], 1.0);
    let log = leaf.log();
    let mut it: TypeErasedRQEIterator<'static> = TypeErasedRQEIterator::boxed(leaf);
    let mut storage = [0; 2];
    let mut batch = MatchBatch::new(&mut storage).unwrap();
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [1]);
    assert!(matches!(
        it.0.as_mut().read_batch(&mut batch),
        BatchEnd::More
    ));
    assert_eq!(batch.ids(), [2]);
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::Eof));
    assert!(batch.ids().is_empty());
    assert_eq!(log.borrow().reads, 0);
}

#[test]
fn io_error_preserves_the_new_prefix_and_original_cause() {
    let mut it = Mock::new([2, 5, 7]);
    let mut data = it.data();
    data.set_error_at_done(Some(MockIteratorError::IoError(ErrorKind::InvalidData)));
    let mut storage = [0; 2];
    let mut batch = MatchBatch::new(&mut storage).unwrap();
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [2, 5]);
    assert!(matches!(
        it.read_batch(&mut batch),
        BatchEnd::Failed(RQEIteratorError::IoError(err)) if err.kind() == ErrorKind::InvalidData
    ));
    assert_eq!(batch.ids(), [7]);
    assert_eq!(data.read_count(), 4);
    assert_eq!(it.last_doc_id(), 7);
    assert!(!it.at_eof());
}

#[test]
fn filling_the_last_slot_defers_a_stop_until_the_next_read() {
    let mut it = Mock::new([4]);
    let mut data = it.data();
    data.set_error_at_done(Some(MockIteratorError::TimeoutError(None)));
    let mut storage = [0];
    let mut batch = MatchBatch::new(&mut storage).unwrap();
    assert!(matches!(it.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.ids(), [4]);
    assert_eq!(data.read_count(), 1);
    assert!(matches!(
        it.read_batch(&mut batch),
        BatchEnd::Failed(RQEIteratorError::Stopped)
    ));
    assert!(batch.ids().is_empty());
    assert_eq!(data.read_count(), 2);
    assert_eq!(it.current().unwrap().doc_id, 4);
}
