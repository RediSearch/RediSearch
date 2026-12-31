/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! An [`InvIndIterator`] reports the score bounds of its reader and reads with a threshold
//! through it.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use ffi::IndexFlags;
use index_result::RSIndexResult;
use inverted_index::{
    FilterMaskReader, IndexReader, RefreshOutcome, ResumableReader, SuspendableReader,
};
use proptest::prelude::*;
use rqe_core::{DocId, FieldMask, RS_FIELDMASK_ALL};
use rqe_iterators::{
    ExpirationChecker, NoOpChecker, RQEIterator, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome,
    inverted_index::InvIndIterator,
    score_bound::{BlockBound, MinCompetitiveScore, can_drop},
};
use rqe_iterators_test_utils::ContractChecker;

use crate::utils::{
    blocked::{Block, drain_above},
    drain_doc_ids,
};

/// What a [`BlockedReader`] did, shared with the test that built it.
#[derive(Debug, Default)]
struct ReaderLog {
    /// Every record decoded, in order.
    decoded: Vec<DocId>,
    /// Blocks passed over from their bound alone.
    blocks_skipped: usize,
}

/// A reader over [`Block`]s whose record bound is the record's exact score.
struct BlockedReader {
    blocks: Vec<Block>,
    masks: BTreeMap<DocId, FieldMask>,
    /// Whether [`next_record_with_threshold`](IndexReader::next_record_with_threshold) passes
    /// over blocks from their bound, rather than dropping record by record.
    skips_blocks: bool,
    /// [`IndexReader::max_score`]: [`f64::INFINITY`] unless set by
    /// [`with_list_bound`](Self::with_list_bound).
    list_bound: f64,
    /// `(block, index)` of the record last read.
    last: Option<(usize, usize)>,
    /// `(block, index)` of the record the next read decodes.
    next: (usize, usize),
    log: Rc<RefCell<ReaderLog>>,
    /// The blocks a GC pass rewrote, taken on the next [`reset`](IndexReader::reset); until
    /// then the reader [needs revalidation](IndexReader::needs_revalidation).
    collected: Rc<RefCell<Option<Vec<Block>>>>,
}

impl BlockedReader {
    fn new(blocks: Vec<Block>) -> Self {
        Self {
            blocks,
            masks: BTreeMap::new(),
            skips_blocks: true,
            list_bound: f64::INFINITY,
            last: None,
            next: (0, 0),
            log: Rc::default(),
            collected: Rc::default(),
        }
    }

    const fn decoding_every_record(mut self) -> Self {
        self.skips_blocks = false;
        self
    }

    const fn with_list_bound(mut self, list_bound: f64) -> Self {
        self.list_bound = list_bound;
        self
    }

    fn with_masks(mut self, masks: impl IntoIterator<Item = (DocId, FieldMask)>) -> Self {
        self.masks = masks.into_iter().collect();
        self
    }

    fn log(&self) -> Rc<RefCell<ReaderLog>> {
        Rc::clone(&self.log)
    }

    fn collected(&self) -> Rc<RefCell<Option<Vec<Block>>>> {
        Rc::clone(&self.collected)
    }

    fn block_last_doc_id(&self, block: usize) -> DocId {
        self.blocks[block]
            .docs
            .last()
            .expect("blocks are not empty")
            .0
    }

    /// Moves [`next`](Self::next) to the first block that can hold `doc_id`, without decoding.
    fn jump_to_block_of(&mut self, doc_id: DocId) {
        while self.next.0 < self.blocks.len() && self.block_last_doc_id(self.next.0) < doc_id {
            self.next = (self.next.0 + 1, 0);
        }
    }
}

impl<'index> IndexReader<'index> for BlockedReader {
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        let (block, index) = self.next;
        if block >= self.blocks.len() {
            return Ok(false);
        }
        let doc_id = self.blocks[block].docs[index].0;
        self.log.borrow_mut().decoded.push(doc_id);
        result.doc_id = doc_id;
        result.field_mask = self.masks.get(&doc_id).copied().unwrap_or(RS_FIELDMASK_ALL);
        self.last = Some((block, index));
        self.next = if index + 1 < self.blocks[block].docs.len() {
            (block, index + 1)
        } else {
            (block + 1, 0)
        };
        Ok(true)
    }

    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        self.jump_to_block_of(doc_id);
        while self.next_record(result)? {
            if result.doc_id >= doc_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn skip_to(&mut self, doc_id: DocId) -> bool {
        self.jump_to_block_of(doc_id);
        self.next.0 < self.blocks.len()
    }

    fn reset(&mut self) {
        if let Some(blocks) = self.collected.borrow_mut().take() {
            self.blocks = blocks;
        }
        self.last = None;
        self.next = (0, 0);
    }

    fn unique_docs(&self) -> u64 {
        self.blocks
            .iter()
            .map(|block| block.docs.len() as u64)
            .sum()
    }

    fn has_duplicates(&self) -> bool {
        false
    }

    fn flags(&self) -> IndexFlags {
        0
    }

    fn needs_revalidation(&self) -> bool {
        self.collected.borrow().is_some()
    }

    fn reports_score_bounds(&self) -> bool {
        true
    }

    fn current_record_max_score(&self) -> f64 {
        self.last.map_or(f64::INFINITY, |(block, index)| {
            self.blocks[block].docs[index].1
        })
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        self.last.map(|(block, _)| BlockBound {
            last_doc_id: self.block_last_doc_id(block),
            max_score: self.blocks[block].max_score,
        })
    }

    fn max_score(&self) -> f64 {
        self.list_bound
    }

    fn next_record_with_threshold(
        &mut self,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        loop {
            let (block, index) = self.next;
            if block >= self.blocks.len() {
                return Ok(false);
            }
            if self.skips_blocks
                && index == 0
                && can_drop(self.blocks[block].max_score, min_competitive_score)
            {
                self.log.borrow_mut().blocks_skipped += 1;
                self.next = (block + 1, 0);
                continue;
            }
            if !self.next_record(result)? {
                return Ok(false);
            }
            if !can_drop(self.current_record_max_score(), min_competitive_score) {
                return Ok(true);
            }
        }
    }

    fn seek_record_with_threshold(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        self.jump_to_block_of(doc_id);
        // The block holding `doc_id` is judged from its bound before any of it is decoded.
        while self.skips_blocks
            && self.next.0 < self.blocks.len()
            && can_drop(self.blocks[self.next.0].max_score, min_competitive_score)
        {
            self.log.borrow_mut().blocks_skipped += 1;
            self.next = (self.next.0 + 1, 0);
        }
        while self.next_record_with_threshold(result, min_competitive_score)? {
            if result.doc_id >= doc_id {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Implements the suspend/resume reader traits for test readers, which own their blocks and
/// so are their own suspended form. Resuming reseeks exactly when a GC pass is pending.
macro_rules! suspends_as_itself {
    ($($reader:ty),+) => {$(
        // SAFETY: `Suspended` is `Self`, so the layouts are identical.
        unsafe impl SuspendableReader for $reader {
            type Suspended = Self;
        }

        // SAFETY: `Resumed` is `Self`, so the layouts are identical.
        unsafe impl ResumableReader for $reader {
            type Resumed<'a> = Self;

            unsafe fn refresh_pointers(&mut self) -> RefreshOutcome {
                if self.needs_revalidation() {
                    RefreshOutcome::NeedsReseek
                } else {
                    RefreshOutcome::Ok
                }
            }
        }
    )+};
}

suspends_as_itself!(BlockedReader, DefaultThresholdRead, MultiValueReader);

fn iterator<R: IndexReader<'static>>(reader: R) -> InvIndIterator<'static, R, NoOpChecker> {
    InvIndIterator::new(reader, RSIndexResult::build_virt().build(), NoOpChecker)
}

fn threshold(value: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(value).expect("test thresholds are positive")
}

/// [`BlockedReader`] without its own thresholded read, so the trait's default runs.
struct DefaultThresholdRead(BlockedReader);

impl<'index> IndexReader<'index> for DefaultThresholdRead {
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        self.0.next_record(result)
    }

    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        self.0.seek_record(doc_id, result)
    }

    fn skip_to(&mut self, doc_id: DocId) -> bool {
        self.0.skip_to(doc_id)
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn unique_docs(&self) -> u64 {
        self.0.unique_docs()
    }

    fn has_duplicates(&self) -> bool {
        self.0.has_duplicates()
    }

    fn flags(&self) -> IndexFlags {
        self.0.flags()
    }

    fn needs_revalidation(&self) -> bool {
        self.0.needs_revalidation()
    }

    fn reports_score_bounds(&self) -> bool {
        self.0.reports_score_bounds()
    }

    fn current_record_max_score(&self) -> f64 {
        self.0.current_record_max_score()
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        self.0.current_block_bound()
    }
}

/// One strong document between two weak blocks.
fn weak_strong_weak() -> Vec<Block> {
    vec![
        Block::tight(&[(1, 0.1), (2, 0.2)]),
        Block::tight(&[(3, 5.0), (4, 0.5)]),
        Block::tight(&[(5, 0.3)]),
    ]
}

#[test]
fn hooks_report_the_reader_bounds() {
    let mut it = iterator(BlockedReader::new(weak_strong_weak()));
    assert!(it.reports_score_bounds());
    assert_eq!(it.current_block_bound(), None, "unread");
    assert_eq!(it.current_max_score(), f64::INFINITY, "unread");

    it.read().unwrap();
    assert_eq!(it.current_max_score(), 0.1);
    assert_eq!(
        it.current_block_bound(),
        Some(BlockBound {
            last_doc_id: 2,
            max_score: 0.2
        }),
    );

    while it.read().unwrap().is_some() {}
    assert_eq!(it.current_block_bound(), None, "exhausted");
}

#[test]
fn a_leaf_reports_its_readers_list_bound_through_a_mask() {
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    assert_eq!(iterator(reader).max_score(), 5.0);
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    assert_eq!(
        iterator(FilterMaskReader::new(0b10, reader)).max_score(),
        5.0
    );
    assert_eq!(
        iterator(BlockedReader::new(weak_strong_weak())).max_score(),
        f64::INFINITY
    );
}

#[test]
fn a_leaf_ends_without_decoding_when_its_list_bound_is_below_the_threshold() {
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    let log = reader.log();
    let mut it = iterator(reader);
    assert_eq!(drain_above(&mut it, threshold(5.5)), Vec::<DocId>::new());
    assert!(it.at_eof());
    assert!(log.borrow().decoded.is_empty());

    // A bound equal to the threshold may still be reached.
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    assert_eq!(drain_above(&mut iterator(reader), threshold(5.0)), [3]);
}

/// Composites read the hooks after every move they make on a leaf, not only after a read.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (MockContext)")]
fn hooks_follow_skip_to_and_a_resume_that_moves() {
    let mut it = iterator(BlockedReader::new(weak_strong_weak()));
    assert!(it.skip_to(4).unwrap().is_some());
    assert_eq!(it.current_max_score(), 0.5);
    assert_eq!(
        it.current_block_bound(),
        Some(BlockBound {
            last_doc_id: 4,
            max_score: 5.0
        }),
    );
    assert!(it.skip_to(6).unwrap().is_none());
    assert_eq!(it.current_block_bound(), None, "past the end");

    // GC removes the document the iterator stands on, so revalidating lands on the next one.
    let reader = BlockedReader::new(weak_strong_weak());
    let collected = reader.collected();
    let mut it = iterator(reader);
    assert!(it.skip_to(3).unwrap().is_some());
    *collected.borrow_mut() = Some(vec![
        Block::tight(&[(1, 0.1), (2, 0.2)]),
        Block::tight(&[(4, 0.5)]),
        Block::tight(&[(5, 0.3)]),
    ]);
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let ResumeOutcome::Moved(it) = Box::new(it)
        .suspend()
        .resume(&mock_ctx.spec_read())
        .unwrap()
    else {
        panic!("GC removed the current document, so resuming moves");
    };
    assert_eq!(it.last_doc_id(), 4);
    assert_eq!(it.current_max_score(), 0.5);
    assert_eq!(
        it.current_block_bound(),
        Some(BlockBound {
            last_doc_id: 4,
            max_score: 0.5
        }),
    );
}

#[test]
fn plain_read_yields_every_record() {
    let mut it = ContractChecker::new(iterator(BlockedReader::new(weak_strong_weak())));
    assert_eq!(drain_doc_ids(&mut it), [1, 2, 3, 4, 5]);
}

#[test]
fn thresholded_read_passes_over_blocks_below_the_threshold_without_decoding_them() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = ContractChecker::new(iterator(reader));

    assert_eq!(drain_above(&mut it, threshold(1.0)), [3]);
    let log = log.borrow();
    assert_eq!(log.decoded, [3, 4]);
    assert_eq!(log.blocks_skipped, 2);
}

#[test]
fn thresholded_read_drops_records_one_by_one_without_block_skipping() {
    let reader = BlockedReader::new(weak_strong_weak()).decoding_every_record();
    let log = reader.log();
    let mut it = ContractChecker::new(iterator(reader));

    assert_eq!(drain_above(&mut it, threshold(1.0)), [3]);
    assert_eq!(log.borrow().decoded, [1, 2, 3, 4, 5]);
}

#[test]
fn thresholded_read_drops_records_through_the_default_reader_method() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = ContractChecker::new(iterator(DefaultThresholdRead(reader)));

    assert_eq!(drain_above(&mut it, threshold(1.0)), [3]);
    assert_eq!(log.borrow().decoded, [1, 2, 3, 4, 5]);
    assert_eq!(log.borrow().blocks_skipped, 0);
}

/// The document a thresholded skip lands on, and whether it is the target.
fn skip_outcome(outcome: Option<SkipToOutcome<'_, '_>>) -> Option<(DocId, bool)> {
    outcome.map(|outcome| match outcome {
        SkipToOutcome::Found(result) => (result.doc_id, true),
        SkipToOutcome::NotFound(result) => (result.doc_id, false),
    })
}

#[test]
fn thresholded_skip_passes_over_the_target_block_below_the_threshold_without_decoding_it() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = iterator(reader);

    let outcome = it.skip_to_with_threshold(2, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((3, false)));
    let log = log.borrow();
    assert_eq!(log.decoded, [3]);
    assert_eq!(log.blocks_skipped, 1);
}

#[test]
fn thresholded_skip_lands_on_a_target_that_can_reach_the_threshold() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = iterator(reader);

    let outcome = it.skip_to_with_threshold(3, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((3, true)));
    assert_eq!(log.borrow().decoded, [3]);
    assert_eq!(it.last_doc_id(), 3);
}

#[test]
fn thresholded_skip_through_the_default_reader_method_decodes_the_target_block() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = iterator(DefaultThresholdRead(reader));

    let outcome = it.skip_to_with_threshold(2, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((3, false)));
    assert_eq!(log.borrow().decoded, [1, 2, 3]);
    assert_eq!(log.borrow().blocks_skipped, 0);
}

#[test]
fn thresholded_skip_through_an_unrestricted_mask_passes_over_the_target_block() {
    let reader = BlockedReader::new(weak_strong_weak());
    let log = reader.log();
    let mut it = iterator(FilterMaskReader::new(RS_FIELDMASK_ALL, reader));

    let outcome = it.skip_to_with_threshold(2, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((3, false)));
    let log = log.borrow();
    assert_eq!(log.decoded, [3]);
    assert_eq!(log.blocks_skipped, 1);
}

#[test]
fn thresholded_skip_through_a_mask_reads_on_past_a_rejected_competitive_record() {
    let mut blocks = weak_strong_weak();
    blocks.push(Block::tight(&[(6, 4.0)]));
    // Document 3 is the first competitive one, but outside the queried field.
    let reader = BlockedReader::new(blocks).with_masks([(3, 0b01)]);
    let log = reader.log();
    let mut it = iterator(FilterMaskReader::new(0b10, reader));

    let outcome = it.skip_to_with_threshold(2, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((6, false)));
    let log = log.borrow();
    // Reading on from 3 drops 4 by its own bound and passes over the block of 5 from its bound.
    assert_eq!(log.decoded, [3, 4, 6]);
    assert_eq!(log.blocks_skipped, 2);
}

#[test]
fn thresholded_skip_ends_without_reading_when_its_list_bound_is_below_the_threshold() {
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    let log = reader.log();
    let mut it = iterator(reader);

    assert_eq!(
        skip_outcome(it.skip_to_with_threshold(2, threshold(5.5)).unwrap()),
        None
    );
    assert!(it.at_eof());
    let log = log.borrow();
    assert!(log.decoded.is_empty());
    assert_eq!(log.blocks_skipped, 0);

    // A bound equal to the threshold may still be reached.
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    let mut it = iterator(reader);
    assert_eq!(
        skip_outcome(it.skip_to_with_threshold(2, threshold(5.0)).unwrap()),
        Some((3, false))
    );
}

#[test]
fn thresholded_skip_with_expiration_checks_ends_when_its_list_bound_is_below_the_threshold() {
    let reader = BlockedReader::new(weak_strong_weak()).with_list_bound(5.0);
    let log = reader.log();
    let mut it = InvIndIterator::new(
        reader,
        RSIndexResult::build_virt().build(),
        ExpiringDocs(vec![2]),
    );

    assert_eq!(
        skip_outcome(it.skip_to_with_threshold(2, threshold(5.5)).unwrap()),
        None
    );
    assert!(it.at_eof());
    assert!(log.borrow().decoded.is_empty());
}

#[test]
fn thresholded_skip_past_the_last_competitive_record_ends_the_iterator() {
    let mut it = iterator(BlockedReader::new(weak_strong_weak()));

    assert_eq!(
        skip_outcome(it.skip_to_with_threshold(4, threshold(1.0)).unwrap()),
        None
    );
    assert!(it.at_eof());
}

/// A multi-value index: several records per document, and no score bounds, so the trait's
/// defaults for every bound hook run.
struct MultiValueReader(BlockedReader);

impl<'index> IndexReader<'index> for MultiValueReader {
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        self.0.next_record(result)
    }

    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        self.0.seek_record(doc_id, result)
    }

    fn skip_to(&mut self, doc_id: DocId) -> bool {
        self.0.skip_to(doc_id)
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn unique_docs(&self) -> u64 {
        self.0.unique_docs()
    }

    fn has_duplicates(&self) -> bool {
        true
    }

    fn flags(&self) -> IndexFlags {
        self.0.flags()
    }

    fn needs_revalidation(&self) -> bool {
        self.0.needs_revalidation()
    }
}

#[test]
fn thresholded_read_yields_a_multi_value_document_once() {
    let reader = MultiValueReader(BlockedReader::new(vec![
        Block::tight(&[(1, 0.6), (1, 0.9), (2, 0.7)]),
        Block::tight(&[(2, 0.8), (3, 0.5)]),
    ]));
    let mut it = ContractChecker::new(iterator(reader));
    assert_eq!(drain_above(&mut it, threshold(0.5)), [1, 2, 3]);
}

/// Reports the listed documents as expired.
struct ExpiringDocs(Vec<DocId>);

impl ExpirationChecker for ExpiringDocs {
    fn has_expiration(&self) -> bool {
        true
    }

    fn is_expired(&self, result: &RSIndexResult) -> bool {
        self.0.contains(&result.doc_id)
    }
}

#[test]
fn thresholded_read_drops_an_expired_competitive_record() {
    let reader = BlockedReader::new(vec![
        Block::tight(&[(1, 0.1)]),
        Block::tight(&[(2, 5.0), (3, 6.0), (4, 0.2)]),
    ]);
    let mut it = InvIndIterator::new(
        reader,
        RSIndexResult::build_virt().build(),
        ExpiringDocs(vec![2]),
    );
    assert_eq!(drain_above(&mut it, threshold(1.0)), [3]);
}

#[test]
fn thresholded_skip_with_expiration_checks_reads_past_an_expired_target() {
    let reader = BlockedReader::new(vec![
        Block::tight(&[(1, 0.1)]),
        Block::tight(&[(2, 5.0), (3, 6.0), (4, 0.2)]),
    ]);
    let mut it = InvIndIterator::new(
        reader,
        RSIndexResult::build_virt().build(),
        ExpiringDocs(vec![2]),
    );

    let outcome = it.skip_to_with_threshold(2, threshold(1.0)).unwrap();
    assert_eq!(skip_outcome(outcome), Some((3, false)));
}

#[test]
fn thresholded_read_keeps_a_record_whose_bound_equals_the_threshold() {
    let mut it = ContractChecker::new(iterator(BlockedReader::new(weak_strong_weak())));
    assert_eq!(drain_above(&mut it, threshold(0.5)), [3, 4]);
}

#[test]
fn field_mask_reader_forwards_the_bounds_and_still_filters() {
    let reader = BlockedReader::new(vec![
        Block::tight(&[(1, 0.1)]),
        Block::tight(&[(2, 4.0), (3, 6.0), (4, 5.0)]),
    ])
    .with_masks([(2, 0b10), (3, 0b01), (4, 0b11)]);
    let log = reader.log();
    let mut it = ContractChecker::new(iterator(FilterMaskReader::new(0b10, reader)));

    assert!(it.reports_score_bounds());
    assert_eq!(drain_above(&mut it, threshold(4.5)), [4]);
    assert_eq!(log.borrow().blocks_skipped, 1);
    assert_eq!(
        it.current_block_bound(),
        None,
        "exhausted, even though the inner reader is still on its last block",
    );
}

#[test]
fn rewind_restarts_a_thresholded_read() {
    let mut it = ContractChecker::new(iterator(BlockedReader::new(weak_strong_weak())));
    assert_eq!(drain_above(&mut it, threshold(1.0)), [3]);
    it.rewind();
    assert_eq!(drain_doc_ids(&mut it), [1, 2, 3, 4, 5]);
}

/// Blocks of strictly increasing ids, with random scores and maxima at least as large.
fn arb_blocks() -> impl Strategy<Value = Vec<Block>> {
    prop::collection::vec(
        (
            prop::collection::vec((1u64..4, 0.0f64..10.0), 1..6),
            0.0f64..3.0,
        ),
        1..8,
    )
    .prop_map(|blocks| {
        let mut next_id = 0;
        blocks
            .into_iter()
            .map(|(docs, slack)| {
                let docs: Vec<_> = docs
                    .into_iter()
                    .map(|(gap, score)| {
                        next_id += gap;
                        (next_id, score)
                    })
                    .collect();
                let max = docs.iter().map(|&(_, score)| score).fold(0.0, f64::max);
                Block::loose(&docs, max + slack)
            })
            .collect()
    })
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

    /// A thresholded read returns exactly the plain-read documents that reach the threshold, with
    /// or without block skipping, and with or without a field mask in between.
    #[test]
    #[cfg_attr(miri, ignore = "too slow under Miri")]
    fn thresholded_read_keeps_exactly_the_competitive_records(
        blocks in arb_blocks(),
        threshold_value in 0.01f64..10.0,
        skips_blocks in any::<bool>(),
        masked in any::<bool>(),
    ) {
        let min = threshold(threshold_value);
        let mask_of = |id: DocId| -> FieldMask { if id.is_multiple_of(3) { 0b01 } else { 0b10 } };
        let expected: Vec<DocId> = blocks
            .iter()
            .flat_map(|block| block.docs.iter().copied())
            .filter(|&(id, score)| !can_drop(score, min) && (!masked || mask_of(id) & 0b10 != 0))
            .map(|(id, _)| id)
            .collect();

        let ids: Vec<DocId> = blocks.iter().flat_map(|block| block.docs.iter().map(|&(id, _)| id)).collect();
        let mut reader = BlockedReader::new(blocks).with_masks(ids.iter().map(|&id| (id, mask_of(id))));
        if !skips_blocks {
            reader = reader.decoding_every_record();
        }
        let got = if masked {
            drain_above(&mut ContractChecker::new(iterator(FilterMaskReader::new(0b10, reader))), min)
        } else {
            drain_above(&mut ContractChecker::new(iterator(reader)), min)
        };
        prop_assert_eq!(got, expected);
    }
}
