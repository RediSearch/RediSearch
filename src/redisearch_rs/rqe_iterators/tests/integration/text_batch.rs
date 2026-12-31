/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{cell::Cell, io::ErrorKind, ptr::NonNull};

use ffi::{
    IndexFlags_Index_StoreFieldFlags, IndexFlags_Index_StoreFreqs,
    IndexFlags_Index_StoreTermOffsets,
};
use field::FieldMaskOrIndex;
use index_result::{RSOffsetSlice, RSTermRecord};
use inverted_index::{
    FieldMaskTrackingIndex, FilterMaskReader, InvertedIndex, WINDOW_SIZE,
    freqs_only::FreqsOnly,
    full::Full,
    opaque,
    test_utils::{TestTermRecord, overwrite_block_buffer},
};
use query_term::RSQueryTerm;
use query_types::QueryNodeType;
use rqe_core::{DocId, FieldMask};
use rqe_iterators::{
    BatchEnd, BatchReader, Empty, NoOpChecker, RQEIterator, RQEIteratorError, Term,
    TermIndexReader, TypeErasedRQEIterator, UnionFullFlat, UnionFullHeap, UnionOpaque,
    UnionQuickFlat, UnionVariant, build_term_iterator,
    c2rust::CRQEIterator,
    index_load::IndexLoad,
    interop::patch_vtable,
    profile::Profile,
    score_bound::BoundComposition,
    text_batch::{MAX_TERMS, TextBatch, TextDrain, TextWindow},
    union_opaque::build_union,
};
use rqe_iterators_test_utils::{MockContext, MockExpirationChecker};

const FLAGS: ffi::IndexFlags = IndexFlags_Index_StoreFieldFlags
    | IndexFlags_Index_StoreFreqs
    | IndexFlags_Index_StoreTermOffsets;
const WIDTH: DocId = WINDOW_SIZE as DocId;

type Tree<'index> = TypeErasedRQEIterator<'index>;
/// Each document with the query slot, frequency and exact IDF bits of its contributors.
type Row = (DocId, Vec<(usize, u32, u64)>);

/// Store real compressed postings with independently controllable fields and frequencies.
fn index(rows: impl IntoIterator<Item = (DocId, FieldMask, u32)>) -> InvertedIndex<Full> {
    let mut index = InvertedIndex::new(FLAGS);
    for (id, fields, frequency) in rows {
        let record = TestTermRecord::new(id, fields, frequency, &[]);
        index.add_record(&record.record).unwrap();
    }
    index
}

/// Give repeated terms distinct query IDs so that order remains observable.
fn term<'index>(
    ctx: &'index MockContext,
    index: &'index InvertedIndex<Full>,
    fields: FieldMask,
    slot: usize,
) -> Tree<'index> {
    let reader = FilterMaskReader::new(fields, index.reader());
    // SAFETY: 1–2. The mock owns the initialized search context and spec for this borrow.
    let leaf = unsafe {
        Term::new(
            reader,
            ctx.sctx(),
            RSQueryTerm::new("word", slot as i32, 0),
            1.0,
            NoOpChecker,
        )
    };
    Tree::boxed(leaf)
}

/// Set the same aggregate weight as a unit-weight query node.
fn union<'index>(children: Vec<Tree<'index>>) -> UnionFullFlat<'index, Tree<'index>> {
    let mut root = UnionFullFlat::new(children);
    root.current().unwrap().weight = 1.0;
    root
}

/// Use the scalar union's actual aggregate as the ordering oracle.
fn scalar<'index>(root: &mut impl RQEIterator<'index>) -> Vec<Row> {
    let mut rows = Vec::new();
    while let Some(hit) = root.read().unwrap() {
        let aggregate = hit.as_aggregate().unwrap();
        let terms = (0..aggregate.len())
            .map(|slot| {
                let child = aggregate.get(slot).unwrap();
                let query = child.as_term().unwrap().query_term().unwrap();
                (query.id() as usize, child.freq, query.bm25_idf().to_bits())
            })
            .collect();
        rows.push((hit.doc_id, terms));
    }
    rows
}

/// Flatten the projection only at the consumer, applying each order through its last ID.
fn rows(window: &TextWindow<'_>) -> Vec<Row> {
    window
        .ids()
        .map(|id| {
            let offset = (id - window.start()) as usize;
            let order = window
                .orders()
                .iter()
                .find(|order| id <= order.through)
                .unwrap();
            let terms = order
                .slots()
                .iter()
                .filter_map(|&slot| {
                    let slot = usize::from(slot);
                    let term = &window.terms()[slot];
                    let bit = 1 << (offset % u64::BITS as usize);
                    (term.mask[offset / u64::BITS as usize] & bit != 0)
                        .then(|| (slot, term.freq[offset], term.bm25_idf.to_bits()))
                })
                .collect();
            (id, terms)
        })
        .collect()
}

#[test]
fn equal_last_ids_swap_out_the_incoming_tail_before_the_next_match() {
    let ctx = MockContext::new(0, 40);
    let high = DocId::MAX - 1;
    let indexes = [
        index([(4, 1, 0), (5, 2, 6)]),
        index([(7, 1, 11)]),
        index([(4, 1, 1), (7, 1, 2), (8, 1, 3), (WIDTH, 1, 4), (high, 1, 5)]),
        index([(8, 1, 2), (WIDTH, 1, 2), (high, 1, 2)]),
        index([(7, 1, 2), (WIDTH, 1, 2)]),
        index([(4, 1, 3), (high, 2, 4)]),
    ];
    let mut children: Vec<_> = indexes
        .iter()
        .enumerate()
        .map(|(slot, index)| term(&ctx, index, 1, slot))
        .collect();
    // A stored IDF distinct from the local document statistics exposes recomputation.
    let mut query = RSQueryTerm::new("word", 0, 0);
    query.set_bm25_idf(6.25);
    *children[0].current().unwrap().as_term_mut().unwrap() =
        RSTermRecord::with_term(query, RSOffsetSlice::empty());
    let mut root = Tree::boxed(union(children));
    let guard = ctx.spec_read();
    let mut keep_going = || false;
    let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
    assert_eq!(drain.bm25_idfs().next(), Some(6.25));
    let mut batch = TextBatch::default();
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::More));
    let first = batch.window().unwrap();
    assert_eq!(first.start(), 1);
    assert_eq!(first.terms()[0].last, Some(4));
    assert_eq!(first.terms()[5].last, Some(4));
    assert_eq!(first.terms()[0].freq[3], 0);
    assert_eq!(first.terms()[0].mask[0], 1 << 3);
    let orders: Vec<_> = first
        .orders()
        .iter()
        .map(|order| (order.through, order.slots()))
        .collect();
    assert_eq!(
        orders,
        [
            (4, &[0, 1, 2, 3, 4, 5][..]),
            (7, &[4, 1, 2, 3]),
            (WIDTH, &[4, 3, 2])
        ]
    );
    let mut actual = rows(&first);

    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
    let last = batch.window().unwrap();
    assert_eq!(last.start(), high - (high - 1) % WIDTH);
    assert_eq!(last.orders()[0].slots(), [2, 3]);
    assert_eq!(last.ids().collect::<Vec<_>>(), [high]);
    actual.extend(rows(&last));
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
    assert!(batch.window().is_none());
    assert_eq!(actual, scalar(&mut root));
}

#[test]
fn c_wrapped_reduction_preserves_repeated_branches_and_header_position() {
    let ctx = MockContext::new(6, 6);
    let guard = ctx.spec_read();
    let mut storage = FieldMaskTrackingIndex::<Full>::new(FLAGS);
    for (id, fields, freq) in [(1, 1, 0), (4, 2, 2), (6, 3, 9)] {
        storage
            .add_record(&TestTermRecord::new(id, fields, freq, &[]).record)
            .unwrap();
    }
    let index = opaque::InvertedIndex::Full(storage);
    let mut children = Vec::new();
    for (slot, mask) in [4, 1, 1, 2].into_iter().enumerate() {
        // SAFETY: 1. The opaque full index outlives the wrapped union.
        // 2. The mock owns both contexts until after that union drops.
        // 3. Each child takes a fresh boxed query term.
        let leaf = unsafe {
            build_term_iterator(
                NonNull::from(&index).cast(),
                ctx.sctx(),
                FieldMaskOrIndex::Mask(mask),
                RSQueryTerm::new("word", slot as i32, 0),
                1.0,
            )
        };
        children.push(CRQEIterator::from_rust_leaf(leaf));
    }
    // A native root cannot prove the lifetime of an erased child's postings.
    let mut native = UnionFullFlat::new(children);
    native.current().unwrap().weight = 1.0;
    let mut keep_going = || false;
    assert!(TextDrain::bind(&native, &guard, &mut keep_going).is_none());

    // The empty child must disappear before the flat/heap decision.
    let mut children = native.into_children();
    children.push(CRQEIterator::from_rust_leaf(Empty));
    let raw = build_union(
        children,
        false,
        4,
        QueryNodeType::Union,
        1.0,
        BoundComposition::Conservative,
    );
    let mut hook = None;
    // SAFETY: 1. build_union boxed the union after reduction. 2. No alias exists yet.
    unsafe { patch_vtable(raw, |header| hook = header.ProjectBatch.take()) };
    // SAFETY: 1. The original wrapper pointers retain their own callbacks
    // except for the cleared root hook.
    // 2. The guard stays held and the tree, index and contexts stay shared
    // and unchanged throughout the probe.
    let declined = unsafe { TextDrain::bind_raw(raw, &mut keep_going) };
    assert!(declined.is_none());
    // SAFETY: 1. This is still the fresh union header. 2. The failed bind
    // returned no loan and no other owner has adopted it.
    unsafe { patch_vtable(raw, |header| header.ProjectBatch = hook) };
    // SAFETY: 1–2. The fresh wrapper transfers sole ownership to this handle.
    // 3–4. Each wrapper has its original callbacks.
    let mut root = unsafe { CRQEIterator::new(raw) };
    let initial = root.current;
    assert!(TextDrain::bind(&root, &guard, &mut keep_going).is_none());
    let mut batch = TextBatch::default();
    {
        // SAFETY: 1. The original root and child pointers cover the full
        // wrappers and each hook belongs to its wrapper.
        // 2. The guard stays held and the tree, contexts and index remain
        // shared and unchanged throughout the drain, including during polling.
        let mut drain = unsafe { TextDrain::bind_raw(root.as_raw(), &mut keep_going) }.unwrap();
        assert_eq!(drain.bm25_idfs().len(), 4);
        assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
    }
    assert_eq!(
        (root.lastDocId, root.atEOF, root.current),
        (0, false, initial)
    );
    let window = batch.window().unwrap();
    assert_eq!(window.ids().collect::<Vec<_>>(), [1, 4, 6]);
    assert_eq!(window.mask()[0], 0b101001);
    assert_eq!(window.orders()[0].slots(), [3, 1, 2]);
    assert_eq!(window.terms()[0].mask[0], 0);
    assert_eq!(window.terms()[1].mask[0], 0b100001);
    assert_eq!(window.terms()[2].mask[0], 0b100001);
    assert_eq!(window.terms()[3].mask[0], 0b101000);
    assert_eq!(rows(&window), scalar(&mut root));

    root.rewind();
    let suspended = Box::new(root).suspend();
    let mut no_poll = || -> bool { panic!("polled a suspended wrapper") };
    // SAFETY: 1. The suspended handle retains the original wrapper pointer
    // and every callback still belongs to its own wrapper.
    // 2. The original guard remains held across suspension and this probe.
    // The tree, index and contexts stay shared and unchanged during the probe.
    let declined = unsafe { TextDrain::bind_raw(suspended.as_raw(), &mut no_poll) };
    assert!(declined.is_none());
    drop(suspended);
}

#[test]
fn unsupported_roots_decline_before_polling_or_advancing() {
    let ctx = MockContext::new(4, 4);
    let guard = ctx.spec_read();
    let postings = index([(4, 1, 2)]);
    let children = |count| (0..count).map(|i| term(&ctx, &postings, 1, i)).collect();
    let dispatched = |variant| {
        let mut root = UnionOpaque {
            variant,
            query_node_type: QueryNodeType::Union,
            query_string: None,
        };
        root.set_result_weight(1.0);
        Tree::boxed(root)
    };
    let mut quick = UnionQuickFlat::new(children(2));
    quick.current().unwrap().weight = 1.0;
    let mut trimmed = UnionVariant::FlatFull(union(children(3)));
    trimmed.trim(1, true);
    let mut weighted = union(children(2));
    weighted.current().unwrap().weight = 1.5;
    let tagged_union = IndexLoad::new(union(children(2)));
    assert_eq!(tagged_union.type_(), rqe_iterators::IteratorType::Union);
    for (case, root) in [
        ("single surviving term", term(&ctx, &postings, 1, 0)),
        ("too few", Tree::boxed(union(children(1)))),
        ("too many", Tree::boxed(union(children(MAX_TERMS + 1)))),
        ("weighted union", Tree::boxed(weighted)),
        ("profile", Tree::boxed(Profile::new(union(children(2))))),
        ("same type decorator", Tree::boxed(tagged_union)),
        ("quick", Tree::boxed(quick)),
        (
            "heap",
            dispatched(UnionVariant::HeapFull(UnionFullHeap::new(children(2)))),
        ),
        ("trimmed", dispatched(trimmed)),
    ] {
        assert!(
            TextDrain::bind(&root, &guard, &mut || panic!("polled {case}")).is_none(),
            "{case}"
        );
        assert_eq!(root.last_doc_id(), 0, "{case}");
    }
    assert!(TextDrain::bind(&union(children(MAX_TERMS)), &guard, &mut || false).is_some());
}

#[test]
fn one_unsupported_child_declines_the_whole_tree() {
    let ctx = MockContext::new(6, 6);
    let guard = ctx.spec_read();
    let postings = index([(1, 1, 3), (6, 1, 3)]);
    let sentinel = index([(DocId::MAX, 1, 2)]);
    let freqs = InvertedIndex::<FreqsOnly>::new(IndexFlags_Index_StoreFreqs);
    let ordinary = || term(&ctx, &postings, 1, 0);
    let mut weighted = ordinary();
    weighted.current().unwrap().weight = 2.0;
    let mut missing_term = ordinary();
    *missing_term.current().unwrap().as_term_mut().unwrap() = RSTermRecord::new();
    let mut advanced = ordinary();
    assert_eq!(advanced.read().unwrap().unwrap().doc_id, 1);
    // SAFETY: 1–2. The mock owns the live search context and spec.
    let unsupported = unsafe {
        Term::new(
            TermIndexReader::FreqsOnly(freqs.reader()),
            ctx.sctx(),
            RSQueryTerm::new("other", 1, 0),
            1.0,
            NoOpChecker,
        )
    };
    // SAFETY: 1–2. The mock owns the live search context and spec.
    let expiring = unsafe {
        Term::new(
            FilterMaskReader::new(1, postings.reader()),
            ctx.sctx(),
            RSQueryTerm::new("expires", 1, 0),
            1.0,
            MockExpirationChecker::new([1].into()),
        )
    };
    for (case, child) in [
        ("weighted", weighted),
        ("already read", advanced),
        ("no query term", missing_term),
        ("reserved sentinel", term(&ctx, &sentinel, 1, 1)),
        ("unsupported codec", Tree::boxed(unsupported)),
        ("field expiry", Tree::boxed(expiring)),
        (
            "nested union",
            Tree::boxed(union(vec![ordinary(), ordinary()])),
        ),
    ] {
        let root = union(vec![ordinary(), child]);
        assert!(
            TextDrain::bind(&root, &guard, &mut || false).is_none(),
            "{case}"
        );
        assert_eq!(root.child_at(0).unwrap().last_doc_id(), 0, "{case}");
    }
    let mut root = union(vec![ordinary(), ordinary()]);
    assert_eq!(root.read().unwrap().unwrap().doc_id, 1);
    assert!(TextDrain::bind(&root, &guard, &mut || false).is_none());
    assert_eq!(root.read().unwrap().unwrap().doc_id, 6);
    root.rewind();
    assert!(TextDrain::bind(&root, &guard, &mut || false).is_some());
}

#[test]
fn filtered_out_leaves_report_eof_without_an_empty_nonterminal_batch() {
    let ctx = MockContext::new(1, 1);
    let guard = ctx.spec_read();
    let postings = index([(1, 1, 9)]);
    let root = union(vec![
        term(&ctx, &postings, 2, 0),
        term(&ctx, &postings, 4, 1),
    ]);
    let mut keep_going = || false;
    let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
    let mut batch = TextBatch::default();
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
    assert!(batch.window().is_none());
}

#[test]
fn a_malformed_filtered_first_posting_clears_the_reused_batch() {
    let ctx = MockContext::new(0, 2);
    let guard = ctx.spec_read();
    let good = index([(2, 1, 7)]);
    let mut filtered = index([(1, 2, 8)]);
    let mut keep_going = || false;
    let mut batch = TextBatch::default();
    {
        let root = union(vec![term(&ctx, &filtered, 1, 0), term(&ctx, &good, 1, 1)]);
        let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
        assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
        assert_eq!(batch.window().unwrap().ids().collect::<Vec<_>>(), [2]);
    }

    // The rejected posting now claims one missing offset byte.
    overwrite_block_buffer(&mut filtered, 0, &[0, 0, 8, 2, 1]);
    let root = union(vec![term(&ctx, &filtered, 1, 0), term(&ctx, &good, 1, 1)]);
    let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
    assert!(matches!(drain.read_batch(&mut batch),
        BatchEnd::Failed(RQEIteratorError::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof
    ));
    assert!(batch.window().is_none());
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
    assert!(batch.window().is_none());
}

#[test]
fn a_decode_failure_discards_only_the_unfinished_window() {
    let ctx = MockContext::new(0, 5);
    let guard = ctx.spec_read();
    let good = index([(2, 1, 7), (WIDTH + 1, 1, 5)]);
    let mut bad = index([(1, 1, 8), (WIDTH + 2, 1, 9), (1 << 40, 1, 8)]);
    overwrite_block_buffer(&mut bad, 1, &[0xff]);
    let root = union(vec![term(&ctx, &good, 1, 0), term(&ctx, &bad, 1, 1)]);
    let mut keep_going = || false;
    let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
    let mut batch = TextBatch::default();
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.window().unwrap().ids().collect::<Vec<_>>(), [1, 2]);
    assert!(matches!(drain.read_batch(&mut batch),
        BatchEnd::Failed(RQEIteratorError::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof
    ));
    assert!(batch.window().is_none());
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::Eof));
}

#[test]
fn a_stop_between_sparse_windows_precedes_delivery_of_lookahead() {
    let ctx = MockContext::new(0, 2);
    let guard = ctx.spec_read();
    let postings = index([(1, 1, 2), (WIDTH + 1, 1, 2)]);
    let root = union(vec![
        term(&ctx, &postings, 1, 0),
        term(&ctx, &postings, 1, 1),
    ]);
    let stopped = Cell::new(false);
    let mut poll = || stopped.get();
    let mut drain = TextDrain::bind(&root, &guard, &mut poll).unwrap();
    let mut batch = TextBatch::default();
    assert!(matches!(drain.read_batch(&mut batch), BatchEnd::More));
    assert_eq!(batch.window().unwrap().ids().collect::<Vec<_>>(), [1]);
    stopped.set(true);
    assert!(matches!(
        drain.read_batch(&mut batch),
        BatchEnd::Failed(RQEIteratorError::Stopped)
    ));
    assert!(batch.window().is_none());
}

#[cfg(not(miri))]
mod generated {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn window_ids_frequencies_and_addition_order_match_scalar_reads(
            inputs in prop::collection::vec((
                0u8..4,
                prop::collection::btree_map(
                    prop_oneof![1u64..=12, 1..=3 * WIDTH, (1u64 << 40)..(1u64 << 40) + 8],
                    (0u8..4, 0u32..=10),
                    0..32,
                ),
            ), 2..=7),
        ) {
            let ctx = MockContext::new(0, 1000);
            let guard = ctx.spec_read();
            let indexes: Vec<_> = inputs.iter().map(|(_, rows)| {
                index(rows.iter().map(|(&id, &(fields, freq))| (id, fields.into(), freq)))
            }).collect();
            let children = indexes.iter().zip(&inputs).enumerate().map(|(slot, (index, (fields, _)))| {
                term(&ctx, index, (*fields).into(), slot)
            }).collect();
            let mut root = union(children);
            let mut keep_going = || false;
            let mut drain = TextDrain::bind(&root, &guard, &mut keep_going).unwrap();
            let mut batch = TextBatch::default();
            let mut actual = Vec::new();
            loop {
                let end = drain.read_batch(&mut batch);
                if let Some(window) = batch.window() {
                    let prefix = rows(&window);
                    prop_assert!(!prefix.is_empty());
                    actual.extend(prefix);
                }
                match end {
                    BatchEnd::Eof => break,
                    BatchEnd::More => prop_assert!(batch.window().is_some()),
                    BatchEnd::Failed(error) => panic!("valid test postings failed: {error}"),
                }
            }
            prop_assert_eq!(actual, scalar(&mut root));
        }
    }
}
