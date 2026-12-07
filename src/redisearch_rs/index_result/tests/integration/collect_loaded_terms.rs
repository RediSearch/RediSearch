/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for [`RSIndexResult::collect_loaded_terms`], which the pipeline uses to read the tags
//! `$as` clauses marked off a hit tree.

use index_result::{RSIndexResult, RSOffsetSlice, RSQueryTerm, YieldedValues};

/// A term leaf as a tag reader of a `$as` clause produces it, its term loading under `request`.
fn marked(term: &str, request: u32) -> RSIndexResult<'static> {
    let mut query_term = RSQueryTerm::new(term, 0, 0);
    query_term.set_load_request(Some(request));
    leaf(query_term)
}

/// A term leaf whose term loads nothing, as a text reader or a plain tag reader produces it,
/// with whatever id and flags it was built with.
fn unmarked(term: &str, id: i32, flags: u32) -> RSIndexResult<'static> {
    leaf(RSQueryTerm::new(term, id, flags))
}

fn leaf(query_term: Box<RSQueryTerm>) -> RSIndexResult<'static> {
    RSIndexResult::build_term()
        .borrowed_record(Some(query_term), RSOffsetSlice::from_slice(&[]))
        .doc_id(1)
        .build()
}

/// The strings `result` collects into `N` slots.
fn collected<const N: usize>(result: &RSIndexResult<'_>) -> [Option<Vec<u8>>; N] {
    let mut slots = [None; N];
    result.collect_loaded_terms(&mut slots);
    slots.map(|slot| slot.map(|term| term.as_bytes().expect("a tag has a string").to_vec()))
}

fn bytes(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

/// Borrow `child` into `parent`'s aggregate, as a composite iterator does.
fn push<'a>(parent: &mut RSIndexResult<'a>, child: &RSIndexResult<'a>) {
    let child: *const RSIndexResult<'a> = child;
    // SAFETY: every caller keeps the child alive, unmoved, for as long as `parent`.
    let child = unsafe { &*child };
    parent.push_borrowed(child, YieldedValues::new());
}

#[test]
fn a_marked_term_fills_the_slot_its_id_names() {
    assert_eq!(collected::<2>(&marked("blue", 1)), [None, bytes("blue")]);
}

#[test]
fn a_term_without_a_load_request_fills_nothing() {
    assert_eq!(collected::<2>(&unmarked("blue", 1, 0)), [None, None]);
}

#[test]
fn a_marked_term_past_the_slots_is_skipped() {
    assert_eq!(collected::<1>(&marked("blue", 1)), [None]);
}

#[test]
fn a_term_record_without_a_term_fills_nothing() {
    let record = RSIndexResult::build_term()
        .borrowed_record(None, RSOffsetSlice::from_slice(&[]))
        .build();
    assert_eq!(collected::<1>(&record), [None]);
}

#[test]
fn non_term_leaves_fill_nothing() {
    assert_eq!(
        collected::<1>(&RSIndexResult::build_numeric(1.0).build()),
        [None]
    );
    assert_eq!(
        collected::<1>(&RSIndexResult::build_metric(1.0).build()),
        [None]
    );
    assert_eq!(collected::<1>(&RSIndexResult::build_virt().build()), [None]);
}

/// A text term's id comes from the token counter and its flags from the query expanders; neither
/// makes it a loaded term, whatever their value.
#[test]
fn a_text_term_with_any_id_and_flags_is_ignored() {
    let text = unmarked("hello", 0, u32::MAX >> 1);
    let tag = marked("red", 0);
    let mut intersection = RSIndexResult::build_intersect(2).build();
    push(&mut intersection, &text);
    push(&mut intersection, &tag);

    assert_eq!(collected::<1>(&intersection), [bytes("red")]);
}

#[test]
fn a_union_child_fills_its_slot_past_unmarked_siblings() {
    let plain = unmarked("red", 0, 0);
    let loaded = marked("blue", 0);
    let mut union = RSIndexResult::build_union(2).build();
    push(&mut union, &plain);
    push(&mut union, &loaded);

    assert_eq!(collected::<1>(&union), [bytes("blue")]);
}

#[test]
fn two_clauses_fill_their_own_slots() {
    // intersection(numeric, `@a:{x} => {$as: a}`, `@b:{y} => {$as: b}`), requests 1 and 2.
    let numeric = RSIndexResult::build_numeric(3.0).build();
    let a = marked("x", 1);
    let b = marked("y", 2);
    let mut intersection = RSIndexResult::build_intersect(3).build();
    push(&mut intersection, &numeric);
    push(&mut intersection, &a);
    push(&mut intersection, &b);

    assert_eq!(
        collected::<3>(&intersection),
        [None, bytes("x"), bytes("y")]
    );
}

#[test]
fn the_first_marked_record_depth_first_wins() {
    // intersection(union(blue, yellow), green), all loading under request 0: `blue` comes first.
    let blue = marked("blue", 0);
    let yellow = marked("yellow", 0);
    let green = marked("green", 0);
    let mut union = RSIndexResult::build_union(2).build();
    push(&mut union, &blue);
    push(&mut union, &yellow);
    let mut intersection = RSIndexResult::build_intersect(2).build();
    push(&mut intersection, &union);
    push(&mut intersection, &green);

    assert_eq!(collected::<1>(&intersection), [bytes("blue")]);
}

#[test]
fn a_filled_slot_is_left_alone() {
    let already = RSQueryTerm::new("kept", 0, 0);
    let leaf = marked("blue", 0);
    let mut slots = [Some(&*already)];
    leaf.collect_loaded_terms(&mut slots);
    assert_eq!(slots[0].and_then(RSQueryTerm::as_bytes), Some(&b"kept"[..]));
}

/// The pipeline searches a deep copy of the tree when IO is asynchronous; the copy shares the
/// terms, marks included.
#[test]
fn an_owned_copy_still_fills_the_slot() {
    let plain = unmarked("red", 0, 0);
    let loaded = marked("blue", 0);
    let mut union = RSIndexResult::build_union(2).build();
    push(&mut union, &plain);
    push(&mut union, &loaded);

    assert_eq!(collected::<1>(&union.to_owned()), [bytes("blue")]);
}
