/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use tag_index::{Case, InMemoryMode, Repeats, Split, TagIndex, preprocess};

use crate::util::index_mem;

const HASH: Split = Split::NonEmpty(b',');
const INDEX_EMPTY: Split = Split::IncludingEmpty(b',');

fn check(split: Split, values: &[&[u8]], expected: &[&[u8]]) {
    assert_eq!(
        preprocess(Some(values), split, Case::Fold, Repeats::Keep).unwrap(),
        expected
    );
}

#[test]
fn separated_values_trim_edges_and_keep_order() {
    check(
        HASH,
        &[b",\tZeta\x0b, AL PHA\r ,Beta\x0c"],
        &[b"zeta", b"al pha", b"beta"],
    );
}

#[test]
fn empty_values_follow_indexempty() {
    let inputs: &[&[u8]] = &[b"", b" ,red,,", b"\t ", b"x,\t "];
    check(HASH, inputs, &[b"red", b"x"]);
    check(
        INDEX_EMPTY,
        inputs,
        &[b"", b"", b"red", b"", b"", b"", b"x", b""],
    );
    check(
        Split::IncludingEmpty(b' '),
        &[b"  x  y "],
        &[b"x", b"y", b""],
    );
}

#[test]
fn json_values_keep_whitespace_and_commas() {
    let long = vec![b'x'; 5000];
    check(Split::Whole, &[b"  A,B \t", &long], &[b"  a,b \t", &long]);
}

#[test]
fn array_elements_are_tokenized_independently() {
    check(
        Split::NonEmpty(b';'),
        &[b"x;Y", b"Z; a,b"],
        &[b"x", b"y", b"z", b"a,b"],
    );
}

#[test]
fn missing_field_has_no_tag_values() {
    assert_eq!(
        preprocess(None, Split::Whole, Case::Fold, Repeats::Keep),
        None
    );
    check(Split::Whole, &[b""], &[b""]);
}

#[test]
fn lowercase_can_expand_a_token() {
    check(
        HASH,
        &["İΣ,AΣ".as_bytes()],
        &["i\u{307}σ".as_bytes(), "aσ".as_bytes()],
    );
    check(HASH, &[b"Ab\xf0\x9f,C"], &[b"ab\xf0\x9f", b"c"]);
    check(HASH, &[b"Ab\xc0\x80C,\xc0\x80Z"], &[b"ab", b"\xc0\x80Z"]);
}

#[test]
fn split_byte_cap_depends_on_lowercase_growth() {
    let plain = [b'A'; 4097];
    check(HASH, &[&plain], &[&[b'a'; 4096]]);
    let sensitive = preprocess(Some(&[&plain]), HASH, Case::Sensitive, Repeats::Keep).unwrap();
    assert_eq!(sensitive, [&[b'A'; 4096][..]]);
    // Miri checks short Unicode mappings in lowercase_can_expand_a_token.
    if !cfg!(miri) {
        let expands = format!("{}İ", "A".repeat(4095));
        let expanded = format!("{}i\u{307}", "a".repeat(4095));
        check(HASH, &[expands.as_bytes()], &[expanded.as_bytes()]);
        check(HASH, &["K".repeat(4100).as_bytes()], &[&[b'k'; 4096]]);
        let (same_len, capped) = ("É".repeat(2049), "é".repeat(2048));
        check(HASH, &[same_len.as_bytes()], &[capped.as_bytes()]);
    }
}

#[test]
fn ends_at_the_first_literal_nul() {
    let tags = preprocess(Some(&[b"A\xff\0,B"]), HASH, Case::Sensitive, Repeats::Keep).unwrap();
    assert_eq!(tags, [b"A\xff"]);
}

#[test]
fn deduplication_keeps_the_first_normalized_value() {
    let values = [b"B,,a".as_slice(), b"A,b, ,c,"];
    let tags = preprocess(Some(&values), INDEX_EMPTY, Case::Fold, Repeats::Deduplicate).unwrap();
    assert_eq!(tags, [b"b".as_slice(), b"", b"a", b"c"]);
}

#[test]
fn memory_keeps_repeated_tokens() {
    check(HASH, &[b"B,a,b"], &[b"b", b"a", b"b"]);
}

#[test]
fn oversized_memory_tag_does_not_alias_a_shorter_tag() {
    let oversized = vec![b'x'; 65537];
    let values = [b"x".as_slice(), &oversized];
    let tokens = preprocess(Some(&values), Split::Whole, Case::Sensitive, Repeats::Keep).unwrap();
    let tags: Vec<_> = tokens.iter().map(Vec::as_slice).collect();
    let mut index = TagIndex::<InMemoryMode>::new(false);
    assert_eq!(index_mem(&mut index, &tags, 1).num_records, 2);
    assert_eq!(index.n_tags(), 2);
    assert!(index.find_value(b"x").is_some());
    assert!(index.find_value(&oversized).is_some());
}

// Proptest's random source is not supported by the Miri configuration.
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    fn split_fields_preserve_all_normalized_tokens(
        inputs in proptest::collection::vec(proptest::collection::vec("[AaBb]{1,6}", 1..6), 0..5),
        sep in proptest::sample::select(vec![',', ' ']),
        index_empty in proptest::bool::ANY,
    ) {
        // Generate the expected tokens first, then encode them as padded document fields.
        let delimiter = format!("\t{sep}\t");
        let encoded: Vec<_> = inputs.iter().map(|terms| format!("\t{}\t{sep}", terms.join(&delimiter))).collect();
        let expected: Vec<_> = inputs.iter().flat_map(|terms| {
            terms.iter().map(String::as_bytes).chain(index_empty.then_some(b"".as_slice()))
        }).collect();
        let values: Vec<_> = encoded.iter().map(String::as_bytes).collect();
        let split = || if index_empty { Split::IncludingEmpty(sep as u8) } else { Split::NonEmpty(sep as u8) };
        let actual = preprocess(Some(&values), split(), Case::Sensitive, Repeats::Keep).unwrap();
        proptest::prop_assert_eq!(actual, &expected[..]);
        let mut unique = Vec::new();
        for token in expected {
            let lower = token.to_ascii_lowercase();
            if !unique.contains(&lower) {
                unique.push(lower);
            }
        }
        let actual = preprocess(Some(&values), split(), Case::Fold, Repeats::Deduplicate);
        proptest::prop_assert_eq!(actual, Some(unique));
    }
}
