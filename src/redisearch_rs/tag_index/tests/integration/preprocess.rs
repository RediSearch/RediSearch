/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use tag_index::{PreprocessOptions, preprocess};

const HASH: PreprocessOptions = PreprocessOptions {
    separator: Some(b','),
    case_sensitive: false,
    index_empty: false,
    deduplicate: false,
};

#[test]
fn separators_trim_only_token_edges() {
    let mut options = HASH;
    options.separator = Some(b';');
    options.case_sensitive = true;
    let value = b" ;;\x0bNorth East \r;\tSouth,west;; ";
    let tags = preprocess([value.as_slice()], options);
    assert_eq!(tags, [b"North East".as_slice(), b"South,west"]);
}

#[test]
fn empty_components_follow_indexempty() {
    let mut options = HASH;
    options.index_empty = true;
    assert_eq!(
        preprocess([b" , X,, Y ,".as_slice(), b"\t", b""], options),
        [b"".as_slice(), b"x", b"", b"y", b"", b"", b""]
    );
    options.separator = Some(b' ');
    assert_eq!(
        preprocess([b"  X   Y  ".as_slice()], options),
        [b"x".as_slice(), b"y", b"", b""]
    );
}

#[test]
fn json_preserves_each_unsplit_element() {
    let mut json = HASH;
    json.separator = None;
    let long = vec![b'a'; 4097];
    assert_eq!(
        preprocess(["  İ, B \t".as_bytes(), b"", &long], json),
        ["  i\u{307}, b \t".as_bytes(), b"", &long]
    );
}

#[test]
fn split_length_cap_preserves_c_growth_exception() {
    // Four-byte codepoints cross the byte cap without 4096 Miri decode iterations.
    let prefix = "😀".repeat(1024);
    assert_eq!(
        preprocess([&[b'x'; 4097][..], format!("{prefix}İ").as_bytes()], HASH),
        [vec![b'x'; 4096], format!("{prefix}i\u{307}").into_bytes()]
    );
}

#[test]
fn input_stops_at_first_nul() {
    assert_eq!(preprocess([b"A\0,b".as_slice()], HASH), [b"a"]);
}

#[test]
fn dedup_keeps_first_occurrence_of_each_normalized_value() {
    let values = [b"B, a, B,".as_slice(), b"A,d,b"];
    let mut options = HASH;
    options.index_empty = true;
    assert_eq!(
        preprocess(values, options),
        [b"b".as_slice(), b"a", b"b", b"", b"a", b"d", b"b"]
    );
    options.deduplicate = true;
    assert_eq!(
        preprocess(values, options),
        [b"b".as_slice(), b"a", b"", b"d"]
    );
}

// Proptest uses filesystem and entropy APIs that Miri does not support in isolation.
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    fn generated_tokens_are_trimmed_and_deduplicated_in_input_order(
        input in proptest::collection::vec(proptest::num::u8::ANY, 0..128),
        separator in proptest::sample::select(&[b',', b';', b' ']),
        index_empty in proptest::bool::ANY,
        case_sensitive in proptest::bool::ANY,
    ) {
        let options = PreprocessOptions { separator: Some(separator), index_empty, case_sensitive, ..HASH };
        let values = [input.as_slice(), b" B, a; ", &input];
        let tags = preprocess(values, options);
        let space = |b: &u8| matches!(b, b' ' | b'\t'..=b'\r');
        for tag in &tags {
            proptest::prop_assert!(!tag.contains(&0));
            // Folding malformed UTF-8 can expose whitespace that trimming could not see.
            proptest::prop_assert!(!case_sensitive || (!tag.first().is_some_and(space) && !tag.last().is_some_and(space)));
        }
        let mut seen = std::collections::HashSet::new();
        let expected: Vec<_> = tags.into_iter().filter(|tag| seen.insert(tag.clone())).collect();
        proptest::prop_assert_eq!(preprocess(values, PreprocessOptions { deduplicate: true, ..options }), expected);
        let long = vec![b'a'; 4096 + input.len()];
        proptest::prop_assert_eq!(preprocess([long.as_slice()], options), [vec![b'a'; 4096]]);
    }
}
