/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use cndict_loader::{LoadError, load};

type SavedRecord = (u8, Vec<u8>, Vec<Vec<u8>>, u32);

fn compressed(records: &[u8]) -> Vec<u8> {
    let mut input = vec![0; 4];
    input.extend(miniz_oxide::deflate::compress_to_vec_zlib(records, 0));
    input
}

fn decoded(input: &[u8], maximum: usize) -> Result<Vec<SavedRecord>, LoadError> {
    let mut records = Vec::new();
    load(input, maximum, |record| {
        records.push((
            record.lexicon,
            record.term.to_bytes().to_vec(),
            record
                .synonyms
                .iter()
                .map(|s| s.to_bytes().to_vec())
                .collect(),
            record.frequency,
        ));
    })?;
    Ok(records)
}

#[test]
fn loads_version_zero_records_in_order() {
    let records = b"\x81first\0\x02second\0";
    assert_eq!(
        decoded(&compressed(records), records.len()).unwrap(),
        [
            (1, b"first".to_vec(), vec![], 0),
            (2, b"second".to_vec(), vec![], 0),
        ]
    );
}

#[test]
fn loads_an_empty_dictionary() {
    assert!(decoded(&compressed(b""), 4).unwrap().is_empty());
}

#[test]
fn decodes_optional_synonyms_and_frequencies() {
    let records = b"\x63\xff\0\x00\x02\xfe\0\0\x12\x34\x56\x78\x24\0\x00\x00\x45only-frequency\0\x00\x00\x01\x02";
    assert_eq!(
        decoded(&compressed(records), records.len()).unwrap(),
        [
            (3, vec![0xff], vec![vec![0xfe], vec![]], 0x12345678),
            (4, vec![], vec![], 0),
            (5, b"only-frequency".to_vec(), vec![], 0x102),
        ]
    );
}

#[test]
fn rejects_invalid_dictionary_data() {
    for (name, input, maximum, expected) in [
        ("short version", vec![0; 3], 10, LoadError::Truncated),
        (
            "version before zlib",
            vec![0, 1, 0, 0],
            10,
            LoadError::Version(65536),
        ),
        ("invalid zlib", vec![0; 8], 10, LoadError::Decompression),
        (
            "size limit",
            compressed(b"\x00word\0"),
            5,
            LoadError::Decompression,
        ),
    ] {
        assert_eq!(decoded(&input, maximum), Err(expected), "{name}");
    }
    for (name, bytes) in [
        ("missing term terminator", b"\x00word".as_slice()),
        ("short synonym count", b"\x20word\0\x00"),
        ("missing synonym", b"\x20w\0\x00\x01x"),
        ("short frequency", b"\x40w\0\x00\x01\x02"),
    ] {
        assert_eq!(
            decoded(&compressed(bytes), bytes.len()),
            Err(LoadError::Truncated),
            "{name}"
        );
    }
}

mod properties {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig {
            // Miri interprets decompression, so keep its generated sample small.
            cases: if cfg!(miri) { 4 } else { 256 },
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        #[test]
        fn preserves_encoded_record_bytes(
            records in prop::collection::vec((
                0u8..32,
                prop::collection::vec(1u8..=255, 0..24),
                prop::collection::vec(prop::collection::vec(1u8..=255, 0..16), 0..4),
                prop::option::of(any::<u32>()),
            ), 0..8)
        ) {
            let mut bytes = Vec::new();
            let mut expected = Vec::new();
            for (lexicon, term, synonyms, frequency) in records {
                bytes.push(lexicon | 0x80 | if synonyms.is_empty() { 0 } else { 0x20 }
                    | if frequency.is_some() { 0x40 } else { 0 });
                bytes.extend(&term);
                bytes.push(0);
                if !synonyms.is_empty() {
                    bytes.extend((synonyms.len() as u16).to_be_bytes());
                    for synonym in &synonyms {
                        bytes.extend(synonym);
                        bytes.push(0);
                    }
                }
                if let Some(frequency) = frequency {
                    bytes.extend(frequency.to_be_bytes());
                }
                expected.push((lexicon, term, synonyms, frequency.unwrap_or(0)));
            }
            prop_assert_eq!(decoded(&compressed(&bytes), bytes.len() + 4).unwrap(), expected);
        }

        #[test]
        fn arbitrary_record_bytes_do_not_panic(bytes in prop::collection::vec(any::<u8>(), 0..128)) {
            let _ = load(&compressed(&bytes), bytes.len() + 4, |_| {});
        }
    }
}
