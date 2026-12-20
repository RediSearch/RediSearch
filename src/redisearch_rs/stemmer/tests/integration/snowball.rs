/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use language::Language;
use stemmer::SnowballStemmer;

#[test]
fn languages_without_an_algorithm_have_no_stemmer() {
    assert!(SnowballStemmer::new(Language::Chinese).is_none());
}

#[test]
fn changed_stems_are_expanded() {
    for (name, language, word, expected) in [
        ("english", Language::English, "running", "+run"),
        ("russian", Language::Russian, "машины", "+машин"),
        (
            "malay uses indonesian",
            Language::Malay,
            "makanan",
            "+makan",
        ),
    ] {
        let mut stemmer = SnowballStemmer::new(language).expect("algorithm is available");
        assert_eq!(
            stemmer
                .stem(word.as_bytes())
                .map(|e| e.map(|e| e.as_bytes())),
            Ok(Some(expected.as_bytes())),
            "{name}"
        );
    }
}

#[test]
fn unchanged_stems_are_suppressed() {
    let mut stemmer = SnowballStemmer::new(Language::English).expect("algorithm is available");
    for word in ["world", "WORLD", ""] {
        assert_eq!(stemmer.stem(word.as_bytes()), Ok(None), "{word:?}");
    }
}
