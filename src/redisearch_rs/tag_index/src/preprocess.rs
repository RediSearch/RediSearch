/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::HashSet;

use string_utils::unicode::tolower_bytes;

const MAX_SPLIT_TAG_LEN: usize = 4096;

/// Options for [`preprocess`], applied independently to each input value.
#[derive(Clone, Copy)]
pub struct PreprocessOptions {
    /// With no separator, a JSON string is one tag and its spaces are significant.
    pub separator: Option<u8>,
    /// Bypass byte case folding if set.
    pub case_sensitive: bool,
    /// Keep empty components when splitting input.
    pub index_empty: bool,
    /// In Flex mode repeated tokens must not inflate disk document counts.
    pub deduplicate: bool,
}

/// Convert strings up to their first NUL to owned tag bytes.
/// Optional deduplication keeps the first normalized occurrence across all elements.
pub fn preprocess<'a>(
    values: impl IntoIterator<Item = &'a [u8]>,
    options: PreprocessOptions,
) -> Vec<Vec<u8>> {
    let mut tags = Vec::new();
    for input in values {
        let input = input.split(|&b| b == 0).next().unwrap_or_default();
        let Some(separator) = options.separator else {
            tags.push(normalize(input, false, options.case_sensitive));
            continue;
        };

        let mut rest = input;
        while !rest.is_empty() {
            // Trim leading space before splitting: the separator itself can be whitespace.
            let start = rest
                .iter()
                .position(|&b| !is_c_space(b))
                .unwrap_or(rest.len());
            let mut parts = rest[start..].splitn(2, |&b| b == separator);
            let token = parts.next().unwrap_or_default();
            if let Some(end) = token.iter().rposition(|&b| !is_c_space(b)) {
                tags.push(normalize(&token[..=end], true, options.case_sensitive));
            } else if options.index_empty {
                tags.push(Vec::new());
            }
            rest = parts.next().unwrap_or_default();
        }
        if options.index_empty && (input.is_empty() || input.last() == Some(&separator)) {
            tags.push(Vec::new());
        }
    }
    if options.deduplicate && matches!(tags.as_slice(), [_, _, ..]) {
        let mut seen = HashSet::with_capacity(tags.len());
        let keep: Vec<_> = tags.iter().map(|tag| seen.insert(tag.as_slice())).collect();
        let mut keep = keep.into_iter();
        tags.retain(|_| keep.next().expect("one dedup decision per token"));
    }
    tags
}

const fn is_c_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t'..=b'\r')
}

fn normalize(input: &[u8], split: bool, case_sensitive: bool) -> Vec<u8> {
    let mut folded = if case_sensitive {
        input.to_vec()
    } else {
        tolower_bytes(input).into_owned()
    };
    // The C cap applies to the in-place result, not to a growing fold.
    if split && folded.len() <= input.len() {
        folded.truncate(MAX_SPLIT_TAG_LEN);
    }
    folded
}
