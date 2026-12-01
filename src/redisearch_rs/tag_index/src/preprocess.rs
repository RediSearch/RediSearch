/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::HashSet;

use memchr::memchr;
use string_utils::unicode::tolower_bytes;

/// Case normalization of a TAG field.
pub enum Case {
    /// Keep the original case and bytes.
    Sensitive,
    /// Lowercase TAG values.
    Fold,
}

/// Tokenization selected by the field schema.
pub enum Split {
    /// Default JSON TAG: take each string whole.
    Whole,
    /// Split on the given separator, discarding empty tokens.
    NonEmpty(u8),
    /// Split on the given separator and index empty tokens.
    IncludingEmpty(u8),
}

/// Treatment of repeated normalized values.
pub enum Repeats {
    /// Keep repeats for memory posting writes to handle.
    Keep,
    /// Keep only the first occurrence for disk posting writes.
    Deduplicate,
}

const MAX_SPLIT_TAG_LEN: usize = 4096;

fn normalize(token: &[u8], case: &Case, max_len: usize) -> Vec<u8> {
    if let Case::Fold = case {
        let mut folded = tolower_bytes(token).into_owned();
        if folded.len() <= token.len() {
            folded.truncate(max_len);
        }
        return folded;
    }
    token[..token.len().min(max_len)].to_vec()
}

/// Normalize the elements of a present document field in input order. A null
/// field returns [`None`] rather than an indexed empty string.
pub fn preprocess(
    values: Option<&[&[u8]]>,
    split: Split,
    case: Case,
    repeats: Repeats,
) -> Option<Vec<Vec<u8>>> {
    let values = values?;
    let non_space = |byte: &u8| !matches!(byte, b' ' | b'\t'..=b'\r');
    let mut tags = Vec::with_capacity(4);
    for &value in values {
        let value = &value[..memchr(0, value).unwrap_or(value.len())];
        let (separator, index_empty) = match split {
            Split::Whole => {
                tags.push(normalize(value, &case, usize::MAX));
                continue;
            }
            Split::NonEmpty(sep) => (sep, false),
            Split::IncludingEmpty(sep) => (sep, true),
        };

        let mut rest = value;
        while let [_, ..] = rest {
            // Leading whitespace wins over the separator when both match.
            let start = rest.iter().position(non_space).unwrap_or(rest.len());
            rest = &rest[start..];
            let end = memchr(separator, rest).unwrap_or(rest.len());
            let (token, separator_and_tail) = rest.split_at(end);
            let len = token.iter().rposition(non_space).map_or(0, |i| i + 1);
            if len != 0 || index_empty {
                tags.push(normalize(&token[..len], &case, MAX_SPLIT_TAG_LEN));
            }
            rest = separator_and_tail.get(1..).unwrap_or_default();
        }
        if index_empty && (value.is_empty() || value.last() == Some(&separator)) {
            tags.push(Vec::new());
        }
    }

    if let Repeats::Deduplicate = repeats {
        let mut seen = HashSet::new();
        tags.retain(|tag| seen.insert(tag.clone()));
    }
    Some(tags)
}
