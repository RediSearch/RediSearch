/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Numeric range arguments shared by legacy filters and bound parameters.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

/// Which endpoint the argument sets.
#[derive(Clone, Copy)]
pub enum Side {
    /// The lower endpoint.
    Lower,
    /// The upper endpoint.
    Upper,
}

/// A sign applied by the query grammar, not part of the argument text.
#[derive(Clone, Copy)]
pub enum Sign {
    /// Use the value as written.
    Keep,
    /// Negate the written value.
    Negate,
}

/// Whether the argument includes its endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inclusivity {
    /// No explicit exclusion was requested.
    Inclusive,
    /// The argument has a leading `(`.
    Exclusive,
}

/// A parsed endpoint, before applying any inclusivity from the query grammar.
#[derive(Debug, PartialEq)]
pub struct Bound {
    /// The signed endpoint value.
    pub value: f64,
    /// The [`Inclusivity`] specified by the argument.
    pub inclusivity: Inclusivity,
}

/// Blank bounds mean zero for legacy compatibility. Errors omit any leading `(`.
/// Infinity is explicit: the lower bound expects `-inf`, reversed by grammar negation.
#[inline]
pub fn parse_bound(input: &[u8], side: Side, sign: Sign) -> Result<Bound, &[u8]> {
    let (text, inclusivity) = match input.strip_prefix(b"(") {
        Some(text) => (text, Inclusivity::Exclusive),
        None => (input, Inclusivity::Inclusive),
    };
    let expects_negative_inf = matches!(side, Side::Lower) != matches!(sign, Sign::Negate);
    let value = match text {
        [b'-', b'i' | b'I', b'n' | b'N', b'f' | b'F'] if expects_negative_inf => f64::NEG_INFINITY,
        [b'+', b'i' | b'I', b'n' | b'N', b'f' | b'F'] | [b'i' | b'I', b'n' | b'N', b'f' | b'F']
            if !expects_negative_inf =>
        {
            f64::INFINITY
        }
        _ => parse_number(text).ok_or(text)?,
    };
    let value = match sign {
        Sign::Keep => value,
        Sign::Negate => -value,
    };
    Ok(Bound { value, inclusivity })
}

fn parse_number(text: &[u8]) -> Option<f64> {
    let text = str::from_utf8(text).ok()?;
    let text = text.trim_start_matches(|c| matches!(c, ' ' | '\t'..='\r'));
    if text.is_empty() {
        return Some(0.0);
    }
    if let Ok(value) = text.parse::<f64>() {
        // Decimal overflow is not an explicit unbounded endpoint.
        return (!value.is_infinite()).then_some(value);
    }
    // Rust's float parser rejects the legacy C spelling `nan(payload)`.
    let (head, payload) = text.split_once('(')?;
    payload
        .strip_suffix(')')
        .filter(|text| text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))?;
    head.parse::<f64>().ok().filter(|value| value.is_nan())
}
