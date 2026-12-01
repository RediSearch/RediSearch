/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Parsing for numeric range endpoints supplied as query arguments.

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

/// Side of the range whose unbounded spelling is accepted.
#[derive(Clone, Copy)]
pub enum Endpoint {
    /// The lower bound extends toward negative infinity.
    Lower,
    /// The upper bound extends toward positive infinity.
    Upper,
}

/// Sign applied by the query syntax, independent of the input token's sign.
#[derive(Clone, Copy)]
pub enum Polarity {
    /// Use the parsed sign as written.
    AsWritten,
    /// Reverse the sign of the parsed value, including zero and infinity.
    Negated,
}

/// Whether values equal to the bound are included in the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inclusivity {
    /// Include equal values.
    Inclusive,
    /// Exclude equal values.
    Exclusive,
}

/// Parse a complete bound. An opening parenthesis makes it [`Inclusivity::Exclusive`].
/// Empty or whitespace-only tokens mean zero. Infinities must be short, point out from the
/// range, and have no whitespace.
#[inline]
pub fn parse_bound(
    input: &[u8],
    endpoint: Endpoint,
    polarity: Polarity,
) -> Option<(f64, Inclusivity)> {
    let (token, inclusive) = match input {
        [b'(', rest @ ..] => (rest, Inclusivity::Exclusive),
        _ => (input, Inclusivity::Inclusive),
    };
    let negative_infinity = matches!(
        (endpoint, polarity),
        (Endpoint::Lower, Polarity::AsWritten) | (Endpoint::Upper, Polarity::Negated)
    );
    let value = match token {
        [b'-', b'i' | b'I', b'n' | b'N', b'f' | b'F'] if negative_infinity => f64::NEG_INFINITY,
        [b'+', b'i' | b'I', b'n' | b'N', b'f' | b'F'] | [b'i' | b'I', b'n' | b'N', b'f' | b'F']
            if !negative_infinity =>
        {
            f64::INFINITY
        }
        mut decimal => {
            // Unlike the short infinities, the decimal/NaN fallback skips leading ASCII space.
            while let [b' ' | b'\t'..=b'\r', rest @ ..] = decimal {
                decimal = rest;
            }
            let unsigned = match decimal {
                [b'+' | b'-', rest @ ..] => rest,
                _ => decimal,
            };
            match unsigned {
                [] if decimal.is_empty() => 0.0,
                [n, a, last, b'(', payload @ .., b')']
                    if [*n, *a, *last].eq_ignore_ascii_case(b"nan")
                        && payload
                            .iter()
                            .all(|b| b.is_ascii_alphanumeric() || *b == b'_') =>
                {
                    f64::NAN.copysign(if decimal.starts_with(b"-") { -1.0 } else { 1.0 })
                }
                _ => fast_float2::parse::<f64, _>(decimal)
                    .ok()
                    .filter(|value| !value.is_infinite())?,
            }
        }
    };
    let value = match polarity {
        Polarity::AsWritten => value,
        Polarity::Negated => -value,
    };
    Some((value, inclusive))
}
