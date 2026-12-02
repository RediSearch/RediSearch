/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use numeric_filter::{Side, Side::*, Sign, Sign::*, parse_bound};

// The generated tests below only run outside Miri's isolation.
#[cfg(not(miri))]
use proptest::prelude::*;

fn endpoint(text: &[u8], side: Side, sign: Sign) -> (f64, bool) {
    let parsed = parse_bound(text, side, sign).unwrap();
    (parsed.value, parsed.exclusive)
}

// Proptest uses randomness and filesystem persistence outside Miri's isolation.
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    fn signed_decimal_bounds_round_to_binary64(value in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
        for text in [format!("{value:e}"), format!("{value:.17e}")] {
            prop_assert_eq!(endpoint(text.as_bytes(), Lower, Keep).0.to_bits(), value.to_bits());
            prop_assert_eq!(endpoint(text.as_bytes(), Upper, Negate).0.to_bits(), (-value).to_bits());
        }
    }

    #[test]
    fn leading_ascii_whitespace_preserves_finite_value(prefix in "[ \t\n\u{b}\u{c}\r]{0,8}", value in any::<i32>()) {
        let text = format!("{prefix}{value}");
        prop_assert_eq!(endpoint(text.as_bytes(), Lower, Keep).0, f64::from(value));
    }

    #[test]
    fn suffix_after_finite_bound_is_rejected(value in any::<i32>(), suffix in "[q:% ]{1,8}") {
        let text = format!("{value}{suffix}");
        prop_assert_eq!(parse_bound(text.as_bytes(), Upper, Keep), Err(text.as_bytes()));
    }

    #[test]
    fn arbitrary_bound_bytes_do_not_panic(text in proptest::collection::vec(any::<u8>(), 0..64)) {
        for side in [Lower, Upper] {
            for sign in [Keep, Negate] {
                let _ = parse_bound(&text, side, sign);
            }
        }
    }
    #[test]
    fn exclusive_prefix_changes_only_that_endpoint(value in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
        let plain = format!("{value:e}");
        let open = format!("({plain}");
        for side in [Lower, Upper] {
            for sign in [Keep, Negate] {
                let (closed_value, closed_exclusive) = endpoint(plain.as_bytes(), side, sign);
                let (open_value, open_exclusive) = endpoint(open.as_bytes(), side, sign);
                prop_assert!(!closed_exclusive);
                prop_assert!(open_exclusive);
                prop_assert_eq!(closed_value.to_bits(), open_value.to_bits());
            }
        }
    }
}

#[test]
fn infinity_spelling_depends_on_endpoint_and_sign() {
    for (name, text, side, sign, value) in [
        ("lower", "-InF", Lower, Keep, f64::NEG_INFINITY),
        ("upper", "+InF", Upper, Keep, f64::INFINITY),
        ("negated lower", "inf", Lower, Negate, f64::NEG_INFINITY),
        ("negated upper", "-INF", Upper, Negate, f64::INFINITY),
    ] {
        assert_eq!(
            parse_bound(text.as_bytes(), side, sign).unwrap().value,
            value,
            "{name}"
        );
    }
    for (name, text, side, sign) in [
        ("positive lower", "+inf", Lower, Keep),
        ("negative upper", "-inf", Upper, Keep),
        ("negated negative lower", "-inf", Lower, Negate),
        ("negated positive upper", "+inf", Upper, Negate),
        ("long infinity spelling", "-infinity", Lower, Keep),
    ] {
        assert_eq!(
            parse_bound(text.as_bytes(), side, sign),
            Err(text.as_bytes()),
            "{name}"
        );
    }
}

#[test]
fn rejects_nondecimal_and_overflowing_bounds() {
    for (name, text) in [
        ("positive overflow", &b"1e999"[..]),
        ("negative overflow", &b"-1e999"[..]),
        ("decimal suffix", &b"1.25tail"[..]),
        ("hexadecimal", &b"0x1p0"[..]),
        ("exponent without digits", &b"1e+"[..]),
        ("non-UTF-8 bytes", &b"\xff"[..]),
    ] {
        assert_eq!(parse_bound(text, Upper, Keep), Err(text), "{name}");
    }
}

#[test]
fn error_bytes_drop_only_first_parenthesis() {
    assert_eq!(parse_bound(b"((7", Upper, Keep), Err(b"(7".as_slice()));
}

#[test]
fn leading_ascii_space_and_empty_bounds() {
    assert_eq!(endpoint(b"", Lower, Keep), (0.0, false));
    assert_eq!(endpoint(b" \x0c\r\n", Lower, Keep), (0.0, false));
}

#[test]
fn trailing_whitespace_is_rejected() {
    assert_eq!(parse_bound(b"2.5 ", Upper, Keep), Err(b"2.5 ".as_slice()));
}

#[test]
fn non_ascii_whitespace_is_rejected() {
    assert_eq!(
        parse_bound("\u{a0}2.5".as_bytes(), Upper, Keep),
        Err("\u{a0}2.5".as_bytes())
    );
}

#[test]
fn whitespace_before_infinity_is_rejected() {
    assert_eq!(parse_bound(b" +inf", Upper, Keep), Err(b" +inf".as_slice()));
}

#[test]
fn accepts_nan_spellings_and_ascii_payloads() {
    for (name, text) in [
        ("mixed case", "nAn"),
        ("leading ASCII space", " -NAN"),
        ("positive sign with payload", "+NaN(a_9Z)"),
        ("empty payload", "nan()"),
    ] {
        assert!(endpoint(text.as_bytes(), Lower, Keep).0.is_nan(), "{name}");
    }
}

#[test]
fn rejects_malformed_nan_payloads() {
    for (name, text) in [
        ("payload after infinity", "inf(x)"),
        ("non-alphanumeric payload", "nan(a-b)"),
        ("suffix after payload", "nan(a)tail"),
        ("unclosed payload", "nan(a"),
    ] {
        assert_eq!(
            parse_bound(text.as_bytes(), Upper, Keep),
            Err(text.as_bytes()),
            "{name}"
        );
    }
}

#[test]
fn underflow_preserves_zero_sign() {
    assert_eq!(
        endpoint(b"-1e-999", Lower, Keep).0.to_bits(),
        (-0.0f64).to_bits()
    );
}

#[test]
fn negating_negative_zero_gives_positive_zero() {
    assert_eq!(endpoint(b"-0", Lower, Negate).0.to_bits(), 0.0f64.to_bits());
}
