/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use numeric_filter::{
    Bound, Inclusivity, Inclusivity::*, Side, Side::*, Sign, Sign::*, parse_bound,
};
use proptest::prelude::*;

fn endpoint(text: &[u8], side: Side, sign: Sign) -> (f64, Inclusivity) {
    let parsed = parse_bound(text, side, sign).unwrap();
    (parsed.value, parsed.inclusivity)
}

proptest::proptest! {
    // Miri isolation cannot access proptest's persistence files; cap trials for its time budget.
    #![proptest_config(if cfg!(miri) {
        ProptestConfig { cases: 4, failure_persistence: None, ..ProptestConfig::default() }
    } else {
        ProptestConfig::default()
    })]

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
    fn suffix_after_finite_bound_is_rejected(value in any::<i32>(), suffix in "[a-z:% ]{1,8}") {
        let text = format!("{value}.25{suffix}");
        prop_assert_eq!(parse_bound(text.as_bytes(), Upper, Keep), Err(text.as_bytes()));
    }

    #[test]
    fn rejected_bounds_preserve_raw_bytes(suffix in proptest::collection::vec(any::<u8>(), 0..64)) {
        let rejected = [&b"\xff"[..], &suffix].concat();
        let input = [&b"("[..], &rejected].concat();
        prop_assert_eq!(parse_bound(&input, Upper, Keep), Err(rejected.as_slice()));
    }
    #[test]
    fn exclusive_prefix_changes_only_that_endpoint(value in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
        let plain = format!("{value:e}");
        let open = format!("({plain}");
        for side in [Lower, Upper] {
            for sign in [Keep, Negate] {
                let (closed_value, closed) = endpoint(plain.as_bytes(), side, sign);
                let (open_value, open) = endpoint(open.as_bytes(), side, sign);
                prop_assert_eq!(closed, Inclusive);
                prop_assert_eq!(open, Exclusive);
                prop_assert_eq!(closed_value.to_bits(), open_value.to_bits());
            }
        }
    }

    #[test]
    fn accepts_nan_spellings_and_ascii_payloads(text in r"[+-]?[nN][aA][nN](\([A-Za-z0-9_]{0,8}\))?") {
        prop_assert!(endpoint(text.as_bytes(), Lower, Keep).0.is_nan());
    }

    #[test]
    fn rejects_malformed_nan_payloads(prefix in "[A-Za-z0-9_]{0,8}", bad in "[[:punct:]&&[^_]]", suffix in "[A-Za-z0-9_]{0,8}") {
        let text = format!("nAn({prefix}{bad}{suffix})");
        prop_assert_eq!(parse_bound(text.as_bytes(), Upper, Keep), Err(text.as_bytes()));
    }

    #[test]
    fn underflow_preserves_zero_sign(digit in 1..=9, exponent in 400..1000) {
        for (prefix, zero) in [("-", -0.0f64), ("+", 0.0), ("", 0.0)] {
            let text = format!("{prefix}{digit}e-{exponent}");
            prop_assert_eq!(endpoint(text.as_bytes(), Lower, Keep).0.to_bits(), zero.to_bits());
            prop_assert_eq!(endpoint(text.as_bytes(), Upper, Negate).0.to_bits(), (-zero).to_bits());
        }
    }

    #[test]
    fn overflowing_decimals_are_rejected(digit in 1..=9, exponent in 309..=999) {
        for sign in ["", "+", "-"] {
            let text = format!("{sign}{digit}e{exponent}");
            prop_assert_eq!(parse_bound(text.as_bytes(), Upper, Keep), Err(text.as_bytes()));
        }
    }
}

#[test]
fn infinity_spelling_depends_on_endpoint_and_sign() {
    for (name, side, sign, prefixes, value) in [
        ("lower", Lower, Keep, &["-"][..], f64::NEG_INFINITY),
        ("upper", Upper, Keep, &["", "+"][..], f64::INFINITY),
        (
            "negated lower",
            Lower,
            Negate,
            &["", "+"][..],
            f64::NEG_INFINITY,
        ),
        ("negated upper", Upper, Negate, &["-"][..], f64::INFINITY),
    ] {
        for i in ['i', 'I'] {
            for n in ['n', 'N'] {
                for f in ['f', 'F'] {
                    for prefix in ["", "+", "-"] {
                        let text = format!("{prefix}{i}{n}{f}");
                        let expected = if prefixes.contains(&prefix) {
                            Ok(Bound {
                                value,
                                inclusivity: Inclusive,
                            })
                        } else {
                            Err(text.as_bytes())
                        };
                        assert_eq!(
                            parse_bound(text.as_bytes(), side, sign),
                            expected,
                            "{name}: {text}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn exclusive_prefix_applies_to_infinity() {
    assert_eq!(
        endpoint(b"(-InF", Lower, Keep),
        (f64::NEG_INFINITY, Exclusive)
    );
    assert_eq!(endpoint(b"(+inf", Upper, Keep), (f64::INFINITY, Exclusive));
}

#[test]
fn rejects_nondecimal_and_overflowing_bounds() {
    for (name, text) in [
        ("positive overflow", &b"1.7976931348623159e308"[..]),
        ("negative overflow", &b"-1.7976931348623159e308"[..]),
        ("hexadecimal", &b"0x1p0"[..]),
        ("exponent without digits", &b"1e+"[..]),
        ("non-UTF-8 bytes", &b"\xff"[..]),
        ("non-ASCII whitespace", "\u{a0}2.5".as_bytes()),
        ("whitespace before infinity", &b" +inf"[..]),
        ("payload after infinity", &b"inf(x)"[..]),
        ("long infinity spelling", &b"infinity"[..]),
        ("suffix after payload", &b"nan(a)tail"[..]),
        ("unclosed payload", &b"nan(a"[..]),
    ] {
        assert_eq!(parse_bound(text, Upper, Keep), Err(text), "{name}");
    }
}

#[test]
fn accepts_finite_bounds_near_overflow() {
    assert_eq!(endpoint(b"1.7976931348623158e308", Upper, Keep).0, f64::MAX);
    assert_eq!(endpoint(b"0.1e309", Upper, Keep).0, 1.0e308);
}

#[test]
fn error_bytes_drop_only_first_parenthesis() {
    assert_eq!(parse_bound(b"((7", Upper, Keep), Err(b"(7".as_slice()));
}

#[test]
fn leading_ascii_space_and_empty_bounds() {
    assert_eq!(endpoint(b"", Lower, Keep), (0.0, Inclusive));
    assert_eq!(endpoint(b" \x0c\r\n", Lower, Keep), (0.0, Inclusive));
}

#[test]
fn leading_whitespace_before_nan_with_payload() {
    assert!(endpoint(b"\x0c -NaN(a_9Z)", Lower, Keep).0.is_nan());
}
