/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use numeric_filter::{Endpoint::*, Inclusivity::*, Polarity::*, parse_bound};

#[test]
fn parses_finite_bounds_without_changing_inclusivity() {
    assert_eq!(
        parse_bound(b"-12.5e+1", Lower, AsWritten),
        Some((-125., Inclusive))
    );
    assert_eq!(
        parse_bound(b"(.25E-1", Upper, Negated),
        Some((-0.025, Exclusive))
    );
    assert_eq!(parse_bound(b"1.", Upper, AsWritten), Some((1., Inclusive)));
    assert_eq!(parse_bound(b"(+3", Lower, AsWritten), Some((3., Exclusive)));
}

#[test]
fn distinguishes_empty_from_an_exclusive_zero_without_digits() {
    assert_eq!(parse_bound(b"", Lower, AsWritten), Some((0., Inclusive)));
    assert_eq!(parse_bound(b"(", Upper, AsWritten), Some((0., Exclusive)));
    assert_eq!(
        parse_bound(b"( \t", Upper, AsWritten),
        Some((0., Exclusive))
    );
}

#[test]
fn rejects_invalid_tokens_and_overflow() {
    for (case, input) in [
        ("sign without a number", b"+".as_slice()),
        ("two signs", b"+-3"),
        ("whitespace after sign", b"+ 3"),
        ("whitespace before parenthesis", b" (3"),
        ("incomplete exponent", b"3e+"),
        ("no mantissa", b"-."),
        ("hexadecimal", b"0x1p2"),
        ("positive overflow", b"1e309"),
        ("negative overflow", b"-1e309"),
        ("second opening parenthesis", b"((3"),
        ("non-ASCII byte", b"1\xff"),
        ("interior NUL", b"1\0suffix"),
    ] {
        assert_eq!(parse_bound(input, Upper, AsWritten), None, "{case}");
    }
}

#[test]
fn preserves_the_sign_of_underflow_and_zero() {
    for (case, input, polarity, expected) in [
        (
            "negative underflow",
            b"-1e-400".as_slice(),
            AsWritten,
            -0.0f64,
        ),
        ("negated zero", b"0", Negated, -0.0),
        ("negated negative zero", b"-0", Negated, 0.0),
    ] {
        assert_eq!(
            parse_bound(input, Lower, polarity).unwrap().0.to_bits(),
            expected.to_bits(),
            "{case}"
        );
    }
}

#[test]
fn accepts_infinity_only_in_the_direction_of_the_endpoint() {
    let inf = f64::INFINITY;
    for (case, endpoint, polarity, negative, positive) in [
        ("lower as written", Lower, AsWritten, Some(-inf), None),
        ("upper as written", Upper, AsWritten, None, Some(inf)),
        ("negated lower", Lower, Negated, None, Some(-inf)),
        ("negated upper", Upper, Negated, Some(inf), None),
    ] {
        for (input, expected) in [
            (b"-iNF".as_slice(), negative.map(|value| (value, Inclusive))),
            (b"Inf", positive.map(|value| (value, Inclusive))),
            (b"(+inF", positive.map(|value| (value, Exclusive))),
        ] {
            assert_eq!(
                parse_bound(input, endpoint, polarity),
                expected,
                "{case}: {input:?}"
            );
        }
    }
    assert!(parse_bound(b"Infinity", Upper, AsWritten).is_none());
    assert!(parse_bound(b"-infinity", Lower, AsWritten).is_none());
    assert!(parse_bound(b" +inf", Upper, AsWritten).is_none());
}

#[test]
fn accepts_complete_nan_spellings() {
    for (case, input, negative) in [
        ("mixed case", b"NaN".as_slice(), false),
        ("leading plus", b"+nan", false),
        ("empty payload", b"nan()", false),
        ("positive payload", b"+nan(a)", false),
        ("negative payload after space", b" -nAn(Aa_09)", true),
    ] {
        let (value, _) = parse_bound(input, Upper, AsWritten).unwrap();
        assert!(value.is_nan(), "{case}");
        assert_eq!(value.is_sign_negative(), negative, "{case}");
    }
    for (case, input) in [
        ("unterminated payload", b"nan(".as_slice()),
        ("suffix after payload", b"nan(a)x"),
        ("payload without NaN prefix", b"foo(a)"),
    ] {
        assert!(parse_bound(input, Upper, AsWritten).is_none(), "{case}");
    }
}

// Proptest's runner is not supported under Miri; the focused cases run there.
#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn round_trips_finite_values_with_either_range_side_and_polarity(
            value in proptest::num::f64::ANY.prop_filter("finite", |value| value.is_finite()),
            exclusive: bool,
            lower: bool,
            negate: bool,
        ) {
            let prefix = if exclusive { "(" } else { "" };
            let input = format!("{prefix}{value:e}");
            let endpoint = if lower { Lower } else { Upper };
            let polarity = if negate { Negated } else { AsWritten };
            let expected = if negate { -value } else { value };
            let (parsed, inclusive) = parse_bound(input.as_bytes(), endpoint, polarity).unwrap();
            prop_assert_eq!(parsed.to_bits(), expected.to_bits());
            prop_assert_eq!(inclusive, if exclusive { Exclusive } else { Inclusive });
        }

        #[test]
        fn accepts_whitespace_before_but_not_after_decimals(
            space in "[ \\t\\n\\x0b\\x0c\\r]{1,32}",
            value: i32,
        ) {
            let leading = format!("{space}{value:+}");
            let trailing = format!("{value:+}{space}");
            prop_assert_eq!(parse_bound(leading.as_bytes(), Lower, AsWritten), Some((f64::from(value), Inclusive)));
            prop_assert_eq!(parse_bound(trailing.as_bytes(), Lower, AsWritten), None);
        }

        #[test]
        fn rejects_overflow_for_either_endpoint_and_polarity(
            mantissa in 1i32..10,
            exponent in 309u32..100_000,
        ) {
            for coefficient in [mantissa, -mantissa] {
                let input = format!("{coefficient:+}e{exponent}");
                for endpoint in [Lower, Upper] {
                    for polarity in [AsWritten, Negated] {
                        prop_assert_eq!(parse_bound(input.as_bytes(), endpoint, polarity), None);
                    }
                }
            }
        }

        #[test]
        fn nan_payload_bytes_match_the_c_alphabet(prefix in "[A-Za-z0-9_]{0,16}", suffix in "[A-Za-z0-9_]{0,16}") {
            let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_";
            let mut input = format!("nan({prefix} {suffix})").into_bytes();
            for byte in u8::MIN..=u8::MAX {
                input[4 + prefix.len()] = byte;
                let is_nan = parse_bound(&input, Upper, AsWritten).map(|(value, _)| value.is_nan());
                prop_assert_eq!(is_nan, alphabet.contains(&byte).then_some(true), "payload byte: {}", byte);
            }
        }
    }
}
