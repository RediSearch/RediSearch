/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use geo::hash::{GEO_STEP_MAX, WGS84Coordinates, align_52bits, decode_to_lon_lat, encode_wgs84};
use geo::{DistanceUnit, InvalidRadiusFilter, RadiusFilter};

const METRES: Option<DistanceUnit> = Some(DistanceUnit::Metres);

#[test]
fn unit_spellings_are_case_insensitive() {
    for (name, unit) in [
        (b"km".as_slice(), DistanceUnit::Kilometres),
        (b"m", DistanceUnit::Metres),
        (b"ft", DistanceUnit::Feet),
        (b"mi", DistanceUnit::Miles),
    ] {
        for mask in 0..(1 << name.len()) {
            let spelling: Vec<_> = name
                .iter()
                .enumerate()
                .map(|(i, &b)| {
                    if (mask & (1 << i)) != 0 {
                        b.to_ascii_uppercase()
                    } else {
                        b
                    }
                })
                .collect();
            assert_eq!(DistanceUnit::parse(&spelling), Some(unit), "{spelling:?}");
        }
    }
}

#[test]
fn unit_names_render_in_lowercase() {
    for (unit, name) in [
        (DistanceUnit::Kilometres, "km"),
        (DistanceUnit::Metres, "m"),
        (DistanceUnit::Feet, "ft"),
        (DistanceUnit::Miles, "mi"),
    ] {
        assert_eq!(unit.as_str(), name, "{unit:?}");
    }
}

#[test]
fn unknown_unit_names_are_rejected() {
    assert_eq!(DistanceUnit::parse(b"miles"), None);
    assert_eq!(DistanceUnit::parse(b"\xff"), None);
}

#[test]
fn literal_unit_uses_a_short_c_string_prefix() {
    assert_eq!(
        DistanceUnit::parse_literal(b"KM\0abcdefghijkl"),
        Some(DistanceUnit::Kilometres)
    );
    assert_eq!(DistanceUnit::parse_literal(b"KM\0abcdefghijklm"), None);
    assert_eq!(DistanceUnit::parse_literal(b""), None);
}

#[test]
fn validation_checks_unit_then_coordinates_then_radius() {
    assert_eq!(
        RadiusFilter::new(45.0, 91.0, -2.0, None).unwrap_err(),
        InvalidRadiusFilter::Unit
    );
    assert_eq!(
        RadiusFilter::new(45.0, 91.0, -2.0, METRES).unwrap_err(),
        InvalidRadiusFilter::Coordinates
    );
    assert_eq!(
        RadiusFilter::new(45.0, 89.0, -0.0, METRES).unwrap_err(),
        InvalidRadiusFilter::Radius
    );
}

#[test]
fn coordinate_limits_are_inclusive() {
    for (name, sign) in [("north-east", 1.0), ("south-west", -1.0)] {
        assert!(
            RadiusFilter::new(sign * 180.0, sign * 90.0, 1.0, METRES).is_ok(),
            "{name}"
        );
        assert_eq!(
            RadiusFilter::new(sign * 180.0_f64.next_up(), 12.0, 1.0, METRES).unwrap_err(),
            InvalidRadiusFilter::Coordinates,
            "{name}: longitude"
        );
        assert_eq!(
            RadiusFilter::new(24.0, sign * 90.0_f64.next_up(), 1.0, METRES).unwrap_err(),
            InvalidRadiusFilter::Coordinates,
            "{name}: latitude"
        );
    }
}

#[test]
fn infinite_center_is_rejected() {
    assert_eq!(
        RadiusFilter::new(f64::INFINITY, 12.0, 1.0, METRES).unwrap_err(),
        InvalidRadiusFilter::Coordinates
    );
}

#[test]
fn decoded_distance_is_measured_in_metres() {
    let point = WGS84Coordinates::from_f64(2.015, 0.0).unwrap();
    let score = align_52bits(encode_wgs84(point, GEO_STEP_MAX)) as f64;
    let (distance, inside) = RadiusFilter::new(2.0, 0.0, 1600.0, METRES)
        .unwrap()
        .measure(score)
        .unwrap();
    // A 0.015° equatorial arc is about 1668.4 m before geohash rounding.
    assert!((distance - 1668.4).abs() < 0.5, "{distance}");
    assert!(!inside);
}

#[test]
fn finite_radius_membership_uses_the_selected_unit() {
    let point = WGS84Coordinates::from_f64(2.015, 0.0).unwrap();
    let score = align_52bits(encode_wgs84(point, GEO_STEP_MAX)) as f64;
    // The point is about 1668 m away: between 1.6 and 1.7 km,
    // 5400 and 5500 ft, or 1 and 1.1 mi.
    for (unit, below, above) in [
        (DistanceUnit::Kilometres, 1.6, 1.7),
        (DistanceUnit::Metres, 1600.0, 1700.0),
        (DistanceUnit::Feet, 5400.0, 5500.0),
        (DistanceUnit::Miles, 1.0, 1.1),
    ] {
        for (radius, inside) in [(below, false), (above, true)] {
            let filter = RadiusFilter::new(2.0, 0.0, radius, Some(unit)).unwrap();
            assert_eq!(
                filter.measure(score).unwrap().1,
                inside,
                "{radius} {unit:?}"
            );
        }
    }
}

#[test]
fn zero_distance_is_included_at_a_radius_that_rounds_to_zero() {
    let point = WGS84Coordinates::from_f64(2.015, 0.0).unwrap();
    let hash = encode_wgs84(point, GEO_STEP_MAX);
    let score = align_52bits(hash) as f64;
    // The smallest positive radius in feet rounds to exactly zero metres.
    let (lon, lat) = decode_to_lon_lat(hash);
    let at_center = RadiusFilter::new(
        lon.into_inner(),
        lat.into_inner(),
        f64::from_bits(1),
        Some(DistanceUnit::Feet),
    )
    .unwrap();
    assert_eq!(at_center.measure(score), Some((0.0, true)));
}

#[test]
fn nonfinite_center_cannot_match_a_score() {
    for (name, lon, lat) in [
        ("NaN longitude", f64::NAN, 12.0),
        ("NaN latitude", 24.0, f64::NAN),
    ] {
        assert_eq!(
            RadiusFilter::new(lon, lat, 1.0, METRES)
                .unwrap()
                .measure(0.0),
            None,
            "{name}"
        );
    }
}

// Proptest needs runtime facilities unavailable under Miri.
#[cfg(not(miri))]
mod generated {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn centers_outside_coordinate_limits_are_rejected(lon in 180.0_f64.next_up()..=1000.0,
                lat in 90.0_f64.next_up()..=1000.0) {
            for (name, x, y) in [("west", -lon, 12.0), ("east", lon, 12.0),
                ("south", 24.0, -lat), ("north", 24.0, lat)] {
                prop_assert_eq!(RadiusFilter::new(x, y, 1.0, METRES).unwrap_err(), InvalidRadiusFilter::Coordinates, "{}", name);
            }
        }

        #[test]
        fn infinite_radius_matches_every_score(score in 0u64..(1u64 << 52)) {
            let filter = RadiusFilter::new(2.0, 3.0, f64::INFINITY, METRES).unwrap();
            prop_assert!(filter.measure(score as f64).unwrap().1);
        }

        #[test]
        fn nan_radius_matches_no_score(score in 0u64..(1u64 << 52)) {
            let filter = RadiusFilter::new(2.0, 3.0, f64::NAN, METRES).unwrap();
            prop_assert!(!filter.measure(score as f64).unwrap().1);
        }

        #[test]
        fn valid_centres_can_measure_any_geohash(lon in -180.0..=180.0, lat in -90.0..=90.0,
                score in 0u64..(1u64 << 52)) {
            let filter = RadiusFilter::new(lon, lat, 1.0, METRES).unwrap();
            let (distance, _) = filter.measure(score as f64).unwrap();
            prop_assert!(distance.is_finite() && distance >= 0.0);
        }

        #[test]
        fn decoded_distance_is_included_at_the_radius(lon in -180.0..=180.0, lat in -90.0..=90.0,
                score in 0u64..(1u64 << 52)) {
            let score = score as f64;
            let distance = RadiusFilter::new(lon, lat, 1.0, METRES).unwrap().measure(score).unwrap().0;
            prop_assume!(distance > f64::from_bits(1));
            for (radius, inside) in [(distance, true), (distance.next_down(), false)] {
                let actual = RadiusFilter::new(lon, lat, radius, METRES).unwrap().measure(score);
                prop_assert_eq!(actual, Some((distance, inside)));
            }
        }

        #[test]
        fn distance_units_scale_radii_in_metres(score in 0u64..(1u64 << 52)) {
            let score = score as f64;
            let distance = RadiusFilter::new(2.0, 3.0, 1.0, METRES).unwrap().measure(score).unwrap().0;
            prop_assume!(distance > 0.0);
            // Locate the membership boundary using the legacy conversion factors, not `to_metres`.
            for (unit, boundary) in [(DistanceUnit::Kilometres, distance / 1_000.0),
                (DistanceUnit::Feet, distance * (10_000.0 / 3048.0)),
                (DistanceUnit::Miles, distance * (100.0 / 160934.0))] {
                for (radius, inside) in [(boundary * (1.0 - 1e-12), false), (boundary * (1.0 + 1e-12), true)] {
                    let found = RadiusFilter::new(2.0, 3.0, radius, Some(unit)).unwrap().measure(score).unwrap().1;
                    prop_assert_eq!(found, inside, "{:?}: radius {}", unit, radius);
                }
            }
        }
    }
}
