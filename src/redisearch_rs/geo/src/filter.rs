/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use decorum::R64;

use crate::hash::{GEO_STEP_MAX, GeoHashBits, decode_to_lon_lat, haversine_distance};

/// A supported unit for a GEO query radius.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceUnit {
    /// Kilometres.
    Kilometres,
    /// Metres.
    Metres,
    /// Feet.
    Feet,
    /// Miles.
    Miles,
}

impl DistanceUnit {
    /// Parse a complete unit name without regard to ASCII case.
    pub fn parse(name: &[u8]) -> Option<Self> {
        [Self::Kilometres, Self::Metres, Self::Feet, Self::Miles]
            .into_iter()
            .find(|unit| name.eq_ignore_ascii_case(unit.as_str().as_bytes()))
    }

    /// Parse an inline unit token, which must fit in the query parser's
    /// 16-byte buffer including its NUL terminator.
    pub fn parse_literal(token: &[u8]) -> Option<Self> {
        if token.len() >= 16 {
            return None;
        }
        token.split(|&byte| byte == 0).next().and_then(Self::parse)
    }

    /// Return the canonical spelling used by query explanations.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Kilometres => "km",
            Self::Metres => "m",
            Self::Feet => "ft",
            Self::Miles => "mi",
        }
    }

    /// Convert a radius in this unit to metres.
    pub fn to_metres(self, radius: f64) -> f64 {
        radius
            * match self {
                Self::Kilometres => 1000.0,
                Self::Metres => 1.0,
                Self::Feet => 0.3048,
                Self::Miles => 1609.34,
            }
    }
}

/// The first invalid component of a GEO query filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRadiusFilter {
    /// The distance unit was not recognized.
    #[error("Invalid GeoFilter unit")]
    Unit,
    /// The longitude or latitude is outside the query syntax bounds.
    #[error("Invalid GeoFilter lat/lon")]
    Coordinates,
    /// The radius is zero or negative.
    #[error("Invalid GeoFilter radius")]
    Radius,
}

/// A syntactically valid GEO radius query, ready to test encoded points.
///
/// The query syntax does not require a center that can be indexed. An
/// unmeasurable center or a NaN radius cannot match any points.
#[derive(Clone, Copy, Debug)]
pub struct RadiusFilter {
    center: Option<(R64, R64)>,
    radius_metres: f64,
}

impl RadiusFilter {
    /// Validate the unit, center (longitude first) and radius, in that order.
    /// Query syntax uses geographic bounds, not the narrower geohash bounds.
    pub fn new(
        lon: f64,
        lat: f64,
        radius: f64,
        unit: Option<DistanceUnit>,
    ) -> Result<Self, InvalidRadiusFilter> {
        let unit = unit.ok_or(InvalidRadiusFilter::Unit)?;
        if lat.abs() > 90.0 || lon.abs() > 180.0 {
            return Err(InvalidRadiusFilter::Coordinates);
        }
        if radius <= 0.0 {
            return Err(InvalidRadiusFilter::Radius);
        }
        Ok(Self {
            center: R64::try_new(lon).ok().zip(R64::try_new(lat).ok()),
            radius_metres: unit.to_metres(radius),
        })
    }

    /// Return the measured distance in metres and whether it is within the
    /// radius (inclusive), or [`None`] when the center cannot be measured.
    pub fn measure(self, score: f64) -> Option<(f64, bool)> {
        let (lon, lat) = self.center?;
        let (point_lon, point_lat) = decode_to_lon_lat(GeoHashBits {
            bits: score as u64,
            step: GEO_STEP_MAX,
        });
        let distance = haversine_distance(lon, lat, point_lon, point_lat);
        Some((distance, distance <= self.radius_metres))
    }
}
