/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use decorum::R64;

use crate::hash::{GEO_LONG_MAX, GEO_STEP_MAX, GeoHashBits, decode_to_lon_lat, haversine_distance};

// GEO queries accept polar latitudes, even though the geohash index does not.
const MAX_QUERY_LATITUDE: f64 = 90.0;

/// A supported unit for a GEO query radius.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceUnit {
    Kilometres,
    Metres,
    Feet,
    Miles,
}

impl DistanceUnit {
    /// Parse a complete unit name without regard to ASCII case.
    pub fn parse(name: &[u8]) -> Option<Self> {
        [Self::Kilometres, Self::Metres, Self::Feet, Self::Miles]
            .into_iter()
            .find(|unit| name.eq_ignore_ascii_case(unit.as_str().as_bytes()))
    }

    /// Parse a query unit of at most 15 bytes, stopping at the first NUL.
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
        let metres_per_unit = match self {
            Self::Kilometres => 1000.0,
            Self::Metres => 1.0,
            Self::Feet => 0.3048,
            Self::Miles => 1609.34,
        };
        radius * metres_per_unit
    }
}

/// A GEO filter validation error. An invalid unit is reported before invalid
/// coordinates, and invalid coordinates before an invalid radius.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRadiusFilter {
    #[error("Invalid GeoFilter unit")]
    Unit,
    #[error("Invalid GeoFilter lat/lon")]
    Coordinates,
    #[error("Invalid GeoFilter radius")]
    Radius,
}

/// A GEO query's center and radius in metres.
#[derive(Clone, Copy, Debug)]
pub struct RadiusFilter {
    center: Option<(R64, R64)>,
    radius_metres: f64,
}

impl RadiusFilter {
    /// Validate a GEO filter and convert its radius to metres.
    pub fn new(
        lon: f64,
        lat: f64,
        radius: f64,
        unit: Option<DistanceUnit>,
    ) -> Result<Self, InvalidRadiusFilter> {
        let unit = unit.ok_or(InvalidRadiusFilter::Unit)?;
        if lat.abs() > MAX_QUERY_LATITUDE || lon.abs() > GEO_LONG_MAX {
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

    /// Decode a stored geohash score and report its distance from the center
    /// in metres and whether it falls within the radius, including equality.
    /// Return [`None`] if a center coordinate is NaN.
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
