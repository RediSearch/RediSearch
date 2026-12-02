/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{hint::black_box, ptr};

use criterion::{Criterion, criterion_group, criterion_main};
use geo::hash::{GEO_STEP_MAX, WGS84Coordinates, align_52bits, encode_wgs84};
use geo::{DistanceUnit, RadiusFilter};
use redisearch_rs as _;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn radius_filter(c: &mut Criterion) {
    let (lon, lat, radius) = (12.0, 24.0, 3.0);
    let rust = RadiusFilter::new(lon, lat, radius, Some(DistanceUnit::Kilometres))
        .expect("the benchmark uses a valid GEO filter");
    let original = ffi::GeoFilter {
        fieldIndex: 0,
        lon,
        lat,
        radius,
        unitType: ffi::GeoDistance_GEO_DISTANCE_KM,
        numericFilters: ptr::null_mut(),
    };
    for (scenario, point_lon) in [("inside", 12.01), ("outside", 12.1)] {
        let point = WGS84Coordinates::from_f64(point_lon, lat)
            .expect("the benchmark point must be indexable");
        let score = align_52bits(encode_wgs84(point, GEO_STEP_MAX)) as f64;
        let mut group = c.benchmark_group(scenario);
        group.bench_function("c", |b| {
            b.iter(|| {
                let mut distance = 0.0;
                // SAFETY: `original` is a live, valid filter and `distance` is writable.
                let inside = unsafe {
                    ffi::isWithinRadius(black_box(&original), black_box(score), &mut distance)
                };
                black_box((distance, inside != 0))
            })
        });
        group.bench_function("rust", |b| {
            b.iter(|| black_box(black_box(rust).measure(black_box(score))))
        });
    }
}

criterion_group!(benches, radius_filter);
criterion_main!(benches);
