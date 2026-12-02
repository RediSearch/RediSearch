/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::{FilterGeoReader, IndexReader, InvertedIndex, geo_distance_unit, numeric::Numeric};
use ffi::IndexFlags_Index_StoreNumeric;
use geo::RadiusFilter;
use geo::hash::{GEO_STEP_MAX, WGS84Coordinates, align_52bits, encode_wgs84};
use index_result::RSIndexResult;
use pretty_assertions::assert_eq;

#[test]
fn reading_filter_based_on_geo_filter() {
    // Put the rejected record between the two matches to exercise continued reading.
    let mut index = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    for (id, lon) in [(10, 0.00005), (11, 0.00025), (12, 0.00013)] {
        let point = WGS84Coordinates::from_f64(lon, 0.0).unwrap();
        let score = align_52bits(encode_wgs84(point, GEO_STEP_MAX)) as f64;
        index
            .add_record(&RSIndexResult::build_numeric(score).doc_id(id).build())
            .unwrap();
    }

    for (case, unit, radius) in [
        ("km", ffi::GeoDistance_GEO_DISTANCE_KM, 0.02),
        ("m", ffi::GeoDistance_GEO_DISTANCE_M, 20.0),
        ("ft", ffi::GeoDistance_GEO_DISTANCE_FT, 66.0),
        ("mi", ffi::GeoDistance_GEO_DISTANCE_MI, 0.012),
    ] {
        let filter = RadiusFilter::new(0.0, 0.0, radius, geo_distance_unit(unit)).expect(case);
        let mut reader = FilterGeoReader::new(filter, index.reader());
        let mut result = RSIndexResult::build_numeric(0.0).build();

        for (id, metres) in [(10, 5.6), (12, 14.5)] {
            assert!(reader.next_record(&mut result).expect(case), "{case}");
            assert_eq!(result.doc_id, id, "{case}");
            let distance = result.as_numeric().expect(case);
            assert!(
                (distance - metres).abs() < 0.5,
                "{case}: expected {metres} m, got {distance} m"
            );
        }
        assert!(!reader.next_record(&mut result).expect(case), "{case}");
        reader.reset();
        assert!(reader.seek_record(11, &mut result).expect(case), "{case}");
        assert_eq!(
            result.doc_id, 12,
            "{case}: seek must skip the out-of-radius hit"
        );
        assert!(!reader.seek_record(13, &mut result).expect(case), "{case}");
    }
}
