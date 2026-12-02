/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ptr;

use crate::{FilterGeoReader, IndexReader, InvertedIndex, NumericFilter, numeric::Numeric};
use ffi::{
    GeoDistance_GEO_DISTANCE_FT, GeoDistance_GEO_DISTANCE_KM, GeoDistance_GEO_DISTANCE_M,
    GeoDistance_GEO_DISTANCE_MI, GeoFilter, IndexFlags_Index_StoreNumeric,
};
use geo::hash::{GEO_STEP_MAX, WGS84Coordinates, align_52bits, encode_wgs84};
use index_result::RSIndexResult;
use pretty_assertions::assert_eq;
use rqe_core::RS_INVALID_FIELD_INDEX;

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

    for (unit_type, radius) in [
        (GeoDistance_GEO_DISTANCE_KM, 0.02),
        (GeoDistance_GEO_DISTANCE_M, 20.0),
        (GeoDistance_GEO_DISTANCE_FT, 66.0),
        (GeoDistance_GEO_DISTANCE_MI, 0.012),
    ] {
        let geo_filter = GeoFilter {
            fieldIndex: RS_INVALID_FIELD_INDEX,
            lat: 0.0,
            lon: 0.0,
            radius,
            unitType: unit_type,
            numericFilters: ptr::null_mut(),
        };
        let filter = NumericFilter {
            geo_filter: ptr::from_ref(&geo_filter).cast(),
            ..Default::default()
        };
        let mut reader = FilterGeoReader::new(filter, index.reader());
        let mut result = RSIndexResult::build_numeric(0.0).build();

        for (id, metres) in [(10, 5.6), (12, 14.5)] {
            assert!(reader.next_record(&mut result).unwrap());
            assert_eq!(result.doc_id, id);
            let distance = result.as_numeric().unwrap();
            assert!(
                (distance - metres).abs() < 0.5,
                "expected {metres} m, got {distance} m"
            );
        }
        assert!(!reader.next_record(&mut result).unwrap());
        reader.reset();
        assert!(reader.seek_record(11, &mut result).unwrap());
        assert_eq!(result.doc_id, 12, "seek must skip the out-of-radius hit");
        assert!(!reader.seek_record(13, &mut result).unwrap());
    }
}
