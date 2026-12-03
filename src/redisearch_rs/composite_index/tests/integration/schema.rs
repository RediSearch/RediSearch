/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Which attribute lists make a schema.

use crate::util::{Numeric, Tag};
use composite_index::{CompositeIndex, KeyError, SlotKind};

#[test]
fn any_order_and_mix_of_attributes_is_a_schema() {
    let schemas: [&[SlotKind]; 6] = [
        &[Tag],
        &[Numeric],
        &[Tag, Tag, Numeric],
        &[Numeric, Tag],
        &[Numeric, Numeric, Tag, Tag],
        &[Tag, Numeric, Tag, Numeric],
    ];
    for kinds in schemas {
        let index = CompositeIndex::new(kinds, false).unwrap();
        assert!(index.shape().kinds().eq(kinds.iter().copied()), "{kinds:?}");
        assert_eq!(index.num_records(), 0);
    }
}

#[test]
fn a_schema_has_between_one_attribute_and_the_key_bytes() {
    assert_eq!(
        CompositeIndex::new(&[], false).unwrap_err(),
        KeyError::NoSlots
    );
    // 24 key bytes: six TAGs, three NUMERICs, or three TAGs and a NUMERIC.
    assert!(CompositeIndex::new(&[Tag; 6], false).is_ok());
    assert!(CompositeIndex::new(&[Numeric; 3], false).is_ok());
    assert!(CompositeIndex::new(&[Tag, Tag, Tag, Numeric], false).is_ok());
    // One byte more than a key holds.
    assert_eq!(
        CompositeIndex::new(&[Tag; 7], false).unwrap_err(),
        KeyError::TooLong
    );
    assert_eq!(
        CompositeIndex::new(&[Numeric, Numeric, Numeric, Tag], false).unwrap_err(),
        KeyError::TooLong
    );
}

#[test]
fn only_tag_attributes_have_a_dictionary() {
    let index = CompositeIndex::new(&[Tag, Numeric, Tag], false).unwrap();
    assert!(index.dictionary(0).is_some());
    assert!(index.dictionary(1).is_none());
    assert!(index.dictionary(2).is_some());
    assert!(index.dictionary(3).is_none());
}
