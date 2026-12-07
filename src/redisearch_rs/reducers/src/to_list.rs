/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The `TOLIST` reducer.

use bumpalo::Bump;
use dict::{OwnedDict, value_set::ValueSetType};
use rlookup::{RLookupKey, RLookupRow};
use value::{SharedValue, Value};

use crate::accumulator::Accumulator;

/// `TOLIST` of a property: its distinct values in the group, in dictionary
/// traversal order. An array contributes each of its elements instead of itself. Rows where
/// the property is missing are skipped.
pub struct ToList<'a> {
    key: &'a RLookupKey<'a>,
}

impl<'a> ToList<'a> {
    pub const fn new(key: &'a RLookupKey<'a>) -> Self {
        Self { key }
    }
}

impl Accumulator for ToList<'_> {
    type State<'arena> = OwnedDict<ValueSetType>;

    fn init(&self, _arena: &Bump) -> OwnedDict<ValueSetType> {
        OwnedDict::create()
    }

    fn add(&self, values: &mut OwnedDict<ValueSetType>, row: &RLookupRow<'_>) {
        let Some(value) = row.get(self.key) else {
            return;
        };
        match &**value {
            Value::Array(elements) => {
                for element in elements.iter() {
                    values.insert_key(element);
                }
            }
            _ => values.insert_key(value),
        }
    }

    fn finalize(&self, values: &OwnedDict<ValueSetType>) -> SharedValue {
        values.to_array()
    }
}
