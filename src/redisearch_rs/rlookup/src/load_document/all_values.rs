/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The value of an [all-values key][crate::RLookup::get_key_all_values]: an array
//! of a field's values, built from the document's matches or from the sorting
//! vector.

use crate::{RLookupKey, RLookupRow};
use value::{SharedValue, Value};

/// Adds a match of the field's path to `values`: nothing for a null, and for a
/// match that is itself an array (`$.items[*].tags` on one item) its non-null
/// elements, as the index does when it indexes the match.
pub(super) fn push_match(values: &mut Vec<SharedValue>, value: SharedValue) {
    match &*value {
        Value::Null => {}
        Value::Array(elements) => values.extend(
            elements
                .iter()
                .filter(|element| !matches!(***element, Value::Null))
                .cloned(),
        ),
        _ => values.push(value),
    }
}

/// Writes the value of the all-values key `key` from `row`'s sorting vector, which
/// holds the field's values as stored (see [`crate::RLookup::get_key_all_values`]),
/// so the document is not opened. Writes nothing when the document has no
/// value there.
pub(super) fn load_from_sorting_vector(key: &RLookupKey, row: &mut RLookupRow) {
    let Some(cached) = row
        .sorting_vector()
        .get(usize::from(key.svidx))
        .filter(|cached| !cached.is_null_static())
    else {
        return;
    };
    let values = from_sorting_vector(cached);
    row.write_key(key, values);
}

/// The values a sorting vector entry holds. A document with several matches
/// stored them all, the third element of a [`Value::Trio`]; one with a single
/// match stored that match alone.
fn from_sorting_vector(cached: &SharedValue) -> SharedValue {
    let Value::Trio(trio) = cached.fully_dereferenced_ref() else {
        return SharedValue::new_array([cached.clone()]);
    };
    let mut values = Vec::new();
    if let Value::Array(matches) = &**trio.right() {
        for value in matches.iter() {
            push_match(&mut values, value.clone());
        }
    }
    SharedValue::new_array(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use value::Trio;

    fn string(s: &str) -> SharedValue {
        SharedValue::new_string(s.as_bytes().to_vec())
    }

    fn several(matches: Vec<SharedValue>) -> SharedValue {
        let first = matches[0].clone();
        SharedValue::new(Value::Trio(Trio::new(
            first,
            string("<json>"),
            SharedValue::new_array(matches),
        )))
    }

    fn strings(value: &SharedValue) -> Vec<String> {
        let Value::Array(values) = &**value else {
            panic!("expected an array, got {value:?}");
        };
        values
            .iter()
            .map(|value| match &**value {
                Value::String(s) => std::str::from_utf8(s.as_bytes()).unwrap().to_owned(),
                Value::Number(n) => n.to_string(),
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_single_match_is_the_one_value() {
        assert_eq!(strings(&from_sorting_vector(&string("Cat"))), ["Cat"]);
        let number = from_sorting_vector(&SharedValue::new_num(5.0));
        assert_eq!(strings(&number), ["5"]);
    }

    #[test]
    fn several_matches_are_every_value_as_stored() {
        let cached = several(vec![
            string("Cat"),
            SharedValue::null_static(),
            string("dog"),
        ]);
        assert_eq!(strings(&from_sorting_vector(&cached)), ["Cat", "dog"]);
    }

    #[test]
    fn a_match_that_is_an_array_gives_its_elements() {
        let inner =
            SharedValue::new_array([string("fox"), SharedValue::null_static(), string("bat")]);
        let cached = several(vec![string("cat"), inner]);
        assert_eq!(
            strings(&from_sorting_vector(&cached)),
            ["cat", "fox", "bat"]
        );
    }
}
