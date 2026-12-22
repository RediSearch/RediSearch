/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The all-values key of a multi-value field: see [`RLookup::get_key_all_values`].

use super::{RLookup, RLookupKey, RLookupKeyFlag};
use crate::bindings::FieldSpec;
use std::{
    borrow::Cow,
    ffi::{CStr, CString},
    ptr::NonNull,
};

impl<'a> RLookup<'a> {
    /// The hidden key holding every value of the multi-value field `field_name` as
    /// an array, and whether this call created it, in which case the caller must
    /// have it loaded.
    ///
    /// GROUPBY and the reducers read a multi-value field through this key rather
    /// than the field's own, so the other steps of a query keep seeing the field as
    /// before. The key is [`RLookupKeyFlag::AllValues`]. For a SORTABLE field it is
    /// read from the sorting vector, which holds every value as stored, and
    /// otherwise loaded from the document.
    ///
    /// `None` when `field_name` should resolve as usual instead:
    /// - it is not a multi-value field: one whose JSON path can match several
    ///   values (the field spec's `multiValue`);
    /// - an earlier step put a value of its own under that name, such as an
    ///   `APPLY` result or a `LOAD` alias of another field;
    /// - the lookup has no room for another key, which resolving as usual
    ///   reports.
    pub fn get_key_all_values(&mut self, field_name: &CStr) -> Option<(&RLookupKey<'a>, bool)> {
        let (slot, is_new) = self.get_key_all_values_slot(field_name)?;
        Some((self.keys.get(slot)?, is_new))
    }

    /// FFI-facing variant of [`Self::get_key_all_values`] that preserves the
    /// allocation's raw-pointer provenance.
    #[doc(hidden)]
    pub fn get_key_all_values_ptr(
        &mut self,
        field_name: &CStr,
    ) -> Option<(NonNull<RLookupKey<'a>>, bool)> {
        let (slot, is_new) = self.get_key_all_values_slot(field_name)?;
        Some((self.keys.get_ptr(slot)?, is_new))
    }

    fn get_key_all_values_slot(&mut self, field_name: &CStr) -> Option<(u16, bool)> {
        let fs = self
            .index_spec_cache
            .as_ref()?
            .find_field(field_name)
            .filter(|fs| fs.multiValue)?;
        // Safety: the spec cache owns its fields and their name buffers.
        let path = unsafe { FieldSpec::from_raw(fs) }
            .field_path()
            .secret_value();

        // A key of the same name that is not this field's own holds a value an
        // earlier step produced, which must be used instead.
        if let Some(slot) = self.keys.find_slot(field_name) {
            let key = self.keys.get(slot)?;
            let is_the_field = key.flags.contains(RLookupKeyFlag::SchemaSrc)
                && key.path().as_deref() == Some(path);
            if !is_the_field {
                return None;
            }
        }

        let name = all_values_key_name(field_name);
        if let Some(slot) = self.keys.find_slot(&name) {
            let key = self.keys.get(slot)?;
            return key
                .flags
                .contains(RLookupKeyFlag::AllValues)
                .then_some((slot, false));
        }

        let mut key = RLookupKey::new(
            name,
            RLookupKeyFlag::DocSrc
                | RLookupKeyFlag::IsLoaded
                | RLookupKeyFlag::Hidden
                | RLookupKeyFlag::AllValues,
        );
        key.update_from_field_spec(fs);
        // The sorting vector holds the values as stored only when it does not
        // normalize them (`ValAvailable`), as on every SORTABLE field of a JSON
        // index. Its entry is not yet the array this key holds, so the key is still
        // loaded, from the sorting vector.
        if !key.flags.contains(RLookupKeyFlag::ValAvailable) {
            key.flags.remove(RLookupKeyFlag::SvSrc);
        }
        key.flags.remove(RLookupKeyFlag::ValAvailable);
        self.keys.push(key).map(|slot| (slot, true))
    }
}

/// What the name of an [all-values key][RLookup::get_key_all_values] starts with,
/// followed by the field's name. A control character makes a clash with a
/// user-chosen name unlikely; a key that does clash is an ordinary key, which is
/// never taken for an all-values key.
const ALL_VALUES_KEY_PREFIX: u8 = 0x01;

/// The name of the [all-values key][RLookup::get_key_all_values] of `field_name`.
fn all_values_key_name(field_name: &CStr) -> Cow<'static, CStr> {
    let mut name = Vec::with_capacity(field_name.count_bytes() + 1);
    name.push(ALL_VALUES_KEY_PREFIX);
    name.extend_from_slice(field_name.to_bytes());
    Cow::Owned(CString::new(name).expect("a C string has no interior nul"))
}
