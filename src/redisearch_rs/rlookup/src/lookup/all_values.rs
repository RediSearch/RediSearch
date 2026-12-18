/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The all-values key of a multi-value field: see [`RLookup::get_key_all_values`].

use super::{
    GET_KEY_FLAGS, RLookup, RLookupKey, RLookupKeyFlag, RLookupKeyFlags, RLookupOption,
    TRANSIENT_FLAGS,
};
use crate::{RLookupRow, bindings::FieldSpec};
use std::{
    borrow::Cow,
    ffi::{CStr, CString},
    ptr::NonNull,
};
use value::{SharedValue, Value};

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
    /// In a coordinator's lookup ([`RLookupOption::AllValuesFromShards`]) the key is
    /// unresolved: the coordinator requests it from the shards under its name, and
    /// each shard loads it (see [`Self::get_key_load_all_values`]), deciding
    /// whether the field is multi-value and not shadowed. The coordinator also
    /// requests the field's ordinary value, which stands in for a shard that does
    /// not answer the request (see [`Self::fill_unanswered_all_values`]).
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
        if self.options.contains(RLookupOption::AllValuesFromShards) {
            self.get_key_all_values_unresolved_slot(field_name)
        } else {
            self.get_key_all_values_loaded_slot(field_name, RLookupKeyFlag::Hidden.into())
        }
    }

    /// The all-values key of a lookup that loads documents, with `flags`: see
    /// [`Self::get_key_all_values`].
    fn get_key_all_values_loaded_slot(
        &mut self,
        field_name: &CStr,
        flags: RLookupKeyFlags,
    ) -> Option<(u16, bool)> {
        let cache = self.index_spec_cache.clone()?;
        let fs = cache.find_field(field_name).filter(|fs| fs.multiValue)?;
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

        self.get_or_push_all_values_key(all_values_key_name(field_name), |name| {
            let mut key = RLookupKey::new(
                name,
                flags
                    | RLookupKeyFlag::DocSrc
                    | RLookupKeyFlag::IsLoaded
                    | RLookupKeyFlag::AllValues,
            );
            key.update_from_field_spec(fs);
            // The sorting vector holds the values as stored only when it does not
            // normalize them (`ValAvailable`), as on every SORTABLE field of a JSON
            // index. Its entry is not yet the array this key holds, so the key is
            // still loaded, from the sorting vector.
            if !key.flags.contains(RLookupKeyFlag::ValAvailable) {
                key.flags.remove(RLookupKeyFlag::SvSrc);
            }
            key.flags.remove(RLookupKeyFlag::ValAvailable);
            key
        })
    }

    /// The all-values key of a coordinator: see [`Self::get_key_all_values`]. Whether
    /// a shard step's value of the same name shadows the field is left to the
    /// shards, which decline the request then.
    fn get_key_all_values_unresolved_slot(&mut self, field_name: &CStr) -> Option<(u16, bool)> {
        // Request the field's ordinary value too, unless a shard step already
        // provides it.
        if self.keys.find_slot(field_name).is_none() {
            self.get_key_read(Cow::Owned(field_name.to_owned()), RLookupKeyFlags::empty())?;
        }

        self.get_or_push_all_values_key(all_values_key_name(field_name), |name| {
            let flags =
                RLookupKeyFlag::Unresolved | RLookupKeyFlag::Hidden | RLookupKeyFlag::AllValues;
            RLookupKey::new(name, flags)
        })
    }

    /// The slot of the all-values key `name` and whether this call created it with
    /// `new_key`. `None` when an ordinary key happens to bear the name, or when the
    /// lookup has no room for another key.
    fn get_or_push_all_values_key(
        &mut self,
        name: Cow<'a, CStr>,
        new_key: impl FnOnce(Cow<'a, CStr>) -> RLookupKey<'a>,
    ) -> Option<(u16, bool)> {
        match self.keys.find_slot(&name) {
            Some(slot) => self
                .keys
                .get(slot)?
                .flags
                .contains(RLookupKeyFlag::AllValues)
                .then_some((slot, false)),
            None => self.keys.push(new_key(name)).map(|slot| (slot, true)),
        }
    }

    /// On a shard, the key that loads `name`, a coordinator's request for every
    /// value of the field behind [`ALL_VALUES_KEY_PREFIX`] (see
    /// [`Self::get_key_all_values`]): an [`RLookupKeyFlag::AllValues`] key for a
    /// multi-value field this lookup would read through its all-values key, with
    /// the same conditions. `None` otherwise, or when `name` was already requested,
    /// and the coordinator then uses the field's ordinary value.
    pub fn get_key_load_all_values(
        &mut self,
        name: &CStr,
        flags: RLookupKeyFlags,
    ) -> Option<&RLookupKey<'a>> {
        let slot = self.get_key_load_all_values_slot(name, flags)?;
        self.keys.get(slot)
    }

    /// FFI-facing variant of [`Self::get_key_load_all_values`] that preserves the
    /// allocation's raw-pointer provenance.
    #[doc(hidden)]
    pub fn get_key_load_all_values_ptr(
        &mut self,
        name: &CStr,
        flags: RLookupKeyFlags,
    ) -> Option<NonNull<RLookupKey<'a>>> {
        let slot = self.get_key_load_all_values_slot(name, flags)?;
        self.keys.get_ptr(slot)
    }

    fn get_key_load_all_values_slot(&mut self, name: &CStr, flags: RLookupKeyFlags) -> Option<u16> {
        let field_name = all_values_field_name(name)?;
        // The coordinator receives this key, so unlike GROUPBY's own it is not hidden.
        let flags = (flags & GET_KEY_FLAGS) & !TRANSIENT_FLAGS;
        let (slot, is_new) = self.get_key_all_values_loaded_slot(field_name, flags)?;
        is_new.then_some(slot)
    }

    /// On a coordinator, gives each all-values key that `row` lacks the field's
    /// ordinary value, which the coordinator requested too (see
    /// [`Self::get_key_all_values`]), as the field's one value. A shard leaves the
    /// key out for anything but a multi-value field, and so does one of an older
    /// version, during a rolling upgrade, which does not know the request.
    pub fn fill_unanswered_all_values(&self, row: &mut RLookupRow<'a>) {
        if !self.options.contains(RLookupOption::AllValuesFromShards) {
            return;
        }
        for key in self.keys.iter() {
            if !key.flags.contains(RLookupKeyFlag::AllValues) || row.get(key).is_some() {
                continue;
            }
            let Some(field_name) = all_values_field_name(key.name()) else {
                continue;
            };
            let value = self
                .keys
                .find_slot(field_name)
                .and_then(|slot| self.keys.get(slot))
                .and_then(|ordinary| row.get(ordinary))
                .cloned();
            // An array (FORMAT EXPAND's) is wrapped to stay one value.
            if let Some(value) = value {
                let value = if matches!(*value, Value::Array(_)) {
                    SharedValue::new_array([value])
                } else {
                    value
                };
                row.write_key(key, value);
            }
        }
    }
}

/// What the name of an [all-values key][RLookup::get_key_all_values] starts with,
/// followed by the field's name. A control character makes a clash with a
/// user-chosen name unlikely; a key that does clash is an ordinary key, which is
/// never taken for an all-values key.
const ALL_VALUES_KEY_PREFIX: u8 = 0x01;

/// Whether `name`, LOADed by a coordinator, requests every value of a field (see
/// [`RLookup::get_key_load_all_values`]).
pub fn is_all_values_request(name: &CStr) -> bool {
    all_values_field_name(name).is_some()
}

/// The field name in the [all-values key][RLookup::get_key_all_values] name `name`,
/// if it is one.
fn all_values_field_name(name: &CStr) -> Option<&CStr> {
    let bytes = name.to_bytes_with_nul();
    (bytes.first() == Some(&ALL_VALUES_KEY_PREFIX))
        .then(|| CStr::from_bytes_with_nul(&bytes[1..]).expect("a C string's tail is a C string"))
}

/// The name of the [all-values key][RLookup::get_key_all_values] of `field_name`.
fn all_values_key_name(field_name: &CStr) -> Cow<'static, CStr> {
    let mut name = Vec::with_capacity(field_name.count_bytes() + 1);
    name.push(ALL_VALUES_KEY_PREFIX);
    name.extend_from_slice(field_name.to_bytes());
    Cow::Owned(CString::new(name).expect("a C string has no interior nul"))
}
