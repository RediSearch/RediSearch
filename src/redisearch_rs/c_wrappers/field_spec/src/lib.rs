/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Safe wrapper around [`ffi::FieldSpec`].

use composite_index::CompositeIndex;
use enumflags2::BitFlags;
use enumflags2::bitflags;
use hidden_string::HiddenString;
use numeric_range_tree::NumericRangeTree;
#[cfg(feature = "unittest")]
use std::ffi::CStr;
use std::fmt;
#[cfg(feature = "unittest")]
use std::mem::MaybeUninit;

// TODO [MOD-10333] remove once FieldSpec is ported to Rust
#[bitflags]
#[repr(u32)] // should be c_unit
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum FieldSpecOption {
    Sortable = 0x01,
    NoStemming = 0x02,
    NotIndexable = 0x04,
    Phonetics = 0x08,
    Dynamic = 0x10,
    Unf = 0x20,
    WithSuffixTrie = 0x40,
    UndefinedOrder = 0x80,
    IndexEmpty = 0x100,   // Index empty values (i.e., empty strings)
    IndexMissing = 0x200, // Index missing values (non-existing field)
}
pub type FieldSpecOptions = BitFlags<FieldSpecOption>;

// TODO [MOD-10333] remove once FieldSpec is ported to Rust
#[bitflags]
#[repr(u32)] // should be c_unit
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum FieldSpecType {
    Fulltext = 1,
    Numeric = 2,
    Geo = 4,
    Tag = 8,
    Vector = 16,
    Geometry = 32,
    SparseVector = 64,
    Composite = 128,
    Nested = 256,
}
pub type FieldSpecTypes = BitFlags<FieldSpecType>;

/// A safe wrapper around an `ffi::FieldSpec`.
#[repr(transparent)]
pub struct FieldSpec(ffi::FieldSpec);

impl FieldSpec {
    /// Create a `FieldSpec` wrapper from a non-null pointer.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must be a valid non-null pointer to an `ffi::FieldSpec` that is properly initialized.
    ///    This also applies to any of its subfields.
    /// 2. The name buffers behind `fieldName` and `fieldPath` must each satisfy
    ///    clauses (2.) and (3.) of [`HiddenString::from_raw`] for `'a`. They are
    ///    separate allocations the specs merely borrow, so that does not follow
    ///    from (1.).
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub const unsafe fn from_raw<'a>(ptr: *const ffi::FieldSpec) -> &'a Self {
        // Safety: ensured by caller (1., 2.)
        unsafe { ptr.cast::<Self>().as_ref().unwrap() }
    }

    /// Get a reference to the underlying non-null pointer.
    #[cfg(feature = "unittest")]
    pub const fn to_raw(&self) -> *const ffi::FieldSpec {
        std::ptr::from_ref(&self.0)
    }

    /// Get the underlying field name as a `&HiddenString`.
    pub const fn field_name(&self) -> &HiddenString {
        // Safety: (1.) and (2.) of `FieldSpec::from_raw`.
        unsafe { HiddenString::from_raw(self.0.fieldName) }
    }

    /// Get the underlying field path as a `&HiddenString`.
    pub const fn field_path(&self) -> &HiddenString {
        // Safety: (1.) and (2.) of `FieldSpec::from_raw`.
        unsafe { HiddenString::from_raw(self.0.fieldPath) }
    }

    /// Return the field types as a typed [`FieldSpecTypes`] bitmask.
    pub fn types(&self) -> FieldSpecTypes {
        BitFlags::from_bits_truncate(self.0.types())
    }

    /// Return a reference to the numeric range tree, or `None` if not initialised.
    pub fn tree(&self) -> Option<&NumericRangeTree> {
        // SAFETY: when non-null, fs.tree is a valid NumericRangeTree allocated by
        // open_numeric_or_geo_index and stored in the FieldSpec.
        unsafe {
            std::ptr::NonNull::new(self.0.tree.cast::<NumericRangeTree>()).map(|p| p.as_ref())
        }
    }

    /// Return a mutable reference to the numeric range tree, or `None` if not initialised.
    pub fn tree_mut(&mut self) -> Option<&mut NumericRangeTree> {
        // SAFETY: when non-null, fs.tree is a valid NumericRangeTree allocated by
        // open_numeric_or_geo_index and stored in the FieldSpec. We have exclusive
        // access to `self`, so handing out a mutable reference to the owned tree is sound.
        unsafe {
            std::ptr::NonNull::new(self.0.tree.cast::<NumericRangeTree>()).map(|mut p| p.as_mut())
        }
    }

    /// Return a reference to the index of a COMPOSITE field, or `None` if the field is not
    /// COMPOSITE or its index is not built.
    pub fn composite_index(&self) -> Option<&CompositeIndex> {
        if !self.types().contains(FieldSpecType::Composite) {
            return None;
        }
        // SAFETY: the field is COMPOSITE, so `compositeOpts` is the active union member.
        let index = unsafe { self.0.__bindgen_anon_1.compositeOpts.compositeIndex };
        // SAFETY: when non-null, it is the `CompositeIndex` built with the field, which
        // lives as long as the field does.
        unsafe { index.cast::<CompositeIndex>().as_ref() }
    }

    /// Return a mutable reference to the index of a COMPOSITE field, or `None` if the field
    /// is not COMPOSITE or its index is not built.
    pub fn composite_index_mut(&mut self) -> Option<&mut CompositeIndex> {
        if !self.types().contains(FieldSpecType::Composite) {
            return None;
        }
        // SAFETY: the field is COMPOSITE, so `compositeOpts` is the active union member.
        let index = unsafe { self.0.__bindgen_anon_1.compositeOpts.compositeIndex };
        // SAFETY: when non-null, it is the `CompositeIndex` built with the field. We have
        // exclusive access to `self`, so handing out a mutable reference to the owned index
        // is sound.
        unsafe { index.cast::<CompositeIndex>().as_mut() }
    }
}

impl fmt::Debug for FieldSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FieldSpec")
            .field("fieldName", &self.0.fieldName)
            .field("fieldPath", &self.0.fieldPath)
            .field("sortIdx", &self.0.sortIdx)
            .field("index", &self.0.index)
            .field("tree", &self.0.tree)
            .field("ftWeight", &self.0.ftWeight)
            .field("ftId", &self.0.ftId)
            .field("indexError", &self.0.indexError)
            .finish()
    }
}

#[cfg(feature = "unittest")]
pub struct FieldSpecBuilder {
    result: ffi::FieldSpec,
}

#[cfg(feature = "unittest")]
impl FieldSpecBuilder {
    pub fn new(field_path: &CStr) -> Self {
        let mut result = unsafe { MaybeUninit::<ffi::FieldSpec>::zeroed().assume_init() };

        let field_path =
            unsafe { ffi::NewHiddenString(field_path.as_ptr(), field_path.count_bytes(), true) };

        result.fieldPath = field_path;
        result.fieldName = field_path;

        Self { result }
    }

    pub fn with_field_name(mut self, field_name: &CStr) -> Self {
        self.result.fieldName =
            unsafe { ffi::NewHiddenString(field_name.as_ptr(), field_name.count_bytes(), true) };
        self
    }

    #[cfg_attr(miri, allow(unused))]
    pub fn with_options(mut self, options: FieldSpecOptions) -> Self {
        self.result.set_options(options.bits());
        self
    }

    #[cfg_attr(miri, allow(unused))]
    pub fn with_types(mut self, types: FieldSpecTypes) -> Self {
        self.result.set_types(types.bits());
        self
    }

    /// If this field is sortable, the sortable index. Otherwise -1
    #[cfg_attr(miri, allow(unused))]
    pub fn with_sort_idx(mut self, sort_idx: i16) -> Self {
        self.result.sortIdx = sort_idx;
        self
    }

    pub fn finish(self) -> ffi::FieldSpec {
        self.result
    }
}
