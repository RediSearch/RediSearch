/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{
    fmt,
    ops::{Index, IndexMut},
    slice::{Iter, IterMut},
};

use icu_casemap::CaseMapper;
use std::borrow::Cow;
use thin_vec::ThinVec;
use value::SharedValue;
use value::shared::SHARED_VALUE_CONTENT_SIZE;

mod legacy_rdb;

/// Case-folds `str` the way [`RSSortingVector::try_insert_string_normalize`] does before it
/// stores a sortable string.
///
/// Anything that must order strings like the sorting vector does, such as the coordinator
/// merging rows that shards already ordered by the folded value, has to fold with this
/// function so the two cannot drift apart.
///
/// The result borrows `str` when it is already folded, so callers that only need to know that
/// can skip the allocation.
pub fn fold_string(str: &str) -> Cow<'_, str> {
    CaseMapper::new().fold_string(str)
}

/// Folds a sortable value read back from the document, over the extent the indexing path folded.
///
/// Indexing hands the sorting vector a C string, so only the bytes before the first NUL are
/// validated and folded; whatever follows is ignored. Returns [`None`] if that prefix is not
/// valid UTF-8. As with [`fold_string`], the result borrows that prefix when it is already folded.
pub fn fold_sort_value(bytes: &[u8]) -> Option<Cow<'_, str>> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    let str = std::str::from_utf8(&bytes[..end]).ok()?;
    Some(fold_string(str))
}

/// The maximum length of an [`RSSortingVector`] created from C or loaded from a
/// legacy RDB (see [`RSSortingVector::load_legacy_rdb`]).
pub const RS_SORTABLES_MAX: usize = 1024;

/// IndexOutOfBounds error can be returned by [`RSSortingVector::try_insert_num`] and the other `try_insert_*` methods.
///
/// In case for debug builds, it contains the index and the length of the vector for better debugging but has zero size in release builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IndexOutOfBounds(());

impl fmt::Display for IndexOutOfBounds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Index out of bounds")
    }
}

impl std::error::Error for IndexOutOfBounds {}

/// [`RSSortingVector`] acts as a cache for sortable fields in a document.
///
/// It has a constant length, determined upfront on creation. It can't be resized.
/// The [`RSSortingVector`] may contain values of different types, such as numbers, strings, or references to other values.
/// This depends on the fields in the source document.
///
/// The fields in the sorting vector occur in the same order as they appeared in the document. Fields that are not sortable,
/// are not added at all to the sorting vector, i.e. the sorting vector does not contain null values for non-sortable fields.
///
/// # Layout
///
/// This struct is `#[repr(transparent)]` over [`ThinVec<SharedValue>`], which is
/// pointer-sized (8 bytes). The length is stored in the heap header alongside the data.
///
/// The `ThinVec<T, u64>` heap layout is:
/// ```text
///   Header { len: u64, cap: u64 }  (16 bytes, no padding for pointer-aligned T)
///   data: [SharedValue; len]
/// ```
///
/// An empty vector points to a static sentinel header (not null), so no allocation is needed.
#[repr(transparent)]
pub struct RSSortingVector {
    inner: ThinVec<SharedValue>,
}

impl RSSortingVector {
    /// Creates an empty [`RSSortingVector`] with no allocation.
    ///
    /// The returned vector points to a static sentinel header with `len == 0` and `cap == 0`.
    /// This is the canonical "no sorting vector" sentinel for inline storage in
    /// `RSDocumentMetadata`.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            inner: ThinVec::new(),
        }
    }

    /// Creates a new [`RSSortingVector`] with the given length.
    pub fn new(len: usize) -> Self {
        let mut inner = ThinVec::new();
        inner.resize(len, SharedValue::null_static());
        Self { inner }
    }

    /// Returns the values as a slice.
    #[inline]
    pub fn as_slice(&self) -> &[SharedValue] {
        &self.inner
    }

    /// Returns the values as a mutable slice.
    #[inline]
    fn as_mut_slice(&mut self) -> &mut [SharedValue] {
        &mut self.inner
    }

    /// Returns an immutable reference to the value at index `index`,
    /// or `None` if the index is out-of-bounds for this sorting vector.
    #[inline]
    pub fn get(&self, index: usize) -> Option<&SharedValue> {
        self.as_slice().get(index)
    }

    /// Returns an iterator over the values in the sorting vector.
    pub fn iter(&self) -> Iter<'_, SharedValue> {
        self.as_slice().iter()
    }

    /// Returns a mutable iterator over the values in the sorting vector.
    pub fn iter_mut(&mut self) -> IterMut<'_, SharedValue> {
        self.as_mut_slice().iter_mut()
    }

    /// Set a number (double) at the given index
    pub fn try_insert_num(&mut self, idx: usize, num: f64) -> Result<(), IndexOutOfBounds> {
        let spot = self
            .as_mut_slice()
            .get_mut(idx)
            .ok_or(IndexOutOfBounds(()))?;
        *spot = SharedValue::new_num(num);
        Ok(())
    }

    /// Set a string at the given index.
    pub fn try_insert_string(&mut self, idx: usize, str: Vec<u8>) -> Result<(), IndexOutOfBounds> {
        let spot = self
            .as_mut_slice()
            .get_mut(idx)
            .ok_or(IndexOutOfBounds(()))?;
        *spot = SharedValue::new_string(str);
        Ok(())
    }

    /// Set a string at the given index, the string is normalized before being set.
    pub fn try_insert_string_normalize(
        &mut self,
        idx: usize,
        str: impl AsRef<str>,
    ) -> Result<(), IndexOutOfBounds> {
        let normalized = fold_string(str.as_ref());

        self.try_insert_string(idx, normalized.into_owned().into_bytes())
    }

    /// Set a value at the given index
    pub fn try_insert_val(
        &mut self,
        idx: usize,
        value: SharedValue,
    ) -> Result<(), IndexOutOfBounds> {
        let spot = self
            .as_mut_slice()
            .get_mut(idx)
            .ok_or(IndexOutOfBounds(()))?;
        *spot = value;
        Ok(())
    }

    /// Set a null value at the given index
    pub fn try_insert_null(&mut self, idx: usize) -> Result<(), IndexOutOfBounds> {
        let spot = self
            .as_mut_slice()
            .get_mut(idx)
            .ok_or(IndexOutOfBounds(()))?;
        *spot = SharedValue::null_static();
        Ok(())
    }

    /// Get the len of the sorting vector.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// check if the sorting vector is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Deallocates the inner values buffer and zeros the struct.
    ///
    /// After calling this, the vector is in the same state as [`RSSortingVector::empty()`].
    /// Each [`SharedValue`] element is dropped (decrementing its refcount) and the
    /// heap buffer is freed. Calling `reset` on an already-reset vector is a no-op.
    pub fn reset(&mut self) {
        self.inner.clear();
        // Shrink to free the allocation, returning to the singleton empty state.
        self.inner.shrink_to_fit();
    }

    /// approximate the memory size of the sorting vector.
    ///
    /// The implementation by-passes references in the middle of the chain, so it only counts the size of the final value,
    /// as in C.
    pub fn get_memory_size(&self) -> usize {
        let values = self.as_slice();
        let mut sz = std::mem::size_of_val(values);

        for value in values {
            if value.is_null_static() {
                continue;
            }

            sz += SHARED_VALUE_CONTENT_SIZE;

            // the original behavior would by-pass references in the middle of the chain
            // fixup in: MOD-10347
            let value = value.fully_dereferenced_ref();

            if let Some(bytes) = value.as_str_bytes() {
                sz += bytes.len();
            }
        }
        sz
    }
}

/// A borrowed, non-owning view of an [`RSSortingVector`].
///
/// Stores a bitwise copy of the [`RSSortingVector`]'s `ThinVec` pointer inside
/// [`ManuallyDrop`](std::mem::ManuallyDrop) so the destructor never runs. The lifetime `'a` guarantees
/// the originating [`RSSortingVector`] (and its heap data) outlives this reference.
///
/// This type is pointer-sized (8 bytes), making it cheap to store inline in
/// `RLookupRow` without eagerly dereferencing the ThinVec header.
#[derive(Debug)]
pub struct RSSortingVectorRef<'a> {
    inner: std::mem::ManuallyDrop<RSSortingVector>,
    _lifetime: std::marker::PhantomData<&'a RSSortingVector>,
}

impl<'a> RSSortingVectorRef<'a> {
    /// Creates an empty reference (no sorting vector).
    #[inline]
    pub const fn empty() -> Self {
        Self {
            inner: std::mem::ManuallyDrop::new(RSSortingVector::empty()),
            _lifetime: std::marker::PhantomData,
        }
    }

    /// Creates a borrowed reference from an [`RSSortingVector`].
    ///
    /// The lifetime `'a` on the reference guarantees the data outlives this view.
    #[inline]
    pub const fn from_ref(sv: &'a RSSortingVector) -> Self {
        // SAFETY: We bitwise-copy the ThinVec pointer. ManuallyDrop prevents the
        // destructor from running, so no double-free.
        let copy = unsafe { std::ptr::read(sv) };
        Self {
            inner: std::mem::ManuallyDrop::new(copy),
            _lifetime: std::marker::PhantomData,
        }
    }

    /// Returns the sorting vector data as a slice.
    #[inline]
    pub fn as_slice(&self) -> &'a [SharedValue] {
        let slice = self.inner.as_slice();
        // SAFETY: The inner ThinVec pointer refers to data owned by the
        // original RSSortingVector which is valid for lifetime 'a.
        // We reconstruct the slice with the correct lifetime via raw parts.
        unsafe { std::slice::from_raw_parts(slice.as_ptr(), slice.len()) }
    }
}

impl Clone for RSSortingVector {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl fmt::Debug for RSSortingVector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RSSortingVector")
            .field("values", &self.as_slice())
            .field("len", &self.len())
            .finish()
    }
}

impl FromIterator<SharedValue> for RSSortingVector {
    fn from_iter<T: IntoIterator<Item = SharedValue>>(iter: T) -> Self {
        Self {
            inner: iter.into_iter().collect(),
        }
    }
}

// Consuming iterator: yields owned T by consuming the vector.
impl IntoIterator for RSSortingVector {
    type Item = SharedValue;
    type IntoIter = thin_vec::IntoIter<SharedValue>;
    fn into_iter(self) -> Self::IntoIter {
        self.inner.into_iter()
    }
}

// implementing Index opens the usage of the bracket operators `[]` to access elements in the sorting vector.
impl<I> Index<I> for RSSortingVector
where
    I: std::slice::SliceIndex<[SharedValue]>,
{
    type Output = <[SharedValue] as std::ops::Index<I>>::Output;

    fn index(&self, index: I) -> &Self::Output {
        self.as_slice().index(index)
    }
}

// implementing IndexMut opens the usage of the bracket operators `[]` to mutate elements in the sorting vector.
impl<I> IndexMut<I> for RSSortingVector
where
    I: std::slice::SliceIndex<[SharedValue]>,
{
    fn index_mut(&mut self, index: I) -> &mut Self::Output {
        self.as_mut_slice().index_mut(index)
    }
}
