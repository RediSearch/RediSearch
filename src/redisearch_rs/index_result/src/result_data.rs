/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use ref_mode::{Active, Ref};

use super::aggregate::RawAggregateResult;
use super::kind::RSResultKind;
use super::term_record::RawTermRecord;

/// The payload of a numeric result: its value and, for a record of a tuple range tree, the
/// record's packed key.
///
/// The value comes first, at the offset a [`Metric`](RawResultData::Metric)'s value has, so
/// reading a numeric value does not depend on which numeric kind a result is. The key is
/// opaque here: the tuple codec writes and reads it, with the shape that
/// [`RawResultData::Numeric`] holds. Results of any other numeric index leave it zeroed;
/// nothing outside the tuple tree reads it.
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(C)]
pub struct NumericRecord {
    /// The number.
    pub value: f64,
    /// The packed key of a tuple record, with the bytes of its first NUMERIC slot left
    /// zero because [`NumericRecord::value`] is that number; zero elsewhere.
    pub tuple_key: [u8; NumericRecord::TUPLE_KEY_BYTES],
}

impl NumericRecord {
    /// The bytes [`NumericRecord::tuple_key`] holds.
    pub const TUPLE_KEY_BYTES: usize = 24;

    /// A numeric record of `value`, with no tuple key.
    pub const fn new(value: f64) -> Self {
        Self {
            value,
            tuple_key: [0; Self::TUPLE_KEY_BYTES],
        }
    }
}

/// Holds the actual data of an ['IndexResult']
///
/// These enum values should stay in sync with [`RSResultKind`], so that the C union generated matches
/// the bitflags on [`super::kind::RSResultKindMask`]
///
/// The `R: Ref` parameter selects between [`Active<'index>`] mode (data references are valid for
/// `'index`) and [`ref_mode::Suspended`] mode (data references are inert raw pointers).
#[cheadergen::config(prefix_with_name)]
#[derive(Debug)]
#[repr(u8)]
pub enum RawResultData<'query, R: Ref> {
    Union(RawAggregateResult<'query, R>) = 1,
    Intersection(RawAggregateResult<'query, R>) = 2,
    Term(RawTermRecord<R>) = 4,
    Virtual = 8,
    /// A number, and for a tuple record its packed key.
    Numeric {
        /// The code of the slot kinds [`NumericRecord::tuple_key`] holds; zero elsewhere.
        /// Without it a decoded record could not be written back, since the key's bytes do
        /// not say where one slot ends. It sits in the padding after the tag, so the result
        /// is no larger than its widest other kind.
        tuple_shape: u8,
        /// The number and the packed key.
        record: NumericRecord,
    } = 16,
    Metric(f64) = 32,
    HybridMetric(RawAggregateResult<'query, R>) = 64,
    /// A sparse vector node's score: the document's dot product with the query.
    ///
    /// Numeric like [`Metric`](Self::Metric), but its own kind, so the sparse
    /// scorer can tell it apart from a dense vector distance in the same query.
    SparseScore(f64) = 128,
}

/// The [`Active`] instantiation of [`RawResultData`].
#[cheadergen::config(export)]
pub type RSResultData<'a> = RawResultData<'a, Active<'a>>;

// Compile-time proof that the `Active` and `Suspended` instantiations of
// `RawResultData` are layout-identical. Only `size_of`/`align_of` are checked:
// `offset_of!` cannot address `#[repr(u8)]` enum variant fields. The variant
// payloads that carry `R` are guarded one level deeper by the
// `RawAggregateResult` (`aggregate.rs`) and `RawTermRecord` (`term_record.rs`)
// blocks. Part of the recursive net backing the conversions on
// `RawIndexResult` (see `core/mod.rs`).
const _: () = {
    use ref_mode::Suspended;
    use std::mem::{align_of, size_of};
    type A = RawResultData<'static, Active<'static>>;
    type S = RawResultData<'static, Suspended>;
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
    // A numeric record, key included, must not make every result larger: the term record is
    // the widest payload of the other kinds.
    assert!(size_of::<A>() == size_of::<u64>() + size_of::<RawTermRecord<Active<'static>>>());
};

impl<'a> PartialEq for RSResultData<'a> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Union(a), Self::Union(b)) => a == b,
            (Self::Intersection(a), Self::Intersection(b)) => a == b,
            (Self::Term(a), Self::Term(b)) => a == b,
            (Self::Virtual, Self::Virtual) => true,
            (
                Self::Numeric {
                    tuple_shape: sa,
                    record: a,
                },
                Self::Numeric {
                    tuple_shape: sb,
                    record: b,
                },
            ) => sa == sb && a == b,
            (Self::Metric(a), Self::Metric(b)) => a == b,
            (Self::SparseScore(a), Self::SparseScore(b)) => a == b,
            (Self::HybridMetric(a), Self::HybridMetric(b)) => a == b,
            _ => false,
        }
    }
}

impl<'query, R: Ref> RawResultData<'query, R> {
    pub const fn kind(&self) -> RSResultKind {
        match self {
            Self::Union(_) => RSResultKind::Union,
            Self::Intersection(_) => RSResultKind::Intersection,
            Self::Term(_) => RSResultKind::Term,
            Self::Virtual => RSResultKind::Virtual,
            Self::Numeric { .. } => RSResultKind::Numeric,
            Self::Metric(_) => RSResultKind::Metric,
            Self::SparseScore(_) => RSResultKind::SparseScore,
            Self::HybridMetric(_) => RSResultKind::HybridMetric,
        }
    }
}

impl<'a> RSResultData<'a> {
    /// Create an owned copy of this result data, allocating new memory for the contained data.
    ///
    /// See [`RSIndexResult::to_owned`](crate::RSIndexResult::to_owned) for what the copy still
    /// shares.
    pub fn to_owned(&self) -> RSResultData<'a> {
        match self {
            Self::Union(agg) => Self::Union(agg.to_owned()),
            Self::Intersection(agg) => Self::Intersection(agg.to_owned()),
            Self::Term(term) => Self::Term(term.to_owned()),
            Self::Virtual => Self::Virtual,
            Self::Numeric {
                tuple_shape,
                record,
            } => Self::Numeric {
                tuple_shape: *tuple_shape,
                record: *record,
            },
            Self::Metric(num) => Self::Metric(*num),
            Self::SparseScore(num) => Self::SparseScore(*num),
            Self::HybridMetric(agg) => Self::HybridMetric(agg.to_owned()),
        }
    }
}
