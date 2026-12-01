/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Converts JSONPath matches into owned index field payloads.
#![forbid(unsafe_code)]
#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

mod vector;
pub use vector::{Number, TypedNumbers, VectorType};

/// Borrowed JSON traversal; object members stay in provider encounter order.
pub trait Json {
    /// Read a scalar or identify a container, without traversing its children.
    fn read(&self) -> Value<'_>;

    /// Borrow a child through a handle tied to this array. Only called on arrays.
    fn at(&self, index: usize) -> Option<impl Json>;

    /// Iterate over an object's keys and child handles. Only called on objects.
    fn members(&self) -> impl Iterator<Item = (impl AsRef<[u8]>, impl Json)>;
}

/// A lending stream, so the provider can reuse its array or result-iterator storage.
pub trait Matches {
    /// Advance to the next value, or return absence at the end.
    fn next(&mut self) -> Option<impl Json>;
}

/// A scalar or the information needed to choose a container ingestion path.
#[derive(Clone, Copy)]
pub enum Value<'a> {
    Null,
    String(&'a [u8]),
    Number(Number),
    Boolean(bool),
    /// Array length and optional homogeneous buffer; their lengths must agree.
    Array(usize, Option<TypedNumbers<'a>>),
    Object,
}

/// Decoded schema field used during JSON indexing.
#[derive(Clone, Copy)]
pub enum Field {
    Text,
    Tag,
    Geo,
    Numeric,
    Geometry,
    /// Element format, dimension, and whether multiple vectors are accepted.
    Vector(VectorType, usize, Multiplicity),
    SparseVector,
}

/// Whether the schema accepts a single vector or a collection of vectors.
#[derive(Clone, Copy)]
pub enum Multiplicity {
    Single,
    Multi,
}

/// JSON array and match policy for the selected field, after checking disk support.
#[derive(Clone, Copy)]
pub enum Collections {
    Allow,
    RestrictForDisk,
}

/// Which sparse vector object member failed validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SparseMember {
    Indices,
    Values,
}

#[doc = include_str!("payload.md")]
#[derive(Debug, PartialEq)]
pub enum Payload {
    Null,
    String(Vec<u8>),
    Number(f64),
    Strings(Vec<Vec<u8>>),
    Numbers(Vec<f64>),
    Blob(Vec<u8>),
    Blobs(Vec<u8>, usize),
}

#[doc = include_str!("errors.md")]
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{self:?}")]
pub enum Error {
    DiskMatches,
    DiskArray,
    StringType,
    NumberType,
    BooleanType,
    GeometryArray,
    ObjectType,
    GeometryObject,
    UnsupportedArray,
    StringElement,
    NumberElement,
    EmptyVector,
    VectorLength { expected: usize, actual: usize },
    VectorShape,
    TypedVectorElements(VectorType),
    VectorElement(usize),
    TextSize,
    VectorSize,
    MultiVectorSize,
    SparseSize,
    SparseArray,
    SparseLength,
    SparseMissing,
    SparseElement { member: SparseMember, index: usize },
    ShortRead,
}

/// Convert `len` matches into an owned payload. Reject unsupported counts before reading.
pub fn index_field(
    field: Field,
    mut matches: impl Matches,
    len: usize,
    collections: Collections,
) -> Result<Option<Payload>, Error> {
    match (len, collections) {
        (0, _) => Ok(None),
        (1, _) => index_one(field, &matches.next().ok_or(Error::ShortRead)?, collections).map(Some),
        (_, Collections::RestrictForDisk) => Err(Error::DiskMatches),
        _ => index_many(field, matches, len).map(Some),
    }
}

fn index_one(field: Field, json: &impl Json, collections: Collections) -> Result<Payload, Error> {
    use Field::*;
    use Value::{Array, Boolean, Null, Number, Object, String};
    Ok(match (json.read(), field, collections) {
        (Null, ..) => Payload::Null,
        (String(s), Text | Tag | Geo | Geometry, _) => Payload::String(s.to_vec()),
        (String(_), ..) => return Err(Error::StringType),
        (Number(n), Numeric, _) => Payload::Number(n.as_f64()),
        (Number(_), ..) => return Err(Error::NumberType),
        (Boolean(b), Tag, _) => Payload::String(b.to_string().into_bytes()),
        (Boolean(_), ..) => return Err(Error::BooleanType),
        (Object, SparseVector, _) => Payload::Blob(sparse_pairs(json)?),
        (Object, Geometry, _) => return Err(Error::GeometryObject),
        (Object, ..) => return Err(Error::ObjectType),
        (Array(0, _), Vector(..), _) => return Err(Error::EmptyVector),
        (Array(len, typed), Vector(kind, dimension, _), _) => {
            if typed.is_none() {
                match json.at(0).ok_or(Error::ShortRead)?.read() {
                    Array(..) => return index_many(field, Elements(json, 0), len),
                    Number(_) => (),
                    _ => return Err(Error::VectorShape),
                }
            }
            if len != dimension {
                return Err(Error::VectorLength {
                    expected: dimension,
                    actual: len,
                });
            }
            use Error::VectorSize;
            let width = dimension.checked_mul(kind.width()).ok_or(VectorSize)?;
            let mut bytes = reserve(width, VectorSize)?;
            bytes.resize(width, 0);
            write_vector(kind, json, typed, &mut bytes)?;
            Payload::Blob(bytes)
        }
        (Array(..), _, Collections::RestrictForDisk) => return Err(Error::DiskArray),
        (Array(..), Geometry, _) => return Err(Error::GeometryArray),
        (Array(_, Some(typed)), Numeric, _) => Payload::Numbers(typed.widen()),
        (Array(len, _), ..) => return index_many(field, Elements(json, 0), len),
    })
}

struct Elements<'a, J>(&'a J, usize);

impl<J: Json> Matches for Elements<'_, J> {
    fn next(&mut self) -> Option<impl Json> {
        let i = self.1;
        self.1 += 1;
        self.0.at(i)
    }
}

fn index_many(field: Field, mut stream: impl Matches, len: usize) -> Result<Payload, Error> {
    use Field::*;
    Ok(match field {
        Text | Tag | Geo => {
            let mut strings = reserve(len, Error::TextSize)?;
            for _ in 0..len {
                match stream.next().ok_or(Error::ShortRead)?.read() {
                    Value::String(s) => strings.push(s.to_vec()),
                    Value::Null => (),
                    _ => return Err(Error::StringElement),
                }
            }
            Payload::Strings(strings)
        }
        Numeric => {
            let mut numbers = Vec::new();
            for _ in 0..len {
                match stream.next().ok_or(Error::ShortRead)?.read() {
                    Value::Number(n) => numbers.push(n.as_f64()),
                    Value::Null => (),
                    _ => return Err(Error::NumberElement),
                }
            }
            Payload::Numbers(numbers)
        }
        Vector(kind, dimension, Multiplicity::Multi) => {
            use Error::MultiVectorSize;
            let width = dimension.checked_mul(kind.width()).ok_or(MultiVectorSize)?;
            let size = width.checked_mul(len).ok_or(MultiVectorSize)?;
            let mut bytes = reserve(size, MultiVectorSize)?;
            let mut count = 0;
            for _ in 0..len {
                let json = stream.next().ok_or(Error::ShortRead)?;
                match json.read() {
                    Value::Null => (),
                    Value::Array(len, typed) if len == dimension => {
                        let start = bytes.len();
                        bytes.resize(start + width, 0);
                        let slot = bytes.get_mut(start..).expect("extended by width");
                        write_vector(kind, &json, typed, slot)?;
                        count += 1;
                    }
                    _ => return Err(Error::VectorShape),
                }
            }
            Payload::Blobs(bytes, count)
        }
        Vector(..) => return Err(Error::VectorShape),
        _ => return Err(Error::UnsupportedArray),
    })
}

fn reserve<T>(capacity: usize, error: Error) -> Result<Vec<T>, Error> {
    let mut out = Vec::new();
    out.try_reserve_exact(capacity).map_err(|_| error)?;
    Ok(out)
}

fn write_vector(
    kind: VectorType,
    json: &impl Json,
    typed: Option<TypedNumbers<'_>>,
    out: &mut [u8],
) -> Result<(), Error> {
    if let Some(source) = typed {
        return source.write_vector(kind, out);
    }
    for (index, slot) in out.chunks_exact_mut(kind.width()).enumerate() {
        let element = json.at(index).ok_or(Error::VectorElement(index))?;
        if !matches!(element.read(), Value::Number(n) if kind.write_scalar(n, slot)) {
            return Err(Error::VectorElement(index));
        }
    }
    Ok(())
}

fn sparse_pairs(json: &impl Json) -> Result<Vec<u8>, Error> {
    use SparseMember::{Indices, Values};
    const PAIR: usize = size_of::<u32>() + size_of::<f32>();
    let (mut saw_indices, mut saw_weights) = (false, false);
    let mut bytes = Vec::new();
    for (key, array) in json.members() {
        let first = !saw_indices && !saw_weights;
        let (member, seen, offset) = match key.as_ref() {
            b"indices" => (Indices, &mut saw_indices, 0),
            b"values" => (Values, &mut saw_weights, size_of::<u32>()),
            _ => continue,
        };
        let Value::Array(len, _) = array.read() else {
            return Err(Error::SparseArray);
        };
        if first {
            let size = len.checked_mul(PAIR).ok_or(Error::SparseSize)?;
            bytes = reserve(size, Error::SparseSize)?;
            bytes.resize(size, 0);
        } else if bytes.len() / PAIR != len {
            return Err(Error::SparseLength);
        }
        *seen = true;
        for (index, pair) in bytes.chunks_exact_mut(PAIR).enumerate() {
            let error = || Error::SparseElement { member, index };
            let value = array.at(index).ok_or_else(error)?;
            let encoded = match (member, value.read()) {
                (Indices, Value::Number(Number::Int(id))) => {
                    u32::try_from(id).map_err(|_| error())?.to_le_bytes()
                }
                (Values, Value::Number(n)) => (n.as_f64() as f32).to_le_bytes(),
                _ => return Err(error()),
            };
            pair.get_mut(offset..offset + encoded.len())
                .expect("field fits in a pair")
                .copy_from_slice(&encoded);
        }
    }
    (saw_indices && saw_weights)
        .then_some(bytes)
        .ok_or(Error::SparseMissing)
}
