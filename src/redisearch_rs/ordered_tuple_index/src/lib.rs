/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Experimental shared ordered index for typed JSON observations.
//! Callers supply normalized tags and a schema shared by every observation.
//!
//! Every component but the last forms an interned, order-preserving prefix key. Under each
//! prefix the observations are kept in document-ID order: for a NUMERIC final component as one
//! run of `(document, value)` pairs partitioned by value, and for a TAG final component as one
//! run of documents per distinct tag. A query selects prefixes in key order and then reads the
//! chosen runs lazily through a [`Stream`].

mod run;
mod stream;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::Arc;

use run::{Run, put_number, take_number};
use varint::VarintEncode;

pub use stream::{Stream, StreamBuilder};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Tag,
    Numeric,
}

#[derive(Clone, Copy, Debug)]
pub enum Value<'a> {
    Tag(&'a [u8]),
    Numeric(f64),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    InvalidArity,
    WrongType,
    NaN,
}

/// Bytes of a complete, order-preserving tuple key: the interned prefix, and the encoded final
/// component when it is a tag or a single number.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyView<'a> {
    pub prefix: &'a [u8],
    pub suffix: &'a [u8],
}

impl KeyView<'_> {
    pub const fn encoded_len(self) -> usize {
        self.prefix.len() + self.suffix.len()
    }
}

/// An inclusive interval of encoded NUMERIC values. Empty when `lo > hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NumericRange {
    lo: u64,
    hi: u64,
}

impl NumericRange {
    /// Every value.
    pub const ALL: Self = Self {
        lo: 0,
        hi: u64::MAX,
    };

    /// The values between `lower` and `upper`. Signed zeros are equal; NaN bounds are rejected.
    pub fn new(lower: Bound<f64>, upper: Bound<f64>) -> Result<Self, Error> {
        const EMPTY: NumericRange = NumericRange { lo: 1, hi: 0 };
        let lo = match lower {
            Unbounded => 0,
            Included(x) => encode(x)?,
            Excluded(x) => match encode(x)?.checked_add(1) {
                Some(lo) => lo,
                None => return Ok(EMPTY),
            },
        };
        let hi = match upper {
            Unbounded => u64::MAX,
            Included(x) => encode(x)?,
            Excluded(x) => match encode(x)?.checked_sub(1) {
                Some(hi) => hi,
                None => return Ok(EMPTY),
            },
        };
        Ok(Self { lo, hi })
    }

    fn of(lower: Bound<Value<'_>>, upper: Bound<Value<'_>>) -> Result<Self, Error> {
        const fn number(bound: Bound<Value<'_>>) -> Result<Bound<f64>, Error> {
            Ok(match bound {
                Unbounded => Unbounded,
                Included(Value::Numeric(n)) => Included(n),
                Excluded(Value::Numeric(n)) => Excluded(n),
                Included(Value::Tag(_)) | Excluded(Value::Tag(_)) => return Err(Error::WrongType),
            })
        }
        Self::new(number(lower)?, number(upper)?)
    }

    pub const fn is_empty(self) -> bool {
        self.lo > self.hi
    }

    const fn contains(self, value: u64) -> bool {
        self.lo <= value && value <= self.hi
    }

    fn intersect(self, other: Self) -> Self {
        Self {
            lo: self.lo.max(other.lo),
            hi: self.hi.min(other.hi),
        }
    }
}

/// The final component's postings under one prefix.
enum Tails {
    Numeric(Run),
    /// Keyed by the encoded tag, so the map iterates in tag order.
    #[expect(
        clippy::box_collection,
        reason = "keeps every prefix of a numeric final component one pointer smaller"
    )]
    Tags(Box<BTreeMap<Box<[u8]>, Run>>),
}

struct PrefixState {
    /// The handle reverse records use to find this prefix again.
    id: u64,
    tails: Tails,
}

/// One complete key, or for a NUMERIC final component one prefix with a value range, as
/// selected by [`TupleIndex::groups`].
pub struct Group<'s> {
    key: KeyView<'s>,
    run: &'s Run,
    range: NumericRange,
    values: bool,
}

impl<'s> Group<'s> {
    /// The prefix, and the final tag of a TAG final component. The suffix is empty for a
    /// NUMERIC final component.
    pub const fn key(&self) -> KeyView<'s> {
        self.key
    }

    /// Add the group's postings with values in `filter` to `builder`. The filter only applies to
    /// a NUMERIC final component; pass [`NumericRange::ALL`] otherwise.
    pub fn add_to(&self, builder: &mut StreamBuilder, filter: NumericRange) {
        debug_assert!(self.values || filter == NumericRange::ALL);
        builder.add_run(self.run, self.range.intersect(filter), self.values);
    }
}

pub struct TupleIndex {
    schema: Vec<Kind>,
    prefixes: BTreeMap<Arc<[u8]>, PrefixState>,
    prefix_by_id: BTreeMap<u64, Arc<[u8]>>,
    next_prefix_id: u64,
    // Per-document stream of (varint prefix ID, losslessly encoded final value).
    // Compact even when numeric values are all distinct.
    by_document: BTreeMap<u64, Vec<u8>>,
    pairs: usize,
}

fn append_id(out: &mut Vec<u8>, value: u64) {
    value.write_as_varint(out).expect("Vec accepts all bytes");
}

fn take_id(rest: &mut &[u8]) -> u64 {
    varint::read(rest).expect("internally encoded tuple reference")
}

// Encode one component so lexicographic byte order agrees with its typed order.
// A fixed schema makes a type marker unnecessary.
fn append(key: &mut Vec<u8>, kind: Kind, value: Value<'_>) -> Result<(), Error> {
    match (kind, value) {
        (Kind::Tag, Value::Tag(tag)) => {
            for &byte in tag {
                key.push(byte);
                if byte == 0 {
                    key.push(0xff);
                }
            }
            key.extend([0, 0]);
        }
        (Kind::Numeric, Value::Numeric(value)) => {
            key.extend(encode(value)?.to_be_bytes());
        }
        _ => return Err(Error::WrongType),
    }
    Ok(())
}

fn encode(value: f64) -> Result<u64, Error> {
    if value.is_nan() {
        return Err(Error::NaN);
    }
    let bits = if value == 0.0 { 0 } else { value.to_bits() };
    let sign = 1 << 63;
    Ok(if bits & sign == 0 { bits ^ sign } else { !bits })
}

const fn decode_number(ordered: u64) -> f64 {
    let sign = 1 << 63;
    f64::from_bits(if ordered & sign != 0 {
        ordered ^ sign
    } else {
        !ordered
    })
}

// Exclusive end of all keys starting with this byte string.
fn after_prefix(mut bytes: Vec<u8>) -> Option<Vec<u8>> {
    while let Some(last) = bytes.pop() {
        if last != u8::MAX {
            bytes.push(last + 1);
            return Some(bytes);
        }
    }
    None
}

/// A start key and an optional exclusive end key.
type Interval = (Vec<u8>, Option<Vec<u8>>);

/// The keys starting with `key` whose next component is within the bounds. `None` when the
/// interval is empty.
fn byte_interval(
    key: Vec<u8>,
    kind: Kind,
    lower: Bound<Value<'_>>,
    upper: Bound<Value<'_>>,
) -> Result<Option<Interval>, Error> {
    let endpoint = |value| {
        let mut bytes = key.clone();
        append(&mut bytes, kind, value)?;
        Ok(bytes)
    };
    let start = match lower {
        Unbounded => Some(key.clone()),
        Included(v) => Some(endpoint(v)?),
        Excluded(v) => after_prefix(endpoint(v)?),
    };
    let end = match upper {
        Unbounded => after_prefix(key),
        Included(v) => after_prefix(endpoint(v)?),
        Excluded(v) => Some(endpoint(v)?),
    };
    Ok(match start {
        Some(start) if end.as_ref().is_none_or(|end| &start < end) => Some((start, end)),
        _ => None,
    })
}

fn bounds(interval: &Interval) -> (Bound<&[u8]>, Bound<&[u8]>) {
    (
        Included(interval.0.as_slice()),
        interval.1.as_deref().map_or(Unbounded, Excluded),
    )
}

impl PrefixState {
    fn groups<'s>(
        &'s self,
        head: &'s [u8],
        tags: Option<&Interval>,
        range: NumericRange,
    ) -> Box<dyn Iterator<Item = Group<'s>> + 's> {
        match &self.tails {
            Tails::Numeric(run) => Box::new(std::iter::once(Group {
                key: KeyView {
                    prefix: head,
                    suffix: &[],
                },
                run,
                range,
                values: true,
            })),
            Tails::Tags(map) => {
                let group = move |tag: &'s [u8], run: &'s Run| -> Group<'s> {
                    Group {
                        key: KeyView {
                            prefix: head,
                            suffix: tag,
                        },
                        run,
                        range: NumericRange::ALL,
                        values: false,
                    }
                };
                match tags {
                    None => Box::new(map.iter().map(move |(tag, run)| group(tag, run))),
                    Some(interval) => Box::new(
                        map.range::<[u8], _>(bounds(interval))
                            .map(move |(tag, run)| group(tag, run)),
                    ),
                }
            }
        }
    }
}

impl TupleIndex {
    pub fn new(schema: Vec<Kind>) -> Result<Self, Error> {
        if schema.is_empty() {
            return Err(Error::InvalidArity);
        }
        Ok(Self {
            schema,
            prefixes: BTreeMap::new(),
            prefix_by_id: BTreeMap::new(),
            next_prefix_id: 0,
            pairs: 0,
            by_document: BTreeMap::new(),
        })
    }

    fn final_kind(&self) -> Kind {
        *self.schema.last().expect("nonempty schema")
    }

    fn prefix(&self, values: &[Value<'_>]) -> Result<Vec<u8>, Error> {
        if values.len() > self.schema.len() {
            return Err(Error::InvalidArity);
        }
        let mut key = Vec::new();
        for (&kind, &value) in self.schema.iter().zip(values) {
            append(&mut key, kind, value)?;
        }
        Ok(key)
    }

    /// Index a complete observation. Identical tuples in one document collapse.
    pub fn insert(&mut self, doc: u64, values: &[Value<'_>]) -> Result<Option<usize>, Error> {
        if values.len() != self.schema.len() {
            return Err(Error::InvalidArity);
        }
        let head_bytes = self.prefix(&values[..values.len() - 1])?;
        let mut tail = Vec::new();
        append(&mut tail, self.final_kind(), values[values.len() - 1])?;
        let (head, prefix_id) =
            if let Some((head, state)) = self.prefixes.get_key_value(head_bytes.as_slice()) {
                (head.clone(), state.id)
            } else {
                let head: Arc<[u8]> = head_bytes.into();
                let id = self.next_prefix_id;
                self.next_prefix_id = self
                    .next_prefix_id
                    .checked_add(1)
                    .expect("exhausted 64-bit prefix IDs");
                let tails = match self.final_kind() {
                    Kind::Numeric => Tails::Numeric(Run::new()),
                    Kind::Tag => Tails::Tags(Box::default()),
                };
                self.prefixes
                    .insert(head.clone(), PrefixState { id, tails });
                self.prefix_by_id.insert(id, head.clone());
                (head, id)
            };
        let state = self.prefixes.get_mut(&*head).expect("indexed prefix");
        let reverse = self.by_document.entry(doc).or_default();
        let inserted = match &mut state.tails {
            Tails::Numeric(run) => {
                let value = u64::from_be_bytes(tail.as_slice().try_into().expect("eight bytes"));
                let inserted = run.insert((doc, value), true);
                if inserted {
                    append_id(reverse, prefix_id);
                    put_number(reverse, value);
                }
                inserted
            }
            Tails::Tags(map) => {
                let inserted = match map.get_mut(tail.as_slice()) {
                    Some(run) => run.insert((doc, 0), false),
                    None => {
                        let mut run = Run::new();
                        run.insert((doc, 0), false);
                        map.insert(tail.clone().into_boxed_slice(), run);
                        true
                    }
                };
                if inserted {
                    append_id(reverse, prefix_id);
                    append_id(reverse, tail.len() as u64);
                    reverse.extend_from_slice(&tail);
                }
                inserted
            }
        };
        if !inserted {
            return Ok(None);
        }
        self.pairs += 1;
        Ok(Some(head.len() + tail.len()))
    }

    pub const fn len(&self) -> usize {
        self.pairs
    }
    pub const fn is_empty(&self) -> bool {
        self.pairs == 0
    }
    pub fn num_prefixes(&self) -> usize {
        self.prefixes.len()
    }

    pub fn contains_document(&self, doc: u64) -> bool {
        self.by_document.contains_key(&doc)
    }

    /// Release substantial spare reverse-reference capacity after a whole document is
    /// loaded. Keep the growth headroom for incremental writes. Small reallocations are
    /// unlikely to cross an allocator size class or repay the copy.
    pub fn finish_initial_document(&mut self, doc: u64) {
        if let Some(reverse) = self.by_document.get_mut(&doc) {
            let capacity = reverse.capacity();
            let spare = capacity - reverse.len();
            if spare >= 128 && spare >= capacity / 8 {
                reverse.shrink_to_fit();
            }
        }
    }

    /// Remove exactly the indexed observations belonging to this document.
    ///
    /// A [`Stream`] built before the removal keeps reading the postings it selected.
    pub fn remove_document(&mut self, doc: u64, mut removed: impl FnMut(KeyView<'_>)) {
        let Some(reverse) = self.by_document.remove(&doc) else {
            return;
        };
        let mut rest = reverse.as_slice();
        while !rest.is_empty() {
            let id = take_id(&mut rest);
            let head = self.prefix_by_id[&id].clone();
            let state = self.prefixes.get_mut(&*head).expect("live prefix");
            let now_empty = match &mut state.tails {
                Tails::Numeric(run) => {
                    let mut pos = 0;
                    let value = take_number(rest, &mut pos);
                    rest = &rest[pos..];
                    removed(KeyView {
                        prefix: &head,
                        suffix: &value.to_be_bytes(),
                    });
                    let found = run.remove((doc, value), true);
                    debug_assert!(found, "reverse entry refers to live posting");
                    run.is_empty()
                }
                Tails::Tags(map) => {
                    let len = take_id(&mut rest) as usize;
                    let (tag, next) = rest.split_at(len);
                    rest = next;
                    removed(KeyView {
                        prefix: &head,
                        suffix: tag,
                    });
                    let run = map.get_mut(tag).expect("live reverse entry");
                    let found = run.remove((doc, 0), false);
                    debug_assert!(found, "reverse entry refers to live posting");
                    if run.is_empty() {
                        map.remove(tag);
                    }
                    map.is_empty()
                }
            };
            if now_empty {
                self.prefixes.remove(&*head);
                self.prefix_by_id.remove(&id);
            }
            self.pairs -= 1;
        }
    }

    /// Match an exact leading prefix and optional bounds on its next component.
    /// Trailing components are unconstrained. Results are unique and in doc-ID order.
    pub fn matching_docs(
        &self,
        prefix: &[Value<'_>],
        lower: Bound<Value<'_>>,
        upper: Bound<Value<'_>>,
    ) -> Result<Vec<u64>, Error> {
        let mut builder = StreamBuilder::new();
        for group in self.groups(prefix, lower, upper)? {
            group.add_to(&mut builder, NumericRange::ALL);
        }
        let mut stream = builder.build();
        Ok(std::iter::from_fn(|| stream.next()).collect())
    }

    /// The groups matching an exact leading prefix and optional bounds on its next component,
    /// in key order. Reading their postings is left to a [`StreamBuilder`], so a caller can check
    /// residual predicates on each key first.
    pub fn groups<'s>(
        &'s self,
        prefix: &[Value<'_>],
        lower: Bound<Value<'_>>,
        upper: Bound<Value<'_>>,
    ) -> Result<Box<dyn Iterator<Item = Group<'s>> + 's>, Error> {
        let n = self.schema.len();
        let bounded = !matches!((lower, upper), (Unbounded, Unbounded));
        if prefix.len() > n || (prefix.len() == n && bounded) {
            return Err(Error::InvalidArity);
        }
        let empty = || -> Box<dyn Iterator<Item = Group<'s>> + 's> { Box::new(std::iter::empty()) };
        if prefix.len() < n - 1 {
            // The bounds apply to a component of the interned prefix.
            let key = self.prefix(prefix)?;
            let Some(interval) = byte_interval(key, self.schema[prefix.len()], lower, upper)?
            else {
                return Ok(empty());
            };
            return Ok(Box::new(
                self.prefixes
                    .range::<[u8], _>(bounds(&interval))
                    .flat_map(|(head, state)| state.groups(head, None, NumericRange::ALL)),
            ));
        }
        let head = self.prefix(&prefix[..n - 1])?;
        let last = prefix.get(n - 1).copied();
        let tags = match (self.final_kind(), last) {
            (Kind::Tag, Some(tag)) => {
                let mut exact = Vec::new();
                append(&mut exact, Kind::Tag, tag)?;
                let end = after_prefix(exact.clone());
                Some((exact, end))
            }
            (Kind::Tag, None) => match byte_interval(Vec::new(), Kind::Tag, lower, upper)? {
                Some(interval) => Some(interval),
                None => return Ok(empty()),
            },
            (Kind::Numeric, _) => None,
        };
        let range = match last {
            Some(Value::Numeric(v)) => {
                let exact = Included(v);
                NumericRange::new(exact, exact)?
            }
            Some(Value::Tag(_)) if self.final_kind() == Kind::Numeric => {
                return Err(Error::WrongType);
            }
            _ if self.final_kind() == Kind::Numeric => NumericRange::of(lower, upper)?,
            _ => NumericRange::ALL,
        };
        let Some((head, state)) = self.prefixes.get_key_value(head.as_slice()) else {
            return Ok(empty());
        };
        Ok(state.groups(head, tags.as_ref(), range))
    }
}

/// Decode a leading tag and return the unconsumed suffix. The common case
/// (no embedded zero) borrows directly from the stored key.
pub fn read_tag(bytes: &[u8]) -> Option<(Cow<'_, [u8]>, &[u8])> {
    let i = bytes.iter().position(|&b| b == 0)?;
    if *bytes.get(i + 1)? == 0 {
        return Some((Cow::Borrowed(&bytes[..i]), &bytes[i + 2..]));
    }
    if bytes[i + 1] != 0xff {
        return None;
    }
    let mut value = bytes[..=i].to_vec();
    let mut rest = &bytes[i + 2..];
    loop {
        let n = rest.iter().position(|&b| b == 0)?;
        value.extend_from_slice(&rest[..n]);
        match *rest.get(n + 1)? {
            0 => return Some((Cow::Owned(value), &rest[n + 2..])),
            0xff => {
                value.push(0);
                rest = &rest[n + 2..];
            }
            _ => return None,
        }
    }
}

/// Decode an eight-byte NUMERIC component produced by the tuple encoder.
pub fn read_numeric(bytes: &[u8]) -> Option<f64> {
    Some(decode_number(u64::from_be_bytes(bytes.try_into().ok()?)))
}

#[cfg(test)]
mod tests;
