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
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::Arc;
use thin_vec::ThinVec;
use varint::VarintEncode;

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

/// Bytes of a complete, order-preserving tuple key. The leading components
/// share one allocation across all suffixes and documents with that prefix.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyView<'a> {
    pub prefix: &'a [u8],
    pub suffix: &'a [u8],
}

impl KeyView<'_> {
    pub const fn encoded_len(self) -> usize {
        self.prefix.len() + self.suffix.len()
    }

    // Search bounds may end in the middle of either part. Compare the two
    // concatenations without joining them or assuming a valid tuple boundary.
    fn compare(self, other: Self) -> Ordering {
        let common = self.prefix.len().min(other.prefix.len());
        self.prefix[..common]
            .cmp(&other.prefix[..common])
            .then_with(|| match self.prefix.len().cmp(&other.prefix.len()) {
                Ordering::Equal => self.suffix.cmp(other.suffix),
                Ordering::Less => self
                    .suffix
                    .iter()
                    .cmp(other.prefix[common..].iter().chain(other.suffix)),
                Ordering::Greater => self.prefix[common..]
                    .iter()
                    .chain(self.suffix)
                    .cmp(other.suffix),
            })
    }
}

enum Tail {
    Number([u8; 8]),
    Bytes(Box<[u8]>),
}

impl Tail {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Number(n) => n,
            Self::Bytes(bytes) => bytes,
        }
    }
}

struct Key {
    head: Arc<Vec<u8>>,
    tail: Tail,
}

impl Key {
    fn view(&self) -> KeyView<'_> {
        KeyView {
            prefix: &self.head,
            suffix: self.tail.bytes(),
        }
    }

    fn boundary(bytes: Vec<u8>) -> Self {
        Self {
            head: Arc::new(bytes),
            tail: Tail::Bytes(Box::default()),
        }
    }
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        if Arc::ptr_eq(&self.head, &other.head) {
            self.tail.bytes().cmp(other.tail.bytes())
        } else {
            self.view().compare(other.view())
        }
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Key {}

/// Singletons require no vector allocation. Longer lists hold sorted doc IDs
/// at their required width. Only an individual list containing a large ID widens.
enum Postings {
    One(u64),
    Narrow(ThinVec<u32>),
    Wide(ThinVec<u64>),
}

impl Postings {
    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Narrow(v) => v.len(),
            Self::Wide(v) => v.len(),
        }
    }
    fn doc(&self, i: usize) -> u64 {
        match self {
            Self::One(d) => *d,
            Self::Narrow(v) => u64::from(v[i]),
            Self::Wide(v) => v[i],
        }
    }
    fn insert(&mut self, doc: u64) -> bool {
        match self {
            Self::One(previous) if *previous == doc => false,
            Self::One(previous) => {
                let ordered = [doc.min(*previous), doc.max(*previous)];
                *self = if u32::try_from(ordered[1]).is_ok() {
                    Self::Narrow(ordered.into_iter().map(|d| d as u32).collect())
                } else {
                    Self::Wide(ThinVec::from_slice(&ordered))
                };
                true
            }
            Self::Narrow(v) => match u32::try_from(doc) {
                Ok(id) => insert_sorted(v, id),
                Err(_) => {
                    let mut wide: ThinVec<_> = v.iter().copied().map(u64::from).collect();
                    wide.push(doc);
                    *self = Self::Wide(wide);
                    true
                }
            },
            Self::Wide(v) => insert_sorted(v, doc),
        }
    }
    /// Return true when the entire key must be removed.
    fn remove(&mut self, doc: u64) -> bool {
        match self {
            Self::One(previous) => {
                debug_assert_eq!(*previous, doc);
                return true;
            }
            Self::Narrow(v) => remove_sorted(v, u32::try_from(doc).expect("indexed narrow ID")),
            Self::Wide(v) => remove_sorted(v, doc),
        }
        if self.len() == 1 {
            *self = Self::One(self.doc(0));
        }
        false
    }
}

fn insert_sorted<T: Ord + Copy>(entries: &mut ThinVec<T>, value: T) -> bool {
    if entries.last().is_none_or(|last| *last < value) {
        entries.push(value);
        return true;
    }
    match entries.binary_search(&value) {
        Ok(_) => false,
        Err(offset) => {
            entries.insert(offset, value);
            true
        }
    }
}

fn remove_sorted<T: Ord>(entries: &mut ThinVec<T>, value: T) {
    let i = entries
        .binary_search(&value)
        .expect("reverse entry refers to live document");
    entries.remove(i);
    if entries.capacity() > entries.len().saturating_mul(4) {
        entries.shrink_to_fit();
    }
}

struct PrefixUse {
    id: u64,
    pairs: usize,
}

pub struct TupleIndex {
    schema: Vec<Kind>,
    entries: BTreeMap<Key, Postings>,
    prefixes: BTreeMap<Arc<Vec<u8>>, PrefixUse>,
    prefix_by_id: BTreeMap<u64, Arc<Vec<u8>>>,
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

fn store_reverse(out: &mut Vec<u8>, id: u64, tail: &Tail) {
    append_id(out, id);
    match tail {
        Tail::Number(bytes) => {
            // Signed and unsigned integral values often end in repeated 00 or FF
            // after the float order transformation. Preserve every bit on replay.
            let fill = if bytes[7] == 0xff { 0xff } else { 0 };
            let used = bytes.iter().rposition(|b| *b != fill).map_or(0, |i| i + 1);
            out.push(used as u8 | (fill & 0x80));
            out.extend_from_slice(&bytes[..used]);
        }
        Tail::Bytes(bytes) => {
            append_id(out, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }
    }
}

fn take_tail(rest: &mut &[u8], kind: Kind) -> Tail {
    match kind {
        Kind::Numeric => {
            let (&header, data) = rest.split_first().expect("encoded numeric length");
            let (stored, next) = data.split_at(usize::from(header & 0x7f));
            let mut value = [if header & 0x80 != 0 { 0xff } else { 0 }; 8];
            value[..stored.len()].copy_from_slice(stored);
            *rest = next;
            Tail::Number(value)
        }
        Kind::Tag => {
            let len = take_id(rest) as usize;
            let (bytes, next) = rest.split_at(len);
            *rest = next;
            Tail::Bytes(bytes.into())
        }
    }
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
            key.extend(encode_number(value)?);
        }
        _ => return Err(Error::WrongType),
    }
    Ok(())
}

fn encode_number(value: f64) -> Result<[u8; 8], Error> {
    if value.is_nan() {
        return Err(Error::NaN);
    }
    let bits = if value == 0.0 { 0 } else { value.to_bits() };
    let sign = 1 << 63;
    Ok((if bits & sign == 0 { bits ^ sign } else { !bits }).to_be_bytes())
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

impl TupleIndex {
    pub fn new(schema: Vec<Kind>) -> Result<Self, Error> {
        if schema.is_empty() {
            return Err(Error::InvalidArity);
        }
        Ok(Self {
            schema,
            entries: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            prefix_by_id: BTreeMap::new(),
            next_prefix_id: 0,
            pairs: 0,
            by_document: BTreeMap::new(),
        })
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
        let kind = *self.schema.last().expect("nonempty schema");
        let tail = match (kind, values[values.len() - 1]) {
            (Kind::Numeric, Value::Numeric(n)) => Tail::Number(encode_number(n)?),
            (Kind::Tag, tag @ Value::Tag(_)) => {
                let mut suffix = Vec::new();
                append(&mut suffix, kind, tag)?;
                Tail::Bytes(suffix.into_boxed_slice())
            }
            _ => return Err(Error::WrongType),
        };
        let (head, prefix_id) =
            if let Some((head, state)) = self.prefixes.get_key_value(&head_bytes) {
                (head.clone(), state.id)
            } else {
                let head = Arc::new(head_bytes);
                let id = self.next_prefix_id;
                self.next_prefix_id = self
                    .next_prefix_id
                    .checked_add(1)
                    .expect("exhausted 64-bit prefix IDs");
                self.prefixes
                    .insert(head.clone(), PrefixUse { id, pairs: 0 });
                self.prefix_by_id.insert(id, head.clone());
                (head, id)
            };
        let record = self.entries.entry(Key { head, tail });
        let entry = match record {
            Entry::Occupied(mut entry) => {
                if !entry.get_mut().insert(doc) {
                    return Ok(None);
                }
                entry
            }
            Entry::Vacant(entry) => entry.insert_entry(Postings::One(doc)),
        };
        let key = entry.key();
        self.prefixes
            .get_mut(&key.head)
            .expect("indexed prefix")
            .pairs += 1;
        store_reverse(
            self.by_document.entry(doc).or_default(),
            prefix_id,
            &key.tail,
        );
        let bytes = key.view().encoded_len();
        self.pairs += 1;
        Ok(Some(bytes))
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
    pub fn remove_document(&mut self, doc: u64, mut removed: impl FnMut(KeyView<'_>)) {
        let Some(reverse) = self.by_document.remove(&doc) else {
            return;
        };
        let mut rest = reverse.as_slice();
        while !rest.is_empty() {
            let id = take_id(&mut rest);
            let head = self.prefix_by_id[&id].clone();
            let tail = take_tail(&mut rest, *self.schema.last().expect("nonempty schema"));
            let key = Key { head, tail };
            removed(key.view());
            let postings = self.entries.get_mut(&key).expect("live reverse entry");
            if postings.remove(doc) {
                self.entries.remove(&key);
            }
            let state = self.prefixes.get_mut(&key.head).expect("live prefix");
            state.pairs -= 1;
            if state.pairs == 0 {
                self.prefixes.remove(&key.head);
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
    ) -> Result<BTreeSet<u64>, Error> {
        Ok(self
            .records(prefix, lower, upper)?
            .map(|(_, doc)| doc)
            .collect())
    }

    /// Return observations in key order. Iteration is lazy, allowing cancellation
    /// and residual checks without materializing an intermediate result.
    pub fn records<'s>(
        &'s self,
        prefix: &[Value<'_>],
        lower: Bound<Value<'_>>,
        upper: Bound<Value<'_>>,
    ) -> Result<impl Iterator<Item = (KeyView<'s>, u64)> + use<'s>, Error> {
        Ok(self
            .groups(prefix, lower, upper)?
            .flat_map(|(key, docs)| docs.map(move |doc| (key, doc))))
    }

    /// Distinct keys in lexicographic order, with each posting list in doc-ID order.
    /// A caller can check residual predicates once before reading any IDs for the key.
    pub fn groups<'s>(
        &'s self,
        prefix: &[Value<'_>],
        lower: Bound<Value<'_>>,
        upper: Bound<Value<'_>>,
    ) -> Result<
        impl Iterator<Item = (KeyView<'s>, impl Iterator<Item = u64> + use<'s>)> + use<'s>,
        Error,
    > {
        let key = self.prefix(prefix)?;
        let endpoint = |value| {
            let kind = self.schema.get(prefix.len()).ok_or(Error::InvalidArity)?;
            let mut bytes = key.clone();
            append(&mut bytes, *kind, value)?;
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
        let bounds = match start {
            Some(start) if end.as_ref().is_none_or(|end| &start < end) => (
                Included(Key::boundary(start)),
                end.map_or(Unbounded, |e| Excluded(Key::boundary(e))),
            ),
            _ => (
                Included(Key::boundary(Vec::new())),
                Excluded(Key::boundary(Vec::new())),
            ),
        };
        Ok(self
            .entries
            .range(bounds)
            .map(|(key, docs)| (key.view(), (0..docs.len()).map(move |i| docs.doc(i)))))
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
    let ordered = u64::from_be_bytes(bytes.try_into().ok()?);
    let sign = 1 << 63;
    let bits = if ordered & sign != 0 {
        ordered ^ sign
    } else {
        !ordered
    };
    Some(f64::from_bits(bits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use Value::{Numeric as N, Tag as T};

    #[test]
    fn metric_period_range_matches_one_observation() {
        let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag, Kind::Numeric]).unwrap();
        for (doc, metric, period, value) in [
            (9, "rev", "FY0", 101.),
            (2, "rev", "FY0", 120.),
            (2, "rev", "FY0", 121.),
            (3, "rev", "FY0", 100.),
            (3, "rev", "FY1", 200.),
            (3, "assets", "FY0", 300.),
        ] {
            idx.insert(doc, &[T(metric.as_bytes()), T(period.as_bytes()), N(value)])
                .unwrap();
        }
        assert_eq!(
            idx.matching_docs(&[T(b"rev"), T(b"FY0")], Excluded(N(100.)), Unbounded)
                .unwrap(),
            BTreeSet::from([2, 9])
        );
    }

    #[test]
    fn numeric_first_ranges_agree_with_brute_force_for_all_bound_pairs() {
        let mut idx = TupleIndex::new(vec![Kind::Numeric, Kind::Tag]).unwrap();
        let numbers = [
            f64::NEG_INFINITY,
            -2.,
            -0.,
            0.,
            f64::from_bits(1),
            2.,
            f64::INFINITY,
        ];
        for (doc, &n) in numbers.iter().enumerate() {
            idx.insert(doc as u64, &[N(n), T(b"suffix")]).unwrap();
        }
        let bounds: Vec<_> = std::iter::once(Unbounded)
            .chain(numbers.into_iter().flat_map(|v| [Included(v), Excluded(v)]))
            .collect();
        for &lo in &bounds {
            for &hi in &bounds {
                let expected = numbers
                    .iter()
                    .enumerate()
                    .filter(|&(_, n)| {
                        let above = match lo {
                            Unbounded => true,
                            Included(x) => *n >= x,
                            Excluded(x) => *n > x,
                        };
                        let below = match hi {
                            Unbounded => true,
                            Included(x) => *n <= x,
                            Excluded(x) => *n < x,
                        };
                        above && below
                    })
                    .map(|(i, _)| i as u64)
                    .collect();
                assert_eq!(
                    idx.matching_docs(&[], lo.map(N), hi.map(N)).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn binary_tags_and_full_prefix_are_unambiguous() {
        let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag]).unwrap();
        for (i, tag) in [b"".as_slice(), b"a", b"a\0", b"a\0\xff", b"a\xff", b"b"]
            .iter()
            .enumerate()
        {
            idx.insert(i as u64, &[T(tag), T(b"x")]).unwrap();
        }
        assert_eq!(
            idx.matching_docs(&[], Excluded(T(b"a")), Included(T(b"a\xff")))
                .unwrap(),
            BTreeSet::from([2, 3, 4])
        );
        assert_eq!(
            idx.matching_docs(&[T(b"a\0"), T(b"x")], Unbounded, Unbounded)
                .unwrap(),
            BTreeSet::from([2])
        );
    }

    #[test]
    fn grouped_postings_accept_out_of_order_and_wide_ids_and_release_prefixes() {
        let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
        let doc_ids = [4, 2, u64::MAX, u64::from(u32::MAX) + 1, 1];
        let row = [T(b"shared"), N(-32.)];
        for id in doc_ids {
            assert!(idx.insert(id, &row).unwrap().is_some());
            assert_eq!(idx.insert(id, &row).unwrap(), None);
        }
        assert_eq!(idx.num_prefixes(), 1);
        let groups: Vec<_> = idx
            .groups(&[], Unbounded, Unbounded)
            .unwrap()
            .map(|(_, docs)| docs.collect::<Vec<_>>())
            .collect();
        assert_eq!(
            groups,
            vec![vec![1, 2, 4, u64::from(u32::MAX) + 1, u64::MAX]]
        );
        for id in doc_ids {
            let mut removed = 0;
            idx.remove_document(id, |key| {
                assert_eq!(read_numeric(key.suffix), Some(-32.));
                assert_eq!(read_tag(key.prefix).unwrap().0.as_ref(), b"shared");
                removed += 1;
            });
            assert_eq!(removed, 1);
        }
        assert!(idx.is_empty());
        assert_eq!(idx.num_prefixes(), 0);
        assert!(idx.prefix_by_id.is_empty());
        assert!(idx.by_document.is_empty());
        idx.insert(4, &row).unwrap();
        assert_eq!(
            idx.matching_docs(&row, Unbounded, Unbounded).unwrap(),
            BTreeSet::from([4])
        );
    }

    #[test]
    fn completing_a_bulk_load_releases_substantial_reverse_capacity() {
        let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
        let doc = 8;
        for n in 0..200 {
            idx.insert(doc, &[N(f64::from(n))]).unwrap();
        }
        let reverse = idx.by_document.get_mut(&doc).unwrap();
        reverse.reserve(1024);
        let before = reverse.capacity();
        idx.finish_initial_document(doc);
        assert!(idx.by_document[&doc].capacity() < before);
        assert_eq!(idx.len(), 200);
        assert!(idx.contains_document(doc));

        // A later append and eventual removal use exactly the same encoded references.
        idx.insert(doc, &[N(500.)]).unwrap();
        let mut removed = 0;
        idx.remove_document(doc, |_| removed += 1);
        assert_eq!(removed, 201);
        assert!(!idx.contains_document(doc));

        idx.insert(doc, &[N(1.)]).unwrap();
        let tiny_capacity = idx.by_document[&doc].capacity();
        idx.finish_initial_document(doc);
        assert_eq!(idx.by_document[&doc].capacity(), tiny_capacity);
    }

    #[test]
    fn distinct_tuples_with_shared_prefixes_keep_logical_key_order_and_interval_edges() {
        let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag, Kind::Numeric]).unwrap();
        let metrics: [&[u8]; 4] = [b"zz", b"a\0", b"a", b""];
        let periods: [&[u8]; 3] = [b"q3", b"q", b"q\xff"];
        let mut oracle = Vec::new();
        for id in (0..240).rev() {
            for (i, metric) in metrics.iter().enumerate() {
                let period = periods[((id as usize) + i) % 3];
                let value = (id as f64 - 120.) * 1.23456789;
                let row = [T(metric), T(period), N(value)];
                idx.insert(id, &row).unwrap();
                oracle.push((idx.prefix(&row).unwrap(), id, *metric, period));
            }
        }
        assert_eq!(idx.num_prefixes(), metrics.len() * periods.len());
        oracle.sort_unstable();
        let selected = |idx: &TupleIndex| {
            idx.records(&[T(b"a")], Excluded(T(b"q")), Included(T(b"q\xff")))
                .unwrap()
                .map(|(key, doc)| ([key.prefix, key.suffix].concat(), doc))
                .collect::<Vec<_>>()
        };
        let expected = |after_removal: bool| {
            oracle
                .iter()
                .filter(|(_, id, m, p)| {
                    *m == b"a"
                        && *p > b"q".as_slice()
                        && *p <= b"q\xff".as_slice()
                        && (!after_removal || id % 2 == 0)
                })
                .map(|(key, id, _, _)| (key.clone(), *id))
                .collect::<Vec<_>>()
        };
        assert_eq!(selected(&idx), expected(false));
        for id in (1..240).step_by(2) {
            idx.remove_document(id, |_| {});
        }
        assert_eq!(selected(&idx), expected(true));
        assert_eq!(idx.len(), 480);
    }

    #[test]
    fn malformed_rows_do_not_mutate_the_index() {
        let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
        assert_eq!(idx.insert(1, &[]), Err(Error::InvalidArity));
        assert_eq!(idx.insert(1, &[T(b"v")]), Err(Error::WrongType));
        assert_eq!(idx.insert(1, &[N(f64::NAN)]), Err(Error::NaN));
        assert!(
            idx.matching_docs(&[], Unbounded, Unbounded)
                .unwrap()
                .is_empty()
        );
    }
}
