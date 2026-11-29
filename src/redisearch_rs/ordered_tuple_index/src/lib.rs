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
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::Arc;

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

pub struct TupleIndex {
    schema: Vec<Kind>,
    entries: BTreeSet<(Arc<[u8]>, u64)>,
    by_document: BTreeMap<u64, Vec<Arc<[u8]>>>,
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
            if value.is_nan() {
                return Err(Error::NaN);
            }
            let bits = if value == 0.0 { 0 } else { value.to_bits() };
            let sign = 1 << 63;
            let ordered = if bits & sign == 0 { bits ^ sign } else { !bits };
            key.extend(ordered.to_be_bytes());
        }
        _ => return Err(Error::WrongType),
    }
    Ok(())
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
            entries: BTreeSet::new(),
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
        let key: Arc<[u8]> = self.prefix(values)?.into();
        if !self.entries.insert((key.clone(), doc)) {
            return Ok(None);
        }
        let bytes = key.len();
        self.by_document.entry(doc).or_default().push(key);
        Ok(Some(bytes))
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Remove exactly the indexed observations belonging to this document.
    pub fn remove_document(&mut self, doc: u64, mut removed: impl FnMut(&[u8])) {
        if let Some(keys) = self.by_document.remove(&doc) {
            for key in keys {
                removed(&key);
                let found = self.entries.remove(&(key, doc));
                debug_assert!(found);
            }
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
    ) -> Result<impl Iterator<Item = (&'s [u8], u64)> + use<'s>, Error> {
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
                Included((Arc::from(start), 0)),
                end.map_or(Unbounded, |e| Excluded((Arc::from(e), 0))),
            ),
            _ => (Included((Arc::from([]), 0)), Excluded((Arc::from([]), 0))),
        };
        Ok(self
            .entries
            .range(bounds)
            .map(|(key, doc)| (key.as_ref(), *doc)))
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
