/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use json_index::{
    Collections::{self, Allow, RestrictForDisk},
    Error, Field, Json, Matches, Multiplicity, Number, Payload, SparseMember, TypedNumbers as T,
    Value, VectorType as V, index_field,
};

enum Node<'a> {
    Leaf(Value<'a>),
    Array(&'a [Self]),
    Object(&'a [(&'a [u8], Self)]),
}

impl Json for &Node<'_> {
    fn read(&self) -> Value<'_> {
        match self {
            Node::Leaf(value) => *value,
            Node::Array(items) => Value::Array(items.len(), None),
            Node::Object(_) => Value::Object,
        }
    }

    fn at(&self, index: usize) -> Option<impl Json> {
        let Node::Array(items) = self else {
            panic!("unexpected element read")
        };
        items.get(index)
    }

    fn members(&self) -> impl Iterator<Item = (impl AsRef<[u8]>, impl Json)> {
        let Node::Object(pairs) = self else {
            panic!("not an object")
        };
        pairs.iter().map(|(key, value)| (*key, value))
    }
}

struct Stream<'a>(std::slice::Iter<'a, Node<'a>>);

impl Matches for Stream<'_> {
    fn next(&mut self) -> Option<impl Json> {
        Some(self.0.next().expect("unexpected result read"))
    }
}

fn load(field: Field, nodes: &[Node<'_>]) -> Result<Payload, Error> {
    index_field(field, Stream(nodes.iter()), nodes.len(), Allow).map(Option::unwrap)
}

fn reject_early(field: Field, len: usize, collections: Collections, error: Error) {
    let result = index_field(field, Stream([].iter()), len, collections);
    assert_eq!(result, Err(error));
}

use Node::{Array, Leaf, Object};
const NULL: Node<'_> = Leaf(Value::Null);

const fn int(n: i64) -> Node<'static> {
    Leaf(Value::Number(Number::Int(n)))
}

const SINGLE: Field = Field::Vector(V::U8, 2, Multiplicity::Single);
const MULTI: Field = Field::Vector(V::U8, 2, Multiplicity::Multi);

#[test]
fn text_pointer_allocation_size_rejects_overflow() {
    let len = usize::MAX / size_of::<*const u8>() + 1;
    reject_early(Field::Text, len, Allow, Error::TextSize);
}

#[test]
fn multi_vector_allocation_size_rejects_overflow() {
    let len = usize::MAX / 2 + 1;
    reject_early(MULTI, len, Allow, Error::MultiVectorSize);
}

#[test]
fn sparse_pair_allocation_size_rejects_overflow() {
    let array = Leaf(Value::Array(usize::MAX / 8 + 1, None));
    let result = load(Field::SparseVector, &[Object(&[(b"values", array)])]);
    assert_eq!(result, Err(Error::SparseSize));
}

#[test]
fn sparse_pairs_preserve_little_endian_bytes() {
    for id in (0..256u32).map(|n| n.wrapping_mul(0x9e37_79b9)) {
        let weight = f32::from_bits(id & 0xfeff_ffff);
        let float = Leaf(Value::Number(Number::Float(f64::from(weight))));
        let sparse = Object(&[
            (b"values", Array(&[int(-2), float])),
            (b"ignored", NULL),
            (b"indices", Array(&[int(0x1234_5678), int(i64::from(id))])),
        ]);
        let generated = u64::from(id) | (u64::from(weight.to_bits()) << 32);
        let literal = [0x78, 0x56, 0x34, 0x12, 0, 0, 0, 0xc0];
        let expected = Payload::Blob([literal, generated.to_le_bytes()].concat());
        assert_eq!(load(Field::SparseVector, &[sparse]), Ok(expected));
    }
}

#[test]
fn sparse_checks_array_length_and_values_in_encounter_order() {
    use Error::{SparseArray, SparseElement, SparseLength, SparseMissing};
    let check = |pairs: &[(&[u8], Node<'_>)], error| {
        assert_eq!(load(Field::SparseVector, &[Object(pairs)]), Err(error));
    };
    let indices: &[u8] = b"indices";
    let values: &[u8] = b"values";
    check(&[(indices, Array(&[]))], SparseMissing);
    check(&[(indices, NULL)], SparseArray);
    use SparseMember::{Indices, Values};
    let invalid = |member| SparseElement { member, index: 0 };
    let lengths = [(indices, Array(&[])), (values, Array(&[NULL]))];
    check(&lengths, SparseLength);
    check(&[(indices, Array(&[int(-1)]))], invalid(Indices));
    let invalid_value_first = [(values, Array(&[NULL])), (indices, NULL)];
    check(&invalid_value_first, invalid(Values));
}

#[test]
fn literal_arrays_and_matches_preserve_non_null_order() {
    let nodes = [int(2), NULL, int(-3)];
    for matches in [&nodes[..], &[Array(&nodes)]] {
        let value = load(Field::Numeric, matches).unwrap();
        assert_eq!(value, Payload::Numbers(vec![2.0, -3.0]));
    }
    let text = Leaf(Value::String(b"a\0b"));
    let value = load(Field::Text, &[Array(&[NULL, text])]).unwrap();
    assert_eq!(value, Payload::Strings(vec![b"a\0b".to_vec()]));
}

#[test]
fn scalar_and_container_types_follow_field_schema() {
    use Field::*;
    let check = |field, value, expected| assert_eq!(load(field, &[value]), expected);
    let missing = index_field(Text, Stream([].iter()), 0, Allow);
    assert_eq!(missing, Ok(None));
    check(Text, NULL, Ok(Payload::Null));
    check(Numeric, int(3), Ok(Payload::Number(3.0)));
    check(Text, int(3), Err(Error::NumberType));
    let boolean = || Leaf(Value::Boolean(false));
    check(Tag, boolean(), Ok(Payload::String(b"false".to_vec())));
    check(Numeric, boolean(), Err(Error::BooleanType));
    const TEXT: Node<'_> = Leaf(Value::String(b"p"));
    check(Geometry, TEXT, Ok(Payload::String(b"p".to_vec())));
    check(Numeric, TEXT, Err(Error::StringType));
    check(Geometry, Array(&[]), Err(Error::GeometryArray));
    check(Geometry, Object(&[]), Err(Error::GeometryObject));
    check(Text, Object(&[]), Err(Error::ObjectType));
    check(SparseVector, Array(&[]), Err(Error::UnsupportedArray));
    let strings = [TEXT, int(1)];
    let numbers = [int(1), TEXT];
    check(Text, Array(&strings), Err(Error::StringElement));
    check(Numeric, Array(&numbers), Err(Error::NumberElement));
}

#[test]
fn disk_match_rejection_precedes_element_reads() {
    reject_early(Field::Text, 2, RestrictForDisk, Error::DiskMatches);
    let array = Stream([Array(&[])].iter());
    let result = index_field(Field::Geometry, array, 1, RestrictForDisk);
    assert_eq!(result, Err(Error::DiskArray));
}

#[test]
fn typed_numeric_arrays_do_not_read_scalars() {
    let array = Leaf(Value::Array(1, Some(T::U64(&[u64::MAX]))));
    let expected = Payload::Numbers(vec![18_446_744_073_709_551_616.0]);
    assert_eq!(load(Field::Numeric, &[array]), Ok(expected));
}

#[test]
fn dense_vector_shapes_preserve_order_and_skip_only_multi_nulls() {
    let check = |nodes: &[Node<'_>], expected| assert_eq!(load(MULTI, nodes), expected);
    let first = [int(259), int(1)];
    check(&[Array(&first)], Ok(Payload::Blob(vec![3, 1])));
    let nested = [Array(&first), NULL, Array(&[int(-5), int(0)])];
    check(&[Array(&nested)], Ok(Payload::Blobs(vec![3, 1, 251, 0], 2)));
    assert_eq!(load(SINGLE, &nested), Err(Error::VectorShape));
    check(&[Array(&[])], Err(Error::EmptyVector));
    check(&[Array(&[int(1), NULL])], Err(Error::VectorElement(1)));
    check(&[Array(&first), Array(&[])], Err(Error::VectorShape));
}

#[test]
fn flat_vector_length_must_match_dimension() {
    let result = load(SINGLE, &[Array(&[int(1)])]);
    let error = Error::VectorLength {
        expected: 2,
        actual: 1,
    };
    assert_eq!(result, Err(error));
}

const TARGETS: [V; 6] = [V::F32, V::F64, V::F16, V::BF16, V::I8, V::U8];

#[test]
fn homogeneous_vector_types_follow_numeric_kind() {
    assert!(!V::I8.write_scalar(Number::Float(1.0), &mut [0]));
    let floats = Leaf(Value::Array(2, Some(T::F32(&[1., 2.]))));
    let result = load(SINGLE, &[floats]);
    assert_eq!(result, Err(Error::TypedVectorElements(V::F32)));
    for target in TARGETS {
        for (name, source, scalars, format) in numeric_cases() {
            let reject = format.filter(|_| matches!(target, V::I8 | V::U8));
            let expected = reject.map_or(Ok(()), |kind| Err(Error::TypedVectorElements(kind)));
            let mut out = vec![0xff; target.width() * scalars.len()];
            let result = source.write_vector(target, &mut out);
            assert_eq!(result, expected, "{name} → {target:?}");
            assert!(expected.is_ok() || out.iter().all(|&b| b == 0xff));
        }
    }
}

#[test]
fn vector_writes_reject_wrong_output_width() {
    let mut out = [0xff; 3];
    let result = T::I8(&[1, 2]).write_vector(V::I8, &mut out);
    assert_eq!(result, Err(Error::VectorSize));
    assert!(!V::I8.write_scalar(Number::Int(1), &mut out));
    assert_eq!(out, [0xff; 3]);
}

type NumericCase = (&'static str, T<'static>, [Number; 3], Option<V>);

const fn numeric_cases() -> [NumericCase; 12] {
    use Number::{Float, Int};
    let signed = [Int(-31), Int(0), Int(127)];
    let unsigned = [Int(7), Int(255), Int(0)];
    let floats = [Float(-2.5), Float(-0.0), Float(1.5)];
    const HALF: &[u16] = &[0xc100, 0x8000, 0x3e00];
    const BF: &[u16] = &[0xc020, 0x8000, 0x3fc0];
    [
        ("I8", T::I8(&[-31, 0, 127]), signed, None),
        ("U8", T::U8(&[7, 255, 0]), unsigned, None),
        ("I16", T::I16(&[-31, 0, 127]), signed, None),
        ("U16", T::U16(&[7, 255, 0]), unsigned, None),
        ("I32", T::I32(&[-31, 0, 127]), signed, None),
        ("U32", T::U32(&[7, 255, 0]), unsigned, None),
        ("I64", T::I64(&[-31, 0, 127]), signed, None),
        ("U64", T::U64(&[7, 255, 0]), unsigned, None),
        ("F16", T::F16(HALF), floats, Some(V::F16)),
        ("BF16", T::BF16(BF), floats, Some(V::BF16)),
        ("F32", T::F32(&[-2.5, -0.0, 1.5]), floats, Some(V::F32)),
        ("F64", T::F64(&[-2.5, -0.0, 1.5]), floats, Some(V::F64)),
    ]
}

#[test]
fn typed_vector_bytes_match_scalar_conversion() {
    for (name, source, scalars, format) in numeric_cases() {
        let widened = source.widen();
        let accepts = |v: &V| format.is_none() || v.width() != 1;
        for target in TARGETS.into_iter().filter(accepts) {
            let width = target.width();
            let mut bytes = [0xff; 25];
            let out = &mut bytes[1..1 + scalars.len() * width];
            source.write_vector(target, out).unwrap();
            for (i, (n, got)) in scalars.into_iter().zip(out.chunks_exact(width)).enumerate() {
                let mut expected = [0; 8];
                assert!(target.write_scalar(n, &mut expected[..width]));
                assert_eq!(got, &expected[..width], "{name} → {target:?} at {i}");
                if target == V::F64 {
                    assert_eq!(widened[i].to_ne_bytes(), expected);
                }
            }
        }
    }
}

#[test]
fn same_type_vector_copy_preserves_nan_payloads() {
    const F64_NAN: f64 = f64::from_bits(0xfff8_1234_5678_9abc);
    const F32_NAN: f32 = f32::from_bits(0x7f80_0001);
    check_vector(T::F64(&[F64_NAN]), V::F64, &F64_NAN.to_ne_bytes());
    check_vector(T::F32(&[F32_NAN]), V::F32, &F32_NAN.to_ne_bytes());
    check_vector(T::F16(&[0x7c01]), V::F16, &0x7c01u16.to_ne_bytes());
}

#[test]
fn integer_vector_conversion_keeps_low_bits() {
    let wide = [u64::MAX, 1 << 63, (1 << 63) | 0x81];
    let low = std::array::from_fn::<_, 256, _>(|i| i as u8);
    let unsigned = low.map(|b| u64::from(b).wrapping_mul(0x9e37_79b9_7f4a_7c01));
    let signed = unsigned.map(|n| (n ^ (1 << 63)) as i64);
    for target in [V::I8, V::U8] {
        check_vector(T::I16(&[256, -255, 384]), target, &[0, 1, 128]);
        check_vector(T::U64(&wide), target, &[255, 0, 129]);
        check_vector(T::U64(&unsigned), target, &low);
        check_vector(T::I64(&signed), target, &low);
    }
}

fn check_vector(source: T<'_>, target: V, expected: &[u8]) {
    let mut bytes = vec![0xaa; expected.len()];
    source.write_vector(target, &mut bytes).unwrap();
    assert_eq!(bytes, expected);
}

#[test]
fn half_vector_rounding_preserves_c_bits() {
    for (name, n, fp16, bf16) in [
        ("negative zero", -0.0, 0x8000u16, 0x8000u16),
        ("half tie up", 1.0 + 1.0 / 2048.0, 0x3c01, 0x3f80),
        ("below half tie", 1.0 + 1.0 / 4096.0, 0x3c00, 0x3f80),
        ("negative half tie", -1.0 - 1.0 / 2048.0, 0xbc01, 0xbf80),
        ("bfloat even below", 1.0 + 1.0 / 256.0, 0x3c04, 0x3f80),
        ("bfloat even above", 1.0 + 3.0 / 256.0, 0x3c0c, 0x3f82),
        ("half subnormal", 1.0 / 16_777_216.0, 0x0001, 0x3380),
        ("half overflow", -131_072.0, 0xfc00, 0xc800),
    ] {
        for (target, expected) in [(V::F16, fp16), (V::BF16, bf16)] {
            let mut out = [0; 2];
            assert!(target.write_scalar(Number::Float(n), &mut out));
            assert_eq!(out, expected.to_ne_bytes(), "{name}: {target:?}");
        }
    }
    let widened = T::F16(&[0x0001, 0xfc00]).widen();
    assert_eq!(widened, [1.0 / 16_777_216.0, f64::NEG_INFINITY]);
}

#[test]
fn finite_half_values_round_to_nearest_with_format_ties() {
    // Sample the bit patterns under the interpreter to stay below nextest's slow threshold.
    let step = if cfg!(miri) { 257 } else { 1 };
    for (target, exponent) in [(V::F16, 0x7c00), (V::BF16, 0x7f80)] {
        let finite = |bits: &u16| bits & exponent != exponent;
        let patterns = (0..=u16::MAX).step_by(step).filter(finite);
        for bits in patterns {
            let raw = [bits, bits + 1];
            let source = match target {
                V::F16 => T::F16(&raw),
                _ => T::BF16(&raw),
            };
            let halves = source.widen();
            check_vector(T::F64(&halves[..1]), target, &bits.to_ne_bytes());
            if halves[1].is_finite() {
                let mid = f64::midpoint(halves[0], halves[1]);
                let tie = bits + u16::from(target == V::F16 || bits % 2 == 1);
                check_vector(T::F64(&[mid]), target, &tie.to_ne_bytes());
            }
        }
    }
}
