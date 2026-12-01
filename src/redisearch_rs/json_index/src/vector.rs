/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::Error;
use bytemuck::cast_slice;

/// A scalar JSON number; integer vector targets reject floating-point values.
#[derive(Clone, Copy, Debug)]
pub enum Number {
    Int(i64),
    Float(f64),
}

impl Number {
    pub(crate) const fn as_f64(self) -> f64 {
        match self {
            Self::Int(n) => n as f64,
            Self::Float(n) => n,
        }
    }
}

/// Supported element formats for a dense vector blob.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorType {
    F32,
    F64,
    F16,
    BF16,
    I8,
    U8,
}

// Keep storage types and double decoders together; select the decoder once per buffer.
macro_rules! typed_numbers {
    ($($kind:ident($storage:ty) => $decode:expr),+ $(,)?) => {
        /// Homogeneous JSON numeric storage. Half-precision slices carry raw bits.
        #[derive(Clone, Copy, Debug)]
        pub enum TypedNumbers<'a> { $($kind(&'a [$storage])),+ }

        impl TypedNumbers<'_> {
            const fn len(self) -> usize {
                match self { $(Self::$kind(v) => v.len()),+ }
            }

            /// Collects the array as doubles without changing existing double bit patterns.
            pub fn widen(self) -> Vec<f64> {
                match self { $(Self::$kind(v) => v.iter().copied().map($decode).collect()),+ }
            }

            fn write_floats(self, target: VectorType, out: &mut [u8]) {
                match self { $(Self::$kind(v) => target.write_floats(v, out, $decode)),+ }
            }
        }
    };
}

typed_numbers! {
    I8(i8) => f64::from,
    U8(u8) => f64::from,
    I16(i16) => f64::from,
    U16(u16) => f64::from,
    I32(i32) => f64::from,
    U32(u32) => f64::from,
    I64(i64) => |n| n as f64,
    U64(u64) => |n| n as f64,
    F16(u16) => |n| f64::from(decode_f16(n)),
    BF16(u16) => |n| f64::from(f32::from_bits(u32::from(n) << 16)),
    F32(f32) => f64::from,
    F64(f64) => std::convert::identity,
}

impl TypedNumbers<'_> {
    /// Writes native-endian vector bytes, leaving the destination untouched on error.
    pub fn write_vector(self, target: VectorType, out: &mut [u8]) -> Result<(), Error> {
        use VectorType as V;
        if self.len().checked_mul(target.width()) != Some(out.len()) {
            return Err(Error::VectorSize);
        }
        match (target, self) {
            (V::I8 | V::U8, Self::I8(v)) => out.copy_from_slice(cast_slice(v)),
            (V::I8 | V::U8, Self::U8(v)) => out.copy_from_slice(v),
            (V::I8 | V::U8, Self::I16(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, Self::U16(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, Self::I32(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, Self::U32(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, Self::I64(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, Self::U64(v)) => convert(v, out, |n| [n as u8]),
            (V::I8 | V::U8, source) => {
                return Err(Error::TypedVectorElements(match source {
                    Self::F16(_) => V::F16,
                    Self::BF16(_) => V::BF16,
                    Self::F32(_) => V::F32,
                    _ => V::F64,
                }));
            }
            (V::F16, Self::F16(v)) | (V::BF16, Self::BF16(v)) => out.copy_from_slice(cast_slice(v)),
            (V::F32, Self::F32(v)) => out.copy_from_slice(cast_slice(v)),
            _ => self.write_floats(target, out),
        }
        Ok(())
    }
}

impl VectorType {
    /// Returns the number of bytes per element.
    pub const fn width(self) -> usize {
        match self {
            Self::F32 => 4,
            Self::F64 => 8,
            Self::F16 | Self::BF16 => 2,
            Self::I8 | Self::U8 => 1,
        }
    }

    /// Writes native-endian bytes for one element, or returns false without
    /// writing if the number is rejected or the destination length is not exact.
    pub fn write_scalar(self, n: Number, out: &mut [u8]) -> bool {
        if self.width() != out.len() {
            return false;
        }
        match (self, n) {
            (Self::I8 | Self::U8, Number::Int(n)) => out.copy_from_slice(&[n as u8]),
            (Self::I8 | Self::U8, _) => return false,
            _ => self.write_floats(&[n.as_f64()], out, std::convert::identity),
        }
        true
    }

    fn write_floats<T: Copy>(self, v: &[T], out: &mut [u8], decode: impl Fn(T) -> f64) {
        match self {
            Self::F32 => convert(v, out, |n| (decode(n) as f32).to_ne_bytes()),
            Self::F64 => convert(v, out, |n| decode(n).to_ne_bytes()),
            Self::F16 => convert(v, out, |n| encode_f16(decode(n) as f32).to_ne_bytes()),
            Self::BF16 => convert(v, out, |n| encode_bf16(decode(n) as f32).to_ne_bytes()),
            Self::I8 | Self::U8 => unreachable!(),
        }
    }
}

fn convert<T: Copy, const N: usize>(src: &[T], out: &mut [u8], encode: impl Fn(T) -> [u8; N]) {
    for (&n, bytes) in src.iter().zip(out.chunks_exact_mut(N)) {
        bytes.copy_from_slice(&encode(n));
    }
}

const fn encode_bf16(n: f32) -> u16 {
    let bits = n.to_bits();
    (bits.wrapping_add(0x7fff + ((bits >> 16) & 1)) >> 16) as u16
}

fn encode_f16(n: f32) -> u16 {
    // Preserve the vector encoding's magnitude-up ties and signed-infinity clamp.
    let bits = n.to_bits();
    let sign = bits & (1 << 31);
    let scaled = f32::from_bits((bits ^ sign) & !0xfff) * f32::from_bits(15 << 23);
    let magnitude = scaled.to_bits().wrapping_add(0x1000).min(31 << 23);
    ((magnitude >> 13) + (sign >> 16)) as u16
}

const fn decode_f16(bits: u16) -> f32 {
    let sign = ((bits & 0x8000) as u32) << 16;
    let magnitude = ((bits & 0x7fff) as u32) << 13;
    let rebased = magnitude + ((127 - 15) << 23);
    let decoded = match bits & 0x7c00 {
        0 => (f32::from_bits(rebased + (1 << 23)) - f32::from_bits(113 << 23)).to_bits(),
        0x7c00 => rebased + ((128 - 16) << 23),
        _ => rebased,
    };
    f32::from_bits(sign + decoded)
}
