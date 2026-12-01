/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Compare typed JSON vector writes; build the C bundle with `./build.sh ENABLE_ASSERT=ON`.

use std::hint::black_box;

use bytemuck::cast_slice_mut;
use criterion::{Criterion, criterion_group, criterion_main};
use ffi::{
    JSONArrayType_JSONArrayType_F32 as F32, JSONArrayType_JSONArrayType_F64 as F64,
    JSONArrayType_JSONArrayType_I8 as I8, JSONTest_ConvertFromTypedBuffer,
    VecSimType_VecSimType_FLOAT32 as FLOAT32,
};
use json_index::{TypedNumbers, VectorType};
// Keep Rust-defined symbols referenced by the C bundle available to the linker.
use redisearch_rs as _;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

const DIM: usize = 768;

fn typed_buffer(c: &mut Criterion) {
    use TypedNumbers as T;
    let f64s: [f64; DIM] = std::array::from_fn(|i| (i as f64 - 300.0) / 3.0);
    let f32s = f64s.map(|x| x as f32);
    let i8s: [i8; DIM] = std::array::from_fn(|i| i as i8);
    for (name, typed, (src, tag)) in [
        ("f32_to_f32", T::F32(&f32s), (f32s.as_ptr().cast(), F32)),
        ("i8_to_f32", T::I8(&i8s), (i8s.as_ptr().cast(), I8)),
        ("f64_to_f32", T::F64(&f64s), (f64s.as_ptr().cast(), F64)),
    ] {
        let run_c = |src, out: &mut [f32; DIM]| {
            // SAFETY: The input has the type designated by tag and DIM elements; output is
            // separate aligned storage with the same number of F32 elements.
            unsafe {
                JSONTest_ConvertFromTypedBuffer(FLOAT32, tag, src, DIM, out.as_mut_ptr().cast());
            }
        };
        let mut c_out = [0.0; DIM];
        let mut rust_out = [0.0f32; DIM];
        let rust_out = cast_slice_mut(&mut rust_out);
        run_c(src, &mut c_out);
        let run_rust = |input: T<'_>, out: &mut [u8]| input.write_vector(VectorType::F32, out);
        run_rust(typed, &mut *rust_out).expect("valid fixture");
        assert_eq!(bytemuck::cast_slice::<_, u8>(&c_out), rust_out, "{name}");
        let mut group = c.benchmark_group(name);
        group.bench_function("c", |b| {
            b.iter(|| run_c(black_box(src), black_box(&mut c_out)))
        });
        group.bench_function("rust", |b| {
            b.iter(|| run_rust(black_box(typed), black_box(&mut *rust_out)))
        });
    }
}

criterion_group!(benches, typed_buffer);
criterion_main!(benches);
