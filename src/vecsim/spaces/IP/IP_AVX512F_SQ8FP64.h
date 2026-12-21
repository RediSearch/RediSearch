/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/space_includes.h"
#include "vecsim/spaces/sq8_fp64_x86_driver.h"

namespace spaces {

struct SQ8FP64Ops_AVX512F {
    using vec = __m512d;
    static constexpr size_t lanes = 8;
    static vec zero() { return _mm512_setzero_pd(); }
    static vec set1(double value) { return _mm512_set1_pd(value); }
    static vec loadu(const double *values) { return _mm512_loadu_pd(values); }
    static vec codes(const uint8_t *codes) {
        const __m128i bytes = _mm_loadl_epi64(reinterpret_cast<const __m128i *>(codes));
        return _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(bytes));
    }
    static vec add(vec a, vec b) { return _mm512_add_pd(a, b); }
    static vec sub(vec a, vec b) { return _mm512_sub_pd(a, b); }
    static vec mul(vec a, vec b) { return _mm512_mul_pd(a, b); }
    static vec madd(vec a, vec b, vec c) { return _mm512_fmadd_pd(a, b, c); }
    template <size_t n>
    static vec keepFirst(vec v) {
        return _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << n) - 1), v);
    }
    static double reduce(vec v) { return _mm512_reduce_add_pd(v); }
};

template <unsigned char residual> // 0..15
double SQ8FP64_InnerProductSIMD16_AVX512F(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::IP, residual>(left, right, dim);
}

template <unsigned char residual> // 0..15
double SQ8FP64_FP64_InnerProductSIMD16_AVX512F(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::IPQuery, residual>(left, right,
                                                                                      dim);
}

} // namespace spaces
