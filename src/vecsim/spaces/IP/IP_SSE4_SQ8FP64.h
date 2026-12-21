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

struct SQ8FP64Ops_SSE4 {
    using vec = __m128d;
    static constexpr size_t lanes = 2;
    static vec zero() { return _mm_setzero_pd(); }
    static vec set1(double value) { return _mm_set1_pd(value); }
    static vec loadu(const double *values) { return _mm_loadu_pd(values); }
    static vec codes(const uint8_t *codes) {
        const __m128i bytes = _mm_cvtsi32_si128(load_unaligned<uint16_t>(codes));
        return _mm_cvtepi32_pd(_mm_cvtepu8_epi32(bytes));
    }
    static vec add(vec a, vec b) { return _mm_add_pd(a, b); }
    static vec sub(vec a, vec b) { return _mm_sub_pd(a, b); }
    static vec mul(vec a, vec b) { return _mm_mul_pd(a, b); }
    static vec madd(vec a, vec b, vec c) { return _mm_add_pd(_mm_mul_pd(a, b), c); }
    template <size_t n>
    static vec keepFirst(vec v) {
        static_assert(n == 1);
        return _mm_move_sd(_mm_setzero_pd(), v);
    }
    static double reduce(vec v) { return _mm_cvtsd_f64(_mm_add_sd(v, _mm_unpackhi_pd(v, v))); }
};

template <unsigned char residual> // 0..3
double SQ8FP64_InnerProductSIMD4_SSE4(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_SSE4, SQ8FP64Kernel::IP, residual>(left, right, dim);
}

template <unsigned char residual> // 0..3
double SQ8FP64_FP64_InnerProductSIMD4_SSE4(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_SSE4, SQ8FP64Kernel::IPQuery, residual>(left, right,
                                                                                   dim);
}

} // namespace spaces
