/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "SSE4.h"
#include "vecsim/spaces/IP/IP_SSE4_SQ8_FP32.h"
#include "vecsim/spaces/L2/L2_SSE4_SQ8_FP32.h"
#include "vecsim/spaces/sq8_fp64_simd.h"
#include "vecsim/spaces/quantized_distance_helpers.h"

namespace spaces {

#include "implementation_chooser.h"

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP32_InnerProductSIMD16_SSE4);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP32_CosineSIMD16_SSE4);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_L2_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP32_L2SqrSIMD16_SSE4);
    return ret_dist_func;
}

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

dist_func_t<double> Choose_SQ8FP64_IP_implementation_SSE4(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_SSE4, SQ8FP64Kernel::IP>(dim);
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_SSE4(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_SSE4, SQ8FP64Kernel::L2>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_SSE4(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_SSE4, SQ8FP64Kernel::IPQuery>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_SSE4(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_SSE4, SQ8FP64Kernel::L2Query>(dim);
}

// Split the two bytes of each word before multiplying so all 255 * 255 products fit.
static int sq8DotSSE4(const uint8_t *a, const uint8_t *b, size_t dim) {
    __m128i even = {}, odd = {};
    auto step = [&](__m128i x, __m128i y) {
        const auto mask = _mm_set1_epi16(255);
        even = _mm_add_epi32(even, _mm_madd_epi16(x & mask, y & mask));
        odd = _mm_add_epi32(odd, _mm_madd_epi16(_mm_srli_epi16(x, 8), _mm_srli_epi16(y, 8)));
    };
    const size_t tail = dim % 16;
    if (tail) {
        const auto mask = _mm_setr_epi8(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        const auto keep = _mm_cmpgt_epi8(_mm_set1_epi8(tail), mask);
        step(load_unaligned<__m128i>(a) & keep, load_unaligned<__m128i>(b));
    }
    for (size_t i = tail; i < dim; i += 16) {
        step(load_unaligned<__m128i>(a + i), load_unaligned<__m128i>(b + i));
    }
    auto s = _mm_add_epi32(even, odd);
    s = _mm_add_epi32(s, _mm_srli_si128(s, 8));
    return _mm_cvtsi128_si32(_mm_add_epi32(s, _mm_srli_si128(s, 4)));
}

dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_SSE4(size_t) {
    return quantized::sq8Distance<VecSimMetric_IP, sq8DotSSE4>;
}

dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_SSE4(size_t) {
    return quantized::sq8Distance<VecSimMetric_L2, sq8DotSSE4>;
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces
