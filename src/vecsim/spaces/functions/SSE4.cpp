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
#include "vecsim/spaces/IP/IP_SSE4_SQ8_SQ8.h"
#include "vecsim/spaces/L2/L2_SSE4_SQ8_SQ8.h"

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

dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_SQ8_InnerProductSIMD16_SSE4);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_Cosine_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_SQ8_CosineSIMD16_SSE4);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_SQ8_L2SqrSIMD16_SSE4);
    return ret_dist_func;
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces
