/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "AVX2.h"

#include "vecsim/spaces/IP/IP_AVX2_BF16.h"
#include "vecsim/spaces/L2/L2_AVX2_BF16.h"
#include "vecsim/spaces/IP/IP_AVX2_SQ8_FP32.h"
#include "vecsim/spaces/L2/L2_AVX2_SQ8_FP32.h"

#include "vecsim/spaces/IP/IP_AVX2_SQ4_SQ4.h"
#include "vecsim/spaces/L2/L2_AVX2_SQ4_SQ4.h"
#include "vecsim/spaces/sq8_fp64_avx2.h"
#include "vecsim/spaces/IP/IP_AVX2_SQ8_SQ8.h"
#include "vecsim/spaces/L2/L2_AVX2_SQ8_SQ8.h"

#include "vecsim/spaces/IP/IP_AVX2_SQ8FP64_INT.h"
namespace spaces {

#include "implementation_chooser.h"

dist_func_t<float> Choose_BF16_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, BF16_InnerProductSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_BF16_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, BF16_L2SqrSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_InnerProductSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_CosineSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_L2SqrSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 64, SQ4_SQ4_InnerProductSIMD64_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 64, SQ4_SQ4_L2SqrSIMD64_AVX2);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_IP_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IP>(dim);
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IPQuery>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2Query>(dim);
}

dist_func_t<double> Choose_SQ8FP64_INT_IP_implementation_AVX2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8FP64_INT_InnerProductSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_INT_L2_implementation_AVX2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8FP64_INT_L2SqrSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_SQ8_InnerProductSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_Cosine_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_SQ8_CosineSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_SQ8_L2SqrSIMD32_AVX2);
    return ret_dist_func;
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces
