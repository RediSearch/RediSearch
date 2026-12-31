/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "SVE2.h"

#include "vecsim/spaces/L2/L2_SVE_FP32.h"
#include "vecsim/spaces/IP/IP_SVE_FP32.h"

#include "vecsim/spaces/IP/IP_SVE_FP16.h" // using SVE implementation, but different compilation flags
#include "vecsim/spaces/L2/L2_SVE_FP16.h" // using SVE implementation, but different compilation flags

#include "vecsim/spaces/IP/IP_SVE_FP64.h"
#include "vecsim/spaces/L2/L2_SVE_FP64.h"
#include "vecsim/spaces/L2/L2_SVE_INT8.h"        // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_INT8.h"        // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_UINT8.h"       // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_UINT8.h"       // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_SQ8_FP32.h"    // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_SQ8_FP32.h"    // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE2_SQ8_FP16.h"   // SVE2 fast path: FMLALB/FMLALT widening
#include "vecsim/spaces/L2/L2_SVE2_SQ8_FP16.h"   // SVE2 fast path: FMLALB/FMLALT widening
#include "vecsim/spaces/IP/IP_SVE_SQ8_SQ8.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_SQ8_SQ8.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_SQ4_FP32.h"    // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_SQ4_FP32.h"    // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_SQ4_SQ4.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_SQ4_SQ4.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_SQ8FP64.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/L2/L2_SVE_SQ8FP64.h"     // SVE2 implementation is identical to SVE
#include "vecsim/spaces/IP/IP_SVE_SQ8FP64_INT.h" // SVE2 implementation is identical to SVE

namespace spaces {

#include "implementation_chooser.h"

dist_func_t<float> Choose_FP32_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP32_InnerProductSIMD_SVE, dim, svcntw);
    return ret_dist_func;
}
dist_func_t<float> Choose_FP32_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP32_L2SqrSIMD_SVE, dim, svcntw);
    return ret_dist_func;
}

dist_func_t<float> Choose_FP16_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP16_InnerProduct_SVE, dim, svcnth);
    return ret_dist_func;
}
dist_func_t<float> Choose_FP16_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP16_L2Sqr_SVE, dim, svcnth);
    return ret_dist_func;
}

dist_func_t<double> Choose_FP64_IP_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP64_InnerProductSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}
dist_func_t<double> Choose_FP64_L2_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, FP64_L2SqrSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}

dist_func_t<float> Choose_INT8_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, INT8_L2SqrSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_INT8_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, INT8_InnerProductSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_INT8_Cosine_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, INT8_CosineSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_UINT8_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, UINT8_L2SqrSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_UINT8_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, UINT8_InnerProductSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_UINT8_Cosine_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, UINT8_CosineSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP32_InnerProductSIMD_SVE, dim, svcntw);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP32_CosineSIMD_SVE, dim, svcntw);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP32_L2SqrSIMD_SVE, dim, svcntw);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_FP32_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ4_FP32_InnerProductSIMD_SVE, dim,
                              SQ4_FP32_SVE_CoordinatesPerStep);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_FP32_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ4_FP32_L2SqrSIMD_SVE, dim,
                              SQ4_FP32_SVE_CoordinatesPerStep);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ4_SQ4_InnerProductSIMD_SVE, dim,
                              SQ4_SQ4_SVE_CoordinatesPerVector);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ4_SQ4_L2SqrSIMD_SVE, dim,
                              SQ4_SQ4_SVE_CoordinatesPerVector);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP16_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP16_InnerProductSIMD_SVE2, dim, svcnth);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP16_Cosine_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP16_CosineSIMD_SVE2, dim, svcnth);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP16_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_FP16_L2SqrSIMD_SVE2, dim, svcnth);
    return ret_dist_func;
}

// SQ8-to-SQ8 distance functions (both vectors are uint8 quantized)
// Note: Use svcntb for uint8 elements (not svcntw which is for 32-bit elements)
dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_SQ8_InnerProductSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_Cosine_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_SQ8_CosineSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_SVE2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8_SQ8_L2SqrSIMD_SVE, dim, svcntb);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_IP_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8FP64_InnerProductSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8FP64_L2SqrSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8FP64_FP64_InnerProductSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_SVE2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_SVE_IMPLEMENTATION(ret_dist_func, SQ8FP64_FP64_L2SqrSIMD_SVE, dim, svcntd);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_INT_IP_implementation_SVE2(size_t) {
    return SQ8FP64_IntegerDistance_SVE<SQ8FP64Kernel::IP>;
}

dist_func_t<double> Choose_SQ8FP64_INT_L2_implementation_SVE2(size_t) {
    return SQ8FP64_IntegerDistance_SVE<SQ8FP64Kernel::L2>;
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces
