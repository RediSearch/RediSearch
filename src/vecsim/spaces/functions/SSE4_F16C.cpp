/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "SSE4_F16C.h"
#include "vecsim/spaces/normalize/normalize_naive.h"
#include "vecsim/spaces/IP/IP_SSE4_SQ8_FP16.h"
#include "vecsim/spaces/L2/L2_SSE4_SQ8_FP16.h"

namespace spaces {

void FP16_Normalize_F16C(void *vec, size_t dim) {
    float16_normalizeVector<[](float16 x) { return _cvtsh_ss(x.val); }>(vec, dim);
}

#include "implementation_chooser.h"

dist_func_t<float> Choose_SQ8_FP16_IP_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_InnerProductSIMD16_SSE4);
    return ret_dist_func;
}
dist_func_t<float> Choose_SQ8_FP16_Cosine_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_CosineSIMD16_SSE4);
    return ret_dist_func;
}
dist_func_t<float> Choose_SQ8_FP16_L2_implementation_SSE4(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_L2SqrSIMD16_SSE4);
    return ret_dist_func;
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces
