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
#include "vecsim/spaces/IP/IP_SSE4_SQ8_SQ8.h"
#include "vecsim/types/sq8.h"
#include "vecsim/utils/alignment.h"

namespace {

// ||x - y||^2 = ||x||^2 + ||y||^2 - 2 * IP(x, y), from the stored SUM_SQUARES metadata, as the
// scalar SQ8_SQ8_L2Sqr does.
template <unsigned char residual> // 0..15
float SQ8_SQ8_L2SqrSIMD16_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    using vecsim_types::sq8;
    const float ip = SQ8_SQ8_InnerProductSIMD16_SSE4_IMP<residual>(pVect1v, pVect2v, dimension);
    const auto *x = static_cast<const uint8_t *>(pVect1v);
    const auto *y = static_cast<const uint8_t *>(pVect2v);
    const float sum_sq_x = load_unaligned<float>(x + dimension + sq8::SUM_SQUARES * sizeof(float));
    const float sum_sq_y = load_unaligned<float>(y + dimension + sq8::SUM_SQUARES * sizeof(float));
    return sum_sq_x + sum_sq_y - 2.0f * ip;
}

} // namespace
