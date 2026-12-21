/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include <arm_sve.h>
#include "vecsim/spaces/sq8_fp64_integer.h"

// Stored-to-stored FP64 SQ8 IP and L2 from exact integer code sums (see sq8_fp64_integer.h).
// SVE.cpp and SVE2.cpp both compile this header with different target flags, so it stays in an
// anonymous namespace to keep the two copies apart.
namespace spaces {
namespace {

template <SQ8FP64Kernel Kernel>
double SQ8FP64_IntegerDistance_SVE(const void *left, const void *right, size_t dim) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    const svbool_t all = svptrue_b8();
    const svuint8_t ones = svdup_u8(1);
    svuint32_t ab = svdup_u32(0);
    svuint32_t aa = svdup_u32(0);
    svuint32_t dd = svdup_u32(0);
    svuint32_t sum_a = svdup_u32(0);
    svuint32_t sum_b = svdup_u32(0);
    // The predicated loads zero the lanes past dim, which add nothing to any sum.
    for (size_t i = 0; i < dim; i += svcntb()) {
        const svbool_t pg = svwhilelt_b8_u64(i, dim);
        const svuint8_t va = svld1_u8(pg, op.a + i);
        const svuint8_t vb = svld1_u8(pg, op.b + i);
        ab = svdot_u32(ab, va, vb);
        sum_a = svdot_u32(sum_a, va, ones);
        sum_b = svdot_u32(sum_b, vb, ones);
        if constexpr (Kernel == SQ8FP64Kernel::L2) {
            aa = svdot_u32(aa, va, va);
            const svuint8_t d = svabd_u8_x(all, va, vb); // (a - b)^2 == |a - b|^2
            dd = svdot_u32(dd, d, d);
        }
    }
    SQ8FP64CodeSums s;
    s.a = svaddv_u32(svptrue_b32(), sum_a);
    s.b = svaddv_u32(svptrue_b32(), sum_b);
    s.ab = svaddv_u32(svptrue_b32(), ab);
    s.aa = svaddv_u32(svptrue_b32(), aa);
    s.dd = svaddv_u32(svptrue_b32(), dd);
    return SQ8FP64_CombineCodeSums<Kernel>(op, dim, s);
}

} // namespace
} // namespace spaces
