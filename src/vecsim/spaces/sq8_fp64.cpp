/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "vecsim/spaces/sq8_fp64.h"
#include "vecsim/spaces/quantized_kernels.h"
#include "vecsim/spaces/sq8_fp64_operands.h"
#include "vecsim/types/sq8_fp64.h"

namespace spaces {
namespace {
double storedL2(const void *left, const void *right, size_t dim) {
    const auto op = SQ8FP64_GetOperands<SQ8FP64Kernel::L2>(left, right, dim);
    double result = 0.0;
    for (size_t i = 0; i < dim; ++i) {
        const double residual = (op.min_a - op.min_b) + (op.delta_a - op.delta_b) * op.a[i] +
                                op.delta_b * (int(op.a[i]) - int(op.b[i]));
        result += residual * residual;
    }
    return result;
}

template <bool Asymmetric>
double innerProduct(const void *left, const void *right, size_t dim) {
    const auto op = SQ8FP64_GetOperands < Asymmetric ? SQ8FP64Kernel::IPQuery
                                                     : SQ8FP64Kernel::IP > (left, right, dim);
    double result = 0.0;
    for (size_t i = 0; i < dim; ++i) {
        const double y = Asymmetric ? load_unaligned<double>(op.b + i * sizeof(double))
                                    : op.min_b + op.delta_b * op.b[i];
        result += (op.min_a + op.delta_a * op.a[i]) * y;
    }
    return 1.0 - result;
}
} // namespace

double L2_SQ8FP64(const void *left, const void *right, size_t dim) {
    return storedL2(left, right, dim);
}
double L2_SQ8FP64_FP64(const void *left, const void *right, size_t dim) {
    return quantized::StoredQueryL2<vecsim_types::sq8_fp64>(left, right, dim);
}
double IP_SQ8FP64(const void *left, const void *right, size_t dim) {
    return innerProduct<false>(left, right, dim);
}
double IP_SQ8FP64_FP64(const void *left, const void *right, size_t dim) {
    return innerProduct<true>(left, right, dim);
}
} // namespace spaces
