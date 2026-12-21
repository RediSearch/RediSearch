/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>
#include <random>
#include <vector>
#include "gtest/gtest.h"
#include "vecsim/index_factories/components/components_factory.h"
#include "vecsim/spaces/IP_space.h"
#include "vecsim/spaces/L2_space.h"
#include "vecsim/spaces/sq8_fp64.h"
#include "vecsim/spaces/functions/AVX512F.h"
#include "vecsim/spaces/functions/SVE2.h"
#include "vecsim/spaces/functions/SSE4.h"
#include "vecsim/spaces/functions/AVX2.h"
#include "vecsim/spaces/functions/AVX512F_BW_VL_VNNI.h"
#include "vecsim/spaces/functions/AVX2_FMA.h"
#include "vecsim/spaces/functions/NEON.h"
#include "vecsim/spaces/functions/SVE.h"

namespace {
using vecsim_types::sq8_fp64;

std::vector<double> reconstruct(const void *blob, size_t dim, double &delta) {
    const auto *bytes = static_cast<const uint8_t *>(blob);
    double minimum;
    std::memcpy(&minimum, bytes + dim, sizeof(double));
    std::memcpy(&delta, bytes + dim + sizeof(double), sizeof(double));
    std::vector<double> values(dim);
    for (size_t i = 0; i < dim; ++i) {
        values[i] = minimum + delta * bytes[i];
    }
    return values;
}

template <VecSimMetric Metric>
double reference(const std::vector<double> &a, const std::vector<double> &b) {
    double result = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
        if constexpr (Metric == VecSimMetric_L2) {
            const double residual = a[i] - b[i];
            result += residual * residual;
        } else {
            result += a[i] * b[i];
        }
    }
    return Metric == VecSimMetric_L2 ? result : 1.0 - result;
}

void normalize(std::vector<double> &values) {
    const double norm =
        std::sqrt(std::inner_product(values.begin(), values.end(), values.begin(), 0.0));
    for (auto &value : values) {
        value /= norm;
    }
}

void checkBound(VecSimMetric metric, double actual, double expected, double delta_a, double delta_b,
                const std::vector<double> &a, const std::vector<double> &b) {
    double norm1_a = 0.0;
    double norm1_b = 0.0;
    double scale = 1.0;
    for (size_t i = 0; i < a.size(); ++i) {
        norm1_a += std::abs(a[i]);
        norm1_b += std::abs(b[i]);
        scale = std::max({scale, std::abs(a[i]), std::abs(b[i])});
    }
    const double error_a =
        std::ranges::all_of(a, [&](double value) { return value == a.front(); }) ? 0.0 : delta_a;
    const double error_b =
        std::ranges::all_of(b, [&](double value) { return value == b.front(); }) ? 0.0 : delta_b;
    const double slack = 64 * std::numeric_limits<double>::epsilon() * (a.size() + 1) * scale;
    if (metric == VecSimMetric_L2) {
        EXPECT_GE(actual, 0.0);
        EXPECT_LE(std::abs(std::sqrt(actual) - std::sqrt(expected)),
                  (error_a + error_b) * std::sqrt(double(a.size())) / 2 + slack);
    } else {
        EXPECT_LE(std::abs(actual - expected), error_a * norm1_b / 2 + error_b * norm1_a / 2 +
                                                   a.size() * error_a * error_b / 4 +
                                                   slack * scale);
    }
}

template <VecSimMetric Metric>
void checkDistances(size_t dim, bool nearly_parallel) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components = CreateSQ8FP64IndexComponents<Metric>(allocator, dim);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    std::vector<double> a(dim);
    std::vector<double> b(dim);
    for (size_t i = 0; i < dim; ++i) {
        a[i] = 0.31 * (int(i % 7) - 3) + 0.11;
        b[i] = nearly_parallel ? a[i] + 1e-7 * i : 0.23 * (int(i % 5) - 2) - 0.07;
    }
    if constexpr (Metric == VecSimMetric_Cosine) {
        normalize(a);
        normalize(b);
    }
    const size_t input_size = dim * sizeof(double);
    const auto left = preprocessors->preprocessForStorage(a.data(), input_size);
    const auto right = preprocessors->preprocessForStorage(b.data(), input_size);
    const auto query = preprocessors->preprocessQuery(b.data(), input_size);
    const auto combined = preprocessors->preprocess(b.data(), input_size);
    EXPECT_EQ(std::memcmp(right.get(), combined.getStorageBlob(),
                          sq8_fp64::storage_bytes_count<Metric>(dim)),
              0);
    EXPECT_EQ(
        std::memcmp(query.get(), combined.getQueryBlob(), sq8_fp64::query_bytes_count<Metric>(dim)),
        0);
    double delta_a;
    double delta_b;
    const auto ra = reconstruct(left.get(), dim, delta_a);
    const auto rb = reconstruct(right.get(), dim, delta_b);
    const double symmetric = calculator->calcDistance(left.get(), right.get(), dim);
    const double asymmetric = calculator->calcDistanceForQuery(left.get(), query.get(), dim);
    EXPECT_NEAR(symmetric, reference<Metric>(ra, rb), 1e-13 * (dim + 1));
    EXPECT_NEAR(asymmetric, reference<Metric>(ra, b), 1e-13 * (dim + 1));
    checkBound(Metric, symmetric, reference<Metric>(a, b), delta_a, delta_b, a, b);
    checkBound(Metric, asymmetric, reference<Metric>(a, b), delta_a, 0, a, b);
    EXPECT_DOUBLE_EQ(
        calculator->getDistanceDispatch(DistanceMode::StoredToStored)(left.get(), right.get(), dim),
        symmetric);
    EXPECT_DOUBLE_EQ(
        calculator->getDistanceDispatch(DistanceMode::StoredToQuery)(left.get(), query.get(), dim),
        asymmetric);
    const auto self_query = preprocessors->preprocessQuery(a.data(), input_size);
    checkBound(Metric, calculator->calcDistanceForQuery(left.get(), self_query.get(), dim),
               reference<Metric>(a, a), delta_a, 0, a, a);
}

TEST(SQ8FP64Distances, MetricsReconstructionAndAnalyticalBounds) {
    for (size_t dim : {1, 3, 4, 5, 17}) {
        checkDistances<VecSimMetric_L2>(dim, false);
        checkDistances<VecSimMetric_IP>(dim, false);
        checkDistances<VecSimMetric_Cosine>(dim, false);
        checkDistances<VecSimMetric_Cosine>(dim, true);
    }
}

TEST(SQ8FP64Distances, OriginalDoubleTopTwoRanking) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components = CreateSQ8FP64IndexComponents<VecSimMetric_L2>(allocator, 3);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const std::vector<double> query(3, 1e8 + 3);
    const auto processed = preprocessors->preprocessQuery(query.data(), 3 * sizeof(double));
    const std::array<double, 4> offsets = {0, 2, 5, 9};
    const std::array<double, 4> expected = {27, 3, 12, 108};
    std::array<size_t, 4> original_order = {0, 1, 2, 3};
    auto quantized_order = original_order;
    std::array<double, 4> scores;
    for (size_t i = 0; i < offsets.size(); ++i) {
        const std::vector<double> input(3, 1e8 + offsets[i]);
        const auto stored = preprocessors->preprocessForStorage(input.data(), 3 * sizeof(double));
        scores[i] = calculator->calcDistanceForQuery(stored.get(), processed.get(), 3);
        EXPECT_DOUBLE_EQ(reference<VecSimMetric_L2>(input, query), expected[i]);
        EXPECT_DOUBLE_EQ(scores[i], expected[i]);
    }
    std::ranges::sort(original_order,
                      [&](size_t a, size_t b) { return expected[a] < expected[b]; });
    std::ranges::sort(quantized_order, [&](size_t a, size_t b) { return scores[a] < scores[b]; });
    EXPECT_EQ(original_order, quantized_order);
    EXPECT_EQ(quantized_order[0], 1);
    EXPECT_EQ(quantized_order[1], 2);
}

TEST(SQ8FP64Distances, DispatchAlignmentUnalignedBlobsAndInvalidMetric) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8FP64Preprocessor<VecSimMetric_L2> preprocessor(allocator, 3);
    const std::array<double, 3> input = {1e8, 1e8 + 1, 1e8 + 2};
    void *storage = nullptr;
    size_t size = input.size() * sizeof(double);
    preprocessor.preprocessForStorage(input.data(), storage, size, 0);
    std::vector<uint8_t> unaligned(size + 1);
    std::memcpy(unaligned.data() + 1, storage, size);
    unsigned char alignment = 99;
    const auto symmetric = spaces::GetDistFunc<sq8_fp64, double>(VecSimMetric_L2, 3, &alignment);
    EXPECT_EQ(alignment, 0);
    EXPECT_DOUBLE_EQ(symmetric(unaligned.data() + 1, storage, 3), 0.0);
    const auto asymmetric =
        spaces::GetDistFunc<sq8_fp64, double, double>(VecSimMetric_L2, 3, nullptr);
    std::vector<uint8_t> unaligned_query(input.size() * sizeof(double) + 1);
    std::memcpy(unaligned_query.data() + 1, input.data(), input.size() * sizeof(double));
    EXPECT_NEAR(asymmetric(unaligned.data() + 1, unaligned_query.data() + 1, 3),
                std::pow(1.0 / 255, 2), 1e-15);
    EXPECT_THROW((spaces::GetDistFunc<sq8_fp64, double>(VecSimMetric(99), 3, nullptr)),
                 std::invalid_argument);
    EXPECT_THROW((spaces::GetDistFunc<sq8_fp64, double, double>(VecSimMetric(99), 3, nullptr)),
                 std::invalid_argument);
    allocator->free_allocation(storage);
}
using Chooser = spaces::dist_func_t<double> (*)(size_t);
using DispatchFunc = spaces::dist_func_t<double> (*)(size_t, unsigned char *, const void *);

struct KernelUnderTest {
    const char *name;
    // `right` is an FP64 query rather than SQ8 storage.
    bool query;
    bool l2;
    spaces::dist_func_t<double> scalar;
    DispatchFunc dispatch;
    // A null chooser means the kernel has no implementation at that tier.
    Chooser sve2 = nullptr;
    Chooser sve = nullptr;
    Chooser neon = nullptr;
    Chooser avx512_vnni = nullptr;
    Chooser avx512f = nullptr;
    Chooser avx2_fma = nullptr;
    Chooser avx2 = nullptr;
    Chooser sse4 = nullptr;
};

#define SQ8FP64_SET_CHOOSERS(member, tier)                                                         \
    kernels[0].member = spaces::Choose_SQ8FP64_IP_implementation_##tier;                           \
    kernels[1].member = spaces::Choose_SQ8FP64_FP64_IP_implementation_##tier;                      \
    kernels[2].member = spaces::Choose_SQ8FP64_L2_implementation_##tier;                           \
    kernels[3].member = spaces::Choose_SQ8FP64_FP64_L2_implementation_##tier

std::vector<KernelUnderTest> kernelsUnderTest() {
    std::vector<KernelUnderTest> kernels = {
        {"IP", false, false, spaces::IP_SQ8FP64, spaces::IP_SQ8FP64_GetDistFunc},
        {"IPQuery", true, false, spaces::IP_SQ8FP64_FP64, spaces::IP_SQ8FP64_FP64_GetDistFunc},
        {"L2", false, true, spaces::L2_SQ8FP64, spaces::L2_SQ8FP64_GetDistFunc},
        {"L2Query", true, true, spaces::L2_SQ8FP64_FP64, spaces::L2_SQ8FP64_FP64_GetDistFunc},
    };
#ifdef OPT_SVE2
    SQ8FP64_SET_CHOOSERS(sve2, SVE2);
#endif
#ifdef OPT_SVE
    SQ8FP64_SET_CHOOSERS(sve, SVE);
#endif
#ifdef OPT_NEON
    SQ8FP64_SET_CHOOSERS(neon, NEON);
#endif
#ifdef OPT_AVX512_F_BW_VL_VNNI
    kernels[0].avx512_vnni = spaces::Choose_SQ8FP64_IP_implementation_AVX512F_BW_VL_VNNI;
#endif
#ifdef OPT_AVX512F
    SQ8FP64_SET_CHOOSERS(avx512f, AVX512F);
#endif
#ifdef OPT_AVX2_FMA
    SQ8FP64_SET_CHOOSERS(avx2_fma, AVX2_FMA);
#endif
#ifdef OPT_AVX2
    SQ8FP64_SET_CHOOSERS(avx2, AVX2);
#endif
#ifdef OPT_SSE4
    SQ8FP64_SET_CHOOSERS(sse4, SSE4);
#endif
    return kernels;
}

// The payload starts one byte into the buffer, so no kernel can rely on aligned input.
struct UnalignedBlob {
    std::vector<uint8_t> bytes;
    const void *data() const { return bytes.data() + 1; }
};

UnalignedBlob storedBlob(const std::vector<uint8_t> &codes, double minimum, double delta) {
    const size_t dim = codes.size();
    UnalignedBlob blob{
        std::vector<uint8_t>(1 + sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim))};
    uint8_t *payload = blob.bytes.data() + 1;
    std::memcpy(payload, codes.data(), dim);
    std::memcpy(payload + dim + sq8_fp64::MIN_VAL * sizeof(double), &minimum, sizeof(double));
    std::memcpy(payload + dim + sq8_fp64::DELTA * sizeof(double), &delta, sizeof(double));
    return blob;
}

UnalignedBlob queryBlob(const std::vector<double> &values) {
    UnalignedBlob blob{std::vector<uint8_t>(1 + values.size() * sizeof(double))};
    std::memcpy(blob.bytes.data() + 1, values.data(), values.size() * sizeof(double));
    return blob;
}

struct RandomInputs {
    std::vector<uint8_t> codes_a;
    std::vector<uint8_t> codes_b;
    double min_a;
    double delta_a;
    double min_b;
    double delta_b;
    std::vector<double> query;
};

RandomInputs randomInputs(size_t dim) {
    std::mt19937_64 rng(dim);
    std::uniform_int_distribution<int> code(0, 255);
    std::uniform_real_distribution<double> offset(-2.0, 2.0);
    std::uniform_real_distribution<double> step(1e-3, 2e-2);
    RandomInputs inputs{std::vector<uint8_t>(dim),
                        std::vector<uint8_t>(dim),
                        offset(rng),
                        step(rng),
                        offset(rng),
                        step(rng),
                        std::vector<double>(dim)};
    for (size_t i = 0; i < dim; ++i) {
        inputs.codes_a[i] = code(rng);
        inputs.codes_b[i] = code(rng);
        inputs.query[i] = offset(rng);
    }
    return inputs;
}

// Bound on |SIMD - scalar|. A SIMD kernel sums the same dim terms in another order, may fuse the
// multiply-adds that build each term, and the integer IP kernel combines exact code sums instead
// of summing products, so each term and each partial sum can round differently by a few ulps of
// the largest magnitude it involves.
double simdTolerance(const KernelUnderTest &kernel, const RandomInputs &in) {
    const size_t dim = in.codes_a.size();
    double magnitude = 1.0; // the IP kernels return 1 - sum
    for (size_t i = 0; i < dim; ++i) {
        const double x = in.codes_a[i];
        double lhs;
        double rhs;
        if (kernel.l2) {
            // Covers both operand orders of the stored-stored residual.
            lhs = kernel.query
                      ? std::abs(in.delta_a) * x + std::abs(in.min_a) + std::abs(in.query[i])
                      : std::abs(in.min_a) + std::abs(in.min_b) +
                            2 * (std::abs(in.delta_a) + std::abs(in.delta_b)) * 255;
            rhs = lhs;
        } else {
            lhs = std::abs(in.min_a) + std::abs(in.delta_a) * x;
            rhs = kernel.query ? std::abs(in.query[i])
                               : std::abs(in.min_b) + std::abs(in.delta_b) * in.codes_b[i];
        }
        magnitude += lhs * rhs;
    }
    return 4 * (dim + 2) * std::numeric_limits<double>::epsilon() * magnitude;
}

// Checks that every SIMD tier this CPU supports is chosen in order of preference and agrees with
// the scalar kernel within `tolerance`, then that the scalar kernel remains as the fallback.
void expectEveryTierMatchesScalar(const KernelUnderTest &kernel, size_t dim, const void *left,
                                  const void *right, double tolerance) {
    auto features = spaces::getCpuOptimizationFeatures();
    const double expected = kernel.scalar(left, right, dim);
    const auto expectTier = [&](const char *tier, spaces::dist_func_t<double> chosen) {
        unsigned char alignment = 99;
        const auto func = kernel.dispatch(dim, &alignment, &features);
        ASSERT_EQ(func, chosen) << kernel.name << " " << tier << " dim " << dim;
        EXPECT_EQ(alignment, 0) << kernel.name << " " << tier << " dim " << dim;
        EXPECT_NEAR(func(left, right, dim), expected, tolerance)
            << kernel.name << " " << tier << " dim " << dim;
    };
#ifdef OPT_SVE2
    if (features.sve2) {
        expectTier("SVE2", kernel.sve2(dim));
        features.sve2 = 0;
    }
#endif
#ifdef OPT_SVE
    if (features.sve) {
        expectTier("SVE", kernel.sve(dim));
        features.sve = 0;
    }
#endif
#ifdef OPT_NEON
    if (features.asimd) {
        expectTier("NEON", kernel.neon(dim));
        features.asimd = 0;
    }
#endif
#ifdef CPU_FEATURES_ARCH_X86_64
    // Every x86 tier needs at least 8 elements.
    if (dim >= 8) {
#ifdef OPT_AVX512_F_BW_VL_VNNI
        if (kernel.avx512_vnni && dim >= 64 && dim <= spaces::UINT8_MAX_EXACT_SIMD_DIM &&
            features.avx512f && features.avx512bw && features.avx512vl && features.avx512vnni) {
            expectTier("AVX512F_BW_VL_VNNI", kernel.avx512_vnni(dim));
            features.avx512vnni = 0;
        }
#endif
#ifdef OPT_AVX512F
        if (features.avx512f) {
            expectTier("AVX512F", kernel.avx512f(dim));
            features.avx512f = 0;
        }
#endif
#ifdef OPT_AVX2_FMA
        if (features.avx2 && features.fma3) {
            expectTier("AVX2_FMA", kernel.avx2_fma(dim));
            features.fma3 = 0;
        }
#endif
#ifdef OPT_AVX2
        if (features.avx2) {
            expectTier("AVX2", kernel.avx2(dim));
            features.avx2 = 0;
        }
#endif
#ifdef OPT_SSE4
        if (features.sse4_1) {
            expectTier("SSE4", kernel.sse4(dim));
            features.sse4_1 = 0;
        }
#endif
    }
#endif
    expectTier("scalar", kernel.scalar);
}

class SQ8FP64SIMDDistances : public testing::TestWithParam<size_t> {};

TEST_P(SQ8FP64SIMDDistances, MatchScalarOnUnalignedBlobs) {
    const size_t dim = GetParam();
    const RandomInputs in = randomInputs(dim);
    const UnalignedBlob a = storedBlob(in.codes_a, in.min_a, in.delta_a);
    const UnalignedBlob b = storedBlob(in.codes_b, in.min_b, in.delta_b);
    const UnalignedBlob query = queryBlob(in.query);
    for (const auto &kernel : kernelsUnderTest()) {
        const double tolerance = simdTolerance(kernel, in);
        if (kernel.query) {
            expectEveryTierMatchesScalar(kernel, dim, a.data(), query.data(), tolerance);
        } else {
            // Both orders, so the stored-stored L2 runs with either operand holding the larger
            // delta.
            expectEveryTierMatchesScalar(kernel, dim, a.data(), b.data(), tolerance);
            expectEveryTierMatchesScalar(kernel, dim, b.data(), a.data(), tolerance);
        }
    }
}

TEST_P(SQ8FP64SIMDDistances, L2KeepsSmallResidualsUnderLargeOffset) {
    const size_t dim = GetParam();
    // At 1e15 the spacing of doubles is 2^-3, coarser than the quantization steps, so a kernel
    // that reconstructed x_i = min + delta * code before subtracting would round the residuals
    // away. Every residual below is a short dyadic number, so offset-first kernels are exact.
    const double base = 1e15;
    const double delta = 0x1p-10;
    std::vector<uint8_t> codes(dim);
    std::vector<uint8_t> other_codes(dim);
    std::vector<double> values(dim);
    double expected_query = 0.0;
    double expected_stored = 0.0;
    for (size_t i = 0; i < dim; ++i) {
        codes[i] = 1 + i % 3;
        other_codes[i] = 2 + i % 5;
        values[i] = base + 0.125 * (i % 4);
        const double query_residual = delta * codes[i] - 0.125 * (i % 4);
        expected_query += query_residual * query_residual;
        // Against other: min difference -2^-3, deltas 2^-10 and 2^-11.
        const double stored_residual = -0.125 + delta * codes[i] - 0.5 * delta * other_codes[i];
        expected_stored += stored_residual * stored_residual;
    }
    const UnalignedBlob stored = storedBlob(codes, base, delta);
    const UnalignedBlob other = storedBlob(other_codes, base + 0.125, 0.5 * delta);
    const UnalignedBlob query = queryBlob(values);
    for (const auto &kernel : kernelsUnderTest()) {
        if (!kernel.l2) {
            continue;
        }
        const void *right = kernel.query ? query.data() : other.data();
        const double expected = kernel.query ? expected_query : expected_stored;
        EXPECT_EQ(kernel.scalar(stored.data(), right, dim), expected) << kernel.name;
        expectEveryTierMatchesScalar(kernel, dim, stored.data(), right, 0.0);
        if (!kernel.query) {
            expectEveryTierMatchesScalar(kernel, dim, right, stored.data(), 0.0);
        }
    }
}

// Every residual class of the 2-, 4- and 8-lane x86 registers (blocks of 4, 8 and 16), of the
// NEON block of 8 and of the 64-byte VNNI block, then sizes that run the main loops many times
// and leave SVE partial chunks at any vector length.
INSTANTIATE_TEST_SUITE_P(Residuals, SQ8FP64SIMDDistances, testing::Range(size_t{1}, size_t{41}));
INSTANTIATE_TEST_SUITE_P(IntegerResiduals, SQ8FP64SIMDDistances,
                         testing::Range(size_t{64}, size_t{129}));
INSTANTIATE_TEST_SUITE_P(HighDim, SQ8FP64SIMDDistances,
                         testing::Values(size_t{255}, size_t{768}, size_t{1024}, size_t{1031},
                                         size_t{1536}));

#ifdef CPU_FEATURES_ARCH_X86_64
TEST(SQ8FP64Dispatch, ShortVectorsUseScalarKernelsOnX86) {
    for (size_t dim = 1; dim < 8; ++dim) {
        for (const auto &kernel : kernelsUnderTest()) {
            unsigned char alignment = 99;
            EXPECT_EQ(kernel.dispatch(dim, &alignment, nullptr), kernel.scalar)
                << kernel.name << " dim " << dim;
            EXPECT_EQ(alignment, 0) << kernel.name << " dim " << dim;
        }
    }
}
#endif

#ifdef OPT_AVX512_F_BW_VL_VNNI
TEST(SQ8FP64Dispatch, IntegerInnerProductStaysWithinItsExactBound) {
    auto features = spaces::getCpuOptimizationFeatures();
    if (!(features.avx512f && features.avx512bw && features.avx512vl && features.avx512vnni)) {
        GTEST_SKIP() << "needs AVX512F, BW, VL and VNNI";
    }
    const size_t limit = spaces::UINT8_MAX_EXACT_SIMD_DIM;
    EXPECT_EQ(spaces::IP_SQ8FP64_GetDistFunc(limit, nullptr, &features),
              spaces::Choose_SQ8FP64_IP_implementation_AVX512F_BW_VL_VNNI(limit));
    EXPECT_EQ(spaces::IP_SQ8FP64_GetDistFunc(limit + 1, nullptr, &features),
              spaces::Choose_SQ8FP64_IP_implementation_AVX512F(limit + 1));
}
#endif
} // namespace
