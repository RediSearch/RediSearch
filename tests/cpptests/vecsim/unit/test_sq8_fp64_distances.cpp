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
#include <optional>
#include <random>
#include <string_view>
#include <vector>
#include "gtest/gtest.h"
#include "vecsim/index_factories/components/components_factory.h"
#include "vecsim/spaces/IP_space.h"
#include "vecsim/spaces/L2_space.h"
#include "vecsim/spaces/sq8_fp64.h"
#include "vecsim/spaces/sq8_fp64_integer.h"
#include "vecsim/spaces/functions/AVX512F.h"
#include "vecsim/spaces/functions/SSE4.h"
#include "vecsim/spaces/functions/AVX2.h"
#include "vecsim/spaces/functions/AVX512F_BW_VL_VNNI.h"
#include "vecsim/spaces/functions/AVX2_FMA.h"
#include "vecsim/spaces/functions/NEON.h"
#include "vecsim/spaces/functions/NEON_DOTPROD.h"
#include "vecsim/spaces/functions/SVE.h"
#include "vecsim/spaces/functions/SVE2.h"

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
using Features = decltype(spaces::getCpuOptimizationFeatures());

constexpr size_t kExactDim = spaces::UINT8_MAX_EXACT_SIMD_DIM;
constexpr size_t kAnyDim = std::numeric_limits<size_t>::max();

// One SIMD implementation of a kernel. It is valid for dims in [min_dim, max_dim], and the
// dispatcher may choose it there while `supported` holds.
struct Tier {
    const char *name;
    Chooser choose;
    bool (*supported)(const Features &);
    void (*disable)(Features &);
    size_t min_dim = 1;
    size_t max_dim = kAnyDim;
    bool integer() const { return max_dim == kExactDim; }
};

struct KernelUnderTest {
    const char *name;
    // `right` is an FP64 query rather than SQ8 storage.
    bool query;
    bool l2;
    spaces::dist_func_t<double> scalar;
    DispatchFunc dispatch;
    // In the dispatcher's order of preference.
    std::vector<Tier> tiers;
};

std::vector<KernelUnderTest> kernelsUnderTest() {
    std::vector<KernelUnderTest> kernels = {
        {"IP", false, false, spaces::IP_SQ8FP64, spaces::IP_SQ8FP64_GetDistFunc},
        {"IPQuery", true, false, spaces::IP_SQ8FP64_FP64, spaces::IP_SQ8FP64_FP64_GetDistFunc},
        {"L2", false, true, spaces::L2_SQ8FP64, spaces::L2_SQ8FP64_GetDistFunc},
        {"L2Query", true, true, spaces::L2_SQ8FP64_FP64, spaces::L2_SQ8FP64_FP64_GetDistFunc},
    };
    // Choosers indexed like `kernels`; the integer ones exist for the stored kinds only.
    using Choosers = std::array<Chooser, 4>;
    [[maybe_unused]] const auto add = [&](const char *name, const Choosers &fp,
                                          const Choosers &integer, auto supported, auto disable,
                                          size_t lanes, size_t integer_min_dim = 1) {
        for (size_t k = 0; k < kernels.size(); ++k) {
            if (integer[k]) {
                kernels[k].tiers.push_back(
                    {name, integer[k], supported, disable, integer_min_dim, kExactDim});
            }
            // Where a tier has both kinds, choosing the integer kernel disables the flag the
            // double kernel needs too, so the double one is chosen only outside the integer
            // range, as in the dispatcher.
            if (fp[k]) {
                kernels[k].tiers.push_back({name, fp[k], supported, disable, lanes, kAnyDim});
            }
        }
    };
    [[maybe_unused]] const Choosers none{};
#define SQ8FP64_FP_CHOOSERS(tier)                                                                  \
    Choosers{spaces::Choose_SQ8FP64_IP_implementation_##tier,                                      \
             spaces::Choose_SQ8FP64_FP64_IP_implementation_##tier,                                 \
             spaces::Choose_SQ8FP64_L2_implementation_##tier,                                      \
             spaces::Choose_SQ8FP64_FP64_L2_implementation_##tier}
#define SQ8FP64_INT_CHOOSERS(tier)                                                                 \
    Choosers{spaces::Choose_SQ8FP64_INT_IP_implementation_##tier, nullptr,                         \
             spaces::Choose_SQ8FP64_INT_L2_implementation_##tier, nullptr}
#ifdef OPT_SVE2
    add(
        "SVE2", SQ8FP64_FP_CHOOSERS(SVE2), SQ8FP64_INT_CHOOSERS(SVE2),
        [](const Features &f) -> bool { return f.sve2; }, [](Features &f) { f.sve2 = 0; }, 1,
        spaces::SQ8FP64_INT_MIN_DIM_SVE);
#endif
#ifdef OPT_SVE
    add(
        "SVE", SQ8FP64_FP_CHOOSERS(SVE), SQ8FP64_INT_CHOOSERS(SVE),
        [](const Features &f) -> bool { return f.sve; }, [](Features &f) { f.sve = 0; }, 1,
        spaces::SQ8FP64_INT_MIN_DIM_SVE);
#endif
#ifdef OPT_NEON_DOTPROD
    add(
        "NEON_DOTPROD integer", none, SQ8FP64_INT_CHOOSERS(NEON_DOTPROD),
        [](const Features &f) -> bool { return f.asimddp; }, [](Features &f) { f.asimddp = 0; }, 1,
        spaces::SQ8FP64_INT_MIN_DIM_NEON_DOTPROD);
#endif
#ifdef OPT_NEON
    add(
        "NEON integer", none, SQ8FP64_INT_CHOOSERS(NEON),
        [](const Features &f) -> bool { return f.asimd; }, [](Features &f) { f.asimd = 0; }, 1,
        spaces::SQ8FP64_INT_MIN_DIM_NEON);
#endif
#ifdef OPT_AVX512_F_BW_VL_VNNI
    add(
        "AVX512F_BW_VL_VNNI", none, SQ8FP64_INT_CHOOSERS(AVX512F_BW_VL_VNNI),
        [](const Features &f) -> bool {
            return f.avx512f && f.avx512bw && f.avx512vl && f.avx512vnni;
        },
        [](Features &f) { f.avx512vnni = 0; }, 1, spaces::SQ8FP64_INT_MIN_DIM_VNNI);
#endif
#ifdef OPT_AVX2
    // Disabling avx2 here also rules out the AVX2 double tiers, as it does in the dispatcher.
    add(
        "AVX2 integer", none, SQ8FP64_INT_CHOOSERS(AVX2),
        [](const Features &f) -> bool { return f.avx2; }, [](Features &f) { f.avx2 = 0; }, 1,
        spaces::SQ8FP64_INT_MIN_DIM_AVX2);
#endif
#ifdef OPT_AVX512F
    add(
        "AVX512F", SQ8FP64_FP_CHOOSERS(AVX512F), none,
        [](const Features &f) -> bool { return f.avx512f; }, [](Features &f) { f.avx512f = 0; }, 8);
#endif
#ifdef OPT_AVX2_FMA
    add(
        "AVX2_FMA", SQ8FP64_FP_CHOOSERS(AVX2_FMA), none,
        [](const Features &f) -> bool { return f.avx2 && f.fma3; }, [](Features &f) { f.fma3 = 0; },
        4);
#endif
#ifdef OPT_AVX2
    add(
        "AVX2", SQ8FP64_FP_CHOOSERS(AVX2), none, [](const Features &f) -> bool { return f.avx2; },
        [](Features &f) { f.avx2 = 0; }, 4);
#endif
#ifdef OPT_SSE4
    add(
        "SSE4", SQ8FP64_FP_CHOOSERS(SSE4), none, [](const Features &f) -> bool { return f.sse4_1; },
        [](Features &f) { f.sse4_1 = 0; }, 2);
#endif
#undef SQ8FP64_FP_CHOOSERS
#undef SQ8FP64_INT_CHOOSERS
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

// The values followed by their sum, as the IP query kernels read it; L2 ignores the sum.
UnalignedBlob queryBlob(const std::vector<double> &values) {
    const size_t body = values.size() * sizeof(double);
    UnalignedBlob blob{std::vector<uint8_t>(1 + body + sizeof(double))};
    std::memcpy(blob.bytes.data() + 1, values.data(), body);
    const double sum = std::accumulate(values.begin(), values.end(), 0.0);
    std::memcpy(blob.bytes.data() + 1 + body, &sum, sizeof(sum));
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
// multiply-adds that build each term, and the integer kernels combine exact code sums instead of
// summing products, so each term and each partial sum can round differently by a few ulps of the
// largest magnitude it involves.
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

bool inRange(const Tier &tier, size_t dim) { return dim >= tier.min_dim && dim <= tier.max_dim; }

// Checks that the dispatcher picks every SIMD tier this CPU supports in order of preference, then
// the scalar kernel, and that every supported tier agrees with the scalar kernel within
// `tolerance`.
void expectEveryTierMatchesScalar(const KernelUnderTest &kernel, size_t dim, const void *left,
                                  const void *right, double tolerance) {
    const auto supported = spaces::getCpuOptimizationFeatures();
    auto features = supported;
    const auto expectChosen = [&](const char *tier, spaces::dist_func_t<double> chosen) {
        unsigned char alignment = 99;
        ASSERT_EQ(kernel.dispatch(dim, &alignment, &features), chosen)
            << kernel.name << " " << tier << " dim " << dim;
        EXPECT_EQ(alignment, 0) << kernel.name << " " << tier << " dim " << dim;
    };
    for (const auto &tier : kernel.tiers) {
        if (tier.supported(features) && inRange(tier, dim)) {
            expectChosen(tier.name, tier.choose(dim));
            tier.disable(features);
        }
    }
    expectChosen("scalar", kernel.scalar);

    const double expected = kernel.scalar(left, right, dim);
    for (const auto &tier : kernel.tiers) {
        if (tier.supported(supported) && inRange(tier, dim)) {
            EXPECT_NEAR(tier.choose(dim)(left, right, dim), expected, tolerance)
                << kernel.name << " " << tier.name << (tier.integer() ? " integer" : "") << " dim "
                << dim;
        }
    }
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

// delta^2 overflows double, so the integer kernels' combination of code sums overflows although the
// distance is exact; they must still return it.
TEST_P(SQ8FP64SIMDDistances, ZeroCodeSumsStayExactWhenTheDeltaSquaredOverflows) {
    const size_t dim = GetParam();
    const double delta = 1e155;
    ASSERT_TRUE(std::isinf(delta * delta));
    const RandomInputs in = randomInputs(dim);
    const UnalignedBlob a = storedBlob(in.codes_a, 0.0, delta);
    const UnalignedBlob same = storedBlob(in.codes_a, 0.0, delta);
    const UnalignedBlob zeros = storedBlob(std::vector<uint8_t>(dim, 0), 0.0, delta);
    for (const auto &kernel : kernelsUnderTest()) {
        if (kernel.query) {
            continue;
        }
        // L2 of identical vectors is 0; IP against all-zero codes with a zero minimum is 1 - 0.
        const void *right = kernel.l2 ? same.data() : zeros.data();
        const double expected = kernel.l2 ? 0.0 : 1.0;
        EXPECT_EQ(kernel.scalar(a.data(), right, dim), expected) << kernel.name;
        expectEveryTierMatchesScalar(kernel, dim, a.data(), right, 0.0);
        expectEveryTierMatchesScalar(kernel, dim, right, a.data(), 0.0);
    }
}

// Inputs whose per-element terms are finite but whose code-sum combination overflows, into inf * 0
// or inf - inf. Every tier must return the scalar result, which is exact here, including inf.
TEST(SQ8FP64Dispatch, EveryTierMatchesScalarWhenTheCodeSumCombinationOverflows) {
    struct Case {
        const char *name;
        bool l2;
        size_t dim;
        uint8_t code_a;
        double min_a, delta_a;
        uint8_t code_b;
        double min_b, delta_b;
        double expected;
    };
    const double inf = std::numeric_limits<double>::infinity();
    const std::vector<Case> cases = {
        // min_b * delta_a (or min_a * delta_b, swapped) overflows and meets a code sum of 0.
        {"IP overflowing min-delta product times zero sum", false, 32, 0, 0.0, 1e200, 0, 1e200, 1.0,
         1.0},
        // dim * min_b overflows while min_a is 0.
        {"IP zero min times overflowing min", false, 1000, 0, 0.0, 1.0, 0, 1e306, 1.0, 1.0},
        // A distance that is truly infinite stays infinite.
        {"L2 overflowing offset", true, 32, 7, 1e306, 1.0, 7, 0.0, 1.0, inf},
        // Equal values from different deltas: the delta terms overflow and cancel as inf - inf.
        {"L2 equal values, different deltas", true, 32, 1, 0.0, 2e155, 2, 0.0, 1e155, 0.0},
    };
    const auto features = spaces::getCpuOptimizationFeatures();
    for (const auto &c : cases) {
        const UnalignedBlob a =
            storedBlob(std::vector<uint8_t>(c.dim, c.code_a), c.min_a, c.delta_a);
        const UnalignedBlob b =
            storedBlob(std::vector<uint8_t>(c.dim, c.code_b), c.min_b, c.delta_b);
        for (const auto &kernel : kernelsUnderTest()) {
            if (kernel.query || kernel.l2 != c.l2) {
                continue;
            }
            EXPECT_EQ(kernel.scalar(a.data(), b.data(), c.dim), c.expected) << c.name;
            for (const auto &tier : kernel.tiers) {
                if (tier.supported(features) && inRange(tier, c.dim)) {
                    EXPECT_EQ(tier.choose(c.dim)(a.data(), b.data(), c.dim), c.expected)
                        << c.name << " " << tier.name;
                    EXPECT_EQ(tier.choose(c.dim)(b.data(), a.data(), c.dim), c.expected)
                        << c.name << " " << tier.name << " swapped";
                }
            }
        }
    }
}

TEST(SQ8FP64Dispatch, EveryTierMatchesScalarWhenTheQueryIPCombinationOverflows) {
    // Every stored value is +-1e305 and every query value 125, but delta_a * sum(x * y) overflows.
    const double min = -1e305;
    const double delta = 2e305 / 255;
    std::vector<uint8_t> alternating(16);
    for (size_t i = 0; i < alternating.size(); ++i) {
        alternating[i] = i % 2 ? 255 : 0;
    }
    // All 255: the sum is a finite 1e308, but the combination is -inf.
    // Alternating: the sum is about 0, but the combination is inf - inf.
    const std::vector<std::vector<uint8_t>> codes = {std::vector<uint8_t>(8, 255), alternating};
    const auto features = spaces::getCpuOptimizationFeatures();
    for (const auto &kernel : kernelsUnderTest()) {
        if (!kernel.query || kernel.l2) {
            continue;
        }
        for (const auto &c : codes) {
            const size_t dim = c.size();
            const UnalignedBlob blob = storedBlob(c, min, delta);
            const UnalignedBlob query = queryBlob(std::vector<double>(dim, 125.0));
            const double expected = kernel.scalar(blob.data(), query.data(), dim);
            ASSERT_TRUE(std::isfinite(expected)) << kernel.name;
            for (const auto &tier : kernel.tiers) {
                if (tier.supported(features) && inRange(tier, dim)) {
                    EXPECT_EQ(tier.choose(dim)(blob.data(), query.data(), dim), expected)
                        << kernel.name << " " << tier.name;
                }
            }
        }
    }
}

TEST(SQ8FP64Dispatch, EveryTierMatchesScalarWhenTheSIMDCombinationIsNotADistance) {
    struct Case {
        const char *name;
        const char *kernel;
        size_t dim;
        UnalignedBlob left;
        UnalignedBlob right;
        // Unset: any positive value.
        std::optional<double> expected;
        // Whether the scalar residual is fused is the compiler's choice (GCC fuses it by default on
        // aarch64), so the scalar kernel may give this value or infinity.
        bool fused_scalar_overflows = false;
    };
    std::vector<uint8_t> huge_codes(8, 0);
    huge_codes.back() = 255;
    std::vector<double> huge(8, 0.0);
    huge.back() = 0x1p600;
    std::vector<uint8_t> alternating(16);
    for (size_t i = 0; i < alternating.size(); ++i) {
        alternating[i] = i % 2 ? 0 : 255;
    }
    std::vector<uint8_t> sparse(32, 255);
    sparse[0] = sparse[1] = 0;
    const double tiny = 0x1p-538;
    std::vector<Case> cases;
    // A fused residual keeps the rounding error of delta * 255, about 2^544, and its square
    // overflows.
    cases.push_back({"L2Query of a vector against itself", "L2Query", 8,
                     storedBlob(huge_codes, 0.0, 0x1p600 / 255), queryBlob(huge), 0.0, true});
    // Every lane sums products of one sign and overflows; the scalar sum cancels pairwise.
    cases.push_back({"IP of +-1 against 2^1023", "IP", 16,
                     storedBlob(std::vector<uint8_t>(16, 0), 0x1p1023, 1.0),
                     storedBlob(alternating, -1.0, 2.0 / 255), 1.0});
    // delta_b * delta_b underflows to zero and leaves the negative cross term.
    cases.push_back({"L2 of subnormal squares", "L2", 32,
                     storedBlob(std::vector<uint8_t>(32, 0), 0.0, 1.0),
                     storedBlob(sparse, -255 * tiny, tiny), std::nullopt});
    const auto features = spaces::getCpuOptimizationFeatures();
    const auto kernels = kernelsUnderTest();
    for (const auto &c : cases) {
        const auto kernel = std::find_if(kernels.begin(), kernels.end(), [&](const auto &k) {
            return std::string_view(k.name) == c.kernel;
        });
        ASSERT_NE(kernel, kernels.end()) << c.name;
        const double expected = kernel->scalar(c.left.data(), c.right.data(), c.dim);
        if (c.fused_scalar_overflows && std::isinf(expected)) {
            EXPECT_GT(expected, 0.0) << c.name;
        } else if (c.expected) {
            EXPECT_EQ(expected, *c.expected) << c.name;
        } else {
            EXPECT_GT(expected, 0.0) << c.name;
        }
        for (const auto &tier : kernel->tiers) {
            if (tier.supported(features) && inRange(tier, c.dim)) {
                const auto distance = tier.choose(c.dim);
                EXPECT_EQ(distance(c.left.data(), c.right.data(), c.dim), expected)
                    << c.name << " " << tier.name;
                if (!kernel->query) {
                    EXPECT_EQ(distance(c.right.data(), c.left.data(), c.dim), expected)
                        << c.name << " " << tier.name << " swapped";
                }
            }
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

// Every residual class of the 2-, 4- and 8-lane x86 registers (blocks of 4, 8 and 16) and of
// the 16-, 32- and 64-byte integer blocks, then sizes that run the main loops many times and
// leave SVE partial chunks at any vector length.
INSTANTIATE_TEST_SUITE_P(Residuals, SQ8FP64SIMDDistances, testing::Range(size_t{1}, size_t{41}));
INSTANTIATE_TEST_SUITE_P(IntegerResiduals, SQ8FP64SIMDDistances,
                         testing::Range(size_t{64}, size_t{129}));
INSTANTIATE_TEST_SUITE_P(HighDim, SQ8FP64SIMDDistances,
                         testing::Values(size_t{255}, size_t{768}, size_t{1024}, size_t{1031},
                                         size_t{1536}));

// The integer kernels combine exact code sums with min and delta, so their rounding error is
// relative to those terms, not to the result. On centered data the terms cancel to a result near
// zero, and the error is no longer small relative to it. That is accepted on purpose: it stays a
// few ulps of the terms (about 1e-11 at dim 4096), far below the SQ8 reconstruction error of up to
// delta / 2 per element.
class SQ8FP64CenteredDistances : public testing::TestWithParam<size_t> {};

TEST_P(SQ8FP64CenteredDistances, StoredKernelsStayWithinTheCombinationBound) {
    const size_t dim = GetParam();
    std::mt19937_64 rng(dim);
    std::uniform_int_distribution<int> code(127, 128);
    std::vector<uint8_t> codes_a(dim);
    std::vector<uint8_t> codes_b(dim);
    for (size_t i = 0; i < dim; ++i) {
        codes_a[i] = code(rng);
        codes_b[i] = code(rng);
    }
    // Both vectors reconstruct to within one step of zero; a has the larger delta, as the L2
    // kernels arrange.
    const double delta_a = 2.0 / 255 * (1 + 1.0 / 64);
    const double delta_b = 2.0 / 255;
    const double min_a = -1.0 - 128 * (delta_a - delta_b);
    const double min_b = -1.0 + delta_b / 3;
    const UnalignedBlob a = storedBlob(codes_a, min_a, delta_a);
    const UnalignedBlob b = storedBlob(codes_b, min_b, delta_b);

    double sum_a = 0, sum_b = 0, sum_ab = 0, sum_aa = 0, sum_dd = 0;
    for (size_t i = 0; i < dim; ++i) {
        const double x = codes_a[i];
        const double y = codes_b[i];
        sum_a += x;
        sum_b += y;
        sum_ab += x * y;
        sum_aa += x * x;
        sum_dd += (x - y) * (x - y);
    }
    // The magnitudes of the terms each integer kernel combines (see sq8_fp64_integer.h).
    const double n = static_cast<double>(dim);
    const double ip_terms = n * std::abs(min_a * min_b) + std::abs(min_a) * delta_b * sum_b +
                            std::abs(min_b) * delta_a * sum_a + delta_a * delta_b * sum_ab;
    const double dm = std::abs(min_a - min_b);
    const double ddelta = delta_a - delta_b;
    const double l2_terms =
        n * dm * dm + 2 * dm * (ddelta * sum_a + delta_b * std::abs(sum_a - sum_b)) +
        ddelta * ddelta * sum_aa + 2 * ddelta * delta_b * std::abs(sum_aa - sum_ab) +
        delta_b * delta_b * sum_dd;
    const double eps = std::numeric_limits<double>::epsilon();
    for (const auto &kernel : kernelsUnderTest()) {
        if (kernel.query) {
            continue;
        }
        const double tolerance = 8 * eps * (kernel.l2 ? l2_terms : ip_terms);
        EXPECT_LT(tolerance, 1e-6 * delta_b * delta_b) << kernel.name;
        expectEveryTierMatchesScalar(kernel, dim, a.data(), b.data(), tolerance);
        expectEveryTierMatchesScalar(kernel, dim, b.data(), a.data(), tolerance);
    }
}

INSTANTIATE_TEST_SUITE_P(Centered, SQ8FP64CenteredDistances,
                         testing::Values(size_t{64}, size_t{768}, size_t{1536}, size_t{4096}));

// At the largest dim whose code sums fit int32, all-255 codes give the largest sums. Distinct
// deltas and nonzero mins make every code sum count toward the result, and with integer mins and
// deltas every kernel, scalar included, must return the exact integer result.
TEST(SQ8FP64Dispatch, IntegerKernelsAreExactAtTheirBoundAndStopThere) {
    const size_t dim = kExactDim;
    const double n = static_cast<double>(dim);
    // `a` holds 1 + 2 * 255 = 511; the L2 operands hold 255 or 0, the IP ones 256 or 1.
    const UnalignedBlob a = storedBlob(std::vector<uint8_t>(dim, 255), 1.0, 2.0);
    const UnalignedBlob l2_full = storedBlob(std::vector<uint8_t>(dim, 255), 0.0, 1.0);
    const UnalignedBlob l2_empty = storedBlob(std::vector<uint8_t>(dim, 0), 0.0, 1.0);
    const UnalignedBlob ip_full = storedBlob(std::vector<uint8_t>(dim, 255), 1.0, 1.0);
    const UnalignedBlob ip_empty = storedBlob(std::vector<uint8_t>(dim, 0), 1.0, 1.0);
    ASSERT_LT(255.0 * 255.0 * n, 0x1p31);
    const auto features = spaces::getCpuOptimizationFeatures();
    for (const auto &kernel : kernelsUnderTest()) {
        if (kernel.query) {
            continue;
        }
        struct Case {
            const void *left;
            const void *right;
            double expected;
        };
        const std::vector<Case> cases =
            kernel.l2 ? std::vector<Case>{{a.data(), l2_full.data(), 256.0 * 256.0 * n},
                                          {l2_full.data(), a.data(), 256.0 * 256.0 * n},
                                          {a.data(), l2_empty.data(), 511.0 * 511.0 * n},
                                          {l2_empty.data(), a.data(), 511.0 * 511.0 * n}}
                      : std::vector<Case>{{a.data(), ip_full.data(), 1.0 - 511.0 * 256.0 * n},
                                          {ip_full.data(), a.data(), 1.0 - 511.0 * 256.0 * n},
                                          {a.data(), ip_empty.data(), 1.0 - 511.0 * n}};
        for (const auto &c : cases) {
            EXPECT_EQ(kernel.scalar(c.left, c.right, dim), c.expected) << kernel.name;
            for (const auto &tier : kernel.tiers) {
                if (tier.integer() && tier.supported(features)) {
                    EXPECT_EQ(tier.choose(dim)(c.left, c.right, dim), c.expected)
                        << kernel.name << " " << tier.name;
                }
            }
        }
        // The dispatcher picks the most preferred supported tier at the bound, which is an
        // integer one wherever this CPU supports any, and no integer tier past it.
        const auto preferred =
            std::find_if(kernel.tiers.begin(), kernel.tiers.end(),
                         [&](const Tier &tier) { return tier.supported(features); });
        if (preferred != kernel.tiers.end()) {
            EXPECT_EQ(kernel.dispatch(dim, nullptr, &features), preferred->choose(dim))
                << kernel.name << " " << preferred->name;
            const bool any_integer =
                std::any_of(kernel.tiers.begin(), kernel.tiers.end(), [&](const Tier &tier) {
                    return tier.integer() && tier.supported(features);
                });
            EXPECT_EQ(preferred->integer(), any_integer) << kernel.name << " " << preferred->name;
        }
        const auto beyond = kernel.dispatch(dim + 1, nullptr, &features);
        for (const auto &tier : kernel.tiers) {
            if (tier.integer()) {
                EXPECT_NE(beyond, tier.choose(dim + 1)) << kernel.name << " " << tier.name;
            }
        }
    }
}
} // namespace
