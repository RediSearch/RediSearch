/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <cassert>
#include <concepts>
#include <memory>
#include <type_traits>

#include "vecsim/quantization/turboquant.h"
#include "vecsim/spaces/computer/calculator.h"
#include "vecsim/spaces/computer/preprocessor_container.h"
#include "vecsim/vec_sim_index.h"

namespace vecsim::quantization {

inline bool isTurboQuant(VecSimQuantType type) { return VecSim_IsTurboQuant(type); }
inline unsigned turboQuantBits(VecSimQuantType type) {
    assert(isTurboQuant(type));
    return type == VecSimQuant_TQ2 ? 2 : 3;
}

// The codec owns the stored-vector and prepared-query layouts. Stored vectors and prepared queries
// are identical for FP32 and FP64 input; only the input width differs.
template <typename DataType>
    requires std::same_as<DataType, float> || std::same_as<DataType, double>
class TurboQuantPreprocessor : public PreprocessorInterface {
    std::shared_ptr<TurboQuant> codec_;

public:
    TurboQuantPreprocessor(std::shared_ptr<VecSimAllocator> allocator,
                           std::shared_ptr<TurboQuant> codec)
        : PreprocessorInterface(allocator), codec_(std::move(codec)) {}

    void preprocess(const void *original_blob, void *&storage_blob, void *&query_blob,
                    size_t &storage_blob_size, size_t &query_blob_size,
                    unsigned char storage_alignment, unsigned char query_alignment) const override {
        assert(!storage_blob && !query_blob && &storage_blob_size != &query_blob_size);
        preprocessForStorage(original_blob, storage_blob, storage_blob_size, storage_alignment);
        preprocessQuery(original_blob, query_blob, query_blob_size, query_alignment);
    }
    void preprocessForStorage(const void *original_blob, void *&blob, size_t &input_blob_size,
                              unsigned char alignment) const override {
        assert(!blob);
        blob = this->allocator->allocate_aligned(codec_->storageBytes(), alignment);
        codec_->template encode<DataType>(original_blob, blob);
        input_blob_size = codec_->storageBytes();
    }
    void preprocessQuery(const void *original_blob, void *&blob, size_t &input_blob_size,
                         unsigned char alignment) const override {
        assert(!blob);
        blob = this->allocator->allocate_aligned(codec_->queryBytes(), alignment);
        codec_->template prepareQuery<DataType>(original_blob, blob);
        input_blob_size = codec_->queryBytes();
    }
    void preprocessStorageInPlace(void *original_blob, size_t input_blob_size) const override {
        assert(input_blob_size >= codec_->storageBytes());
        codec_->template encode<DataType>(original_blob, original_blob);
    }
};

// Shares the codec with the preprocessor. Dispatches capture the codec address, which stays
// stable when the tiered index installs its fitted mean. The codec computes in FP32; the result is
// widened for a double DistType.
template <typename DistType>
    requires std::same_as<DistType, float> || std::same_as<DistType, double>
class TurboQuantCalculator : public IndexCalculatorInterface<DistType> {
    std::shared_ptr<TurboQuant> codec_;

    static DistType stored(const void *codec, const void *a, const void *b, size_t) {
        return static_cast<DistType>(static_cast<const TurboQuant *>(codec)->storedDistance(a, b));
    }
    static DistType query(const void *codec, const void *stored, const void *query, size_t) {
        return static_cast<DistType>(
            static_cast<const TurboQuant *>(codec)->queryDistance(stored, query));
    }

public:
    TurboQuantCalculator(std::shared_ptr<VecSimAllocator> allocator,
                         std::shared_ptr<TurboQuant> codec)
        : IndexCalculatorInterface<DistType>(allocator), codec_(std::move(codec)) {}

    TurboQuant &codec() const { return *codec_; }

    DistType calcDistance(const void *v1, const void *v2, size_t dim) const override {
        return stored(codec_.get(), v1, v2, dim);
    }
    DistType calcDistanceForQuery(const void *candidate, const void *query_blob,
                                  size_t dim) const override {
        return query(codec_.get(), candidate, query_blob, dim);
    }
    DistanceDispatch<DistType> getDistanceDispatch(DistanceMode mode) const override {
        return DistanceDispatch<DistType>::stateful(
            codec_.get(), mode == DistanceMode::StoredToStored ? stored : query);
    }
};

// Returns the codec of a TQ2/TQ3 index, or nullptr for any other calculator.
template <typename DistType>
TurboQuant *GetTurboQuantCodec(const IndexCalculatorInterface<DistType> *calculator) {
    if constexpr (std::is_same_v<DistType, float> || std::is_same_v<DistType, double>) {
        const auto *tq = dynamic_cast<const TurboQuantCalculator<DistType> *>(calculator);
        return tq ? &tq->codec() : nullptr;
    }
    return nullptr;
}

// The rotation seed is fixed, so every TQ index of a given dim uses the same rotation.
inline constexpr uint64_t kTurboQuantSeed = 42;

// `mean` is optional float[dim], like SQ8's quantParams; NULL selects a zero mean. Throws on an
// unsupported dim or a nonfinite mean; the index factory converts that into a NULL index.
template <typename DataType = float, typename DistType = float>
    requires(std::same_as<DataType, float> && std::same_as<DistType, float>) ||
            (std::same_as<DataType, double> && std::same_as<DistType, double>)
IndexComponents<DataType, DistType>
CreateTurboQuantIndexComponents(const std::shared_ptr<VecSimAllocator> &allocator, size_t dim,
                                unsigned bits, const float *mean) {
    if (!TurboQuant::dimSupported(dim)) {
        throw std::invalid_argument("Unsupported TurboQuant dimension");
    }
    vecsim_stl::vector<float> initial_mean(dim, 0.0f, allocator);
    if (mean) {
        std::copy(mean, mean + dim, initial_mean.begin());
    }
    auto codec = std::allocate_shared<TurboQuant>(
        VecsimSTLAllocator<TurboQuant>(allocator), allocator, dim, bits, kTurboQuantSeed,
        std::span<const float>(initial_mean.data(), initial_mean.size()));
    auto *calculator = new (allocator) TurboQuantCalculator<DistType>(allocator, codec);
    // Natural allocation alignment suffices for the prepared query and preserves the header
    // alignment.
    auto *container =
        new (allocator) MultiPreprocessorsContainer<DataType, 1>(allocator, /*alignment=*/0);
    [[maybe_unused]] const int ret = container->addPreprocessor(
        new (allocator) TurboQuantPreprocessor<DataType>(allocator, codec));
    assert(ret != -1 && "TurboQuant preprocessor was not added correctly");
    return {calculator, container};
}

template <typename DataType = float, typename DistType = float>
    requires(std::same_as<DataType, float> && std::same_as<DistType, float>) ||
            (std::same_as<DataType, double> && std::same_as<DistType, double>)
size_t EstimateTurboQuantComponentsMemory(size_t dim, unsigned bits) {
    if (!TurboQuant::dimSupported(dim)) {
        throw std::invalid_argument("Unsupported TurboQuant dimension");
    }
    const size_t overhead = VecSimAllocator::getAllocationOverheadSize();
    // Calculator, container and preprocessor objects; the shared codec block (object plus
    // control block); its two float buffers; and the rotation's two buffers.
    return sizeof(TurboQuantCalculator<DistType>) +
           sizeof(MultiPreprocessorsContainer<DataType, 1>) +
           sizeof(TurboQuantPreprocessor<DataType>) + sizeof(TurboQuant) +
           sizeof(VecsimSTLAllocator<TurboQuant>) + 4 * sizeof(void *) + 8 * overhead +
           TurboQuant::sharedDataBytes(dim, bits);
}

} // namespace vecsim::quantization
