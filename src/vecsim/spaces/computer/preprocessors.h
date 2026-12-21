/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#pragma once

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstring>
#include <memory>
#include <span>
#include <type_traits>
#include <variant>

#include "vecsim/memory/vecsim_base.h"
#include "vecsim/spaces/spaces.h"
#include "vecsim/memory/memory_utils.h"
#include "vecsim/types/float16.h"
#include "vecsim/types/sq8.h"
#include "vecsim/types/sq8_fp64.h"
#include "vecsim/types/sq4.h"
#include "vecsim/utils/vecsim_stl.h"

class PreprocessorInterface : public VecsimBaseObject {
public:
    PreprocessorInterface(std::shared_ptr<VecSimAllocator> allocator)
        : VecsimBaseObject(allocator) {}
    // Combined preprocessing into both storage and query blobs. storage_alignment applies to any
    // newly allocated storage blob; query_alignment applies to any newly allocated query blob.
    // Implementations that allocate a single shared buffer for both must align it to satisfy both
    // requirements (use combineAlignments).
    virtual void preprocess(const void *original_blob, void *&storage_blob, void *&query_blob,
                            size_t &storage_blob_size, size_t &query_blob_size,
                            unsigned char storage_alignment,
                            unsigned char query_alignment) const = 0;
    virtual void preprocessForStorage(const void *original_blob, void *&storage_blob,
                                      size_t &input_blob_size,
                                      unsigned char storage_alignment) const = 0;
    virtual void preprocessQuery(const void *original_blob, void *&query_blob,
                                 size_t &input_blob_size, unsigned char query_alignment) const = 0;
    virtual void preprocessStorageInPlace(void *original_blob, size_t input_blob_size) const = 0;
};

template <typename DataType>
class CosinePreprocessor : public PreprocessorInterface {
public:
    // This preprocessor requires that storage_blob and query_blob have identical memory sizes
    // both before processing (as input) and after preprocessing completes.
    CosinePreprocessor(std::shared_ptr<VecSimAllocator> allocator, size_t dim,
                       size_t processed_bytes_count)
        : PreprocessorInterface(allocator), normalize_func(spaces::GetNormalizeFunc<DataType>()),
          dim(dim), processed_bytes_count(processed_bytes_count) {}

    void preprocess(const void *original_blob, void *&storage_blob, void *&query_blob,
                    size_t &storage_blob_size, size_t &query_blob_size,
                    unsigned char storage_alignment, unsigned char query_alignment) const override {
        // CosinePreprocessor produces equally-sized storage and query blobs.
        assert(storage_blob_size == query_blob_size);
        // see assert docs below
        assert(storage_blob == nullptr || storage_blob_size == processed_bytes_count);
        assert(query_blob == nullptr || query_blob_size == processed_bytes_count);

        // Case 1: Blobs are different (one might be null, or both are allocated and processed
        // separately).
        if (storage_blob != query_blob) {
            // If one of them is null, allocate memory for it and copy the original_blob to it.
            if (storage_blob == nullptr) {
                storage_blob =
                    this->allocator->allocate_aligned(processed_bytes_count, storage_alignment);
                memcpy(storage_blob, original_blob, storage_blob_size);
            } else if (query_blob == nullptr) {
                query_blob =
                    this->allocator->allocate_aligned(processed_bytes_count, query_alignment);
                memcpy(query_blob, original_blob, query_blob_size);
            }

            // Normalize both blobs.
            normalize_func(storage_blob, this->dim);
            normalize_func(query_blob, this->dim);
        } else { // Case 2: Blobs are the same (either both are null or processed in the same way).
            if (query_blob == nullptr) {
                // Single buffer must satisfy both the storage and the query alignment hint.
                const unsigned char shared_alignment =
                    spaces::combineAlignments(storage_alignment, query_alignment);
                query_blob =
                    this->allocator->allocate_aligned(processed_bytes_count, shared_alignment);
                memcpy(query_blob, original_blob, storage_blob_size);
                storage_blob = query_blob;
            }
            // normalize one of them (since they point to the same memory).
            normalize_func(query_blob, this->dim);
        }

        storage_blob_size = processed_bytes_count;
        query_blob_size = processed_bytes_count;
    }

    void preprocessForStorage(const void *original_blob, void *&blob, size_t &input_blob_size,
                              unsigned char storage_alignment) const override {
        // The assert here verifies that if a blob was allocated by a previous preprocessor, its
        // size matches our expected processed size, allowing in-place normalization. Dynamic
        // resizing is intentionally not supported: handling it would require runtime size checks
        // and reallocation logic in a hot path, and no current caller needs it.
        assert(blob == nullptr || input_blob_size == processed_bytes_count);

        if (blob == nullptr) {
            blob = this->allocator->allocate_aligned(processed_bytes_count, storage_alignment);
            memcpy(blob, original_blob, input_blob_size);
        }
        normalize_func(blob, this->dim);
        input_blob_size = processed_bytes_count;
    }

    void preprocessQuery(const void *original_blob, void *&blob, size_t &input_blob_size,
                         unsigned char alignment) const override {
        // see assert docs in preprocess
        assert(blob == nullptr || input_blob_size == processed_bytes_count);
        if (blob == nullptr) {
            blob = this->allocator->allocate_aligned(processed_bytes_count, alignment);
            memcpy(blob, original_blob, input_blob_size);
        }
        normalize_func(blob, this->dim);
        input_blob_size = processed_bytes_count;
    }

    void preprocessStorageInPlace(void *blob, size_t input_blob_size) const override {
        assert(blob);
        assert(input_blob_size == this->processed_bytes_count);
        normalize_func(blob, this->dim);
    }

private:
    spaces::normalizeVector_f<DataType> normalize_func;
    const size_t dim;
    const size_t processed_bytes_count;
};

/*
 * QuantPreprocessor is a preprocessor that quantizes storage vectors from DataType to a
 * lower precision representation (SQ8 stores one uint8_t code per coordinate, SQ4 packs
 * two 4-bit codes per byte).
 * Query vectors remain as DataType for asymmetric distance computation.
 *
 * The quantized storage blob contains the quantized values along with metadata (min value,
 * scaling factor, and precomputed sums for reconstruction) in a single contiguous blob.
 * The quantization is done by finding the minimum and maximum values of the input vector,
 * and then scaling the values to fit in the storage type's code range.
 *
 * FP64 stores only double min/delta, without code sums, and an owned double query with a double
 * sum(y) for IP and Cosine; its mean-centred form adds the same mean terms as FP32, in double
 * (vecsim_types::sq8_fp64).
 * The layouts and formulas below describe FP32/FP16 storage and queries.
 *
 * Storage layout:
 * | quantized_values (packed for SQ4) | min_val | delta | x_sum | (L2 sum_squares) |
 * where, writing x_r[i] = min_val + delta * a[i] for the value a blob actually represents:
 * x_sum        = Σx_r[i]:  sum of the reconstructed values,
 * x_sum_squares = Σx_r[i]²: sum of their squares.
 *
 * These describe x_r, not the input x. Every formula below is written in terms of x_r, because
 * that is what a quantized blob holds, so sums over the input would not satisfy them: the gap is
 * the quantization error, about 0.4% of ||x||², which is larger than the distance between two
 * similar vectors and made L2 come out negative.
 *
 * Storage metadata is always FP32 (independent of DataType) to match the asymmetric distance
 * kernels. The quantized blob size is:
 * - For L2:        StorageType::data_bytes_count(dim) + 4 * sizeof(float)
 * - For IP/Cosine: StorageType::data_bytes_count(dim) + 3 * sizeof(float)
 *
 * Reconstruction formulas:
 * Given quantized value q_i, the original value is reconstructed as:
 *   x_i ≈ min + delta * q_i
 *
 * Query processing:
 * The query vector is not quantized. It remains in DataType width (FP32 stays FP32, FP16 stays
 * FP16). Normalized L2 stores y' = y - mean; all other modes store y unchanged. We precompute and
 * store metric-specific FP32 values from the query body to accelerate asymmetric distance
 * computation:
 * - For IP/Cosine: y_sum = Σy_i (sum of query values)
 * - For SQ8 L2: y_sum = Σy_i, y_sum_squares = Σy_i²
 * - For SQ4 L2: two zero-initialized reserved FP32 slots; direct residual kernels need no sums.
 *
 * Query blob layout:
 * - For IP/Cosine: | query_values[dim] | y_sum |
 * - For L2:        | query_values[dim] | y_sum | y_sum_squares |
 *   SQ4 L2 keeps the same layout, with both trailing slots reserved and zero-initialized.
 *
 * Query metadata is always FP32. The query blob size is:
 * - For IP/Cosine: dim * sizeof(DataType) + 1 * sizeof(float)
 * - For L2:        dim * sizeof(DataType) + 2 * sizeof(float)
 *
 * Note: when DataType is float16 the metadata region may not be 4-byte aligned; both writes
 * and reads of metadata must therefore go through memcpy.
 *
 * === Asymmetric distance (storage x quantized, query y in DataType) ===
 *
 * For IP/Cosine:
 *   IP(x, y) = Σ(x_i * y_i)
 *            ≈ Σ((min + delta * q_i) * y_i)
 *            = min * Σy_i + delta * Σ(q_i * y_i)
 *            = min * y_sum + delta * quantized_dot_product
 *   where y_sum = Σy_i is precomputed and stored in the query blob.
 *
 * For L2:
 *   The identity below explains the metadata; direct residual query kernels do not consume it.
 *   ||x_r - y||² = Σx_r[i]² - 2*Σ(x_r[i] * y_i) + Σy_i²
 *                = x_sum_squares - 2 * IP(x_r, y) + y_sum_squares
 *   where:
 *     - x_sum_squares = Σx_r[i]² is precomputed and stored in the storage blob. A query is not
 *       quantized, so y_sum_squares is Σy_i² over the query itself.
 *     - IP(x, y) is computed using the formula above
 *     - y_sum_squares = Σy_i² is precomputed and stored in the query blob
 *   For normalized L2, x and y in this formula are the centered values x' and y'; their distance
 *   is identical to the distance between the original vectors.
 *
 * === Symmetric distance (both x and y are quantized) ===
 *
 * For IP/Cosine:
 *   IP(x, y) = Σ((min_x + delta_x * qx_i) * (min_y + delta_y * qy_i))
 *            = dim * min_x * min_y
 *              + min_x * delta_y * Σqy_i + min_y * delta_x * Σqx_i
 *              + delta_x * delta_y * Σ(qx_i * qy_i)
 *            = dim * min_x * min_y
 *              + min_x * (sum_y - dim * min_y) + min_y * (sum_x - dim * min_x)
 *              + delta_x * delta_y * Σ(qx_i * qy_i)
 *            = min_x * sum_y + min_y * sum_x - dim * min_x * min_y
 *              + delta_x * delta_y * Σ(qx_i * qy_i)
 *   where:
 *     - sum_x, sum_y are precomputed sums of the values represented by each blob
 *     - Σqx_i = (sum_x - dim * min_x) / delta_x  (exact, since sum_x is derived from Σqx_i)
 *     - Σqy_i = (sum_y - dim * min_y) / delta_y
 *
 * For L2:
 *   ||x - y||² = sum_sq_x + sum_sq_y - 2 * IP(x, y)
 *   where sum_sq_x, sum_sq_y are precomputed sums of the squared represented values.
 */
// FP32/FP16 input gate for mean training and FP32 conversion helpers.
template <typename T>
concept QuantInput = std::same_as<T, float> || std::same_as<T, vecsim_types::float16>;

// Convert a single input element to FP32 for accumulation/comparison. Identity for float,
// FP16 -> FP32 widening for vecsim_types::float16.
template <QuantInput T>
static inline float to_fp32(T x) {
    if constexpr (std::is_same_v<T, vecsim_types::float16>) {
        return vecsim_types::FP16_to_FP32(x);
    } else {
        return x;
    }
}

template <QuantInput T>
static inline T from_fp32(float x) {
    if constexpr (std::is_same_v<T, vecsim_types::float16>) {
        return vecsim_types::FP32_to_FP16(x);
    } else {
        return x;
    }
}

template <typename DataType, typename StorageType>
concept QuantInputFP16 =
    std::same_as<DataType, vecsim_types::float16> &&
    (std::same_as<StorageType, vecsim_types::sq8> || std::same_as<StorageType, vecsim_types::sq4>);

template <typename DataType, typename StorageType>
concept QuantInputFP32 =
    std::same_as<DataType, float> &&
    (std::same_as<StorageType, vecsim_types::sq8> || std::same_as<StorageType, vecsim_types::sq4>);

template <typename DataType, typename StorageType>
concept QuantInputFP64 =
    std::same_as<DataType, double> && std::same_as<StorageType, vecsim_types::sq8_fp64>;

// WithNorm stays in the signature so callers can name the centred and uncentred forms alike;
// every input type supports both.
template <typename DataType, typename StorageType, bool WithNorm>
concept QuantPreprocessorInput = QuantInputFP16<DataType, StorageType> ||
                                 QuantInputFP32<DataType, StorageType> ||
                                 QuantInputFP64<DataType, StorageType>;

template <typename DataType, VecSimMetric Metric, bool WithNorm = false,
          typename StorageType = vecsim_types::sq8>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
class QuantPreprocessor : public PreprocessorInterface {
    using MetadataType = typename StorageType::metadata_type;

public:
    // The mean and its correction terms share the metadata precision: FP32, or FP64 for FP64 input.
    using MeanType = MetadataType;
    // Center L2 queries at metadata precision, so FP16 input is centred in FP32.
    using QueryType =
        std::conditional_t<WithNorm && Metric == VecSimMetric_L2, MetadataType, DataType>;

private:
    using OUTPUT_TYPE = uint8_t;
    static constexpr bool has_sums =
        StorageType::has_code_sums &&
        StorageType::template storage_metadata_count<Metric, WithNorm>() >
            vecsim_types::quantized_metadata::SUM;

    static_assert(Metric == VecSimMetric_L2 || Metric == VecSimMetric_IP ||
                      Metric == VecSimMetric_Cosine,
                  "QuantPreprocessor only supports L2, IP and Cosine metrics");
    static_assert(!WithNorm || Metric != VecSimMetric_Cosine,
                  "WithNorm does not support Cosine metric.");

    struct CodeSums {
        uint32_t sum = 0;
        uint64_t squares = 0;
    };

    static OUTPUT_TYPE to_byte(MetadataType scaled);
    void quantize(const DataType *input, OUTPUT_TYPE *quantized) const;
    static MetadataType convert_input(DataType value);
    MetadataType transformed_value(const DataType *input, size_t i) const;
    std::pair<MetadataType, MetadataType> find_min_max(const DataType *input,
                                                       MetadataType &x_mean_ip) const;
    void quantize_four(const DataType *input, OUTPUT_TYPE *quantized, size_t i,
                       MetadataType minimum, MetadataType prepared, std::array<uint32_t, 4> &sums,
                       std::array<uint64_t, 4> &squares) const;
    CodeSums quantize_codes(const DataType *input, OUTPUT_TYPE *quantized, MetadataType minimum,
                            MetadataType prepared) const;
    void assign_storage_metadata(OUTPUT_TYPE *quantized, MetadataType minimum, MetadataType delta,
                                 CodeSums sums, MetadataType x_mean_ip) const;

    // Writes sum(y) and, for centred IP, y_mean_ip, accumulated in double: assign_query_metadata
    // sums in FP32, which would discard FP64 precision. IP queries are not centred, so sum(y) is
    // over the values the kernel reads.
    void assign_fp64_query_metadata(const DataType *values, void *output_metadata) const
        requires(std::same_as<MetadataType, double> && Metric != VecSimMetric_L2)
    {
        static_assert(vecsim_types::quantized_metadata::SUM_QUERY == 0);
        double y_sum = 0.0;
        for (size_t i = 0; i < this->dim; ++i) {
            y_sum += values[i];
        }
        double metadata[StorageType::template query_metadata_count<Metric, WithNorm>()];
        metadata[vecsim_types::quantized_metadata::SUM_QUERY] = y_sum;
        if constexpr (WithNorm) {
            static_assert(Metric == VecSimMetric_IP, "Centred Cosine is built as IP");
            double m0{}, m1{}, m2{}, m3{};
            size_t i = 0;
            const size_t dim_round_down = this->dim & ~size_t(3);
            for (; i < dim_round_down; i += 4) {
                m0 += mean[i] * values[i];
                m1 += mean[i + 1] * values[i + 1];
                m2 += mean[i + 2] * values[i + 2];
                m3 += mean[i + 3] * values[i + 3];
            }
            double y_mean_ip = (m0 + m1) + (m2 + m3);
            for (; i < this->dim; ++i) {
                y_mean_ip += mean[i] * values[i];
            }
            metadata[StorageType::template query_mean_ip_index<Metric>()] = y_mean_ip;
        }
        memcpy(output_metadata, metadata, sizeof(metadata));
    }

    // Computes and writes query metadata (FP32) in a single pass over the query values.
    // Without norm:
    //   For IP/Cosine: writes y_sum = Σy_i
    //   For L2: writes y_sum = Σy_i and y_sum_squares = Σy_i²
    // With norm and Metric == IP: additionally appends y_mean_ip = Σ(mean_i * original_y_i).
    // Normalized L2 needs no extra metadata; the mean terms cancel exactly during centering.
    // For normalized L2, values contains y - mean while original_input contains y.
    // The output pointer addresses the metadata region after the query body and may not be
    // 4-byte aligned (e.g. FP16 query body with odd dim), so writes go through memcpy.
    void assign_query_metadata(const QueryType *values, const DataType *original_input,
                               void *output_metadata) const {

        // Accumulators are FP32 to preserve precision for FP16 inputs.
        // 4 independent accumulators for sum
        float s0{}, s1{}, s2{}, s3{};
        // 4 independent accumulators for sum of squares (only used for L2)
        float q0{}, q1{}, q2{}, q3{};
        // 4 independent accumulators for y_mean_ip (only used for WithNorm)
        float m0{}, m1{}, m2{}, m3{};

        size_t i = 0;
        // round dim down to the nearest multiple of 4
        size_t dim_round_down = this->dim & ~size_t(3);

        for (; i < dim_round_down; i += 4) {
            const float y0 = to_fp32<QueryType>(values[i]);
            const float y1 = to_fp32<QueryType>(values[i + 1]);
            const float y2 = to_fp32<QueryType>(values[i + 2]);
            const float y3 = to_fp32<QueryType>(values[i + 3]);

            s0 += y0;
            s1 += y1;
            s2 += y2;
            s3 += y3;

            if constexpr (Metric == VecSimMetric_L2) {
                q0 += y0 * y0;
                q1 += y1 * y1;
                q2 += y2 * y2;
                q3 += y3 * y3;
            }

            if constexpr (WithNorm && Metric == VecSimMetric_IP) {
                m0 += mean[i] * to_fp32<DataType>(original_input[i]);
                m1 += mean[i + 1] * to_fp32<DataType>(original_input[i + 1]);
                m2 += mean[i + 2] * to_fp32<DataType>(original_input[i + 2]);
                m3 += mean[i + 3] * to_fp32<DataType>(original_input[i + 3]);
            }
        }

        // Sum/sum_squares/y_mean_ip become metadata, so they are MetadataType.
        MetadataType sum = (s0 + s1) + (s2 + s3);
        MetadataType sum_squares = (q0 + q1) + (q2 + q3);
        MetadataType y_mean_ip = (m0 + m1) + (m2 + m3);

        // Tail: handle remaining elements
        for (; i < this->dim; ++i) {
            const float y = to_fp32<QueryType>(values[i]);
            sum += y;
            if constexpr (Metric == VecSimMetric_L2) {
                sum_squares += y * y;
            }
            if constexpr (WithNorm && Metric == VecSimMetric_IP) {
                y_mean_ip += mean[i] * to_fp32<DataType>(original_input[i]);
            }
        }

        // Metadata uses MetadataType. Use memcpy because the metadata offset (after the query
        // body of dim * sizeof(QueryType)) is not guaranteed to be sizeof(MetadataType)-aligned
        // when DataType is float16 and dim is odd.
        MetadataType buf[3] = {sum};
        size_t n = 1;
        if constexpr (Metric == VecSimMetric_L2)
            buf[n++] = sum_squares;
        if constexpr (WithNorm && Metric == VecSimMetric_IP)
            buf[n++] = y_mean_ip;
        memcpy(output_metadata, buf, n * sizeof(MetadataType));
    }

public:
    // Install the final mean before any vectors are stored, with queries excluded by the caller.
    void setMean(std::span<const MeanType> values) noexcept
        requires(WithNorm)
    {
        assert(values.size() == mean.size());
        std::copy(values.begin(), values.end(), mean.begin());
    }

    // Standard constructor (WithNorm == false): no mean vector.
    QuantPreprocessor(std::shared_ptr<VecSimAllocator> alloc, size_t dim)
        requires(!WithNorm);

    // WithNorm constructor: accepts a pre-computed mean vector (MeanType, length == dim).
    QuantPreprocessor(std::shared_ptr<VecSimAllocator> allocator, size_t dim,
                      const vecsim_stl::vector<MeanType> &mean_vec)
        requires(WithNorm)
        : PreprocessorInterface(allocator), mean(mean_vec), dim(dim),
          storage_bytes_count(StorageType::template storage_bytes_count<Metric, WithNorm>(dim)),
          query_bytes_count(dim * sizeof(QueryType) +
                            StorageType::template query_metadata_count<Metric, WithNorm>() *
                                sizeof(MetadataType)) {
        assert(this->mean.size() == dim && "mean vector size must equal dim");
    }

    /**
     * Preprocesses the original blob into separate storage and query blobs.
     *
     * Storage vectors are quantized to scalar codes (SQ8: one uint8_t per coordinate, SQ4: two
     * 4-bit codes packed per byte), with metadata (min, delta, sum, and
     * sum_squares for L2) appended for distance reconstruction.
     *
     * Query vectors use QueryType for asymmetric distance computation, with a precomputed
     * sum (for IP/Cosine) or sum of squares (for L2) appended for efficient distance calculation.
     *
     * Possible scenarios (currently only CASE 1 is implemented):
     * - CASE 1: STORAGE BLOB AND QUERY BLOB NEED ALLOCATION (storage_blob == query_blob == nullptr)
     * - CASE 2: STORAGE BLOB EXISTS (storage_blob != nullptr)
     *   - CASE 2A: STORAGE BLOB EXISTS and its size is insufficient
     * (storage_blob_size < required_size) - reallocate storage
     *   - CASE 2B: STORAGE AND QUERY SHARE MEMORY (storage_blob == query_blob != nullptr) -
     * reallocate storage
     *   - CASE 2C: SEPARATE STORAGE AND QUERY BLOBS (storage_blob != query_blob) - quantize storage
     * in-place
     */
    void preprocess(const void *original_blob, void *&storage_blob, void *&query_blob,
                    size_t &storage_blob_size, size_t &query_blob_size,
                    unsigned char storage_alignment, unsigned char query_alignment) const override {
        // CASE 1: STORAGE BLOB NEEDS ALLOCATION - the only implemented case
        assert(!storage_blob && "CASE 1: storage_blob must be nullptr");
        assert(!query_blob && "CASE 1: query_blob must be nullptr");

        // storage_blob_size and query_blob_size must point to different memory slots.
        assert(&storage_blob_size != &query_blob_size);

        // CASE 2A: STORAGE BLOB EXISTS and its size is insufficient - not implemented
        // storage_blob && storage_blob_size < required_size
        // CASE 2B: STORAGE EXISTS AND EQUALS QUERY BLOB - not implemented
        // storage_blob && storage_blob == query_blob
        // (if we want to handle this, we need to separate the blobs)
        // CASE 2C: SEPARATE STORAGE AND QUERY BLOBS - not implemented
        // storage_blob && storage_blob != query_blob
        // We can quantize the storage blob in-place (if we already checked storage_blob_size is
        // sufficient)

        preprocessForStorage(original_blob, storage_blob, storage_blob_size, storage_alignment);
        preprocessQuery(original_blob, query_blob, query_blob_size, query_alignment);
    }

    void preprocessForStorage(const void *original_blob, void *&blob, size_t &input_blob_size,
                              unsigned char storage_alignment) const override {
        assert(!blob && "storage_blob must be nullptr");

        blob = this->allocator->allocate_aligned(storage_bytes_count, storage_alignment);
        // Cast to appropriate types
        const DataType *input = static_cast<const DataType *>(original_blob);
        OUTPUT_TYPE *quantized = static_cast<OUTPUT_TYPE *>(blob);
        quantize(input, quantized);

        input_blob_size = storage_bytes_count;
    }

    /**
     * Preprocesses the query vector for asymmetric distance computation.
     *
     * FP64 query metadata is double, laid out as vecsim_types::sq8_fp64 describes.
     * Other query blobs append FP32 metadata.
     * Normalized L2 centers queries (y - mean), so its kernel directly computes
     * ||(x - mean) - (y - mean)||² without cancellation-prone correction terms. Other modes keep
     * the original query values.
     *
     * - For IP/Cosine: y_sum = Σy_i (sum of query values)
     * - For SQ8 L2: y_sum = Σy_i, y_sum_squares = Σy_i²
     * - For SQ4 L2: two zero-initialized reserved FP32 slots; no query reductions are needed.
     *
     * Query blob layout:
     * - For IP/Cosine: | query_values[dim] | y_sum |
     * - For L2:        | query_values[dim] | y_sum | y_sum_squares |
     *   SQ4 L2 reserves and zero-initializes both trailing slots instead of computing sums.
     *
     * Query blob size:
     * - For IP/Cosine: dim * sizeof(QueryType) + 1 * sizeof(float)
     * - For L2:        dim * sizeof(QueryType) + 2 * sizeof(float)
     */
    void preprocessQuery(const void *original_blob, void *&blob, size_t &query_blob_size,
                         unsigned char alignment) const override;

    void preprocessStorageInPlace(void *original_blob, size_t input_blob_size) const override {
        assert(original_blob);
        assert(input_blob_size >= storage_bytes_count &&
               "Input buffer too small for in-place quantization");

        quantize(static_cast<const DataType *>(original_blob),
                 static_cast<OUTPUT_TYPE *>(original_blob));
    }

private:
    // Mean vector for WithNorm=true; zero-size placeholder otherwise (no runtime overhead).
    [[no_unique_address]] std::conditional_t<WithNorm, vecsim_stl::vector<MeanType>, std::monostate>
        mean;

    const size_t dim;
    const size_t storage_bytes_count;
    const size_t query_bytes_count;
};

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
auto QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::convert_input(DataType value)
    -> MetadataType {
    if constexpr (std::is_same_v<DataType, double>) {
        return value;
    } else {
        return to_fp32<DataType>(value);
    }
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
auto QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::transformed_value(
    const DataType *input, size_t i) const -> MetadataType {
    MetadataType value = convert_input(input[i]);
    if constexpr (WithNorm) {
        value -= mean[i];
    }
    return value;
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
auto QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::find_min_max(
    const DataType *input, MetadataType &x_mean_ip) const -> std::pair<MetadataType, MetadataType> {
    if constexpr (!WithNorm) {
        const auto [min_it, max_it] = std::minmax_element(input, input + dim);
        return {convert_input(*min_it), convert_input(*max_it)};
    } else {
        const MetadataType first_input_value = convert_input(input[0]);
        MetadataType value = first_input_value - mean[0];
        MetadataType min_val = value;
        MetadataType max_val = value;
        // Use the original input for the IP correction: a correction from reconstructed
        // values would also multiply quantization error by the mean. L2 needs no correction.
        if constexpr (Metric == VecSimMetric_IP)
            x_mean_ip = first_input_value * mean[0];

        for (size_t i = 1; i < dim; ++i) {
            const MetadataType input_value = convert_input(input[i]);
            value = input_value - mean[i];
            min_val = std::min(min_val, value);
            max_val = std::max(max_val, value);
            if constexpr (Metric == VecSimMetric_IP)
                x_mean_ip += input_value * mean[i];
        }
        return {min_val, max_val};
    }
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
auto QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::to_byte(MetadataType scaled)
    -> OUTPUT_TYPE {
    // Clamp before casting: out-of-range and NaN floating-point conversions are undefined.
    if (!(scaled > MetadataType{0})) {
        return OUTPUT_TYPE{0};
    }

    if (scaled >= MetadataType{StorageType::max_code}) {
        return OUTPUT_TYPE{StorageType::max_code};
    }

    return static_cast<OUTPUT_TYPE>(scaled + MetadataType{0.5});
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
void QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::quantize(
    const DataType *input, OUTPUT_TYPE *quantized) const {
    assert(input && quantized);
    MetadataType x_mean_ip = 0;
    const auto [min_val, max_val] = find_min_max(input, x_mean_ip);
    const MetadataType diff = max_val - min_val;
    const MetadataType delta =
        diff == MetadataType{0} ? MetadataType{1} : diff / MetadataType{StorageType::max_code};
    const MetadataType prepared = StorageType::prepare_delta(delta);
    const CodeSums sums = quantize_codes(input, quantized, min_val, prepared);
    assign_storage_metadata(quantized, min_val, delta, sums, x_mean_ip);
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
void QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::quantize_four(
    const DataType *input, OUTPUT_TYPE *quantized, size_t i, MetadataType minimum,
    MetadataType prepared, std::array<uint32_t, 4> &sums, std::array<uint64_t, 4> &squares) const {
    const MetadataType x0 = transformed_value(input, i);
    const MetadataType x1 = transformed_value(input, i + 1);
    const MetadataType x2 = transformed_value(input, i + 2);
    const MetadataType x3 = transformed_value(input, i + 3);
    const OUTPUT_TYPE a0 = to_byte(StorageType::encode(x0 - minimum, prepared));
    const OUTPUT_TYPE a1 = to_byte(StorageType::encode(x1 - minimum, prepared));
    const OUTPUT_TYPE a2 = to_byte(StorageType::encode(x2 - minimum, prepared));
    const OUTPUT_TYPE a3 = to_byte(StorageType::encode(x3 - minimum, prepared));
    StorageType::set_code(quantized, i, a0);
    StorageType::set_code(quantized, i + 1, a1);
    StorageType::set_code(quantized, i + 2, a2);
    StorageType::set_code(quantized, i + 3, a3);
    if constexpr (has_sums) {
        sums[0] += a0;
        sums[1] += a1;
        sums[2] += a2;
        sums[3] += a3;
        if constexpr (Metric == VecSimMetric_L2) {
            squares[0] += uint64_t{a0} * a0;
            squares[1] += uint64_t{a1} * a1;
            squares[2] += uint64_t{a2} * a2;
            squares[3] += uint64_t{a3} * a3;
        }
    }
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
auto QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::quantize_codes(
    const DataType *input, OUTPUT_TYPE *quantized, MetadataType minimum,
    MetadataType prepared) const -> CodeSums {
    // Reconstruction metadata must describe the codes, not the original input values.
    std::array<uint32_t, 4> sums = {};
    // Squared codes can overflow 32 bits at practical dimensions.
    std::array<uint64_t, 4> squares = {};
    size_t i = 0;
    const size_t dim_round_down = this->dim & ~size_t(3);
    for (; i < dim_round_down; i += 4) {
        quantize_four(input, quantized, i, minimum, prepared, sums, squares);
    }
    CodeSums result;
    if constexpr (has_sums) {
        result.sum = (sums[0] + sums[1]) + (sums[2] + sums[3]);
        if constexpr (Metric == VecSimMetric_L2) {
            result.squares = (squares[0] + squares[1]) + (squares[2] + squares[3]);
        }
    }
    for (; i < this->dim; ++i) {
        const MetadataType x = transformed_value(input, i);
        const OUTPUT_TYPE code = to_byte(StorageType::encode(x - minimum, prepared));
        StorageType::set_code(quantized, i, code);
        if constexpr (has_sums) {
            result.sum += code;
            if constexpr (Metric == VecSimMetric_L2) {
                result.squares += uint64_t{code} * code;
            }
        }
    }
    return result;
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
void QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::assign_storage_metadata(
    OUTPUT_TYPE *quantized, MetadataType minimum, MetadataType delta, CodeSums sums,
    MetadataType x_mean_ip) const {
    constexpr size_t metadata_count =
        StorageType::template storage_metadata_count<Metric, WithNorm>();
    static_assert(metadata_count == 2 || metadata_count == 3 || metadata_count == 4);
    std::array<MetadataType, metadata_count> metadata{};
    metadata[vecsim_types::quantized_metadata::MIN_VAL] = minimum;
    metadata[vecsim_types::quantized_metadata::DELTA] = delta;
    if constexpr (has_sums) {
        // Double precision preserves the cross term in the reconstruction expansion.
        const double d_min = minimum;
        const double d_delta = delta;
        const double d_dim = static_cast<double>(this->dim);
        metadata[vecsim_types::quantized_metadata::SUM] =
            static_cast<MetadataType>(d_dim * d_min + d_delta * sums.sum);
        if constexpr (Metric == VecSimMetric_L2) {
            metadata[vecsim_types::quantized_metadata::SUM_SQUARES] =
                static_cast<MetadataType>(d_dim * d_min * d_min + 2.0 * d_min * d_delta * sums.sum +
                                          d_delta * d_delta * sums.squares);
        }
    }
    if constexpr (WithNorm && Metric == VecSimMetric_IP) {
        metadata[StorageType::template mean_ip_index<Metric>()] = x_mean_ip;
    }
    // The metadata following the code bytes may be unaligned.
    void *meta_dst = quantized + StorageType::data_bytes_count(this->dim);
    memcpy(meta_dst, metadata.data(), metadata.size() * sizeof(MetadataType));
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
void QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::preprocessQuery(
    const void *original_blob, void *&blob, size_t &query_blob_size,
    unsigned char alignment) const {
    assert(!blob && "query_blob must be nullptr");

    blob = this->allocator->allocate_aligned(this->query_bytes_count, alignment);
    const size_t body_bytes = this->dim * sizeof(QueryType);
    const DataType *input = static_cast<const DataType *>(original_blob);
    QueryType *query_values = static_cast<QueryType *>(blob);
    if constexpr (WithNorm && Metric == VecSimMetric_L2) {
        for (size_t i = 0; i < this->dim; ++i) {
            query_values[i] = convert_input(input[i]) - this->mean[i];
        }
    } else {
        memcpy(query_values, original_blob, body_bytes);
    }

    if constexpr (StorageType::template query_metadata_count<Metric, WithNorm>() > 0) {
        void *metadata_dst = static_cast<uint8_t *>(blob) + body_bytes;
        if constexpr (std::is_same_v<StorageType, vecsim_types::sq8_fp64>) {
            assign_fp64_query_metadata(query_values, metadata_dst);
        } else if constexpr (std::is_same_v<StorageType, vecsim_types::sq4> &&
                             Metric == VecSimMetric_L2) {
            const MetadataType padding[2] = {};
            memcpy(metadata_dst, padding, sizeof(padding));
        } else {
            assign_query_metadata(query_values, input, metadata_dst);
        }
    }

    query_blob_size = this->query_bytes_count;
}

template <typename DataType, VecSimMetric Metric, bool WithNorm, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, WithNorm>
QuantPreprocessor<DataType, Metric, WithNorm, StorageType>::QuantPreprocessor(
    std::shared_ptr<VecSimAllocator> alloc, size_t dim)
    requires(!WithNorm)
    : PreprocessorInterface(alloc), dim(dim),
      storage_bytes_count(StorageType::template storage_bytes_count<Metric>(dim)),
      query_bytes_count(dim * sizeof(QueryType) +
                        StorageType::template query_metadata_count<Metric>() *
                            sizeof(MetadataType)) {
    if constexpr (std::is_same_v<MetadataType, double>) {
        assert(dim > 0);
    }
}
