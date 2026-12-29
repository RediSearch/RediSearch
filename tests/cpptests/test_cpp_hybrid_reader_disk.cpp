/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Include C++ VecSim headers before any C headers to get full class definitions.
#include "vecsim/vec_sim_interface.h"
#include "vecsim/vec_sim_adhoc_bf_ctx.h"
#include "vecsim/batch_iterator.h"
#include "vecsim/query_result_definitions.h"
#include "vecsim/memory/vecsim_malloc.h"

#include "gtest/gtest.h"
#include "index_utils.h"
#include "iterator_util.h"

#include "iterators/vector_top_k.h"
#include "iterators_ffi.h"
#include "redisearch.h"
#include "util/timeout.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

// vecsimTimeoutCallback is a global function pointer in vector_top_k.c, deliberately kept
// non-static so tests can swap it to simulate timeouts.
extern "C" {
extern int (*vecsimTimeoutCallback)(QueryRequestLimits *timeout);
}

// operator delete reads obj->allocator after destruction; keep the allocator's shared_ptr alive across delete.
static void freeVecSimObject(VecSimIndexInterface *obj) {
    [[maybe_unused]] auto alloc = obj->getAllocator();
    delete obj;
}


// ============================================================================
// Mocks
// ============================================================================

// Controllable VecSimAdhocBfCtx: returns distances from a pre-loaded map.
// sq8Distances simulates the fast SQ8 approximation pass.
// exactDistances simulates the FP32 reranking pass (getExactDistances).
struct MockAdhocBfCtx : public VecSimAdhocBfCtx {
    std::map<labelType, double> sq8Distances;
    std::map<labelType, double> exactDistances;

    MockAdhocBfCtx(std::shared_ptr<VecSimAllocator> alloc,
                   std::map<labelType, double> sq8,
                   std::map<labelType, double> exact)
        : VecSimAdhocBfCtx(std::move(alloc)),
          sq8Distances(std::move(sq8)),
          exactDistances(std::move(exact)) {}

    double getDistanceFrom(labelType label) const override {
        auto it = sq8Distances.find(label);
        return it != sq8Distances.end() ? it->second
                                        : std::numeric_limits<double>::quiet_NaN();
    }

    void getExactDistances(const labelType *labels, double *out, size_t count) const override {
        for (size_t i = 0; i < count; ++i) {
            auto it = exactDistances.find(labels[i]);
            out[i] = it != exactDistances.end() ? it->second
                                                 : std::numeric_limits<double>::quiet_NaN();
        }
    }
};

// Serves an index's vectors nearest first, and records the size of every batch asked for.
struct MockBatchIterator : public VecSimBatchIterator {
    std::vector<std::pair<double, labelType>> nearestFirst;
    size_t served = 0;
    std::vector<size_t> &batchSizes;

    MockBatchIterator(std::shared_ptr<VecSimAllocator> alloc,
                      const std::map<labelType, double> &distances,
                      std::vector<size_t> &batchSizes)
        : VecSimBatchIterator(nullptr, nullptr, std::move(alloc)), batchSizes(batchSizes) {
        nearestFirst.reserve(distances.size());
        for (const auto &[label, distance] : distances) {
            nearestFirst.emplace_back(distance, label);
        }
        std::sort(nearestFirst.begin(), nearestFirst.end());
    }

    VecSimQueryReply *getNextResults(size_t n_res, VecSimQueryReply_Order order) override {
        batchSizes.push_back(n_res);
        auto *reply = new VecSimQueryReply(allocator);
        const size_t end = std::min(nearestFirst.size(), served + n_res);
        for (; served < end; ++served) {
            reply->results.push_back(
                VecSimQueryResult{nearestFirst[served].second, nearestFirst[served].first});
        }
        if (order == BY_ID) {
            std::sort(reply->results.begin(), reply->results.end(),
                      [](const VecSimQueryResult &a, const VecSimQueryResult &b) {
                          return a.id < b.id;
                      });
        }
        return reply;
    }

    bool isDepleted() override { return served >= nearestFirst.size(); }
    void reset() override { served = 0; }
};

// Minimal VecSimIndexInterface implementation for the disk path.
// Only newAdhocBfCtx, newBatchIterator, indexSize and basicInfo need real implementations; all
// other methods are stubs.
struct MockDiskVecSimIndex : public VecSimIndexInterface {
    std::map<labelType, double> sq8Distances;
    std::map<labelType, double> exactDistances;
    // One call of preferAdHocSearchOverBatch: subsetSize, k, initial_check, nextBatchSize, found.
    using HeuristicCall = std::tuple<size_t, size_t, bool, size_t, size_t>;
    // When set, this index prefers ad-hoc brute force exactly when the next batch would request
    // more vectors than this. Unset, it always prefers ad-hoc brute force.
    std::optional<size_t> largestBatch;
    // Every call of preferAdHocSearchOverBatch, in order.
    mutable std::vector<HeuristicCall> heuristicCalls;
    // The size this index reports, when it should differ from the number of vectors it can score.
    std::optional<size_t> reportedSize;
    // The size of every batch served, in order. Empty when the query never ran a batch.
    mutable std::vector<size_t> batchSizes;

    MockDiskVecSimIndex(std::shared_ptr<VecSimAllocator> alloc,
                        std::map<labelType, double> sq8,
                        std::map<labelType, double> exact)
        : VecSimIndexInterface(std::move(alloc)),
          sq8Distances(std::move(sq8)),
          exactDistances(std::move(exact)) {}

    VecSimAdhocBfCtx *newAdhocBfCtx(const void *) const override {
        auto alloc = VecSimAllocator::newVecsimAllocator();
        return new (alloc) MockAdhocBfCtx(alloc, sq8Distances, exactDistances);
    }

    size_t indexSize() const override { return reportedSize.value_or(sq8Distances.size()); }

    // isDisk routes the query onto the disk adhoc-BF path; type and dim must describe the
    // query blob the tests pass, which the iterator validates against this metadata.
    VecSimIndexBasicInfo basicInfo() const override {
        VecSimIndexBasicInfo info = {};
        info.algo = VecSimAlgo_HNSWLIB;
        info.metric = VecSimMetric_L2;
        info.type = VecSimType_FLOAT32;
        info.isDisk = true;
        info.dim = 4;
        return info;
    }

    // ---- Stubs for pure virtual methods not exercised by these tests ----
    int addVector(const void *, labelType) override { return 0; }
    int deleteVector(labelType) override { return 0; }
    double getDistanceFrom_Unsafe(labelType, const void *) const override { return 0.0; }
    size_t indexCapacity() const override { return 0; }
    size_t indexLabelCount() const override { return 0; }
    VecSimQueryReply *topKQuery(const void *, size_t, VecSimQueryParams *) const override {
        return nullptr;
    }
    VecSimQueryReply *rangeQuery(const void *, double, VecSimQueryParams *,
                                 VecSimQueryReply_Order) const override {
        return nullptr;
    }
    VecSimIndexDebugInfo debugInfo() const override { return VecSimIndexDebugInfo{}; }
    VecSimIndexStatsInfo statisticInfo() const override { return VecSimIndexStatsInfo{}; }
    VecSimDebugInfoIterator *debugInfoIterator() const override { return nullptr; }
    VecSimBatchIterator *newBatchIterator(const void *, VecSimQueryParams *) const override {
        auto alloc = VecSimAllocator::newVecsimAllocator();
        return new (alloc) MockBatchIterator(alloc, sq8Distances, batchSizes);
    }
    bool preferAdHocSearch(size_t, size_t, bool) const override { return true; }
    bool preferAdHocSearchOverBatch(size_t subsetSize, size_t k, bool initial_check,
                                    size_t nextBatchSize, size_t found) const override {
        heuristicCalls.emplace_back(subsetSize, k, initial_check, nextBatchSize, found);
        return !largestBatch || nextBatchSize > *largestBatch;
    }
    void setLastSearchMode(VecSearchMode) override {}
    void runGC() override {}
    void acquireSharedLocks() override {}
    void releaseSharedLocks() override {}
};

struct TestHybrid {
    MockDiskVecSimIndex *index;
    QueryIterator *iter;
    // Observer only; `iter` owns the child and frees it.
    MockIterator *child;
    TestHybrid(MockDiskVecSimIndex *idx, QueryIterator *it, MockIterator *ch)
        : index(idx), iter(it), child(ch) {}
    TestHybrid(TestHybrid &&o) noexcept : index(o.index), iter(o.iter), child(o.child) {
        o.index = nullptr;
        o.iter = nullptr;
        o.child = nullptr;
    }
    TestHybrid(const TestHybrid &) = delete;
    TestHybrid &operator=(const TestHybrid &) = delete;
    ~TestHybrid() {
        if (iter) iter->Free(iter);
        if (index) freeVecSimObject(index);
    }
};

// ============================================================================
// Test fixture
// ============================================================================

class HybridReaderDiskTest : public ::testing::Test {
    std::array<float, 4> queryVec = {1.0f, 2.0f, 3.0f, 4.0f};
protected:
    std::unique_ptr<MockQueryEvalCtx> mockCtx;
    void SetUp() override { mockCtx = std::make_unique<MockQueryEvalCtx>(100, 10); }

    // The largest batch the mock index of an AutoPolicy query runs before it prefers ad-hoc
    // brute force.
    static constexpr size_t kLargestBatch = 800;

    // A query that pins no policy, on an index that refuses a batch above kLargestBatch vectors.
    struct AutoPolicy {
        // The size the index reports; the number of vectors it can score when unset.
        std::optional<size_t> indexSize;
        // A batch size pinned by the query; 0 leaves it to the engine.
        size_t batchSize = 0;
    };

    // Creates a disk vector top-k iterator: forced into ADHOC_BF, or routed by `autoPolicy`.
    TestHybrid makeIterator(std::map<labelType, double> sq8,
                            std::map<labelType, double> exact,
                            std::vector<t_docId> docIds,
                            size_t k,
                            t_fieldIndex filterFieldIndex = RS_INVALID_FIELD_INDEX,
                            bool rerank = false,
                            std::optional<AutoPolicy> autoPolicy = std::nullopt) {
        auto alloc = VecSimAllocator::newVecsimAllocator();
        auto *index = new (alloc) MockDiskVecSimIndex(alloc, std::move(sq8), std::move(exact));

        auto child = new MockIterator(std::move(docIds));

        VecSimQueryParams qParams = {};
        qParams.searchMode = HYBRID_ADHOC_BF;
        if (autoPolicy) {
            index->largestBatch = kLargestBatch;
            index->reportedSize = autoPolicy->indexSize;
            qParams.searchMode = EMPTY_MODE;
            qParams.batchSize = autoPolicy->batchSize;
        }
        qParams.hnswDiskRuntimeParams.shouldRerank = rerank ? VecSimBool_TRUE : VecSimBool_UNSET;

        FieldMaskOrIndex fmi = {.index_tag = FieldMaskOrIndex_Index,
                                .index = filterFieldIndex};
        FieldFilterContext filterCtx = {.field = fmi,
                                        .predicate = FIELD_EXPIRATION_PREDICATE_DEFAULT};

        QueryIterator *iter = NewVectorTopKIterator(
            (VecSimIndex *)index, queryVec.data(), sizeof(queryVec), &qParams, k,
            /*can_trim_deep_results*/ true, &child->base, mockCtx->sctx.limits,
            &mockCtx->sctx, &filterCtx);
        return {index, iter, child};
    }

    TestHybrid makeAutoIterator(std::map<labelType, double> sq8,
                                std::vector<t_docId> docIds,
                                size_t k,
                                std::optional<size_t> indexSize = std::nullopt,
                                size_t batchSize = 0) {
        AutoPolicy autoPolicy;
        autoPolicy.indexSize = indexSize;
        autoPolicy.batchSize = batchSize;
        return makeIterator(std::move(sq8), {}, std::move(docIds), k, RS_INVALID_FIELD_INDEX,
                            /*rerank*/ false, autoPolicy);
    }

    TestHybrid makeNormalIterator(std::map<labelType, double> sq8,
                                  std::vector<t_docId> docIds,
                                  size_t k) {
        return makeIterator(std::move(sq8), {}, std::move(docIds), k);
    }

    TestHybrid makeRerankingIterator(std::map<labelType, double> sq8,
                                     std::map<labelType, double> exact,
                                     std::vector<t_docId> docIds,
                                     size_t k) {
        return makeIterator(std::move(sq8), std::move(exact), std::move(docIds), k,
                            RS_INVALID_FIELD_INDEX, /*rerank*/ true);
    }

    // The distance the iterator ranked and reported the current result on.
    static double scoreOf(const QueryIterator *it) {
        EXPECT_EQ(it->current->data.tag, RSResultData_Metric);
        return it->current->data.metric;
    }
};

// ============================================================================
// Tests
// ============================================================================

using HeuristicCall = MockDiskVecSimIndex::HeuristicCall;

// The index is asked before the first batch, and told the batch the filter calls for. Three
// documents of 10,000 pass the filter, so two results call for 6,667 vectors. The index refuses
// that batch and the query starts in ad-hoc brute force.
TEST_F(HybridReaderDiskTest, AutoPolicyStartsInAdHocWhenTheIndexRefusesTheFirstBatch) {
    std::map<labelType, double> sq8 = {{1, 0.5}, {2, 0.1}, {3, 0.8}};
    auto [index, it, child] = makeAutoIterator(sq8, {1, 2, 3}, 2, /*indexSize*/ 10000);

    ASSERT_NE(it, nullptr);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
    EXPECT_TRUE(index->batchSizes.empty());
    EXPECT_EQ(index->heuristicCalls, (std::vector<HeuristicCall>{{3, 2, true, 6667, 0}}));
}

// Three documents of 30 pass the filter, so two results call for 21 vectors. The index accepts
// that batch, the query runs it, and that one batch holds the top-k.
TEST_F(HybridReaderDiskTest, AutoPolicyRunsTheFirstBatchWhenTheIndexAcceptsIt) {
    std::map<labelType, double> sq8 = {{1, 0.5}, {2, 0.1}, {3, 0.8}};
    auto [index, it, child] = makeAutoIterator(sq8, {1, 2, 3}, 2, /*indexSize*/ 30);

    ASSERT_NE(it, nullptr);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
    EXPECT_EQ(index->batchSizes, (std::vector<size_t>{21}));
    EXPECT_EQ(index->heuristicCalls, (std::vector<HeuristicCall>{{3, 2, true, 21, 0}}));
}

// A pinned BATCH_SIZE has no part in choosing the mode. The filter passes three documents of
// 10,000, so the index is asked about a batch of 6,667 vectors and refuses it, although the 100
// vectors the query pinned are a batch it would run.
TEST_F(HybridReaderDiskTest, AutoPolicyIgnoresAPinnedBatchSizeWhenChoosingTheMode) {
    std::map<labelType, double> sq8 = {{1, 0.5}, {2, 0.1}, {3, 0.8}};
    auto [index, it, child] =
        makeAutoIterator(sq8, {1, 2, 3}, 2, /*indexSize*/ 10000, /*batchSize*/ 100);

    ASSERT_NE(it, nullptr);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
    EXPECT_TRUE(index->batchSizes.empty());
    EXPECT_EQ(index->heuristicCalls, (std::vector<HeuristicCall>{{3, 2, true, 6667, 0}}));
}

// A pinned BATCH_SIZE sizes the batches a query does run. Half of 3,000 vectors pass the filter,
// so the index is asked about a batch of five vectors and accepts it. The batch that runs has
// the 2,048 vectors the query pinned: a size the index would refuse had the filter called for
// it.
TEST_F(HybridReaderDiskTest, AutoPolicyRunsBatchesOfThePinnedSize) {
    mockCtx = std::make_unique<MockQueryEvalCtx>(3000, 3000);
    std::map<labelType, double> sq8;
    for (labelType label = 1; label <= 3000; ++label) {
        sq8[label] = label * 0.001;
    }
    std::vector<t_docId> docIds;
    for (t_docId docId = 2; docId <= 3000; docId += 2) {
        docIds.push_back(docId);
    }
    auto [index, it, child] =
        makeAutoIterator(sq8, docIds, 2, /*indexSize*/ std::nullopt, /*batchSize*/ 2048);

    ASSERT_NE(it, nullptr);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)4);
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
    EXPECT_EQ(index->batchSizes, (std::vector<size_t>{2048}));
    EXPECT_EQ(index->heuristicCalls, (std::vector<HeuristicCall>{{1500, 2, true, 5, 0}}));
}

// The index is asked again after every batch that leaves results missing, with the results found
// so far, and the query switches to ad-hoc brute force when the index refuses the next batch.
// 10,000 vectors, nearest first by label. The filter passes document 300 and the 199 farthest
// documents, and the query asks for 10:
// - first batch, 501 vectors: finds document 300, so the estimate of 200 stands;
// - second batch, 451 vectors: finds nothing, which halves the estimate;
// - the third batch would be 901 vectors, which the index refuses.
TEST_F(HybridReaderDiskTest, AutoPolicySwitchesToAdHocWhenTheIndexRefusesALaterBatch) {
    mockCtx = std::make_unique<MockQueryEvalCtx>(10000, 10000);
    std::map<labelType, double> sq8;
    for (labelType label = 1; label <= 10000; ++label) {
        sq8[label] = label * 0.001;
    }
    std::vector<t_docId> docIds = {300};
    for (t_docId docId = 9802; docId <= 10000; ++docId) {
        docIds.push_back(docId);
    }
    auto [index, it, child] = makeAutoIterator(sq8, docIds, 10);

    ASSERT_NE(it, nullptr);
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)300);
    for (t_docId expected = 9802; expected <= 9810; ++expected) {
        ASSERT_EQ(it->Read(it), ITERATOR_OK);
        EXPECT_EQ(it->lastDocId, expected);
    }
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
    EXPECT_EQ(index->batchSizes, (std::vector<size_t>{501, 451}));
    EXPECT_EQ(index->heuristicCalls, (std::vector<HeuristicCall>{{200, 10, true, 501, 0},
                                                                 {200, 10, false, 451, 1},
                                                                 {100, 10, false, 901, 1}}));
}

// Basic top-k: verify that the k results with the lowest distances are returned in score order.
TEST_F(HybridReaderDiskTest, BasicTopK) {
    std::map<labelType, double> sq8 = {{1, 0.5}, {2, 0.1}, {3, 0.8}};
    auto [index, it, child] = makeNormalIterator(sq8, {1, 2, 3}, 2);

    ASSERT_NE(it, nullptr);

    // First result: lowest distance = doc 2 (0.1).
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);

    // Second result: next lowest = doc 1 (0.5).
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);

    // Doc 3 (0.8) is outside top-2 and should not appear.
    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
}

// NaN filtering: labels whose distance is NaN must be excluded from results.
TEST_F(HybridReaderDiskTest, NaNFiltering) {
    // Doc 2 has no entry in sq8Distances → getDistanceFrom returns NaN → skipped.
    std::map<labelType, double> sq8 = {{1, 0.5}, {3, 0.8}};
    auto [index, it, child] = makeNormalIterator(sq8, {1, 2, 3}, 3);

    ASSERT_NE(it, nullptr);

    size_t count = 0;
    while (it->Read(it) == ITERATOR_OK) {
        EXPECT_NE(it->lastDocId, (t_docId)2) << "doc 2 should have been filtered (NaN distance)";
        ++count;
    }
    EXPECT_EQ(count, 2u);
}

// Reranking: when shouldRerank is enabled, getExactDistances results replace SQ8 distances.
TEST_F(HybridReaderDiskTest, RerankingUpdatesScores) {
    // SQ8 approximation makes doc 2 look better than doc 1.
    std::map<labelType, double> sq8 = {{1, 0.9}, {2, 0.8}};
    // Exact FP32 distances reverse the ranking.
    std::map<labelType, double> exact = {{1, 0.1}, {2, 0.7}};
    auto [index, it, child] = makeRerankingIterator(sq8, exact, {1, 2}, 2);

    ASSERT_NE(it, nullptr);

    // After reranking with exact distances, doc 1 (0.1) should come before doc 2 (0.7).
    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);

    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);

    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
}

// A doc deleted between the scan and the rerank has no exact distance (NaN), and keeps the
// approximate score it was ranked on rather than being scored from an unwritten buffer slot.
TEST_F(HybridReaderDiskTest, RerankingKeepsScoreWithoutExactDistance) {
    std::map<labelType, double> sq8 = {{1, 0.9}, {2, 0.8}};
    std::map<labelType, double> exact = {{1, 0.1}};
    auto [index, it, child] = makeRerankingIterator(sq8, exact, {1, 2}, 2);

    ASSERT_NE(it, nullptr);

    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);
    EXPECT_EQ(scoreOf(it), 0.1);

    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);
    EXPECT_EQ(scoreOf(it), 0.8);

    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
}

// Reranking is opt-in: with shouldRerank unset the exact distances are never fetched, so the
// SQ8 ranking stands.
TEST_F(HybridReaderDiskTest, ExactDistancesIgnoredWithoutRerank) {
    std::map<labelType, double> sq8 = {{1, 0.9}, {2, 0.8}};
    std::map<labelType, double> exact = {{1, 0.1}, {2, 0.7}};
    auto [index, it, child] = makeIterator(sq8, exact, {1, 2}, 2);

    ASSERT_NE(it, nullptr);

    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)2);

    ASSERT_EQ(it->Read(it), ITERATOR_OK);
    EXPECT_EQ(it->lastDocId, (t_docId)1);

    ASSERT_EQ(it->Read(it), ITERATOR_EOF);
}

// Timeout: when the timeout callback fires, the adhoc scan aborts and Read returns
// ITERATOR_STOPPED.
TEST_F(HybridReaderDiskTest, TimeoutReturnsTimedOut) {
    std::map<labelType, double> sq8 = {{1, 0.5}, {2, 0.1}};
    auto [index, it, child] = makeNormalIterator(sq8, {1, 2}, 2);

    ASSERT_NE(it, nullptr);

    // Swap the global timeout callback to simulate a timeout on every check.
    auto *saved = vecsimTimeoutCallback;
    vecsimTimeoutCallback = [](QueryRequestLimits *) -> int { return 1; };

    EXPECT_EQ(it->Read(it), ITERATOR_STOPPED);

    vecsimTimeoutCallback = saved;
}

// The hybrid iterator gives up on an aborted child and on a timed-out one alike, but it has to say
// which: both free the tree, and only a timeout tells the caller the result set is partial. Folding
// the timeout into VALIDATE_ABORTED ends the query as if the index were exhausted.
TEST_F(HybridReaderDiskTest, RevalidateReportsChildTimeoutApartFromAbort) {
    // A fresh iterator per case: VALIDATE_TIMEOUT and VALIDATE_ABORTED both mean the iterator is
    // finished and must be freed, so revalidating the same one again would exercise a sequence the
    // API forbids.
    const std::pair<ValidateStatus, const char *> cases[] = {
        {VALIDATE_TIMEOUT, "a timed-out child must stay a timeout, not degrade to an abort"},
        {VALIDATE_ABORTED, "an aborted child must stay an abort"},
        {VALIDATE_OK, "a child that is still valid leaves the hybrid iterator usable"},
    };

    for (const auto &[childStatus, why] : cases) {
        auto h = makeNormalIterator({{1, 0.5}}, {1}, 1);
        ASSERT_NE(h.iter, nullptr);
        h.child->SetRevalidateResult(childStatus);

        EXPECT_EQ(h.iter->Revalidate(h.iter, &mockCtx->spec), childStatus) << why;
    }
}

// Pins the CURRENT, unresolved hybrid KNN behavior (see expiration-semantics.md):
// expired fields are dropped at yield with no refill, so a live candidate just below
// the top-k is lost and the query under-fills k. Flip the expectation if refill is adopted.
TEST_F(HybridReaderDiskTest, PinsUnderfillKWhenFieldsExpired) {
    const t_expirationTimePoint past = {1, 0};

    // Expire field 0 of docs 1 and 2; this also populates spec.docs.ttl, the third gate condition.
    mockCtx->TTL_Add(1, (t_fieldIndex)0, past);
    mockCtx->TTL_Add(2, (t_fieldIndex)0, past);
    mockCtx->sctx.currentTime = {2, 0};

    // k=3 heap holds docs 2,1,4; live doc 3 (0.8) ranks just below it. Gate on via field 0.
    auto [index, it, child] =
        makeIterator({{1, 0.5}, {2, 0.1}, {3, 0.8}, {4, 0.6}}, {}, {1, 2, 3, 4}, /*k*/ 3, /*field*/ 0);
    ASSERT_NE(it, nullptr);

    std::vector<t_docId> yielded;
    while (it->Read(it) == ITERATOR_OK) {
        yielded.push_back(it->lastDocId);
    }

    // Doc 3 is not pulled in to replace the expired docs: only in-heap doc 4 survives.
    ASSERT_EQ(yielded.size(), 1u);
    EXPECT_EQ(yielded[0], (t_docId)4);
}

// Contrast: with no TTL entries the expiration gate is off (ttl == NULL), so the
// same three candidates all surface in score order. Proves the under-fill above is
// caused by expiration, not by the mock setup.
TEST_F(HybridReaderDiskTest, FillsKWhenNoExpiry) {
    auto [index, it, child] =
        makeIterator({{1, 0.5}, {2, 0.1}, {3, 0.8}}, {}, {1, 2, 3}, /*k*/ 3, /*field*/ 0);
    ASSERT_NE(it, nullptr);

    // Lowest distance first: doc 2 (0.1), doc 1 (0.5), doc 3 (0.8).
    std::vector<t_docId> yielded;
    while (it->Read(it) == ITERATOR_OK) {
        yielded.push_back(it->lastDocId);
    }

    ASSERT_EQ(yielded.size(), 3u);
    EXPECT_EQ(yielded[0], (t_docId)2);
    EXPECT_EQ(yielded[1], (t_docId)1);
    EXPECT_EQ(yielded[2], (t_docId)3);
}
