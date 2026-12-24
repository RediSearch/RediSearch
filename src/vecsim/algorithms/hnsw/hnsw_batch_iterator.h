/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/batch_iterator.h"
#include "hnsw.h"
#include "vecsim/spaces/spaces.h"
#include "vecsim/query_result_definitions.h"
#include "vecsim/utils/vec_utils.h"
#include "vecsim/algorithms/hnsw/visited_nodes_handler.h"
#include <cmath>
#include <compare>
#include <limits>

using spaces::dist_func_t;

template <typename DataType, typename DistType>
class HNSW_BatchIterator : public VecSimBatchIterator {
protected:
    const HNSWIndex<DataType, DistType> *index;
    VisitedNodesHandler *visited_list; // Pointer to the hnsw visitedList structure.
    tag_t visited_tag;                 // Used to mark nodes that were scanned.
    idType entry_point;                // Internal id of the node to begin the scan from.
    bool depleted;
    size_t ef; // EF Runtime value for this query.

    // Data structure that holds the search state between iterations.
    template <typename Identifier>
    using candidatesMinHeap = vecsim_stl::min_priority_queue<DistType, Identifier>;

    // The frontier can contain invalid distances even though result heaps
    // cannot. Order those nodes last so a NaN cannot hide a nearer neighbor
    // behind a farther one when the search checks its stopping condition.
    using Node = std::pair<DistType, idType>;
    struct Farther {
        bool operator()(const Node &a, const Node &b) const {
            const auto order = a <=> b;
            if (order == std::partial_ordering::unordered) {
                return std::isnan(a.first) && !std::isnan(b.first);
            }
            return order > 0;
        }
    };
    using Frontier = std::priority_queue<Node, vecsim_stl::vector<Node>, Farther>;

    DistType lower_bound;
    candidatesMinHeap<labelType> top_candidates_extras;
    Frontier candidates;

    VecSimQueryReply_Code scanGraphInternal(candidatesLabelsMaxHeap<DistType> *top_candidates,
                                            VecSimBatchFilter filter);
    candidatesLabelsMaxHeap<DistType> *scanGraph(VecSimQueryReply_Code *rc,
                                                 VecSimBatchFilter filter);
    virtual inline void prepareResults(VecSimQueryReply *rep,
                                       candidatesLabelsMaxHeap<DistType> *top_candidates,
                                       size_t n_res) = 0;
    inline void visitNode(idType node_id) {
        this->visited_list->tagNode(node_id, this->visited_tag);
    }
    inline bool hasVisitedNode(idType node_id) const {
        return this->visited_list->getNodeTag(node_id) == this->visited_tag;
    }

    virtual inline void fillFromExtras(candidatesLabelsMaxHeap<DistType> *top_candidates) = 0;
    virtual inline void updateHeaps(candidatesLabelsMaxHeap<DistType> *top_candidates,
                                    DistType dist, idType id) = 0;

public:
    HNSW_BatchIterator(void *query_vector, const HNSWIndex<DataType, DistType> *index,
                       VecSimQueryParams *queryParams, std::shared_ptr<VecSimAllocator> allocator);

    VecSimQueryReply *getNextResults(size_t n_res, VecSimQueryReply_Order order) override {
        return getNextFiltered(n_res, order, {});
    }
    VecSimQueryReply *getNextFiltered(size_t n_res, VecSimQueryReply_Order order,
                                      VecSimBatchFilter filter) override;

    bool isDepleted() override;

    void reset() override;

    virtual ~HNSW_BatchIterator() { index->returnVisitedList(this->visited_list); }
};

/******************** Ctor / Dtor **************/

template <typename DataType, typename DistType>
HNSW_BatchIterator<DataType, DistType>::HNSW_BatchIterator(
    void *query_vector, const HNSWIndex<DataType, DistType> *index, VecSimQueryParams *queryParams,
    std::shared_ptr<VecSimAllocator> allocator)
    : VecSimBatchIterator(query_vector, queryParams ? queryParams->stopCtx : nullptr,
                          std::move(allocator)),
      index(index), depleted(false), top_candidates_extras(this->allocator),
      candidates(this->allocator) {

    this->entry_point = INVALID_ID; // temporary until we store the entry point to level 0.
    // Use "fresh" tag to mark nodes that were visited along the search in some iteration.
    this->visited_list = index->getVisitedList();
    this->visited_tag = this->visited_list->getFreshTag();

    if (queryParams && queryParams->hnswRuntimeParams.efRuntime > 0) {
        this->ef = queryParams->hnswRuntimeParams.efRuntime;
    } else {
        this->ef = this->index->getEf();
    }
}

/******************** Implementation **************/

template <typename DataType, typename DistType>
VecSimQueryReply_Code HNSW_BatchIterator<DataType, DistType>::scanGraphInternal(
    candidatesLabelsMaxHeap<DistType> *top_candidates, VecSimBatchFilter filter) {
    while (!candidates.empty()) {
        DistType curr_node_dist = candidates.top().first;
        idType curr_node_id = candidates.top().second;

        __builtin_prefetch(this->index->getGraphDataByInternalId(curr_node_id));
        __builtin_prefetch(this->index->getMetaDataAddress(curr_node_id));
        // If the closest element in the candidates set is further than the furthest element in the
        // top candidates set, and we have enough results, we finish the search.
        if (curr_node_dist > this->lower_bound && top_candidates->size() >= this->ef) {
            break;
        }
        if (VECSIM_STOP(this->getStopCtx())) {
            return VecSim_QueryReply_Stopped;
        }
        // Only matches contribute to ef, the distance cutoff and the next batch's extras.
        // Expand rejected nodes too: they may be the only path to an eligible neighbor.
        if (!index->isMarkedDeleted(curr_node_id) && !std::isnan(curr_node_dist) &&
            (!filter.matches ||
             filter.matches(filter.context, index->getExternalLabel(curr_node_id)))) {
            updateHeaps(top_candidates, curr_node_dist, curr_node_id);
        }

        // Take the current node out of the candidates queue and go over his neighbours.
        candidates.pop();
        auto *node_graph_data = this->index->getGraphDataByInternalId(curr_node_id);
        this->index->lockNodeLinks(curr_node_id);
        ElementLevelData &node_level_data = this->index->getElementLevelData(node_graph_data, 0);
        if (node_level_data.numLinks > 0) {

            // Pre-fetch first candidate tag address.
            __builtin_prefetch(visited_list->getElementsTags() + node_level_data.links[0]);
            // // Pre-fetch first candidate data block address.
            __builtin_prefetch(index->getDataByInternalId(node_level_data.links[0]));

            for (linkListSize j = 0; j < node_level_data.numLinks - 1; j++) {
                idType candidate_id = node_level_data.links[j];

                // Pre-fetch next candidate tag address.
                __builtin_prefetch(visited_list->getElementsTags() + node_level_data.links[j + 1]);
                // Pre-fetch next candidate data block address.
                __builtin_prefetch(index->getDataByInternalId(node_level_data.links[j + 1]));

                if (this->hasVisitedNode(candidate_id)) {
                    continue;
                }
                this->visitNode(candidate_id);

                const char *candidate_data = this->index->getDataByInternalId(candidate_id);
                DistType candidate_dist = this->index->calcDistanceForQuery(
                    (const void *)candidate_data, this->getQueryBlob());

                candidates.emplace(candidate_dist, candidate_id);
            }
            // Running the last candidate outside the loop to avoid prefetching invalid candidate
            idType candidate_id = node_level_data.links[node_level_data.numLinks - 1];

            if (!this->hasVisitedNode(candidate_id)) {
                this->visitNode(candidate_id);

                const char *candidate_data = this->index->getDataByInternalId(candidate_id);
                DistType candidate_dist = this->index->calcDistanceForQuery(
                    (const void *)candidate_data, this->getQueryBlob());

                candidates.emplace(candidate_dist, candidate_id);
            }
        }
        this->index->unlockNodeLinks(curr_node_id);
    }
    return VecSim_QueryReply_OK;
}

template <typename DataType, typename DistType>
candidatesLabelsMaxHeap<DistType> *
HNSW_BatchIterator<DataType, DistType>::scanGraph(VecSimQueryReply_Code *rc,
                                                  VecSimBatchFilter filter) {

    candidatesLabelsMaxHeap<DistType> *top_candidates = this->index->getNewMaxPriorityQueue();
    if (this->entry_point == INVALID_ID) {
        this->depleted = true;
        return top_candidates;
    }

    // In the first iteration, add the entry point to the empty candidates set.
    if (this->getResultsCount() == 0 && this->top_candidates_extras.empty() &&
        this->candidates.empty()) {
        if (!index->isMarkedDeleted(this->entry_point)) {
            this->lower_bound = this->index->calcDistanceForQuery(
                this->index->getDataByInternalId(this->entry_point), this->getQueryBlob());
        } else {
            this->lower_bound = std::numeric_limits<DistType>::max();
        }
        this->visitNode(this->entry_point);
        candidates.emplace(this->lower_bound, this->entry_point);
    }
    // Checks that we weren't stopped between iterations.
    if (VECSIM_STOP(this->getStopCtx())) {
        *rc = VecSim_QueryReply_Stopped;
        return top_candidates;
    }

    // Move extras from previous iteration to the top candidates.
    fillFromExtras(top_candidates);
    if (top_candidates->size() == this->ef) {
        return top_candidates;
    }
    *rc = this->scanGraphInternal(top_candidates, filter);

    // If we found fewer results than wanted, mark the search as depleted.
    if (top_candidates->size() < this->ef) {
        this->depleted = true;
    }
    return top_candidates;
}

template <typename DataType, typename DistType>
VecSimQueryReply *
HNSW_BatchIterator<DataType, DistType>::getNextFiltered(size_t n_res, VecSimQueryReply_Order order,
                                                        VecSimBatchFilter filter) {

    auto batch = new VecSimQueryReply(this->allocator);
    if (isDepleted()) {
        return batch;
    }

    // In the first iteration, we search the graph from top bottom to find the initial entry point,
    // and then we scan the graph to get results (layer 0).
    if (this->getResultsCount() == 0) {
        idType bottom_layer_ep = this->index->searchBottomLayerEP(this->getQueryBlob(),
                                                                  this->getStopCtx(), &batch->code);
        if (VecSim_OK != batch->code) {
            return batch;
        }
        this->entry_point = bottom_layer_ep;
    }
    // We ask for at least n_res candidate from the scan. In fact, at most ef results will return,
    // and it could be that ef > n_res.
    const auto orig_ef = this->ef;
    this->ef = std::max(orig_ef, n_res);
    auto *top_candidates = this->scanGraph(&batch->code, filter);
    this->ef = orig_ef;
    if (filter.matches && VECSIM_STOP(this->getStopCtx())) {
        batch->code = VecSim_QueryReply_Stopped;
    }
    if (VecSim_OK != batch->code) {
        delete top_candidates;
        return batch;
    }
    // Move the spare results to the "extras" queue if needed, and create the batch results array.
    this->prepareResults(batch, top_candidates, n_res);
    delete top_candidates;

    this->updateResultsCount(VecSimQueryReply_Len(batch));
    // Migration may grow the label map while the tier's shared lock is held.
    // Pin the count only for the exhaustion check, after releasing node locks.
    if (auto guard = this->index->acquireSharedIndexDataGuard();
        this->getResultsCount() == this->index->indexLabelCount()) {
        this->depleted = true;
    }
    // By default, results are ordered by score.
    if (order == BY_ID) {
        sort_results_by_id(batch);
    }
    return batch;
}

template <typename DataType, typename DistType>
bool HNSW_BatchIterator<DataType, DistType>::isDepleted() {
    return this->depleted && this->top_candidates_extras.empty();
}

template <typename DataType, typename DistType>
void HNSW_BatchIterator<DataType, DistType>::reset() {
    this->resetResultsCount();
    this->depleted = false;

    // Reset the visited nodes handler.
    this->visited_tag = this->visited_list->getFreshTag();
    this->lower_bound = std::numeric_limits<DistType>::infinity();
    // Clear the queues.
    this->candidates = Frontier(this->allocator);
    this->top_candidates_extras = candidatesMinHeap<labelType>(this->allocator);
}
