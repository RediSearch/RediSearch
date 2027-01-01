/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __FORWARD_INDEX_H__
#define __FORWARD_INDEX_H__
#include "redisearch.h"
#include "inverted_index.h"
#include "util/block_alloc.h"
#include "util/khtable.h"
#include "util/mempool.h"
#include "varint_ffi.h"
#include "tokenize.h"
#include "document.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ForwardIndexEntry {
  struct ForwardIndexEntry *next;
  t_docId docId;

  uint32_t freq;
  t_fieldMask fieldMask;

  const char *term;
  uint32_t len;
  uint32_t hash;
  VarintVectorWriter *vw;
  // Disk-mode-only: per-term flag set when staging the term on a disk write
  // batch succeeded, consumed by the matching apply step to decide whether
  // to bump the in-memory term trie. Unused in memory mode.
  bool staged;
} ForwardIndexEntry;

// A forward index is reused across documents. Once a document grows its term table past this many
// buckets, the next reset releases the table and everything sized with it instead of keeping it.
#define FORWARD_INDEX_MAX_RETAINED_BUCKETS (1 << 14)

// the quantizationn factor used to encode normalized (0..1) frequencies in the index
#define FREQ_QUANTIZE_FACTOR 0xFFFF

typedef struct ForwardIndex {
  KHTable *hits;
  uint32_t maxTermFreq;
  uint32_t totalFreq;
  uint32_t idxFlags;
  Stemmer *stemmer;
  SynonymMap *smap;
  BlkAlloc terms;
  // Holds exactly the entries of `hits`: nothing else allocates from it, every entry is linked into its
  // bucket on allocation and never unlinked before reset, and its `hash` is the one it was bucketed by.
  // Iterating and clearing walk these blocks instead of the buckets, so both depend on it.
  BlkAlloc entries;
  mempool_t *vvwPool;

} ForwardIndex;

typedef struct {
  const char *doc;
  VarintVectorWriter *allOffsets;
  ForwardIndex *idx;
  t_fieldId fieldId;
  float fieldScore;
} ForwardIndexTokenizerCtx;

static inline void ForwardIndexTokenizerCtx_Init(ForwardIndexTokenizerCtx *ctx, ForwardIndex *idx,
                                                 const char *doc, VarintVectorWriter *vvw,
                                                 t_fieldId fieldId, float score) {
  ctx->idx = idx;
  ctx->fieldId = fieldId;
  ctx->fieldScore = score;
  ctx->doc = doc;
  ctx->allOffsets = vvw;
}

typedef struct {
  const BlkAllocBlock *block;
  size_t offset;
} ForwardIndexIterator;

int forwardIndexTokenFunc(ForwardIndexTokenizerCtx *tokCtx, const Token *tokInfo);
void ForwardIndexFree(ForwardIndex *idx);

void ForwardIndex_Reset(ForwardIndex *idx, Document *doc, uint32_t idxFlags);

ForwardIndex *NewForwardIndex(Document *doc, uint32_t idxFlags);
ForwardIndexIterator ForwardIndex_Iterate(ForwardIndex *i);
ForwardIndexEntry *ForwardIndexIterator_Next(ForwardIndexIterator *iter);

// Find an existing entry within the index
ForwardIndexEntry *ForwardIndex_Find(ForwardIndex *i, const char *s, size_t n, uint32_t hash);

/* Write a ForwardIndexEntry into an indexWriter. Returns an `AddRecordOutcome` carrying the
 * memory growth and the number of new blocks created — callers maintaining per-spec
 * `total_inverted_index_blocks` should add `.blocks_added` to their counter. `docStats`, the
 * statistics the doc table keeps for the entry's document, lets the block it lands in bound its
 * scores; NULL leaves the block's scores unbounded.
 */
AddRecordOutcome InvertedIndex_WriteForwardIndexEntry(InvertedIndex *idx, ForwardIndexEntry *ent,
                                                      bool hasFieldExpiration,
                                                      const DocStats *docStats);

#ifdef __cplusplus
}
#endif
#endif
