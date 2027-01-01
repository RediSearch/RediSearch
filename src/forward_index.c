/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "forward_index.h"

#include <stdio.h>
#include <sys/param.h>
#include <string.h>

#include "inverted_index_ffi.h"
#include "tokenize.h"
#include "fnv_ffi.h"
#include "rmalloc.h"
#include "yielded_values_ffi.h"
#include "index_result_rs.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "rmutil/rm_assert.h"

typedef struct {
  KHTableEntry khBase;
  ForwardIndexEntry ent;
} khIdxEntry;

#define ENTRIES_PER_BLOCK 32
#define ENTRIES_BLOCK_SIZE (ENTRIES_PER_BLOCK * sizeof(khIdxEntry))
#define TERM_BLOCK_SIZE 128

// Offset writers keep their capacity across reuse, so only small ones are pooled. Their number is bounded by
// the retained table, since a document with more unique terms than it holds releases the pool on reset.
#define MAX_RETAINED_VVW_BYTES 256
#define MAX_POOLED_VVWS FORWARD_INDEX_MAX_RETAINED_BUCKETS
// Initial table size cap; larger documents grow the table on demand. Kept well under
// FORWARD_INDEX_MAX_RETAINED_BUCKETS so a freshly sized table is never released on its first reset.
#define MAX_PRESIZED_TERMS (FORWARD_INDEX_MAX_RETAINED_BUCKETS / 4)

static int khtCompare(const KHTableEntry *entBase, const void *s, size_t n, uint32_t h) {
  khIdxEntry *ee = (khIdxEntry *)entBase;
  ForwardIndexEntry *ent = &ee->ent;
  if (ent->hash != h) {
    return 1;
  }
  if (ent->len != n) {
    return 1;
  }
  return memcmp(ent->term, s, n);
}

static uint32_t khtHash(const KHTableEntry *entBase) {
  return ((khIdxEntry *)entBase)->ent.hash;
}

static KHTableEntry *allocBucketEntry(void *ptr) {
  BlkAlloc *alloc = ptr;
  void *p = BlkAlloc_Alloc(alloc, sizeof(khIdxEntry), ENTRIES_BLOCK_SIZE);
  return p;
}

static uint32_t hashKey(const void *s, size_t n) {
  return rs_fnv_32a_buf(s, n, 0);
}

#define CHARS_PER_TERM 5
static size_t estimtateTermCount(const Document *doc) {
  size_t nChars = 0;
  for (size_t ii = 0; ii < doc->numFields; ++ii) {
    DocumentField *field = doc->fields + ii;
    if (!(field->indexAs & INDEXFLD_T_FULLTEXT)) {
      continue;
    }
    if (field->unionType == FLD_VAR_T_CSTR || field->unionType == FLD_VAR_T_RMS) {
      size_t n;
      DocumentField_GetValueCStr(field, &n);
      nChars += n;
    } else if (field->unionType == FLD_VAR_T_ARRAY) {
        nChars += DocumentField_GetArrayValueCStrTotalLen(field);
    }
  }
  return MIN(nChars / CHARS_PER_TERM, MAX_PRESIZED_TERMS);
}

static void *vvwAlloc(void) {
  return NewVarintVectorWriter(64);
}

static void vvwFree(void *p) {
  VVW_Free(p);
}

static void ForwardIndex_InitCommon(ForwardIndex *idx, Document *doc, uint32_t idxFlags) {
  idx->idxFlags = idxFlags;
  idx->maxTermFreq = 0;
  idx->totalFreq = 0;

  if (idx->stemmer && !ResetStemmer(idx->stemmer, SnowballStemmer, doc->language)) {
    idx->stemmer->Free(idx->stemmer);
    idx->stemmer = NULL;
  }

  if (!idx->stemmer) {
    idx->stemmer = NewStemmer(SnowballStemmer, doc->language);
  }
}

static void initStorage(ForwardIndex *idx, const Document *doc) {
  static const KHTableProcs procs = {
      .Alloc = allocBucketEntry,
      .Compare = khtCompare,
      .Hash = khtHash,
  };

  BlkAlloc_Init(&idx->terms);
  BlkAlloc_Init(&idx->entries);
  KHTable_Init(idx->hits, &procs, &idx->entries, estimtateTermCount(doc));
  RS_LOG_ASSERT(idx->hits->numBuckets <= FORWARD_INDEX_MAX_RETAINED_BUCKETS, "presized table must be retainable");
  mempool_options options = {.initialCap = 64, .maxCap = MAX_POOLED_VVWS, .alloc = vvwAlloc, .free = vvwFree};
  idx->vvwPool = mempool_new(&options);
}

// Unlinks the entry from its bucket, so clearing the table costs O(entries) rather than O(buckets).
static void clearEntry(void *elem, void *arg) {
  ForwardIndex *idx = arg;
  khIdxEntry *ent = elem;
  ForwardIndexEntry *fwEnt = &ent->ent;
  idx->hits->buckets[fwEnt->hash % idx->hits->numBuckets] = NULL;
  if (fwEnt->vw) {
    if (VVW_GetByteLength(fwEnt->vw) > MAX_RETAINED_VVW_BYTES) {
      VVW_Free(fwEnt->vw);
    } else {
      mempool_release(idx->vvwPool, fwEnt->vw);
    }
    fwEnt->vw = NULL;
  }
}

static void freeStorage(ForwardIndex *idx) {
  BlkAlloc_FreeAll(&idx->entries, clearEntry, idx, sizeof(khIdxEntry));
  BlkAlloc_FreeAll(&idx->terms, NULL, NULL, 0);
  KHTable_Free(idx->hits);
  mempool_destroy(idx->vvwPool);
}

ForwardIndex *NewForwardIndex(Document *doc, uint32_t idxFlags) {
  ForwardIndex *idx = rm_malloc(sizeof(ForwardIndex));
  idx->hits = rm_calloc(1, sizeof(*idx->hits));
  idx->stemmer = NULL;
  idx->smap = NULL;
  idx->totalFreq = 0;
  initStorage(idx, doc);
  ForwardIndex_InitCommon(idx, doc, idxFlags);
  return idx;
}

static size_t countEntries(const ForwardIndex *idx) {
  size_t n = 0;
  for (const BlkAllocBlock *block = idx->entries.root; block; block = block->next) {
    n += block->numUsed / sizeof(khIdxEntry);
  }
  return n;
}

void ForwardIndex_Reset(ForwardIndex *idx, Document *doc, uint32_t idxFlags) {
  RS_LOG_ASSERT(countEntries(idx) == idx->hits->numItems, "entry blocks must hold exactly the table's entries");
  // The entries, term copies and offset writers all scale with the number of unique terms, as does the
  // table, so its size alone tells whether the previous document left too much behind.
  if (idx->hits->numBuckets > FORWARD_INDEX_MAX_RETAINED_BUCKETS) {
    freeStorage(idx);
    initStorage(idx, doc);
  } else {
    BlkAlloc_Clear(&idx->terms, NULL, NULL, 0, TERM_BLOCK_SIZE);
    BlkAlloc_Clear(&idx->entries, clearEntry, idx, sizeof(khIdxEntry), ENTRIES_BLOCK_SIZE);
    idx->hits->numItems = 0;
  }
  if (idx->smap) {
    SynonymMap_Free(idx->smap);
    idx->smap = NULL;
  }

  ForwardIndex_InitCommon(idx, doc, idxFlags);
}

static inline int hasOffsets(const ForwardIndex *idx) {
  return (idx->idxFlags & Index_StoreTermOffsets);
}

void ForwardIndexFree(ForwardIndex *idx) {
  freeStorage(idx);
  rm_free(idx->hits);

  if (idx->stemmer) {
    idx->stemmer->Free(idx->stemmer);
  }

  if (idx->smap) {
    SynonymMap_Free(idx->smap);
  }

  idx->smap = NULL;

  rm_free(idx);
}

static char *copyTempString(ForwardIndex *idx, const char *s, size_t n) {
  char *dst = BlkAlloc_Alloc(&idx->terms, n + 1, MAX(n + 1, TERM_BLOCK_SIZE));
  memcpy(dst, s, n);
  dst[n] = '\0';
  return dst;
}

static khIdxEntry *makeEntry(ForwardIndex *idx, const char *s, size_t n, uint32_t h, int *isNew) {
  KHTableEntry *bb = KHTable_GetEntry(idx->hits, s, n, h, isNew);
  return (khIdxEntry *)bb;
}

#define TOKOPT_F_STEM 0x01
#define TOKOPT_F_COPYSTR 0x02
#define TOKOPT_F_SUFFIX_TRIE 0x04
#define TOKOPT_F_RAW 0x08

static void ForwardIndex_HandleToken(ForwardIndex *idx, const char *tok, size_t tokLen,
                                     uint32_t pos, float fieldScore, t_fieldId fieldId,
                                     int options) {
  ForwardIndexEntry *h = NULL;
  int isNew = 0;
  uint32_t hash = hashKey(tok, tokLen); // NULL for ""
  khIdxEntry *kh = makeEntry(idx, tok, tokLen, hash, &isNew);
  h = &kh->ent;

  if (isNew) {
    h->fieldMask = 0;
    h->hash = hash;
    h->next = NULL;
    if (options & TOKOPT_F_COPYSTR) {
      h->term = copyTempString(idx, tok, tokLen);
    } else {
      h->term = tok;
    }

    h->len = tokLen;
    h->freq = 0;
    h->staged = false;

    if (hasOffsets(idx)) {
      h->vw = mempool_get(idx->vvwPool);
      VVW_Reset(h->vw);
    } else {
      h->vw = NULL;
    }
  }

  h->fieldMask |= ((t_fieldMask)1) << fieldId;
  float score = (float)fieldScore;

  // stem tokens get lower score
  if (options & TOKOPT_F_STEM) {
    score *= STEM_TOKEN_FACTOR;
  }
  h->freq += MAX(1, (uint32_t)score);
  idx->maxTermFreq = MAX(h->freq, idx->maxTermFreq);
  if (options & TOKOPT_F_RAW) {
    // Account for this term as part of the document's length.
    idx->totalFreq += MAX(1, (uint32_t)score);
  }
  if (h->vw) {
    VVW_Write(h->vw, pos);
  }

}

/**
 * Token processing function for forward index construction.
 *
 * This function is called for each token during the tokenization process
 * when building or updating a forward index. It processes individual tokens
 * and integrates them into the forward index data structure.
 *
 * @param tokCtx    Pointer to the forward index tokenizer context containing
 *                  state information and configuration for the tokenization process
 * @param tokInfo   Pointer to the token information structure containing
 *                  the token text, position, attributes, and other metadata
 *
 * @return int      Status code indicating success (0) or error condition:
 *                  - 0: Token processed successfully
 *                  - Non-zero: Error occurred during token processing
 *
 */
int forwardIndexTokenFunc(ForwardIndexTokenizerCtx *tokCtx, const Token *tokInfo) {
#define SYNONYM_BUFF_LEN 100
  int options = TOKOPT_F_RAW;  // this is the actual word given in the query
  if (tokInfo->flags & Token_CopyRaw) {
    options |= TOKOPT_F_COPYSTR;
    options |= TOKOPT_F_SUFFIX_TRIE;
  }
  ForwardIndex_HandleToken(tokCtx->idx, tokInfo->tok, tokInfo->tokLen, tokInfo->pos,
                           tokCtx->fieldScore, tokCtx->fieldId, options);

  if (tokInfo->stem) {
    int stemopts = TOKOPT_F_STEM;
    if (tokInfo->flags & Token_CopyStem) {
      stemopts |= TOKOPT_F_COPYSTR;
    }
    ForwardIndex_HandleToken(tokCtx->idx, tokInfo->stem, tokInfo->stemLen, tokInfo->pos,
                             tokCtx->fieldScore, tokCtx->fieldId, stemopts);
  }

  if (tokCtx->idx->smap) {
    TermData *t_data = SynonymMap_GetIdsBySynonym(tokCtx->idx->smap, tokInfo->tok, tokInfo->tokLen);
    if (t_data) {
      char synonym_buff[SYNONYM_BUFF_LEN];
      size_t synonym_len;
      for (int i = 0; i < array_len(t_data->groupIds); ++i) {
        ForwardIndex_HandleToken(tokCtx->idx, t_data->groupIds[i], strlen(t_data->groupIds[i]), tokInfo->pos,
                                 tokCtx->fieldScore, tokCtx->fieldId, TOKOPT_F_COPYSTR);
      }
    }
  }

  if (tokInfo->phoneticsPrimary) {
    ForwardIndex_HandleToken(tokCtx->idx, tokInfo->phoneticsPrimary,
                             strlen(tokInfo->phoneticsPrimary), tokInfo->pos, tokCtx->fieldScore,
                             tokCtx->fieldId, TOKOPT_F_COPYSTR);
  }

  return 0;
}

/** Write a forward-index entry to the index. Returns an `AddRecordOutcome` carrying the memory
 * growth and the number of new blocks the write created — callers maintaining per-spec
 * `total_inverted_index_blocks` should add `.blocks_added` to their counter.
 */
AddRecordOutcome InvertedIndex_WriteForwardIndexEntry(InvertedIndex *idx, ForwardIndexEntry *ent,
                                                      bool hasFieldExpiration,
                                                      const DocStats *docStats) {
  RSIndexResult rec = {.data.term_tag = RSResultData_Term,
                       .data.term.borrowed.tag = RSTermRecord_Borrowed,
                       .docId = ent->docId,
                       .freq = ent->freq,
                       .fieldMask = ent->fieldMask,
                       .hasFieldExpiration = hasFieldExpiration,
                       .yieldedValues = YieldedValues_New()};

  if (ent->vw) {
    // VVW_GetByteData returns `const uint8_t *`; the Rust side stores
    // it as a `NonNull<u8>` (cheadergen emits the field as `uint8_t *`).
    // We never write through this pointer; the cast is purely a typing
    // adjustment to satisfy the strict C compiler.
    rec.data.term.borrowed.offsets.data = (uint8_t *)VVW_GetByteData(ent->vw);
    rec.data.term.borrowed.offsets.len = VVW_GetByteLength(ent->vw);
  }
  return InvertedIndex_WriteTermEntry(idx, &rec, docStats);
}

ForwardIndexEntry *ForwardIndex_Find(ForwardIndex *i, const char *s, size_t n, uint32_t hash) {
  KHTableEntry *baseEnt = KHTable_GetEntry(i->hits, s, n, hash, NULL);
  if (!baseEnt) {
    return NULL;
  } else {
    khIdxEntry *bEnt = (khIdxEntry *)baseEnt;
    return &bEnt->ent;
  }
}

// Entries are visited in their allocation blocks rather than through the buckets, so iterating costs
// O(entries) regardless of the table's size.
ForwardIndexIterator ForwardIndex_Iterate(ForwardIndex *i) {
  return (ForwardIndexIterator){.block = i->entries.root, .offset = 0};
}

ForwardIndexEntry *ForwardIndexIterator_Next(ForwardIndexIterator *iter) {
  while (iter->block && iter->offset >= iter->block->numUsed) {
    iter->block = iter->block->next;
    iter->offset = 0;
  }
  if (!iter->block) {
    return NULL;
  }
  khIdxEntry *bEnt = (khIdxEntry *)(iter->block->data + iter->offset);
  iter->offset += sizeof(khIdxEntry);
  return &bEnt->ent;
}
