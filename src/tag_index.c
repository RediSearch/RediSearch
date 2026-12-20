/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "tag_index.h"

#include <ctype.h>
#include <string.h>
#include <sys/param.h>
#include <sys/types.h>
#include <time.h>

#include "suffix.h"
#include "rmalloc.h"
#include "inverted_index.h"
#include "redis_index.h"
#include "triemap_ffi.h"
#include "rmutil/rm_assert.h"
#include "iterators_ffi.h"
#include "inverted_index_ffi.h"
#include "yielded_values_ffi.h"
#include "query_term_ffi.h"
#include "search_disk.h"
#include "spec.h"
#include "field.h"
#include "index_result_rs.h"
#include "query.h"
#include "redisearch.h"
#include "util/strconv.h"

extern RedisModuleCtx *RSDummyContext;

static uint32_t tagUniqueId = 0;

// Tags are limited to 4096 each
#define MAX_TAG_LEN 0x1000
/* See tag_index.h for documentation  */
TagIndex *NewTagIndex(RedisSearchDiskIndexSpec *diskSpec, t_fieldIndex fieldIndex,
                      bool withSuffix) {
  TagIndex *idx = rm_new(TagIndex);
  idx->values = NewTrieMap();
  idx->uniqueId = tagUniqueId++;
  idx->suffix = withSuffix ? NewTrieMap() : NULL;
  idx->diskSpec = diskSpec;
  idx->valuesAreCounts = diskSpec != NULL;
  idx->fieldIndex = fieldIndex;
  return idx;
}

/* read the next token from the string */
char *TagIndex_SepString(char sep, char **s, size_t *toklen, bool indexEmpty) {

  char *start = *s;

  if (!indexEmpty) {
    // find the first none space and none separator char
    while (*start && (isspace(*start) || *start == sep)) {
      start++;
    }
  } else {
    // We wish to index empty strings as well as non-empty strings, while
    // trimming the spaces if found.
    bool found_space = isspace(*start);
    while (isspace(*start)) {
      start++;
    }

    // If we found an empty value, and we wish to index it, return it.
    if (*start == sep) {
      *s = ++start;
      return "";
    } else if (*start == '\0' && found_space) {
      *s = start;
      return "";
    }
  }

  if (*start == '\0') {
    // Done
    *s = start;
    return NULL;
  }

  // Non-empty term
  char *end = start;
  char *lastChar = start;
  for (; *end; ++end) {
    if (*end == sep) {
      end++;
      break;
    }
    if (!isspace(*end)) {
      lastChar = end;
    }
  }

  *(lastChar + 1) = '\0';
  *s = end;

  *toklen = lastChar - start + 1;
  return start;
}

static int tokenizeTagString(const char *str, const FieldSpec *fs, char ***resArray) {
  char sep = fs->tagOpts.tagSep;
  TagFieldFlags flags = fs->tagOpts.tagFlags;
  bool indexEmpty = FieldSpec_IndexesEmpty(fs);

  if (sep == TAG_FIELD_DEFAULT_JSON_SEP) {
    char *tok = rm_strdup(str);
    if (!(flags & TagField_CaseSensitive)) { // check case sensitive
      size_t len = strlen(tok);
      char *dst = unicode_tolower(tok, &len);
      if (dst) {
        rm_free(tok);
        tok = dst;
      } else {
        // No memory allocation, just ensure null termination
        tok[len] = '\0';
      }
    }
    array_append(*resArray, tok);
    return REDISMODULE_OK;
  }

  char *tok;
  char *p;
  char *pp = p = rm_strdup(str);
  uint len = strlen(p);
  bool last_is_sep = (len > 0) && (*(p + len - 1) == sep);
  while (p) {
    // get the next token
    size_t toklen = 0;
    tok = TagIndex_SepString(sep, &p, &toklen, indexEmpty);

    if (tok) {
      // normalize the string
      if (!(flags & TagField_CaseSensitive)) { // check case sensitive
        char *longer_dst = unicode_tolower(tok, &toklen);
        if (longer_dst) {
          tok = longer_dst;
        } else {
          tok = rm_strndup(tok, MIN(toklen, MAX_TAG_LEN));
        }
      } else {
        tok = rm_strndup(tok, MIN(toklen, MAX_TAG_LEN));
      }

      array_append(*resArray, tok);
    } else {
      break;
    }
  }

  // If the field indexes empty fields, index the case of an empty field, or a
  // field that ends with a separator as well.
  if (indexEmpty && (p == pp || last_is_sep)) {
    array_append(*resArray, rm_strdup(""));
  }

  rm_free(pp);
  return REDISMODULE_OK;
}

static int cmpTagSlots(const void *a, const void *b) {
  char *const *sa = *(char *const *const *)a;
  char *const *sb = *(char *const *const *)b;
  int c = strcmp(*sa, *sb);
  if (c) return c;
  // Equal values: order by position so the first occurrence sorts first.
  return (sa > sb) - (sa < sb);
}

/* Keep only the first occurrence of each value, preserving order, and free the
 * dropped tokens. A document counts once per distinct value: disk indexes keep
 * a per-value document count in the values trie, which a repeat would inflate
 * with no matching decrement when the `(value, doc)` entry is later removed. */
static arrayof(char *) dedupTags(arrayof(char *) tags) {
  uint32_t n = array_len(tags);
  if (n < 2) return tags;

  char ***slots = rm_malloc(n * sizeof(*slots));
  for (uint32_t i = 0; i < n; i++) {
    RS_LOG_ASSERT(tags[i], "tokenizeTagString never produces NULL tags");
    slots[i] = &tags[i];
  }
  qsort(slots, n, sizeof(*slots), cmpTagSlots);
  // `kept` is the first occurrence of the current run, so it is never freed.
  char **kept = slots[0];
  for (uint32_t i = 1; i < n; i++) {
    if (strcmp(*slots[i], *kept)) {
      kept = slots[i];
    } else {
      rm_free(*slots[i]);
      *slots[i] = NULL;
    }
  }
  rm_free(slots);

  uint32_t len = 0;
  for (uint32_t i = 0; i < n; i++) {
    if (tags[i]) tags[len++] = tags[i];
  }
  return array_trimm(tags, len);
}

int TagIndex_Preprocess(const FieldSpec *fs, const DocumentField *data, FieldIndexerData *fdata) {
  arrayof(char*) arr = array_new(char *, 4);
  const char *str;
  int ret = 1;
  switch (data->unionType) {
  case FLD_VAR_T_RMS:
    str = (char *)RedisModule_StringPtrLen(data->text, NULL);
    tokenizeTagString(str, fs, &arr);
    break;
  case FLD_VAR_T_CSTR:
    tokenizeTagString(data->strval, fs, &arr);
    break;
  case FLD_VAR_T_ARRAY:
    for (int i = 0; i < data->arrayLen; i++) {
      tokenizeTagString(data->multiVal[i], fs, &arr);
    }
    break;
  case FLD_VAR_T_NULL:
    fdata->isNull = 1;
    ret = 0;
    break;
  case FLD_VAR_T_GEO:
  case FLD_VAR_T_NUM:
  case FLD_VAR_T_BLOB_ARRAY:
  case FLD_VAR_T_GEOMETRY:
  case FLD_VAR_T_COMPOUND_ROWS:
    RS_ABORT("nope")
    break;
  }
  // Only disk indexes need this: memory mode already drops a repeat when it writes the
  // postings (see `tagIndex_Put`), so it keeps the tokenized list untouched.
  fdata->tags = SearchDisk_IsEnabled() ? dedupTags(arr) : arr;
  return ret;
}

struct InvertedIndex *TagIndex_OpenIndex(const TagIndex *idx, const char *value,
                                          size_t len, int create_if_missing, size_t *sz) {
  *sz = 0;
  InvertedIndex *iv = TrieMap_Find(idx->values, value, len);
  if (iv == TRIEMAP_NOTFOUND) {
    if (create_if_missing) {
      iv = NewInvertedIndex(Index_DocIdsOnly, sz);
      TrieMap_Add(idx->values, value, len, iv, NULL);
    }
  }
  return iv;
}

// Encode a single docId into a specific tag value
// Returns the number of bytes occupied by the encoded entry plus the size of
// the inverted index (if a new inverted index was created)
static inline size_t tagIndex_Put(TagIndex *idx, const char *value, size_t len, t_docId docId,
                                  bool hasFieldExpiration, IndexStats *stats, size_t *numRecords) {
  size_t sz;
  RSIndexResult rec = {.data.tag = RSResultData_Virtual, .docId = docId, .freq = 0,
                       .hasFieldExpiration = hasFieldExpiration, .yieldedValues = YieldedValues_New()};
  InvertedIndex *iv = TagIndex_OpenIndex(idx, value, len, CREATE_INDEX, &sz);
  uint32_t numDocs = InvertedIndex_NumDocs(iv);
  AddRecordOutcome r = InvertedIndex_WriteEntryGeneric(iv, &rec);
  if (InvertedIndex_NumDocs(iv) > numDocs) {
    (*numRecords)++;
  }
  IndexStats_BlockCountAdd(stats, r.blocks_added);
  return r.mem_growth + sz;
}

/* Memory-mode helper: write the per-tag inverted-index postings for `docId`.
 * `tagIndex_Put` also inserts the matching `InvertedIndex*` into `idx->values`
 * if it is not already there. */
static void TagIndex_WritePostings(TagIndex *idx, const char **values, size_t n,
                                     t_docId docId, bool hasFieldExpiration, IndexStats *stats) {
  if (!values) return;
  size_t numRecords = 0;
  for (size_t ii = 0; ii < n; ++ii) {
    const char *tok = values[ii];
    if (tok) {
      stats->invertedSize +=
          tagIndex_Put(idx, tok, strlen(tok), docId, hasFieldExpiration, stats, &numRecords);
    }
  }
  stats->numRecords += numRecords;
}

static void *tagIndex_AddCount(void *oldValue, void *newValue) {
  return (void *)((uintptr_t)oldValue + (uintptr_t)newValue);
}

static void *tagIndex_SubtractCount(void *oldValue, void *newValue) {
  RS_ASSERT((uintptr_t)newValue <= (uintptr_t)oldValue);
  return (void *)((uintptr_t)oldValue - (uintptr_t)newValue);
}

static void tagIndex_FreeCount(void *value) {
}

void TagIndex_Commit(TagIndex *idx, const char **values, size_t n, IndexStats *stats) {
  if (!values) return;
  size_t numRecords = 0;
  for (size_t ii = 0; ii < n; ++ii) {
    const char *tok = values[ii];
    if (!tok) continue;
    numRecords++;
    size_t len = strlen(tok);
    if (idx->diskSpec) {
      TrieMap_Add(idx->values, tok, len, (void *)(uintptr_t)1, tagIndex_AddCount);
    }
    if (idx->suffix && (*tok != '\0')) {
      addSuffixTrieMap(idx->suffix, tok, len);
    }
  }
  if (idx->diskSpec) {
    stats->numRecords += numRecords;
  }
}

/* Phase 1 (index) for a vector of pre-processed tags. Writes the per-tag
 * postings only — the matching trie / suffix-trie / `numRecords` updates run
 * later from `tagApplier` via `TagIndex_Commit`.
 *
 * In disk mode the postings are staged onto `batch` (committed by
 * `commitDocument`). In memory mode they are written inline into the per-tag
 * `InvertedIndex` and `batch` is ignored. */
bool TagIndex_Index(RedisModuleCtx *ctx, TagIndex *idx, const TagIndexIndexCtx *indexCtx) {
  RS_LOG_ASSERT(indexCtx, "TagIndex_Index requires an indexing context");
  if (idx->diskSpec) {
    if (!indexCtx->values) return true;
    return SearchDisk_IndexTags(ctx, idx->diskSpec, indexCtx->batch, indexCtx->values, indexCtx->n,
                                indexCtx->docId, idx->fieldIndex);
  }
  TagIndex_WritePostings(idx, indexCtx->values, indexCtx->n, indexCtx->docId,
                         indexCtx->hasFieldExpiration, indexCtx->stats);
  return true;
}

static QueryIterator *TagIndex_GetReader(const TagIndex *idx, const RedisSearchCtx *sctx,
                                         InvertedIndex *iv, const char *value, size_t len,
                                         int yieldRequestIdx, int yieldTagTermValueIdx,
                                         double weight, t_fieldIndex fieldIndex) {
  RSToken tok = {.str = (char *)value, .len = len};
  RSQueryTerm *t = NewQueryTermWithYieldTarget(&tok, 0, yieldRequestIdx, yieldTagTermValueIdx);
  FieldMaskOrIndex fieldMaskOrIndex = {.index_tag = FieldMaskOrIndex_Index, .index = fieldIndex};
  return NewInvIndIterator_TagQuery(iv, idx, sctx, fieldMaskOrIndex, t, weight);
}

/* Open an index reader to iterate a tag index for a specific tag. Used at query evaluation time.
 * Returns NULL if there is no such tag in the index. On a disk-index creation failure, returns
 * NULL and populates `status` (when non-null) with the cause. */
QueryIterator *TagIndex_OpenReader(TagIndex *idx, const RedisSearchCtx *sctx, const char *value,
                                   size_t len, void *trieValue, int yieldRequestIdx,
                                   int yieldTagTermValueIdx, double weight, t_fieldIndex fieldIndex,
                                   QueryError *status) {
  if (!idx) {
    return NULL;
  }

  void *entry = trieValue;
  if (!entry) {
    entry = idx->diskSpec && len > UINT16_MAX ? TRIEMAP_NOTFOUND : TrieMap_Find(idx->values, value, len);
  }

  if (idx->diskSpec) {
    size_t numDocs = entry == TRIEMAP_NOTFOUND ? 0 : (uintptr_t)entry;
    RSToken tok = {.str = (char *)value, .len = len};
    return SearchDisk_NewTagIterator(idx->diskSpec, sctx, &tok, yieldRequestIdx,
                                     yieldTagTermValueIdx, fieldIndex, weight, numDocs, status);
  }

  InvertedIndex *iv = entry;
  if (iv == TRIEMAP_NOTFOUND || !iv || InvertedIndex_NumDocs(iv) == 0) {
    return NULL;
  }
  return TagIndex_GetReader(idx, sctx, iv, value, len, yieldRequestIdx, yieldTagTermValueIdx,
                            weight, fieldIndex);
}

/* Open the tag index, returning NULL if it doesn't exist. */
TagIndex *TagIndex_Open(const FieldSpec *spec) {
  RS_ASSERT(FIELD_IS(spec, INDEXFLD_T_TAG));
  return spec->tagOpts.tagIndex;
}

/* Open the tag index, creating it if it doesn't exist. */
TagIndex *TagIndex_Ensure(FieldSpec *spec, RedisSearchDiskIndexSpec *diskSpec, bool withSuffix) {
  RS_ASSERT(FIELD_IS(spec, INDEXFLD_T_TAG));
  if (!spec->tagOpts.tagIndex) {
    spec->tagOpts.tagIndex = NewTagIndex(diskSpec, spec->index, withSuffix);
  } else if (diskSpec) {
    TagIndex *idx = spec->tagOpts.tagIndex;
    RS_ASSERT(idx->valuesAreCounts);
    RS_ASSERT(!idx->diskSpec || idx->diskSpec == diskSpec);
    idx->diskSpec = diskSpec;
    idx->fieldIndex = spec->index;
  }
  return spec->tagOpts.tagIndex;
}

uint32_t TagIndex_GetId(const TagIndex *idx) {
  return idx->uniqueId;
}

bool TagIndex_HasSuffix(const TagIndex *idx) {
  return idx->suffix != NULL;
}

bool TagIndex_HasDiskSpec(const TagIndex *idx) {
  return idx->diskSpec != NULL;
}

TrieMapIterator *TagIndex_IterateValues(const TagIndex *idx) {
  return TrieMap_Iterate(idx->values);
}

size_t TagIndex_NUniqueValues(const TagIndex *idx) {
  return TrieMap_NUniqueKeys(idx->values);
}

int TagIndex_DeleteTagValue(TagIndex *idx, const char *tagVal, size_t tagValLen) {
  return TrieMap_Delete(idx->values, tagVal, tagValLen,
                        idx->valuesAreCounts ? tagIndex_FreeCount : (freeCB)InvertedIndex_Free);
}

bool TagIndex_DecrementValueCount(TagIndex *idx, const char *tag, size_t len, size_t count) {
  RS_ASSERT(idx->diskSpec);
  RS_ASSERT(count > 0);
  int added = TrieMap_Add(idx->values, tag, len, (void *)(uintptr_t)count, tagIndex_SubtractCount);
  RS_ASSERT(!added);
  if (TrieMap_Find(idx->values, tag, len) != NULL) {
    return false;
  }
  TrieMap_Delete(idx->values, tag, len, tagIndex_FreeCount);
  if (idx->suffix && len) {
    TagIndex_DeleteTagSuffix(idx, tag, len);
  }
  return true;
}

void TagIndex_DeleteTagSuffix(TagIndex *idx, const char *tagVal, size_t tagValLen) {
  deleteSuffixTrieMap(idx->suffix, tagVal, tagValLen);
}

TrieMapIterator *TagIndex_IterateSuffix(const TagIndex *idx) {
  return idx->suffix ? TrieMap_Iterate(idx->suffix) : NULL;
}

/* Return a list of list of terms which match the suffix or contains term or NULL */
arrayof(char **)
    TagIndex_GetSuffixMatches(const TagIndex *idx, const char *str, uint32_t len, bool prefix,
                              const QueryRequestLimits *limits) {
  return idx->suffix ? GetList_SuffixTrieMap(idx->suffix, str, len, prefix, limits) : NULL;
}

arrayof(char *)
    TagIndex_GetSuffixWildcardMatches(const TagIndex *idx, const char *pattern, uint32_t len,
                                      long long maxPrefixExpansions, const QueryRequestLimits *limits) {
  return idx->suffix ? GetList_SuffixTrieMap_Wildcard(idx->suffix, pattern, len, maxPrefixExpansions, limits) : NULL;
}

/* Serialize all the tags in the index to the redis client */
void TagIndex_SerializeValues(TagIndex *idx, RedisModuleCtx *ctx) {
  TrieMapIterator *it = TagIndex_IterateValues(idx);

  char *str;
  tm_len_t slen;
  void *ptr;
  RedisModule_ReplyWithSet(ctx, REDISMODULE_POSTPONED_LEN);
  long long count = 0;
  while (TrieMapIterator_Next(it, &str, &slen, &ptr)) {
    ++count;
    RedisModule_ReplyWithStringBuffer(ctx, str, slen);
  }

  RedisModule_ReplySetSetLength(ctx, count);

  TrieMapIterator_Free(it);
}

void TagIndex_RdbSave(RedisModuleIO *rdb, const TagIndex *idx) {
  if (!idx) {
    RedisModule_SaveUnsigned(rdb, 0);
    return;
  }
  RS_ASSERT(idx->valuesAreCounts);
  TrieMap_RdbSave(rdb, idx->values);
}

TagIndex *TagIndex_RdbLoad(RedisModuleIO *rdb, t_fieldIndex fieldIndex, bool withSuffix) {
  TrieMap *values = TrieMap_RdbLoad(rdb);
  if (!values) return NULL;
  TagIndex *idx = NewTagIndex(NULL, fieldIndex, withSuffix);
  TrieMap_Free(idx->values, tagIndex_FreeCount);
  idx->values = values;
  idx->valuesAreCounts = true;
  if (idx->suffix) {
    TrieMapIterator *iter = TrieMap_Iterate(values);
    char *tag;
    tm_len_t len;
    void *count;
    while (TrieMapIterator_Next(iter, &tag, &len, &count)) {
      if (len) addSuffixTrieMap(idx->suffix, tag, len);
    }
    TrieMapIterator_Free(iter);
  }
  return idx;
}

void TagIndex_Free(TagIndex *idx) {
  freeCB valueFree = idx->valuesAreCounts ? tagIndex_FreeCount : (freeCB)InvertedIndex_Free;
  TrieMap_Free(idx->values, valueFree);
  TrieMap_Free(idx->suffix, suffixTrieMap_freeCallback);
  rm_free(idx);
}

size_t TagIndex_GetOverhead(const FieldSpec *fs) {
  size_t overhead = 0;
  TagIndex *idx = TagIndex_Open(fs);
  if (idx) {
    overhead = TrieMap_MemUsage(idx->values);     // Values' size are counted in stats.invertedSize
    if (idx->suffix) {
      overhead += TrieMap_MemUsage(idx->suffix);
    }
  }
  return overhead;
}
