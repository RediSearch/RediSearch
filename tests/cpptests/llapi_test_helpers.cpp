/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Implementations of the `RediSearch_*` helpers still needed by C++ tests.
// Lifted verbatim from the deleted `src/redisearch_api.c`, with only the
// references to the now-removed `Index_FromLLAPI` flag and
// `IndexSpec::getValue`/`getValueCtx` callback fields dropped.

#include "llapi_test_helpers.h"
#include "common.h"

#include "spec.h"
#include "field_spec.h"
#include "document.h"
#include "rmutil/rm_assert.h"
#include "util/dict.h"
#include "util/references.h"
#include "suffix.h"
#include "gc/index_gc.h"
#include "config.h"
#include "doc_table.h"
#include "gc/gc.h"
#include "obfuscation/hidden.h"

extern "C" {
#include "search_disk.h"
}

RefManager* RediSearch_CreateIndex(const char* name, const RSIndexOptions* options) {
  RSIndexOptions opts_s = {.gcPolicy = GC_POLICY_FORK, .stopwordsLen = -1};
  if (!options) {
    options = &opts_s;
  }
  IndexSpec* spec = NewIndexSpec(NewHiddenString(name, strlen(name), true));
  spec->own_ref = StrongRef_New(spec, (RefManager_Free)IndexSpec_Free);
  IndexSpec_MakeKeyless(spec);
  //TODO: Should not be supported for SearchDisk, but no way to return error in programmatic API
  spec->flags = (IndexFlags)(spec->flags | Index_Temporary);  // temporary is so that we will not use threads!!

  if (options->flags & RSIDXOPT_DOCTBLSIZE_UNLIMITED) {
    // Recreate the still-empty table with no bucket limit, keeping its deletion tracking.
    const bool trackDeleted = DocTable_DeletedDocs(&spec->docs) != NULL;
    DocTable_Free(&spec->docs);
    spec->docs = NewDocTable(INITIAL_DOC_TABLE_SIZE, DOCID_MAX, trackDeleted);
  }
  if (options->gcPolicy != GC_POLICY_NONE) {
    spec->gc = GCContext_CreateGC(spec->own_ref, options->gcPolicy);
    GCContext_Start(spec->gc);
  }
  if (options->stopwordsLen != -1) {
    // replace default list which is a global so no need to free anything.
    ArgsCursor cursor;
    ArgsCursor_InitCString(&cursor, (const char **)options->stopwords, options->stopwordsLen);
    spec->stopwords = NewStopWordListAC(&cursor);
  }
  return spec->own_ref.rm;
}

RSFieldID RediSearch_CreateField(RefManager* rm, const char* name, unsigned types,
                                 unsigned options) {
  RS_LOG_ASSERT(types, "types should not be RSFLDTYPE_DEFAULT");
  IndexSpec *sp = get_spec(rm);

  // TODO: add a function which can take both path and name
  FieldSpec* fs = IndexSpec_CreateField(sp, name, NULL);
  RS_LOG_ASSERT_FMT(fs, "Failed to create field %s", name);

  int numTypes = 0;
  if (types & RSFLDTYPE_FULLTEXT) {
    numTypes++;
    int txtId = IndexSpec_CreateTextId(sp, fs->index);
    if (txtId < 0) {
      return RSFIELD_INVALID;
    }
    fs->ftId = txtId;
    fs->types = (FieldType)(fs->types | INDEXFLD_T_FULLTEXT);
  }

  if (types & RSFLDTYPE_NUMERIC) {
    numTypes++;
    fs->types = (FieldType)(fs->types | INDEXFLD_T_NUMERIC);
  }
  if (types & RSFLDTYPE_GEO) {
    fs->types = (FieldType)(fs->types | INDEXFLD_T_GEO);
    numTypes++;
  }
  if (types & RSFLDTYPE_VECTOR) {
    fs->types = (FieldType)(fs->types | INDEXFLD_T_VECTOR);
    numTypes++;
  }
  if (types & RSFLDTYPE_TAG) {
    fs->types = (FieldType)(fs->types | INDEXFLD_T_TAG);
    numTypes++;
  }

  if (numTypes > 1) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_Dynamic);
  }

  if (options & RSFLDOPT_NOINDEX) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_NotIndexable);
  }
  if (options & RSFLDOPT_SORTABLE) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_Sortable);
    fs->sortIdx = sp->numSortableFields++;
  }
  if (options & RSFLDOPT_TXTNOSTEM) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_NoStemming);
  }
  if (options & RSFLDOPT_TXTPHONETIC) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_Phonetics);
    sp->flags = (IndexFlags)(sp->flags | Index_HasPhonetic);
  }
  if (options & RSFLDOPT_WITHSUFFIXTRIE) {
    fs->options = (FieldSpecOptions)(fs->options | FieldSpec_WithSuffixTrie);
    if (fs->types == INDEXFLD_T_FULLTEXT) {
      sp->suffixMask |= FIELD_BIT(fs);
      if (!sp->suffix) {
        sp->suffix = NewTrie(suffixTrie_freeCallback, Trie_Sort_Lex);
        sp->flags = (IndexFlags)(sp->flags | Index_HasSuffixTrie);
      }
    }
  }

  return fs->index;
}

int RediSearch_DeleteDocument(RefManager* rm, const void* docKey, size_t len) {
  RS_ASSERT(!SearchDisk_IsEnabled());
  IndexSpec* sp = get_spec(rm);
  DocTable* dt = &sp->docs;

  // The in-memory DocTable no longer holds a key -> docId trie (that mapping
  // lives on the Redis key as DocIdMeta). This test helper does not go through
  // the Redis keyspace, so resolve the key by scanning the table's DMDs.
  struct KeySearch {
    const void* key;
    size_t len;
    t_docId id;
  } search = {docKey, len, 0};
  DocTable_VisitBuckets(
      dt, 0, SIZE_MAX,
      [](void* ctx, const RSDocumentMetadata* dmd) {
        KeySearch* search = static_cast<KeySearch*>(ctx);
        if (search->id == 0 && sdslen(dmd->keyPtr) == search->len &&
            memcmp(dmd->keyPtr, search->key, search->len) == 0) {
          search->id = dmd->id;
        }
      },
      &search);
  const t_docId id = search.id;
  if (id == 0) {
    return REDISMODULE_ERR;
  }

  RSDocumentMetadata* md = DocTable_DeleteById(dt, id);
  if (!md) {
    return REDISMODULE_ERR;
  }
  RS_LOG_ASSERT(sp->stats.scoring.numDocuments > 0, "numDocuments cannot be negative");
  sp->stats.scoring.numDocuments--;
  RS_LOG_ASSERT(sp->stats.scoring.totalDocsLen >= md->docLen, "totalDocsLen is smaller than md->docLen");
  sp->stats.scoring.totalDocsLen -= md->docLen;
  DMD_Return(md);
  if (sp->gc) {
    GCContext_OnDelete(sp->gc);
  }
  return REDISMODULE_OK;
}

const char *RediSearch_HiddenStringGet(const HiddenString* value) {
  return HiddenString_GetUnsafe(value, NULL);
}
