/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <aggregate/reducer.h>

#include "reducers_ffi.h"
#include "util/dict/dict.h"
#include "value_ffi.h"

static uint64_t hashFunction_RSValue(const void *key) {
  return RSValue_Hash(key, 0);
}
static void *dup_RSValue(void *p, const void *key) {
  return RSValue_IncrRef((RSValue *)key);
}
static int compare_RSValue(void *privdata, const void *key1, const void *key2) {
  return RSValue_Equal(key1, key2, NULL);
}
static void destructor_RSValue(void *privdata, void *key) {
  RSValue_DecrRef((RSValue *)key);
}

dictType dictTypeRSValueSet = {
  .hashFunction = hashFunction_RSValue,
  .keyDup = dup_RSValue,
  .valDup = NULL,
  .keyCompare = compare_RSValue,
  .keyDestructor = destructor_RSValue,
  .valDestructor = NULL,
};

Reducer *RDCRToList_New(const ReducerOptions *opts) {
  const RLookupKey *srckey;
  if (!ReducerOptions_GetKey(opts, &srckey)) {
    return NULL;
  }
  return ToListReducer_Create(srckey);
}
