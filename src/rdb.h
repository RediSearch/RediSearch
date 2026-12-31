/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once
#include <stdbool.h>
#include <stddef.h>
#include "redismodule.h"

// A string saved with its terminating NUL is malformed when its saved bytes are empty or do not end
// in NUL. Returns false for such a buffer; otherwise drops the NUL from *len and returns true. The
// length is what callers must use: the string may hold interior NULs, which strlen would stop at.
static inline bool savedCStringLength(const char *buf, size_t *len) {
  if (*len == 0 || buf[*len - 1] != '\0') {
    return false;
  }
  --*len;
  return true;
}

// For rdb short read

// Load a string saved with its terminating NUL into an rm_malloc'd copy, and set *len to its length
// without that NUL. The bytes come from RDB or RESTORE input, so a value that is empty or does not
// end in NUL is malformed: it runs cleanup_exp, as a short read does, rather than asserting.
#define LoadStringBufferAlloc_IOErrors(rdb, ptr, len, cleanup_exp) \
  do {                                                             \
    size_t tmp_len;                                                \
    size_t *tmp_len_ptr = len ? len : &tmp_len;                    \
    char *oldbuf = RedisModule_LoadStringBuffer(rdb, tmp_len_ptr); \
    if (RedisModule_IsIOError(rdb)) {                              \
      cleanup_exp;                                                 \
    }                                                              \
    RS_ASSERT(oldbuf);                                             \
    if (*tmp_len_ptr == 0 || oldbuf[*tmp_len_ptr - 1] != '\0') {   \
      RedisModule_Free(oldbuf);                                    \
      cleanup_exp;                                                 \
    }                                                              \
    ptr = rm_malloc(*tmp_len_ptr);                                 \
    memcpy(ptr, oldbuf, *tmp_len_ptr);                             \
    *tmp_len_ptr -= 1;                                             \
    RedisModule_Free(oldbuf);                                      \
  } while (0)

#define LoadStringBuffer_IOError(rdb, len_ptr, cleanup_exp)     \
  ({                                                            \
    char *res = RedisModule_LoadStringBuffer((rdb), (len_ptr)); \
    if (RedisModule_IsIOError(rdb)) {                           \
      cleanup_exp;                                              \
    }                                                           \
    (res);                                                      \
  })

#define LoadUnsigned_IOError(rdb, cleanup_exp)      \
  ({                                                \
    uint64_t res = RedisModule_LoadUnsigned((rdb)); \
    if (RedisModule_IsIOError(rdb)) {               \
      cleanup_exp;                                  \
    }                                               \
    (res);                                          \
  })

#define LoadSigned_IOError(rdb, cleanup_exp)     \
  ({                                             \
    int64_t res = RedisModule_LoadSigned((rdb)); \
    if (RedisModule_IsIOError(rdb)) {            \
      cleanup_exp;                               \
    }                                            \
    (res);                                       \
  })

#define LoadDouble_IOError(rdb, cleanup_exp)    \
  ({                                            \
    double res = RedisModule_LoadDouble((rdb)); \
    if (RedisModule_IsIOError(rdb)) {           \
      cleanup_exp;                              \
    }                                           \
    (res);                                      \
  })
