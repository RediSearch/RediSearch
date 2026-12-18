/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "hiredis/hiredis.h"
#include "redismodule.h"

#ifdef __cplusplus
extern "C" {
#endif

/* The server's TLS client files, copied out of its config so they outlive the GIL. */
typedef struct TLSClientConfig TLSClientConfig;

/* Reads the TLS client files from the server's config. Call it under the GIL. Returns NULL when
 * the key, certificate or CA file is not set. */
TLSClientConfig *TLSClientConfig_Read(RedisModuleCtx *ctx);

void TLSClientConfig_Free(TLSClientConfig *config);

/* Binds TLS built from `config` to the connected context `c` and completes the handshake. Needs
 * no GIL. On failure `*error` describes it and the caller still owns `c`. */
int TLSClient_Bind(redisContext *c, const TLSClientConfig *config, const char **error);

#ifdef __cplusplus
}
#endif
