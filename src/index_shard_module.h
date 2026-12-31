/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "module.h"

int IndexShard_RegisterTypesAndLoadingEvents(RedisModuleCtx *ctx);
int IndexShard_RegisterDropCommands(RedisModuleCtx *ctx, bool proxy_coord);

int IndexShard_RegisterCursorCommands(RedisModuleCtx *ctx, RedisModuleCommand *command);
int RegisterRestoreIfNxCommands(RedisModuleCtx *ctx, RedisModuleCommand *command);

int AliasAddCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AliasAddCommandIfNX(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AliasDelCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AliasDelIfExCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AliasListCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AliasUpdateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AlterIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int AlterIndexIfNXCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int CreateIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int CreateIndexIfNotExistsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DeleteCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int GetDocumentsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int GetSingleDocumentCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int IndexListInternal(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int QueryExplainCLICommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int QueryExplainCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSClientHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSProfileCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSShardedHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int SynAddCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int SynDumpCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int SynUpdateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int TagValsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
