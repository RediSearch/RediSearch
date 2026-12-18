/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "disk_asm_replica_wait.h"

#include <arpa/inet.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/time.h>

#include "commands.h"
#include "config.h"
#include "coord/rmr/conn.h"
#include "hiredis/hiredis.h"
#include "module.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "tls_client.h"

#define ROUND_PERIOD_MS 100
#define REPLICA_IO_TIMEOUT_MS 1000

typedef enum {
  REPLICA_PENDING,
  REPLICA_DONE,
  REPLICA_FAILED,
  REPLICA_UNREACHABLE,
} ReplicaAnswer;

typedef struct {
  char id[REDISMODULE_NODE_ID_LEN + 1];
  char ip[INET6_ADDRSTRLEN];
  int port;
  ReplicaAnswer answer;
  // Why the replica is unreachable.
  char error[128];
} ReplicaTarget;

// Shared by the wait and its poll thread; whichever lets go last frees it, under the GIL.
typedef struct {
  char *taskId;
  char *secret;
  size_t secretLen;
  bool tls;
  TLSClientConfig *tlsConfig;
  ReplicaTarget *targets;
  size_t numTargets;
  uint64_t forksAtStart;
  bool finished;
  bool orphaned;
} PollRound;

struct DiskASMReplicaWait {
  char *taskId;
  DiskASMReplicaWaitCB cb;
  void *privdata;
  RedisModuleTimerID timer;
  PollRound *round;
  DiskASMReplicaWaitStats stats;
};

static uint64_t forkCount = 0;

void DiskASMReplicaWait_OnForkChild(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                    void *data) {
  REDISMODULE_NOT_USED(ctx);
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(data);
  if (subevent == REDISMODULE_SUBEVENT_FORK_CHILD_BORN) forkCount++;
}

static void roundFree(PollRound *round) {
  rm_free(round->taskId);
  rm_free(round->secret);
  TLSClientConfig_Free(round->tlsConfig);
  rm_free(round->targets);
  rm_free(round);
}

// The replicas the cluster config lists for this node.
static ReplicaTarget *listReplicas(RedisModuleCtx *ctx, size_t *count) {
  *count = 0;
  const char *myId = RedisModule_GetMyClusterID();
  size_t numNodes = 0;
  char **nodeIds = RedisModule_GetClusterNodesList(ctx, &numNodes);
  if (!nodeIds) return NULL;
  ReplicaTarget *targets = rm_calloc(numNodes ? numNodes : 1, sizeof(*targets));
  for (size_t i = 0; i < numNodes; i++) {
    char masterId[REDISMODULE_NODE_ID_LEN] = {0};
    int flags = 0;
    ReplicaTarget *t = &targets[*count];
    if (RedisModule_GetClusterNodeInfo(ctx, nodeIds[i], t->ip, masterId, &t->port, &flags) !=
        REDISMODULE_OK) {
      continue;
    }
    if ((flags & (REDISMODULE_NODE_MASTER | REDISMODULE_NODE_MYSELF)) ||
        memcmp(masterId, myId, REDISMODULE_NODE_ID_LEN) != 0) {
      continue;
    }
    memcpy(t->id, nodeIds[i], REDISMODULE_NODE_ID_LEN);
    t->id[REDISMODULE_NODE_ID_LEN] = '\0';
    (*count)++;
  }
  RedisModule_FreeClusterNodesList(nodeIds);
  return targets;
}

static ReplicaAnswer unreachable(ReplicaTarget *t, const char *what, const char *why) {
  snprintf(t->error, sizeof(t->error), "%s: %s", what, why ? why : "unknown error");
  return REPLICA_UNREACHABLE;
}

static ReplicaAnswer askReplica(const PollRound *round, ReplicaTarget *t) {
  const struct timeval timeout = {.tv_sec = REPLICA_IO_TIMEOUT_MS / 1000,
                                  .tv_usec = (REPLICA_IO_TIMEOUT_MS % 1000) * 1000};
  redisContext *c = redisConnectWithTimeout(t->ip, t->port, timeout);
  if (!c || c->err) {
    ReplicaAnswer answer = unreachable(t, "connect", c ? c->errstr : "out of memory");
    if (c) redisFree(c);
    return answer;
  }
  redisSetTimeout(c, timeout);
  ReplicaAnswer answer = REPLICA_PENDING;
  redisReply *reply = NULL;
  if (round->tls) {
    const char *error = "the TLS key, certificate or CA file is not set";
    if (!round->tlsConfig || TLSClient_Bind(c, round->tlsConfig, &error) != REDIS_OK) {
      answer = unreachable(t, "TLS", error);
      goto done;
    }
  }
  if (round->secret) {
    reply = redisCommand(c, "AUTH %s %b", INTERNALAUTH_USERNAME, round->secret, round->secretLen);
    if (!reply || reply->type == REDIS_REPLY_ERROR) {
      answer = unreachable(t, "AUTH", reply ? reply->str : c->errstr);
      goto done;
    }
    freeReplyObject(reply);
  }
  reply = redisCommand(c, RS_ASM_REBUILD_STATUS_CMD " %s", round->taskId);
  if (!reply) {
    answer = unreachable(t, RS_ASM_REBUILD_STATUS_CMD, c->errstr);
    goto done;
  }
  if (reply->type != REDIS_REPLY_ARRAY || reply->elements != 2 ||
      reply->element[0]->type != REDIS_REPLY_STRING ||
      reply->element[1]->type != REDIS_REPLY_STRING) {
    answer = unreachable(t, RS_ASM_REBUILD_STATUS_CMD,
                         reply->type == REDIS_REPLY_ERROR ? reply->str : "unexpected reply");
    goto done;
  }
  // A node now at this address that is not the replica answers for itself, not for it.
  if (strcmp(reply->element[0]->str, t->id) != 0) {
    answer = unreachable(t, RS_ASM_REBUILD_STATUS_CMD, "another node answers at its address");
    goto done;
  }
  if (!strcmp(reply->element[1]->str, "done")) {
    answer = REPLICA_DONE;
  } else if (!strcmp(reply->element[1]->str, "failed")) {
    answer = REPLICA_FAILED;
  }
done:
  if (reply) freeReplyObject(reply);
  redisFree(c);
  return answer;
}

static void *pollThread(void *arg) {
  PollRound *round = arg;
  for (size_t i = 0; i < round->numTargets; i++) {
    round->targets[i].answer = askReplica(round, &round->targets[i]);
  }
  RedisModule_ThreadSafeContextLock(RSDummyContext);
  round->finished = true;
  bool orphaned = round->orphaned;
  RedisModule_ThreadSafeContextUnlock(RSDummyContext);
  if (orphaned) roundFree(round);
  return NULL;
}

static PollRound *startRound(RedisModuleCtx *ctx, DiskASMReplicaWait *wait) {
  PollRound *round = rm_calloc(1, sizeof(*round));
  round->taskId = rm_strdup(wait->taskId);
  round->forksAtStart = forkCount;
  // The cluster config gives each node's TLS port when the cluster bus and its ports use TLS.
  round->tls = getRedisConfigBool(ctx, "tls-cluster", false);
  if (round->tls) round->tlsConfig = TLSClientConfig_Read(ctx);
  round->targets = listReplicas(ctx, &round->numTargets);
  size_t len = 0;
  const char *secret = RedisModule_GetInternalSecret(ctx, &len);
  if (secret) {
    round->secret = rm_malloc(len);
    memcpy(round->secret, secret, len);
    round->secretLen = len;
  }
  wait->stats.rounds++;
  if (round->numTargets == 0) {
    round->finished = true;
    return round;
  }
  pthread_t tid;
  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
  if (pthread_create(&tid, &attr, pollThread, round) != 0) {
    // Every replica stays pending, and the next round retries.
    round->finished = true;
  }
  pthread_attr_destroy(&attr);
  return round;
}

static unsigned long long connectedReplicas(RedisModuleCtx *ctx) {
  RedisModuleServerInfoData *info = RedisModule_GetServerInfo(ctx, "replication");
  unsigned long long n = RedisModule_ServerInfoGetFieldUnsigned(info, "connected_slaves", NULL);
  RedisModule_FreeServerInfo(ctx, info);
  return n;
}

static bool isTarget(const PollRound *round, const char *id) {
  for (size_t i = 0; i < round->numTargets; i++) {
    if (!strcmp(round->targets[i].id, id)) return true;
  }
  return false;
}

// Whether the round settles the wait, and how.
static bool evaluateRound(RedisModuleCtx *ctx, DiskASMReplicaWait *wait,
                          DiskASMReplicaWaitOutcome *outcome) {
  PollRound *round = wait->round;
  size_t done = 0;
  for (size_t i = 0; i < round->numTargets; i++) {
    const ReplicaTarget *t = &round->targets[i];
    if (t->answer == REPLICA_FAILED) {
      RedisModule_Log(ctx, "warning", "ASM import %s: replica %s failed to rebuild the slots",
                      wait->taskId, t->id);
      *outcome = DISK_ASM_REPLICA_FAILED;
      return true;
    }
    if (t->answer == REPLICA_UNREACHABLE) {
      RedisModule_Log(ctx, "warning", "ASM import %s: cannot ask replica %s (%s:%d): %s",
                      wait->taskId, t->id, t->ip, t->port, t->error);
      *outcome = DISK_ASM_REPLICA_UNREACHABLE;
      return true;
    }
    done += t->answer == REPLICA_DONE;
  }
  wait->stats.replicas = round->numTargets;
  wait->stats.done = done;
  if (done != round->numTargets || forkCount != round->forksAtStart) return false;
  size_t numNow = 0;
  ReplicaTarget *now = listReplicas(ctx, &numNow);
  bool joined = false;
  for (size_t i = 0; i < numNow && !joined; i++) {
    joined = !isTarget(round, now[i].id);
  }
  rm_free(now);
  // A replica's master link comes up before the cluster config names its master.
  if (joined || connectedReplicas(ctx) > round->numTargets) return false;
  *outcome = DISK_ASM_REPLICAS_REBUILT;
  return true;
}

static void tick(RedisModuleCtx *ctx, void *privdata) {
  DiskASMReplicaWait *wait = privdata;
  wait->timer = 0;
  if (wait->round && wait->round->finished) {
    DiskASMReplicaWaitOutcome outcome;
    bool settled = evaluateRound(ctx, wait, &outcome);
    roundFree(wait->round);
    wait->round = NULL;
    if (settled) {
      RedisModule_Log(ctx, "notice",
                      "ASM import %s: replica wait ended after %zu rounds (%zu replicas)",
                      wait->taskId, wait->stats.rounds, wait->stats.replicas);
      DiskASMReplicaWaitCB cb = wait->cb;
      void *pd = wait->privdata;
      DiskASMReplicaWaitStats stats = wait->stats;
      rm_free(wait->taskId);
      rm_free(wait);
      cb(outcome, &stats, pd);
      return;
    }
  }
  if (!wait->round) {
    wait->round = startRound(ctx, wait);
  }
  wait->timer = RedisModule_CreateTimer(ctx, wait->round->finished ? 0 : ROUND_PERIOD_MS, tick, wait);
}

DiskASMReplicaWait *DiskASMReplicaWait_Start(const char *taskId, DiskASMReplicaWaitCB cb,
                                             void *privdata) {
  DiskASMReplicaWait *wait = rm_calloc(1, sizeof(*wait));
  wait->taskId = rm_strdup(taskId);
  wait->cb = cb;
  wait->privdata = privdata;
  wait->round = startRound(RSDummyContext, wait);
  wait->timer = RedisModule_CreateTimer(RSDummyContext, wait->round->finished ? 0 : ROUND_PERIOD_MS,
                                        tick, wait);
  return wait;
}

void DiskASMReplicaWait_Cancel(DiskASMReplicaWait *wait) {
  if (wait->timer) RedisModule_StopTimer(RSDummyContext, wait->timer, NULL);
  if (wait->round) {
    if (wait->round->finished) {
      roundFree(wait->round);
    } else {
      wait->round->orphaned = true;
    }
  }
  rm_free(wait->taskId);
  rm_free(wait);
}

const DiskASMReplicaWaitStats *DiskASMReplicaWait_Stats(const DiskASMReplicaWait *wait) {
  return &wait->stats;
}
