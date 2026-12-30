/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "hybrid_executor.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"

#include <stdatomic.h>

typedef struct {
  atomic_size_t next;
  size_t children;
  atomic_size_t remaining;
  atomic_size_t tickets;
  void (*runChild)(void *, size_t);
  void (*finish)(void *);
  void *ctx;
} HybridTickets;

static void releaseTickets(HybridTickets *group, size_t count) {
  // Each runner releases its last access here. The final release acquires all prior ones
  // before freeing the group, including when the caller returns rejected tickets in bulk.
  size_t previous = atomic_fetch_sub_explicit(&group->tickets, count, memory_order_acq_rel);
  RS_ASSERT(previous >= count);
  if (previous == count) rm_free(group);
}

static size_t claimChild(HybridTickets *group) {
  // Submission publishes the group. This counter only assigns ordinals and stops at children
  // so late tickets cannot wrap it or touch a request that finish has already freed.
  size_t child = atomic_load_explicit(&group->next, memory_order_relaxed);
  while (child < group->children &&
         !atomic_compare_exchange_weak_explicit(&group->next, &child, child + 1,
                                                memory_order_relaxed, memory_order_relaxed)) {
    // A failed exchange refreshes child.
  }
  return child;
}

static void runClaimedChild(HybridTickets *group, size_t child) {
  for (; child < group->children; child = claimChild(group)) {
    group->runChild(group->ctx, child);

    // Publish each child's results. The last decrement acquires the preceding releases
    // so finish sees every result and can immediately destroy ctx.
    if (atomic_fetch_sub_explicit(&group->remaining, 1, memory_order_acq_rel) == 1) {
      group->finish(group->ctx);
      return;
    }
  }
}

static void runTicket(void *data) {
  HybridTickets *group = data;
  runClaimedChild(group, claimChild(group));
  releaseTickets(group, 1);
}

void HybridExecutor_Run(size_t children, size_t runners, HybridSubmitTicket submit, void *pool,
                        void (*runChild)(void *, size_t), void (*finish)(void *), void *ctx) {
  RS_ASSERT_ALWAYS(children > 0);
  if (runners > children) runners = children;
  if (runners <= 1) {
    for (size_t i = 0; i < children; ++i) runChild(ctx, i);
    finish(ctx);
    return;
  }

  // Reserve child zero for the caller so the request survives until submission is over.
  HybridTickets *group = rm_new(HybridTickets);
  atomic_init(&group->next, 1);
  atomic_init(&group->remaining, children);
  atomic_init(&group->tickets, runners);
  group->children = children;
  group->runChild = runChild;
  group->finish = finish;
  group->ctx = ctx;

  // Rejected tickets stay with the caller until its reserved child has finished.
  size_t callerTickets = 1;
  for (size_t i = 1; i < runners; ++i) {
    if (submit(pool, runTicket, group) != 0) ++callerTickets;
  }
  runClaimedChild(group, 0);
  releaseTickets(group, callerTickets);
}
