# Tasks: per-index GC settings

Each top-level task is one PR and matches a Jira task under
[MOD-19815](https://redislabs.atlassian.net/browse/MOD-19815). Order: 0 and 1 can start
in parallel. 2 needs 0, for the fingerprint decision. Whichever of 1 and 2 merges second
connects the arm-time interval read to the effective-value lookup (2.2). 3 needs 1 and
2; 4 needs 3. 5 needs 3, and Product sign-off (0.5) before it merges; whichever of 4
and 5 merges second adds the ratio names to FT.INFO (5.4). 5 can be dropped or shipped
in a later release without changing 1–4, because the RDB block (2.4) already takes new
settings without a version bump. Phase 2: 6 needs 1–4 (and 5 for the ratio on disk); 7
needs 2 and 3, and its Flex path needs 6. 9 needs 1–5 merged on master.

## 0. Spec review ([MOD-20259](https://redislabs.atlassian.net/browse/MOD-20259))

- [ ] 0.1 Product sign-off on the user-facing behavior (Confluence §3)
- [ ] 0.2 Dev sign-off on this design and the open questions in `design.md`
- [x] 0.4 Sync MOD-19815, T0–T5 and the Confluence page with the review decisions
- [ ] 0.5 Product sign-off on T5 (decision 13)
- [x] 0.6 Note on MOD-20523 that a per-index policy is postponed, with the RDB and
      FT.INFO room this spec leaves for it
- [x] 0.7 Sync MOD-19815, T0–T7 and the Confluence page with the `CONFIG SET` syntax,
      the allowlist, the `INT_MAX` cap and the release-line decision

## 1. Scheduler ([MOD-20260](https://redislabs.atlassian.net/browse/MOD-20260), [#12234](https://github.com/RediSearch/RediSearch/pull/12234) on [#12236](https://github.com/RediSearch/RediSearch/pull/12236))

- [x] 1.1 Replace the dual use of `IndexGC.retryIntervalMs` with `IndexGCSchedState`,
      changed only by scheduled cycles: a failed fork sets it; a successful fork, a
      THREAD cycle and a cycle skipped by the threshold clear it
- [x] 1.2 Compute the next delay on the main thread when arming, from a `nextTimer`
      plan; remove `pendingIntervalMs`
- [x] 1.3 Keep today's jitter rules, drawn on each arm (none for in-memory THREAD);
      saturate delays and arm no GC timer for longer than `INT_MAX` ms; keep stepped
      re-arming for TEMPORARY expiry only; record in `GCContext` the plan each timer was
      armed with
- [x] 1.4 Add `GCContext_OnIntervalChanged`: when a run-interval timer is waiting and the
      effective interval differs from its armed interval, disarm it and arm it again
      from now; never queue a run; no-op otherwise and for a NULL context
- [x] 1.5 C++ unit tests: saturation, the `INT_MAX` ms cap with and without jitter,
      restart when the effective interval differs from the armed one and no restart when
      it doesn't, the restart as a no-op in each no-timer state, on a retry timer and for
      NULL, forced runs leaving the scheduling state alone, a threshold-skipped cycle
      after a failed fork and a THREAD cycle arming with the run interval; run under
      UBSan if practical (not run)
- [x] 1.6 Flow tests: an idle index below the threshold picks up a new global interval
      within one old period; a change in the capture-to-drain window
      (`SYNC_POINT_GC_BEFORE_REARM_POST`) takes effect on the next arm; a forced fork
      that fails leaves the run-interval timer; fork-failure retry still uses
      `search-fork-gc-retry-interval`; an interval above the cap arms for `INT_MAX` ms
- [x] 1.7 The existing `test_gc.py`, `test_gc_thread.py` scheduling tests and the disk GC
      tests pass unchanged

## 2. Storage, queue-time threshold copy, RDB ([MOD-20261](https://redislabs.atlassian.net/browse/MOD-20261), [#12345](https://github.com/RediSearch/RediSearch/pull/12345))

- [x] 2.1 Add the allowlist table (name, range, RDB id, the global it falls back to,
      which GC reads it), `IndexSpec.gcSettings` (`IndexGCSettings`) with one override
      per row, a lookup that returns the index's value of a name or the global's, and
      the `IndexGC.cleanThreshold` field that holds the queue-time copy;
      `IndexGC_RunIntervalSec` returns the global value when the index is gone
- [x] 2.2 Route every read of the scheduling interval and the clean threshold, under
      both policies, through the lookup by the name the policy reads; under THREAD keep
      the global clean ratio on top of the effective threshold; disk GC keeps its own
      reads of the THREAD globals, and the other settings, including the retry
      interval and the `reap_child_blocking` timeout, stay global
- [x] 2.3 New `GCCallbacks.onQueueRun` hook, called in `GCContext_QueueRun` after it
      claims `GC_SCHED_RUN_PENDING` and before `add_work`, that copies the effective
      threshold into `IndexGC` and leaves the copy as it is when the index is gone;
      `IndexGC_RunCycle` checks only the copy
- [x] 2.4 Save the override block as `INDEX_GC_SETTINGS_VERSION` 30 (reserved by
      [#12965](https://github.com/RediSearch/RediSearch/pull/12965));
      `INDEX_CURRENT_VERSION` stays 33. The block is a count plus `(setting id,
      string-buffer value)` pairs, with the table's ids (1 and 2 for the FORK interval
      and threshold, 3 and 4 for THREAD's); on load skip unknown ids of any value size
      with one notice per load, and fail on a truncated block or a known id whose value
      has the wrong size, is outside its range or is given twice
- [x] 2.5 Confirm what an old binary does with an RDB above its own encoding version
      (checked at 32, then with the GC block at 30 against an encoding-29 build): it
      fails to load it; an older shard that receives an index by slot migration drops
      its overrides (both seen on the bench VM)
- [x] 2.6 C++ unit tests: the allowlist table and the name lookup; the threshold check
      with a per-index threshold under both policies, including 0, and an unset value
      following a changed global; the other policy's names having no effect; the ratio
      still applying on top of a threshold override under THREAD; the queue-time copy,
      including a dropped index with an armed timer, `GCContext_FinishDrop`, and
      `QueueRun` returning early while a run holds the context; the interval lookup
      returning the global value for an unlinked index; RDB round trip with no
      override, one, and values for both policies' names, plus threshold 0; overrides on
      a spec without a GC context; a load of version 29; a block with an
      unknown setting id; each load failure in 2.4; the unset state on every
      construction path (create, RDB load, legacy load, deserialize)
- [x] 2.7 Flow test (`ENABLE_ASSERT`): park a run at `SYNC_POINT_GC_TASK_START`, change
      the threshold, and check that the parked run uses the old value and the next
      queued run uses the new one

## 3. `FT.ALTER ... CONFIG SET` ([MOD-20263](https://redislabs.atlassian.net/browse/MOD-20263), [#12526](https://github.com/RediSearch/RediSearch/pull/12526))

- [x] 3.1 Parse and validate `CONFIG SET <name> <value|DEFAULT> ...` in
      `AlterIndexInternalCommand`, all-or-nothing, with `IndexGCSettings_IsValid`:
      names from the allowlist, matched without regard to case; an error naming the
      setting for any other name; each name at most once; each value in its name's range
- [x] 3.2 Reject TEMPORARY indexes and `SKIPINITIALSCAN CONFIG`; store on indexes without
      a `GCContext` and for names the node's policy doesn't read
- [x] 3.3 Call `GCContext_OnIntervalChanged` when the command sets or clears a run
      interval; it restarts only when the effective interval differs from the armed one
- [x] 3.4 Replicate through `_FT._ALTERIFNX`; new unknown-action error text naming
      `SCHEMA` and `CONFIG`
- [x] 3.5 `commands.json`: `oneof` between `[SKIPINITIALSCAN] SCHEMA ADD` and
      `CONFIG SET` with a repeated `name value` block, a summary covering both actions,
      and per-action complexity; pin `FT.ALTER` at arity `-6` in
      `COMMAND_ARITY_OVERRIDES`; regenerate `src/command_info/command_info.c` with
      `srcutil/gen_command_info.py` and check `COMMAND DOCS`
- [x] 3.6 `FT.DEBUG GC_TIMER_INFO` hook that reports the time left and the type of an index's GC timer
- [x] 3.7 Flow tests under both policies: two indexes making progress with different
      values, syntax, the six-word form, a missing `SET`, arity and validation, names
      outside the allowlist and legacy `FT.CONFIG` names, name case, aliases, ACL,
      unknown index, inheritance and `DEFAULT`, the other policy's names stored with no
      effect, `CONFIG SET` leaving timers alone, `CONFIG SET` followed by `FT.ALTER` with
      the new value restarting the timer, threshold 0, timer restart timing, repeated
      commands and the `DEFAULT` cases leaving or restarting the timer, updates while GC
      is queued, running, retrying or stopped, drop and recreate, a drop with a run
      interval override overtaking a pending re-arm still tearing down (as
      `testGCTeardownWhenDropOvertakesPendingRearm_MOD_17309` does without one),
      TEMPORARY, `search-no-gc` master and replica, cluster fan-out
- [x] 3.8 Recovery flow tests: `DEBUG RELOAD`, full sync, failover, AOF,
      `BGREWRITEAOF`, slot migration of an index the target doesn't have

## 4. FT.INFO and release notes ([MOD-20264](https://redislabs.atlassian.net/browse/MOD-20264), [#12648](https://github.com/RediSearch/RediSearch/pull/12648) on [#12526](https://github.com/RediSearch/RediSearch/pull/12526))

- [x] 4.1 `gc_settings` in FT.INFO, RESP2 and RESP3, keyed by config name: the names the
      node's GC reads for the index, plus any other name the index has a value for, with
      a null `effective`
- [x] 4.2 Add `gc_settings` to the coordinator's FT.INFO merge (first shard to reply),
      tolerating shard replies without it
- [x] 4.3 Flow tests for both protocols and both policies, standalone and through the
      coordinator
- [ ] 4.4 Release notes: the command and its allowlist, the GC block at encoding version
      30, that an older binary can't load the RDB and an older shard drops migrated
      overrides, so the command is for fully upgraded clusters only, and the `INT_MAX`
      ms cap on GC intervals
- [x] 4.5 Update the delta spec to match what shipped

## 5. Per-index clean ratio ([MOD-20691](https://redislabs.atlassian.net/browse/MOD-20691), [#12620](https://github.com/RediSearch/RediSearch/pull/12620), merge pending 0.5)

- [x] 5.1 Global module config `search-fork-gc-clean-ratio-ppm`, 0 to 1,000,000,
      default 0, no `FT.CONFIG` alias, read only under FORK; `search-gc-clean-ratio-ppm`
      keeps its default of 1000 and stays THREAD's
- [x] 5.2 Allowlist rows for `search-gc-clean-ratio-ppm` (RDB id 5) and
      `search-fork-gc-clean-ratio-ppm` (RDB id 6); add them to the `CONFIG SET` branch's
      documentation in `commands.json`, regenerate `src/command_info/command_info.c` and
      check `COMMAND DOCS`
- [x] 5.3 The queue-time copy holds the effective ratio, read by the name the policy
      reads, next to the threshold; the check applies the ratio rule from the copy under
      both policies, so FORK gains it and THREAD stops reading the global at the check
- [x] 5.4 The ratio names in FT.INFO `gc_settings`; on a disk index,
      `search-gc-clean-ratio-ppm`, which disk GC reads
- [x] 5.5 C++ unit tests: the ratio rule under both policies, each policy reading only its
      own ratio name, a ratio of 0, an empty index, threshold 0 with a ratio, values near
      the overflow limit, a ratio change applying to the next queued run; RDB round trip
      with the ratio set and cleared with `DEFAULT`, and a stored ratio above 1,000,000
      failing the load
- [x] 5.6 Flow tests: the T5 scenarios in the spec delta under both policies, global
      inheritance, `DEFAULT`, range errors, FT.INFO in RESP2 and RESP3, and
      `search-gc-clean-ratio-ppm` on a disk index (a C++ test: OSS flow tests can't create a
      disk index)

## 6. Flex: `FT.ALTER ... CONFIG` on disk indexes, phase 2 ([MOD-21052](https://redislabs.atlassian.net/browse/MOD-21052))

- [ ] 6.1 Remove `DiskDisabledCmd` from `FT.ALTER` and `_FT._ALTERIFNX`, on the shards
      and on the coordinator; on Flex reject every action except `CONFIG` in the handler
      and, for both commands, on the coordinator before fan-out
- [ ] 6.2 `disk_gc.c`: its `nextTimer` callback uses the lookup for
      `search-thread-gc-run-interval`
- [ ] 6.3 Disk GC's `prepareRun` reads `search-thread-gc-clean-threshold` through the
      lookup
- [ ] 6.4 If 5 has shipped: `prepareRun` reads `search-gc-clean-ratio-ppm` through the
      lookup
- [ ] 6.5 Unit tests for the disk callbacks; the existing disk GC tests pass
- [ ] 6.6 Flex flow tests: the command and the `SCHEMA ADD` rejection on shards and the
      coordinator, inheritance and `DEFAULT`, timer restart, threshold counting writes,
      FT.INFO, RDB round trip with and without `REDISMODULE_CTX_FLAGS_SST_RDB`,
      replication through `_FT._ALTERIFNX` on shards and the coordinator
- [ ] 6.7 Update the delta spec: replace the Flex rejection of `FT.ALTER ... CONFIG` with
      the Flex behavior

## 7. GC options in `FT.CREATE`, phase 2 ([MOD-21053](https://redislabs.atlassian.net/browse/MOD-21053))

- [ ] 7.1 Parse `CONFIG SET <name> <value> ...` before `SCHEMA` with the `FT.ALTER`
      parser, into the same stored fields; reject `DEFAULT`; on Flex, reject the clause
      until 6 has shipped
- [ ] 7.2 `commands.json`: add the clause to `FT.CREATE`; regenerate
      `src/command_info/command_info.c` and check `COMMAND DOCS`
- [ ] 7.3 Flow tests: each name and several, validation and `DEFAULT` rejection, FT.INFO,
      replication, RDB reload, cluster fan-out, Flex (rejected before 6, accepted after)

## 8. Docs (DOC ticket, created after sign-off)

- [ ] 8.1 Syntax, the allowlist, that each name replaces its own global and has no effect
      where the node's policy doesn't read it, aliases, when changes apply (a per-index
      interval restarts the waiting timer, a global one applies from the next arm),
      jitter under each policy, the `INT_MAX` ms cap, FT.INFO and per-node `effective`
      values, upgrades, the fork-slot warning for threshold 0 with short intervals under
      FORK, `deny-oom` and partial apply in a cluster, the coordinator's FT.INFO showing
      the first shard, how the clean ratio combines with the clean threshold (both must
      be met)

## 9. Backport to 8.8-rse, after 1–5 merge on master (`design.md`, Release lines)

- [ ] 9.1 Decide whether the backport persists the overrides: the line is at version 29,
      and the GC block at 30 sits directly above it, so the line can write 30 without
      taking formats 31 (disk TAG dictionaries), 32 (sparse vectors) or 33 (HNSW alpha)
- [ ] 9.2 Port 1–5 onto the line
