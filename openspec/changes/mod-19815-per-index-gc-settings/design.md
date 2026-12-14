# Design: per-index GC settings

This file is the reviewable copy of the engineering part of the design. Task numbers
T1–T5 match the Jira tasks under [MOD-19815](https://redislabs.atlassian.net/browse/MOD-19815).
T5, the per-index clean ratio ([MOD-20691](https://redislabs.atlassian.net/browse/MOD-20691)),
is pending Product sign-off (decision 13).

## Current behavior

- `IndexSpec_StartGC` creates a `GCContext` per index, unless GC is off (`search-no-gc`)
  or the index is TEMPORARY. Disk indexes get disk GC (`disk_gc.c`). RAM indexes get
  `IndexGC` (`index_gc.c`), which runs one of two policies, fixed at load by
  `search-gc-policy`. THREAD, the default since
  [#12199](https://github.com/RediSearch/RediSearch/pull/12199)
  ([MOD-20668](https://redislabs.atlassian.net/browse/MOD-20668)), cleans on the GC
  pool without forking (`ThreadCycle_Run`, added in
  [#12035](https://github.com/RediSearch/RediSearch/pull/12035),
  [MOD-20665](https://redislabs.atlassian.net/browse/MOD-20665)). FORK cleans in a forked
  child (`ForkCycle_Run`). Both run through `IndexGC_RunCycle`, and all GC shares the
  scheduler in `gc.c`.
- Each policy reads its own globals:

  | Policy | Run interval | Clean threshold | Clean ratio | Retry interval |
  | --- | --- | --- | --- | --- |
  | THREAD | `search-thread-gc-run-interval` (7 s) | `search-thread-gc-clean-threshold` (100) | `search-gc-clean-ratio-ppm` (1000) | none |
  | FORK | `search-fork-gc-run-interval` (30 s) | `search-fork-gc-clean-threshold` (100) | none | `search-fork-gc-retry-interval` (5 s) |

  `search-gc-clean-ratio-ppm` is a module config with no `FT.CONFIG` alias. Since
  [#12344](https://github.com/RediSearch/RediSearch/pull/12344)
  ([MOD-19279](https://redislabs.atlassian.net/browse/MOD-19279)), disk GC reads the THREAD
  names, `search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and
  `search-gc-clean-ratio-ppm`, with Flex defaults. Before it, disk GC read the
  `search-fork-gc-*` interval and threshold and ignored the ratio.
- `GCContext` owns one timer. When it fires, the main thread queues a run on the GC pool
  and sets `GC_SCHED_RUN_PENDING`; with `AvoidReplicaTraffic` it re-arms instead. When
  the run ends, the GC thread copies `getIntervalMs` into `pendingIntervalMs` and posts
  a one-shot that re-arms on the main thread. Intervals are carried in milliseconds
  ([#12306](https://github.com/RediSearch/RediSearch/pull/12306),
  [MOD-21201](https://redislabs.atlassian.net/browse/MOD-21201)), and
  `GC_IntervalSecToMs` caps them at `GC_MAX_INTERVAL_SEC`. `GC_SCHED_PAUSED` (disk
  consistency window) and `enabled` also block arming.
- `GCContext_NextPeriodMs` arms FORK timers for `interval + rand() % interval`, so the
  real period runs from the interval to almost twice the interval. Disk GC adds its own
  offset instead: a per-index random offset of up to half the interval, fixed while the
  setting is unchanged. In-memory
  THREAD timers arm for the interval exactly: a THREAD cycle forks nothing, and the pool
  already bounds how many run at once.
- `IndexGC_RunCycle` returns early while the counted deletes and updates are below the
  threshold (`belowCleanThreshold`). Under FORK the threshold is
  `search-fork-gc-clean-threshold`. Under THREAD a scheduled cycle runs only when the
  count reaches both `search-thread-gc-clean-threshold` and `search-gc-clean-ratio-ppm`
  of the live documents (`sp->stats.scoring.numDocuments`, read under the spec read
  lock). The absolute threshold is checked first, so an idle index never takes the
  lock. The check runs on the GC thread and reads the globals without synchronization.
  Forced runs skip it.
- `IndexGC.retryIntervalMs` serves as both the run interval and the fork-retry interval.
  `IndexGC_Create` sets it to the run interval. A skipped cycle, a successful fork and a
  THREAD cycle set it to the run interval; a failed fork sets
  `search-fork-gc-retry-interval`, forced or scheduled.
- Dropping an index does not free its `GCContext` when a timer is armed. The next timer
  fire queues a run, which finds the index gone, and `taskCallback` frees the context.
  `GCContext_BeginDrop` decides whether the drop must queue that run itself
  (`GCContext_FinishDrop`), when no timer or run would discover it. This stays as it is
  (see Out of scope).

Existing defects that T1 fixes, because per-index settings make them worse:

1. A forced run's result moves the schedule: a forced fork that fails puts the index on
   the retry interval, and one that succeeds takes it off.
2. One Redis module timer can wait at most `INT_MAX` ms (about 24.86 days), but the
   interval settings accept far more. A longer delay makes Redis's timer loop spin or
   stop ([MOD-21060](https://redislabs.atlassian.net/browse/MOD-21060)).
3. The run's tail copies the interval into `pendingIntervalMs` on the GC thread before
   it posts the re-arm, so a change between that copy and the one-shot misses that arm.

## Settings: per-index values of global configs (T2)

An index holds its own value of a global GC config. The setting is named by that
config's `CONFIG SET` name, and it replaces that global wherever GC reads the global for
the index. One table in `index_gc_settings.c` lists the names an index may hold, the
allowlist. The parser, the RDB block, the effective-value lookup and FT.INFO all read
it, so a later per-index setting is one more row:

| Name | Read by | Range | RDB id |
| --- | --- | --- | --- |
| `search-fork-gc-run-interval` | FORK | 1 to 2^63−1 s | 1 |
| `search-fork-gc-clean-threshold` | FORK | 0 to 2^63−1 | 2 |
| `search-thread-gc-run-interval` | THREAD; disk (task 6) | 1 to `GC_MAX_INTERVAL_SEC` s | 3 |
| `search-thread-gc-clean-threshold` | THREAD; disk (task 6) | 0 to 2^63−1 | 4 |
| `search-gc-clean-ratio-ppm` (T5) | THREAD; disk (task 6) | 0 to 1,000,000 | 5 |
| `search-fork-gc-clean-ratio-ppm` (T5) | FORK | 0 to 1,000,000 | 6 |

- Each range is the one `CONFIG SET` accepts for the name, so a value is valid per index
  exactly when it is valid globally.
- `IndexSpec.gcSettings` (`IndexGCSettings`) holds one `IndexGCOverride` per row, each
  with an explicit `isSet` flag, since 0 is a valid threshold; a zeroed override is
  unset.
- A value for a name the node's GC doesn't read is accepted, stored and saved, and has no
  effect on that node. Every node of a shard then holds the same values whatever its
  policy, and an index keeps them when it is loaded on a node with the other policy.
  Policies are set per node at load, so a replica can differ from its master.
- One lookup returns the index's value of a name if set, otherwise the global's current
  value. GC reads the names it reads today: under THREAD,
  `search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and
  `search-gc-clean-ratio-ppm`; under FORK, `search-fork-gc-run-interval`,
  `search-fork-gc-clean-threshold` and (T5) `search-fork-gc-clean-ratio-ppm`.
- Under THREAD, the clean ratio applies on top of the clean threshold, whether that is
  the index's or the global one. An index's `search-thread-gc-clean-threshold` replaces
  only the absolute threshold, so on a large index it can't lower the bar below the
  ratio: with the default 1000 ppm, a 1,000,000-document index with a threshold of 10
  still waits for 1,000 deletes. Until T5 the ratio can't be set per index; T5 adds that.
- Every read of the run interval used for scheduling, and of the clean threshold, goes
  through the lookup under both policies: the timer plan (`IndexGC_RunIntervalSec`,
  read when arming) and the queue-time threshold copy. `ThreadCycle_Run` and
  `ForkCycle_Run` read neither. The other settings stay global and are read as today:
  the retry interval, `forkGCCleanNumericEmptyNodes`, `forkGcSleepBeforeExit`, the run
  interval that `reap_child_blocking` takes as its timeout (see Out of scope), and,
  until T5, the clean ratio.
- The lookup reaches the index through `IndexGC`'s weak reference. When the promote
  fails because the index was unlinked, `IndexGC_RunIntervalSec` returns the global
  value: it never declines to arm. A drop that overtakes a finished run while its re-arm
  one-shot is still pending relies on the timer that one-shot arms to find the drop and
  free the context (`GCContext_BeginDrop`); not arming would leak the context and its
  logically deleted count.
- Disk GC keeps reading the globals: the THREAD names' interval, threshold and ratio.
  `FT.ALTER` is disabled on disk nodes (`DiskDisabledCmd`, on shards and the
  coordinator), so its indexes never have overrides. Disk GC has its own scheduling and
  threshold code in `disk_gc.c`. It reads the interval each time it arms, copies the
  threshold and ratio in its `prepareRun` callback when a check is queued, and counts
  writes as well as deletes and updates; L0 file pressure also admits a pass. Per-index
  settings for disk are task 6 (see Phase 2).
- Overrides are stored whether or not the node has a `GCContext`, and are not part of
  `schemaFingerprint`.
- No atomics, and no index lock for the overrides. They are written only on the main
  thread, under the GIL. The interval is read only on the main thread, when T1 computes
  the next arm. The threshold reaches the GC thread only through the queue-time copy
  (see Threshold check).

## Persistence (T2)

- The override block is format 30, `INDEX_GC_SETTINGS_VERSION`, which master reserved
  for it in [#12965](https://github.com/RediSearch/RediSearch/pull/12965), directly
  above the released 29. `INDEX_CURRENT_VERSION` stays 33. Master's other unreleased
  formats sit above it: 31 (`INDEX_SST_TAG_VALUES_VERSION`), 32
  (`INDEX_SPARSE_VECTOR_VERSION`) and 33 (`INDEX_VECTOR_ALPHA_VERSION`). The
  block is appended at the end of the spec record in `IndexSpec_RdbSave`,
  after the conditional disk block, and is written for every index. The load side
  reads it at the same position, after its own disk-block condition.
- The block is a count followed by one `(setting id, value)` pair per override that is
  set. The id is an unsigned number, the row's RDB id above; names are not saved, so the
  block doesn't depend on how the command spells them. The value is a string buffer.
  Numeric settings hold an 8-byte little-endian unsigned number, written byte by byte so
  the encoding doesn't depend on the host. Unset settings are not written, so an index
  without overrides costs one number. Ids are fixed and never reused.
- A loader skips an id it doesn't know, whatever the size of its value, and counts it.
  `IndexGCSettings_ReportSkipped` logs one notice when a whole RDB load or a single
  serialized spec load ends, however many indexes it holds. That lets a later setting
  ship without another version bump, and lets a binary that predates it load the RDB
  with that setting ignored. Ignoring is safe because every GC setting only tunes when
  garbage is collected, never what a query returns. The cost: if that binary saves the
  RDB, the unknown setting is dropped.
- The load fails as corrupt when the block is truncated, or a known id has a value that
  is not 8 bytes, has a value outside its row's range, or appears twice.
- Encodings below 30 load with every override unset.
- Specs are module aux data, and Redis does not reject an aux encoding version above the
  module's own. An older binary fails to load an RDB whose encoding version is above its
  own; T2 confirmed this on the bench VM, and it goes into the release notes.
- Slot migration needs nothing new. Overrides reach every shard through the
  coordinator's fan-out, and `_FT._RESTOREIFNX` keeps the target's own copy of an index
  that already exists. Only an index the target doesn't have yet is created from the
  serialized spec, overrides included. An older target creates that index without its
  overrides, silently (confirmed on the bench VM). That is a mixed-version cluster,
  which is not supported for this command (see Edge cases).

## Release lines

- **Master first.** T1–T5 land on master, where the GC block is version 30 and the
  current version stays 33.
- **Then 8.8-rse**, once T1–T5 are merged on master (task 9).
- **Any line that releases at version 30 or above must include the GC block**, since a
  version implies every format below it.
- **Format for 8.8-rse.** It is at encoding version 29. The GC block at 30 sits
  directly above it, so the backport can write 30 without taking the disk TAG
  dictionaries (31), sparse vectors (32) or the HNSW alpha (33). Whether the backport
  persists the overrides is decided at backport time.

## Scheduler (T1)

Implemented in [#12234](https://github.com/RediSearch/RediSearch/pull/12234)
([MOD-20260](https://redislabs.atlassian.net/browse/MOD-20260)), on top of
[#12236](https://github.com/RediSearch/RediSearch/pull/12236) (MOD-21060).

- Replace the dual use of `IndexGC.retryIntervalMs` with an explicit scheduling state,
  `IndexGCSchedState` (`OK` or `FORK_FAILED`). Only scheduled cycles change it; a forced
  run's result leaves it as it was. A failed scheduled fork sets `FORK_FAILED`. A
  successful fork, a scheduled THREAD cycle, and a scheduled cycle that the threshold
  skips clear it: there is nothing left to retry, so the next arm uses the run interval.
  Without the skip case, raising the threshold after a failed fork would keep the index
  on the retry interval until enough changes accumulate. The design leaves room for a
  third state, "yielded, continue soon", needed by
  [MOD-19577](https://redislabs.atlassian.net/browse/MOD-19577). This fixes defect 1.
- Compute the delay on the main thread when arming, instead of copying it on the GC
  thread. A `nextTimer` callback returns a plan, the timer kind (run interval or retry)
  and its interval, from the scheduling state and the effective interval. This fixes
  defect 3 and removes `pendingIntervalMs`.
- `GCContext_NextPeriodMs` keeps today's jitter rules: FORK drawn on each arm, from the
  interval to almost twice the interval; disk its fixed per-index offset of up to half
  the interval; in-memory THREAD none.
- Delays saturate instead of overflowing, and GC arms no timer for longer than `INT_MAX`
  ms. Redis serves every module timer from one event, `moduleTimerHandler`, which
  returns the time to the earliest module timer as an `int`, so one timer waits at most
  `INT_MAX` ms. A longer interval, global or per index, is armed for `INT_MAX` ms, so
  GC runs at least about every 24.86 days. The jittered delay is capped the same way,
  so under FORK an interval above about 12.4 days, and on disk one above about 16.6
  days, loses part of its jitter.
  This fixes defect 2. Only TEMPORARY index expiry keeps re-arming in steps toward its
  real deadline (#12236), because its deadline is the index's lifetime, not a schedule.
- `GCContext` records the plan each timer was armed with (`armedPlan`), with the
  interval before jitter and before the cap, and nothing else about when it was armed.
- A main-thread entry point, `GCContext_OnIntervalChanged`, acts only on a waiting
  run-interval timer, and only when the effective interval differs from the one that
  timer was armed with: `GCContext_DisarmTimer`, then `GCContext_ArmTimer`, so the timer
  restarts from the command with the new interval and, where the policy draws one, new
  jitter. It never queues a run. It does nothing when there is no waiting run-interval
  timer: a run queued or running, GC stopped, scheduling paused, or the waiting timer is
  a fork retry. The next run-interval arm then uses the latest effective interval.
  `GCContext_OnIntervalChanged(NULL)` is a no-op, so T3 can call it for an index without
  a `GCContext`.
- The restart is required. Without it, lowering a long interval would first wait out
  the old one: under FORK, with jitter, up to almost twice the old interval, capped at
  about 24.86 days. A user who lowers an index from a day to ten seconds expects GC
  within seconds, not tomorrow.
- The comparison with the armed interval is required, not an optimization. It keeps
  repeated commands from postponing GC. It also covers a `CONFIG SET` that changed an
  inheriting index's effective interval after its timer was armed: with a timer armed
  for 1000 s, `CONFIG SET search-thread-gc-run-interval 10` followed by
  `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 10` restarts the timer,
  although the effective value is 10 both before and after the command.
- Global `CONFIG SET` keeps today's behavior: it changes no waiting timer, and inheriting
  indexes use the new value at their next arm. The two differ on purpose: `FT.ALTER`
  changes one index, so restarting its timer costs one disarm and one arm, while
  restarting on `CONFIG SET` would walk every index on the node and change existing
  behavior. A lowered global interval reaches an inheriting index when its waiting timer
  next fires, at most about 24.86 days later, or at once through `FT.ALTER ... CONFIG
  SET` for that index (`GCContext_OnIntervalChanged`). No step state is kept, so nothing
  between fires re-reads the interval.
- Disk GC shares this code, so it gets the same arming and cap with the global
  interval. Its interval callback becomes a `nextTimer` callback that returns the same
  delay as before, the interval plus its per-index offset. Its cycle logic is unchanged
  until task 6 (Phase 2). The existing disk GC tests must keep passing, ported to
  `nextTimer`.

## Threshold check (T2)

- A change applies to runs queued after it. A run is queued when its timer fires. A run
  that is already queued or running, cleaning or not, keeps the values it started with.
- Inside `GCContext_QueueRun`, after it claims `GC_SCHED_RUN_PENDING` and before it
  hands the run to the pool, a new callback, `GCCallbacks.onQueueRun`, copies the
  effective threshold into a plain `IndexGC.cleanThreshold` field. Disk GC leaves the
  callback unset; its own `prepareRun` callback already copies its threshold and ratio
  when a check is queued. The pool hand-off, which takes a mutex, makes the copy visible to the
  GC thread, and `IndexGC_RunCycle`'s check reads only that copy. This also removes
  today's unsynchronized read of the global threshold on the GC thread. Until T5 the
  clean ratio is still read from its global at the check.
- The copy must come after the claim. `QueueRun` returns early when a run already holds
  the context, for example `GC_CONTINUE_SCHEDULE` (`GCContext_StartNow`) while a run
  started before `GC_STOP_SCHEDULE` is still going, and that run's GC thread may be
  reading the field.
- `QueueRun` is also how a drop is discovered: a timer that fires after the drop, and
  `GCContext_FinishDrop` after the unlink, both reach it. The callback promotes the
  index's weak reference. If the index is gone, it leaves the copy as it is, and the run
  finds the drop as today.
- Cost: raising the threshold while a run is queued can let that run clean once more,
  and lowering it applies one run later. The window runs from queueing to the check,
  normally milliseconds.
- Forced runs skip the check, as today.
- The comparison is unchanged (skip while the count is below the threshold), so 0 keeps
  its meaning: under FORK every scheduled cycle forks; under THREAD the ratio still
  applies.

## Clean ratio (T5)

Implemented in [#12620](https://github.com/RediSearch/RediSearch/pull/12620)
([MOD-20691](https://redislabs.atlassian.net/browse/MOD-20691)), on top of
[#12526](https://github.com/RediSearch/RediSearch/pull/12526) (T3). There the queue-time
copy is `IndexGCCleanBar` (threshold and ratio), replacing `IndexGC.cleanThreshold`.

Replaces the earlier percentage design (`CLEAN_THRESHOLD_PERCENT`, combined with the
clean threshold by OR, over a sampled peak of live documents). Master's THREAD policy
already has a size-relative threshold, `search-gc-clean-ratio-ppm`, so a per-index
value of it, and the same rule under FORK, is simpler and keeps the two policies
consistent.

- New global module config `search-fork-gc-clean-ratio-ppm`, 0 to 1,000,000 parts per
  million of the live documents, default 0, changeable at runtime, read only under
  FORK. Like `search-gc-clean-ratio-ppm`, it has no `FT.CONFIG` alias. The default turns
  the ratio off, so FORK behaves as today.
- FORK gets its own global instead of reading `search-gc-clean-ratio-ppm`, although that
  name carries no policy. Its default is 1000, so sharing it would start gating every
  FORK index on 0.1% of its documents after an upgrade, a behavior change for every
  node that runs FORK. A FORK default of 0 changes nothing until someone sets it.
- Per index, the ratio is the name its policy reads: `search-gc-clean-ratio-ppm` under
  THREAD, `search-fork-gc-clean-ratio-ppm` under FORK. An index without one follows that
  global.
- With `N` the effective clean threshold and `r` the effective ratio, a scheduled cycle
  runs only when the index's counted deletes and updates reach `N` and, when `r` is not
  0, also `r × live / 1,000,000`. This is master's THREAD rule, now under FORK as well.
  `live` is `sp->stats.scoring.numDocuments`, read at the check under the spec read
  lock, as today. The absolute threshold is checked first, so an idle index never takes
  the lock. The product is split so it can't overflow, as today.
- A ratio of 0 leaves `N` alone. An empty index has a ratio bar of 0, so `N` alone
  decides.
- The queue-time copy holds the effective ratio next to the threshold, and the check
  reads only the copy, so a ratio change applies to runs queued after it, like a
  threshold change.
- RDB ids 5 and 6, with no version bump, since older loaders skip them. A stored ratio
  above 1,000,000 fails the load.
- The ratio names appear in FT.INFO `gc_settings`. Disk GC reads the global
  `search-gc-clean-ratio-ppm` since [#12344](https://github.com/RediSearch/RediSearch/pull/12344), so a disk
  index's FT.INFO lists that name. Whichever of T4 and T5 merges second adds it.

## Command (T3)

```
FT.ALTER <index> CONFIG SET <name> <value|DEFAULT> [<name> <value|DEFAULT> ...]
```

- `AlterIndexInternalCommand` branches on `CONFIG` before the `SCHEMA`-specific code,
  including the `_FT._ALTERIFNX` field probe. The word after `CONFIG` must be `SET`;
  any other word gets an error that names `SET`. `SET` leaves room for a later read
  form.
- `FT.ALTER` keeps its declared arity of `-6`. `SET` makes the shortest command,
  `FT.ALTER idx CONFIG SET <name> <value>`, six words long, so a shorter form gets the
  arity error from Redis before the handler runs. The handler's own `argc < 5` check
  stays. Clients and tools that check the declared arity keep working, so the minimum
  stays at six words.
- Names are `CONFIG SET` names and match without regard to case, as `CONFIG SET` does.
  A name not in the allowlist table is an error that names it and says it can't be set
  per index. Legacy `FT.CONFIG` names (`FORK_GC_RUN_INTERVAL`) are not in the table, so
  they are rejected the same way.
- The index name resolves aliases, as every `FT.ALTER` does today. `FT.ALTER <alias>
  CONFIG` changes the index the alias points to at that moment.
- `SKIPINITIALSCAN` followed by `CONFIG` is an error. `SKIPINITIALSCAN` only applies to
  `SCHEMA ADD`, where it skips indexing existing documents into the new field. `CONFIG`
  adds no field and starts no scan, so the combination is rejected rather than silently
  ignored.
- Parse and validate every pair before applying any, with `IndexGCSettings_IsValid`.
  Reject a repeated name, an unknown name, a missing value, a non-integer, and a value
  outside the name's range. `DEFAULT` clears the index's value.
- TEMPORARY index: reject. Any other index, with or without a `GCContext`: store, and
  call `GCContext_OnIntervalChanged` when the command sets or clears a run interval.
  It restarts the timer only when the effective interval differs from the armed one
  (see Scheduler), so a run interval the node's policy doesn't read never restarts it.
  The next queued run picks up the threshold.
- Replicate with the existing `_FT._ALTERIFNX` call. Applying the same command twice
  leaves the same state.
- The error for an unknown action becomes one that names both `SCHEMA` and `CONFIG`. No
  pytest matches on the old text.
- `commands.json`: `FT.ALTER` gets a `oneof` between a `SCHEMA` branch
  (`[SKIPINITIALSCAN] SCHEMA ADD ...`) and a `CONFIG SET` branch with a repeated
  `name value` block, so the published syntax doesn't allow `SKIPINITIALSCAN CONFIG`.
  The generator takes the shortest branch, so `FT.ALTER` is pinned at `-6` in
  `COMMAND_ARITY_OVERRIDES` in `srcutil/gen_command_info.py`. The summary, today "Adds a
  new field to the index", covers both actions, and the complexity says `O(N)` applies
  to `SCHEMA ADD` and `CONFIG SET` is `O(N)` in the number of pairs.
  `src/command_info/command_info.c` is regenerated with `srcutil/gen_command_info.py`,
  and `COMMAND DOCS` is checked.
- An `FT.DEBUG` subcommand reports the time left on an index's GC timer and whether it
  is a run-interval or retry timer, so flow tests can check timing without sleeping
  for the jitter.
- Command flags stay `write deny-oom`, as agreed in engineering, and the docs say so.
  Command flags apply to all of `FT.ALTER`, so dropping it for `CONFIG` would also let
  `SCHEMA ADD` run under memory pressure. In a cluster, shards that are out of memory
  reject the command while the others apply it, with no rollback, as with any
  `FT.ALTER` today. Re-running fixes it.
- The command stays `DiskDisabledCmd`, so Flex nodes reject it as they reject every
  `FT.ALTER` today, until task 6 (Phase 2).

## FT.INFO (T4)

- Required, not optional: an override doesn't follow later `CONFIG SET` changes, so
  users need to see which value each index uses.
- New top-level `gc_settings` map keyed by config name, the same names the command
  takes. Each entry is a map of `override` and `effective`. Values are integers;
  intervals are in seconds, like the configs. `override` is null when the index follows
  the global: RESP3 null, RESP2 nil bulk string. `effective` is the value GC uses: the
  override, or the global.
- The map holds every name the index's GC reads on this node: under THREAD,
  `search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and (T5)
  `search-gc-clean-ratio-ppm`; under FORK, `search-fork-gc-run-interval`,
  `search-fork-gc-clean-threshold` and (T5) `search-fork-gc-clean-ratio-ppm`. It also
  holds every other allowlisted name the index has a value for, with a null
  `effective`, so a stored value is never hidden. On a `search-no-gc` node the names are
  those of its `search-gc-policy`. A later setting is one more key, so clients that read
  the map by key are unaffected.
- `effective` reports the value as set, even above the `INT_MAX` ms cap the timer
  applies; the docs state the cap. Under THREAD, the threshold's `effective` is the
  absolute threshold alone; the ratio applies on top, and its own entry reports it.
- Each entry keeps `override` rather than `configured`, which reads as the `CONFIG SET`
  global, the value an override replaces. A flat form (`name`, `name-override`) was
  rejected: two keys per setting, and clients already read nested maps such as
  `gc_stats`.
- Present for every index except TEMPORARY indexes, whether or not the node runs GC.
  FT.INFO of a TEMPORARY index is unchanged. On a disk index the names are disk GC's,
  `search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and (T5)
  `search-gc-clean-ratio-ppm`, with `effective` the global value disk GC reads. Before
  [#12344](https://github.com/RediSearch/RediSearch/pull/12344) disk GC read the fork pair and ignored the
  ratio.
- It can't go in `index_options` (a flat list of flags) or `gc_stats` (missing without a
  `GCContext`, and summed by the coordinator).
- The coordinator drops top-level keys it doesn't know, so T4 adds `gc_settings` to its
  merge. It copies the section of whichever shard replies first, as it does for
  `index_definition`, and tolerates shard replies without one (older shards during an
  upgrade). `override` is the same on every shard once a fan-out has succeeded
  everywhere. `effective` can differ if the global settings differ between shards, since
  `CONFIG SET` is per node. A shard that rejected the command (partial upgrade, out of
  memory) shows its own values only in its own FT.INFO, not through the coordinator.
  The docs say so.

## Edge cases

- **`search-no-gc` node:** stores the override and reports it in FT.INFO; it has no
  effect there. Rejecting would make nodes diverge: a replica without GC would fail the
  replicated command, and the override would be lost when a GC node later full-syncs
  from it.
- **The other policy's names:** accepted and stored for the same reason, so a replica
  whose policy differs from its master's still applies the replicated command.
- **Drop and recreate:** overrides belong to the index and go with it. The rebuild and
  alias-swap pattern must re-run `FT.ALTER ... CONFIG` on the new index, by name or
  through the alias after the swap.
- **Mixed versions:** use the command only once every node is upgraded. Old nodes
  reject `CONFIG` with an error and don't crash: a build without this change expects an
  optional `SKIPINITIALSCAN` and then `SCHEMA`, so `CONFIG` gets "ALTER must be followed
  by SCHEMA". An old replica fails the replicated command and follows
  `propagation-error-behavior`: under the default, `ignore`, it logs the error and lacks
  the override; under `panic` the replica stops. In a partly upgraded cluster the
  coordinator returns an error, and upgraded shards keep the change. An older shard
  that receives an index by slot migration drops its overrides silently, and an older
  binary can't load an RDB above its own encoding version (see Persistence). Until the
  upgrade completes, only GC timing differs between shards; queries are unaffected.
  Re-running after the upgrade makes all shards agree. Known gap: the coordinator's
  FT.INFO shows the first shard's values, so a mismatch shows only in each shard's own
  FT.INFO.
- **Very large intervals:** an interval above about 24.86 days, global or per index, is
  armed for `INT_MAX` ms, so GC still runs about every 24.86 days.
- **Threshold 0 under THREAD:** the ratio still applies, so a large index still waits
  for its share. A per-index `search-gc-clean-ratio-ppm` of 0 (T5) makes threshold 0
  clean every interval, as under FORK.

## Out of scope

Existing behavior that per-index settings do not depend on, left as it is:

- A dropped index keeps its `GCContext` until its timer fires, at most about 24.86 days
  later.
- `reap_child_blocking` truncates its timeout to `int`. Its call keeps passing the global
  run interval, not the per-index lookup: it is a timeout for reaping a child, not a
  scheduling read, and changing it would change kill-failure handling, which this
  design leaves alone.
- No upper-bound check on the index encoding version at load. It would only protect a
  future downgrade.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| Ship behind `ENABLE_UNSTABLE_FEATURES` | The gate forbids persisted or replicated state (`docs/CONTRIBUTING-unstable-features.md`, Requirement 3). |
| Keep overrides in memory only | Lost on restart, failover and full sync. |
| A module config listing overrides by index name | Keyed by name, so it breaks the rebuild and alias-swap pattern. Depends on the control plane to apply it. |
| `FT.ALTER <index> GC SET` with its own keywords (`RUN_INTERVAL`, `CLEAN_THRESHOLD`, `CLEAN_RATIO_PPM`), the earlier syntax | A second vocabulary for values that already have names, and one keyword would mean a different global under each policy. `CONFIG SET` names say exactly which global the value replaces, and the next per-index setting needs no new keyword. |
| Accept any config name | Most configs are node-wide by nature (threads, memory, dialect), so the command would suggest per-index values that GC or the query path never reads. The allowlist keeps the surface to what is implemented. |
| Legacy `FT.CONFIG` names (`FORK_GC_RUN_INTERVAL`) | Deprecated in favor of the `search-*` names, and some configs, such as `search-gc-clean-ratio-ppm`, have none. One spelling per setting. |
| One policy-neutral setting per concept, settable by either policy's name | Two names would write one value, and FT.INFO would have to pick a name. A value per name keeps the meaning of each name the same as `CONFIG SET`'s. |
| Reject a name the node's policy doesn't read | A replica whose policy differs from its master's would fail the replicated command, and nodes would diverge. |
| Reject the command where GC is off | Nodes diverge, as above. |
| One clean ratio global for both policies (`search-gc-clean-ratio-ppm`) | Its default of 1000 would start gating every FORK index on 0.1% after an upgrade. A separate FORK global defaulting to 0 changes nothing until set. |
| Abort a running cycle when the threshold is raised | Throws away work and adds exits to the riskiest GC code. Belongs to MOD-19577. |
| Re-check the threshold just before the fork | Costs a second check under the GIL, its own exit path and a sync-point test, for a window of milliseconds. |
| Protect the values with the index lock | `FT.ALTER` would wait behind queries, and GC would wait for the lock while holding the GIL, stalling Redis. |
| Apply a new interval from the next arm, like a threshold and like `CONFIG SET` | A lowered long interval would first wait out the old one, under FORK up to almost twice it. The restart costs one disarm and one arm for the one index the command names. |
| Compare the effective interval before and after the command | Misses a `CONFIG SET` that changed an inheriting index's effective interval after its timer was armed. The timer keeps the old interval, or a repeat of the old value restarts it. |
| Keep the original arm time and jitter, run at once if the new deadline passed | Needs stored state per index, deadline math, and a run-now path that repeats `timerCallback`. The restart is simpler, and repeats still can't postpone GC. Cost: a lowered long interval runs one to two new intervals after the command instead of at once. |
| Also restart timers on `CONFIG SET` | Changes existing behavior and walks every index. Not needed. |
| Arm GC intervals past `INT_MAX` ms in steps toward their deadline | Keeps intervals of months exact, which no GC schedule needs, at the cost of a step state and a deadline per index. The cap bounds GC at about 24.86 days. TEMPORARY expiry keeps the steps, because its deadline is the index's lifetime. |
| `CONFIG` with no verb (`FT.ALTER idx CONFIG <name> <value>`) | Five words, below `FT.ALTER`'s arity of `-6`, so it would need an arity change, and it leaves no room for a read form. |
| `SET` and `RESET` verbs instead of `DEFAULT` | `CONFIG RESET <name>` is five words, so it hits the same limit. `DEFAULT` also lets one command set one value and clear another. |
| A fixed RDB layout per setting | Every new GC setting would need another version bump. |
| Setting names in the RDB block | Ties the format to the spelling; a fixed id per row is shorter and survives a rename. |
| Setting values as fixed 64-bit numbers in the RDB block | A loader could skip an unknown id only if its value had that size. A string buffer lets a later setting hold any value. |
| Backport ahead of master, or without persistence behind the unstable gate | Ahead of master, the line would fix a format and behavior master hasn't settled. Without persistence, the values would be lost on restart and failover, which defeats the feature. The 8.8-rse backport follows master and ports the merged stack. |
| GC options in `FT.CREATE` in phase 1 | Not needed to keep the first API change small. Task 7 adds them as parsing into the same stored fields (Phase 2). Until then, `FT.ALTER` right after `FT.CREATE` covers rebuild and alias swap, since the new index has no deletes yet. |
| A per-index GC policy now | The policy is fixed at load for the whole node, and a doc table keeps the THREAD GC's deleted-ID set only when the node runs THREAD. A policy of none also stops tiered vector GC, which runs inside the cycle. Postponed; it can be added later as one more allowlist entry with no version bump. |
| Under THREAD, a per-index clean threshold also turns the ratio off | One setting would silently change two rules. T5's per-index ratio sets the ratio on its own. |
| A percentage OR-combined with the clean threshold, over a sampled peak of live documents (the earlier T5) | Master's THREAD ratio already makes the threshold relative to size, with an AND rule over live documents. A second rule would make the policies disagree, and the peak added state that forced runs and slot-cleanup deletes had to keep consistent. |

## Open questions (recommendation first)

The spec delta describes the recommended answer to each.

1. **FT.INFO field names (settled).** `gc_settings` keyed by config name, each with
   `override` and `effective`, and no per-node GC flag. Whether GC runs on a node is
   already visible through `CONFIG GET search-no-gc`.
2. **Schema fingerprint (settled).** Leave the overrides out of `schemaFingerprint`. They are
   operational tuning, not schema. Fingerprints are compared only between nodes on the
   same encoding version, so mixed versions are not the concern. Cost:
   `FT._LIST WITHCLUSTERSTATE` won't flag a shard that missed the change in a partial
   fan-out. The comment above `IndexSpec_RdbSave` asks for schema-defining members to
   be mirrored in the fingerprint; a line next to the new block says it is not one.
3. **Release lines (settled).** Master first, then a backport to 8.8-rse once T1–T5
   merge; whether it persists the overrides is decided then. See Release lines.
4. **Syntax (settled).** `CONFIG SET` with `search-*` names and an allowlist, replacing
   `GC SET` keywords.

## Testing strategy

- C++ unit tests for T1: saturation, the `INT_MAX` ms cap with and without jitter,
  restart when the effective interval differs from the armed one and no restart when it
  doesn't, the restart as a no-op in every no-timer state, on a retry timer and for a
  NULL context, a forced run leaving the scheduling state alone, a scheduled THREAD
  cycle and a cycle skipped by the threshold after a failed fork arming with the run
  interval.
- C++ unit tests for T2: the allowlist table (each row's name, range and id; lookup
  without regard to case; an unknown name); the threshold check with a per-index
  threshold under both policies, including 0, an unset value following a changed
  global, the other policy's names having no effect, the ratio still applying on top of
  a per-index threshold under THREAD; the queue-time copy (including a dropped index
  with an armed timer, `GCContext_FinishDrop`, and `QueueRun` returning early while a
  run holds the context); the interval lookup returning the global value for an
  unlinked index; RDB round trip at version 33 with values for both policies' names,
  and a load of version 29; a block with an unknown setting id of any value
  size loading with that setting skipped and one notice; and each load failure: a
  truncated block, a known id with a value of the wrong size, outside its range, or
  given twice.
- C++ unit tests for T5: the ratio rule under both policies, each policy reading only
  its own ratio name, a per-index ratio of 0 leaving the threshold alone, an empty
  index, threshold 0 with a ratio, values near the overflow limit, the queue-time copy
  of the ratio, RDB round trip with the ratio set and cleared, and a stored ratio above
  1,000,000 failing the load.
- Flow tests for T5: the scenarios in the spec delta under both policies, inheritance
  and `DEFAULT`, range errors, FT.INFO in RESP2 and RESP3.
- Flow tests for T1: an idle index below the threshold picks up a new global interval
  within one old period; a change in the capture-to-drain window
  (`SYNC_POINT_GC_BEFORE_REARM_POST`) takes effect on the next arm; a forced fork that
  fails leaves the run-interval timer; fork-failure retry still uses
  `search-fork-gc-retry-interval`; an interval above the cap arms for `INT_MAX` ms; the
  existing `test_gc.py` and `test_gc_thread.py` scheduling tests pass unchanged.
- Flow tests, standalone and cluster, under both policies: two indexes making progress
  with different values, syntax, arity and validation errors, names outside the
  allowlist and legacy names, case, all-or-nothing, aliases, ACL, unknown index,
  inheritance and `DEFAULT`, the other policy's names stored with no effect,
  `CONFIG SET` leaving timers alone, threshold 0, timer restart timing and the `DEFAULT`
  cases through the `FT.DEBUG` hook, repeated commands leaving the timer alone,
  `CONFIG SET` followed by `FT.ALTER` with the new value restarting the timer, updates
  while GC is queued, running, retrying or stopped, TEMPORARY rejection, `search-no-gc`
  nodes as master and as replica, FT.INFO in RESP2 and RESP3.
- Queued run keeps its threshold (T2): with `ENABLE_ASSERT`, park a run at
  `SYNC_POINT_GC_TASK_START`, change the threshold, and check that the parked run uses
  the old value and the next queued run uses the new one.
- Recovery flow tests: `DEBUG RELOAD`, full sync, failover, AOF and `BGREWRITEAOF`, slot
  migration of an index the target doesn't have yet.
- Disk GC: the existing tests pass unchanged after T1.

## Phase 2: Flex and FT.CREATE (tasks 6 and 7)

Designed with the rest so nothing is missed, and shipped after tasks 0–5. A per-index
GC policy and the self-service guardrail on the Confluence page stay unscheduled.

### Flex: `FT.ALTER ... CONFIG` on disk indexes (task 6)

- Users see the same command, names, ranges, inheritance, `DEFAULT` and FT.INFO as on
  RAM indexes. Disk GC reads `search-thread-gc-run-interval`,
  `search-thread-gc-clean-threshold` and `search-gc-clean-ratio-ppm`, so an index's values
  of those apply. `SCHEMA ADD`
  stays rejected on Flex.
- Disk GC compacts in-process on the shard's single GC thread instead of forking, so
  the fork-slot warning doesn't apply; an index that compacts often delays GC for the
  other indexes on the shard. Its threshold counts writes, deletes and updates, as the
  global setting does on disk today. A count-based pass needs at least one change, so
  threshold 0 doesn't compact an idle index; L0 file pressure also admits a pass.
- Command: remove `DiskDisabledCmd` from `FT.ALTER` and `_FT._ALTERIFNX`, both on the
  shards and on the coordinator. On Flex, the handler rejects every action except
  `CONFIG`, and the coordinator rejects before fan-out in both commands, with "FT.ALTER
  SCHEMA ADD is not supported in Redis Flex".
- Interval: `disk_gc.c` already reads the interval on the main thread when the timer is
  armed ([#12344](https://github.com/RediSearch/RediSearch/pull/12344) dropped the cached `intervalSec`); its
  `nextTimer` callback uses the lookup instead of the global.
- Threshold: disk GC's `prepareRun` already copies the threshold when a check is queued,
  and `periodicCb` checks only that copy; it reads the threshold through the lookup
  instead of the global.
- `GCContext_OnIntervalChanged` already does nothing while `GC_SCHED_PAUSED`; resuming
  arms with the effective interval.
- Persistence: none. The override block is written for every index after the disk
  block, so Flex indexes already carry it. Tests cover loading with and without
  `REDISMODULE_CTX_FLAGS_SST_RDB`.
- Clean ratio (if T5 ships): disk GC already applies `search-gc-clean-ratio-ppm`
  ([#12344](https://github.com/RediSearch/RediSearch/pull/12344)), with its change count (writes included) and
  document count; `prepareRun` reads it through the lookup instead of the global.
- Tests: the existing disk GC tests, unit tests for the disk callbacks, and Flex flow
  tests for the command and the `SCHEMA ADD` rejection on shards and the coordinator,
  inheritance, timer restart, threshold counting, FT.INFO, RDB round trip and
  replication.

### GC options in `FT.CREATE` (task 7)

- `FT.CREATE <index> ... [CONFIG SET <name> <value> ...] SCHEMA ...`, parsed by the same
  code as `FT.ALTER ... CONFIG SET` into the same stored fields. `SCHEMA` ends the pairs.
  `DEFAULT` is rejected at create time, since there is nothing to clear.
- RDB, replication and FT.INFO are unchanged. It works on RAM indexes, and on Flex once
  task 6 routes disk GC through the lookup. Until then Flex rejects the clause, so it
  never stores settings that disk GC ignores.
- `commands.json` gains the clause; regenerate `src/command_info/command_info.c`.
