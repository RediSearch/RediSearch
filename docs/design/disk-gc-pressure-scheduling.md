# Flex disk GC scheduling

Flex starts disk GC on the in-process GC worker when an index is created or
restored. The base check interval is five seconds, capped by the configured age
interval. Timer jitter spreads checks across indexes and shards. Each admitted
pass compacts the index's TEXT, TAG, INDEXMISSING, NUMERIC/GEO and slot postings.

## Configuration

| Setting | Meaning on Flex |
| --- | --- |
| `search-thread-gc-run-interval` | Age interval in seconds (default 300). The clock starts when the worker first observes pending work. |
| `search-thread-gc-clean-threshold` | Pending deleted IDs required for early cleanup (default 10,000). The age trigger uses the same limit for combined writes, updates and deletes. |

Flex shares the interval and threshold setting names with the RAM THREAD
collector and uses its own defaults and admission rules. The
`search-gc-clean-ratio-ppm` setting applies to RAM THREAD GC. Flex chooses its
disk collector independently of the RAM GC policy.

Migrate any Flex overrides of `search-fork-gc-run-interval` and
`search-fork-gc-clean-threshold` to the corresponding THREAD settings. On
Redis Enterprise, the BDB model currently omits the RAM defaults of seven
seconds and 100 deleted IDs when writing `redis.conf`. At those values, a Flex
shard can take its own defaults after a restart.

The main thread captures the settings when it queues a pass. A runtime update
applies to the next pass queued and does not re-arm an existing timer. The
interval determines when work becomes eligible. Queueing, pause windows,
cooldown and execution can add time before reclamation.

## Triggers

At each check, automatic GC requires a live, enabled index with storage
background work available and no other pending pass. After a pass ends, GC
waits for the duration of that pass's postings work before admitting another
automatic pass. The first matching rule admits the pass.

| Signal | Condition |
| --- | --- |
| Deletion pressure | At least one deleted ID is pending, and the count reaches the clean threshold. |
| Age | Pending work has reached the age interval, and there is a pending deletion or the combined write, update and delete count reaches the clean threshold. |
| L0 pressure | Any one column family compacted by the GC pass has reached the backend file threshold. |

SpeedB's backend uses twelve L0 files in one column family, matching the
file-count boundary at which its default hybrid picker considers L0 pressure
urgent. One full Search GC pass processes the whole index. The worker checks
file counts even without fresh writes, covering reopened indexes with existing
L0 files. SpeedB manages automatic compaction for doc-table and vector storage
separately.

A debug force request bypasses the automatic triggers and cooldown. It still
requires a live index and available storage background work. With
`GC_FORCEINVOKE ... COMPACT_ALL`, a successful postings pass is followed by
compaction of the doc table and vectors.

## Interrupted passes

A consistency window can cancel manual compaction partway through a postings
pass. Any completed compactions stay committed, and the backend keeps the
deleted IDs until every required column family has completed. The worker restores
its captured change counters. The next automatic pass requires deletion
pressure, age, or L0 pressure.

Admission reasons are logged at verbose level. The worker samples storage
metadata outside the schema-map locks. The scheduler adds fixed-size state
per index.
