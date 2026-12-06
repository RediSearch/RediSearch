# Flex disk GC scheduling

Flex starts disk GC on the in-process GC worker when an index is created or
restored. The base check interval is five seconds, capped by the configured age
interval. Timer jitter spreads checks across indexes and shards. Each admitted
pass compacts the index's TEXT, TAG, INDEXMISSING, NUMERIC/GEO and slot postings.

## Configuration

| Setting | Meaning on Flex |
| --- | --- |
| `search-thread-gc-run-interval` | Age interval in seconds (default 300). The clock starts when the worker first observes pending work. |
| `search-thread-gc-clean-threshold` | Number of obsolete document IDs required for early cleanup (default 10,000). Updating an indexed document invalidates its old ID just as deleting the key does. The age trigger uses the same limit for combined writes, updates and deletes. |

Flex shares the interval and threshold setting names with the RAM THREAD
collector and uses its own defaults and admission rules. The
`search-gc-clean-ratio-ppm` setting applies to RAM THREAD GC. Flex chooses its
disk collector independently of the RAM GC policy.

On Flex, `search-fork-gc-run-interval` and `search-fork-gc-clean-threshold`
retain their historical defaults (300 seconds and 10,000). Migrate overrides
of those keys to the corresponding THREAD settings to tune the disk collector.

An unset THREAD setting uses the module's Flex default. If an operator tunes
an Enterprise database to a THREAD interval of seven seconds or a threshold
of 100, the live shard accepts the value. The Enterprise control plane's
module v2 config writer omits those overrides from `redis.conf` because
they equal the RAM defaults in its model. On restart, a Flex shard uses
its own default for each omitted setting.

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
| Obsolete document IDs | At least one obsolete ID is pending, and the count reaches the clean threshold. |
| Age | Pending work has reached the age interval, and there is a pending obsolete ID or the combined write, update and delete count reaches the clean threshold. |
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
its captured change counters. The next automatic pass follows the admission
rules above.

Admission reasons are logged at verbose level. The worker samples storage
metadata outside the schema-map locks. The scheduler adds fixed-size state
per index.
