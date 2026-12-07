# Flex disk GC scheduling

Flex starts disk GC on the in-process GC worker when an index is created or
restored. Pressure checks use a ten-second base interval with jitter to spread
them across indexes and shards. The timer caps the next scheduled check at the
compaction deadline while that deadline is still ahead. Each admitted pass
compacts the index's TEXT, TAG, INDEXMISSING, NUMERIC/GEO and slot postings.
An interval-triggered pass can rewrite already-compacted postings on an idle
index.

## Configuration

| Setting | Meaning on Flex |
| --- | --- |
| `search-thread-gc-run-interval` | Maximum interval between compaction attempts (default 300 seconds). The clock starts when the collector is created and resets when an attempt ends. An idle index also becomes eligible when the interval elapses. |
| `search-thread-gc-clean-threshold` | Minimum number of obsolete document IDs required for early cleanup (default 10,000). Updating an indexed document invalidates its old ID just as deleting the key does. |
| `search-gc-clean-ratio-ppm` | Additional early cleanup threshold in parts per million of the live document count (default 1,000, or 0.1%). A value of zero disables the ratio. |

Flex shares the interval and threshold setting names with the RAM THREAD
collector and uses its own interval and count defaults. Flex chooses its disk
collector independently of the RAM GC policy.

On Flex, `search-fork-gc-run-interval` and `search-fork-gc-clean-threshold`
retain their historical defaults (300 seconds and 10,000). Migrate overrides
of those keys to the corresponding THREAD settings to tune the disk collector.

Unset settings use the module's Flex defaults.

The main thread captures the settings when it queues a pass. A runtime update
applies to the next pass queued and does not re-arm an existing timer.
Queueing, pause windows and execution can delay reclamation.

## Triggers

At each check, automatic GC requires a live, enabled index with storage
background work available and no other pending pass. Pressure triggers use
the previous attempt's postings duration as a cooldown. The interval trigger
takes priority over that cooldown. The first matching rule admits the pass.

| Signal | Condition |
| --- | --- |
| Interval | The configured interval has elapsed since the last compaction attempt ended, or since the collector was created. |
| Obsolete document IDs | At least one obsolete ID is pending and the count meets both the fixed threshold and the ratio threshold. The ratio threshold is the live document count multiplied by the configured ratio and rounded down. |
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
deleted IDs until every required column family has completed. The attempt
resets the interval clock and the next pass follows the admission rules above.

Admission reasons are logged at verbose level. The worker samples storage
metadata outside the schema-map locks. The scheduler adds fixed-size state
per index.
