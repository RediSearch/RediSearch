# Flex disk GC scheduling

Flex starts scheduling disk GC when an index is created or restored. The Redis
main thread arms the timer and the existing in-process GC worker checks for
pressure. Each admitted pass compacts the index's TEXT, TAG, INDEXMISSING,
NUMERIC/GEO and slot postings.

## Configuration

| Setting | Meaning on Flex |
| --- | --- |
| `search-thread-gc-run-interval` | Base delay between pressure checks, shared by all indexes on the shard (default 10 seconds). |
| `search-thread-gc-clean-threshold` | Minimum number of document changes for count-based compaction (default 10,000). Each committed insert, update, or delete counts once. |
| `search-gc-clean-ratio-ppm` | Additional threshold for count-based compaction in parts per million of the live document count (default 1,000, or 0.1%). A value of zero disables the ratio. |

Flex shares the interval and threshold setting names with the RAM THREAD
collector and uses its own interval and count defaults. Flex chooses its disk
collector independently of the RAM GC policy.

On Flex, `search-fork-gc-run-interval` and `search-fork-gc-clean-threshold`
retain their historical defaults (300 seconds and 10,000). Migrate overrides
of those keys to the corresponding THREAD settings to tune the disk collector.

Unset settings use the module's Flex defaults. Each index adds a random offset
of up to half the configured delay to spread checks across the shard. The offset
stays fixed for that index while the setting is unchanged. The default arms
timers for 10 to 15 seconds.

The main thread captures the two change thresholds when it queues a check. It
reads the live interval whenever it arms a timer. An already armed timer keeps
its scheduled time. Queueing, pause windows and execution can delay the next check.

## Triggers

At each check, automatic GC requires a live, enabled index with storage
background work available. Each index can have one queued or running pass.
The first matching rule admits the pass.

| Signal | Condition |
| --- | --- |
| Document changes | The change count is nonzero and meets both thresholds. The ratio threshold is the live document count multiplied by the configured ratio and rounded down. |
| L0 pressure | Any one column family compacted by the GC pass has reached the backend file threshold. |

SpeedB's backend uses twelve L0 files in one column family, matching the
file-count boundary at which its default hybrid picker considers L0 pressure
urgent. One full Search GC pass processes the whole index. The worker checks
file counts even without fresh writes, covering reopened indexes with existing
L0 files. SpeedB manages automatic compaction for doc-table and vector storage
separately.

On a quiet index, obsolete postings and deleted-ID markers remain until a pressure
trigger or a manual pass collects them. Shortening the interval makes checks more
frequent and leaves the admission thresholds in effect.

A debug force request bypasses the automatic triggers. It still
requires a live index and available storage background work. With
`GC_FORCEINVOKE ... COMPACT_ALL`, a successful postings pass is followed by
compaction of the doc table and vectors.

## Interrupted passes

A consistency window can cancel manual compaction partway through a postings
pass. Any completed compactions stay committed, and the backend keeps the
deleted IDs until every required column family has completed. A successful
pass clears the changes counted at its start. Changes during the pass and
changes from interrupted passes remain eligible for the next check. On
restore, existing obsolete IDs seed the count.

Admission reasons are logged at verbose level. The worker samples storage
metadata outside the schema-map locks. The scheduler adds fixed-size state
per index.
