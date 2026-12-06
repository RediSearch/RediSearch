# Flex disk GC scheduling

Flex schedules disk GC on the existing in-process GC worker when an index is
created or restored. The worker checks for pressure every five seconds, plus
jitter. A shorter fallback interval caps the base check interval. Each admitted
pass uses the full postings cleanup, including TEXT, TAG, INDEXMISSING,
NUMERIC/GEO and slot postings.

## Configuration

| Setting | Meaning on Flex |
| --- | --- |
| `search-fork-gc-run-interval` | Age fallback in seconds (default 300). Starts when the worker first observes pending work. An outstanding deletion or a batch that meets the change-count threshold becomes eligible at this age. |
| `search-fork-gc-clean-threshold` | Pending deleted IDs required for early cleanup (default 10,000). For the age fallback, the same value is compared with the sum of writes, updates and deletes. |

The names are retained for compatibility with existing configuration. For RAM
indexes using FORK, they still control the periodic fork collector. The
`search-thread-gc-*` settings apply to the RAM THREAD collector. Flex chooses
its disk collector independently of the RAM GC policy.

The check interval, cooldown and L0 threshold are scheduler internals. Runtime
configuration changes are observed by the next check and do not re-arm a timer
that is already scheduled. The fallback is an eligibility deadline. Queueing,
pause windows, cooldown and execution can add time before reclamation.

## Admission on the GC worker

The worker observes notifications and outstanding deleted IDs, including
restored IDs and deferred deletes. It records the first observation with a
monotonic clock. There is at most one GC pass pending per index.

After a pass ends, automatic GC waits for the duration of that pass's postings
work before admitting another. The next eligible check admits an interrupted
pass for retry, pending deleted IDs at the count threshold, work at the age
fallback, or L0 files at the backend threshold. A small insert-only batch does
not qualify by age alone. The write fallback still gives postings consolidation
and numeric maintenance an opportunity when there are few L0 files.

The SpeedB backend checks for six L0 files in any individual GC-owned column
family, following the first count-based eligibility of the default hybrid
compaction picker. The count is sampled even without writes, so reopened indexes
with existing L0 files are covered. Doc-table and vector storage are managed
separately. The L0 signal concerns file count. SpeedB's automatic picker also
considers running compactions, overlap and size pressure when choosing work.

The worker samples storage metadata after releasing schema-map locks. A run
captures and subtracts change counters, preserving concurrent writes. A retry
restores the captured counts and preserves the age of outstanding work, even
when an L0-only pass has no change counters and no longer meets the file
threshold. Forced requests bypass eligibility and cooldown while respecting
pause and teardown gates.

Each pass uses the existing rules for compaction, collector application,
consistency windows and retirement of only the deleted IDs the backend has
processed. Admission reasons are logged at verbose level. The scheduler adds one
fixed-size policy state per index.
