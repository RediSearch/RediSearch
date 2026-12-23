# index-gc-settings (delta)

Parts marked (T5) depend on Product sign-off on the per-index clean ratio (decision 13,
MOD-20691). Until T5 ships, the ratio names are not on the allowlist,
`search-fork-gc-clean-ratio-ppm` does not exist, and under FORK there is no clean ratio.

The GC policy is fixed at load (`search-gc-policy`); THREAD is the default. These are
the names an index can hold its own value for, the allowlist:

| Name | Read under | Range |
| --- | --- | --- |
| `search-thread-gc-run-interval` | THREAD | 1 to `GC_MAX_INTERVAL_SEC` (2305843009213) seconds |
| `search-thread-gc-clean-threshold` | THREAD | 0 to 2^63−1 |
| `search-fork-gc-run-interval` | FORK | 1 to 2^63−1 seconds |
| `search-fork-gc-clean-threshold` | FORK | 0 to 2^63−1 |
| `search-gc-clean-ratio-ppm` (T5) | THREAD | 0 to 1,000,000 |
| `search-fork-gc-clean-ratio-ppm` (T5) | FORK | 0 to 1,000,000 |

Each range is the one `CONFIG SET` accepts for that name.

## ADDED Requirements

### Requirement: FT.ALTER sets per-index values of GC configs
`FT.ALTER <index> CONFIG SET <name> <value|DEFAULT> [<name> <value|DEFAULT> ...]` SHALL
set or clear the index's own value of each named config. `SET` SHALL be required. It
SHALL take at least one pair, each name at most once, in any order. A name SHALL match
an allowlist entry without regard to case; any other name SHALL be an error. A value
SHALL be an integer in the name's range. The command SHALL change no schema and trigger
no reindex. `FT.ALTER` SHALL keep its declared arity of at least six words. This
requirement covers RAM indexes. On a Flex (disk) node, `FT.ALTER ... CONFIG` SHALL return
an error and change nothing, as every `FT.ALTER` does there today; task 6 replaces this
with the Flex behavior.

#### Scenario: Set two configs
- **WHEN** the user executes
  `FT.ALTER idx CONFIG SET search-fork-gc-run-interval 100 search-fork-gc-clean-threshold 500`
- **THEN** the reply SHALL be `OK`
- **AND** on a FORK node `idx` SHALL use a run interval of 100 seconds and a clean
  threshold of 500

#### Scenario: Setting one keeps the others
- **WHEN** `idx` has its own `search-thread-gc-run-interval` 100 and
  `search-thread-gc-clean-threshold` 500
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-clean-threshold 50`
- **THEN** `idx` SHALL keep its run interval of 100

#### Scenario: Invalid command changes nothing
- **WHEN** the user executes
  `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 100 search-thread-gc-clean-threshold -1`
- **THEN** the command SHALL return an error
- **AND** neither value of `idx` SHALL change

#### Scenario: Shortest form
- **WHEN** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 10`
- **THEN** the reply SHALL be `OK`

#### Scenario: Names outside the allowlist
- **WHEN** the user executes `FT.ALTER idx CONFIG SET search-fork-gc-retry-interval 5`,
  `FT.ALTER idx CONFIG SET FORK_GC_RUN_INTERVAL 10`, or
  `FT.ALTER idx CONFIG SET search-default-dialect 2`
- **THEN** the command SHALL return an error naming the setting
- **AND** `idx` SHALL not change

#### Scenario: Name case
- **WHEN** the user executes `FT.ALTER idx CONFIG SET SEARCH-THREAD-GC-RUN-INTERVAL 10`
- **THEN** the reply SHALL be `OK`
- **AND** `idx` SHALL have its own `search-thread-gc-run-interval` 10

#### Scenario: Rejected forms
- **WHEN** the user executes `FT.ALTER idx CONFIG SET` with no pair, omits `SET`, repeats
  a name, omits a value, or gives a value outside the name's range, such as
  `search-thread-gc-run-interval 0`
- **THEN** the command SHALL return an error (the arity error when the command has fewer
  than six words, an error naming `SET` when another word follows `CONFIG`)

#### Scenario: SKIPINITIALSCAN is not accepted with CONFIG
- **WHEN** the user executes
  `FT.ALTER idx SKIPINITIALSCAN CONFIG SET search-thread-gc-run-interval 100`
- **THEN** the command SHALL return an error

#### Scenario: Unknown action
- **WHEN** the user executes `FT.ALTER idx FOO a b c`
- **THEN** the error SHALL name both `SCHEMA` and `CONFIG`

#### Scenario: Alias argument
- **WHEN** `alias` points to `idx`
- **AND** the user executes `FT.ALTER alias CONFIG SET search-thread-gc-run-interval 100`
- **THEN** `idx` SHALL get the value
- **AND** an index that `alias` points to later SHALL NOT get it

#### Scenario: Flex node
- **WHEN** the node runs Redis Flex
- **AND** the user executes `FT.ALTER idx CONFIG SET search-fork-gc-run-interval 100`, on
  a shard or through the coordinator
- **THEN** the command SHALL return an error
- **AND** `idx` SHALL have no value of its own

### Requirement: An index's value replaces the global where GC reads that global
Where GC reads an allowlisted global config for an index, it SHALL use the index's own
value of that name if it has one, and otherwise the global's current value. An index's
value for a name the node's policy doesn't read SHALL be accepted and stored, and SHALL
have no effect on that node. `DEFAULT` SHALL remove the index's value, so the index
follows the global again. Global values SHALL NOT be copied into an index.

#### Scenario: Inherited value follows CONFIG SET
- **WHEN** the node runs THREAD and `idx` has no `search-thread-gc-clean-threshold` of its
  own
- **AND** the user executes `CONFIG SET search-thread-gc-clean-threshold 10`
- **THEN** `idx` SHALL use a clean threshold of 10

#### Scenario: A value for the other policy
- **WHEN** the node runs THREAD
- **AND** the user executes `FT.ALTER idx CONFIG SET search-fork-gc-run-interval 100`
- **THEN** the reply SHALL be `OK`
- **AND** `idx` SHALL keep using `search-thread-gc-run-interval`
- **AND** `idx` SHALL keep the stored value, and use it if it is loaded on a FORK node

#### Scenario: DEFAULT follows the global
- **WHEN** `idx` has its own `search-thread-gc-run-interval` 100
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval DEFAULT`
- **THEN** `idx` SHALL use the global `search-thread-gc-run-interval` and follow later
  changes to it

### Requirement: Under THREAD the clean ratio applies on top of the clean threshold
Under THREAD, a scheduled cycle SHALL run only when the index's deletes and updates not
yet collected reach both its effective `search-thread-gc-clean-threshold` and its
effective `search-gc-clean-ratio-ppm` of its live documents. An index's own threshold
SHALL replace only the absolute threshold; the ratio SHALL still apply. Until T5, the
ratio SHALL be the global `search-gc-clean-ratio-ppm` for every index.

#### Scenario: A threshold override does not lower the bar below the ratio
- **WHEN** the node runs THREAD with `search-gc-clean-ratio-ppm` 1000
- **AND** `idx` has its own `search-thread-gc-clean-threshold` 10
- **AND** 500 documents were deleted since its last cycle, leaving 1,000,000 live
  documents
- **THEN** the next scheduled cycle SHALL NOT clean, because 500 is below 1000 ppm of
  1,000,000
- **AND** once 1000 documents are deleted, the next scheduled cycle SHALL clean

### Requirement: Thresholds and interval limits
A scheduled GC cycle SHALL be skipped while the number of documents deleted or updated
since the last cycle is below the effective clean threshold, or below the effective
clean ratio where one applies. So with a clean threshold of 0 and no ratio, every
scheduled cycle cleans. GC SHALL arm no timer for longer than `INT_MAX` milliseconds: a
longer interval, global or per index, SHALL be armed for `INT_MAX` milliseconds, and when
that timer fires GC SHALL run the scheduled cycle, so such an index is checked every
`INT_MAX` milliseconds.

#### Scenario: Interval longer than one module timer can wait
- **WHEN** the run-interval timer of `idx` is waiting
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 2305843009213`
- **THEN** the reply SHALL be `OK`
- **AND** the GC timer of `idx` SHALL be armed for `INT_MAX` milliseconds, with no
  arithmetic overflow

#### Scenario: Interval above the name's range
- **WHEN** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 2305843009214`
- **THEN** the command SHALL return an error

#### Scenario: Ratio out of range (T5)
- **WHEN** the user executes `FT.ALTER idx CONFIG SET search-gc-clean-ratio-ppm 1000001`,
  or gives a negative or fractional ratio
- **THEN** the command SHALL return an error

### Requirement: The clean ratio can be set per index (T5)
With `N` the effective clean threshold and `r` the effective clean ratio, in parts per
million, a scheduled cycle SHALL clean only when the index's deletes and updates not yet
collected reach `N` and, when `r` is not 0, also `⌊r × live / 1,000,000⌋`, computed
without overflow, where `live` is the number of documents the index holds when the cycle
checks, after the deletions it counts. `N` and `r` SHALL be the values in effect when the
run was queued. This rule SHALL apply under both policies. Under THREAD `r` SHALL be the index's `search-gc-clean-ratio-ppm`, under FORK
its `search-fork-gc-clean-ratio-ppm`, each falling back to that global.
`search-fork-gc-clean-ratio-ppm` SHALL be a new global config, 0 to 1,000,000, default 0,
and `search-gc-clean-ratio-ppm` SHALL keep its default of 1000.

#### Scenario: A ratio override lowers the bar on a large index
- **WHEN** the node runs THREAD with a clean threshold of 100 and
  `search-gc-clean-ratio-ppm` 1000
- **AND** `idx` has its own `search-gc-clean-ratio-ppm` 200
- **AND** 300 documents were deleted since its last cycle, leaving 1,000,000 live
  documents
- **THEN** the next scheduled cycle SHALL clean, because 300 reaches both 100 and 200 ppm
  of 1,000,000

#### Scenario: Ratio 0 leaves the clean threshold alone
- **WHEN** the node runs THREAD and `idx` has its own `search-gc-clean-ratio-ppm` 0 and a
  clean threshold of 100
- **AND** 100 documents were deleted since its last cycle, leaving 1,000,000 live
  documents
- **THEN** the next scheduled cycle SHALL clean

#### Scenario: Ratio under FORK
- **WHEN** the node runs FORK with a clean threshold of 100
- **AND** `idx` has its own `search-fork-gc-clean-ratio-ppm` 10000
- **AND** 150 documents were deleted since its last cycle, leaving 20,000 live documents
- **THEN** the next scheduled cycle SHALL NOT fork, because 150 is below 10000 ppm of
  20,000
- **AND** once 200 documents are deleted, the next scheduled cycle SHALL fork

#### Scenario: FORK unchanged by default
- **WHEN** the node runs FORK and neither `idx` nor the global sets
  `search-fork-gc-clean-ratio-ppm`
- **THEN** `idx` SHALL fork exactly as it would with its clean threshold alone

#### Scenario: THREAD's ratio doesn't reach FORK
- **WHEN** the node runs FORK and `search-gc-clean-ratio-ppm` is 1000
- **THEN** no index SHALL wait for that ratio

#### Scenario: Empty index
- **WHEN** `idx` has no live documents and a clean threshold of 100
- **AND** 100 documents were deleted since its last cycle
- **THEN** the next scheduled cycle SHALL clean, whatever its ratio

### Requirement: Interval changes restart a waiting timer
When `FT.ALTER ... CONFIG` sets or clears a run-interval name of the index while its
run-interval timer is waiting, and the effective run interval of the node's policy
differs from the interval that timer was armed with, the timer SHALL restart from the
command with the new interval, and new jitter where the policy draws one. So setting the
other policy's run interval restarts the timer only when a global `CONFIG SET` changed the
interval it was armed with. When the new
effective interval equals the armed one (the same value again, or `DEFAULT` when the
global value equals it), the timer SHALL NOT restart. The command SHALL NOT start a GC
run. When no run-interval timer is waiting (a cycle queued or running, GC stopped or
paused, or the waiting timer is a fork retry), the next run-interval arm SHALL use the
latest effective interval.

A change to the effective clean threshold or (T5) ratio SHALL apply to scheduled runs
queued after it. A run is queued when its timer fires. A run that is already queued or
running, cleaning or not, SHALL keep the values it started with. So raising the
threshold while a run is queued can let that run clean once more, and lowering it
applies one run later.

A global `CONFIG SET` SHALL NOT restart any waiting timer: an index that follows the
global SHALL use the new value when its waiting timer next fires, at most `INT_MAX`
milliseconds (about 24.86 days) later, or at once when `FT.ALTER ... CONFIG SET` sets or
clears that name for it.

#### Scenario: Lowering a long interval
- **WHEN** the node runs FORK and the GC timer of `idx` was armed 50 seconds ago with a
  run interval of 1000
- **AND** the user executes `FT.ALTER idx CONFIG SET search-fork-gc-run-interval 10`
- **THEN** the timer of `idx` SHALL restart, with more than 9 seconds and less than 20
  seconds left

#### Scenario: Global change does not change a waiting timer
- **WHEN** the node runs THREAD, `idx` has no run interval of its own, and its timer is
  waiting
- **AND** the user executes `CONFIG SET search-thread-gc-run-interval 1`
- **THEN** the timer of `idx` SHALL NOT restart
- **AND** the next run-interval arm of `idx` SHALL use an interval of 1

#### Scenario: FT.ALTER after a global change restarts the timer
- **WHEN** the node runs THREAD, `idx` has no run interval of its own, and its
  run-interval timer was armed with a global interval of 1000
- **AND** the user executes `CONFIG SET search-thread-gc-run-interval 10`
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 10`
- **THEN** the timer of `idx` SHALL restart, with at most 10 seconds left

#### Scenario: Repeating the command does not postpone GC
- **WHEN** `idx` has its own `search-thread-gc-run-interval` 100 and its run-interval
  timer, armed with 100, is waiting
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 100`
  again
- **THEN** the timer of `idx` SHALL NOT restart

#### Scenario: The other policy's interval leaves the timer alone
- **WHEN** the node runs THREAD and the run-interval timer of `idx` is waiting, armed with
  the index's current effective `search-thread-gc-run-interval`
- **AND** the user executes `FT.ALTER idx CONFIG SET search-fork-gc-run-interval 10`
- **THEN** the timer of `idx` SHALL NOT restart

#### Scenario: DEFAULT with a value equal to the global
- **WHEN** `idx` has its own run interval equal to the global and its run-interval timer,
  armed with that value, is waiting
- **AND** the user sets that name to `DEFAULT`
- **THEN** the timer of `idx` SHALL NOT restart

#### Scenario: DEFAULT with a different value
- **WHEN** `idx` has its own run interval that differs from the global and its
  run-interval timer, armed with it, is waiting
- **AND** the user sets that name to `DEFAULT`
- **THEN** the timer of `idx` SHALL restart from the command with the global run interval

#### Scenario: A queued run keeps its threshold
- **WHEN** a scheduled GC run for `idx` is queued but has not started
- **AND** the user changes the clean threshold of `idx`
- **THEN** that run SHALL use the threshold in effect when it was queued
- **AND** the next run queued for `idx` SHALL use the new threshold

### Requirement: Only a failed scheduled fork keeps an index on the retry interval
After a failed scheduled fork, the next timer SHALL use the fork retry interval. A
forced run SHALL NOT change which interval the next timer uses. A scheduled cycle that
skips because the count is below the threshold, and a scheduled THREAD cycle, SHALL arm
the next timer with the run interval, whether or not the previous fork failed.

#### Scenario: Raising the threshold after a failed fork
- **WHEN** a scheduled fork of `idx` failed and its retry timer is waiting
- **AND** the clean threshold of `idx` is raised above its count
- **THEN** the retry cycle SHALL NOT fork
- **AND** the next timer of `idx` SHALL use the run interval, not the retry interval

#### Scenario: A forced fork fails
- **WHEN** the run-interval timer of `idx` is waiting
- **AND** a forced run of `idx` fails to fork
- **THEN** the next timer of `idx` SHALL use the run interval

### Requirement: Overrides are durable and consistent across nodes
Overrides SHALL be saved in the RDB, replicated, and written to the AOF. An index created
on a shard by slot migration SHALL arrive with its overrides. Every node SHALL store an
override, including nodes started with `search-no-gc` and nodes whose policy doesn't
read that name, where it SHALL have no effect. Dropping an index SHALL drop its
overrides. On a cluster, the coordinator SHALL send `FT.ALTER ... CONFIG` to every shard
and SHALL return `OK` only when every shard applies it. A shard that rejects it, for
example under `deny-oom` or on a version without the command, SHALL leave the other
shards' changes in place, and the coordinator SHALL return an error. Running the same
command again SHALL bring every shard to the same overrides. These guarantees hold only
once every node is upgraded: an older shard drops the overrides of an index it receives
by slot migration, and an older binary can't load the RDB.

#### Scenario: A shard rejects the command
- **WHEN** one shard of a cluster rejects
  `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 100` and the others apply it
- **THEN** the coordinator SHALL return an error
- **AND** the shards that applied it SHALL keep the value 100
- **AND** once the rejecting shard accepts writes again, running the same command SHALL
  give every shard the value 100

#### Scenario: Survives restart
- **WHEN** `idx` has its own `search-fork-gc-clean-threshold` 0
- **AND** the node restarts from its RDB
- **THEN** `idx` SHALL still have its own `search-fork-gc-clean-threshold` 0

#### Scenario: Node without GC
- **WHEN** the node was started with `search-no-gc`
- **AND** the user executes `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 100`
- **THEN** the reply SHALL be `OK`
- **AND** FT.INFO SHALL report the value

#### Scenario: Recreated index starts without overrides
- **WHEN** `idx` with overrides is dropped and created again
- **THEN** the new `idx` SHALL have no overrides

#### Scenario: Older RDB
- **WHEN** a node loads an RDB written with index encoding version 29 or lower
- **THEN** every index SHALL load with no overrides

#### Scenario: Setting from a newer version
- **WHEN** a node loads an RDB whose override block holds a setting it does not know,
  with a value of any size
- **THEN** the load SHALL succeed
- **AND** the index SHALL keep every override the node knows, ignoring the unknown one
- **AND** the node SHALL log one notice for the whole load (for an index received by slot
  migration, one notice for that index)

#### Scenario: Known setting with an invalid value
- **WHEN** a node loads an RDB whose override block ends early, or holds a known setting
  with a value of the wrong size or outside its name's range, such as a run interval of 0
- **THEN** the load SHALL fail as corrupt

#### Scenario: Setting given twice
- **WHEN** a node loads an RDB whose override block holds the same known setting twice
- **THEN** the load SHALL fail as corrupt

### Requirement: TEMPORARY indexes reject GC overrides
`FT.ALTER ... CONFIG` on a TEMPORARY index SHALL return an error and change nothing.

#### Scenario: TEMPORARY index
- **WHEN** `tmp` was created with `TEMPORARY`
- **AND** the user executes `FT.ALTER tmp CONFIG SET search-thread-gc-run-interval 100`
- **THEN** the command SHALL return an error

#### Scenario: FT.INFO of a TEMPORARY index
- **WHEN** `tmp` was created with `TEMPORARY`
- **THEN** FT.INFO of `tmp` SHALL have no `gc_settings` section

### Requirement: FT.INFO reports GC settings
FT.INFO SHALL include a `gc_settings` map keyed by config name. It SHALL hold every
allowlisted name the index's GC reads on this node (under THREAD,
`search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and (T5)
`search-gc-clean-ratio-ppm`; under FORK, `search-fork-gc-run-interval`,
`search-fork-gc-clean-threshold` and (T5) `search-fork-gc-clean-ratio-ppm`; on a disk
index, `search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and (T5)
`search-gc-clean-ratio-ppm`), and every
other allowlisted name the index has a value for. Each SHALL be a map with `override`
(the index's own value, or null when it follows the global) and `effective` (the value
in use: the index's value or the global's), both integers, intervals in seconds and as
set, before the timer caps them. A name this node's GC doesn't read SHALL have a null
`effective`. On a disk index, `effective` SHALL be the global value of each name disk GC
reads, even when the index has its own value, because disk GC does not read per-index
values. A null SHALL be a RESP3 null
and a RESP2 nil bulk string. The section SHALL be present for every index except
TEMPORARY indexes, in RESP2 and RESP3, standalone and through the coordinator, which
SHALL report the section from the first shard reply that has one and SHALL omit it when
no shard sends one. On a node started with
`search-no-gc`, the names SHALL be those of its `search-gc-policy`.

#### Scenario: Inherited setting
- **WHEN** the node runs THREAD, `idx` has no run interval of its own, and
  `search-thread-gc-run-interval` is 7
- **THEN** FT.INFO SHALL report `search-thread-gc-run-interval` with `override` null and
  `effective` 7

#### Scenario: Overridden setting
- **WHEN** the node runs FORK and `idx` has its own `search-fork-gc-clean-threshold` 0
- **THEN** FT.INFO SHALL report `search-fork-gc-clean-threshold` with `override` 0 and
  `effective` 0

#### Scenario: A value the node's policy doesn't read
- **WHEN** the node runs THREAD and `idx` has its own `search-fork-gc-run-interval` 100
- **THEN** FT.INFO SHALL report `search-fork-gc-run-interval` with `override` 100 and
  `effective` null

#### Scenario: Disk index (T5)
- **WHEN** the node runs Redis Flex
- **THEN** FT.INFO of a disk index SHALL report `search-gc-clean-ratio-ppm` with
  `override` null and `effective` the global value
- **AND** it SHALL have no `search-fork-gc-clean-ratio-ppm`

#### Scenario: Disk index with its own value
- **WHEN** the node runs Redis Flex and a disk index has its own
  `search-thread-gc-clean-threshold` 0, loaded from an RDB
- **THEN** FT.INFO SHALL report it with `override` 0 and `effective` the global
  `search-thread-gc-clean-threshold`
