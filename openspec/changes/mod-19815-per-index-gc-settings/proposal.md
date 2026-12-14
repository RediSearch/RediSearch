# Per-index GC settings (`FT.ALTER <index> CONFIG SET`)

## Why

RAM-index GC is tuned by node-wide settings for the active GC policy, which is chosen at
load (`search-gc-policy`). THREAD, the default since
[#12199](https://github.com/RediSearch/RediSearch/pull/12199), reads
`search-thread-gc-run-interval`, `search-thread-gc-clean-threshold` and
`search-gc-clean-ratio-ppm`. FORK reads `search-fork-gc-run-interval` and
`search-fork-gc-clean-threshold`. Every index on the node gets the same values, but
indexes differ widely in size and update rate. A small index that is rewritten all day
needs frequent cleanup. A large, mostly static index gains nothing from frequent cycles.
Under FORK each cycle that cleans also forks and holds Redis's single fork slot, which
can delay BGSAVE and replica sync
([MOD-18645](https://redislabs.atlassian.net/browse/MOD-18645)). Under THREAD a cycle
forks nothing, but it still costs CPU and time on the GC pool.

Today users work around this by rebuilding a hot index and switching an alias to the
new copy just to drop its garbage
([MOD-19545](https://redislabs.atlassian.net/browse/MOD-19545)). The same request asks
for a threshold relative to index size. THREAD already has one, the clean ratio, and T5
lets an index override it under either policy. Tracked as epic
[MOD-19815](https://redislabs.atlassian.net/browse/MOD-19815).

## What Changes

A new `FT.ALTER` action sets or clears an index's own value of a global GC config:

```
FT.ALTER <index> CONFIG SET <name> <value|DEFAULT> [<name> <value|DEFAULT> ...]
```

- `<name>` is a `CONFIG SET` name, matched without regard to case as `CONFIG SET` does.
  Only names on an explicit allowlist are accepted; any other name, including a legacy
  `FT.CONFIG` name, is an error, so the command doesn't suggest that every config can be
  set per index. The allowlist is the GC configs that decide when an index is cleaned:

  | Name | Read under |
  | --- | --- |
  | `search-thread-gc-run-interval` | THREAD |
  | `search-thread-gc-clean-threshold` | THREAD |
  | `search-fork-gc-run-interval` | FORK |
  | `search-fork-gc-clean-threshold` | FORK |
  | `search-gc-clean-ratio-ppm` (T5) | THREAD |
  | `search-fork-gc-clean-ratio-ppm` (T5, new) | FORK |

  A later per-index setting is one more allowlist entry.
- An index's value of a name replaces the global wherever GC reads that global for the
  index. A value for a name the node's policy doesn't read is accepted and stored, but
  has no effect on that node, so every node of a shard stores the same values.
- At least one pair, each name at most once, in any order. Setting one keeps the
  others. `SET` is required, so the shortest command,
  `FT.ALTER idx CONFIG SET search-thread-gc-run-interval 10`, has six words, the same
  minimum as `FT.ALTER ... SCHEMA ADD`. `FT.ALTER` keeps its declared arity of `-6`.
- `DEFAULT` removes the index's value, so the index follows the global again, including
  later `CONFIG SET` changes. Global values are never copied into an index.
- Each name accepts the range `CONFIG SET` accepts for it. Under THREAD, a per-index
  `search-thread-gc-clean-threshold` replaces only the absolute threshold: the clean
  ratio still applies on top, so on a large index it alone can't lower the bar below the
  ratio. Threshold 0 means what it means globally today: under FORK a cycle forks every
  interval, even when nothing was deleted; under THREAD the ratio still decides.
- Pending Product sign-off (T5): a per-index clean ratio, in parts per million of the
  live documents. A scheduled cycle runs only when the index's deletes reach both the
  clean threshold and that share of its live documents, the rule THREAD uses today, now
  under FORK too. Under THREAD the per-index ratio is `search-gc-clean-ratio-ppm`; under
  FORK it is `search-fork-gc-clean-ratio-ppm`, a new global that defaults to 0, which
  turns the ratio off, so FORK behaves as today unless it is set. The two globals stay
  separate: one shared config would start gating every FORK index on THREAD's 0.1% after
  an upgrade.
- The command is all-or-nothing, changes no schema, and triggers no reindex.
- A new run interval restarts the index's waiting timer from the command, when the
  effective interval differs from the one that timer was armed with. A global
  `CONFIG SET` of an interval still reaches each index when its waiting timer next
  fires, as today, at most about 24.86 days later: it touches no timer, instead of
  walking every index. A new threshold or ratio applies to
  runs queued after the change; a run already queued or running keeps the values it
  started with.
- GC caps the delay it arms at `INT_MAX` milliseconds (about 24.86 days), the longest one
  Redis module timer can wait, so a longer interval, global or per index, behaves as that
  delay instead of making Redis's timer loop spin or stop.
- Overrides are saved in the RDB, replicated, and written to the AOF. On a cluster,
  `FT.ALTER` on the coordinator is sent to every shard. If a shard rejects it, the
  other shards keep the change, the command returns an error, and running it again
  brings the shards back in line.
- Given an alias, the command changes the index the alias points to at that moment.
- `FT.INFO` gains a `gc_settings` section keyed by the same config names, with the
  index's value and the effective value of each. Later settings are added to it as new
  keys.
- `FT.ALTER ... CONFIG` is rejected on TEMPORARY indexes, which have no GC, and on Flex
  nodes, as every `FT.ALTER` is there today, until task 6. It is accepted and stored on
  nodes started with `search-no-gc`, where it has no effect.
- Overrides are saved at index encoding version 30, which master reserved for them; the
  current version stays 33. They are a list of tagged entries, so later settings need
  no further version bump. Use the command only once every node is upgraded: an older
  binary can't load an RDB above its own encoding version, and an older
  shard drops the overrides of an index it receives by slot migration (see `design.md`,
  Edge cases).
- The error for an unknown `FT.ALTER` action names both `SCHEMA` and `CONFIG`.
- The scheduler rework (T1) also changes indexes without overrides: a forced run's fork
  result no longer moves the schedule onto or off the retry interval; an interval longer
  than one Redis module timer can wait is capped instead of making the timer loop spin
  or stop; and a `CONFIG SET` made between the GC thread's read of the interval and the
  timer re-arm takes effect at that arm instead of being lost.

### Later phase

Designed here (`design.md`, Phase 2) and shipped after tasks 0–5:

- Disk (Flex) indexes, task 6 ([MOD-21052](https://redislabs.atlassian.net/browse/MOD-21052)).
  `FT.ALTER <index> CONFIG SET` works on Flex with the same names, ranges, inheritance and
  FT.INFO; disk GC reads `search-thread-gc-run-interval`,
  `search-thread-gc-clean-threshold` and `search-gc-clean-ratio-ppm`, so those apply. `SCHEMA ADD` stays rejected there.
  Disk GC compacts in-process instead of forking, and its threshold counts writes as well
  as deletes and updates, as the global setting does on disk today.
- GC options in `FT.CREATE`, task 7
  ([MOD-21053](https://redislabs.atlassian.net/browse/MOD-21053)): the same `CONFIG SET`
  clause before `SCHEMA`, for RAM indexes, and for Flex indexes once task 6 has shipped.
  Until task 7, running `FT.ALTER` right after `FT.CREATE` covers the rebuild and
  alias-swap pattern, because the new index has no deletes yet.

### Release lines

The feature lands on master first. A backport to 8.8-rse follows once tasks 1–5 are
merged on master. Whether it persists the overrides is decided then (see `design.md`,
Release lines).

### Non-goals

- Per-index values for configs other than the allowlisted GC settings.
- A per-index GC policy. The policy is fixed at load for the whole node, and a doc table
  keeps the deleted-ID set the THREAD GC
  ([#12035](https://github.com/RediSearch/RediSearch/pull/12035)) needs only when the
  node runs THREAD. It can be added later as one more allowlist entry.
- Freeing a dropped index's GC state before its timer fires. Existing behavior,
  unchanged.
- Stopping or bounding a cycle that is already running
  ([MOD-19577](https://redislabs.atlassian.net/browse/MOD-19577)).
