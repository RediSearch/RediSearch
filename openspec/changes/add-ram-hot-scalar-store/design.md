# Design: hot scalar store for RAM queries

Baseline: master `51f049f126`. The prototype branches and benchmark logs are
local to the author; the numbers below come from them. Evidence marks: (M)
measured, (S) read from source, (H) estimate.

## Where the 2x comes from

On master the root of a RAM query does this for every candidate id: walk the
DocTable bucket array to the DMD, check flags and expiration, take a reference,
hand the DMD to the scorer, and drop the reference when the row is cleared. The
scorer reads three fields. Of 100K candidates, the sorter admits about a hundred
and keeps ten.

The change removes four costs from that loop:

1. **Fewer cache misses.** A DMD is a separate 64 B allocation, so scattered
   ids touch one bucket-array line and one DMD line each, and neither is in
   cache on a large index. The store keeps the scalars in 16 B rows ordered by
   id, four to a cache line and 256 to a 4 KiB page. The rows of a 1M-document
   index take 16 MB instead of 64 MB of DMDs plus the bucket array. Nearby
   matches share lines, and the directory above the rows is small enough to stay
   in cache (64 B per 256 ids, 32 B per 65,536 ids), so a scattered match
   usually pays one miss instead of two.
2. **Fewer dependent loads.** The root remembers the page of the last
   candidate (the current page). Consecutive matches on one page go straight
   from the page descriptor to the row. Cross-language LTO inlines that path
   into the per-match loop, so there is no call either.
3. **No per-match atomics.** Rejected and evicted candidates never touch
   `ref_count`. The two atomics cost about 1.1 ns per match on their own (M).
4. **Full metadata only for admitted rows.** The DMD is read and referenced when
   a buffering stage keeps a row. A top-K heap over N random-order candidates
   admits about K(1 + ln(N/K)) rows: around 100 for K=10 and N=100K.

A prototype that dropped the DMD read entirely, with no production checks, gave
2.19x on synthetic BM25 parity 1M (M). The design below keeps the checks and
still measures about 2.5x on the cloud MS MARCO data (see *Evidence*).

## When it helps and when it does not

| Workload shape | Expected effect |
|---|---|
| About a thousand to hundreds of thousands of scattered matches, small `LIMIT`: BM25, integer, keyword and tag filters | about 2x |
| Needle queries (tens of matches) | none; parse, plan and reply dominate |
| Dense id-order scans (count, default reply over a contiguous id range) | 1.0 to 1.1x; master's DMD reads already stream and are prefetched |
| Range filter-only | about 1.1x; the numeric range union and decode dominate |
| LOAD before any sort, SORTBY a field, GROUPBY, APPLY, FILTER, extension scorers | unchanged; these take the metadata path |
| Documents with a TTL | unchanged; they take the metadata path |
| Flex (disk) indexes | unchanged; the disk root has its own branch |

## Data model

### The record

One 16 B record per live document id holds the score, `docLen`, `maxTermFreq`
and a flags word. One flag says the document has a document-level TTL. PR 3
defines the record and its packing. The DMD keeps all its fields, so the record
is a copy that the DocTable writers keep in step. Only the query root reads it.

### Pages and leaves

```
x = id - 1      page = x >> 8      leaf = x >> 16      offset = x & 255

leaves  -> [ leaf | leaf | empty | leaf | ... ]      index = leaf - leafBase
leaf     = 64 B page descriptors, one per page from its first to last nonempty one
page     = rows *T | live mask (256 bits) | count | address mode
```

- **Page payload.** Only rows, no header. A full page is `rows[offset]` and is
  exactly 4,096 B. Any other page keeps only its live rows in offset order and
  finds a row by the rank of its bit in the live mask. Capacity rounds up to
  four allocator classes per doubling.
- **Single live mask.** The live mask is both the liveness test and the rank
  source. A delete clears the bit and shifts the rows above it, at most 4 KiB.
- **Leaf array.** One direct array spans every leaf from the oldest live id to
  the newest, empty leaves included, at 32 B per leaf. Leading empty leaves
  advance `leafBase`. There is no archive. The limit is documented on the type:
  one document that is never updated pins the start of the span, so under
  constant churn the array grows by 32 B per 65,536 ids assigned, about 4 MB a
  day at 100,000 writes a second.
- **Generation.** A counter bumped whenever a descriptor moves or a page is
  freed. The root compares it before trusting its current page.

### Memory

| State | Store bytes per live document | Basis |
|---|---|---|
| Fresh | about 16.3 (rows plus 0.25 B of descriptor) | (H); the C prototype's store came to about 16.3 (M) |
| Uniform churn | about 18 to 20 (packed-page rounding, sparse descriptors) | (H) |
| One document per index | about 200 B per index | (H) |

This is added memory until the scalars leave the DMD (deferred, `tasks.md`).
`FT.INFO` `doc_table_size_mb` counts it. PR 3 measures fresh and churned
indexes in both `FT.INFO` and `used_memory`.

## Write path

All structural changes run under the spec write lock, inside the DocTable
functions that already change the DMD.

| Operation | Store work |
|---|---|
| Insert (`DocTable_Put`) | append to the tail page; a page that fills becomes direct; extend the leaf array at a leaf boundary |
| Replace | insert the new id, remove the old one, in the DMD's order |
| Delete (`DocTable_Pop`, delete by id, slot cleanup) | clear the live bit and pack the rows; free an empty page; trim the leaf ends; advance `leafBase` |
| Score or length update | rewrite the record |
| EXPIRE / PERSIST | set or clear the TTL flag (below) |
| Clear expiration data | clear every TTL flag |
| Index drop | free the store with the DocTable |

The worst case per write is one 4 KiB shift, one leaf realloc of at most 16 KiB
and one leaf-array shift, amortized. Nothing is deferred. Nothing is persisted:
the store is rebuilt as documents are indexed, so RDB is unchanged. Fork GC
applies inverted-index deltas only and never touches DocTable rows.

## Query path

```
iterator Read() -> id
   plan time:    needsMetadata (from the processors after the root)
   per Next():   kill switch; generation == current page's? else forget it
   per id:       visible? trimming, query slots changed, pending deletions?
                       |                                   |
                 bypass                               metadata path (master)
                       |                                   |
   current page or directory -> live bit       DocTable lookup, no reference
   TTL flag set? -> metadata path              flags, expiration, slot checks
   copy 16 B if a scorer is present                        |
   row = ID-only + scalars                     row = unowned DMD
                       +----------------+------------------+
                                        v
   scorer: hot-only built-ins read a persistent view; others need metadata
                                        v
   buffering stage admits a row: ID-only -> look up DMD; take one reference
```

### Plan-time eligibility

A new hook, `QITR_NoteProcessor`, sees each processor as the pipeline is built and decides
whether rows may leave the root ID-only. Only processors before the first
buffering stage matter; rows are complete after it.

| Processor before the first buffer | Root |
|---|---|
| Built-in hot-only scorer (TFIDF family, BM25 family, DISMAX, debug scorers) | bypass, with scalars |
| Extension scorer, HAMMING, any other scorer | metadata path |
| Sorter by score | bypass; the sorter is the first buffer |
| Sorter by a sortable field | metadata path; it needs the sorting vector |
| Loader with no buffer before it | metadata path; it reads every key anyway |
| Highlighter, normalizer, depleters | first buffer; rows are admitted there |
| Counter, pager, profile, yielded-values loader | transparent |
| GROUPBY, APPLY, FILTER, anything unknown | metadata path |

Unknown processors default to the metadata path, so a new processor is safe
until it declares otherwise.

### Per-candidate fallbacks

The root takes the metadata path for one candidate when cluster trimming is in
progress or the query's slot ranges changed, since both need the DMD's cached
slot. It takes it for the whole read while the DocTable has pending deletions,
because the DMD flags, not the store, are authoritative until those finish.

### Current page

A loop-carried value in the root: the last page descriptor and its page number.
It is not a cache of data, only a shortcut past the directory walk. The root
forgets it whenever it takes the spec lock again, and checks the store's
generation at the start of every `Next`, so a writer between reads costs a walk,
not a stale pointer. Dense scans hit it 255 times in 256.

### Scorer view

Hot-only built-in scorers read only the id, score, `docLen` and
`maxTermFreq`. Each scorer processor keeps one persistent view and rewrites
those four fields per match, with no 72 B memset. Other scorers get the real DMD
from the metadata path, so `RSScoringFunction` and the `RSDocumentMetadata`
layout that extensions see do not change.

## Row lifetime

PR 1 makes this change on its own, before the store exists.

- **Borrow at the root.** The root hands out the DMD pointer as unowned: valid
  while the spec read lock that produced it is held, never released.
- **Reference at admission.** A stage that keeps a row (sorter heap, safe
  loader, depleters, normalizer, highlighter, the aggregate result collector and
  the timeout drain) admits it inside the same lock hold. Admission takes the one
  reference the row keeps. In PR 3 it also completes an ID-only row: it looks up
  the DMD, which is live because no writer ran in between.
- **Row word.** The row's metadata is one tagged word shared by C and Rust:
  none, ID-only, unowned or owned. Clearing releases only an owned pointer.
  Debug builds assert that an ID-only row's DMD is never read and that an
  unowned one is read only while the thread holds a spec lock.

Rows that are not buffered (streamed aggregates, cursor chunks) are serialized
before the root reads again, under the same lock, as today.

## TTL

The deadline stays in the DMD. The record's TTL flag sends a candidate to the
metadata path, which checks the deadline exactly as master does. Documents
without a TTL never read it.

- **EXPIRE and PERSIST** already update the DMD's deadline with a relaxed atomic
  store under the read lock on the main thread. They set or clear the flag the
  same way, and the flag is the only part of the store written outside the write
  lock. A query that runs during EXPIRE sees either state, which is today's
  guarantee for the deadline word.
- **Hash field expiration** stays in the TTL table and the iterators.
- **Cursors** check each read against that read's time, as today.

## Kill switch

`_DOC_TABLE_HOT_BYPASS` (`search-_doc-table-hot-bypass`) is a hidden boolean,
default on, changeable at runtime. The root reads it once per `Next`. Off, every
RAM candidate takes the metadata path, which is PR 1's behavior. Writers keep the
store up to date either way, so turning it back on needs no rebuild.

## Other edge cases

- **Cursors.** Buffered rows are owned before the cursor suspends. The root
  forgets its current page when the next read takes the lock.
- **Timeouts.** The drain of stored results contains only admitted rows. Partial
  results and `RETURN-STRICT` behave as today.
- **WORKERS > 0.** A worker holds the read lock for its reads, and the same rules
  apply. The only concurrent write is the TTL flag (above).
- **Deletes during a cursor.** A deleted document's buffered row keeps its
  reference, as today. A document deleted before the root reaches it is absent
  from the store and is skipped.
- **Ids no longer in the store.** Postings of deleted documents stay until GC.
  Ids below `leafBase` or in an empty page read as deleted.
- **Disk.** The disk root keeps its own branch and never builds a store.
- **Coordinator.** Its pipeline has no RAM root. Shards apply these rules and
  their replies do not change.
- **JSON** documents use the same DocTable and the same path.
- **`FT.PROFILE`** counts candidates at the same decision point on both paths.

## Rust and C

The store is a Rust crate generic over a fixed-size record, with a C FFI crate.
C calls only `DocPages_*` functions. The common read (current page hit or a
direct page) is a Rust `#[inline]` function; misses and packed-page ranks are
out of line. Cross-language ThinLTO inlines the fast path into
`rpQueryItNext` once Rust and C compile with the same AArch64 target features,
which [PR 13125](https://github.com/RediSearch/RediSearch/pull/13125) fixes
independently of this stack. Before that fix, the Rust lookup stayed out of line
under LTO (M), which is why the prototype once carried a C mirror of the layout.
Builds without LTO pay a call per match (about 1.3 ns in an earlier build, M)
and give the same results.

Every `unsafe` block carries a `// SAFETY:` comment. Miri covers the crate.

## Evidence

Cloud benchmark datasets, OpenSearch 3.10.1 and Redis 8.12.1 in one aarch64
VM, LTO release builds, 6 workers, each build as two independently loaded
processes, master twice as an A/A control (M). Speedup over master, 1 / 32
clients:

| Workload | Median matches | Speedup |
|---|---|---|
| BM25 parity 1M, MS MARCO v2.1 (MOD-20708) | 259K | 2.46x / 2.49x |
| BM25 parity 100K | 26K | 1.28x / 2.04x |
| Integer filter-only | 9.9K | 1.99x / 1.96x |
| Keyword filter-only | 1K | 1.62x / 2.02x |
| Range filter-only (MOD-20504) | 274K | 1.14x / 1.13x |

At 100K documents the DMDs mostly fit in cache at one client, so there are
fewer misses to remove.

Regression guards on a synthetic 1M index (4 workers, 32 clients, replicated):
count (`LIMIT 0 0`) 1.10x, default reply, `NOCONTENT` and `RETURN` 1.00 to 1.04x,
BM25 1.40x, top 10,000 1.00 to 1.08x. LOAD of every candidate was inconclusive in that round
(all builds 0.87 to 1.05x, A/A 0.96), so PR 3 measures it again.

## Rejected alternatives

- **C store.** Level with or behind Rust on every real-data cell, ahead only on
  count (about 5%); new DocTable code belongs on the Rust side of the port.
- **C mirror of the Rust layout with a static inline accessor.** Two copies of
  the layout and a differential test to keep them equal; LTO inlining after the
  target-feature fix makes it unnecessary.
- **Flat single-level page array.** One load fewer, but it grows with the id
  span and reallocates large blocks under the write lock; the leaf level bounds
  each write and stays in cache.
- **Archive of sparse old leaves.** A second lookup path, generation bumps and a
  debug budget for a pathological span; the direct array's cost is bounded and
  documented instead.
- **Prefetching rows or DMDs ahead.** It needs the next ids before the iterator
  yields them and hides misses rather than removing them.
- **Two masks per packed page.** Avoids the shift on delete for 32 B more per
  page; write tails were within noise and the single mask used less memory.
- **TTL deadline in the record.** A second copy of the deadline on the EXPIRE
  path for a minority of documents; listed as a follow-up.
- **Completing survivors at the real unlock.** A prototype gained about 15% at
  top 10,000, but completion at admission already shows no regression there,
  and the hook couples the lock path to the pipeline.

## Testing strategy

- **PR 1:** reference counts return to idle after search, sort, cursors with
  deletes, an EXPIRE storm, the worker safe loader, FT.HYBRID and collected
  aggregate rows; C++ tests of the row word transitions.
- **PR 2:** model-based tests against a `BTreeMap`, fresh, churned, trimmed and
  wide-span stores, every page state; Miri; no server wiring.
- **PR 3:** differential flow tests with the kill switch on and off (FT.SEARCH,
  FT.AGGREGATE, cursors, WITHSCORES, EXPLAINSCORE, highlighting, `FT.PROFILE`,
  RESP2 and RESP3, standalone and cluster, hash and JSON) comparing replies
  byte for byte; TTL on some and all documents with EXPIRE and PERSIST during
  queries; cursors across page frees; loaders before and after a sort; built-in
  scorer scores against master's formulas; memory reporting.

## Open questions

1. Is about 16 B more per document acceptable until the DMD slimming follow-up
   lands, or must the two land in one release?
2. On an index where most documents have a TTL, each candidate reads the record
   and then the DMD. If the TTL guard regresses, should the root switch to the
   metadata path for the whole read once expiring documents are the majority?
3. Should the store be reported inside `doc_table_size_mb` or as its own
   `FT.INFO` field?
