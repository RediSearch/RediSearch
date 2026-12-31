# Design: hot scalar store for RAM queries

Baseline: master `51f049f126`. The code is the three stacked PRs 13133, 13134
and 13135 (`tasks.md`); this document describes what they build. The earlier
prototype branches and benchmark logs are local to the author. Evidence marks:
(M) measured, (S) read from source, (H) estimate.

## What changes and what does not

The DocTable is not replaced and nothing moves out of it. The change adds a
second, dense copy of three scorer scalars per live document (score, `docLen`,
`maxTermFreq`) plus a TTL flag, the *hot scalar store*. Every DocTable writer
keeps the copy in step. The query root reads the copy to check liveness and to
score a candidate, and goes to the DocTable only for the few rows a later stage
keeps. The DMD keeps every field, so the store is added memory (about 16 B per
document). Removing the duplicated fields from the DMD ("slimming" it) is later
work, task 6.1; it is not part of this change.

Names used in the code: the `doc_pages` and `doc_pages_ffi` crates, the C API
`DocPages_*`, and the hidden config `search-_doc-table-hot-bypass`.

## Where the gain comes from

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
   from the page descriptor to the row. The lookup stays a call into Rust under
   LTO (see *Rust and C*), and end to end that call costs nothing measurable.
3. **No per-match atomics.** Rejected and evicted candidates never touch
   `ref_count`. The two atomics cost about 1.1 ns per match on their own (M).
4. **Full metadata only for admitted rows.** The DMD is read and referenced when
   a buffering stage keeps a row. A top-K heap over N random-order candidates
   admits about K(1 + ln(N/K)) rows: around 100 for K=10 and N=100K.

A prototype that dropped the DMD read entirely, with no production checks, gave
2.19x on synthetic BM25 parity 1M (M). The design below keeps the checks and
still measures 2.3x on the cloud MS MARCO data (see *Evidence*).

## When it helps and when it does not

| Workload shape | Expected effect |
|---|---|
| About a thousand to hundreds of thousands of scattered matches, small `LIMIT`: BM25, integer, keyword and tag filters | 1.6x to 2.5x at 32 clients, 1.4x to 2.4x at one |
| Needle queries (tens of matches) | none; parse, plan and reply dominate |
| Dense id-order scans (count, default reply over a contiguous id range) | 1.0 to 1.1x; master's DMD reads already stream and are prefetched |
| Range filter-only | about 1.3x; the numeric range union and decode dominate |
| LOAD before any sort, SORTBY a field, GROUPBY, APPLY, FILTER, highlighting, extension scorers, any pipeline with no deciding stage (`NOCONTENT`, `RETURN` without a sort) | unchanged; these take the metadata path |
| Documents with a TTL | unchanged; they take the metadata path |
| Flex (disk) indexes | unchanged; the disk root has its own branch |

## Data model

### The record

One 16 B record per live document id: an `f32` score, a `u32` `docLen`, a `u32`
`maxTermFreq` and a flags word. One flag bit says the document has a
document-level TTL; C sees it as the `DocExpiration` enum, `None` or
`InMetadata`. PR 2 (13134) defines the record as `DocScalars` in the FFI crate.
The DMD keeps all its fields, so the record is a copy that the DocTable writers
keep in step. Only the query root reads it.

Direction, beyond this stack: the store is meant to become the home of the
DocTable's fixed-size hot scalars, and the DMD to shrink to what only returned
rows need (task 6.1). Nothing in the stack depends on that.

### Pages and leaves

```
x = id - 1      page = x >> 8      leaf = x >> 16      offset = x & 255

leaves  -> [ leaf | leaf | empty | leaf | ... ]      index = leaf - leafBase
leaf     = 64 B page descriptors, one per page from its first to last nonempty one
descriptor = rows pointer, length, capacity | live mask (256 bits) | count | direct or packed
page     = the rows, nothing else
```

- **Page payload.** Only rows, no header. A full page is `rows[offset]` and is
  exactly 4,096 B. A packed page keeps only its live rows in offset order and
  finds a row by the rank of its bit in the live mask.
- **Page states.** The page receiving new ids is packed and grows by four
  allocator classes per doubling. When a later page starts, it is sealed: it
  becomes direct (a row per offset) if its live rows need the full width, and
  otherwise shrinks to its class. A direct page packs again once its live rows
  fit a smaller class.
- **Single live mask.** The live mask is both the liveness test and the rank
  source. A delete clears the bit and closes the gap, at most 4 KiB of moves, so
  no page holds a stale row.
- **Leaf array.** One direct array spans every leaf from the oldest live id to
  the newest, empty leaves included, at 32 B per leaf. Leading empty leaves
  advance `leafBase`. There is no archive, and the array is not bounded: its
  cost follows the id span, not the document count. One document that is never
  updated pins the start of the span, so under constant churn the array grows by
  32 B per 65,536 ids assigned, about 4 MB a day at 100,000 writes a second. The
  `doc_pages` crate documents this limit. A page with no live row between a leaf's first and
  last nonempty page still costs its 64 B descriptor.
- **Generation.** A counter that changes on every exclusive call (insert,
  update, remove, clear). `DocPages_GetOnPage` compares it against the current
  page before trusting that page. Setting the TTL flag does not change it.

### Memory

| State | Store bytes per live document | Basis |
|---|---|---|
| Fresh (200,000 documents, ids 1 to 200,000) | 16.25 | (M) |
| Churned (three rounds of deleting a random half and re-adding it, live ids spread over 500,000) | 17.46 | (M) |
| Empty store | 128 B per index | (M) |
| One document per index | about 240 B per index (header, one leaf entry, one descriptor, one row) | (S) |

`sizeof(DocTable)` grows from 96 to 104 B for the store pointer. This is added
memory until the scalars leave the DMD (deferred, `tasks.md`). The store is
reported inside `FT.INFO` `doc_table_size_mb`, which is also part of the index's
total memory; it is not a separate field. The existing flow tests that pin
`doc_table_size_mb` to the exact bytes of the table follow the store's page
growth. PR 3 measured 374.8 B of `used_memory` per document fresh and 415.5
churned on a one-TEXT-field index (M).

## Write path

The DMD stays the source of truth. Every write of the score, `docLen`,
`maxTermFreq`, liveness or a document-level deadline updates the row, inside the
DocTable functions or right after the field write, under the spec write lock.
Some writers live outside `doc_table.c`, so the list is by writer, not by
DocTable function.

| Writer | Store work |
|---|---|
| `DocTable_Put` | insert the row (`docLen` 0 and `maxTermFreq` 1 until the indexer writes them); append to the tail page, seal a page that fills, extend the leaf array at a leaf boundary |
| `DocTable_DeleteById`, called by the indexer's replace path, de-indexing, key unlink and slot cleanup (there is no `DocTable_Pop`; a replace is a delete of the old id and an insert of the new one) | remove the row: clear the live bit and pack the rows; free an empty page; trim the leaf ends; advance `leafBase` |
| Indexer writes of `docLen` and `maxTermFreq` | `DocTable_SyncScalars` |
| `updateHashMetadata` (in-place score of a score-only HSET) | `DocTable_SyncScalars` |
| `DocTable_SetDocExpiration`, from the indexer (FT.CREATE scan, RDB rebuild, replica sync, HSET on a key with a TTL) and from EXPIRE and PERSIST | set or clear the row's TTL flag (below) |
| `DocTable_ClearExpirationData` | clear every TTL flag |
| `DocTable_Free`, `NewDocTable` | the store lives exactly as long as its table |

A search of `src/` for writes of the score, `docLen`, `maxTermFreq`, the
deadline and the deleted flag finds no other writer. Assert builds check that
every sync and delete finds its row.

**Legacy RDB load.** The ids come from the file, so they are not fed to the
store. A legacy spec only reaches the legacy spec dictionary while loading;
at the end of the load `Indexes_UpgradeLegacyIndexes` frees the loaded table,
creates a new one and reindexes the keyspace through `DocTable_Put`.

The worst case per write is one 4 KiB shift, one leaf realloc of at most 16 KiB
and one leaf-array shift, amortized. Nothing is deferred. Nothing is persisted:
the store is rebuilt as documents are indexed, so RDB is unchanged. Fork GC
applies inverted-index deltas only and never touches DocTable rows.

## Query path

```
iterator Read() -> id
   request:      kill switch copied into the request config (main thread)
   plan time:    root rows decided from the first deciding stage
   per id:       trimming, query slots changed, pending deletions?
                       |                                   |
                 bypass                               metadata path (master)
                       |                                   |
   GetOnPage: generation ok? current page,     DocTable lookup, no reference
   else directory -> live bit                  flags, expiration, slot checks
   TTL flag set? -> metadata path                          |
   copy 16 B if a scorer is present            row = unowned DMD
   row = ID-only + scalars                                 |
                       +----------------+------------------+
                                        v
   scorer: hot-only built-ins read a persistent view; others need metadata
                                        v
   stage that keeps a row admits it: ID-only -> look up DMD, set the sorting
   vector, take one reference
```

### Plan-time eligibility

A hook, `QITR_NoteProcessor`, sees each processor as the pipeline is built. The
decision is made once per pipeline, from the first stage after the root that is
not transparent, and is fixed for the request.

| Stage before the first one that keeps rows | Root |
|---|---|
| Yielded-values loader, pager, profile stages | transparent |
| Built-in scorer that reads only id, score, `docLen` and `maxTermFreq` (TFIDF, TFIDF.DOCNORM, BM25, BM25STD, BM25STD.TANH, BM25STD.NORM, DISMAX, debug scorers) | transparent; reads a persistent view the root fills |
| Extension scorer, HAMMING (payload), SPARSE, DOCSCORE | metadata path |
| Score sorter whose ties read no sortables | ID-only rows; the sorter completes the rows it admits |
| Max score normalizer, safe and plain depleters | ID-only rows; each completes the rows it keeps |
| Counter (`LIMIT 0 0`, count only) | ID-only rows; it discards every row |
| Field sorter, sorter whose tie-break key is a sortable | metadata path; it needs the sorting vector |
| Loader, safe loader, key name loader | metadata path; they read every key anyway |
| Highlighter | metadata path; it is not a buffer |
| GROUPBY, APPLY, FILTER, vector normalizer, anything else | metadata path |
| No deciding stage (the reply serializer reads every key: DIALECT 4 and WITHOUTCOUNT filter-only queries, NOCONTENT, RETURN without a sort) | metadata path |

Unknown processors default to the metadata path, so a new processor is safe
until it declares otherwise. A pipeline whose request has the kill switch off is
decided as metadata path at the first call.

### Per-candidate fallbacks

The root takes the metadata path for one candidate when cluster trimming is in
progress, the query's slot ranges changed (both need the DMD's cached slot),
slot deletions are pending (the DMD flags, not the store, are authoritative
until those finish), or the row's TTL flag is set.

### Current page

A `DocPagesCurrentPage` the root owns: the last page descriptor and its page
number. It is not a cache of data, only a shortcut past the directory walk. The
root zeroes it at construction and every time it takes the spec lock again.
`DocPages_GetOnPage` compares the store's generation against it on every lookup,
so a writer between reads costs a directory walk, not a stale pointer. Dense
scans hit it 255 times in 256.

### Scorer view

Hot-only built-in scorers read only the id, score, `docLen` and
`maxTermFreq`. Each such scorer processor keeps one persistent
`RSDocumentMetadata` view, and the root rewrites those four fields per ID-only
row through a pointer it registers at plan time; there is no per-match memset.
Assert builds fill the other fields with a poison pattern and check that the
view's id matches the row's. Built-in scorers declare themselves hot-only
through an internal registration; extensions register as before and are never
hot-only. Other scorers get the real DMD from the metadata path, so
`RSScoringFunction`, the `RSDocumentMetadata` layout and the disk metadata
callbacks do not change.

## Row lifetime

PR 1 (13133) makes this change on its own, before the store exists.

- **Borrow at the root.** The root hands out the DMD pointer as unowned: valid
  while the spec read lock that produced it is held, never released.
- **Reference at admission.** A stage that keeps a row (sorter heap, safe
  loader, depleters, normalizer, highlighter, the aggregate result collector and
  the timeout drain) admits it inside the same lock hold. Admission takes the one
  reference the row keeps. In PR 3 it also completes an ID-only row: it looks up
  the DMD, which is live because no writer ran in between.
- **Row word.** The row's metadata is one pointer-sized tagged word shared by C
  and Rust, because C decodes it inline on every row: `0` none, `1` ID-only,
  `ptr | 2` unowned, `ptr` owned. Clearing releases only an owned pointer. Rust
  code sees it as the typed `RowDmdState`. Debug builds assert that an ID-only
  row's DMD is never read, that an unowned one is read only while the thread
  holds a spec lock, and that every buffered row is owned where the safe loader
  and the safe depleter release the lock.
- **Completion.** In PR 3 (13135), `SearchResult_AdmitDocumentMetadata` completes
  an ID-only row: it looks up the DMD with `DocTable_GetVisible`, which is live
  because the store and the table change together under the write lock, sets the
  row's sorting vector (so `RETURN` of a sortable and `WITHSORTKEYS` work after a
  score sort) and takes the reference.
- **Who supplies metadata.** A RAM index result never carries a DMD; this is
  asserted before the store is read. Only the disk read path attaches one, and
  the disk root never uses the store.
- **Rust view of the DMD.** The Rust `DocumentMetadata` is a `repr(C)` prefix of
  the C struct up to `payload`, with the fields other threads change (reference
  count, flags, scalars, chain links) behind `UnsafeCell`. A lean allocation
  without a payload ends before that field, and a plain Rust reference claimed
  more than it could.

Rows that are not buffered (streamed aggregates, cursor chunks) are serialized
before the root reads again, under the same lock, as today.

## TTL

The deadline stays in the DMD. The record's TTL flag sends a candidate to the
metadata path, which checks the deadline exactly as master does. Documents
without a TTL never read it.

- **Setting the flag.** Wherever a document-level deadline is written, one
  helper sets the flag from the same value (deadline present: `InMetadata`;
  absent: `None`). That covers the indexer on every path (FT.CREATE scan, RDB
  rebuild, replica sync, HSET on a key with a TTL), EXPIRE and PERSIST.
  Clearing expiration data clears every flag.
- **EXPIRE and PERSIST** already update the DMD's deadline with a relaxed atomic
  store under the read lock on the main thread. They then flip the flag with a
  relaxed atomic, which is the only part of the store written outside the write
  lock. A query that runs during EXPIRE sees the old or the new state of each,
  and either combination reads as before or after the command, which is today's
  guarantee for the deadline word.
- **Hash field expiration** stays in the TTL table and the iterators.
- **Cursors** check each read against that read's time, as today.

## Kill switch

`search-_doc-table-hot-bypass` is a hidden Redis-only boolean, default on,
changeable at runtime. It has no `FT.CONFIG` name and no module argument. Each
request copies it into its `RequestConfig` on the main thread, and the pipeline,
which a worker builds when WORKERS > 0, reads only that copy. A change applies to
requests created after it, and a running cursor keeps its request's value. Off,
every RAM candidate takes the metadata path, which is PR 1's behavior. Writers
keep the store up to date either way, so turning it back on needs no rebuild.

## Other edge cases

- **Cursors.** Buffered rows are owned before the cursor suspends. The root
  zeroes its current page when the next read takes the lock, and the cursor keeps
  its request's kill switch value.
- **Timeouts.** The drain of stored results contains only admitted rows. Partial
  results and `RETURN-STRICT` behave as today.
- **WORKERS > 0.** A worker holds the read lock for its reads, and the same rules
  apply. The only concurrent write is the TTL flag (above).
- **Deletes during a cursor.** A deleted document's buffered row keeps its
  reference, as today. A document deleted before the root reaches it is absent
  from the store and is skipped.
- **Ids no longer in the store.** Postings of deleted documents stay until GC.
  Ids below `leafBase`, past the last leaf or in an empty page read as deleted.
- **Legacy RDB indexes.** The loaded table is rebuilt through `DocTable_Put`
  (see *Write path*), so the store is complete when the index becomes visible.
- **Disk.** The disk root keeps its own branch and never builds a store.
- **Coordinator.** Its pipeline has no RAM root. Shards apply these rules and
  their replies do not change.
- **JSON** documents use the same DocTable and the same path.
- **`FT.PROFILE`** counts candidates at the same decision point on both paths.

## Rust and C

The store is the `doc_pages` crate, generic over a fixed-size record and with no
`unsafe`, plus the `doc_pages_ffi` crate, which fixes the record and exposes it
to C as `DocPages_*`. There is no C mirror of the layout: C calls only those
functions, and passes and receives `DocScalars` by value, so no row pointer
reaches C.

`DocPages_GetOnPage` keeps only the hit on a full remembered page in the exported
function, small and panic-free so cross-language LTO can inline it. Everything
else is an out-of-line slow path: the directory walk is `#[cold]`, and the
packed-page rank is out of line but not cold, because packed pages are common.
Cross-language inlining on AArch64 needs Rust and C to compile with the same
target features, which
[PR 13125](https://github.com/RediSearch/RediSearch/pull/13125) fixes
independently of this stack. With those flags, other Rust code inlines into
`rpQueryItNext`, but `DocPages_GetOnPage` itself still does not at the main call
site, which the compiler judges cold; it is inlined in the profiled and
threshold variants of the loop. End to end this costs nothing visible (see
*Evidence*). Builds without LTO pay a call per match and give the same results.

Every `unsafe` block in the FFI crate carries a `// SAFETY:` comment. Miri covers
both crates, including two reader threads looking up rows while a third flips
TTL flags.

## Evidence

Reproduction on the code stack (head `11e8af7a44`), with LTO release builds
using the target-feature flags of PR 13125, on the real cloud benchmark datasets
(MS MARCO v2.1 for BM25, the `random_*` filter datasets) with their own queries.
OpenSearch 3.10.1 and Redis 8.12.1 in one aarch64 VM, 6 workers. Four arms:
master, a second master process as an A/A control, the prototype, and the stack.
Every reply of the stack is identical to master's (M).

Speedup over master, with the OpenSearch gap (OpenSearch QPS / Redis QPS, 32
clients) before and after. A gate passes when the two processes of one build
agree within 3% and the A/A stays within 5%:

| Workload | Median matches | Stack over master, 32 / 1 clients | Prototype over master, 32 clients | Gap, master to stack | Gate |
|---|---|---|---|---|---|
| BM25 parity 1M, MS MARCO v2.1 (MOD-20708), `track_total_hits: false` as in the ticket | 259K | 2.33x / 2.36x | 2.35x | 53.1x to 22.0x | 32 and 1 pass |
| BM25 parity 1M, OpenSearch with exact totals | 259K | 2.33x / 2.36x | 2.35x | 13.4x to 5.55x | 32 and 1 pass |
| BM25 parity 100K, exact totals | 26K | 2.11x / 1.40x | 2.01x | 4.49x to 2.13x | 32 pass; 1 inconclusive (master processes 7.8% apart) |
| Integer filter-only | 9.9K | 2.45x / 2.34x | 2.02x | 6.02x to 2.46x | 32 and 1 pass |
| Keyword filter-only | 1K | 2.19x / 1.57x | 2.10x | 0.91x to 0.41x (Redis ahead) | 32 not met (the prototype pair is 3.3% apart); 1 pass |
| Range filter-only (MOD-20504) | 274K | 1.31x / 1.25x | 1.10x | 81.6x to 62.3x | 32 pass; 1 inconclusive (master processes 10.5% apart) |

OpenSearch's own QPS differs between benchmark runs, so compare the speedups
across runs, not the gaps. The stack matches the prototype on parity 1M (2.33x
against 2.35x) and is ahead of it on the other four workloads. The keyword gate
miss is in the prototype arm, not in the stack or master.

At 100K documents the DMDs mostly fit in cache at one client, so there are fewer
misses to remove (H); that cell is also the one the gate could not confirm.

Not measured yet on the stack: indexing throughput, queries that take the old
path (loaders, field sorts, GROUPBY, extension scorers, TTL indexes), small
result sets, and x86 and Graviton hosts. These are in `tasks.md`.

Regression guards from an earlier prototype round on a synthetic 1M index (4
workers, 32 clients, replicated): count (`LIMIT 0 0`) 1.10x, default reply,
`NOCONTENT` and `RETURN` 1.00 to 1.04x, BM25 1.40x, top 10,000 1.00 to 1.08x.
LOAD of every candidate was inconclusive in that round (all builds 0.87 to
1.05x, A/A 0.96) and has not been measured on the stack.

## Rejected alternatives

- **C store.** Level with or behind Rust on every real-data cell, ahead only on
  count (about 5%); new DocTable code belongs on the Rust side of the port.
- **C mirror of the Rust layout with a static inline accessor.** Two copies of
  the layout and a differential test to keep them equal. The stack measures the
  same gains with the lookup left as a call into Rust, so it is not needed.
- **Flat single-level page array.** One load fewer, but it grows with the id
  span and reallocates large blocks under the write lock; the leaf level bounds
  each write's reallocation and stays in cache.
- **Hash map directory.** One `hashbrown` map from page number to the 64 B page
  descriptor (FxHasher) in place of the leaf array, with empty pages removed. It
  was prototyped and measured: it drops the leaf level and the span growth and
  is about 120 lines shorter. Every lookup that changes page pays the hash, about
  0.5 to 1 ns: one hit per page was 29 to 49% slower, random lookups 7 to 12%
  slower, and churn at 10M ids about 17% slower. A hash slot is 72 B at under 7/8
  load, more than a flat descriptor, so when most pages hold a live row the store
  grows: one survivor per page used about 2x the bytes, 10% random survivors 11 to
  17% more, and a one-document index went from 240 B to 444 B. It is smaller only
  when long runs of pages are empty (one survivor per 16 pages: about 1,050 B per
  live doc down to 260 to 320 B). The empty descriptors inside a leaf are the
  remaining weakness; skipping long empty runs inside a leaf would address it
  without hashing.
- **Archive of sparse old leaves.** A second lookup path, generation bumps and a
  debug budget for a pathological span. The direct array's growth, 32 B per
  65,536 ids of live span, is accepted and documented instead.
- **Prefetching rows or DMDs ahead.** It needs the next ids before the iterator
  yields them and hides misses rather than removing them.
- **Two masks per packed page.** Avoids the shift on delete for 32 B more per
  page; write tails were within noise and the single mask used less memory.
- **TTL deadline in the record.** A second copy of the deadline on the EXPIRE
  path for a minority of documents; listed as a follow-up. Only a flag bit is in
  the row.
- **Completing survivors at the real unlock.** A prototype gained about 15% at
  top 10,000, but completion at admission already shows no regression there,
  and the hook couples the lock path to the pipeline.

## Testing strategy

- **PR 1 (13133):** reference counts return to idle after search, sort, cursors
  with deletes, an EXPIRE storm, the worker safe loader, FT.HYBRID, the
  RETURN_STRICT timeout drain and collected aggregate rows; C++ tests of the row
  word transitions.
- **PR 2 (13134):** a model-based property test against a `BTreeMap` (random
  inserts, updates, removals and visits over the first pages, a leaf boundary and
  a far leaf, with the running byte count checked against a full recount); example
  tests for every page state, wide and pinned spans and out-of-order leaf
  retirement; FFI tests of every entry point including the null store, current
  page lookups against plain lookups across page boundaries and after pages are
  freed; Miri; no server wiring.
- **PR 3 (13135):** differential flow tests with the kill switch on and off
  (FT.SEARCH, FT.AGGREGATE, cursors, WITHSCORES, EXPLAINSCORE, highlighting,
  `FT.PROFILE`, RESP2 and RESP3, workers, standalone and cluster, hash and JSON)
  comparing replies byte for byte, except FT.HYBRID in a cluster, where equal
  scores order by shard arrival, and profiles, which are compared as sorted
  leaves; the eight legacy RDB fixtures with the switch both ways; TTL set before
  FT.CREATE, PEXPIRE then a reindexing HSET, PEXPIRE and PERSIST on indexed keys,
  and EXPIRE and PERSIST racing worker queries; loaders before and after a sort;
  built-in scorer scores compared with the switch on and off, not against the
  formulas on master; memory.

Not covered by a dedicated flow test: ids below the leaf array, and cursors across
freed pages (the store's own tests cover freed pages and current-page lookups).
Both are in `tasks.md` as follow-ups.

## Open questions

1. Is about 16 B more per document acceptable until the DMD slimming follow-up
   lands, or must the two land in one release?
2. On an index where most documents have a TTL, each candidate reads the row and
   then the DMD. If that guard regresses, should the root switch to the metadata
   path for the whole read once expiring documents are the majority?

Settled: the store is reported inside `doc_table_size_mb`, not as its own
`FT.INFO` field.
