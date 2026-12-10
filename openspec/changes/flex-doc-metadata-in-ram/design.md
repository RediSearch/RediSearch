# Flex document table configuration and query contract

## First phase

Optimize key-independent counts on Flex. The existing SpeedB doc table owns the key and full document metadata. The cache is a derived lookup by doc ID. The doc ID selects a page of 4,096 IDs and an offset in the page. A presence bitmap records which entries are resident. Exact document expirations use a sparse side column. Scores, keys, payloads, sort vectors and byte offsets remain in the existing read path.

`FT.CREATE ... DOCTABLE RAM_SLIM` opts an index in. The Flex validation path uses `SearchDisk_IsEnabledForValidation`. `DISK` is the default and the only other accepted value. Coordinate the reserved `RAM` spelling and encoding with the separate full doc-table proposal. Opted-in indexes share the part of the Flex RAM limit outside SpeedB's configured budget. The per-index option is the only enable control. A separate operator-tunable byte cap can follow once we have deployment evidence.

Allocations compete for the shared limit as needed. When the automatic bound is zero or admission is otherwise denied, read the row from disk. Deleting the last resident document from a page frees its slot and TTL allocations. Already charged allocations can remain above a reduced live limit until released, and admission rejects additional growth in the meantime. Before a cache has populated, the same fallback serves every miss. An index can be partly resident. The first phase reports requested mode in `FT.INFO` and effective shard cap, charged bytes and admission denials in `INFO SEARCH`. Per-index effective coverage and fallback detail are follow-ups.

## Query eligibility and visibility

The shard pipeline builder owns eligibility. Only an unscored zero-row search with no row-dependent stage, or a global `GROUPBY 0 REDUCE COUNT 0` with no other stages, qualifies. TEXT, TAG, and NUMERIC predicates can all benefit when the plan only counts and would read many document rows. Row-dependent pipeline filters, expressions, loads, explicit scoring, iterator yields, and Hybrid use the ordinary full-row path. The coordinator preserves existing command and scorer propagation. It adds `WITHSCORES` to default score-ordered `FT.SEARCH` requests, including zero-row ones. Those shard plans use the eager path. The first phase also uses full rows during trimming or when a slot filter needs the Redis key. The shard checks eligibility around each cache lookup because the keyspace version or migration state can change during the query. The backend returns a cache miss for an index with pending Search slot cleanup, including cleanup restored from an SST checkpoint. The existing disk path checks the key's hash slot when needed. A cache hit supplies a visibility answer to the count path. Key-dependent processors always receive the existing complete document metadata representation.

The cache answer uses the original `QueryView` cutoff, live deletions, and the ordinary query-time expiration boundary. Pending cleanup takes the full-row path. The C iterator skips its deleted candidates before either lookup, and a backend cache answer checks current deletion too. The optional `getCachedVisibility` disk callback returns hit/miss and a visibility result on hits. A miss uses the existing disk metadata API. The callback does no I/O. Update the cache after commit. A mutation guard advances an index-local generation counter and bypasses hits until the change commits or aborts. A disk miss captures the counter and the cache instance before issuing I/O. It can populate the same cache only when the counter still matches, no mutation is pending, and the entry remains absent. An abandoned mutation drops the guard without changing the cached row.

## Persistence and rollout

Persist the requested mode in the existing flags field under a new index-spec encoding version. Readers treat earlier encodings as `DISK`. Ordinary RDB restore warms via indexing. SST restore and full sync can serve queries immediately on the existing disk path, with the cache filling through ordinary reads. Replica caps and hit rates may differ. ASM transfers the serialized, versioned index spec through `RS_RESTORE_IF_NX`. Activate the option only after the coordinator, primaries, replicas, and ASM peers support the encoding. The first phase relies on deployment sequencing during rolling upgrade. Downgrade of the Flex format is unsupported.

## Later scoring and key resolution

The main expansion under review keeps all non-key document metadata in RAM. A scored top-k path can use exact document length, score weight, maximum term frequency, flags, and expiration directly. Term-dependent scoring still uses the query's iterator results and index statistics. Score bounds can prune candidates before metadata lookup, so measure the remaining metadata reads with pruning on and off. Late key resolution can concentrate those reads on selected rows if the scorer and every intervening stage can work without the key.

A later phase may carry an explicit unresolved-key state in owned result rows. A zero-length key is resolved. Review every consumer before enabling a plan, including slot filtering, scoring, sort, grouping, loading, and reply serialization. Distributed RRF may use `__key` in either shard-side subquery sorter before the merge. Resolve before the first key consumer in each branch using that branch's view. If the sorter needs the key before selection, resolution precedes selection.

The resolver will reuse the existing worker-side async read lifecycle, with the contract for projecting key bytes and transferring ownership specified before code. Bounds apply to pending rows and bytes, readiness and cancellation follow the existing pool, and the resolver preserves output order. During concurrent delete, replacement or rename, delayed lookup may see a missing or newer key after a row has been selected. Specify the accepted result lifetime or live revalidation semantics, including refill, pagination and count behavior, before enabling this path. A full-row LRU would keep variable-size keys and payloads charged and can still pay a lookup on every candidate. Key-only reads on every candidate would reduce copied bytes and leave the per-candidate storage lookup. These are separate performance controls.

## Durable metadata for a key-only doc table

Keeping full rows in SpeedB supports immediate fallback and SST reopen with a cold or partly resident cache. A key-only SST would require a versioned, matching copy of exact non-key metadata for all doc IDs. Plain RDB restore can reconstruct metadata through indexing if it preserves the necessary bindings. A key-only format also needs an explicit policy for denied allocations. Treat storage authority as a separate decision from deferring key reads.

## Validation

- Count results agree across hits, misses, cap exhaustion, and a mix of shard budgets. Measure cache usage and disk metadata reads to prove the eligible cluster workload actually hits the cache. A count that needs scoring or a row-dependent expression follows the existing plan.
- A deleted document remains absent after GC, even when a read began before deletion. Aborted writes leave the old row visible. Timestamp expiry uses the same boundary in synchronous and asynchronous execution.
- Hot restart and full sync serve correct cold queries. Verify ordinary RDB upgrade and ASM transfer on supported peers.
- Compare semantic replies separately from `FT.PROFILE` stage names and timings. Validate existing candidate counters and explicitly account for any future resolver stage.
- Review latency, disk reads, bytes charged, indexing cost, and restart readiness against the disk control on the same binary.
