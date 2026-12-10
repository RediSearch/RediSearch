# Flex document table configuration and query contract

## First phase

Optimize key-independent counts on Flex. The existing SpeedB doc table owns the key and full document metadata. The cache is a derived lookup by doc ID. A 4,096-ID page uses a two-byte slot value per ID, with zero representing absence, plus sparse exact document expirations. Scores, keys, payloads, sort vectors and byte offsets remain in the existing read path.

`FT.CREATE ... DOCTABLE RAM_SLIM` opts an index in. The Flex validation path uses `SearchDisk_IsEnabledForValidation`. `DISK` is the default and the only other accepted value. Coordinate the reserved `RAM` spelling and encoding with the separate full doc-table proposal. The startup-only `search-disk-doc-metadata-max-bytes` defaults to zero and limits the sum across opted-in indexes on a shard. Bytes give operators a predictable incremental memory allowance, and the platform can lower the effective allowance. The per-index mode lets operators favor the indexes that benefit most. A shard-only switch would enable all indexes together. Changing the shard setting requires restarting it.

Allocations compete for the shared limit as needed. At zero or on exhaustion, use the disk path for missing rows. Before a cache has populated, the same fallback serves every miss. An index can be partly resident. The first phase reports requested mode in `FT.INFO` and effective shard cap and charged bytes in `INFO`. Per-index effective coverage and fallback detail are follow-ups.

## Query eligibility and visibility

The shard pipeline builder owns eligibility. Only an unscored zero-row search with no row-dependent stage, or a global `GROUPBY 0 REDUCE COUNT 0` with no other stages, qualifies. Filters, expressions, loads, explicit scoring, iterator yields, and Hybrid use the ordinary full-row path. The coordinator preserves existing command and scorer propagation. The first phase also uses full rows during trimming or when a slot filter needs the Redis key. A cache hit supplies a visibility answer to the count path. Key-dependent processors always receive the existing complete document metadata representation.

The cache answer uses the original `QueryView` cutoff, live deletion and trim state, and the ordinary query-time expiration boundary. The C iterator skips its deleted candidates before either lookup, and a backend cache answer checks current deletion too. The optional `getCachedVisibility` disk callback returns hit/miss and a visibility result on hits. A miss uses the existing disk metadata API. The callback does no I/O. Update the cache after commit. A mutation guard bypasses hits and invalidates prior fill attempts during publication. A late fill from an existing disk read installs only when the index instance and mutation generation still match. An abandoned mutation drops the guard without changing the cached row.

## Persistence and rollout

Persist the requested mode in the existing flags field under a new index-spec encoding version. Readers treat earlier encodings as `DISK`. Ordinary RDB restore warms via indexing. SST restore and full sync can serve queries immediately on the existing disk path, with the cache filling through ordinary reads. Replica caps and hit rates may differ. ASM transfers the serialized, versioned index spec through `RS_RESTORE_IF_NX`. Activate the option only after the coordinator, primaries, replicas, and ASM peers support the encoding. The first phase relies on deployment sequencing during rolling upgrade. Downgrade of the Flex format is unsupported.

## Later key resolution

A later phase may carry an explicit unresolved-key state in owned result rows. A zero-length key is resolved. Review every consumer before enabling a plan, including slot filtering, scoring, sort, grouping, loading, and reply serialization. Distributed RRF may use `__key` in either shard-side subquery sorter before the merge. Resolve before the first key consumer in each branch using that branch's view. If the sorter needs the key before selection, resolution precedes selection.

The resolver will reuse the existing worker-side async read lifecycle, with the contract for projecting key bytes and transferring ownership specified before code. Bounds apply to pending rows and bytes, readiness and cancellation follow the existing pool, and the resolver preserves output order. If delete, trim, or rename can make an already accepted eager row's key unavailable during a late lookup, keep eager resolution for that plan until it can preserve accepted row identity, count and pagination. A full-row LRU would keep variable-size keys and payloads charged and can still pay a lookup on every candidate. Key-only reads on every candidate would reduce copied bytes and leave the per-candidate storage lookup. These are separate performance controls.

## Validation

- Count results agree across hits, misses, cap exhaustion, and a mix of shard budgets. A count that needs scoring or a row-dependent expression follows the existing plan.
- A deleted document remains absent after GC, even when a read began before deletion. Aborted writes leave the old row visible. Timestamp expiry uses the same boundary in synchronous and asynchronous execution.
- Hot restart and full sync serve correct cold queries. Verify ordinary RDB upgrade and ASM transfer on supported peers.
- Compare semantic replies separately from `FT.PROFILE` stage names and timings. Validate existing candidate counters and explicitly account for any future resolver stage.
- Review latency, disk reads, bytes charged, indexing cost, and restart readiness against the disk control on the same binary.
