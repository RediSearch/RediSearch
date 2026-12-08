# Flex document table configuration and query contract

## Configuration

```text
FT.CREATE idx ON HASH PREFIX 1 facts: DOCTABLE RAM_SLIM SCHEMA company TAG date NUMERIC
```

- `DOCTABLE DISK|RAM_SLIM` is an optional Flex-only clause with `DISK` as the default. Reject duplicate clauses and unknown values. Keep the requested mode fixed for the life of the index in the first version. Coordinate the clause and encoding with the [full RAM doc-table proposal](https://github.com/RediSearch/RediSearch/pull/12321).
- `search-disk-doc-metadata-max-bytes` is the proposed startup-only cap on cache RAM per shard. It defaults to `0`. An index can request `RAM_SLIM` at any cap. `FT.INFO` exposes the requested mode, effective residency, and resident bytes so an operator can tell whether the setting is active.
- Store the requested mode with the versioned index spec and include it when the index definition is replayed through commands. Read earlier supported encodings as `DISK`. The local cap and effective residency can differ across replicas without affecting results. RDB and SST restore remain usable with the cache empty.

## Query pipeline

The Index result processor keeps the existing `QueryView` cutoff and the current deletion, expiration, and slot visibility rules. With the optimization enabled, it can accept metadata with an explicitly unresolved key. An empty key is a valid resolved value. Query paths that require complete metadata before filtering can use the existing disk path. Queries on `DISK` indexes keep the existing pipeline.

Add a bounded worker-side resolver to plans that can produce keyless rows. It preserves upstream ordering and resolves a key only when the first consumer needs it.

| Consumer | Resolution point |
| --- | --- |
| Count-only search or aggregation | No key resolution |
| Search reply with document IDs | After selection and pagination, before serialization |
| `LOAD`, `LOAD *`, and expressions that use `__key` | Before the first key-dependent stage, including before grouping when required |
| `FT.HYBRID` | Before the merger, using the relevant subquery's view |

Revalidate the live row on a late read and reuse the existing expired or deleted result handling. Preserve timeout, cursor, and ranking behavior. Submit and poll batches on the worker without holding the Redis GIL or spec lock. The serializer and keyspace loader receive a resolved key. Retain eager metadata reads for scorer extensions whose key dependency is unknown.

The two sides of the [disk API](../../../src/search_disk_api.h) must agree on key presence, failure reasons, and result ownership. The weak implementation retains existing behavior when the disk backend is unavailable. The storage backend supplies the cache and batching after the upstream contract is in place.

## Validation

Compare complete standalone and coordinated replies with the optimization disabled, enabled, and forced to fall back. Cover scored queries, empty and binary keys, late deletion and rename, expiration, slot visibility, cursor cancellation, and schema replay. Recheck search, aggregation, and hybrid plans at each place that consumes a key.

Report the effect on counts, top-k queries, and aggregations that load a key for every match. Measure query latency, doc-table reads, allocated RAM, indexing performance, RDB and SST save/load time, and time from restore to query and cache readiness.
