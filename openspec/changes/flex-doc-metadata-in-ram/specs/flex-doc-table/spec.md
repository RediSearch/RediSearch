# Flex document table visibility

## ADDED Requirements

### Requirement: Select a document table mode for a Flex index

`FT.CREATE` SHALL accept one optional `DOCTABLE DISK|RAM_SLIM` clause before `SCHEMA` on a Flex index. Omitting the option requests `DISK`. `RAM_SLIM` requests derived presence and document-expiration metadata over the existing disk document table. The requested mode is fixed for the life of the index.

#### Scenario: Validate the option

- **WHEN** a client passes `DOCTABLE` to a non-Flex index or repeats it in the same definition
- **THEN** index creation fails
- **AND** index creation rejects a missing or unrecognized mode

### Requirement: Enforce one local cache budget

The Flex backend SHALL admit new cache allocations across all opted-in indexes on a shard only if the combined charged bytes fit within the configured Flex RAM (`bigredis-max-ram`) less the SpeedB budget derived from `search-disk-cache-limit-percentage`. A live reduction may leave previously admitted allocations above the new bound until released. Selecting `RAM_SLIM` is the sole opt-in.

#### Scenario: Use disk when the cache is unavailable

- **WHEN** an index requests `RAM_SLIM` and the local admission bound is zero, capacity is exhausted, or the backend cannot serve the cache lookup, including while Search slot cleanup is pending
- **THEN** the query uses the disk document table and preserves the same result semantics

#### Scenario: Report the requested mode

- **WHEN** an index requests `RAM_SLIM`
- **THEN** the Search module reports `doc_table_storage: RAM_SLIM` within the `FT.INFO` index definition, including when it falls back to disk
- **AND** the field is absent for the default `DISK` mode

#### Scenario: Report shard admission

- **WHEN** disk Search metrics are available on a Flex shard
- **THEN** the Flex backend reports `search_disk_doc_metadata_cache_limit_bytes`, `search_disk_doc_metadata_cache_charged_bytes` and `search_disk_doc_metadata_cache_allocation_denials` in `INFO SEARCH` and `INFO SEARCH_DISK`
- **AND** an attempted cache allocation with zero capacity increases denials and leaves the charged bytes at zero

### Requirement: Preserve document visibility

For the original query view and visibility rules, a cache hit SHALL produce the same visibility decision as fetching the full metadata. Only a count consumer that needs the document ID alone may use a hit. A shard lookup requiring a routing or slot check that uses the Redis key SHALL use the existing full-row path, including ongoing Redis trimming and pending Search slot cleanup. A pipeline stage that needs full metadata SHALL receive it through that path.

#### Scenario: Count with and without resident visibility

- **WHEN** an eligible count examines the same fully resident documents on two opted-in shards, with a pending trim requiring key validation on one shard
- **THEN** the full-row visibility rules apply on the shard with pending trim, including excluding documents in the affected ranges
- **AND** the warm, key-independent lookup on the other shard can use the presence and expiration metadata

### Requirement: Preserve the requested mode across persistence and replay

The index-spec encoding SHALL persist the requested mode. Index specs written before support for the option SHALL load as `DISK`. Each shard derives its memory bound from its own Flex settings. The cache contents are derived from the authoritative table.

#### Scenario: Reopen an opted-in index with a different local cap

- **WHEN** an opted-in index with resident documents is reopened with the SpeedB budget set to 100 percent of the local Flex limit
- **THEN** `FT.INFO` still reports `RAM_SLIM`, the reported cache limit and charged bytes are zero, and counts agree with the original shard
