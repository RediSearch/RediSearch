# Flex document table visibility

## ADDED Requirements

### Requirement: Select a document table mode for a Flex index

`FT.CREATE` SHALL accept one optional `DOCTABLE DISK|RAM_SLIM` clause before `SCHEMA` on a Flex index. Omitting the option requests `DISK`. `RAM_SLIM` requests a derived cache over the existing disk document table. The requested mode is fixed for the life of the index.

#### Scenario: Validate the option

- **WHEN** a client passes `DOCTABLE` to a non-Flex index or repeats it in the same definition
- **THEN** index creation fails
- **AND** index creation rejects a missing or unrecognized mode

### Requirement: Enforce one local cache budget

The startup setting `search-disk-doc-metadata-max-bytes` SHALL cap the combined charged allocations of all opted-in indexes on each shard. It SHALL default to zero. A backend MAY use less than the configured cap to respect the local Flex memory budget.

#### Scenario: Use disk when the cache is unavailable

- **WHEN** an index requests `RAM_SLIM` and the local cap is zero, capacity is exhausted, or the backend cannot serve the cache lookup
- **THEN** the query uses the disk document table and preserves the same result semantics

#### Scenario: Report the requested mode

- **WHEN** an index requests `RAM_SLIM`
- **THEN** `FT.INFO` reports that requested mode with the index definition even when the effective read path is disk

#### Scenario: Report shard admission

- **WHEN** a positive local cap is configured
- **THEN** `INFO SEARCH` reports the effective shard cap, charged allocations and admission denials

### Requirement: Preserve document visibility

For the original query view and visibility rules, a cache hit SHALL produce the same visibility decision as fetching the full metadata. A pipeline stage that needs full metadata SHALL receive it through the existing read path.

### Requirement: Preserve the requested mode across persistence and replay

The index-spec encoding SHALL persist the requested mode. Index specs written before support for the option SHALL load as `DISK`. The local memory cap is deployment configuration. The cache contents are derived from the authoritative table.

#### Scenario: Reopen an opted-in index with a different local cap

- **WHEN** a primary or replica reopens an opted-in index on a shard with a different cap
- **THEN** the index keeps the requested mode and serves the same results with the new shard's available cache capacity
