## ADDED Requirements

### Requirement: Per-index doc-table layout

New Flex indexes SHALL default to `RAM_SLIM`. A caller MAY explicitly select `DISK`, `RAM_SLIM` or `RAM_FULL`. Restore SHALL preserve an explicit layout, including `DISK`.

#### Scenario: Flex default

- **WHEN** a caller creates an index without `DOCTABLE-MODE` or specifies `DOCTABLE-MODE RAM_SLIM`
- **THEN** Search keeps non-key metadata in RAM and resolves keys through the disk backend

#### Scenario: Explicit disk storage

- **WHEN** a caller specifies `DOCTABLE-MODE DISK` on Flex
- **THEN** Search keeps the disk layout across save and restore

#### Scenario: Invalid placement

- **WHEN** a caller repeats `DOCTABLE-MODE` or supplies an unsupported mode on Flex
- **THEN** Search rejects the create command

#### Scenario: Non-Flex creation

- **WHEN** a caller specifies `DOCTABLE-MODE` outside Flex and simulated Flex
- **THEN** Search rejects the unknown argument

#### Scenario: Inspect placement

- **WHEN** a caller runs `FT.INFO` on a Flex index
- **THEN** the final field of `index_definition` is `doc_table_storage_mode` with the effective mode
- **AND** `ram_usage_bytes` includes resident DocTable memory once, without a separate field under `components.doc_table`

#### Scenario: Inspect resident memory on a shard

- **WHEN** a caller runs `_FT.DEBUG RESIDENT_DOC_METADATA_BYTES <index>` on a Flex shard
- **THEN** Search returns the index's resident DocTable heap estimate in bytes on this shard, zero for DISK

#### Scenario: Simulated Flex

- **WHEN** a validation-only environment accepts a Flex placement option
- **THEN** Search uses its ordinary in-memory index and retains the parsed placement flags in the saved definition

#### Scenario: Restore outside Flex

- **WHEN** a plain RDB with a valid Flex mode is loaded outside Flex
- **THEN** Search preserves the mode in the definition and rebuilds the ordinary in-memory index

#### Scenario: Replication or AOF replay

- **WHEN** Search propagates a create command to replicas or the incremental AOF
- **THEN** it preserves the original arguments, including any explicit mode
- **AND** replay of a command without a mode uses the receiving server's creation default

### Requirement: Full residency

Flex SHALL accept an explicit `DOCTABLE-MODE RAM_FULL`. Acceptance SHALL be independent of `search-enable-unstable-features`.

#### Scenario: Explicit full residency

- **WHEN** a client requests `RAM_FULL` on Flex with unstable features disabled
- **THEN** Search stores the metadata and keys in RAM and keeps `RAM_SLIM` as the default for subsequent creates

#### Scenario: Conflicting saved modes

- **WHEN** a definition sets both resident mode flags
- **THEN** Search rejects the restore

#### Scenario: Saved or replicated layout

- **WHEN** Search restores or replays a `RAM_FULL` index
- **THEN** Search preserves the saved mode on Flex
