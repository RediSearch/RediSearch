## ADDED Requirements

### Requirement: Per-index doc-table layout

New Flex indexes SHALL default to `RAM_SLIM` on a compatible backend and `DISK` otherwise. A caller MAY explicitly select `DISK`, `RAM_SLIM` or `RAM_FULL`. Restore SHALL preserve an explicit layout, including `DISK`.

#### Scenario: Definition predates placement flags

- **WHEN** Search restores a definition that could not record the placement
- **THEN** attaching its SSTs preserves `DISK` and rebuilding from the keyspace uses the compatible creation default

#### Scenario: Compatible Flex backend

- **WHEN** a caller creates an index without `DOCTABLE-MODE` or specifies `DOCTABLE-MODE RAM_SLIM`
- **THEN** Search keeps non-key metadata in RAM and resolves keys through the disk backend

#### Scenario: Explicit disk storage

- **WHEN** a caller specifies `DOCTABLE-MODE DISK` on a compatible backend
- **THEN** Search keeps the disk layout across save and restore

#### Scenario: Backend lacks resident support

- **WHEN** a caller requests or restores `RAM_SLIM` without a compatible Flex backend
- **THEN** Search rejects the create or restore operation

#### Scenario: Replication or AOF replay

- **WHEN** Search replays a create command
- **THEN** an omitted mode uses the normal create default and a new defaulted index replays with explicit `DOCTABLE-MODE RAM_SLIM`

### Requirement: Full residency

An explicit `DOCTABLE-MODE RAM_FULL` SHALL require backend support for full residency. Acceptance SHALL be independent of `search-enable-unstable-features`.

#### Scenario: Explicit full residency

- **WHEN** a client requests `RAM_FULL` on a compatible backend with unstable features disabled
- **THEN** Search stores the metadata and keys in RAM and keeps `RAM_SLIM` as the default for subsequent creates

#### Scenario: Backend lacks full residency

- **WHEN** a client requests `RAM_FULL` on a backend that only supports `RAM_SLIM` and `DISK`
- **THEN** Search rejects the create

#### Scenario: Saved or replicated layout

- **WHEN** Search restores or replays a `RAM_FULL` index
- **THEN** Search preserves the saved mode on a compatible backend and rejects an incompatible backend
