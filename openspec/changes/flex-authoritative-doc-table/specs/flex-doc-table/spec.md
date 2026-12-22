## ADDED Requirements

### Requirement: Per-index doc-table layout

New Flex indexes SHALL default to `RAM_SLIM` on a compatible backend and `DISK` otherwise. A caller MAY select either layout explicitly. Restore SHALL preserve an explicit layout, including `DISK`.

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
