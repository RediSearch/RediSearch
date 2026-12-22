## ADDED Requirements

### Requirement: Per-index doc-table layout

New Flex indexes SHALL default to `RAM_SLIM` on a compatible backend and `DISK` otherwise. A caller MAY select either layout explicitly. Restore SHALL preserve the saved layout, including `DISK` for encodings that predate placement flags.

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
- **THEN** an omitted mode preserves legacy `DISK` storage and a new defaulted index replays with explicit `DOCTABLE-MODE RAM_SLIM`
