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

### Requirement: Experimental full residency

New `DOCTABLE-MODE RAM_FULL` requests SHALL require both the unstable-features flag and a compatible backend. Changing the flag SHALL leave existing indexes and the default placement unchanged.

#### Scenario: Disabled by default

- **WHEN** a client requests `RAM_FULL` while unstable features are disabled
- **THEN** Search rejects the request and names `CONFIG SET search-enable-unstable-features yes`

#### Scenario: Enabled on a compatible backend

- **WHEN** a client requests `RAM_FULL` while unstable features are enabled
- **THEN** Search stores the metadata and keys in RAM

#### Scenario: Flag disabled after creation

- **WHEN** Search restores or replays a previously accepted `RAM_FULL` index
- **THEN** Search preserves the saved mode on a compatible backend and rejects an incompatible backend
