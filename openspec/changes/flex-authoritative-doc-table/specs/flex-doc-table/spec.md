## ADDED Requirements

### Requirement: Per-index doc-table layout

New Flex indexes SHALL default to `RAM_SLIM`. A caller MAY select either layout explicitly. Restore SHALL preserve an explicit layout, including `DISK`.

#### Scenario: Definition predates placement flags

- **WHEN** Search restores a definition that could not record the placement
- **THEN** attaching its SSTs preserves `DISK` and rebuilding from the keyspace uses the creation default

#### Scenario: Flex default

- **WHEN** a caller creates an index without `DOCTABLE-MODE` or specifies `DOCTABLE-MODE RAM_SLIM`
- **THEN** Search keeps non-key metadata in RAM and resolves keys through the disk backend

#### Scenario: Explicit disk storage

- **WHEN** a caller specifies `DOCTABLE-MODE DISK` on Flex
- **THEN** Search keeps the disk layout across save and restore

#### Scenario: Simulated Flex

- **WHEN** a validation-only environment accepts a Flex placement option
- **THEN** Search creates an ordinary memory index and saves it without a resident disk layout

#### Scenario: Restore outside Flex

- **WHEN** a plain RDB with a valid Flex mode is loaded outside Flex
- **THEN** Search preserves the mode in the definition and rebuilds the ordinary in-memory index

#### Scenario: Replication or AOF replay

- **WHEN** Search propagates a create command to replicas or the incremental AOF
- **THEN** it preserves the original arguments, including any explicit mode
- **AND** replay of a command without a mode uses the receiving server's creation default
