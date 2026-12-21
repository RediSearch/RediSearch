# rdb-persistence (delta)

Required-capability marker in RDB snapshots. On merge, fold into
`openspec/specs/rdb-persistence/spec.md`.

## ADDED Requirements

### Requirement: Snapshots with multi-value disk VECTOR indexes carry a capability marker
Search SHALL write the `ft_reqcap` AUX block, with the bit "disk multi-value
VECTOR" set, before the `ft_index0` block of any snapshot taken in Flex mode
while at least one index has a multi-value VECTOR field. It SHALL write no
`ft_reqcap` block otherwise.

#### Scenario: Flex database with a multi-value VECTOR index
- **WHEN** Flex mode is on and an index has a multi-value VECTOR field, even with 0 documents
- **AND** a snapshot is saved (SAVE, BGSAVE, full sync, hot restart, AOF preamble)
- **THEN** the snapshot SHALL contain `ft_reqcap` with bit 0 set, before `ft_index0`

#### Scenario: Nothing to mark
- **WHEN** Flex mode is off, or no index has a multi-value VECTOR field, or no index exists
- **THEN** the snapshot SHALL NOT contain an `ft_reqcap` block

### Requirement: The reader refuses what it does not understand
Search SHALL fail the load of an `ft_reqcap` block with a higher encoding version
than it supports, before reading the payload, or with a capability bit it does
not know. It SHALL store nothing from the block.

#### Scenario: Higher encoding version
- **WHEN** the block has encoding version 2
- **THEN** the load SHALL fail and the payload SHALL NOT be read

#### Scenario: Unknown capability bit
- **WHEN** the payload has a bit other than bit 0 set
- **THEN** the load SHALL fail
