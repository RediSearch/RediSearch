# Make older Search modules refuse snapshots with multi-value disk VECTOR indexes

## Why

A Flex database can hold a VECTOR field that indexes several vectors per JSON
document. A Search module without multi-value disk support loads such a snapshot
without noticing: a plain RDB load only rebuilds the schemas and refills the index
from the keys. The module then asserts in the disk indexer and crash-loops, or
serves a partial index. The index schema version cannot prevent this: older
modules reject only versions below their own minimum, so a bump never reaches
the modules already shipped.

## What Changes

Search registers a second RDB AUX type, `ft_reqcap` (encoding version 1), before
`ft_index0`. Its payload is one unsigned bitmask of required capabilities; bit 0
is "disk multi-value VECTOR".

- The block is written only in Flex mode while some index has a multi-value
  VECTOR field. Every other snapshot is unchanged.
- Redis refuses an AUX block whose type no module registers, before Search loads
  any index schema. An older module refuses the snapshot by name: startup and hot
  restart exit, a replica refuses the sync until upgraded.
- The new reader refuses a higher encoding version or an unknown bit, and stores
  nothing.
- The type is never unregistered. Keep writing the block while any multi-value
  disk VECTOR index can exist.

Not covered:
- Commands, not snapshots: `FT.CREATE` of a multi-value VECTOR index sent to an
  already synced older replica, or replayed from an AOF command tail, reaches the
  older module with no marker check. Upgrade every replica before creating such
  indexes.
- Multi-value TEXT, TAG, NUMERIC and GEO on disk. Older modules skip those
  documents at indexing (partial index, no crash); a later change can add a bit.
