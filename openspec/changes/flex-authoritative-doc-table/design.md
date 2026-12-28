## Storage and identity

A Flex index owns one document-table layout for its lifetime. In `RAM_SLIM`, visibility and scoring metadata remain in RAM while the backend resolves binary keys by document ID. `DISK` keeps the existing layout. The Flex parser and disk module ship together. The parser defines which modes a build accepts.

The index encoding records the mode independently of score skipping. Plain RDB load rebuilds from the keyspace and checkpoint restore checks that the saved backend state matches the requested mode. Outside Flex a plain RDB rebuild uses the ordinary in-memory DocTable. The saved mode remains in the definition for a later Flex restore. Conflicting mode flags fail before the index opens.

## Creation and replay

Replication and the incremental AOF carry the original create arguments. An explicit mode survives replay. If the caller omits the mode, the replaying server applies its own default, currently `RAM_SLIM` on Flex. A future default change can therefore affect an index rebuilt from a command. Specify the mode to keep the same layout across such a change.

An RDB carries the saved layout, including explicit `DISK`. A plain rebuild and an SST restore both read the saved flags. Clear placement bits select `DISK`. Simulated Flex validates the option without enabling resident storage. Deploy matching readers across shards and replicas. Upgrading a previous disk deployment or replaying its untagged creates is outside the supported scope.

## Internal write failures

All placements use the existing disk indexing contract. Failure to open a batch or stage document metadata stops the process. Continuing could leave a replica without a result for an acknowledged write or associate an old vector with a new document. Ordinary field validation and batch commit errors keep their existing handling.

## Full residency

`DOCTABLE-MODE RAM_FULL` keeps the binary Redis keys alongside the metadata in RAM. It avoids the key read at the cost of additional memory proportional to key count and length. Only an explicit request selects FULL. Search preserves the chosen layout on create, replication, AOF replay and restore. No module setting selects or enables this mode.

## Representation and alternatives

Search encoding 36 assigns `Index_DiskDocTableRamSlim` and `Index_DiskDocTableRamFull` in the existing flags word. Clear placement bits select DISK. There is no new conditional field to read. Masking the bits by version could silently reinterpret the saved backend layout.

- Defaulting to DISK would avoid the RAM cost but leave key-independent reads on the storage path. Operators can select DISK explicitly.
- Injecting a default into the replicated command would freeze it across versions. Matched deployments can preserve the caller's arguments and apply the same parser on replay.
- A backend capability probe would duplicate the supported mode list. The parser and backend ship together.
