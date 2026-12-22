## Storage and identity

A Flex index owns one document-table layout for its lifetime. In `RAM_SLIM`, visibility and scoring metadata remain in RAM while the backend resolves binary keys by document ID. `DISK` keeps the existing layout. The backend advertises supported resident modes through its document-table API.

The index encoding records the mode independently of score skipping. Plain RDB load rebuilds from the keyspace and checkpoint restore checks that the saved backend state matches the requested mode. Incompatible resident modes fail before opening the index.

## Creation and replay

On a compatible Flex backend an omitted mode selects the same default during creation and command replay. A simulated Flex environment validates options without enabling resident storage. Stored placement wins on restore and transfer, including explicit DISK. A pre-placement definition on compatible Flex selects SLIM on a plain rebuild and DISK when reopening SSTs.

On a new implicit `RAM_SLIM` create, the primary records `DOCTABLE-MODE RAM_SLIM` in the replicated command and AOF. Explicit modes pass through unchanged. This assumes a single compatible release across the deployment. Upgrading a previous disk deployment or replaying its untagged creates is outside the supported scope.

## Internal write failures

All placements use the existing disk indexing contract. Failure to open a batch or stage document metadata stops the process. Continuing could leave a replica without a result for an acknowledged write or associate an old vector with a new document. Ordinary field validation and batch commit errors keep their existing handling.

## Full residency

`DOCTABLE-MODE RAM_FULL` keeps the binary Redis keys alongside the metadata in RAM. It avoids the key read at the cost of additional memory proportional to key count and length. Only an explicit request selects FULL. A compatible backend checks and preserves the chosen layout on create, replication, AOF replay and restore. No module setting selects or enables this mode.
