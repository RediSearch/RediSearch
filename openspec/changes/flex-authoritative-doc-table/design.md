## Storage and identity

A Flex index owns one document-table layout for its lifetime. In `RAM_SLIM`, visibility and scoring metadata remain in RAM while the backend resolves binary keys by document ID. `DISK` keeps the existing layout. The backend advertises supported resident modes through its document-table API.

The index encoding records the mode independently of score skipping. Encodings predating the mode load as `DISK`. Plain RDB load rebuilds from the keyspace and checkpoint restore checks that the saved backend state matches the requested mode. Incompatible resident modes fail before opening the index.

## Creation and replay

The shard applies the default only to a new client request on a compatible Flex backend. A simulated Flex environment validates options without enabling resident storage. RDB, SST, and slot migration restore saved mode flags.

On a new implicit `RAM_SLIM` create, the primary records `DOCTABLE-MODE RAM_SLIM` in the replicated command and AOF. This keeps older commands with no mode on `DISK`. Explicit modes pass through unchanged. Upgrade all receiving shards to support resident metadata before creating resident indexes.

## Full residency

`DOCTABLE-MODE RAM_FULL` keeps the binary Redis keys alongside the metadata in RAM. It avoids the key read at the cost of additional memory proportional to key count and length. Only an explicit request selects FULL. A compatible backend checks and preserves the chosen layout on create, replication, AOF replay and restore. No module setting selects or enables this mode.
