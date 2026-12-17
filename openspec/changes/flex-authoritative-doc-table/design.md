## Storage and identity

A `RAM_SLIM` index holds its live non-key metadata by doc ID in RAM. SpeedB stores the Redis key. Indexing prepares fallible allocations before committing the batch and publishes its metadata only after commit. The shared SpeedB block cache remains available for keys.

SST save and restart pair a versioned metadata section with the existing disk capture. Plain RDB restore reindexes from the keyspace and assigns matching document IDs and keys. Reject unsupported storage modes on create and load.

A derived RAM cache backed by full SpeedB rows supports eviction. An authoritative table avoids stale fills and removes duplicate fields from the durable SpeedB rows. The first stack requires full residency and retains the existing key-aware path for routing and early key use.

## Creation and replay

The shard applies the default only to a new client request on a compatible Flex backend. A simulated Flex environment validates options without enabling resident storage. RDB, SST, and slot migration restore saved mode flags.

On a new implicit `RAM_SLIM` create, the primary records `DOCTABLE RAM_SLIM` in the replicated command and AOF. This keeps older commands with no mode on `DISK`. Explicit modes pass through unchanged. Upgrade all receiving shards to support resident metadata before creating resident indexes.

## Experimental full residency

`RAM_FULL` also keeps Redis keys in RAM, trading additional memory for fewer key reads. It requires a backend that supports full residency and the shared `search-enable-unstable-features` setting on every shard accepting client requests. Enabling that setting leaves the default at `RAM_SLIM`.

Gate new requests in the shared shard parser. Replication, AOF replay, and restore must honor an already accepted mode after the setting changes. The backend capability check still applies. This placement has a versioned storage contract and requires persistence review independently of the runtime gate.
