## Storage and identity

An opted-in disk index holds its live non-key metadata by doc ID in RAM. SpeedB stores the Redis key. Indexing prepares fallible allocations before committing the batch and publishes its metadata only after commit. The shared SpeedB block cache remains available for keys.

SST save and restart pair a versioned metadata section with the existing disk capture. Plain RDB restore reindexes from the keyspace and assigns matching document IDs and keys. Reject unsupported storage modes on create and load.

A derived RAM cache backed by full SpeedB rows supports eviction. An authoritative table avoids stale fills and removes duplicate fields from the durable SpeedB rows. The first stack requires full residency and retains the existing key-aware path for routing and early key use.
