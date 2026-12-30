# FT.HYBRID worker execution

A worker that waits for another queued task in the same pool can prevent that task from ever starting. Run producers on the existing query pool on shards and standalone, and on the existing coordinator pool for distributed queries. Remove the dedicated depletion pool. Keep the public SEARCH and VSIM pair in this change. The scheduler accepts any positive child count so the parser and fusion API can evolve separately.

## Scheduling and lifetime

Build all child pipelines and the tail before offering work. Reserve the first child for the caller. Offer bounded helper tickets and let each runner claim more children until none remain. A rejected helper leaves its work available to the caller. A runner never waits for a sibling. The last completion alone runs the continuation inline, either fusion or shard cursor publication. Completion order cannot determine ranking or error precedence.

Protect claims and completions at child boundaries. Queued tickets retain a small scheduler object. A late ticket that cannot claim work must never touch the completed request. Release thread-local bindings and locks before recording completion. Keep the original inline path for zero workers and nonblocking execution, including disk restrictions.

## Spec consistency

Build under one spec read lock. Capture the common upper document ID for RAM, including an explicit zero for an empty index. Open disk views under the build lock. Suspend iterators before unlocking. Each producer acquires and releases its own lock and uses its own Redis context. Keep loader release and revalidation rules. A shared upper bound excludes later inserts but does not provide snapshot isolation across updates and deletes.

## Timeouts

Keep master's reply arbitration. Prepare the tail separately from running it. Claim aggregate results only when entering the tail after producers finish. A strict timeout that wins before that point replies empty with the timeout warning. After the claim, retain safe-loader preemption and the existing stored-result wait. Preserve FAIL, RETURN, memory stops, disconnect cleanup and the internal shard cursor protocol. Never wait for a queued helper to acknowledge cancellation.

Verify one-worker progress, simultaneous requests, rejected and stale tickets, deterministic fusion, cursor rollback and first insertion. Exercise timeout before dispatch, during depletion, while a sibling is parked, during fusion and after result storage. Compare latency, throughput, memory and write latency against master with equal CPU budgets and zero, one, two, four and eight workers.

## Deferred recovery

[MOD-22491](https://redislabs.atlassian.net/browse/MOD-22491) tracks integration with [reply buffers](https://github.com/RediSearch/RediSearch/pull/11365) and [pipeline ownership](https://github.com/RediSearch/RediSearch/pull/11743). The [archived prototype](https://github.com/RediSearch/RediSearch/tree/07bfed38b3) preserves the combined implementation.

Publish a recoverable tail before the first claim while retaining normal fusion on last completion. Recover each eligible producer independently without waiting for work parked on the GIL, a spec lock or transport. Resume from the committed reply prefix within the original limit. Test exactly one reply, valid RESP framing, warnings, profiles, cursor rollback and cleanup after a parked worker resumes.
