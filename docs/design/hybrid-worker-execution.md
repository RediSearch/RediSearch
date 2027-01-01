# FT.HYBRID worker execution

A single available worker must be able to complete a hybrid request. The worker that enters the executor runs a child itself and may take more. The worker that finishes the last child runs the continuation directly. A helper still waiting in the queue cannot delay the reply.

## Review map

Read each diff against its parent. The first five PRs preserve the existing SEARCH plus VSIM grammar. The sixth exercises the same executor with a variable number of dense KNN inputs.

| Layer | What it adds | What to check |
| --- | --- | --- |
| [#12621](https://github.com/RediSearch/RediSearch/pull/12621/files) | Execution contract | Which waits can prevent progress? |
| [#12622](https://github.com/RediSearch/RediSearch/pull/12622/files) | Benchmark configurations | Compare one and two workers under contention. Include concurrent writers when evaluating lock hold times. |
| [#12625](https://github.com/RediSearch/RediSearch/pull/12625/files) | Bounded runner tickets | Check inline submission, failed offers, last completion and late tickets independently of Redis. |
| [#12626](https://github.com/RediSearch/RediSearch/pull/12626/files) | Coordinator consumers and tail | Trace one cursor from shard publication to cleanup, including cancellation during setup. |
| [#12627](https://github.com/RediSearch/RediSearch/pull/12627/files) | Standalone and shard producers on query workers | Check spec lock ownership and document visibility across suspension, loading and resume. |
| [#12637](https://github.com/RediSearch/RediSearch/pull/12637/files) | Multi-KNN grammar and fusion | Check clause identity, global K, score oracles, limits and compatibility. |

[MOD-22390](https://redislabs.atlassian.net/browse/MOD-22390) covers the first four layers. [MOD-15531](https://redislabs.atlassian.net/browse/MOD-15531) covers the dedicated pool removal. [MOD-22391](https://redislabs.atlassian.net/browse/MOD-22391) owns the API decision. The runner ticket mechanism is introduced in #12625. Each **ticket** lets a runner claim work from one request. It carries no fixed child ordinal.

## The dependency that matters

A worker that queues children on its own pool and then waits for them can occupy the last slot they need. Several concurrent queries can exhaust even a large pool this way. Previously, shards used a dedicated depletion pool and the coordinator relied on queue order. The shared executor removes the dependency on another queued runner making progress.

```mermaid
flowchart LR
    P[Prepare the request] --> A[Child 0]
    P --> B[Child 1]
    P --> C[Child 2]
    A --> J{Last completion?}
    B --> J
    C --> J
    J -->|No| R[Claim more or retire]
    J -->|Yes| F[Run continuation inline]
```

A child drains its own result pipeline into buffered rows. Building the tail in advance does not start fusion. The continuation depends on completion of every child and consumes no separate queue slot. For a shard it publishes cursors. For a standalone query or coordinator it can run fusion, downstream operations and reply handling.

## Scheduling and lifetime

The main thread knows the number of clauses before dispatch. For a background standalone request it parses and validates the arguments, prepares the blocked-client handoff and submits the initial job. The dispatch worker builds the pipelines before offering helpers. Failure of the initial submission must report an error and clean up the blocked client. Once the executor has a caller, failed helper submissions only reduce available parallelism.

For N positive children and runner budget B, count the caller as one runner and offer at most `min(N, max(1, B)) − 1` helpers. For zero or one runner, or one child, the caller loops directly without allocating shared scheduling state. Redis still decides whether the command may use background execution. The zero-budget executor rule does not override disk or blocking restrictions.

| Counter | Initial value on the parallel path | Responsibility |
| --- | --- | --- |
| `next` | 1 | Child 0 belongs to the caller. A relaxed compare-and-exchange grants each other ordinal once and stops at N. |
| `remaining` | N | After releasing its locks and thread bindings, each child publishes completion through an acquire/release decrement. The runner observing 1 owns the continuation and sees prior child writes. |
| `tickets` | Number of runners including the caller | Keep the scheduler alive independently of the request. The caller releases rejected offers in bulk. The last release frees the scheduler. |

### One worker, three children

The caller runs all three children on its current thread. It never joins a queued task. Two simultaneous queries can take turns on a single worker because neither needs a second worker to finish.

```mermaid
flowchart LR
    A[Caller] --> B[Drain 0] --> C[Drain 1] --> D[Drain 2] --> E[Finish inline]
```

### Three children, two runners

```mermaid
sequenceDiagram
    participant C as Caller
    participant H as Helper
    participant G as Ticket group
    C->>G: Reserve child 0 and offer one helper
    H->>G: Claim child 1
    par Caller works
        C->>C: Drain child 0
    and Helper works
        H->>H: Drain child 1
        H->>G: Publish 1 and claim child 2
    end
    C->>G: Publish 0 and retire
    H->>G: Publish 2, remaining goes from 1 to 0
    H->>H: Finish the request
    H->>G: Release final ticket
```

This is one valid interleaving. Other schedules must produce the same scores and error precedence.

* **Inline helper** — A submit callback may invoke the helper before returning. Child 0 remains reserved, so the request survives submission even if that helper drains all other children.
* **Late helper** — The caller may drain everything and free the request before a queued callback starts. The callback consults only the group, observes exhaustion and releases its reference. It must never dereference the request.
* **Rejected helper** — No ordinal belongs to a rejected offer. The work remains claimable. Releasing the rejected references must not free the group while the caller still needs it.

### When the request ends before a helper starts

With three children and three runners, suppose both helper tickets stay queued. The caller drains all three children. The scheduler must survive the request, even though all useful work is done.

| Event | next | remaining | tickets | May a queued helper still touch the request? |
| --- | ---: | ---: | ---: | --- |
| Caller reserves 0 and offers two helpers | 1 | 3 | 3 | Only after claiming a child |
| Caller completes 0 and claims 1 | 2 | 2 | 3 | Only if it claims 2 |
| Caller completes 1 and claims 2 | 3 | 1 | 3 | No children remain to claim |
| Caller completes 2, runs finish and releases its ticket | 3 | 0 | 2 | No. The request may already be freed. |
| First late helper finds no work and retires | 3 | 0 | 1 | No |
| Second late helper retires | — | — | 0 | The group is freed. |

Review `HybridExecutor_Run` alongside `tests/cpptests/test_cpp_hybrid_executor.cpp`. In particular, distinguish the last **claim**, the last **completion** and the last **ticket release**.

## Two execution tiers

```mermaid
sequenceDiagram
    participant C as Coordinator pool
    participant IO as I/O runtime
    participant S as Shard query workers
    C->>IO: Prepare one reader per clause and fan out _FT.HYBRID
    IO->>S: Execute local child pipelines
    S->>S: Last child publishes per-clause cursors
    S-->>IO: Shard cursor map
    IO->>S: Arm cursor reads as this shard replies
    S-->>IO: Rows for each clause
    IO-->>C: Feed each clause reader across shards
    C->>C: Reduce each arm globally
    C->>C: Last completion fuses lists and applies final LIMIT
```

The shard exchange repeats independently for every shard. The coordinator can start reading from a ready shard before the slowest shard publishes its cursors. Each published ID enters iterator ownership immediately so standard teardown can reclaim it on abort. Readers may wait for network I/O. Their progress does not require a sibling ticket to start on the same pool.

The coordinator uses its own pool budget. Each coordinator child consumes one clause across shards. Shards and standalone requests use the configured query-worker budget. A shard never fuses its local winners. With K = 1, if distances are 0.1 on shard A and 0.4 on shard B, only A contributes for that clause. Fusing local winners would incorrectly give B credit. Different shards can assign the same numeric document ID to unrelated keys.

## Spec consistency

```mermaid
sequenceDiagram
    participant D as Dispatch worker
    participant A as Producer A
    participant W as Writer
    participant B as Producer B
    D->>D: Lock spec for read and capture max ID 42
    D->>D: Build all roots, suspend and unlock
    D->>A: Run with bound 42
    A->>A: Acquire read lock, drain and unlock
    W->>W: Acquire write lock, insert ID 43 and unlock
    D->>B: Run with bound 42
    B->>B: Acquire read lock and exclude ID 43
```

The diagram shows one legal schedule. Producers may also overlap while holding independent read locks.

| Phase | Lock and visibility contract |
| --- | --- |
| Build | Acquire one spec read lock before constructing child iterators. For RAM background execution, capture one upper document ID for all children. Open disk read views during the locked build. |
| Handoff | Suspend root iterators before releasing the build lock. Keep spec lifetime references separate from lock ownership. Never pass a held read lock from one thread to another. |
| Execute | Each background producer acquires and releases its own read lock and uses its own Redis context. Preserve safe-loader unlock, Redis access, resume and revalidation behavior. |
| Complete | Release producer locks and thread-local bindings before reporting completion. The continuation can run on any finishing runner. |
| Foreground RAM | The inline path can carry the build lock through depletion by suppressing child unlocks for that interval. Restore normal unlock behavior during cleanup. |

If the common maximum is 42, an insert receiving ID 43 between child reads must be excluded from both inputs. If the index was empty, zero is a valid bound and the first insert must also be excluded. This is an upper bound on newly assigned IDs. Updates, deletes and renames can still affect what each reader observes. Disk uses its own read views.

## Timeout and reply ownership

```mermaid
flowchart LR
    A[Prepared tail] --> B[Children running]
    B --> C[Last child completes]
    B -. Strict timeout .-> T{Who claims results first?}
    C --> T
    T -->|Timeout| D[Empty reply with warning]
    T -->|Tail| E[Run pipeline and store results]
    E --> F[Existing reply arbitration]
    D --> G[Late completion only cleans up]
```

* Before the claim, a winning RETURN-STRICT timeout can reply empty with a warning. An eventual continuation must observe that outcome and avoid a duplicate reply.
* After the claim, keep master’s safe-loader preemption and stored-result wait where required. A prepared tail alone does not authorize recovery.
* Preserve FAIL, RETURN, memory stops, disconnect and cursor rollback independently. Never wait for an unstarted helper to acknowledge cancellation.

Test before initial dispatch, between producers, before the claim, at the safe-loader GIL boundary and after storage. Check one reply, cleanup after late completion and no stranded cursors. See `test_blocked_client_timeout.py` and `test_hybrid_multithread.py`.

## Multi-KNN as a consumer

The [multi-KNN proposal](https://github.com/RediSearch/RediSearch/blob/32290ef04413b0698ab0e054f6c3fe7a85637bfd/openspec/changes/hybrid-multi-knn/proposal.md) adds a counted vector-only form. Two through ten dense KNN clauses use the existing VSIM options. The executor itself requires only a positive count. The parser owns the public limits.

```text
FT.HYBRID products 3
  VSIM @title_vec $t KNN 2 K 100
  VSIM @image_vec $i KNN 2 K 100
  VSIM @description_vec $d KNN 2 K 100
  COMBINE LINEAR 5 WEIGHTS 3 0.5 0.3 0.2
  LIMIT 0 10 PARAMS 6 t <title-blob> i <image-blob> d <description-blob>
```

The ordinal connects each arm to its own field, vector, filter, cursor, score alias, profile and weight. A document with normalized similarities 0.8, missing and 0.5 scores `0.5 × 0.8 + 0.3 × 0 + 0.2 × 0.5 = 0.5`. RRF remains the default and optionally weights each reciprocal rank. Apply the final LIMIT after fusion.

Verify the same document scores after permuting arms together with their weights. Include repeated fields, disjoint hits, count boundaries, mismatched weights and duplicate explicit aliases. Preserve SEARCH plus VSIM and its original wire format. An unsupported shard must surface an error for the counted form.

## Why fusion stays at the tail

In local experiments on the multi-KNN head, a prototype let ready children accumulate rows once every child had been claimed. It skipped windows below 512. Final scoring and downstream aggregation still ran at the tail.

| Workload on 16 standalone workers | Window | Clients | Median throughput change from overlap |
| --- | ---: | ---: | ---: |
| Three dense fields, weighted LINEAR | 1,000 | 1 | +16.6% |
| Three dense fields, weighted LINEAR | 1,000 | 8 | +3.8% |
| Three dense fields, weighted LINEAR | 10,000 | 8 | +5.2% |
| SEARCH plus VSIM, RRF | 1,000 | 8 | −1.9% |
| SEARCH plus VSIM, RRF with concurrent searches and writes | 1,000 | 4 hybrid, 2 search, 2 writers | −4.0% |

These are four short local trials per build on 15,000 hashes with 64-dimensional FLAT L2 vectors. The baseline is the same stack with tail-only fusion. Immediate accumulation also lost 6.3% in the eight-client RRF case. Under load the measured benefit does not justify concurrent ownership of partial merger state. Compare against master separately at equal CPU budgets, including writer latency, memory and zero, one, two, four and eight workers.

Profile allocation and key hashing before revisiting scheduling. A [separate experiment](https://github.com/RediSearch/RediSearch/pull/13143) showed that a rename can preserve an ID while changing key identity. Adding IDs to shard replies also cost roughly 10% throughput in the three-field, eight-client case at window 1,000. The stack keeps key matching.

## Deferred recovery

[MOD-22491](https://redislabs.atlassian.net/browse/MOD-22491) tracks integration with [reply buffers](https://github.com/RediSearch/RediSearch/pull/11365), [local producer ownership and recovery](https://github.com/RediSearch/RediSearch/pull/11745) and [coordinator recovery](https://github.com/RediSearch/RediSearch/pull/11746). The [archived prototype](https://github.com/RediSearch/RediSearch/tree/07bfed38b3) preserves the combined implementation. The temporary integration base is outside the merge chain.

Publish the recoverable tail **before dispatch** so a strict timeout can access it even while the initial job is still queued. Normal fusion still starts only after the last child finishes.

Recover each eligible producer independently without waiting for work parked on the GIL, a spec lock or transport. Resume from the committed reply prefix within the original limit. Test exactly one reply, valid RESP framing, warnings, profiles, cursor rollback and cleanup after a parked worker resumes.
