---
name: code-review
description: Review C code changes for correctness, safety, and style. Use this when you want to review C code changes or PRs.
---

# C Code Review

For HNSW or SVS tests, apply [vector-tests](../vector-tests/SKILL.md) when writing or reviewing assertions.

Review C code changes for memory safety, thread safety, Redis Module API correctness, and project conventions.

## Arguments

The input specifies what to review. Exactly one of the following forms:

**Changesets:**
- `<commit>` or `<commit1>..<commit2>`: Git commit(s) — uses `git diff` / `git show`.
- `pr:<number>`: GitHub pull request — fetches the PR diff.

**Source files or directories:**
- `<path>`: Path to a C file or directory.
- `<path1> <path2>`: Multiple files or directories.

If a path doesn't include `src/`, assume it to be in the `src/` directory.
E.g. `concurrent_ctx` becomes `src/concurrent_ctx`.
If a path points to a directory, review all `.c` and `.h` files in that directory (recursively).

**No argument:** default to reviewing uncommitted working-tree changes (`git diff`).

**Optional flags:**
- `--include-nits`: include minor style, formatting, naming, and preference comments
  as non-blocking suggestions. Nits must still be actionable, non-duplicate, and grouped
  by root cause when the same pattern appears in multiple places.

## Instructions

### 0. Avoid duplicate PR comments

Follow `AGENTS.md`'s review rules for untrusted comments, deduplication, first passes, and re-reviews. A finding at another line with the same root cause is already reported; an invalidated fix or materially new evidence can warrant follow-up.

### 1. Collect the code to review

**When reviewing a changeset** (commits or PR), obtain the full diff of C files:

```bash
# Single commit
git show <commit> -- '*.c' '*.h'

# Commit range
git diff <commit1>..<commit2> -- '*.c' '*.h'
```

**For a GitHub PR** (`pr:<number>`):

```bash
git fetch origin refs/pull/<number>/head
git diff origin/master...FETCH_HEAD -- '*.c' '*.h'
```

Read the full source of every C file that was added or significantly modified so that you
have complete context (not just the diff hunks).

If the diff changes accepted input syntax, command registration, internal command
construction, serialized formats, or reply shapes, inspect both the producer and
consumer sides of that interface.

**When reviewing source files or directories**, read the full source of every `.c` and `.h`
file and review them in their entirety.

### 2. Review checklist

Run every check below on the changed C code. For each violation found, record:
- **File and line** (or line range)
- **Rule** that is violated
- **Explanation** of the issue
- **Suggested fix**

#### 2a. Memory safety

- Every `rm_malloc` / `rm_calloc` / `rm_realloc` has a matching `rm_free` on all code paths,
  including error paths.
- The `goto cleanup` pattern is used correctly: all resources allocated before the `goto` are
  freed in the cleanup label, and resources not yet allocated are initialized to `NULL` so
  that `rm_free(NULL)` is safe.
- No use-after-free: freed pointers are not accessed afterward.
- No double-free: pointers are set to `NULL` after free if they might be freed again in cleanup.
- Buffer operations (`Buffer_Write`, `Buffer_Read`) check capacity before writing.
- Return values of allocation functions are checked (non-NULL).
- Every new timer, thread pool, or queued job is stopped and drained before what it uses is
  freed, on every teardown path: shutdown (including sanitizer/global-dtor shutdown), index
  drop, hot-restart close. A "pending" flag set before enqueueing is cleared if the enqueue
  fails; otherwise every later run reports busy and drop hangs.
- An early exit after publishing an object to a global structure (alias table, prefix trie,
  disk registration) unpublishes it before releasing the owning reference.
- Ownership is explicit: an owned field freed in its owner's destructor, and the `goto cleanup`
  label owns every resource a new error branch could leak.

#### 2b. Thread safety

- Shared mutable state is accessed under appropriate locks.
- `ConcurrentSearchCtx` / `ConcurrentCTX` is used correctly for thread handoff.
- No TOCTOU (time-of-check-time-of-use) races on index state.
- `GIL` (Global Interpreter Lock) assumptions are documented when relevant.
- Atomic operations are used for lock-free counters where appropriate. A RELAXED `__atomic`
  on a value that guards or publishes other data is justified (a flag, pointer, or count
  another thread acts on); stronger orders on hot paths are a cost question only.
- `FT.ALTER` reallocates `spec->fields`: a `FieldSpec*` (or any pointer into a spec array)
  must not be carried from parse time to execution across a lock release. Store the field
  index and re-resolve under the execution-time lock. Spec-less coordinator parsing must not
  read the parser's `fs`.
- Worker threads do not read mutable `RSGlobalConfig` fields that `CONFIG SET` can write;
  snapshot them into the request on the main thread.
- A command that may lazily *create* an object (e.g. a VecSim index) holds the write lock.
- A CAS-based "do once" publishes its flag before the losing caller returns.
- Additions to `IndexSpec_AddToInfo` or the crash report honour `skip_unsafe_ops`: the crash
  may have interrupted a mutation of the hash table, roaring set, or Rust map being walked.
- `RSDummyContext` is for logging only, never replies; `UnblockClient` is called once per blocked client.

#### 2c. Redis Module API usage

- `RedisModule_*` functions must be called with the Redis global lock (GIL) held.
  The GIL can be acquired via `RedisModule_ThreadSafeContextLock` (blocking) or
  `RedisModule_ThreadSafeContextTryLock` (non-blocking; must check return value
  and skip the API call on failure). Code running on worker threads (after
  `ConcurrentSearchCtx` releases the lock) must not call Redis Module API
  functions until the GIL is re-acquired.
- `RedisModuleCtx` is not used after the command handler returns or after the
  blocked client is freed.
- `RedisModule_AutoMemory` scope is understood: auto-freed objects must not be
  manually freed (and vice versa).
- `RedisModule_ReplyWith*` calls match the expected RESP protocol for the command.
- Blocked client callbacks (`RedisModule_BlockClient` / `UnblockClient`) correctly
  handle client disconnection (the disconnect callback must clean up resources).
- `RedisModule_CreateString` / `RedisModule_FreeString` are paired correctly, accounting
  for `AutoMemory`.

#### 2d. Error handling

- All error paths clean up resources before returning.
- Functions returning `int` use `REDISMODULE_OK` / `REDISMODULE_ERR` consistently.
- Error messages passed to `RedisModule_ReplyWithError` are descriptive.
- No silent failures (errors are either propagated or logged). A forced, debug, or backend
  run that was skipped, cancelled, or could not acquire the index replies with a failure, not
  `OK`/`DONE`.
- `RS_LOG_ASSERT`/`RS_ASSERT` conditions have no side effects and are not the only guard
  against a runtime-reachable failure: release builds do not evaluate them.
- Conversely, a state the code cannot reach is an invariant: an `RS_ASSERT` plus a release
  path that keeps the structure consistent, not a status return that leaves it half-updated.
  Use `RS_ASSERT_ALWAYS` only where continuing would corrupt memory.
  Before agreeing a guard is unreachable, find every real caller (the coordinator parses
  without a spec; removing a "dead" guard has reopened a heap overflow).
- The user sees the real cause: admission checks take a `QueryError*`; the failing shard's or
  subquery's error is propagated, not replaced by a generic one.
- Startup failures log at `"warning"`. `"error"` is not a module log level: Redis logs it at
  verbose, which the default loglevel hides.

When reviewing VecSim query-parameter errors, also follow
[/vecsim-error-messages](../vecsim-error-messages/SKILL.md) for message lifetime
and the Search user-data/obfuscation boundary.

#### 2e. Serialization and RDB compatibility

Only applies when changes touch `src/rdb.c` or serialization logic:
- New fields are added behind a version check (`if (version >= X)`).
- The encoding version is bumped when the format changes.
- Deserialization handles both old and new formats.
- No breaking changes to existing serialized data.
- Loaders check `RedisModule_IsIOError` (or the read's result) after each read, free the
  partial object with cleanup that tolerates half-initialized state, and return
  `REDISMODULE_ERR` instead of publishing it.
- Corrupt or clashing values (duplicate spec ID, ID 0 or `UINT64_MAX`) fail the load rather
  than falling back silently.
- The encoding version is not bumped when the layout is unchanged (it breaks downgrade);
  derive caches on load rather than persisting a cache bit.
- Code that exists only for upgrade support says so, so it can be removed later.

#### 2f. Integer safety

- Casts between `size_t`, `int`, `t_docId` (uint64_t), `t_fieldId` (uint16_t) are
  checked for truncation or sign issues.
- Loop counters use appropriate types for the range of iteration.
- Arithmetic that might overflow is guarded, including downstream conversions of a config
  value (seconds → ms → µs) and the boundary adjacent to a fixed one (`UINT64_MAX - 1` passes
  a `!= UINT64_MAX` check and then wraps).

#### 2g. String length handling

- Determine the authoritative length from the interface contract, distinguishing a
  binary-safe byte extent from a C-string length that ends at the first NUL. Preserve and
  propagate that length from the point where the string enters or is created; do not discard
  it and later recover it with `strlen`. Do not change the contract merely to eliminate
  `strlen`; review such a change under **Interface and compatibility changes**.
- If a boundary genuinely provides only a NUL-terminated pointer, call `strlen` once and
  retain the result while the byte sequence remains unchanged. Update the tracked length
  after every operation that can transform, append to, or truncate the string.
- For a string literal whose authoritative length is its full byte extent, use the compile-time
  `sizeof("literal") - 1` instead of `strlen("literal")`. With an embedded NUL, verify that the
  callee expects the full extent: `strlen` stops at the first NUL, whereas
  `sizeof("literal") - 1` covers the entire literal.

#### 2h. Null pointer safety

- Pointers from Redis API calls (`RedisModule_OpenKey`, `RedisModule_CallReplyStringPtr`, etc.)
  are checked for NULL before use.
- Function parameters documented as nullable are checked.
- Struct member access through pointers validates the pointer first.

#### 2i. Style and conventions

- Check formatting, naming and new-file licenses against `AGENTS.md`; apply its threshold for reporting style findings or requested nits.
- No commented-out code left in the diff.
- No `TODO` or `FIXME` comments without a tracking issue reference.

#### 2j. Security impact

Apply `AGENTS.md`'s security scope and concrete-impact requirement to checks 2a–2h. Also check documentation of non-NULL caller preconditions, uninitialized reads (especially storage passed to functions that may not write it), and bounds on user-controlled query/schema/vector/geoshape/RDB input.

#### 2k. Interface and compatibility changes

Treat every accepted input/output boundary as a compatibility contract. This includes
public commands, internal commands, coordinator-to-shard commands, replication/restore
commands, cursor/profile/config subcommands, serialized payloads, RDB
formats, RESP reply shapes, reducer inputs, command registration metadata, and library
behavior that affects accepted input or observable output.

Internal commands count. A command being `_FT.*`, `FT._*`, proxy-filtered,
or not documented for users does not make incompatible changes safe. The exception is
`FT.DEBUG`/`_FT.DEBUG` subcommands and their reply text: they are test primitives, not a
compatibility surface. The coordinator's `_FT.DEBUG`-wrapped search, aggregate, and hybrid
fan-out (`src/coord/dist_aggregate.c`, `src/coord/hybrid/dist_hybrid.c`, `src/module.c`) is not exempt: production reducers read
those replies, so it stays under the coordinator-to-shard rules.

Mixed-version rules apply to surfaces that already existed. A brand-new user-facing command,
option, or policy needs no version gating, even when the coordinator forwards it to shards: an
old shard rejects only the requests that use it, which never worked there. Creating an index
on a cluster whose shards run different versions is not supported (#12108). An argument or
reply element the coordinator adds to requests that do not use the new surface is not exempt:
it stays under the producer rule below (#11823).

Review mixed-version compatibility on every changed interface. New code must stay
compatible with older supported versions in both roles:
- As a consumer, new code must continue to accept input, replies, and persisted data
  produced by older versions.
- As a producer, new code must not send or write a new form to older supported consumers
  unless the change is gated by version/capability negotiation, older consumers are
  known to ignore it, or the upgrade path guarantees they cannot observe it.

Do not assume that making a new field optional in the new parser is enough. If the new
producer sends that field to an older parser that rejects unknown arguments, the change
is still breaking.

Flag as blocking unless the PR has an explicit compatibility story when it:
- Adds a new mandatory argument, token, subcommand field, or serialized field.
- Sends a new optional argument, token, reply element, or serialized field to a consumer
  that may be an older supported version and is not known to ignore unknown fields.
- Makes an optional argument required.
- Removes or renames an accepted command, alias, argument, token, reply field, or
  serialized field.
- Rejects input that was previously accepted.
- Changes argument order, arity, parser strictness, type requirements, defaults, or
  error behavior.
- Changes RESP2/RESP3 reply shape consumed by another component.
- Changes command registration names, aliases, key specs, ACL categories,
  internal/proxy flags, or arity.
- Changes who can execute a command or access an index/keyspace, including ACL
  category changes, key-spec changes, user-context changes in `RedisModule_Call`, or
  newly added permission checks.
- Changes or upgrades a dependency in a way that may alter parsing, normalization,
  tokenization, case-folding, collation/sort order, matching, scoring, or
  serialization behavior. For example, a Unicode library change can affect indexed
  terms, query matching, and results for existing data.
- Changes serialized formats without versioning and old-format readers.

Acceptable compatibility patterns:
- Accept both old and new forms during a transition period.
- Parse new fields optionally and use fallback behavior when absent.
- Gate new syntax by explicit version or capability negotiation.
- Keep legacy aliases while supported callers may still use them.
- Preserve prior internal execution paths when adding ACL checks, or prove the caller
  still runs under the intended user/context.
- Add compatibility tests for changed producer/consumer pairs. Cover new consumers with
  old producer output and new producers against older supported consumers when both
  versions can coexist, or document why one direction cannot happen.
- Add focused before/after corpus tests for dependency changes that affect parsing,
  normalization, tokenization, sorting, matching, or serialization.
- Version serialized data and retain old-version readers.

When an interface is tightened, require automated tests for old and new forms, including
mixed-version producer/consumer interaction when the system can run mixed versions. If
automated mixed-version coverage is impractical, require a documented manual verification
plan with exact versions and commands, or explicitly call out the change as breaking with
its intended release and upgrade impact.

#### 2l. Query execution, timeouts, and hot paths

- A new visibility or validity check covers every result processor that holds rows across a
  lock release or cursor pause: the sorter heap, the max-score normalizer, the hybrid merger,
  the safe loader, and DMDs attached by the optimizer. Decide per stage and say so.
- A loop that can do unbounded work without yielding a row (draining a heap, discarding hidden
  rows, walking a trie range) polls the deadline/stop flag and returns `TIMEDOUT`/`STOPPED`.
  A detected timeout is recorded in the query status so the reply carries the warning; it
  never becomes `OK`.
- Memory stops and timeouts are separate states, not one overloaded flag; the first stop
  wins (once the blocked-client timeout fires, the timeout reply owns the result).
- Request-owned error/warning state is cleared on every cycle end, inline and blocked, or each
  `FT.CURSOR READ` re-emits it.
- Range walks: equal bounds are inclusive only when both flags are; a callback's stop request
  is honoured on every recursion path; the opposite bound still applies on boundary descents.
- A plan predicate that gates an optimization ("has SORTBY") inspects every pipeline segment,
  not only the one before the first `GROUPBY`. Type-based fast paths look through decorators
  (`PROFILE_ITERATOR` hides the iterator type).
- No new per-row work on the query path: a borrow, lock, lookup, or copy per result. Decide
  eligibility once at pipeline construction. Do not allocate full heaps after a memory stop.
- With `ENABLE_UNSTABLE_FEATURES` off nothing observable changes: accepted queries keep their
  results and errors (disabled syntax errors instead of parsing as something else), shared
  hot-path structs do not grow (pin with `_Static_assert`), no INFO fields appear.

#### 2m. Indexing fast paths, GC, and accounting

- A path that skips work (skip reindex, vector-only update, relabel, selective backfill) is
  taken only if every other consumer of the same source is unaffected: other `AS` mappings of
  the path, `LANGUAGE_FIELD`/`SCORE_FIELD`/`PAYLOAD_FIELD`, `INDEXMISSING` postings,
  sortable-vector sizing, pending scans or synonym work, and later fields of the same ALTER.
  Check partial failure of a later field after the decision.
- Behavior that depends on the GC or disk policy uses the index's own policy, not the global
  `GC_POLICY`. Values cached at creation are refreshed on every re-arm path; derived defaults
  do not leak into `CONFIG REWRITE`.
- A new per-index structure (deleted-ID set, pending list) is counted in `memsize`/FT.INFO and
  populated only when a consumer exists under the effective policy (not for NOGC, TEMPORARY,
  or disk GC); otherwise it grows until the index is dropped.
- A command delegating to another handler counts usage once; a candidate rejected after being
  counted moves to the right bucket.
- Fingerprints compared across shards include every behavior-affecting parameter and hash
  equivalent forms equally: order-independent sets sorted, inactive options excluded, legacy
  NULL and explicit defaults normalized, empty and absent equal.

#### 2n. Coordinator and cluster replies

- A missing or erroring shard yields an explicit incomplete result, never an empty success
  (`[]` from the only shard holding an index reads as "no index"). Counts derive from reply
  counts; fan-out waits are bounded.
- Merged values are mathematically right (an average of shard averages is not an average).
- RESP map/array lengths match the elements emitted on every branch, including rare ones;
  wire types that clients normalize (set vs array) are tested with raw RESP.
- A merge change that alters RAM-cluster output is user-visible even when aimed at Flex.

#### 2o. Boundaries and configuration

- Core APIs (`search_disk_api.h`) and their comments expose no disk-backend internals; decisions
  that produce user errors belong in Core; parsers stay mode-agnostic.
- C++ reachable from C that can throw (`std::bad_alloc`) is caught at the C boundary. When C
  newly calls into Rust (suspend/resume/revalidate on iterator trees), check which Rust
  iterators panic on that call: a panic across `extern "C"` aborts Redis.
- New settings are Redis module configs only, with no legacy `FT.CONFIG` name or module-ARGS
  setter without a concrete need; unreleased settings need no alias. Related settings are
  cross-validated at load and documented in `module.conf` (default, range, runtime-settable).

#### 2p. Tests and harnesses

- Request a test for new or changed behavior, as `AGENTS.md` describes. Request one for a path
  beyond the changed behavior only when it is reachable in this PR, existing tests would pass
  with the change reverted, and it can be driven deterministically here. Name the uncovered
  variant: non-default type or backend, a later field in an ALTER, RESP3, the spill past
  inline capacity, the score-mode twin of a lex-mode test.
- A change that registers a command, changes a reply shape, adds a Redis API call, or changes
  a default updates what depends on it: exact-match tests (HELP lists, profile dicts), the C++
  redis mock's API registration (unregistered pointers are NULL and segfault), the Rust
  `redis_mock` stubs, and tests that silently relied on the old default.

#### 2q. PR description

Only applies when reviewing a PR (not files or commits directly):
- Exactly one release notes checkbox is checked (`This PR requires release notes`
  or `This PR does not require release notes`). CI will fail if neither or both
  are checked.
- If the PR has user-facing impact (new commands, changed behavior, bug fixes
  affecting users), it should check "requires release notes."

### 3. Emit the report

Report only actionable, non-duplicate findings.

For each finding include:
- Severity: blocking or suggestion
- File and line/range
- Rule violated
- Why it matters
- Suggested fix

Omit checklist sections with no findings. Do not include "No issues found" for every section.

At the end, provide a short summary:
- Total blocking findings
- Total suggestions
- Whether the change is **ready to merge** or **needs revision**
