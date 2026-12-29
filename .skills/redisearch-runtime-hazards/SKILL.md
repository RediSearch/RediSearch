---
name: redisearch-runtime-hazards
description: Domain facts about how RediSearch runs inside Redis — threads, global config, the disk (Flex) boundary, Redis module API traps, persistence, replication, the coordinator, timeouts, and public surface. Use before changing code on any of these paths and as review criteria for it. Complements code-review §2b–2e, which states the general rules.
---

# RediSearch runtime hazards

Each fact below caused a real review correction. Most are invisible from the file you are
editing, which is why agents keep getting them wrong.

## Threads and global config

1. **Snapshot `RSGlobalConfig` into the request on the main thread; never re-read it during
   parse or execution.** Coordinator parsing can run on a background thread, and `CONFIG SET`
   writes the globals on the main thread. (PRs 10553, 10961, 12354, 12501, 12100, 10877)
2. **In Rust, take config from the caller's snapshot and pass it down.** An FFI entry point
   can run on a worker thread, where even one read of `RSGlobalConfig` races with
   `CONFIG SET`. Snapshot it on the main thread, as rule 1 does, and pass the snapshot
   through FFI. Query evaluation and iterator constructors must not reference
   `RSGlobalConfig`. (PRs 10241, 10376)
3. **A flag written atomically must be read atomically.** Declare it `_Atomic`. Every
   non-relaxed memory order needs a stated pairing. (PRs 10870, 12388)
4. **State shared across threads goes under its lock or through atomics.** Plain fields such as
   `numDocuments` read from the GC thread are data races. (PRs 10204, 10443, 12035, 12199, 12383)
5. **Release Redis-owned objects, such as argv `RedisModuleString`s, only on the main thread.**
   Check `MainThread_Is()` and defer otherwise. (PR 10699)
6. **Never mutate a refcounted shared object in place while readers may hold it.** Replace
   `RSDocumentMetadata` with a copy. (PR 11384)
7. **Order shutdown so producers stop and their callbacks finish before registries are freed.**
   Don't drain work that waits on the main thread, and trace shutdown from every thread,
   including the I/O loop itself. (PRs 10870, 12501)
8. **`IndexSpec_LockRead` is not reentrant.** `IndexSpec_IsLocked` reports ownership for the
   current thread; unlock only what you locked. (PR 12080)
9. **Don't hold a `FieldSpec *` across anything that grows the spec's field array.**
   Re-derive the field by index. (PR 11303)

## Redis module API traps

10. **Valid `RedisModule_Log` levels are `debug`, `verbose`, `notice`, `warning`.** Redis maps
    `"error"` to verbose, so the message is dropped at the default level. (PR 11364)
11. **Never `RedisModule_RetainString` a string given to a keyspace-notification callback.**
    Redis can pass static-refcount objects, such as lazy hash-field-expiry subkeys, and retaining
    one crashes the server. Use `RedisModule_HoldString`. (PR 11230)
12. **Don't pass `RSDummyContext` around or reply through it.** It is bound to no client; use it
    only where clearly safe, such as logging. (PR 11475)
13. **Vector blobs from HASH values may be unaligned.** Never read them through `float*`;
    `memcpy` into an aligned buffer. (PRs 12534, 12352)
14. **Never detect clauses by scanning raw argv.** A `PARAMS` value or alias can equal a keyword;
    use the parser's flags. (PRs 10483, 10509, 9602)

## Disk (Flex)

15. **Keep disk specifics behind `SearchDisk_*` wrappers.** Parser and core query logic stay
    mode-agnostic; don't call `->basic.` directly. (PRs 10118, 10190, 10881, 11823)
16. **Gate disk-only calls at the caller and assert the mode in the callee**, rather than
    silently doing nothing for RAM indexes. (PRs 9874, 12082, 10561, 11874)
17. **Disk indexes always run with WORKERS >= 1, but MULTI/EXEC and Lua still run inline.**
    Removing the inline guard froze a shard. (PRs 10354, 10961)
18. **Keep Enterprise, Cloud and disk-backend internals out of this public repo.** That covers
    docs and comments too. (PRs 10836, 11791, 10190, 10338)

## Persistence, replication, coordinator

19. **RDB loaders reject unknown or inconsistent input by failing the load.** Check
    `encver > LATEST` before handling special versions, and never silently re-id a clash.
    (PRs 10817, 11913)
20. **A replicated write that fails only on the replica must fail-stop or force a resync.**
    Replying with an error and continuing leaves a divergent replica. (PR 11874)
21. **Parser and vector-query code must tolerate a NULL `ctx->sctx->spec`.** The coordinator
    parses KNN clauses without a local spec. (PRs 11303, 11273)
22. **Merge per-shard averages from summed numerators and denominators, not by averaging the
    averages.** (PR 12016)
23. **HLL hashes for COUNT_DISTINCT(ISH) must match the C hash and seed bit for bit.** Shards on
    different versions merge registers. (PRs 11663, 11872)
24. **FT.SUGGET observes tie order**, so keep equal-score siblings in a stable order.
    (PRs 10433, 11821)

## Timeouts and unbounded work

25. **Poll the timeout inside any loop whose length the user controls**, such as wildcard or
    automaton backtracking, or one thresholded read over an unbounded stream. Match the C
    granularity. (PRs 9447, 10192, 10471, 12305)
26. **Keep timeout and out-of-memory stops separate.** `RS_RESULT_STOPPED` is read as a timeout
    by the serializers. (PRs 12388, 12099, 12102, 12383)
27. **Bound every retry or spin-wait**, especially one holding the GIL. (PRs 10080, 10881)

## Public surface

28. **Every config parameter is permanent public surface.** Never add one for tests (use
    `_FT.DEBUG`). Register new ones only as Redis configs with no legacy `FT.CONFIG` alias. Plan
    the migration when renaming or removing one. A changed default is a behavior change.
    (PRs 11230, 11364, 11643, 11918)
29. **Don't change reply shapes as a side effect.** FT.INFO, FT.TAGVALS, INFO fields and
    FT.PROFILE counters keep their keys and meanings; emit new keys only when relevant.
    (PRs 10204, 10561, 11330, 12547, 12080)

## Enforcement

| Rule | Level | Mechanism | Matches when written |
|---|---|---|---|
| 1, 2 | static analysis | CI grep: `RSGlobalConfig` reads only in request constructors (C) and `c_entrypoint/`/`ffi/` (Rust), with an allowlist for existing hits | 21 in non-FFI Rust crates |
| 3, 4 | types + test | `_Atomic` for cross-thread flags; a ThreadSanitizer CI job over pytests with WORKERS>0 and concurrent `CONFIG SET` | — |
| 5 | architecture | One free helper that asserts `MainThread_Is()` or schedules on the main loop | — |
| 8 | types | A lock helper that returns a token which must be passed to unlock | — |
| 9 | types | Store a field-index newtype, not `FieldSpec *`, in long-lived structs | — |
| 10 | static analysis | **Enforced:** `check_review_rules.py` check `log-level` | fixed |
| 11 | static analysis | **Enforced:** check `notification-retain-string` | 0 |
| 12 | static analysis | CI grep: `RSDummyContext` passed as an argument to anything but `RedisModule_Log` | 5 to review |
| 13 | test | UBSan `-fsanitize=alignment` test feeding an offset-by-1 blob per quantization type | — |
| 15 | static analysis | CI grep: `->basic.` / `SearchDisk_GetAPI()` outside `src/search_disk*`; `SearchDisk_Is*` under `src/query_parser/` | — |
| 17, 19, 20, 21, 22, 23, 24 | test | One regression test each, in the shape named in the rule | — |
| 25 | test | A pathological input with an already-expired deadline asserts a timeout, not EOF | — |
| 26 | types | Separate enums for timeout and memory stop, no shared bool | — |
| 28 | static analysis | CI check on diffs: new config with a legacy alias, removed config, or changed `default:` requires a release-notes entry | — |
| 29 | test | Golden-reply pytests for FT.INFO / FT.TAGVALS / INFO on RAM deployments | — |
| 6, 7, 14, 16, 18, 27 | docs | Judgment about call structure or intent | — |
