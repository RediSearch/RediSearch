---
name: write-flow-tests
description: Guidelines for writing Python flow tests (end-to-end behavioral tests). Use this when writing new Python tests in tests/pytests/, and as the review criteria when reviewing changes to them.
---

# Writing Python Flow Tests

## Framework

Use RLTest in `tests/pytests/`; index creation and assertions follow the sections below.

## Finding where to add tests

- Search related functions/commands/features, extend existing tests where possible, and follow nearby patterns.

## Test function signature

- Accept `env` as a parameter when the test works with the default environment (dialect 2 on CI):
  ```python
  def testMyFeature(env):
  ```
- Only create a custom `Env()` when you need specific settings that differ from the default, such as:
  - `protocol=3` (to access `res['warning']` dicts)
  - `DEFAULT_DIALECT 1` (to test legacy behavior)
  - Other non-default `moduleArgs`
- Always document *why* a custom `Env()` is needed if it's not obvious.

## Cluster considerations

- Add `@skip(cluster=True)` to tests that don't exercise cluster-specific behavior. This avoids redundant test runs.
- If a test does need to run in cluster mode, use `{hash_tag}` key prefixes (e.g., `{doc}:1`) to ensure keys land on the same shard.
- State the reason for a cluster skip when the test would otherwise run unchanged on a cluster.
- When the change touches coordinator or local-vs-cluster dispatch, add a `shardsCount=1` cluster test: a single-shard cluster is a path neither standalone nor 3-shard runs take.
- `_FT.DEBUG` subcommands such as `WORKERS` and `_FT.CONFIG SET` are shard-local: apply them on every shard or skip the cluster. Public `FT.INFO` fans out; `_FT.INFO` does not.
- Do not request disk/Flex backend coverage here: `_SIMULATE_IN_FLEX` only enables validation, and backend tests live in RediSearchEnterprise.

## Index creation

- Use `env.expect('FT.CREATE', ...).ok()` for creating indexes — not `conn.execute_command('FT.CREATE', ...)`.
- Reserve `conn` (`getConnectionByEnv(env)`) for key-write commands like `HSET`, `DEL`, etc.

## Waiting for index

- **Data inserted before `FT.CREATE`**: Background indexing is activated. Call `waitForIndex(env, 'idx')` after `FT.CREATE` to wait for the backfill to complete before querying.
- **Data inserted after `FT.CREATE`**: Each `HSET`/`JSON.SET` is immediately acknowledged by the index — no `waitForIndex` needed.
- Do not call `waitForIndex` right after `FT.CREATE` with no pre-existing data — there is nothing to wait for.

## Assertions

- Compare the full result when deterministic and small:
  ```python
  res = env.cmd('FT.SEARCH', 'idx', '@t:{al*}', 'NOCONTENT')
  env.assertEqual(res, [1, 'doc1'])
  ```
- **Add `message=res`** when the assertion checks only part of the result (e.g., `assertGreaterEqual`), so failures show the actual response:
  ```python
  env.assertGreaterEqual(res[0], 9, message=res)
  ```
- Use `env.expect(...).error().contains('...')` for error-path tests.
- Use `env.assertContains(...)` for checking substrings in responses (e.g., warning messages, explain output).
- Assert *which* documents and values come back, not only how many. Check reducer and score fields of partial replies, not just row IDs. Do not discard the replies of concurrent queries.
- When some documents must be absent from a result, include a sentinel document that proves they were indexed.
- Match the distinguishing error phrase (`'Expected a TAG field'`, not `'TAG'`), and make `message=` show the query that actually ran.

## Determinism

A test must pass, or fail, for the same reason on every machine. Anything host-speed
dependent — a wall-clock `TIMEOUT`, a sleep, a race with background indexing or GC — should
prefer a deterministic hook instead; grep `_FT.DEBUG` in `tests/pytests/` for what exists,
and check the one you pick reaches the code path under test.

- Background work: pause workers (`paused_workers`) or wait for an `ENABLE_ASSERT` sync point, then assert while it is held.
- Timeouts: fire them with `CLIENT UNBLOCK <id> TIMEOUT`, or confirm the client is blocked through `CLIENT LIST`, rather than racing a short wall-clock timeout.
- Approximate vector indexes (HNSW, SVS): do not assert exhaustive results or that a document is its own nearest neighbour; assert properties independent of the graph (a full page, distinct results, no deleted docs).
- Scale fixtures with the shard count when a threshold must be crossed on every shard.

## Covering the change

- Revert the fix and confirm the test fails. Choose data the old code gets wrong, and prove the input reaches the changed branch (`FT.PROFILE`, `FT.EXPLAIN`, a debug counter, or an assertion on the precondition, e.g. that a background job is still pending). Common vacuous setups: data below the threshold under test; `DEL` then `HSET`, which re-creates rather than updates; THREAD GC settings on an index whose GC policy ignores them; a query before `FT.ALTER` that lazily builds the structure the test means to keep absent.
- Cover each variant the diff changes: case-sensitive and case-insensitive; literal and `PARAMS`; every rejecting context (MULTI/EXEC, Lua, `FT.PROFILE`); `FT.ALTER` as well as `FT.CREATE`; the default when the config is left unset; cursor reads after the first; RDB load from the previous version. Run dialect-sensitive assertions over `range(1, set_max_dialect(env) + 1)`.
- Pin output the change alters (`FT.EXPLAIN`, profile text), so a later change cannot silently revert it.
- When the change makes a rejected form succeed or alters a reply shape (including through a dependency bump), grep `tests/pytests/` for `.error()` or exact-reply assertions on that form and update them.
- An expensive test (huge argument lists, long loops) must guard the fix; otherwise drop it.

## Deprecated commands

- Use `conn.execute_command('HSET', ...)`, not deprecated/non-cluster `FT.ADD`.

## Test structure

- Include a docstring explaining what code path or behavior the test exercises.
- Name the test for that behavior (`testQuantileIgnoresNaN`), never for the artifact it belongs
  to (`testQuantileContract`).
- Keep tests focused — one test per code path or behavior.
- Restore global config changes (e.g., `MAXPREFIXEXPANSIONS`) at the end of the test — tests in a file share one server. Use `try/finally` only when a raising call (`env.cmd`, `.error()`) sits between the change and the reset; RLTest `env.assert*` records a failure without raising.
- Set explicitly the module defaults a test depends on (`Env(moduleArgs='DEFAULT_DIALECT 2 MINPREFIX 2')`): a changed default, or an earlier test, otherwise alters it.
- Move setup shared by several tests into a helper (in the file or `common.py`); delete helpers with no caller; batch bulk writes through a non-transactional pipeline.
- Keep docstrings and comments short and about the behavior under test, not how it is dispatched internally.
