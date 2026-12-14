# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""The query memory checkpoints, driven by `_FT.DEBUG MEMORY_PRESSURE AT_CALL <n>`, which reports
pressure on the n-th checkpoint call of the process. The fake pressure works on any Redis, so these
tests do not depend on the server exporting the memory API."""

import threading

from common import *
from test_info_modules import (
    COORD_WARN_ERR_SECTION, OOM_ERROR_COORD_METRIC, OOM_WARNING_COORD_METRIC,
    info_modules_to_dict,
)

OOM_QUERY_ERROR = "Not enough memory available to execute the query"
SHARD_OOM_WARNING = "One or more shards failed to execute the query due to insufficient memory"
COORD_OOM_WARNING = "Coordinator failed to execute the query due to insufficient memory"
# FT.SEARCH and FT.AGGREGATE read memory once, after the pipeline is built; the pipeline
# checkpoints count from there.
BUILD_CHECKPOINTS = 1
N_DOCS = 10

SEARCH = ('FT.SEARCH', 'idx', '*', 'NOCONTENT')
AGGREGATE = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n')


def memory_pressure(env, *args):
    return env.cmd(debug_cmd(), 'MEMORY_PRESSURE', *args)


def checkpoint_calls(env):
    return memory_pressure(env, 'STATUS')[5]


def run_at_call(env, n, *query):
    """Runs `query` with the n-th checkpoint call from now reporting pressure."""
    memory_pressure(env, 'AT_CALL', n)
    try:
        return env.cmd(*query)
    finally:
        memory_pressure(env, 'RESET')


def expect_oom_error_at_call(env, n, *query):
    memory_pressure(env, 'AT_CALL', n)
    try:
        env.expect(*query).error().contains(OOM_QUERY_ERROR)
    finally:
        memory_pressure(env, 'RESET')


class oom_policy:
    """Sets ON_OOM on every shard for a block and restores RETURN after it."""
    def __init__(self, env, policy):
        self.env, self.policy = env, policy

    def __enter__(self):
        allShards_change_oom_policy(self.env, self.policy)

    def __exit__(self, *exc):
        allShards_change_oom_policy(self.env, 'return')


def worker_counts(env):
    """Yields 0 and 2 after setting WORKERS to each, and restores 0 afterwards."""
    try:
        for workers in (0, 2):
            set_workers(env, workers)
            yield workers
    finally:
        set_workers(env, 0)


def create_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'doc{i}', 'n', i, 't', f'hello{i}')


def coord_oom_counters(env):
    section = info_modules_to_dict(env)[COORD_WARN_ERR_SECTION]
    return int(section[OOM_ERROR_COORD_METRIC]), int(section[OOM_WARNING_COORD_METRIC])


def expect_empty_with_oom_warning(env, res):
    env.assertEqual(res['results'], [], message=res)
    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)


@skip(cluster=True)
@env_spec(protocol=3)
def test_build_checkpoints_stop_before_execution(env):
    """The build reads memory once, after the pipeline is built: under pressure ON_OOM RETURN
    replies an empty result with the OOM warning and ON_OOM FAIL the OOM error, before any row is
    read, with and without workers. The first call past the build is a runtime checkpoint (the
    reply loop's, before the second row), so it truncates instead."""
    create_index(env)
    for workers in worker_counts(env):
        for at_call in range(1, BUILD_CHECKPOINTS + 1):
            for query in (SEARCH, AGGREGATE):
                expect_empty_with_oom_warning(env, run_at_call(env, at_call, *query))
                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, at_call, *query)
                with oom_policy(env, 'ignore'):
                    env.assertEqual(len(run_at_call(env, at_call, *query)['results']), N_DOCS)

        res = run_at_call(env, BUILD_CHECKPOINTS + 1, *AGGREGATE)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        env.assertEqual(len(res['results']), 1, message=res)


@skip(cluster=True)
@env_spec(protocol=2)
def test_build_checkpoint_stop_in_resp2(env):
    """RESP2 has no warning channel: a query stopped at build replies an empty result."""
    create_index(env)
    env.assertEqual(run_at_call(env, 1, *SEARCH), [0])
    env.assertEqual(run_at_call(env, 1, *AGGREGATE), [0])


@skip(cluster=True)
@env_spec(protocol=3)
def test_build_checkpoint_stop_bumps_the_oom_counters(env):
    """A query stopped for OOM at build counts like the entry guard's OOM: ON_OOM RETURN bumps the
    OOM warning counter and ON_OOM FAIL the OOM error counter, each once."""
    create_index(env)
    errors, warnings = coord_oom_counters(env)
    expect_empty_with_oom_warning(env, run_at_call(env, 1, *AGGREGATE))
    env.assertEqual(coord_oom_counters(env), (errors, warnings + 1))

    with oom_policy(env, 'fail'):
        expect_oom_error_at_call(env, 1, *AGGREGATE)
    env.assertEqual(coord_oom_counters(env), (errors + 1, warnings + 1))


@skip(cluster=True)
@env_spec(protocol=3)
def test_build_checkpoint_stop_is_not_a_timeout(env):
    """Under ON_TIMEOUT FAIL a build-time OOM stop still follows ON_OOM, inline (WORKERS 0, clock
    deadline) and in the background (blocked-client timeout)."""
    create_index(env)
    env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', 'FAIL').ok()
    try:
        for workers in worker_counts(env):
            for at_call in range(1, BUILD_CHECKPOINTS + 1):
                expect_empty_with_oom_warning(env, run_at_call(env, at_call, *AGGREGATE))
    finally:
        env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', 'RETURN').ok()


@skip(cluster=True)
def test_build_checkpoint_stop_ends_the_cursor(env):
    """A cursor stopped at build returns no rows and is not left open; under ON_OOM FAIL the
    query fails and no cursor is created."""
    create_index(env)
    res, cursor = run_at_call(env, 1, *AGGREGATE, 'WITHCURSOR', 'COUNT', 2)
    env.assertEqual(res, [0])
    env.assertEqual(cursor, 0)
    with oom_policy(env, 'fail'):
        expect_oom_error_at_call(env, 1, *AGGREGATE, 'WITHCURSOR', 'COUNT', 2)
    env.assertEqual(to_dict(to_dict(env.cmd('FT.INFO', 'idx'))['cursor_stats'])['index_total'], 0)


TANH = ('SCORER', 'BM25STD.TANH', 'BM25STD_TANH_FACTOR', 4)


def run_parked_at_safe_loader(env, query, at_call, ratio_while_parked=None,
                              sync_point='BeforeSafeLoaderGILLock'):
    """Runs `query` with workers so that a safe loader buffers rows, with the `at_call`-th checkpoint
    call reporting pressure while it buffers. Once the loader has buffered, and before it loads the
    rows, memory is forced to `ratio_while_parked` (still under pressure) when given. `sync_point`
    moves the park, e.g. to 'BeforeSafeLoaderExitGIL', after the load."""
    env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
    env.cmd(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point)
    memory_pressure(env, 'AT_CALL', at_call)
    result = []

    def run(conn):
        try:
            result.append(conn.execute_command(*query))
        except Exception as e:
            result.append(e)

    thread = threading.Thread(target=run, args=(env.getConnection(),), daemon=True)
    thread.start()
    try:
        wait_for_condition(
            lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
            'Timeout waiting for the safe loader')
        if ratio_while_parked is not None:
            memory_pressure(env, 'RATIO', ratio_while_parked)
        env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point)
        thread.join(timeout=30)
    finally:
        memory_pressure(env, 'RESET')
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
    env.assertFalse(thread.is_alive())
    env.assertFalse(isinstance(result[0], Exception), message=result)
    return result[0]


@skip(cluster=True)
@env_spec(protocol=3)
def test_per_query_tanh_factor_keeps_the_oom_policy(env):
    """A query's BM25STD_TANH_FACTOR is a request setting like ON_OOM, and setting it must not
    change the policy: under ON_OOM FAIL the stop is still the OOM error, not a cut reply."""
    create_index(env)
    scored_aggregate = ('FT.AGGREGATE', 'idx', '*', 'ADDSCORES', *TANH, 'LOAD', 1, '@n')
    with oom_policy(env, 'fail'):
        for at_call in (1, BUILD_CHECKPOINTS + 1):
            expect_oom_error_at_call(env, at_call, *SEARCH, *TANH)
            expect_oom_error_at_call(env, at_call, *scored_aggregate)
    res = run_at_call(env, BUILD_CHECKPOINTS + 1, *SEARCH, *TANH)
    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)


@skip(cluster=False)
@env_spec(protocol=3)
def test_per_query_tanh_factor_keeps_the_oom_policy_on_the_coordinator(env):
    """The coordinator parses the factor too: under ON_OOM FAIL a shard stop with the factor set
    still fails the query with the OOM error. Only the shards without the coordinator are armed,
    since the coordinator reads memory in the same process."""
    create_index(env)
    remote_shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    with oom_policy(env, 'fail'):
        for query in ((*SEARCH, *TANH), ('FT.AGGREGATE', 'idx', '*', 'ADDSCORES', *TANH, 'LOAD', 1, '@n')):
            for conn in remote_shards:
                conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)
            try:
                env.expect(*query).error().contains(OOM_QUERY_ERROR)
            finally:
                run_command_on_all_shards(env, debug_cmd(), 'MEMORY_PRESSURE', 'RESET')


@skip(cluster=True)
@env_spec(protocol=3)
def test_safe_loader_stops_loading_while_memory_stays_over_after_a_stop(env):
    """A stop requested while the safe loader buffers must not let it load
    every buffered row regardless of memory: while memory is still over the limit the load ends,
    and ON_OOM RETURN replies the rows loaded so far (none here) with the OOM warning. When memory
    has recovered the buffered rows are still loaded and replied. Rows an upstream stage holds past
    the stop are cut the same way (see the sustained pressure tests below). Needs a sync point, so
    an assert build."""
    skipIfNoEnableAssert(env)
    create_index(env)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t')
    set_workers(env, 2)
    try:
        at_call = BUILD_CHECKPOINTS + 3
        res = run_parked_at_safe_loader(env, query, at_call)
        env.assertEqual(sorted(r['extra_attributes']['t'] for r in res['results']),
                        sorted(f'hello{i}' for i in range(at_call - BUILD_CHECKPOINTS)), message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)

        res = run_parked_at_safe_loader(env, query, at_call, ratio_while_parked=1)
        env.assertEqual(res['results'], [], message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
def test_explain_does_not_read_memory(env):
    """FT.EXPLAIN builds a plan it never runs, so pressure neither fails it nor counts as a
    checkpoint call."""
    create_index(env)
    with oom_policy(env, 'fail'):
        memory_pressure(env, 'AT_CALL', 1)
        try:
            env.assertContains('NUMERIC', env.cmd('FT.EXPLAIN', 'idx', '@n:[1 2]'))
            env.assertEqual(checkpoint_calls(env), 0)
        finally:
            memory_pressure(env, 'RESET')


def create_hybrid_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'doc{i}', 't', f'hello{i}',
                             'v', np.array([i, 0]).astype(np.float32).tobytes())


HYBRID = ('FT.HYBRID', 'idx', 'SEARCH', '*', 'VSIM', '@v', '$blob',
          'PARAMS', 2, 'blob', np.array([0, 0]).astype(np.float32).tobytes())


def hybrid_result_count(res):
    return len(res[res.index('results') + 1])


@skip(cluster=True)
def test_hybrid_build_checkpoint_fails_before_execution(env):
    """Under ON_OOM FAIL, FT.HYBRID reads memory after building each subquery, and pressure at
    either fails the query with the OOM error before it runs. Under ON_OOM RETURN a stop there
    replies the OOM warning instead."""
    create_hybrid_index(env)
    full = hybrid_result_count(env.cmd(*HYBRID))
    env.assertGreater(full, 0)
    with oom_policy(env, 'fail'):
        for workers in worker_counts(env):
            # Calls from 3 on are runtime checkpoints, which fail it the same way.
            for at_call in (1, 2, 3):
                expect_oom_error_at_call(env, at_call, *HYBRID)
    # Under ON_OOM RETURN a subquery stopped at build reads nothing and the query replies the
    # OOM warning.
    res = run_at_call(env, 1, *HYBRID)
    env.assertEqual(res[res.index('warnings') + 1], [COORD_OOM_WARNING], message=res)


def hybrid_field(res, key):
    return res[res.index(key) + 1]


def hybrid_calls(env, *query):
    """The checkpoint calls of one run of `query`."""
    memory_pressure(env, 'AT_CALL', 1 << 40)
    try:
        env.cmd(*query)
        return checkpoint_calls(env)
    finally:
        memory_pressure(env, 'RESET')


def expect_consistent_hybrid_cut(env, res, full, message):
    """A cut reply carries an OOM warning (a shard's, in a cluster, or the coordinator's); one with
    no rows counts none."""
    rows = hybrid_result_count(res)
    if rows < full:
        warnings = hybrid_field(res, 'warnings')
        env.assertTrue(warnings and set(warnings) <= {COORD_OOM_WARNING, SHARD_OOM_WARNING},
                       message=message)
    if rows == 0:
        env.assertEqual(hybrid_field(res, 'total_results'), 0, message=message)


def scan_hybrid_stops(env, query, workers):
    """Replies of `query` with each checkpoint call of a run in turn reporting pressure. With
    workers the call order differs between runs, so the scan only checks what holds at every call."""
    full = hybrid_result_count(env.cmd(*query))
    set_workers(env, workers)
    try:
        replies = [run_at_call(env, at_call, *query)
                   for at_call in range(1, hybrid_calls(env, *query) + 1)]
        for at_call, res in enumerate(replies, 1):
            expect_consistent_hybrid_cut(env, res, full, (workers, at_call, res))
        with oom_policy(env, 'fail'):
            for at_call in range(1, len(replies) + 1):
                expect_oom_error_at_call(env, at_call, *query)
    finally:
        set_workers(env, 0)
    return replies


@skip(cluster=True)
def test_hybrid_merger_reads_memory_per_merged_row(env):
    """The merger holds one entry per document of both subqueries before it yields a row, so it
    reads memory per row it merges: a stop at one of those calls ends the merge, and ON_OOM RETURN
    replies no rows, a total of 0 and the OOM warning (part of the window fused is not a prefix of
    the result), ON_OOM FAIL the OOM error. Without workers the calls of a query come in the same
    order every time, so exactly the calls of the two subqueries' merged rows stop the merge."""
    create_hybrid_index(env)
    replies = scan_hybrid_stops(env, HYBRID, workers=0)
    empty = [at_call for at_call, res in enumerate(replies, 1) if hybrid_result_count(res) == 0]
    env.assertEqual(len(empty), 2 * N_DOCS, message=empty)

    errors, warnings = coord_oom_counters(env)
    run_at_call(env, empty[0], *HYBRID)
    env.assertEqual(coord_oom_counters(env), (errors, warnings + 1))
    with oom_policy(env, 'fail'):
        expect_oom_error_at_call(env, empty[0], *HYBRID)
    env.assertEqual(coord_oom_counters(env), (errors + 1, warnings + 1))


@skip(cluster=True)
def test_hybrid_merger_stop_with_workers(env):
    """With workers the subqueries deplete on threads and the merger reads their rows once they are
    done. A stop at any call keeps the reply rules, and the calls that land in the merger reply no
    rows."""
    create_hybrid_index(env)
    replies = scan_hybrid_stops(env, HYBRID, workers=2)
    env.assertTrue(any(hybrid_result_count(res) == 0 for res in replies), message=replies)


@skip(cluster=True)
def test_hybrid_merger_stop_in_profile(env):
    """FT.PROFILE of an FT.HYBRID whose merge ends on a stop still replies: ON_OOM RETURN with the
    profile, ON_OOM FAIL with the OOM error."""
    create_hybrid_index(env)
    profile = ('FT.PROFILE', 'idx', 'HYBRID', 'QUERY') + HYBRID[2:]
    calls = hybrid_calls(env, *profile)
    for at_call in range(1, calls + 1):
        env.assertTrue(run_at_call(env, at_call, *profile), message=at_call)
    with oom_policy(env, 'fail'):
        for at_call in range(1, calls + 1):
            expect_oom_error_at_call(env, at_call, *profile)


@skip(cluster=False)
def test_hybrid_coordinator_merger_stop(env):
    """The coordinator merges the shards' streams with the same merger: the calls of its process
    keep the reply rules under both policies, and some of them stop the merge before any row."""
    create_hybrid_index(env)
    replies = scan_hybrid_stops(env, HYBRID, workers=0)
    env.assertTrue(any(hybrid_result_count(res) == 0 for res in replies), message=replies)


@skip(cluster=False)
@env_spec(protocol=3)
def test_build_checkpoint_stop_on_shards_reaches_the_coordinator(env):
    """Shards stopped at build answer like shards stopped later in the pipeline: the coordinator
    turns their OOM warning or error into its own ON_OOM outcome. Only the shards without the
    coordinator are armed, since the coordinator reads memory in the same process."""
    create_index(env)
    remote_shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]

    def arm():
        for conn in remote_shards:
            conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)

    def at_first_shard_call(*query):
        arm()
        try:
            return env.cmd(*query)
        finally:
            run_command_on_all_shards(env, debug_cmd(), 'MEMORY_PRESSURE', 'RESET')

    local_docs = env.getConnection(1).execute_command('KEYS', 'doc*')
    res = at_first_shard_call(*AGGREGATE)
    env.assertEqual(len(res['results']), len(local_docs), message=res)
    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    # The FT.SEARCH coordinator replies the shards' wording, with the unstopped shard's rows.
    res = at_first_shard_call(*SEARCH)
    env.assertEqual(sorted(r['id'] for r in res['results']), sorted(local_docs), message=res)
    env.assertEqual(res['warning'], [SHARD_OOM_WARNING], message=res)

    with oom_policy(env, 'fail'):
        for query in (AGGREGATE, SEARCH):
            arm()
            try:
                env.expect(*query).error().contains(OOM_QUERY_ERROR)
            finally:
                run_command_on_all_shards(env, debug_cmd(), 'MEMORY_PRESSURE', 'RESET')

    res = env.cmd(*AGGREGATE)
    env.assertEqual(len(res['results']), N_DOCS, message=res)


def ids(res):
    return [r['id'] for r in res['results']]


def first_rows_desc(k):
    """The rows a stopped query holds when it stopped after reading k rows, in doc id order,
    sorted by n descending."""
    return [f'doc{i}' for i in reversed(range(k))]


TIMEOUT_POLICIES = ('RETURN', 'FAIL', 'RETURN-STRICT')


def timeout_policies(env):
    """Yields each ON_TIMEOUT policy after setting it, and restores RETURN afterwards."""
    try:
        for policy in TIMEOUT_POLICIES:
            env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', policy).ok()
            yield policy
    finally:
        env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', 'RETURN').ok()


SORTED_SEARCH = ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'n', 'DESC', 'LIMIT', 0, N_DOCS)
SORTED_AGGREGATE = ('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'DESC', 'MAX', N_DOCS)


@skip(cluster=True)
@env_spec(protocol=3)
def test_sorter_stop_yields_its_sorted_prefix(env):
    """A sorter stopped while filling its heap replies the rows it holds, sorted, with the OOM
    warning, under every timeout policy (the timeout policy decides only what a timeout keeps),
    with and without workers. ON_OOM FAIL replies the OOM error."""
    create_index(env)
    k = 4
    for policy in timeout_policies(env):
        for workers in worker_counts(env):
            res = run_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_SEARCH)
            env.assertEqual(ids(res), first_rows_desc(k), message=(policy, workers, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, workers, res))

            res = run_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_AGGREGATE)
            env.assertEqual([r['extra_attributes']['n'] for r in res['results']],
                            [str(i) for i in reversed(range(k))], message=(policy, workers, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, workers, res))

            with oom_policy(env, 'fail'):
                expect_oom_error_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_SEARCH)
                expect_oom_error_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_AGGREGATE)
            with oom_policy(env, 'ignore'):
                res = run_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_SEARCH)
                env.assertEqual(ids(res), first_rows_desc(N_DOCS), message=(policy, workers, res))


@skip(cluster=True)
@env_spec(protocol=2)
def test_sorter_stop_in_resp2(env):
    """RESP2 replies the sorted prefix without a warning."""
    create_index(env)
    k = 4
    res = run_at_call(env, BUILD_CHECKPOINTS + k, *SORTED_SEARCH)
    env.assertEqual(res, [k] + first_rows_desc(k), message=res)


@skip(cluster=True)
@env_spec(protocol=3)
def test_stop_past_the_offset_warns(env):
    """A stopped sorter or normalizer may hold enough rows past OFFSET to fill LIMIT, so the pager
    ends the reply before the stop is read; the reply still carries the OOM warning."""
    create_index(env)
    env.expect('FT.CREATE', 'bodies', 'SCHEMA', 'body', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'body{i}', 'body', ' '.join(['hello'] * (i + 1)))
    k = 4
    queries = (('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'n', 'DESC', 'LIMIT', 2, 2),
               ('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'DESC', 'LIMIT', 2, 2),
               ('FT.SEARCH', 'bodies', 'hello', 'SCORER', 'BM25STD.NORM', 'NOCONTENT',
                'LIMIT', 2, 1))
    for policy in timeout_policies(env):
        for workers in worker_counts(env):
            for query in queries:
                res = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
                env.assertEqual(len(res['results']), query[-1],
                                message=(policy, workers, query, res))
                env.assertEqual(res['warning'], [COORD_OOM_WARNING],
                                message=(policy, workers, query, res))
                res = env.cmd(*query)
                env.assertEqual(res['warning'], [], message=(policy, workers, query, res))


@skip(cluster=True)
@env_spec(protocol=3)
def test_normalizer_stop_normalizes_by_the_partial_max(env):
    """BM25STD.NORM pools every match to find the max score. Stopped while pooling, it replies the
    pooled rows normalized by the max among them, under every timeout policy."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'doc{i}', 'body', ' '.join(['hello'] * (i + 1) + ['x'] * 5))
    query = ('FT.SEARCH', 'idx', 'hello', 'SCORER', 'BM25STD.NORM', 'WITHSCORES', 'NOCONTENT',
             'LIMIT', 0, N_DOCS)
    k = 4
    for policy in timeout_policies(env):
        for workers in worker_counts(env):
            res = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
            env.assertEqual(sorted(ids(res)), [f'doc{i}' for i in range(k)],
                            message=(policy, workers, res))
            env.assertEqual(res['results'][0]['score'], 1.0, message=(policy, workers, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, workers, res))

            with oom_policy(env, 'fail'):
                expect_oom_error_at_call(env, BUILD_CHECKPOINTS + k, *query)
            with oom_policy(env, 'ignore'):
                res = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
                env.assertEqual(len(res['results']), N_DOCS, message=(policy, workers, res))


GROUPBY_QUERIES = (
    ('FT.AGGREGATE', 'idx', '*', 'GROUPBY', 1, '@n', 'REDUCE', 'COUNT', 0, 'AS', 'c'),
    ('FT.AGGREGATE', 'idx', '*', 'GROUPBY', 0,
     'REDUCE', 'TOLIST', 1, '@n', 'AS', 'list',
     'REDUCE', 'COUNT_DISTINCT', 1, '@n', 'AS', 'distinct',
     'REDUCE', 'QUANTILE', 2, '@n', 0.5, 'AS', 'median',
     'REDUCE', 'COLLECT', 3, 'FIELDS', 1, '@n', 'AS', 'rows'),
)


@skip(cluster=True)
@env_spec(protocol=3)
def test_grouper_stop_yields_no_partial_groups(env):
    """A GROUPBY stopped while accumulating replies no groups: ON_OOM RETURN an empty result with
    the OOM warning, ON_OOM FAIL the OOM error, under every timeout policy. It counts rows, not
    groups, so a stop also lands while rows only grow existing groups."""
    create_index(env)
    # The grouper's checkpoint runs once per READ_INTERVAL rows: its 2nd call, at row 4, stops it.
    rows_per_check, k = 2, 2

    def at_call(n):
        memory_pressure(env, 'READ_INTERVAL', rows_per_check)
        return n

    for policy in timeout_policies(env):
        for workers in worker_counts(env):
            for query in GROUPBY_QUERIES:
                full = env.cmd(*query)
                env.assertGreater(len(full['results']), 0)
                res = run_at_call(env, at_call(BUILD_CHECKPOINTS + k), *query)
                expect_empty_with_oom_warning(env, res)
                env.assertEqual(res['total_results'], 0, message=(policy, workers, query, res))
                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, at_call(BUILD_CHECKPOINTS + k), *query)
                with oom_policy(env, 'ignore'):
                    env.assertEqual(
                        run_at_call(env, at_call(BUILD_CHECKPOINTS + k), *query)['results'],
                        full['results'], message=(policy, workers, query))


@skip(cluster=True)
def test_grouper_stop_ends_the_cursor(env):
    """A cursor whose GROUPBY is stopped while accumulating replies no groups and is not left
    open; under ON_OOM FAIL the query fails and no cursor is created."""
    create_index(env)
    query = (*GROUPBY_QUERIES[0], 'WITHCURSOR', 'COUNT', 2)
    # The grouper's checkpoint runs once per READ_INTERVAL rows: its 2nd call, at row 4, stops it.
    rows_per_check, k = 2, 2
    for workers in worker_counts(env):
        memory_pressure(env, 'READ_INTERVAL', rows_per_check)
        res, cursor = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
        env.assertEqual(res, [0], message=workers)
        env.assertEqual(cursor, 0, message=workers)
        with oom_policy(env, 'fail'):
            memory_pressure(env, 'READ_INTERVAL', rows_per_check)
            expect_oom_error_at_call(env, BUILD_CHECKPOINTS + k, *query)
        env.assertEqual(to_dict(to_dict(env.cmd('FT.INFO', 'idx'))['cursor_stats'])['index_total'],
                        0, message=workers)


@skip(cluster=True)
def test_grouper_stop_inside_one_rows_groups(env):
    """One row with an array value opens a group per element before the per-row check runs; the
    grouper also reads memory as that row opens groups, and replies none of them."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    parts = 50
    env.cmd('HSET', 'doc', 't', ','.join(f'p{i}' for i in range(parts)))
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'APPLY', 'split(@t, ",")', 'AS', 'p',
             'GROUPBY', 1, '@p', 'REDUCE', 'COUNT', 0, 'AS', 'c')
    env.assertEqual(env.cmd(*query)[0], parts)
    # Calls past the build checkpoint land inside the row's expansion: the grouper's per-row check
    # follows it, and at most one other checkpoint runs per row upstream.
    at_call = BUILD_CHECKPOINTS + 3
    for workers in worker_counts(env):
        env.assertEqual(run_at_call(env, at_call, *query), [0], message=workers)
        with oom_policy(env, 'fail'):
            expect_oom_error_at_call(env, at_call, *query)


@skip(cluster=True)
def test_grouper_stop_inside_one_rows_existing_groups(env):
    """A later multi-valued row adds to the groups earlier rows opened, which grows reducer state
    as much as opening them; the grouper reads memory there too."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    parts = 50
    for doc in ('a', 'b'):
        env.cmd('HSET', doc, 't', ','.join(f'p{i}' for i in range(parts)))
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'APPLY', 'split(@t, ",")', 'AS', 'p',
             'GROUPBY', 1, '@p', 'REDUCE', 'COUNT', 0, 'AS', 'c')
    env.assertEqual(env.cmd(*query)[0], parts)
    # Past the first row's groups, whatever few calls other checkpoints add per row.
    at_call = BUILD_CHECKPOINTS + parts + 10
    for workers in worker_counts(env):
        env.assertEqual(run_at_call(env, at_call, *query), [0], message=workers)
        with oom_policy(env, 'fail'):
            expect_oom_error_at_call(env, at_call, *query)


@skip(cluster=False)
@env_spec(protocol=3)
def test_shard_grouper_stop_leaves_the_other_shards_groups(env):
    """In a cluster each shard groups its own rows. A shard stopped while grouping replies none
    and warns; as for a shard timeout, the coordinator merges the other shards' groups, so the
    aggregates miss the stopped shard's rows, and replies its OOM warning."""
    create_index(env)
    conn = getConnectionByEnv(env)
    total = 60
    for i in range(N_DOCS, total):
        conn.execute_command('HSET', f'doc{i}', 'n', i % 3, 't', f'hello{i}')
    query = ('FT.AGGREGATE', 'idx', '*', 'GROUPBY', 0, 'REDUCE', 'COUNT', 0, 'AS', 'c')
    # Shard 2's process hosts no coordinator pipeline, so its calls are its own pipeline's.
    shard = env.getConnection(2)
    # One grouper checkpoint per row, so the shard's few rows reach it.
    shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', 1)
    shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', BUILD_CHECKPOINTS + 1)
    try:
        res = env.cmd(*query)
    finally:
        shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    env.assertLess(int(res['results'][0]['extra_attributes']['c']), total, message=res)


@skip(cluster=True)
@env_spec(protocol=3)
def test_sorter_stop_over_cursor_reads(env):
    """A sorted prefix longer than a cursor read is read to its end, and the read that ends it
    carries the OOM warning and closes the cursor. It holds under every ON_TIMEOUT policy and worker count."""
    for _ in timeout_policies(env):
        for _ in worker_counts(env):
            env.flush()
            create_index(env)
            k = 4
            memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + k)
            try:
                res, cursor = env.cmd(*SORTED_AGGREGATE, 'WITHCURSOR', 'COUNT', 3)
            finally:
                memory_pressure(env, 'RESET')
            rows = [r['extra_attributes']['n'] for r in res['results']]
            env.assertEqual(res['warning'], [], message=res)
            env.assertNotEqual(cursor, 0)
            res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
            rows += [r['extra_attributes']['n'] for r in res['results']]
            env.assertEqual(rows, [str(i) for i in reversed(range(k))])
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
            env.assertEqual(cursor, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_normalizer_stop_over_cursor_reads(env):
    """A normalizer stopped while pooling yields its pooled rows across cursor reads, normalized by
    the max among them; the read that ends them carries the OOM warning and closes the cursor. It holds under every ON_TIMEOUT policy and worker count."""
    for _ in timeout_policies(env):
        for _ in worker_counts(env):
            env.flush()
            env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT').ok()
            conn = getConnectionByEnv(env)
            for i in range(N_DOCS):
                conn.execute_command('HSET', f'doc{i}', 'body', ' '.join(['hello'] * (i + 1) + ['x'] * 5))
            query = ('FT.AGGREGATE', 'idx', 'hello', 'SCORER', 'BM25STD.NORM', 'ADDSCORES',
                     'LOAD', 1, '@__key')
            k = 4
            memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + k)
            try:
                res, cursor = env.cmd(*query, 'WITHCURSOR', 'COUNT', 3)
            finally:
                memory_pressure(env, 'RESET')
            rows = res['results']
            env.assertEqual(len(rows), 3, message=res)
            env.assertEqual(res['warning'], [], message=res)
            env.assertNotEqual(cursor, 0)
            res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
            rows += res['results']
            env.assertEqual(sorted(r['extra_attributes']['__key'] for r in rows),
                            [f'doc{i}' for i in range(k)], message=rows)
            env.assertEqual(max(float(r['extra_attributes']['__score']) for r in rows), 1.0, message=rows)
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
            env.assertEqual(cursor, 0)


@skip(cluster=False)
@env_spec(protocol=3)
def test_shard_sorter_stop_reaches_the_coordinator(env):
    """Shards stopped while sorting reply their sorted prefix with the OOM warning; the FT.SEARCH
    coordinator merges the prefixes and passes the warning on, or fails under ON_OOM FAIL. Only
    the shards without the coordinator are armed, since pressure is counted per process."""
    create_index(env)
    shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]

    def arm(*args):
        for shard in shards:
            shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', *args)

    arm('AT_CALL', BUILD_CHECKPOINTS + 1)
    try:
        res = env.cmd(*SORTED_SEARCH)
    finally:
        arm('RESET')
    env.assertLess(len(res['results']), N_DOCS, message=res)
    env.assertEqual(res['warning'], [SHARD_OOM_WARNING], message=res)

    with oom_policy(env, 'fail'):
        arm('AT_CALL', BUILD_CHECKPOINTS + 1)
        try:
            env.expect(*SORTED_SEARCH).error().contains(OOM_QUERY_ERROR)
        finally:
            arm('RESET')


LOADED_AGGREGATE = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t')
LOADED_SEARCH = ('FT.SEARCH', 'idx', '*', 'RETURN', 1, 't', 'LIMIT', 0, N_DOCS)


def loaded_values(res):
    return sorted(r['extra_attributes']['t'] for r in res['results'])


def hellos(rows):
    return sorted(f'hello{i}' for i in rows)


@skip(cluster=True)
@env_spec(protocol=3)
def test_safe_loader_stop_yields_the_loaded_prefix(env):
    """With workers, loads go through the safe loader, which buffers rows and then loads them all
    under the GIL. Stopped while buffering it loads and replies what it buffered; stopped while
    loading it replies the rows it loaded. Both with the OOM warning, under every timeout policy;
    ON_OOM FAIL replies the OOM error. These stops are placed with AT_CALL, so memory itself has
    recovered and the loaded rows are the whole buffer; under sustained pressure the load ends at
    the first row (see test_safe_loader_stops_loading_while_memory_stays_over_after_a_stop)."""
    create_index(env)
    set_workers(env, 2)
    try:
        for policy in timeout_policies(env):
            # The buffer checkpoint runs per buffered row, the load checkpoint per loaded row:
            # the 4th call stops the buffer at 4 rows, call N_DOCS + 3 the load after 2.
            for at_call, rows in ((4, range(4)), (N_DOCS + 3, range(2))):
                res = run_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_AGGREGATE)
                env.assertEqual(loaded_values(res), hellos(rows), message=(policy, at_call, res))
                env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, res))
                # Rows the stop left unloaded still matched: the total counts the rows read.
                env.assertEqual(res['total_results'], len(rows) if at_call == 4 else N_DOCS,
                                message=(policy, at_call, res))

                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_AGGREGATE)
                with oom_policy(env, 'ignore'):
                    res = run_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_AGGREGATE)
                    env.assertEqual(loaded_values(res), hellos(range(N_DOCS)),
                                    message=(policy, at_call, res))

            # FT.SEARCH sorts by score before loading, and the sorter checkpoints each row first,
            # so the loader's calls start N_DOCS later than in the aggregate above. A stop while
            # buffering ends only the row source: the sorter upstream already holds every row, so
            # the safe loader still buffers and loads the whole sorted list, with the warning. Only
            # a stop while loading cuts the reply.
            for at_call, rows in ((N_DOCS + 4, range(N_DOCS)), (2 * N_DOCS + 3, range(2))):
                res = run_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_SEARCH)
                env.assertEqual(loaded_values(res), hellos(rows), message=(policy, at_call, res))
                env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, at_call, res))

                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_SEARCH)
                with oom_policy(env, 'ignore'):
                    res = run_at_call(env, BUILD_CHECKPOINTS + at_call, *LOADED_SEARCH)
                    env.assertEqual(loaded_values(res), hellos(range(N_DOCS)),
                                    message=(policy, at_call, res))
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_safe_loader_stop_on_the_last_row_of_the_limit_warns(env):
    """A stop found on the row that fills LIMIT leaves no row to read after the buffer, so the reply
    ends on its limit; it still carries the OOM warning."""
    create_index(env)
    set_workers(env, 2)
    try:
        for policy in timeout_policies(env):
            res = run_at_call(env, BUILD_CHECKPOINTS + 4, *LOADED_AGGREGATE, 'LIMIT', 0, 4)
            env.assertEqual(loaded_values(res), hellos(range(4)), message=(policy, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, res))
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_safe_loader_stop_on_the_last_buffered_row_ends_the_cursor(env):
    """A stop found on the row that fills a cursor read's buffer is not lost: that read replies its
    rows, and the next one ends the cursor with the OOM warning."""
    create_index(env)
    set_workers(env, 2)
    try:
        memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + 4)
        try:
            res, cursor = env.cmd(*LOADED_AGGREGATE, 'WITHCURSOR', 'COUNT', 4)
        finally:
            memory_pressure(env, 'RESET')
        env.assertEqual(loaded_values(res), hellos(range(4)), message=res)
        env.assertEqual(res['warning'], [], message=res)
        env.assertNotEqual(cursor, 0)
        res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
        env.assertEqual(res['results'], [], message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        env.assertEqual(cursor, 0)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_withcount_depleter_stop_keeps_the_depleted_rows(env):
    """FT.AGGREGATE WITHCOUNT without SORTBY or GROUPBY depletes every match up front, whatever
    LIMIT says. Stopped while depleting it replies the rows depleted so far with the OOM warning,
    under every timeout policy; ON_OOM FAIL replies the OOM error."""
    create_index(env)
    query = ('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n')
    k = 4
    for policy in timeout_policies(env):
        res = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
        env.assertEqual(sorted(r['extra_attributes']['n'] for r in res['results']),
                        [str(i) for i in range(k)], message=(policy, res))
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, res))
        # The count is of the rows read before the stop.
        env.assertEqual(res['total_results'], k, message=(policy, res))
        with oom_policy(env, 'fail'):
            expect_oom_error_at_call(env, BUILD_CHECKPOINTS + k, *query)


@skip(cluster=True)
@env_spec(protocol=3)
def test_withcount_depleter_stop_past_the_limit_warns(env):
    """Depleted rows beyond LIMIT let the pager end the reply before the stop is read; the reply
    still carries the OOM warning and counts the rows read."""
    create_index(env)
    query = ('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n', 'LIMIT', 0, 2)
    k = 4
    for policy in timeout_policies(env):
        res = run_at_call(env, BUILD_CHECKPOINTS + k, *query)
        env.assertEqual(len(res['results']), 2, message=(policy, res))
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, res))
        env.assertEqual(res['total_results'], k, message=(policy, res))


@skip(cluster=True)
@env_spec(protocol=3)
def test_withcount_depleter_stop_over_cursor_reads(env):
    """Depleted rows read over several cursor reads keep coming, and the read that ends them
    carries the OOM warning and closes the cursor. It holds under every ON_TIMEOUT policy and worker count."""
    for _ in timeout_policies(env):
        for _ in worker_counts(env):
            env.flush()
            create_index(env)
            k = 4
            memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + k)
            try:
                res, cursor = env.cmd('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n',
                                      'WITHCURSOR', 'COUNT', 3)
            finally:
                memory_pressure(env, 'RESET')
            rows = [r['extra_attributes']['n'] for r in res['results']]
            env.assertEqual(res['warning'], [], message=res)
            env.assertNotEqual(cursor, 0)
            res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
            rows += [r['extra_attributes']['n'] for r in res['results']]
            env.assertEqual(sorted(rows), [str(i) for i in range(k)], message=res)
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
            env.assertEqual(cursor, 0)


@skip(cluster=False)
@env_spec(protocol=3)
def test_coordinator_withcount_depleter_stop_rebases_the_total(env):
    """The coordinator preloads the shard-summed WITHCOUNT total. Under an OOM stop the total
    counts the rows read minus what FILTER removed, so it never drops below the rows returned.
    Only the depleter's own stop rebases it on the rows it holds. Pressure is armed on the
    coordinator process only and swept over every checkpoint call of one run, so the test does
    not depend on which call is the depleter's: every stopped reply is bounded, and at least one
    (the depleter's, holding fewer rows than FILTER_BOUND) counts exactly the rows it returns."""
    create_index(env)
    FILTER_BOUND = 5
    query = ('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n', 'LIMIT', 0, N_DOCS,
             'FILTER', f'@n < {FILTER_BOUND}')
    # Calls are counted only while a position is armed; an unreachable one measures the run.
    memory_pressure(env, 'AT_CALL', 2**62)
    try:
        env.cmd(*query)
        calls = checkpoint_calls(env)
    finally:
        memory_pressure(env, 'RESET')
    env.assertGreater(calls, BUILD_CHECKPOINTS, message=calls)

    stopped = 0
    rebased = 0
    for n in range(BUILD_CHECKPOINTS + 1, calls + 1):
        res = run_at_call(env, n, *query)
        if res['warning'] == [COORD_OOM_WARNING] and res['results']:
            stopped += 1
            env.assertLessEqual(len(res['results']), res['total_results'], message=(n, res))
            env.assertLessEqual(res['total_results'], N_DOCS, message=(n, res))
            # Equality with all FILTER_BOUND rows is reachable without the rebase (all rows
            # were already read), so only a partial depletion proves it.
            rebased += (res['total_results'] == len(res['results'])
                        and len(res['results']) < FILTER_BOUND)
    env.assertGreater(stopped, 0)
    # The shard's own depleter, in the coordinator's process, can match once without the
    # coordinator's rebase; the coordinator's depleter holding 1 to 4 rows matches several times.
    env.assertGreater(rebased, 1)


@skip(cluster=False)
@env_spec(protocol=3)
def test_coordinator_withcount_stop_before_any_row_reports_zero_total(env):
    """An OOM-cut reply that holds no rows reports a zero total. FILTER drops every row upstream
    of the depleter, so each cut leaves it holding nothing."""
    create_index(env)
    query = ('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n', 'FILTER', '@n < 0',
             'LIMIT', 0, N_DOCS)
    # Calls are counted only while a position is armed; an unreachable one measures the run.
    memory_pressure(env, 'AT_CALL', 2**62)
    try:
        env.cmd(*query)
        calls = checkpoint_calls(env)
    finally:
        memory_pressure(env, 'RESET')
    env.assertGreater(calls, BUILD_CHECKPOINTS, message=calls)

    empty = 0
    for n in range(BUILD_CHECKPOINTS + 1, calls + 1):
        res = run_at_call(env, n, *query)
        if res['warning'] == [COORD_OOM_WARNING] and not res['results']:
            empty += 1
            env.assertEqual(res['total_results'], 0, message=(n, res))
    env.assertGreater(empty, 0)


APPLY = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'APPLY', 'upper(@t)', 'AS', 'u')
FILTER = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'FILTER', 'startswith(@t, "hello")')


@skip(cluster=True)
@env_spec(protocol=3)
def test_expression_stop_ends_the_stream(env):
    """APPLY and FILTER keep their string results for the whole query, so they check memory per
    row. Stopped while rows still stream from the index, the stream ends with the rows already
    produced and the OOM warning; ON_OOM FAIL replies the OOM error. With workers the safe loader
    has read every row before the first row reaches the expression; the expression cuts the rows
    it has not evaluated instead of draining them, so the reply is the same as without workers."""
    create_index(env)
    k = 4
    for workers in worker_counts(env):
        # With workers the safe loader buffers and loads every row first. The expression's calls
        # alternate with the reply loop's (or AggregateResults'), so its k-th is 2k - 1 later.
        at_call = BUILD_CHECKPOINTS + (2 * N_DOCS if workers else 0) + 2 * k - 1
        for query in (APPLY, FILTER):
            res = run_at_call(env, at_call, *query)
            env.assertEqual(len(res['results']), k - 1, message=(workers, query, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(workers, query, res))
            with oom_policy(env, 'fail'):
                expect_oom_error_at_call(env, at_call, *query)
            with oom_policy(env, 'ignore'):
                env.assertEqual(len(run_at_call(env, at_call, *query)['results']), N_DOCS)


@skip(cluster=True)
@env_spec(protocol=3)
def test_expression_passes_the_rows_a_stopped_sorter_holds(env):
    """A sorter stopped while filling its heap holds rows that APPLY and FILTER downstream must
    still pass: the stop is the sorter's, not theirs, so they cut only a stop of their own."""
    create_index(env)
    k = 5
    load = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 2, '@t', '@n', 'SORTBY', 2, '@n', 'DESC',
            'MAX', N_DOCS)
    for tail in (('APPLY', 'upper(@t)', 'AS', 'u'), ('FILTER', 'startswith(@t, "hello")')):
        res = run_at_call(env, BUILD_CHECKPOINTS + k, *(load + tail))
        # The k-th call after the build stops the query with k - 1 rows held.
        env.assertEqual([r['extra_attributes']['n'] for r in res['results']],
                        [str(i) for i in reversed(range(k - 1))], message=(tail, res))
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(tail, res))


@skip(cluster=True)
@env_spec(protocol=3)
def test_safe_loader_stop_on_a_cursor_created_without_workers(env):
    """A LOAD cursor created with WORKERS 0 holds a plain loader, which the first read after workers
    are enabled swaps for a safe loader. That loader starts with fresh stop state, so
    a stop in either phase of that read replies the loaded prefix with the OOM warning and ends the
    cursor."""
    create_index(env)
    count = 5
    try:
        for at_call, rows in ((3, range(5, 8)), (count + 3, range(5, 7))):
            set_workers(env, 0)
            res, cursor = env.cmd(*LOADED_AGGREGATE, 'WITHCURSOR', 'COUNT', count)
            env.assertEqual(loaded_values(res), hellos(range(count)), message=(at_call, res))
            env.assertNotEqual(cursor, 0)

            set_workers(env, 2)
            # No build checkpoints on a read: the buffer checkpoint runs per buffered row, then
            # the load checkpoint per loaded row.
            memory_pressure(env, 'AT_CALL', at_call)
            try:
                res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
            finally:
                memory_pressure(env, 'RESET')
            env.assertEqual(loaded_values(res), hellos(rows), message=(at_call, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(at_call, res))
            env.assertEqual(cursor, 0, message=at_call)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_loader_drains_a_held_sorter_prefix_across_cursor_reads(env):
    """A sorter stopped under ON_OOM RETURN keeps yielding the rows it holds. A loader below it,
    reading a row per cursor read, must not take that stop as its own and end the cursor: every
    held row is returned, sorted, and the last read carries the OOM warning. It holds under every ON_TIMEOUT policy."""
    for _ in timeout_policies(env):
        env.flush()
        create_index(env)
        k = 4
        query = ('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'DESC', 'MAX', N_DOCS,
                 'LOAD', 1, '@t', 'WITHCURSOR', 'COUNT', 1)
        for workers in worker_counts(env):
            memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + k)
            try:
                res, cursor = env.cmd(*query)
            finally:
                memory_pressure(env, 'RESET')
            rows, warnings = list(res['results']), [res['warning']]
            while cursor:
                res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
                rows += res['results']
                warnings.append(res['warning'])
            env.assertEqual([r['extra_attributes']['t'] for r in rows],
                            [f'hello{i}' for i in reversed(range(k))], message=(workers, rows))
            env.assertEqual(warnings[-1], [COORD_OOM_WARNING], message=(workers, warnings))


def check_held_prefix_cut_under_pressure(env, k, count):
    """A sorter holding `k` rows is read `count` rows at a time with memory over the limit from the
    first FT.CURSOR READ, which the query that made the cursor never saw. With or without workers
    that read ends before its first row, so the reply is the prefix of the held rows that the query
    that made the cursor replied (`min(count, k)` rows), the last read carries the warning and the
    cursor ends."""
    query = ('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'DESC', 'MAX', N_DOCS,
             'LOAD', 1, '@t', 'WITHCURSOR', 'COUNT', count)
    for workers in worker_counts(env):
        memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + k)
        try:
            res, cursor = env.cmd(*query)
        finally:
            memory_pressure(env, 'RESET')
        rows, warnings = list(res['results']), [res['warning']]
        memory_pressure(env, 'READ_INTERVAL', 1)
        memory_pressure(env, 'RATIO', '1.5')
        try:
            while cursor:
                res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
                rows += res['results']
                warnings.append(res['warning'])
        finally:
            memory_pressure(env, 'RESET')
        held = [f'hello{i}' for i in reversed(range(k))]
        got = [r['extra_attributes']['t'] for r in rows]
        env.assertEqual(got, held[:min(count, k)], message=(workers, rows))
        env.assertEqual(len(warnings), 2, message=(workers, warnings))
        env.assertEqual(warnings[-1], [COORD_OOM_WARNING], message=(workers, warnings))


@skip(cluster=True)
@env_spec(protocol=3)
def test_loader_cuts_a_held_sorter_prefix_under_sustained_pressure(env):
    """Same as above, but the pressure stays on through the cursor reads, so memory is still over
    the limit when each read starts: the read ends before its first row, with or without workers,
    rather than loading wide fields past the limit. It holds under every ON_TIMEOUT policy."""
    for _ in timeout_policies(env):
        env.flush()
        create_index(env)
        check_held_prefix_cut_under_pressure(env, k=4, count=1)


@skip(cluster=True)
@env_spec(protocol=3)
def test_loader_load_phase_cuts_a_held_sorter_prefix_under_sustained_pressure(env):
    """Same as above, but each read would buffer several held rows: the first read under pressure
    ends before its first row, cuts them all, and the cursor ends there."""
    create_index(env)
    check_held_prefix_cut_under_pressure(env, k=7, count=3)


N_PREFIX_TERMS = 400


@skip(cluster=True)
@env_spec(protocol=3)
def test_term_expansion_checks_memory_per_expanded_term(env):
    """A prefix or wildcard expansion reads memory as it opens one reader per expanded term, so
    pressure partway through, past the default MAXPREFIXEXPANSIONS, ends the expansion there: the
    build stops under ON_OOM RETURN (empty result with the OOM warning) and fails under ON_OOM FAIL.
    The call count shows that no further term was opened."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_PREFIX_TERMS):
        conn.execute_command('HSET', f'doc{i}', 't', f'pre{i}')
    env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 1000).ok()
    try:
        for workers in worker_counts(env):
            for query in (('FT.SEARCH', 'idx', '@t:pre*', 'NOCONTENT'),
                          ('FT.SEARCH', 'idx', "@t:w'pre*'", 'NOCONTENT'),
                          ('FT.AGGREGATE', 'idx', '@t:pre*', 'LOAD', 1, '@t')):
                # Call 1 is the build entry; the later calls are the expanded terms.
                for at_call in (5, 250):
                    memory_pressure(env, 'AT_CALL', at_call)
                    try:
                        expect_empty_with_oom_warning(env, env.cmd(*query))
                        env.assertEqual(checkpoint_calls(env), at_call)
                    finally:
                        memory_pressure(env, 'RESET')
                    with oom_policy(env, 'fail'):
                        expect_oom_error_at_call(env, at_call, *query)

                res = env.cmd(*query)
                env.assertEqual(res['total_results'], N_PREFIX_TERMS, message=res)
    finally:
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 200).ok()


@skip(cluster=True)
@env_spec(protocol=3)
def test_fuzzy_expansion_checks_memory_per_expanded_term(env):
    """A fuzzy expansion reads memory as it opens one reader per expanded term, so pressure
    partway through ends the expansion there: the build stops under ON_OOM RETURN (empty result
    with the OOM warning) and fails under ON_OOM FAIL, and the call count shows that no further
    term was opened."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_PREFIX_TERMS):
        conn.execute_command('HSET', f'doc{i}', 't', f'pre{i}')
    env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 1000).ok()
    # Three edits reach every `pre<i>` term.
    query = ('FT.SEARCH', 'idx', '@t:%%%pre%%%', 'NOCONTENT')
    try:
        for workers in worker_counts(env):
            # Call 1 is the build entry; the later calls are the expanded terms.
            for at_call in (5, 250):
                memory_pressure(env, 'AT_CALL', at_call)
                try:
                    expect_empty_with_oom_warning(env, env.cmd(*query))
                    env.assertEqual(checkpoint_calls(env), at_call)
                finally:
                    memory_pressure(env, 'RESET')
                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, at_call, *query)

            res = env.cmd(*query)
            env.assertEqual(res['total_results'], N_PREFIX_TERMS, message=res)
    finally:
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 200).ok()


@skip(cluster=True)
def test_hybrid_term_expansion_checks_memory_under_fail(env):
    """A hybrid text branch reads memory per expanded term under ON_OOM FAIL, so pressure inside the
    expansion ends it there and fails the query with the OOM error through the post-build check;
    the call count shows that no further term was opened. Under ON_OOM RETURN the same stop
    replies the OOM warning instead."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_PREFIX_TERMS):
        conn.execute_command('HSET', f'doc{i}', 't', f'pre{i}',
                             'v', np.array([i, 0]).astype(np.float32).tobytes())
    env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 1000).ok()
    params = ('PARAMS', 2, 'blob', np.array([0, 0]).astype(np.float32).tobytes())
    # The expansion is in the text branch, or only in the vector branch's FILTER.
    queries = (('FT.HYBRID', 'idx', 'SEARCH', '@t:pre*', 'VSIM', '@v', '$blob') + params,
               ('FT.HYBRID', 'idx', 'SEARCH', '@t:pre0', 'VSIM', '@v', '$blob',
                'FILTER', '@t:pre*') + params)
    try:
        for query in queries:
            full = hybrid_result_count(env.cmd(*query))
            env.assertGreater(full, 0, message=query)
            for workers in worker_counts(env):
                with oom_policy(env, 'fail'):
                    # The calls are the expanded terms, then the subquery's build read.
                    for at_call in (5, 250):
                        memory_pressure(env, 'AT_CALL', at_call)
                        try:
                            env.expect(*query).error().contains(OOM_QUERY_ERROR)
                            env.assertEqual(checkpoint_calls(env), at_call, message=query)
                        finally:
                            memory_pressure(env, 'RESET')
                # The other subquery keeps counting its own checkpoints, so only the reply is pinned.
                res = run_at_call(env, 5, *query)
                env.assertEqual(res[res.index('warnings') + 1], [COORD_OOM_WARNING], message=res)
    finally:
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 200).ok()


@skip(cluster=True)
@env_spec(protocol=3)
def test_tag_expansion_checks_memory_per_expanded_value(env):
    """A tag prefix or wildcard expansion reads memory as it opens one reader per matching value, so
    pressure partway through, past the default MAXPREFIXEXPANSIONS, ends the expansion there: the
    build stops under ON_OOM RETURN (empty result with the OOM warning) and fails under ON_OOM FAIL.
    The call count shows that no further value was opened."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_PREFIX_TERMS):
        conn.execute_command('HSET', f'doc{i}', 't', f'pre{i}')
    env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 1000).ok()
    try:
        for workers in worker_counts(env):
            for query in (('FT.SEARCH', 'idx', '@t:{pre*}', 'NOCONTENT'),
                          ('FT.SEARCH', 'idx', "@t:{w'pre*'}", 'NOCONTENT')):
                # Call 1 is the build entry; the later calls are the expanded values.
                for at_call in (5, 250):
                    memory_pressure(env, 'AT_CALL', at_call)
                    try:
                        expect_empty_with_oom_warning(env, env.cmd(*query))
                        env.assertEqual(checkpoint_calls(env), at_call)
                    finally:
                        memory_pressure(env, 'RESET')
                    with oom_policy(env, 'fail'):
                        expect_oom_error_at_call(env, at_call, *query)

                res = env.cmd(*query)
                env.assertEqual(res['total_results'], N_PREFIX_TERMS, message=res)
    finally:
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 200).ok()


@skip(cluster=True)
@env_spec(protocol=3)
def test_suffix_trie_tag_expansion_checks_memory_per_expanded_value(env):
    """The suffix-trie tag collectors (suffix, contains, anchored wildcard) read memory per matched
    value, like the plain scan: pressure partway through stops the expansion there. ON_OOM RETURN
    replies an empty result with the OOM warning, ON_OOM FAIL the OOM error, and the call count
    shows that no further value was opened."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TAG', 'WITHSUFFIXTRIE').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_PREFIX_TERMS):
        conn.execute_command('HSET', f'doc{i}', 't', f'pre{i}suf')
    env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 1000).ok()
    try:
        for workers in worker_counts(env):
            for query in (('FT.SEARCH', 'idx', '@t:{*suf}', 'NOCONTENT'),
                          ('FT.SEARCH', 'idx', '@t:{*pr*}', 'NOCONTENT'),
                          ('FT.SEARCH', 'idx', "@t:{w'*re*suf'}", 'NOCONTENT')):
                # Call 1 is the build entry; the later calls are the matched values.
                for at_call in (5, 250):
                    memory_pressure(env, 'AT_CALL', at_call)
                    try:
                        expect_empty_with_oom_warning(env, env.cmd(*query))
                        env.assertEqual(checkpoint_calls(env), at_call, message=query)
                    finally:
                        memory_pressure(env, 'RESET')
                    with oom_policy(env, 'fail'):
                        expect_oom_error_at_call(env, at_call, *query)

                res = env.cmd(*query)
                env.assertEqual(res['total_results'], N_PREFIX_TERMS, message=res)
    finally:
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 200).ok()


@skip(cluster=True)
@env_spec(protocol=3)
def test_profile_build_checkpoint_stop(env):
    """FT.PROFILE stopped at any build stage keeps its reply shape under ON_OOM RETURN (empty
    results, the OOM warning and not a timeout) and fails with the OOM error under ON_OOM FAIL, for
    SEARCH and AGGREGATE, with and without workers."""
    create_index(env)
    profiles = (('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'NOCONTENT'),
                ('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 1, '@n'))
    for workers in worker_counts(env):
        for at_call in range(1, BUILD_CHECKPOINTS + 1):
            for query in profiles:
                res = run_at_call(env, at_call, *query)
                env.assertContains('Results', res)
                env.assertContains('Profile', res)
                expect_empty_with_oom_warning(env, res['Results'])
                env.assertEqual('Timeout limit was reached' in str(res), False, message=res)
                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, at_call, *query)


def run_at_call_within(env, n, timeout, *query):
    """Like run_at_call, but fails the test instead of hanging when the reply takes over
    `timeout` seconds."""
    out = {}

    def run():
        try:
            out['res'] = env.getConnection().execute_command(*query)
        except Exception as e:
            out['err'] = e

    # Per-row checkpoints of the coordinator's sorter and grouper read on every call.
    memory_pressure(env, 'READ_INTERVAL', 1)
    memory_pressure(env, 'AT_CALL', n)
    try:
        t = threading.Thread(target=run, daemon=True)
        t.start()
        t.join(timeout)
        env.assertFalse(t.is_alive(), message=f'no reply to {query} stopped at call {n}')
    finally:
        memory_pressure(env, 'RESET')
    env.assertNotContains('err', out, message=f'{query} stopped at call {n}: {out.get("err")}')
    return out.get('res')


@skip(cluster=False)
@env_spec(protocol=3)
def test_coordinator_profile_aggregate_stop_does_not_spin(env):
    """A memory stop of the coordinator's own sorter or grouper ends FT.PROFILE AGGREGATE's drain
    of the shard replies: it replies in time with the profile and the OOM warning instead of
    spinning on the aborted channel. Pressure is armed on the coordinator process only and swept
    over every checkpoint call of one run, so the test does not depend on which call is the
    stage's."""
    create_index(env)
    for stage in (('GROUPBY', 1, '@n', 'REDUCE', 'COUNT', 0, 'AS', 'c'),
                  ('SORTBY', 2, '@n', 'ASC', 'MAX', N_DOCS)):
        query = ('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 1, '@n') + stage
        memory_pressure(env, 'READ_INTERVAL', 1)
        memory_pressure(env, 'AT_CALL', 2**62)
        try:
            env.cmd(*query)
            calls = checkpoint_calls(env)
        finally:
            memory_pressure(env, 'RESET')
        env.assertGreater(calls, BUILD_CHECKPOINTS, message=(stage, calls))

        coord_stops = 0
        for n in range(BUILD_CHECKPOINTS + 1, calls + 1):
            res = run_at_call_within(env, n, 30, *query)
            if res is None:  # a hang or an error is already reported
                return
            env.assertContains('Profile', res)
            if COORD_OOM_WARNING in res['Results']['warning']:
                coord_stops += 1
        env.assertGreater(coord_stops, 0, message=stage)


@skip(cluster=True)
@env_spec(protocol=3)
def test_pipeline_stop_counts_once_per_query(env):
    """A query stopped in the pipeline bumps the OOM warning counter (ON_OOM RETURN) or the OOM
    error counter (ON_OOM FAIL) once, however many checkpoints see the pressure after it."""
    create_index(env)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC', 'MAX', N_DOCS)
    # The sorter checkpoints on every row, so pressure at a row after the build checkpoints stops
    # the pipeline, and the checkpoints after it find the stop already requested.
    memory_pressure(env, 'READ_INTERVAL', 1)
    memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + 2)
    try:
        errors, warnings = coord_oom_counters(env)
        res = env.cmd(*query)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        env.assertEqual(coord_oom_counters(env), (errors, warnings + 1))

        memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + 2)
        with oom_policy(env, 'fail'):
            env.expect(*query).error().contains(OOM_QUERY_ERROR)
        env.assertEqual(coord_oom_counters(env), (errors + 1, warnings + 1))
    finally:
        memory_pressure(env, 'RESET')


@skip(cluster=True)
@env_spec(protocol=3)
def test_reply_loop_stop_cuts_the_rows_a_safe_loader_holds(env):
    """With workers the safe loader has buffered and loaded every row before the reply loop reads
    the first one. A stop found by the reply loop's own checkpoint does not reply those rows: each
    adds its expressions and its reply to the memory that stopped the query. The reply is the rows
    already written plus the OOM warning, under every timeout policy, counted once; ON_OOM FAIL
    replies the OOM error."""
    create_index(env)
    set_workers(env, 2)
    try:
        for policy in timeout_policies(env):
            # The buffer and the load check memory per row, then the reply loop before each row
            # after the first.
            for k in (1, 4):
                at_call = BUILD_CHECKPOINTS + 2 * N_DOCS + k
                errors, warnings = coord_oom_counters(env)
                res = run_at_call(env, at_call, *LOADED_AGGREGATE)
                env.assertEqual(loaded_values(res), hellos(range(k)), message=(policy, k, res))
                env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(policy, k, res))
                env.assertGreaterEqual(res['total_results'], k, message=(policy, k, res))
                env.assertLessEqual(res['total_results'], N_DOCS, message=(policy, k, res))
                env.assertEqual(coord_oom_counters(env), (errors, warnings + 1))

                with oom_policy(env, 'fail'):
                    expect_oom_error_at_call(env, at_call, *LOADED_AGGREGATE)
                with oom_policy(env, 'ignore'):
                    res = run_at_call(env, at_call, *LOADED_AGGREGATE)
                    env.assertEqual(loaded_values(res), hellos(range(N_DOCS)),
                                    message=(policy, k, res))
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_reply_loop_stop_ends_the_cursor(env):
    """A stop found by the reply loop of a cursor read replies the rows written so far with the OOM
    warning and ends the cursor, instead of replying the whole read and leaving the stop to the next one."""
    create_index(env)
    set_workers(env, 2)
    try:
        count, k = 8, 3
        memory_pressure(env, 'AT_CALL', BUILD_CHECKPOINTS + 2 * count + k)
        try:
            res, cursor = env.cmd(*LOADED_AGGREGATE, 'WITHCURSOR', 'COUNT', count)
        finally:
            memory_pressure(env, 'RESET')
        env.assertEqual(loaded_values(res), hellos(range(k)), message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        env.assertEqual(cursor, 0)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_reply_loop_stop_replies_a_prefix_of_the_sorted_rows(env):
    """A stop found by the reply loop while it drains a filled sorter replies the sorted prefix
    already written, with the OOM warning. A stop the sorter took itself still replies its whole
    heap (test_sorter_stop_yields_its_sorted_prefix)."""
    create_index(env)
    k = 4
    res = run_at_call(env, BUILD_CHECKPOINTS + N_DOCS + k, *SORTED_AGGREGATE)
    env.assertEqual([r['extra_attributes']['n'] for r in res['results']],
                    [str(i) for i in reversed(range(N_DOCS - k, N_DOCS))], message=res)
    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    with oom_policy(env, 'ignore'):
        res = run_at_call(env, BUILD_CHECKPOINTS + N_DOCS + k, *SORTED_AGGREGATE)
        env.assertEqual(len(res['results']), N_DOCS, message=res)


@skip(cluster=True)
@env_spec(protocol=2)
def test_reply_loop_stop_in_resp2(env):
    """RESP2 has no warning channel: the reply is the rows written so far, short and silent."""
    create_index(env)
    set_workers(env, 2)
    try:
        k = 4
        res = run_at_call(env, BUILD_CHECKPOINTS + 2 * N_DOCS + k, *LOADED_AGGREGATE)
        env.assertEqual(len(res) - 1, k, message=res)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_reply_loop_stop_cuts_ft_search_rows_a_safe_loader_holds(env):
    """FT.SEARCH sorts by score before it loads, so its loader's calls start a sorter's N_DOCS
    later. A stop found by the reply loop replies the rows already written."""
    create_index(env)
    set_workers(env, 2)
    try:
        k = 3
        res = run_at_call(env, BUILD_CHECKPOINTS + 3 * N_DOCS + k, *LOADED_SEARCH)
        env.assertEqual(len(res['results']), k, message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    finally:
        set_workers(env, 0)


@skip(cluster=True)
@env_spec(protocol=3)
def test_reply_loop_cuts_the_rows_a_safe_loader_holds_while_memory_stays_over(env):
    """A stop taken in the safe loader's load leaves its loaded rows held for the reply. While memory
    is still over the limit after the load, the reply ends after the first row with the OOM
    warning, as the stop's own cut does; once memory has recovered every held row comes, with the
    warning."""
    skipIfNoEnableAssert(env)
    create_index(env)
    set_workers(env, 2)
    try:
        loaded = 6
        # The buffer checkpoints once per row, then the load once per row: the next call stops it.
        at_call = BUILD_CHECKPOINTS + N_DOCS + loaded + 1
        for ratio, rows in (('1.5', 1), (None, loaded)):
            res = run_parked_at_safe_loader(env, LOADED_AGGREGATE, at_call, ratio,
                                            sync_point='BeforeSafeLoaderExitGIL')
            env.assertEqual(loaded_values(res), hellos(range(rows)), message=(ratio, res))
            env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(ratio, res))
    finally:
        set_workers(env, 0)
