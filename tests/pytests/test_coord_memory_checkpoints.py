# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""The cluster coordinator's query memory checkpoints, driven by `_FT.DEBUG MEMORY_PRESSURE`.
Pressure is per process and the coordinator's process also hosts shard 1, so each test places the
pressure where only the coordinator checkpoint under test can see it: a forced ratio set after the
query passed the entry guard (parked at a sync point), or a calibrated `AT_CALL`."""

import itertools
import threading

from common import *
from redis import ResponseError
from test_info_modules import (
    OOM_ERROR_SHARD_METRIC, OOM_WARNING_SHARD_METRIC, WARN_ERR_SECTION, info_modules_to_dict,
)
from test_query_memory_checkpoints import coord_oom_counters
from test_query_oom import COORD_OOM_WARNING, OOM_QUERY_ERROR, SHARD_OOM_WARNING

N_DOCS = 30
# A timeout far longer than the test, so the FAIL and RETURN-STRICT timers never fire.
SEARCH = ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, N_DOCS, 'TIMEOUT', 100000)
PROFILE_SEARCH = ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'NOCONTENT', 'LIMIT', 0, N_DOCS,
                  'TIMEOUT', 100000)
TIMEOUT_POLICIES = ('RETURN', 'FAIL', 'RETURN-STRICT')
OOM_POLICIES = ('return', 'fail', 'ignore')


def create_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'doc{i}', 'n', i)


def set_policies(env, timeout_policy, oom_policy):
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'ON_TIMEOUT', timeout_policy)
    allShards_change_oom_policy(env, oom_policy)


def reset_policies(env):
    set_policies(env, 'RETURN', 'return')


def run_in_thread(conn, query):
    """Starts `query` on `conn` in a thread; join it and read result[0]."""
    result = []

    def run():
        try:
            result.append(conn.execute_command(*query))
        except Exception as e:
            result.append(e)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, result


def sync_point(conn, *args):
    return conn.execute_command(debug_cmd(), 'SYNC_POINT', *args)


def wait_for_sync_point(conn, name):
    wait_for_condition(lambda: (sync_point(conn, 'IS_WAITING', name) == 1, {}),
                       f'Timeout waiting for sync point {name}')


def unblock_search_by_timeout(conn):
    """Fires the blocked-client timeout of the one blocked FT.SEARCH on `conn`'s process, as an
    expired timer would, at a moment the test picks."""
    for line in conn.execute_command('CLIENT', 'LIST').splitlines():
        client = dict(f.split('=', 1) for f in line.split() if '=' in f)
        if client['cmd'].lower() == 'ft.search' and 'b' in client['flags']:
            return conn.execute_command('CLIENT', 'UNBLOCK', client['id'], 'TIMEOUT')
    return 0


def search_ids(env, res):
    if env.protocol == 3:
        return [r['id'] for r in res['results']]
    return res[1:]


def expect_clean_end(env, conn):
    """The query replied once and released its blocked client: the connection answers the next
    command with that command's reply, and the coordinator holds no blocked client."""
    env.assertEqual(conn.execute_command('PING'), True)
    env.assertEqual(conn.execute_command('INFO', 'CLIENTS')['blocked_clients'], 0)


def last_fanout_reply_read(coord, query):
    """The coordinator process's checkpoint call number of the last shard reply's read: every call
    until the reducer is about to start (shard 1's pipeline, the same count on every run of this
    query and data, then one read per shard reply). The reducer is held before it claims, so none
    of its own or the reply's calls are counted."""
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeCoordReducerClaim')
    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1 << 40)
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeCoordReducerClaim')
        calls = coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        sync_point(coord, 'SIGNAL', 'BeforeCoordReducerClaim')
        sync_point(coord, 'CLEAR')
    thread.join(timeout=30)
    return calls


def stopped_at_first_reply(env, coord, query):
    """Runs `query` on the coordinator with memory forced over the limit after the entry guard and
    before the fan-out, so its first shard reply stops it."""
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeCoordFanout')
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeCoordFanout')
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
        sync_point(coord, 'SIGNAL', 'BeforeCoordFanout')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        sync_point(coord, 'CLEAR')
    return result[0]


def stopped_at_reducer_pause(env, coord, query, pause_at, interval=None):
    """Runs `query` on the coordinator with memory forced over the limit once its reducer is parked
    at `pause_at` (see setPauseBeforeReduce). An `interval` also sets the checkpoints' read
    interval with the pressure."""
    setPauseBeforeReduce(env, pause_at)
    if interval is not None:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', interval)
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_condition(lambda: (getIsCoordReducePaused(env) == 1, {}),
                           'Timeout waiting for the reducer to pause')
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
        setCoordReduceResume(env)
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        resetCoordReduceDebug(env)
    return result[0]


def _test_search_fanout_stop(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    try:
        for query, timeout_policy, oom_policy in itertools.product(
                (SEARCH, PROFILE_SEARCH), TIMEOUT_POLICIES, OOM_POLICIES):
            set_policies(env, timeout_policy, oom_policy)
            case = (query[0], timeout_policy, oom_policy)
            errors, warnings = coord_oom_counters(coord)
            res = stopped_at_first_reply(env, coord, query)
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings), message=case)
            elif oom_policy == 'return':
                # Every reply landed after the stop and was discarded.
                env.assertEqual(merged_rows(res, env.protocol), [], message=(case, res))
                if env.protocol == 3:
                    body = res['Results'] if query is PROFILE_SEARCH else res
                    env.assertEqual(body['warning'], [COORD_OOM_WARNING], message=(case, res))
                    if query is PROFILE_SEARCH:
                        env.assertEqual(res['Profile']['Shards'], [], message=(case, res))
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1), message=case)
            else:
                env.assertEqual(len(merged_rows(res, env.protocol)), N_DOCS, message=(case, res))
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_search_fanout_stop_resp3():
    """A shard reply that finds memory over the limit stops the coordinator FT.SEARCH, and FT.PROFILE
    SEARCH, under every timeout policy: it and every later reply are discarded, and when the last
    one lands the reducer replies what it kept with the coordinator OOM warning, or the OOM error
    under ON_OOM FAIL, once, releasing the blocked client. ON_OOM IGNORE reads nothing."""
    _test_search_fanout_stop(Env(protocol=3))


@skip(cluster=False)
def test_search_fanout_stop_resp2():
    """As the RESP3 case; RESP2 has no warning channel, so ON_OOM RETURN replies the empty result
    only."""
    _test_search_fanout_stop(Env(protocol=2))


@skip(cluster=False)
def test_search_fanout_stop_keeps_earlier_replies():
    """A stop at the second shard reply keeps the first: the coordinator merges that shard's
    documents only and warns (ON_OOM RETURN), or fails (ON_OOM FAIL). The other shards are parked
    until the first reply has been read, which fixes the reply order; the coordinator process's
    own shard pipeline is calibrated out of the `AT_CALL` count."""
    # Workers run the shard queries, so a shard parked at a sync point still answers SYNC_POINT.
    env = Env(protocol=3, moduleArgs='WORKERS 1')
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    others = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    local_docs = coord.execute_command('KEYS', 'doc*')

    def checkpoint_calls():
        return coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]

    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            # Calls up to and including the first shard reply's read: all fan-out calls (shard 1's
            # pipeline, the same count on every run of this query, data and ON_OOM policy) but the
            # other shard replies' reads.
            first_reply_read = last_fanout_reply_read(coord, SEARCH) - len(others)
            for shard in others:
                sync_point(shard, 'CLEAR')
                sync_point(shard, 'ARM', 'BeforeFirstRead')
            coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', first_reply_read + 1)
            try:
                thread, result = run_in_thread(coord, SEARCH)
                for shard in others:
                    wait_for_sync_point(shard, 'BeforeFirstRead')
                wait_for_condition(lambda: (checkpoint_calls() == first_reply_read, {}),
                                   'Timeout waiting for the first shard reply')
                for shard in others:
                    sync_point(shard, 'SIGNAL', 'BeforeFirstRead')
                thread.join(timeout=30)
                env.assertFalse(thread.is_alive())
            finally:
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                for shard in others:
                    sync_point(shard, 'CLEAR')
            res = result[0]
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=res)
                env.assertContains(OOM_QUERY_ERROR, str(res))
            else:
                # Shard 1's reply, the only one kept.
                env.assertEqual(sorted(search_ids(env, res)), sorted(local_docs), message=res)
                env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


KNN_K = 10
# SORTBY a field other than the distance keeps the coordinator's separate K heap in play. `s` runs
# against the distance order, so the reply order shows the heap's rows were re-sorted. It is a
# string: a numeric sort key would be read as the distance by the coordinator's K heap.
KNN_QUERY = ('FT.SEARCH', 'idx', f'*=>[KNN {KNN_K} @v $b]', 'NOCONTENT', 'PARAMS', 2, 'b',
             np.zeros(2, dtype=np.float32).tobytes(), 'SORTBY', 's', 'DIALECT', 2)


def create_knn_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 's', 'TAG', 'SORTABLE',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        # Distance to the query vector grows with i, all distinct.
        conn.execute_command('HSET', f'doc{i}', 's', f'{N_DOCS - i:02d}',
                             'v', np.array([i, 0], dtype=np.float32).tobytes())


def knn_expected_ids(doc_ids):
    """The ids the KNN reply holds for `doc_ids`: the nearest K, in `s` order."""
    nearest = sorted(doc_ids, key=lambda d: int(d[3:]))[:KNN_K]
    return sorted(nearest, key=lambda d: N_DOCS - int(d[3:]))


def _test_knn_search_fanout_stop_keeps_earlier_replies(env):
    skipIfNoEnableAssert(env)
    create_knn_index(env)
    coord = env.getConnection(1)
    others = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    local_docs = coord.execute_command('KEYS', 'doc*')
    env.assertGreater(len(local_docs), 0)

    full = search_ids(env, coord.execute_command(*KNN_QUERY))
    env.assertEqual(full, knn_expected_ids([f'doc{i}' for i in range(N_DOCS)]))

    def checkpoint_calls():
        return coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]

    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            # As in test_search_fanout_stop_keeps_earlier_replies: the calls up to the first shard
            # reply's read, the reply rows being the K nearest.
            first_reply_read = last_fanout_reply_read(coord, KNN_QUERY) - len(others)
            errors, warnings = coord_oom_counters(coord)
            for shard in others:
                sync_point(shard, 'CLEAR')
                sync_point(shard, 'ARM', 'BeforeFirstRead')
            coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', first_reply_read + 1)
            try:
                thread, result = run_in_thread(coord, KNN_QUERY)
                for shard in others:
                    wait_for_sync_point(shard, 'BeforeFirstRead')
                wait_for_condition(lambda: (checkpoint_calls() == first_reply_read, {}),
                                   'Timeout waiting for the first shard reply')
                for shard in others:
                    sync_point(shard, 'SIGNAL', 'BeforeFirstRead')
                thread.join(timeout=30)
                env.assertFalse(thread.is_alive())
            finally:
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                for shard in others:
                    sync_point(shard, 'CLEAR')
            res = result[0]
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=res)
                env.assertContains(OOM_QUERY_ERROR, str(res))
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings), message=res)
            else:
                # Shard 1's reply only, so its nearest K rows.
                ids = search_ids(env, res)
                env.assertEqual(ids, knn_expected_ids(local_docs), message=res)
                env.assertLessEqual(len(ids), KNN_K)
                if env.protocol == 3:
                    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1), message=res)
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_knn_search_fanout_stop_keeps_earlier_replies_resp3():
    """A stop at the second shard reply of a clustered KNN query keeps the first: the coordinator
    fills its K heap, bounded by the kept rows, from that shard's nearest rows only and warns
    (ON_OOM RETURN), or fails (ON_OOM FAIL)."""
    # Workers run the shard queries, so a shard parked at a sync point still answers SYNC_POINT.
    _test_knn_search_fanout_stop_keeps_earlier_replies(Env(protocol=3, moduleArgs='WORKERS 1'))


def _test_entry_guard_counts_the_oom_warning_once(env):
    create_index(env)
    coord = env.getConnection(1)
    errors, warnings = coord_oom_counters(coord)
    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
    try:
        res = coord.execute_command(*SEARCH)
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
    env.assertEqual(search_ids(env, res), [], message=res)
    if env.protocol == 3:
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
    env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))


@skip(cluster=False)
def test_entry_guard_counts_the_oom_warning_once_resp3():
    """The coordinator FT.SEARCH entry guard under ON_OOM RETURN replies an empty result with the
    coordinator OOM warning, and counts it once."""
    _test_entry_guard_counts_the_oom_warning_once(Env(protocol=3))


def _test_search_fanout_stop_after_shard_oom_warnings(env):
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    remote_shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    local_docs = coord.execute_command('KEYS', 'doc*')

    # The held shard replies normally: stopped at a build checkpoint it would never reach the
    # sync point that holds it.
    held = remote_shards[-1]

    def arm_remote_shards():
        # The other remotes' first checkpoint stops them: an empty reply with the shard OOM warning.
        for conn in remote_shards[:-1]:
            conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)

    def reset_all():
        run_command_on_all_shards(env, debug_cmd(), 'MEMORY_PRESSURE', 'RESET')

    arm_remote_shards()
    try:
        last_reply_read = last_fanout_reply_read(coord, SEARCH)
    finally:
        reset_all()

    # The last remote shard is held before its first read, so its reply is the last to land and
    # the one the stop discards; the local shard's reply and the other remote's are kept.
    sync_point(held, 'CLEAR')
    sync_point(held, 'ARM', 'BeforeFirstRead')
    arm_remote_shards()
    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', last_reply_read)
    errors, warnings = coord_oom_counters(coord)
    try:
        thread, result = run_in_thread(coord, SEARCH)
        wait_for_sync_point(held, 'BeforeFirstRead')
        wait_for_condition(
            lambda: (coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]
                     == last_reply_read - 1, {}),
            'Timeout waiting for the kept shard replies')
        sync_point(held, 'SIGNAL', 'BeforeFirstRead')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        reset_all()
        sync_point(held, 'SIGNAL', 'BeforeFirstRead')
        sync_point(held, 'CLEAR')
    res = result[0]
    # The kept replies are the local shard's documents and a remote shard's warning reply.
    env.assertEqual(sorted(search_ids(env, res)), sorted(local_docs), message=res)
    if env.protocol == 3:
        env.assertEqual(res['warning'], [SHARD_OOM_WARNING, COORD_OOM_WARNING], message=res)
    env.assertEqual(coord_oom_counters(coord), (errors, warnings + 2 if env.protocol == 3 else warnings + 1))
    expect_clean_end(env, coord)


@skip(cluster=False)
def test_search_fanout_stop_after_shard_oom_warnings_resp3():
    """A coordinator stop after shard replies that carry the shard OOM warning replies both
    warnings, the shard's first, and counts each once."""
    _test_search_fanout_stop_after_shard_oom_warnings(
        Env(protocol=3, moduleArgs='WORKERS 1'))


def _test_search_reducer_and_reply_stop(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    shard_docs = [sorted(env.getConnection(i).execute_command('KEYS', 'doc*'))
                  for i in range(1, env.shardsCount + 1)]
    k = 5
    try:
        for timeout_policy, oom_policy in itertools.product(TIMEOUT_POLICIES, OOM_POLICIES):
            set_policies(env, timeout_policy, oom_policy)
            case = (timeout_policy, oom_policy)

            # Pressure appears while the first shard reply is merged: the read after that reply
            # stops the reducer, which keeps that shard's documents.
            errors, warnings = coord_oom_counters(coord)
            res = stopped_at_reducer_pause(env, coord, SEARCH, 1)
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings), message=case)
            elif oom_policy == 'return':
                env.assertContains(sorted(search_ids(env, res)), shard_docs, message=(case, res))
                if env.protocol == 3:
                    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=(case, res))
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1), message=case)
            else:
                env.assertEqual(len(search_ids(env, res)), N_DOCS, message=(case, res))
            expect_clean_end(env, coord)

            if oom_policy == 'fail':
                # FAIL never truncates a reply: the reply callback decides before its first byte.
                continue

            # Pressure appears after the merge, which read the request's checkpoint counter once per
            # row: the interval puts the read on the k-th reply row, which it stops before.
            errors, warnings = coord_oom_counters(coord)
            res = stopped_at_reducer_pause(env, coord, SEARCH, PAUSE_AFTER_LAST_RESULT, N_DOCS + k)
            stopped = oom_policy == 'return'
            env.assertEqual(len(search_ids(env, res)), k - 1 if stopped else N_DOCS,
                            message=(case, res))
            if env.protocol == 3:
                env.assertEqual(res['total_results'], N_DOCS, message=(case, res))
                env.assertEqual(res['warning'], [COORD_OOM_WARNING] if stopped else [],
                                message=(case, res))
            else:
                env.assertEqual(res[0], N_DOCS, message=(case, res))
            env.assertEqual(coord_oom_counters(coord), (errors, warnings + stopped), message=case)
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_search_reducer_and_reply_stop_resp3():
    """Memory read once per shard reply but the last while the coordinator merges FT.SEARCH replies:
    a stop replies what the merge holds with the coordinator OOM warning, or the OOM error under
    ON_OOM FAIL. Memory read while replying (every read interval rows): under ON_OOM RETURN a stop
    ends the results early with the warning. Under every timeout policy."""
    _test_search_reducer_and_reply_stop(Env(protocol=3))


def _test_search_short_reply_reads_memory(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    # A page past the last result has no row at all.
    empty_page = SEARCH[:5] + (N_DOCS, 10) + SEARCH[7:]
    profile_empty_page = PROFILE_SEARCH[:7] + (N_DOCS, 10) + PROFILE_SEARCH[9:]
    allShards_change_oom_policy(env, 'fail')
    try:
        for query in (SEARCH, empty_page, PROFILE_SEARCH, profile_empty_page):
            errors, warnings = coord_oom_counters(coord)
            # Pressure appears after the reducer's last read and before the reply, whose rows are
            # fewer than the read interval.
            res = stopped_at_reducer_pause(env, coord, query, PAUSE_AFTER_LAST_RESULT)
            # FAIL cannot fail once a reply byte is out, so the reply callback reads first.
            env.assertTrue(isinstance(res, ResponseError), message=(query, res))
            env.assertContains(OOM_QUERY_ERROR, str(res), message=query)
            env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings), message=query)
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


def _test_search_merge_reads_memory_within_a_reply(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    interval = 3
    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            errors, warnings = coord_oom_counters(coord)
            # Pressure appears once the merge has started on the first shard reply.
            res = stopped_at_reducer_pause(env, coord, SEARCH, 1, interval)
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=res)
                env.assertContains(OOM_QUERY_ERROR, str(res))
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings))
            else:
                # The read on the interval-th row stops the merge before that row.
                env.assertEqual(len(search_ids(env, res)), interval - 1, message=res)
                if env.protocol == 3:
                    env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_search_merge_reads_memory_within_a_reply_resp3():
    """The coordinator FT.SEARCH merge reads memory every `QUERY_MEMORY_RATIO_READ_INTERVAL` rows
    within a shard reply, not only after it: pressure during the first reply stops the merge
    there, with the rows merged so far and the coordinator OOM warning (ON_OOM RETURN) or the OOM
    error (ON_OOM FAIL)."""
    _test_search_merge_reads_memory_within_a_reply(Env(protocol=3))


def merged_rows(res, protocol):
    if protocol == 3:
        return res['Results']['results'] if 'Results' in res else res['results']
    return (res[0] if isinstance(res[0], list) else res)[1:]


def _test_search_merge_stop_shapes(env):
    """The merge's row checks under the reply shapes with their own merge code: SORTBY (sort keys,
    bounded heap), KNN (a K-bounded heap flushed after the merge) and FT.PROFILE. Pressure appears
    once the reducer starts, so the read on the interval-th merged row stops it."""
    skipIfNoEnableAssert(env)
    create_index(env)
    env.expect('FT.CREATE', 'vidx', 'PREFIX', 1, 'v:', 'SCHEMA', 'v', 'VECTOR', 'FLAT', 6, 'TYPE',
               'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'v:{i}', 'v', np.array([i, i], dtype=np.float32).tobytes())
    blob = np.array([0, 0], dtype=np.float32).tobytes()
    coord = env.getConnection(1)
    interval = 3
    queries = {
        'sortby': ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'n', 'ASC', 'LIMIT', 0, N_DOCS,
                   'TIMEOUT', 100000),
        'knn': ('FT.SEARCH', 'vidx', f'*=>[KNN {N_DOCS} @v $b]', 'PARAMS', 2, 'b', blob,
                'NOCONTENT', 'LIMIT', 0, N_DOCS, 'DIALECT', 2, 'TIMEOUT', 100000),
        'profile': ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'NOCONTENT', 'LIMIT', 0, N_DOCS,
                    'TIMEOUT', 100000),
    }
    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            for name, query in queries.items():
                case = (name, oom_policy)
                errors, warnings = coord_oom_counters(coord)
                sync_point(coord, 'CLEAR')
                sync_point(coord, 'ARM', 'BeforeCoordReducerClaim')
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', interval)
                try:
                    thread, result = run_in_thread(coord, query)
                    wait_for_sync_point(coord, 'BeforeCoordReducerClaim')
                    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
                    sync_point(coord, 'SIGNAL', 'BeforeCoordReducerClaim')
                    thread.join(timeout=30)
                    env.assertFalse(thread.is_alive(), message=case)
                finally:
                    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                    sync_point(coord, 'CLEAR')
                res = result[0]
                if oom_policy == 'fail':
                    env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                    env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                    env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings), message=case)
                    expect_clean_end(env, coord)
                    continue
                rows = merged_rows(res, env.protocol)
                env.assertEqual(len(rows), interval - 1, message=(case, res))
                if name == 'sortby' and env.protocol == 3:
                    ns = [int(r['id'][3:]) for r in rows]
                    env.assertEqual(ns, sorted(ns), message=(case, res))
                if env.protocol == 3:
                    body = res['Results'] if name == 'profile' else res
                    env.assertEqual(body['warning'], [COORD_OOM_WARNING], message=(case, res))
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1), message=case)
                expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_search_merge_stop_shapes_resp3():
    """See `_test_search_merge_stop_shapes`; ON_OOM RETURN replies the merged rows (SORTBY in
    order) with the coordinator OOM warning, ON_OOM FAIL the OOM error."""
    _test_search_merge_stop_shapes(Env(protocol=3))


@skip(cluster=False)
def test_search_short_reply_reads_memory_resp3():
    """Under ON_OOM FAIL the coordinator FT.SEARCH and FT.PROFILE SEARCH reply callback reads
    memory before its first byte, so pressure that appears after the merge fails even a reply
    shorter than the read interval, or one with no row, with the OOM error."""
    _test_search_short_reply_reads_memory(Env(protocol=3))


@skip(cluster=False)
def test_search_fanout_stop_then_timeout():
    """A fan-out stopped for memory still waits for its last shard reply; a blocked-client timeout
    that fires meanwhile owns the reply: FT.SEARCH replies once, with the timeout error (ON_TIMEOUT
    FAIL) or the timeout's partial result and warning (RETURN-STRICT), and releases its blocked
    client. Under ON_OOM RETURN the stop's warning stays next to the timeout's. The remote shards are held before their first read so the timer
    fires first."""
    # Workers run the shard queries, so a parked shard still answers SYNC_POINT.
    env = Env(protocol=3, moduleArgs='WORKERS 1')
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    remote_shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    query = ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, N_DOCS, 'TIMEOUT', 300)
    try:
        for timeout_policy, oom_policy in itertools.product(('FAIL', 'RETURN-STRICT'),
                                                            ('return', 'fail')):
            case = (timeout_policy, oom_policy)
            set_policies(env, timeout_policy, oom_policy)
            # The held shards run without a timer of their own, which would release them.
            for shard in remote_shards:
                shard.execute_command(config_cmd(), 'SET', 'ON_TIMEOUT', 'RETURN')
            for shard in remote_shards:
                sync_point(shard, 'CLEAR')
                sync_point(shard, 'ARM', 'BeforeFirstRead')
            sync_point(coord, 'CLEAR')
            sync_point(coord, 'ARM', 'BeforeCoordFanout')
            try:
                thread, result = run_in_thread(coord, query)
                wait_for_sync_point(coord, 'BeforeCoordFanout')
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
                sync_point(coord, 'SIGNAL', 'BeforeCoordFanout')
                for shard in remote_shards:
                    wait_for_sync_point(shard, 'BeforeFirstRead')
                # The timer fires while the remote shards are held.
                thread.join(timeout=30)
                env.assertFalse(thread.is_alive(), message=case)
            finally:
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                sync_point(coord, 'CLEAR')
                for shard in remote_shards:
                    sync_point(shard, 'SIGNAL', 'BeforeFirstRead')
                    sync_point(shard, 'CLEAR')
            res = result[0]
            if timeout_policy == 'RETURN-STRICT' and oom_policy == 'fail':
                # Shard 1 shares the forced ratio and fails its own query; the timeout's reply is
                # that shard error.
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=(case, res))
            elif timeout_policy == 'FAIL':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains('Timeout limit was reached', str(res), message=(case, res))
            else:
                # Every reply was discarded by the stop.
                env.assertFalse(isinstance(res, Exception), message=(case, res))
                env.assertEqual(search_ids(env, res), [], message=(case, res))
                env.assertEqual(res['warning'], ['Timeout limit was reached', COORD_OOM_WARNING],
                                message=(case, res))
            wait_for_condition(
                lambda: (coord.execute_command('INFO', 'CLIENTS')['blocked_clients'] == 0, {}),
                'Timeout waiting for the blocked client to be released')
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


AGGREGATE = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'TIMEOUT', 100000)


def aggregate_rows(env, res):
    return res['results'] if env.protocol == 3 else res[1:]


def stopped_at_first_read(env, coord, query, read_interval=None):
    """Runs `query` on the coordinator with memory forced over the limit after the entry guard,
    before its pipeline fetches the first shard reply, so its memory read before that fetch stops
    it. Shard 1 shares the forced ratio, so the outcome alone does not prove where the stop came
    from; the FT.SEARCH tests above place the pressure precisely. A `read_interval` also sets the
    checkpoints' read interval with the pressure, so only exact memory reads see it."""
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeRPNetNext')
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeRPNetNext')
        if read_interval is not None:
            coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', read_interval)
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
        sync_point(coord, 'SIGNAL', 'BeforeRPNetNext')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        sync_point(coord, 'CLEAR')
    return result[0] if result else None


def _test_aggregate_stream_stop(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    try:
        for query in (AGGREGATE, AGGREGATE + ('WITHCURSOR', 'COUNT', 5)):
            for timeout_policy in TIMEOUT_POLICIES:
                for oom_policy in OOM_POLICIES:
                    set_policies(env, timeout_policy, oom_policy)
                    case = ('WITHCURSOR' in query, timeout_policy, oom_policy)
                    errors, warnings = coord_oom_counters(coord)
                    res = stopped_at_first_read(env, coord, query)
                    if 'WITHCURSOR' in query and not isinstance(res, ResponseError):
                        # A stopped read ends the cursor.
                        res, cursor = res
                        if oom_policy == 'return':
                            env.assertEqual(cursor, 0, message=case)
                    if oom_policy == 'fail':
                        env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                        env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                        env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings),
                                        message=case)
                    elif oom_policy == 'return':
                        # Shard 1 shares the forced ratio, so the stop may also come from its
                        # reply; only the rows taken before the stop are replied.
                        env.assertLessEqual(len(aggregate_rows(env, res)), N_DOCS,
                                            message=(case, res))
                        env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1),
                                        message=case)
                        if env.protocol == 3:
                            env.assertContains(COORD_OOM_WARNING, res['warning'],
                                               message=(case, res))
                    else:
                        env.assertEqual(len(aggregate_rows(env, res)),
                                        5 if 'WITHCURSOR' in query else N_DOCS,
                                        message=(case, res))
                    expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_aggregate_stream_stop_resp3():
    """The coordinator FT.AGGREGATE reads memory once per shard reply it takes from the channel (and
    the IO thread once per reply before resending): a stop ends the stream, as a timeout does, and the reply is the
    rows already taken with the coordinator OOM warning, or the OOM error under ON_OOM FAIL.
    With and without WITHCURSOR, under every timeout policy. WITHCOUNT is not covered here: its
    deferred pipeline never parked at the sync point used to place the pressure."""
    _test_aggregate_stream_stop(Env(protocol=3))


@skip(cluster=False)
def test_aggregate_stream_stop_resp2():
    """As the RESP3 case; RESP2 has no warning channel."""
    _test_aggregate_stream_stop(Env(protocol=2))


@skip(cluster=False)
def test_aggregate_profile_stops_with_its_profile():
    """FT.PROFILE AGGREGATE reads memory before each shard reply as FT.AGGREGATE does: under
    pressure it stops, and still replies the rows taken, the coordinator OOM warning and the
    profile, as its drain ends on the stop."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    res = stopped_at_first_read(env, coord, ('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*',
                                             'LOAD', 1, '@n'))
    env.assertFalse(isinstance(res, Exception), message=res)
    env.assertLess(len(res['Results']['results']), N_DOCS, message=res)
    env.assertContains(COORD_OOM_WARNING, res['Results']['warning'], message=res)
    env.assertContains('Coordinator', res['Profile'], message=res)
    env.assertEqual(cursor_count(env, 'idx'), 0)
    expect_clean_end(env, coord)


def cursor_count(env, index):
    """Live cursors of `index` on every shard, the coordinator's included."""
    return sum(to_dict(to_dict(env.getConnection(i).execute_command('FT.INFO', index))
                       ['cursor_stats'])['index_total'] for i in range(1, env.shardsCount + 1))


@skip(cluster=False)
def test_aggregate_stream_io_thread_stops_resending():
    """Without a cursor the IO thread resends every shard's cursor read as soon as a reply lands.
    Pressure seen by the IO thread while the coordinator pipeline has not read yet stops the
    resends: the shards' cursors are deleted before the pipeline reads, and the reply misses the
    chunks never read, with the coordinator OOM warning."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    # More than one shard cursor chunk on every shard.
    n_docs = 2000 * env.shardsCount
    env.expect('FT.CREATE', 'big', 'PREFIX', 1, 'big:', 'SCHEMA', 'n', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    pipe = conn.pipeline(transaction=False)
    for i in range(n_docs):
        pipe.execute_command('HSET', f'big:{i}', 'n', i)
    pipe.execute()
    coord = env.getConnection(1)
    query = ('FT.AGGREGATE', 'big', '*', 'LOAD', 1, '@n', 'TIMEOUT', 100000)
    errors, warnings = coord_oom_counters(coord)
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeRPNetNext')
    sync_point(coord, 'ARM', 'BeforeCursorResendCheckpoint')
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeRPNetNext')
        wait_for_sync_point(coord, 'BeforeCursorResendCheckpoint')
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
        sync_point(coord, 'SIGNAL', 'BeforeCursorResendCheckpoint')
        # Resending would instead read every chunk into the channel before the cursors end.
        wait_for_condition(lambda: (cursor_count(env, 'big') == 0, {}),
                           'Timeout waiting for the shard cursors to end')
        sync_point(coord, 'SIGNAL', 'BeforeRPNetNext')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        sync_point(coord, 'CLEAR')
    res = result[0]
    env.assertFalse(isinstance(res, Exception), message=res)
    env.assertLess(len(res['results']), n_docs)
    env.assertContains(COORD_OOM_WARNING, res['warning'], message=res['warning'])
    env.assertEqual(coord_oom_counters(coord)[0], errors)
    env.assertGreater(coord_oom_counters(coord)[1], warnings)
    expect_clean_end(env, coord)


def _test_aggregate_withcount_reader_stop(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    query = ('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n', 'TIMEOUT', 100000)
    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            errors, warnings = coord_oom_counters(coord)
            # Every shard answers in one chunk, so the IO thread never reads: the stop is the
            # pipeline's read before its first fetch.
            res = stopped_at_first_read(env, coord, query)
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=res)
                env.assertContains(OOM_QUERY_ERROR, str(res))
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings))
            else:
                # The stop before the first fetch ends the stream, as a timeout there would.
                env.assertLessEqual(len(aggregate_rows(env, res)), N_DOCS, message=res)
                if env.protocol == 3:
                    env.assertContains(COORD_OOM_WARNING, res['warning'], message=res)
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))
            env.assertEqual(cursor_count(env, 'idx'), 0, message=oom_policy)
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_aggregate_withcount_reader_stop_resp3():
    """The WITHCOUNT pipeline reads memory before each fetch of a shard reply: a stop there replies
    the coordinator OOM warning (ON_OOM RETURN) or the OOM error (ON_OOM FAIL), counts it, and
    leaves no shard cursor."""
    _test_aggregate_withcount_reader_stop(Env(protocol=3))


def _test_aggregate_withcount_zero_row_pager_io_thread_stop(env, oom_policy):
    skipIfNoEnableAssert(env)
    # More than one shard cursor chunk on every shard, so first replies are resent.
    n_docs = 2000 * env.shardsCount
    env.expect('FT.CREATE', 'big', 'PREFIX', 1, 'big:', 'SCHEMA', 'n', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    pipe = conn.pipeline(transaction=False)
    for i in range(n_docs):
        pipe.execute_command('HSET', f'big:{i}', 'n', i)
    pipe.execute()
    coord = env.getConnection(1)
    # The pager reads no row, so only the worker's publication of the IO thread's stop can fail it.
    query = ('FT.AGGREGATE', 'big', '*', 'WITHCOUNT', 'LIMIT', 0, 0, 'TIMEOUT', 100000)
    allShards_change_oom_policy(env, oom_policy)
    errors, warnings = coord_oom_counters(coord)
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeCursorResendCheckpoint')
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeCursorResendCheckpoint')
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
        sync_point(coord, 'SIGNAL', 'BeforeCursorResendCheckpoint')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        sync_point(coord, 'CLEAR')
        allShards_change_oom_policy(env, 'return')
    res = result[0]
    if oom_policy == 'fail':
        env.assertTrue(isinstance(res, ResponseError), message=res)
        env.assertContains(OOM_QUERY_ERROR, str(res))
        env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings))
    else:
        env.assertFalse(isinstance(res, Exception), message=res)
        env.assertContains(COORD_OOM_WARNING, res['warning'], message=res)
        env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))
    wait_for_condition(lambda: (cursor_count(env, 'big') == 0, {}),
                       'Timeout waiting for the shard cursors to end')
    expect_clean_end(env, coord)


@skip(cluster=False)
def test_aggregate_withcount_zero_row_pager_io_thread_stop_fail():
    """An IO-thread memory stop on `WITHCOUNT LIMIT 0 0`, whose pager never reads the iterator,
    still fails the query with the OOM error under ON_OOM FAIL."""
    _test_aggregate_withcount_zero_row_pager_io_thread_stop(
        Env(protocol=3, moduleArgs='WORKERS 1'), 'fail')


@skip(cluster=False)
def test_aggregate_withcount_zero_row_pager_io_thread_stop_return():
    """As the FAIL case; under ON_OOM RETURN the reply carries the coordinator OOM warning."""
    _test_aggregate_withcount_zero_row_pager_io_thread_stop(
        Env(protocol=3, moduleArgs='WORKERS 1'), 'return')


def _test_aggregate_withcount_withcursor_stop(env, oom_policy):
    # A user cursor reads shard chunks on FT.CURSOR READ and never resends, so the IO thread's
    # per-reply checkpoint does not run for it: the stop comes from the coordinator's read.
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    n_docs = 2000 * env.shardsCount
    env.expect('FT.CREATE', 'big', 'PREFIX', 1, 'big:', 'SCHEMA', 'n', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    pipe = conn.pipeline(transaction=False)
    for i in range(n_docs):
        pipe.execute_command('HSET', f'big:{i}', 'n', i)
    pipe.execute()
    coord = env.getConnection(1)
    query = ('FT.AGGREGATE', 'big', '*', 'WITHCOUNT', 'LOAD', 1, '@n', 'TIMEOUT', 100000,
             'WITHCURSOR', 'COUNT', 100)
    allShards_change_oom_policy(env, oom_policy)
    errors, warnings = coord_oom_counters(coord)
    try:
        res = stopped_at_first_read(env, coord, query)
    finally:
        allShards_change_oom_policy(env, 'return')
    if oom_policy == 'fail':
        # The first chunk of the stopped request is the error: no rows and no cursor id.
        env.assertTrue(isinstance(res, ResponseError), message=res)
        env.assertContains(OOM_QUERY_ERROR, str(res))
        env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings))
    else:
        # The stop ends the cursor in its first chunk: the warning and cursor id 0, which leaves
        # no coordinator cursor to read.
        env.assertFalse(isinstance(res, Exception), message=res)
        reply, cursor = res
        env.assertEqual(cursor, 0, message=res)
        env.assertLess(len(reply['results']), n_docs)
        env.assertContains(COORD_OOM_WARNING, reply['warning'], message=reply)
        env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))
    wait_for_condition(lambda: (cursor_count(env, 'big') == 0, {}),
                       'Timeout waiting for the shard and coordinator cursors to end')
    expect_clean_end(env, coord)


@skip(cluster=False)
def test_aggregate_withcount_withcursor_stop_fail():
    """A coordinator memory stop on `WITHCOUNT ... WITHCURSOR`, found before the first shard
    read, fails the query with the OOM error under ON_OOM FAIL and leaves no cursor."""
    _test_aggregate_withcount_withcursor_stop(
        Env(protocol=3, moduleArgs='WORKERS 1'), 'fail')


@skip(cluster=False)
def test_aggregate_withcount_withcursor_stop_return():
    """As the FAIL case; under ON_OOM RETURN the first chunk carries the coordinator OOM warning
    and cursor id 0."""
    _test_aggregate_withcount_withcursor_stop(
        Env(protocol=3, moduleArgs='WORKERS 1'), 'return')


def _test_cursor_read_stop(env):
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    first_chunk = 5
    try:
        for timeout_policy in TIMEOUT_POLICIES:
            for oom_policy in ('return', 'fail'):
                set_policies(env, timeout_policy, oom_policy)
                case = (timeout_policy, oom_policy)
                # The first chunk runs without pressure and leaves a live coordinator cursor.
                reply, cursor = coord.execute_command(*AGGREGATE, 'WITHCURSOR', 'COUNT', first_chunk)
                env.assertNotEqual(cursor, 0, message=case)
                env.assertEqual(len(aggregate_rows(env, reply)), first_chunk, message=case)
                errors, warnings = coord_oom_counters(coord)
                # Reading every remaining row needs a shard reply beyond the buffered one, so the
                # memory read before that fetch stops the read.
                res = stopped_at_first_read(
                    env, coord, ('FT.CURSOR', 'READ', 'idx', cursor, 'COUNT', N_DOCS))
                if oom_policy == 'fail':
                    env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                    env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                    env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings),
                                    message=case)
                else:
                    env.assertFalse(isinstance(res, Exception), message=(case, res))
                    reply, cursor = res
                    # A stopped read ends the cursor.
                    env.assertEqual(cursor, 0, message=(case, res))
                    env.assertLess(len(aggregate_rows(env, reply)), N_DOCS - first_chunk,
                                   message=(case, res))
                    if env.protocol == 3:
                        env.assertContains(COORD_OOM_WARNING, reply['warning'],
                                           message=(case, res))
                    env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1),
                                    message=case)
                wait_for_condition(lambda: (cursor_count(env, 'idx') == 0, {}),
                                   'Timeout waiting for the shard and coordinator cursors to end')
                expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_cursor_read_stop_resp3():
    """A memory stop found by a later FT.CURSOR READ on an existing coordinator cursor, not by the
    FT.AGGREGATE that created it, ends the cursor: the read replies the rows it already took with
    the coordinator OOM warning and cursor id 0, or the OOM error under ON_OOM FAIL, counts the
    outcome once, and leaves no shard or coordinator cursor."""
    _test_cursor_read_stop(Env(protocol=3))


@skip(cluster=False)
def test_timeout_owned_reduction_after_shard_warning_and_oom_stop():
    """A shard warning is retained, the coordinator then stops for memory, and the RETURN-STRICT
    timeout fires before the background reducer claims: the timeout callback owns the reply, which
    keeps every distinct warning, the retained shard warning, the coordinator's stop and the
    timeout. Without the coordinator's stop the reply keeps the shard warning alone, as it always
    has."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    remote_shards = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]

    def arm_remote_shards():
        for conn in remote_shards:
            conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)

    def reset_all():
        run_command_on_all_shards(env, debug_cmd(), 'MEMORY_PRESSURE', 'RESET')

    try:
        set_policies(env, 'RETURN-STRICT', 'return')
        # Only the fan-out's reads are counted: the reducer's and the reply's never run here, as
        # the timeout callback takes reduction before the held reducer.
        arm_remote_shards()
        try:
            last_reply_read = last_fanout_reply_read(coord, SEARCH)
        finally:
            reset_all()

        # Without a coordinator stop the shard warning stands in for the timeout warning.
        for coord_stops, expected in (
                (False, [SHARD_OOM_WARNING]),
                (True, ['Timeout limit was reached', SHARD_OOM_WARNING, COORD_OOM_WARNING])):
            arm_remote_shards()
            if coord_stops:
                coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', last_reply_read)
            # Hold the background reducer, then fire the timeout so the callback claims first.
            sync_point(coord, 'CLEAR')
            sync_point(coord, 'ARM', 'BeforeCoordReducerClaim')
            try:
                thread, result = run_in_thread(coord, SEARCH)
                wait_for_sync_point(coord, 'BeforeCoordReducerClaim')
                env.assertEqual(unblock_search_by_timeout(coord), 1, message=coord_stops)
                thread.join(timeout=30)
                env.assertFalse(thread.is_alive())
            finally:
                reset_all()
                sync_point(coord, 'SIGNAL', 'BeforeCoordReducerClaim')
                sync_point(coord, 'CLEAR')
            res = result[0]
            env.assertFalse(isinstance(res, Exception), message=(coord_stops, res))
            env.assertEqual(res['warning'], expected, message=(coord_stops, res))
            wait_for_condition(
                lambda: (coord.execute_command('INFO', 'CLIENTS')['blocked_clients'] == 0, {}),
                'Timeout waiting for the blocked client to be released')
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_timeout_after_reducer_claim_beats_the_fanout_oom_stop():
    """The fan-out recorded an OOM stop under ON_OOM FAIL, the background reducer claims reduction
    and is held there, and the RETURN-STRICT timeout fires meanwhile: the timeout callback owns the
    reply, so it replies the timeout's partial result and warning, not the OOM error the reducer
    would map from the stop. The reducer is held until the timeout fires (the pause spins on the
    blocked-client timeout flag)."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    try:
        set_policies(env, 'RETURN-STRICT', 'fail')
        last_reply_read = last_fanout_reply_read(coord, SEARCH)
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', last_reply_read)
        sync_point(coord, 'CLEAR')
        pause = (debug_cmd(), 'QUERY_CONTROLLER')
        coord.execute_command(*pause, 'SET_PAUSE_BEFORE_REDUCE', PAUSE_BEFORE_REDUCER_INIT)
        try:
            thread, result = run_in_thread(coord, SEARCH)
            wait_for_condition(
                lambda: (coord.execute_command(*pause, 'GET_IS_COORD_REDUCE_PAUSED') == 1, {}),
                'Timeout waiting for the reducer to pause after its claim')
            env.assertEqual(unblock_search_by_timeout(coord), 1)
            thread.join(timeout=30)
            env.assertFalse(thread.is_alive())
        finally:
            coord.execute_command(*pause, 'SET_PAUSE_BEFORE_REDUCE', NO_PAUSE)
            coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        res = result[0]
        env.assertFalse(isinstance(res, Exception), message=res)
        env.assertEqual(res['warning'], ['Timeout limit was reached'], message=res)
        wait_for_condition(
            lambda: (coord.execute_command('INFO', 'CLIENTS')['blocked_clients'] == 0, {}),
            'Timeout waiting for the blocked client to be released')
        expect_clean_end(env, coord)
    finally:
        reset_policies(env)


TIMEOUT_WARNING = 'Timeout limit was reached'


@skip(cluster=False)
def test_search_mixed_shard_stops_follow_the_stop_precedence():
    """One shard stops for memory (pressure on its process only) while another shard times out
    (FORCE_TIMEOUT on its process only; the stopped shard never reaches its pipeline). An error
    beats a warning, and between two errors the OOM one wins whichever shard replies first. The
    coordinator has no timeout of its own, so it never owns the reply."""
    env = Env(protocol=3, moduleArgs='WORKERS 0')
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    stopped_shard = env.getConnection(2)
    timed_out_shard = env.getConnection(3)
    query = ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, N_DOCS, 'TIMEOUT', 0)
    try:
        for timeout_policy, oom_policy in itertools.product(('RETURN', 'FAIL'), ('return', 'fail')):
            case = (timeout_policy, oom_policy)
            set_policies(env, timeout_policy, oom_policy)
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)
            timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', 1)
            try:
                try:
                    res = coord.execute_command(*query)
                except ResponseError as e:
                    res = e
            finally:
                stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'RESET')
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
            elif timeout_policy == 'FAIL':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(TIMEOUT_WARNING, str(res), message=case)
            else:
                env.assertFalse(isinstance(res, Exception), message=(case, res))
                env.assertContains(TIMEOUT_WARNING, res['warning'], message=(case, res))
                env.assertContains(SHARD_OOM_WARNING, res['warning'], message=(case, res))
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


def run_with_shard_replies_queued(coord, query, num_shards):
    """Runs `query` on the coordinator, holding its pipeline until every shard's reply is queued,
    so that the order of the shards' replies cannot matter. Returns the reply or the error."""
    sync_point(coord, 'CLEAR')
    sync_point(coord, 'ARM', 'BeforeRPNetNext')
    # A 1 ms auto-release makes the point a counter of queued shard replies.
    sync_point(coord, 'ARM', 'ShardReplyQueued', 1)
    try:
        thread, result = run_in_thread(coord, query)
        wait_for_sync_point(coord, 'BeforeRPNetNext')
        wait_for_condition(
            lambda: (sync_point(coord, 'HIT_COUNT', 'ShardReplyQueued') >= num_shards, {}),
            'Timeout waiting for every shard reply to be queued')
        sync_point(coord, 'SIGNAL', 'BeforeRPNetNext')
        thread.join(timeout=30)
    finally:
        sync_point(coord, 'CLEAR')
    return result[0]


@skip(cluster=False)
def test_aggregate_mixed_shard_stops_follow_the_stop_precedence():
    """One shard stops for memory (pressure on its process only) while another shard times out
    (FORCE_TIMEOUT on its process only; the stopped shard never reaches its pipeline). An error
    beats a warning, and between two errors the OOM one wins whichever shard replies first. The
    timeout is forced per process because TIMEOUT_AFTER_N hits every shard and is refused for the
    coordinator's cursor-based shard queries under ON_TIMEOUT FAIL. The coordinator has no timeout
    of its own, so it never owns the reply."""
    env = Env(protocol=3, moduleArgs='WORKERS 0')
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    stopped_shard = env.getConnection(2)
    timed_out_shard = env.getConnection(3)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'TIMEOUT', 0)
    try:
        for timeout_policy, oom_policy in itertools.product(('RETURN', 'FAIL'), ('return', 'fail')):
            case = (timeout_policy, oom_policy)
            set_policies(env, timeout_policy, oom_policy)
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)
            timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', 1)
            try:
                res = run_with_shard_replies_queued(coord, query, env.shardsCount)
            finally:
                stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'RESET')
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
            elif timeout_policy == 'FAIL':
                env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                env.assertContains(TIMEOUT_WARNING, str(res), message=case)
            else:
                env.assertFalse(isinstance(res, Exception), message=(case, res))
                env.assertContains(TIMEOUT_WARNING, res['warning'], message=(case, res))
                env.assertContains(COORD_OOM_WARNING, res['warning'], message=(case, res))
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_aggregate_shard_oom_read_before_a_shard_timeout_still_counts():
    """A shard timeout is judged against every shard reply received, also one the pipeline already
    read: the stopped shard's OOM reply is read while the timed-out shard is still paused, and the
    timeout read later still outranks under ON_OOM FAIL and keeps the OOM warning under RETURN.
    The stopped shard runs under ON_OOM RETURN, so its reply is a warning the pipeline reads past
    rather than an error that would end the request at once."""
    # Workers run the shard queries, so the timed-out shard can be held without holding the
    # coordinator.
    env = Env(protocol=3, moduleArgs='WORKERS 1')
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    stopped_shard = env.getConnection(2)
    timed_out_shard = env.getConnection(3)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'TIMEOUT', 0)
    try:
        for oom_policy in ('return', 'fail'):
            set_policies(env, 'RETURN', oom_policy)
            shard_change_oom_policy(env, 2, 'return')
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)
            timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', 1)
            sync_point(coord, 'CLEAR')
            sync_point(timed_out_shard, 'CLEAR')
            # A 1 ms auto-release makes the point a counter of queued shard replies.
            sync_point(coord, 'ARM', 'ShardReplyQueued', 1)
            # Holds the timed-out shard's reply until the other two were queued and read.
            sync_point(timed_out_shard, 'ARM', 'BeforeFirstRead')
            try:
                thread, result = run_in_thread(coord, query)
                wait_for_condition(
                    lambda: (sync_point(coord, 'HIT_COUNT', 'ShardReplyQueued') >= 2, {}),
                    'Timeout waiting for the other shard replies to be queued')
                env.assertEqual(sync_point(coord, 'HIT_COUNT', 'ShardReplyQueued'), 2)
                sync_point(timed_out_shard, 'SIGNAL', 'BeforeFirstRead')
                thread.join(timeout=30)
                env.assertFalse(thread.is_alive())
            finally:
                sync_point(timed_out_shard, 'SIGNAL', 'BeforeFirstRead')
                sync_point(timed_out_shard, 'CLEAR')
                sync_point(coord, 'CLEAR')
                stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'RESET')
            res = result[0]
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=(oom_policy, res))
                env.assertContains(OOM_QUERY_ERROR, str(res), message=oom_policy)
            else:
                env.assertFalse(isinstance(res, Exception), message=(oom_policy, res))
                env.assertContains(TIMEOUT_WARNING, res['warning'], message=(oom_policy, res))
                env.assertContains(COORD_OOM_WARNING, res['warning'], message=(oom_policy, res))
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_aggregate_cursor_shard_oom_warns_in_the_read_that_read_it():
    """A shard's OOM warning is per chunk, as on a shard: under ON_OOM RETURN the cursor read that
    reads the stopped shard's reply carries it, and a shard timeout in a later read keeps only
    its timeout warning."""
    # Workers run the shard queries, so shard 1 can be held without holding the coordinator.
    env = Env(protocol=3, moduleArgs='WORKERS 1')
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    stopped_shard = env.getConnection(2)
    timed_out_shard = env.getConnection(3)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'TIMEOUT', 0)
    try:
        set_policies(env, 'RETURN', 'return')
        # The stopped shard's checkpoint calls for one query, so it can stop halfway with rows.
        stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', 1)
        stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1 << 40)
        try:
            coord.execute_command(*query)
            shard_calls = stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]
        finally:
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')

        def stop_halfway():
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', 1)
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', shard_calls // 2)

        stop_halfway()
        try:
            res = coord.execute_command(*query)
        finally:
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        # The first read takes every row of shard 1 and of the stopped shard, and none of the held
        # timed-out shard.
        first_read = len(aggregate_rows(env, res)) - timed_out_shard.execute_command('DBSIZE')
        env.assertGreater(first_read - coord.execute_command('DBSIZE'), 0, message=shard_calls)

        stop_halfway()
        timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', 1)
        sync_point(coord, 'CLEAR')
        sync_point(timed_out_shard, 'CLEAR')
        # Shard 1 is held until the stopped shard's reply is queued, so the first read pops that
        # reply first and moves past it to shard 1's rows: the reply a read pops last is released,
        # with its warnings, only by the next read.
        sync_point(coord, 'ARM', 'BeforeFirstRead')
        sync_point(coord, 'ARM', 'ShardReplyQueued', 1)
        # The timed-out shard is held until the first read has ended.
        sync_point(timed_out_shard, 'ARM', 'BeforeFirstRead')
        try:
            thread, result = run_in_thread(
                coord, query + ('WITHCURSOR', 'COUNT', first_read))
            wait_for_sync_point(coord, 'BeforeFirstRead')
            wait_for_sync_point(timed_out_shard, 'BeforeFirstRead')
            wait_for_condition(
                lambda: (sync_point(coord, 'HIT_COUNT', 'ShardReplyQueued') >= 1, {}),
                'Timeout waiting for the stopped shard reply to be queued')
            sync_point(coord, 'SIGNAL', 'BeforeFirstRead')
            thread.join(timeout=30)
            env.assertFalse(thread.is_alive())
            env.assertEqual(sync_point(coord, 'HIT_COUNT', 'ShardReplyQueued'), 2)
            reply, cursor = result[0]
            env.assertEqual(len(aggregate_rows(env, reply)), first_read, message=reply)
            env.assertEqual(reply['warning'], [COORD_OOM_WARNING], message=reply)
            env.assertNotEqual(cursor, 0)
            errors, warnings = coord_oom_counters(coord)
            sync_point(timed_out_shard, 'SIGNAL', 'BeforeFirstRead')
            reply, cursor = coord.execute_command('FT.CURSOR', 'READ', 'idx', cursor)
        finally:
            sync_point(timed_out_shard, 'SIGNAL', 'BeforeFirstRead')
            sync_point(timed_out_shard, 'CLEAR')
            sync_point(coord, 'CLEAR')
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
            timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'RESET')
        env.assertEqual(reply['warning'], [TIMEOUT_WARNING], message=reply)
        env.assertEqual(coord_oom_counters(coord), (errors, warnings))
        if cursor:
            coord.execute_command('FT.CURSOR', 'DEL', 'idx', cursor)
        wait_for_condition(lambda: (cursor_count(env, 'idx') == 0, {}),
                           'Timeout waiting for the shard and coordinator cursors to end')
        expect_clean_end(env, coord)
    finally:
        reset_policies(env)


@skip(cluster=False)
def test_profile_aggregate_mixed_shard_stops_keep_both_warnings():
    """A profiled shard reply nests its warnings in the `results` map, so a shard timeout read
    before the queued reply of the shard that stopped for memory must still keep that shard's OOM
    warning next to the timeout one."""
    env = Env(protocol=3, moduleArgs='WORKERS 0')
    skipIfNoEnableAssert(env)
    if env.shardsCount < 3:
        env.skip()
    create_index(env)
    coord = env.getConnection(1)
    stopped_shard = env.getConnection(2)
    timed_out_shard = env.getConnection(3)
    query = ('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 1, '@n', 'TIMEOUT', 0)
    try:
        set_policies(env, 'RETURN', 'return')
        stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 1)
        timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', 1)
        try:
            res = run_with_shard_replies_queued(coord, query, env.shardsCount)
        finally:
            stopped_shard.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
            timed_out_shard.execute_command(debug_cmd(), 'FORCE_TIMEOUT', 'RESET')
        env.assertFalse(isinstance(res, Exception), message=res)
        warnings = res['Results']['warning']
        env.assertContains(TIMEOUT_WARNING, warnings, message=res)
        env.assertContains(COORD_OOM_WARNING, warnings, message=res)
        expect_clean_end(env, coord)
    finally:
        reset_policies(env)


HYBRID_DOCS = 3000
# A WINDOW past every match, so each shard serves its subqueries over several cursor reads.
HYBRID_LARGE_WINDOW = ('FT.HYBRID', 'hidx', 'SEARCH', 'hello', 'VSIM', '@v', '$b',
                       'KNN', 2, 'K', HYBRID_DOCS, 'COMBINE', 'RRF', 2, 'WINDOW', HYBRID_DOCS,
                       'LIMIT', 0, HYBRID_DOCS, 'PARAMS', 2, 'b',
                       np.zeros(2, dtype=np.float32).tobytes())


@skip(cluster=False)
def test_hybrid_subquery_stream_stop():
    """The coordinator FT.HYBRID reads memory before each shard reply of either subquery stream,
    as FT.AGGREGATE does: a stop under ON_OOM FAIL replies the OOM error, under RETURN the rows the
    merger holds with the coordinator OOM warning, and the stopped stream's shard cursors are
    deleted rather than read. The pressure comes with a read interval no row reaches, so the
    per-row depleter, merger and reply checks never see it and only the stream's exact read can
    stop the query."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    env.expect('FT.CREATE', 'hidx', 'SCHEMA', 'name', 'TEXT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(HYBRID_DOCS):
        conn.execute_command('HSET', f'h{i}', 'name', 'hello',
                             'v', np.array([i, 0], dtype=np.float32).tobytes())
    coord = env.getConnection(1)
    full = coord.execute_command(*HYBRID_LARGE_WINDOW)
    env.assertEqual(len(full['results']), HYBRID_DOCS)
    try:
        for oom_policy in ('return', 'fail'):
            allShards_change_oom_policy(env, oom_policy)
            errors, warnings = coord_oom_counters(coord)
            res = stopped_at_first_read(env, coord, HYBRID_LARGE_WINDOW, read_interval=1 << 30)
            if oom_policy == 'fail':
                env.assertTrue(isinstance(res, ResponseError), message=res)
                env.assertContains(OOM_QUERY_ERROR, str(res))
                env.assertEqual(coord_oom_counters(coord), (errors + 1, warnings))
            else:
                env.assertFalse(isinstance(res, Exception), message=res)
                env.assertLess(len(res['results']), HYBRID_DOCS, message=res['warnings'])
                env.assertEqual(res['warnings'], [COORD_OOM_WARNING])
                env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))
            wait_for_condition(lambda: (cursor_count(env, 'hidx') == 0, {}),
                               'Timeout waiting for the shard cursors to be deleted')
            expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


def shard_oom_counters(conn):
    section = info_modules_to_dict(conn)[WARN_ERR_SECTION]
    return int(section[OOM_ERROR_SHARD_METRIC]), int(section[OOM_WARNING_SHARD_METRIC])


@skip(cluster=False)
def test_hybrid_oom_counters_by_role():
    """A clustered FT.HYBRID stopped for memory on two of the three shards counts the stop once in
    the coordinator section, on the coordinator's process only, and once in the shard section of
    each process whose shard stopped: the internal request a shard runs for the coordinator is
    never a coordinator-side stop. Without and with workers, under ON_OOM FAIL and RETURN."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    env.expect('FT.CREATE', 'hidx', 'SCHEMA', 'name', 'TEXT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(300):
        conn.execute_command('HSET', f'h{i}', 'name', 'hello',
                             'v', np.array([i, 0], dtype=np.float32).tobytes())
    query = ('FT.HYBRID', 'hidx', 'SEARCH', 'hello', 'VSIM', '@v', '$b', 'KNN', 2, 'K', 50,
             'COMBINE', 'RRF', 2, 'WINDOW', 50, 'PARAMS', 2, 'b',
             np.zeros(2, dtype=np.float32).tobytes())
    coord = env.getConnection(1)
    stoppers = [env.getConnection(i) for i in range(2, env.shardsCount + 1)]
    try:
        for workers, oom_policy in itertools.product((0, 2), ('fail', 'return')):
            set_workers(env, workers)
            allShards_change_oom_policy(env, oom_policy)
            case = (workers, oom_policy)
            before = [(coord_oom_counters(c), shard_oom_counters(c)) for c in [coord] + stoppers]
            for c in stoppers:
                c.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 5)
            try:
                res = coord.execute_command(*query)
            except ResponseError as e:
                res = e
            finally:
                for c in stoppers:
                    c.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
            is_fail = oom_policy == 'fail'
            env.assertEqual(isinstance(res, ResponseError), is_fail, message=(case, res))
            if is_fail:
                env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
            else:
                env.assertContains(COORD_OOM_WARNING, res['warnings'], message=(case, res))
            moved = (1, 0) if is_fail else (0, 1)
            env.assertEqual(coord_oom_counters(coord),
                            tuple(a + b for a, b in zip(before[0][0], moved)), message=case)
            env.assertEqual(shard_oom_counters(coord), before[0][1], message=case)
            for c, (coord_before, shard_before) in zip(stoppers, before[1:]):
                # A shard may count its stop after the coordinator replied; a counter that never
                # moves ends the wait and fails the comparison below.
                deadline = time.time() + 10
                while shard_oom_counters(c) == shard_before and time.time() < deadline:
                    time.sleep(0.05)
                env.assertEqual(coord_oom_counters(c), coord_before, message=case)
                env.assertEqual(shard_oom_counters(c),
                                tuple(a + b for a, b in zip(shard_before, moved)), message=case)
            expect_clean_end(env, coord)
    finally:
        set_workers(env, 0)
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_hybrid_oom_counted_when_the_stop_happens_in_a_cursor_read():
    """A shard of an FT.HYBRID that first meets memory pressure while the coordinator reads its
    subquery cursors, after its cursor mapping was replied without a stop, counts that stop once in
    its shard section. ON_TIMEOUT RETURN-STRICT with workers replays the buffered rows at reply
    time, where a cursor read checks memory per row."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    env.expect('FT.CREATE', 'hidx', 'SCHEMA', 'name', 'TEXT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(HYBRID_DOCS):
        conn.execute_command('HSET', f'h{i}', 'name', 'hello',
                             'v', np.array([i, 0], dtype=np.float32).tobytes())
    coord = env.getConnection(1)
    stopper = env.getConnection(2)
    set_workers(env, 2)
    set_policies(env, 'RETURN-STRICT', 'return')
    before = shard_oom_counters(stopper)
    pause = (debug_cmd(), 'QUERY_CONTROLLER')
    stopper.execute_command(*pause, 'SET_PAUSE_AFTER_HYBRID_STORE_CURSORS', 'true')
    try:
        thread, result = run_in_thread(coord, HYBRID_LARGE_WINDOW)
        wait_for_condition(
            lambda: (stopper.execute_command(*pause, 'GET_IS_HYBRID_STORE_CURSORS_PAUSED') == 1, {}),
            'Timeout waiting for the stopper to publish its cursors')
        # The stopper has published its cursors without a stop. Its reads buffer each chunk (a
        # checkpoint per row) and then replay it (another per row), so this call falls in a replay.
        stopper.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', 3000)
        stopper.execute_command(*pause, 'SET_HYBRID_STORE_CURSORS_RESUME')
        thread.join(timeout=30)
        env.assertFalse(thread.is_alive())
    finally:
        stopper.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
        stopper.execute_command(*pause, 'SET_PAUSE_AFTER_HYBRID_STORE_CURSORS', 'false')
        set_workers(env, 0)
        reset_policies(env)
    env.assertFalse(isinstance(result[0], Exception), message=result)
    deadline = time.time() + 10
    while shard_oom_counters(stopper) == before and time.time() < deadline:
        time.sleep(0.05)
    env.assertEqual(shard_oom_counters(stopper), (before[0], before[1] + 1), message=result)
    expect_clean_end(env, coord)


@skip(cluster=False)
def test_high_cardinality_groupby_stops_for_memory():
    """A high-cardinality coordinator GROUPBY, whose groups pile up on the coordinator, stops at
    the memory limit once a shard reply's groups were merged: the OOM error under ON_OOM FAIL, the
    OOM warning and no partial groups under RETURN, leaving no cursor behind."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    # More than one shard cursor chunk on every shard, a distinct group per document.
    n_docs = 2000 * env.shardsCount
    env.expect('FT.CREATE', 'big', 'PREFIX', 1, 'big:', 'SCHEMA', 'publisher', 'TAG', 'SORTABLE',
               'filename', 'TAG', 'SORTABLE', 'content', 'TAG', 'SORTABLE').ok()
    pipe = getConnectionByEnv(env).pipeline(transaction=False)
    for i in range(n_docs):
        pipe.execute_command('HSET', f'big:{i}', 'publisher', f'pub{i % 20}',
                             'filename', f'file{i}', 'content', f'text{i}')
    pipe.execute()
    coord = env.getConnection(1)
    groupby = ('FT.AGGREGATE', 'big', '*', 'GROUPBY', 3, '@publisher', '@filename', '@content',
               'REDUCE', 'COUNT', 0, 'AS', 'c', 'TIMEOUT', 0)
    point = 'RpnetReplyAdmitted'
    try:
        for query in (groupby, groupby + ('WITHCURSOR', 'COUNT', 5)):
            for oom_policy in ('fail', 'return'):
                allShards_change_oom_policy(env, oom_policy)
                case = (query[-1], oom_policy)
                sync_point(coord, 'CLEAR')
                sync_point(coord, 'ARM', point)
                try:
                    thread, result = run_in_thread(coord, query)
                    # The pipeline merges every group of this first reply before it fetches the
                    # next one, where the memory read stops it.
                    wait_for_sync_point(coord, point)
                    # No per-row read reaches the interval: only the exact read before the next
                    # fetch can stop the pipeline.
                    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', 1 << 30)
                    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 1)
                    sync_point(coord, 'SIGNAL', point)
                    thread.join(timeout=30)
                    env.assertFalse(thread.is_alive(), message=case)
                finally:
                    coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
                    sync_point(coord, 'CLEAR')
                res = result[0]
                if oom_policy == 'fail':
                    env.assertTrue(isinstance(res, ResponseError), message=(case, res))
                    env.assertContains(OOM_QUERY_ERROR, str(res), message=case)
                else:
                    reply = res[0] if 'WITHCURSOR' in query else res
                    env.assertEqual(reply['results'], [], message=(case, res))
                    env.assertContains(COORD_OOM_WARNING, reply['warning'], message=(case, res))
                wait_for_condition(lambda: (cursor_count(env, 'big') == 0, {}),
                                   'Timeout waiting for the cursors to end')
                expect_clean_end(env, coord)
    finally:
        allShards_change_oom_policy(env, 'return')


@skip(cluster=False)
def test_aggregate_sorter_reply_loop_stop_resp3():
    """A coordinator SORTBY holds every shard row when its reply loop reads memory. A stop found by
    that loop ends the reply with the sorted rows already written and the coordinator OOM warning,
    where it used to reply them all with no warning; ON_OOM IGNORE replies them all. The stop is
    placed on the loop's third read, from a call count taken on an unpressured run."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC', 'MAX',
             N_DOCS, 'TIMEOUT', 100000)
    debug = lambda *args: coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', *args)
    try:
        debug('AT_CALL', 1 << 40)
        coord.execute_command(*query)
        calls = debug('STATUS')[5]
        debug('RESET')
        # The reply loop reads memory before each row after the first; one more call follows it.
        k = 3
        at_call = calls - N_DOCS + k
        errors, warnings = coord_oom_counters(coord)
        debug('AT_CALL', at_call)
        res = coord.execute_command(*query)
        debug('RESET')
        env.assertEqual([r['extra_attributes']['n'] for r in res['results']],
                        [str(i) for i in range(k)], message=res)
        env.assertEqual(res['warning'], [COORD_OOM_WARNING], message=res)
        env.assertEqual(coord_oom_counters(coord), (errors, warnings + 1))

        set_policies(env, 'RETURN', 'ignore')
        debug('AT_CALL', at_call)
        res = coord.execute_command(*query)
        env.assertEqual(len(res['results']), N_DOCS, message=res)
    finally:
        debug('RESET')
        reset_policies(env)
