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
                env.assertEqual(res['warning'], [COORD_OOM_WARNING, 'Timeout limit was reached'],
                                message=(case, res))
            wait_for_condition(
                lambda: (coord.execute_command('INFO', 'CLIENTS')['blocked_clients'] == 0, {}),
                'Timeout waiting for the blocked client to be released')
            expect_clean_end(env, coord)
    finally:
        reset_policies(env)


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
                (True, [SHARD_OOM_WARNING, COORD_OOM_WARNING, 'Timeout limit was reached'])):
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
    would map from the stop. The reducer self-releases, since the callback blocks the main thread
    that would signal it."""
    env = Env(protocol=3)
    skipIfNoEnableAssert(env)
    create_index(env)
    coord = env.getConnection(1)
    try:
        set_policies(env, 'RETURN-STRICT', 'fail')
        last_reply_read = last_fanout_reply_read(coord, SEARCH)
        coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', last_reply_read)
        sync_point(coord, 'CLEAR')
        # Held until it self-releases, as the timeout callback blocks the main thread.
        sync_point(coord, 'ARM', 'CoordSearchReducerClaimed', 5000)
        try:
            thread, result = run_in_thread(coord, SEARCH)
            wait_for_sync_point(coord, 'CoordSearchReducerClaimed')
            env.assertEqual(unblock_search_by_timeout(coord), 1)
            thread.join(timeout=30)
            env.assertFalse(thread.is_alive())
            env.assertEqual(sync_point(coord, 'HIT_COUNT', 'CoordSearchReducerClaimed'), 1)
        finally:
            coord.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'RESET')
            sync_point(coord, 'CLEAR')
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
