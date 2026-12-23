# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *

OOM_QUERY_ERROR = "Not enough memory available to execute the query"
DEFAULT_STATUS = ['ratio', -1, 'at_call', 0, 'checkpoint_calls', 0,
                  'read_interval', 256]


def memory_pressure(env, *args):
    return env.cmd(debug_cmd(), 'MEMORY_PRESSURE', *args)


def status(env):
    """The hook's settings, without the server's real ratio (raw_ratio), which depends on
    the Redis build."""
    res = memory_pressure(env, 'STATUS')
    env.assertEqual(res[-2], 'raw_ratio')
    # RESP2 replies the ratio as a bulk string.
    res[1] = float(res[1])
    return res[:-2]


@skip(cluster=True)
def test_memory_pressure_status_and_reset(env):
    """The hook's settings are visible through STATUS and RESET restores the defaults."""
    env.assertEqual(status(env), DEFAULT_STATUS)

    env.assertEqual(memory_pressure(env, 'RATIO', '1.5'), 'OK')
    env.assertEqual(memory_pressure(env, 'AT_CALL', '3'), 'OK')
    env.assertEqual(memory_pressure(env, 'READ_INTERVAL', '1'), 'OK')
    env.assertEqual(status(env), ['ratio', 1.5, 'at_call', 3, 'checkpoint_calls', 0,
                                  'read_interval', 1])

    env.assertEqual(memory_pressure(env, 'RESET'), 'OK')
    env.assertEqual(status(env), DEFAULT_STATUS)


@skip(cluster=True)
def test_memory_pressure_rejects_bad_arguments(env):
    """Malformed MEMORY_PRESSURE calls fail without changing the hook."""
    env.expect(debug_cmd(), 'MEMORY_PRESSURE').error().contains('wrong number of arguments')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO').error().contains(
        'wrong number of arguments')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'RESET', 'extra').error().contains(
        'wrong number of arguments')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', 'high').error().contains('Invalid ratio')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', '-1').error().contains('Invalid ratio')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'RATIO', '-0').error().contains('Invalid ratio')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', '0').error().contains('Invalid count')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', '0').error().contains(
        'Invalid count')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'AT_CALL', '-1').error().contains('Invalid count')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'READ_INTERVAL', '4294967296').error().contains(
        'Invalid count')
    env.expect(debug_cmd(), 'MEMORY_PRESSURE', 'BOGUS', '1').error().contains(
        "Invalid command for 'MEMORY_PRESSURE'")
    env.assertEqual(status(env), DEFAULT_STATUS)


def _forced_ratio_drives_entry_guard(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'name', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc', 'name', 'hello')
    found = [1, 'doc', ['name', 'hello']]
    search = ['FT.SEARCH', 'idx', '*']
    aggregate = ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@name']

    try:
        allShards_change_oom_policy(env, 'fail')
        memory_pressure(env, 'RATIO', '1.49')
        env.assertEqual(env.cmd(*search), found)

        memory_pressure(env, 'RATIO', '1.5')
        env.expect(*search).error().contains(OOM_QUERY_ERROR)
        env.expect(*aggregate).error().contains(OOM_QUERY_ERROR)

        allShards_change_oom_policy(env, 'return')
        env.assertEqual(env.cmd(*search), [0])
        env.assertEqual(env.cmd(*aggregate), [0])

        allShards_change_oom_policy(env, 'ignore')
        env.assertEqual(env.cmd(*search), found)

        allShards_change_oom_policy(env, 'fail')
        memory_pressure(env, 'RESET')
        env.assertEqual(env.cmd(*search), found)
    finally:
        memory_pressure(env, 'RESET')
        allShards_change_oom_policy(env, 'return')


@skip(cluster=True)
def test_forced_ratio_drives_entry_guard(env):
    """A forced ratio replaces the memory read of the query entry guard on a server whose real
    memory is unlimited, under every ON_OOM policy."""
    _forced_ratio_drives_entry_guard(env)


@skip(cluster=False)
def test_forced_ratio_drives_coordinator_entry_guard(env):
    """In a cluster the hook is per process: forcing the coordinator's ratio trips its entry
    guard before the query fans out."""
    _forced_ratio_drives_entry_guard(env)


@skip(cluster=True)
def test_raw_ratio_reports_the_memory_api(env):
    """STATUS shows whether this Redis exports RedisModule_GetUsedMemoryRatioEstimate, which the
    checkpoints read: null without it, the real ratio, unaffected by RATIO, with it."""
    memory_pressure(env, 'RATIO', '5')
    raw_ratio = memory_pressure(env, 'STATUS')[-1]
    memory_pressure(env, 'RESET')
    if REQUIRE_MEMORY_API:
        env.assertIsNotNone(raw_ratio, message='Redis does not export the memory API')
    if raw_ratio is None:
        return
    max_memory = env.cmd('CONFIG', 'GET', 'maxmemory')[1]
    if int(max_memory) == 0:
        env.assertEqual(float(raw_ratio), 0.0)
    else:
        env.assertLess(float(raw_ratio), 5.0)
    env.expect('CONFIG', 'SET', 'maxmemory', '100gb').ok()
    try:
        raw_ratio = float(memory_pressure(env, 'STATUS')[-1])
        env.assertGreater(raw_ratio, 0.0)
        env.assertLess(raw_ratio, 1.0)
    finally:
        env.expect('CONFIG', 'SET', 'maxmemory', max_memory).ok()


@skip(cluster=True)
@env_spec(protocol=3, moduleArgs='WORKERS 0')
def test_force_timeout_hook(env):
    """FORCE_TIMEOUT AT_CALL makes the n-th query that arms a clock deadline time out, through
    the policy's own reply: an error under ON_TIMEOUT FAIL, a warning under RETURN. It fires
    once, RESET disarms it, and bad arguments leave it unchanged."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    for i in range(10):
        conn.execute_command('HSET', f'doc{i}', 'n', i)
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'TIMEOUT', 0)

    def force_timeout(*args):
        return env.cmd(debug_cmd(), 'FORCE_TIMEOUT', *args)

    def status():
        return force_timeout('STATUS')

    def expect_complete():
        res = env.cmd(*query)
        env.assertEqual(len(res['results']), 10)
        env.assertEqual(res['warning'], [])

    try:
        env.assertEqual(status(), ['at_call', 0, 'cycles', 0])
        expect_complete()

        env.expect(debug_cmd(), 'FORCE_TIMEOUT').error().contains('wrong number of arguments')
        env.expect(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL').error().contains(
            'wrong number of arguments')
        env.expect(debug_cmd(), 'FORCE_TIMEOUT', 'RESET', 'x').error().contains(
            'wrong number of arguments')
        env.expect(debug_cmd(), 'FORCE_TIMEOUT', 'AT_CALL', '-1').error().contains(
            'Invalid count')
        env.expect(debug_cmd(), 'FORCE_TIMEOUT', 'BOGUS', '1').error().contains(
            "Invalid command for 'FORCE_TIMEOUT'")

        env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', 'FAIL').ok()
        env.assertEqual(force_timeout('AT_CALL', 2), 'OK')
        expect_complete()
        env.expect(*query).error().contains('Timeout limit was reached')
        env.assertEqual(status(), ['at_call', 2, 'cycles', 2])
        expect_complete()

        env.assertEqual(force_timeout('AT_CALL', 1), 'OK')
        env.assertEqual(force_timeout('RESET'), 'OK')
        env.assertEqual(status(), ['at_call', 0, 'cycles', 0])
        expect_complete()

        env.expect(config_cmd(), 'SET', 'ON_TIMEOUT', 'RETURN').ok()
        env.assertEqual(force_timeout('AT_CALL', 1), 'OK')
        res = env.cmd(*query)
        env.assertContains('Timeout limit was reached', res['warning'])
        env.assertEqual(env.cmd('PING'), True)
    finally:
        force_timeout('RESET')
        env.cmd(config_cmd(), 'SET', 'ON_TIMEOUT', 'RETURN')


# The cached ratio at which queries stop. The process memory path (max-process-mem, set by Redis
# Enterprise) cannot run here because open source Redis has no such config; the threshold
# arithmetic is covered by the C++ unit tests of QueryMemory_ComputeOomThreshold.
HEADROOM = 'search-_query-oom-headroom-pct'
PROCESS_MEM_PCT = 'search-_query-oom-process-mem-pct'


def _shard_connections(env):
    return [env.getConnection(i) for i in range(1, env.shardsCount + 1)]


def _oom_threshold(conn):
    res = conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'OOM_THRESHOLD')
    # The server stores a float: round the reply to the digits the tests state.
    return {'threshold': round(float(res[1]), 6), 'ram_limit': int(res[3]), 'process_mem_limit': int(res[5])}


def _config_all(env, name, value):
    for conn in _shard_connections(env):
        env.assertEqual(conn.execute_command('CONFIG', 'SET', name, value), 'OK')


def _has_process_mem_limit(conn):
    return len(conn.execute_command('CONFIG', 'GET', 'max-process-mem')) != 0


def _oom_threshold_follows_the_limits(env):
    conns = _shard_connections(env)
    if _has_process_mem_limit(conns[0]):
        env.skip()
    originals = [conn.execute_command('CONFIG', 'GET', 'maxmemory')[1] for conn in conns]
    try:
        # No limit is known: the default headroom, 1 + 50%.
        _config_all(env, 'maxmemory', '0')
        for conn in conns:
            env.assertEqual(_oom_threshold(conn),
                            {'threshold': 1.5, 'ram_limit': 0, 'process_mem_limit': 0})

        # CONFIG SET maxmemory is picked up, and the headroom stays over it.
        _config_all(env, 'maxmemory', '100gb')
        for conn in conns:
            env.assertEqual(_oom_threshold(conn),
                            {'threshold': 1.5, 'ram_limit': 100 * 2 ** 30, 'process_mem_limit': 0})

        # The headroom config is applied at once. Without a process memory cap, the process
        # memory share has no effect, including at its extremes.
        _config_all(env, HEADROOM, 18)
        for conn in conns:
            env.assertEqual(_oom_threshold(conn)['threshold'], 1.18)
        for pct in (1, 100):
            _config_all(env, PROCESS_MEM_PCT, pct)
            for conn in conns:
                env.assertEqual(_oom_threshold(conn)['threshold'], 1.18)
        _config_all(env, HEADROOM, 0)
        for conn in conns:
            env.assertEqual(_oom_threshold(conn)['threshold'], 1.0)
    finally:
        _config_all(env, HEADROOM, 50)
        _config_all(env, PROCESS_MEM_PCT, 100)
        for conn, original in zip(conns, originals):
            conn.execute_command('CONFIG', 'SET', 'maxmemory', original)
        memory_pressure(env, 'RESET')


@skip(cluster=True)
def test_oom_threshold_follows_the_limits(env):
    """The cached OOM threshold is recomputed when maxmemory or one of the query OOM configs
    changes."""
    _oom_threshold_follows_the_limits(env)


@skip(cluster=False)
def test_oom_threshold_follows_the_limits_on_every_shard(env):
    """The same on every shard of a cluster."""
    _oom_threshold_follows_the_limits(env)


def _forced_ratio_at_the_threshold(env):
    conns = _shard_connections(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'name', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc', 'name', 'hello')
    found = [1, 'doc', ['name', 'hello']]
    try:
        allShards_change_oom_policy(env, 'fail')
        for headroom, below, at in ((18, '1.17', '1.18'), (0, '0.99', '1.0'),
                                    (50, '1.49', '1.5')):
            _config_all(env, HEADROOM, headroom)
            memory_pressure(env, 'RATIO', below)
            env.assertEqual(env.cmd('FT.SEARCH', 'idx', '*'), found)
            memory_pressure(env, 'RATIO', at)
            env.expect('FT.SEARCH', 'idx', '*').error().contains(OOM_QUERY_ERROR)
        for conn in conns:
            env.assertEqual(_oom_threshold(conn)['threshold'], 1.5)
    finally:
        memory_pressure(env, 'RESET')
        _config_all(env, HEADROOM, 50)
        allShards_change_oom_policy(env, 'return')


@skip(cluster=True)
def test_forced_ratio_at_the_threshold(env):
    """A forced ratio stops the query entry guard at the cached threshold and not below it."""
    _forced_ratio_at_the_threshold(env)


@skip(cluster=False)
def test_forced_ratio_at_the_coordinator_threshold(env):
    """The same through the coordinator's entry guard."""
    _forced_ratio_at_the_threshold(env)


@skip(cluster=True)
def test_oom_threshold_survives_a_failed_config_set(env):
    """A CONFIG SET that fails rolls every config back and sends no config change event, so the
    threshold stays on the limits Redis kept."""
    if _has_process_mem_limit(env):
        env.skip()
    original = env.cmd('CONFIG', 'GET', 'maxmemory')[1]
    gib = 2 ** 30
    try:
        env.expect('CONFIG', 'SET', 'maxmemory', '1gb', HEADROOM, 50).ok()
        expected = {'threshold': 1.5, 'ram_limit': gib, 'process_mem_limit': 0}
        env.assertEqual(_oom_threshold(env), expected)

        # The invalid timeout fails the whole command after the headroom and maxmemory were set.
        env.expect('CONFIG', 'SET', HEADROOM, 10, 'maxmemory', '512mb', 'timeout', -1).error()
        env.assertEqual(env.cmd('CONFIG', 'GET', 'maxmemory')[1], str(gib))
        env.assertEqual(env.cmd('CONFIG', 'GET', HEADROOM)[1], '50')
        env.assertEqual(_oom_threshold(env), expected)
    finally:
        env.cmd('CONFIG', 'SET', HEADROOM, 50)
        env.cmd('CONFIG', 'SET', 'maxmemory', original)


@skip(cluster=True)
def test_oom_threshold_on_a_replica_ignores_maxmemory(env):
    """A replica that ignores maxmemory has no RAM limit: Redis divides by max-process-mem alone,
    so the threshold is recomputed on a role change and when the setting changes."""
    if _has_process_mem_limit(env):
        env.skip()
    original = env.cmd('CONFIG', 'GET', 'maxmemory')[1]
    gib = 2 ** 30
    try:
        env.expect('CONFIG', 'SET', 'maxmemory', '10gb').ok()
        env.assertEqual(_oom_threshold(env)['ram_limit'], 10 * gib)

        # Pointing at a port nothing listens on is enough to change the role.
        env.expect('REPLICAOF', '127.0.0.1', '1').ok()
        env.assertEqual(_oom_threshold(env)['ram_limit'], 0)

        env.expect('CONFIG', 'SET', 'replica-ignore-maxmemory', 'no').ok()
        env.assertEqual(_oom_threshold(env)['ram_limit'], 10 * gib)
        env.expect('CONFIG', 'SET', 'replica-ignore-maxmemory', 'yes').ok()
        env.assertEqual(_oom_threshold(env)['ram_limit'], 0)

        env.expect('REPLICAOF', 'NO', 'ONE').ok()
        env.assertEqual(_oom_threshold(env)['ram_limit'], 10 * gib)
    finally:
        env.cmd('REPLICAOF', 'NO', 'ONE')
        env.cmd('CONFIG', 'SET', 'replica-ignore-maxmemory', 'yes')
        env.cmd('CONFIG', 'SET', 'maxmemory', original)
