# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from common import getConnectionByEnv, skip


def _check_ordering(env, resp3):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    # Different tags exercise reduction across shards, including ties and missing keys.
    keys = [f'doc:{{{i}}}:{i:02}' for i in range(12)]
    for i, key in enumerate(keys):
        fields = ['t', 'same'] + (['n', i // 3] if i < 10 else [])
        conn.execute_command('HSET', key, *fields)

    def expected(order, offset=0, limit=20):
        page = order[offset:offset + limit]
        if not resp3:
            return [len(keys), *page]
        return {'attributes': [], 'warning': [], 'total_results': len(keys),
                'format': 'STRING', 'results': [{'id': key, 'values': []} for key in page]}

    for direction in ('ASC', 'DESC'):
        present = sorted(keys[:10], key=lambda key: (keys.index(key) // 3, key),
                         reverse=direction == 'DESC')
        missing = sorted(keys[10:], reverse=direction == 'DESC')
        order = present + missing
        for offset, limit in ((0, 20), (2, 5), (11, 5), (20, 5), (0, 0)):
            args = ['idx', '*', 'SORTBY', 'n', direction, 'NOCONTENT', 'LIMIT', offset, limit]
            result = env.cmd('FT.SEARCH', *args)
            env.assertEqual(result, expected(order, offset, limit))
            profiled = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', *args[1:])
            env.assertEqual(profiled['Results'] if resp3 else profiled[0], result)

    env.assertEqual(env.cmd('FT.SEARCH', 'idx', 'same', 'SCORER', 'DOCSCORE',
                            'NOCONTENT', 'LIMIT', 2, 5), expected(sorted(keys), 2, 5))


@skip(cluster=False)
def test_reply_array_ordering_resp2(env):
    """Preserve coordinator tie ordering, missing-key placement, counts and pagination."""
    _check_ordering(env, False)


@skip(cluster=False)
def test_reply_array_ordering_resp3():
    """Exercise the map decoder and profile envelope with the same ordering contract."""
    env = Env(protocol=3)
    _check_ordering(env, True)


def _check_reply_admission_timeout(resp3):
    import threading
    from common import (debug_cmd, distinct_shard_tags, skipIfNoEnableAssert,
                        wait_for_condition, ON_TIMEOUT_CONFIG)
    from test_blocked_client_timeout import (
        _get_blocked_request_onfree_count, TIMEOUT_WARNING,
        wait_for_blocked_query_client)

    # Coordinator reduction still uses its pool; synchronous shard execution keeps
    # local shard free callbacks out of the coordinator lifetime counter.
    env = Env(moduleArgs='WORKERS 0', protocol=3 if resp3 else 2)
    skipIfNoEnableAssert(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    keys = [f'doc:{{{tag}}}' for tag in distinct_shard_tags(env.getConnection())]
    for key in keys:
        conn.execute_command('HSET', key, 't', 'hello')
    config = env.cmd('CONFIG', 'GET', ON_TIMEOUT_CONFIG)
    previous_policy = config[ON_TIMEOUT_CONFIG] if resp3 else config[1]
    env.expect('CONFIG', 'SET', ON_TIMEOUT_CONFIG, 'return-strict').ok()
    try:
        for checkpoint, accepted in (('BeforeCoordSearchReplyPublish', 0),
                                     ('BeforeCoordSearchNextReplyPublish', 1)):
            for profile in (False, True):
                outcome = []
                args = (['FT.PROFILE', 'idx', 'SEARCH', 'QUERY'] if profile
                        else ['FT.SEARCH', 'idx']) + ['*', 'NOCONTENT', 'TIMEOUT', 0]

                def query():
                    try:
                        with env.getConnection().client() as client:
                            outcome.append((client.execute_command(*args), client.ping()))
                    except Exception as error:
                        outcome.append(error)

                free_before = _get_blocked_request_onfree_count(env)
                env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', checkpoint).ok()
                worker = threading.Thread(target=query, daemon=True)
                try:
                    worker.start()
                    wait_for_condition(
                        lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING',
                                         checkpoint) == 1, {}),
                        'No shard reply reached the admission checkpoint')
                    client_id = wait_for_blocked_query_client(env, args[0])
                    env.expect('CLIENT', 'UNBLOCK', client_id, 'TIMEOUT').equal(1)
                    worker.join(timeout=10)
                    env.assertFalse(worker.is_alive())
                    env.assertEqual(len(outcome), 1, message=outcome)
                    env.assertTrue(isinstance(outcome[0], tuple), message=outcome)
                    reply, ping = outcome[0]
                    env.assertTrue(ping)
                    if profile:
                        shards = reply['Profile']['Shards'] if resp3 else reply[1][1]
                        env.assertEqual(len(shards), accepted, message=reply)
                        reply = reply['Results'] if resp3 else reply[0]
                    if resp3:
                        env.assertEqual(reply['total_results'], accepted, message=reply)
                        env.assertEqual(reply['warning'], [TIMEOUT_WARNING], message=reply)
                        ids = [row['id'] for row in reply['results']]
                    else:
                        env.assertEqual(reply[0], accepted, message=reply)
                        ids = reply[1:]
                    env.assertEqual(len(ids), accepted, message=reply)
                    for key in ids:
                        env.assertIn(key, keys)
                    # The timeout reply did not release backing storage while callbacks remain.
                    env.assertEqual(_get_blocked_request_onfree_count(env), free_before)
                finally:
                    env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', checkpoint)
                    worker.join(timeout=10)
                wait_for_condition(
                    lambda: (_get_blocked_request_onfree_count(env) == free_before + 1, {}),
                    'Final shard callback did not free the timed-out request exactly once')
    finally:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
        env.expect('CONFIG', 'SET', ON_TIMEOUT_CONFIG, previous_policy).ok()


@skip(cluster=False)
def test_reply_admission_timeout_resp2():
    """Strict timeout freezes accepted replies and keeps ownership until late callbacks finish."""
    _check_reply_admission_timeout(False)


@skip(cluster=False)
def test_reply_admission_timeout_resp3():
    """RESP3 search/profile serialize only the frozen replies, including timeout warnings."""
    _check_reply_admission_timeout(True)
