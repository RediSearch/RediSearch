# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import numpy as np

from common import *


def _create_docs_index(env, count=20, prefix='doc:'):
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'idx', 'PREFIX', '1', prefix, 'SCHEMA',
        'name', 'TEXT', 'SORTABLE',
        'cat', 'TAG', 'SORTABLE',
        'num', 'NUMERIC', 'SORTABLE',
    ).ok()
    for i in range(count):
        conn.execute_command(
            'HSET', f'{prefix}{i:02d}',
            'name', f'item_{i:02d}',
            'cat', f'g{i % 4}',
            'num', i,
        )


def _create_hybrid_index(env, count=16):
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'hidx', 'PREFIX', '1', 'hdoc:', 'SCHEMA',
        'body', 'TEXT',
        'name', 'TEXT', 'SORTABLE',
        'num', 'NUMERIC', 'SORTABLE',
        'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
    ).ok()
    for i in range(count):
        vec = np.array([float(i + 1), 1.0], dtype=np.float32).tobytes()
        conn.execute_command(
            'HSET', f'hdoc:{i:02d}',
            'body', 'hello world',
            'name', f'hitem_{i:02d}',
            'num', i,
            'vec', vec,
        )
    # Vector writes are indexed asynchronously on background workers.
    drain_workers(env)


def _extract_agg_field(res, field_name):
    values = []
    for row in res[1:]:
        d = {row[i]: row[i + 1] for i in range(0, len(row), 2)}
        values.append(d[field_name])
    return values


def _get_config_value(env, name):
    val = env.cmd(config_cmd(), 'GET', name)[0][1]
    return '-1' if val == 'unlimited' else str(val)


def _set_config_all(env, name, value):
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', name, str(value))


def testAggregateLimitUnlimited(env):
    """FT.AGGREGATE LIMIT <offset> -1 skips offset rows and returns all remaining rows."""
    _create_docs_index(env, count=20)

    # LIMIT 0 -1 returns every row (beyond DEFAULT_LIMIT=10).
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 0, -1, 'LOAD', 1, '@name')
    env.assertEqual(_extract_agg_field(res, 'name'), [f'item_{i:02d}' for i in range(20)])

    # LIMIT 5 -1 skips the first 5 sorted rows and returns the remaining 15.
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 5, -1, 'LOAD', 1, '@name')
    env.assertEqual(_extract_agg_field(res, 'name'), [f'item_{i:02d}' for i in range(5, 20)])

    # DESC order with LIMIT 3 -1.
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'DESC', 'LIMIT', 3, -1)
    env.assertEqual(_extract_agg_field(res, 'num'), [str(i) for i in range(16, -1, -1)])

    # Unsorted LIMIT 5 -1 returns 15 rows.
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', 5, -1, 'LOAD', 1, '@num')
    env.assertEqual(len(res) - 1, 15, message=res)

    # Offset equal to or past total yields zero rows.
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 20, -1)
    env.assertEqual(len(res) - 1, 0, message=res)
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 25, -1)
    env.assertEqual(len(res) - 1, 0, message=res)

    # GROUPBY + SORTBY + LIMIT 2 -1.
    res = env.cmd(
        'FT.AGGREGATE', 'idx', '*',
        'GROUPBY', 1, '@cat', 'REDUCE', 'COUNT', 0, 'AS', 'cnt',
        'SORTBY', 2, '@cat', 'ASC',
        'LIMIT', 2, -1,
    )
    env.assertEqual(_extract_agg_field(res, 'cat'), ['g2', 'g3'])


def testAggregateLimitUnlimitedWithCursor(env):
    """FT.AGGREGATE WITHCURSOR + LIMIT <offset> -1 streams all post-offset rows across chunks."""
    _create_docs_index(env, count=12)

    collected = []
    res, cid = env.cmd(
        'FT.AGGREGATE', 'idx', '*',
        'SORTBY', 2, '@num', 'ASC',
        'LIMIT', 4, -1,
        'WITHCURSOR', 'COUNT', 3,
    )
    collected.extend(_extract_agg_field(res, 'num'))
    while cid != 0:
        res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
        collected.extend(_extract_agg_field(res, 'num'))

    env.assertEqual(collected, [str(i) for i in range(4, 12)])


def testAggregateLimitUnlimitedRespectsMaxAggregateResults(env):
    """FT.AGGREGATE LIMIT <offset> -1 respects finite and zero MAXAGGREGATERESULTS caps for both sorted and unsorted pipelines."""
    _create_docs_index(env, count=20)
    # Also test single-shard placement via a hash tag so unsorted cluster fan-out matches standalone.
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'idx_single', 'PREFIX', '1', '{single}:', 'SCHEMA',
        'num', 'NUMERIC', 'SORTABLE',
    ).ok()
    for i in range(20):
        conn.execute_command('HSET', f'{{single}}:{i:02d}', 'num', i)

    prev_max_agg = _get_config_value(env, 'MAXAGGREGATERESULTS')
    try:
        _set_config_all(env, 'MAXAGGREGATERESULTS', 10)
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 0, -1)
        env.assertEqual(_extract_agg_field(res, 'num'), [str(i) for i in range(10)])

        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@num', 'ASC', 'LIMIT', 5, -1)
        env.assertEqual(_extract_agg_field(res, 'num'), [str(i) for i in range(5, 10)])

        # Unsorted LIMIT 5 -1 must also cap the prefix at MAXAGGREGATERESULTS (10 - 5 = 5 rows),
        # regardless of whether documents are spread across shards or concentrated on one shard.
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', 5, -1, 'LOAD', 1, '@num')
        env.assertEqual(len(res) - 1, 5, message=res)

        res = env.cmd('FT.AGGREGATE', 'idx_single', '*', 'LIMIT', 5, -1, 'LOAD', 1, '@num')
        env.assertEqual(len(res) - 1, 5, message=res)

        _set_config_all(env, 'MAXAGGREGATERESULTS', 0)
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', 0, -1)
        env.assertEqual(len(res) - 1, 0, message=res)
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', 5, -1)
        env.assertEqual(len(res) - 1, 0, message=res)
    finally:
        _set_config_all(env, 'MAXAGGREGATERESULTS', prev_max_agg)


def testSearchLimitUnlimited(env):
    """FT.SEARCH LIMIT <offset> -1 skips offset docs and returns all remaining matches."""
    _create_docs_index(env, count=20)

    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', 0, -1)
    env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(20)])

    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', 5, -1)
    env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(5, 20)])

    # Non-numeric SORTBY exercises RPSorter.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'name', 'DESC', 'LIMIT', 6, -1)
    env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(13, -1, -1)])

    # Unsorted LIMIT 5 -1 returns all 15 remaining docs.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 5, -1)
    env.assertEqual(res[0], 20, message=res)
    env.assertEqual(len(res) - 1, 15, message=res)

    # Offset >= total returns zero docs.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', 20, -1)
    env.assertEqual(res, [20])


def testSearchLimitUnlimitedRespectsMaxSearchResults(env):
    """FT.SEARCH LIMIT <offset> -1 respects finite and zero MAXSEARCHRESULTS caps, including optimized WITHOUTCOUNT queries."""
    _create_docs_index(env, count=20)
    prev_max_search = _get_config_value(env, 'MAXSEARCHRESULTS')
    try:
        _set_config_all(env, 'MAXSEARCHRESULTS', 10)

        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', 0, -1)
        env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(10)])

        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', 5, -1)
        env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(5, 10)])

        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'name', 'ASC', 'LIMIT', 5, -1)
        env.assertEqual(res, [20] + [f'doc:{i:02d}' for i in range(5, 10)])

        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 5, -1)
        env.assertEqual(res[0], 20, message=res)
        env.assertEqual(len(res) - 1, 5, message=res)

        # WITHOUTCOUNT exercises Q_OPT_PARTIAL_RANGE (numeric SORTBY) and Q_OPT_NO_SORTER (unsorted).
        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'WITHOUTCOUNT', 'SORTBY', 'num', 'ASC', 'LIMIT', 5, -1)
        env.assertEqual(res[1:], [f'doc:{i:02d}' for i in range(5, 10)], message=res)

        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'WITHOUTCOUNT', 'LIMIT', 5, -1)
        env.assertEqual(len(res) - 1, 5, message=res)

        if not env.isCluster():
            # Confirm the numeric optimizer actually ran in partial-range mode for WITHOUTCOUNT + SORTBY num + LIMIT 5 -1.
            profile = env.cmd(
                'FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*',
                'NOCONTENT', 'WITHOUTCOUNT', 'SORTBY', 'num', 'ASC', 'LIMIT', '5', '-1',
            )
            env.assertIn('OPTIMIZER', str(profile), message=profile)
            env.assertIn('Query partial range', str(profile), message=profile)

        env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 15, -1).error().contains(
            'OFFSET exceeds maximum of 10'
        )

        # MAXSEARCHRESULTS 0: LIMIT 0 -1 returns count only; non-zero offset errors.
        _set_config_all(env, 'MAXSEARCHRESULTS', 0)
        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, -1)
        env.assertEqual(res, [20])
        env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 5, -1).error().contains(
            'OFFSET exceeds maximum of 0'
        )
    finally:
        _set_config_all(env, 'MAXSEARCHRESULTS', prev_max_search)


def testSearchLimitUnlimitedKnnAndWireEdgeCases(env):
    """FT.SEARCH LIMIT <offset> -1 handles KNN K > MAXSEARCHRESULTS, repeated LIMIT, and LIMIT as a data token."""
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'idx', 'PREFIX', '2', 'doc:', 'LIMIT', 'SCHEMA',
        'name', 'TEXT', 'SORTABLE',
        'cat', 'TAG', 'SORTABLE',
        'num', 'NUMERIC', 'SORTABLE',
    ).ok()
    for i in range(10):
        conn.execute_command('HSET', f'doc:{i:02d}', 'name', f'item_{i:02d}', 'cat', f'g{i % 4}', 'num', i)
    conn.execute_command('HSET', 'LIMIT', 'name', 'item_limit', 'cat', 'glim', 'num', 99)

    _create_hybrid_index(env, count=10)
    qvec = np.array([1.0, 1.0], dtype=np.float32).tobytes()

    # INKEYS containing an indexed document literally named "LIMIT" must match it and not leak -1.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'INKEYS', '3', 'LIMIT', 'doc:00', 'doc:01', 'LIMIT', '0', '-1')
    env.assertEqual(res[0], 3, message=res)
    env.assertEqual(sorted(res[1:]), ['LIMIT', 'doc:00', 'doc:01'])

    # Repeated LIMIT clauses: last LIMIT wins, no double offset and no leaked -1 on shard wire.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'num', 'ASC', 'LIMIT', '0', '3', 'LIMIT', '5', '-1')
    env.assertEqual(res, [11] + [f'doc:{i:02d}' for i in range(5, 10)] + ['LIMIT'])

    res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', '0', '-1', 'LIMIT', '0', '0')
    env.assertEqual(res, [11])

    # FT.PROFILE with query text literally "LIMIT" must rewrite the LIMIT clause, not the query.
    profile = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'LIMIT', 'NOCONTENT', 'LIMIT', '0', '-1')
    env.assertEqual(profile[0], [0], message=profile)

    # Large offset (2^31) under unlimited cap must not wrap uint32_t resultLimit.
    prev_max_search = _get_config_value(env, 'MAXSEARCHRESULTS')
    prev_max_agg = _get_config_value(env, 'MAXAGGREGATERESULTS')
    try:
        _set_config_all(env, 'MAXSEARCHRESULTS', -1)
        _set_config_all(env, 'MAXAGGREGATERESULTS', -1)
        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', '2147483648', '-1')
        env.assertEqual(res, [11])
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', '2147483648', '-1')
        env.assertEqual(len(res) - 1, 0, message=res)

        _set_config_all(env, 'MAXSEARCHRESULTS', 3)
        res = env.cmd(
            'FT.SEARCH', 'hidx', '*=>[KNN 5 @vec $BLOB]',
            'PARAMS', '2', 'BLOB', qvec,
            'NOCONTENT', 'LIMIT', '0', '-1', 'DIALECT', '2',
        )
        env.assertEqual(len(res) - 1, 3, message=res)

        res = env.cmd(
            'FT.SEARCH', 'hidx', '*=>[KNN 5 @vec $BLOB]',
            'PARAMS', '2', 'BLOB', qvec,
            'NOCONTENT', 'LIMIT', '2', '-1', 'DIALECT', '2',
        )
        env.assertEqual(len(res) - 1, 1, message=res)

        _set_config_all(env, 'MAXSEARCHRESULTS', 0)
        res = env.cmd(
            'FT.SEARCH', 'hidx', '*=>[KNN 5 @vec $BLOB]',
            'PARAMS', '2', 'BLOB', qvec,
            'NOCONTENT', 'LIMIT', '0', '-1', 'DIALECT', '2',
        )
        env.assertEqual(len(res) - 1, 0, message=res)
    finally:
        _set_config_all(env, 'MAXSEARCHRESULTS', prev_max_search)
        _set_config_all(env, 'MAXAGGREGATERESULTS', prev_max_agg)


def testHybridLimitUnlimited(env):
    """FT.HYBRID LIMIT <offset> -1 returns all post-offset merged rows, respecting MAXSEARCHRESULTS and 64-bit offsets."""
    _create_hybrid_index(env, count=16)
    qvec = np.array([1.0, 1.0], dtype=np.float32).tobytes()
    base = [
        'FT.HYBRID', 'hidx',
        'SEARCH', 'hello',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '16',
        'COMBINE', 'RRF', '2', 'WINDOW', '16',
        'PARAMS', '2', 'BLOB', qvec,
    ]

    # LIMIT 0 -1 returns all 16 merged rows (beyond DEFAULT_LIMIT=10).
    res = to_dict(env.cmd(*base, 'LOAD', '1', '@name', 'SORTBY', '2', '@name', 'ASC', 'LIMIT', '0', '-1'))
    names = [to_dict(r)['name'] for r in res['results']]
    env.assertEqual(names, [f'hitem_{i:02d}' for i in range(16)])

    # LIMIT 5 -1 skips 5 and returns remaining 11.
    res = to_dict(env.cmd(*base, 'LOAD', '1', '@name', 'SORTBY', '2', '@name', 'ASC', 'LIMIT', '5', '-1'))
    names = [to_dict(r)['name'] for r in res['results']]
    env.assertEqual(names, [f'hitem_{i:02d}' for i in range(5, 16)])

    # NOSORT + LIMIT 5 -1 returns 11 rows.
    res = to_dict(env.cmd(*base, 'NOSORT', 'LIMIT', '5', '-1'))
    env.assertEqual(len(res['results']), 11, message=res)

    # 64-bit offset boundary (2^32): must not truncate to 0 in RPPager.
    res = to_dict(env.cmd(*base, 'LIMIT', '4294967296', '1'))
    env.assertEqual(res['results'], [], message=res)

    prev_max_search = _get_config_value(env, 'MAXSEARCHRESULTS')
    try:
        _set_config_all(env, 'MAXSEARCHRESULTS', 10)
        capped_base = [
            'FT.HYBRID', 'hidx',
            'SEARCH', 'hello',
            'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '10',
            'COMBINE', 'RRF', '2', 'WINDOW', '10',
            'PARAMS', '2', 'BLOB', qvec,
        ]
        res = to_dict(env.cmd(*capped_base, 'LOAD', '1', '@name', 'SORTBY', '2', '@name', 'ASC', 'LIMIT', '5', '-1'))
        env.assertEqual(len(res['results']), 5, message=res)

        res = to_dict(env.cmd(*capped_base, 'NOSORT', 'LIMIT', '5', '-1'))
        env.assertEqual(len(res['results']), 5, message=res)

        _set_config_all(env, 'MAXSEARCHRESULTS', 0)
        zero_base = [
            'FT.HYBRID', 'hidx',
            'SEARCH', 'hello',
            'VSIM', '@vec', '$BLOB',
            'PARAMS', '2', 'BLOB', qvec,
        ]
        res = to_dict(env.cmd(*zero_base, 'LIMIT', '0', '-1'))
        env.assertEqual(res['results'], [], message=res)
        res = to_dict(env.cmd(*zero_base, 'LIMIT', '5', '-1'))
        env.assertEqual(res['results'], [], message=res)
    finally:
        _set_config_all(env, 'MAXSEARCHRESULTS', prev_max_search)


def testLimitNegativeBelowMinusOneRejected(env):
    """Negative LIMIT counts below -1 and negative offsets remain rejected on all three commands."""
    _create_docs_index(env, count=4)
    _create_hybrid_index(env, count=4)
    qvec = np.array([1.0, 1.0], dtype=np.float32).tobytes()

    for cmd in ('FT.SEARCH', 'FT.AGGREGATE'):
        env.expect(cmd, 'idx', '*', 'LIMIT', '0', '-2').error().contains('LIMIT needs two numeric arguments')
        env.expect(cmd, 'idx', '*', 'LIMIT', '2', '-2').error().contains('LIMIT needs two numeric arguments')
        env.expect(cmd, 'idx', '*', 'LIMIT', '-1', '-1').error().contains('LIMIT needs two numeric arguments')

    hybrid_base = ['FT.HYBRID', 'hidx', 'SEARCH', 'hello', 'VSIM', '@vec', '$BLOB', 'PARAMS', '2', 'BLOB', qvec]
    env.expect(*hybrid_base, 'LIMIT', '0', '-2').error().contains('LIMIT count must be a non-negative integer')
    env.expect(*hybrid_base, 'LIMIT', '-1', '-1').error().contains('LIMIT offset must be a non-negative integer')
