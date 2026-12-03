# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import numpy as np
from common import waitForIndex, skip

MAX_KNN_K = (1 << 58)
MIN_KNN_K = 1

def create_hybrid_index(env):
    conn = env.getClusterConnectionIfNeeded()
    env.expect('FT.CREATE', 'idx', 'SCORE_FIELD', 'my_score',
            'SCHEMA',
            'text', 'TEXT',
            'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
                'DISTANCE_METRIC', 'L2',
            ).ok()

    vec1 = np.array([0.1, 0.1], dtype=np.float32).tobytes()
    conn.execute_command('HSET', 'doc1', 'text', 'hello', 'vec', vec1)
    waitForIndex(env, 'idx')
    return vec1

@skip(cluster=True)
def test_hybrid_rrf_extreme_constant(env):
    vec1 = create_hybrid_index(env)

    HYBRID_MIN_RRF_CONSTANT = 0.0
    HYBRID_MAX_RRF_CONSTANT = 100000.0
    # A value inside the limit
    res1 = env.cmd('FT.HYBRID', 'idx',
                   'SEARCH', 'hello',
                   'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
                   'COMBINE', 'RRF', '2', 'CONSTANT', HYBRID_MAX_RRF_CONSTANT,
                   'PARAMS', '2', 'v', vec1)
    env.assertEqual(res1[1], 1)

    # A value inside the limit (scientific notation)
    res1 = env.cmd('FT.HYBRID', 'idx',
                   'SEARCH', 'hello',
                   'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
                   'COMBINE', 'RRF', '2', 'CONSTANT', '1e2',
                   'PARAMS', '2', 'v', vec1)
    env.assertEqual(res1[1], 1)

    # A value above the limit, should throw an error
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', '*',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
               'COMBINE', 'RRF', '2', 'CONSTANT', str(HYBRID_MAX_RRF_CONSTANT + 0.1),
               'PARAMS', '2', 'v', vec1).error().contains('Value above maximum')

    # A value above the limit (scientific notation), should throw an error
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', '*',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
               'COMBINE', 'RRF', '2', 'CONSTANT', '1e6',
               'PARAMS', '2', 'v', vec1).error().contains('Value above maximum')

    # Zero is the minimum and must be accepted: with rank >= 1, the RRF
    # denominator (constant + rank) is still >= 1 so there is no div-by-zero.
    res1 = env.cmd('FT.HYBRID', 'idx',
                   'SEARCH', 'hello',
                   'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
                   'COMBINE', 'RRF', '2', 'CONSTANT', '0',
                   'PARAMS', '2', 'v', vec1)
    env.assertEqual(res1[1], 1)

    # A negative value, should throw an error
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', '*',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
               'COMBINE', 'RRF', '2', 'CONSTANT', '-0.1',
               'PARAMS', '2', 'v', vec1).error().contains('Value below minimum')

    # A value below the limit (scientific notation), should throw an error
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', '*',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
               'COMBINE', 'RRF', '2', 'CONSTANT', '-1e1',
               'PARAMS', '2', 'v', vec1).error().contains('Value below minimum')

    # NaN must be rejected: comparisons against NaN are always false, so a naive
    # range check (val < min || val > max) lets NaN through and propagates it
    # into RRF scoring. Cover the common spellings strtod() accepts.
    for bad in ('nan', 'NaN', '-nan', 'nan(0)'):
        env.expect('FT.HYBRID', 'idx',
                   'SEARCH', '*',
                   'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
                   'COMBINE', 'RRF', '2', 'CONSTANT', bad,
                   'PARAMS', '2', 'v', vec1).error()

    # ±inf must be rejected as well; strtod() parses these to ±HUGE_VAL, which
    # AC_GetDouble already rejects, but assert it here so the contract is pinned.
    for bad in ('inf', '-inf', 'infinity', '-infinity'):
        env.expect('FT.HYBRID', 'idx',
                   'SEARCH', '*',
                   'VSIM', '@vec', '$v', 'KNN', '2', 'K', '10',
                   'COMBINE', 'RRF', '2', 'CONSTANT', bad,
                   'PARAMS', '2', 'v', vec1).error()


@skip(cluster=True)
def test_hybrid_knn_k_bounds(env):
    vec1 = create_hybrid_index(env)

    # Valid K
    res = env.cmd('FT.HYBRID', 'idx',
                  'SEARCH', 'hello',
                  'VSIM', '@vec', '$v', 'KNN', '2', 'K', str(MAX_KNN_K),
                  'PARAMS', '2', 'v', vec1)
    env.assertEqual(res[1], 1)

    # Valid K (scientific notation)
    res = env.cmd('FT.HYBRID', 'idx',
                  'SEARCH', 'hello',
                  'VSIM', '@vec', '$v', 'KNN', '2', 'K', '1e3',
                  'PARAMS', '2', 'v', vec1)
    env.assertEqual(res[1], 1)

    # Invalid K (negative)
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', 'hello',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '-1',
               'PARAMS', '2', 'v', vec1).error().contains('Invalid K value')

    # Invalid K (below MIN_KNN_K)
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', 'hello',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', str(MIN_KNN_K - 1),
               'PARAMS', '2', 'v', vec1).error().contains('Invalid K value')

    # Invalid K (above MAX_KNN_K)
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', 'hello',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', str(MAX_KNN_K + 1),
               'COMBINE', 'LINEAR', '4', 'ALPHA', '0.5', 'BETA', '0.5',
               'PARAMS', '2', 'v', vec1).error().contains('KNN K parameter is too large')

    # Invalid K (scientific notation)
    env.expect('FT.HYBRID', 'idx',
               'SEARCH', 'hello',
               'VSIM', '@vec', '$v', 'KNN', '2', 'K', '1e19',
               'COMBINE', 'LINEAR', '4', 'ALPHA', '0.5', 'BETA', '0.5',
               'PARAMS', '2', 'v', vec1).error().contains('Invalid K value')
