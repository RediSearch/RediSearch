# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import struct

from common import *


@skip(cluster=True)
def test_ram_hnsw_auto_policy_toggle():
    env = Env(protocol=3)
    conn = env.getConnection()
    option = 'search-_ram-hnsw-auto-policy'
    refinement = 'search-_ram-hnsw-auto-refinement'
    env.expect('CONFIG', 'GET', option).equal({option: 'no'})
    env.expect('CONFIG', 'GET', refinement).equal({refinement: 'off'})
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 'tag', 'TAG', 'vec',
               'VECTOR', 'HNSW', 6, 'TYPE', 'FLOAT32', 'DIM', 128,
               'DISTANCE_METRIC', 'COSINE').ok()
    fmt = '<128f'
    query_vector = struct.pack(fmt, 1.0, *([0.0] * 127))
    pipe = conn.pipeline(transaction=False)
    for i in range(1000):
        vector = struct.pack(fmt, 1.0, i / 1000, *([0.0] * 126))
        pipe.hset(f'doc:{i}', mapping={'tag': 'sparse' if i < 50 else 'broad', 'vec': vector})
    pipe.execute()
    waitForIndex(env, 'idx')

    def vector_profile(predicate, policy=''):
        reply = conn.execute_command(
            'FT.PROFILE', 'idx', 'SEARCH', 'QUERY', f'({predicate})=>[KNN 5 @vec $q{policy}]',
            'PARAMS', 2, 'q', query_vector, 'NOCONTENT', 'DIALECT', 2)
        shard, = reply['Profile']['Shards']
        return shard['Iterators profile']

    marker = 'RAM tree initial policy'
    broad = vector_profile('@tag:{broad}')
    env.assertFalse(marker in broad)
    try:
        env.expect('CONFIG', 'SET', option, 'yes').ok()
        env.assertEqual(vector_profile('@tag:{sparse}')[marker], 'ADHOC_BF')
        env.assertEqual(vector_profile('@tag:{broad}')[marker], 'BATCHES')
        explicit = vector_profile('@tag:{broad}', ' HYBRID_POLICY ADHOC_BF')
        env.assertEqual(explicit['Vector search mode'], 'HYBRID_ADHOC_BF')
        env.assertFalse(marker in explicit)
        explicit = vector_profile('@tag:{sparse}', ' HYBRID_POLICY BATCHES')
        env.assertEqual(explicit['Vector search mode'], 'HYBRID_BATCHES')
        env.assertFalse(marker in explicit)
        env.expect('CONFIG', 'SET', refinement, 'probe').ok()
        sparse = vector_profile('@tag:{sparse}')
        env.assertEqual(sparse[marker], 'ADHOC_BF', message=sparse)
        env.assertFalse('RAM upfront probe candidates' in sparse, message=sparse)
        for value in ('switch-guard', 'both'):
            env.expect('CONFIG', 'SET', refinement, value).ok()
            env.expect('CONFIG', 'GET', refinement).equal({refinement: value})
            explicit = vector_profile('@tag:{sparse}', ' HYBRID_POLICY BATCHES')
            env.assertFalse(marker in explicit, message=explicit)
    finally:
        env.expect('CONFIG', 'SET', refinement, 'off').ok()
        env.expect('CONFIG', 'SET', option, 'no').ok()
    reverted = vector_profile('@tag:{broad}')
    env.assertFalse(marker in reverted)
    env.assertEqual(reverted['Vector search mode'], broad['Vector search mode'])
