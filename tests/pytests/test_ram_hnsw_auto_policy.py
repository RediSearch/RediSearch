# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import struct

import numpy as np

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


@skip(cluster=True)
def test_ram_hnsw_upfront_probe_uses_filter_yield():
    """A matching prefix finishes in BATCHES, and a prefix with no matches falls back."""
    env = Env(protocol=3)
    conn = env.getConnection()
    policy = 'search-_ram-hnsw-auto-policy'
    refinement = 'search-_ram-hnsw-auto-refinement'
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:',
               'SCHEMA', 'tag', 'TAG', 'v', 'VECTOR', 'HNSW', 10,
               'TYPE', 'FLOAT32', 'DIM', 1024, 'DISTANCE_METRIC', 'COSINE',
               'M', 4, 'EF_CONSTRUCTION', 8).ok()

    # Two disjoint 20% unions trigger the expensive upfront BF decision.
    # Vectors in one union align with the query and those in the other point away.
    rng = np.random.default_rng(87666)
    query = np.zeros(1024, dtype=np.float32)
    query[0] = 1.0
    tags = ('near_a', 'near_b', 'far_a', 'far_b') + ('other',) * 6
    for start in range(0, 48_000, 1_000):
        vectors = rng.standard_normal((1_000, 1024), dtype=np.float32)
        vectors[0::10, 0] += 24
        vectors[1::10, 0] += 24
        vectors[2::10, 0] -= 24
        vectors[3::10, 0] -= 24
        pipe = conn.pipeline(transaction=False)
        for offset, vector in enumerate(vectors):
            pipe.hset(f'doc:{start + offset}', mapping={'tag': tags[offset % 10], 'v': vector.tobytes()})
        pipe.execute()
    waitForIndex(env, 'idx')

    def profile(tag):
        reply = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY',
                        f'(@tag:{{{tag}_a}} | @tag:{{{tag}_b}})=>[KNN 5 @v $q EF_RUNTIME 64]',
                        'PARAMS', 2, 'q', query.tobytes(), 'NOCONTENT', 'DIALECT', 2, 'TIMEOUT', 30000)
        shard, = reply['Profile']['Shards']
        env.assertEqual(len(reply['Results']['results']), 5, message=reply['Results'])
        return shard['Iterators profile']

    try:
        env.expect('CONFIG', 'SET', policy, 'yes').ok()
        for tag in ('near', 'far'):
            baseline = profile(tag)
            env.assertEqual(baseline['Vector search mode'], 'HYBRID_ADHOC_BF', message=baseline)
            env.assertFalse('RAM upfront probe candidates' in baseline, message=baseline)

        for variant in ('probe', 'both'):
            env.expect('CONFIG', 'SET', refinement, variant).ok()
            for tag, expected in (('near', 'HYBRID_BATCHES'), ('far', 'HYBRID_BATCHES_TO_ADHOC_BF')):
                result = profile(tag)
                env.assertEqual(result['RAM upfront probe candidates'], 32, message=result)
                env.assertEqual(result['Batches number'], 1, message=result)
                env.assertEqual(result['Vector search mode'], expected, message=result)
    finally:
        env.expect('CONFIG', 'SET', refinement, 'off').ok()
        env.expect('CONFIG', 'SET', policy, 'no').ok()
