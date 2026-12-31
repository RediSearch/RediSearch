# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import struct

from common import getConnectionByEnv, get_results_from_hybrid_response, skip, waitForIndex


def test_dense_fusion(env):
    conn = getConnectionByEnv(env)
    fields = ('title', 'image', 'description')
    schema = [token for field in fields for token in
              (field, 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 1, 'DISTANCE_METRIC', 'L2')]
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'ordinal', 'NUMERIC', *schema)
    coordinates = ((0, 2, None), (1, None, 0), (2, 0, 1), (None, 1, 2))
    for doc, row in enumerate(coordinates):
        args = [token for field, coord in zip(fields, row) if coord is not None
                for token in (field, struct.pack('f', coord))]
        conn.execute_command('HSET', f'doc:{doc}', 'ordinal', doc, *args)
    waitForIndex(env, 'idx')
    zero = struct.pack('f', 0)

    def query(order, combine):
        clauses = [token for i in order for token in ('VSIM', '@' + fields[i], '$q', 'KNN', 2, 'K', 2)]
        reply = env.cmd('FT.HYBRID', 'idx', len(order), *clauses, *combine, 'PARAMS', 2, 'q', zero)
        return get_results_from_hybrid_response(reply)[0]

    weights = (0.5, 0.3, 0.2)
    for order in ((0, 1, 2), (2, 0, 1)):
        for method in ('LINEAR', 'RRF'):
            weighted = ['COMBINE', method, 5, 'WEIGHTS', 3, *(weights[i] for i in order),
                        'YIELD_SCORE_AS', 'score']
            docs = query(order, weighted)
            env.assertEqual(set(docs), {f'doc:{i}' for i in range(4)})
            for doc, row in enumerate(coordinates):
                expected = sum(weights[i] / (1 + x*x if method == 'LINEAR' else 61 + x)
                               for i, x in enumerate(row) if x in (0, 1))
                env.assertAlmostEqual(float(docs[f'doc:{doc}']['score']), expected, delta=1e-6)

    for count in (2, 10):
        docs = query([0] * count, ['COMBINE', 'RRF', 0, 'YIELD_SCORE_AS', 'score'])
        env.assertAlmostEqual(float(docs['doc:0']['score']), count / 61, delta=1e-6)
    env.expect('FT.HYBRID', 'idx', 11, 'VSIM', '@title', '$q').error().contains('2 to 10')
    env.expect('FT.HYBRID', 'idx', 2, 'VSIM', '@title', '$q', 'VSIM', '@image', '$q',
               'COMBINE', 'LINEAR', 3, 'WEIGHTS', 1, 1).error().contains('one weight per subquery')

    named = ['VSIM', '@title', '$q', 'YIELD_SCORE_AS', 'similarity']
    env.expect('FT.HYBRID', 'idx', 3, *named, 'VSIM', '@image', '$q',
               'VSIM', '@description', '$q', 'YIELD_SCORE_AS', 'similarity',
               'PARAMS', 2, 'q', zero).error().contains('Duplicate YIELD_SCORE_AS alias')
    env.expect('FT.HYBRID', 'idx', 2, *named, 'VSIM', '@image', '$q',
               'COMBINE', 'RRF', 0, 'YIELD_SCORE_AS', 'similarity',
               'PARAMS', 2, 'q', zero).error().contains('Duplicate YIELD_SCORE_AS alias')
    distinct = env.cmd('FT.HYBRID', 'idx', 2, *named,
                       'VSIM', '@title', '$two', 'YIELD_SCORE_AS', 'other',
                       'PARAMS', 4, 'q', zero, 'two', struct.pack('f', 2))
    first = get_results_from_hybrid_response(distinct)[0]['doc:0']
    env.assertEqual(float(first['similarity']), 1.0)
    env.assertAlmostEqual(float(first['other']), 0.2, delta=1e-6)

    # Different blobs and K values make an accidental swap between clauses observable.
    reply = env.cmd('FT.HYBRID', 'idx', 3,
                    'VSIM', '@title', '$two', 'KNN', 2, 'K', 1,
                    'VSIM', '@image', '$zero', 'KNN', 2, 'K', 2,
                    'VSIM', '@description', '$one', 'YIELD_SCORE_AS', 'description_score',
                    'COMBINE', 'LINEAR', 5, 'WEIGHTS', 3, 1, 2, 3, 'YIELD_SCORE_AS', 'score',
                    'LIMIT', 0, 1, 'PARAMS', 6, 'two', struct.pack('f', 2), 'zero', zero,
                    'one', struct.pack('f', 1))
    docs, _ = get_results_from_hybrid_response(reply)
    env.assertEqual(list(docs), ['doc:2'])
    env.assertAlmostEqual(float(docs['doc:2']['score']), 6.0, delta=1e-6)

    env.assertAlmostEqual(float(docs['doc:2']['description_score']), 1.0, delta=1e-6)

    # The first arm filters out the closest title. The second arm still sees it.
    reply = env.cmd('FT.HYBRID', 'idx', 2,
                    'VSIM', '@title', '$q', 'KNN', 2, 'K', 1, 'FILTER', '@ordinal:[1 1]',
                    'VSIM', '@title', '$q', 'KNN', 2, 'K', 1,
                    'COMBINE', 'LINEAR', 4, 'WEIGHTS', 2, 3, 2, 'EXPLAINSCORE',
                    'PARAMS', 2, 'q', zero)
    docs, _ = get_results_from_hybrid_response(reply)
    env.assertEqual(set(docs), {'doc:0', 'doc:1'})
    for key, score, contribution in [('doc:0', 2.0, '2.0000 * 1.0000'),
                                     ('doc:1', 1.5, '3.0000 * 0.5000')]:
        value, explanation = docs[key]['score']
        env.assertAlmostEqual(float(value), score, delta=1e-6)
        env.assertContains(contribution, str(explanation))

    profile = env.cmd('FT.PROFILE', 'idx', 'HYBRID', 'LIMITED', 'QUERY', 3,
                      'VSIM', '@title', '$q', 'VSIM', '@image', '$q', 'VSIM', '@description', '$q',
                      'PARAMS', 2, 'q', zero)
    shards = profile['Profile']['Shards'] if isinstance(profile, dict) else profile[-1][1]
    env.assertEqual(len(shards), env.shardsCount)
    for shard in shards:
        labels = shard.keys() if isinstance(shard, dict) else shard[::2]
        for i in range(1, 4):
            env.assertIn(f'VSIM {i}', labels)


@skip(cluster=False)
def test_fusion_distinguishes_shard_local_ids(env):
    """The first document on each shard has the same ID and appears in both arms."""
    if env.shardsCount != 3:
        env.skip()
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'FLAT', 6,
               'TYPE', 'FLOAT32', 'DIM', 1, 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    keys = ('{shard:0}:a', '{shard:1}:b', '{shard:3}:c')
    for i, key in enumerate(keys):
        conn.execute_command('HSET', key, 'v', struct.pack('f', i))
    arm = ('VSIM', '@v', '$q', 'KNN', 2, 'K', 3)
    reply = env.cmd('FT.HYBRID', 'idx', 2, *arm, *arm, 'COMBINE', 'RRF', 0,
                    'YIELD_SCORE_AS', 'score', 'PARAMS', 2, 'q', struct.pack('f', 0))
    docs = get_results_from_hybrid_response(reply)[0]
    env.assertEqual(set(docs), set(keys), message=reply)
    for i, key in enumerate(keys):
        env.assertAlmostEqual(float(docs[key]['score']), 2 / (61 + i), delta=1e-6, message=reply)
