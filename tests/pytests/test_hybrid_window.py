# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import struct
from unittest.mock import ANY

from common import getConnectionByEnv, get_results_from_hybrid_response, to_dict


def test_large_window_preserves_results(env):
    """The largest accepted WINDOW keeps the same results without allocating for absent
    documents, and a WINDOW above min(MAX_HYBRID_WINDOW, MAXSEARCHRESULTS) is rejected."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT',
               'vector', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    blob = struct.pack('ff', 1.0, 2.0)
    getConnectionByEnv(env).execute_command('HSET', '{doc}:1', 'text', 'hello', 'vector', blob)

    for method in ('LINEAR', 'RRF'):
        query = ['FT.HYBRID', 'idx', 'SEARCH', '*', 'VSIM', '@vector', '$BLOB',
                 'KNN', '2', 'K', '1', 'COMBINE', method, '2', 'WINDOW']
        params = ['PARAMS', '2', 'BLOB', blob]
        expected = env.cmd(*query, '10', *params)
        results, _ = get_results_from_hybrid_response(expected)
        env.assertEqual(list(results), ['{doc}:1'])
        expected = to_dict(expected)
        expected['execution_time'] = ANY
        # The default MAXSEARCHRESULTS (1000000) is below MAX_HYBRID_WINDOW, so it caps WINDOW.
        env.assertEqual(to_dict(env.cmd(*query, '1000000', *params)), expected)
        env.expect(*query, '1000001', *params).error().contains('WINDOW: Value above maximum')
        env.expect(*query, '2147483647', *params).error().contains('WINDOW: Value above maximum')
