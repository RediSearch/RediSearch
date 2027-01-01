# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import numpy as np
from RLTest import Env
from includes import *
from common import *
import json

# Test data with deterministic vectors
test_data = {
    'doc:1': {
        'description': "red shoes",
        'embedding': [0.0, 0.0],
        "category": "shoes"
    },
    'doc:2': {
        'description': "red running shoes",
        'embedding': [1.0, 0.0],
        "category": "shoes"
    },
    'doc:3': {
        'description': "running gear and many different shoes",
        'embedding': [0.0, 1.0],
        "category": "gear"
    },
    'doc:4': {
        'description': "blue shoes",
        'embedding': [1.0, 1.0],
        "category": "shoes"
    }
}


def setup_basic_index(env):
    """Setup basic JSON index with test data"""
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE idx ON JSON '
        'SCHEMA $.description AS description TEXT '
        '$.category AS category TAG '
        '$.embedding AS embedding VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2').ok()

    for doc_id, doc_data in test_data.items():
        json_doc = {
            "description": doc_data["description"],
            "category": doc_data["category"],
            "embedding": doc_data["embedding"]
        }
        conn.execute_command('JSON.SET', doc_id, '$', json.dumps(json_doc))


def test_hybrid_vector_knn():
    env = Env()
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'green',
        'VSIM' ,'@embedding', '$BLOB', 'KNN', '2', 'K', '1',
        'PARAMS', '2', 'BLOB', vector_blob)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(count, len(results.keys()))
    env.assertTrue(set(results.keys()) == {"doc:2"})


def test_hybrid_vector_knn_with_filter():
    env = Env()
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'green',
        'VSIM' ,'@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'FILTER', '@description:blue',
        'PARAMS', '2', 'BLOB', vector_blob)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(count, len(results.keys()))
    env.assertTrue(set(results.keys()) == {"doc:4"})


def test_hybrid_vector_range():
    env = Env()
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'green',
        'VSIM' ,'@embedding', '$BLOB', 'RANGE', '2', 'RADIUS', '1',
        'PARAMS', '2', 'BLOB', vector_blob)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(count, len(results.keys()))
    env.assertTrue(set(results.keys()) == {"doc:2", "doc:4"})


def test_hybrid_vector_range_with_filter():
    env = Env()
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'green',
        'VSIM' ,'@embedding', '$BLOB', 'RANGE', '2', 'RADIUS', '1',
        'FILTER', '@description:blue',
        'PARAMS', '2', 'BLOB', vector_blob)
    results, count = get_results_from_hybrid_response(response)
    env.assertTrue(set(results.keys()) == {"doc:4"})
    env.assertEqual(count, len(results.keys()))


def test_hybrid_vector_range_with_filter_and_limit():
    env = Env()
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'green',
        'VSIM' ,'@embedding', '$BLOB', 'RANGE', '2', 'RADIUS', '1',
        'FILTER', '@description:blue', 'LIMIT', '0', '1',
        'PARAMS', '2', 'BLOB', vector_blob)
    results, count = get_results_from_hybrid_response(response)
    env.assertTrue(set(results.keys()) == {"doc:4"})
    env.assertEqual(count, len(results.keys()))


def test_knn_default_output():
    env = Env(protocol=3)
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'blue',
        'VSIM' ,'@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'COMBINE', 'RRF', '2', 'CONSTANT', '3',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 2)
    env.assertEqual(len(response['results']), 2)
    # DocId     | SEARCH_RANK | VECTOR_RANK | SCORE
    # ----------------------------------------------------
    # doc:4    | 1           | 2           | 1/4 + 1/5 = 0.45
    # doc:2    | -           | 1           |  0  + 1/4 = 0.25
    env.assertEqual(response['results'][0]['__key'], "doc:4")
    env.assertEqual(response['results'][0]['__score'], "0.45")
    env.assertEqual(response['results'][1]['__key'], "doc:2")
    env.assertEqual(response['results'][1]['__score'], "0.25")

def test_knn_reduce():
    env = Env(protocol=3)
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', '*',
        'VSIM' ,'@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'GROUPBY', '1', '@category', 'REDUCE', 'COUNT', '0', 'AS', 'count',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 2)
    env.assertEqual(len(response['results']), 2)
    # The order of the groups themselves is not guaranteed, so compare them by category
    # regardless of order.
    counts_by_category = {row['category']: row['count'] for row in response['results']}
    env.assertEqual(counts_by_category, {"shoes": "3", "gear": "1"})

def test_knn_load():
    env = Env(protocol=3)
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', 'blue',
        'VSIM' ,'@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'LOAD', '6', '@__key', 'AS', 'my_key', '$.description', 'AS', 'my_desc',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 2)
    env.assertEqual(len(response['results']), 2)
    env.assertEqual(response['results'][0]['my_key'], "doc:4")
    env.assertEqual(response['results'][0]['my_desc'], "blue shoes")
    env.assertEqual(response['results'][1]['my_key'], "doc:2")
    env.assertEqual(response['results'][1]['my_desc'], "red running shoes")


def test_limit():
    env = Env(protocol=3)
    setup_basic_index(env)
    vector_blob = np.array([1.2, 0.2]).astype(np.float32).tobytes()

    search_query = 'red shoes=>{$weight:3.0} running =>{$weight:2.0}'
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', search_query,
        'VSIM' ,'@embedding', '$BLOB',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 4)
    env.assertEqual(len(response['results']), 4)
    expected_key_0 = response['results'][0]['__key']
    expected_key_1 = response['results'][1]['__key']
    expected_key_2 = response['results'][2]['__key']
    expected_key_3 = response['results'][3]['__key']

    # Test limit 0,0
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', search_query,
        'VSIM' ,'@embedding', '$BLOB',
        'LIMIT', '0', '0',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 4)
    env.assertEqual(len(response['results']), 0)
    env.assertEqual(response['results'], [])

    # Test limit 0,2
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', search_query,
        'VSIM' ,'@embedding', '$BLOB',
        'LIMIT', '0', '2',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 4)
    env.assertEqual(len(response['results']), 2)
    env.assertEqual(response['results'][0]['__key'], expected_key_0)
    env.assertEqual(response['results'][1]['__key'], expected_key_1)

    # Test limit 3,1
    response = env.cmd(
        'FT.HYBRID', 'idx', 'SEARCH', search_query,
        'VSIM' ,'@embedding', '$BLOB',
        'LIMIT', '3', '1',
        'PARAMS', '2', 'BLOB', vector_blob)
    env.assertEqual(response['total_results'], 4)
    env.assertEqual(len(response['results']), 1)
    env.assertEqual(response['results'][0]['__key'], expected_key_3)


def _setup_sortable_json_index(env, include_null_doc=False):
    """Create a JSON index with SORTABLE numeric and tag fields."""
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
        '$.description', 'AS', 'description', 'TEXT',
        '$.category', 'AS', 'category', 'TAG', 'SORTABLE',
        '$.price', 'AS', 'price', 'NUMERIC', 'SORTABLE',
        '$.embedding', 'AS', 'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()

    docs = {
        'doc:1': {'description': 'red shoes', 'category': 'shoes', 'price': 20, 'embedding': [0.0, 0.0]},
        'doc:2': {'description': 'red running shoes', 'category': 'shoes', 'price': 40, 'embedding': [1.0, 0.0]},
        'doc:3': {'description': 'running gear', 'category': 'gear', 'price': 10, 'embedding': [0.0, 1.0]},
        'doc:4': {'description': 'blue shoes', 'category': 'shoes', 'embedding': [1.0, 1.0]},
    }
    if include_null_doc:
        docs['doc:5'] = {'description': 'green shoes', 'category': 'shoes', 'price': None, 'embedding': [0.5, 0.5]}

    for doc_id, doc in docs.items():
        conn.execute_command('JSON.SET', doc_id, '$', json.dumps(doc))


def test_json_sortable_fields_without_load():
    """APPLY, FILTER, SORTBY, and GROUPBY must work on JSON SORTABLE fields without explicit LOAD."""
    env = Env(protocol=3)  # protocol=3 for dict results and warnings check
    _setup_sortable_json_index(env)
    vector_blob = np.array([1.2, 0.2], dtype=np.float32).tobytes()

    # APPLY + SORTBY (including doc:4 which omits $.price)
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'shoes',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', 'exists(@price)', 'AS', 'has_price',
        'FILTER', '@has_price == 1',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'SORTBY', '2', '@doubled', 'DESC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(res['results'], [
        {'__key': 'doc:2', '__score': ANY, 'price': '40', 'has_price': '1', 'doubled': '80'},
        {'__key': 'doc:1', '__score': ANY, 'price': '20', 'has_price': '1', 'doubled': '40'},
        {'__key': 'doc:3', '__score': ANY, 'price': '10', 'has_price': '1', 'doubled': '20'},
    ], message=res)

    # FILTER + SORTBY on @price directly
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'shoes',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', 'exists(@price) && @price >= 20',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(res['results'], [
        {'__key': 'doc:1', '__score': ANY, 'price': '20'},
        {'__key': 'doc:2', '__score': ANY, 'price': '40'},
    ], message=res)

    # GROUPBY on SORTABLE TAG + REDUCE SUM on SORTABLE NUMERIC
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@category',
        'REDUCE', 'COUNT', '0', 'AS', 'count',
        'REDUCE', 'SUM', '1', '@price', 'AS', 'total_price',
        'SORTBY', '2', '@category', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(
        res['results'],
        [
            {'category': 'gear', 'count': '1', 'total_price': '10'},
            {'category': 'shoes', 'count': '3', 'total_price': '60'},
        ],
        message=res,
    )


def test_json_sortable_null_field_reads_from_sorting_vector():
    """A JSON null in a SORTABLE field behaves as absent (exists()==0, omitted) in both standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for full row dict and warnings check
    _setup_sortable_json_index(env, include_null_doc=True)
    vector_blob = np.array([0.5, 0.5], dtype=np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'green',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '1',
        'APPLY', 'exists(@price)', 'AS', 'has_price',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(res['results'], [
        {'__key': 'doc:5', '__score': ANY, 'has_price': '0'},
    ], message=res)


def test_json_sortable_multivalue_numeric_without_load():
    """Multi-value JSON NUMERIC SORTABLE arrays use the first element (and empty arrays are absent) in standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for full row dict and warnings check
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'mv_idx', 'ON', 'JSON', 'SCHEMA',
        '$.description', 'AS', 'description', 'TEXT',
        '$.price', 'AS', 'price', 'NUMERIC', 'SORTABLE',
        '$.embedding', 'AS', 'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({
        'description': 'multi', 'price': [15, 30], 'embedding': [0.0, 0.0]
    }))
    conn.execute_command('JSON.SET', 'doc:2', '$', json.dumps({
        'description': 'empty', 'price': [], 'embedding': [1.0, 0.0]
    }))
    vector_blob = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'mv_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'APPLY', 'exists(@price)', 'AS', 'has_price',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    by_key = {r['__key']: r for r in res['results']}
    env.assertEqual(by_key, {
        'doc:1': {'__key': 'doc:1', '__score': ANY, 'price': '15', 'has_price': '1'},
        'doc:2': {'__key': 'doc:2', '__score': ANY, 'has_price': '0'},
    }, message=res)


def test_json_load_star_with_sortable_apply():
    """LOAD * combined with APPLY on a JSON SORTABLE field must work in both standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for dict results and warnings check
    _setup_sortable_json_index(env)
    vector_blob = np.array([1.2, 0.2], dtype=np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2', 'FILTER', '@description:red',
        'LOAD', '*',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual([(r['price'], r['doubled']) for r in res['results']], [
        ('20', '40'),
        ('40', '80'),
    ], message=res)


@skip(no_json=True)
def test_json_sortable_multivalue_numeric_without_load_dialect4():
    """JSON NUMERIC SORTABLE arrays and empty arrays must match standalone under DEFAULT_DIALECT 4."""
    env = Env(protocol=3, moduleArgs='DEFAULT_DIALECT 4')  # protocol=3 for dict inspection
    conn = env.getClusterConnectionIfNeeded()

    env.expect(
        'FT.CREATE', 'idx_d4', 'ON', 'JSON', 'PREFIX', '1', 'doc:', 'SCHEMA',
        '$.price', 'AS', 'price', 'NUMERIC', 'SORTABLE',
        '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()

    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({'price': [15, 30], 'vec': [1.0, 0.0]}))
    conn.execute_command('JSON.SET', 'doc:2', '$', json.dumps({'price': [], 'vec': [0.8, 0.2]}))
    conn.execute_command('JSON.SET', 'doc:3', '$', json.dumps({'price': None, 'vec': [0.5, 0.5]}))
    conn.execute_command('JSON.SET', 'doc:4', '$', json.dumps({'price': 40, 'vec': [0.0, 1.0]}))

    vector_blob = np.array([1.0, 0.0], dtype=np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'idx_d4',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', 'exists(@price)', 'AS', 'has_price',
        'SORTBY', '2', '@__key', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual([(r['__key'], r['has_price']) for r in res['results']], [
        ('doc:1', '1'),
        ('doc:2', '0'),
        ('doc:3', '0'),
        ('doc:4', '1'),
    ], message=res)

    res = env.cmd(
        'FT.HYBRID', 'idx_d4',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', 'exists(@price)',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual([(r['__key'], r['doubled']) for r in res['results']], [
        ('doc:1', '30'),
        ('doc:4', '80'),
    ], message=res)


def _run_json_sortable_tag_text_bool_check(module_args):
    env = Env(protocol=3, moduleArgs=module_args)  # protocol=3 for full dict inspection
    conn = env.getClusterConnectionIfNeeded()

    env.expect(
        'FT.CREATE', 'idx_tag', 'ON', 'JSON', 'PREFIX', '1', 'doc:', 'SCHEMA',
        '$.category', 'AS', 'category', 'TAG', 'SORTABLE',
        '$.title', 'AS', 'title', 'TEXT', 'SORTABLE',
        '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()

    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({
        'category': ['Shoes', 'Gear'],
        'title': ['Hello "world"', 'Second'],
        'vec': [1.0, 0.0],
    }))
    conn.execute_command('JSON.SET', 'doc:2', '$', json.dumps({
        'category': True,
        'title': '[WIP] Note',
        'vec': [0.8, 0.2],
    }))
    conn.execute_command('JSON.SET', 'doc:3', '$', json.dumps({
        'category': False,
        'title': [],
        'vec': [0.5, 0.5],
    }))
    conn.execute_command('JSON.SET', 'doc:4', '$', json.dumps({
        'category': [],
        'title': 'Plain',
        'vec': [0.0, 1.0],
    }))

    vector_blob = np.array([1.0, 0.0], dtype=np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'idx_tag',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', 'exists(@category)', 'AS', 'has_cat',
        'APPLY', 'exists(@title)', 'AS', 'has_title',
        'SORTBY', '2', '@__key', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(
        [(r['__key'], r['has_cat'], r.get('category'), r['has_title'], r.get('title'))
         for r in res['results']],
        [
            ('doc:1', '1', 'Shoes', '1', 'Hello "world"'),
            ('doc:2', '1', 'true', '1', '[WIP] Note'),
            ('doc:3', '1', 'false', '0', None),
            ('doc:4', '0', None, '1', 'Plain'),
        ],
        message=(module_args, res),
    )

    # FILTER on boolean TAG matches the stringified sorting-vector value "true".
    res = env.cmd(
        'FT.HYBRID', 'idx_tag',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', 'exists(@category) && @category == "true"',
        'SORTBY', '2', '@__key', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(
        [(r['__key'], r['category']) for r in res['results']],
        [('doc:2', 'true')],
        message=(module_args, res),
    )

    # SORTBY on TAG orders by Trio.Left ('Shoes' < 'false' < 'true', with absent doc:4 first/last).
    res = env.cmd(
        'FT.HYBRID', 'idx_tag',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', 'exists(@category)',
        'SORTBY', '2', '@category', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(
        [(r['__key'], r['category']) for r in res['results']],
        [('doc:1', 'Shoes'), ('doc:3', 'false'), ('doc:2', 'true')],
        message=(module_args, res),
    )

    # GROUPBY on category including boolean TAGs ('true', 'false'), array ('Shoes'), and absent ([]).
    res = env.cmd(
        'FT.HYBRID', 'idx_tag',
        'SEARCH', '*',
        'VSIM', '@vec', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@category',
        'REDUCE', 'COUNT', '0', 'AS', 'cnt',
        'SORTBY', '2', '@category', 'ASC',
        'PARAMS', '2', 'BLOB', vector_blob,
    )
    env.assertEqual(res['warnings'], [], message=res)
    env.assertEqual(
        {(r.get('category'), r['cnt']) for r in res['results']},
        {(None, '1'), ('Shoes', '1'), ('false', '1'), ('true', '1')},
        message=(module_args, res),
    )


@skip(no_json=True)
def test_json_sortable_tag_text_arrays_and_bool_tag_without_load():
    """JSON TAG/TEXT SORTABLE arrays, empty arrays, bracketed scalars, and boolean TAGs must match standalone in dialect 2."""
    _run_json_sortable_tag_text_bool_check('')


@skip(no_json=True)
def test_json_sortable_tag_text_arrays_and_bool_tag_without_load_dialect4():
    """JSON TAG/TEXT SORTABLE arrays, empty arrays, bracketed scalars, and boolean TAGs must match standalone in dialect 4."""
    _run_json_sortable_tag_text_bool_check('DEFAULT_DIALECT 4')
