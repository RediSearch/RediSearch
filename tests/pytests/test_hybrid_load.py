# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import json
from RLTest import Env
from includes import *
from common import *

"""
The test data creates a 2D vector space with 4 documents positioned as follows:
    Coordinates:
    - key    vector       text      tag
    - doc:1: (0.0, 0.0) - "one"     both
    - doc:2: (1.0, 0.0) -           vector
    - doc:3:            - "three"   text
    - doc:4:            -           none
    - Query Vector: (1.2, 0.2)

"""

QUERY_VECTOR = np.array([1.2, 0.2]).astype(np.float32).tobytes()
expected_doc1 = [b'text', b'one', b'vector',
                 b'\x00\x00\x00\x00\x00\x00\x00\x00', b'tag', b'both']
expected_doc2 = [b'vector', b'\x00\x00\x80?\x00\x00\x00\x00', b'tag', b'vector']
expected_doc3 = [b'text', b'three', b'tag', b'text']
expected_doc4 = [b'tag', b'none']

def setup_basic_index(env):
    """Setup basic index with test data"""
    conn = env.getClusterConnectionIfNeeded()
    cmd = ['FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT',
           'vector', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2,
           'DISTANCE_METRIC', 'L2',
           'tag', 'TAG']
    env.expect(*cmd).ok

    # Load test data
    conn.execute_command(
        'HSET', 'doc:1',
        'text', 'one',
        'vector', np.array([0.0, 0.0]).astype(np.float32).tobytes(),
        'tag', 'both'
    )
    conn.execute_command(
        'HSET', 'doc:2',
        'vector', np.array([1.0, 0.0]).astype(np.float32).tobytes(),
        'tag', 'vector'
    )
    conn.execute_command(
        'HSET', 'doc:3',
        'text', 'three',
        'tag', 'text'
    )
    conn.execute_command(
        'HSET', 'doc:4',
        'tag', 'none'
    )

def test_load_docs_vector_and_text(env):
    """Test `LOAD *` functionality, doc with vector and text fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@tag:{"both"}',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@tag:{"both"}',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR
    )
    res = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(res[1], 1)
    env.assertEqual(res[3], [expected_doc1])


def test_load_both_fields(env):
    """Test `LOAD *` functionality, doc with vector and text fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@tag:{"both"}',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@tag:{"both"}',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR
    )
    # Use NEVER_DECODE to handle binary vector data in response
    res = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(res[1], 1)
    env.assertEqual(res[3], [expected_doc1])


def test_load_docs_only_vector(env):
    """Test `LOAD *` functionality, doc with only vector fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@tag:{"vector"}',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@tag:{"vector"}',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR
    )
    res = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(res[1], 1)
    env.assertEqual(res[3], [expected_doc2])


def test_load_docs_only_text(env):
    """Test `LOAD *` functionality, doc with only text fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@tag:{"text"}',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@tag:{"text"}',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR
    )
    res = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(res[1], 1)
    env.assertEqual(res[3], [expected_doc3])


def test_load_docs_without_vector_or_text(env):
    """Test `LOAD *` functionality, doc with no vector or text fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@tag:{"none"}',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@tag:{"none"}',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR
    )
    res = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(res[1], 1)
    env.assertEqual(res[3], [expected_doc4])


def test_load_docs_with_text(env):
    """Test `LOAD *` functionality, all docs with text fields"""
    setup_basic_index(env)
    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@text:(one|three)',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@text:(one|three)',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR,
    )
    # Use NEVER_DECODE to handle binary vector data in response
    response = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(response[1], 2)
    # Verify all documents are returned in any order
    results = response[3]
    expected_results = [expected_doc1, expected_doc3]
    set_of_tuples = set(tuple(sorted(lst)) for lst in results)
    expected_set = set(tuple(sorted(lst)) for lst in expected_results)
    env.assertEqual(set_of_tuples, expected_set)


def test_load_all_docs(env):
    """Test `LOAD *` functionality, all docs"""
    setup_basic_index(env)

    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '*',
            'VSIM', '@vector', '$BLOB',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR,
    )
    # Use NEVER_DECODE to handle binary vector data in response
    response = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    env.assertEqual(response[1], 4)
    # Verify all documents are returned in any order
    results = response[3]
    expected_results = [expected_doc1, expected_doc2, expected_doc3, expected_doc4]
    set_of_tuples = set(tuple(sorted(lst)) for lst in results)
    expected_set = set(tuple(sorted(lst)) for lst in expected_results)
    env.assertEqual(set_of_tuples, expected_set)


def test_load_all_docs_and_yield():
    """Test `LOAD *` functionality, all docs and yield score"""
    env = Env(protocol=3)
    setup_basic_index(env)

    hybrid_cmd = (
            'FT.HYBRID', 'idx',
            'SEARCH', '@text:(one|three) | @tag:{"none"}',
                'YIELD_SCORE_AS', 'search_score',
            'VSIM', '@vector', '$BLOB',
                'YIELD_SCORE_AS', 'vector_score',
            'COMBINE', 'LINEAR', '4', 'ALPHA', 0.3, 'BETA', 0.7,
                'YIELD_SCORE_AS', 'fused_score',
            'LOAD', '*',
            'PARAMS', '2', 'BLOB', QUERY_VECTOR,
    )
    # Use NEVER_DECODE to handle binary vector data in response
    response = env.cmd(*hybrid_cmd, **{NEVER_DECODE: []})
    results = response[b'results']
    env.assertEqual(response.get(b'total_results'), 4)

    exp_doc1 = to_dict(expected_doc1)
    exp_doc1.update(
           {b'search_score': ANY, b'vector_score': ANY, b'fused_score': ANY})
    exp_doc2 = to_dict(expected_doc2)
    exp_doc2.update({b'vector_score': ANY, b'fused_score': ANY})
    exp_doc3 = to_dict(expected_doc3)
    exp_doc3.update({b'search_score': ANY, b'fused_score': ANY})
    # doc:4 is found by the search query, but with score 0
    exp_doc4 = to_dict(expected_doc4)
    exp_doc4.update({b'search_score': b'0', b'fused_score': b'0'})

    env.assertEqual(results[0], exp_doc2)
    env.assertEqual(results[1], exp_doc1)
    env.assertEqual(results[2], exp_doc3)
    env.assertEqual(results[3], exp_doc4)


def _setup_json_tail_load_index(env, n_docs=20):
    """Create a JSON index with n_docs overlapping text + vector documents."""
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'json_idx', 'ON', 'JSON',
        'SCHEMA',
        '$.description', 'AS', 'description', 'TEXT',
        '$.category', 'AS', 'category', 'TAG',
        '$.tags[*]', 'AS', 'tags', 'TAG',
        '$.price', 'AS', 'price', 'NUMERIC', 'SORTABLE',
        '$.embedding', 'AS', 'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
    ).ok()
    for i in range(n_docs):
        doc = {
            'description': f'red item {i}',
            'category': 'even' if i % 2 == 0 else 'odd',
            'tags': [f't{i}', 'common'],
            'price': (i + 1) * 10,
            'embedding': [float(i), 0.0],
        }
        conn.execute_command('JSON.SET', f'{{jdoc}}:{i}', '$', json.dumps(doc))


@skip(cluster=True)
def test_standalone_load_after_limit_loads_only_page():
    """Standalone LIMIT ... LOAD 1 $ must run Loader once on tail after Sorter, loading only LIMIT rows."""
    # RESP3 provides dict-structured FT.PROFILE output for inspecting per-processor counts.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=20)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.PROFILE', 'json_idx', 'HYBRID', 'QUERY',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '20',
        'COMBINE', 'RRF', '2', 'WINDOW', '20',
        'LIMIT', '0', '5',
        'LOAD', '1', '$',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res['total_results'], 20, message=res)
    env.assertEqual(len(res['results']), 5, message=res)
    for row in res['results']:
        parsed = json.loads(row['$'])
        env.assertIn('description', parsed, message=row)

    shard = res['Profile']['Shards'][0]
    for sub in ('SEARCH', 'VSIM'):
        sub_types = [rp['Type'] for rp in shard[sub]['Result processors profile']]
        env.assertNotIn('Loader', sub_types, message=res)
        env.assertNotIn('Threadsafe-Loader', sub_types, message=res)

    tail_rps = res['Profile']['Coordinator']['Result processors profile']
    tail_types = [rp['Type'] for rp in tail_rps]
    env.assertEqual(tail_types, ['Hybrid Merger', 'Sorter', 'Loader'], message=res)
    env.assertEqual(tail_rps[0]['Results processed'], 20, message=res)
    env.assertEqual(tail_rps[1]['Results processed'], 5, message=res)
    env.assertEqual(tail_rps[2]['Results processed'], 5, message=res)


@skip(cluster=True)
def test_standalone_load_after_limit_with_workers():
    """Standalone WORKERS > 0 must use Threadsafe-Loader on tail after Sorter, loading only LIMIT rows."""
    # Custom Env enables background workers to verify RPSafeLoader on the tail pipeline.
    env = Env(protocol=3, moduleArgs='WORKERS 2')
    _setup_json_tail_load_index(env, n_docs=20)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.PROFILE', 'json_idx', 'HYBRID', 'QUERY',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '20',
        'COMBINE', 'RRF', '2', 'WINDOW', '20',
        'LIMIT', '2', '4',
        'LOAD', '1', '$',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res['total_results'], 20, message=res)
    env.assertEqual(len(res['results']), 4, message=res)
    for row in res['results']:
        parsed = json.loads(row['$'])
        env.assertIn('price', parsed, message=row)

    shard = res['Profile']['Shards'][0]
    for sub in ('SEARCH', 'VSIM'):
        sub_types = [rp['Type'] for rp in shard[sub]['Result processors profile']]
        env.assertNotIn('Loader', sub_types, message=res)
        env.assertNotIn('Threadsafe-Loader', sub_types, message=res)

    tail_rps = res['Profile']['Coordinator']['Result processors profile']
    tail_types = [rp['Type'] for rp in tail_rps]
    env.assertEqual(tail_types, ['Hybrid Merger', 'Sorter', 'Pager/Limiter', 'Threadsafe-Loader'], message=res)
    env.assertEqual(tail_rps[3]['Results processed'], 4, message=res)


@skip(cluster=True)
def test_standalone_load_after_limit_hash_and_literal_key_apply():
    """HASH index LIMIT ... LOAD and APPLY with literal '__key' both defer loading to LIMIT rows."""
    # RESP3 provides dict-structured FT.PROFILE output for inspecting per-processor counts.
    env = Env(protocol=3)
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'hash_idx', 'SCHEMA',
        'text', 'TEXT',
        'embedding', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
    ).ok()
    for i in range(12):
        conn.execute_command(
            'HSET', f'{{hdoc}}:{i}',
            'text', f'hello item {i}',
            'embedding', np.array([float(i), 0.0]).astype(np.float32).tobytes(),
        )
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res_hash = env.cmd(
        'FT.PROFILE', 'hash_idx', 'HYBRID', 'QUERY',
        'SEARCH', 'hello',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '12',
        'COMBINE', 'RRF', '2', 'WINDOW', '12',
        'LIMIT', '0', '3',
        'LOAD', '2', '@__key', '@text',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res_hash['total_results'], 12, message=res_hash)
    env.assertEqual(len(res_hash['results']), 3, message=res_hash)
    tail_rps = res_hash['Profile']['Coordinator']['Result processors profile']
    env.assertEqual([rp['Type'] for rp in tail_rps], ['Hybrid Merger', 'Sorter', 'Loader'], message=res_hash)
    env.assertEqual(tail_rps[2]['Results processed'], 3, message=res_hash)

    res_lit = env.cmd(
        'FT.PROFILE', 'hash_idx', 'HYBRID', 'QUERY',
        'SEARCH', 'hello',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '12',
        'COMBINE', 'RRF', '2', 'WINDOW', '12',
        'APPLY', "upper('__key')", 'AS', 'label',
        'LIMIT', '0', '4',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(len(res_lit['results']), 4, message=res_lit)
    for row in res_lit['results']:
        env.assertEqual(row['label'], '__KEY', message=row)
    lit_tail = res_lit['Profile']['Coordinator']['Result processors profile']
    env.assertEqual(lit_tail[-1]['Type'], 'Loader', message=res_lit)
    env.assertEqual(lit_tail[-1]['Results processed'], 4, message=res_lit)


@skip(cluster=True)
def test_standalone_intersection_loaded_once_before_apply():
    """Documents matching both SEARCH and VSIM are loaded once on tail instead of twice across subqueries."""
    # RESP3 provides dict-structured FT.PROFILE output for inspecting per-processor counts.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=10)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.PROFILE', 'json_idx', 'HYBRID', 'QUERY',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '10',
        'COMBINE', 'RRF', '2', 'WINDOW', '10',
        'LOAD', '4', '@__key', '$.description', 'AS', 'desc',
        'APPLY', 'upper(@desc)', 'AS', 'upper_desc',
        'LIMIT', '0', '3',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res['total_results'], 10, message=res)
    env.assertEqual(len(res['results']), 3, message=res)
    for row in res['results']:
        env.assertEqual(row['upper_desc'], row['desc'].upper(), message=row)

    shard = res['Profile']['Shards'][0]
    for sub in ('SEARCH', 'VSIM'):
        sub_types = [rp['Type'] for rp in shard[sub]['Result processors profile']]
        env.assertNotIn('Loader', sub_types, message=res)

    tail_rps = res['Profile']['Coordinator']['Result processors profile']
    tail_types = [rp['Type'] for rp in tail_rps]
    env.assertEqual(tail_types, ['Hybrid Merger', 'Loader', 'Projector - Function upper', 'Sorter'], message=res)
    env.assertEqual(tail_rps[1]['Results processed'], 10, message=res)


def test_load_explicit_score_and_apply_after_limit():
    """Explicit LOAD with @__score makes @__score available to APPLY even when LOAD is placed after LIMIT."""
    # RESP3 returns structured result maps for exact field comparison.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=6)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '6',
        'APPLY', '2 * @__score', 'AS', 'doubled',
        'LIMIT', '0', '3',
        'LOAD', '5', '@__key', '@__score', '$.description', 'AS', 'desc',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res['total_results'], 6, message=res)
    env.assertEqual(len(res['results']), 3, message=res)
    for row in res['results']:
        env.assertIn('__key', row, message=row)
        env.assertIn('desc', row, message=row)
        env.assertAlmostEqual(float(row['doubled']), 2.0 * float(row['__score']), 1e-5)


def test_implicit_load_with_sortby_key_and_groupby_score():
    """Implicit LOAD works with SORTBY @__key and with GROUPBY REDUCE MAX @__score."""
    # RESP3 returns structured result maps for exact field comparison.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=4)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res_sort = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'SORTBY', '2', '@__key', 'ASC',
        'LIMIT', '0', '2',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res_sort['total_results'], 4, message=res_sort)
    env.assertEqual([r['__key'] for r in res_sort['results']], ['{jdoc}:0', '{jdoc}:1'], message=res_sort)

    res_grp = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@category',
        'REDUCE', 'MAX', '1', '@__score', 'AS', 'max_score',
        'SORTBY', '2', '@category', 'ASC',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res_grp['total_results'], 2, message=res_grp)
    env.assertEqual([r['category'] for r in res_grp['results']], ['even', 'odd'], message=res_grp)
    for row in res_grp['results']:
        env.assertGreater(float(row['max_score']), 0.0, message=row)


def test_load_json_multivalue_dialect4():
    """Tail-side JSON LOAD under DEFAULT_DIALECT 4 returns full JSON arrays matching cluster shards."""
    # Custom Env enables DIALECT 4 + RESP3 to verify tail sctx->apiVersion propagation on JSON LOAD.
    env = Env(protocol=3, moduleArgs='DEFAULT_DIALECT 4')
    _setup_json_tail_load_index(env, n_docs=2)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'LIMIT', '0', '2',
        'LOAD', '2', '@__key', '$.tags',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res['total_results'], 2, message=res)
    env.assertEqual(
        sorted(res['results'], key=lambda r: r['__key']),
        [
            {'__key': '{jdoc}:0', '$.tags': '[["t0","common"]]'},
            {'__key': '{jdoc}:1', '$.tags': '[["t1","common"]]'},
        ],
        message=res,
    )


def test_sortable_fields_across_search_vsim_and_intersection():
    """SORTABLE/UNF fields work in standalone and cluster across SEARCH-only, VSIM-only, and intersection docs."""
    # RESP3 returns structured maps for checking exact loaded/sorted/filtered values.
    env = Env(protocol=3)
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'sort_idx', 'SCHEMA',
        'category', 'TAG', 'SORTABLE', 'UNF',
        'price', 'NUMERIC', 'SORTABLE',
        'title', 'TEXT', 'SORTABLE',
        'description', 'TEXT',
        'embedding', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
    ).ok()
    # Deliberately out of doc-ID order for price: 50, 10, 30.
    conn.execute_command(
        'HSET', '{sdoc}:1', 'category', 'catA', 'price', '50', 'title', 'Hello World!',
        'description', 'desc one',
        'embedding', np.array([0.0, 0.0]).astype(np.float32).tobytes(),
    )
    conn.execute_command(
        'HSET', '{sdoc}:2', 'category', 'catB', 'price', '10', 'title', 'Blue Sky!',
        'description', 'desc two',
        'embedding', np.array([1.0, 0.0]).astype(np.float32).tobytes(),
    )
    conn.execute_command(
        'HSET', '{sdoc}:3', 'category', 'catC', 'price', '30', 'title', 'Green Leaf!',
        'description', 'desc three',
    )
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    # 1. LOAD of ONLY a NUMERIC SORTABLE field (no RPLoader needed in standalone; reads sortVector).
    res_price_only = env.cmd(
        'FT.HYBRID', 'sort_idx',
        'SEARCH', '@title:(Hello)',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'LIMIT', '0', '5',
        'LOAD', '1', '@price',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(sorted([r['price'] for r in res_price_only['results']]), ['10', '50'], message=res_price_only)

    # 2. VSIM-only doc must keep its own price (not cross-field category/sortIdx 0), and
    #    normalized TEXT SORTABLE must return original case from Redis, not lowercased sortVector.
    res_vsim_only = env.cmd(
        'FT.HYBRID', 'sort_idx',
        'SEARCH', 'nomatch_term',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'LOAD', '3', '@__key', '@price', '@title',
        'PARAMS', '2', 'BLOB', vec,
    )
    by_key = {r['__key']: r for r in res_vsim_only['results']}
    env.assertEqual(
        by_key,
        {
            '{sdoc}:1': {'__key': '{sdoc}:1', 'price': '50', 'title': 'Hello World!'},
            '{sdoc}:2': {'__key': '{sdoc}:2', 'price': '10', 'title': 'Blue Sky!'},
        },
        message=res_vsim_only,
    )

    # 3. Aliased LOAD onto a SORTABLE field name must load the source field, not the sortable field.
    res_alias = env.cmd(
        'FT.HYBRID', 'sort_idx',
        'SEARCH', '@title:(Hello|Green)',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'LOAD', '4', '@__key', '@description', 'AS', 'price',
        'PARAMS', '2', 'BLOB', vec,
    )
    alias_by_key = {r['__key']: r['price'] for r in res_alias['results']}
    env.assertEqual(
        alias_by_key,
        {'{sdoc}:1': 'desc one', '{sdoc}:2': 'desc two', '{sdoc}:3': 'desc three'},
        message=res_alias,
    )

    # 4. SORTBY on a SORTABLE field before deferred LOAD selects the true minimum price (10).
    res_sort = env.cmd(
        'FT.HYBRID', 'sort_idx',
        'SEARCH', '@title:(Hello|Green)',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'SORTBY', '2', '@price', 'ASC',
        'LIMIT', '0', '1',
        'LOAD', '2', '@__key', '@price',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res_sort['results'], [{'__key': '{sdoc}:2', 'price': '10'}], message=res_sort)


@skip(cluster=True)
def test_standalone_sortable_filter_apply_groupby_without_load():
    """Standalone FILTER, APPLY, and GROUPBY on SORTABLE fields work without explicit LOAD."""
    # RESP3 returns structured maps for checking exact results.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=4)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    # Prices are 10, 20, 30, 40. FILTER @price > 20 keeps {jdoc}:2 (30) and {jdoc}:3 (40).
    res_flt = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'WINDOW', '10',
        'FILTER', '@price > 20',
        'APPLY', '@price * 2', 'AS', 'double_price',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(
        [(r['__key'], r['price'], r['double_price']) for r in res_flt['results']],
        [('{jdoc}:2', '30', '60'), ('{jdoc}:3', '40', '80')],
        message=res_flt,
    )

    # GROUPBY on SORTABLE @price without explicit LOAD produces 4 distinct price groups (not NULL).
    res_grp = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@price',
        'REDUCE', 'COUNT', '0', 'AS', 'cnt',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(
        res_grp['results'],
        [
            {'price': '10', 'cnt': '1'},
            {'price': '20', 'cnt': '1'},
            {'price': '30', 'cnt': '1'},
            {'price': '40', 'cnt': '1'},
        ],
        message=res_grp,
    )


def test_standalone_cluster_parity_edge_cases():
    """Verify standalone/cluster parity for APPLY AS __key, COLLECT FIELDS *, clause orderings, score alias collision, and NUL rejection."""
    # RESP3 for structured assertions; RESP2 ordering is checked in a dedicated test below.
    env = Env(protocol=3)
    _setup_json_tail_load_index(env, n_docs=4)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    # 1. APPLY ... AS __key must not be overwritten by trailing implicit LOAD.
    res_apply_key = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', "'custom_id'", 'AS', '__key',
        'LIMIT', '0', '2',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(len(res_apply_key['results']), 2, message=res_apply_key)
    for row in res_apply_key['results']:
        env.assertEqual(row['__key'], 'custom_id', message=row)

    # 2. GROUPBY ... REDUCE COLLECT FIELDS * must still include __key.
    res_collect = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@category',
        'REDUCE', 'COLLECT', '2', 'FIELDS', '*', 'AS', 'items',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(res_collect['total_results'], 2, message=res_collect)
    for grp in res_collect['results']:
        env.assertGreater(len(grp['items']), 0, message=grp)
        for item in grp['items']:
            env.assertIn('__key', item, message=item)

    # 3. APPLY referencing a later LOAD alias, SORTBY referencing a later LOAD path, and GROUPBY before LOAD.
    res_late_apply = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', 'upper(@desc)', 'AS', 'up',
        'LIMIT', '0', '2',
        'LOAD', '3', '$.description', 'AS', 'desc',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(len(res_late_apply['results']), 2, message=res_late_apply)
    for row in res_late_apply['results']:
        env.assertEqual(row['up'], row['desc'].upper(), message=row)

    res_late_sort = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'SORTBY', '2', '$.description', 'ASC',
        'LIMIT', '0', '2',
        'LOAD', '2', '@__key', '$.description',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(
        [r['$.description'] for r in res_late_sort['results']],
        ['red item 0', 'red item 1'],
        message=res_late_sort,
    )

    res_late_grp = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'GROUPBY', '1', '@category',
        'REDUCE', 'COUNT', '0', 'AS', 'cnt',
        'LOAD', '1', '@category',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(
        {r['category']: r['cnt'] for r in res_late_grp['results']},
        {'even': '2', 'odd': '2'},
        message=res_late_grp,
    )

    # 4. Post-LIMIT LOAD colliding with COMBINE YIELD_SCORE_AS must be rejected.
    env.expect(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'WINDOW', '10', 'YIELD_SCORE_AS', 'result',
        'LIMIT', '0', '2',
        'LOAD', '3', '$.description', 'AS', 'result',
        'PARAMS', '2', 'BLOB', vec,
    ).error().contains('Could not create score alias')

    # 5. Embedded NUL bytes in LOAD field name or alias must return a clean parse error.
    env.expect(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'LOAD', '1', b'@bad\x00field',
        'PARAMS', '2', 'BLOB', vec,
    ).error().contains('NUL')
    env.expect(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'LOAD', '3', '$.description', 'AS', b'bad\x00alias',
        'PARAMS', '2', 'BLOB', vec,
    ).error().contains('NUL')

    # 6. Subquery YIELD_SCORE_AS colliding with LOAD preserves the yielded score,
    #    and implicit LOAD works with COMBINE YIELD_SCORE_AS.
    res_yield = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red', 'YIELD_SCORE_AS', 'text_score',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'WINDOW', '10', 'YIELD_SCORE_AS', 'fused',
        'LIMIT', '0', '2',
        'LOAD', '2', '@__key', '@text_score',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(len(res_yield['results']), 2, message=res_yield)
    for row in res_yield['results']:
        env.assertGreater(float(row['text_score']), 0.0, message=row)
        env.assertGreater(float(row['fused']), 0.0, message=row)

    res_implicit_alias = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'WINDOW', '10', 'YIELD_SCORE_AS', 'fused',
        'LIMIT', '0', '2',
        'PARAMS', '2', 'BLOB', vec,
    )
    env.assertEqual(len(res_implicit_alias['results']), 2, message=res_implicit_alias)
    for row in res_implicit_alias['results']:
        env.assertIn('__key', row, message=row)
        env.assertNotIn('__score', row, message=row)
        env.assertGreater(float(row['fused']), 0.0, message=row)


def test_post_limit_load_resp2_field_order(env):
    """RESP2 field order for post-LIMIT explicit LOAD matches cluster mode."""
    _setup_json_tail_load_index(env, n_docs=4)
    vec = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    res = env.cmd(
        'FT.HYBRID', 'json_idx',
        'SEARCH', 'red', 'YIELD_SCORE_AS', 'text_score',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'LIMIT', '0', '2',
        'LOAD', '3', '@__key', '@category', '@__score',
        'PARAMS', '2', 'BLOB', vec,
    )
    results = res[res.index('results') + 1]
    env.assertEqual(len(results), 2, message=res)
    for flat_row in results:
        keys = flat_row[0::2]
        env.assertEqual(keys, ['__key', 'category', '__score', 'text_score'], message=res)
