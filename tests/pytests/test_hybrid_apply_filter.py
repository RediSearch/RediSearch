# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from includes import *
from common import *

"""
VECTOR SPACE LAYOUT:
====================

The test data creates a 2D vector space with 4 documents positioned as follows:

    doc:3 ●────────────● doc:4
          │            │
          │            │
          │            │
          │            │
    doc:1 ●────────────● doc:2

    Coordinates:
    - doc:1: (0.0, 0.0) - "red shoes"
    - doc:2: (1.0, 0.0) - "red running shoes"
    - doc:3: (0.0, 1.0) - "running gear"
    - doc:4: (1.0, 1.0) - "blue shoes"

"""

# Test data with deterministic vectors
test_data = {
    'doc:1': {
        'description': "red shoes",
        'embedding': np.array([0.0, 0.0]).astype(np.float32).tobytes()
    },
    'doc:2': {
        'description': "red running shoes",
        'embedding': np.array([1.0, 0.0]).astype(np.float32).tobytes()
    },
    'doc:3': {
        'description': "running gear",
        'embedding': np.array([0.0, 1.0]).astype(np.float32).tobytes()
    },
    'doc:4': {
        'description': "blue shoes",
        'embedding': np.array([1.0, 1.0]).astype(np.float32).tobytes()
    }
}

def setup_basic_index(env):
    """Setup basic index with test data"""
    dim = 2
    conn = env.getClusterConnectionIfNeeded()
    env.expect('FT.CREATE idx SCHEMA description TEXT embedding VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2').ok()

    # Load test data
    for doc_id, doc_data in test_data.items():
        conn.execute_command('HSET', doc_id, 'description', doc_data['description'], 'embedding', doc_data['embedding'])

def test_hybrid_apply_filter_linear():
    env = Env()
    setup_basic_index(env)
    query_vector = np.array([0, 0]).astype(np.float32).tobytes()
    response = env.cmd('FT.HYBRID', 'idx', 'SEARCH', 'green', 'VSIM' ,'@embedding', '$BLOB',\
         'COMBINE', 'LINEAR', '4', 'ALPHA', '0.0', 'BETA', '1.0', 'APPLY', '2*@__score', 'AS', 'doubled_score',
         'FILTER', '@doubled_score>1', 'PARAMS', '2', 'BLOB', query_vector)
    results, count = get_results_from_hybrid_response(response)
    env.assertTrue(set(results.keys()) == {"doc:1"})
    env.assertEqual(count, 1)

def test_hybrid_apply_filter_rrf():
    env = Env()
    setup_basic_index(env)
    query_vector = test_data['doc:4']['embedding']
    search_query = "blue | shoes"
    # RRF (Reciprocal Rank Fusion) calculation with default constant k=60:
    # threshold = 2 * (1/(k + rank_search) + 1/(k + rank_vector))
    # For doc:4: rank_search = 1 (highest relevance to search query "blue | shoes")
    # For doc:4: rank_vector = 1 (closest vector match to query_vector)
    threshold = 2*(1/61 + 1/61)
    epsilon = 0.001
    response = env.cmd('FT.HYBRID', 'idx', 'SEARCH', search_query, 'VSIM' ,'@embedding', '$BLOB',\
        'COMBINE', 'RRF', '4', 'CONSTANT', '60', 'WINDOW', '10',
         'APPLY', '2*@__score', 'AS', 'doubled_score', 'FILTER', f'@doubled_score>{threshold - epsilon}',
         'PARAMS', '2', 'BLOB', query_vector)
    results, count = get_results_from_hybrid_response(response)
    env.assertTrue(set(results.keys()) == {"doc:4"})
    env.assertEqual(count, 1)

def test_hybrid_apply_filter_rrf_no_results():
    env = Env()
    setup_basic_index(env)
    query_vector = test_data['doc:4']['embedding']
    search_query = "blue | shoes"
    # RRF (Reciprocal Rank Fusion) calculation with default constant k=60:
    # threshold = 2 * (1/(k + rank_search) + 1/(k + rank_vector))
    # For doc:4: rank_search = 1 (highest relevance to search query "blue | shoes")
    # For doc:4: rank_vector = 1 (closest vector match to query_vector)
    threshold = 2*(1/61 + 1/61)
    epsilon = 0.001
    response = env.cmd('FT.HYBRID', 'idx', 'SEARCH', search_query, 'VSIM' ,'@embedding', '$BLOB',\
        'COMBINE', 'RRF', '4', 'CONSTANT', '60', 'WINDOW', '10',
         'APPLY', '2*@__score', 'AS', 'doubled_score', 'FILTER', f'@doubled_score<0',
         'PARAMS', '2', 'BLOB', query_vector)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(len(results.keys()), 0)
    env.assertEqual(count, 0)


def test_hybrid_bad_apply():
    env = Env()
    setup_basic_index(env)
    query_vector = test_data['doc:4']['embedding']
    search_query = "blue | shoes"
    env.expect('FT.HYBRID', 'idx', 'SEARCH', search_query, 'VSIM' ,'@embedding', '$BLOB',\
        'COMBINE', 'RRF', '4', 'CONSTANT', '60', 'WINDOW', '10',
         'APPLY', 'whoami', 'PARAMS', '2', 'BLOB', query_vector).error().contains("Unknown symbol 'whoami'")

# Skipped because it doesn't work in coordinator, see #10280 for more background.
@skip(cluster=True)
def test_hybrid_apply_matched_terms_without_scores():
    """matched_terms() in the tail must work even when scores aren't requested.

    The per-subquery depleters must preserve each row's index result so the tail
    APPLY can read it; without the fix they drop it and every row yields None.
    """
    env = Env()
    setup_basic_index(env)
    query_vector = np.array([0, 0]).astype(np.float32).tobytes()

    def run_matched_terms(*extra_search_args):
        response = env.cmd('FT.HYBRID', 'idx',
            'SEARCH', 'shoes', *extra_search_args,
            'VSIM', '@embedding', '$BLOB', 'COMBINE', 'RRF', '2', 'CONSTANT', '60',
            'LOAD', '1', '@__key', 'APPLY', 'matched_terms()', 'AS', 'terms',
            'PARAMS', '2', 'BLOB', query_vector)
        results, _ = get_results_from_hybrid_response(response)
        return {key: row.get('terms') for key, row in results.items()}

    terms = run_matched_terms()
    # Docs whose text matches "shoes" expose the matched (stemmed) terms.
    for key in ('doc:1', 'doc:2', 'doc:4'):
        env.assertIsNotNone(terms[key], message=key)
        env.assertContains('shoes', terms[key], message=key)
    # "running gear" matches only the vector subquery, so it has no matched terms.
    env.assertIsNone(terms['doc:3'])

    # Requesting a score must not change the matched_terms() output: the no-score
    # path now agrees with the path that already preserved the index result.
    env.assertEqual(run_matched_terms('YIELD_SCORE_AS', 's_score'), terms)

def test_hybrid_apply_many_reply_fields():
    """Tests that FT.HYBRID replies with every field of rows that have many
    APPLY fields."""
    env = Env()
    setup_basic_index(env)
    query_vector = np.array([0, 0]).astype(np.float32).tobytes()
    n_fields = 200

    apply_args = []
    for i in range(n_fields):
        apply_args += ['APPLY', str(i), 'AS', f'f{i}']

    response = env.cmd('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
        'LOAD', '1', '@__key', *apply_args, 'PARAMS', '2', 'BLOB', query_vector)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(set(results.keys()), {'doc:1', 'doc:2', 'doc:3', 'doc:4'}, message=response)
    for key, row in results.items():
        for i in range(n_fields):
            env.assertEqual(row.get(f'f{i}'), str(i), message=(key, row))


def _setup_sortable_index(env):
    """Create a HASH index with SORTABLE fields, including a doc missing an optional numeric field."""
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'idx', 'SCHEMA',
        'description', 'TEXT', 'SORTABLE',
        'price', 'NUMERIC', 'SORTABLE',
        'bonus', 'NUMERIC', 'SORTABLE',
        'category', 'TAG', 'SORTABLE',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()

    # doc:1 matches both SEARCH "red" and VSIM; doc:3 matches only VSIM (no "red");
    # doc:4 omits `bonus` and uses lowercase 'shoes' while doc:1/doc:2 use mixed-case 'Shoes'.
    docs = {
        'doc:1': {'description': 'Red shoes', 'price': '10', 'bonus': '5', 'category': 'Shoes',
                  'embedding': np.array([0.0, 0.0], dtype=np.float32).tobytes()},
        'doc:2': {'description': 'red running shoes', 'price': '30', 'bonus': '15', 'category': 'Shoes',
                  'embedding': np.array([1.0, 0.0], dtype=np.float32).tobytes()},
        'doc:3': {'description': 'Banana gear', 'price': '20', 'bonus': '10', 'category': 'Gear',
                  'embedding': np.array([0.0, 1.0], dtype=np.float32).tobytes()},
        'doc:4': {'description': 'apple shoes', 'price': '40', 'category': 'shoes',
                  'embedding': np.array([1.0, 1.0], dtype=np.float32).tobytes()},
    }
    for doc_id, fields in docs.items():
        flat = []
        for k, v in fields.items():
            flat.extend([k, v])
        conn.execute_command('HSET', doc_id, *flat)


def test_hybrid_apply_sortable_fields_without_load():
    """APPLY must read SORTABLE fields without an explicit LOAD, in standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 to assert warnings list and full row dicts
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'APPLY', 'exists(@bonus)', 'AS', 'has_bonus',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['total_results'], 4, message=response)
    by_key = {row['__key']: row for row in response['results']}
    env.assertEqual(by_key, {
        'doc:1': {'__key': 'doc:1', '__score': ANY, 'price': '10', 'bonus': '5', 'doubled': '20', 'has_bonus': '1'},
        'doc:2': {'__key': 'doc:2', '__score': ANY, 'price': '30', 'bonus': '15', 'doubled': '60', 'has_bonus': '1'},
        'doc:3': {'__key': 'doc:3', '__score': ANY, 'price': '20', 'bonus': '10', 'doubled': '40', 'has_bonus': '1'},
        'doc:4': {'__key': 'doc:4', '__score': ANY, 'price': '40', 'doubled': '80', 'has_bonus': '0'},
    }, message=response)


def test_hybrid_apply_override_sortable_field_without_load():
    """APPLY overriding an already-referenced SORTABLE field must still receive its initial value in cluster."""
    env = Env(protocol=3)  # protocol=3 for full row dict and warnings assertions
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    # Same-step override: APPLY "@price * 2" AS price
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'APPLY', '@price * 2', 'AS', 'price',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(res['warnings'], [], message=res)
    by_key = {row['__key']: row for row in res['results']}
    env.assertEqual(by_key, {
        'doc:1': {'__key': 'doc:1', '__score': ANY, 'price': '20'},
        'doc:2': {'__key': 'doc:2', '__score': ANY, 'price': '60'},
        'doc:3': {'__key': 'doc:3', '__score': ANY, 'price': '40'},
        'doc:4': {'__key': 'doc:4', '__score': ANY, 'price': '80'},
    }, message=res)

    # Prior FILTER read followed by APPLY override: FILTER "@price > 15" APPLY "0" AS price
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', '@price > 15',
        'APPLY', '0', 'AS', 'price',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(res['warnings'], [], message=res)
    by_key = {row['__key']: row for row in res['results']}
    env.assertEqual(by_key, {
        'doc:2': {'__key': 'doc:2', '__score': ANY, 'price': '0'},
        'doc:3': {'__key': 'doc:3', '__score': ANY, 'price': '0'},
        'doc:4': {'__key': 'doc:4', '__score': ANY, 'price': '0'},
    }, message=res)


def test_hybrid_filter_sortable_fields_without_load():
    """FILTER must read SORTABLE fields without an explicit LOAD, with no value-not-found warnings."""
    env = Env(protocol=3)  # protocol=3 to assert warnings list and full row dicts
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', '@price > 15',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['total_results'], 3, message=response)
    by_key = {row['__key']: row for row in response['results']}
    env.assertEqual(by_key, {
        'doc:2': {'__key': 'doc:2', '__score': ANY, 'price': '30'},
        'doc:3': {'__key': 'doc:3', '__score': ANY, 'price': '20'},
        'doc:4': {'__key': 'doc:4', '__score': ANY, 'price': '40'},
    }, message=response)


def test_hybrid_non_unf_sortable_tag_and_text_normalized_without_load():
    """Non-UNF TAG and TEXT SORTABLE fields without LOAD must read case-folded values in both standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for full row dict and warnings assertions
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    # Non-UNF TAG SORTABLE: 'Shoes' (doc:1, doc:2) and 'shoes' (doc:4) both fold to 'shoes'.
    res = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', '@category == "shoes"',
        'SORTBY', '2', '@description', 'ASC',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(res['warnings'], [], message=res)
    # Non-UNF TEXT SORTABLE: 'apple shoes' < 'red running shoes' < 'red shoes' (folded 'Red shoes').
    env.assertEqual(res['results'], [
        {'__key': 'doc:4', '__score': ANY, 'category': 'shoes', 'description': 'apple shoes'},
        {'__key': 'doc:2', '__score': ANY, 'category': 'shoes', 'description': 'red running shoes'},
        {'__key': 'doc:1', '__score': ANY, 'category': 'shoes', 'description': 'red shoes'},
    ], message=res)


def test_hybrid_explicit_load_overrides_normalized_sortable_tag():
    """Explicit LOAD on a non-UNF TAG SORTABLE field must return the un-normalized document value."""
    env = Env(protocol=3)  # protocol=3 for dict result inspection
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'LOAD', '2', '@__key', '@category',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    by_key = {row['__key']: row['category'] for row in response['results']}
    env.assertEqual(by_key, {'doc:1': 'Shoes', 'doc:2': 'Shoes', 'doc:3': 'Gear', 'doc:4': 'shoes'},
                    message=response)


def test_hybrid_load_star_with_sortable_apply_on_hash():
    """LOAD * combined with APPLY on a SORTABLE field must work on HASH in standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for dict result and warnings inspection
    _setup_sortable_index(env)
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    # NEVER_DECODE because LOAD * returns the raw binary `embedding` field on HASH docs.
    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'red',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'LOAD', '*',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'SORTBY', '2', '@price', 'ASC',
        'PARAMS', '2', 'BLOB', query_vector,
        **{NEVER_DECODE: []},
    )
    env.assertEqual(response[b'warnings'], [], message=response)
    env.assertEqual([(r[b'price'], r[b'doubled'], r[b'category']) for r in response[b'results']], [
        (b'10', b'20', b'Shoes'),
        (b'20', b'40', b'Gear'),
        (b'30', b'60', b'Shoes'),
        (b'40', b'80', b'shoes'),
    ], message=response)


def test_hybrid_language_field_remains_hidden_in_apply():
    """Schema-special LANGUAGE_FIELD aliases created by APPLY must remain hidden in both standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for dict key inspection
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'lang_idx', 'ON', 'HASH',
        'LANGUAGE_FIELD', 'my_lang',
        'SCHEMA',
        'description', 'TEXT',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    conn.execute_command(
        'HSET', 'doc:1',
        'description', 'red shoes',
        'my_lang', 'english',
        'embedding', np.array([0.0, 0.0], dtype=np.float32).tobytes(),
    )
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'lang_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '1',
        'APPLY', '"en"', 'AS', 'my_lang',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['results'], [
        {'__key': 'doc:1', '__score': ANY},
    ], message=response)


def test_hybrid_load_star_with_aliased_sortable_field_on_hash():
    """LOAD * on HASH must still resolve aliased schema fields (raw_price AS price) in APPLY."""
    env = Env(protocol=3)  # protocol=3 for dict result and warnings inspection
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'alias_idx', 'ON', 'HASH', 'SCHEMA',
        'raw_price', 'AS', 'price', 'NUMERIC', 'SORTABLE',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    conn.execute_command(
        'HSET', 'doc:1',
        'raw_price', '15',
        'embedding', np.array([0.0, 0.0], dtype=np.float32).tobytes(),
    )
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'alias_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '1',
        'LOAD', '*',
        'APPLY', '@price * 2', 'AS', 'doubled',
        'PARAMS', '2', 'BLOB', query_vector,
        **{NEVER_DECODE: []},
    )
    env.assertEqual(response[b'warnings'], [], message=response)
    env.assertEqual([(r[b'raw_price'], r[b'doubled']) for r in response[b'results']], [
        (b'15', b'30'),
    ], message=response)


def test_hybrid_hidden_sortable_language_field_readable_in_apply():
    """A SORTABLE schema-special LANGUAGE_FIELD must be readable by APPLY yet stay hidden from output."""
    env = Env(protocol=3)  # protocol=3 for full dict key inspection
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'lang_sortable_idx', 'ON', 'HASH',
        'LANGUAGE_FIELD', 'my_lang',
        'SCHEMA',
        'my_lang', 'TAG', 'SORTABLE',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    conn.execute_command(
        'HSET', 'doc:1',
        'my_lang', 'English',
        'embedding', np.array([0.0, 0.0], dtype=np.float32).tobytes(),
    )
    conn.execute_command(
        'HSET', 'doc:2',
        'embedding', np.array([1.0, 0.0], dtype=np.float32).tobytes(),
    )
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'lang_sortable_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'APPLY', 'exists(@my_lang)', 'AS', 'has_language',
        'SORTBY', '2', '@__key', 'ASC',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    # `my_lang` stays hidden while exists(@my_lang) sees it on doc:1 and not doc:2.
    env.assertEqual(response['results'], [
        {'__key': 'doc:1', '__score': ANY, 'has_language': '1'},
        {'__key': 'doc:2', '__score': ANY, 'has_language': '0'},
    ], message=response)

    # Reading the value itself (guarded by FILTER exists) yields the case-folded SV value,
    # while `my_lang` still stays hidden from output.
    response = env.cmd(
        'FT.HYBRID', 'lang_sortable_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '2',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', 'exists(@my_lang)',
        'APPLY', '@my_lang', 'AS', 'copied_lang',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['results'], [
        {'__key': 'doc:1', '__score': ANY, 'copied_lang': 'english'},
    ], message=response)


def test_hybrid_non_unf_sortable_tag_with_embedded_nul():
    """Non-UNF TAG SORTABLE with an embedded NUL byte must normalize identically in standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 for dict result and warnings inspection
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'nul_idx', 'ON', 'HASH', 'SCHEMA',
        'category', 'TAG', 'SORTABLE',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    conn.execute_command(
        'HSET', 'doc:1',
        'category', b'Shoes\x00Gear',
        'embedding', np.array([0.0, 0.0], dtype=np.float32).tobytes(),
    )
    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    response = env.cmd(
        'FT.HYBRID', 'nul_idx',
        'SEARCH', '*',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '1',
        'COMBINE', 'RRF', '2', 'CONSTANT', '60',
        'FILTER', '@category == "shoes"',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['results'], [
        {'__key': 'doc:1', '__score': ANY, 'category': 'shoes'},
    ], message=response)
