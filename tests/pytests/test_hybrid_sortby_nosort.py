# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from includes import *
from common import *
import numpy as np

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
        'description': "running gear and many different shoes",
        'embedding': np.array([0.0, 1.0]).astype(np.float32).tobytes()
    },
    'doc:4': {
        'description': "blue shoes",
        'embedding': np.array([1.0, 1.0]).astype(np.float32).tobytes()
    }
}

def setup_basic_index(env):
    """Setup basic index with test data"""
    conn = env.getClusterConnectionIfNeeded()
    env.expect('FT.CREATE idx SCHEMA description TEXT embedding VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2').ok

    # Load test data
    for doc_id, doc_data in test_data.items():
        conn.execute_command('HSET', doc_id, 'description', doc_data['description'], 'embedding', doc_data['embedding'])

def test_hybrid_sortby_nosort_conflict():
    """Test that SORTBY and NOSORT cannot be used together in hybrid queries"""
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    setup_basic_index(env)
    query_vector = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    # Test SORTBY followed by NOSORT - should fail
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'SORTBY', '1', '@description', 'NOSORT', 'PARAMS', '2', 'BLOB', query_vector).error().contains('NOSORT is not allowed with SORTBY')

    # Test NOSORT followed by SORTBY - should fail
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'PARAMS', '2', 'BLOB', query_vector,
               'NOSORT', 'SORTBY', '1', '@description').error().contains('NOSORT is not allowed with SORTBY')

    # Test that SORTBY alone works (should not fail)
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'PARAMS', '2', 'BLOB', query_vector,
               'SORTBY', '1', '@description').noError()

    # Test that NOSORT alone works (should not fail)
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'PARAMS', '2', 'BLOB', query_vector,
               'NOSORT').noError()


def test_hybrid_sortby_nosort_with_combine():
    """Test SORTBY and NOSORT conflict with COMBINE clause"""
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    setup_basic_index(env)
    query_vector = np.array([0.0, 0.0]).astype(np.float32).tobytes()

    # Test SORTBY followed by NOSORT with COMBINE - should fail
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'COMBINE', 'RRF', '2', 'CONSTANT', '60',
               'PARAMS', '2', 'BLOB', query_vector,
               'SORTBY', '1', '@description', 'NOSORT').error().contains('NOSORT is not allowed with SORTBY')

    # Test NOSORT followed by SORTBY with COMBINE - should fail
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'shoes', 'VSIM', '@embedding', '$BLOB',
               'COMBINE', 'RRF', '2', 'CONSTANT', '60',
               'PARAMS', '2', 'BLOB', query_vector,
               'NOSORT', 'SORTBY', '1', '@description').error().contains('NOSORT is not allowed with SORTBY')


def test_hybrid_sortby_sortable_field_without_load():
    """SORTBY must sort by NUMERIC and non-UNF TEXT SORTABLE fields without LOAD, in standalone and cluster."""
    env = Env(protocol=3)  # protocol=3 to check full row dicts and empty warnings
    conn = env.getClusterConnectionIfNeeded()
    env.expect(
        'FT.CREATE', 'idx', 'SCHEMA',
        'description', 'TEXT', 'SORTABLE',
        'price', 'NUMERIC', 'SORTABLE',
        'embedding', 'VECTOR', 'FLAT', '6',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()

    # Use non-lexicographic numbers (2, 10, 30, 100) so string-order regressions fail.
    docs = {
        'doc:1': ('Banana shoes', '10', test_data['doc:1']['embedding']),
        'doc:2': ('apple shoes', '100', test_data['doc:2']['embedding']),
        'doc:3': ('Cherry gear', '2', test_data['doc:3']['embedding']),
        'doc:4': ('date shoes', '30', test_data['doc:4']['embedding']),
    }
    for doc_id, (desc, price, emb) in docs.items():
        conn.execute_command('HSET', doc_id, 'description', desc, 'price', price, 'embedding', emb)

    query_vector = np.array([0.0, 0.0], dtype=np.float32).tobytes()

    # NUMERIC SORTABLE descending
    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'shoes',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'SORTBY', '2', '@price', 'DESC',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['results'], [
        {'__key': 'doc:2', '__score': ANY, 'price': '100'},
        {'__key': 'doc:4', '__score': ANY, 'price': '30'},
        {'__key': 'doc:1', '__score': ANY, 'price': '10'},
        {'__key': 'doc:3', '__score': ANY, 'price': '2'},
    ], message=response)

    # Non-UNF TEXT SORTABLE ascending: case-folded ('apple' < 'banana' < 'cherry' < 'date')
    response = env.cmd(
        'FT.HYBRID', 'idx',
        'SEARCH', 'shoes',
        'VSIM', '@embedding', '$BLOB', 'KNN', '2', 'K', '4',
        'SORTBY', '2', '@description', 'ASC',
        'PARAMS', '2', 'BLOB', query_vector,
    )
    env.assertEqual(response['warnings'], [], message=response)
    env.assertEqual(response['results'], [
        {'__key': 'doc:2', '__score': ANY, 'description': 'apple shoes'},
        {'__key': 'doc:1', '__score': ANY, 'description': 'banana shoes'},
        {'__key': 'doc:3', '__score': ANY, 'description': 'cherry gear'},
        {'__key': 'doc:4', '__score': ANY, 'description': 'date shoes'},
    ], message=response)
