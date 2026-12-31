# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *
from itertools import combinations
import json
import threading


def with_simulate_in_flex(enabled, module_args='', no_default_module_args=False):
    mode = 'true' if enabled else 'false'
    args = f'_SIMULATE_IN_FLEX {mode}'
    if module_args:
        args = f'{args} {module_args}'

    def decorator(test_fn):
        def wrapper():
            env = Env(moduleArgs=args, noDefaultModuleArgs=no_default_module_args)
            if env.env == 'existing-env':
                env.skip()
            try:
                return test_fn(env)
            finally:
                env.stop()
        return wrapper

    return decorator


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_no_fixed_index_limit(env):
    """Flex has no fixed index count cap; creation is bounded by disk resources instead."""
    n_indexes = 20
    for i in range(n_indexes):
        env.expect('FT.CREATE', f'idx{i}', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 'field', 'TEXT').ok()
    env.assertEqual(len(env.cmd('FT._LIST')), n_indexes)

    env.dumpAndReload()
    env.assertEqual(len(env.cmd('FT._LIST')), n_indexes)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_invalid_field_type(env):
    """Test that creating an index with an invalid field type fails when search-_simulate-in-flex is true"""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 'field', 'GEOSHAPE') \
        .error().contains('GEOSHAPE fields are not supported in Flex indexes')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_valid_field_types(env):
    """Test that creating an index with valid field types succeeds when search-_simulate-in-flex is true"""
    # Create index with TEXT fields (supported in Flex, but without SORTABLE)
    env.expect('FT.CREATE', 'valid_idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'title', 'TEXT',
               'description', 'TEXT', 'WEIGHT', '2.0',
               'content', 'TEXT').ok()

    # Verify the index was created
    info_result = env.cmd('FT.INFO', 'valid_idx')

    # Find the attributes section
    schema_info = None
    for i in range(0, len(info_result), 2):
        if info_result[i] == 'attributes':
            schema_info = info_result[i + 1]
            break
    env.assertEqual(len(schema_info), 3)

    # Parse field information correctly
    field_names = []
    field_types = []

    for field_info in schema_info:
        # Each field_info is a list like ['identifier', 'title', 'attribute', 'title', 'type', 'TEXT', ...]
        attribute_name = field_info[3]  # The actual field name
        type_index = field_info.index('type') + 1
        field_type = field_info[type_index]

        field_names.append(attribute_name)
        field_types.append(field_type)

    # Verify field names
    env.assertIn('title', field_names)
    env.assertIn('description', field_names)
    env.assertIn('content', field_names)

    # All fields should be TEXT type
    for field_type in field_types:
        env.assertEqual(field_type, 'TEXT')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_valid_flex_arguments(env):
    """Test that supported FT.CREATE arguments work correctly in Flex mode"""
    # Test with all supported Flex arguments
    env.expect('FT.CREATE', 'flex_args_idx', 'ON', 'HASH', 'SKIPINITIALSCAN',
               'PREFIX', '2', 'doc:', 'item:',
               'FILTER', '@status=="active"',
               'LANGUAGE', 'english',
               'LANGUAGE_FIELD', 'lang',
               'SCORE', '0.5',
               'SCORE_FIELD', 'score',
               'STOPWORDS', '2', 'the', 'and',
               'SCHEMA', 'title', 'TEXT', 'body', 'TEXT', 'INDEXEMPTY').ok()

    # Verify the index was created successfully
    info_result = env.cmd('FT.INFO', 'flex_args_idx')
    env.assertTrue(info_result is not None)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_storage_flag_arguments(env):
    """NOOFFSETS and NOFIELDS are accepted in Flex mode and reported by FT.INFO"""
    # NOOFFSETS also drops byte offsets, so FT.INFO reports NOHL with it, as in RAM.
    for name, args, expected in [
            ('idx_nooffsets', ['NOOFFSETS'], ['NOOFFSETS', 'NOHL']),
            ('idx_nofields', ['NOFIELDS'], ['NOFIELDS']),
            ('idx_both', ['NOOFFSETS', 'NOFIELDS'], ['NOFIELDS', 'NOOFFSETS', 'NOHL'])]:
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'SKIPINITIALSCAN', *args,
                   'SCHEMA', 'field', 'TEXT').ok()
        options = to_dict(env.cmd('FT.INFO', name))['index_options']
        env.assertEqual(sorted(options), sorted(expected), message=name)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_unsupported_flex_arguments(env):
    """Test that unsupported FT.CREATE arguments fail in Flex mode"""
    # Test unsupported arguments that are valid in regular mode
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'NOHL', 'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unsupported argument for Flex index: `NOHL`')

    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'NOFREQS', 'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unsupported argument for Flex index: `NOFREQS`')

    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'ASYNC', 'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unsupported argument for Flex index: `ASYNC`')

    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'MAXTEXTFIELDS', 'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unsupported argument for Flex index: `MAXTEXTFIELDS`')

    # Test unsupported arguments that are invalid in RAM, should give same error
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'RANDOM_NAME', 'payload', 'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unknown argument `RANDOM_NAME`')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_unsupported_schema_options(env):
    """Test that unsupported schema field options fail in Flex mode"""
    # Test SORTABLE is not supported
    env.expect('FT.CREATE', 'idx1', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 'field', 'TEXT', 'SORTABLE') \
        .error().contains('Disk index does not support SORTABLE fields')

    # Test NOINDEX is not supported
    env.expect('FT.CREATE', 'idx2', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 'field', 'TEXT', 'NOINDEX') \
        .error().contains('Disk index does not support NOINDEX fields')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_on_json_is_supported(env):
    """Test that ON JSON is accepted when search-_simulate-in-flex is true"""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.field', 'AS', 'field', 'TEXT').ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_json_rejected_field_leaves_no_index(env):
    """Test that a field rejected after an accepted one leaves no index behind"""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.a[*]', 'AS', 't', 'TEXT',
               '$.b[', 'AS', 'vec', 'VECTOR', 'HNSW', '14',
               'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
               'M', '16', 'EF_CONSTRUCTION', '200', 'EF_RUNTIME', '10', 'RERANK', 'TRUE') \
        .error().contains('Invalid JSONPath')
    env.expect('FT.INFO', 'idx').error().contains('Index not found')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_json_accepts_multi_value_vectors(env):
    """Test that disk validation accepts multi-value VECTOR fields and scores each document by
    its closest vector, but rejects malformed paths and fails to index nested arrays at a
    single-value path"""
    query_vec = [9, 9]
    docs = {1: [[2, 2], [1, 1]], 2: [[8, 8], [9, 9]]}

    def closest_l2(vecs):
        return min(sum((q - v) ** 2 for q, v in zip(query_vec, vec)) for vec in vecs)

    def vector_field(data_type):
        params = ['TYPE', data_type, 'DIM', len(query_vec), 'DISTANCE_METRIC', 'L2',
                  'M', 16, 'EF_CONSTRUCTION', 200, 'EF_RUNTIME', 10, 'RERANK', 'TRUE']
        return ['VECTOR', 'HNSW', len(params), *params]

    env.expect('FT.CREATE', 'idx_bad', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.vecs[', 'AS', 'vec', *vector_field('FLOAT32')).error().contains('Invalid JSONPath')
    env.expect('FT.INFO', 'idx_bad').error().contains('Index not found')

    for data_type in ('FLOAT32', 'FLOAT16'):
        idx = f'idx_{data_type}'
        prefix = f'{data_type}:'
        env.expect('FT.CREATE', idx, 'ON', 'JSON', 'SKIPINITIALSCAN', 'PREFIX', '1', prefix,
                   'SCHEMA', '$.vecs[*]', 'AS', 'vec', *vector_field(data_type)).ok()
        for key, vecs in docs.items():
            env.expect('JSON.SET', f'{prefix}{key}', '$', json.dumps({'vecs': vecs})).ok()
        env.assertEqual(int(index_errors(env, idx)['indexing failures']), 0)
        query = create_np_array_typed(query_vec, data_type).tobytes()
        env.expect('FT.SEARCH', idx, f'*=>[KNN {len(docs) + 1} @vec $blob AS dist]',
                   'PARAMS', '2', 'blob', query, 'SORTBY', 'dist', 'RETURN', '1', 'dist',
                   'DIALECT', '2').equal([len(docs), f'{prefix}2', ['dist', str(closest_l2(docs[2]))],
                                        f'{prefix}1', ['dist', str(closest_l2(docs[1]))]])

    env.expect('FT.CREATE', 'idx_single', 'ON', 'JSON', 'SKIPINITIALSCAN', 'PREFIX', '1', 'single:',
               'SCHEMA', '$.vec', 'AS', 'vec', *vector_field('FLOAT32')).ok()
    env.expect('JSON.SET', 'single:1', '$', json.dumps({'vec': docs[1]})).ok()
    env.assertEqual(int(index_errors(env, 'idx_single')['indexing failures']), 1)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_json_accepts_multi_value_text_tag_numeric_and_geo_jsonpath(env):
    """Test that disk validation accepts dynamic JSONPaths for TEXT, TAG, NUMERIC and GEO
    fields, but not invalid ones"""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.words[*]', 'AS', 'words', 'TEXT', '$..name', 'AS', 'name', 'TEXT').ok()
    env.expect('FT.CREATE', 'idx_twice', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.words[*]', 'AS', 'w1', 'TEXT', '$.words[*]', 'AS', 'w2', 'TEXT').ok()
    env.expect('FT.CREATE', 'idx_tag', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.tags[*]', 'AS', 'tags', 'TAG', '$..label', 'AS', 'label', 'TAG').ok()
    env.expect('FT.CREATE', 'idx_text_tag', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.a[*]', 'AS', 't', 'TEXT', '$.a[*]', 'AS', 'g', 'TAG').ok()
    env.expect('FT.CREATE', 'idx_numeric', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.prices[*]', 'AS', 'prices', 'NUMERIC', '$..amount', 'AS', 'amount',
               'NUMERIC').ok()
    env.expect('FT.CREATE', 'idx_text_tag_numeric', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.a[*]', 'AS', 't', 'TEXT', '$.a[*]', 'AS', 'g', 'TAG',
               '$.a[*]', 'AS', 'n', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'idx_geo', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.locs[*]', 'AS', 'locs', 'GEO', '$..loc', 'AS', 'loc', 'GEO').ok()
    env.expect('FT.CREATE', 'idx_text_tag_geo', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.a[*]', 'AS', 't', 'TEXT', '$.a[*]', 'AS', 'g', 'TAG',
               '$.a[*]', 'AS', 'l', 'GEO').ok()

    # Without an alias, only the disk validation rejects a path that failed to compile.
    for field_type in ['TEXT', 'TAG', 'NUMERIC', 'GEO']:
        env.expect('FT.CREATE', f'idx_bad_{field_type}', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
                   '$.words[', field_type) \
            .error().contains('Invalid JSONPath')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_json_ingestion_accepts_multi_value_text_tag_numeric_and_geo(env):
    """Test that disk validation lets multi-value TEXT, TAG, NUMERIC and GEO content through at
    load, both from a dynamic JSONPath and from an array at a single path."""

    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SKIPINITIALSCAN', 'PREFIX', '1', 'doc:',
               'SCHEMA', '$.words[*]', 'AS', 'words', 'TEXT', '$.name', 'AS', 'name', 'TEXT',
               '$.tags[*]', 'AS', 'tags', 'TAG', '$.color', 'AS', 'color', 'TAG',
               '$.prices[*]', 'AS', 'prices', 'NUMERIC', '$.sizes', 'AS', 'sizes',
               'NUMERIC', '$.locs[*]', 'AS', 'locs', 'GEO', '$.loc', 'AS', 'loc', 'GEO').ok()

    env.expect('JSON.SET', 'doc:1', '$',
               '{"words":["red","blue"],"name":["alice","bob"],'
               '"tags":["news","sports"],"color":["green","yellow"],'
               '"prices":[5,15],"sizes":[3,7],'
               '"locs":["1,2","30,40"],"loc":["5,6","50,60"]}').ok()

    errs = index_errors(env, 'idx')
    env.assertEqual(int(errs['indexing failures']), 0)

    env.expect('FT.SEARCH', 'idx', '@words:blue', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@name:bob', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@tags:{sports}', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@color:{yellow}', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@prices:[15 15]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@sizes:[7 7]', 'NOCONTENT').equal([1, 'doc:1'])
    # A radius around the second point only, so a doc indexed with its first point alone
    # would not match.
    env.expect('FT.SEARCH', 'idx', '@locs:[30 40 1 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@loc:[50 60 1 km]', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(False)
def test_default_on_hash(env):
    """Test that ON HASH fails when search-_simulate-in-flex is false"""
    env.expect('FT.CREATE', 'idx', 'SKIPINITIALSCAN', 'SCHEMA', 'field', 'TEXT').ok()

    info_result = env.cmd('FT.INFO', 'idx')

    # Find the index_definition section
    index_definition = None
    for i in range(0, len(info_result), 2):
        if info_result[i] == 'index_definition':
            index_definition = info_result[i + 1]
            break

    # Extract key_type from index_definition
    key_type = None
    for i in range(0, len(index_definition), 2):
        if index_definition[i] == 'key_type':
            key_type = index_definition[i + 1]
            break

    env.assertEqual(key_type, 'HASH')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_workers_minimum(env):
    """Test WORKERS validation in Flex mode: CONFIG SET silently corrects, FT.CONFIG fails"""
    # First set workers to a non-zero value (to ensure we test the validation,
    # since Redis config API may not call the setter if value is unchanged)
    env.expect('CONFIG', 'SET', 'search-workers', '2').ok()

    # Verify that setting WORKERS to 0 silently sets it to 1 via CONFIG SET
    env.expect('CONFIG', 'SET', 'search-workers', '0').ok()
    env.expect('CONFIG', 'GET', 'search-workers').equal(['search-workers', '1'])

    # Verify that setting WORKERS to 0 fails via the deprecated FT.CONFIG SET
    env.expect('FT.CONFIG', 'SET', 'WORKERS', '0').ok()
    env.expect('FT.CONFIG', 'GET', 'WORKERS').equal([['WORKERS', '1']])

    # Verify that setting WORKERS to higher values still works
    env.expect('CONFIG', 'SET', 'search-workers', '2').ok()
    env.expect('CONFIG', 'GET', 'search-workers').equal(['search-workers', '2'])

    env.expect('FT.CONFIG', 'SET', 'WORKERS', '3').ok()
    env.expect('FT.CONFIG', 'GET', 'WORKERS').equal([['WORKERS', '3']])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_gc_config_defaults_and_set(env):
    """In Flex mode (simulate-in-flex), GET returns current values; SET overrides them."""
    # Get current values (fork defaults when not in real Flex)
    env.expect(config_cmd(), 'GET', 'FORK_GC_RUN_INTERVAL').equal([['FORK_GC_RUN_INTERVAL', '30']])
    env.expect(config_cmd(), 'GET', 'FORK_GC_CLEAN_THRESHOLD').equal([['FORK_GC_CLEAN_THRESHOLD', '100']])

    # SET new values
    env.expect(config_cmd(), 'SET', 'FORK_GC_RUN_INTERVAL', 600).ok()
    env.expect(config_cmd(), 'SET', 'FORK_GC_CLEAN_THRESHOLD', 20000).ok()

    # GET reflects the change
    env.expect(config_cmd(), 'GET', 'FORK_GC_RUN_INTERVAL').equal([['FORK_GC_RUN_INTERVAL', '600']])
    env.expect(config_cmd(), 'GET', 'FORK_GC_CLEAN_THRESHOLD').equal([['FORK_GC_CLEAN_THRESHOLD', '20000']])


@skip(cluster=True)
@with_simulate_in_flex(
    True,
    module_args='FORK_GC_RUN_INTERVAL 60 FORK_GC_CLEAN_THRESHOLD 500',
    no_default_module_args=True,
)
def test_flex_gc_config_explicit_override(env):
    """Explicit config args on startup; first GET returns those values."""
    env.expect(config_cmd(), 'GET', 'FORK_GC_RUN_INTERVAL').equal([['FORK_GC_RUN_INTERVAL', '60']])
    env.expect(config_cmd(), 'GET', 'FORK_GC_CLEAN_THRESHOLD').equal([['FORK_GC_CLEAN_THRESHOLD', '500']])


def _create_flex_search(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('HSET', 'doc:1', 't', 'hello world').equal(1)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_search_hash_allows_default_return(env):
    """On a HASH (flex) index, FT.SEARCH loads fields from disk via the async
    loader, so NOCONTENT / RETURN 0 are no longer required."""
    _create_flex_search(env)

    env.expect('FT.SEARCH', 'idx', 'hello').equal([1, 'doc:1', ['t', 'hello world']])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_search_allows_nocontent(env):
    _create_flex_search(env)

    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_search_allows_return_0(env):
    _create_flex_search(env)

    env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '0').equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_search_allows_nocontent_withscores(env):
    _create_flex_search(env)

    res = env.cmd('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'WITHSCORES')
    env.assertEqual(res[0], 1)
    env.assertEqual(res[1], 'doc:1')
    env.assertGreater(float(res[2]), 0.0)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_aggregate_allows_sortby(env):
    """FT.AGGREGATE SORTBY is unrestricted on flex, including multi-field
    SORTBY: sort keys load via the disk async loader at the arrange step."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               't', 'TEXT', 'u', 'TEXT').ok()
    env.expect('HSET', 'doc:1', 't', 'hello world', 'u', 'aaa').equal(2)

    env.expect('FT.AGGREGATE', 'idx', '*', 'SORTBY', '2', '@t', 'ASC').noError()
    env.expect('FT.AGGREGATE', 'idx', '*', 'SORTBY', '4', '@t', 'ASC', '@u', 'DESC') \
        .noError()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_slop_and_inorder(env):
    _create_flex_search(env)

    for args in (['SLOP', '0'], ['INORDER'], ['SLOP', '0', 'INORDER']):
        env.expect('FT.SEARCH', 'idx', 'hello world', 'NOCONTENT', *args) \
            .equal([1, 'doc:1'])
        env.expect('FT.AGGREGATE', 'idx', 'hello world', *args,
                   'GROUPBY', '0', 'REDUCE', 'COUNT', '0', 'AS', 'n') \
            .equal([1, ['n', '1']])
        env.expect('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'hello world',
                   'NOCONTENT', *args).noError()
        env.expect('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', 'hello world',
                   *args).noError()

    # The arguments are applied, not just accepted.
    env.expect('FT.SEARCH', 'idx', 'world hello', 'NOCONTENT', 'INORDER') \
        .equal([0])
    env.expect('FT.AGGREGATE', 'idx', 'world hello', 'INORDER',
               'GROUPBY', '0', 'REDUCE', 'COUNT', '0', 'AS', 'n') \
        .equal([0])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_aggregate_rejects_withcursor(env):
    """User-facing WITHCURSOR stays blocked on flex; only the coordinator's
    internal shard cursors are supported."""
    _create_flex_search(env)

    env.expect('FT.AGGREGATE', 'idx', '*', 'WITHCURSOR') \
        .error().contains('WITHCURSOR is not supported in Redis Flex')
    env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', '1', '@t', 'WITHCURSOR', 'COUNT', '10') \
        .error().contains('WITHCURSOR is not supported in Redis Flex')

    # PROFILE rejects cursors generically (before the flex check), so only
    # assert rejection, not the flex-specific message.
    env.expect('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'WITHCURSOR').error()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_dict_commands(env):
    _create_flex_search(env)

    env.expect('FT.DICTADD', 'dict', 'foo') \
        .error().contains('FT.DICTADD is not supported in Redis Flex')
    env.expect('FT.DICTDEL', 'dict', 'foo') \
        .error().contains('FT.DICTDEL is not supported in Redis Flex')
    env.expect('FT.DICTDUMP', 'dict') \
        .error().contains('FT.DICTDUMP is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_optional_compression_and_training(env):
    for data_type in ('FLOAT32', 'FLOAT16'):
        base = ['TYPE', data_type, 'DIM', 64, 'DISTANCE_METRIC', 'L2',
                'M', 16, 'EF_CONSTRUCTION', 200, 'EF_RUNTIME', 10, 'RERANK', 'TRUE']
        for extra in (
            [],
            ['COMPRESSION', 'SQ8'],
            ['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', 0],
            ['TRAINING_THRESHOLD', 4, 'COMPRESSION', 'SQ8'],
            ['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', 102400],
        ):
            params = [*base, *extra]
            env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'no').ok()
            if extra:
                env.expect('FT.CREATE', 'sq8', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                           'v', 'VECTOR', 'HNSW', len(params), *params).error().contains(
                               'enable search-disk-sq8-enabled only after all nodes have upgraded')
                env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'yes').ok()
            env.expect('FT.CREATE', 'sq8', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'HNSW', len(params), *params).ok()
            env.expect('FT.DROPINDEX', 'sq8').ok()
        for extra, error in (
            (['TRAINING_THRESHOLD', 0],
             'TRAINING_THRESHOLD is irrelevant when compression was not requested'),
            (['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', 102401],
             'TRAINING_THRESHOLD cannot exceed'),
            (['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', -1],
             'TRAINING_THRESHOLD'),
        ):
            params = [*base, *extra]
            env.expect('FT.CREATE', 'sq8', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'HNSW', len(params), *params).error().contains(error)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_turboquant_admission(env):
    """Both TurboQuant widths require explicit admission and valid disk HNSW parameters."""
    gate = 'search-disk-turboquant-enabled'
    env.expect('CONFIG', 'GET', gate).equal([gate, 'no'])

    def create(name, compression, data_type='FLOAT32', dim=64, metric='IP'):
        params = ['TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', metric, 'M', 16,
                  'EF_CONSTRUCTION', 200, 'EF_RUNTIME', 10, 'RERANK', 'TRUE',
                  'COMPRESSION', compression]
        return env.expect('FT.CREATE', name, 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                          'v', 'VECTOR', 'HNSW', len(params), *params)

    for width in ('TQ2', 'TQ3'):
        create(width, width).error().contains(f'enable {gate} only after all nodes have upgraded')

    env.expect('CONFIG', 'SET', gate, 'yes').ok()
    try:
        for width in ('TQ2', 'TQ3'):
            create(width, width).ok()
            create(f'{width}_large_dim', width, dim=1_000_064).ok()
            for data_type, dim, metric, error in (
                ('FLOAT16', 64, 'IP', 'are only supported for FLOAT32 vectors'),
                ('FLOAT32', 64, 'L2', 'support only the IP and COSINE distance metrics'),
                ('FLOAT32', 96, 'IP', 'require DIM to be a multiple of 64'),
            ):
                create('invalid_tq', width, data_type, dim, metric).error().contains(error)
    finally:
        env.expect('CONFIG', 'SET', gate, 'no').ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_float64_sq8(env):
    """Disk HNSW FLOAT64 accepts COMPRESSION SQ8, trained by default, behind the SQ8 gate."""
    base = ['TYPE', 'FLOAT64', 'DIM', 64, 'M', 16, 'EF_CONSTRUCTION', 200,
            'EF_RUNTIME', 10, 'RERANK', 'TRUE']
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'yes').ok()
    for metric in ('L2', 'IP', 'COSINE'):
        for extra, threshold in (
            (['COMPRESSION', 'SQ8'], 10 * 1024),
            (['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', 0], 0),
            (['COMPRESSION', 'SQ8', 'TRAINING_THRESHOLD', 4], 4),
        ):
            params = [*base, 'DISTANCE_METRIC', metric, *extra]
            env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'no').ok()
            env.expect('FT.CREATE', 'sq8', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'HNSW', len(params), *params).error().contains(
                           'enable search-disk-sq8-enabled only after all nodes have upgraded')
            env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'yes').ok()
            env.expect('FT.CREATE', 'sq8', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'HNSW', len(params), *params).ok()
            attribute = to_dict(index_info(env, 'sq8')['attributes'][0])
            env.assertEqual(attribute['compression'], 'SQ8')
            env.assertEqual(attribute['training_threshold'], threshold)
            env.expect('FT.DROPINDEX', 'sq8').ok()

    params = [*base, 'DISTANCE_METRIC', 'L2', 'COMPRESSION', 'SQ4']
    env.expect('CONFIG', 'SET', 'search-disk-sq4-enabled', 'yes').ok()
    env.expect('FT.CREATE', 'sq4', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'v', 'VECTOR', 'HNSW', len(params), *params).error().contains(
                   'COMPRESSION is only supported for FLOAT32 and FLOAT16')
    env.expect('CONFIG', 'SET', 'search-disk-sq4-enabled', 'no').ok()
    env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'no').ok()
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'no').ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_turboquant_rdb_reload_with_admission_disabled(env):
    """Flex restores each persisted compression width and training threshold after admission closes."""
    gate = 'search-disk-turboquant-enabled'
    env.expect('CONFIG', 'SET', gate, 'yes').ok()
    try:
        for width in ('TQ2', 'TQ3'):
            params = ['TYPE', 'FLOAT32', 'DIM', 64, 'DISTANCE_METRIC', 'COSINE',
                      'M', 16, 'EF_CONSTRUCTION', 200, 'EF_RUNTIME', 10, 'RERANK', 'TRUE',
                      'COMPRESSION', width, 'TRAINING_THRESHOLD', 4]
            env.expect('FT.CREATE', width, 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'HNSW', len(params), *params).ok()
    finally:
        env.expect('CONFIG', 'SET', gate, 'no').ok()

    env.dumpAndReload()
    for width in ('TQ2', 'TQ3'):
        info = to_dict(index_info(env, width)['attributes'][0])
        env.assertEqual((info['compression'], info['training_threshold']), (width, 4), message=info)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_rerank_value(env):
    env.expect(
        'FT.CREATE', 'idx_ok', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'TRUE',
    ).ok()

    env.expect(
        'FT.CREATE', 'idx_ok_false', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'FALSE',
    ).ok()

    env.expect(
        'FT.CREATE', 'idx_missing', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '12',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
    ).error().contains('Disk HNSW index requires RERANK parameter')

    env.expect(
        'FT.CREATE', 'idx_no_value', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '13',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK',
    ).error().contains('RERANK requires an argument')

    env.expect(
        'FT.CREATE', 'idx_bad_value', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'MAYBE',
    ).error().contains('Syntax error: RERANK value must be TRUE or FALSE')

    env.expect(
        'FT.CREATE', 'idx_dup', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '16',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'TRUE',
        'RERANK', 'TRUE',
    ).error().contains('Duplicate RERANK parameter')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_float16(env):
    # Disk HNSW accepts FLOAT16, FLOAT32 and FLOAT64. Creation only.
    env.expect(
        'FT.CREATE', 'idx_fp16', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT16',
        'DIM', '4',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'TRUE',
    ).ok()

    # FLOAT32 remains accepted (no regression).
    env.expect(
        'FT.CREATE', 'idx_fp32', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32',
        'DIM', '4',
        'DISTANCE_METRIC', 'L2',
        'M', '16',
        'EF_CONSTRUCTION', '200',
        'EF_RUNTIME', '10',
        'RERANK', 'TRUE',
    ).ok()

    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'yes').ok()
    env.expect(
        'FT.CREATE', 'idx_fp64', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT64', 'DIM', '4', 'DISTANCE_METRIC', 'L2',
        'M', '16', 'EF_CONSTRUCTION', '200', 'EF_RUNTIME', '10', 'RERANK', 'TRUE',
    ).ok()
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'no').ok()

    # Unsupported element types are still rejected on disk.
    for vec_type in ('BFLOAT16', 'INT8', 'UINT8'):
        env.expect(
            'FT.CREATE', f'idx_{vec_type.lower()}', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
            'v', 'VECTOR', 'HNSW', '14',
            'TYPE', vec_type,
            'DIM', '4',
            'DISTANCE_METRIC', 'L2',
            'M', '16',
            'EF_CONSTRUCTION', '200',
            'EF_RUNTIME', '10',
            'RERANK', 'TRUE',
        ).error().contains('Disk index does not support')


@skip(cluster=True)
@with_simulate_in_flex(False)
def test_ram_hnsw_alpha_validation(env):
    args = ['TYPE', 'FLOAT32', 'DIM', 4, 'DISTANCE_METRIC', 'L2']
    for value in ('0', '-1', 'nan', 'inf', 'abc'):
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'HNSW', 8,
                   *args, 'ALPHA', value).error().contains('ALPHA must be a finite positive number')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'HNSW', 10,
               *args, 'ALPHA', 0.5, 'ALPHA', 2).error().contains('Duplicate ALPHA parameter')


@skip(cluster=True)
@with_simulate_in_flex(False)
def test_ram_hnsw_rerank_rejected(env):
    # In RAM mode RERANK is a disk-only option and must be rejected outright,
    # including the otherwise-valid RERANK TRUE form (MOD-16015). The disk guard
    # is the first check in the RERANK branch, so it short-circuits before the
    # duplicate / missing-arg / value checks and never reads what follows the
    # keyword. We therefore reject every RERANK form identically:
    #   - RERANK TRUE: the form the bug silently accepted.
    #   - RERANK FALSE: a valid value that is still disk-only in RAM mode.
    #   - RERANK with no value: the guard fires before the missing-arg check.
    #   - duplicate RERANK: pins the guard's precedence over the other RERANK
    #     checks, so reordering them would surface as a regression here.
    err = 'RERANK is only supported for disk-based vector indexes'

    env.expect(
        'FT.CREATE', 'idx_true', 'ON', 'HASH', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '8',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'RERANK', 'TRUE',
    ).error().contains(err)

    env.expect(
        'FT.CREATE', 'idx_false', 'ON', 'HASH', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '8',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'RERANK', 'FALSE',
    ).error().contains(err)

    env.expect(
        'FT.CREATE', 'idx_no_value', 'ON', 'HASH', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '7',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'RERANK',
    ).error().contains(err)

    env.expect(
        'FT.CREATE', 'idx_dup', 'ON', 'HASH', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '10',
        'TYPE', 'FLOAT32',
        'DIM', '2',
        'DISTANCE_METRIC', 'L2',
        'RERANK', 'TRUE',
        'RERANK', 'TRUE',
    ).error().contains(err)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_hnsw_rerank_rdb_roundtrip(env):
    # _SIMULATE_IN_FLEX validates syntax but does not persist the rerank value
    # (it is discarded in parseVectorField when sp->diskSpec is NULL), and the
    # RDB save/load gate is on SearchDisk_IsEnabled() so no byte is written
    # either. The value-preservation check therefore lives in C/Enterprise CI
    # where isFlex is true; here we only confirm the dump/reload path stays
    # error-free across both rerank settings.
    for idx, rerank_value in [('idx_rerank_true', 'TRUE'), ('idx_rerank_false', 'FALSE')]:
        env.expect(
            'FT.CREATE', idx, 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
            'v', 'VECTOR', 'HNSW', '14',
            'TYPE', 'FLOAT32',
            'DIM', '2',
            'DISTANCE_METRIC', 'L2',
            'M', '16',
            'EF_CONSTRUCTION', '100',
            'EF_RUNTIME', '10',
            'RERANK', rerank_value,
        ).ok()

    env.dumpAndReload()

    for idx in ('idx_rerank_true', 'idx_rerank_false'):
        env.expect('FT.INFO', idx).noError()


@skip(cluster=True)
@with_simulate_in_flex(True, module_args='WORKERS 2')
def test_flex_hybrid_rejects_nonblocking_contexts(env):
    """Simulated Flex rejects hybrid loader execution in MULTI and Lua across entry points."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'v', 'VECTOR', 'HNSW', 14,
               'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2', 'M', 16,
               'EF_CONSTRUCTION', 100, 'EF_RUNTIME', 10, 'RERANK', 'TRUE').ok()
    blob = create_np_array_typed([1.0, 0.0], 'FLOAT32').tobytes()
    env.expect('HSET', 'doc:1', 't', 'hello', 'v', blob).equal(2)
    args = ['idx', 'SEARCH', 'hello', 'VSIM', '@v', '$b', 'KNN', 2, 'K', 1,
            'PARAMS', 2, 'b', blob]
    commands = [
        ['FT.HYBRID', *args],
        ['FT.PROFILE', 'idx', 'HYBRID', 'QUERY', *args[1:]],
        [debug_cmd(), 'FT.HYBRID', *args, 'TIMEOUT_AFTER_N_SEARCH', 100, 'DEBUG_PARAMS_COUNT', 2],
    ]
    error = ('SEARCH_FLEX_UNSUPPORTED_ARGUMENT FT.HYBRID in a context that cannot block '
             '(MULTI/EXEC or Lua scripts) is not supported in Redis Flex')
    option = 'search-_fallback-to-main-thread-when-block-client-unavailable'
    previous = env.cmd('CONFIG', 'GET', option)[1]
    try:
        env.expect('CONFIG', 'SET', option, 'yes').ok()
        for command in commands:
            env.expect(*command).noError()
            with env.getConnection().pipeline(transaction=True) as pipeline:
                pipeline.execute_command(*command)
                responses = pipeline.execute(raise_on_error=False)
            env.assertEqual(len(responses), 1)
            env.assertContains(error, str(responses[0]))
            env.expect('EVAL', 'return redis.call(unpack(ARGV))', 0, *command) \
                .error().contains(error)
    finally:
        env.expect('CONFIG', 'SET', option, previous).ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_vector_query_validation(env: Env):

    env.expect(
        'FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        't', 'TEXT',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
        'M', '16', 'EF_CONSTRUCTION', '100', 'EF_RUNTIME', '10', 'RERANK', 'TRUE',
    ).ok()

    docs = {
        'doc:1': ([1.0, 1.0], 'hello'),
        'doc:2': ([2.0, 2.0], 'hello'),
        'doc:3': ([50.0, 50.0], 'goodbye'),
    }

    with env.getClusterConnectionIfNeeded() as conn:
        for doc_id, (vector, text) in docs.items():
            conn.execute_command('HSET', doc_id, 'v', create_np_array_typed(vector, 'FLOAT32').tobytes(), 't', text)

    query_blob = create_np_array_typed([1.0, 1.0], 'FLOAT32').tobytes()

    valid_queries = [
        '@t:hello=>[KNN 2 @v $b HYBRID_POLICY BATCHES]',
        '@t:hello=>[KNN 2 @v $b HYBRID_POLICY ADHOC_BF]',
        '@t:hello=>[KNN 2 @v $b]=>{$HYBRID_POLICY:BATCHES;}',
        '@t:hello=>[KNN 2 @v $b]=>{$HYBRID_POLICY:ADHOC_BF;}',
    ]

    for query in valid_queries:
        res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'PARAMS', '2', 'b', query_blob)
        env.assertEqual(res[0], 2, message=f'Expected 2 results for query "{query}"')
        env.assertEqual(set(res[1:]), {'doc:1', 'doc:2'}, message=f'Expected results doc:1 and doc:2 for query "{query}"')

    hybrid_args = ['idx', 'SEARCH', 'hello', 'VSIM', '@v', '$b', 'KNN', 2, 'K', 2,
                   'PARAMS', 2, 'b', query_blob]
    response = env.cmd('FT.HYBRID', *hybrid_args)
    results, count = get_results_from_hybrid_response(response)
    env.assertEqual(count, 2, message=response)
    env.assertEqual(set(results), {'doc:1', 'doc:2'}, message=response)
    env.expect('FT.PROFILE', 'idx', 'HYBRID', 'QUERY', *hybrid_args[1:]).noError()
    env.expect(debug_cmd(), 'FT.PROFILE', 'idx', 'HYBRID', 'QUERY', *hybrid_args[1:]).noError()
    before_uses = int(to_dict(env.cmd('FT.INFO', 'idx'))['number_of_uses'])
    env.expect(debug_cmd(), 'FT.HYBRID', *hybrid_args, 'TIMEOUT_AFTER_N_SEARCH', 100,
               'DEBUG_PARAMS_COUNT', 2).noError()
    after_uses = int(to_dict(env.cmd('FT.INFO', 'idx'))['number_of_uses'])
    env.assertEqual(after_uses, before_uses + 1)

    env.expect('FT.HYBRID', *hybrid_args, 'WITHCURSOR') \
        .error().contains('WITHCURSOR: Unknown argument')
    filtered_args = ['idx', 'SEARCH', 'hello', 'VSIM', '@v', '$b',
                     'KNN', 2, 'K', 2, 'FILTER', 1, '@t:hello',
                     'PARAMS', 2, 'b', query_blob]
    for policy in ['ADHOC', 'BATCHES']:
        env.expect('FT.HYBRID', *filtered_args[:10], 'FILTER', 3, '@t:hello',
                   'POLICY', policy, *filtered_args[-4:]).noError()

    # Vector range queries are supported on Flex disk indexes. With L2 (squared)
    # distance and a query vector of [1.0, 1.0]: doc:1 -> 0, doc:2 -> 2,
    # doc:3 -> 4802. Radius 10 returns doc:1 and doc:2; radius 0 returns doc:1
    # only; a very large radius returns all docs.
    range_cases = [
        ('@v:[VECTOR_RANGE 10 $b]', {'doc:1', 'doc:2'}),
        ('@v:[VECTOR_RANGE 0 $b]', {'doc:1'}),
        ('@v:[VECTOR_RANGE 100000 $b]', {'doc:1', 'doc:2', 'doc:3'}),
        # Hybrid range with text prefilter exercises the BY_ID intersection path.
        ('@t:hello @v:[VECTOR_RANGE 10 $b]', {'doc:1', 'doc:2'}),
        ('@t:goodbye @v:[VECTOR_RANGE 100000 $b]', {'doc:3'}),
    ]

    for query, expected in range_cases:
        res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT',
                      'PARAMS', '2', 'b', query_blob)
        env.assertEqual(res[0], len(expected),
                        message=f'Expected {len(expected)} results for query "{query}"')
        env.assertEqual(set(res[1:]), expected,
                        message=f'Unexpected results for query "{query}"')

    # Negative radius is still rejected by the vector index validation path.
    env.expect('FT.SEARCH', 'idx', '@v:[VECTOR_RANGE -1 $b]', 'NOCONTENT',
               'PARAMS', '2', 'b', query_blob).error()
    env.expect('FT.DROPINDEX', 'idx').ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_disk_vector_range_query_concurrent_writes(env: Env):
    """MOD-16437: a vector range query on a disk index must not block writes.

    The range query is built into a lazy iterator that runs the VecSim query on the
    first read, *after* the spec lock is released, so documents can be inserted while
    the query executes. This test streams inserts on a dedicated connection while
    running many range queries, and asserts that:

      * the writes and the queries all keep succeeding (no lock-acquisition errors,
        no deadlock) -- i.e. we can insert during query execution; and
      * no query ever returns a newly-inserted, out-of-radius document, and every
        returned key currently exists.

    The newly-inserted vectors are placed outside the query radius, so a correct
    range query must never report them. (HNSW range recall is approximate, so the
    test deliberately does not assert exhaustive recall of the in-radius docs; a
    final query repeats the safety checks after writes stop.)
    """
    env.expect(
        'FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
        'M', '16', 'EF_CONSTRUCTION', '200', 'EF_RUNTIME', '64', 'RERANK', 'TRUE',
    ).ok()

    base_docs = {f'base:{i}' for i in range(5)}
    in_radius = create_np_array_typed([1.0, 1.0], 'FLOAT32').tobytes()
    for doc_id in base_docs:
        env.cmd('HSET', doc_id, 'v', in_radius)
    waitForIndex(env, 'idx')

    query_blob = create_np_array_typed([1.0, 1.0], 'FLOAT32').tobytes()
    errors = []
    stop = threading.Event()

    def writer():
        # Dedicated connection (never shares a socket with the querier). Out-of-radius
        # vectors are distinct: a large corpus of identical vectors forms a dense HNSW
        # component the greedy search can't cross out of, so range/KNN recall of the
        # in-radius cluster can drop to zero (approximate-search artifact). See MOD-16860.
        try:
            wconn = env.getConnection()
            i = 0
            while not stop.is_set():
                far_away = create_np_array_typed([1000.0 + i, 1000.0], 'FLOAT32').tobytes()
                wconn.execute_command('HSET', f'extra:{i}', 'v', far_away)
                i += 1
        except Exception as e:  # noqa: BLE001 - surface to the asserting thread
            errors.append(f'writer: {e}')

    writer_thread = threading.Thread(target=writer)
    writer_thread.start()
    try:
        for _ in range(200):
            try:
                res = env.cmd('FT.SEARCH', 'idx', '@v:[VECTOR_RANGE 10 $b]', 'NOCONTENT',
                              'LIMIT', '0', '10000', 'PARAMS', '2', 'b', query_blob)
            except Exception as e:  # noqa: BLE001
                errors.append(f'query: {e}')
                break
            returned = set(res[1:])
            # Newly-inserted (out-of-radius) docs must never leak into the result.
            if not returned.issubset(base_docs):
                errors.append(f'range result leaked out-of-radius docs: {sorted(returned - base_docs)}')
                break
            # Every returned key must currently exist (no stale/never-existing ids).
            if not all(env.cmd('EXISTS', k) == 1 for k in returned):
                errors.append('range result contains a non-existent document')
                break
    finally:
        stop.set()
        writer_thread.join()

    env.assertEqual(errors, [], message=f'concurrent writes/queries reported errors: {errors}')

    drain_workers(env)
    waitForIndex(env, 'idx')
    res = env.cmd('FT.SEARCH', 'idx', '@v:[VECTOR_RANGE 10 $b]', 'NOCONTENT',
                  'LIMIT', '0', '10000', 'PARAMS', '2', 'b', query_blob)
    env.assertTrue(set(res[1:]) <= base_docs)
    env.assertEqual(len(set(res[1:])), res[0])
    env.assertGreater(res[0], 0)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_ft_info_reports_vector_index_memory(env):
    """Regression test for MOD-14840.

    HNSW vector indexes are kept in memory even in Flex/ROF mode, so
    FT.INFO must report a non-zero `vector_index_sz_mb` and the vector
    memory must be included in `total_index_memory_sz_mb`.
    """
    dim = 4
    env.expect(
        'FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
        't', 'TEXT',
        'tag', 'TAG',
        'v', 'VECTOR', 'HNSW', '14',
        'TYPE', 'FLOAT32', 'DIM', str(dim), 'DISTANCE_METRIC', 'L2',
        'M', '16', 'EF_CONSTRUCTION', '100', 'EF_RUNTIME', '10', 'RERANK', 'TRUE',
    ).ok()

    n_docs = 100
    with env.getClusterConnectionIfNeeded() as conn:
        for i in range(n_docs):
            vector = create_np_array_typed([float(i)] * dim, 'FLOAT32').tobytes()
            conn.execute_command('HSET', f'doc:{i}', 't', f'hello{i}',
                                 'tag', f'tag{i}', 'v', vector)

    info = index_info(env, 'idx')
    vector_size_mb = float(info['vector_index_sz_mb'])
    total_size_mb = float(info['total_index_memory_sz_mb'])

    env.assertGreater(vector_size_mb, 0,
                      message=f'Expected vector_index_sz_mb > 0 for HNSW index, got {vector_size_mb}')
    env.assertGreater(total_size_mb, 0,
                      message=f'Expected total_index_memory_sz_mb > 0, got {total_size_mb}')
    env.assertGreaterEqual(total_size_mb, vector_size_mb,
                           message=f'total_index_memory_sz_mb ({total_size_mb}) must include '
                                   f'vector_index_sz_mb ({vector_size_mb})')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_alter_command(env):
    _create_flex_search(env)

    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', 't2', 'TEXT') \
        .error().contains('FT.ALTER is not supported in Redis Flex')
    env.expect('FT._ALTERIFNX', 'idx', 'SCHEMA', 'ADD', 't2', 'TEXT') \
        .error().contains('FT._ALTERIFNX is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_cursor_commands(env):
    _create_flex_search(env)
    env.expect('FT.CURSOR', 'READ', 'idx', '1') \
        .error().contains('FT.CURSOR is not supported in Redis Flex')
    env.expect('FT.CURSOR', 'DEL', 'idx', '1') \
        .error().contains('FT.CURSOR is not supported in Redis Flex')
    env.expect('FT.CURSOR', 'GC', 'idx') \
        .error().contains('FT.CURSOR is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_debug_wrappers_for_aggregate(env):
    _create_flex_search(env)

    # Debug FT.AGGREGATE follows the command's flex enablement (MOD-16604).
    env.expect(debug_cmd(), 'FT.AGGREGATE', 'idx', '*', 'TIMEOUT_AFTER_N', '1', 'DEBUG_PARAMS_COUNT', '2') \
        .noError()
    env.expect(debug_cmd(), 'FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'TIMEOUT_AFTER_N', '1', 'DEBUG_PARAMS_COUNT', '2') \
        .noError()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_suggest_commands(env):
    _create_flex_search(env)

    env.expect('FT.SUGADD', 'idx', 'foo', '1') \
        .error().contains('FT.SUGADD is not supported in Redis Flex')
    env.expect('FT.SUGGET', 'idx', 'fo') \
        .error().contains('FT.SUGGET is not supported in Redis Flex')
    env.expect('FT.SUGDEL', 'idx', 'foo') \
        .error().contains('FT.SUGDEL is not supported in Redis Flex')
    env.expect('FT.SUGLEN', 'idx') \
        .error().contains('FT.SUGLEN is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_drop_and_dropindex_dd(env):
    """Test that FT.DROP and FT.DROPINDEX with DD are not supported in Flex mode"""
    _create_flex_search(env)

    # FT.DROP is not supported (deprecated command that deletes docs)
    env.expect('FT.DROP', 'idx') \
        .error().contains('FT.DROP is not supported in Redis Flex')

    # FT.DROPINDEX with DD (delete docs) is not supported
    env.expect('FT.DROPINDEX', 'idx', 'DD') \
        .error().contains('DD is not supported in Redis Flex')

    # FT.DROPINDEX without DD should work
    env.expect('FT.DROPINDEX', 'idx').ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_highlight_argument(env):
    """Test that HIGHLIGHT argument is blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'HIGHLIGHT') \
        .error().contains('HIGHLIGHT is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_summarize_argument(env):
    """Test that SUMMARIZE argument is blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'SUMMARIZE') \
        .error().contains('SUMMARIZE is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_query_optimizer(env):
    """The query optimizer's entry points pass Flex validation: DIALECT 4, given
    explicitly or as the configured default, and WITHOUTCOUNT."""
    _create_flex_search(env)

    for dialect in (1, 2, 3, 4):
        env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'DIALECT', str(dialect)) \
            .equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'WITHOUTCOUNT').equal([1, 'doc:1'])

    env.expect('CONFIG', 'SET', 'search-default-dialect', '4').ok()
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_sortby_on_vector_distance_fields(env):
    """Test that SORTBY on vector distance fields (from KNN queries) is allowed in Redis Flex"""
    # Create index with both text and vector fields
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               't', 'TEXT',
               'v', 'VECTOR', 'HNSW', '14',
               'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2',
               'M', '16', 'EF_CONSTRUCTION', '100', 'EF_RUNTIME', '10', 'RERANK', 'TRUE',
    ).ok()

    # Add test documents
    docs = {
        'doc:1': ([0.1, 0.1], 'hello world'),
        'doc:2': ([0.2, 0.2], 'hello again'),
        'doc:3': ([0.5, 0.5], 'hello there'),
    }

    with env.getClusterConnectionIfNeeded() as conn:
        for doc_id, (vector, text) in docs.items():
            conn.execute_command('HSET', doc_id, 'v', create_np_array_typed(vector, 'FLOAT32').tobytes(), 't', text)

    query_blob = create_np_array_typed([0.0, 0.0], 'FLOAT32').tobytes()

    # SORTBY on default vector distance field (__v_score) should be allowed
    # Note: Pure KNN queries (with *) don't require HYBRID_POLICY
    res = env.cmd('FT.SEARCH', 'idx', '*=>[KNN 3 @v $b]', 'NOCONTENT',
                  'SORTBY', '__v_score', 'ASC',
                  'PARAMS', '2', 'b', query_blob,
                  'DIALECT', '2')
    env.assertEqual(res[0], 3)

    # SORTBY on custom vector distance field (using AS) should be allowed
    res = env.cmd('FT.SEARCH', 'idx', '*=>[KNN 3 @v $b AS my_dist]', 'NOCONTENT',
                  'SORTBY', 'my_dist', 'ASC',
                  'PARAMS', '2', 'b', query_blob,
                  'DIALECT', '2')
    env.assertEqual(res[0], 3)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_temporary_indexes(env):
    """Test that TEMPORARY indexes are not supported in Flex mode"""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'TEMPORARY', '120',
               'SCHEMA', 'field', 'TEXT') \
        .error().contains('Unsupported argument for Flex index: `TEMPORARY`')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_withsuffixtrie_text_field(env):
    """Test that WITHSUFFIXTRIE on TEXT fields is blocked in Redis Flex"""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN',
               'SCHEMA', 'field', 'TEXT', 'WITHSUFFIXTRIE') \
        .error().contains('WITHSUFFIXTRIE is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_withsuffixtrie_tag_field(env):
    """Test that WITHSUFFIXTRIE on TAG fields is blocked in Redis Flex"""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN',
               'SCHEMA', 'field', 'TAG', 'WITHSUFFIXTRIE') \
        .error().contains('WITHSUFFIXTRIE is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_deprecated_add_commands(env):
    """Test that FT.ADD and FT.SAFEADD are blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.ADD', 'idx', 'doc:2', '1.0', 'FIELDS', 't', 'test') \
        .error().contains('FT.ADD is not supported in Redis Flex')
    env.expect('FT.SAFEADD', 'idx', 'doc:2', '1.0', 'FIELDS', 't', 'test') \
        .error().contains('FT.SAFEADD is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_deprecated_del_command(env):
    """Test that FT.DEL is blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.DEL', 'idx', 'doc:1') \
        .error().contains('FT.DEL is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_deprecated_get_commands(env):
    """Test that FT.GET and FT.MGET are blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.GET', 'idx', 'doc:1') \
        .error().contains('FT.GET is not supported in Redis Flex')
    env.expect('FT.MGET', 'idx', 'doc:1') \
        .error().contains('FT.MGET is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_tagvals_command(env):
    """Test that FT.TAGVALS is allowed in Flex validation mode"""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN',
               'SCHEMA', 'tag_field', 'TAG').ok()
    env.expect('HSET', 'doc:1', 'tag_field', 'value1').equal(1)

    env.expect('FT.TAGVALS', 'idx', 'tag_field').equal(['value1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_spellcheck_command(env):
    """Test that FT.SPELLCHECK is blocked in Redis Flex"""
    _create_flex_search(env)

    env.expect('FT.SPELLCHECK', 'idx', 'helo') \
        .error().contains('FT.SPELLCHECK is not supported in Redis Flex')


def _create_flex_tag(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 'tag', 'TAG').ok()
    env.expect('HSET', 'doc:1', 'tag', 'hello').equal(1)


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_tag_prefix_query(env):
    """Test that TAG prefix queries are allowed in Flex validation mode"""
    _create_flex_tag(env)

    env.expect('FT.SEARCH', 'idx', '@tag:{hel*}', 'NOCONTENT') \
        .equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_allows_tag_wildcard_query(env):
    """Test that TAG wildcard queries are allowed in Flex validation mode"""
    _create_flex_tag(env)

    env.expect('FT.SEARCH', 'idx', "@tag:{w'hel*o'}", 'NOCONTENT', 'DIALECT', '2') \
        .equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_blocks_synonym_commands(env):
    """Test that FT.SYNUPDATE, FT.SYNDUMP, and FT.SYNADD are blocked in Redis Flex"""
    _create_flex_search(env)

    # FT.SYNUPDATE is blocked
    env.expect('FT.SYNUPDATE', 'idx', 'group1', 'hello', 'hi', 'hey') \
        .error().contains('FT.SYNUPDATE is not supported in Redis Flex')

    # FT.SYNDUMP is blocked
    env.expect('FT.SYNDUMP', 'idx') \
        .error().contains('FT.SYNDUMP is not supported in Redis Flex')

    # FT.SYNADD is deprecated and blocked (returns different error but should be blocked)
    env.expect('FT.SYNADD', 'idx', 'hello', 'hi') \
        .error().contains('FT.SYNADD is not supported in Redis Flex')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_float64_admission_is_independent(env):
    params = ['TYPE', 'FLOAT64', 'DIM', '4', 'DISTANCE_METRIC', 'L2',
              'M', '16', 'EF_CONSTRUCTION', '200', 'EF_RUNTIME', '10', 'RERANK', 'TRUE']
    env.expect('CONFIG', 'SET', 'search-disk-sq8-enabled', 'yes').ok()
    env.expect('CONFIG', 'GET', 'search-disk-float64-enabled').equal(
        ['search-disk-float64-enabled', 'no'])
    env.expect('FT.CREATE', 'denied', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'safe', 'TEXT', 'v', 'VECTOR', 'HNSW', len(params), *params).error().contains(
        'Disk FLOAT64 is disabled; enable search-disk-float64-enabled '
        'only after all receivers support it')
    env.expect('FT.INFO', 'denied').error().contains('Index not found')
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'yes').ok()
    env.expect('FT.CREATE', 'allowed', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'v', 'VECTOR', 'HNSW', len(params), *params).ok()
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'no').ok()
    env.expect('FT.CREATE', 'denied_again', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'v', 'VECTOR', 'HNSW', len(params), *params).error().contains('Disk FLOAT64 is disabled')


@skip(cluster=True)
@with_simulate_in_flex(False)
def test_ram_float64_ignores_disk_admission(env):
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'no').ok()
    env.expect('FT.CREATE', 'ram_fp64', 'SCHEMA', 'v', 'VECTOR', 'HNSW', '6',
               'TYPE', 'FLOAT64', 'DIM', '4', 'DISTANCE_METRIC', 'L2').ok()


@with_simulate_in_flex(True)
def test_doc_table_mode_keyword_is_length_checked(env):
    # Redis arguments are binary. A NUL must not hide a suffix on either token.
    env.expect('FT.CREATE', 'idx', b'DOCTABLE-MODE\x00extra', 'DISK',
               'SCHEMA', 'value', 'TEXT').error().contains('Unknown argument')
    env.expect('FT.CREATE', 'idx', 'DOCTABLE-MODE', b'DISK\x00extra',
               'SCHEMA', 'value', 'TEXT').error().contains('DOCTABLE-MODE requires')
    env.expect('FT.CREATE', 'idx', 'doctable-mode', 'DISK', 'SCHEMA', 'value', 'TEXT').ok()


_DOC_TABLE_MODES = ('DISK', 'RAM_SLIM', 'ram_full')


@with_simulate_in_flex(True)
def test_simulated_flex_accepts_doc_table_modes(env):
    """The simulated Flex parser accepts the mode while Redis indexes real documents in RAM."""
    env.expect('FT.CREATE', 'obsolete', 'DOCTABLE', 'DISK',
               'SCHEMA', 'value', 'TEXT').error().contains('Unknown argument')
    env.expect('FT.CREATE', 'default', 'SCHEMA', 'value', 'TEXT').ok()
    for mode in _DOC_TABLE_MODES:
        env.expect('FT.CREATE', mode, 'DOCTABLE-MODE', mode, 'SCHEMA', 'value', 'TEXT').ok()

    getConnectionByEnv(env).hset('doc:1', 'value', 'hello')
    for _ in env.reloadingIterator():
        for index in ('default', *_DOC_TABLE_MODES):
            waitForIndex(env, index)
            env.expect('FT.SEARCH', index, 'hello', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_simulated_flex_preserves_doc_table_mode_in_schema(env):
    """Search results alone cannot distinguish modes when the disk backend is simulated."""
    schemas = {}
    # The schema includes the index name. Reuse it to isolate the placement flags.
    for mode in (None, *_DOC_TABLE_MODES):
        args = [] if mode is None else ['DOCTABLE-MODE', mode]
        env.expect('FT.CREATE', 'idx', *args, 'SCHEMA', 'value', 'TEXT').ok()
        schemas[mode] = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
        env.dumpAndReload()
        env.assertEqual(env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True), schemas[mode])
        env.expect('FT.DROPINDEX', 'idx').ok()

    env.assertEqual(schemas[None], schemas['RAM_SLIM'])
    for mode, other in combinations(_DOC_TABLE_MODES, 2):
        env.assertNotEqual(schemas[mode], schemas[other], message=f'{mode} and {other}')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_flat_create_validation(env):
    """FLAT is accepted on a disk index for FP32, FP16 and FP64."""
    for data_type in ('FLOAT32', 'FLOAT16', 'FLOAT64'):
        for metric in ('L2', 'IP', 'COSINE'):
            params = ['TYPE', data_type, 'DIM', 4, 'DISTANCE_METRIC', metric]
            env.expect('FT.CREATE', 'flat', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                       'v', 'VECTOR', 'FLAT', len(params), *params).ok()
            env.expect('FT.DROPINDEX', 'flat').ok()

    base = ['DIM', 4, 'DISTANCE_METRIC', 'L2']
    for data_type in ('BFLOAT16', 'INT8', 'UINT8'):
        params = ['TYPE', data_type, *base]
        env.expect('FT.CREATE', 'flat', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                   'v', 'VECTOR', 'FLAT', len(params), *params).error().contains(
                       'Disk FLAT index does not support')
    # FLAT has no RERANK and no COMPRESSION; the disk gate must not add either.
    for extra in (['RERANK', 'TRUE'], ['COMPRESSION', 'SQ8']):
        params = ['TYPE', 'FLOAT32', *base, *extra]
        env.expect('FT.CREATE', 'flat', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                   'v', 'VECTOR', 'FLAT', len(params), *params).error().contains(
                       'Bad arguments for algorithm FLAT')


@skip(cluster=True)
@with_simulate_in_flex(False)
def test_ram_flat_create_is_unchanged(env):
    """Without Flex, FLAT keeps accepting every element type."""
    for data_type in ('FLOAT32', 'FLOAT64', 'FLOAT16', 'BFLOAT16', 'INT8', 'UINT8'):
        params = ['TYPE', data_type, 'DIM', 4, 'DISTANCE_METRIC', 'L2']
        env.expect('FT.CREATE', 'flat', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                   'v', 'VECTOR', 'FLAT', len(params), *params).ok()
        env.expect('FT.DROPINDEX', 'flat').ok()


@skip(cluster=True)
@with_simulate_in_flex(True, module_args='WORKERS 2')
def test_flex_disk_flat_vector_search_rejects_nonblocking_contexts(env):
    """KNN, RANGE and hybrid searches on a disk FLAT field, with and without NOCONTENT, are rejected
    from MULTI/EXEC and Lua, and run on a worker from an ordinary client."""
    params = ['TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2']
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT',
               'v', 'VECTOR', 'FLAT', len(params), *params).ok()
    blob = create_np_array_typed([1.0, 0.0], 'FLOAT32').tobytes()
    env.expect('HSET', 'doc:1', 't', 'hello', 'v', blob).equal(2)

    queries = {
        'knn': '*=>[KNN 1 @v $b]',
        'range': '@v:[VECTOR_RANGE 10 $b]',
        'hybrid': '(@t:hello)=>[KNN 1 @v $b HYBRID_POLICY BATCHES]',
    }
    error = ('SEARCH_FLEX_UNSUPPORTED_ARGUMENT FT.SEARCH on a disk FLAT vector field in a context '
             'that cannot block (MULTI/EXEC or Lua scripts) is not supported in Redis Flex: '
             'disk FLAT vector queries need worker execution')
    option = 'search-_fallback-to-main-thread-when-block-client-unavailable'
    previous = env.cmd('CONFIG', 'GET', option)[1]
    try:
        env.expect('CONFIG', 'SET', option, 'yes').ok()
        for name, query in queries.items():
            for nocontent in (["RETURN", 1, "t"], ["NOCONTENT"]):
                command = ['FT.SEARCH', 'idx', query, *nocontent, 'PARAMS', 2, 'b', blob, 'DIALECT', 2]
                label = f'{name} {nocontent}'
                # An ordinary client runs on a worker.
                env.assertEqual(env.cmd(*command)[0], 1, message=label)
                with env.getConnection().pipeline(transaction=True) as pipeline:
                    pipeline.execute_command(*command)
                    responses = pipeline.execute(raise_on_error=False)
                env.assertEqual(len(responses), 1, message=label)
                env.assertContains(error, str(responses[0]), message=label)
                env.expect('EVAL', 'return redis.call(unpack(ARGV))', 0, *command) \
                    .error().contains(error)
        # FT.AGGREGATE is rejected too, in simulated Flex as in Flex.
        aggregate = ['FT.AGGREGATE', 'idx', queries['knn'], 'PARAMS', 2, 'b', blob, 'DIALECT', 2]
        with env.getConnection().pipeline(transaction=True) as pipeline:
            pipeline.execute_command(*aggregate)
            responses = pipeline.execute(raise_on_error=False)
        env.assertContains('disk FLAT vector queries need worker execution', str(responses[0]))
    finally:
        env.expect('CONFIG', 'SET', option, previous).ok()


@skip(cluster=True)
@with_simulate_in_flex(True, module_args='WORKERS 2')
def test_flex_disk_hnsw_vector_search_still_runs_in_nonblocking_contexts(env):
    """The FLAT rejection must not catch HNSW: a NOCONTENT KNN still runs inline."""
    params = ['TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2', 'M', 16,
              'EF_CONSTRUCTION', 100, 'EF_RUNTIME', 10, 'RERANK', 'TRUE']
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'HNSW', len(params), *params).ok()
    blob = create_np_array_typed([1.0, 0.0], 'FLOAT32').tobytes()
    env.expect('HSET', 'doc:1', 'v', blob).equal(1)
    command = ['FT.SEARCH', 'idx', '*=>[KNN 1 @v $b]', 'NOCONTENT', 'PARAMS', 2, 'b', blob, 'DIALECT', 2]
    option = 'search-_fallback-to-main-thread-when-block-client-unavailable'
    previous = env.cmd('CONFIG', 'GET', option)[1]
    try:
        env.expect('CONFIG', 'SET', option, 'yes').ok()
        with env.getConnection().pipeline(transaction=True) as pipeline:
            pipeline.execute_command(*command)
            responses = pipeline.execute(raise_on_error=False)
        env.assertEqual(responses[0][0], 1)
    finally:
        env.expect('CONFIG', 'SET', option, previous).ok()


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_flat_float64_ignores_disk_float64_config(env):
    """The disk FLOAT64 config gates HNSW only: FLAT accepts FLOAT64 whether it is on or off."""
    base = ['DIM', 4, 'DISTANCE_METRIC', 'L2']
    fp64 = ['TYPE', 'FLOAT64', *base]
    hnsw = [*fp64, 'M', 16, 'EF_CONSTRUCTION', 100, 'EF_RUNTIME', 10, 'RERANK', 'TRUE']
    for config in ('no', 'yes'):
        env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', config).ok()
        env.expect('FT.CREATE', 'flat64', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
                   'v', 'VECTOR', 'FLAT', len(fp64), *fp64).ok()
        env.expect('FT.DROPINDEX', 'flat64').ok()
    env.expect('CONFIG', 'SET', 'search-disk-float64-enabled', 'no').ok()
    env.expect('FT.CREATE', 'hnsw64', 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA',
               'v', 'VECTOR', 'HNSW', len(hnsw), *hnsw).error().contains('Disk FLOAT64 is disabled')


@skip(cluster=True)
@with_simulate_in_flex(True)
def test_flex_disk_flat_accepts_multi_value_vectors(env):
    """A disk FLAT field accepts a multi-value JSONPath, like disk HNSW."""
    params = ['TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2']
    env.expect('FT.CREATE', 'multi', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.vecs[*]', 'AS', 'vec', 'VECTOR', 'FLAT', len(params), *params).ok()
    env.expect('FT.CREATE', 'single', 'ON', 'JSON', 'SKIPINITIALSCAN', 'SCHEMA',
               '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', len(params), *params).ok()


@skip(cluster=True)
@with_simulate_in_flex(True, module_args='WORKERS 2')
def test_flex_disk_flat_rejection_targets_only_flat_vector_nodes(env):
    """The inline rejection follows the vector field the query searches, wherever it sits in the
    query tree: it rejects a FLAT search nested in a union, and lets text-only searches and searches
    of an HNSW field in the same index run inline."""
    flat = ['TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2']
    hnsw = [*flat, 'M', 16, 'EF_CONSTRUCTION', 100, 'EF_RUNTIME', 10, 'RERANK', 'TRUE']
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT',
               'flatv', 'VECTOR', 'FLAT', len(flat), *flat,
               'hnswv', 'VECTOR', 'HNSW', len(hnsw), *hnsw).ok()
    blob = create_np_array_typed([1.0, 0.0], 'FLOAT32').tobytes()
    env.expect('HSET', 'doc:1', 't', 'hello', 'flatv', blob, 'hnswv', blob).equal(3)

    option = 'search-_fallback-to-main-thread-when-block-client-unavailable'
    previous = env.cmd('CONFIG', 'GET', option)[1]

    def run_in_multi(query):
        command = ['FT.SEARCH', 'idx', query, 'NOCONTENT', 'PARAMS', 2, 'b', blob, 'DIALECT', 2]
        with env.getConnection().pipeline(transaction=True) as pipeline:
            pipeline.execute_command(*command)
            return pipeline.execute(raise_on_error=False)[0]

    try:
        env.expect('CONFIG', 'SET', option, 'yes').ok()
        rejected = ['@t:hello | @flatv:[VECTOR_RANGE 10 $b]',
                    '@t:hello @flatv:[VECTOR_RANGE 10 $b]']
        for query in rejected:
            env.assertContains('disk FLAT vector queries need worker execution',
                               str(run_in_multi(query)), message=query)
        for query in ['@t:hello', '*=>[KNN 1 @hnswv $b]', '@t:hello | @hnswv:[VECTOR_RANGE 10 $b]']:
            result = run_in_multi(query)
            env.assertEqual(result[0], 1, message=f'{query}: {result}')
    finally:
        env.expect('CONFIG', 'SET', option, previous).ok()
