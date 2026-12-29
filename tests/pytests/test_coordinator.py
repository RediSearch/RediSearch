# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *

@skip(cluster=False)
def testInfo(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE', 'v', 'VECTOR', 'HNSW', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()
    for i in range (100):
        conn.execute_command('HSET', i, 't', 'Hello world!', 'v', 'abcdefgh')

    idx_info = index_info(env, 'idx')
    env.assertLess(float(idx_info['inverted_sz_mb']), 1)
    env.assertLess(float(idx_info['offset_vectors_sz_mb']), 1)
    env.assertLess(float(idx_info['doc_table_size_mb']), 1)
    env.assertLess(float(idx_info['sortable_values_size_mb']), 1)
    env.assertLess(float(idx_info['key_table_size_mb']), 1)
    env.assertLess(float(idx_info['vector_index_sz_mb']), 1)
    env.assertGreater(float(idx_info['inverted_sz_mb']), 0)
    env.assertGreater(float(idx_info['offset_vectors_sz_mb']), 0)
    env.assertGreater(float(idx_info['doc_table_size_mb']), 0)
    env.assertGreater(float(idx_info['sortable_values_size_mb']), 0)
    env.assertEqual(float(idx_info['key_table_size_mb']), 0)
    env.assertGreater(float(idx_info['vector_index_sz_mb']), 0)

@skip(cluster=False)
def testCountDistinctishAcrossShards():
    """COUNT_DISTINCTISH is distributed as a per-shard HLL reducer (REDUCER_T_HLL),
    merged on the coordinator by HLL_SUM (a register-wise max of the per-shard
    HLL registers, see `distributeCountDistinctish` in `src/coord/dist_plan.cpp`).

    This merge is only correct if every shard maps the same logical value to the
    same HLL register/rank pair, i.e. the hash fed into the per-shard HLL
    (`RSValue_HashStable`) must be deterministic across processes. If a
    per-process-randomized hash (`RSValue_Hash`) were used instead, the same
    `n_values` distinct values would map to unrelated registers on each shard,
    and the merged HLL would estimate roughly `n_values * env.shardsCount`
    distinct values instead of `n_values`.

    To make the difference observable, every distinct tag value is written to
    enough documents that (with overwhelming probability) each shard sees all
    `n_values` of them.
    """
    env = Env(shardsCount=2)
    conn = getConnectionByEnv(env)

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'group', 'TAG', 'category', 'TAG').ok()

    n_values = 50
    docs_per_value = 20
    for j in range(n_values):
        for i in range(docs_per_value):
            conn.execute_command('HSET', f'doc:{j}:{i}', 'group', 'all', 'category', f'cat{j}')

    # COUNT_DISTINCT (exact) has no entry in `reducerDistributors_g`, so a GROUPBY
    # step containing it is never distributed (see `distributeGroupStep`): it runs
    # entirely on the coordinator over raw rows gathered from all shards, and is
    # therefore unaffected by per-shard hash seeds. Issued in its own query so it
    # doesn't drag the COUNT_DISTINCTISH query (below) into the same fate.
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                   'GROUPBY', '1', '@group',
                   'REDUCE', 'COUNT_DISTINCT', '1', '@category', 'AS', 'exact')
    exact_count = int(to_dict(res[1])['exact'])
    env.assertEqual(exact_count, n_values)

    # COUNT_DISTINCTISH is the only reducer in this GROUPBY step and is in
    # `reducerDistributors_g`, so this step *is* distributed into per-shard HLL
    # reducers merged via HLL_SUM. The result must be close to the exact count.
    # With a stable cross-process hash, the merged HLL is ~idempotent across
    # shards and estimates ~n_values. With a per-process-randomized hash, it
    # would instead estimate ~n_values * env.shardsCount, well outside this
    # tolerance for shardsCount >= 2.
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                   'GROUPBY', '1', '@group',
                   'REDUCE', 'COUNT_DISTINCTISH', '1', '@category', 'AS', 'approx')
    approx_count = int(to_dict(res[1])['approx'])
    env.assertAlmostEqual(exact_count, approx_count, delta=exact_count * 0.20)

@skip(cluster=False)
def testFirstValueAcrossShards():
    """FIRST_VALUE is distributed (`distributeFirstValue` in `src/coord/dist_plan.cpp`): each
    shard ships one pick per group together with the sort value it won with, and the
    coordinator picks among the shards' picks by that value. Keys are hash-tagged onto two
    known shards, and the groups are built so that each way of getting that merge wrong
    changes an answer:
      - `prices`: the shards' best prices disagree between numeric and bytewise order in both
        directions (999 vs 1000 going down, 9 vs 10 going up);
      - `sparse`: one shard holds only rows without the sort key, which must lose to the other
        shard's row whichever shard replies first;
      - `nameless`: the row with the best price has no return value, so the answer is null;
      - `single`: a group that exists on one shard only.
    """
    env = Env(shardsCount=2)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'group', 'TAG', 'name', 'TAG', 'price', 'NUMERIC').ok()

    # (hash tag, group, name, price); a None field is left off the hash.
    docs = [
        ('lo', 'prices', 'n9', 9), ('lo', 'prices', 'n50', 50),
        ('lo', 'prices', 'n999', 999),
        ('hi', 'prices', 'n10', 10), ('hi', 'prices', 'n100', 100),
        ('hi', 'prices', 'n1000', 1000),
        ('lo', 'sparse', 's_lo_1', None), ('lo', 'sparse', 's_lo_2', None),
        ('hi', 'sparse', 's_hi', 7),
        ('lo', 'nameless', 'nm_lo', 5), ('hi', 'nameless', None, 8),
        ('hi', 'single', 'only', 3),
    ]
    for i, (tag, group, name, price) in enumerate(docs):
        fields = ['group', group]
        fields += ['name', name] if name is not None else []
        fields += ['price', price] if price is not None else []
        conn.execute_command('HSET', f'doc:{i}:{{{tag}}}', *fields)
    # The scenarios only hold if the two tags land on different shards.
    shards_holding = {tag: [shard for shard in range(1, env.shardsCount + 1)
                            if env.getConnection(shard).keys(f'*{{{tag}}}')]
                      for tag in ('lo', 'hi')}
    env.assertEqual([len(s) for s in shards_holding.values()], [1, 1], message=shards_holding)
    env.assertNotEqual(shards_holding['lo'], shards_holding['hi'], message=shards_holding)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'GROUPBY', '1', '@group',
                  'REDUCE', 'FIRST_VALUE', '4', '@name', 'BY', '@price', 'DESC', 'AS', 'top_name',
                  'REDUCE', 'FIRST_VALUE', '4', '@price', 'BY', '@price', 'DESC', 'AS', 'top_price',
                  'REDUCE', 'FIRST_VALUE', '4', '@name', 'BY', '@price', 'ASC', 'AS', 'bottom_name',
                  'REDUCE', 'FIRST_VALUE', '3', '@name', 'BY', '@price', 'AS', 'default_dir_name',
                  'REDUCE', 'FIRST_VALUE', '4', '@price', 'BY', '@name', 'DESC',
                  'AS', 'last_name_price',
                  'REDUCE', 'FIRST_VALUE', '4', '@price', 'BY', '@name', 'ASC',
                  'AS', 'first_name_price',
                  'REDUCE', 'FIRST_VALUE', '1', '@name', 'AS', 'any_name',
                  'REDUCE', 'COUNT', '0', 'AS', 'cnt')
    env.assertEqual(res[0], 4, message=res)
    groups = {row['group']: row for row in map(to_dict, res[1:])}

    # Without BY any row of the group may be picked, including one without a name.
    expected_any_name = {
        'prices': {'n9', 'n50', 'n999', 'n10', 'n100', 'n1000'},
        'sparse': {'s_lo_1', 's_lo_2', 's_hi'},
        'nameless': {'nm_lo', None},
        'single': {'only'},
    }
    expected = {
        'prices': {'top_name': 'n1000', 'top_price': '1000',
                   'bottom_name': 'n9', 'default_dir_name': 'n9',
                   'last_name_price': '999', 'first_name_price': '10', 'cnt': '6'},
        'sparse': {'top_name': 's_hi', 'top_price': '7',
                   'bottom_name': 's_hi', 'default_dir_name': 's_hi',
                   'last_name_price': None, 'first_name_price': '7', 'cnt': '3'},
        'nameless': {'top_name': None, 'top_price': '8',
                     'bottom_name': 'nm_lo', 'default_dir_name': 'nm_lo',
                     'last_name_price': '5', 'first_name_price': '5', 'cnt': '2'},
        'single': {'top_name': 'only', 'top_price': '3',
                   'bottom_name': 'only', 'default_dir_name': 'only',
                   'last_name_price': '3', 'first_name_price': '3', 'cnt': '1'},
    }
    env.assertEqual(set(groups), set(expected), message=res)
    for group, row in groups.items():
        env.assertIn(row.pop('any_name'), expected_any_name[group], message=res)
        row.pop('group')
        env.assertEqual(row, expected[group], message=f'{group}: {res}')

def testFirstValueCaseDistinctFields(env):
    """Field names are case-sensitive, so `@Price BY @price` on an index with both fields is one
    FIRST_VALUE over two different properties. In cluster it becomes two per-shard reducers whose
    output names must not collide (`firstValueRemoteAlias` in `src/coord/dist_plan.cpp`), or the
    shard rejects the duplicate field instead of answering."""
    verify_shard_init(env)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'TAG',
               'Price', 'NUMERIC', 'price', 'NUMERIC').ok()
    conn.execute_command('HSET', 'doc1', 'g', 'a', 'Price', 1, 'price', 2)
    conn.execute_command('HSET', 'doc2', 'g', 'a', 'Price', 3, 'price', 1)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'GROUPBY', '1', '@g',
                  'REDUCE', 'FIRST_VALUE', '4', '@Price', 'BY', '@price', 'ASC',
                  'AS', 'Price_of_min_price',
                  'REDUCE', 'FIRST_VALUE', '4', '@price', 'BY', '@Price', 'ASC',
                  'AS', 'price_of_min_Price',
                  'REDUCE', 'FIRST_VALUE', '4', '@Price', 'BY', '@Price', 'DESC', 'AS', 'max_Price')
    env.assertEqual(res[0], 1, message=res)
    env.assertEqual(to_dict(res[1]), {'g': 'a', 'Price_of_min_price': '3',
                                      'price_of_min_Price': '2', 'max_Price': '3'}, message=res)

def testFirstValueWithQuantileResolution(env):
    """QUANTILE takes an optional resolution. In cluster it is forwarded to the coordinator-side
    estimator (`distributeQuantile` in `src/coord/dist_plan.cpp`), so a GROUPBY that mixes it
    with a distributed FIRST_VALUE keeps working once FIRST_VALUE no longer pins the GROUPBY
    to the coordinator."""
    verify_shard_init(env)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'TAG', 'name', 'TAG', 'price', 'NUMERIC').ok()
    for i in range(1, 101):
        conn.execute_command('HSET', f'doc:{i}', 'g', 'a', 'name', f'n{i}', 'price', i)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'GROUPBY', '1', '@g',
                  'REDUCE', 'FIRST_VALUE', '4', '@name', 'BY', '@price', 'DESC', 'AS', 'top',
                  'REDUCE', 'QUANTILE', '3', '@price', '0.5', '100', 'AS', 'median',
                  'REDUCE', 'QUANTILE', '2', '@price', '0.5', 'AS', 'median_default')
    env.assertEqual(res[0], 1, message=res)
    row = to_dict(res[1])
    env.assertEqual(row['top'], 'n100', message=res)
    # Every shard holds fewer rows than the 500-row sample, so both estimates see all 100 values.
    for key in ('median', 'median_default'):
        env.assertTrue(45 <= float(row[key]) <= 56, message=f'{key}={row[key]} in {res}')

def testFirstValueSeparatorInFieldNames(env):
    """`@a,b BY @c` and `@a BY @b,c` are different reducers that read alike once their arguments
    are joined with commas; each per-shard reducer still needs its own output name."""
    verify_shard_init(env)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'TAG').ok()
    conn.execute_command('HSET', 'doc1', 'g', 'a', 'a,b', 'ab1', 'c', 2, 'a', 'a1', 'b,c', 2)
    conn.execute_command('HSET', 'doc2', 'g', 'a', 'a,b', 'ab2', 'c', 1, 'a', 'a2', 'b,c', 1)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', '4', '@a,b', '@c', '@a', '@b,c',
                  'GROUPBY', '1', '@g',
                  'REDUCE', 'FIRST_VALUE', '4', '@a,b', 'BY', '@c', 'ASC', 'AS', 'x',
                  'REDUCE', 'FIRST_VALUE', '4', '@a', 'BY', '@b,c', 'ASC', 'AS', 'y')
    env.assertEqual(res[0], 1, message=res)
    env.assertEqual(to_dict(res[1]), {'g': 'a', 'x': 'ab2', 'y': 'a2'}, message=res)

def testFirstValueLoadsItsPropertiesOnTheShards(env):
    """In cluster, `distributeFirstValue` has the shards LOAD the properties a FIRST_VALUE
    names, as the coordinator-side GROUPBY had them do before the reducer was distributed. So
    without a LOAD, a FIRST_VALUE keeps working over `@__key` and over a field outside the
    schema, and keeps returning a SORTABLE field as stored rather than normalized. Standalone
    has never done any of that. A property the FIRST_VALUE does not name follows the usual
    rules in both modes: the GROUPBY key below comes normalized from the sort vector, unless
    the FIRST_VALUE names it too and so has it loaded."""
    verify_shard_init(env)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'TAG', 't', 'TEXT', 'SORTABLE').ok()
    conn.execute_command('HSET', 'doc1', 'g', 'a', 't', 'Hello World', 'name', 'x')

    def first_value(reducer_args, group='@g', load=()):
        return env.cmd('FT.AGGREGATE', 'idx', '*', *load, 'GROUPBY', '1', group,
                       'REDUCE', 'FIRST_VALUE', str(len(reducer_args)), *reducer_args, 'AS', 'fv')

    unloaded = (['@name'], ['@__key'], ['@name', 'BY', '@t'], ['@t', 'BY', '@name'])
    if env.isCluster():
        env.assertEqual(first_value(['@name']), [1, ['g', 'a', 'fv', 'x']])
        env.assertEqual(first_value(['@__key']), [1, ['g', 'a', 'fv', 'doc1']])
        env.assertEqual(first_value(['@name', 'BY', '@t']), [1, ['g', 'a', 'fv', 'x']])
        env.assertEqual(first_value(['@t', 'BY', '@name']), [1, ['g', 'a', 'fv', 'Hello World']])
        env.assertEqual(first_value(['@t']), [1, ['g', 'a', 'fv', 'Hello World']])
        env.assertEqual(first_value(['@t'], group='@t'),
                        [1, ['t', 'Hello World', 'fv', 'Hello World']])
        # `LOAD *` does not provide the document key; the explicit load still does.
        env.assertEqual(first_value(['@__key'], load=('LOAD', '*')), [1, ['g', 'a', 'fv', 'doc1']])
    else:
        for reducer_args in unloaded:
            env.expect('FT.AGGREGATE', 'idx', '*', 'GROUPBY', '1', '@g',
                       'REDUCE', 'FIRST_VALUE', str(len(reducer_args)), *reducer_args, 'AS', 'fv') \
               .error().contains('Property not loaded nor in pipeline')
        env.assertEqual(first_value(['@t']), [1, ['g', 'a', 'fv', 'hello world']])
        env.assertEqual(first_value(['@t'], group='@t'),
                        [1, ['t', 'hello world', 'fv', 'hello world']])

    # Both modes agree once the properties are LOADed, and on a GROUPBY key the FIRST_VALUE
    # does not name.
    for reducer_args in unloaded:
        res = first_value(reducer_args, load=('LOAD', '3', '@name', '@__key', '@t'))
        env.assertEqual(res[0], 1, message=res)
        expected = {'@name': 'x', '@__key': 'doc1', '@t': 'Hello World'}[reducer_args[0]]
        env.assertEqual(to_dict(res[1])['fv'], expected, message=res)
    env.assertEqual(first_value(['@name'], group='@t', load=('LOAD', '1', '@name')),
                    [1, ['t', 'hello world', 'fv', 'x']])

@skip(cluster=True)
def test_required_fields(env):
    # Testing coordinator<-> shard `_REQUIRED_FIELDS` protocol
    env.expect('ft.create', 'idx', 'schema', 't', 'text').ok()
    env.cmd('HSET', '0', 't', 'hello')
    env.expect('ft.search', 'idx', 'hello', '_REQUIRED_FIELDS').error()
    env.expect('ft.search', 'idx', 'hello', '_REQUIRED_FIELDS', '2', 't').error()
    env.expect('ft.search', 'idx', 'hello', '_REQUIRED_FIELDS', '1', 't').equal([1, '0', '$hello', ['t', 'hello']])
    env.expect('ft.search', 'idx', 'hello', 'nocontent', 'SORTBY', 't', '_REQUIRED_FIELDS', '1', 't').equal([1, '0', '$hello'])
    # Field is not in Rlookup, will not load
    env.expect('ft.search', 'idx', 'hello', 'nocontent', '_REQUIRED_FIELDS', '1', 't').equal([1, '0', None])

@skip(cluster=True)
def test_required_fields_key_cache(env):
    """The shard-side `_REQUIRED_FIELDS` key cache: a key resolved on one row is reused on
    later rows (cache hit), a name unresolvable on early rows resolves once a later
    document's load creates its key (the NULL retry), and a NULL entry left by one cursor
    chunk is still retried on later `FT.CURSOR READ` chunks."""
    env.expect('ft.create', 'idx', 'schema', 't', 'text').ok()
    # doc1 lacks `dyn`; doc2 carries it. Without sorting, reply order is docId
    # (insertion) order, so doc1 serializes first.
    env.cmd('HSET', 'doc1', 't', 'hello')
    env.cmd('HSET', 'doc2', 't', 'hello', 'dyn', 'world')

    # Content loading creates each document's keys just before its row is serialized:
    # `t` resolves on row 1 and must be served from the cache on row 2, while `dyn` is
    # unresolvable on row 1 (doc1's load did not create it) and must resolve on row 2.
    env.expect('ft.search', 'idx', 'hello', '_REQUIRED_FIELDS', '2', 't', 'dyn').equal(
        [2, 'doc1', '$hello', None, ['t', 'hello'],
            'doc2', '$hello', '$world', ['t', 'hello', 'dyn', 'world']])

    # Same late resolution across cursor chunks: chunk 1 serializes only doc1, leaving
    # `dyn` unresolved in the cached request; the next chunk's `LOAD *` row creates the
    # key, and the retained NULL entry must be retried rather than frozen.
    res, cursor = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', '*',
                          '_REQUIRED_FIELDS', '1', 'dyn', 'WITHCURSOR', 'COUNT', '1')
    env.assertEqual(res, [1, None, ['t', 'hello']], message=res)
    res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
    env.assertEqual(res, [1, '$world', ['t', 'hello', 'dyn', 'world']], message=res)
    if cursor:
        env.cmd('FT.CURSOR', 'DEL', 'idx', cursor)


def check_info_commandstats(env, cmd):
    res = env.cmd('INFO', 'COMMANDSTATS')
    env.assertGreater(res['cmdstat_' + cmd]['usec'], res['cmdstat__' + cmd]['usec'])

@skip(cluster=False, redis_less_than="6.2.0")
def testCommandStatsOnRedis(env):
    # This test checks the total time spent on the Coordinator is greater then
    # on a single shard

    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE').ok()
    # _FT.CREATE is not called. No option to test

    for i in range(100):
        conn.execute_command('HSET', i, 't', 'Hello world!')

    env.expect('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 0).equal([100])
    check_info_commandstats(env, 'FT.SEARCH')

    env.expect('FT.AGGREGATE', 'idx', 'hello', 'LIMIT', 0, 0).noError()
    check_info_commandstats(env, 'FT.AGGREGATE')

    conn.execute_command('FT.INFO', 'idx')
    check_info_commandstats(env, 'FT.INFO')

@skip(cluster=False)
def testPendingCommands():
    num_io_threads = 2 # Multiple IO threads for an edge case in `SHARD_CONNECTION_STATES`
    env = Env(moduleArgs=f'SEARCH_IO_THREADS {num_io_threads}')
    verify_shard_init(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    max_pending_commands = 50

    # Run each command `max_pending_commands` times, to verify they are not pending
    # after they are executed, and that the coordinator is still responsive.
    for _ in range(max_pending_commands * num_io_threads):
        env.cmd(config_cmd(), 'SET', 'CONN_PER_SHARD', '0')
    env.expect('FT.SEARCH', 'idx', 'hello').equal([0])

    for _ in range(max_pending_commands * num_io_threads):
        env.cmd(debug_cmd(), 'SHARD_CONNECTION_STATES')
    env.expect('FT.SEARCH', 'idx', 'hello').equal([0])

    for _ in range(max_pending_commands * num_io_threads):
        env.cmd('SEARCH.CLUSTERINFO')
    env.expect('FT.SEARCH', 'idx', 'hello').equal([0])

def test_curly_brackets(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE').ok()

    conn.execute_command('HSET', 'foo{bar}', 't', 'Hello world!')
    env.expect('ft.search', 'idx', 'hello').equal([1, 'foo{bar}', ['t', 'Hello world!']])
    env.expect('ft.aggregate', 'idx', 'hello', 'LOAD', 1, '__key').equal([1, ['__key', 'foo{bar}']])

@skip(cluster=False)
def test_MOD_3540(env):
    # check server does not crash when MAX argument for SORTBY is greater than 10
    conn = getConnectionByEnv(env)

    conn.execute_command('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT')
    for i in range(100):
        conn.execute_command('HSET', i, 't', i)

    env.expect('FT.SEARCH', 'idx', '*', 'SORTBY', 't', 'DESC', 'MAX', '20')

def test_error_propagation_from_shards(env):
    """Tests that errors from the shards are propagated properly to the
    coordinator, for both `FT.SEARCH` and `FT.AGGREGATE` commands.
    We check the following errors:
    1. Non-existing index.
    2. Bad query.

    * Timeouts are handled and tested separately.
    """

    SkipOnNonCluster(env)

    # indexing an index that doesn't exist (today revealed only in the shards)
    env.expect('FT.AGGREGATE', 'idx', '*').error().contains('SEARCH_INDEX_NOT_FOUND Index not found')
    env.expect('FT.SEARCH', 'idx', '*').error().contains('SEARCH_INDEX_NOT_FOUND Index not found')

    # Bad query
    # create the index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.AGGREGATE', 'idx', '**').error().contains('Syntax error')
    env.expect('FT.SEARCH', 'idx', '**').error().contains('Syntax error')

    # Other stuff that are being checked only on the shards (FYI):
    #   1. The language requested in the command.
    #   2. The scorer requested in the command.
    #   3. Parameters evaluation

@skip(cluster=False, min_shards=2)
def test_index_missing_on_one_shard(env):
    """Tests that we get an error if the index is missing on one shard.
    """

    first_conn = env.getConnection(0)

    # Create an index on all shards
    index_name = 'idx'
    env.expect(
        'FT.CREATE', index_name, 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT',
        'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2,
        'DISTANCE_METRIC', 'L2').ok()

    # Drop the index on only one shard (without recreating it)
    first_conn.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    first_conn.execute_command('_FT.DROPINDEX', index_name)

    error_msg = f'SEARCH_INDEX_NOT_FOUND Index not found: {index_name}'

    # Query via the shard connection
    try:
        first_conn.execute_command('_FT.INFO', index_name)
        env.assertTrue(False) # Should not reach this point
    except Exception as e:
        env.assertContains(error_msg, str(e))

    # Should fail regardless of which shard is the coordinator
    read_only_cmds = (
        ('FT.INFO', index_name),
        ('FT.SEARCH', index_name, '*'),
        ('FT.AGGREGATE', index_name, '*'),
        ('FT.HYBRID', index_name, 'SEARCH', '*',
         'VSIM', '@v', '$BLOB', 'PARAMS', '2', 'BLOB', 'aaaabbbb'),
    )
    for shard in range(1, env.shardsCount + 1):
        shard_conn = env.getConnection(shard)
        for cmd in read_only_cmds:
            try:
                shard_conn.execute_command(*cmd)
                env.assertTrue(False, message=f'{cmd[0]} should have failed on shard {shard}')
            except Exception as e:
                env.assertContains(error_msg, str(e))

    # Query via the cluster connection
    env.expect('FT.SYNUPDATE', index_name, '1', 'a', 'b')\
                .error().contains(error_msg)
    env.expect('FT.ALTER', index_name, 'SCHEMA', 'ADD', 'n2', 'NUMERIC')\
                .error().contains(error_msg)
    # FT.TAGVALS: query the shard directly (not via coordinator) to ensure we hit
    # the shard where the index is missing, avoiding non-deterministic fanout behavior.
    try:
        first_conn.execute_command('_FT.TAGVALS', index_name, 'n')
        env.assertTrue(False, message="TAGVALS should have failed with index not found")
    except Exception as e:
        env.assertContains(error_msg, str(e))
    env.expect('FT.MGET', index_name, 'doc1').error().contains(error_msg)
    env.expect('FT.DROP', index_name).error().contains(error_msg)

@skip(cluster=False)
def test_timeout():
    """Tests that timeouts are handled properly by the coordinator.
    We check that the coordinator returns a timeout error when the timeout is
    reached in the shards or in the coordinator itself.
    """

    env = Env(moduleArgs='DEFAULT_DIALECT 2 ON_TIMEOUT FAIL TIMEOUT 1')
    conn = getConnectionByEnv(env)

    # Create the index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT').ok()

    # Populate the database with many documents (more docs --> less flakiness)
    n_docs = 25000 * env.shardsCount
    for i in range(n_docs):
        conn.execute_command('HSET', i ,'t1', str(i))

    # No client cursor
    env.expect(
        'FT.AGGREGATE', 'idx', '*', 'LOAD', '2', '@t1', '@__key', 'APPLY',
        '@t1 ^ @t1', 'AS', 't1exp', 'groupby', '2', '@t1', '@t1exp', 'REDUCE',
        'tolist', '1', '@__key', 'AS', 'keys', 'timeout', '1'
    ).error().contains('SEARCH_TIMEOUT Timeout limit was reached')

    # Client cursor mid execution
    env.expect(
        'FT.AGGREGATE', 'idx', '*', 'LOAD', '*', 'WITHCURSOR', 'COUNT', n_docs,
        'timeout', '1'
    ).error().contains('SEARCH_TIMEOUT Timeout limit was reached')

    # FT.SEARCH
    env.expect(
        'FT.SEARCH', 'idx', '*', 'LIMIT', '0', n_docs, 'timeout', '1'
    ).error().contains('SEARCH_TIMEOUT Timeout limit was reached')

@skip(cluster=False, min_shards=2)
def test_mod_6287(env):
    """Tests that the coordinator does not crash on aggregations with cursors,
    when some of the shards return an error while the others don't. Specifically,
    such a scenario depicted in PR #4324 results in a crash since the `depleted`
    and `pending` flags/counter were not aligned."""

    conn = getConnectionByEnv(env)
    con2 = env.getConnection(2)

    # Create an index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()

    # Populate the database with enough documents to make sure that each shard
    # will get at least 2 `_FT.CURSOR READ` commands from the coordinator, and
    # still have more docs to return.
    # Each such command pulls 1000 docs from each shard, so 2500 should work.
    n_docs = 2500 * env.shardsCount
    for i in range(n_docs):
        conn.execute_command('HSET', i, 'n', i)

    # Dispatch an aggregate with cursor command to the coordinator
    res, cid = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', '*', 'WITHCURSOR')
    received = len(res)-1

    # Delete a shard cursor (of shard 2 in this case) so that once the coordinator
    # sends a `CURSOR READ` command to that shard, it will return an error.
    # Now (after PR 6287), the command for the errored shard will be set as
    # `depleted`, such that the `depleted` shards will be aligned with the
    # `pending` counter.
    con2.execute_command(debug_cmd(), 'DELETE_LOCAL_CURSORS')

    # Dispatch an `FT.CURSOR READ` command that will request for more results from the shards
    # This results in the crash solved by #6287
    res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid, 'COUNT', n_docs - received)
    env.assertEqual(cid, 0)

    # Send another command to make sure that the coordinator is healthy
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', '0', str(n_docs))
    env.assertEqual(len(res)-1, n_docs)

def test_single_shard_optimization():
    env = Env(shardsCount=1) # Either standalone or cluster with 1 shard

    # Create the index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC').ok()
    with env.getClusterConnectionIfNeeded() as conn:
        for i in range(100):
            conn.execute_command('HSET', i, 't', 'Hello world!', 'n', i)

    # Search
    env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'n', 'RETURN', 0).equal([100] + [str(i) for i in range(10)])

    # Aggregate
    env.expect('FT.AGGREGATE', 'idx', 'hello', 'SORTBY', '1', '@n').equal([100] + [['n', str(i)] for i in range(10)])

    # Cursor
    res, cid = env.cmd('FT.AGGREGATE', 'idx', 'hello', 'SORTBY', '1', '@n', 'LIMIT', '0', '19', 'WITHCURSOR', 'COUNT', '10')
    env.assertEqual(res[1:], [['n', str(i)] for i in range(10)])
    env.assertNotEqual(cid, 0)
    res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
    env.assertEqual(res[1:], [['n', str(i)] for i in range(10, 19)])
    env.assertEqual(cid, 0)

    # Profile
    env.expect('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'hello').noError().apply(lambda res: to_dict(res[1])['Coordinator']).equal([])
    # A simple validation that we get a standalone error response
    env.expect('FT.PROFILE', 'idx', 'SEARCH', 'hello', 'world').error().contains('The QUERY keyword is expected')
    # Verify that PROFILE does not support WITHCURSOR
    env.expect('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', 'hello', 'WITHCURSOR').error().contains('FT.PROFILE does not support cursor')

    # SpellCheck
    env.expect('FT.SPELLCHECK', 'idx', 'hell').equal([['TERM', 'hell', [['1', 'hello']]]])



def _set_all_shards_unreachable(env: Env):
    """Set topology so all shards point to unreachable addresses (port 9)."""
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    env.expect('SEARCH.CLUSTERSET',
               'MYID', '1',
               'RANGES', '2',
               'SHARD', '1', 'SLOTRANGE', '0', '8191',
               'ADDR', '127.0.0.1:9', 'MASTER',
               'SHARD', '2', 'SLOTRANGE', '8192', '16383',
               'ADDR', '127.0.0.1:9', 'MASTER'
    ).ok()
    # Wait for the new topology to be applied
    wait_for_condition(
        lambda: (env.cmd('SEARCH.CLUSTERINFO')[5][0][7] == 9, {}),
        'Failed waiting for topology to be applied'
    )


def _set_one_shard_unreachable(env: Env):
    """Set topology so one shard is reachable and one points to an unreachable address."""
    # Get the real shard address before we modify the topology
    cluster_info = env.cmd('SEARCH.CLUSTERINFO')
    # cluster_info[5] is the shards array, [0] is first shard, [7] is port, [5] is host
    real_port = cluster_info[5][0][7]
    real_host = cluster_info[5][0][5]

    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    env.expect('SEARCH.CLUSTERSET',
               'MYID', '1',
               'RANGES', '2',
               'SHARD', '1', 'SLOTRANGE', '0', '8191',
               'ADDR', f'{real_host}:{real_port}', 'MASTER',
               'SHARD', '2', 'SLOTRANGE', '8192', '16383',
               'ADDR', '127.0.0.1:9', 'MASTER'
    ).ok()
    # Wait for the new topology to be applied (check that any shard has port 9)
    wait_for_condition(
        lambda: (any(shard[7] == 9 for shard in env.cmd('SEARCH.CLUSTERINFO')[5]), {}),
        'Failed waiting for topology to be applied'
    )


def _test_all_queries_fail_on_unreachable_shard(env: Env, scenario: str):
    """Test that FT.SEARCH, FT.AGGREGATE, and FT.HYBRID all return an error."""
    # FT.SEARCH returns an error (does not hang)
    with TimeLimit(5, f'FT.SEARCH hung ({scenario})'):
        env.expect('FT.SEARCH', 'idx', '*').error().contains('Could not send query to cluster')

    # FT.AGGREGATE returns an error (does not hang)
    with TimeLimit(5, f'FT.AGGREGATE hung ({scenario})'):
        env.expect('FT.AGGREGATE', 'idx', '*').error().contains('Could not send query to cluster')

    # FT.AGGREGATE with cursor returns an error (does not hang)
    with TimeLimit(5, f'FT.AGGREGATE WITHCURSOR hung ({scenario})'):
        env.expect('FT.AGGREGATE', 'idx', '*', 'WITHCURSOR').error().contains('Could not send query to cluster')

    # FT.AGGREGATE WITHCOUNT returns an error (does not hang)
    with TimeLimit(5, f'FT.AGGREGATE WITHCOUNT hung ({scenario})'):
        env.expect('FT.AGGREGATE', 'idx', '*', 'WITHCOUNT').error().contains('Could not send query to cluster')

    # FT.HYBRID returns an error (does not hang)
    with TimeLimit(5, f'FT.HYBRID hung ({scenario})'):
        env.expect('FT.HYBRID', 'idx',
                   'SEARCH', '*',
                   'VSIM', '@v', '$BLOB',
                   'PARAMS', '2', 'BLOB', 'abcdefgh'
        ).error().contains('Could not send query to cluster')


@skip(cluster=False, min_shards=2)
def test_queries_fail_on_all_shards_unreachable(env: Env):
    """Test that all query commands (FT.SEARCH, FT.AGGREGATE, FT.HYBRID) return an error
    when all shards are unreachable, rather than hanging indefinitely.

    When MRCluster_SendCommand fails (REDIS_ERR) during the initial fanout, the error
    must be routed through the user callback so that:
    - FT.SEARCH: The reducer receives the error and returns it to the client
    - FT.AGGREGATE: The error is pushed to the channel and consumed by rpnetNext
    - FT.HYBRID: The no-reply path records the communication error and unblocks
      ProcessHybridCursorMappings' channel wait
    """
    # Create an index and add data before breaking topology
    env.expect('FT.CREATE', 'idx', 'SCHEMA',
               't', 'TEXT',
               'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(10):
        conn.execute_command('HSET', f'doc{i}', 't', f'hello{i}', 'v', 'abcdefgh')

    # Pause topology refresh so our invalid topology stays in effect
    env.expect(debug_cmd(), 'PAUSE_TOPOLOGY_UPDATER').ok()
    # Set validation timeout to 1ms so we don't wait for unreachable shards
    env.expect(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', '1').ok()

    _set_all_shards_unreachable(env)
    _test_all_queries_fail_on_unreachable_shard(env, 'all shards unreachable')


@skip(cluster=False, min_shards=2)
def test_queries_fail_on_one_shard_unreachable(env: Env):
    """Test that all query commands (FT.SEARCH, FT.AGGREGATE, FT.HYBRID) return an error
    when one shard is unreachable, rather than hanging indefinitely or returning partial results.
    """
    # Create an index and add data before breaking topology
    env.expect('FT.CREATE', 'idx', 'SCHEMA',
               't', 'TEXT',
               'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    for i in range(10):
        conn.execute_command('HSET', f'doc{i}', 't', f'hello{i}', 'v', 'abcdefgh')

    # Pause topology refresh so our invalid topology stays in effect
    env.expect(debug_cmd(), 'PAUSE_TOPOLOGY_UPDATER').ok()
    # Set validation timeout to 1ms so we don't wait for unreachable shards
    env.expect(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', '1').ok()

    _set_one_shard_unreachable(env)
    _test_all_queries_fail_on_unreachable_shard(env, 'one shard unreachable')


@skip(cluster=False)
@env_spec(shardsCount=2)
def test_fanout_requires_all_shards_by_default(env: Env):
    """One disconnected target must prevent writes even on the reachable shard."""
    def connected_shards(expected):
        states = env.cmd(debug_cmd(), 'SHARD_CONNECTION_STATES')
        pools = states[1::2]
        return len(pools) == 2 and sum('Connected' in pool for pool in pools) == expected, states

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'tag', 'TAG').ok()
    env.expect(debug_cmd(), 'PAUSE_TOPOLOGY_UPDATER').ok()
    try:
        env.expect(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', '1').ok()
        _set_one_shard_unreachable(env)

        # Ensure a partial fanout really can reach one shard before testing rejection.
        wait_for_condition(lambda: connected_shards(1), 'expected one connected shard')
        env.expect('FT.INFO', 'idx').error().contains('no responses received')
        env.expect('FT.TAGVALS', 'idx', 'tag').error().contains('Could not perform query')
        env.expect('FT.SPELLCHECK', 'idx', 'word').error().contains('Could not distribute command')
        env.expect('FT.MGET', 'idx', 'doc').error().contains('Could not process replies')
        for command in [
            ('FT.DROPINDEX', 'idx'),
            ('FT.CREATE', 'other', 'SCHEMA', 't', 'TEXT'),
            ('FT.ALTER', 'idx', 'SCHEMA', 'ADD', 't', 'TEXT'),
        ]:
            env.expect(*command).error().contains('Could not distribute command')
    finally:
        env.expect(debug_cmd(), 'RESUME_TOPOLOGY_UPDATER').ok()

    wait_for_condition(lambda: connected_shards(2), 'expected both shards to reconnect')
    for shard in shardsConnections(env):
        env.assertEqual(shard.execute_command('FT._LIST'), ['idx'])
        shard.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
        info = to_dict(shard.execute_command('_FT.INFO', 'idx'))
        env.assertEqual([to_dict(a)['attribute'] for a in info['attributes']], ['tag'])
    env.expect('FT.DROPINDEX', 'idx').ok()
    env.expect('FT.CREATE', 'other', 'SCHEMA', 't', 'TEXT').ok()


@skip(cluster=False, redis_less_than="8.0.0")
def test_validation_preserves_connection_round_robin():
    """Search and iterator preflight must not consume connection-pool turns."""
    env = Env(moduleArgs='WORKERS 3 SEARCH_IO_THREADS 1 CONN_PER_SHARD 4')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE', 'UNF').ok()
    shards = [env.getConnection(i) for i in range(env.shardsCount)]
    with TimeLimit(5, 'Not all pool connections became ready'):
        while True:
            states = env.cmd(debug_cmd(), 'SHARD_CONNECTION_STATES')
            if (len(states) == 2 * env.shardsCount
                    and all(pool == ['Connected'] * 4 for pool in states[1::2])):
                break

    for command, internal_command in [
        (['FT.SEARCH', 'idx', '*', 'RETURN', '1', 't'], '_ft.search'),
        (['FT.AGGREGATE', 'idx', '*', 'LOAD', '1', '@t'], '_ft.aggregate'),
    ]:
        # Establish connections and negotiate the protocol before measuring commands.
        for _ in range(8):
            env.expect(*command).equal([0])
        before = [{c['id']: int(c['tot-cmds']) for c in shard.client_list()}
                  for shard in shards]
        for _ in range(8):
            env.expect(*command).equal([0])
        for shard, baseline in zip(shards, before):
            clients = shard.client_list()
            deltas = [int(c['tot-cmds']) - baseline.get(c['id'], 0)
                      for c in clients if c['cmd'].lower() == internal_command
                      and int(c['tot-cmds']) > baseline.get(c['id'], 0)]
            env.assertEqual(sorted(deltas), [2, 2, 2, 2], message=clients)

@skip(cluster=True)
def test_clusterset_on_standalone_server(env):
    """Without cluster mode Redis has no internal secret for the coordinator's
    shard connections to authenticate with; the server must stay up."""
    if RS_TEST_ENTERPRISE:
        env.skip()
    # Don't wait for the topology below to be validated
    env.cmd(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', 1)
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    port = env.cmd('CONFIG', 'GET', 'port')[1]
    logfile = env.cmd('CONFIG', 'GET', 'logfile')[1]
    log_path = os.path.join(env.cmd('CONFIG', 'GET', 'dir')[1], logfile)
    start = time.time()

    def tried_to_authenticate():
        if not logfile:
            # Logging to stdout (runtests.sh single-test mode without LOG=1): give the shard
            # connections a few reconnect rounds instead
            return time.time() - start > 1
        with open(log_path, encoding='utf-8', errors='replace') as f:
            return 'Cannot authenticate: no internal secret' in f.read()

    env.expect('SEARCH.CLUSTERSET', 'MYID', '1', 'RANGES', '1',
               'SHARD', '1', 'SLOTRANGE', '0', '16383',
               'ADDR', f'127.0.0.1:{port}', 'MASTER').ok()
    try:
        # Runs on the coordinator I/O thread, which then opens the shard connections
        env.cmd('SEARCH.CLUSTERINFO')
        with TimeLimit(10, 'No shard connection tried to authenticate'):
            # env.cmd, unlike env.expect, raises when the server is gone
            while env.cmd('PING') and not tried_to_authenticate():
                time.sleep(0.05)
        env.assertTrue(env.cmd('PING'))
    except redis.ConnectionError:
        env.assertTrue(False, message='Server went down after SEARCH.CLUSTERSET on a standalone server')
        return

    # Drop the unusable topology before the following tests
    env.stop()
    env.start()
