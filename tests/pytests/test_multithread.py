# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *
from concurrent.futures import ThreadPoolExecutor
import json
import threading

def initEnv(moduleArgs: str = 'WORKERS 1', **kwargs):
    assert(moduleArgs != '')
    env = Env(enableDebugCommand=True, moduleArgs=moduleArgs, **kwargs)
    return env


@skip(cluster=True)
def test_workers_pause_nowait():
    """Pause dispatch while a query is parked and keep the next query queued until resume."""
    env = initEnv(moduleArgs='WORKERS 1 TIMEOUT 0')
    if not isEnableAssertEnabled(env):
        env.expect(debug_cmd(), 'WORKERS', 'PAUSE_NOWAIT').error().contains(
            "Invalid argument for 'WORKERS' subcommand")
        return

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc:1', 'title', 'one')
    expected_reply = [1, 'doc:1']
    sync_point = 'BeforeSpecLock'

    def search():
        return conn.execute_command('FT.SEARCH', 'idx', '*', 'NOCONTENT')

    def workers_have_jobs(active, pending):
        stats = getWorkersThpoolStats(env)
        return (stats['numJobsInProgress'] == active and stats['totalPendingJobs'] == pending,
                stats)

    # A content-free query can finish after the sync point times out even if PAUSE holds the GIL.
    env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point, 5000).ok()
    with ThreadPoolExecutor(max_workers=2) as queries:
        first = queries.submit(search)
        paused = False
        try:
            wait_for_condition(
                lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
                'First query did not park', timeout=5)
            env.assertEqual(env.cmd(debug_cmd(), 'WORKERS', 'PAUSE_NOWAIT'), 'OK')
            paused = True
            assert env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, (
                'PAUSE_NOWAIT returned after the parked query was released')

            second = queries.submit(search)
            wait_for_condition(lambda: workers_have_jobs(1, 1),
                               'Second query did not queue while the first was parked', timeout=5)
            env.expect(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point).ok()
            env.assertEqual(first.result(timeout=5), expected_reply)
            wait_for_condition(lambda: workers_have_jobs(0, 1),
                               'Second query did not stay queued after the first finished', timeout=5)
        finally:
            env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
            if paused:
                env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()

        env.assertEqual(second.result(timeout=5), expected_reply)

# Regression helper for MOD-18356: a query is parsed (capturing a field index) on the main
# thread, but its job only runs later on a worker thread. A concurrent FT.ALTER can reallocate
# IndexSpec.fields in between, so the query must resolve fields through their stable index at
# run time rather than a pointer captured at parse time.
def assert_query_survives_field_alter_race(env, idx, query_args, expected_count):
    result = {}
    def run_query():
        conn = getConnectionByEnv(env)
        result['res'] = conn.execute_command(*query_args)

    with paused_workers(env):
        thread = threading.Thread(target=run_query, name='alter-race-query', daemon=True)
        thread.start()

        # Wait for the query's job to be queued, so it captured its field index before the
        # ALTER below runs, but cannot evaluate it until the workers are resumed.
        wait_for_condition(
            lambda: (getWorkersThpoolStats(env)['totalPendingJobs'] >= 1, getWorkersThpoolStats(env)),
            'Timed out waiting for the query to queue on the paused worker pool',
        )

        # Grows IndexSpec.fields, which may move it via rm_realloc.
        env.expect('FT.ALTER', idx, 'SCHEMA', 'ADD', 'extra', 'TEXT').ok()

    thread.join(timeout=10)
    env.assertFalse(thread.is_alive(), message='query did not complete after workers resumed')
    env.assertEqual(result['res'][0], expected_count)

def testEmptyBuffer():
    env = initEnv()
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')

    env.expect('ft.search', 'idx', '*', 'sortby', 'n').equal([0])


def CreateAndSearchSortBy(docs_count):
    env = initEnv()
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')
    conn = getConnectionByEnv(env)

    for n in range (1, docs_count + 1):
        doc_name = f'doc{n}'
        conn.execute_command('HSET', doc_name, 'n', n)
    output = conn.execute_command('FT.SEARCH', 'idx', '*', 'sortby', 'n')

    # The first element in the results array is the number of docs.
    env.assertEqual(output[0], docs_count)

    # The results are sorted according to n
    result_len = 2
    n = 1
    for i in range(1, len(output) - result_len, result_len):
        result = output[i: i + result_len]
        # docs id starts from 1
        # each result should contain the doc name, the field name and its value
        expected = [f'doc{n}', ['n', f'{n}']]
        env.assertEqual(result, expected)
        n += 1


def testSimpleBuffer():
    CreateAndSearchSortBy(docs_count = 10)

# In this test we have more than BlockSize docs to buffer, we want to make sure there are no leaks
# caused by the safe-loader memory management.
def testMultipleBlocksBuffer():
    CreateAndSearchSortBy(docs_count = 2500)


@skip(cluster=True)
def test_worker_threads_sanity():
    env = initEnv(moduleArgs='WORKERS 2 DEFAULT_DIALECT 2')
    n_vectors = 100
    dim = 4
    # Load random vectors into redis.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'HNSW', '8', 'TYPE', 'FLOAT32', 'M', '64',
               'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    # Run DEBUG RELOAD twice to see that the thread pool is running as expected
    # (even after threads are terminated once).
    for it in range(2):
        # At first iteration insert vectors 0,1,...,n_vectors-1, and the second insert ids
        # n_vectors, n_vector+1,...,2*n_vectors-1.
        env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
        load_vectors_to_redis(env, n_vectors, 0, dim, ids_offset=it*n_vectors)
        env.assertEqual(getWorkersThpoolStats(env)['totalPendingJobs'], n_vectors, message=f"iteration {it+1}")
        env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'], 0 if it==0 else 2*n_vectors,
                        message=f"iteration {it+1}")
        waitForRdbSaveToFinish(env)
        # i=1 before reload, and i=2 after.
        for i in env.reloadingIterator():
            # Before reload, we expect that every vector that were loaded into redis will increase pending jobs in 1,
            # and after reload, we expect to have no pending jobs (as we are waiting for jobs to be done upon loading).
            env.assertEqual(getWorkersThpoolStats(env)['totalPendingJobs'], n_vectors if i==1 else 0,
                            message=f"iteration {it+1} {'before' if i==1 else 'after'} loading")

            # At first iteration before reload we expect no jobs to be executed (thread pool paused).
            # At second iteration before reload we expect 2*n_vectors jobs to be executed, before and after reload of
            # the first iteration.
            # At first iteration after reload we expect 2*n_vectors jobs to be executed as well (thread pool paused).
            # At second iteration after reload we expect another n_vectors jobs to be executed (the second batch of
            # vectors), after we resumed the workers, and then another 2*n_vector jobs upon loading. Overall 3*n_vectors
            # jobs were added.
            env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'],
                            (0 if it==0 else 2*n_vectors) if i==1 else (2*n_vectors if it==0 else 5*n_vectors),
                            message=f"iteration {it+1} {'before' if i==1 else 'after'} loading")
            assertInfoField(env, 'idx', 'num_docs', n_vectors*(it+1))
            # Resume the workers thread pool, let the background indexing start (in the first iteration it is paused)
            if i==1:
                env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()
            # At first, we expect to see background indexing, but after RDB load, we expect that all vectors
            # are indexed before RDB loading ends
            debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
            if i==2:
                env.assertEqual(debug_info['BACKGROUND_INDEXING'], 0, message=f"iteration {it+1} after reloading")
            env.expect(debug_cmd(), 'WORKERS', 'drain').ok()


def test_delete_index_while_indexing():
    env = initEnv(moduleArgs='WORKERS 2 DEFAULT_DIALECT 2')
    n_shards = env.shardsCount
    n_vectors = 100 * n_shards
    dim = 4
    data_type = 'FLOAT16'
    # Load random vectors into redis.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'HNSW', '8', 'TYPE', data_type, 'M', '64',
               'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
    load_vectors_to_redis(env, n_vectors, 0, dim, data_type)
    assertInfoField(env, 'idx', 'num_docs', n_vectors)
    n_local_vector = get_vecsim_debug_dict(env, 'idx', 'vector')['INDEX_LABEL_COUNT']

    # Delete index while vectors are being indexed (to validate proper cleanup of background jobs in sanitizer).
    # We expect that jobs will continue running, but the weak ref will not be promoted, and we discard them.
    env.cmd('FT.DROPINDEX', 'idx')
    stats = getWorkersThpoolStats(env)
    env.assertEqual(n_local_vector, stats['totalPendingJobs'], message=stats)
    env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()
    env.expect(debug_cmd(), 'WORKERS', 'DRAIN').ok()
    stats = getWorkersThpoolStats(env)
    env.assertEqual(n_local_vector, stats['totalJobsDone'], message=stats)


# Regression test for MOD-18356 (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_vector_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    dim = 4
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32',
               'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    query_vec = load_vectors_to_redis(env, n_vec=10, query_vec_index=0, vec_size=dim)

    query_args = ('FT.SEARCH', 'idx', '*=>[KNN 3 @vector $blob]',
                  'PARAMS', 2, 'blob', query_vec.tobytes(), 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_tag_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'tag', 'TAG').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'tag', 'foo')

    query_args = ('FT.SEARCH', 'idx', '@tag:{foo}', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_numeric_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'num', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'num', i)

    query_args = ('FT.SEARCH', 'idx', '@num:[0 10]', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race). WITHOUTCOUNT routes the
# wildcard query through the SORTBY optimizer's partial-range path (query_optimizer.c /
# newNumericTopKFromOptimizer), a separate field-index re-derivation site from the plain numeric
# filter above.
@skip(cluster=True)
def test_numeric_optimizer_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'num', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'num', i)

    query_args = ('FT.SEARCH', 'idx', '*', 'SORTBY', 'num', 'LIMIT', 0, 3,
                  'WITHOUTCOUNT', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race). Combining a scored predicate
# with a filter on the SORTBY field routes through the optimizer's Hybrid mode instead: here
# checkQueryTypes pulls the numeric node out of the query tree and reuses its already-parsed
# NumericFilter (fieldIndex set at parse time) as the optimizer's own filter, rather than
# building a fresh one - the wildcard case above never exercises that reuse.
@skip(cluster=True)
def test_numeric_optimizer_hybrid_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'num', 'NUMERIC', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'num', i, 't', f'hello{i}')

    query_args = ('FT.SEARCH', 'idx', '(hello0|hello1|hello2) @num:[0 10]', 'SORTBY', 'num',
                  'LIMIT', 0, 3, 'WITHOUTCOUNT', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_geo_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'geo', 'GEO').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'geo', '1.23,4.56')

    query_args = ('FT.SEARCH', 'idx', '@geo:[1.23 4.56 10 km]', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_missing_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'txt', 'TEXT', 'INDEXMISSING', 'n', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'n', i)

    query_args = ('FT.SEARCH', 'idx', 'ismissing(@txt)', 'RETURN', 0, 'DIALECT', 2)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


# Regression test (see assert_query_survives_field_alter_race).
@skip(cluster=True)
def test_geoshape_query_survives_field_alter_race():
    env = initEnv(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'geom', 'GEOSHAPE', 'SPHERICAL').ok()
    conn = getConnectionByEnv(env)
    point = 'POINT(34.9010 29.7010)'
    for i in range(3):
        conn.execute_command('HSET', f'doc{i}', 'geom', point)

    poly = 'POLYGON((34.9001 29.7001, 34.9001 29.7100, 34.9100 29.7100, 34.9100 29.7001, 34.9001 29.7001))'
    query_args = ('FT.SEARCH', 'idx', '@geom:[within $poly]',
                  'PARAMS', 2, 'poly', poly, 'RETURN', 0, 'DIALECT', 3)
    assert_query_survives_field_alter_race(env, 'idx', query_args, expected_count=3)


def do_burst_threads_sanity(algo, data_type, test_name):
    env = initEnv(moduleArgs='MIN_OPERATION_WORKERS 2 DEFAULT_DIALECT 2')
    # Sanity check that the test parameters match the test name
    env.assertEqual([algo, data_type], test_name.split('_')[-2:])
    n_vectors = 100 * env.shardsCount
    dim = 4
    k = 10
    expected_total_jobs = 0

    additional_params = {'HNSW': ['EF_CONSTRUCTION', n_vectors, 'EF_RUNTIME', n_vectors],
    'FLAT': [], 'SVS-VAMANA': ['CONSTRUCTION_WINDOW_SIZE', n_vectors, 'SEARCH_WINDOW_SIZE', n_vectors]}
    # Load random vectors into redis, save the first one to use as query vector later on. We set EF_C and
    # EF_R to n_vectors to ensure that all vectors would be reachable in HNSW and avoid flakiness in search.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', algo, str(6+len(additional_params[algo])),
                'TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2', *additional_params[algo]).ok()
    query_vec = load_vectors_to_redis(env, n_vectors, 0, dim, data_type)
    drain_workers(env)
    n_local_vectors = get_vecsim_debug_dict(env, 'idx', 'vector')['INDEX_LABEL_COUNT']
    if algo == 'HNSW':
        # The maintenance worker ingests the initial load: one insert job per vector.
        expected_total_jobs = n_local_vectors

    res_before = env.cmd('FT.SEARCH', 'idx', '*=>[KNN $K @vector $vec_param]', 'SORTBY',
                                        '__vector_score', 'RETURN', 1, '__vector_score', 'LIMIT', 0, k,
                                        'PARAMS', 4, 'K', k, 'vec_param', query_vec.tobytes())
    # Expect that the first result's would be around zero, since the query vector itself exists in the
    # index (id 0)
    env.assertAlmostEqual(float(res_before[2][1]), 0, 1e-5)
    waitForRdbSaveToFinish(env)
    for i in env.reloadingIterator():
        debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
        env.assertEqual(debug_info['ALGORITHM'], 'TIERED' if algo == 'HNSW' or algo == 'SVS-VAMANA' else algo)
        if algo == 'HNSW':
            env.assertEqual(debug_info['BACKGROUND_INDEXING'], 0,
                            message=f"{'before loading' if i==1 else 'after loading'}")
            if i==2:  # after reloading in HNSW, we expect to run insert job for each vector
                expected_total_jobs += n_local_vectors
        assertInfoField(env, 'idx', 'num_docs', n_vectors)
        env.assertEqual(debug_info['INDEX_LABEL_COUNT'], n_local_vectors)
        env.assertEqual(getWorkersThpoolStats(env)['totalPendingJobs'], 0)
        if algo == 'HNSW':
            # Expect n_vector insert jobs for the initial load, and another n_vector during the reloading.
            env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'], expected_total_jobs)
        # Run the same KNN query and see that we are getting the same results after the reload
        res = env.cmd('FT.SEARCH', 'idx', '*=>[KNN $K @vector $vec_param]', 'SORTBY',
                                    '__vector_score', 'RETURN', 1, '__vector_score', 'LIMIT', 0, k,
                                    'PARAMS', 4, 'K', k, 'vec_param', query_vec.tobytes())
        env.assertEqual(res, res_before)

# Generate test functions for each combination of algorithm and data type
func_gen = lambda al, dt, tn: lambda: do_burst_threads_sanity(al, dt, tn)
for algo in VECSIM_ALGOS:
    for data_type in VECSIM_DATA_TYPES:
        if algo == 'SVS-VAMANA' and data_type not in ('FLOAT32', 'FLOAT16'):
            continue
        test_name = f"test_burst_threads_sanity_{algo}_{data_type}"
        globals()[test_name] = func_gen(algo, data_type, test_name)

def test_workers_priority_queue():
    env = initEnv(moduleArgs='WORKERS 2 DEFAULT_DIALECT 2')
    n_shards = env.shardsCount
    n_vectors = 200 * n_shards
    dim = 4
    data_type = 'BFLOAT16'

    # Load random vectors into redis, save the last one to use as query vector later on.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'HNSW', '6', 'TYPE', data_type, 'DIM', dim,
               'DISTANCE_METRIC', 'L2').ok()
    env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
    query_vec = load_vectors_to_redis(env, n_vectors, n_vectors-1, dim, data_type)
    assertInfoField(env, 'idx', 'num_docs', n_vectors)

    # Expect that some vectors are still being indexed in the background after we are done loading.
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    local_n_vectors = to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE']
    vectors_left_to_index = local_n_vectors

    # Run queries during indexing
    iteration_count = 0
    while debug_info['BACKGROUND_INDEXING'] == 1:
        env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()
        iteration_count+=1
        res = env.cmd('FT.SEARCH', 'idx', f'*=>[KNN $K @vector $vec_param EF_RUNTIME {n_vectors}]',
                                   'SORTBY', '__vector_score', 'RETURN', 1, '__vector_score', 'LIMIT', 0, 10,
                                   'PARAMS', 4, 'K', 10, 'vec_param', query_vec.tobytes())
        # Expect that the first result's would be around zero, since the query vector itself exists in the
        # index (last id)
        env.assertAlmostEqual(float(res[2][1]), 0, 1e-5)
        env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
        # We expect that the number of vectors left to index will decrease from one iteration to another.
        debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
        vectors_left_to_index_new = to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE']
        env.assertLessEqual(vectors_left_to_index_new, vectors_left_to_index)
        vectors_left_to_index = vectors_left_to_index_new
        # Number of jobs done should be the number of vector indexed plus number of queries that ran.
        env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'],
                        local_n_vectors-vectors_left_to_index + iteration_count)
    env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()


def test_buffer_limit():
    buffer_limit = 100
    env = initEnv(moduleArgs=f'WORKERS 2 DEFAULT_DIALECT 2 TIERED_HNSW_BUFFER_LIMIT {buffer_limit}')
    n_shards = env.shardsCount
    dim = 4
    n_vectors = 2 * n_shards * buffer_limit

    # Load random vectors into redis
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'HNSW', '6', 'TYPE', 'FLOAT32',
               'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
    load_vectors_to_redis(env, n_vectors, 0, dim)
    assertInfoField(env, 'idx', 'num_docs', n_vectors)

    # Verify that the frontend flat index is full up to the buffer limit, and the rest of the vectors were indexed
    # directly into HNSW backend index.
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    n_local_vectors = debug_info['INDEX_LABEL_COUNT']
    env.assertEqual(to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE'], buffer_limit)
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['INDEX_SIZE'], n_local_vectors-buffer_limit)

    env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()
    env.expect(debug_cmd(), 'WORKERS', 'DRAIN').ok()

    # After running all insert jobs, all vectors should move to the backend index.
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    env.assertEqual(to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE'], 0)
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['INDEX_SIZE'], n_local_vectors)

@skip(asan=True, msan=True)
def test_async_updates_sanity():
    env = initEnv(moduleArgs='WORKERS 2 DEFAULT_DIALECT 2 TIERED_HNSW_BUFFER_LIMIT 10000')
    set_thread_gc_config(env, clean_threshold=0)
    n_shards = env.shardsCount
    dim = 4
    block_size = 1024
    n_vectors = 2 * n_shards * block_size

    # Load random vectors into redis
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'vector', 'VECTOR', 'HNSW', '6', 'TYPE', 'FLOAT32',
               'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    query_before_update = load_vectors_to_redis(env, n_vectors, n_vectors-1, dim)
    n_local_vectors_before_update = get_vecsim_debug_dict(env, 'idx', 'vector')['INDEX_LABEL_COUNT']
    assertInfoField(env, 'idx', 'num_docs', n_vectors)
    res = env.cmd('FT.SEARCH', 'idx', f'*=>[KNN $K @vector $vec_param EF_RUNTIME {n_vectors}]',
                                       'SORTBY', '__vector_score', 'RETURN', 1, '__vector_score',
                                       'LIMIT', 0, 10, 'PARAMS', 4, 'K', 10, 'vec_param', query_before_update.tobytes())

    # Expect that the first result's would be around zero, since the query vector itself exists in the
    # index (id n_vectors-1)
    env.assertAlmostEqual(float(res[2][1]), 0, 1e-5)

    # Wait until all vectors are indexed into HNSW.
    env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'DRAIN']), ['OK']*n_shards)
    stats = run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'STATS'])
    env.assertEqual(sum([to_dict(shard_stat)['totalPendingJobs'] for shard_stat in stats]), 0)  # 0 in each shard
    total_jobs_done = sum([to_dict(shard_stat)['totalJobsDone'] for shard_stat in stats])

    env.assertEqual(total_jobs_done, n_vectors + n_shards)  # job per vector + one job for the query.
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['INDEX_SIZE'], n_local_vectors_before_update)

    # Overwrite vectors. All vectors were ingested into the background index, so now we collect new vectors
    # into the frontend index and prepare repair and ingest jobs. The overwritten vector were not removed from
    # the backend index yet.
    env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'PAUSE']), ['OK']*n_shards)
    query_vec = load_vectors_to_redis(env, n_vectors, 0, dim, ids_offset=0, seed=11) # new seed to generate new vectors
    assertInfoField(env, 'idx', 'num_docs', n_vectors)
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    local_marked_deleted_vectors = to_dict(debug_info['BACKEND_INDEX'])['NUMBER_OF_MARKED_DELETED']
    env.assertEqual(local_marked_deleted_vectors, n_local_vectors_before_update)

    # Get the updated number of local vectors after the update, and validate that all of them are in the frontend
    # index (hadn't been ingested already).
    n_local_vectors = get_vecsim_debug_dict(env, 'idx', 'vector')['INDEX_LABEL_COUNT']
    env.assertEqual(to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE'], n_local_vectors)
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['INDEX_SIZE'], n_local_vectors_before_update)

    # We dispose marked deleted vectors whenever we have at least <block_size> vectors that are ready
    # (that is, no other node in HNSW is pointing to the deleted node).
    while local_marked_deleted_vectors > block_size:
        env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'RESUME']), ['OK']*n_shards)
        res = env.cmd('FT.SEARCH', 'idx', f'*=>[KNN $K @vector $vec_param EF_RUNTIME {n_local_vectors}]',
                                   'SORTBY', '__vector_score', 'RETURN', 1, '__vector_score',
                                   'LIMIT', 0, 10, 'PARAMS', 4, 'K', 10, 'vec_param', query_vec.tobytes())
        # Expect that the first result's would be around zero, since the query vector itself exists in the
        # index (id 0)
        env.assertAlmostEqual(float(res[2][1]), 0, 1e-5)
        # Also validate that we don't find documents that are marked as deleted - the query vector was overwritten.
        res = env.cmd('FT.SEARCH', 'idx', f'*=>[KNN $K @vector $vec_param EF_RUNTIME {n_vectors}]',
                                           'SORTBY', '__vector_score', 'RETURN', 1, '__vector_score',
                                           'LIMIT', 0, 10, 'PARAMS', 4, 'K', 10, 'vec_param',
                      query_before_update.tobytes())
        env.assertGreater(float(res[2][1]), float(0))

        # Wait for this cycle so a slow fork cannot accumulate redundant GC requests.
        forceInvokeGC(env, timeout=0)

        # Number of zombies should decrease from one iteration to another.
        env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'PAUSE']), ['OK']*n_shards)
        debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')

        local_marked_deleted_vectors_new = to_dict(debug_info['BACKEND_INDEX'])['NUMBER_OF_MARKED_DELETED']
        env.assertLessEqual(local_marked_deleted_vectors_new, local_marked_deleted_vectors)
        local_marked_deleted_vectors = local_marked_deleted_vectors_new

    # Eventually, all updated vectors should be in the backend index, and all zombies should be removed.
    env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'RESUME']), ['OK']*n_shards)
    env.assertEqual(run_command_on_all_shards(env, *[debug_cmd(), 'WORKERS', 'DRAIN']), ['OK']*n_shards)

    forceInvokeGC(env, timeout=0)
    debug_info = get_vecsim_debug_dict(env, 'idx', 'vector')
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['INDEX_SIZE'], n_local_vectors)
    env.assertEqual(to_dict(debug_info['FRONTEND_INDEX'])['INDEX_SIZE'], 0)
    env.assertEqual(to_dict(debug_info['BACKEND_INDEX'])['NUMBER_OF_MARKED_DELETED'], 0)

@skip(cluster=True)
def test_multiple_loaders():
    env = initEnv()
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()
    n_docs = 10
    limit = 5

    conn = getConnectionByEnv(env)
    for n in range(n_docs):
        conn.execute_command('HSET', n, 'n', n)

    cmd = ['FT.AGGREGATE', 'idx', '*']
    cmd += ['LOAD', '*'] * limit # Add multiple loaders
    cmd += ['LIMIT', '0', limit]

    env.expect(*cmd).noError().apply(lambda x: x[1:]).equal([['n', '0'], ['n', '1'], ['n', '2'], ['n', '3'], ['n', '4']])

@skip(cluster=True)
def test_switch_loader_modes():
    # Create an environment with workers (0)
    env = initEnv('WORKERS 1')
    n_docs = 10
    cursor_count = 2
    # Having two loaders to test when the loader is last and when it is not
    query = ('FT.AGGREGATE', 'idx', '*', 'LOAD', '*', 'LOAD', '*', 'WITHCURSOR', 'COUNT', cursor_count)
    read_from_cursor = lambda cursor: env.expect('FT.CURSOR', 'READ', 'idx', cursor).noError().res[1]

    # Add some documents and create an index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()
    for n in range(n_docs):
        env.cmd('HSET', n, 'n', n)

    # Create a cursor while using the full mode
    _, cursor1 = env.cmd(*query)

    # Turn off the multithread mode (1)
    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()

    # Create a cursor while using the off mode
    _, cursor2 = env.cmd(*query)
    # Read from the first cursor
    cursor1 = read_from_cursor(cursor1)

    # Turn on the multithread mode (2)
    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()

    # Read from the cursors
    cursor1 = read_from_cursor(cursor1)
    cursor2 = read_from_cursor(cursor2)

    # Turn off the multithread mode (3)
    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()

    # Read from the cursors
    cursor1 = read_from_cursor(cursor1)
    cursor2 = read_from_cursor(cursor2)

    # Turn on the multithread mode last time (4)
    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()

    # Read from the second cursor
    cursor2 = read_from_cursor(cursor2)

    # Delete the cursors.
    # The first cursor should be in the off mode and the second cursor should be in the full mode
    # We expect no errors or leaks
    env.expect('FT.CURSOR', 'DEL', 'idx', cursor1).noError().ok()
    env.expect('FT.CURSOR', 'DEL', 'idx', cursor2).noError().ok()

    # Send a new query with an implicit loader
    _, cursor3 = env.cmd('FT.AGGREGATE', 'idx', '*', 'GROUPBY', '1', '@n',
                         'WITHCURSOR', 'COUNT', cursor_count)

    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()

    cursor3 = read_from_cursor(cursor3)

    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()

    cursor3 = read_from_cursor(cursor3)

    env.expect('FT.CURSOR', 'DEL', 'idx', cursor3).noError().ok()

@skip(cluster=False)
def test_change_num_connections():
    env = initEnv('SEARCH_IO_THREADS 20')
    # Validate the default values
    env.expect(config_cmd(), 'GET', 'WORKERS').equal([['WORKERS', '0']])
    env.expect(config_cmd(), 'GET', 'CONN_PER_SHARD').equal([['CONN_PER_SHARD', '0']])

    # The logic of the number of connections is as follows:
    # - If `CONN_PER_SHARD` is not 0, the number of connections is `CONN_PER_SHARD`
    # - If `CONN_PER_SHARD` is 0, the number of connections is `WORKERS` + 1
    # - Each SEARCH_IO_THREAD has this number of connections: CEIL_DIV(connPerShard, coordinatorIOThreads)

    # Helper that will return the expected output structure.
    # In this test we don't care about the actual values, so we use the ANY matcher.
    # Example of the expected output (for 3 shards and 2 connections):
    # ['127.0.0.1:6379', ['Connected', 'Connected'],
    #  '127.0.0.1:6381', ['Connected', 'Connecting'],
    #  '127.0.0.1:6383', ['Connected', 'Connected']]
    num_io_threads = 20

    # This function implements the same logic as CEIL_DIV(connPerShard, coordinatorIOThreads)
    # from src/coord/config.c line 85: size_t conn_pool_size = CEIL_DIV(connPerShard, realConfig->coordinatorIOThreads);
    def compute_total_number_of_connections(num_connections):
        import math
        return num_io_threads * max(1, math.ceil(num_connections // num_io_threads))

    def expected(conns):
        return [
            ANY,          # The shard id (host:port)
            [ANY] * conns # The connections states
        ] * env.shardsCount

    # By default, the number of connections is 1 (WORKERS=0, so connPerShard=0+1=1, conn_pool_size=ceil(1/20)=1)
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(1)))

    # Increase the number of worker threads to 6
    env.expect(config_cmd(), 'SET', 'WORKERS', '6').ok()
    # The number of connections should be ceil(7/20) = 1
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(7)))

    # Set the number of connections to 4
    env.expect(config_cmd(), 'SET', 'CONN_PER_SHARD', '4').ok()
    # The number of connections should be ceil(4/20) = 1
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(4)))

    # Decrease the number of worker threads to 5
    env.expect(config_cmd(), 'SET', 'WORKERS', '5').ok()
    # The number of connections should remain ceil(4/20) = 1 (CONN_PER_SHARD takes precedence)
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(4)))

    # Set the number of connections to 0
    env.expect(config_cmd(), 'SET', 'CONN_PER_SHARD', '0').ok()
    # The number of connections should be ceil(6/20) = 1 (5 worker threads + 1)
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(6)))

    # Set back the number of worker threads to 0
    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()
    # The number of connections should be ceil(1/20) = 1 again
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(1)))

    # Set back Connection per shard to 40
    env.expect(config_cmd(), 'SET', 'CONN_PER_SHARD', '40').ok()
    # The number of connections should be ceil(40/20) = 2
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(40)))

    # Set Connection per shard to 100
    env.expect(config_cmd(), 'SET', 'CONN_PER_SHARD', '100').ok()
    # The number of connections should be ceil(100/20) = 5
    env.expect(debug_cmd(), 'SHARD_CONNECTION_STATES').equal(expected(compute_total_number_of_connections(100)))

def check_threads(env, expected_num_threads_alive, expected_n_threads):
    env.assertEqual(getWorkersThpoolStats(env)['numThreadsAlive'], expected_num_threads_alive, depth=1, message='numThreadsAlive should match num_threads_alive')
    env.assertEqual(getWorkersThpoolNumThreads(env), expected_n_threads, depth=1, message='n_threads should match WORKERS')

def test_change_workers_number():
    def send_query(environment):
      environment.expect('ft.search', 'idx', '*').equal([0])

    # On start up the threadpool is not initialized. We can change the value of requested threads
    # without actually creating the threads.
    # No maintenance workers, so that WORKERS 0 empties the pool.
    env = initEnv(moduleArgs='WORKERS 1', redisConfigFile=min_maintenance_workers_conf(0))
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'text').ok()
    check_threads(env, expected_num_threads_alive=0, expected_n_threads=1)

    # Before starting the test, set the number of connections per shard to 2 to avoid flakiness
    # due to connections being rapidly opened/closed when changing the number of workers.
    env.expect(config_cmd(), 'SET', 'CONN_PER_SHARD', '2').ok()

    # Increase number of threads
    env.expect(config_cmd(), 'SET', 'WORKERS', '2').ok()
    # After the first increase, since no queries arrived yet
    check_threads(env, expected_num_threads_alive=0, expected_n_threads=2)
    # Decrease number of threads
    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()
    check_threads(env, expected_num_threads_alive=0, expected_n_threads=1)
    # If I send many queries, we know one of the threads will take the ADMIN job and terminate
    num_query_threads = 100
    query_threads = []

    for i in range(num_query_threads):
        t = threading.Thread(target=send_query, name=f'QueryThread-{i}', args=(env,))
        t.start()
        query_threads.append(t)

    for t in query_threads:
        t.join()

    check_threads(env, expected_num_threads_alive=1, expected_n_threads=1)
    # Set it to 0
    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()
    with TimeLimit(10):
        while (getWorkersThpoolStats(env)['numThreadsAlive'] != 0 or getWorkersThpoolNumThreads(env) != 0):
            time.sleep(0.1)

    check_threads(env, expected_num_threads_alive=0, expected_n_threads=0)

    env.expect('ft.search', 'idx', '*').equal([0])
    check_threads(env, expected_num_threads_alive=0, expected_n_threads=0)
    env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'], num_query_threads)

    # Enable threadpool
    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()
    # Since additioning workers after initialization is not lazy anymore, this would indeed create the thread
    check_threads(env, expected_num_threads_alive=0, expected_n_threads=1)
    env.expect('ft.search', 'idx', '*').equal([0])
    # Keep initialized
    check_threads(env, expected_num_threads_alive=1, expected_n_threads=1)
    # wait for the job to finish
    env.expect(debug_cmd(), 'WORKERS', 'DRAIN').ok()

    # Query should be executed by the threadpool
    env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'], num_query_threads + 1)

    # Add threads to a running pool
    env.expect(config_cmd(), 'SET', 'WORKERS', '2').ok()
    check_threads(env,expected_num_threads_alive=2, expected_n_threads=2)
    # Remove threads from a running pool
    env.expect(config_cmd(), 'SET', 'WORKERS', '1').ok()
    with TimeLimit(10):
        while (getWorkersThpoolStats(env)['numThreadsAlive'] != 1 or getWorkersThpoolNumThreads(env) != 1):
            time.sleep(0.1)
    check_threads(env, expected_num_threads_alive=1, expected_n_threads=1)

    # Terminate all threads
    env.expect(config_cmd(), 'SET', 'WORKERS', '0').ok()
    with TimeLimit(10):
        while (getWorkersThpoolNumThreads(env) != 0):
            time.sleep(0.1)
    env.assertEqual(getWorkersThpoolNumThreads(env), 0)

    # Query should not be executed by the threadpool
    env.expect('ft.search', 'idx', '*').equal([0])
    env.assertEqual(getWorkersThpoolStats(env)['totalJobsDone'], num_query_threads + 1)

def test_workers_reduction_sequence():
    """
    Test gradual reduction of workers to see if the issue is specific to large deltas.
    This test reduces workers gradually: 8 -> 4 -> 2 -> 1 -> 0
    """
    env = Env(moduleArgs='WORKERS 8', enableDebugCommand=True)

    # Create simple index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT').ok()

    # Add some documents
    conn = getConnectionByEnv(env)
    for i in range(100):
        conn.execute_command('HSET', f'doc{i}', 'text', f'document {i} with searchable content')

    waitForIndex(env, 'idx')

    # Test gradual reduction
    worker_sequence = [8, 4, 2, 1, 0]
    result = env.cmd('FT.SEARCH', 'idx', 'searchable', 'LIMIT', '0', '5')
    # I can check the thread pool state after the thpool is initialized by the first query
    check_threads(env, 8, 8)

    for workers in worker_sequence:
        env.debugPrint(f"Testing with WORKERS={workers}", force=True)

        if workers < 8:  # Skip first iteration (already at 8)
            env.expect(config_cmd(), 'SET', 'WORKERS', str(workers)).ok()

        # Verify config
        current = env.cmd(config_cmd(), 'GET', 'WORKERS')
        env.assertEqual(current, [['WORKERS', str(workers)]])

        # Verify responsiveness
        ping_result = env.cmd('PING')
        env.assertTrue(ping_result in ['PONG', True])

        # Run a query
        result = env.cmd('FT.SEARCH', 'idx', 'searchable', 'LIMIT', '0', '5')
        env.assertTrue(result[0] > 0, message="Search should work with WORKERS={}".format(workers))
        # Small delay between changes
        time.sleep(0.5)

    time.sleep(5)
    # WORKERS 0 keeps the maintenance worker.
    check_threads(env, 1, 1)


def test_workers_zero_to_nonzero():
    """
    Test that increasing workers from 0 to a higher value also works correctly.
    This tests the reverse direction to ensure the connection pool expansion works.
    """
    # Start with WORKERS=0; the pool holds only the (lazily started) maintenance worker.
    env = Env(moduleArgs='WORKERS 0', enableDebugCommand=True)

    check_threads(env, 0, 1)
    # Create index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT').ok()

    # Add documents
    conn = getConnectionByEnv(env)
    for i in range(100):
        conn.execute_command('HSET', f'doc{i}', 'text', f'document {i}')

    waitForIndex(env, 'idx')

    # Verify initial state
    env.assertEqual(env.cmd(config_cmd(), 'GET', 'WORKERS'), [['WORKERS', '0']])

    # Query should work with WORKERS=0 (on main thread)
    result = env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', '0', '5')
    env.assertTrue(result[0] > 0)

    # Increase workers to 8
    env.expect(config_cmd(), 'SET', 'WORKERS', '8').ok()
    env.assertEqual(env.cmd(config_cmd(), 'GET', 'WORKERS'), [['WORKERS', '8']])
    # Lazy initialization of threads
    check_threads(env, 0, 8)
    result = env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', '0', '5')
    check_threads(env, 8, 8)

    # Verify still responsive
    ping_result = env.cmd('PING')
    env.assertTrue(ping_result in ['PONG', True])

    # Query should still work
    result = env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', '0', '5')
    env.assertTrue(result[0] > 0)

def test_workers_increase_from_nonzero():
    """
    Test that increasing workers from 0 to a higher value also works correctly.
    This tests the reverse direction to ensure the connection pool expansion works.
    """
    # Start with WORKERS=0
    env = Env(moduleArgs='WORKERS 2', enableDebugCommand=True)

    # Create index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT').ok()

    # Add documents
    conn = getConnectionByEnv(env)
    for i in range(100):
        conn.execute_command('HSET', f'doc{i}', 'text', f'document {i}')

    waitForIndex(env, 'idx')

    # Verify initial state
    env.assertEqual(env.cmd(config_cmd(), 'GET', 'WORKERS'), [['WORKERS', '2']])

    # Query should work with WORKERS=0 (on main thread)
    result = env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', '0', '5')
    env.assertTrue(result[0] > 0)
    # I can check the thread pool state after the thpool is initialized by the first query
    check_threads(env, 2, 2)

    # Increase workers to 8
    env.expect(config_cmd(), 'SET', 'WORKERS', '8').ok()
    env.assertEqual(env.cmd(config_cmd(), 'GET', 'WORKERS'), [['WORKERS', '8']])
    check_threads(env, 8, 8)

    # Verify still responsive
    ping_result = env.cmd('PING')
    env.assertTrue(ping_result in ['PONG', True])

    # Query should still work
    result = env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', '0', '5')
    env.assertTrue(result[0] > 0)

def testNameLoader(env: Env):
    def get_RP_name(profile_res):
        shard0 = to_dict(profile_res[1])['Shards'][0]
        last_rp = to_dict(shard0)['Result processors profile'][-1]
        return to_dict(last_rp)['Type']

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'sortable', 'TEXT', 'SORTABLE', 'UNF', 'not-sortable', 'TEXT').ok()
    with env.getClusterConnectionIfNeeded() as con:
        for i in range(10):
            con.execute_command('HSET', f'doc:{i}', 'sortable', f'S{i}', 'not-sortable', f'NS{i}')

    normal_search = env.cmd('FT.SEARCH', 'idx', '*', 'SORTBY', 'sortable', 'RETURN', 1, '__key')
    normal_aggregate = env.cmd('FT.AGGREGATE', 'idx', '*', 'SORTBY', '1', '@sortable', 'LOAD', 3, '@__key', 'AS', 'doc_id')

    # enable unstable features so we have the special loader
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'ENABLE_UNSTABLE_FEATURES', 'true')

    # Run the search and aggregate commands again, expecting the same results
    env.expect('FT.SEARCH', 'idx', '*', 'SORTBY', 'sortable', 'RETURN', 1, '__key').equal(normal_search)
    env.expect('FT.AGGREGATE', 'idx', '*', 'SORTBY', '1', '@sortable', 'LOAD', 3, '@__key', 'AS', 'doc_id').equal(normal_aggregate)

    # Check that the right loader is used
    res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'RETURN', 1, '__key')
    env.assertEqual(get_RP_name(res), 'Key Name Loader')
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 3, '@__key', 'AS', 'doc_id')
    env.assertEqual(get_RP_name(res), 'Key Name Loader')

    # Check that the right loader is used in the aggregate command when loading multiple fields
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@sortable', '@__key')
    env.assertEqual(get_RP_name(res), 'Key Name Loader', message="Expected to be optimized when loading only sortables and __key")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@__key', '@sortable')
    env.assertEqual(get_RP_name(res), 'Key Name Loader', message="Expected to be optimized when loading only sortables and __key")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@not-sortable', '@__key')
    env.assertEqual(get_RP_name(res), 'Loader', message="Expected not to be optimized")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@__key', '@not-sortable')
    env.assertEqual(get_RP_name(res), 'Loader', message="Expected not to be optimized")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 1, '@not-sortable')
    env.assertEqual(get_RP_name(res), 'Loader', message="Expected not to be optimized")

    env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@__key', 'SORTBY', '1', '@__key').equal(
        [10] + [['__key', f'doc:{i}'] for i in range(10)])
    env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', 3, '@__key', 'AS', 'key',
                                           'GROUPBY', '1', '@key', 'REDUCE', 'COUNT', '0', 'AS', 'count',
                                           'SORTBY', '1', '@key').equal(
        [10] + [['key', f'doc:{i}', 'count', '1'] for i in range(10)])

    # Check that the right loader is used in the aggregate command when loading multiple fields with BG query
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'WORKERS', '1')
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@sortable', '@__key')
    env.assertEqual(get_RP_name(res), 'Key Name Loader', message="Expected to be optimized when loading only sortables and __key")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@__key', '@sortable')
    env.assertEqual(get_RP_name(res), 'Key Name Loader', message="Expected to be optimized when loading only sortables and __key")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@not-sortable', '@__key')
    env.assertEqual(get_RP_name(res), 'Threadsafe-Loader', message="Expected not to be optimized")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 2, '@__key', '@not-sortable')
    env.assertEqual(get_RP_name(res), 'Threadsafe-Loader', message="Expected not to be optimized")
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'LOAD', 1, '@not-sortable')
    env.assertEqual(get_RP_name(res), 'Threadsafe-Loader', message="Expected not to be optimized")

def _test_ft_search_with_io_threads(io_threads):
    """Helper function to test queries with specific IO thread count"""
    # Create environment with specific IO thread count
    env = initEnv(moduleArgs=f'SEARCH_IO_THREADS {io_threads}')

    # Create index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC', 'SORTABLE').ok()

    # Add test documents
    conn = getConnectionByEnv(env)
    doc_count = 100
    for i in range(doc_count):
        conn.execute_command('HSET', f'doc:{i}',
                            'txt', f'hello world document {i}',
                            'num', i)

    # Run different query types and verify results

    # 1. Simple search
    res = env.cmd('FT.SEARCH', 'idx', 'hello', 'NOCONTENT')
    env.assertEqual(res[0], doc_count, message=f"Simple search with {io_threads} IO threads")

    # 2. Numeric range query
    res = env.cmd('FT.SEARCH', 'idx', '@num:[10 50]', 'NOCONTENT')
    env.assertEqual(res[0], 41, message=f"Numeric range query with {io_threads} IO threads")

    # 3. Combined query with sorting
    res = env.cmd('FT.SEARCH', 'idx', 'world @num:[20 40]', 'SORTBY', 'num', 'DESC', 'NOCONTENT')
    env.assertEqual(res[0], 21, message=f"Combined query with {io_threads} IO threads")
    # Check sort order (first result should be doc:40)
    env.assertEqual(res[1], 'doc:40', message=f"Sort order with {io_threads} IO threads")

    # 4. Aggregate query
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'GROUPBY', '1', '@num',
                 'REDUCE', 'count', '0', 'AS', 'count',
                 'FILTER', '@count > 0')
    env.assertEqual(len(res), doc_count + 1, message=f"Aggregate query with {io_threads} IO threads")

    # Clean up for next iteration
    env.cmd('FLUSHALL')
    env.flush()
    env.stop()


@skip(cluster=False)
def test_ft_search_with_coord_1_io_thread():
    _test_ft_search_with_io_threads(1)

@skip(cluster=False)
def test_ft_search_with_coord_5_io_threads():
    _test_ft_search_with_io_threads(5)

@skip(cluster=False)
def test_ft_search_with_coord_10_io_threads():
    _test_ft_search_with_io_threads(10)


def _test_ft_aggregate_with_io_threads(io_threads):
    """Helper function to test aggregate queries with specific IO thread count"""
    # Create environment with specific IO thread count
    env = initEnv(moduleArgs=f'SEARCH_IO_THREADS {io_threads}')

    # Create index
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC', 'SORTABLE', 'tag', 'TAG').ok()

    # Add test documents
    conn = getConnectionByEnv(env)
    doc_count = 100
    for i in range(doc_count):
        tag_value = f"tag{i % 10}" # Create 10 different tag values
        conn.execute_command('HSET', f'doc:{i}',
                            'txt', f'hello world document {i}',
                            'num', i,
                            'tag', tag_value)

    # Run different aggregate queries and verify results

    # 1. Simple aggregate
    res = env.cmd('FT.AGGREGATE', 'idx', '*')
    # Check exact structure - 100 empty arrays after the counter
    env.assertEqual(len(res), 101, message=f"Simple aggregate with {io_threads} IO threads")
    env.assertEqual(res[1:], [[] for _ in range(100)], message=f"Simple aggregate structure with {io_threads} IO threads")

    # 2. Aggregate with LOAD
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@num', 'LIMIT', 0, 10)
    # Check exact number of results and structure
    env.assertEqual(len(res), 11, message=f"Aggregate with LOAD with {io_threads} IO threads")
    # Verify each result has the correct format ['num', value]
    for i in range(1, len(res)):
        env.assertEqual(len(res[i]), 2, message=f"Result format with {io_threads} IO threads")
        env.assertEqual(res[i][0], 'num', message=f"Field name with {io_threads} IO threads")

    # 3. Aggregate with GROUPBY
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'GROUPBY', 1, '@tag',
                 'REDUCE', 'COUNT', 0, 'AS', 'count')
    # Check exact number of groups and their structure
    env.assertEqual(len(res), 11, message=f"Aggregate with GROUPBY with {io_threads} IO threads")
    for i in range(1, len(res)):
        env.assertEqual(len(res[i]), 4, message=f"Group format with {io_threads} IO threads")
        env.assertEqual(res[i][0], 'tag', message=f"Group field name with {io_threads} IO threads")
        env.assertEqual(res[i][2], 'count', message=f"Count field name with {io_threads} IO threads")
        env.assertEqual(res[i][3], '10', message=f"Group count with {io_threads} IO threads")

    # 4. Aggregate with SORTBY
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'SORTBY', 2, '@num', 'DESC',
                 'LIMIT', 0, 5)
    # Check exact number of results and descending order
    env.assertEqual(len(res), 6, message=f"Aggregate with SORTBY with {io_threads} IO threads")
    # Verify descending order of results
    expected_values = ['99', '98', '97', '96', '95']
    for i in range(5):
        env.assertEqual(res[i+1][1], expected_values[i],
                       message=f"Sort order at position {i} with {io_threads} IO threads")

    # 5. Aggregate with APPLY
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'LOAD', 1, '@num',
                 'APPLY', '@num * 2', 'AS', 'doubled',
                 'LIMIT', 0, 5)
    # Check exact structure and calculated values
    env.assertEqual(len(res), 6, message=f"Aggregate with APPLY with {io_threads} IO threads")
    for i in range(1, len(res)):
        env.assertEqual(len(res[i]), 4, message=f"Result format with {io_threads} IO threads")
        env.assertEqual(res[i][0], 'num', message=f"First field name with {io_threads} IO threads")
        env.assertEqual(res[i][2], 'doubled', message=f"Second field name with {io_threads} IO threads")
        # Verify doubled value is correct
        num_val = int(res[i][1])
        doubled_val = int(res[i][3])
        env.assertEqual(doubled_val, num_val * 2,
                       message=f"APPLY calculation for {num_val} with {io_threads} IO threads")

    # 6. Aggregate with FILTER
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'LOAD', 1, '@num',
                 'FILTER', '@num > 90')
    # Check exact number of results (9 documents with num > 90)
    env.assertEqual(len(res), 10, message=f"Aggregate with FILTER with {io_threads} IO threads")
    # Verify all values are > 90
    for i in range(1, len(res)):
        env.assertGreater(int(res[i][1]), 90,
                         message=f"Filter condition with {io_threads} IO threads")

    # 7. Complex aggregate with multiple operations
    res = env.cmd('FT.AGGREGATE', 'idx', '*',
                 'GROUPBY', 1, '@tag',
                 'REDUCE', 'AVG', 1, '@num', 'AS', 'avg_num',
                 'REDUCE', 'COUNT', 0, 'AS', 'count',
                 'SORTBY', 2, '@avg_num', 'DESC')
    # Check exact number of groups and descending order of avg_num
    env.assertEqual(len(res), 11, message=f"Complex aggregate with {io_threads} IO threads")
    # Verify descending order of avg_num
    for i in range(1, len(res)-1):
        current_avg = float(res[i][5])  # Fixed: value is at index 5, not 4
        next_avg = float(res[i+1][5])   # Fixed: value is at index 5, not 4
        env.assertGreaterEqual(current_avg, next_avg,
                              message=f"Sort order of avg_num with {io_threads} IO threads")

    # Clean up for next iteration
    env.cmd('FLUSHALL')
    env.flush()
    env.stop()

@skip(cluster=False)
def test_ft_aggregate_with_coord_1_io_thread():
    _test_ft_aggregate_with_io_threads(1)

@skip(cluster=False)
def test_ft_aggregate_with_coord_5_io_threads():
    _test_ft_aggregate_with_io_threads(5)

@skip(cluster=False)
def test_ft_aggregate_with_coord_10_io_threads():
    _test_ft_aggregate_with_io_threads(10)

@skip(cluster=False)
def test_ft_aggregate_with_coord_20_io_threads():
    _test_ft_aggregate_with_io_threads(20)


@skip(cluster=True)
def test_groupby_bounds_safe_loader_buffer():
    """A blocking GROUPBY must not buffer every document before its first load."""
    env = initEnv(moduleArgs='WORKERS 1 TIMEOUT 0')
    if not isEnableAssertEnabled(env):
        env.skip()
        return
    env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE',
               'name', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    num_docs = 4097
    with conn.pipeline(transaction=False) as pipe:
        for i in range(num_docs):
            pipe.hset(f'doc:{i}', mapping={'n': i, 'name': f'name{i}'})
        pipe.execute()

    def refcount(key):
        return to_dict(env.cmd(debug_cmd(), 'DOCINFO', 'idx', key, 'REVEAL'))['refcount']

    first_before = refcount('doc:0')
    last_before = refcount(f'doc:{num_docs - 1}')
    sync_point = 'BeforeSafeLoaderGILLock'
    env.cmd(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point)
    out = []

    def query():
        try:
            out.append(env.getConnection().execute_command(
                'FT.AGGREGATE', 'idx', '*', 'LOAD', '1', '@name', 'GROUPBY', '0',
                'REDUCE', 'COUNT', '0', 'AS', 'count',
                'REDUCE', 'FIRST_VALUE', '4', '@name', 'BY', '@n', 'DESC', 'AS', 'top'))
        except Exception as error:
            out.append(error)

    reader = threading.Thread(target=query, daemon=True)
    reader.start()
    try:
        wait_for_condition(
            lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
            f'Timeout waiting for {sync_point}')
        # Buffered metadata is retained; a document beyond the first batch is not.
        first_during = refcount('doc:0')
        last_during = refcount(f'doc:{num_docs - 1}')
        env.assertGreater(first_during, first_before, message=first_during)
        env.assertEqual(last_during, last_before, message=last_during)
    finally:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point)
        reader.join(timeout=10)
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')

    env.assertFalse(reader.is_alive(), message='GROUPBY did not finish after signal')
    env.assertEqual(out, [[1, ['count', str(num_docs), 'top', f'name{num_docs - 1}']]])


def _check_safe_loader_batch_pipelines(env, on_json=False):
    """Exercise late winners, offsets, filters and cursor refills across several loader batches."""
    num_docs = 4097
    schema = (['ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC',
               '$.label', 'AS', 'label', 'TEXT'] if on_json else
              ['SCHEMA', 'n', 'NUMERIC', 'label', 'TEXT'])
    env.expect('FT.CREATE', 'idx', *schema).ok()
    conn = getConnectionByEnv(env)
    with conn.pipeline(transaction=False) as pipe:
        for i in range(num_docs):
            key = f'{{batch}}:{i}'
            if on_json:
                pipe.execute_command('JSON.SET', key, '$', json.dumps({'n': i, 'label': f'name{i}'}))
            else:
                pipe.hset(key, mapping={'n': i, 'label': f'name{i}'})
        pipe.execute()

    def rows(reply):
        values = ([row['extra_attributes'] for row in reply['results']] if env.protocol == 3 else
                  [to_dict(row) for row in reply[1:]])
        return [{key: value if key == 'label' else float(value) for key, value in row.items()}
                for row in values]

    base = ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n']
    cases = [
        (['LIMIT', 500, 2500], [{'n': i} for i in range(500, 3000)]),
        (['SORTBY', 2, '@n', 'DESC', 'MAX', 3, 'LIMIT', 0, 3],
         [{'n': i} for i in range(num_docs - 1, num_docs - 4, -1)]),
        (['SORTBY', 2, '@n', 'ASC', 'MAX', num_docs, 'LIMIT', 2047, 3],
         [{'n': i} for i in range(2047, 2050)]),
        (['FILTER', '@n >= 3072', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, 3],
         [{'n': i} for i in range(3072, 3075)]),
        (['FILTER', '@n >= 2048', 'LOAD', 1, '@label', 'SORTBY', 2, '@n', 'DESC',
          'LIMIT', 0, 3],
         [{'n': i, 'label': f'name{i}'} for i in range(num_docs - 1, num_docs - 4, -1)]),
        (['GROUPBY', 0, 'REDUCE', 'COUNT', 0, 'AS', 'count',
          'REDUCE', 'SUM', 1, '@n', 'AS', 'sum'],
         [{'count': num_docs, 'sum': sum(range(num_docs))}]),
        (['SORTBY', 2, '@n', 'DESC', 'MAX', num_docs, 'GROUPBY', 0,
          'REDUCE', 'FIRST_VALUE', 1, '@n', 'AS', 'first'], [{'first': num_docs - 1}]),
        (['GROUPBY', 1, '@n', 'REDUCE', 'COUNT', 0, 'AS', 'count',
          'SORTBY', 2, '@n', 'DESC', 'LIMIT', 0, 3],
         [{'n': i, 'count': 1} for i in range(num_docs - 1, num_docs - 4, -1)]),
    ]
    try:
        for workers in (0, 1):
            set_workers(env, workers)
            for suffix, expected in cases:
                reply = env.cmd(*base, *suffix)
                env.assertEqual(rows(reply), expected, message=(workers, suffix, reply))

            reply = env.cmd(*base[:3], 'WITHCOUNT', *base[3:], 'LIMIT', 2047, 3)
            total = reply['total_results'] if env.protocol == 3 else reply[0]
            env.assertEqual(total, num_docs)
            env.assertEqual(rows(reply), [{'n': i} for i in range(2047, 2050)])

            reply, cursor = env.cmd(*base, 'WITHCURSOR', 'COUNT', 1500)
            all_rows = rows(reply)
            while cursor:
                reply, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor, 'COUNT', 1500)
                all_rows.extend(rows(reply))
            env.assertEqual(all_rows, [{'n': i} for i in range(num_docs)])

            reply = env.cmd('FT.SEARCH', 'idx', '*', 'SORTBY', 'n', 'DESC',
                            'RETURN', 1, 'n', 'LIMIT', 0, 3, 'DIALECT', 2)
            if env.protocol == 3:
                env.assertEqual(reply['total_results'], num_docs)
                actual = [row['id'] for row in reply['results']]
            else:
                env.assertEqual(reply[0], num_docs)
                actual = reply[1::2]
            env.assertEqual(actual, [f'{{batch}}:{i}' for i in range(num_docs - 1, num_docs - 4, -1)])
    finally:
        set_workers(env, 0)


@env_spec(protocol=2, moduleArgs='WORKERS 1 TIMEOUT 0')
def test_safe_loader_batch_pipelines_resp2(env):
    _check_safe_loader_batch_pipelines(env)


@env_spec(protocol=3, moduleArgs='WORKERS 1 TIMEOUT 0')
def test_safe_loader_batch_pipelines_resp3(env):
    _check_safe_loader_batch_pipelines(env)


@skip(no_json=True)
@env_spec(protocol=3, moduleArgs='WORKERS 1 TIMEOUT 0')
def test_safe_loader_batch_pipelines_json(env):
    _check_safe_loader_batch_pipelines(env, on_json=True)


def _run_query_with_reindex_during_load(env, query_args):
    # When result loading runs on a worker thread (WORKERS>0), the safe loader buffers
    # the matched rows, releases the spec read lock, and then takes the GIL to load
    # their fields. If a matched document is re-indexed on the main thread inside that
    # window, its buffered metadata is popped (marked deleted, a new docId assigned).
    # The loader must DROP that row rather than emit a nil field-array (RESP2 $-1,
    # decoded to None by redis-py), and must remove it from total_results so the
    # advertised count matches the rows actually returned. This shared harness is used
    # by every result-returning command, since they all drain through the same safe
    # loader and the same BeforeSafeLoaderGILLock sync point.
    #
    # Reproduced deterministically: pin the worker after it has buffered the rows and
    # released the read lock, re-index a matched doc on the main thread, then release
    # the worker. Returns the query reply, or None if sync points are unavailable
    # (compiled only with ENABLE_ASSERT) so the caller can skip.
    try:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
    except Exception:
        return None
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', '1', 'doc:',
               'SCHEMA', 'n', 'NUMERIC', 'title', 'TEXT', 'SORTABLE').ok()
    # No query timeout, so the worker blocks on the sync point rather than the clock.
    env.expect('FT.CONFIG', 'SET', 'TIMEOUT', '0').ok()
    conn.execute_command('HSET', 'doc:1', 'n', '1', 'title', 'one')
    conn.execute_command('HSET', 'doc:2', 'n', '2', 'title', 'two')
    waitForIndex(env, 'idx')

    sync_point = 'BeforeSafeLoaderGILLock'
    env.cmd(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point)

    out = []
    def run_query(c, sink):
        try:
            sink.append(c.execute_command(*query_args))
        except Exception as e:
            sink.append(e)

    query_conn = env.getConnection()
    t = threading.Thread(target=run_query, args=(query_conn, out), daemon=True)
    t.start()

    # The worker has buffered both rows and released the read lock; it is now pinned
    # just before taking the GIL.
    wait_for_condition(
        lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
        f'Timeout waiting for {sync_point}')

    # Re-index a matched doc on the main thread while the worker is pinned: this pops
    # its buffered metadata, marking it deleted and assigning a new docId.
    conn.execute_command('HSET', 'doc:1', 'n', '1', 'title', 'one-reindexed')

    env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point)
    t.join(timeout=10)
    env.assertFalse(t.is_alive(), message='query thread still blocked after signal')

    res = out[0]
    env.assertFalse(isinstance(res, Exception), message=f'query raised: {res}')
    return res


@skip(cluster=True)
def test_search_drops_doc_reindexed_during_load(env):
    env = initEnv(moduleArgs='WORKERS 1')
    res = _run_query_with_reindex_during_load(env, ['FT.SEARCH', 'idx', '*', 'LIMIT', '0', '10'])
    if res is None:
        env.skip()
        return
    total, flat = res[0], res[1:]
    pairs = list(zip(flat[0::2], flat[1::2]))
    # No matched document may come back with a nil field-array.
    env.assertEqual([key for key, fields in pairs if fields is None], [],
                    message=f'nil field-array in reply: {pairs}')
    # The re-indexed doc is dropped (only the untouched doc:2 remains), and
    # total_results matches the rows actually returned.
    env.assertEqual([key for key, _ in pairs], ['doc:2'],
                    message=f'expected only doc:2, got {[k for k, _ in pairs]}')
    env.assertEqual(total, len(pairs),
                    message=f'total_results {total} != returned rows {len(pairs)}')


@skip(cluster=True)
def test_aggregate_drops_doc_reindexed_during_load(env):
    # FT.AGGREGATE drains through the same safe loader as FT.SEARCH, but reports its
    # count from a different site (aggregate_exec.c). With WITHCOUNT the count must
    # exclude the dropped row (totalResults - skippedResults) and match the rows
    # actually returned, with no nil/empty placeholder row for the dropped doc.
    env = initEnv(moduleArgs='WORKERS 1')
    res = _run_query_with_reindex_during_load(
        env, ['FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', '1', '@n'])
    if res is None:
        env.skip()
        return
    total, rows = res[0], res[1:]
    # No dropped doc may leave behind a nil row.
    env.assertEqual([r for r in rows if r is None], [],
                    message=f'nil row in reply: {rows}')
    # Only the untouched doc:2 survived (loaded n=2), and the WITHCOUNT total matches
    # the rows actually returned.
    env.assertEqual(sorted(rows), [['n', '2']],
                    message=f'expected only doc:2 row, got {rows}')
    env.assertEqual(total, len(rows),
                    message=f'WITHCOUNT total {total} != returned rows {len(rows)}')


@skip(cluster=True)
def test_aggregate_groupby_drops_doc_reindexed_during_load(env):
    # A GROUPBY reducer overwrites totalResults with the group count
    # (Grouper_rpAccum, group_by.c). The safe loader sits upstream of it
    # (LOAD then GROUPBY), so a row dropped mid-load increments skippedResults
    # before the grouper redefines totalResults. The reported count must be the
    # group count itself, NOT group_count - skippedResults — otherwise dropping
    # the only doc that would have been counted yields total_results=0 with a
    # group row still present. doc:1 is re-indexed mid-load and dropped, leaving
    # one group (doc:2, n=2).
    env = initEnv(moduleArgs='WORKERS 1')
    res = _run_query_with_reindex_during_load(
        env, ['FT.AGGREGATE', 'idx', '*', 'LOAD', '1', '@n', 'GROUPBY', '1', '@n'])
    if res is None:
        env.skip()
        return
    total, rows = res[0], res[1:]
    env.assertEqual([r for r in rows if r is None], [],
                    message=f'nil row in reply: {rows}')
    # One surviving group (n=2); the count must match the groups returned, not be
    # reduced by the dropped upstream row.
    env.assertEqual(total, len(rows),
                    message=f'group count {total} != returned groups {len(rows)}: {res}')
    env.assertEqual(total, 1,
                    message=f'expected exactly one surviving group, got {res}')


def _update_metadata_with_paused_reader(env, conn, query, command, sync_point):
    """Apply a metadata update while a query is paused, assert reindexing, and return its reply."""
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
    env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point).ok()
    out = []
    query_conn = env.getConnection()

    def run_query():
        try:
            out.append(query_conn.execute_command(*query))
        except Exception as error:
            out.append(error)

    reader = threading.Thread(target=run_query, daemon=True)
    reader.start()
    try:
        wait_for_condition(
            lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
            f'Timeout waiting for {sync_point}', timeout=10)
        conn.execute_command(*command)
        current = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
        env.assertGreater(current, first, message=(command, first, current))
    finally:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point)
        reader.join(timeout=10)
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')

    env.assertFalse(reader.is_alive(), message='retained-reader query did not finish after signal')
    env.assertEqual(len(out), 1, message=out)
    env.assertFalse(isinstance(out[0], Exception), message=out)
    return out[0]


@skip(cluster=True)
def test_metadata_updates_reindex_with_retained_reader():
    """Score and payload updates reindex while a query retains the document metadata."""
    env = initEnv(moduleArgs='WORKERS 1 TIMEOUT 0 ON_TIMEOUT RETURN')
    try:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
    except Exception:
        env.skip()  # Sync points require an ENABLE_ASSERT build.
        return
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE', '0.25', 'SCORE_FIELD', 'score',
               'PAYLOAD_FIELD', 'payload', 'SCHEMA', 'title', 'TEXT').ok()
    conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'payload', 'original')
    query = ['FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'title']
    sync_point = 'BeforeSafeLoaderGILLock'
    updates = [
        (('HSET', 'doc:1', 'score', '0.5'), '0.5', 'original'),
        (('HSET', 'doc:1', 'payload', 'replacement'), '0.5', 'replacement'),
        (('HSET', 'doc:1', 'score', '0.75', 'payload', 'combined'), '0.75', 'combined'),
    ]

    for command, score, payload in updates:
        result = _update_metadata_with_paused_reader(env, conn, query, command, sync_point)
        env.assertEqual(result, [0])
        env.expect('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
                   'WITHPAYLOADS', 'NOCONTENT').equal([1, 'doc:1', score, payload])


@skip(cluster=True)
def test_retained_reader_serializes_old_payload_during_metadata_update():
    """A buffered reply keeps its old payload while payload metadata is fully reindexed."""
    env = initEnv(moduleArgs='WORKERS 1 TIMEOUT 0 ON_TIMEOUT RETURN')
    try:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
    except Exception:
        env.skip()  # Sync points require an ENABLE_ASSERT build.
        return
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE', '0.25', 'SCORE_FIELD', 'score',
               'PAYLOAD_FIELD', 'payload', 'SCHEMA', 'title', 'TEXT').ok()
    old_score = '0.25'
    old_payload = 'original payload ' * 32
    conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'payload', old_payload)
    query = ['FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
             'WITHPAYLOADS', 'RETURN', '1', 'title']
    sync_point = 'BeforeSafeLoaderExitGIL'
    updates = [
        (('HSET', 'doc:1', 'payload', 'replacement payload ' * 64),
         old_score, 'replacement payload ' * 64),
        (('HSET', 'doc:1', 'score', '0.5', 'payload', 'combined payload ' * 48),
         '0.5', 'combined payload ' * 48),
    ]

    for command, new_score, new_payload in updates:
        result = _update_metadata_with_paused_reader(env, conn, query, command, sync_point)
        env.assertEqual(result, [1, 'doc:1', old_score, old_payload, ['title', 'hello']])
        env.expect(*query).equal([1, 'doc:1', new_score, new_payload, ['title', 'hello']])
        old_score, old_payload = new_score, new_payload
