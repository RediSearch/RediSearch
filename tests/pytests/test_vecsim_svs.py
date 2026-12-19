# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
import distro
from includes import *
import json
import math
import threading
import random

from vecsim_utils import *
from common import (
    getConnectionByEnv,
    thread_gc_conf,
    thread_gc_settings,
    redis_config_file,
    set_thread_gc_config,
    skip,
    assertInfoField,
    index_info,
    index_errors,
    create_np_array_typed,
    to_dict,
    get_redis_memory_in_mb,
    config_cmd,
    runDebugQueryCommandPauseBeforeRPAfterN,
    getIsRPPaused,
    setPauseRPResume,
    forceInvokeGC,
    waitForIndex,
    SkipTest,
    call_and_store,
    getWorkersThpoolStats,
    wait_for_condition,
    skipIfNoEnableAssert,
    paused_workers,
    drain_workers,
    min_maintenance_workers_conf,
    verify_command_OK_on_all_shards,
)

VECSIM_SVS_DATA_TYPES = ['FLOAT32', 'FLOAT16']
SVS_COMPRESSION_TYPES = ['NO_COMPRESSION', 'LVQ8', 'LVQ4', 'LVQ4x4', 'LVQ4x8', 'LeanVec4x8', 'LeanVec8x8']

    # Simple platform-agnostic check for Intel CPU.
def is_intel_opt_supported():
    import platform
    def is_linux_and_intel_cpu():
        if platform.system() != 'Linux' or platform.machine() != 'x86_64':
            return False
        # Check CPU vendor in /proc/cpuinfo on Linux
        try:
            with open('/proc/cpuinfo', 'r') as f:
                cpuinfo = f.read().lower()
                if 'vendor_id' in cpuinfo and 'genuineintel' in cpuinfo:
                    return True
        except (IOError, FileNotFoundError):
            return False

    is_alpine = distro.name().lower() == 'alpine linux'

    return is_linux_and_intel_cpu() and not is_alpine

def is_intel_opt_enabled():
    return is_intel_opt_supported() and BUILD_INTEL_SVS_OPT

'''
This test reproduce the crash described in MOD-10771 and MOD-12011,
where SVS crashes during topk search if CONSTRUCTION_WINDOW_SIZE given in creation is small.
'''
def test_small_window_size():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)

    dim = 2
    # The threshold is per shard in cluster mode, so add a small margin for
    # non-compressed SVS to train on every shard.
    no_compression_training_th = int(DEFAULT_BLOCK_SIZE * 1.1 * env.shardsCount)
    compression_training_th = DEFAULT_BLOCK_SIZE * 10
    keep_count = 10
    field_name = 'v_SVS_VAMANA'
    for data_type in VECSIM_SVS_DATA_TYPES:
        query_vec = create_random_np_array_typed(dim, data_type)
        for compression in [[], ["COMPRESSION", "LVQ8"]]:
            num_vectors = compression_training_th if compression else no_compression_training_th
            params = ['TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2', "CONSTRUCTION_WINDOW_SIZE", 10, *compression]
            conn.execute_command('FT.CREATE', 'idx', 'SCHEMA', field_name, 'VECTOR', 'SVS-VAMANA', len(params), *params)

            # Add enough vector to trigger transfer to svs
            for i in range(num_vectors):
                vector = create_random_np_array_typed(dim, data_type)
                conn.execute_command('HSET', f'doc_{i}', field_name, vector.tobytes())

            # delete most
            for i in range(num_vectors - keep_count):
                conn.execute_command('DEL', f'doc_{i}')

            # run topk for remaining
            # Before fixing MOD-10771, search crashed
            env.expect('FT.SEARCH', 'idx', f'*=>[KNN {keep_count} @{field_name} $vec_param]',
                       'PARAMS', 2, 'vec_param', query_vec.tobytes(), 'RETURN', 1,
                       f'__{field_name}_score').noError()
            conn.execute_command('FLUSHALL')

'''
SEARCH_WINDOW_SIZE and SEARCH_BUFFER_CAPACITY are plain KNN query attributes, and SVS sizes its
search buffer from the pair, requiring the capacity to hold the whole window. The backend
enforces that by throwing, which would escape the module's C frames and take the server down,
so the pair has to be rejected while the query parameters are resolved.
'''
@skip(cluster=True)
def test_search_buffer_capacity_below_window_size():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    dim = 4
    # The SVS backend serves queries only once trained; an untrained one returns before it
    # builds the search buffer, so the invariant would never be reached.
    num_docs = int(DEFAULT_BLOCK_SIZE * 1.1)
    create_vector_index(env, dim, alg='SVS-VAMANA', additional_schema_args=['t', 'TEXT'])
    query_vec = populate_with_vectors(env, num_docs=num_docs, dim=dim)
    conn = getConnectionByEnv(env)
    p = conn.pipeline(transaction=False)
    for i in range(1, num_docs + 1):
        p.execute_command('HSET', f'doc{i}', 't', 'filtered')
    p.execute()
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)

    # A bare KNN drives SVS topKQuery; a filter in front of it makes NewVectorIterator take its
    # hybrid branch (child_it != NULL) and drives the SVS batch iterator instead. Both reach the
    # same VecSim_ResolveQueryParams, which is the only caller of VecSimIndex_ResolveParams, so
    # covering both pins that the single choke point really does cover every KNN entry point.
    def knn(*attrs, prefix='*'):
        return f'{prefix}=>[KNN 10 @{DEFAULT_FIELD_NAME} $vec {" ".join(attrs)}]'

    # Both a wildly undersized capacity and one just below the window are rejected, on the bare
    # KNN and on the filtered form that routes through the batch iterator.
    for prefix in ['*', '@t:filtered']:
        for capacity in [1, 99]:
            env.expect('FT.SEARCH', DEFAULT_INDEX_NAME,
                       knn('SEARCH_WINDOW_SIZE', '100', 'SEARCH_BUFFER_CAPACITY', str(capacity),
                           prefix=prefix),
                       'PARAMS', 2, 'vec', query_vec.tobytes(), 'NOCONTENT').error().contains(
                'SEARCH_BUFFER_CAPACITY must not be smaller than SEARCH_WINDOW_SIZE'
                f' ({capacity} < 100)')

    # A capacity that does hold the window, and a capacity with no window size at all (which SVS
    # ignores), both stay accepted - the check must not narrow the legitimate surface. The second
    # case is the one a future VecSim change could silently invalidate.
    for prefix in ['*', '@t:filtered']:
        for attrs in [('SEARCH_WINDOW_SIZE', '100', 'SEARCH_BUFFER_CAPACITY', '100'),
                      ('SEARCH_BUFFER_CAPACITY', '1')]:
            res = env.cmd('FT.SEARCH', DEFAULT_INDEX_NAME, knn(*attrs, prefix=prefix),
                          'PARAMS', 2, 'vec', query_vec.tobytes(), 'NOCONTENT')
            env.assertEqual(res[0], 10, message=res)

def test_rdb_load_trained_svs_vamana():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')

    training_threshold = DEFAULT_BLOCK_SIZE
    num_docs = int(training_threshold * 1.1 * env.shardsCount) # To ensure all shards' svs index is initialized.
    extend_params = ['COMPRESSION', 'LVQ8', 'TRAINING_THRESHOLD', training_threshold]
    dim = 2
    index_name=DEFAULT_INDEX_NAME
    field_name=DEFAULT_FIELD_NAME
    data_type = random.choice(VECSIM_SVS_DATA_TYPES)
    env.debugPrint(f"data_type for test {env.testName}: {data_type}", force=True)

    create_vector_index(env, dim, datatype=data_type, alg='SVS-VAMANA', additional_vec_params=extend_params)

    frontend_index_info = get_tiered_frontend_debug_info(env, index_name, field_name)
    env.assertEqual(frontend_index_info['INDEX_SIZE'], 0)

    # Insert vectors (not triggering training yet)
    populate_with_vectors(env, num_docs=training_threshold - 1, dim=dim, datatype=data_type)

    # Expect all vectors to be in the flat buffer
    for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
        shard_keys = con.execute_command('DBSIZE')
        env.assertEqual(get_tiered_frontend_debug_info(con, index_name, field_name)['INDEX_SIZE'], shard_keys, message=f"datatype: {data_type}, shard_id: {i}")
        env.assertEqual(get_tiered_backend_debug_info(con, index_name, field_name)['INDEX_SIZE'], 0, message=f"datatype: {data_type}, shard_id: {i}")

    # Insert more vectors to trigger training
    populate_with_vectors(env, num_docs=num_docs - (training_threshold - 1), dim=dim, datatype=data_type, initial_doc_id=training_threshold)
    drain_workers(env)

    for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
        shard_keys = con.execute_command('DBSIZE')
        # Once the index is trained, all vectors are transferred to the backend index.
        env.assertEqual(get_tiered_frontend_debug_info(con, index_name, field_name)['INDEX_SIZE'], 0, message=f"shard_id: {i}, datatype: {data_type}, shard_keys: {shard_keys}, after adding {num_docs} vectors")
        env.assertEqual(get_tiered_backend_debug_info(con, index_name, field_name)['INDEX_SIZE'], shard_keys, message=f"shard_id: {i}, datatype: {data_type}, after adding {num_docs} vectors")
        env.assertEqual(get_tiered_debug_info(con, index_name, field_name)['INDEX_SIZE'], shard_keys, message=f"shard_id: {i}, datatype: {data_type}, after adding {num_docs} vectors")

    # reload rdb
    for _ in env.reloadingIterator():
        # rdb load occurs in a multi threaded environment, where the vectors are transferred to svs in batches of update_threshold vectors.
        wait_for_background_indexing(env, index_name, field_name, message=f"datatype: {data_type} after rdb load")
        for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
            shard_keys = con.execute_command('DBSIZE')
            # We passed the training threshold, so we always have less than training_threshold ( = update_threshold)
            # vectors in the frontend index.
            env.assertLessEqual(get_tiered_frontend_debug_info(con, index_name, field_name)['INDEX_SIZE'], training_threshold, message=f"shard_id: {i}, datatype: {data_type}, shard_keys: {shard_keys}, after rdb reload of {num_docs} vectors")
            # We passed the training threshold, so we always have at least training_threshold vectors in the backend index.
            env.assertGreaterEqual(get_tiered_backend_debug_info(con, index_name, field_name)['INDEX_SIZE'], training_threshold, message=f"shard_id: {i}, datatype: {data_type}, after rdb reload of {num_docs} vectors")
            env.assertEqual(get_tiered_debug_info(con, index_name, field_name)['INDEX_SIZE'], shard_keys, message=f"shard_id: {i}, datatype: {data_type}, after rdb reload of {num_docs} vectors")


@skip(cluster=True)
def test_leanvec_default_reduce_with_dim_1():
    # DIM / 2 is 0 for DIM 1; LeanVec training must still get a non-empty reduction.
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    dim = 1
    training_threshold = DEFAULT_BLOCK_SIZE
    create_vector_index(env, dim, alg='SVS-VAMANA',
                        additional_vec_params=['COMPRESSION', 'LeanVec4x8',
                                               'TRAINING_THRESHOLD', training_threshold])
    if is_intel_opt_enabled():
        field_info = to_dict(index_info(env)['attributes'][0])
        env.assertEqual(field_info['reduced_dim'], 1)

    num_docs = training_threshold + 1
    populate_with_vectors(env, num_docs=num_docs, dim=dim)
    drain_workers(env)

    backend = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertEqual(backend['INDEX_SIZE'], num_docs)


@skip(cluster=True)
def test_svs_vector_survives_repeated_numeric_updates():
    """Repeated numeric-only updates must preserve every backend-resident SVS vector."""
    env = Env(protocol=3, moduleArgs='DEFAULT_DIALECT 2 WORKERS 2', redisConfigFile=thread_gc_conf(run_interval=50000))
    conn = getConnectionByEnv(env)

    num_docs = DEFAULT_BLOCK_SIZE
    update_rounds = 5
    price_round_stride = 10000
    knn_k = 10
    dim = 8
    vector_params = [
        'TYPE', 'FLOAT32', 'DIM', dim, 'DISTANCE_METRIC', 'COSINE',
        'CONSTRUCTION_WINDOW_SIZE', num_docs, 'SEARCH_WINDOW_SIZE', num_docs,
    ]

    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', '1', 'svsupd:', 'SCHEMA',
               'vector', 'VECTOR', 'SVS-VAMANA', len(vector_params), *vector_params,
               'price', 'NUMERIC').ok()
    if not env.cmd(debug_cmd(), 'VECSIM_RELABEL_SUPPORTED', 'idx', 'vector'):
        raise SkipTest('the loaded SVS backend does not support vector relabeling')

    # A full block triggers SVS training. Doc i has cosine distance i / num_docs from doc 0,
    # making both the nearest-neighbour ordering and label ownership deterministic.
    vectors = []
    for i in range(num_docs):
        cosine_similarity = 1.0 - i / num_docs
        vector = [cosine_similarity,
                  math.sqrt(1.0 - cosine_similarity * cosine_similarity)] + [0.0] * (dim - 2)
        vectors.append(np.array(vector, dtype=np.float32).tobytes())

    pipe = conn.pipeline(transaction=False)
    for i, vector in enumerate(vectors):
        pipe.execute_command('HSET', f'svsupd:{i}', 'vector', vector, 'price', i)
    env.assertEqual(pipe.execute(), [2] * num_docs)

    wait_for_background_indexing(env, 'idx', 'vector')
    env.assertEqual(get_tiered_frontend_debug_info(env, 'idx', 'vector')['INDEX_SIZE'], 0)
    env.assertEqual(get_tiered_backend_debug_info(env, 'idx', 'vector')['INDEX_SIZE'], num_docs)

    def vector_ops():
        info = conn.execute_command('INFO', 'MODULES')
        return (int(info['search_total_indexing_ops_vector_fields']),
                int(info.get('search_total_relabel_ops_vector_fields', 0)))

    indexing_before, relabel_before = vector_ops()
    for round_num in range(1, update_rounds + 1):
        pipe = conn.pipeline(transaction=False)
        for i in range(num_docs):
            pipe.execute_command('HSET', f'svsupd:{i}', 'price',
                                 round_num * price_round_stride + i)
        env.assertEqual(pipe.execute(), [0] * num_docs, message=f'price update round {round_num}')

    verify_command_OK_on_all_shards(env, debug_cmd(), 'WORKERS', 'DRAIN')
    indexing_after, relabel_after = vector_ops()
    env.assertEqual(indexing_after, indexing_before,
                    message='numeric-only updates re-added SVS vectors')
    env.assertEqual(relabel_after - relabel_before, num_docs * update_rounds)
    backend_info = get_tiered_backend_debug_info(env, 'idx', 'vector')
    env.assertEqual(backend_info['NUMBER_OF_MARKED_DELETED'], 0,
                    message='numeric-only updates left tombstoned SVS vectors')

    def knn_ids(blob, k):
        res = env.cmd(
            'FT.SEARCH', 'idx', f'(@price:[0 +inf])=>[KNN {k} @vector $blob HYBRID_POLICY ADHOC_BF AS distance]',
            'PARAMS', '2', 'blob', blob, 'SORTBY', 'distance', 'ASC',
            'LIMIT', '0', k, 'NOCONTENT', 'DIALECT', '2')
        env.assertEqual(res['total_results'], k, message=res)
        ids = [row['id'] for row in res['results']]
        env.assertEqual(len(ids), len(set(ids)), message=f'duplicate vector results: {ids}')
        return ids

    env.assertEqual(knn_ids(vectors[0], knn_k),
                    [f'svsupd:{i}' for i in range(knn_k)])
    env.assertEqual(set(knn_ids(vectors[0], num_docs)),
                    {f'svsupd:{i}' for i in range(num_docs)})
    for i in (0, 1, 7, 42, 255, 512, 768, num_docs - 1):
        env.assertEqual(knn_ids(vectors[i], 1), [f'svsupd:{i}'],
                        message=f'svsupd:{i} no longer owns its original vector')

    lower = update_rounds * price_round_stride
    res = env.cmd('FT.SEARCH', 'idx', f'@price:[{lower} {lower + 49}]', 'NOCONTENT')
    env.assertEqual(res['total_results'], 50,
                    message='the numeric index does not contain the final update round')


@skip(cluster=True)
def test_svs_vamana_info():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    dim = 2
    data_type = random.choice(VECSIM_SVS_DATA_TYPES)

    # Create SVS VAMANA index with all compression flavors (except for global SQ8).
    compression_types = SVS_COMPRESSION_TYPES if is_intel_opt_enabled() and EXTENDED_PYTESTS else ['NO_COMPRESSION', 'LVQ8', 'LeanVec4x8']
    for compression_type in compression_types:
        cmd_params = ['TYPE', data_type,
                    'DIM', dim, 'DISTANCE_METRIC', 'L2']
        if compression_type != 'NO_COMPRESSION':
            cmd_params.extend(['COMPRESSION', compression_type])
            if compression_type == 'LeanVec4x8':
                cmd_params.extend(['REDUCE', dim // 2])
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'SVS-VAMANA', len(cmd_params), *cmd_params).ok()

        # Validate that ft.info returns the default params for SVS VAMANA, along with compression
        # compression in runtime is LVQ8 if we are running on intel optimizations are enabled and GlobalSQ otherwise.
        compression_runtime = compression_type if is_intel_opt_enabled() or compression_type == 'NO_COMPRESSION' else 'GlobalSQ8'
        expected_info = [['identifier', 'v', 'attribute', 'v', 'type', 'VECTOR', 'algorithm', 'SVS-VAMANA',
                          'data_type', data_type, 'dim', dim, 'distance_metric', 'L2', 'graph_max_degree', 32,
                          'construction_window_size', 200, 'compression', compression_runtime]]
        if compression_type != 'NO_COMPRESSION':
            expected_info[0].extend(['training_threshold', 10240])
        if compression_runtime == 'LeanVec4x8' or compression_runtime == 'LeanVec8x8':
            expected_info[0].extend(['reduced_dim', dim // 2])
        assertInfoField(env, 'idx', 'attributes',
                        expected_info)
        env.expect('FT.DROPINDEX', 'idx').ok()

def test_vamana_debug_info_vs_info():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')

    extend_params = [None,
                     # non default params
                     ['COMPRESSION', 'LVQ8', 'GRAPH_MAX_DEGREE', 1, 'CONSTRUCTION_WINDOW_SIZE', 1, 'TRAINING_THRESHOLD', DEFAULT_BLOCK_SIZE * 2],
                     ['COMPRESSION', 'LVQ8'], ['COMPRESSION', 'LeanVec4x8']]
    dim = 2
    index_name = DEFAULT_INDEX_NAME
    field_name = DEFAULT_FIELD_NAME

    def compare_debug_info_to_ft_info(index_debug_info: dict, vec_field_info: dict, extend_params, message):
        backend_debug_info = to_dict(index_debug_info['BACKEND_INDEX'])
        env.assertEqual(backend_debug_info['DIMENSION'], vec_field_info['dim'], message=message)
        env.assertEqual(backend_debug_info['TYPE'], vec_field_info['data_type'], message=message)
        env.assertEqual(backend_debug_info['METRIC'], vec_field_info['distance_metric'], message=message)
        env.assertEqual(backend_debug_info['GRAPH_MAX_DEGREE'], vec_field_info['graph_max_degree'], message=message)
        env.assertEqual(backend_debug_info['CONSTRUCTION_WINDOW_SIZE'], vec_field_info['construction_window_size'], message=message)
        env.assertEqual(index_debug_info['TIERED_SVS_UPDATE_THRESHOLD'], DEFAULT_BLOCK_SIZE, message=message)

        if extend_params:
            env.assertEqual(index_debug_info['TIERED_SVS_TRAINING_THRESHOLD'], vec_field_info['training_threshold'], message=message)
        else:
            # for non-compressed index, first batch TH equals to subsequent batches TH.
            env.assertEqual(index_debug_info['TIERED_SVS_TRAINING_THRESHOLD'], DEFAULT_BLOCK_SIZE, message=message)
    for data_type in VECSIM_SVS_DATA_TYPES:
        for params in extend_params:
            create_vector_index(env, dim, index_name=index_name, field_name=field_name, datatype=data_type, alg='SVS-VAMANA',
                                additional_vec_params=params, message=f"datatype: {data_type}, params: {params}")
            debug_info = get_tiered_debug_info(env, index_name, field_name)
            vec_field_info = to_dict(index_info(env, index_name)['attributes'][0])

            compare_debug_info_to_ft_info(debug_info, vec_field_info,
                                          params, message=f"datatype: {data_type}, params: {params}")
            conn = getConnectionByEnv(env)
            conn.execute_command('FLUSHALL')

@skip(cluster=True)
def test_memory_info():
    env = Env(moduleArgs='DEFAULT_DIALECT 2 WORKERS 4 _FREE_RESOURCE_ON_THREAD FALSE')
    dimension = 2
    data_type = random.choice(VECSIM_SVS_DATA_TYPES)
    env.debugPrint(f"data_type for test {env.testName}: {data_type}", force=True)
    index_key = DEFAULT_INDEX_NAME
    vector_field = DEFAULT_FIELD_NAME
    training_threshold = DEFAULT_BLOCK_SIZE
    compression_params = [None, ['COMPRESSION', 'LVQ8', 'TRAINING_THRESHOLD', training_threshold]]

    cur_redisearch_memory = 0
    cur_redis_memory = get_redis_memory_in_mb(env)

    def verify_mem(message):
        nonlocal cur_redisearch_memory, cur_redis_memory
        vecsim_memory = get_vecsim_memory(env, index_key=index_key, field_name=vector_field)
        redisearch_memory = get_redisearch_vector_index_memory(env, index_key=index_key)
        redis_memory = get_redis_memory_in_mb(env)
        env.assertEqual(redisearch_memory, vecsim_memory, message=message)
        env.assertLessEqual(redisearch_memory, redis_memory, message=message)
        env.assertGreater(redis_memory, cur_redis_memory, message=message)
        env.assertGreater(vecsim_memory, cur_redisearch_memory, message=message)
        cur_redisearch_memory = vecsim_memory
        cur_redis_memory = redis_memory

    for extended_params in compression_params:
        cur_redisearch_memory = 0
        cur_redis_memory = get_redis_memory_in_mb(env)

        message_prefix = f"datatype: {data_type}, compression: {extended_params}"

        create_vector_index(env, dimension, alg='SVS-VAMANA', additional_vec_params=extended_params, message=message_prefix)

        # Add vectors, not triggering transfer to the backend index
        populate_with_vectors(env, training_threshold - 1, dimension)
        index_size = get_vecsim_index_size(env, index_key, vector_field)
        env.assertEqual(index_size, training_threshold - 1, message=message_prefix)
        env.assertEqual(get_tiered_backend_debug_info(env, index_key, vector_field)['INDEX_SIZE'], 0, message=f"{message_prefix}, total index size: {index_size}")
        verify_mem(f"{message_prefix}. after adding less than training threshold vectors")

        # Add vector to trigger svs initialization
        added_vectors = 5
        populate_with_vectors(env, num_docs=added_vectors, dim=dimension, initial_doc_id=training_threshold)
        wait_for_background_indexing(env, index_key, vector_field,
                                        f"{message_prefix}. after adding {added_vectors + training_threshold - 1} vectors, to trigger transition to the backend index")
        index_size = get_vecsim_index_size(env, index_key, vector_field)
        env.assertEqual(index_size, training_threshold - 1 + added_vectors, message=message_prefix)
        # we have at least training_threshold in the backend index
        env.assertGreaterEqual(get_tiered_backend_debug_info(env, index_key, vector_field)['INDEX_SIZE'], training_threshold, message=f"{message_prefix}, total index size: {index_size}")
        verify_mem(f"{message_prefix}. after adding more than training threshold vectors")

        env.execute_command('FLUSHALL')

@skip(cluster=True)
def test_svs_threadpool_lazy_init():
    """Verify the shared SVS thread pool is not allocated until an SVS index is created.

    With lazy init (VectorSimilarity #971), VecSim_UpdateThreadPoolSize (called at
    module init via workersThreadPool_CreatePool, and on every CONFIG SET WORKERS)
    only records the requested size — OS worker threads are spawned on the first
    SVS index attach.

    Observed via the top-level SHARED_MEMORY field in FT.DEBUG VECSIM_INFO, which
    mirrors VecSim_GetSharedMemory(). That value is sourced exclusively from the
    shared SVS thread pool and (VectorSimilarity #979) reports 0 until the first SVS
    index attaches — so a server with no SVS index reports exactly 0.
    """
    workers = 4
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {workers}')

    # A non-SVS (HNSW) index exercises FT.DEBUG VECSIM_INFO without involving SVS
    # at all. No SVS index has attached, so the shared pool reports no memory:
    # VecSim_GetSharedMemory() is gated on the pool's has_attached_index_ flag and
    # returns exactly 0 until the first SVS index attaches (VectorSimilarity #979),
    # even though VecSim_UpdateThreadPoolSize already recorded the requested size at
    # module init.
    create_vector_index(env, dim=4, alg='HNSW')
    hnsw_info = get_tiered_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertTrue('SHARED_MEMORY' in hnsw_info,
                   message=f"SHARED_MEMORY field must be present in VECSIM_INFO: {hnsw_info}")
    hnsw_baseline = int(hnsw_info['SHARED_MEMORY'])
    env.assertEqual(hnsw_baseline, 0,
                    message=f"SHARED_MEMORY must be 0 before any SVS index attaches — "
                            f"nonzero suggests SVS thread slots were allocated despite "
                            f"no SVS index: got {hnsw_baseline}, info={hnsw_info}")
    env.execute_command('FT.DROPINDEX', DEFAULT_INDEX_NAME)

    # Creating the first SVS index triggers the lazy thread spawn at the size most
    # recently recorded by VecSim_UpdateThreadPoolSize, growing SHARED_MEMORY by
    # the per-slot allocation tracked by the pool (workers - 1 ThreadSlots plus
    # the slots_ vector capacity).
    create_vector_index(env, dim=4, alg='SVS-VAMANA')
    svs_info = get_tiered_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertTrue('SHARED_MEMORY' in svs_info,
                   message=f"SHARED_MEMORY field must be present in VECSIM_INFO: {svs_info}")
    svs_pool_mem = int(svs_info['SHARED_MEMORY'])
    env.assertGreater(svs_pool_mem, hnsw_baseline,
                      message=f"SHARED_MEMORY should grow above the pre-attach baseline "
                              f"({hnsw_baseline}) after first SVS index creation with "
                              f"WORKERS={workers}: got {svs_pool_mem}, info={svs_info}")


@skip(cluster=True)
def test_svs_shared_threadpool_memory_info():
    """Verify shared SVS thread pool memory accounting:
      * FT.DEBUG VECSIM_INFO exposes it as the top-level SHARED_MEMORY field
        (appended once by the VecSim C API wrapper, not inside the nested
        FRONTEND_INDEX/BACKEND_INDEX sections).
      * FT.INFO vector_index_sz_mb folds it in once per call (per-spec scope).
      * INFO MODULES search_used_memory_vector_index folds it in once per call
        (process-wide scope).
      * For a single SVS index, both FT.INFO and INFO MODULES report the same
        bytes — vector field memory + pool memory.
      * Pool memory is added once per call regardless of the number of vector
        fields in the spec or specs in the process — no double-counting.

    All observations are validated before and after growing the worker pool, which
    physically resizes the shared SVS pool.
    """
    # Use 2+ initial workers so the first SVS index allocates at least one worker
    # slot (with lazy init, pool size 1 = zero worker slots = zero pool-tracked
    # bytes, which would make the 'pool memory > 0' assertion below vacuous).
    initial_workers = 2
    grown_workers = 4
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {initial_workers}')
    dim = 2
    shared_mem_field = 'SHARED_MEMORY'

    # The shared SVS pool spawns OS threads lazily on the first SVS index creation
    # (VectorSimilarity #971), using the size most recently passed to
    # VecSim_UpdateThreadPoolSize (set at module init by
    # workersThreadPool_CreatePool), so the field is present in the debug info
    # once any SVS index exists.
    create_vector_index(env, dim, alg='SVS-VAMANA')

    def measure():
        # SHARED_MEMORY is appended once at the top level by the VecSim C API
        # wrapper, not inside the nested BACKEND_INDEX/FRONTEND_INDEX sections.
        debug_info = get_tiered_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
        env.assertTrue(shared_mem_field in debug_info,
                       message=f"VECSIM_INFO missing top-level '{shared_mem_field}': {debug_info}")
        info_modules = env.cmd('INFO', 'MODULES')
        return {
            'debug_svs_pool_mem': int(debug_info[shared_mem_field]),
            'debug_per_index_mem': int(debug_info['MEMORY']),
            'info_modules_vec_mem': int(info_modules['search_used_memory_vector_index']),
            'ft_info_vec_bytes': int(float(index_info(env, DEFAULT_INDEX_NAME)['vector_index_sz_mb']) * 0x100000),
        }

    def assert_invariants(label, m):
        # FT.INFO and INFO MODULES report the same total for a single SVS field:
        # per-index memory + pool memory, both folded once.
        expected = m['debug_per_index_mem'] + m['debug_svs_pool_mem']
        env.assertEqual(m['ft_info_vec_bytes'], expected,
                        message=f"[{label}] FT.INFO vector_index_sz_mb should equal per-index + pool: {m}")
        env.assertEqual(m['info_modules_vec_mem'], expected,
                        message=f"[{label}] INFO MODULES search_used_memory_vector_index should equal per-index + pool: {m}")
        env.assertEqual(m['ft_info_vec_bytes'], m['info_modules_vec_mem'],
                        message=f"[{label}] FT.INFO vector_index_sz_mb should match INFO MODULES "
                                f"search_used_memory_vector_index: {m}")

    # ---- Initial state ----
    before = measure()
    env.assertGreater(before['debug_svs_pool_mem'], 0, message="shared pool memory should be > 0 after pool initialization")
    assert_invariants('before resize', before)

    # ---- Grow the worker pool ----
    # CONFIG SET WORKERS triggers VecSim_UpdateThreadPoolSize, which physically
    # resizes the shared SVS pool (synchronous when no jobs are pending).
    env.execute_command(config_cmd(), 'SET', 'WORKERS', grown_workers)

    after = measure()
    env.assertGreater(after['debug_svs_pool_mem'], before['debug_svs_pool_mem'],
                      message=f"SHARED_MEMORY should grow when workers go from "
                              f"{initial_workers} to {grown_workers}: before={before}, after={after}")
    assert_invariants('after resize', after)

    # Both FT.INFO and INFO MODULES vector memory grow by exactly the pool growth
    # (per-index memory is unchanged by the pool resize).
    pool_growth = after['debug_svs_pool_mem'] - before['debug_svs_pool_mem']
    env.assertEqual(after['ft_info_vec_bytes'] - before['ft_info_vec_bytes'], pool_growth,
                    message=f"FT.INFO vector_index_sz_mb growth should match pool growth: before={before}, after={after}")
    env.assertEqual(after['info_modules_vec_mem'] - before['info_modules_vec_mem'], pool_growth,
                    message=f"INFO MODULES search_used_memory_vector_index growth should match pool growth: before={before}, after={after}")


func_gen = lambda tn, comp, dt, dist, wr: lambda: queries_sanity(tn, comp, dt, dist, wr)
for workers in [0, 4]:
    name_suffix = "_async" if workers else ""
    # Create SVS VAMANA index with all compression flavors
    # for non intel machines, we only test NO_COMPRESSION and any compression type (will result in GlobalSQ8)
    compression_types = SVS_COMPRESSION_TYPES if is_intel_opt_enabled() and EXTENDED_PYTESTS else ['NO_COMPRESSION', 'LVQ8']
    for compression_type in compression_types:
        for data_type in VECSIM_SVS_DATA_TYPES:
            metrics = VECSIM_DISTANCE_METRICS if EXTENDED_PYTESTS else ['IP']
            for metric in metrics:
                test_name = f"test_queries_sanity_{compression_type}_{data_type}_{metric}" + name_suffix
                test_func = func_gen(test_name, compression_type, data_type, metric, workers)
                # The broad SVS compression/datatype/metric matrix is covered in standalone.
                # In cluster mode, the same training work is multiplied across shards and can
                # exceed the coverage job budget without adding meaningful distributed coverage.
                test_func = skip(cluster=True)(test_func)
                globals()[test_name] = test_func

'''
This test validates SVS-VAMANA tiered indexing across all datatype, metric, and compression combinations.
For each datatype/metric combination, it creates one index per compression type, adds vectors just below
the training threshold, then adds one more vector to trigger backend training. It verifies that all
vectors are transferred to the backend index. It then performs a KNN search using the last added vector
and verifies that vector is returned as the top result.
Distance verification is skipped since some compression types would require larger training thresholds
and vector dimension to get an exact match, making the test prohibitively slow.
'''
def queries_sanity(test_name, compression_type, data_type, metric, workers):
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {workers}')
    # Sanity check that the test parameters match the test name
    env.debugPrint(f"test name: {test_name}, compression_type: {compression_type}, data_type: {data_type}, metric: {metric}", force=True)
    dim = 28
    training_threshold = DEFAULT_BLOCK_SIZE
    num_docs = int(training_threshold * 1.1 * env.shardsCount) # To ensure all shards' svs index is initialized.
    score_title = f'__{DEFAULT_FIELD_NAME}_score'
    conn = getConnectionByEnv(env)


    env.debugPrint(f"Extended tests: {EXTENDED_PYTESTS}", force=True)
    index_name = f"idx"
    index_params = ['CONSTRUCTION_WINDOW_SIZE', num_docs, 'SEARCH_WINDOW_SIZE', num_docs]
    if compression_type != 'NO_COMPRESSION':
        index_params.extend(['COMPRESSION', compression_type, 'TRAINING_THRESHOLD', training_threshold])

    create_vector_index(env, dim, index_name=index_name, datatype=data_type, metric=metric, alg='SVS-VAMANA',
                        additional_vec_params=index_params, additional_schema_args=['cohort', 'TAG'],
                        message=f"datatype: {data_type}, metric: {metric}, compression: {compression_type}")

    # add vectors with the same field name so they will be indexed in all indexes
    normalize = metric == 'IP'
    query = populate_with_vectors(env, dim=dim, num_docs=num_docs, datatype=data_type, normalize=normalize,
                                  extra_fields=('cohort', 'all'))

    message = f"datatype: {data_type}, metric: {metric}, index: {index_name}"
    wait_for_background_indexing(env, index_name, DEFAULT_FIELD_NAME, message=message)
    env.assertEqual(index_info(env, index_name)['num_docs'], num_docs, message=message)
    for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
        env.assertGreaterEqual(get_tiered_backend_debug_info(con, index_name, DEFAULT_FIELD_NAME)['INDEX_SIZE'], training_threshold, message=f"shard id: {i} " + message)

    message = f"datatype: {data_type}, metric: {metric}, index: {index_name}"
    knn_res = env.execute_command('FT.SEARCH', index_name, f'*=>[KNN 10 @{DEFAULT_FIELD_NAME} $vec_param]', 'PARAMS', 2, 'vec_param', query.tobytes(), 'sortby', score_title, 'RETURN', 1, score_title)
    cmd_range = f'@{DEFAULT_FIELD_NAME}:[VECTOR_RANGE 10 $b]=>{{$yield_distance_as:{score_title}}}'
    range_res = conn.execute_command('FT.SEARCH', index_name, cmd_range, 'PARAMS', 2, 'b', query.tobytes(), 'sortby', score_title, 'RETURN', 1, score_title)
    live = {f'doc{i}' for i in range(1, num_docs + 1)}
    scan = conn.execute_command('FT.SEARCH', index_name,
                                f'(@cohort:{{all}})=>[KNN {num_docs} @{DEFAULT_FIELD_NAME} $b HYBRID_POLICY ADHOC_BF]',
                                'PARAMS', 2, 'b', query.tobytes(), 'NOCONTENT', 'LIMIT', 0, num_docs)
    env.assertEqual(scan[0], num_docs, message=message)
    env.assertEqual(set(scan[1:]), live, message=message)
    assert_scored_page(env, knn_res, live, 10)
    env.assertGreater(range_res[0], 0, message=message)
    assert_scored_page(env, range_res, live, min(10, range_res[0]), radius=10)


def empty_index(env):
    set_thread_gc_config(env, run_interval='1000000')
    dim = 2
    data_type = random.choice(VECSIM_SVS_DATA_TYPES)
    env.debugPrint(f"data_type for test {env.testName}: {data_type}", force=True)
    num_docs = int(DEFAULT_BLOCK_SIZE * 1.1 * env.shardsCount) # To ensure all shards' svs index is initialized.
    training_threshold = DEFAULT_BLOCK_SIZE
    compression_params = [None, ['COMPRESSION', 'LVQ8', 'TRAINING_THRESHOLD', training_threshold]]
    score_title = f'__{DEFAULT_FIELD_NAME}_score'
    k = 10
    query = create_random_np_array_typed(dim, data_type)
    query_cmd = ['FT.SEARCH', DEFAULT_INDEX_NAME, f'*=>[KNN {k} @v $vec_param]', 'PARAMS', 2, 'vec_param', query.tobytes(), 'RETURN', 1, score_title]

    conn = getConnectionByEnv(env)
    for compression_params in compression_params:
        message_prefix = f"compression_params: {compression_params}"
        create_vector_index(env, dim, index_name=DEFAULT_INDEX_NAME, datatype=data_type, alg='SVS-VAMANA', additional_vec_params=compression_params)

        # Scenario 1: Query uninitialized index
        res = env.execute_command(*query_cmd)
        env.assertEqual(res, [0], message=f"{message_prefix}")

        # Scenario 2: adding less than training threshold vectors (index is created, but no vectors in svs yet)
        populate_with_vectors(env, dim=dim, num_docs=training_threshold - 1, datatype=data_type)
        tiered_backend_debug_info = [get_tiered_backend_debug_info(con, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME) for con in env.getOSSMasterNodesConnectionList()]
        for debug_info in tiered_backend_debug_info:
            env.assertEqual(debug_info['INDEX_SIZE'], 0, message=f"{message_prefix}")
        res = env.execute_command(*query_cmd)
        env.assertEqual(res[0], k, message=f"{message_prefix}")

        # Scenario 3: Querying svs index after it was initialized and emptied
        populate_with_vectors(env, dim=dim, num_docs=num_docs - (training_threshold - 1), datatype=data_type, initial_doc_id=training_threshold)
        expected_index_size = num_docs
        wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME, message=message_prefix)
        tiered_backend_debug_info = [get_tiered_backend_debug_info(con, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME) for con in env.getOSSMasterNodesConnectionList()]
        tiered_debug_info = [get_tiered_debug_info(con, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME) for con in env.getOSSMasterNodesConnectionList()]
        for debug_info in tiered_debug_info:
            env.assertGreaterEqual(debug_info['INDEX_SIZE'], training_threshold, message=f"{message_prefix}")
        env.assertEqual(index_info(env, DEFAULT_INDEX_NAME)['num_docs'], num_docs, message=f"{message_prefix}")

        for i in range(expected_index_size):
            conn.execute_command('DEL', f'{DEFAULT_DOC_NAME_PREFIX}{i+1}')
        env.assertEqual(index_info(env, DEFAULT_INDEX_NAME)['num_docs'], 0, message=f"{message_prefix}")
        tiered_debug_info = [get_tiered_debug_info(con, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME) for con in env.getOSSMasterNodesConnectionList()]
        for debug_info in tiered_debug_info:
            env.assertGreaterEqual(debug_info['INDEX_SIZE'], 0, message=f"{message_prefix}")

        res = env.execute_command(*query_cmd)
        env.assertEqual(res, [0], message=f"{message_prefix}")

        conn.execute_command('FLUSHALL')

def test_empty_index():
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    empty_index(env)

def test_empty_index_async():
    env = Env(moduleArgs='DEFAULT_DIALECT 2 WORKERS 4')
    empty_index(env)

def change_threads(initial_workers, final_workers):
    if CLUSTER:
        raise SkipTest()
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {initial_workers}')
    message_prefix = f"initial_workers: {initial_workers}, final_workers: {final_workers}"
    env.assertEqual(int(env.execute_command(config_cmd(), 'GET', 'WORKERS')[0][1]), initial_workers, message=message_prefix)
    training_threshold = DEFAULT_BLOCK_SIZE
    update_threshold = training_threshold
    dim = 2
    prev_last_reserved_num_threads = 0
    def verify_num_threads(expected_num_threads, expected_reserved_num_threads, message):
        nonlocal prev_last_reserved_num_threads
        # zero workers is also considered as 1 thread
        expected_num_threads = 1 if expected_num_threads == 0 else expected_num_threads
        for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
            expected_reserved_num_threads = 1 if expected_reserved_num_threads == 0 else expected_reserved_num_threads
            tiered_debug_info = get_tiered_backend_debug_info(con, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
            num_threads = tiered_debug_info['NUM_THREADS']
            last_reserved_num_threads = tiered_debug_info['LAST_RESERVED_NUM_THREADS']
            env.assertEqual(num_threads, expected_num_threads, message=message)
            # 0 < last_reserved_num_threads <= expected_reserved_num_threads
            env.assertGreater(last_reserved_num_threads, 0, message=message)
            env.assertLessEqual(last_reserved_num_threads, expected_reserved_num_threads, message=message)
            prev_last_reserved_num_threads = last_reserved_num_threads

    set_up_database_with_vectors(env, dim, num_docs=training_threshold, alg='SVS-VAMANA')
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME, message=f"{message_prefix}, add more vectors to trigger training")
    verify_num_threads(initial_workers, initial_workers, message=f"{message_prefix}, after training trigger")

    env.execute_command(config_cmd(), 'SET', 'WORKERS', final_workers)
    env.assertEqual(int(env.execute_command(config_cmd(), 'GET', 'WORKERS')[0][1]), final_workers, message=message_prefix)

    # VecSim is notified of worker count changes via VecSim_UpdateThreadPoolSize.
    # NUM_THREADS (shared pool size) should now reflect the new worker count.
    # last_reserved_num_threads should remain the same as we didn't do any operation.
    verify_num_threads(final_workers, prev_last_reserved_num_threads, message=f"{message_prefix}, after changing workers to {final_workers}")

    # Add more vectors to trigger background indexing
    populate_with_vectors(env, dim=dim, num_docs=update_threshold, datatype='FLOAT32', initial_doc_id=training_threshold + 1)
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME, message=f"{message_prefix}, add more vectors to trigger update")
    # After VecSim gets worker change notifications:
    # - num_threads reflects the current RediSearch worker count (shared pool size)
    # - last_reserved_num_threads matches the actual threads used in operations (up to final_workers)
    verify_num_threads(final_workers, final_workers,
                    message=f"{message_prefix}, after changing workers to {final_workers} and triggering another update job")

def test_change_threads_turn_on():
    change_threads(0, 4)
def test_change_threads_decrease():
    change_threads(5, 3)
def test_change_threads_turn_off():
    change_threads(4, 0)
def test_change_threads_increase():
    change_threads(3, 5)

@skip(cluster=True)
def test_drop_index_memory():
    env = Env(moduleArgs='DEFAULT_DIALECT 2 _FREE_RESOURCE_ON_THREAD FALSE')
    num_docs = DEFAULT_BLOCK_SIZE # enough to trigger svs initialization
    dim = 2

    # add vectors and measure memory
    populate_with_vectors(env, dim=dim, num_docs=num_docs, datatype='FLOAT32')
    no_index_proc_memory = get_redis_memory_in_mb(env)

    # create index and measure memory. Expect it to increase by at least the size in bytes of vectors
    create_vector_index(env, dim, alg='SVS-vamana')
    waitForIndex(env, DEFAULT_INDEX_NAME)
    drain_workers(env)
    env.assertEqual(get_tiered_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)['INDEX_SIZE'], num_docs)
    env.assertGreater(get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)['INDEX_SIZE'], 0)

    proc_memory = get_redis_memory_in_mb(env)
    vectors_mem_mb = (num_docs * dim * 4) / (1024 * 1024)
    env.assertGreater(proc_memory, no_index_proc_memory + vectors_mem_mb,
                    message=f"no_index_proc_memory: {no_index_proc_memory}, proc_memory: {proc_memory}, vectors_mem_mb: {vectors_mem_mb}")

    # drop index and measure memory. Expect it to decrease by at least the size in bytes of vectors
    env.expect('FT.DROPINDEX', DEFAULT_INDEX_NAME).ok()
    memory_after_drop = get_redis_memory_in_mb(env)
    env.assertGreaterEqual(proc_memory - memory_after_drop, vectors_mem_mb, message=f"proc_memory: {proc_memory}, memory_after_drop: {memory_after_drop}, vectors_mem_mb: {vectors_mem_mb}")

    # No operations on a dropped index are allowed
    env.expect('FT.INFO', DEFAULT_INDEX_NAME).error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")
    query = create_random_np_array_typed(dim, 'FLOAT32')
    env.expect('FT.SEARCH', 'idx', f'*=>[KNN 1 @{DEFAULT_FIELD_NAME} $vec_param]', 'PARAMS', 2, 'vec_param',
               query.tobytes(), 'NOCONTENT').error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")

@skip(cluster=True)
def test_drop_index_during_query():
    env = Env(moduleArgs='DEFAULT_DIALECT 2 WORKERS 1')
    dim = 2
    data_type = 'FLOAT32'
    training_threshold = DEFAULT_BLOCK_SIZE
    k = 10
    set_up_database_with_vectors(env, dim, num_docs=training_threshold, index_name=DEFAULT_INDEX_NAME, datatype=data_type, alg='SVS-VAMANA')
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertEqual(index_info(env, DEFAULT_INDEX_NAME)['num_docs'], training_threshold)

    query = create_random_np_array_typed(dim, 'FLOAT32')
    query_cmd = ['FT.SEARCH', DEFAULT_INDEX_NAME, f'*=>[KNN {k} @{DEFAULT_FIELD_NAME} $vec_param]', 'PARAMS', 2, 'vec_param', query.tobytes(), 'NOCONTENT']

    query_result = []
    # Build threads
    t_query = threading.Thread(
        target=call_and_store,
        args=(runDebugQueryCommandPauseBeforeRPAfterN,
              (env, query_cmd, 'Metrics Applier', 2),
              query_result),
        daemon=True
    )

    # Start the query and the pause-check in parallel
    t_query.start()

    while getIsRPPaused(env) != 1:
        time.sleep(0.1)

    # drop the index while query is running
    env.expect('FT.DROPINDEX', DEFAULT_INDEX_NAME).ok()

    env.expect('FT.INFO', DEFAULT_INDEX_NAME).error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")
    env.expect(*query_cmd).error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")
    # Resume the query
    setPauseRPResume(env)
    t_query.join()
    env.assertEqual(query_result[0][0], k)

    env.expect('FT.INFO', DEFAULT_INDEX_NAME).error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")
    env.expect(*query_cmd).error().contains(f"SEARCH_INDEX_NOT_FOUND Index not found")

def gc_test_common(env, num_workers, compression_types):
    dim = 28
    data_type = 'FLOAT32'
    training_threshold = DEFAULT_BLOCK_SIZE

    for compression_type in compression_types:
        compression_params = None
        if compression_type != 'NO_COMPRESSION':
            compression_params = ['COMPRESSION', compression_type, 'TRAINING_THRESHOLD', training_threshold]
        message_prefix = f"compression_params: {compression_params}"

        # SVS hands dataset memory back a whole block at a time, and
        # `svs::data::SimpleData::resize` keeps one empty block when it shrinks
        # (VectorSimilarity #980). So "GC returned memory" is only observable once a deletion
        # frees two blocks: three blocks in and two deleted is the cheapest sizing that does,
        # leaving a block of live vectors. At one block -- the sizing this test used before
        # #980 -- nothing measurable is ever freed, however many vectors are deleted.
        #
        # Only one variant pays for that. Block retention is a property of the SVS dataset, not
        # of the compression applied to it, so testing it once is enough, and the coverage lane
        # runs this instrumented: three blocks across every variant timed out there.
        checks_memory_release = compression_type == 'NO_COMPRESSION'
        index_size = (3 if checks_memory_release else 1) * DEFAULT_BLOCK_SIZE * env.shardsCount
        vecs_to_delete = (2 * DEFAULT_BLOCK_SIZE * env.shardsCount if checks_memory_release
                          else DEFAULT_BLOCK_SIZE * env.shardsCount - 24)
        set_up_database_with_vectors(env, dim, num_docs=index_size, index_name=DEFAULT_INDEX_NAME, datatype=data_type, alg='SVS-VAMANA', additional_vec_params=compression_params)
        wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME, message=message_prefix)

        tiered_backend_debug_info = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)

        env.assertGreaterEqual(tiered_backend_debug_info['INDEX_SIZE'], DEFAULT_BLOCK_SIZE, message=f"{message_prefix}")

        size_before = tiered_backend_debug_info['INDEX_SIZE']
        label_count_before = tiered_backend_debug_info['INDEX_LABEL_COUNT']

        # Phase 1: Delete some vectors
        for i in range (vecs_to_delete):
            env.execute_command('DEL', f'{DEFAULT_DOC_NAME_PREFIX}{i + 1}')

        # Verify that the number of marked deleted vectors is as expected
        tiered_backend_debug_info = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
        env.assertEqual(tiered_backend_debug_info['NUMBER_OF_MARKED_DELETED'],
                        vecs_to_delete,
                        message=f"{message_prefix}: size_before: {size_before}")

        # Fine-grained SVS consolidation may reclaim deleted labels while the deletes are still
        # being processed, so memory can already change before the full GC below.
        after_del_memory = get_vecsim_memory(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)

        # Index size should reflect the number vectors + marked deleted
        size_after = tiered_backend_debug_info['INDEX_SIZE']
        env.assertEqual(size_after, size_before, message=f"{message_prefix}")

        # Labels count should reflect the number of valid vectors
        label_count_after = tiered_backend_debug_info['INDEX_LABEL_COUNT']
        env.assertEqual(label_count_after, label_count_before - vecs_to_delete, message=f"{message_prefix}: labels_count_before: {label_count_before}, vecs_to_delete: {vecs_to_delete}")

        # Phase 2: Force garbage collection to reclaim memory
        if num_workers > 0:
            # With workers: GC jobs should be scheduled to the thread pool
            env.expect(debug_cmd(), 'WORKERS', 'PAUSE').ok()
            workers_stats_before_gc = getWorkersThpoolStats(env)
            forceInvokeGC(env, DEFAULT_INDEX_NAME)
            cur_workers_stats = getWorkersThpoolStats(env)

            # The full GC adds one job per worker after any fine-grained consolidation jobs that
            # were already queued by the deletes.
            expected_pending_jobs = workers_stats_before_gc['lowPriorityPendingJobs'] + num_workers
            env.assertEqual(cur_workers_stats['lowPriorityPendingJobs'], expected_pending_jobs,
                            message=f"{message_prefix}: {cur_workers_stats}")
            env.expect(debug_cmd(), 'WORKERS', 'RESUME').ok()
            env.expect(debug_cmd(), 'WORKERS', 'DRAIN').ok()
        else:
            # Without workers: GC should complete in place without using the thread pool
            workers_stats_before = getWorkersThpoolStats(env)
            forceInvokeGC(env, DEFAULT_INDEX_NAME)
            workers_stats_after = getWorkersThpoolStats(env)

            # Verify that no jobs were added to the thread pool (GC completed in place)
            env.assertEqual(workers_stats_before['totalPendingJobs'], 0, message=f"{message_prefix}")
            env.assertEqual(workers_stats_after['totalPendingJobs'], 0, message=f"{message_prefix}")
            env.assertEqual(workers_stats_before['highPriorityPendingJobs'], 0, message=f"{message_prefix}")
            env.assertEqual(workers_stats_after['highPriorityPendingJobs'], 0, message=f"{message_prefix}")
            env.assertEqual(workers_stats_before['lowPriorityPendingJobs'], 0, message=f"{message_prefix}")
            env.assertEqual(workers_stats_after['lowPriorityPendingJobs'], 0, message=f"{message_prefix}")

        tiered_backend_debug_info = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)

        # Verify that the number of marked deleted vectors is as expected
        env.assertEqual(tiered_backend_debug_info['NUMBER_OF_MARKED_DELETED'], 0, message=f"{message_prefix}")

        # Memory should decrease -- only where the deletion freed whole blocks; see above.
        if checks_memory_release:
            after_gc_memory = get_vecsim_memory(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
            env.assertLess(after_gc_memory, after_del_memory, message=f"{message_prefix}")

        # Index size should be updated
        size_after = tiered_backend_debug_info['INDEX_SIZE']
        env.assertEqual(size_after, size_before - vecs_to_delete, message=f"{message_prefix}: size_before: {size_before}, vecs_to_delete: {vecs_to_delete}")

        # Labels count should reflect the number of valid vectors
        label_count_after = tiered_backend_debug_info['INDEX_LABEL_COUNT']
        env.assertEqual(label_count_after, label_count_before - vecs_to_delete, message=f"{message_prefix}")

        env.execute_command('FLUSHALL')

def _gc_compressed_types():
    return ['LVQ8'] + (['LeanVec4x8'] if is_intel_opt_enabled() else [])

@skip(cluster=True)
def test_gc():
    num_workers = 2
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {num_workers}'
                         f' _FREE_RESOURCE_ON_THREAD FALSE', redisConfigFile=thread_gc_conf(run_interval=1000000, clean_threshold=0))
    gc_test_common(env, num_workers, ['NO_COMPRESSION'] + _gc_compressed_types())

# Split from the compressed variants (MOD-15571 precedent in test_vecsim.py): with no workers, GC
# runs synchronously on the calling thread rather than handed to the thread pool, and the
# NO_COMPRESSION variant alone pays for the 3-block sizing `checks_memory_release` needs (see
# above). Under coverage instrumentation, that no longer fits in the same per-test timeout as the
# compressed variants below.
@skip(cluster=True)
def test_gc_no_workers():
    num_workers = 0
    # No maintenance workers either, so GC runs in place.
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {num_workers}'
                         f' _FREE_RESOURCE_ON_THREAD FALSE', redisConfigFile=redis_config_file({'search-min-maintenance-workers': 0, **thread_gc_settings(run_interval=1000000, clean_threshold=0)}))
    gc_test_common(env, num_workers, ['NO_COMPRESSION'])

@skip(cluster=True)
def test_gc_maintenance_worker():
    # At the default WORKERS 0 GC jobs go to the single maintenance worker.
    env = Env(moduleArgs='DEFAULT_DIALECT 2 WORKERS 0'
                         ' _FREE_RESOURCE_ON_THREAD FALSE', redisConfigFile=thread_gc_conf(run_interval=1000000, clean_threshold=0))
    gc_test_common(env, 1, ['NO_COMPRESSION'])

@skip(cluster=True)
def test_gc_no_workers_compressed():
    num_workers = 0
    # No maintenance workers either, so GC runs in place.
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {num_workers}'
                         f' _FREE_RESOURCE_ON_THREAD FALSE', redisConfigFile=redis_config_file({'search-min-maintenance-workers': 0, **thread_gc_settings(run_interval=1000000, clean_threshold=0)}))
    gc_test_common(env, num_workers, _gc_compressed_types())

@skip(cluster=True)
def test_resize_workers_during_pending_svs_jobs():
    """WORKERS shrink while SVS update jobs are queued behind blocked queries.

    Uses SYNC_POINT to block all worker threads on queries, then adds vectors
    (SVS update jobs queue behind the blocked queries), then shrinks WORKERS
    (allowed because the queue is RUNNING, not PAUSED). On signal, queries
    release, workers resume, and the SVS jobs execute with the resized pool.

    Uses BeforeSpecLock (not BeforeFirstRead) so that blocked workers do NOT
    hold the spec read lock — this allows the main thread to acquire the spec
    write lock for HSET / indexing without deadlocking.
    """
    initial_workers = 4
    final_workers = 2
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {initial_workers}')
    skipIfNoEnableAssert(env)
    training_threshold = DEFAULT_BLOCK_SIZE
    dim = 2
    sync_point = 'BeforeSpecLock'

    # Train the index and add a text field for query blocking
    create_vector_index(env, dim, alg='SVS-vamana', additional_schema_args=['t', 'TEXT'])

    populate_with_vectors(env, dim=dim, num_docs=training_threshold, datatype='FLOAT32')
    # Add a text value so FT.SEARCH t:hello has something to find
    env.execute_command('HSET', 'doc1', 't', 'hello')
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME,
                                message="training")

    backend_info = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertEqual(backend_info['NUM_THREADS'], initial_workers, message="after training")

    # ARM the sync point — queries will block at BeforeSpecLock (no lock held)
    env.expect(debug_cmd(), 'SYNC_POINT', 'CLEAR').ok()
    env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point).ok()

    # Fire initial_workers queries from separate connections to block all workers
    query_threads = []
    for _ in range(initial_workers):
        conn = env.getConnection()
        results, errors = [], []
        t = threading.Thread(
            target=lambda c, r, e: r.append(c.execute_command('FT.SEARCH', DEFAULT_INDEX_NAME, '*', 'NOCONTENT', 'LIMIT', '0', '0')),
            args=(conn, results, errors),
            daemon=True
        )
        query_threads.append(t)
        t.start()

    # Wait until all workers are blocked at the sync point.
    # Each blocked query is a job in progress, so numJobsInProgress == initial_workers
    # means all workers are occupied and stuck.
    wait_for_condition(
        lambda: (getWorkersThpoolStats(env)['numJobsInProgress'] == initial_workers, {}),
        'Timeout waiting for all workers to reach sync point')

    # All workers are now blocked on queries (without holding spec lock).
    # Add vectors — SVS update jobs are created (beginScheduledJob snapshots
    # pool=4) and queued behind the blocked queries.
    populate_with_vectors(env, dim=dim, num_docs=training_threshold,
                          datatype='FLOAT32', initial_doc_id=training_threshold + 1)

    # Shrink workers. Queue is RUNNING (not PAUSED), so this succeeds.
    # VecSim_UpdateThreadPoolSize(2) is called — but since SVS scheduled jobs
    # are pending (beginScheduledJob was called), the SVS pool shrink is DEFERRED
    # until endScheduledJob fires.
    env.execute_command(config_cmd(), 'SET', 'WORKERS', final_workers)

    # Release all blocked queries
    env.expect(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point).ok()

    # Wait for queries to finish
    for t in query_threads:
        t.join(timeout=30)

    # Wait for SVS background indexing to complete
    wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME,
                                message="after resize and signal")

    # Pool size should reflect the new worker count (deferred resize applied)
    backend_info = get_tiered_backend_debug_info(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)
    env.assertEqual(backend_info['NUM_THREADS'], final_workers,
                    message="NUM_THREADS should match final workers")

    # Verify search still works
    query = create_random_np_array_typed(dim, 'FLOAT32')
    res = env.execute_command('FT.SEARCH', DEFAULT_INDEX_NAME,
                              f'*=>[KNN 10 @{DEFAULT_FIELD_NAME} $vec_param]',
                              'PARAMS', 2, 'vec_param', query.tobytes(), 'NOCONTENT')
    env.assertEqual(res[0], 10, message="KNN search should return results after resize")

@skip(cluster=True)
def test_multiple_svs_indexes_share_pool():
    """Two SVS indexes share the same SVS thread pool. Both see the same
    pool size and both complete operations after a WORKERS resize."""
    initial_workers = 4
    final_workers = 2
    env = Env(moduleArgs=f'DEFAULT_DIALECT 2 WORKERS {initial_workers}')
    training_threshold = DEFAULT_BLOCK_SIZE
    dim = 2
    idx1, idx2 = 'idx1', 'idx2'
    field = DEFAULT_FIELD_NAME

    # Create two SVS indexes on the same field (both index the same docs)
    create_vector_index(env, dim, index_name=idx1, field_name=field, alg='SVS-VAMANA')
    create_vector_index(env, dim, index_name=idx2, field_name=field, alg='SVS-VAMANA')

    # Populate past training threshold
    populate_with_vectors(env, training_threshold, dim, field_name=field)

    for idx in [idx1, idx2]:
        wait_for_background_indexing(env, idx, field, message=f"{idx} training")

    # Both should report initial pool size
    for idx in [idx1, idx2]:
        info = get_tiered_backend_debug_info(env, idx, field)
        env.assertEqual(info['NUM_THREADS'], initial_workers,
                        message=f"{idx} NUM_THREADS before resize")

    # Resize workers
    env.execute_command(config_cmd(), 'SET', 'WORKERS', final_workers)

    # Both should immediately see the new pool size
    for idx in [idx1, idx2]:
        info = get_tiered_backend_debug_info(env, idx, field)
        env.assertEqual(info['NUM_THREADS'], final_workers,
                        message=f"{idx} NUM_THREADS after resize")

    # Trigger update jobs on both indexes
    populate_with_vectors(env, training_threshold, dim, field_name=field,
                          initial_doc_id=training_threshold + 1)

    for idx in [idx1, idx2]:
        wait_for_background_indexing(env, idx, field, message=f"{idx} after resize")

    # Both indexes should still report the resized pool
    for idx in [idx1, idx2]:
        info = get_tiered_backend_debug_info(env, idx, field)
        env.assertEqual(info['NUM_THREADS'], final_workers,
                        message=f"{idx} NUM_THREADS after update")

    # Verify search works on both
    query = create_random_np_array_typed(dim, 'FLOAT32')
    for idx in [idx1, idx2]:
        res = env.execute_command('FT.SEARCH', idx,
                                  f'*=>[KNN 10 @{field} $vec_param]',
                                  'PARAMS', 2, 'vec_param', query.tobytes(), 'NOCONTENT')
        env.assertEqual(res[0], 10, message=f"{idx} KNN search should return results")


# --- Deleting docs while a transfer into the SVS-VAMANA backend index runs (MOD-13168) --------

# WORKERS 2 is load-bearing: with no worker threads the tiered index indexes in place, and there
# is no background transfer to race with. Periodic fork GC is disabled, as in the sibling SVS
# tests that read NUMBER_OF_MARKED_DELETED, so it cannot compact the backend under the assertions.
_RACE_MODULE_ARGS = 'DEFAULT_DIALECT 2 WORKERS 2'
_RACE_DIM = 32
_RACE_K = 10
# A margin, not a proof: whether a resumed worker actually reaches any of these vectors before
# they are deleted is not guaranteed or asserted - only the index's final correctness is.
_RACE_DELETES = 100


class _DocSet:
    """Docs of `vectors_per_doc` random vectors each, added in consecutive groups. Keeps the first
    doc of each group, to query with, and tracks which docs were deleted."""

    def __init__(self, env, vectors_per_doc, on_json):
        self.conn = getConnectionByEnv(env)
        self.vectors_per_doc = vectors_per_doc
        self.on_json = on_json
        self.group_vectors = {}     # first doc id of a group -> that doc's first vector
        self.deleted = set()
        self.total = 0

    def add(self, count):
        """Add a group of `count` docs after the last one, and return the first one's id."""
        assert count > 0
        first_doc_id = self.total + 1
        p = self.conn.pipeline(transaction=False)
        for doc_id in range(first_doc_id, first_doc_id + count):
            vectors = [create_random_np_array_typed(_RACE_DIM) for _ in range(self.vectors_per_doc)]
            if doc_id == first_doc_id:
                self.group_vectors[doc_id] = vectors[0]
            if self.on_json:
                p.execute_command('JSON.SET', self.name(doc_id), '.',
                                  json.dumps({'vecs': [vector.tolist() for vector in vectors]}))
            else:
                p.execute_command('HSET', self.name(doc_id), DEFAULT_FIELD_NAME, vectors[0].tobytes())
        p.execute()
        self.total += count
        return first_doc_id

    def delete(self, first_doc_id, count):
        """Delete `count` docs, deliberately one round trip each - see `_RACE_DELETES`."""
        for doc_id in range(first_doc_id, first_doc_id + count):
            self.conn.execute_command('DEL', self.name(doc_id))
            self.deleted.add(self.name(doc_id))

    @property
    def live(self):
        return self.total - len(self.deleted)

    @staticmethod
    def name(doc_id):
        return f'{DEFAULT_DOC_NAME_PREFIX}{doc_id}'


def _delete_docs_racing_transfers(env, vectors_per_doc, on_json):
    """Delete docs while a transfer of the SVS-VAMANA frontend into the backend index is pending
    and while it runs: phase 1 against the training of an empty backend, phase 2 against an update
    of the trained one. Each phase pauses the workers, so that crossing the threshold schedules the
    transfer without running it, deletes while it is pending, then resumes and deletes more."""
    threshold = DEFAULT_BLOCK_SIZE      # in vectors, for both the training and the update
    docs_per_threshold = threshold // vectors_per_doc + 1
    # Compression is what makes a transfer start with a training phase. Where the Intel
    # optimizations are unavailable VecSim substitutes GlobalSQ8, which goes through the same
    # phases. SEARCH_WINDOW_SIZE is raised above `k` because the backend keeps the deleted entries
    # marked rather than removed, and they are traversed but not returned: a `k`-wide beam would
    # often come back with fewer than `k` live docs on a correct index.
    params = ['TYPE', 'FLOAT32', 'DIM', _RACE_DIM, 'DISTANCE_METRIC', 'L2',
              'COMPRESSION', 'LeanVec4x8', 'TRAINING_THRESHOLD', threshold,
              'SEARCH_WINDOW_SIZE', 10 * _RACE_K]
    schema = ['$.vecs[*]', 'AS', DEFAULT_FIELD_NAME] if on_json else [DEFAULT_FIELD_NAME]
    env.expect('FT.CREATE', DEFAULT_INDEX_NAME, *(['ON', 'JSON'] if on_json else []),
               'SCHEMA', *schema, 'VECTOR', 'SVS-VAMANA', len(params), *params).ok()
    docs = _DocSet(env, vectors_per_doc, on_json)

    def settle_and_verify(phase, deleted_probes):
        env.assertEqual(index_info(env, DEFAULT_INDEX_NAME)['num_docs'], docs.live,
                        message=f'{phase}, transfer in progress')
        wait_for_background_indexing(env, DEFAULT_INDEX_NAME, DEFAULT_FIELD_NAME)

        env.assertEqual(index_info(env, DEFAULT_INDEX_NAME)['num_docs'], docs.live,
                        message=f'{phase}, transfer done')
        assert_svs_tiered_state(env, docs.live, vectors_per_doc, message=phase)
        # Query with each deleted group leader's own vector, so that an entry left behind for it
        # ranks as high as the graph search can reach it.
        for doc_id in deleted_probes:
            assert_knn_page_live(env, _RACE_K, docs.group_vectors[doc_id], docs.deleted,
                                 message=phase)

    # Phase 1: crossing the training threshold schedules the training of the empty backend index.
    with paused_workers(env):
        pending_deletes = docs.add(10)
        racing_deletes = docs.add(_RACE_DELETES)
        backend_deletes = docs.add(30)      # deleted in phase 2, out of the trained backend
        docs.add(docs_per_threshold - docs.total)   # fill the frontend past the threshold

        # The training cannot run while the workers are paused, so these deletions are guaranteed
        # to happen with a transfer of their vectors pending.
        assert_transfer_pending(env, message='phase 1, training pending')
        docs.delete(pending_deletes, 10)

    # The training is running now: a doc deleted from the batch being transferred has to be removed
    # from the backend once the transfer puts it there, which is what the deletions journal is for.
    # A flow test cannot pin down an interleaving inside the job - only the final state is checked.
    flat_buffer_deletes = docs.add(10)      # inserted, then deleted, after the transfer started
    docs.delete(racing_deletes, _RACE_DELETES)
    docs.delete(flat_buffer_deletes, 10)

    probes = [pending_deletes, racing_deletes, flat_buffer_deletes]
    settle_and_verify('phase 1', probes)

    # Phase 2: the backend index is trained and populated now, so the next batch schedules an
    # update of it rather than a training.
    with paused_workers(env):
        update_deletes = docs.add(_RACE_DELETES)
        docs.add(docs_per_threshold)

        # These docs were moved into the backend by phase 1's training, so deleting them now goes
        # through the backend while an update of that same index is pending.
        assert_transfer_pending(env, message='phase 2, update pending')
        docs.delete(backend_deletes, 30)

    # An update holds the main index lock exclusively for its whole batch, so these deletions block
    # on it rather than running alongside it - MOD-13168's own symptom - and land as it finishes.
    docs.delete(update_deletes, _RACE_DELETES)

    settle_and_verify('phase 2', probes + [backend_deletes, update_deletes])


@skip(cluster=True)
def test_delete_during_background_indexing():
    """Delete docs while a transfer into the SVS-VAMANA backend index is pending and while it
    runs, for a single-value vector field (MOD-13168, VectorSimilarity #903)."""
    _delete_docs_racing_transfers(Env(moduleArgs=_RACE_MODULE_ARGS, redisConfigFile=thread_gc_conf(run_interval=1000000)),
                                  vectors_per_doc=1, on_json=False)


@skip(cluster=True, no_json=True)
def test_delete_during_background_indexing_multi_value():
    """Same as `test_delete_during_background_indexing` for a multi-value JSON vector field:
    deleting a doc has to delete all of its vectors, also when the deletion races a transfer."""
    _delete_docs_racing_transfers(Env(moduleArgs=_RACE_MODULE_ARGS, redisConfigFile=thread_gc_conf(run_interval=1000000)),
                                  vectors_per_doc=5, on_json=True)


@skip(cluster=True)
def test_reject_non_finite_vector(env):
    """SVS-VAMANA rejects a vector with a NaN or infinite element, like FLAT and HNSW."""
    conn = getConnectionByEnv(env)
    for data_type in VECSIM_SVS_DATA_TYPES:
        idx = f'idx_{data_type}'
        prefix = f'{data_type}:'
        env.expect('FT.CREATE', idx, 'PREFIX', '1', prefix, 'SCHEMA', 'v', 'VECTOR', 'SVS-VAMANA',
                   '6', 'TYPE', data_type, 'DIM', '4', 'DISTANCE_METRIC', 'L2').ok()
        conn.execute_command('HSET', f'{prefix}ok', 'v',
                             create_np_array_typed([1, 2, 3, 4], data_type).tobytes())
        conn.execute_command('HSET', f'{prefix}nan', 'v',
                             create_np_array_typed([1, np.nan, 3, 4], data_type).tobytes())
        env.assertEqual(index_info(env, idx)['num_docs'], 1, message=data_type)
        env.assertEqual(index_errors(env, idx)['last indexing error'],
                        'SEARCH_QUERY_BAD Could not add vector: vector contains a NaN or '
                        'infinite value', message=data_type)
