# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from includes import *
from common import (
    getConnectionByEnv,
    to_dict,
    debug_cmd,
    index_info,
    TimeLimit,
    create_random_np_array_typed,
    getWorkersThpoolStats,
)
import numpy as np
import time
from redis import exceptions as redis_exceptions

VECSIM_DISTANCE_METRICS = ['COSINE', 'L2', 'IP']

DEFAULT_BLOCK_SIZE = 1024
DEFAULT_INDEX_NAME = 'idx'
DEFAULT_FIELD_NAME = 'v'
DEFAULT_DOC_NAME_PREFIX = 'doc'

# @param additional_schema_args - additional arguments to pass to FT.CREATE beyond TYPE, DIM, DISTANCE_METRIC
def create_vector_index(env: Env, dim, index_name=DEFAULT_INDEX_NAME, field_name=DEFAULT_FIELD_NAME, datatype='FLOAT32', metric='L2',
                        alg='FLAT', additional_vec_params=None,
                        additional_schema_args=None, message='', depth=0):
    if additional_schema_args is None:
        additional_schema_args = []
    params = ['TYPE', datatype, 'DIM', dim, 'DISTANCE_METRIC', metric]
    if additional_vec_params is not None:
        params.extend(additional_vec_params)
    try:
        env.execute_command('FT.CREATE', index_name, 'SCHEMA',
                field_name, 'VECTOR', alg, len(params), *params,
                *additional_schema_args)
    except redis_exceptions.ResponseError as e:
        env.assertTrue(False, message=f"Failed to create index: '{index_name}', metric: {metric}, datatype: {datatype}, alg: {alg}, {message} with error: {e}", depth=depth+1)

# Will populate the database with hashes doc_name_prefix<doc_id> containing a single vector field
# @param ret_vec_offset - return the i-th vector that is indexed.
def populate_with_vectors(env, num_docs, dim, datatype='FLOAT32', field_name=DEFAULT_FIELD_NAME, initial_doc_id=1, doc_name_prefix=DEFAULT_DOC_NAME_PREFIX, normalize=False, ret_vec_offset=0):
    conn = getConnectionByEnv(env)
    p = conn.pipeline(transaction=False)
    ret = None
    for i in range(num_docs):
        vector = create_random_np_array_typed(dim, datatype, normalize=normalize)
        if i == ret_vec_offset:
            ret = vector
        p.execute_command('HSET', f'{doc_name_prefix}{initial_doc_id + i}', field_name, vector.tobytes())
    p.execute()

    return ret

def set_up_database_with_vectors(env: Env, dim, num_docs, index_name=DEFAULT_INDEX_NAME, field_name=DEFAULT_FIELD_NAME, datatype='FLOAT32', metric='L2', alg='FLAT', additional_vec_params=None, additional_schema_args=None):
    create_vector_index(env, dim=dim, metric=metric,
                        index_name=index_name,
                        field_name=field_name,
                        datatype=datatype,
                        alg=alg,
                        additional_vec_params=additional_vec_params,
                        additional_schema_args=additional_schema_args)

    populate_with_vectors(env, num_docs, dim, datatype, field_name)

def get_tiered_debug_info(env, index_name, field_name) -> dict:
    return to_dict(env.execute_command(debug_cmd(), "VECSIM_INFO", index_name, field_name))

def get_tiered_frontend_debug_info(env, index_name, field_name) -> dict:
    tiered_index_info = get_tiered_debug_info(env, index_name, field_name)
    return to_dict(tiered_index_info['FRONTEND_INDEX'])

def get_tiered_backend_debug_info(env, index_name, field_name) -> dict:
    tiered_index_info = get_tiered_debug_info(env, index_name, field_name)
    return to_dict(tiered_index_info['BACKEND_INDEX'])

def get_vecsim_memory(env, index_key, field_name):
    # Returns the vector-related memory in MB for a SINGLE field: the per-index
    # allocator (MEMORY) plus the process-wide VecSim shared memory (SHARED_MEMORY,
    # e.g. the shared SVS thread pool).
    #
    # NOTE: SHARED_MEMORY is process-wide, so it is included on every call. Do not
    # sum this across multiple vector fields of the same index/process — that would
    # count the shared term once per field. Compare per single field only (matching
    # how FT.INFO vector_index_sz_mb folds the shared term in exactly once).
    info = to_dict(env.cmd(debug_cmd(), "VECSIM_INFO", index_key, field_name))
    total = float(info["MEMORY"]) + float(info.get("SHARED_MEMORY", 0))
    return total / 0x100000

def get_vecsim_index_size(env, index_key, field_name):
    return int(to_dict(env.cmd(debug_cmd(), "VECSIM_INFO", index_key, field_name))["INDEX_SIZE"])

def get_redisearch_vector_index_memory(env, index_key):
    return float(index_info(env, index_key)["vector_index_sz_mb"])

def wait_for_background_indexing(env, index_name, field_name, message='', backend_index_size=None):
    # backend_index_size: when given, keep waiting until the backend (e.g. SVS) index sizes,
    # summed over all shards, equal it. "Trained" alone does not guarantee that every vector has
    # already been moved out of the flat buffer to the backend, so callers that query right after
    # loading can pass the number of vectors they inserted to make sure everything is flushed.
    index_sizes = [0] * env.shardsCount
    flat_index_sizes = [0] * env.shardsCount
    backend_index_sizes = [0] * env.shardsCount
    iter = 0
    is_trained = [False] * env.shardsCount
    index_state = f"iter: {iter}, index_sizes: {index_sizes}, flat_index_sizes: {flat_index_sizes}, backend_index_sizes: {backend_index_sizes}, is_trained: {is_trained}"

    try:
        with TimeLimit(250):
            while not all(is_trained) or (
                    backend_index_size is not None and sum(backend_index_sizes) != backend_index_size):
                # 'BACKGROUND_INDEXING' == 0 means training is done
                for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
                    tiered_info = get_tiered_debug_info(con, index_name, field_name)
                    is_trained[i] = tiered_info['BACKGROUND_INDEXING'] == 0
                    index_sizes[i] = tiered_info['INDEX_SIZE']
                    flat_index_sizes[i] = to_dict(tiered_info['FRONTEND_INDEX'])['INDEX_SIZE']
                    backend_index_sizes[i] = to_dict(tiered_info['BACKEND_INDEX'])['INDEX_SIZE']

                time.sleep(0.1)
                iter += 1
                index_state = f"iter: {iter}, index_sizes: {index_sizes}, flat_index_sizes: {flat_index_sizes}, backend_index_sizes: {backend_index_sizes}, is_trained: {is_trained}"
            # Drain workers to ensure all background job cleanup (including job object
            # deallocation from tracked memory) has completed before returning.
            for con in env.getOSSMasterNodesConnectionList():
                con.execute_command(debug_cmd(), 'WORKERS', 'DRAIN')
        for id, con in enumerate(env.getOSSMasterNodesConnectionList()):
            index_size = get_tiered_debug_info(con, index_name, field_name)['INDEX_SIZE']
            env.assertGreater(get_tiered_backend_debug_info(con, index_name, field_name)['INDEX_SIZE'], 0, message=f"wait_for_background_indexing: shard: {id}, index size: {index_size}" + message)
    except Exception as e:
        message = f"wait_for_background_indexing: {index_state}, {message})"
        raise Exception(f'Timeout: {message}')

# --- Tiered index transfers -------------------------------------------------------------------
# A tiered index buffers writes in a frontend (flat) index and moves them into the backend index
# in a background job - for SVS-VAMANA, a training one while the backend is still empty, and an
# update one afterwards. The helpers below assert the state around such a transfer, on a single
# shard, and default to the index and field the vecsim tests share.

def assert_transfer_pending(env, message='', index_name=DEFAULT_INDEX_NAME, field_name=DEFAULT_FIELD_NAME):
    """A transfer is scheduled but has not started - deterministic only with the workers paused.
    BACKGROUND_INDEXING conflates queued with running, hence the queued-job count beside it,
    which in turn assumes a single index and no fork GC."""
    info = get_tiered_debug_info(env, index_name, field_name)
    stats = getWorkersThpoolStats(env)
    env.assertEqual(info['BACKGROUND_INDEXING'], 1,
                    message=f"{message}: the index reports no pending update")
    env.assertGreater(stats['lowPriorityPendingJobs'], 0,
                      message=f"{message}: no queued job to be raced with: {stats}")

def assert_svs_tiered_state(env, expected_live_docs, vectors_per_doc=1, message='',
                            index_name=DEFAULT_INDEX_NAME, field_name=DEFAULT_FIELD_NAME):
    """The tiered index holds exactly the live docs' labels and all of their vectors. Call once
    settled and with periodic fork GC off - the tiered info and its two sub-index infos are read
    under separate locks. INDEX_LABEL_COUNT is the deduplicated union of both sub-indexes;
    summing their own counts would double count a doc whose vectors a transfer split between
    them."""
    info = get_tiered_debug_info(env, index_name, field_name)
    frontend, backend = to_dict(info['FRONTEND_INDEX']), to_dict(info['BACKEND_INDEX'])
    # One read, so the difference is consistent even if a GC did slip in.
    live_vectors = frontend['INDEX_SIZE'] + backend['INDEX_SIZE'] - backend['NUMBER_OF_MARKED_DELETED']
    ctx = (f"{message} | labels={info['INDEX_LABEL_COUNT']} live_vectors={live_vectors} "
           f"frontend={frontend['INDEX_SIZE']} backend={backend['INDEX_SIZE']} "
           f"backend_marked_deleted={backend['NUMBER_OF_MARKED_DELETED']}")
    env.assertEqual(info['INDEX_LABEL_COUNT'], expected_live_docs,
                    message=f"indexed labels != live docs: {ctx}")
    env.assertEqual(live_vectors, vectors_per_doc * expected_live_docs,
                    message=f"live vectors != vectors_per_doc * live docs: {ctx}")

def assert_knn_page_live(env, k, query_vec, deleted_docs, message='',
                         index_name=DEFAULT_INDEX_NAME, field_name=DEFAULT_FIELD_NAME):
    """A KNN query returns a full page of `k` distinct live docs. Which docs is deliberately not
    asserted: the graph is built concurrently, and a node can be unreachable from the entry point
    however wide the search window (MOD-18162). The count is what detects a leftover entry for a
    deleted doc - the pipeline drops results whose doc is gone from the doc table, so such an
    entry costs a result slot instead of showing up by name. Weaker than the label accounting in
    `assert_svs_tiered_state`, since an approximate search need not reach the leftover at all."""
    res = env.execute_command('FT.SEARCH', index_name, f'*=>[KNN {k} @{field_name} $vec]',
                              'PARAMS', 2, 'vec', query_vec.tobytes(), 'NOCONTENT', 'LIMIT', 0, k)
    returned = res[1:]
    env.assertEqual(res[0], k,
                    message=f"{message}: got {res[0]} of {k} results, so a deleted doc is "
                            f"probably still in the vector index, taking up a result slot: {res}")
    env.assertEqual(len(set(returned)), len(returned), message=f"{message}: duplicate docs: {res}")
    env.assertEqual(deleted_docs.intersection(returned), set(),
                    message=f"{message}: deleted docs were returned: {res}")


def log_unreachable_results(env, text_filter, k, query_data, dim, data_type, expected_res, actual_res,
                            doc_vector=None):
    """Print whether the docs a hybrid query should have returned, but did not, can be found some
    other way: exact search, unfiltered graph search, larger batches, or their own vector. This
    tells a lost document apart from a wrong BATCHES iteration. Index and field are 'idx' and 'v',
    as in execute_hybrid_query."""
    from common import create_np_array_typed

    def doc_ids(res):
        return [res[i] for i in range(1, len(res), 2)]

    def search(query, vec, limit):
        return doc_ids(env.cmd('FT.SEARCH', 'idx', query, 'SORTBY', '__v_score',
                               'PARAMS', 2, 'vec_param', vec.tobytes(),
                               'RETURN', 1, '__v_score', 'LIMIT', 0, limit))

    expected_ids, actual_ids = doc_ids(expected_res), doc_ids(actual_res)
    missing = [d for d in expected_ids if d not in actual_ids]
    unexpected = [d for d in actual_ids if d not in expected_ids]
    out = [f"returned {len(actual_ids)} docs; missing {len(missing)} of the {len(expected_ids)} expected: "
           f"{missing}; unexpected: {unexpected}"]

    probes = [
        ("exact search (ADHOC_BF)", f'({text_filter})=>[KNN {k} @v $vec_param HYBRID_POLICY ADHOC_BF]', k),
        ("unfiltered graph KNN", f'*=>[KNN {k} @v $vec_param]', k),
        ("BATCHES, BATCH_SIZE 1000", f'({text_filter})=>[KNN {k} @v $vec_param HYBRID_POLICY BATCHES BATCH_SIZE 1000]', k),
        (f"BATCHES, BATCH_SIZE 10, k={5 * k}", f'({text_filter})=>[KNN {5 * k} @v $vec_param HYBRID_POLICY BATCHES BATCH_SIZE 10]', 5 * k),
    ]
    for name, query, limit in probes:
        ids = search(query, query_data, limit)
        found = [d for d in missing if d in ids]
        out.append(f"{name}: finds {len(found)}/{len(missing)} of the missing docs; "
                   f"first {len(expected_ids)}: {ids[:len(expected_ids)]}")

    # Can the graph reach each missing doc from its own vector?
    not_found_by_own_vector = []
    for d in missing:
        own = doc_vector(d) if doc_vector else create_np_array_typed([int(d)] * dim, data_type)
        top = search('*=>[KNN 1 @v $vec_param]', own, 1)
        if top != [d]:
            not_found_by_own_vector.append((d, top))
    out.append(f"missing docs NOT found by their own vector (unfiltered KNN 1), as (doc, got): "
               f"{not_found_by_own_vector}")

    for i, con in enumerate(env.getOSSMasterNodesConnectionList()):
        tiered = get_tiered_debug_info(con, 'idx', 'v')
        backend = to_dict(tiered['BACKEND_INDEX'])
        out.append(f"shard {i}: index size {tiered['INDEX_SIZE']}, flat {to_dict(tiered['FRONTEND_INDEX'])['INDEX_SIZE']}, "
                   f"backend {backend['INDEX_SIZE']}, backend marked deleted {backend.get('NUMBER_OF_MARKED_DELETED')}")
    env.debugPrint("reachability of the missing docs:\n    " + "\n    ".join(out), force=True)


def assert_scored_page(env, reply, live, count, *, distance=None, radius=None, rtol=1e-4):
    """Validate a sorted RESP2 page with the distance first, without issuing another query."""
    ids = reply[1::2]
    env.assertEqual(len(reply), 1 + 2 * count)
    if radius is None:
        env.assertEqual(reply[0], count)
    env.assertEqual(len(set(ids)), len(ids), message=str(reply))
    previous = -np.inf
    for key, fields in zip(ids, reply[2::2]):
        env.assertTrue(key in live, message=f"Unexpected label {key}")
        score = float(fields[1])
        env.assertTrue(bool(np.isfinite(score) and previous <= score), message=str(reply))
        if radius is not None:
            env.assertLessEqual(score, radius)
        if distance is not None:
            env.assertTrue(bool(np.isclose(score, distance(key), rtol=rtol, atol=1e-6)),
                           message=f"Wrong distance for {key}: {score}")
        previous = score


def squared_l2(blob, query, data_type='FLOAT32'):
    """Compute squared L2 from the bytes actually indexed, including BF16 truncation."""
    def decode(raw):
        if data_type == 'BFLOAT16':
            return (np.frombuffer(raw, dtype=np.uint16).astype(np.uint32) << 16).view(np.float32)
        return np.frombuffer(raw, dtype=data_type.lower()).astype(np.float64)

    delta = decode(blob) - decode(query)
    return np.dot(delta, delta)
