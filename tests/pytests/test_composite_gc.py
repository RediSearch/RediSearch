# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for the garbage collection of a COMPOSITE field, under both GC policies.

The policy is load-time, so each test runs once per policy, on a server loaded with it. On a
cluster, each shard indexes and collects its own documents, so the field's counts are checked shard
by shard: the coordinator's FT.INFO shows one shard's attributes.
"""

import contextlib
import json

from common import *

# `$.obs[*] AS obs COMPOSITE 3`: the key is (metric, period, value), in this order.
OBS = ['$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
       '$.metric', 'AS', 'metric', 'TAG',
       '$.period', 'AS', 'period', 'TAG',
       '$.value', 'AS', 'value', 'NUMERIC']

METRICS = ['m0', 'm1', 'm2']
PERIODS = ['p0', 'p1', 'p2', 'p3', 'p4']


def policy_env(policy):
    if policy == 'THREAD':
        return Env(moduleArgs='GC_POLICY THREAD', redisConfigFile=thread_gc_conf(clean_threshold=0))
    return Env(moduleArgs='GC_POLICY FORK')


@contextlib.contextmanager
def unstable_features(env):
    """The flag on for the block, and put back after it: the server may be shared."""
    before = env.cmd('CONFIG', 'GET', 'search-enable-unstable-features')[1]
    run_command_on_all_shards(env, 'CONFIG', 'SET', 'search-enable-unstable-features', 'yes')
    try:
        yield
    finally:
        run_command_on_all_shards(env, 'CONFIG', 'SET', 'search-enable-unstable-features', before)


def records_of(doc):
    """The records document `doc` holds, as `(metric, period, value)`: all of one metric, so
    that the documents of a metric are the leaves of a range of the tree."""
    metric = METRICS[doc % 3]
    # Many distinct values, so that the tree splits into several leaves.
    return [(metric, PERIODS[(doc + k) % 5], (doc * 7 + k * 13) % 997) for k in range(2)]


def put(conn, doc, records):
    conn.execute_command('JSON.SET', f'doc:{doc}', '$', json.dumps({
        'n': doc,
        'obs': [{'metric': m, 'period': p, 'value': v} for m, p, v in records]}))


def create(env, idx='idx', extra=()):
    env.expect('FT.CREATE', idx, 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *extra, *OBS).ok()


def load(env, docs, idx='idx', extra=()):
    """Create the index and put `docs` documents. Returns the model: document to records."""
    conn = getConnectionByEnv(env)
    create(env, idx, extra)
    model = {}
    pipe = conn.pipeline(transaction=False)
    for doc in range(docs):
        model[doc] = records_of(doc)
        pipe.execute_command('JSON.SET', f'doc:{doc}', '$', json.dumps({
            'n': doc,
            'obs': [{'metric': m, 'period': p, 'value': v} for m, p, v in model[doc]]}))
    pipe.execute()
    return model


def shard_counts(env, conn, idx='idx'):
    """`(records, distinct_prefixes, memory, distinct metrics, distinct periods)` of the field on
    the shard `conn` is to."""
    if env.isCluster():
        # FT.INFO on a shard is the coordinator's; the shard's own is internal.
        conn.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
        info = to_dict(conn.execute_command('_FT.INFO', idx))
    else:
        info = to_dict(conn.execute_command('FT.INFO', idx))
    field = next(to_dict(a) for a in info['attributes'] if to_dict(a)['type'] == 'COMPOSITE')
    attributes = [to_dict(a) for a in field['composite_attributes']]
    return (int(field['records']), int(field['distinct_prefixes']), int(field['memory']),
            int(attributes[0]['distinct_values']), int(attributes[1]['distinct_values']))


def counts(env, idx='idx'):
    """The field's counts on each shard."""
    return [shard_counts(env, conn, idx) for conn in env.getOSSMasterNodesConnectionList()]


def total(counts):
    """`(records, memory)` over every shard: the counts that add up across shards."""
    return sum(c[0] for c in counts), sum(c[2] for c in counts)


def without_memory(counts):
    return [c[:2] + c[3:] for c in counts]


def search(env, query, idx='idx'):
    res = env.cmd('FT.SEARCH', idx, query, 'NOCONTENT', 'LIMIT', 0, 10000, 'DIALECT', 2)
    env.assertEqual(res[0], len(res) - 1, message=res)
    return sorted(res[1:])


def expected_keys(model, metric, period, low, high):
    return sorted(f'doc:{doc}' for doc, records in model.items()
                  if any(m == metric and p == period and low <= v <= high
                         for m, p, v in records))


def check_queries(env, model):
    for metric in METRICS:
        for period in PERIODS:
            env.assertEqual(search(env, f'@obs[{metric}][{period}]:[100 600]'),
                            expected_keys(model, metric, period, 100, 600),
                            message=f'{metric} {period}')
    env.assertEqual(search(env, '@obs[gone][p0]:[-inf +inf]'), [])


def model_counts(model):
    records = sum(len(r) for r in model.values())
    prefixes = {(m, p) for r in model.values() for m, p, _ in r}
    metrics = {m for r in model.values() for m, _, _ in r}
    periods = {p for r in model.values() for _, p, _ in r}
    return records, len(prefixes), len(metrics), len(periods)


def check_counts(env, model, idx='idx'):
    """Each shard counts what the documents of `model` it holds have."""
    held = set()
    for conn in env.getOSSMasterNodesConnectionList():
        docs = {int(key.split(':')[1]) for key in conn.execute_command('KEYS', 'doc:*')}
        held |= docs
        got = shard_counts(env, conn, idx)
        env.assertEqual((got[0], got[1], got[3], got[4]),
                        model_counts({doc: model[doc] for doc in docs}))
    env.assertEqual(held, set(model))


def churn(env, model, docs):
    """Delete the documents whose metric is `m0`, and some others, update some more."""
    conn = getConnectionByEnv(env)
    for doc in range(docs):
        if doc % 3 == 0 or doc % 10 == 1:
            conn.execute_command('JSON.DEL', f'doc:{doc}')
            del model[doc]
        elif doc % 7 == 0:
            # One record, under a metric that did not exist before.
            model[doc] = [('fresh', 'p0', doc)]
            put(conn, doc, model[doc])


def collectsDeletedAndUpdatedDocuments(env):
    docs = 600
    model = load(env, docs)
    before_gc_model = dict(model)
    check_counts(env, before_gc_model)
    churn(env, model, docs)

    # Until collected, the records stay, tombstones the document table hides.
    full = total(counts(env))
    env.assertEqual(full[0], sum(len(r) for r in before_gc_model.values()) + len(
        [d for d in before_gc_model if d % 7 == 0 and d % 3 != 0 and d % 10 != 1]))
    check_queries(env, model)

    forceInvokeGCOnAllShards(env, 'idx')

    check_counts(env, model)
    after = counts(env)
    env.assertLess(total(after)[0], full[0])
    env.assertLess(total(after)[1], full[1], message='the field reports less memory')
    env.assertEqual(int(index_info(env)['num_records']), total(after)[0])
    check_queries(env, model)

    # What is left is what a new index over the same documents holds.
    create(env, 'fresh')
    waitForIndex(env, 'fresh')
    env.assertEqual(without_memory(counts(env, 'fresh')), without_memory(after))

    # A second collection finds nothing.
    forceInvokeGCOnAllShards(env, 'idx')
    env.assertEqual(counts(env), after)


def testCollectsDeletedAndUpdatedDocumentsFork():
    env = policy_env('FORK')
    with unstable_features(env):
        collectsDeletedAndUpdatedDocuments(env)


def testCollectsDeletedAndUpdatedDocumentsThread():
    env = policy_env('THREAD')
    with unstable_features(env):
        collectsDeletedAndUpdatedDocuments(env)


def aValueThatLostItsRecordsComesBack(env):
    conn = getConnectionByEnv(env)
    create(env)
    put(conn, 1, [('a', 'x', 1), ('b', 'x', 2)])
    put(conn, 2, [('a', 'x', 3)])
    env.assertEqual(search(env, '@obs[a][x]:[0 10]'), ['doc:1', 'doc:2'])
    conn.execute_command('JSON.DEL', 'doc:1')
    conn.execute_command('JSON.DEL', 'doc:2')

    forceInvokeGCOnAllShards(env, 'idx')

    # Everything is collected, and no series or value is counted any more.
    check_counts(env, {})
    env.assertEqual(search(env, '@obs[a][x]:[0 10]'), [])
    env.assertEqual(int(index_info(env)['num_records']), 0)

    # The values come back, and every query finds them.
    records = [('a', 'x', 5), ('c', 'y', 6)]
    put(conn, 3, records)
    env.assertEqual(search(env, '@obs[a][x]:[0 10]'), ['doc:3'])
    env.assertEqual(search(env, '@obs[c][y]:[0 10]'), ['doc:3'])
    env.assertEqual(search(env, '@obs[b][x]:[0 10]'), [])
    check_counts(env, {3: records})


def testAValueThatLostItsRecordsComesBackFork():
    env = policy_env('FORK')
    with unstable_features(env):
        aValueThatLostItsRecordsComesBack(env)


def testAValueThatLostItsRecordsComesBackThread():
    env = policy_env('THREAD')
    with unstable_features(env):
        aValueThatLostItsRecordsComesBack(env)


def aCursorOpenedBeforeACollectionFinishesAfterIt(env, structural):
    """`structural`: the documents of the other metrics go too, which empties the leaves they were
    in and makes the collection trim and compact the tree under the open cursor. A cursor
    then ends early, as one over a NUMERIC range does when its tree changes shape; without
    it, the cursor returns every document that is left."""
    docs = 600
    model = load(env, docs)
    query = '@obs[m2][p0]:[-inf +inf]'
    live = set(expected_keys(model, 'm2', 'p0', -1e9, 1e9))
    env.assertGreater(len(live), 20)

    res, cursor = env.cmd('FT.AGGREGATE', 'idx', query, 'LOAD', 1, '@__key',
                          'WITHCURSOR', 'COUNT', 5, 'DIALECT', 2)
    first = [row[1] for row in res[1:]]
    env.assertEqual(len(first), 5)

    conn = getConnectionByEnv(env)
    gone = {k for k in live - set(first) if int(k.split(':')[1]) % 4 == 0}
    if structural:
        gone |= {f'doc:{d}' for d in range(docs) if d % 3 != 2}
    for key in gone:
        conn.execute_command('JSON.DEL', key)
    before = total(counts(env))

    forceInvokeGCOnAllShards(env, 'idx')

    env.assertLess(total(counts(env))[0], before[0])
    rest = []
    while cursor:
        res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor, 'COUNT', 5)
        rest += [row[1] for row in res[1:]]
    env.assertEqual(len(rest), len(set(rest)), message='a document is returned once')
    env.assertEqual(set(rest) & gone, set(), message='nothing deleted is returned')
    env.assertEqual(set(rest) & set(first), set())
    env.assertEqual(set(rest) - live, set())
    if not structural:
        env.assertEqual(set(first) | set(rest), live - gone | set(first))
    # A new query sees every document that is left.
    env.assertEqual(search(env, query), sorted(live - gone))


def cursor_env(policy):
    """Not on a cluster: there, each shard sends the coordinator its first chunk of rows when the
    cursor opens, which holds all of this query's rows, so no reader is parked on a shard across
    the collection, and the deleted documents already sent are returned."""
    skipTest(cluster=True)
    return policy_env(policy)


def testACursorOpenedBeforeACollectionFinishesAfterItFork():
    env = cursor_env('FORK')
    with unstable_features(env):
        aCursorOpenedBeforeACollectionFinishesAfterIt(env, False)


def testACursorOpenedBeforeACollectionFinishesAfterItThread():
    env = cursor_env('THREAD')
    with unstable_features(env):
        aCursorOpenedBeforeACollectionFinishesAfterIt(env, False)


def testACursorSurvivesACollectionThatReshapesTheTreeFork():
    env = cursor_env('FORK')
    with unstable_features(env):
        aCursorOpenedBeforeACollectionFinishesAfterIt(env, True)


def testACursorSurvivesACollectionThatReshapesTheTreeThread():
    env = cursor_env('THREAD')
    with unstable_features(env):
        aCursorOpenedBeforeACollectionFinishesAfterIt(env, True)


def aNumericFieldIsCollectedAsBefore(env):
    docs = 400
    extra = ['$.n', 'AS', 'n', 'NUMERIC']
    model = load(env, docs, extra=extra)
    conn = getConnectionByEnv(env)
    for doc in range(0, docs, 2):
        conn.execute_command('JSON.DEL', f'doc:{doc}')
        del model[doc]
    live = sorted(f'doc:{d}' for d in model)

    forceInvokeGCOnAllShards(env, 'idx')

    # The NUMERIC field and the COMPOSITE one are collected in the same cycle, and each ends
    # with what a new index over the same documents holds.
    env.expect('FT.CREATE', 'fresh', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *extra, *OBS).ok()
    waitForIndex(env, 'fresh')
    env.assertEqual(index_info(env)['num_records'], index_info(env, 'fresh')['num_records'])
    env.assertEqual(without_memory(counts(env)), without_memory(counts(env, 'fresh')))
    env.assertEqual(search(env, '@n:[0 100000]'), live)
    check_counts(env, model)
    check_queries(env, model)


def testANumericFieldIsCollectedAsBeforeFork():
    env = policy_env('FORK')
    with unstable_features(env):
        aNumericFieldIsCollectedAsBefore(env)


def testANumericFieldIsCollectedAsBeforeThread():
    env = policy_env('THREAD')
    with unstable_features(env):
        aNumericFieldIsCollectedAsBefore(env)


def consecutiveCollectionsFollowTheDeletions(env):
    docs = 300
    model = load(env, docs)
    conn = getConnectionByEnv(env)
    for start in (0, 1, 2):
        for doc in range(start, docs, 10):
            if doc in model:
                conn.execute_command('JSON.DEL', f'doc:{doc}')
                del model[doc]
        forceInvokeGCOnAllShards(env, 'idx')
        check_counts(env, model)
        check_queries(env, model)


def testConsecutiveCollectionsFollowTheDeletionsFork():
    env = policy_env('FORK')
    with unstable_features(env):
        consecutiveCollectionsFollowTheDeletions(env)


def testConsecutiveCollectionsFollowTheDeletionsThread():
    env = policy_env('THREAD')
    with unstable_features(env):
        consecutiveCollectionsFollowTheDeletions(env)
