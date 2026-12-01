# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Retiring a document, by an update, a delete or an expiry, only marks its ID gone. Its tuples
leave a NESTED field's index at the next garbage collection cycle, under both policies. Queries
are correct before that, because the result processor drops documents the table no longer holds."""

from common import *
from test_nested import create, ids, nested_attribute, put, set_unstable_features


def stats(env, records, paths):
    env.assertEqual(int(index_info(env)['num_records']), records)
    env.assertEqual(nested_attribute(env)['terminals'], paths)


def with_policy(policy, flow):
    """Run `flow` on a server using the GC `policy`, with the unstable features on."""
    env = Env(moduleArgs=f'GC_POLICY {policy}')
    restore = set_unstable_features(env, True)
    try:
        flow(env)
    finally:
        restore()


def retirement_flow(env):
    conn = getConnectionByEnv(env)
    create(env).ok()

    shared = {'color': 'red', 'size': 'M', 'price': 4}
    put(conn, 'doc:keep', [shared])
    put(conn, 'doc:change', [shared, {'color': 'blue', 'size': 'L', 'price': 8}])
    stats(env, 3, 2)

    for price in range(4):
        put(conn, 'doc:change', [{'color': 'green', 'size': 'L', 'price': price}])
    # Every version of doc:change but the last is retired and still in the index, but a query
    # sees only live documents.
    env.assertGreater(int(index_info(env)['num_records']), 2)
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:keep'])
    env.assertEqual(ids(env, '@items:( @color:{blue} )'), [])
    env.assertEqual(ids(env, '@items:( @price:[3 3] )'), ['doc:change'])
    env.assertEqual(ids(env, '@items:( @price:[0 2] )'), [])

    forceInvokeGC(env, 'idx')
    stats(env, 2, 2)
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:keep'])
    env.assertEqual(ids(env, '@items:( @price:[3 3] )'), ['doc:change'])

    conn.execute_command('DEL', 'doc:change')
    stats(env, 2, 2)
    env.assertEqual(ids(env, '@items:( @color:{green} )'), [])
    forceInvokeGC(env, 'idx')
    stats(env, 1, 1)

    conn.execute_command('PEXPIREAT', 'doc:keep', 1)
    forceInvokeGC(env, 'idx')
    stats(env, 0, 0)
    put(conn, 'doc:keep', [shared])
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:keep'])
    stats(env, 1, 1)


@skip(no_json=True, cluster=True)
def testTupleRetirementReclaimsRecordsAfterGcForkPolicy():
    with_policy('FORK', retirement_flow)


@skip(no_json=True, cluster=True)
def testTupleRetirementReclaimsRecordsAfterGcThreadPolicy():
    with_policy('THREAD', retirement_flow)


def large_flow(env):
    """Thousands of records, under a popular label and many sparse ones, split the field's tree into
    leaves the labels share."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    docs = 3000
    pipe = conn.pipeline(transaction=False)
    for n in range(docs):
        put(pipe, 'doc:%d' % n, [{'color': 'red', 'size': 'M', 'price': n % 700},
                                 {'color': 'c%d' % (n % 40), 'size': 'S', 'price': n}])
    pipe.execute()
    stats(env, 2 * docs, 41)

    doomed = [n for n in range(docs) if n % 10 == 3]
    for n in doomed:
        conn.execute_command('DEL', 'doc:%d' % n)
    # The answers never include a deleted document, before or after collection.
    expected = sorted('doc:%d' % n for n in range(docs) if n % 10 != 3 and n % 700 < 100)
    query = '@items:( @color:{red} @price:[0 99] )'
    env.assertEqual(ids(env, query), expected)
    stats(env, 2 * docs, 41)

    forceInvokeGC(env, 'idx')
    # Every document of colors c3, c13, c23 and c33 was deleted, which takes their paths with them.
    stats(env, 2 * (docs - len(doomed)), 37)
    env.assertEqual(ids(env, query), expected)

    # Deleting everything leaves an empty index: no prefix, no record.
    for n in range(docs):
        conn.execute_command('DEL', 'doc:%d' % n)
    forceInvokeGC(env, 'idx')
    stats(env, 0, 0)
    env.assertEqual(ids(env, '@items:( @color:{red} )'), [])
    put(conn, 'doc:again', [{'color': 'red', 'size': 'M', 'price': 1}])
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:again'])


@skip(no_json=True, cluster=True)
def testTupleGcCollectsLeavesForkPolicy():
    with_policy('FORK', large_flow)


@skip(no_json=True, cluster=True)
def testTupleGcCollectsLeavesThreadPolicy():
    with_policy('THREAD', large_flow)


def cursor_flow(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    for n in range(200):
        put(conn, 'doc:%d' % n, [{'color': 'red', 'size': 'M', 'price': n}])
    res, cursor = env.cmd('FT.AGGREGATE', 'idx', '@items:( @color:{red} )', 'LOAD', 1,
                          '@__key', 'WITHCURSOR', 'COUNT', 10, 'DIALECT', 2)
    keys = [row[1] for row in res[1:]]
    for n in range(0, 200, 2):
        conn.execute_command('DEL', 'doc:%d' % n)
    forceInvokeGC(env, 'idx')
    stats(env, 100, 1)
    while cursor:
        res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
        keys += [row[1] for row in res[1:]]
    # The cursor keeps the snapshot it took before collection, and no document that was deleted
    # before its later reads is returned.
    env.assertEqual(len(keys), len(set(keys)))
    env.assertTrue(all(int(key.split(':')[1]) % 2 == 1 for key in keys[10:]))


@skip(no_json=True, cluster=True)
def testACursorOpenedBeforeGcFinishesAfterItForkPolicy():
    with_policy('FORK', cursor_flow)


@skip(no_json=True, cluster=True)
def testACursorOpenedBeforeGcFinishesAfterItThreadPolicy():
    with_policy('THREAD', cursor_flow)
