# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
from includes import *
from common import *


# mainly this test adding and removing docs while the doc table size is 100
# and make sure we are not crashing and not leaking memory (when runs with valgrind).
def testDocTable():
    env = Env(moduleArgs='MAXDOCTABLESIZE 100')
    env.expect('ft.create', 'idx', 'ON', 'HASH', 'schema', 'title', 'text', 'body', 'text').ok()
    # doc table size is 100 so insearting 1000 docs should gives us 10 docs in each bucket
    con = env.getClusterConnectionIfNeeded()
    for i in range(1000):
        env.assertOk(con.execute_command('ft.add', 'idx', 'doc%d' % i, 1.0, 'fields',
                                         'title', 'hello world %d' % (i % 100),
                                         'body', 'lorem ist ipsum'))

    for i in range(100):
        res = env.cmd('ft.search', 'idx', 'hello world %d' % i)
        env.assertEqual(res[0], 10)

    # deleting the first 100 docs
    for i in range(100):
        env.assertEqual(con.execute_command('ft.del', 'idx', 'doc%d' % i), 1)

    for i in range(100):
        res = env.cmd('ft.search', 'idx', 'hello world %d' % i)
        env.assertEqual(res[0], 9)

    env.expect('ft.drop', 'idx').ok()


# Enough docs that the live ones (after the tests delete some) keep their metadata at more than
# twice DMD_PREFETCH_MIN_BYTES.
PREFETCHING_NUM_DOCS = 80000


def _assertWildcardScanSkipsDeleted(env, numDocs, createOptions=()):
    """A wildcard query walks every docId up to the table's maxDocId and prefetches metadata of
    the ids ahead of it. Holes in the id range (deleted docs) and the ids past the last doc must
    neither change the results nor read out of bounds."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', *createOptions,
               'SCHEMA', 'n', 'NUMERIC', 'SORTABLE').ok()
    pipe = conn.pipeline(transaction=False)
    for i in range(numDocs):
        pipe.execute_command('HSET', f'doc{i}', 'n', i)
    pipe.execute()
    # Single holes, a run longer than the prefetch distance, and the tail of the table.
    deleted = set(range(0, numDocs, 7)) | set(range(100, 140)) | set(range(numDocs - 20, numDocs))
    for i in deleted:
        pipe.execute_command('DEL', f'doc{i}')
    pipe.execute()
    expected = [i for i in range(numDocs) if i not in deleted]

    res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'NOCONTENT', 'LIMIT', 0, 0)
    shard = res[1][1][0]
    iterators = shard[shard.index('Iterators profile') + 1]
    env.assertEqual(iterators[:2], ['Type', 'WILDCARD'], message=res)
    # The profiled scan prefetches too, so check its count as well.
    env.assertEqual(res[0][0], len(expected), message=res)

    # No SORTBY: a numeric sort can let the optimizer replace the wildcard iterator.
    res = env.cmd('FT.SEARCH', 'idx', '*', 'RETURN', 1, 'n', 'LIMIT', 0, numDocs)
    env.assertEqual(res[0], len(expected))
    env.assertEqual(sorted(int(fields[1]) for fields in res[2::2]), expected)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'LIMIT', 0, numDocs)
    env.assertEqual(sorted(int(row[1]) for row in res[1:]), expected)


@skip(cluster=True)
def testWildcardScanWithDeletedDocs(env):
    _assertWildcardScanSkipsDeleted(env, PREFETCHING_NUM_DOCS)


@skip(cluster=True)
def testWildcardScanWithDeletedDocsInChainedTable():
    # A doc table smaller than the number of docs, so buckets hold chains of several docs.
    env = Env(moduleArgs='MAXDOCTABLESIZE 4000')
    _assertWildcardScanSkipsDeleted(env, PREFETCHING_NUM_DOCS)


@skip(cluster=True)
def testWildcardScanWithDeletedDocsIndexAll(env):
    # With INDEXALL, `*` walks the existing-docs inverted index instead of the docId range.
    _assertWildcardScanSkipsDeleted(env, PREFETCHING_NUM_DOCS, ('INDEXALL', 'ENABLE'))


def _assertHintedPrefetchSkipsDeleted(env, numDocs):
    """Any query other than a wildcard scan prefetches the metadata of the documents its iterator
    expects to yield next. Deleted documents among them, and hints near the end of the index, must
    neither change the results nor read out of bounds."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH',
               'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT').ok()
    pipe = conn.pipeline(transaction=False)
    for i in range(numDocs):
        pipe.execute_command('HSET', f'doc{i}', 'n', i, 't', f'w{i % 5} common')
    pipe.execute()
    # Single holes, a long run, and the tail of the table.
    deleted = set(range(0, numDocs, 7)) | set(range(100, 140)) | set(range(numDocs - 20, numDocs))
    for i in deleted:
        pipe.execute_command('DEL', f'doc{i}')
    pipe.execute()
    live = [i for i in range(numDocs) if i not in deleted]

    queries = {
        # One numeric range, read straight from its inverted index.
        '@n:[50 60]': lambda i: 50 <= i <= 60,
        # Many ranges of the numeric tree, united.
        f'@n:[90 {numDocs - 10}]': lambda i: 90 <= i <= numDocs - 10,
        'common': lambda i: True,
        'w1|w3': lambda i: i % 5 in (1, 3),
        f'@n:[0 200] | @n:[{numDocs - 300} +inf] | w4': lambda i: i <= 200 or i >= numDocs - 300 or i % 5 == 4,
    }
    for query, matches in queries.items():
        expected = sorted(f'doc{i}' for i in live if matches(i))
        res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'LIMIT', 0, numDocs)
        env.assertEqual(res[0], len(expected), message=query)
        env.assertEqual(sorted(res[1:]), expected, message=query)


@skip(cluster=True)
def testHintedPrefetchWithDeletedDocs(env):
    _assertHintedPrefetchSkipsDeleted(env, PREFETCHING_NUM_DOCS)


@skip(cluster=True)
def testHintedPrefetchWithDeletedDocsInChainedTable():
    # A doc table smaller than the number of docs, so buckets hold chains of several docs.
    env = Env(moduleArgs='MAXDOCTABLESIZE 4000')
    _assertHintedPrefetchSkipsDeleted(env, PREFETCHING_NUM_DOCS)
