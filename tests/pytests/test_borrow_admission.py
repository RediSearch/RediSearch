# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

# A query reads document metadata without taking a reference; only rows a processor buffers take
# one. Whatever path a query takes, no reference may be left behind once it is over.

import struct
import threading

from RLTest import Env
from includes import *
from common import *
from test_blocked_client_timeout import (_wait_shard_paused_after_aggregate_result,
                                         wait_for_client_unblocked)
from test_cursors import getCursorStats

N_DOCS = 200


def _load(env, count=N_DOCS):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCHEMA',
               't', 'TEXT', 'n', 'NUMERIC', 'SORTABLE').ok()
    con = env.getClusterConnectionIfNeeded()
    for i in range(count):
        con.execute_command('HSET', f'doc:{i}', 't', f'hello world {i % 7}', 'n', i)
    waitForIndex(env, 'idx')


def _refcounts(env, ids):
    # `refcount` of DOCINFO is `ref_count - 1`: one (the index's own) when idle, as the command's
    # borrow is excluded.
    return {i: to_dict(env.cmd(debug_cmd(), 'DOCINFO', 'idx', f'doc:{i}', 'REVEAL'))['refcount']
            for i in ids}


def _sortedCursor(env, count):
    return env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC',
                   'MAX', N_DOCS, 'WITHCURSOR', 'COUNT', count)


def _docTableSizeMb(env):
    return float(to_dict(env.cmd('FT.INFO', 'idx'))['doc_table_size_mb'])


def _churnBufferedRows(env, rounds, count=10, churned=50):
    """Per round: buffer all rows in a sorted cursor, delete and rewrite some of the buffered docs
    between reads, drain the cursor, then put the deleted docs back."""
    con = env.getClusterConnectionIfNeeded()
    for _ in range(rounds):
        res, cid = _sortedCursor(env, count)
        seen = len(res) - 1
        first = seen
        for i in range(first, first + churned // 2):
            con.execute_command('DEL', f'doc:{i}')
        for i in range(first + churned // 2, first + churned):
            con.execute_command('HSET', f'doc:{i}', 't', 'rewritten', 'n', i)
        while cid:
            res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
        for i in range(first, first + churned // 2):
            con.execute_command('HSET', f'doc:{i}', 't', f'hello world {i % 7}', 'n', i)


def _assertIdle(env, ids=range(N_DOCS)):
    env.assertEqual(set(_refcounts(env, ids).values()), {1})


@skip(cluster=True)
def testSearchAndSortKeepNoReferences(env):
    """Search and aggregate sorters return their admitted references."""
    _load(env)
    env.assertEqual(env.cmd('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 5)[0], N_DOCS)
    res = env.cmd('FT.SEARCH', 'idx', '*', 'SORTBY', 'n', 'DESC', 'LIMIT', 0, 10)
    env.assertEqual(res[1], 'doc:%d' % (N_DOCS - 1))
    env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'DESC', 'MAX', 20)
    _assertIdle(env)


@skip(cluster=True)
def testCursorReturnsBufferedRowsOfDeletedDocs(env):
    """Buffered rows survive a delete between cursor reads."""
    _load(env)
    res, cid = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC',
                       'MAX', N_DOCS, 'WITHCURSOR', 'COUNT', 10)
    seen = len(res) - 1
    # Delete docs the sorter has buffered but not yet returned.
    con = env.getClusterConnectionIfNeeded()
    deleted = set(range(seen, seen + 5))
    for i in deleted:
        con.execute_command('DEL', f'doc:{i}')
    while cid:
        res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
        seen += len(res) - 1
    # A buffered row of a deleted doc may still be returned, so only a bound holds.
    env.assertGreaterEqual(seen, N_DOCS - len(deleted), message=res)
    _assertIdle(env, [i for i in range(N_DOCS) if i not in deleted])


@skip(cluster=True)
def testExpiredBufferedDocsKeepSurvivorsReleased(env):
    """Docs that expire while the sorter buffers them do not disturb the references of the rest."""
    _load(env)
    res, cid = _sortedCursor(env, 10)
    seen = len(res) - 1
    con = env.getClusterConnectionIfNeeded()
    expiring = list(range(seen, seen + 20))
    for i in expiring:
        con.execute_command('PEXPIRE', f'doc:{i}', 1)
    # Reading a key past its deadline expires it, so poll until every one is gone.
    wait_for_condition(lambda: (not any(con.exists(f'doc:{i}') for i in expiring), {}),
                       'buffered docs did not expire', timeout=10)
    while cid:
        res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
    _assertIdle(env, [i for i in range(N_DOCS) if i not in expiring])


@skip(cluster=True)
def testWorkerLoaderReleasesBufferedRows():
    """The worker loader owns the buffered rows across unlock."""
    env = Env(moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4')
    _load(env)
    for _ in range(20):
        env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'n', 'RETURN', 1, 'n',
                   'LIMIT', 0, 10).noError()
        env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'SORTBY', 2, '@n', 'ASC',
                   'MAX', 10).noError()
    _assertIdle(env)


@skip(cluster=True)
def testHybridKeepsNoReferences(env):
    """Hybrid merger teardown releases both upstreams."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCHEMA',
               't', 'TEXT', 'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2,
               'DISTANCE_METRIC', 'L2').ok()
    con = env.getClusterConnectionIfNeeded()
    for i in range(50):
        con.execute_command('HSET', f'doc:{i}', 't', 'hello', 'v', struct.pack('<2f', i, i))
    waitForIndex(env, 'idx')
    env.expect('FT.HYBRID', 'idx', 'SEARCH', 'hello', 'VSIM', '@v', '$q', 'PARAMS', 2, 'q',
               struct.pack('<2f', 1, 1)).noError()
    _assertIdle(env, range(50))


@skip(cluster=True)
def testCollectedRootRowsReleaseReferences():
    """FAIL collects even unsorted root rows before the worker sends a reply."""
    env = Env(moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4 ON_TIMEOUT FAIL')
    _load(env)
    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LIMIT', 0, 10)
    env.assertEqual(len(res), 11, message=res)
    _assertIdle(env)


@skip(cluster=True)
def testCursorDelReleasesBufferedRows(env):
    """Freeing a cursor mid-read releases the rows its sorter admitted across the spec unlock."""
    _load(env)
    _, cid = _sortedCursor(env, 10)
    env.assertNotEqual(cid, 0)
    # The sorter holds the remaining rows between reads, each with its own reference.
    env.assertEqual(set(_refcounts(env, range(10, N_DOCS)).values()), {2})
    env.expect('FT.CURSOR', 'DEL', 'idx', cid).ok()
    _assertIdle(env)


@skip(cluster=True)
def testWorkersCursorReadsAcrossUnlock():
    """Worker cursor reads keep the loader's and sorter's rows owned across each chunk's unlock."""
    env = Env(moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4')
    _load(env)
    res, cid = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'SORTBY', 2, '@n', 'ASC',
                       'MAX', N_DOCS, 'WITHCURSOR', 'COUNT', 10)
    seen = len(res) - 1
    con = env.getClusterConnectionIfNeeded()
    # Delete and rewrite docs the sorter buffered but has not returned yet.
    deleted = range(seen, seen + 5)
    for i in deleted:
        con.execute_command('DEL', f'doc:{i}')
    for i in range(seen + 5, seen + 10):
        con.execute_command('HSET', f'doc:{i}', 't', 'rewritten', 'n', i)
    while cid:
        res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
        seen += len(res) - 1
    env.assertGreaterEqual(seen, N_DOCS - 5, message=res)
    _assertIdle(env, [i for i in range(N_DOCS) if i not in deleted])


@skip(cluster=True)
def testWorkersTimeoutPartialResultsReleaseReferences():
    """A worker query stopped by a timeout returns its partial rows and keeps no references."""
    env = Env(protocol=3, moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4 ON_TIMEOUT RETURN')
    _load(env)
    res = runDebugQueryCommandTimeoutAfterN(
        env, ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@t', 'SORTBY', 2, '@n', 'ASC',
              'MAX', N_DOCS], 50)
    VerifyTimeoutWarningResp3(env, res)
    env.assertEqual(len(res['results']), 50, message=res)
    res = runDebugQueryCommandTimeoutAfterN(
        env, ['FT.SEARCH', 'idx', 'hello', 'SORTBY', 'n', 'LIMIT', 0, 10], 50)
    VerifyTimeoutWarningResp3(env, res)
    env.assertEqual(len(res['results']), 10, message=res)
    _assertIdle(env)


@skip(cluster=True)
def testReturnStrictTimeoutDrainReleasesReferences():
    """The main-thread timeout drain moves sorter rows the worker admitted, without the lock."""
    env = Env(protocol=3, moduleArgs='WORKERS 1 TIMEOUT 0')
    skipIfNoEnableAssert(env)
    _load(env)
    original_policy = env.cmd('CONFIG', 'GET', ON_TIMEOUT_CONFIG)[ON_TIMEOUT_CONFIG]
    env.expect('CONFIG', 'SET', ON_TIMEOUT_CONFIG, 'return-strict').ok()
    try:
        resetAggregateResultsDebug(env)
        # Park the worker after the sorter yielded its first row; the rest stay in its heap.
        setPauseAfterAggregateResult(env, 1)
        out = []
        query = ['FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, N_DOCS]
        t = threading.Thread(target=call_and_store, args=(env.cmd, query, out), daemon=True)
        t.start()
        client_id = _wait_shard_paused_after_aggregate_result(env, 'FT.AGGREGATE')
        env.cmd('CLIENT', 'UNBLOCK', client_id, 'TIMEOUT')
        wait_for_client_unblocked(env, client_id)
        resetAggregateResultsDebug(env)
        t.join(timeout=10)
        env.assertFalse(t.is_alive(), message='query thread did not finish')
        env.assertEqual(len(out), 1)
        VerifyTimeoutWarningResp3(env, out[0])
        env.assertEqual(len(out[0]['results']), N_DOCS, message=out[0])
    finally:
        resetAggregateResultsDebug(env)
        env.expect('CONFIG', 'SET', ON_TIMEOUT_CONFIG, original_policy).ok()
    _assertIdle(env)


@skip(cluster=True)
def testWorkersHybridKeepsNoReferences():
    """Background hybrid depletion admits the rows of both subqueries and releases them."""
    env = Env(moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4')
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCHEMA',
               't', 'TEXT', 'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2,
               'DISTANCE_METRIC', 'L2').ok()
    con = env.getClusterConnectionIfNeeded()
    for i in range(50):
        con.execute_command('HSET', f'doc:{i}', 't', 'hello', 'v', struct.pack('<2f', i, i))
    for _ in range(10):
        res = env.cmd('FT.HYBRID', 'idx', 'SEARCH', 'hello', 'VSIM', '@v', '$q',
                      'PARAMS', 2, 'q', struct.pack('<2f', 1, 1))
        env.assertGreater(len(res), 0, message=res)
    _assertIdle(env, range(50))


def _assertChurnLeavesNoReferencesOrMemory(env):
    """Reference counts and memory settle once buffered rows of deleted or rewritten docs are gone."""
    _churnBufferedRows(env, 2)
    _assertIdle(env)
    baseline_table = _docTableSizeMb(env)
    baseline_memory = get_redis_memory_in_mb(env)
    _churnBufferedRows(env, 10)
    _assertIdle(env)
    # Docs are back under their keys, so the table is the size it was.
    env.assertAlmostEqual(_docTableSizeMb(env), baseline_table, delta=0.05)
    # A metadata block leaked per churned doc would add up to about this much across the rounds;
    # the bound is coarse because process memory also moves with unrelated allocations.
    env.assertLess(get_redis_memory_in_mb(env) - baseline_memory, 2)


@skip(cluster=True)
def testBufferedRowsOfDeletedAndRewrittenDocsAreReleased(env):
    """Sorter rows buffered across cursor reads release their reference and memory when their docs
    are deleted or rewritten meanwhile."""
    _load(env)
    _assertChurnLeavesNoReferencesOrMemory(env)


@skip(cluster=True)
def testWorkerBufferedRowsOfDeletedAndRewrittenDocsAreReleased():
    """Same as above with worker reads, where the safe loader also buffers the rows."""
    env = Env(moduleArgs='WORKERS 4 MIN_OPERATION_WORKERS 4')
    _load(env)
    _assertChurnLeavesNoReferencesOrMemory(env)
