# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

# The RAM query root can read a candidate's score, docLen and maxTermFreq from the doc table's page
# store and hand the row on without its metadata, which the first stage that keeps the row fetches.
# `search-_doc-table-hot-bypass no` turns that off: every candidate reads its metadata, as before
# the page store. Every reply must be the same either way.

import json
import threading
import time

import numpy as np
from RLTest import Env
from includes import *
from common import *

SWITCH = 'search-_doc-table-hot-bypass'
N_DOCS = 1200
VEC_DIM = 2
TAGS = ['a', 'b', 'c']


def _setBypass(env, on):
    verify_command_OK_on_all_shards(env, 'CONFIG', 'SET', SWITCH, 'yes' if on else 'no')


def _bothWays(env, run):
    """The value of `run()` with the bypass off, then on."""
    _setBypass(env, False)
    try:
        off = run()
    finally:
        _setBypass(env, True)
    return off, run()


def _withoutTimes(reply):
    """`reply` with every value under a key naming a time replaced by None, so profiles and
    hybrid replies compare by content only."""
    def isTimeKey(k):
        if isinstance(k, bytes):
            k = k.decode(errors='replace')
        return isinstance(k, str) and 'time' in k.lower()
    if isinstance(reply, dict):
        return {k: None if isTimeKey(k) else _withoutTimes(v) for k, v in reply.items()}
    if isinstance(reply, list):
        out = []
        skipNext = False
        for item in reply:
            if skipNext:
                out.append(None)
                skipNext = False
                continue
            out.append(_withoutTimes(item))
            skipNext = isTimeKey(item)
        return out
    return reply


def _rawConnection(env):
    """A connection like `env`'s that leaves replies as bytes, vector fields included."""
    import redis
    kwargs = dict(env.getConnection().connection_pool.connection_kwargs)
    kwargs['decode_responses'] = False
    return redis.Redis(**kwargs)


def _leaves(reply):
    """The leaves of `reply` as a sorted list, for replies whose order depends on which shard
    answers first."""
    if isinstance(reply, dict):
        reply = [x for kv in reply.items() for x in kv]
    if isinstance(reply, list):
        return sorted((leaf for item in reply for leaf in _leaves(item)), key=repr)
    return [reply]


def _assertSameReplies(env, queries, normalize=lambda r: r):
    """Each query replies the same bytes with the bypass on and off."""
    conn = _rawConnection(env)
    for q in queries:
        off, on = _bothWays(env, lambda: normalize(conn.execute_command(*q)))
        env.assertEqual(on, off, message=q)


def _assertSameShardMergedReplies(env, queries):
    """Like `_assertSameReplies`, for profiles: in a cluster the coordinator lists the shards in
    arrival order, so the replies are compared as sorted leaves."""
    normalize = (lambda r: _leaves(_withoutTimes(r))) if env.isCluster() else _withoutTimes
    _assertSameReplies(env, queries, normalize=normalize)


def _vector(i):
    return np.array([i % 13, i % 7], dtype=np.float32).tobytes()


def _createHashIndex(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', 'sc',
               'PAYLOAD_FIELD', 'pl', 'SCHEMA', 't', 'TEXT', 'ts', 'TEXT', 'SORTABLE',
               'n', 'NUMERIC', 'SORTABLE', 'g', 'TAG', 'SORTABLE',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', VEC_DIM,
               'DISTANCE_METRIC', 'L2').ok()


def _text(i):
    # Term frequencies and lengths vary, so every scorer sees different docLen and maxTermFreq.
    return ' '.join(['hello'] * (1 + i % 4) + ['world'] * (i % 3) + [f'w{i % 11}'] * (i % 5))


def _loadHash(env, count=N_DOCS):
    """Index `count` hashes, then delete every seventh so pages have holes."""
    con = env.getClusterConnectionIfNeeded()
    for i in range(count):
        con.execute_command('HSET', f'doc:{i}', 't', _text(i), 'ts', f'title {i % 17}', 'n', i,
                            'g', TAGS[i % 3], 'sc', 0.1 + (i % 10) / 10, 'pl', f'p{i % 4:03d}',
                            'v', _vector(i))
    for i in range(0, count, 7):
        con.execute_command('DEL', f'doc:{i}')


def _searchQueries():
    queries = []
    for dialect in (2, 4):
        d = ('DIALECT', dialect)
        queries += [
            ('FT.SEARCH', 'idx', 'hello') + d,
            ('FT.SEARCH', 'idx', 'hello', 'WITHSCORES') + d,
            ('FT.SEARCH', 'idx', 'hello', 'WITHSCORES', 'EXPLAINSCORE', 'LIMIT', 0, 3) + d,
            ('FT.SEARCH', 'idx', 'hello', 'NOCONTENT') + d,
            ('FT.SEARCH', 'idx', 'hello', 'RETURN', 1, 't') + d,
            ('FT.SEARCH', 'idx', 'hello', 'RETURN', 2, 'n', 'ts') + d,
            ('FT.SEARCH', 'idx', 'hello', 'WITHSORTKEYS', 'RETURN', 1, 'n') + d,
            ('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'n', 'DESC', 'WITHSORTKEYS') + d,
            ('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'ts', 'ASC', 'NOCONTENT') + d,
            ('FT.SEARCH', 'idx', 'hello', 'HIGHLIGHT', 'FIELDS', 1, 't', 'LIMIT', 0, 5) + d,
            ('FT.SEARCH', 'idx', 'hello', 'SUMMARIZE', 'FIELDS', 1, 't', 'LIMIT', 0, 5) + d,
            ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 2000, 'NOCONTENT', 'WITHSCORES') + d,
            ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 100, 20, 'WITHSCORES') + d,
            ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 0) + d,
            ('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0) + d,
            ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, 50) + d,
            ('FT.SEARCH', 'idx', '*', 'RETURN', 1, 'n', 'LIMIT', 0, 50) + d,
            ('FT.SEARCH', 'idx', '@n:[100 600]', 'NOCONTENT', 'LIMIT', 0, 30) + d,
            ('FT.SEARCH', 'idx', '@n:[100 600]', 'WITHOUTCOUNT', 'LIMIT', 0, 30) + d,
            ('FT.SEARCH', 'idx', '@g:{a}', 'NOCONTENT', 'WITHOUTCOUNT', 'LIMIT', 0, 30) + d,
            ('FT.SEARCH', 'idx', '@g:{b} hello', 'WITHCOUNT', 'WITHSCORES', 'LIMIT', 0, 30) + d,
            ('FT.SEARCH', 'idx', 'hello', 'WITHOUTCOUNT', 'WITHSCORES', 'LIMIT', 0, 30) + d,
            ('FT.SEARCH', 'idx', 'hello', 'WITHPAYLOADS', 'LIMIT', 0, 10) + d,
        ]
        for scorer in ('TFIDF', 'TFIDF.DOCNORM', 'BM25', 'BM25STD', 'BM25STD.NORM',
                       'BM25STD.TANH', 'DISMAX', 'DOCSCORE'):
            queries.append(('FT.SEARCH', 'idx', 'hello world', 'SCORER', scorer, 'WITHSCORES',
                            'NOCONTENT', 'LIMIT', 0, 40) + d)
        queries.append(('FT.SEARCH', 'idx', 'hello', 'SCORER', 'HAMMING', 'PAYLOAD', 'p001',
                        'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, 40) + d)
    return queries


def _aggregateQueries(env):
    # A score sort alone lets the root hand on ID-only rows; ties then come in shard order in a
    # cluster, so only a standalone server compares it. The tie-broken sorts read sortables.
    scoreOnly = [] if env.isCluster() else [
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 2, '@__score', 'DESC', 'MAX', 20,
         'LOAD', 2, '@n', '@t'),
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 2, '@__score', 'DESC', 'MAX', 500),
    ]
    return scoreOnly + [
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 4, '@__score', 'DESC', '@n', 'ASC',
         'MAX', 20, 'LOAD', 2, '@n', '@t'),
        ('FT.AGGREGATE', 'idx', 'hello', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC', 'MAX', 20),
        ('FT.AGGREGATE', 'idx', 'hello', 'SORTBY', 2, '@n', 'DESC', 'MAX', 20),
        ('FT.AGGREGATE', 'idx', 'hello', 'GROUPBY', 1, '@g', 'REDUCE', 'COUNT', 0, 'AS', 'c',
         'SORTBY', 2, '@g', 'ASC'),
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 4, '@__score', 'DESC', '@n', 'ASC',
         'MAX', 30),
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'APPLY', '@__score * 2', 'AS', 'x',
         'SORTBY', 4, '@x', 'DESC', '@n', 'ASC', 'MAX', 10),
        ('FT.AGGREGATE', 'idx', '@n:[0 300]', 'LOAD', 1, '@n', 'SORTBY', 2, '@n', 'ASC',
         'LIMIT', 0, 40),
        ('FT.AGGREGATE', 'idx', '*', 'SORTBY', 2, '@n', 'DESC', 'LIMIT', 0, 10),
        ('FT.AGGREGATE', 'idx', 'hello', 'LIMIT', 0, 0),
    ]


def _hybridQueries():
    blob = _vector(5)
    return [
        ('FT.HYBRID', 'idx', 'SEARCH', 'hello', 'VSIM', '@v', '$B', 'PARAMS', 2, 'B', blob),
        ('FT.HYBRID', 'idx', 'SEARCH', 'hello world', 'VSIM', '@v', '$B', 'COMBINE', 'RRF', 2,
         'CONSTANT', 1, 'LOAD', 1, '@n', 'PARAMS', 2, 'B', blob),
        ('FT.HYBRID', 'idx', 'SEARCH', '@g:{a} hello', 'SCORER', 'TFIDF', 'VSIM', '@v', '$B',
         'COMBINE', 'LINEAR', 4, 'ALPHA', 0.3, 'BETA', 0.7, 'LIMIT', 0, 15,
         'PARAMS', 2, 'B', blob),
    ]


def _profileQueries():
    return [
        ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'hello', 'LIMIT', 0, 10, 'NOCONTENT'),
        ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'hello', 'WITHSCORES', 'LIMIT', 0, 10),
        ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*', 'LIMIT', 0, 0),
        ('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', 'hello', 'ADDSCORES', 'SORTBY', 4,
         '@__score', 'DESC', '@n', 'ASC', 'MAX', 10),
    ]


def _assertSuite(env):
    _assertSameReplies(env, _searchQueries())
    _assertSameReplies(env, _aggregateQueries(env))
    # The coordinator orders hybrid results of equal scores by shard arrival, so hybrid replies
    # are compared on a standalone server only.
    if not env.isCluster():
        _assertSameReplies(env, _hybridQueries(), normalize=_withoutTimes)
    _assertSameShardMergedReplies(env, _profileQueries())


def testRepliesMatch(env):
    """FT.SEARCH, FT.AGGREGATE, FT.HYBRID and FT.PROFILE reply the same with the bypass on and off
    over hashes with deleted documents, in RESP2."""
    _createHashIndex(env)
    _loadHash(env)
    _assertSuite(env)


def _hotRows(env):
    """Rows the shards' query roots answered from the page store so far, summed over the shards."""
    return sum(run_command_on_all_shards(env, debug_cmd(), 'HOT_BYPASS_ROWS'))


def _rowsFromStore(env, *query):
    """How many rows the page store served while `query` ran to its end."""
    before = _hotRows(env)
    env.cmd(*query)
    return _hotRows(env) - before


def testBypassIsTaken(env):
    """The replies of the other tests are the same on either path, so they cannot tell which one
    ran. The rows the page store served are counted: an eligible pipeline serves them with the
    switch on and none with it off, and a pipeline that reads the metadata first serves none."""
    _createHashIndex(env)
    _loadHash(env)
    eligible = [
        ('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'LIMIT', 0, 10),
        ('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'WITHSCORES', 'SCORER', 'TFIDF', 'LIMIT', 0, 10),
        ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 0),
    ]
    ineligible = [
        ('FT.AGGREGATE', 'idx', 'hello', 'LOAD', 1, '@t', 'SORTBY', 2, '@n', 'ASC', 'MAX', 10),
        ('FT.AGGREGATE', 'idx', 'hello', 'GROUPBY', 1, '@g', 'REDUCE', 'COUNT', 0, 'AS', 'c'),
    ]
    for query in eligible:
        off, on = _bothWays(env, lambda: _rowsFromStore(env, *query))
        env.assertEqual(off, 0, message=str(query))
        env.assertGreater(on, 0, message=str(query))
    for query in ineligible:
        off, on = _bothWays(env, lambda: _rowsFromStore(env, *query))
        env.assertEqual((off, on), (0, 0), message=str(query))


def testRepliesMatchResp3():
    """The suite of `testRepliesMatch` in RESP3, whose replies carry typed scores and maps."""
    env = Env(protocol=3)
    _createHashIndex(env)
    _loadHash(env)
    _assertSuite(env)


def testRepliesMatchWithWorkers():
    """The suite of `testRepliesMatch` with queries on worker threads, where the root reads the
    page store under the spec read lock on a worker and completes rows there."""
    env = Env(moduleArgs='WORKERS 2')
    _createHashIndex(env)
    _loadHash(env)
    _assertSuite(env)


@skip(no_json=True)
def testJsonRepliesMatch(env):
    """JSON documents use the same doc table and page store."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
               '$.g', 'AS', 'g', 'TAG').ok()
    con = env.getClusterConnectionIfNeeded()
    for i in range(600):
        con.execute_command('JSON.SET', f'doc:{i}', '$',
                            json.dumps({'t': _text(i), 'n': i, 'g': TAGS[i % 3]}))
    for i in range(0, 600, 5):
        con.execute_command('DEL', f'doc:{i}')
    _assertSameReplies(env, [
        ('FT.SEARCH', 'idx', 'hello', 'WITHSCORES', 'LIMIT', 0, 20),
        ('FT.SEARCH', 'idx', 'hello', 'RETURN', 1, 'n', 'WITHSORTKEYS'),
        ('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'DIALECT', 4),
        ('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0),
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 4, '@__score', 'DESC', '@n', 'ASC',
         'MAX', 20, 'LOAD', 1, '@n'),
        ('FT.AGGREGATE', 'idx', 'hello', 'GROUPBY', 1, '@g', 'REDUCE', 'COUNT', 0, 'AS', 'c',
         'SORTBY', 2, '@g', 'ASC'),
    ])


def _readCursor(env, query, between=lambda chunk: None):
    """All rows of a cursor over `query`, calling `between(chunk)` before each further read."""
    res, cid = env.cmd(*query)
    rows = res[1:]
    chunk = 0
    while cid:
        between(chunk)
        chunk += 1
        res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid)
        rows += res[1:]
    return rows


@skip(cluster=True)
def testCursorsWithDeletesMatch(env):
    """A score-sorted cursor keeps only admitted rows, which own their metadata: deleting documents
    between reads, including ones a later chunk returns, reads the same with the bypass on and
    off. Each mode starts from the same fresh index."""
    query = ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 4, '@__score', 'DESC',
             '@n', 'ASC', 'MAX', 500, 'LOAD', 1, '@n', 'WITHCURSOR', 'COUNT', 40, 'MAXIDLE', 10000)
    con = env.getClusterConnectionIfNeeded()

    def run():
        env.cmd('FLUSHALL')
        _createHashIndex(env)
        _loadHash(env, 600)

        def deleteSome(chunk):
            for i in range(chunk * 37 + 1, 600, 50):
                con.execute_command('DEL', f'doc:{i}')
        return _readCursor(env, query, deleteSome)

    off, on = _bothWays(env, run)
    env.assertEqual(on, off)
    env.assertGreater(len(on), 0, message=on)


@skip(cluster=True)
def testScoreOnlyUpdateMatches(env):
    """A write of only the score field updates the metadata in place (or reindexes, on servers
    without subkey notifications); either way the page store's row follows, so scorers read the new
    score on both paths."""
    _createHashIndex(env)
    _loadHash(env, 300)
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('HSET', 'doc:1', 'sc', 100)
    query = ('FT.SEARCH', 'idx', 'hello', 'SCORER', 'BM25STD', 'WITHSCORES', 'NOCONTENT',
             'LIMIT', 0, 5)
    off, on = _bothWays(env, lambda: env.cmd(*query))
    env.assertEqual(on, off)
    env.assertEqual(on[1], 'doc:1', message=on)


def _activeExpire(env, on):
    run_command_on_all_shards(env, 'DEBUG', 'SET-ACTIVE-EXPIRE', 1 if on else 0)


@skip(cluster=True)
def testDocumentTtlTakesTheMetadataPath(env):
    """A document with a TTL has its row flagged, so the root checks its deadline in the metadata.
    The TTL reaches the doc table three ways: set before FT.CREATE (the scan), set before an HSET
    that reindexes the key, and set by PEXPIRE on an indexed key. With active expiration off,
    expired keys stay indexed until touched, and only the deadline check hides them. The queries
    read no key, so they do not expire anything themselves."""
    con = env.getClusterConnectionIfNeeded()
    _activeExpire(env, False)
    try:
        for i in range(40):
            con.execute_command('HSET', f'doc:{i}', 't', _text(i), 'n', i, 'sc', 0.5)
        # Before FT.CREATE: the scan reads the TTL.
        for i in range(0, 40, 4):
            con.execute_command('PEXPIRE', f'doc:{i}', 3000)
        _createHashIndex(env)
        waitForIndex(env, 'idx')
        # Before an HSET that reindexes the key.
        for i in range(1, 40, 4):
            con.execute_command('PEXPIRE', f'doc:{i}', 3000)
            con.execute_command('HSET', f'doc:{i}', 't', _text(i + 1))
        # On an indexed key, then cleared again for half of them.
        for i in range(2, 40, 4):
            con.execute_command('PEXPIRE', f'doc:{i}', 3000)
        for i in range(2, 40, 8):
            con.execute_command('PERSIST', f'doc:{i}')
        # A far deadline: flagged, never expired.
        for i in range(3, 40, 4):
            con.execute_command('PEXPIRE', f'doc:{i}', 10_000_000)

        queries = [
            ('FT.SEARCH', 'idx', 'hello', 'NOCONTENT', 'LIMIT', 0, 100),
            ('FT.SEARCH', 'idx', 'hello', 'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, 100),
            ('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0),
            ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 0),
        ]
        before = [env.cmd(*q) for q in queries]
        env.assertEqual(before[0][0], 40, message=before[0])
        _assertSameReplies(env, queries)

        time.sleep(3.2)
        expired = {f'doc:{i}' for i in range(40) if i % 4 in (0, 1) or (i % 4 == 2 and i % 8 != 2)}
        live = sorted((f'doc:{i}' for i in range(40) if f'doc:{i}' not in expired),
                      key=lambda k: int(k.split(':')[1]))
        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, 100, 'SORTBY', 'n', 'ASC')
        env.assertEqual(res, [len(live)] + live)
        _assertSameReplies(env, queries)
    finally:
        _activeExpire(env, True)


def testExpireAndPersistDuringQueries():
    """EXPIRE and PERSIST flip a document's flag under the spec read lock while worker threads read
    the page store. The deadlines are far away, so whichever state a query sees, its reply is the
    one without any TTL."""
    env = Env(moduleArgs='WORKERS 2')
    _createHashIndex(env)
    _loadHash(env, 600)
    queries = [
        ('FT.SEARCH', 'idx', 'hello', 'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, 50),
        ('FT.SEARCH', 'idx', 'hello', 'LIMIT', 0, 0),
        ('FT.AGGREGATE', 'idx', 'hello', 'ADDSCORES', 'SORTBY', 4, '@__score', 'DESC', '@n', 'ASC',
         'MAX', 20),
    ]
    expected = [env.cmd(*q) for q in queries]
    stop = threading.Event()

    def flip():
        con = env.getClusterConnectionIfNeeded()
        i = 1
        while not stop.is_set():
            key = f'doc:{i % 600}'
            con.execute_command('PEXPIRE', key, 10_000_000)
            con.execute_command('PERSIST', key)
            i += 1

    flipper = threading.Thread(target=flip)
    flipper.start()
    try:
        for _ in range(20):
            for q, want in zip(queries, expected):
                env.assertEqual(env.cmd(*q), want, message=q)
    finally:
        stop.set()
        flipper.join()
    _assertSameReplies(env, queries)
