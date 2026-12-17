# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""The query memory stop matrix: every query shape under every ON_OOM x ON_TIMEOUT x WORKERS
combination, in both protocols, standalone and in a cluster with pressure on every shard but the
coordinator's process ('shards') or on every process ('all').

Pressure comes from `_FT.DEBUG MEMORY_PRESSURE AT_CALL <k>`: the k-th checkpoint call of each armed
process reports pressure. With one client the calls are the query's own, but those made on several
threads at once (FT.HYBRID's subqueries with workers, a coordinator's per-shard-reply reads) still
interleave in no fixed order, so the invariants never depend on which site call k is. The positions
are swept over the calls the query makes when nothing fires (measured per cell, never hard-coded, so
new checkpoints do not break the sweep). Exact outcomes per stop site are the per-stack tests' job,
as is the coordinator FT.HYBRID stream stop (test_hybrid_subquery_stream_stop), which a forced read
at every call cannot show; here every reply is checked against the invariants every site must keep
(see Cell.check), and whether the hook fired is read from the armed processes' call counts after
the run. A fired stop must reply the OOM error under ON_OOM FAIL; under RETURN a stop after the row
source ended may change nothing, so a stage that ignored its checkpoint is caught only where it
would have cut the reply. ON_OOM IGNORE runs once, with pressure on every call."""

import math

from common import *
from test_cursors import getCursorStats
from test_info_modules import (
    COORD_WARN_ERR_SECTION, OOM_ERROR_COORD_METRIC, OOM_ERROR_SHARD_METRIC,
    OOM_WARNING_COORD_METRIC, OOM_WARNING_SHARD_METRIC, WARN_ERR_SECTION,
)
from test_query_memory_checkpoints import COORD_OOM_WARNING, OOM_QUERY_ERROR, SHARD_OOM_WARNING

OOM_WARNINGS = {COORD_OOM_WARNING, SHARD_OOM_WARNING}
N_DOCS = 24
N_GROUPS = 4
# Arms the call counter without firing.
NEVER = 1_000_000
# Larger sweeps sample: every early call (build stages and first rows), then evenly up to the last.
MAX_POSITIONS = 12
EARLY_POSITIONS = 6
CURSOR_COUNT = 5
MAX_CURSOR_READS = 4 * N_DOCS
# A deadline no query here reaches, so a timeout is always a mislabelled stop; a spinning or hung
# reply still ends at it plus REPLY_BOUND_S.
TIMEOUT_MS = 10_000
REPLY_BOUND_S = 10

ON_OOM_POLICIES = ('return', 'fail', 'ignore')
ON_TIMEOUT_POLICIES = ('RETURN', 'FAIL')
WORKER_COUNTS = (0, 2)

ORIGIN = np.array([0.0, 0.0], dtype=np.float32).tobytes()
# L2 is squared: docs 0..15 lie within the radius of the origin.
RADIUS_DOCS = 15
RADIUS = 2 * RADIUS_DOCS ** 2


class Shape:
    """A query shape. `kind` selects the reply parser; `key` names the row identity; `order`
    is the order the complete result is sorted in (by `n`), if any; `cursor` reads the reply to
    its end over FT.CURSOR READ; `profile` unwraps an FT.PROFILE reply. `docs` are the doc numbers
    the complete result holds (None: not pinned, as for an approximate HNSW search); `group`
    names the test that runs the shape; `top_k` is the K of a KNN that does not reach every doc,
    `min_doc` the lowest doc number its prefilter accepts.
    `counted`: the reply's total_results is the match or group count (FT.SEARCH, WITHCOUNT,
    GROUPBY)."""
    def __init__(self, kind, query, key, order=None, cursor=False, profile=False,
                 docs=range(N_DOCS), group='core', top_k=None, counted=None, min_doc=0):
        self.kind, self.query, self.key, self.order, self.top_k = kind, query, key, order, top_k
        self.min_doc = min_doc
        self.cursor, self.profile, self.group = cursor, profile, group
        self.counted = (kind in ('search', 'groupby')) if counted is None else counted
        self.docs = None if docs is None else set(docs)
        self.index = query[1]


def _term(i):
    return f'word{i}'


# Every doc's `name` is "hello" and its own term; `n` and its vector position are its number.
# The docs within edit distance 1 of word1: word0 to word19 and word21.
FUZZY_DOCS = set(range(20)) | {21}
KNN_K = 10
# Selective filters: the first docs fail them, so a stop that skips the predicate lets them in.
FILTER_MIN_M = 12
KNN_MIN_DOC = 6
# Past the memory read interval on each of 3 shards (_create_indexes checks it against the read
# interval the module reports), with several brute-force blocks of BIG_BLOCK_SIZE.
N_BIG = 900
BIG_BLOCK_SIZE = 64
BIG_K = 100
# Makes an HNSW search visit many candidates, so its stop checks run repeatedly inside the search.
BIG_EF_RUNTIME = 400
# Larger than any result, so the sorter sizes nothing by it.
LARGE_LIMIT = 100_000
GEO_WITHIN = 'POLYGON((-1 -1, -1 30, 30 30, 30 -1, -1 -1))'
# Scored rows pool every match to find the max score, so the normalizer holds rows across reads.
NORMALIZED = ['SCORER', 'BM25STD.NORM', 'ADDSCORES']
GROUP_BY_G = ['GROUPBY', 1, '@g', 'REDUCE', 'COUNT', 0, 'AS', 'c']
SORTED_DESC = ['SORTBY', 2, '@n', 'DESC', 'MAX', N_DOCS]
CURSOR = ['WITHCURSOR', 'COUNT', CURSOR_COUNT]


def _search(index, query, *args, limit=N_DOCS):
    return ['FT.SEARCH', index, query, *args, 'RETURN', 1, 'n', 'LIMIT', 0, limit]


def _knn(index, field, k, prefilter, *args):
    knn = ' '.join(map(str, ('KNN', k, f'@{field}', '$b', *args, 'AS', 'd')))
    return _search(index, f'{prefilter}=>[{knn}]', 'PARAMS', 2, 'b', ORIGIN, 'SORTBY', 'd',
                   limit=k)


def _hybrid(index, vsim, window, docs):
    return ['FT.HYBRID', index, 'SEARCH', 'hello', 'VSIM', '@v' if index == 'idx' else '@vf',
            '$BLOB', *vsim, 'COMBINE', 'RRF', 2, 'WINDOW', window, 'LIMIT', 0, docs,
            'PARAMS', 2, 'BLOB', ORIGIN]


SHAPES = {
    'search_score': Shape('search', _search('idx', 'hello'), 'id'),
    'search_sortby': Shape('search', _search('idx', '*', 'SORTBY', 'n', 'DESC'), 'id', 'desc'),
    'aggregate_stream': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n'], 'n'),
    'aggregate_sortby': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'LOAD', 2, '@n', '@name',
                                            *SORTED_DESC], 'n', 'desc'),
    'aggregate_groupby': Shape('groupby', ['FT.AGGREGATE', 'idx', '*', *GROUP_BY_G], 'g'),
    'groupby_reducers': Shape('groupby', ['FT.AGGREGATE', 'idx', '*', *GROUP_BY_G,
                                          'REDUCE', 'TOLIST', 1, '@n', 'AS', 'list',
                                          'REDUCE', 'COUNT_DISTINCT', 1, '@n', 'AS', 'distinct',
                                          'REDUCE', 'COLLECT', 3, 'FIELDS', 1, '@n',
                                          'AS', 'rows'], 'g'),
    'withcount': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'LOAD', 1, '@n'],
                       'n', counted=True),
    'apply_filter': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n',
                                        'APPLY', '@n * 2', 'AS', 'm',
                                        'FILTER', f'@m >= {FILTER_MIN_M}'],
                          'n', docs=range(FILTER_MIN_M // 2, N_DOCS)),
    'prefix': Shape('search', _search('idx', 'wor*'), 'id'),
    'wildcard': Shape('search', _search('idx', "w'wo*d*'", 'DIALECT', 2), 'id'),
    'fuzzy': Shape('search', _search('idx', f'%{_term(1)}%'), 'id', docs=FUZZY_DOCS),
    'geoshape': Shape('search', _search('idx', '@geom:[WITHIN $shape]', 'PARAMS', 2,
                                        'shape', GEO_WITHIN, 'DIALECT', 3), 'id'),
    # SORTBY: without it the cluster reply is not in distance order.
    'knn': Shape('search', _knn('idx', 'v', N_DOCS, '*'), 'id', 'asc'),
    'knn_batches': Shape('search', _knn('idx', 'v', KNN_K, f'(@n:[{KNN_MIN_DOC} +inf])',
                                        'HYBRID_POLICY', 'BATCHES', 'BATCH_SIZE', 2),
                         'id', 'asc', docs=range(KNN_MIN_DOC, KNN_MIN_DOC + KNN_K), top_k=KNN_K,
                         min_doc=KNN_MIN_DOC),
    'knn_adhoc': Shape('search', _knn('idx', 'v', KNN_K, f'(@n:[{KNN_MIN_DOC} +inf])',
                                      'HYBRID_POLICY', 'ADHOC_BF'), 'id', 'asc',
                       docs=range(KNN_MIN_DOC, KNN_MIN_DOC + KNN_K), top_k=KNN_K,
                       min_doc=KNN_MIN_DOC),
    'range': Shape('search', _search('idx', '@v:[VECTOR_RANGE $r $b]=>{$YIELD_DISTANCE_AS: d}',
                                     'PARAMS', 4, 'b', ORIGIN, 'r', RADIUS, 'SORTBY', 'd'),
                   'id', 'asc', docs=None),

    'profile_search': Shape('search', ['FT.PROFILE', 'idx', 'SEARCH', 'QUERY', 'hello',
                                       'RETURN', 1, 'n', 'LIMIT', 0, N_DOCS], 'id',
                            profile=True, group='profile'),
    'profile_sortby': Shape('aggregate', ['FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*',
                                          'LOAD', 2, '@n', '@name', *SORTED_DESC], 'n', 'desc',
                            profile=True, group='profile'),
    'profile_groupby': Shape('groupby', ['FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*',
                                         *GROUP_BY_G], 'g', profile=True, group='profile'),

    # Every doc in both lists and in the reply: the text scores all tie, so a narrower window or
    # LIMIT would pick an arbitrary subset of them on every run.
    'hybrid': Shape('hybrid', _hybrid('idx', ['KNN', 2, 'K', N_DOCS], N_DOCS, N_DOCS), '__key',
                    group='hybrid'),
    'hybrid_range': Shape('hybrid', _hybrid('idx', ['RANGE', 2, 'RADIUS', RADIUS], N_DOCS, N_DOCS),
                          '__key', group='hybrid'),

    # The stages that hold rows across cursor reads.
    # With workers the safe loader buffers rows within a read only, so this cursor holds none
    # across reads.
    'cursor': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', *CURSOR], 'n',
                    cursor=True, group='cursor'),
    'cursor_sortby': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'LOAD', 2, '@n', '@name',
                                         *SORTED_DESC, *CURSOR], 'n', 'desc', cursor=True,
                           group='cursor'),
    'cursor_normalizer': Shape('aggregate', ['FT.AGGREGATE', 'idx', 'hello', *NORMALIZED,
                                             'LOAD', 1, '@n', *CURSOR], 'n', cursor=True,
                               group='cursor'),
    # A stopped grouper yields no partial groups, so it holds nothing across a read.
    'cursor_groupby': Shape('groupby', ['FT.AGGREGATE', 'idx', '*', *GROUP_BY_G,
                                        'WITHCURSOR', 'COUNT', 2], 'g', cursor=True,
                            group='cursor'),
    'cursor_withcount': Shape('aggregate', ['FT.AGGREGATE', 'idx', '*', 'WITHCOUNT',
                                            'LOAD', 1, '@n', *CURSOR], 'n', cursor=True,
                              group='cursor'),

    # Data past every cadence (BIG_DATA_GROUPS).
    'big_stream': Shape('aggregate', ['FT.AGGREGATE', 'big', '*', 'LOAD', 1, '@n'], 'n',
                        docs=range(N_BIG), group='big'),
    'big_groupby': Shape('groupby', ['FT.AGGREGATE', 'big', '*', *GROUP_BY_G], 'g',
                         docs=range(N_BIG), group='big'),
    'big_large_limit': Shape('search', _search('big', '*', 'SORTBY', 'n', 'DESC',
                                               limit=LARGE_LIMIT), 'id', 'desc',
                             docs=range(N_BIG), group='big'),
    'big_knn_flat': Shape('search', _knn('big', 'vf', BIG_K, '*'), 'id', 'asc',
                          docs=range(BIG_K), group='big', top_k=BIG_K),
    'big_knn_hnsw': Shape('search', _knn('big', 'vh', BIG_K, '*', 'EF_RUNTIME', BIG_EF_RUNTIME),
                          'id', 'asc', docs=None, group='big', top_k=BIG_K),
    'big_hybrid_window': Shape('hybrid', _hybrid('big', ['KNN', 2, 'K', N_BIG], N_BIG, N_BIG),
                               '__key', docs=range(N_BIG), group='big'),
}
GROUPS = ('core', 'profile', 'hybrid', 'cursor', 'big')
# Gated to one protocol and, in a cluster, to pressure on every process (the coordinator's request
# and the other shards'), to keep the run short.
BIG_DATA_GROUPS = ('big',)


def _pairs(flat):
    return {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}


def _parse(shape, res):
    """(rows as dicts, warnings or None where the protocol has no warning channel, total or
    None)."""
    kind, resp3 = shape.kind, isinstance(res, dict)
    if shape.profile:
        res = res['Results'] if resp3 else res[0]
    if kind == 'hybrid':
        if resp3:
            return [dict(r) for r in res['results']], list(res['warnings']), None
        rows = res[res.index('results') + 1]
        return [_pairs(r) for r in rows], list(res[res.index('warnings') + 1]), None
    if resp3:
        if kind == 'search':
            rows = [{'id': r['id'], **r.get('extra_attributes', {})} for r in res['results']]
            return rows, list(res['warning']), res['total_results']
        total = res['total_results'] if shape.counted else None
        return [dict(r['extra_attributes']) for r in res['results']], list(res['warning']), total
    if kind == 'search':
        return [{'id': res[i], **_pairs(res[i + 1])} for i in range(1, len(res), 2)], None, res[0]
    return [_pairs(r) for r in res[1:]], None, res[0] if shape.counted else None


class Reply:
    """One pressured run: rows, warnings, or the error it ended with. `total` is the reply's total
    count, kept where it counts the matches (Shape.counted); `reads_total` holds it for every cursor
    read. `reads` holds each cursor read's warnings (RESP3); `embedded_error` whether an error came
    inside a reply rather than as the reply."""
    def __init__(self, rows=(), warnings=None, error=None, total=None, reads=(), reads_total=()):
        self.rows, self.warnings, self.error, self.total = list(rows), warnings, error, total
        self.reads, self.reads_total = list(reads), list(reads_total)
        self.read_rows = []
        self.embedded_error = False


def _has_error(res):
    if isinstance(res, Exception):
        return True
    if isinstance(res, dict):
        return any(_has_error(v) for v in res.values())
    if isinstance(res, (list, tuple)):
        return any(_has_error(v) for v in res)
    return False


def _run_once(env, shape):
    if not shape.cursor:
        try:
            res = env.cmd(*shape.query)
        except redis_exceptions.ResponseError as e:
            return Reply(error=str(e))
        rows, warnings, total = _parse(shape, res)
        got = Reply(rows, warnings, total=total)
        got.embedded_error = _has_error(res)
        return got

    rows, warnings, reads, embedded = [], [] if env.protocol == 3 else None, [], False
    total = None
    read_rows, reads_total = [], []
    try:
        res, cid = env.cmd(*shape.query)
    except redis_exceptions.ResponseError as e:
        return Reply(error=str(e))
    for _ in range(MAX_CURSOR_READS):
        embedded |= _has_error(res)
        chunk, chunk_warnings, chunk_total = _parse(shape, res)
        if total is None:
            total = chunk_total
        rows += chunk
        read_rows.append(len(chunk))
        if shape.kind != 'groupby':
            # A grouped cursor's reads after the first report a total of 0.
            reads_total.append(chunk_total)
        if warnings is not None:
            warnings += chunk_warnings
            reads.append(chunk_warnings)
        if cid == 0:
            break
        try:
            res, cid = env.cmd('FT.CURSOR', 'READ', shape.index, cid)
        except redis_exceptions.ResponseError as e:
            got = Reply(rows, warnings, error=str(e), total=total, reads=reads,
                        reads_total=reads_total)
            got.embedded_error = embedded
            return got
    else:
        env.assertTrue(False, message=('cursor did not end', shape.query))
    got = Reply(rows, warnings, total=total, reads=reads, reads_total=reads_total)
    got.embedded_error = embedded
    got.read_rows = read_rows
    return got


def _run(env, shape, label):
    """Runs `shape` to its end (every cursor read). A reply that does not come within the deadline
    plus REPLY_BOUND_S fails here, naming the cell."""
    with TimeLimit(TIMEOUT_MS / 1000 + REPLY_BOUND_S, f'reply hung: {label}'):
        return _run_once(env, shape)


def _targets(env, where):
    """The connection of each process that gets the pressure. The coordinator is the process
    `env.cmd` talks to; it also hosts a shard, which 'shards' leaves unpressured."""
    if not env.isCluster():
        return [env.getConnection()]
    first = 2 if where == 'shards' else 1
    return [env.getConnection(i) for i in range(first, env.shardsCount + 1)]


def _pressure(targets, *args):
    for conn in targets:
        conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', *args)


def _arm(targets, at_call):
    _pressure(targets, 'AT_CALL', at_call)


def _calls(targets):
    """Each armed process's calls counted since it was armed. A process fired iff its count
    reached its armed position: calls that return on a stop already requested are not counted."""
    return [conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[5]
            for conn in targets]


def _positions(calls):
    if calls <= MAX_POSITIONS:
        return list(range(1, calls + 1))
    rest = MAX_POSITIONS - EARLY_POSITIONS
    late = {EARLY_POSITIONS + round(i * (calls - EARLY_POSITIONS) / rest)
            for i in range(1, rest + 1)}
    return sorted(set(range(1, EARLY_POSITIONS + 1)) | late)


def _key_of(shape, row):
    return str(row.get(shape.key))


def _doc_number(key):
    """The number a doc key (`doc<i>`, `b<i>`) or a numeric row key carries."""
    return int(float(''.join(c for c in key if c.isdigit() or c == '.')))


def _n_of(row):
    return float(row['n'])


def _oom_counters(env):
    """The OOM error and warning counters, shard and coordinator sections, summed over every
    process: a stop is counted by the process it stopped, which in RESP2 may not tell the
    coordinator."""
    errors = warnings = 0
    for conn in env.getOSSMasterNodesConnectionList():
        info = conn.execute_command('INFO', WARN_ERR_SECTION, COORD_WARN_ERR_SECTION)
        errors += int(info[OOM_ERROR_SHARD_METRIC]) + int(info[OOM_ERROR_COORD_METRIC])
        warnings += int(info[OOM_WARNING_SHARD_METRIC]) + int(info[OOM_WARNING_COORD_METRIC])
    return errors, warnings


def _canonical(value):
    if isinstance(value, dict):
        return repr(sorted((k, _canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return repr(sorted(_canonical(v) for v in value))
    return repr(value)


class Cell:
    """Checks the replies of one matrix cell against the complete result."""
    def __init__(self, env, shape, where, complete, label):
        self.env, self.shape, self.where, self.label = env, shape, where, label
        self.complete = complete
        self.complete_keys = [_key_of(shape, r) for r in complete.rows]
        self.complete_by_key = {_key_of(shape, r): r for r in complete.rows}
        self.complete_counts = {_key_of(shape, r): int(r['c']) for r in complete.rows} \
            if shape.kind == 'groupby' else None
        self.index_order = sorted(self.complete_keys, key=_doc_number)
        self.universe = self._universe()
        # A doc number's shard, in a cluster.
        self.shard_of = {}
        if env.isCluster():
            prefix = 'doc' if shape.index == 'idx' else 'b'
            for i, conn in enumerate(env.getOSSMasterNodesConnectionList()):
                for k in conn.execute_command('KEYS', f'{prefix}*'):
                    self.shard_of[_doc_number(k)] = i

    def _universe(self):
        """The rows a stopped reply may hold. Fusion re-ranks, so a cut FT.HYBRID subquery lets
        any doc in. In a cluster a KNN merges each shard's top K, so a stopped shard lets the
        others' lower rows in: exactly those for brute force, any doc for approximate HNSW."""
        shape, env = self.shape, self.env
        if shape.kind == 'hybrid' or (shape.top_k and env.isCluster() and shape.docs is None):
            return set(_index_keys(shape.index))
        if shape.top_k and env.isCluster():
            prefix = 'doc' if shape.index == 'idx' else 'b'
            universe = set()
            for conn in env.getOSSMasterNodesConnectionList():
                keys = sorted((k for k in conn.execute_command('KEYS', f'{prefix}*')
                               if _doc_number(k) >= shape.min_doc), key=_doc_number)
                universe |= set(keys[:shape.top_k])
            return universe
        return set(self.complete_keys)

    def is_complete(self, got):
        if got.error is not None:
            return False
        if self.shape.kind == 'groupby':
            # Reducer lists (TOLIST, COLLECT) come in no fixed order.
            rows = sorted(map(_canonical, got.rows)) == sorted(map(_canonical, self.complete.rows))
            return rows and (got.total is None or got.total == self.complete.total)
        if self.shape.kind == 'hybrid':
            # Tied fusion scores may come back in another order; their payloads are scores.
            return sorted(_key_of(self.shape, r) for r in got.rows) == sorted(self.complete_keys)
        if self.shape.order or not self.env.isCluster():
            rows_match = got.rows == self.complete.rows
        else:
            def by_key(rows):
                return sorted(rows, key=lambda r: _key_of(self.shape, r))
            rows_match = by_key(got.rows) == by_key(self.complete.rows)
        return rows_match and (got.total is None or got.total == self.complete.total)

    def check(self, got, on_oom, at_call, fired, counters):
        """The invariants of one reply, numbered as referred to below:
        1. it arrives within the deadline plus REPLY_BOUND_S (_run fails it otherwise);
        2. under ON_OOM FAIL a fired stop replies the OOM error, never a short reply;
        3. without a stop it is the complete result, count included, with no warning;
        4. under RETURN its rows are known, once each, in order, with a RESP3 warning whenever
           they differ;
        5. one stop shape: no error inside a reply, no error with rows, no repeated warning;
        6. the stop is counted in INFO (_sweep checks that nothing is left behind).
        `fired`: an armed process reached its armed call. `counters`: the change of the OOM error
        and warning counters over the run. Returns whether the reply shows the stop."""
        env = self.env
        msg = (self.label, f'at_call={at_call}', f'fired={fired}', got.error, got.rows,
               got.warnings, got.total, 'reads', list(zip(got.read_rows, got.reads)))

        # 5. An error carries no rows (but the cursor reads it ended); a warning comes once per
        # read and is an OOM one.
        env.assertFalse(got.embedded_error, message=('error inside a reply',) + msg)
        if got.warnings is not None:
            env.assertTrue(set(got.warnings) <= OOM_WARNINGS, message=('non-OOM warning',) + msg)
            for read in got.reads or [got.warnings]:
                env.assertEqual(len(read), len(set(read)), message=('repeated warning',) + msg)
        if got.error is not None and not self.shape.cursor:
            env.assertEqual(got.rows, [], message=('error with rows',) + msg)

        complete = self.is_complete(got)
        if on_oom == 'ignore' or not fired:
            # 3. Nothing stopped: the complete result, count included, and no warning.
            env.assertTrue(complete, message=('not complete without a stop',) + msg)
            if got.warnings is not None:
                env.assertEqual(got.warnings, [], message=('warning without a stop',) + msg)
            # A cursor's later reads repeat the count.
            env.assertEqual({t for t in got.reads_total if t is not None} - {self.complete.total},
                            set(), message=('read total without a stop',) + msg)
            env.assertEqual(counters, (0, 0), message=('counted without a stop',) + msg)
            return False

        if got.error is not None:
            # 2. FAIL: the OOM error, never a timeout or another error.
            env.assertContains(OOM_QUERY_ERROR, got.error, message=msg)
            env.assertEqual(on_oom, 'fail', message=('error under RETURN',) + msg)
            # 6. The stop is counted as an error: once standalone, by each stopped process in a
            # cluster.
            env.assertGreaterEqual(counters[0], 1, message=('error not counted',) + msg)
            if not env.isCluster():
                env.assertEqual(counters, (1, 0), message=('error not counted once',) + msg)
            self._check_rows(got, msg)
            return True

        if on_oom == 'fail':
            # 2. FAIL: a stop that fired fails the query, never a short reply.
            env.assertTrue(False, message=('fired without the OOM error',) + msg)
            return False

        # 4. RETURN: known rows once each, in order, and a warning whenever the reply differs.
        self._check_rows(got, msg)
        if got.total is not None and not complete:
            # A cut reply counts at least its rows and no more than the complete result.
            env.assertTrue(len(got.rows) <= got.total <= self.complete.total,
                           message=('total not consistent with the rows',) + msg)
            for total in got.reads_total:
                env.assertTrue(len(got.rows) <= total <= self.complete.total,
                               message=('read total not consistent with the rows',) + msg)
        if got.warnings is not None:
            if not complete:
                env.assertNotEqual(got.warnings, [], message=('cut without a warning',) + msg)
            if self.shape.cursor and not complete and not env.isCluster():
                # The read that ends a query its own pipeline cut carries the warning. In a
                # cluster a shard's stop is warned in the read that holds that shard's reply
                # instead.
                env.assertNotEqual(got.reads[-1], [],
                                   message=('warning not on the last read',) + msg)
        # 6. A reply that shows the stop is counted.
        shown = bool(got.warnings) or not complete
        if shown:
            env.assertEqual(counters[0], 0, message=('warning counted as an error',) + msg)
            env.assertGreaterEqual(counters[1], 1, message=('warning not counted',) + msg)
        return shown

    def _check_prefix(self, keys, complete_keys, index_order, msg):
        """Rows are read in order. A stage stopped while it filled holds the first j rows of the
        index order and sends them all, in the result's order: j = len(keys). A stop while
        sending keeps a prefix of the complete result: j = all. With one stopped process this
        holds per shard in a cluster too: a shard's stage, or the coordinator's, which holds a
        prefix of each shard's stream. Under pressure on every process the coordinator may stop
        part-way through what a stopped shard sent, so any j in between."""
        env = self.env
        rank = {k: r for r, k in enumerate(complete_keys)}
        def sent(j):
            held = sorted(index_order[:j], key=lambda k: rank.get(k, len(rank) + _doc_number(k)))
            return held[:len(keys)]
        if env.isCluster() and self.where == 'all':
            ends = range(len(keys), len(index_order) + 1)
        else:
            ends = (len(keys), len(index_order))
        env.assertTrue(any(keys == sent(j) for j in ends),
                       message=('not a prefix',) + msg)

    def _check_rows(self, got, msg):
        """Rows of a stopped reply: known rows once each, in the complete result's order."""
        env = self.env
        keys = [_key_of(self.shape, r) for r in got.rows]
        env.assertEqual(len(keys), len(set(keys)), message=('duplicate rows',) + msg)
        env.assertTrue(set(keys) <= self.universe, message=('unknown rows',) + msg)
        if self.shape.kind == 'groupby':
            for r in got.rows:
                # A returned group holds at least one row.
                most = self.complete_counts.get(_key_of(self.shape, r), 0)
                env.assertTrue(1 <= int(r['c']) <= most, message=msg)
                if 'list' in r:
                    # Every `n` is unique, so each reducer sees the group's rows once, partial
                    # group or not.
                    env.assertEqual({len(r['list']), int(r['distinct']), len(r['rows'])},
                                    {int(r['c'])}, message=('reducer payload',) + msg)
        if self.shape.kind == 'hybrid':
            # RLTest formats the full reply in the assertion message even on success.
            invalid_scores = [r for r in got.rows
                              if not math.isfinite(float(r.get('__score', 'nan')))]
            env.assertFalse(invalid_scores, message=('non-finite hybrid scores', invalid_scores) + msg)
        if self.shape.order:
            ns = [_n_of(r) for r in got.rows]
            env.assertEqual(ns, sorted(ns, reverse=self.shape.order == 'desc'), message=msg)
        if self.shape.kind not in ('groupby', 'hybrid'):
            if not self.env.isCluster():
                self._check_prefix(keys, self.complete_keys, self.index_order, msg)
            elif self.shape.docs is not None or not self.shape.top_k:
                # Each shard's rows are a prefix of what that shard sends (a stop on the shard,
                # or rows its replies or cursor chunks had delivered when the coordinator
                # stopped).
                for shard in set(self.shard_of.values()):
                    def mine(ks):
                        return [k for k in ks if self.shard_of.get(_doc_number(k)) == shard]
                    order = sorted(mine(self.universe), key=_doc_number)
                    self._check_prefix(mine(keys), mine(self.complete_keys), order,
                                       msg + (f'shard {shard}',))
        # A kept row is the complete result's row for its key, or the doc's own for a KNN row
        # outside it; GROUPBY counts may be partial and hybrid fusion scores change with what a
        # cut subquery kept.
        if self.shape.kind not in ('groupby', 'hybrid'):
            for r in got.rows:
                key = _key_of(self.shape, r)
                if key in self.complete_by_key:
                    env.assertEqual(r, self.complete_by_key[key], message=('row payload',) + msg)
                else:
                    env.assertEqual(int(_n_of(r)), _doc_number(key), message=('row payload',) + msg)


CONFIGS = ('ON_OOM', 'ON_TIMEOUT', 'WORKERS', 'TIMEOUT')


def _get_config(env, name):
    res = env.cmd(config_cmd(), 'GET', name)
    return res[name] if isinstance(res, dict) else res[0][1]


def _set_policies(env, on_oom, on_timeout):
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'ON_OOM', on_oom)
    verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'ON_TIMEOUT', on_timeout)


def _index_keys(index):
    return [f'doc{i}' for i in range(N_DOCS)] if index == 'idx' else [f'b{i}' for i in range(N_BIG)]


def _vector(i):
    return np.array([float(i), float(i)], dtype=np.float32).tobytes()


def _create_indexes(env, big):
    # Without workers the HNSW index is built inline, so every run searches the same graph.
    set_workers(env, 0)
    env.expect('FT.CREATE', 'idx', 'PREFIX', 1, 'doc', 'SCHEMA', 'name', 'TEXT',
               'n', 'NUMERIC', 'SORTABLE', 'g', 'NUMERIC', 'SORTABLE', 'geom', 'GEOSHAPE', 'FLAT',
               'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    waitForIndexFinishScan(env, 'idx')
    conn = getConnectionByEnv(env)
    for i in range(N_DOCS):
        conn.execute_command('HSET', f'doc{i}', 'name', f'hello {_term(i)}', 'n', i,
                             'g', i % N_GROUPS, 'geom', f'POINT({i} {i})', 'v', _vector(i))
    waitForIndexFinishScan(env, 'idx')
    if not big:
        return
    env.expect('FT.CREATE', 'big', 'PREFIX', 1, 'b', 'SCHEMA', 'name', 'TEXT',
               'n', 'NUMERIC', 'SORTABLE', 'g', 'NUMERIC', 'SORTABLE',
               'vf', 'VECTOR', 'FLAT', 8, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2',
               'BLOCK_SIZE', BIG_BLOCK_SIZE,
               'vh', 'VECTOR', 'HNSW', 8, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2',
               'M', 4).ok()
    waitForIndexFinishScan(env, 'big')
    pipe = conn.pipeline(transaction=False)
    for i in range(N_BIG):
        pipe.execute_command('HSET', f'b{i}', 'name', 'hello', 'n', i, 'g', i % N_GROUPS,
                             'vf', _vector(i), 'vh', _vector(i))
    pipe.execute()
    waitForIndexFinishScan(env, 'big')
    for conn in env.getOSSMasterNodesConnectionList():
        # Every shard holds more rows than the memory read interval.
        interval = conn.execute_command(debug_cmd(), 'MEMORY_PRESSURE', 'STATUS')[7]
        env.assertGreater(len(conn.execute_command('KEYS', 'b*')), interval)


def _open_cursors(env, index):
    """Client and coordinator-to-shard cursors on `index` (the coordinator's FT.INFO sums the
    shards)."""
    stats = getCursorStats(env, index)
    return int(stats.get('index_total', 0)) + int(stats.get('index_total_internal', 0))


def _expect_no_open_cursors(env, index, label):
    # A coordinator frees its shard cursors asynchronously after the client's cursor ends.
    with TimeLimit(10, f'cursor left open: {label}'):
        while _open_cursors(env, index):
            time.sleep(0.01)


def _matrix(env, where, group):
    """Sweeps every shape of `group` x ON_OOM x ON_TIMEOUT x WORKERS cell with pressure on
    `where`."""
    shapes = [name for name, shape in SHAPES.items() if shape.group == group]
    saved = {name: _get_config(env, name) for name in CONFIGS}
    targets = _targets(env, where)
    try:
        _create_indexes(env, big=group == 'big')
        verify_command_OK_on_all_shards(env, config_cmd(), 'SET', 'TIMEOUT', TIMEOUT_MS)
        # The complete results, the oracle of every cell; each cell's unpressured run must equal
        # them under its own policies.
        cells = {}
        for name in shapes:
            label = (where, name, f'RESP{env.protocol}')
            complete = _run(env, SHAPES[name], label)
            env.assertEqual(complete.error, None, message=label)
            _expect_seeded(env, SHAPES[name], complete, label)
            cells[name] = Cell(env, SHAPES[name], where, complete, label)
        for workers in WORKER_COUNTS:
            set_workers(env, workers)
            for on_timeout in ON_TIMEOUT_POLICIES:
                for on_oom in ON_OOM_POLICIES:
                    if on_oom == 'ignore' and on_timeout != ON_TIMEOUT_POLICIES[0]:
                        # Nothing stops under IGNORE, so ON_TIMEOUT cannot matter.
                        continue
                    _set_policies(env, on_oom, on_timeout)
                    for name in shapes:
                        cells[name].label = (where, name, f'ON_OOM {on_oom}',
                                             f'ON_TIMEOUT {on_timeout}', f'WORKERS {workers}',
                                             f'RESP{env.protocol}')
                        if on_oom == 'ignore':
                            _ignore_sweep(env, cells[name])
                        else:
                            _sweep(env, targets, cells[name], on_oom)
    finally:
        _pressure(_targets(env, 'all'), 'RESET')
        set_workers(env, saved['WORKERS'])
        for name in CONFIGS:
            if name != 'WORKERS':
                verify_command_OK_on_all_shards(env, config_cmd(), 'SET', name, saved[name])


def _expect_seeded(env, shape, complete, label):
    """The complete result is the oracle of every pressured run, so it must match the seeded data
    (see _create_indexes) rather than merely be nonempty."""
    rows = complete.rows
    if shape.kind == 'groupby':
        n = len(shape.docs)
        env.assertEqual({int(float(r['g'])): int(r['c']) for r in rows},
                        {g: n // N_GROUPS for g in range(N_GROUPS)}, message=label)
        return
    keys = [_key_of(shape, r) for r in rows]
    env.assertEqual(len(keys), len(set(keys)), message=('duplicate rows',) + label)
    if shape.kind in ('search', 'hybrid'):
        docs = [_doc_number(k) for k in keys]
    else:
        docs = [int(_n_of(r)) for r in rows]
    env.assertTrue(set(docs) <= set(range(len(_index_keys(shape.index)))), message=label)
    if shape is SHAPES['range']:
        # VECTOR_RANGE sits on the radius boundary, so only its interior is pinned.
        env.assertTrue(set(range(RADIUS_DOCS)) <= set(docs) <= set(range(RADIUS_DOCS + 1)),
                       message=('range rows',) + label)
    elif shape.docs is not None:
        env.assertEqual(sorted(docs), sorted(shape.docs), message=label)
    else:
        env.assertGreater(len(docs), 0, message=label)
    if shape.kind == 'search':
        for r, doc in zip(rows, docs):
            env.assertEqual(int(_n_of(r)), doc, message=('row payload',) + label)
        env.assertEqual(complete.total, len(rows), message=('total_results',) + label)


def _pressured_run(env, targets, shape, at_call, label):
    """Runs `shape` armed at `at_call`; returns the reply, the most calls an armed process counted,
    whether a stop fired and the change of the OOM counters."""
    before = _oom_counters(env)
    _arm(targets, at_call)
    try:
        got = _run(env, shape, label + (f'at_call={at_call}',))
        # A coordinator may reply while shards still finish their stopped part, and frees their
        # cursors after it; the counts and counters are read once they are gone.
        if shape.cursor or env.isCluster():
            _expect_no_open_cursors(env, shape.index, label + (f'at_call={at_call}',))
        calls = _calls(targets)
        after = _oom_counters(env)
    finally:
        _pressure(targets, 'RESET')
    fired = any(n >= at_call for n in calls)
    return got, max(calls), fired, (after[0] - before[0], after[1] - before[1])


def _sweep(env, targets, cell, on_oom):
    shape, label = cell.shape, cell.label
    got, calls, _, counters = _pressured_run(env, targets, shape, NEVER, label)
    cell.check(got, on_oom, NEVER, False, counters)
    env.assertGreater(calls, 0, message=('no checkpoint call',) + label)

    shown = inert_followed = False
    for at_call in _positions(calls):
        got, _, fired, counters = _pressured_run(env, targets, shape, at_call, label)
        stopped = cell.check(got, on_oom, at_call, fired, counters)
        shown |= stopped
        # 6. No state left behind (no open cursor: _pressured_run) and the next unpressured run is
        # complete. A fired stop the reply does not show still marked the request; once per sweep
        # is enough to see that it left nothing behind.
        inert = fired and not stopped and not inert_followed
        if stopped or inert:
            inert_followed |= inert
            after, _, _, counters = _pressured_run(env, targets, shape, NEVER, label)
            cell.check(after, on_oom, NEVER, False, counters)
    # Sites stop at positions 1 to 3 (the build checks) whatever the later ones do, so this only
    # shows that the pressure reaches the product.
    env.assertTrue(shown, message=('no position showed the stop',) + label)


def _ignore_sweep(env, cell):
    """ON_OOM IGNORE: with pressure on every call of every process, the reply is complete."""
    targets = env.getOSSMasterNodesConnectionList()
    before = _oom_counters(env)
    _pressure(targets, 'READ_INTERVAL', 1)
    _pressure(targets, 'RATIO', 1)
    try:
        got = _run(env, cell.shape, cell.label)
    finally:
        _pressure(targets, 'RESET')
    after = _oom_counters(env)
    cell.check(got, 'ignore', 'every call', True, (after[0] - before[0], after[1] - before[1]))


def _define_tests():
    """One test per topology, pressure target, shape group and protocol, so a hung shape fails its
    own test only."""
    cases = [  # (name, cluster, where)
        ('standalone', False, 'all'),
        ('shards', True, 'shards'),
        ('every_process', True, 'all'),
    ]
    for name, cluster, where in cases:
        for group in GROUPS:
            for protocol in (3, 2):
                if group in BIG_DATA_GROUPS and (protocol != 3 or where != 'all'):
                    continue
                if cluster and protocol == 2 and where != 'all':
                    # A runtime trade-off: a cluster RESP2 run is only under pressure on every
                    # process.
                    continue
                def test(env, where=where, group=group):
                    if group in BIG_DATA_GROUPS and env.isCluster() and env.shardsCount != 3:
                        # N_BIG is sized so that each of 3 shards holds more than the read interval.
                        env.skip()
                    _matrix(env, where, group)
                test.__name__ = f'test_matrix_{name}_{group}_resp{protocol}'
                test.__doc__ = (f'The {group} shapes with pressure on {where} '
                                f'({"cluster" if cluster else "standalone"}), RESP{protocol}.')
                skip_args = {'cluster': False, 'min_shards': 2} if cluster else {'cluster': True}
                globals()[test.__name__] = skip(**skip_args)(env_spec(protocol=protocol)(test))


_define_tests()
