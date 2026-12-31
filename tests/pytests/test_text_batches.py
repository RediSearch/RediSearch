# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Compare ranked text unions with ordinary reads on the same index snapshot."""

from contextlib import contextmanager

from common import (
    NEVER_DECODE, debug_cmd, env_spec, forceInvokeGC, getConnectionByEnv, getIsAggregateResultsPaused,
    isEnableAssertEnabled, resetAggregateResultsDebug, run_command_on_all_shards,
    setPauseAfterAggregateResult, skip, skipIfNoEnableAssert, to_dict,
    verify_command_OK_on_all_shards, waitForIndex, wait_for_condition,
)
from test_coord_memory_checkpoints import (
    TIMEOUT_WARNING, run_in_thread, sync_point, unblock_search_by_timeout, wait_for_sync_point,
)
from test_doc_table_hot_bypass import SWITCH, _hotRows
from test_query_memory_checkpoints import (
    COORD_OOM_WARNING, expect_oom_error_at_call, ids, run_at_call,
)

RANKED = ('FT.SEARCH', 'idx', 'alpha|beta', 'NOCONTENT', 'VERBATIM', 'WITHSCORES',
          'SCORER', 'BM25STD', 'LIMIT', 0, 10, 'DIALECT', 2)


@contextmanager
def _setting(env, name, value):
    """Restore each shard's own setting, including on a failed comparison."""
    shards = env.getOSSMasterNodesConnectionList()
    previous = [to_dict(c.execute_command('CONFIG', 'GET', name))[name] for c in shards]
    try:
        verify_command_OK_on_all_shards(env, 'CONFIG', 'SET', name, value)
        yield
    finally:
        for conn, old in zip(shards, previous):
            env.assertEqual(conn.execute_command('CONFIG', 'SET', name, old), 'OK')


def _text_counter(env, name):
    """Read an assertion-build text counter across all shards."""
    return sum(run_command_on_all_shards(env, debug_cmd(), 'HOT_BYPASS_ROWS', name))


def _compare(env, query, *, batch=True, run=None, hot_rows=None, skipped=None):
    """Check exact reply parity in every build and prove each route in assertion builds."""
    check_route = isEnableAssertEnabled(env)
    replies = []
    for bypass in ('no', 'yes'):
        with _setting(env, SWITCH, bypass):
            if check_route:
                before = _text_counter(env, 'TEXT_DRAINS')
                if skipped is not None:
                    before_skips = _text_counter(env, 'TEXT_SKIPPED')
            if hot_rows is not None:
                rows = _hotRows(env)
            # Keep RESP2 scores as their original strings, including the last digit.
            reply = run() if run else env.cmd(*query, **{NEVER_DECODE: []})
            if check_route:
                expected = int(bypass == 'yes' and batch)
                env.assertEqual(_text_counter(env, 'TEXT_DRAINS') - before, expected,
                                message=(query, bypass))
                if skipped is not None:
                    delta = _text_counter(env, 'TEXT_SKIPPED') - before_skips
                    env.assertEqual(delta, skipped if bypass == 'yes' else 0, message=(query, bypass))
            if hot_rows is not None:
                env.assertEqual(_hotRows(env) - rows, hot_rows if bypass == 'yes' else 0,
                                message=(query, bypass))
            replies.append(reply)
    env.assertEqual(replies[1], replies[0], message=query)
    return replies[1]


def _create(env, *options):
    """The second text field supplies postings that a segment-only query must reject."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', 'rank',
               *options, 'SCHEMA', 'segment', 'TEXT', 'NOSTEM', 'title', 'TEXT', 'NOSTEM',
               'category', 'TAG', 'SORTABLE', 'n', 'NUMERIC', 'SORTABLE').ok()


def _ties(env, *options):
    """Every row has the same length and both prefix expansions in the same field."""
    _create(env, *options)
    conn = getConnectionByEnv(env)
    for i in range(320):
        conn.execute_command('HSET', f'doc:{i}', 'segment', 'alpha alpine beta',
                             'category', 'even' if i % 2 == 0 else 'odd', 'n', i)
    return conn


@skip(cluster=True)
def test_ranked_pages_and_field_masks(env):
    """Field misses, repeated terms and leaf retirements preserve every score and page."""
    _create(env)
    conn = getConnectionByEnv(env)
    with conn.pipeline(transaction=False) as pipe:
        for i in range(1, 1151):
            # Two terms end together, a third ends later. The other three cross a window.
            terms = ['alpha'] * (1 + i % 3) + ['beta'] * (i % 4) + ['gamma'] * (i % 7)
            if i <= 257:
                terms += ['cedar', 'cider']
            if i <= 518:
                terms.append('birch')
            pipe.execute_command('HSET', f'doc:{i}', 'n', i,
                                 'segment', ' '.join(terms) if i % 5 else 'outside',
                                 'title', 'heading' if i % 5 else 'alpha beta gamma')
        pipe.execute()

    direct = ('FT.SEARCH', 'idx', '(@segment:(alpha|beta|gamma))=>{$weight:1.0;}',
              'NOCONTENT', 'VERBATIM', 'WITHSCORES', 'SCORER', 'BM25STD',
              'LIMIT', 0, 10, 'DIALECT', 2, 'TIMEOUT', 0)
    page = _compare(env, direct, hot_rows=920)
    env.assertEqual((page[0], len(page)), (920, 21), message=page)

    with _setting(env, 'search-default-scorer', 'BM25STD'):
        union = ('FT.SEARCH', 'idx', '@segment:(alpha|beta|gamma)', 'VERBATIM', 'DIALECT', 2)
        env.assertEqual(_compare(env, (*union, 'NOCONTENT', 'WITHCOUNT')), [920, *page[1::2]])
        loaded = _compare(env, (*union, 'WITHOUTCOUNT', 'WITHSCORES', 'RETURN', 2, 'segment', 'n',
                                'LIMIT', 3, 4))
        env.assertEqual((loaded[0], loaded[1::3], loaded[2::3]), (4, page[7:15:2], page[8:15:2]),
                        message=loaded)
        last = _compare(env, (*union, 'NOCONTENT', 'WITHSCORES', 'LIMIT', 918, 7))
        env.assertEqual((last[0], len(last)), (920, 5), message=last)

    # Return every visible score, including those after the first children drop out.
    query = ('FT.SEARCH', 'idx', '@segment:(cedar|alpha|cider|birch|beta|gamma|alpha|absent)',
             'NOCONTENT', 'VERBATIM', 'WITHSCORES', 'LIMIT', 0, 1024, 'DIALECT', 2)
    full = _compare(env, query)
    env.assertEqual(set(full[1::2]), {f'doc:{i}'.encode() for i in range(1, 1151) if i % 5})
    env.assertEqual((full[0], len(full)), (920, 1841), message=full)


@skip(cluster=True)
def test_competitive_scoring_waits_for_a_full_heap(env):
    """The first window's only hit cannot set a score floor for a page of two."""
    _create(env)
    with getConnectionByEnv(env).pipeline(transaction=False) as pipe:
        pipe.execute_command('HSET', 'doc:1', 'segment', 'alpha beta')
        for i in range(2, 1025):
            pipe.execute_command('HSET', f'doc:{i}', 'segment', 'outside')
        # Doc 1025 fills the heap. A premature floor would skip the next word's winner.
        for i in range(1025, 2049):
            text = 'alpha alpha alpha' if i == 1089 else 'alpha'
            pipe.execute_command('HSET', f'doc:{i}', 'segment', text)
        pipe.execute()

    query = ('FT.SEARCH', 'idx', 'alpha|beta', 'NOCONTENT', 'VERBATIM', 'WITHSCORES',
             'SCORER', 'BM25STD', 'WITHCOUNT', 'LIMIT', 0, 2, 'DIALECT', 2)
    reply = _compare(env, query, hot_rows=1025, skipped=0)
    env.assertEqual((reply[0], reply[1::2]), (1025, [b'doc:1', b'doc:1089']), message=reply)
    env.assertGreater(float(reply[2]), float(reply[4]), message=reply)


@skip(cluster=True)
def test_competitive_scoring_keeps_exact_count_and_ties(env):
    """Count common hits even when only rare terms can displace the first window's winners."""
    _create(env)
    conn = getConnectionByEnv(env)
    # Only doc:1024 evicts the last alpha-only hit. The next window must use the
    # new heap minimum even though minScore still reflects the evicted hit.
    with conn.pipeline(transaction=False) as pipe:
        for i in range(1, 2051):
            text = 'alpha'
            if i <= 3:
                text = 'alpha beta extra words'
            elif i in (1024, 1025, 2048, 2049):
                text = 'alpha beta'
            elif i in (2047, 2050):
                text = 'alpha beta gamma'
            pipe.execute_command('HSET', f'doc:{i}', 'segment', text)
        pipe.execute()
    env.assertEqual(conn.execute_command('DEL', 'doc:2047'), 1)

    query = ('FT.SEARCH', 'idx', 'alpha|beta|gamma', 'NOCONTENT', 'VERBATIM', 'WITHSCORES',
             'SCORER', 'BM25STD', 'WITHCOUNT', 'LIMIT', 0, 4, 'DIALECT', 2)
    # The second window has two tied contenders and one deleted match. The final two IDs
    # add another tie and a stronger winner, which displaces the last tie by document ID.
    reply = _compare(env, query, hot_rows=2049, skipped=1024 - 3)
    env.assertEqual((reply[0], reply[1::2]),
                    (2049, [b'doc:2050', b'doc:1024', b'doc:1025', b'doc:2048']), message=reply)
    env.assertEqual(reply[4::2], [reply[4]] * 3, message=reply)
    env.assertGreater(float(reply[2]), float(reply[4]), message=reply)
    if isEnableAssertEnabled(env):
        env.expect(debug_cmd(), 'HOT_BYPASS_ROWS', b'TEXT_SKIPPED\x00extra').error().contains(
            'wrong number of arguments')


def _early_winners(env, *, beta_docs):
    """Fill the heap with rare-term hits before eight common hits in the second window."""
    _create(env)
    conn = getConnectionByEnv(env)
    with conn.pipeline(transaction=False) as pipe:
        for i in range(1, 1033):
            text = 'alpha beta' if i <= beta_docs else 'alpha'
            pipe.execute_command('HSET', f'doc:{i}', 'segment', text)
        pipe.execute()
    return conn


@skip(cluster=True)
@env_spec(moduleArgs='GC_POLICY FORK FORK_GC_RUN_INTERVAL 3600 FORK_GC_CLEAN_THRESHOLD 0')
def test_competitive_scoring_after_fork_gc_and_reload(env):
    """Read rewritten postings and require unit scores again after restoring the index."""
    conn = _early_winners(env, beta_docs=11)
    env.assertEqual(conn.execute_command('DEL', 'doc:6'), 1)
    conn.execute_command('HSET', 'doc:123', 'segment', 'outside')
    postings = (debug_cmd(), 'DUMP_INVIDX', 'idx', 'beta')
    winners = [i for i in range(1, 12) if i != 6]
    env.expect(*postings).equal(list(range(1, 12)))
    forceInvokeGC(env)
    env.expect(*postings).equal(winners)

    query = (*RANKED, 'WITHCOUNT')

    def check_ties(skipped=None):
        """Reload can reassign IDs, so only compare tie order within each snapshot."""
        page = _compare(env, query, hot_rows=1030, skipped=skipped)
        env.assertEqual(page[0], 1030, message=page)
        env.assertEqual(set(page[1::2]), {f'doc:{i}'.encode() for i in winners}, message=page)
        env.assertEqual(page[2::2], [page[2]] * len(winners), message=page)

    check_ties(skipped=1032 - 1024)
    conn.execute_command('HSET', 'doc:1', 'rank', 0.5)
    env.dumpAndReload()
    waitForIndex(env)
    lowered = _compare(env, query, batch=False)
    env.assertEqual((lowered[0], lowered[-2]), (1030, b'doc:1'), message=lowered)
    env.assertLess(float(lowered[-1]), float(lowered[2]), message=lowered)
    getConnectionByEnv(env).execute_command('HSET', 'doc:1', 'rank', 1)
    check_ties()


@skip(cluster=True)
def test_ties_deletes_and_score_updates(env):
    """Skip holes and replaced postings. A non-unit score can even remove a hit from the total."""
    conn = _ties(env)
    query = ('FT.SEARCH', 'idx', 'alpha|beta', 'NOCONTENT', 'VERBATIM', 'WITHCOUNT', 'LIMIT', 0, 3)
    env.assertEqual(_compare(env, query), [320, b'doc:0', b'doc:1', b'doc:2'])
    conn.execute_command('DEL', 'doc:0', 'doc:63', 'doc:255', 'doc:256')
    conn.execute_command('HSET', 'doc:1', 'segment', 'other')
    env.assertEqual(_compare(env, query, hot_rows=315), [315, b'doc:2', b'doc:3', b'doc:4'])
    conn.execute_command('HSET', 'doc:2', 'rank', '-inf')
    env.assertEqual(_compare(env, query, batch=False), [314, b'doc:3', b'doc:4', b'doc:5'])
    conn.execute_command('HSET', 'doc:2', 'rank', 1)
    reply = _compare(env, query)
    env.assertEqual(reply[0], 315, message=reply)


@skip(cluster=True)
def test_unsupported_plans_use_ordinary_reads(env):
    """Quick, heap, mixed and weighted unions and consumers of richer results stay scalar."""
    _ties(env)
    _compare(env, RANKED)
    for expression in ('al*', 'alpha|missing', 'missing|absent', 'alpha|(@category:{even})',
                       '(alpha|beta)=>{$weight:2;}', '(alpha)=>{$weight:2;}|beta',
                       '(alpha|beta) @n:[80 240]'):
        _compare(env, ('FT.SEARCH', 'idx', expression, *RANKED[3:]), batch=False)

    union = ('FT.SEARCH', 'idx', 'alpha|beta', 'VERBATIM', 'WITHSCORES', 'DIALECT', 2)
    for options in (('EXPLAINSCORE', 'NOCONTENT'), ('WITHPAYLOADS', 'NOCONTENT'),
                    ('HIGHLIGHT', 'FIELDS', 1, 'segment'), ('SORTBY', 'n', 'DESC'),
                    ('SCORER', 'TFIDF'), ('LIMIT', 0, 0), ('LIMIT', 1024, 1)):
        _compare(env, (*union, *options), batch=False)
    with _setting(env, 'search-default-scorer', 'TFIDF'):
        _compare(env, union, batch=False)
        _compare(env, RANKED)
    with _setting(env, 'search-union-iterator-heap', 1):
        _compare(env, RANKED, batch=False)
    with _setting(env, 'search-union-iterator-heap', 32):
        terms = '|'.join(['alpha', 'beta'] * 10)
        _compare(env, ('FT.SEARCH', 'idx', terms, *RANKED[3:]))
        _compare(env, ('FT.SEARCH', 'idx', terms + '|beta', *RANKED[3:]), batch=False)

    profile = ('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', *RANKED[2:])
    _compare(env, profile, batch=False, run=lambda: env.cmd(*profile)[0])
    _compare(env, ('FT.AGGREGATE', 'idx', 'alpha|beta', 'VERBATIM', 'ADDSCORES',
                   'SORTBY', 2, '@__score', 'DESC', 'MAX', 10), batch=False)
    groups = ('FT.AGGREGATE', 'idx', 'alpha|beta', 'VERBATIM', 'GROUPBY', 1, '@category',
              'REDUCE', 'COUNT', 0, 'AS', 'hits', 'SORTBY', 2, '@category', 'ASC')
    env.assertEqual(_compare(env, groups, batch=False),
                    [2, [b'category', b'even', b'hits', b'160'],
                     [b'category', b'odd', b'hits', b'160']])


@skip(cluster=True)
def test_short_lists_and_unsupported_encoding(env):
    """Admission uses the sum of posting estimates and requires the full text encoding."""
    _create(env)
    conn = getConnectionByEnv(env)
    for i in range(127):
        conn.execute_command('HSET', f'doc:{i}', 'segment', 'alpha beta')
    conn.execute_command('HSET', 'doc:127', 'segment', 'alpha')
    _compare(env, RANKED, batch=False)
    conn.execute_command('HSET', 'doc:128', 'segment', 'beta')
    _compare(env, RANKED)
    env.expect('FT.DROPINDEX', 'idx', 'DD').ok()
    _ties(env, 'NOOFFSETS')
    _compare(env, RANKED, batch=False)


def _check_cluster_search(env):
    """Place enough postings for a drain on one shard and keep score ties local to it."""
    _create(env)
    conn = getConnectionByEnv(env)
    for i in range(160):
        conn.execute_command('HSET', f'doc:{{catalog}}:{i}', 'segment', 'alpha beta')
    page = _compare(env, RANKED, batch=False)
    env.assertEqual((page[0], len(page)), (160, 21), message=page)


@skip(cluster=False)
def test_cluster_keeps_shard_searches_scalar(env):
    """No shard of the distributed search should start a text drain."""
    _check_cluster_search(env)


@skip(cluster=False)
@env_spec(shardsCount=1)
def test_single_shard_cluster_keeps_search_scalar(env):
    """A cluster using the local search handler is still ineligible."""
    _check_cluster_search(env)


@skip(cluster=True, redis_less_than='8.0')
def test_expiration_and_persistence(env):
    """Only the last PERSIST restores eligibility. Field deadlines also require ordinary reads."""
    conn = _ties(env)
    clean = _compare(env, RANKED)
    for key in ('doc:2', 'doc:319'):
        env.assertEqual(conn.execute_command('EXPIRE', key, 3600), 1)
    env.assertEqual(_compare(env, RANKED, batch=False), clean)
    env.assertEqual(conn.execute_command('PERSIST', 'doc:2'), 1)
    env.assertEqual(_compare(env, RANKED, batch=False), clean)
    env.assertEqual(conn.execute_command('PERSIST', 'doc:319'), 1)
    env.assertEqual(_compare(env, RANKED), clean)
    env.assertEqual(conn.execute_command('HPEXPIRE', 'doc:2', 3600000, 'FIELDS', 1, 'segment'), [1])
    _compare(env, RANKED, batch=False)
    env.assertEqual(conn.execute_command('HPERSIST', 'doc:2', 'FIELDS', 1, 'segment'), [1])
    _compare(env, RANKED)


def _at_first_read(env, query, action):
    """Run an action after the worker chose its sorter but before it read any postings."""
    conn = env.getConnection()
    sync_point(conn, 'ARM', 'BeforeFirstRead')
    thread, result = run_in_thread(conn, query)
    try:
        wait_for_sync_point(conn, 'BeforeFirstRead')
        action(conn)
    finally:
        sync_point(conn, 'CLEAR')
        thread.join(timeout=10)
    env.assertFalse(thread.is_alive(), message=query)
    env.assertFalse(isinstance(result[0], Exception), message=result)
    return result[0]


@skip(cluster=True)
@env_spec(moduleArgs='WORKERS 2')
def test_expiration_after_selection(env):
    """A new TTL disables score skipping but sends only the affected row to metadata."""
    skipIfNoEnableAssert(env)
    _early_winners(env, beta_docs=10)
    query = (*RANKED, 'WITHCOUNT', 'TIMEOUT', 0)

    def expire(conn):
        """Leave a deadline past the heap-fill prefix while clearing one inside the prefix."""
        env.assertEqual(conn.execute_command('EXPIRE', 'doc:2', 3600), 1)
        env.assertEqual(conn.execute_command('PERSIST', 'doc:2'), 1)
        env.assertEqual(conn.execute_command('EXPIRE', 'doc:1032', 3600), 1)

    def run():
        """Start each submission with no deadlines."""
        try:
            return _at_first_read(env, query, expire)
        finally:
            env.expect('PERSIST', 'doc:1032').equal(1)

    reply = _compare(env, query, run=run, hot_rows=1031, skipped=0)
    env.assertEqual((reply[0], reply[1::2]), (1032, [f'doc:{i}' for i in range(1, 11)]),
                    message=reply)
    clean = _compare(env, query, run=lambda: env.cmd(*query), hot_rows=1032, skipped=8)
    env.assertEqual(clean, reply)


@skip(cluster=True)
@env_spec(protocol=3, moduleArgs='WORKERS 2 ON_TIMEOUT RETURN-STRICT')
def test_strict_timeout_before_first_window(env):
    """The blocked-client callback must wake the selected drain and return an empty prefix."""
    skipIfNoEnableAssert(env)
    _ties(env)
    query = (*RANKED, 'TIMEOUT', 60000)

    def interrupt(conn):
        """Trigger the real timeout callback while the worker is parked."""
        env.assertEqual(unblock_search_by_timeout(conn), 1)

    reply = _compare(env, query, run=lambda: _at_first_read(env, query, interrupt))
    env.assertEqual((reply['total_results'], reply['results'], reply['warning']),
                    (0, [], [TIMEOUT_WARNING]), message=reply)


@skip(cluster=True)
@env_spec(protocol=3, moduleArgs='WORKERS 2 ON_TIMEOUT RETURN-STRICT')
def test_strict_timeout_after_first_winner(env):
    """The timeout callback drains the rest of a filled sorter through the existing pager."""
    skipIfNoEnableAssert(env)
    _ties(env)
    query = ('FT.SEARCH', 'idx', 'alpha|beta', 'NOCONTENT', 'VERBATIM', 'WITHSCORES',
             'SCORER', 'BM25STD', 'WITHCOUNT', 'LIMIT', 3, 4, 'DIALECT', 2, 'TIMEOUT', 60000)
    clean = env.cmd(*query)
    env.assertEqual((clean['total_results'], ids(clean), clean['warning']),
                    (320, ['doc:3', 'doc:4', 'doc:5', 'doc:6'], []), message=clean)

    def interrupt():
        """Park after one row has left the heap and reached the worker's reply buffer."""
        conn = env.getConnection()
        setPauseAfterAggregateResult(env, 1)
        thread, result = run_in_thread(conn, query)
        try:
            wait_for_condition(lambda: (getIsAggregateResultsPaused(env) == 1, {}),
                               'Worker did not buffer its first winner', timeout=5)
            env.assertEqual(unblock_search_by_timeout(conn), 1)
        finally:
            resetAggregateResultsDebug(env)
            thread.join(timeout=10)
        env.assertFalse(thread.is_alive(), message=query)
        env.assertFalse(isinstance(result[0], Exception), message=result)
        return result[0]

    reply = _compare(env, query, run=interrupt, hot_rows=320)
    env.assertEqual(reply, dict(clean, warning=[TIMEOUT_WARNING]))


@skip(cluster=True)
@env_spec(protocol=3)
def test_memory_stop_during_heap_fill(env):
    """A stop on the second admission must keep just those two rows and the OOM warning."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'd:',
               'SCHEMA', 'segment', 'TEXT', 'NOSTEM').ok()
    with getConnectionByEnv(env).pipeline(transaction=False) as pipe:
        for i in range(1, 4097):
            alpha = 'alpha ' * (1 + i % 3) if i % 3 else ''
            beta = 'beta ' * (1 + i % 7) if i % 3 != 1 else ''
            pipe.execute_command('HSET', f'd:{i:06d}', 'segment', alpha + beta)
        pipe.execute()

    for workers in (0, 2):
        with _setting(env, 'search-workers', workers), _setting(env, 'search-on-oom', 'return'):
            clean = env.cmd(*RANKED)
            env.assertEqual((clean['total_results'], len(ids(clean)), clean['warning']),
                            (4096, 10, []), message=clean)
            # The first checkpoint is at build, before the sorter sees a row.
            empty = _compare(env, RANKED, batch=False, run=lambda: run_at_call(env, 1, *RANKED))
            env.assertEqual((empty['total_results'], ids(empty), empty['warning']),
                            (0, [], [COORD_OOM_WARNING]), message=empty)
            for policy in ('return', 'fail', 'return-strict'):
                with _setting(env, 'search-on-timeout', policy):
                    partial = _compare(env, RANKED, run=lambda: run_at_call(env, 3, *RANKED))
                    env.assertEqual((partial['total_results'], ids(partial), partial['warning']),
                                    (2, ['d:000002', 'd:000001'], [COORD_OOM_WARNING]),
                                    message=(workers, policy, partial))
            loaded = ('FT.SEARCH', 'idx', 'alpha|beta', 'VERBATIM', 'WITHSCORES', 'SCORER',
                      'BM25STD', 'LIMIT', 1, 9, 'RETURN', 1, 'segment', 'DIALECT', 2)
            page = _compare(env, loaded, run=lambda: run_at_call(env, 3, *loaded))
            env.assertEqual((page['total_results'], ids(page), page['warning']),
                            (2, ['d:000001'], [COORD_OOM_WARNING]), message=page)
            with _setting(env, 'search-on-oom', 'fail'):
                _compare(env, RANKED, run=lambda: expect_oom_error_at_call(env, 3, *RANKED))
            with _setting(env, 'search-on-oom', 'ignore'):
                env.assertEqual(_compare(env, RANKED, run=lambda: run_at_call(env, 3, *RANKED)), clean)
            env.assertEqual(env.cmd(*RANKED), clean)


@skip(cluster=True)
@env_spec(protocol=3, moduleArgs='WORKERS 0 ON_TIMEOUT RETURN ON_OOM RETURN')
def test_full_page_keeps_only_memory_warning(env):
    """A memory stop as the heap fills must preserve the tied page and only the OOM warning."""
    _ties(env)
    query = ('FT.SEARCH', 'idx', 'alpha|beta', 'NOCONTENT', 'VERBATIM', 'WITHSCORES',
             'SCORER', 'BM25STD', 'WITHCOUNT', 'LIMIT', 3, 4, 'DIALECT', 2, 'TIMEOUT', 0)
    clean = env.cmd(*query)
    env.assertEqual((clean['total_results'], ids(clean), clean['warning']),
                    (320, ['doc:3', 'doc:4', 'doc:5', 'doc:6'], []), message=clean)
    env.assertEqual(len({row['score'] for row in clean['results']}), 1, message=clean)

    # The build takes the first checkpoint. The seventh admission fills the heap.
    reply = _compare(env, query, run=lambda: run_at_call(env, 8, *query), hot_rows=7)
    env.assertEqual(reply, dict(clean, total_results=7, warning=[COORD_OOM_WARNING]))


@skip(cluster=True)
def test_text_drains_selector(env):
    """The selector ignores case but must match the entire Redis string."""
    skipIfNoEnableAssert(env)
    command = (debug_cmd(), 'HOT_BYPASS_ROWS')
    env.expect(*command, 'Text_Drains').equal(env.cmd(*command, 'TEXT_DRAINS'))
    env.expect(*command, b'TEXT_DRAINS\x00extra').error().contains('wrong number of arguments')
