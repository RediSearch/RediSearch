# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).


# Score skipping on in-memory indexes, on unless `SCORE_SKIPPING NO`: a top-K query returns the
# same top results as on an index without it, and may count fewer matches.

from includes import *
from common import *

COMMON_DOCS = 600
RARE_DOCS = 15
TOP = 10


def create_indexes(env):
    """`skip` and `ref` index the same documents; only `skip` lets queries skip."""
    for name, args in (('skip', []), ('ref', ['SCORE_SKIPPING', 'NO'])):
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', '__score',
                   *args, 'SCHEMA', 'body', 'TEXT', 'n', 'NUMERIC', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    # The rare documents come first, so the top K fills with their scores before the common term
    # is read and its bound falls below the threshold. In the other order every common candidate
    # is read before a rare one raises the threshold, and none can be skipped.
    for i in range(RARE_DOCS):
        # Document scores above 1 too: `SCORE_FIELD` values are not range-checked.
        conn.execute_command('HSET', f'doc:r{i}', 'body', 'rare filler', 'n', i,
                             't', 'b', '__score', 0.25 + i / 3)
    for i in range(COMMON_DOCS):
        conn.execute_command('HSET', f'doc:c{i}', 'body', 'common filler', 'n', i % 100,
                             't', 'a', '__score', 0.5 + (i % 7) / 4)
    waitForIndex(env, 'skip')
    waitForIndex(env, 'ref')


def search(env, index, query, *args):
    return env.cmd('FT.SEARCH', index, query, 'NOCONTENT', 'WITHSCORES', 'LIMIT', 0, TOP, *args)


def assert_same_top(env, query, *args):
    """The top results agree, scores included; returns both totals."""
    skip = search(env, 'skip', query, *args)
    ref = search(env, 'ref', query, *args)
    env.assertEqual(skip[1:], ref[1:], message=f'{query} {args}')
    env.assertTrue(skip[0] <= ref[0], message=f'{query} {args}: {skip[0]} > {ref[0]}')
    return skip[0], ref[0]


QUERIES = [
    'rare|common',
    'common|rare',
    '(rare|common) filler',
    'rare|comm*',
    '@n:[0 50] (rare|common)',
    '@t:{a|b} (rare|common)',
]


@skip(cluster=True)
def test_top_results_match_an_index_without_skipping(env):
    create_indexes(env)
    for _ in env.reloadingIterator():
        waitForIndex(env, 'skip')
        waitForIndex(env, 'ref')
        for scorer in ('BM25STD', 'BM25', 'DOCSCORE', 'TFIDF', 'TFIDF.DOCNORM'):
            for query in QUERIES:
                assert_same_top(env, query, 'SCORER', scorer)


@skip(cluster=True)
def test_a_common_term_beside_a_rare_one_is_skipped(env):
    create_indexes(env)
    skip_total, ref_total = assert_same_top(env, 'rare|common', 'SCORER', 'BM25STD')
    env.assertEqual(ref_total, COMMON_DOCS + RARE_DOCS)
    env.assertLess(skip_total, ref_total)


@skip(cluster=True)
def test_withcount_counts_every_match(env):
    create_indexes(env)
    skip_total, ref_total = assert_same_top(env, 'rare|common', 'SCORER', 'BM25STD', 'WITHCOUNT')
    env.assertEqual(skip_total, ref_total)


@skip(cluster=True)
def test_scorers_that_divide_by_a_norm_skip(env):
    # A term's frequency over its document's norm is at most 1, which bounds both scorers.
    create_indexes(env)
    skip_total, ref_total = assert_same_top(env, 'rare|common', 'SCORER', 'TFIDF')
    env.assertLess(skip_total, ref_total)
    # Its documents are two tokens long, so no frequency reaches its length and the bound, which
    # takes the ratio as 1, stays above the threshold: nothing is skipped, and nothing differs.
    assert_same_top(env, 'rare|common', 'SCORER', 'TFIDF.DOCNORM')


@skip(cluster=True)
def test_a_raised_document_score_is_not_skipped(env):
    # The bounds use the index's largest document score, which a later document may raise.
    create_indexes(env)
    getConnectionByEnv(env).execute_command('HSET', 'doc:late', 'body', 'common', '__score', 1000)
    res = search(env, 'skip', 'rare|common', 'SCORER', 'BM25STD')
    env.assertEqual(res[1], 'doc:late')
    assert_same_top(env, 'rare|common', 'SCORER', 'BM25STD')


def test_info_reports_whether_an_index_skips(env):
    # Through the coordinator too, whose merge takes the shards' maximum.
    env.expect('FT.CREATE', 'on', 'SCHEMA', 'body', 'TEXT').ok()
    env.expect('FT.CREATE', 'off', 'SCORE_SKIPPING', 'NO', 'SCHEMA', 'body', 'TEXT').ok()
    env.assertEqual(int(index_info(env, 'on')['score_skipping']), 1)
    env.assertEqual(int(index_info(env, 'off')['score_skipping']), 0)


@skip(cluster=True)
def test_a_frequency_past_the_norms_limit_scores_as_one_within_its_norm(env):
    # A field weight above 2^24 gives one token a frequency, and its document norms, past the
    # 24 bits the norms are stored in. They saturate there, and TFIDF reads the frequency capped
    # the same way, so the term scores as it does at weight 1: its frequency over its norm is 1.
    env.expect('FT.CREATE', 'heavy', 'PREFIX', 1, 'h:', 'SCHEMA', 'body', 'TEXT',
               'WEIGHT', 20000000).ok()
    env.expect('FT.CREATE', 'light', 'PREFIX', 1, 'l:', 'SCHEMA', 'body', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'h:1', 'body', 'word')
    conn.execute_command('HSET', 'l:1', 'body', 'word')
    for scorer in ('TFIDF', 'TFIDF.DOCNORM'):
        heavy = env.cmd('FT.SEARCH', 'heavy', 'word', 'WITHSCORES', 'NOCONTENT', 'SCORER', scorer)
        light = env.cmd('FT.SEARCH', 'light', 'word', 'WITHSCORES', 'NOCONTENT', 'SCORER', scorer)
        env.assertEqual(float(heavy[2]), float(light[2]), message=scorer)


@skip(cluster=True)
def test_an_in_memory_tag_adds_its_share_to_an_intersection(env):
    # An in-memory tag posting scores as a term of frequency 1, under every scorer that sums its
    # terms. Here a rare tag decides the top results: its share lifts documents of a common term,
    # whose own bound falls below the threshold once the top K holds the rare term's documents.
    for name, args in (('skip', []), ('ref', ['SCORE_SKIPPING', 'NO'])):
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', '__score',
                   *args, 'SCHEMA', 'body', 'TEXT', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    for i in range(5):
        conn.execute_command('HSET', f'doc:a{i}', 'body', 'rare', 't', 'z')
    # Later documents score higher, so the top results hold the last of them.
    for i in range(20):
        conn.execute_command('HSET', f'doc:b{i:02}', 'body', 'common', 't', 'z',
                             '__score', 1 + i / 10)
    for i in range(1000):
        conn.execute_command('HSET', f'doc:c{i}', 'body', 'common', 't', 'y')
    for scorer in ('BM25STD', 'BM25', 'TFIDF', 'TFIDF.DOCNORM', 'DOCSCORE'):
        assert_same_top(env, '@t:{z} (rare|common)', 'SCORER', scorer)


HOT_DOCS = 10
COLD_DOCS = 1000


def create_hot_then_cold(env):
    """`skip` and `ref` index a few high-scoring documents, then many low-scoring ones, so every
    block after the first scores below the top K. Only a block's own bound shows it: the term's
    list bound is that of its best document."""
    for name, args in (('skip', []), ('ref', ['SCORE_SKIPPING', 'NO'])):
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', '__score',
                   *args, 'SCHEMA', 'body', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(HOT_DOCS):
        conn.execute_command('HSET', f'doc:h{i}', 'body', 'alpha beta', '__score', 100 + i)
    for i in range(COLD_DOCS):
        conn.execute_command('HSET', f'doc:c{i}', 'body', 'alpha beta', '__score', 1)
    waitForIndex(env, 'skip')
    waitForIndex(env, 'ref')


@skip(cluster=True)
def test_blocks_that_cannot_reach_the_top_are_skipped(env):
    create_hot_then_cold(env)
    for scorer in ('DOCSCORE', 'BM25STD'):
        # A term alone, and an intersection: neither can skip on its list bound.
        for query in ('alpha', 'alpha beta'):
            skip_total, ref_total = assert_same_top(env, query, 'SCORER', scorer)
            env.assertEqual(ref_total, HOT_DOCS + COLD_DOCS)
            env.assertLess(skip_total, ref_total, message=f'{query} {scorer}')


@skip(cluster=True)
def test_a_score_raised_in_place_in_a_skipped_block_is_returned(env):
    # Setting only the score field updates the document in place, without rewriting its
    # postings, so its block's stats still hold the old score.
    create_hot_then_cold(env)
    getConnectionByEnv(env).execute_command('HSET', 'doc:c500', '__score', 1000)
    for scorer in ('DOCSCORE', 'BM25STD'):
        res = search(env, 'skip', 'alpha', 'SCORER', scorer)
        env.assertEqual(res[1], 'doc:c500', message=scorer)
        assert_same_top(env, 'alpha', 'SCORER', scorer)


@skip(cluster=True)
def test_an_index_without_skipping_keeps_no_block_stats(env):
    # Both indexes hold the same postings; the blocks' score stats sit in a side array that only
    # an index which skips writes, and so allocates.
    create_hot_then_cold(env)
    skip_size = float(index_info(env, 'skip')['inverted_sz_mb'])
    ref_size = float(index_info(env, 'ref')['inverted_sz_mb'])
    env.assertLess(ref_size, skip_size)


def check_gc_keeps_the_top_results(env):
    """After a GC cycle collects deleted documents and then packs the blocks it left under-filled,
    the top results still match an index without skipping."""
    create_indexes(env)
    conn = getConnectionByEnv(env)
    # The best rare documents, and most common ones, so that blocks are repaired and then
    # compacted.
    for i in range(1, RARE_DOCS, 2):
        conn.execute_command('DEL', f'doc:r{i}')
    for i in range(COMMON_DOCS):
        if i % 10:
            conn.execute_command('DEL', f'doc:c{i}')
    # The first cycle repairs blocks, the second packs the ones the first left under-filled.
    for _ in range(2):
        for index in ('skip', 'ref'):
            forceInvokeGC(env, index)
    # A posting written after the cycles lands in a block whose stats GC merged.
    conn.execute_command('HSET', 'doc:late', 'body', 'common', '__score', 2)
    for scorer in ('BM25STD', 'BM25', 'DOCSCORE', 'TFIDF', 'TFIDF.DOCNORM'):
        for query in QUERIES:
            assert_same_top(env, query, 'SCORER', scorer)


@skip(cluster=True)
def test_gc_keeps_the_top_results_under_the_fork_policy():
    env = Env(moduleArgs='GC_POLICY FORK')
    env.expect(config_cmd(), 'SET', 'FORK_GC_CLEAN_THRESHOLD', 0).ok()
    check_gc_keeps_the_top_results(env)


@skip(cluster=True)
def test_gc_keeps_the_top_results_under_the_thread_policy():
    env = Env(moduleArgs='GC_POLICY THREAD', redisConfigFile=thread_gc_conf(clean_threshold=0))
    check_gc_keeps_the_top_results(env)
