# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).


# Score skipping on in-memory indexes: a top-K query on an index created with
# `SCORE_SKIPPING YES` returns the same top results as one without, and may count fewer matches.

from includes import *
from common import *

COMMON_DOCS = 600
RARE_DOCS = 15
TOP = 10


def create_indexes(env):
    """`skip` and `ref` index the same documents; only `skip` lets queries skip."""
    for name, args in (('skip', ['SCORE_SKIPPING', 'YES']), ('ref', [])):
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'PREFIX', 1, 'doc:', 'SCORE_FIELD', '__score',
                   *args, 'SCHEMA', 'body', 'TEXT', 'n', 'NUMERIC', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    for i in range(COMMON_DOCS):
        conn.execute_command('HSET', f'doc:c{i}', 'body', 'common filler', 'n', i % 100,
                             't', 'a', '__score', 0.5 + (i % 7) / 4)
    for i in range(RARE_DOCS):
        # Document scores above 1 too: `SCORE_FIELD` values are not range-checked.
        conn.execute_command('HSET', f'doc:r{i}', 'body', 'rare filler', 'n', i,
                             't', 'b', '__score', 0.25 + i / 3)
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
def test_scorers_that_divide_by_a_norm_do_not_skip(env):
    # An in-memory index does not keep TFIDF's norms at least a term's frequency.
    create_indexes(env)
    for scorer in ('TFIDF', 'TFIDF.DOCNORM'):
        skip_total, ref_total = assert_same_top(env, 'rare|common', 'SCORER', scorer)
        env.assertEqual(skip_total, ref_total, message=scorer)


@skip(cluster=True)
def test_the_kill_switch_turns_skipping_off(env):
    create_indexes(env)
    env.expect('CONFIG', 'SET', 'search-_disk-score-skipping-query', 'no').ok()
    try:
        skip_total, ref_total = assert_same_top(env, 'rare|common', 'SCORER', 'BM25STD')
        env.assertEqual(skip_total, ref_total)
    finally:
        env.expect('CONFIG', 'SET', 'search-_disk-score-skipping-query', 'yes').ok()


@skip(cluster=True)
def test_a_raised_document_score_is_not_skipped(env):
    # The bounds use the index's largest document score, which a later document may raise.
    create_indexes(env)
    getConnectionByEnv(env).execute_command('HSET', 'doc:late', 'body', 'common', '__score', 1000)
    res = search(env, 'skip', 'rare|common', 'SCORER', 'BM25STD')
    env.assertEqual(res[1], 'doc:late')
    assert_same_top(env, 'rare|common', 'SCORER', 'BM25STD')
