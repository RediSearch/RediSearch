# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *

# Heaps and per-group storage start small and grow with the rows actually found, instead of being
# sized to the requested LIMIT/MAX. Each block below pairs a growth check (rows and order intact
# above the initial capacity) with, where useful, a peak-memory bound.

# Above every initial capacity involved, so the limits below make the structures grow.
NUM_DOCS = 3000
# A requested result count whose up-front heap (8 B per slot) would be about 16 GiB.
HUGE = 2_000_000_000
# Sorter: below the 8 MiB a sorter presized to the default MAXSEARCHRESULTS would take.
SORTER_PEAK_BUDGET = 4 * 1024 * 1024
# Optimizer: above what the query needs (including a sorter presized to the default
# MAXSEARCHRESULTS), far below an optimizer result pool presized to that limit.
OPTIMIZER_PEAK_BUDGET = 32 * 1024 * 1024
NUM_SMALL_GROUPS = 500
# Large enough that the group's COLLECT storage grows past its initial capacity.
BIG_GROUP_SIZE = 300
# COLLECT storage is built once per group, so a per-group presize of thousands of slots would add
# hundreds of MiB; the rows themselves are well under this.
COLLECT_PEAK_BUDGET = 16 * 1024 * 1024


def _peak_memory_growth(env, *query):
    """Run `query` and return (reply, how much it raised the server's used_memory peak).

    The peak is only reset by a restart, so callers use a fresh server, and the baseline is read
    before the query. Servers that sample the peak only between commands (before Redis 8.10) miss
    allocations freed inside the command, so there these bounds cannot fail.
    """
    before = env.cmd('INFO', 'memory')['used_memory_peak']
    res = env.cmd(*query)
    after = env.cmd('INFO', 'memory')['used_memory_peak']
    return res, after - before


# Sorter

def _create_sorter_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    for i in range(NUM_DOCS):
        # Shuffle the insertion order so the sort does real work.
        conn.execute_command('HSET', f'doc:{i}', 'n', (i * 7919) % NUM_DOCS)


def _aggregate_values(res):
    return [int(row[1]) for row in res[1:]]


def test_sorter_grows_past_initial_capacity(env):
    """Limits above the sorter's initial heap capacity keep the same top-N semantics: the full
    result when the limit covers every match, and the correct prefix or page when it does not."""
    _create_sorter_index(env)

    # A huge MAX or LIMIT must return every row in order; a heap of that size would fail outright.
    for query in (('SORTBY', 2, '@n', 'ASC', 'MAX', HUGE),
                  ('SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, HUGE)):
        res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n', *query)
        env.assertEqual(_aggregate_values(res), list(range(NUM_DOCS)), message=query)

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n',
                  'SORTBY', 2, '@n', 'DESC', 'MAX', NUM_DOCS + 1)
    env.assertEqual(_aggregate_values(res), list(range(NUM_DOCS - 1, -1, -1)))

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n',
                  'SORTBY', 2, '@n', 'ASC', 'MAX', 2000)
    env.assertEqual(_aggregate_values(res), list(range(2000)))

    res = env.cmd('FT.AGGREGATE', 'idx', '*', 'LOAD', 1, '@n',
                  'SORTBY', 2, '@n', 'ASC', 'LIMIT', 1500, 10)
    env.assertEqual(_aggregate_values(res), list(range(1500, 1510)))

    res = env.cmd('FT.SEARCH', 'idx', '*', 'SORTBY', 'n', 'DESC', 'LIMIT', 1500, 10,
                  'RETURN', 1, 'n')
    env.assertEqual(res[0], NUM_DOCS)
    env.assertEqual([int(fields[1]) for fields in res[2::2]],
                    list(range(NUM_DOCS - 1501, NUM_DOCS - 1511, -1)))

    max_results = int(env.cmd(config_cmd(), 'GET', 'MAXSEARCHRESULTS')[0][1])
    res = env.cmd('FT.SEARCH', 'idx', '*', 'SORTBY', 'n', 'ASC', 'LIMIT', 0, max_results,
                  'RETURN', 1, 'n')
    env.assertEqual(res[0], NUM_DOCS)
    env.assertEqual([int(fields[1]) for fields in res[2::2]], list(range(NUM_DOCS)))


@skip(cluster=True)
def test_search_large_limit_does_not_presize():
    """FT.SEARCH LIMIT up to MAXSEARCHRESULTS used to presize the sorter to the limit."""
    env = Env(freshEnv=True)
    _create_sorter_index(env)
    max_results = int(env.cmd(config_cmd(), 'GET', 'MAXSEARCHRESULTS')[0][1])
    res, growth = _peak_memory_growth(env, 'FT.SEARCH', 'idx', '*', 'SORTBY', 'n', 'ASC',
                                      'LIMIT', 0, max_results, 'RETURN', 1, 'n')
    env.assertEqual(res[0], NUM_DOCS)
    env.assertEqual([int(fields[1]) for fields in res[2::2]], list(range(NUM_DOCS)))
    env.assertLess(growth, SORTER_PEAK_BUDGET)


def test_scored_query_large_limit_keeps_every_row(env):
    """A scored query whose LIMIT exceeds the sorter's initial heap capacity keeps every row and
    the same order as the full result. (The threshold pushdown itself needs a disk index; it is
    covered by ScoreThresholdChainTest.growingHeapPublishesOnlyOnceItHoldsK.)"""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for i in range(NUM_DOCS):
        # Vary term frequency and length so scores differ across documents.
        conn.execute_command('HSET', f'doc:{i}', 't', ' '.join(['foo'] * (1 + i % 7) + ['bar'] * (i % 13)))

    limited = env.cmd('FT.SEARCH', 'idx', 'foo', 'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, 2000)
    full = env.cmd('FT.SEARCH', 'idx', 'foo', 'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, NUM_DOCS)
    env.assertEqual(limited[0], NUM_DOCS)
    env.assertEqual(len(limited[1:]) // 2, 2000)
    env.assertEqual(len(full[1:]) // 2, NUM_DOCS)
    scores = lambda res: [float(s) for s in res[2::2]]
    env.assertEqual(scores(limited), scores(full)[:2000])
    env.assertEqual(scores(limited), sorted(scores(limited), reverse=True))


# Numeric optimizer

def _create_optimizer_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    for i in range(NUM_DOCS):
        # Every doc has x; every other doc also has half, so @t:{half} makes the optimizer rewind.
        tags = 'x,half' if i % 2 else 'x'
        conn.execute_command('HSET', f'doc:{i}', 'n', (i * 7919) % NUM_DOCS, 't', tags)


def _n_values(res):
    return [int(fields[1]) for fields in res[2::2]]


def _query(*args, filter='@t:{x}'):
    return (filter, 'SORTBY', 'n', *args, 'RETURN', 1, 'n', 'WITHOUTCOUNT')


def _assert_optimized(env, query):
    profile = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', *query)
    env.assertContains('Optimizer', str(profile))


def _optimized(env, *args, filter='@t:{x}'):
    """Run a FT.SEARCH sorted by @n through the optimizer (WITHOUTCOUNT) and check it is used."""
    query = _query(*args, filter=filter)
    _assert_optimized(env, query)
    return env.cmd('FT.SEARCH', 'idx', *query)


@skip(cluster=True)
def test_optimizer_large_limit_does_not_presize():
    """The optimizer used to allocate its heap and result pool for the whole LIMIT up front."""
    # Fresh server: the used_memory peak is never reset.
    env = Env(freshEnv=True)
    _create_optimizer_index(env)
    max_results = int(env.cmd(config_cmd(), 'GET', 'MAXSEARCHRESULTS')[0][1])
    query = _query('ASC', 'LIMIT', 0, max_results)

    res, growth = _peak_memory_growth(env, 'FT.SEARCH', 'idx', *query)

    env.assertEqual(_n_values(res), list(range(NUM_DOCS)))
    env.assertLess(growth, OPTIMIZER_PEAK_BUDGET)
    _assert_optimized(env, query)


@skip(cluster=True)
def test_optimizer_grows_past_initial_capacity(env):
    """Limits above the optimizer's initial capacity return the same rows as without it."""
    _create_optimizer_index(env)
    for filter, order, args in (('@t:{x}', 'ASC', ('LIMIT', 0, 2000)),
                                ('@t:{x}', 'DESC', ('LIMIT', 1500, 10)),
                                ('@t:{x}', 'ASC', ('LIMIT', 0, NUM_DOCS + 1)),
                                ('@t:{half}', 'ASC', ('LIMIT', 0, 1200)),
                                ('@t:{half}', 'DESC', ('LIMIT', 0, NUM_DOCS))):
        res = _optimized(env, order, *args, filter=filter)
        expected = env.cmd('FT.SEARCH', 'idx', filter, 'SORTBY', 'n', order, *args,
                           'RETURN', 1, 'n')
        env.assertEqual(_n_values(res), _n_values(expected), message=(filter, order, args))


# COLLECT

def _create_collect_index(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'g', 'TAG', 'SORTABLE',
               'v', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    for i in range(NUM_SMALL_GROUPS):
        conn.execute_command('HSET', f'small:{i}', 'g', f's{i}', 'v', i)
    for i in range(BIG_GROUP_SIZE):
        conn.execute_command('HSET', f'big:{i}', 'g', 'big', 'v', i)


def _collected(res, group):
    for row in res['results']:
        attrs = row['extra_attributes']
        if attrs['g'] == group:
            return sorted(int(entry['v']) for entry in attrs['vals'])
    return None


@skip(cluster=True)
def test_collect_many_groups_does_not_presize():
    """Unsorted COLLECT without LIMIT keeps up to MAXAGGREGATERESULTS rows per group. That bound
    must not be allocated up front for every group, and a group must still keep all its rows."""
    # RESP3 for the map reply; fresh server because the used_memory peak is never reset.
    env = Env(protocol=3, freshEnv=True)
    _create_collect_index(env)

    res, growth = _peak_memory_growth(env, 'FT.AGGREGATE', 'idx', '*', 'GROUPBY', 1, '@g',
                                      'REDUCE', 'COLLECT', 3, 'FIELDS', 1, '@v', 'AS', 'vals')

    env.assertEqual(len(res['results']), NUM_SMALL_GROUPS + 1)
    env.assertEqual(_collected(res, 'big'), list(range(BIG_GROUP_SIZE)))
    env.assertEqual(_collected(res, 's7'), [7])
    env.assertLess(growth, COLLECT_PEAK_BUDGET)


def test_collect_sorted_grows_past_initial_capacity():
    """A sorted COLLECT with a LIMIT above the initial capacity keeps the correct top rows. Runs in
    cluster mode too, where the coordinator merges the shards' rows in its own storage."""
    env = Env(protocol=3)
    _create_collect_index(env)
    res = env.cmd('FT.AGGREGATE', 'idx', '@g:{big}', 'GROUPBY', 1, '@g',
                  'REDUCE', 'COLLECT', 10, 'FIELDS', 1, '@v', 'SORTBY', 2, '@v', 'DESC',
                  'LIMIT', 0, 200, 'AS', 'vals')
    env.assertEqual(len(res['results']), 1, message=res)
    vals = [int(entry['v']) for entry in res['results'][0]['extra_attributes']['vals']]
    env.assertEqual(vals, list(range(BIG_GROUP_SIZE - 1, BIG_GROUP_SIZE - 201, -1)))
