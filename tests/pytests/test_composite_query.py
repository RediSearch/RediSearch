# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for querying a COMPOSITE field with `@field[tag]...:[min max]`."""

import functools
import json
import random

from common import *

# `$.obs[*] AS obs COMPOSITE 3`: the key is (metric, period, value), in this order.
OBS = ['$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
       '$.metric', 'AS', 'metric', 'TAG',
       '$.period', 'AS', 'period', 'TAG',
       '$.value', 'AS', 'value', 'NUMERIC']

# A keyed object: the member name is the label, the member value is the number.
KEYED = ['$.m', 'AS', 'm', 'COMPOSITE', 2,
         'KEY', 'AS', 'label', 'TAG',
         '$', 'AS', 'value', 'NUMERIC']

TEAM = ['$.team', 'AS', 'team', 'TAG']

# The documents most tests query. Each record is (metric, period, value).
DOCS = {
    'doc:1': ('a', [('headcount', '2026-06', 340), ('headcount', '2026-09', 410),
                    ('revenue', 'fy2025', 3.1e9)]),
    'doc:2': ('a', [('headcount', '2026-06', 90), ('revenue', 'fy2025', 5e8)]),
    # Two records under one key, both in the range of most queries below.
    'doc:3': ('b', [('headcount', '2026-06', 150), ('headcount', '2026-06', 250)]),
    'doc:4': ('b', [('headcount', '2026-06', 120), ('headcount', '2026-09', 120)]),
    'doc:5': ('a', []),
    'doc:6': ('b', [('headcount', '2026-06', 100)]),
}


def set_unstable_features(env, on):
    """Set the flag, and return a function that puts back the value it had."""
    before = env.cmd('CONFIG', 'GET', 'search-enable-unstable-features')[1]
    run_command_on_all_shards(env, 'CONFIG', 'SET', 'search-enable-unstable-features',
                              'yes' if on else 'no')
    return lambda: run_command_on_all_shards(env, 'CONFIG', 'SET',
                                             'search-enable-unstable-features', before)


def unstable_features(test):
    """Run `test` with the flag on, then put back the value it had: the tests share a server."""
    @functools.wraps(test)
    def run(env):
        restore = set_unstable_features(env, True)
        try:
            test(env)
        finally:
            restore()
    return run


def put(conn, key, team, records, field='obs'):
    conn.execute_command('JSON.SET', key, '$', json.dumps({
        'team': team,
        field: [{'metric': m, 'period': p, 'value': v} for m, p, v in records]}))


def load(env, schema=None):
    """Create the index on `schema` (the OBS field and a TAG field by default) and load DOCS."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *(schema or OBS + TEAM)).ok()
    conn = getConnectionByEnv(env)
    for key, (team, records) in DOCS.items():
        put(conn, key, team, records)
    return conn


def search(env, query, *args):
    """The keys `query` returns, sorted; every result must be counted once."""
    res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'LIMIT', 0, 1000, 'DIALECT', 2, *args)
    env.assertEqual(res[0], len(res) - 1, message=res)
    return sorted(res[1:])


def keys(*numbers):
    return sorted(f'doc:{n}' for n in numbers)


@skip(no_json=True)
@unstable_features
def testRangeOnOneKey(env):
    """The basic form: both tag values and a range."""
    load(env)
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 +inf]'), keys(1, 3, 4, 6))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[-inf 100]'), keys(2, 6))
    env.assertEqual(search(env, '@obs[headcount][2026-09]:[0 1000]'), keys(1, 4))
    env.assertEqual(search(env, '@obs[revenue][fy2025]:[1e9 +inf]'), keys(1))
    env.assertEqual(search(env, '@obs[revenue][fy2025]:[-inf +inf]'), keys(1, 2))
    # A single number is the range of that number.
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[120]'), keys(4))


@skip(no_json=True)
@unstable_features
def testExclusiveBounds(env):
    """`(` makes a bound exclusive, as in a NUMERIC range; doc:6 sits at exactly 100."""
    load(env)
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 150]'), keys(3, 4, 6))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(100 150]'), keys(3, 4))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 (150]'), keys(4, 6))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(100 (150]'), keys(4))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(120 (150]'), keys())
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(100 +inf]'), keys(1, 3, 4))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[-inf (100]'), keys(2))
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(-inf +inf]'), keys(1, 2, 3, 4, 6))
    # No number is in these.
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(100 100]'), keys())
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[(+inf +inf]'), keys())


@skip(no_json=True)
@unstable_features
def testParams(env):
    """Each bracket and each bound can be a parameter."""
    load(env)
    expected = keys(1, 3, 4, 6)
    env.assertEqual(search(env, '@obs[$m][$p]:[$lo $hi]', 'PARAMS', 8,
                           'm', 'headcount', 'p', '2026-06', 'lo', 100, 'hi', 'inf'), expected)
    env.assertEqual(search(env, '@obs[$m][2026-06]:[(100 +inf]', 'PARAMS', 2,
                           'm', 'headcount'), keys(1, 3, 4))
    env.assertEqual(search(env, '@obs[headcount][$p]:[100 +inf]', 'PARAMS', 2,
                           'p', '2026-09'), keys(1, 4))
    # A parameter value is the tag itself: case-folded, not unescaped as a typed one is.
    env.assertEqual(search(env, '@obs[$m][$p]:[0 +inf]', 'PARAMS', 4,
                           'm', 'HEADCOUNT', 'p', '2026-06'), keys(1, 2, 3, 4, 6))
    env.expect('FT.SEARCH', 'idx', '@obs[$m][2026-06]:[0 1]', 'PARAMS', 2, 'x', 'y',
               'DIALECT', 2).error().contains('Parameter not found')


@skip(no_json=True)
@unstable_features
def testUnknownTagValueMatchesNothing(env):
    """A value no record has is an empty result, not an error."""
    load(env)
    env.assertEqual(search(env, '@obs[nope][2026-06]:[-inf +inf]'), keys())
    env.assertEqual(search(env, '@obs[headcount][nope]:[-inf +inf]'), keys())
    env.assertEqual(search(env, '@obs[revenue][2026-06]:[-inf +inf]'), keys())
    # Both values exist, but never together: still empty.
    env.assertEqual(search(env, '@obs[$m][2026-06]:[-inf +inf]', 'PARAMS', 2, 'm', 'nope'), keys())


@skip(no_json=True)
@unstable_features
def testEveryTagAttributeMustBeGiven(env):
    """The number of brackets is the number of TAG attributes."""
    load(env)
    for query in ('@obs[headcount]:[0 1]', '@obs[a][b][c]:[0 1]', '@obs[a][b][c][d]:[0 1]'):
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2) \
            .error().contains('Wrong number of COMPOSITE key values')
    env.expect('FT.EXPLAIN', 'idx', '@obs[headcount]:[0 1]', 'DIALECT', 2) \
        .error().contains('Wrong number of COMPOSITE key values')


@skip(no_json=True)
@unstable_features
def testBracketsAreValidated(env):
    """A bracket holds exactly one value, and the other fields do not take brackets."""
    load(env)
    for query, message in (('@obs[][2026-06]:[0 1]', 'Empty COMPOSITE key'),
                           ('@obs[ ][2026-06]:[0 1]', 'Empty COMPOSITE key'),
                           ('@obs[$][2026-06]:[0 1]', 'Empty COMPOSITE key'),
                           ('@obs[head count][2026-06]:[0 1]', 'Expected one COMPOSITE key value'),
                           ('@obs[headcount][2026-06', 'Unterminated COMPOSITE key'),
                           ('@obs[headcount][2026-06]', 'Syntax error'),
                           ('@obs[headcount][2026-06]:{a}', 'Syntax error'),
                           ('@team[a]:[0 1]', 'Expected a COMPOSITE or COMPOUND field'),
                           ('@nope[a]:[0 1]', 'Unknown field')):
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains(message)


@skip(no_json=True)
@unstable_features
def testBracketValuesAreEscapedAsTagValuesAre(env):
    """A value is case-folded, and its escapes are removed; surrounding spaces are not part of it."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *OBS).ok()
    put(conn, 'doc:1', 'a', [('head count', '2026-06', 1), ('a]b', 'x', 2), ('$dollar', 'y', 3)])
    put(conn, 'doc:2', 'a', [('Head Count', '2026-06', 4)])

    env.assertEqual(search(env, r'@obs[head\ count][2026-06]:[0 10]'), keys(1, 2))
    env.assertEqual(search(env, r'@obs[ HEAD\ COUNT ][2026\-06]:[0 10]'), keys(1, 2))
    env.assertEqual(search(env, r'@obs[a\]b][x]:[0 10]'), keys(1))
    env.assertEqual(search(env, r'@obs[\$dollar][y]:[0 10]'), keys(1))
    # Unescaped, a `$` is a parameter.
    env.assertEqual(search(env, '@obs[$m][y]:[0 10]', 'PARAMS', 2, 'm', '$dollar'), keys(1))


@skip(no_json=True)
@unstable_features
def testCaseSensitiveAttribute(env):
    """A CASESENSITIVE attribute is matched exactly; the others are case-folded."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
               '$.metric', 'AS', 'metric', 'TAG', 'CASESENSITIVE',
               '$.period', 'AS', 'period', 'TAG',
               '$.value', 'AS', 'value', 'NUMERIC').ok()
    put(conn, 'doc:1', 'a', [('Head', 'Q1', 1)])
    put(conn, 'doc:2', 'a', [('head', 'q1', 2)])
    env.assertEqual(search(env, '@obs[Head][q1]:[0 10]'), keys(1))
    env.assertEqual(search(env, '@obs[head][Q1]:[0 10]'), keys(2))
    env.assertEqual(search(env, '@obs[HEAD][q1]:[0 10]'), keys())


@skip(no_json=True)
@unstable_features
def testKeyedField(env):
    """A KEY attribute is matched like any TAG attribute; the example form with a parameter."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *KEYED).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({'m': {'Revenue': 5, 'cost': 3}}))
    conn.execute_command('JSON.SET', 'doc:2', '$', json.dumps({'m': {'revenue': 2e9}}))
    env.assertEqual(search(env, '@m[revenue]:[0 10]'), keys(1))
    env.assertEqual(search(env, '@m[$label]:[0 1e9]', 'PARAMS', 2, 'label', 'revenue'), keys(1))
    env.assertEqual(search(env, '@m[revenue]:[(5 +inf]'), keys(2))
    env.assertEqual(search(env, '@m[cost]:[0 10] | @m[revenue]:[1e9 +inf]'), keys(1, 2))
    env.expect('FT.SEARCH', 'idx', '@m[a][b]:[0 1]', 'DIALECT', 2) \
        .error().contains('Wrong number of COMPOSITE key values')


@skip(no_json=True)
@unstable_features
def testCombinesWithOtherFields(env):
    """AND, OR, negation and optional work as for a NUMERIC range."""
    load(env)
    hc06 = '@obs[headcount][2026-06]:[100 +inf]'
    hc09 = '@obs[headcount][2026-09]:[100 +inf]'
    rev = '@obs[revenue][fy2025]:[0 1e9]'

    env.assertEqual(search(env, f'@team:{{a}} {hc06}'), keys(1))
    env.assertEqual(search(env, f'@team:{{b}} {hc06}'), keys(3, 4, 6))
    env.assertEqual(search(env, f'{hc06} {hc09}'), keys(1, 4))
    env.assertEqual(search(env, f'{hc06} | {rev}'), keys(1, 2, 3, 4, 6))
    env.assertEqual(search(env, f'({hc09} | {rev}) @team:{{a}}'), keys(1, 2))
    env.assertEqual(search(env, f'-{hc06}'), keys(2, 5))
    env.assertEqual(search(env, f'@team:{{a}} -{hc06}'), keys(2, 5))
    env.assertEqual(search(env, f'-({hc06} | {rev})'), keys(5))
    env.assertEqual(search(env, f'@team:{{a}} ~{hc06}'), keys(1, 2, 5))
    env.assertEqual(search(env, f'~{hc06}'), keys(1, 2, 3, 4, 5, 6))


@skip(no_json=True)
@unstable_features
def testConditionsOnOneFieldAreIndependent(env):
    """Each condition is matched on its own: a document needs a record for each, not one for all."""
    load(env)
    # doc:1 has (headcount, 2026-06, 340) and (revenue, fy2025, 3.1e9), in two records.
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[300 400] @obs[revenue][fy2025]:[1e9 +inf]'),
                    keys(1))
    # doc:3 has two records under one key; each condition holds for a different one.
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 160] @obs[headcount][2026-06]:[200 +inf]'),
                    keys(3))
    # And a document is found once however many of its records are in range.
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 300]'), keys(3, 4, 6))


@skip(no_json=True)
@unstable_features
def testADocumentMatchesOnceForManyRecords(env):
    """doc:3 has two records in range, and counts once in FT.SEARCH and in an aggregation."""
    load(env)
    res = env.cmd('FT.SEARCH', 'idx', '@obs[headcount][2026-06]:[100 300] @team:{b}', 'NOCONTENT',
                  'DIALECT', 2)
    env.assertEqual(sorted(res[1:]), keys(3, 4, 6), message=res)
    env.assertEqual(res[0], 3, message=res)
    res = env.cmd('FT.AGGREGATE', 'idx', '@obs[headcount][2026-06]:[100 300]', 'GROUPBY', 0,
                  'REDUCE', 'COUNT', 0, 'AS', 'n', 'DIALECT', 2)
    env.assertEqual(res[1], ['n', '3'], message=res)


@skip(no_json=True)
@unstable_features
def testResultsFollowDocumentChanges(env):
    """A rewritten or deleted document stops matching what it no longer holds."""
    conn = load(env)
    query = '@obs[headcount][2026-06]:[300 +inf]'
    env.assertEqual(search(env, query), keys(1))
    put(conn, 'doc:2', 'a', [('headcount', '2026-06', 500)])
    env.assertEqual(search(env, query), keys(1, 2))
    put(conn, 'doc:1', 'a', [('headcount', '2026-06', 10)])
    env.assertEqual(search(env, query), keys(2))
    conn.execute_command('DEL', 'doc:2')
    env.assertEqual(search(env, query), keys())


@skip(no_json=True)
@unstable_features
def testExplainShowsTheCondition(env):
    load(env)
    explain = env.cmd('FT.EXPLAIN', 'idx', '@obs[headcount][2026-06]:[(100 +inf]', 'DIALECT', 2)
    env.assertContains('COMPOSITE {@obs[headcount][2026-06] 100.000000 < value <= inf}', explain)
    explain = env.cmd('FT.EXPLAIN', 'idx', '@team:{a} -@obs[$m][x]:[1 2]', 'DIALECT', 2,
                      'PARAMS', 2, 'm', 'revenue')
    env.assertContains('COMPOSITE {@obs[revenue][x] 1.000000 <= value <= 2.000000}', explain)
    env.assertContains('NOT{', explain)


@skip(no_json=True)
@unstable_features
def testProfileRunsAndPrintsTheIterator(env):
    """FT.PROFILE reads the iterator the condition makes, alone and under a union."""
    load(env)
    for query in ('@obs[headcount][2026-06]:[100 +inf]',
                  '@obs[headcount][2026-06]:[100 +inf] | @obs[revenue][fy2025]:[0 1e9]',
                  '@team:{b} -@obs[headcount][2026-06]:[200 +inf]',
                  '@obs[nope][2026-06]:[0 1]'):
        plain = search(env, query)
        res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', query, 'NOCONTENT',
                      'LIMIT', 0, 1000, 'DIALECT', 2)
        env.assertEqual(sorted(res[0][1:]), plain, message=res)
        if 'nope' not in query:
            env.assertContains('NUMERIC', str(res[1]))


@skip(no_json=True)
@unstable_features
def testDialectOneIsRejected(env):
    """The syntax is for DIALECT 2 and above."""
    load(env)
    env.expect('FT.SEARCH', 'idx', '@obs[headcount][2026-06]:[100 +inf]', 'DIALECT', 1).error()
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 +inf]', 'DIALECT', 3),
                    keys(1, 3, 4, 6))


@skip(no_json=True, cluster=True)
def testNeedsTheUnstableFeaturesFlag(env):
    """With the flag off, the brackets are rejected with the error that says how to enable them."""
    restore = set_unstable_features(env, True)
    try:
        load(env)
        env.assertEqual(search(env, '@obs[headcount][2026-06]:[100 +inf]'), keys(1, 3, 4, 6))
    finally:
        restore()
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.SEARCH', 'idx', '@obs[headcount][2026-06]:[100 +inf]', 'DIALECT', 2) \
            .error().contains('COMPOSITE is unavailable when `ENABLE_UNSTABLE_FEATURES` is off')
        # What does not use the brackets is unaffected.
        env.assertEqual(search(env, '@team:{a}'), keys(1, 2, 5))
    finally:
        restore()


@skip(no_json=True)
@unstable_features
def testAFieldWithoutRecordsOrDocumentsMatchesNothing(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *OBS).ok()
    env.assertEqual(search(env, '@obs[headcount][2026-06]:[-inf +inf]'), keys())
    env.assertEqual(search(env, '-@obs[headcount][2026-06]:[-inf +inf]'), keys())


@skip(no_json=True)
@unstable_features
def testResultsMatchABruteForceScan(env):
    """Random documents and queries, many keys and numbers per key so that the tree splits, against
    a scan of the same records."""
    rng = random.Random(7)
    metrics = ['m0', 'm1', 'm2']
    periods = ['p0', 'p1', 'p2', 'p3']
    docs = {}
    for d in range(1, 401):
        docs[f'doc:{d}'] = [(rng.choice(metrics), rng.choice(periods), rng.randint(-60, 60))
                            for _ in range(rng.randint(0, 25))]
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *OBS).ok()
    for key, records in docs.items():
        put(conn, key, 'a', records)

    def expected(metric, period, lo, lo_open, hi, hi_open):
        return sorted(key for key, records in docs.items() if any(
            m == metric and p == period
            and (v > lo if lo_open else v >= lo) and (v < hi if hi_open else v <= hi)
            for m, p, v in records))

    def bound(value, is_open, lower):
        if value is None:
            return ('-inf' if lower else '+inf'), False
        return (f'({value}' if is_open else str(value)), is_open

    for _ in range(60):
        metric, period = rng.choice(metrics), rng.choice(periods)
        lo = rng.choice([None, rng.randint(-70, 70)])
        hi = rng.choice([None, rng.randint(-70, 70)])
        lo_open, hi_open = rng.random() < 0.5, rng.random() < 0.5
        lo_text, lo_open = bound(lo, lo_open, True)
        hi_text, hi_open = bound(hi, hi_open, False)
        query = f'@obs[{metric}][{period}]:[{lo_text} {hi_text}]'
        want = expected(metric, period,
                        float('-inf') if lo is None else lo, lo_open,
                        float('inf') if hi is None else hi, hi_open)
        env.assertEqual(search(env, query), want, message=query)


@skip(no_json=True)
@unstable_features
def testMinAboveMaxIsAnErrorAsForANumericRange(env):
    """As `@n:[5 1]` does: the index has a TAG field, so the query is validated."""
    load(env, OBS + TEAM + ['$.n', 'AS', 'n', 'NUMERIC'])
    env.expect('FT.SEARCH', 'idx', '@n:[5 1]', 'DIALECT', 2).error().contains('min > max')
    env.expect('FT.SEARCH', 'idx', '@obs[headcount][2026-06]:[200 100]', 'DIALECT', 2) \
        .error().contains('min > max')
