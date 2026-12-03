# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for the COMPOUND keyword, its optional INDEX clause, and the bracket shorthand
`@field[tag]...:[min max]`, which means the group `@field:( @tag1:{..} ... @num:[min max] )`."""

import functools
import json
import random

from common import *

# The routing order is the listed order: metric, then period, then value.
OBS = ['$.obs[*]', 'AS', 'obs', 'COMPOUND', 3,
       '$.metric', 'AS', 'metric', 'TAG',
       '$.period', 'AS', 'period', 'TAG',
       '$.value', 'AS', 'value', 'NUMERIC']

# A keyed object: the member name is the label, the member value is the number.
KEYED = ['$.m', 'AS', 'm', 'COMPOUND', 2,
         'KEY', 'AS', 'label', 'TAG',
         '$', 'AS', 'value', 'NUMERIC']

TEAM = ['$.team', 'AS', 'team', 'TAG']

# Each record is (metric, period, value); `m` is the keyed object.
DOCS = {
    'doc:1': ('a', [('headcount', '2026-06', 340), ('headcount', '2026-09', 410),
                    ('revenue', 'fy2025', 3.1e9)], {'revenue': 5, 'cost': 3}),
    'doc:2': ('a', [('headcount', '2026-06', 90), ('revenue', 'fy2025', 5e8)], {'revenue': 2e9}),
    'doc:3': ('b', [('headcount', '2026-06', 150), ('headcount', '2026-06', 250)], {'cost': 7}),
    'doc:4': ('b', [('headcount', '2026-06', 120), ('headcount', '2026-09', 120)], {}),
    'doc:5': ('a', [], {}),
    'doc:6': ('b', [('headcount', '2026-06', 100)], {'revenue': 100}),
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


def put(conn, key, team, records, members):
    conn.execute_command('JSON.SET', key, '$', json.dumps({
        'team': team, 'm': members,
        'obs': [{'metric': m, 'period': p, 'value': v} for m, p, v in records]}))


def load(env, schema=None):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *(schema or OBS + KEYED + TEAM)).ok()
    conn = getConnectionByEnv(env)
    for key, (team, records, members) in DOCS.items():
        put(conn, key, team, records, members)
    return conn


def search(env, query, *args):
    """The keys `query` returns, sorted; every result must be counted once."""
    res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'LIMIT', 0, 1000, 'DIALECT', 2, *args)
    env.assertEqual(res[0], len(res) - 1, message=res)
    return sorted(res[1:])


def keys(*numbers):
    return sorted(f'doc:{n}' for n in numbers)


def escape_tag(value):
    return ''.join('\\' + c if not c.isalnum() and c != '_' else c for c in value)


def obs(metric, period, rng):
    """The same condition as shorthand and as a group."""
    return (f'@obs[{metric}][{period}]:{rng}',
            f'@obs:( @metric:{{{escape_tag(metric)}}} @period:{{{escape_tag(period)}}} '
            f'@value:{rng} )')


def keyed(label, rng):
    return f'@m[{label}]:{rng}', f'@m:( @label:{{{escape_tag(label)}}} @value:{rng} )'


def attribute(env, name):
    return [to_dict(a) for a in index_info(env)['attributes'] if to_dict(a)['attribute'] == name][0]


@skip(no_json=True, cluster=True)
@unstable_features
def testCompoundIsTheTypeAndNestedAnAlias(env):
    """COMPOUND creates the field, in any case; NESTED still does; FT.INFO says COMPOUND."""
    for keyword in ('COMPOUND', 'compound', 'NESTED'):
        schema = ['$.m', 'AS', 'm', keyword, 2, 'KEY', 'AS', 'label', 'TAG',
                  '$', 'AS', 'value', 'NUMERIC']
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', *schema).ok()
        env.assertEqual(attribute(env, 'm')['type'], 'COMPOUND', message=keyword)
        env.expect('FT.DROPINDEX', 'idx').ok()


@skip(no_json=True, cluster=True)
def testCompoundNeedsTheUnstableFeaturesFlag(env):
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', *OBS).error() \
            .contains('COMPOUND is unavailable when `ENABLE_UNSTABLE_FEATURES` is off')
        # With the flag off, `compound` is no type: it ends no field's options and names a field.
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'NOSTEM', 'compound', 'TEXT').ok()
        names = [a[a.index('attribute') + 1] for a in index_info(env)['attributes']]
        env.assertEqual(names, ['title', 'compound'])
    finally:
        restore()


@skip(no_json=True, cluster=True)
@unstable_features
def testWithoutIndexTheListedOrderRoutes(env):
    """Without INDEX the levels are the sub-fields in listed order, as an explicit INDEX gives."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', *OBS).ok()
    env.assertEqual(attribute(env, 'obs')['index'], ['metric', 'period', 'value'])
    env.expect('FT.DROPINDEX', 'idx').ok()
    # A TAG last is a TAG terminal, also without INDEX.
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.i[*]', 'AS', 'i', 'COMPOUND', 2,
               '$.c', 'AS', 'c', 'TAG', '$.s', 'AS', 's', 'TAG').ok()
    env.assertEqual(attribute(env, 'i')['index'], ['c', 's'])


@skip(no_json=True)
@unstable_features
def testOmittedAndExplicitIndexMeanTheSameModel(env):
    """The same documents and queries answer alike with INDEX omitted and with it given."""
    explicit = OBS + ['INDEX', 3, 'metric', 'period', 'value'] + KEYED + ['INDEX', 2, 'label', 'value'] + TEAM
    queries = [g for pair in (obs('headcount', '2026-06', '[100 +inf]'),
                              obs('revenue', 'fy2025', '[0 1e9]'),
                              keyed('revenue', '[0 10]'), keyed('cost', '[0 +inf]')) for g in pair]
    results = []
    for schema in (None, explicit):
        load(env, schema)
        results.append([search(env, q) for q in queries])
        env.expect('FT.DROPINDEX', 'idx').ok()
    env.assertEqual(results[0], results[1])
    env.assertEqual(results[0][0], keys(1, 3, 4, 6))


@skip(no_json=True, cluster=True)
@unstable_features
def testWithoutIndexANumericMustBeListedLast(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.m', 'AS', 'm', 'COMPOUND', 2,
               '$', 'AS', 'value', 'NUMERIC', 'KEY', 'AS', 'label', 'TAG').error() \
        .contains('the NUMERIC sub-field `value` must be listed last')
    # Given INDEX, the listed order does not matter.
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.m', 'AS', 'm', 'COMPOUND', 2,
               '$', 'AS', 'value', 'NUMERIC', 'KEY', 'AS', 'label', 'TAG',
               'INDEX', 2, 'label', 'value').ok()


@skip(no_json=True, cluster=True)
@unstable_features
def testAFieldAfterTheSubFieldsMayHaveThePathIndex(env):
    """`INDEX` opens the clause only when a number follows; otherwise it is the next field's path."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', *KEYED, 'INDEX', 'AS', 'ix', 'TAG').ok()
    env.assertEqual(attribute(env, 'ix')['identifier'], 'INDEX')
    env.assertEqual(attribute(env, 'm')['index'], ['label', 'value'])


@skip(no_json=True)
@unstable_features
def testShorthandMatchesTheGroup(env):
    """Each shorthand returns what its group does, and the documents expected."""
    load(env)
    cases = [
        (obs('headcount', '2026-06', '[100 +inf]'), keys(1, 3, 4, 6)),
        (obs('headcount', '2026-06', '[-inf 100]'), keys(2, 6)),
        (obs('headcount', '2026-09', '[0 1000]'), keys(1, 4)),
        (obs('revenue', 'fy2025', '[1e9 +inf]'), keys(1)),
        # A single number, and exclusive bounds.
        (obs('headcount', '2026-06', '[120]'), keys(4)),
        (obs('headcount', '2026-06', '[(100 150]'), keys(3, 4)),
        (obs('headcount', '2026-06', '[100 (150]'), keys(4, 6)),
        (obs('headcount', '2026-06', '[(100 (100]'), keys()),
        # A value no record has, or two values never together.
        (obs('nope', '2026-06', '[-inf +inf]'), keys()),
        (obs('revenue', '2026-06', '[-inf +inf]'), keys()),
        (keyed('revenue', '[0 10]'), keys(1)),
        (keyed('revenue', '[(5 +inf]'), keys(2, 6)),
        (keyed('cost', '[0 +inf]'), keys(1, 3)),
    ]
    for (short, group), expected in cases:
        env.assertEqual(search(env, short), expected, message=short)
        env.assertEqual(search(env, group), expected, message=group)


@skip(no_json=True)
@unstable_features
def testShorthandCombinesAsTheGroupDoes(env):
    """AND, OR, `-` and `~` around the shorthand answer as around the group."""
    load(env)
    hc06, hc06_group = obs('headcount', '2026-06', '[100 +inf]')
    hc09, hc09_group = obs('headcount', '2026-09', '[100 +inf]')
    rev, rev_group = keyed('revenue', '[0 1e9]')
    cases = [
        ('@team:{{a}} {hc06}', keys(1)),
        ('{hc06} {hc09}', keys(1, 4)),
        ('{hc06} | {rev}', keys(1, 3, 4, 6)),
        ('({hc09} | {rev}) @team:{{a}}', keys(1)),
        ('-{hc06}', keys(2, 5)),
        ('@team:{{a}} -{hc06}', keys(2, 5)),
        ('-({hc06} | {rev})', keys(2, 5)),
        ('@team:{{a}} ~{hc06}', keys(1, 2, 5)),
        ('~{hc06}', keys(1, 2, 3, 4, 5, 6)),
        # The shorthand next to the group form on the same field.
        ('{hc06} {hc09_group}', keys(1, 4)),
    ]
    for template, expected in cases:
        short = template.format(hc06=hc06, hc09=hc09, rev=rev, hc09_group=hc09_group)
        group = template.format(hc06=hc06_group, hc09=hc09_group, rev=rev_group,
                                hc09_group=hc09_group)
        env.assertEqual(search(env, short), expected, message=short)
        env.assertEqual(search(env, group), expected, message=group)


@skip(no_json=True)
@unstable_features
def testShorthandTakesParams(env):
    load(env)
    env.assertEqual(search(env, '@obs[$m][$p]:[$lo $hi]', 'PARAMS', 8,
                           'm', 'headcount', 'p', '2026-06', 'lo', 100, 'hi', 'inf'),
                    keys(1, 3, 4, 6))
    env.assertEqual(search(env, '@m[$label]:[0 1e9]', 'PARAMS', 2, 'label', 'revenue'),
                    keys(1, 6))
    # A parameter value is the tag itself: case-folded, not unescaped as a typed one is.
    env.assertEqual(search(env, '@obs[$m][$p]:[0 +inf]', 'PARAMS', 4,
                           'm', 'HEADCOUNT', 'p', '2026-06'), keys(1, 2, 3, 4, 6))
    env.expect('FT.SEARCH', 'idx', '@obs[$m][2026-06]:[0 1]', 'PARAMS', 2, 'x', 'y',
               'DIALECT', 2).error().contains('Parameter not found')


@skip(no_json=True)
@unstable_features
def testBracketValuesAreEscapedAsTagValuesAre(env):
    """A bracket value is case-folded and unescaped; surrounding spaces are not part of it."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *OBS).ok()
    conn = getConnectionByEnv(env)
    put(conn, 'doc:1', 'a', [('head count', '2026-06', 1), ('a]b', 'x', 2), ('$dollar', 'y', 3)], {})
    put(conn, 'doc:2', 'a', [('Head Count', '2026-06', 4)], {})
    env.assertEqual(search(env, r'@obs[head\ count][2026-06]:[0 10]'), keys(1, 2))
    env.assertEqual(search(env, r'@obs[ HEAD\ COUNT ][2026\-06]:[0 10]'), keys(1, 2))
    env.assertEqual(search(env, r'@obs[a\]b][x]:[0 10]'), keys(1))
    env.assertEqual(search(env, r'@obs[\$dollar][y]:[0 10]'), keys(1))
    env.assertEqual(search(env, '@obs[$m][y]:[0 10]', 'PARAMS', 2, 'm', '$dollar'), keys(1))


@skip(no_json=True)
@unstable_features
def testCaseSensitiveLevel(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.obs[*]', 'AS', 'obs', 'COMPOUND', 3,
               '$.metric', 'AS', 'metric', 'TAG', 'CASESENSITIVE',
               '$.period', 'AS', 'period', 'TAG',
               '$.value', 'AS', 'value', 'NUMERIC').ok()
    conn = getConnectionByEnv(env)
    put(conn, 'doc:1', 'a', [('Head', 'Q1', 1)], {})
    put(conn, 'doc:2', 'a', [('head', 'q1', 2)], {})
    env.assertEqual(search(env, '@obs[Head][q1]:[0 10]'), keys(1))
    env.assertEqual(search(env, '@obs[head][Q1]:[0 10]'), keys(2))
    env.assertEqual(search(env, '@obs[HEAD][q1]:[0 10]'), keys())


@skip(no_json=True)
@unstable_features
def testBracketsBindToLevelsInIndexOrder(env):
    """With an INDEX order other than the listed one, the brackets follow INDEX."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.obs[*]', 'AS', 'obs', 'COMPOUND', 3,
               '$.value', 'AS', 'value', 'NUMERIC',
               '$.metric', 'AS', 'metric', 'TAG',
               '$.period', 'AS', 'period', 'TAG',
               'INDEX', 3, 'period', 'metric', 'value').ok()
    conn = getConnectionByEnv(env)
    put(conn, 'doc:1', 'a', [('headcount', 'q1', 5)], {})
    env.assertEqual(search(env, '@obs[q1][headcount]:[0 10]'), keys(1))
    env.assertEqual(search(env, '@obs[headcount][q1]:[0 10]'), keys())


def by_id(env, query, *args):
    res = env.cmd('FT.AGGREGATE', 'idx', query, 'LOAD', 1, '@__key', *args, 'DIALECT', 2)
    rows = [to_dict(r) for r in res[1:]]
    return sorted(rows, key=lambda r: r['__key'])


@skip(no_json=True)
@unstable_features
def testAliasOnTheShorthandLoadsAsOnTheGroup(env):
    """`=> {$as: x}` on the shorthand loads the matched number, as on the group."""
    load(env)
    for short, group in (obs('revenue', 'fy2025', '[-inf +inf]'), keyed('revenue', '[0 1e9]')):
        expected = by_id(env, f'{group} => {{$as: x}}')
        env.assertGreater(len(expected), 0, message=group)
        env.assertEqual(by_id(env, f'{short} => {{$as: x}}'), expected, message=short)
    env.assertEqual(by_id(env, '@m[revenue]:[0 1e9] => {$as: rev}'),
                    [{'__key': 'doc:1', 'rev': '5'}, {'__key': 'doc:6', 'rev': '100'}])
    # Optional: documents without a match keep no value; with SORTBY it sorts by the alias.
    rows = by_id(env, '@team:{a} ~@m[revenue]:[-inf +inf] => {$as: rev}')
    env.assertEqual(rows, [{'__key': 'doc:1', 'rev': '5'}, {'__key': 'doc:2', 'rev': '2000000000'},
                           {'__key': 'doc:5'}])
    res = env.cmd('FT.AGGREGATE', 'idx', '@obs[headcount][2026-09]:[0 +inf] => {$as: hc}',
                  'SORTBY', 2, '@hc', 'DESC', 'DIALECT', 2)
    env.assertEqual(res[1:], [['hc', '410'], ['hc', '120']])
    env.expect('FT.AGGREGATE', 'idx', '-@m[revenue]:[0 +inf] => {$as: rev}', 'DIALECT', 2) \
        .error().contains('negation')


@skip(no_json=True)
@unstable_features
def testInvalidShorthandIsRejected(env):
    load(env, OBS + KEYED + TEAM + ['$.i[*]', 'AS', 'i', 'COMPOUND', 2,
                                    '$.c', 'AS', 'c', 'TAG', '$.s', 'AS', 's', 'TAG'])
    for query, message in (
            # Every routing level is given, no more.
            ('@obs[headcount]:[0 1]', 'Wrong number of COMPOUND key values'),
            ('@obs[a][b][c]:[0 1]', 'Wrong number of COMPOUND key values'),
            ('@obs[a][b][c][d]:[0 1]', 'Wrong number of COMPOUND key values'),
            ('@m[a][b]:[0 1]', 'Wrong number of COMPOUND key values'),
            ('@obs[][2026-06]:[0 1]', 'Empty COMPOUND key'),
            ('@obs[ ][2026-06]:[0 1]', 'Empty COMPOUND key'),
            ('@obs[$][2026-06]:[0 1]', 'Empty COMPOUND key'),
            ('@obs[head count][2026-06]:[0 1]', 'Expected one COMPOUND key value'),
            ('@obs[headcount][2026-06', 'Unterminated COMPOUND key'),
            ('@obs[headcount][2026-06]', 'Syntax error'),
            ('@obs[headcount][2026-06]:{a}', 'Syntax error'),
            ('@obs[headcount][2026-06]:[200 100]', 'min > max'),
            ('@team[a]:[0 1]', 'Expected a COMPOSITE or COMPOUND field'),
            ('@nope[a]:[0 1]', 'Unknown field'),
            # The range is on the terminal, so it must be NUMERIC.
            ('@i[a]:[0 1]', 'The bracket form needs a NUMERIC last level'),
            # Inside a group, names are sub-fields.
            ('@obs:( @metric[a]:[0 1] )', 'not supported on a sub-field of a COMPOUND group'),
            ('@obs:( @m[a]:[0 1] )', 'Unknown sub-field of the COMPOUND group')):
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains(message)


@skip(no_json=True, cluster=True)
@unstable_features
def testExplainShowsTheGroup(env):
    """The shorthand is the group: FT.EXPLAIN prints the same tree."""
    load(env)
    for short, group in (obs('headcount', '2026-06', '[(100 +inf]'), keyed('cost', '[1 2]')):
        explain = env.cmd('FT.EXPLAIN', 'idx', short, 'DIALECT', 2)
        env.assertEqual(explain, env.cmd('FT.EXPLAIN', 'idx', group, 'DIALECT', 2))
        env.assertContains('COMPOUND:@', explain)


@skip(no_json=True)
@unstable_features
def testShorthandNeedsDialectTwo(env):
    load(env)
    env.expect('FT.SEARCH', 'idx', '@m[revenue]:[0 10]', 'DIALECT', 1).error()
    env.assertEqual(search(env, '@m[revenue]:[0 10]', 'DIALECT', 3), keys(1))


@skip(no_json=True, cluster=True)
def testShorthandNeedsTheUnstableFeaturesFlag(env):
    restore = set_unstable_features(env, True)
    try:
        load(env)
    finally:
        restore()
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.SEARCH', 'idx', '@m[revenue]:[0 10]', 'DIALECT', 2).error() \
            .contains('COMPOUND is unavailable when `ENABLE_UNSTABLE_FEATURES` is off')
        env.assertEqual(search(env, '@team:{a}'), keys(1, 2, 5))
    finally:
        restore()


@skip(no_json=True)
@unstable_features
def testRandomShorthandsMatchTheGroupAndAScan(env):
    """Random records and ranges: the shorthand, its group, and a scan of the records agree."""
    rng = random.Random(11)
    metrics, periods = ['m0', 'm1', 'm2'], ['p0', 'p1', 'p2']
    docs = {f'doc:{d}': [(rng.choice(metrics), rng.choice(periods), rng.randint(-50, 50))
                         for _ in range(rng.randint(0, 12))] for d in range(1, 201)}
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *OBS).ok()
    conn = getConnectionByEnv(env)
    for key, records in docs.items():
        put(conn, key, 'a', records, {})

    for _ in range(40):
        metric, period = rng.choice(metrics), rng.choice(periods)
        lo, hi = sorted(rng.randint(-60, 60) for _ in range(2))
        lo_open, hi_open = rng.random() < 0.5, rng.random() < 0.5
        rng_text = f'[{"(" if lo_open else ""}{lo} {"(" if hi_open else ""}{hi}]'
        want = sorted(key for key, records in docs.items() if any(
            m == metric and p == period and (v > lo if lo_open else v >= lo)
            and (v < hi if hi_open else v <= hi) for m, p, v in records))
        short, group = obs(metric, period, rng_text)
        env.assertEqual(search(env, short), want, message=short)
        env.assertEqual(search(env, group), want, message=group)
