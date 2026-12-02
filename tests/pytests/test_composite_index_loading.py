# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Index loading on a COMPOSITE field: `@field[tag]...:[min max] => {$as: alias}` puts the number of
the record the condition matched into each result as `alias`, read from the index rather than the
JSON document. Both COMPOSITE and `$as` are unstable features."""

import functools
import json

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

SCHEMA = OBS + KEYED + ['$.team', 'AS', 'team', 'TAG', '$.id', 'AS', 'id', 'NUMERIC', 'SORTABLE']

# id -> (team, obs records as (metric, period, value), keyed members).
DOCS = {
    1: ('a', [('headcount', '2026-06', 340), ('revenue', 'fy2025', 3.1e9)], {'revenue': 5, 'cost': 3}),
    2: ('a', [('headcount', '2026-06', 90)], {'cost': 7}),
    # Two records under one key.
    3: ('b', [('headcount', '2026-06', 150), ('headcount', '2026-06', 250)], {}),
    4: ('b', [('revenue', 'fy2025', 5e8)], {'revenue': 2e9}),
    5: ('a', [], {}),
}

HC = '@obs[headcount][2026-06]'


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


def load(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *SCHEMA).ok()
    conn = getConnectionByEnv(env)
    for i, (team, obs, m) in DOCS.items():
        conn.execute_command('JSON.SET', f'doc:{i}', '$', json.dumps({
            'id': i, 'team': team, 'm': m,
            'obs': [{'metric': mt, 'period': p, 'value': v} for mt, p, v in obs]}))
    return conn


def rows(env, query, *args):
    """FT.AGGREGATE rows as dicts, after the leading count (which a cluster may report
    differently)."""
    res = env.cmd('FT.AGGREGATE', 'idx', query, *args)
    return [to_dict(row) for row in res[1:]]


def by_id(env, query, *args):
    """The rows of `query`, sorted by document id."""
    return rows(env, query, 'LOAD', 1, '@id', *args, 'SORTBY', 2, '@id', 'ASC')


@skip(no_json=True)
@unstable_features
def testLoadsTheMatchedRecordsNumber(env):
    """Each result carries the number of the record its condition matched, on an array of records
    and on a keyed object."""
    load(env)
    env.assertEqual(by_id(env, f'{HC}:[0 200] => {{$as: hc}}'),
                    [{'id': '2', 'hc': '90'}, {'id': '3', 'hc': '150'}])
    env.assertEqual(by_id(env, '@obs[revenue][fy2025]:[-inf +inf] => {$as: rev}'),
                    [{'id': '1', 'rev': '3100000000'}, {'id': '4', 'rev': '500000000'}])
    env.assertEqual(by_id(env, '@m[revenue]:[-inf +inf] => {$as: rev}'),
                    [{'id': '1', 'rev': '5'}, {'id': '4', 'rev': '2000000000'}])
    env.assertEqual(by_id(env, '@m[cost]:[5 +inf] => {$as: cost}'), [{'id': '2', 'cost': '7'}])


@skip(no_json=True)
@unstable_features
def testADocumentWithSeveralMatchingRecordsLoadsOneOfThem(env):
    """doc:3 has two records under the same key. When both match, the document is returned once
    with one of their numbers, as a multi-value NUMERIC field loads one of its matching values;
    when only one matches, it is that one."""
    load(env)
    [row] = by_id(env, f'{HC}:[100 300] => {{$as: hc}} @team:{{b}}')
    env.assertEqual(row['id'], '3')
    env.assertContains(row['hc'], ['150', '250'])
    env.assertEqual(by_id(env, f'{HC}:[200 300] => {{$as: hc}}'), [{'id': '3', 'hc': '250'}])


@skip(no_json=True)
@unstable_features
def testSortByTheAlias(env):
    """FT.AGGREGATE and FT.SEARCH sort by the alias, also after a cluster merge."""
    load(env)
    query = f'{HC}:[0 +inf] => {{$as: hc}}'
    sorted_rows = rows(env, query, 'LOAD', 1, '@id', 'SORTBY', 2, '@hc', 'DESC')
    env.assertEqual([row['id'] for row in sorted_rows], ['1', '3', '2'], message=sorted_rows)
    env.assertEqual(sorted_rows[0]['hc'], '340')
    env.assertContains(sorted_rows[1]['hc'], ['150', '250'])
    env.assertEqual(sorted_rows[2]['hc'], '90')

    res = env.cmd('FT.SEARCH', 'idx', query, 'SORTBY', 'hc', 'ASC', 'RETURN', 1, 'hc')
    env.assertEqual(res[:3], [3, 'doc:2', ['hc', '90']], message=res)
    env.assertEqual(res[5:], ['doc:1', ['hc', '340']], message=res)


@skip(no_json=True)
@unstable_features
def testApplyAndFilterReadTheAlias(env):
    """APPLY and FILTER read the alias like any field."""
    load(env)
    env.assertEqual(rows(env, '@m[revenue]:[-inf +inf] => {$as: rev}', 'LOAD', 1, '@id',
                         'APPLY', '@rev * 2', 'AS', 'twice', 'FILTER', '@rev < 1000',
                         'SORTBY', 2, '@id', 'ASC'),
                    [{'id': '1', 'rev': '5', 'twice': '10'}])


@skip(no_json=True)
@unstable_features
def testOptionalConditionSortsByAMetricItDoesNotFilterOn(env):
    """Under `~` the condition filters nothing: every result of the rest of the query is returned,
    the ones with a matching record carry the value, and the others, without one, sort last."""
    load(env)
    query = f'@team:{{a}} ~{HC}:[-inf +inf] => {{$as: hc}}'
    for order, expected in [('DESC', [('1', '340'), ('2', '90'), ('5', None)]),
                            ('ASC', [('2', '90'), ('1', '340'), ('5', None)])]:
        res = rows(env, query, 'LOAD', 1, '@id', 'SORTBY', 2, '@hc', order)
        env.assertEqual([(row['id'], row.get('hc')) for row in res], expected, message=(order, res))

    res = env.cmd('FT.SEARCH', 'idx', query, 'SORTBY', 'hc', 'DESC', 'RETURN', 1, 'hc')
    env.assertEqual(res, [3, 'doc:1', ['hc', '340'], 'doc:2', ['hc', '90'], 'doc:5', []])

    # At the root, an optional condition returns every document.
    env.assertEqual(by_id(env, f'~@m[revenue]:[-inf +inf] => {{$as: rev}}'),
                    [{'id': '1', 'rev': '5'}, {'id': '2'}, {'id': '3'},
                     {'id': '4', 'rev': '2000000000'}, {'id': '5'}])


@skip(no_json=True)
@unstable_features
def testPlacementUnderAndOr(env):
    """Under AND every result has the value; under OR only the results matched through the
    condition; and several conditions load under their own aliases."""
    load(env)
    [row] = by_id(env, f'@team:{{b}} {HC}:[0 +inf] => {{$as: hc}}')
    env.assertEqual(row['id'], '3')
    env.assertContains(row['hc'], ['150', '250'])

    env.assertEqual(by_id(env, f'{HC}:[300 +inf] => {{$as: hc}} | @team:{{a}}'),
                    [{'id': '1', 'hc': '340'}, {'id': '2'}, {'id': '5'}])
    env.assertEqual(by_id(env, f'{HC}:[0 +inf] => {{$as: hc}} '
                               '@obs[revenue][fy2025]:[0 +inf] => {$as: rev}'),
                    [{'id': '1', 'hc': '340', 'rev': '3100000000'}])
    env.assertEqual(by_id(env, f'{HC}:[0 100] => {{$as: hc}} | @m[revenue]:[1e9 +inf] => {{$as: rev}}'),
                    [{'id': '2', 'hc': '90'}, {'id': '4', 'rev': '2000000000'}])


@skip(no_json=True)
@unstable_features
def testDocumentMatchedByEveryBranchKeepsTheValue(env):
    """A weight-0 union with a loading branch is read in full, so a document matched by several
    branches keeps the value."""
    load(env)
    env.assertEqual(by_id(env, f'(@team:{{a}} | {HC}:[300 +inf] => {{$as: hc}}) => {{$weight: 0}}',
                          'FILTER', '@id == 1'),
                    [{'id': '1', 'hc': '340'}])


@skip(no_json=True)
@unstable_features
def testRejectedUnderNegation(env):
    """The documents a NOT yields are those its child did not match, so there is no value to
    load."""
    load(env)
    for query in [f'-{HC}:[0 +inf] => {{$as: hc}}',
                  f'@team:{{a}} -(@team:{{b}} | {HC}:[0 +inf] => {{$as: hc}})']:
        env.expect('FT.AGGREGATE', 'idx', query).error() \
            .contains('`$as` is not supported under a negation')


@skip(no_json=True)
@unstable_features
def testAliasCollisions(env):
    """An alias given twice, or naming a schema field, is rejected, as on a NUMERIC clause."""
    load(env)
    env.expect('FT.AGGREGATE', 'idx', f'{HC}:[0 +inf] => {{$as: v}} | @m[cost]:[0 +inf] => {{$as: v}}') \
        .error().contains('Property `v` specified more than once')
    env.expect('FT.AGGREGATE', 'idx', f'{HC}:[0 +inf] => {{$as: team}}').error() \
        .contains('Property `team` already exists in schema')


@skip(no_json=True, cluster=True)
@unstable_features
def testAliasErrors(env):
    """`$as` on a clause other than NUMERIC or COMPOSITE, or with an invalid or reserved name, is
    rejected at parse time; and the gate is reported when the flag is off."""
    load(env)
    for query in ['@team:{a} => {$as: v}', f'({HC}:[0 +inf] @team:{{a}}) => {{$as: v}}']:
        env.expect('FT.AGGREGATE', 'idx', query).error() \
            .contains('`$as` is supported only on NUMERIC and COMPOSITE clauses')
    env.expect('FT.AGGREGATE', 'idx', f'{HC}:[0 +inf] => {{$as: $name}}', 'PARAMS', 2, 'name', 'a b') \
        .error().contains('`$as` requires a valid property name')
    env.expect('FT.AGGREGATE', 'idx', f'{HC}:[0 +inf] => {{$as: __key}}').error() \
        .contains('`$as` aliases starting with `__` are reserved')

    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.AGGREGATE', 'idx', f'{HC}:[0 +inf] => {{$as: v}}').error() \
            .contains('ENABLE_UNSTABLE_FEATURES')
    finally:
        restore()


@skip(no_json=True, cluster=True)
@unstable_features
def testExplainShowsTheAlias(env):
    """FT.EXPLAIN prints the alias on the COMPOSITE condition that loads it."""
    load(env)
    res = env.cmd('FT.EXPLAIN', 'idx', f'@team:{{a}} ~{HC}:[(100 +inf] => {{$as: hc}}')
    env.assertContains('COMPOSITE {@obs[headcount][2026-06] 100.000000 < value <= inf} => {$as: hc}',
                       res)
    env.assertNotContains('$as', env.cmd('FT.EXPLAIN', 'idx', f'{HC}:[(100 +inf]'))


def iterators_profile(reply):
    """The `Iterators profile` section of an FT.PROFILE reply, without its timings."""
    def without_time(node):
        if not isinstance(node, list):
            return node
        out, i = [], 0
        while i < len(node):
            if node[i] == 'Time':
                i += 2
                continue
            out.append(without_time(node[i]))
            i += 1
        return out

    if isinstance(reply, list):
        for i, item in enumerate(reply):
            if item == 'Iterators profile':
                return without_time(reply[i + 1])
            found = iterators_profile(item)
            if found is not None:
                return found
    return None


def processor_types(reply):
    types = []
    if isinstance(reply, list):
        for i, item in enumerate(reply):
            if item == 'Type' and i + 1 < len(reply) and isinstance(reply[i + 1], str):
                types.append(reply[i + 1])
            else:
                types.extend(processor_types(item))
    return types


@skip(no_json=True, cluster=True)
@unstable_features
def testProfile(env):
    """The loading decorator is invisible in the iterator profile, and a query that returns only the
    alias never reads the document."""
    load(env)
    for plain in [f'{HC}:[0 +inf]', f'{HC}:[0 +inf] | @team:{{a}}', f'@team:{{a}} ~{HC}:[0 +inf]']:
        loading = plain.replace(f'{HC}:[0 +inf]', f'{HC}:[0 +inf] => {{$as: hc}}')
        plain_res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', plain)
        loading_res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', loading)
        env.assertIsNotNone(iterators_profile(plain_res), message=plain_res)
        env.assertEqual(iterators_profile(loading_res), iterators_profile(plain_res), message=plain)

    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', f'{HC}:[0 +inf] => {{$as: hc}}',
                  'SORTBY', 2, '@hc', 'ASC')
    types = processor_types(res[1])
    env.assertContains('Metrics Applier', types, message=res)
    for loader in ['Loader', 'Threadsafe-Loader']:
        env.assertNotContains(loader, types, message=res)


@skip(no_json=True)
@unstable_features
def testDialects(env):
    """The bracket syntax needs DIALECT 2 or above. Under DIALECT 4, or WITHOUTCOUNT, a numeric
    SORTBY would let the optimizer replace the iterator tree with a numeric top-k that drops the
    loaded value, so a loading query runs unoptimized and keeps it."""
    load(env)
    query = f'{HC}:[0 +inf] => {{$as: hc}} @team:{{a}}'
    env.expect('FT.AGGREGATE', 'idx', query, 'DIALECT', 1).error()
    expected = [{'id': '2', 'hc': '90'}, {'id': '1', 'hc': '340'}]
    for dialect in [2, 3, 4]:
        for sort_by in ['@id', '@hc']:
            res = rows(env, query, 'LOAD', 1, '@id', 'SORTBY', 2, sort_by,
                       'DESC' if sort_by == '@id' else 'ASC', 'DIALECT', dialect)
            env.assertEqual(res, expected, message=(dialect, sort_by))
    for optimize in [['WITHOUTCOUNT'], ['DIALECT', 4]]:
        res = env.cmd('FT.SEARCH', 'idx', query, 'SORTBY', 'id', 'DESC', 'RETURN', 1, 'hc', *optimize)
        env.assertEqual(res[1:], ['doc:2', ['hc', '90'], 'doc:1', ['hc', '340']],
                        message=(optimize, res))


@skip(no_json=True)
@unstable_features
def testSortByTheAliasAcrossManyDocuments(env):
    """Enough documents that every shard of a cluster holds some: the coordinator merges the
    shards' rows by the alias, and APPLY and GROUPBY read it after the merge."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *SCHEMA).ok()
    conn = getConnectionByEnv(env)
    n = 60
    for i in range(1, n + 1):
        # Every third document has no headcount record.
        obs = [] if i % 3 == 0 else [{'metric': 'headcount', 'period': '2026-06', 'value': i * 10}]
        conn.execute_command('JSON.SET', f'doc:{i}', '$', json.dumps(
            {'id': i, 'team': 'a', 'm': {}, 'obs': obs}))
    with_hc = [i for i in range(1, n + 1) if i % 3]

    res = rows(env, f'{HC}:[0 +inf] => {{$as: hc}}', 'LOAD', 1, '@id',
               'SORTBY', 2, '@hc', 'DESC', 'LIMIT', 0, 5)
    env.assertEqual(res, [{'id': str(i), 'hc': str(i * 10)} for i in sorted(with_hc)[::-1][:5]])

    res = env.cmd('FT.SEARCH', 'idx', f'{HC}:[0 +inf] => {{$as: hc}}', 'SORTBY', 'hc', 'ASC',
                  'RETURN', 1, 'hc', 'LIMIT', 0, 3)
    env.assertEqual(res, [len(with_hc)] + [x for i in with_hc[:3] for x in (f'doc:{i}', ['hc', str(i * 10)])])

    # Under `~`, the documents without a record sort last after the merge.
    res = rows(env, f'@team:{{a}} ~{HC}:[0 +inf] => {{$as: hc}}', 'LOAD', 1, '@id',
               'SORTBY', 4, '@hc', 'ASC', '@id', 'ASC', 'LIMIT', len(with_hc) - 1, 3)
    last = max(with_hc)
    env.assertEqual(res, [{'id': str(last), 'hc': str(last * 10)}, {'id': '3'}, {'id': '6'}])

    res = rows(env, f'{HC}:[0 +inf] => {{$as: hc}}', 'APPLY', '@hc / 10', 'AS', 'tenth',
               'GROUPBY', 0, 'REDUCE', 'SUM', 1, '@tenth', 'AS', 'sum',
               'REDUCE', 'MAX', 1, '@hc', 'AS', 'max')
    env.assertEqual(res, [{'sum': str(sum(with_hc)), 'max': str(last * 10)}])
