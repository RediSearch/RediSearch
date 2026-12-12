# -*- coding: utf-8 -*-

import json
import threading
from includes import *
from common import *
from RLTest import Env

# A multivalue numeric field stores one range-tree entry per value, so a doc id
# can repeat with different scores. These tests pin how the numeric SORTBY
# optimizer collapses that back to one result per doc.

# Each doc's first array element is deliberately neither its min nor its max, so
# the returned order alone reveals which value the engine ranks a doc by.
DOCS = {
    'doc:1': [90, 5],
    'doc:2': [40, 60],
    'doc:3': [10],   # single-value control
    'doc:4': [70, 20],
    'doc:5': [50],   # sits between doc:2's first element and its max, separating the two
}

# Ground truth: one result per doc, ranked by the first array element. Holds
# while every value shares one range-tree leaf; values spanning split leaves are
# a separate regime, not covered here.
ASC_IDS = ['doc:3', 'doc:2', 'doc:5', 'doc:4', 'doc:1']
DESC_IDS = list(reversed(ASC_IDS))


def _load(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.n[*]', 'AS', 'n', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'idx_s', 'ON', 'JSON', 'SCHEMA',
               '$.n[*]', 'AS', 'n', 'NUMERIC', 'SORTABLE').ok()
    for key, arr in DOCS.items():
        conn.execute_command('JSON.SET', key, '$', json.dumps({'n': arr}))


def _search(env, idx, direction, optimized, query='@n:[-inf +inf]', limit=10):
    cmd = ['ft.search', idx, query, 'SORTBY', 'n', direction,
           'LIMIT', 0, limit, 'NOCONTENT']
    if optimized:
        cmd.append('WITHOUTCOUNT')
    return env.cmd(*cmd)


@skip(no_json=True, cluster=True)
def testMultivalueOptimizerDedupsAndRanksByFirst(env):
    """A multivalue numeric doc is returned once by the SORTBY optimizer,
    ranked by its first array element; sortable and non-sortable agree."""
    _load(env)
    for idx in ('idx', 'idx_s'):
        opt_asc = _search(env, idx, 'ASC', optimized=True)
        opt_desc = _search(env, idx, 'DESC', optimized=True)

        env.assertEqual(opt_asc, [len(DOCS)] + ASC_IDS, message=f'{idx} ASC')
        env.assertEqual(opt_desc, [len(DOCS)] + DESC_IDS, message=f'{idx} DESC')

        # No document appears more than once.
        ids = opt_asc[1:]
        env.assertEqual(sorted(ids), sorted(DOCS.keys()), message=f'{idx} distinct')


@skip(no_json=True, cluster=True)
def testMultivalueOptimizerMatchesNonOptimized(env):
    """The optimized (WITHOUTCOUNT) and non-optimized SORTBY paths return the
    same ids in the same order for a multivalue numeric field."""
    _load(env)
    for idx in ('idx', 'idx_s'):
        for direction in ('ASC', 'DESC'):
            plain = _search(env, idx, direction, optimized=False)
            opt = _search(env, idx, direction, optimized=True)
            # plain carries the real count; compare id lists only.
            env.assertEqual(opt[1:], plain[1:],
                            message=f'{idx} {direction} optimized vs plain')


@skip(no_json=True, cluster=True)
def testMultivalueTopKSelectsByBestValue(env):
    """The top-k optimizer picks the docs that make LIMIT by each doc's best
    value, min for ASC and max for DESC, where the plain path picks by the first
    array element. Returned rows are ordered by the first element either way.

    A wildcard query reaches the top-k iterator; a numeric range query takes the
    trimmed-union path instead."""
    conn = getConnectionByEnv(env)
    # In each pair the doc that wins on its best value loses on its first element.
    cases = {
        'DESC': {'best': [1, 30], 'first': [28, 3]},
        'ASC': {'best': [30, 1], 'first': [3, 28]},
    }
    for direction, docs in cases.items():
        idx = f'idx_{direction}'
        env.expect('FT.CREATE', idx, 'ON', 'JSON', 'PREFIX', 1, f'{direction}:',
                   'SCHEMA', '$.n[*]', 'AS', 'n', 'NUMERIC').ok()
        for key, arr in docs.items():
            conn.execute_command('JSON.SET', f'{direction}:{key}', '$',
                                 json.dumps({'n': arr}))
        waitForIndex(env, idx)

        query = ['FT.SEARCH', idx, '*', 'SORTBY', 'n', direction,
                 'LIMIT', 0, 1, 'NOCONTENT']
        env.assertEqual(env.cmd(*query, 'WITHOUTCOUNT')[1:], [f'{direction}:best'],
                        message=f'{direction} optimized')
        env.assertEqual(env.cmd(*query)[1:], [f'{direction}:first'],
                        message=f'{direction} plain')


# Fillers 1..30 split the range tree into several leaves, so the multivalue docs'
# values straddle leaves. As in DOCS, `dB`'s first element is neither its min nor
# its max.
SPLIT_FILLERS = {f'f{i:02d}': [i] for i in range(1, 31)}
SPLIT_MULTI = {'dA': [1, 30], 'dB': [28, 3], 'dC': [1, 3]}


@skip(no_json=True)
def testMultivalueDedupAcrossSplitLeaves(env):
    """A multivalue doc whose values sit in different range-tree leaves is still
    returned once, ranked by its first array element, by both SORTBY paths."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.n[*]', 'AS', 'n', 'NUMERIC', 'SORTABLE').ok()
    for key, arr in {**SPLIT_FILLERS, **SPLIT_MULTI}.items():
        conn.execute_command('JSON.SET', key, '$', json.dumps({'n': arr}))
    waitForIndex(env, 'idx')

    def multi(ids):
        return [i for i in ids if i in SPLIT_MULTI]

    # `dC` has no value in [10 30].
    for query, present in (('@n:[-inf +inf]', ['dA', 'dB', 'dC']), ('@n:[10 30]', ['dA', 'dB'])):
        for direction in ('ASC', 'DESC'):
            plain = _search(env, 'idx', direction, False, query, 100)[1:]
            opt = _search(env, 'idx', direction, True, query, 100)[1:]
            msg = f'{query} {direction}'
            for ids in (plain, opt):
                env.assertEqual(len(ids), len(set(ids)), message=f'duplicate: {msg}')
                env.assertEqual(sorted(multi(ids)), present, message=msg)
            env.assertEqual(sorted(opt), sorted(plain), message=f'id set: {msg}')
            env.assertEqual(multi(opt), multi(plain), message=f'order: {msg}')

    asc = _search(env, 'idx', 'ASC', True, limit=100)[1:]
    desc = _search(env, 'idx', 'DESC', True, limit=100)[1:]
    env.assertEqual([i for i in asc if i in ('dA', 'dB')], ['dA', 'dB'])
    env.assertEqual([i for i in desc if i in ('dA', 'dB')], ['dB', 'dA'])


@skip(no_json=True)
def testMultivalueCrossWindowDedup(env):
    """A multivalue doc matched in two windows of the filtered expand-and-retry
    path takes a single top-k slot.

    The tag clause makes the query an intersection, routing it to the filtered
    path, and the numeric bound excludes 1 and 150 so the tree root is not fully
    contained and the window subdivides. Two matchers sit at the low end and the
    rest at the top, so the first window drains short of k and the source
    expands; `dX`'s values (3 and 140) land in different windows.
    """
    k = 3
    matchers = {'mlo': [2], 'dX': [3, 140], **{f'mhi{v}': [v] for v in range(141, 149)}}
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'xw', 'ON', 'JSON', 'SCHEMA',
               '$.n[*]', 'AS', 'n', 'NUMERIC', 'SORTABLE',
               '$.t', 'AS', 't', 'TAG').ok()
    matcher_values = {v for arr in matchers.values() for v in arr}
    # Fillers take every other value in 1..150, so the tree splits into several leaves.
    for v in range(1, 151):
        if v not in matcher_values:
            conn.execute_command('JSON.SET', f'x{v:03d}', '$',
                                 json.dumps({'n': [v], 't': 'x'}))
    for key, arr in matchers.items():
        conn.execute_command('JSON.SET', key, '$', json.dumps({'n': arr, 't': 'm'}))
    waitForIndex(env, 'xw')

    for extra in ((), ('WITHOUTCOUNT',)):
        ids = env.cmd('FT.SEARCH', 'xw', '@n:[2 149] @t:{m}', 'SORTBY', 'n', 'ASC',
                      'LIMIT', 0, k, 'NOCONTENT', *extra)[1:]
        env.assertEqual(len(ids), len(set(ids)), message=f'duplicate: {extra}')
        env.assertEqual(sorted(ids), sorted(['mlo', 'dX', 'mhi141']), message=f'{extra}')


@skip(cluster=True, no_json=True)
def testFilteredRetryReachesMatchPastMultivalueInflatedRanges(env):
    """The retry window is sized from document entries, not unique documents.

    A multivalue field counts a doc once per value range, so capping the retry
    at the unique doc count would stop short of a selective filter's only match
    in a low range past the inflated high ranges.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.vals[*]', 'AS', 'v', 'NUMERIC',
               '$.tag', 'AS', 'tag', 'TAG').ok()

    conn.execute_command('JSON.SET', 'doc:match', '$',
                         json.dumps({'vals': [0.5], 'tag': 'want'}))
    # Each filler holds 100 high values interleaved across the high span, so
    # every high leaf holds all four fillers.
    for d in range(1, 5):
        vals = [1000 + 100 * j + d for j in range(100)]
        conn.execute_command('JSON.SET', f'doc:f{d}', '$',
                             json.dumps({'vals': vals, 'tag': 'other'}))

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{want}',
                  'SORTBY', 'v', 'DESC', 'LIMIT', '0', '1',
                  'NOCONTENT', 'DIALECT', '4')
    env.assertEqual(res, [1, 'doc:match'])


@skip(cluster=True)
def testHashNonNumericStringInNumericFieldMatchesPlain(env):
    """A hash document holding a non-numeric string in a NUMERIC field produces the same rows and
    order under WITHOUTCOUNT as under plain WITHCOUNT in both ASC and DESC, for both SORTABLE and
    non-SORTABLE schemas."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'h_ns', 'ON', 'HASH', 'SCHEMA',
               'n', 'NUMERIC', 't', 'TAG').ok()
    env.expect('FT.CREATE', 'h_s', 'ON', 'HASH', 'SCHEMA',
               'n', 'NUMERIC', 'SORTABLE', 't', 'TAG').ok()

    conn.execute_command('HSET', 'h1', 'n', '10', 't', 'a')
    conn.execute_command('HSET', 'h2', 'n', 'not_a_number', 't', 'a')
    conn.execute_command('HSET', 'h3', 'n', '20', 't', 'a')
    conn.execute_command('HSET', 'h4', 't', 'a')
    conn.execute_command('HSET', 'h5', 'n', '5', 't', 'a')

    for idx in ('h_ns', 'h_s'):
        for direction in ('ASC', 'DESC'):
            for q in ('*', '@t:{a}'):
                for lim in (2, 10):
                    base = ['ft.search', idx, q, 'SORTBY', 'n', direction,
                            'LIMIT', 0, lim, 'NOCONTENT']
                    env.assertEqual(env.cmd(*base, 'WITHOUTCOUNT')[1:],
                                    env.cmd(*base, 'WITHCOUNT')[1:],
                                    message=f'{idx} {direction} {q} lim={lim}')


@skip(no_json=True)
def testMultivalueJsonMultiKeySortMatchesPlain(env):
    """Multi-key SORTBY on JSON fields that may hold arrays (both SORTABLE and non-SORTABLE
    `$.n[*]`, and `$.n` holding an array) matches plain WITHCOUNT in both ASC and DESC, including
    docs whose first element is neither their minimum nor maximum."""
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'rj_s', 'ON', 'JSON', 'PREFIX', '1', 'rj:',
        'SCHEMA', '$.n[*]', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    env.expect(
        'FT.CREATE', 'rj_ns', 'ON', 'JSON', 'PREFIX', '1', 'rj:',
        'SCHEMA', '$.n[*]', 'AS', 'n', 'NUMERIC',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    env.expect(
        'FT.CREATE', 'rj_single', 'ON', 'JSON', 'PREFIX', '1', 'rj:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()

    conn.execute_command('JSON.SET', 'rj:best', '$', '{"n":[30,1],"m":0}')
    conn.execute_command('JSON.SET', 'rj:first', '$', '{"n":[3,28],"m":0}')
    conn.execute_command('JSON.SET', 'rj:mid', '$', '{"n":[2000,1,3999],"m":0}')

    for idx in ('rj_s', 'rj_ns', 'rj_single'):
        for direction in ('ASC', 'DESC'):
            for lim in (1, 2, 3):
                plain = env.cmd(
                    'FT.AGGREGATE', idx, '*', 'WITHCOUNT', 'DIALECT', '3',
                    'LOAD', '1', '@__key',
                    'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', str(lim),
                )
                opt = env.cmd(
                    'FT.AGGREGATE', idx, '*', 'WITHOUTCOUNT', 'DIALECT', '3',
                    'LOAD', '1', '@__key',
                    'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', str(lim),
                )
                env.assertEqual(opt[1:], plain[1:], message=f'{idx} {direction} MAX {lim}')


@skip(no_json=True, cluster=True)
def testScalarJsonMultiKeySortUsesOptimizerUntilMultivalued(env):
    """A JSON index whose primary numeric field has only scalar values uses OPTIMIZER for
    multi-key SORTBY, and falls back cleanly once a multi-value doc is indexed."""
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'rj_scalar', 'ON', 'JSON', 'PREFIX', '1', 'sc:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    for i in range(20):
        conn.execute_command('JSON.SET', f'sc:{i}', '$', f'{{"n":{i // 2},"m":{i % 2}}}')

    prof_before = env.cmd(
        'FT.PROFILE', 'rj_scalar', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '5',
    )
    env.assertIn('OPTIMIZER', str(prof_before[1]), message=prof_before)

    # Once any doc holds an array for `n`, multi-key SORTBY disables the optimizer and matches plain.
    conn.execute_command('JSON.SET', 'sc:arr', '$', '{"n":[30,0],"m":0}')
    prof_after = env.cmd(
        'FT.PROFILE', 'rj_scalar', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '5',
    )
    env.assertNotIn('OPTIMIZER', str(prof_after[1]), message=prof_after)
    for direction in ('ASC', 'DESC'):
        plain = env.cmd(
            'FT.AGGREGATE', 'rj_scalar', '*', 'WITHCOUNT', 'DIALECT', '3',
            'LOAD', '1', '@__key', 'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '5',
        )
        opt = env.cmd(
            'FT.AGGREGATE', 'rj_scalar', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'LOAD', '1', '@__key', 'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '5',
        )
        env.assertEqual(opt[1:], plain[1:], message=f'after array {direction}')

    # Computed (non-schema) and non-numeric SORTBY fields on JSON must fall back cleanly.
    plain_apply = env.cmd(
        'FT.AGGREGATE', 'rj_scalar', '*', 'WITHCOUNT', 'DIALECT', '3',
        'APPLY', '1', 'AS', 'x', 'SORTBY', '2', '@x', 'ASC', 'MAX', '3',
    )
    opt_apply = env.cmd(
        'FT.AGGREGATE', 'rj_scalar', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
        'APPLY', '1', 'AS', 'x', 'SORTBY', '2', '@x', 'ASC', 'MAX', '3',
    )
    env.assertEqual(opt_apply[1:], plain_apply[1:])


@skip(no_json=True, cluster=True)
def testNullLeadingJsonArrayFallsBackInMultiKeySort(env):
    """JSON arrays with a leading null (`[null, 10]` or `[null]`) emit at most one numeric posting
    because nulls are skipped in the numeric tree, while the sorting vector compares the array's
    first element (null). Multi-key SORTBY must disable the optimizer on such indexes so
    WITHOUTCOUNT matches WITHCOUNT, whereas scalar JSON with scalar `null` stays optimized."""
    conn = getConnectionByEnv(env)

    # Leading null + one number under both direct (`$.n`) and wildcard (`$.n[*]`) paths.
    # For `$.n[*]`, a 1-element array `[5]` yields a scalar Number while `[null, 10]` yields a Trio
    # (comparing Trio vs scalar raises "Error converting string" in the plain sorter), so test both
    # comparable Trio-vs-Trio arrays and mixed Trio-vs-scalar parity.
    for idx, path, prefix, doc_b in (
        ('rj_nl_direct', '$.n', 'nld:', '{"n":[5],"m":0}'),
        ('rj_nl_wild', '$.n[*]', 'nlw:', '{"n":[5,20],"m":0}'),
    ):
        env.expect(
            'FT.CREATE', idx, 'ON', 'JSON', 'PREFIX', '1', prefix,
            'SCHEMA', path, 'AS', 'n', 'NUMERIC', 'SORTABLE',
            '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
        ).ok()
        conn.execute_command('JSON.SET', f'{prefix}a', '$', '{"n":[null,10],"m":0}')
        conn.execute_command('JSON.SET', f'{prefix}b', '$', doc_b)

        for dialect in ('3', '4'):
            for direction in ('ASC', 'DESC'):
                for q in ('*', '@n:[(8 +inf] | (@n:[8 8] @m:[0 0])'):
                    plain = env.cmd(
                        'FT.AGGREGATE', idx, q, 'WITHCOUNT', 'DIALECT', dialect,
                        'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '1',
                        'LOAD', '1', '@__key',
                    )
                    opt = env.cmd(
                        'FT.AGGREGATE', idx, q, 'WITHOUTCOUNT', 'DIALECT', dialect,
                        'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '1',
                        'LOAD', '1', '@__key',
                    )
                    env.assertEqual(opt[1:], plain[1:], message=f'{idx} D{dialect} {direction} {q}')
        prof = env.cmd(
            'FT.PROFILE', idx, 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '1',
        )
        env.assertNotIn('OPTIMIZER', str(prof[1]), message=f'{idx}: {prof}')

    # Wildcard path where `[null, 10]` (only 1 numeric posting!) coexists with scalar `[5]`:
    # the guard disables the optimizer so WITHOUTCOUNT raises the same type-comparison error as
    # plain WITHCOUNT instead of silently picking `b`.
    env.expect(
        'FT.CREATE', 'rj_nl_wild_mix', 'ON', 'JSON', 'PREFIX', '1', 'nlwm:',
        'SCHEMA', '$.n[*]', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'nlwm:a', '$', '{"n":[null,10],"m":0}')
    conn.execute_command('JSON.SET', 'nlwm:b', '$', '{"n":[5],"m":0}')
    for mode in ('WITHCOUNT', 'WITHOUTCOUNT'):
        env.expect(
            'FT.AGGREGATE', 'rj_nl_wild_mix', '*', mode, 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '1', 'LOAD', '1', '@__key',
        ).raiseError()

    # Null-only array (`[null]`) emits zero numeric postings while storing Trio(null) in the SV.
    env.expect(
        'FT.CREATE', 'rj_null_only', 'ON', 'JSON', 'PREFIX', '1', 'nlo:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'nlo:a', '$', '{"n":[null],"m":0}')
    conn.execute_command('JSON.SET', 'nlo:b', '$', '{"n":[5],"m":0}')
    for direction in ('ASC', 'DESC'):
        plain = env.cmd(
            'FT.AGGREGATE', 'rj_null_only', '*', 'WITHCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '1',
            'LOAD', '1', '@__key',
        )
        opt = env.cmd(
            'FT.AGGREGATE', 'rj_null_only', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '1',
            'LOAD', '1', '@__key',
        )
        env.assertEqual(opt[1:], plain[1:], message=f'null_only {direction}')

    # Scalar JSON containing scalar `null` still uses the optimizer and matches plain WITHCOUNT.
    env.expect(
        'FT.CREATE', 'rj_scalar_null', 'ON', 'JSON', 'PREFIX', '1', 'scn:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'scn:a', '$', '{"n":null,"m":0}')
    conn.execute_command('JSON.SET', 'scn:b', '$', '{"n":5,"m":0}')
    conn.execute_command('JSON.SET', 'scn:c', '$', '{"n":10,"m":0}')
    prof_scalar = env.cmd(
        'FT.PROFILE', 'rj_scalar_null', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '1',
    )
    env.assertIn('OPTIMIZER', str(prof_scalar[1]), message=prof_scalar)
    for direction in ('ASC', 'DESC'):
        plain = env.cmd(
            'FT.AGGREGATE', 'rj_scalar_null', '*', 'WITHCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '3',
            'LOAD', '1', '@__key',
        )
        opt = env.cmd(
            'FT.AGGREGATE', 'rj_scalar_null', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', direction, '@m', 'ASC', 'MAX', '3',
            'LOAD', '1', '@__key',
        )
        env.assertEqual(opt[1:], plain[1:], message=f'scalar_null {direction}')


@skip(no_json=True, cluster=True)
def testNonScalarJsonMutationBeforeSpecLock():
    """A JSON field turning non-scalar between request parsing and the worker's spec read lock
    must disable multi-key numeric pruning so WITHOUTCOUNT still matches WITHCOUNT."""
    env = Env(moduleArgs='WORKERS 1 TIMEOUT 0')
    try:
        skipIfNoEnableAssert(env)
        env.expect(
            'FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', '1', 'bsl:',
            'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
            '$.m', 'AS', 'm', 'NUMERIC', 'SORTABLE',
        ).ok()
        env.cmd('JSON.SET', 'bsl:a', '$', '{"n":10,"m":0}')
        env.cmd('JSON.SET', 'bsl:b', '$', '{"n":5,"m":0}')

        point = 'BeforeSpecLock'
        env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', point).ok()
        results = []
        conn = env.getConnection()

        def run_query():
            try:
                results.append(conn.execute_command(
                    'FT.AGGREGATE', 'idx', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
                    'LOAD', '1', '@__key', 'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '1',
                ))
            except Exception as exc:
                results.append(exc)

        thread = threading.Thread(target=run_query, daemon=True)
        thread.start()
        try:
            wait_for_condition(
                lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', point) == 1, {}),
                'query did not reach BeforeSpecLock',
            )
            # Mutate the scalar numeric values into arrays before the worker locks the spec.
            env.cmd('JSON.SET', 'bsl:a', '$', '{"n":[null,10],"m":0}')
            env.cmd('JSON.SET', 'bsl:b', '$', '{"n":[5],"m":0}')
        finally:
            env.cmd(debug_cmd(), 'SYNC_POINT', 'SIGNAL', point)
            thread.join(timeout=10)
            env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')

        env.assertFalse(thread.is_alive(), message='query thread did not finish')
        env.assertEqual(len(results), 1)
        env.assertFalse(isinstance(results[0], Exception), message=repr(results[0]))

        plain = env.cmd(
            'FT.AGGREGATE', 'idx', '*', 'WITHCOUNT', 'DIALECT', '3',
            'LOAD', '1', '@__key', 'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '1',
        )
        env.assertEqual(results[0][1:], plain[1:], message='BeforeSpecLock mutation parity')
    finally:
        env.stop()


@skip(no_json=True, cluster=True)
def testSecondaryNonScalarJsonErrorPreserved(env):
    """Non-scalar JSON secondary numeric sort keys (wildcard `$.s[*]`, NOINDEX `$.s[*]`, and direct
    `$.s` mixing array and scalar values) must fall back to the ordinary sorter so WITHOUTCOUNT
    preserves the same 'Error converting string' failure as WITHCOUNT, while scalar JSON secondary
    keys stay optimized."""
    conn = getConnectionByEnv(env)

    # Indexed wildcard NUMERIC secondary key mixing [null, 10] (Trio) and [5] (scalar Number).
    env.expect(
        'FT.CREATE', 'idx_sec_num', 'ON', 'JSON', 'PREFIX', '1', 'sn:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.s[*]', 'AS', 's', 'NUMERIC', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'sn:a', '$', '{"n":0,"s":[null,10]}')
    conn.execute_command('JSON.SET', 'sn:b', '$', '{"n":0,"s":[5]}')
    for mode in ('WITHCOUNT', 'WITHOUTCOUNT'):
        env.expect(
            'FT.AGGREGATE', 'idx_sec_num', '*', mode, 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', '@s', 'ASC', 'MAX', '1',
        ).error().contains('Error converting string')

    # NOINDEX wildcard NUMERIC secondary key with the same mixed values.
    env.expect(
        'FT.CREATE', 'idx_sec_ni', 'ON', 'JSON', 'PREFIX', '1', 'sni:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.s[*]', 'AS', 's', 'NUMERIC', 'SORTABLE', 'NOINDEX',
    ).ok()
    conn.execute_command('JSON.SET', 'sni:a', '$', '{"n":0,"s":[null,10]}')
    conn.execute_command('JSON.SET', 'sni:b', '$', '{"n":0,"s":[5]}')
    for mode in ('WITHCOUNT', 'WITHOUTCOUNT'):
        env.expect(
            'FT.AGGREGATE', 'idx_sec_ni', '*', mode, 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', '@s', 'ASC', 'MAX', '1',
        ).error().contains('Error converting string')

    # Direct-path NUMERIC secondary key mixing array [null, 10] and scalar 5.
    env.expect(
        'FT.CREATE', 'idx_sec_dir', 'ON', 'JSON', 'PREFIX', '1', 'sd:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.s', 'AS', 's', 'NUMERIC', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'sd:a', '$', '{"n":0,"s":[null,10]}')
    conn.execute_command('JSON.SET', 'sd:b', '$', '{"n":0,"s":5}')
    for mode in ('WITHCOUNT', 'WITHOUTCOUNT'):
        env.expect(
            'FT.AGGREGATE', 'idx_sec_dir', '*', mode, 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', '@s', 'ASC', 'MAX', '1',
        ).error().contains('Error converting string')

    # Control: scalar JSON secondary NUMERIC and TAG keys stay optimized and match plain.
    env.expect(
        'FT.CREATE', 'idx_sec_ok', 'ON', 'JSON', 'PREFIX', '1', 'sok:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.s', 'AS', 's', 'NUMERIC', 'SORTABLE',
        '$.t', 'AS', 't', 'TAG', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'sok:a', '$', '{"n":0,"s":10,"t":"b"}')
    conn.execute_command('JSON.SET', 'sok:b', '$', '{"n":0,"s":5,"t":"a"}')
    for key in ('@s', '@t'):
        prof = env.cmd(
            'FT.PROFILE', 'idx_sec_ok', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'SORTBY', '4', '@n', 'ASC', key, 'ASC', 'MAX', '1',
        )
        env.assertIn('OPTIMIZER', str(prof[1]), message=f'{key}: {prof}')
        plain = env.cmd(
            'FT.AGGREGATE', 'idx_sec_ok', '*', 'WITHCOUNT', 'DIALECT', '3',
            'LOAD', '1', '@__key', 'SORTBY', '4', '@n', 'ASC', key, 'ASC', 'MAX', '1',
        )
        opt = env.cmd(
            'FT.AGGREGATE', 'idx_sec_ok', '*', 'WITHOUTCOUNT', 'DIALECT', '3',
            'LOAD', '1', '@__key', 'SORTBY', '4', '@n', 'ASC', key, 'ASC', 'MAX', '1',
        )
        env.assertEqual(opt[1:], plain[1:], message=f'scalar control {key}')


@skip(no_json=True, cluster=True)
def testScalarJsonLiftedKeysetUnionAndReload(env):
    """Scalar JSON indexes lift keyset unions (no UNION child in FT.PROFILE) both before and
    after DEBUG RELOAD, and fall back safely once an array-valued doc is indexed (persisted
    across DEBUG RELOAD)."""
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'idx_jku', 'ON', 'JSON', 'PREFIX', '1', 'jku:',
        'SCHEMA', '$.a', 'AS', 'a', 'NUMERIC', 'SORTABLE',
        '$.b', 'AS', 'b', 'NUMERIC', 'SORTABLE',
        '$.t', 'AS', 't', 'TAG',
    ).ok()
    for i in range(60):
        conn.execute_command(
            'JSON.SET', f'jku:{i:03d}', '$',
            json.dumps({'a': i // 4, 'b': i % 4, 't': 'x' if i % 2 == 0 else 'y'}),
        )

    queries = [
        ('@a:[(5 +inf] | (@a:[5 5] @b:[(1 +inf])', 'ASC', 'ASC',
         ['jku:022', 'jku:023', 'jku:024', 'jku:025', 'jku:026']),
        ('@t:{x} (@a:[(5 +inf] | (@a:[5 5] @b:[(1 +inf]))', 'ASC', 'ASC',
         ['jku:022', 'jku:024', 'jku:026', 'jku:028', 'jku:030']),
        ('@a:[-inf (10] | (@a:[10 10] @b:[-inf (2])', 'DESC', 'DESC',
         ['jku:041', 'jku:040', 'jku:039', 'jku:038', 'jku:037']),
    ]

    for stage in ('before_reload', 'after_reload'):
        for q, a_dir, b_dir, expected in queries:
            for dialect in ('2', '4'):
                plain = env.cmd(
                    'FT.AGGREGATE', 'idx_jku', q, 'WITHCOUNT', 'DIALECT', dialect,
                    'SORTBY', '4', '@a', a_dir, '@b', b_dir, 'MAX', '5', 'LOAD', '1', '@__key',
                )
                opt = env.cmd(
                    'FT.AGGREGATE', 'idx_jku', q, 'WITHOUTCOUNT', 'DIALECT', dialect,
                    'SORTBY', '4', '@a', a_dir, '@b', b_dir, 'MAX', '5', 'LOAD', '1', '@__key',
                )
                opt_keys = [row[row.index('__key') + 1] for row in opt[1:]]
                plain_keys = [row[row.index('__key') + 1] for row in plain[1:]]
                env.assertEqual(opt_keys, expected, message=f'{stage} D{dialect} {q}')
                env.assertEqual(opt_keys, plain_keys, message=f'{stage} D{dialect} parity {q}')
        prof = env.cmd(
            'FT.PROFILE', 'idx_jku', 'AGGREGATE', 'QUERY', queries[0][0], 'WITHOUTCOUNT',
            'DIALECT', '4', 'SORTBY', '4', '@a', 'ASC', '@b', 'ASC', 'MAX', '5',
        )
        opt_dict = to_dict(to_dict(prof[1][1][0])['Iterators profile'])
        env.assertEqual(opt_dict['Type'], 'OPTIMIZER', message=f'{stage}: {opt_dict}')
        env.assertNotIn('Child iterator', opt_dict, message=f'{stage}: {opt_dict}')
        if stage == 'before_reload':
            env.dumpAndReload()

    # Once any doc stores an array for `a`, lifting/multi-key optimization disables cleanly and
    # matches plain WITHCOUNT both before and after reload.
    conn.execute_command('JSON.SET', 'jku:arr', '$', '{"a":[20,1],"b":0,"t":"x"}')
    for stage in ('arr_before_reload', 'arr_after_reload'):
        prof = env.cmd(
            'FT.PROFILE', 'idx_jku', 'AGGREGATE', 'QUERY', queries[0][0], 'WITHOUTCOUNT',
            'DIALECT', '4', 'SORTBY', '4', '@a', 'ASC', '@b', 'ASC', 'MAX', '5',
        )
        env.assertNotIn('OPTIMIZER', str(prof[1]), message=f'{stage}: {prof}')
        for q, a_dir, b_dir, _ in queries:
            plain = env.cmd(
                'FT.AGGREGATE', 'idx_jku', q, 'WITHCOUNT', 'DIALECT', '4',
                'SORTBY', '4', '@a', a_dir, '@b', b_dir, 'MAX', '5', 'LOAD', '1', '@__key',
            )
            opt = env.cmd(
                'FT.AGGREGATE', 'idx_jku', q, 'WITHOUTCOUNT', 'DIALECT', '4',
                'SORTBY', '4', '@a', a_dir, '@b', b_dir, 'MAX', '5', 'LOAD', '1', '@__key',
            )
            env.assertEqual(opt[1:], plain[1:], message=f'{stage} {q}')
        if stage == 'arr_before_reload':
            env.dumpAndReload()
