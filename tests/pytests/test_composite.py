# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for COMPOSITE fields: schema, indexing, persistence. Queries come with the read side."""

import functools
import json

from common import *

GATE_ERROR = 'COMPOSITE is unavailable when `ENABLE_UNSTABLE_FEATURES` is off'

# `$.obs[*] AS obs COMPOSITE 3`: the key is (metric, period, value), in this order.
OBS = ['$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
       '$.metric', 'AS', 'metric', 'TAG',
       '$.period', 'AS', 'period', 'TAG',
       '$.value', 'AS', 'value', 'NUMERIC']

# A keyed object: the member name is the label, the member value is the number.
KEYED = ['$.m', 'AS', 'm', 'COMPOSITE', 2,
         'KEY', 'AS', 'label', 'TAG',
         '$', 'AS', 'value', 'NUMERIC']


def create(env, *composite):
    return env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
                      *(composite or OBS))


def put(conn, key, obs):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'obs': obs}))


def put_keyed(conn, key, members):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'m': members}))


def composite_attribute(env):
    attribute = [to_dict(a) for a in index_info(env)['attributes']
                 if to_dict(a)['type'] == 'COMPOSITE']
    return attribute[0]


def attributes_of(attribute):
    return [to_dict(a) for a in attribute['composite_attributes']]


def errors(env):
    return to_dict(index_info(env)['Index Errors'])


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


# The obfuscated name of an index named `idx`, as `_FT.DEBUG INFO` takes it.
OBFUSCATED_IDX = 'Index@4e7f626df794f6491574a236f22c100c34ed804f'


@skip(no_json=True, cluster=True)
def testRequiresUnstableFeatures(env):
    restore = set_unstable_features(env, False)
    try:
        create(env).error().contains(GATE_ERROR)
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT').ok()
        env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *OBS).error().contains(GATE_ERROR)
    finally:
        restore()


@skip(cluster=True)
def testAFieldNamedCompositeKeepsItsMeaningWithTheFlagOff(env):
    # `NOSTEM` stays an option of `title`, and `composite` is a TEXT field, as before.
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'NOSTEM',
                   'composite', 'TEXT').ok()
        # A NOSTEM attribute ends in a bare flag, so read the name by position, not with to_dict.
        names = [a[a.index('attribute') + 1] for a in index_info(env)['attributes']]
        env.assertEqual(names, ['title', 'composite'])
    finally:
        restore()


@skip(no_json=True, cluster=True)
@unstable_features
def testCompositeEndsTheOptionsOfThePreviousFieldWithTheFlagOn(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT', 'NOSTEM',
               '$.obs[*]', 'COMPOSITE', 2, '$.c', 'AS', 'c', 'TAG', '$.p', 'AS', 'p',
               'NUMERIC').ok()
    types = [a[a.index('type') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(types, ['TEXT', 'COMPOSITE'])


@skip(no_json=True, cluster=True)
@unstable_features
def testInfoShowsTheAttributesInDeclarationOrder(env):
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
           '$.metric', 'AS', 'metric', 'TAG', 'CASESENSITIVE',
           '$.period', 'AS', 'period', 'TAG',
           '$.value', 'AS', 'value', 'NUMERIC').ok()

    field = composite_attribute(env)
    env.assertEqual(field['identifier'], '$.obs[*]')
    env.assertEqual(field['attribute'], 'obs')
    metric, period, value = attributes_of(field)
    env.assertEqual((value['attribute'], value['identifier'], value['type']),
                    ('value', '$.value', 'NUMERIC'))
    env.assertEqual((metric['attribute'], metric['type'], metric['case_sensitive']),
                    ('metric', 'TAG', 'true'))
    env.assertEqual(('case_sensitive' in period, period['distinct_values']), (False, 0))
    env.assertEqual((field['records'], field['distinct_prefixes']), (0, 0))
    env.assertGreater(int(field['memory']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testInvalidDefinitionsAreRejected(env):

    def attr(path, name, *rest):
        return [path, 'AS', name, *rest]

    def composite(n, *attributes, path='$.obs[*]'):
        return [path, 'AS', 'obs', 'COMPOSITE', n, *attributes]

    tag = attr('$.t', 't', 'TAG')
    num = attr('$.n', 'n', 'NUMERIC')
    shape = 'expected between 1 and 3 TAG attributes, then one NUMERIC'
    cases = [
        ('no attribute', composite(0), 'expected the number of attributes'),
        ('a count that is not a number', composite('x', *tag, *num),
         'expected the number of attributes'),
        ('too many attributes', composite(5, *[a for i in range(4)
                                                for a in attr(f'$.t{i}', f't{i}', 'TAG')], *num),
         'expected the number of attributes'),
        ('fewer attributes than declared', composite(3, *tag, *num), 'expected `<path> AS <name>'),
        ('a single attribute', composite(1, *num), 'expected the number of attributes'),
        ('TAGs only', composite(2, *tag, *attr('$.u', 'u', 'TAG')),
         'the last attribute must be NUMERIC'),
        ('NUMERIC first', composite(2, *num, *tag), 'only the last attribute can be NUMERIC'),
        ('two NUMERICs', composite(3, *tag, *num, *attr('$.m', 'm', 'NUMERIC')),
         'only the last attribute can be NUMERIC'),
        ('a duplicate name', composite(3, *tag, *attr('$.u', 't', 'TAG'), *num),
         'duplicate attribute'),
        ('a type other than TAG or NUMERIC', composite(3, *tag, *attr('$.u', 'u', 'TEXT'), *num),
         'must be TAG or NUMERIC'),
        ('a GEO attribute', composite(3, *tag, *attr('$.u', 'u', 'GEO'), *num),
         'must be TAG or NUMERIC'),
        ('a path that does not start with $', composite(2, *attr('u', 'u', 'TAG'), *num),
         'starting with `$`'),
        ('a path that is not JSONPath', composite(2, *attr('$.[', 'u', 'TAG'), *num),
         'not a valid JSONPath'),
        ('CASESENSITIVE on a NUMERIC', composite(2, *tag, *attr('$.u', 'u', 'NUMERIC',
                                                                 'CASESENSITIVE')),
         'CASESENSITIVE applies to TAG'),
        ('SORTABLE on an attribute', composite(2, *tag, *attr('$.u', 'u', 'NUMERIC', 'SORTABLE')),
         'not supported on attribute'),
        ('SEPARATOR on an attribute', composite(2, *attr('$.u', 'u', 'TAG', 'SEPARATOR', ';'),
                                                *num),
         'not supported on attribute'),
        ('SORTABLE after the last attribute', composite(2, *tag, *num) + ['SORTABLE'],
         'not supported on attribute'),
        ('KEY as a NUMERIC', composite(2, *tag, *attr('KEY', 'k', 'NUMERIC')),
         'must be TAG'),
        ('KEY that is not first', composite(3, *tag, *attr('KEY', 'k', 'TAG'), *num),
         'must be the first attribute'),
        ('two KEY attributes', composite(3, *attr('KEY', 'k', 'TAG'), *attr('KEY', 'j', 'TAG'),
                                         *num),
         'must be the first attribute'),
    ]
    for name, schema, message in cases:
        create(env, *schema).error().contains(message)
        env.assertEqual(env.cmd('FT._LIST'), [], message=name)

    # A COMPOSITE field needs a JSON index.
    env.expect('FT.CREATE', 'hidx', 'ON', 'HASH', 'SCHEMA', 'obs', 'COMPOSITE', 2,
               '$.t', 'AS', 't', 'TAG', '$.n', 'AS', 'n', 'NUMERIC').error().contains('only on JSON')

    # The shapes that are allowed: one to three TAGs, then a NUMERIC; KEY first.
    for tags in (1, 2, 3):
        create(env, *composite(tags + 1, *[a for i in range(tags)
                                            for a in attr(f'$.t{i}', f't{i}', 'TAG')], *num)).ok()
        env.expect('FT.DROPINDEX', 'idx').ok()
    create(env, *composite(3, *attr('KEY', 'k', 'TAG'), *tag, *num)).ok()


@skip(no_json=True, cluster=True)
@unstable_features
def testRecordsAreIndexedByPath(env):
    conn = getConnectionByEnv(env)
    create(env).ok()

    put(conn, 'doc:1', [{'metric': 'headcount', 'period': '2026-06', 'value': 340},
                        {'metric': 'headcount', 'period': '2026-09', 'value': 410},
                        {'metric': 'revenue', 'period': 'fy2025', 'value': 3.1e9}])
    put(conn, 'doc:2', [{'metric': 'headcount', 'period': '2026-06', 'value': 1200}])
    info = index_info(env)
    field = composite_attribute(env)
    env.assertEqual(int(field['records']), 4)
    # (headcount, 2026-06), (headcount, 2026-09), (revenue, fy2025).
    env.assertEqual(int(field['distinct_prefixes']), 3)
    metric, period, value = attributes_of(field)
    env.assertEqual((int(metric['distinct_values']), int(period['distinct_values'])), (2, 3))
    env.assertEqual('distinct_values' in value, False)
    env.assertEqual(int(info['num_docs']), 2)
    env.assertEqual(int(info['num_records']), 4)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testAnArrayPathIndexesEveryElement(env):
    conn = getConnectionByEnv(env)
    create(env, '$.obs', 'AS', 'obs', *OBS[3:]).ok()
    put(conn, 'doc:1', [{'metric': 'a', 'period': 'x', 'value': 1},
                        {'metric': 'a', 'period': 'y', 'value': 2}])
    env.assertEqual(int(composite_attribute(env)['records']), 2)


@skip(no_json=True, cluster=True)
@unstable_features
def testAKeyedObjectIndexesEveryMember(env):
    conn = getConnectionByEnv(env)
    create(env, *KEYED).ok()
    put_keyed(conn, 'doc:1', {'Headcount_2026_06': 340, 'revenue_fy2025': 3.1e9, 'x': None,
                              '': 7})
    put_keyed(conn, 'doc:2', {'headcount_2026_06': 1200})

    field = composite_attribute(env)
    label, value = attributes_of(field)
    env.assertEqual((label['identifier'], label['type']), ('KEY', 'TAG'))
    env.assertEqual(value['identifier'], '$')
    # A null member is a missing value and an empty name a missing label; the labels are
    # case-folded like any TAG.
    env.assertEqual(int(field['records']), 3)
    env.assertEqual(int(label['distinct_values']), 2)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testAKeyedObjectMayHoldSubPaths(env):
    conn = getConnectionByEnv(env)
    create(env, '$.m', 'AS', 'm', 'COMPOSITE', 3,
           'KEY', 'AS', 'label', 'TAG',
           '$.period', 'AS', 'period', 'TAG',
           '$.v', 'AS', 'v', 'NUMERIC').ok()
    put_keyed(conn, 'doc:1', {'a': {'period': 'p1', 'v': 1}, 'b': {'period': 'p2', 'v': 2},
                              'c': {'v': 3}, 'd': 5})
    # `c` has no period and `d` is not an object: both lack an attribute, so both are skipped.
    env.assertEqual(int(composite_attribute(env)['records']), 2)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testAKeyedFieldNeedsAnObject(env):
    conn = getConnectionByEnv(env)
    create(env, *KEYED).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({'m': [1, 2]}))
    env.assertContains('must select objects', errors(env)['last indexing error'])
    env.assertEqual(int(composite_attribute(env)['records']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testRecordsMissingAnAttributeAreSkipped(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'metric': 'a', 'period': 'x', 'value': 1},
                        {'metric': 'a', 'period': 'x'},
                        {'metric': 'a', 'period': 'x', 'value': None},
                        {'period': 'x', 'value': 3},
                        {'metric': '', 'period': 'x', 'value': 5},
                        None,
                        {'metric': 'b', 'period': 'y', 'value': 4}])
    env.assertEqual(int(composite_attribute(env)['records']), 2)
    env.assertEqual(int(index_info(env)['num_docs']), 1)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testTagValuesAreCaseFoldedUnlessCaseSensitive(env):
    conn = getConnectionByEnv(env)
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
           '$.metric', 'AS', 'metric', 'TAG', 'CASESENSITIVE',
           '$.period', 'AS', 'period', 'TAG', '$.v', 'AS', 'v', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'metric': 'Rev', 'period': 'FY25', 'v': 1},
                        {'metric': 'rev', 'period': 'fy25', 'v': 1},
                        {'metric': 'REV', 'period': 'Fy25', 'v': 1}])
    field = composite_attribute(env)
    metric, period, _ = attributes_of(field)
    env.assertEqual((int(metric['distinct_values']), int(period['distinct_values'])), (3, 1))
    env.assertEqual(int(field['distinct_prefixes']), 3)


@skip(no_json=True, cluster=True)
@unstable_features
def testBooleanTagValuesAreIndexedAsText(env):
    conn = getConnectionByEnv(env)
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 2,
           '$.flag', 'AS', 'flag', 'TAG', '$.v', 'AS', 'v', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'flag': True, 'v': 1}, {'flag': False, 'v': 2}, {'flag': 'TRUE', 'v': 3}])
    field = composite_attribute(env)
    env.assertEqual(int(attributes_of(field)[0]['distinct_values']), 2)
    env.assertEqual(int(field['records']), 3)


@skip(no_json=True, cluster=True)
@unstable_features
def testIndexingAddsToTheInvertedSize(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    before = float(index_info(env)['inverted_sz_mb'])
    put(conn, 'doc:1', [{'metric': f'm{i}', 'period': 'p', 'value': i} for i in range(2000)])
    env.assertGreater(float(index_info(env)['inverted_sz_mb']), before)


@skip(no_json=True, cluster=True)
@unstable_features
def testInvalidValuesRejectTheWholeDocument(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    good = {'metric': 'a', 'period': 'x', 'value': 1}
    cases = [
        ('a record that is not an object', 'a string', 'must be objects'),
        ('a record that is an array', [1, 2], 'must be objects'),
        ('a NUMERIC that is a string', {'metric': 'a', 'period': 'x', 'value': '5'},
         'must hold a number'),
        ('a NUMERIC that is a boolean', {'metric': 'a', 'period': 'x', 'value': True},
         'must hold a number'),
        ('a TAG that is a number', {'metric': 5, 'period': 'x', 'value': 1},
         'must hold a string or a boolean'),
        ('a TAG that is an object', {'metric': {}, 'period': 'x', 'value': 1},
         'must hold a string or a boolean'),
    ]
    for i, (name, record, message) in enumerate(cases):
        put(conn, f'doc:{i}', [good, record])
        env.assertContains(message, errors(env)['last indexing error'], message=name)
    # None of the documents left a record behind, not even the good one before the bad one.
    env.assertEqual(int(composite_attribute(env)['records']), 0)
    env.assertEqual(int(errors(env)['indexing failures']), len(cases))


@skip(no_json=True, cluster=True)
@unstable_features
def testAnAttributeWithSeveralValuesRejectsTheDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 2,
           '$.tags[*]', 'AS', 'tag', 'TAG', '$.v', 'AS', 'v', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'tags': ['a', 'b'], 'v': 1}])
    env.assertContains('several values', errors(env)['last indexing error'])
    put(conn, 'doc:2', [{'tags': ['a'], 'v': 1}])
    env.assertEqual(int(composite_attribute(env)['records']), 1)


@skip(no_json=True, cluster=True)
@unstable_features
def testARejectedDocumentHasNoneOfItsFieldsIndexed(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *OBS).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'t': 'hello', 'obs': [{'metric': 'a', 'period': 'x', 'value': 'oops'}]}))
    env.assertContains('must hold a number', errors(env)['last indexing error'])
    env.assertEqual(int(index_info(env)['num_docs']), 0)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([0])


@skip(no_json=True, cluster=True)
@unstable_features
def testDeletesAndUpdatesKeepTheRecordsUntilCollected(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'metric': 'a', 'period': 'x', 'value': 1}])
    put(conn, 'doc:2', [{'metric': 'a', 'period': 'x', 'value': 2}])
    conn.execute_command('JSON.DEL', 'doc:1')
    put(conn, 'doc:2', [{'metric': 'b', 'period': 'x', 'value': 3}])
    # The records of the deleted document and of the replaced one stay, as a tombstone: the
    # document table is what hides them. Only a collection removes them.
    env.assertEqual(int(index_info(env)['num_docs']), 1)
    field = composite_attribute(env)
    env.assertEqual(int(field['records']), 3)
    env.assertEqual(int(attributes_of(field)[0]['distinct_values']), 2)


@skip(no_json=True, cluster=True)
@unstable_features
def testReloadKeepsTheDefinitionAndReindexes(env):
    conn = getConnectionByEnv(env)
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 3,
           '$.metric', 'AS', 'metric', 'TAG', 'CASESENSITIVE',
           '$.period', 'AS', 'period', 'TAG',
           '$.value', 'AS', 'value', 'NUMERIC').ok()
    for n in range(10):
        put(conn, f'doc:{n}', [{'metric': f'M{n % 3}', 'period': f'p{n % 4}', 'value': n}])
    before = composite_attribute(env)
    env.assertEqual(int(before['records']), 10)

    for _ in env.reloadingIterator():
        waitForIndex(env)
        after = composite_attribute(env)
        env.assertEqual(after['composite_attributes'], before['composite_attributes'])
        env.assertEqual((after['records'], after['distinct_prefixes']),
                        (before['records'], before['distinct_prefixes']))


@skip(no_json=True, cluster=True)
@unstable_features
def testReloadKeepsAKeyedDefinition(env):
    conn = getConnectionByEnv(env)
    create(env, *KEYED).ok()
    put_keyed(conn, 'doc:1', {'a': 1, 'b': 2})
    for _ in env.reloadingIterator():
        waitForIndex(env)
        field = composite_attribute(env)
        env.assertEqual(attributes_of(field)[0]['identifier'], 'KEY')
        env.assertEqual(int(field['records']), 2)


@skip(no_json=True, cluster=True)
@unstable_features
def testAlterAddsACompositeFieldAndIndexesExistingDocuments(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT').ok()
    put(conn, 'doc:1', [{'metric': 'a', 'period': 'x', 'value': 1}])
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *OBS).ok()
    waitForIndex(env)
    env.assertEqual(int(composite_attribute(env)['records']), 1)


@skip(no_json=True, cluster=True)
@unstable_features
def testAQueryNamingTheFieldIsRefusedWithoutCrashing(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'metric': 'a', 'period': 'x', 'value': 1}])
    env.expect('FT.SEARCH', 'idx', '@obs:{a}', 'DIALECT', 2).error()
    env.expect('FT.SEARCH', 'idx', '@obs:( @metric:{a} )', 'DIALECT', 2).error()
    env.expect('FT.SEARCH', 'idx', '@obs:[0 10]', 'DIALECT', 2).error()
    # The server is still up and the index still answers.
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'doc:1'])


@skip(no_json=True, cluster=True)
@unstable_features
def testObfuscatedInfoHidesAttributeNames(env):
    create(env).ok()
    info = to_dict(env.cmd(debug_cmd(), 'INFO', OBFUSCATED_IDX)[0])
    field = [to_dict(a) for a in info['attributes'] if to_dict(a)['type'] == 'COMPOSITE'][0]
    attributes = attributes_of(field)
    # Named by the field's position and the attribute's, never like a top-level `Field@<n>`.
    env.assertEqual([a['attribute'] for a in attributes], ['Field@0.0', 'Field@0.1', 'Field@0.2'])
    env.assertEqual([a['identifier'] for a in attributes],
                    ['FieldPath@0.0', 'FieldPath@0.1', 'FieldPath@0.2'])


@skip(no_json=True, cluster=True)
@unstable_features
def testAttributeNamesAreEscapedInInfo(env):
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 2,
           '$.c', 'AS', 'a\r\nb', 'TAG', '$.p', 'AS', 'p', 'NUMERIC').ok()
    # The reply still parses, and the name does not inject a line of its own.
    names = [a['attribute'] for a in attributes_of(composite_attribute(env))]
    env.assertEqual(len(names), 2)
    env.assertNotContains('\r\n', names[0])


def schema_fingerprint(env, idx='idx'):
    con = env.getConnection()
    con.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    return dict(con.execute_command('_FT._LIST', 'WITHCLUSTERSTATE')[3])[idx]


@skip(no_json=True, cluster=True)
@unstable_features
def testSchemaFingerprintCoversTheCompositeDefinition(env):
    variants = [
        OBS,
        # Another key order.
        OBS[:5] + ['$.period', 'AS', 'metric', 'TAG'] + ['$.metric', 'AS', 'period', 'TAG'] + OBS[13:],
        # Another attribute path.
        OBS[:5] + ['$.label'] + OBS[6:],
        # An option on an attribute.
        OBS[:9] + ['CASESENSITIVE'] + OBS[9:],
        # A KEY in place of a path.
        OBS[:5] + ['KEY'] + OBS[6:],
        # Fewer TAGs.
        OBS[:4] + [2] + OBS[9:],
    ]
    fingerprints = set()
    for variant in variants:
        create(env, *variant).ok()
        fingerprints.add(schema_fingerprint(env))
        env.expect('FT.DROPINDEX', 'idx').ok()
    env.assertEqual(len(fingerprints), len(variants))


@skip(no_json=True, cluster=True)
@unstable_features
def testLoadRejectsATruncatedDefinition(env):
    # `_FT._RESTOREIFNX SCHEMA` runs the RDB loader on a payload, for internal clients only.
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    create(env, '$.obs[*]', 'AS', 'obs', 'COMPOSITE', 2,
           '$.qa', 'AS', 'qa', 'TAG', '$.qb', 'AS', 'qb', 'NUMERIC').ok()
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
    env.expect('FT.DROPINDEX', 'idx').ok()

    def restore(payload):
        return env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, payload)

    # Every proper prefix fails, wherever the cut falls in the definition.
    for cut in range(len(dump)):
        restore(dump[:cut]).error().contains('Failed to deserialize schema')
    env.assertEqual(env.cmd('FT._LIST'), [])

    # The untouched dump restores the definition.
    restore(dump).ok()
    names = [a['attribute'] for a in attributes_of(composite_attribute(env))]
    env.assertEqual(names, ['qa', 'qb'])
