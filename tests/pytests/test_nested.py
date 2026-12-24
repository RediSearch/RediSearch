# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for NESTED fields: schema, indexing, persistence and `@field:( … )` queries."""

import json

from common import *
from index_loading_utils import with_unstable_features

TIMEOUT_WARNING = 'Timeout limit was reached'

# `$.items[*] AS items NESTED 3 ...`: routes on color, then size, to a price terminal.
ITEMS = ['$.items[*]', 'AS', 'items', 'NESTED', 3,
         '$.color', 'AS', 'color', 'TAG',
         '$.size', 'AS', 'size', 'TAG',
         '$.price', 'AS', 'price', 'NUMERIC']

# `$.metrics AS metrics NESTED 2 KEY AS label TAG $ AS value NUMERIC`: one element per member.
METRICS = ['$.metrics', 'AS', 'metrics', 'NESTED', 2,
           'KEY', 'AS', 'label', 'TAG',
           '$', 'AS', 'value', 'NUMERIC']


def create(env, *nested):
    return env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
                      *(nested or ITEMS))


def put(conn, key, items):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'items': items}))


def put_metrics(conn, key, metrics):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'metrics': metrics}))


def nested_attribute(env):
    attribute = [to_dict(a) for a in index_info(env)['attributes']
                 if to_dict(a)['type'] == 'NESTED']
    return attribute[0]


def sub_fields(env):
    return [to_dict(s) for s in nested_attribute(env)['sub_fields']]


def errors(env):
    return to_dict(index_info(env)['Index Errors'])


# The obfuscated name of an index named `idx`, as `_FT.DEBUG INFO` takes it.
OBFUSCATED_IDX = 'Index@4e7f626df794f6491574a236f22c100c34ed804f'


@skip(no_json=True, cluster=True)
def testWorksWithoutUnstableFeatures(env):
    env.assertEqual(env.cmd('CONFIG', 'GET', 'search-enable-unstable-features')[1], 'no')
    create(env).ok()
    env.expect('FT.CREATE', 'other', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT').ok()
    env.expect('FT.ALTER', 'other', 'SCHEMA', 'ADD', *ITEMS).ok()


@skip(cluster=True)
def testAFieldNamedNestedIsAnOrdinaryField(env):
    # `nested` followed by a type is a field name, and `NOSTEM` stays an option of `title`.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'NOSTEM', 'nested', 'TEXT').ok()
    # A NOSTEM attribute ends in a bare flag, so read the name by position, not with to_dict.
    names = [a[a.index('attribute') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(names, ['title', 'nested'])


@skip(no_json=True, cluster=True)
def testNestedEndsTheOptionsOfThePreviousField(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT', 'NOSTEM',
               '$.items[*]', 'NESTED', 2, '$.c', 'AS', 'c', 'TAG', '$.p', 'AS', 'p', 'NUMERIC',
               '$.u', 'AS', 'u', 'TAG').ok()
    types = [a[a.index('type') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(types, ['TEXT', 'NESTED', 'TAG'])


@skip(no_json=True, cluster=True)
def testInfoShowsTheDefinition(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()

    attribute = nested_attribute(env)
    env.assertEqual(attribute['identifier'], '$.items[*]')
    env.assertEqual(attribute['attribute'], 'items')
    env.assertEqual(attribute['terminals'], 0)
    # In routing order, which is the order listed.
    env.assertEqual(sub_fields(env), [
        {'identifier': '$.color', 'attribute': 'color', 'type': 'TAG', 'case_sensitive': 'true'},
        {'identifier': '$.size', 'attribute': 'size', 'type': 'TAG', 'case_sensitive': 'false'},
        {'identifier': '$.price', 'attribute': 'price', 'type': 'NUMERIC'},
    ])


@skip(no_json=True)
def testEveryShardIndexesItsDocuments(env):
    # Runs on a cluster too: the coordinator fans the definition out and sums each shard's counts.
    conn = getConnectionByEnv(env)
    create(env).ok()
    for n in range(20):
        put(conn, f'doc:{n}', [{'color': 'red', 'size': 's', 'price': n}])
    put(conn, 'doc:bad', [{'color': 'red', 'size': 's', 'price': 'x'}])
    waitForIndex(env, 'idx')

    info = index_info(env)
    env.assertEqual(int(info['num_docs']), 20)
    env.assertEqual(int(to_dict(info['Index Errors'])['indexing failures']), 1)
    env.assertEqual([s['attribute'] for s in sub_fields(env)], ['color', 'size', 'price'])


@skip(no_json=True, cluster=True)
def testInfoShowsAKeySubField(env):
    create(env, *METRICS).ok()
    env.assertEqual(sub_fields(env), [
        {'identifier': 'KEY', 'attribute': 'label', 'type': 'TAG', 'case_sensitive': 'false'},
        {'identifier': '$', 'attribute': 'value', 'type': 'NUMERIC'},
    ])


@skip(no_json=True, cluster=True)
def testEverySupportedShapeIsAccepted(env):
    shapes = [
        # One routing level, a TAG terminal.
        ['NESTED', 2, '$.c', 'AS', 'c', 'TAG', '$.m', 'AS', 'm', 'TAG'],
        # Three routing levels, the most, and a NUMERIC terminal.
        ['NESTED', 4, '$.a', 'AS', 'a', 'TAG', '$.b', 'AS', 'b', 'TAG', '$.c', 'AS', 'c', 'TAG',
         '$.p', 'AS', 'p', 'NUMERIC'],
        # KEY on a routing level other than the first, and lower-case keywords.
        ['nested', 3, '$.a', 'as', 'a', 'tag', 'key', 'as', 'k', 'tag', '$.p', 'as', 'p',
         'numeric'],
        # KEY as the terminal.
        ['NESTED', 2, '$.c', 'AS', 'c', 'TAG', 'KEY', 'AS', 'k', 'TAG', 'CASESENSITIVE'],
    ]
    for shape in shapes:
        create(env, '$.items', 'AS', 'items', *shape).ok()
        env.expect('FT.DROPINDEX', 'idx').ok()


@skip(no_json=True, cluster=True)
def testInvalidDefinitionsAreRejected(env):

    def sub(path, name, *rest):
        return [path, 'AS', name, *rest]

    tag = sub('$.c', 'c', 'TAG')
    num = sub('$.p', 'p', 'NUMERIC')
    cases = [
        ('only JSON indexes', None, 'supported only on JSON indexes'),
        # Both fail before the first sub-field has a name, which once freed a garbage pointer.
        ('a first sub-field without AS', ['NESTED', 2, '$.a'], 'expected `<path> AS <name>`'),
        ('a sub-field count with nothing after it', ['NESTED', 2],
         'expected `<path> AS <name>`'),
        ('an empty sub-field name', ['NESTED', 2, *sub('$.c', '', 'TAG'), *num],
         'expected `<path> AS <name>`'),
        ('no sub-field count', ['NESTED', 'x'], 'number of sub-fields, between 2 and 4'),
        ('a single sub-field', ['NESTED', 1, *num], 'number of sub-fields, between 2 and 4'),
        ('too many sub-fields', ['NESTED', 5], 'number of sub-fields, between 2 and 4'),
        ('a path not relative to the element', ['NESTED', 2, *sub('color', 'c', 'TAG'), *num],
         'the path of sub-field `c` must start with `$`'),
        ('an unsupported sub-field type', ['NESTED', 2, *sub('$.c', 'c', 'TEXT'), *num],
         'sub-field `c` must be TAG or NUMERIC'),
        ('a duplicate sub-field', ['NESTED', 2, *tag, *sub('$.d', 'c', 'NUMERIC')],
         'duplicate sub-field `c`'),
        ('a NUMERIC routing level', ['NESTED', 2, *sub('$.y', 'y', 'NUMERIC'), *tag],
         'NUMERIC sub-field `y` must be listed last'),
        ('two NUMERIC sub-fields', ['NESTED', 3, *tag, *sub('$.y', 'y', 'NUMERIC'), *num],
         'NUMERIC sub-field `y` must be listed last'),
        ('CASESENSITIVE on NUMERIC', ['NESTED', 2, *tag, *num, 'CASESENSITIVE'],
         'CASESENSITIVE applies to TAG sub-fields, not `p`'),
        ('two KEY sub-fields',
         ['NESTED', 3, *sub('KEY', 'a', 'TAG'), *sub('KEY', 'b', 'TAG'), *num],
         'at most one sub-field can be KEY'),
        ('a NUMERIC KEY', ['NESTED', 2, *tag, *sub('KEY', 'k', 'NUMERIC')],
         'the KEY sub-field `k` must be TAG'),
        ('an option of TAG fields on a sub-field',
         ['NESTED', 2, *tag, 'SEPARATOR', ',', *num], 'sub-field `c` does not take `SEPARATOR`'),
        ('CASESENSITIVE twice', ['NESTED', 2, *tag, 'CASESENSITIVE', 'CASESENSITIVE', *num],
         'sub-field `c` does not take `CASESENSITIVE`'),
        ('SORTABLE after the last sub-field', ['NESTED', 2, *tag, *num, 'SORTABLE'],
         'sub-field `p` does not take `SORTABLE`'),
        ('NOINDEX after the last sub-field', ['NESTED', 2, *tag, *num, 'NOINDEX'],
         'sub-field `p` does not take `NOINDEX`'),
        # Not an option: it reads as the next sub-field's path, which has no `AS`.
        ('MAXCARD', ['NESTED', 2, *tag, 'MAXCARD', 2, *num], 'expected `<path> AS <name>`'),
    ]
    for name, definition, error in cases:
        if definition is None:
            env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 'items', *ITEMS[3:]) \
                .error().contains(error)
        else:
            create(env, '$.items[*]', 'AS', 'items', *definition).error().contains(error)
        env.expect('FT._LIST').equal([])
    # Neither is part of the field after its last sub-field: each reads as another field, and
    # fails.
    for trailing in [['INDEX', 3, 'color', 'size', 'price'], ['RANGE', 0, 1000]]:
        create(env, *ITEMS, *trailing).error()
        env.expect('FT._LIST').equal([])


@skip(no_json=True, cluster=True)
def testAlterRejectsAnInvalidDefinition(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT').ok()
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', '$.items[*]', 'AS', 'items', 'NESTED', 1,
               '$.p', 'AS', 'p', 'NUMERIC').error().contains('Bad NESTED definition')
    env.assertEqual(len(index_info(env)['attributes']), 1)


@skip(no_json=True, cluster=True)
def testElementsAreIndexedByPath(env):
    conn = getConnectionByEnv(env)
    create(env).ok()

    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 20},
                        {'color': 'blue', 'size': 'L', 'price': 90}])
    put(conn, 'doc:2', [{'color': 'red', 'size': 'M', 'price': 35}])
    info = index_info(env)
    # (red, M) and (blue, L): two terminals, three elements.
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    env.assertEqual(int(info['num_records']), 3)
    env.assertEqual(int(info['num_docs']), 2)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testSubFieldsRouteInTheOrderListed(env):
    conn = getConnectionByEnv(env)
    # The same sub-fields as ITEMS, listed size first.
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.size', 'AS', 'size', 'TAG',
           '$.color', 'AS', 'color', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1},
                        {'color': 'blue', 'size': 'M', 'price': 2}])
    env.assertEqual([s['attribute'] for s in sub_fields(env)], ['size', 'color', 'price'])
    env.assertEqual(nested_attribute(env)['terminals'], 2)


@skip(no_json=True, cluster=True)
def testATagTerminalIndexesEachValue(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.material', 'AS', 'material', 'TAG').ok()
    put(conn, 'doc:1', [{'color': 'red', 'material': 'steel'},
                        {'color': 'red', 'material': 'wood'},
                        {'color': 'blue', 'material': 'steel'}])
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 3)


@skip(no_json=True, cluster=True)
def testAnArrayPathOrASingleObjectIndexesItsElements(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items', 'AS', 'items', *ITEMS[3:]).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1},
                        {'color': 'red', 'size': 'L', 'price': 2}])
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    # A single object, not in an array, is one element.
    conn.execute_command('JSON.SET', 'doc:2', '$',
                         json.dumps({'items': {'color': 'blue', 'size': 'S', 'price': 3}}))
    env.assertEqual(nested_attribute(env)['terminals'], 3)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testElementsMissingAnAttributeAreSkipped(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M'},
                        {'color': 'red', 'price': 3},
                        {'color': None, 'size': 'M', 'price': 3},
                        None,
                        {'color': 'red', 'size': 'M', 'price': 4}])
    env.assertEqual(nested_attribute(env)['terminals'], 1)
    env.assertEqual(int(index_info(env)['num_records']), 1)
    env.assertEqual(int(index_info(env)['num_docs']), 1)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testTagValuesAreCaseFoldedUnlessCaseSensitive(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.material', 'AS', 'material', 'TAG', 'CASESENSITIVE').ok()
    put(conn, 'doc:1', [{'color': 'Red', 'material': 'Steel'},
                        {'color': 'RED', 'material': 'steel'}])
    # One color after folding, so one terminal; its two materials stay distinct.
    env.assertEqual(nested_attribute(env)['terminals'], 1)
    env.assertEqual(int(index_info(env)['num_records']), 2)


@skip(no_json=True, cluster=True)
def testBooleanAndEmptyTagValuesAreIndexed(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.in_stock', 'AS', 'in_stock', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'in_stock': True, 'price': 1}, {'in_stock': False, 'price': 2},
                        {'in_stock': 'true', 'price': 3}, {'in_stock': '', 'price': 4}])
    # true and "true" are one value; "" is a value of its own: three terminals.
    env.assertEqual(nested_attribute(env)['terminals'], 3)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testIndexingAddsToTheInvertedSize(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    before = float(index_info(env)['inverted_sz_mb'])
    for n in range(200):
        put(conn, f'doc:{n}', [{'color': 'red', 'size': 'M', 'price': n}])
    env.assertGreater(float(index_info(env)['inverted_sz_mb']), before)


@skip(no_json=True, cluster=True)
def testInvalidValuesRejectTheWholeDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    cases = [
        ('an element that is not an object', [1], 'NESTED field elements must be objects'),
        ('a TAG sub-field holding a number', [{'color': 5, 'price': 1}],
         'NESTED TAG sub-field `color` must hold a string or a boolean'),
        ('a NUMERIC sub-field holding a string', [{'color': 'red', 'price': 'x'}],
         'NESTED NUMERIC sub-field `price` must hold a number'),
        ('a NUMERIC sub-field holding an array', [{'color': 'red', 'price': [1, 2]}],
         'NESTED NUMERIC sub-field `price` must hold a number'),
        ('a NUL byte in a routing tag', [{'color': 'r\u0000d', 'price': 1}],
         'NESTED TAG sub-field `color` must not contain a NUL byte'),
    ]
    for n, (name, items, error) in enumerate(cases, start=1):
        # A valid element first: the whole document is rejected, not just the bad element.
        put(conn, f'doc:{n}', [{'color': 'ok', 'price': 1}, *items])
        env.assertEqual(int(errors(env)['indexing failures']), n, message=name)
        env.assertContains(error, errors(env)['last indexing error'], message=name)
    env.assertEqual(nested_attribute(env)['terminals'], 0)
    env.assertEqual(int(index_info(env)['num_docs']), 0)


@skip(no_json=True, cluster=True)
def testASubFieldWithSeveralValuesRejectsTheDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.tags[*]', 'AS', 'tag', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'tags': ['a', 'b'], 'price': 1}])
    env.assertContains('NESTED sub-field `tag` has several values in one element',
                       errors(env)['last indexing error'])
    env.assertEqual(nested_attribute(env)['terminals'], 0)


@skip(no_json=True, cluster=True)
def testARejectedDocumentHasNoneOfItsFieldsIndexed(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'t': 'hello', 'items': [{'color': 'red', 'size': 'M', 'price': 1},
                                 {'color': 'red', 'size': 'M', 'price': 'x'}]}))
    env.assertContains('must hold a number', errors(env)['last indexing error'])
    env.assertEqual(nested_attribute(env)['terminals'], 0)
    # Rejected whole: its TEXT field is not indexed either.
    env.assertEqual(int(index_info(env)['num_docs']), 0)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([0])


@skip(no_json=True, cluster=True)
def testKeyIndexesEachMemberOfAnObject(env):
    conn = getConnectionByEnv(env)
    create(env, *METRICS).ok()
    put_metrics(conn, 'doc:1', {'revenue_fy2024': 1200000000, 'headcount_2026_06': 340})
    put_metrics(conn, 'doc:2', {'revenue_fy2024': 5, 'Revenue_FY2024': 6})
    # Member names fold like any TAG value: two distinct labels in all.
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 4)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testKeyMembersMissingASubFieldAreSkipped(env):
    conn = getConnectionByEnv(env)
    create(env, '$.metrics', 'AS', 'metrics', 'NESTED', 2,
           'KEY', 'AS', 'label', 'TAG',
           '$.value', 'AS', 'value', 'NUMERIC').ok()
    put_metrics(conn, 'doc:1', {'a': {'value': 1}, 'b': {'other': 2}, 'c': None, 'd': {'value': 3},
                                '': {'value': 4}})
    # `b` and `c` have no value; the empty member name is a value like any other.
    env.assertEqual(nested_attribute(env)['terminals'], 3)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testKeyRejectsAPathThatIsNotAnObject(env):
    conn = getConnectionByEnv(env)
    create(env, *METRICS).ok()
    for n, metrics in enumerate([[{'a': 1}], 5, 'x'], start=1):
        put_metrics(conn, f'doc:{n}', metrics)
        env.assertEqual(int(errors(env)['indexing failures']), n)
        env.assertContains('NESTED field with a KEY sub-field must select objects',
                           errors(env)['last indexing error'])
    # A null path, like a missing one, leaves the document without elements.
    put_metrics(conn, 'doc:9', None)
    env.assertEqual(int(errors(env)['indexing failures']), 3)
    env.assertEqual(int(index_info(env)['num_docs']), 1)


@skip(no_json=True, cluster=True)
def testKeyCanBeTheTerminal(env):
    conn = getConnectionByEnv(env)
    create(env, '$.regions[*]', 'AS', 'regions', 'NESTED', 2,
           '$.country', 'AS', 'country', 'TAG',
           'KEY', 'AS', 'city', 'TAG').ok()
    # Each region is an object whose members are its cities.
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({'regions': [
        {'paris': {'country': 'fr'}, 'lyon': {'country': 'fr'}},
        {'rome': {'country': 'it'}}]}))
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 3)


# `terminals` is a per-shard count, so the comparison below holds on one shard only.
@skip(no_json=True, cluster=True)
def testReloadKeepsTheDefinitionAndReindexes(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'keyed', 'ON', 'JSON', 'PREFIX', 1, 'm:', 'SCHEMA', *METRICS).ok()
    for n in range(10):
        put(conn, f'doc:{n}', [{'color': f'c{n % 3}', 'size': f's{n % 4}', 'price': n}])
        put_metrics(conn, f'm:{n}', {f'k{n % 5}': n})
    before = nested_attribute(env)
    keyed_before = to_dict(index_info(env, 'keyed')['attributes'][0])

    for _ in env.reloadingIterator():
        waitForIndex(env)
        waitForIndex(env, 'keyed')
        env.assertEqual(nested_attribute(env), before)
        env.assertEqual(to_dict(index_info(env, 'keyed')['attributes'][0]), keyed_before)


@skip(no_json=True, cluster=True)
def testAlterAddsANestedFieldAndIndexesExistingDocuments(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT').ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *ITEMS).ok()
    waitForIndex(env)
    env.assertEqual(nested_attribute(env)['terminals'], 1)


@skip(no_json=True, cluster=True)
def testQueriesOnANestedFieldDoNotReadItAsAnotherType(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    # DIALECT 2 rejects the field type; DIALECT 1 builds the node and finds nothing. A DIALECT 1
    # tag query on a non-TAG field is fixed for every field type in #12455.
    env.expect('FT.SEARCH', 'idx', '@items:{red}', 'DIALECT', 2).error() \
        .contains('Expected a TAG field')
    env.expect('FT.SEARCH', 'idx', '@items:[0 10]', 'DIALECT', 1).equal([0])


@skip(no_json=True, cluster=True)
def testObfuscatedInfoHidesSubFieldNames(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG',
           'KEY', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    info = to_dict(env.cmd(debug_cmd(), 'INFO', OBFUSCATED_IDX)[0])
    nested = [to_dict(a) for a in info['attributes'] if to_dict(a)['type'] == 'NESTED'][0]
    subs = [to_dict(s) for s in nested['sub_fields']]
    # Named by the field's position and the sub-field's, never like a top-level `Field@<n>`.
    env.assertEqual([s['attribute'] for s in subs], ['Field@0.0', 'Field@0.1', 'Field@0.2'])
    # `KEY` is a keyword, not user data.
    env.assertEqual([s['identifier'] for s in subs], ['FieldPath@0.0', 'KEY', 'FieldPath@0.2'])


@skip(no_json=True, cluster=True)
def testSubFieldNamesAreEscapedInInfo(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.c', 'AS', 'a\r\nb', 'TAG', '$.p', 'AS', 'p', 'NUMERIC').ok()
    # The reply still parses, and the name does not inject a line of its own.
    names = [s['attribute'] for s in sub_fields(env)]
    env.assertEqual(len(names), 2)
    env.assertNotContains('\r\n', names[0])


def schema_fingerprint(env, idx='idx'):
    con = env.getConnection()
    con.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    return dict(con.execute_command('_FT._LIST', 'WITHCLUSTERSTATE')[3])[idx]


@skip(no_json=True, cluster=True)
def testSchemaFingerprintCoversTheNestedDefinition(env):
    color, size, price = ITEMS[5:9], ITEMS[9:13], ITEMS[13:17]
    variants = [
        ITEMS,
        # Another routing order.
        ITEMS[:5] + size + color + price,
        # Another sub-field path.
        ITEMS[:5] + ['$.colour'] + ITEMS[6:],
        # CASESENSITIVE on a sub-field.
        ITEMS[:9] + ['CASESENSITIVE'] + ITEMS[9:],
        # KEY in place of a path.
        ITEMS[:5] + ['KEY'] + ITEMS[6:],
    ]
    fingerprints = set()
    for variant in variants:
        create(env, *variant).ok()
        fingerprints.add(schema_fingerprint(env))
        env.expect('FT.DROPINDEX', 'idx').ok()
    env.assertEqual(len(fingerprints), len(variants))


@skip(no_json=True, cluster=True)
def testLoadRejectsAnInvalidDefinition(env):
    # `_FT._RESTOREIFNX SCHEMA` runs the RDB loader on a payload, for internal clients only.
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    # Two-letter names keep every string short and its bytes easy to find in the dump.
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.qa', 'AS', 'qa', 'TAG', '$.qb', 'AS', 'qb', 'NUMERIC').ok()
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
    env.expect('FT.DROPINDEX', 'idx').ok()

    def restore(payload):
        return env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, payload)

    # Module values are written as an opcode, 2 for an unsigned and 5 for a string, then the
    # value. Each sub-field is its name, its source (0 for a path, 1 for KEY), its path, its type
    # (2 for NUMERIC, 8 for TAG) and its CASESENSITIVE flag.
    UINT = b'\x02'
    qa = b'\x03qa\x00' + UINT + b'\x00'
    qb_type = b'$.qb\x00' + UINT + b'\x02' + UINT + b'\x00'
    env.assertEqual(dump.count(qa), 1)
    env.assertEqual(dump.count(qb_type), 1)

    def replace(old, new):
        env.assertEqual(len(old), len(new))
        return dump.replace(old, new, 1)

    corruptions = [
        ('a NUL inside a path', replace(b'$.qa\x00', b'$\x00qa\x00')),
        ('a duplicate name', replace(b'\x03qb\x00', b'\x03qa\x00')),
        ('an unknown source', replace(qa, b'\x03qa\x00' + UINT + b'\x02')),
        ('a sub-field type other than TAG or NUMERIC',
         replace(qb_type, b'$.qb\x00' + UINT + b'\x04' + UINT + b'\x00')),
        ('a NUMERIC routing level',
         replace(b'$.qa\x00' + UINT + b'\x08', b'$.qa\x00' + UINT + b'\x02')),
        ('CASESENSITIVE on NUMERIC', replace(qb_type, b'$.qb\x00' + UINT + b'\x02' + UINT + b'\x01')),
    ]
    for name, payload in corruptions:
        env.assertNotEqual(payload, dump, message=name)
        restore(payload).error().contains('Failed to deserialize schema')
        env.assertEqual(env.cmd('FT._LIST'), [], message=name)
    # Every proper prefix fails too, wherever the cut falls in the definition.
    for cut in range(len(dump)):
        restore(dump[:cut]).error().contains('Failed to deserialize schema')
    env.assertEqual(env.cmd('FT._LIST'), [])

    # The untouched dump restores the definition.
    restore(dump).ok()
    env.assertEqual([s['attribute'] for s in sub_fields(env)], ['qa', 'qb'])


# Queries: `@items:( … )` matches a document when one of its elements matches the whole group.

def ids(env, query, *args):
    res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'LIMIT', 0, 10000, 'DIALECT', 2, *args)
    return sorted(res[1:])


# Two documents with the same values, paired differently across their elements.
PAIRED = {
    'doc:1': [{'color': 'red', 'size': 'M', 'price': 10}, {'color': 'blue', 'size': 'L', 'price': 50}],
    'doc:2': [{'color': 'red', 'size': 'L', 'price': 50}, {'color': 'blue', 'size': 'M', 'price': 10}],
}


@skip(no_json=True)
def testAGroupMatchesValuesOfOneElement(env):
    """Only a document with one element holding every value of the group matches."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    # Both documents hold a red element and an M element; only doc:1 holds a red M one.
    env.assertEqual(ids(env, '@items:( @color:{red} @size:{M} )'), ['doc:1'])
    env.assertEqual(ids(env, '@items:( @color:{red} @price:[0 20] )'), ['doc:1'])
    env.assertEqual(ids(env, '@items:( @color:{blue} @size:{M} @price:[(5 10] )'), ['doc:2'])
    env.assertEqual(ids(env, '@items:( @color:{green} )'), [])


@skip(no_json=True, cluster=True)
def testEveryShapeOfAGroup(env):
    """Skipped levels, value lists, prefixes, negations on the element and on the document,
    ORs across sub-fields, merged clauses, and two groups on one field."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    put(conn, 'doc:3', [{'color': 'green', 'size': 'S', 'price': 5}])
    cases = [
        # A level skipped: every size under red.
        ('@items:( @color:{red} @price:[40 60] )', ['doc:2']),
        # The first level skipped: every color.
        ('@items:( @size:{M} @price:[0 10] )', ['doc:1', 'doc:2']),
        # Only the terminal: every path.
        ('@items:( @price:[0 6] )', ['doc:3']),
        ('@items:( @price:[-inf +inf] )', ['doc:1', 'doc:2', 'doc:3']),
        # Several values on one level.
        ('@items:( @color:{red|green} @size:{S} )', ['doc:3']),
        # A prefix.
        ('@items:( @color:{gr*} )', ['doc:3']),
        # A negation inside the group is on the element: an element that is not red.
        ('@items:( -@color:{red} @size:{M} )', ['doc:2']),
        ('@items:( -@price:[0 20] @color:{red} )', ['doc:2']),
        # An OR across sub-fields: one element red, or one element S.
        ('@items:( @color:{red} @size:{M} | @size:{S} )', ['doc:1', 'doc:3']),
        # A negation outside the group is on the document: no element is a red M.
        ('-@items:( @color:{red} @size:{M} )', ['doc:2', 'doc:3']),
        # Clauses on one level intersect.
        ('@items:( @color:{red|blue} @color:{blue} @size:{L} )', ['doc:1']),
        ('@items:( @price:[0 50] @price:[(10 +inf] )', ['doc:1', 'doc:2']),
        # Two groups on the same field: each is matched by its own element.
        ('@items:( @color:{red} @size:{M} ) @items:( @color:{blue} @size:{L} )', ['doc:1']),
    ]
    for query, expected in cases:
        env.assertEqual(ids(env, query), expected, message=query)


@skip(no_json=True, cluster=True)
def testAGroupComposesWithTopLevelFields(env):
    """A group intersects and unions with clauses on other fields, and takes PARAMS."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    for n, (key, items) in enumerate(PAIRED.items()):
        conn.execute_command('JSON.SET', key, '$', json.dumps({'t': f'word{n}', 'items': items}))
    env.assertEqual(ids(env, '@t:word0 @items:( @color:{red} )'), ['doc:1'])
    env.assertEqual(ids(env, '@t:word1 | @items:( @color:{red} @size:{M} )'), ['doc:1', 'doc:2'])
    env.assertEqual(ids(env, '@items:( @size:{$s} @price:[$lo $hi] )', 'PARAMS', 6,
                        's', 'L', 'lo', 40, 'hi', 60), ['doc:1', 'doc:2'])


@skip(no_json=True, cluster=True)
def testTagValuesInAGroupAreCaseFoldedLikeTheSubField(env):
    """A query value is folded unless its sub-field is CASESENSITIVE, as at indexing."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', '$.size', 'AS', 'size', 'TAG', 'CASESENSITIVE',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'color': 'Red', 'size': 'Xl', 'price': 1}])
    env.assertEqual(ids(env, '@items:( @color:{RED} @size:{Xl} )'), ['doc:1'])
    env.assertEqual(ids(env, '@items:( @size:{XL} )'), [])


@skip(no_json=True, cluster=True)
def testATagTerminal(env):
    """With a TAG sub-field last, values, negations and prefixes apply to the terminal."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.material', 'AS', 'material', 'TAG').ok()
    put(conn, 'doc:1', [{'color': 'red', 'material': 'steel'}, {'color': 'blue', 'material': 'wood'}])
    put(conn, 'doc:2', [{'color': 'red', 'material': 'wood'}, {'color': 'red', 'material': 'stone'}])
    cases = [
        ('@items:( @color:{red} @material:{wood} )', ['doc:2']),
        ('@items:( @material:{steel|stone} )', ['doc:1', 'doc:2']),
        ('@items:( @color:{blue} )', ['doc:1']),
        ('@items:( @color:{red} -@material:{steel} )', ['doc:2']),
        ('@items:( @color:{red} @material:{st*} )', ['doc:1', 'doc:2']),
        ('@items:( @color:{blue} @material:{st*} )', []),
    ]
    for query, expected in cases:
        env.assertEqual(ids(env, query), expected, message=query)


@skip(no_json=True, cluster=True)
def testInvalidGroupsAreRejected(env):
    """Unknown sub-fields, wrong types, unsupported clauses and limits are query errors."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    cases = [
        ('@items:( @t:hello )', 'Unknown sub-field'),
        ('@items:( @colour:{red} )', 'Unknown sub-field'),
        ('@items:( @price:{red} )', 'Expected a TAG field'),
        ('@items:( @color:[0 1] )', 'Expected a NUMERIC field'),
        ('@items:( @color:hello )', 'not supported on a sub-field of a NESTED group'),
        ('@items:( hello )', 'not supported on a sub-field of a NESTED group'),
        # Only values and prefixes: a suffix, an infix or a wildcard pattern is refused by the
        # parser, as any other clause a group does not answer.
        ('@items:( @color:{*ed} )', 'not supported on a sub-field of a NESTED group'),
        ('@items:( @color:{*e*} )', 'not supported on a sub-field of a NESTED group'),
        ("@items:( @color:{w'r?d'} )", 'not supported on a sub-field of a NESTED group'),
        ('@items:( -@color:{re*} )', 'prefix cannot be negated'),
        ('@items:( @items:( @color:{red} ) )', 'cannot be nested'),
        # Five ORs of two: 32 alternatives.
        ('@items:( ' + ' '.join('(@color:{%s} | @size:{%s})' % (v, v) for v in 'abcde') + ' )',
         'NESTED group: the group expands to more than 16 alternatives'),
    ]
    for query, error in cases:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains(error)
    # FT.EXPLAIN refuses what FT.SEARCH refuses, rather than printing a plan for it.
    env.expect('FT.EXPLAIN', 'idx', '@items:( @color:{*ed} )', 'DIALECT', 2).error() \
        .contains('not supported on a sub-field of a NESTED group')
    # A NESTED field outside a group keeps the type error of any non-TAG field.
    env.expect('FT.SEARCH', 'idx', '@items:{red}', 'DIALECT', 2).error() \
        .contains('Expected a TAG field')
    # A text group on a TEXT field is unchanged.
    env.expect('FT.SEARCH', 'idx', '@t:(hello world)', 'DIALECT', 2).equal([0])


EXPLAINED_GROUP = """NESTED:@items {
  INTERSECT {
    TAG:@items.color {
      red
    }
    NUMERIC {1.000000 <= @items.price <= 2.000000}
  }
}
"""


@skip(no_json=True, cluster=True)
def testExplainShowsTheGroup(env):
    """FT.EXPLAIN shows the group and names its sub-fields `@items.<sub-field>`."""
    create(env).ok()
    explain = env.cmd('FT.EXPLAIN', 'idx', '@items:( @color:{red} @price:[1 2] )', 'DIALECT', 2)
    env.assertEqual(explain, EXPLAINED_GROUP)


# A cluster reply holds one profile per shard, each over that shard's documents.
@skip(no_json=True, cluster=True)
def testProfileShowsTheGroup(env):
    """FT.PROFILE shows the group as a UNION of query type NESTED over the terminals."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')
    res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '@items:( @size:{M} )', 'NOCONTENT',
                  'DIALECT', 2)
    # [1] profile -> [1] shards -> [0] the only shard -> the iterators profile, key and value.
    profile = to_dict(res[1][1][0][3])
    env.assertEqual((profile['Type'], profile['Query type']), ('UNION', 'NESTED'))
    # Size M sits under both colors: one terminal each, read by one numeric range each.
    children = [to_dict(child) for child in profile['Child iterators']]
    env.assertEqual([c['Type'] for c in children], ['NUMERIC', 'NUMERIC'])


@skip(no_json=True)
def testBranchesThatRouteDifferentlyKeepTheirOwnRanges(env):
    """A numeric range merges only on a terminal several branches reach, never across terminals."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    elements = [
        ('doc:1', {'color': 'red', 'size': 'M', 'price': 5}),
        ('doc:2', {'color': 'red', 'size': 'M', 'price': 25}),
        ('doc:3', {'color': 'red', 'size': 'L', 'price': 25}),
        ('doc:4', {'color': 'blue', 'size': 'M', 'price': 5}),
        ('doc:5', {'color': 'red', 'size': 'L', 'price': 15}),
        ('doc:6', {'color': 'blue', 'size': 'M', 'price': 15}),
    ]
    for key, item in elements:
        put(conn, key, [item])
    # red/M opens over [0 30], red/L over [0 20], blue/M over [10 30].
    env.assertEqual(ids(env, '@items:( (@color:{red} @price:[0 20]) | (@size:{M} @price:[10 30]) )'),
                    ['doc:1', 'doc:2', 'doc:5', 'doc:6'])


@skip(no_json=True)
def testNegativeZeroBoundIsTheSameBoundAsZero(env):
    """Two branches that leave 0 out stay apart on a shared terminal, however each spells zero."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, price in [('doc:1', -5), ('doc:2', 0), ('doc:3', 5)]:
        put(conn, key, [{'color': 'red', 'size': 'M', 'price': price}])
    # red/M opens over price < 0 and price > -0, which together hold every value but 0.
    env.assertEqual(ids(env, '@items:( (@color:{red} @price:[-inf (0]) | (@size:{M} @price:[(-0 +inf]) )'),
                    ['doc:1', 'doc:3'])
    env.assertEqual(ids(env, '@items:( (@color:{red} @price:[-inf (-0]) | (@size:{M} @price:[(0 +inf]) )'),
                    ['doc:1', 'doc:3'])


@skip(no_json=True)
def testAnEmptyRangeInAGroupMatchesNothing(env):
    """A range no number satisfies reaches the group without an error and opens no reader."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, price in [('doc:1', 0), ('doc:2', 1), ('doc:3', 3), ('doc:4', 5)]:
        put(conn, key, [{'color': 'red', 'size': 'M', 'price': price}])
    for empty in ['[5 1]', '[3 (3]', '[(3 3]', '[(3 (3]', '[(0 -0]', '[(inf +inf]', '[-inf (-inf]']:
        env.assertEqual(ids(env, '@items:( @price:%s )' % empty), [], message=empty)
        env.assertEqual(ids(env, '@items:( @price:%s | @price:[1 3] )' % empty),
                        ['doc:2', 'doc:3'], message=empty)
    # `[0 -0]` is the single value 0.
    env.assertEqual(ids(env, '@items:( @price:[0 -0] )'), ['doc:1'])


@skip(no_json=True, cluster=True)
def testProfileShowsOneChildPerTerminalWhenBranchesOverlap(env):
    """Branches of an OR that reach the same terminal open it once, so the profile lists it once."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')

    def children(query):
        res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', query, 'NOCONTENT', 'DIALECT', 2)
        profile = to_dict(res[1][1][0][3])
        env.assertEqual((profile['Type'], profile['Query type']), ('UNION', 'NESTED'))
        return [to_dict(child) for child in profile['Child iterators']]

    # red reaches red/M and red/L, M reaches red/M and blue/M: three terminals, red/M shared.
    env.assertEqual([c['Type'] for c in children('@items:( @color:{red} | @size:{M} )')],
                    ['NUMERIC'] * 3)
    # Overlapping ranges on the terminal are read as one range.
    env.assertEqual(len(children('@items:( @price:[0 30] | @price:[10 60] )')), 4)
    env.assertEqual(ids(env, '@items:( @color:{red} | @size:{M} )'), ['doc:1', 'doc:2'])


@skip(no_json=True, cluster=True)
def testAnUpdatedDocumentMatchesOnlyItsNewElements(env):
    """Replacing or deleting a document drops its old elements from every group."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    put(conn, 'doc:1', [{'color': 'blue', 'size': 'M', 'price': 1}])
    env.assertEqual(ids(env, '@items:( @color:{red} )'), [])
    env.assertEqual(ids(env, '@items:( @color:{blue} )'), ['doc:1'])
    conn.execute_command('DEL', 'doc:1')
    env.assertEqual(ids(env, '@items:( @size:{M} )'), [])


# The group against a brute-force evaluation of the same query, on random documents.

COLORS = ['red', 'blue', 'green']
SIZES = ['S', 'M', 'L']


def random_clause(rng):
    kind = rng.randrange(4)
    if kind == 0:
        values = rng.sample(COLORS, rng.randint(1, 2))
        return '@color:{%s}' % '|'.join(values), lambda e: e['color'] in values
    if kind == 1:
        values = rng.sample(SIZES, rng.randint(1, 2))
        return '@size:{%s}' % '|'.join(values), lambda e: e['size'] in values
    if kind == 2:
        lo, hi = sorted(rng.sample(range(0, 20), 2))
        lo_ex, hi_ex = rng.random() < 0.5, rng.random() < 0.5
        def in_range(e):
            p = e['price']
            return (p > lo if lo_ex else p >= lo) and (p < hi if hi_ex else p <= hi)
        return '@price:[%s%d %s%d]' % ('(' if lo_ex else '', lo, '(' if hi_ex else '', hi), in_range
    # At least `MINPREFIX` (2) long: a shorter prefix matches nothing.
    prefix = rng.choice(['re', 'bl', 'gr', 'blu'])
    return '@color:{%s*}' % prefix, lambda e: e['color'].startswith(prefix)


def random_group(rng, depth=0):
    """An inner expression and the element predicate it stands for."""
    roll = rng.random()
    if depth >= 2 or roll < 0.4:
        return random_clause(rng)
    if roll < 0.7:
        parts = [random_group(rng, depth + 1) for _ in range(rng.randint(2, 3))]
        return ' '.join('(%s)' % q for q, _ in parts), \
            lambda e, parts=parts: all(p(e) for _, p in parts)
    if roll < 0.9:
        parts = [random_group(rng, depth + 1) for _ in range(2)]
        return ' | '.join('(%s)' % q for q, _ in parts), \
            lambda e, parts=parts: any(p(e) for _, p in parts)
    # A NOT never wraps a prefix: a negated prefix is rejected.
    query, pred = random_clause(rng)
    while '*' in query:
        query, pred = random_clause(rng)
    return '-%s' % query, lambda e, pred=pred: not pred(e)


@skip(no_json=True, cluster=True)
def testGroupsAgreeWithBruteForce(env):
    """Random groups return what a direct evaluation over the documents' elements does."""
    import random
    rng = random.Random(20261121)
    conn = getConnectionByEnv(env)
    create(env).ok()
    docs = {}
    for n in range(60):
        items = [{'color': rng.choice(COLORS), 'size': rng.choice(SIZES),
                  'price': rng.randrange(0, 20)} for _ in range(rng.randint(1, 4))]
        docs['doc:%d' % n] = items
        put(conn, 'doc:%d' % n, items)
    checked = 0
    while checked < 150:
        inner, pred = random_group(rng)
        query = '@items:( %s )' % inner
        try:
            res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'LIMIT', 0, 1000, 'DIALECT', 2)
        except Exception as err:
            # Distributing the ORs may go past the limit, or put a prefix and a negation on one
            # level, which no walk expresses; nothing to compare then.
            if 'alternatives' in str(err) or 'prefix cannot be negated' in str(err):
                continue
            raise
        expected = sorted(k for k, items in docs.items() if any(pred(e) for e in items))
        env.assertEqual(sorted(res[1:]), expected, message=query)
        checked += 1


@skip(no_json=True)
def testAGroupInAKnnQuery(env):
    """The coordinator parses a query mentioning KNN without the schema, yet still reads a group,
    whether the KNN is real or only a value inside the group."""
    import struct
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.v', 'AS', 'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 2,
               'DISTANCE_METRIC', 'L2', *ITEMS).ok()
    for n, color in enumerate(['red', 'knn', 'red', 'blue']):
        conn.execute_command('JSON.SET', 'doc:%d' % n, '$', json.dumps(
            {'v': [float(n), 0.0], 'items': [{'color': color, 'size': 'M', 'price': n}]}))
    blob = struct.pack('<2f', 0.0, 0.0)
    res = env.cmd('FT.SEARCH', 'idx', '(@items:( @color:{red} ))=>[KNN 10 @v $b]', 'PARAMS', 2,
                  'b', blob, 'NOCONTENT', 'DIALECT', 2)
    env.assertEqual(sorted(res[1:]), ['doc:0', 'doc:2'])
    env.expect('FT.SEARCH', 'idx', '(@items:( @items:( @color:{red} ) ))=>[KNN 10 @v $b]',
               'PARAMS', 2, 'b', blob, 'DIALECT', 2).error().contains('cannot be nested')
    env.assertEqual(ids(env, '@items:( @color:{knn} )'), ['doc:1'])
    res = env.cmd('FT.AGGREGATE', 'idx', '@items:( @color:{knn} )', 'LOAD', 1, '@__key',
                  'DIALECT', 2)
    env.assertEqual(len(res) - 1, 1)


@skip(no_json=True)
def testACursorSurvivesWritesBetweenReads(env):
    """A suspended group revalidates its numeric and tag readers after documents change under it."""
    conn = getConnectionByEnv(env)
    # A numeric terminal (the default definition) and a tag terminal, each over 'M' elements.
    create(env).ok()
    env.expect('FT.CREATE', 'tags', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.items[*]', 'AS', 'items', 'NESTED', 2,
               '$.size', 'AS', 'size', 'TAG', '$.color', 'AS', 'color', 'TAG').ok()
    for n in range(50):
        put(conn, 'doc:%d' % n, [{'color': 'c%d' % (n % 5), 'size': 'M', 'price': n}])
    for index in ['idx', 'tags']:
        res, cursor = env.cmd('FT.AGGREGATE', index, '@items:( @size:{M} )', 'LOAD', 1, '@__key',
                              'WITHCURSOR', 'COUNT', 5, 'DIALECT', 2)
        keys = [row[1] for row in res[1:]]
        reads = 0
        while cursor:
            # Grow the terminals the readers are parked on, and add new ones, past range splits.
            # Only for a few reads: the new documents match, so the cursor would never end.
            if reads < 3:
                for written in range(40):
                    n = 1000 * (reads + 1) + written + (0 if index == 'idx' else 500)
                    put(conn, 'doc:%d' % n, [{'color': 'c%d' % (n % 7), 'size': 'M', 'price': n}])
            reads += 1
            res, cursor = env.cmd('FT.CURSOR', 'READ', index, cursor)
            keys += [row[1] for row in res[1:]]
        env.assertEqual(len(keys), len(set(keys)), message=index)
        env.assertTrue(all(k.startswith('doc:') for k in keys), message=index)
        if index == 'tags':
            # A tag reader re-finds its value after the writes: nothing indexed before the cursor
            # opened is lost.
            env.assertEqual(set('doc:%d' % n for n in range(50)) - set(keys), set())
        # A numeric reader aborts once its range tree changes shape, ending its results early,
        # exactly as on a top-level NUMERIC field.


@skip(no_json=True, cluster=True)
def testGroupNamesMayBeEscapedOrSpaced(env):
    """An escaped field name opens a group, and spaces may surround its colon."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'my-items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.price', 'AS', 'price', 'NUMERIC').ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'items': [{'color': 'red', 'price': 1}]}))
    env.assertEqual(ids(env, '@my\\-items:( @color:{red} )'), ['doc:1'])
    env.assertEqual(ids(env, '@my\\-items : ( @price:[0 5] )'), ['doc:1'])


@skip(no_json=True, cluster=True)
def testUnsupportedClausesInAGroupSayWhy(env):
    """A clause a group cannot answer names the group, not a wrong field type."""
    # A TEXT field makes the query validated, which is where a range with min > max fails.
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    for query in ['@items:( ismissing(@color) )',
                  '@items:( @color:{red} the )', '@items:( @price:[1 2 3 km] )',
                  '@items:( @price:[VECTOR_RANGE 1 $b] )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error() \
            .contains('not supported on a sub-field of a NESTED group')
    env.expect('FT.SEARCH', 'idx', '@items:( @price:[5 1] )', 'DIALECT', 2).error() \
        .contains('@items.price')
    # A lexicographic range on a TAG is parsed only with unstable features on.
    before = env.cmd('CONFIG', 'GET', 'search-enable-unstable-features')[1]
    env.expect('CONFIG', 'SET', 'search-enable-unstable-features', 'yes').ok()
    try:
        env.expect('FT.SEARCH', 'idx', '@items:( @color:>{m} )', 'DIALECT', 2).error() \
            .contains('not supported on a sub-field of a NESTED group')
    finally:
        env.cmd('CONFIG', 'SET', 'search-enable-unstable-features', before)


@skip(no_json=True, cluster=True)
def testAnEmptyTagValueMatchesWhateverTheSchema(env):
    """Sub-fields index empty tag values, so `{""}` finds them, with or without other fields."""
    conn = getConnectionByEnv(env)
    for schema in [ITEMS, ['$.t', 'AS', 't', 'TEXT', *ITEMS]]:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA', *schema).ok()
        put(conn, 'doc:1', [{'color': '', 'size': 'M', 'price': 1}])
        put(conn, 'doc:2', [{'color': 'red', 'size': 'M', 'price': 1}])
        env.assertEqual(ids(env, '@items:( @color:{""} )'), ['doc:1'], message=schema[0])
        env.expect('FT.DROPINDEX', 'idx', 'DD').ok()


@skip(no_json=True, cluster=True)
def testAGroupLeavesOtherTagsCheckedForEmptyValues(env):
    """The empty values a group accepts do not exempt a top-level TAG field without INDEXEMPTY."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TAG', *ITEMS).ok()
    for query in ['@items:( @color:{""} ) @t:{""}', '@items:( @color:{red} ) @t:{""}',
                  '@t:{""} @items:( @color:{red} )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains('INDEXEMPTY')


@skip(no_json=True, cluster=True)
def testAPrefixInAGroupFollowsThePrefixSettings(env):
    """MINPREFIX and MAXPREFIXEXPANSIONS bound a prefix on a tag terminal as on a TAG field."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.material', 'AS', 'material', 'TAG').ok()
    for n, material in enumerate(['steel', 'stone', 'straw']):
        put(conn, 'doc:%d' % n, [{'color': 'red', 'material': material}])
    query = '@items:( @material:{st*} )'
    env.assertEqual(ids(env, query), ['doc:0', 'doc:1', 'doc:2'])
    min_prefix = env.cmd(config_cmd(), 'GET', 'MINPREFIX')[0][1]
    max_expansions = env.cmd(config_cmd(), 'GET', 'MAXPREFIXEXPANSIONS')[0][1]
    try:
        env.expect(config_cmd(), 'SET', 'MINPREFIX', 3).ok()
        env.assertEqual(ids(env, query), [])
        env.expect(config_cmd(), 'SET', 'MINPREFIX', 2).ok()
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', 2).ok()
        env.assertEqual(len(ids(env, query)), 2)
    finally:
        env.expect(config_cmd(), 'SET', 'MINPREFIX', min_prefix).ok()
        env.expect(config_cmd(), 'SET', 'MAXPREFIXEXPANSIONS', max_expansions).ok()


@skip(no_json=True, cluster=True)
def testTextClausesInAGroupSayWhy(env):
    """Any text clause inside a group, on a sub-field or bare, names the group."""
    create(env).ok()
    for query in ['@items:( @color:red* )', '@items:( @color:"red" )', '@items:( @color:%red% )',
                  '@items:( red* )', '@items:( "red" )', '@items:( @color:{red} ~@size:{M} )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error() \
            .contains('not supported on a sub-field of a NESTED group')


@skip(no_json=True)
def testAKnnQueryKeepsTextGroups(env):
    """Without the schema, the coordinator still reads a text group, quoted `@` included, as text."""
    import struct
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', '$.v', 'AS', 'v', 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32',
               'DIM', 2, 'DISTANCE_METRIC', 'L2', *ITEMS).ok()
    for n, text in enumerate(['hello world', 'mail jo@ex', 'goodbye']):
        conn.execute_command('JSON.SET', 'doc:%d' % n, '$', json.dumps(
            {'t': text, 'v': [float(n), 0.0], 'items': [{'color': 'red', 'size': 'M', 'price': n}]}))
    blob = struct.pack('<2f', 0.0, 0.0)
    for query, expected in [('(@t:(hello world))=>[KNN 10 @v $b]', ['doc:0']),
                            ('(@t:("jo@ex"))=>[KNN 10 @v $b]', ['doc:1']),
                            ('(@t:(mail | jo\\@ex))=>[KNN 10 @v $b]', ['doc:1']),
                            ('(@t:((hello) world))=>[KNN 10 @v $b]', ['doc:0'])]:
        res = env.cmd('FT.SEARCH', 'idx', query, 'PARAMS', 2, 'b', blob, 'NOCONTENT', 'DIALECT', 2)
        env.assertEqual(sorted(res[1:]), expected, message=query)


@skip(no_json=True, cluster=True)
def testAWalkPastTheDeadlineAnswersLikeATimeoutBeforeTheFirstRead():
    """Under ON_TIMEOUT RETURN, a group whose routing walk passes the deadline answers no results
    with the timeout warning: the walk runs before any document is read. A negated group answers
    nothing either, rather than every document the unfinished walk did not reach."""
    env = Env(moduleArgs='WORKERS 1', protocol=3)
    skipIfNoEnableAssert(env)
    policy = env.cmd('CONFIG', 'GET', 'search-on-timeout')
    sync_point = 'BeforeSpecLock'
    try:
        env.expect('CONFIG', 'SET', 'search-on-timeout', 'return').ok()
        conn = getConnectionByEnv(env)
        create(env).ok()
        # More colors than the walk enters between two reads of the clock, all of size M.
        for n in range(150):
            put(conn, f'doc:{n}', [{'color': f'c{n}', 'size': 'M', 'price': n}])

        group = '@items:( @size:{M} )'
        search = ['FT.SEARCH', 'idx', group, 'NOCONTENT', 'LIMIT', 0, 1000,
                  'DIALECT', 2, 'TIMEOUT', 50]
        negated = ['FT.SEARCH', 'idx', f'-{group}', 'NOCONTENT', 'LIMIT', 0, 1000,
                   'DIALECT', 2, 'TIMEOUT', 50]
        aggregate = ['FT.AGGREGATE', 'idx', group, 'DIALECT', 2, 'TIMEOUT', 50]
        env.assertEqual(env.cmd(*search)['total_results'], 150)
        env.assertEqual(env.cmd(*negated)['total_results'], 0)

        def past_the_deadline(query):
            """Runs `query` with the worker parked before it builds the iterators until the
            query's deadline has passed."""
            env.expect(debug_cmd(), 'SYNC_POINT', 'CLEAR').ok()
            env.expect(debug_cmd(), 'SYNC_POINT', 'ARM', sync_point).ok()
            out = []
            thread = threading.Thread(target=call_and_store, args=(env.cmd, query, out),
                                      daemon=True)
            thread.start()
            wait_for_condition(
                lambda: (env.cmd(debug_cmd(), 'SYNC_POINT', 'IS_WAITING', sync_point) == 1, {}),
                f'the worker never parked at {sync_point}', timeout=30)
            time.sleep(0.2)
            env.expect(debug_cmd(), 'SYNC_POINT', 'SIGNAL', sync_point).ok()
            thread.join(30)
            env.assertFalse(thread.is_alive())
            return out[0]

        for query in (search, negated, aggregate):
            res = past_the_deadline(query)
            env.assertEqual(res['results'], [], message=query[0] + ' ' + query[2])
            env.assertEqual(res['warning'], [TIMEOUT_WARNING], message=query[0] + ' ' + query[2])
    finally:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
        env.cmd('CONFIG', 'SET', *policy.popitem())


@skip(no_json=True, cluster=True)
def testAValueListOnOneSubFieldCountsAsOneAlternative(env):
    """The 16-alternative limit counts ORs across sub-fields: `{a|b|...}` on one is one."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'c19', 'size': 'M', 'price': 1}])
    colors = '|'.join(f'c{n}' for n in range(20))
    env.assertEqual(ids(env, '@items:( @color:{%s} )' % colors), ['doc:1'])
    # 16 alternatives are answered, 17 are not.
    sixteen = ' | '.join(f'@color:{{c{n}}} @size:{{M}}' for n in range(16))
    env.assertEqual(ids(env, '@items:( %s )' % sixteen), [])
    seventeen = ' | '.join(f'@color:{{c{n}}} @size:{{M}}' for n in range(17))
    env.expect('FT.SEARCH', 'idx', '@items:( %s )' % seventeen, 'DIALECT', 2).error() \
        .contains('NESTED group: the group expands to more than 16 alternatives')


@skip(no_json=True)
def testAGroupOnAKeySubField(env):
    """A KEY sub-field is queried like any TAG sub-field: by the member's name."""
    conn = getConnectionByEnv(env)
    create(env, *METRICS).ok()
    put_metrics(conn, 'doc:1', {'revenue': 1500, 'headcount': 10})
    put_metrics(conn, 'doc:2', {'revenue': 10, 'headcount': 1500})
    env.assertEqual(ids(env, '@metrics:( @label:{revenue} @value:[(1000 +inf] )'), ['doc:1'])
    env.assertEqual(ids(env, '@metrics:( @label:{head*} @value:[1000 +inf] )'), ['doc:2'])
    env.assertEqual(ids(env, '@metrics:( @value:[1000 +inf] )'), ['doc:1', 'doc:2'])
    env.assertEqual(ids(env, '-@metrics:( @label:{revenue} @value:[(1000 +inf] )'), ['doc:2'])


# GC: a deleted document's postings leave its terminals, and a terminal left without postings
# is dropped, under either GC policy.

# A second NESTED field over the same elements, ending on a tag terminal.
PARTS = ['$.items[*]', 'AS', 'parts', 'NESTED', 2,
         '$.color', 'AS', 'pcolor', 'TAG', '$.size', 'AS', 'psize', 'TAG']


def gc_env(policy):
    """A server of its own, collecting under `policy` on demand only."""
    if policy == 'THREAD':
        env = Env(moduleArgs='GC_POLICY THREAD',
                  redisConfigFile=thread_gc_conf(clean_threshold=0), freshEnv=True)
    else:
        env = Env(moduleArgs='GC_POLICY FORK FORK_GC_CLEAN_THRESHOLD 0', freshEnv=True)
    return env


def terminals(env, idx, field):
    for a in index_info(env, idx)['attributes']:
        a = to_dict(a)
        if a['attribute'] == field:
            return a['terminals']


def assert_matches_fresh(env, queries):
    """`idx` holds what an index built from scratch over the same documents holds: terminals,
    records and blocks, and the same results for each of `queries`. Postings memory is left
    out: GC rewrites blocks into buffers sized to fit, where indexing leaves room to grow."""
    env.expect('FT.CREATE', 'fresh', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *ITEMS, *PARTS).ok()
    waitForIndex(env, 'fresh')
    for field in ['items', 'parts']:
        env.assertEqual(terminals(env, 'idx', field), terminals(env, 'fresh', field),
                        message=field)
    collected, fresh = index_info(env, 'idx'), index_info(env, 'fresh')
    for stat in ['num_records', 'total_inverted_index_blocks']:
        env.assertEqual(collected[stat], fresh[stat], message=stat)
    for query in queries:
        env.assertEqual(ids(env, query), sorted(
            env.cmd('FT.SEARCH', 'fresh', query, 'NOCONTENT', 'LIMIT', 0, 1000,
                    'DIALECT', 2)[1:]), message=query)
    env.expect('FT.DROPINDEX', 'fresh').ok()


GC_QUERIES = ['@items:( @color:{blue} @price:[100 200] )', '@items:( @size:{S} )',
              '@parts:( @pcolor:{red} )', '@parts:( -@psize:{M} )']


def gc_collects_deleted_elements(policy):
    """Deleted documents leave no postings, and the terminals they alone used are dropped."""
    env = gc_env(policy)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *ITEMS, *PARTS).ok()
    for n in range(40):
        # Colors only even documents hold, so deleting those empties their terminals.
        color = ['red', 'blue', 'green'][n % 3] if n % 2 else 'gone%d' % n
        put(conn, 'doc:%d' % n, [{'color': color, 'size': 'SML'[n % 3], 'price': n},
                                 {'color': 'blue', 'size': 'M', 'price': 100 + n}])
    for n in range(0, 40, 2):
        conn.execute_command('DEL', 'doc:%d' % n)
    before = terminals(env, 'idx', 'items'), terminals(env, 'idx', 'parts')
    forceInvokeGC(env, 'idx')

    env.assertLess(terminals(env, 'idx', 'items'), before[0], message='items')
    env.assertLess(terminals(env, 'idx', 'parts'), before[1], message='parts')
    assert_matches_fresh(env, GC_QUERIES)
    env.assertEqual(ids(env, '@items:( @color:{gone0} )'), [])

    # With every document gone, nothing is left of the postings: the memory and blocks they
    # were counted with are all given back.
    for n in range(1, 40, 2):
        conn.execute_command('DEL', 'doc:%d' % n)
    forceInvokeGC(env, 'idx')
    env.expect('FT.CREATE', 'empty', 'ON', 'JSON', 'PREFIX', 1, 'none:', 'SCHEMA',
               *ITEMS, *PARTS).ok()
    collected, empty = index_info(env, 'idx'), index_info(env, 'empty')
    for stat in ['num_records', 'inverted_sz_mb', 'total_inverted_index_blocks']:
        env.assertEqual(collected[stat], empty[stat], message=stat)
    env.assertEqual(terminals(env, 'idx', 'items'), 0)
    env.assertEqual(terminals(env, 'idx', 'parts'), 0)


def gc_collects_updated_elements(policy):
    """An update leaves the replaced elements' postings behind until GC collects them."""
    env = gc_env(policy)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *ITEMS, *PARTS).ok()
    for n in range(30):
        put(conn, 'doc:%d' % n, [{'color': 'old%d' % n, 'size': 'S', 'price': n}])
    # Twice, so the second round's garbage sits next to the first's postings.
    for rnd in range(2):
        for n in range(30):
            put(conn, 'doc:%d' % n, [{'color': 'red', 'size': 'SML'[(n + rnd) % 3],
                                      'price': n + 100 * rnd}])
        forceInvokeGC(env, 'idx')
    env.assertEqual(ids(env, '@items:( @color:{old3} )'), [])
    assert_matches_fresh(env, ['@items:( @color:{red} @size:{M} )', '@parts:( @psize:{L} )',
                               '@items:( @price:[0 50] )'])


@skip(no_json=True, cluster=True)
def testForkGCCollectsNestedTerminals():
    """Fork GC: see `gc_collects_deleted_elements`."""
    gc_collects_deleted_elements('FORK')


@skip(no_json=True, cluster=True)
def testThreadGCCollectsNestedTerminals():
    """Thread GC: see `gc_collects_deleted_elements`."""
    gc_collects_deleted_elements('THREAD')


@skip(no_json=True, cluster=True)
def testForkGCCollectsUpdatedNestedElements():
    """Fork GC: see `gc_collects_updated_elements`."""
    gc_collects_updated_elements('FORK')


@skip(no_json=True, cluster=True)
def testThreadGCCollectsUpdatedNestedElements():
    """Thread GC: see `gc_collects_updated_elements`."""
    gc_collects_updated_elements('THREAD')


def read_cursor(env, res, cursor):
    """The rows a cursor returns, the first batch `res` included, until it is exhausted."""
    rows = len(res) - 1
    while cursor:
        res, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
        rows += len(res) - 1
    return rows


def a_cursor_survives_gc_dropping_terminals(policy):
    """A cursor parked across a GC reads on from the terminals that remain, while the GC drops
    others it holds iterators on. Deleted documents are never returned either way; that the
    dropped terminals' iterators stop reading them shows under a sanitizer, as a use-after-free
    otherwise."""
    env = gc_env(policy)
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               *ITEMS, *PARTS).ok()
    # Both reach a red terminal and a blue one.
    for query, field in [('@items:( @size:{L} )', 'items'), ('@parts:( @psize:{L} )', 'parts')]:
        for n in range(20):
            put(conn, 'doc:%d' % n, [{'color': 'red', 'size': 'L', 'price': n}])
        for n in range(20, 30):
            put(conn, 'doc:%d' % n, [{'color': 'blue', 'size': 'L', 'price': n}])

        # GC drops the blue terminal under the cursor: every red document is still read.
        res, cursor = env.cmd('FT.AGGREGATE', 'idx', query, 'LOAD', 1, '@__key',
                              'WITHCURSOR', 'COUNT', 1, 'DIALECT', 2)
        before = terminals(env, 'idx', field)
        for n in range(20, 30):
            conn.execute_command('DEL', 'doc:%d' % n)
        forceInvokeGC(env, 'idx')
        env.assertEqual(terminals(env, 'idx', field), before - 1, message=query)
        env.assertEqual(read_cursor(env, res, cursor), 20, message=query)

        # GC drops every terminal under the cursor: it ends without reading them.
        res, cursor = env.cmd('FT.AGGREGATE', 'idx', query, 'LOAD', 1, '@__key',
                              'WITHCURSOR', 'COUNT', 1, 'DIALECT', 2)
        for n in range(20):
            conn.execute_command('DEL', 'doc:%d' % n)
        forceInvokeGC(env, 'idx')
        env.assertEqual(terminals(env, 'idx', field), 0, message=query)
        env.assertEqual(read_cursor(env, res, cursor), 1, message=query)


@skip(no_json=True, cluster=True)
def testForkGCKeepsACursorOnTheTerminalsLeft():
    """Fork GC: see `a_cursor_survives_gc_dropping_terminals`."""
    a_cursor_survives_gc_dropping_terminals('FORK')


@skip(no_json=True, cluster=True)
def testThreadGCKeepsACursorOnTheTerminalsLeft():
    """Thread GC: see `a_cursor_survives_gc_dropping_terminals`."""
    a_cursor_survives_gc_dropping_terminals('THREAD')


# `$yield_value_as` on a whole group: the value of an element that matched the whole group.

@skip(no_json=True)
@with_unstable_features
def testAGroupYieldsTheValueOfAnElementThatMatchedIt(env):
    """`$yield_value_as` on a group with a NUMERIC terminal yields the number of an element that matched the
    whole group, never one of an element that matched only part of it."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:a', [{'color': 'red', 'size': 's', 'price': 12.5},
                        {'color': 'blue', 'size': 's', 'price': 10},
                        {'color': 'red', 'size': 'l', 'price': 14},
                        {'color': 'red', 'size': 's', 'price': 200}])
    put(conn, 'doc:b', [{'color': 'red', 'size': 's', 'price': 17},
                        {'color': 'red', 'size': 's', 'price': 18}])
    group = '@items:( @color:{red} @size:{s} @price:[10 20] )'
    aliased = group + ' => {$yield_value_as: amount}'

    def rows(query):
        res = env.cmd('FT.AGGREGATE', 'idx', query, 'SORTBY', 2, '@amount', 'ASC',
                      'APPLY', '@amount * 2', 'AS', 'twice', 'DIALECT', 2)
        return [(float(to_dict(row)['amount']), float(to_dict(row)['twice'])) for row in res[1:]]

    result = rows(aliased)
    env.assertEqual(len(result), 2)
    env.assertEqual(result[0], (12.5, 25))
    # Either of doc:b's matching elements.
    env.assertContains(result[1], [(17, 34), (18, 36)])
    env.expect('FT.SEARCH', 'idx', aliased, 'RETURN', 1, 'amount', 'SORTBY', 'amount', 'ASC',
               'LIMIT', 0, 1, 'DIALECT', 2).equal([2, 'doc:a', ['amount', '12.5']])
    # A group that matches nothing still names the alias, and yields no rows.
    env.assertEqual(rows(aliased.replace('{red}', '{green}')), [])

    # Replacing and deleting documents changes what is yielded.
    put(conn, 'doc:a', [{'color': 'red', 'size': 's', 'price': 16}])
    conn.execute_command('DEL', 'doc:b')
    env.assertEqual(rows(aliased), [(16, 32)])


@skip(no_json=True, cluster=True)
@with_unstable_features
def testExplainShowsTheAliasOfAGroup(env):
    create(env).ok()
    res = env.cmd('FT.EXPLAIN', 'idx', '@items:( @color:{red} @price:[10 20] ) => {$yield_value_as: amount}',
                  'DIALECT', 2)
    env.assertContains('} => {$yield_value_as: amount}', res)


@skip(no_json=True, cluster=True)
@with_unstable_features
def testAsIsRejectedWhereAGroupHasNoValueToYield(env):
    """`$yield_value_as` goes on a whole group with a NUMERIC terminal, outside any negation."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 's', 'price': 1}])
    group = '@items:( @color:{red} @price:[0 20] )'
    for query, message in [
            ('-' + group + ' => {$yield_value_as: amount}', 'negation'),
            ('@items:( @color:{red} @price:[0 20] => {$yield_value_as: amount} )', 'whole NESTED group'),
            ('@items:( @color:{red} => {$yield_value_as: c} @price:[0 20] )', 'whole NESTED group')]:
        env.expect('FT.AGGREGATE', 'idx', query, 'DIALECT', 2).error().contains(message)

    env.expect('FT.CREATE', 'tags', 'ON', 'JSON', 'PREFIX', 1, 'tag:', 'SCHEMA',
               '$.items[*]', 'AS', 'items', 'NESTED', 2,
               '$.color', 'AS', 'color', 'TAG', '$.size', 'AS', 'size', 'TAG').ok()
    env.expect('FT.AGGREGATE', 'tags', '@items:( @color:{red} ) => {$yield_value_as: value}',
               'DIALECT', 2).error().contains('NUMERIC last sub-field')


@skip(no_json=True)
def testTheBracketShorthandIsTheGroup(env):
    """Each shorthand answers what the group it stands for answers."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 20},
                        {'color': 'blue', 'size': 'L', 'price': 5}])
    put(conn, 'doc:2', [{'color': 'red', 'size': 'L', 'price': 5},
                        {'color': 'blue', 'size': 'M', 'price': 20}])
    put(conn, 'doc:3', [{'color': 'red', 'size': 'M', 'price': 50}])
    put(conn, 'doc:4', [{'color': '2024', 'size': 'M', 'price': 1}])
    for shorthand, group in [
            ('@items[red][M]:[-inf (30]', '@items:( @color:{red} @size:{M} @price:[-inf (30] )'),
            ('@items[red][M]:[0 +inf]', '@items:( @color:{red} @size:{M} @price:[0 +inf] )'),
            ('@items[blue][L]:[5]', '@items:( @color:{blue} @size:{L} @price:[5 5] )'),
            ('@items[RED][m]:[0 100]', '@items:( @color:{RED} @size:{m} @price:[0 100] )'),
            ('@items[2024][M]:[0 10]', '@items:( @color:{2024} @size:{M} @price:[0 10] )'),
            ('-@items[red][M]:[0 30]', '-@items:( @color:{red} @size:{M} @price:[0 30] )'),
            ('@items[red][M]:[0 30] | @items[red][L]:[0 10]',
             '@items:( @color:{red} @size:{M} @price:[0 30] ) | '
             '@items:( @color:{red} @size:{L} @price:[0 10] )')]:
        env.assertEqual(ids(env, shorthand), ids(env, group), message=shorthand)
    env.assertEqual(ids(env, '@items[red][M]:[-inf (30]'), ['doc:1'])
    env.assertEqual(ids(env, '@items[$c][$s]:[$lo $hi]', 'PARAMS', 8, 'c', 'red', 's', 'M',
                        'lo', 10, 'hi', 60), ['doc:1', 'doc:3'])


@skip(no_json=True)
def testTheBracketShorthandOnAKeySubField(env):
    conn = getConnectionByEnv(env)
    create(env, *METRICS).ok()
    put_metrics(conn, 'doc:1', {'revenue_fy2024': 2_000_000_000, 'headcount': 10})
    put_metrics(conn, 'doc:2', {'revenue_fy2024': 10, 'headcount': 2_000_000_000})
    env.assertEqual(ids(env, '@metrics[revenue_fy2024]:[(1000000000 +inf]'), ['doc:1'])
    env.assertEqual(ids(env, '@metrics[headcount]:[(1000000000 +inf]'), ['doc:2'])


@skip(no_json=True, cluster=True)
def testExplainShowsTheShorthandAsItsGroup(env):
    create(env).ok()
    shorthand = env.cmd('FT.EXPLAIN', 'idx', '@items[red][M]:[0 30]', 'DIALECT', 2)
    group = env.cmd('FT.EXPLAIN', 'idx', '@items:( @color:{red} @size:{M} @price:[0 30] )',
                    'DIALECT', 2)
    env.assertEqual(shorthand, group)


@skip(no_json=True, cluster=True)
def testBadBracketShorthandsAreRejected(env):
    create(env, *ITEMS, '$.name', 'AS', 'name', 'TAG').ok()
    env.expect('FT.CREATE', 'tags', 'ON', 'JSON', 'PREFIX', 1, 'tag:', 'SCHEMA',
               '$.items[*]', 'AS', 'items', 'NESTED', 2,
               '$.color', 'AS', 'color', 'TAG', '$.size', 'AS', 'size', 'TAG').ok()
    for index, query, message in [
            ('idx', '@items[red]:[0 30]', 'one value per routing level'),
            ('idx', '@items[red][M][S]:[0 30]', 'one value per routing level'),
            ('idx', '@items[a][b][c][d]:[0 30]', 'at most 3 values'),
            ('idx', '@name[red]:[0 30]', 'needs a NESTED field'),
            ('tags', '@items[red]:[0 30]', 'last sub-field is NUMERIC'),
            ('idx', '@items:( @color[red]:[0 30] )', 'inside a NESTED group'),
            ('idx', '@items[red blue][M]:[0 30]', 'Syntax error'),
            ('idx', '@items[][M]:[0 30]', 'Syntax error')]:
        env.expect('FT.SEARCH', index, query, 'DIALECT', 2).error().contains(message)


@skip(no_json=True)
def testTooManyBracketsAreRejectedWithoutTheSchema(env):
    """A query mentioning KNN is parsed on the coordinator without the schema. The bracket count
    is bounded there too, past the 255 a sub-field index holds."""
    create(env).ok()
    for count in [4, 256, 300]:
        query = '@items' + '[KNN]' * count + ':[0 30]'
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains('at most 3 values')
        env.expect('FT.AGGREGATE', 'idx', query, 'DIALECT', 2).error().contains('at most 3 values')


@skip(no_json=True, cluster=True)
@with_unstable_features
def testAsOnTheBracketShorthand(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 20},
                        {'color': 'red', 'size': 'L', 'price': 25}])
    res = env.cmd('FT.AGGREGATE', 'idx', '@items[red][M]:[0 30] => {$yield_value_as: p}',
                  'SORTBY', 2, '@p', 'ASC', 'DIALECT', 2)
    env.assertEqual([float(to_dict(row)['p']) for row in res[1:]], [20])
