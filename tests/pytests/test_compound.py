# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for COMPOUND fields: schema, indexing, persistence. Queries come with the read side."""

import json

from common import *

# `$.items[*] AS items COMPOUND 3 ...`: routes on color, then size, to a price terminal.
ITEMS = ['$.items[*]', 'AS', 'items', 'COMPOUND', 3,
         '$.color', 'AS', 'color', 'TAG',
         '$.size', 'AS', 'size', 'TAG',
         '$.price', 'AS', 'price', 'NUMERIC']

# `$.metrics AS metrics COMPOUND 2 KEY AS label TAG $ AS value NUMERIC`: one element per member.
METRICS = ['$.metrics', 'AS', 'metrics', 'COMPOUND', 2,
           'KEY', 'AS', 'label', 'TAG',
           '$', 'AS', 'value', 'NUMERIC']


def create(env, *compound):
    return env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
                      *(compound or ITEMS))


def put(conn, key, items):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'items': items}))


def put_metrics(conn, key, metrics):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'metrics': metrics}))


def compound_attribute(env):
    attribute = [to_dict(a) for a in index_info(env)['attributes']
                 if to_dict(a)['type'] == 'COMPOUND']
    return attribute[0]


def sub_fields(env):
    return [to_dict(s) for s in compound_attribute(env)['sub_fields']]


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
def testAFieldNamedCompoundIsAnOrdinaryField(env):
    # `compound` followed by a type is a field name, and `NOSTEM` stays an option of `title`.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'NOSTEM', 'compound', 'TEXT').ok()
    # A NOSTEM attribute ends in a bare flag, so read the name by position, not with to_dict.
    names = [a[a.index('attribute') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(names, ['title', 'compound'])


@skip(no_json=True, cluster=True)
def testCompoundEndsTheOptionsOfThePreviousField(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT', 'NOSTEM',
               '$.items[*]', 'COMPOUND', 2, '$.c', 'AS', 'c', 'TAG', '$.p', 'AS', 'p', 'NUMERIC',
               '$.u', 'AS', 'u', 'TAG').ok()
    types = [a[a.index('type') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(types, ['TEXT', 'COMPOUND', 'TAG'])


@skip(no_json=True, cluster=True)
def testInfoShowsTheDefinition(env):
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()

    attribute = compound_attribute(env)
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
        ['COMPOUND', 2, '$.c', 'AS', 'c', 'TAG', '$.m', 'AS', 'm', 'TAG'],
        # Three routing levels, the most, and a NUMERIC terminal.
        ['COMPOUND', 4, '$.a', 'AS', 'a', 'TAG', '$.b', 'AS', 'b', 'TAG', '$.c', 'AS', 'c', 'TAG',
         '$.p', 'AS', 'p', 'NUMERIC'],
        # KEY on a routing level other than the first, and lower-case keywords.
        ['compound', 3, '$.a', 'as', 'a', 'tag', 'key', 'as', 'k', 'tag', '$.p', 'as', 'p',
         'numeric'],
        # KEY as the terminal.
        ['COMPOUND', 2, '$.c', 'AS', 'c', 'TAG', 'KEY', 'AS', 'k', 'TAG', 'CASESENSITIVE'],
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
        ('a first sub-field without AS', ['COMPOUND', 2, '$.a'], 'expected `<path> AS <name>`'),
        ('a sub-field count with nothing after it', ['COMPOUND', 2],
         'expected `<path> AS <name>`'),
        ('an empty sub-field name', ['COMPOUND', 2, *sub('$.c', '', 'TAG'), *num],
         'expected `<path> AS <name>`'),
        ('no sub-field count', ['COMPOUND', 'x'], 'number of sub-fields, between 2 and 4'),
        ('a single sub-field', ['COMPOUND', 1, *num], 'number of sub-fields, between 2 and 4'),
        ('too many sub-fields', ['COMPOUND', 5], 'number of sub-fields, between 2 and 4'),
        ('a path not relative to the element', ['COMPOUND', 2, *sub('color', 'c', 'TAG'), *num],
         'the path of sub-field `c` must start with `$`'),
        ('an unsupported sub-field type', ['COMPOUND', 2, *sub('$.c', 'c', 'TEXT'), *num],
         'sub-field `c` must be TAG or NUMERIC'),
        ('a duplicate sub-field', ['COMPOUND', 2, *tag, *sub('$.d', 'c', 'NUMERIC')],
         'duplicate sub-field `c`'),
        ('a NUMERIC routing level', ['COMPOUND', 2, *sub('$.y', 'y', 'NUMERIC'), *tag],
         'NUMERIC sub-field `y` must be listed last'),
        ('two NUMERIC sub-fields', ['COMPOUND', 3, *tag, *sub('$.y', 'y', 'NUMERIC'), *num],
         'NUMERIC sub-field `y` must be listed last'),
        ('CASESENSITIVE on NUMERIC', ['COMPOUND', 2, *tag, *num, 'CASESENSITIVE'],
         'CASESENSITIVE applies to TAG sub-fields, not `p`'),
        ('two KEY sub-fields',
         ['COMPOUND', 3, *sub('KEY', 'a', 'TAG'), *sub('KEY', 'b', 'TAG'), *num],
         'at most one sub-field can be KEY'),
        ('a NUMERIC KEY', ['COMPOUND', 2, *tag, *sub('KEY', 'k', 'NUMERIC')],
         'the KEY sub-field `k` must be TAG'),
        ('an option of TAG fields on a sub-field',
         ['COMPOUND', 2, *tag, 'SEPARATOR', ',', *num], 'sub-field `c` does not take `SEPARATOR`'),
        ('CASESENSITIVE twice', ['COMPOUND', 2, *tag, 'CASESENSITIVE', 'CASESENSITIVE', *num],
         'sub-field `c` does not take `CASESENSITIVE`'),
        ('SORTABLE after the last sub-field', ['COMPOUND', 2, *tag, *num, 'SORTABLE'],
         'sub-field `p` does not take `SORTABLE`'),
        ('NOINDEX after the last sub-field', ['COMPOUND', 2, *tag, *num, 'NOINDEX'],
         'sub-field `p` does not take `NOINDEX`'),
        # Not an option: it reads as the next sub-field's path, which has no `AS`.
        ('MAXCARD', ['COMPOUND', 2, *tag, 'MAXCARD', 2, *num], 'expected `<path> AS <name>`'),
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
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', '$.items[*]', 'AS', 'items', 'COMPOUND', 1,
               '$.p', 'AS', 'p', 'NUMERIC').error().contains('Bad COMPOUND definition')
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
    env.assertEqual(compound_attribute(env)['terminals'], 2)
    env.assertEqual(int(info['num_records']), 3)
    env.assertEqual(int(info['num_docs']), 2)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testSubFieldsRouteInTheOrderListed(env):
    conn = getConnectionByEnv(env)
    # The same sub-fields as ITEMS, listed size first.
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 3,
           '$.size', 'AS', 'size', 'TAG',
           '$.color', 'AS', 'color', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1},
                        {'color': 'blue', 'size': 'M', 'price': 2}])
    env.assertEqual([s['attribute'] for s in sub_fields(env)], ['size', 'color', 'price'])
    env.assertEqual(compound_attribute(env)['terminals'], 2)


@skip(no_json=True, cluster=True)
def testATagTerminalIndexesEachValue(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.material', 'AS', 'material', 'TAG').ok()
    put(conn, 'doc:1', [{'color': 'red', 'material': 'steel'},
                        {'color': 'red', 'material': 'wood'},
                        {'color': 'blue', 'material': 'steel'}])
    env.assertEqual(compound_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 3)


@skip(no_json=True, cluster=True)
def testAnArrayPathOrASingleObjectIndexesItsElements(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items', 'AS', 'items', *ITEMS[3:]).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1},
                        {'color': 'red', 'size': 'L', 'price': 2}])
    env.assertEqual(compound_attribute(env)['terminals'], 2)
    # A single object, not in an array, is one element.
    conn.execute_command('JSON.SET', 'doc:2', '$',
                         json.dumps({'items': {'color': 'blue', 'size': 'S', 'price': 3}}))
    env.assertEqual(compound_attribute(env)['terminals'], 3)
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
    env.assertEqual(compound_attribute(env)['terminals'], 1)
    env.assertEqual(int(index_info(env)['num_records']), 1)
    env.assertEqual(int(index_info(env)['num_docs']), 1)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testTagValuesAreCaseFoldedUnlessCaseSensitive(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.material', 'AS', 'material', 'TAG', 'CASESENSITIVE').ok()
    put(conn, 'doc:1', [{'color': 'Red', 'material': 'Steel'},
                        {'color': 'RED', 'material': 'steel'}])
    # One color after folding, so one terminal; its two materials stay distinct.
    env.assertEqual(compound_attribute(env)['terminals'], 1)
    env.assertEqual(int(index_info(env)['num_records']), 2)


@skip(no_json=True, cluster=True)
def testBooleanAndEmptyTagValuesAreIndexed(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
           '$.in_stock', 'AS', 'in_stock', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'in_stock': True, 'price': 1}, {'in_stock': False, 'price': 2},
                        {'in_stock': 'true', 'price': 3}, {'in_stock': '', 'price': 4}])
    # true and "true" are one value; "" is a value of its own: three terminals.
    env.assertEqual(compound_attribute(env)['terminals'], 3)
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
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    cases = [
        ('an element that is not an object', [1], 'COMPOUND field elements must be objects'),
        ('a TAG sub-field holding a number', [{'color': 5, 'price': 1}],
         'COMPOUND TAG sub-field `color` must hold a string or a boolean'),
        ('a NUMERIC sub-field holding a string', [{'color': 'red', 'price': 'x'}],
         'COMPOUND NUMERIC sub-field `price` must hold a number'),
        ('a NUMERIC sub-field holding an array', [{'color': 'red', 'price': [1, 2]}],
         'COMPOUND NUMERIC sub-field `price` must hold a number'),
        ('a NUL byte in a routing tag', [{'color': 'r\u0000d', 'price': 1}],
         'COMPOUND TAG sub-field `color` must not contain a NUL byte'),
    ]
    for n, (name, items, error) in enumerate(cases, start=1):
        # A valid element first: the whole document is rejected, not just the bad element.
        put(conn, f'doc:{n}', [{'color': 'ok', 'price': 1}, *items])
        env.assertEqual(int(errors(env)['indexing failures']), n, message=name)
        env.assertContains(error, errors(env)['last indexing error'], message=name)
    env.assertEqual(compound_attribute(env)['terminals'], 0)
    env.assertEqual(int(index_info(env)['num_docs']), 0)


@skip(no_json=True, cluster=True)
def testASubFieldWithSeveralValuesRejectsTheDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
           '$.tags[*]', 'AS', 'tag', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    put(conn, 'doc:1', [{'tags': ['a', 'b'], 'price': 1}])
    env.assertContains('COMPOUND sub-field `tag` has several values in one element',
                       errors(env)['last indexing error'])
    env.assertEqual(compound_attribute(env)['terminals'], 0)


@skip(no_json=True, cluster=True)
def testARejectedDocumentHasNoneOfItsFieldsIndexed(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'t': 'hello', 'items': [{'color': 'red', 'size': 'M', 'price': 1},
                                 {'color': 'red', 'size': 'M', 'price': 'x'}]}))
    env.assertContains('must hold a number', errors(env)['last indexing error'])
    env.assertEqual(compound_attribute(env)['terminals'], 0)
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
    env.assertEqual(compound_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 4)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testKeyMembersMissingASubFieldAreSkipped(env):
    conn = getConnectionByEnv(env)
    create(env, '$.metrics', 'AS', 'metrics', 'COMPOUND', 2,
           'KEY', 'AS', 'label', 'TAG',
           '$.value', 'AS', 'value', 'NUMERIC').ok()
    put_metrics(conn, 'doc:1', {'a': {'value': 1}, 'b': {'other': 2}, 'c': None, 'd': {'value': 3},
                                '': {'value': 4}})
    # `b` and `c` have no value; the empty member name is a value like any other.
    env.assertEqual(compound_attribute(env)['terminals'], 3)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
def testKeyRejectsAPathThatIsNotAnObject(env):
    conn = getConnectionByEnv(env)
    create(env, *METRICS).ok()
    for n, metrics in enumerate([[{'a': 1}], 5, 'x'], start=1):
        put_metrics(conn, f'doc:{n}', metrics)
        env.assertEqual(int(errors(env)['indexing failures']), n)
        env.assertContains('COMPOUND field with a KEY sub-field must select objects',
                           errors(env)['last indexing error'])
    # A null path, like a missing one, leaves the document without elements.
    put_metrics(conn, 'doc:9', None)
    env.assertEqual(int(errors(env)['indexing failures']), 3)
    env.assertEqual(int(index_info(env)['num_docs']), 1)


@skip(no_json=True, cluster=True)
def testKeyCanBeTheTerminal(env):
    conn = getConnectionByEnv(env)
    create(env, '$.regions[*]', 'AS', 'regions', 'COMPOUND', 2,
           '$.country', 'AS', 'country', 'TAG',
           'KEY', 'AS', 'city', 'TAG').ok()
    # Each region is an object whose members are its cities.
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps({'regions': [
        {'paris': {'country': 'fr'}, 'lyon': {'country': 'fr'}},
        {'rome': {'country': 'it'}}]}))
    env.assertEqual(compound_attribute(env)['terminals'], 2)
    env.assertEqual(int(index_info(env)['num_records']), 3)


# `terminals` is a per-shard count, so the comparison below holds on one shard only.
@skip(no_json=True, cluster=True)
def testReloadKeepsTheDefinitionAndReindexes(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'keyed', 'ON', 'JSON', 'PREFIX', 1, 'm:', 'SCHEMA', *METRICS).ok()
    for n in range(10):
        put(conn, f'doc:{n}', [{'color': f'c{n % 3}', 'size': f's{n % 4}', 'price': n}])
        put_metrics(conn, f'm:{n}', {f'k{n % 5}': n})
    before = compound_attribute(env)
    keyed_before = to_dict(index_info(env, 'keyed')['attributes'][0])

    for _ in env.reloadingIterator():
        waitForIndex(env)
        waitForIndex(env, 'keyed')
        env.assertEqual(compound_attribute(env), before)
        env.assertEqual(to_dict(index_info(env, 'keyed')['attributes'][0]), keyed_before)


@skip(no_json=True, cluster=True)
def testAlterAddsACompoundFieldAndIndexesExistingDocuments(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT').ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *ITEMS).ok()
    waitForIndex(env)
    env.assertEqual(compound_attribute(env)['terminals'], 1)


@skip(no_json=True, cluster=True)
def testQueriesOnACompoundFieldDoNotReadItAsAnotherType(env):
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
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 3,
           '$.color', 'AS', 'color', 'TAG',
           'KEY', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC').ok()
    info = to_dict(env.cmd(debug_cmd(), 'INFO', OBFUSCATED_IDX)[0])
    compound = [to_dict(a) for a in info['attributes'] if to_dict(a)['type'] == 'COMPOUND'][0]
    subs = [to_dict(s) for s in compound['sub_fields']]
    # Named by the field's position and the sub-field's, never like a top-level `Field@<n>`.
    env.assertEqual([s['attribute'] for s in subs], ['Field@0.0', 'Field@0.1', 'Field@0.2'])
    # `KEY` is a keyword, not user data.
    env.assertEqual([s['identifier'] for s in subs], ['FieldPath@0.0', 'KEY', 'FieldPath@0.2'])


@skip(no_json=True, cluster=True)
def testSubFieldNamesAreEscapedInInfo(env):
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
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
def testSchemaFingerprintCoversTheCompoundDefinition(env):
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
    create(env, '$.items[*]', 'AS', 'items', 'COMPOUND', 2,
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
