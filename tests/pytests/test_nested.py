# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Flow tests for NESTED fields: schema, indexing, persistence. Queries come with the read side."""

import functools
import json

from common import *

GATE_ERROR = 'NESTED is unavailable when `ENABLE_UNSTABLE_FEATURES` is off'
TIMEOUT_WARNING = 'Timeout limit was reached'

# `$.items[*] AS items NESTED 3 ... INDEX 3 color size price`.
ITEMS = ['$.items[*]', 'AS', 'items', 'NESTED', 3,
         '$.color', 'AS', 'color', 'TAG',
         '$.size', 'AS', 'size', 'TAG',
         '$.price', 'AS', 'price', 'NUMERIC',
         'INDEX', 3, 'color', 'size', 'price']


def create(env, *nested):
    return env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
                      *(nested or ITEMS))


def put(conn, key, items):
    conn.execute_command('JSON.SET', key, '$', json.dumps({'items': items}))


def nested_attribute(env):
    attribute = [to_dict(a) for a in index_info(env)['attributes']
                 if to_dict(a)['type'] == 'NESTED']
    return attribute[0]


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
        env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *ITEMS).error().contains(GATE_ERROR)
    finally:
        restore()


@skip(cluster=True)
def testAFieldNamedNestedKeepsItsMeaningWithTheFlagOff(env):
    # `NOSTEM` stays an option of `title`, and `nested` is a TEXT field, as before NESTED existed.
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'NOSTEM', 'nested', 'TEXT').ok()
        # A NOSTEM attribute ends in a bare flag, so read the name by position, not with to_dict.
        names = [a[a.index('attribute') + 1] for a in index_info(env)['attributes']]
        env.assertEqual(names, ['title', 'nested'])
    finally:
        restore()


@skip(no_json=True, cluster=True)
@unstable_features
def testNestedEndsTheOptionsOfThePreviousFieldWithTheFlagOn(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT', 'NOSTEM',
               '$.items[*]', 'NESTED', 2, '$.c', 'AS', 'c', 'TAG', '$.p', 'AS', 'p', 'NUMERIC',
               'INDEX', 2, 'c', 'p').ok()
    types = [a[a.index('type') + 1] for a in index_info(env)['attributes']]
    env.assertEqual(types, ['TEXT', 'NESTED'])


@skip(no_json=True, cluster=True)
@unstable_features
def testInfoShowsTheDefinition(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC', 'RANGE', 0, 1000,
           'INDEX', 3, 'color', 'size', 'price').ok()

    attribute = nested_attribute(env)
    env.assertEqual(attribute['identifier'], '$.items[*]')
    env.assertEqual(attribute['attribute'], 'items')
    env.assertEqual(attribute['index'], ['color', 'size', 'price'])
    env.assertEqual(attribute['terminals'], 0)
    color, size, price = [to_dict(s) for s in attribute['sub_fields']]
    env.assertEqual((color['identifier'], color['type'], color['case_sensitive']),
                    ('$.color', 'TAG', 'true'))
    env.assertEqual((size['type'], 'case_sensitive' in size), ('TAG', False))
    env.assertEqual((float(price['range_min']), float(price['range_max'])), (0.0, 1000.0))


@skip(no_json=True, cluster=True)
@unstable_features
def testInvalidDefinitionsAreRejected(env):

    def sub(path, name, *rest):
        return [path, 'AS', name, *rest]

    cases = [
        ('only JSON indexes', None, 'supported only on JSON indexes'),
        # Both fail before the first sub-field has a name, which once freed a garbage pointer.
        ('a first sub-field without AS',
         ['NESTED', 2, '$.a'], 'expected `<path> AS <name>`'),
        ('a sub-field count with nothing after it',
         ['NESTED', 1], 'expected `<path> AS <name>`'),
        ('an empty sub-field name',
         ['NESTED', 2, *sub('$.c', '', 'TAG'), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'c', 'p'], 'both non-empty'),
        ('a sub-field count of zero',
         ['NESTED', 0, 'INDEX', 0], 'number of sub-fields'),
        ('too many sub-fields',
         ['NESTED', 5], 'number of sub-fields'),
        ('a path not relative to the element',
         ['NESTED', 2, *sub('color', 'color', 'TAG'), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'color', 'p'], 'relative to the element'),
        ('an unsupported sub-field type',
         ['NESTED', 2, *sub('$.c', 'c', 'TEXT'), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'c', 'p'], 'must be TAG or NUMERIC'),
        ('a duplicate sub-field',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.d', 'c', 'NUMERIC'),
          'INDEX', 2, 'c', 'c'], 'duplicate sub-field'),
        ('a missing INDEX',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.p', 'p', 'NUMERIC')],
         'expected `INDEX'),
        ('an INDEX leaving a sub-field out',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 1, 'p'], 'every sub-field exactly once'),
        ('an INDEX naming an unknown sub-field',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'c', 'x'], 'unknown sub-field'),
        ('a single sub-field',
         ['NESTED', 1, *sub('$.p', 'p', 'NUMERIC'), 'INDEX', 1, 'p'],
         'at least one routing sub-field'),
        ('a NUMERIC routing level',
         ['NESTED', 2, *sub('$.y', 'y', 'NUMERIC'), *sub('$.c', 'c', 'TAG'),
          'INDEX', 2, 'y', 'c'], 'NUMERIC sub-field `y` must be last in INDEX'),
        # Not an option: it reads as the next sub-field's path, which has no `AS`.
        ('BUCKETS',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.p', 'p', 'NUMERIC', 'BUCKETS', 2, 0, 1),
          'INDEX', 2, 'c', 'p'], 'expected `INDEX'),
        ('MAXCARD, until garbage collection frees stale values',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG', 'MAXCARD', 2), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'c', 'p'], 'MAXCARD (on `c`) is not supported yet'),
        ('RANGE on a TAG sub-field',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG', 'RANGE', 0, 1), *sub('$.p', 'p', 'NUMERIC'),
          'INDEX', 2, 'c', 'p'], 'expected `<path> AS <name>`'),
        ('an inverted RANGE',
         ['NESTED', 2, *sub('$.c', 'c', 'TAG'), *sub('$.p', 'p', 'NUMERIC', 'RANGE', 5, 1),
          'INDEX', 2, 'c', 'p'], 'the first not greater than the second'),
    ]
    for name, definition, error in cases:
        if definition is None:
            env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 'items', *ITEMS[3:]) \
                .error().contains(error)
        else:
            create(env, '$.items[*]', 'AS', 'items', *definition).error().contains(error)
        env.expect('FT._LIST').equal([])


@skip(no_json=True, cluster=True)
@unstable_features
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
@unstable_features
def testAnArrayPathIndexesEveryElement(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items', 'AS', 'items', *ITEMS[3:]).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1},
                        {'color': 'red', 'size': 'L', 'price': 2}])
    env.assertEqual(nested_attribute(env)['terminals'], 2)


@skip(no_json=True, cluster=True)
@unstable_features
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
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testTagValuesAreCaseFoldedUnlessCaseSensitive(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.material', 'AS', 'material', 'TAG', 'CASESENSITIVE',
           'INDEX', 2, 'color', 'material').ok()
    put(conn, 'doc:1', [{'color': 'Red', 'material': 'Steel'},
                        {'color': 'RED', 'material': 'steel'}])
    # One color after folding, so one terminal; its two materials stay distinct.
    env.assertEqual(nested_attribute(env)['terminals'], 1)
    env.assertEqual(int(index_info(env)['num_records']), 2)


@skip(no_json=True, cluster=True)
@unstable_features
def testBooleanTagValuesAreIndexedAsText(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.in_stock', 'AS', 'in_stock', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC',
           'INDEX', 2, 'in_stock', 'price').ok()
    put(conn, 'doc:1', [{'in_stock': True, 'price': 1}, {'in_stock': False, 'price': 2},
                        {'in_stock': 'true', 'price': 3}])
    # true and "true" are one value: two terminals.
    env.assertEqual(nested_attribute(env)['terminals'], 2)
    env.assertEqual(int(errors(env)['indexing failures']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testIndexingAddsToTheInvertedSize(env):
    conn = getConnectionByEnv(env)
    create(env).ok()
    before = float(index_info(env)['inverted_sz_mb'])
    for n in range(200):
        put(conn, f'doc:{n}', [{'color': 'red', 'size': 'M', 'price': n}])
    env.assertGreater(float(index_info(env)['inverted_sz_mb']), before)


@skip(no_json=True, cluster=True)
@unstable_features
def testInvalidValuesRejectTheWholeDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC', 'RANGE', 0, 100,
           'INDEX', 2, 'color', 'price').ok()
    cases = [
        ('an element that is not an object', [1], 'elements must be objects'),
        ('a TAG sub-field holding a number', [{'color': 5, 'price': 1}], 'must hold a string'),
        ('a NUMERIC sub-field holding a string', [{'color': 'red', 'price': 'x'}],
         'must hold a number'),
        ('a value outside RANGE', [{'color': 'red', 'price': 500}], 'outside its RANGE'),
        ('a NUMERIC sub-field holding an array', [{'color': 'red', 'price': [1, 2]}],
         'must hold a number'),
        ('a NUL byte in a routing tag', [{'color': 'r\u0000d', 'price': 1}],
         'must not contain a NUL byte'),
    ]
    for n, (name, items, error) in enumerate(cases, start=1):
        # A valid element first: the whole document is rejected, not just the bad element.
        put(conn, f'doc:{n}', [{'color': 'ok', 'price': 1}, *items])
        env.assertEqual(int(errors(env)['indexing failures']), n, message=name)
        env.assertContains(error, errors(env)['last indexing error'], message=name)
    env.assertEqual(nested_attribute(env)['terminals'], 0)
    env.assertEqual(int(index_info(env)['num_docs']), 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testASubFieldWithSeveralValuesRejectsTheDocument(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.tags[*]', 'AS', 'tag', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC',
           'INDEX', 2, 'tag', 'price').ok()
    put(conn, 'doc:1', [{'tags': ['a', 'b'], 'price': 1}])
    env.assertContains('has several values in one element', errors(env)['last indexing error'])
    env.assertEqual(nested_attribute(env)['terminals'], 0)


@skip(no_json=True, cluster=True)
@unstable_features
def testARejectedDocumentHasNoneOfItsFieldsIndexed(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT',
               '$.items[*]', 'AS', 'items', 'NESTED', 2,
               '$.color', 'AS', 'color', 'TAG',
               '$.price', 'AS', 'price', 'NUMERIC', 'RANGE', 0, 100,
               'INDEX', 2, 'color', 'price').ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'t': 'hello', 'items': [{'color': 'red', 'price': 1}, {'color': 'red', 'price': 500}]}))
    env.assertContains('outside its RANGE', errors(env)['last indexing error'])
    env.assertEqual(nested_attribute(env)['terminals'], 0)
    # Rejected whole: its TEXT field is not indexed either.
    env.assertEqual(int(index_info(env)['num_docs']), 0)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([0])


# `terminals` is a per-shard count, so the comparison below holds on one shard only.
@skip(no_json=True, cluster=True)
@unstable_features
def testReloadKeepsTheDefinitionAndReindexes(env):
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', 'CASESENSITIVE',
           '$.size', 'AS', 'size', 'TAG',
           '$.price', 'AS', 'price', 'NUMERIC', 'RANGE', 0, 1000,
           'INDEX', 3, 'color', 'size', 'price').ok()
    for n in range(10):
        put(conn, f'doc:{n}', [{'color': f'c{n % 3}', 'size': f's{n % 4}', 'price': n}])
    before = nested_attribute(env)

    for _ in env.reloadingIterator():
        waitForIndex(env)
        env.assertEqual(nested_attribute(env), before)


@skip(no_json=True, cluster=True)
@unstable_features
def testAlterAddsANestedFieldAndIndexesExistingDocuments(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT').ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', *ITEMS).ok()
    waitForIndex(env)
    env.assertEqual(nested_attribute(env)['terminals'], 1)


@skip(no_json=True, cluster=True)
@unstable_features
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
@unstable_features
def testObfuscatedInfoHidesSubFieldNames(env):
    create(env).ok()
    info = to_dict(env.cmd(debug_cmd(), 'INFO', OBFUSCATED_IDX)[0])
    nested = [to_dict(a) for a in info['attributes'] if to_dict(a)['type'] == 'NESTED'][0]
    sub_fields = [to_dict(s) for s in nested['sub_fields']]
    # Named by the field's position and the sub-field's, never like a top-level `Field@<n>`.
    env.assertEqual([s['attribute'] for s in sub_fields], ['Field@0.0', 'Field@0.1', 'Field@0.2'])
    env.assertEqual([s['identifier'] for s in sub_fields],
                    ['FieldPath@0.0', 'FieldPath@0.1', 'FieldPath@0.2'])
    env.assertEqual(nested['index'], ['Field@0.0', 'Field@0.1', 'Field@0.2'])


@skip(no_json=True, cluster=True)
@unstable_features
def testSubFieldNamesAreEscapedInInfo(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.c', 'AS', 'a\r\nb', 'TAG', '$.p', 'AS', 'p', 'NUMERIC',
           'INDEX', 2, 'a\r\nb', 'p').ok()
    # The reply still parses, and the name does not inject a line of its own.
    names = [to_dict(s)['attribute'] for s in nested_attribute(env)['sub_fields']]
    env.assertEqual(len(names), 2)
    env.assertNotContains('\r\n', names[0])


def schema_fingerprint(env, idx='idx'):
    con = env.getConnection()
    con.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    return dict(con.execute_command('_FT._LIST', 'WITHCLUSTERSTATE')[3])[idx]


@skip(no_json=True, cluster=True)
@unstable_features
def testSchemaFingerprintCoversTheNestedDefinition(env):
    variants = [
        ITEMS,
        # Another INDEX order.
        ITEMS[:-3] + ['size', 'color', 'price'],
        # Another sub-field path.
        ITEMS[:5] + ['$.colour'] + ITEMS[6:],
        # An option on a sub-field.
        ITEMS[:17] + ['RANGE', 0, 10] + ITEMS[17:],
    ]
    fingerprints = set()
    for variant in variants:
        create(env, *variant).ok()
        fingerprints.add(schema_fingerprint(env))
        env.expect('FT.DROPINDEX', 'idx').ok()
    env.assertEqual(len(fingerprints), len(variants))


@skip(no_json=True, cluster=True)
@unstable_features
def testLoadRejectsAnInvalidDefinition(env):
    # `_FT._RESTOREIFNX SCHEMA` runs the RDB loader on a payload, for internal clients only.
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    # Two-letter names keep every string short and its bytes easy to find in the dump.
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.qa', 'AS', 'qa', 'TAG', '$.qb', 'AS', 'qb', 'NUMERIC', 'INDEX', 2, 'qa', 'qb').ok()
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
    env.expect('FT.DROPINDEX', 'idx').ok()

    def restore(payload):
        return env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, payload)

    # Module values are written as an opcode, 2 for an unsigned and 4 for a double, then the
    # value. After `qb`'s path: its type, CASESENSITIVE, MAXCARD and RANGE flag, two RANGE
    # doubles, then the level count and the levels.
    UINT = b'\x02'
    qb_path = dump.index(b'$.qb\x00')
    levels = qb_path + len(b'$.qb\x00') + 4 * 2 + 2 * 9
    env.assertEqual(dump[levels:levels + 6], UINT + b'\x02' + UINT + b'\x00' + UINT + b'\x01')

    def replace(old, new, at=None):
        at = dump.index(old) if at is None else at
        env.assertEqual(len(old), len(new))
        return dump[:at] + new + dump[at + len(old):]

    corruptions = [
        ('a NUL inside a path', replace(b'$.qa\x00', b'$\x00qa\x00')),
        ('a duplicate name', replace(b'\x03qb\x00', b'\x03qa\x00')),
        ('a sub-field type other than TAG or NUMERIC',
         replace(b'$.qb\x00' + UINT + b'\x02', b'$.qb\x00' + UINT + b'\x04')),
        ('MAXCARD', replace(b'$.qa\x00' + UINT + b'\x08' + UINT + b'\x00' + UINT + b'\x00',
                            b'$.qa\x00' + UINT + b'\x08' + UINT + b'\x00' + UINT + b'\x05')),
        ('a level listed twice', replace(UINT + b'\x01', UINT + b'\x00', at=levels + 4)),
    ]
    for name, payload in corruptions:
        restore(payload).error().contains('Failed to deserialize schema')
        env.assertEqual(env.cmd('FT._LIST'), [], message=name)
    # Every proper prefix fails too, wherever the cut falls in the definition.
    for cut in range(len(dump)):
        restore(dump[:cut]).error().contains('Failed to deserialize schema')
    env.assertEqual(env.cmd('FT._LIST'), [])

    # The untouched dump restores the definition.
    restore(dump).ok()
    env.assertEqual(nested_attribute(env)['index'], ['qa', 'qb'])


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
@unstable_features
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
@unstable_features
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
        # Every color listed, then a size: one key range per color.
        ('@items:( @color:{red|blue|green} @size:{M} @price:[0 10] )', ['doc:1', 'doc:2']),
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
        # An OR across alternatives: one element a red M, or one element green.
        ('@items:( @color:{red} @size:{M} | @color:{green} )', ['doc:1', 'doc:3']),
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
@unstable_features
def testAConditionOnALaterLevelAloneIsRejected(env):
    """The key orders the levels as INDEX does, so a group that constrains a level while leaving
    an earlier one open would read every element of the field: it is rejected, saying how to
    express it. Lists, prefixes and negations on the leading level are key ranges and stay."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    for query in ['@items:( @size:{M} )', '@items:( @size:{M} @price:[0 10] )',
                  '@items:( @color:{red} @size:{M} | @size:{L} )', '@items:( -@size:{M} )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error() \
            .contains('a condition on `size` needs a condition on `color`') \
            .contains('Put the constrained attribute first in INDEX, or combine the attributes '
                      'into one TAG')
    env.assertEqual(ids(env, '@items:( -@color:{red} @size:{M} )'), ['doc:2'])
    env.assertEqual(ids(env, '@items:( @color:{re*|bl*} @size:{L} )'), ['doc:1', 'doc:2'])


@skip(no_json=True, cluster=True)
@unstable_features
def testAGroupComposesWithTopLevelFields(env):
    """A group intersects and unions with clauses on other fields, and takes PARAMS."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    for n, (key, items) in enumerate(PAIRED.items()):
        conn.execute_command('JSON.SET', key, '$', json.dumps({'t': f'word{n}', 'items': items}))
    env.assertEqual(ids(env, '@t:word0 @items:( @color:{red} )'), ['doc:1'])
    env.assertEqual(ids(env, '@t:word1 | @items:( @color:{red} @size:{M} )'), ['doc:1', 'doc:2'])
    env.assertEqual(ids(env, '@items:( @color:{red|blue} @size:{$s} @price:[$lo $hi] )',
                        'PARAMS', 6, 's', 'L', 'lo', 40, 'hi', 60), ['doc:1', 'doc:2'])


@skip(no_json=True, cluster=True)
@unstable_features
def testTagValuesInAGroupAreCaseFoldedLikeTheSubField(env):
    """A query value is folded unless its sub-field is CASESENSITIVE, as at indexing."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 3,
           '$.color', 'AS', 'color', 'TAG', '$.size', 'AS', 'size', 'TAG', 'CASESENSITIVE',
           '$.price', 'AS', 'price', 'NUMERIC', 'INDEX', 3, 'color', 'size', 'price').ok()
    put(conn, 'doc:1', [{'color': 'Red', 'size': 'Xl', 'price': 1}])
    env.assertEqual(ids(env, '@items:( @color:{RED} @size:{Xl} )'), ['doc:1'])
    env.assertEqual(ids(env, '@items:( @color:{red} @size:{XL} )'), [])


@skip(no_json=True, cluster=True)
@unstable_features
def testATagTerminal(env):
    """With a TAG last in INDEX, values, negations and prefixes apply to the terminal."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.material', 'AS', 'material', 'TAG',
           'INDEX', 2, 'color', 'material').ok()
    put(conn, 'doc:1', [{'color': 'red', 'material': 'steel'}, {'color': 'blue', 'material': 'wood'}])
    put(conn, 'doc:2', [{'color': 'red', 'material': 'wood'}, {'color': 'red', 'material': 'stone'}])
    cases = [
        ('@items:( @color:{red} @material:{wood} )', ['doc:2']),
        ('@items:( @color:{red|blue} @material:{steel|stone} )', ['doc:1', 'doc:2']),
        ('@items:( @color:{blue} )', ['doc:1']),
        ('@items:( @color:{red} -@material:{steel} )', ['doc:2']),
        ('@items:( @color:{red} @material:{st*} )', ['doc:1', 'doc:2']),
        ('@items:( @color:{blue} @material:{st*} )', []),
    ]
    for query, expected in cases:
        env.assertEqual(ids(env, query), expected, message=query)


@skip(no_json=True, cluster=True)
@unstable_features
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
        ('@items:( @color:{*ed} )', 'supported inside a NESTED group'),
        ('@items:( -@color:{re*} )', 'prefix cannot be negated'),
        ('@items:( @items:( @color:{red} ) )', 'cannot be nested'),
        # Five ORs of two: 32 alternatives.
        ('@items:( ' + ' '.join('(@color:{%s} | @size:{%s})' % (v, v) for v in 'abcde') + ' )',
         'more than 16 alternatives'),
    ]
    for query, error in cases:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains(error)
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
@unstable_features
def testExplainShowsTheGroup(env):
    """FT.EXPLAIN shows the group and names its sub-fields `@items.<sub-field>`."""
    create(env).ok()
    explain = env.cmd('FT.EXPLAIN', 'idx', '@items:( @color:{red} @price:[1 2] )', 'DIALECT', 2)
    env.assertEqual(explain, EXPLAINED_GROUP)


# A cluster reply holds one profile per shard, each over that shard's documents.
@skip(no_json=True, cluster=True)
@unstable_features
def testProfileShowsTheGroup(env):
    """FT.PROFILE shows the numeric leaf iterator over the tuple tree the group reads."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    for key, items in PAIRED.items():
        put(conn, key, items)
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')
    res = env.cmd('FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '@items:( @color:{red} )', 'NOCONTENT',
                  'DIALECT', 2)
    # [1] profile -> [1] shards -> [0] the only shard -> the iterators profile, key and value.
    profile = to_dict(res[1][1][0][3])
    # Few enough records for one leaf, which the union hands back alone.
    env.assertEqual(profile['Type'], 'NUMERIC')


@skip(no_json=True, cluster=True)
@unstable_features
def testAnUpdatedDocumentMatchesOnlyItsNewElements(env):
    """Replacing or deleting a document drops its old elements from every group."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    put(conn, 'doc:1', [{'color': 'blue', 'size': 'M', 'price': 1}])
    env.assertEqual(ids(env, '@items:( @color:{red} )'), [])
    env.assertEqual(ids(env, '@items:( @color:{blue} )'), ['doc:1'])
    conn.execute_command('DEL', 'doc:1')
    env.assertEqual(ids(env, '@items:( @color:{blue} )'), [])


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
@unstable_features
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
            # Distributing the ORs may go past the limit, put a prefix and a negation on one
            # level, which no walk expresses, or leave the color open under a size condition,
            # which the index orders after it; nothing to compare then.
            if 'alternatives' in str(err) or 'prefix cannot be negated' in str(err) \
                    or 'Put the constrained attribute first' in str(err):
                continue
            raise
        expected = sorted(k for k, items in docs.items() if any(pred(e) for e in items))
        env.assertEqual(sorted(res[1:]), expected, message=query)
        checked += 1


@skip(no_json=True, cluster=True)
@unstable_features
def testGroupsRequireUnstableFeatures(env):
    """With the flag off, `@items:( … )` is the text group it always was, so it fails to parse."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    put(conn, 'doc:1', [{'color': 'red', 'size': 'M', 'price': 1}])
    restore = set_unstable_features(env, False)
    try:
        env.expect('FT.SEARCH', 'idx', '@items:( @color:{red} )', 'DIALECT', 2).error() \
            .contains('Syntax error')
    finally:
        restore()
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:1'])


@skip(no_json=True)
@unstable_features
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
@unstable_features
def testACursorSurvivesWritesBetweenReads(env):
    """A suspended group revalidates its numeric and tag readers after documents change under it."""
    conn = getConnectionByEnv(env)
    # A numeric terminal (the default definition) and a tag terminal, each over 'M' elements.
    create(env).ok()
    env.expect('FT.CREATE', 'tags', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.items[*]', 'AS', 'items', 'NESTED', 2,
               '$.size', 'AS', 'size', 'TAG', '$.color', 'AS', 'color', 'TAG',
               'INDEX', 2, 'size', 'color').ok()
    for n in range(50):
        put(conn, 'doc:%d' % n, [{'color': 'c%d' % (n % 5), 'size': 'M', 'price': n}])
    # Every element: any of the colors under idx, which orders color first, size M under tags.
    every = {'idx': '@items:( @color:{%s} )' % '|'.join('c%d' % c for c in range(7)),
             'tags': '@items:( @size:{M} )'}
    for index in ['idx', 'tags']:
        res, cursor = env.cmd('FT.AGGREGATE', index, every[index], 'LOAD', 1, '@__key',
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
@unstable_features
def testGroupNamesMayBeEscapedOrSpaced(env):
    """An escaped field name opens a group, and spaces may surround its colon."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'my-items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.price', 'AS', 'price', 'NUMERIC',
           'INDEX', 2, 'color', 'price').ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(
        {'items': [{'color': 'red', 'price': 1}]}))
    env.assertEqual(ids(env, '@my\\-items:( @color:{red} )'), ['doc:1'])
    env.assertEqual(ids(env, '@my\\-items : ( @price:[0 5] )'), ['doc:1'])


@skip(no_json=True, cluster=True)
@unstable_features
def testUnsupportedClausesInAGroupSayWhy(env):
    """A clause a group cannot answer names the group, not a wrong field type."""
    # A TEXT field makes the query validated, which is where a range with min > max fails.
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TEXT', *ITEMS).ok()
    for query in ['@items:( @color:>{m} )', '@items:( ismissing(@color) )',
                  '@items:( @color:{red} the )', '@items:( @price:[1 2 3 km] )',
                  '@items:( @price:[VECTOR_RANGE 1 $b] )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error() \
            .contains('not supported on a sub-field of a NESTED group')
    env.expect('FT.SEARCH', 'idx', '@items:( @price:[5 1] )', 'DIALECT', 2).error() \
        .contains('@items.price')


@skip(no_json=True, cluster=True)
@unstable_features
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
@unstable_features
def testAGroupLeavesOtherTagsCheckedForEmptyValues(env):
    """The empty values a group accepts do not exempt a top-level TAG field without INDEXEMPTY."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
               '$.t', 'AS', 't', 'TAG', *ITEMS).ok()
    for query in ['@items:( @color:{""} ) @t:{""}', '@items:( @color:{red} ) @t:{""}',
                  '@t:{""} @items:( @color:{red} )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error().contains('INDEXEMPTY')


@skip(no_json=True, cluster=True)
@unstable_features
def testAPrefixInAGroupFollowsThePrefixSettings(env):
    """MINPREFIX and MAXPREFIXEXPANSIONS bound a prefix on a tag terminal as on a TAG field."""
    conn = getConnectionByEnv(env)
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2,
           '$.color', 'AS', 'color', 'TAG', '$.material', 'AS', 'material', 'TAG',
           'INDEX', 2, 'color', 'material').ok()
    for n, material in enumerate(['steel', 'stone', 'straw']):
        put(conn, 'doc:%d' % n, [{'color': 'red', 'material': material}])
    query = '@items:( @color:{red} @material:{st*} )'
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
@unstable_features
def testTextClausesInAGroupSayWhy(env):
    """Any text clause inside a group, on a sub-field or bare, names the group."""
    create(env).ok()
    for query in ['@items:( @color:red* )', '@items:( @color:"red" )', '@items:( @color:%red% )',
                  '@items:( red* )', '@items:( "red" )', '@items:( @color:{red} ~@size:{M} )']:
        env.expect('FT.SEARCH', 'idx', query, 'DIALECT', 2).error() \
            .contains('not supported on a sub-field of a NESTED group')


@skip(no_json=True)
@unstable_features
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
def testAGroupPastTheDeadlineAnswersLikeANumericRange():
    """Under ON_TIMEOUT RETURN, a group whose deadline passes before the first read stops where a
    NUMERIC range clause over the same documents stops, with the same warning: the group only plans
    key ranges before reading, and reads them through the same leaf iterators and union."""
    env = Env(moduleArgs='WORKERS 1', protocol=3)
    skipIfNoEnableAssert(env)
    # RESP3, for the warning: `set_unstable_features` reads the RESP2 reply of CONFIG GET.
    unstable = env.cmd('CONFIG', 'GET', 'search-enable-unstable-features')
    policy = env.cmd('CONFIG', 'GET', 'search-on-timeout')
    sync_point = 'BeforeSpecLock'
    try:
        env.expect('CONFIG', 'SET', 'search-enable-unstable-features', 'yes').ok()
        env.expect('CONFIG', 'SET', 'search-on-timeout', 'return').ok()
        conn = getConnectionByEnv(env)
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', 1, 'doc:', 'SCHEMA',
                   '$.n', 'AS', 'n', 'NUMERIC', *ITEMS).ok()
        for n in range(150):
            conn.execute_command('JSON.SET', f'doc:{n}', '$', json.dumps(
                {'n': 1, 'items': [{'color': 'red', 'size': 'M', 'price': n}]}))

        def queries(clause):
            return (['FT.SEARCH', 'idx', clause, 'NOCONTENT', 'LIMIT', 0, 1000,
                     'DIALECT', 2, 'TIMEOUT', 50],
                    ['FT.SEARCH', 'idx', f'-{clause}', 'NOCONTENT', 'LIMIT', 0, 1000,
                     'DIALECT', 2, 'TIMEOUT', 50],
                    ['FT.AGGREGATE', 'idx', clause, 'DIALECT', 2, 'TIMEOUT', 50])
        group = queries('@items:( @color:{red} )')
        numeric = queries('@n:[1 1]')
        env.assertEqual(env.cmd(*group[0])['total_results'], 150)
        env.assertEqual(env.cmd(*group[1])['total_results'], 0)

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

        for in_group, in_numeric in zip(group, numeric):
            got, expected = past_the_deadline(in_group), past_the_deadline(in_numeric)
            message = in_group[0] + ' ' + in_group[2]
            env.assertEqual(len(got['results']), len(expected['results']), message=message)
            env.assertLess(len(got['results']), 150, message=message)
            env.assertEqual(got.get('warning', []), expected.get('warning', []), message=message)
    finally:
        env.cmd(debug_cmd(), 'SYNC_POINT', 'CLEAR')
        env.cmd('CONFIG', 'SET', *policy.popitem())
        env.cmd('CONFIG', 'SET', *unstable.popitem())


@skip(no_json=True, cluster=True)
@unstable_features
def testCrossPeriodCountAndRankedPageMatchWideFields(env):
    """Independent groups can select different rows. Rank eligible parents by a third metric."""
    common = ['$.id', 'AS', 'id', 'NUMERIC', 'SORTABLE',
              '$.region', 'AS', 'region', 'TAG', '$.rank', 'AS', 'rank', 'NUMERIC', 'SORTABLE']
    env.expect('FT.CREATE', 'wide', 'ON', 'JSON', 'PREFIX', 1, 'meter:', 'SCHEMA', *common,
               '$.current', 'AS', 'current', 'NUMERIC',
               '$.previous', 'AS', 'previous', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'tuples', 'ON', 'JSON', 'PREFIX', 1, 'meter:', 'SCHEMA', *common,
               '$.observations[*]', 'AS', 'obs', 'NESTED', 3,
               '$.name', 'AS', 'name', 'TAG', '$.period', 'AS', 'period', 'TAG',
               '$.value', 'AS', 'value', 'NUMERIC', 'INDEX', 3, 'name', 'period', 'value').ok()
    conn = getConnectionByEnv(env)
    matched = []
    ranked = []
    for i in range(180):
        current, previous, rank = i % 11, i % 7, i % 5
        observations = [{'name': 'flow', 'period': 'now', 'value': current},
                        {'name': 'flow', 'period': 'prior', 'value': previous},
                        # These high values must never qualify a flow predicate.
                        {'name': 'noise', 'period': 'now', 'value': 99},
                        {'name': 'noise', 'period': 'prior', 'value': 99}]
        doc = {'id': i, 'current': current, 'previous': previous, 'observations': observations,
               'region': 'west' if i % 3 else 'east'}
        # The query sorts by the projected value of a third metric; some documents lack it.
        if i % 9 != 1:
            doc['rank'] = rank
            observations.append({'name': 'quality', 'period': 'latest', 'value': rank})
        conn.execute_command('JSON.SET', f'meter:{i}', '$', json.dumps(doc))
        if doc['region'] == 'west' and current >= 3 and previous > 1:
            matched.append(i)
            if 'rank' in doc:
                ranked.append((-rank, i))

    page = [i for _, i in sorted(ranked)][3:13]
    for index, query in [
        ('wide', '@region:{west} @current:[3 +inf] @previous:[(1 +inf]'),
        ('tuples', '@region:{west} @obs:(@name:{flow} @period:{now} @value:[3 +inf]) '
                   '@obs:(@name:{flow} @period:{prior} @value:[(1 +inf])'),
    ]:
        waitForIndex(env, index)
        env.expect('FT.SEARCH', index, query, 'WITHCOUNT', 'LIMIT', 0, 0, 'DIALECT', 2) \
            .equal([len(matched)])
        # Explicit missing-sort policy. Exact page count and a stable tie-breaker are observable.
        reply = env.cmd('FT.AGGREGATE', index, query + ' @rank:[-inf +inf]', 'WITHCOUNT',
                        'LOAD', 1, '@id', 'SORTBY', 4, '@rank', 'DESC', '@id', 'ASC',
                        'LIMIT', 3, 10, 'DIALECT', 2)
        env.assertEqual(reply[0], len(ranked))
        env.assertEqual([int(to_dict(row)['id']) for row in reply[1:]], page)


@skip(no_json=True, cluster=True)
@unstable_features
def testGroupAliasLoadsOneMatchingObservation(env):
    create(env).ok()
    conn = getConnectionByEnv(env)
    def item(color, size, price):
        return dict(color=color, size=size, price=price)
    put(conn, 'doc:1', [item('red', 's', 0), item('red', 'l', 12), item('blue', 'l', 2)])
    put(conn, 'doc:2', [item('red', 'l', 27), item('red', 'l', 27), item('red', 'l', 25)])
    put(conn, 'doc:3', [item('red', 's', 15), item('blue', 'l', 16)])
    put(conn, 'doc:4', [item('red', 'l', 7), item('blue', 'l', 99)])
    group = '@items:(@color:{red} @size:{l} @price:[10 30]) => {$as: matched}'
    rows = [to_dict(row) for row in env.cmd('FT.AGGREGATE', 'idx', group, 'LOAD', 1, '@__key',
                                            'SORTBY', 2, '@matched', 'ASC', 'DIALECT', 2)[1:]]
    env.assertEqual([r['__key'] for r in rows], ['doc:1', 'doc:2'])
    env.assertEqual(float(rows[0]['matched']), 12)
    env.assertContains(float(rows[1]['matched']), [25, 27])
    # A second group in the intersection may match a different observation.
    both = group + ' @items:(@color:{blue}) => {$as: independent}'
    env.expect('FT.AGGREGATE', 'idx', both, 'DIALECT', 2).equal([1, ['matched', '12', 'independent', '2']])
    optional = group + ' ~(@items:(@color:{blue}) => {$as: independent})'
    rows = [to_dict(row) for row in env.cmd('FT.AGGREGATE', 'idx', optional,
                                            'SORTBY', 2, '@matched', 'ASC', 'DIALECT', 2)[1:]]
    env.assertEqual([row.get('independent') for row in rows], ['2', None])
    union = '@items:((@color:{blue} @price:[2 2]) | (@color:{red} @price:[25 25])) => {$as: v}'
    result = env.cmd('FT.AGGREGATE', 'idx', union, 'SORTBY', 2, '@v', 'ASC', 'DIALECT', 2)
    env.assertEqual([to_dict(row)['v'] for row in result[1:]], ['2', '25'])
    env.expect('FT.EXPLAIN', 'idx', group, 'DIALECT', 2).contains('=> {$as: matched}')
    env.expect('FT.AGGREGATE', 'idx', '-(' + group + ')', 'DIALECT', 2).error().contains('negation')
    env.expect('FT.AGGREGATE', 'idx', '@items:(@price:[0 10] => {$as: wrong})',
               'DIALECT', 2).error().contains('whole NESTED group')
    # No hits still reserves the alias for the downstream sorter.
    env.expect('FT.AGGREGATE', 'idx', '@items:(@color:{missing}) => {$as: absent}',
               'SORTBY', 2, '@absent', 'ASC', 'DIALECT', 2).equal([0])


@skip(no_json=True, cluster=True)
@unstable_features
def testTagTerminalGroupRejectsValueAlias(env):
    create(env, '$.items[*]', 'AS', 'items', 'NESTED', 2, '$.color', 'AS', 'color', 'TAG',
           '$.size', 'AS', 'size', 'TAG', 'INDEX', 2, 'color', 'size').ok()
    for command in ['FT.EXPLAIN', 'FT.AGGREGATE']:
        env.expect(command, 'idx', '@items:(@color:{red}) => {$as: v}', 'DIALECT', 2) \
            .error().contains('requires a NUMERIC terminal')


@skip(no_json=True, cluster=True)
@unstable_features
def testGroupAliasCursorKeepsValuesAligned(env):
    create(env).ok()
    conn = getConnectionByEnv(env)
    for i in range(12):
        put(conn, f'doc:{i}', [dict(color='red', size='s', price=i)])
    query = '@items:(@color:{red}) => {$as: v}'
    response, cursor = env.cmd('FT.AGGREGATE', 'idx', query, 'LOAD', 1, '@__key',
                               'WITHCURSOR', 'COUNT', 2, 'DIALECT', 2)
    rows = [to_dict(row) for row in response[1:]]
    env.assertTrue(cursor != 0)
    conn.execute_command('DEL', 'doc:11')
    while cursor:
        response, cursor = env.cmd('FT.CURSOR', 'READ', 'idx', cursor)
        rows.extend(to_dict(row) for row in response[1:])
    env.assertEqual({row['__key']: int(row['v']) for row in rows},
                    {f'doc:{i}': i for i in range(11)})
    profile = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', query, 'SORTBY', 2,
                      '@v', 'ASC', 'LIMIT', 0, 20, 'DIALECT', 2)
    env.assertEqual([int(to_dict(row)['v']) for row in profile[0][1:]], list(range(11)))


def iterator_types(node):
    """The `Type` of every iterator in a profile subtree, whatever its depth."""
    types = []
    if isinstance(node, list):
        for i, item in enumerate(node):
            if item == 'Type' and i + 1 < len(node):
                types.append(node[i + 1])
            elif isinstance(item, list):
                types.extend(iterator_types(item))
    return types


def profiled_iterators(env, command, query, *args):
    """The iterators profile of `query`, once the server has survived printing it."""
    res = env.cmd('FT.PROFILE', 'idx', command, 'QUERY', query, *args, 'DIALECT', 2)
    env.assertTrue(env.isUp())
    # [1] profile -> [1] shards -> [0] the only shard -> the iterators profile, key and value.
    return res[1][1][0][3]


def profile_every_command(env, query, *args):
    for command, extra in [('SEARCH', ('NOCONTENT',)), ('AGGREGATE', ('GROUPBY', 0, 'REDUCE',
                                                                      'COUNT', 0, 'AS', 'n'))]:
        yield command, profiled_iterators(env, command, query, *extra, *args)


@skip(no_json=True, cluster=True)
@unstable_features
def testProfilePrintsGroupsOfEveryShape(env):
    """FT.PROFILE prints the iterators of a group, from one leaf to a union of many, rather
    than aborting the server."""
    conn = getConnectionByEnv(env)
    create(env).ok()
    # Enough distinct values under one path for the range tree to split into several leaves.
    for i in range(600):
        put(conn, f'doc:{i}', [dict(color='red', size='M', price=i),
                               dict(color='blue', size='L', price=i)])
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')

    # (a) A narrow range is read from a single leaf, which the union hands back alone.
    for _, profile in profile_every_command(env, '@items:( @color:{red} @size:{M} @price:[3 4] )'):
        env.assertEqual(iterator_types(profile), ['NUMERIC'])

    # (b) A wide range spans several leaves, unioned under the group.
    for command, profile in profile_every_command(env, '@items:( @color:{red} @price:[-inf +inf] )'):
        types = iterator_types(profile)
        env.assertEqual(types[0], 'UNION', message=command)
        env.assertEqual(to_dict(profile)['Query type'], 'NESTED', message=command)
        env.assertGreater(len(types), 2, message=command)
        env.assertEqual(set(types[1:]), {'NUMERIC'}, message=command)

    # (c) A list of values and a prefix each resolve to several key ranges.
    for query in ['@items:( @color:{red|blue} @price:[0 5] )', '@items:( @color:{re*|bl*} @price:[0 5] )']:
        for command, profile in profile_every_command(env, query):
            types = iterator_types(profile)
            env.assertEqual(types[0], 'UNION', message=query + command)
            env.assertEqual(set(types[1:]), {'NUMERIC'}, message=query + command)
            env.assertGreaterEqual(len(types), 3, message=query + command)

    # (d) The alias on the group does not change what is printed.
    for _, profile in profile_every_command(env, '@items:( @color:{red} @price:[-inf +inf] ) => {$as: x}'):
        env.assertEqual(iterator_types(profile)[0], 'UNION')

    # A group nested in a query that profiles the other iterators too.
    for _, profile in profile_every_command(env, '@items:( @color:{red} @price:[-inf +inf] ) -@items:( @color:{blue} @price:[0 1] )'):
        env.assertContains('NOT', iterator_types(profile))
