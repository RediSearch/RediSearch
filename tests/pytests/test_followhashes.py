# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import unittest
from includes import *
from common import *
from time import sleep
from RLTest import Env

def testSyntax1(env):
    conn = getConnectionByEnv(env)
    env.expect('ft.create', 'idx',
               'ONfoo*',
               'SCHEMA', 'foo', 'text').error().contains('Unknown argument `ONfoo*`')

    env.expect('ft.create', 'idx2',
               'LANGUAGE', 'eng'
               'SCHEMA', 'foo', 'text').equal('SEARCH_ADD_ARGS Invalid language')

    env.expect('ft.create', 'idx2',
               'SCORE', '1.0'
               'SCHEMA', 'foo', 'text').error().contains('Unknown argument `foo`')

    env.expect('ft.create', 'idx2',
               'PAYLOAD_FIELD', 'awfw'
               'SCHEMA', 'foo', 'text').error().contains('Unknown argument `foo`')

    env.expect('ft.create', 'idx2',
               'FILTER', 'a'
               'SCHEMA', 'foo', 'text').equal("SEARCH_EXPR Unknown symbol 'aSCHEMA'")

def testPrefix0a(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', '',
            'SCHEMA', 'name', 'text')

    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    env.expect('ft.search', 'things', 'foo').equal([1, 'thing:bar', ['name', 'foo']])

def testPrefix0b(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH', 'SCHEMA', 'name', 'text')
    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    env.expect('ft.search', 'things', 'foo').equal([1, 'thing:bar', ['name', 'foo']])

def testPrefix1(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', 'thing:',
            'SCHEMA', 'name', 'text')

    conn.execute_command('hset', 'thing:bar', 'name', 'foo')

    env.expect('ft.search', 'things', 'foo') \
       .equal([1, 'thing:bar', ['name', 'foo']])

def testPrefix2(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '2', 'this:', 'that:',
            'SCHEMA', 'name', 'text')

    conn.execute_command('hset', 'this:foo', 'name', 'foo')
    conn.execute_command('hset', 'that:foo', 'name', 'foo')

    res = env.cmd('ft.search', 'things', 'foo')
    env.assertContains('that:foo', res)
    env.assertContains('this:foo', res)

def testFlushallManyPrefixes(env):
    conn = getConnectionByEnv(env)

    # This test purpose it to validate the cleanup of the spec:prefixes dictionary upon
    # server 'flushall'
    num_indices = 100
    for i in range(num_indices):
        env.cmd('ft.create', i, 'ON', 'HASH',
                            'PREFIX', '1', i,
                            'SCHEMA', 'name', 'text')

    # Sanity check
    dump_trie = to_dict(env.cmd(debug_cmd(), "DUMP_PREFIX_TRIE"))
    env.assertEqual(dump_trie['prefixes_count'], num_indices)

    conn.execute_command('FLUSHALL')
    # Verify the global prefixes trie is empty
    dump_trie = to_dict(env.cmd(debug_cmd(), "DUMP_PREFIX_TRIE"))
    env.assertEqual(dump_trie['prefixes_count'], 0)
    env.assertEqual(dump_trie['prefixes_trie_nodes'], 0)

@skip(cluster=True)
def testPrefixesStartingWithEveryByteValue(env):
    """One single-byte prefix per byte value gives the root of the global
    prefixes trie a child for each of the 256 possible first bytes. That
    used to overflow the trie node's child count and crash the server."""
    conn = getConnectionByEnv(env)
    prefixes = [bytes([b]) for b in range(256)]
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH',
               'PREFIX', len(prefixes), *prefixes,
               'SCHEMA', 'name', 'text').ok()

    dump_trie = to_dict(env.cmd(debug_cmd(), 'DUMP_PREFIX_TRIE'))
    env.assertEqual(dump_trie['prefixes_count'], 256)

    # The last child is the one whose insertion overflowed the count.
    conn.execute_command('HSET', b'\xffdoc', 'name', 'foo')
    env.expect('FT.SEARCH', 'idx', 'foo', 'LIMIT', 0, 0).equal([1])

    # Dropping the index removes every child of the full root again.
    env.expect('FT.DROPINDEX', 'idx').ok()
    dump_trie = to_dict(env.cmd(debug_cmd(), 'DUMP_PREFIX_TRIE'))
    env.assertEqual(dump_trie['prefixes_count'], 0)
    env.assertEqual(dump_trie['prefixes_trie_nodes'], 0)

def testPrefix3(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'stuff',
            'ON', 'HASH',
            'PREFIX', '1', 'stuff:',
            'SCHEMA', 'name', 'text', 'age', 'numeric')

    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', 'thing:',
            'SCHEMA', 'name', 'text', 'age', 'numeric')

    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    conn.execute_command('hset', 'object:jojo', 'name', 'vivi')
    conn.execute_command('hset', 'thing:bar', 'age', '42')

    env.expect('ft.search', 'things', 'foo') \
       .equal([1, 'thing:bar', ['name', 'foo', 'age', '42']])

def testDel(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', 'thing:',
            'SCHEMA', 'name', 'text')

    env.expect('ft.search', 'things', 'foo').equal([0])
    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    env.expect('ft.search', 'things', 'foo').equal([1, 'thing:bar', ['name', 'foo']])
    conn.execute_command('del', 'thing:bar')
    env.expect('ft.search', 'things', 'foo').equal([0])

def testSet(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things',
            'PREFIX', '1', 'thing:',
            'SCHEMA', 'name', 'text')

    env.expect('ft.search', 'things', 'foo').equal([0])
    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    env.expect('ft.search', 'things', 'foo').equal([1, 'thing:bar', ['name', 'foo']])
    env.assertEqual(index_info(env, 'things')['num_docs'], 1)
    env.expect('set', 'thing:bar', "bye bye")
    env.expect('ft.search', 'things', 'foo').equal([0])
    env.assertEqual(index_info(env, 'things')['num_docs'], 0)

def testRenameDuringInitialScan(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'existing', 'SCHEMA', 'name', 'TEXT').ok()
    # SKIPINITIALSCAN lets us choose which side has been indexed before RENAME.
    conn.execute_command('HSET', 'src:{a}', 'name', 'amber')
    conn.execute_command('HSET', 'dst:{b}', 'name', 'old')
    env.expect('FT.CREATE', 'idx', 'SKIPINITIALSCAN', 'SCHEMA', 'name', 'TEXT').ok()
    conn.execute_command('HSET', 'dst:{a}', 'name', 'stale')
    conn.execute_command('HSET', 'src:{b}', 'name', 'blue')

    conn.execute_command('RENAME', 'src:{a}', 'dst:{a}')
    conn.execute_command('RENAME', 'src:{b}', 'dst:{b}')

    for index in ('existing', 'idx'):
        env.expect('FT.SEARCH', index, 'amber', 'NOCONTENT').equal([1, 'dst:{a}'])
        env.expect('FT.SEARCH', index, 'blue', 'NOCONTENT').equal([1, 'dst:{b}'])
        env.expect('FT.SEARCH', index, 'stale|old', 'NOCONTENT').equal([0])


@skip(cluster=True)
def testRename(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create things PREFIX 1 thing: SCHEMA name text')
    env.expect('ft.search things foo').equal([0])

    conn.execute_command('hset thing:bar name foo')
    env.expect('ft.search things foo').equal([1, 'thing:bar', ['name', 'foo']])

    env.expect('RENAME thing:bar thing:foo').ok()
    env.expect('ft.search things foo').equal([1, 'thing:foo', ['name', 'foo']])

    env.cmd('ft.create otherthings PREFIX 1 otherthing: SCHEMA name text')
    env.expect('RENAME thing:foo otherthing:foo').ok()
    env.expect('ft.search things foo').equal([0])
    env.expect('ft.search otherthings foo').equal([1, 'otherthing:foo', ['name', 'foo']])

    # Test that renaming a String key (unrelated type) does not crash
    env.cmd('SET foo bar')
    env.cmd('RENAME foo fubu')

@skip(cluster=True)
def testRenameAcrossOverlappingPrefixes(env):
    """A rename reaches every index matching the new key name.

    Two of the indexes match both names and one matches only the new name. The order
    in which the matching indexes are visited is not part of the contract, so every
    creation order is tried.
    """
    conn = getConnectionByEnv(env)
    prefixes = {
        'allDocs': ['doc:'],
        'liveDocs': ['doc:live:'],
        'both': ['doc:draft:', 'doc:live:'],
    }
    for order in itertools.permutations(prefixes):
        for name in order:
            env.expect('FT.CREATE', name, 'PREFIX', len(prefixes[name]), *prefixes[name],
                       'SCHEMA', 't', 'TEXT').ok()
        conn.execute_command('HSET', 'doc:draft:x', 't', 'amber')
        conn.execute_command('RENAME', 'doc:draft:x', 'doc:live:x')
        for name in order:
            env.assertEqual(env.cmd('FT.SEARCH', name, 'amber', 'NOCONTENT'), [1, 'doc:live:x'],
                            message=f'index {name}, creation order {order}')
        env.flush()

@skip(cluster=True)
def testCopy(env):
    if not server_version_at_least(env, "6.2.0"):
        env.skip()
    conn = getConnectionByEnv(env)

    conn.execute_command('ft.create', 'things', 'SCHEMA', 'name', 'text')
    env.expect('FT.SEARCH', 'things', 'foo').equal([0])

    conn.execute_command('hset', '1', 'name', 'foo')
    env.expect('FT.SEARCH', 'things', 'foo').equal([1, '1', ['name', 'foo']])

    # copy key to a non existing key
    env.expect('COPY', '1', '2').equal(1)
    env.expect('FT.SEARCH', 'things', 'foo').equal([2, '1', ['name', 'foo'], '2', ['name', 'foo']])

    conn.execute_command('hset', '2', 'name', 'bar')
    env.expect('FT.SEARCH', 'things', 'foo').equal([1, '1', ['name', 'foo']])

    # copy key to an existing key
    env.expect('COPY', '1', '2').equal(0)
    env.expect('FT.SEARCH', 'things', 'foo').equal([1, '1', ['name', 'foo']])

    # copy key to an existing key with replace
    env.expect('COPY', '1', '2', 'REPLACE').equal(1)
    env.expect('FT.SEARCH', 'things', 'foo').equal([2, '1', ['name', 'foo'], '2', ['name', 'foo']])

    # replace with non hash key
    conn.execute_command('set', '3', 'foo')
    env.expect('COPY', '3', '1', 'REPLACE').equal(1)
    env.expect('FT.SEARCH', 'things', 'foo').equal([1, '2', ['name', 'foo']])

def testFlush(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', 'thing:',
            'FILTER', 'startswith(@__key, "thing:")',
            'SCHEMA', 'name', 'text')

    conn.execute_command('FLUSHALL')

    conn.execute_command('hset', 'thing:bar', 'name', 'foo')

    env.expect('ft.search', 'things', 'foo').error().contains('Index not found: things')

def testNotExist(env):
    conn = getConnectionByEnv(env)
    env.cmd('ft.create', 'things', 'ON', 'HASH',
            'PREFIX', '1', 'thing:',
            'FILTER', 'startswith(@__key, "thing:")',
            'SCHEMA', 'txt', 'text')

    conn.execute_command('hset', 'thing:bar', 'not_text', 'foo')
    env.expect('ft.search', 'things', 'foo').equal([0])

def testPayload(env):
    conn = getConnectionByEnv(env)
    env.expect('ft.create', 'things', 'ON', 'HASH',
                'PREFIX', '1', 'thing:',
                'PAYLOAD_FIELD', 'payload',
                'SCHEMA', 'name', 'text').ok()
    conn.execute_command('hset', 'thing:foo', 'name', 'foo', 'payload', 'stuff')

    for _ in env.reloadingIterator():
        waitForIndex(env, 'things')
        res = env.cmd('ft.search', 'things', 'foo')
        env.assertEqual(toSortedFlatList(res), toSortedFlatList([1, 'thing:foo', ['name', 'foo']]))

        res = env.cmd('ft.search', 'things', 'foo', 'withpayloads')
        env.assertEqual(toSortedFlatList(res), toSortedFlatList([1, 'thing:foo', 'stuff', ['name', 'foo']]))

def testBinaryPayload(env):
    conn = getConnectionByEnv(env)
    env.expect('ft.create', 'things', 'ON', 'HASH',
                'PREFIX', '1', 'thing:',
                'PAYLOAD_FIELD', 'payload',
                'SCHEMA', 'name', 'text').ok()
    conn.execute_command('hset', 'thing:foo', 'name', 'foo', 'payload', b'\x00\xAB\x20')

    for _ in env.reloadingIterator():
        waitForIndex(env, 'things')
        res = env.cmd('ft.search', 'things', 'foo')
        env.assertEqual(toSortedFlatList(res), toSortedFlatList([1, 'thing:foo', ['name', 'foo']]))

        res = env.cmd('ft.search', 'things', 'foo', 'withpayloads', **{NEVER_DECODE: []})
        env.assertEqual(res, [1, b'thing:foo', b'\x00\xAB\x20', [b'name', b'foo']])


@skip(cluster=True)
def testMetadataLastFieldDeletion(env):
    """Deleting the only metadata field reaches the update callback with no live key."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE_FIELD', 'score',
               'PAYLOAD_FIELD', 'payload', 'SCHEMA', 'title', 'TEXT').ok()
    env.assertEqual(env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 1)
    conn = getConnectionByEnv(env)
    for field, value in [('score', '0.5'), ('payload', 'data')]:
        conn.execute_command('HSET', 'doc:1', field, value)
        env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'doc:1'])
        env.assertEqual(conn.execute_command('HDEL', 'doc:1', field), 1)
        env.assertEqual(conn.execute_command('EXISTS', 'doc:1'), 0)
        env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([0])
        env.assertEqual(to_dict(env.cmd('FT.INFO', 'idx'))['num_docs'], 0)


@skip(cluster=True)
def testMetadataOnlyUpdatesPreserveIndexes():
    """Metadata-only Hash notifications retain document IDs, postings, and vector entries."""
    # Synchronous HNSW writes make backend deletion and indexing counters deterministic.
    env = Env(moduleArgs='WORKERS 0 MIN_OPERATION_WORKERS 0', redisConfigFile=min_maintenance_workers_conf(0))
    conn = getConnectionByEnv(env)
    env.assertEqual(env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 1)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE', '0.25',
               'SCORE_FIELD', 'score', 'PAYLOAD_FIELD', 'payload', 'SCHEMA',
               'title', 'TEXT', 'tag', 'TAG', 'n', 'NUMERIC', 'SORTABLE',
               'geom', 'GEOSHAPE', 'FLAT', 'optional', 'TEXT', 'INDEXMISSING',
               'v', 'VECTOR', 'HNSW', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    vector = create_np_array_typed([1, 2]).tobytes()
    conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'tag', 'blue', 'n', '7', 'v', vector,
                         'geom', 'POLYGON((1 1, 1 2, 2 2, 2 1, 1 1))')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')

    def index_state():
        info = conn.execute_command('INFO', 'MODULES')
        metadata = to_dict(env.cmd(debug_cmd(), 'DOCINFO', 'idx', 'doc:1', 'REVEAL'))
        vector_info = get_vecsim_debug_dict(env, 'idx', 'v')
        backend = to_dict(vector_info['BACKEND_INDEX'])
        return {
            'operations': {kind: info[f'search_total_indexing_ops_{kind}_fields']
                           for kind in ('tag', 'numeric', 'vector', 'geoshape')},
            'metadata': {key: metadata[key] for key in
                         ('internal_id', 'num_tokens', 'max_freq', 'sortables')},
            'text': env.cmd(debug_cmd(), 'DUMP_INVIDX', 'idx', 'hello'),
            'tag': env.cmd(debug_cmd(), 'DUMP_TAGIDX', 'idx', 'tag'),
            'numeric': env.cmd(debug_cmd(), 'DUMP_NUMIDX', 'idx', 'n'),
            'geometry': env.cmd(debug_cmd(), 'DUMP_GEOMIDX', 'idx', 'geom'),
            'missing': env.cmd('FT.SEARCH', 'idx', 'ismissing(@optional)', 'NOCONTENT'),
            'inverted_size': index_info(env)['inverted_sz_mb'],
            'vector': {key: backend[key] for key in
                       ('INDEX_SIZE', 'INDEX_LABEL_COUNT', 'NUMBER_OF_MARKED_DELETED')},
        }

    before = index_state()
    env.assertEqual(before['missing'], [1, 'doc:1'])
    updates = [
        (('HSET', 'doc:1', 'score', '0.5'), b'0.5', None),
        (('HSET', 'doc:1', 'payload', b'a\x00\xab'), b'0.5', b'a\x00\xab'),
        (('HSET', 'doc:1', 'score', '0.75', 'payload', 'last', 'unread', 'x'),
         b'0.75', b'last'),
        (('HDEL', 'doc:1', 'score', 'payload'), b'0.25', None),
        (('HSET', 'doc:1', 'payload', ''), b'0.25', None),
        (('HSET', 'doc:1', 'score', '0.125', 'score', '0.5'), b'0.5', None),
        (('HINCRBYFLOAT', 'doc:1', 'score', '0.25'), b'0.75', None),
    ]
    for command, score, payload in updates:
        conn.execute_command(*command)
        res = env.cmd('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE',
                      'WITHSCORES', 'WITHPAYLOADS', 'NOCONTENT', **{NEVER_DECODE: []})
        env.assertEqual(res, [1, b'doc:1', score, payload], message=command)
        env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1'), first,
                        message=command)
        env.assertEqual(index_state(), before, message=command)
        env.expect('FT.SEARCH', 'idx', '@tag:{blue} @n:[7 7]', 'NOCONTENT').equal([1, 'doc:1'])
        env.expect('FT.SEARCH', 'idx', 'ismissing(@optional)', 'NOCONTENT').equal([1, 'doc:1'])
        env.expect('FT.SEARCH', 'idx', '@geom:[within $shape]', 'PARAMS', '2', 'shape',
                   'POLYGON((0 0, 0 3, 3 3, 3 0, 0 0))', 'NOCONTENT', 'DIALECT', '3').equal(
                       [1, 'doc:1'])
        env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @v $vec AS distance]',
                   'PARAMS', '2', 'vec', vector, 'RETURN', '1', 'distance').equal(
                       [1, 'doc:1', ['distance', '0']])

    # An indexed-field update is a control: the same probes must detect its reindex.
    conn.execute_command('HSET', 'doc:1', 'title', 'goodbye', 'score', '1')
    after = index_state()
    env.assertGreater(after['metadata']['internal_id'], first, message=after)
    for kind in ('tag', 'numeric', 'geoshape'):
        env.assertEqual(after['operations'][kind], before['operations'][kind] + 1, message=after)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', 'goodbye', 'NOCONTENT').equal([1, 'doc:1'])
    # Unchanged vectors may be relabeled instead of inserted again during reindexing.
    env.expect('FT.SEARCH', 'idx', 'goodbye=>[KNN 1 @v $vec AS distance]',
               'PARAMS', '2', 'vec', vector, 'RETURN', '1', 'distance').equal(
                   [1, 'doc:1', ['distance', '0']])


@skip(cluster=True)
def testSharedScoreAndPayloadFieldUpdatesBoth(env):
    """One Hash field configured for both metadata roles refreshes both values."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE', '0.25',
               'SCORE_FIELD', 'metadata', 'PAYLOAD_FIELD', 'metadata',
               'SCHEMA', 'title', 'TEXT').ok()
    env.assertEqual(env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 1)
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc:1', 'title', 'hello')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')

    conn.execute_command('HSET', 'doc:1', 'metadata', '0.5')
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1'), first)
    env.expect('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
               'WITHPAYLOADS', 'NOCONTENT').equal([1, 'doc:1', '0.5', '0.5'])


@skip(cluster=True)
def testMetadataUpdatesMatchFullReindex(env):
    """Score defaults and payload removal agree with the plain-notification full-index path."""
    if env.env == 'existing-env':
        env.skip()

    def run_updates(force_plain):
        # The subscription mode is fixed by the first index, so each side needs a new server.
        server = Env(freshEnv=True, moduleArgs='WORKERS 0 MIN_OPERATION_WORKERS 0')
        try:
            if force_plain:
                server.expect(debug_cmd(), 'FORCE_PLAIN_HASH_NOTIFICATIONS', '1').ok()
            server.assertEqual(server.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'),
                               0 if force_plain else 1)
            server.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCORE', '0.25',
                          'SCORE_FIELD', 'score', 'PAYLOAD_FIELD', 'payload',
                          'SCHEMA', 'title', 'TEXT').ok()
            conn = getConnectionByEnv(server)
            conn.execute_command('HSET', 'doc:1', 'title', 'hello')
            previous = server.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
            commands = [
                ('HSET', 'doc:1', 'score', 'not-a-number'),
                ('HSET', 'doc:1', 'score', '10'),
                ('HSET', 'doc:1', 'score', '-2'),
                ('HDEL', 'doc:1', 'score'),
                ('HSET', 'doc:1', 'payload', b'first\x00payload'),
                ('HSET', 'doc:1', 'payload', ''),
                ('HSET', 'doc:1', 'payload', 'again'),
                ('HDEL', 'doc:1', 'payload'),
                ('HSET', 'doc:1', 'score', '0.5', 'payload', 'combined'),
            ]
            results = []
            for command in commands:
                conn.execute_command(*command)
                current = server.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
                if force_plain:
                    server.assertGreater(current, previous, message=command)
                else:
                    server.assertEqual(current, previous, message=command)
                previous = current
                results.append(server.cmd('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE',
                                          'WITHSCORES', 'WITHPAYLOADS', 'NOCONTENT',
                                          **{NEVER_DECODE: []}))
            server.assertEqual(results[0], [1, b'doc:1', b'0.25', None])
            server.assertEqual(results[1], [1, b'doc:1', b'10', None])
            server.assertEqual(results[3], [1, b'doc:1', b'0.25', None])
            server.assertEqual(results[4], [1, b'doc:1', b'0.25', b'first\x00payload'])
            server.assertEqual(results[5], [1, b'doc:1', b'0.25', None])
            server.assertEqual(results[6], [1, b'doc:1', b'0.25', b'again'])
            server.assertEqual(results[7], [1, b'doc:1', b'0.25', None])
            server.assertEqual(results[8], [1, b'doc:1', b'0.5', b'combined'])
            conn.execute_command('DEL', 'doc:1')
            server.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([0])
            conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'payload', 'recreated')
            server.expect('FT.SEARCH', 'idx', 'hello', 'WITHPAYLOADS', 'NOCONTENT').equal(
                [1, 'doc:1', 'recreated'])
            return results
        finally:
            server.stop()

    env.assertEqual(run_updates(False), run_updates(True))


@skip(cluster=True)
def testMetadataUpdateClassificationIsPerIndex(env):
    """A shared Hash field can be metadata, an aliased schema path, or a FILTER input."""
    conn = getConnectionByEnv(env)
    env.assertEqual(env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 1)
    env.expect('FT.CREATE', 'metadata', 'SCORE_FIELD', 'shared',
               'SCHEMA', 'title', 'TEXT').ok()
    env.expect('FT.CREATE', 'indexed', 'SCORE_FIELD', 'shared',
               'SCHEMA', 'title', 'TEXT', 'shared', 'AS', 'weight', 'NUMERIC').ok()
    env.expect('FT.CREATE', 'filtered', 'SCORE_FIELD', 'shared', 'FILTER', '@shared >= 0.5',
               'SCHEMA', 'title', 'TEXT').ok()
    conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'shared', '1')
    first = {idx: env.cmd(debug_cmd(), 'DOCIDTOID', idx, 'doc:1')
             for idx in ('metadata', 'indexed', 'filtered')}

    conn.execute_command('HSET', 'doc:1', 'shared', '0.75')
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'metadata', 'doc:1'), first['metadata'])
    for idx in ('indexed', 'filtered'):
        current = env.cmd(debug_cmd(), 'DOCIDTOID', idx, 'doc:1')
        env.assertGreater(current, first[idx], message=(idx, current, first[idx]))
    env.expect('FT.SEARCH', 'indexed', '@weight:[0.75 0.75]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'indexed', '@weight:[1 1]', 'NOCONTENT').equal([0])
    for idx in ('metadata', 'filtered'):
        env.expect('FT.SEARCH', idx, 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
                   'NOCONTENT').equal([1, 'doc:1', '0.75'])

    env.expect(debug_cmd(), 'WORKERS', 'DRAIN').ok()
    conn.execute_command('HSET', 'doc:1', 'shared', '0.25')
    env.expect('FT.SEARCH', 'filtered', '*', 'NOCONTENT').equal([0])
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'filtered', 'doc:1'), 0)
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'metadata', 'doc:1'), first['metadata'])
    env.expect('FT.SEARCH', 'indexed', '@weight:[0.25 0.25]', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True, redis_less_than='7.4')
def testMetadataUpdateWithExpirationReindexes(env):
    """A metadata write falls back when document or Hash-field expiration may affect postings."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCORE_FIELD', 'score', 'SCHEMA', 'title', 'TEXT').ok()
    env.expect(debug_cmd(), 'SET_MONITOR_EXPIRATION', 'idx', 'documents', 'fields').ok()
    conn.execute_command('HSET', 'doc:1', 'title', 'hello', 'score', '0.25')
    expire_at = int(conn.execute_command('TIME')[0]) * 1000 + 3600000
    conn.execute_command('PEXPIREAT', 'doc:1', expire_at)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
    conn.execute_command('HSET', 'doc:1', 'score', '0.5')
    current = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
    env.assertGreater(current, first, message=(first, current))
    env.assertEqual(conn.execute_command('PEXPIRETIME', 'doc:1'), expire_at)

    conn.execute_command('PERSIST', 'doc:1')
    conn.execute_command('HPEXPIREAT', 'doc:1', expire_at, 'FIELDS', '1', 'title')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
    conn.execute_command('HSET', 'doc:1', 'score', '0.75')
    current = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc:1')
    env.assertGreater(current, first, message=(first, current))
    env.assertEqual(conn.execute_command('HPEXPIRETIME', 'doc:1', 'FIELDS', '1', 'title'), [expire_at])
    env.expect('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
               'NOCONTENT').equal([1, 'doc:1', '0.75'])

def testDuplicateFields(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH',
               'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC', 'SORTABLE').ok()
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('FT.ADD', 'idx', 'doc', 1.0,
            'FIELDS', 'txt', 'foo', 'txt', 'bar', 'txt', 'baz')
    env.expect('ft.search', 'idx', 'baz').equal([1, 'doc', ['txt', 'baz']])
    env.expect('ft.search', 'idx', 'foo').equal([0])

def testReplace(env):
    conn = getConnectionByEnv(env)

    env.expect('ft.create idx schema f text').ok()

    res = conn.execute_command('HSET', 'doc1', 'f', 'hello world')
    env.assertEqual(res, 1)
    res = conn.execute_command('HSET', 'doc2', 'f', 'hello world')
    env.assertEqual(res, 1)
    res = env.cmd('ft.search', 'idx', 'hello world')
    env.assertEqual(2, res[0])

    # now replace doc1 with a different content
    res = conn.execute_command('HSET', 'doc1', 'f', 'goodbye universe')
    env.assertEqual(res, 0)

    for _ in env.reloadingIterator():
        waitForRdbSaveToFinish(env)
        waitForIndex(env, 'idx')
        # make sure the query for hello world does not return the replaced document
        env.expect('ft.search', 'idx', 'hello world', 'nocontent').equal([1, 'doc2'])

        # search for the doc's new content
        env.expect('ft.search', 'idx', 'goodbye universe', 'nocontent').equal([1, 'doc1'])

def testSortable(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'FILTER', 'startswith(@__key, "")',
                'SCHEMA', 'test', 'TEXT', 'SORTABLE').equal('OK')
    env.assertOk(env.getClusterConnectionIfNeeded().execute_command('ft.add', 'idx', 'doc1', '1.0', 'FIELDS', 'test', 'foo1'))

def testMissingArgs(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error()
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'FILTER', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error()

def testWrongArgs(env):
    env.expect('FT.CREATE', 'idx', 'SCORE', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error().contains('Invalid score')
    env.expect('FT.CREATE', 'idx', 'SCORE', 10, 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error().contains('Invalid score')
    env.expect('FT.CREATE', 'idx', 'LANGUAGE', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error().contains('Invalid language')
    env.expect('FT.CREATE', 'idx', 'LANGUAGE', 'none', 'SCHEMA', 'txt', 'TEXT', 'num', 'NUMERIC').error().contains('Invalid language')

def testLanguageDefaultAndField(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idxTest1', 'LANGUAGE_FIELD', 'lang', 'SCHEMA', 'body', 'TEXT')
    env.cmd('FT.CREATE', 'idxTest2', 'LANGUAGE', 'hindi', 'SCHEMA', 'body', 'TEXT')
    conn.execute_command('HSET', 'doc1', 'lang', 'hindi', 'body', u'अँगरेजी अँगरेजों अँगरेज़')

    for _ in env.reloadingIterator():
        waitForIndex(env, 'idxTest1')
        waitForIndex(env, 'idxTest2')
        #test for language field
        res = env.cmd('FT.SEARCH', 'idxTest1', u'अँगरेज़')
        res1 = {res[2][i]:res[2][i + 1] for i in range(0, len(res[2]), 2)}
        env.assertEqual(u'अँगरेजी अँगरेजों अँगरेज़', res1['body'])
        # test for default language
        res = env.cmd('FT.SEARCH', 'idxTest2', u'अँगरेज़')
        res1 = {res[2][i]:res[2][i + 1] for i in range(0, len(res[2]), 2)}
        env.assertEqual(u'अँगरेजी अँगरेजों अँगरेज़', res1['body'])

def testScoreDecimal(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx1', 'SCORE', '0.5', 'schema', 'title', 'text').ok()
    env.expect('FT.CREATE', 'idx2', 'SCORE_FIELD', 'score', 'schema', 'title', 'text').ok()
    res = conn.execute_command('HSET', 'doc1', 'title', 'hello', 'score', '0.25')
    env.assertEqual(res, 2)

    for _ in env.reloadingIterator():
        waitForIndex(env, 'idx1')
        waitForIndex(env, 'idx2')
        res = env.cmd('ft.search', 'idx1', 'hello', 'scorer', 'TFIDF', 'withscores', 'nocontent')
        env.assertEqual(float(res[2]), 0.5)
        res = env.cmd('ft.search', 'idx2', 'hello', 'scorer', 'TFIDF', 'withscores', 'nocontent')
        env.assertEqual(float(res[2]), 0.25)

@skip(cluster=True)
def testInfo(env):

    env.expect('FT.CREATE', 'test', 'ON', 'HASH',
               'PREFIX', '2', 'student:', 'pupil:',
               'FILTER', '@age > 16',
               'language', 'hindi',
               'language_field', 'lang',
               'score', '0.5',
               'score_field', 'score',
               'payload_field', 'pl',
               'SCHEMA', 't', 'TEXT').ok()
    res_actual = env.cmd('FT.INFO test')
    res_expected = ['key_type', 'HASH',
                    'prefixes', ['student:', 'pupil:'],
                    'filter', '@age > 16',
                    'default_language', 'hindi',
                    'language_field', 'lang',
                    'default_score', '0.5',
                    'score_field', 'score',
                    'payload_field', 'pl',
                    'indexes_all', 'false']
    env.assertEqual(res_actual[5], res_expected)

    env.expect('ft.drop test').ok()

    env.expect('FT.CREATE', 'test', 'SCHEMA', 't', 'TEXT').ok()
    res_actual = env.cmd('FT.INFO test')
    res_expected = ['key_type', 'HASH',
                    'prefixes', [''],
                    'default_score', '1',
                    'indexes_all', 'false']
    env.assertEqual(res_actual[5], res_expected)

def testCreateDropCreate(env):
    conn = getConnectionByEnv(env)
    conn.execute_command('hset', 'thing:bar', 'name', 'foo')
    env.expect('ft.create', 'things', 'ON', 'HASH',
               'PREFIX', '1', 'thing:', 'SCHEMA', 'name', 'text').ok()
    waitForIndex(env, 'things')
    env.expect('ft.search', 'things', 'foo') \
       .equal([1, 'thing:bar', ['name', 'foo']])
    env.expect('ft.dropindex things').ok()
    env.expect('ft.create', 'things', 'ON', 'HASH',
               'PREFIX', '1', 'thing:', 'SCHEMA', 'name', 'text').ok()
    waitForIndex(env, 'things')
    env.expect('ft.search', 'things', 'foo') \
       .equal([1, 'thing:bar', ['name', 'foo']])

@skip(cluster=True)
def testPartial(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='PARTIAL_INDEXED_DOCS 1')

    # HSET
    env.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')
    env.expect('HSET doc1 test foo').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(1)
    env.expect('HSET doc1 testtest foo').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(1)
    env.expect('HSET doc1 test bar').equal(0)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(2)
    env.expect('FT.SEARCH idx bar').equal([1, 'doc1', ['test', 'bar', 'testtest', 'foo']])

    # HMSET
    env.expect('HMSET doc2 test foo').ok()
    env.expect(debug_cmd() + ' docidtoid idx doc2').equal(3)
    env.expect('HMSET doc2 testtest foo').ok()
    env.expect(debug_cmd() + ' docidtoid idx doc2').equal(3)
    env.expect('HMSET doc2 test baz').ok()
    env.expect(debug_cmd() + ' docidtoid idx doc2').equal(4)
    env.expect('FT.SEARCH idx baz').equal([1, 'doc2', ['test', 'baz', 'testtest', 'foo']])

    # HSETNX
    env.expect('HSETNX doc3 test foo').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc3').equal(5)
    env.expect('HSETNX doc3 testtest foo').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc3').equal(5)
    env.expect('HSETNX doc3 test bad').equal(0)
    env.expect(debug_cmd() + ' docidtoid idx doc3').equal(5)
    env.expect('FT.SEARCH idx foo').equal([1, 'doc3', ['test', 'foo', 'testtest', 'foo']])

    # HINCRBY
    env.expect('HINCRBY doc4 test 5').equal(5)
    env.expect(debug_cmd() + ' docidtoid idx doc4').equal(6)
    env.expect('HINCRBY doc4 testtest 5').equal(5)
    env.expect(debug_cmd() + ' docidtoid idx doc4').equal(6)
    env.expect('HINCRBY doc4 test 6').equal(11)
    env.expect(debug_cmd() + ' docidtoid idx doc4').equal(7)
    env.expect('HINCRBY doc4 test 5.5').error(). contains('value is not an integer or out of range')
    env.expect(debug_cmd() + ' docidtoid idx doc4').equal(7)
    env.expect('FT.SEARCH idx 11').equal([1, 'doc4', ['test', '11', 'testtest', '5']])

    # HINCRBYFLOAT
    env.expect('HINCRBYFLOAT doc5 test 5.5').equal('5.5')
    env.expect(debug_cmd() + ' docidtoid idx doc5').equal(8)
    env.expect('HINCRBYFLOAT doc5 testtest 5.5').equal('5.5')
    env.expect(debug_cmd() + ' docidtoid idx doc5').equal(8)
    res = env.cmd('HINCRBYFLOAT doc5 test 6.6')
    env.assertEqual(float(res), 12.1)
    env.expect(debug_cmd() + ' docidtoid idx doc5').equal(9)
    res = env.cmd('HINCRBYFLOAT doc5 test 5')
    env.assertEqual(float(res), 17.1)
    env.expect(debug_cmd() + ' docidtoid idx doc5').equal(10)
    res = env.cmd('FT.SEARCH idx *')
    res[8][1] = float(res[8][1])
    res[10][1] = float(res[10][1])
    env.assertEqual(res, [5, 'doc1', ['test', 'bar', 'testtest', 'foo'],
                             'doc2', ['test', 'baz', 'testtest', 'foo'],
                             'doc3', ['test', 'foo', 'testtest', 'foo'],
                             'doc4', ['test', 11, 'testtest', '5'],
                             'doc5', ['test', 17.1, 'testtest', '5.5']])

def _drainUntilBackendField(env, field, key, expected, message):
    # DEBUG WORKERS DRAIN blocks for jobs already queued, but under CI's contention (many
    # tests' worker threads competing for CPU) the async ingest job may not have been queued
    # yet at all by the time this is first called -- confirmed by re-running this exact check
    # against real CI: it reliably failed under the full suite's contention but never failed
    # in isolation (a narrowed CI run, or 15/15 runs on a dedicated, uncontended box). Retrying
    # for a few seconds is enough to absorb that scheduling delay either way.
    def check():
        env.cmd(debug_cmd(), 'WORKERS', 'DRAIN')
        backend = to_dict(get_vecsim_debug_dict(env, 'idx', field)['BACKEND_INDEX'])
        return backend[key] == expected, backend
    wait_for_condition(check, message, timeout=10)

def _assertVectorOnlyChangeKeepsDocId(env, algo):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT',
              'vec', 'VECTOR', algo, '6', 'TYPE', 'FLOAT32', 'DIM', '4',
              'DISTANCE_METRIC', 'L2').ok()

    env.expect('HSET', 'doc1', 'title', 'hello', 'vec', 'aaaabbbbccccdddd').equal(2)
    if algo == 'HNSW':
        # FLAT is never tiered; HNSW always is (see spec.c). SVS-VAMANA is tiered too, but
        # unlike HNSW it needs a training-threshold-sized corpus before it promotes anything
        # to the backend at all -- confirmed against real CI, a single vector never reaches
        # it no matter how long this waits, so this check is HNSW-only. Wait for the vector
        # to actually become resident in the backend graph before the update below --
        # otherwise the update would only ever touch the frontend buffer, never exercising
        # the backend's own updateVectors code path.
        _drainUntilBackendField(env, 'vec', 'INDEX_LABEL_COUNT', 1,
                                'the vector must reach the backend before the update')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b AS dist]', 'PARAMS', '2', 'b',
              'aaaabbbbccccdddd', 'RETURN', '1', 'dist').equal([1, 'doc1', ['dist', '0']])

    # Hold the HNSW replacement job so the backend deletion remains observable before the
    # replacement is inserted. The other algorithms do not need worker synchronization.
    if algo == 'HNSW':
        with paused_workers(env):
            env.expect('HSET', 'doc1', 'vec', 'eeeeffffgggghhhh').equal(0)
            backend = to_dict(get_vecsim_debug_dict(env, 'idx', 'vec')['BACKEND_INDEX'])
            env.assertEqual(backend['NUMBER_OF_MARKED_DELETED'], 1, message=backend)
    else:
        env.expect('HSET', 'doc1', 'vec', 'eeeeffffgggghhhh').equal(0)
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                    message='a vector-only change must not reindex')
    if algo == 'HNSW':
        # The replacement gets a new backend id once the queued job can run; the old one stays
        # marked deleted until the GC compacts it.
        _drainUntilBackendField(env, 'vec', 'INDEX_SIZE', 2,
                                'updateVectors must insert the replacement as a new backend element')
    # The new value is what a KNN query against it finds -- proof the vector itself was
    # updated, not just the doc-id preserved.
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b AS dist]', 'PARAMS', '2', 'b',
              'eeeeffffgggghhhh', 'RETURN', '1', 'dist').equal([1, 'doc1', ['dist', '0']])

@skip(cluster=True)
def testVectorOnlyChangeKeepsDocId(env):
    """A write touching only a VECTOR field takes the updateVectors fast path (MOD-17704):
    the document keeps its doc-id, and the new vector is queryable without reindexing
    anything else.

    Standalone only, for the same reason `testPartial` and `testHDel` are: `DOCIDTOID` takes
    no key, so it answers from whichever shard receives it, while `HSET doc1` is routed by
    hash slot.
    """
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _assertVectorOnlyChangeKeepsDocId(env, 'FLAT')

@skip(cluster=True)
def testVectorOnlyChangeKeepsDocIdHNSW(env):
    """Same as testVectorOnlyChangeKeepsDocId, but on HNSW: HNSWIndex::updateVectors is its
    own implementation, independent of FLAT's. WORKERS 1 lets the vector actually reach the
    tiered index's backend graph (drained explicitly below) instead of staying in the
    frontend buffer, so this exercises the backend's own update path, not just the buffer's.
    """
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    _assertVectorOnlyChangeKeepsDocId(env, 'HNSW')

@skip(cluster=True)
def testVectorOnlyChangeKeepsDocIdSVSVamana(env):
    """Same again, on SVS-VAMANA: created as a *tiered* index (frontend flat buffer + SVS
    backend), whose TieredSVSIndex::updateVectors is a third, independent implementation.
    Unlike HNSW, SVS needs a training-threshold-sized corpus before it promotes anything to
    the backend at all, so (confirmed against real CI) a single vector never reaches it no
    matter how long you wait -- this covers the frontend-buffer update path only, same as
    the C++ suite. WORKERS 1 is still set to match HNSW's config, even though nothing here
    depends on it draining anywhere.
    """
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='WORKERS 1 DEFAULT_DIALECT 2')
    _assertVectorOnlyChangeKeepsDocId(env, 'SVS-VAMANA')

@skip(cluster=True)
def testIndexMissingVectorFieldReindexes(env):
    """A write that sets a previously-unset INDEXMISSING vector field for the first time must
    not take the vector-only fast path (MOD-17704): the field's ismissing() posting is only
    ever retired by a full reindex, which moves the document to a new doc-id -- the old
    doc-id's stale posting itself is only cleaned up by GC, exactly like any other field
    (see testMissingGC in test_missing.py), not synchronously on reindex.

    Standalone only, same reason as testVectorOnlyChangeKeepsDocId (DOCIDTOID takes no key).
    """
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT',
              'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '4',
              'DISTANCE_METRIC', 'L2', 'INDEXMISSING').ok()

    # doc1 is indexed without ever setting vec: it is missing.
    env.expect('HSET', 'doc1', 'title', 'hello').equal(1)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)
    env.expect('FT.SEARCH', 'idx', 'ismissing(@vec)', 'NOCONTENT').equal([1, 'doc1'])

    # vec is set for the first time on this hash, so HSET reports it as a newly-added field
    # (1, not 0) even though the change set names only a vector field; the write must still
    # reindex under a new doc-id, so GC has a fresh doc-id to retire the old posting in favor of.
    env.expect('HSET', 'doc1', 'vec', 'aaaabbbbccccdddd').equal(1)
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                       message='an INDEXMISSING vector field must not take the fast path')
    forceInvokeGC(env)
    env.expect('FT.SEARCH', 'idx', 'ismissing(@vec)', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b AS dist]', 'PARAMS', '2', 'b',
              'aaaabbbbccccdddd', 'RETURN', '1', 'dist').equal([1, 'doc1', ['dist', '0']])

@skip(cluster=True)
def testDeletingVectorFieldReindexes(env):
    """HDEL removing an indexed vector field, while another field keeps the key alive, must
    not take the vector-only fast path (MOD-17704): the field's raw value is gone, so
    updateHashVectorFields fails closed and the caller's full path removes the old KNN label
    instead of leaving it stale.

    Standalone only, same reason as testVectorOnlyChangeKeepsDocId (DOCIDTOID takes no key).
    """
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT',
              'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '4',
              'DISTANCE_METRIC', 'L2').ok()

    env.expect('HSET', 'doc1', 'title', 'hello', 'vec', 'aaaabbbbccccdddd').equal(2)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b AS dist]', 'PARAMS', '2', 'b',
              'aaaabbbbccccdddd', 'RETURN', '1', 'dist').equal([1, 'doc1', ['dist', '0']])

    # title keeps the key alive; only vec is deleted.
    env.expect('HDEL', 'doc1', 'vec').equal(1)
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                       message='deleting an indexed vector field must not take the fast path')
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b AS dist]', 'PARAMS', '2', 'b',
              'aaaabbbbccccdddd', 'RETURN', '1', 'dist').equal([0])

# Two-vector-field schema shared by the tests below: unlike testVectorOnlyChangeKeepsDocId's
# single vector field, these exercise a document where TWO vector fields can independently be
# changed or not, in the same write. Standalone only, same reason as testVectorOnlyChangeKeepsDocId
# (DOCIDTOID takes no key).
_VEC_A1 = 'aaaa1111bbbb2222'
_VEC_A2 = 'aaaa3333bbbb4444'
_VEC_B1 = 'cccc5555dddd6666'
_VEC_B2 = 'cccc7777dddd8888'

def _createTwoVectorFieldIndex(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT',
              'vecA', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '4', 'DISTANCE_METRIC', 'L2',
              'vecB', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '4', 'DISTANCE_METRIC', 'L2').ok()

def _assertVectorValue(env, field, value):
    env.expect('FT.SEARCH', 'idx', f'*=>[KNN 1 @{field} $b AS dist]', 'PARAMS', '2', 'b',
              value, 'RETURN', '1', 'dist').equal([1, 'doc1', ['dist', '0']])

# A write touching a non-vector field AND one of two vector fields forces a full reindex (the
# non-vector field alone would already force it), during which the changed vector field (vecA)
# is deleted and re-added under the new doc-id, while the untouched one (vecB) is relabeled
# onto it instead -- two different mechanisms for two fields on the same document, same write.
@skip(cluster=True)
def testTwoVectorFieldsOneChangedOneNotWithNonVectorTrigger(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'title', 'hello', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(3)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)

    # title (non-vector) and vecA change; vecB does not.
    env.expect('HSET', 'doc1', 'title', 'world', 'vecA', _VEC_A2).equal(0)
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                       message='a non-vector field change must reindex, unlike vector-only')
    _assertVectorValue(env, 'vecA', _VEC_A2)  # changed field: new value
    _assertVectorValue(env, 'vecB', _VEC_B1)  # untouched field: original value preserved

# Same trigger, but neither vector field changes: both are candidates for relabeling onto the
# new doc-id, and both must still be found with their original values afterward.
@skip(cluster=True)
def testTwoVectorFieldsBothUnchangedWithNonVectorTrigger(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'title', 'hello', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(3)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)

    # Only title changes; neither vector field is touched.
    env.expect('HSET', 'doc1', 'title', 'world').equal(0)
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                       message='a non-vector field change must reindex')
    _assertVectorValue(env, 'vecA', _VEC_A1)
    _assertVectorValue(env, 'vecB', _VEC_B1)

# Same trigger, but both vector fields also change: neither is a relabel candidate, so both
# take the normal delete-then-add path, same as a single-vector-field reindex would.
@skip(cluster=True)
def testTwoVectorFieldsBothChangedWithNonVectorTrigger(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'title', 'hello', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(3)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)

    env.expect('HSET', 'doc1', 'title', 'world', 'vecA', _VEC_A2, 'vecB', _VEC_B2).equal(0)
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                       message='a non-vector field change must reindex')
    _assertVectorValue(env, 'vecA', _VEC_A2)
    _assertVectorValue(env, 'vecB', _VEC_B2)

# With no non-vector field in the write at all, changing just one of the two vector fields
# takes the updateVectors fast path (MOD-17704): doc-id preserved, the other vector untouched.
@skip(cluster=True)
def testTwoVectorFieldsOnlyOneChangedTakesFastPath(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'title', 'hello', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(3)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)

    env.expect('HSET', 'doc1', 'vecA', _VEC_A2).equal(0)
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                    message='a vector-only change must not reindex')
    _assertVectorValue(env, 'vecA', _VEC_A2)
    _assertVectorValue(env, 'vecB', _VEC_B1)

# Changing both vector fields together, still with no non-vector field touched, is still
# vector-only: every schema field the change set names is a vector field.
@skip(cluster=True)
def testTwoVectorFieldsBothChangedTogetherTakesFastPath(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'title', 'hello', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(3)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1')
    env.assertGreater(first, 0)

    env.expect('HSET', 'doc1', 'vecA', _VEC_A2, 'vecB', _VEC_B2).equal(0)
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), first,
                    message='a vector-only change must not reindex')
    _assertVectorValue(env, 'vecA', _VEC_A2)
    _assertVectorValue(env, 'vecB', _VEC_B2)

# A document that isn't indexed yet must always take the full (initial) indexing path,
# regardless of how few fields it sets -- there is no doc-id yet to preserve or relabel onto.
@skip(cluster=True)
def testNotYetIndexedOneVectorFieldSet(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'vecA', _VEC_A1).equal(1)
    env.assertGreater(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), 0)
    _assertVectorValue(env, 'vecA', _VEC_A1)
    # vecB was never set on this document at all.
    env.expect('FT.SEARCH', 'idx', f'*=>[KNN 1 @vecB $b AS dist]', 'PARAMS', '2', 'b',
              _VEC_B1).equal([0])

@skip(cluster=True)
def testNotYetIndexedTwoVectorFieldsSet(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    _createTwoVectorFieldIndex(env)

    env.expect('HSET', 'doc1', 'vecA', _VEC_A1, 'vecB', _VEC_B1).equal(2)
    env.assertGreater(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'doc1'), 0)
    _assertVectorValue(env, 'vecA', _VEC_A1)
    _assertVectorValue(env, 'vecB', _VEC_B1)

@skip(cluster=True)
def testHDel(env):
    if env.env == 'existing-env':
        env.skip()
    env = Env(moduleArgs='PARTIAL_INDEXED_DOCS 1')

    env.expect('FT.CREATE idx SCHEMA test1 TEXT test2 TEXT').equal('OK')
    env.expect('FT.CREATE idx2 SCHEMA test1 TEXT test2 TEXT').equal('OK')
    env.expect('HSET doc1 test1 foo test2 bar test3 baz').equal(3)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(1)
    env.expect('HDEL doc1 test1').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(2)
    env.expect('HDEL doc1 test3').equal(1)
    env.expect(debug_cmd() + ' docidtoid idx doc1').equal(2)
    env.expect('FT.SEARCH idx bar').equal([1, 'doc1', ['test2', 'bar']])
    env.expect('HDEL doc1 test2').equal(1)
    env.expect('FT.SEARCH idx bar').equal([0])

@skip(cluster=True)
def testPartialIndexedDocsIsANoOp(env):
    """`PARTIAL_INDEXED_DOCS` is accepted and changes nothing.

    It used to switch on the command filter that reported which fields a write touched. That
    now comes from subkey notifications and needs no configuration, so the config survives
    only because removing a registered one stops the server from starting.

    Both halves have to be run to claim it is inert. Asserting only the enabled case would
    pass just as well against an implementation that still gated the optimization on the
    flag -- and that is the case `testPartial` already covers. The one that matters here is
    the flag *absent*, which is the new default.

    Standalone only, for the same reason `testPartial` and `testHDel` are: `DOCIDTOID` takes
    no key, so it answers from whichever shard receives it, while `HSET doc1` is routed by
    hash slot. In a cluster the two would not be talking about the same shard.
    """
    if env.env == 'existing-env':
        env.skip()

    def docid_progression(module_args):
        """(subkeys, first, after a non-schema write, after a schema write) for one server."""
        server = Env(moduleArgs=module_args) if module_args else Env()
        subkeys = server.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS')
        conn = getConnectionByEnv(server)
        server.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')
        conn.execute_command('HSET', 'doc1', 'test', 'foo')
        first = server.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')
        # Outside the schema: nothing indexed can have changed.
        conn.execute_command('HSET', 'doc1', 'testtest', 'foo')
        unindexed = server.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')
        # In the schema: has to be reindexed.
        conn.execute_command('HSET', 'doc1', 'test', 'bar')
        indexed = server.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')
        server.stop()
        return (subkeys, first, unindexed, indexed)

    default = docid_progression(None)
    enabled = docid_progression('PARTIAL_INDEXED_DOCS 1')

    # The equality holds on any server: whatever the channel, the deprecated argument must not
    # change the outcome. That is the claim this test is named for.
    env.assertEqual(default, enabled,
                    message=f'the deprecated argument changed behaviour: {default} vs {enabled}')

    subkeys, first, unindexed, indexed = default
    if subkeys:
        env.assertEqual(unindexed, first,
                        message='a write touching no indexed field should not reindex by default')
    else:
        # No change set to reason from, so the skip correctly declines and the whole document is
        # reindexed. Asserting an unchanged doc-id here would fail on correct behaviour.
        env.assertGreater(unindexed, first,
                          message='without subkey notifications every write reindexes')
    env.assertGreater(indexed, first,
                      message='a write to a schema field must still reindex')

@skip(cluster=True)
def testAliasedFieldWriteIsQueryable(env):
    """A write to an aliased field's hash path must reach the index, not just the doc table.

    A change set names the hash field the command wrote -- the field's path. The schema knows
    the field by its `AS` alias, so matching the alias instead finds nothing, the write looks
    like it touched nothing indexed, and the reindex is skipped. The document then answers
    queries with its previous value.

    The doc-id is checked because that is what the skip decision moves, and the search result
    because that is what a user sees. Neither alone says enough: a new doc-id with stale terms
    would pass the first, and the second could be satisfied by a reindex that happened for an
    unrelated reason.

    Standalone only, as with the other `DOCIDTOID` assertions in this file.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'AS', 'renamed', 'TEXT').ok()

    conn.execute_command('HSET', 'doc1', 'title', 'hello')
    first = env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')
    env.expect('FT.SEARCH', 'idx', '@renamed:hello', 'NOCONTENT').equal([1, 'doc1'])

    # The command writes `title`; the schema calls the field `renamed`.
    conn.execute_command('HSET', 'doc1', 'title', 'goodbye')

    env.assertGreater(env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1'), first,
                      message='writing an aliased field must reindex the document')
    env.expect('FT.SEARCH', 'idx', '@renamed:goodbye', 'NOCONTENT').equal([1, 'doc1'])
    env.expect('FT.SEARCH', 'idx', '@renamed:hello', 'NOCONTENT').equal([0])

@skip(cluster=True)
def testPlainHashNotificationsFallback(env):
    """The degraded path still indexes, and the probe admits to being on it.

    A server without subkey notifications takes hash events over the plain channel with no
    change set, so every write reindexes the whole document. That is what an older Redis does
    in production, and no CI lane can reach it -- every one of them runs a Redis that has the
    API. `_FT.DEBUG FORCE_PLAIN_HASH_NOTIFICATIONS` selects that channel anyway so it can be
    tested. It has to be set before the first index, which is when the channel is chosen.

    Two claims. The probe reports the path actually taken rather than the server's capability,
    which is what lets a test tell the two apart at all. And on the plain channel a write
    touching no indexed field still reindexes -- the skip needs a change set, and correctly
    declines to skip without one.
    """
    if env.env == 'existing-env':
        env.skip()

    # (A) On the subkey channel: the probe says so, and a write to no indexed field is skipped.
    subkey_env = Env()
    subkey_env.assertEqual(subkey_env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 1,
                           message='CI runs a Redis with the API, so the subkey channel must be in use')
    conn = getConnectionByEnv(subkey_env)
    subkey_env.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')
    conn.execute_command('HSET', 'doc1', 'test', 'foo')
    first = subkey_env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')
    conn.execute_command('HSET', 'doc1', 'untouched_by_the_index', 'x')
    subkey_env.assertEqual(subkey_env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1'), first,
                           message='with a change set, a write to no indexed field is skipped')
    subkey_env.stop()

    # (B) Forced onto the plain channel: no change set, so the same write reindexes.
    # `freshEnv` because the lever is now a debug command rather than a module argument: with
    # identical arguments RLTest hands back the server from (A), whose channel is already chosen
    # and whose index already exists.
    plain_env = Env(freshEnv=True)
    plain_env.expect(debug_cmd(), 'FORCE_PLAIN_HASH_NOTIFICATIONS', '1').ok()
    plain_env.assertEqual(plain_env.cmd(debug_cmd(), 'HASH_SUBKEY_NOTIFICATIONS'), 0,
                          message='forced onto the plain channel, the probe must not claim otherwise')
    conn = getConnectionByEnv(plain_env)
    plain_env.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')

    # Too late to change the channel now, and saying so is the point: a silently ignored set
    # would leave a later test believing it was on the plain channel when it was not.
    plain_env.expect(debug_cmd(), 'FORCE_PLAIN_HASH_NOTIFICATIONS', '0').error().contains(
        'already subscribed')
    conn.execute_command('HSET', 'doc1', 'test', 'foo')
    first = plain_env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1')

    conn.execute_command('HSET', 'doc1', 'untouched_by_the_index', 'x')
    plain_env.assertGreater(plain_env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc1'), first,
                            message='without a change set there is nothing to skip on')
    # And the document is still correctly indexed afterwards, which is the point of the fallback.
    plain_env.expect('FT.SEARCH', 'idx', 'foo', 'NOCONTENT').equal([1, 'doc1'])

    conn.execute_command('HSET', 'doc1', 'test', 'bar')
    plain_env.expect('FT.SEARCH', 'idx', 'bar', 'NOCONTENT').equal([1, 'doc1'])
    plain_env.expect('FT.SEARCH', 'idx', 'foo', 'NOCONTENT').equal([0])
    plain_env.stop()

@skip(cluster=True, no_json=True)
def testJsonWriteIsNeverSkipped(env):
    """A JSON write reindexes the whole document, whatever it touched.

    Subkey notifications are registered for `REDISMODULE_NOTIFY_HASH` alone, so JSON keeps
    arriving over the plain channel with no change set, and the skip correctly declines without
    one. `absentChangeSetNeverSkips` in the C++ tests covers the gate's half of that; what it
    cannot see is which channel a JSON write actually reaches. Subscribing the subkey callback
    to `REDISMODULE_NOTIFY_MODULE` as well would leave that test green while JSON writes started
    being skipped, and the document would answer queries with its previous value.

    Standalone only, as with the other `DOCIDTOID` assertions in this file.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCORE_FIELD', '$.score', 'SCHEMA', '$.t', 'AS', 't', 'TEXT').ok()

    conn.execute_command('JSON.SET', 'doc:1', '$', '{"t":"hello","other":"world"}')
    first = env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc:1')
    env.expect('FT.SEARCH', 'idx', '@t:hello', 'NOCONTENT').equal([1, 'doc:1'])

    # A score path outside the schema is still fully reindexed for JSON.
    conn.execute_command('JSON.SET', 'doc:1', '$.score', '0.5')
    env.assertGreater(env.cmd(debug_cmd(), 'docidtoid', 'idx', 'doc:1'), first,
                      message='a JSON write must reindex even when no indexed path changed')
    env.expect('FT.SEARCH', 'idx', '@t:hello', 'NOCONTENT').equal([1, 'doc:1'])

    env.expect('FT.SEARCH', 'idx', '@t:hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
               'NOCONTENT').equal([1, 'doc:1', '0.5'])

@skip(cluster=True)
def testRestore(env):
    if env.env == 'existing-env':
        env.skip()
    env.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')
    env.expect('HSET doc1 test foo').equal(1)
    env.expect('FT.SEARCH idx foo').equal([1, 'doc1', ['test', 'foo']])
    dump = env.cmd('dump doc1', **{NEVER_DECODE: []})
    env.expect('DEL doc1').equal(1)
    env.expect('FT.SEARCH idx foo').equal([0])
    env.expect('RESTORE', 'doc1', 0, dump)
    env.expect('FT.SEARCH idx foo').equal([1, 'doc1', ['test', 'foo']])

@skip(cluster=True)
def testEvicted(env):
    skipOnCrdtEnv(env)

    # Ignore OOM so this test won't be effected by the OOM
    env.expect('FT.CONFIG', 'SET', 'ON_OOM', 'IGNORE').ok()

    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE idx SCHEMA test TEXT').equal('OK')

    memory = 0
    info = conn.execute_command('INFO MEMORY')
    for line in info.splitlines():
        if 'used_memory:' in line:
            sub = line.split(':')
            memory = int(sub[1])

    conn.execute_command('CONFIG', 'SET', 'MAXMEMORY-POLICY', 'ALLKEYS-RANDOM')
    conn.execute_command('CONFIG', 'SET', 'MAXMEMORY', memory + 150000)
    for i in range(1000):
        env.expect('HSET', f'doc{i}', 'test', 'foo').equal(1)
    res = env.cmd('FT.SEARCH idx foo limit 0 0')
    env.assertLess(res[0], 1000)
    env.assertGreater(res[0], 0)
    conn.execute_command('CONFIG', 'SET', 'MAXMEMORY', 0)

def testSkipInitialScan(env):
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'a', 'test', 'hello', 'text', 'world')

    # Regular
    env.expect('FT.CREATE idx SCHEMA test TEXT').ok()
    waitForIndex(env, 'idx')
    env.assertEqual(toSortedFlatList(env.cmd('FT.SEARCH idx hello')), toSortedFlatList([1, 'a', ['test', 'hello', 'text', 'world']]))
    # SkipInitialIndex
    env.expect('FT.CREATE idx_no_scan SKIPINITIALSCAN SCHEMA test TEXT').ok()
    waitForIndex(env, 'idx_no_scan')
    env.expect('FT.SEARCH idx_no_scan hello').equal([0])
    # Temporary
    env.expect('FT.CREATE temp_idx TEMPORARY 10 SCHEMA test TEXT').ok()
    waitForIndex(env, 'temp_idx')
    env.assertEqual(toSortedFlatList(env.cmd('FT.SEARCH temp_idx hello')), toSortedFlatList([1, 'a', ['test', 'hello', 'text', 'world']]))
    # Temporary & NoInitialIndex
    env.expect('FT.CREATE temp_idx_no_scan SKIPINITIALSCAN TEMPORARY 10 SCHEMA test TEXT').equal('OK')
    waitForIndex(env, 'temp_idx_no_scan')
    env.expect('FT.SEARCH temp_idx_no_scan hello').equal([0])

def testWrongFieldType(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE idx SCHEMA t TEXT n NUMERIC').ok()
    conn.execute_command('HSET', 'a', 't', 'hello', 'n', '42')
    conn.execute_command('HSET', 'b', 't', 'hello', 'n', 'world')

    env.assertEqual(toSortedFlatList(env.cmd('FT.SEARCH idx hello')), toSortedFlatList([1, 'a', ['t', 'hello', 'n', '42']]))

    res_actual = env.cmd('FT.INFO idx')
    res_actual = {res_actual[i]: res_actual[i + 1] for i in range(0, len(res_actual), 2)}
    env.assertEqual(str(res_actual['hash_indexing_failures']), '1')

@skip(cluster=True)
def testDocIndexedInTwoIndexes():
    env = Env(moduleArgs='MAXDOCTABLESIZE 50')
    env.expect('FT.CREATE idx1 SCHEMA t TEXT').ok()
    env.expect('FT.CREATE idx2 SCHEMA t TEXT').ok()

    for i in range(1000):
        env.expect('HSET', 'doc%d' % i, 't', 'foo').equal(1)

    env.expect('FT.DROPINDEX idx2 DD').ok()
    env.expect('FT.SEARCH idx1 foo').equal([0])

    env.expect('FT.DROPINDEX idx1 DD').ok()


@skip(cluster=True)
def testPartialUpdateConfigControlsHashShortcuts(env):
    """Disabling partial updates forces a full reindex even for unrelated HASH writes."""
    env.expect('FT.CREATE', 'idx', 'SCORE_FIELD', 'score', 'PAYLOAD_FIELD', 'payload',
               'SCHEMA', 'body', 'TEXT', 'rank', 'NUMERIC', 'SORTABLE', 'NOINDEX').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'a', 'body', 'hello', 'rank', 1, 'score', '0.1', 'payload', 'old')
    config = 'search-optimize-partial-update'
    original = env.cmd('CONFIG', 'GET', config)[1]
    try:
        for setting, rank, score, payload in [('no', 3, '0.5', 'new'), ('yes', 2, '0.75', 'next')]:
            env.expect('CONFIG', 'SET', config, setting).ok()
            for field, value in [('extra', rank), ('score', score), ('payload', payload), ('rank', rank)]:
                before = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
                conn.execute_command('HSET', 'a', field, value)
                after = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
                if setting == 'no':
                    env.assertGreater(after, before, message=field)
                else:
                    env.assertEqual(after, before, message=field)
            env.expect('FT.SEARCH', 'idx', 'hello', 'SCORER', 'DOCSCORE', 'WITHSCORES',
                       'WITHPAYLOADS', 'NOCONTENT').equal([1, 'a', score, payload])
            env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'rank', 'WITHSORTKEYS',
                       'NOCONTENT').equal([1, 'a', f'#{rank}'])
    finally:
        env.expect('CONFIG', 'SET', config, original).ok()


@skip(cluster=True)
def testNumericSortOnlyUpdate(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT', 'rank', 'NUMERIC',
               'SORTABLE', 'NOINDEX').ok()
    env.cmd('HSET', 'a', 'body', 'hello', 'rank', '1')
    env.cmd('HSET', 'b', 'body', 'hello', 'rank', '2')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
    env.cmd('HSET', 'a', 'rank', '3')
    env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', 'rank', 'NOCONTENT').equal([2, 'b', 'a'])
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), first)
    env.cmd('HSET', 'a', 'rank', 'invalid')
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'b'])


@skip(cluster=True)
def testStringSortOnlyUpdates(env):
    for field_type, options, initial, middle, replacement, order in [
        ('TEXT', [], 'aa', 'mm', 'ZZZZ', ['b', 'a']),
        ('TEXT', ['UNF'], 'aa', 'mm', 'ZZZZ', ['a', 'b']),
        ('TAG', [], 'aa', 'mm', 'ZZZZ,second', ['b', 'a']),
        ('GEO', [], '1,1', '2,2', '30,30', ['b', 'a']),
    ]:
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT', 's', field_type,
                   'SORTABLE', *options, 'NOINDEX').ok()
        env.cmd('HSET', 'a', 'body', 'hello', 's', initial)
        env.cmd('HSET', 'b', 'body', 'hello', 's', middle)
        def memory():
            return float(index_info(env, 'idx')['sortable_values_size_mb'])
        before = memory()
        doc_id = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
        env.cmd('HSET', 'a', 's', replacement)
        env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', 's', 'NOCONTENT').equal([2, *order])
        env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), doc_id)
        env.assertGreater(memory(), before)
        env.cmd('HSET', 'a', 's', initial)
        env.assertEqual(memory(), before)
        if field_type == 'GEO':
            env.cmd('HSET', 'a', 's', '200,200')
            env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'b'])
        env.expect('FT.DROPINDEX', 'idx', 'DD').ok()


@skip(cluster=True)
def testSortOnlyFieldWithIndexedAlias(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 's', 'AS', 'sort', 'TEXT', 'SORTABLE',
               'NOINDEX', 's', 'AS', 'searchable', 'TAG').ok()
    env.cmd('HSET', 'a', 's', 'first')
    env.cmd('HSET', 'a', 's', 'second')
    env.expect('FT.SEARCH', 'idx', '@searchable:{first}', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '@searchable:{second}', 'NOCONTENT').equal([1, 'a'])


@skip(cluster=True)
def testBatchSortOnlyHashUpdate(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT',
               'rank', 'NUMERIC', 'SORTABLE', 'NOINDEX',
               'label', 'AS', 'folded', 'TAG', 'SORTABLE', 'NOINDEX',
               'label', 'AS', 'raw', 'TEXT', 'SORTABLE', 'UNF', 'NOINDEX').ok()
    env.cmd('HSET', 'a', 'body', 'hello', 'rank', 1, 'label', 'aa')
    env.cmd('HSET', 'b', 'body', 'hello', 'rank', 2, 'label', 'mm')
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
    env.cmd('HSET', 'a', 'other', 7, 'rank', 0, 'label', 'ZZ', 'rank', 3)
    for field, order in [('rank', ['b', 'a']), ('folded', ['b', 'a']), ('raw', ['a', 'b'])]:
        env.expect('FT.SEARCH', 'idx', 'hello', 'SORTBY', field, 'NOCONTENT').equal([2, *order])
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), first)
    env.cmd('HSET', 'a', 'rank', 4, 'body', 'updated')
    env.expect('FT.SEARCH', 'idx', 'updated', 'NOCONTENT').equal([1, 'a'])
    env.assertNotEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), first)
    env.cmd('HSET', 'a', 'label', 'new', 'rank', 'invalid')
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'b'])


@skip(cluster=True)
def testVectorSortAndMetadataUpdate(env):
    from struct import pack
    env.expect('FT.CREATE', 'idx', 'SCORE_FIELD', 'score', 'PAYLOAD_FIELD', 'payload',
               'SCHEMA', 'rank', 'NUMERIC', 'SORTABLE', 'NOINDEX', 'v', 'VECTOR', 'FLAT',
               6, 'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    zero, one = pack('ff', 0, 0), pack('ff', 1, 1)
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'a', 'rank', 1, 'v', zero, 'score', '0.1', 'payload', 'old')
    conn.execute_command('HSET', 'b', 'rank', 2, 'v', zero)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
    conn.execute_command('HSET', 'a', 'rank', 3, 'v', one, 'score', '0.75', 'payload', 'new')
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), first)
    env.expect('FT.SEARCH', 'idx', '*', 'SORTBY', 'rank', 'NOCONTENT').equal([2, 'b', 'a'])
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @v $q AS d]', 'PARAMS', 2, 'q', one,
               'RETURN', 1, 'd', 'DIALECT', 2).equal([1, 'a', ['d', '0']])
    env.expect('FT.SEARCH', 'idx', '*', 'INKEYS', 1, 'a', 'SCORER', 'DOCSCORE',
               'WITHSCORES', 'WITHPAYLOADS', 'NOCONTENT').equal([1, 'a', '0.75', 'new'])
    conn.execute_command('HSET', 'a', 'rank', 4, 'v', b'invalid')
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'b'])


@skip(cluster=True)
def testSortOnlyUpdateAfterAlterSkipInitialScan(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'rank', 'NUMERIC', 'SORTABLE', 'NOINDEX').ok()
    env.cmd('HSET', 'a', 'rank', 1, 'title', 'hello')
    env.cmd('HSET', 'b', 'rank', 2)
    first = env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a')
    env.expect('FT.ALTER', 'idx', 'SKIPINITIALSCAN', 'SCHEMA', 'ADD', 'title', 'TEXT').ok()
    env.cmd('HSET', 'a', 'rank', 3)
    env.expect('FT.SEARCH', 'idx', '*', 'SORTBY', 'rank', 'NOCONTENT').equal([2, 'b', 'a'])
    env.assertEqual(env.cmd(debug_cmd(), 'DOCIDTOID', 'idx', 'a'), first)
    env.expect('FT.SEARCH', 'idx', '@title:hello', 'NOCONTENT').equal([0])
    env.cmd('HSET', 'a', 'title', 'hello again')
    env.expect('FT.SEARCH', 'idx', '@title:hello', 'NOCONTENT').equal([1, 'a'])
