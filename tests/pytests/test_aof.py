# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from RLTest import Env
import os
import random
from includes import *
from common import getConnectionByEnv, skip, waitForIndex, toSortedFlatList


def aofTestCommon(env, reloadfn):
        # TODO: Change this attribute in rmtest
        conn = getConnectionByEnv(env)
        env.cmd('ft.create', 'idx', 'ON', 'HASH', 'schema', 'field1', 'text', 'field2', 'numeric')
        for x in range(1, 10):
            conn.execute_command('hset', f'doc{x}', 'field1', f'myText{x}', 'field2', 20 * x)

        reloadfn()
        waitForIndex(env, 'idx')
        exp = [9, 'doc1', ['field1', 'myText1', 'field2', '20'], 'doc2', ['field1', 'myText2', 'field2', '40'],
                   'doc3', ['field1', 'myText3', 'field2', '60'], 'doc4', ['field1', 'myText4', 'field2', '80'],
                   'doc5', ['field1', 'myText5', 'field2', '100'], 'doc6', ['field1', 'myText6', 'field2', '120'],
                   'doc7', ['field1', 'myText7', 'field2', '140'], 'doc8', ['field1', 'myText8', 'field2', '160'],
                   'doc9', ['field1', 'myText9', 'field2', '180']]

        reloadfn()
        waitForIndex(env, 'idx')
        ret = env.cmd('ft.search', 'idx', 'myt*')
        env.assertEqual(toSortedFlatList(ret), toSortedFlatList(exp))

def testAof():
    env = Env(useAof=True)
    aofTestCommon(env, lambda: env.restartAndReload())


def testRawAof():
    env = Env(useAof=True)
    if env.env == 'existing-env':
        env.skip()
    aofTestCommon(env, lambda: env.broadcast('debug', 'loadaof'))


def testRewriteAofSortables():
    env = Env(useAof=True)
    env.cmd('FT.CREATE', 'idx', 'ON', 'HASH',
            'schema', 'field1', 'TEXT', 'SORTABLE', 'num1', 'NUMERIC', 'SORTABLE')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('FT.ADD', 'idx', 'doc', 1.0, 'FIELDS', 'field1', 'Hello World')
    env.restartAndReload()
    env.broadcast('SAVE')

    # Load some documents
    for x in range(100):
        con.execute_command('FT.ADD', 'idx', f'doc{x}', 1.0, 'FIELDS',
                'field1', f'txt{random.random()}',
                'num1', random.random())
    for sspec in [('field1', 'asc'), ('num1', 'desc')]:
        cmd = ['FT.SEARCH', 'idx', 'txt', 'SORTBY', sspec[0], sspec[1]]
        res = env.cmd(*cmd)
        env.restartAndReload()
        res2 = env.cmd(*cmd)
        env.assertEqual(res, res2)


def testAofRewriteSortkeys():
    env = Env(useAof=True)
    env.cmd('FT.CREATE', 'idx', 'ON', 'HASH',
            'SCHEMA', 'foo', 'TEXT', 'SORTABLE', 'bar', 'TAG')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('FT.ADD', 'idx', '1', '1', 'FIELDS', 'foo', 'A', 'bar', '1')
    con.execute_command('FT.ADD', 'idx', '2', '1', 'fields', 'foo', 'B', 'bar', '1')

    res_exp = env.cmd('FT.SEARCH', 'idx', '@bar:{1}', 'SORTBY', 'foo', 'ASC',
                      'RETURN', '1', 'foo', 'WITHSORTKEYS')

    env.restartAndReload()
    waitForIndex(env, 'idx')
    res_got = env.cmd('FT.SEARCH', 'idx', '@bar:{1}', 'SORTBY', 'foo', 'ASC',
                      'RETURN', '1', 'foo', 'WITHSORTKEYS')

    env.assertEqual(res_exp, res_got)


def testAofRewriteTags():
    env = Env(useAof=True)
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'ON', 'HASH',
            'SCHEMA', 'foo', 'TEXT', 'SORTABLE', 'bar', 'TAG')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('FT.ADD', 'idx', '1', '1', 'FIELDS', 'foo', 'A', 'bar', '1')
    con.execute_command('FT.ADD', 'idx', '2', '1', 'fields', 'foo', 'B', 'bar', '1')

    info_a = to_dict(env.cmd('FT.INFO', 'idx'))
    env.restartAndReload()
    info_b = to_dict(env.cmd('FT.INFO', 'idx'))
    env.assertEqual(info_a['attributes'], info_b['attributes'])

    # Try to drop the schema
    env.cmd('FT.DROP', 'idx')

    conn.execute_command('del', '1')
    conn.execute_command('del', '2')

    # Try to create it again - should work!
    env.cmd('FT.CREATE', 'idx', 'ON', 'HASH',
            'SCHEMA', 'foo', 'TEXT', 'SORTABLE', 'bar', 'TAG')
    con.execute_command('FT.ADD', 'idx', '1', '1', 'FIELDS', 'foo', 'A', 'bar', '1')
    con.execute_command('FT.ADD', 'idx', '2', '1', 'fields', 'foo', 'B', 'bar', '1')
    res = env.cmd('FT.SEARCH', 'idx', '@bar:{1}', 'SORTBY', 'foo', 'ASC',
                  'RETURN', '1', 'foo', 'WITHSORTKEYS')
    env.assertEqual([2, '1', '$a', ['foo', 'A'],
                     '2', '$b', ['foo', 'B']], res)


def to_dict(r):
    return {r[i]: r[i + 1] for i in range(0, len(r), 2)}


def _incr_aof_path(env):
    conn = env.getConnection()
    aof_dir = os.path.join(conn.execute_command('CONFIG', 'GET', 'dir')[1],
                           conn.execute_command('CONFIG', 'GET', 'appenddirname')[1])
    manifest = conn.execute_command('CONFIG', 'GET', 'appendfilename')[1] + '.manifest'
    with open(os.path.join(aof_dir, manifest)) as f:
        # Each line is key/value pairs: file <name> seq <n> type <b|h|i> [startoffset <n>].
        entries = [dict(zip(line.split()[::2], line.split()[1::2])) for line in f]
    return os.path.join(aof_dir, [e['file'] for e in entries if e.get('type') == 'i'][-1])


@skip(cluster=True)
def testAofReplayKeepsNulNamedIndexAndAlias():
    """An AOF written by a version that accepted NUL bytes in index names and aliases must still
    recreate them on replay, even though clients can no longer create such names."""
    env = Env(useAof=True)
    if env.env == 'existing-env':
        env.skip()
    env.expect('CONFIG', 'SET', 'appendfsync', 'always').ok()
    # Same lengths as the NUL names, so swapping them keeps the RESP framing valid.
    name, alias = b'idx\x00A', b'al\x00A'
    env.expect('FT.CREATE', 'idx_A', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT').ok()
    # Alias targets are still looked up only up to a NUL, so older versions could alias only an
    # index with a plain name.
    env.expect('FT.CREATE', 'plain', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'al_A', 'plain').ok()

    path = _incr_aof_path(env)
    with open(path, 'rb') as f:
        logged = f.read()
    env.assertEqual(logged.count(b'idx_A'), 1)
    env.assertEqual(logged.count(b'al_A'), 1)
    with open(path, 'r+b') as f:
        f.write(logged.replace(b'idx_A', name).replace(b'al_A', alias))

    env.expect('DEBUG', 'LOADAOF').ok()
    # FT._LIST prints names only up to the NUL, so check the count instead.
    env.assertEqual(len(env.cmd('FT._LIST')), 2, message='replayed index was not recreated')
    env.expect('FT.ALIASDEL', alias).ok()
    env.expect('FT.DROPINDEX', name).ok()
    env.expect('FT._LIST').equal(['plain'])


@skip(cluster=True)
def testAofReplayKeepsIndexWithHnswMOutOfRange():
    """An AOF written by a version that accepted HNSW M 1 must still recreate the index on
    replay, even though clients can no longer create it, so its other fields keep working."""
    env = Env(useAof=True)
    if env.env == 'existing-env':
        env.skip()
    env.expect('CONFIG', 'SET', 'appendfsync', 'always').ok()
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT',
               'v', 'VECTOR', 'HNSW', '8', 'TYPE', 'FLOAT32', 'DIM', '4', 'DISTANCE_METRIC', 'L2',
               'M', '61').ok()
    env.expect('FT.CREATE', 'rejected', 'SCHEMA', 'v', 'VECTOR', 'HNSW', '8', 'TYPE', 'FLOAT32',
               'DIM', '4', 'DISTANCE_METRIC', 'L2', 'M', '1').error().contains('`M`')

    path = _incr_aof_path(env)
    with open(path, 'rb') as f:
        logged = f.read()
    env.assertEqual(logged.count(b'$2\r\n61\r\n'), 1)
    with open(path, 'r+b') as f:
        f.truncate()
        f.write(logged.replace(b'$2\r\n61\r\n', b'$1\r\n1\r\n'))

    env.expect('DEBUG', 'LOADAOF').ok()
    env.expect('FT._LIST').equal(['idx'])
    env.expect('HSET', 'doc', 't', 'hello').equal(1)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc'])


@skip(cluster=True)
def testAofReplayKeepsIndexWithSvsGraphDegreeOutOfRange():
    """An AOF written by a version that accepted any SVS GRAPH_MAX_DEGREE must still recreate the
    index on replay, even though clients can no longer create it, so its other fields keep working."""
    env = Env(useAof=True)
    if env.env == 'existing-env':
        env.skip()
    env.expect('CONFIG', 'SET', 'appendfsync', 'always').ok()
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT',
               'v', 'VECTOR', 'SVS-VAMANA', '8', 'TYPE', 'FLOAT32', 'DIM', '4',
               'DISTANCE_METRIC', 'L2', 'GRAPH_MAX_DEGREE', '61').ok()
    env.expect('FT.CREATE', 'rejected', 'SCHEMA', 'v', 'VECTOR', 'SVS-VAMANA', '8',
               'TYPE', 'FLOAT32', 'DIM', '4', 'DISTANCE_METRIC', 'L2',
               'GRAPH_MAX_DEGREE', '3').error().contains('`GRAPH_MAX_DEGREE`')

    path = _incr_aof_path(env)
    with open(path, 'rb') as f:
        logged = f.read()
    env.assertEqual(logged.count(b'$2\r\n61\r\n'), 1)
    with open(path, 'r+b') as f:
        f.truncate()
        f.write(logged.replace(b'$2\r\n61\r\n', b'$1\r\n3\r\n'))

    env.expect('DEBUG', 'LOADAOF').ok()
    env.expect('FT._LIST').equal(['idx'])
    env.expect('HSET', 'doc', 't', 'hello').equal(1)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc'])
