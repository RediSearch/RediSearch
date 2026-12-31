# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import os
import subprocess
from includes import *
from common import *
from RLTest import Env

RDBS = [
    'redisearch_1.2.0.rdb',
    'redisearch_1.4.0.rdb',
    'redisearch_1.4.6.rdb',
    'redisearch_1.4.11.rdb',
    'redisearch_1.6.13.rdb',
    'redisearch_1.6.13_with_synonyms.rdb',
    'redisearch_1.8.1.rdb',
    'redisearch_2.0.9.rdb'
]

# Module types used only by pre-2.0 indexes. Their loaders consume and discard the old
# payload, so a key of one of these types must never outlive the upgrade sweep.
LEGACY_MODULE_TYPES = ['ft_invidx', 'numericdx', 'ft_tagidx', 'ft_index0']


def countKeysOfType(env, keyType):
    total = 0
    cursor = 0
    while True:
        cursor, keys = env.cmd('SCAN', cursor, 'TYPE', keyType, 'COUNT', 1000)
        total += len(keys)
        cursor = int(cursor)
        if cursor == 0:
            return total


@skip(cluster=True)
def testRDBCompatibility(env):
    # temp skip for out-of-index

    env = Env(moduleArgs='UPGRADE_INDEX idx; PREFIX 1 tt; LANGUAGE french; LANGUAGE_FIELD MyLang; SCORE 0.5; SCORE_FIELD MyScore; PAYLOAD_FIELD MyPayload; UPGRADE_INDEX idx1')
    # env = Env(moduleArgs=['UPGRADE_INDEX idx', 'PREFIX 1 tt', 'LANGUAGE french', 'LANGUAGE_FIELD MyLang', 'SCORE 0.5', 'SCORE_FIELD MyScore', 'PAYLOAD_FIELD MyPayload', 'UPGRADE_INDEX idx1'])
    # env = Env(moduleArgs=['UPGRADE_INDEX idx; PREFIX 1 tt; LANGUAGE french', 'LANGUAGE_FIELD MyLang', 'SCORE 0.5', 'SCORE_FIELD MyScore', 'PAYLOAD_FIELD MyPayload', 'UPGRADE_INDEX idx1'])
    skipOnExistingEnv(env)
    dbFileName = env.cmd('config', 'get', 'dbfilename')[1]
    dbDir = env.cmd('config', 'get', 'dir')[1]
    rdbFilePath = os.path.join(dbDir, dbFileName)
    if not getRDBFiles(env, RDBS):
        return

    for fileName in RDBS:
        env.stop()
        filePath = os.path.join(REDISEARCH_CACHE_DIR, fileName)
        try:
            os.unlink(rdbFilePath)
        except OSError:
            pass
        os.symlink(filePath, rdbFilePath)
        env.start()
        waitForIndex(env, 'idx')
        env.expect('FT.SEARCH idx * LIMIT 0 0').equal([1000])
        env.expect('DBSIZE').equal(1000)
        res = env.cmd('FT.INFO idx')
        res = {res[i]: res[i + 1] for i in range(0, len(res), 2)}
        env.assertEqual(res['index_definition'], ['key_type', 'HASH', 'prefixes', ['tt'], 'default_language', 'french', 'language_field', 'MyLang', 'default_score', '0.5', 'score_field', 'MyScore', 'payload_field', 'MyPayload', 'indexes_all', 'false'])
        env.assertEqual(res['num_docs'], 1000)
        env.expect('FT.SEARCH', 'idx', 'Short', 'LIMIT', '0', '0').equal([943])
        # The upgrade replaced the loaded doc table and indexed the keyspace again, filling the
        # new table's page store: the root reads the same with the store and without it.
        for query in (('FT.SEARCH', 'idx', 'Short', 'WITHSCORES', 'NOCONTENT', 'LIMIT', 0, 50),
                      ('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', 0, 50),
                      ('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0)):
            env.expect('CONFIG', 'SET', 'search-_doc-table-hot-bypass', 'no').ok()
            withoutStore = env.cmd(*query)
            env.expect('CONFIG', 'SET', 'search-_doc-table-hot-bypass', 'yes').ok()
            env.assertEqual(env.cmd(*query), withoutStore, message=(fileName, query))
        if fileName == 'redisearch_1.6.13_with_synonyms.rdb':
            res = env.cmd('FT.SYNDUMP idx')
            res = {res[i]: res[i + 1] for i in range(0, len(res), 2)}
            env.assertEqual(res, {'term2': ['0'], 'term1': ['0']})

        # The upgrade sweep must not leave legacy module-type keys behind. Such a key
        # cannot be recreated by any command and, before legacy rdb_save callbacks
        # existed, it silently made every subsequent RDB unloadable. MOD-15685.
        for keyType in LEGACY_MODULE_TYPES:
            env.assertEqual(countKeysOfType(env, keyType), 0,
                            message=f'{fileName}: leftover {keyType} keys')

        # Loading a legacy RDB was already covered above; saving one back out was not.
        # Drop the symlink first so SAVE writes a real file instead of overwriting the
        # shared fixture in the cache directory.
        os.unlink(rdbFilePath)
        env.dumpAndReload()
        waitForIndex(env, 'idx')
        env.expect('FT.SEARCH idx * LIMIT 0 0').equal([1000])
        env.expect('DBSIZE').equal(1000)

        env.cmd('flushall')
        env.assertTrue(env.checkExitCode(), message=fileName)

@skip(cluster=True)
def testRDBCompatibility_vecsim():
    # No workers at all, so loading indexes vectors synchronously.
    env = Env(moduleArgs='DEFAULT_DIALECT 2 MIN_OPERATION_WORKERS 0', redisConfigFile=min_maintenance_workers_conf(0))
    skipOnExistingEnv(env)
    dbFileName = env.cmd('config', 'get', 'dbfilename')[1]
    dbDir = env.cmd('config', 'get', 'dir')[1]
    rdbFilePath = os.path.join(dbDir, dbFileName)

    rdbs = ['redisearch_2.4.14_with_vecsim.rdb',
            'redisearch_2.6.9_with_vecsim.rdb',
            'redisearch_8.0_with_vecsim.rdb',
            'redisearch_8.10_with_vecsim.rdb']

    algorithms = ['FLAT', 'HNSW']
    if not getRDBFiles(env, rdbs):
        return

    for fileName in rdbs:
        env.stop()
        filePath = os.path.join(REDISEARCH_CACHE_DIR, fileName)
        try:
            os.unlink(rdbFilePath)
        except OSError:
            pass
        os.symlink(filePath, rdbFilePath)
        env.start()
        waitForIndex(env, 'idx')
        env.expect('FT.SEARCH idx * LIMIT 0 0').equal([100])

        vec_fields = [alg.lower() + '_vec' for alg in algorithms]
        for vec_field in vec_fields:
            env.expect('FT.SEARCH', 'idx', f'*=>[KNN 1000 @{vec_field} $b]', 'PARAMS', '2', 'b', '<<????>>', 'LIMIT', '0', '0').equal([100])
        env.expect('DBSIZE').equal(100)
        res = to_dict(env.cmd('FT.INFO idx'))
        env.assertEqual(res['num_docs'], 100)
        env.assertEqual(res['hash_indexing_failures'], 0)

        expected_attr_info = [[
          'identifier', 'hnsw_vec',
          'attribute', 'hnsw_vec',
          'type', 'VECTOR',
          'algorithm', 'HNSW',
          'data_type', 'FLOAT32',
          'dim', 2,
          'distance_metric', 'L2',
          'M', 16,
          'ef_construction', 200,
          'ef_runtime', 10,
          'alpha', '1',
        ], [
          'identifier', 'flat_vec',
          'attribute', 'flat_vec',
          'type', 'VECTOR',
          'algorithm', 'FLAT',
          'data_type', 'FLOAT32',
          'dim', 2,
          'distance_metric', 'L2',
        ]]
        assertInfoField(env, 'idx', 'attributes', expected_attr_info)

        # A legacy HNSW field must remain loadable after saving in the current format.
        os.unlink(rdbFilePath)
        env.dumpAndReload()
        waitForIndex(env, 'idx')
        for vec_field in vec_fields:
            env.expect('FT.SEARCH', 'idx', f'*=>[KNN 1000 @{vec_field} $b]',
                       'PARAMS', '2', 'b', '<<????>>', 'LIMIT', '0', '0').equal([100])
        assertInfoField(env, 'idx', 'attributes', expected_attr_info)
        env.expect('DBSIZE').equal(100)

        env.cmd('flushall')
        env.assertTrue(env.checkExitCode())
