# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import copy

from common import *

READ_SEARCH_COMMANDS = ['FT.SEARCH', 'FT.AGGREGATE', 'FT.CURSOR',
                 'FT.PROFILE', 'FT.SUGGET', 'FT.SUGLEN', 'FT.HYBRID']
WRITE_SEARCH_COMMANDS = ['FT.DROPINDEX', 'FT.SUGADD', 'FT.SUGDEL']

def test_acl_category(env):
    """Test that the `search` category was added appropriately in module
    load"""
    res = env.cmd('ACL', 'CAT')
    env.assertContains('search', res)

@skip(redis_less_than="7.9.227")
def test_acl_search_commands(env):
    """Tests that the RediSearch commands are registered to the `search`
    ACL category"""

    # `search` command category
    res = env.cmd('ACL', 'CAT', 'search')
    commands = [
        'FT.EXPLAINCLI', 'FT.SPELLCHECK', 'FT.SYNUPDATE', 'FT.ALIASUPDATE',
        'FT._LIST', 'FT.ALIASADD', 'FT.SEARCH', 'FT.INFO', 'FT.SUGDEL',
        'FT.DICTDUMP', 'FT.EXPLAIN', 'FT.AGGREGATE', 'FT.HYBRID', 'FT.SUGLEN',
        'FT.PROFILE', 'FT.ALTER', 'FT.SUGGET', 'FT.DICTDEL', 'FT.CURSOR',
        'FT.ALIASDEL', 'FT.SUGADD', 'FT.SYNDUMP', 'FT.CREATE', 'FT.DICTADD',
        'FT._ALIASDELIFX', 'FT._CREATEIFNX', 'FT._ALIASADDIFNX', 'FT._ALTERIFNX',
        'FT._DROPINDEXIFX', 'FT.DROPINDEX', 'FT.TAGVALS', 'FT._DROPIFX',
        'FT.DROP', 'FT.GET', 'FT.SYNADD', 'FT.ADD', 'FT.MGET', 'FT.DEL',
        '_FT.CONFIG', '_FT.DEBUG', 'FT.SAFEADD', 'FT.ALIASLIST'
    ]
    if not env.isCluster():
        if RS_TEST_ENTERPRISE:
            # These are unrelated: FT.CONFIG has no public alias on enterprise
            # (only _FT.CONFIG, already in the base list above), while
            # FT._RESTOREIFNX is separately registered as public there.
            commands.append('FT._RESTOREIFNX')
        else:
            commands.append('FT.CONFIG')
    if env.env != 'enterprise':
        commands.extend(['search.CLUSTERINFO', 'search.CLUSTERREFRESH'])
        if RS_TEST_ENTERPRISE:
            # Internal (so outside every ACL category) on OSS only
            commands.append('search.CLUSTERSET')

    # Use a set since the order of the response is not consistent.
    env.assertEqual(set(res), set(commands))

    # Check that one of our commands is listed in a non-search category (sanity)
    res = env.cmd('ACL', 'CAT', 'read')
    env.assertTrue('FT.SEARCH' in res)

def test_acl_non_default_user(env):
    """Tests that a user with a non-default ACL can't access the search
    category"""

    with env.getClusterConnectionIfNeeded() as conn:
        # Create a user with no command permissions (full keyspace and pubsub access)
        conn.execute_command('ACL', 'SETUSER', 'test', 'on', '>123', '~*', '&*')
        res = conn.execute_command('AUTH', 'test', '123')
        env.assertEqual(res, True)

        # Such a user shouldn't be able to run any RediSearch commands (or any other commands)
        try:
            conn.execute_command('FT.SEARCH', 'idx', '*')
            env.assertTrue(False)
        except Exception as e:
            env.assertEqual("User test has no permissions to run the 'FT.SEARCH' command", str(e))

        # Add `test` read permissions
        conn.execute_command('AUTH', 'default', '')
        conn.execute_command('ACL', 'SETUSER', 'test', '+@read')
        conn.execute_command('AUTH', 'test', '123')

        # `test` should now be able to run `read` commands like `FT.SEARCH', but not
        # `search` (only) commands like `FT.CREATE`
        for cmd in READ_SEARCH_COMMANDS:
            try:
                conn.execute_command(cmd)
                env.assertTrue(False) # Fail due to incomplete command, not permissions-related
            except Exception as e:
                env.assertNotContains("User test has no permissions to run", str(e))

        # `test` should not be able to run `search` commands that are not `read`,
        # like `FT.CREATE`
        try:
            conn.execute_command('FT.CREATE', 'idx', 'SCHEMA', 'txt', 'TEXT')
            env.assertTrue(False)
        except Exception as e:
            env.assertContains("User test has no permissions to run the 'FT.CREATE' command", str(e))

        # Let's add `write` permissions to `test`
        conn.execute_command('AUTH', 'default', '')
        conn.execute_command('ACL', 'SETUSER', 'test', '+@write')
        conn.execute_command('AUTH', 'test', '123')

        # `test` should now be able to run `write` commands
        for cmd in WRITE_SEARCH_COMMANDS:
            try:
                res = conn.execute_command(cmd)
                # Should still fail due to incomplete command, not permissions-related
                env.assertTrue(False)
            except Exception as e:
                env.assertNotContains("User test has no permissions", str(e))

        # Add `test` search permissions
        conn.execute_command('AUTH', 'default', '')
        conn.execute_command('ACL', 'SETUSER', 'test', '+@search')
        conn.execute_command('AUTH', 'test', '123')

        # `test` should now be able to run `search` commands like `FT.CREATE`
        res = conn.execute_command('FT.CREATE', 'idx', 'SCHEMA', 'txt', 'TEXT')
        env.assertEqual(res, 'OK')
        res = conn.execute_command('FT.SEARCH', 'idx', '*')
        env.assertEqual(res, [0])

def test_sug_commands_acl(env):
    """Tests that our FT.SUG* commands are properly validated for ACL key
    permissions.
    """

    with env.getClusterConnectionIfNeeded() as conn:
        # Create a suggestion key
        res = conn.execute_command('FT.SUGADD', 'test_key', 'hello world', '1')
        env.assertEqual(res, 1)

        # Create an ACL user without permissions to the key we're going to use
        res = conn.execute_command('ACL', 'SETUSER', 'test_user', 'on', '>123', '~h:*', '&*', '+@all')
        env.assertEqual(res, 'OK')
        res = conn.execute_command('AUTH', 'test_user', '123')
        env.assertEqual(res, True)
        try:
            res = conn.execute_command('FT.SUGADD', 'test_key_2', 'hello world', '1')
            env.assertTrue(False)
        except Exception as e:
            env.assertEqual(str(e), "No permissions to access a key")

        # Test that `test_user` can create a key it has permissions to access
        res = conn.execute_command('FT.SUGADD', 'h:test_key', 'hello world', '1')
        env.assertEqual(res, 1)

        # Test other `FT.SUG*` commands. They should fail on `test_key` but
        # succeed on `h:test_key`
        # FT.SUGGET
        try:
            conn.execute_command('FT.SUGGET', 'test_key', 'hello')
            env.assertTrue(False)
        except Exception as e:
            env.assertEqual(str(e), "No permissions to access a key")
        res = conn.execute_command('FT.SUGGET', 'h:test_key', 'hello')
        env.assertEqual(res, ['hello world'])

        # FT.SUGLEN
        try:
            conn.execute_command('FT.SUGLEN', 'test_key')
            env.assertTrue(False)
        except Exception as e:
            env.assertEqual(str(e), "No permissions to access a key")
        res = conn.execute_command('FT.SUGLEN', 'h:test_key')
        env.assertEqual(res, 1)

        # FT.SUGDEL
        try:
            conn.execute_command('FT.SUGDEL', 'test_key', 'hello world')
            env.assertTrue(False)
        except Exception as e:
            env.assertEqual(str(e), "No permissions to access a key")
        res = conn.execute_command('FT.SUGDEL', 'h:test_key', 'hello world')
        env.assertEqual(res, 1)

def test_internal_commands(env):
    """
    Tests that internal commands are not allowed for non-internal
    connections, and are by internal connections.
    """

    # Internal commands are treated as unknown commands for non-internal
    # connections
    env.expect('_FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT').error().contains("unknown command")

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT').ok()
    # On enterprise _FT.SEARCH is proxy-filtered rather than internal, so it's
    # reachable when talking directly to the shard (as this test does).
    if not RS_TEST_ENTERPRISE:
        env.expect('_FT.SEARCH', 'idx', '*').error().contains("unknown command")

    # Promote the connection to internal
    env.expect('DEBUG', 'MARK-INTERNAL-CLIENT').ok()
    slots = generate_slots(range(0, int((2**14)/env.shardsCount)))
    env.expect('_FT.SEARCH', 'idx', '*', '_SLOTS_INFO', slots).equal([0])


@skip(redis_less_than="8.0")
def test_acl_key_permissions_validation(env):
    """Tests that the key permission validation works properly"""

    conn = env.getClusterConnectionIfNeeded()

    # Create an ACL user with partial key-space permissions
    env.expect('ACL', 'SETUSER', 'test', 'on', '>123', '~h:*', '&*', '+@all').ok()

    # Create an index on the key the user does not have permissions to access
    # and one that it can access
    no_perm_index = 'noPermIdx'
    perm_index = 'permIdx'
    no_perm_index_to_drop = 'index_to_drop'
    def create_index(env, index_name, prefixes=None):
        prefix_clause = ['PREFIX', len(prefixes), *prefixes] if prefixes else []
        env.expect(
            'FT.CREATE', index_name, *prefix_clause,\
            'SCHEMA', 'n', 'NUMERIC', 'embedding', 'VECTOR', 'FLAT', 6,\
            'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2'
        ).ok()
    create_index(env, no_perm_index)
    create_index(env, perm_index, ['h:'])

    # Create another index an alias for it, that will soon be dropped.
    create_index(env, no_perm_index_to_drop)

    # Authenticate as the user
    env.expect('AUTH', 'test', '123').true()

    # The `test` user should not be able to access the index, with any of the
    # following commands:
    index_commands = [
        ['FT.AGGREGATE', no_perm_index, '*'],
        ['FT.INFO', no_perm_index],
        ['FT.SEARCH', no_perm_index, '*'],
        ['FT.HYBRID', no_perm_index, 'SEARCH', '*', 'VSIM' ,'@embedding', '$BLOB',\
         'PARAMS', "2", "BLOB", b"\x9a\x99\x99\x3f\xcd\xcc\x4c\x3e"],
        ['FT.PROFILE', no_perm_index, 'AGGREGATE', 'QUERY', '*'],
        ['FT.PROFILE', no_perm_index, 'SEARCH', 'QUERY', '*'],
        ['FT.CURSOR', 'READ', no_perm_index, '555'],
        ['FT.CURSOR', 'DEL', no_perm_index, '555'],
        ['FT.CURSOR', 'GC', no_perm_index, '555'],
        ['FT.SPELLCHECK', no_perm_index, 'name'],
        ['FT.ALIASADD', 'myAlias', no_perm_index],
        ['FT.ALIASUPDATE', 'myAlias', no_perm_index],
        ['FT.ALIASLIST', no_perm_index],
        ['FT.ALTER', no_perm_index, 'SCHEMA', 'ADD', 'n2', 'NUMERIC', 'SORTABLE'],
        ['FT.ALTER', no_perm_index, 'CONFIG', 'SET', 'search-thread-gc-run-interval', '100'],
        ['FT.EXPLAIN', no_perm_index, '*'],
        ['FT.EXPLAINCLI', no_perm_index, '*'],
        ['FT.INFO', no_perm_index],
        ['FT.SAFEADD', no_perm_index, 'h:doc1', '1.0', 'FIELDS', 'n', '5'],
        ['FT.ADD', no_perm_index, 'h:doc1', '1.0', 'FIELDS', 'n', '5'],
        ['FT.GET', no_perm_index, 'h:doc1'],
        ['FT.DEL', no_perm_index, 'h:doc1'],
        ['FT.DROPINDEX', no_perm_index_to_drop],
    ]
    for command in index_commands:
        env.expect(*command).error().contains("User does not have the required permissions")

    # the `test` user should be able to execute all commands that do not refer to a
    # specific index
    non_index_commands = [
        [config_cmd(), 'GET', 'TIMEOUT'],
        [config_cmd(), 'SET', 'TIMEOUT', '1000'],
        ['FT.CREATE', 'idx2', 'SCHEMA', 'n', 'NUMERIC'],
        ['FT.DICTADD', 'dict', 'hello'],
        ['FT.DICTDEL', 'dict', 'hello'],
        ['FT.DICTDUMP', 'dict'],
        ['FT.ALIASADD', 'myAlias', perm_index], # Added so we can call `ALIASDEL` next
        ['FT.ALIASDEL', 'myAlias'],
        # (Comfort hack) We use the hash tag {3} so we are able to use `env.cmd`
        # since we will not be able to use the cluster connection for the config
        # commands.
        ['FT.SUGADD', 'h:sug{3}', 'hello', '1'],
        ['FT.SUGDEL', 'h:sug{3}', 'hello'],
        ['FT.SUGGET', 'h:sug{3}', 'hello'],
        ['FT.SUGLEN', 'h:sug{3}']
    ]
    for command in non_index_commands:
        # We expect no errors, and don't care about the return value.
        env.expect(*command).noError()

    # Modify the `DROPINDEX` command that does not have the same index
    index_commands[-1][1] = perm_index

    # The `test` user should also be able to access the index it has permissions
    # to access.
    for command in index_commands:
        # Switch the index name to the one the user has permissions to access
        if no_perm_index in command:
            command[command.index(no_perm_index)] = perm_index
        try:
            env.cmd(*command)
        except Exception as e:
            # Assert that the error is one of the expected errors
            # What we DON'T want to see is a permissions error
            possible_errors = [
                "Cursor not found",
                "Cursor does not exist",
                "Document already exists",
            ]
            env.assertTrue(any([err in str(e) for err in possible_errors]))

@skip(cluster=False)
def test_clusterset_requires_internal_connection(env):
    """A user with the `search` category must not be able to change the
    coordinator topology; internal connections still can."""
    if RS_TEST_ENTERPRISE or env.env == 'enterprise':
        # Enterprise keeps SEARCH.CLUSTERSET public and excludes it from the proxy instead
        env.skip()
    env.cmd(debug_cmd(), 'PAUSE_TOPOLOGY_UPDATER')
    validation_timeout = env.cmd(config_cmd(), 'GET', 'TOPOLOGY_VALIDATION_TIMEOUT')[0][1]
    # Don't wait for the unreachable topology below to be validated
    env.cmd(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', 1)
    topology = env.cmd('SEARCH.CLUSTERINFO')
    unreachable_topology = ['SEARCH.CLUSTERSET', 'MYID', '1', 'RANGES', '1',
                            'SHARD', '1', 'SLOTRANGE', '0', '16383',
                            'ADDR', '127.0.0.1:9', 'MASTER']

    conn = env.getConnection()
    conn.execute_command('ACL', 'SETUSER', 'searcher', 'on', '>pass', '~*', '&*', '+@search')
    try:
        conn.execute_command('AUTH', 'searcher', 'pass')
        try:
            conn.execute_command(*unreachable_topology)
            env.assertTrue(False, message='SEARCH.CLUSTERSET accepted a topology from a search user')
        except redis.ResponseError as e:
            env.assertContains('unknown command', str(e))
        env.assertEqual(env.cmd('SEARCH.CLUSTERINFO'), topology)
        search_commands = [cmd.lower() for cmd in env.cmd('ACL', 'CAT', 'search')]
        env.assertFalse('search.clusterset' in search_commands)

        env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
        env.expect(*unreachable_topology).ok()
        wait_for_condition(
            lambda: (env.cmd('SEARCH.CLUSTERINFO')[5][0][7] == 9, {}),
            'Failed waiting for topology to be applied'
        )
    finally:
        # Restore the real topology and settings for the following tests
        env.cmd('SEARCH.CLUSTERREFRESH')
        env.cmd(debug_cmd(), 'RESUME_TOPOLOGY_UPDATER')
        env.cmd(config_cmd(), 'SET', 'TOPOLOGY_VALIDATION_TIMEOUT', validation_timeout)
        env.cmd('ACL', 'DELUSER', 'searcher')


@skip(redis_less_than="8.0")
def test_debug_checks_index_permissions(env):
    """Debug commands respect index prefixes, including before query fan-out."""
    command = debug_cmd()
    env.expect('FT.CREATE', 'public_idx', 'ON', 'HASH', 'PREFIX', 1, 'public:',
               'SCHEMA', 't', 'TEXT').ok()
    public_indexes = env.cmd(command, 'INDEXES')
    shard_connections = env.getOSSMasterNodesConnectionList()
    unstable_settings = [conn.execute_command('CONFIG', 'GET', 'search-enable-unstable-features')[1]
                         for conn in shard_connections]
    try:
        enable_unstable_features(env)
        env.expect('FT.CREATE', 'private_idx', 'ON', 'HASH', 'PREFIX', 1, 'private:',
                   'SCHEMA', 't', 'TEXT', 'NOSTEM', 'WITHSUFFIXTRIE',
                   'n', 'NUMERIC', 'tag', 'TAG', 'shape', 'GEOSHAPE', 'FLAT',
                   'sp', 'SPARSEVECTOR', 4, 'DIM', 2, 'DISTANCE_METRIC', 'IP',
                   'v', 'VECTOR', 'HNSW', 6,
                   'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    finally:
        for conn, setting in zip(shard_connections, unstable_settings):
            conn.execute_command('CONFIG', 'SET', 'search-enable-unstable-features', setting)
    env.expect('FT.CREATE', 'private_temp', 'ON', 'HASH', 'PREFIX', 1, 'private:temp:',
               'TEMPORARY', 3600, 'SCHEMA', 't', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'private:1', 't', 'acquisition zephyr',
                         'n', 1, 'tag', 'category', 'v', bytes(8))
    env.expect('FT.ALIASADD', 'private_alias', 'private_idx').ok()
    env.expect('ACL', 'SETUSER', 'debug_user', 'reset', 'on', '>pass',
               '~public:*', '+@search').ok()
    env.expect('AUTH', 'debug_user', 'pass').true()
    try:
        env.assertContains('DUMP_TERMS', env.cmd(command, 'HELP'))
        env.cmd(command, 'WORKERS', 'STATS')
        env.expect('FT.SEARCH', 'private_idx', '*').error().contains('permissions')
        commands = [
            ['DUMP_TERMS', 'private_idx'],
            ['DUMP_TERMS', 'private_alias'],
            ['DUMP_INVIDX', 'private_idx', 'zephyr'],
            ['INVIDX_SUMMARY', 'private_idx', 'zephyr'],
            ['DUMP_NUMIDX', 'private_idx', 'n'],
            ['DUMP_NUMIDXTREE', 'private_idx', 'n'],
            ['NUMIDX_SUMMARY', 'private_idx', 'n'],
            ['SPEC_INVIDXES_INFO', 'private_idx'],
            ['DUMP_TAGIDX', 'private_idx', 'tag'],
            ['INFO_TAGIDX', 'private_idx', 'tag'],
            ['DUMP_GEOMIDX', 'private_idx', 'shape'],
            ['INFO_SPARSEIDX', 'private_idx', 'sp'],
            ['DUMP_SPARSEIDX', 'private_idx', 'sp', 0],
            ['DUMP_SUFFIX_TRIE', 'private_idx'],
            ['IDTODOCID', 'private_idx', 1],
            ['DOCIDTOID', 'private_idx', 'private:1'],
            ['DOCINFO', 'private_idx', 'private:1', 'REVEAL'],
            ['VECSIM_INFO', 'private_idx', 'v'],
            ['VECSIM_RELABEL_SUPPORTED', 'private_idx', 'v'],
            ['DUMP_HNSW', 'private_idx', 'v'],
            ['GET_MAX_DOC_ID', 'private_idx'],
            ['DUMP_DELETED_IDS', 'private_idx'],
            ['NUMERIC_BUCKET_MAP', 'private_idx', 'n'],
            ['DISK_STATS', 'private_idx'],
            ['DUMP_SCHEMA', 'private_idx'],
            ['GC_CLEAN_NUMERIC', 'private_idx', 'n'],
            ['GC_STOP_SCHEDULE', 'private_idx'],
            ['GC_CONTINUE_SCHEDULE', 'private_idx'],
            ['GC_FORCEINVOKE', 'private_idx'],
            ['GC_FORCEBGINVOKE', 'private_idx'],
            ['DISK_FLUSH', 'private_idx'],
            ['DISK_FLUSH_NOWAIT', 'private_idx'],
            ['DISK_PAUSE_BG_WORK', 'private_idx'],
            ['DISK_RESUME_BG_WORK', 'private_idx'],
            ['TTL', 'private_temp'],
            ['TTL_PAUSE', 'private_temp'],
            ['TTL_EXPIRE', 'private_temp'],
            ['SET_MONITOR_EXPIRATION', 'private_idx', 'documents'],
            ['BG_SCAN_CONTROLLER', 'GET_DEBUG_SCANNER_STATUS', 'private_idx'],
            ['BG_SCAN_CONTROLLER', 'DEBUG_SCANNER_UPDATE_CONFIG', 'private_idx'],
            ['FT.SEARCH', 'private_idx', '*', 'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['_FT.SEARCH', 'private_idx', '*', 'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['FT.AGGREGATE', 'private_idx', '*', 'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['_FT.AGGREGATE', 'private_idx', '*', 'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['FT.PROFILE', 'private_idx', 'SEARCH', 'QUERY', '*',
             'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['_FT.PROFILE', 'private_idx', 'SEARCH', 'QUERY', '*',
             'TIMEOUT_AFTER_N', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['_FT.PROFILE', 'private_idx', 'HYBRID', 'QUERY',
             'SEARCH', '*', 'VSIM', '@v', '$BLOB', 'PARAMS', 2, 'BLOB', bytes(8)],
            ['FT.HYBRID', 'private_idx', 'SEARCH', '*', 'VSIM', '@v', '$BLOB',
             'PARAMS', 2, 'BLOB', bytes(8),
             'TIMEOUT_AFTER_N_SEARCH', 1, 'DEBUG_PARAMS_COUNT', 2],
            ['_FT.HYBRID', 'private_idx', 'SEARCH', '*', 'VSIM', '@v', '$BLOB',
             'PARAMS', 2, 'BLOB', bytes(8),
             'TIMEOUT_AFTER_N_SEARCH', 1, 'DEBUG_PARAMS_COUNT', 2],
        ]
        for args in commands:
            env.expect(command, *args).error().contains('permissions')
        env.assertEqual(env.cmd(command, 'INDEXES'), public_indexes)
        info = env.cmd(command, 'INFO', 'ALL')
        env.assertEqual(len(info), 1)
        env.assertEqual(to_dict(info[0])['index_name'], public_indexes[0])
    finally:
        env.cmd('AUTH', 'default', '')

    try:
        env.expect('ACL', 'SETUSER', 'debug_user', '~private:*').ok()
        env.expect('AUTH', 'debug_user', 'pass').true()
        env.expect(command, 'DUMP_TERMS', 'private_alias').equal(['acquisition', 'zephyr'])
        env.expect('FT.SEARCH', 'private_idx', '*', 'NOCONTENT').equal([1, 'private:1'])
        env.expect(command, 'GC_STOP_SCHEDULE', 'private_idx').ok()
        env.expect(command, 'GC_CONTINUE_SCHEDULE', 'private_idx').ok()
    finally:
        env.cmd('AUTH', 'default', '')
        env.cmd('ACL', 'DELUSER', 'debug_user')
