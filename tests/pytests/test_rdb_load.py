# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import os
import pytest
import multiprocessing
import threading
import signal
import tempfile
from common import skip, getRDBFile, REDISEARCH_CACHE_DIR, config_cmd, debug_cmd, getConnectionByEnv, waitForIndex, waitForRdbSaveToFinish
from RLTest import Env

@skip(cluster=True)
@pytest.mark.timeout(120)
def test_rdb_load_no_deadlock():
    """
    Test that loading from RDB while constantly sending INFO commands doesn't cause deadlock.
    This test starts a clean Redis server, then triggers RDB loading from the client side
    while some subprocesses keep sending INFO commands.
    """
    # Bundled RDB fixture (see tests/pytests/test_rdbs/)
    rdb_filename = 'redisearch_8.0_with_vecsim.rdb'

    # Create a clean Redis environment
    test_env = Env(moduleArgs='')

    # Start the server first
    test_env.start()

    # Verify server is running
    test_env.expect('PING').equal(True)

    # Verify the bundled RDB fixture is available
    if not getRDBFile(test_env, rdb_filename):
        return

    # Configure indexer to yield more frequently during loading to increase chance of deadlock
    test_env.cmd('CONFIG', 'SET', 'search-indexer-yield-every-ops', '1')
    test_env.cmd('CONFIG', 'SET', 'busy-reply-threshold', 1)
    test_env.expect(debug_cmd(), 'INDEXER_SLEEP_BEFORE_YIELD_MICROS', '50000').ok()

    # Get Redis configuration for RDB file location
    dbFileName = test_env.cmd('config', 'get', 'dbfilename')[1]
    dbDir = test_env.cmd('config', 'get', 'dir')[1]
    rdbFilePath = os.path.join(dbDir, dbFileName)

    # Path to the bundled RDB fixture
    filePath = os.path.join(REDISEARCH_CACHE_DIR, rdb_filename)

    # Disable periodic auto-save to prevent Redis 8.x's initial BGSAVE (or any
    # save-threshold triggered by the CONFIG SET calls above) from overwriting
    # the RDB symlink via rename() after we create it.  NOSAVE in DEBUG RELOAD
    # only skips the pre-reload dump; an independent BGSAVE can still win the
    # race and write an empty DB over our fixture symlink.
    test_env.cmd('CONFIG', 'SET', 'save', '')
    # Wait for any already-running BGSAVE to finish before we swap the file so
    # the BGSAVE child's rename() cannot clobber the symlink.
    in_progress = waitForRdbSaveToFinish(lambda: test_env.cmd('INFO', 'persistence'))
    test_env.assertEqual(in_progress, 0, message='BGSAVE still in progress before RDB fixture swap')

    # Create symlink to the downloaded RDB file
    try:
        os.unlink(rdbFilePath)
    except OSError:
        pass
    os.symlink(filePath, rdbFilePath)

    def info_command_process(port):
        """Process that continuously sends INFO commands"""
        import redis

        # Create a new connection in this process
        conn = redis.Redis(host='localhost', port=port, decode_responses=True)

        while True:
            try:
                result = conn.execute_command('INFO', 'everything')
            except Exception as e:
                continue

    # Start the INFO command thread
    redis_port = test_env.getConnection().connection_pool.connection_kwargs['port']
    info_processes = []

    for i in range(20):
        process = multiprocessing.Process(
            target=info_command_process,
            args=(redis_port,),
            daemon=True
        )
        process.start()
        info_processes.append(process)

    # Get current database size before reload
    # Trigger the reload - use NOSAVE to prevent overwriting our RDB file
    test_env.cmd('DEBUG', 'RELOAD', 'NOSAVE')
    for process in info_processes:
        process.terminate()
        process.join()

    test_env.expect('PING').equal(True)

    # Check database size to see if anything was loaded
    dbsize = test_env.cmd('DBSIZE')

    # Try to get info about any existing indices
    indices_info = test_env.cmd('FT._LIST')
    assert indices_info, "No indices found after RDB load"
    # If there are indices, verify we can get info about the first one
    test_env.expect('FT.INFO', indices_info[0]).noError()

@skip(cluster=True)
def test_suffix_trie_survives_rdb_reload(env):
    """
    The suffix DS isn't serialized directly — it's rebuilt from the inverted
    index when the RDB is loaded. Verify the length-1 sub-suffix invariant
    survives the round-trip on both TEXT (rune trie) and TAG (byte triemap),
    in the dump and through a short-token query.
    """
    env.expect(config_cmd(), 'set', 'MINPREFIX', 1).ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('FT.CREATE', 'idx', 'SCHEMA',
                         't_text', 'TEXT', 'WITHSUFFIXTRIE',
                         't_tag',  'TAG',  'WITHSUFFIXTRIE')

    conn.execute_command('HSET', 'doc:1', 't_text', 'banana', 't_tag', 'banana')

    text_dump_before = sorted(env.cmd(debug_cmd(), 'DUMP_SUFFIX_TRIE', 'idx'))
    tag_dump_before  = sorted(env.cmd(debug_cmd(), 'DUMP_SUFFIX_TRIE', 'idx', 't_tag'))

    env.dumpAndReload()
    waitForIndex(env, 'idx')

    env.assertEqual(sorted(env.cmd(debug_cmd(), 'DUMP_SUFFIX_TRIE', 'idx')), text_dump_before)
    env.assertEqual(sorted(env.cmd(debug_cmd(), 'DUMP_SUFFIX_TRIE', 'idx', 't_tag')), tag_dump_before)

    env.expect('FT.SEARCH', 'idx', '@t_text:*a*',  'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@t_tag:{*a*}', 'NOCONTENT').equal([1, 'doc:1'])


@skip(cluster=True)
def test_binary_prefix_survives_rdb_reload(env):
    """
    A schema prefix may contain NUL bytes. RDB load must restore the full
    prefix, not truncate it at the first NUL, or the reloaded index would also
    pick up keys that only match the bytes before the NUL.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'PREFIX', 1, 'tenant:\x00:a', 'SCHEMA', 't', 'TEXT').ok()
    conn.execute_command('HSET', 'tenant:\x00:a1', 't', 'hello')
    # Shares only the bytes before the NUL.
    conn.execute_command('HSET', 'tenant:x', 't', 'hello')
    # Shares the bytes up to and including the NUL.
    conn.execute_command('HSET', 'tenant:\x00:b', 't', 'hello')
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'tenant:\x00:a1'])

    env.dumpAndReload()
    waitForIndex(env, 'idx')

    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'tenant:\x00:a1'])
    # The restored prefix also governs keys written after the reload.
    conn.execute_command('HSET', 'tenant:y', 't', 'hello')
    conn.execute_command('HSET', 'tenant:\x00:c', 't', 'hello')
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'tenant:\x00:a1'])
