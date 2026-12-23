# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import signal
from RLTest import Env
import time
from includes import *
from common import *


class TimeoutException(Exception):
  pass

class TimeLimit(object):
  """
  A context manager that fires a TimeExpired exception if it does not
  return within the specified amount of time.
  """

  def __init__(self, timeout, env=None, msg=None):
    self.timeout = timeout
    self.env = env
    self.msg = msg

  def __enter__(self):
    signal.signal(signal.SIGALRM, self.handler)
    signal.setitimer(signal.ITIMER_REAL, self.timeout, 0)

  def __exit__(self, exc_type, exc_value, traceback):
    signal.setitimer(signal.ITIMER_REAL, 0)
    signal.signal(signal.SIGALRM, signal.SIG_DFL)

  def handler(self, signum, frame):
    if self.env is not None:
      self.env.assertTrue(False, message='Timedout %s' % (str(self.msg) if self.msg is not None else 'Error'))
    raise Exception('timeout')

def checkSlaveSynced(env, slaveConn, command, expected_result, time_out=5, mapping=lambda x: x):
  with TimeLimit(time_out, env, 'Failed waiting for command to be executed on slave'):
    res = slaveConn.execute_command(*command)
    while mapping(res) != expected_result:
      time.sleep(0.1)
      res = slaveConn.execute_command(*command)

def initEnv():
  skipTest(cluster=True) # skip on cluster before creating the env
  env = Env(useSlaves=True, forceTcp=True)

  ## on existing env we can not get a slave connection
  ## so we can no test it
  if env.env == 'existing-env':
    env.skip()

  master = env.getConnection()
  slave = env.getSlaveConnection()
  env.assertTrue(master.execute_command("ping"))
  env.assertTrue(slave.execute_command("ping"))

  env.expect('WAIT', '1', '10000').equal(1) # wait for master and slave to be in sync

  return env

def _decode_slowlog_arg(arg):
  if isinstance(arg, bytes):
    return arg.decode()
  return str(arg)

def _slowlog_entry_id_and_args(entry):
  if isinstance(entry, dict):
    command = entry['command']
    entry_id = entry['id']
  else:
    command = entry[3]
    entry_id = entry[0]

  if isinstance(command, (bytes, str)):
    return entry_id, _decode_slowlog_arg(command).split()

  return entry_id, [_decode_slowlog_arg(arg) for arg in command]

def _slowlog_commands(conn):
  entries = conn.execute_command('SLOWLOG', 'GET', 128)
  commands = [_slowlog_entry_id_and_args(entry) for entry in entries]
  return [args for _, args in sorted(commands, key=lambda entry: entry[0])]

def _config_get_value(conn, name):
  res = conn.execute_command('CONFIG', 'GET', name)
  if isinstance(res, dict):
    return res[name]
  return res[1]

def testAlterReplicateWithDifferentScanSchedules():
  """Normal ALTERs preserve query membership with serial scans on both nodes or
  overlapping scans only on the primary or only on the replica."""
  env = initEnv()
  primary = env.getConnection()
  replica = env.getSlaveConnection()
  nodes = [('primary', primary), ('replica', replica)]

  def wait_for_scan(conn, idx):
    checkSlaveSynced(env, conn, ('FT.INFO', idx), 0,
                     mapping=lambda reply: int(to_dict(reply)['indexing']))

  for schedule, paused in [('serial', None), ('overlap_primary', primary),
                           ('overlap_replica', replica)]:
    idx = schedule
    prefix = f'{schedule}:'
    env.expect('FT.CREATE', idx, 'PREFIX', '1', prefix, 'SCHEMA', 'title', 'TEXT').ok()
    documents = {
      f'{prefix}title': {'title': 'table'},
      f'{prefix}a': {'title': 'table', 'a': 'alpha'},
      f'{prefix}b': {'title': 'table', 'b': 'beta'},
      f'{prefix}both': {'title': 'table', 'a': 'alpha', 'b': 'beta'},
    }
    for key, fields in documents.items():
      primary.hset(key, mapping=fields)
    env.expect('WAIT', '1', '10000').equal(1)
    for _, conn in nodes:
      wait_for_scan(conn, idx)

    try:
      if paused is not None:
        env.assertOk(paused.execute_command(bgScanCommand(), 'SET_PAUSE_BEFORE_SCAN', 'true'))
      for field in ('a', 'b'):
        env.expect('FT.ALTER', idx, 'SCHEMA', 'ADD', field, 'TAG').ok()
        # WAIT acknowledges the replicated command, not completion of its scan.
        env.expect('WAIT', '1', '10000').equal(1)
        for role, conn in nodes:
          if conn is paused:
            env.assertEqual(conn.execute_command(bgScanCommand(), 'GET_DEBUG_SCANNER_STATUS', idx),
                            'NEW', message=f'{schedule}: {role} after adding {field}')
          else:
            wait_for_scan(conn, idx)
    finally:
      if paused is not None:
        env.assertOk(paused.execute_command(bgScanCommand(), 'SET_PAUSE_BEFORE_SCAN', 'false'))
        env.assertOk(paused.execute_command(bgScanCommand(), 'SET_BG_INDEX_RESUME'))

    for role, conn in nodes:
      wait_for_scan(conn, idx)
      for query, keys in [
        ('@title:table', list(documents)),
        ('@a:{alpha}', [f'{prefix}a', f'{prefix}both']),
        ('@b:{beta}', [f'{prefix}b', f'{prefix}both']),
      ]:
        result = conn.execute_command('FT.SEARCH', idx, query, 'NOCONTENT')
        env.assertEqual(toSortedFlatList(result), toSortedFlatList([len(keys), *keys]),
                        message=f'{schedule}: {role} {query}')

def testDelReplicate():
  env = initEnv()
  master = env.getConnection()
  slave = env.getSlaveConnection()

  env.assertOk(master.execute_command('ft.create', 'idx', 'ON', 'HASH', 'FILTER', 'startswith(@__key, "")', 'schema', 'f', 'text'))
  env.cmd('set', 'indicator', '1')
  checkSlaveSynced(env, slave, ('exists', 'indicator'), 1, time_out=20)

  for i in range(10):
    master.execute_command('ft.add', 'idx', 'doc%d' % i, 1.0, 'fields',
                                      'f', 'hello world')
  time.sleep(0.01)
  checkSlaveSynced(env, slave, ('ft.get', 'idx', 'doc9'), ['f', 'hello world'], time_out=20)

  for i in range(10):
    # checking for insertion
    env.assertEqual(['f', 'hello world'],
      master.execute_command('ft.get', 'idx', 'doc%d' % i))
    env.assertEqual(['f', 'hello world'],
      slave.execute_command('ft.get', 'idx', 'doc%d' % i))

    # deleting
    env.assertEqual(1, master.execute_command(
          'ft.del', 'idx', 'doc%d' % i))

  checkSlaveSynced(env, slave, ('ft.get', 'idx', 'doc9'), None, time_out=20)

  for i in range(10):
    # checking for deletion
    env.assertEqual(None,
      master.execute_command('ft.get', 'idx', 'doc%d' % i))
    env.assertEqual(None,
      slave.execute_command('ft.get', 'idx', 'doc%d' % i))

def testDropReplicate():
  env = initEnv()
  master = env.getConnection()
  slave = env.getSlaveConnection()

  '''
  This test first creates documents
  Next, it creates an index so all documents are scanned into the index
  At last the index is dropped right away, before all documents have been indexed.

  The text checks consistency between master and slave.
  '''
  def load_master():
    for j in range(100):
      geo = '1.23456,' + str(float(j) / 100)
      master.execute_command('HSET', 'doc%d' % j, 't', 'hello%d' % j, 'tg', 'world%d' % j, 'n', j, 'g', geo)
    env.assertEqual(master.execute_command('WAIT', '1', '10000'), 1) # wait for master and slave to be in sync

  def master_command(*cmd):
    master.execute_command(*cmd)
    env.assertEqual(master.execute_command('WAIT', '1', '10000'), 1) # wait for master and slave to be in sync

  load_master()

  # test for FT.DROPINDEX
  master_command('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC', 'tg', 'TAG', 'g', 'GEO')
  # No matter how many documents were indexed, we expect that the master and slave will be in sync
  master_command('FT.DROPINDEX', 'idx', 'DD')

  # check that same docs were deleted by master and slave
  master_keys = sorted(master.execute_command('KEYS', '*'))
  slave_keys = sorted(slave.execute_command('KEYS', '*'))
  env.assertEqual(len(master_keys), len(slave_keys))
  env.assertEqual(master_keys, slave_keys)

  # show the different documents mostly for test debug info
  master_set = set(master_keys)
  slave_set = set(slave_keys)
  env.assertEqual(master_set.difference(slave_set), set([]))
  env.assertEqual(slave_set.difference(master_set), set([]))

  # Make sure there are still documents to index and drop
  load_master()

  # test for FT.DROP
  master_command('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC', 'tg', 'TAG', 'g', 'GEO')
  # No matter how many documents were indexed, we expect that the master and slave will be in sync
  master_command('FT.DROP', 'idx')

  # check that same docs were deleted by master and slave
  master_keys = sorted(master.execute_command('KEYS', '*'))
  slave_keys = sorted(slave.execute_command('KEYS', '*'))
  env.assertEqual(len(master_keys), len(slave_keys))
  env.assertEqual(master_keys, slave_keys)

  # show the different documents mostly for test debug info
  master_set = set(master_keys)
  slave_set = set(slave_keys)
  env.assertEqual(master_set.difference(slave_set), set([]))
  env.assertEqual(slave_set.difference(master_set), set([]))

def testDropIndexDDReplicatesDropBeforeDocumentDeletes():
  '''
  DROPINDEX DD must replicate the internal index drop before document key deletion,
  otherwise replicas deindex each deleted document while the index still exists.
  '''
  env = initEnv()
  master = env.getConnection()
  slave = env.getSlaveConnection()

  master.execute_command('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', '1', 'doc:', 'SCHEMA',
                         't', 'TEXT')
  for i in range(3):
    master.execute_command('HSET', 'doc:%d' % i, 't', 'hello')

  waitForIndex(env, 'idx')
  env.assertEqual(master.execute_command('WAIT', '1', '10000'), 1)
  checkSlaveSynced(env, slave, ('FT.SEARCH', 'idx', 'hello'), 3, time_out=20,
                   mapping=lambda res: res[0])

  old_slowlog_threshold = _config_get_value(slave, 'slowlog-log-slower-than')
  try:
    slave.execute_command('CONFIG', 'SET', 'slowlog-log-slower-than', '0')
    slave.execute_command('SLOWLOG', 'RESET')

    master.execute_command('FT.DROPINDEX', 'idx', 'DD')
    env.assertEqual(master.execute_command('WAIT', '1', '10000'), 1)

    commands = _slowlog_commands(slave)
    drop_pos = next((i for i, args in enumerate(commands)
                     if args and args[0].upper().endswith('FT._DROPINDEXIFX')), None)
    delete_positions = [i for i, args in enumerate(commands)
                        if args and args[0].upper() in ('DEL', 'UNLINK')
                        and any(arg.startswith('doc:') for arg in args[1:])]

    env.assertTrue(drop_pos is not None, message='Replica did not execute _DROPINDEXIFX')
    env.assertTrue(delete_positions, message='Replica did not execute document deletes')
    first_delete_pos = delete_positions[0]
    env.assertTrue(drop_pos < first_delete_pos,
                   message='Replica deleted documents before dropping the index: %s' % commands)
    env.assertTrue(all(commands[pos][0].upper() == 'UNLINK' for pos in delete_positions))
    deleted_keys = {arg for pos in delete_positions for arg in commands[pos][1:]
                    if arg.startswith('doc:')}
    env.assertEqual(deleted_keys, {'doc:0', 'doc:1', 'doc:2'})
  finally:
    slave.execute_command('CONFIG', 'SET', 'slowlog-log-slower-than', old_slowlog_threshold)
    slave.execute_command('SLOWLOG', 'RESET')

def testDropTempReplicate():
  env = initEnv()
  master = env.getConnection()
  slave = env.getSlaveConnection()

  '''
  This test creates creates a temporary index. then it creates a document and check it exists on both shards.
  The index is then expires and dropped.
  The test checks consistency between master and slave where both index and document are deleted.
  '''

  # Create a temporary index, with a long TTL
  master.execute_command('FT.CREATE', 'idx', 'TEMPORARY', '3600', 'SCHEMA', 't', 'TEXT')
  # Pause the index expiration, so we can control when it expires
  env.expect(debug_cmd(), 'TTL_PAUSE', 'idx').ok()

  master.execute_command('HSET', 'doc1', 't', 'hello')

  checkSlaveSynced(env, slave, ('hgetall', 'doc1'), {'t': 'hello'})

  # check that same index and doc exist on master and slave
  master_index = master.execute_command('FT._LIST')
  slave_index = slave.execute_command('FT._LIST')
  env.assertEqual(master_index, slave_index)

  master_keys = master.execute_command('KEYS', '*')
  slave_keys = slave.execute_command('KEYS', '*')
  env.assertEqual(len(master_keys), len(slave_keys))
  env.assertEqual(master_keys, slave_keys)

  # Make the index expire soon
  env.expect(debug_cmd(), 'TTL_EXPIRE', 'idx').ok()
  # Verify that the slave index was dropped as well along with the document
  checkSlaveSynced(env, slave, ('hgetall', 'doc1'), {})

  # check that index and doc were deleted by master and slave
  env.assertEqual(master.execute_command('FT._LIST'), [])
  env.assertEqual(slave.execute_command('FT._LIST'), [])

  env.assertEqual(master.execute_command('KEYS', '*'), [])
  env.assertEqual(slave.execute_command('KEYS', '*'), [])

def testDropWith__FORCEKEEPDOCS():
  env = initEnv()
  master = env.getConnection()
  slave = env.getSlaveConnection()

  '''
  This test creates creates an index. then it creates a document and check it
  exists on both shards.
  The index is then dropped.
  The test checks consistency between master and slave where the index is
  deleted and the document remains.
  '''

  cmd = ['FT.DROP', 'FT.DROPINDEX']
  for i in range(len(cmd)):
    master.execute_command('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT')
    master.execute_command('HSET', 'doc1', 't', 'hello')
    checkSlaveSynced(env, slave, ('hgetall', 'doc1'), {'t': 'hello'}, time_out=5)

    master.execute_command(cmd[i], 'idx', '_FORCEKEEPDOCS')
    checkSlaveSynced(env, slave, ['FT._LIST'], [], time_out=5)

    # check that index and doc were deleted by master and slave
    env.assertEqual(master.execute_command('FT._LIST'), [])
    env.assertEqual(slave.execute_command('FT._LIST'), [])

    env.assertEqual(master.execute_command('KEYS', '*'), ['doc1'])
    env.assertEqual(slave.execute_command('KEYS', '*'), ['doc1'])

def testExpireDocs():
    expireDocs(False,  # Without SORTABLE -
              # Without sortby -
              # Documents are sorted according to dicId
              # both docs exist but we failed to load doc1 since it was found to be expired during the query
               [2, 'doc2', ['t', 'foo'], 'doc1', ['t', 'bar']],
              # With sortby -
              # Loading the value of the expired document failed, so it gets lower priority.
               [2, 'doc1', ['t', 'bar'], 'doc2', ['t', 'foo']])

def testExpireDocsSortable():
    '''
    Same as test `testExpireDocs` only with SORTABLE
    '''
    expireDocs(True,  # With SORTABLE -
               # Since the field is SORTABLE, the field's value is available to the sorter, and
               # the documents are ordered according to the sortkey values.
               # However, the loader fails to load doc1 and the result is marked as expired so
               # the value does not appear in the result.
             [2, 'doc2', ['t', 'foo'], 'doc1', ['t', 'bar']],  # Without sortby - ordered by docid, notice doc1 was expired so the notification pushed it to the back of the line
               [2, 'doc1', ['t', 'bar'], 'doc2', ['t', 'foo']])  # With sortby - ordered by the original value, bar > foo

def expireDocs(isSortable, iter1_expected_without_sortby, iter1_expected_with_sortby):
    '''
    This test creates an index and two documents and check they exist on both shards.
    One of the documents is found to be expired during a query.
    The test checks the dwe get the same results for this case both in the master and the slave.

    When isSortable is True the index is created with `SORTABLE` arg
    '''

    env = initEnv()
    master = env.getConnection()
    slave = env.getSlaveConnection()

    for i in range(2):
        # Use "lazy" expire (expire only when key is accessed)
        master.execute_command('DEBUG', 'SET-ACTIVE-EXPIRE', '0')
        slave.execute_command('DEBUG', 'SET-ACTIVE-EXPIRE', '0')

        sortby_cmd = [] if i == 0 else ['SORTBY', 't']
        sortable_arg = [] if not isSortable else ['SORTABLE']
        master.execute_command(
            'FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', *sortable_arg)
        master.execute_command('HSET', 'doc1', 't', 'bar')
        master.execute_command('HSET', 'doc2', 't', 'foo')

        # Both docs exist.
        # Enforce propagation to slave
        # (WAIT is propagating WRITE commands but FT.CREATE is not a WRITE command)
        res = master.execute_command('WAIT', '1', '10000')
        env.assertEqual(res, 1)

        res = master.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(res, [2, 'doc1', ['t', 'bar'], 'doc2', ['t', 'foo']])

        res = slave.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(res, [2, 'doc1', ['t', 'bar'], 'doc2', ['t', 'foo']])

        master.execute_command(debug_cmd(), 'SET_MONITOR_EXPIRATION', 'idx', 'not-documents')
        slave.execute_command(debug_cmd(), 'SET_MONITOR_EXPIRATION', 'idx', 'not-documents')
        master.execute_command('PEXPIRE', 'doc1', 1)
        # ensure expiration before search
        time.sleep(0.05)

        msg = '{}{} sortby'.format(
            'SORTABLE ' if isSortable else '', 'without' if i == 0 else 'with')
        # First iteration
        expected_res = iter1_expected_without_sortby if i == 0 else iter1_expected_with_sortby
        # Accept both orders, since docID did not advance: pair up (name, fields)
        # entries and compare as unordered sets.
        def to_pairs(r):
            return [r[0], sorted(zip(r[1::2], r[2::2]))]
        # Opening the key should fail on both slave and master should and the result should be marked with
        # a null value.
        res = slave.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(to_pairs(res), to_pairs(expected_res), message=(msg + " slave"))
        res = master.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(to_pairs(res), to_pairs(expected_res), message=(msg + " master"))

        # Cancel lazy expire to allow the deletion of the key
        master.execute_command('DEBUG', 'SET-ACTIVE-EXPIRE', '1')
        slave.execute_command('DEBUG', 'SET-ACTIVE-EXPIRE', '1')
        # ensure expiration before search
        time.sleep(0.5)

        # enforce sync.
        res = master.execute_command('WAIT', '1', '10000')
        env.assertEqual(res, 1)

        # Second iteration - only 1 doc is left (master deleted it)
        res = master.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(res, [1, 'doc2', ['t', 'foo']],
                        message=(msg + " master"))
        res = slave.execute_command('FT.SEARCH', 'idx', '*', *sortby_cmd)
        env.assertEqual(res, [1, 'doc2', ['t', 'foo']],
                        message=(msg + " slave"))

        master.execute_command('FLUSHALL')
        res = master.execute_command('WAIT', '1', '10000')
        env.assertEqual(res, 1)

def runUntil(conn, expected_result, callback, sleep_time=0.1, timeout=1):
  with TimeLimit(timeout):
    while True:
      try:
        if callback(conn) == expected_result:
          break
      except Exception:
        pass
      time.sleep(sleep_time)

@skip(cluster=True)
def test_WriteCommandsOnReplica():
  """Tests that the RediSearch write commands are not allowed on a readonly replica"""

  env = Env(useSlaves=True, forceTcp=True)

  # make sure all shards are in sync with their replica
  def synchronize_replicas(conn):
    replication_info = conn.execute_command('info', 'replication')
    return replication_info['slave0']['state']

  for conn in shardsConnections(env):
    runUntil(env, 'online', synchronize_replicas, timeout=10)
    res = conn.execute_command('PING')
    env.assertTrue(res)
    conn.execute_command('WAIT', '1', '10000')

  master = env.getConnection()
  slave = env.getSlaveConnection()

  write_commands = [
    ['FT.CREATE', 'idx', 'SCHEMA', 'f', 'TEXT'],
    ['FT.SUGADD','h:sug{3}', 'hello', '1'],
    ['FT.SUGDEL','h:sug{3}', 'hello'],
    ['FT._CREATEIFNX','idx', 'SCHEMA', 'f', 'TEXT'],
    ['FT.ALTER', 'idx', 'SCHEMA', 'ADD', 'n', 'NUMERIC'],
    ['FT._ALTERIFNX','idx', 'SCHEMA', 'ADD', 'n', 'NUMERIC'],
    ['FT.DROPINDEX', 'idx'],
    ['FT._DROPINDEXIFX', 'idx'],
    ['FT.SYNUPDATE','idx', 'bark', 'dog'],
    ['FT.DICTADD', 'dict', 'hello'],
    ['FT.DICTDEL', 'dict', 'hello'],
    ['FT.ALIASADD', 'myalias', 'idx'],
    ['FT._ALIASADDIFNX', 'myalias', 'idx'],
    ['FT.ALIASDEL','myAlias'],
    ['FT._ALIASDELIFX', 'myAlias'],
    ['FT.ALIASUPDATE', 'myalias', 'idx2'],
  ]

  read_commands = [
    ['FT.AGGREGATE', 'idx', '*'],
    ['FT.INFO', 'idx'],
    ['FT.SEARCH', 'idx', '*'],
    ['FT.PROFILE', 'idx', 'SEARCH', 'QUERY', '*'],
    ['FT.CURSOR', 'READ', 'idx', '1234'],
    ['FT.SPELLCHECK', 'idx', 'held' ],
    ['FT.SUGGET', 'h:sug{3}', 'hello'],
    ['FT.SUGLEN', 'h:sug{3}'],
    ['FT.ALIASLIST', 'idx'],
  ]

  # Run read and write commands on the master - should not raise RO exception
  for command in write_commands + read_commands:
    try:
      master.execute_command(*command)
    except Exception as e:
      env.assertNotContains("You can't write against a read only replica.", str(e))

  # Run read commands on the replica - should not raise RO exception
  for command in read_commands:
    try:
      slave.execute_command(*command)
    except Exception as e:
      env.assertNotContains("You can't write against a read only replica.", str(e))

  # Run write commands on the replica - should raise RO exception
  for command in write_commands:
    try:
      slave.execute_command(*command)
      env.assertTrue(False, message=f'Command {command} should have failed on the slave')
    except Exception as e:
      env.assertContains("You can't write against a read only replica.", str(e))


def testReplicationReceiversMatchRegisteredCommands():
  """Exercise registered local receivers through a real primary/replica lifecycle."""
  env = initEnv()  # Replication requires the custom primary/replica environment.
  replica = env.getSlaveConnection()
  # Internal receivers are hidden from COMMAND INFO; exercise them through replication.
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT').ok()
  env.expect('FT.CREATE', 'other', 'SCHEMA', 'title', 'TEXT').ok()
  env.expect('FT.ALTER', 'idx', 'SCHEMA', 'ADD', 'n', 'NUMERIC').ok()
  env.expect('FT.ALIASADD', 'alias', 'idx').ok()
  env.expect('WAIT', 1, 10000).equal(1)
  info = to_dict(replica.execute_command('FT.INFO', 'alias'))
  env.assertEqual(info['index_name'], 'idx')
  env.assertEqual([to_dict(field)['attribute'] for field in info['attributes']], ['title', 'n'])

  env.expect('FT.ALIASUPDATE', 'alias', 'other').ok()
  env.expect('WAIT', 1, 10000).equal(1)
  env.assertEqual(to_dict(replica.execute_command('FT.INFO', 'alias'))['index_name'], 'other')
  env.expect('FT.ALIASDEL', 'alias').ok()
  env.expect('FT.DROPINDEX', 'idx').ok()
  env.expect('FT.DROPINDEX', 'other').ok()
  env.expect('WAIT', 1, 10000).equal(1)
  env.assertEqual(replica.execute_command('FT._LIST'), [])


THREAD_RI = 'search-thread-gc-run-interval'
THREAD_CT = 'search-thread-gc-clean-threshold'
THREAD_CR = 'search-gc-clean-ratio-ppm'


def _gc_timer(conn, idx):
  """FT.DEBUG GC_TIMER_INFO as a dict."""
  reply = conn.execute_command(debug_cmd(), 'GC_TIMER_INFO', idx)
  return {reply[i]: reply[i + 1] for i in range(0, len(reply), 2)}


def _wait_for_armed_interval(env, conn, idx, seconds, message):
  wait_for_condition(
    lambda: (_gc_timer(conn, idx).get('interval_ms') == seconds * 1000, _gc_timer(conn, idx)),
    message, timeout=30)


def _gc_overrides(conn, idx):
  """The override of each setting in FT.INFO's gc_settings."""
  settings = to_dict(to_dict(conn.execute_command('FT.INFO', idx))['gc_settings'])
  return {name: to_dict(value)['override'] for name, value in settings.items()}


def testGCAlterReplicates():
  """FT.ALTER ... CONFIG SET replicates as _FT._ALTERIFNX, and the replica arms with what it gets."""
  env = initEnv()
  replica = env.getSlaveConnection()
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
  env.expect('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 77, THREAD_CT, 0).ok()
  env.expect('WAIT', 1, 10000).equal(1)
  _wait_for_armed_interval(env, replica, 'idx', 77, 'the replica never got the value')
  env.assertEqual(_gc_overrides(replica, 'idx'), {THREAD_RI: 77, THREAD_CT: 0, THREAD_CR: None})

  env.expect('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 'DEFAULT').ok()
  env.expect('WAIT', 1, 10000).equal(1)
  primary_interval = _gc_timer(env.getConnection(), 'idx')['interval_ms']
  env.assertNotEqual(primary_interval, 77000)
  _wait_for_armed_interval(env, replica, 'idx', primary_interval // 1000,
                           'the replica never cleared the value')
  env.assertEqual(_gc_overrides(replica, 'idx'), {THREAD_RI: None, THREAD_CT: 0, THREAD_CR: None})


def _free_port():
  import socket
  with socket.socket() as s:
    s.bind(('127.0.0.1', 0))
    return s.getsockname()[1]


def _wait_for_link_up(env, conn, message):
  wait_for_condition(
    lambda: (conn.info('replication').get('master_link_status') == 'up', {}), message, timeout=60)


@skip(cluster=True)
def testGCOverrideCrossesASearchNoGCNode():
  """A node started with search-no-gc stores the values it receives and passes them on.
  The GC node full-syncs to it, the two swap roles with REPLICAOF and the GC node full-syncs
  back, and the GC node then arms with the index's value. A value set on the search-no-gc node
  while it is the primary reaches the GC node too."""
  env = Env(forceTcp=True)
  if env.env == 'existing-env':
    env.skip()
  import subprocess
  import tempfile
  import redis as redis_py
  gc_node = env.getConnection()
  gc_port = gc_node.connection_pool.connection_kwargs['port']
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
  env.expect('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 77).ok()

  port = _free_port()
  with tempfile.TemporaryDirectory() as directory:
    server = subprocess.Popen(
      [Defaults.binary, '--port', str(port), '--dir', directory, '--save', '',
       '--appendonly', 'no', '--loadmodule', env.module[0], 'NOGC'],
      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
      no_gc = redis_py.Redis(port=port, decode_responses=True)
      wait_for_condition(lambda: (_ping(no_gc), {}), 'the search-no-gc node never started',
                         timeout=30)
      no_gc.execute_command('REPLICAOF', '127.0.0.1', gc_port)
      _wait_for_link_up(env, no_gc, 'the search-no-gc node never synced')
      env.assertEqual(no_gc.execute_command('FT._LIST'), ['idx'])
      env.assertEqual(_gc_overrides(no_gc, 'idx')[THREAD_RI], 77)

      # Swap the roles. The GC node's own write after the split rules out a partial resync, so
      # it drops its data, the value 55 included, and loads the search-no-gc node's.
      no_gc.execute_command('REPLICAOF', 'NO', 'ONE')
      env.expect('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 55).ok()
      gc_node.execute_command('REPLICAOF', '127.0.0.1', port)
      _wait_for_link_up(env, gc_node, 'the GC node never synced from the search-no-gc node')
      env.assertGreaterEqual(int(no_gc.info('stats')['sync_full']), 1)
      _wait_for_armed_interval(env, gc_node, 'idx', 77,
                               'the GC node lost the value on the way back')

      env.assertEqual(no_gc.execute_command('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 88),
                      'OK')
      _wait_for_armed_interval(env, gc_node, 'idx', 88,
                               'a value set on the search-no-gc primary never arrived')
    finally:
      gc_node.execute_command('REPLICAOF', 'NO', 'ONE')
      server.terminate()
      server.wait()


@skip(cluster=True)
def testGCValueForTheOtherPolicyIsKept():
  """A FORK primary keeps a value for search-thread-gc-run-interval without reading it, and
  passes it on: a THREAD replica arms with it."""
  env = Env(moduleArgs='GC_POLICY FORK FORK_GC_RUN_INTERVAL 1000', forceTcp=True)
  if env.env == 'existing-env':
    env.skip()
  import subprocess
  import tempfile
  import redis as redis_py
  primary = env.getConnection()
  primary_port = primary.connection_pool.connection_kwargs['port']
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
  env.expect('FT.ALTER', 'idx', 'CONFIG', 'SET', THREAD_RI, 66).ok()
  env.assertEqual(_gc_timer(primary, 'idx').get('interval_ms'), 1000 * 1000)

  port = _free_port()
  with tempfile.TemporaryDirectory() as directory:
    server = subprocess.Popen(
      [Defaults.binary, '--port', str(port), '--dir', directory, '--save', '',
       '--appendonly', 'no', '--enable-debug-command', 'yes',
       '--loadmodule', env.module[0], 'GC_POLICY', 'THREAD'],
      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
      replica = redis_py.Redis(port=port, decode_responses=True)
      wait_for_condition(lambda: (_ping(replica), {}), 'the THREAD node never started',
                         timeout=30)
      replica.execute_command('REPLICAOF', '127.0.0.1', primary_port)
      _wait_for_link_up(env, replica, 'the THREAD node never synced')
      _wait_for_armed_interval(env, replica, 'idx', 66,
                               "the THREAD replica did not arm with the FORK primary's value")
    finally:
      server.terminate()
      server.wait()


def _ping(conn):
  try:
    return conn.ping()
  except Exception:
    return False
