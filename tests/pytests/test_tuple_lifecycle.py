# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import debug_cmd, getConnectionByEnv, index_info, skip
from test_nested import create, ids, nested_attribute, put, unstable_features


@skip(no_json=True, cluster=True)
@unstable_features
def testTupleRetirementReclaimsRecordsBeforeGc(env):
    conn = getConnectionByEnv(env)
    create(env).ok()

    def stats(records, paths):
        env.assertEqual(int(index_info(env)['num_records']), records)
        env.assertEqual(nested_attribute(env)['terminals'], paths)

    shared = {'color': 'red', 'size': 'M', 'price': 4}
    put(conn, 'doc:keep', [shared])
    put(conn, 'doc:change', [shared, {'color': 'blue', 'size': 'L', 'price': 8}])
    stats(3, 2)

    # Each replacement moves to a new doc ID. Keep a second document at the
    # old tuple to verify reclamation only releases paths after their last user.
    for price in range(4):
        put(conn, 'doc:change', [{'color': 'green', 'size': 'L', 'price': price}])
        stats(2, 2)
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:keep'])
    env.assertEqual(ids(env, '@items:( @price:[3 3] )'), ['doc:change'])

    conn.execute_command('DEL', 'doc:change')
    stats(1, 1)
    # A forced cycle for ordinary posting lists must leave live tuples alone.
    env.expect(debug_cmd(), 'GC_FORCEINVOKE', 'idx').equal('DONE')
    stats(1, 1)

    # Expiring this key retires the remaining ID through the unlink callback.
    conn.execute_command('PEXPIREAT', 'doc:keep', 1)
    stats(0, 0)
    put(conn, 'doc:keep', [shared])
    env.assertEqual(ids(env, '@items:( @color:{red} )'), ['doc:keep'])
    stats(1, 1)
