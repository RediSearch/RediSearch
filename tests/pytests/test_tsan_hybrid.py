import os
import threading
import time

from common import *

# Runs only in the ThreadSanitizer job (SAN=thread). The other hybrid tests order their
# accesses with sync points, so TSan cannot see an unsynchronized registry access in them.
# This one lets FT.HYBRID coordinator threads run while the main thread keeps creating and
# dropping indexes, which is what exposed the off-GIL specDict_g lookup (MOD-21388).

DURATION_SECS = 10


@skip(cluster=False)
def test_hybrid_coordinator_vs_index_churn(env):
    if os.environ.get('SANITIZER') != 'thread':
        env.skip()

    set_workers(env, 6)
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'main', 'SCHEMA',
        'name', 'TEXT',
        'embedding', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2'
    ).ok()
    vec = np.array([1.0, 1.0], dtype=np.float32).tobytes()
    for i in range(50):
        conn.execute_command('HSET', f'doc{i}', 'name', 'hello', 'embedding', vec)

    stop_at = time.time() + DURATION_SECS
    completed = []
    cycles = []
    errors = []

    # A worker that dies on an error would otherwise leave the test passing without the
    # concurrent index creation/deletion that exposes the race.
    def guarded(fn):
        def run(*args):
            try:
                fn(*args)
            except Exception as e:
                errors.append(repr(e))
        return run

    def hybrid():
        c = env.getConnection()
        n = 0
        while time.time() < stop_at:
            c.execute_command('FT.HYBRID', 'main', 'SEARCH', '*',
                              'VSIM', '@embedding', '$B', 'PARAMS', '2', 'B', vec)
            n += 1
        completed.append(n)

    def churn(k):
        c = env.getConnection()
        n = 0
        while time.time() < stop_at:
            for i in range(10):
                c.execute_command('FT.CREATE', f'tmp{k}_{i}', 'PREFIX', '1', f'p{k}_{i}:', 'SCHEMA', 't', 'TEXT')
            for i in range(10):
                c.execute_command('FT.DROPINDEX', f'tmp{k}_{i}')
            n += 1
        cycles.append(n)

    threads = [threading.Thread(target=guarded(hybrid), daemon=True) for _ in range(2)]
    threads += [threading.Thread(target=guarded(churn), args=(k,), daemon=True) for k in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=DURATION_SECS + 60)

    env.assertFalse(any(t.is_alive() for t in threads), message='stress threads did not finish')
    env.assertEqual(errors, [])
    env.assertEqual(len(completed), 2)
    env.assertEqual(len(cycles), 2)
    env.assertTrue(all(n > 0 for n in cycles), message='index churn did not run')
    # The race report itself is checked by sbin/memcheck-summary; here we only require that
    # the shards survived.
    for shard in range(1, env.shardsCount + 1):
        env.assertTrue(env.getConnection(shard).ping())
