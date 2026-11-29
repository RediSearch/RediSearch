# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Run with the path to redisearch.so and redis-server on PATH."""

import argparse
import concurrent.futures
import csv
import random
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import redis


def load_index(client, fields):
    schema = [token for field in fields for token in
              (field, 'VECTOR', 'FLAT', 6, 'TYPE', 'FLOAT32', 'DIM', 8, 'DISTANCE_METRIC', 'L2')]
    client.execute_command('FT.CREATE', 'idx', 'SCHEMA', *schema)
    rng = random.Random(1)
    with client.pipeline(transaction=False) as pipe:
        for i in range(2000):
            vectors = {f: struct.pack('8f', *(rng.random() for _ in range(8))) for f in fields}
            pipe.hset(f'doc:{i}', mapping=vectors)
        pipe.execute()


def measure(client, query, clients, seconds):
    def run_until(deadline):
        latencies = []
        while time.monotonic() < deadline:
            start = time.monotonic()
            client.execute_command(*query)
            latencies.append((time.monotonic() - start) * 1000)
        return latencies

    with concurrent.futures.ThreadPoolExecutor(clients) as pool:
        start = time.monotonic()
        samples = sorted(ms for batch in pool.map(run_until, [start + seconds] * clients)
                         for ms in batch)
    return round(len(samples) / (time.monotonic() - start)), round(samples[int(.95 * len(samples))], 2)


def benchmark(module, workers, count, seconds, output):
    with tempfile.TemporaryDirectory() as directory:
        socket = Path(directory) / 'redis.sock'
        server = subprocess.Popen(['redis-server', '--port', '0', '--unixsocket', socket,
                                   '--dir', directory, '--save', '', '--loadmodule', module,
                                   'WORKERS', str(workers)], stdout=subprocess.DEVNULL)
        try:
            client = redis.Redis(unix_socket_path=str(socket))
            deadline = time.monotonic() + 10
            while True:
                if server.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('Redis failed to start')
                try:
                    if client.ping():
                        break
                except redis.ConnectionError:
                    time.sleep(.05)
            fields = [f'v{i}' for i in range(count)]
            load_index(client, fields)
            clauses = [token for f in fields for token in ('VSIM', '@' + f, '$q', 'KNN', 2, 'K', 20)]
            query = ['FT.HYBRID', 'idx', count, *clauses, 'COMBINE', 'LINEAR', count + 2,
                     'WEIGHTS', count, *([1 / count] * count), 'LIMIT', 0, 10,
                     'PARAMS', 2, 'q', struct.pack('8f', *([.5] * 8))]
            for _ in range(10):
                client.execute_command(*query)
            for clients in (1, 8):
                qps, p95 = measure(client, query, clients, seconds)
                output.writerow([workers, count, clients, qps, p95, client.info('memory')['used_memory_peak']])
        finally:
            server.terminate()
            server.wait()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('module', type=Path)
    parser.add_argument('--seconds', type=int, default=15)
    args = parser.parse_args()
    if args.seconds < 1:
        parser.error('--seconds must be positive')
    output = csv.writer(sys.stdout)
    output.writerow(['workers', 'fields', 'clients', 'queries_per_sec', 'p95_ms', 'server_peak_bytes'])
    for workers in (1, 4):
        for count in (3, 10):
            benchmark(args.module.resolve(), workers, count, args.seconds, output)
