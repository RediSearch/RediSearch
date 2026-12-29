# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *
from vecsim_utils import squared_l2
from dataclasses import dataclass
from redis import Redis
import redis
import random
import re
import numpy as np
import threading
import contextlib
import time
import os
import signal
import psutil
import subprocess

# Total number of hash slots in a Redis Cluster (CRC16(key) % 16384).
# This is a fixed, protocol-level constant defined by the Redis Cluster specification.
CLUSTER_SLOTS = 2**14

# Random words for generating more diverse text content
RANDOM_WORDS = [
    "apple", "banana", "cherry", "dragon", "elephant", "forest", "guitar", "harmony", "island", "jungle",
    "keyboard", "lighthouse", "mountain", "notebook", "ocean", "piano", "quantum", "rainbow", "sunset", "telescope",
    "umbrella", "volcano", "waterfall", "xylophone", "yacht", "zebra", "adventure", "butterfly", "cascade", "diamond",
    "emerald", "firefly", "galaxy", "horizon", "infinity", "jasmine", "kaleidoscope", "lavender", "melody", "nebula",
    "opal", "paradise", "quasar", "rhapsody", "symphony", "twilight", "universe", "velvet", "whisper", "xenon"
]

def get_expected(env, query, query_type: str = 'FT.SEARCH', protocol=2):
    if query_type == 'FT.AGGREGATE.WITHCURSOR':
        expected = []
        cursor_result = env.cmd(*query)
        cursor_id = cursor_result[1]
        while cursor_id != 0:
            res, cursor_id = env.cmd('FT.CURSOR', 'READ', 'idx', cursor_id, 'COUNT', 10)
            if protocol == 2:
              expected.extend(res)  # Skip the count
            else:
              expected.append(res)
        return expected
    else:
        return env.cmd(*query)

def query_shards(env, query, shards, expected, query_type: str = 'FT.SEARCH'):
    if query_type == 'FT.HYBRID':
        return query_shards_hybrid(env, query, shards, expected)
    elif query_type == 'FT.AGGREGATE':
        return query_shards_ft_aggregate(env, query, shards, expected)
    elif query_type == 'FT.AGGREGATE.WITHCURSOR':
        return query_shards_ft_aggregate_withcursor(env, query, shards, expected)
    else:
        return query_shards_ft_search(env, query, shards, expected)


def query_shards_ft_search(env, query, shards, expected):
    """Original query_shards implementation for FT.SEARCH queries"""
    results = [shard.execute_command(*query) for shard in shards]
    for idx, res in enumerate(results):
        docs = res[1::2]
        dups = set(doc for doc in docs if docs.count(doc) > 1)
        env.assertEqual(dups, set(), message=f"shard {idx} returned {len(dups)} duplicate document IDs", depth=1)
        env.assertEqual(res, expected, message=f"shard {idx} returned unexpected results", depth=1)

def extract_values(result):
    values = []
    if isinstance(result, list) and len(result) >= 2:
        for entry in result[1:]:  # Skip the count
            if isinstance(entry, list) and len(entry) >= 2:
                # For entries like ['n', '69'], extract the value '69'
                values.append(entry[1])
    return values

def query_shards_ft_aggregate(env, query, shards, expected):
    """Query_shards implementation for FT.AGGREGATE queries"""
    results = [shard.execute_command(*query) for shard in shards]
    for idx, res in enumerate(results):
        # Extract values from aggregation results
        values = extract_values(res)

        # Check for duplicate values in aggregation results
        dups = set(value for value in values if values.count(value) > 1)
        env.assertEqual(dups, set(), message=f"shard {idx} returned {len(dups)} duplicate values in aggregation results", depth=1)
        env.assertEqual(res, expected, message=f"shard {idx} returned unexpected results", depth=1)

def query_shards_ft_aggregate_withcursor(env, query, shards, expected):
    """Query_shards implementation for FT.AGGREGATE queries with cursor"""
    results = [shard.execute_command(*query) for shard in shards]
    for idx, res in enumerate(results):
        # Extract values from aggregation results
        full_result = []
        shard = shards[idx]
        cursor_id = res[1]
        while cursor_id != 0:
            res, cursor_id = shard.execute_command('FT.CURSOR', 'READ', 'idx', cursor_id, 'COUNT', 10)
            full_result.extend(res)
        values = extract_values(full_result)
        dups = set(value for value in values if values.count(value) > 1)
        env.assertEqual(dups, set(), message=f"shard {idx} returned {len(dups)} duplicate values in aggregation results", depth=1)
        env.assertEqual(full_result, expected, message=f"shard {idx} returned unexpected results", depth=1)


def query_shards_hybrid(env, query, shards, expected):
    """Verifies FT.HYBRID works during concurrent writes (e.g., RESTORE during slot migration)."""

    results = [shard.execute_command(*query) for shard in shards]

    # Helper function to extract scores from result (in order)
    def extract_scores(result):
        scores = []
        if isinstance(result, list) and len(result) >= 4 and result[0] == 'total_results' and result[2] == 'results':
            docs_list = result[3]
            if isinstance(docs_list, list):
                for doc_entry in docs_list:
                    if isinstance(doc_entry, list) and len(doc_entry) >= 4 and doc_entry[0] == '__key' and doc_entry[2] == '__score':
                        scores.append(doc_entry[3])
        return scores

    # Helper function to extract document IDs from result (for duplicate checking)
    def extract_doc_ids(result):
        doc_ids = []
        if isinstance(result, list) and len(result) >= 4 and result[0] == 'total_results' and result[2] == 'results':
            docs_list = result[3]
            if isinstance(docs_list, list):
                for doc_entry in docs_list:
                    if isinstance(doc_entry, list) and len(doc_entry) >= 2 and doc_entry[0] == '__key':
                        doc_ids.append(doc_entry[1])
        return doc_ids

    # Extract expected scores (in order)
    expected_scores = extract_scores(expected)

    for idx, res in enumerate(results):
        # Extract scores from this shard's result (in order)
        shard_scores = extract_scores(res)

        # Extract document IDs for duplicate checking
        shard_doc_ids = extract_doc_ids(res)

        # Check for duplicates within this shard
        dups = set(doc_id for doc_id in shard_doc_ids if shard_doc_ids.count(doc_id) > 1)
        env.assertEqual(dups, set(), message=f"shard {idx} returned {len(dups)} duplicate document IDs within shard", depth=1)

        # Compare scores in order (this ensures ranking consistency)
        env.assertEqual(shard_scores, expected_scores, message=f"shard {idx} returned unexpected score order", depth=1)

class TaskIDFailed(Exception):
    pass

@dataclass(frozen=True)
class SlotRange:
    start: int
    end: int

    @staticmethod
    def from_str(s: str):
        start, end = map(int, s.split("-"))
        assert 0 <= start <= end < CLUSTER_SLOTS
        return SlotRange(start, end)

@dataclass
class ClusterNode:
    id: str
    ip: str
    port: int
    cport: int  # cluster bus port
    hostname: str | None
    flags: set[str]
    master: str  # Either this node's primary replica or '-'
    ping_sent: int
    pong_recv: int
    config_epoch: int
    link_state: bool  # True: connected, False: disconnected
    slots: set[SlotRange]

    @staticmethod
    def from_str(s: str):
        # <id> <ip:port @cport[,hostname]> <flags> <master> <ping-sent> <pong-recv> <config-epoch> <link-state> <slot-range> [<slot-range>> ...]
        # e.g. a5e5068caceb2adabed3ed657b21b627deadbfaa 127.0.0.1:6379 @16379 master - 0 1760353421847 1 connected 1000-2000 10000-15000
        parts = s.split()
        node_id, addr, flags, master, ping_sent, pong_recv, config_epoch, link_state, *slots = parts
        match = re.match(r"^(?P<ip>[^:]+):(?P<port>\d+)@(?P<cport>\d+)(?:,(?P<hostname>.+))?$", addr)
        ip = match.group("ip")
        port = int(match.group("port"))
        cport = int(match.group("cport"))
        hostname = match.group("hostname")

        return ClusterNode(
            id=node_id,
            ip=ip,
            port=port,
            cport=cport,
            hostname=hostname,
            flags=set(flags.split(",")),
            master=master,
            ping_sent=int(ping_sent),
            pong_recv=int(pong_recv),
            config_epoch=int(config_epoch),
            link_state=link_state == "connected",
            slots={SlotRange.from_str(s) for s in slots},
        )


def get_shard_pid(conn):
    """Get the PID of a Redis shard connection"""
    return conn.execute_command('info', 'server')['process_id']

def get_all_shards_pids(env):
    """Get PIDs from all environment shards"""
    pids = []
    for shard_conn in env.getOSSMasterNodesConnectionList():
        pid = get_shard_pid(shard_conn)
        pids.append(pid)
    return pids

def get_child_pids(parent_pid):
    """Get all child PIDs of a given parent PID"""
    try:
        parent = psutil.Process(parent_pid)
        children = parent.children(recursive=True)
        return [child.pid for child in children]
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return []

def get_process_status(pid):
    """Get process status using ps command"""
    try:
        result = subprocess.run(['ps', '-o', 'pid,stat,cmd', '-p', str(pid)],
                              capture_output=True, text=True, timeout=5)
        if result.returncode == 0:
            print(f"STATUS Result for PID {pid}: {result.stdout}")
            lines = result.stdout.strip().split('\n')
            if len(lines) >= 2:  # Header + process line
                process_line = lines[1].strip()
                parts = process_line.split(None, 2)  # Split into max 3 parts
                if len(parts) >= 2:
                    return parts[1]  # STAT column
        return "UNKNOWN"
    except Exception as e:
        print(f"Failed to get status for PID {pid}: {e}")
        return "ERROR"

def send_sigalrm_to_children_and_parents(parent_pids):
    """Send SIGALRM signal to all children of the given parent PIDs and to the parents themselves"""
    if not parent_pids:
        print("No parent PIDs provided, skipping SIGALRM")
        return

    total_children_killed = 0
    total_parents_killed = 0

    # First, check status and send SIGALRM to all child processes
    for parent_pid in parent_pids:
        try:
            parent_status = get_process_status(parent_pid)
            print(f"Parent PID {parent_pid} status: {parent_status}")

            child_pids = get_child_pids(parent_pid)
            if not child_pids:
                print(f"No child processes found for parent PID {parent_pid}")
            else:
                print(f"Found {len(child_pids)} child processes for parent PID {parent_pid}: {child_pids}")
                for child_pid in child_pids:
                    try:
                        if psutil.pid_exists(child_pid):
                            child_status = get_process_status(child_pid)
                            print(f"Child PID {child_pid} status: {child_status}")

                            os.kill(child_pid, signal.SIGALRM)
                            print(f"Sent SIGALRM to child process {child_pid} of parent {parent_pid}")
                            total_children_killed += 1
                        else:
                            print(f"Child process {child_pid} no longer exists")
                    except (OSError, ProcessLookupError) as e:
                        print(f"Failed to send SIGALRM to child process {child_pid}: {e}")
        except Exception as e:
            print(f"Error processing children of parent PID {parent_pid}: {e}")

    # Then, send SIGALRM to the parent processes themselves
    for parent_pid in parent_pids:
        try:
            if psutil.pid_exists(parent_pid):
                parent_status = get_process_status(parent_pid)
                print(f"Sending SIGALRM to parent PID {parent_pid} (status: {parent_status})")

                os.kill(parent_pid, signal.SIGALRM)
                print(f"Sent SIGALRM to parent process {parent_pid}")
                total_parents_killed += 1
            else:
                print(f"Parent process {parent_pid} no longer exists")
        except (OSError, ProcessLookupError) as e:
            print(f"Failed to send SIGALRM to parent process {parent_pid}: {e}")
        except Exception as e:
            print(f"Error processing parent PID {parent_pid}: {e}")

    print(f"Total child processes sent SIGALRM: {total_children_killed}")
    print(f"Total parent processes sent SIGALRM: {total_parents_killed}")

def import_middle_slot_range(dest: Redis, source: Redis) -> str:

    def cluster_node_of(conn) -> ClusterNode:
        (result,) = (
            cluster_node
            for line in conn.execute_command("cluster", "nodes").splitlines()
            if "myself" in (cluster_node := ClusterNode.from_str(line)).flags
        )
        return result

    def middle_slot_range(slot_range: SlotRange) -> SlotRange:
        quarter = (slot_range.end - slot_range.start) // 4
        return SlotRange(slot_range.start + quarter, slot_range.end - quarter)

    source_node = cluster_node_of(source)

    slot_range = middle_slot_range(random.choice(list(source_node.slots)))
    return dest.execute_command('CLUSTER', 'MIGRATION', 'IMPORT', slot_range.start, slot_range.end)

def is_migration_complete(conn: Redis, task_id: str) -> bool:
    (migration_status,) = conn.execute_command("CLUSTER", "MIGRATION", "STATUS", "ID", task_id)
    if (to_dict(migration_status)["state"] == "failed"):
        raise TaskIDFailed(f"Migration failed: {migration_status}")
    return to_dict(migration_status)["state"] == "completed"

def create_and_populate_index(env: Env, index_name: str, n_docs: int):
    """Create index with numeric, text, and vector fields and populate with test data"""
    # Create index with multiple field types including vector (using 10 dimensions)
    # Also include fields that will be updated by parallel update threads
    env.expect('FT.CREATE', index_name, 'SCHEMA',
               'n', 'NUMERIC', 'SORTABLE',
               'text', 'TEXT',
               'tag', 'TAG',
               'vector', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '10', 'DISTANCE_METRIC', 'L2',
               'update_counter', 'NUMERIC',
               'timestamp', 'NUMERIC',
               'extra_data', 'TEXT').ok()

    # Set random seed for reproducible vectors
    np.random.seed(42)

    HSET_BATCH = 1000
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(n_docs):
            # Generate a 10-dimensional vector with more variation to avoid same scores
            vector = np.array([
                float(i % 10), float((i * 2) % 10), float((i * 3) % 10),
                float((i * 5) % 10), float((i * 7) % 10), float((i * 11) % 10),
                float((i * 13) % 10), float((i * 17) % 10), float((i * 19) % 10),
                float((i * 23) % 10)
            ], dtype=np.float32)

            # Create more diverse text content with random words
            random.seed(i)  # Use document index as seed for reproducible randomness
            random_words = random.sample(RANDOM_WORDS, min(3, len(RANDOM_WORDS)))
            text_content = f"document {i} content {' '.join(random_words)} data"
            tag_value = "even" if i % 2 == 0 else "odd"
            # force each document to a different slot
            pipe.execute_command('HSET', f'doc-{i}:{{{i % CLUSTER_SLOTS}}}',
                              'n', i,
                              'text', text_content,
                              'tag', tag_value,
                              'vector', vector.tobytes(),
                              'update_counter', 0,
                              'timestamp', int(time.time() * 1000),
                              'extra_data', f'initial_{i}')
            if (i + 1) % HSET_BATCH == 0:
                pipe.execute()
        pipe.execute()

def wait_for_migration_complete(env, dest_shard, source_shard, timeout=200, query_during_migration=None):
    """Helper to wait for slot migration to complete with retry on failure

    Args:
        env: Test environment
        dest_shard: Destination shard connection
        source_shard: Source shard connection
        timeout: Timeout in seconds
        query_during_migration: Optional dict with keys 'query', 'shards', 'expected', 'query_type'
                               to run queries during migration
    """
    task_id = import_middle_slot_range(dest_shard, source_shard)

    # Get all shard PIDs before starting the timeout
    shard_pids = get_all_shards_pids(env)
    env.debugPrint(f"Shard PIDs: {shard_pids}")

    try:
        with TimeLimit(timeout):
            while True:
                try:
                    if query_during_migration:
                        # Pattern with queries during migration
                        while not is_migration_complete(dest_shard, task_id) or not is_migration_complete(source_shard, task_id):
                            env.debugPrint("Querying shards while migration is in progress")
                            query_shards(env, query_during_migration['query'],
                                       query_during_migration['shards'],
                                       query_during_migration['expected'],
                                       query_during_migration['query_type'])
                            env.debugPrint("Query passed")
                            time.sleep(0.001)
                    else:
                        # Original pattern checking both shards
                        while not is_migration_complete(dest_shard, task_id) or not is_migration_complete(source_shard, task_id):
                            time.sleep(0.1)
                    break  # Exit outer loop when migration completes successfully
                except TaskIDFailed as e:
                    print(f"Task failed: {e}")
                    time.sleep(0.1)
    except Exception as e:
        # Check if this is a timeout exception from TimeLimit
        # TimeLimit raises Exception with message starting with 'Timeout:'
        print(f"TimeLimit timeout occurred: {e}")
        print(f"Detected timeout with shard PIDs: {shard_pids}")
        print("Sending SIGALRM to child processes and parent processes of all shards")
        send_sigalrm_to_children_and_parents(shard_pids)
        print("SIGALRM signals sent to child and parent processes")
        # Re-raise the exception to maintain original behavior
        raise

cluster_node_timeout = 60_000 # in milliseconds (1 minute)

def import_slot_range_sanity_test(env: Env, query_type: str = 'FT.SEARCH'):
    n_docs = 5 * CLUSTER_SLOTS
    create_and_populate_index(env, 'idx', n_docs)

    shard1, shard2 = env.getConnection(1), env.getConnection(2)
    if query_type == 'FT.SEARCH':
        query = ('FT.SEARCH', 'idx', '@n:[69 1420]', 'SORTBY', 'n', 'LIMIT', 0, n_docs, 'RETURN', 1, 'n')
    elif query_type == 'FT.AGGREGATE':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n')
    elif query_type == 'FT.AGGREGATE.WITHCURSOR':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n', 'WITHCURSOR', 'COUNT', 10)
    elif query_type == 'FT.HYBRID':
        # Create a 10-dimensional query vector for hybrid search
        random_words_to_query = " ".join(random.sample(RANDOM_WORDS, min(3, len(RANDOM_WORDS))))
        query_vector = np.array([5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0], dtype=np.float32).tobytes()
        query = ('FT.HYBRID', 'idx',
                'SEARCH', f'@n:[69 1420] @text:({random_words_to_query})',
                'VSIM', '@vector', '$BLOB', 'KNN', '2', 'K', str(n_docs),
                'COMBINE', 'RRF', '2', 'CONSTANT', '60', 'PARAMS', 2, 'BLOB', query_vector)

    expected = get_expected(env, query, query_type)

    shards = env.getOSSMasterNodesConnectionList()
    # Sanity check - all shards should return the same results
    query_shards(env, query, shards, expected, query_type)

    # Import slots from shard 2 to shard 1, and wait for it to complete
    wait_for_migration_complete(env, shard1, shard2)

    # Run query_shards for 5 seconds
    start_time = time.time()
    while time.time() - start_time < 5:
        query_shards(env, query, shards, expected, query_type)
        time.sleep(0.1)

def parallel_update_worker(env, n_docs, stop_event):
    """Worker function that continuously updates documents and forces GC"""
    with env.getClusterConnectionIfNeeded() as con:
        update_counter = 0
        while not stop_event.is_set():
            # Update some unrelated fields that are not part of the query
            # We'll add a new field 'update_counter' and 'timestamp' that won't affect search results
            doc_id = random.randint(0, n_docs - 1)
            key = f'doc-{doc_id}:{{{doc_id % CLUSTER_SLOTS}}}'

            # Update fields that are not queried in the test
            con.execute_command('HSET', key,
                              'update_counter', update_counter,
                              'timestamp', int(time.time() * 1000),
                              'extra_data', f'updated_{update_counter}')

            update_counter += 1

            # Force GC collection periodically (every 100 updates)
            if update_counter % 100 == 0:
                forceInvokeGC(env)

            # Small sleep to avoid overwhelming the system
            time.sleep(0.1)

def import_slot_range_test(env: Env, query_type: str = 'FT.SEARCH', parallel_updates: bool = False):
    n_docs = 5 * CLUSTER_SLOTS
    create_and_populate_index(env, 'idx', n_docs)

    if query_type == 'FT.SEARCH':
        query = ('FT.SEARCH', 'idx', '@n:[69 1420]', 'SORTBY', 'n', 'LIMIT', 0, n_docs, 'RETURN', 1, 'n')
    elif query_type == 'FT.AGGREGATE':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n')
    elif query_type == 'FT.AGGREGATE.WITHCURSOR':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n', 'WITHCURSOR', 'COUNT', 10)
    elif query_type == 'FT.HYBRID':
        # Create a 10-dimensional query vector for hybrid search
        random_words_to_query = " ".join(random.sample(RANDOM_WORDS, min(3, len(RANDOM_WORDS))))
        query_vector = np.array([5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0], dtype=np.float32).tobytes()
        query = ('FT.HYBRID', 'idx',
                'SEARCH', f'@n:[69 1420] @text:({random_words_to_query})',
                'VSIM', '@vector', '$BLOB', 'KNN', '2', 'K', str(n_docs),
                'COMBINE', 'RRF', '2', 'CONSTANT', '60', 'PARAMS', 2, 'BLOB', query_vector)

    expected = get_expected(env, query, query_type)

    shards = env.getOSSMasterNodesConnectionList()
    shard1, shard2 = env.getConnection(1), env.getConnection(2)

    # Sanity check - all shards should return the same results
    env.debugPrint("Querying all shards for sanity check")
    query_shards(env, query, shards, expected, query_type)
    env.debugPrint("Sanity check passed")

    update_thread = None
    stop_event = None
    if parallel_updates:
        # Start background threads that will keep doing updates and forcing GC
        env.debugPrint("Starting parallel update thread")
        stop_event = threading.Event()
        update_thread = threading.Thread(target=parallel_update_worker,
                                  args=(env, n_docs, stop_event),
                                  name=f"UpdateWorker")
        update_thread.daemon = True
        update_thread.start()

        time.sleep(0.5)

    # Test searching while importing slots from shard 2 to shard 1
    wait_for_migration_complete(env, shard1, shard2, query_during_migration={'query': query, 'shards': shards, 'expected': expected, 'query_type': query_type})
    env.debugPrint("Querying shards after migration")
    # Run query_shards for 5 seconds
    start_time = time.time()
    while time.time() - start_time < 5:
        query_shards(env, query, shards, expected, query_type)
        time.sleep(0.1)
    env.debugPrint("Query after migration passed")

    if update_thread:
        # Stop and join the update threads
        env.debugPrint("Stopping parallel update thread")
        stop_event.set()
        update_thread.join(timeout=30.0)  # Wait up to 30 seconds for the thread to stop
        env.debugPrint("Parallel update thread stopped")

@skip(cluster=False, min_shards=2)
def test_ft_search_import_slot_range():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_search_import_slot_range_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_import_slot_range():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_import_slot_range_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_withcursor_import_slot_range():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_withcursor_import_slot_range_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.HYBRID')

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.HYBRID')

# Tests with parallel updates enabled
@skip(cluster=False, min_shards=2)
def test_ft_search_import_slot_range_parallel_updates():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.SEARCH', parallel_updates=True)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_search_import_slot_range_parallel_updates_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.SEARCH', parallel_updates=True)

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_import_slot_range_parallel_updates():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.AGGREGATE', parallel_updates=True)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_import_slot_range_parallel_updates_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.AGGREGATE', parallel_updates=True)

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_withcursor_import_slot_range_parallel_updates():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.AGGREGATE.WITHCURSOR', parallel_updates=True)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_withcursor_import_slot_range_parallel_updates_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.AGGREGATE.WITHCURSOR', parallel_updates=True)

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range_parallel_updates():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_test(env, 'FT.HYBRID', parallel_updates=True)

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range_parallel_updates_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_test(env, 'FT.HYBRID', parallel_updates=True)

@skip(cluster=False, min_shards=2)
def test_ft_search_import_slot_range_sanity():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_sanity_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_search_import_slot_range_sanity_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_sanity_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_import_slot_range_sanity():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_sanity_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_import_slot_range_sanity_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_sanity_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2)
def test_ft_aggregate_withcursor_import_slot_range_sanity():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_sanity_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_aggregate_withcursor_import_slot_range_sanity_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_sanity_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range_sanity():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    import_slot_range_sanity_test(env, 'FT.HYBRID')

@skip(cluster=False, min_shards=2)
def test_ft_hybrid_import_slot_range_sanity_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    import_slot_range_sanity_test(env, 'FT.HYBRID')

def add_shard_and_migrate_test(env: Env, query_type: str = 'FT.SEARCH'):
    initial_shards_count = env.shardsCount
    n_docs = 5 * CLUSTER_SLOTS
    create_and_populate_index(env, 'idx', n_docs)

    shard1 = env.getConnection(1)

    if query_type == 'FT.SEARCH':
        query = ('FT.SEARCH', 'idx', '@n:[69 1420]', 'SORTBY', 'n', 'LIMIT', 0, n_docs, 'RETURN', 1, 'n')
    elif query_type == 'FT.AGGREGATE':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n')
    elif query_type == 'FT.AGGREGATE.WITHCURSOR':
        query = ('FT.AGGREGATE', 'idx', '@n:[69 1420]', 'SORTBY', 2, '@n', 'ASC', 'LIMIT', 0, n_docs, 'LOAD', 1, 'n', 'WITHCURSOR', 'COUNT', 10)
    elif query_type == 'FT.HYBRID':
        # Create a 10-dimensional query vector for hybrid search
        random_words_to_query = " ".join(random.sample(RANDOM_WORDS, min(3, len(RANDOM_WORDS))))
        query_vector = np.array([5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0], dtype=np.float32).tobytes()
        query = ('FT.HYBRID', 'idx',
                'SEARCH', f'@n:[69 1420] @text:({random_words_to_query})',
                'VSIM', '@vector', '$BLOB', 'KNN', '2', 'K', str(n_docs),
                'COMBINE', 'RRF', '2', 'CONSTANT', '60', 'PARAMS', 2, 'BLOB', query_vector)

    expected = get_expected(env, query, query_type)

    # Sanity check - all shards should return the same results
    shards = env.getOSSMasterNodesConnectionList()
    query_shards(env, query, shards, expected, query_type)

    # Add a new shard
    env.addShardToClusterIfExists()
    time.sleep(5)
    new_shard = env.getConnection(shardId=initial_shards_count+1)
    # ...and migrate slots from shard 1 to the new shard
    wait_for_migration_complete(env, new_shard, shard1, query_during_migration={'query': query, 'shards': shards, 'expected': expected, 'query_type': query_type})
    # Expect new shard to have the index schema
    env.assertEqual(new_shard.execute_command('FT._LIST'), ['idx'])

    env.waitCluster()
    shards.append(new_shard)
    # Run query_shards for 5 seconds
    start_time = time.time()
    while time.time() - start_time < 5:
        query_shards(env, query, shards, expected, query_type)
        time.sleep(0.1)

@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    add_shard_and_migrate_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2, asan=True)
def test_add_shard_and_migrate_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    add_shard_and_migrate_test(env, 'FT.SEARCH')

@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate_aggregate():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    add_shard_and_migrate_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2, asan=True)
def test_add_shard_and_migrate_aggregate_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    add_shard_and_migrate_test(env, 'FT.AGGREGATE')

@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate_aggregate_withcursor():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    add_shard_and_migrate_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2, asan=True)
def test_add_shard_and_migrate_aggregate_withcursor_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    add_shard_and_migrate_test(env, 'FT.AGGREGATE.WITHCURSOR')

@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate_hybrid():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    add_shard_and_migrate_test(env, 'FT.HYBRID')

@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate_hybrid_BG():
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2')
    add_shard_and_migrate_test(env, 'FT.HYBRID')

@skip(cluster=True)
def test_slots_info_errors(env: Env):
    """Malformed slot payloads and duplicate slot arguments retain their parse errors."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE').ok()
    env.expect('DEBUG', 'MARK-INTERNAL-CLIENT').ok()

    for header_length in range(4):
        env.expect('_FT.SEARCH', 'idx', '*', '_SLOTS_INFO', b'\x01' * header_length).error().contains('Failed to deserialize _SLOTS_INFO data')
    env.expect('_FT.SEARCH', 'idx', '*', '_SLOTS_INFO', 'invalid_slots_data').error().contains('Failed to deserialize _SLOTS_INFO data')
    env.expect('_FT.SEARCH', 'idx', '*', '_SLOTS_INFO', generate_slots(range(0, 0)), '_SLOTS_INFO', generate_slots(range(0, 0))).error().contains('_SLOTS_INFO already specified')
    env.expect('_FT.HYBRID', 'idx', 'SEARCH', '*', 'VSIM', '@n', '$BLOB', '_SLOTS_INFO', generate_slots(range(0, 0)), '_SLOTS_INFO', generate_slots(range(0, 0)), 'PARAMS', '2', 'BLOB', b'\x00\x00\x00\x00').error().contains('_SLOTS_INFO: Argument specified multiple times')


@skip(cluster=True)
def test_missing_slots_info_fallback(env: Env):
    """Internal queries that arrive without _SLOTS_INFO (as sent by coordinators older
    than 8.4) must not fail; the shard falls back to its current local slots (MOD-16047)."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc:1', 'n', '1')
    env.expect('DEBUG', 'MARK-INTERNAL-CLIENT').ok()

    # _FT.SEARCH without _SLOTS_INFO falls back to the local slots and returns results
    res = env.cmd('_FT.SEARCH', 'idx', '*')
    env.assertEqual(res[0], 1)
    env.assertEqual(res[1], 'doc:1')

    # Same for _FT.AGGREGATE
    res = env.cmd('_FT.AGGREGATE', 'idx', '*', 'LOAD', '1', '@n')
    env.assertEqual(res[1:], [['n', '1']])


def info_modules_to_dict(conn):
    res = conn.execute_command('INFO MODULES')
    info = dict()
    section_name = ""
    for line in res.splitlines():
      if line:
        if line.startswith('#'):
          section_name = line[2:]
          info[section_name] = dict()
        else:
          data = line.split(':', 1)
          info[section_name][data[0]] = data[1]
    return info

def _test_ft_cursors_trimmed_profile_warning(env: Env):
    run_command_on_all_shards(env, 'CONFIG', 'SET', 'search-_max-trim-delay-ms', 2500)

    n_docs = CLUSTER_SLOTS
    create_and_populate_index(env, 'idx', n_docs)

    shard1, shard2 = env.getConnection(1), env.getConnection(2)
    query = ('_FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '@n:[1 999999]', 'LOAD', 1, 'n', 'WITHCURSOR', '_SLOTS_INFO', generate_slots(range(int(CLUSTER_SLOTS/env.shardsCount) + 1, 2 * int(CLUSTER_SLOTS/env.shardsCount) + 2)))
    shard2.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    _, cursor_id = shard2.execute_command(*query)
    wait_for_migration_complete(env, shard1, shard2)
    time.sleep(5)
    res, cursor_id = shard2.execute_command('_FT.CURSOR', 'PROFILE', 'idx', cursor_id, 'COUNT', 1)
    env.assertContains('Results may be incomplete due to Atomic Slot Migration', res['Profile']['Shards'][0]['Warning'][0])

def _test_ft_cursors_trimmed(env: Env, protocol: int):
    for shard in env.getOSSMasterNodesConnectionList():
        shard.execute_command('CONFIG', 'SET', 'search-_max-trim-delay-ms', 2500)
    n_docs = CLUSTER_SLOTS
    create_and_populate_index(env, 'idx', n_docs)

    shard1, shard2 = env.getConnection(1), env.getConnection(2)

    query = ('FT.AGGREGATE', 'idx', '@n:[1 999999]', 'LOAD', 1, 'n', 'WITHCURSOR')
    env.expect('DEBUG', 'MARK-INTERNAL-CLIENT').ok()
    expected = get_expected(env, query, 'FT.AGGREGATE.WITHCURSOR', protocol)
    _, cursor_id = env.cmd(*query)
    wait_for_migration_complete(env, shard1, shard2)
    time.sleep(5)
    total_results = []
    num_warnings = 0
    while cursor_id != 0:
        res, cursor_id = env.cmd('FT.CURSOR', 'READ', 'idx', cursor_id, 'COUNT', 10)
        if protocol == 2:
          total_results.extend(res)
        else:
          total_results.append(res)
        if protocol == 3:
          if 'warning' in res and len(res['warning']) > 0:
            num_warnings += 1
            env.assertContains('Results may be incomplete due to Atomic Slot Migration', res['warning'][0])

    if protocol == 2:
      results_set = {item[1] for item in total_results if isinstance(item, list) and len(item) == 2 and item[0] == 'n'}
      expected_set = {item[1] for item in expected if isinstance(item, list) and len(item) == 2 and item[0] == 'n'}
      env.assertNotEqual(results_set, expected_set)
      env.assertGreater(len(expected_set), len(results_set))
    else:
      env.assertGreaterEqual(num_warnings, 1)
      # For protocol 3 with RESP3 format, results are in dict format
      results_set = set()
      expected_set = set()

      # Extract from total_results - each item in the list is a cursor response
      for res in total_results:
          if isinstance(res, dict) and 'results' in res:
              for result in res['results']:
                  if 'extra_attributes' in result and 'n' in result['extra_attributes']:
                      results_set.add(result['extra_attributes']['n'])

      # Extract from expected (dict format)
      for res in expected:
          if isinstance(res, dict) and 'results' in res:
              for result in res['results']:
                if 'extra_attributes' in result and 'n' in result['extra_attributes']:
                    expected_set.add(result['extra_attributes']['n'])

      env.assertNotEqual(results_set, expected_set)
      env.assertGreater(len(expected_set), len(results_set))

      for shard_id, shard in enumerate(env.getOSSMasterNodesConnectionList(), 1):
        shard_num_warnings = 0
        coord_num_warnings = 0
        info_dict = info_modules_to_dict(shard)
        if 'search_warnings_and_errors' in info_dict and 'search_shard_total_query_warnings_asm_inaccurate_results' in info_dict['search_warnings_and_errors']:
            shard_num_warnings = int(info_dict['search_warnings_and_errors']['search_shard_total_query_warnings_asm_inaccurate_results'])
        if 'search_coordinator_warnings_and_errors' in info_dict and 'search_coord_total_query_warnings_asm_inaccurate_results' in info_dict['search_coordinator_warnings_and_errors']:
            coord_num_warnings = int(info_dict['search_coordinator_warnings_and_errors']['search_coord_total_query_warnings_asm_inaccurate_results'])
        if shard_id == 1:
            env.assertEqual(shard_num_warnings, 0)
            env.assertGreater(coord_num_warnings, 0)
            if protocol == 3:
              # ShardID 1 is the coordinator so it gets the warnings as nonInternal and are the ones seen in the replies
              env.assertEqual(num_warnings, coord_num_warnings)
        elif (shard_id == 2):
            # ShardID 2 is the one where trimming happens (source shard), so it puts its warnings in the shard
            env.assertGreater(shard_num_warnings, 0)
            env.assertEqual(coord_num_warnings, 0)
        else:
            # Other shards don't have any warnings
            env.assertEqual(shard_num_warnings, 0)
            env.assertEqual(coord_num_warnings, 0)

@skip(cluster=False, min_shards=2)
def test_ft_cursors_trimmed_protocol_2():
    protocol = 2
    env = Env(clusterNodeTimeout=cluster_node_timeout, protocol=protocol)
    _test_ft_cursors_trimmed(env, protocol)

@skip(cluster=False, min_shards=2)
def test_ft_cursors_trimmed_protocol_3():
    protocol = 3
    env = Env(clusterNodeTimeout=cluster_node_timeout, protocol=protocol)
    _test_ft_cursors_trimmed(env, protocol)

@skip(cluster=False, min_shards=2)
def test_ft_cursors_trimmed_protocol_3_profile():
    protocol = 3
    env = Env(clusterNodeTimeout=cluster_node_timeout, protocol=protocol)
    _test_ft_cursors_trimmed_profile_warning(env)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_cursors_trimmed_BG_protocol_2():
    protocol = 2
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2', protocol=protocol)
    _test_ft_cursors_trimmed(env, protocol)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_cursors_trimmed_BG_protocol_3():
    protocol = 3
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2', protocol=protocol)
    _test_ft_cursors_trimmed(env, protocol)

@skip(cluster=False, min_shards=2, asan=True)
def test_ft_cursors_trimmed_BG_protocol_3_profile():
    protocol = 3
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 2', protocol=protocol)
    _test_ft_cursors_trimmed_profile_warning(env)

@skip(cluster=False, min_shards=2)
def test_migrate_no_indexes():
    env = Env(clusterNodeTimeout=cluster_node_timeout)

    # Set trim delay to prevent trimming during test
    for shard in env.getOSSMasterNodesConnectionList():
        shard.execute_command('CONFIG', 'SET', 'search-_max-trim-delay-ms', 10000000)
        shard.execute_command('CONFIG', 'SET', 'search-_min-trim-delay-ms', 1000000)

    # Add documents without creating any index
    n_docs = 5 * CLUSTER_SLOTS
    HSET_BATCH = 1000
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(n_docs):
            pipe.execute_command('HSET', f'doc-{i}:{{{i % CLUSTER_SLOTS}}}',
                              'n', i,
                              'text', f'document {i} content data',
                              'tag', 'even' if i % 2 == 0 else 'odd')
            if (i + 1) % HSET_BATCH == 0:
                pipe.execute()
        pipe.execute()

    shard1, shard2 = env.getConnection(1), env.getConnection(2)

    # Measure migration time
    start_time = time.time()
    wait_for_migration_complete(env, shard1, shard2)
    migration_time = time.time() - start_time
    env.debugPrint(f"Migration time: {migration_time}")
    env.assertLess(migration_time, 300.0)

@skip(cluster=False, min_shards=2)
def test_index_created_during_import_indexes_every_key():
    """An index created while a shard imports slots indexes the keys the import brought before
    the index existed: the destination's backfill skips slots it does not serve yet, so it waits
    for the import to end before scanning."""
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    n_docs = CLUSTER_SLOTS
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(n_docs):
            pipe.execute_command('HSET', f'doc-{i}:{{{i}}}', 'n', i)
        pipe.execute()

    dest, source = env.getConnection(1), env.getConnection(2)
    # Slow the source's slot snapshot so the import is still open when the index is created. The
    # snapshot child keeps the delay it was forked with.
    source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 2000)
    try:
        task_id = import_middle_slot_range(dest, source)
        # Let part of the snapshot reach the destination first.
        time.sleep(1)
        env.assertFalse(is_migration_complete(dest, task_id))
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()
        env.assertFalse(is_migration_complete(dest, task_id),
                        message='the import ended before the index was created')
    finally:
        source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 0)
    with TimeLimit(120, 'the import did not complete'):
        while not is_migration_complete(dest, task_id) or not is_migration_complete(source, task_id):
            time.sleep(0.1)

    waitForIndex(env, 'idx')
    env.assertEqual(env.cmd('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0), [n_docs])

@skip(cluster=False, min_shards=2)
def test_index_created_during_import_into_an_empty_shard_indexes_every_key():
    """An index created on a shard that holds nothing but the slots it imports still backfills:
    DBSIZE leaves out the importing slots, so it is 0 there, yet the keys imported before the
    index existed must be indexed once the import ends."""
    env = Env(clusterNodeTimeout=cluster_node_timeout, enableDebugCommand=True)
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(CLUSTER_SLOTS):
            pipe.execute_command('HSET', f'doc-{i}:{{{i}}}', 'n', i)
        pipe.execute()

    source = env.getConnection(1)
    # A new node joins the cluster with no slots and no keys, and imports from the source.
    initial_shards_count = env.shardsCount
    env.addShardToClusterIfExists()
    dest = env.getConnection(shardId=initial_shards_count + 1)

    def keys_held(conn):
        # INFO keyspace counts every key, the importing slots' too.
        return conn.info('keyspace').get('db0', {}).get('keys', 0)

    def dest_docs():
        return dest.execute_command('INFO', 'MODULES')['search_total_num_docs_in_indexes']

    # Slow the source's slot snapshot so the import is still open when the index is created. The
    # snapshot child keeps the delay it was forked with.
    source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 2000)
    try:
        task_id = import_middle_slot_range(dest, source)
        # Enough keys before the index that a missed backfill shows.
        wait_for_condition(lambda: (keys_held(dest) >= 100, {'keys': keys_held(dest)}),
                           'the imported keys did not reach the destination')
        env.assertEqual(dest.execute_command('DBSIZE'), 0)
        # Created on the destination alone, so that the test does not depend on when the
        # coordinator learns of the new shard.
        dest.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
        dest.execute_command('_FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')
        env.assertFalse(is_migration_complete(dest, task_id),
                        message='the import ended before the index was created')
    finally:
        source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 0)
    with TimeLimit(120, 'the import did not complete'):
        while not is_migration_complete(dest, task_id) or not is_migration_complete(source, task_id):
            time.sleep(0.1)

    imported = dest.execute_command('DBSIZE')
    env.assertGreater(imported, 0)
    wait_for_condition(lambda: (dest_docs() == imported, {'docs': dest_docs(), 'keys': imported}),
                       'the destination did not index every imported key', timeout=60)

@skip(cluster=False, min_shards=2)
def test_replica_full_synced_during_import_indexes_an_index_created_after():
    """A replica of the destination full-syncs mid-import, then an index created on the cluster
    reaches it while the import is still open. The replica learns of the import from the RDB it
    loads, so its backfill also waits for the import to end and indexes every key its master has."""
    env = Env(clusterNodeTimeout=cluster_node_timeout, enableDebugCommand=True)
    n_docs = CLUSTER_SLOTS
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(n_docs):
            pipe.execute_command('HSET', f'doc-{i}:{{{i}}}', 'n', i)
        pipe.execute()

    dest, source = env.getConnection(1), env.getConnection(2)
    # A new node joins the cluster with no slots, then follows the destination.
    initial_shards_count = env.shardsCount
    env.addShardToClusterIfExists()
    replica = env.getConnection(shardId=initial_shards_count + 1)
    replica.execute_command('CLUSTER', 'REPLICATE', dest.execute_command('CLUSTER', 'MYID'))

    def replica_synced():
        info = replica.info('replication')
        return (info.get('master_link_status') == 'up' and
                not info.get('master_sync_in_progress')), info
    wait_for_condition(replica_synced, 'the replica did not sync with the destination')

    def shard_docs(conn):
        # The node's own count: FT.INFO would sum the whole cluster's.
        return conn.execute_command('INFO', 'MODULES')['search_total_num_docs_in_indexes']

    def full_syncs():
        return dest.info('stats')['sync_full']

    source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 2000)
    try:
        task_id = import_middle_slot_range(dest, source)
        time.sleep(1)
        env.assertFalse(is_migration_complete(dest, task_id))
        # Full-sync the replica now: its PSYNC names a replication ID the master no longer has.
        syncs = full_syncs()
        dest.execute_command('DEBUG', 'CHANGE-REPL-ID')
        replica.execute_command('CLIENT', 'KILL', 'TYPE', 'master')
        wait_for_condition(lambda: (full_syncs() > syncs, {}),
                           'the replica did not full-sync from the destination')
        wait_for_condition(replica_synced, 'the replica did not load the snapshot')
        env.assertFalse(is_migration_complete(dest, task_id),
                        message='the import ended before the replica full-synced')
        env.expect('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC').ok()
        wait_for_condition(lambda: ('idx' in replica.execute_command('FT._LIST'), {}),
                           'the index did not reach the replica')
        env.assertFalse(is_migration_complete(dest, task_id),
                        message='the import ended before the index was created')
    finally:
        source.execute_command('CONFIG', 'SET', 'rdb-key-save-delay', 0)
    with TimeLimit(120, 'the import did not complete'):
        while not is_migration_complete(dest, task_id) or not is_migration_complete(source, task_id):
            time.sleep(0.1)

    waitForIndex(env, 'idx')
    dest_docs = shard_docs(dest)
    env.assertEqual(dest_docs, dest.execute_command('DBSIZE'))
    wait_for_condition(lambda: (shard_docs(replica) == dest_docs, {'replica': shard_docs(replica)}),
                       'the replica did not index every key of its master', timeout=60)

# Constant value for _COORD_DISPATCH_TIME argument in internal commands
ASM_COORD_DISPATCH_TIME = '1000000'  # 1ms in nanoseconds


def _get_shard_slots_data(shard):
    """Return (slots_set, slots_data) for the given shard connection.

    Inspects ``CLUSTER NODES`` to find the "myself" entry, builds the full set
    of hash slots owned by that shard, and returns both the set and the encoded
    ``slots_data`` string expected by ``_SLOTS_INFO``.
    """
    shard_node = None
    for line in shard.execute_command("cluster", "nodes").splitlines():
        node = ClusterNode.from_str(line)
        if "myself" in node.flags:
            shard_node = node
            break

    slots = set()
    for sr in shard_node.slots:
        slots.update(range(sr.start, sr.end + 1))

    return slots, generate_slots(slots)


def _update_docs_removing_word(shard, n_docs, slots):
    """Overwrite every doc whose slot is owned by *shard*, replacing its
    description so that it no longer contains the word "shoes".

    Keys that have already migrated away are silently skipped.
    """
    for i in range(n_docs):
        slot = i % CLUSTER_SLOTS
        if slot in slots:
            try:
                shard.execute_command('HSET', f'doc:{i}:{{{slot}}}',
                                      'description', f'basketball sneakers product {i}')
            except redis.exceptions.ResponseError as e:
                if not (isinstance(e, (redis.exceptions.MovedError, redis.exceptions.AskError)) or
                        str(e).startswith(('MOVED', 'ASK'))):
                    raise


def _write_memory_pressure_docs(shard, start, count, slots):
    """Write *count* new documents (keys ``newdoc:<i>``) whose slots fall in
    *slots*, using repetitive text to force memory reuse over previously freed
    inverted-index blocks.

    Keys whose slot is not owned by *shard* are skipped.
    """
    for i in range(start, start + count):
        slot = i % CLUSTER_SLOTS
        if slot in slots:
            vector = np.array([float(i), float(i % 10)], dtype=np.float32)
            try:
                shard.execute_command('HSET', f'newdoc:{i}:{{{slot}}}',
                                      'description', f'basketball sneakers product {i} ' * 10,
                                      'embedding', vector.tobytes())
            except redis.exceptions.ResponseError as e:
                if not (isinstance(e, (redis.exceptions.MovedError, redis.exceptions.AskError)) or
                        str(e).startswith(('MOVED', 'ASK'))):
                    raise


def _drain_cursor(shard, cursor_id, index):
    """Read all pages of a cursor and return the list of ``__key`` values.

    Repeatedly calls ``_FT.CURSOR READ`` until the server returns cursor id 0,
    collecting every ``__key`` value found in each page.
    """
    keys = []
    current_cursor = cursor_id
    while current_cursor != 0:
        cursor_response = shard.execute_command('_FT.CURSOR', 'READ', index, current_cursor)
        results_array = cursor_response[0]
        current_cursor = cursor_response[1]
        for result in results_array[1:]:  # Skip the count at index 0
            result_dict = dict(zip(result[::2], result[1::2]))
            key = result_dict.get('__key')
            if key is not None:
                keys.append(key)
    return keys

@skip(cluster=False, min_shards=2)
def test_hybrid_cursor_after_add_shard_migration():
    """FT.HYBRID cursors access freed memory when slots are migrated to a new shard.

    This test realistically reproduces the flaky failure seen in
    test_add_shard_and_migrate_hybrid without artificially poisoning memory.

    With WORKERS=0, _FT.HYBRID WITHCURSOR creates a cursor whose iterators are
    not consumed (no background depletion). After migration, the inverted index
    for the search term is emptied via document updates and freed via GC. When
    the cursor is later read, the iterator references freed memory. In production
    this is a use-after-free that can crash the server if the allocator reuses
    those blocks; in this test the observable symptom is 0 results.

    The sequence:
    1. Create index, populate docs with "shoes" on shard1
    2. Create _FT.HYBRID WITHCURSOR on shard1 searching for "shoes" (WORKERS=0)
    3. Add a new shard and migrate a middle slot range from shard1 to new shard
    4. Update ALL remaining docs on shard1: replace "shoes" with unrelated text
    5. Force GC → "shoes" inverted index has 0 entries → GC frees ALL its blocks
    6. Write new documents with different text to force memory reuse
    7. Read cursor on shard1 → 15 buffered results (fixed) or 0 results (unfixed)

    With the fix (foreground depletion via RPDepleter), step 2 buffers all results
    before pausing the cursor, so step 7 serves from the buffer.
    """
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 0')

    # Set short trim delays so trimming starts quickly after migration completes.
    for shard in env.getOSSMasterNodesConnectionList():
        shard.execute_command('CONFIG', 'SET', 'search-_min-trim-delay-ms', 50)
        shard.execute_command('CONFIG', 'SET', 'search-_max-trim-delay-ms', 100)

    n_docs = 500
    env.expect('FT.CREATE', 'idx', 'SCHEMA',
               'description', 'TEXT',
               'embedding', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2').ok()

    # Populate docs - they will be spread across both shards via cluster hashing
    HSET_BATCH = 1000
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i in range(n_docs):
            vector = np.array([float(i), float(i % 10)], dtype=np.float32)
            pipe.execute_command('HSET', f'doc:{i}:{{{i % CLUSTER_SLOTS}}}',
                              'description', f'running shoes item {i}',
                              'embedding', vector.tobytes())
            if (i + 1) % HSET_BATCH == 0:
                pipe.execute()
        pipe.execute()

    shard1 = env.getConnection(1)

    # Get shard1's slot ranges for _SLOTS_INFO
    _, slots_data = _get_shard_slots_data(shard1)

    # Step 1: Create hybrid cursor on shard1. With WORKERS=0, the iterators
    # are not consumed — the cursor is paused before reading any results.
    shard1.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    query_vec = np.array([0.0, 0.0], dtype=np.float32)
    result = shard1.execute_command(
        '_FT.HYBRID', 'idx', 'SEARCH', '@description:shoes',
        'VSIM', '@embedding', '$BLOB',
        'COMBINE', 'RRF', '2', 'WINDOW', '15',
        'WITHCURSOR', '_SLOTS_INFO', slots_data,
        'PARAMS', '2', 'BLOB', query_vec.tobytes(),
        '_COORD_DISPATCH_TIME', ASM_COORD_DISPATCH_TIME)

    # Parse cursor IDs from result
    if isinstance(result, list) and 'warnings' in result:
        result = result[:result.index('warnings')]
    result_dict = dict(zip(result[::2], result[1::2]))
    search_cursor = result_dict.get('SEARCH', 0)
    env.assertTrue(search_cursor != 0, message="Search cursor should be valid")

    # Step 2: Add a new shard and migrate a middle slot range from shard1 to new shard
    initial_shards_count = env.shardsCount
    env.addShardToClusterIfExists()
    time.sleep(5)
    new_shard = env.getConnection(shardId=initial_shards_count + 1)

    # Also set trim delays on the new shard
    new_shard.execute_command('CONFIG', 'SET', 'search-_min-trim-delay-ms', 50)
    new_shard.execute_command('CONFIG', 'SET', 'search-_max-trim-delay-ms', 100)

    task_id = import_middle_slot_range(new_shard, shard1)
    with TimeLimit(200):
        while not is_migration_complete(new_shard, task_id) or not is_migration_complete(shard1, task_id):
            time.sleep(0.1)

    # Step 3: Update ALL remaining docs on shard1 to remove "shoes" from their text.
    # This causes the "shoes" inverted index to have 0 entries after GC, so GC
    # will free ALL its blocks — not just the ones for migrated docs.
    env.debugPrint("Updating remaining docs on shard1 to remove 'shoes' from text")
    current_shard1_slots, _ = _get_shard_slots_data(shard1)
    _update_docs_removing_word(shard1, n_docs, current_shard1_slots)

    # Step 4: Wait for trimming, then force GC to free the now-empty "shoes" inverted index
    env.debugPrint("Running GC to free empty 'shoes' inverted index blocks")
    time.sleep(1)  # Allow trim timer to fire

    for _ in range(5):
        try:
            shard1.execute_command('_FT.DEBUG', 'GC_FORCEINVOKE', 'idx')
        except Exception:
            pass
        time.sleep(0.2)

    # Step 5: Write new documents with different text to force memory reuse
    # over the freed "shoes" inverted index blocks.
    env.debugPrint("Writing new documents to force memory reuse")
    _write_memory_pressure_docs(shard1, n_docs, 500, current_shard1_slots)

    # Step 6: Read ALL results from the cursor on shard1.
    # On unfixed code: the "shoes" inverted index has been freed, so the
    # iterator reads invalid memory and returns 0 results.
    # On fixed code: results were buffered before the cursor was paused,
    # so cursor READ serves from the buffer regardless of index state.
    all_results = _drain_cursor(shard1, search_cursor, 'idx')

    env.debugPrint(f"Cursor returned {len(all_results)} results after add-shard migration")

    env.assertEqual(len(all_results), 15,
                    message=f"Expected cursor to return 15 results (WINDOW=15, buffered before "
                            f"migration), but got {len(all_results)}. Without the fix "
                            f"(foreground depletion), the cursor returns 0 results because "
                            f"the inverted index memory was freed after migration + GC.")


@skip(cluster=False, min_shards=2)
def test_import_end_drains_with_event_workers():
    """At WORKERS 0 an ASM import grows the importing shard's pool to MIN_OPERATION_WORKERS, and
    when the import ends with vector jobs still queued, the whole pool drains them before shrinking
    to the maintenance floor."""
    env = Env(clusterNodeTimeout=cluster_node_timeout, moduleArgs='WORKERS 0', enableDebugCommand=True)
    dim = 8
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'v', 'VECTOR', 'HNSW', '6', 'TYPE', 'FLOAT32',
               'DIM', dim, 'DISTANCE_METRIC', 'L2', 'batch', 'TAG').ok()
    rng = np.random.default_rng(18989)
    vectors = {f'doc-{i}:{{{i}}}': create_np_array_typed(rng.random(dim)).tobytes()
               for i in range(CLUSTER_SLOTS)}
    with env.getClusterConnectionIfNeeded() as con:
        pipe = con.pipeline(transaction=False)
        for i, (key, vector) in enumerate(vectors.items()):
            pipe.execute_command('HSET', key, 'v', vector, 'batch', i // 1024)
        pipe.execute()
    drain_workers(env)

    dest, source = env.getConnection(1), env.getConnection(2)

    def log_path(conn):
        return os.path.join(conn.execute_command('CONFIG', 'GET', 'dir')[1],
                            conn.execute_command('CONFIG', 'GET', 'logfile')[1])

    def pool_state():
        pipe = dest.pipeline(transaction=True)
        pipe.execute_command(debug_cmd(), 'WORKERS', 'N_THREADS')
        pipe.execute_command(debug_cmd(), 'WORKERS', 'STATS')
        n_threads, stats = pipe.execute()
        stats = to_dict(stats)
        return n_threads, stats['totalJobsDone'], stats['lowPriorityPendingJobs'] + stats['highPriorityPendingJobs']

    env.assertEqual(pool_state()[0], 1)
    # Paused, the imported vectors stay queued when the import ends, and the shrink is deferred.
    dest.execute_command(debug_cmd(), 'WORKERS', 'PAUSE')
    task_id = import_middle_slot_range(dest, source)
    with TimeLimit(120, 'the import did not complete'):
        while not is_migration_complete(dest, task_id) or not is_migration_complete(source, task_id):
            time.sleep(0.1)
    n_threads, done, queued = pool_state()
    env.assertEqual(n_threads, 4)
    env.assertGreater(queued, 0)
    with open(log_path(dest)) as f:
        log = f.read()
    import_end = log.rfind('Got ASM import completed event')
    env.assertGreater(import_end, -1)
    deferred = re.search(r'Deferring the workers threadpool shrink from 4 to 1 threads until (\d+) jobs',
                         log[import_end:])
    env.assertTrue(deferred is not None, message='the import end did not defer the shrink')
    if deferred:
        env.assertEqual(int(deferred.group(1)), done + queued)

    dest.execute_command(debug_cmd(), 'WORKERS', 'RESUME')
    samples = []
    with TimeLimit(60, 'the pool did not shrink to the floor'):
        while True:
            samples.append(pool_state())
            if samples[-1][0] == 1:
                break
            time.sleep(0.01)
    env.assertEqual([s for s in samples if s[2] > 0 and s[0] != 4], [])
    env.assertEqual(samples[-1][2], 0, message=samples[-1])

    drain_workers(env)
    # Every job queued by the import ran exactly once.
    env.assertEqual(getWorkersThpoolStatsFromShard(dest)['totalJobsDone'], done + queued)

    # The source trims the migrated slots after a delay, and that trim is an event of its own,
    # reported by whichever of the active and background trim paths Redis took.
    with TimeLimit(30, 'the source did not trim the migrated slots'):
        while True:
            with open(log_path(source)) as f:
                log = f.read()
            if 'Got ASM trim completed event' in log or 'Got ASM background trim event' in log:
                break
            time.sleep(0.1)
    with TimeLimit(30, 'the shards did not settle on the maintenance floor'):
        while any(conn.execute_command(debug_cmd(), 'WORKERS', 'N_THREADS') != 1 or
                  getWorkersThpoolStatsFromShard(conn)['numThreadsAlive'] != 1
                  for conn in env.getOSSMasterNodesConnectionList()):
            time.sleep(0.1)
    env.assertEqual(getWorkersThpoolNumThreadsFromAllShards(env), [1] * env.shardsCount)
    env.expect('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0).equal([len(vectors)])
    # Cover all migrated slots, including labels the graph walk never visits.
    keys = list(vectors)
    for start in range(0, len(keys), 1024):
        batch = keys[start:start + 1024]
        key = batch[0]
        scan = env.cmd('FT.SEARCH', 'idx',
                       f'(@batch:{{{start // 1024}}})=>[KNN {len(batch)} @v $b HYBRID_POLICY ADHOC_BF AS score]',
                       'PARAMS', 2, 'b', vectors[key], 'RETURN', 1, 'score',
                       'SORTBY', 'score', 'LIMIT', 0, len(batch), 'DIALECT', 2)
        env.assertEqual(set(scan[1::2]), set(batch))
        for label, fields in zip(scan[1::2], scan[2::2]):
            env.assertAlmostEqual(float(fields[1]), squared_l2(vectors[label], vectors[key]), delta=1e-4)

        res = env.cmd('FT.SEARCH', 'idx', '*=>[KNN 1 @v $b AS score]', 'PARAMS', 2,
                      'b', vectors[key], 'RETURN', 1, 'score', 'DIALECT', 2)
        env.assertAlmostEqual(float(res[2][1]), squared_l2(vectors[res[1]], vectors[key]), delta=1e-4)

def shard_docs_converge_to_dbsize(env, shards):
    """Wait until every shard's indexes hold exactly the shard's keys, i.e. no trimmed key left a
    document behind. FT.SEARCH cannot tell: queries filter out docs of slots the shard does not own."""
    def check():
        state = {}
        for i, conn in enumerate(shards):
            docs = conn.execute_command('INFO', 'MODULES')['search_total_num_docs_in_indexes']
            state[i] = (docs, conn.execute_command('DBSIZE'))
        return all(docs == keys for docs, keys in state.values()), state
    wait_for_condition(check, 'indexed docs did not converge to DBSIZE')

def trim_after_import_test(env: Env, trim_method: str, expected_events: list, tracking: bool = False):
    n_docs = 2000
    create_and_populate_index(env, 'idx', n_docs)
    shards = env.getOSSMasterNodesConnectionList()
    for conn in shards:
        conn.execute_command('DEBUG', 'ASM-TRIM-METHOD', trim_method)
    shard1, shard2 = env.getConnection(1), env.getConnection(2)
    with contextlib.ExitStack() as stack:
        if tracking:
            # Client-side caching is invalidated key by key, so while any client tracks keys, Redis
            # trims actively instead of in the background.
            tracker = stack.enter_context(
                Redis(port=shard2.connection_pool.connection_kwargs['port'], single_connection_client=True))
            tracker.execute_command('CLIENT', 'TRACKING', 'ON')

        keys_before = shard2.execute_command('DBSIZE')
        wait_for_migration_complete(env, shard1, shard2)
        # The source starts trimming only after a delay that follows the migration.
        wait_for_condition(lambda: (shard2.execute_command('DBSIZE') < keys_before, {}),
                           'the source did not trim the migrated slots')

        shard_docs_converge_to_dbsize(env, shards)
        # No doc lost and none counted twice across the shards.
        env.expect('FT.SEARCH', 'idx', '*', 'LIMIT', 0, 0).equal([n_docs])
        # Convergence alone does not show which trim path Redis took.
        log_file = os.path.join(shard2.execute_command('CONFIG', 'GET', 'dir')[1],
                                shard2.execute_command('CONFIG', 'GET', 'logfile')[1])
        with open(log_file) as f:
            log = f.read()
        for event in expected_events:
            env.assertContains(event, log)

# Background trim has a single event: there is no completion event to wait for, and no per-key
# KEY_TRIMMED notification since we do not subscribe to it.
BACKGROUND_TRIM_EVENTS = ['Got ASM background trim event']
ACTIVE_TRIM_EVENTS = ['Got ASM trim started event', 'Got ASM trim completed event']

@skip(cluster=False, min_shards=2)
def test_background_trim_removes_trimmed_docs():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    # Not forced: with no KEY_TRIMMED subscriber and no tracking client, Redis must choose it.
    trim_after_import_test(env, 'default', BACKGROUND_TRIM_EVENTS)

@skip(cluster=False, min_shards=2)
def test_active_trim_removes_trimmed_docs():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    trim_after_import_test(env, 'active', ACTIVE_TRIM_EVENTS)

@skip(cluster=False, min_shards=2)
def test_tracking_client_trim_removes_trimmed_docs():
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    trim_after_import_test(env, 'default', ACTIVE_TRIM_EVENTS, tracking=True)


@skip(cluster=False, min_shards=2)
def test_add_shard_and_migrate_keeps_gc_overrides():
    """An index reaches a new shard by slot migration as _FT._RESTOREIFNX, its GC values included."""
    env = Env(clusterNodeTimeout=cluster_node_timeout)
    initial_shards_count = env.shardsCount
    create_and_populate_index(env, 'idx', 100)
    with env.getClusterConnectionIfNeeded() as conn:
        env.assertEqual(conn.execute_command('FT.ALTER', 'idx', 'CONFIG', 'SET',
                                             'search-thread-gc-run-interval', 77,
                                             'search-thread-gc-clean-threshold', 0), 'OK')
    shard1 = env.getConnection(1)

    env.addShardToClusterIfExists()
    time.sleep(5)
    new_shard = env.getConnection(shardId=initial_shards_count + 1)
    env.assertEqual(new_shard.execute_command('FT._LIST'), [])
    wait_for_migration_complete(env, new_shard, shard1)
    env.assertEqual(new_shard.execute_command('FT._LIST'), ['idx'])

    reply = new_shard.execute_command(debug_cmd(), 'GC_TIMER_INFO', 'idx')
    timer = {reply[i]: reply[i + 1] for i in range(0, len(reply), 2)}
    env.assertEqual(timer.get('interval_ms'), 77 * 1000, message=str(timer))

    # Asked of the new shard itself: the coordinator's FT.INFO copies gc_settings from the first
    # shard that replies, so it would pass even if the migrated index had lost its overrides.
    new_shard.execute_command('DEBUG', 'MARK-INTERNAL-CLIENT')
    info = to_dict(new_shard.execute_command('_FT.INFO', 'idx'))
    gc = {name: to_dict(value) for name, value in to_dict(info['gc_settings']).items()}
    env.assertEqual(gc, {'search-thread-gc-run-interval': {'override': 77, 'effective': 77},
                         'search-thread-gc-clean-threshold': {'override': 0, 'effective': 0},
                         'search-gc-clean-ratio-ppm': {'override': None, 'effective': ANY}},
                    message=str(info))
