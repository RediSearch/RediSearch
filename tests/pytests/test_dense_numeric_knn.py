# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1), version 1; or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import random
import struct
import time

from RLTest import Env
from common import (debug_cmd, getConnectionByEnv, get_internal_id, index_info, paused_workers,
                    skip, to_dict, waitForIndex, waitForIndexFinishScan)
from vecsim_utils import get_tiered_frontend_debug_info


def test_dense_field_schema_and_reload():
    """DENSE is persisted per field and backfilled by normal indexing on add and reload."""
    # Reload a private standalone RDB.
    env = Env(env="oss", decodeResponses=True)
    conn = env.getConnection()
    flag = "search-_dense-numeric-knn"
    env.expect("CONFIG", "GET", flag).equal([flag, "no"])
    for options in (("TEXT", "DENSE"), ("TAG", "DENSE"), ("GEO", "DENSE"),
                    ("NUMERIC", "DENSE", "DENSE"), ("NUMERIC", "NOINDEX", "DENSE"),
                    ("NUMERIC", "DENSE", "NOINDEX")):
        env.expect("FT.CREATE", "bad", "SCHEMA", "price", *options).error().contains("DENSE")

    # Do not recognize a binary field name as a prefix-matched option.
    env.expect("FT.CREATE", "binary", "SCHEMA", "n", "NUMERIC", "DENSE\x00bad").error()
    env.expect("FT.CREATE", "binary", "SCHEMA", "n", "NUMERIC", "DENSE\x00bad", "TEXT").error()

    # A field type can itself be the next field's name. Cover both parser entry points.
    env.expect("FT.CREATE", "names", "PREFIX", 1, "names:", "SCHEMA",
               "a", "NUMERIC", "DENSE", "text", "TEXT", "tag", "TAG").ok()
    env.expect("FT.ALTER", "names", "SCHEMA", "ADD", "b", "NUMERIC", "DENSE",
               "vector", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4,
               "DISTANCE_METRIC", "L2").ok()
    env.expect("FT.CREATE", "legacy", "PREFIX", 1, "legacy:", "SCHEMA",
               "a", "NUMERIC", "dense", "NUMERIC", "text", "TEXT").ok()

    # A keyword-named field after INDEXMISSING must not change option parsing.
    for i, options in enumerate((("DENSE", "INDEXMISSING"), ("INDEXMISSING", "DENSE"),
                                 ("DENSE", "SORTABLE", "INDEXMISSING"))):
        name = f"order{i}"
        env.expect("FT.CREATE", name, "ON", "HASH", "PREFIX", 1, f"{name}:", "SCHEMA",
                   "a", "NUMERIC", *options, "text", "TEXT").ok()
        env.expect("FT.ALTER", name, "SCHEMA", "ADD",
                   "b", "NUMERIC", *options, "tag", "TAG").ok()
        data = env.cmd("FT.INFO", name)
        attrs = dict(zip(data[::2], data[1::2]))["attributes"]
        env.assertEqual([field[1] for field in attrs], ["a", "text", "b", "tag"])
        for field in attrs[::2]:
            env.assertContains("DENSE", field)
            env.assertContains("INDEXMISSING", field)

    # AS can be a literal field name after a field named dense.
    env.expect("FT.CREATE", "literal", "PREFIX", 1, "literal:", "SCHEMA",
               "a", "TEXT", "dense", "NUMERIC", "as", "TEXT").ok()
    env.expect("FT.CREATE", "altered", "PREFIX", 1, "altered:", "SCHEMA", "x", "TAG").ok()
    env.expect("FT.ALTER", "altered", "SCHEMA", "ADD",
               "a", "NUMERIC", "dense", "NUMERIC", "as", "TEXT").ok()
    for idx in ("literal", "altered"):
        data = env.cmd("FT.INFO", idx)
        fields = dict(zip(data[::2], data[1::2]))["attributes"]
        env.assertEqual([field[1] for field in fields[-3:]], ["a", "dense", "as"])
        env.assertFalse(any("DENSE" in field for field in fields))

    # A field named "dense" must keep parsing as a field name.
    env.expect("FT.CREATE", "items", "ON", "HASH", "PREFIX", 1, "i:", "SCHEMA",
               "x", "NUMERIC", "SORTABLE", "dense", "NUMERIC", "price", "NUMERIC", "dense", "SORTABLE").ok()
    conn.hset("i:1", mapping={"price": 4, "x": 5, "dense": 6, "added": 7})
    env.expect("FT.ALTER", "items", "SCHEMA", "ADD", "added", "NUMERIC", "DENSE").ok()

    for reload_index in (False, True):
        if reload_index:
            env.dumpAndReload()
        deadline = time.monotonic() + 10
        while True:
            info = env.cmd("FT.INFO", "items")
            attrs = dict(zip(info[::2], info[1::2]))
            if attrs["indexing"] == 0:
                break
            if time.monotonic() >= deadline:
                env.assertEqual(attrs["indexing"], 0, message="Timed out waiting for indexing")
                return
            time.sleep(.01)
        flags = {field[1]: field for field in attrs["attributes"]}
        for name in ("price", "added"):
            env.assertContains("DENSE", flags[name])
        for name in ("x", "dense"):
            env.assertFalse("DENSE" in flags[name])
        env.assertContains("SORTABLE", flags["price"])
        env.expect("FT.SEARCH", "items", "@added:[7 7]", "SORTBY", "price",
                   "NOCONTENT", "DIALECT", 2).equal([1, "i:1"])


@skip(cluster=True)
def test_dense_alter_reindexes_only_documents_with_new_values(env):
    """The first DENSE field uses selective backfill even when existing documents lack rows."""
    env.expect("FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "base", "NUMERIC").ok()
    conn = getConnectionByEnv(env)
    conn.hset("doc:1", mapping={"base": 1, "price": 11})
    conn.hset("doc:2", mapping={"base": 2})
    old, skipped = (get_internal_id(env, key) for key in ("doc:1", "doc:2"))
    before = float(index_info(env)["doc_table_size_mb"])

    env.expect("FT.ALTER", "idx", "SCHEMA", "ADD", "price", "NUMERIC", "DENSE").ok()
    waitForIndexFinishScan(env)
    env.assertGreater(get_internal_id(env, "doc:1"), old)
    env.assertEqual(get_internal_id(env, "doc:2"), skipped)
    # The query reads postings. Check the DENSE allocation separately.
    env.assertGreater(float(index_info(env)["doc_table_size_mb"]) - before, 4096 / 2**20)
    env.expect("FT.SEARCH", "idx", "@price:[11 11]", "NOCONTENT").equal([1, "doc:1"])
    conn.hset("doc:2", "price", 12)
    env.expect("FT.SEARCH", "idx", "@price:[12 12]", "NOCONTENT").equal([1, "doc:2"])


@skip(cluster=True)
def test_dense_alter_skipinitialscan_registers_column(env):
    """An added column has storage immediately, while old hashes wait for a write."""
    env.expect("FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "NUMERIC", "DENSE").ok()
    conn = getConnectionByEnv(env)
    conn.hset("doc:1", mapping={"a": 1, "b": 7})
    conn.hset("doc:2", mapping={"a": 2})
    old = get_internal_id(env, "doc:1")
    before = float(index_info(env)["doc_table_size_mb"])
    env.expect("FT.ALTER", "idx", "SKIPINITIALSCAN", "SCHEMA", "ADD", "b", "NUMERIC", "DENSE").ok()
    env.assertGreater(float(index_info(env)["doc_table_size_mb"]) - before, 4096 / 2**20)
    env.assertEqual(get_internal_id(env, "doc:1"), old)
    env.expect("FT.SEARCH", "idx", "@b:[7 7]", "NOCONTENT").equal([0])
    conn.hset("doc:1", "a", 3)
    env.expect("FT.SEARCH", "idx", "@a:[3 3] @b:[7 7]", "NOCONTENT").equal([1, "doc:1"])


def _check_dense_gc(policy):
    """A forced cycle reclaims more than one batch of empty blocks and preserves live rows."""
    from common import debug_cmd, forceInvokeGC

    env = Env(env="oss", decodeResponses=True, moduleArgs=f"GC_POLICY {policy}")
    conn = env.getConnection()
    width = 512  # DENSE_NUMERIC_BLOCK_SIZE
    with conn.pipeline(transaction=False) as pipe:
        for i in range(width + 1):
            # Keep the numeric trees below the split threshold across scan orders.
            pipe.hset(f"product:{i}", mapping={"price": 7 if i == 7 else 1, "rating": 5})
            pipe.hset(f"other:{i}", mapping={"price": i})
        pipe.execute()

    # The 64 value blocks fill the first batch. Only the owner block remains
    # for the second lock acquisition, even though most fields are missing.
    fields = ["price", "rating"] + [f"extra{i}" for i in range(62)]
    # Use an otherwise identical index to subtract GC changes to the deleted ID set.
    for name, flags in (("dense", ["DENSE"]), ("plain", [])):
        schema = [arg for field in fields for arg in (field, "NUMERIC", *flags)]
        env.expect("FT.CREATE", name, "ON", "HASH", "PREFIX", 1, "product:", "SCHEMA", *schema).ok()
        waitForIndex(env, name)
        env.assertEqual(int(index_info(env, name)["num_docs"]), width + 1)

    def extra_bytes():
        dense, plain = (index_info(env, name) for name in ("dense", "plain"))
        return {field: round((float(dense[field]) - float(plain[field])) * 1024 * 1024)
                for field in ("doc_table_size_mb", "total_index_memory_sz_mb")}

    # Two blocks per field, two blocks' worth of owner pointers and two metadata
    # words per document on 64-bit systems. Directory overhead adds to this minimum.
    storage = (2 * width * len(fields) + 2 * width + 2 * (width + 1)) * 8
    initial = extra_bytes()["doc_table_size_mb"]
    env.assertGreater(initial, storage)
    env.dumpAndReload()
    conn = env.getConnection()
    for name in ("dense", "plain"):
        waitForIndex(env, name)
        env.expect(debug_cmd(), "GC_STOP_SCHEDULE", name).ok()
    env.expect(debug_cmd(), "GC_WAIT_FOR_JOBS").equal("DONE")
    env.assertEqual(extra_bytes()["doc_table_size_mb"], initial)

    conn.delete("product:1")
    before = extra_bytes()
    for name in ("dense", "plain"):
        forceInvokeGC(env, name)
    after = extra_bytes()
    for field in before:
        env.assertEqual(before[field] - after[field], (len(fields) + 1) * width * 8, message=field)
    conn.hset("product:new", mapping={"price": 7})
    env.assertEqual(extra_bytes()["doc_table_size_mb"], initial)
    env.expect("FT.SEARCH", "dense", "@price:[7 7] @rating:[5 5]", "NOCONTENT",
               "DIALECT", 2).equal([1, "product:7"])
    env.assertEqual(int(index_info(env, "dense")["num_docs"]), width + 1)


def test_dense_gc_fork():
    _check_dense_gc("FORK")


def test_dense_gc_thread():
    _check_dense_gc("THREAD")


@skip(cluster=True)
def test_flat_dense_shared_document_rows():
    """Compare both vector fields with the postings plan after their slot orders diverge."""
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 2")
    settings = ("search-enable-unstable-features", "search-_dense-numeric-knn")
    previous = {key: env.cmd("CONFIG", "GET", key)[1] for key in settings}
    try:
        _check_shared_rows(env)
        _check_nan_distances(env)
        _check_flat_auto_ties(env)
        _check_first_flat_alter(env)
    finally:
        for key in reversed(settings):
            env.expect("CONFIG", "SET", key, previous[key]).ok()


def _check_shared_rows(env):
    conn = env.getConnection()
    ex = conn.execute_command
    flag = "search-_dense-numeric-knn"
    ex("CONFIG", "SET", "search-enable-unstable-features", "yes")
    vector = ["VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4, "DISTANCE_METRIC", "COSINE"]
    env.expect("FT.CREATE", "idx", "ON", "HASH", "PREFIX", 1, "d:", "SCHEMA",
       "v", *vector, "a", "NUMERIC", "DENSE", "w", *vector,
       "b", "NUMERIC", "SORTABLE", "DENSE", "plain", "NUMERIC").ok()
    rng = random.Random(20500)

    def vec():
        return struct.pack("<4f", *(rng.random() for _ in range(4)))

    blob = vec()

    def put(i):
        values = {"plain": i, "b": i % 17}
        if i % 3:
            values["w"] = vec()
        if i % 5:
            values["v"] = vec()
        if i % 7:
            values["a"] = i % 31
        conn.hset(f"d:{i}", mapping=values)

    def compare(field, shape, policy="", fast=True):
        query = f"({shape})=>[KNN 25 @{field} $q {policy} AS dist]"
        args = (query, "SORTBY", "dist", "RETURN", 1, "dist", "LIMIT", 0, 25,
                "PARAMS", 2, "q", blob, "DIALECT", 4, "TIMEOUT", 10000)
        ex("CONFIG", "SET", flag, "no")
        expected = ex("FT.SEARCH", "idx", *args)
        ex("CONFIG", "SET", flag, "yes")
        actual, plan = ex("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
        env.assertEqual(actual, expected)
        marker = "DENSE callback probes" if "BATCHES" in policy else "DENSE exact scans"
        env.assertEqual(marker in repr(plan), fast, message=plan)
        if not fast:
            env.assertFalse("DENSE " in repr(plan), message=plan)

    def verify():
        for field in ("v", "w"):
            for shape in ("@a:[(4 15]", "@a:[0 (19] @b:[(3 9]",
                          "@a:[0 4] | @a:[(24 +inf]", "@a:[13 16] | @b:[5 5]",
                          "@a:[0 3] @b:[0 3]"):
                compare(field, shape)
            nested = "(@a:[(4 15] | @b:[0 6]) -(@a:[10 11] @b:[2 4])"
            compare(field, nested)
            compare(field, "-@a:[0 +inf]")  # Includes documents missing a.
            compare(field, nested + " @plain:[10 20]", fast=False)
            compare(field, nested, "HYBRID_POLICY ADHOC_BF")
            compare(field, nested, "HYBRID_POLICY BATCHES BATCH_SIZE 8")
            compare(field, "@b:[100 101]", fast=False)  # Empty child reduced before KNN.
            compare(field, "@plain:[1 200]", fast=False)
            compare(field, "@a:[0 20] @plain:[1 200]", fast=False)
            compare(field, "@a:[4 15]", "HYBRID_POLICY ADHOC_BF")
            compare(field, "@a:[4 15]", "HYBRID_POLICY BATCHES BATCH_SIZE 32")
            compare(field, "@b:[1 10]", "HYBRID_POLICY BATCHES BATCH_SIZE 32")

    # Cross a document block boundary while each vector index omits different documents.
    rows = 800
    for i in range(rows):
        put(i)
    ex("CONFIG", "SET", "search-enable-unstable-features", "no")
    compare("v", "@a:[(4 15]", fast=False)
    ex("CONFIG", "SET", "search-enable-unstable-features", "yes")
    verify()
    # Both request switches must coexist with the unrelated INDEXEMPTY field option.
    env.expect("FT.CREATE", "empty", "PREFIX", 1, "empty:", "SCHEMA",
               "good", "TEXT", "INDEXEMPTY", "other", "TEXT").ok()
    conn.hset("empty:1", "good", "")
    env.expect("FT.SEARCH", "empty", '@good:""', "NOCONTENT", "DIALECT", 2).equal([1, "empty:1"])
    env.expect("FT.SEARCH", "empty", '@other:""', "NOCONTENT", "DIALECT", 2).error().contains("INDEXEMPTY")
    for i in rng.sample(range(rows), 160):
        conn.delete(f"d:{i}")
        put(rows + i)
    for i in range(1, 450, 7):
        conn.hset(f"d:{i}", "a", 14)
        conn.hdel(f"d:{i+1}", "b")
        conn.hdel(f"d:{i+2}", "w")
        conn.hset(f"d:{i+3}", "v", vec())
    verify()
    env.dumpAndReload()
    waitForIndex(env, "idx")
    verify()
    conn.hset("d:no_vector", "a", 1000)
    env.expect("FT.SEARCH", "idx", "@a:[1000 1000]", "NOCONTENT", "DIALECT", 4).equal(
        [1, "d:no_vector"]
    )


def _check_nan_distances(env):
    """A NaN distance must never occupy a result slot, regardless of insertion order."""
    conn = env.getConnection()
    ex = conn.execute_command
    good = struct.pack("<4f", 0, 0, 0, 0)
    bad = struct.pack("<4f", float("nan"), 0, 0, 0)
    for i, order in enumerate(((bad, good), (good, bad))):
        name = f"nan{i}"
        env.expect("FT.CREATE", name, "ON", "HASH", "PREFIX", 1, name + ":", "SCHEMA",
           "n", "NUMERIC", "DENSE", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32",
           "DIM", 4, "DISTANCE_METRIC", "L2").ok()
        for vector in order:
            suffix = "good" if vector == good else "bad"
            conn.hset(f"{name}:{suffix}", mapping={"n": 7, "v": vector})
        for k in (1, 2):
            args = (f"(@n:[7 7])=>[KNN {k} @v $q AS d]", "SORTBY", "d", "NOCONTENT",
                    "PARAMS", 2, "q", good, "DIALECT", 4)
            ex("CONFIG", "SET", "search-_dense-numeric-knn", "yes")
            result, plan = ex("FT.PROFILE", name, "SEARCH", "QUERY", *args)
            env.assertContains("DENSE exact scans", repr(plan))
            env.assertEqual(result, [1, f"{name}:good"])
            ex("CONFIG", "SET", "search-_dense-numeric-knn", "no")
            env.assertEqual(result, ex("FT.SEARCH", name, *args))


def _check_flat_auto_ties(env):
    """A broad filter on a large FLAT index normally starts in batches."""
    conn = env.getConnection()
    flag = "search-_dense-numeric-knn"
    env.expect("FT.CREATE", "ties", "ON", "HASH", "PREFIX", 1, "tie:", "SCHEMA",
               "n", "NUMERIC", "DENSE", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32",
               "DIM", 2, "DISTANCE_METRIC", "L2").ok()
    blob = struct.pack("<2f", 1, 0)
    with conn.pipeline(transaction=False) as pipe:
        for i in range(1, 6003):
            pipe.hset(f"tie:{i}", mapping={"n": 7, "v": blob})
        pipe.execute()
    # Deletion brings high-numbered labels to the front of the FLAT buffer.
    conn.delete("tie:1", "tie:2")
    args = ("(@n:[7 7])=>[KNN 1 @v $q AS d]", "SORTBY", "d", "NOCONTENT",
            "PARAMS", 2, "q", blob, "DIALECT", 4)
    env.expect("CONFIG", "SET", flag, "no").ok()
    expected, baseline = env.cmd("FT.PROFILE", "ties", "SEARCH", "QUERY", *args)
    env.assertContains("HYBRID_BATCHES", repr(baseline))
    env.expect("CONFIG", "SET", flag, "yes").ok()
    actual, plan = env.cmd("FT.PROFILE", "ties", "SEARCH", "QUERY", *args)
    env.assertEqual(actual, expected)
    env.assertEqual(actual, [1, "tie:3"])
    env.assertContains("DENSE exact scans", repr(plan))
    env.assertContains("HYBRID_ADHOC_BF", repr(plan))
    env.assertFalse("Batches number" in repr(plan), message=plan)
    debug = to_dict(env.cmd(debug_cmd(), "VECSIM_INFO", "ties", "v"))
    env.assertEqual(debug["LAST_SEARCH_MODE"], "HYBRID_ADHOC_BF")


def _check_first_flat_alter(env):
    # A failed ALTER must leave the existing schema usable for a later backfill.
    conn = env.getConnection()
    ex = conn.execute_command
    ex("CONFIG", "SET", "search-_dense-numeric-knn", "yes")
    env.expect("FT.CREATE", "transition", "ON", "HASH", "PREFIX", 1, "alt:", "SCHEMA",
       "n", "NUMERIC", "DENSE").ok()
    blob = struct.pack("<4f", 1, 0, 0, 0)
    conn.hset("alt:1", mapping={"n": 7, "v": blob})
    vector = ("v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4, "DISTANCE_METRIC", "L2")

    env.expect("FT.ALTER", "transition", "SCHEMA", "ADD", *vector, "n", "NUMERIC").error()
    env.expect("FT.ALTER", "transition", "SCHEMA", "ADD", *vector).ok()
    waitForIndex(env, "transition")
    for n in (7, 9):
        conn.hset("alt:1", "n", n)
        result, plan = ex("FT.PROFILE", "transition", "SEARCH", "QUERY",
                          f"(@n:[{n} {n}])=>[KNN 1 @v $q AS d]", "SORTBY", "d",
                          "NOCONTENT", "PARAMS", 2, "q", blob, "DIALECT", 4)
        env.assertEqual(result, [1, "alt:1"])
        env.assertContains("DENSE exact scans", repr(plan))


@skip(cluster=True, redis_less_than="7.4")
def test_dense_query_after_skipinitialscan(env):
    """A visible vector without a compact row can match negation. A loaded alias needs postings."""
    flag = "search-_dense-numeric-knn"
    unstable = "search-enable-unstable-features"
    previous = {name: env.cmd("CONFIG", "GET", name)[1] for name in (flag, unstable)}
    try:
        env.expect("CONFIG", "SET", unstable, "yes").ok()
        env.expect("FT.CREATE", "idx", "ON", "HASH", "SCHEMA",
                   "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 2,
                   "DISTANCE_METRIC", "L2").ok()
        conn = getConnectionByEnv(env)
        origin = struct.pack("<2f", 0, 0)
        conn.hset("old", mapping={"v": origin, "n": 7})
        env.expect("FT.ALTER", "idx", "SKIPINITIALSCAN", "SCHEMA", "ADD",
                   "n", "NUMERIC", "DENSE").ok()
        conn.hset("new", mapping={"v": struct.pack("<2f", 2, 0), "n": 7})
        for policy in ("BATCHES", "ADHOC_BF"):
            def compare(expr, *fields, scores=False):
                args = (f"({expr})=>[KNN 3 @v $q HYBRID_POLICY {policy} AS dist]",
                        "SORTBY", "dist", *(("WITHSCORES",) if scores else ()),
                        "RETURN", len(fields), *fields,
                        "PARAMS", 2, "q", origin, "DIALECT", 4)
                env.expect("CONFIG", "SET", flag, "no").ok()
                expected = env.cmd("FT.SEARCH", "idx", *args)
                env.expect("CONFIG", "SET", flag, "yes").ok()
                actual, profile = env.cmd("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
                env.assertEqual(actual, expected)
                return actual, repr(profile)

            result, plan = compare("-@n:[7 7]", "dist")
            env.assertEqual(result[1::2], ["old"], message=result)
            env.assertContains("DENSE ", plan)
            result, plan = compare("@n:[7 7]", "dist", scores=True)
            env.assertEqual(result[1], "new", message=result)
            env.assertFalse("DENSE " in plan, message=plan)
            result, plan = compare("@n:[7 7] => {$as: num}", "num", "dist")
            env.assertEqual(result[1::2], ["new"], message=result)
            fields = to_dict(result[2])
            env.assertEqual(float(fields["num"]), 7.0)
            env.assertEqual(float(fields["dist"]), 4.0)
            env.assertFalse("DENSE " in plan, message=plan)
            if policy == "ADHOC_BF":
                # A field-level expiration makes the posting child authoritative.
                env.expect("HEXPIRE", "new", 3600, "FIELDS", 1, "n").equal([1])
                result, plan = compare("@n:[7 7]", "dist")
                env.assertEqual(result[1::2], ["new"], message=result)
                env.assertFalse("DENSE " in plan, message=plan)
    finally:
        for name, value in previous.items():
            env.expect("CONFIG", "SET", name, value).ok()


@skip(cluster=True)
def test_hnsw_dense_document_predicates():
    """Check membership, distances and batch planning across stationary HNSW tiers."""
    # Foreground queries must run while worker migration is paused.
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 0 MIN_OPERATION_WORKERS 0")
    flag = "search-_dense-numeric-knn"
    unstable = "search-enable-unstable-features"
    previous = {name: env.cmd("CONFIG", "GET", name)[1] for name in (flag, unstable)}
    try:
        env.expect("CONFIG", "SET", unstable, "yes").ok()
        _check_hnsw_document_predicates(env, flag)
        _check_dense_auto_switch(env, flag)
        _check_hnsw_quantized(env, flag)
    finally:
        for name, value in previous.items():
            env.expect("CONFIG", "SET", name, value).ok()


def _vector_profile(profile):
    """Read the vector iterator counters from a standalone RESP2 profile."""
    return to_dict(to_dict(profile[1][0])["Iterators profile"])


def _check_hnsw_document_predicates(env, flag):
    conn = env.getConnection()
    env.expect("FT.CREATE", "idx", "ON", "HASH", "PREFIX", 2, "d:", "no_vector", "SCHEMA",
               "a", "NUMERIC", "DENSE", "b", "NUMERIC", "DENSE", "c", "NUMERIC", "DENSE",
               "plain", "NUMERIC", "v", "VECTOR", "HNSW", 6,
               "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2").ok()
    origin = struct.pack("<2f", 0, 0)
    nested = "(@a:[($min 108] | @b:[99 115]) -(@a:[104 108] @c:[0 3])"
    batches = "HYBRID_POLICY BATCHES BATCH_SIZE 3"
    exact = "HYBRID_POLICY ADHOC_BF"

    def compare(expr, policy, dense=True, k=4, buffered=False):
        params = ["q", origin]
        if "$min" in expr:
            params.extend(["min", 100])

        def args(size, strategy):
            return (f"({expr})=>[KNN {size} @v $q {strategy} AS dist]", "SORTBY", "dist",
                    "RETURN", 1, "dist", "LIMIT", 0, size,
                    "PARAMS", len(params), *params, "DIALECT", 4)

        # The two graph searches can stop at different nodes. Use all eligible
        # vectors in this 150-vector fixture as the per-label distance oracle.
        batch_policy = policy.startswith("HYBRID_POLICY BATCHES")
        graph_batch = dense and batch_policy and not buffered
        reference = args(150, exact) if graph_batch else args(k, policy)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = conn.execute_command("FT.SEARCH", "idx", *reference)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        result, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args(k, policy))
        if graph_batch:
            eligible = to_dict(expected[1:])
            keys = result[1::2]
            env.assertEqual(result[0], min(k, len(eligible)), message=(expr, result, expected))
            env.assertEqual(len(set(keys)), result[0], message=result)
            env.assertEqual(len(keys), result[0], message=result)
            env.assertEqual(result[2::2], [eligible.get(key) for key in keys], message=(expr, result))
            scores = [float(fields[1]) for fields in result[2::2]]
            env.assertEqual(scores, sorted(scores), message=result)
        else:
            env.assertEqual(result, expected, message=(expr, policy, result, expected))
        plan = _vector_profile(profile)
        if not dense:
            env.assertFalse("DENSE " in repr(plan), message=plan)
        elif batch_policy:
            env.assertEqual(plan["Vector search mode"], "HYBRID_BATCHES", message=plan)
            env.assertGreater(plan["DENSE callback probes"], 0, message=plan)
            env.assertEqual(plan["Largest batch size"], 3 if policy == batches else k, message=plan)
            if buffered:
                env.assertEqual(plan["Batches number"], 2 if policy == batches else 1, message=plan)
        else:
            # AUTO starts directly in exact mode on this small index.
            env.assertEqual(plan["Vector search mode"], "HYBRID_ADHOC_BF", message=plan)
            env.assertEqual(plan["DENSE exact scans"], 1, message=plan)
        return result

    def check_policies(buffered=False):
        for policy in (batches, exact, ""):
            for expr in (nested, "@a:[0 149] @b:[(0 120]", "@a:[0 10] | @b:[(60 +inf]",
                         "@a:[0 10] | @a:[(60 +inf]", "-@a:[-inf +inf]"):
                compare(expr, policy, buffered=buffered)
            compare(nested + " @plain:[101 114]", policy, dense=False)

    with paused_workers(env):
        for i in range(150):
            fields = {"v": struct.pack("<2f", i, 0), "plain": i, "c": i % 7}
            if i % 2 == 0:
                fields["a"] = i
            if i % 3 == 0:
                fields["b"] = i
            conn.hset(f"d:{i}", mapping=fields)
        conn.hset("no_vector", "a", 999)
        frontend = get_tiered_frontend_debug_info(env, "idx", "v")
        env.assertEqual(frontend["INDEX_SIZE"], 150, message=frontend)
        # The tiered iterator refills past the rejected prefix internally.
        for policy in ("HYBRID_POLICY BATCHES", batches):
            result = compare("@a:[(100 108]", policy, buffered=True)
            env.assertEqual(result[1::2], ["d:102", "d:104", "d:106", "d:108"], message=result)
        check_policies(buffered=True)

    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    frontend = get_tiered_frontend_debug_info(env, "idx", "v")
    env.assertEqual(frontend["INDEX_SIZE"], 0, message=frontend)
    check_policies()
    compare("@a:[0 149]", "HYBRID_POLICY BATCHES")
    compare("@a:[0 149]", exact, k=128)
    compare("@a:[0 149]", exact, dense=False, k=129)
    env.assertEqual(compare("@a:[999 999]", exact), [0])
    for expr in (" ".join(f"@a:[{i} +inf]" for i in range(64)),
                 " | ".join(f"@a:[{i} {i}]" for i in range(64))):
        compare(expr, batches)
        compare(expr, exact)

    with paused_workers(env):
        conn.hset("d:102", "a", 0)
        conn.hdel("d:104", "a")
        conn.delete("d:106")
        conn.hset("d:108", "v", struct.pack("<2f", 0.5, 0))
        conn.hset("d:101", mapping={"a": 103, "v": struct.pack("<2f", 0.25, 0)})
        check_policies()
        result = compare("@a:[(100 108]", exact)
        env.assertEqual(result[1::2], ["d:101", "d:108"], message=result)
        env.assertEqual([float(fields[1]) for fields in result[2::2]], [0.0625, 0.25])

    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    check_policies()
    result = compare("@a:[(100 108]", exact)
    env.assertEqual(result[1::2], ["d:101", "d:108"], message=result)
    env.assertEqual([float(fields[1]) for fields in result[2::2]], [0.0625, 0.25])


def _check_dense_auto_switch(env, flag):
    """Only raw candidate batches can use a zero hit rate to trigger an exact rescan."""
    env.expect("FT.CREATE", "switch", "ON", "HASH", "PREFIX", 1, "sw:", "SCHEMA",
               "n", "NUMERIC", "DENSE", "v", "VECTOR", "HNSW", 10, "TYPE", "FLOAT32",
               "DIM", 2, "DISTANCE_METRIC", "L2", "M", 4, "EF_CONSTRUCTION", 16,
               "f", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2").ok()
    conn = env.getConnection()
    with conn.pipeline(transaction=False) as pipe:
        for i in range(6000):
            blob = struct.pack("<2f", i, 0)
            pipe.hset(f"sw:{i}", mapping={"v": blob, "f": blob})
        for i in range(1500):
            pipe.hset(f"sw:missing:{i}", "n", 9)
        pipe.execute()
    env.expect(debug_cmd(), "WORKERS", "DRAIN").ok()
    # The initial estimate is 25%, but every matching hash lacks a vector.
    # Postings and standalone FLAT see a raw batch with no hits and switch. Filtered
    # HNSW has already explored the reachable graph when it returns zero hits.
    switched = "HYBRID_BATCHES_TO_ADHOC_BF"
    for field, params, mode, size in (("v", "", "HYBRID_BATCHES", 4),
                                      ("f", "BATCH_SIZE 100", switched, 100)):
        args = (f"(@n:[9 9])=>[KNN 4 @{field} $q {params} AS d]", "SORTBY", "d", "NOCONTENT",
                "PARAMS", 2, "q", struct.pack("<2f", 0, 0), "DIALECT", 4, "TIMEOUT", 0)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected, baseline = env.cmd("FT.PROFILE", "switch", "SEARCH", "QUERY", *args)
        env.assertEqual(expected, [0])
        env.assertEqual(_vector_profile(baseline)["Vector search mode"], switched, message=baseline)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        actual, profile = env.cmd("FT.PROFILE", "switch", "SEARCH", "QUERY", *args)
        env.assertEqual(actual, expected)
        plan = _vector_profile(profile)
        env.assertEqual(plan["Vector search mode"], mode, message=plan)
        env.assertEqual(plan["Largest batch size"], size, message=plan)
        env.assertEqual(plan["Batches number"], 1, message=plan)
        env.assertGreater(plan["DENSE callback probes"], 0, message=plan)
        env.assertEqual(plan.get("DENSE exact scans", 0), int(mode == switched), message=plan)
        debug = to_dict(env.cmd(debug_cmd(), "VECSIM_INFO", "switch", field))
        env.assertEqual(debug["LAST_SEARCH_MODE"], mode, message=debug)


def _check_hnsw_quantized(env, flag):
    """SQ8 supports label filtering in batches and falls back to postings for exact scans."""
    env.expect("FT.CREATE", "sq", "ON", "HASH", "PREFIX", 1, "sq:", "SCHEMA",
               "n", "NUMERIC", "DENSE", "v", "VECTOR", "HNSW", 10,
               "TYPE", "FLOAT32", "DIM", 16, "DISTANCE_METRIC", "L2",
               "COMPRESSION", "SQ8", "TRAINING_THRESHOLD", 0).ok()
    conn = env.getConnection()
    for i in range(8):
        conn.hset(f"sq:{i}", mapping={"n": i, "v": struct.pack("<16f", *([i] * 16))})
    env.expect(debug_cmd(), "WORKERS", "DRAIN").ok()
    for policy in ("ADHOC_BF", "BATCHES"):
        args = (f"(@n:[2 6])=>[KNN 2 @v $q HYBRID_POLICY {policy} AS d]",
                "SORTBY", "d", "RETURN", 1, "d", "PARAMS", 2, "q", bytes(64), "DIALECT", 4)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = env.cmd("FT.SEARCH", "sq", *args)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        actual, plan = env.cmd("FT.PROFILE", "sq", "SEARCH", "QUERY", *args)
        env.assertEqual(actual, expected)
        env.assertFalse("DENSE exact scans" in repr(plan), message=plan)
        env.assertEqual("DENSE callback probes" in repr(plan), policy == "BATCHES", message=plan)
