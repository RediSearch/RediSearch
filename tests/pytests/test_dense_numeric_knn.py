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
from common import paused_workers, skip, waitForIndex
from vecsim_utils import get_tiered_frontend_debug_info


def test_dense_numeric_knn():
    """Dense numeric checks preserve ranked replies, including after a cursor yields."""
    # FLOAT64 keeps the document-column path exercised alongside the FLOAT32 slot tests.
    # A single shard keeps DocIDs and the expected chunk boundaries deterministic.
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 0 MIN_OPERATION_WORKERS 0")
    conn = env.getConnection()
    flag = "search-_dense-numeric-knn"
    size = "search-_dense-numeric-chunk-size"
    env.expect("CONFIG", "SET", size, 129).error()
    env.expect("CONFIG", "GET", size).equal([size, "512"])
    threshold = "search-thread-gc-clean-threshold"
    previous_threshold = conn.execute_command("CONFIG", "GET", threshold)[1]
    env.expect("CONFIG", "SET", threshold, 1_000_000).ok()
    env.expect("CONFIG", "GET", flag).equal([flag, "no"])
    env.expect("CONFIG", "SET", "search-enable-unstable-features", "yes").ok()
    env.expect(
        "FT.CREATE", "idx", "ON", "HASH", "PREFIX", 1, "d:", "SCHEMA", "a", "NUMERIC", "DENSE",
        "b", "NUMERIC", "SORTABLE", "DENSE", "plain", "NUMERIC", "v", "VECTOR", "HNSW", 10, "TYPE", "FLOAT64", "DIM", 4,
        "DISTANCE_METRIC", "COSINE", "M", 8, "EF_CONSTRUCTION", 32,
    ).ok()
    rng = random.Random(20500)
    with conn.pipeline(transaction=False) as pipeline:
        for i in range(60_000):
            pipeline.hset(f"d:{i}", mapping={
                "a": i, "b": 59_999 - i, "plain": i,
                "v": struct.pack("<4d", *(rng.random() for _ in range(4))),
            })
            if i % 512 == 511:
                pipeline.execute()
        pipeline.execute()

    # Wait for vector ingestion before comparing ranked results on the same graph.
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    blob = struct.pack("<4d", .2, .3, .5, .7)

    def summary(field="a"):
        reply = conn.execute_command("_FT.DEBUG", "NUMIDX_SUMMARY", "idx", field)
        return dict(zip(reply[::2], reply[1::2]))

    # No queries have run, and the KNN optimization is still disabled.
    before_search = summary()
    env.assertEqual(before_search["denseChunks"], 60_000 // 512 + 1)
    env.assertEqual(summary("b")["denseChunks"], before_search["denseChunks"])
    env.assertFalse("denseBytes" in summary("plain"))
    env.expect("CONFIG", "SET", flag, "yes").ok()
    for shape in ("@plain:[0 50000]", "@a:[0 50000] @plain:[0 50000]"):
        _, plan = conn.execute_command(
            "FT.PROFILE", "idx", "SEARCH", "QUERY",
            f"({shape})=>[KNN 25 @v $blob HYBRID_POLICY ADHOC_BF]", "NOCONTENT",
            "PARAMS", 2, "blob", blob, "DIALECT", 4, "TIMEOUT", 10000,
        )
        env.assertFalse("DENSE-NUMERIC-FILTER" in repr(plan), message=plan)
    env.assertFalse("denseBytes" in summary("plain"))

    cases = (
        "@a:[(200 20000]",
        "@a:[(43000 59900]",
        "@a:[(200 20000] @b:[(42000 59900]",
        "@a:[(200 10000] | @a:[(40000 59000]",
    )
    for search_mode in ("HYBRID_POLICY ADHOC_BF", "HYBRID_POLICY BATCHES BATCH_SIZE 64", "EF_RUNTIME 128"):
        for shape in cases:
            query = f"({shape})=>[KNN 25 @v $blob {search_mode} AS dist]"
            args = (query, "SORTBY", "dist", "ASC", "RETURN", 1, "dist", "LIMIT", 0, 25,
                    "PARAMS", 2, "blob", blob, "DIALECT", 4, "TIMEOUT", 10000)
            env.expect("CONFIG", "SET", flag, "no").ok()
            expected = conn.execute_command("FT.SEARCH", "idx", *args)
            env.expect("CONFIG", "SET", flag, "yes").ok()
            actual, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
            env.assertEqual(actual, expected)
            env.assertContains("DENSE-NUMERIC-FILTER", repr(profile))
            if "BATCHES" in search_mode:
                env.assertContains("Dense numeric probes", repr(profile))
            elif "ADHOC_BF" in search_mode:
                env.assertFalse("Dense numeric probes" in repr(profile), message=profile)
            env.assertFalse("VecSim numeric probes" in repr(profile), message=profile)

    env.assertEqual(summary(), before_search)
    env.expect("CONFIG", "SET", "search-enable-unstable-features", "no").ok()
    actual, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
    env.assertEqual(actual, expected)
    env.assertFalse("DENSE-NUMERIC-FILTER" in repr(profile))
    env.expect("CONFIG", "GET", flag).equal([flag, "yes"])
    env.expect("CONFIG", "SET", "search-enable-unstable-features", "yes").ok()

    first_pages = []
    cursor_query = query.replace("EF_RUNTIME 128", "HYBRID_POLICY ADHOC_BF")
    for enabled in ("no", "yes"):
        env.expect("CONFIG", "SET", flag, enabled).ok()
        first_pages.append(conn.execute_command(
            "FT.AGGREGATE", "idx", cursor_query, "LOAD", 1, "@__key", "LIMIT", 0, 25,
            "WITHCURSOR", "COUNT", 1, "PARAMS", 2, "blob", blob, "DIALECT", 4,
        ))

    # Split a numeric leaf between cursor pages without adding any vectors.
    before = summary()["revisionId"]
    with conn.pipeline(transaction=False) as pipeline:
        for i in range(10_000):
            pipeline.hset(f"d:new:{i}", "a", 21_000 + i / 10_000)
        pipeline.execute()
    env.assertNotEqual(summary()["revisionId"], before)
    env.assertEqual(summary()["denseChunks"], 70_000 // 512 + 1)

    # Replacing an indexed value assigns a fresh doc ID and leaves a hole.
    conn.hset("d:500", "a", 20_500)
    conn.delete("d:111")
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    cursor_replies = []
    for page, cursor in first_pages:
        env.assertNotEqual(cursor, 0)
        rows = page[1:]
        while cursor:
            page, cursor = conn.execute_command("FT.CURSOR", "READ", "idx", cursor, "COUNT", 3)
            rows.extend(page[1:])
        env.assertEqual(len(rows), 25)
        cursor_replies.append(rows)
    env.assertEqual(*cursor_replies)

    actual, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
    env.assertContains("DENSE-NUMERIC-FILTER", repr(profile))
    env.expect("CONFIG", "SET", flag, "no").ok()
    env.assertEqual(actual, conn.execute_command("FT.SEARCH", "idx", *args))

    # The old slot must disappear even while the query flag is off.
    first = summary()
    width = first["denseChunkSize"]
    env.assertEqual(width, 512)
    # Changing the default leaves existing columns intact.
    env.expect("CONFIG", "SET", size, 256).ok()
    conn.delete(*(f"d:{i - 1}" for i in range(width * 4, width * 5)))
    conn.hset("d:4800", "a", 59001)
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.expect("CONFIG", "SET", flag, "yes").ok()
    actual, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
    env.assertContains("DENSE-NUMERIC-FILTER", repr(profile))
    env.assertEqual(first["denseChunks"], summary()["denseChunks"])
    _, parked = conn.execute_command(
        "FT.AGGREGATE", "idx", cursor_query, "LOAD", 1, "@__key", "LIMIT", 0, 25,
        "WITHCURSOR", "COUNT", 1, "PARAMS", 2, "blob", blob, "DIALECT", 4,
    )
    env.assertNotEqual(parked, 0)
    env.expect("_FT.DEBUG", "GC_FORCEINVOKE", "idx", 30000).equal("DONE")
    after = summary()
    env.expect("FT.CURSOR", "DEL", "idx", parked).ok()
    env.assertEqual(after["denseChunkSize"], width)
    env.assertEqual(after["denseChunks"], first["denseChunks"] - 1)
    env.assertEqual(first["denseBytes"] - after["denseBytes"], width * 8)
    env.assertEqual(actual, conn.execute_command("FT.SEARCH", "idx", *args))
    env.expect("CONFIG", "SET", flag, "no").ok()
    env.assertEqual(actual, conn.execute_command("FT.SEARCH", "idx", *args))
    env.expect("CONFIG", "SET", size, 512).ok()
    env.expect("CONFIG", "SET", threshold, previous_threshold).ok()
    env.expect("CONFIG", "SET", "search-enable-unstable-features", "no").ok()


def test_dense_field_schema_and_reload():
    """DENSE is persisted per field and backfilled by normal indexing on add and reload."""
    # Inspect shard-local summaries and reload a private standalone RDB.
    env = Env(env="oss", decodeResponses=True)
    conn = env.getConnection()
    size = "search-_dense-numeric-chunk-size"
    env.expect("CONFIG", "SET", size, 256).ok()
    for options in (("TEXT", "DENSE"), ("TAG", "DENSE"), ("GEO", "DENSE"),
                    ("NUMERIC", "DENSE", "DENSE"), ("NUMERIC", "NOINDEX", "DENSE"),
                    ("NUMERIC", "DENSE", "NOINDEX")):
        env.expect("FT.CREATE", "bad", "SCHEMA", "price", *options).error().contains("DENSE")

    # Do not recognize a binary field name as a prefix-matched option.
    env.expect("FT.CREATE", "binary", "SCHEMA", "n", "NUMERIC", "DENSE\x00bad").error()
    env.expect("FT.CREATE", "binary", "SCHEMA", "n", "NUMERIC", "DENSE\x00bad", "TEXT").error()

    # Two otherwise identical indexes on the same hash differ by their dense allocation.
    for idx, opts in (("regular", []), ("indexed", ["DENSE"])):
        env.expect("FT.CREATE", idx, "PREFIX", 1, "mem:", "SCHEMA", "n", "NUMERIC", *opts).ok()
    conn.hset("mem:1", "n", 7)

    def memory(idx):
        data = env.cmd("FT.INFO", idx)
        return round(float(dict(zip(data[::2], data[1::2]))["total_index_memory_sz_mb"]) * 2**20)

    stats = env.cmd("_FT.DEBUG", "NUMIDX_SUMMARY", "indexed", "n")
    allocated = dict(zip(stats[::2], stats[1::2]))["denseBytes"]
    env.assertEqual(memory("indexed") - memory("regular"), allocated)

    # Replication replays ALTER through _ALTERIFNX. Only the alias is unique.
    env.expect("FT.CREATE", "replay", "PREFIX", 1, "alias:", "SCHEMA", "n", "NUMERIC").ok()
    for _ in range(2):
        env.expect("FT._ALTERIFNX", "replay", "SCHEMA", "ADD", "n", "AS", "filter_n",
                   "NUMERIC", "DENSE").ok()
    conn.hset("alias:1", "n", 7)
    env.expect("FT.SEARCH", "replay", "@filter_n:[7 7]", "NOCONTENT", "DIALECT", 2).equal(
        [1, "alias:1"])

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

    def summary(name):
        reply = env.cmd("_FT.DEBUG", "NUMIDX_SUMMARY", "items", name)
        return dict(zip(reply[::2], reply[1::2]))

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
            env.assertEqual(summary(name)["denseChunkSize"], 256)
            env.assertEqual(summary(name)["denseChunks"], 1)
        for name in ("x", "dense"):
            env.assertFalse("DENSE" in flags[name])
            env.assertFalse("denseBytes" in summary(name))
        env.assertContains("SORTABLE", flags["price"])
        env.expect("FT.SEARCH", "items", "@added:[7 7]", "SORTBY", "price",
                   "NOCONTENT", "DIALECT", 2).equal([1, "i:1"])
    env.expect("CONFIG", "SET", size, 512).ok()


def test_dense_field_budget_fallback():
    """Missing one write disables the column until reindexing, even once memory is free."""
    # A process-wide budget requires a private standalone instance.
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 0 MIN_OPERATION_WORKERS 0")
    flags = ("search-enable-unstable-features", "search-_dense-numeric-knn", "search-_dense-numeric-chunk-size")
    previous = {flag: env.cmd("CONFIG", "GET", flag)[1] for flag in flags}
    try:
        for flag, value in zip(flags, ("yes", "yes", 4096)):
            env.expect("CONFIG", "SET", flag, value).ok()
        _check_dense_budget(env)
    finally:
        for flag in reversed(flags):
            env.expect("CONFIG", "SET", flag, previous[flag]).ok()


def _check_dense_budget(env):
    conn = env.getConnection()
    # 1024 fields each require a 32 KiB chunk, plus their directories. This fills
    # the shared 32 MiB budget with one document, without millions of inserts.
    fields = [f"f{i}" for i in range(1024)]
    schema = [token for field in fields for token in (field, "NUMERIC", "DENSE")]
    env.expect("FT.CREATE", "full", "PREFIX", 1, "full:", "SCHEMA", *schema).ok()
    conn.hset("full:1", mapping=dict.fromkeys(fields, 1))
    env.expect("FT.CREATE", "items", "PREFIX", 1, "i:", "SKIPINITIALSCAN", "SCHEMA",
               "price", "NUMERIC", "DENSE", "later", "NUMERIC", "DENSE",
               "cost", "NUMERIC", "SORTABLE", "DENSE",
               "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2").ok()

    def summary(name):
        reply = env.cmd("_FT.DEBUG", "NUMIDX_SUMMARY", "items", name)
        return dict(zip(reply[::2], reply[1::2]))

    origin = struct.pack("<2f", 0, 0)
    conn.hset("i:1", mapping={"price": 1, "cost": 1, "v": origin})
    env.assertFalse("denseBytes" in summary("cost"))
    env.assertFalse("denseBytes" in summary("price"))
    # DRAIN waits for search workers, but a dropped spec normally uses the clean pool.
    free = "search-_free-resource-on-thread"
    previous = env.cmd("CONFIG", "GET", free)[1]
    env.expect("CONFIG", "SET", free, "no").ok()
    try:
        env.expect("FT.DROPINDEX", "full").ok()
    finally:
        env.expect("CONFIG", "SET", free, previous).ok()
    conn.hset("i:2", mapping={"price": 2, "cost": 2, "later": 2, "v": struct.pack("<2f", 1, 0)})
    env.assertFalse("denseBytes" in summary("later"))
    env.assertFalse("denseBytes" in summary("price"))
    env.expect("FT.SEARCH", "items", "@price:[1 2]", "NOCONTENT", "DIALECT", 2).equal([2, "i:1", "i:2"])

    # Both columns missed the first write. Only cost can use the sorting vector.
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    for field in ("price", "cost"):
        query = f"(@{field}:[1 2])=>[KNN 2 @v $q HYBRID_POLICY BATCHES AS dist]"
        result, profile = conn.execute_command("FT.PROFILE", "items", "SEARCH", "QUERY", query,
                                               "SORTBY", "dist", "NOCONTENT", "PARAMS", 2,
                                               "q", origin, "DIALECT", 4)
        env.assertEqual(result, [2, "i:1", "i:2"])
        env.assertFalse("Dense numeric probes" in repr(profile), message=profile)
        env.assertFalse("VecSim numeric probes" in repr(profile), message=profile)
        env.assertEqual("Sortable numeric probes" in repr(profile), field == "cost", message=profile)
        env.assertFalse("denseBytes" in summary(field))


def test_flat_dense_independent_slots():
    """Compare both vector fields with the postings plan after their slot orders diverge."""
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 2")
    settings = ("search-enable-unstable-features", "search-_dense-numeric-chunk-size",
                "search-_dense-numeric-knn")
    previous = {key: env.cmd("CONFIG", "GET", key)[1] for key in settings}
    try:
        _check_independent_slots(env)
        _check_nan_distances(env)
        _check_first_flat_alter(env)
    finally:
        for key in reversed(settings):
            env.expect("CONFIG", "SET", key, previous[key]).ok()


def _check_independent_slots(env):
    conn = env.getConnection()
    ex = conn.execute_command
    flag = "search-_dense-numeric-knn"
    ex("CONFIG", "SET", "search-enable-unstable-features", "yes")
    ex("CONFIG", "SET", "search-_dense-numeric-chunk-size", 64)
    vector = ["VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4, "DISTANCE_METRIC", "COSINE"]
    ex("FT.CREATE", "idx", "ON", "HASH", "PREFIX", 1, "d:", "SCHEMA",
       "v", *vector, "a", "NUMERIC", "DENSE", "w", *vector,
       "b", "NUMERIC", "SORTABLE", "DENSE", "plain", "NUMERIC")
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
        env.assertEqual("FLAT-DENSE-NUMERIC" in repr(plan), fast, message=plan)
        env.assertFalse("Sortable numeric probes" in repr(plan), message=plan)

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
            compare(field, nested, "HYBRID_POLICY ADHOC_BF", False)
            compare(field, nested, "HYBRID_POLICY BATCHES BATCH_SIZE 8", False)
            compare(field, "@b:[100 101]", fast=False)  # Empty child reduced before KNN.
            compare(field, "@plain:[1 200]", fast=False)
            compare(field, "@a:[0 20] @plain:[1 200]", fast=False)
            compare(field, "@a:[4 15]", "HYBRID_POLICY ADHOC_BF", False)
            compare(field, "@a:[4 15]", "HYBRID_POLICY BATCHES BATCH_SIZE 32", False)
            compare(field, "@b:[1 10]", "HYBRID_POLICY BATCHES BATCH_SIZE 32", False)

    for i in range(512):
        put(i)
    verify()
    for i in rng.sample(range(512), 160):
        conn.delete(f"d:{i}")
        put(512 + i)
    for i in range(1, 450, 7):
        conn.hset(f"d:{i}", "a", 14)
        conn.hdel(f"d:{i+1}", "b")
        conn.hdel(f"d:{i+2}", "w")
        conn.hset(f"d:{i+3}", "v", vec())
    verify()
    env.dumpAndReload()
    verify()
    env.assertFalse("denseBytes" in ex("_FT.DEBUG", "NUMIDX_SUMMARY", "idx", "a"))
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
        ex("FT.CREATE", name, "ON", "HASH", "PREFIX", 1, name + ":", "SCHEMA",
           "n", "NUMERIC", "DENSE", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32",
           "DIM", 4, "DISTANCE_METRIC", "L2")
        for vector in order:
            suffix = "good" if vector == good else "bad"
            conn.hset(f"{name}:{suffix}", mapping={"n": 7, "v": vector})
        for k in (1, 2):
            args = (f"(@n:[7 7])=>[KNN {k} @v $q AS d]", "SORTBY", "d", "NOCONTENT",
                    "PARAMS", 2, "q", good, "DIALECT", 4)
            ex("CONFIG", "SET", "search-_dense-numeric-knn", "yes")
            result, plan = ex("FT.PROFILE", name, "SEARCH", "QUERY", *args)
            env.assertContains("FLAT-DENSE-NUMERIC", repr(plan))
            env.assertEqual(result, [1, f"{name}:good"])
            ex("CONFIG", "SET", "search-_dense-numeric-knn", "no")
            env.assertEqual(result, ex("FT.SEARCH", name, *args))


def _check_first_flat_alter(env):
    # Adding the first FLAT field retires document-ordered storage only on commit.
    conn = env.getConnection()
    ex = conn.execute_command
    ex("CONFIG", "SET", "search-_dense-numeric-knn", "yes")
    ex("FT.CREATE", "transition", "ON", "HASH", "PREFIX", 1, "alt:", "SCHEMA",
       "n", "NUMERIC", "DENSE")
    blob = struct.pack("<4f", 1, 0, 0, 0)
    conn.hset("alt:1", mapping={"n": 7, "v": blob})
    vector = ("v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4, "DISTANCE_METRIC", "L2")

    def values(*args):
        data = ex(*args)
        return dict(zip(data[::2], data[1::2]))

    def column():
        return values("_FT.DEBUG", "NUMIDX_SUMMARY", "transition", "n").get("denseBytes", 0)

    initial = column()
    env.assertGreater(initial, 0)
    env.expect("FT.ALTER", "transition", "SCHEMA", "ADD", *vector, "n", "NUMERIC").error()
    env.assertEqual(column(), initial)
    ex("FT.ALTER", "transition", "SCHEMA", "ADD", *vector)
    deadline = time.monotonic() + 10
    while values("FT.INFO", "transition")["indexing"]:
        if time.monotonic() > deadline:
            raise AssertionError("FLAT backfill did not finish")
        time.sleep(0.01)
    for n in (7, 9):
        conn.hset("alt:1", "n", n)
        env.assertEqual(column(), 0)
        result, plan = ex("FT.PROFILE", "transition", "SEARCH", "QUERY",
                          f"(@n:[{n} {n}])=>[KNN 1 @v $q AS d]", "SORTBY", "d",
                          "NOCONTENT", "PARAMS", 2, "q", blob, "DIALECT", 4)
        env.assertEqual(result, [1, "alt:1"])
        env.assertContains("FLAT-DENSE-NUMERIC", repr(plan))
        mode = values("_FT.DEBUG", "VECSIM_INFO", "transition", "v")["LAST_SEARCH_MODE"]
        env.assertEqual(mode, "FLAT-DENSE-NUMERIC")


@skip(cluster=True)
def test_hnsw_dense_batch_membership():
    """A batch probes only its candidate IDs, including for small and sparse fields."""
    # Keep foreground searches synchronous so they can run with the write buffer paused.
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 0 MIN_OPERATION_WORKERS 0")
    flag = "search-_dense-numeric-knn"
    unstable = "search-enable-unstable-features"
    previous = {name: env.cmd("CONFIG", "GET", name)[1] for name in (flag, unstable)}
    try:
        env.expect("CONFIG", "SET", unstable, "yes").ok()
        _check_hnsw_dense_batch_membership(env, flag)
    finally:
        for name, value in previous.items():
            env.expect("CONFIG", "SET", name, value).ok()


def _check_hnsw_dense_batch_membership(env, flag):
    conn = env.getConnection()
    env.expect("FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "NUMERIC", "DENSE",
               "b", "NUMERIC", "DENSE", "plain", "NUMERIC", "v", "VECTOR", "HNSW", 6,
               "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2").ok()
    blob = struct.pack("<2f", 0, 0)

    nested = "(@a:[(100 108] | @b:[99 115]) -(@a:[104 108] @b:[96 +inf])"

    def check(expr, *, dense=True, policy="HYBRID_POLICY BATCHES BATCH_SIZE 129"):
        args = (f"({expr})=>[KNN 4 @v $q EF_RUNTIME 200 {policy} AS dist]",
                "SORTBY", "dist", "RETURN", 1, "dist", "PARAMS", 2, "q", blob, "DIALECT", 4)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = conn.execute_command("FT.SEARCH", "idx", *args)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        result, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
        env.assertEqual(result, expected)
        env.assertEqual("VecSim numeric probes" in repr(profile), dense, message=profile)
        env.assertEqual("VecSim fused candidates" in repr(profile), dense, message=profile)
        env.assertEqual("VecSim AST fields" in repr(profile),
                        dense and (expr.count("@") > 2 or expr.startswith("-")), message=profile)
        env.assertFalse("Dense numeric probes" in repr(profile), message=profile)
        return result

    def scan(expr, *, dense=True):
        args = (f"({expr})=>[KNN 4 @v $q HYBRID_POLICY ADHOC_BF AS dist]",
                "SORTBY", "dist", "RETURN", 1, "dist", "PARAMS", 2, "q", blob, "DIALECT", 4)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = conn.execute_command("FT.SEARCH", "idx", *args)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        result, profile = conn.execute_command("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
        env.assertEqual(result, expected)
        env.assertEqual("VecSim numeric scans" in repr(profile), dense, message=profile)
        env.assertFalse("VecSim fused candidates" in repr(profile), message=profile)
        return result

    with paused_workers(env):
        for i in range(150):
            fields = {"v": struct.pack("<2f", i, 0), "plain": i}
            if i % 2 == 0:
                fields["a"] = i
            if i % 3 == 0:
                fields["b"] = i
            conn.hset(f"d:{i}", mapping=fields)
        conn.hset("no_vector", "a", 999)
        frontend = get_tiered_frontend_debug_info(env, "idx", "v")
        env.assertEqual(frontend["INDEX_SIZE"], 150, message=frontend)
        buffered_nested = check(nested)
        env.assertEqual(scan(nested), buffered_nested)
        buffered = check("@a:[(100 108]")
        env.assertEqual(scan("@a:[(100 108]"), buffered)

    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    frontend = get_tiered_frontend_debug_info(env, "idx", "v")
    env.assertEqual(frontend["INDEX_SIZE"], 0, message=frontend)
    for name in ("a", "b"):
        stats = env.cmd("_FT.DEBUG", "NUMIDX_SUMMARY", "idx", name)
        env.assertFalse("denseBytes" in stats, message=stats)
    env.assertEqual(check("@a:[(100 108]"), buffered)
    env.assertEqual(check(nested, policy="HYBRID_POLICY BATCHES BATCH_SIZE 3"), buffered_nested)
    env.assertEqual(scan(nested), buffered_nested)
    # Negation includes missing values. A whole mixed subtree must fall back.
    env.assertEqual(check("-@a:[-inf +inf]")[1::2], ["d:1", "d:3", "d:5", "d:7"])
    check(nested + " @plain:[101 114]", dense=False)
    scan(nested + " @plain:[101 114]", dense=False)
    for expr in (" ".join(f"@a:[{i} +inf]" for i in range(64)),
                 " | ".join(f"@a:[{i} {i}]" for i in range(64)),
                 "-(@a:[(9 90] | (@a:[100 +inf] @b:[2 5]))",
                 "(@a:[0 10] @b:[2 6]) | (@a:[80 99] @b:[95 +inf])"):
        env.assertEqual(check(expr), scan(expr))
    # Several fully rejected batches must still advance the underlying iterator.
    env.assertEqual(check("@a:[(100 108]", policy="HYBRID_POLICY BATCHES BATCH_SIZE 8"), buffered)
    env.assertEqual(scan("@a:[(100 108]"), buffered)
    scan("@a:[0 149] @b:[(0 120]")
    scan("@a:[0 10] | @b:[(60 +inf]")
    scan("@a:[0 10] | @plain:[11 20]", dense=False)
    env.assertEqual(scan("@a:[999 999]"), [0])
    env.assertEqual(buffered[1::2], ["d:102", "d:104", "d:106", "d:108"])
    check("@a:[0 149] @b:[(0 120]", policy="HYBRID_POLICY BATCHES BATCH_SIZE 3")
    check("@a:[0 10] | @a:[(60 +inf]")
    check("@a:[0 10] | @b:[(60 +inf]")
    check("@a:[0 10] | @plain:[11 20]", dense=False)
    env.assertEqual(check("@a:[999 999]"), [0])
    conn.hset("d:102", "a", 0)
    conn.hdel("d:104", "a")
    conn.delete("d:106")
    conn.hset("d:1", "a", 107)
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@a:[(100 108]")[1::2], ["d:1", "d:108"])
    # The tiered vector-only update can move the label back to the buffer.
    with paused_workers(env):
        conn.hset("d:108", "v", struct.pack("<2f", 0.5, 0))
        conn.hset("d:1", "a", 10)
        conn.hset("d:101", mapping={"a": 103, "v": struct.pack("<2f", 0.25, 0)})
        env.assertEqual(check(nested), scan(nested))
        env.assertEqual(check("@a:[(100 108]")[1::2], ["d:101", "d:108"])
        env.assertEqual(scan("@a:[(100 108]")[1::2], ["d:101", "d:108"])
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@a:[(100 108]")[1::2], ["d:101", "d:108"])
    env.assertEqual(scan("@a:[(100 108]")[1::2], ["d:101", "d:108"])

    env.assertEqual(check(nested), scan(nested))
    # Parameter resolution and a third independent column, with repeated values.
    # Start with full coverage on a fresh index.
    env.expect("FT.CREATE", "params", "ON", "HASH", "PREFIX", 1, "p:", "SCHEMA",
               "a", "NUMERIC", "DENSE", "b", "NUMERIC", "DENSE", "c", "NUMERIC", "DENSE",
               "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2,
               "DISTANCE_METRIC", "L2").ok()
    for i in range(30):
        conn.hset(f"p:{i}", mapping={"a": i, "b": i % 4, "c": i % 7, "v": struct.pack("<2f", i, 0)})
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    for policy in ("", "HYBRID_POLICY BATCHES", "HYBRID_POLICY ADHOC_BF"):
        expr = "(@a:[($min +inf] | @b:[1 2]) -@c:[2 4] @a:[0 ($max]"
        args = (f"({expr})=>[KNN 5 @v $q {policy} AS dist]", "SORTBY", "dist", "RETURN", 1, "dist",
                "PARAMS", 6, "q", blob, "min", 5, "max", 24, "DIALECT", 4)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = conn.execute_command("FT.SEARCH", "params", *args)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        result, profile = conn.execute_command("FT.PROFILE", "params", "SEARCH", "QUERY", *args)
        env.assertEqual(result, expected)
        env.assertTrue("'VecSim AST fields', 3" in repr(profile), message=profile)

    # Equal scores straddle K across buffer and graph. The first four inserted
    # labels must remain the selected set even though the scan visits the buffer first.
    for i in range(4):
        conn.hset(f"tie:{i}", mapping={"v": blob, "a": 1000})
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    with paused_workers(env):
        for i in range(4, 8):
            conn.hset(f"tie:{i}", mapping={"v": blob, "a": 1000})
        env.assertEqual(sorted(scan("@a:[1000 1000]")[1::2]), [f"tie:{i}" for i in range(4)])
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    scan("@a:[1000 1000]")


@skip(cluster=True)
def test_hnsw_sortable_batch_membership():
    """Reuse existing HASH sortables for a whole scalar predicate only."""
    env = Env(env="oss", decodeResponses=True, moduleArgs="WORKERS 0 MIN_OPERATION_WORKERS 0")
    flags = ("search-_dense-numeric-knn", "search-enable-unstable-features", "search-_numeric-compress")
    previous = {flag: env.cmd("CONFIG", "GET", flag)[1] for flag in flags}
    try:
        env.expect("CONFIG", "SET", flags[1], "yes").ok()
        env.expect("CONFIG", "SET", flags[2], "yes").ok()
        _check_sortable_probes(env, flags[0])
    finally:
        for name, value in previous.items():
            env.expect("CONFIG", "SET", name, value).ok()


def _check_sortable_probes(env, flag):
    conn = env.getConnection()
    vec = ("v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2")
    env.expect("FT.CREATE", "idx", "ON", "HASH", "PREFIX", 1, "s:", "SCHEMA",
               "t", "TAG", "SORTABLE", *vec, "x", "AS", "price", "NUMERIC", "SORTABLE",
               "b", "NUMERIC", "SORTABLE", "plain", "NUMERIC").ok()
    blob = struct.pack("<2f", 0, 0)

    def check(expr, *, probe=True, dense=False, idx="idx", policy="HYBRID_POLICY BATCHES BATCH_SIZE 129"):
        args = (f"({expr})=>[KNN 4 @v $q {policy} AS dist]",
                "SORTBY", "dist", "RETURN", 1, "dist", "PARAMS", 2, "q", blob, "DIALECT", 4)
        env.expect("CONFIG", "SET", flag, "no").ok()
        expected = conn.execute_command("FT.SEARCH", idx, *args)
        env.expect("CONFIG", "SET", flag, "yes").ok()
        result, profile = conn.execute_command("FT.PROFILE", idx, "SEARCH", "QUERY", *args)
        env.assertEqual(result, expected, message=expr)
        env.assertEqual("Sortable numeric probes" in repr(profile), probe, message=profile)
        env.assertEqual("VecSim numeric probes" in repr(profile), dense, message=profile)
        env.assertFalse("Dense numeric probes" in repr(profile), message=profile)
        return result[1::2]

    with paused_workers(env):
        for i in range(150):
            fields = {"v": struct.pack("<2f", i, 0), "plain": i}
            if i % 2 == 0:
                fields["x"] = i
            if i % 3 == 0:
                fields["b"] = i
            conn.hset(f"s:{i}", mapping=fields)
        conn.hset("s:1", "x", 100.500001)
        env.assertEqual(check("@price:[(100 108]"), ["s:1", "s:102", "s:104", "s:106"])
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    # The tree still uses the compression mode captured when it was created.
    env.expect("CONFIG", "SET", "search-_numeric-compress", "no").ok()
    env.assertEqual(check("@price:[100.5 100.5]"), ["s:1"])
    env.assertEqual(check("@price:[(100.5 108]"), ["s:102", "s:104", "s:106", "s:108"])
    env.assertEqual(check("@price:[1 12] @b:[(0 12]"), ["s:6", "s:12"])
    env.assertEqual(check("@price:[2 2] | @b:[3 3]"), ["s:2", "s:3"])
    check("@price:[-inf 2] | @price:[(50 +inf]", policy="HYBRID_POLICY BATCHES BATCH_SIZE 3")
    check("@price:[0 12] | @plain:[3 4]", probe=False)
    check("@price:[0 12]", probe=False, policy="HYBRID_POLICY ADHOC_BF")
    for name in ("price", "b"):
        stats = env.cmd("_FT.DEBUG", "NUMIDX_SUMMARY", "idx", name)
        env.assertFalse("denseBytes" in stats, message=stats)
    conn.hset("s:2", "x", 0)
    conn.hdel("s:4", "x")
    conn.delete("s:6")
    conn.hset("s:5", "x", 3)
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@price:[1 8]"), ["s:5", "s:8"])

    # The vector and sorting vector can be installed before a bad shape
    # prevents the numeric posting from being published.
    env.expect("FT.CREATE", "partial", "ON", "HASH", "PREFIX", 1, "p:", "SKIPINITIALSCAN",
               "SCHEMA", *vec, "g", "GEOSHAPE", "FLAT", "price", "NUMERIC", "SORTABLE").ok()
    for i, name in enumerate(("p:bad", "p:ok")):
        conn.hset(name, mapping={"v": struct.pack("<2f", i, 0),
                                 "g": "POLYGON((0 0,0 1,1 1,1 0,0 0))", "price": 7})
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    check("@price:[7 7]", idx="partial")
    conn.hset("p:bad", mapping={"g": "INVALID", "price": 8})
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@price:[7 8]", idx="partial", probe=False), ["p:ok"])
    # A successful write cannot repair another document's missing posting.
    conn.hset("p:next", mapping={"v": struct.pack("<2f", 2, 0), "price": 7})
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@price:[7 8]", idx="partial", probe=False), ["p:ok", "p:next"])
    conn.hdel("p:bad", "g")
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    keys = ["p:bad", "p:ok", "p:next"]
    env.assertEqual(check("@price:[7 8]", idx="partial", probe=False), keys)

    # Rebuilding restores eligibility. Prefer DENSE only if it covers every clause.
    env.expect("FT.DROPINDEX", "partial").ok()
    env.expect("FT.CREATE", "rebuilt", "ON", "HASH", "PREFIX", 1, "p:", "SCHEMA", *vec,
               "price", "NUMERIC", "SORTABLE", "price", "AS", "cost", "NUMERIC", "SORTABLE", "DENSE").ok()
    waitForIndex(env, "rebuilt")
    env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
    env.assertEqual(check("@cost:[7 8]", idx="rebuilt", probe=False, dense=True), keys)
    env.assertEqual(check("@cost:[7 7] | @price:[8 8]", idx="rebuilt"), keys)
