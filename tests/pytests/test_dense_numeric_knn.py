# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1), version 1; or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import time

from RLTest import Env
from common import getConnectionByEnv, get_internal_id, index_info, skip, waitForIndexFinishScan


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
    from common import debug_cmd, forceInvokeGC, waitForIndex

    env = Env(env="oss", decodeResponses=True, moduleArgs=f"GC_POLICY {policy}")
    conn = env.getConnection()
    width = 512  # DENSE_NUMERIC_BLOCK_SIZE
    with conn.pipeline(transaction=False) as pipe:
        for i in range(width + 1):
            # Keep the numeric trees below the split threshold across scan orders.
            pipe.hset(f"product:{i}", mapping={"price": 7 if i == 7 else 1, "rating": 5})
            pipe.hset(f"other:{i}", mapping={"price": i})
        pipe.execute()

    # One empty block per field forces a second lock acquisition. The extra fields
    # are absent in every hash but still have a missing value in each DENSE row.
    fields = ["price", "rating"] + [f"extra{i}" for i in range(63)]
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
        env.assertEqual(before[field] - after[field], len(fields) * width * 8, message=field)
    conn.hset("product:new", mapping={"price": 7})
    env.assertEqual(extra_bytes()["doc_table_size_mb"], initial)
    env.expect("FT.SEARCH", "dense", "@price:[7 7] @rating:[5 5]", "NOCONTENT",
               "DIALECT", 2).equal([1, "product:7"])
    env.assertEqual(int(index_info(env, "dense")["num_docs"]), width + 1)


def test_dense_gc_fork():
    _check_dense_gc("FORK")


def test_dense_gc_thread():
    _check_dense_gc("THREAD")
