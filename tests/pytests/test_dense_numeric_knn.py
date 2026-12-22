# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1), version 1; or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import struct
import time

from RLTest import Env
from common import getConnectionByEnv, skip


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
def test_dense_label_callback():
    """Two vector indexes share numeric rows across block moves and field updates."""
    env = Env(env="oss", decodeResponses=True)
    conn = getConnectionByEnv(env)
    gate = "search-enable-unstable-features"
    enabled = "search-_dense-numeric-knn"
    previous = {k: env.cmd("CONFIG", "GET", k)[1] for k in (gate, enabled)}
    opts = (6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2")
    try:
        env.expect("CONFIG", "SET", gate, "yes").ok()
        env.expect("CONFIG", "SET", enabled, "no").ok()
        env.expect("FT.CREATE", "idx", "ON", "HASH", "PREFIX", 1, "d:", "SCHEMA",
                   "a", "NUMERIC", "DENSE", "b", "NUMERIC", "DENSE", "plain", "NUMERIC",
                   "v", "VECTOR", "HNSW", *opts, "u", "VECTOR", "FLAT", *opts).ok()
        for i in range(513):
            conn.hset(f"d:{i}", mapping={"a": i, "b": 1, "plain": i,
                                         "v": struct.pack("<2f", i, 0),
                                         "u": struct.pack("<2f", 0, 512 - i)})
        env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()

        def check(field, expr, keys, callback=True, policy="BATCHES BATCH_SIZE 7"):
            # Force empty early batches. Compare ordered IDs and distances on the same graph.
            ef = "EF_RUNTIME 1024 " if field == "v" and policy.startswith("BATCHES") else ""
            args = (f"({expr})=>[KNN 3 @{field} $q {ef}HYBRID_POLICY {policy} AS dist]",
                    "SORTBY", "dist", "RETURN", 1, "dist", "PARAMS", 2, "q",
                    struct.pack("<2f", 0, 0), "DIALECT", 4)
            env.expect("CONFIG", "SET", enabled, "no").ok()
            baseline = env.cmd("FT.SEARCH", "idx", *args)
            env.expect("CONFIG", "SET", enabled, "yes").ok()
            result, profile = env.cmd("FT.PROFILE", "idx", "SEARCH", "QUERY", *args)
            env.assertEqual(result, baseline)
            env.assertEqual(result[0], len(keys))
            env.assertEqual(result[1::2], keys)
            env.assertEqual("DENSE callback probes" in repr(profile), callback)
            for key, fields in zip(result[1::2], result[2::2]):
                i = int(key.split(":")[1])
                expected = i if field == "v" else 512 - i
                env.assertEqual(float(fields[1]), float(expected ** 2))

        # Delete across the block boundary. The last document must keep its values.
        conn.delete("d:4")
        expr = "@a:[510 512] @b:[1 1]"
        check("v", expr, ["d:510", "d:511", "d:512"])
        check("u", expr, ["d:512", "d:511", "d:510"])
        conn.hset("d:510", "a", -1)
        conn.hdel("d:511", "b")
        env.expect("_FT.DEBUG", "WORKERS", "DRAIN").ok()
        check("v", expr, ["d:512"])
        check("u", "(@a:[510 512] | @a:[-1 -1]) -@b:[1 1]", ["d:511"])
        check("v", "@a:[510 512] @plain:[512 512]", ["d:512"], callback=False)
        check("v", expr, ["d:512"], callback=False, policy="ADHOC_BF")
    finally:
        for name in (enabled, gate):
            env.expect("CONFIG", "SET", name, previous[name]).ok()
