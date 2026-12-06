# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from cmath import inf
from email import message

from common import *
from includes import *
from RLTest import Env


def check_order(env, item1, item2, asc=True):
    if not asc:
        item1, item2 = item2, item1

    try:
        item1 = float(item1)
    except:
        item1 = -inf if "-inf" in item1 else inf
    try:
        item1 = float(item1)
    except:
        item2 = -inf if "-inf" in item2 else inf

    if float(item1) > float(item2):
        env.assertTrue(float(item1) <= float(item2))
        return False
    return True


# check order within returned results
def check_sortby(env, query, params, msg=None):
    cmds = ["ft.search", "ft.aggregate"]
    idx = 2 if query[0] == cmds[0] else 1
    msg = cmds[idx % 2] + " limit %d %d : " % (params[1], params[2]) + msg

    sort_order = ["ASC", "DESC"]
    for sort in range(len(sort_order)):
        print_err = False
        res = env.cmd(*query, sort_order[sort], *params)

        # put all `n` values into a list
        res_list = [to_dict(n)["n"] for n in res[idx::idx]]
        err_msg = msg + " : " + sort_order[sort] + f" : len={len(res_list)}"

        for i in range(len(res_list) - 1):
            if not check_order(
                env, res_list[i], res_list[i + 1], sort_order[sort] == sort_order[0]
            ):
                print_err = True

        if print_err:
            if (len(res)) < 100:
                env.debugPrint(str(res), force=TEST_DEBUG)
                env.debugPrint(str(res_list), force=TEST_DEBUG)
                input("stop")

        env.assertFalse(print_err, message=err_msg)


# check ASC vs DESC
# number of result must be less than limit
def compare_asc_desc(env, query, params, msg=None):
    asc_res = env.cmd(*query, "ASC", *params)[1:]
    desc_res = env.cmd(*query, "DESC", *params)[1:]
    # env.debugPrint(str(asc_res), force=TEST_DEBUG)
    # env.debugPrint(str(desc_res), force=TEST_DEBUG)

    desc_res.reverse()
    cmp_res = []
    for i, j in zip(desc_res[0::2], desc_res[1::2]):
        cmp_res.extend([j, i])
    # env.debugPrint(str(cmp_res), force=TEST_DEBUG)

    failed = False
    for i in range(1, len(asc_res), 2):
        if asc_res[i][1] != cmp_res[i][1]:
            env.assertEqual(asc_res[i][1], cmp_res[i][1], message=query)
    env.assertFalse(failed, message=query)


def testSortby(env):
    if SANITIZER:
        repeat = 1000  # TODO: get back to 10000
    else:
        repeat = 10000
    conn = getConnectionByEnv(env)
    env.cmd("FT.CREATE", "idx", "SCHEMA", "n", "NUMERIC", "t", "TEXT", "tag", "TAG")
    env.cmd(
        "FT.CREATE",
        "idx_sortable",
        "SCHEMA",
        "n",
        "NUMERIC",
        "SORTABLE",
        "t",
        "TEXT",
        "tag",
        "TAG",
    )

    words = ["hello", "world", "foo", "bar", "baz"]
    for i in range(0, repeat, len(words)):
        for j in range(len(words)):
            conn.execute_command(
                "hset", i + j, "t", words[j], "tag", words[j], "n", i % 1000 + j
            )

    # with inf values
    for j in range(len(words)):
        conn.execute_command(
            "hset", repeat + j, "t", words[j], "tag", words[j], "n", "inf"
        )
    for j in range(len(words)):
        conn.execute_command(
            "hset", repeat + 5 + j, "t", words[j], "tag", words[j], "n", "+inf"
        )
    for j in range(len(words)):
        conn.execute_command(
            "hset", repeat + 10 + j, "t", words[j], "tag", words[j], "n", "-inf"
        )

    limits = [
        [0, 5],
        [0, 30],
        [0, 150],
        [5, 5],
        [20, 30],
        [100, 10],
        [500, 100],
        [5000, 1000],
        [9900, 1010],
        [0, 100000],
    ]
    ranges = [
        ["-5", "105"],
        ["0", "3"],
        ["30", "60"],
        ["-10", "5"],
        ["950", "1100"],
        ["2000", "3000"],
        ["42", "42"],
        ["-inf", "+inf"],
        ["-inf", "100"],
        ["990", "inf"],
    ]
    params = ["limit", 0, 0]

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]
            for j in range(len(ranges)):
                numRange = str(f"@n:[{ranges[j][0]} {ranges[j][1]}]")

                ### (1) TEXT and range with sort ###
                check_sortby(
                    env,
                    ["ft.search", "idx", "foo " + numRange, "SORTBY", "n"],
                    params,
                    "case 1 " + numRange,
                )

                ### (3) TAG and range with sort ###
                check_sortby(
                    env,
                    ["ft.search", "idx", "@tag:{foo} " + numRange, "SORTBY", "n"],
                    params,
                    "case 3 " + numRange,
                )

                ### (5) numeric range with sort ###
                check_sortby(
                    env,
                    ["ft.search", "idx", numRange, "SORTBY", "n"],
                    params,
                    "case 5 " + numRange,
                )

            ### (7) filter with sort ###
            # Search only minimal number of ranges
            check_sortby(
                env, ["ft.search", "idx", "foo", "SORTBY", "n"], params, "case 7"
            )

            ### (9) no sort, no score, with sortby ###
            # Search only minimal number of ranges
            check_sortby(
                env, ["ft.search", "idx", "@tag:{foo}", "SORTBY", "n"], params, "case 9"
            )

            ### (11) wildcard with sort ###
            # Search only minimal number of ranges
            check_sortby(
                env, ["ft.search", "idx", "*", "SORTBY", "n"], params, "case 11"
            )

    # update parameters for ft.aggregate
    params = ["limit", 0, 0, "LOAD", 4, "@__key", "@n", "@t", "@tag"]

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]

            for j in range(len(ranges)):
                numRange = f"@n:[{ranges[j][0]} {ranges[j][1]}]"

                ### (1) TEXT and range with sort ###
                check_sortby(
                    env,
                    ["ft.aggregate", "idx", "foo " + numRange, "SORTBY", 2, "@n"],
                    params,
                    "case 1 " + numRange,
                )

                ### (3) TAG and range with sort ###
                check_sortby(
                    env,
                    [
                        "ft.aggregate",
                        "idx",
                        "@tag:{foo} " + numRange,
                        "SORTBY",
                        2,
                        "@n",
                    ],
                    params,
                    "case 3 " + numRange,
                )

                ### (5) numeric range with sort ###
                check_sortby(
                    env,
                    ["ft.aggregate", "idx", numRange, "SORTBY", 2, "@n"],
                    params,
                    "case 5 " + numRange,
                )

            ### (7) filter with sort ###
            # aggregate only minimal number of ranges
            check_sortby(
                env, ["ft.aggregate", "idx", "foo", "SORTBY", 2, "@n"], params, "case 7"
            )

            ### (9) no sort, no score, with sortby ###
            # aggregate only minimal number of ranges
            check_sortby(
                env,
                ["ft.aggregate", "idx", "@tag:{foo}", "SORTBY", 2, "@n"],
                params,
                "case 9",
            )

            ### (11) wildcard with sort ###
            # aggregate only minimal number of ranges
            check_sortby(
                env, ["ft.aggregate", "idx", "*", "SORTBY", 2, "@n"], params, "case 11"
            )

    # with inf values
    params = ["limit", 0, 100, "return", 1, "n"]
    compare_asc_desc(
        env, ["ft.search", "idx", "foo @n:[995 inf]", "SORTBY", "n"], params
    )
    compare_asc_desc(env, ["ft.search", "idx", "@n:[999 inf]", "SORTBY", "n"], params)
    compare_asc_desc(
        env, ["ft.search", "idx", "foo @n:[-inf 5]", "SORTBY", "n"], params
    )
    compare_asc_desc(env, ["ft.search", "idx", "@n:[-inf 1]", "SORTBY", "n"], params)
    params[2] = 10015
    compare_asc_desc(
        env, ["ft.search", "idx", "foo @n:[-inf inf]", "SORTBY", "n"], params
    )
    compare_asc_desc(env, ["ft.search", "idx", "@n:[-inf inf]", "SORTBY", "n"], params)


@skip(cluster=True)
def testSortableInvalidUtf8DoesNotCrash(env):
    # regression test for denial-of-service report
    # a schema that is TEXT SORTABLE _must_ be UTF8 for searching to work correctly
    # and storing malformed document is technically user-error, but it may happen in practice
    # and we must make sure to not crash because of it
    conn = getConnectionByEnv(env)
    env.expect("FT.CREATE", "idx", "SCHEMA", "t", "TEXT", "SORTABLE").ok()
    conn.execute_command("HSET", "doc1", "t", "foo")
    conn.execute_command("HSET", "doc2", "t", b"\xff")

    # the malformed input will result in an indexing error
    errors = index_errors(env, "idx")
    env.assertEqual(errors["indexing failures"], 1)
    env.assertContains("Invalid UTF-8", errors["last indexing error"])
    env.assertEqual(errors["last indexing error key"], "doc2")

    # and the offeding document is not included in search results
    env.expect("FT.SEARCH", "idx", "*", "NOCONTENT").equal([1, "doc1"])


@skip(cluster=True)
def testSortableTagInvalidUtf8DoesNotCrash(env):
    conn = getConnectionByEnv(env)
    env.expect("FT.CREATE", "idx_tag", "SCHEMA", "tag", "TAG", "SORTABLE").ok()
    conn.execute_command("HSET", "doc1", "tag", "foo")
    conn.execute_command("HSET", "doc2", "tag", b"\xff")

    # the malformed input will result in an indexing error
    errors = index_errors(env, "idx_tag")
    env.assertEqual(errors["indexing failures"], 1)
    env.assertContains("Invalid UTF-8", errors["last indexing error"])
    env.assertEqual(errors["last indexing error key"], "doc2")

    # and the offeding document is not included in search results
    env.expect("FT.SEARCH", "idx_tag", "*", "NOCONTENT").equal([1, "doc1"])


def testSortkeyWithEmbeddedNul(env):
    """WITHSORTKEYS serializes string sort keys length-aware: a value with an
    embedded NUL byte is returned in full instead of being cut at the NUL.
    The field is deliberately not SORTABLE, so the sorter loads the raw
    document value per row (the sorting-vector path truncates at the NUL
    while indexing, before serialization is involved). Both docs share the
    bytes before the NUL and differ only after it, so the ASC order also
    proves the full key is what gets compared — on a cluster that comparison
    is the coordinator's cross-shard merge of the serialized keys."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx_nul', 'SCHEMA', 't', 'TAG').ok()
    conn.execute_command('HSET', 'doc:nul:1', 't', 'a\x00b')
    conn.execute_command('HSET', 'doc:nul:2', 't', 'a\x00a')

    res = env.cmd('FT.SEARCH', 'idx_nul', '*', 'SORTBY', 't', 'ASC', 'WITHSORTKEYS', 'NOCONTENT')
    env.assertEqual(res, [2, 'doc:nul:2', '$a\x00a', 'doc:nul:1', '$a\x00b'])


@skip(cluster=True)
def test_sort_heap_keeps_metadata_across_cursor_reads(env):
    """The field sorter must retain each winner's original sorting vector across replacement."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 'term', 'TEXT',
               'rank', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    for i in (4, 5, 6, 0, 9, 1, 10, 2, 11):
        conn.execute_command('HSET', f'd:{i}', 'term', 'alpha', 'rank', i)

    page, cursor = env.cmd('FT.AGGREGATE', 'idx', 'alpha', 'SORTBY', 2, '@rank', 'DESC',
                           'MAX', 3, 'LIMIT', 0, 3, 'WITHCURSOR', 'COUNT', 1)
    env.assertEqual(page[1:], [['rank', '11']])
    env.assertNotEqual(cursor, 0)
    for i in (9, 10):
        conn.execute_command('DEL', f'd:{i}')
        conn.execute_command('HSET', f'd:{i}', 'term', 'alpha', 'rank', -1)
    page, _ = env.cmd('FT.CURSOR', 'READ', 'idx', cursor, 'COUNT', 3)
    env.assertEqual(page[1:], [['rank', '10'], ['rank', '9']])


@skip(cluster=True)
def test_bm25_heap_preserves_scores_and_fields(env):
    """Heap admissions and evictions keep the same score and fields as explained scoring."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'term', 'TEXT', 'rank', 'NUMERIC', 'SORTABLE').ok()
    conn = getConnectionByEnv(env)
    for i in (4, 5, 6, 0, 9, 1, 10, 2, 11):
        conn.execute_command('HSET', f'd:{i}', 'term', 'alpha ' * (i + 1) + 'beta ' * (11 - i), 'rank', i)
    query = ['FT.SEARCH', 'idx', 'alpha', 'SCORER', 'BM25STD', 'WITHSCORES',
             'RETURN', 1, 'rank', 'LIMIT', 0, 3]
    explained = env.cmd(*query, 'EXPLAINSCORE')
    env.assertEqual(explained[1::3], ['d:11', 'd:10', 'd:9'])
    expected = list(explained)
    expected[2::3] = [score for score, _ in explained[2::3]]
    env.assertEqual(env.cmd(*query), expected)
