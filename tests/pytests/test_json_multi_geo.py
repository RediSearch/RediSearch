# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import json
from common import *
from includes import *

doc1_content = [
    {
        "name": "top1",
        "loc": ["1,2", "3,4"],
        "nested1":
        [
            {
                "name": "top1_1_1",
                "loc": ["2,3", "40,25"]
            },
            {
                "name": "top1_1_2",
                "loc": ["21.2,21.3", "21.4,21.5", "22,22"]
            },
            {
                "name": "top1_1_3",
                "loc": ["10,20"]
            }
        ],
        "nested2":
        [
            {
                "name": "top1_2_1",
                "loc": ["1.2,1.3", "1.4,1.5", "2,2"]
            },
            {
                "name": "top1_2_2",
                "loc": ["0,0"]
            },
            {
                "name": "top1_2_3",
                "loc": ["11,11", "12,12"]
            }
        ]

    },
    {
        "name": "top2",
        "loc": ["2,0"],
        "nested1":
        [
            {
                "name": "top2_1_1",
                "loc": []
            },
            {
                "name": "top2_1_2",
                "loc": ["1,2"]
            },
            {
                "name": "top2_1_3",
                "loc": []
            }
        ],
        "nested2":
        [
            {
                "name": "top2_2_1",
                "loc": ["-1.5,-1.6", "-2,2"]
            },
            {
                "name": "top2_2_2",
                "loc": ["3.1415,2.7182"]
            },
            {
                "name": "top2_2_3",
                "loc": ["42,64", "-50,-72", "-100,-20", "43.422649,11.126973", "29.497825,-82.141870"]
            }
        ]
    }
]

doc_non_geo_content = r'''{
    "attr1": ["29.725425,34.967088", "-1.23,-4.56", null, "31.312604,35.352586", null , "-1,-2", null],
    "attr2": ["29.725425,34.967088"],
    "attr3": [null, null],
    "attr4": [],
    "attr5": null,
    "attr6": ["29.725425"],
    "attr7": ["-1.23,-4.56", "7.8,9.0", null, "31,32", null, "yikes" ],
    "attr8": ["-1.23,-4.56", "7.8,9.0", null, "31,32", null, false ],
    "attr9": ["-1.23,-4.56", "7.8,9.0", null, "31,32", null, {"obj": "etc"} ],
    "attr10": ["-1.23,-4.56", "7.8,9.0", null, "31,32", null, ["no", "none"] ],
    "attr11": ["-1.23,-4.56", "7.8,9.0", null, "31,32", null, ["31,32"] ]
}
'''


def checkInfo(env: Env, idx, num_docs, inverted_sz_mb):
    """ Helper function for testInfoAndGC """
    info = index_info(env, idx)
    env.assertEqual(int(info['num_docs']), num_docs, depth=1)
    env.assertEqual(float(info['inverted_sz_mb']), inverted_sz_mb, depth=1)

@skip(cluster=True, no_json=True)
def testBasic(env):
    """ Test multi GEO values (an array of GEO values or multiple GEO values) """

    conn = getConnectionByEnv(env)

    conn.execute_command('CONFIG', 'SET', 'search-thread-gc-clean-threshold', 0)

    env.expect('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA', '$..loc[*]', 'AS', 'loc', 'GEO').ok()
    env.expect('FT.CREATE', 'idx2', 'ON', 'JSON', 'SCHEMA',
        '$[0].nested2[0].loc', 'AS', 'loc', 'GEO').ok()     # ["1.2,1.3", "1.4,1.5", "2,2"]
    env.expect('FT.CREATE', 'idx3', 'ON', 'JSON', 'SCHEMA',
        '$[1].nested2[2].loc', 'AS', 'loc', 'GEO').ok()     # ["42,64", "-50,-72", "-100,-20", "43.422649,11.126973", "29.497825,-82.141870"]

    env.expect('FT.CREATE', 'idx4', 'ON', 'JSON', 'SCHEMA',
        '$[0].nested2[0].loc', 'AS', 'loc1', 'GEO',         # ["1.2,1.3", "1.4,1.5", "2,2"]
        '$[1].nested2[2].loc', 'AS', 'loc2', 'GEO').ok()    # ["42,64", "-50,-72", "-100,-20", "43.422649,11.126973", "29.497825,-82.141870"]

    # check stats for an empty index
    expected_info = { 'num_docs': 0,
                    'inverted_sz_mb': 0.0
                }
    compare_index_info_dict(env, 'idx1', expected_info, "idx1 initial")

    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(doc1_content))
    expected_info['num_docs'] = 1

    # check stats after insert

    # idx1 contains 24 entries, expected size of inverted index = 396
    # (Rust numeric range tree implementation)
    expected_info['inverted_sz_mb'] = 396 / (1024 * 1024)
    compare_index_info_dict(env, 'idx1', expected_info, "idx1 after insert")

    # Expected size of inverted index for idx2 = 96 + 26 = 122
    #     Size of NewInvertedIndex() structure = 96
    #     Buffer grows up to 26 bytes trying to store 3 entries 8 bytes each = 26
    expected_info['inverted_sz_mb'] = 122 / (1024 * 1024)
    compare_index_info_dict(env, 'idx2', expected_info, "idx2 after insert")

    # Expected size of inverted index for idx3 = 96 + 47 = 143
    #     Size of NewInvertedIndex() structure = 96
    #     Buffer grows up to 47 bytes trying to store 5 entries, 8 bytes each = 47
    expected_info['inverted_sz_mb'] = 143 / (1024 * 1024)
    compare_index_info_dict(env, 'idx3', expected_info, "idx3 after insert")

    # idx4 contains two GEO fields, the expected size of inverted index is
    # equivalent to the sum of the size of idx2 and idx3 = 122 + 143 = 265
    expected_info['inverted_sz_mb'] = 265 / (1024 * 1024)
    compare_index_info_dict(env, 'idx4', expected_info, "idx4 after insert")

    # Geo range and Not
    env.expect('FT.SEARCH', 'idx1', '@loc:[1.2 1.1 40 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx1', '-@loc:[1.2 1.1 40 km]', 'NOCONTENT').equal([0])


    env.expect('FT.SEARCH', 'idx1', '@loc:[0 0 +inf km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx1', '-@loc:[0 0 +inf km]', 'NOCONTENT').equal([0])

    env.expect('FT.SEARCH', 'idx2', '@loc:[1.42 1.52 5 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx2', '-@loc:[1.42 1.52 5 km]', 'NOCONTENT').equal([0])

    env.expect('FT.SEARCH', 'idx3', '@loc:[42 64 200 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx3', '-@loc:[42 64 200 km]', 'NOCONTENT').equal([0])

    # Intersect
    env.expect('FT.SEARCH', 'idx4', '@loc1:[1.2 1.1 40 km] @loc2:[29.5 -82 20 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx4', '@loc1:[1.2 1.1 40 km] @loc2:[50 50 1 km]', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx4', '@loc1:[-10 -10 1 km]     @loc2:[29.5 -82 20 km]', 'NOCONTENT').equal([0])

    # check stats after deletion
    conn.execute_command('DEL', 'doc:1')
    forceInvokeGC(env, 'idx1')
    check_index_info_empty(env, 'idx1', ['GEO'])

@skip(no_json=True)
def testMultiNonGeo(env):
    """
    test multiple GEO values which include some non-geo values at root level (null, numeric, text with illegal coordinates, bool, array, object)
    Skip nulls without failing
    Fail on text with illegal coordinates, numeric, bool, object, arr of strings, arr with mixed types
    """
    conn = getConnectionByEnv(env)

    non_geo_dict = json.loads(doc_non_geo_content)

    # Create indices and a key per index, e.g.,
    #   FT.CREATE idx1 ON JSON PREFIX 1 doc:1: SCHEMA $ AS root GEO
    #   JSON.SET doc:1: $ '["1,1", ...]'
    #
    # First 5 indices are OK (nulls are skipped)
    for (i,v) in enumerate(non_geo_dict.values()):
        doc = f'doc:{i + 1}:'
        idx = f'idx{i + 1}'
        conn.execute_command('FT.CREATE', idx, 'ON', 'JSON', 'PREFIX', '1', doc, 'SCHEMA', '$', 'AS', 'root', 'GEO')
        waitForIndex(env, idx)
        conn.execute_command('JSON.SET', doc, '$', json.dumps(v))
        res_failures = 0 if i+1 <= 5 else 1
        env.assertEqual(int(index_info(env, idx)['hash_indexing_failures']), res_failures, message=str(i))

    # Search good indices with content
    env.expect('FT.SEARCH', 'idx1', '@root:[29.72 34.96 1 km]', 'NOCONTENT').equal([1, 'doc:1:'])
    env.expect('FT.SEARCH', 'idx2', '@root:[29.72 34.96 1 km]', 'NOCONTENT').equal([1, 'doc:2:'])
    # Arrays with no points (attr3, attr4) index nothing
    env.expect('FT.SEARCH', 'idx3', '@root:[0 0 +inf km]', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx4', '@root:[0 0 +inf km]', 'NOCONTENT').equal([0])


@skip(no_json=True)
def testMultiNonGeoNested(env):
    """
    test multiple GEO values which include some non-geo values at inner level (null, numeric, text with illegal coordinates, bool, array, object)
    Skip nulls without failing
    Fail on text with illegal coordinates, numeric, bool, object, arr of strings, arr with mixed types
    """

    conn = getConnectionByEnv(env)

    non_geo_dict = json.loads(doc_non_geo_content)

    # Create indices, e.g.,
    #   FT.CREATE idx1 ON JSON SCHEMA $.attr1 AS attr GEO
    for (i,v) in enumerate(non_geo_dict.values()):
        conn.execute_command('FT.CREATE', f'idx{i + 1}', 'ON', 'JSON', 'SCHEMA', f'$.attr{i + 1}', 'AS', 'attr', 'GEO')
    conn.execute_command('JSON.SET', 'doc:1', '$', doc_non_geo_content)

    # First 5 indices are OK (nulls are skipped)
    for (i,v) in enumerate(non_geo_dict.values()):
        res_failures = 0 if i+1 <= 5 else 1
        env.assertEqual(int(index_info(env, f'idx{i + 1}')['hash_indexing_failures']), res_failures)

    # Search good indices with content
    env.expect('FT.SEARCH', 'idx1', '@attr:[29.72 34.96 1 km]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx2', '@attr:[29.72 34.96 1 km]', 'NOCONTENT').equal([1, 'doc:1'])
    # Arrays with no points (attr3, attr4) index nothing
    env.expect('FT.SEARCH', 'idx3', '@attr:[0 0 +inf km]', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx4', '@attr:[0 0 +inf km]', 'NOCONTENT').equal([0])


# JSON values with no GEO point: nulls are dropped before indexing, so all of
# these leave nothing to index.
no_point_values = ['[]', '[null]', '[null, null]']


@skip(cluster=True, no_json=True)
def testGeoArrayWithNoPointsIndexesNothing(env):
    """
    A GEO field whose value is an array with no points keeps the document
    indexed but adds no GEO entry, for single-match and multi-match JSONPaths.
    A control document with a real point shows the queries do match.
    """
    conn = getConnectionByEnv(env)

    paths = ['$.f', '$.f[*]', '$..f']
    for (i, path) in enumerate(paths):
        env.expect('FT.CREATE', f'idx{i}', 'ON', 'JSON', 'SCHEMA', path, 'AS', 'f', 'GEO').ok()
    conn.execute_command('JSON.SET', 'doc:control', '$', '{"f":["1,2"]}')
    for (j, value) in enumerate(no_point_values):
        conn.execute_command('JSON.SET', f'doc:{j}', '$', f'{{"f":{value}}}')

    for (i, path) in enumerate(paths):
        idx = f'idx{i}'
        info = index_info(env, idx)
        env.assertEqual(int(info['hash_indexing_failures']), 0, message=path)
        env.assertEqual(int(info['num_docs']), 1 + len(no_point_values), message=path)
        env.assertEqual(int(info['num_records']), 1, message=path)
        env.expect('FT.SEARCH', idx, '@f:[0 0 +inf km]', 'NOCONTENT').equal([1, 'doc:control'])
        # Geohash 0 decodes near (-180, -85.05)
        env.expect('FT.SEARCH', idx, '@f:[-180 -85 500 km]', 'NOCONTENT').equal([0])


@skip(cluster=True, no_json=True)
def testGeoArrayWithNoPointsReplacesPoint(env):
    """
    Overwriting a GEO point with an array with no points drops the point, and
    writing a point back indexes it again.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.f', 'AS', 'f', 'GEO').ok()

    conn.execute_command('JSON.SET', 'doc:1', '$', '{"f":"1,2"}')
    for value in no_point_values:
        conn.execute_command('JSON.SET', 'doc:1', '$.f', value)
        env.expect('FT.SEARCH', 'idx', '@f:[0 0 +inf km]', 'NOCONTENT').equal([0], message=value)
        env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'doc:1'], message=value)

        conn.execute_command('JSON.SET', 'doc:1', '$.f', '"1,2"')
        env.expect('FT.SEARCH', 'idx', '@f:[1 2 1 km]', 'NOCONTENT') \
            .equal([1, 'doc:1'], message=value)
        env.expect('FT.SEARCH', 'idx', '@f:[0 0 +inf km]', 'NOCONTENT') \
            .equal([1, 'doc:1'], message=value)


@skip(cluster=True, no_json=True)
def testGeoArrayWithNoPointsSortable(env):
    """
    A SORTABLE GEO field with an array with no points indexes nothing and gets
    no sort value, so those documents sort after one with a real point in both
    directions.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.f', 'AS', 'f', 'GEO', 'SORTABLE').ok()
    conn.execute_command('JSON.SET', 'doc:control', '$', '{"f":"1,2"}')
    for (j, value) in enumerate(no_point_values):
        conn.execute_command('JSON.SET', f'doc:{j}', '$', f'{{"f":{value}}}')

    env.assertEqual(int(index_info(env, 'idx')['hash_indexing_failures']), 0)
    env.expect('FT.SEARCH', 'idx', '@f:[0 0 +inf km]', 'NOCONTENT').equal([1, 'doc:control'])
    for order in ['ASC', 'DESC']:
        res = env.cmd('FT.SEARCH', 'idx', '*', 'NOCONTENT', 'SORTBY', 'f', order)
        env.assertEqual(res[:2], [4, 'doc:control'], message=[order, res])
        # The documents with no point tie, so their relative order is unspecified.
        env.assertEqual(sorted(res[2:]), ['doc:0', 'doc:1', 'doc:2'], message=[order, res])


@skip(cluster=True, no_json=True)
def testGeoArrayWithNoPointsIsNotMissing(env):
    """
    With INDEXMISSING, a GEO field holding an array with no points is present,
    so `ismissing` matches only the document without the field.
    """
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.f', 'AS', 'f', 'GEO', 'INDEXMISSING').ok()
    conn.execute_command('JSON.SET', 'doc:absent', '$', '{}')
    for (j, value) in enumerate(no_point_values):
        conn.execute_command('JSON.SET', f'doc:{j}', '$', f'{{"f":{value}}}')

    env.expect('FT.SEARCH', 'idx', 'ismissing(@f)', 'NOCONTENT').equal([1, 'doc:absent'])
    env.expect('FT.SEARCH', 'idx', '@f:[0 0 +inf km]', 'NOCONTENT').equal([0])


@skip(cluster=True, no_json=True)
def testDebugDump(env):
    """ Test FT.DEBUG DUMP_INVIDX and NUMIDX_SUMMARY with multi GEO values """

    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx:top', 'ON', 'JSON', 'SCHEMA', '$[*]', 'AS', 'val', 'GEO').ok()
    env.expect('JSON.SET', 'doc:1', '$', json.dumps(["21.2,21.3", "21.4,21.5", "22,22"])).ok()
    env.expect('JSON.SET', 'doc:2', '$', json.dumps(["1.2,1.3", "1.4,1.5", "2,2"])).ok()

    env.expect(debug_cmd(), 'DUMP_NUMIDX' ,'idx:top', 'val').equal([[1, 1, 1, 2, 2, 2]])
    env.expect(debug_cmd(), 'NUMIDX_SUMMARY', 'idx:top', 'val').equal([
        'numRanges', 1, 'numLeaves', 1, 'numEntries', 6, 'lastDocId', 2, 'revisionId', 0,
        'emptyLeaves', 0, 'RootMaxDepth', 0, 'MemoryUsage', ANY
    ])

def checkMultiGeoReturn(env, expected, default_dialect, is_sortable):
    """ Helper function for RETURN with multiple GEO values """

    conn = getConnectionByEnv(env)

    dialect_param = ['DIALECT', 3] if not default_dialect else []
    sortable_param = ['SORTABLE'] if is_sortable else []
    env.assertEqual(len(expected), 3, message=f'dialect {dialect_param}, sortable {is_sortable}')

    env.expect('FT.CREATE', 'idx_flat', 'ON', 'JSON', 'SCHEMA', '$.arr[*]', 'AS', 'val', 'GEO', *sortable_param).ok()
    env.expect('FT.CREATE', 'idx_arr', 'ON', 'JSON', 'SCHEMA', '$.arr', 'AS', 'val', 'GEO', *sortable_param).ok()
    doc1_content = {"arr":["40.6,70.35", "29.7,34.9", "21,22"]}
    conn.execute_command('JSON.SET', 'doc:1', '$', json.dumps(doc1_content))

    expr = '@val:[29.7 34.8 15 km]'

    # Multi flat
    env.expect('FT.SEARCH', 'idx_flat', expr,
               'RETURN', '3', '$.arr[1]', 'AS', 'arr_1', *dialect_param).equal(expected[0])
    env.expect('FT.SEARCH', 'idx_flat', expr,
               'RETURN', '1', 'val', *dialect_param).equal(expected[1])
    env.expect('FT.SEARCH', 'idx_flat', expr,
               'RETURN', '3', '$.arr[*]', 'AS', 'val', *dialect_param).equal(expected[1])
    env.expect('FT.SEARCH', 'idx_flat', expr,
               'RETURN', '3', '$.arr', 'AS', 'val', *dialect_param).equal(expected[2])

    env.expect('FT.AGGREGATE', 'idx_flat',
               expr, 'LOAD', '1', '@val', *dialect_param).equal([1, ['val', expected[1][2][1]]])

    # Groups per value (see test_multi_value_aggregation.py).
    res = conn.execute_command('FT.AGGREGATE', 'idx_flat', expr, 'GROUPBY', '1', '@val', *dialect_param)
    env.assertEqual([res[0], *sorted(res[1:])],
                    [3, ['val', '21,22'], ['val', '29.7,34.9'], ['val', '40.6,70.35']], message=res)

    # Array
    env.expect('FT.SEARCH', 'idx_arr', expr,
               'RETURN', '3', '$.arr[1]', 'AS', 'arr_1', *dialect_param).equal(expected[0])
    env.expect('FT.SEARCH', 'idx_arr', expr,
               'RETURN', '1', 'val', *dialect_param).equal(expected[2])
    env.expect('FT.SEARCH', 'idx_arr', expr,
               'RETURN', '3', '$.arr[*]', 'AS', 'val', *dialect_param).equal(expected[1])
    env.expect('FT.SEARCH', 'idx_arr', expr,
               'RETURN', '3', '$.arr', 'AS', 'val', *dialect_param).equal(expected[2])

    res = conn.execute_command('FT.AGGREGATE', 'idx_arr',
        expr, 'GROUPBY', '1', '@val', *dialect_param)
    # Ignore the result with older dialect
    #  Schema attribute with path to an array was not supported (lead to indexing failure)
    if not default_dialect:
        env.assertEqual(res, [1, ['val', expected[2][2][1]]])


    env.expect('FT.AGGREGATE', 'idx_arr',
               expr, 'LOAD', '1', '@val', *dialect_param).equal([1, ['val', expected[2][2][1]]])

    # RETURN ALL
    res = conn.execute_command('FT.SEARCH', 'idx_flat', expr, *dialect_param)
    env.assertEqual(json.loads(res[2][1]), [doc1_content] if not default_dialect else doc1_content)

@skip(no_json=True)
def testMultiGeoReturn(env):
    """ test RETURN with multiple GEO values """

    res1 = [1, 'doc:1', ['arr_1', '["29.7,34.9"]']]
    res2 = [1, 'doc:1', ['val', '["40.6,70.35","29.7,34.9","21,22"]']]
    res3 = [1, 'doc:1', ['val', '[["40.6,70.35","29.7,34.9","21,22"]]']]

    checkMultiGeoReturn(env, [res1, res2, res3], False, False)
    env.flush()
    checkMultiGeoReturn(env, [res1, res2, res3], False, True)

@skip(no_json=True)
def testMultiGeoReturnBWC(env):
    """ test backward compatibility of RETURN with multiple GEO values """
    res1 = [1, 'doc:1', ['arr_1', '29.7,34.9']]
    res2 = [1, 'doc:1', ['val', '40.6,70.35']]
    res3 = [1, 'doc:1', ['val', '["40.6,70.35","29.7,34.9","21,22"]']]

    checkMultiGeoReturn(env, [res1, res2, res3], True, False)
    env.flush()
    checkMultiGeoReturn(env, [res1, res2, res3], True, True)
