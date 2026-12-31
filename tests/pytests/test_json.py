# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import json
import bz2
import numpy as np

from common import *
from includes import *
from RLTest import Env


GAMES_JSON = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'games.json.bz2')

doc1_content = r'''{"string": "gotcha1",
                "null": null,
                "boolT": true,
                "boolN": true,
                "int": 972,
                "flt": 9.72,
                "geo": "1.23,4.56",
                "obj": {"int": 1, "string": "gotcha6","c": null},
                "complex_arr": [42, null, -1.2, false, {"nested_array":["sub", "array", "gotcha2"]}, {"nested_obj": "gotcha3"}, "gotcha4"],
                "scalar_arr": [42, null, -1.2, false, "gotcha5"],
                "string_arr": ["a", "b", "c", "d", "e", "f", "gotcha6"],
                "vector": [1, 2, 3, 0.1, 0.2, 0.3]
            }'''


@skip(msan=True, no_json=True)
def testSearchUpdatedContent(env):
    conn = getConnectionByEnv(env)

    # TODO: test when rejson module is loaded after search
    # TODO: test when rejson module is loaded before search
    # TODO: test when rejson module is not loaded (fail gracefully with error messages)

    # Set a value before index is defined
    plain_val_1_raw = r'{"t":"rex","n":12}'
    plain_val_1 = '['+plain_val_1_raw+']'
    res = conn.execute_command('json.get', 'doc:1', '$')
    env.assertEqual(res, None)
    conn.execute_command('json.set', 'doc:1', '$', plain_val_1_raw)
    res = conn.execute_command('json.get', 'doc:1', '$')
    env.assertEqual(json.loads(res), json.loads(plain_val_1))
    res = conn.execute_command('json.get', 'doc:1', '.')
    env.assertEqual(json.loads(res), json.loads(plain_val_1_raw))

    # Index creation
    env.cmd('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA',
                        '$.t', 'AS', 'labelT', 'TEXT', '$.n', 'AS', 'labelN', 'NUMERIC')
    waitForIndex(env, 'idx1')

    # No results before ingestion
    env.expect('ft.search', 'idx1', 'rice*').equal([0])

    # Set another value after index was defined
    plain_val_2_raw = r'{"t":"riceratops","n":9}'
    plain_val_2 = '[' + plain_val_2_raw + ']'

    conn.execute_command('json.set', 'doc:2', '$', plain_val_2_raw)
    res = conn.execute_command('json.get', 'doc:2', '$')
    env.assertEqual(json.loads(res), json.loads(plain_val_2))
    res = conn.execute_command('json.get', 'doc:2', '.')
    env.assertEqual(json.loads(res), json.loads(plain_val_2_raw))
    res = conn.execute_command('json.get', 'doc:2', '$.n')
    env.assertEqual(res, '[9]')
    res = conn.execute_command('json.get', 'doc:2', '.n')
    env.assertEqual(res, '9')
    res = conn.execute_command('json.get', 'doc:2', '$.t')
    env.assertEqual(res, '["riceratops"]')
    res = conn.execute_command('json.get', 'doc:2', '.t')
    env.assertEqual(res, '"riceratops"')

    # Test updated values are found
    expected = [2, 'doc:1', ['$', json.loads(plain_val_1_raw)], 'doc:2', ['$', json.loads(plain_val_2_raw)]]
    res = env.cmd('ft.search', 'idx1', '*')
    res[2][1] = json.loads(res[2][1])
    res[4][1] = json.loads(res[4][1])
    env.assertEqual(res, expected)

    expected = [1, 'doc:1', ['$', json.loads(plain_val_1_raw)]]
    res = env.cmd('ft.search', 'idx1', 're*')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, expected)

    # TODO: Why does the following result look like that? (1 count and 2 arrays of result pairs)
    res = env.cmd('ft.aggregate', 'idx1', '*', 'LOAD', '1', 'labelT')
    env.assertEqual(toSortedFlatList(res), toSortedFlatList([1, ['labelT', 'rex'], ['labelT', 'riceratops']]))
    env.expect('ft.aggregate', 'idx1', 're*', 'LOAD', '1', 'labelT').equal([1, ['labelT', 'rex']])

    res = env.cmd('ft.aggregate', 'idx1', '*', 'LOAD', '1', 'labelT')

    # Update an existing text value
    plain_text_val_3_raw = '"hescelosaurus"'
    plain_text_val_3 = '[' +plain_text_val_3_raw + ']'

    env.expect('json.set', 'doc:1', '$.t', plain_text_val_3_raw).ok()
    env.expect('json.get', 'doc:1', '$.t').equal(plain_text_val_3)

    # Update an existing int value
    plain_int_val_3 = '13'
    int_incrby_3 = '2'
    plain_int_res_val_3 = str(int(plain_int_val_3) + int(int_incrby_3))
    env.expect('json.set', 'doc:1', '$.n', plain_int_val_3).ok()
    # test JSON.NUMINCRBY
    env.expect('json.numincrby', 'doc:1', '$.n', int_incrby_3).equal('[' + plain_int_res_val_3 + ']')

    expected = [1, 'doc:1', ['$', json.loads(r'{"t":"hescelosaurus","n":' + plain_int_res_val_3 + '}')]]
    res = env.cmd('ft.search', 'idx1', 'he*')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, expected)

    expected = [1, 'doc:2', ['$', json.loads('{"t":"riceratops","n":9}')]]
    res = env.cmd('ft.search', 'idx1', 'riceratops', 'RETURN', '1', '$')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, expected)

    env.expect('ft.search', 'idx1', 'riceratops', 'RETURN', '1', '$.n').equal([1, 'doc:2', ['$.n', '9']])
    env.expect('ft.search', 'idx1', 'riceratops', 'RETURN', '1', '$.t').equal([1, 'doc:2', ['$.t', 'riceratops']])


# FIXME: Test PREFIX, SORTBY, NOSTEM, Fuzzy, Pagination, Limit 0 0, Score - Need to repeat all search testing as done on hash?
# FIXME: Test Aggregate - Need to repeat all aggregate testing as done on hash?

# TODO: Check null values
# TODO: Check arrays
# TODO: Check Object/Map

@skip(msan=True, no_json=True)
def testReturnAllTypes(env):
    # Test returning all JSON types
    # (even if some of them are not able to be indexed/found,
    # they can be returned together with other fields which are indexed)

    env.expect('JSON.SET', 'doc:1', '$', doc1_content).ok()
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.string', 'AS', 'string', 'TEXT')

    # TODO: Make sure TAG can be used as a label in "FT.SEARCH idx "*" RETURN $.t As Tag"
    pass

@skip(msan=True, no_json=True)
def testOldJsonPathSyntax(env):
    # Make sure root path '.' is working
    # For example, '$.t' should also work as '.t' and 't'
    pass

@skip(msan=True, no_json=True)
def testNoContent(env):
    # Test NOCONTENT
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT', '$.flt', 'NUMERIC')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","n":"9072","flt":97.2}')
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([0])
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([1, 'doc:1'])

@skip(msan=True, no_json=True)
def testDocNoFullSchema(env):
    # Test NOCONTENT
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t1', 'TEXT', '$.t2', 'TEXT')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t1":"riceratops"}')
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([0])
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([1, 'doc:1'])

@skip(msan=True, no_json=True)
def testReturnRoot(env):
    # Test NOCONTENT
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"foo"}')
    env.expect('ft.search', 'idx', 'foo', 'RETURN', '1', '$').equal([1, 'doc:1', ['$', '{"t":"foo"}']])

@skip(msan=True, no_json=True)
def testNonEnglish(env):
    # Test json in non-English languages
    env.cmd('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 'labelT', 'TEXT', '$.n', 'AS',
                        'labelN', 'NUMERIC')
    japanese_value_1 = 'ドラゴン'
    japanese_doc_value_raw = r'{"t":"' + japanese_value_1 + r'","n":5}'
    japanese_doc_value = [ json.loads(japanese_doc_value_raw) ]

    env.expect('json.set', 'doc:4', '$', japanese_doc_value_raw).ok()
    env.assertEqual(json.loads(env.cmd('json.get', 'doc:4', '$')), japanese_doc_value)
    env.assertEqual(json.loads(env.cmd('json.get', 'doc:4', '.')), json.loads(japanese_doc_value_raw))
    env.expect('json.get', 'doc:4', '$.t').equal('["' + japanese_value_1 + '"]')
    env.expect('json.get', 'doc:4', '.t').equal('"' + japanese_value_1 + '"')

    chinese_value_1_raw = r'{"t":"踪迹","n":5}'
    chinese_value_1 = [ json.loads(chinese_value_1_raw)]
    env.expect('json.set', 'doc:5', '$', chinese_value_1_raw).ok()
    env.assertEqual(json.loads(env.cmd('json.get', 'doc:5', '$')), chinese_value_1)
    env.assertEqual(json.loads(env.cmd('json.get', 'doc:5', '.')), json.loads(chinese_value_1_raw))

    env.expect('ft.search', 'idx1', '*', 'RETURN', '3', '$.t', 'AS', 'MyReturnLabel') \
        .equal([2,
                'doc:4', ['MyReturnLabel', 'ドラゴン'],
                'doc:5', ['MyReturnLabel', '踪迹']])

@skip(msan=True, no_json=True)
def testSet(env):
    # JSON.SET (either set the entire key or a sub-value)
    # Can also do multiple changes/side-effects, such as converting an object to a scalar
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"ReJSON"}')

    res = [1, 'doc:1', ['$', '{"t":"ReJSON"}']]
    env.expect('ft.search', 'idx', 'rejson').equal(res)
    env.expect('ft.search', 'idx', 'ReJSON').equal(res)
    env.expect('ft.search', 'idx', 're*').equal(res)
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([1, 'doc:1'])

@skip(msan=True, no_json=True)
def testMSet(env):
    # JSON.MSET (either set the entire keys or a sub-value of the keys)
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT', '$.details.a', 'AS', 'a', 'NUMERIC')

    env.cmd('JSON.MSET', 'doc:1', '$', r'{"t":"ReJSON", "details":{"a":1}}')
    res = [1, 'doc:1', ['$', '{"t":"ReJSON","details":{"a":1}}']]
    env.expect('ft.search', 'idx', 'ReJSON').equal(res)

    env.cmd('JSON.MSET', 'doc:1', '$.details.a', r'8', 'doc:1', '$.t', r'"newReJSON"')
    res = [1, 'doc:1', ['$', '{"t":"newReJSON","details":{"a":8}}']]
    env.expect('ft.search', 'idx', '@a:[7 9]').equal(res)

@skip(msan=True, no_json=True)
def testMerge(env):
    # JSON.MERGE
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT', '$.details.a', 'AS', 'a', 'NUMERIC')

    env.cmd('JSON.MERGE', 'doc:1', '$', r'{"t":"ReJSON","details":{"a":1}}')
    res = [1, 'doc:1', ['$', '{"t":"ReJSON","details":{"a":1}}']]
    env.expect('ft.search', 'idx', 'ReJSON').equal(res)

    env.cmd('JSON.MERGE', 'doc:1', '$', r'{"t":"newReJSON","details":{"a":8,"b":3}}')
    res = [1, 'doc:1', ['$', '{"t":"newReJSON","details":{"a":8,"b":3}}']]
    env.expect('ft.search', 'idx', '@a:[7 9]').equal(res)

@skip(msan=True, no_json=True)
def testDel(env):
    conn = getConnectionByEnv(env)

    # JSON.DEL and JSON.FORGET
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT')
    conn.execute_command('JSON.SET', 'doc:1', '$', r'{"t":"ReJSON"}')
    conn.execute_command('JSON.SET', 'doc:2', '$', r'{"t":"RediSearch"}')
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([2, 'doc:1', 'doc:2'])
    res = conn.execute_command('JSON.DEL', 'doc:2', '$.t')
    env.assertEqual(res, 1)
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([1, 'doc:1'])
    res = conn.execute_command('JSON.FORGET', 'doc:1', '$.t')
    env.assertEqual(res, 1)
    env.expect('ft.search', 'idx', 're*', 'NOCONTENT').equal([0])

@skip(msan=True, no_json=True)
def testToggle(env):
    # JSON.TOGGLE
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.boolT', 'AS', 'boolT', 'TAG').ok()
    env.expect('JSON.SET', 'doc:1', '$', r'{"boolT":false}').ok()
    env.expect('ft.search', 'idx', '*').equal([1, 'doc:1', ['$', '{"boolT":false}']])
    env.expect('JSON.TOGGLE','doc:1','$.boolT').equal([1])
    env.expect('ft.search', 'idx', '*').equal([1, 'doc:1', ['$', '{"boolT":true}']])

@skip(msan=True, no_json=True)
def testStrappend(env):
    # JSON.STRAPPEND

    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"Redis"}')
    env.expect('json.get', 'doc:1', '$').equal('[{"t":"Redis"}]')
    env.expect('ft.search', 'idx', '*').equal([1, 'doc:1', ['$', '{"t":"Redis"}']])
    env.expect('ft.search', 'idx', 'Redis').equal([1, 'doc:1', ['$', '{"t":"Redis"}']])
    env.cmd('JSON.STRAPPEND', 'doc:1', '.t', '"Labs"')
    env.expect('json.get', 'doc:1', '$').equal('[{"t":"RedisLabs"}]')
    env.expect('ft.search', 'idx', '*').equal([1, 'doc:1', ['$', '{"t":"RedisLabs"}']])
    env.expect('ft.search', 'idx', 'RedisLabs').equal([1, 'doc:1', ['$', '{"t":"RedisLabs"}']])
    env.expect('ft.search', 'idx', 'Redis').equal([0])

@skip(msan=True, no_json=True)
def testArrayCommands(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON',
                        'SCHEMA', '$.tag[*]', 'AS', 'tag', 'TAG')

    env.assertOk(conn.execute_command('JSON.SET', 'doc:1', '$', '{"tag":["foo"]}'))
    env.assertEqual(conn.execute_command('JSON.ARRAPPEND', 'doc:1', '$.tag', '"bar"'), [2])
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag[*]'), '["foo","bar"]')
    env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.tag'), [2])
    res = [1, 'doc:1', ['$', '{"tag":["foo","bar"]}']]
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{bar}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal([0])

    # use JSON.ARRINSERT
    env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.tag', '2', '"baz"'), [3])
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag[*]'), '["foo","bar","baz"]')
    env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.tag'), [3])
    res = [1, 'doc:1', ['$', '{"tag":["foo","bar","baz"]}']]
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{bar}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal(res)

    # use JSON.ARRPOP
    env.assertEqual(conn.execute_command('JSON.ARRPOP', 'doc:1', '$.tag', '1'), ['"bar"'])
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag[*]'), '["foo","baz"]')
    env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.tag'), [2])
    res = [1, 'doc:1', ['$', '{"tag":["foo","baz"]}']]
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{bar}').equal([0])
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal(res)

    # use JSON.ARRTRIM
    env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.tag', '0', '"1"'), [3])
    env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.tag', '0', '"2"'), [4])
    env.assertEqual(conn.execute_command('JSON.ARRAPPEND', 'doc:1', '$.tag', '"3"', '"4"'), [6])
    env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.tag'), [6])

    env.assertEqual(conn.execute_command('JSON.ARRTRIM', 'doc:1', '$.tag', '2', '3'), [2])
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag[*]'), '["foo","baz"]')
    env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.tag'), [2])
    env.expect('FT.SEARCH', 'idx', '@tag:{1}').equal([0])
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal(res)

@skip(msan=True, no_json=True)
def testArrayCommands_withVector(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    dim = 2

    for data_type in ['FLOAT32', 'FLOAT16']:
        for algo in VECSIM_ALGOS:
            conn.execute_command('FT.CREATE', 'idx', 'ON', 'JSON',
                                'SCHEMA', '$.v', 'AS', 'vec', 'VECTOR', algo, '6', 'TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2')

            env.assertOk(conn.execute_command('JSON.SET', 'doc:1', '$', '{"v":[1]}'))
            env.assertEqual(conn.execute_command('JSON.ARRAPPEND', 'doc:1', '$.v', '2'), [2])
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v'), '[[1,2]]')
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[1,2]')
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [2])
            res = [1, 'doc:1', ['$', '{"v":[1,2]}']]
            waitForIndex(env, 'idx')
            env.expect('FT.SEARCH', 'idx', '*').equal(res)
            query_vec = create_np_array_typed([1]*dim, data_type)
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal(res)

            # use JSON.ARRINSERT
            env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.v', '2', '3'), [3])
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[1,2,3]')
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [3])
            waitForIndex(env, 'idx')
            # Index should be empty as the vector length doesn't match the dimension of the field.
            env.expect('FT.SEARCH', 'idx', '*').equal([0])
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal([0])

            # use JSON.ARRPOP
            env.assertEqual(conn.execute_command('JSON.ARRPOP', 'doc:1', '$.v', '1'), ['2'])
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[1,3]')
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [2])
            res = [1, 'doc:1', ['$', '{"v":[1,3]}']]
            waitForIndex(env, 'idx')
            # Index should have one doc as the vector length now matches the dimension of the field.
            env.expect('FT.SEARCH', 'idx', '*').equal(res)
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal(res)

            # use JSON.ARRTRIM
            env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.v', '0', '"a"'), [3])
            env.assertEqual(conn.execute_command('JSON.ARRINSERT', 'doc:1', '$.v', '0', '"b"'), [4])
            env.assertEqual(conn.execute_command('JSON.ARRAPPEND', 'doc:1', '$.v', '"c"', '"d"'), [6])
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [6])
            waitForIndex(env, 'idx')
            # Index should be empty again as the vector length doesn't match the dimension of the field.
            env.expect('FT.SEARCH', 'idx', '*').equal([0])
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal([0])

            env.assertEqual(conn.execute_command('JSON.ARRTRIM', 'doc:1', '$.v', '2', '3'), [2])
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[1,3]')
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [2])
            waitForIndex(env, 'idx')
            # Index should have one doc again as the vector length now matches the dimension of the field.
            env.expect('FT.SEARCH', 'idx', '*').equal(res)
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal(res)

            env.assertEqual(conn.execute_command('JSON.NUMINCRBY', 'doc:1', '$.v[0]', '1'), '[2]')
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[2,3]')
            env.assertEqual(conn.execute_command('JSON.ARRLEN', 'doc:1', '$.v'), [2])
            res = [1, 'doc:1', ['$', '{"v":[2,3]}']]
            waitForIndex(env, 'idx')
            # Index should have one doc, and its vector should be updated.
            env.expect('FT.SEARCH', 'idx', '*').equal(res)
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal(res)

            env.assertEqual(conn.execute_command('JSON.SET', 'doc:1', '$.v[1]', 'true'), 'OK')
            env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.v[*]'), '[2,true]')
            waitForIndex(env, 'idx')
            # Index should be empty as some of the vector's elements are not numeric.
            env.expect('FT.SEARCH', 'idx', '*').equal([0])
            env.expect('FT.SEARCH', 'idx', '*=>[KNN 1 @vec $B]', 'PARAMS', '2', 'B', query_vec.tobytes(), 'RETURN', '1', '$').equal([0])

            conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

def _assert_reindexed(env, key, previous_id, write):
    """Asserts that `write` reindexed `key` and returns its new internal id. JSON notifications
    carry no change set, so every handled JSON write takes the full-reindex path and gets a new id
    (see get_internal_id). An unchanged id means the write's keyspace notification never reached
    the indexer, whatever the queries return."""
    current_id = get_internal_id(env, key)
    env.assertGreater(current_id, previous_id, message=f'{write} did not reindex {key}')
    return current_id

def _knn_query(field, *vector):
    """Returns the FT.SEARCH args for a KNN 1 query on `field` from `vector`, returning only the
    score."""
    blob = create_np_array_typed(list(vector), 'FLOAT32').tobytes()
    return ('FT.SEARCH', 'idx', f'*=>[KNN 1 @{field} $b AS score]', 'PARAMS', '2', 'b', blob,
            'RETURN', '1', 'score', 'DIALECT', '2')

@skip(cluster=True, msan=True, no_json=True)
def testNumpowby(env):
    """JSON.NUMPOWBY emits `json.numpowby`, which must reindex the document like the other JSON
    write events, so NUMERIC and VECTOR queries see the new value."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC',
               '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    env.expect('JSON.SET', 'doc:1', '$', r'{"n":2,"vec":[2,3]}').ok()
    doc_id = get_internal_id(env, 'doc:1')

    env.expect('JSON.NUMPOWBY', 'doc:1', '$.n', '2').equal('[4]')
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'JSON.NUMPOWBY $.n')
    env.expect('FT.SEARCH', 'idx', '@n:[4 4]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@n:[2 2]', 'NOCONTENT').equal([0])

    env.expect('JSON.NUMPOWBY', 'doc:1', '$.vec[0]', '2').equal('[4]')
    env.expect('JSON.GET', 'doc:1', '$.vec').equal('[[4,3]]')
    _assert_reindexed(env, 'doc:1', doc_id, 'JSON.NUMPOWBY $.vec[0]')
    # Distance 0 from [4, 3]: the index holds the new vector, not [2, 3].
    env.expect(*_knn_query('vec', 4, 3)).equal([1, 'doc:1', ['score', '0']])

def _skip_without_json_copy(env):
    """Older RedisJSON builds have no JSON.COPY. `binary_has_command` cannot answer for a module
    command, so ask the running server. Not through `COMMAND`: redis-py parses every `COMMAND`
    reply as `COMMAND INFO` and fails on the others. Called with no arguments, an existing
    command fails on arity, a missing one as unknown."""
    try:
        env.cmd('JSON.COPY')
    except redis_exceptions.ResponseError as e:
        if 'unknown command' in str(e).lower():
            env.skip()

@skip(cluster=True, msan=True, no_json=True)
def testCopy(env):
    """JSON.COPY emits `json.copy` on the destination key, which must reindex it like the other
    JSON write events: the copied TAG and NUMERIC values match and the overwritten ones stop
    matching, a destination key the copy creates under the prefix is indexed, and a copy within
    one key reindexes that key."""
    _skip_without_json_copy(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', '1', 'doc:', 'SCHEMA',
               '$.name', 'AS', 'name', 'TAG', '$.n', 'AS', 'n', 'NUMERIC').ok()
    env.expect('JSON.SET', 'doc:1', '$', r'{"name":"old","alt":"same","n":1}').ok()
    # Outside the prefix, so the source is never a document itself.
    env.expect('JSON.SET', 'src', '$', r'{"name":"new","n":99}').ok()
    doc_id = get_internal_id(env, 'doc:1')

    env.cmd('JSON.COPY', 'src', '$.name', 'doc:1', '$.name')
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'JSON.COPY $.name')
    env.expect('FT.SEARCH', 'idx', '@name:{new}', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@name:{old}', 'NOCONTENT').equal([0])

    env.cmd('JSON.COPY', 'src', '$.n', 'doc:1', '$.n')
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'JSON.COPY $.n')
    env.expect('FT.SEARCH', 'idx', '@n:[99 99]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@n:[1 1]', 'NOCONTENT').equal([0])

    env.cmd('JSON.COPY', 'doc:1', '$.alt', 'doc:1', '$.name')
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'same-key JSON.COPY')
    env.expect('FT.SEARCH', 'idx', '@name:{same}', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@name:{new}', 'NOCONTENT').equal([0])

    # NX on an existing path writes nothing, so RedisJSON sends no event and the document keeps
    # both its value and its internal id.
    env.cmd('JSON.COPY', 'src', '$.name', 'doc:1', '$.name', 'NX')
    env.expect('JSON.GET', 'doc:1', '$.name').equal('["same"]')
    env.assertEqual(get_internal_id(env, 'doc:1'), doc_id,
                    message='a JSON.COPY that wrote nothing reindexed doc:1')

    env.cmd('JSON.COPY', 'src', '$', 'doc:2', '$', 'NX')
    env.assertEqual(index_info(env, 'idx')['num_docs'], 2)
    env.expect('FT.SEARCH', 'idx', '@name:{new}', 'NOCONTENT').equal([1, 'doc:2'])

_JSON_WRITES_DOC = r'{"n":2,"s":"a","b":true,"arr":[1,2,3]}'

# One call per RedisJSON write command, keyed by the name the server lists it under. Each call
# must change `_JSON_WRITES_DOC`: a write that changes nothing may send no event.
_JSON_WRITES = {
    'json.set':       ('JSON.SET', 'doc:1', '$.n', '3'),
    'json.merge':     ('JSON.MERGE', 'doc:1', '$', '{"n":3}'),
    'json.mset':      ('JSON.MSET', 'doc:1', '$.n', '3'),
    'json.del':       ('JSON.DEL', 'doc:1', '$.s'),
    'json.forget':    ('JSON.FORGET', 'doc:1', '$.s'),
    'json.numincrby': ('JSON.NUMINCRBY', 'doc:1', '$.n', '1'),
    'json.nummultby': ('JSON.NUMMULTBY', 'doc:1', '$.n', '2'),
    'json.numpowby':  ('JSON.NUMPOWBY', 'doc:1', '$.n', '2'),
    'json.toggle':    ('JSON.TOGGLE', 'doc:1', '$.b'),
    'json.strappend': ('JSON.STRAPPEND', 'doc:1', '$.s', '"x"'),
    'json.arrappend': ('JSON.ARRAPPEND', 'doc:1', '$.arr', '4'),
    'json.arrinsert': ('JSON.ARRINSERT', 'doc:1', '$.arr', '0', '0'),
    'json.arrpop':    ('JSON.ARRPOP', 'doc:1', '$.arr'),
    'json.arrtrim':   ('JSON.ARRTRIM', 'doc:1', '$.arr', '0', '0'),
    'json.clear':     ('JSON.CLEAR', 'doc:1', '$.arr'),
    'json.copy':      ('JSON.COPY', 'doc:1', '$.n', 'doc:1', '$.m'),
}

@skip(cluster=True, msan=True, no_json=True)
def testEveryJsonWriteReindexes(env):
    """Every RedisJSON write command must reindex the document. One whose event is missing from
    the notification handler is dropped silently and leaves every index over the key stale. The
    commands come from the server's `@write` category, so a write command RedisJSON adds later
    fails here until it has a row in `_JSON_WRITES`, which then checks that it reindexes. Rows
    the server lacks belong to newer RedisJSON builds and are not run."""
    writes = sorted(c for c in env.cmd('ACL', 'CAT', 'write') if c.startswith('json.'))
    # A module command is in `@write` only if the module declares it, so a RedisJSON build
    # that declares no ACL categories would leave nothing to check.
    env.assertContains('json.set', writes, message='RedisJSON declares no @write commands')
    env.assertEqual([c for c in writes if c not in _JSON_WRITES], [],
                    message='RedisJSON write commands with no row in _JSON_WRITES')
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC').ok()
    for command in writes:
        if command not in _JSON_WRITES:
            continue
        env.expect('JSON.SET', 'doc:1', '$', _JSON_WRITES_DOC).ok()
        doc_id = get_internal_id(env, 'doc:1')
        env.cmd(*_JSON_WRITES[command])
        _assert_reindexed(env, 'doc:1', doc_id, command)

@skip(cluster=True, msan=True, no_json=True)
def testClear(env):
    """JSON.CLEAR emits `json.clear`, which must reindex the document like the other JSON write
    events. It resets a number to 0, so the NUMERIC field matches 0 instead of the old value, and
    it empties an array, so the TAG and multi-value VECTOR fields over it no longer match."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC',
               '$.tags[*]', 'AS', 'tags', 'TAG',
               '$.vecs[*]', 'AS', 'vecs', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2',
               'DISTANCE_METRIC', 'L2').ok()
    env.expect('JSON.SET', 'doc:1', '$', r'{"n":5,"tags":["a"],"vecs":[[2,3]]}').ok()
    env.expect('FT.SEARCH', 'idx', '@tags:{a}', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect(*_knn_query('vecs', 2, 3)).equal([1, 'doc:1', ['score', '0']])
    doc_id = get_internal_id(env, 'doc:1')

    env.expect('JSON.CLEAR', 'doc:1', '$.n').equal(1)
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'JSON.CLEAR $.n')
    env.expect('FT.SEARCH', 'idx', '@n:[0 0]', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@n:[5 5]', 'NOCONTENT').equal([0])

    env.expect('JSON.CLEAR', 'doc:1', '$.tags').equal(1)
    doc_id = _assert_reindexed(env, 'doc:1', doc_id, 'JSON.CLEAR $.tags')
    env.expect('FT.SEARCH', 'idx', '@tags:{a}', 'NOCONTENT').equal([0])

    env.expect('JSON.CLEAR', 'doc:1', '$.vecs').equal(1)
    _assert_reindexed(env, 'doc:1', doc_id, 'JSON.CLEAR $.vecs')
    env.expect(*_knn_query('vecs', 2, 3)).equal([0])

@skip(cluster=True, msan=True, no_json=True)
def testClearRoot(env):
    """JSON.CLEAR on the root turns the document into `{}`. The `json.clear` reindex must drop
    every old value, including the SORTABLE copies. `{}` has no `$.n`, so nothing matches 0 either.
    The key still exists and matches the index's rules, so it stays indexed, with no field values
    and no sort vector."""
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.name', 'AS', 'name', 'TEXT', 'SORTABLE', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE').ok()
    env.expect('JSON.SET', 'doc:1', '$', r'{"name":"hello","n":5}').ok()
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'idx', '@n:[5 5]', 'NOCONTENT').equal([1, 'doc:1'])
    # SORTBY reads @n from the sort vector, not from the document.
    env.expect('FT.AGGREGATE', 'idx', '*', 'SORTBY', '2', '@n', 'ASC').equal([1, ['n', '5']])
    doc_id = get_internal_id(env, 'doc:1')

    env.expect('JSON.CLEAR', 'doc:1', '$').equal(1)
    env.expect('JSON.GET', 'doc:1', '$').equal('[{}]')
    _assert_reindexed(env, 'doc:1', doc_id, 'JSON.CLEAR $')
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '@n:[5 5]', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '@n:[0 0]', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '*', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.AGGREGATE', 'idx', '*', 'SORTBY', '2', '@n', 'ASC').equal([1, []])

@skip(msan=True, no_json=True)
def testRootValues(env):
    # Search all JSON types as a top-level element
    # FIXME:
    pass

@skip(msan=True, no_json=True)
def testAsTag(env):
    res = env.cmd('FT.CREATE', 'idx', 'ON', 'JSON',
                              'SCHEMA', '$.tag', 'AS', 'tag', 'TAG', 'SEPARATOR', ',')

    env.expect('JSON.SET', 'doc:1', '$', '{"tag":"foo,bar,baz"}').ok()

    env.expect('JSON.GET', 'doc:1', '$').equal('[{"tag":"foo,bar,baz"}]')
    env.expect('JSON.GET', 'doc:1', '$.tag').equal('["foo,bar,baz"]')

    res = [1, 'doc:1', ['$', '{"tag":"foo,bar,baz"}']]
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{bar}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal(res)

    env.expect('FT.SEARCH', 'idx', '@tag:{foo\\,bar\\,baz}').equal([0])

@skip(msan=True, no_json=True)
def testMultiValueTag(env):
    conn = getConnectionByEnv(env)

    # Index with Tag for array with multi-values
    res = env.cmd('FT.CREATE', 'idx', 'ON', 'JSON',
                              'SCHEMA', '$.tag[*]', 'AS', 'tag', 'TAG', 'SEPARATOR', ',')

    # multivalue without a separator
    #
    env.assertOk(conn.execute_command('JSON.SET', 'doc:1', '$', '{"tag":["foo", "bar", "baz"]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc:2', '$', '{"tag":["foo, bar", "baz"]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc:3', '$', '{"tag":["foo, bar, baz"]}'))

    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$'), '[{"tag":["foo","bar","baz"]}]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag'), '[["foo","bar","baz"]]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag[*]'), '["foo","bar","baz"]')

    env.assertEqual(conn.execute_command('JSON.GET', 'doc:2', '$'), '[{"tag":["foo, bar","baz"]}]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:2', '$.tag'), '[["foo, bar","baz"]]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:2', '$.tag[*]'), '["foo, bar","baz"]')

    env.assertEqual(conn.execute_command('JSON.GET', 'doc:3', '$'), '[{"tag":["foo, bar, baz"]}]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:3', '$.tag'), '[["foo, bar, baz"]]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:3', '$.tag[*]'), '["foo, bar, baz"]')

    res = [3, 'doc:1', ['$', '{"tag":["foo","bar","baz"]}'],
               'doc:2', ['$', '{"tag":["foo, bar","baz"]}'],
               'doc:3', ['$', '{"tag":["foo, bar, baz"]}']]
    env.expect('FT.SEARCH', 'idx', '@tag:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{bar}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{baz}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@tag:{foo/,bar/,baz}').equal([0])

@skip(msan=True, no_json=True)
def testMultiValueTag_Recursive_Decent(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON',
                        'SCHEMA', '$..name', 'AS', 'name', 'TAG')
    conn.execute_command('JSON.SET', 'doc:1', '$', '{"name":"foo", "in" : {"name":"bar"}}')

    res = [1, 'doc:1', ['$', '{"name":"foo","in":{"name":"bar"}}']]
    env.expect('FT.SEARCH', 'idx', '@name:{foo}').equal(res)
    env.expect('FT.SEARCH', 'idx', '@name:{bar}').equal(res)

@skip(msan=True, no_json=True)
def testMultiValueErrors(env):
    # Multi-value is unsupported with the following
    env.cmd('FT.CREATE', 'idxvector', 'ON', 'JSON',
                        'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '3','DISTANCE_METRIC', 'L2')

    env.expect('JSON.SET', 'doc:1', '$', '{"text":["foo, bar","baz"],                       \
                                           "num":[1,2,3,3.14],                              \
                                           "vec":[[1],[2,3],[3.14]],                              \
                                           "geo":["1.234, 4.321", "0.123, 3.210"]}').ok()

    # test non-tag non-text indexes fail to index multivalue
    indexes = ['idxvector']
    for index in indexes:
        res_actual = env.cmd('FT.INFO', index)
        res_actual = {res_actual[i]: res_actual[i + 1] for i in range(0, len(res_actual), 2)}
        env.assertEqual(str(res_actual['hash_indexing_failures']), '1')

def add_values(env, number_of_iterations=1):
    res = env.cmd('FT.CREATE', 'games', 'ON', 'JSON',
                              'SCHEMA', '$.title', 'TEXT', 'SORTABLE',
                              '$.brand', 'TEXT', 'NOSTEM', 'SORTABLE',
                              )  # ,'$.description', 'AS', 'description', 'TEXT', 'price', 'NUMERIC',
    # 'categories', 'TAG')

    conn = getConnectionByEnv(env)
    for i in range(number_of_iterations):
        fp = bz2.BZ2File(GAMES_JSON, 'r')
        for line in fp:
            obj = json.loads(line)
            id = obj['asin'] + (str(i) if i > 0 else '')
            del obj['asin']
            b = obj.get('brand')
            obj['brand'] = str(b) if b else ""
            # FIXME: When NUMERIC is restored, restore 'price'
            del obj['price']
            # obj['price'] = obj.get('price') or 0
            str_val = json.dumps(obj)
            cmd = ['JSON.SET', id, '$', str_val]
            conn.execute_command(*cmd)
        fp.close()

@skip(msan=True, no_json=True)
def testAggregate(env):
    add_values(env)

    cmd = ['ft.aggregate', 'games', '*',
           'GROUPBY', '1', '@$.brand',
           'REDUCE', 'count', '0', 'AS', 'count',
           'SORTBY', 2, '@count', 'desc',
           'LIMIT', '0', '5'
           ]
    env.expect(*cmd).equal([292, ['$.brand', '', 'count', '1518'],
                                  ['$.brand', 'Mad Catz', 'count', '43'],
                                  ['$.brand', 'Generic', 'count', '40'],
                                  ['$.brand', 'SteelSeries', 'count', '37'],
                                  ['$.brand', 'Logitech', 'count', '35']])
    # FIXME: Test FT.AGGREGATE params - or alternatively reuse test_aggregate.py to also run on json content

@skip(msan=True, no_json=True)
def testDemo(env):
    conn = getConnectionByEnv(env)

    # Set a value before index is defined
    tlv = r'{"iata":"TLV","name":"Ben Gurion International Airport","location":"34.8866997,32.01139832"}'
    sfo = r'{"iata":"SFO","name":"San Francisco International Airport","location":"-122.375,37.6189995"}'
    tlv_doc = [1, 'A:TLV', ['$', json.loads(tlv)]]
    sfo_doc = [1, 'A:SFO', ['$', json.loads(sfo)]]

    conn.execute_command('json.set', 'A:TLV', '$', tlv)
    conn.execute_command('json.set', 'A:SFO', '$', sfo)

    env.expect('FT.CREATE airports ON JSON SCHEMA $.iata AS iata TAG                          \
                                                  $.iata AS iata_txt TEXT NOSTEM              \
                                                  $.name AS name TEXT NOSTEM PHONETIC dm:en   \
                                                  $.location AS location GEO').ok()

    conn.execute_command('json.set', 'A:TLV', '$', tlv)
    conn.execute_command('json.set', 'A:SFO', '$', sfo)

    info = env.cmd('FT.INFO airports')
    env.assertEqual(slice_at(info, 'index_name')[0], 'airports')
    env.assertEqual(slice_at(slice_at(info, 'index_definition')[0], 'key_type')[0], 'JSON')
    env.assertEqual(slice_at(info, 'attributes')[0],
        [['identifier', '$.iata', 'attribute', 'iata', 'type', 'TAG', 'SEPARATOR', ''],
         ['identifier', '$.iata', 'attribute', 'iata_txt', 'type', 'TEXT', 'WEIGHT', '1', 'NOSTEM'],
         ['identifier', '$.name', 'attribute', 'name', 'type', 'TEXT', 'WEIGHT', '1', 'NOSTEM'],
         ['identifier', '$.location', 'attribute', 'location', 'type', 'GEO']])
    env.assertEqual(int(slice_at(info, 'num_docs')[0]), 2)

    res = env.cmd('FT.SEARCH', 'airports', 'TLV')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, tlv_doc)

    res = env.cmd('FT.SEARCH', 'airports', 'TL*')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, tlv_doc)

    res = env.cmd('FT.SEARCH', 'airports', 'sen frensysclo')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, sfo_doc)

    res = env.cmd('FT.SEARCH', 'airports', '@location:[-122.41 37.77 100 km]')
    res[2][1] = json.loads(res[2][1])
    env.assertEqual(res, sfo_doc)

    env.expect('FT.SEARCH', 'airports', 'sfo', 'RETURN', '1', '$.name') \
        .equal([1, 'A:SFO', ['$.name', 'San Francisco International Airport']])

    expected_res = [1, ['iata', 'SFO', '$', '{"iata":"SFO","name":"San Francisco International Airport","location":"-122.375,37.6189995"}']]
    res = env.cmd('FT.AGGREGATE', 'airports', 'sfo', 'LOAD', '1', '$', 'SORTBY', '1', '@iata')
    env.assertEqual(toSortedFlatList(res), toSortedFlatList(expected_res))

    res =env.cmd('FT.AGGREGATE', 'airports', 'sfo', 'SORTBY', '1', '@iata', 'LOAD', '1', '$')
    env.assertEqual(toSortedFlatList(res), toSortedFlatList(expected_res))

@skip(cluster=True, no_json=True, asan=True)
def test_JSON_RDB_load_fail_without_JSON_module(env: Env):
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT').ok()
    env.stop() # Save state to RDB
    env.assertEqual(len(env.envRunner.modulePath), len(env.envRunner.moduleArgs))
    env.envRunner.modulePath.pop() # Assumes Search module is the first and JSON module is the second
    env.envRunner.moduleArgs.pop()
    env.envRunner.masterCmdArgs = env.envRunner.createCmdArgs('master')
    # Restart without JSON module. Attempt to load RDB - should fail.
    # RLTest may or may not fail to start the server with an exception.
    # Use a large startup grace period so the server has time to abort during
    # RDB load before RLTest's readiness probe races with the abort.
    env.envRunner.startupGraceSecs = 1
    try:
        env.start()
    except Exception as e:
        expected_msg = 'Redis server is dead'
        env.assertContains(expected_msg, str(e))
        if expected_msg not in str(e):
            raise e
    finally:
        env.assertFalse(env.isUp()) # Server is down with no assertion error (MOD-7587)

@skip(msan=True, no_json=True)
def testIndexSeparation(env):
    # Test results from different indexes do not mix (either JSON with JSON and JSON with HASH)
    env.expect('HSET', 'hash:1', 't', 'telmatosaurus', 'n', '9', 'f', '9.72').equal(3)
    env.cmd('FT.CREATE', 'idxHash', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC', 'f', 'NUMERIC')
    waitForIndex(env, 'idxHash')
    env.cmd('FT.CREATE', 'idxJson', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT', '$.flt', 'NUMERIC')
    waitForIndex(env, 'idxJson')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","t2":"telmatosaurus","n":9072,"flt":97.2}')
    env.cmd('FT.CREATE', 'idxJson2', 'ON', 'JSON', 'SCHEMA', '$.t2', 'TEXT', '$.flt', 'NUMERIC')
    waitForIndex(env, 'idxJson2')

    # FIXME: Probably a bug where HASH key is found when searching a JSON index
    env.expect('FT.SEARCH', 'idxJson', '*', 'RETURN', '3', '$.t', 'AS', 'txt').equal(
        [1, 'doc:1', ['txt', 'riceratops']])
    env.expect('FT.SEARCH', 'idxJson2', '*', 'RETURN', '3', '$.t2', 'AS', 'txt').equal(
        [1, 'doc:1', ['txt', 'telmatosaurus']])
    env.expect('FT.SEARCH', 'idxHash', '*', 'RETURN', '3', 't', 'AS', 'txt').equal(
        [1, 'hash:1', ['txt', 'telmatosaurus']])

@skip(msan=True, no_json=True)
def testMapProjectionAsToSchemaAs(env):
    # Test that label defined in the schema can be used in the search query
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 'labelT', 'TEXT', '$.flt', 'AS',
                        'labelFlt', 'NUMERIC')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","n":"9072","flt":97.2}')

    env.expect('FT.SEARCH', 'idx', '*', 'RETURN', '1', 'labelT').equal(
        [1, 'doc:1', ['labelT', 'riceratops']])  # use $.t value

@skip(msan=True, no_json=True)
def testAsProjection(env):
    # Test RETURN and LOAD with label/alias from schema
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT', '$.flt', 'NUMERIC')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","n":"9072","flt":97.2, "sub":{"t":"rex"}}')

    # Test RETURN with label from schema
    env.expect('FT.SEARCH', 'idx', '*', 'RETURN', '3', '$.t', 'AS', 'txt').equal([1, 'doc:1', ['txt', 'riceratops']])
    # Test LOAD with label from schema
    env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', '3', '@$.t', 'AS', 'txt').equal([1, ['txt', 'riceratops']])

    # Test RETURN with label not from schema
    env.expect('FT.SEARCH', 'idx', '*', 'RETURN', '3', '$.n', 'AS', 'num').equal([1, 'doc:1', ['num', '9072']])
    # FIXME:: enable next line - why not found?
    #env.expect('FT.SEARCH', 'idx', '907*', 'RETURN', '3', '$.n', 'AS', 'num').equal([1, 'doc:1', ['num', '"9072"']])

    # Test LOAD with label not from schema
    env.expect('FT.AGGREGATE', 'idx', '*', 'LOAD', '6', '@$.n', 'AS', 'num', '$.sub.t', 'AS', 'subt').equal(
        [1, ['num', '9072', 'subt', 'rex']])
    # FIXME:: enable next line - why not found?
    # env.expect('FT.AGGREGATE', 'idx', '907*', 'LOAD', '3', '@$.n', 'AS', 'num').equal([1, ['num', '"9072"']])

    # TODO: Search for numeric field 'flt'

@skip(msan=True, no_json=True)
def testAsProjectionRedefinedLabel(env):
    conn = getConnectionByEnv(env)

    # Test redefining projection 'AS' label in query params RETURN and LOAD
    # FIXME: Should we fail SEARCH/AGGREGATE command with RETURN/LOAD alias duplication
    # (as with FT.CREATE)
    # BTW, iN SQLite, it is allowed, e.g., SELECT F1 AS Label1, F2 AS Label1 FROM doc;
    # (different values for fields F1 and F2 were retrieved with the same label Label1)

    # FIXME: Handle Numeric - In the following line, change '$.n' to: 'AS', 'labelN', 'NUMERIC'
    env.cmd('FT.CREATE', 'idx2', 'ON', 'JSON', 'SCHEMA',
                        '$.t', 'AS', 'labelT', 'TEXT', '$.n', 'AS', 'labelN', 'TEXT')
    conn.execute_command('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","n":"9072"}')

    # Allow redefining a new label for a field which has a label in the schema
    env.expect('ft.search', 'idx2', '*', 'RETURN', '3', '$.t', 'AS', 'MyOnTheFlyReturnLabel').equal(
        [1, 'doc:1', ['MyOnTheFlyReturnLabel', 'riceratops']])
    env.expect('ft.aggregate', 'idx2', '*', 'LOAD', '3', '@$.t', 'AS', 'MyOnTheFlyReturnLabel').equal(
        [1, ['MyOnTheFlyReturnLabel', 'riceratops']])

    # Allow redefining a label with existing label found in another field in the schema
    env.expect('ft.search', 'idx2', '*', 'RETURN', '3', '$.t', 'AS', 'labelN').equal(
        [1, 'doc:1', ['labelN', 'riceratops']])
    env.expect('ft.aggregate', 'idx2', '*', 'LOAD', '3', '@$.t', 'AS', 'labelN').equal(
        [1, ['labelN', 'riceratops']])

    # (?) Allow redefining a label with existing label found in another field in the schema,
    # together with just a label from the schema
    env.expect('ft.search', 'idx2', '*', 'RETURN', '4', '$.n', 'AS', 'labelT', 'labelT').equal(
        [1, 'doc:1', ['labelT', '9072']])

    # TODO: re-enable this
    if False: # UNSTABLE_TEST
        env.expect('ft.aggregate', 'idx2', '*', 'LOAD', '4', '@$.n', 'AS', 'labelT', 'labelT').equal(
            [1, ['labelT', '"9072"', 'labelT', 'riceratops']])

    env.expect('ft.search', 'idx2', '*', 'RETURN', '4', '$.n', 'AS', 'labelT', 'labelN').equal(
        [1, 'doc:1', ['labelT', '9072', 'labelN', '9072']])
    env.expect('ft.aggregate', 'idx2', '*', 'LOAD', '4', '@$.n', 'AS', 'labelT', 'labelN').equal(
        [1, ['labelT', '9072', 'labelN', '9072']])

@skip(msan=True, no_json=True)
def testNumeric(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', "$.f", 'AS', 'f', 'NUMERIC')
    conn.execute_command('JSON.SET', 'doc:1', '$', r'{"n":9, "f":9.72}')
    env.expect('FT.SEARCH', 'idx', '*', 'RETURN', '3', '$.n', 'AS', 'int').equal([1, 'doc:1', ['int', '9']])
    env.expect('FT.SEARCH', 'idx', '@n:[0 10]', 'RETURN', '3', '$.n', 'AS', 'int').equal([1, 'doc:1', ['int', '9']])
    env.expect('FT.SEARCH', 'idx', '@f:[9.5 9.9]', 'RETURN', '1', 'f') \
        .equal([1, 'doc:1', ['f', '9.72']])
    env.expect('FT.SEARCH', 'idx', '@f:[9.5 9.9]', 'RETURN', '3', '$.f', 'AS', 'flt') \
        .equal([1, 'doc:1', ['flt', '9.72']])

@skip(no_json=True)
def testLanguage(env):
    conn = getConnectionByEnv(env)
    # TODO: Check stemming? e.g., trad is stem of traduzioni and tradurre ?
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'LANGUAGE_FIELD', '$.lang', 'SCHEMA', '$.t', 'TEXT')
    env.cmd('FT.CREATE', 'idx2', 'ON', 'JSON', 'LANGUAGE', 'Italian', 'SCHEMA', '$.domanda', 'TEXT')

    env.assertOk(conn.execute_command('JSON.SET', 'doc:1', '$', r'{"t":"traduzioni", "lang":"Italian"}'))
    env.expect('ft.search', 'idx', 'tradu*', 'RETURN', '1', '$.t' ).equal([1, 'doc:1', ['$.t', "traduzioni"]])

    env.assertOk(conn.execute_command('JSON.SET', 'doc:2', '$', r'{"domanda":"perché"}'))
    env.expect('ft.search', 'idx2', 'per*', 'RETURN', '1', '$.domanda' ).equal([1, 'doc:2', ['$.domanda', "perché"]])

@skip(msan=True, no_json=True)
def testDifferentType(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'hidx', 'ON', 'HASH', 'SCHEMA', '$.t', 'TEXT')
    env.cmd('FT.CREATE', 'jidx', 'ON', 'JSON', 'SCHEMA', '$.t', 'TEXT')
    conn.execute_command('HSET', 'doc:1', '$.t', 'hello world')
    conn.execute_command('JSON.SET', 'doc:2', '$', r'{"t":"hello world"}')
    env.expect('FT.SEARCH', 'hidx', '*', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.SEARCH', 'jidx', '*', 'NOCONTENT').equal([1, 'doc:2'])

@skip(msan=True, no_json=True)
def test_WrongJsonType(env):
    # test all possible errors in processing a field
    # we test that all documents failed to index
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
        '$.object1', 'TEXT',
        '$.object2', 'TAG',
        '$.object3', 'NUMERIC',
        '$.object4', 'GEO',
        '$.object5', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',

        '$.array1', 'NUMERIC',
        '$.array2', 'GEO',
        '$.array3', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2', # wrong sub-types

        '$.numeric1', 'TEXT',
        '$.numeric2', 'TAG',
        '$.numeric3', 'GEO',
        '$.numeric4', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',

        '$.bool1', 'TEXT',
        '$.bool2', 'NUMERIC',
        '$.bool3', 'GEO',
        '$.bool4', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',

        '$.geo1', 'NUMERIC',
        '$.geo2', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',

        '$.text1', 'NUMERIC',
        '$.text2', 'GEO',
        '$.text3', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"object1":{"1":"foo", "2":"bar"}}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"object2":{"1":"foo", "2":"bar"}}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"object3":{"1":"foo", "2":"bar"}}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"object4":{"1":"foo", "2":"bar"}}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"object5":{"1":"foo", "2":"bar"}}'))

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"array1":["foo", "bar"]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"array2":["foo", "bar"]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"array3":["foo", "bar"]}'))

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"numeric1":3.141}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"numeric2":3.141}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"numeric3":3.141}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"numeric4":3.141}'))

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"bool1":true}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"bool2":true}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"bool3":true}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"bool4":true}'))

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"geo1":"1.23,2.34"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"geo2":"1.23,2.34"}'))

    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"text1":"foo"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"text2":"foo"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc', '$', '{"text3":"foo"}'))

    # no field was indexed
    env.expect('FT.SEARCH', 'idx', '*').equal([0])

    # check indexing failed on all field in schema
    res = index_info(env, 'idx')
    env.assertEqual(int(res['hash_indexing_failures']), len(res['attributes']))

@skip(msan=True, no_json=True)
def testTagNoSeparetor(env):
    conn = getConnectionByEnv(env)

    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
                            '$.tag1', 'AS', 'tag_list', 'TAG',
                            '$.tag2[*]', 'AS', 'tag_array', 'TAG')
    env.assertOk(conn.execute_command('JSON.SET', 'doc:1', '$', '{"tag1":"foo,bar,baz"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'doc:2', '$', '{"tag2":["foo","bar,baz"]}'))

    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$'), '[{"tag1":"foo,bar,baz"}]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:1', '$.tag1'), '["foo,bar,baz"]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:2', '$'), '[{"tag2":["foo","bar,baz"]}]')
    env.assertEqual(conn.execute_command('JSON.GET', 'doc:2', '$.tag2[*]'), '["foo","bar,baz"]')

    env.expect('FT.SEARCH', 'idx', '@tag_list:{foo\\,bar\\,baz}').equal([1, 'doc:1', ['$', '{"tag1":"foo,bar,baz"}']])
    env.expect('FT.SEARCH', 'idx', '@tag_array:{bar\\,baz}').equal([1, 'doc:2', ['$', '{"tag2":["foo","bar,baz"]}']])

@skip(msan=True, no_json=True)
def testMixedTagError(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA', '$.tag[*]', 'AS', 'tag', 'TAG')
    #field has a combination of a single tag, array and object
    env.assertOk(conn.execute_command('JSON.SET', 'doc1', '$', '{"tag":["good result",         \
                                                ["bad result"],         \
                                                {"another":"bad result"}]}'))
    env.expect('FT.SEARCH', 'idx1', '*').equal([0])

@skip(msan=True, no_json=True)
def testImplicitUNF(env):
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx_json', 'ON', 'JSON', 'SCHEMA',  \
        '$.a', 'AS', 'a', 'TEXT', 'SORTABLE',               \
        '$.b', 'AS', 'b', 'TEXT', 'SORTABLE', 'UNF',        \
        '$.c', 'AS', 'c', 'TEXT').ok()
    info_res = index_info(env, 'idx_json')
    env.assertEqual(info_res['attributes'][0][-1], 'UNF') # UNF is implicit with SORTABLE on JSON
    env.assertEqual(info_res['attributes'][1][-1], 'UNF')
    env.assertNotEqual(info_res['attributes'][2][-1], 'UNF')

    env.expect('FT.CREATE', 'idx_hash', 'ON', 'HASH', 'SCHEMA',  \
        '$.a', 'AS', 'a', 'TEXT', 'SORTABLE',               \
        '$.b', 'AS', 'b', 'TEXT', 'SORTABLE', 'UNF',        \
        '$.c', 'AS', 'c', 'TEXT').ok()
    info_res = index_info(env, 'idx_hash')
    env.assertNotEqual(info_res['attributes'][0][-1], 'UNF')
    env.assertEqual(info_res['attributes'][1][-1], 'UNF')
    env.assertNotEqual(info_res['attributes'][2][-1], 'UNF')

@skip(msan=True, no_json=True)
def testNotExistField(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA', '$.t', 'AS', 't', 'TEXT')
    conn.execute_command('JSON.SET', 'doc1', '$', '{"t":"foo"}')
    env.expect('FT.SEARCH', 'idx1', '*', 'RETURN', 1, 'name').equal([1, 'doc1', []])

@skip(msan=True, no_json=True)
def testScoreField(env):
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'permits1', 'ON', 'JSON', 'PREFIX', '1', 'tst:', 'SCORE_FIELD', '$._score', 'SCHEMA', '$._score', 'AS', '_score', 'NUMERIC', '$.description', 'AS', 'description', 'TEXT')
    env.cmd('FT.CREATE', 'permits2', 'ON', 'JSON', 'PREFIX', '1', 'tst:', 'SCORE_FIELD', '$._score', 'SCHEMA', '$.description', 'AS', 'description', 'TEXT')
    env.assertOk(conn.execute_command('JSON.SET', 'tst:permit1', '$', r'{"_score":0.8, "description":"Fix the facade"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'tst:permit2', '$', r'{"_score":0.07, "description":"Fix the facade"}'))
    env.assertOk(conn.execute_command('JSON.SET', 'tst:permit3', '$', r'{"_score":9, "description":"Fix the facade"}'))

    res = [3, 'tst:permit3', ['$', '{"_score":9,"description":"Fix the facade"}'],
               'tst:permit1', ['$', '{"_score":0.8,"description":"Fix the facade"}'],
               'tst:permit2', ['$', '{"_score":0.07,"description":"Fix the facade"}']]
    env.expect('FT.SEARCH', 'permits1', '*').equal(res)
    env.expect('FT.SEARCH', 'permits2', '*').equal(res)
    env.expect('FT.SEARCH', 'permits1', 'facade').equal(res)
    env.expect('FT.SEARCH', 'permits2', 'facade').equal(res)

@skip(msan=True, no_json=True)
def testMOD1853(env):
    # test numeric with 0 value
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.sid', 'AS', 'sid', 'NUMERIC')
    env.assertOk(conn.execute_command('JSON.SET', 'json1', '$', r'{"sid":0}'))
    env.assertOk(conn.execute_command('JSON.SET', 'json2', '$', r'{"sid":1}'))
    res = [2, 'json1', ['sid', '0', '$', '{"sid":0}'], 'json2', ['sid', '1', '$', '{"sid":1}']]
    env.expect('FT.SEARCH', 'idx', '@sid:[0 1]', 'SORTBY', 'sid').equal(res)

@skip(msan=True, no_json=True)
def testTagArrayLowerCase(env):
    # test tag field change string to lower case independent of separator
    conn = getConnectionByEnv(env)

    env.assertOk(conn.execute_command('JSON.SET', 'json1', '$', r'{"attributes":[{"name":"Brand1","value":"Vivo"}]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'json2', '$', r'{"attributes":[{"name":"Brand2","value":"Ext,vivo"}]}'))
    res =  [1, 'json1', ['$', '{"attributes":[{"name":"Brand1","value":"Vivo"}]}']]

    env.cmd('FT.CREATE', 'idx1', 'ON', 'JSON', 'SCHEMA', '$.attributes[*].value', 'AS', 'attrs', 'TAG')
    waitForIndex(env, 'idx1')
    env.expect('FT.SEARCH', 'idx1', '@attrs:{Vivo}').equal(res)
    env.expect('FT.SEARCH', 'idx1', '@attrs:{vivo}').equal(res)

    env.cmd('FT.CREATE', 'idx2', 'ON', 'JSON', 'SCHEMA', '$.attributes[*].value', 'AS', 'attrs', 'TAG', 'SEPARATOR', ',', '$.attributes[*].name', 'AS', 'name', 'TAG')
    waitForIndex(env, 'idx2')
    env.expect('FT.SEARCH', 'idx2', '@attrs:{Vivo}', 'SORTBY', 'name', 'NOCONTENT').equal([2, 'json1', 'json2'])
    env.expect('FT.SEARCH', 'idx2', '@attrs:{vivo}', 'SORTBY', 'name', 'NOCONTENT').equal([2, 'json1', 'json2'])

    env.cmd('FT.CREATE', 'idx3', 'ON', 'JSON', 'SCHEMA', '$.attributes[*].value', 'AS', 'attrs', 'TAG', 'CASESENSITIVE')
    waitForIndex(env, 'idx3')
    env.expect('FT.SEARCH', 'idx3', '@attrs:{Vivo}').equal(res)
    env.expect('FT.SEARCH', 'idx3', '@attrs:{vivo}').equal([0])

    env.cmd('FT.CREATE', 'idx4', 'ON', 'JSON', 'SCHEMA', '$.attributes[*].value', 'AS', 'attrs', 'TAG', 'SEPARATOR', ',', 'CASESENSITIVE')
    waitForIndex(env, 'idx4')
    env.expect('FT.SEARCH', 'idx4', '@attrs:{Vivo}', 'NOCONTENT').equal([1, 'json1'])
    env.expect('FT.SEARCH', 'idx4', '@attrs:{vivo}', 'NOCONTENT').equal([1, 'json2'])

def check_index_with_null(env, idx):
    expected = [5, 'doc1', ['sort', '1', '$', '{"sort":1,"num":null,"txt":"hello","tag":"world","geo":"1.23,4.56","vec":[0,1]}'],
                    'doc2', ['sort', '2', '$', '{"sort":2,"num":0.8,"txt":null,"tag":"world","geo":"1.23,4.56","vec":[0,1]}'],
                    'doc3', ['sort', '3', '$', '{"sort":3,"num":0.8,"txt":"hello","tag":null,"geo":"1.23,4.56","vec":[0,1]}'],
                    'doc4', ['sort', '4', '$', '{"sort":4,"num":0.8,"txt":"hello","tag":"world","geo":null,"vec":[0,1]}'],
                    'doc5', ['sort', '5', '$', '{"sort":5,"num":0.8,"txt":"hello","tag":"world","geo":"1.23,4.56","vec":null}']]

    res = env.cmd('FT.SEARCH', idx, '*', 'SORTBY', "sort")
    env.assertEqual(res, expected, message = f'{idx} * sort')

    res = env.cmd('FT.SEARCH', idx, '@sort:[1 5]', 'SORTBY', "sort")
    env.assertEqual(res, expected, message = f'{idx} [1 5] sort')

    info_res = index_info(env, idx)
    env.assertEqual(int(info_res['hash_indexing_failures']), 0)

@skip(msan=True, no_json=True)
def testNullValue(env):
    # check JSONType_Null is ignored, not failing
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.num', 'AS', 'num', 'NUMERIC',
                                                           '$.sort', 'AS', 'sort', 'NUMERIC',
                                                           '$.txt', 'AS', 'txt', 'TEXT',
                                                           '$.tag', 'AS', 'tag', 'TAG',
                                                           '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',
                                                           '$.geo', 'AS', 'geo', 'GEO').ok()

    env.expect('FT.CREATE', 'idx_sortable', 'ON', 'JSON', 'SCHEMA', '$.num', 'AS', 'num', 'NUMERIC', 'SORTABLE',
                                                                    '$.sort', 'AS', 'sort', 'NUMERIC', 'SORTABLE',
                                                                    '$.txt', 'AS', 'txt', 'TEXT', 'SORTABLE',
                                                                    '$.geo', 'AS', 'geo', 'GEO', 'SORTABLE').ok()

    env.expect('FT.CREATE', 'idx_separator', 'ON', 'JSON', 'SCHEMA', '$.sort', 'AS', 'sort', 'NUMERIC',
                                                                     '$.tag', 'AS', 'tag', 'TAG', 'SEPARATOR', '|').ok()

    env.expect('FT.CREATE', 'idx_casesensitive', 'ON', 'JSON', 'SCHEMA', '$.sort', 'AS', 'sort', 'NUMERIC',
                                                                         '$.tag', 'AS', 'tag', 'TAG', 'CASESENSITIVE').ok()

    conn.execute_command('JSON.SET', 'doc1', '$', r'{"sort":1, "num":null, "txt":"hello", "tag":"world", "geo":"1.23,4.56", "vec":[0,1]}')
    conn.execute_command('JSON.SET', 'doc2', '$', r'{"sort":2, "num":0.8, "txt":null, "tag":"world", "geo":"1.23,4.56", "vec":[0,1]}')
    conn.execute_command('JSON.SET', 'doc3', '$', r'{"sort":3, "num":0.8, "txt":"hello", "tag":null, "geo":"1.23,4.56", "vec":[0,1]}')
    conn.execute_command('JSON.SET', 'doc4', '$', r'{"sort":4, "num":0.8, "txt":"hello", "tag":"world", "geo":null, "vec":[0,1]}')
    conn.execute_command('JSON.SET', 'doc5', '$', r'{"sort":5, "num":0.8, "txt":"hello", "tag":"world", "geo":"1.23,4.56", "vec":null}')

    check_index_with_null(env, 'idx')
    check_index_with_null(env, 'idx_sortable')
    check_index_with_null(env, 'idx_separator')
    check_index_with_null(env, 'idx_casesensitive')

@skip(no_json=True)
def testNullValueSkipped(env):
    ''' check null values are skipped from indexing '''

    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.num', 'AS', 'num', 'NUMERIC',
                                                           '$.txt', 'AS', 'txt', 'TEXT',
                                                           '$.tag', 'AS', 'tag', 'TAG',
                                                           '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2',
                                                           '$.geo', 'AS', 'geo', 'GEO').ok()

    conn.execute_command('JSON.SET', 'doc1', '$', r'{"num": null}')
    conn.execute_command('JSON.SET', 'doc2', '$', r'{"txt": null}')
    conn.execute_command('JSON.SET', 'doc3', '$', r'{"tag": null}')
    conn.execute_command('JSON.SET', 'doc4', '$', r'{"geo": null}')
    conn.execute_command('JSON.SET', 'doc5', '$', r'{"vec": null}')

    info_res = index_info(env, 'idx')
    env.assertEqual(int(info_res['hash_indexing_failures']), 0)
    env.assertEqual(int(info_res['num_records']), 0)
    env.assertEqual(int(info_res['num_terms']), 0)


@skip(msan=True, no_json=True)
def testVector_empty_array(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)

    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()
    env.assertOk(conn.execute_command('JSON.SET', 'json1', '$', r'{"vec":[]}'))
    assertInfoField(env, 'idx', 'hash_indexing_failures', 1)

@skip(msan=True, no_json=True)
def testVector_correct_eval(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    dim = 2
    for data_type in ['FLOAT32', 'FLOAT64']:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
                   'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
        env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[1,1]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[1,-0.189207144]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[2.772453851,1]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j4', '$', r'{"vec":[-1,1]}'))
        query_vec = create_np_array_typed([1]*dim, data_type)

        expected_res = [4, 'j1', ['score', spatial.distance.sqeuclidean(np.array([1, 1]), query_vec)],
                        'j2', ['score', spatial.distance.sqeuclidean(np.array([1, -0.189207144]), query_vec)],
                        'j3', ['score', spatial.distance.sqeuclidean(np.array([2.772453851, 1]), query_vec)],
                        'j4', ['score', spatial.distance.sqeuclidean(np.array([-1, 1]), query_vec)]]
        actual_res = env.expect('FT.SEARCH', 'idx', '*=>[KNN 4 @vec $b AS scores]', 'PARAMS', '2', 'b', query_vec.tobytes(),
                   'RETURN', '1', 'scores').res
        env.assertEqual(expected_res[0], actual_res[0], message=data_type)
        for i in range(1, len(expected_res), 2):
            # For each result, assert its id and its distance (use float equality)
            env.assertEqual(expected_res[i], actual_res[i], message=data_type)
            if data_type == 'FLOAT32':
                env.assertAlmostEqual(expected_res[i+1][1], float(actual_res[i+1][1]), 1E-6)
            else:  # data type is float64, expect higher precision
                env.assertAlmostEqual(expected_res[i+1][1], float(actual_res[i+1][1]), 1E-9)
        conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

    # Test INT8
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'INT8', 'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[1,1]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[-128,-128]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[127,127]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j4', '$', r'{"vec":[-128,127]}'))
    query_vec = create_np_array_typed([1]*dim, 'INT8')
    expected_res = [4,  'j1', ['score', spatial.distance.sqeuclidean(np.array([1, 1]), query_vec)],
                        'j2', ['score', spatial.distance.sqeuclidean(np.array([-128, -128]), query_vec)],
                        'j3', ['score', spatial.distance.sqeuclidean(np.array([127, 127]), query_vec)],
                        'j4', ['score', spatial.distance.sqeuclidean(np.array([-128,127]), query_vec)]]
    actual_res = env.expect('FT.SEARCH', 'idx', '*=>[KNN 4 @vec $b AS scores]', 'PARAMS', '2', 'b', query_vec.tobytes(),
                                'RETURN', '1', 'scores').res
    env.assertEqual(expected_res[0], actual_res[0])
    for i in range(1, len(expected_res), 2):
        env.assertAlmostEqual(expected_res[i+1][1], float(actual_res[i+1][1]), 1E-6)
    conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

    # Test UINT8
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'UINT8', 'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
    env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[1,1]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[0,0]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[255,255]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j4', '$', r'{"vec":[0,255]}'))
    query_vec = create_np_array_typed([1]*dim, 'UINT8')
    expected_res = [4,  'j1', ['score', spatial.distance.sqeuclidean(np.array([1, 1]), query_vec)],
                        'j2', ['score', spatial.distance.sqeuclidean(np.array([0, 0]), query_vec)],
                        'j3', ['score', spatial.distance.sqeuclidean(np.array([255, 255]), query_vec)],
                        'j4', ['score', spatial.distance.sqeuclidean(np.array([0, 255]), query_vec)]]
    actual_res = env.expect('FT.SEARCH', 'idx', '*=>[KNN 4 @vec $b AS scores]', 'PARAMS', '2', 'b', query_vec.tobytes(),
                                'RETURN', '1', 'scores').res
    env.assertEqual(expected_res[0], actual_res[0])
    for i in range(1, len(expected_res), 2):
        env.assertAlmostEqual(expected_res[i+1][1], float(actual_res[i+1][1]), 1E-6)
    conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

    # Test FLOAT16 / BFLOAT16 with integer JSON (exercises the typed-conversion
    # fast path from an integer JSON array to a half-precision float target).
    for data_type in ['FLOAT16', 'BFLOAT16']:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
                   'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
        env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[1,1]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[-1,1]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[2,3]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j4', '$', r'{"vec":[0,-2]}'))
        query_vec = create_np_array_typed([1]*dim, data_type)
        expected_res = [4, 'j1', ['score', spatial.distance.sqeuclidean(create_np_array_typed([1, 1], data_type), query_vec)],
                           'j2', ['score', spatial.distance.sqeuclidean(create_np_array_typed([-1, 1], data_type), query_vec)],
                           'j3', ['score', spatial.distance.sqeuclidean(create_np_array_typed([2, 3], data_type), query_vec)],
                           'j4', ['score', spatial.distance.sqeuclidean(create_np_array_typed([0, -2], data_type), query_vec)]]
        actual_res = env.expect('FT.SEARCH', 'idx', '*=>[KNN 4 @vec $b AS scores]', 'PARAMS', '2', 'b', query_vec.tobytes(),
                                'RETURN', '1', 'scores').res
        env.assertEqual(expected_res[0], actual_res[0], message=data_type)
        for i in range(1, len(expected_res), 2):
            env.assertEqual(expected_res[i], actual_res[i], message=data_type)
            env.assertAlmostEqual(expected_res[i+1][1], float(actual_res[i+1][1]), 1E-2)
        conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

    # Test INT8 / UINT8 reject float JSON elements (preserves V6-compatible
    # behavior: integer targets refuse any array containing a float).
    for data_type in ['INT8', 'UINT8']:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
                   'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', data_type, 'DIM', dim, 'DISTANCE_METRIC', 'L2').ok()
        env.assertOk(conn.execute_command('JSON.SET', 'jf1', '$', r'{"vec":[1.5,2.5]}'))
        failures_after_float = int(index_info(env, 'idx')['hash_indexing_failures'])
        env.assertOk(conn.execute_command('JSON.SET', 'jf2', '$', r'{"vec":[1,2.5]}'))
        failures_after_mixed = int(index_info(env, 'idx')['hash_indexing_failures'])
        env.assertGreater(failures_after_float, 0, message=data_type + " all-float rejected")
        env.assertGreater(failures_after_mixed, failures_after_float,
                          message=data_type + " mixed int/float rejected")
        assertInfoField(env, 'idx', 'num_docs', 0)
        conn.execute_command('FT.DROPINDEX', 'idx', 'DD')


@skip(msan=True, no_json=True)
def testVector_bad_values(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT64', 'DIM', '5','DISTANCE_METRIC', 'L2').ok()

    env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[1,2,3,4,"ab"]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[1,2,3,true,5]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[1,2,null,4,5]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[1,2,3,4]}'))
    env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[1,2,3,4,5,6]}'))

    assertInfoField(env, 'idx', 'hash_indexing_failures', 5)
    assertInfoField(env, 'idx', 'num_docs', 0)

@skip(msan=True, no_json=True)
def testVector_delete(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    dim = 2

    for data_type in ['FLOAT32', 'FLOAT64']:
        env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
                   'SCHEMA', '$.vec', 'AS', 'vec', 'VECTOR', 'HNSW', '6', 'TYPE', data_type, 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

        env.assertOk(conn.execute_command('JSON.SET', 'j1', '$', r'{"vec":[0.1,0.1]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j2', '$', r'{"vec":[0.2,0.3]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j3', '$', r'{"vec":[0.3,0.3]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j4', '$', r'{"vec":[0.4,0.4]}'))
        env.assertOk(conn.execute_command('JSON.SET', 'j5', '$', r'{"vec":[0.5,0.5]}'))

        env.assertOk(conn.execute_command('JSON.SET', 'j6', '$', r'{"vec":[1,1]}'))
        blob = create_np_array_typed([1]*dim, data_type).tobytes()

        q = ['FT.SEARCH', 'idx', '*=>[KNN 6 @vec $b]', 'PARAMS', '2', 'b', blob, 'RETURN', '0', 'SORTBY', '__vec_score']
        env.expect(*q).equal([6, 'j6', 'j5', 'j4', 'j3', 'j2', 'j1'])

        q = ['FT.SEARCH', 'idx', '*=>[KNN 1 @vec $b]', 'PARAMS', '2', 'b', blob, 'RETURN', '0', 'SORTBY', '__vec_score']
        env.expect(*q).equal([1, 'j6'])

        env.assertEqual(conn.execute_command('JSON.DEL', 'j3'), 1)
        env.assertEqual(conn.execute_command('JSON.DEL', 'j4'), 1)
        env.assertEqual(conn.execute_command('JSON.DEL', 'j5'), 1)
        env.assertEqual(conn.execute_command('JSON.DEL', 'j6'), 1)

        env.expect(*q).equal([1, 'j2'])
        conn.execute_command('FT.DROPINDEX', 'idx', 'DD')

@skip(cluster=True, msan=True, no_json=True)
def testRedisCommands(env):
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON', 'PREFIX', '1', 'doc:', 'SCHEMA', '$.t', 'TEXT', '$.flt', 'NUMERIC')
    env.cmd('JSON.SET', 'doc:1', '$', r'{"t":"riceratops","n":"9072","flt":97.2}')
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([1, 'doc:1'])

    # Test Redis COPY
    if server_version_at_least(env, "6.2.0"):
        env.cmd('COPY', 'doc:1', 'doc:2')
        env.cmd('COPY', 'doc:2', 'dos:3')
    else:
        env.cmd('JSON.SET', 'doc:2', '$', r'{"t":"riceratops","n":"9072","flt":97.2}')
        env.cmd('JSON.SET', 'dos:3', '$', r'{"t":"riceratops","n":"9072","flt":97.2}')

    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([2, 'doc:1', 'doc:2'])


    # Test Redis DEL
    env.cmd('DEL', 'doc:1')
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([1, 'doc:2'])

    # Test Redis RENAME
    env.cmd('RENAME', 'dos:3', 'doc:3')
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([2, 'doc:2', 'doc:3'])

    # Test Redis UNLINK
    env.cmd('UNLINK', 'doc:3')
    env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([1, 'doc:2'])

    # Test Redis EXPIRE
    if UNSTABLE:
        env.cmd('PEXPIRE', 'doc:2', 1)
        time.sleep(0.1)
        env.expect('JSON.GET', 'doc:1', '$').equal(None)
        env.expect('ft.search', 'idx', 'ri*', 'NOCONTENT').equal([0])

@skip(no_json=True)
def testUpperLower():

    env = Env(moduleArgs='DEFAULT_DIALECT 3')
    conn = getConnectionByEnv(env)

    # create index
    env.assertOk(conn.execute_command('FT.CREATE' ,'groupIdx' ,'ON', 'JSON', 'PREFIX', 1, 'group:', 'SCHEMA', '$.tags.*', 'AS', 'tags', 'TAG'))
    waitForIndex(env, 'groupIdx')

    # validate the `upper` case
    env.assertOk(conn.execute_command('JSON.SET', 'group:1', '$', r'{"tags": ["tag1"]}'))
    env.expect('FT.AGGREGATE', 'groupIdx', '*', 'LOAD', 1, '@tags', 'APPLY', 'upper(@tags)', 'AS', 'upp').equal([1, ['tags', '["tag1"]', 'upp', 'TAG1']])

    # validate the `lower` case
    env.assertOk(conn.execute_command('JSON.SET', 'group:1', '$', r'{"tags": ["TAG1"]}'))
    env.expect('FT.AGGREGATE', 'groupIdx', '*', 'LOAD', 1, '@tags', 'APPLY', 'lower(@tags)', 'AS', 'low').equal([1, ['tags', '["TAG1"]', 'low', 'tag1']])

    # expect the same result for multi-value case

    # validate the `upper` case
    env.assertOk(conn.execute_command('JSON.SET', 'group:1', '$', r'{"tags": ["tag1", "tag2"]}'))
    env.expect('FT.AGGREGATE', 'groupIdx', '*', 'LOAD', 1, '@tags', 'APPLY', 'upper(@tags)', 'AS', 'upp').equal([1, ['tags', '["tag1","tag2"]', 'upp', 'TAG1']])

    # validate the `lower` case
    env.assertOk(conn.execute_command('JSON.SET', 'group:1', '$', r'{"tags": ["TAG1", "TAG2"]}'))
    env.expect('FT.AGGREGATE', 'groupIdx', '*', 'LOAD', 1, '@tags', 'APPLY', 'lower(@tags)', 'AS', 'low').equal([1, ['tags', '["TAG1","TAG2"]', 'low', 'tag1']])

@skip(msan=True, no_json=True)
def test_mod5608(env):
    with env.getClusterConnectionIfNeeded() as r:
        for i in range(10000):
            r.execute_command("HSET", 'd%d' % i, 'id', 'id%d' % i, 'num', i)

        env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, 'd', 'SCHEMA', 'id', 'TAG', 'num', 'NUMERIC').equal('OK')
        waitForIndex(env, 'idx')
        _, cursor = env.cmd('FT.AGGREGATE', 'idx', "*", 'LOAD', 1, 'num', 'WITHCURSOR', 'MAXIDLE', 1, 'COUNT', 300)

@skip(no_json=True)
def testTagAutoescaping(env):

    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')

    conn = getConnectionByEnv(env)
    # We are using ',' as tag SEPARATOR to get the same results of HASH index
    env.cmd('FT.CREATE', 'idx', 'ON', 'JSON',
            'SCHEMA', '$.tag', 'AS', 'tag', 'TAG', 'SEPARATOR', ',')

    # create sample data
    conn.execute_command('JSON.SET', 'doc:1', '$', r'{"tag": "abc:1"}')
    conn.execute_command('JSON.SET', 'doc:2', '$', r'{"tag": "xyz:2"}')
    conn.execute_command('JSON.SET', 'doc:4', '$', r'{"tag": "abc:1-xyz:2"}')
    conn.execute_command('JSON.SET', 'doc:5', '$', r'{"tag": "joe@mail.com"}')
    conn.execute_command('JSON.SET', 'doc:6', '$', r'{"tag": "tag with {brackets}"}')
    conn.execute_command('JSON.SET', 'doc:7', '$', r'{"tag": "abc:1|xyz:2"}')
    conn.execute_command('JSON.SET', 'doc:8', '$', r'{"tag": "_12@"}')
    conn.execute_command('JSON.SET', 'doc:9', '$', r'{"tag": "-99999"}')
    conn.execute_command('JSON.SET', 'doc:10', '$', r'{"tag": "ab(12)"}')
    conn.execute_command('JSON.SET', 'doc:11', '$', r'{"tag": "a|b-c d"}')
    conn.execute_command('JSON.SET', 'doc:12', '$', r'{"tag": "_@12\\345"}')
    conn.execute_command('JSON.SET', 'doc:13', '$', r'{"tag": "$literal"}')
    conn.execute_command('JSON.SET', 'doc:14', '$', r'{"tag": "*literal"}')
    # tags with leading and trailing spaces
    conn.execute_command('JSON.SET', 'doc:15', '$', r'{"tag": "  with: space  "}')
    conn.execute_command('JSON.SET', 'doc:16', '$', r'{"tag": "  leading:space"}')
    conn.execute_command('JSON.SET', 'doc:17', '$', r'{"tag": "trailing:space  "}')
    # short tags
    conn.execute_command('JSON.SET', 'doc:18', '$', r'{"tag": "x"}')
    conn.execute_command('JSON.SET', 'doc:19', '$', r'{"tag": "w"}')

    # Test exact match
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"abc:1"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:1'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"abc:1|xyz:2"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:7'])

    # Test exact match with escaped '$' and '*' characters
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"$literal"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:13'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"*literal"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:14'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"_12@"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:8'])

    # escape character (backslash '\')
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"_@12\\\\345"}')
    env.assertEqual(res, [1, 'doc:12', ['$', '{"tag":"_@12\\\\345"}']])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"ab(12)"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:10'])

    # Test tag with '-'
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"abc:1-xyz:2"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:4'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"-99999"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:9'])

    # Test tag with '|' and ' '
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"a|b-c d"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:11'])

    # Test exact match with brackets
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"tag with {brackets\\}"}',
                  'NOCONTENT')
    env.assertEqual(res, [1, 'doc:6'])

    # Search with attributes
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"xyz:2"}=>{$weight:5.0}',
                  'NOCONTENT')
    env.assertEqual(res, [1, 'doc:2'])

    res = env.cmd('FT.SEARCH', 'idx',
                  '(@tag:{"xyz:2"} | @tag:{"abc:1"}) => { $weight: 5.0; }',
                  'NOCONTENT', 'WITHCOUNT')
    env.assertEqual(res, [2, 'doc:1', 'doc:2'])

    # Test prefix
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"abc:"*}=>{$weight:3.4}',
                  'NOCONTENT', 'WITHCOUNT')
    env.assertEqual(res, [3, 'doc:1', 'doc:4', 'doc:7'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"*liter"*}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:14'])

    # Test suffix
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"xyz:2"}=>{$weight:3.4}',
                  'NOCONTENT', 'WITHCOUNT')
    env.assertEqual(res, [3, 'doc:2', 'doc:4', 'doc:7'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"*literal"}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:14'])

    # Test infix
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*$param*}=>{$weight:3.4}',
                  'PARAMS', '2', 'param', '@mail.', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:5'])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"*literal"*}', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:14'])

    # if '$' is escaped, it is treated as a regular character, and the parameter
    # is not replaced
    res = env.cmd('FT.SEARCH', 'idx', r'@tag:{*\$param*}=>{$weight:3.4}',
                  'PARAMS', '2', 'param', '@mail.', 'NOCONTENT')
    env.assertEqual(res, [0])

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"$literal"*}',
                  'PARAMS', '2', 'literal', '@mail.', 'NOCONTENT')
    env.assertEqual(res, [1, 'doc:13'])

    # Test wildcard
    res = env.cmd('FT.SEARCH', 'idx', "@tag:{w'*:1?xyz:*'}=>{$weight:3.4;}",
                  'NOCONTENT', 'WITHCOUNT')
    env.assertEqual(res, [2, 'doc:4', 'doc:7'])

    res = env.cmd('FT.SEARCH', 'idx', "@tag:{w'?'} -@tag:{w'w'}")
    env.assertEqual(res, [1, 'doc:18', ['$', '{"tag":"x"}']])

    # Test tags with leading and trailing spaces
    expected_result = [1, 'doc:15', ['$', '{"tag":"  with: space  "}']]

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{  "with: space"  }')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"with: space"*}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{ "with: space"*}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"with: space"}')
    env.assertEqual(res, expected_result)

    # This returns 0 because the query is looking for a tag with a leading
    # space but the leading space was removed upon data ingestion
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*" with: space"}')
    env.assertEqual(res, [0])

    # This returns 0 because the query is looking for a tag with leading and
    # trailing spaces but the spaces were removed upon data ingestion
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*" with: space "*}')
    env.assertEqual(res, [0])

    # This returns 0 because the query is looking for a tag with a trailing
    # space but the trailing space was removed upon data ingestion
    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"with: space "*}')
    env.assertEqual(res, [0])

    res = env.cmd('FT.SEARCH', 'idx', "@tag:{$param}",
                  'PARAMS', '2', 'param', 'with: space')
    env.assertEqual(res, expected_result)

    # Test tags with leading spaces
    expected_result = [1, 'doc:16', ['$', '{"tag":"  leading:space"}']]

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{  leading*}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{  "leading:space"}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{*"eading:space"}')
    env.assertEqual(res, expected_result)

    # Test tags with trailing spaces
    expected_result = [1, 'doc:17', ['$', '{"tag":"trailing:space  "}']]

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"trailing"*}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"trailing:spac"*}')
    env.assertEqual(res, expected_result)

    res = env.cmd('FT.SEARCH', 'idx', '@tag:{"trailing:space"  }')
    env.assertEqual(res, expected_result)

@skip(no_json=True)
def test_highlight_single_value_json(env):
    """ highlight/summarize works for JSON fields with single-value JSONPath across all dialects """
    conn = getConnectionByEnv(env)
    MAX_DIALECT = set_max_dialect(env)

    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.name', 'AS', 'name', 'TEXT',
               '$.description', 'AS', 'description', 'TEXT').ok()
    conn.execute_command('JSON.SET', 'doc:1', '$',
                         '{"name": "Noise-cancelling Bluetooth headphones",'
                         ' "description": "Wireless Bluetooth headphones with noise-cancelling technology"}')
    conn.execute_command('JSON.SET', 'doc:2', '$',
                         '{"name": "Wireless earbuds",'
                         ' "description": "Wireless Bluetooth in-ear headphones"}')

    for dialect in range(1, MAX_DIALECT + 1):
        # HIGHLIGHT FIELDS on a specific field -- only 'name' is highlighted, not 'description'
        res = env.cmd('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '2', 'name', 'description',
                      'HIGHLIGHT', 'FIELDS', '1', 'name', 'TAGS', '<b>', '</b>', 'DIALECT', dialect)
        env.assertEqual(res[0], 1, message=f'DIALECT {dialect}')
        env.assertEqual(res[1], 'doc:1', message=f'DIALECT {dialect}')
        fields = dict(zip(res[2][0::2], res[2][1::2]))
        env.assertEqual(fields['name'], 'Noise-cancelling <b>Bluetooth</b> headphones', message=f'DIALECT {dialect}')
        env.assertNotContains('<b>', fields['description'], message=f'DIALECT {dialect}')

        # HIGHLIGHT without FIELDS -- all returned TEXT fields are highlighted
        res = env.cmd('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '2', 'name', 'description',
                      'HIGHLIGHT', 'TAGS', '<b>', '</b>', 'DIALECT', dialect)
        env.assertEqual(res[0], 1, message=f'DIALECT {dialect}')
        fields = dict(zip(res[2][0::2], res[2][1::2]))
        env.assertContains('<b>Bluetooth</b>', fields['name'], message=f'DIALECT {dialect}')
        env.assertContains('<b>Bluetooth</b>', fields['description'], message=f'DIALECT {dialect}')

        # HIGHLIGHT on a query matching both docs -- verify highlighted terms per doc
        res = env.cmd('FT.SEARCH', 'idx', '@description:(Bluetooth headphones)', 'RETURN', '1', 'description',
                      'HIGHLIGHT', 'TAGS', '<b>', '</b>', 'DIALECT', dialect)
        env.assertEqual(res[0], 2, message=f'DIALECT {dialect}')
        results = {res[i]: dict(zip(res[i+1][0::2], res[i+1][1::2])) for i in range(1, len(res), 2)}
        env.assertContains('<b>Bluetooth</b>', results['doc:1']['description'], message=f'DIALECT {dialect}')
        env.assertContains('<b>headphones</b>', results['doc:1']['description'], message=f'DIALECT {dialect}')
        env.assertContains('<b>Bluetooth</b>', results['doc:2']['description'], message=f'DIALECT {dialect}')
        env.assertContains('<b>headphones</b>', results['doc:2']['description'], message=f'DIALECT {dialect}')

        # SUMMARIZE -- verify fragments contain the matched term
        res = env.cmd('FT.SEARCH', 'idx', '@description:(technology)', 'RETURN', '1', 'description',
                      'SUMMARIZE', 'LEN', '3', 'FRAGS', '1', 'DIALECT', dialect)
        env.assertEqual(res[0], 1, message=f'DIALECT {dialect}')
        env.assertEqual(res[1], 'doc:1', message=f'DIALECT {dialect}')
        env.assertContains('technology', res[2][1], message=f'DIALECT {dialect}')

    # HIGHLIGHT/SUMMARIZE without RETURN is rejected for JSON (any dialect).
    no_return_error = "HIGHLIGHT/SUMMARIZE on JSON indexes requires RETURN with explicit field names"
    for dialect in range(1, MAX_DIALECT + 1):
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)',
                   'HIGHLIGHT', 'DIALECT', dialect).error().contains(no_return_error)
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '0',
                   'HIGHLIGHT', 'DIALECT', dialect).error().contains(no_return_error)
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)',
                   'SUMMARIZE', 'DIALECT', dialect).error().contains(no_return_error)
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '0',
                   'SUMMARIZE', 'DIALECT', dialect).error().contains(no_return_error)

    # Raw JSONPath projection aliases are not added in MOD-16530. HASH projection
    # aliases are not fully compatible with HIGHLIGHT/SUMMARIZE either; adding
    # support for both index types is tracked separately by MOD-17663.
    alias_error = "Property `alias` is not in schema"
    for dialect in range(1, MAX_DIALECT + 1):
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '3', '$.name', 'AS', 'alias',
                   'HIGHLIGHT', 'FIELDS', '1', 'alias', 'DIALECT', dialect).error()\
            .contains(alias_error)
        env.expect('FT.SEARCH', 'idx', '@description:(technology)',
                   'RETURN', '3', '$.description', 'AS', 'alias',
                   'SUMMARIZE', 'FIELDS', '1', 'alias', 'DIALECT', dialect).error()\
            .contains(alias_error)
        env.expect('FT.SEARCH', 'idx', '@name:(Bluetooth)', 'RETURN', '3', '$.unindexed', 'AS', 'alias',
                   'HIGHLIGHT', 'FIELDS', '1', 'alias', 'DIALECT', dialect).error()\
            .contains(alias_error)

    # Guard: single-value JSONPath pointing to a JSON array value.
    # The highlighter detects arrays and skips HIGHLIGHT/SUMMARIZE transformations
    # (via RSValueType in DIALECT 1-2, and via Trio expanded array inspection in
    # DIALECT 3+). The original loaded value should still be returned.
    env.expect('FT.CREATE', 'idx_arr', 'ON', 'JSON',
               'SCHEMA', '$.colors', 'AS', 'colors', 'TEXT').ok()
    conn.execute_command('JSON.SET', 'doc:3', '$',
                         '{"colors": ["red", "blue"]}')
    for dialect in range(1, MAX_DIALECT + 1):
        expected = env.cmd('FT.SEARCH', 'idx_arr', '@colors:(red)', 'RETURN', '1', 'colors',
                           'DIALECT', dialect)

        res = env.cmd('FT.SEARCH', 'idx_arr', '@colors:(red)', 'RETURN', '1', 'colors',
                      'HIGHLIGHT', 'TAGS', '<b>', '</b>', 'DIALECT', dialect)
        env.assertEqual(res, expected, message=f'array highlight guard DIALECT {dialect}')

        res = env.cmd('FT.SEARCH', 'idx_arr', '@colors:(red)', 'RETURN', '1', 'colors',
                      'SUMMARIZE', 'LEN', '1', 'FRAGS', '1', 'DIALECT', dialect)
        env.assertEqual(res, expected, message=f'array summarize guard DIALECT {dialect}')

@skip(no_json=True)
def test_highlight_single_value_json_matches_hash_explicit_return(env):
    """JSON explicit-return highlight/summarize matches HASH for scalar TEXT fields."""
    conn = getConnectionByEnv(env)
    MAX_DIALECT = set_max_dialect(env)

    env.expect('FT.CREATE', 'idx_hash', 'ON', 'HASH',
               'SCHEMA', 'name', 'TEXT', 'body', 'TEXT').ok()
    conn.execute_command('HSET', 'doc:hash',
                         'name', 'hello world',
                         'body', 'alpha beta hello gamma delta epsilon')

    env.expect('FT.CREATE', 'idx_json', 'ON', 'JSON',
               'SCHEMA', '$.name', 'AS', 'name', 'TEXT',
               '$.body', 'AS', 'body', 'TEXT').ok()
    conn.execute_command('JSON.SET', 'doc:json', '$',
                         '{"name": "hello world",'
                         ' "body": "alpha beta hello gamma delta epsilon"}')

    for dialect in range(1, MAX_DIALECT + 1):
        hash_res = env.cmd('FT.SEARCH', 'idx_hash', '@name:(hello)', 'RETURN', '1', 'name',
                           'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect)
        json_res = env.cmd('FT.SEARCH', 'idx_json', '@name:(hello)', 'RETURN', '1', 'name',
                           'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect)
        hash_fields = dict(zip(hash_res[2][0::2], hash_res[2][1::2]))
        json_fields = dict(zip(json_res[2][0::2], json_res[2][1::2]))
        env.assertEqual(hash_fields['name'], '<b>hello</b> world', message=f'DIALECT {dialect}')
        env.assertEqual(json_fields['name'], hash_fields['name'], message=f'DIALECT {dialect}')

        hash_res = env.cmd('FT.SEARCH', 'idx_hash', '@body:(hello)', 'RETURN', '1', 'body',
                           'SUMMARIZE', 'FIELDS', '1', 'body', 'LEN', '3', 'FRAGS', '1',
                           'DIALECT', dialect)
        json_res = env.cmd('FT.SEARCH', 'idx_json', '@body:(hello)', 'RETURN', '1', 'body',
                           'SUMMARIZE', 'FIELDS', '1', 'body', 'LEN', '3', 'FRAGS', '1',
                           'DIALECT', dialect)
        hash_fields = dict(zip(hash_res[2][0::2], hash_res[2][1::2]))
        json_fields = dict(zip(json_res[2][0::2], json_res[2][1::2]))
        env.assertContains('hello', hash_fields['body'], message=f'DIALECT {dialect}')
        env.assertEqual(json_fields['body'], hash_fields['body'], message=f'DIALECT {dialect}')

@skip(no_json=True)
def test_highlight_json_requires_explicit_return_unlike_hash(env):
    """HASH supports implicit return; JSON requires explicit RETURN fields."""
    conn = getConnectionByEnv(env)
    MAX_DIALECT = set_max_dialect(env)

    env.expect('FT.CREATE', 'idx_hash', 'ON', 'HASH', 'SCHEMA', 'name', 'TEXT').ok()
    conn.execute_command('HSET', 'doc:hash', 'name', 'hello world')

    env.expect('FT.CREATE', 'idx_json', 'ON', 'JSON',
               'SCHEMA', '$.name', 'AS', 'name', 'TEXT').ok()
    conn.execute_command('JSON.SET', 'doc:json', '$', '{"name": "hello world"}')

    no_return_error = "HIGHLIGHT/SUMMARIZE on JSON indexes requires RETURN with explicit field names"
    for dialect in range(1, MAX_DIALECT + 1):
        res = env.cmd('FT.SEARCH', 'idx_hash', '@name:(hello)',
                      'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect)
        fields = dict(zip(res[2][0::2], res[2][1::2]))
        env.assertEqual(fields['name'], '<b>hello</b> world', message=f'DIALECT {dialect}')

        env.expect('FT.SEARCH', 'idx_json', '@name:(hello)',
                   'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect).error()\
            .contains(no_return_error)
        env.expect('FT.SEARCH', 'idx_json', '@name:(hello)', 'RETURN', '0',
                   'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect).error()\
            .contains(no_return_error)
        env.expect('FT.SEARCH', 'idx_json', '@name:(hello)',
                   'SUMMARIZE', 'FIELDS', '1', 'name', 'DIALECT', dialect).error()\
            .contains(no_return_error)
        env.expect('FT.SEARCH', 'idx_json', '@name:(hello)', 'RETURN', '0',
                   'SUMMARIZE', 'FIELDS', '1', 'name', 'DIALECT', dialect).error()\
            .contains(no_return_error)

@skip(no_json=True)
def test_highlight_multi_value_json_rejected(env):
    """ highlight/summarize is not supported for JSON fields with multi-value JSONPath """
    MAX_DIALECT = set_max_dialect(env)

    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.tags[*]', 'AS', 'tags', 'TEXT',
               '$.labels[*]', 'AS', 'labels', 'TAG',
               '$.name', 'AS', 'name', 'TEXT').ok()

    multi_value_error = "HIGHLIGHT/SUMMARIZE is not supported for JSON fields with multi-value JSONPath"
    no_return_error = "HIGHLIGHT/SUMMARIZE on JSON indexes requires RETURN with explicit field names"

    for dialect in range(1, MAX_DIALECT + 1):
        # Without RETURN, the RETURN requirement error fires first
        env.expect('FT.SEARCH', 'idx', 'hello', 'HIGHLIGHT', 'FIELDS', '1', 'tags',
                   'DIALECT', dialect).error().contains(no_return_error)

        # With RETURN, multi-value HIGHLIGHT FIELDS are rejected
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'tags',
                   'HIGHLIGHT', 'FIELDS', '1', 'tags', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'tags',
                   'SUMMARIZE', 'FIELDS', '1', 'tags', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # Multi-value JSONPath is rejected even when the field is not TEXT.
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'labels',
                   'HIGHLIGHT', 'FIELDS', '1', 'labels', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'labels',
                   'SUMMARIZE', 'FIELDS', '1', 'labels', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # HIGHLIGHT without FIELDS when any returned TEXT field has multi-value JSONPath
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '2', 'tags', 'name',
                   'HIGHLIGHT', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # RETURN aliases are validated against the schema field named by the original return path
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '3', 'tags', 'AS', 'tag_alias',
                   'HIGHLIGHT', 'FIELDS', '1', 'tag_alias', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # Raw JSONPath returns are validated directly when they do not resolve to a schema field
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '3', '$.tags[*]', 'AS', 'tag_path',
                   'HIGHLIGHT', 'FIELDS', '1', 'tag_path', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # Raw JSONPath validation still applies if the alias collides with a schema field name
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '3', '$.tags[*]', 'AS', 'name',
                   'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect).error()\
            .contains(multi_value_error)

        # But HIGHLIGHT on single-value fields only should still work
        env.expect('FT.SEARCH', 'idx', 'hello', 'RETURN', '1', 'name',
                   'HIGHLIGHT', 'FIELDS', '1', 'name', 'DIALECT', dialect).noError()

# For MOD-13904
@skip(no_json=True)
def testNegativeZero(env):
    """ check that -0 is treated the same as 0 """

    env.expect('FT.CREATE', 'idx', 'ON', 'JSON',
               'SCHEMA', '$.num', 'AS', 'num', 'NUMERIC').ok()

    with env.getClusterConnectionIfNeeded() as r:
        r.execute_command('JSON.SET', 'doc1', '$', r'{"num": -0}')
        r.execute_command('JSON.SET', 'doc2', '$', r'{"num": -0.0}')

        res = env.cmd('FT.SEARCH', 'idx', '@num:[-0 -0]', 'NOCONTENT')
        env.assertEqual(res, [2, 'doc1', 'doc2'])

        res = env.cmd('FT.SEARCH', 'idx', '@num:[0 0]', 'NOCONTENT')
        env.assertEqual(res, [2, 'doc1', 'doc2'])

        res = env.cmd('FT.SEARCH', 'idx', '*')
        env.assertEqual(res, [2, 'doc1', ['$', '{"num":-0.0}'], 'doc2', ['$', '{"num":-0.0}']])


@skip(no_json=True)
def testSortableEmptyArrayIndexesDocument(env):
    """
    A SORTABLE field whose single match is `[]` indexes and returns the document
    the same as the field without SORTABLE, and has no sort value, so it sorts
    after a document with a value in both directions, in FT.SEARCH and
    FT.AGGREGATE.
    """
    conn = getConnectionByEnv(env)
    # Per field type: a valid non-empty array value.
    values = {'NUMERIC': [1], 'TAG': ['a'], 'TEXT': ['a'], 'GEO': ['1,2']}
    for field_type, value in values.items():
        sortable = {'sortable': ['SORTABLE']}
        if field_type in ('TAG', 'TEXT'):
            # UNF makes the query loader read the sort value instead of the document.
            sortable['sortable_unf'] = ['SORTABLE', 'UNF']
        for path in ('$.f', '$..f'):
            case = f'{field_type} {path}'
            # All indexes exist before any write, so no background scan races the writes.
            for idx, options in (*sortable.items(), ('plain', [])):
                env.expect('FT.CREATE', idx, 'ON', 'JSON', 'SCHEMA',
                           path, 'AS', 'f', field_type, *options, '$.t', 'AS', 't', 'TAG').ok()
            conn.execute_command('JSON.SET', 'doc:value', '$', json.dumps({'f': value, 't': 'value'}))
            conn.execute_command('JSON.SET', 'doc:empty', '$', json.dumps({'f': [], 't': 'empty'}))
            # Overwriting an indexed value with `[]` keeps the document indexed.
            conn.execute_command('JSON.SET', 'doc:overwritten', '$',
                                 json.dumps({'f': value, 't': 'overwritten'}))
            conn.execute_command('JSON.SET', 'doc:overwritten', '$.f', '[]')

            env.assertEqual(int(index_info(env, 'plain')['hash_indexing_failures']), 0,
                            message=case)
            plain = env.cmd('FT.SEARCH', 'plain', '*', 'NOCONTENT')
            env.assertEqual(plain[0], 3, message=[case, plain])
            if field_type == 'GEO':
                # `[]` holds no point, so only the document with a value matches any radius.
                env.expect('FT.SEARCH', 'plain', '@f:[0 0 +inf km]', 'NOCONTENT')\
                    .equal([1, 'doc:value'])

            for idx in sortable:
                idx_case = [case, idx]
                env.assertEqual(int(index_info(env, idx)['hash_indexing_failures']), 0,
                                message=idx_case)
                res = env.cmd('FT.SEARCH', idx, '*', 'NOCONTENT')
                env.assertEqual(sorted(res[1:]), sorted(plain[1:]), message=[idx_case, res])

                for dialect in (2, 3):
                    env.assertEqual(
                        env.cmd('FT.SEARCH', idx, '@t:{empty}', 'RETURN', '1', 'f',
                                'DIALECT', dialect),
                        env.cmd('FT.SEARCH', 'plain', '@t:{empty}', 'RETURN', '1', 'f',
                                'DIALECT', dialect),
                        message=[idx_case, dialect])

                if field_type == 'GEO':
                    env.expect('FT.SEARCH', idx, '@f:[0 0 +inf km]', 'NOCONTENT')\
                        .equal([1, 'doc:value'])

                # `plain` sorts the same only in DIALECT 3: without SORTABLE the sort value
                # is loaded from the document per query dialect, and DIALECT 2 sorts `[]`
                # as the string "[]".
                for order in ('ASC', 'DESC'):
                    for sort_idx, dialect_args in ((idx, []), ('plain', ['DIALECT', 3])):
                        res = env.cmd('FT.SEARCH', sort_idx, '*', 'NOCONTENT',
                                      'SORTBY', 'f', order, *dialect_args)
                        sort_case = [idx_case, sort_idx, order, res]
                        env.assertEqual(res[:2], [3, 'doc:value'], message=sort_case)
                        # The documents with no sort value tie, so their relative order is
                        # unspecified.
                        env.assertEqual(sorted(res[2:]), ['doc:empty', 'doc:overwritten'],
                                        message=sort_case)

                    res = env.cmd('FT.AGGREGATE', idx, '*', 'LOAD', '1', '@t',
                                  'SORTBY', '2', '@f', order)
                    rows = [to_dict(row)['t'] for row in res[1:]]
                    env.assertEqual(rows[0], 'value', message=[idx_case, order, res])
                    env.assertEqual(sorted(rows[1:]), ['empty', 'overwritten'],
                                    message=[idx_case, order, res])
            env.flush()
