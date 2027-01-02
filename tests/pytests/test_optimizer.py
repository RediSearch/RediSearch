# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import profile
from includes import *
from common import *
from RLTest import Env

# /**********************************************************************
# * NUM * TEXT  * TAG *  with SORTBY on NUMERIC  *    w/o SORTBY        *
# ***********************************************************************
# *  Y  *   Y   * Y/N *    Q_OPT_HYBRID (1)      *   Q_OPT_NONE (2)     *
# ***********************************************************************
# *  Y  *   N   *  Y  *    Q_OPT_HYBRID (3)      *  Q_OPT_HYBRID (4)    *
# ***********************************************************************
# *  Y  *   N   *  N  * Q_OPT_PARTIAL_RANGE (5)  * Q_OPT_NO_SORTER (6)  *
# ***********************************************************************
# *  N  *   Y   * Y/N *    Q_OPT_HYBRID (7)      *   Q_OPT_NONE  (8)    *
# ***********************************************************************
# *  N  *   N   *  Y  *    Q_OPT_HYBRID (9)      * Q_OPT_NO_SORTER (10) *
# ***********************************************************************
# *  N  *   N   *  N  * Q_OPT_PARTIAL_RANGE (11) * Q_OPT_NO_SORTER (12) *
# **********************************************************************/

# transfer query to be a profile query
def print_profile(env, query, params, optimize=False):

    isSearch = (query[0] == 'ft.search')
    query_list = ['ft.profile']
    query_list.append('search' if isSearch else 'aggregate')
    query_list.append('QUERY')
    query_list.append(*query)

    if optimize:
        params.append('WITHOUTCOUNT')
    env.debugPrint(env.cmd(*query_list, *params))

def compare_optimized_to_not(env, query, params, msg=None):
    not_res = env.cmd(*query, *params)
    opt_res = env.cmd(*query, 'WITHOUTCOUNT', *params)
    #print(not_res)
    #print(opt_res)

    # check length of list to avoid errors
    if len(not_res) == 1 or len(opt_res) == 1:
        env.assertEqual(len(not_res), len(opt_res), message=msg)
        if len(not_res) != len(opt_res):
            env.debugPrint(str(not_res), force=True)
            env.debugPrint(str(opt_res), force=True)
        return

    # put all `n` values into a list
    i = 2 if query[0] == 'ft.search' else 1
    not_list = [to_dict(n)['n'] for n in not_res[i::i]]
    opt_list = [to_dict(n)['n'] for n in opt_res[i::i]]
    #not_list = not_res[1:]
    #opt_list = opt_res[1:]

    cmds = ['ft.search', 'ft.aggregate']
    msg = cmds[i%2] + ' limit %d %d : ' % (params[1], params[2]) + msg

    # check length and content
    env.assertEqual(len(not_res), len(opt_res), message=msg)
    env.assertEqual(not_list, opt_list, message=msg)
    if not_list != opt_list:
        print(str(not_res))
        print(str(opt_res))
        print_profile(env, query, params, optimize=False)
        print_profile(env, query, params, optimize=True)

def compare_optimized_to_not_nocontent(env, query, params, msg=None):
    """Same as `compare_optimized_to_not`, comparing the reply elements verbatim.

    Suits NOCONTENT queries, whose replies carry no hash fields to parse `n` out of.
    """
    not_res = env.cmd(*query, 'WITHCOUNT', *params)
    opt_res = env.cmd(*query, 'WITHOUTCOUNT', *params)
    env.assertEqual(not_res[1:], opt_res[1:], message=msg)


@skip(cluster=True)
def testOptimizer(env):
    env.cmd(config_cmd(), 'SET', 'TIMEOUT', '0')
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')
    env.cmd(config_cmd(), 'SET', '_PRIORITIZE_INTERSECT_UNION_CHILDREN', 'true')
    repeat = 20000
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT', 'tag', 'TAG')
    env.cmd('FT.CREATE', 'idx_sortable', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT', 'tag', 'TAG')

    for i in range(0,repeat,2):
        conn.execute_command('hset', i, 't', 'foo', 'tag', 'foo', 'n', i % 100)
        conn.execute_command('hset', i + 1, 't', 'bar', 'tag', 'bar', 'n', i % 100)

    numeric_info = conn.execute_command(debug_cmd(), 'NUMIDX_SUMMARY', 'idx', 'n')
    env.debugPrint(str(numeric_info), force=True)
    params = ['NOCONTENT', 'WITHOUTCOUNT']

    ### (1) range and filter with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', 'foo @n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx', 'foo @n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx', 'foo @n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19920', '19820'])
    env.expect('ft.search', 'idx_sortable', 'foo @n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx_sortable', 'foo @n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx_sortable', 'foo @n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19920', '19820'])

    profiler =  {'Iterators profile':
                    ['Type', 'OPTIMIZER', 'Number of reading operations', 10, 'Optimizer mode', 'Hybrid', 'Child iterator',
                        ['Type', 'TEXT', 'Term', 'foo', 'Number of reading operations', 801, 'Estimated number of matches', 10000]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Loader', 'Results processed', 10],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', 'foo @n:[10 15]', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '10', '110', '210', '310', '410', '510', '610', '710', '810', '910'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (2) range and filter w/o sort ###
    env.expect('ft.search', 'idx', 'foo @n:[10 20]', 'limit', 0 , 2, *params).equal([2, '10', '12'])
    env.expect('ft.search', 'idx', 'foo @n:[10 20]', 'limit', 0 , 3, *params).equal([3, '10', '12', '14'])
    env.expect('ft.search', 'idx_sortable', 'foo @n:[10 20]', 'limit', 0 , 2, *params).equal([2, '10', '12'])
    env.expect('ft.search', 'idx_sortable', 'foo @n:[10 20]', 'limit', 0 , 3, *params).equal([3, '10', '12', '14'])

    profiler =  {'Iterators profile':
                    ['Type', 'INTERSECT', 'Number of reading operations', 1200, 'Child iterators', [
                        ['Type', 'TEXT', 'Term', 'foo', 'Number of reading operations', 1401, 'Estimated number of matches', 10000],
                        ['Type', 'UNION', 'Query type', 'NUMERIC', 'Number of reading operations', 1200, 'Child iterators', [
                            ['Type', 'NUMERIC', 'Term', '0 - 14', 'Number of reading operations', 600, 'Estimated number of matches', 3200],
                            ['Type', 'NUMERIC', 'Term', '16 - 54', 'Number of reading operations', 600, 'Estimated number of matches', 8000]]]]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 1200,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 1200],
                    ['Type', 'Scorer', 'Results processed', 1200],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', 'foo @n:[10 20]', *params)
    env.assertEqual(res[0], [10, '10', '12', '14', '16', '18', '20', '110', '112', '114', '116'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (3) TAG and range with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19920', '19820'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '110'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19920', '19820'])

    profiler =  {'Iterators profile':
                    ['Type', 'OPTIMIZER', 'Number of reading operations', 10, 'Optimizer mode', 'Query partial range', 'Child iterator',
                        ['Type', 'TAG', 'Term', 'foo', 'Number of reading operations', 1401, 'Estimated number of matches', 10000]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Loader', 'Results processed', 10],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@tag:{foo} @n:[10 20]', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '10', '110', '210', '310', '410', '510', '610', '710', '810', '910'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (4) TAG and range w/o sort ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 20]', 'limit', 0 , 2, *params).equal([1, '10', '12'])
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 20]', 'limit', 0 , 3, *params).equal([1, '10', '12', '14'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo} @n:[10 20]', 'limit', 0 , 2, *params).equal([1, '10', '12'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo} @n:[10 20]', 'limit', 0 , 3, *params).equal([1, '10', '12', '14'])

    profiler =  {'Iterators profile':
                    ['Type', 'INTERSECT', 'Number of reading operations', 10, 'Child iterators', [
                        ['Type', 'NUMERIC', 'Term', '0 - 14', 'Number of reading operations', 19, 'Estimated number of matches', 3200],
                        ['Type', 'TAG', 'Term', 'foo', 'Number of reading operations', 13, 'Estimated number of matches', 10000]]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 9,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Pager/Limiter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@tag:{foo} @n:[10 15]', *params)
    env.assertEqual(res[0][1:], ['10', '12', '14', '110', '112', '114', '210', '212', '214', '310'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (5) numeric range with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '@n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '11'])
    env.expect('ft.search', 'idx', '@n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '11'])
    env.expect('ft.search', 'idx', '@n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19921', '19920'])
    env.expect('ft.search', 'idx_sortable', '@n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '10', '11'])
    env.expect('ft.search', 'idx_sortable', '@n:[10 20]', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '10', '11'])
    env.expect('ft.search', 'idx_sortable', '@n:[10 20]', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19921', '19920'])

    profiler =  {'Iterators profile':
                    ['Type', 'NUMERIC', 'Term', '0 - 14', 'Number of reading operations', 1200, 'Estimated number of matches', 3200],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 1200,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 1200],
                    ['Type', 'Loader', 'Results processed', 1200],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@n:[10 15]', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '10', '11', '110', '111', '210', '211', '310', '311', '410', '411'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (6) only range ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@n:[10 20]', 'limit', 0 , 2, *params).equal([1, '10', '11'])
    env.expect('ft.search', 'idx', '@n:[10 20]', 'limit', 0 , 3, *params).equal([1, '10', '11', '12'])
    env.expect('ft.search', 'idx_sortable', '@n:[10 20]', 'limit', 0 , 2, *params).equal([1, '10', '11'])
    env.expect('ft.search', 'idx_sortable', '@n:[10 20]', 'limit', 0 , 3, *params).equal([1, '10', '11', '12'])

    profiler =  {'Iterators profile':
                    ['Type', 'NUMERIC', 'Term', '0 - 14', 'Number of reading operations', 10, 'Estimated number of matches', 3200],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 9,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Pager/Limiter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@n:[10 15]', *params)
    env.assertEqual(res[0], [1, '10', '11', '12', '13', '14', '15', '110', '111', '112', '113'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (7) filter with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19998', '19898'])
    env.expect('ft.search', 'idx_sortable', 'foo', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx_sortable', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx_sortable', 'foo', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19998', '19898'])

    profiler =  {'Iterators profile':
                    ['Type', 'OPTIMIZER', 'Number of reading operations', 10, 'Optimizer mode', 'Hybrid', 'Child iterator',
                        ['Type', 'TEXT', 'Term', 'foo', 'Number of reading operations', 1800, 'Estimated number of matches', 10000]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Loader', 'Results processed', 10],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', 'foo', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '0', '100', '200', '300', '400', '500', '600', '700', '800', '900'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    result = env.cmd('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'limit', 0 , 1500, *params)
    env.assertEqual(result[0], 1500)

    ### (8) filter w/o sort (by score) ###
    # search over all matches
    env.expect('ft.search', 'idx', 'foo', 'limit', 0 , 2, *params).equal([2, '0', '2'])
    env.expect('ft.search', 'idx', 'foo', 'limit', 0 , 3, *params).equal([3, '0', '2', '4'])
    env.expect('ft.search', 'idx_sortable', 'foo', 'limit', 0 , 2, *params).equal([2, '0', '2'])
    env.expect('ft.search', 'idx_sortable', 'foo', 'limit', 0 , 3, *params).equal([3, '0', '2', '4'])

    profiler =  {'Iterators profile':
                    ['Type', 'TEXT', 'Term', 'foo', 'Number of reading operations', 10000, 'Estimated number of matches', 10000],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10000,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10000],
                    ['Type', 'Scorer', 'Results processed', 10000],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', 'foo', *params)
    env.assertEqual(res[0], [10, '0', '2', '4', '6', '8', '10', '12', '14', '16', '18'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (9) no sort, no score, with sortby ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19998', '19898'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo}', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo}', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '100'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo}', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19998', '19898'])

    profiler =  {'Iterators profile':
                    ['Type', 'OPTIMIZER', 'Number of reading operations', 10, 'Optimizer mode', 'Query partial range', 'Child iterator',
                        ['Type', 'TAG', 'Term', 'foo', 'Number of reading operations', 1800, 'Estimated number of matches', 10000]],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Loader', 'Results processed', 10],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@tag:{foo}', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '0', '100', '200', '300', '400', '500', '600', '700', '800', '900'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (10) no sort, no score, no sortby ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@tag:{foo}', 'limit', 0 , 2, *params).equal([1, '0', '2'])
    env.expect('ft.search', 'idx', '@tag:{foo}', 'limit', 0 , 3, *params).equal([1, '0', '2', '4'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo}', 'limit', 0 , 2, *params).equal([1, '0', '2'])
    env.expect('ft.search', 'idx_sortable', '@tag:{foo}', 'limit', 0 , 3, *params).equal([1, '0', '2', '4'])

    profiler =  {'Iterators profile':
                    ['Type', 'TAG', 'Term', 'foo', 'Number of reading operations', 10, 'Estimated number of matches', 10000],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 9,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Pager/Limiter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '@tag:{foo}', *params)
    env.assertEqual(res[0][1:], ['0', '2', '4', '6', '8', '10', '12', '14', '16', '18'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (11) wildcard with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '*', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '1'])
    env.expect('ft.search', 'idx', '*', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '1'])
    env.expect('ft.search', 'idx', '*', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19999', '19998'])
    env.expect('ft.search', 'idx_sortable', '*', 'SORTBY', 'n', 'limit', 0 , 2, *params).equal([2, '0', '1'])
    env.expect('ft.search', 'idx_sortable', '*', 'SORTBY', 'n', 'ASC', 'limit', 0 , 2, *params).equal([2, '0', '1'])
    env.expect('ft.search', 'idx_sortable', '*', 'SORTBY', 'n', 'DESC', 'limit', 0 , 2, *params).equal([2, '19999', '19998'])

    # A wildcard filter cannot exclude anything, so it is elided rather than
    # intersected and the entry has no child subtree.
    profiler =  {'Iterators profile':
                    ['Type', 'OPTIMIZER', 'Number of reading operations', 10, 'Optimizer mode', 'Query partial range'],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 10,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Loader', 'Results processed', 10],
                    ['Type', 'Sorter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '*', 'SORTBY', 'n', *params)
    env.assertEqual(res[0], [10, '0', '1', '100', '101', '200', '201', '300', '301', '400', '401'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    ### (12) wildcard w/o sort ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '*', 'limit', 0 , 2, *params).equal([1, '0', '1'])
    env.expect('ft.search', 'idx', '*', 'limit', 0 , 3, *params).equal([1, '0', '1', '2'])
    env.expect('ft.search', 'idx_sortable', '*', 'limit', 0 , 2, *params).equal([1, '0', '1'])
    env.expect('ft.search', 'idx_sortable', '*', 'limit', 0 , 3, *params).equal([1, '0', '1', '2'])

    profiler =  {'Iterators profile':
                    ['Type', 'WILDCARD', 'Number of reading operations', 10],
                 'Result processors profile': [
                    ['Type', 'Index', 'Results processed', 9,
                     'Deleted candidates discarded', 0, 'Candidates not discarded', 10],
                    ['Type', 'Pager/Limiter', 'Results processed', 10]]}
    res = env.cmd('ft.profile', 'idx', 'search', 'query', '*', *params)
    env.assertEqual(res[0][1:], ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])
    actual_profiler = to_dict(res[1][1][0])
    env.assertEqual(actual_profiler['Iterators profile'], profiler['Iterators profile'])
    env.assertEqual(actual_profiler['Result processors profile'], profiler['Result processors profile'])

    result = env.cmd('ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n', 'limit', 0 , 1500, *params)
    env.assertEqual(result[0], 1500)

    result = env.cmd('ft.search', 'idx', 'foo @n:[10 20]', 'SORTBY', 'n', 'limit', 0 , 1500, *params)
    env.assertEqual(result[0], 1200)

@skip(cluster=True)
def testWOLimit(env):
    env.cmd(config_cmd(), 'set', 'timeout', '0')
    env.cmd(config_cmd(), 'SET', '_PRINT_PROFILE_CLOCK', 'false')
    repeat = 100
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT', 'tag', 'TAG')
    env.cmd('FT.CREATE', 'idx_sortable', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT', 'tag', 'TAG')

    words = ['hello', 'world', 'foo', 'bar', 'baz']
    for i in range(0,repeat,5):
        for j in range(5):
            conn.execute_command('hset', i + j, 't', words[j], 'tag', words[j], 'n', i + j)

    numeric_info = conn.execute_command(debug_cmd(), 'NUMIDX_SUMMARY', 'idx', 'n')
    env.debugPrint(str(numeric_info), force=True)
    params = ['NOCONTENT', 'WITHOUTCOUNT']

    res10 = ['12', '17', '22', '27', '32', '37', '42', '47', '52', '57']
    res6 = ['12', '17', '22', '27', '32', '37']

    ### (1) range and filter with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', 'foo @n:[10 70]', 'SORTBY', 'n', *params).equal([10] + res10)
    env.expect('ft.search', 'idx', 'foo @n:[10 40]', 'SORTBY', 'n', *params).equal([6] + res6)

    ### (2) range and filter w/o sort ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', 'foo @n:[10 70]', *params).equal([10] + res10)
    env.expect('ft.search', 'idx', 'foo @n:[10 40]', *params).equal([6] + res6)

    ### (3) TAG and range with sort ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 70]', 'SORTBY', 'n', *params).equal([10] + res10)
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 40]', 'SORTBY', 'n', *params).equal([6] + res6)

    ### (4) TAG and range w/o sort ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 70]', *params).equal([1] + res10)
    env.expect('ft.search', 'idx', '@tag:{foo} @n:[10 40]', *params).equal([1] + res6)

    ### (5) numeric range with sort ###
    # Search only minimal number of ranges
    res3 = ['10', ['n', '10'], '11', ['n', '11'], '12', ['n', '12']]
    res10 = ['10', '11', '12', '13', '14', '15', '16', '17', '18', '19']
    env.expect('ft.search', 'idx', '@n:[10 50]', 'SORTBY', 'n', *params).equal([10] + res10)
    env.expect('ft.search', 'idx', '@n:[10 12]', 'SORTBY', 'n', 'WITHOUTCOUNT', 'RETURN', 1, 'n').equal([3] + res3)

    ### (6) only range ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@n:[10 50]', *params).equal([1] + res10)
    env.expect('ft.search', 'idx', '@n:[10 12]', 'WITHOUTCOUNT', 'RETURN', 1, 'n').equal([1] + res3)

    ### (7) filter with sort ###
    # Search only minimal number of ranges
    res10 = ['2', '7', '12', '17', '22', '27', '32', '37', '42', '47']
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', *params).equal([10] + res10)

    ### (8) filter w/o sort (by score) ###
    # search over all matches
    env.expect('ft.search', 'idx', 'foo', *params).equal([10] + res10)

    ### (9) no sort, no score, with sortby ###
    # Search only minimal number of ranges
    env.expect('ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n', *params).equal([10] + res10)

    ### (10) no sort, no score, no sortby ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '@tag:{foo}', *params).equal([1] + res10)

    ### (11) wildcard with sort ###
    # Search only minimal number of ranges
    res10 = ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9']
    env.expect('ft.search', 'idx', '*', 'SORTBY', 'n', *params).equal([10] + res10)

    ### (12) wildcard w/o sort ###
    # stop after enough results were collected
    env.expect('ft.search', 'idx', '*', *params).equal([1] + res10)

@skip(cluster=True)
def testSearch(env):
    repeat = 1000
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT', 'tag', 'TAG')
    env.cmd('FT.CREATE', 'idx_sortable', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT', 'tag', 'TAG')

    words = ['hello', 'world', 'foo', 'bar', 'baz']
    for i in range(0, repeat, len(words)):
        for j in range(len(words)):
            conn.execute_command('hset', i + j, 't', words[j], 'tag', words[j], 'n', i % 100 + j)

    params = ['limit', 0 , 0]
    limits = [[0, 5], [0, 30], [0, 150], [5, 5], [20, 30], [100, 10], [500, 1]]
    ranges = [[-5, 105], [0, 3], [30, 60], [-10, 5], [95, 110], [200, 300], [42, 42]]

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]
            for j in range(len(ranges)):
                numRange = '@n:[%d %d]' % (ranges[j][0],ranges[j][1])

                ### (1) TEXT and range with sort ###
                compare_optimized_to_not(env, ['ft.search', 'idx', 'foo ' + numRange, 'SORTBY', 'n'], params, 'case 1 ' + numRange)

                ### (2) TEXT and range w/o sort ###
                compare_optimized_to_not(env, ['ft.search', 'idx', 'foo ' + numRange], params, 'case 2 ' + numRange)

                ### (3) TAG and range with sort ###
                compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo} ' + numRange, 'SORTBY', 'n'], params, 'case 3 ' + numRange)

                ### (4) TAG and range w/o sort ###
                compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo} ' + numRange], params, 'case 4 ' + numRange)

                ### (5) numeric range with sort ###
                compare_optimized_to_not(env, ['ft.search', 'idx', numRange, 'SORTBY', 'n'], params, 'case 5 ' + numRange)

                ### (6) only range ###
                compare_optimized_to_not(env, ['ft.search', 'idx', numRange], params, 'case 6')

            ### (7) filter with sort ###
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', 'foo', 'SORTBY', 'n'], params, 'case 7')

            ### (8) filter w/o sort (by score) ###
            # search over all matches
            compare_optimized_to_not(env, ['ft.search', 'idx', 'foo'], params, 'case 8')

            ### (9) no sort, no score, with sortby ###
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n'], params, 'case 9')

            ### (10) no sort, no score, no sortby ###
            # stop after enough results were collected
            compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo}'], params, 'case 10')

            ### (11) wildcard with sort ###
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', '*', 'SORTBY', 'n'], params, 'case 11')

            ### (12) wildcard w/o sort ###
            # stop after enough results were collected
            compare_optimized_to_not(env, ['ft.search', 'idx', '*'], params, 'case 12')
        #input('stop')

@skip(cluster=True)
def testAggregate(env):
    repeat = 1000
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT', 'SORTABLE', 'tag', 'TAG', 'SORTABLE')

    words = ['hello', 'world', 'foo', 'bar', 'baz']
    for i in range(0, repeat, len(words)):
        for j in range(len(words)):
            conn.execute_command('hset', i + j, 't', words[j], 'tag', words[j], 'n', i % 100 + j)

    limits = [[0, 5], [0, 30], [0, 150], [5, 5], [20, 30], [100, 10], [500, 1]]
    ranges = [[-5, 105], [0, 3], [30, 60], [-10, 5], [95, 110], [200, 300], [42, 42]]
    params = ['limit', 0 , 0, 'LOAD', 4, '@__key', '@n', '@t', '@tag']

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]

            for j in range(len(ranges)):
                numRange = '@n:[%d %d]' % (ranges[j][0],ranges[j][1])

                ### (1) TEXT and range with sort ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo ' + numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 1 ' + numRange)

                ### (2) TEXT and range w/o sort ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo ' + numRange], params, 'case 2 ' + numRange)

                ### (3) TAG and range with sort ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo} ' + numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 3 ' + numRange)

                ### (4) TAG and range w/o sort ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo} ' + numRange], params, 'case 4 ' + numRange)

                ### (5) numeric range with sort ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 5 ' + numRange)

                ### (6) only range ###
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', numRange], params, 'case 6 ' + numRange)

            ### (7) filter with sort ###
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo', 'SORTBY', 2, '@n', 'ASC'], params, 'case 7')

            ### (8) filter w/o sort (by score) ###
            # aggregate over all matches
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo'], params, 'case 8')

            ### (9) no sort, no score, with sortby ###
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo}', 'SORTBY', 2, '@n', 'ASC'], params, 'case 9')

            ### (10) no sort, no score, no sortby ###
            # stop after enough results were collected
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo}'], params, 'case 10')

            ### (11) wildcard with sort ###
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '*', 'SORTBY', 2, '@n', 'ASC'], params, 'case 11')

            ### (12) wildcard w/o sort ###
            # stop after enough results were collected
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '*'], params, 'case 12')
        #input('stop')

@skip(cluster=True)
def testTrimUnionDesc(env):
    """Cover the DESC branch of trimUnionIterator (query_optimizer.c lines 56-63).

    The numeric tree needs >2 leaf nodes so that trimming is not skipped
    (num_orig <= 2 early-return). With MINIMUM_RANGE_CARDINALITY=16 and
    CARDINALITY_GROWTH_FACTOR=4, depth-1 nodes split at cardinality 64.
    Using 500 unique values guarantees 4+ leaf nodes at depth 2.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')

    # 500 docs with unique n values 0..499 → many numeric tree leaf nodes.
    for i in range(500):
        conn.execute_command('hset', i, 'n', i)

    limits = [[0, 2], [0, 10], [0, 100]]
    ranges = [[-1, 500], [0, 499], [50, 450], [100, 300]]
    params = ['limit', 0, 0]

    for lim in limits:
        params[1] = lim[0]
        params[2] = lim[1]
        for rng in ranges:
            numRange = '@n:[%d %d]' % (rng[0], rng[1])

            # DESC: exercises lines 56-63
            compare_optimized_to_not(
                env, ['ft.search', 'idx', numRange, 'SORTBY', 'n', 'DESC'],
                params, 'DESC ' + numRange)

            # ASC: exercises lines 47-52 (already covered elsewhere, but
            # validates the same data set)
            compare_optimized_to_not(
                env, ['ft.search', 'idx', numRange, 'SORTBY', 'n', 'ASC'],
                params, 'ASC ' + numRange)


@skip(cluster=True)
def testRetryWindowFillsRequestedLimit(env):
    """A retry window holds the results the first window came up short of.

    Matches sit in the two lowest numeric ranges and then far above them, so the
    first window collects only a few and the retry has to cover the gap. The
    optimized query returns the same top of the ordering as the unoptimized one,
    up to the full LIMIT.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')

    def is_match(i):
        if i < 833:
            return i % 33 == 0
        if i < 1666:
            return i % 55 == 0
        return i >= 8000

    for i in range(10000):
        conn.execute_command('hset', i, 'n', i, 't', 'foo' if is_match(i) else 'bar')

    limit = 50
    query = ['ft.search', 'idx', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0, limit, 'NOCONTENT']
    optimized = env.cmd(*query, 'WITHOUTCOUNT')[1:]

    env.assertEqual(len(optimized), limit)
    env.assertEqual(optimized, env.cmd(*query, 'WITHCOUNT')[1:])


def load_sparse_matches(conn, num_docs, is_match):
    """Index `num_docs` hashes with unique `n` values, tagging matches with `t:foo`."""
    for i in range(num_docs):
        conn.execute_command('hset', i, 'n', i, 't', 'foo' if is_match(i) else 'bar')


@skip(cluster=True)
def testRewindWidensWindow(env):
    """A second collection pass runs when the first numeric window finds nothing.

    The optimizer sizes its first numeric window from the child's estimate, so
    with all matches sitting above the initial window the first pass collects
    nothing. It must then widen the window and keep iterating, rather than
    yielding an empty heap.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')

    num_docs = 10000
    first_match = num_docs // 2
    load_sparse_matches(conn, num_docs, lambda i: i >= first_match)

    limit = 10
    expected = [str(i) for i in range(first_match, first_match + limit)]
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0, limit,
               'NOCONTENT', 'WITHOUTCOUNT').equal([limit] + expected)
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'DESC', 'limit', 0, limit,
               'NOCONTENT', 'WITHOUTCOUNT').equal(
                   [limit] + [str(i) for i in range(num_docs - 1, num_docs - 1 - limit, -1)])


@skip(cluster=True)
def testSparseChildFillsLimit(env):
    """A sparse child whose matches all sit past the first numeric window still
    fills LIMIT (MOD-18941).

    The first window is sized to hold `limit` matches at the child's
    selectivity, so for a child sparser than about sqrt(limit / num_docs) its
    document estimate already exceeds the child's. Widening must not be gated
    on that comparison, or the heap is drained as the first window left it and
    the query comes back short of LIMIT.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')

    num_docs = 10000
    num_matches = num_docs // 100
    first_match = num_docs - num_matches
    load_sparse_matches(conn, num_docs, lambda i: i >= first_match)

    limit = 10
    query = ['ft.search', 'idx', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0, limit, 'NOCONTENT']
    top_matches = [str(i) for i in range(first_match, first_match + limit)]
    env.assertEqual(env.cmd(*query, 'WITHCOUNT'), [num_matches] + top_matches)
    env.assertEqual(env.cmd(*query, 'WITHOUTCOUNT'), [limit] + top_matches)


@skip(cluster=True)
def testDeletedDocsDuringCollection(env):
    """Documents deleted before their index entries are collected are skipped.

    With GC held off, the inverted index still lists the deleted ids, so the
    optimizer has to drop them while filling its heap and keep collecting.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')
    env.cmd(debug_cmd(), 'GC_STOP_SCHEDULE', 'idx')

    num_docs = 10000
    first_match = num_docs // 2
    load_sparse_matches(conn, num_docs, lambda i: i >= first_match)

    deleted = 20
    for i in range(first_match, first_match + deleted):
        conn.execute_command('del', i)

    limit = 10
    expected = [str(i) for i in range(first_match + deleted, first_match + deleted + limit)]
    env.expect('ft.search', 'idx', 'foo', 'SORTBY', 'n', 'ASC', 'limit', 0, limit,
               'NOCONTENT', 'WITHOUTCOUNT').equal([limit] + expected)

    env.cmd(debug_cmd(), 'GC_CONTINUE_SCHEDULE', 'idx')


@skip(cluster=True)
def testProfileAfterWindowRunsOut(env):
    """Profiling a query whose numeric window widens past the last range.

    The documents above the range also match the text term, so the child's
    estimate exceeds every window while the range holds too few matches to fill
    LIMIT: the optimizer widens until no range is left and drops its numeric
    iterator. Profiling wraps the optimizer in an iterator that reads its
    estimate when the tree is suspended at the end of the results, which must
    then come from the child alone.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')

    in_range = 1000
    num_matches = 5
    first_match = in_range - num_matches
    load_sparse_matches(conn, 3 * in_range, lambda i: i >= first_match)

    limit = 4 * num_matches
    for order, matches in [('ASC', range(first_match, in_range)),
                           ('DESC', range(in_range - 1, first_match - 1, -1))]:
        query = ['ft.search', 'idx', f'@n:[0 {in_range - 1}] foo', 'SORTBY', 'n', order]
        params = ['limit', 0, limit, 'NOCONTENT']
        env.assertContains('OPTIMIZER', profile_iterator_types(env, query, params + ['WITHOUTCOUNT']),
                           message=order)
        env.assertEqual(env.cmd(*query, *params, 'WITHOUTCOUNT')[1:],
                        [str(i) for i in matches], message=order)


@skip(cluster=True)
def testScorerTypes(env):
    """Every registered scorer ranks identically whether or not the optimizer runs.

    A scorer the optimizer classifies as needing no scoring loses the scorer and
    sorter from its pipeline and comes back unranked. Term frequency, field length
    and document score all differ per document, so each scorer produces a distinct
    ranking and that loss shows up as a different order rather than matching the
    unoptimized path by coincidence.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCORE_FIELD', '__score', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')
    num_docs = 20
    for i in range(num_docs):
        text = ' '.join(['foo'] * (i + 1) + ['bar'] * (num_docs - i))
        conn.execute_command('hset', i, 'n', i, '__score', (num_docs - i) / num_docs, 't', text)

    params = ['limit', 0, 3, 'NOCONTENT', 'WITHSCORES']
    for scorer in ['BM25STD', 'BM25STD.TANH', 'BM25STD.NORM', 'TFIDF', 'TFIDF.DOCNORM',
                   'DISMAX', 'BM25', 'DOCSCORE', 'HAMMING']:
        compare_optimized_to_not_nocontent(env, ['ft.search', 'idx', 'foo', 'SCORER', scorer],
                                           params, 'scorer ' + scorer)


def profile_iterator_types(env, query, params):
    """Collect the `Type` names of every iterator in the plan `query` compiles to."""
    res = env.cmd('ft.profile', query[1], 'search', 'QUERY', *query[2:], *params)
    types = []

    def walk(node):
        if not isinstance(node, list):
            return
        for i, item in enumerate(node):
            if item == 'Type' and i + 1 < len(node) and isinstance(node[i + 1], str):
                types.append(node[i + 1])
            walk(item)

    walk(res)
    return types


@skip(cluster=True)
def testOptimizedWithoutDrivingRange(env):
    """The optimizer runs on sortby-numeric queries it cannot take a range from.

    Whenever the query carries no numeric predicate on the sortby field, or one
    it cannot extract, the optimizer still drives the iteration and synthesizes
    an unbounded numeric filter to walk instead.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')

    # An empty index has no numeric entries to estimate a window from.
    env.expect('ft.search', 'idx', '*', 'SORTBY', 'n', 'limit', 0, 5,
               'NOCONTENT', 'WITHOUTCOUNT').equal([0])

    for i in range(100):
        conn.execute_command('hset', i, 'n', i, 't', 'foo' if i % 2 == 0 else 'bar')

    params = ['limit', 0, 5, 'NOCONTENT']

    # Two predicates on the sortby field: neither can be singled out to drive
    # the iteration.
    two_ranges = ['ft.search', 'idx', '@n:[0 60] @n:[20 80]', 'SORTBY', 'n', 'DIALECT', 2]
    # The same two predicates, kept as an intersection of their own.
    nested_ranges = ['ft.search', 'idx', '(@t:foo @t:foo) (@n:[0 60] @n:[20 80])', 'SORTBY', 'n', 'DIALECT', 2]
    # A weighted intersection has to be scored, so the range stays in the tree.
    weighted = ['ft.search', 'idx', '(@n:[0 60] foo)=>{$weight: 2.0}', 'SORTBY', 'n', 'DIALECT', 2]
    # No numeric predicate at all.
    wildcard = ['ft.search', 'idx', '*', 'SORTBY', 'n']

    for query, msg in [(two_ranges, 'two numeric predicates'),
                       (nested_ranges, 'nested numeric predicates'),
                       (weighted, 'weighted phrase'),
                       (wildcard, 'wildcard')]:
        env.assertContains('OPTIMIZER', profile_iterator_types(env, query, params + ['WITHOUTCOUNT']),
                           message=msg)
        compare_optimized_to_not_nocontent(env, query, params, msg)


@skip(cluster=True)
def testNotOptimizedQueries(env):
    """SORTBY on a non-numeric field opts out of the optimizer entirely."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT')
    for i in range(100):
        conn.execute_command('hset', i, 'n', i, 't', 'foo' if i % 2 == 0 else 'bar')

    params = ['limit', 0, 5, 'NOCONTENT']
    query = ['ft.search', 'idx', 'foo', 'SORTBY', 't']
    env.assertNotContains('OPTIMIZER',
                          profile_iterator_types(env, query, params + ['WITHOUTCOUNT']))
    compare_optimized_to_not_nocontent(env, query, params, 'sortby text field')


def aggregate_sorted_keys(env, query, sortby, limit, optimized):
    """The keys `FT.AGGREGATE` returns for `query` sorted by `sortby`, a list of (field, order)."""
    sort_args = ['SORTBY', len(sortby) * 2] + [x for field, order in sortby for x in (f'@{field}', order)]
    res = env.cmd('FT.AGGREGATE', 'idx', query, 'WITHOUTCOUNT' if optimized else 'WITHCOUNT',
                  *sort_args, 'MAX', limit, 'LOAD', 1, '@__key')
    return [row[row.index('__key') + 1] for row in res[1:]]


def aggregate_profile(env, query, sortby, optimized):
    sort_args = ['SORTBY', len(sortby) * 2] + [x for field, order in sortby for x in (f'@{field}', order)]
    res = env.cmd('FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', query,
                  'WITHOUTCOUNT' if optimized else 'WITHCOUNT', *sort_args, 'MAX', 5)
    return to_dict(res[1][1][0])['Iterators profile']


def aggregate_uses_optimizer(env, query, sortby):
    """Whether the optimizer took effect: an `OPTIMIZER` iterator, or, when the query is a lone range
    on the sort field, a numeric union it trimmed to fewer reads."""
    optimized = aggregate_profile(env, query, sortby, optimized=True)
    if 'OPTIMIZER' in str(optimized):
        return True
    plain = aggregate_profile(env, query, sortby, optimized=False)
    reads = lambda profile: to_dict(profile)['Number of reading operations']
    return to_dict(optimized)['Type'] == 'UNION' and reads(optimized) < reads(plain)


@skip(cluster=True)
def testOptimizerMultipleSortKeys(env):
    """A numeric first sort key is optimized whatever sortable keys follow it."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TAG', 'SORTABLE',
            'm', 'NUMERIC', 'SORTABLE', 't', 'TAG')
    for i in range(500):
        fields = ['n', (i * 37) % 500 // 5, 't', 'a' if i % 3 else 'b']
        if i % 11:
            fields += ['s', f'v{i % 4}']
        if i % 13:
            fields += ['m', i % 3]
        conn.execute_command('HSET', f'd{i}', *fields)

    sorts = [
        [('n', 'ASC'), ('s', 'ASC')], [('n', 'ASC'), ('s', 'DESC')],
        [('n', 'DESC'), ('s', 'ASC')], [('n', 'DESC'), ('s', 'DESC')],
        [('n', 'ASC'), ('m', 'DESC'), ('s', 'ASC')], [('n', 'DESC'), ('m', 'ASC'), ('s', 'DESC')],
    ]
    for sortby in sorts:
        for query in ['*', '@n:[(20 +inf]', '@t:{a}']:
            msg = f'{query} sorted by {sortby}'
            env.assertTrue(aggregate_uses_optimizer(env, query, sortby), message=msg)
            for limit in [1, 3, 7]:
                env.assertEqual(aggregate_sorted_keys(env, query, sortby, limit, optimized=True),
                                aggregate_sorted_keys(env, query, sortby, limit, optimized=False),
                                message=f'{msg}, MAX {limit}')


@skip(cluster=True)
def testOptimizerSkipsUnsortableTieBreakKey(env):
    """A later sort key outside the sorting vector keeps the optimizer off."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TAG')
    for i in range(100):
        conn.execute_command('HSET', f'd{i}', 'n', i // 5, 's', f'v{i % 4}')

    sortby = [('n', 'ASC'), ('s', 'DESC')]
    env.assertFalse(aggregate_uses_optimizer(env, '*', sortby))
    env.assertEqual(aggregate_sorted_keys(env, '*', sortby, 3, optimized=True),
                    aggregate_sorted_keys(env, '*', sortby, 3, optimized=False))


def keyset_after(cursor_n, cursor_m, n_order, m_order):
    """The documents after (cursor_n, cursor_m) in a sort by `n` then `m`: a keyset cursor."""
    after_n = f'@n:[({cursor_n} +inf]' if n_order == 'ASC' else f'@n:[-inf ({cursor_n}]'
    after_m = f'@m:[({cursor_m} +inf]' if m_order == 'ASC' else f'@m:[-inf ({cursor_m}]'
    return f'( {after_n} ) | ( @n:[{cursor_n} {cursor_n}] {after_m} )'


@skip(cluster=True)
def testOptimizerWalksRangeImpliedByUnion(env):
    """A union whose every branch confines the sort field bounds the optimizer's walk."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 'm', 'NUMERIC', 'SORTABLE')
    for i in range(5000):
        conn.execute_command('HSET', f'd{i:05d}', 'n', i // 2, 'm', i % 2)

    for n_order, m_order in [('ASC', 'ASC'), ('ASC', 'DESC'), ('DESC', 'ASC'), ('DESC', 'DESC')]:
        for cursor in [100, 1250, 2400]:
            query = keyset_after(cursor, 0 if m_order == 'ASC' else 1, n_order, m_order)
            sortby = [('n', n_order), ('m', m_order)]
            for limit in [1, 3, 10]:
                env.assertEqual(aggregate_sorted_keys(env, query, sortby, limit, optimized=True),
                                aggregate_sorted_keys(env, query, sortby, limit, optimized=False),
                                message=f'{query} sorted by {sortby}, MAX {limit}')

    # Late cursors in both ASC and DESC: the pure tail is lifted, no UNION child is built,
    # and the optimizer stays in Query partial range reading only the requested MAX 5 rows.
    for cursor, m_val, direction in [(100, 0, 'ASC'), (2400, 0, 'ASC'), (100, 1, 'DESC')]:
        optimized = aggregate_profile(
            env, keyset_after(cursor, m_val, direction, direction),
            [('n', direction), ('m', direction)], optimized=True,
        )
        opt_dict = to_dict(optimized)
        env.assertEqual(opt_dict['Type'], 'OPTIMIZER', message=optimized)
        env.assertNotIn('Child iterator', opt_dict, message=optimized)
        env.assertEqual(opt_dict['Optimizer mode'], 'Query partial range', message=optimized)
        env.assertEqual(opt_dict['Number of reading operations'], 5, message=optimized)


@skip(cluster=True)
def testOptimizerLiftedKeysetUnionShapes(env):
    """Lifted keyset/lexicographic unions match plain WITHCOUNT across:
    - keyset union with an outer tag filter,
    - 3-key nested lexicographic cursor,
    - two-sided bounded lexicographic range (lower + upper boundary branches),
    - disjoint pure numeric union (no boundary branches at all),
    - boundary-only / empty-interior pages.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA',
            'a', 'NUMERIC', 'SORTABLE',
            'b', 'NUMERIC', 'SORTABLE',
            'c', 'NUMERIC', 'SORTABLE',
            't', 'TAG')

    pipe = conn.pipeline(transaction=False)
    for i in range(600):
        pipe.execute_command('HSET', f'd{i:04d}',
                             'a', i // 12,
                             'b', (i // 3) % 4,
                             'c', i % 3,
                             't', 'x' if i % 3 == 0 else 'y')
    pipe.execute()

    cases = [
        # Outer filter + 2-key keyset cursor (ASC and DESC)
        ('@t:{x} ( @a:[(10 +inf] | ( @a:[10 10] @b:[(1 +inf] ) )',
         [('a', 'ASC'), ('b', 'ASC')]),
        ('@t:{x} ( @a:[-inf (40] | ( @a:[40 40] @b:[-inf (2] ) )',
         [('a', 'DESC'), ('b', 'DESC')]),
        # 3-key nested lexicographic cursor
        ('@a:[(15 +inf] | ( @a:[15 15] ( @b:[(1 +inf] | ( @b:[1 1] @c:[(0 +inf] ) ) )',
         [('a', 'ASC'), ('b', 'ASC'), ('c', 'ASC')]),
        ('@a:[-inf (35] | ( @a:[35 35] ( @b:[-inf (2] | ( @b:[2 2] @c:[-inf (2] ) ) )',
         [('a', 'DESC'), ('b', 'DESC'), ('c', 'DESC')]),
        # Two-sided bounded lexicographic range: (10, 1) < (a, b) < (25, 2)
        ('@a:[(10 (25] | ( @a:[10 10] @b:[(1 +inf] ) | ( @a:[25 25] @b:[-inf (2] )',
         [('a', 'ASC'), ('b', 'ASC')]),
        ('@a:[(10 (25] | ( @a:[10 10] @b:[(1 +inf] ) | ( @a:[25 25] @b:[-inf (2] )',
         [('a', 'DESC'), ('b', 'DESC')]),
        # Disjoint pure numeric union (no conditional boundary branches)
        ('@a:[2 4] | @a:[45 47]', [('a', 'ASC'), ('b', 'ASC')]),
        ('@a:[2 4] | @a:[45 47]', [('a', 'DESC'), ('b', 'DESC')]),
        # Cursor past the end (empty result) and at the very last bucket (boundary-only)
        ('@a:[(49 +inf] | ( @a:[49 49] @b:[(2 +inf] )', [('a', 'ASC'), ('b', 'ASC')]),
        ('@a:[(49 +inf] | ( @a:[49 49] @b:[(9 +inf] )', [('a', 'ASC'), ('b', 'ASC')]),
    ]

    for query, sortby in cases:
        for limit in (1, 5, 20):
            env.assertEqual(
                aggregate_sorted_keys(env, query, sortby, limit, optimized=True),
                aggregate_sorted_keys(env, query, sortby, limit, optimized=False),
                message=f'{query} sorted by {sortby}, MAX {limit}',
            )

    # Outer filter + nested keyset union: the union is lifted out of the intersection, leaving
    # only the outer TAG filter as Child iterator (no UNION or INTERSECT beneath OPTIMIZER).
    nested_profile = to_dict(aggregate_profile(
        env, '@t:{x} ( @a:[(10 +inf] | ( @a:[10 10] @b:[(1 +inf] ) )',
        [('a', 'ASC'), ('b', 'ASC')], optimized=True,
    ))
    env.assertEqual(nested_profile['Type'], 'OPTIMIZER', message=nested_profile)
    env.assertEqual(to_dict(nested_profile['Child iterator'])['Type'], 'TAG', message=nested_profile)

    # Disjoint pure numeric union: must NOT be lifted, retaining an indexed UNION child.
    disjoint_profile = to_dict(aggregate_profile(
        env, '@a:[2 4] | @a:[45 47]',
        [('a', 'ASC'), ('b', 'ASC')], optimized=True,
    ))
    env.assertEqual(disjoint_profile['Type'], 'OPTIMIZER', message=disjoint_profile)
    env.assertEqual(to_dict(disjoint_profile['Child iterator'])['Type'], 'UNION', message=disjoint_profile)


@skip(cluster=True)
def testOptimizerIgnoresUnionWithUnboundedBranch(env):
    """A union branch that leaves the sort field unconfined leaves the walk unbounded."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TAG')
    for i in range(500):
        conn.execute_command('HSET', f'd{i}', 'n', (i * 37) % 500 // 5, 't', 'a' if i % 3 else 'b')

    for query in ['@n:[0 10] | @t:{b}', '@n:[(20 +inf] | -@n:[0 5]']:
        for limit in [1, 7]:
            env.assertEqual(aggregate_sorted_keys(env, query, [('n', 'ASC')], limit, optimized=True),
                            aggregate_sorted_keys(env, query, [('n', 'ASC')], limit, optimized=False),
                            message=f'{query}, MAX {limit}')


@skip(cluster=True)
def testStepBeforeSortbyKeepsOptimizerOff(env):
    """A step before SORTBY that drops rows or changes their sort values keeps the optimizer off."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'NUMERIC', 'SORTABLE')
    conn.execute_command('HSET', 'a', 'n', 0, 's', 1)
    conn.execute_command('HSET', 'b', 'n', 0, 's', 2)

    for steps in [['FILTER', '@s > 1'], ['APPLY', '@s * -1', 'AS', 'n']]:
        for sortby in [['SORTBY', 2, '@n', 'ASC'], ['SORTBY', 4, '@n', 'ASC', '@s', 'ASC']]:
            query = ['FT.AGGREGATE', 'idx', '*']
            tail = [*steps, *sortby, 'MAX', 1, 'LOAD', 1, '@__key']
            env.assertEqual(env.cmd(*query, 'WITHOUTCOUNT', *tail)[1:],
                            env.cmd(*query, 'WITHCOUNT', *tail)[1:],
                            message=f'{steps} then {sortby}')


@skip(cluster=True)
def testMatchesWithoutSortValueRankLast(env):
    """Matches without a value for the numeric sort key rank after every match with one."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TAG', 'SORTABLE')
    for i in range(20):
        fields = ['s', f'v{i % 3}']
        if i % 4 == 0:
            fields += ['n', i]
        conn.execute_command('HSET', f'd{i}', *fields)

    for sortby in [[('n', 'ASC')], [('n', 'DESC')], [('n', 'ASC'), ('s', 'DESC')],
                   [('n', 'DESC'), ('s', 'ASC')]]:
        for limit in [3, 7, 20]:
            env.assertEqual(aggregate_sorted_keys(env, '*', sortby, limit, optimized=True),
                            aggregate_sorted_keys(env, '*', sortby, limit, optimized=False),
                            message=f'{sortby}, MAX {limit}')


@skip(cluster=True)
def testSortFieldWithoutAnyValueKeepsMatches(env):
    """A sort field no document has a value for has no numeric index to walk, and every match ties
    on it, so the query runs unoptimized rather than coming back empty."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TAG', 'SORTABLE')
    for i in range(5):
        conn.execute_command('HSET', f'd{i}', 's', f'v{i}')

    for sortby in [[('n', 'ASC')], [('n', 'DESC')], [('n', 'ASC'), ('s', 'DESC')],
                   [('n', 'DESC'), ('s', 'ASC')]]:
        for limit in [3, 5]:
            optimized = aggregate_sorted_keys(env, '*', sortby, limit, optimized=True)
            plain = aggregate_sorted_keys(env, '*', sortby, limit, optimized=False)
            env.assertEqual(len(optimized), limit, message=f'{sortby} lim={limit}')
            env.assertEqual(optimized, plain, message=f'{sortby} lim={limit}')


@skip(cluster=True)
def testMissingSortFieldCoverageMatchesPlain(env):
    """Compare WITHOUTCOUNT against plain WITHCOUNT in ASC and DESC when:
    (a) no matching doc has the sort field (while other docs in the index do),
    (b) only some matching docs have the sort field, and
    (c) all matching docs have the sort field.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TAG', 'SORTABLE',
            'grp', 'TAG')

    for i in range(6):
        conn.execute_command('HSET', f'none:{i}', 'grp', 'none', 's', f'v{i % 3}')
    for i in range(8):
        fields = ['grp', 'some', 's', f'v{i % 3}']
        if i % 2 == 0:
            fields += ['n', (i * 7) % 13]
        conn.execute_command('HSET', f'some:{i}', *fields)
    for i in range(6):
        conn.execute_command('HSET', f'all:{i}', 'grp', 'all', 'n', (i * 5) % 11, 's', f'v{i % 3}')

    sorts = [
        [('n', 'ASC')], [('n', 'DESC')],
        [('n', 'ASC'), ('s', 'ASC')], [('n', 'ASC'), ('s', 'DESC')],
        [('n', 'DESC'), ('s', 'ASC')], [('n', 'DESC'), ('s', 'DESC')],
    ]
    for grp in ('none', 'some', 'all'):
        query = f'@grp:{{{grp}}}'
        for sortby in sorts:
            for limit in (2, 4, 10):
                env.assertEqual(
                    aggregate_sorted_keys(env, query, sortby, limit, optimized=True),
                    aggregate_sorted_keys(env, query, sortby, limit, optimized=False),
                    message=f'grp={grp} sortby={sortby} MAX {limit}',
                )
        for direction in ('ASC', 'DESC'):
            for limit in (2, 4, 10):
                search = ['ft.search', 'idx', query, 'SORTBY', 'n', direction,
                          'LIMIT', 0, limit, 'NOCONTENT']
                env.assertEqual(
                    env.cmd(*search, 'WITHOUTCOUNT')[1:],
                    env.cmd(*search, 'WITHCOUNT')[1:],
                    message=f'search grp={grp} {direction} lim={limit}',
                )


@skip(cluster=True)
def testRangeOnSortFieldExcludesMatchesWithoutValue(env):
    """A range on the sort field requires a value, even once the optimizer lifts it out of the query
    to walk it, so a page short of LIMIT is not filled with matches lacking one."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT')
    conn.execute_command('HSET', 'a', 'n', 1, 't', 'foo')
    conn.execute_command('HSET', 'b', 't', 'foo')

    for query in ['foo @n:[0 2]', '@n:[0 0] | @n:[1 1]']:
        search = ['ft.search', 'idx', query, 'SORTBY', 'n', 'LIMIT', 0, 10, 'NOCONTENT', 'DIALECT', 2]
        env.assertEqual(env.cmd(*search, 'WITHOUTCOUNT')[1:], ['a'], message=query)
        env.assertEqual(env.cmd(*search)[1:], ['a'], message=query)


@skip(no_json=True, cluster=True)
def testMixedScalarAndArraySecondaryTagTieBreakMatchesPlain(env):
    """A JSON secondary TAG SORTABLE field mixing scalar strings and arrays must rank identically
    under WITHOUTCOUNT and WITHCOUNT (preserving IncompatibleAgainstString compatibility order)."""
    import json
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA',
               '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
               '$.s', 'AS', 's', 'TAG', 'SORTABLE').ok()
    conn.execute_command('JSON.SET', 'a', '$', json.dumps({'n': 0, 's': 'z'}))
    conn.execute_command('JSON.SET', 'b', '$', json.dumps({'n': 0, 's': ['a']}))

    for order in ('ASC', 'DESC'):
        base = ['FT.AGGREGATE', 'idx', '*', 'SORTBY', 4, '@n', 'ASC', '@s', order,
                'MAX', 1, 'LOAD', 1, '@__key', 'DIALECT', 3]
        opt = env.cmd(*base[:3], 'WITHOUTCOUNT', *base[3:])[1:]
        plain = env.cmd(*base[:3], 'WITHCOUNT', *base[3:])[1:]
        env.assertEqual(opt, plain, message=f's {order}')


@skip()  # TODO: solve flakiness (MOD-5257)
def testCoordinator(env):
    # separate test which only has queries with sortby since otherwise the coordinator has random results
    repeat = 10000
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT', 'tag', 'TAG')
    env.cmd('FT.CREATE', 'idx_sortable', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT', 'tag', 'TAG')

    words = ['hello', 'world', 'foo', 'bar', 'baz']
    for i in range(0, repeat, len(words)):
        for j in range(len(words)):
            conn.execute_command('hset', i + j, 't', words[j], 'tag', words[j], 'n', i % 1000 + j)

    limits = [[0, 5], [0, 30], [0, 150], [5, 5], [20, 30], [100, 10], [500, 1]]
    ranges = [[-5, 105], [0, 3], [30, 60], [-10, 5], [95, 110], [200, 300], [42, 42]]
    params = ['limit', 0 , 0]

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]
            for j in range(len(ranges)):
                rg = ranges[j]
                numRange = f'@n:[{rg[0]} {rg[1]}]'

                ### (1) TEXT and range with sort
                compare_optimized_to_not(env, ['ft.search', 'idx', 'foo ' + numRange, 'SORTBY', 'n'], params, 'case 1 ' + numRange)

                ### (3) TAG and range with sort
                compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo} ' + numRange, 'SORTBY', 'n'], params, 'case 3 ' + numRange)

                ### (5) numeric range with sort
                compare_optimized_to_not(env, ['ft.search', 'idx', numRange, 'SORTBY', 'n'], params, 'case 5 ' + numRange)

            ### (7) filter with sort
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', 'foo', 'SORTBY', 'n'], params, 'case 7')

            ### (9) no sort, no score, with sortby
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', '@tag:{foo}', 'SORTBY', 'n'], params, 'case 9')

            ### (11) wildcard with sort
            # Search only minimal number of ranges
            compare_optimized_to_not(env, ['ft.search', 'idx', '*', 'SORTBY', 'n'], params, 'case 11')

    # update parameters for ft.aggregate
    params = ['limit', 0 , 0, 'LOAD', 4, '@__key', '@n', '@t', '@tag']

    for _ in env.reloadingIterator():
        for i in range(len(limits)):
            params[1] = limits[i][0]
            params[2] = limits[i][1]

            for j in range(len(ranges)):
                rg = ranges[j]
                numRange = f'@n:[{rg[0]} {rg[1]}]'

                ### (1) TEXT and range with sort
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo ' + numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 1 ' + numRange)

                ### (3) TAG and range with sort
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo} ' + numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 3 ' + numRange)

                ### (5) numeric range with sort
                compare_optimized_to_not(env, ['ft.aggregate', 'idx', numRange, 'SORTBY', 2, '@n', 'ASC'], params, 'case 5 ' + numRange)

            ### (7) filter with sort ###
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', 'foo', 'SORTBY', 2, '@n', 'ASC'], params, 'case 7')

            ### (9) no sort, no score, with sortby
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '@tag:{foo}', 'SORTBY', 2, '@n', 'ASC'], params, 'case 9')

            ### (11) wildcard with sort
            # aggregate only minimal number of ranges
            compare_optimized_to_not(env, ['ft.aggregate', 'idx', '*', 'SORTBY', 2, '@n', 'ASC'], params, 'case 11')

def testVector():
    env = Env(moduleArgs='DEFAULT_DIALECT 2 _PRINT_PROFILE_CLOCK FALSE')
    conn = getConnectionByEnv(env)

    env.expect('FT.CREATE idx SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 t TEXT n NUMERIC').ok()
    conn.execute_command('hset', '1', 'v', 'bababaca', 't', "hello", 'n', 1)
    conn.execute_command('hset', '2', 'v', 'babababa', 't', "hello", 'n', 2)
    conn.execute_command('hset', '3', 'v', 'aabbaabb', 't', "hello", 'n', 3)
    conn.execute_command('hset', '4', 'v', 'bbaabbaa', 't', "hello world", 'n', 4)
    conn.execute_command('hset', '5', 'v', 'aaaabbbb', 't', "hello world", 'n', 5)

    search = ['FT.SEARCH', 'idx']
    profile = ['FT.PROFILE', 'idx', 'search', 'query']

    queries = [
        # ['(@t:hello world)=>[KNN 3 @v $vec]', 'SORTBY', '__v_score', 'PARAMS', '2', 'vec', 'aaaaaaaa'],
        ['(@t:hello @n:[1 4])=>[KNN 3 @v $vec]', 'SORTBY', 'n', 'PARAMS', '2', 'vec', 'aaaaaaaa'],
        ['@n:[1 4]=>[KNN 3 @v $vec]', 'PARAMS', '2', 'vec', 'aaaaaaaa'],
    ]

    for idx, query in enumerate(queries):
        # A query with a vector KNN should not be optimized, but should succeed
        env.assertEqual(conn.execute_command(*search, *query), conn.execute_command(*search, *query, 'WITHOUTCOUNT'), message=str(idx))
        if not env.isCluster():
            # Run the same query with profiling, and make sure the query is not optimized
            # (same iterators and pipeline should be used)
            env.assertEqual(conn.execute_command(*profile, *query), conn.execute_command(*profile, *query, 'WITHOUTCOUNT'), message=str(idx))

def testOptimizeArgs(env):
    ''' Test enabling/disabling optimization according to args and dialect '''

    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')
    for i in range(0, 20):
        conn.execute_command('HSET', i, 'n', i)
    query = ['FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', '0', '10']

    # DIALECT 4 ==> WITHOUTCOUNT (if not explicitly specified)
    env.assertEqual(conn.execute_command(*query, 'DIALECT', 4), conn.execute_command(*query, 'WITHOUTCOUNT'))
    env.assertNotEqual(conn.execute_command(*query, 'DIALECT', 4), conn.execute_command(*query, 'WITHCOUNT'))
    # DIALECT 4 and WITHCOUNT explicitly specified ==> WITHCOUNT
    env.assertEqual(conn.execute_command(*query, 'WITHCOUNT', 'DIALECT', 4), conn.execute_command(*query, 'WITHCOUNT'))
    env.assertNotEqual(conn.execute_command(*query, 'WITHCOUNT', 'DIALECT', 4), conn.execute_command(*query, 'WITHOUTCOUNT'))
    # DIALECT 3 ==> WITHCOUNT (if not explicitly specified)
    env.assertEqual(conn.execute_command(*query, 'DIALECT', 3), conn.execute_command(*query, 'WITHCOUNT'))
    env.assertNotEqual(conn.execute_command(*query, 'DIALECT', 3), conn.execute_command(*query, 'WITHOUTCOUNT'))
    # DIALECT 3 and WITHOUTCOUNT explicitly specified ==> WITHOUTCOUNT
    env.assertEqual(conn.execute_command(*query, 'WITHOUTCOUNT', 'DIALECT', 3), conn.execute_command(*query, 'WITHOUTCOUNT'))
    env.assertNotEqual(conn.execute_command(*query, 'WITHOUTCOUNT', 'DIALECT', 3), conn.execute_command(*query, 'WITHCOUNT'))

def testOptimizeArgsDefault():
    ''' Test enabling/disabling optimization according to args and default dialect '''

    env = Env(moduleArgs='DEFAULT_DIALECT 4')
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC')
    for i in range(0, 20):
        conn.execute_command('HSET', i, 'n', i)
    query = ['FT.SEARCH', 'idx', '*', 'NOCONTENT', 'LIMIT', '0', '10']

    # DEFAULT DIALECT 4 ==> WITHOUTCOUNT (if not explicitly specified)
    env.assertEqual(conn.execute_command(*query), conn.execute_command(*query, 'WITHOUTCOUNT'))
    env.assertNotEqual(conn.execute_command(*query), conn.execute_command(*query, 'WITHCOUNT'))
    # DEFAULT DIALECT 4 and WITHCOUNT explicitly specified ==> WITHCOUNT
    env.assertEqual(conn.execute_command(*query, 'WITHCOUNT'), conn.execute_command(*query, 'WITHCOUNT'))
    env.assertNotEqual(conn.execute_command(*query, 'WITHCOUNT'), conn.execute_command(*query, 'WITHOUTCOUNT'))


def testUnfilteredUnscoredAfterHeavyDeletions(env):
    ''' Unfiltered SORTBY with LIMIT > live_docs after heavy deletions matches WITHCOUNT '''
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TAG')

    # Advance max_doc_id well past live doc count.
    for i in range(500):
        conn.execute_command('HSET', f'tmp:{i}', 'n', i)
    for i in range(500):
        conn.execute_command('DEL', f'tmp:{i}')

    # Case 1: all live docs have `n`, LIMIT > live_docs (O(1) short-circuit path).
    for i in range(5):
        conn.execute_command('HSET', f'val:{i}', 'n', i * 10)
    for direction in ('ASC', 'DESC'):
        plain = conn.execute_command(
            'FT.SEARCH', 'idx', '*', 'SORTBY', 'n', direction,
            'LIMIT', '0', '20', 'NOCONTENT', 'WITHCOUNT',
        )
        opt = conn.execute_command(
            'FT.SEARCH', 'idx', '*', 'SORTBY', 'n', direction,
            'LIMIT', '0', '20', 'NOCONTENT', 'WITHOUTCOUNT',
        )
        env.assertEqual(opt[1:], plain[1:])

    # Case 2: some live docs lack `n` (DocTable_ForEachLiveId enumeration path).
    for i in range(4):
        conn.execute_command('HSET', f'miss:{i}', 't', 'onlytag')
    for direction in ('ASC', 'DESC'):
        plain = conn.execute_command(
            'FT.SEARCH', 'idx', '*', 'SORTBY', 'n', direction,
            'LIMIT', '0', '20', 'NOCONTENT', 'WITHCOUNT',
        )
        opt = conn.execute_command(
            'FT.SEARCH', 'idx', '*', 'SORTBY', 'n', direction,
            'LIMIT', '0', '20', 'NOCONTENT', 'WITHOUTCOUNT',
        )
        env.assertEqual(opt[1:], plain[1:])


@skip(no_json=True)
def testJsonArraySinglePathNotBoundedByIntersection(env):
    ''' JSON single-result path $.n can still hold an array [0, 10]; @n:[0 0] @n:[10 10] must match '''
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'JSON', 'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE').ok()
    conn.execute_command('JSON.SET', 'doc:1', '$', '{"n":[0,10]}')
    for direction in ('ASC', 'DESC'):
        plain = conn.execute_command(
            'FT.SEARCH', 'idx', '@n:[0 0] @n:[10 10]', 'SORTBY', 'n', direction,
            'LIMIT', '0', '5', 'NOCONTENT', 'WITHCOUNT', 'DIALECT', '3',
        )
        opt = conn.execute_command(
            'FT.SEARCH', 'idx', '@n:[0 0] @n:[10 10]', 'SORTBY', 'n', direction,
            'LIMIT', '0', '5', 'NOCONTENT', 'WITHOUTCOUNT', 'DIALECT', '3',
        )
        env.assertEqual(plain[1:], ['doc:1'])
        env.assertEqual(opt[1:], plain[1:])


def testLoadAliasOverwritingSortKeyDisablesOptimizer(env):
    ''' LOAD 3 @m AS s before SORTBY 4 @n ASC @s ASC MAX 1 must use the aliased value '''
    conn = getConnectionByEnv(env)
    env.cmd(
        'FT.CREATE', 'idx', 'SCHEMA',
        'n', 'NUMERIC', 'SORTABLE',
        's', 'NUMERIC', 'SORTABLE',
        'm', 'NUMERIC', 'SORTABLE',
    )
    conn.execute_command('HSET', 'a', 'n', 0, 's', 1, 'm', 10)
    conn.execute_command('HSET', 'b', 'n', 0, 's', 2, 'm', 0)
    plain = conn.execute_command(
        'FT.AGGREGATE', 'idx', '*', 'WITHCOUNT',
        'LOAD', '4', '@__key', '@m', 'AS', 's',
        'SORTBY', '4', '@n', 'ASC', '@s', 'ASC', 'MAX', '1',
    )
    opt = conn.execute_command(
        'FT.AGGREGATE', 'idx', '*', 'WITHOUTCOUNT',
        'LOAD', '4', '@__key', '@m', 'AS', 's',
        'SORTBY', '4', '@n', 'ASC', '@s', 'ASC', 'MAX', '1',
    )
    env.assertEqual(opt[1:], plain[1:])


def testAggregateWithoutCountUsesOptimizerUnderDialect2(env):
    ''' Explicit WITHOUTCOUNT on FT.AGGREGATE must reach shards (and run OPTIMIZER) under DIALECT 2 '''
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 'm', 'NUMERIC', 'SORTABLE')
    for i in range(100):
        conn.execute_command('HSET', f'd:{i}', 'n', i // 2, 'm', i % 2)

    prof = env.cmd(
        'FT.PROFILE', 'idx', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '5', 'DIALECT', '2',
    )
    env.assertIn('OPTIMIZER', str(prof[1]), message=prof)

    opt = env.cmd(
        'FT.AGGREGATE', 'idx', '*', 'WITHOUTCOUNT',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '5', 'LOAD', '1', '@__key', 'DIALECT', '2',
    )
    plain = env.cmd(
        'FT.AGGREGATE', 'idx', '*', 'WITHCOUNT',
        'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '5', 'LOAD', '1', '@__key', 'DIALECT', '2',
    )
    env.assertEqual(opt[1:], plain[1:])


def testLoadedTieBreakKeyMatchesPlain(env):
    ''' LOAD @s and LOAD * before multi-key SORTBY must match WITHCOUNT on raw loaded values '''
    conn = getConnectionByEnv(env)

    # 1. Mixed-case TEXT SORTABLE tie-break key: LOAD 1 @s and LOAD *
    env.cmd('FT.CREATE', 'idx_txt', 'PREFIX', '1', 'd:',
            'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 's', 'TEXT', 'SORTABLE')
    conn.execute_command('HSET', 'd:1', 'n', 1, 's', 'a')
    conn.execute_command('HSET', 'd:2', 'n', 1, 's', 'B')
    for load_args in (['LOAD', '1', '@s'], ['LOAD', '*']):
        for direction in ('ASC', 'DESC'):
            plain = env.cmd(
                'FT.AGGREGATE', 'idx_txt', '*', 'WITHCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            opt = env.cmd(
                'FT.AGGREGATE', 'idx_txt', '*', 'WITHOUTCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            env.assertEqual(opt[1:], plain[1:], message=f'txt {load_args} {direction}')

    # 2. Same through a schema alias (ftitle AS s)
    env.cmd('FT.CREATE', 'idx_alias', 'PREFIX', '1', 'a:',
            'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 'ftitle', 'AS', 's', 'TEXT', 'SORTABLE')
    conn.execute_command('HSET', 'a:1', 'n', 1, 'ftitle', 'a')
    conn.execute_command('HSET', 'a:2', 'n', 1, 'ftitle', 'B')
    for load_args in (['LOAD', '1', '@s'], ['LOAD', '*']):
        for direction in ('ASC', 'DESC'):
            plain = env.cmd(
                'FT.AGGREGATE', 'idx_alias', '*', 'WITHCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            opt = env.cmd(
                'FT.AGGREGATE', 'idx_alias', '*', 'WITHOUTCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            env.assertEqual(opt[1:], plain[1:], message=f'alias {load_args} {direction}')

    # 3. NUMERIC SORTABLE tie-break key:
    #    - LOAD * must match WITHCOUNT ("10" < "2" as strings)
    #    - Named LOAD 1 @m keeps the optimizer enabled and matches WITHCOUNT
    env.cmd('FT.CREATE', 'idx_num', 'PREFIX', '1', 'm:',
            'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 'm', 'NUMERIC', 'SORTABLE')
    conn.execute_command('HSET', 'm:1', 'n', 1, 'm', 2)
    conn.execute_command('HSET', 'm:2', 'n', 1, 'm', 10)
    conn.execute_command('HSET', 'm:3', 'n', 1, 'm', '1e3')
    conn.execute_command('HSET', 'm:4', 'n', 1, 'm', '+7')
    for direction in ('ASC', 'DESC'):
        plain = env.cmd(
            'FT.AGGREGATE', 'idx_num', '*', 'WITHCOUNT', 'LOAD', '*',
            'SORTBY', '4', '@n', 'ASC', '@m', direction, 'MAX', '1',
        )
        opt = env.cmd(
            'FT.AGGREGATE', 'idx_num', '*', 'WITHOUTCOUNT', 'LOAD', '*',
            'SORTBY', '4', '@n', 'ASC', '@m', direction, 'MAX', '1',
        )
        env.assertEqual(opt[1:], plain[1:], message=f'num LOAD * {direction}')

        for load_args in (['LOAD', '1', '@m'], ['LOAD', '2', '@__key', '@m']):
            plain = env.cmd(
                'FT.AGGREGATE', 'idx_num', '*', 'WITHCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@m', direction, 'MAX', '3',
            )
            opt = env.cmd(
                'FT.AGGREGATE', 'idx_num', '*', 'WITHOUTCOUNT', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@m', direction, 'MAX', '3',
            )
            env.assertEqual(opt[1:], plain[1:], message=f'num {load_args} {direction}')
    if not env.isCluster():
        prof = env.cmd(
            'FT.PROFILE', 'idx_num', 'AGGREGATE', 'QUERY', '*', 'WITHOUTCOUNT',
            'LOAD', '1', '@m', 'SORTBY', '4', '@n', 'ASC', '@m', 'ASC', 'MAX', '3',
        )
        env.assertIn('OPTIMIZER', str(prof[1]), message=prof)


@skip(no_json=True)
def testLoadedTieBreakKeyJsonGuard(env):
    ''' JSON $.s / alias LOAD before multi-key SORTBY matches WITHCOUNT '''
    conn = getConnectionByEnv(env)
    env.expect(
        'FT.CREATE', 'idx_jload', 'ON', 'JSON', 'PREFIX', '1', 'j:',
        'SCHEMA', '$.n', 'AS', 'n', 'NUMERIC', 'SORTABLE',
        '$.s', 'AS', 's', 'TEXT', 'SORTABLE',
    ).ok()
    conn.execute_command('JSON.SET', 'j:1', '$', '{"n":1,"s":"a"}')
    conn.execute_command('JSON.SET', 'j:2', '$', '{"n":1,"s":"B"}')
    for load_args in (['LOAD', '1', '@s'], ['LOAD', '1', '$.s'], ['LOAD', '*']):
        for direction in ('ASC', 'DESC'):
            plain = env.cmd(
                'FT.AGGREGATE', 'idx_jload', '*', 'WITHCOUNT', 'DIALECT', '3', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            opt = env.cmd(
                'FT.AGGREGATE', 'idx_jload', '*', 'WITHOUTCOUNT', 'DIALECT', '3', *load_args,
                'SORTBY', '4', '@n', 'ASC', '@s', direction, 'MAX', '1',
            )
            env.assertEqual(opt[1:], plain[1:], message=f'json {load_args} {direction}')


@skip(cluster=False)
def testMultiKeySortAcrossShards():
    ''' Multi-key SORTBY merges rows across 3 shards for *, range, and lifted keyset unions '''
    env = Env(shardsCount=3, protocol=2)
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA',
            'created', 'NUMERIC', 'SORTABLE', 'id', 'NUMERIC', 'SORTABLE', 't', 'TAG')
    tags = list(distinct_shard_tags(conn))  # one hash tag per shard
    docs = [(i // 3, i, 'x' if i % 2 == 0 else 'y') for i in range(300)]  # (created, id, t)
    for created, i, t in docs:
        # doc i lives on shard i % 3, so every shard holds part of the top 10
        conn.execute_command('HSET', f'{{{tags[i % 3]}}}:{i}', 'created', created, 'id', i, 't', t)

    queries = [
        ('*', lambda d: True),
        ('@created:[(50 +inf]', lambda d: d[0] > 50),
        ('(@created:[(50 +inf]) | (@created:[50 50] @id:[(150 +inf])',
         lambda d: d[0] > 50 or (d[0] == 50 and d[1] > 150)),
        ('@t:{x} ((@created:[(50 +inf]) | (@created:[50 50] @id:[(150 +inf]))',
         lambda d: d[2] == 'x' and (d[0] > 50 or (d[0] == 50 and d[1] > 150))),
        ('(@created:[(20 (70]) | (@created:[20 20] @id:[(60 +inf]) | (@created:[70 70] @id:[-inf (211])',
         lambda d: (20 < d[0] < 70) or (d[0] == 20 and d[1] > 60) or (d[0] == 70 and d[1] < 211)),
        ('@created:[10 30] | @created:[25 50]',
         lambda d: 10 <= d[0] <= 50),
    ]
    for query, matches in queries:
        for order, reverse in (('ASC', False), ('DESC', True)):
            expected = [i for _, i, _ in sorted(filter(matches, docs), reverse=reverse)[:10]]
            for flag in (['WITHOUTCOUNT'], ['WITHCOUNT'], ['DIALECT', 4]):
                res = env.cmd('FT.AGGREGATE', 'idx', query, *flag, 'LOAD', 1, '@id',
                              'SORTBY', 4, '@created', order, '@id', order, 'MAX', 10)
                ids = [int(row[row.index('id') + 1]) for row in res[1:]]
                env.assertEqual(ids, expected, message=f'{query} {order} {flag}')


def testNestedUnionWithPositionalConstraintsNotLifted(env):
    ''' Nested union inside a positional query (SLOP 0 INORDER) must keep positional join '''
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE', 't', 'TEXT')
    conn.execute_command('HSET', 'wrong_order', 'n', 0, 't', 'bar foo')
    conn.execute_command('HSET', 'right_order', 'n', 0, 't', 'foo bar')
    conn.execute_command('HSET', 'tail_doc', 'n', 5, 't', 'foo')
    for direction in ('ASC', 'DESC'):
        plain = conn.execute_command(
            'FT.SEARCH', 'idx', 'foo (@n:[(0 +inf] | (@n:[0 0] bar))',
            'SLOP', '0', 'INORDER', 'SORTBY', 'n', direction,
            'LIMIT', '0', '10', 'NOCONTENT', 'WITHCOUNT',
        )
        opt = conn.execute_command(
            'FT.SEARCH', 'idx', 'foo (@n:[(0 +inf] | (@n:[0 0] bar))',
            'SLOP', '0', 'INORDER', 'SORTBY', 'n', direction,
            'LIMIT', '0', '10', 'NOCONTENT', 'WITHOUTCOUNT',
        )
        env.assertNotIn('wrong_order', plain[1:])
        env.assertEqual(opt[1:], plain[1:])


def testDisjointPureUnionNotLifted(env):
    ''' Disjoint pure numeric ranges (@n:[0 0] | @n:[1000 1000]) match WITHCOUNT without lifting '''
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'n', 'NUMERIC', 'SORTABLE')
    for i in range(0, 1001, 10):
        conn.execute_command('HSET', f'd:{i}', 'n', i)
    for direction in ('ASC', 'DESC'):
        plain = conn.execute_command(
            'FT.SEARCH', 'idx', '@n:[0 0] | @n:[1000 1000]',
            'SORTBY', 'n', direction, 'LIMIT', '0', '5', 'NOCONTENT', 'WITHCOUNT',
        )
        opt = conn.execute_command(
            'FT.SEARCH', 'idx', '@n:[0 0] | @n:[1000 1000]',
            'SORTBY', 'n', direction, 'LIMIT', '0', '5', 'NOCONTENT', 'WITHOUTCOUNT',
        )
        env.assertEqual(opt[1:], plain[1:])


@skip(cluster=True)
def testOptimizerLiftedKeysetUnionEdgeCases(env):
    """Edge cases for lifted keyset/lexicographic unions:
    - field-scoped unions and outer field-scoped phrases preserve `fieldMask`,
    - empty/inverted union branches are not lifted,
    - contiguous pure numeric unions lift directly with no residual child, whereas an open-point
      gap stays an indexed UNION,
    - two intersected keyset unions tighten walk bounds in both ASC and DESC (including disjoint),
    - WITHCURSOR pagination over a lifted union drains every chunk cleanly.
    """
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA',
            'a', 'NUMERIC', 'SORTABLE',
            'b', 'NUMERIC', 'SORTABLE',
            't1', 'TEXT', 't2', 'TEXT',
            'grp', 'TAG')

    # Seed boundary docs where `hello` sits only in `t2` (must be excluded by `@t1:...`) vs `t1`.
    conn.execute_command('HSET', 'wrong_field', 'a', 10, 'b', 1, 't1', 'world', 't2', 'hello', 'grp', 'g')
    conn.execute_command('HSET', 'right_field', 'a', 10, 'b', 2, 't1', 'world hello', 't2', 'other', 'grp', 'g')
    conn.execute_command('HSET', 'missing_world', 'a', 10, 'b', 3, 't1', 'hello', 't2', 'world', 'grp', 'g')
    for i in range(1, 30):
        conn.execute_command('HSET', f'd{i:02d}', 'a', i, 'b', i % 5,
                             't1', 'world' if i % 2 == 0 else 'other',
                             't2', 'hello',
                             'grp', 'g' if i % 2 == 0 else 'h')

    # 1. Text predicates on the boundary branch (both DIALECT 1 field-scoped unions/phrases
    #    and DIALECT 2/4 `@t1:hello` / `INFIELDS 1 t1`) preserve field scoping.
    d1_scoped_union = '@t1:(@a:[(10 +inf] | (@a:[10 10] hello))'
    d1_scoped_phrase = '@t1:(world (@a:[(10 +inf] | (@a:[10 10] hello)))'
    for q in (d1_scoped_union, d1_scoped_phrase):
        for direction in ('ASC', 'DESC'):
            opt = env.cmd('FT.AGGREGATE', 'idx', q, 'WITHOUTCOUNT', 'DIALECT', '1',
                          'SORTBY', '4', '@a', direction, '@b', direction, 'MAX', '5',
                          'LOAD', '1', '@__key')
            plain = env.cmd('FT.AGGREGATE', 'idx', q, 'WITHCOUNT', 'DIALECT', '1',
                            'SORTBY', '4', '@a', direction, '@b', direction, 'MAX', '5',
                            'LOAD', '1', '@__key')
            opt_keys = [row[row.index('__key') + 1] for row in opt[1:]]
            plain_keys = [row[row.index('__key') + 1] for row in plain[1:]]
            env.assertEqual(opt_keys, plain_keys, message=f'D1 {q} {direction}')
            env.assertNotIn('wrong_field', opt_keys, message=f'D1 {q} {direction} leaked t2 match')
        opt_asc = env.cmd('FT.AGGREGATE', 'idx', q, 'WITHOUTCOUNT', 'DIALECT', '1',
                          'SORTBY', '4', '@a', 'ASC', '@b', 'ASC', 'MAX', '5',
                          'LOAD', '1', '@__key')
        env.assertIn('right_field', [row[row.index('__key') + 1] for row in opt_asc[1:]],
                     message=f'D1 {q} ASC missing right_field')
    d1_phrase_asc = env.cmd('FT.AGGREGATE', 'idx', d1_scoped_phrase, 'WITHOUTCOUNT', 'DIALECT', '1',
                            'SORTBY', '4', '@a', 'ASC', '@b', 'ASC', 'MAX', '10',
                            'LOAD', '1', '@__key')
    env.assertNotIn('missing_world', [row[row.index('__key') + 1] for row in d1_phrase_asc[1:]])

    d2_union = '@a:[(10 +inf] | (@a:[10 10] @t1:hello)'
    d2_phrase = '@t1:world (@a:[(10 +inf] | (@a:[10 10] @t1:hello))'
    for q in (d2_union, d2_phrase):
        for direction in ('ASC', 'DESC'):
            opt = aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 5, optimized=True)
            plain = aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 5, optimized=False)
            env.assertEqual(opt, plain, message=f'{q} {direction}')
            env.assertNotIn('wrong_field', opt, message=f'{q} {direction} leaked t2 match')
    env.assertIn('right_field', aggregate_sorted_keys(env, d2_union, [('a', 'ASC'), ('b', 'ASC')], 5, optimized=True))
    env.assertNotIn('missing_world',
                    aggregate_sorted_keys(env, d2_phrase, [('a', 'ASC'), ('b', 'ASC')], 10, optimized=True))
    scoped_prof = to_dict(aggregate_profile(env, d2_union, [('a', 'ASC'), ('b', 'ASC')], optimized=True))
    env.assertEqual(scoped_prof['Type'], 'OPTIMIZER', message=scoped_prof)
    env.assertNotIn('Child iterator', scoped_prof, message=scoped_prof)

    # FT.SEARCH with INFIELDS 1 t1 over a lifted text-boundary union.
    infields_q = '@a:[(10 +inf] | (@a:[10 10] hello)'
    for direction in ('ASC', 'DESC'):
        opt = env.cmd('FT.SEARCH', 'idx', infields_q, 'INFIELDS', '1', 't1',
                      'SORTBY', 'a', direction, 'LIMIT', '0', '5', 'NOCONTENT', 'WITHOUTCOUNT')
        plain = env.cmd('FT.SEARCH', 'idx', infields_q, 'INFIELDS', '1', 't1',
                        'SORTBY', 'a', direction, 'LIMIT', '0', '5', 'NOCONTENT', 'WITHCOUNT')
        env.assertEqual(opt[1:], plain[1:], message=f'INFIELDS {direction}')
        env.assertNotIn('wrong_field', opt[1:], message=f'INFIELDS {direction} leaked t2')

    # 2. Empty/inverted union branches (open-point intervals or disjoint intersections) must NOT
    #    be lifted and must match WITHCOUNT.
    for q in (
        '@a:[(10 10] | (@a:[5 15] @b:[1 1])',
        '@a:[(10 (10] | (@a:[5 15] @b:[1 1])',
        '(@a:[0 5] @a:[10 15]) | @a:[5 10]',
    ):
        for direction in ('ASC', 'DESC'):
            env.assertEqual(
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=True),
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=False),
                message=f'empty-branch {q} {direction}',
            )
        prof = to_dict(aggregate_profile(env, q, [('a', 'ASC'), ('b', 'ASC')], optimized=True))
        env.assertEqual(prof['Type'], 'OPTIMIZER', message=prof)
        env.assertEqual(to_dict(prof['Child iterator'])['Type'], 'UNION', message=f'{q}: {prof}')

    # 3. Contiguous pure numeric unions lift directly with no child; an open-point gap does not.
    for q in ('@a:[1 10] | @a:[5 20]', '@a:[1 10] | @a:[(10 20]'):
        prof = to_dict(aggregate_profile(env, q, [('a', 'ASC'), ('b', 'ASC')], optimized=True))
        env.assertEqual(prof['Type'], 'OPTIMIZER', message=prof)
        env.assertNotIn('Child iterator', prof, message=f'{q}: {prof}')
        for direction in ('ASC', 'DESC'):
            env.assertEqual(
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=True),
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=False),
                message=f'contiguous {q} {direction}',
            )
    gap_q = '@a:[1 (10] | @a:[(10 20]'
    gap_prof = to_dict(aggregate_profile(env, gap_q, [('a', 'ASC'), ('b', 'ASC')], optimized=True))
    env.assertEqual(to_dict(gap_prof['Child iterator'])['Type'], 'UNION', message=gap_prof)
    for direction in ('ASC', 'DESC'):
        env.assertEqual(
            aggregate_sorted_keys(env, gap_q, [('a', direction), ('b', direction)], 10, optimized=True),
            aggregate_sorted_keys(env, gap_q, [('a', direction), ('b', direction)], 10, optimized=False),
            message=f'gap {direction}',
        )

    # 4. Two intersected keyset unions (overlapping and disjoint) in ASC and DESC.
    two_unions = (
        '(@a:[(10 +inf] | (@a:[10 10] @b:[(1 +inf])) '
        '(@a:[-inf (20] | (@a:[20 20] @b:[-inf (3]))'
    )
    disjoint_unions = (
        '(@a:[(25 +inf] | (@a:[25 25] @b:[(1 +inf])) '
        '(@a:[-inf (5] | (@a:[5 5] @b:[-inf (2]))'
    )
    for q in (two_unions, disjoint_unions):
        for direction in ('ASC', 'DESC'):
            env.assertEqual(
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=True),
                aggregate_sorted_keys(env, q, [('a', direction), ('b', direction)], 10, optimized=False),
                message=f'two-unions {q} {direction}',
            )
    env.assertEqual(
        aggregate_sorted_keys(env, disjoint_unions, [('a', 'ASC'), ('b', 'ASC')], 10, optimized=True),
        [],
    )

    # 5. WITHCURSOR pagination over a lifted union (both unfiltered and outer-filtered).
    for q in (
        '@a:[(10 +inf] | (@a:[10 10] @b:[(1 +inf])',
        '@grp:{g} (@a:[(10 +inf] | (@a:[10 10] @b:[(1 +inf]))',
    ):
        expected = aggregate_sorted_keys(env, q, [('a', 'ASC'), ('b', 'ASC')], 7, optimized=False)
        res, cid = env.cmd(
            'FT.AGGREGATE', 'idx', q, 'WITHOUTCOUNT', 'WITHCURSOR', 'COUNT', '2',
            'SORTBY', '4', '@a', 'ASC', '@b', 'ASC', 'MAX', '7', 'LOAD', '1', '@__key',
        )
        env.assertNotEqual(cid, 0, message=f'expected live cursor for {q}')
        collected = [row[row.index('__key') + 1] for row in res[1:]]
        while cid != 0:
            res, cid = env.cmd('FT.CURSOR', 'READ', 'idx', cid, 'COUNT', '2')
            collected.extend(row[row.index('__key') + 1] for row in res[1:])
        env.assertEqual(collected, expected, message=f'cursor {q}')


@skip(cluster=True)
def testOptimizerLiftedUnionHeavyBoundaryBucket(env):
    """A large boundary bucket where almost every doc fails the boundary filter must expand
    cleanly into the unconditional tail in both ASC and DESC."""
    conn = getConnectionByEnv(env)
    env.cmd('FT.CREATE', 'idx', 'SCHEMA', 'a', 'NUMERIC', 'SORTABLE', 'b', 'NUMERIC', 'SORTABLE')

    pipe = conn.pipeline(transaction=False)
    for i in range(2000):
        pipe.execute_command('HSET', f'bnd:{i:04d}', 'a', 10, 'b', i)
    for i in range(1, 25):
        pipe.execute_command('HSET', f'hi:{i:02d}', 'a', 10 + i, 'b', 0)
        pipe.execute_command('HSET', f'lo:{i:02d}', 'a', 10 - i, 'b', 0)
    pipe.execute()

    cases = [
        # Only 1 doc in the 2000-doc boundary bucket matches (`b == 1999`), rest come from tail.
        ('@a:[(10 +inf] | (@a:[10 10] @b:[(1998 +inf])', [('a', 'ASC'), ('b', 'ASC')],
         ['bnd:1999', 'hi:01', 'hi:02', 'hi:03', 'hi:04']),
        # Zero docs in the 2000-doc boundary bucket match; all 5 come from tail.
        ('@a:[(10 +inf] | (@a:[10 10] @b:[(9999 +inf])', [('a', 'ASC'), ('b', 'ASC')],
         ['hi:01', 'hi:02', 'hi:03', 'hi:04', 'hi:05']),
        # Same in DESC order: only 1 boundary match (`b == 0`), rest from `a < 10`.
        ('@a:[-inf (10] | (@a:[10 10] @b:[-inf (1])', [('a', 'DESC'), ('b', 'DESC')],
         ['bnd:0000', 'lo:01', 'lo:02', 'lo:03', 'lo:04']),
    ]
    for q, sortby, expected in cases:
        opt = aggregate_sorted_keys(env, q, sortby, 5, optimized=True)
        plain = aggregate_sorted_keys(env, q, sortby, 5, optimized=False)
        env.assertEqual(opt, expected, message=f'{q} exact')
        env.assertEqual(opt, plain, message=f'{q} parity')
