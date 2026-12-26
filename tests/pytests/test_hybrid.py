# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import numpy as np
from RLTest import Env
from common import *
from utils.hybrid import *


# =============================================================================
# HYBRID SEARCH TESTS CLASS
# =============================================================================

class testHybridSearch:
    '''
    Run all hybrid search tests on a single env without taking
    env down between tests. The test data is created once in __init__.
    '''
    def __init__(self):
        self.env = Env()
        self.dim = 128
        self.index_name = "idx"
        self._create_index(self.index_name, self.dim)
        self._generate_hybrid_test_data(self.dim)
        self.vector_blob = create_np_array_typed([2.3] * self.dim).tobytes()


    def _create_index(self, index_name: str, dim: int, prefix: str = None):
        """Create index with vector, text, numeric and tag fields"""
        data_type = "FLOAT32"
        try:
            self.env.cmd('FT.DROPINDEX', index_name)
        except:
            pass  # Index doesn't exist, which is fine
        cmd = [
            'FT.CREATE', index_name, 'SCHEMA',
            'vector', 'VECTOR', 'FLAT', '6', 'TYPE', data_type, 'DIM', dim,
            'DISTANCE_METRIC', 'L2',
            'vector_hnsw', 'VECTOR', 'HNSW', '6', 'TYPE', data_type, 'DIM', dim,
            'DISTANCE_METRIC', 'COSINE',
            'text', 'TEXT',
            'number', 'NUMERIC',
            'tag', 'TAG'
        ]
        if prefix:
            # insert prefix before SCHEMA
            cmd[2:2] = ['PREFIX', 1, prefix]
        self.env.expect(*cmd).ok()


    def _generate_hybrid_test_data(self, dim: int):
        """
        Generate sample data for hybrid search tests.
        This runs once when the class is instantiated.
        """
        num_vectors = 10
        # Generate and load data
        np.random.seed(42)  # For reproducibility
        conn = getConnectionByEnv(self.env)
        p = conn.pipeline(transaction=False)

        words = ["zero", "one", "two", "three", "four", "five", "six", "seven",
                 "eight", "nine"]

        for i in range(1, num_vectors + 1):
            # Generate field values

            if i % 2 == 0:
                tag_value = "even"
            else:
                tag_value = "odd"

            text_value = f"{(words[i % len(words)] + ' ') * i} {tag_value}"

            # Create documents with only text
            p.execute_command('HSET', f'text_{i:02d}',
                              'text', f'text {text_value}',
                              'number', i,
                              'tag', tag_value)

            # Create documents with only vector
            vector_value_1 = np.random.rand(dim).astype(np.float32).tobytes()
            p.execute_command('HSET', f'vector_{i:02d}',
                              'vector', vector_value_1,
                              'vector_hnsw', vector_value_1,
                              'number', i, 'tag', tag_value)

            # Create documents with both vector and text data
            vector_value_2 = np.random.rand(dim).astype(np.float32).tobytes()
            p.execute_command('HSET', f'both_{i:02d}',
                              'vector', vector_value_2,
                              'vector', vector_value_2,
                              'text', f'both {text_value}',
                              'number', i,
                              'tag', tag_value)

        p.execute()

    ############################################################################
    # KNN Vector search tests
    ############################################################################
    def test_knn_single_token_search(self):
        """Test hybrid search using KNN + single token search scenario"""
        scenario = {
            "hybrid_query": "SEARCH two VSIM @vector $BLOB LIMIT 0 11",
            "search_equivalent": "two",
            "vector_equivalent": "*=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)
    def test_knn_wildcard_search(self):
        # skipping due to MOD-12377
        raise SkipTest()
        """Test hybrid search using KNN + wildcard search scenario"""
        scenario = {
            "hybrid_query": "SEARCH * YIELD_SCORE_AS search_score \
                VSIM @vector $BLOB YIELD_SCORE_AS vector_score",
            "search_equivalent": "*",
            "vector_equivalent": "*=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        if CLUSTER:
            # Create prefixed index to avoid tied scores
            self._create_index('prefixed_idx', self.dim, prefix="both_")
            waitForIndex(self.env, 'prefixed_idx')
            run_test_scenario(self.env, 'prefixed_idx', scenario, self.vector_blob)
        else:
            run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_custom_k(self):
        """Test hybrid search using KNN with custom k scenario"""
        scenario = {
            "hybrid_query": f"SEARCH 'odd text' \
                VSIM @vector $BLOB KNN 2 K 5",
            "search_equivalent": 'odd text',
            "vector_equivalent": "*=>[KNN 5 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_custom_rrf_constant(self):
        """Test hybrid search using KNN with custom RRF CONSTANT"""
        scenario = {
            "hybrid_query": f"SEARCH 'even text' \
                VSIM @vector $BLOB KNN 2 K 10 COMBINE RRF 2 CONSTANT 50",
            "search_equivalent": 'even text',
            "vector_equivalent": "*=>[KNN 10 @vector $BLOB AS vector_distance]",
            "rrf_constant": 50
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_custom_rrf_window(self):
        """Test hybrid search using KNN with custom RRF WINDOW"""
        scenario = {
            "hybrid_query": f"SEARCH 'odd text' \
                VSIM @vector $BLOB KNN 2 K 10 COMBINE RRF 2 WINDOW 2",
            "search_equivalent": 'odd text',
            "vector_equivalent": "*=>[KNN 10 @vector $BLOB AS vector_distance]",
            "vector_suffix": "LIMIT 0 2"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_ef_runtime(self):
        """Test hybrid search using KNN + EF_RUNTIME parameter"""
        scenario = {
            "hybrid_query": "SEARCH 'even @text:(text)' VSIM @vector_hnsw $BLOB KNN 4 K 10 EF_RUNTIME 100",
            "search_equivalent": "even @text:(text)",
            "vector_equivalent": "*=>[KNN 10 @vector_hnsw $BLOB EF_RUNTIME 100]=>{$YIELD_DISTANCE_AS: vector_distance}"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    # TODO: Enable this test after adding support for YIELD_SCORE_AS in VSIM
    def test_knn_yield_score_as(self):
         """Test hybrid search using KNN + YIELD_SCORE_AS parameter"""
         scenario = {
             "hybrid_query": "SEARCH '@text:even ~@text:(text)' VSIM @vector $BLOB KNN 2 K 10 YIELD_SCORE_AS vector_distance",
             "search_equivalent": "@text:even ~@text:(text)",
             "vector_equivalent": "*=>[KNN 10 @vector $BLOB]=>{$YIELD_DISTANCE_AS: vector_distance}"
         }
         run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_text_vector_prefilter(self):
        """Test hybrid search using KNN + VSIM text prefilter"""
        scenario = {
            "hybrid_query": "SEARCH '@text:(even text)' VSIM @vector $BLOB FILTER @text:(two|four|six)",
            "search_equivalent": "@text:(even text)",
            "vector_equivalent": "(@text:(two|four|six))=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_numeric_vector_prefilter(self):
        """Test hybrid search using KNN + numeric prefilter"""
        scenario = {
            "hybrid_query": "SEARCH '(even text)' VSIM @vector $BLOB FILTER '@number:[2 5]'",
            "search_equivalent": "(even text)",
            "vector_equivalent": "(@number:[2 5])=>[KNN 10 @vector $BLOB AS vector_distance]",
            "vector_suffix": "LIMIT 0 10"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_tag_vector_prefilter(self):
        """Test hybrid search using KNN + tag prefilter"""
        scenario = {
            "hybrid_query": "SEARCH '@text:(even) ~@text:(text)' VSIM @vector $BLOB FILTER @tag:{odd}",
            "search_equivalent": "@text:(even) ~@text:(text)",
            "vector_equivalent": "(@tag:{odd})=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_no_vector_results(self):
        """Test hybrid search using KNN + vector prefilter that returns zero results"""
        scenario = {
            "hybrid_query": "SEARCH '@text:(even text)' VSIM @vector $BLOB FILTER @tag:{invalid_tag}",
            "search_equivalent": "@text:(even text)",
            "vector_equivalent": "(@tag:{invalid_tag})=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_no_text_results(self):
        """Test hybrid search using KNN + text prefilter that returns zero results"""
        scenario = {
            "hybrid_query": "SEARCH @text:(invalid_text) VSIM @vector $BLOB",
            "search_equivalent": "@text:(invalid_text)",
            "vector_equivalent": "*=>[KNN 10 @vector $BLOB AS vector_distance]"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_knn_default_output(self):
        """Test hybrid search using default output fields"""
        hybrid_query = (
            "SEARCH '@text:(both) @number:[5 5]' "
            "VSIM @vector $BLOB FILTER '@number:[1 1]' "
            "COMBINE RRF 2 CONSTANT 1"
        )
        # DocId     | SEARCH_RANK | VECTOR_RANK | SCORE
        # ----------------------------------------------------
        # both_01   | -           | 1           | 1/(2) = 0.5
        # both_05   | 1           | -           | 1/(2) = 0.5
        # vector_01 | -           | 2           | 1/(3) = 0.3333
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob,self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        expected = [
            'total_results', 3,
            'results',
            [
                ['__key', 'both_01', '__score', '0.5'],
                ['__key', 'both_05', '__score', '0.5'],
                ['__key', 'vector_01', '__score', '0.333333333333']
            ],
            'warnings', [],
            'execution_time', ANY
        ]
        self.env.assertEqual(res, expected)

    def test_knn_load_key(self):
        """Test hybrid search + LOAD __key"""
        hybrid_query = (
            "SEARCH 'invalid' "
            "VSIM @vector $BLOB FILTER @tag:{even} "
            "LOAD 3 @__key AS my_key"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob,self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        results_index = recursive_index(res, 'results')
        results_index[-1] += 1
        results = access_nested_list(res, results_index)
        self.env.assertEqual(
            results[0],
            ['my_key', 'both_02'])
        self.env.assertEqual(
            results[1],
            ['my_key', 'both_10'])

    def test_knn_load_score(self):
        """Test hybrid search + LOAD __score"""
        hybrid_query = (
            "SEARCH '-@text:(both) -@text:(text)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "COMBINE RRF 4 CONSTANT 3 WINDOW 2 LOAD 1 @__score"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res[3][0], ['__score', '0.25'])
        self.env.assertEqual(res[3][1], ['__score', '0.2'])

        # The alias carries the merged score, not either subquery's.
        hybrid_query = (
            "SEARCH '-@text:(both) -@text:(text)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "COMBINE RRF 4 CONSTANT 3 WINDOW 2 LOAD 3 @__score AS my_score"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res[3][0], ['my_score', '0.25'])
        self.env.assertEqual(res[3][1], ['my_score', '0.2'])

        # Next to YIELD_SCORE_AS, both names carry the merged score.
        hybrid_query = (
            "SEARCH '-@text:(both) -@text:(text)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "COMBINE RRF 6 CONSTANT 3 WINDOW 2 YIELD_SCORE_AS yielded LOAD 3 @__score AS my_score"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        rows = [dict(zip(row[::2], row[1::2])) for row in res[3]]
        self.env.assertEqual(rows, [{'my_score': '0.25', 'yielded': '0.25'},
                                    {'my_score': '0.2', 'yielded': '0.2'}], message=res)


    def test_knn_load_score_alias_keeps_taken_names(self):
        """An `@__score` alias whose name is already taken keeps that field's value, as a
        repeated LOAD does, rather than taking the merged score."""
        def results(*args):
            res = self.env.cmd('FT.HYBRID', self.index_name, *args,
                               'PARAMS', 2, 'BLOB', self.vector_blob)
            # Rows with equal scores come back in any order across shards.
            return sorted((dict(zip(row[::2], row[1::2])) for row in res[res.index('results') + 1]),
                          key=lambda row: row['__key'])

        vsim = ['VSIM', '@vector', '$BLOB']
        # A name the search subquery yields.
        self.env.assertEqual(
            results('SEARCH', 'text', 'YIELD_SCORE_AS', 's', *vsim,
                    'LOAD', 4, '@__key', '@__score', 'AS', 's'),
            results('SEARCH', 'text', 'YIELD_SCORE_AS', 's', *vsim, 'LOAD', 2, '@__key', '@s'))
        # A name an earlier LOAD entry takes.
        rows = results('SEARCH', 'text', *vsim, 'LOAD', 5, '@__key', '@text', '@__score', 'AS', 'text')
        self.env.assertEqual(rows, results('SEARCH', 'text', *vsim, 'LOAD', 2, '@__key', '@text'))
        conn = getConnectionByEnv(self.env)
        for row in rows:
            self.env.assertEqual(row.get('text'), conn.hget(row['__key'], 'text'), message=row)

    def test_knn_load_alias_of_subquery_yield_is_not_filled(self):
        """Only the tail fills `@__score` aliases. A subquery alias would fill only that
        subquery's rows and could overwrite a name the merge relies on, such as `__key`."""
        for alias in ('d', '__key'):
            res = self.env.cmd('FT.HYBRID', self.index_name, 'SEARCH', 'text',
                               'VSIM', '@vector', '$BLOB', 'LOAD', 3, '@__vector_score', 'AS', alias,
                               'PARAMS', 2, 'BLOB', self.vector_blob)
            rows = res[res.index('results') + 1]
            self.env.assertTrue(all(alias not in row for row in rows), message=res)

    def test_knn_load_score_alias_with_load_all(self):
        conn = self.env.getConnection()

        def rows(*load):
            # LOAD * returns the binary vectors, so the reply cannot be decoded as a whole.
            res = conn.execute_command('FT.HYBRID', self.index_name, 'SEARCH', 'text',
                                       'VSIM', '@vector', '$BLOB', *load,
                                       'PARAMS', 2, 'BLOB', self.vector_blob, NEVER_DECODE=True)
            return [dict(zip(row[::2], row[1::2])) for row in res[res.index(b'results') + 1]]

        aliased = rows('LOAD', '*', 'LOAD', 3, '@__score', 'AS', 's')
        self.env.assertEqual(sorted(row.get(b's', b'') for row in aliased),
                             sorted(row[b'__score'] for row in rows('LOAD', 1, '@__score')))
        # The alias adds `s` and changes no other field.
        self.env.assertEqual(sorted(sorted(set(row) - {b's'}) for row in aliased),
                             sorted(sorted(row) for row in rows('LOAD', '*')))

    def test_knn_load_score_alias_forms(self):
        def scores(*args):
            res = self.env.cmd('FT.HYBRID', self.index_name, *args,
                               'PARAMS', 2, 'BLOB', self.vector_blob)
            rows = [dict(zip(row[::2], row[1::2])) for row in res[res.index('results') + 1]]
            self.env.assertTrue(rows, message=res)
            return rows

        vsim = ['VSIM', '@vector', '$BLOB']
        merged = sorted(row['__score'] for row in scores('SEARCH', 'text', *vsim,
                                                          'LOAD', 1, '@__score'))
        # An `@` on the alias stays in its name.
        rows = scores('SEARCH', 'text', *vsim, 'LOAD', 3, '@__score', 'AS', '@score_alias')
        self.env.assertEqual(sorted(row.get('@score_alias') for row in rows), merged)
        # The search subquery stores its score under its own name, not `__score`.
        rows = scores('SEARCH', 'text', 'YIELD_SCORE_AS', 'x', *vsim,
                      'LOAD', 4, '@x', '@__score', 'AS', 's')
        self.env.assertEqual(sorted(row.get('s') for row in rows), merged)
        # The tail sorts by the alias.
        rows = scores('SEARCH', 'text', *vsim, 'LOAD', 3, '@__score', 'AS', 's',
                      'SORTBY', 2, '@s', 'ASC')
        values = [float(row['s']) for row in rows]
        self.env.assertEqual(values, sorted(values))

    def test_knn_load_score_alias_profile(self):
        res = self.env.cmd('FT.PROFILE', self.index_name, 'HYBRID', 'QUERY', 'SEARCH', 'text',
                           'VSIM', '@vector', '$BLOB', 'LOAD', 3, '@__score', 'AS', 's',
                           'PARAMS', 2, 'BLOB', self.vector_blob)
        self.env.assertContains('Key Copier', str(res))

    def test_knn_load_fields(self):
        """Test hybrid search using LOAD to load fields"""
        hybrid_query = (
            "SEARCH '@text:(even four) ~@text:(text)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "LOAD 9 @text AS my_text @number AS my_number @tag AS my_tag"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)

        results_index = recursive_index(res, 'results')
        results_index[-1] += 1
        results = access_nested_list(res, results_index)

        self.env.assertEqual(
            results[0],
            [
                'my_text', 'text four four four four  even',
                'my_number', '4',
                'my_tag', 'even'
            ]
        )
        self.env.assertEqual(
            results[1],
            [
                'my_text', 'both four four four four  even',
                'my_number', '4',
                'my_tag', 'even'
            ]
        )

    def test_knn_apply_on_default_output(self):
        """Test hybrid search using APPLY on default output fields"""
        hybrid_query = (
            "SEARCH '@text:(even four)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "APPLY upper(@__key) AS upper_key "
            "APPLY @__score*2 AS double_score "
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)

        results_index = recursive_index(res, 'results')
        results_index[-1] += 1
        results = access_nested_list(res, results_index)

        for result in results:
            result=to_dict(result)
            self.env.assertEqual(len(result), 4)
            self.env.assertEqual(result['__key'].upper(), result['upper_key'])
            self.env.assertAlmostEqual(
                float(result['__score']) * 2,
                float(result['double_score']),
                delta=0.0000001)

    def test_knn_apply_on_custom_loaded_fields(self):
        """Test hybrid search using APPLY on custom loaded fields"""
        hybrid_query = (
            "SEARCH '@text:(even four)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "LOAD 6 @text AS my_text @number AS my_number "
            "APPLY upper(@my_text) AS upper_text "
            "APPLY @my_number*2 AS double_number "
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)

        results_index = recursive_index(res, 'results')
        results_index[-1] += 1
        results = access_nested_list(res, results_index)

        for result in results:
            result=to_dict(result)
            self.env.assertEqual(len(result), 4)
            self.env.assertEqual(result['my_text'].upper(), result['upper_text'])
            self.env.assertAlmostEqual(
                float(result['my_number']) * 2,
                float(result['double_number']),
                delta=0.0000001)

    def test_knn_groupby(self):
        """Test hybrid search using GROUPBY"""
        hybrid_query = (
            "SEARCH '@text:(even four)' "
            "VSIM @vector $BLOB FILTER @tag:{invalid_tag} "
            "LOAD 1 @tag "
            "GROUPBY 1 @tag "
            "REDUCE COUNT 0 AS count "
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res, [
            'total_results', 1,
            'results',
            [
               ['tag', 'even', 'count', '2']
            ],
            'warnings', [],
            'execution_time', ANY
        ])

    def test_knn_sortby_key_and_score(self):
        """Test hybrid search using SORTBY with key and score"""
        # Sort by key descending, score ascending
        hybrid_query = (
            "SEARCH '@text:(both) @number:[5 5]' "
            "VSIM @vector $BLOB FILTER '@number:[1 1]' "
            "COMBINE RRF 2 CONSTANT 1 "
            "SORTBY 4 @__key DESC @__score ASC "
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        expected = [
            'total_results', 3,
            'results',
            [
                ['__key', 'vector_01', '__score', '0.333333333333'],
                ['__key', 'both_05', '__score', '0.5'],
                ['__key', 'both_01', '__score', '0.5'],
            ],
            'warnings', [],
            'execution_time', ANY
        ]
        self.env.assertEqual(res, expected)

        # Sort by score ascending, key ascending
        hybrid_query = (
            "SEARCH '@text:(both) @number:[5 5]' "
            "VSIM @vector $BLOB FILTER '@number:[1 1]' "
            "COMBINE RRF 2 CONSTANT 1 "
            "SORTBY 4 @__score ASC @__key ASC"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        expected = [
            'total_results', 3,
            'results',
            [
                ['__key', 'vector_01', '__score', '0.333333333333'],
                ['__key', 'both_01', '__score', '0.5'],
                ['__key', 'both_05', '__score', '0.5'],
            ],
            'warnings', [],
            'execution_time', ANY
        ]
        self.env.assertEqual(res, expected)


    def test_knn_sortby_with_apply(self):
        """Test hybrid search using SORTBY with APPLY"""
        hybrid_query = (
            "SEARCH '@text:(both) @number:[5 5]' "
            "VSIM @vector $BLOB FILTER '@number:[1 1]' "
            "COMBINE RRF 2 CONSTANT 1 "
            "LOAD 3 @number @__key @__score "
            "APPLY 10-@number AS 10_minus_number "
            "SORTBY 6 @10_minus_number ASC @__key ASC @__score ASC"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        res = self.env.executeCommand(*hybrid_cmd)
        expected = [
            'total_results', 3,
            'results',
            [
                ['number', '5', '__key', 'both_05', '__score', '0.5', '10_minus_number', '5'],
                ['number', '1', '__key', 'both_01', '__score', '0.5', '10_minus_number', '9'],
                ['number', '1', '__key', 'vector_01', '__score', '0.333333333333', '10_minus_number', '9']
            ],
            'warnings', [],
            'execution_time', ANY
        ]
        self.env.assertEqual(res, expected)

    def test_knn_with_params(self):
        """Test hybrid search using KNN with parameters"""
        hybrid_query = (
            "SEARCH '@text:(both) @number:[4 5]' "
            "VSIM @vector $BLOB FILTER '@number:[3 3]' "
            "COMBINE RRF 2 CONSTANT 1"
        )
        hybrid_cmd = translate_hybrid_query(hybrid_query, self.vector_blob, self.index_name)
        expected_result = self.env.executeCommand(*hybrid_cmd)
        expected_result[7] = ANY # Ignore execution time

        # Use parameters in vector value
        hybrid_cmd = (
            'FT.HYBRID', self.index_name,
            'SEARCH', '@text:(both) @number:[4 5]',
            'VSIM', '@vector', '$MYVECTOR', 'FILTER', '@number:[3 3]',
            'COMBINE', 'RRF', '2', 'CONSTANT', '1',
            'PARAMS', '2', 'MYVECTOR', self.vector_blob
        )
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res, expected_result)

        # Use parameters in SEARCH term
        hybrid_cmd = (
            'FT.HYBRID', self.index_name,
            'SEARCH', '@text:($MYTEXT) @number:[4 5]',
            'VSIM', '@vector', '$BLOB', 'FILTER', '@number:[3 3]',
            'COMBINE', 'RRF', '2', 'CONSTANT', '1',
            'PARAMS', '4', 'MYTEXT', 'both', 'BLOB', self.vector_blob
        )
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res, expected_result)

        # Use parameters in VSIM FILTER
        hybrid_cmd = (
            'FT.HYBRID', self.index_name,
            'SEARCH', '@text:(both) @number:[4 5]',
            'VSIM', '@vector', '$BLOB',
            'FILTER', '@number:[$MYNUMBER 3]',
            'COMBINE', 'RRF', '2', 'CONSTANT', '1',
            'PARAMS', '4', 'MYNUMBER', '3', 'BLOB', self.vector_blob
        )
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res, expected_result)

        # Multiple parameters
        hybrid_cmd = (
            'FT.HYBRID', self.index_name,
            'SEARCH', '@text:($MYTEXT) @number:[$FOUR $FIVE]',
            'VSIM', '@vector', '$MYVECTOR', 'FILTER', '@number:[$THREE $THREE]',
            'COMBINE', 'RRF', 2, 'CONSTANT', 1,
            'PARAMS', 10, 'MYTEXT', 'both', 'MYVECTOR', self.vector_blob,
            'THREE', 3, 'FOUR', 4, 'FIVE', 5
        )
        res = self.env.executeCommand(*hybrid_cmd)
        self.env.assertEqual(res, expected_result)


    def test_knn_post_filter(self):
        """Test hybrid search using KNN + post-filter"""
        # Run query without post-filter
        hybrid_cmd = [
            'FT.HYBRID', self.index_name,
            'SEARCH', '@text:(both) @number:[1 3]',
            'VSIM', '@vector', '$BLOB',
            'FILTER', '@text:(both) @number:[1 3]',
            'COMBINE', 'RRF', '2', 'CONSTANT', '3',
            'LOAD', '2', '@__key', '@__score',
            'PARAMS', '2', 'BLOB', self.vector_blob,
        ]
        unfiltered_res = self.env.executeCommand(*hybrid_cmd)
        unfiltered_dict = to_dict(unfiltered_res)

        # Add post-filter and re-run
        hybrid_cmd.append('FILTER')
        hybrid_cmd.append('@__key == "both_01"')
        filtered_res = self.env.executeCommand(*hybrid_cmd)
        filtered_dict = to_dict(filtered_res)

        # total_results should be the correct number of results we got
        self.env.assertEqual(unfiltered_dict['total_results'], 3)
        self.env.assertEqual(filtered_dict['total_results'], 1)

        # But only 1 result is returned by the filtered query:
        expected = [
            'total_results', 1,
            'results',
            [
                ['__key', 'both_01', '__score', ANY]
            ],
            'warnings', [],
            'execution_time', ANY
        ]
        self.env.assertEqual(filtered_res, expected)


    ############################################################################
    # Range query tests
    ############################################################################
    def test_range_basic(self):
        """Test hybrid search using range query scenario"""
        scenario = {
            "hybrid_query": "SEARCH '@text:(even) ~@text:(both)' VSIM @vector $BLOB RANGE 2 RADIUS 500",
            "search_equivalent": "@text:(even) ~@text:(both)",
            "vector_equivalent": "@vector:[VECTOR_RANGE 500 $BLOB]=>{$YIELD_DISTANCE_AS: vector_distance}"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)

    def test_range_epsilon(self):
        """Test hybrid search using range with parameters"""
        scenario = {
            "hybrid_query": "SEARCH '@text:(four|even) ~@text:(text)' VSIM @vector_hnsw $BLOB RANGE 4 RADIUS 5 EPSILON 0.5",
            "search_equivalent": "@text:(four|even) ~@text:(text)",
            "vector_equivalent": "@vector_hnsw:[VECTOR_RANGE 5 $BLOB]=>{$EPSILON:0.5; $YIELD_DISTANCE_AS: vector_distance}"
        }
        run_test_scenario(self.env, self.index_name, scenario, self.vector_blob)


def testHybridBinaryDocumentKeys(env):
    """Keep full document keys distinct in standalone and coordinator hybrid mergers."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'PREFIX', 1, '{doc}:',
               'SCHEMA', 'body', 'TEXT', 'v', 'VECTOR', 'FLAT', 6,
               'TYPE', 'FLOAT32', 'DIM', 2, 'DISTANCE_METRIC', 'L2').ok()
    vector = np.zeros(2, dtype=np.float32).tobytes()
    keys = ['{doc}:one\x00suffix', '{doc}:one', '{doc}:one\x00other']
    for count, key in enumerate(keys, 1):
        conn.execute_command('HSET', key, 'body', 'needleft', 'v', vector)
        result = env.cmd('FT.HYBRID', 'idx', 'SEARCH', 'needleft',
                         'VSIM', '@v', '$B', 'KNN', 2, 'K', count,
                         'PARAMS', 2, 'B', vector)
        env.assertEqual(result[1], count, message=result)
        rows = [dict(zip(row[::2], row[1::2])) for row in result[3]]
        env.assertEqual(sorted(row['__key'] for row in rows), sorted(keys[:count]))
