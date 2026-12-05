# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""FT.AGGREGATE over multi-value JSON fields, as query -> expected rows.

The schema is in utils/multi_value_aggregation.py. Every FT.AGGREGATE query is
checked in DIALECT 1, 2 and 3 and must return the same rows there, and in
cluster mode, where the shards run each GROUPBY here, the same rows as standalone.
"""

from common import *
from utils.multi_value_aggregation import index_docs, aggregate, expect_rows

A = {'name': 'A', 'tags': ['cat'], 'nums': [30]}
B = {'name': 'B', 'tags': ['fox', 'bat', 'cat'], 'nums': [25, 5, 40]}


@skip(no_json=True)
def test_groupby_forms_a_group_per_value(env):
    """Each tag of a document is a group of its own; cat holds both documents."""
    for sortable in (False, True):
        index_docs(env, A, B, sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': 'bat', 'count': '1'},
            {'tags': 'cat', 'count': '2'},
            {'tags': 'fox', 'count': '1'},
        ])


@skip(no_json=True)
def test_groupby_after_a_reload_forms_a_group_per_value(env):
    """An index loaded from RDB, as after a restart, groups the same way."""
    for sortable in (False, True):
        index_docs(env, A, B, sortable=sortable)
        env.dumpAndReload()
        waitForIndex(env, 'idx')
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': 'bat', 'count': '1'},
            {'tags': 'cat', 'count': '2'},
            {'tags': 'fox', 'count': '1'},
        ])


@skip(no_json=True)
def test_groupby_on_a_filtered_query_sees_every_value_of_a_match(env):
    """Only B matches, and it joins the group of each of its tags, not only fox's."""
    index_docs(env, A, B)
    expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
        {'tags': 'bat', 'count': '1'},
        {'tags': 'cat', 'count': '1'},
        {'tags': 'fox', 'count': '1'},
    ], query='@tags:{fox}')


@skip(no_json=True)
def test_groupby_counts_a_document_once_per_value(env):
    """C lists cat twice but is one document: cat counts 3 documents, not 4."""
    for sortable in (False, True):
        index_docs(env, A, B, {'name': 'C', 'tags': ['cat', 'cat']}, sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': 'bat', 'count': '1'},
            {'tags': 'cat', 'count': '3'},
            {'tags': 'fox', 'count': '1'},
        ])


@skip(no_json=True)
def test_groupby_numeric_field_forms_a_group_per_value(env):
    """A numeric field groups the same way, by each number."""
    for sortable in (False, True):
        index_docs(env, A, B, sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @nums REDUCE COUNT 0 AS count', [
            {'nums': '5', 'count': '1'},
            {'nums': '25', 'count': '1'},
            {'nums': '30', 'count': '1'},
            {'nums': '40', 'count': '1'},
        ])


@skip(no_json=True)
def test_groupby_two_multi_value_fields_forms_every_combination(env):
    """D joins one group per (tag, number) pair it holds."""
    index_docs(env, {'name': 'D', 'tags': ['cat', 'fox'], 'nums': [1, 2]})
    expect_rows(env, 'GROUPBY 2 @tags @nums REDUCE COUNT 0 AS count', [
        {'tags': 'cat', 'nums': '1', 'count': '1'},
        {'tags': 'cat', 'nums': '2', 'count': '1'},
        {'tags': 'fox', 'nums': '1', 'count': '1'},
        {'tags': 'fox', 'nums': '2', 'count': '1'},
    ])


@skip(no_json=True)
def test_groupby_single_valued_field_is_unchanged(env):
    """A single-valued field keeps its per-dialect form."""
    index_docs(env, A, B)
    env.assertEqual(aggregate(env, 'GROUPBY 1 @name', dialect=2),
                    [{'name': 'A'}, {'name': 'B'}])
    env.assertEqual(aggregate(env, 'GROUPBY 1 @name', dialect=3),
                    [{'name': '["A"]'}, {'name': '["B"]'}])


@skip(no_json=True)
def test_groupby_after_loading_the_field(env):
    """LOADing the field first changes nothing."""
    index_docs(env, A, B)
    expect_rows(env, 'LOAD 1 @tags GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
        {'tags': 'bat', 'count': '1'},
        {'tags': 'cat', 'count': '2'},
        {'tags': 'fox', 'count': '1'},
    ])


@skip(no_json=True)
def test_groupby_on_a_load_alias_groups_the_loaded_value(env):
    """A LOAD alias named like the field replaces the field."""
    index_docs(env, A, B)
    # The loaded name shows bare only before DIALECT 3.
    expect_rows(env, 'LOAD 3 @name AS tags GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
        {'tags': 'A', 'count': '1'},
        {'tags': 'B', 'count': '1'},
    ], dialects=(1, 2))


@skip(no_json=True)
def test_groupby_on_a_load_alias_of_the_field_groups_the_loaded_value(env):
    """Under another name the field is what LOAD returns: its first value before
    DIALECT 3."""
    index_docs(env, A, B)
    expect_rows(env, 'LOAD 3 @tags AS t GROUPBY 1 @t REDUCE COUNT 0 AS count', [
        {'t': 'cat', 'count': '1'},
        {'t': 'fox', 'count': '1'},
    ], dialects=(1, 2))


@skip(no_json=True)
def test_reducer_over_the_grouped_field_still_reads_the_first_value(env):
    """Reducers do not take every value yet: in each group TOLIST lists its
    documents' first tags."""
    index_docs(env, A, B)
    expect_rows(env, 'GROUPBY 1 @tags REDUCE TOLIST 1 @tags AS list', [
        {'tags': 'bat', 'list': ['fox']},
        {'tags': 'cat', 'list': ['cat', 'fox']},
        {'tags': 'fox', 'list': ['fox']},
    ], dialects=(1, 2))


@skip(no_json=True)
def test_groupby_on_an_apply_alias_groups_the_computed_value(env):
    """A value computed under the field's name replaces the field."""
    index_docs(env, A, B)
    expect_rows(env, "APPLY '\"pet\"' AS tags GROUPBY 1 @tags REDUCE COUNT 0 AS count", [
        {'tags': 'pet', 'count': '2'},
    ])


@skip(no_json=True)
def test_groupby_on_a_path_matching_an_array_groups_its_elements(env):
    """M's one item holds a tags array, which joins a group per tag, as it is indexed."""
    index_docs(env, {'name': 'M', 'items': [{'tags': ['cat', 'fox']}]})
    expect_rows(env, 'GROUPBY 1 @item_tags REDUCE COUNT 0 AS count', [
        {'item_tags': 'cat', 'count': '1'},
        {'item_tags': 'fox', 'count': '1'},
    ])


@skip(no_json=True)
def test_groupby_on_a_single_path_to_an_array_is_unchanged(env):
    """A single path (`$.tags`) is a single-valued field even when its value is an
    array: the whole array is one group, its JSON text."""
    index_docs(env, B)
    for dialect in (1, 2):
        env.assertEqual(aggregate(env, 'GROUPBY 1 @whole_tags', dialect=dialect),
                        [{'whole_tags': '["fox","bat","cat"]'}], message=f'DIALECT {dialect}')
    env.assertEqual(aggregate(env, 'GROUPBY 1 @whole_tags', dialect=3),
                    [{'whole_tags': '[["fox","bat","cat"]]'}])


@skip(no_json=True)
def test_groupby_document_without_values_groups_under_null(env):
    """An empty array, a missing field and only nulls all group under null."""
    for sortable in (False, True):
        index_docs(env, {'name': 'E', 'tags': []}, {'name': 'F'}, {'name': 'G', 'tags': [None]},
                   sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': None, 'count': '3'},
        ])


@skip(no_json=True)
def test_groupby_skips_null_values(env):
    """H's null is not a value; its cat is."""
    for sortable in (False, True):
        index_docs(env, {'name': 'H', 'tags': ['cat', None]}, sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': 'cat', 'count': '1'},
        ])


@skip(no_json=True)
def test_groupby_values_are_taken_as_stored(env):
    """Values are taken as stored, not normalized, even for a SORTABLE field:
    Cat and cat differ."""
    for sortable in (False, True):
        index_docs(env, {'name': 'I', 'tags': ['Cat']}, {'name': 'J', 'tags': ['cat']},
                   sortable=sortable)
        expect_rows(env, 'GROUPBY 1 @tags REDUCE COUNT 0 AS count', [
            {'tags': 'Cat', 'count': '1'},
            {'tags': 'cat', 'count': '1'},
        ])

