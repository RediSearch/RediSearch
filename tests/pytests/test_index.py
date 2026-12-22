# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *
from test_legacy_module_types import _binary_conn, _dump_payload, _module_string

def validate_spec_invidx_info(env, expected_reply, msg, depth=0):
    debug_output = env.cmd(debug_cmd(), "SPEC_INVIDXES_INFO", "idx")
    dict_debug_output = to_dict(debug_output)
    env.assertEqual(to_dict(debug_output), expected_reply, message=msg, depth=depth+1)

    return dict_debug_output

def test_update_hash_with_sparse_schema_and_aliases(env):
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA',
               'missing', 'TEXT', 'value', 'AS', 'price', 'NUMERIC',
               'optional', 'TAG', 'value', 'AS', 'label', 'TAG').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc', 'value', '10', 'optional', 'present')
    env.expect('FT.SEARCH', 'idx', '@price:[10 10] @label:{10} @optional:{present}',
               'NOCONTENT', 'DIALECT', 2).equal([1, 'doc'])

    conn.execute_command('HDEL', 'doc', 'optional')
    conn.execute_command('HSET', 'doc', 'value', '20')
    env.expect('FT.SEARCH', 'idx', '@price:[20 20] @label:{20}',
               'NOCONTENT', 'DIALECT', 2).equal([1, 'doc'])
    env.expect('FT.SEARCH', 'idx', '@label:{10}', 'NOCONTENT', 'DIALECT', 2).equal([0])


def test_lazy_index_creation(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')

    # We will update expected_reply in every call that is prone to change the inverted index size,
    # so we will raise an assertion only for the command that unexpectedly changed the size
    expected_reply = {
        "inverted_indexes_dict_size": 0,
        "inverted_indexes_memory": 0,
    }

    # create index with all fields types
    env.expect(
        "FT.CREATE","idx","SCHEMA",
        "t", "TEXT",
        "n",  "NUMERIC",
        "g", "GEO",
        "tags", "TAG",
        "geom", "GEOSHAPE",
        "vec", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
    ).ok()

    # Sanity check - empty spec
    expected_reply = validate_spec_invidx_info(env, expected_reply, "after creation")

    # call ft.info
    # we expect no new inverted index to be created
    env.cmd("FT.INFO", "idx")
    expected_reply = validate_spec_invidx_info(env, expected_reply, "calling ft.info")

    # query each field
    env.expect("FT.SEARCH", "idx", "@t:meow").equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply,"query text")

    env.expect("FT.SEARCH", "idx", '@n:[1 1]').equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply, "query numeric")

    env.expect("FT.SEARCH", "idx", '@g:[1.23 4.56 2 km]').equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply, "query geo")

    env.expect("FT.SEARCH", "idx", '@tags:{foo bar}').equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply, "query tag")

    vec = np.random.rand(2).astype(np.float32).tobytes()
    env.expect('FT.SEARCH', 'idx', '*=>[KNN 10 @vec $vec_param]',
            'PARAMS', 2, 'vec_param', vec).equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply, "query vector")

    # Currently, geoshape is created during query.
    query = 'POLYGON((0 0, 0 150, 150 150, 150 0, 0 0))'
    env.expect('FT.SEARCH', 'idx', '@geom:[within $poly]', 'PARAMS', 2, 'poly', query, 'DIALECT', 3).equal([0])
    expected_reply = validate_spec_invidx_info(env, expected_reply, "query geometry (created in query)")

def test_lazy_index_creation_debug_commands(env):
    env = Env(moduleArgs='DEFAULT_DIALECT 2')

    expected_reply = {
        "inverted_indexes_dict_size": 0,
        "inverted_indexes_memory": 0,
    }

    # create index with all fields types
    env.expect(
        "FT.CREATE","idx","SCHEMA",
        "t", "TEXT",
        "n",  "NUMERIC",
        "g", "GEO",
        "tags", "TAG",
        "geom", "GEOSHAPE",
        "vec", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
        "vec2", "VECTOR",
            "HNSW", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
    ).ok()

    # debug command

    ## NUMERIC
    env.cmd(debug_cmd(), "NUMIDX_SUMMARY", "idx", 'n')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "NUMIDX_SUMMARY")

    env.cmd(debug_cmd(), "DUMP_NUMIDX", "idx", 'n', 'WITH_HEADERS')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_NUMIDX")

    env.cmd(debug_cmd(), "DUMP_NUMIDXTREE", "idx", 'n')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_NUMIDXTREE")

    env.cmd(debug_cmd(), "GC_CLEAN_NUMERIC", "idx", 'n')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "GC_CLEAN_NUMERIC")

    ## TAG
    env.cmd(debug_cmd(), "DUMP_TAGIDX", "idx", 'tags')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_TAGIDX")

    env.cmd(debug_cmd(), "INFO_TAGIDX", "idx", 'tags')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "INFO_TAGIDX")

    env.cmd(debug_cmd(), "DUMP_SUFFIX_TRIE", "idx", 'tags')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_SUFFIX_TRIE")

    ## GEOMETRY - created in debug command
    env.cmd(debug_cmd(), "DUMP_GEOMIDX", "idx", 'geom')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_GEOMIDX")

    ## VECTOR - created in debug command
    env.cmd(debug_cmd(), "VECSIM_INFO", "idx", 'vec')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "VECSIM_INFO")

    env.cmd(debug_cmd(), "DUMP_HNSW", "idx", 'vec2')
    expected_reply = validate_spec_invidx_info(env, expected_reply, "DUMP_HNSW")

def test_lazy_index_creation_info_modules(env):
    # create index with all fields types
    env.expect(
        "FT.CREATE","idx","SCHEMA",
        "t", "TEXT",
        "n",  "NUMERIC",
        "g", "GEO",
        "tags", "TAG",
        "geom", "GEOSHAPE",
        "vec", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
    ).ok()

    expected_reply = {
        "inverted_indexes_dict_size": 0,
        "inverted_indexes_memory": 0,
    }
    env.cmd('INFO', 'MODULES')
    validate_spec_invidx_info(env, expected_reply, "after INFO MODULES")

@skip(cluster=True)
def test_restore_schema(env: Env):

    # Test that the command is not exposed to normal users
    # In enterprise, _FT._RESTOREIFNX is rewritten to FT._RESTOREIFNX which exists;
    # non-internal clients get 'wrong number of arguments' instead of 'unknown subcommand'
    _restoreifnx_access_err = 'wrong number of arguments' if RS_TEST_ENTERPRISE else 'unknown subcommand'
    env.expect('_FT._RESTOREIFNX', 'SCHEMA').error().contains(_restoreifnx_access_err)
    # Mark the client as internal for the rest of the test
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')

    # create index with all fields types
    env.expect(
        "FT.CREATE", "idx", "SCHEMA",
        "t", "TEXT", 'WEIGHT', '2.1',
        "n", "NUMERIC", 'NOINDEX',
        "g", "GEO",
        "tags", "TAG", 'CASESENSITIVE', 'SEPARATOR', ';',
        "geom", "GEOSHAPE",
        "vec", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
    ).ok()

    # add some synonyms
    env.expect('FT.SYNUPDATE', 'idx', 'meow', 'cat').ok()
    env.expect('FT.SYNUPDATE', 'idx', 'bark', 'dog').ok()

    # Test restore failures
    # env.expect('_FT._RESTOREIFNX').error().contains('wrong number of arguments') # TODO: Uncomment when redis issue is fixed
    env.expect('_FT._RESTOREIFNX', 'SCHEMA').error().contains('wrong number of arguments')
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', 'Too', 'many', 'arguments').error().contains('wrong number of arguments')
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', 'Ten', 'blob').error().contains('Invalid encoding version')
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', '42', 'blob').error().contains('Failed to deserialize schema')

    # dump the index
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)

    # Test that we manage to call restore while the index exists
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    env.assertEqual(env.cmd('FT._LIST'), ['idx'], message="Expected only one index after restoring existing index")

    # drop the index
    env.expect('FT.DROPINDEX', 'idx').ok()
    env.assertEqual(env.cmd('FT._LIST'), [], message="Expected no indexes after dropping the index")

    # restore the index
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    env.assertEqual(env.cmd('FT._LIST'), ['idx'], message="Expected one index after restoring the index")

    # Test that the restored index works as expected, and that the schema is as expected
    expected = [
        [
            'identifier', 't',
            'attribute', 't',
            'type', 'TEXT',
            'WEIGHT', '2.1'
        ], [
            'identifier', 'n',
            'attribute', 'n',
            'type', 'NUMERIC',
            'NOINDEX',
        ], [
            'identifier', 'g',
            'attribute', 'g',
            'type', 'GEO',
        ], [
            'identifier', 'tags',
            'attribute', 'tags',
            'type', 'TAG',
            'SEPARATOR', ';',
            'CASESENSITIVE',
        ], [
            'identifier', 'geom',
            'attribute', 'geom',
            'type', 'GEOSHAPE',
            'coord_system', 'SPHERICAL',
        ], [
            'identifier', 'vec',
            'attribute', 'vec',
            'type', 'VECTOR',
            'algorithm', 'FLAT',
            'data_type', 'FLOAT32',
            'dim', 2,
            'distance_metric', 'L2',
        ]
    ]
    env.assertEqual(index_info(env)['attributes'], expected)

    # Test that synonyms were also restored correctly
    env.expect('FT.SYNDUMP', 'idx').equal(['cat', ['meow'], 'dog', ['bark']])

@skip(cluster=True)
def test_restore_schema_rejects_truncated_payload(env: Env):
    """A schema payload that fails partway through loading must be rejected
    without crashing and without leaving the half-loaded index registered
    in the prefix trie or the alias table."""
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    env.expect('FT.CREATE', 'idx', 'PREFIX', 1, 'doc:', 'SCHEMA', 't', 'TEXT', 'n', 'NUMERIC').ok()
    # Two aliases: a cut inside the second leaves the first registered unless
    # the failure path unregisters it.
    env.expect('FT.ALIASADD', 'a1', 'idx').ok()
    env.expect('FT.ALIASADD', 'a2', 'idx').ok()
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
    env.expect('FT.DROPINDEX', 'idx').ok()

    # Every proper prefix of the payload fails at a different point of the loader.
    for cut in range(len(dump)):
        env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump[:cut]).error() \
           .contains('Failed to deserialize schema')

    env.assertEqual(env.cmd('FT._LIST'), [])
    prefixes = env.cmd(debug_cmd(), 'DUMP_PREFIX_TRIE')
    env.assertEqual(prefixes[prefixes.index('prefixes_count') + 1], 0)
    env.expect('FT.ALIASDEL', 'a1').error().contains('Alias does not exist')
    env.expect('FT.ALIASDEL', 'a2').error().contains('Alias does not exist')
    # A write under the prefix must not reach a freed spec.
    env.expect('HSET', 'doc:1', 't', 'hello', 'n', 1).equal(2)
    env.assertTrue(env.cmd('PING'))

    # The intact payload still restores, and writes under the prefix are indexed.
    # (A restored schema does not scan existing keys, so only doc:2 is expected.)
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    env.expect('HSET', 'doc:2', 't', 'hello', 'n', 2).equal(2)
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'doc:2'])

@skip(cluster=True)
def test_restore_schema_of_existing_aliased_index(env: Env):
    """Slot migration can deliver a schema the shard already holds. Restoring an aliased index
    that is already registered finds each alias taken, and must keep the registered index and its
    aliases rather than crash."""
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'PREFIX', 1, 'doc:', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'a1', 'idx').ok()
    env.expect('FT.ALIASADD', 'a2', 'idx').ok()
    conn.execute_command('HSET', 'doc:1', 't', 'hello')
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)

    for _ in range(10):
        env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()

    env.assertEqual(env.cmd('FT._LIST'), ['idx'])
    env.assertEqual(sorted(env.cmd('FT.ALIASLIST', 'idx')), ['a1', 'a2'])
    # A restored schema does not scan existing keys, so finding doc:1 shows the original index
    # still answers through each name.
    for name in ('idx', 'a1', 'a2'):
        env.expect('FT.SEARCH', name, 'hello', 'NOCONTENT').equal([1, 'doc:1'])
    env.expect('FT.ALIASDEL', 'a1').ok()
    env.expect('FT.ALIASADD', 'a1', 'idx').ok()
    env.expect('FT.SEARCH', 'a1', 'hello', 'NOCONTENT').equal([1, 'doc:1'])
    env.assertEqual(sorted(env.cmd('FT.ALIASLIST', 'idx')), ['a1', 'a2'])

@skip(cluster=True)
def test_restore_rejects_field_strings_without_terminating_nul(env: Env):
    """Field names and paths are saved with their terminating NUL. A RESTORE payload whose field
    string is empty, or does not end in NUL, is malformed: RESTORE must reject it and the server must
    keep running, instead of the loader asserting on the empty string and exiting."""
    skipOnExistingEnv(env)
    conn = _binary_conn(env)
    # `p AS title` saves the path `p` after the name `title`, so both strings are in the payload.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'p', 'AS', 'title', 'TEXT').ok()
    dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', 'idx', NEVER_DECODE=True)
    encver = int(encode)
    env.expect('FT.DROPINDEX', 'idx').ok()

    name, path = _module_string(b'title\x00'), _module_string(b'p\x00')
    for saved in (name, path):
        env.assertEqual(dump.count(saved), 1, message=saved)
    malformed = {
        'empty name': dump.replace(name, _module_string(b'')),
        'name without NUL': dump.replace(name, _module_string(b'title')),
        'empty path': dump.replace(path, _module_string(b'')),
        'path without NUL': dump.replace(path, _module_string(b'p')),
    }
    for case, body in malformed.items():
        key = 'bad:' + case
        env.expect('RESTORE', key, 0, _dump_payload(conn, 'ft_index0', body, encver)) \
           .error().contains('Bad data format')
        env.assertEqual(conn.execute_command('EXISTS', key), 0, message=case)
        env.assertTrue(env.isUp(), message=case)
    env.expect('FT._LIST').equal([])

    # The unmodified payload restores, so the rejections above come from the field strings. A plain
    # RESTORE of a valid payload would store the index as a key that is never freed.
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    env.expect('FT._LIST').equal(['idx'])

@skip(cluster=True)
def test_forward_index_reuse_after_large_document(env: Env):
    """Documents indexed after one with enough unique terms to make the pooled forward index release
    its storage must still get exactly their own terms and positions."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT', 'NOSTEM').ok()

    conn.execute_command('HSET', 'big', 't', ' '.join(f'w{i}' for i in range(40000)))
    conn.execute_command('HSET', 'small', 't', 'hello brave new world')
    conn.execute_command('HSET', 'after', 't', 'world new brave hello')

    env.expect('FT.SEARCH', 'idx', 'w39999', 'NOCONTENT').equal([1, 'big'])
    env.expect('FT.SEARCH', 'idx', '"brave new"', 'NOCONTENT').equal([1, 'small'])
    env.expect('FT.SEARCH', 'idx', '"new brave"', 'NOCONTENT').equal([1, 'after'])
    res = env.cmd('FT.SEARCH', 'idx', 'hello', 'NOCONTENT')
    env.assertEqual(res[0], 2, message=res)
    env.assertEqual(sorted(res[1:]), ['after', 'small'], message=res)
    env.expect('FT.SEARCH', 'idx', 'w0', 'NOCONTENT').equal([1, 'big'])

@skip(cluster=True)
def test_index_names_and_aliases_reject_interior_nul(env: Env):
    """
    Index and alias lookups take the name as a C string, so a name holding a
    NUL could never be found again. FT.CREATE, FT.ALIASADD and FT.ALIASUPDATE
    reject such names up front instead of creating an unreachable entry.
    """
    env.expect('FT.CREATE', 'idx\x00A', 'SCHEMA', 't', 'TEXT').error() \
        .contains('Index name must not contain NUL bytes')
    env.expect('FT._LIST').equal([])

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'al\x00A', 'idx').error() \
        .contains('Alias must not contain NUL bytes')
    env.expect('FT.ALIASUPDATE', 'al\x00A', 'idx').error() \
        .contains('Alias must not contain NUL bytes')
    env.expect('FT.INFO', 'al').error().contains('not found')

    # An alias named by the part before the NUL is not touched on the way to the rejection.
    env.expect('FT.CREATE', 'idx2', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'al', 'idx2').ok()
    env.expect('FT.ALIASUPDATE', 'al\x00A', 'idx').error() \
        .contains('Alias must not contain NUL bytes')
    env.expect('FT.ALIASDEL', 'al\x00A').error().contains('Alias does not exist')
    env.expect('FT.SEARCH', 'al', '*').equal([0])

@skip(cluster=True)
def test_restored_index_names_keep_interior_nul(env: Env):
    """
    Index names that hold a NUL byte can no longer be created, but such names
    may still arrive in persisted data. Restoring a schema loads the name with
    all of its bytes, so two names that differ only after the NUL stay distinct.
    FT.DROPINDEX and FT.ALIASDEL, and the commands a replica receives for them,
    remove each index or alias by its exact name.
    """
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    names = [b'idx\x00A', b'idx\x00B']
    aliases = [b'al\x00A', b'al\x00B']
    payloads = []
    # Both aliases go on the first index, so removing one must pick the right one of its own.
    for name, name_aliases in zip(names, [aliases, []]):
        # Placeholders have the NUL names' lengths, so the dumped strings' length prefixes stay valid.
        renames = [(n.replace(b'\x00', b'_'), n) for n in [name] + name_aliases]
        placeholder = renames[0][0]
        env.expect('FT.CREATE', placeholder, 'SCHEMA', 't', 'TEXT').ok()
        for alias_placeholder, _ in renames[1:]:
            env.expect('FT.ALIASADD', alias_placeholder, placeholder).ok()
        dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', placeholder, NEVER_DECODE=True)
        for before, after in renames:
            env.assertEqual(dump.count(before + b'\x00'), 1)
            dump = dump.replace(before + b'\x00', after + b'\x00')
        payloads.append((encode, dump))
        env.expect('FT.DROPINDEX', placeholder).ok()

    for encode, dump in payloads:
        env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    env.assertEqual(len(env.cmd('FT._LIST')), len(names),
                    message='restored index names collapsed onto their common prefix')

    # The shared prefix is not an identity of its own.
    env.expect('FT.ALIASDEL', 'al').error().contains('Alias does not exist')
    env.expect('FT.ALIASDEL', aliases[1]).ok()
    # A reload rebuilds the aliases from the index's own list, so it shows which one that dropped.
    env.expect('DEBUG', 'RELOAD').ok()
    env.expect('FT.ALIASDEL', aliases[1]).error().contains('Alias does not exist')
    # A primary's FT.ALIASDEL replicates as this.
    prefix = 'FT' if RS_TEST_ENTERPRISE else '_FT'
    env.expect(f'{prefix}._ALIASDELIFX', aliases[0]).ok()
    env.expect('FT.ALIASDEL', aliases[0]).error().contains('Alias does not exist')

    env.expect('FT.DROPINDEX', 'idx').error().contains('Index not found')
    env.expect('FT.DROPINDEX', names[0]).ok()
    # FT._LIST replies with names cut at the NUL, so only the count tells them apart.
    env.assertEqual(len(env.cmd('FT._LIST')), 1)
    # A primary's FT.DROPINDEX replicates as this; it replies OK even when nothing is found.
    env.expect(f'{prefix}._DROPINDEXIFX', names[1]).ok()
    env.expect('FT._LIST').equal([])

# Names a client can no longer create as an index name or alias (MOD-17580), grouped by the
# rule they break, and names around them that stay accepted.
BLANK_NAMES = ['', ' ', '   ']
CONTROL_CHAR_NAMES = ['idx\r\ntail', 'a\tb', '\x1b[31m', 'x\x7f', '\x01', '\x1f', '\n', ' \t ']
ACCEPTED_NAMES = [' idx', 'idx ', 'my idx', 'índice', '索引', b'\xff\xfe']
BLANK_RULE = 'must not be empty or contain only spaces'
CONTROL_CHAR_RULE = 'must not contain control characters'
# The error code that prefixes each of these errors.
PARSE_ARGS = 'SEARCH_PARSE_ARGS'
REJECTED_NAMES = [(name, BLANK_RULE) for name in BLANK_NAMES] + \
                 [(name, CONTROL_CHAR_RULE) for name in CONTROL_CHAR_NAMES]

def test_index_names_reject_blank_and_control_chars(env: Env):
    """
    FT.CREATE refuses an index name that is empty, made only of spaces, or holds
    an ASCII control byte (0x01-0x1F or 0x7F), with an error that names the
    broken rule, and no shard creates the index.
    """
    for name, rule in REJECTED_NAMES:
        env.expect('FT.CREATE', name, 'ON', 'HASH', 'SKIPINITIALSCAN', 'SCHEMA', 't', 'TEXT') \
            .error().equal(f'{PARSE_ARGS} Index name {rule}')
    # A NUL byte is still reported as such, even next to a control byte.
    env.expect('FT.CREATE', 'a\x01\x00', 'SCHEMA', 't', 'TEXT').error() \
        .equal(f'{PARSE_ARGS} Index name must not contain NUL bytes')
    for shard_list in run_command_on_all_shards(env, 'FT._LIST'):
        env.assertEqual(shard_list, [])

def test_aliases_reject_blank_and_control_chars(env: Env):
    """
    FT.ALIASADD and FT.ALIASUPDATE refuse an alias that is empty, made only of
    spaces, or holds an ASCII control byte, before looking up the target, and
    leave every alias where it was.
    """
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.CREATE', 'idx2', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'al', 'idx2').ok()
    for name, rule in REJECTED_NAMES:
        env.expect('FT.ALIASADD', name, 'idx').error().equal(f'{PARSE_ARGS} Alias {rule}')
        env.expect('FT.ALIASUPDATE', name, 'idx').error().equal(f'{PARSE_ARGS} Alias {rule}')
    env.expect('FT.ALIASUPDATE', 'a\x01\x00', 'idx').error() \
        .equal(f'{PARSE_ARGS} Alias must not contain NUL bytes')
    # The alias is checked before its target is looked up, also on the coordinator, which would
    # otherwise reply that the target does not exist.
    for cmd in ('FT.ALIASADD', 'FT.ALIASUPDATE'):
        env.expect(cmd, '   ', 'no_such_idx').error().equal(f'{PARSE_ARGS} Alias {BLANK_RULE}')
        # A wrong arity is still reported as such.
        env.expect(cmd, '   ', 'idx', 'extra').error().contains('wrong number of arguments')
    # No shard gained an alias, and the existing one did not move.
    for aliases in run_command_on_all_shards(env, 'FT.ALIASLIST', 'idx'):
        env.assertEqual(aliases, [])
    for aliases in run_command_on_all_shards(env, 'FT.ALIASLIST', 'idx2'):
        env.assertEqual(aliases, ['al'])

def test_index_names_and_aliases_accept_spaced_and_non_ascii(env: Env):
    """
    Names with spaces around or inside other text, UTF-8 names, and bytes 0x80
    and above that are not valid UTF-8, stay accepted as index names and as
    aliases.
    """
    env.expect('FT.CREATE', 'target', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.CREATE', 'target2', 'SCHEMA', 't', 'TEXT').ok()
    for name in ACCEPTED_NAMES:
        env.expect('FT.CREATE', name, 'SCHEMA', 't', 'TEXT').ok()
        env.expect('FT.SEARCH', name, '*').equal([0])
        env.expect('FT.DROPINDEX', name).ok()
        # The same name as an alias, added, moved and removed.
        env.expect('FT.ALIASADD', name, 'target').ok()
        env.expect('FT.SEARCH', name, '*').equal([0])
        env.expect('FT.ALIASUPDATE', name, 'target2').ok()
        # Raw bytes, since one of the names is not valid UTF-8.
        for con in env.getOSSMasterNodesConnectionList():
            aliases = con.execute_command('FT.ALIASLIST', 'target2', NEVER_DECODE=True)
            expected = name if isinstance(name, bytes) else name.encode()
            env.assertEqual(aliases, [expected])
        env.expect('FT.ALIASDEL', name).ok()
    for shard_list in run_command_on_all_shards(env, 'FT._LIST'):
        env.assertEqual(sorted(shard_list), ['target', 'target2'])

def _shard_calls(env, command):
    """How many times the shards ran `command`, as INFO COMMANDSTATS counts it."""
    total = 0
    for con in env.getOSSMasterNodesConnectionList():
        stats = {k.lower(): v for k, v in con.execute_command('INFO', 'COMMANDSTATS').items()}
        entry = stats.get(f'cmdstat_{command.lower()}', {})
        total += entry.get('calls', 0) + entry.get('rejected_calls', 0)
    return total

@skip(cluster=False)
def test_coordinator_rejects_new_names_before_fanout(env: Env):
    """
    In a cluster the coordinator refuses a bad index name or alias itself, so
    the command never reaches a shard.
    """
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.ALIASADD', 'al', 'idx').ok()
    env.expect('FT.ALIASUPDATE', 'al', 'idx').ok()
    shard_commands = ['_FT.CREATE', '_FT.ALIASADD', '_FT.ALIASUPDATE']
    before = {cmd: _shard_calls(env, cmd) for cmd in shard_commands}
    # The accepted commands above reached the shards, so the counts below can tell.
    for cmd, calls in before.items():
        env.assertGreater(calls, 0, message=cmd)

    for name, rule in REJECTED_NAMES:
        env.expect('FT.CREATE', name, 'SCHEMA', 't', 'TEXT').error() \
            .equal(f'{PARSE_ARGS} Index name {rule}')
        env.expect('FT.ALIASADD', name, 'idx').error().equal(f'{PARSE_ARGS} Alias {rule}')
        env.expect('FT.ALIASUPDATE', name, 'idx').error().equal(f'{PARSE_ARGS} Alias {rule}')
    for cmd, calls in before.items():
        env.assertEqual(_shard_calls(env, cmd), calls, message=cmd)

@skip(cluster=True)
def test_restored_blank_and_control_char_names_still_work(env: Env):
    """
    Index names and aliases that are blank or hold control bytes can no longer
    be created by a client, but may still arrive in persisted data. A restored
    schema and an RDB reload keep them, they answer by their exact name, and an
    FT.ALIASUPDATE that names such an alias is refused without removing or
    moving it.
    """
    env.cmd('DEBUG', 'MARK-INTERNAL-CLIENT')
    # Placeholders have the restored names' lengths, so the dumped strings' length prefixes stay
    # valid.
    names = [(b'zq1', b'   '), (b'zq2zq', b'id\r\nx')]
    aliases = [(b'zqa', b'a\tb'), (b'zqbb', b'    ')]
    payloads = []
    for i, (placeholder, _) in enumerate(names):
        env.expect('FT.CREATE', placeholder, 'SCHEMA', 't', 'TEXT').ok()
        renames = [names[i]]
        if i == 0:
            # Both aliases go on the first index.
            for alias_placeholder, _ in aliases:
                env.expect('FT.ALIASADD', alias_placeholder, placeholder).ok()
            renames += aliases
        dump, encode = env.cmd(debug_cmd(), 'DUMP_SCHEMA', placeholder, NEVER_DECODE=True)
        for before, after in renames:
            env.assertEqual(dump.count(before + b'\x00'), 1)
            dump = dump.replace(before + b'\x00', after + b'\x00')
        payloads.append((encode, dump))
        env.expect('FT.DROPINDEX', placeholder).ok()

    for encode, dump in payloads:
        env.expect('_FT._RESTOREIFNX', 'SCHEMA', encode, dump).ok()
    first, second = names[0][1], names[1][1]
    tab_alias, blank_alias = aliases[0][1], aliases[1][1]

    for _ in range(2):
        # FT._LIST and FT.INFO print the names as simple strings, which escape CR and LF.
        env.assertEqual(sorted(env.cmd('FT._LIST')), sorted(['   ', 'id\\r\\nx']))
        env.assertEqual(index_info(env, second)['index_name'], 'id\\r\\nx')
        env.assertEqual(sorted(env.cmd('FT.ALIASLIST', first)),
                        sorted([tab_alias.decode(), blank_alias.decode()]))
        for name in (first, second, tab_alias, blank_alias):
            env.expect('FT.SEARCH', name, '*').equal([0])
        # The names also survive an RDB reload.
        env.expect('DEBUG', 'RELOAD').ok()

    # Refused before the old alias is removed, so both stay on the first index.
    env.expect('FT.ALIASUPDATE', tab_alias, second).error() \
        .equal(f'{PARSE_ARGS} Alias {CONTROL_CHAR_RULE}')
    env.expect('FT.ALIASUPDATE', blank_alias, second).error() \
        .equal(f'{PARSE_ARGS} Alias {BLANK_RULE}')
    env.assertEqual(sorted(env.cmd('FT.ALIASLIST', first)),
                    sorted([tab_alias.decode(), blank_alias.decode()]))
    env.assertEqual(env.cmd('FT.ALIASLIST', second), [])

    env.expect('FT.ALIASDEL', tab_alias).ok()
    env.expect('FT.ALIASDEL', blank_alias).ok()
    env.expect('FT.DROPINDEX', first).ok()
    env.expect('FT.DROPINDEX', second).ok()
    env.expect('FT._LIST').equal([])
