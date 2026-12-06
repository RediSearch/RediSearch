# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from includes import *
from common import *
from RLTest import Env
import struct

def test_and_or_v1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE').ok()

    env.expect('FT.EXPLAIN', 'idx', 'hello world | goodbye moon').equal(r'''
UNION {
  INTERSECT {
    UNION {
      hello
      +hello(expanded)
    }
    UNION {
      world
      +world(expanded)
    }
  }
  INTERSECT {
    UNION {
      goodbye
      +goodby(expanded)
      goodby(expanded)
    }
    UNION {
      moon
      +moon(expanded)
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello world | "goodbye" moon').equal(r'''
INTERSECT {
  UNION {
    INTERSECT {
      UNION {
        hello
        +hello(expanded)
      }
      UNION {
        world
        +world(expanded)
      }
    }
    goodbye
  }
  UNION {
    moon
    +moon(expanded)
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello world | goodbye "moon"').equal(r'''
INTERSECT {
  UNION {
    INTERSECT {
      UNION {
        hello
        +hello(expanded)
      }
      UNION {
        world
        +world(expanded)
      }
    }
    UNION {
      goodbye
      +goodby(expanded)
      goodby(expanded)
    }
  }
  moon
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '"hello" "world" | "goodbye" "moon"').equal(r'''
INTERSECT {
  hello
  UNION {
    world
    goodbye
  }
  moon
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '("hello" "world")|(("hello" "world")|("hallo" "world"|"werld") | "hello" "world" "werld")').equal(r'''
UNION {
  INTERSECT {
    hello
    world
  }
  INTERSECT {
    UNION {
      INTERSECT {
        hello
        world
      }
      INTERSECT {
        hallo
        UNION {
          world
          werld
        }
      }
      hello
    }
    world
    werld
  }
}
'''[1:])

def test_and_or_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 'SORTABLE').ok()

    env.expect('FT.EXPLAIN', 'idx', 'hello world | goodbye moon').equal(r'''
UNION {
  INTERSECT {
    UNION {
      hello
      +hello(expanded)
    }
    UNION {
      world
      +world(expanded)
    }
  }
  INTERSECT {
    UNION {
      goodbye
      +goodby(expanded)
      goodby(expanded)
    }
    UNION {
      moon
      +moon(expanded)
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello world | "goodbye" moon').equal(r'''
UNION {
  INTERSECT {
    UNION {
      hello
      +hello(expanded)
    }
    UNION {
      world
      +world(expanded)
    }
  }
  INTERSECT {
    EXACT {
      goodbye
    }
    UNION {
      moon
      +moon(expanded)
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello world | goodbye "moon"').equal(r'''
UNION {
  INTERSECT {
    UNION {
      hello
      +hello(expanded)
    }
    UNION {
      world
      +world(expanded)
    }
  }
  INTERSECT {
    UNION {
      goodbye
      +goodby(expanded)
      goodby(expanded)
    }
    EXACT {
      moon
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '"hello" "world" | "goodbye" "moon"').equal(r'''
UNION {
  INTERSECT {
    EXACT {
      hello
    }
    EXACT {
      world
    }
  }
  INTERSECT {
    EXACT {
      goodbye
    }
    EXACT {
      moon
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '("hello" "world")|(("hello" "world")|("hallo" "world"|"werld") | "hello" "world" "werld")').equal(r'''
UNION {
  INTERSECT {
    EXACT {
      hallo
    }
    EXACT {
      world
    }
  }
  EXACT {
    werld
  }
  INTERSECT {
    EXACT {
      hello
    }
    EXACT {
      world
    }
  }
  INTERSECT {
    EXACT {
      hello
    }
    EXACT {
      world
    }
    EXACT {
      werld
    }
  }
  INTERSECT {
    EXACT {
      hello
    }
    EXACT {
      world
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '(\'hello\' \'world\')').equal(r'''
INTERSECT {
  EXACT {
    hello
  }
  EXACT {
    world
  }
}
'''[1:])

def test_modifier_v1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't1', 'TEXT', 'NOSTEM', 't2', 'TEXT', 'SORTABLE', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world @t2:howdy').equal(r'''
INTERSECT {
  @t1:INTERSECT {
    @t1:hello
    @t1:world
  }
  @t2:UNION {
    @t2:howdy
    @t2:+howdi(expanded)
    @t2:howdi(expanded)
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '@t1:(hello|world|mars)').equal(r'''
@t1:UNION {
  @t1:hello
  @t1:world
  @t1:mars
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world').equal(env.expect('FT.EXPLAIN', 'idx', '@t1:(hello world)').res)

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello=>{$weight:5} world').equal(env.expect('FT.EXPLAIN', 'idx', '@t1:(hello=>{$weight:5}) world').res)

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world=>[KNN 10 @v $B]', 'PARAMS', 2, 'B', '#blob#').error().contains('Syntax error')
    env.expect('FT.EXPLAIN', 'idx', '@t1:(hello world)=>[KNN 10 @v $B]', 'PARAMS', 2, 'B', '#blob#').error().contains('Syntax error')

def test_modifier_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't1', 'TEXT', 'NOSTEM', 't2', 'TEXT', 'SORTABLE', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world @t2:howdy').equal(r'''
INTERSECT {
  @t1:hello
  UNION {
    world
    +world(expanded)
  }
  @t2:UNION {
    @t2:howdy
    @t2:+howdi(expanded)
    @t2:howdi(expanded)
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '@t1:(hello|world|mars)').equal('''
@t1:UNION {
  @t1:hello
  @t1:world
  @t1:mars
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world').equal(env.expect('FT.EXPLAIN', 'idx', '@t1:(hello) world').res)
    env.expect('FT.EXPLAIN', 'idx', '@t1:hello=>{$weight:5} world').equal(env.expect('FT.EXPLAIN', 'idx', '@t1:(hello=>{$weight:5}) world').res)
    env.expect('FT.EXPLAIN', 'idx', '@t1:hello world=>[KNN 10 @v $B]', 'PARAMS', 2, 'B', '#blob#').error().contains('Syntax error')

    env.expect('FT.EXPLAIN', 'idx', '@t1:(hello world)=>[KNN 10 @v $B]', 'PARAMS', 2, 'B', '#blob#').equal(r'''
VECTOR {
  @t1:INTERSECT {
    @t1:hello
    @t1:world
  }
} => {K=10 nearest vectors to `$B` in vector index associated with field @v, yields distance as `__v_score`}
'''[1:])

def test_filters_v1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 't2', 'TAG', 'n', 'NUMERIC', 'g', 'GEO', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', 'very simple | @t:hello @t2:{ free\\ world } (@n:[1 2]|@n:[3 4]) (@g:[1.5 0.5 0.5 km] -@g:[2.5 1.5 0.5 km])').equal(r'''
INTERSECT {
  UNION {
    INTERSECT {
      UNION {
        very
        +veri(expanded)
        veri(expanded)
      }
      UNION {
        simple
        +simpl(expanded)
        simpl(expanded)
      }
    }
    @t:UNION {
      @t:hello
      @t:+hello(expanded)
    }
  }
  TAG:@t2 {
    free\ world
  }
  UNION {
    NUMERIC {1.000000 <= @n <= 2.000000}
    NUMERIC {3.000000 <= @n <= 4.000000}
  }
  INTERSECT {
    GEO g:{1.500000,0.500000 --> 0.500000 km}
    NOT{
      GEO g:{2.500000,1.500000 --> 0.500000 km}
    }
  }
}
'''[1:])

def test_filters_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 't2', 'TAG', 'n', 'NUMERIC', 'g', 'GEO', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', 'very simple | @t:hello @t2:{ free\\ world } (@n:[1 2]|@n:[3 4]) (@g:[1.5 0.5 0.5 km] -@g:[2.5 1.5 0.5 km])').equal(r'''
UNION {
  INTERSECT {
    UNION {
      very
      +veri(expanded)
      veri(expanded)
    }
    UNION {
      simple
      +simpl(expanded)
      simpl(expanded)
    }
  }
  INTERSECT {
    @t:UNION {
      @t:hello
      @t:+hello(expanded)
    }
    TAG:@t2 {
      free\ world
    }
    UNION {
      NUMERIC {1.000000 <= @n <= 2.000000}
      NUMERIC {3.000000 <= @n <= 4.000000}
    }
    INTERSECT {
      GEO g:{1.500000,0.500000 --> 0.500000 km}
      NOT{
        GEO g:{2.500000,1.500000 --> 0.500000 km}
      }
    }
  }
}
'''[1:])

def test_combinations_v1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 't2', 'TAG', 'n', 'NUMERIC', 'g', 'GEO', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', 'hello | "world" again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
INTERSECT {
  UNION {
    UNION {
      hello
      +hello(expanded)
    }
    world
  }
  UNION {
    again
    +again(expanded)
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello | -"world" again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
UNION {
  UNION {
    hello
    +hello(expanded)
  }
  NOT{
    INTERSECT {
      world
      UNION {
        again
        +again(expanded)
      }
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello ~-"world" ~again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
INTERSECT {
  UNION {
    hello
    +hello(expanded)
  }
  OPTIONAL{
    NOT{
      world
    }
  }
  OPTIONAL{
    UNION {
      again
      +again(expanded)
    }
  }
}
'''[1:])

def test_combinations_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT', 't2', 'TAG', 'n', 'NUMERIC', 'g', 'GEO', 'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2','DISTANCE_METRIC', 'L2').ok()

    env.expect('FT.EXPLAIN', 'idx', 'hello | "world" again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
UNION {
  UNION {
    hello
    +hello(expanded)
  }
  INTERSECT {
    EXACT {
      world
    }
    UNION {
      again
      +again(expanded)
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello | -"world" again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
UNION {
  UNION {
    hello
    +hello(expanded)
  }
  INTERSECT {
    NOT{
      EXACT {
        world
      }
    }
    UNION {
      again
      +again(expanded)
    }
  }
}
'''[1:])

    env.expect('FT.EXPLAIN', 'idx', 'hello ~-"world" ~again', 'PARAMS', 2, 'B', '#blob#').equal(r'''
INTERSECT {
  UNION {
    hello
    +hello(expanded)
  }
  OPTIONAL{
    NOT{
      EXACT {
        world
      }
    }
  }
  OPTIONAL{
    UNION {
      again
      +again(expanded)
    }
  }
}
'''[1:])

def nest_exp(modifier, term, is_and, i):
    if i == 1:
        return '(@' + modifier + ':' + term + str(i) + ')'
    return '(' + term + str(i) + (' ' if is_and else '|') + nest_exp(modifier, term, is_and, i - 1) + ')'

def testUnsupportedNesting(env):
    nest_level = 200
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'mod', 'TEXT').ok()

    and_exp = nest_exp('mod', 'a', True, nest_level)
    or_exp = nest_exp('mod', 'a', False, nest_level)
    # env.debugPrint(and_exp, force=TEST_DEBUG)
    # env.debugPrint(or_exp, force=TEST_DEBUG)
    env.expect('ft.search', 'idx', and_exp, 'DIALECT', 1).error().contains('SEARCH_SYNTAX Syntax error at offset')
    env.expect('ft.search', 'idx', and_exp, 'DIALECT', 2).error().contains('SEARCH_SYNTAX Parser stack overflow')
    env.expect('ft.search', 'idx', or_exp, 'DIALECT', 1).error().contains('SEARCH_SYNTAX Syntax error at offset')
    env.expect('ft.search', 'idx', or_exp, 'DIALECT', 2).error().contains('SEARCH_SYNTAX Parser stack overflow')

def testSupportedNesting_v1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    nest_level = 30
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'mod', 'TEXT').ok()

    and_exp = nest_exp('mod', 'a', True, nest_level)
    or_exp = nest_exp('mod', 'a', False, nest_level)
    # env.debugPrint(and_exp, force=TEST_DEBUG)
    # env.debugPrint(or_exp, force=TEST_DEBUG)
    env.expect('ft.search', 'idx', and_exp).equal([0])
    env.expect('ft.search', 'idx', or_exp).equal([0])

def testSupportedNesting_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    nest_level = 84
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'mod', 'TEXT').ok()

    and_exp = nest_exp('mod', 'a', True, nest_level)
    or_exp = nest_exp('mod', 'a', False, nest_level)
    # env.debugPrint(and_exp, force=TEST_DEBUG)
    # env.debugPrint(or_exp, force=TEST_DEBUG)
    env.expect('ft.search', 'idx', and_exp).equal([0])
    env.expect('ft.search', 'idx', or_exp).equal([0])

def testLongUnionList(env):
    env.expect('FT.CREATE', 'idx1', 'SCHEMA', 'n', 'NUMERIC', 't', 'TEXT').ok()
    env.expect('FT.CREATE', 'idx2', 'SCHEMA', 'n', 'NUMERIC', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    num_args = 300
    for i in range(1, num_args+1):
        conn.execute_command('HSET', f'doc{i}', 't', f't{i}', 'n', i)
    arg = '|'.join([f't{i}' for i in range(1, num_args+1)])
    env.expect('ft.search', 'idx1', f'@t:({arg})', 'SORTBY', 'n', 'NOCONTENT').equal([num_args, *[f'doc{i}' for i in range(1, 11)]])
    env.expect('ft.search', 'idx2', f'@t:{{{arg}}}', 'SORTBY', 'n', 'NOCONTENT').equal([num_args, *[f'doc{i}' for i in range(1, 11)]])

    # Make sure we get a single union node of all the args, and not a deep tree
    exact_arg = '|'.join([f'"t{i}"' for i in range(1, num_args+1)])
    dialect = env.cmd(config_cmd(), "GET", "DEFAULT_DIALECT")[0][1]
    if (dialect == 1):
      env.expect('FT.EXPLAIN', 'idx1', f'@t:({exact_arg})').equal('@t:UNION {\n' + '\n'.join([f'  @t:t{i}' for i in range(1, num_args+1)]) + '\n}\n')
    elif (dialect == 2):
      env.expect('FT.EXPLAIN', 'idx1', f'@t:({exact_arg})').equal('@t:UNION {\n' + '\n'.join([f'  @t:EXACT {{\n    @t:t{i}\n  }}' for i in range(1, num_args+1)]) + '\n}\n')

def testModifierList(env):
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't1', 'TEXT', 't2', 'TEXT').ok()
    env.expect('FT.EXPLAIN', 'idx', '@t1|t2:(text value)').equal(r'''
@t1|t2:INTERSECT {
  @t1|t2:UNION {
    @t1|t2:text
    @t1|t2:+text(expanded)
  }
  @t1|t2:UNION {
    @t1|t2:value
    @t1|t2:+valu(expanded)
    @t1|t2:valu(expanded)
  }
}
'''[1:])

def testQuotes_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't1', 'TEXT', 't2', 'TAG', 'INDEXEMPTY').ok()
    query_to_explain = {
        '@t1:("hello")':
            'EXACT {\n  t1\n  hello\n}\n',
        '@t1:("hello world")':
            'EXACT {\n  t1\n  hello\n  world\n}\n',
        '@t1:("$param")':
            'EXACT {\n  t1\n  $param\n}\n',
        '@t2:{"hello world"}':
            'EXACT {\n  t2\n  hello\n  world\n}\n',
        '@t2:{"" world}':
            'EXACT {\n  t2\n  world\n}\n',
        r'@t2:{"$param\!"}': # Hits the quote attribute quote parser syntax
            'EXACT {\n  t2\n  $param!\n}\n',
    }
    for query, expected in query_to_explain.items():
        env.expect('FT.EXPLAIN', 'idx', f'\'{query}\'').equal(expected)
        squote_query = query.replace('"', '\'')
        env.expect('FT.EXPLAIN', 'idx', f'"{squote_query}"').equal(expected)

def testTagQueryWithStopwords_V2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'tag', 'TAG').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc1', 'tag', 'as is the with by')
    conn.execute_command('HSET', 'doc2', 'tag', 'as,is,the,with,by')
    env.expect('FT.EXPLAIN', 'idx', '@tag:{as is the with by}').equal(r'''
TAG:@tag {
  as is the with by
}
'''[1:])
    env.expect('FT.SEARCH', 'idx', '@tag:{as is the with by}', 'NOCONTENT').equal([1, 'doc1'])

    conn.execute_command('HSET', 'doc3', 'tag', 'cat dog')
    conn.execute_command('HSET', 'doc4', 'tag', 'cat with dog')
    env.expect('FT.EXPLAIN', 'idx', '@tag:{cat with dog}').equal(r'''
TAG:@tag {
  cat with dog
}
'''[1:])
    env.expect('FT.SEARCH', 'idx', '@tag:{cat with dog}', 'NOCONTENT').equal([1, 'doc4'])

    env.expect('FT.CREATE', 'custom_idx', 'STOPWORDS', 2, 'foo', 'bar', 'SCHEMA', 'tag', 'TAG').ok()
    conn.execute_command('HSET', 'doc5', 'tag', 'foo bar')
    conn.execute_command('HSET', 'doc7', 'tag', 'cat foo dog')
    env.expect('FT.EXPLAIN', 'custom_idx', '@tag:{foo bar}').equal(r'''
TAG:@tag {
  foo bar
}
'''[1:])
    env.expect('FT.SEARCH', 'custom_idx', '@tag:{foo bar}', 'NOCONTENT').equal([1, 'doc5'])
    env.expect('FT.SEARCH', 'idx', '@tag:{cat foo dog}', 'NOCONTENT').equal([1, 'doc7'])

@skip(cluster=True)
def testTagExplainPhrase_MOD8666():
    """A tag phrase such as {bar foo} is a single tag value made of two words, not an
    intersection of two values; FT.EXPLAIN must match how the query is actually evaluated."""
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TAG').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc:1', 't', 'bar')
    conn.execute_command('HSET', 'doc:2', 't', 'foo')
    conn.execute_command('HSET', 'doc:3', 't', 'bar,foo')
    conn.execute_command('HSET', 'doc:4', 't', 'bar foo')

    expected = r'''
TAG:@t {
  bar foo
}
'''[1:]
    env.expect('FT.EXPLAIN', 'idx', '@t:{bar foo}').equal(expected)
    env.expect('FT.EXPLAIN', 'idx', '@t:{"bar foo"}').equal(expected)
    env.expect('FT.SEARCH', 'idx', '@t:{bar foo}', 'NOCONTENT').equal([1, 'doc:4'])
    env.expect('FT.EXPLAIN', 'idx', '@t:{$a $b}', 'PARAMS', 4, 'a', 'bar', 'b', 'foo').equal(expected)

    env.expect('FT.EXPLAIN', 'idx', '@t:{bar foo} | @t:{foo}').equal(r'''
UNION {
  TAG:@t {
    bar foo
  }
  TAG:@t {
    foo
  }
}
'''[1:])

def testTagQueryWithOR_V2():
  env = Env(moduleArgs = 'DEFAULT_DIALECT 2')
  env.expect('FT.CREATE', 'idx', 'SCHEMA', 'tag', 'TAG').ok()
  conn = getConnectionByEnv(env)
  conn.execute_command('HSET', 'doc1', 'tag', 'x y')
  conn.execute_command('HSET', 'doc2', 'tag', 'apple')
  conn.execute_command('HSET', 'doc3', 'tag', 'banana')

 # tag_list ::= taglist OR affix (affix is suffix)
  env.expect('FT.EXPLAIN', 'idx', '@tag:{x y | *ple }').equal(r'''
TAG:@tag {
  x y
  SUFFIX{*ple}
}
'''[1:])
  env.expect('FT.SEARCH', 'idx', '@tag:{x y | *ple }').equal([2, 'doc1', ['tag', 'x y'], 'doc2', ['tag', 'apple']])

  # tag_list ::= taglist OR affix (affix is prefix)
  env.expect('FT.EXPLAIN', 'idx', '@tag:{x y | ba* }').equal(r'''
TAG:@tag {
  x y
  PREFIX{ba*}
}
'''[1:])
  env.expect('FT.SEARCH', 'idx', '@tag:{x y | ba* }').equal([2, 'doc1', ['tag', 'x y'], 'doc3', ['tag', 'banana']])

 # tag_list ::= taglist OR affix (affix is contains)
  env.expect('FT.EXPLAIN', 'idx', '@tag:{x y | *pl* }').equal(r'''
TAG:@tag {
  x y
  INFIX{*pl*}
}
'''[1:])
  env.expect('FT.SEARCH', 'idx', '@tag:{x y | *pl* }').equal([2, 'doc1', ['tag', 'x y'], 'doc2', ['tag', 'apple']])

# taglist OR param_term_case
  env.expect('FT.EXPLAIN', 'idx', '@tag:{x y | banana }').equal(r'''
TAG:@tag {
  x y
  banana
}
'''[1:])
  env.expect('FT.SEARCH', 'idx', '@tag:{x y | banana }').equal([2, 'doc1', ['tag', 'x y'], 'doc3', ['tag', 'banana']])

def testTagQueryWithStopwords_V1():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 1')
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'tag', 'TAG').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'doc1', 'tag', 'cat')
    conn.execute_command('HSET', 'doc2', 'tag', 'dog')
    env.expect('FT.EXPLAIN', 'idx', '@tag:{cat dog}').equal(r'''
TAG:@tag {
  cat dog
}
'''[1:])
    env.expect('FT.SEARCH', 'idx', '@tag:{cat dog}', 'NOCONTENT').equal([0])
    env.expect('FT.SEARCH', 'idx', '@tag:{cat}', 'NOCONTENT').equal([1, 'doc1'])

    # error when contain stopwords
    env.expect('FT.SEARCH', 'idx', '@tag:{with dog}').error().contains('Syntax error')

def test_intersection_v2():
    env = Env(moduleArgs = 'DEFAULT_DIALECT 2')

    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'text', 'TEXT', 'NOSTEM', 'tag', 'TAG').ok()

    expected = r'''
INTERSECT {
  foo
  bar
  baz
}
'''[1:]

    # Test text intersection
    env.expect('FT.EXPLAIN', 'idx', 'foo bar baz', 'VERBATIM').equal(expected)
    env.expect('FT.EXPLAIN', 'idx', '(foo bar) baz', 'VERBATIM').equal(expected)
    env.expect('FT.EXPLAIN', 'idx', 'baz (foo bar)', 'VERBATIM').equal(expected)

    expected = r'''
INTERSECT {
  @text:foo
  bar
  TAG:@tag {
    baz
  }
}
'''[1:]
    # Test combination of text and tag intersection (not text-only)
    env.expect('FT.EXPLAIN', 'idx', '@text:foo bar @tag:{baz}', 'VERBATIM').equal(expected)
    env.expect('FT.EXPLAIN', 'idx', '(@text:foo bar) @tag:{baz}', 'VERBATIM').equal(expected)
    env.expect('FT.EXPLAIN', 'idx', '@tag:{baz} (@text:foo bar)', 'VERBATIM').equal(expected)

@skip(cluster=True)
def test_invalid_query_attributes(env):
    """Test that invalid query attribute values produce proper errors."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()

    # Invalid $slop value (not a number)
    env.expect('FT.SEARCH', 'idx', 'hello=>{$slop: abc}').error() \
        .contains('Invalid value')

    # Invalid $slop value (below minimum of -1)
    env.expect('FT.SEARCH', 'idx', 'hello=>{$slop: -2}').error() \
        .contains('Invalid value')

    # Invalid $inorder value (not a boolean)
    env.expect('FT.SEARCH', 'idx', 'hello=>{$inorder: abc}').error() \
        .contains('Invalid value')

    # Invalid $weight value (not a number)
    env.expect('FT.SEARCH', 'idx', 'hello=>{$weight: abc}').error() \
        .contains('Invalid value')

    # Invalid $weight value (negative)
    env.expect('FT.SEARCH', 'idx', 'hello=>{$weight: -1}').error() \
        .contains('Invalid value')

    # Unrecognized attribute name
    env.expect('FT.SEARCH', 'idx', 'hello=>{$bogus: 42}').error() \
        .contains('Invalid attribute')

def test_query_local_slop_range(env):
    """Check the slop range both directly and through the cluster coordinator."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'body', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    keys = ['exact', 'one-gap', 'two-gap']
    if env.env == 'oss-cluster':
        tags = list(distinct_shard_tags(conn))
        keys = [f'{key}{{{tags[i % len(tags)]}}}' for i, key in enumerate(keys)]
    for key, body in zip(keys, ('alpha beta', 'alpha middle beta', 'alpha middle one beta')):
        conn.execute_command('HSET', key, 'body', body)

    phrase = '@body:(alpha beta)=>{{$slop:{};$inorder:true}}'
    max_slop = 2**31 - 1
    expected = [3, *sorted(keys)]
    for dialect in (1, 2):
        result = env.cmd('FT.SEARCH', 'idx', phrase.format(max_slop), 'NOCONTENT', 'DIALECT', dialect)
        env.assertEqual([result[0], *sorted(result[1:])], expected)
        for slop in (max_slop + 1, 2**32 + 1):
            env.expect('FT.SEARCH', 'idx', phrase.format(slop), 'DIALECT', dialect).error() \
                .contains(f'SEARCH_SYNTAX Invalid value ({slop}) for `slop`')

    result = env.cmd('FT.SEARCH', 'idx', phrase.format(-1), 'NOCONTENT', 'SLOP', 1, 'DIALECT', 2)
    env.assertEqual([result[0], *sorted(result[1:])], [2, *sorted(keys[:2])])

    env.expect('FT.SEARCH', 'idx', phrase.format('$p'), 'PARAMS', 2, 'p', max_slop + 1,
               'DIALECT', 2).error().contains(f'SEARCH_SYNTAX Invalid value ({max_slop + 1}) for `slop`')

@skip(cluster=True)
def test_explain_with_inkeys(env):
    """FT.EXPLAIN with INKEYS renders IDS node in the explain output."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    conn.execute_command('HSET', 'doc1', 't', 'hello')
    conn.execute_command('HSET', 'doc2', 't', 'world')

    res = env.cmd('FT.EXPLAIN', 'idx', 'hello', 'INKEYS', '2', 'doc1', 'doc2')
    env.assertContains('IDS', res)

def test_escaped_field_names(env):
    # Field names are unescaped for the lookup without changing the client's query text.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'field.with,punct', 'TEXT',
               'v-ec', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    blob = struct.pack('2f', 1.0, 2.0)
    conn.execute_command('HSET', '{doc}:1', 'field.with,punct', 'punt', 'v-ec', blob)

    res = env.cmd('FT.SEARCH', 'idx', r'@field\.with\,punct:(punt)', 'NOCONTENT')
    env.assertEqual(res, [1, '{doc}:1'])

    # The default score field is named after the unescaped vector field.
    res = env.cmd('FT.SEARCH', 'idx', r'*=>[KNN 1 @v\-ec $b]', 'PARAMS', '2', 'b', blob,
                  'RETURN', '1', '__v-ec_score')
    env.assertEqual(res, [1, '{doc}:1', ['__v-ec_score', '0']])

    # On a cluster the coordinator parses the KNN query too; the shards must still see the escaped name.
    res = env.cmd('FT.AGGREGATE', 'idx', r'*=>[KNN 1 @v\-ec $b]', 'PARAMS', '2', 'b', blob,
                  'LOAD', '1', '@__key')
    env.assertEqual(res[0], 1, message=res)
    env.assertEqual(to_dict(res[1]), {'__key': '{doc}:1', '__v-ec_score': '0'})

@skip(cluster=True)
def test_quoted_param_and_exact_tokens(env):
    # A quoted `$name` is a verbatim term that keeps its `$`; exact phrases split on separators.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    env.expect('FT.EXPLAIN', 'idx', '"$Val1"').equal('EXACT {\n  $val1\n}\n')
    env.expect('FT.EXPLAIN', 'idx', "'$Val1'").equal('EXACT {\n  $val1\n}\n')
    env.expect('FT.EXPLAIN', 'idx', '"Hello, wOrld foo"').equal('EXACT {\n  hello\n  world\n  foo\n}\n')

@skip(cluster=True)
def test_escaped_field_name_in_field_list(env):
    """Every name in an `@a|b:` field list is unescaped, not just the first."""
    conn = getConnectionByEnv(env)
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'sub-title', 'TEXT', 'body', 'TEXT', 'tag-f', 'TAG').ok()
    conn.execute_command('HSET', 'doc1', 'title', 'x', 'sub-title', 'hello')

    for dialect in range(1, set_max_dialect(env) + 1):
        for query in [r'@sub\-title|title:hello', r'@title|sub\-title:hello', r'@title|body|sub\-title:hello']:
            res = env.cmd('FT.SEARCH', 'idx', query, 'NOCONTENT', 'DIALECT', dialect)
            env.assertEqual(res, [1, 'doc1'], message=f'{query} DIALECT {dialect}')

    # Errors on a later name report it unescaped.
    for dialect in range(2, set_max_dialect(env) + 1):
        env.expect('FT.SEARCH', 'idx', r'@title|no\-such:hello', 'DIALECT', dialect).error() \
            .contains('Unknown field at offset 7 near no-such')
        env.expect('FT.SEARCH', 'idx', r'@title|tag\-f:hello', 'DIALECT', dialect).error() \
            .contains('Expected a TEXT field at offset 7 near tag-f')

@skip(cluster=False)
def test_escaped_field_name_in_field_list_coord_knn(env):
    """The coordinator's KNN parse leaves an escaped field-list name intact for the shards."""
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 'title', 'TEXT', 'sub-title', 'TEXT',
               'v', 'VECTOR', 'FLAT', '6', 'TYPE', 'FLOAT32', 'DIM', '2', 'DISTANCE_METRIC', 'L2').ok()
    conn = getConnectionByEnv(env)
    blob = struct.pack('2f', 1.0, 2.0)
    conn.execute_command('HSET', '{doc}:1', 'title', 'x', 'sub-title', 'hello', 'v', blob)

    query = r'(@title|sub\-title:hello)=>[KNN 1 @v $b]'
    res = env.cmd('FT.SEARCH', 'idx', query, 'PARAMS', '2', 'b', blob, 'NOCONTENT', 'DIALECT', 2)
    env.assertEqual(res, [1, '{doc}:1'])
    res = env.cmd('FT.AGGREGATE', 'idx', query, 'PARAMS', '2', 'b', blob, 'LOAD', '1', '@__key', 'DIALECT', 2)
    env.assertEqual(res[0], 1, message=res)
    env.assertEqual(to_dict(res[1])['__key'], '{doc}:1')

@skip(cluster=True)
def test_unterminated_quotes_are_syntax_errors(env):
    # A quote that is never closed is rejected, and a closed quoted `$name` is still a verbatim term.
    env.expect('FT.CREATE', 'idx', 'SCHEMA', 't', 'TEXT').ok()
    # The error is reported at the unterminated quote itself.
    for query in ['"hello', '"$x', '"a b', '"$x y', '"$x )', '"*']:
        env.expect('FT.EXPLAIN', 'idx', query).error().contains('SEARCH_SYNTAX Syntax error at offset 0 near "')
    env.expect('FT.EXPLAIN', 'idx', '@t:"hello').error().contains('SEARCH_SYNTAX Syntax error at offset 3 near "')
    env.expect('FT.EXPLAIN', 'idx', '"a" "b').error().contains('SEARCH_SYNTAX Syntax error at offset 4 near "')
    env.expect('FT.EXPLAIN', 'idx', '"$x"').equal('EXACT {\n  $x\n}\n')
