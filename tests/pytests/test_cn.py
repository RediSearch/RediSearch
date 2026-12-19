# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import redis
import unittest
import os
from common import *


SRCTEXT=os.path.join(os.path.dirname(__file__), '..', 'ctests', 'cn_sample.txt')
GENTXT=os.path.join(os.path.dirname(__file__), '..', 'ctests', 'genesis.txt')

GEN_CN_S = """
太初，上帝创造了天地。 那时，大地空虚混沌，还没有成形，黑暗笼罩着深渊，上帝的灵运行在水面上。 上帝说：“要有光！”就有了光。 上帝看光是好的，就把光和暗分开， 称光为昼，称暗为夜。晚上过去，早晨到来，这是第一天。 上帝说：“水与水之间要有穹苍，把水分开。” 果然如此。上帝开辟了穹苍，用穹苍将水上下分开。 上帝称穹苍为天空。晚上过去，早晨到来，这是第二天。
"""

GEN_CN_T = """
太初，上帝創造了天地。 那時，大地空虛混沌，還沒有成形，黑暗籠罩著深淵，上帝的靈運行在水面上。 上帝說：「要有光！」就有了光。 上帝看光是好的，就把光和暗分開， 稱光為晝，稱暗為夜。晚上過去，早晨到來，這是第一天。 上帝說：「水與水之間要有穹蒼，把水分開。」 果然如此。上帝開闢了穹蒼，用穹蒼將水上下分開。 上帝稱穹蒼為天空。晚上過去，早晨到來，這是第二天。
"""


def testCn(env):
    text = open(SRCTEXT).read()
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE', 'CHINESE', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'FIELDS', 'txt', text)
    res = env.cmd('ft.search', 'idx', '之旅', 'SUMMARIZE', 'HIGHLIGHT', 'LANGUAGE', 'chinese')
    cn = '2009年８月６日开始大学<b>之旅</b>，岳阳今天的气温为38.6℃, 也就是101.48℉... ， 单位 和 全角 : 2009年 8月 6日 开始 大学 <b>之旅</b> ， 岳阳 今天 的 气温 为 38.6℃ , 也就是 101... '
    env.assertContains(cn, res[2])

    res = env.cmd('ft.search', 'idx', 'hacker', 'summarize', 'highlight')
    cn = ' visit http://code.google.com/p/jcseg, we all admire the <b>hacker</b> spirit!特殊数字: ① ⑩ ⑽ ㈩. ... p / jcseg , we all admire appreciate like love enjoy the <b>hacker</b> spirit mind ! 特殊 数字 : ① ⑩ ⑽ ㈩ . ~~~ ... '
    env.assertContains(cn, res[2])

    # Check that we can tokenize english with friso (sub-optimal, but don't want gibberish)
    gentxt = open(GENTXT).read()
    con.execute_command('ft.add', 'idx', 'doc2', 1.0, 'FIELDS', 'txt', gentxt)
    res = env.cmd('ft.search', 'idx', 'abraham', 'summarize', 'highlight')
    cn = 'thy name any more be called Abram, but thy name shall be <b>Abraham</b>; for a father of many nations have I made thee. {17:6} And... and I will be their God. {17:9} And God said unto <b>Abraham</b>, Thou shalt keep my covenant therefore, thou, and thy seed... he hath broken my covenant. {17:15} And God said unto <b>Abraham</b>, As for Sarai thy wife, thou shalt not call her name Sarai... '
    env.assertContains(cn, res[2])

    # Add an empty document. Hope we don't crash!
    con.execute_command('ft.add', 'idx', 'doc3', 1.0, 'fields', 'txt1', '')

    # Check splitting. TODO - see how to actually test for matches
    env.cmd('ft.search', 'idx', 'redis客户端', 'language', 'chinese')
    env.cmd('ft.search', 'idx', '简介Redisson 是一个高级的分布式协调Redis客户端', 'language', 'chinese')

def testMixedHighlight(env):
    txt = r"""
Redis支持主从同步。数据可以从主服务器向任意数量的从服务器上同步，从服务器可以是关联其他从服务器的主服务器。这使得Redis可执行单层树复制。从盘可以有意无意的对数据进行写操作。由于完全实现了发布/订阅机制，使得从数据库在任何地方同步树时，可订阅一个频道并接收主服务器完整的消息发布记录。同步对读取操作的可扩展性和数据冗余很有帮助。[8]
"""
    # This test sets LANGUAGE_FIELD to a field that is not part of the document
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', 'chinese', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'language', 'chinese', 'fields', 'txt', txt)
    # Should not crash!
    env.cmd('ft.search', 'idx', 'redis', 'highlight')
    env.flush()

    # Test with LANGUAGE_FIELD = __language
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', '__language', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'language', 'chinese', 'fields', 'txt', txt)
    # Should not crash!
    env.cmd('ft.search', 'idx', 'redis', 'highlight')

def testTradSimp(env):
    # Ensure that traditional chinese characters get converted to their simplified variants
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', '__language', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('ft.add', 'idx', 'genS', 1.0, 'language', 'chinese', 'fields', 'txt', GEN_CN_S)
    con.execute_command('ft.add', 'idx', 'genT', 1.0, 'language', 'chinese', 'fields', 'txt', GEN_CN_T)

    res = env.cmd('ft.search', 'idx', '那时', 'language', 'chinese', 'highlight', 'summarize', **{NEVER_DECODE: []})
    env.assertContains(b'<b>\xe9\x82\xa3\xe6\x97\xb6</b>\xef... ', res[2])
    env.assertContains(b'<b>\xe9\x82\xa3\xe6\x99\x82</b>\xef... ', res[4])

    # The variants should still show up as different, so as to not modify
    res1 = {res[2][i]:res[2][i + 1] for i in range(0, len(res[2]), 2)}
    res2 = {res[4][i]:res[4][i + 1] for i in range(0, len(res[4]), 2)}
    env.assertTrue('那时'.encode('utf-8') in res1[b'txt'])
    env.assertTrue('那時'.encode('utf-8') in res2[b'txt'])

    # Ensure that searching in traditional still gives us the proper results:
    res = env.cmd('ft.search', 'idx', '那時', 'language', 'chinese', 'highlight', **{NEVER_DECODE: []})
    res1 = {res[2][i]:res[2][i + 1] for i in range(0, len(res[2]), 2)}
    res2 = {res[4][i]:res[4][i + 1] for i in range(0, len(res[4]), 2)}
    env.assertTrue('那时'.encode('utf-8') in res1[b'txt'])
    env.assertTrue('那時'.encode('utf-8') in res2[b'txt'])

def testMixedEscapes(env):
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', '__language', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con = env.getClusterConnectionIfNeeded()
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'language', 'chinese', 'fields', 'txt', 'hello\\-world 那时')
    con.execute_command('ft.add', 'idx', 'doc2', 1.0, 'fields', 'txt', 'hello\\-world')
    con.execute_command('ft.add', 'idx', 'doc3', 1.0, 'language', 'chinese', 'fields', 'txt', 'one \\:\\:hello two 器上同步 \\-hello world\\- two 器上同步')

    r = env.cmd('ft.search', 'idx', 'hello\\-world')
    env.assertEqual(2, r[0])
    env.assertContains('doc1', r)
    env.assertContains('doc2', r)
    r = env.cmd('ft.search', 'idx', '\\:\\:hello')
    env.assertEqual('doc3', r[1])
    r = env.cmd('ft.search', 'idx', '\\-hello')
    env.assertEqual('doc3', r[1])
    r = env.cmd('ft.search', 'idx', 'two')
    env.assertEqual('doc3', r[1])
    r = env.cmd('ft.search', 'idx', 'world\\-')
    env.assertEqual('doc3', r[1])

@skip(cluster=True)
def testNormalizedChineseEscapedSeparator(env):
    """Match an escaped separator after full-width letters shrink on normalization."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'txt', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'fullwidth', 'txt', 'ＡＢ\\-x')
    env.expect('FT.SEARCH', 'idx', 'ab\\-x', 'NOCONTENT').equal([1, 'fullwidth'])

@skip(cluster=True)
def testEscapedSeparatorsAtEnd(env):
    """Return an accumulated term even when only ignored punctuation follows it."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'txt', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for key, text in [('pending', 'hello\\-\\'), ('trailing', 'world\\ '),
                      ('isolated', '\\- sentinel'),
                      ('punctuation', ',.!')]:
        conn.execute_command('HSET', key, 'txt', text)
    env.expect('FT.SEARCH', 'idx', 'hello\\-', 'NOCONTENT').equal([1, 'pending'])
    env.expect('FT.SEARCH', 'idx', 'world\\ ', 'NOCONTENT').equal([1, 'trailing'])
    env.expect('FT.SEARCH', 'idx', 'sentinel', 'NOCONTENT').equal([1, 'isolated'])
    env.expect('FT.SEARCH', 'idx', 'hello|world', 'NOCONTENT').equal([0])

@skip(cluster=True)
def testEscapedTermCapacity(env):
    """Bound a joined term and continue scanning the document after saturation."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'txt', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'long', 'txt', ('a' * 20 + '\\ ') * 20 + ' trailing')
    term = ('a' * 20 + ' ') * 12 + 'aaaa'
    env.expect('FT.SEARCH', 'idx', term.replace(' ', '\\ '), 'NOCONTENT').equal([1, 'long'])
    env.expect('FT.SEARCH', 'idx', 'trailing', 'NOCONTENT').equal([1, 'long'])
    env.expect('FT.SEARCH', 'idx', (term + 'a').replace(' ', '\\ '),
               'NOCONTENT').equal([0])

@skip(cluster=True)
def testChineseFieldPositions(env):
    """Keep phrases and highlight offsets after empty fields and pooled tokenizer reuse."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'first', 'TEXT', 'second', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    for key, first in [('empty', ''), ('punctuation', ',.!'), ('words', 'before text')]:
        conn.execute_command('HSET', key, 'first', first, 'second', 'alpha beta')
    result = env.cmd('FT.SEARCH', 'idx', '@second:"alpha beta"', 'NOCONTENT')
    env.assertEqual([result[0]] + sorted(result[1:]), [3, 'empty', 'punctuation', 'words'])
    env.expect('FT.SEARCH', 'idx', '@second:beta', 'INKEYS', 1, 'empty',
               'RETURN', 1, 'second', 'HIGHLIGHT', 'FIELDS', 1, 'second').equal(
                   [1, 'empty', ['second', 'alpha <b>beta</b>']])

@skip(cluster=True)
def testChineseEmbeddedNul(env):
    """Stop segmentation at NUL without rejecting or rewriting a binary-safe hash value."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'txt', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    text = 'hello\\-world\0hidden'
    conn.execute_command('HSET', 'binary', 'txt', text)
    env.expect('FT.SEARCH', 'idx', 'hello\\-world').equal([1, 'binary', ['txt', text]])
    env.expect('FT.SEARCH', 'idx', 'hidden', 'NOCONTENT').equal([0])

@skip(cluster=True)
def testChineseMalformedLeadKeepsFollowingTerm(env):
    """Index valid words after a malformed UTF-8 lead byte."""
    env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
               'SCHEMA', 'txt', 'TEXT').ok()
    conn = getConnectionByEnv(env)
    conn.execute_command('HSET', 'malformed', 'txt', b'\xffhello')
    env.expect('FT.SEARCH', 'idx', 'hello', 'NOCONTENT').equal([1, 'malformed'])

@skip(cluster=True)
def testCustomChineseDictionary():
    """Use FRISOINI's dictionary while overriding English secondary segmentation."""
    with tempfile.TemporaryDirectory() as directory:
        files = {
            'friso.ini': f'friso.lex_dir = {directory}/\nfriso.mode = 1\nfriso.en_sseg = 1\n',
            'friso.lex.ini': '__LEX_CJK_WORDS__:[\ncustom.lex;\n]\n',
            'custom.lex': '火/null/100\n星/null/100\n猫/null/100\n火星猫/null/100\n',
        }
        for filename, content in files.items():
            with open(os.path.join(directory, filename), 'w') as output:
                output.write(content)
        env = Env(moduleArgs=f'FRISOINI {directory}/friso.ini')
        try:
            env.expect('FT.CREATE', 'idx', 'ON', 'HASH', 'LANGUAGE', 'chinese',
                       'SCHEMA', 'txt', 'TEXT').ok()
            conn = getConnectionByEnv(env)
            conn.execute_command('HSET', 'custom', 'txt', '火星猫 abc123')
            env.expect('FT.SEARCH', 'idx', '火星猫', 'NOCONTENT').equal([1, 'custom'])
            env.expect('FT.SEARCH', 'idx', '火星', 'NOCONTENT').equal([0])
            env.expect('FT.SEARCH', 'idx', 'abc123', 'NOCONTENT').equal([1, 'custom'])
            env.expect('FT.SEARCH', 'idx', 'abc|123', 'NOCONTENT').equal([0])
        finally:
            env.stop()

def testSynonym(env):
    # TODO: remove once Sanitizer/Coordinator problem is fixed (issue #3523)
    if SANITIZER:
        env.skipOnCluster()

    txt = r"""
测试 同义词 功能
"""
    # This test sets LANGUAGE_FIELD to a field that is not part of the document
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', 'chinese', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    con = env.getClusterConnectionIfNeeded()
    env.cmd('ft.synupdate', 'idx', 'group1', '同义词', '近义词')
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'language', 'chinese', 'fields', 'txt', txt)
    r = env.cmd('ft.search', 'idx', '近义词', 'language', 'chinese')
    env.assertEqual(1, r[0])
    env.assertContains('doc1', r)
    env.flush()

    # Test with LANGUAGE_FIELD = __language
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'LANGUAGE_FIELD', '__language', 'schema', 'txt', 'text')
    waitForIndex(env, 'idx')
    env.cmd('ft.synupdate', 'idx', 'group1', '同义词', '近义词')
    con.execute_command('ft.add', 'idx', 'doc1', 1.0, 'language', 'chinese', 'fields', 'txt', txt)
    r = env.cmd('ft.search', 'idx', '近义词', 'language', 'chinese')
    env.assertEqual(1, r[0])
    env.assertContains('doc1', r)
