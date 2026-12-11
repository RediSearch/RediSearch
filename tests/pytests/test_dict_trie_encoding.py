# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from common import *

'''
Behavioral tests for how the spellcheck dictionary (FT.DICTADD / FT.DICTDEL /
FT.DICTDUMP) handles the full spectrum of byte inputs.

Pipeline under test (src/dictionary.c -> src/trie/trie.c -> src/trie/rune_util.c):
  DICTADD:  bytes --strToRunesN/nu_utf8_read--> uint16 runes --> rune trie
  DICTDEL:  bytes --same decode as DICTADD--> runes --> trie removal
  DICTDUMP: runes --runesToStr/nu_utf8_write--> UTF-8 bytes

Current (lenient) semantics demonstrated here:
  * The UTF-8 decoder (libnu nu_utf8_read) performs NO validation. Invalid
    sequences are decoded blindly from the lead byte's bit pattern; nothing
    is ever rejected.
  * Runes are uint16: codepoints above U+FFFF (astral plane) are silently
    truncated to their low 16 bits, so distinct emoji can collide.
  * Decoding stops at the first NUL codepoint: embedded NULs truncate terms.
  * DICTDUMP re-encodes stored runes as UTF-8, so for any non-canonical input
    the dumped bytes differ from the added bytes. The conversion is
    deterministic, so DICTDEL with the same original bytes still deletes.
  * DICTDUMP can even emit invalid UTF-8 (lone surrogates survive the
    round-trip), so clients must treat replies as binary.
  * Dictionary NAMES take a different path from dictionary terms: they never
    reach the trie, and are keyed as C strings.

Scope: byte-level encoding only. Every assertion here reads raw reply bytes
(NEVER_DECODE), which is what lets it state anything about encoding at all.
Command semantics that hold regardless of encoding -- arity, add/delete counts,
missing keys, FLUSHALL -- belong in test_spell_check.py and are not repeated
here.

Deliberately NOT skipped on cluster: every command here carries binary
arguments, so running the same assertions against a coordinator also pins
that fan-out preserves argument lengths rather than truncating at the first
NUL.
'''


def dump_raw(env, dict_name):
    '''DICTDUMP without response decoding: replies may be arbitrary bytes.'''
    return sorted(env.cmd('ft.dictdump', dict_name, **{NEVER_DECODE: []}))


# ============================ VALID UTF-8 ============================
# Input that decodes cleanly: every codepoint <= U+FFFF round-trips.

def testValidBmpRoundtrip(env):
    # 1-byte, 2-byte (é) and 3-byte (日) sequences: all codepoints <= U+FFFF
    # round-trip, so the dumped bytes equal the added bytes.
    terms = ['hello', 'café', 'über', '日本語', 'привет']
    env.expect('ft.dictadd', 'dict', *terms).equal(5)
    env.assertEqual(dump_raw(env, 'dict'), sorted(t.encode() for t in terms))
    env.expect('ft.dictdel', 'dict', *terms).equal(5)

def testValidCaseSensitive(env):
    # The dictionary trie does not case-fold: FOO and foo are distinct.
    env.expect('ft.dictadd', 'dict', 'FOO', 'foo').equal(2)
    env.assertEqual(dump_raw(env, 'dict'), [b'FOO', b'foo'])


# ==================== ASTRAL PLANE (valid UTF-8) ====================
# Valid input, mangled anyway: runes are uint16, codepoints > U+FFFF are
# truncated to their low 16 bits (strToRunesN's `(rune)cp` cast).

def testAstralCodepointTruncated(env):
    # U+1F600 (grinning face) is stored as U+F600: DICTDUMP returns a
    # different (BMP, private-use) character than what was added.
    env.expect('ft.dictadd', 'dict', '\U0001F600').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), ['\uf600'.encode()])

def testAstralCodepointCollision(env):
    # U+1F600 and U+2F600 share low 16 bits -> same trie entry.
    env.expect('ft.dictadd', 'dict', '\U0001F600').equal(1)
    env.expect('ft.dictadd', 'dict', '\U0002F600').equal(0)
    # Deleting via either spelling removes the single shared entry.
    env.expect('ft.dictdel', 'dict', '\U0002F600').equal(1)
    env.expect('ft.dictdump', 'dict').equal([])


# =================== CURRENT LENIENT BEHAVIOR =======================
# Everything below feeds bytes that are NOT valid UTF-8 (or contain NULs):
# every such call is accepted, and the stored entry is whatever the decoder
# made of the input.

def testEmbeddedNulTruncates(env):
    # Decoding stops at the first NUL codepoint: 'foo\0bar' is stored as 'foo'.
    env.expect('ft.dictadd', 'dict', b'foo\x00bar').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), [b'foo'])
    # Everything after the NUL is ignored, so 'foo\0baz' is a duplicate...
    env.expect('ft.dictadd', 'dict', b'foo\x00baz').equal(0)
    # ...and any 'foo\0<suffix>' deletes the shared 'foo' entry.
    env.expect('ft.dictdel', 'dict', b'foo\x00qux').equal(1)
    env.expect('ft.dictdump', 'dict').equal([])

def testNulConsumedAsContinuationByte(env):
    # strToRunes breaks on a decoded codepoint of 0, not on a raw zero byte. A
    # NUL that follows a multibyte lead is swallowed as that sequence's
    # continuation byte instead of terminating the term: 0xC3 0x00 decodes to
    # (0xC3 & 0x03) << 6 | 0 = U+00C0 'À', and the bytes after it survive. This
    # is also the case that makes the cluster run meaningful: a coordinator
    # that truncated arguments at the first NUL would store a bare 'À', without
    # the trailing 'XYZ'.
    env.expect('ft.dictadd', 'dict', b'\xc3\x00XYZ').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), ['ÀXYZ'.encode()])
    env.expect('ft.dictdel', 'dict', b'\xc3\x00XYZ').equal(1)

def testLoneNulNotAdded(env):
    # A term that decodes to zero runes is silently dropped (reply 0, no error).
    # Two NULs clear MINPREFIX by byte length but still decode to nothing.
    env.expect('ft.dictadd', 'dict', b'\x00\x00').equal(0)
    env.expect('ft.dictdump', 'dict').equal([])

def testOverlongNulTruncates(env):
    # 0xC0 0x80 is an (invalid) overlong encoding of NUL. The decoder does not
    # reject it; it decodes to codepoint 0 and truncates, like a real NUL.
    env.expect('ft.dictadd', 'dict', b'ab\xc0\x80cd').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), [b'ab'])

def testInvalid2ByteSequenceDecodedBlindly(env):
    # 0xC3 0x28 is invalid ('(' is not a continuation byte). The decoder
    # combines the payload bits anyway: (0xC3 & 0x03) << 6 | (0x28 & 0x3F)
    # = U+00E8 'è'. Both bytes are consumed as one bogus codepoint.
    env.expect('ft.dictadd', 'dict', b'\xc3\x28').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), ['è'.encode()])
    # The conversion is deterministic, so the original bytes still delete it.
    env.expect('ft.dictdel', 'dict', b'\xc3\x28').equal(1)

def testLoneContinuationByteSwallowsNextByte(env):
    # 0x80 is a bare continuation byte. The decoder misreads it as a 2-byte
    # lead and consumes the following 'a' with it: (0x80 & 0x03) << 6 |
    # (0x61 & 0x3F) = U+0021 '!'. Input '\x80abc' is stored as '!bc'.
    env.expect('ft.dictadd', 'dict', b'\x80abc').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), [b'!bc'])

def testUndefinedLeadByteSwallowsThreeBytes(env):
    # 0xFF is not a legal lead byte; the decoder treats anything >= 0xF0 as a
    # 4-byte sequence, consuming 0xFF plus 'abc' as one codepoint. That yields
    # U+1E18A3, itself > U+FFFF and so truncated to U+18A3, leaving 'd' as the
    # only byte that survives intact.
    env.expect('ft.dictadd', 'dict', b'\xffabcd').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), ['\u18a3d'.encode()])

def testTruncatedSequenceAtEndOfTerm(env):
    # A 2-byte lead as the last byte makes the decoder read one byte past the
    # term (hitting the sds NUL terminator): 0xC3 0x00 decodes to U+00C0 'À'.
    env.expect('ft.dictadd', 'dict', b'ab\xc3').equal(1)
    env.assertEqual(dump_raw(env, 'dict'), ['abÀ'.encode()])

def testSurrogateMakesDumpReplyInvalidUtf8(env):
    # 0xED 0xA0 0x80 encodes lone surrogate U+D800 (invalid UTF-8). It is
    # stored as rune 0xD800 and DICTDUMP re-encodes it verbatim: the reply
    # itself is invalid UTF-8. Clients decoding replies as UTF-8 will fail.
    env.expect('ft.dictadd', 'dict', b'\xed\xa0\x80').equal(1)
    dumped = dump_raw(env, 'dict')
    env.assertEqual(dumped, [b'\xed\xa0\x80'])
    try:
        dumped[0].decode('utf-8')
        env.assertTrue(False, message='expected invalid UTF-8 in DICTDUMP reply')
    except UnicodeDecodeError:
        pass


# ========================= LENGTH LIMITS ============================
# Independent of encoding, but part of the same silent-drop surface:
# over-long and empty terms are neither added nor reported as errors.

def testTermLengthLimits(env):
    # Trie_InsertStringBuffer drops terms > 512 bytes (TRIE_INITIAL_STRING_LEN
    # * sizeof(rune)) and Trie_InsertRune drops terms >= 256 runes.
    env.expect('ft.dictadd', 'dict', 'a' * 255).equal(1)
    env.expect('ft.dictadd', 'dict', 'b' * 256).equal(0)   # 256 runes: dropped
    env.expect('ft.dictadd', 'dict', 'c' * 600).equal(0)   # 600 bytes: dropped
    env.assertEqual(dump_raw(env, 'dict'), [b'a' * 255])

def testMultibyteTermLengthGateIsBytes(env):
    # The byte gate is applied to the raw input, before decoding, so it binds
    # long before the rune limit for multibyte input. Both terms below stay
    # well under the 256-rune limit, so only the 512-byte gate can reject
    # them: 171 three-byte characters are 513 bytes / 171 runes and are
    # dropped, while 512 bytes spread over 172 runes are accepted.
    over = '日' * 171                  # 513 bytes
    under = '日' * 170 + 'ab'          # 512 bytes
    env.expect('ft.dictadd', 'dict', over).equal(0)
    env.expect('ft.dictadd', 'dict', under).equal(1)
    env.assertEqual(dump_raw(env, 'dict'), [under.encode()])

def testEmptyTermNotAdded(env):
    # Zero-length input is the lower end of the same silent-drop surface: the
    # MINPREFIX rejects it before the trie sees it, so DICTADD replies with an error.
    env.expect('ft.dictadd', 'dict', '').error().contains('shorter than the minimum length')
    env.expect('ft.dictdump', 'dict').equal([])


# ========================= DICTIONARY NAMES =========================
# Terms are binary-safe-ish (mangled but length-preserving); the name that
# selects the dictionary is not binary-safe at all.

def testDictNameTruncatedAtNul(env):
    # Names are read with RedisModule_StringPtrLen(argv[1], NULL) and stored
    # as C-string keys of the global dictionary map, so everything from the
    # first NUL byte on is invisible: two distinct names collide.
    env.expect('ft.dictadd', b'a\x00b', 'hello').equal(1)
    env.assertEqual(dump_raw(env, 'a'), [b'hello'])
    # Adding under the name's visible prefix hits the same dictionary.
    env.expect('ft.dictadd', 'a', 'hello').equal(0)
    env.expect('ft.dictdel', b'a\x00c', 'hello').equal(1)


# ==================== RDB PERSISTENCE ROUND-TRIP ====================
# Aux save (SpellCheckDictAuxSave -> TrieType_GenericSave) re-encodes the
# stored runes to UTF-8 via runesToStr; aux load decodes them back with the
# same blind decoder. Encoding and decoding are exact inverses for every
# uint16 rune value -- including surrogates -- so whatever the trie holds
# after DICTADD survives an RDB cycle byte-identically. All mangling happens
# at DICTADD time; persistence adds no further loss.

def testRdbRoundtripValidTerms(env):
    terms = ['hello', 'café', '日本語', 'FOO', 'foo']
    env.expect('ft.dictadd', 'dict', *terms).equal(5)
    before = dump_raw(env, 'dict')
    env.dumpAndReload()
    env.assertEqual(dump_raw(env, 'dict'), before)
    env.expect('ft.dictdel', 'dict', *terms).equal(5)

def testRdbRoundtripMangledTerms(env):
    # Stored-state round-trip for every lenient-decode shape above: truncated
    # astral rune (U+F600), blindly-decoded invalid sequences, and an entry
    # truncated by an embedded NUL.
    env.expect('ft.dictadd', 'dict', '\U0001F600').equal(1)  # -> U+F600
    env.expect('ft.dictadd', 'dict', b'\xc3\x28').equal(1)   # -> 'è'
    env.expect('ft.dictadd', 'dict', b'\x80abc').equal(1)    # -> '!bc'
    env.expect('ft.dictadd', 'dict', b'foo\x00bar').equal(1) # -> 'foo'
    before = dump_raw(env, 'dict')
    env.assertEqual(len(before), 4)
    env.dumpAndReload()
    env.assertEqual(dump_raw(env, 'dict'), before)
    # Entries are still addressable post-reload via the original raw bytes.
    env.expect('ft.dictdel', 'dict', b'\xc3\x28').equal(1)
    env.expect('ft.dictdel', 'dict', b'foo\x00baz').equal(1)

def testRdbRoundtripSurrogateRune(env):
    # The nastiest case: rune 0xD800 serializes to RDB as the same invalid
    # UTF-8 bytes (ED A0 80) that DICTDUMP emits, and the blind loader
    # restores it verbatim. Persistence of invalid UTF-8 is thus durable
    # across restarts, not just an in-memory artifact.
    env.expect('ft.dictadd', 'dict', b'\xed\xa0\x80').equal(1)
    env.dumpAndReload()
    env.assertEqual(dump_raw(env, 'dict'), [b'\xed\xa0\x80'])
    env.expect('ft.dictdel', 'dict', b'\xed\xa0\x80').equal(1)


# ================== SPELLCHECK USES THE SAME TRIE ====================

def testSpellCheckSuggestionFromMultibyteDict(env):
    # Suggestions surface through the same runesToStr re-encoding, so valid
    # BMP dictionary terms come back byte-identical via FT.SPELLCHECK too.
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT')
    env.cmd('ft.dictadd', 'dict', 'café')
    res = env.cmd('ft.spellcheck', 'idx', 'cafe', 'TERMS', 'INCLUDE', 'dict')
    env.assertEqual(res, [['TERM', 'cafe', [['0', 'café']]]])

def testSpellCheckIncludeSurfacesMangledEntry(env):
    # DICTADD b'\x80abc' stores '!bc' (lone continuation byte swallows 'a').
    # A fuzzy INCLUDE match against query term 'abc' (one substitution away)
    # surfaces the mangled entry as a suggestion: the user-visible correction
    # never matches the bytes that were added to the dictionary.
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT')
    env.cmd('ft.dictadd', 'dict', b'\x80abc')
    res = env.cmd('ft.spellcheck', 'idx', 'abc', 'TERMS', 'INCLUDE', 'dict')
    env.assertEqual(res, [['TERM', 'abc', [['0', '!bc']]]])

def testSpellCheckIncludeSurrogateMakesReplyInvalidUtf8(env):
    # A dictionary entry holding a lone surrogate (rune 0xD800 after 'a', one edit
    # away from the query term 'ax') is re-encoded verbatim into the FT.SPELLCHECK
    # reply: like DICTDUMP, the reply itself becomes invalid UTF-8.
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT')
    env.cmd('ft.dictadd', 'dict', b'a\xed\xa0\x80')
    res = env.cmd('ft.spellcheck', 'idx', 'ax', 'TERMS', 'INCLUDE', 'dict',
                  **{NEVER_DECODE: []})
    env.assertEqual(res, [[b'TERM', b'ax', [[b'0', b'a\xed\xa0\x80']]]])

def testSpellCheckExcludeMatchesNulTruncatedEntry(env):
    # DICTADD b'foo\x00bar' stores 'foo'. The EXCLUDE lookup is an exact
    # (distance-0) match on the stored runes, so query term 'foo' -- which the
    # user never added -- is treated as correct and omitted from the reply.
    env.cmd('ft.create', 'idx', 'ON', 'HASH', 'SCHEMA', 't', 'TEXT')
    env.cmd('ft.dictadd', 'dict', b'foo\x00bar')
    env.expect('ft.spellcheck', 'idx', 'foo', 'TERMS', 'EXCLUDE', 'dict').equal([])
    # Sanity: without the exclude dict the term does get spellcheck treatment.
    res = env.cmd('ft.spellcheck', 'idx', 'foo')
    env.assertEqual(res, [['TERM', 'foo', []]])
