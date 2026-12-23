/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/


#include "gtest/gtest.h"
#include "query_request.h"
#include "trie/trie_node.h"
#include "trie/trie_node_internal.h"  // whitebox: subtreeMaxScore invariant checks
#include "trie/trie.h"
#include "redismock/redismock.h"
#include "rmalloc.h"
#include "trie_rdb_ffi.h"

#include <string>
#include <memory>
#include <functional>
#include <stdexcept>
#include <cstdint>
#include <algorithm>
#include <random>
#include <set>
#include <vector>
#include <algorithm>
#include <utility>
#include <climits>

#include <sys/mman.h>
#include <unistd.h>

class TrieTest : public ::testing::Test {};

static bool trieInsert(Trie *t, const char *s, size_t n) {
  return Trie_InsertStringBuffer(t, s, n, 1, 1, NULL, 0);
}
static bool trieInsert(Trie *t, const char *s) {
  return trieInsert(t, s, strlen(s));
}
static bool trieInsert(Trie *t, const std::string &s) {
  return trieInsert(t, s.c_str(), s.size());
}

static void *triePayload(Trie *t, const char *s, size_t len, bool exact) {
  if (len > TRIE_INITIAL_STRING_LEN * sizeof(rune)) {
    return nullptr;
  }
  runeBuf buf;
  rune *runes = runeBufFill(s, len, &buf, &len);
  TrieNode *node = Trie_GetNode(t, runes, len, exact, NULL);
  runeBufFree(&buf);
  return TrieNode_GetPayloadData(node);
}

static int collectTermFunc(const rune *u16, size_t nrune, void *ctx, void *payload,
                           size_t numDocsInTerm) {
  size_t n;
  char *s = runesToStr(u16, nrune, &n);
  ((std::vector<std::string> *)ctx)->emplace_back(s, n);
  rm_free(s);
  return REDISEARCH_OK;
}

// Collects every term under `prefix`. Unlike Trie_IterateAll's explicit stack,
// this descends by recursion, one frame per node.
static std::vector<std::string> trieIterPrefix(Trie *t, const char *prefix) {
  runeBuf buf;
  size_t len = strlen(prefix);
  rune *runes = runeBufFill(prefix, len, &buf, &len);

  std::vector<std::string> terms;
  TimeoutConfig timeoutConfig = {};
  timeoutConfig.timeoutPolicy = TimeoutPolicy_Return;
  QueryRequestLimits timeout = {};
  QueryRequestLimits_Init(&timeout, &timeoutConfig);
  Trie_IterateContains(t, runes, len, true, false, collectTermFunc, &terms, &timeout);
  runeBufFree(&buf);
  return terms;
}

// Collects every term the trie emits, preserving emission order so that callers
// can assert on the sort mode the trie is operating in.
static std::vector<std::string> trieIterAllTerms(Trie *t) {
  std::vector<std::string> terms;
  rune *rstr = NULL;
  t_len slen = 0;
  float score = 0;

  TrieIterator *it = Trie_IterateAll(t);
  while (TrieIterator_Next(it, &rstr, &slen, NULL, &score, NULL, NULL)) {
    size_t n;
    char *s = runesToStr(rstr, slen, &n);
    terms.emplace_back(s, n);
    rm_free(s);
  }
  TrieIterator_Free(it);
  return terms;
}

static constexpr rune kPackedChildKeyPrefix = 0x41;
static constexpr int kPackedChildKeyChildCount = 128;

static uintptr_t trieNodeChildKeyAddress(const TrieNode *n) {
  return reinterpret_cast<uintptr_t>(n) + sizeof(TrieNode) + (n->len + 1) * sizeof(rune);
}

static void buildPackedChildKeyScanTrie(Trie **tOut, TrieNode **prefixNodeOut) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  *tOut = t;
  *prefixNodeOut = nullptr;

  ASSERT_EQ(TRIE_OK_NEW,
            Trie_InsertRune(t, &kPackedChildKeyPrefix, 1, 1.0, 0, NULL, 0));

  for (int i = 0; i < kPackedChildKeyChildCount; ++i) {
    rune key[] = {kPackedChildKeyPrefix, static_cast<rune>(0x20 + i)};
    ASSERT_EQ(TRIE_OK_NEW, Trie_InsertRune(t, key, 2, static_cast<double>(i), 0, NULL, 0));
  }

  // Regression: child-key storage is packed inside TrieNode and may start at an
  // odd address. Scanning a wide score-sorted node must not let the compiler use
  // aligned loads from that packed key array.
  TrieNode *prefixNode = Trie_GetNode(t, &kPackedChildKeyPrefix, 1, true, NULL);
  ASSERT_NE(nullptr, prefixNode);
  ASSERT_EQ(kPackedChildKeyChildCount, TrieNode_NumChildren(prefixNode));
  ASSERT_NE(0u, trieNodeChildKeyAddress(prefixNode) % alignof(rune));
  ASSERT_EQ(0u, reinterpret_cast<uintptr_t>(TrieNode_Children(prefixNode)) % alignof(TrieNode *));
  *prefixNodeOut = prefixNode;
}

// A node already holding UINT16_MAX children, one per rune from 1 up, built directly: growing it
// one insert at a time scans every child per insert, which is far too slow for a unit test.
static TrieNode *newFullTrieNode(TrieSortMode mode) {
  const rune noStr = 0;
  TrieNode *n = __newTrieNode(&noStr, 0, 0, nullptr, 0, UINT16_MAX, 0, 0, mode, 0);
  for (uint32_t i = 0; i < UINT16_MAX; ++i) {
    rune key = static_cast<rune>(i + 1);
    // The child-key cache is packed and may be unaligned.
    memcpy(reinterpret_cast<void *>(trieNodeChildKeyAddress(n) + i * sizeof(rune)), &key,
           sizeof(rune));
    TrieNode_Children(n)[i] = __newTrieNode(&key, 0, 1, nullptr, 0, 0, 1, 1, mode, 0);
  }
  n->subtreeMaxScore = 1;
  return n;
}

// A node holds at most UINT16_MAX children, one fewer than there are rune values, so a node
// branching on every rune but one cannot take the last. Adding it must fail and leave the node
// as it was.
TEST_F(TrieTest, testAddChildToFullNodeFails) {
  for (TrieSortMode mode : {Trie_Sort_Lex, Trie_Sort_Score}) {
    TrieNode *root = newFullTrieNode(mode);
    TrieNode *const before = root;

    rune extra = 0;
    int rc = TRIE_OK_NEW;
    try {
      rc = TrieNode_Add(&root, &extra, 1, nullptr, 1, ADD_REPLACE, nullptr, 0);
    } catch (const std::runtime_error &e) {
      // Debug builds catch the overflow in an assertion, which redismock throws.
      FAIL() << "a full trie node accepted another child (mode " << mode << "): " << e.what();
    }
    // Not named, so the test also builds on code that predates the dedicated code: callers
    // distinguish it from payload overflow, so that is the property to pin.
    EXPECT_LT(rc, 0) << "a full trie node accepted another child (mode " << mode << ")";
    EXPECT_NE(TRIE_ERR_PAYLOAD_OVERFLOW, rc) << "a full trie node reported payload overflow";
    EXPECT_EQ(before, root);
    EXPECT_EQ(UINT16_MAX, TrieNode_NumChildren(root));
    EXPECT_EQ(nullptr, TrieNode_Get(root, &extra, 1, true, nullptr));
    for (rune r : {rune(1), rune(0x8000), rune(UINT16_MAX)}) {
      EXPECT_NE(nullptr, TrieNode_Get(root, &r, 1, true, nullptr)) << "rune " << r;
    }
    // A full node only refuses new children: existing entries still update.
    rune existing = 0x8000;
    EXPECT_EQ(TRIE_OK_UPDATED, TrieNode_Add(&root, &existing, 1, nullptr, 2, ADD_REPLACE, nullptr, 0));
    TrieNode_Free(root, nullptr);
  }
}

TEST_F(TrieTest, testGetScansPackedChildKeys) {
  Trie *t = nullptr;
  TrieNode *prefixNode = nullptr;
  buildPackedChildKeyScanTrie(&t, &prefixNode);
  ASSERT_NE(nullptr, prefixNode);

  rune key[] = {kPackedChildKeyPrefix, 0x20};
  TrieNode *node = Trie_GetNode(t, key, 2, true, NULL);
  ASSERT_NE(nullptr, node);

  TrieType_Free(t);
}

TEST_F(TrieTest, testDeleteScansPackedChildKeys) {
  Trie *t = nullptr;
  TrieNode *prefixNode = nullptr;
  buildPackedChildKeyScanTrie(&t, &prefixNode);
  ASSERT_NE(nullptr, prefixNode);

  rune key[] = {kPackedChildKeyPrefix, 0x20};
  ASSERT_EQ(1, Trie_DeleteRunes(t, key, 2));
  ASSERT_EQ(kPackedChildKeyChildCount, Trie_Size(t));

  TrieType_Free(t);
}

/**
 * This test ensures that the stack isn't overflown from all the frames.
 * The maximum trie depth cannot be greater than the maximum length of the
 * string.
 */
TEST_F(TrieTest, testDeepEntry) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  const size_t maxbuf = TRIE_INITIAL_STRING_LEN - 1;
  char manyOnes[maxbuf + 1];
  for (size_t ii = 0; ii < maxbuf; ++ii) {
    manyOnes[ii] = '1';
  }

  manyOnes[maxbuf] = 0;
  size_t manyLen = strlen(manyOnes);

  for (size_t ii = 0; ii < manyLen; ++ii) {
    size_t curlen = ii + 1;
    int rc = trieInsert(t, manyOnes, curlen);
    ASSERT_TRUE(rc);
    // printf("Inserting with len=%u: %d\n", curlen, rc);
  }

  ASSERT_EQ(maxbuf, trieIterPrefix(t, "1").size());
  TrieType_Free(t);
}

/**
 * This test ensures payload isn't corrupted when the trie changes.
 */
TEST_F(TrieTest, testPayload) {
  char buf1[] = "world";

  Trie *t = NewTrie(NULL, Trie_Sort_Score);

  RSPayload payload = { .data = buf1, .len = 2 };
  Trie_InsertStringBuffer(t, buf1, 2, 1, 1, &payload, 0);
  payload.len = 4;
  Trie_InsertStringBuffer(t, buf1, 4, 1, 1, &payload, 0);
  payload.len = 5;
  Trie_InsertStringBuffer(t, buf1, 5, 1, 1, &payload, 0);
  payload.len = 3;
  Trie_InsertStringBuffer(t, buf1, 3, 1, 1, &payload, 0);

  char buf2[] = "work";
  payload = { .data = buf2, .len = 4 };
  Trie_InsertStringBuffer(t, buf2, 4, 1, 1, &payload, 0);


  // check for prefix of existing term
  // with exact returns null, w/o return load of next term
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 1, 0), "wo", 2), 0);
  ASSERT_TRUE((char*)triePayload(t, buf1, 1, 1) == NULL);

  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 2, 1), "wo", 2), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 3, 1), "wor", 3), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 4, 1), "worl", 4), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 5, 1), "world", 5), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf2, 4, 1), "work", 4), 0);

  ASSERT_EQ(Trie_Delete(t, buf1, 3), 1);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 2, 1), "wo", 2), 0);
  ASSERT_TRUE((char*)triePayload(t, buf1, 3, 1) == NULL);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 4, 1), "worl", 4), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 5, 1), "world", 5), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf2, 4, 1), "work", 4), 0);

  ASSERT_EQ(Trie_Delete(t, buf1, 4), 1);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 2, 1), "wo", 2), 0);
  ASSERT_TRUE((char*)triePayload(t, buf1, 3, 1) == NULL);
  ASSERT_TRUE((char*)triePayload(t, buf1, 4, 1) == NULL);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 5, 1), "world", 5), 0);
  ASSERT_EQ(strncmp((char*)triePayload(t, buf2, 4, 1), "work", 4), 0);

  // testing with exact = 0
  // "wor" is deleted but still roots "work" and "world", so a prefix lookup finds it.
  std::vector<std::string> underWor = trieIterPrefix(t, "wor");
  std::sort(underWor.begin(), underWor.end());
  ASSERT_EQ(underWor, (std::vector<std::string>{"work", "world"}));
  // "worl" does not exist but is partial offset of =>`wor`+`ld`.
  // payload of `ld` is returned.
  ASSERT_EQ(strncmp((char*)triePayload(t, buf1, 4, 0), "world", 5), 0);

  TrieType_Free(t);
}

/**
 * This test check free callback.
 */
void trieFreeCb(void *val) {
  char **str = (char **)val;
  rm_free(*str);
}

TEST_F(TrieTest, testFreeCallback) {
  Trie *t = NewTrie(trieFreeCb, Trie_Sort_Score);

  char buf[] = "world";
  char *str = rm_strdup("hello");

  RSPayload payload = { .data = (char *)&str, .len = sizeof(str) };
  Trie_InsertStringBuffer(t, buf, 5, 1, 1, &payload, 0);

  TrieType_Free(t);
}

void checkNext(TrieIterator *iter, const char *str) {
  char buf[16];
  rune *rstr = (rune *)&buf;
  t_len rlen;
  float score;
  RSPayload payload;

  TrieIterator_Next(iter, &rstr, &rlen, &payload, &score, NULL, NULL);
  size_t len;
  char *res_str = runesToStr(rstr, rlen, &len);
  ASSERT_STREQ(res_str, str);
  rm_free(res_str);
}

TEST_F(TrieTest, testLexOrder) {
  Trie *t = NewTrie(trieFreeCb, Trie_Sort_Lex);

  trieInsert(t, "hello");
  trieInsert(t, "world");
  trieInsert(t, "helen");
  trieInsert(t, "foo");
  trieInsert(t, "bar");
  trieInsert(t, "help");

  TrieIterator *iter = Trie_IterateAll(t);
  checkNext(iter, "bar");
  checkNext(iter, "foo");
  checkNext(iter, "helen");
  checkNext(iter, "hello");
  checkNext(iter, "help");
  checkNext(iter, "world");
  TrieIterator_Free(iter);

  Trie_Delete(t, "bar", 3);
  Trie_Delete(t, "hello", 5);
  Trie_Delete(t, "world", 5);

  iter = Trie_IterateAll(t);
  checkNext(iter, "foo");
  checkNext(iter, "helen");
  checkNext(iter, "help");
  TrieIterator_Free(iter);

  TrieType_Free(t);
}

// Deleting a term whose node has 2+ children leaves that node in place, flagged as
// deleted. A prefix lookup that ends on or inside it must still reach the live terms
// below, while an exact lookup must not report the deleted term.
static void checkPrefixUnderDeletedNode(TrieSortMode mode, std::vector<std::string> children) {
  Trie *t = NewTrie(NULL, mode);
  trieInsert(t, "johndoe");
  for (const std::string &c : children) {
    trieInsert(t, c);
  }
  ASSERT_EQ(1, Trie_Delete(t, "johndoe", 7));

  std::sort(children.begin(), children.end());
  for (const char *prefix : {"johndoe", "johnd", "j"}) {
    std::vector<std::string> found = trieIterPrefix(t, prefix);
    std::sort(found.begin(), found.end());
    EXPECT_EQ(found, children) << "prefix " << prefix;
  }

  runeBuf buf;
  size_t len = 7;
  rune *runes = runeBufFill("johndoe", len, &buf, &len);
  EXPECT_EQ(nullptr, Trie_GetNode(t, runes, len, true, NULL));
  // A prefix lookup returns either the kept deleted node or, after a merge, the child that
  // absorbed it; neither may read as the term "johndoe" itself.
  int offset = 0;
  TrieNode *prefixNode = Trie_GetNode(t, runes, len, false, &offset);
  ASSERT_NE(nullptr, prefixNode);
  EXPECT_FALSE(TrieNode_IsTerminal(prefixNode) && offset + prefixNode->len == len);
  runeBufFree(&buf);

  TrieType_Free(t);
}

TEST_F(TrieTest, testPrefixUnderDeletedNode) {
  for (TrieSortMode mode : {Trie_Sort_Lex, Trie_Sort_Score}) {
    checkPrefixUnderDeletedNode(mode, {"johndoefree"});
    checkPrefixUnderDeletedNode(mode, {"johndoefree", "johndoevip"});
    checkPrefixUnderDeletedNode(mode, {"johndoea1", "johndoeb1", "johndoec1"});
  }
}

bool trieInsertByScore(Trie *t, const char *s, float score) {
  return Trie_InsertStringBuffer(t, s, strlen(s), score, 1, NULL, 0);
}

bool trieContains(Trie *t, const char *s) {
  runeBuf buf;
  size_t len = strlen(s);
  rune *runes = runeBufFill(s, len, &buf, &len);
  if (!runes) {
    return false;
  }
  TrieNode *node = Trie_GetNode(t, runes, len, 0, NULL);
  runeBufFree(&buf);
  return node != NULL;
}

// Trie_InsertRuneNoSize does not cap a key's length, so the walk must reach a key longer than
// TRIE_INITIAL_STRING_LEN runes, both from the start and resuming before it.
TEST_F(TrieTest, testVisitAfterReachesUncappedKeys) {
  Trie *t = NewTrie(NULL, Trie_Sort_Lex);
  std::vector<rune> longKey(3 * TRIE_INITIAL_STRING_LEN, 'a');
  longKey.back() = 'b';
  ASSERT_EQ(TRIE_OK_NEW, Trie_InsertRuneNoSize(t, longKey.data(), longKey.size(), 1, 0, NULL, 0));
  rune shortKey[] = {'a'};
  ASSERT_EQ(TRIE_OK_NEW, Trie_InsertRuneNoSize(t, shortKey, 1, 1, 0, NULL, 0));

  auto collect = [](const rune *key, size_t len, void *ctx) {
    static_cast<std::vector<std::vector<rune>> *>(ctx)->emplace_back(key, key + len);
    return 0;
  };
  std::vector<std::vector<rune>> visited;
  Trie_VisitAfter(t, NULL, 0, collect, &visited);
  ASSERT_EQ(2, visited.size());
  ASSERT_EQ(std::vector<rune>(shortKey, shortKey + 1), visited[0]);
  ASSERT_EQ(longKey, visited[1]);

  visited.clear();
  Trie_VisitAfter(t, shortKey, 1, collect, &visited);
  ASSERT_EQ(1, visited.size());
  ASSERT_EQ(longKey, visited[0]);
  TrieType_Free(t);
}

TEST_F(TrieTest, testScoreOrder) {
  Trie *t = NewTrie(trieFreeCb, Trie_Sort_Score);

  trieInsertByScore(t, "hello", 4);
  trieInsertByScore(t, "world", 2);
  trieInsertByScore(t, "foo", 6);
  trieInsertByScore(t, "bar", 1);
  trieInsertByScore(t, "help", 3);
  trieInsertByScore(t, "helen", 5);

  TrieIterator *iter = Trie_IterateAll(t);
  checkNext(iter, "foo");
  checkNext(iter, "helen");
  checkNext(iter, "hello");
  checkNext(iter, "help");
  checkNext(iter, "world");
  checkNext(iter, "bar");
  TrieIterator_Free(iter);

  Trie_Delete(t, "hello", 5);
  Trie_Delete(t, "world", 5);
  Trie_Delete(t, "bar", 3);

  iter = Trie_IterateAll(t);
  checkNext(iter, "foo");
  checkNext(iter, "helen");
  checkNext(iter, "help");
  TrieIterator_Free(iter);

  TrieType_Free(t);
}

// Fetch a node by its UTF-8 key through the public wrapper, so the test reads
// subtreeMaxScore without reaching into the opaque Trie struct for its root.
static TrieNode *getNode(Trie *t, const char *s) {
  runeBuf buf;
  size_t len = strlen(s);
  rune *runes = runeBufFill(s, len, &buf, &len);
  TrieNode *n = Trie_GetNode(t, runes, len, true, NULL);
  runeBufFree(&buf);
  return n;
}

// Regression test for the subtreeMaxScore staleness bug. subtreeMaxScore is the
// branch-and-bound upper bound Trie_CollectFuzzy (FT.SUGGET) prunes on, so it
// must always cover a node's own score and every descendant's. The buggy code
// folded only the score *delta* into the bound on two insert paths, leaving it
// under-estimated and causing valid suggestions to be silently pruned.
TEST_F(TrieTest, testSubtreeMaxScoreCoversIncrAndSplit) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);

  // ADD_INCR path: "beer"/"beet" share the internal node "bee". INCR "beer" by 3
  // (5 -> 8); the buggy code folded only the delta (3), leaving the bounds at 5.
  Trie_InsertStringBuffer(t, "beer", 4, 5.0, 0, NULL, 1);
  Trie_InsertStringBuffer(t, "beet", 4, 5.0, 0, NULL, 1);
  Trie_InsertStringBuffer(t, "beer", 4, 3.0, 1, NULL, 1);

  // Split-exact path: "zoom" is one compressed node; inserting its proper prefix
  // "zoo" splits it and makes "zoo" terminal with score 9. The buggy code never
  // folded that score into the split node's bound, leaving it at "zoom"'s 5.
  Trie_InsertStringBuffer(t, "zoom", 4, 5.0, 0, NULL, 1);
  Trie_InsertStringBuffer(t, "zoo", 3, 9.0, 0, NULL, 1);

  EXPECT_FLOAT_EQ(getNode(t, "beer")->score, 8.0f);      // INCR applied the delta
  EXPECT_GE(getNode(t, "beer")->subtreeMaxScore, 8.0f);  // bound covers the total
  EXPECT_GE(getNode(t, "bee")->subtreeMaxScore, 8.0f);   // ancestor covers descendant
  EXPECT_GE(getNode(t, "zoo")->subtreeMaxScore, 9.0f);   // split node folded its score

  TrieType_Free(t);
}

// Add a UTF-8 key directly to a raw root node, bypassing the Trie wrapper so
// the test owns the root pointer and can walk the structure afterwards.
static void addRaw(TrieNode **root, const char *s, float score, TrieAddOp op) {
  runeBuf buf;
  size_t len = strlen(s);
  rune *runes = runeBufFill(s, len, &buf, &len);
  TrieNode_Add(root, runes, len, NULL, score, op, NULL, 1);
  runeBufFree(&buf);
}

// Recursively assert that every node keeps its children ordered by descending
// subtreeMaxScore — the order the score-mode iterator relies on to visit
// high-scoring branches first.
static void assertChildrenScoreOrdered(const TrieNode *n) {
  TrieNode **children = TrieNode_Children(n);
  for (t_len i = 0; i < TrieNode_NumChildren(n); i++) {
    if (i + 1 < TrieNode_NumChildren(n)) {
      EXPECT_GE(children[i]->subtreeMaxScore, children[i + 1]->subtreeMaxScore)
          << "children out of descending subtreeMaxScore order";
    }
    assertChildrenScoreOrdered(children[i]);
  }
}

// The insert path restores child order with a single-element rotation instead of
// a full sort. Storm a small trie with rank-crossing INCRs, then verify both the
// order invariant and (via exact lookups) that the rotation kept the parallel
// child-key array consistent with the children.
TEST_F(TrieTest, testScoreOrderMaintainedAfterIncrStorm) {
  rune emptyRoot[1] = {0};
  TrieNode *root = __newTrieNode(emptyRoot, 0, 0, NULL, 0, 0, 0.0f, 0, Trie_Sort_Score, 0);

  const char *keys[] = {"alpha", "alps", "beer", "beet", "bee", "gamma", "gap", "delta"};
  const size_t numKeys = sizeof(keys) / sizeof(keys[0]);
  float expected[numKeys];

  for (size_t i = 0; i < numKeys; i++) {
    addRaw(&root, keys[i], 1.0f, ADD_REPLACE);
    expected[i] = 1.0f;
  }

  // Uneven, shifting deltas so sibling ranks keep crossing at every level and
  // the rotation has to move children by more than one slot.
  for (int round = 0; round < 20; round++) {
    for (size_t i = 0; i < numKeys; i++) {
      float delta = (float)((i + round) % 4 + 1);
      addRaw(&root, keys[i], delta, ADD_INCR);
      expected[i] += delta;
    }
    assertChildrenScoreOrdered(root);
  }

  for (size_t i = 0; i < numKeys; i++) {
    runeBuf buf;
    size_t len = strlen(keys[i]);
    rune *runes = runeBufFill(keys[i], len, &buf, &len);
    TrieNode *node = TrieNode_Get(root, runes, len, true, NULL);
    runeBufFree(&buf);
    ASSERT_NE(node, nullptr) << keys[i];
    EXPECT_FLOAT_EQ(node->score, expected[i]) << keys[i];
  }

  TrieNode_Free(root, NULL);
}

// Assert the first rune of each child of root, in child-array order.
static void assertChildOrder(TrieNode *root, const char *firstRunes) {
  size_t expected = strlen(firstRunes);
  ASSERT_EQ(TrieNode_NumChildren(root), expected);
  TrieNode **children = TrieNode_Children(root);
  for (size_t i = 0; i < expected; i++) {
    EXPECT_EQ(children[i]->str[0], (rune)firstRunes[i]) << "child " << i;
  }
}

// Whitebox tests for __trieNode_rotateChildIntoPlace: raise one child's bound,
// rotate, check order, tie stability, and key-cache consistency.
TEST_F(TrieTest, testRotateChildIntoPlace) {
  rune emptyRoot[1] = {0};
  TrieNode *root = __newTrieNode(emptyRoot, 0, 0, NULL, 0, 0, 0.0f, 0, Trie_Sort_Score, 0);

  // descending scores append in order: children are [delta, charlie, bravo, alpha]
  addRaw(&root, "delta", 9.0f, ADD_REPLACE);
  addRaw(&root, "charlie", 7.0f, ADD_REPLACE);
  addRaw(&root, "bravo", 5.0f, ADD_REPLACE);
  addRaw(&root, "alpha", 3.0f, ADD_REPLACE);
  assertChildOrder(root, "dcba");
  TrieNode **children = TrieNode_Children(root);

  // no-move: bravo's bound rises but stays below its left neighbor
  children[2]->subtreeMaxScore = 6.0f;
  __trieNode_rotateChildIntoPlace(root, 2);
  assertChildOrder(root, "dcba");

  // tie stability: bound rises to exactly charlie's; no move
  children[2]->subtreeMaxScore = 7.0f;
  __trieNode_rotateChildIntoPlace(root, 2);
  assertChildOrder(root, "dcba");

  // multi-slot move: alpha's bound rises past bravo and charlie but not delta
  children[3]->subtreeMaxScore = 8.0f;
  __trieNode_rotateChildIntoPlace(root, 3);
  assertChildOrder(root, "dacb");

  // move to front: bravo's bound rises past everything
  children[3]->subtreeMaxScore = 10.0f;
  __trieNode_rotateChildIntoPlace(root, 3);
  assertChildOrder(root, "bdac");

  // key cache stayed in sync: every key still reachable by exact lookup
  const char *keys[] = {"alpha", "bravo", "charlie", "delta"};
  const float scores[] = {3.0f, 5.0f, 7.0f, 9.0f};
  for (size_t i = 0; i < 4; i++) {
    runeBuf buf;
    size_t len = strlen(keys[i]);
    rune *runes = runeBufFill(keys[i], len, &buf, &len);
    TrieNode *node = TrieNode_Get(root, runes, len, true, NULL);
    runeBufFree(&buf);
    ASSERT_NE(node, nullptr) << keys[i];
    EXPECT_FLOAT_EQ(node->score, scores[i]) << keys[i];
  }

  TrieNode_Free(root, NULL);
}

static TrieNode *getRaw(TrieNode *root, const char *s) {
  runeBuf buf;
  size_t len = strlen(s);
  rune *runes = runeBufFill(s, len, &buf, &len);
  TrieNode *n = TrieNode_Get(root, runes, len, true, NULL);
  runeBufFree(&buf);
  return n;
}

// Splitting "bcbab" at "bc" leaves "bc" with the old suffix as its only child;
// the new suffix must be placed by score, not by rune.
TEST_F(TrieTest, testSplitPlacesNewChildByScore) {
  struct Case {
    const char *newKey;
    float newScore;
    const char *order;
  };
  // Higher score goes first; a tie or lower score keeps the existing child first.
  // Each new key's rune is on the opposite side of the existing one from where
  // its score puts it, so rune placement would get every case wrong.
  const Case cases[] = {{"bcca", 3.0f, "cb"}, {"bcaa", 2.0f, "ba"}, {"bcaa", 1.0f, "ba"}};
  for (const Case &c : cases) {
    SCOPED_TRACE(testing::Message() << c.newKey << ":" << c.newScore);
    rune emptyRoot[1] = {0};
    TrieNode *root = __newTrieNode(emptyRoot, 0, 0, NULL, 0, 0, 0.0f, 0, Trie_Sort_Score, 0);
    addRaw(&root, "bcbab", 2.0f, ADD_REPLACE);
    addRaw(&root, c.newKey, c.newScore, ADD_REPLACE);

    TrieNode *split = getRaw(root, "bc");
    ASSERT_NE(split, nullptr);
    assertChildOrder(split, c.order);
    assertChildrenScoreOrdered(root);
    EXPECT_FLOAT_EQ(split->subtreeMaxScore, std::max(2.0f, c.newScore));

    // exact lookups go through the split node's child-key cache
    TrieNode *old = getRaw(root, "bcbab");
    TrieNode *added = getRaw(root, c.newKey);
    ASSERT_NE(old, nullptr);
    ASSERT_NE(added, nullptr);
    EXPECT_FLOAT_EQ(old->score, 2.0f);
    EXPECT_FLOAT_EQ(added->score, c.newScore);

    TrieNode_Free(root, NULL);
  }
}

static int deleteRaw(TrieNode *root, const std::string &s) {
  runeBuf buf;
  size_t len = s.size();
  rune *runes = runeBufFill(s.c_str(), len, &buf, &len);
  int rc = TrieNode_Delete(root, runes, len, NULL);
  runeBufFree(&buf);
  return rc;
}

static bool containsRaw(TrieNode *root, const std::string &s) {
  runeBuf buf;
  size_t len = s.size();
  rune *runes = runeBufFill(s.c_str(), len, &buf, &len);
  TrieNode *node = TrieNode_Get(root, runes, len, true, NULL);
  runeBufFree(&buf);
  // an exact lookup also lands on internal split nodes
  return node != NULL && TrieNode_IsTerminal(node);
}

// The compaction a delete must leave behind it in either sort mode: below the
// root no childless tombstones and no non-terminal node with a single child.
static void assertCompactNode(const TrieNode *n, bool isRoot) {
  if (!isRoot) {
    ASSERT_FALSE(n->numChildren == 0 && (n->flags & TRIENODE_DELETED)) << "childless tombstone";
    ASSERT_FALSE(n->numChildren == 1 && !TrieNode_IsTerminal(n)) << "unmerged single child";
  }
}

// Lex mode adds ascending first-rune order among children.
static void assertLexTrie(const TrieNode *n, bool isRoot) {
  ASSERT_NO_FATAL_FAILURE(assertCompactNode(n, isRoot));
  for (t_len i = 0; i < n->numChildren; i++) {
    const TrieNode *child = TrieNode_ChildAt(n, i);
    if (i > 0) {
      ASSERT_LT(TrieNode_ChildAt(n, i - 1)->str[0], child->str[0]);
    }
    assertLexTrie(child, false);
  }
}

// Score mode adds a bound covering the node's own score and every child's
// bound, which is what FT.SUGGET prunes on, and descending-bound child order.
// Not equality: ADD_REPLACE lowering a score leaves an over-estimate by design.
static void assertScoreTrie(const TrieNode *n, bool isRoot) {
  ASSERT_NO_FATAL_FAILURE(assertCompactNode(n, isRoot));
  ASSERT_GE(n->subtreeMaxScore, n->score);
  for (t_len i = 0; i < n->numChildren; i++) {
    const TrieNode *child = TrieNode_ChildAt(n, i);
    ASSERT_GE(n->subtreeMaxScore, child->subtreeMaxScore);
    if (i > 0) {
      ASSERT_GE(TrieNode_ChildAt(n, i - 1)->subtreeMaxScore, child->subtreeMaxScore);
    }
    assertScoreTrie(child, false);
  }
}

// Random inserts and deletes over a tiny alphabet, so keys share prefixes and
// every delete splits, frees or merges nodes along its path. Scores come from a
// small set so equal bounds are common. The trie's shape is checked after every
// operation, then exact lookups of the whole key space check it against a model.
static void runRandomInsertDelete(TrieSortMode mode, void (*assertShape)(const TrieNode *, bool)) {
  rune emptyRoot[1] = {0};
  TrieNode *root = __newTrieNode(emptyRoot, 0, 0, NULL, 0, 0, 0.0f, 0, mode, 0);

  std::vector<std::string> keySpace;
  for (size_t len = 1, n = 3; len <= 5; len++, n *= 3) {
    for (size_t code = 0; code < n; code++) {
      std::string key;
      for (size_t c = code, i = 0; i < len; i++, c /= 3) {
        key.push_back('a' + c % 3);
      }
      keySpace.push_back(key);
    }
  }

  std::mt19937 rng(42);  // NOSONAR: fixed-seed test input, not a security context
  std::set<std::string> model;
  for (int op = 0; op < 20000; op++) {
    const std::string &key = keySpace[rng() % keySpace.size()];
    if (rng() % 2) {
      float score = 1.0f + rng() % 3;
      addRaw(&root, key.c_str(), score, rng() % 2 ? ADD_INCR : ADD_REPLACE);
      model.insert(key);
    } else {
      ASSERT_EQ(model.erase(key), deleteRaw(root, key)) << key;
    }
    ASSERT_NO_FATAL_FAILURE(assertShape(root, true)) << "after op " << op;
  }

  for (const std::string &key : keySpace) {
    EXPECT_EQ(model.count(key) == 1, containsRaw(root, key)) << key;
  }

  TrieNode_Free(root, NULL);
}

TEST_F(TrieTest, testLexDeleteKeepsTrieCompact) {
  runRandomInsertDelete(Trie_Sort_Lex, assertLexTrie);
}

TEST_F(TrieTest, testScoreDeleteKeepsTrieCompact) {
  runRandomInsertDelete(Trie_Sort_Score, assertScoreTrie);
}

/* leave for future benchmarks if needed
TEST_F(TrieTest, testbenchmark) {
  Trie *t = NewTrie(trieFreeCb, Trie_Sort_Lex);
  char buf[128];
  int count = 1024 * 1024 * 8;
  for (size_t i = 0; i < count; ++i) {
    int random = rand() % (count / 5);
    snprintf(buf, sizeof(buf), "%x", random);
    Trie_InsertStringBuffer(t, buf, strlen(buf), 1, 0,10 NULL);
  }

  TrieType_Free(t);
}*/

// Helper function to compare two tries for equality. Walks both in iteration
// order, so the tries must share a sort mode.
static bool compareTrieContents(Trie *original, Trie *loaded, bool compareNumDocs = false) {
  if (Trie_Size(original) != Trie_Size(loaded)) {
    return false;
  }

  // Compare all entries using iterators
  TrieIterator *origIter = Trie_IterateAll(original);
  TrieIterator *loadedIter = Trie_IterateAll(loaded);

  std::unique_ptr<TrieIterator, std::function<void(TrieIterator *)>> origIterPtr(origIter, [](TrieIterator *iter) {
    TrieIterator_Free(iter);
  });
  std::unique_ptr<TrieIterator, std::function<void(TrieIterator *)>> loadedIterPtr(loadedIter, [](TrieIterator *iter) {
    TrieIterator_Free(iter);
  });

  rune *origRstr, *loadedRstr;
  t_len origLen, loadedLen;
  float origScore, loadedScore;
  RSPayload origPayload, loadedPayload;
  size_t origNumDocs, loadedNumDocs;

  while (true) {
    int origHasNext = TrieIterator_Next(origIter, &origRstr, &origLen, &origPayload, &origScore, &origNumDocs, NULL);
    int loadedHasNext = TrieIterator_Next(loadedIter, &loadedRstr, &loadedLen, &loadedPayload, &loadedScore, &loadedNumDocs, NULL);

    if (origHasNext != loadedHasNext) {
      return false;
    }

    if (!origHasNext) {
      break; // Both iterators finished
    }

    // Compare strings
    if (origLen != loadedLen) {
      return false;
    }

    size_t origStrLen, loadedStrLen;
    char *origStr = runesToStr(origRstr, origLen, &origStrLen);
    char *loadedStr = runesToStr(loadedRstr, loadedLen, &loadedStrLen);

    std::unique_ptr<char, std::function<void(char *)>> origStrPtr(origStr, [](char *str) { rm_free(str); });
    std::unique_ptr<char, std::function<void(char *)>> loadedStrPtr(loadedStr, [](char *str) { rm_free(str); });

    if (origStrLen != loadedStrLen || strncmp(origStr, loadedStr, origStrLen) != 0) {
      return false;
    }

    // Compare scores
    if (origScore != loadedScore) {
      return false;
    }

    if (compareNumDocs && origNumDocs != loadedNumDocs) {
      return false;
    }

    // Compare payloads
    if (origPayload.len != loadedPayload.len) {
      return false;
    }

    if (origPayload.len > 0 && loadedPayload.len > 0) {
      if (memcmp(origPayload.data, loadedPayload.data, origPayload.len) != 0) {
        return false;
      }
    } else if ((origPayload.data == NULL) != (loadedPayload.data == NULL)) {
      return false;
    }
  }

  return true;
}

TEST_F(TrieTest, testBasicRdbSaveLoad) {
  // Create a trie with some test data
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  // Insert complex test data with prefixes and extensions to stress the trie
  trieInsertByScore(originalTrie, "app", 5.0);         // Base word
  trieInsertByScore(originalTrie, "apple", 3.0);       // Extension of "app"
  trieInsertByScore(originalTrie, "application", 7.0); // Extension of "app"
  trieInsertByScore(originalTrie, "apply", 1.0);       // Extension of "app"
  trieInsertByScore(originalTrie, "applied", 4.0);     // Extension of "apply"
  trieInsertByScore(originalTrie, "book", 6.0);        // Base word
  trieInsertByScore(originalTrie, "books", 8.0);       // Extension of "book"
  trieInsertByScore(originalTrie, "booking", 2.0);     // Extension of "book"

  ASSERT_EQ(8, Trie_Size(originalTrie));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB
  TrieType_RdbSave(io, originalTrie);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB
  Trie *loadedTrie = (Trie *)TrieType_RdbLoad(io, TRIE_ENCVER_CURRENT);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare the original and loaded tries
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Verify all entries are present in the loaded trie
  EXPECT_TRUE(trieContains(loadedTrie, "app"));
  EXPECT_TRUE(trieContains(loadedTrie, "apple"));
  EXPECT_TRUE(trieContains(loadedTrie, "application"));
  EXPECT_TRUE(trieContains(loadedTrie, "apply"));
  EXPECT_TRUE(trieContains(loadedTrie, "applied"));
  EXPECT_TRUE(trieContains(loadedTrie, "book"));
  EXPECT_TRUE(trieContains(loadedTrie, "books"));
  EXPECT_TRUE(trieContains(loadedTrie, "booking"));
}

TEST_F(TrieTest, testRdbSaveLoadWithPayloads) {
  // Create a trie with payloads
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  // Insert complex test data with payloads - includes prefixes and extensions
  char payload1[] = "payload_run";
  char payload2[] = "payload_running";
  char payload3[] = "payload_runner";

  RSPayload p1 = {.data = payload1, .len = strlen(payload1)};
  RSPayload p2 = {.data = payload2, .len = strlen(payload2)};
  RSPayload p3 = {.data = payload3, .len = strlen(payload3)};

  bool r1 = Trie_InsertStringBuffer(originalTrie, "run", 3, 5.0, 0, &p1, 0);        // Base word with payload
  bool r2 = Trie_InsertStringBuffer(originalTrie, "running", 7, 3.0, 0, &p2, 0);    // Extension with payload
  bool r3 = Trie_InsertStringBuffer(originalTrie, "runner", 6, 4.0, 0, &p3, 0);     // Extension with payload

  EXPECT_EQ(3, Trie_Size(originalTrie));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB
  TrieType_RdbSave(io, originalTrie);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB (with payloads)
  Trie *loadedTrie = (Trie *)TrieType_GenericLoad(io, true, true, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare the original and loaded tries
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Verify all entries are present in the loaded trie
  EXPECT_TRUE(trieContains(loadedTrie, "run"));
  EXPECT_TRUE(trieContains(loadedTrie, "running"));
  EXPECT_TRUE(trieContains(loadedTrie, "runner"));

  // Verify specific payloads are preserved
  void *loadedPayload1 = triePayload(loadedTrie, "run", 3, true);
  void *loadedPayload2 = triePayload(loadedTrie, "running", 7, true);
  void *loadedPayload3 = triePayload(loadedTrie, "runner", 6, true);

  ASSERT_TRUE(loadedPayload1 != nullptr);
  ASSERT_TRUE(loadedPayload2 != nullptr);
  ASSERT_TRUE(loadedPayload3 != nullptr);

  EXPECT_EQ(0, strncmp(payload1, (char *)loadedPayload1, strlen(payload1)));
  EXPECT_EQ(0, strncmp(payload2, (char *)loadedPayload2, strlen(payload2)));
  EXPECT_EQ(0, strncmp(payload3, (char *)loadedPayload3, strlen(payload3)));
}

TEST_F(TrieTest, testRdbSaveLoadPayloadsNotSerialized) {
  // Create a trie with payloads but save without serializing them
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  // Insert complex test data with payloads - includes prefixes and extensions
  char payload1[] = "payload_car";
  char payload2[] = "payload_care";
  char payload3[] = "payload_careful";

  RSPayload p1 = {.data = payload1, .len = strlen(payload1)};
  RSPayload p2 = {.data = payload2, .len = strlen(payload2)};
  RSPayload p3 = {.data = payload3, .len = strlen(payload3)};

  Trie_InsertStringBuffer(originalTrie, "car", 3, 8.0, 0, &p1, 0);        // Base word with payload
  Trie_InsertStringBuffer(originalTrie, "care", 4, 6.0, 0, &p2, 0);       // Extension with payload
  Trie_InsertStringBuffer(originalTrie, "careful", 7, 4.0, 0, &p3, 0);    // Extension with payload

  EXPECT_EQ(3, Trie_Size(originalTrie));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB WITHOUT payloads (savePayloads = false) and numDocs (saveNumDocs = false)
  TrieType_GenericSave(io, originalTrie, false, false);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB WITHOUT payloads (loadPayloads = false) and numDocs (loadNumDocs = false)
  Trie *loadedTrie = (Trie *)TrieType_GenericLoad(io, false, false, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare the original and loaded tries - sizes should match
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Verify all entries are present in the loaded trie
  EXPECT_TRUE(trieContains(loadedTrie, "car"));
  EXPECT_TRUE(trieContains(loadedTrie, "care"));
  EXPECT_TRUE(trieContains(loadedTrie, "careful"));

  // Verify that payloads are NOT preserved (should be null)
  void *loadedPayload1 = triePayload(loadedTrie, "car", 3, true);
  void *loadedPayload2 = triePayload(loadedTrie, "care", 4, true);
  void *loadedPayload3 = triePayload(loadedTrie, "careful", 7, true);

  EXPECT_TRUE(loadedPayload1 == nullptr);  // Payload should not be preserved
  EXPECT_TRUE(loadedPayload2 == nullptr);  // Payload should not be preserved
  EXPECT_TRUE(loadedPayload3 == nullptr);  // Payload should not be preserved
}

TEST_F(TrieTest, testRdbSaveLoadWithoutPayloads) {
  // Create a trie and insert entries WITHOUT payloads
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  char payload1[] = "payload_1";
  char payload2[] = "payload_2";

  RSPayload p1 = {.data = payload1, .len = strlen(payload1)};
  RSPayload p2 = {.data = payload2, .len = strlen(payload2)};

  // Insert complex test data WITHOUT payloads - includes prefixes and extensions
  Trie_InsertStringBuffer(originalTrie, "hello", 5, 8.0, 0, NULL, 0);     // Base word without payload
  Trie_InsertStringBuffer(originalTrie, "hell", 4, 6.0, 0, &p1, 0);      // Prefix with payload
  Trie_InsertStringBuffer(originalTrie, "help", 4, 7.0, 0, NULL, 0);      // Related word without payload
  Trie_InsertStringBuffer(originalTrie, "helper", 6, 5.0, 0, &p2, 0);    // Extension with payload

  EXPECT_EQ(4, Trie_Size(originalTrie));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB
  TrieType_GenericSave(io, originalTrie, false, false);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB WITHOUT payloads (loadPayloads = false) and numDocs (loadNumDocs = false) to match the save operation
  Trie *loadedTrie = (Trie *)TrieType_GenericLoad(io, false, false, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare sizes - entries should be preserved
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Verify all entries are present in the loaded trie
  EXPECT_TRUE(trieContains(loadedTrie, "hello"));
  EXPECT_TRUE(trieContains(loadedTrie, "hell"));
  EXPECT_TRUE(trieContains(loadedTrie, "help"));
  EXPECT_TRUE(trieContains(loadedTrie, "helper"));

  // Verify that payloads remain NULL (since none were inserted)
  void *loadedPayload1 = triePayload(loadedTrie, "hello", 5, true);
  void *loadedPayload2 = triePayload(loadedTrie, "hell", 4, true);
  void *loadedPayload3 = triePayload(loadedTrie, "help", 4, true);
  void *loadedPayload4 = triePayload(loadedTrie, "helper", 6, true);

  EXPECT_TRUE(loadedPayload1 == nullptr);  // No payload was inserted
  EXPECT_TRUE(loadedPayload2 == nullptr);  // No payload was inserted
  EXPECT_TRUE(loadedPayload3 == nullptr);  // No payload was inserted
  EXPECT_TRUE(loadedPayload4 == nullptr);  // No payload was inserted
}

TEST_F(TrieTest, testRdbSaveLoadEmptyTrie) {
  // Create an empty trie
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  ASSERT_EQ(0, Trie_Size(originalTrie));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the empty trie to RDB
  TrieType_RdbSave(io, originalTrie);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB
  Trie *loadedTrie = (Trie *)TrieType_RdbLoad(io, TRIE_ENCVER_CURRENT);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare the original and loaded tries
  EXPECT_EQ(0, Trie_Size(loadedTrie));
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));
}

TEST_F(TrieTest, testRdbSaveLoadLexSortedTrie) {
  // Create a trie with lexical sorting - this is the only difference from testBasicRdbSaveLoad
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Lex);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  // Insert complex test data with prefixes, extensions, and overlapping words
  // This stresses the trie implementation with hierarchical relationships
  trieInsertByScore(originalTrie, "test", 5.0);        // Base word
  trieInsertByScore(originalTrie, "testing", 4.0);     // Extension of "test"
  trieInsertByScore(originalTrie, "tester", 3.0);      // Another extension of "test"
  trieInsertByScore(originalTrie, "tests", 6.0);       // Plural of "test"
  trieInsertByScore(originalTrie, "te", 2.0);          // Prefix of "test"
  trieInsertByScore(originalTrie, "hello", 8.0);       // Base word
  trieInsertByScore(originalTrie, "hell", 7.0);        // Prefix of "hello"
  trieInsertByScore(originalTrie, "help", 9.0);        // Shares prefix "hel" with "hello"
  trieInsertByScore(originalTrie, "helper", 1.0);      // Extension of "help"
  trieInsertByScore(originalTrie, "helping", 10.0);    // Another extension of "help"
  trieInsertByScore(originalTrie, "car", 11.0);        // Base word
  trieInsertByScore(originalTrie, "care", 12.0);       // Extension of "car"
  trieInsertByScore(originalTrie, "careful", 13.0);    // Extension of "care"
  trieInsertByScore(originalTrie, "carefully", 14.0);  // Extension of "careful"

  ASSERT_EQ(14, Trie_Size(originalTrie));

  // Verify all entries exist in the original trie
  EXPECT_TRUE(trieContains(originalTrie, "test"));
  EXPECT_TRUE(trieContains(originalTrie, "testing"));
  EXPECT_TRUE(trieContains(originalTrie, "tester"));
  EXPECT_TRUE(trieContains(originalTrie, "tests"));
  EXPECT_TRUE(trieContains(originalTrie, "te"));
  EXPECT_TRUE(trieContains(originalTrie, "hello"));
  EXPECT_TRUE(trieContains(originalTrie, "hell"));
  EXPECT_TRUE(trieContains(originalTrie, "help"));
  EXPECT_TRUE(trieContains(originalTrie, "helper"));
  EXPECT_TRUE(trieContains(originalTrie, "helping"));
  EXPECT_TRUE(trieContains(originalTrie, "car"));
  EXPECT_TRUE(trieContains(originalTrie, "care"));
  EXPECT_TRUE(trieContains(originalTrie, "careful"));
  EXPECT_TRUE(trieContains(originalTrie, "carefully"));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB
  TrieType_RdbSave(io, originalTrie);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB
  Trie *loadedTrie = (Trie *)TrieType_RdbLoad(io, TRIE_ENCVER_CURRENT);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Compare the original and loaded tries
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Note: TrieType_RdbLoad (the registered TrieType callback) always reconstructs
  // with Trie_Sort_Score because the only producer of the registered type is FT.SUGADD.
  // All entries should still be present, even though the sorting mode changed.

  // Verify all entries are present in the loaded trie
  EXPECT_TRUE(trieContains(loadedTrie, "test"));
  EXPECT_TRUE(trieContains(loadedTrie, "testing"));
  EXPECT_TRUE(trieContains(loadedTrie, "tester"));
  EXPECT_TRUE(trieContains(loadedTrie, "tests"));
  EXPECT_TRUE(trieContains(loadedTrie, "te"));
  EXPECT_TRUE(trieContains(loadedTrie, "hello"));
  EXPECT_TRUE(trieContains(loadedTrie, "hell"));
  EXPECT_TRUE(trieContains(loadedTrie, "help"));
  EXPECT_TRUE(trieContains(loadedTrie, "helper"));
  EXPECT_TRUE(trieContains(loadedTrie, "helping"));
  EXPECT_TRUE(trieContains(loadedTrie, "car"));
  EXPECT_TRUE(trieContains(loadedTrie, "care"));
  EXPECT_TRUE(trieContains(loadedTrie, "careful"));
  EXPECT_TRUE(trieContains(loadedTrie, "carefully"));

  // Since the sorting mode changes during RDB load, we can't use compareTrieContents
  // which expects the same iteration order. Instead, we verify that all entries exist
  // and the size matches.
}

// Helper function to insert with numDocs
static bool trieInsertWithNumDocs(Trie *t, const char *s, float score, size_t numDocs) {
  return Trie_InsertStringBuffer(t, s, strlen(s), score, 0, NULL, numDocs);
}

// Helper function to get numDocs from a trie node
static size_t trieGetNumDocs(Trie *t, const char *s) {
  runeBuf buf;
  size_t runeLen = strlen(s);
  rune *runes = runeBufFill(s, runeLen, &buf, &runeLen);
  TrieNode *node = Trie_GetNode(t, runes, runeLen, true, NULL);
  runeBufFree(&buf);
  if (node == NULL) {
    return 0;
  }
  return TrieNode_NumDocs(node);
}

TEST_F(TrieTest, testDecrementNumDocsRepresentable) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> tp(t, [](Trie *p) { TrieType_Free(p); });

  trieInsertWithNumDocs(t, "hello", 1.0, 3);

  EXPECT_EQ(TRIE_DECR_UPDATED, Trie_DecrementNumDocs(t, "hello", strlen("hello"), 1));
  EXPECT_EQ(2, trieGetNumDocs(t, "hello"));

  EXPECT_EQ(TRIE_DECR_DELETED, Trie_DecrementNumDocs(t, "hello", strlen("hello"), 2));
  EXPECT_EQ(0, trieGetNumDocs(t, "hello"));
}

// A representable term never inserted must stay distinct (NOT_FOUND) from the
// unrepresentable case, so the disk-compaction caller can still assert on it.
TEST_F(TrieTest, testDecrementNumDocsMissingRepresentable) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> tp(t, [](Trie *p) { TrieType_Free(p); });

  trieInsertWithNumDocs(t, "hello", 1.0, 3);
  EXPECT_EQ(TRIE_DECR_NOT_FOUND, Trie_DecrementNumDocs(t, "absent", strlen("absent"), 1));
}

// A term at/over the trie's TRIE_INITIAL_STRING_LEN rune cap is never inserted,
// so decrementing it reports UNSUPPORTED, not NOT_FOUND.
TEST_F(TrieTest, testDecrementNumDocsUnrepresentableLongTerm) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> tp(t, [](Trie *p) { TrieType_Free(p); });

  // 255 runes: representable, inserts and decrements normally.
  std::string ascii255(TRIE_INITIAL_STRING_LEN - 1, 'a');
  ASSERT_TRUE(trieInsertWithNumDocs(t, ascii255.c_str(), 1.0, 1));
  EXPECT_EQ(TRIE_DECR_DELETED, Trie_DecrementNumDocs(t, ascii255.c_str(), ascii255.size(), 1));

  // 256 / 257 runes: trip the rune-length guard.
  std::string ascii256(TRIE_INITIAL_STRING_LEN, 'a');
  std::string ascii257(TRIE_INITIAL_STRING_LEN + 1, 'a');
  EXPECT_EQ(TRIE_DECR_UNSUPPORTED, Trie_DecrementNumDocs(t, ascii256.c_str(), ascii256.size(), 1));
  EXPECT_EQ(TRIE_DECR_UNSUPPORTED, Trie_DecrementNumDocs(t, ascii257.c_str(), ascii257.size(), 1));

  // 256 copies of U+754C (界), 3 bytes each: trips the earlier byte-length guard.
  std::string cjk256;
  for (int i = 0; i < TRIE_INITIAL_STRING_LEN; i++) cjk256 += "\xE7\x95\x8C";
  EXPECT_EQ(TRIE_DECR_UNSUPPORTED, Trie_DecrementNumDocs(t, cjk256.c_str(), cjk256.size(), 1));
}

// Regression: TrieType_GenericLoad must preserve sort mode across reload, or a
// Lex-sourced trie comes back score-sorted and emits terms in the wrong order.
TEST_F(TrieTest, testRdbSaveLoadPreservesLexSortMode) {
  Trie *original = NewTrie(NULL, Trie_Sort_Lex);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalPtr(
      original, [](Trie *t) { TrieType_Free(t); });

  // Single-char top-level entries so they become direct children of root.
  // Scores scrambled so score-descending order != lex-ascending order.
  struct E { const char *term; float score; };
  E entries[] = {
      {"a", 5},  {"b", 11}, {"c", 2},  {"d", 8},  {"e", 13},
      {"f", 1},  {"g", 7},  {"h", 4},  {"i", 10}, {"j", 6},
      {"k", 12}, {"l", 3},  {"m", 9},
  };
  for (auto &e : entries) {
    ASSERT_TRUE(Trie_InsertStringBuffer(original, e.term, 1, e.score, 1, NULL, 0));
  }
  ASSERT_EQ(13, Trie_Size(original));

  // Ground truth: a Lex trie emits lex-ascending, not score-descending.
  std::vector<std::string> expected = trieIterAllTerms(original);
  ASSERT_EQ((std::vector<std::string>{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l",
                                      "m"}),
            expected);

  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
      io, [](RedisModuleIO *p) { RMCK_FreeRdbIO(p); });
  ASSERT_TRUE(io != nullptr);

  // Round-trip via the generic loader (same path as disk-spec / legacy RDB load).
  TrieType_GenericSave(io, original, false, false);
  ASSERT_EQ(0, RMCK_IsIOError(io));
  io->read_pos = 0;
  Trie *loaded = (Trie *)TrieType_GenericLoad(io, false, false, Trie_Sort_Lex);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedPtr(
      loaded, [](Trie *t) { TrieType_Free(t); });
  ASSERT_TRUE(loaded != nullptr);
  ASSERT_EQ(Trie_Size(original), Trie_Size(loaded));

  // Same data, so the reloaded trie must emit in the same order.
  EXPECT_EQ(expected, trieIterAllTerms(loaded));
}

TEST_F(TrieTest, testRdbSaveLoadWithNumDocs) {
  // Create a trie with numDocs values
  Trie *originalTrie = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });

  // Insert words with common prefixes and various numDocs values
  trieInsertWithNumDocs(originalTrie, "help", 1.0, 10);     // numDocs = 10
  trieInsertWithNumDocs(originalTrie, "helping", 2.0, 20);  // numDocs = 20
  trieInsertWithNumDocs(originalTrie, "helper", 3.0, 30);   // numDocs = 30
  trieInsertWithNumDocs(originalTrie, "A", 4.0, 100);       // numDocs = 100
  trieInsertWithNumDocs(originalTrie, "AB", 5.0, 200);      // numDocs = 200
  trieInsertWithNumDocs(originalTrie, "ABC", 6.0, 300);     // numDocs = 300

  ASSERT_EQ(6, Trie_Size(originalTrie));

  // Verify original numDocs values
  EXPECT_EQ(10, trieGetNumDocs(originalTrie, "help"));
  EXPECT_EQ(20, trieGetNumDocs(originalTrie, "helping"));
  EXPECT_EQ(30, trieGetNumDocs(originalTrie, "helper"));
  EXPECT_EQ(100, trieGetNumDocs(originalTrie, "A"));
  EXPECT_EQ(200, trieGetNumDocs(originalTrie, "AB"));
  EXPECT_EQ(300, trieGetNumDocs(originalTrie, "ABC"));

  // Create RDB IO context
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(io != nullptr);

  // Save the trie to RDB
  TrieType_RdbSave(io, originalTrie);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Reset read position to load it back
  io->read_pos = 0;

  // Load the trie from RDB
  Trie *loadedTrie = (Trie *)TrieType_RdbLoad(io, TRIE_ENCVER_CURRENT);
  std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(loadedTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // Verify the loaded trie has the same size
  EXPECT_EQ(Trie_Size(originalTrie), Trie_Size(loadedTrie));

  // Verify all entries are present
  EXPECT_TRUE(trieContains(loadedTrie, "help"));
  EXPECT_TRUE(trieContains(loadedTrie, "helping"));
  EXPECT_TRUE(trieContains(loadedTrie, "helper"));
  EXPECT_TRUE(trieContains(loadedTrie, "A"));
  EXPECT_TRUE(trieContains(loadedTrie, "AB"));
  EXPECT_TRUE(trieContains(loadedTrie, "ABC"));

  // Verify numDocs values are preserved after RDB load
  EXPECT_EQ(10, trieGetNumDocs(loadedTrie, "help"));
  EXPECT_EQ(20, trieGetNumDocs(loadedTrie, "helping"));
  EXPECT_EQ(30, trieGetNumDocs(loadedTrie, "helper"));
  EXPECT_EQ(100, trieGetNumDocs(loadedTrie, "A"));
  EXPECT_EQ(200, trieGetNumDocs(loadedTrie, "AB"));
  EXPECT_EQ(300, trieGetNumDocs(loadedTrie, "ABC"));

  // Verify numDocs via iterator as well
  TrieIterator *it = Trie_IterateAll(loadedTrie);
  rune *rstr;
  t_len len;
  float score;
  size_t numDocs;
  RSPayload payload = {.data = NULL, .len = 0};
  int count = 0;

  while (TrieIterator_Next(it, &rstr, &len, &payload, &score, &numDocs, NULL)) {
    count++;
    size_t slen;
    char *s = runesToStr(rstr, len, &slen);
    std::string term(s, slen);
    free(s);

    if (term == "help") {
      EXPECT_EQ(10, numDocs);
    } else if (term == "helping") {
      EXPECT_EQ(20, numDocs);
    } else if (term == "helper") {
      EXPECT_EQ(30, numDocs);
    } else if (term == "A") {
      EXPECT_EQ(100, numDocs);
    } else if (term == "AB") {
      EXPECT_EQ(200, numDocs);
    } else if (term == "ABC") {
      EXPECT_EQ(300, numDocs);
    }
  }
  EXPECT_EQ(6, count);
  TrieIterator_Free(it);
}

// Regression: Trie_CollectFuzzy(trim=1) used to mutate ret->top before reading the
// tail entries it was about to free. Vector_Get then returned 0 without
// touching the out pointer, so TrieSearchResult_Free(h) ran on stack garbage
// and the allocator aborted. This test forces the trim drop branch (one entry
// whose score dominates the rest by > SCORE_TRIM_FACTOR) and asserts both
// non-abort and the surviving count.
TEST_F(TrieTest, testSearchTrimDropsTail) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);

  trieInsertByScore(t, "ha", 100.0f);
  trieInsertByScore(t, "hb", 1.0f);
  trieInsertByScore(t, "hc", 1.0f);
  trieInsertByScore(t, "hd", 1.0f);
  trieInsertByScore(t, "he", 1.0f);

  // num=10, maxDist=0, mode=TRIE_MATCH_PREFIX, trim=1, optimize=0
  Vector *res = Trie_CollectFuzzy(t, "h", 1, 10, 0, TRIE_MATCH_PREFIX, 1, 0);
  ASSERT_TRUE(res != NULL);

  // Only the dominant entry should survive the trim: 1.0 < 100.0 / 10.0.
  ASSERT_EQ(1, Vector_Size(res));

  TrieSearchResult *e;
  ASSERT_EQ(1, Vector_Get(res, 0, &e));
  ASSERT_EQ(2, e->len);
  ASSERT_EQ(0, memcmp(e->str, "ha", 2));
  TrieSearchResult_Free(e);
  Vector_Free(res);

  TrieType_Free(t);
}

// FT.SUGGET hands strToSingleCodepointFoldedRunes a Redis string's exact byte
// length, and FT.SUGADD/SUGDEL do the same with strToRunes. A multi-byte lead
// byte at the end must not make a decoder read past that length, so the result
// cannot depend on the bytes that follow it.
TEST_F(TrieTest, testRuneDecodeStaysWithinLength) {
  typedef std::vector<rune> (*Decoder)(const char *, size_t);
  const std::pair<const char *, Decoder> decoders[] = {
      {"strToSingleCodepointFoldedRunes",
       [](const char *s, size_t n) {
         size_t rlen = 0;
         rune *r = strToSingleCodepointFoldedRunes(s, n, &rlen);
         std::vector<rune> out(r, r + rlen);
         rm_free(r);
         return out;
       }},
      {"strToRunes",
       [](const char *s, size_t n) {
         std::vector<rune> out(n);
         out.resize(std::min(strToRunes(s, n, out.data(), n), n));
         return out;
       }},
      {"strToLowerRunes",
       [](const char *s, size_t n) {
         size_t rlen = 0;
         rune *r = strToLowerRunes(s, n, &rlen);
         std::vector<rune> out(r, r + rlen);
         rm_free(r);
         return out;
       }},
  };

  // The leads of a 2-, 3- and 4-byte sequence, each cut off after "ab".
  for (char lead : {'\xC3', '\xE4', '\xF0'}) {
    const std::string input = std::string("ab") + lead;
    // The same input followed by zeros, or by the rest of U+1F600.
    const std::string zeroed = input + std::string(3, '\0');
    const std::string continued = input + "\x9F\x98\x80";
    for (const auto &[name, decode] : decoders) {
      EXPECT_EQ(decode(zeroed.data(), input.size()), decode(continued.data(), input.size()))
          << name << " read past the supplied length (trailing lead byte 0x" << std::hex
          << (int)(unsigned char)lead << ")";
    }
  }
}

// Lowering ends at the first decoded NUL, whether a literal 0 byte or an
// overlong encoding of one.
TEST_F(TrieTest, testLowerRunesStopsAtNul) {
  const std::pair<std::string, std::vector<rune>> cases[] = {
      {std::string("\0AB", 3), {}},
      {std::string("a\0BCD", 5), {'a'}},
      {std::string("Ab\xC0\x80") + "CD", {'a', 'b'}},
  };
  for (const auto &[input, expected] : cases) {
    size_t rlen = 0;
    rune *r = strToLowerRunes(input.data(), input.size(), &rlen);
    ASSERT_TRUE(r != nullptr);
    EXPECT_EQ(expected, std::vector<rune>(r, r + rlen)) << "input size " << input.size();
    EXPECT_EQ(0, r[rlen]) << "input size " << input.size();
    rm_free(r);
  }
}

// A string longer than MAX_RUNE_STR_LEN runes is rejected without being walked
// to its end. The bytes past the limit sit in an inaccessible page, so reading
// them faults.
TEST_F(TrieTest, testLowerRunesStopsCountingPastLimit) {
  const long pageSize = sysconf(_SC_PAGESIZE);
  ASSERT_GT(pageSize, 0);
  const size_t page = pageSize;
  const size_t n = MAX_RUNE_STR_LEN + 1;
  const size_t region = ((n + page - 1) / page + 1) * page;
  char *base =
      (char *)mmap(nullptr, region, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  ASSERT_NE(MAP_FAILED, (void *)base);
  char *guard = base + region - page;
  ASSERT_EQ(0, mprotect(guard, page, PROT_NONE));
  char *str = guard - n;
  memset(str, 'a', n);

  size_t rlen = 1;
  EXPECT_EQ(nullptr, strToLowerRunes(str, n + page, &rlen));
  EXPECT_EQ(0, rlen);
  munmap(base, region);
}

namespace {
// Big enough for every allocation a search over a two-entry trie writes to.
constexpr size_t kServedAllocBytes = 64 * 1024;
void *(*allocBeforeCapture)(size_t) = nullptr;
size_t largestAllocRequest = 0;

// Records the largest rm_malloc request and serves at most kServedAllocBytes,
// so an oversized request shows up as evidence instead of exhausting memory.
void *cappedAlloc(size_t n) {
  largestAllocRequest = std::max(largestAllocRequest, n);
  return allocBeforeCapture(std::min(n, kServedAllocBytes));
}

struct CappedAllocations {
  CappedAllocations() {
    largestAllocRequest = 0;
    allocBeforeCapture = RedisModule_Alloc;
    RedisModule_Alloc = cappedAlloc;
  }
  ~CappedAllocations() {
    RedisModule_Alloc = allocBeforeCapture;
  }
};
}  // namespace

// FT.SUGGET passes its MAX argument, anything in [1, UINT_MAX], to
// Trie_CollectFuzzy as `num`.
TEST_F(TrieTest, testCollectFuzzyHeapBoundedByEntries) {
  Trie *t = NewTrie(NULL, Trie_Sort_Score);
  std::unique_ptr<Trie, std::function<void(Trie *)>> tPtr(t,
                                                          [](Trie *trie) { TrieType_Free(trie); });
  trieInsertByScore(t, "hello", 2.0f);
  trieInsertByScore(t, "help", 1.0f);

  // INT_MAX first: past it the unfixed heap reports a negative capacity and
  // crashes, so the size assertion has to stop the test before that case.
  for (size_t num : {(size_t)INT_MAX, (size_t)UINT_MAX}) {
    Vector *res;
    {
      CappedAllocations capped;
      res = Trie_CollectFuzzy(t, "he", 2, num, 0, TRIE_MATCH_PREFIX, 0, 0);
      ASSERT_LE(largestAllocRequest, kServedAllocBytes)
          << "the result heap was sized from MAX instead of the trie's entries (num=" << num << ")";
    }
    ASSERT_TRUE(res != NULL);
    ASSERT_EQ(2, Vector_Size(res)) << "num=" << num;
    const char *expected[] = {"hello", "help"};
    for (size_t i = 0; i < 2; ++i) {
      TrieSearchResult *e;
      ASSERT_EQ(1, Vector_Get(res, i, &e));
      EXPECT_EQ(std::string(expected[i]), std::string(e->str, e->len)) << "num=" << num;
      TrieSearchResult_Free(e);
    }
    Vector_Free(res);
  }
}

namespace {
void *(*savedAlloc)(size_t) = nullptr;

// Hands out allocations pre-filled with a non-zero pattern, so a byte the
// allocating code never writes reads as garbage instead of an incidental zero.
void *poisoningAlloc(size_t n) {
  void *p = savedAlloc(n);
  if (p) memset(p, 0xAA, n);
  return p;
}

// Poisons rm_malloc (but not rm_calloc, whose zeroing is part of its contract)
// for the enclosing scope.
struct PoisonedAllocations {
  PoisonedAllocations() {
    savedAlloc = RedisModule_Alloc;
    RedisModule_Alloc = poisoningAlloc;
  }
  ~PoisonedAllocations() {
    RedisModule_Alloc = savedAlloc;
  }
};
}  // namespace

TEST_F(TrieTest, testPayloadTerminatorIsNul) {
  // The saver emits `len + 1` bytes, so the byte past the payload must be written
  // rather than inherited from the allocator.
  const size_t plen = 8;

  Trie *t = NewTrie(NULL, Trie_Sort_Lex);
  std::unique_ptr<Trie, std::function<void(Trie *)>> tPtr(t, [](Trie *trie) { TrieType_Free(trie); });
  std::string payload(plen, 'z');
  RSPayload p = {.data = (char *)payload.data(), .len = plen};

  {
    PoisonedAllocations poison;
    ASSERT_TRUE(Trie_InsertStringBuffer(t, "k", 1, 1.0, 0, &p, 0));
  }

  char *data = (char *)triePayload(t, "k", 1, true);
  ASSERT_TRUE(data != nullptr);
  EXPECT_EQ(0, memcmp(payload.data(), data, plen));
  EXPECT_EQ('\0', data[plen]);
}

// One row of an interop test's source trie, spanning the full 2x2 save-flag
// matrix; fields a test's flags don't persist just stay at their defaults.
struct InteropEntry {
  const char *term;
  float score;
  std::string payload;  // empty = inserted without payload
  size_t numDocs = 0;
};

using TrieGuard = std::unique_ptr<Trie, std::function<void(Trie *)>>;

static TrieGuard makeInteropTrie(std::initializer_list<InteropEntry> entries) {
  Trie *t = NewTrie(NULL, Trie_Sort_Lex);
  for (const auto &e : entries) {
    RSPayload p = {.data = (char *)e.payload.data(), .len = e.payload.size()};
    EXPECT_TRUE(Trie_InsertStringBuffer(t, e.term, strlen(e.term), e.score, 0,
                                        e.payload.empty() ? NULL : &p, e.numDocs));
  }
  EXPECT_EQ(entries.size(), Trie_Size(t));
  return TrieGuard(t, [](Trie *trie) { TrieType_Free(trie); });
}

// The Rust side exposes only save/load, so the interop tests funnel both
// parsers off a single C-emitted byte buffer:
//   C save -> Rust load -> Rust save (must be byte-identical to the original)
//   Rust save -> C load  (must round-trip into a structurally equal C trie)
// The byte-equality leg holds only because the source trie is `Trie_Sort_Lex`:
// `TrieType_GenericSave` emits in trie iteration order, and the Rust map always
// emits lexicographically. Saving a `Trie_Sort_Score` trie and comparing bytes
// would fail on entry order alone — both buffers still load into equal tries,
// since neither loader depends on the order they arrive in.
// The recovered trie is loaded in the original's `Trie_Sort_Lex` mode, so the
// two iterate in the same order and compare entry-for-entry. A non-NULL
// `recoveredOut` receives the recovered trie for test-specific assertions;
// it stays untouched when the funnel fails partway.
static void expectRdbInterop(Trie *original, bool payloads, bool numDocs,
                             TrieGuard *recoveredOut = nullptr) {
  RedisModuleIO *ioC = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioCPtr(ioC, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(ioC != nullptr);

  TrieType_GenericSave(ioC, original, payloads, numDocs);
  EXPECT_EQ(0, RMCK_IsIOError(ioC));
  ASSERT_GT(ioC->buffer.size(), 0u);

  // Reset the cursor; the buffer itself is unchanged.
  ioC->read_pos = 0;
  LexTrieRs *rustMap = LexTrieRs_RdbLoad(ioC, payloads, numDocs);
  std::unique_ptr<LexTrieRs, std::function<void(LexTrieRs *)>> rustMapPtr(rustMap, [](LexTrieRs *m) {
    LexTrieRs_Free(m);
  });
  ASSERT_TRUE(rustMap != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(ioC));

  RedisModuleIO *ioRust = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioRustPtr(ioRust, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(ioRust != nullptr);

  LexTrieRs_RdbSave(ioRust, rustMap, payloads, numDocs);
  EXPECT_EQ(0, RMCK_IsIOError(ioRust));
  EXPECT_EQ(ioC->buffer, ioRust->buffer);

  // Must rehydrate into a trie holding the same entries.
  ioRust->read_pos = 0;
  Trie *recovered = (Trie *)TrieType_GenericLoad(ioRust, payloads, numDocs, Trie_Sort_Lex);
  TrieGuard recoveredPtr(recovered, [](Trie *trie) { TrieType_Free(trie); });
  ASSERT_TRUE(recovered != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(ioRust));
  EXPECT_TRUE(compareTrieContents(original, recovered, /*compareNumDocs=*/numDocs));
  if (recoveredOut) {
    *recoveredOut = std::move(recoveredPtr);
  }
}

// Round-trips the production opt combo `save_payloads=false, save_num_docs=true`
// (the combination `sp->terms` uses).
TEST_F(TrieTest, testCRustRdbInterop) {
  auto original = makeInteropTrie({
      {"alpha", 1.5f, "", 3},
      {"beta", 2.5f, "", 7},
      {"gamma", 0.5f, "", 1},
      {"app", 5.0f, "", 10},
      {"apple", 3.0f, "", 20},
      {"application", 7.0f, "", 30},
      // Multibyte key: C round-trips it through `rune` (UTF-16 code units) while
      // Rust keeps raw UTF-8, and the byte comparison in the funnel only holds
      // because the two orderings agree across the BMP. Astral code points are
      // excluded on purpose — `rune` is 16 bits, so C truncates them before Rust
      // ever sees the key.
      {"日本", 4.0f, "", 5},
  });
  expectRdbInterop(original.get(), /*payloads=*/false, /*numDocs=*/true);
}

// Byte-comparing the two save paths with payloads on only holds because the
// payload terminator C emits is a real NUL rather than whatever the allocator
// handed it.
TEST_F(TrieTest, testCRustRdbInteropWithPayloads) {
  auto original = makeInteropTrie({
      {"alpha", 1.5f, "pay_alpha"},
      {"beta", 2.5f, "pay_beta"},
      {"gamma", 0.5f, ""},  // empty payload collapses to none on both sides
      {"app", 5.0f, "pay_app"},
      {"café", 1.0f, "pay_café"},  // multibyte key and payload
  });

  TrieGuard recovered;
  expectRdbInterop(original.get(), /*payloads=*/true, /*numDocs=*/false, &recovered);
  ASSERT_TRUE(recovered != nullptr);

  // The funnel's ordered comparison holds for the empty payload only because
  // neither side stores it: C's insert drops a zero-length payload, and the
  // Rust save emits `None` and a bare NUL for it, which loads back as no
  // payload.
  EXPECT_EQ(nullptr, triePayload(recovered.get(), "gamma", 5, true));
}

// Round-trips `save_payloads=true, save_num_docs=true`, completing the 2x2
// flag matrix the interop tests cover.
TEST_F(TrieTest, testCRustRdbInteropWithPayloadsAndNumDocs) {
  auto original = makeInteropTrie({
      {"alpha", 1.5f, "pay_alpha", 3},
      {"beta", 2.5f, "", 7},
      {"app", 5.0f, "pay_app", 10},
      {"日本", 4.0f, "pay_日本", 5},
  });
  expectRdbInterop(original.get(), /*payloads=*/true, /*numDocs=*/true);
}

// An empty map still carries a count of zero, so the two savers must agree on
// the header alone. Also the only coverage of `LexTrieRs_New`, which every other
// interop test bypasses by constructing through `LexTrieRs_RdbLoad`.
TEST_F(TrieTest, testCRustRdbInteropEmpty) {
  auto originalPtr = makeInteropTrie({});
  Trie *originalTrie = originalPtr.get();

  RedisModuleIO *ioC = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioCPtr(ioC, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(ioC != nullptr);

  TrieType_GenericSave(ioC, originalTrie, /*savePayloads=*/true, /*saveNumDocs=*/true);
  EXPECT_EQ(0, RMCK_IsIOError(ioC));
  ASSERT_GT(ioC->buffer.size(), 0u);

  LexTrieRs *rustMap = LexTrieRs_New();
  std::unique_ptr<LexTrieRs, std::function<void(LexTrieRs *)>> rustMapPtr(rustMap, [](LexTrieRs *m) {
    LexTrieRs_Free(m);
  });
  ASSERT_TRUE(rustMap != nullptr);

  RedisModuleIO *ioRust = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioRustPtr(ioRust, [](RedisModuleIO *io) {
    RMCK_FreeRdbIO(io);
  });
  ASSERT_TRUE(ioRust != nullptr);

  LexTrieRs_RdbSave(ioRust, rustMap, /*save_payloads=*/true, /*save_num_docs=*/true);
  EXPECT_EQ(0, RMCK_IsIOError(ioRust));
  EXPECT_EQ(ioC->buffer, ioRust->buffer);

  ioRust->read_pos = 0;
  Trie *recoveredTrie =
      (Trie *)TrieType_GenericLoad(ioRust, /*loadPayloads=*/true, /*loadNumDocs=*/true, Trie_Sort_Lex);
  std::unique_ptr<Trie, std::function<void(Trie *)>> recoveredTriePtr(recoveredTrie, [](Trie *trie) {
    TrieType_Free(trie);
  });
  ASSERT_TRUE(recoveredTrie != nullptr);
  EXPECT_EQ(0, RMCK_IsIOError(ioRust));
  EXPECT_EQ(0, Trie_Size(recoveredTrie));
}

// Round-trips the keys-only opt combo `save_payloads=false, save_num_docs=false`
// (the layout the dictionary type's aux callbacks emit).
TEST_F(TrieTest, testCRustRdbInteropKeysOnly) {
  auto original = makeInteropTrie({
      {"alpha", 1.5f},
      {"beta", 2.5f},
      {"gamma", 0.5f},
      {"app", 5.0f},
      {"apple", 3.0f},
      {"application", 7.0f},
      // Multibyte key, BMP-only for the reasons testCRustRdbInterop states.
      {"日本", 4.0f},
  });
  expectRdbInterop(original.get(), /*payloads=*/false, /*numDocs=*/false);
}
