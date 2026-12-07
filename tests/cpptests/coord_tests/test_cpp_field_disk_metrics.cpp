/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Coordinator FT.INFO reducer: aggregation of disk metrics.
//
// The shard emits per-field `disk_*` keys inside each `field statistics` entry
// (see src/info/field_spec_info.c). The coordinator deserializes each shard's
// entry into an AggregatedFieldSpecInfo and folds them together with
// AggregatedFieldSpecInfo_Combine. Per-field tests drive that deserialize/combine
// path with synthetic shard replies, since a real disk backend is not present
// in the OSS build.

#include "gtest/gtest.h"

#include "info/field_spec_info.h"
#include "hiredis/hiredis.h"
#include "hiredis/read.h"
#include "redismock/redismock.h"
extern "C" {
#include "coord/info_command.h"
}

#include <algorithm>
#include <array>
#include <string>
#include <vector>

// Minimal RESP2 serializer used to hand-build shard replies. RESP2 arrays are
// fine: AggregatedFieldSpecInfo_Deserialize reinterprets even-length arrays as
// maps, and the MR_REPLY_* type codes match hiredis' REDIS_REPLY_* values.
namespace {

class Resp {
 public:
  std::string s;
  Resp &arr(size_t n) { s += "*" + std::to_string(n) + "\r\n"; return *this; }
  Resp &str(const std::string &v) {
    s += "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n";
    return *this;
  }
  Resp &integer(long long v) { s += ":" + std::to_string(v) + "\r\n"; return *this; }
  Resp &nil() {
    s += "$-1\r\n";
    return *this;
  }
};

// Append an "N/A" (no-error) Index Errors sub-object: 4 key/value pairs.
void appendEmptyIndexError(Resp &r) {
  r.arr(8);
  r.str("indexing failures").integer(0);
  r.str("last indexing error").str("N/A");
  r.str("last indexing error key").str("N/A");
  r.str("last indexing error time").arr(2).integer(0).integer(0);
}

// A shard `field statistics` entry with the given identifier/attribute and an
// empty error object, plus any extra key/value pairs appended by `extra`.
template <typename Fn>
std::string fieldEntry(const char *identifier, const char *attribute, size_t extraPairs,
                       Fn extra) {
  Resp r;
  r.arr((3 + extraPairs) * 2);
  r.str("identifier").str(identifier);
  r.str("attribute").str(attribute);
  r.str("Index Errors");
  appendEmptyIndexError(r);
  extra(r);
  return r.s;
}

MRReply *parseReply(const std::string &resp) {
  redisReader *reader = redisReaderCreate();
  EXPECT_NE(reader, nullptr);
  EXPECT_EQ(redisReaderFeed(reader, resp.data(), resp.size()), REDIS_OK);
  void *replyPtr = nullptr;
  EXPECT_EQ(redisReaderGetReply(reader, &replyPtr), REDIS_OK);
  EXPECT_NE(replyPtr, nullptr);
  redisReaderFree(reader);
  return reinterpret_cast<MRReply *>(replyPtr);
}

// A shard reply plus its deserialized view, tied together so the borrowed
// identifier/attribute pointers stay valid for the lifetime of the object.
class ShardEntry {
 public:
  explicit ShardEntry(const std::string &resp) : reply_(parseReply(resp)) {
    info_ = AggregatedFieldSpecInfo_Deserialize(reply_);
  }
  ~ShardEntry() {
    AggregatedFieldSpecInfo_Clear(&info_);
    freeReplyObject(reply_);
  }
  const AggregatedFieldSpecInfo *info() const { return &info_; }

 private:
  MRReply *reply_;
  AggregatedFieldSpecInfo info_;
};

// Consumes the shard replies and returns the captured coordinator response.
std::vector<std::string> reduceInfoReplies(std::vector<MRReply *> replies) {
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
  MR_Init(1, 1);
  MR_InitLocalNodeId();
  MRCtx *mr = MR_CreateCtx(ctx, nullptr, nullptr, replies.size());

  auto savedString = RedisModule_ReplyWithSimpleString;
  auto savedInteger = RedisModule_ReplyWithLongLong;
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *ctx, const char *value) {
    RMCK_GetReplyLog(ctx).push_back("string:" + std::string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *ctx, long long value) {
    RMCK_GetReplyLog(ctx).push_back("integer:" + std::to_string(value));
    return REDISMODULE_OK;
  };
  EXPECT_EQ(InfoReplyReducer(mr, replies.size(), replies.data()), REDISMODULE_OK);
  RedisModule_ReplyWithSimpleString = savedString;
  RedisModule_ReplyWithLongLong = savedInteger;
  auto output = RMCK_GetReplyLog(ctx);

  for (auto *reply : replies) MRReply_Free(reply);
  MRCtx_DecrRef(mr);
  RedisModule_ThreadSafeContextLock(ctx);
  MR_FreeCluster();
  RedisModule_ThreadSafeContextUnlock(ctx);
  RedisModule_FreeThreadSafeContext(ctx);
  return output;
}

}  // namespace

class FieldDiskMetricsTest : public ::testing::Test {};

// A single text-field shard reply parses into available textDisk metrics and no
// cf metrics.
TEST_F(FieldDiskMetricsTest, DeserializeTextField) {
  ShardEntry shard(fieldEntry("title", "title", 2, [](Resp &r) {
    r.str("disk_exclusive_bytes").integer(100);
    r.str("disk_shared_bytes").integer(40);
  }));

  const FieldSpecStats *stats = &shard.info()->stats;
  EXPECT_TRUE(stats->textDisk.available);
  EXPECT_EQ(stats->textDisk.exclusive_bytes, 100u);
  EXPECT_EQ(stats->textDisk.shared_bytes, 40u);
  EXPECT_FALSE(stats->cfDisk.available);
}

// A single tag/numeric/vector-field shard reply parses into available cf
// metrics and no text metrics.
TEST_F(FieldDiskMetricsTest, DeserializeCfField) {
  ShardEntry shard(fieldEntry("n", "n", 2, [](Resp &r) {
    r.str("disk_total_bytes").integer(4096);
    r.str("disk_num_keys").integer(12);
  }));

  const FieldSpecStats *stats = &shard.info()->stats;
  EXPECT_TRUE(stats->cfDisk.available);
  EXPECT_EQ(stats->cfDisk.total_bytes, 4096u);
  EXPECT_EQ(stats->cfDisk.estimate_num_keys, 12u);
  EXPECT_FALSE(stats->textDisk.available);
}

// Text-field metrics are summed across shards.
TEST_F(FieldDiskMetricsTest, CombineTextFieldSums) {
  ShardEntry s1(fieldEntry("title", "title", 2, [](Resp &r) {
    r.str("disk_exclusive_bytes").integer(100);
    r.str("disk_shared_bytes").integer(40);
  }));
  ShardEntry s2(fieldEntry("title", "title", 2, [](Resp &r) {
    r.str("disk_exclusive_bytes").integer(200);
    r.str("disk_shared_bytes").integer(70);
  }));

  AggregatedFieldSpecInfo agg = AggregatedFieldSpecInfo_Init();
  AggregatedFieldSpecInfo_Combine(&agg, s1.info());
  AggregatedFieldSpecInfo_Combine(&agg, s2.info());

  EXPECT_TRUE(agg.stats.textDisk.available);
  EXPECT_EQ(agg.stats.textDisk.exclusive_bytes, 300u);
  EXPECT_EQ(agg.stats.textDisk.shared_bytes, 110u);
  AggregatedFieldSpecInfo_Clear(&agg);
}

// Cf-field metrics are summed across shards. Regression guard: before the fix,
// non-vector fields carry type 0 on the coordinator and Combine overwrote
// instead of accumulating, so only the last shard's value survived.
TEST_F(FieldDiskMetricsTest, CombineCfFieldSums) {
  ShardEntry s1(fieldEntry("n", "n", 2, [](Resp &r) {
    r.str("disk_total_bytes").integer(1000);
    r.str("disk_num_keys").integer(10);
  }));
  ShardEntry s2(fieldEntry("n", "n", 2, [](Resp &r) {
    r.str("disk_total_bytes").integer(2500);
    r.str("disk_num_keys").integer(25);
  }));

  AggregatedFieldSpecInfo agg = AggregatedFieldSpecInfo_Init();
  AggregatedFieldSpecInfo_Combine(&agg, s1.info());
  AggregatedFieldSpecInfo_Combine(&agg, s2.info());

  EXPECT_TRUE(agg.stats.cfDisk.available);
  EXPECT_EQ(agg.stats.cfDisk.total_bytes, 3500u);
  EXPECT_EQ(agg.stats.cfDisk.estimate_num_keys, 35u);
  AggregatedFieldSpecInfo_Clear(&agg);
}

// Mixed-version cluster: a shard that omits the disk keys must not fail the
// reduce nor clobber the metrics contributed by disk-aware shards.
TEST_F(FieldDiskMetricsTest, MixedVersionShardsDoNotClobber) {
  ShardEntry diskShard(fieldEntry("title", "title", 2, [](Resp &r) {
    r.str("disk_exclusive_bytes").integer(500);
    r.str("disk_shared_bytes").integer(60);
  }));
  // Old shard: identifier/attribute/error only, no disk_* keys.
  ShardEntry oldShard(fieldEntry("title", "title", 0, [](Resp &) {}));

  const FieldSpecStats *oldStats = &oldShard.info()->stats;
  EXPECT_FALSE(oldStats->textDisk.available);
  EXPECT_FALSE(oldStats->cfDisk.available);

  // Combine in either order: the disk-aware shard's values must survive intact.
  AggregatedFieldSpecInfo agg = AggregatedFieldSpecInfo_Init();
  AggregatedFieldSpecInfo_Combine(&agg, oldShard.info());
  AggregatedFieldSpecInfo_Combine(&agg, diskShard.info());
  AggregatedFieldSpecInfo_Combine(&agg, oldShard.info());

  EXPECT_TRUE(agg.stats.textDisk.available);
  EXPECT_EQ(agg.stats.textDisk.exclusive_bytes, 500u);
  EXPECT_EQ(agg.stats.textDisk.shared_bytes, 60u);
  AggregatedFieldSpecInfo_Clear(&agg);
}

// A field for which no shard reports disk metrics stays unavailable (metrics
// are omitted from the reply), and the reduce still succeeds.
TEST_F(FieldDiskMetricsTest, NoDiskMetricsAcrossShards) {
  ShardEntry s1(fieldEntry("body", "body", 0, [](Resp &) {}));
  ShardEntry s2(fieldEntry("body", "body", 0, [](Resp &) {}));

  AggregatedFieldSpecInfo agg = AggregatedFieldSpecInfo_Init();
  AggregatedFieldSpecInfo_Combine(&agg, s1.info());
  AggregatedFieldSpecInfo_Combine(&agg, s2.info());

  EXPECT_FALSE(agg.stats.textDisk.available);
  EXPECT_FALSE(agg.stats.cfDisk.available);
  AggregatedFieldSpecInfo_Clear(&agg);
}


TEST_F(FieldDiskMetricsTest, InfoReducerSumsTextColumnFamilyResources) {
  auto shardReply = [](long long metadata, long long memtable, long long storage) {
    Resp r;
    r.arr(2).str("column_families").arr(2).str("text").arr(6)
        .str("ram_metadata_bytes").integer(metadata)
        .str("memtable_bytes").integer(memtable)
        .str("storage_bytes").integer(storage);
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(100, 20, 1000), shardReply(200, 50, 4000)});

  const std::vector<std::string> expected = {
      "string:column_families", "map:postponed", "string:text", "map:postponed",
      "string:ram_metadata_bytes", "integer:300", "string:memtable_bytes", "integer:70",
      "string:storage_bytes", "integer:5000", "setmap:3", "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()), output.end());
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsMissingColumnFamilyResources) {
  auto shardReply = [](long long memtable, long long storage) {
    Resp r;
    r.arr(2)
        .str("column_families")
        .arr(2)
        .str("missing")
        .arr(4)
        .str("memtable_bytes")
        .integer(memtable)
        .str("storage_bytes")
        .integer(storage);
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(20, 1000), shardReply(50, 4000)});

  const std::vector<std::string> expected = {"string:column_families",
                                             "map:postponed",
                                             "string:missing",
                                             "map:postponed",
                                             "string:memtable_bytes",
                                             "integer:70",
                                             "string:storage_bytes",
                                             "integer:5000",
                                             "setmap:2",
                                             "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end());
}

TEST_F(FieldDiskMetricsTest, InfoReducerAggregatesDocTableResources) {
  auto shardReply = [](long long docs, long long maxId, long long memtable, long long storage) {
    Resp r;
    r.arr(2)
        .str("column_families")
        .arr(2)
        .str("doc_table")
        .arr(8)
        .str("num_docs")
        .integer(docs)
        .str("max_doc_id")
        .integer(maxId)
        .str("memtable_bytes")
        .integer(memtable)
        .str("storage_bytes")
        .integer(storage);
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(3, 9, 20, 1000), shardReply(5, 7, 50, 4000)});

  const std::vector<std::string> expected = {"string:column_families",
                                             "map:postponed",
                                             "string:doc_table",
                                             "map:postponed",
                                             "string:num_docs",
                                             "integer:8",
                                             "string:max_doc_id",
                                             "integer:9",
                                             "string:memtable_bytes",
                                             "integer:70",
                                             "string:storage_bytes",
                                             "integer:5000",
                                             "setmap:4",
                                             "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end());
}

// The coordinator passes the first shard's gc_settings through as is, null override and null
// effective included, and leaves the section out when no shard sends one, as a shard older than
// it does.
TEST_F(FieldDiskMetricsTest, InfoReducerPassesFirstShardGcSettings) {
  auto olderShard = []() { return parseReply(Resp().arr(0).s); };
  auto shardReply = [](long long runInterval) {
    Resp r;
    r.arr(2)
        .str("gc_settings")
        .arr(4)
        .str("search-thread-gc-run-interval")
        .arr(4)
        .str("override")
        .nil()
        .str("effective")
        .integer(runInterval)
        .str("search-fork-gc-run-interval")
        .arr(4)
        .str("override")
        .integer(100)
        .str("effective")
        .nil();
    return parseReply(r.s);
  };
  std::array<MRReply *, 3> withSection = {olderShard(), shardReply(10), shardReply(20)};
  std::array<MRReply *, 2> withoutSection = {olderShard(), olderShard()};
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
  MR_Init(1, 1);
  MR_InitLocalNodeId();
  MRCtx *mr = MR_CreateCtx(ctx, nullptr, nullptr, 3);

  auto savedString = RedisModule_ReplyWithSimpleString;
  auto savedBuffer = RedisModule_ReplyWithStringBuffer;
  auto savedInteger = RedisModule_ReplyWithLongLong;
  auto savedNull = RedisModule_ReplyWithNull;
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *ctx, const char *value) {
    RMCK_GetReplyLog(ctx).emplace_back("string:" + std::string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithStringBuffer = [](RedisModuleCtx *ctx, const char *value, size_t len) {
    RMCK_GetReplyLog(ctx).emplace_back("buffer:" + std::string(value, len));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *ctx, long long value) {
    RMCK_GetReplyLog(ctx).emplace_back("integer:" + std::to_string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithNull = [](RedisModuleCtx *ctx) {
    RMCK_GetReplyLog(ctx).emplace_back("null");
    return REDISMODULE_OK;
  };
  auto &output = RMCK_GetReplyLog(ctx);
  output.clear();
  EXPECT_EQ(InfoReplyReducer(mr, static_cast<int>(withSection.size()), withSection.data()),
            REDISMODULE_OK);
  const std::vector<std::string> expected = {"string:gc_settings",
                                             "array:postponed",
                                             "buffer:search-thread-gc-run-interval",
                                             "array:postponed",
                                             "buffer:override",
                                             "null",
                                             "buffer:effective",
                                             "integer:10",
                                             "setarray:4",
                                             "buffer:search-fork-gc-run-interval",
                                             "array:postponed",
                                             "buffer:override",
                                             "integer:100",
                                             "buffer:effective",
                                             "null",
                                             "setarray:4",
                                             "setarray:4"};
  EXPECT_EQ(std::count(output.begin(), output.end(), "string:gc_settings"), 1);
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end());

  output.clear();
  EXPECT_EQ(InfoReplyReducer(mr, static_cast<int>(withoutSection.size()), withoutSection.data()),
            REDISMODULE_OK);
  EXPECT_EQ(std::count(output.begin(), output.end(), "string:gc_settings"), 0);

  RedisModule_ReplyWithSimpleString = savedString;
  RedisModule_ReplyWithStringBuffer = savedBuffer;
  RedisModule_ReplyWithLongLong = savedInteger;
  RedisModule_ReplyWithNull = savedNull;
  for (auto *reply : withSection) MRReply_Free(reply);
  for (auto *reply : withoutSection) MRReply_Free(reply);
  MRCtx_DecrRef(mr);
  RedisModule_ThreadSafeContextLock(ctx);
  MR_FreeCluster();
  RedisModule_ThreadSafeContextUnlock(ctx);
  RedisModule_FreeThreadSafeContext(ctx);
}
