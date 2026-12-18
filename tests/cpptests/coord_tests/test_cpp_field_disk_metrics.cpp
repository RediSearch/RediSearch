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
extern bool isFlex;
}

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

// Minimal RESP serializer for synthetic shard replies.
namespace {

class Resp {
 public:
  std::string s;
  Resp &arr(size_t n) { s += "*" + std::to_string(n) + "\r\n"; return *this; }
  Resp &map(size_t n, bool resp3 = true) {
    if (!resp3) return arr(2 * n);
    s += "%" + std::to_string(n) + "\r\n";
    return *this;
  }
  Resp &str(const std::string &v) {
    s += "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n";
    return *this;
  }
  Resp &integer(long long v) { s += ":" + std::to_string(v) + "\r\n"; return *this; }
  Resp &real(const std::string &v) {
    s += "," + v + "\r\n";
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
                       Fn extra, bool resp3 = false) {
  Resp r;
  r.map(3 + extraPairs, resp3);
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
  auto savedDouble = RedisModule_ReplyWithDouble;
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *ctx, const char *value) {
    RMCK_GetReplyLog(ctx).push_back("string:" + std::string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *ctx, long long value) {
    RMCK_GetReplyLog(ctx).push_back("integer:" + std::to_string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithDouble = [](RedisModuleCtx *ctx, double value) {
    RMCK_GetReplyLog(ctx).push_back("double:" + std::to_string(value));
    return REDISMODULE_OK;
  };
  EXPECT_EQ(InfoReplyReducer(mr, replies.size(), replies.data()), REDISMODULE_OK);
  RedisModule_ReplyWithSimpleString = savedString;
  RedisModule_ReplyWithLongLong = savedInteger;
  RedisModule_ReplyWithDouble = savedDouble;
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

class FieldDiskMetricsTest : public ::testing::Test {
 protected:
  bool savedFlex = isFlex;
  void TearDown() override { isFlex = savedFlex; }
};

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

TEST_F(FieldDiskMetricsTest, InfoReducerSumsTextOverheadAndColumnFamilyResources) {
  Resp resp2;
  resp2.arr(4)
      .str("text_overhead_sz_mb")
      .str("0.25")
      .str("column_families")
      .arr(2)
      .str("text")
      .arr(6)
      .str("ram_metadata_bytes")
      .integer(262144)
      .str("memtable_bytes")
      .integer(20)
      .str("storage_bytes")
      .integer(1000);
  Resp resp3;
  resp3.map(2)
      .str("text_overhead_sz_mb")
      .real("0.5")
      .str("column_families")
      .map(1)
      .str("text")
      .map(2)
      .str("memtable_bytes")
      .integer(50)
      .str("storage_bytes")
      .integer(4000);
  const auto output = reduceInfoReplies({parseReply(resp2.s), parseReply(resp3.s)});

  const std::vector<std::string> expected = {"string:text_overhead_sz_mb",
                                             "double:0.750000",
                                             "string:column_families",
                                             "map:postponed",
                                             "string:text",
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

TEST_F(FieldDiskMetricsTest, InfoReducerSumsTagColumnFamilyResources) {
  auto shardReply = [](const char *overhead, long long memtable, long long storage) {
    Resp r;
    r.arr(4)
        .str("tag_overhead_sz_mb")
        .str(overhead)
        .str("column_families")
        .arr(2)
        .str("tag")
        .arr(4)
        .str("memtable_bytes")
        .integer(memtable)
        .str("storage_bytes")
        .integer(storage);
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply("0.25", 20, 1000), shardReply("0.5", 50, 4000)});

  const std::vector<std::string> overhead = {"string:tag_overhead_sz_mb", "double:0.750000"};
  EXPECT_NE(std::search(output.begin(), output.end(), overhead.begin(), overhead.end()),
            output.end());

  const std::vector<std::string> resources = {
      "string:column_families", "map:postponed", "string:tag", "map:postponed",
      "string:memtable_bytes", "integer:70", "string:storage_bytes", "integer:5000",
      "setmap:2", "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), resources.begin(), resources.end()),
            output.end());
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsStorageColumnFamilyResources) {
  for (const char *group : {"missing", "numeric", "geo"}) {
    SCOPED_TRACE(group);
    auto shardReply = [group](long long memtable, long long storage) {
      Resp r;
      r.arr(2)
          .str("column_families")
          .arr(2)
          .str(group)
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
                                               std::string("string:") + group,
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
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsMissingColumnFamilyResources) {
  static const char *const names[] = {"memtable_bytes",
                                      "storage_bytes",
                                      "active_memtable_bytes",
                                      "immutable_memtable_count",
                                      "immutable_memtable_entry_count",
                                      "flush_pending_column_family_count",
                                      "live_version_count",
                                      "compaction_cycles_total",
                                      "compaction_duration_ms_total"};
  // Field k carries k * scale, so each sum is unique to its row and needs both replies.
  auto shardReply = [](bool resp3, long long scale) {
    Resp r;
    r.map(1, resp3)
        .str("column_families")
        .map(1, resp3)
        .str("missing")
        .map(std::size(names), resp3);
    for (size_t k = 0; k < std::size(names); ++k) {
      r.str(names[k]).integer((k + 1) * scale);
    }
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(false, 1), shardReply(true, 100)});

  const std::vector<std::string> expected = {"string:column_families",
                                             "map:postponed",
                                             "string:missing",
                                             "map:postponed",
                                             "string:memtable_bytes",
                                             "integer:101",
                                             "string:storage_bytes",
                                             "integer:202",
                                             "string:active_memtable_bytes",
                                             "integer:303",
                                             "string:immutable_memtable_count",
                                             "integer:404",
                                             "string:immutable_memtable_entry_count",
                                             "integer:505",
                                             "string:flush_pending_column_family_count",
                                             "integer:606",
                                             "string:live_version_count",
                                             "integer:707",
                                             "string:compaction_cycles_total",
                                             "integer:808",
                                             "string:compaction_duration_ms_total",
                                             "integer:909",
                                             "setmap:9",
                                             "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end())
      << ::testing::PrintToString(output);
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsVectorResourcesAndKeepsLegacyMemory) {
  auto shardReply = [](bool resp3, long long memory, long long ram, bool disk) {
    Resp r;
    r.map(disk ? 3 : 2, resp3);
    r.str("attributes").arr(1).map(1, resp3).str("type").str("VECTOR");
    r.str("field statistics").arr(1);
    r.s += fieldEntry("embedding", "embedding", disk ? 4 : 1, [&](Resp &field) {
      field.str("memory").integer(memory);
      if (disk) {
        field.str("frontend_ram_bytes").integer(ram);
        field.str("backend_ram_bytes").integer(2 * ram);
        field.str("management_ram_bytes").integer(3 * ram);
      }
    }, resp3);
    if (disk) {
      r.str("column_families").map(1, resp3).str("vector").map(5, resp3)
          .str("frontend_ram_bytes").integer(ram)
          .str("backend_ram_bytes").integer(2 * ram)
          .str("management_ram_bytes").integer(3 * ram)
          .str("memtable_bytes").integer(4 * ram)
          .str("storage_bytes").integer(5 * ram);
    }
    return parseReply(r.s);
  };
  auto contains = [](const auto &output, std::initializer_list<std::string> expected) {
    return std::search(output.begin(), output.end(), expected.begin(), expected.end()) != output.end();
  };
  for (bool resp3 : {false, true}) {
    isFlex = true;
    const auto output = reduceInfoReplies({shardReply(resp3, 60, 10, true),
                                           shardReply(resp3, 120, 20, true),
                                           shardReply(resp3, 0, 0, true)});
    EXPECT_TRUE(contains(output, {"string:column_families", "map:postponed", "string:vector",
                                 "map:postponed", "string:frontend_ram_bytes", "integer:30",
                                 "string:backend_ram_bytes", "integer:60",
                                 "string:management_ram_bytes", "integer:90",
                                 "string:memtable_bytes", "integer:120",
                                 "string:storage_bytes", "integer:150"}));
    EXPECT_TRUE(contains(output, {"string:memory", "integer:180"}));
    EXPECT_TRUE(contains(output, {"string:flat_buffer_size", "integer:0",
                                 "string:frontend_ram_bytes", "integer:30",
                                 "string:backend_ram_bytes", "integer:60",
                                 "string:management_ram_bytes", "integer:90"}));
    EXPECT_FALSE(contains(output, {"string:disk_total_bytes"}));
    EXPECT_FALSE(contains(output, {"string:disk_num_keys"}));

    const auto empty = reduceInfoReplies({shardReply(resp3, 0, 0, true)});
    EXPECT_TRUE(contains(empty, {"string:flat_buffer_size", "integer:0",
                                "string:frontend_ram_bytes", "integer:0",
                                "string:backend_ram_bytes", "integer:0",
                                "string:management_ram_bytes", "integer:0"}));

    isFlex = false;
    const auto ror = reduceInfoReplies({shardReply(resp3, 80, 0, false)});
    EXPECT_TRUE(contains(ror, {"string:memory", "integer:80"}));
    EXPECT_FALSE(contains(ror, {"string:frontend_ram_bytes"}));
    EXPECT_FALSE(contains(ror, {"string:column_families"}));
  }
}

TEST_F(FieldDiskMetricsTest, InfoReducerAggregatesTopLevelDocStatsAndColumnFamilyResources) {
  Resp resp2;
  resp2.arr(18)
      .str("num_docs")
      .integer(3)
      .str("max_doc_id")
      .integer(9)
      .str("num_terms")
      .integer(2)
      .str("num_records")
      .integer(6)
      .str("offset_vectors_sz_mb")
      .str("0")
      .str("doc_table_size_mb")
      .str("0")
      .str("sortable_values_size_mb")
      .str("0")
      .str("key_table_size_mb")
      .str("0")
      .str("column_families")
      .arr(2)
      .str("doc_table")
      .arr(4)
      .str("memtable_bytes")
      .integer(20)
      .str("storage_bytes")
      .integer(1000);
  Resp resp3;
  resp3.map(9)
      .str("num_docs")
      .integer(5)
      .str("max_doc_id")
      .integer(7)
      .str("num_terms")
      .integer(4)
      .str("num_records")
      .integer(10)
      .str("offset_vectors_sz_mb")
      .real("0")
      .str("doc_table_size_mb")
      .real("0")
      .str("sortable_values_size_mb")
      .real("0")
      .str("key_table_size_mb")
      .real("0")
      .str("column_families")
      .map(1)
      .str("doc_table")
      .map(2)
      .str("memtable_bytes")
      .integer(50)
      .str("storage_bytes")
      .integer(4000);
  const auto output = reduceInfoReplies({parseReply(resp2.s), parseReply(resp3.s)});

  const std::vector<std::string> topLevel = {"string:num_docs",
                                             "integer:8",
                                             "string:max_doc_id",
                                             "integer:9",
                                             "string:num_terms",
                                             "integer:6",
                                             "string:num_records",
                                             "integer:16",
                                             "string:offset_vectors_sz_mb",
                                             "double:0.000000",
                                             "string:doc_table_size_mb",
                                             "double:0.000000",
                                             "string:sortable_values_size_mb",
                                             "double:0.000000",
                                             "string:key_table_size_mb",
                                             "double:0.000000",
                                             "string:records_per_doc_avg",
                                             "double:2.000000"};
  EXPECT_NE(std::search(output.begin(), output.end(), topLevel.begin(), topLevel.end()),
            output.end());

  const std::vector<std::string> resources = {"string:column_families",
                                              "map:postponed",
                                              "string:doc_table",
                                              "map:postponed",
                                              "string:memtable_bytes",
                                              "integer:70",
                                              "string:storage_bytes",
                                              "integer:5000",
                                              "setmap:2",
                                              "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), resources.begin(), resources.end()),
            output.end());
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsNumericColumnFamilyResources) {
  static const char *const names[] = {"memtable_bytes",
                                      "storage_bytes",
                                      "active_memtable_bytes",
                                      "immutable_memtable_count",
                                      "immutable_memtable_entry_count",
                                      "flush_pending_column_family_count",
                                      "live_version_count",
                                      "compaction_cycles_total",
                                      "compaction_duration_ms_total"};
  // Field k carries k * scale, so each sum is unique to its row and needs both replies.
  auto shardReply = [](bool resp3, long long scale) {
    Resp r;
    r.map(1, resp3)
        .str("column_families")
        .map(1, resp3)
        .str("numeric")
        .map(std::size(names), resp3);
    for (size_t k = 0; k < std::size(names); ++k) {
      r.str(names[k]).integer((k + 1) * scale);
    }
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(false, 1), shardReply(true, 100)});

  const std::vector<std::string> expected = {"string:column_families",
                                             "map:postponed",
                                             "string:numeric",
                                             "map:postponed",
                                             "string:memtable_bytes",
                                             "integer:101",
                                             "string:storage_bytes",
                                             "integer:202",
                                             "string:active_memtable_bytes",
                                             "integer:303",
                                             "string:immutable_memtable_count",
                                             "integer:404",
                                             "string:immutable_memtable_entry_count",
                                             "integer:505",
                                             "string:flush_pending_column_family_count",
                                             "integer:606",
                                             "string:live_version_count",
                                             "integer:707",
                                             "string:compaction_cycles_total",
                                             "integer:808",
                                             "string:compaction_duration_ms_total",
                                             "integer:909",
                                             "setmap:9",
                                             "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end())
      << ::testing::PrintToString(output);
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsGeoColumnFamilyResources) {
  static const char *const names[] = {"memtable_bytes",
                                      "storage_bytes",
                                      "active_memtable_bytes",
                                      "immutable_memtable_count",
                                      "immutable_memtable_entry_count",
                                      "flush_pending_column_family_count",
                                      "live_version_count",
                                      "compaction_cycles_total",
                                      "compaction_duration_ms_total"};
  // Field k carries k * scale, so each sum is unique to its row and needs both replies.
  auto shardReply = [](bool resp3, long long scale) {
    Resp r;
    r.map(1, resp3).str("column_families").map(1, resp3).str("geo").map(std::size(names), resp3);
    for (size_t k = 0; k < std::size(names); ++k) {
      r.str(names[k]).integer((k + 1) * scale);
    }
    return parseReply(r.s);
  };
  const auto output = reduceInfoReplies({shardReply(false, 1), shardReply(true, 100)});

  const std::vector<std::string> expected = {"string:column_families",
                                             "map:postponed",
                                             "string:geo",
                                             "map:postponed",
                                             "string:memtable_bytes",
                                             "integer:101",
                                             "string:storage_bytes",
                                             "integer:202",
                                             "string:active_memtable_bytes",
                                             "integer:303",
                                             "string:immutable_memtable_count",
                                             "integer:404",
                                             "string:immutable_memtable_entry_count",
                                             "integer:505",
                                             "string:flush_pending_column_family_count",
                                             "integer:606",
                                             "string:live_version_count",
                                             "integer:707",
                                             "string:compaction_cycles_total",
                                             "integer:808",
                                             "string:compaction_duration_ms_total",
                                             "integer:909",
                                             "setmap:9",
                                             "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), expected.begin(), expected.end()),
            output.end())
      << ::testing::PrintToString(output);
}

namespace {
// An empty `deletedIds` models a shard that predates `deleted_ids_count`.
MRReply *infoReplyWithDocTable(bool resp3, std::optional<long long> deletedIds) {
  Resp r;
  r.map(1, resp3).str("column_families");
  r.map(1, resp3).str("doc_table");
  r.map(deletedIds.has_value() ? 3 : 2, resp3);
  r.str("memtable_bytes").integer(20);
  r.str("storage_bytes").integer(1000);
  if (deletedIds.has_value()) {
    r.str("deleted_ids_count").integer(*deletedIds);
  }
  return parseReply(r.s);
}
}  // namespace

TEST_F(FieldDiskMetricsTest, InfoReducerSumsDocTableDeletedIdsCount) {
  const auto output =
      reduceInfoReplies({infoReplyWithDocTable(false, 7), infoReplyWithDocTable(true, 11)});

  const std::vector<std::string> resources = {"string:column_families",
                                              "map:postponed",
                                              "string:doc_table",
                                              "map:postponed",
                                              "string:memtable_bytes",
                                              "integer:40",
                                              "string:storage_bytes",
                                              "integer:2000",
                                              "string:deleted_ids_count",
                                              "integer:18",
                                              "setmap:3",
                                              "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), resources.begin(), resources.end()),
            output.end());
}

TEST_F(FieldDiskMetricsTest, InfoReducerSumsDeletedIdsCountOnlyOverShardsThatReportIt) {
  const auto output = reduceInfoReplies(
      {infoReplyWithDocTable(true, 7), infoReplyWithDocTable(true, std::nullopt)});

  const std::vector<std::string> resources = {"string:column_families",
                                              "map:postponed",
                                              "string:doc_table",
                                              "map:postponed",
                                              "string:memtable_bytes",
                                              "integer:40",
                                              "string:storage_bytes",
                                              "integer:2000",
                                              "string:deleted_ids_count",
                                              "integer:7",
                                              "setmap:3",
                                              "setmap:1"};
  EXPECT_NE(std::search(output.begin(), output.end(), resources.begin(), resources.end()),
            output.end());
}
