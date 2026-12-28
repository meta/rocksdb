//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_set.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <tuple>
#include <utility>

#include "db/blob/blob_log_writer.h"
#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/log_writer.h"
#include "db/manifest_ops.h"
#include "db/version_edit.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/convenience.h"
#include "rocksdb/file_system.h"
#include "rocksdb/statistics.h"
#include "table/block_based/block_based_table_factory.h"
#include "table/mock_table.h"
#include "table/unique_id_impl.h"
#include "test_util/mock_time_env.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/defer.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {

class GenerateLevelFilesBriefTest : public testing::Test {
 public:
  std::vector<FileMetaData*> files_;
  LevelFilesBrief file_level_;
  Arena arena_;

  GenerateLevelFilesBriefTest() = default;

  ~GenerateLevelFilesBriefTest() override {
    for (size_t i = 0; i < files_.size(); i++) {
      delete files_[i];
    }
  }

  void Add(const char* smallest, const char* largest,
           SequenceNumber smallest_seq = 100,
           SequenceNumber largest_seq = 100) {
    FileMetaData* f = new FileMetaData(
        files_.size() + 1, 0, 0,
        InternalKey(smallest, smallest_seq, kTypeValue),
        InternalKey(largest, largest_seq, kTypeValue), smallest_seq,
        largest_seq, /* marked_for_compact */ false, Temperature::kUnknown,
        kInvalidBlobFileNumber, kUnknownOldestAncestorTime,
        kUnknownFileCreationTime, kUnknownEpochNumber, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0, 0,
        /* user_defined_timestamps_persisted */ true, /* min timestamp */ "",
        /* max timestamp */ "");
    files_.push_back(f);
  }

  int Compare() {
    int diff = 0;
    for (size_t i = 0; i < files_.size(); i++) {
      if (file_level_.files[i].fd.GetNumber() != files_[i]->fd.GetNumber()) {
        diff++;
      }
    }
    return diff;
  }
};

TEST_F(GenerateLevelFilesBriefTest, Empty) {
  DoGenerateLevelFilesBrief(&file_level_, files_, &arena_);
  ASSERT_EQ(0u, file_level_.num_files);
  ASSERT_EQ(0, Compare());
}

TEST_F(GenerateLevelFilesBriefTest, Single) {
  Add("p", "q");
  DoGenerateLevelFilesBrief(&file_level_, files_, &arena_);
  ASSERT_EQ(1u, file_level_.num_files);
  ASSERT_EQ(0, Compare());
}

TEST_F(GenerateLevelFilesBriefTest, Multiple) {
  Add("150", "200");
  Add("200", "250");
  Add("300", "350");
  Add("400", "450");
  DoGenerateLevelFilesBrief(&file_level_, files_, &arena_);
  ASSERT_EQ(4u, file_level_.num_files);
  ASSERT_EQ(0, Compare());
}

class CountingLogger : public Logger {
 public:
  CountingLogger() : log_count(0) {}
  using Logger::Logv;
  void Logv(const char* /*format*/, va_list /*ap*/) override { log_count++; }
  int log_count;
};

Options GetOptionsWithNumLevels(int num_levels,
                                std::shared_ptr<CountingLogger> logger) {
  Options opt;
  opt.num_levels = num_levels;
  opt.info_log = logger;
  return opt;
}

class VersionStorageInfoTestBase : public testing::Test {
 public:
  const Comparator* ucmp_;
  InternalKeyComparator icmp_;
  std::shared_ptr<CountingLogger> logger_;
  Options options_;
  ImmutableOptions ioptions_;
  MutableCFOptions mutable_cf_options_;
  VersionStorageInfo vstorage_;

  InternalKey GetInternalKey(const char* ukey,
                             SequenceNumber smallest_seq = 100) {
    return InternalKey(ukey, smallest_seq, kTypeValue);
  }

  explicit VersionStorageInfoTestBase(const Comparator* ucmp)
      : ucmp_(ucmp),
        icmp_(ucmp_),
        logger_(new CountingLogger()),
        options_(GetOptionsWithNumLevels(6, logger_)),
        ioptions_(options_),
        mutable_cf_options_(options_),
        vstorage_(&icmp_, ucmp_, 6, kCompactionStyleLevel,
                  /*src_vstorage=*/nullptr,
                  /*_force_consistency_checks=*/false,
                  EpochNumberRequirement::kMustPresent, ioptions_.clock,
                  mutable_cf_options_.bottommost_file_compaction_delay,
                  OffpeakTimeOption(), PeriodicCompactionPhaseParams{}) {}

  ~VersionStorageInfoTestBase() override {
    for (int i = 0; i < vstorage_.num_levels(); ++i) {
      for (auto* f : vstorage_.LevelFiles(i)) {
        if (--f->refs == 0) {
          delete f;
        }
      }
    }
  }

  void Add(int level, uint32_t file_number, const char* smallest,
           const char* largest, uint64_t file_size = 0,
           uint64_t oldest_blob_file_number = kInvalidBlobFileNumber,
           uint64_t compensated_range_deletion_size = 0) {
    constexpr SequenceNumber dummy_seq = 0;

    Add(level, file_number, GetInternalKey(smallest, dummy_seq),
        GetInternalKey(largest, dummy_seq), file_size, oldest_blob_file_number,
        compensated_range_deletion_size);
  }

  void Add(int level, uint32_t file_number, const InternalKey& smallest,
           const InternalKey& largest, uint64_t file_size = 0,
           uint64_t oldest_blob_file_number = kInvalidBlobFileNumber,
           uint64_t compensated_range_deletion_size = 0) {
    assert(level < vstorage_.num_levels());
    FileMetaData* f = new FileMetaData(
        file_number, 0, file_size, smallest, largest, /* smallest_seq */ 0,
        /* largest_seq */ 0, /* marked_for_compact */ false,
        Temperature::kUnknown, oldest_blob_file_number,
        kUnknownOldestAncestorTime, kUnknownFileCreationTime,
        kUnknownEpochNumber, kUnknownFileChecksum, kUnknownFileChecksumFuncName,
        kNullUniqueId64x2, compensated_range_deletion_size, 0,
        /* user_defined_timestamps_persisted */ true, /* min timestamp */ "",
        /* max timestamp */ "");
    vstorage_.AddFile(level, f);
  }

  void AddBlob(uint64_t blob_file_number, uint64_t total_blob_count,
               uint64_t total_blob_bytes,
               BlobFileMetaData::LinkedSsts linked_ssts,
               uint64_t garbage_blob_count, uint64_t garbage_blob_bytes,
               bool is_indirect_origin = false) {
    auto shared_meta = SharedBlobFileMetaData::Create(
        blob_file_number, total_blob_count, total_blob_bytes,
        /* checksum_method */ std::string(),
        /* checksum_value */ std::string(), is_indirect_origin);
    auto meta =
        BlobFileMetaData::Create(std::move(shared_meta), std::move(linked_ssts),
                                 garbage_blob_count, garbage_blob_bytes);

    vstorage_.AddBlobFile(std::move(meta));
  }

  void UpdateVersionStorageInfo() {
    vstorage_.PrepareForVersionAppend(ioptions_, mutable_cf_options_);
    vstorage_.SetFinalized();
  }

  std::string GetOverlappingFiles(int level, const InternalKey& begin,
                                  const InternalKey& end) {
    std::vector<FileMetaData*> inputs;
    vstorage_.GetOverlappingInputs(level, &begin, &end, &inputs);

    std::string result;
    for (size_t i = 0; i < inputs.size(); ++i) {
      if (i > 0) {
        result += ",";
      }
      AppendNumberTo(&result, inputs[i]->fd.GetNumber());
    }
    return result;
  }
};

class VersionStorageInfoTest : public VersionStorageInfoTestBase {
 public:
  VersionStorageInfoTest() : VersionStorageInfoTestBase(BytewiseComparator()) {}

  ~VersionStorageInfoTest() override = default;
};

TEST_F(VersionStorageInfoTest, MaxBytesForLevelStatic) {
  ioptions_.level_compaction_dynamic_level_bytes = false;
  mutable_cf_options_.max_bytes_for_level_base = 10;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(4, 100U, "1", "2", 100U);
  Add(5, 101U, "1", "2", 100U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(vstorage_.MaxBytesForLevel(1), 10U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(2), 50U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(3), 250U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 1250U);

  ASSERT_EQ(0, logger_->log_count);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamic1) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(5, 1U, "1", "2", 500U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(vstorage_.base_level(), 5);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamic2) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(5, 1U, "1", "2", 500U);
  Add(5, 2U, "3", "4", 550U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 1000U);
  ASSERT_EQ(vstorage_.base_level(), 4);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamic3) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(5, 1U, "1", "2", 500U);
  Add(5, 2U, "3", "4", 550U);
  Add(4, 3U, "3", "4", 550U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 1000U);
  ASSERT_EQ(vstorage_.base_level(), 4);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamic4) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(5, 1U, "1", "2", 500U);
  Add(5, 2U, "3", "4", 550U);
  Add(4, 3U, "3", "4", 550U);
  Add(3, 4U, "3", "4", 250U);
  Add(3, 5U, "5", "7", 300U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(1, logger_->log_count);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 1005U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(3), 1000U);
  ASSERT_EQ(vstorage_.base_level(), 3);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamic5) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;

  Add(5, 1U, "1", "2", 500U);
  Add(5, 2U, "3", "4", 550U);
  Add(4, 3U, "3", "4", 550U);
  Add(3, 4U, "3", "4", 250U);
  Add(3, 5U, "5", "7", 300U);
  Add(1, 6U, "3", "4", 5U);
  Add(1, 7U, "8", "9", 5U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(1, logger_->log_count);
  ASSERT_GT(vstorage_.MaxBytesForLevel(4), 1005U);
  ASSERT_GT(vstorage_.MaxBytesForLevel(3), 1005U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(2), 1005U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(1), 1000U);
  ASSERT_EQ(vstorage_.base_level(), 1);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamicLotsOfData) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 100;
  mutable_cf_options_.max_bytes_for_level_multiplier = 2;

  Add(0, 1U, "1", "2", 50U);
  Add(1, 2U, "1", "2", 50U);
  Add(2, 3U, "1", "2", 500U);
  Add(3, 4U, "1", "2", 500U);
  Add(4, 5U, "1", "2", 1700U);
  Add(5, 6U, "1", "2", 500U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 800U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(3), 400U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(2), 200U);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(1), 100U);
  ASSERT_EQ(vstorage_.base_level(), 1);
  ASSERT_EQ(0, logger_->log_count);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamicLargeLevel) {
  uint64_t kOneGB = 1000U * 1000U * 1000U;
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 10U * kOneGB;
  mutable_cf_options_.max_bytes_for_level_multiplier = 10;

  Add(0, 1U, "1", "2", 50U);
  Add(3, 4U, "1", "2", 32U * kOneGB);
  Add(4, 5U, "1", "2", 500U * kOneGB);
  Add(5, 6U, "1", "2", 3000U * kOneGB);

  UpdateVersionStorageInfo();

  ASSERT_EQ(vstorage_.MaxBytesForLevel(5), 3000U * kOneGB);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(4), 300U * kOneGB);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(3), 30U * kOneGB);
  ASSERT_EQ(vstorage_.MaxBytesForLevel(2), 10U * kOneGB);
  ASSERT_EQ(vstorage_.base_level(), 2);
  ASSERT_EQ(0, logger_->log_count);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamicWithLargeL0Case1) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 40000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;
  mutable_cf_options_.level0_file_num_compaction_trigger = 2;

  Add(0, 1U, "1", "2", 10000U);
  Add(0, 2U, "1", "2", 10000U);
  Add(0, 3U, "1", "2", 10000U);

  Add(5, 4U, "1", "2", 1286250U);
  Add(4, 5U, "1", "2", 200000U);
  Add(3, 6U, "1", "2", 40000U);
  Add(2, 7U, "1", "2", 8000U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(2, vstorage_.base_level());
  // level multiplier should be 3.5
  ASSERT_EQ(vstorage_.level_multiplier(), 5.0);
  ASSERT_EQ(40000U, vstorage_.MaxBytesForLevel(2));
  ASSERT_EQ(51450U, vstorage_.MaxBytesForLevel(3));
  ASSERT_EQ(257250U, vstorage_.MaxBytesForLevel(4));

  vstorage_.ComputeCompactionScore(ioptions_, mutable_cf_options_,
                                   /*full_history_ts_low=*/"");
  // Only L0 hits compaction.
  ASSERT_EQ(vstorage_.CompactionScoreLevel(0), 0);
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamicWithLargeL0Case2) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 10000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;
  mutable_cf_options_.level0_file_num_compaction_trigger = 4;

  Add(0, 11U, "1", "2", 10000U);
  Add(0, 12U, "1", "2", 10000U);
  Add(0, 13U, "1", "2", 10000U);

  // Level size should be around 10,000, 10,290, 51,450, 257,250
  Add(5, 4U, "1", "2", 1286250U);
  Add(4, 5U, "1", "2", 258000U);  // unadjusted score 1.003
  Add(3, 6U, "1", "2", 53000U);   // unadjusted score 1.03
  Add(2, 7U, "1", "2", 20000U);   // unadjusted score 1.94

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(1, vstorage_.base_level());
  ASSERT_EQ(10000U, vstorage_.MaxBytesForLevel(1));
  ASSERT_EQ(10290U, vstorage_.MaxBytesForLevel(2));
  ASSERT_EQ(51450U, vstorage_.MaxBytesForLevel(3));
  ASSERT_EQ(257250U, vstorage_.MaxBytesForLevel(4));

  vstorage_.ComputeCompactionScore(ioptions_, mutable_cf_options_,
                                   /*full_history_ts_low=*/"");
  // Although L2 and l3 have higher unadjusted compaction score, considering
  // a relatively large L0 being compacted down soon, L4 is picked up for
  // compaction.
  // L0 is still picked up for oversizing.
  ASSERT_EQ(0, vstorage_.CompactionScoreLevel(0));
  ASSERT_EQ(4, vstorage_.CompactionScoreLevel(1));
}

TEST_F(VersionStorageInfoTest, MaxBytesForLevelDynamicWithLargeL0Case3) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 20000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 5;
  mutable_cf_options_.level0_file_num_compaction_trigger = 5;

  Add(0, 11U, "1", "2", 2500U);
  Add(0, 12U, "1", "2", 2500U);
  Add(0, 13U, "1", "2", 2500U);
  Add(0, 14U, "1", "2", 2500U);

  // Level size should be around 20,000, 53000, 258000
  Add(5, 4U, "1", "2", 1286250U);
  Add(4, 5U, "1", "2", 260000U);  // Unadjusted score 1.01, adjusted about 4.3
  Add(3, 6U, "1", "2", 85000U);   // Unadjusted score 1.42, adjusted about 11.6
  Add(2, 7U, "1", "2", 30000);    // Unadjusted score 1.5, adjusted about 10.0

  UpdateVersionStorageInfo();

  ASSERT_EQ(0, logger_->log_count);
  ASSERT_EQ(2, vstorage_.base_level());
  ASSERT_EQ(20000U, vstorage_.MaxBytesForLevel(2));

  vstorage_.ComputeCompactionScore(ioptions_, mutable_cf_options_,
                                   /*full_history_ts_low=*/"");
  // Although L2 has higher unadjusted compaction score, considering
  // a relatively large L0 being compacted down soon, L3 is picked up for
  // compaction.

  ASSERT_EQ(3, vstorage_.CompactionScoreLevel(0));
  ASSERT_EQ(2, vstorage_.CompactionScoreLevel(1));
  ASSERT_EQ(4, vstorage_.CompactionScoreLevel(2));
}

TEST_F(VersionStorageInfoTest, DrainUnnecessaryLevel) {
  ioptions_.level_compaction_dynamic_level_bytes = true;
  mutable_cf_options_.max_bytes_for_level_base = 1000;
  mutable_cf_options_.max_bytes_for_level_multiplier = 10;

  // Create a few unnecessary levels.
  // See if score is calculated correctly.
  Add(5, 1U, "1", "2", 2000U);  // target size 1010000
  Add(4, 2U, "1", "2", 200U);   // target size 101000
  // Unnecessary levels
  Add(3, 3U, "1", "2", 100U);  // target size 10100
  // Level 2: target size 1010
  Add(1, 4U, "1", "2",
      10U);  // target size 1000 = max(base_bytes_min + 1, base_bytes_max)

  UpdateVersionStorageInfo();

  ASSERT_EQ(1, vstorage_.base_level());
  ASSERT_EQ(1000, vstorage_.MaxBytesForLevel(1));
  ASSERT_EQ(10100, vstorage_.MaxBytesForLevel(3));
  vstorage_.ComputeCompactionScore(ioptions_, mutable_cf_options_,
                                   /*full_history_ts_low=*/"");

  // Tests that levels 1 and 3 are eligible for compaction.
  // Levels 1 and 3 are much smaller than target size,
  // so size does not contribute to a high compaction score.
  ASSERT_EQ(1, vstorage_.CompactionScoreLevel(0));
  ASSERT_GT(vstorage_.CompactionScore(0), 10);
  ASSERT_EQ(3, vstorage_.CompactionScoreLevel(1));
  ASSERT_GT(vstorage_.CompactionScore(1), 10);
}

TEST_F(VersionStorageInfoTest, EstimateLiveDataSize) {
  // Test whether the overlaps are detected as expected
  Add(1, 1U, "4", "7", 1U);  // Perfect overlap with last level
  Add(2, 2U, "3", "5", 1U);  // Partial overlap with last level
  Add(2, 3U, "6", "8", 1U);  // Partial overlap with last level
  Add(3, 4U, "1", "9", 1U);  // Contains range of last level
  Add(4, 5U, "4", "5", 1U);  // Inside range of last level
  Add(4, 6U, "6", "7", 1U);  // Inside range of last level
  Add(5, 7U, "4", "7", 10U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(10U, vstorage_.EstimateLiveDataSize());
}

TEST_F(VersionStorageInfoTest, EstimateLiveDataSize2) {
  Add(0, 1U, "9", "9", 1U);  // Level 0 is not ordered
  Add(0, 2U, "5", "6", 1U);  // Ignored because of [5,6] in l1
  Add(1, 3U, "1", "2", 1U);  // Ignored because of [2,3] in l2
  Add(1, 4U, "3", "4", 1U);  // Ignored because of [2,3] in l2
  Add(1, 5U, "5", "6", 1U);
  Add(2, 6U, "2", "3", 1U);
  Add(3, 7U, "7", "8", 1U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(4U, vstorage_.EstimateLiveDataSize());
}

TEST_F(VersionStorageInfoTest, SingleLevelBottommostData) {
  // In case of a single level, the oldest L0 file is bottommost. This could be
  // improved in case the L0 files cover disjoint key-ranges.
  Add(0 /* level */, 1U /* file_number */, "A" /* smallest */,
      "Z" /* largest */, 1U /* file_size */);
  Add(0 /* level */, 2U /* file_number */, "A" /* smallest */,
      "Z" /* largest */, 1U /* file_size */);
  Add(0 /* level */, 3U /* file_number */, "0" /* smallest */,
      "9" /* largest */, 1U /* file_size */);

  UpdateVersionStorageInfo();

  ASSERT_EQ(1, vstorage_.BottommostFiles().size());
  ASSERT_EQ(0, vstorage_.BottommostFiles()[0].first);
  ASSERT_EQ(3U, vstorage_.BottommostFiles()[0].second->fd.GetNumber());
}

TEST_F(VersionStorageInfoTest, MultiLevelBottommostData) {
  // In case of multiple levels, the oldest file for a key-range from each L1+
  // level is bottommost. This could be improved in case an L0 file contains the
  // oldest data for some range of keys.
  Add(0 /* level */, 1U /* file_number */, "A" /* smallest */,
      "Z" /* largest */, 1U /* file_size */);
  Add(0 /* level */, 2U /* file_number */, "0" /* smallest */,
      "9" /* largest */, 1U /* file_size */);
  Add(1 /* level */, 3U /* file_number */, "A" /* smallest */,
      "D" /* largest */, 1U /* file_size */);
  Add(2 /* level */, 4U /* file_number */, "E" /* smallest */,
      "H" /* largest */, 1U /* file_size */);
  Add(2 /* level */, 5U /* file_number */, "I" /* smallest */,
      "L" /* largest */, 1U /* file_size */);

  UpdateVersionStorageInfo();

  autovector<std::pair<int, FileMetaData*>> bottommost_files =
      vstorage_.BottommostFiles();
  std::sort(bottommost_files.begin(), bottommost_files.end(),
            [](const std::pair<int, FileMetaData*>& lhs,
               const std::pair<int, FileMetaData*>& rhs) {
              assert(lhs.second);
              assert(rhs.second);
              return lhs.second->fd.GetNumber() < rhs.second->fd.GetNumber();
            });
  ASSERT_EQ(3, bottommost_files.size());
  ASSERT_EQ(3U, bottommost_files[0].second->fd.GetNumber());
  ASSERT_EQ(4U, bottommost_files[1].second->fd.GetNumber());
  ASSERT_EQ(5U, bottommost_files[2].second->fd.GetNumber());
}

TEST_F(VersionStorageInfoTest, GetOverlappingInputs) {
  // Two files that overlap at the range deletion tombstone sentinel.
  Add(1, 1U, {"a", 0, kTypeValue},
      {"b", kMaxSequenceNumber, kTypeRangeDeletion}, 1);
  Add(1, 2U, {"b", 0, kTypeValue}, {"c", 0, kTypeValue}, 1);
  // Two files that overlap at the same user key.
  Add(1, 3U, {"d", 0, kTypeValue}, {"e", kMaxSequenceNumber, kTypeValue}, 1);
  Add(1, 4U, {"e", 0, kTypeValue}, {"f", 0, kTypeValue}, 1);
  // Two files that do not overlap.
  Add(1, 5U, {"g", 0, kTypeValue}, {"h", 0, kTypeValue}, 1);
  Add(1, 6U, {"i", 0, kTypeValue}, {"j", 0, kTypeValue}, 1);

  UpdateVersionStorageInfo();

  ASSERT_EQ("1,2",
            GetOverlappingFiles(1, {"a", 0, kTypeValue}, {"b", 0, kTypeValue}));
  ASSERT_EQ("1",
            GetOverlappingFiles(1, {"a", 0, kTypeValue},
                                {"b", kMaxSequenceNumber, kTypeRangeDeletion}));
  ASSERT_EQ("2", GetOverlappingFiles(1, {"b", kMaxSequenceNumber, kTypeValue},
                                     {"c", 0, kTypeValue}));
  ASSERT_EQ("3,4",
            GetOverlappingFiles(1, {"d", 0, kTypeValue}, {"e", 0, kTypeValue}));
  ASSERT_EQ("3",
            GetOverlappingFiles(1, {"d", 0, kTypeValue},
                                {"e", kMaxSequenceNumber, kTypeRangeDeletion}));
  ASSERT_EQ("3,4", GetOverlappingFiles(1, {"e", kMaxSequenceNumber, kTypeValue},
                                       {"f", 0, kTypeValue}));
  ASSERT_EQ("3,4",
            GetOverlappingFiles(1, {"e", 0, kTypeValue}, {"f", 0, kTypeValue}));
  ASSERT_EQ("5",
            GetOverlappingFiles(1, {"g", 0, kTypeValue}, {"h", 0, kTypeValue}));
  ASSERT_EQ("6",
            GetOverlappingFiles(1, {"i", 0, kTypeValue}, {"j", 0, kTypeValue}));
}

TEST_F(VersionStorageInfoTest, FileLocationAndMetaDataByNumber) {
  Add(0, 11U, "1", "2", 5000U);
  Add(0, 12U, "1", "2", 5000U);

  Add(2, 7U, "1", "2", 8000U);

  UpdateVersionStorageInfo();

  ASSERT_EQ(vstorage_.GetFileLocation(11U),
            VersionStorageInfo::FileLocation(0, 0));
  ASSERT_NE(vstorage_.GetFileMetaDataByNumber(11U), nullptr);

  ASSERT_EQ(vstorage_.GetFileLocation(12U),
            VersionStorageInfo::FileLocation(0, 1));
  ASSERT_NE(vstorage_.GetFileMetaDataByNumber(12U), nullptr);

  ASSERT_EQ(vstorage_.GetFileLocation(7U),
            VersionStorageInfo::FileLocation(2, 0));
  ASSERT_NE(vstorage_.GetFileMetaDataByNumber(7U), nullptr);

  ASSERT_FALSE(vstorage_.GetFileLocation(999U).IsValid());
  ASSERT_EQ(vstorage_.GetFileMetaDataByNumber(999U), nullptr);
}

TEST_F(VersionStorageInfoTest, ForcedBlobGCEmpty) {
  // No SST or blob files in VersionStorageInfo
  UpdateVersionStorageInfo();

  constexpr double age_cutoff = 0.5;
  constexpr double force_threshold = 0.75;
  vstorage_.ComputeFilesMarkedForForcedBlobGC(
      age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

  ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
}

TEST_F(VersionStorageInfoTest, ForcedBlobGCUnlinkedIndirectOriginIsOldest) {
  // Indirect origin #10 was relocated, so no SST links it, but it stays in the
  // Version until its blob file retirement record. Normal blob file #11 is
  // linked by SST #1. Nothing is marked: with enable_blob_indirection on, the
  // oldest file is an indirect origin, and with it off, #10 has no SST to
  // compact.
  vstorage_.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  constexpr int level = 0;
  constexpr uint64_t sst = 1;
  constexpr uint64_t indirect_origin = 10;
  constexpr uint64_t legacy_blob = 11;

  Add(level, sst, "bar", "foo", /*file_size=*/1000, legacy_blob);
  AddBlob(indirect_origin, /*total_blob_count=*/10, /*total_blob_bytes=*/1000,
          BlobFileMetaData::LinkedSsts{}, /*garbage_blob_count=*/9,
          /*garbage_blob_bytes=*/900, /*is_indirect_origin=*/true);
  AddBlob(legacy_blob, /*total_blob_count=*/10, /*total_blob_bytes=*/1000,
          BlobFileMetaData::LinkedSsts{sst}, /*garbage_blob_count=*/9,
          /*garbage_blob_bytes=*/900);
  UpdateVersionStorageInfo();

  constexpr double age_cutoff = 1.0;
  constexpr double force_threshold = 0.5;
  for (const bool enable_blob_indirection : {false, true}) {
    SCOPED_TRACE(enable_blob_indirection);
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true,
        enable_blob_indirection);
    ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
  }
}

TEST_F(VersionStorageInfoTest, ForcedBlobGCLinkedIndirectOriginIsOldest) {
  // Indirect origin #10 still holds its values, so SST #1 links it.
  vstorage_.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  constexpr int level = 0;
  constexpr uint64_t sst = 1;
  constexpr uint64_t indirect_origin = 10;

  Add(level, sst, "bar", "foo", /*file_size=*/1000, indirect_origin);
  AddBlob(indirect_origin, /*total_blob_count=*/10, /*total_blob_bytes=*/1000,
          BlobFileMetaData::LinkedSsts{sst}, /*garbage_blob_count=*/9,
          /*garbage_blob_bytes=*/900, /*is_indirect_origin=*/true);
  UpdateVersionStorageInfo();

  constexpr double age_cutoff = 1.0;
  constexpr double force_threshold = 0.5;

  // With enable_blob_indirection off, compaction rewrites the values of #10
  // into new normal blob files, so compacting SST #1 frees #10.
  vstorage_.ComputeFilesMarkedForForcedBlobGC(
      age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true,
      /*enable_blob_indirection=*/false);
  const auto& marked = vstorage_.FilesMarkedForForcedBlobGC();
  ASSERT_EQ(marked.size(), 1);
  ASSERT_EQ(marked[0], std::make_pair(level, vstorage_.LevelFiles(level)[0]));

  // With enable_blob_indirection on, compaction keeps the references to #10 as
  // they are, so compacting SST #1 cannot free #10.
  vstorage_.ComputeFilesMarkedForForcedBlobGC(
      age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true,
      /*enable_blob_indirection=*/true);
  ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
}

TEST_F(VersionStorageInfoTest, ForcedBlobGCSingleBatch) {
  // Test the edge case when all blob files are part of the oldest batch.
  // We have one L0 SST file #1, and four blob files #10, #11, #12, and #13.
  // The oldest blob file used by SST #1 is blob file #10.

  constexpr int level = 0;

  constexpr uint64_t sst = 1;

  constexpr uint64_t first_blob = 10;
  constexpr uint64_t second_blob = 11;
  constexpr uint64_t third_blob = 12;
  constexpr uint64_t fourth_blob = 13;

  {
    constexpr char smallest[] = "bar1";
    constexpr char largest[] = "foo1";
    constexpr uint64_t file_size = 1000;

    Add(level, sst, smallest, largest, file_size, first_blob);
  }

  {
    constexpr uint64_t total_blob_count = 10;
    constexpr uint64_t total_blob_bytes = 100000;
    constexpr uint64_t garbage_blob_count = 2;
    constexpr uint64_t garbage_blob_bytes = 15000;

    AddBlob(first_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{sst}, garbage_blob_count,
            garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 4;
    constexpr uint64_t total_blob_bytes = 400000;
    constexpr uint64_t garbage_blob_count = 3;
    constexpr uint64_t garbage_blob_bytes = 235000;

    AddBlob(second_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{}, garbage_blob_count,
            garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 20;
    constexpr uint64_t total_blob_bytes = 1000000;
    constexpr uint64_t garbage_blob_count = 8;
    constexpr uint64_t garbage_blob_bytes = 400000;

    AddBlob(third_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{}, garbage_blob_count,
            garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 128;
    constexpr uint64_t total_blob_bytes = 1000000;
    constexpr uint64_t garbage_blob_count = 67;
    constexpr uint64_t garbage_blob_bytes = 600000;

    AddBlob(fourth_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{}, garbage_blob_count,
            garbage_blob_bytes);
  }

  UpdateVersionStorageInfo();

  assert(vstorage_.num_levels() > 0);
  const auto& level_files = vstorage_.LevelFiles(level);

  assert(level_files.size() == 1);
  assert(level_files[0] && level_files[0]->fd.GetNumber() == sst);

  // No blob files eligible for GC due to the age cutoff

  {
    constexpr double age_cutoff = 0.1;
    constexpr double force_threshold = 0.0;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
  }

  // Overall garbage ratio of eligible files is below threshold

  {
    constexpr double age_cutoff = 1.0;
    constexpr double force_threshold = 0.6;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
  }

  // Overall garbage ratio of eligible files meets threshold

  {
    constexpr double age_cutoff = 1.0;
    constexpr double force_threshold = 0.5;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    auto ssts_to_be_compacted = vstorage_.FilesMarkedForForcedBlobGC();
    ASSERT_EQ(ssts_to_be_compacted.size(), 1);

    const autovector<std::pair<int, FileMetaData*>>
        expected_ssts_to_be_compacted{{level, level_files[0]}};

    ASSERT_EQ(ssts_to_be_compacted[0], expected_ssts_to_be_compacted[0]);
  }
}

TEST_F(VersionStorageInfoTest, ForcedBlobGCMultipleBatches) {
  // Add three L0 SSTs (1, 2, and 3) and four blob files (10, 11, 12, and 13).
  // The first two SSTs have the same oldest blob file, namely, the very oldest
  // one (10), while the third SST's oldest blob file reference points to the
  // third blob file (12). Thus, the oldest batch of blob files contains the
  // first two blob files 10 and 11, and assuming they are eligible for GC based
  // on the age cutoff, compacting away the SSTs 1 and 2 will eliminate them.

  constexpr int level = 0;

  constexpr uint64_t first_sst = 1;
  constexpr uint64_t second_sst = 2;
  constexpr uint64_t third_sst = 3;

  constexpr uint64_t first_blob = 10;
  constexpr uint64_t second_blob = 11;
  constexpr uint64_t third_blob = 12;
  constexpr uint64_t fourth_blob = 13;

  {
    constexpr char smallest[] = "bar1";
    constexpr char largest[] = "foo1";
    constexpr uint64_t file_size = 1000;

    Add(level, first_sst, smallest, largest, file_size, first_blob);
  }

  {
    constexpr char smallest[] = "bar2";
    constexpr char largest[] = "foo2";
    constexpr uint64_t file_size = 2000;

    Add(level, second_sst, smallest, largest, file_size, first_blob);
  }

  {
    constexpr char smallest[] = "bar3";
    constexpr char largest[] = "foo3";
    constexpr uint64_t file_size = 3000;

    Add(level, third_sst, smallest, largest, file_size, third_blob);
  }

  {
    constexpr uint64_t total_blob_count = 10;
    constexpr uint64_t total_blob_bytes = 100000;
    constexpr uint64_t garbage_blob_count = 2;
    constexpr uint64_t garbage_blob_bytes = 15000;

    AddBlob(first_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{first_sst, second_sst},
            garbage_blob_count, garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 4;
    constexpr uint64_t total_blob_bytes = 400000;
    constexpr uint64_t garbage_blob_count = 3;
    constexpr uint64_t garbage_blob_bytes = 235000;

    AddBlob(second_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{}, garbage_blob_count,
            garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 20;
    constexpr uint64_t total_blob_bytes = 1000000;
    constexpr uint64_t garbage_blob_count = 8;
    constexpr uint64_t garbage_blob_bytes = 123456;

    AddBlob(third_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{third_sst}, garbage_blob_count,
            garbage_blob_bytes);
  }

  {
    constexpr uint64_t total_blob_count = 128;
    constexpr uint64_t total_blob_bytes = 789012345;
    constexpr uint64_t garbage_blob_count = 67;
    constexpr uint64_t garbage_blob_bytes = 88888888;

    AddBlob(fourth_blob, total_blob_count, total_blob_bytes,
            BlobFileMetaData::LinkedSsts{}, garbage_blob_count,
            garbage_blob_bytes);
  }

  UpdateVersionStorageInfo();

  assert(vstorage_.num_levels() > 0);
  const auto& level_files = vstorage_.LevelFiles(level);

  assert(level_files.size() == 3);
  assert(level_files[0] && level_files[0]->fd.GetNumber() == first_sst);
  assert(level_files[1] && level_files[1]->fd.GetNumber() == second_sst);
  assert(level_files[2] && level_files[2]->fd.GetNumber() == third_sst);

  // No blob files eligible for GC due to the age cutoff

  {
    constexpr double age_cutoff = 0.1;
    constexpr double force_threshold = 0.0;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
  }

  // Overall garbage ratio of eligible files is below threshold

  {
    constexpr double age_cutoff = 0.5;
    constexpr double force_threshold = 0.6;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    ASSERT_TRUE(vstorage_.FilesMarkedForForcedBlobGC().empty());
  }

  // Overall garbage ratio of eligible files meets threshold

  {
    constexpr double age_cutoff = 0.5;
    constexpr double force_threshold = 0.5;
    vstorage_.ComputeFilesMarkedForForcedBlobGC(
        age_cutoff, force_threshold, /*enable_blob_garbage_collection=*/true);

    auto ssts_to_be_compacted = vstorage_.FilesMarkedForForcedBlobGC();
    ASSERT_EQ(ssts_to_be_compacted.size(), 2);

    std::sort(ssts_to_be_compacted.begin(), ssts_to_be_compacted.end(),
              [](const std::pair<int, FileMetaData*>& lhs,
                 const std::pair<int, FileMetaData*>& rhs) {
                assert(lhs.second);
                assert(rhs.second);
                return lhs.second->fd.GetNumber() < rhs.second->fd.GetNumber();
              });

    const autovector<std::pair<int, FileMetaData*>>
        expected_ssts_to_be_compacted{{level, level_files[0]},
                                      {level, level_files[1]}};

    ASSERT_EQ(ssts_to_be_compacted[0], expected_ssts_to_be_compacted[0]);
    ASSERT_EQ(ssts_to_be_compacted[1], expected_ssts_to_be_compacted[1]);
  }
}

class VersionStorageInfoTimestampTest : public VersionStorageInfoTestBase {
 public:
  VersionStorageInfoTimestampTest()
      : VersionStorageInfoTestBase(test::BytewiseComparatorWithU64TsWrapper()) {
  }
  ~VersionStorageInfoTimestampTest() override = default;
  std::string Timestamp(uint64_t ts) const {
    std::string ret;
    PutFixed64(&ret, ts);
    return ret;
  }
  std::string PackUserKeyAndTimestamp(const Slice& ukey, uint64_t ts) const {
    std::string ret;
    ret.assign(ukey.data(), ukey.size());
    PutFixed64(&ret, ts);
    return ret;
  }
};

TEST_F(VersionStorageInfoTimestampTest, GetOverlappingInputs) {
  Add(/*level=*/1, /*file_number=*/1, /*smallest=*/
      {PackUserKeyAndTimestamp("a", /*ts=*/9), /*s=*/0, kTypeValue},
      /*largest=*/
      {PackUserKeyAndTimestamp("a", /*ts=*/8), /*s=*/0, kTypeValue},
      /*file_size=*/100);
  Add(/*level=*/1, /*file_number=*/2, /*smallest=*/
      {PackUserKeyAndTimestamp("a", /*ts=*/5), /*s=*/0, kTypeValue},
      /*largest=*/
      {PackUserKeyAndTimestamp("b", /*ts=*/10), /*s=*/0, kTypeValue},
      /*file_size=*/100);
  Add(/*level=*/1, /*file_number=*/3, /*smallest=*/
      {PackUserKeyAndTimestamp("c", /*ts=*/12), /*s=*/0, kTypeValue},
      /*largest=*/
      {PackUserKeyAndTimestamp("d", /*ts=*/1), /*s=*/0, kTypeValue},
      /*file_size=*/100);

  UpdateVersionStorageInfo();

  ASSERT_EQ(
      "1,2",
      GetOverlappingFiles(
          /*level=*/1,
          {PackUserKeyAndTimestamp("a", /*ts=*/12), /*s=*/0, kTypeValue},
          {PackUserKeyAndTimestamp("a", /*ts=*/11), /*s=*/0, kTypeValue}));
  ASSERT_EQ("3",
            GetOverlappingFiles(
                /*level=*/1,
                {PackUserKeyAndTimestamp("c", /*ts=*/15), /*s=*/0, kTypeValue},
                {PackUserKeyAndTimestamp("c", /*ts=*/2), /*s=*/0, kTypeValue}));
}

class FindLevelFileTest : public testing::Test {
 public:
  LevelFilesBrief file_level_;
  bool disjoint_sorted_files_;
  Arena arena_;

  FindLevelFileTest() : disjoint_sorted_files_(true) {}

  ~FindLevelFileTest() override = default;

  void LevelFileInit(size_t num = 0) {
    char* mem = arena_.AllocateAligned(num * sizeof(FdWithKeyRange));
    file_level_.files = new (mem) FdWithKeyRange[num];
    file_level_.num_files = 0;
  }

  void Add(const char* smallest, const char* largest,
           SequenceNumber smallest_seq = 100,
           SequenceNumber largest_seq = 100) {
    InternalKey smallest_key = InternalKey(smallest, smallest_seq, kTypeValue);
    InternalKey largest_key = InternalKey(largest, largest_seq, kTypeValue);

    Slice smallest_slice = smallest_key.Encode();
    Slice largest_slice = largest_key.Encode();

    char* mem =
        arena_.AllocateAligned(smallest_slice.size() + largest_slice.size());
    memcpy(mem, smallest_slice.data(), smallest_slice.size());
    memcpy(mem + smallest_slice.size(), largest_slice.data(),
           largest_slice.size());

    // add to file_level_
    size_t num = file_level_.num_files;
    auto& file = file_level_.files[num];
    file.fd = FileDescriptor(num + 1, 0, 0);
    file.smallest_key = Slice(mem, smallest_slice.size());
    file.largest_key = Slice(mem + smallest_slice.size(), largest_slice.size());
    file_level_.num_files++;
  }

  int Find(const char* key) {
    InternalKey target(key, 100, kTypeValue);
    InternalKeyComparator cmp(BytewiseComparator());
    return FindFile(cmp, file_level_, target.Encode());
  }

  bool Overlaps(const char* smallest, const char* largest) {
    InternalKeyComparator cmp(BytewiseComparator());
    Slice s(smallest != nullptr ? smallest : "");
    Slice l(largest != nullptr ? largest : "");
    return SomeFileOverlapsRange(cmp, disjoint_sorted_files_, file_level_,
                                 (smallest != nullptr ? &s : nullptr),
                                 (largest != nullptr ? &l : nullptr));
  }
};

TEST_F(FindLevelFileTest, LevelEmpty) {
  LevelFileInit(0);

  ASSERT_EQ(0, Find("foo"));
  ASSERT_TRUE(!Overlaps("a", "z"));
  ASSERT_TRUE(!Overlaps(nullptr, "z"));
  ASSERT_TRUE(!Overlaps("a", nullptr));
  ASSERT_TRUE(!Overlaps(nullptr, nullptr));
}

TEST_F(FindLevelFileTest, LevelSingle) {
  LevelFileInit(1);

  Add("p", "q");
  ASSERT_EQ(0, Find("a"));
  ASSERT_EQ(0, Find("p"));
  ASSERT_EQ(0, Find("p1"));
  ASSERT_EQ(0, Find("q"));
  ASSERT_EQ(1, Find("q1"));
  ASSERT_EQ(1, Find("z"));

  ASSERT_TRUE(!Overlaps("a", "b"));
  ASSERT_TRUE(!Overlaps("z1", "z2"));
  ASSERT_TRUE(Overlaps("a", "p"));
  ASSERT_TRUE(Overlaps("a", "q"));
  ASSERT_TRUE(Overlaps("a", "z"));
  ASSERT_TRUE(Overlaps("p", "p1"));
  ASSERT_TRUE(Overlaps("p", "q"));
  ASSERT_TRUE(Overlaps("p", "z"));
  ASSERT_TRUE(Overlaps("p1", "p2"));
  ASSERT_TRUE(Overlaps("p1", "z"));
  ASSERT_TRUE(Overlaps("q", "q"));
  ASSERT_TRUE(Overlaps("q", "q1"));

  ASSERT_TRUE(!Overlaps(nullptr, "j"));
  ASSERT_TRUE(!Overlaps("r", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, "p"));
  ASSERT_TRUE(Overlaps(nullptr, "p1"));
  ASSERT_TRUE(Overlaps("q", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, nullptr));
}

TEST_F(FindLevelFileTest, LevelMultiple) {
  LevelFileInit(4);

  Add("150", "200");
  Add("200", "250");
  Add("300", "350");
  Add("400", "450");
  ASSERT_EQ(0, Find("100"));
  ASSERT_EQ(0, Find("150"));
  ASSERT_EQ(0, Find("151"));
  ASSERT_EQ(0, Find("199"));
  ASSERT_EQ(0, Find("200"));
  ASSERT_EQ(1, Find("201"));
  ASSERT_EQ(1, Find("249"));
  ASSERT_EQ(1, Find("250"));
  ASSERT_EQ(2, Find("251"));
  ASSERT_EQ(2, Find("299"));
  ASSERT_EQ(2, Find("300"));
  ASSERT_EQ(2, Find("349"));
  ASSERT_EQ(2, Find("350"));
  ASSERT_EQ(3, Find("351"));
  ASSERT_EQ(3, Find("400"));
  ASSERT_EQ(3, Find("450"));
  ASSERT_EQ(4, Find("451"));

  ASSERT_TRUE(!Overlaps("100", "149"));
  ASSERT_TRUE(!Overlaps("251", "299"));
  ASSERT_TRUE(!Overlaps("451", "500"));
  ASSERT_TRUE(!Overlaps("351", "399"));

  ASSERT_TRUE(Overlaps("100", "150"));
  ASSERT_TRUE(Overlaps("100", "200"));
  ASSERT_TRUE(Overlaps("100", "300"));
  ASSERT_TRUE(Overlaps("100", "400"));
  ASSERT_TRUE(Overlaps("100", "500"));
  ASSERT_TRUE(Overlaps("375", "400"));
  ASSERT_TRUE(Overlaps("450", "450"));
  ASSERT_TRUE(Overlaps("450", "500"));
}

TEST_F(FindLevelFileTest, LevelMultipleNullBoundaries) {
  LevelFileInit(4);

  Add("150", "200");
  Add("200", "250");
  Add("300", "350");
  Add("400", "450");
  ASSERT_TRUE(!Overlaps(nullptr, "149"));
  ASSERT_TRUE(!Overlaps("451", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, nullptr));
  ASSERT_TRUE(Overlaps(nullptr, "150"));
  ASSERT_TRUE(Overlaps(nullptr, "199"));
  ASSERT_TRUE(Overlaps(nullptr, "200"));
  ASSERT_TRUE(Overlaps(nullptr, "201"));
  ASSERT_TRUE(Overlaps(nullptr, "400"));
  ASSERT_TRUE(Overlaps(nullptr, "800"));
  ASSERT_TRUE(Overlaps("100", nullptr));
  ASSERT_TRUE(Overlaps("200", nullptr));
  ASSERT_TRUE(Overlaps("449", nullptr));
  ASSERT_TRUE(Overlaps("450", nullptr));
}

TEST_F(FindLevelFileTest, LevelOverlapSequenceChecks) {
  LevelFileInit(1);

  Add("200", "200", 5000, 3000);
  ASSERT_TRUE(!Overlaps("199", "199"));
  ASSERT_TRUE(!Overlaps("201", "300"));
  ASSERT_TRUE(Overlaps("200", "200"));
  ASSERT_TRUE(Overlaps("190", "200"));
  ASSERT_TRUE(Overlaps("200", "210"));
}

TEST_F(FindLevelFileTest, LevelOverlappingFiles) {
  LevelFileInit(2);

  Add("150", "600");
  Add("400", "500");
  disjoint_sorted_files_ = false;
  ASSERT_TRUE(!Overlaps("100", "149"));
  ASSERT_TRUE(!Overlaps("601", "700"));
  ASSERT_TRUE(Overlaps("100", "150"));
  ASSERT_TRUE(Overlaps("100", "200"));
  ASSERT_TRUE(Overlaps("100", "300"));
  ASSERT_TRUE(Overlaps("100", "400"));
  ASSERT_TRUE(Overlaps("100", "500"));
  ASSERT_TRUE(Overlaps("375", "400"));
  ASSERT_TRUE(Overlaps("450", "450"));
  ASSERT_TRUE(Overlaps("450", "500"));
  ASSERT_TRUE(Overlaps("450", "700"));
  ASSERT_TRUE(Overlaps("600", "700"));
}

class VersionSetTestBase {
 public:
  const static std::string kColumnFamilyName1;
  const static std::string kColumnFamilyName2;
  const static std::string kColumnFamilyName3;
  const static int kNumColumnFamilies = 4;
  int num_initial_edits_ = 0;

  explicit VersionSetTestBase(const std::string& name)
      : env_(nullptr),
        dbname_(test::PerThreadDBPath(name)),
        options_(),
        imm_db_options_(options_),
        cf_options_(options_),
        immutable_options_(imm_db_options_, cf_options_),
        mutable_cf_options_(cf_options_),
        table_cache_(NewLRUCache(50000, 16)),
        write_buffer_manager_(imm_db_options_.db_write_buffer_size),
        shutting_down_(false),
        table_factory_(std::make_shared<mock::MockTableFactory>()) {
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env_, &env_guard_));
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    if (env_ == Env::Default() && getenv("MEM_ENV")) {
      env_guard_.reset(NewMemEnv(Env::Default()));
      env_ = env_guard_.get();
    }
    EXPECT_NE(nullptr, env_);

    fs_ = env_->GetFileSystem();
    EXPECT_OK(fs_->CreateDirIfMissing(dbname_, IOOptions(), nullptr));

    options_.env = env_;
    imm_db_options_.env = env_;
    imm_db_options_.fs = fs_;
    immutable_options_.env = env_;
    immutable_options_.fs = fs_;
    immutable_options_.clock = env_->GetSystemClock().get();

    cf_options_.table_factory = table_factory_;
    mutable_cf_options_.table_factory = table_factory_;

    versions_ = std::make_shared<VersionSet>(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*read_only=*/false);
    reactive_versions_ = std::make_shared<ReactiveVersionSet>(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*io_tracer=*/nullptr, /*db_id=*/"", /*db_session_id=*/"",
        /*defer_sst_file_opening=*/false);
    imm_db_options_.db_paths.emplace_back(dbname_,
                                          std::numeric_limits<uint64_t>::max());
  }

  virtual ~VersionSetTestBase() {
    if (getenv("KEEP_DB")) {  // NOLINT(concurrency-mt-unsafe)
      fprintf(stdout, "DB is still at %s\n", dbname_.c_str());
    } else {
      Options options;
      options.env = env_;
      EXPECT_OK(DestroyDB(dbname_, options));
    }
  }

 protected:
  virtual void PrepareManifest(
      std::vector<ColumnFamilyDescriptor>* column_families,
      SequenceNumber* last_seqno, std::unique_ptr<log::Writer>* log_writer) {
    assert(column_families != nullptr);
    assert(last_seqno != nullptr);
    assert(log_writer != nullptr);
    ASSERT_OK(
        SetIdentityFile(WriteOptions(), env_, dbname_, Temperature::kUnknown));
    VersionEdit new_db;
    if (imm_db_options_.write_dbid_to_manifest) {
      std::string db_id;
      ASSERT_OK(ReadFileToString(env_, IdentityFileName(dbname_), &db_id));
      // Strip trailing newline if present (old GenerateUniqueId format)
      if (!db_id.empty() && db_id.back() == '\n') {
        db_id.pop_back();
      }
      new_db.SetDBId(db_id);
    }
    new_db.SetLogNumber(0);
    new_db.SetNextFile(2);
    new_db.SetLastSequence(0);

    const std::vector<std::string> cf_names = {
        kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
        kColumnFamilyName3};
    const int kInitialNumOfCfs = static_cast<int>(cf_names.size());
    autovector<VersionEdit> new_cfs;
    uint64_t last_seq = 1;
    uint32_t cf_id = 1;
    for (int i = 1; i != kInitialNumOfCfs; ++i) {
      VersionEdit new_cf;
      new_cf.AddColumnFamily(cf_names[i]);
      new_cf.SetColumnFamily(cf_id++);
      new_cf.SetLogNumber(0);
      new_cf.SetNextFile(2);
      new_cf.SetLastSequence(last_seq++);
      new_cfs.emplace_back(new_cf);
    }
    *last_seqno = last_seq;
    num_initial_edits_ = static_cast<int>(new_cfs.size() + 1);
    std::unique_ptr<WritableFileWriter> file_writer;
    const std::string manifest = DescriptorFileName(dbname_, 1);
    const auto& fs = env_->GetFileSystem();
    Status s = WritableFileWriter::Create(
        fs, manifest, fs->OptimizeForManifestWrite(env_options_), &file_writer,
        nullptr);
    ASSERT_OK(s);
    {
      log_writer->reset(new log::Writer(std::move(file_writer), 0, false));
      std::string record;
      new_db.EncodeTo(&record);
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      for (const auto& e : new_cfs) {
        record.clear();
        e.EncodeTo(&record);
        s = (*log_writer)->AddRecord(WriteOptions(), record);
        ASSERT_OK(s);
      }
    }
    ASSERT_OK(s);

    cf_options_.table_factory = table_factory_;
    for (const auto& cf_name : cf_names) {
      column_families->emplace_back(cf_name, cf_options_);
    }
  }

  struct SstInfo {
    uint64_t file_number;
    std::string column_family;
    std::string key;  // the only key
    int level = 0;
    uint64_t epoch_number;
    bool file_missing = false;
    uint64_t oldest_blob_file_number = kInvalidBlobFileNumber;
    SstInfo(uint64_t file_num, const std::string& cf_name,
            const std::string& _key,
            uint64_t _epoch_number = kUnknownEpochNumber,
            bool _file_missing = false,
            uint64_t _oldest_blob_file_number = kInvalidBlobFileNumber)
        : SstInfo(file_num, cf_name, _key, 0, _epoch_number, _file_missing,
                  _oldest_blob_file_number) {}
    SstInfo(uint64_t file_num, const std::string& cf_name,
            const std::string& _key, int lvl,
            uint64_t _epoch_number = kUnknownEpochNumber,
            bool _file_missing = false,
            uint64_t _oldest_blob_file_number = kInvalidBlobFileNumber)
        : file_number(file_num),
          column_family(cf_name),
          key(_key),
          level(lvl),
          epoch_number(_epoch_number),
          file_missing(_file_missing),
          oldest_blob_file_number(_oldest_blob_file_number) {}
  };

  // Create dummy sst, return their metadata. Note that only file name and size
  // are used.
  void CreateDummyTableFiles(const std::vector<SstInfo>& file_infos,
                             std::vector<FileMetaData>* file_metas) {
    assert(file_metas != nullptr);
    for (const auto& info : file_infos) {
      uint64_t file_num = info.file_number;
      std::string fname = MakeTableFileName(dbname_, file_num);
      std::unique_ptr<FSWritableFile> file;
      Status s = fs_->NewWritableFile(fname, FileOptions(), &file, nullptr);
      ASSERT_OK(s);
      std::unique_ptr<WritableFileWriter> fwriter(new WritableFileWriter(
          std::move(file), fname, FileOptions(), env_->GetSystemClock().get()));
      InternalTblPropCollFactories internal_tbl_prop_coll_factories;

      const ReadOptions read_options;
      const WriteOptions write_options;
      std::unique_ptr<TableBuilder> builder(table_factory_->NewTableBuilder(
          TableBuilderOptions(
              immutable_options_, mutable_cf_options_, read_options,
              write_options, InternalKeyComparator(options_.comparator),
              &internal_tbl_prop_coll_factories, kNoCompression,
              CompressionOptions(),
              TablePropertiesCollectorFactory::Context::kUnknownColumnFamily,
              info.column_family, info.level, kUnknownNewestKeyTime),
          fwriter.get()));
      InternalKey ikey(info.key, 0, ValueType::kTypeValue);
      builder->Add(ikey.Encode(), "value");
      ASSERT_OK(builder->Finish());
      ASSERT_OK(fwriter->Flush(IOOptions()));
      uint64_t file_size = 0;
      s = fs_->GetFileSize(fname, IOOptions(), &file_size, nullptr);
      ASSERT_OK(s);
      ASSERT_NE(0, file_size);
      file_metas->emplace_back(
          file_num, /*file_path_id=*/0, file_size, ikey, ikey, 0, 0, false,
          Temperature::kUnknown, info.oldest_blob_file_number, 0, 0,
          info.epoch_number, kUnknownFileChecksum, kUnknownFileChecksumFuncName,
          kNullUniqueId64x2, 0, 0,
          /* user_defined_timestamps_persisted */ true, /* min timestamp */ "",
          /* max timestamp */ "");
      if (info.file_missing) {
        ASSERT_OK(fs_->DeleteFile(fname, IOOptions(), nullptr));
      }
    }
  }

  void CreateCurrentFile() {
    // Make "CURRENT" file point to the new manifest file.
    ASSERT_OK(SetCurrentFile(WriteOptions(), fs_.get(), dbname_, 1,
                             Temperature::kUnknown,
                             /* dir_contains_current_file */ nullptr));
  }

  // Create DB with 3 column families.
  void NewDB() {
    SequenceNumber last_seqno;
    std::unique_ptr<log::Writer> log_writer;
    PrepareManifest(&column_families_, &last_seqno, &log_writer);
    log_writer.reset();
    CreateCurrentFile();

    EXPECT_OK(versions_->Recover(column_families_, false));
    EXPECT_EQ(column_families_.size(),
              versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  }

  void CloseDB() {
    mutex_.Lock();
    versions_->Close(nullptr, &mutex_).PermitUncheckedError();
    versions_.reset();
    mutex_.Unlock();
  }

  void ReopenDB() {
    versions_ = std::make_shared<VersionSet>(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*read_only=*/false);
    EXPECT_OK(versions_->Recover(column_families_, false));
  }

  void GetManifestPath(std::string* manifest_path) const {
    assert(manifest_path != nullptr);
    uint64_t manifest_file_number = 0;
    Status s = GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                      manifest_path, &manifest_file_number);
    ASSERT_OK(s);
  }

  void VerifyManifest(std::string* manifest_path) const {
    assert(manifest_path != nullptr);
    uint64_t manifest_file_number = 0;
    Status s = GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                      manifest_path, &manifest_file_number);
    ASSERT_OK(s);
    ASSERT_EQ(1, manifest_file_number);
  }

  Status LogAndApplyToDefaultCF(VersionEdit& edit) {
    mutex_.Lock();
    Status s = versions_->LogAndApply(
        versions_->GetColumnFamilySet()->GetDefault(), read_options_,
        write_options_, &edit, &mutex_, nullptr);
    mutex_.Unlock();
    return s;
  }

  Status LogAndApplyToDefaultCF(
      const autovector<std::unique_ptr<VersionEdit>>& edits) {
    autovector<VersionEdit*> vedits;
    for (auto& e : edits) {
      vedits.push_back(e.get());
    }
    mutex_.Lock();
    Status s = versions_->LogAndApply(
        versions_->GetColumnFamilySet()->GetDefault(), read_options_,
        write_options_, vedits, &mutex_, nullptr);
    mutex_.Unlock();
    return s;
  }

  void CreateNewManifest() {
    constexpr FSDirectory* db_directory = nullptr;
    constexpr bool new_descriptor_log = true;
    mutex_.Lock();
    VersionEdit dummy;
    ASSERT_OK(versions_->LogAndApply(
        versions_->GetColumnFamilySet()->GetDefault(), read_options_,
        write_options_, &dummy, &mutex_, db_directory, new_descriptor_log));
    mutex_.Unlock();
  }

  void UseBlockBasedWriterForBlobIndirection(ColumnFamilyData* cfd) {
    // These metadata tests use MockTable readers. Format
    // activation still needs a Block-Based Table writer factory, as it does in
    // production.
    MutableCFOptions mutable_options(cfd->GetLatestMutableCFOptions());
    mutable_options.table_factory.reset(NewBlockBasedTableFactory());
    mutex_.Lock();
    cfd->PublishMutableCFOptions(mutable_options);
    mutex_.Unlock();
  }

  ColumnFamilyData* CreateColumnFamily(const std::string& cf_name,
                                       const ColumnFamilyOptions& cf_options) {
    VersionEdit new_cf;
    new_cf.AddColumnFamily(cf_name);
    uint32_t new_id = versions_->GetColumnFamilySet()->GetNextColumnFamilyID();
    new_cf.SetColumnFamily(new_id);
    new_cf.SetLogNumber(0);
    new_cf.SetComparatorName(cf_options.comparator->Name());
    new_cf.SetPersistUserDefinedTimestamps(
        cf_options.persist_user_defined_timestamps);
    Status s;
    mutex_.Lock();
    s = versions_->LogAndApply(/*column_family_data=*/nullptr, read_options_,
                               write_options_, &new_cf, &mutex_,
                               /*db_directory=*/nullptr,
                               /*new_descriptor_log=*/false, &cf_options);
    mutex_.Unlock();
    EXPECT_OK(s);
    ColumnFamilyData* cfd =
        versions_->GetColumnFamilySet()->GetColumnFamily(cf_name);
    EXPECT_NE(nullptr, cfd);
    return cfd;
  }

  Env* mem_env_ = nullptr;
  Env* env_;
  std::shared_ptr<Env> env_guard_;
  std::shared_ptr<FileSystem> fs_;
  const std::string dbname_;
  EnvOptions env_options_;
  Options options_;
  ImmutableDBOptions imm_db_options_;
  MutableDBOptions mutable_db_options_;
  ColumnFamilyOptions cf_options_;
  ImmutableOptions immutable_options_;
  MutableCFOptions mutable_cf_options_;
  const ReadOptions read_options_;
  const WriteOptions write_options_;

  std::shared_ptr<Cache> table_cache_;
  WriteController write_controller_;
  WriteBufferManager write_buffer_manager_;
  std::shared_ptr<VersionSet> versions_;
  std::shared_ptr<ReactiveVersionSet> reactive_versions_;
  InstrumentedMutex mutex_;
  std::atomic<bool> shutting_down_;
  std::shared_ptr<TableFactory> table_factory_;
  std::vector<ColumnFamilyDescriptor> column_families_;
};

const std::string VersionSetTestBase::kColumnFamilyName1 = "alice";
const std::string VersionSetTestBase::kColumnFamilyName2 = "bob";
const std::string VersionSetTestBase::kColumnFamilyName3 = "charles";

class VersionSetTest : public VersionSetTestBase, public testing::Test {
 public:
  VersionSetTest() : VersionSetTestBase("version_set_test") {}
};

// A secondary's ReactiveVersionSet must never write a MANIFEST record. The
// column family add path calls LogAndApplyImpl() directly, past the
// LogAndApply() override, so ReactiveVersionSet overrides the add path too. A
// column family add on a ReactiveVersionSet returns NotSupported, adds no
// column family and leaves CURRENT unchanged.
TEST_F(VersionSetTest, ReactiveVersionSetRejectsColumnFamilyAdd) {
  NewDB();
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  std::string current_before;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_before));

  VersionEdit new_cf;
  new_cf.AddColumnFamily("new_cf");
  new_cf.SetColumnFamily(
      reactive_versions_->GetColumnFamilySet()->GetNextColumnFamilyID());
  new_cf.SetLogNumber(0);
  new_cf.SetComparatorName(cf_options_.comparator->Name());
  // VersionEdit::EncodeTo() asserts that an edit with a comparator name also
  // sets this field.
  new_cf.SetPersistUserDefinedTimestamps(true);
  // The override is private in ReactiveVersionSet, so the test calls it
  // through the VersionSet interface, as DBImpl does.
  VersionSet* versions = reactive_versions_.get();
  mutex_.Lock();
  Status s = versions->LogAndApplyColumnFamilyAddWithSanitizedOptions(
      read_options_, write_options_, &new_cf, &mutex_,
      /*dir_contains_current_file=*/nullptr, cf_options_);
  mutex_.Unlock();

  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_EQ(nullptr, reactive_versions_->GetColumnFamilySet()->GetColumnFamily(
                         "new_cf"));
  std::string current_after;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_after));
  ASSERT_EQ(current_before, current_after);
}

TEST_F(VersionSetTest, SameColumnFamilyGroupCommit) {
  NewDB();
  const int kGroupSize = 5;
  const ReadOptions read_options;
  const WriteOptions write_options;

  autovector<VersionEdit> edits;
  for (int i = 0; i != kGroupSize; ++i) {
    edits.emplace_back(VersionEdit());
  }
  autovector<ColumnFamilyData*> cfds;
  autovector<autovector<VersionEdit*>> edit_lists;
  for (int i = 0; i != kGroupSize; ++i) {
    cfds.emplace_back(versions_->GetColumnFamilySet()->GetDefault());
    autovector<VersionEdit*> edit_list;
    edit_list.emplace_back(&edits[i]);
    edit_lists.emplace_back(edit_list);
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  int reuse_count = 0;
  int consistency_checks = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:SameColumnFamily", [&](void* arg) {
        uint32_t* cf_id = static_cast<uint32_t*>(arg);
        EXPECT_EQ(0u, *cf_id);
        EXPECT_EQ(1, consistency_checks);
        ++reuse_count;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn",
      [&](void*) { ++consistency_checks; });
  SyncPoint::GetInstance()->EnableProcessing();
  mutex_.Lock();
  Status s = versions_->LogAndApply(cfds, read_options, write_options,
                                    edit_lists, &mutex_, nullptr);
  mutex_.Unlock();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(s);
  EXPECT_EQ(kGroupSize - 1, reuse_count);
  // One check of the base and two of the destination (before and after build).
  EXPECT_EQ(3, consistency_checks);
}

// LogAndApplyWithUnlockedApply() applies the edit without the DB mutex. The
// test checks that the DB mutex is free during the apply, that pre_cb runs
// once (before the apply, not again after it), and that the new Version is
// installed.
TEST_F(VersionSetTest, UnlockedApplyRunsPreconditionOnce) {
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);
  const uint64_t original_version_number = cfd->current()->GetVersionNumber();

  int precondition_checks = 0;
  int unlocked_applies = 0;
  int checks_at_unlocked_apply = -1;
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  sync_point->SetCallBack("VersionSet::LogAndApplyHelper:ApplyUnlocked",
                          [&](void*) {
                            ASSERT_TRUE(mutex_.TryLock());
                            mutex_.Unlock();
                            ++unlocked_applies;
                            checks_at_unlocked_apply = precondition_checks;
                          });
  sync_point->EnableProcessing();

  VersionEdit edit;
  edit.SetDBId("candidate");
  mutex_.Lock();
  const Status status = versions_->LogAndApplyWithUnlockedApply(
      cfd, read_options_, write_options_, &edit, &mutex_,
      /*dir_contains_current_file=*/nullptr, [&]() {
        ++precondition_checks;
        return Status::OK();
      });
  mutex_.Unlock();

  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_EQ(unlocked_applies, 1);
  ASSERT_EQ(checks_at_unlocked_apply, 1);
  ASSERT_EQ(precondition_checks, 1);
  ASSERT_NE(cfd->current()->GetVersionNumber(), original_version_number);
}

// A LogAndApply() call with a pre_cb applies its edit under the DB mutex. Only
// LogAndApplyWithUnlockedApply() releases the DB mutex for the apply.
TEST_F(VersionSetTest, PreconditionAloneKeepsDbMutexForApply) {
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);

  int precondition_checks = 0;
  int unlocked_applies = 0;
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  sync_point->SetCallBack("VersionSet::LogAndApplyHelper:ApplyUnlocked",
                          [&](void*) { ++unlocked_applies; });
  sync_point->EnableProcessing();

  VersionEdit edit;
  edit.SetDBId("candidate");
  mutex_.Lock();
  const Status status =
      versions_->LogAndApply(cfd, read_options_, write_options_, &edit, &mutex_,
                             /*dir_contains_current_file=*/nullptr,
                             /*new_descriptor_log=*/false,
                             /*column_family_options=*/nullptr,
                             /*manifest_wcb=*/{}, [&]() {
                               ++precondition_checks;
                               return Status::OK();
                             });
  mutex_.Unlock();

  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_EQ(unlocked_applies, 0);
  ASSERT_EQ(precondition_checks, 1);
}

TEST_F(VersionSetTest, PreconditionedWriterIsManifestBatchBarrier) {
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);
  const uint64_t original_version_number = cfd->current()->GetVersionNumber();

  std::promise<void> apply_unlocked;
  std::future<void> apply_unlocked_future = apply_unlocked.get_future();
  std::promise<void> release_apply;
  std::future<void> release_apply_future = release_apply.get_future();
  std::promise<void> follower_queued;
  std::future<void> follower_queued_future = follower_queued.get_future();
  std::atomic<bool> signal_follower_queue{false};
  std::atomic<bool> follower_signaled{false};
  std::atomic<size_t> same_cf_group_count{0};
  std::atomic<size_t> new_version_count{0};

  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  sync_point->SetCallBack("VersionSet::LogAndApplyHelper:ApplyUnlocked",
                          [&](void*) {
                            apply_unlocked.set_value();
                            release_apply_future.wait();
                          });
  sync_point->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        if (signal_follower_queue.load(std::memory_order_relaxed) &&
            !follower_signaled.exchange(true, std::memory_order_relaxed)) {
          follower_queued.set_value();
        }
      });
  sync_point->SetCallBack("VersionSet::ProcessManifestWrites:SameColumnFamily",
                          [&](void*) { same_cf_group_count.fetch_add(1); });
  sync_point->SetCallBack("VersionSet::ProcessManifestWrites:NewVersion",
                          [&](void*) { new_version_count.fetch_add(1); });
  sync_point->EnableProcessing();

  Status leader_status;
  VersionEdit leader_edit;
  leader_edit.SetDBId("preconditioned_leader");
  Status follower_status;
  VersionEdit follower_edit;
  follower_edit.SetDBId("follower");
  // Holds the leader and follower threads. They use the locals above, so they
  // must end before this function returns, also when an assertion fails.
  std::vector<port::Thread> threads;
  bool released = false;
  const auto release_and_join = [&] {
    if (!released) {
      released = true;
      release_apply.set_value();
    }
    for (port::Thread& thread : threads) {
      thread.join();
    }
    threads.clear();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  };
  Defer join_on_failure(release_and_join);
  // The leader applies its edit without the DB mutex, so the follower can
  // queue behind it while the leader is at the queue head.
  threads.emplace_back([&] {
    mutex_.Lock();
    leader_status = versions_->LogAndApplyWithUnlockedApply(
        cfd, read_options_, write_options_, &leader_edit, &mutex_,
        /*dir_contains_current_file=*/nullptr, [] { return Status::OK(); });
    mutex_.Unlock();
  });
  ASSERT_EQ(apply_unlocked_future.wait_for(std::chrono::seconds(50)),
            std::future_status::ready);

  signal_follower_queue.store(true, std::memory_order_relaxed);
  threads.emplace_back(
      [&] { follower_status = LogAndApplyToDefaultCF(follower_edit); });
  ASSERT_EQ(follower_queued_future.wait_for(std::chrono::seconds(50)),
            std::future_status::ready);

  release_and_join();

  ASSERT_OK(leader_status);
  ASSERT_OK(follower_status);
  ASSERT_EQ(same_cf_group_count.load(), 0U);
  ASSERT_EQ(new_version_count.load(), 2U);
  ASSERT_GT(cfd->current()->GetVersionNumber(), original_version_number);
}

TEST_F(VersionSetTest, BlobFinalizationDoesNotHoldDBMutex) {
  NewDB();

  std::promise<void> finalization_started;
  std::future<void> finalization_started_future =
      finalization_started.get_future();
  std::promise<void> release_finalization;
  std::future<void> release_finalization_future =
      release_finalization.get_future();
  std::promise<void> follower_queued;
  std::future<void> follower_queued_future = follower_queued.get_future();
  std::atomic<bool> block_first_finalization{true};
  std::atomic<bool> expect_follower_queue{false};
  std::atomic<bool> follower_queue_signaled{false};
  const auto wait_or_abort = [](std::future<void>* future,
                                const char* description,
                                std::chrono::minutes limit) {
    if (future->wait_for(limit) != std::future_status::ready) {
      fprintf(stderr, "Timed out waiting for %s\n", description);
      abort();
    }
  };

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:BeforeBlobFinalization", [&](void*) {
        if (block_first_finalization.exchange(false,
                                              std::memory_order_relaxed)) {
          finalization_started.set_value();
          // Longer than the limit of the main thread, so that a follower that
          // cannot queue is reported by the main thread.
          wait_or_abort(&release_finalization_future,
                        "the release of blob finalization",
                        std::chrono::minutes(10));
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        if (expect_follower_queue.load(std::memory_order_relaxed) &&
            !follower_queue_signaled.exchange(true,
                                              std::memory_order_relaxed)) {
          follower_queued.set_value();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status leader_status;
  Status follower_status;
  VersionEdit leader_edit;
  leader_edit.SetDBId("leader");
  port::Thread leader(
      [&] { leader_status = LogAndApplyToDefaultCF(leader_edit); });
  wait_or_abort(&finalization_started_future, "blob finalization",
                std::chrono::minutes(5));
  expect_follower_queue.store(true, std::memory_order_relaxed);

  VersionEdit follower_edit;
  follower_edit.SetDBId("follower");
  port::Thread follower(
      [&] { follower_status = LogAndApplyToDefaultCF(follower_edit); });
  wait_or_abort(&follower_queued_future, "the following MANIFEST writer",
                std::chrono::minutes(5));

  release_finalization.set_value();
  leader.join();
  follower.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(leader_status);
  ASSERT_OK(follower_status);
}

TEST_F(VersionSetTest, BlobFinalizationFailureKeepsManifestWriter) {
  NewDB();
  // The first edit opens the MANIFEST writer that the failure must keep.
  VersionEdit first_edit;
  first_edit.SetDBId("first");
  ASSERT_OK(LogAndApplyToDefaultCF(first_edit));
  const uint64_t manifest_file_number = versions_->manifest_file_number();

  // Fail only the consistency check run by blob finalization, which happens
  // before any MANIFEST record is written.
  std::atomic<bool> in_finalization{false};
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:BeforeBlobFinalization",
      [&](void*) { in_finalization.store(true); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterBlobFinalization",
      [&](void*) { in_finalization.store(false); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        if (in_finalization.load()) {
          *static_cast<Status*>(arg) = Status::Corruption("finalization");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  VersionEdit failed_edit;
  failed_edit.SetDBId("failed");
  ASSERT_EQ(LogAndApplyToDefaultCF(failed_edit).code(), Status::kCorruption);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // No MANIFEST write was attempted, so the next edit reuses the writer.
  VersionEdit next_edit;
  next_edit.SetDBId("next");
  ASSERT_OK(LogAndApplyToDefaultCF(next_edit));
  ASSERT_EQ(versions_->manifest_file_number(), manifest_file_number);
}

TEST_F(VersionSetTest, BlobFinalizationFailureKeepsManifestIOError) {
  // A batch whose blob finalization fails does no MANIFEST I/O, so it must
  // keep an earlier MANIFEST I/O error in io_status(). A later batch that
  // writes a new MANIFEST clears the error.
  NewDB();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected sync");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  VersionEdit io_error_edit;
  io_error_edit.SetDBId("io_error");
  ASSERT_EQ(LogAndApplyToDefaultCF(io_error_edit).code(), Status::kIOError);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(versions_->io_status().code(), Status::kIOError);

  // Fail only the consistency check run by blob finalization.
  std::atomic<bool> in_finalization{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:BeforeBlobFinalization",
      [&](void*) { in_finalization.store(true); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterBlobFinalization",
      [&](void*) { in_finalization.store(false); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        if (in_finalization.load()) {
          *static_cast<Status*>(arg) = Status::Corruption("finalization");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  VersionEdit failed_edit;
  failed_edit.SetDBId("failed");
  ASSERT_EQ(LogAndApplyToDefaultCF(failed_edit).code(), Status::kCorruption);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(versions_->io_status().code(), Status::kIOError);

  // A batch that writes a new MANIFEST clears the error.
  VersionEdit next_edit;
  next_edit.SetDBId("next");
  ASSERT_OK(LogAndApplyToDefaultCF(next_edit));
  EXPECT_OK(versions_->io_status());
}

namespace {
// Runs `fn` on its own thread and aborts if it does not return in time. A
// LogAndApply queued behind a stranded writer is never woken, and the
// VersionSet cannot be torn down while it waits. The limit is 50 seconds: it
// gives a slow or loaded test host time to finish, and it stays below the
// 60-second limit for a unit test, so the abort still names the hang.
Status RunOrAbortOnHang(const std::function<Status()>& fn) {
  std::promise<Status> result;
  std::future<Status> finished = result.get_future();
  port::Thread runner([&] { result.set_value(fn()); });
  if (finished.wait_for(std::chrono::seconds(50)) !=
      std::future_status::ready) {
    fprintf(stderr, "LogAndApply did not finish: stranded manifest writer\n");
    abort();
  }
  runner.join();
  return finished.get();
}
}  // namespace

// A batch that fails before the MANIFEST write must still take its writers off
// the queue. They live on the failed caller's stack, so a stranded one leaves
// the next LogAndApply waiting behind a writer that no longer exists.
TEST_F(VersionSetTest, FailedEditReleasesEveryWriterInTheBatch) {
  NewDB();

  // Three writers from one call. The first deletes a file that is not in the
  // LSM tree, which fails while the batch is still being assembled. Both
  // followers must fail with it: a caller returns as soon as its first writer
  // is done.
  autovector<VersionEdit> edits;
  edits.emplace_back();
  edits.back().DeleteFile(/*level=*/1, /*file_number=*/12345);
  edits.emplace_back();
  edits.back().SetDBId("db_id_1");
  edits.emplace_back();
  edits.back().SetDBId("db_id_2");
  autovector<ColumnFamilyData*> cfds;
  autovector<autovector<VersionEdit*>> edit_lists;
  for (VersionEdit& edit : edits) {
    cfds.emplace_back(versions_->GetColumnFamilySet()->GetDefault());
    edit_lists.emplace_back(autovector<VersionEdit*>{&edit});
  }
  // Each writer's callback must also run, with the batch's error: a flush
  // install relies on it to restore the flags of the memtables it marked.
  std::vector<int> callback_calls(edits.size(), 0);
  std::vector<Status::Code> callback_codes(edits.size(), Status::kOk);
  std::vector<std::function<void(const Status&)>> manifest_wcbs;
  manifest_wcbs.reserve(edits.size());
  for (size_t i = 0; i < edits.size(); ++i) {
    manifest_wcbs.emplace_back([&, i](const Status& cb_status) {
      ++callback_calls[i];
      callback_codes[i] = cb_status.code();
    });
  }
  mutex_.Lock();
  const Status s = versions_->LogAndApply(
      cfds, read_options_, write_options_, edit_lists, &mutex_,
      /*dir_contains_current_file=*/nullptr,
      /*new_descriptor_log=*/false,
      /*new_cf_options=*/nullptr, manifest_wcbs);
  mutex_.Unlock();
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  for (size_t i = 0; i < edits.size(); ++i) {
    EXPECT_EQ(1, callback_calls[i]) << "writer " << i;
    EXPECT_EQ(Status::kCorruption, callback_codes[i]) << "writer " << i;
  }

  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    next.SetDBId("next_db_id");
    return LogAndApplyToDefaultCF(next);
  }));
}

// Only a column family add has a null column family, and a column family add
// is always processed alone. So a null column family in a grouped batch is a
// caller bug. The batch must fail with Corruption instead of crashing, and it
// must still take every writer off the queue.
TEST_F(VersionSetTest, NullColumnFamilyInBatchReturnsCorruption) {
  NewDB();

  // Two writers from one call: the default column family, then a null one.
  VersionEdit default_cf_edit;
  default_cf_edit.SetDBId("db_id_1");
  VersionEdit null_cf_edit;
  null_cf_edit.SetDBId("db_id_2");
  autovector<ColumnFamilyData*> cfds;
  cfds.emplace_back(versions_->GetColumnFamilySet()->GetDefault());
  cfds.emplace_back(nullptr);
  autovector<autovector<VersionEdit*>> edit_lists;
  edit_lists.emplace_back(autovector<VersionEdit*>{&default_cf_edit});
  edit_lists.emplace_back(autovector<VersionEdit*>{&null_cf_edit});
  const uint64_t manifest_file_number = versions_->manifest_file_number();
  mutex_.Lock();
  const Status s = versions_->LogAndApply(
      cfds, read_options_, write_options_, edit_lists, &mutex_,
      /*dir_contains_current_file=*/nullptr, /*new_descriptor_log=*/false,
      /*new_cf_options=*/nullptr);
  mutex_.Unlock();
  ASSERT_EQ(s.code(), Status::kCorruption) << s.ToString();
  ASSERT_EQ(versions_->manifest_file_number(), manifest_file_number);

  // The queue is empty again, so the next call does not wait forever.
  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    next.SetDBId("next_db_id");
    return LogAndApplyToDefaultCF(next);
  }));
}

TEST_F(VersionSetTest, FailedBatchSignalsWriterFromAnotherCaller) {
  NewDB();

  std::promise<void> first_manifest_write_started;
  std::future<void> first_manifest_write_started_future =
      first_manifest_write_started.get_future();
  std::promise<void> release_first_manifest_write;
  std::future<void> release_first_manifest_write_future =
      release_first_manifest_write.get_future();
  std::promise<void> failing_writer_queued;
  std::future<void> failing_writer_queued_future =
      failing_writer_queued.get_future();
  std::promise<void> external_writer_queued;
  std::future<void> external_writer_queued_future =
      external_writer_queued.get_future();
  std::atomic<int> queued_writers{0};
  std::atomic<bool> block_first_manifest_write{true};

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        const int num_queued =
            queued_writers.fetch_add(1, std::memory_order_relaxed) + 1;
        if (num_queued == 2) {
          failing_writer_queued.set_value();
        } else if (num_queued == 3) {
          external_writer_queued.set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (block_first_manifest_write.exchange(false,
                                                std::memory_order_relaxed)) {
          first_manifest_write_started.set_value();
          release_first_manifest_write_future.wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status leader_status;
  Status failing_status;
  Status external_status;
  int external_callback_calls = 0;
  Status::Code external_callback_code = Status::kOk;
  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit leader_edit;
    leader_edit.SetDBId("leader_db_id");
    port::Thread leader(
        [&] { leader_status = LogAndApplyToDefaultCF(leader_edit); });
    first_manifest_write_started_future.wait();

    VersionEdit failing_edit;
    failing_edit.DeleteFile(/*level=*/1, /*file_number=*/12345);
    port::Thread failing(
        [&] { failing_status = LogAndApplyToDefaultCF(failing_edit); });
    failing_writer_queued_future.wait();

    VersionEdit external_edit;
    external_edit.SetDBId("external_db_id");
    port::Thread external([&] {
      mutex_.Lock();
      external_status = versions_->LogAndApply(
          versions_->GetColumnFamilySet()->GetDefault(), read_options_,
          write_options_, &external_edit, &mutex_,
          /*dir_contains_current_file=*/nullptr,
          /*new_descriptor_log=*/false,
          /*column_family_options=*/nullptr, [&](const Status& cb_status) {
            ++external_callback_calls;
            external_callback_code = cb_status.code();
          });
      mutex_.Unlock();
    });
    external_writer_queued_future.wait();

    release_first_manifest_write.set_value();
    leader.join();
    failing.join();
    external.join();
    return Status::OK();
  }));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(leader_status);
  ASSERT_TRUE(failing_status.IsCorruption()) << failing_status.ToString();
  ASSERT_TRUE(external_status.IsCorruption()) << external_status.ToString();
  EXPECT_EQ(1, external_callback_calls);
  EXPECT_EQ(Status::kCorruption, external_callback_code);

  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    next.SetDBId("next_db_id");
    return LogAndApplyToDefaultCF(next);
  }));
}

// An edit marked with MarkNoGroupCommit() commits in a batch of its own. The
// test holds a first writer in its MANIFEST write and queues three more
// writers behind it: one that fails while its batch is assembled (it deletes
// a file that is not in the LSM tree), then a marked empty edit, then a
// normal edit. Without the mark, the three would form one batch, and all
// three would get the Corruption of the failing writer. The test checks that
// only the failing writer fails, and that the marked edit and the normal edit
// write the MANIFEST in two separate batches.
TEST_F(VersionSetTest, NoGroupCommitEditCommitsAlone) {
  NewDB();

  std::promise<void> first_manifest_write_started;
  std::future<void> first_manifest_write_started_future =
      first_manifest_write_started.get_future();
  std::promise<void> release_first_manifest_write;
  std::future<void> release_first_manifest_write_future =
      release_first_manifest_write.get_future();
  // writer_queued[i] is set when the writer with index i is queued. Index 0
  // is the first writer, and 1, 2, 3 are the writers queued behind it.
  std::promise<void> writer_queued[4];
  std::future<void> writer_queued_future[4];
  for (int i = 0; i < 4; ++i) {
    writer_queued_future[i] = writer_queued[i].get_future();
  }
  std::atomic<int> queued_writers{0};
  std::atomic<int> manifest_writes{0};
  std::atomic<bool> block_first_manifest_write{true};

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        const int index = queued_writers.fetch_add(1);
        if (index < 4) {
          writer_queued[index].set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        manifest_writes.fetch_add(1);
        if (block_first_manifest_write.exchange(false)) {
          first_manifest_write_started.set_value();
          release_first_manifest_write_future.wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status leader_status;
  Status failing_status;
  Status marked_status;
  Status normal_status;
  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit leader_edit;
    leader_edit.SetDBId("leader_db_id");
    port::Thread leader(
        [&] { leader_status = LogAndApplyToDefaultCF(leader_edit); });
    first_manifest_write_started_future.wait();

    // Each writer is queued before the next one starts, so the queue order
    // is fixed.
    VersionEdit failing_edit;
    failing_edit.DeleteFile(/*level=*/1, /*file_number=*/12345);
    port::Thread failing(
        [&] { failing_status = LogAndApplyToDefaultCF(failing_edit); });
    writer_queued_future[1].wait();
    VersionEdit marked_edit;
    marked_edit.MarkNoGroupCommit();
    port::Thread marked(
        [&] { marked_status = LogAndApplyToDefaultCF(marked_edit); });
    writer_queued_future[2].wait();
    VersionEdit normal_edit;
    normal_edit.SetDBId("normal_db_id");
    port::Thread normal(
        [&] { normal_status = LogAndApplyToDefaultCF(normal_edit); });
    writer_queued_future[3].wait();

    release_first_manifest_write.set_value();
    leader.join();
    failing.join();
    marked.join();
    normal.join();
    return Status::OK();
  }));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(leader_status);
  EXPECT_EQ(Status::Code::kCorruption, failing_status.code());
  EXPECT_OK(marked_status);
  EXPECT_OK(normal_status);
  // The first writer, the marked edit, and the normal edit each wrote the
  // MANIFEST in their own batch. The failing batch wrote nothing.
  EXPECT_EQ(3, manifest_writes.load());
}

TEST_F(VersionSetTest, FailedBaseCheckReleasesTheBatch) {
  NewDB();
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  VersionEdit first;
  VersionEdit second;
  const autovector<ColumnFamilyData*> cfds{cfd, cfd};
  const autovector<autovector<VersionEdit*>> edits{{&first}, {&second}};

  int consistency_checks = 0;
  int builder_reuses = 0;
  SyncPoint* sync = SyncPoint::GetInstance();
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  sync->SetCallBack("VersionBuilder::CheckConsistencyBeforeReturn",
                    [&](void* arg) {
                      if (++consistency_checks == 1) {
                        *static_cast<Status*>(arg) =
                            Status::Corruption("Injected base check failure");
                      }
                    });
  sync->SetCallBack("VersionSet::ProcessManifestWrites:SameColumnFamily",
                    [&](void*) { ++builder_reuses; });
  sync->EnableProcessing();
  mutex_.Lock();
  const Status s = versions_->LogAndApply(cfds, read_options_, write_options_,
                                          edits, &mutex_, nullptr);
  mutex_.Unlock();
  sync->DisableProcessing();
  sync->ClearAllCallBacks();

  ASSERT_EQ(Status::kCorruption, s.code()) << s.ToString();
  EXPECT_EQ(1, consistency_checks);
  EXPECT_EQ(0, builder_reuses);
  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    return LogAndApplyToDefaultCF(next);
  }));
}

TEST_F(VersionSetTest, PreconditionedWriterIsNotGroupedBehindEarlierWriter) {
  NewDB();

  std::promise<void> first_manifest_write_started;
  std::future<void> first_manifest_write_started_future =
      first_manifest_write_started.get_future();
  std::promise<void> release_first_manifest_write;
  std::future<void> release_first_manifest_write_future =
      release_first_manifest_write.get_future();
  std::promise<void> plain_writer_queued;
  std::future<void> plain_writer_queued_future =
      plain_writer_queued.get_future();
  std::promise<void> preconditioned_writer_queued;
  std::future<void> preconditioned_writer_queued_future =
      preconditioned_writer_queued.get_future();
  std::atomic<int> queued_writers{0};
  std::atomic<bool> block_first_manifest_write{true};

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        const int num_queued =
            queued_writers.fetch_add(1, std::memory_order_relaxed) + 1;
        if (num_queued == 2) {
          plain_writer_queued.set_value();
        } else if (num_queued == 3) {
          preconditioned_writer_queued.set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (block_first_manifest_write.exchange(false,
                                                std::memory_order_relaxed)) {
          first_manifest_write_started.set_value();
          release_first_manifest_write_future.wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Three writers: the leader blocks in its MANIFEST write, then the plain
  // writer and the preconditioned writer queue behind it. The plain writer
  // leads the next batch. That batch must not take the preconditioned writer,
  // because its precondition runs only when it reaches the head of the queue.
  Status leader_status;
  Status plain_status;
  Status preconditioned_status;
  int precondition_calls = 0;
  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit leader_edit;
    leader_edit.SetDBId("leader_db_id");
    port::Thread leader(
        [&] { leader_status = LogAndApplyToDefaultCF(leader_edit); });
    first_manifest_write_started_future.wait();

    VersionEdit plain_edit;
    plain_edit.SetDBId("plain_db_id");
    port::Thread plain(
        [&] { plain_status = LogAndApplyToDefaultCF(plain_edit); });
    plain_writer_queued_future.wait();

    VersionEdit preconditioned_edit;
    preconditioned_edit.SetDBId("preconditioned_db_id");
    port::Thread preconditioned([&] {
      mutex_.Lock();
      preconditioned_status = versions_->LogAndApply(
          versions_->GetColumnFamilySet()->GetDefault(), read_options_,
          write_options_, &preconditioned_edit, &mutex_,
          /*dir_contains_current_file=*/nullptr,
          /*new_descriptor_log=*/false,
          /*column_family_options=*/nullptr, /*manifest_wcb=*/{}, [&] {
            ++precondition_calls;
            return Status::OK();
          });
      mutex_.Unlock();
    });
    preconditioned_writer_queued_future.wait();

    release_first_manifest_write.set_value();
    leader.join();
    plain.join();
    preconditioned.join();
    return Status::OK();
  }));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(leader_status);
  ASSERT_OK(plain_status);
  ASSERT_OK(preconditioned_status);
  // If the plain writer's batch took the preconditioned writer, the
  // preconditioned writer would finish without running its precondition.
  ASSERT_EQ(precondition_calls, 1);
}

// A flush commit (LogAndApplyFlushResults()) also passes a pre_cb, but it is no
// batch barrier. It shares a MANIFEST write with other callers. An install that
// uses LogAndApplyWithUnlockedApply(), as indirect blob GC does, still gets a
// batch of its own between two flush commits.
//
// The first caller blocks in its MANIFEST write. Four callers queue behind it,
// in this order: a plain LogAndApply(), a flush commit, the preconditioned
// install, and a second flush commit. That gives four batches:
// 1. the first caller,
// 2. the plain caller together with the first flush commit,
// 3. the preconditioned install alone,
// 4. the second flush commit.
TEST_F(VersionSetTest, FlushCommitSharesBatchPreconditionedInstallDoesNot) {
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);

  // Each caller thread stores its name here, so a callback can record it. It is
  // a pointer into `callers` below, which outlives the threads. It is not a
  // std::string, because only a thread that runs this declaration would
  // construct and destroy one.
  static thread_local const char* caller_name = nullptr;
  std::mutex state_mutex;
  std::condition_variable state_changed;
  int queued_callers = 0;
  bool first_write_blocked = false;
  bool release_first_write = false;
  int manifest_writes = 0;
  // The callers that led a batch, in order. Written under the DB mutex.
  std::vector<std::string> batch_leaders;

  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  sync_point->SetCallBack("VersionSet::LogAndApply:BeforeWriterWaiting",
                          [&](void*) {
                            std::lock_guard<std::mutex> lock(state_mutex);
                            ++queued_callers;
                            state_changed.notify_all();
                          });
  sync_point->SetCallBack("VersionSet::LogAndApply:WakeUpAndNotDone",
                          [&](void*) { batch_leaders.push_back(caller_name); });
  sync_point->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        std::unique_lock<std::mutex> lock(state_mutex);
        if (++manifest_writes == 1) {
          first_write_blocked = true;
          state_changed.notify_all();
          state_changed.wait(lock, [&] { return release_first_write; });
        }
      });
  sync_point->EnableProcessing();

  std::array<VersionEdit, 5> edits;
  for (VersionEdit& edit : edits) {
    edit.SetDBId("db_id");
  }
  const auto plain_commit = [&](VersionEdit* edit) {
    return versions_->LogAndApply(cfd, read_options_, write_options_, edit,
                                  &mutex_,
                                  /*dir_contains_current_file=*/nullptr);
  };
  const auto flush_commit = [&](VersionEdit* edit) {
    const autovector<ColumnFamilyData*> cfds{cfd};
    const autovector<VersionEdit*> edit_list{edit};
    const autovector<autovector<VersionEdit*>> edit_lists{edit_list};
    const autovector<const ReadOnlyMemTable*> committed_memtables{nullptr};
    return versions_->LogAndApplyFlushResults(
        cfds, edit_lists, committed_memtables, /*prep_tracker=*/nullptr,
        read_options_, write_options_, &mutex_,
        /*dir_contains_current_file=*/nullptr, /*manifest_wcbs=*/{});
  };
  int precondition_calls = 0;
  const auto preconditioned_install = [&](VersionEdit* edit) {
    return versions_->LogAndApplyWithUnlockedApply(
        cfd, read_options_, write_options_, edit, &mutex_,
        /*dir_contains_current_file=*/nullptr, [&] {
          ++precondition_calls;
          return Status::OK();
        });
  };
  const std::vector<std::pair<std::string, std::function<Status(VersionEdit*)>>>
      callers{{"first", plain_commit},
              {"plain", plain_commit},
              {"flush1", flush_commit},
              {"preconditioned", preconditioned_install},
              {"flush2", flush_commit}};
  std::array<Status, 5> statuses;
  ASSERT_OK(RunOrAbortOnHang([&] {
    std::vector<port::Thread> threads;
    for (size_t i = 0; i < callers.size(); ++i) {
      threads.emplace_back([&, i] {
        caller_name = callers[i].first.c_str();
        mutex_.Lock();
        statuses[i] = callers[i].second(&edits[i]);
        mutex_.Unlock();
      });
      // Start the next caller only after this one is in the queue.
      std::unique_lock<std::mutex> lock(state_mutex);
      state_changed.wait(lock, [&] {
        return queued_callers == static_cast<int>(i) + 1 && first_write_blocked;
      });
    }
    {
      std::lock_guard<std::mutex> lock(state_mutex);
      release_first_write = true;
      state_changed.notify_all();
    }
    for (port::Thread& thread : threads) {
      thread.join();
    }
    return Status::OK();
  }));
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();

  for (const Status& status : statuses) {
    ASSERT_OK(status);
  }
  ASSERT_EQ(precondition_calls, 1);
  const std::vector<std::string> expected_leaders{"first", "plain",
                                                  "preconditioned", "flush2"};
  ASSERT_EQ(batch_leaders, expected_leaders);
  ASSERT_EQ(manifest_writes, 4);
}

// A LogAndApplyWithUnlockedApply() call is called a preconditioned leader
// here, once it reaches the head of the MANIFEST writer queue. A batch is the
// group of queued writers that one leader writes to the MANIFEST together. The
// leader applies its edit without the DB mutex (see
// VersionSet::LogAndApplyHelper()), so other callers can queue behind it
// meanwhile. These tests check that such a leader is a batch barrier: its
// batch holds only its own caller's writers, and a caller queued behind it
// runs in a later batch with its own result.
class VersionSetPreconditionBarrierTest : public VersionSetTest {
 protected:
  struct BarrierResult {
    Status leader_status;
    Status plain_status;
    int precondition_checks = 0;
    // The number of LogAndApply callers that led a batch. It is 2 when the
    // plain writer ran in its own batch, and 1 when the leader's batch took
    // it.
    int batch_leaders = 0;
  };

  // Runs a preconditioned leader on the default column family. While the
  // leader applies its edit without the DB mutex, a second thread queues a
  // plain LogAndApply (no precondition) on column family kColumnFamilyName1.
  // The plain edit sets the log number of that column family to
  // `plain_log_number`. The leader's precondition passes. When
  // `leader_apply_fails` is true, the leader's edit also deletes a table file
  // that the Version does not have, so VersionBuilder::Apply() rejects the
  // leader's edit in the unlocked apply.
  BarrierResult RunPreconditionedLeaderWithQueuedPlainWriter(
      uint64_t plain_log_number, bool leader_apply_fails) {
    BarrierResult result;
    std::promise<void> plain_writer_queued;
    std::future<void> plain_writer_queued_future =
        plain_writer_queued.get_future();
    std::atomic<bool> expect_plain_queue{false};
    std::atomic<bool> plain_started{false};
    std::unique_ptr<port::Thread> plain;
    ColumnFamilyData* const plain_cfd =
        versions_->GetColumnFamilySet()->GetColumnFamily(kColumnFamilyName1);
    if (plain_cfd == nullptr) {
      ADD_FAILURE() << "Column family " << kColumnFamilyName1 << " not found";
      return result;
    }
    VersionEdit plain_edit;
    plain_edit.SetColumnFamily(plain_cfd->GetID());
    plain_edit.SetLogNumber(plain_log_number);

    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    sync_point->SetCallBack(
        "VersionSet::LogAndApplyHelper:ApplyUnlocked", [&](void*) {
          if (plain_started.exchange(true, std::memory_order_relaxed)) {
            return;
          }
          // The leader released the DB mutex, so the plain writer can take
          // it and queue behind the leader before the leader continues.
          expect_plain_queue.store(true, std::memory_order_relaxed);
          plain.reset(new port::Thread([&] {
            mutex_.Lock();
            result.plain_status =
                versions_->LogAndApply(plain_cfd, read_options_, write_options_,
                                       &plain_edit, &mutex_, nullptr);
            mutex_.Unlock();
          }));
          plain_writer_queued_future.wait();
        });
    sync_point->SetCallBack(
        "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
          if (expect_plain_queue.exchange(false, std::memory_order_relaxed)) {
            plain_writer_queued.set_value();
          }
        });
    sync_point->SetCallBack("VersionSet::LogAndApply:WakeUpAndNotDone",
                            [&](void*) { ++result.batch_leaders; });
    sync_point->EnableProcessing();

    EXPECT_OK(RunOrAbortOnHang([&] {
      VersionEdit leader_edit;
      leader_edit.SetDBId("leader_db_id");
      if (leader_apply_fails) {
        // An example file number that the Version does not have.
        leader_edit.DeleteFile(/*level=*/1, /*file=*/987654);
      }
      mutex_.Lock();
      result.leader_status = versions_->LogAndApplyWithUnlockedApply(
          versions_->GetColumnFamilySet()->GetDefault(), read_options_,
          write_options_, &leader_edit, &mutex_,
          /*dir_contains_current_file=*/nullptr, [&]() {
            ++result.precondition_checks;
            return Status::OK();
          });
      mutex_.Unlock();
      if (plain != nullptr) {
        plain->join();
      }
      return Status::OK();
    }));
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    EXPECT_TRUE(plain_started.load());
    return result;
  }

  // Checks that the log number of column family kColumnFamilyName1 is
  // `log_number` now and after the VersionSet is recovered from the MANIFEST.
  void VerifyPlainLogNumber(uint64_t log_number) {
    ColumnFamilyData* cfd =
        versions_->GetColumnFamilySet()->GetColumnFamily(kColumnFamilyName1);
    ASSERT_NE(cfd, nullptr);
    ASSERT_EQ(cfd->GetLogNumber(), log_number);
    CloseDB();
    ReopenDB();
    cfd = versions_->GetColumnFamilySet()->GetColumnFamily(kColumnFamilyName1);
    ASSERT_NE(cfd, nullptr);
    ASSERT_EQ(cfd->GetLogNumber(), log_number);
  }
};

TEST_F(VersionSetPreconditionBarrierTest,
       PassingPreconditionLeaderDoesNotTakeQueuedWriter) {
  // The leader's precondition passes. The leader's batch still ends with its
  // own caller's writers, so the Version that the leader installs holds only
  // the leader's edit. The plain writer leads its own batch.
  NewDB();
  const uint64_t plain_log_number = versions_->FetchAddFileNumber(1);
  const BarrierResult result = RunPreconditionedLeaderWithQueuedPlainWriter(
      plain_log_number, /*leader_apply_fails=*/false);
  ASSERT_OK(result.leader_status);
  ASSERT_EQ(result.precondition_checks, 1);
  ASSERT_OK(result.plain_status);
  ASSERT_EQ(result.batch_leaders, 2);
  VerifyPlainLogNumber(plain_log_number);
}

TEST_F(VersionSetPreconditionBarrierTest,
       FailedUnlockedApplyDoesNotFailQueuedWriter) {
  // The leader's precondition passes, but VersionBuilder::Apply() rejects the
  // leader's edit in the unlocked apply. The leader's batch holds only its
  // own caller's writers, so the failure does not fail the plain writer that
  // queued during the unlocked apply. The plain writer leads its own batch and
  // commits its edit.
  NewDB();
  const uint64_t plain_log_number = versions_->FetchAddFileNumber(1);
  const BarrierResult result = RunPreconditionedLeaderWithQueuedPlainWriter(
      plain_log_number, /*leader_apply_fails=*/true);
  ASSERT_EQ(result.leader_status.code(), Status::Code::kCorruption)
      << result.leader_status.ToString();
  ASSERT_EQ(result.precondition_checks, 1);
  ASSERT_OK(result.plain_status);
  ASSERT_EQ(result.batch_leaders, 2);
  VerifyPlainLogNumber(plain_log_number);
}

TEST_F(VersionSetTest, FailedVersionBuildReleasesTheBatch) {
  NewDB();

  VersionEdit edit;
  for (const auto& [file_number, smallest, largest] :
       {std::make_tuple(uint64_t{100}, "a", "b"),
        std::make_tuple(uint64_t{101}, "c", "d")}) {
    edit.AddFile(/*level=*/1, file_number, /*file_path_id=*/0,
                 /*file_size=*/100, InternalKey(smallest, 1, kTypeValue),
                 InternalKey(largest, 1, kTypeValue), /*smallest_seqno=*/1,
                 /*largest_seqno=*/1, /*marked_for_compaction=*/false,
                 Temperature::kUnknown, kInvalidBlobFileNumber,
                 kUnknownOldestAncestorTime, kUnknownFileCreationTime,
                 /*epoch_number=*/file_number, kUnknownFileChecksum,
                 kUnknownFileChecksumFuncName, kNullUniqueId64x2,
                 /*compensated_range_deletion_size=*/0, /*tail_size=*/0,
                 /*user_defined_timestamps_persisted=*/true);
  }

  // The file-pair hook fires only for a level holding two files, which here is
  // the Version this batch builds and never the empty base, so the injected
  // failure lands in SaveTo() after the batch is assembled.
  bool armed = false;
  bool injected = false;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack("VersionBuilder::CheckConsistency1",
                                        [&](void*) { armed = !injected; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        if (armed) {
          *static_cast<Status*>(arg) = Status::Corruption("Inject corruption");
          armed = false;
          injected = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  int callback_calls = 0;
  Status::Code callback_code = Status::kOk;
  mutex_.Lock();
  const Status s = versions_->LogAndApply(
      versions_->GetColumnFamilySet()->GetDefault(), read_options_,
      write_options_, &edit, &mutex_, /*dir_contains_current_file=*/nullptr,
      /*new_descriptor_log=*/false, /*column_family_options=*/nullptr,
      [&](const Status& cb_status) {
        ++callback_calls;
        callback_code = cb_status.code();
      });
  mutex_.Unlock();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_EQ(1, callback_calls);
  EXPECT_EQ(Status::kCorruption, callback_code);

  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    next.SetDBId("next_db_id");
    return LogAndApplyToDefaultCF(next);
  }));
}

TEST_F(VersionSetTest, FailedFencedVersionBuildDefersRelocationState) {
  // As above, but the edit also activates the format and adds a relocation
  // file. The candidate Version and the builder are destroyed under the mutex.
  // The candidate Version is the only owner of its relocation state, so
  // ~Version() hands the file table to the VersionSet, and a later JobContext
  // frees it without the mutex.
  NewDB();

  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  // Add two legacy SSTs in an edit before the fence. The fenced edit adds only
  // the relocation file: a new SST in a fenced edit would need exact reference
  // metadata.
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({SstInfo(100, kDefaultColumnFamilyName, "a",
                                 /*lvl=*/1, /*epoch_number=*/100),
                         SstInfo(101, kDefaultColumnFamilyName, "c",
                                 /*lvl=*/1, /*epoch_number=*/101)},
                        &file_metas);
  ASSERT_EQ(file_metas.size(), 2U);
  VersionEdit files;
  for (const FileMetaData& meta : file_metas) {
    files.AddFile(/*level=*/1, meta);
  }
  ASSERT_OK(LogAndApplyToDefaultCF(files));
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  VersionEdit edit;
  edit.SetBlobIndirectionFormatVersion(kBlobIndirectionManifestFormatVersion);
  edit.AddBlobRelocationFile(BlobRelocationFileAddition(
      /*file_number=*/102, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1));

  bool armed = false;
  bool injected = false;
  size_t deferred_states = 0;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // Arm the failure when blob finalization starts. It then fails the
  // consistency check at the end of finalization, when the candidate Version
  // already holds its relocation state.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:BeforeBlobFinalization",
      [&](void*) { armed = !injected; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        if (armed) {
          *static_cast<Status*>(arg) = Status::Corruption("Inject corruption");
          armed = false;
          injected = true;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::~Version:DeferRelocationState",
      [&](void*) { ++deferred_states; });
  SyncPoint::GetInstance()->EnableProcessing();
  int callback_calls = 0;
  Status::Code callback_code = Status::kOk;
  mutex_.Lock();
  const Status s = versions_->LogAndApply(
      versions_->GetColumnFamilySet()->GetDefault(), read_options_,
      write_options_, &edit, &mutex_, /*dir_contains_current_file=*/nullptr,
      /*new_descriptor_log=*/false, /*column_family_options=*/nullptr,
      [&](const Status& cb_status) {
        ++callback_calls;
        callback_code = cb_status.code();
      });
  mutex_.Unlock();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected) << s.ToString();
  ASSERT_EQ(deferred_states, 1U);
  std::vector<std::shared_ptr<void>> deferred;
  mutex_.Lock();
  versions_->TakeObsoleteBlobRelocationStates(&deferred);
  mutex_.Unlock();
  EXPECT_EQ(deferred.size(), 1U);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_EQ(1, callback_calls);
  EXPECT_EQ(Status::kCorruption, callback_code);

  ASSERT_OK(RunOrAbortOnHang([&] {
    VersionEdit next;
    next.SetDBId("next_db_id");
    return LogAndApplyToDefaultCF(next);
  }));
}

TEST_F(VersionSetTest, LogAndApplyRejectsReaddedRelocationState) {
  // File numbers are never reused, so replay rejects adding back a relocation
  // route or file that an earlier edit of the same MANIFEST deleted.
  // LogAndApply rejects it when it writes, so the bug cannot first show up at
  // the next open. A new MANIFEST starts without deletion history, for replay
  // and for LogAndApply.
  NewDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  const BlobRelocationFileAddition addition(
      /*file_number=*/102, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1);
  const BlobRelocationRoute route(/*source_file_number=*/77,
                                  /*physical_file_number=*/102);
  {
    VersionEdit edit;
    edit.SetBlobIndirectionFormatVersion(kBlobIndirectionManifestFormatVersion);
    edit.AddBlobRelocationFile(addition);
    edit.SetBlobRelocationRoute(route);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  {
    VersionEdit edit;
    edit.DeleteBlobRelocationRoute(/*source_file_number=*/77);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  {
    VersionEdit edit;
    edit.SetBlobRelocationRoute(route);
    ASSERT_TRUE(LogAndApplyToDefaultCF(edit).IsCorruption());
  }
  // Number 77 is the old file number of the deleted route, so it belongs to an
  // old file. A new blob file or relocation file with that number is rejected
  // too. Replay would reject it, so the next open would fail.
  {
    VersionEdit edit;
    edit.AddBlobFile(/*blob_file_number=*/77, /*total_blob_count=*/1,
                     /*total_blob_bytes=*/100, std::string(), std::string());
    const Status status = LogAndApplyToDefaultCF(edit);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("names a route deleted earlier"),
              std::string::npos)
        << status.ToString();
  }
  {
    VersionEdit edit;
    edit.AddBlobRelocationFile(BlobRelocationFileAddition(
        /*file_number=*/77, /*file_size=*/4096,
        /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
        encoded_directory, /*tail_size=*/1));
    const Status status = LogAndApplyToDefaultCF(edit);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("names a route deleted earlier"),
              std::string::npos)
        << status.ToString();
  }
  {
    VersionEdit edit;
    edit.DeleteBlobRelocationFile(/*file_number=*/102);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  {
    VersionEdit edit;
    edit.AddBlobRelocationFile(addition);
    ASSERT_TRUE(LogAndApplyToDefaultCF(edit).IsCorruption());
  }
  // The rejected edits were not written: the MANIFEST still replays.
  CloseDB();
  ReopenDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(102),
            nullptr);
  // After reopen, the next write starts a new MANIFEST with a snapshot, which
  // has no deletion history.
  {
    VersionEdit edit;
    edit.AddBlobRelocationFile(addition);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  CloseDB();
  ReopenDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(102),
            nullptr);
}

TEST_F(VersionSetTest, ReusedManifestRejectsReaddedRelocationState) {
  // With reuse_manifest_on_open, writes after reopen go to the replayed
  // MANIFEST, which already holds the deletions. LogAndApply must still reject
  // adding the deleted state back; otherwise the next open fails.
  NewDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  const BlobRelocationFileAddition addition(
      /*file_number=*/102, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1);
  const BlobRelocationRoute route(/*source_file_number=*/77,
                                  /*physical_file_number=*/102);
  {
    VersionEdit edit;
    edit.SetBlobIndirectionFormatVersion(kBlobIndirectionManifestFormatVersion);
    edit.AddBlobRelocationFile(addition);
    edit.SetBlobRelocationRoute(route);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  {
    VersionEdit edit;
    edit.DeleteBlobRelocationRoute(/*source_file_number=*/77);
    edit.DeleteBlobRelocationFile(/*file_number=*/102);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  std::string manifest_before;
  GetManifestPath(&manifest_before);
  CloseDB();
  imm_db_options_.reuse_manifest_on_open = true;
  ReopenDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  {
    VersionEdit edit;
    edit.SetBlobRelocationRoute(route);
    edit.AddBlobRelocationFile(addition);
    const Status status = LogAndApplyToDefaultCF(edit);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  }
  {
    VersionEdit edit;
    edit.AddBlobRelocationFile(addition);
    ASSERT_TRUE(LogAndApplyToDefaultCF(edit).IsCorruption());
  }
  // The replayed route deletion also seeds the check of a new file whose
  // number is the deleted route.
  {
    VersionEdit edit;
    edit.AddBlobFile(/*blob_file_number=*/77, /*total_blob_count=*/1,
                     /*total_blob_bytes=*/100, std::string(), std::string());
    const Status status = LogAndApplyToDefaultCF(edit);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("names a route deleted earlier"),
              std::string::npos)
        << status.ToString();
  }
  // An unrelated write goes to the same MANIFEST, and it still replays.
  {
    VersionEdit edit;
    edit.SetLastSequence(1);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  std::string manifest_after;
  GetManifestPath(&manifest_after);
  ASSERT_EQ(manifest_after, manifest_before);
  CloseDB();
  ReopenDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(102),
            nullptr);
}

TEST_F(VersionSetTest, PersistBlobFileStateInNewManifest) {
  // Initialize the database and add a couple of blob files, one with some
  // garbage in it, and one without any garbage.
  NewDB();

  assert(versions_);
  assert(versions_->GetColumnFamilySet());

  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  assert(cfd);

  Version* const version = cfd->current();
  assert(version);

  VersionStorageInfo* const storage_info = version->storage_info();
  assert(storage_info);

  {
    constexpr uint64_t blob_file_number = 123;
    constexpr uint64_t total_blob_count = 456;
    constexpr uint64_t total_blob_bytes = 77777777;
    constexpr char checksum_method[] = "SHA1";
    constexpr char checksum_value[] =
        "\xbd\xb7\xf3\x4a\x59\xdf\xa1\x59\x2c\xe7\xf5\x2e\x99\xf9\x8c\x57\x0c"
        "\x52\x5c\xbd";

    auto shared_meta = SharedBlobFileMetaData::Create(
        blob_file_number, total_blob_count, total_blob_bytes, checksum_method,
        checksum_value);

    constexpr uint64_t garbage_blob_count = 89;
    constexpr uint64_t garbage_blob_bytes = 1000000;

    auto meta = BlobFileMetaData::Create(
        std::move(shared_meta), BlobFileMetaData::LinkedSsts(),
        garbage_blob_count, garbage_blob_bytes);

    storage_info->AddBlobFile(std::move(meta));
  }

  {
    constexpr uint64_t blob_file_number = 234;
    constexpr uint64_t total_blob_count = 555;
    constexpr uint64_t total_blob_bytes = 66666;
    constexpr char checksum_method[] = "CRC32";
    constexpr char checksum_value[] = "\x3d\x87\xff\x57";

    auto shared_meta = SharedBlobFileMetaData::Create(
        blob_file_number, total_blob_count, total_blob_bytes, checksum_method,
        checksum_value);

    constexpr uint64_t garbage_blob_count = 0;
    constexpr uint64_t garbage_blob_bytes = 0;

    auto meta = BlobFileMetaData::Create(
        std::move(shared_meta), BlobFileMetaData::LinkedSsts(),
        garbage_blob_count, garbage_blob_bytes);

    storage_info->AddBlobFile(std::move(meta));
  }

  // Force the creation of a new manifest file and make sure metadata for
  // the blob files is re-persisted.
  size_t addition_encoded = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileAddition::EncodeTo::CustomFields",
      [&](void* /* arg */) { ++addition_encoded; });

  size_t garbage_encoded = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileGarbage::EncodeTo::CustomFields",
      [&](void* /* arg */) { ++garbage_encoded; });
  SyncPoint::GetInstance()->EnableProcessing();

  CreateNewManifest();

  ASSERT_EQ(addition_encoded, 2);
  ASSERT_EQ(garbage_encoded, 1);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// ManifestTailer relies on this layout to know when a new MANIFEST has listed
// a column family's files, and when it has listed every column family.
TEST_F(VersionSetTest, NewManifestListsColumnFamilyFilesInRecordSettingLog) {
  NewDB();

  std::vector<SstInfo> file_infos;
  uint64_t file_number = 100;
  for (const auto& cf : column_families_) {
    for (const char* key : {"a", "b"}) {
      file_infos.emplace_back(file_number, cf.name, key, /*lvl=*/1,
                              /*_epoch_number=*/file_number);
      ++file_number;
    }
  }
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  std::map<uint32_t, std::set<uint64_t>> live_files;
  for (size_t i = 0; i < file_infos.size(); ++i) {
    ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetColumnFamily(
        file_infos[i].column_family);
    ASSERT_NE(nullptr, cfd);
    VersionEdit edit;
    edit.SetColumnFamily(cfd->GetID());
    edit.AddFile(file_infos[i].level, file_metas[i]);
    mutex_.Lock();
    const Status s = versions_->LogAndApply(cfd, read_options_, write_options_,
                                            &edit, &mutex_, nullptr);
    mutex_.Unlock();
    ASSERT_OK(s);
    live_files[cfd->GetID()].insert(file_infos[i].file_number);
  }

  CreateNewManifest();

  std::string manifest_path;
  GetManifestPath(&manifest_path);
  std::unique_ptr<SequentialFileReader> file_reader;
  ASSERT_OK(SequentialFileReader::Create(fs_, manifest_path, FileOptions(),
                                         &file_reader, /*dbg=*/nullptr,
                                         /*rate_limiter=*/nullptr));
  log::Reader reader(/*info_log=*/nullptr, std::move(file_reader),
                     /*reporter=*/nullptr, /*checksum=*/true, /*log_num=*/0);
  std::map<uint32_t, std::set<uint64_t>> listed_files;
  bool snapshot_ended = false;
  Slice record;
  std::string scratch;
  while (!snapshot_ended && reader.ReadRecord(&record, &scratch)) {
    VersionEdit edit;
    ASSERT_OK(edit.DecodeFrom(record));
    snapshot_ended = edit.HasNextFile();
    const uint32_t cf_id = edit.GetColumnFamily();
    if (snapshot_ended || edit.IsColumnFamilyAdd() || !edit.HasLogNumber() ||
        listed_files.count(cf_id) > 0) {
      continue;
    }
    std::set<uint64_t>& files = listed_files[cf_id];
    for (const auto& [level, meta] : edit.GetNewFiles()) {
      files.insert(meta.fd.GetNumber());
    }
  }
  ASSERT_TRUE(snapshot_ended);
  ASSERT_EQ(live_files, listed_files);
}

// A new MANIFEST file must record the largest column family ID ever used, so
// that a reopen does not give the ID of a dropped column family to a new one.
// Here an atomic group writes to two column families, and the first of them
// (the one with the largest ID) is dropped before the write. In a DB, this
// happens while the write waits in the MANIFEST write queue. The write leaves
// out the edit of the dropped column family and starts a new MANIFEST file.
TEST_F(VersionSetTest, NewManifestKeepsMaxColumnFamilyOfDroppedFirstWriter) {
  NewDB();

  ColumnFamilySet* cf_set = versions_->GetColumnFamilySet();
  ColumnFamilyData* dropped_cfd = cf_set->GetColumnFamily(kColumnFamilyName3);
  ColumnFamilyData* live_cfd = cf_set->GetColumnFamily(kColumnFamilyName1);
  ASSERT_NE(nullptr, dropped_cfd);
  ASSERT_NE(nullptr, live_cfd);
  const uint32_t max_cf_id = dropped_cfd->GetID();
  ASSERT_EQ(max_cf_id, cf_set->GetMaxColumnFamily());
  ASSERT_LT(live_cfd->GetID(), max_cf_id);

  // A queued writer holds a reference to its column family, which keeps the
  // ColumnFamilyData alive after the drop.
  dropped_cfd->Ref();
  VersionEdit drop_edit;
  drop_edit.DropColumnFamily();
  drop_edit.SetColumnFamily(max_cf_id);
  mutex_.Lock();
  Status s = versions_->LogAndApply(dropped_cfd, read_options_, write_options_,
                                    &drop_edit, &mutex_,
                                    /*dir_contains_current_file=*/nullptr);
  mutex_.Unlock();
  ASSERT_OK(s);
  ASSERT_TRUE(dropped_cfd->IsDropped());

  VersionEdit dropped_cf_edit;
  dropped_cf_edit.SetColumnFamily(max_cf_id);
  dropped_cf_edit.MarkAtomicGroup(/*remaining_entries=*/1);
  VersionEdit live_cf_edit;
  live_cf_edit.SetColumnFamily(live_cfd->GetID());
  live_cf_edit.MarkAtomicGroup(/*remaining_entries=*/0);
  const autovector<ColumnFamilyData*> cfds = {dropped_cfd, live_cfd};
  const autovector<autovector<VersionEdit*>> edit_lists = {{&dropped_cf_edit},
                                                           {&live_cf_edit}};
  const uint64_t old_manifest_file_number = versions_->manifest_file_number();
  mutex_.Lock();
  s = versions_->LogAndApply(cfds, read_options_, write_options_, edit_lists,
                             &mutex_, /*dir_contains_current_file=*/nullptr,
                             /*new_descriptor_log=*/true);
  mutex_.Unlock();
  ASSERT_OK(s);
  ASSERT_GT(versions_->manifest_file_number(), old_manifest_file_number);
  dropped_cfd->UnrefAndTryDelete();

  // Recovery reads only the new MANIFEST file, which does not list the dropped
  // column family. So remove that column family from the list that ReopenDB()
  // opens.
  ASSERT_EQ(kColumnFamilyName3, column_families_.back().name);
  column_families_.pop_back();
  CloseDB();
  ReopenDB();
  ASSERT_EQ(max_cf_id, versions_->GetColumnFamilySet()->GetMaxColumnFamily());
}

TEST_F(VersionSetTest, AddLiveBlobFiles) {
  // Initialize the database and add a blob file.
  NewDB();

  assert(versions_);
  assert(versions_->GetColumnFamilySet());

  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  assert(cfd);

  Version* const first_version = cfd->current();
  assert(first_version);

  VersionStorageInfo* const first_storage_info = first_version->storage_info();
  assert(first_storage_info);

  constexpr uint64_t first_blob_file_number = 234;
  constexpr uint64_t first_total_blob_count = 555;
  constexpr uint64_t first_total_blob_bytes = 66666;
  constexpr char first_checksum_method[] = "CRC32";
  constexpr char first_checksum_value[] = "\x3d\x87\xff\x57";

  auto first_shared_meta = SharedBlobFileMetaData::Create(
      first_blob_file_number, first_total_blob_count, first_total_blob_bytes,
      first_checksum_method, first_checksum_value);

  constexpr uint64_t garbage_blob_count = 0;
  constexpr uint64_t garbage_blob_bytes = 0;

  auto first_meta = BlobFileMetaData::Create(
      std::move(first_shared_meta), BlobFileMetaData::LinkedSsts(),
      garbage_blob_count, garbage_blob_bytes);

  first_storage_info->AddBlobFile(first_meta);

  // Reference the version so it stays alive even after the following version
  // edit.
  first_version->Ref();

  // Get live files directly from version.
  std::vector<uint64_t> version_table_files;
  std::vector<uint64_t> version_blob_files;

  first_version->AddLiveFiles(&version_table_files, &version_blob_files);

  ASSERT_EQ(version_blob_files.size(), 1);
  ASSERT_EQ(version_blob_files[0], first_blob_file_number);

  // Create a new version containing an additional blob file.
  versions_->TEST_CreateAndAppendVersion(cfd);

  Version* const second_version = cfd->current();
  assert(second_version);
  assert(second_version != first_version);

  VersionStorageInfo* const second_storage_info =
      second_version->storage_info();
  assert(second_storage_info);

  constexpr uint64_t second_blob_file_number = 456;
  constexpr uint64_t second_total_blob_count = 100;
  constexpr uint64_t second_total_blob_bytes = 2000000;
  constexpr char second_checksum_method[] = "CRC32B";
  constexpr char second_checksum_value[] = "\x6d\xbd\xf2\x3a";

  auto second_shared_meta = SharedBlobFileMetaData::Create(
      second_blob_file_number, second_total_blob_count, second_total_blob_bytes,
      second_checksum_method, second_checksum_value);

  auto second_meta = BlobFileMetaData::Create(
      std::move(second_shared_meta), BlobFileMetaData::LinkedSsts(),
      garbage_blob_count, garbage_blob_bytes);

  second_storage_info->AddBlobFile(std::move(first_meta));
  second_storage_info->AddBlobFile(std::move(second_meta));

  // Get all live files from version set. Note that the result contains
  // duplicates.
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;

  versions_->AddLiveFiles(&all_table_files, &all_blob_files);

  ASSERT_EQ(all_blob_files.size(), 3);
  ASSERT_EQ(all_blob_files[0], first_blob_file_number);
  ASSERT_EQ(all_blob_files[1], first_blob_file_number);
  ASSERT_EQ(all_blob_files[2], second_blob_file_number);

  // Clean up previous version.
  first_version->Unref();
}

TEST_F(VersionSetTest, LastUnrefFreesOnlyRelocationStateUnlocked) {
  // A Version is destroyed under the DB mutex. When the last reference drops
  // and the Version holds relocation state, only that state is freed without
  // the mutex.
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);
  int unlocked = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "Version::UnrefAndFreeBlobRelocationState:Unlocked", [&](void* arg) {
        auto* db_mutex = static_cast<InstrumentedMutex*>(arg);
        ASSERT_TRUE(db_mutex->TryLock());
        db_mutex->Unlock();
        ++unlocked;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (const bool with_relocation_state : {false, true}) {
    SCOPED_TRACE(with_relocation_state);
    Version* const old_version = cfd->current();
    ASSERT_NE(old_version, nullptr);
    mutex_.Lock();
    old_version->Ref();
    if (with_relocation_state) {
      BlobRelocationDirectoryBuilder directory_builder;
      ASSERT_OK(directory_builder.Add(
          /*origin_file_number=*/77, /*original_value_offset=*/11,
          /*stored_value_size=*/17, kNoCompression));
      ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
      BlobRelocationDirectory directory;
      ASSERT_OK(directory_builder.Finish(&directory));
      std::string encoded_directory;
      directory.EncodeTo(&encoded_directory);
      old_version->storage_info()->SetBlobIndirectionFormatVersion(
          kBlobIndirectionManifestFormatVersion);
      old_version->storage_info()->AddBlobRelocationFile(
          BlobRelocationFileMetaData::Create(BlobRelocationFileAddition(
              /*file_number=*/102, /*file_size=*/4096, std::string(),
              std::string(), encoded_directory, /*tail_size=*/1)));
      old_version->storage_info()->SealBlobRelocationState();
    }
    versions_->TEST_CreateAndAppendVersion(cfd);
    old_version->UnrefAndFreeBlobRelocationState(&mutex_);
    mutex_.Unlock();
    ASSERT_EQ(unlocked, with_relocation_state ? 1 : 0);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(VersionSetTest, IndirectReferenceToUnfencedBlobFileIsNotRelocatable) {
  // A read of a kIndirectBlob reference finds the physical file in the file
  // table of the Version (Version::ResolveBlobPhysicalFile()). A Version
  // without the per-CF format fence has an empty file table. Valid edits never
  // give such a Version a blob file that a kIndirectBlob reference names,
  // because VersionBuilder rejects an indirect-origin blob file without the
  // fence. So this test adds blob file 234 to the storage info by hand, as
  // AddLiveBlobFiles does, and reads a reference whose origin and generation
  // are file 234. The read returns Corruption before it opens any file.
  NewDB();
  ColumnFamilyData* const cfd = versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd, nullptr);
  Version* const version = cfd->current();
  VersionStorageInfo* const storage_info = version->storage_info();
  ASSERT_FALSE(storage_info->HasBlobIndirectionFormat());
  constexpr uint64_t kBlobFileNumber = 234;
  storage_info->AddBlobFile(BlobFileMetaData::Create(
      SharedBlobFileMetaData::Create(kBlobFileNumber, /*total_blob_count=*/1,
                                     /*total_blob_bytes=*/100,
                                     /*checksum_method=*/std::string(),
                                     /*checksum_value=*/std::string()),
      BlobFileMetaData::LinkedSsts(), /*garbage_blob_count=*/0,
      /*garbage_blob_bytes=*/0));
  ASSERT_EQ(storage_info->GetBlobFileTable().size(), 0U);

  std::string encoded;
  BlobIndex::EncodeUnflattenedIndirectBlob(
      &encoded, {.origin_file_number = kBlobFileNumber,
                 .original_value_offset = 100,
                 .stored_value_size = 5,
                 .compression = kNoCompression});
  BlobIndex blob_index;
  ASSERT_OK(blob_index.DecodeFrom(encoded));
  PinnableSlice value;
  const Status status = version->GetBlob(ReadOptions(), "key", blob_index,
                                         /*prefetch_buffer=*/nullptr, &value,
                                         /*bytes_read=*/nullptr);
  ASSERT_EQ(status.code(), Status::kCorruption) << status.ToString();
  ASSERT_NE(
      status.ToString().find("Indirect blob generation is not relocatable"),
      std::string::npos)
      << status.ToString();
}

TEST_F(VersionSetTest, ObsoleteBlobFile) {
  // Initialize the database and add a blob file that is entirely garbage
  // and thus can immediately be marked obsolete.
  NewDB();

  VersionEdit edit;

  constexpr uint64_t blob_file_number = 234;
  constexpr uint64_t total_blob_count = 555;
  constexpr uint64_t total_blob_bytes = 66666;
  constexpr char checksum_method[] = "CRC32";
  constexpr char checksum_value[] = "\x3d\x87\xff\x57";

  edit.AddBlobFile(blob_file_number, total_blob_count, total_blob_bytes,
                   checksum_method, checksum_value);

  edit.AddBlobFileGarbage(blob_file_number, total_blob_count, total_blob_bytes);

  mutex_.Lock();
  Status s = versions_->LogAndApply(
      versions_->GetColumnFamilySet()->GetDefault(), read_options_,
      write_options_, &edit, &mutex_, nullptr);
  mutex_.Unlock();

  ASSERT_OK(s);

  // Make sure blob files from the pending number range are not returned
  // as obsolete.
  {
    std::vector<ObsoleteFileInfo> table_files;
    std::vector<ObsoleteBlobFileInfo> blob_files;
    std::vector<std::string> manifest_files;
    constexpr uint64_t min_pending_output = blob_file_number;

    versions_->GetObsoleteFiles(&table_files, &blob_files, &manifest_files,
                                min_pending_output,
                                std::numeric_limits<uint64_t>::max());

    ASSERT_TRUE(blob_files.empty());
  }

  // Make sure the blob file is returned as obsolete if it's not in the pending
  // range.
  {
    std::vector<ObsoleteFileInfo> table_files;
    std::vector<ObsoleteBlobFileInfo> blob_files;
    std::vector<std::string> manifest_files;
    constexpr uint64_t min_pending_output = blob_file_number + 1;

    versions_->GetObsoleteFiles(&table_files, &blob_files, &manifest_files,
                                min_pending_output,
                                std::numeric_limits<uint64_t>::max());

    ASSERT_EQ(blob_files.size(), 1);
    ASSERT_EQ(blob_files[0].GetBlobFileNumber(), blob_file_number);
  }

  // Make sure it's not returned a second time.
  {
    std::vector<ObsoleteFileInfo> table_files;
    std::vector<ObsoleteBlobFileInfo> blob_files;
    std::vector<std::string> manifest_files;
    constexpr uint64_t min_pending_output = blob_file_number + 1;

    versions_->GetObsoleteFiles(&table_files, &blob_files, &manifest_files,
                                min_pending_output,
                                std::numeric_limits<uint64_t>::max());

    ASSERT_TRUE(blob_files.empty());
  }
}

TEST_F(VersionSetTest, WalEditsNotAppliedToVersion) {
  NewDB();

  constexpr uint64_t kNumWals = 5;

  autovector<std::unique_ptr<VersionEdit>> edits;
  // Add some WALs.
  for (uint64_t i = 1; i <= kNumWals; i++) {
    edits.emplace_back(new VersionEdit);
    // WAL's size equals its log number.
    edits.back()->AddWal(i, WalMetadata(i));
  }
  // Delete the first half of the WALs.
  edits.emplace_back(new VersionEdit);
  edits.back()->DeleteWalsBefore(kNumWals / 2 + 1);

  autovector<Version*> versions;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:NewVersion",
      [&](void* arg) { versions.push_back(static_cast<Version*>(arg)); });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(LogAndApplyToDefaultCF(edits));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Since the edits are all WAL edits, no version should be created.
  ASSERT_EQ(versions.size(), 1);
  ASSERT_EQ(versions[0], nullptr);
}

// Similar to WalEditsNotAppliedToVersion, but contains a non-WAL edit.
TEST_F(VersionSetTest, NonWalEditsAppliedToVersion) {
  NewDB();

  const std::string kDBId = "db_db";
  constexpr uint64_t kNumWals = 5;

  autovector<std::unique_ptr<VersionEdit>> edits;
  // Add some WALs.
  for (uint64_t i = 1; i <= kNumWals; i++) {
    edits.emplace_back(new VersionEdit);
    // WAL's size equals its log number.
    edits.back()->AddWal(i, WalMetadata(i));
  }
  // Delete the first half of the WALs.
  edits.emplace_back(new VersionEdit);
  edits.back()->DeleteWalsBefore(kNumWals / 2 + 1);
  edits.emplace_back(new VersionEdit);
  edits.back()->SetDBId(kDBId);

  autovector<Version*> versions;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:NewVersion",
      [&](void* arg) { versions.push_back(static_cast<Version*>(arg)); });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(LogAndApplyToDefaultCF(edits));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Since the edits are all WAL edits, no version should be created.
  ASSERT_EQ(versions.size(), 1);
  ASSERT_NE(versions[0], nullptr);
}

TEST_F(VersionSetTest, WalAddition) {
  NewDB();

  constexpr WalNumber kLogNumber = 10;
  constexpr uint64_t kSizeInBytes = 111;

  // A WAL is just created.
  {
    VersionEdit edit;
    edit.AddWal(kLogNumber);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kLogNumber).HasSyncedSize());
  }

  // The WAL is synced for several times before closing.
  {
    for (uint64_t size_delta = 100; size_delta > 0; size_delta /= 2) {
      uint64_t size = kSizeInBytes - size_delta;
      WalMetadata wal(size);
      VersionEdit edit;
      edit.AddWal(kLogNumber, wal);

      ASSERT_OK(LogAndApplyToDefaultCF(edit));

      const auto& wals = versions_->GetWalSet().GetWals();
      ASSERT_EQ(wals.size(), 1);
      ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
      ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
      ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), size);
    }
  }

  // The WAL is closed.
  {
    WalMetadata wal(kSizeInBytes);
    VersionEdit edit;
    edit.AddWal(kLogNumber, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), kSizeInBytes);
  }

  // Recover a new VersionSet.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, /*read_only=*/false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), kSizeInBytes);
  }
}

TEST_F(VersionSetTest, WalCloseWithoutSync) {
  NewDB();

  constexpr WalNumber kLogNumber = 10;
  constexpr uint64_t kSizeInBytes = 111;
  constexpr uint64_t kSyncedSizeInBytes = kSizeInBytes / 2;

  // A WAL is just created.
  {
    VersionEdit edit;
    edit.AddWal(kLogNumber);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kLogNumber).HasSyncedSize());
  }

  // The WAL is synced before closing.
  {
    WalMetadata wal(kSyncedSizeInBytes);
    VersionEdit edit;
    edit.AddWal(kLogNumber, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), kSyncedSizeInBytes);
  }

  // A new WAL with larger log number is created,
  // implicitly marking the current WAL closed.
  {
    VersionEdit edit;
    edit.AddWal(kLogNumber + 1);
    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 2);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), kSyncedSizeInBytes);
    ASSERT_TRUE(wals.find(kLogNumber + 1) != wals.end());
    ASSERT_FALSE(wals.at(kLogNumber + 1).HasSyncedSize());
  }

  // Recover a new VersionSet.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 2);
    ASSERT_TRUE(wals.find(kLogNumber) != wals.end());
    ASSERT_TRUE(wals.at(kLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kLogNumber).GetSyncedSizeInBytes(), kSyncedSizeInBytes);
  }
}

TEST_F(VersionSetTest, WalDeletion) {
  NewDB();

  constexpr WalNumber kClosedLogNumber = 10;
  constexpr WalNumber kNonClosedLogNumber = 20;
  constexpr uint64_t kSizeInBytes = 111;

  // Add a non-closed and a closed WAL.
  {
    VersionEdit edit;
    edit.AddWal(kClosedLogNumber, WalMetadata(kSizeInBytes));
    edit.AddWal(kNonClosedLogNumber);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 2);
    ASSERT_TRUE(wals.find(kNonClosedLogNumber) != wals.end());
    ASSERT_TRUE(wals.find(kClosedLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kNonClosedLogNumber).HasSyncedSize());
    ASSERT_TRUE(wals.at(kClosedLogNumber).HasSyncedSize());
    ASSERT_EQ(wals.at(kClosedLogNumber).GetSyncedSizeInBytes(), kSizeInBytes);
  }

  // Delete the closed WAL.
  {
    VersionEdit edit;
    edit.DeleteWalsBefore(kNonClosedLogNumber);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));

    const auto& wals = versions_->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kNonClosedLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kNonClosedLogNumber).HasSyncedSize());
  }

  // Recover a new VersionSet, only the non-closed WAL should show up.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kNonClosedLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kNonClosedLogNumber).HasSyncedSize());
  }

  // Force the creation of a new MANIFEST file,
  // only the non-closed WAL should be written to the new MANIFEST.
  {
    std::vector<WalAddition> wal_additions;
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::WriteCurrentStateToManifest:SaveWal", [&](void* arg) {
          VersionEdit* edit = static_cast<VersionEdit*>(arg);
          ASSERT_TRUE(edit->IsWalAddition());
          for (auto& addition : edit->GetWalAdditions()) {
            wal_additions.push_back(addition);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    CreateNewManifest();

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    ASSERT_EQ(wal_additions.size(), 1);
    ASSERT_EQ(wal_additions[0].GetLogNumber(), kNonClosedLogNumber);
    ASSERT_FALSE(wal_additions[0].GetMetadata().HasSyncedSize());
  }

  // Recover from the new MANIFEST, only the non-closed WAL should show up.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kNonClosedLogNumber) != wals.end());
    ASSERT_FALSE(wals.at(kNonClosedLogNumber).HasSyncedSize());
  }
}

TEST_F(VersionSetTest, WalCreateTwice) {
  NewDB();

  constexpr WalNumber kLogNumber = 10;

  VersionEdit edit;
  edit.AddWal(kLogNumber);

  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  Status s = LogAndApplyToDefaultCF(edit);
  ASSERT_TRUE(s.IsCorruption());
  ASSERT_TRUE(s.ToString().find("WAL 10 is created more than once") !=
              std::string::npos)
      << s.ToString();
}

TEST_F(VersionSetTest, WalCreateAfterClose) {
  NewDB();

  constexpr WalNumber kLogNumber = 10;
  constexpr uint64_t kSizeInBytes = 111;

  {
    // Add a closed WAL.
    VersionEdit edit;
    edit.AddWal(kLogNumber);
    WalMetadata wal(kSizeInBytes);
    edit.AddWal(kLogNumber, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }

  {
    // Create the same WAL again.
    VersionEdit edit;
    edit.AddWal(kLogNumber);

    Status s = LogAndApplyToDefaultCF(edit);
    ASSERT_TRUE(s.IsCorruption());
    ASSERT_TRUE(s.ToString().find("WAL 10 is created more than once") !=
                std::string::npos)
        << s.ToString();
  }
}

TEST_F(VersionSetTest, AddWalWithSmallerSize) {
  NewDB();
  assert(versions_);

  constexpr WalNumber kLogNumber = 10;
  constexpr uint64_t kSizeInBytes = 111;

  {
    // Add a closed WAL.
    VersionEdit edit;
    WalMetadata wal(kSizeInBytes);
    edit.AddWal(kLogNumber, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  // Copy for future comparison.
  const std::map<WalNumber, WalMetadata> wals1 =
      versions_->GetWalSet().GetWals();

  {
    // Add the same WAL with smaller synced size.
    VersionEdit edit;
    WalMetadata wal(kSizeInBytes / 2);
    edit.AddWal(kLogNumber, wal);

    Status s = LogAndApplyToDefaultCF(edit);
    ASSERT_OK(s);
  }
  const std::map<WalNumber, WalMetadata> wals2 =
      versions_->GetWalSet().GetWals();
  ASSERT_EQ(wals1, wals2);
}

TEST_F(VersionSetTest, DeleteWalsBeforeNonExistingWalNumber) {
  NewDB();

  constexpr WalNumber kLogNumber0 = 10;
  constexpr WalNumber kLogNumber1 = 20;
  constexpr WalNumber kNonExistingNumber = 15;
  constexpr uint64_t kSizeInBytes = 111;

  {
    // Add closed WALs.
    VersionEdit edit;
    WalMetadata wal(kSizeInBytes);
    edit.AddWal(kLogNumber0, wal);
    edit.AddWal(kLogNumber1, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }

  {
    // Delete WALs before a non-existing WAL.
    VersionEdit edit;
    edit.DeleteWalsBefore(kNonExistingNumber);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }

  // Recover a new VersionSet, WAL0 is deleted, WAL1 is not.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kLogNumber1) != wals.end());
  }
}

TEST_F(VersionSetTest, DeleteAllWals) {
  NewDB();

  constexpr WalNumber kMaxLogNumber = 10;
  constexpr uint64_t kSizeInBytes = 111;

  {
    // Add a closed WAL.
    VersionEdit edit;
    WalMetadata wal(kSizeInBytes);
    edit.AddWal(kMaxLogNumber, wal);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }

  {
    VersionEdit edit;
    edit.DeleteWalsBefore(kMaxLogNumber + 10);

    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }

  // Recover a new VersionSet, all WALs are deleted.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(new_versions->Recover(column_families_, false));
    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 0);
  }
}

TEST_F(VersionSetTest, AtomicGroupWithWalEdits) {
  NewDB();

  constexpr int kAtomicGroupSize = 7;
  constexpr uint64_t kNumWals = 5;
  const std::string kDBId = "db_db";

  int remaining = kAtomicGroupSize;
  autovector<std::unique_ptr<VersionEdit>> edits;
  // Add 5 WALs.
  for (uint64_t i = 1; i <= kNumWals; i++) {
    edits.emplace_back(new VersionEdit);
    // WAL's size equals its log number.
    edits.back()->AddWal(i, WalMetadata(i));
    edits.back()->MarkAtomicGroup(--remaining);
  }
  // One edit with the min log number set.
  edits.emplace_back(new VersionEdit);
  edits.back()->SetDBId(kDBId);
  edits.back()->MarkAtomicGroup(--remaining);
  // Delete the first added 4 WALs.
  edits.emplace_back(new VersionEdit);
  edits.back()->DeleteWalsBefore(kNumWals);
  edits.back()->MarkAtomicGroup(--remaining);
  ASSERT_EQ(remaining, 0);

  ASSERT_OK(LogAndApplyToDefaultCF(edits));

  // Recover a new VersionSet, the min log number and the last WAL should be
  // kept.
  {
    std::unique_ptr<VersionSet> new_versions(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    std::string db_id;
    ASSERT_OK(
        new_versions->Recover(column_families_, /*read_only=*/false, &db_id));

    ASSERT_EQ(db_id, kDBId);

    const auto& wals = new_versions->GetWalSet().GetWals();
    ASSERT_EQ(wals.size(), 1);
    ASSERT_TRUE(wals.find(kNumWals) != wals.end());
    ASSERT_TRUE(wals.at(kNumWals).HasSyncedSize());
    ASSERT_EQ(wals.at(kNumWals).GetSyncedSizeInBytes(), kNumWals);
  }
}

TEST_F(VersionSetTest, OffpeakTimeInfoTest) {
  Random rnd(test::RandomSeed());

  // Sets off-peak time from 11:30PM to 4:30AM next day.
  // Starting at 1:30PM, use mock sleep to make time pass
  // and see if IsNowOffpeak() returns correctly per time changes
  int now_hour = 13;
  int now_minute = 30;
  versions_->ChangeOffpeakTimeOption("23:30-04:30");

  auto mock_clock = std::make_shared<MockSystemClock>(env_->GetSystemClock());
  // Add some extra random days to current time
  int days = rnd.Uniform(100);
  mock_clock->SetCurrentTime(days * 86400 + now_hour * 3600 + now_minute * 60);
  int64_t now;
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));

  // Starting at 1:30PM. It's not off-peak
  ASSERT_FALSE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Now it's at 4:30PM. Still not off-peak
  mock_clock->MockSleepForSeconds(3 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_FALSE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Now it's at 11:30PM. It's off-peak
  mock_clock->MockSleepForSeconds(7 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Now it's at 2:30AM next day. It's still off-peak
  mock_clock->MockSleepForSeconds(3 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Now it's at 4:30AM. It's still off-peak
  mock_clock->MockSleepForSeconds(2 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Sleep for one more minute. It's at 4:31AM It's no longer off-peak
  mock_clock->MockSleepForSeconds(60);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_FALSE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Entire day offpeak
  versions_->ChangeOffpeakTimeOption("00:00-23:59");
  // It doesn't matter what time it is. It should be just offpeak.
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Mock Sleep for 3 hours. It's still off-peak
  mock_clock->MockSleepForSeconds(3 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Mock Sleep for 20 hours. It's still off-peak
  mock_clock->MockSleepForSeconds(20 * 3600);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Mock Sleep for 59 minutes. It's still off-peak
  mock_clock->MockSleepForSeconds(59 * 60);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Mock Sleep for 59 seconds. It's still off-peak
  mock_clock->MockSleepForSeconds(59);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);

  // Mock Sleep for 1 second (exactly 24h passed). It's still off-peak
  mock_clock->MockSleepForSeconds(1);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);
  // Another second for sanity check
  mock_clock->MockSleepForSeconds(1);
  ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
  ASSERT_TRUE(
      versions_->offpeak_time_option().GetOffpeakTimeInfo(now).is_now_offpeak);
}

TEST_F(VersionSetTest, ManifestTruncateAfterClose) {
  std::string manifest_path;
  VersionEdit edit;

  NewDB();
  ASSERT_OK(LogAndApplyToDefaultCF(edit));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:AfterClose", [&](void*) {
        GetManifestPath(&manifest_path);
        std::unique_ptr<WritableFile> manifest_file;
        EXPECT_OK(env_->ReopenWritableFile(manifest_path, &manifest_file,
                                           EnvOptions()));
        EXPECT_OK(manifest_file->Truncate(0));
        EXPECT_OK(manifest_file->Close());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CloseDB();
  SyncPoint::GetInstance()->DisableProcessing();

  ReopenDB();
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseClean) {
  // Enable content validation, perform normal operations, close.
  // Verify no manifest rotation (file number unchanged).
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  mutable_db_options_.verify_manifest_content_on_close = true;
  mutex_.Lock();
  versions_->UpdatedMutableDbOptions(mutable_db_options_, &mutex_);
  mutex_.Unlock();

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  std::string manifest_path_before;
  GetManifestPath(&manifest_path_before);

  bool content_validation_ran = false;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:BeforeContentValidation",
      [&](void*) { content_validation_ran = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  CloseDB();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Verify content validation actually ran
  ASSERT_TRUE(content_validation_ran);

  // No corruption -- counter should be zero
  ASSERT_EQ(0, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));

  // Manifest path should be unchanged (no rotation)
  std::string manifest_path_after;
  uint64_t manifest_file_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                   &manifest_path_after,
                                   &manifest_file_number));
  ASSERT_EQ(manifest_path_before, manifest_path_after);

  ReopenDB();
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseCorruptRecord) {
  // Enable content validation, corrupt the manifest after closing the writer,
  // verify manifest rotation occurs and DB reopens cleanly.
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  mutable_db_options_.verify_manifest_content_on_close = true;
  mutex_.Lock();
  versions_->UpdatedMutableDbOptions(mutable_db_options_, &mutex_);
  mutex_.Unlock();

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  std::string manifest_path_before;
  GetManifestPath(&manifest_path_before);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:BeforeContentValidation", [&](void*) {
        // Corrupt bytes in the middle of the manifest
        std::string manifest_path;
        GetManifestPath(&manifest_path);
        std::string content;
        Status s = ReadFileToString(env_, manifest_path, &content);
        EXPECT_OK(s);
        if (!s.ok()) {
          return;
        }
        ASSERT_GT(content.size(), 20u);
        // Corrupt several bytes in the middle to break CRC
        for (size_t i = content.size() / 2; i < content.size() / 2 + 8; i++) {
          content[i] ^= 0xFF;
        }
        s = WriteStringToFile(env_, content, manifest_path);
        EXPECT_OK(s);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CloseDB();
  SyncPoint::GetInstance()->DisableProcessing();

  // Corruption detected once, rewrite succeeded
  ASSERT_EQ(1, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));

  // Manifest should have been rotated (new file number)
  std::string manifest_path_after;
  uint64_t manifest_file_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                   &manifest_path_after,
                                   &manifest_file_number));
  ASSERT_NE(manifest_path_before, manifest_path_after);

  // DB should reopen cleanly with the fresh manifest
  ReopenDB();
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseDisabled) {
  // Default (option disabled), corrupt manifest after writer close,
  // verify no rotation occurred -- corrupt manifest persists.
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  // verify_manifest_content_on_close defaults to false

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  std::string manifest_path_before;
  GetManifestPath(&manifest_path_before);

  bool content_validation_ran = false;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:BeforeContentValidation",
      [&](void*) { content_validation_ran = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  CloseDB();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_FALSE(content_validation_ran);

  // Validation disabled -- counter should be zero
  ASSERT_EQ(0, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));

  // Manifest path should be unchanged (no rotation since validation is off)
  std::string manifest_path_after;
  uint64_t manifest_file_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                   &manifest_path_after,
                                   &manifest_file_number));
  ASSERT_EQ(manifest_path_before, manifest_path_after);
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseSizeCheckFails) {
  // Truncate manifest so size check fails first.
  // Verify recovery happens via size-check path. Content validation still
  // runs afterward on the freshly rewritten manifest.
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  mutable_db_options_.verify_manifest_content_on_close = true;
  mutex_.Lock();
  versions_->UpdatedMutableDbOptions(mutable_db_options_, &mutex_);
  mutex_.Unlock();

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  std::string manifest_path_before;
  GetManifestPath(&manifest_path_before);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:AfterClose", [&](void*) {
        std::string manifest_path;
        GetManifestPath(&manifest_path);
        std::unique_ptr<WritableFile> manifest_file;
        ASSERT_OK(env_->ReopenWritableFile(manifest_path, &manifest_file,
                                           EnvOptions()));
        ASSERT_OK(manifest_file->Truncate(0));
        ASSERT_OK(manifest_file->Close());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(CloseDB());
  SyncPoint::GetInstance()->DisableProcessing();

  // Size check caught the issue; content validation on rewritten manifest
  // should pass -- no content validation failure recorded
  ASSERT_EQ(0, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));

  // Size check should have triggered rotation
  std::string manifest_path_after;
  uint64_t manifest_file_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, fs_.get(), /*is_retry=*/false,
                                   &manifest_path_after,
                                   &manifest_file_number));
  ASSERT_NE(manifest_path_before, manifest_path_after);

  // DB should reopen cleanly
  ReopenDB();
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseCorruptAfterRewrite) {
  // Corrupt the manifest before content validation AND after the rewrite.
  // The loop should detect corruption twice: once triggering a rewrite, and
  // once reporting that the rewritten manifest is also corrupt.
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  mutable_db_options_.verify_manifest_content_on_close = true;
  mutex_.Lock();
  versions_->UpdatedMutableDbOptions(mutable_db_options_, &mutex_);
  mutex_.Unlock();

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  int io_error_count = 0;
  class IOErrorCountListener : public EventListener {
   public:
    int* count;
    explicit IOErrorCountListener(int* c) : count(c) {}
    void OnIOError(const IOErrorInfo& /*info*/) override { ++(*count); }
  };
  imm_db_options_.listeners.push_back(
      std::make_shared<IOErrorCountListener>(&io_error_count));

  auto corrupt_current_manifest = [&]() {
    std::string manifest_path;
    GetManifestPath(&manifest_path);
    std::string content;
    ASSERT_OK(ReadFileToString(env_, manifest_path, &content));
    ASSERT_GT(content.size(), 20u);
    for (size_t i = content.size() / 2; i < content.size() / 2 + 8; i++) {
      content[i] ^= 0xFF;
    }
    ASSERT_OK(WriteStringToFile(env_, content, manifest_path));
  };

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // Corrupt before the first content check
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:BeforeContentValidation",
      [&](void*) { corrupt_current_manifest(); });
  // Corrupt again after the rewrite completes
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestDone",
      [&](void*) { corrupt_current_manifest(); });
  SyncPoint::GetInstance()->EnableProcessing();
  mutex_.Lock();
  Status close_s = versions_->Close(nullptr, &mutex_);
  versions_.reset();
  mutex_.Unlock();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Close should report the persistent corruption
  ASSERT_TRUE(close_s.IsCorruption()) << close_s.ToString();

  // OnIOError should have fired twice (once per corrupt detection)
  ASSERT_EQ(io_error_count, 2);

  // Validation failure counter should match
  ASSERT_EQ(2, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));
}

TEST_F(VersionSetTest, ManifestContentValidationOnCloseOpenFails) {
  // Delete the manifest before content validation so it can't be opened.
  // Close() should surface the I/O error to the caller.
  NewDB();
  auto stats = CreateDBStatistics();
  imm_db_options_.statistics = stats;
  mutable_db_options_.verify_manifest_content_on_close = true;
  mutex_.Lock();
  versions_->UpdatedMutableDbOptions(mutable_db_options_, &mutex_);
  mutex_.Unlock();

  VersionEdit edit;
  ASSERT_OK(LogAndApplyToDefaultCF(edit));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::Close:BeforeContentValidation", [&](void*) {
        std::string manifest_path;
        GetManifestPath(&manifest_path);
        ASSERT_OK(env_->DeleteFile(manifest_path));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  mutex_.Lock();
  Status close_s = versions_->Close(nullptr, &mutex_);
  versions_.reset();
  mutex_.Unlock();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_TRUE(close_s.IsIOError()) << close_s.ToString();

  // File couldn't be opened -- no content validation ran
  ASSERT_EQ(0, stats->getTickerCount(MANIFEST_VALIDATION_FAILURE_COUNT));
}

TEST_F(VersionStorageInfoTest, AddRangeDeletionCompensatedFileSize) {
  // Tests that compensated range deletion size is added to compensated file
  // size.
  Add(4, 100U, "1", "2", 100U, kInvalidBlobFileNumber, 1000U);

  UpdateVersionStorageInfo();

  auto meta = vstorage_.GetFileMetaDataByNumber(100U);
  ASSERT_EQ(meta->compensated_file_size, 100U + 1000U);
}

class VersionSetWithTimestampTest : public VersionSetTest {
 public:
  static const std::string kNewCfName;

  explicit VersionSetWithTimestampTest() : VersionSetTest() {}

  void SetUp() override {
    NewDB();
    Options options;
    options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    cfd_ = CreateColumnFamily(kNewCfName, options);
    EXPECT_NE(nullptr, cfd_);
    column_families_.emplace_back(kNewCfName, options);
  }

  void TearDown() override {
    for (auto* e : edits_) {
      delete e;
    }
    edits_.clear();
  }

  void GenVersionEditsToSetFullHistoryTsLow(
      const std::vector<uint64_t>& ts_lbs) {
    for (const auto ts_lb : ts_lbs) {
      VersionEdit* edit = new VersionEdit;
      edit->SetColumnFamily(cfd_->GetID());
      std::string ts_str = test::EncodeInt(ts_lb);
      edit->SetFullHistoryTsLow(ts_str);
      edits_.emplace_back(edit);
    }
  }

  void VerifyFullHistoryTsLow(uint64_t expected_ts_low) {
    std::unique_ptr<VersionSet> vset(new VersionSet(
        dbname_, &imm_db_options_, mutable_db_options_, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*unchanging=*/false));
    ASSERT_OK(vset->Recover(column_families_, /*read_only=*/false,
                            /*db_id=*/nullptr));
    for (auto* cfd : *(vset->GetColumnFamilySet())) {
      ASSERT_NE(nullptr, cfd);
      if (cfd->GetName() == kNewCfName) {
        ASSERT_EQ(test::EncodeInt(expected_ts_low), cfd->GetFullHistoryTsLow());
      } else {
        ASSERT_TRUE(cfd->GetFullHistoryTsLow().empty());
      }
    }
  }

  void DoTest(const std::vector<uint64_t>& ts_lbs) {
    if (ts_lbs.empty()) {
      return;
    }

    GenVersionEditsToSetFullHistoryTsLow(ts_lbs);

    Status s;
    mutex_.Lock();
    s = versions_->LogAndApply(cfd_, read_options_, write_options_, edits_,
                               &mutex_, nullptr);
    mutex_.Unlock();
    ASSERT_OK(s);
    VerifyFullHistoryTsLow(*std::max_element(ts_lbs.begin(), ts_lbs.end()));
  }

 protected:
  ColumnFamilyData* cfd_{nullptr};
  // edits_ must contain and own pointers to heap-alloc VersionEdit objects.
  autovector<VersionEdit*> edits_;

 private:
  const ReadOptions read_options_;
};

const std::string VersionSetWithTimestampTest::kNewCfName("new_cf");

TEST_F(VersionSetWithTimestampTest, SetFullHistoryTsLbOnce) {
  constexpr uint64_t kTsLow = 100;
  DoTest({kTsLow});
}

// Simulate the application increasing full_history_ts_low.
TEST_F(VersionSetWithTimestampTest, IncreaseFullHistoryTsLb) {
  const std::vector<uint64_t> ts_lbs = {100, 101, 102, 103};
  DoTest(ts_lbs);
}

// Simulate the application trying to decrease full_history_ts_low
// unsuccessfully. If the application calls public API sequentially to
// decrease the lower bound ts, RocksDB will return an InvalidArgument
// status before involving VersionSet. Only when multiple threads trying
// to decrease the lower bound concurrently will this case ever happen. Even
// so, the lower bound cannot be decreased. The application will be notified
// via return value of the API.
TEST_F(VersionSetWithTimestampTest, TryDecreaseFullHistoryTsLb) {
  const std::vector<uint64_t> ts_lbs = {103, 102, 101, 100};
  DoTest(ts_lbs);
}

class VersionSetAtomicGroupTest : public VersionSetTestBase,
                                  public testing::Test {
 public:
  VersionSetAtomicGroupTest()
      : VersionSetTestBase("version_set_atomic_group_test") {}

  explicit VersionSetAtomicGroupTest(const std::string& name)
      : VersionSetTestBase(name) {}

  void SetUp() override {
    PrepareManifest(&column_families_, &last_seqno_, &log_writer_);
    SetupTestSyncPoints();
  }

  void SetupValidAtomicGroup(int atomic_group_size) {
    edits_.resize(atomic_group_size);
    int remaining = atomic_group_size;
    for (size_t i = 0; i != edits_.size(); ++i) {
      edits_[i].SetLogNumber(0);
      edits_[i].SetNextFile(2);
      edits_[i].MarkAtomicGroup(--remaining);
      edits_[i].SetLastSequence(last_seqno_++);
    }
    CreateCurrentFile();
  }

  void SetupIncompleteTrailingAtomicGroup(int atomic_group_size) {
    edits_.resize(atomic_group_size);
    int remaining = atomic_group_size;
    for (size_t i = 0; i != edits_.size(); ++i) {
      edits_[i].SetLogNumber(0);
      edits_[i].SetNextFile(2);
      edits_[i].MarkAtomicGroup(--remaining);
      edits_[i].SetLastSequence(last_seqno_++);
    }
    CreateCurrentFile();
  }

  void SetupCorruptedAtomicGroup(int atomic_group_size) {
    edits_.resize(atomic_group_size);
    int remaining = atomic_group_size;
    for (size_t i = 0; i != edits_.size(); ++i) {
      edits_[i].SetLogNumber(0);
      edits_[i].SetNextFile(2);
      if (i != ((size_t)atomic_group_size / 2)) {
        edits_[i].MarkAtomicGroup(--remaining);
      }
      edits_[i].SetLastSequence(last_seqno_++);
    }
    CreateCurrentFile();
  }

  void SetupIncorrectAtomicGroup(int atomic_group_size) {
    edits_.resize(atomic_group_size);
    int remaining = atomic_group_size;
    for (size_t i = 0; i != edits_.size(); ++i) {
      edits_[i].SetLogNumber(0);
      edits_[i].SetNextFile(2);
      if (i != 1) {
        edits_[i].MarkAtomicGroup(--remaining);
      } else {
        edits_[i].MarkAtomicGroup(remaining--);
      }
      edits_[i].SetLastSequence(last_seqno_++);
    }
    CreateCurrentFile();
  }

  void SetupTestSyncPoints() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->SetCallBack(
        "AtomicGroupReadBuffer::AddEdit:FirstInAtomicGroup", [&](void* arg) {
          VersionEdit* e = static_cast<VersionEdit*>(arg);
          EXPECT_EQ(edits_.front().DebugString(),
                    e->DebugString());  // compare based on value
          first_in_atomic_group_ = true;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "AtomicGroupReadBuffer::AddEdit:LastInAtomicGroup", [&](void* arg) {
          VersionEdit* e = static_cast<VersionEdit*>(arg);
          EXPECT_EQ(edits_.back().DebugString(),
                    e->DebugString());  // compare based on value
          EXPECT_TRUE(first_in_atomic_group_);
          last_in_atomic_group_ = true;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionEditHandlerBase::Iterate:Finish",
        [&](void* arg) { num_recovered_edits_ = *static_cast<size_t*>(arg); });
    SyncPoint::GetInstance()->SetCallBack(
        "AtomicGroupReadBuffer::AddEdit:AtomicGroup",
        [&](void* /* arg */) { ++num_edits_in_atomic_group_; });
    SyncPoint::GetInstance()->SetCallBack(
        "AtomicGroupReadBuffer::AddEdit:AtomicGroupMixedWithNormalEdits",
        [&](void* arg) { corrupted_edit_ = *static_cast<VersionEdit*>(arg); });
    SyncPoint::GetInstance()->SetCallBack(
        "AtomicGroupReadBuffer::AddEdit:IncorrectAtomicGroupSize",
        [&](void* arg) {
          edit_with_incorrect_group_size_ = *static_cast<VersionEdit*>(arg);
        });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void AddNewEditsToLog(int num_edits) {
    for (int i = 0; i < num_edits; i++) {
      std::string record;
      edits_[i].EncodeTo(&record, 0 /* ts_sz */);
      ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));
    }
  }

  void TearDown() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    log_writer_.reset();
  }

 protected:
  std::vector<ColumnFamilyDescriptor> column_families_;
  SequenceNumber last_seqno_ = 0;
  std::vector<VersionEdit> edits_;
  bool first_in_atomic_group_ = false;
  bool last_in_atomic_group_ = false;
  int num_edits_in_atomic_group_ = 0;
  size_t num_recovered_edits_ = 0;
  VersionEdit corrupted_edit_;
  VersionEdit edit_with_incorrect_group_size_;
  std::unique_ptr<log::Writer> log_writer_;
};

TEST_F(VersionSetAtomicGroupTest, HandleValidAtomicGroupWithVersionSetRecover) {
  const int kAtomicGroupSize = 3;
  SetupValidAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  EXPECT_OK(versions_->Recover(column_families_, false));
  EXPECT_EQ(column_families_.size(),
            versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_TRUE(last_in_atomic_group_);
  EXPECT_EQ(num_initial_edits_ + kAtomicGroupSize, num_recovered_edits_);
}

TEST_F(VersionSetAtomicGroupTest,
       HandleValidAtomicGroupWithReactiveVersionSetRecover) {
  const int kAtomicGroupSize = 3;
  SetupValidAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  EXPECT_EQ(column_families_.size(),
            reactive_versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_TRUE(last_in_atomic_group_);
  // The recover should clean up the replay buffer.
  EXPECT_TRUE(reactive_versions_->TEST_read_edits_in_atomic_group() == 0);
  EXPECT_TRUE(reactive_versions_->replay_buffer().size() == 0);
  EXPECT_EQ(num_initial_edits_ + kAtomicGroupSize, num_recovered_edits_);
}

TEST_F(VersionSetAtomicGroupTest,
       HandleValidAtomicGroupWithReactiveVersionSetReadAndApply) {
  const int kAtomicGroupSize = 3;
  SetupValidAtomicGroup(kAtomicGroupSize);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  EXPECT_EQ(num_initial_edits_, num_recovered_edits_);
  AddNewEditsToLog(kAtomicGroupSize);
  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  EXPECT_OK(reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr));
  mu.Unlock();
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_TRUE(last_in_atomic_group_);
  // The recover should clean up the replay buffer.
  EXPECT_TRUE(reactive_versions_->TEST_read_edits_in_atomic_group() == 0);
  EXPECT_TRUE(reactive_versions_->replay_buffer().size() == 0);
  EXPECT_EQ(kAtomicGroupSize, num_recovered_edits_);
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveVersionSetRejectsDeletionOfAnotherColumnFamilysFile) {
  // Column family 2 deletes relocation file 100 during catch-up. Column family
  // 2 has no live relocation file 100 (it is an SST of column family 1), so
  // the catch-up fails and column family 2 keeps its Version.
  constexpr uint64_t kTableFileNumber = 100;
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({SstInfo(kTableFileNumber, kColumnFamilyName1, "key",
                                 /*epoch_number=*/kTableFileNumber)},
                        &file_metas);
  ASSERT_EQ(file_metas.size(), 1U);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddFile(/*level=*/0, file_metas.front());
  edits_.back().SetNextFile(kTableFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/2);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  ColumnFamilyData* second_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(2);
  ASSERT_NE(second_cfd, nullptr);
  Version* const version_before_collision = second_cfd->current();
  ASSERT_NE(version_before_collision, nullptr);
  ASSERT_EQ(
      version_before_collision->storage_info()->GetBlobRelocationFileMetaData(
          kTableFileNumber),
      nullptr);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/2);
  edits_.back().DeleteBlobRelocationFile(kTableFileNumber);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  Status status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();

  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_NE(status.ToString().find(
                "Blob relocation file deletion names no live file"),
            std::string::npos)
      << status.ToString();
  ASSERT_EQ(second_cfd->current(), version_before_collision);
  ASSERT_EQ(
      second_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
          kTableFileNumber),
      nullptr);
}

TEST_F(VersionSetAtomicGroupTest,
       ReactivePointInTimeFallbackKeepsVersionAndReleasesMutex) {
  table_factory_.reset(NewBlockBasedTableFactory());
  cf_options_.table_factory = table_factory_;
  mutable_cf_options_.table_factory = table_factory_;
  for (auto& column_family : column_families_) {
    column_family.options.table_factory = table_factory_;
  }
  reactive_versions_ = std::make_shared<ReactiveVersionSet>(
      dbname_, &imm_db_options_, mutable_db_options_, env_options_,
      table_cache_.get(), &write_buffer_manager_, &write_controller_,
      /*io_tracer=*/nullptr, /*db_id=*/"test-db",
      /*db_session_id=*/"test-session", /*defer_sst_file_opening=*/false);

  constexpr uint64_t kTableFileNumber = 100;
  constexpr uint64_t kMissingRelocationFileNumber = 101;
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({SstInfo(kTableFileNumber, kColumnFamilyName1, "key",
                                 /*epoch_number=*/kTableFileNumber)},
                        &file_metas);
  ASSERT_EQ(file_metas.size(), 1U);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddFile(/*level=*/0, file_metas.front());
  edits_.back().SetNextFile(kMissingRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  for (uint32_t column_family_id : {1U, 2U}) {
    edits_.emplace_back();
    edits_.back().SetColumnFamily(column_family_id);
    edits_.back().SetBlobIndirectionFormatVersion(
        kBlobIndirectionManifestFormatVersion);
    edits_.back().SetLastSequence(last_seqno_++);
  }
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().DeleteFile(/*level=*/0, kTableFileNumber);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kMissingRelocationFileNumber,
      /*file_size=*/4096, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1));
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  size_t decode_unlocked = 0;
  size_t verify_unlocked = 0;
  size_t save_unlocked = 0;
  const auto assert_unlocked = [](void* arg, size_t* count) {
    auto* db_mutex = static_cast<InstrumentedMutex*>(arg);
    ASSERT_NE(db_mutex, nullptr);
    ASSERT_TRUE(db_mutex->TryLock());
    db_mutex->Unlock();
    ++*count;
  };
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::DecodeVersionEdit:Unlocked",
      [&](void* arg) { assert_unlocked(arg, &decode_unlocked); });
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::VerifyBlobRelocationFile:Unlocked",
      [&](void* arg) { assert_unlocked(arg, &verify_unlocked); });
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::SaveVersionTo:Unlocked",
      [&](void* arg) { assert_unlocked(arg, &save_unlocked); });

  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  Status status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_OK(status);
  ASSERT_GT(decode_unlocked, 0U);
  ASSERT_GT(verify_unlocked, 0U);
  ASSERT_GT(save_unlocked, 0U);
  // There is no unlocked hook for builder Apply() and the Version install: they
  // change file reference counts, so they run under the DB mutex. Only the
  // relocation file check inside Apply() runs without it.

  ColumnFamilyData* first_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ASSERT_NE(first_cfd, nullptr);
  ASSERT_TRUE(first_cfd->current()
                  ->storage_info()
                  ->GetFileLocation(kTableFileNumber)
                  .IsValid());
  ASSERT_EQ(first_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                kMissingRelocationFileNumber),
            nullptr);
}

TEST_F(VersionSetAtomicGroupTest,
       RecoveryAcceptsRelocationFileDeletionOfOwnColumnFamily) {
  // Column family 1 adds relocation file 100 and then deletes it, and the
  // MANIFEST repeats the deletion. Replay accepts both deletions: the first
  // one names a live relocation file of column family 1, and the repeat names
  // a file that the builder already deleted. The DB opens without the file.
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  constexpr uint64_t kRelocationFileNumber = 100;
  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kRelocationFileNumber, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1));
  edits_.back().SetNextFile(kRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  for (int i = 0; i < 2; ++i) {
    edits_.emplace_back();
    edits_.back().SetColumnFamily(/*column_family_id=*/1);
    edits_.back().DeleteBlobRelocationFile(kRelocationFileNumber);
    edits_.back().SetLastSequence(last_seqno_++);
  }
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  ASSERT_OK(versions_->Recover(column_families_, /*read_only=*/false));
  ColumnFamilyData* const cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ASSERT_NE(cfd, nullptr);
  ASSERT_TRUE(cfd->current()->storage_info()->HasBlobIndirectionFormat());
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                kRelocationFileNumber),
            nullptr);
}

TEST_F(VersionSetAtomicGroupTest,
       RecoveryRejectsRelocationRecordOfAnotherColumnFamily) {
  // VersionBuilder applies a relocation record to the state of the edit's own
  // column family. Column family 2 deletes relocation file 100, which only
  // column family 1 lists, so replay rejects the record.
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  constexpr uint64_t kRelocationFileNumber = 100;
  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kRelocationFileNumber, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1));
  edits_.back().SetNextFile(kRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/2);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().DeleteBlobRelocationFile(kRelocationFileNumber);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  const Status status =
      versions_->Recover(column_families_, /*read_only=*/false);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_NE(status.ToString().find(
                "Blob relocation file deletion names no live file"),
            std::string::npos)
      << status.ToString();
}

TEST_F(VersionSetAtomicGroupTest,
       RecoveryRejectsLossRecordOfAnotherColumnFamily) {
  // VersionBuilder applies a loss record to the state of the edit's own column
  // family. Column family 2 marks relocation file 100 lost, but only column
  // family 1 lists that file, so replay rejects the record.
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  constexpr uint64_t kRelocationFileNumber = 100;
  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kRelocationFileNumber, /*file_size=*/4096,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      encoded_directory, /*tail_size=*/1));
  edits_.back().SetNextFile(kRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/2);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().MarkBlobPhysicalFileLost(kRelocationFileNumber);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  const Status status =
      versions_->Recover(column_families_, /*read_only=*/false);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_NE(status.ToString().find("Blob relocation loss names no live target"),
            std::string::npos)
      << status.ToString();
}

TEST_F(VersionSetAtomicGroupTest, ReactiveFailedApplyIsFinal) {
  constexpr uint64_t kRelocationFileNumber = 100;
  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  reactive_versions_->SetTrustManifestRecovery(true);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kRelocationFileNumber,
      /*file_size=*/4096, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1));
  edits_.back().DeleteFile(/*level=*/0, /*file=*/999);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  const Status first_status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_TRUE(first_status.IsCorruption()) << first_status.ToString();

  ColumnFamilyData* first_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ASSERT_NE(first_cfd, nullptr);
  ASSERT_EQ(first_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                kRelocationFileNumber),
            nullptr);

  mu.Lock();
  const Status retry_status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_EQ(retry_status.ToString(), first_status.ToString());
  ASSERT_EQ(first_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                kRelocationFileNumber),
            nullptr);
}

// An error from applying a MANIFEST record is final in catch-up (see
// ReactiveVersionSet::resume_after_manifest_read_error_). This test fails the
// apply of an atomic group, and then the primary switches to a new MANIFEST.
// Catch-up still returns the same error and applies no part of the group.
TEST_F(VersionSetAtomicGroupTest,
       ReactiveFailedAtomicReplayStaysFinalAfterManifestSwitch) {
  CreateCurrentFile();
  log_writer_.reset();
  ASSERT_OK(versions_->Recover(column_families_, /*read_only=*/false));

  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  ColumnFamilyData* primary_first_cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ColumnFamilyData* primary_second_cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(2);
  ASSERT_NE(primary_first_cfd, nullptr);
  ASSERT_NE(primary_second_cfd, nullptr);
  edits_.clear();
  edits_.resize(2);
  edits_[0].SetColumnFamily(/*column_family_id=*/1);
  edits_[0].MarkAtomicGroup(/*remaining_entries=*/1);
  edits_[1].SetColumnFamily(/*column_family_id=*/2);
  edits_[1].MarkAtomicGroup(/*remaining_entries=*/0);
  autovector<ColumnFamilyData*> cfds{primary_first_cfd, primary_second_cfd};
  autovector<autovector<VersionEdit*>> edit_lists;
  edit_lists.emplace_back(autovector<VersionEdit*>{&edits_[0]});
  edit_lists.emplace_back(autovector<VersionEdit*>{&edits_[1]});
  InstrumentedMutex primary_mu;
  primary_mu.Lock();
  Status status = versions_->LogAndApply(
      cfds, ReadOptions(), WriteOptions(), edit_lists, &primary_mu,
      /*dir_contains_current_file=*/nullptr,
      /*new_descriptor_log=*/false, /*new_cf_options=*/nullptr,
      /*manifest_wcbs=*/{}, /*pre_cb=*/{},
      /*max_file_opening_threads=*/1);
  primary_mu.Unlock();
  ASSERT_OK(status);

  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandlerBase::Iterate:BeforeApplyAtomicGroupEdit",
      [](void* arg) {
        *static_cast<Status*>(arg) =
            Status::Corruption("injected atomic replay failure");
      });
  InstrumentedMutex reactive_mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  reactive_mu.Lock();
  status = reactive_versions_->ReadAndApply(
      &reactive_mu, &manifest_reader, manifest_reader_status.get(),
      &cfds_changed, /*files_to_delete=*/nullptr);
  reactive_mu.Unlock();
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  const Status apply_status = status;
  ColumnFamilyData* reactive_first_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ASSERT_NE(reactive_first_cfd, nullptr);
  Version* const version_after_failure = reactive_first_cfd->current();

  VersionEdit rotate;
  ColumnFamilyData* primary_default_cfd =
      versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(primary_default_cfd, nullptr);
  primary_mu.Lock();
  status = versions_->LogAndApply(primary_default_cfd, ReadOptions(),
                                  WriteOptions(), &rotate, &primary_mu,
                                  /*dir_contains_current_file=*/nullptr,
                                  /*new_descriptor_log=*/true);
  primary_mu.Unlock();
  ASSERT_OK(status);

  reactive_mu.Lock();
  const Status retry_status = reactive_versions_->ReadAndApply(
      &reactive_mu, &manifest_reader, manifest_reader_status.get(),
      &cfds_changed, /*files_to_delete=*/nullptr);
  reactive_mu.Unlock();
  ASSERT_EQ(retry_status.ToString(), apply_status.ToString());
  ASSERT_EQ(reactive_first_cfd->current(), version_after_failure);
}

TEST_F(VersionSetAtomicGroupTest, ReactiveIdenticalRelocationRepeatIsAccepted) {
  // Catch-up replays a relocation file addition that the builder already has.
  // An identical repeat is accepted.
  constexpr uint64_t kRelocationFileNumber = 100;
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  BlobRelocationFileAddition addition(
      kRelocationFileNumber,
      /*file_size=*/4096, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().AddBlobRelocationFile(addition);
  edits_.back().SetNextFile(kRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  reactive_versions_->SetTrustManifestRecovery(true);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddBlobRelocationFile(addition);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  Status status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_OK(status);
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveManifestSwitchFreesReplacedBuilderUnlocked) {
  // Catch-up applies a relocation file addition to the default column family,
  // so the builder of that column family holds a staged relocation change.
  // When catch-up switches to a new MANIFEST, it replaces that builder. The
  // replaced builder frees its staged relocation change without the DB mutex.
  // For example, relocation file 100 holds one value of blob file 77.
  constexpr uint64_t kRelocationFileNumber = 100;
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  const BlobRelocationFileAddition addition(
      kRelocationFileNumber,
      /*file_size=*/4096, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1);

  // Blob indirection state needs a Block-Based Table writer, as in
  // ReactivePointInTimeFallbackKeepsVersionAndReleasesMutex.
  table_factory_.reset(NewBlockBasedTableFactory());
  cf_options_.table_factory = table_factory_;
  mutable_cf_options_.table_factory = table_factory_;
  for (auto& column_family : column_families_) {
    column_family.options.table_factory = table_factory_;
  }
  CreateCurrentFile();
  log_writer_.reset();
  ASSERT_OK(versions_->Recover(column_families_, /*read_only=*/false));
  // The relocation file does not exist, so catch-up must not check it.
  reactive_versions_->SetTrustManifestRecovery(true);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  ColumnFamilyData* const primary_default_cfd =
      versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(primary_default_cfd, nullptr);
  InstrumentedMutex primary_mu;
  VersionEdit install;
  install.SetColumnFamily(primary_default_cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(addition);
  primary_mu.Lock();
  Status status = versions_->LogAndApply(primary_default_cfd, ReadOptions(),
                                         WriteOptions(), &install, &primary_mu,
                                         /*dir_contains_current_file=*/nullptr,
                                         /*new_descriptor_log=*/false);
  primary_mu.Unlock();
  ASSERT_OK(status);

  InstrumentedMutex reactive_mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  reactive_mu.Lock();
  status = reactive_versions_->ReadAndApply(
      &reactive_mu, &manifest_reader, manifest_reader_status.get(),
      &cfds_changed, /*files_to_delete=*/nullptr);
  reactive_mu.Unlock();
  ASSERT_OK(status);
  ColumnFamilyData* const reactive_default_cfd =
      reactive_versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(reactive_default_cfd, nullptr);
  ASSERT_NE(reactive_default_cfd->current()
                ->storage_info()
                ->GetBlobRelocationFileMetaData(kRelocationFileNumber),
            nullptr);

  VersionEdit rotate;
  primary_mu.Lock();
  status = versions_->LogAndApply(primary_default_cfd, ReadOptions(),
                                  WriteOptions(), &rotate, &primary_mu,
                                  /*dir_contains_current_file=*/nullptr,
                                  /*new_descriptor_log=*/true);
  primary_mu.Unlock();
  ASSERT_OK(status);

  int unlocked_replace_calls = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::ReplaceBuilder:Unlocked", [&](void* arg) {
        auto* const db_mutex = static_cast<InstrumentedMutex*>(arg);
        ASSERT_EQ(db_mutex, &reactive_mu);
        ASSERT_TRUE(db_mutex->TryLock());
        db_mutex->Unlock();
        ++unlocked_replace_calls;
      });
  reactive_mu.Lock();
  status = reactive_versions_->ReadAndApply(
      &reactive_mu, &manifest_reader, manifest_reader_status.get(),
      &cfds_changed, /*files_to_delete=*/nullptr);
  reactive_mu.Unlock();
  ASSERT_OK(status);
  ASSERT_GE(unlocked_replace_calls, 1);
  ASSERT_NE(reactive_default_cfd->current()
                ->storage_info()
                ->GetBlobRelocationFileMetaData(kRelocationFileNumber),
            nullptr);
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveConflictingRelocationRepeatFailsInApply) {
  // Catch-up replays a relocation file addition that differs from the file
  // the builder has, then drops the column family. Apply() compares the repeat
  // and fails with Corruption, so the drop is not applied and the column
  // family keeps the original file.
  constexpr uint64_t kRelocationFileNumber = 100;
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  const BlobRelocationFileAddition original(
      kRelocationFileNumber,
      /*file_size=*/4096, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().AddBlobRelocationFile(original);
  edits_.back().SetNextFile(kRelocationFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  reactive_versions_->SetTrustManifestRecovery(true);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddBlobRelocationFile(BlobRelocationFileAddition(
      kRelocationFileNumber,
      /*file_size=*/8192, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), encoded_directory, /*tail_size=*/1));
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().DropColumnFamily();
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  const Status status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ColumnFamilyData* first_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ASSERT_NE(first_cfd, nullptr);
  const std::shared_ptr<BlobRelocationFileMetaData> metadata =
      first_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
          kRelocationFileNumber);
  ASSERT_NE(metadata, nullptr);
  ASSERT_EQ(metadata->GetFileSize(), 4096U);
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveColumnFamilyDropRemovesChangedPointer) {
  constexpr uint64_t kTableFileNumber = 100;
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({SstInfo(kTableFileNumber, kColumnFamilyName1, "key",
                                 /*epoch_number=*/kTableFileNumber)},
                        &file_metas);
  ASSERT_EQ(file_metas.size(), 1U);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddFile(/*level=*/0, file_metas.front());
  edits_.back().SetNextFile(kTableFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/2);
  edits_.back().SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().SetLogNumber(7);
  edits_.back().SetLastSequence(last_seqno_++);
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().DropColumnFamily();
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));

  InstrumentedMutex mu;
  size_t builder_destroyed_unlocked = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::DestroyVersionBuilder:Unlocked", [&](void* arg) {
        auto* db_mutex = static_cast<InstrumentedMutex*>(arg);
        ASSERT_EQ(db_mutex, &mu);
        ASSERT_TRUE(db_mutex->TryLock());
        db_mutex->Unlock();
        ++builder_destroyed_unlocked;
      });

  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  Status status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  mu.Unlock();
  ASSERT_OK(status);
  // The dropped CF's builder staged no relocation change, so it is destroyed
  // under the DB mutex without an unlock.
  ASSERT_EQ(builder_destroyed_unlocked, 0U);
  ASSERT_EQ(reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1),
            nullptr);
  for (ColumnFamilyData* cfd : cfds_changed) {
    ASSERT_NE(cfd->GetID(), 1U);
  }
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveManifestSwitchKeepsSecondaryOnlyColumnFamily) {
  constexpr uint64_t kTableFileNumber = 100;
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({SstInfo(kTableFileNumber, kColumnFamilyName1, "key",
                                 /*epoch_number=*/kTableFileNumber)},
                        &file_metas);
  ASSERT_EQ(file_metas.size(), 1U);

  edits_.clear();
  edits_.emplace_back();
  edits_.back().SetColumnFamily(/*column_family_id=*/1);
  edits_.back().AddFile(/*level=*/0, file_metas.front());
  edits_.back().SetNextFile(kTableFileNumber + 1);
  edits_.back().SetLastSequence(last_seqno_++);
  AddNewEditsToLog(static_cast<int>(edits_.size()));
  CreateCurrentFile();

  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  log_writer_.reset();
  ASSERT_OK(versions_->Recover(column_families_, /*read_only=*/false));
  ColumnFamilyData* primary_first_cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ColumnFamilyData* primary_second_cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(2);
  ASSERT_NE(primary_first_cfd, nullptr);
  ASSERT_NE(primary_second_cfd, nullptr);

  InstrumentedMutex primary_mu;
  primary_first_cfd->Ref();
  VersionEdit drop;
  drop.SetColumnFamily(/*column_family_id=*/1);
  drop.DropColumnFamily();
  primary_mu.Lock();
  Status status = versions_->LogAndApply(primary_first_cfd, ReadOptions(),
                                         WriteOptions(), &drop, &primary_mu,
                                         /*dir_contains_current_file=*/nullptr);
  primary_mu.Unlock();
  ASSERT_OK(status);

  VersionEdit rotate;
  ColumnFamilyData* primary_default_cfd =
      versions_->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(primary_default_cfd, nullptr);
  primary_mu.Lock();
  status = versions_->LogAndApply(primary_default_cfd, ReadOptions(),
                                  WriteOptions(), &rotate, &primary_mu,
                                  /*dir_contains_current_file=*/nullptr,
                                  /*new_descriptor_log=*/true);
  primary_mu.Unlock();
  ASSERT_OK(status);

  InstrumentedMutex reactive_mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  size_t unlocked_candidate_deletions = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::DiscardVersions:Unlocked", [&](void* arg) {
        auto* db_mutex = static_cast<InstrumentedMutex*>(arg);
        ASSERT_NE(db_mutex, nullptr);
        ASSERT_TRUE(db_mutex->TryLock());
        db_mutex->Unlock();
        ++unlocked_candidate_deletions;
      });
  reactive_mu.Lock();
  status = reactive_versions_->ReadAndApply(
      &reactive_mu, &manifest_reader, manifest_reader_status.get(),
      &cfds_changed, /*files_to_delete=*/nullptr);
  reactive_mu.Unlock();
  // The new MANIFEST starts with a complete snapshot, which has no CF 1
  // (dropped on the primary). The secondary still has CF 1, which lists table
  // 100.
  ASSERT_OK(status);
  // Discarded candidates are deleted under the DB mutex. A candidate that is
  // the last owner of its relocation state frees it without the mutex.
  ASSERT_LE(unlocked_candidate_deletions, 1U);

  ColumnFamilyData* reactive_first_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(1);
  ColumnFamilyData* reactive_second_cfd =
      reactive_versions_->GetColumnFamilySet()->GetColumnFamily(2);
  ASSERT_NE(reactive_first_cfd, nullptr);
  ASSERT_NE(reactive_second_cfd, nullptr);
  ASSERT_TRUE(reactive_first_cfd->current()
                  ->storage_info()
                  ->GetFileLocation(kTableFileNumber)
                  .IsValid());

  primary_mu.Lock();
  primary_first_cfd->UnrefAndTryDelete();
  primary_mu.Unlock();
}

TEST_F(VersionSetAtomicGroupTest,
       ReactiveVersionSetResetsManifestAppendBoundaryOnSwitch) {
  CreateCurrentFile();
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  ASSERT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));

  uint64_t old_manifest_end = 0;
  ASSERT_OK(reactive_versions_->GetManifestAppendBoundary(&old_manifest_end));
  ASSERT_GT(old_manifest_end, 0);
  log_writer_.reset();

  constexpr uint64_t kNewManifestFileNumber = 2;
  const std::string new_manifest_path =
      DescriptorFileName(dbname_, kNewManifestFileNumber);
  std::unique_ptr<WritableFileWriter> file_writer;
  ASSERT_OK(WritableFileWriter::Create(
      fs_, new_manifest_path, fs_->OptimizeForManifestWrite(env_options_),
      &file_writer, nullptr));
  log::Writer new_manifest_writer(std::move(file_writer), /*log_number=*/0,
                                  /*recycle_log_files=*/false);

  edits_.emplace_back();
  VersionEdit& incomplete_edit = edits_.back();
  incomplete_edit.SetLogNumber(0);
  incomplete_edit.SetNextFile(kNewManifestFileNumber + 1);
  incomplete_edit.SetLastSequence(last_seqno_++);
  incomplete_edit.SetDBId(std::string(2 * log::kBlockSize, 'x'));
  incomplete_edit.MarkAtomicGroup(1);
  std::string record;
  ASSERT_TRUE(incomplete_edit.EncodeTo(&record, 0));
  ASSERT_OK(new_manifest_writer.AddRecord(WriteOptions(), record));
  ASSERT_OK(new_manifest_writer.Close(WriteOptions()));

  uint64_t new_manifest_size = 0;
  ASSERT_OK(fs_->GetFileSize(new_manifest_path, IOOptions(), &new_manifest_size,
                             nullptr));
  ASSERT_GE(new_manifest_size, old_manifest_end);
  ASSERT_OK(SetCurrentFile(WriteOptions(), fs_.get(), dbname_,
                           kNewManifestFileNumber, Temperature::kUnknown,
                           /*dir_contains_current_file=*/nullptr));

  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  uint64_t new_manifest_end = 0;
  Status boundary_status;
  mu.Lock();
  Status read_status = reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr);
  if (read_status.ok()) {
    boundary_status =
        reactive_versions_->GetManifestAppendBoundary(&new_manifest_end);
  }
  mu.Unlock();

  ASSERT_OK(read_status);
  ASSERT_EQ(1, reactive_versions_->TEST_read_edits_in_atomic_group());
  ASSERT_TRUE(boundary_status.IsCorruption()) << boundary_status.ToString();
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncompleteTrailingAtomicGroupWithVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  const int kNumberOfPersistedVersionEdits = kAtomicGroupSize - 1;
  SetupIncompleteTrailingAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kNumberOfPersistedVersionEdits);
  EXPECT_OK(versions_->Recover(column_families_, false));
  EXPECT_EQ(column_families_.size(),
            versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_FALSE(last_in_atomic_group_);
  EXPECT_EQ(kNumberOfPersistedVersionEdits, num_edits_in_atomic_group_);
  EXPECT_EQ(num_initial_edits_, num_recovered_edits_);
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncompleteTrailingAtomicGroupWithReactiveVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  const int kNumberOfPersistedVersionEdits = kAtomicGroupSize - 1;
  SetupIncompleteTrailingAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kNumberOfPersistedVersionEdits);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  EXPECT_EQ(column_families_.size(),
            reactive_versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_FALSE(last_in_atomic_group_);
  EXPECT_EQ(kNumberOfPersistedVersionEdits, num_edits_in_atomic_group_);
  // Reactive version set should store the edits in the replay buffer.
  EXPECT_TRUE(reactive_versions_->TEST_read_edits_in_atomic_group() ==
              kNumberOfPersistedVersionEdits);
  EXPECT_TRUE(reactive_versions_->replay_buffer().size() == kAtomicGroupSize);
  // Write the last record. The reactive version set should now apply all
  // edits.
  std::string last_record;
  edits_[kAtomicGroupSize - 1].EncodeTo(&last_record);
  EXPECT_OK(log_writer_->AddRecord(WriteOptions(), last_record));
  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  EXPECT_OK(reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr));
  mu.Unlock();
  // Reactive version set should be empty now.
  EXPECT_TRUE(reactive_versions_->TEST_read_edits_in_atomic_group() == 0);
  EXPECT_TRUE(reactive_versions_->replay_buffer().size() == 0);
  EXPECT_EQ(num_initial_edits_, num_recovered_edits_);
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncompleteTrailingAtomicGroupWithReactiveVersionSetReadAndApply) {
  const int kAtomicGroupSize = 4;
  const int kNumberOfPersistedVersionEdits = kAtomicGroupSize - 1;
  SetupIncompleteTrailingAtomicGroup(kAtomicGroupSize);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  // No edits in an atomic group.
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  EXPECT_EQ(column_families_.size(),
            reactive_versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_EQ(num_initial_edits_, num_recovered_edits_);
  // Write a few edits in an atomic group.
  AddNewEditsToLog(kNumberOfPersistedVersionEdits);
  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  mu.Lock();
  EXPECT_OK(reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr));
  mu.Unlock();
  EXPECT_TRUE(first_in_atomic_group_);
  EXPECT_FALSE(last_in_atomic_group_);
  EXPECT_EQ(kNumberOfPersistedVersionEdits, num_edits_in_atomic_group_);
  // Reactive version set should store the edits in the replay buffer.
  EXPECT_TRUE(reactive_versions_->TEST_read_edits_in_atomic_group() ==
              kNumberOfPersistedVersionEdits);
  EXPECT_TRUE(reactive_versions_->replay_buffer().size() == kAtomicGroupSize);
}

TEST_F(VersionSetAtomicGroupTest,
       HandleCorruptedAtomicGroupWithVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  SetupCorruptedAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  EXPECT_NOK(versions_->Recover(column_families_, false));
  EXPECT_EQ(column_families_.size(),
            versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_EQ(edits_[kAtomicGroupSize / 2].DebugString(),
            corrupted_edit_.DebugString());
}

TEST_F(VersionSetAtomicGroupTest,
       HandleCorruptedAtomicGroupWithReactiveVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  SetupCorruptedAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_NOK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                         &manifest_reporter,
                                         &manifest_reader_status));
  EXPECT_EQ(column_families_.size(),
            reactive_versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_EQ(edits_[kAtomicGroupSize / 2].DebugString(),
            corrupted_edit_.DebugString());
}

TEST_F(VersionSetAtomicGroupTest,
       HandleCorruptedAtomicGroupWithReactiveVersionSetReadAndApply) {
  const int kAtomicGroupSize = 4;
  SetupCorruptedAtomicGroup(kAtomicGroupSize);
  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  // Write the corrupted edits.
  AddNewEditsToLog(kAtomicGroupSize);
  mu.Lock();
  EXPECT_NOK(reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr));
  mu.Unlock();
  EXPECT_EQ(edits_[kAtomicGroupSize / 2].DebugString(),
            corrupted_edit_.DebugString());
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncorrectAtomicGroupSizeWithVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  SetupIncorrectAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  EXPECT_NOK(versions_->Recover(column_families_, false));
  EXPECT_EQ(column_families_.size(),
            versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_EQ(edits_[1].DebugString(),
            edit_with_incorrect_group_size_.DebugString());
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncorrectAtomicGroupSizeWithReactiveVersionSetRecover) {
  const int kAtomicGroupSize = 4;
  SetupIncorrectAtomicGroup(kAtomicGroupSize);
  AddNewEditsToLog(kAtomicGroupSize);
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_NOK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                         &manifest_reporter,
                                         &manifest_reader_status));
  EXPECT_EQ(column_families_.size(),
            reactive_versions_->GetColumnFamilySet()->NumberOfColumnFamilies());
  EXPECT_EQ(edits_[1].DebugString(),
            edit_with_incorrect_group_size_.DebugString());
}

TEST_F(VersionSetAtomicGroupTest,
       HandleIncorrectAtomicGroupSizeWithReactiveVersionSetReadAndApply) {
  const int kAtomicGroupSize = 4;
  SetupIncorrectAtomicGroup(kAtomicGroupSize);
  InstrumentedMutex mu;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  std::unique_ptr<log::FragmentBufferedReader> manifest_reader;
  std::unique_ptr<log::Reader::Reporter> manifest_reporter;
  std::unique_ptr<Status> manifest_reader_status;
  EXPECT_OK(reactive_versions_->Recover(column_families_, &manifest_reader,
                                        &manifest_reporter,
                                        &manifest_reader_status));
  AddNewEditsToLog(kAtomicGroupSize);
  mu.Lock();
  EXPECT_NOK(reactive_versions_->ReadAndApply(
      &mu, &manifest_reader, manifest_reader_status.get(), &cfds_changed,
      /*files_to_delete=*/nullptr));
  mu.Unlock();
  EXPECT_EQ(edits_[1].DebugString(),
            edit_with_incorrect_group_size_.DebugString());
}

class AtomicGroupBestEffortRecoveryTest : public VersionSetAtomicGroupTest {
 public:
  AtomicGroupBestEffortRecoveryTest()
      : VersionSetAtomicGroupTest("atomic_group_best_effort_recovery_test") {}
};

TEST_F(AtomicGroupBestEffortRecoveryTest,
       HandleAtomicGroupUpdatesValidInitially) {
  // One AtomicGroup contains updates that are valid at the outset.
  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    bool has_missing_table_file;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_FALSE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(file_metas.size(), all_table_files.size());
}

TEST_F(AtomicGroupBestEffortRecoveryTest, HandleAtomicGroupUpdatesValidLater) {
  // One AtomicGroup contains updates that become valid after applying further
  // updates.

  // `SetupTestSyncPoints()` creates sync points that assume there is only one
  // AtomicGroup, which is not the case in this test.
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    if (cfid == kNumColumnFamilies - 1) {
      // Corrupt the number of the last file.
      file_metas[cfid].fd.packed_number_and_path_id =
          PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
    }
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    // Delete the file with the corrupted number.
    VersionEdit fixup_edit;
    fixup_edit.SetColumnFamily(kNumColumnFamilies - 1);
    fixup_edit.DeleteFile(0 /* level */, 20 /* number */);
    assert(log_writer_.get() != nullptr);
    std::string record;
    ASSERT_TRUE(fixup_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));

    // Throw in an impossible AtomicGroup afterwards for extra challenge.
    VersionEdit broken_edit;
    broken_edit.SetColumnFamily(0 /* column_family_id */);
    file_metas[0].fd.packed_number_and_path_id =
        PackFileNumberAndPathId(30 /* number */, 0 /* path_id */);
    broken_edit.AddFile(0 /* level */, file_metas[0]);
    broken_edit.SetLastSequence(++last_seqno_);
    broken_edit.MarkAtomicGroup(0 /* remaining_entries */);
    record.clear();
    ASSERT_TRUE(broken_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));
    assert(log_writer_.get() != nullptr);
  }

  {
    bool has_missing_table_file = false;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_TRUE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(file_metas.size() - 1, all_table_files.size());
}

TEST_F(AtomicGroupBestEffortRecoveryTest, HandleAtomicGroupUpdatesInvalid) {
  // One AtomicGroup contains updates that never become valid.
  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    if (cfid == kNumColumnFamilies - 1) {
      // Corrupt the number of the last file.
      file_metas[cfid].fd.packed_number_and_path_id =
          PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
    }
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    bool has_missing_table_file = false;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_TRUE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(AtomicGroupBestEffortRecoveryTest,
       HandleAtomicGroupUpdatesValidTooLate) {
  // One AtomicGroup contains updates that become valid after the next
  // AtomicGroup is reached, which is too late.

  // `SetupTestSyncPoints()` creates sync points that assume there is only one
  // AtomicGroup, which is not the case in this test.
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    if (cfid == kNumColumnFamilies - 1) {
      // Corrupt the number of the last file.
      file_metas[cfid].fd.packed_number_and_path_id =
          PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
    }
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    // Delete the file with the corrupted number. But bundle it in an
    // AtomicGroup with an update that can never be applied.
    VersionEdit broken_edit;
    broken_edit.SetColumnFamily(0 /* column_family_id */);
    file_metas[0].fd.packed_number_and_path_id =
        PackFileNumberAndPathId(30 /* number */, 0 /* path_id */);
    broken_edit.AddFile(0 /* level */, file_metas[0]);
    broken_edit.SetLastSequence(++last_seqno_);
    broken_edit.MarkAtomicGroup(1 /* remaining_entries */);
    std::string record;
    ASSERT_TRUE(broken_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));

    VersionEdit fixup_edit;
    fixup_edit.SetColumnFamily(kNumColumnFamilies - 1);
    fixup_edit.DeleteFile(0 /* level */, 20 /* number */);
    fixup_edit.MarkAtomicGroup(0 /* remaining_entries */);
    record.clear();
    ASSERT_TRUE(fixup_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));
    assert(log_writer_.get() != nullptr);
  }

  {
    bool has_missing_table_file = false;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_TRUE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(AtomicGroupBestEffortRecoveryTest,
       HandleAtomicGroupUpdatesInDuplicateInvalid) {
  // One AtomicGroup has multiple updates for the same CF. One of the earlier
  // updates for this CF can lead to a valid state if applied. But the last
  // update for this CF is invalid so the AtomicGroup must not be recovered.
  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies -
                                  cfid /* remaining_entries */);
  }
  // Here is the unrecoverable update.
  edits_.emplace_back();
  edits_.back().SetColumnFamily(0 /* column_family_id */);
  file_metas[0].fd.packed_number_and_path_id =
      PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
  edits_.back().AddFile(0 /* level */, file_metas[0]);
  edits_.back().SetLastSequence(++last_seqno_);
  edits_.back().MarkAtomicGroup(0 /* remaining_entries */);
  AddNewEditsToLog(kNumColumnFamilies + 1);

  {
    bool has_missing_table_file = false;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_TRUE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(AtomicGroupBestEffortRecoveryTest,
       HandleAtomicGroupMadeWholeByDeletingCf) {
  // One AtomicGroup contains an update that becomes valid when its column
  // family is deleted, making it irrelevant.
  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    if (cfid == kNumColumnFamilies - 1) {
      // Corrupt the number of the last file.
      file_metas[cfid].fd.packed_number_and_path_id =
          PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
    }
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    // Delete the column family with the corrupted file number.
    VersionEdit fixup_edit;
    fixup_edit.DropColumnFamily();
    fixup_edit.SetColumnFamily(kNumColumnFamilies - 1);
    assert(log_writer_.get() != nullptr);
    std::string record;
    ASSERT_TRUE(fixup_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));
  }

  {
    bool has_missing_table_file = false;
    ASSERT_OK(versions_->TryRecover(column_families_, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_FALSE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(file_metas.size() - 1, all_table_files.size());
}

TEST_F(AtomicGroupBestEffortRecoveryTest,
       HandleAtomicGroupMadeWholeAfterNewCf) {
  // One AtomicGroup contains updates that become valid after a new column
  // family is added.
  std::vector<SstInfo> file_infos;
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    int file_number = 10 + cfid;
    file_infos.emplace_back(file_number, column_families_[cfid].name,
                            "" /* key */, 0 /* level */,
                            file_number /* epoch_number */);
  }

  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(file_infos, &file_metas);

  edits_.clear();
  for (int cfid = 0; cfid < kNumColumnFamilies; cfid++) {
    if (cfid == kNumColumnFamilies - 1) {
      // Corrupt the number of the last file.
      file_metas[cfid].fd.packed_number_and_path_id =
          PackFileNumberAndPathId(20 /* number */, 0 /* path_id */);
    }
    edits_.emplace_back();
    edits_.back().SetColumnFamily(cfid);
    edits_.back().AddFile(0 /* level */, file_metas[cfid]);
    edits_.back().SetLastSequence(++last_seqno_);
    edits_.back().MarkAtomicGroup(kNumColumnFamilies - 1 -
                                  cfid /* remaining_entries */);
  }
  AddNewEditsToLog(kNumColumnFamilies);

  {
    // Add a new CF.
    VersionEdit add_cf_edit;
    add_cf_edit.AddColumnFamily("extra_cf");
    add_cf_edit.SetColumnFamily(kNumColumnFamilies);
    std::string record;
    ASSERT_TRUE(add_cf_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));

    // Have the new CF refer to a non-existent file for an extra challenge.
    VersionEdit broken_edit;
    broken_edit.SetColumnFamily(kNumColumnFamilies);
    file_metas[0].fd.packed_number_and_path_id =
        PackFileNumberAndPathId(30 /* number */, 0 /* path_id */);
    broken_edit.AddFile(0 /* level */, file_metas[0]);
    broken_edit.SetLastSequence(++last_seqno_);
    record.clear();
    ASSERT_TRUE(broken_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));

    // This fixes up the first of the two non-existent file references.
    VersionEdit fixup_edit;
    fixup_edit.SetColumnFamily(kNumColumnFamilies - 1);
    fixup_edit.DeleteFile(0 /* level */, 20 /* number */);
    record.clear();
    ASSERT_TRUE(fixup_edit.EncodeTo(&record, 0 /* ts_sz */));
    ASSERT_OK(log_writer_->AddRecord(WriteOptions(), record));
    assert(log_writer_.get() != nullptr);
  }

  {
    bool has_missing_table_file = false;
    std::vector<ColumnFamilyDescriptor> column_families = column_families_;
    column_families.emplace_back("extra_cf", cf_options_);
    ASSERT_OK(versions_->TryRecover(column_families, false /* read_only */,
                                    {DescriptorFileName(1 /* number */)},
                                    nullptr /* db_id */,
                                    &has_missing_table_file));
    ASSERT_TRUE(has_missing_table_file);
  }
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(file_metas.size() - 1, all_table_files.size());
}

class VersionSetTestDropOneCF : public VersionSetTestBase,
                                public testing::TestWithParam<std::string> {
 public:
  VersionSetTestDropOneCF()
      : VersionSetTestBase("version_set_test_drop_one_cf") {}
};

// This test simulates the following execution sequence
// Time  thread1                  bg_flush_thr
//  |                             Prepare version edits (e1,e2,e3) for atomic
//  |                             flush cf1, cf2, cf3
//  |    Enqueue e to drop cfi
//  |    to manifest_writers_
//  |                             Enqueue (e1,e2,e3) to manifest_writers_
//  |
//  |    Apply e,
//  |    cfi.IsDropped() is true
//  |                             Apply (e1,e2,e3),
//  |                             since cfi.IsDropped() == true, we need to
//  |                             drop ei and write the rest to MANIFEST.
//  V
//
//  Repeat the test for i = 1, 2, 3 to simulate dropping the first, middle and
//  last column family in an atomic group.
TEST_P(VersionSetTestDropOneCF, HandleDroppedColumnFamilyInAtomicGroup) {
  const ReadOptions read_options;
  const WriteOptions write_options;

  std::vector<ColumnFamilyDescriptor> column_families;
  SequenceNumber last_seqno;
  std::unique_ptr<log::Writer> log_writer;
  PrepareManifest(&column_families, &last_seqno, &log_writer);
  CreateCurrentFile();

  EXPECT_OK(versions_->Recover(column_families, false /* read_only */));
  EXPECT_EQ(column_families.size(),
            versions_->GetColumnFamilySet()->NumberOfColumnFamilies());

  const int kAtomicGroupSize = 3;
  const std::vector<std::string> non_default_cf_names = {
      kColumnFamilyName1, kColumnFamilyName2, kColumnFamilyName3};

  // Drop one column family
  VersionEdit drop_cf_edit;
  drop_cf_edit.DropColumnFamily();
  const std::string& cf_to_drop_name(GetParam());
  auto cfd_to_drop =
      versions_->GetColumnFamilySet()->GetColumnFamily(cf_to_drop_name);
  ASSERT_NE(nullptr, cfd_to_drop);
  // Increase its refcount because cfd_to_drop is used later, and we need to
  // prevent it from being deleted.
  cfd_to_drop->Ref();
  drop_cf_edit.SetColumnFamily(cfd_to_drop->GetID());
  mutex_.Lock();
  Status s = versions_->LogAndApply(cfd_to_drop, read_options, write_options,
                                    &drop_cf_edit, &mutex_, nullptr);
  mutex_.Unlock();
  ASSERT_OK(s);

  std::vector<VersionEdit> edits(kAtomicGroupSize);
  uint32_t remaining = kAtomicGroupSize;
  size_t i = 0;
  autovector<ColumnFamilyData*> cfds;
  autovector<autovector<VersionEdit*>> edit_lists;
  for (const auto& cf_name : non_default_cf_names) {
    auto cfd = (cf_name != cf_to_drop_name)
                   ? versions_->GetColumnFamilySet()->GetColumnFamily(cf_name)
                   : cfd_to_drop;
    ASSERT_NE(nullptr, cfd);
    cfds.push_back(cfd);
    edits[i].SetColumnFamily(cfd->GetID());
    edits[i].SetLogNumber(0);
    edits[i].SetNextFile(2);
    edits[i].MarkAtomicGroup(--remaining);
    edits[i].SetLastSequence(last_seqno++);
    autovector<VersionEdit*> tmp_edits;
    tmp_edits.push_back(&edits[i]);
    edit_lists.emplace_back(tmp_edits);
    ++i;
  }
  int called = 0;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:CheckOneAtomicGroup", [&](void* arg) {
        std::vector<VersionEdit*>* tmp_edits =
            static_cast<std::vector<VersionEdit*>*>(arg);
        EXPECT_EQ(kAtomicGroupSize - 1, tmp_edits->size());
        for (const auto e : *tmp_edits) {
          bool found = false;
          for (const auto& e2 : edits) {
            if (&e2 == e) {
              found = true;
              break;
            }
          }
          ASSERT_TRUE(found);
        }
        ++called;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  mutex_.Lock();
  s = versions_->LogAndApply(cfds, read_options, write_options, edit_lists,
                             &mutex_, nullptr);
  mutex_.Unlock();
  ASSERT_OK(s);
  ASSERT_EQ(1, called);
  cfd_to_drop->UnrefAndTryDelete();
}

INSTANTIATE_TEST_CASE_P(
    AtomicGroup, VersionSetTestDropOneCF,
    testing::Values(VersionSetTestBase::kColumnFamilyName1,
                    VersionSetTestBase::kColumnFamilyName2,
                    VersionSetTestBase::kColumnFamilyName3));

class EmptyDefaultCfNewManifest : public VersionSetTestBase,
                                  public testing::Test {
 public:
  EmptyDefaultCfNewManifest() : VersionSetTestBase("version_set_new_db_test") {}
  // Emulate DBImpl::NewDB()
  void PrepareManifest(std::vector<ColumnFamilyDescriptor>* /*column_families*/,
                       SequenceNumber* /*last_seqno*/,
                       std::unique_ptr<log::Writer>* log_writer) override {
    assert(log_writer != nullptr);
    VersionEdit new_db;
    new_db.SetLogNumber(0);
    const std::string manifest_path = DescriptorFileName(dbname_, 1);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    Status s = WritableFileWriter::Create(
        fs, manifest_path, fs->OptimizeForManifestWrite(env_options_),
        &file_writer, nullptr);
    ASSERT_OK(s);
    log_writer->reset(new log::Writer(std::move(file_writer), 0, true));
    std::string record;
    ASSERT_TRUE(new_db.EncodeTo(&record));
    s = (*log_writer)->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
    // Create new column family
    VersionEdit new_cf;
    new_cf.AddColumnFamily(VersionSetTestBase::kColumnFamilyName1);
    new_cf.SetColumnFamily(1);
    new_cf.SetLastSequence(2);
    new_cf.SetNextFile(2);
    record.clear();
    ASSERT_TRUE(new_cf.EncodeTo(&record));
    s = (*log_writer)->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }

 protected:
  bool write_dbid_to_manifest_ = false;
  std::unique_ptr<log::Writer> log_writer_;
};

// Create db, create column family. Cf creation will switch to a new MANIFEST.
// Then reopen db, trying to recover.
TEST_F(EmptyDefaultCfNewManifest, Recover) {
  PrepareManifest(nullptr, nullptr, &log_writer_);
  log_writer_.reset();
  CreateCurrentFile();
  std::string manifest_path;
  VerifyManifest(&manifest_path);
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.emplace_back(kDefaultColumnFamilyName, cf_options_);
  column_families.emplace_back(VersionSetTestBase::kColumnFamilyName1,
                               cf_options_);
  std::string db_id;
  bool has_missing_table_file = false;
  Status s = versions_->TryRecoverFromOneManifest(
      manifest_path, column_families, false, &db_id, &has_missing_table_file);
  ASSERT_OK(s);
  ASSERT_FALSE(has_missing_table_file);
}

class VersionSetTestEmptyDb
    : public VersionSetTestBase,
      public testing::TestWithParam<
          std::tuple<bool, bool, std::vector<std::string>>> {
 public:
  static const std::string kUnknownColumnFamilyName;
  VersionSetTestEmptyDb() : VersionSetTestBase("version_set_test_empty_db") {}

 protected:
  void PrepareManifest(std::vector<ColumnFamilyDescriptor>* /*column_families*/,
                       SequenceNumber* /*last_seqno*/,
                       std::unique_ptr<log::Writer>* log_writer) override {
    assert(nullptr != log_writer);
    VersionEdit new_db;
    if (imm_db_options_.write_dbid_to_manifest) {
      ASSERT_OK(SetIdentityFile(WriteOptions(), env_, dbname_,
                                Temperature::kUnknown));
      std::string db_id;
      ASSERT_OK(ReadFileToString(env_, IdentityFileName(dbname_), &db_id));
      // Strip trailing newline if present (old GenerateUniqueId format)
      if (!db_id.empty() && db_id.back() == '\n') {
        db_id.pop_back();
      }
      new_db.SetDBId(db_id);
    }
    const std::string manifest_path = DescriptorFileName(dbname_, 1);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    Status s = WritableFileWriter::Create(
        fs, manifest_path, fs->OptimizeForManifestWrite(env_options_),
        &file_writer, nullptr);
    ASSERT_OK(s);
    {
      log_writer->reset(new log::Writer(std::move(file_writer), 0, false));
      std::string record;
      new_db.EncodeTo(&record);
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      ASSERT_OK(s);
    }
  }

  std::unique_ptr<log::Writer> log_writer_;
};

const std::string VersionSetTestEmptyDb::kUnknownColumnFamilyName = "unknown";

TEST_P(VersionSetTestEmptyDb, OpenFromIncompleteManifest0) {
  imm_db_options_.write_dbid_to_manifest = std::get<0>(GetParam());
  PrepareManifest(nullptr, nullptr, &log_writer_);
  log_writer_.reset();
  CreateCurrentFile();

  std::string manifest_path;
  VerifyManifest(&manifest_path);

  bool read_only = std::get<1>(GetParam());
  const std::vector<std::string> cf_names = std::get<2>(GetParam());

  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    column_families.emplace_back(cf_name, cf_options_);
  }

  std::string db_id;
  bool has_missing_table_file = false;
  Status s = versions_->TryRecoverFromOneManifest(
      manifest_path, column_families, read_only, &db_id,
      &has_missing_table_file);
  auto iter =
      std::find(cf_names.begin(), cf_names.end(), kDefaultColumnFamilyName);
  if (iter == cf_names.end()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else {
    ASSERT_NE(s.ToString().find(manifest_path), std::string::npos);
    ASSERT_TRUE(s.IsCorruption());
  }
}

TEST_P(VersionSetTestEmptyDb, OpenFromIncompleteManifest1) {
  imm_db_options_.write_dbid_to_manifest = std::get<0>(GetParam());
  PrepareManifest(nullptr, nullptr, &log_writer_);
  // Only a subset of column families in the MANIFEST.
  VersionEdit new_cf1;
  new_cf1.AddColumnFamily(VersionSetTestBase::kColumnFamilyName1);
  new_cf1.SetColumnFamily(1);
  Status s;
  {
    std::string record;
    new_cf1.EncodeTo(&record);
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  log_writer_.reset();
  CreateCurrentFile();

  std::string manifest_path;
  VerifyManifest(&manifest_path);

  bool read_only = std::get<1>(GetParam());
  const std::vector<std::string>& cf_names = std::get<2>(GetParam());
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    column_families.emplace_back(cf_name, cf_options_);
  }
  std::string db_id;
  bool has_missing_table_file = false;
  s = versions_->TryRecoverFromOneManifest(manifest_path, column_families,
                                           read_only, &db_id,
                                           &has_missing_table_file);
  auto iter =
      std::find(cf_names.begin(), cf_names.end(), kDefaultColumnFamilyName);
  if (iter == cf_names.end()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else {
    ASSERT_NE(s.ToString().find(manifest_path), std::string::npos);
    ASSERT_TRUE(s.IsCorruption());
  }
}

TEST_P(VersionSetTestEmptyDb, OpenFromInCompleteManifest2) {
  imm_db_options_.write_dbid_to_manifest = std::get<0>(GetParam());
  PrepareManifest(nullptr, nullptr, &log_writer_);
  // Write all column families but no log_number, next_file_number and
  // last_sequence.
  const std::vector<std::string> all_cf_names = {
      kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
      kColumnFamilyName3};
  uint32_t cf_id = 1;
  Status s;
  for (size_t i = 1; i != all_cf_names.size(); ++i) {
    VersionEdit new_cf;
    new_cf.AddColumnFamily(all_cf_names[i]);
    new_cf.SetColumnFamily(cf_id++);
    std::string record;
    ASSERT_TRUE(new_cf.EncodeTo(&record));
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  log_writer_.reset();
  CreateCurrentFile();

  std::string manifest_path;
  VerifyManifest(&manifest_path);

  bool read_only = std::get<1>(GetParam());
  const std::vector<std::string>& cf_names = std::get<2>(GetParam());
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    column_families.emplace_back(cf_name, cf_options_);
  }
  std::string db_id;
  bool has_missing_table_file = false;
  s = versions_->TryRecoverFromOneManifest(manifest_path, column_families,
                                           read_only, &db_id,
                                           &has_missing_table_file);
  auto iter =
      std::find(cf_names.begin(), cf_names.end(), kDefaultColumnFamilyName);
  if (iter == cf_names.end()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else {
    ASSERT_NE(s.ToString().find(manifest_path), std::string::npos);
    ASSERT_TRUE(s.IsCorruption());
  }
}

TEST_P(VersionSetTestEmptyDb, OpenManifestWithUnknownCF) {
  imm_db_options_.write_dbid_to_manifest = std::get<0>(GetParam());
  PrepareManifest(nullptr, nullptr, &log_writer_);
  // Write all column families but no log_number, next_file_number and
  // last_sequence.
  const std::vector<std::string> all_cf_names = {
      kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
      kColumnFamilyName3};
  uint32_t cf_id = 1;
  Status s;
  for (size_t i = 1; i != all_cf_names.size(); ++i) {
    VersionEdit new_cf;
    new_cf.AddColumnFamily(all_cf_names[i]);
    new_cf.SetColumnFamily(cf_id++);
    std::string record;
    ASSERT_TRUE(new_cf.EncodeTo(&record));
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  {
    VersionEdit tmp_edit;
    tmp_edit.SetColumnFamily(4);
    tmp_edit.SetLogNumber(0);
    tmp_edit.SetNextFile(2);
    tmp_edit.SetLastSequence(0);
    std::string record;
    ASSERT_TRUE(tmp_edit.EncodeTo(&record));
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  log_writer_.reset();
  CreateCurrentFile();

  std::string manifest_path;
  VerifyManifest(&manifest_path);

  bool read_only = std::get<1>(GetParam());
  const std::vector<std::string>& cf_names = std::get<2>(GetParam());
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    column_families.emplace_back(cf_name, cf_options_);
  }
  std::string db_id;
  bool has_missing_table_file = false;
  s = versions_->TryRecoverFromOneManifest(manifest_path, column_families,
                                           read_only, &db_id,
                                           &has_missing_table_file);
  auto iter =
      std::find(cf_names.begin(), cf_names.end(), kDefaultColumnFamilyName);
  if (iter == cf_names.end()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else {
    ASSERT_NE(s.ToString().find(manifest_path), std::string::npos);
    ASSERT_TRUE(s.IsCorruption());
  }
}

TEST_P(VersionSetTestEmptyDb, OpenCompleteManifest) {
  imm_db_options_.write_dbid_to_manifest = std::get<0>(GetParam());
  PrepareManifest(nullptr, nullptr, &log_writer_);
  // Write all column families but no log_number, next_file_number and
  // last_sequence.
  const std::vector<std::string> all_cf_names = {
      kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
      kColumnFamilyName3};
  uint32_t cf_id = 1;
  Status s;
  for (size_t i = 1; i != all_cf_names.size(); ++i) {
    VersionEdit new_cf;
    new_cf.AddColumnFamily(all_cf_names[i]);
    new_cf.SetColumnFamily(cf_id++);
    std::string record;
    ASSERT_TRUE(new_cf.EncodeTo(&record));
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  {
    VersionEdit tmp_edit;
    tmp_edit.SetLogNumber(0);
    tmp_edit.SetNextFile(2);
    tmp_edit.SetLastSequence(0);
    std::string record;
    ASSERT_TRUE(tmp_edit.EncodeTo(&record));
    s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }
  log_writer_.reset();
  CreateCurrentFile();

  std::string manifest_path;
  VerifyManifest(&manifest_path);

  bool read_only = std::get<1>(GetParam());
  const std::vector<std::string>& cf_names = std::get<2>(GetParam());
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    column_families.emplace_back(cf_name, cf_options_);
  }
  std::string db_id;
  bool has_missing_table_file = false;
  SaveAndRestore<bool> override_unchanging(&versions_->TEST_unchanging(),
                                           read_only);
  s = versions_->TryRecoverFromOneManifest(manifest_path, column_families,
                                           read_only, &db_id,
                                           &has_missing_table_file);
  auto iter =
      std::find(cf_names.begin(), cf_names.end(), kDefaultColumnFamilyName);
  if (iter == cf_names.end()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else if (read_only) {
    ASSERT_OK(s);
    ASSERT_FALSE(has_missing_table_file);
  } else if (cf_names.size() == all_cf_names.size()) {
    ASSERT_OK(s);
    ASSERT_FALSE(has_missing_table_file);
  } else if (cf_names.size() < all_cf_names.size()) {
    ASSERT_TRUE(s.IsInvalidArgument());
  } else {
    ASSERT_OK(s);
    ASSERT_FALSE(has_missing_table_file);
    ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetColumnFamily(
        kUnknownColumnFamilyName);
    ASSERT_EQ(nullptr, cfd);
  }
}

INSTANTIATE_TEST_CASE_P(
    BestEffortRecovery, VersionSetTestEmptyDb,
    testing::Combine(
        /*write_dbid_to_manifest=*/testing::Bool(),
        /*read_only=*/testing::Bool(),
        /*cf_names=*/
        testing::Values(
            std::vector<std::string>(),
            std::vector<std::string>({kDefaultColumnFamilyName}),
            std::vector<std::string>({VersionSetTestBase::kColumnFamilyName1,
                                      VersionSetTestBase::kColumnFamilyName2,
                                      VersionSetTestBase::kColumnFamilyName3}),
            std::vector<std::string>({kDefaultColumnFamilyName,
                                      VersionSetTestBase::kColumnFamilyName1}),
            std::vector<std::string>({kDefaultColumnFamilyName,
                                      VersionSetTestBase::kColumnFamilyName1,
                                      VersionSetTestBase::kColumnFamilyName2,
                                      VersionSetTestBase::kColumnFamilyName3}),
            std::vector<std::string>(
                {kDefaultColumnFamilyName,
                 VersionSetTestBase::kColumnFamilyName1,
                 VersionSetTestBase::kColumnFamilyName2,
                 VersionSetTestBase::kColumnFamilyName3,
                 VersionSetTestEmptyDb::kUnknownColumnFamilyName}))));

class VersionSetTestMissingFiles : public VersionSetTestBase,
                                   public testing::Test {
 public:
  explicit VersionSetTestMissingFiles(
      const std::string& test_name = "version_set_test_missing_files")
      : VersionSetTestBase(test_name),
        internal_comparator_(
            std::make_shared<InternalKeyComparator>(options_.comparator)) {}

 protected:
  void PrepareManifest(std::vector<ColumnFamilyDescriptor>* column_families,
                       SequenceNumber* last_seqno,
                       std::unique_ptr<log::Writer>* log_writer) override {
    assert(column_families != nullptr);
    assert(last_seqno != nullptr);
    assert(log_writer != nullptr);
    ASSERT_OK(
        SetIdentityFile(WriteOptions(), env_, dbname_, Temperature::kUnknown));
    const std::string manifest = DescriptorFileName(dbname_, 1);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    Status s = WritableFileWriter::Create(
        fs, manifest, fs->OptimizeForManifestWrite(env_options_), &file_writer,
        nullptr);
    ASSERT_OK(s);
    log_writer->reset(new log::Writer(std::move(file_writer), 0, false));
    VersionEdit new_db;
    if (imm_db_options_.write_dbid_to_manifest) {
      std::string db_id;
      ASSERT_OK(ReadFileToString(env_, IdentityFileName(dbname_), &db_id));
      // Strip trailing newline if present (old GenerateUniqueId format)
      if (!db_id.empty() && db_id.back() == '\n') {
        db_id.pop_back();
      }
      new_db.SetDBId(db_id);
    }
    {
      std::string record;
      ASSERT_TRUE(new_db.EncodeTo(&record));
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      ASSERT_OK(s);
    }
    const std::vector<std::string> cf_names = {
        kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
        kColumnFamilyName3};
    uint32_t cf_id = 1;  // default cf id is 0
    cf_options_.table_factory = table_factory_;
    for (const auto& cf_name : cf_names) {
      column_families->emplace_back(cf_name, cf_options_);
      if (cf_name == kDefaultColumnFamilyName) {
        continue;
      }
      VersionEdit new_cf;
      new_cf.AddColumnFamily(cf_name);
      new_cf.SetColumnFamily(cf_id);
      std::string record;
      ASSERT_TRUE(new_cf.EncodeTo(&record));
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      ASSERT_OK(s);

      VersionEdit cf_files;
      cf_files.SetColumnFamily(cf_id);
      cf_files.SetLogNumber(0);
      record.clear();
      ASSERT_TRUE(cf_files.EncodeTo(&record));
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      ASSERT_OK(s);
      ++cf_id;
    }
    SequenceNumber seq = 2;
    {
      VersionEdit edit;
      edit.SetNextFile(7);
      edit.SetLastSequence(seq);
      std::string record;
      ASSERT_TRUE(edit.EncodeTo(&record));
      s = (*log_writer)->AddRecord(WriteOptions(), record);
      ASSERT_OK(s);
    }
    *last_seqno = seq + 1;
  }

  // This method updates last_sequence_.
  void WriteFileAdditionAndDeletionToManifest(
      uint32_t cf, const std::vector<std::pair<int, FileMetaData>>& added_files,
      const std::vector<std::pair<int, uint64_t>>& deleted_files,
      const std::vector<BlobFileAddition>& blob_files = {}) {
    VersionEdit edit;
    edit.SetColumnFamily(cf);
    for (const auto& elem : added_files) {
      int level = elem.first;
      edit.AddFile(level, elem.second);
    }
    for (const auto& elem : deleted_files) {
      int level = elem.first;
      edit.DeleteFile(level, elem.second);
    }
    for (const auto& elem : blob_files) {
      edit.AddBlobFile(elem);
    }
    edit.SetLastSequence(last_seqno_);
    ++last_seqno_;
    assert(log_writer_.get() != nullptr);
    std::string record;
    ASSERT_TRUE(edit.EncodeTo(&record, 0 /* ts_sz */));
    Status s = log_writer_->AddRecord(WriteOptions(), record);
    ASSERT_OK(s);
  }

  std::shared_ptr<InternalKeyComparator> internal_comparator_;
  std::vector<ColumnFamilyDescriptor> column_families_;
  SequenceNumber last_seqno_ = 0;
  std::unique_ptr<log::Writer> log_writer_;
};

TEST_F(VersionSetTestMissingFiles, ManifestFarBehindSst) {
  std::vector<SstInfo> existing_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 100 /* epoch_number */),
      SstInfo(102, kDefaultColumnFamilyName, "b", 102 /* epoch_number */),
      SstInfo(103, kDefaultColumnFamilyName, "c", 103 /* epoch_number */),
      SstInfo(107, kDefaultColumnFamilyName, "d", 107 /* epoch_number */),
      SstInfo(110, kDefaultColumnFamilyName, "e", 110 /* epoch_number */)};
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(existing_files, &file_metas);

  PrepareManifest(&column_families_, &last_seqno_, &log_writer_);
  std::vector<std::pair<int, FileMetaData>> added_files;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);

    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0, 0,
        /* user_defined_timestamps_persisted */ true, /* min timestamp */ "",
        /* max timestamp */ "");
    added_files.emplace_back(0, meta);
  }
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, added_files, std::vector<std::pair<int, uint64_t>>());
  std::vector<std::pair<int, uint64_t>> deleted_files;
  deleted_files.emplace_back(0, 10);
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, std::vector<std::pair<int, FileMetaData>>(), deleted_files);
  log_writer_.reset();
  CreateCurrentFile();
  std::string manifest_path;
  VerifyManifest(&manifest_path);
  std::string db_id;
  bool has_missing_table_file = false;
  Status s = versions_->TryRecoverFromOneManifest(
      manifest_path, column_families_,
      /*read_only=*/false, &db_id, &has_missing_table_file);
  ASSERT_OK(s);
  ASSERT_TRUE(has_missing_table_file);
  for (ColumnFamilyData* cfd : *(versions_->GetColumnFamilySet())) {
    VersionStorageInfo* vstorage = cfd->current()->storage_info();
    const std::vector<FileMetaData*>& files = vstorage->LevelFiles(0);
    ASSERT_TRUE(files.empty());
  }
}

TEST_F(VersionSetTestMissingFiles, ManifestAheadofSst) {
  std::vector<SstInfo> existing_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 0 /* level */,
              100 /* epoch_number */),
      SstInfo(102, kDefaultColumnFamilyName, "b", 0 /* level */,
              102 /* epoch_number */),
      SstInfo(103, kDefaultColumnFamilyName, "c", 0 /* level */,
              103 /* epoch_number */),
      SstInfo(107, kDefaultColumnFamilyName, "d", 0 /* level */,
              107 /* epoch_number */),
      SstInfo(110, kDefaultColumnFamilyName, "e", 0 /* level */,
              110 /* epoch_number */)};
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(existing_files, &file_metas);

  PrepareManifest(&column_families_, &last_seqno_, &log_writer_);
  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 3; i != 5; ++i) {
    added_files.emplace_back(0, file_metas[i]);
  }
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, added_files, std::vector<std::pair<int, uint64_t>>());

  added_files.clear();
  for (uint64_t file_num = 120; file_num < 130; ++file_num) {
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0, 0,
        /* user_defined_timestamps_persisted */ true, /* min timestamp */ "",
        /* max timestamp */ "");
    added_files.emplace_back(0, meta);
  }
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, added_files, std::vector<std::pair<int, uint64_t>>());
  log_writer_.reset();
  CreateCurrentFile();
  std::string manifest_path;
  VerifyManifest(&manifest_path);
  std::string db_id;
  bool has_missing_table_file = false;
  Status s = versions_->TryRecoverFromOneManifest(
      manifest_path, column_families_,
      /*read_only=*/false, &db_id, &has_missing_table_file);
  ASSERT_OK(s);
  ASSERT_TRUE(has_missing_table_file);
  for (ColumnFamilyData* cfd : *(versions_->GetColumnFamilySet())) {
    VersionStorageInfo* vstorage = cfd->current()->storage_info();
    const std::vector<FileMetaData*>& files = vstorage->LevelFiles(0);
    if (cfd->GetName() == kDefaultColumnFamilyName) {
      ASSERT_EQ(2, files.size());
      for (const auto* fmeta : files) {
        if (fmeta->fd.GetNumber() != 107 && fmeta->fd.GetNumber() != 110) {
          ASSERT_FALSE(true);
        }
      }
    } else {
      ASSERT_TRUE(files.empty());
    }
  }
}

TEST_F(VersionSetTestMissingFiles, NoFileMissing) {
  std::vector<SstInfo> existing_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 0 /* level */,
              100 /* epoch_number */),
      SstInfo(102, kDefaultColumnFamilyName, "b", 0 /* level */,
              102 /* epoch_number */),
      SstInfo(103, kDefaultColumnFamilyName, "c", 0 /* level */,
              103 /* epoch_number */),
      SstInfo(107, kDefaultColumnFamilyName, "d", 0 /* level */,
              107 /* epoch_number */),
      SstInfo(110, kDefaultColumnFamilyName, "e", 0 /* level */,
              110 /* epoch_number */)};
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(existing_files, &file_metas);

  PrepareManifest(&column_families_, &last_seqno_, &log_writer_);
  std::vector<std::pair<int, FileMetaData>> added_files;
  added_files.reserve(file_metas.size());
  for (const auto& meta : file_metas) {
    added_files.emplace_back(0, meta);
  }
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, added_files, std::vector<std::pair<int, uint64_t>>());
  std::vector<std::pair<int, uint64_t>> deleted_files;
  deleted_files.emplace_back(/*level=*/0, 100);
  WriteFileAdditionAndDeletionToManifest(
      /*cf=*/0, std::vector<std::pair<int, FileMetaData>>(), deleted_files);
  log_writer_.reset();
  CreateCurrentFile();
  std::string manifest_path;
  VerifyManifest(&manifest_path);
  std::string db_id;
  bool has_missing_table_file = false;
  Status s = versions_->TryRecoverFromOneManifest(
      manifest_path, column_families_,
      /*read_only=*/false, &db_id, &has_missing_table_file);
  ASSERT_OK(s);
  ASSERT_FALSE(has_missing_table_file);
  for (ColumnFamilyData* cfd : *(versions_->GetColumnFamilySet())) {
    VersionStorageInfo* vstorage = cfd->current()->storage_info();
    const std::vector<FileMetaData*>& files = vstorage->LevelFiles(0);
    if (cfd->GetName() == kDefaultColumnFamilyName) {
      ASSERT_EQ(existing_files.size() - deleted_files.size(), files.size());
      bool has_deleted_file = false;
      for (const auto* fmeta : files) {
        if (fmeta->fd.GetNumber() == 100) {
          has_deleted_file = true;
          break;
        }
      }
      ASSERT_FALSE(has_deleted_file);
    } else {
      ASSERT_TRUE(files.empty());
    }
  }
}

TEST_F(VersionSetTestMissingFiles, MinLogNumberToKeep2PC) {
  imm_db_options_.allow_2pc = true;
  NewDB();

  SstInfo sst(100, kDefaultColumnFamilyName, "a", 0 /* level */,
              100 /* epoch_number */);
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles({sst}, &file_metas);

  constexpr WalNumber kMinWalNumberToKeep2PC = 10;
  VersionEdit edit;
  edit.AddFile(0, file_metas[0]);
  edit.SetMinLogNumberToKeep(kMinWalNumberToKeep2PC);
  ASSERT_OK(LogAndApplyToDefaultCF(edit));
  ASSERT_EQ(versions_->min_log_number_to_keep(), kMinWalNumberToKeep2PC);

  for (int i = 0; i < 3; i++) {
    CreateNewManifest();
    ReopenDB();
    ASSERT_EQ(versions_->min_log_number_to_keep(), kMinWalNumberToKeep2PC);
  }
}

class BestEffortsRecoverIncompleteVersionTest
    : public VersionSetTestMissingFiles {
 public:
  BestEffortsRecoverIncompleteVersionTest()
      : VersionSetTestMissingFiles("best_efforts_recover_incomplete_version") {}

  struct BlobInfo {
    uint64_t file_number;
    bool file_missing;
    std::string key;
    std::string blob;
    BlobInfo(uint64_t _file_number, bool _file_missing, std::string _key,
             std::string _blob)
        : file_number(_file_number),
          file_missing(_file_missing),
          key(std::move(_key)),
          blob(std::move(_blob)) {}
  };

  void CreateDummyBlobFiles(const std::vector<BlobInfo>& infos,
                            std::vector<BlobFileAddition>* blob_metas) {
    for (const auto& info : infos) {
      if (!info.file_missing) {
        WriteDummyBlobFile(info.file_number, info.key, info.blob);
      }
      blob_metas->emplace_back(
          info.file_number, 1 /*total_blob_count*/,
          info.key.size() + info.blob.size() /*total_blob_bytes*/,
          "" /*checksum_method*/, "" /*check_sum_value*/);
    }
  }
  // Creates a test blob file that is valid so it can pass the
  // `VersionEditHandlerPointInTime::VerifyBlobFile` check.
  void WriteDummyBlobFile(uint64_t blob_file_number, const Slice& key,
                          const Slice& blob) {
    ImmutableOptions options;
    std::string blob_file_path = BlobFileName(dbname_, blob_file_number);

    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(
        fs_->NewWritableFile(blob_file_path, FileOptions(), &file, nullptr));

    std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
        std::move(file), blob_file_path, FileOptions(), options.clock));

    BlobLogWriter blob_log_writer(std::move(file_writer), options.clock,
                                  /*statistics*/ nullptr, blob_file_number,
                                  /*use_fsync*/ true,
                                  /*do_flush*/ false);

    constexpr ExpirationRange expiration_range;
    BlobLogHeader header(/*column_family_id*/ 0, kNoCompression,
                         /*has_ttl*/ false, expiration_range);
    ASSERT_OK(blob_log_writer.WriteHeader(WriteOptions(), header));
    std::string compressed_blob;
    uint64_t key_offset = 0;
    uint64_t blob_offset = 0;
    ASSERT_OK(blob_log_writer.AddRecord(WriteOptions(), key, blob, &key_offset,
                                        &blob_offset));
    BlobLogFooter footer;
    footer.blob_count = 1;
    footer.expiration_range = expiration_range;
    std::string checksum_method;
    std::string checksum_value;
    ASSERT_OK(blob_log_writer.AppendFooter(WriteOptions(), footer,
                                           &checksum_method, &checksum_value));
  }

  void RecoverFromManifestWithMissingFiles(
      const std::vector<std::pair<int, FileMetaData>>& added_files,
      const std::vector<BlobFileAddition>& blob_files) {
    PrepareManifest(&column_families_, &last_seqno_, &log_writer_);
    WriteFileAdditionAndDeletionToManifest(
        /*cf=*/0, added_files, std::vector<std::pair<int, uint64_t>>(),
        blob_files);
    log_writer_.reset();
    CreateCurrentFile();
    std::string manifest_path;
    VerifyManifest(&manifest_path);
    std::string db_id;
    bool has_missing_table_file = false;
    Status s = versions_->TryRecoverFromOneManifest(
        manifest_path, column_families_,
        /*read_only=*/false, &db_id, &has_missing_table_file);
    ASSERT_OK(s);
    ASSERT_TRUE(has_missing_table_file);
  }
};

TEST_F(BestEffortsRecoverIncompleteVersionTest, NonL0MissingFiles) {
  std::vector<SstInfo> sst_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 1 /* level */,
              100 /* epoch_number */, true /* file_missing */),
      SstInfo(101, kDefaultColumnFamilyName, "a", 0 /* level */,
              101 /* epoch_number */, false /* file_missing */),
      SstInfo(102, kDefaultColumnFamilyName, "a", 0 /* level */,
              102 /* epoch_number */, false /* file_missing */),
  };
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(sst_files, &file_metas);

  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 0; i < sst_files.size(); i++) {
    const auto& info = sst_files[i];
    const auto& meta = file_metas[i];
    added_files.emplace_back(info.level, meta);
  }
  RecoverFromManifestWithMissingFiles(added_files,
                                      std::vector<BlobFileAddition>());
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(BestEffortsRecoverIncompleteVersionTest, MissingNonSuffixL0Files) {
  std::vector<SstInfo> sst_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 1 /* level */,
              100 /* epoch_number */, false /* file_missing */),
      SstInfo(101, kDefaultColumnFamilyName, "a", 0 /* level */,
              101 /* epoch_number */, true /* file_missing */),
      SstInfo(102, kDefaultColumnFamilyName, "a", 0 /* level */,
              102 /* epoch_number */, false /* file_missing */),
  };
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(sst_files, &file_metas);

  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 0; i < sst_files.size(); i++) {
    const auto& info = sst_files[i];
    const auto& meta = file_metas[i];
    added_files.emplace_back(info.level, meta);
  }
  RecoverFromManifestWithMissingFiles(added_files,
                                      std::vector<BlobFileAddition>());
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(BestEffortsRecoverIncompleteVersionTest, MissingBlobFiles) {
  std::vector<SstInfo> sst_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 0 /* level */,
              100 /* epoch_number */, false /* file_missing */,
              102 /*oldest_blob_file_number*/),
      SstInfo(101, kDefaultColumnFamilyName, "a", 0 /* level */,
              101 /* epoch_number */, false /* file_missing */,
              103 /*oldest_blob_file_number*/),
  };
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(sst_files, &file_metas);

  std::vector<BlobInfo> blob_files = {
      BlobInfo(102, true /*file_missing*/, "a", "blob1"),
      BlobInfo(103, true /*file_missing*/, "a", "blob2"),
  };
  std::vector<BlobFileAddition> blob_meta;
  CreateDummyBlobFiles(blob_files, &blob_meta);

  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 0; i < sst_files.size(); i++) {
    const auto& info = sst_files[i];
    const auto& meta = file_metas[i];
    added_files.emplace_back(info.level, meta);
  }
  RecoverFromManifestWithMissingFiles(added_files, blob_meta);
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_TRUE(all_table_files.empty());
}

TEST_F(BestEffortsRecoverIncompleteVersionTest, MissingL0SuffixOnly) {
  std::vector<SstInfo> sst_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 1 /* level */,
              100 /* epoch_number */, false /* file_missing */),
      SstInfo(101, kDefaultColumnFamilyName, "a", 0 /* level */,
              101 /* epoch_number */, false /* file_missing */),
      SstInfo(102, kDefaultColumnFamilyName, "a", 0 /* level */,
              102 /* epoch_number */, true /* file_missing */),
  };
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(sst_files, &file_metas);

  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 0; i < sst_files.size(); i++) {
    const auto& info = sst_files[i];
    const auto& meta = file_metas[i];
    added_files.emplace_back(info.level, meta);
  }
  RecoverFromManifestWithMissingFiles(added_files,
                                      std::vector<BlobFileAddition>());
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(2, all_table_files.size());
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  VersionStorageInfo* vstorage = cfd->current()->storage_info();
  ASSERT_EQ(1, vstorage->LevelFiles(0).size());
  ASSERT_EQ(1, vstorage->LevelFiles(1).size());
}

TEST_F(BestEffortsRecoverIncompleteVersionTest,
       MissingL0SuffixAndTheirBlobFiles) {
  std::vector<SstInfo> sst_files = {
      SstInfo(100, kDefaultColumnFamilyName, "a", 1 /* level */,
              100 /* epoch_number */, false /* file_missing */),
      SstInfo(101, kDefaultColumnFamilyName, "a", 0 /* level */,
              101 /* epoch_number */, false /* file_missing */,
              103 /*oldest_blob_file_number*/),
      SstInfo(102, kDefaultColumnFamilyName, "a", 0 /* level */,
              102 /* epoch_number */, true /* file_missing */,
              104 /*oldest_blob_file_number*/),
  };
  std::vector<FileMetaData> file_metas;
  CreateDummyTableFiles(sst_files, &file_metas);

  std::vector<BlobInfo> blob_files = {
      BlobInfo(103, false /*file_missing*/, "a", "blob1"),
      BlobInfo(104, true /*file_missing*/, "a", "blob2"),
  };
  std::vector<BlobFileAddition> blob_meta;
  CreateDummyBlobFiles(blob_files, &blob_meta);

  std::vector<std::pair<int, FileMetaData>> added_files;
  for (size_t i = 0; i < sst_files.size(); i++) {
    const auto& info = sst_files[i];
    const auto& meta = file_metas[i];
    added_files.emplace_back(info.level, meta);
  }
  RecoverFromManifestWithMissingFiles(added_files, blob_meta);
  std::vector<uint64_t> all_table_files;
  std::vector<uint64_t> all_blob_files;
  versions_->AddLiveFiles(&all_table_files, &all_blob_files);
  ASSERT_EQ(2, all_table_files.size());
  ASSERT_EQ(1, all_blob_files.size());
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  VersionStorageInfo* vstorage = cfd->current()->storage_info();
  ASSERT_EQ(1, vstorage->LevelFiles(0).size());
  ASSERT_EQ(1, vstorage->LevelFiles(1).size());
  ASSERT_EQ(1, vstorage->GetBlobFiles().size());
}

class ChargeFileMetadataTest : public DBTestBase {
 public:
  ChargeFileMetadataTest()
      : DBTestBase("charge_file_metadata_test", /*env_do_fsync=*/true) {}
};

class ChargeFileMetadataTestWithParam
    : public ChargeFileMetadataTest,
      public testing::WithParamInterface<CacheEntryRoleOptions::Decision> {
 public:
  ChargeFileMetadataTestWithParam() = default;
};

INSTANTIATE_TEST_CASE_P(
    ChargeFileMetadataTestWithParam, ChargeFileMetadataTestWithParam,
    ::testing::Values(CacheEntryRoleOptions::Decision::kEnabled,
                      CacheEntryRoleOptions::Decision::kDisabled));

TEST_P(ChargeFileMetadataTestWithParam, Basic) {
  Options options;
  options.level_compaction_dynamic_level_bytes = false;
  BlockBasedTableOptions table_options;
  CacheEntryRoleOptions::Decision charge_file_metadata = GetParam();
  table_options.cache_usage_options.options_overrides.insert(
      {CacheEntryRole::kFileMetadata, {/*.charged = */ charge_file_metadata}});
  std::shared_ptr<TargetCacheChargeTrackingCache<CacheEntryRole::kFileMetadata>>
      file_metadata_charge_only_cache = std::make_shared<
          TargetCacheChargeTrackingCache<CacheEntryRole::kFileMetadata>>(
          NewLRUCache(
              4 * CacheReservationManagerImpl<
                      CacheEntryRole::kFileMetadata>::GetDummyEntrySize(),
              0 /* num_shard_bits */, true /* strict_capacity_limit */));
  table_options.block_cache = file_metadata_charge_only_cache;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  // Create 128 file metadata, each of which is roughly 1024 bytes.
  // This results in 1 *
  // CacheReservationManagerImpl<CacheEntryRole::kFileMetadata>::GetDummyEntrySize()
  // cache reservation for file metadata.
  for (int i = 1; i <= 128; ++i) {
    ASSERT_OK(Put(std::string(1024, 'a'), "va"));
    ASSERT_OK(Put("b", "vb"));
    ASSERT_OK(Flush());
  }
  if (charge_file_metadata == CacheEntryRoleOptions::Decision::kEnabled) {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(),
              1 * CacheReservationManagerImpl<
                      CacheEntryRole::kFileMetadata>::GetDummyEntrySize());

  } else {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(), 0);
  }

  // Create another 128 file metadata.
  // This increases the file metadata cache reservation to 2 *
  // CacheReservationManagerImpl<CacheEntryRole::kFileMetadata>::GetDummyEntrySize().
  for (int i = 1; i <= 128; ++i) {
    ASSERT_OK(Put(std::string(1024, 'a'), "vva"));
    ASSERT_OK(Put("b", "vvb"));
    ASSERT_OK(Flush());
  }
  if (charge_file_metadata == CacheEntryRoleOptions::Decision::kEnabled) {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(),
              2 * CacheReservationManagerImpl<
                      CacheEntryRole::kFileMetadata>::GetDummyEntrySize());
  } else {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(), 0);
  }
  // Compaction will create 1 new file metadata, obsolete and delete all 256
  // file metadata above. This results in 1 *
  // CacheReservationManagerImpl<CacheEntryRole::kFileMetadata>::GetDummyEntrySize()
  // cache reservation for file metadata.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BackgroundCallCompaction:PurgedObsoleteFiles",
        "ChargeFileMetadataTestWithParam::"
        "PreVerifyingCacheReservationRelease"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,1", FilesPerLevel(0));
  TEST_SYNC_POINT(
      "ChargeFileMetadataTestWithParam::PreVerifyingCacheReservationRelease");
  if (charge_file_metadata == CacheEntryRoleOptions::Decision::kEnabled) {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(),
              1 * CacheReservationManagerImpl<
                      CacheEntryRole::kFileMetadata>::GetDummyEntrySize());
  } else {
    EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(), 0);
  }
  SyncPoint::GetInstance()->DisableProcessing();

  // Destroying the db will delete the remaining 1 new file metadata
  // This results in no cache reservation for file metadata.
  Destroy(options);
  EXPECT_EQ(file_metadata_charge_only_cache->GetCacheCharge(),
            0 * CacheReservationManagerImpl<
                    CacheEntryRole::kFileMetadata>::GetDummyEntrySize());

  // Reopen the db with a smaller cache in order to test failure in allocating
  // file metadata due to memory limit based on cache capacity
  file_metadata_charge_only_cache = std::make_shared<
      TargetCacheChargeTrackingCache<CacheEntryRole::kFileMetadata>>(
      NewLRUCache(1 * CacheReservationManagerImpl<
                          CacheEntryRole::kFileMetadata>::GetDummyEntrySize(),
                  0 /* num_shard_bits */, true /* strict_capacity_limit */));
  table_options.block_cache = file_metadata_charge_only_cache;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);
  ASSERT_OK(Put(std::string(1024, 'a'), "va"));
  ASSERT_OK(Put("b", "vb"));
  Status s = Flush();
  if (charge_file_metadata == CacheEntryRoleOptions::Decision::kEnabled) {
    EXPECT_TRUE(s.IsMemoryLimit());
    EXPECT_TRUE(s.ToString().find(
                    kCacheEntryRoleToCamelString[static_cast<std::uint32_t>(
                        CacheEntryRole::kFileMetadata)]) != std::string::npos);
    EXPECT_TRUE(s.ToString().find("memory limit based on cache capacity") !=
                std::string::npos);
  } else {
    EXPECT_TRUE(s.ok());
  }
}

TEST_F(VersionSetTest, IndirectBlobReadRouteSignals) {
  // Checks the signals of Version::ResolveBlobPhysicalFile():
  // - BLOB_DB_INDIRECT_READ_ROUTED goes up by one for each read that finds its
  //   file through a route, and does not change for other reads.
  // - Its Corruption messages name the generation, origin and route target
  //   file numbers, so a LOG line shows which reference failed.
  // For example, relocation file 102 holds the moved values of blob file 77,
  // and route 77 -> 102 sends reads of file 77 to file 102.
  imm_db_options_.statistics = CreateDBStatistics();
  Statistics* const stats = imm_db_options_.statistics.get();
  // The column family reads the raw pointer.
  imm_db_options_.stats = stats;
  NewDB();
  UseBlockBasedWriterForBlobIndirection(
      versions_->GetColumnFamilySet()->GetDefault());
  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/77, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*file_number=*/77));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);
  {
    VersionEdit edit;
    edit.SetBlobIndirectionFormatVersion(kBlobIndirectionManifestFormatVersion);
    edit.AddBlobRelocationFile(BlobRelocationFileAddition(
        /*file_number=*/102, /*file_size=*/4096,
        /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
        encoded_directory, /*tail_size=*/1));
    edit.SetBlobRelocationRoute(BlobRelocationRoute(
        /*source_file_number=*/77, /*physical_file_number=*/102));
    ASSERT_OK(LogAndApplyToDefaultCF(edit));
  }
  Version* const version =
      versions_->GetColumnFamilySet()->GetDefault()->current();
  // Reads the reference with generation number `generation` and origin
  // `origin`. This test DB has no relocation file reader (its table factory is
  // not block-based) and file 102 does not exist on disk, so a read that gets
  // past the route and file lookup fails when it opens the file.
  const auto read = [&](uint64_t generation, uint64_t origin) {
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(&encoded, generation,
                                  {.origin_file_number = origin,
                                   .original_value_offset = 11,
                                   .stored_value_size = 17,
                                   .compression = kNoCompression});
    BlobIndex blob_index;
    EXPECT_OK(blob_index.DecodeFrom(encoded));
    PinnableSlice value;
    return version->GetBlob(ReadOptions(), "key", blob_index,
                            /*prefetch_buffer=*/nullptr, &value,
                            /*bytes_read=*/nullptr);
  };
  const auto routed = [&]() {
    return stats->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED);
  };
  ASSERT_EQ(routed(), 0);

  // A reference to file 77 goes through the route.
  ASSERT_NOK(read(/*generation=*/77, /*origin=*/77));
  ASSERT_EQ(routed(), 1);
  // A flattened reference names file 102 itself: no route.
  ASSERT_NOK(read(/*generation=*/102, /*origin=*/77));
  ASSERT_EQ(routed(), 1);

  // An unknown generation number: the message names the generation and the
  // origin, and there is no route.
  {
    const Status status = read(/*generation=*/999, /*origin=*/999);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("generation 999, origin 999"),
              std::string::npos)
        << status.ToString();
    ASSERT_EQ(status.ToString().find("route target"), std::string::npos)
        << status.ToString();
    ASSERT_EQ(routed(), 1);
  }

  // A route whose target is not a live relocation file. Valid edits cannot
  // make such a route (VersionBuilder checks every route target), so the test
  // changes the file table of this Version directly, then puts it back. The
  // message names the target, for example file 555. The read finds no file,
  // so the ticker does not change.
  {
    BlobFileTable& table =
        const_cast<BlobFileTable&>(version->storage_info()->GetBlobFileTable());
    uint32_t count = 0;
    const uint64_t old_value = table.Find(77, &count);
    ASSERT_TRUE(BlobFileTable::IsRoute(old_value));
    table.Apply({{77, BlobFileTable::RouteValue(555), count}});
    const Status status = read(/*generation=*/77, /*origin=*/77);
    table.Apply({{77, old_value, count}});
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(
        status.ToString().find("generation 77, origin 77, route target 555"),
        std::string::npos)
        << status.ToString();
    ASSERT_EQ(routed(), 1);
  }
}

class BlobIndirectionPropertyTest : public DBTestBase {
 public:
  BlobIndirectionPropertyTest()
      : DBTestBase("blob_indirection_property_test", /*env_do_fsync=*/false) {}
};

TEST_F(BlobIndirectionPropertyTest, FormatVersionAndRoutedReads) {
  // rocksdb.blob-indirection-format-version is the per-CF format fence: 0 for
  // a column family without a fence, and the format version after the first
  // flush with enable_blob_indirection. The fence stays when the option is
  // turned off again. Reads without routes never tick
  // BLOB_DB_INDIRECT_READ_ROUTED.
  Options options = CurrentOptions();
  options.statistics = CreateDBStatistics();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  const auto format_version = [&]() {
    uint64_t value = 0;
    EXPECT_TRUE(db_->GetIntProperty(
        DB::Properties::kBlobIndirectionFormatVersion, &value));
    return value;
  };
  const auto routed = [&]() {
    return options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED);
  };

  // Blob files without blob indirection.
  ASSERT_OK(Put("key1", "value1"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("key1"), "value1");
  ASSERT_EQ(format_version(), 0);
  ASSERT_EQ(routed(), 0);

  options.enable_blob_indirection = true;
  Reopen(options);
  ASSERT_OK(Put("key2", "value2"));
  ASSERT_OK(Flush());
  ASSERT_EQ(format_version(), kBlobIndirectionManifestFormatVersion);
  ASSERT_EQ(Get("key1"), "value1");
  ASSERT_EQ(Get("key2"), "value2");
  ASSERT_EQ(routed(), 0);

  options.enable_blob_indirection = false;
  Reopen(options);
  ASSERT_EQ(format_version(), kBlobIndirectionManifestFormatVersion);
  ASSERT_EQ(Get("key2"), "value2");
}
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
