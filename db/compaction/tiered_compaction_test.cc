//  Copyright (c) Meta Platforms, Inc. and affiliates.
//
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/compaction/compaction.h"
#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/dbformat.h"
#include "db/internal_stats.h"
#include "db/periodic_task_scheduler.h"
#include "db/seqno_to_time_mapping.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/write_controller.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
#include "gtest/gtest.h"
#include "port/port.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/compaction_filter.h"
#include "rocksdb/compaction_job_stats.h"
#include "rocksdb/comparator.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/sst_file_reader.h"
#include "rocksdb/sst_partitioner.h"
#include "rocksdb/statistics.h"
#include "rocksdb/status.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/types.h"
#include "rocksdb/universal_compaction.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/table_properties_collectors.h"
#include "test_util/mock_time_env.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/defer.h"
#include "util/mutexlock.h"
#include "util/random.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {
namespace {
ConfigOptions GetStrictConfigOptions() {
  ConfigOptions config_options;
  config_options.ignore_unknown_options = false;
  config_options.ignore_unsupported_options = false;
  config_options.input_strings_escaped = false;
  return config_options;
}
}  // namespace

class TieredCompactionTest : public DBTestBase {
 public:
  TieredCompactionTest()
      : DBTestBase("tiered_compaction_test", /*env_do_fsync=*/true) {}

 protected:
  std::atomic_bool enable_per_key_placement = true;

  CompactionJobStats job_stats;

  void SetUp() override {
    SyncPoint::GetInstance()->SetCallBack(
        "Compaction::SupportsPerKeyPlacement:Enabled", [&](void* arg) {
          auto supports_per_key_placement = static_cast<bool*>(arg);
          *supports_per_key_placement = enable_per_key_placement;
        });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  const std::vector<InternalStats::CompactionStats>& GetCompactionStats() {
    VersionSet* const versions = dbfull()->GetVersionSet();
    assert(versions);
    assert(versions->GetColumnFamilySet());

    ColumnFamilyData* const cfd = versions->GetColumnFamilySet()->GetDefault();
    assert(cfd);

    const InternalStats* const internal_stats = cfd->internal_stats();
    assert(internal_stats);

    return internal_stats->TEST_GetCompactionStats();
  }

  const InternalStats::CompactionStats& GetPerKeyPlacementCompactionStats() {
    VersionSet* const versions = dbfull()->GetVersionSet();
    assert(versions);
    assert(versions->GetColumnFamilySet());

    ColumnFamilyData* const cfd = versions->GetColumnFamilySet()->GetDefault();
    assert(cfd);

    const InternalStats* const internal_stats = cfd->internal_stats();
    assert(internal_stats);

    return internal_stats->TEST_GetPerKeyPlacementCompactionStats();
  }

  // Verify the compaction stats, the stats are roughly compared
  void VerifyCompactionStats(
      const std::vector<InternalStats::CompactionStats>& expected_stats,
      const InternalStats::CompactionStats& expected_pl_stats,
      size_t output_level, uint64_t num_input_range_del = 0) {
    const std::vector<InternalStats::CompactionStats>& stats =
        GetCompactionStats();
    const size_t kLevels = expected_stats.size();
    ASSERT_EQ(kLevels, stats.size());
    ASSERT_TRUE(output_level < kLevels);

    for (size_t level = 0; level < kLevels; level++) {
      VerifyCompactionStats(stats[level], expected_stats[level]);
    }

    const InternalStats::CompactionStats& pl_stats =
        GetPerKeyPlacementCompactionStats();
    VerifyCompactionStats(pl_stats, expected_pl_stats);

    const auto& output_level_stats = stats[output_level];
    CompactionJobStats expected_job_stats;
    expected_job_stats.cpu_micros = output_level_stats.cpu_micros;
    expected_job_stats.num_input_files =
        output_level_stats.num_input_files_in_output_level +
        output_level_stats.num_input_files_in_non_output_levels;
    expected_job_stats.num_input_records =
        output_level_stats.num_input_records - num_input_range_del;
    expected_job_stats.num_output_files =
        output_level_stats.num_output_files + pl_stats.num_output_files;
    expected_job_stats.num_output_records =
        output_level_stats.num_output_records + pl_stats.num_output_records;
    VerifyCompactionJobStats(job_stats, expected_job_stats);
  }

  void ResetAllStats(std::vector<InternalStats::CompactionStats>& stats,
                     InternalStats::CompactionStats& pl_stats) {
    ASSERT_OK(dbfull()->ResetStats());
    for (auto& level_stats : stats) {
      level_stats.Clear();
    }
    pl_stats.Clear();
  }

  void SetColdTemperature(Options& options) {
    options.last_level_temperature = Temperature::kCold;
  }

 private:
  void VerifyCompactionStats(
      const InternalStats::CompactionStats& stats,
      const InternalStats::CompactionStats& expect_stats) {
    ASSERT_EQ(stats.micros > 0, expect_stats.micros > 0);
    ASSERT_EQ(stats.cpu_micros > 0, expect_stats.cpu_micros > 0);

    // Hard to get consistent byte sizes of SST files.
    // Use ASSERT_NEAR for comparison
    ASSERT_NEAR(stats.bytes_read_non_output_levels * 1.0f,
                expect_stats.bytes_read_non_output_levels * 1.0f,
                stats.bytes_read_non_output_levels * 0.5f);
    ASSERT_NEAR(stats.bytes_read_output_level * 1.0f,
                expect_stats.bytes_read_output_level * 1.0f,
                stats.bytes_read_output_level * 0.5f);
    ASSERT_NEAR(stats.bytes_read_blob * 1.0f,
                expect_stats.bytes_read_blob * 1.0f,
                stats.bytes_read_blob * 0.5f);
    ASSERT_NEAR(stats.bytes_written * 1.0f, expect_stats.bytes_written * 1.0f,
                stats.bytes_written * 0.5f);

    ASSERT_EQ(stats.bytes_moved, expect_stats.bytes_moved);
    ASSERT_EQ(stats.num_input_files_in_non_output_levels,
              expect_stats.num_input_files_in_non_output_levels);
    ASSERT_EQ(stats.num_input_files_in_output_level,
              expect_stats.num_input_files_in_output_level);
    ASSERT_EQ(stats.num_output_files, expect_stats.num_output_files);
    ASSERT_EQ(stats.num_output_files_blob, expect_stats.num_output_files_blob);
    ASSERT_EQ(stats.num_input_records, expect_stats.num_input_records);
    ASSERT_EQ(stats.num_dropped_records, expect_stats.num_dropped_records);
    ASSERT_EQ(stats.num_output_records, expect_stats.num_output_records);

    ASSERT_EQ(stats.count, expect_stats.count);
    for (int i = 0; i < static_cast<int>(CompactionReason::kNumOfReasons);
         i++) {
      ASSERT_EQ(stats.counts[i], expect_stats.counts[i]);
    }
  }

  void VerifyCompactionJobStats(const CompactionJobStats& stats,
                                const CompactionJobStats& expected_stats) {
    ASSERT_EQ(stats.cpu_micros, expected_stats.cpu_micros);
    ASSERT_EQ(stats.num_input_files, expected_stats.num_input_files);
    ASSERT_EQ(stats.num_input_records, expected_stats.num_input_records);
    ASSERT_EQ(job_stats.num_output_files, expected_stats.num_output_files);
    ASSERT_EQ(job_stats.num_output_records, expected_stats.num_output_records);
  }
};

TEST_F(TieredCompactionTest, SequenceBasedTieredStorageUniversal) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kLastLevel = kNumLevels - 1;

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = 0;
  std::vector<SequenceNumber> seq_history;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Install:AfterUpdateCompactionJobStats", [&](void* arg) {
        job_stats.Reset();
        job_stats.Add(*(static_cast<CompactionJobStats*>(arg)));
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<InternalStats::CompactionStats> expect_stats(kNumLevels);
  InternalStats::CompactionStats expect_pl_stats;

  // Put keys in the following way to create overlaps
  // First file from 0 ~ 99
  // Second file from 10 ~ 109
  // ...
  size_t bytes_per_file = 1952;
  uint64_t total_input_key_count = kNumTrigger * kNumKeys;
  uint64_t total_output_key_count = 130;  // 0 ~ 129

  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(i * 10 + j), "value" + std::to_string(i)));
    }
    ASSERT_OK(Flush());

    seq_history.emplace_back(dbfull()->GetLatestSequenceNumber());
    InternalStats::CompactionStats flush_stats(CompactionReason::kFlush, 1);
    flush_stats.cpu_micros = 1;
    flush_stats.micros = 1;
    flush_stats.bytes_written = bytes_per_file;
    flush_stats.num_output_files = 1;
    flush_stats.num_input_records = kNumKeys;
    flush_stats.num_output_records = kNumKeys;
    expect_stats[0].Add(flush_stats);
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // the penultimate level file temperature is not cold, all data are output to
  // the penultimate level.
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  uint64_t bytes_written_penultimate_level =
      GetPerKeyPlacementCompactionStats().bytes_written;

  // TODO - Use designated initializer when c++20 support is required
  {
    InternalStats::CompactionStats last_level_compaction_stats(
        CompactionReason::kUniversalSizeAmplification, 1);
    last_level_compaction_stats.cpu_micros = 1;
    last_level_compaction_stats.micros = 1;
    last_level_compaction_stats.bytes_written = 0;
    last_level_compaction_stats.bytes_read_non_output_levels =
        bytes_per_file * kNumTrigger;
    last_level_compaction_stats.num_input_files_in_non_output_levels =
        kNumTrigger;
    last_level_compaction_stats.num_input_records = total_input_key_count;
    last_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    last_level_compaction_stats.num_output_records = 0;
    last_level_compaction_stats.num_output_files = 0;
    expect_stats[kLastLevel].Add(last_level_compaction_stats);
  }
  {
    InternalStats::CompactionStats penultimate_level_compaction_stats(
        CompactionReason::kUniversalSizeAmplification, 1);
    penultimate_level_compaction_stats.cpu_micros = 1;
    penultimate_level_compaction_stats.micros = 1;
    penultimate_level_compaction_stats.bytes_written =
        bytes_written_penultimate_level;
    penultimate_level_compaction_stats.num_output_files = 1;
    penultimate_level_compaction_stats.num_output_records =
        total_output_key_count;
    expect_pl_stats.Add(penultimate_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, kLastLevel);

  ResetAllStats(expect_stats, expect_pl_stats);

  // move forward the cold_seq to split the file into 2 levels, so should have
  // both the last level stats and the penultimate level stats
  latest_cold_seq = seq_history[0];
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // Now update the input count to be the total count from the previous
  total_input_key_count = total_output_key_count;
  uint64_t moved_to_last_level_key_count = 10;

  // bytes read in non output = bytes written in penultimate level from previous
  uint64_t bytes_read_in_non_output_level = bytes_written_penultimate_level;
  uint64_t bytes_written_output_level =
      GetCompactionStats()[kLastLevel].bytes_written;

  // Now get the new bytes written in penultimate level
  bytes_written_penultimate_level =
      GetPerKeyPlacementCompactionStats().bytes_written;
  {
    InternalStats::CompactionStats last_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    last_level_compaction_stats.cpu_micros = 1;
    last_level_compaction_stats.micros = 1;
    last_level_compaction_stats.bytes_written = bytes_written_output_level;
    last_level_compaction_stats.bytes_read_non_output_levels =
        bytes_read_in_non_output_level;
    last_level_compaction_stats.num_input_files_in_non_output_levels = 1;
    last_level_compaction_stats.num_input_records = total_input_key_count;
    last_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    last_level_compaction_stats.num_output_records =
        moved_to_last_level_key_count;
    last_level_compaction_stats.num_output_files = 1;
    expect_stats[kLastLevel].Add(last_level_compaction_stats);
  }
  {
    InternalStats::CompactionStats penultimate_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    penultimate_level_compaction_stats.cpu_micros = 1;
    penultimate_level_compaction_stats.micros = 1;
    penultimate_level_compaction_stats.bytes_written =
        bytes_written_penultimate_level;
    penultimate_level_compaction_stats.num_output_files = 1;
    penultimate_level_compaction_stats.num_output_records =
        total_output_key_count - moved_to_last_level_key_count;
    expect_pl_stats.Add(penultimate_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, kLastLevel);

  // delete all cold data, so all data will be on proximal level
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(Delete(Key(i)));
  }
  ASSERT_OK(Flush());

  ResetAllStats(expect_stats, expect_pl_stats);

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // 10 tombstones added
  total_input_key_count = total_input_key_count + 10;
  total_output_key_count = total_output_key_count - 10;

  auto last_level_stats = GetCompactionStats()[kLastLevel];
  bytes_written_penultimate_level =
      GetPerKeyPlacementCompactionStats().bytes_written;

  ASSERT_LT(bytes_written_penultimate_level,
            last_level_stats.bytes_read_non_output_levels +
                last_level_stats.bytes_read_output_level);
  {
    InternalStats::CompactionStats last_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    last_level_compaction_stats.cpu_micros = 1;
    last_level_compaction_stats.micros = 1;
    last_level_compaction_stats.bytes_written = 0;
    last_level_compaction_stats.bytes_read_non_output_levels =
        last_level_stats.bytes_read_non_output_levels;
    last_level_compaction_stats.bytes_read_output_level =
        last_level_stats.bytes_read_output_level;
    last_level_compaction_stats.num_input_files_in_non_output_levels = 2;
    last_level_compaction_stats.num_input_files_in_output_level = 1;
    last_level_compaction_stats.num_input_records = total_input_key_count;
    last_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    last_level_compaction_stats.num_output_records = 0;
    last_level_compaction_stats.num_output_files = 0;
    expect_stats[kLastLevel].Add(last_level_compaction_stats);
  }
  {
    InternalStats::CompactionStats penultimate_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    penultimate_level_compaction_stats.cpu_micros = 1;
    penultimate_level_compaction_stats.micros = 1;
    penultimate_level_compaction_stats.bytes_written =
        bytes_written_penultimate_level;
    penultimate_level_compaction_stats.num_output_files = 1;
    penultimate_level_compaction_stats.num_output_records =
        total_output_key_count;
    expect_pl_stats.Add(penultimate_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, kLastLevel);

  // move forward the cold_seq again with range delete, take a snapshot to keep
  // the range dels in both cold and hot SSTs
  auto snap = db_->GetSnapshot();
  latest_cold_seq = seq_history[2];
  std::string start = Key(25);
  std::string end = Key(35);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  uint64_t num_input_range_del = 1;

  ResetAllStats(expect_stats, expect_pl_stats);

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // Previous output + one delete range
  total_input_key_count = total_output_key_count + num_input_range_del;
  moved_to_last_level_key_count = 20;

  last_level_stats = GetCompactionStats()[kLastLevel];
  bytes_written_penultimate_level =
      GetPerKeyPlacementCompactionStats().bytes_written;
  // Expected to write more in last level
  ASSERT_GT(bytes_written_penultimate_level, last_level_stats.bytes_written);
  {
    InternalStats::CompactionStats last_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    last_level_compaction_stats.cpu_micros = 1;
    last_level_compaction_stats.micros = 1;
    last_level_compaction_stats.bytes_written = last_level_stats.bytes_written;
    last_level_compaction_stats.bytes_read_non_output_levels =
        last_level_stats.bytes_read_non_output_levels;
    last_level_compaction_stats.bytes_read_output_level = 0;
    last_level_compaction_stats.num_input_files_in_non_output_levels = 2;
    last_level_compaction_stats.num_input_files_in_output_level = 0;
    last_level_compaction_stats.num_input_records = total_input_key_count;
    last_level_compaction_stats.num_dropped_records =
        num_input_range_del;  // delete range tombstone
    last_level_compaction_stats.num_output_records =
        moved_to_last_level_key_count;
    last_level_compaction_stats.num_output_files = 1;
    expect_stats[kLastLevel].Add(last_level_compaction_stats);
  }
  {
    InternalStats::CompactionStats penultimate_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    penultimate_level_compaction_stats.cpu_micros = 1;
    penultimate_level_compaction_stats.micros = 1;
    penultimate_level_compaction_stats.bytes_written =
        bytes_written_penultimate_level;
    penultimate_level_compaction_stats.num_output_files = 1;
    penultimate_level_compaction_stats.num_output_records =
        total_input_key_count - moved_to_last_level_key_count -
        num_input_range_del;
    expect_pl_stats.Add(penultimate_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, kLastLevel,
                        num_input_range_del);

  // verify data
  std::string value;
  for (int i = 0; i < kNumKeys; i++) {
    if (i < 10 || (i >= 25 && i < 35)) {
      ASSERT_TRUE(db_->Get(ReadOptions(), Key(i), &value).IsNotFound());
    } else {
      ASSERT_OK(db_->Get(ReadOptions(), Key(i), &value));
    }
  }

  // range delete all hot data
  start = Key(30);
  end = Key(130);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // no range del is dropped because of snapshot
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      0);

  // release the snapshot and do compaction again should remove all hot data
  db_->ReleaseSnapshot(snap);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // 2 range dels are dropped
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      3);

  // move backward the cold_seq, for example the user may change the setting of
  // hot/cold data, but it won't impact the existing cold data, as the sequence
  // number is zeroed out.
  latest_cold_seq = seq_history[1];
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
}

// This test was essentially for a hacked-up version on future functionality.
// It can be resurrected if/when a form of range-based tiering is properly
// implemented.
// TODO - Add stats verification when adding this test back
TEST_F(TieredCompactionTest, DISABLED_RangeBasedTieredStorageUniversal) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  DestroyAndReopen(options);
  auto cmp = options.comparator;

  port::Mutex mutex;
  std::string hot_start = Key(10);
  std::string hot_end = Key(50);

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput.context", [&](void* arg) {
        auto context = static_cast<PerKeyPlacementContext*>(arg);
        MutexLock l(&mutex);
        context->output_to_proximal_level =
            cmp->Compare(context->key, hot_start) >= 0 &&
            cmp->Compare(context->key, hot_end) < 0;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<InternalStats::CompactionStats> expect_stats(kNumLevels);
  InternalStats::CompactionStats expect_pl_stats;

  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(j), "value" + std::to_string(j)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  ResetAllStats(expect_stats, expect_pl_stats);

  // change to all cold, no output_to_proximal_level output
  {
    MutexLock l(&mutex);
    hot_start = Key(100);
    hot_end = Key(200);
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // change to all hot, universal compaction support moving data to up level if
  // it's within compaction level range.
  {
    MutexLock l(&mutex);
    hot_start = Key(0);
    hot_end = Key(100);
  }

  // No data is moved from cold tier to hot tier because no input files from L5
  // or higher, it's not safe to move data to output_to_proximal_level level.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());

  // Add 2 keys in higher level, but in separated files, all keys can be moved
  // up if it's hot
  ASSERT_OK(Put(Key(0), "value" + std::to_string(0)));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(50), "value" + std::to_string(0)));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());

  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // change to only 1 key cold, to test compaction could stop even it matches
  // size amp compaction threshold
  {
    MutexLock l(&mutex);
    hot_start = Key(1);
    hot_end = Key(300);
  }

  // generate files just enough to trigger compaction
  for (int i = 0; i < kNumTrigger - 1; i++) {
    for (int j = 0; j < 300; j++) {
      ASSERT_OK(Put(Key(j), "value" + std::to_string(j)));
    }
    ASSERT_OK(Flush());
  }
  // make sure the compaction is able to finish
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  auto opts = db_->GetOptions();
  auto max_size_amp =
      opts.compaction_options_universal.max_size_amplification_percent / 100;
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown),
            GetSstSizeHelper(Temperature::kCold) * max_size_amp);

  // delete all cold data
  ASSERT_OK(Delete(Key(0)));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // range delete overlap with both hot/cold data, with a snapshot to make sure
  // the range del is saved
  auto snap = db_->GetSnapshot();
  {
    MutexLock l(&mutex);
    hot_start = Key(50);
    hot_end = Key(100);
  }
  std::string start = Key(1);
  std::string end = Key(70);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // no range del is dropped until snapshot is released
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      0);

  // verify data
  std::string value;
  for (int i = 0; i < kNumKeys; i++) {
    SCOPED_TRACE(Key(i));
    if (i < 70) {
      ASSERT_TRUE(db_->Get(ReadOptions(), Key(i), &value).IsNotFound());
    } else {
      ASSERT_OK(db_->Get(ReadOptions(), Key(i), &value));
    }
  }

  db_->ReleaseSnapshot(snap);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // range del is dropped
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      1);
}

TEST_F(TieredCompactionTest, LevelColdRangeDelete) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kLastLevel = kNumLevels - 1;

  auto options = CurrentOptions();
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  DestroyAndReopen(options);

  // Initially let everything into cold
  std::atomic_uint64_t latest_cold_seq = kMaxSequenceNumber;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(Flush());

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,1",
            FilesPerLevel());  // bottommost but not last level file is hot
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // explicitly move the data to the last level
  MoveFilesToLevel(kLastLevel);

  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  auto snap = db_->GetSnapshot();

  std::string start = Key(10);
  std::string end = Key(50);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));

  // 20->30 will be marked as cold data, but it cannot be placed to cold tier
  // (bottommost) otherwise, it will be "deleted" by the range del in
  // output_to_proximal_level level verify that these data will be able to
  // queried
  for (int i = 20; i < 30; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  // make the range tombstone and data after that cold
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();

  // add home hot data, just for test
  for (int i = 30; i < 40; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  std::string value;
  for (int i = 0; i < kNumKeys; i++) {
    auto s = db_->Get(ReadOptions(), Key(i), &value);
    if ((i >= 10 && i < 20) || (i >= 40 && i < 50)) {
      ASSERT_TRUE(s.IsNotFound());
    } else {
      ASSERT_OK(s);
    }
  }

  db_->ReleaseSnapshot(snap);
}

// Test SST partitioner cut after every single key
class SingleKeySstPartitioner : public SstPartitioner {
 public:
  const char* Name() const override { return "SingleKeySstPartitioner"; }

  PartitionerResult ShouldPartition(
      const PartitionerRequest& /*request*/) override {
    return kRequired;
  }

  bool CanDoTrivialMove(const Slice& /*smallest_user_key*/,
                        const Slice& /*largest_user_key*/) override {
    return false;
  }
};

class SingleKeySstPartitionerFactory : public SstPartitionerFactory {
 public:
  static const char* kClassName() { return "SingleKeySstPartitionerFactory"; }
  const char* Name() const override { return kClassName(); }

  std::unique_ptr<SstPartitioner> CreatePartitioner(
      const SstPartitioner::Context& /* context */) const override {
    return std::unique_ptr<SstPartitioner>(new SingleKeySstPartitioner());
  }
};

TEST_F(TieredCompactionTest, LevelOutofBoundaryRangeDelete) {
  const int kNumTrigger = 4;
  const int kNumLevels = 3;
  const int kNumKeys = 10;

  auto factory = std::make_shared<SingleKeySstPartitionerFactory>();
  auto options = CurrentOptions();
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.sst_partitioner_factory = factory;
  options.max_subcompactions = 10;
  DestroyAndReopen(options);

  // Initially let everything into cold
  std::atomic_uint64_t latest_cold_seq = kMaxSequenceNumber;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(Flush());

  MoveFilesToLevel(kNumLevels - 1);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_EQ("0,0,10", FilesPerLevel());

  // Stop admitting to cold tier
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  auto snap = db_->GetSnapshot();

  // only range delete
  std::string start = Key(3);
  std::string end = Key(5);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // range tombstone is not in cold tier
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  std::vector<std::vector<FileMetaData>> level_to_files;
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  // range tombstone is in the proximal level
  const int proximal_level = kNumLevels - 2;
  ASSERT_EQ(level_to_files[proximal_level].size(), 1);
  ASSERT_EQ(level_to_files[proximal_level][0].num_entries, 1);
  ASSERT_EQ(level_to_files[proximal_level][0].num_deletions, 1);
  ASSERT_EQ(level_to_files[proximal_level][0].temperature,
            Temperature::kUnknown);

  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_EQ("0,1,10",
            FilesPerLevel());  // one file is at the proximal level which
                               // only contains a range delete

  // Add 2 hot keys, each is a new SST, they will be placed in the same level as
  // range del, but they don't have overlap with range del, make sure the range
  // del will still be placed there
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(Put(Key(0), "new value" + std::to_string(0)));
  auto snap2 = db_->GetSnapshot();
  ASSERT_OK(Put(Key(6), "new value" + std::to_string(6)));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,3,10",
            FilesPerLevel());  // the partitioner cuts before and after the
                               // range delete, so it has a file of its own
                               // at the proximal level
  std::vector<LiveFileMetaData> live_file_meta;
  db_->GetLiveFilesMetaData(&live_file_meta);
  bool found_sst_with_del = false;
  uint64_t sst_with_del_num = 0;
  for (const auto& meta : live_file_meta) {
    if (meta.num_deletions > 0) {
      // found SST with del, which only contains the range del
      ASSERT_EQ(meta.level,
                kNumLevels - 2);  // output to proximal level
      ASSERT_EQ(meta.num_entries, 1);
      ASSERT_EQ(meta.num_deletions, 1);
      found_sst_with_del = true;
      sst_with_del_num = meta.file_number;
    }
  }
  ASSERT_TRUE(found_sst_with_del);

  // release the first snapshot and compact, which should compact the range del
  // but new inserted key `0` and `6` are still hot data which will be placed on
  // the proximal level
  db_->ReleaseSnapshot(snap);
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,2,7", FilesPerLevel());
  db_->GetLiveFilesMetaData(&live_file_meta);
  found_sst_with_del = false;
  for (const auto& meta : live_file_meta) {
    // check new SST with del (the old one may not yet be deleted after
    // compaction)
    if (meta.num_deletions > 0 && meta.file_number != sst_with_del_num) {
      found_sst_with_del = true;
    }
  }
  ASSERT_FALSE(found_sst_with_del);

  // Now make all data cold, key 0 will be moved to the last level, but key 6 is
  // still in snap2, so it will be kept at the proximal level
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,1,8", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  db_->ReleaseSnapshot(snap2);

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,8", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
}

TEST_F(TieredCompactionTest, UniversalRangeDelete) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 10;

  auto factory = std::make_shared<SingleKeySstPartitionerFactory>();

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.statistics = CreateDBStatistics();
  options.sst_partitioner_factory = factory;
  options.max_subcompactions = 10;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = 0;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(Flush());

  // compact to the proximal level with 10 files
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  ASSERT_EQ("0,0,0,0,0,10", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // make all data cold
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,10", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // range del which considered as hot data, but it will be merged and deleted
  // with the last level data
  std::string start = Key(3);
  std::string end = Key(5);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  ASSERT_EQ("0,0,0,0,0,0,8", FilesPerLevel());

  // range del with snapshot should be preserved in the proximal level
  auto snap = db_->GetSnapshot();

  start = Key(6);
  end = Key(8);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,8", FilesPerLevel());

  // Add 2 hot keys, each is a new SST, they will be placed in the same level as
  // range del, but no overlap with range del.
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(Put(Key(4), "new value" + std::to_string(0)));
  auto snap2 = db_->GetSnapshot();
  ASSERT_OK(Put(Key(9), "new value" + std::to_string(6)));

  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  // the partitioner cuts before and after the range del, so it has a file of
  // its own at the proximal level
  ASSERT_EQ("0,0,0,0,0,3,8", FilesPerLevel());
  // find the SST with range del
  std::vector<LiveFileMetaData> live_file_meta;
  db_->GetLiveFilesMetaData(&live_file_meta);
  bool found_sst_with_del = false;
  uint64_t sst_with_del_num = 0;
  for (const auto& meta : live_file_meta) {
    if (meta.num_deletions > 0) {
      // found SST with del, which only contains the range del
      ASSERT_EQ(meta.level,
                kNumLevels - 2);  // output_to_proximal_level level
      ASSERT_EQ(meta.num_entries, 1);
      ASSERT_EQ(meta.num_deletions, 1);
      found_sst_with_del = true;
      sst_with_del_num = meta.file_number;
    }
  }
  ASSERT_TRUE(found_sst_with_del);

  // release the first snapshot which should compact the range del, but data on
  // the same level is still hot
  db_->ReleaseSnapshot(snap);

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,2,6", FilesPerLevel());
  db_->GetLiveFilesMetaData(&live_file_meta);
  // no range del should be found in SST
  found_sst_with_del = false;
  for (const auto& meta : live_file_meta) {
    // check new SST with del (the old one may not yet be deleted after
    // compaction)
    if (meta.num_deletions > 0 && meta.file_number != sst_with_del_num) {
      found_sst_with_del = true;
    }
  }
  ASSERT_FALSE(found_sst_with_del);

  // make all data to cold, but key 6 is still protected by snap2
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,7", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  db_->ReleaseSnapshot(snap2);

  // release snapshot, everything go to bottommost
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,7", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
}

// With skip_last_level_in_sorted_run_reduction, the proximal and last levels
// alone can reach level0_stop_writes_trigger. A sorted run count compaction
// must then still merge them, so that writes resume.
TEST_F(TieredCompactionTest, UniversalSkipLastLevelResumesStoppedWrites) {
  const int kNumLevels = 7;

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = kNumLevels;
  options.preclude_last_level_data_seconds = 10000;
  options.compaction_options_universal.skip_last_level_in_sorted_run_reduction =
      true;
  options.level0_file_num_compaction_trigger = 1;
  options.level0_slowdown_writes_trigger = 2;
  options.level0_stop_writes_trigger = 2;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(Put(Key(1), "value1"));
  ASSERT_OK(Flush());
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(Put(Key(2), "value2"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  // All data is now cold, so merging the two sorted runs leaves one.
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_FALSE(dbfull()->TEST_write_controler().IsStopped());
  ASSERT_OK(Put(Key(3), "value3"));
  ASSERT_EQ("value1", Get(Key(1)));
  ASSERT_EQ("value2", Get(Key(2)));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// With skip_last_level_in_sorted_run_reduction, a default DB::Flush() below
// level0_stop_writes_trigger waits while one more sorted run would delay
// writes. The last level must then be allowed back in, so that the wait ends.
TEST_F(TieredCompactionTest, UniversalSkipLastLevelDefaultFlushBelowStop) {
  const int kNumLevels = 7;
  const int kProximalLevel = kNumLevels - 2;
  const int kLastLevel = kNumLevels - 1;

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = kNumLevels;
  options.preclude_last_level_data_seconds = 10000;
  options.compaction_options_universal.skip_last_level_in_sorted_run_reduction =
      true;
  options.level0_file_num_compaction_trigger = 2;
  options.level0_slowdown_writes_trigger = 3;
  options.level0_stop_writes_trigger = 10;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(Put(Key(1), "value1"));
  ASSERT_OK(Flush());
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(Put(Key(2), "value2"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  // The auto compaction starts only once the flush below waits, so the flush
  // sees the two sorted runs, one below the slowdown trigger.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::WaitUntilFlushWouldNotStallWrites:StallWait",
        "BackgroundCallCompaction:0"}});
  ASSERT_OK(Put(Key(3), "value3"));
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ASSERT_EQ(0, NumTableFilesAtLevel(kProximalLevel));
  ASSERT_EQ(1, NumTableFilesAtLevel(kLastLevel));
  ASSERT_FALSE(dbfull()->TEST_write_controler().NeedsDelay());
  ASSERT_EQ("value1", Get(Key(1)));
  ASSERT_EQ("value2", Get(Key(2)));
  ASSERT_EQ("value3", Get(Key(3)));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// With skip_last_level_in_sorted_run_reduction set through SetOptions(), size
// ratio and sorted run count compactions leave out a last level that the
// proximal level has grown to match.
TEST_F(TieredCompactionTest, UniversalSkipLastLevelKeepsLastLevelOut) {
  const int kNumLevels = 7;
  const int kLastLevel = kNumLevels - 1;
  const int kNumKeys = 100;

  auto options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = kNumLevels;
  options.preclude_last_level_data_seconds = 10000;
  options.level0_file_num_compaction_trigger = 2;
  options.level0_slowdown_writes_trigger = 20;
  options.level0_stop_writes_trigger = 30;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  for (int i = kNumKeys; i < 2 * kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  auto last_level_file_numbers = [&]() {
    std::vector<LiveFileMetaData> metas;
    db_->GetLiveFilesMetaData(&metas);
    std::vector<uint64_t> file_numbers;
    for (const auto& meta : metas) {
      if (meta.level == kLastLevel) {
        file_numbers.push_back(meta.file_number);
      }
    }
    return file_numbers;
  };
  const std::vector<uint64_t> expected_last_level_files =
      last_level_file_numbers();

  ASSERT_OK(db_->SetOptions({{"compaction_options_universal",
                              "{skip_last_level_in_sorted_run_reduction=true}"},
                             {"disable_auto_compactions", "false"}}));
  for (int i = 2 * kNumKeys; i < 2 * kNumKeys + 3; i++) {
    ASSERT_OK(Put(Key(i), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }

  ASSERT_EQ(expected_last_level_files, last_level_file_numbers());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(TieredCompactionTest, SequenceBasedTieredStorageLevel) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kLastLevel = kNumLevels - 1;

  int output_level = 0;

  auto options = CurrentOptions();
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  DestroyAndReopen(options);

  std::atomic_uint64_t latest_cold_seq = kMaxSequenceNumber;
  std::vector<SequenceNumber> seq_history;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = latest_cold_seq.load();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Install:AfterUpdateCompactionJobStats", [&](void* arg) {
        job_stats.Reset();
        job_stats.Add(*(static_cast<CompactionJobStats*>(arg)));
      });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::ProcessKeyValueCompaction()::Processing", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);
        output_level = compaction->output_level();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<InternalStats::CompactionStats> expect_stats(kNumLevels);
  InternalStats::CompactionStats expect_pl_stats;

  // Put keys in the following way to create overlaps
  // First file from 0 ~ 99
  // Second file from 10 ~ 109
  // ...
  size_t bytes_per_file = 1952;
  uint64_t total_input_key_count = kNumTrigger * kNumKeys;
  uint64_t total_output_key_count = 130;  // 0 ~ 129

  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(i * 10 + j), "value" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    InternalStats::CompactionStats flush_stats(CompactionReason::kFlush, 1);
    flush_stats.cpu_micros = 1;
    flush_stats.micros = 1;
    flush_stats.bytes_written = bytes_per_file;
    flush_stats.num_output_files = 1;
    flush_stats.num_input_records = kNumKeys;
    flush_stats.num_output_records = kNumKeys;
    expect_stats[0].Add(flush_stats);
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // non last level is hot
  ASSERT_EQ("0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  uint64_t bytes_written_output_level =
      GetCompactionStats()[output_level].bytes_written;
  ASSERT_GT(bytes_written_output_level, 0);

  {
    InternalStats::CompactionStats output_level_compaction_stats(
        CompactionReason::kLevelL0FilesNum, 1);
    output_level_compaction_stats.cpu_micros = 1;
    output_level_compaction_stats.micros = 1;
    output_level_compaction_stats.bytes_written = bytes_written_output_level;
    output_level_compaction_stats.bytes_read_non_output_levels =
        bytes_per_file * kNumTrigger;
    output_level_compaction_stats.bytes_read_output_level = 0;
    output_level_compaction_stats.num_input_files_in_non_output_levels =
        kNumTrigger;
    output_level_compaction_stats.num_input_files_in_output_level = 0;
    output_level_compaction_stats.num_input_records = total_input_key_count;
    output_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    output_level_compaction_stats.num_output_records = total_output_key_count;
    output_level_compaction_stats.num_output_files = 1;
    expect_stats[output_level].Add(output_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, output_level);

  // move all data to the last level
  MoveFilesToLevel(kLastLevel);

  ResetAllStats(expect_stats, expect_pl_stats);

  // The compaction won't move the data up
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  total_input_key_count = total_output_key_count;
  {
    InternalStats::CompactionStats output_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    output_level_compaction_stats.cpu_micros = 1;
    output_level_compaction_stats.micros = 1;
    output_level_compaction_stats.bytes_written = bytes_written_output_level;
    output_level_compaction_stats.bytes_read_non_output_levels = 0;
    output_level_compaction_stats.bytes_read_output_level =
        bytes_written_output_level;
    output_level_compaction_stats.num_input_files_in_non_output_levels = 0;
    output_level_compaction_stats.num_input_files_in_output_level = 1;
    output_level_compaction_stats.num_input_records = total_input_key_count;
    output_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    output_level_compaction_stats.num_output_records = total_output_key_count;
    output_level_compaction_stats.num_output_files = 1;
    expect_stats[output_level].Add(output_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, output_level);

  // Add new data, which is all hot and overriding all existing data
  latest_cold_seq = dbfull()->GetLatestSequenceNumber();
  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(i * 10 + j), "value" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    seq_history.emplace_back(dbfull()->GetLatestSequenceNumber());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,1,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  ResetAllStats(expect_stats, expect_pl_stats);

  // after compaction, all data are hot
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  uint64_t bytes_written_in_proximal_level =
      GetPerKeyPlacementCompactionStats().bytes_written;
  for (int level = 2; level < kNumLevels - 1; level++) {
    expect_stats[level].bytes_moved = bytes_written_in_proximal_level;
  }

  // Another set of 130 keys + from the previous
  total_input_key_count = total_output_key_count + 130;
  // Merged into 130
  total_output_key_count = 130;

  {
    InternalStats::CompactionStats output_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    output_level_compaction_stats.cpu_micros = 1;
    output_level_compaction_stats.micros = 1;
    output_level_compaction_stats.bytes_written = 0;
    output_level_compaction_stats.bytes_read_non_output_levels =
        bytes_written_in_proximal_level;
    output_level_compaction_stats.bytes_read_output_level =
        bytes_written_output_level;
    output_level_compaction_stats.num_input_files_in_non_output_levels = 1;
    output_level_compaction_stats.num_input_files_in_output_level = 1;
    output_level_compaction_stats.num_input_records = total_input_key_count;
    output_level_compaction_stats.num_dropped_records =
        total_input_key_count - total_output_key_count;
    output_level_compaction_stats.num_output_records = 0;
    output_level_compaction_stats.num_output_files = 0;
    expect_stats[output_level].Add(output_level_compaction_stats);
  }
  {
    InternalStats::CompactionStats proximal_level_compaction_stats(
        CompactionReason::kManualCompaction, 1);
    expect_pl_stats.cpu_micros = 1;
    expect_pl_stats.micros = 1;
    expect_pl_stats.bytes_written = bytes_written_in_proximal_level;
    expect_pl_stats.num_output_files = 1;
    expect_pl_stats.num_output_records = total_output_key_count;
    expect_pl_stats.Add(proximal_level_compaction_stats);
  }
  VerifyCompactionStats(expect_stats, expect_pl_stats, output_level);

  // move forward the cold_seq, try to split the data into cold and hot, but in
  // this case it's unsafe to split the data
  // because it's non-last-level but bottommost file, the sequence number will
  // be zeroed out and lost the time information (with
  // `level_compaction_dynamic_level_bytes` or Universal Compaction, it should
  // be rare.)
  // TODO(zjay): ideally we should avoid zero out non-last-level bottommost file
  latest_cold_seq = seq_history[1];
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  seq_history.clear();

  // manually move all data (cold) to last level
  MoveFilesToLevel(kLastLevel);
  seq_history.clear();
  // Add new data once again
  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(i * 10 + j), "value" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    seq_history.emplace_back(dbfull()->GetLatestSequenceNumber());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  latest_cold_seq = seq_history[0];
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // delete all cold data
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(Delete(Key(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  latest_cold_seq = seq_history[2];

  MoveFilesToLevel(kLastLevel);

  // move forward the cold_seq again with range delete, take a snapshot to keep
  // the range dels in bottommost
  auto snap = db_->GetSnapshot();

  std::string start = Key(25);
  std::string end = Key(35);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  // add one small key and large key in the input level, to make sure it's able
  // to move hot data to input level within that range
  ASSERT_OK(Put(Key(0), "value" + std::to_string(0)));
  ASSERT_OK(Put(Key(100), "value" + std::to_string(0)));

  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // verify data
  std::string value;
  for (int i = 1; i < 130; i++) {
    if (i < 10 || (i >= 25 && i < 35)) {
      ASSERT_TRUE(db_->Get(ReadOptions(), Key(i), &value).IsNotFound());
    } else {
      ASSERT_OK(db_->Get(ReadOptions(), Key(i), &value));
    }
  }

  // delete all hot data
  ASSERT_OK(Delete(Key(0)));
  start = Key(30);
  end = Key(101);  // range [101, 130] is cold, because it's not in input range
                   // in previous compaction
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // no range del is dropped because of snapshot
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      0);

  // Keep bottommost cleanup from erasing the sequence metadata used by the
  // following manual-compaction placement assertions.
  ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "true"}}));
  db_->ReleaseSnapshot(snap);

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // 3 range dels dropped, the first one is double counted as expected, which is
  // spread into 2 SST files
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      3);

  // move backward of cold_seq, which might happen when the user change the
  // setting. the hot data won't move up, just to make sure it still runs
  // fine, which is because:
  // 1. sequence number is zeroed out, so no time information
  // 2. leveled compaction only support move data up within the higher level
  // input range
  latest_cold_seq = seq_history[1];
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
}

TEST_F(TieredCompactionTest, ProximalOutputPassesProximalLevelToTableBuilder) {
  const int kNumLevels = 3;
  const int kProximalLevel = kNumLevels - 2;
  const int kLastLevel = kNumLevels - 1;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleLevel;
  options.level_compaction_dynamic_level_bytes = true;
  options.num_levels = kNumLevels;
  options.disable_auto_compactions = true;
  options.optimize_filters_for_hits = true;
  BlockBasedTableOptions bbto;
  bbto.filter_policy.reset(NewBloomFilterPolicy(10));
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));
  SetColdTemperature(options);
  DestroyAndReopen(options);

  // Write cold keys first, then record the seqno cutoff so newer keys route
  // to the proximal level while older keys go to the bottommost level.
  ASSERT_OK(Put("k1", "cold1"));
  ASSERT_OK(Put("k4", "cold4"));
  ASSERT_OK(Flush());
  const SequenceNumber hot_min_seqno = dbfull()->GetLatestSequenceNumber();

  ASSERT_OK(Put("k2", "hot2"));
  ASSERT_OK(Put("k3", "hot3"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) { *static_cast<SequenceNumber*>(arg) = hot_min_seqno; });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,1,1", FilesPerLevel());

  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  ASSERT_EQ(2U, live_files.size());

  TablePropertiesCollection props_map;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&props_map));

  int saw_proximal = 0;
  int saw_last = 0;
  for (const auto& file : live_files) {
    const std::string full_path = file.directory + file.name;
    auto it = props_map.find(full_path);
    ASSERT_NE(it, props_map.end()) << full_path;
    const auto& props = *it->second;
    const LsmInfoAtCreation info =
        LsmInfoAtCreation::DecodeFrom(props.lsm_info_at_creation);
    if (file.level == kProximalLevel) {
      ++saw_proximal;
      // Only the hot keys k2 and k3 route to the proximal level.
      EXPECT_EQ("k2", file.smallestkey);
      EXPECT_EQ("k3", file.largestkey);
      EXPECT_EQ(LsmInfoAtCreation::Applicable(kProximalLevel,
                                              /*is_bottommost=*/false),
                info);
      // optimize_filters_for_hits skips filters only on bottommost outputs;
      // proximal L1 must still receive is_bottommost=false and build a filter.
      EXPECT_GT(props.filter_size, 0U);
    } else if (file.level == kLastLevel) {
      ++saw_last;
      EXPECT_EQ("k1", file.smallestkey);
      EXPECT_EQ("k4", file.largestkey);
      EXPECT_EQ(
          LsmInfoAtCreation::Applicable(kLastLevel, /*is_bottommost=*/true),
          info);
      EXPECT_EQ(props.filter_size, 0U);
    }
  }
  EXPECT_EQ(1, saw_proximal);
  EXPECT_EQ(1, saw_last);
  EXPECT_EQ("cold1", Get("k1"));
  EXPECT_EQ("hot2", Get("k2"));
  EXPECT_EQ("hot3", Get("k3"));
  EXPECT_EQ("cold4", Get("k4"));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// Regression test: a proximal file holding TimedPut entries whose preferred
// (write-time-derived) seqnos cannot be swapped in while a snapshot is held
// must not be marked by CompactForTieringCollector. Otherwise every proximal
// rewrite would be re-marked and the same entries would be compacted again
// and again until the snapshot is released.
TEST_F(TieredCompactionTest,
       ProximalTimedPutWithSnapshotNotMarkedForTieringCompaction) {
  const int kNumLevels = 7;
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preclude_last_level_data_seconds = 60;
  options.preserve_internal_time_seconds = 0;
  options.num_levels = kNumLevels;
  options.last_level_temperature = Temperature::kCold;
  options.disable_auto_compactions = true;
  ConfigOptions config_options;
  config_options.ignore_unsupported_options = false;
  std::shared_ptr<TablePropertiesCollectorFactory> factory;
  std::string id = CompactForTieringCollectorFactory::kClassName();
  ASSERT_OK(TablePropertiesCollectorFactory::CreateFromString(
      config_options, "compaction_trigger_ratio=0.4; id=" + id, &factory));
  options.table_properties_collector_factories.push_back(factory);
  DestroyAndReopen(options);

  // Seed the last level (L6) with old TimedPut entries; with no snapshot
  // held, their preferred seqnos are swapped in and they go to the last
  // level.
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(TimedPut(Key(i), "seed", 50));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // Hold a snapshot, then write TimedPut entries with an old write time.
  // The snapshot prevents their preferred seqnos from being swapped in, so
  // by their actual seqnos they stay above the last-level threshold and are
  // routed to the proximal level (L5), even though the collector would judge
  // them old enough by their preferred seqnos.
  const Snapshot* snapshot = db_->GetSnapshot();
  for (int i = 10; i < 20; i++) {
    ASSERT_OK(TimedPut(Key(i), "proximal", 50));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  std::vector<FileMetaData*> proximal_files = GetLevelFileMetadatas(5);
  ASSERT_EQ(1U, proximal_files.size());
  // The proximal file must not be marked for another tiering compaction.
  EXPECT_FALSE(proximal_files[0]->marked_for_compaction);
  const uint64_t proximal_file_number = proximal_files[0]->fd.GetNumber();

  // Re-enable auto compactions. If the proximal file were (re-)marked,
  // auto compaction would repeatedly rewrite it and TEST_WaitForCompact()
  // would not return while the snapshot is held; with the collector off
  // for proximal outputs, it returns with the file and layout unchanged.
  ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  EXPECT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  proximal_files = GetLevelFileMetadatas(5);
  ASSERT_EQ(1U, proximal_files.size());
  EXPECT_EQ(proximal_file_number, proximal_files[0]->fd.GetNumber());
  EXPECT_FALSE(proximal_files[0]->marked_for_compaction);
  for (int i = 0; i < 20; i++) {
    EXPECT_EQ(i < 10 ? "seed" : "proximal", Get(Key(i)));
  }
  db_->ReleaseSnapshot(snapshot);
}

// This test was essentially for a hacked-up version on future functionality.
// It can be resurrected if/when a form of range-based tiering is properly
// implemented.
// The near-endless compaction cycle this used to reproduce (a bottommost file
// whose seqno could not be zeroed within the preserve window being re-marked
// forever) is now prevented by sharing the seqno-zeroability decision between
// the compaction output path and bottommost-file marking (see
// BottommostSeqnoCanBeZeroed and CompactionPickerTest.BottommostFile*
// PreserveWindow). This test remains disabled only because range-based tiering
// is not implemented.
TEST_F(TieredCompactionTest, DISABLED_RangeBasedTieredStorageLevel) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;

  auto options = CurrentOptions();
  SetColdTemperature(options);
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.level_compaction_dynamic_level_bytes = true;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  options.preclude_last_level_data_seconds = 10000;
  DestroyAndReopen(options);
  auto cmp = options.comparator;

  port::Mutex mutex;
  std::string hot_start = Key(10);
  std::string hot_end = Key(50);

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput.context", [&](void* arg) {
        auto context = static_cast<PerKeyPlacementContext*>(arg);
        MutexLock l(&mutex);
        context->output_to_proximal_level =
            cmp->Compare(context->key, hot_start) >= 0 &&
            cmp->Compare(context->key, hot_end) < 0;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  for (int i = 0; i < kNumTrigger; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(j), "value" + std::to_string(j)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // change to all cold
  {
    MutexLock l(&mutex);
    hot_start = Key(100);
    hot_end = Key(200);
  }
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // change to all hot, but level compaction only support move cold to hot
  // within it's higher level input range.
  {
    MutexLock l(&mutex);
    hot_start = Key(0);
    hot_end = Key(100);
  }
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // with mixed hot/cold data
  {
    MutexLock l(&mutex);
    hot_start = Key(50);
    hot_end = Key(100);
  }
  ASSERT_OK(Put(Key(0), "value" + std::to_string(0)));
  ASSERT_OK(Put(Key(100), "value" + std::to_string(100)));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // delete all hot data, but with snapshot to keep the range del
  auto snap = db_->GetSnapshot();
  std::string start = Key(50);
  std::string end = Key(100);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  // no range del is dropped because of snapshot
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      0);

  // release the snapshot and do compaction again should remove all hot data
  db_->ReleaseSnapshot(snap);
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_EQ(
      options.statistics->getTickerCount(COMPACTION_RANGE_DEL_DROP_OBSOLETE),
      1);

  // Tests that we only compact keys up to proximal level
  // that are within proximal level input's internal key range.
  // UPDATE: this functionality has changed. With proximal-enabled
  // compaction, the expanded potential output range in the proximal
  // level is reserved so should be safe to use.
  {
    MutexLock l(&mutex);
    hot_start = Key(0);
    hot_end = Key(100);
  }
  const Snapshot* temp_snap = db_->GetSnapshot();
  // Key(0) and Key(1) here are inserted with higher sequence number
  // than Key(0) and Key(1) inserted above.
  ASSERT_OK(Put(Key(0), "value" + std::to_string(0)));
  ASSERT_OK(Put(Key(1), "value" + std::to_string(100)));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  {
    std::vector<LiveFileMetaData> metas;
    db_->GetLiveFilesMetaData(&metas);
    for (const auto& f : metas) {
      if (f.temperature == Temperature::kUnknown) {
        // UPDATED (was 3 entries, Key0..Key1)
        ASSERT_EQ(f.num_entries, 52);
        ASSERT_EQ(f.smallestkey, Key(0));
        ASSERT_EQ(f.largestkey, Key(49));
      } else {
        ASSERT_EQ(f.temperature, Temperature::kCold);
        // UPDATED (was 50 entries, Key0..Key49)
        // Key(100) is outside the hot range
        ASSERT_EQ(f.num_entries, 1);
        ASSERT_EQ(f.smallestkey, Key(100));
        ASSERT_EQ(f.largestkey, Key(100));
      }
    }
  }
  db_->ReleaseSnapshot(temp_snap);
}

class PrecludeLastLevelTestBase : public DBTestBase {
 public:
  explicit PrecludeLastLevelTestBase(
      const std::string& test_name = "preclude_last_level_test")
      : DBTestBase(test_name, /*env_do_fsync=*/false) {
    mock_clock_ = std::make_shared<MockSystemClock>(env_->GetSystemClock());
    mock_clock_->SetCurrentTime(kMockStartTime);
    mock_env_ = std::make_unique<CompositeEnvWrapper>(env_, mock_clock_);
  }

 protected:
  std::unique_ptr<Env> mock_env_;
  std::shared_ptr<MockSystemClock> mock_clock_;

  // Sufficient starting time that preserve time doesn't under-flow into
  // pre-history
  static constexpr uint32_t kMockStartTime = 10000000;

  void SetUp() override {
    mock_clock_->InstallTimedWaitFixCallback();
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::StartPeriodicTaskScheduler:Init", [&](void* arg) {
          auto periodic_task_scheduler_ptr =
              static_cast<PeriodicTaskScheduler*>(arg);
          periodic_task_scheduler_ptr->TEST_OverrideTimer(mock_clock_.get());
        });
    mock_clock_->SetCurrentTime(kMockStartTime);
  }

  void ApplyConfigChangeImpl(
      bool dynamic, Options* options,
      const std::unordered_map<std::string, std::string>& config_change,
      const std::unordered_map<std::string, std::string>& db_config_change) {
    if (dynamic) {
      if (config_change.size() > 0) {
        ASSERT_OK(db_->SetOptions(config_change));
      }
      if (db_config_change.size() > 0) {
        ASSERT_OK(db_->SetDBOptions(db_config_change));
      }
    } else {
      if (config_change.size() > 0) {
        ASSERT_OK(GetColumnFamilyOptionsFromMap(
            GetStrictConfigOptions(), *options, config_change, options));
      }
      if (db_config_change.size() > 0) {
        ASSERT_OK(GetDBOptionsFromMap(GetStrictConfigOptions(), *options,
                                      db_config_change, options));
      }
      Reopen(*options);
    }
  }
};

class PrecludeLastLevelTest : public PrecludeLastLevelTestBase,
                              public testing::WithParamInterface<bool> {
 public:
  using PrecludeLastLevelTestBase::PrecludeLastLevelTestBase;

  bool UseDynamicConfig() const { return GetParam(); }

  void ApplyConfigChange(
      Options* options,
      const std::unordered_map<std::string, std::string>& config_change,
      const std::unordered_map<std::string, std::string>& db_config_change =
          {}) {
    ApplyConfigChangeImpl(UseDynamicConfig(), options, config_change,
                          db_config_change);
  }
};

// Regression test for an infinite kBottommostFiles compaction loop on a
// leveled column family that has the seqno->time preserve feature enabled. A
// bottommost file whose largest sequence number is still within the preserve
// window cannot have its seqno zeroed by compaction, so it must not be marked
// for bottommost compaction; otherwise each rewrite makes no progress and the
// file is re-marked forever. This exercises the DBImpl plumbing that feeds
// VersionStorageInfo::preserve_time_min_seqno_ (DBImpl::
// MaybeUpdatePreserveTimeMinSeqno) end to end, complementing the isolated
// marking-predicate coverage in compaction_picker_test.cc.
class PrecludeBottommostLoopTest : public PrecludeLastLevelTestBase {};

TEST_F(PrecludeBottommostLoopTest, LeveledPreserveTimeNoBottommostLoop) {
  const int kNumLevels = 7;
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleLevel;
  options.preserve_internal_time_seconds = 10000;
  options.env = mock_env_.get();
  options.num_levels = kNumLevels;
  // Prevent the extra L0 file below from auto-triggering an L0 compaction.
  options.level0_file_num_compaction_trigger = 4;
  SyncPoint::GetInstance()->EnableProcessing();
  DestroyAndReopen(options);

  // Populate the seqno->time mapping with recent samples so the preserve window
  // maps the file's (recent) largest seqno as non-zeroable. Total elapsed mock
  // time stays far below preserve_internal_time_seconds, so nothing ages out.
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(Put("infinite", "v" + std::to_string(i)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(10); });
  }
  ASSERT_OK(Flush());
  // Push the file with the hot key down to the bottommost level.
  MoveFilesToLevel(kNumLevels - 1);
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 1));

  // Confirm the bottommost file's largest seqno was not zeroed (it is within
  // the preserve window), so it is a genuine marking candidate that only the
  // preserve-window guard should protect -- this keeps the test from passing
  // vacuously.
  {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    bool found_bottommost = false;
    for (const auto& f : files) {
      if (f.level == kNumLevels - 1) {
        ASSERT_GT(f.largest_seqno, 0U);
        found_bottommost = true;
      }
    }
    ASSERT_TRUE(found_bottommost);
  }

  // Bump the sequence number above the bottommost file so that releasing a
  // snapshot advances oldest_snapshot_seqnum_ past the file's largest seqno,
  // which makes the file a candidate for bottommost marking (the snapshot gate
  // passes). Only the preserve-window guard should keep it from being marked.
  ASSERT_OK(Put("bumpseqnum", ""));
  ASSERT_OK(Flush());

  std::atomic<int> bottommost_compactions{0};
  SyncPoint::GetInstance()->SetCallBack(
      "LevelCompactionPicker::PickCompaction:Return", [&](void* arg) {
        auto* c = static_cast<Compaction*>(arg);
        if (c != nullptr &&
            c->compaction_reason() == CompactionReason::kBottommostFiles) {
          bottommost_compactions.fetch_add(1);
        }
      });

  const Snapshot* snapshot = db_->GetSnapshot();
  db_->ReleaseSnapshot(snapshot);

  // The bottommost file's largest seqno is within the preserve window, so it is
  // not marked and the DB quiesces. Before the fix the file was marked and the
  // rewrite re-qualified it forever (this wait would hang).
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(0, bottommost_compactions.load());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // Close explicitly because mock_env_ is destroyed before the DB otherwise.
  Close();
}

// Regression test for the empty-mapping variant of the same loop: a bottommost
// file that predates a preserve/preclude rollout has an EMPTY persisted
// seqno->time mapping. Once the live, DB-wide mapping ages the file out of the
// preserve window, the marker (which reads the live mapping) marks it. The
// compaction that rewrites it must use the same version-carried preserve
// boundary rather than the file's own empty mapping; otherwise it computes
// preserve_seqno_after_ = 0, zeroes nothing, and re-marks the file forever.
// With the fix the file's seqno is zeroed in one bounded compaction.
TEST_F(PrecludeBottommostLoopTest, EmptyMappingAgedOutNoBottommostLoop) {
  const int kNumLevels = 7;
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleLevel;
  options.env = mock_env_.get();
  options.num_levels = kNumLevels;
  options.level0_file_num_compaction_trigger = 4;
  // Start with preserve/preclude disabled so the bottommost file below is
  // written with an EMPTY persisted seqno->time mapping, mimicking a file that
  // predates a preserve/preclude rollout.
  options.preserve_internal_time_seconds = 0;
  options.preclude_last_level_data_seconds = 0;
  SyncPoint::GetInstance()->EnableProcessing();
  DestroyAndReopen(options);

  // Hold a snapshot below the "aged" key so moving it to the bottommost level
  // does not zero its seqno (there is no preserve window yet to protect it).
  ASSERT_OK(Put("keeplow", "v"));
  const Snapshot* protect = db_->GetSnapshot();
  ASSERT_OK(Put("aged", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(kNumLevels - 1);
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 1));

  SequenceNumber aged_seqno = 0;
  {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    for (const auto& f : files) {
      if (f.level == kNumLevels - 1) {
        aged_seqno = f.largest_seqno;
      }
    }
  }
  ASSERT_GT(aged_seqno, 0U);

  // Roll out the preserve feature dynamically and let the live, DB-wide
  // seqno->time mapping accumulate samples while mock time advances well past
  // preserve_internal_time_seconds, so the pre-existing file's seqno ages out
  // of the preserve window per the live mapping (even though the file's own
  // persisted mapping is empty). The protecting snapshot keeps the file from
  // being marked during this loop (oldest_snapshot_seqnum_ stays below it).
  ASSERT_OK(db_->SetOptions({{"preserve_internal_time_seconds", "10000"}}));
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(Put("hot", "v" + std::to_string(i)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(200); });
  }

  std::atomic<int> bottommost_compactions{0};
  SyncPoint::GetInstance()->SetCallBack(
      "LevelCompactionPicker::PickCompaction:Return", [&](void* arg) {
        auto* c = static_cast<Compaction*>(arg);
        if (c != nullptr &&
            c->compaction_reason() == CompactionReason::kBottommostFiles) {
          bottommost_compactions.fetch_add(1);
        }
      });

  // Release the protecting snapshot so oldest_snapshot_seqnum_ advances past
  // the file's largest seqno, making it a bottommost marking candidate. The
  // marker (using the live mapping) marks it; the compaction that rewrites it
  // must use the same version-carried preserve boundary (not the file's empty
  // mapping) to actually zero the seqno, otherwise it makes no progress and
  // loops.
  db_->ReleaseSnapshot(protect);

  // With the fix the file's seqno is zeroed in a bounded number of bottommost
  // compactions and the DB quiesces. Before the fix this wait would hang.
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    for (const auto& f : files) {
      if (f.level == kNumLevels - 1) {
        ASSERT_EQ(0U, f.largest_seqno);
      }
    }
  }
  // The file was genuinely marked and rewritten (not vacuously skipped), and
  // the rewrite made progress instead of looping.
  ASSERT_GE(bottommost_compactions.load(), 1);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Close();
}

TEST_P(PrecludeLastLevelTest, MigrationFromPreserveTimeManualCompaction) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 10000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  int sst_num = 0;
  // Write files that are overlap and enough to trigger compaction
  for (; sst_num < kNumTrigger; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), "value"));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // all data is pushed to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // enable preclude feature
  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "10000"},
                               {"last_level_temperature", "kCold"}});

  // all data is hot, even they're in the last level
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  // Generate a sstable and trigger manual compaction
  ASSERT_OK(Put(Key(10), "value"));
  ASSERT_OK(Flush());

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // all data is moved up to the proximal level
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  // close explicitly, because the env is local variable which will be released
  // first.
  Close();
}

TEST_P(PrecludeLastLevelTest, MigrationFromPreserveTimeAutoCompaction) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 10000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  int sst_num = 0;
  // Write files that are overlap and enough to trigger compaction
  for (; sst_num < kNumTrigger; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), "value"));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // all data is pushed to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // enable preclude feature, and...
  // make sure it won't trigger Size Amp compaction, unlike normal Size Amp
  // compaction which is typically a last level compaction, when tiered Storage
  // ("preclude_last_level") is enabled, size amp won't include the last level.
  // As the last level would be in cold tier and the size would not be a
  // problem, which also avoid frequent hot to cold storage compaction.
  ApplyConfigChange(
      &options,
      {{"preclude_last_level_data_seconds", "10000"},
       {"last_level_temperature", "kCold"},
       {"compaction_options_universal.max_size_amplification_percent", "400"}});

  // all data is hot, even they're in the last level
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  // Write more data, but still all hot until the 10th SST, as:
  // write a key every 10 seconds, 100 keys per SST, each SST takes 1000 seconds
  // The preclude_last_level_data_seconds is 10k
  Random rnd(301);
  for (; sst_num < kNumTrigger * 2 - 1; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      // the value needs to be big enough to trigger full compaction
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), rnd.RandomString(100)));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }

  // all data is moved up to the proximal level
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  // close explicitly, because the env is local variable which will be released
  // first.
  Close();
}

TEST_P(PrecludeLastLevelTest, MigrationFromPreserveTimePartial) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 2000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  int sst_num = 0;
  // Write files that are overlap and enough to trigger compaction
  for (; sst_num < kNumTrigger; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), "value"));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // all data is pushed to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  std::vector<KeyVersion> key_versions;
  ASSERT_OK(GetAllKeyVersions(
      db_.get(), {}, {}, std::numeric_limits<size_t>::max(), &key_versions));

  // make sure there're more than 300 keys and first 100 keys are having seqno
  // zeroed out, the last 100 key seqno not zeroed out
  ASSERT_GT(key_versions.size(), 300);
  for (int i = 0; i < 100; i++) {
    ASSERT_EQ(key_versions[i].sequence, 0);
  }
  auto rit = key_versions.rbegin();
  for (int i = 0; i < 100; i++) {
    ASSERT_GT(rit->sequence, 0);
    rit++;
  }

  // enable preclude feature
  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "2000"},
                               {"last_level_temperature", "kCold"}});

  // Generate a sstable and trigger manual compaction
  ASSERT_OK(Put(Key(10), "value"));
  ASSERT_OK(Flush());

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // some data are moved up, some are not
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  Close();
}

TEST_P(PrecludeLastLevelTest, SmallPrecludeTime) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preclude_last_level_data_seconds = 60;
  options.preserve_internal_time_seconds = 0;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  // This existing test selected to also check the case of various temperatures
  // for last_level_temperature, which should not be interesting enough to
  // exercise across many/all test cases
  options.last_level_temperature = RandomKnownTemperature();
  DestroyAndReopen(options);

  Random rnd(301);

  dbfull()->TEST_WaitForPeriodicTaskRun([&] {
    mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(10) + 1));
  });

  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(100)));
    dbfull()->TEST_WaitForPeriodicTaskRun([&] {
      mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(2)));
    });
  }
  ASSERT_OK(Flush());

  TablePropertiesCollection tables_props;
  ASSERT_OK(dbfull()->GetPropertiesOfAllTables(&tables_props));
  ASSERT_EQ(tables_props.size(), 1);
  ASSERT_FALSE(tables_props.begin()->second->seqno_to_time_mapping.empty());
  SeqnoToTimeMapping tp_mapping;
  ASSERT_OK(tp_mapping.DecodeFrom(
      tables_props.begin()->second->seqno_to_time_mapping));
  ASSERT_FALSE(tp_mapping.Empty());
  auto seqs = tp_mapping.TEST_GetInternalMapping();
  ASSERT_FALSE(seqs.empty());
  ASSERT_GE(GetSstSizeHelper(Temperature::kUnknown), 1);
  for (auto t : kKnownTemperatures) {
    ASSERT_EQ(GetSstSizeHelper(t), 0);
  }

  // Wait more than preclude_last_level time, then make sure all the data is
  // compacted to the last level even there's no write (no seqno -> time
  // information was flushed to any SST).
  mock_clock_->MockSleepForSeconds(100);

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  for (auto t : kKnownTemperatures) {
    if (t == options.last_level_temperature) {
      ASSERT_GT(GetSstSizeHelper(t), 0);
    } else {
      ASSERT_EQ(GetSstSizeHelper(t), 0);
    }
  }

  Close();
}

TEST_P(PrecludeLastLevelTest, CheckInternalKeyRange) {
  // When compacting keys from the last level to proximal level,
  // output to proximal level should be within internal key range
  // of input files from proximal level.
  // Set up:
  // L5:
  //  File 1: DeleteRange[1, 3)@4, File 2: [3@5, 100@6]
  // L6:
  // File 3: [2@1, 3@2], File 4: [50@3]
  //
  // When File 1 and File 3 are being compacted,
  // Key(3) cannot be compacted up, otherwise it causes
  // inconsistency where File 3's Key(3) has a lower sequence number
  // than File 2's Key(3).
  const int kNumLevels = 7;
  auto options = CurrentOptions();
  options.env = mock_env_.get();
  options.last_level_temperature = Temperature::kCold;
  options.level_compaction_dynamic_level_bytes = true;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  options.preserve_internal_time_seconds = 10000;
  DestroyAndReopen(options);
  // File 3
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);
  // File 4
  ASSERT_OK(Put(Key(50), "val50"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "10000"}});
  const Snapshot* snapshot = db_->GetSnapshot();

  // File 1
  std::string start = Key(1);
  std::string end = Key(3);
  ASSERT_OK(db_->DeleteRange({}, db_->DefaultColumnFamily(), start, end));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);
  // File 2
  ASSERT_OK(Put(Key(3), "vall"));
  ASSERT_OK(Put(Key(100), "val100"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);

  ASSERT_EQ("0,0,0,0,0,2,2", FilesPerLevel());

  auto VerifyLogicalState = [&](int line) {
    SCOPED_TRACE("Called from line " + std::to_string(line));
    // First with snapshot
    ASSERT_EQ("val2", Get(Key(2), snapshot));
    ASSERT_EQ("val3", Get(Key(3), snapshot));
    ASSERT_EQ("val50", Get(Key(50), snapshot));
    ASSERT_EQ("NOT_FOUND", Get(Key(100), snapshot));

    // Then without snapshot
    ASSERT_EQ("NOT_FOUND", Get(Key(2)));
    ASSERT_EQ("vall", Get(Key(3)));
    ASSERT_EQ("val50", Get(Key(50)));
    ASSERT_EQ("val100", Get(Key(100)));
  };

  VerifyLogicalState(__LINE__);

  // Try to compact keys up
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  // Without internal key range checking, we get the following error:
  // Corruption: force_consistency_checks(DEBUG): VersionBuilder: L5 has
  // overlapping ranges: file #18 largest key: '6B6579303030303033' seq:102,
  // type:1 vs. file #15 smallest key: '6B6579303030303033' seq:104, type:1
  ASSERT_OK(CompactRange(cro, Key(1), Key(2)));

  VerifyLogicalState(__LINE__);

  db_->ReleaseSnapshot(snapshot);
  Close();
}

INSTANTIATE_TEST_CASE_P(PrecludeLastLevelTest, PrecludeLastLevelTest,
                        ::testing::Bool());

class PrecludeWithCompactStyleTest : public PrecludeLastLevelTestBase,
                                     public testing::WithParamInterface<bool> {
 public:
  void ApplyConfigChange(
      Options* options,
      const std::unordered_map<std::string, std::string>& config_change,
      const std::unordered_map<std::string, std::string>& db_config_change =
          {}) {
    // Depends on dynamic config change while holding a snapshot
    ApplyConfigChangeImpl(true /*dynamic*/, options, config_change,
                          db_config_change);
  }
};

TEST_P(PrecludeWithCompactStyleTest, RangeTombstoneSnapshotMigrateFromLast) {
  // Reproducer for issue originally described in
  // https://github.com/meta/rocksdb/pull/9964/files#r1024449523
  const bool universal = GetParam();
  const int kNumLevels = 7;
  auto options = CurrentOptions();
  options.env = mock_env_.get();
  options.last_level_temperature = Temperature::kCold;
  options.compaction_style =
      universal ? kCompactionStyleUniversal : kCompactionStyleLevel;
  options.compaction_options_universal.allow_trivial_move = true;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  options.max_subcompactions = 10;
  options.preserve_internal_time_seconds = 30000;
  DestroyAndReopen(options);

  // Entries with much older write time
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Put(Key(6), "val6"));

  for (int i = 0; i < 10; i++) {
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(static_cast<int>(1000)); });
  }
  const Snapshot* snapshot = db_->GetSnapshot();

  ASSERT_OK(db_->DeleteRange({}, db_->DefaultColumnFamily(), Key(1), Key(5)));
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());

  // Send to last level
  if (universal) {
    ASSERT_OK(CompactRange({}, {}, {}));
  } else {
    MoveFilesToLevel(6);
  }
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "10000"}});

  // To exercise the WithinProximalLevelOutputRange feature, we want files
  // around the middle file to be compacted on the proximal level
  ASSERT_OK(Put(Key(0), "val0"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(7), "val7"));

  // FIXME: ideally this wouldn't be necessary to get a seqno to time entry
  // into a later compaction to get data into the last level
  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock_->MockSleepForSeconds(static_cast<int>(1000)); });

  ASSERT_OK(Flush());

  // Send three files to next-to-last level (if explicitly needed)
  if (universal) {
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  } else {
    MoveFilesToLevel(5);
  }

  ASSERT_EQ("0,0,0,0,0,3,1", FilesPerLevel());

  auto VerifyLogicalState = [&](int line) {
    SCOPED_TRACE("Called from line " + std::to_string(line));
    // First with snapshot
    if (snapshot) {
      ASSERT_EQ("NOT_FOUND", Get(Key(0), snapshot));
      ASSERT_EQ("NOT_FOUND", Get(Key(1), snapshot));
      ASSERT_EQ("val2", Get(Key(2), snapshot));
      ASSERT_EQ("NOT_FOUND", Get(Key(3), snapshot));
      ASSERT_EQ("val6", Get(Key(6), snapshot));
      ASSERT_EQ("NOT_FOUND", Get(Key(7), snapshot));
    }

    // Then without snapshot
    ASSERT_EQ("val0", Get(Key(0)));
    ASSERT_EQ("val1", Get(Key(1)));
    ASSERT_EQ("NOT_FOUND", Get(Key(2)));
    ASSERT_EQ("val3", Get(Key(3)));
    ASSERT_EQ("val6", Get(Key(6)));
    ASSERT_EQ("val7", Get(Key(7)));
  };

  VerifyLogicalState(__LINE__);

  // Try a limited range compaction
  // (These would previously hit "Unsafe to store Seq later than snapshot")
  if (universal) {
    uint64_t middle_l5 = GetLevelFileMetadatas(5)[1]->fd.GetNumber();
    ASSERT_OK(db_->CompactFiles({}, {MakeTableFileName(middle_l5)}, 6));
  } else {
    ASSERT_OK(CompactRange({}, Key(3), Key(4)));
  }
  EXPECT_EQ("0,0,0,0,0,3,1", FilesPerLevel());
  VerifyLogicalState(__LINE__);

  // Compact everything, but some data still goes to both proximal and last
  // levels. A full-range compaction should be safe to "migrate" data from the
  // last level to proximal (because of preclude setting change).
  ASSERT_OK(CompactRange({}, {}, {}));
  EXPECT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  VerifyLogicalState(__LINE__);
  // Key1 should have been migrated out of the last level
  // FIXME: doesn't yet work with leveled compaction
  if (universal) {
    auto& meta = *GetLevelFileMetadatas(6)[0];
    ASSERT_LT(Key(1), meta.smallest.user_key().ToString());
  }

  // Make data eligible for last level
  db_->ReleaseSnapshot(snapshot);
  snapshot = nullptr;
  mock_clock_->MockSleepForSeconds(static_cast<int>(10000));

  ASSERT_OK(CompactRange({}, {}, {}));
  EXPECT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  VerifyLogicalState(__LINE__);

  Close();
}

INSTANTIATE_TEST_CASE_P(PrecludeWithCompactStyleTest,
                        PrecludeWithCompactStyleTest, ::testing::Bool());

class TimedPutPrecludeLastLevelTest
    : public PrecludeLastLevelTestBase,
      public testing::WithParamInterface<size_t> {
 public:
  TimedPutPrecludeLastLevelTest()
      : PrecludeLastLevelTestBase("timed_put_preclude_last_level_test") {}

  size_t ProtectionBytesPerKey() const { return GetParam(); }
};

TEST_P(TimedPutPrecludeLastLevelTest, FastTrackTimedPutToLastLevel) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preclude_last_level_data_seconds = 60;
  options.preserve_internal_time_seconds = 0;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.last_level_temperature = Temperature::kCold;
  DestroyAndReopen(options);
  WriteOptions wo;
  wo.protection_bytes_per_key = ProtectionBytesPerKey();

  Random rnd(301);

  dbfull()->TEST_WaitForPeriodicTaskRun([&] {
    mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(10) + 1));
  });

  for (int i = 0; i < kNumKeys / 2; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(100), wo));
    dbfull()->TEST_WaitForPeriodicTaskRun([&] {
      mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(2)));
    });
  }
  // Create one file with regular Put.
  ASSERT_OK(Flush());

  // Create one file with TimedPut.
  // With above mock clock operations, write_unix_time 50 should be before
  // current_time - preclude_last_level_seconds.
  // These data are eligible to be put on the last level once written to db
  // and compaction will fast track them to the last level.
  for (int i = kNumKeys / 2; i < kNumKeys; i++) {
    ASSERT_OK(TimedPut(0, Key(i), rnd.RandomString(100), 50, wo));
  }
  ASSERT_OK(Flush());

  // TimedPut file moved to the last level immediately.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  // Wait more than preclude_last_level time, Put file eventually moved to the
  // last level.
  mock_clock_->MockSleepForSeconds(100);

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  Close();
}

TEST_P(TimedPutPrecludeLastLevelTest, InterleavedTimedPutAndPut) {
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.disable_auto_compactions = true;
  options.preclude_last_level_data_seconds = 1 * 24 * 60 * 60;
  options.env = mock_env_.get();
  options.num_levels = 7;
  options.last_level_temperature = Temperature::kCold;
  options.default_write_temperature = Temperature::kHot;
  DestroyAndReopen(options);
  WriteOptions wo;
  wo.protection_bytes_per_key = ProtectionBytesPerKey();

  // Start time: kMockStartTime = 10000000;
  ASSERT_OK(TimedPut(0, Key(0), "v0", kMockStartTime - 1 * 24 * 60 * 60, wo));
  ASSERT_OK(Put(Key(1), "v1", wo));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kHot), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  Close();
}

TEST_P(TimedPutPrecludeLastLevelTest, PreserveTimedPutOnProximalLevel) {
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.disable_auto_compactions = true;
  options.preclude_last_level_data_seconds = 3 * 24 * 60 * 60;
  int seconds_between_recording = (3 * 24 * 60 * 60) / kMaxSeqnoTimePairsPerCF;
  options.env = mock_env_.get();
  options.num_levels = 7;
  options.last_level_temperature = Temperature::kCold;
  options.default_write_temperature = Temperature::kHot;
  DestroyAndReopen(options);
  WriteOptions wo;
  wo.protection_bytes_per_key = ProtectionBytesPerKey();

  // Creating a snapshot to manually control when preferred sequence number is
  // swapped in. An entry's preferred seqno won't get swapped in until it's
  // visible to the earliest snapshot. With this, we can test relevant seqno to
  // time mapping recorded in SST file also covers preferred seqno, not just
  // the seqno in the internal keys.
  auto* snap1 = db_->GetSnapshot();
  // Start time: kMockStartTime = 10000000;
  ASSERT_OK(TimedPut(0, Key(0), "v0", kMockStartTime - 1 * 24 * 60 * 60, wo));
  ASSERT_OK(TimedPut(0, Key(1), "v1", kMockStartTime - 1 * 24 * 60 * 60, wo));
  ASSERT_OK(TimedPut(0, Key(2), "v2", kMockStartTime - 1 * 24 * 60 * 60, wo));
  ASSERT_OK(Flush());

  // Should still be in proximal level.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kHot), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // Wait one more day and release snapshot. Data's preferred seqno should be
  // swapped in, but data should still stay in proximal level. SST file's
  // seqno to time mapping should continue to cover preferred seqno after
  // compaction.
  db_->ReleaseSnapshot(snap1);
  mock_clock_->MockSleepForSeconds(1 * 24 * 60 * 60);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kHot), 0);
  ASSERT_EQ(GetSstSizeHelper(Temperature::kCold), 0);

  // Wait one more day and data are eligible to be placed on last level.
  // Instead of waiting exactly one more day, here we waited
  // `seconds_between_recording` less seconds to show that it's not precise.
  // Data could start to be placed on cold tier one recording interval before
  // they exactly become cold based on the setting. For this one column family
  // setting preserving 3 days of recording, it's about 43 minutes.
  mock_clock_->MockSleepForSeconds(1 * 24 * 60 * 60 -
                                   seconds_between_recording);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(GetSstSizeHelper(Temperature::kHot), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  Close();
}

TEST_P(TimedPutPrecludeLastLevelTest, AutoTriggerCompaction) {
  const int kNumTrigger = 10;
  const int kNumLevels = 7;
  const int kNumKeys = 200;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preclude_last_level_data_seconds = 60;
  options.preserve_internal_time_seconds = 0;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.last_level_temperature = Temperature::kCold;
  ConfigOptions config_options;
  config_options.ignore_unsupported_options = false;
  std::shared_ptr<TablePropertiesCollectorFactory> factory;
  std::string id = CompactForTieringCollectorFactory::kClassName();
  ASSERT_OK(TablePropertiesCollectorFactory::CreateFromString(
      config_options, "compaction_trigger_ratio=0.4; id=" + id, &factory));
  auto collector_factory =
      factory->CheckedCast<CompactForTieringCollectorFactory>();
  options.table_properties_collector_factories.push_back(factory);
  DestroyAndReopen(options);
  WriteOptions wo;
  wo.protection_bytes_per_key = ProtectionBytesPerKey();

  Random rnd(301);

  dbfull()->TEST_WaitForPeriodicTaskRun([&] {
    mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(10) + 1));
  });

  for (int i = 0; i < kNumKeys / 4; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(100), wo));
    dbfull()->TEST_WaitForPeriodicTaskRun([&] {
      mock_clock_->MockSleepForSeconds(static_cast<int>(rnd.Uniform(2)));
    });
  }
  // Create one file with regular Put.
  ASSERT_OK(Flush());

  // Create one file with TimedPut.
  // These data are eligible to be put on the last level once written to db
  // and compaction will fast track them to the last level.
  for (int i = kNumKeys / 4; i < kNumKeys / 2; i++) {
    ASSERT_OK(TimedPut(0, Key(i), rnd.RandomString(100), 50, wo));
  }
  ASSERT_OK(Flush());

  // TimedPut file moved to the last level via auto triggered compaction.
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("1,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  collector_factory->SetCompactionTriggerRatio(1.1);
  for (int i = kNumKeys / 2; i < kNumKeys * 3 / 4; i++) {
    ASSERT_OK(TimedPut(0, Key(i), rnd.RandomString(100), 50, wo));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("2,0,0,0,0,0,1", FilesPerLevel());

  collector_factory->SetCompactionTriggerRatio(0);
  for (int i = kNumKeys * 3 / 4; i < kNumKeys; i++) {
    ASSERT_OK(TimedPut(0, Key(i), rnd.RandomString(100), 50, wo));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("3,0,0,0,0,0,1", FilesPerLevel());

  Close();
}

INSTANTIATE_TEST_CASE_P(TimedPutPrecludeLastLevelTest,
                        TimedPutPrecludeLastLevelTest, ::testing::Values(0, 8));

TEST_P(PrecludeLastLevelTest, LastLevelOnlyCompactionPartial) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 2000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  int sst_num = 0;
  // Write files that are overlap and enough to trigger compaction
  for (; sst_num < kNumTrigger; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), "value"));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // all data is pushed to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // enable preclude feature
  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "2000"},
                               {"last_level_temperature", "kCold"}});

  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // some data are moved up, some are not
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);

  std::vector<KeyVersion> key_versions;
  ASSERT_OK(GetAllKeyVersions(
      db_.get(), {}, {}, std::numeric_limits<size_t>::max(), &key_versions));

  // make sure there're more than 300 keys and first 100 keys are having seqno
  // zeroed out, the last 100 key seqno not zeroed out
  ASSERT_GT(key_versions.size(), 300);
  for (int i = 0; i < 100; i++) {
    ASSERT_EQ(key_versions[i].sequence, 0);
  }
  auto rit = key_versions.rbegin();
  for (int i = 0; i < 100; i++) {
    ASSERT_GT(rit->sequence, 0);
    rit++;
  }

  Close();
}

class PrecludeLastLevelOptionalTest
    : public PrecludeLastLevelTestBase,
      public testing::WithParamInterface<std::tuple<bool, bool>> {
 public:
  bool UseDynamicConfig() const { return std::get<0>(GetParam()); }

  void ApplyConfigChange(
      Options* options,
      const std::unordered_map<std::string, std::string>& config_change,
      const std::unordered_map<std::string, std::string>& db_config_change =
          {}) {
    ApplyConfigChangeImpl(UseDynamicConfig(), options, config_change,
                          db_config_change);
  }

  bool EnablePrecludeLastLevel() const { return std::get<1>(GetParam()); }
};

TEST_P(PrecludeLastLevelOptionalTest, LastLevelOnlyCompactionNoPreclude) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 2000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  Random rnd(301);
  int sst_num = 0;
  // Write files that are overlap and enough to trigger compaction
  for (; sst_num < kNumTrigger; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), rnd.RandomString(100)));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // all data is pushed to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  std::atomic_bool is_manual_compaction_running = false;
  std::atomic_bool verified_compaction_order = false;

  // Make sure the manual compaction is in progress and try to trigger a
  // SizeRatio compaction by flushing 4 files to L0. The compaction will try to
  // compact 4 files at L0 to L5 (the last empty level).
  // If the preclude_last_feature is enabled, the auto triggered compaction
  // cannot be picked. Otherwise, the auto triggered compaction can run in
  // parallel with the last level compaction.
  // L0: [a] [b] [c] [d]
  // L5:     (locked if preclude_last_level is enabled)
  // L6: [z] (locked: manual compaction in progress)
  // TODO: in this case, L0 files should just be compacted to L4, so the 2
  //  compactions won't be overlapped.
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::ProcessKeyValueCompaction()::Processing", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);
        if (compaction->is_manual_compaction()) {
          is_manual_compaction_running = true;
          TEST_SYNC_POINT(
              "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
              "ManualCompaction1");
          TEST_SYNC_POINT(
              "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
              "ManualCompaction2");
          is_manual_compaction_running = false;
        }
      });

  SyncPoint::GetInstance()->SetCallBack(
      "UniversalCompactionBuilder::PickCompaction:Return", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);
        if (EnablePrecludeLastLevel() && is_manual_compaction_running) {
          ASSERT_TRUE(compaction == nullptr);
          verified_compaction_order = true;
        } else {
          ASSERT_TRUE(compaction != nullptr);
          verified_compaction_order = true;
        }
        if (!compaction || !compaction->is_manual_compaction()) {
          TEST_SYNC_POINT(
              "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
              "AutoCompactionPicked");
        }
      });

  SyncPoint::GetInstance()->LoadDependency({
      {"PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
       "ManualCompaction1",
       "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:StartWrite"},
      {"PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
       "AutoCompactionPicked",
       "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:"
       "ManualCompaction2"},
  });

  SyncPoint::GetInstance()->EnableProcessing();

  // only enable if the Parameter is true
  ApplyConfigChange(&options,
                    {{"preclude_last_level_data_seconds",
                      EnablePrecludeLastLevel() ? "2000" : "0"},
                     {"last_level_temperature", "kCold"}},
                    {{"max_background_jobs", "8"}});

  auto manual_compaction_thread = port::Thread([this]() {
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    cro.exclusive_manual_compaction = false;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  });

  TEST_SYNC_POINT(
      "PrecludeLastLevelTest::LastLevelOnlyCompactionConflit:StartWrite");
  auto stop_token =
      dbfull()->TEST_write_controler().GetCompactionPressureToken();

  for (; sst_num < kNumTrigger * 2; sst_num++) {
    for (int i = 0; i < kNumKeys; i++) {
      // the value needs to be big enough to trigger full compaction
      ASSERT_OK(Put(Key(sst_num * (kNumKeys - 1) + i), "value"));
      dbfull()->TEST_WaitForPeriodicTaskRun([&] {
        mock_clock_->MockSleepForSeconds(static_cast<int>(kKeyPerSec));
      });
    }
    ASSERT_OK(Flush());
  }

  manual_compaction_thread.join();

  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  if (EnablePrecludeLastLevel()) {
    ASSERT_NE("0,0,0,0,0,1,1", FilesPerLevel());
  } else {
    ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  }
  ASSERT_TRUE(verified_compaction_order);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  stop_token.reset();

  Close();
}

TEST_P(PrecludeLastLevelOptionalTest, PeriodicCompactionToProximalLevel) {
  // Test the last level only periodic compaction should also be blocked by an
  // ongoing compaction in proximal level if tiered compaction is enabled
  // otherwise, the periodic compaction should just run for the last level.
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kProximalLevel = kNumLevels - 2;
  const int kKeyPerSec = 1;
  const int kNumKeys = 100;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.preserve_internal_time_seconds = 20000;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.periodic_compaction_seconds = 10000;
  DestroyAndReopen(options);

  Random rnd(301);

  for (int i = 0; i < 3 * kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(100)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kKeyPerSec); });
  }
  ASSERT_OK(Flush());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // make sure all data is compacted to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // enable preclude feature
  ApplyConfigChange(&options,
                    {{"preclude_last_level_data_seconds",
                      EnablePrecludeLastLevel() ? "2000" : "0"},
                     {"last_level_temperature", "kCold"}},
                    {{"max_background_jobs", "8"}});

  std::atomic_bool is_size_ratio_compaction_running = false;
  std::atomic_bool verified_last_level_compaction = false;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::ProcessKeyValueCompaction()::Processing", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);
        if (compaction->output_level() == kProximalLevel) {
          is_size_ratio_compaction_running = true;
          TEST_SYNC_POINT(
              "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
              "SizeRatioCompaction1");
          TEST_SYNC_POINT(
              "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
              "SizeRatioCompaction2");
          is_size_ratio_compaction_running = false;
        }
      });

  SyncPoint::GetInstance()->SetCallBack(
      "UniversalCompactionBuilder::PickCompaction:Return", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);

        if (is_size_ratio_compaction_running) {
          if (EnablePrecludeLastLevel()) {
            ASSERT_TRUE(compaction == nullptr);
          } else {
            ASSERT_TRUE(compaction != nullptr);
            ASSERT_EQ(compaction->compaction_reason(),
                      CompactionReason::kPeriodicCompaction);
            ASSERT_EQ(compaction->start_level(), kNumLevels - 1);
          }
          verified_last_level_compaction = true;
        }
        TEST_SYNC_POINT(
            "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
            "AutoCompactionPicked");
      });

  SyncPoint::GetInstance()->LoadDependency({
      {"PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
       "SizeRatioCompaction1",
       "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:DoneWrite"},
      {"PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
       "AutoCompactionPicked",
       "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:"
       "SizeRatioCompaction2"},
  });

  auto stop_token =
      dbfull()->TEST_write_controler().GetCompactionPressureToken();

  for (int i = 0; i < kNumTrigger - 1; i++) {
    for (int j = 0; j < kNumKeys; j++) {
      ASSERT_OK(Put(Key(i * (kNumKeys - 1) + i), rnd.RandomString(10)));
      dbfull()->TEST_WaitForPeriodicTaskRun(
          [&] { mock_clock_->MockSleepForSeconds(kKeyPerSec); });
    }
    ASSERT_OK(Flush());
  }

  TEST_SYNC_POINT(
      "PrecludeLastLevelTest::PeriodicCompactionToProximalLevel:DoneWrite");

  // wait for periodic compaction time and flush to trigger the periodic
  // compaction, which should be blocked by ongoing compaction in the
  // proximal level
  mock_clock_->MockSleepForSeconds(10000);
  for (int i = 0; i < 3 * kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(10)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kKeyPerSec); });
  }
  ASSERT_OK(Flush());

  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  stop_token.reset();

  Close();
}

INSTANTIATE_TEST_CASE_P(PrecludeLastLevelOptionalTest,
                        PrecludeLastLevelOptionalTest,
                        ::testing::Combine(::testing::Bool(),
                                           ::testing::Bool()));

// partition the SST into 3 ranges [0, 19] [20, 39] [40, ...]
class ThreeRangesPartitioner : public SstPartitioner {
 public:
  const char* Name() const override { return "SingleKeySstPartitioner"; }

  PartitionerResult ShouldPartition(
      const PartitionerRequest& request) override {
    if ((cmp->CompareWithoutTimestamp(*request.current_user_key,
                                      DBTestBase::Key(20)) >= 0 &&
         cmp->CompareWithoutTimestamp(*request.prev_user_key,
                                      DBTestBase::Key(20)) < 0) ||
        (cmp->CompareWithoutTimestamp(*request.current_user_key,
                                      DBTestBase::Key(40)) >= 0 &&
         cmp->CompareWithoutTimestamp(*request.prev_user_key,
                                      DBTestBase::Key(40)) < 0)) {
      return kRequired;
    } else {
      return kNotRequired;
    }
  }

  bool CanDoTrivialMove(const Slice& /*smallest_user_key*/,
                        const Slice& /*largest_user_key*/) override {
    return false;
  }

  const Comparator* cmp = BytewiseComparator();
};

class ThreeRangesPartitionerFactory : public SstPartitionerFactory {
 public:
  static const char* kClassName() {
    return "TombstoneTestSstPartitionerFactory";
  }
  const char* Name() const override { return kClassName(); }

  std::unique_ptr<SstPartitioner> CreatePartitioner(
      const SstPartitioner::Context& /* context */) const override {
    return std::unique_ptr<SstPartitioner>(new ThreeRangesPartitioner());
  }
};

TEST_P(PrecludeLastLevelTest, PartialProximalLevelCompaction) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kKeyPerSec = 10;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.preserve_internal_time_seconds = 10000;
  options.num_levels = kNumLevels;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  Random rnd(301);

  for (int i = 0; i < 300; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(100)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kKeyPerSec); });
  }
  ASSERT_OK(Flush());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;

  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // make sure all data is compacted to the last level
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  // Create 3 L5 files
  auto factory = std::make_shared<ThreeRangesPartitionerFactory>();
  options.sst_partitioner_factory = factory;

  Reopen(options);

  for (int i = 0; i < kNumTrigger - 1; i++) {
    for (int j = 0; j < 100; j++) {
      ASSERT_OK(Put(Key(i * 100 + j), rnd.RandomString(10)));
    }
    ASSERT_OK(Flush());
  }

  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // L5: [0,19] [20,39] [40,299]
  // L6: [0,                299]
  ASSERT_EQ("0,0,0,0,0,3,1", FilesPerLevel());

  ASSERT_OK(options.statistics->Reset());
  // enable tiered storage feature
  ApplyConfigChange(&options, {{"preclude_last_level_data_seconds", "10000"},
                               {"last_level_temperature", "kCold"}});

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(meta.levels[5].files.size(), 3);
  ASSERT_EQ(meta.levels[6].files.size(), 1);
  ASSERT_EQ(meta.levels[6].files[0].smallestkey, Key(0));
  ASSERT_EQ(meta.levels[6].files[0].largestkey, Key(299));

  std::string file_path = meta.levels[5].files[1].db_path;
  std::vector<std::string> files;
  // pick 3rd file @L5 + file@L6 for compaction
  files.push_back(file_path + "/" + meta.levels[5].files[2].name);
  files.push_back(file_path + "/" + meta.levels[6].files[0].name);
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), files, 6));

  // The compaction only moved partial of the hot data to hot tier, range[0,39]
  // is unsafe to move up, otherwise, they will be overlapped with the existing
  // files@L5.
  // The output should be:
  //  L5: [0,19] [20,39] [40,299]    <-- Temperature::kUnknown
  //  L6: [0,19] [20,39]             <-- Temperature::kCold
  // L6 file is split because of the customized partitioner
  ASSERT_EQ("0,0,0,0,0,3,2", FilesPerLevel());

  // even all the data is hot, but not all data are moved to the hot tier
  ASSERT_GT(GetSstSizeHelper(Temperature::kUnknown), 0);
  ASSERT_GT(GetSstSizeHelper(Temperature::kCold), 0);

  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(meta.levels[5].files.size(), 3);
  ASSERT_EQ(meta.levels[6].files.size(), 2);
  for (const auto& file : meta.levels[5].files) {
    ASSERT_EQ(file.temperature, Temperature::kUnknown);
  }
  for (const auto& file : meta.levels[6].files) {
    ASSERT_EQ(file.temperature, Temperature::kCold);
  }
  ASSERT_EQ(meta.levels[6].files[0].smallestkey, Key(0));
  ASSERT_EQ(meta.levels[6].files[0].largestkey, Key(19));
  ASSERT_EQ(meta.levels[6].files[1].smallestkey, Key(20));
  ASSERT_EQ(meta.levels[6].files[1].largestkey, Key(39));

  Close();
}

TEST_P(PrecludeLastLevelTest, RangeDelsCauseFileEndpointsToOverlap) {
  const int kNumLevels = 7;
  const int kSecondsPerKey = 10;
  const int kNumFiles = 3;
  const int kValueBytes = 4 << 10;
  const int kFileBytes = 4 * kValueBytes;
  // `kNumKeysPerFile == 5` is determined by the current file cutting heuristics
  // for this choice of `kValueBytes` and `kFileBytes`.
  const int kNumKeysPerFile = 5;
  const int kNumKeys = kNumFiles * kNumKeysPerFile;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.env = mock_env_.get();
  options.last_level_temperature = Temperature::kCold;
  options.preserve_internal_time_seconds = 600;
  options.preclude_last_level_data_seconds = 1;
  options.num_levels = kNumLevels;
  options.target_file_size_base = kFileBytes;
  DestroyAndReopen(options);

  // Flush an L0 file with the following contents (new to old):
  //
  // Range deletions [4, 6) [7, 8) [9, 11)
  // --- snap2 ---
  // Key(0) .. Key(14)
  // --- snap1 ---
  // Key(3) .. Key(17)
  const auto verify_db = [&]() {
    for (int i = 0; i < kNumKeys; i++) {
      std::string value;
      auto s = db_->Get(ReadOptions(), Key(i), &value);
      if (i == 4 || i == 5 || i == 7 || i == 9 || i == 10) {
        ASSERT_TRUE(s.IsNotFound());
      } else {
        ASSERT_OK(s);
      }
    }
  };
  Random rnd(301);
  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i + 3), rnd.RandomString(kValueBytes)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kSecondsPerKey); });
  }
  auto* snap1 = db_->GetSnapshot();
  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(kValueBytes)));
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kSecondsPerKey); });
  }
  auto* snap2 = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(kNumKeysPerFile - 1),
                             Key(kNumKeysPerFile + 1)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(kNumKeysPerFile + 2),
                             Key(kNumKeysPerFile + 3)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(2 * kNumKeysPerFile - 1),
                             Key(2 * kNumKeysPerFile + 1)));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock_->MockSleepForSeconds(kSecondsPerKey); });
  verify_db();

  // Count compactions supporting per-key placement
  std::atomic_int per_key_comp_num = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "UniversalCompactionBuilder::PickCompaction:Return", [&](void* arg) {
        auto compaction = static_cast<Compaction*>(arg);
        if (compaction->SupportsPerKeyPlacement()) {
          ASSERT_EQ(compaction->GetProximalOutputRangeType(),
                    Compaction::ProximalOutputRangeType::kNonLastRange);
          per_key_comp_num++;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // The `CompactRange()` writes the following files to L5.
  //
  //   [key000000#16,kTypeValue,
  //    key000005#kMaxSequenceNumber,kTypeRangeDeletion]
  //   [key000005#21,kTypeValue,
  //    key000010#kMaxSequenceNumber,kTypeRangeDeletion]
  //   [key000010#26,kTypeValue, key000014#30,kTypeValue]
  //
  // And it writes the following files to L6.
  //
  //   [key000003#1,kTypeValue, key000007#5,kTypeValue]
  //   [key000008#6,kTypeValue, key000012#10,kTypeValue]
  //   [key000013#11,kTypeValue, key000017#15,kTypeValue]
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,3,3", FilesPerLevel());
  verify_db();

  // Rewrite the middle file only. File endpoints should not change.
  std::string begin_key_buf = Key(kNumKeysPerFile + 1);
  std::string end_key_buf = Key(kNumKeysPerFile + 2);
  Slice begin_key(begin_key_buf);
  Slice end_key(end_key_buf);
  ASSERT_OK(db_->SuggestCompactRange(db_->DefaultColumnFamily(), &begin_key,
                                     &end_key));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,3,3", FilesPerLevel());
  ASSERT_EQ(1, per_key_comp_num);
  verify_db();

  // Rewrite the middle file again after releasing snap2. Still file endpoints
  // should not change.
  db_->ReleaseSnapshot(snap2);
  ASSERT_OK(db_->SuggestCompactRange(db_->DefaultColumnFamily(), &begin_key,
                                     &end_key));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,3,3", FilesPerLevel());
  ASSERT_EQ(2, per_key_comp_num);
  verify_db();

  // Middle file once more after releasing snap1. This time the data in the
  // middle L5 file can all be compacted to the last level.
  db_->ReleaseSnapshot(snap1);
  ASSERT_OK(db_->SuggestCompactRange(db_->DefaultColumnFamily(), &begin_key,
                                     &end_key));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,0,2,3", FilesPerLevel());
  ASSERT_EQ(3, per_key_comp_num);
  verify_db();

  // Finish off the proximal level.
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("0,0,0,0,0,0,3", FilesPerLevel());
  verify_db();

  Close();
}

TEST_F(PrecludeLastLevelTestBase,
       RangeDelAtProximalSeqnoBoundaryStaysInLastLevel) {
  constexpr int kNumLevels = 7;

  Options options = CurrentOptions();
  options.env = mock_env_.get();
  options.num_levels = kNumLevels;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  Defer close_db([&] { Close(); });

  ASSERT_OK(Put(Key(2), "old"));
  ASSERT_OK(Put(Key(12), "old"));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(12)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  const int l5_file_keys[][2] = {{0, 4}, {5, 9}};
  for (const auto& l5_file : l5_file_keys) {
    ASSERT_OK(Put(Key(l5_file[0]), "hot"));
    ASSERT_OK(Put(Key(l5_file[1]), "hot"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(5);
  }
  ASSERT_EQ("0,0,0,0,0,2,1", FilesPerLevel());

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [](void* arg) { *static_cast<SequenceNumber*>(arg) = 0; });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_->SetOptions({{"preclude_last_level_data_seconds", "10000"}}));

  auto l5_files = GetLevelFileMetadatas(5);
  auto l6_files = GetLevelFileMetadatas(6);
  ASSERT_EQ(2, l5_files.size());
  ASSERT_EQ(1, l6_files.size());

  ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                              {MakeTableFileName(l5_files[1]->fd.GetNumber()),
                               MakeTableFileName(l6_files[0]->fd.GetNumber())},
                              6));

  uint64_t l6_range_deletions = 0;
  for (auto* f : GetLevelFileMetadatas(5)) {
    ASSERT_EQ(0, f->num_range_deletions);
  }
  for (auto* f : GetLevelFileMetadatas(6)) {
    l6_range_deletions += f->num_range_deletions;
  }
  ASSERT_GT(l6_range_deletions, 0);
}

// With a bottom-priority pool and `reduce_file_locking`, a leveled compaction
// into the last level is replaced by an intended compaction that locks only
// its last input level while it waits for a bottom-priority thread. That
// intended compaction must keep the actual LSM level of its inputs. Otherwise
// its proximal level and proximal output range are derived from a wrong start
// level, so registering it conflicts with a running compaction into the
// proximal level that does not overlap the original compaction.
TEST_F(PrecludeLastLevelTestBase, IntendedBottomPriCompactionKeepsInputLevel) {
  constexpr int kNumLevels = 7;
  constexpr int kLastLevel = kNumLevels - 1;
  constexpr int kProximalLevel = kNumLevels - 2;
  constexpr uint64_t kPeriodicCompactionSeconds = 1000;

  env_->SetBackgroundThreads(1, Env::Priority::BOTTOM);
  Defer reset_bottom_pool(
      [&] { env_->SetBackgroundThreads(0, Env::Priority::BOTTOM); });
  Defer close_db([&] { Close(); });

  // Original compaction forwarded to the bottom-priority pool:
  // false: size-triggered L5->L6, true: periodic L6->L6.
  for (bool last_level_only : {false, true}) {
    SCOPED_TRACE("last_level_only=" + std::to_string(last_level_only));
    Options options = CurrentOptions();
    options.env = mock_env_.get();
    options.compaction_style = kCompactionStyleLevel;
    options.num_levels = kNumLevels;
    options.disable_auto_compactions = true;
    options.max_background_jobs = 8;
    options.level_compaction_dynamic_level_bytes = false;
    // Any file in L1-L5 that is not being compacted triggers a compaction.
    options.max_bytes_for_level_base = 1;
    options.max_bytes_for_level_multiplier = 1;
    options.periodic_compaction_seconds =
        last_level_only ? kPeriodicCompactionSeconds : 0;
    options.compaction_options_universal.reduce_file_locking = true;
    DestroyAndReopen(options);

    auto add_file = [&](int smallest, int largest, int level) {
      ASSERT_OK(Put(Key(smallest), "v"));
      ASSERT_OK(Put(Key(largest), "v"));
      ASSERT_OK(Flush());
      MoveFilesToLevel(level);
    };
    add_file(0, 100, kLastLevel);
    add_file(10, 20, kProximalLevel);
    if (!last_level_only) {
      add_file(30, 40, kProximalLevel);
    }
    add_file(12, 15, kProximalLevel - 1);
    ASSERT_EQ(last_level_only ? "0,0,0,0,1,1,1" : "0,0,0,0,1,2,1",
              FilesPerLevel());

    const uint64_t last_level_file =
        GetLevelFileMetadatas(kLastLevel)[0]->fd.GetNumber();
    const std::vector<std::string> manual_compaction_files = {
        MakeTableFileName(
            GetLevelFileMetadatas(kProximalLevel - 1)[0]->fd.GetNumber()),
        MakeTableFileName(
            GetLevelFileMetadatas(kProximalLevel)[0]->fd.GetNumber())};

    ASSERT_OK(db_->SetOptions({{"preclude_last_level_data_seconds", "10000"}}));
    mock_clock_->MockSleepForSeconds(2 * kPeriodicCompactionSeconds);

    bool forwarding = false;
    std::vector<std::pair<int, uint64_t>> intended_compaction_inputs;
    // Both callbacks run under the DB mutex.
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:ForwardToBottomPriPool",
        [&](void*) { forwarding = true; });
    SyncPoint::GetInstance()->SetCallBack(
        "CompactionPicker::RegisterCompaction:Registered", [&](void* arg) {
          if (!forwarding) {
            return;
          }
          forwarding = false;
          if (!intended_compaction_inputs.empty()) {
            return;
          }
          auto* c = static_cast<Compaction*>(arg);
          for (size_t which = 0; which < c->num_input_levels(); ++which) {
            for (const FileMetaData* f : *c->inputs(which)) {
              intended_compaction_inputs.emplace_back(c->level(which),
                                                      f->fd.GetNumber());
            }
          }
        });
    // Let all data reach the last level so the auto compactions converge.
    SyncPoint::GetInstance()->SetCallBack(
        "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
        [](void* arg) {
          *static_cast<SequenceNumber*>(arg) = kMaxSequenceNumber;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "CompactionJob::ProcessKeyValueCompaction()::Processing",
        [&](void* arg) {
          if (static_cast<Compaction*>(arg)->output_level() == kProximalLevel) {
            TEST_SYNC_POINT(
                "PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
                "ProximalLevelCompactionRunning");
            TEST_SYNC_POINT(
                "PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
                "ProximalLevelCompactionResume");
          }
        });
    SyncPoint::GetInstance()->LoadDependency({
        {"PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
         "ProximalLevelCompactionRunning",
         "PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
         "EnableAutoCompaction"},
        {"DBImpl::BGWorkBottomCompaction",
         "PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
         "ProximalLevelCompactionResume"},
    });
    SyncPoint::GetInstance()->EnableProcessing();

    // Hold a compaction into the proximal level over the first L5 file only.
    port::Thread manual_compaction_thread([&]() {
      ASSERT_OK(db_->CompactFiles(CompactionOptions(), manual_compaction_files,
                                  kProximalLevel));
    });
    TEST_SYNC_POINT(
        "PrecludeLastLevelTestBase::IntendedBottomPriCompaction:"
        "EnableAutoCompaction");
    // The held compaction occupies a background compaction slot, so allow
    // another one to run in parallel.
    auto pressure_token =
        dbfull()->TEST_write_controler().GetCompactionPressureToken();
    // The auto compaction includes the last level file, whose key range
    // covers the held compaction's, and is forwarded to the bottom-priority
    // pool.
    ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
    manual_compaction_thread.join();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    pressure_token.reset();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    const std::vector<std::pair<int, uint64_t>> expected_inputs = {
        {kLastLevel, last_level_file}};
    ASSERT_EQ(expected_inputs, intended_compaction_inputs);
    for (int k : {0, 10, 12, 15, 20, 100}) {
      ASSERT_EQ("v", Get(Key(k)));
    }
  }
}

// Tests DBIter::GetProperty("rocksdb.iterator.write-time") return a data's
// approximate write unix time.
class IteratorWriteTimeTest
    : public PrecludeLastLevelTestBase,
      public testing::WithParamInterface<std::tuple<bool, bool>> {
 public:
  IteratorWriteTimeTest()
      : PrecludeLastLevelTestBase("iterator_write_time_test") {}

  bool UseTailingIterator() const { return std::get<0>(GetParam()); }

  bool UseDynamicConfig() const { return std::get<1>(GetParam()); }

  void ApplyConfigChange(
      Options* options,
      const std::unordered_map<std::string, std::string>& config_change,
      const std::unordered_map<std::string, std::string>& db_config_change =
          {}) {
    ApplyConfigChangeImpl(UseDynamicConfig(), options, config_change,
                          db_config_change);
  }

  uint64_t VerifyKeyAndGetWriteTime(Iterator* iter,
                                    const std::string& expected_key) {
    std::string prop;
    uint64_t write_time = 0;
    EXPECT_TRUE(iter->Valid());
    EXPECT_EQ(expected_key, iter->key());
    EXPECT_OK(iter->GetProperty("rocksdb.iterator.write-time", &prop));
    Slice prop_slice = prop;
    EXPECT_TRUE(GetFixed64(&prop_slice, &write_time));
    return write_time;
  }

  void VerifyKeyAndWriteTime(Iterator* iter, const std::string& expected_key,
                             uint64_t expected_write_time) {
    std::string prop;
    uint64_t write_time = 0;
    EXPECT_TRUE(iter->Valid());
    EXPECT_EQ(expected_key, iter->key());
    EXPECT_OK(iter->GetProperty("rocksdb.iterator.write-time", &prop));
    Slice prop_slice = prop;
    EXPECT_TRUE(GetFixed64(&prop_slice, &write_time));
    EXPECT_EQ(expected_write_time, write_time);
  }
};

TEST_P(IteratorWriteTimeTest, ReadFromMemtables) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kSecondsPerRecording = 101;
  const int kKeyWithWriteTime = 25;
  const uint64_t kUserSpecifiedWriteTime =
      kMockStartTime + kSecondsPerRecording * 15;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  // While there are issues with tracking seqno 0
  ASSERT_OK(Delete("something_to_bump_seqno"));

  ApplyConfigChange(&options, {{"preserve_internal_time_seconds", "10000"}});

  Random rnd(301);
  for (int i = 0; i < kNumKeys; i++) {
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kSecondsPerRecording); });
    if (i == kKeyWithWriteTime) {
      ASSERT_OK(
          TimedPut(Key(i), rnd.RandomString(100), kUserSpecifiedWriteTime));
    } else {
      ASSERT_OK(Put(Key(i), rnd.RandomString(100)));
    }
  }

  ReadOptions ropts;
  ropts.tailing = UseTailingIterator();
  int i;

  // Forward iteration
  uint64_t start_time = 0;
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    for (iter->SeekToFirst(), i = 0; iter->Valid(); iter->Next(), i++) {
      if (start_time == 0) {
        start_time = VerifyKeyAndGetWriteTime(iter.get(), Key(i));
      } else if (i == kKeyWithWriteTime) {
        VerifyKeyAndWriteTime(iter.get(), Key(i), kUserSpecifiedWriteTime);
      } else {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              start_time + kSecondsPerRecording * (i + 1));
      }
    }
    ASSERT_EQ(kNumKeys, i);
    ASSERT_OK(iter->status());
  }

  // Backward iteration
  {
    ropts.tailing = false;
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    for (iter->SeekToLast(), i = kNumKeys - 1; iter->Valid();
         iter->Prev(), i--) {
      if (i == 0) {
        VerifyKeyAndWriteTime(iter.get(), Key(i), start_time);
      } else if (i == kKeyWithWriteTime) {
        VerifyKeyAndWriteTime(iter.get(), Key(i), kUserSpecifiedWriteTime);
      } else {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              start_time + kSecondsPerRecording * (i + 1));
      }
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(-1, i);
  }

  // Disable the seqno to time recording. Data with user specified write time
  // can still get a write time before it's flushed.
  ApplyConfigChange(&options, {{"preserve_internal_time_seconds", "0"}});
  ASSERT_OK(TimedPut(Key(kKeyWithWriteTime), rnd.RandomString(100),
                     kUserSpecifiedWriteTime));
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->Seek(Key(kKeyWithWriteTime));
    VerifyKeyAndWriteTime(iter.get(), Key(kKeyWithWriteTime),
                          kUserSpecifiedWriteTime);
    ASSERT_OK(iter->status());
  }

  ASSERT_OK(Flush());
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->Seek(Key(kKeyWithWriteTime));
    VerifyKeyAndWriteTime(iter.get(), Key(kKeyWithWriteTime),
                          std::numeric_limits<uint64_t>::max());
    ASSERT_OK(iter->status());
  }

  Close();
}

TEST_P(IteratorWriteTimeTest, ReadFromSstFile) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kNumKeys = 100;
  const int kSecondsPerRecording = 101;
  const int kKeyWithWriteTime = 25;
  const uint64_t kUserSpecifiedWriteTime =
      kMockStartTime + kSecondsPerRecording * 15;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  DestroyAndReopen(options);

  // While there are issues with tracking seqno 0
  ASSERT_OK(Delete("something_to_bump_seqno"));

  ApplyConfigChange(&options, {{"preserve_internal_time_seconds", "10000"}});

  Random rnd(301);
  for (int i = 0; i < kNumKeys; i++) {
    dbfull()->TEST_WaitForPeriodicTaskRun(
        [&] { mock_clock_->MockSleepForSeconds(kSecondsPerRecording); });
    if (i == kKeyWithWriteTime) {
      ASSERT_OK(
          TimedPut(Key(i), rnd.RandomString(100), kUserSpecifiedWriteTime));
    } else {
      ASSERT_OK(Put(Key(i), rnd.RandomString(100)));
    }
  }

  ASSERT_OK(Flush());
  ReadOptions ropts;
  ropts.tailing = UseTailingIterator();
  std::string prop;
  int i;

  // Forward iteration
  uint64_t start_time = 0;
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    for (iter->SeekToFirst(), i = 0; iter->Valid(); iter->Next(), i++) {
      if (start_time == 0) {
        start_time = VerifyKeyAndGetWriteTime(iter.get(), Key(i));
      } else if (i == kKeyWithWriteTime) {
        // It's not precisely kUserSpecifiedWriteTime, instead it has a margin
        // of error that is one recording apart while we convert write time to
        // sequence number, and then back to write time.
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              kUserSpecifiedWriteTime - kSecondsPerRecording);
      } else {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              start_time + kSecondsPerRecording * (i + 1));
      }
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kNumKeys, i);
  }

  // Backward iteration
  {
    ropts.tailing = false;
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    for (iter->SeekToLast(), i = kNumKeys - 1; iter->Valid();
         iter->Prev(), i--) {
      if (i == 0) {
        VerifyKeyAndWriteTime(iter.get(), Key(i), start_time);
      } else if (i == kKeyWithWriteTime) {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              kUserSpecifiedWriteTime - kSecondsPerRecording);
      } else {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              start_time + kSecondsPerRecording * (i + 1));
      }
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(-1, i);
  }

  // Disable the seqno to time recording. Data retrieved from SST files still
  // have write time available.
  ApplyConfigChange(&options, {{"preserve_internal_time_seconds", "0"}});

  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock_->MockSleepForSeconds(kSecondsPerRecording); });
  ASSERT_OK(Put("a", "val"));
  ASSERT_TRUE(dbfull()->TEST_GetSeqnoToTimeMapping().Empty());

  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    // "a" is retrieved from memtable, its write time is unknown because the
    // seqno to time mapping recording is not available.
    VerifyKeyAndWriteTime(iter.get(), "a",
                          std::numeric_limits<uint64_t>::max());
    for (iter->Next(), i = 0; iter->Valid(); iter->Next(), i++) {
      if (i == 0) {
        VerifyKeyAndWriteTime(iter.get(), Key(i), start_time);
      } else if (i == kKeyWithWriteTime) {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              kUserSpecifiedWriteTime - kSecondsPerRecording);
      } else {
        VerifyKeyAndWriteTime(iter.get(), Key(i),
                              start_time + kSecondsPerRecording * (i + 1));
      }
    }
    ASSERT_EQ(kNumKeys, i);
    ASSERT_OK(iter->status());
  }

  // There is no write time info for "a" after it's flushed to SST file either.
  ASSERT_OK(Flush());
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    VerifyKeyAndWriteTime(iter.get(), "a",
                          std::numeric_limits<uint64_t>::max());
  }

  // Sequence number zeroed out after compacted to the last level, write time
  // all becomes zero.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->SeekToFirst();
    for (iter->Next(), i = 0; iter->Valid(); iter->Next(), i++) {
      VerifyKeyAndWriteTime(iter.get(), Key(i), 0);
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kNumKeys, i);
  }
  Close();
}

TEST_P(IteratorWriteTimeTest, MergeReturnsBaseValueWriteTime) {
  const int kNumTrigger = 4;
  const int kNumLevels = 7;
  const int kSecondsPerRecording = 101;

  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.env = mock_env_.get();
  options.level0_file_num_compaction_trigger = kNumTrigger;
  options.num_levels = kNumLevels;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ApplyConfigChange(&options, {{"preserve_internal_time_seconds", "10000"}});

  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock_->MockSleepForSeconds(kSecondsPerRecording); });
  ASSERT_OK(Put("foo", "fv1"));

  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock_->MockSleepForSeconds(kSecondsPerRecording); });
  ASSERT_OK(Put("bar", "bv1"));
  ASSERT_OK(Merge("foo", "bv1"));

  ReadOptions ropts;
  ropts.tailing = UseTailingIterator();
  {
    std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ropts));
    iter->SeekToFirst();
    uint64_t bar_time = VerifyKeyAndGetWriteTime(iter.get(), "bar");
    iter->Next();
    uint64_t foo_time = VerifyKeyAndGetWriteTime(iter.get(), "foo");
    // "foo" has an older write time because its base value's write time is used
    ASSERT_GT(bar_time, foo_time);
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  Close();
}

INSTANTIATE_TEST_CASE_P(IteratorWriteTimeTest, IteratorWriteTimeTest,
                        testing::Combine(testing::Bool(), testing::Bool()));

// Tests of output placement by user key (CompactionFilter::OutputPlacementMode
// kByUserKey). The filters below keep every entry and mark some user keys as
// hot. A hot key goes to the proximal level when a compaction writes to the
// last level and the key is inside the reserved proximal key range.
namespace {
using OutputPlacementMode = CompactionFilter::OutputPlacementMode;

class HotKeyPlacementFilter : public CompactionFilter {
 public:
  // `calls`, when not null, counts the GetOutputDecision() calls. It can be
  // shared by the filters of one factory.
  HotKeyPlacementFilter(OutputPlacementMode mode,
                        std::function<bool(const Slice&)> is_hot,
                        std::atomic<int>* calls = nullptr)
      : mode_(mode), is_hot_(std::move(is_hot)), calls_(calls) {}

  const char* Name() const override { return "HotKeyPlacementFilter"; }

  OutputPlacementMode GetOutputPlacementMode() const override { return mode_; }

  void GetOutputDecision(const Slice& user_key,
                         OutputDecision* decision) const override {
    if (calls_ != nullptr) {
      calls_->fetch_add(1, std::memory_order_relaxed);
    }
    if (is_hot_(user_key)) {
      decision->placement = OutputPlacement::kProximalLevel;
    }
  }

 private:
  const OutputPlacementMode mode_;
  const std::function<bool(const Slice&)> is_hot_;
  std::atomic<int>* const calls_;
};

// Creates HotKeyPlacementFilter objects. A test can turn the creation off and
// on: with creation off, the factory returns no filter, so compactions write
// all output to the last level.
class HotKeyPlacementFilterFactory : public CompactionFilterFactory {
 public:
  HotKeyPlacementFilterFactory(OutputPlacementMode factory_mode,
                               OutputPlacementMode filter_mode,
                               std::function<bool(const Slice&)> is_hot)
      : factory_mode_(factory_mode),
        filter_mode_(filter_mode),
        is_hot_(std::move(is_hot)) {}

  const char* Name() const override { return "HotKeyPlacementFilterFactory"; }

  OutputPlacementMode GetOutputPlacementMode() const override {
    return factory_mode_;
  }

  bool ShouldFilterTableFileCreation(
      TableFileCreationReason reason) const override {
    should_filter_calls_.fetch_add(1);
    return filter_compaction_ && reason == TableFileCreationReason::kCompaction;
  }

  std::unique_ptr<CompactionFilter> CreateCompactionFilter(
      const CompactionFilter::Context& /*context*/) override {
    if (!create_filter_.load()) {
      return nullptr;
    }
    return std::make_unique<HotKeyPlacementFilter>(filter_mode_, is_hot_,
                                                   &calls_);
  }

  void SetCreateFilter(bool create_filter) { create_filter_ = create_filter; }
  void SetFilterCompaction(bool filter_compaction) {
    filter_compaction_ = filter_compaction;
  }
  int calls() const { return calls_.load(); }
  int should_filter_calls() const { return should_filter_calls_.load(); }

 private:
  const OutputPlacementMode factory_mode_;
  const OutputPlacementMode filter_mode_;
  const std::function<bool(const Slice&)> is_hot_;
  std::atomic<bool> create_filter_{true};
  bool filter_compaction_ = true;
  std::atomic<int> calls_{0};
  mutable std::atomic<int> should_filter_calls_{0};
};

std::function<bool(const Slice&)> HotKeys(std::set<std::string> hot_keys) {
  return [hot_keys = std::move(hot_keys)](const Slice& user_key) {
    return hot_keys.count(user_key.ToString()) > 0;
  };
}

std::function<bool(const Slice&)> HotPrefix() {
  return [](const Slice& user_key) { return user_key.starts_with("hot"); };
}
}  // namespace

class OutputPlacementByUserKeyTest : public DBTestBase {
 public:
  OutputPlacementByUserKeyTest()
      : DBTestBase("output_placement_by_user_key_test",
                   /*env_do_fsync=*/false) {}

 protected:
  static constexpr int kNumLevels = 7;
  static constexpr int kProximalLevel = kNumLevels - 2;
  static constexpr int kLastLevel = kNumLevels - 1;

  // Universal compaction with a cold last level and no automatic
  // compactions. Placement by user key is on when the filter reports
  // kByUserKey.
  Options PlacementOptions(const CompactionFilter* filter) {
    Options options = CurrentOptions();
    options.compaction_style = kCompactionStyleUniversal;
    options.num_levels = kNumLevels;
    options.disable_auto_compactions = true;
    options.last_level_temperature = Temperature::kCold;
    options.compaction_filter = filter;
    return options;
  }

  void CompactAll() {
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  }

  // Returns the user keys that each level shows to a reader: for every SST
  // file, the keys whose newest entry in that file is a value.
  std::vector<std::set<std::string>> KeysPerLevel() {
    std::vector<std::set<std::string>> keys(kNumLevels);
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    for (const auto& level : meta.levels) {
      for (const auto& file : level.files) {
        SstFileReader reader(last_options_);
        EXPECT_OK(reader.Open(file.db_path + "/" + file.name));
        std::unique_ptr<Iterator> iter(reader.NewIterator(ReadOptions()));
        for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
          keys[level.level].insert(iter->key().ToString());
        }
        EXPECT_OK(iter->status());
      }
    }
    return keys;
  }

  // Checks that proximal level files keep the default temperature and last
  // level files are cold.
  void VerifyTemperatures() {
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    for (const auto& file : meta.levels[kProximalLevel].files) {
      ASSERT_EQ(Temperature::kUnknown, file.temperature);
    }
    for (const auto& file : meta.levels[kLastLevel].files) {
      ASSERT_EQ(Temperature::kCold, file.temperature);
    }
  }

  // Checks Get() and a full iterator scan against `expected`, which maps
  // every user key that the test wrote to its value ("NOT_FOUND" when
  // deleted).
  void VerifyReads(const std::map<std::string, std::string>& expected,
                   const Snapshot* snapshot = nullptr) {
    std::map<std::string, std::string> expected_live;
    for (const auto& [key, value] : expected) {
      ASSERT_EQ(value, Get(key, snapshot)) << key;
      if (value != "NOT_FOUND") {
        expected_live.emplace(key, value);
      }
    }
    ReadOptions read_options;
    read_options.snapshot = snapshot;
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    std::map<std::string, std::string> scanned;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      scanned.emplace(iter->key().ToString(), iter->value().ToString());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(expected_live, scanned);
  }

  // Returns "<level>/<file name>" paths for CompactFiles().
  std::vector<std::string> FileNames(const std::vector<int>& levels,
                                     const std::vector<size_t>& indexes) {
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    std::vector<std::string> names;
    for (size_t i = 0; i < levels.size(); ++i) {
      const auto& file = meta.levels[levels[i]].files[indexes[i]];
      names.push_back(file.db_path + "/" + file.name);
    }
    return names;
  }
};

// Placement by user key does not depend on write time: old hot keys go to
// the proximal level and new cold keys go to the last level, with
// preclude_last_level_data_seconds = 0. Both versions of a hot key that a
// snapshot keeps go up together, and the filter is called once per user key.
TEST_F(OutputPlacementByUserKeyTest, OldHotKeysUpNewColdKeysLast) {
  std::atomic<int> calls{0};
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey,
                               HotKeys({"hot1", "hot2"}), &calls);
  Options options = PlacementOptions(&filter);
  ASSERT_EQ(0, options.preclude_last_level_data_seconds);
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot1", "old"));
  ASSERT_OK(Put("hot2", "old"));
  ASSERT_OK(Put("cold1", "old"));
  ASSERT_OK(Flush());
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("hot1", "new"));
  ASSERT_OK(Put("cold2", "new"));
  ASSERT_OK(Put("cold3", "new"));
  ASSERT_OK(Flush());
  CompactAll();

  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  const std::vector<std::set<std::string>> keys = KeysPerLevel();
  ASSERT_EQ((std::set<std::string>{"hot1", "hot2"}), keys[kProximalLevel]);
  ASSERT_EQ((std::set<std::string>{"cold1", "cold2", "cold3"}),
            keys[kLastLevel]);
  VerifyTemperatures();
  // Five user keys, although hot1 has two entries.
  ASSERT_EQ(5, calls.load());

  VerifyReads({{"hot1", "new"},
               {"hot2", "old"},
               {"cold1", "old"},
               {"cold2", "new"},
               {"cold3", "new"}});
  VerifyReads({{"hot1", "old"},
               {"hot2", "old"},
               {"cold1", "old"},
               {"cold2", "NOT_FOUND"},
               {"cold3", "NOT_FOUND"}},
              snapshot);
  db_->ReleaseSnapshot(snapshot);
}

// A compaction that leaves out a proximal level file reserves only part of
// the key range for proximal output. Layout before the compaction (keys "a"
// to "z", hot keys "b", "d", "h" and "x"):
//   L5: P1 [a-f] (no "b")   P2 [m-r]
//   L6: [a-z], sequence numbers zeroed
// Compacting P1 + L6 reserves [a-f]. Hot "b" (only on L6, sequence number
// zero) and hot "d" (both versions) move up. Hot "h" and "x" are outside
// [a-f] and stay on L6, so the new L5 file cannot overlap P2. Test cases:
// * kPoints: P1 has only point entries.
// * kRangeDeletion: P1 has a range deletion, so everything goes to L6,
//   including the range tombstone.
// * kDeleteTriggered: P1 has point deletions and is marked for compaction by
//   CompactOnDeletionCollector. An automatic delete-triggered compaction picks
//   P1 and the L6 files that overlap it. L6 is split into [a-j] and [k-z] so
//   that this compaction does not need P2.
enum class PartialRangeCase { kPoints, kRangeDeletion, kDeleteTriggered };

class OutputPlacementPartialRangeTest
    : public OutputPlacementByUserKeyTest,
      public testing::WithParamInterface<PartialRangeCase> {};

TEST_P(OutputPlacementPartialRangeTest, CompactP1AndLastLevel) {
  const PartialRangeCase test_case = GetParam();
  const bool with_range_deletion =
      test_case == PartialRangeCase::kRangeDeletion;
  auto factory = std::make_shared<HotKeyPlacementFilterFactory>(
      OutputPlacementMode::kByUserKey, OutputPlacementMode::kByUserKey,
      HotKeys({"b", "d", "h", "x"}));
  Options options = PlacementOptions(nullptr);
  options.compaction_filter_factory = factory;
  if (test_case == PartialRangeCase::kDeleteTriggered) {
    // Marks a file with at least 2 deletions among 4 consecutive entries.
    options.table_properties_collector_factories.emplace_back(
        NewCompactOnDeletionCollectorFactory(/*sliding_window_size=*/4,
                                             /*deletion_trigger=*/2));
    // P1 and P2 form one sorted run, so with L6 there are 2 sorted runs,
    // fewer than this trigger. Only the marked file causes a compaction.
    options.level0_file_num_compaction_trigger = 4;
  }
  DestroyAndReopen(options);

  // Build the layout with no filter, so every compaction to L6 writes only
  // to L6.
  factory->SetCreateFilter(false);
  std::map<std::string, std::string> expected;
  const char last_key_of_first_file =
      test_case == PartialRangeCase::kDeleteTriggered ? 'j' : 'z';
  for (char c = 'a'; c <= 'z'; ++c) {
    expected[std::string(1, c)] = "l";
    ASSERT_OK(Put(std::string(1, c), "l"));
    if (c == last_key_of_first_file || c == 'z') {
      ASSERT_OK(Flush());
      ASSERT_OK(db_->CompactFiles(CompactionOptions(), FileNames({0}, {0}),
                                  kLastLevel));
    }
  }
  ASSERT_EQ(test_case == PartialRangeCase::kDeleteTriggered ? "0,0,0,0,0,0,2"
                                                            : "0,0,0,0,0,0,1",
            FilesPerLevel());
  // The snapshot keeps the L6 versions of the keys that P1 changes.
  const Snapshot* snapshot = db_->GetSnapshot();
  const std::map<std::string, std::string> expected_at_snapshot = expected;

  if (with_range_deletion) {
    ASSERT_OK(Put("a", "p1"));
    ASSERT_OK(Put("f", "p1"));
    // Deletes "c" and "d".
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "c", "e"));
    expected["a"] = expected["f"] = "p1";
    expected["c"] = expected["d"] = "NOT_FOUND";
  } else if (test_case == PartialRangeCase::kDeleteTriggered) {
    for (const char* key : {"a", "d", "f"}) {
      ASSERT_OK(Put(key, "p1"));
      expected[key] = "p1";
    }
    for (const char* key : {"c", "e"}) {
      ASSERT_OK(Delete(key));
      expected[key] = "NOT_FOUND";
    }
  } else {
    for (const char* key : {"a", "c", "d", "e", "f"}) {
      ASSERT_OK(Put(key, "p1"));
      expected[key] = "p1";
    }
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), FileNames({0}, {0}),
                              kProximalLevel));
  for (char c = 'm'; c <= 'r'; ++c) {
    ASSERT_OK(Put(std::string(1, c), "p2"));
    expected[std::string(1, c)] = "p2";
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), FileNames({0}, {0}),
                              kProximalLevel));
  const std::string last_level_files =
      test_case == PartialRangeCase::kDeleteTriggered ? "2" : "1";
  ASSERT_EQ("0,0,0,0,0,2," + last_level_files, FilesPerLevel());

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  const std::string p2_name = meta.levels[kProximalLevel].files[1].name;

  factory->SetCreateFilter(true);
  if (test_case == PartialRangeCase::kDeleteTriggered) {
    ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  } else {
    ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                                FileNames({kProximalLevel, kLastLevel}, {0, 0}),
                                kLastLevel));
  }
  // P2 was not part of the compaction.
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1, std::count_if(meta.levels[kProximalLevel].files.begin(),
                             meta.levels[kProximalLevel].files.end(),
                             [&](const SstFileMetaData& file) {
                               return file.name == p2_name;
                             }));

  std::set<std::string> expected_proximal = {"m", "n", "o", "p", "q", "r"};
  if (!with_range_deletion) {
    expected_proximal.insert({"b", "d"});
  }
  const std::vector<std::set<std::string>> keys = KeysPerLevel();
  ASSERT_EQ(expected_proximal, keys[kProximalLevel]);
  ASSERT_EQ(1, keys[kLastLevel].count("h"));
  ASSERT_EQ(1, keys[kLastLevel].count("x"));
  ASSERT_EQ(with_range_deletion ? 1 : 0, keys[kLastLevel].count("b"));
  if (!with_range_deletion) {
    // No version of hot "d" is on the last level. The old version moved up to
    // the proximal level, where the new version is.
    ASSERT_EQ(0, keys[kLastLevel].count("d"));
  }
  ASSERT_EQ((with_range_deletion ? "0,0,0,0,0,1," : "0,0,0,0,0,2,") +
                last_level_files,
            FilesPerLevel());
  VerifyTemperatures();
  // A compaction with a range deletion does not call GetOutputDecision().
  if (with_range_deletion) {
    ASSERT_EQ(0, factory->calls());
  } else {
    ASSERT_GT(factory->calls(), 0);
  }

  VerifyReads(expected);
  VerifyReads(expected_at_snapshot, snapshot);
  db_->ReleaseSnapshot(snapshot);
  Reopen(options);
  VerifyReads(expected);
}

INSTANTIATE_TEST_CASE_P(OutputPlacementPartialRangeTest,
                        OutputPlacementPartialRangeTest,
                        testing::Values(PartialRangeCase::kPoints,
                                        PartialRangeCase::kRangeDeletion,
                                        PartialRangeCase::kDeleteTriggered));

// A hot key whose sequence number was zeroed on the proximal level, followed
// by a newer write of the key: reads return the newer value before and after
// the next full compaction.
TEST_F(OutputPlacementByUserKeyTest, ZeroSequenceHotKeyThenNewerWrite) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot", "v1"));
  ASSERT_OK(Put("cold", "v1"));
  ASSERT_OK(Flush());
  CompactAll();
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  ASSERT_EQ(2, files.size());
  for (const auto& file : files) {
    ASSERT_EQ(0, file.largest_seqno);
  }
  ASSERT_EQ((std::set<std::string>{"hot"}), KeysPerLevel()[kProximalLevel]);

  ASSERT_OK(Put("hot", "v2"));
  ASSERT_OK(Flush());
  VerifyReads({{"hot", "v2"}, {"cold", "v1"}});
  CompactAll();
  ASSERT_EQ((std::set<std::string>{"hot"}), KeysPerLevel()[kProximalLevel]);
  VerifyReads({{"hot", "v2"}, {"cold", "v1"}});
  Reopen(options);
  VerifyReads({{"hot", "v2"}, {"cold", "v1"}});
}

// Placement by user key ignores the sequence number cutoff that per-key
// placement by age computes. That cutoff can be low even with
// preclude_last_level_data_seconds = 0, for example when
// preserve_internal_time_seconds > 0 and reading the clock fails. The test
// sets the cutoff to 0 with a sync point. Placement by user key must not fall
// back to placement by age: a compaction with a range deletion writes the
// range tombstone and every entry to the last level.
TEST_F(OutputPlacementByUserKeyTest, IgnoresAgeCutoffForRangeTombstones) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot_a", "v1"));
  ASSERT_OK(Put("hot_b", "v1"));
  ASSERT_OK(Put("hot_c", "v1"));
  ASSERT_OK(Flush());
  // The snapshot keeps the entries that the range deletion covers.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             "hot_a", "hot_c"));
  ASSERT_OK(Flush());

  std::atomic<int> cutoff_calls{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) {
        *static_cast<SequenceNumber*>(arg) = 0;
        cutoff_calls.fetch_add(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(cutoff_calls.load(), 0);
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  VerifyReads(
      {{"hot_a", "NOT_FOUND"}, {"hot_b", "NOT_FOUND"}, {"hot_c", "v1"}});
  VerifyReads({{"hot_a", "v1"}, {"hot_b", "v1"}, {"hot_c", "v1"}}, snapshot);
  db_->ReleaseSnapshot(snapshot);
}

// SST files written before RocksDB 5.15.0 have no "rocksdb.num.range-deletions"
// table property, so their range deletion count reads 0. The test makes every
// input file report 0 with a sync point. A compaction that reads such a file
// with a range deletion must still write every key to the last level. Otherwise
// the compaction would place "hot_a", which the snapshot keeps, on the proximal
// level, while the range tombstone that covers it goes to the last level. A
// read at the latest sequence number would then return the deleted "hot_a".
TEST_F(OutputPlacementByUserKeyTest, RangeDeletionWithoutCountProperty) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot_a", "v1"));
  ASSERT_OK(Put("hot_c", "v1"));
  ASSERT_OK(Flush());
  // The snapshot keeps "hot_a", which the range deletion covers.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             "hot_a", "hot_b"));
  ASSERT_OK(Put("hot_d", "v1"));
  ASSERT_OK(Flush());

  std::atomic<int> zeroed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:NumRangeDeletions",
      [&](void* arg) {
        *static_cast<uint64_t*>(arg) = 0;
        zeroed.fetch_add(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(2, zeroed.load());
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  VerifyReads({{"hot_a", "NOT_FOUND"}, {"hot_c", "v1"}, {"hot_d", "v1"}});
  VerifyReads({{"hot_a", "v1"}, {"hot_c", "v1"}, {"hot_d", "NOT_FOUND"}},
              snapshot);
  db_->ReleaseSnapshot(snapshot);
}

// When the input table properties report no range deletion, the compaction asks
// each input file's table reader for its range tombstones. If that table lookup
// fails, the compaction cannot rule out a range deletion, so it writes every
// key to the last level. The test fails the lookup with a sync point.
TEST_F(OutputPlacementByUserKeyTest, RangeDeletionCheckErrorWritesAllLast) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot_a", "v1"));
  ASSERT_OK(Put("cold_a", "v1"));
  ASSERT_OK(Flush());

  std::atomic<int> failed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:TableStatus", [&](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected");
        failed.fetch_add(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(1, failed.load());
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  VerifyReads({{"hot_a", "v1"}, {"cold_a", "v1"}});

  // Check that the injected error caused the result above. A second compaction
  // of the same keys plus "hot_b", without the error, places output by user
  // key: hot keys go to the proximal level and "cold_a" to the last level.
  ASSERT_OK(Put("hot_b", "v1"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  VerifyReads({{"hot_a", "v1"}, {"hot_b", "v1"}, {"cold_a", "v1"}});
}

// Records the temperature, IO priority and IO activity of each SST file open.
class SstOpenRecordingFS : public FileSystemWrapper {
 public:
  struct SstOpen {
    uint64_t file_number;
    Temperature temperature;
    Env::IOPriority priority;
    Env::IOActivity activity;
  };

  explicit SstOpenRecordingFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  static const char* kClassName() { return "SstOpenRecordingFS"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    uint64_t number = 0;
    FileType type = kTempFile;
    if (ParseFileName(fname.substr(fname.find_last_of('/') + 1), &number,
                      &type) &&
        type == kTableFile) {
      MutexLock lock(&mutex_);
      opens_.push_back({number, opts.temperature,
                        opts.io_options.rate_limiter_priority,
                        opts.io_options.io_activity});
    }
    return target()->NewRandomAccessFile(fname, opts, result, dbg);
  }

  size_t NumOpens() {
    MutexLock lock(&mutex_);
    return opens_.size();
  }

  // Returns the opens after the first `begin` ones.
  std::vector<SstOpen> OpensSince(size_t begin) {
    MutexLock lock(&mutex_);
    return std::vector<SstOpen>(opens_.begin() + begin, opens_.end());
  }

 private:
  port::Mutex mutex_;
  std::vector<SstOpen> opens_;
};

// The range deletion check may open input files. It must open them like the
// compaction input iterator does, because the TableReader that it adds to the
// table cache keeps its settings for later reads. With a bounded table cache,
// the compaction reads only the properties block of each input file before the
// check (Version::GetTableProperties()), so the check opens each file. Each
// open must use the compaction IO priority (Env::IO_LOW without a write stall),
// Env::IOActivity::kCompaction, and the file's temperature. The test checks the
// temperature of the last-level file, which is kCold.
TEST_F(OutputPlacementByUserKeyTest, RangeDeletionCheckOpensLikeCompaction) {
  std::shared_ptr<SstOpenRecordingFS> fs =
      std::make_shared<SstOpenRecordingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  options.env = env.get();
  options.max_open_files = 100;
  DestroyAndReopen(options);
  // Close the DB before `env` is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });

  ASSERT_OK(Put("hot_a", "v1"));
  ASSERT_OK(Put("cold_a", "v1"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_OK(Put("hot_b", "v1"));
  ASSERT_OK(Flush());
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1U, meta.levels[kNumLevels - 1].files.size());
  const uint64_t last_level_file =
      meta.levels[kNumLevels - 1].files[0].file_number;
  // Reopen without loading the table files, then remove the TableReaders that
  // the open added, so that no input file has a TableReader.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandler::LoadTables:skip_load_table_files",
      [&](void* skip_load) { *static_cast<bool*>(skip_load) = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  dbfull()->TEST_table_cache()->EraseUnRefEntries();
  ASSERT_EQ(0U, dbfull()->TEST_table_cache()->GetUsage());

  // All NumRangeDeletions callbacks run before the first check opens a file.
  // The check of each file runs after the previous TableStatus callback (for
  // the first file, after the last NumRangeDeletions callback) and before its
  // own TableStatus callback.
  std::vector<SstOpenRecordingFS::SstOpen> check_opens;
  size_t begin = 0;
  int checked = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:NumRangeDeletions",
      [&](void* /*arg*/) { begin = fs->NumOpens(); });
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:TableStatus", [&](void* arg) {
        ASSERT_OK(*static_cast<Status*>(arg));
        std::vector<SstOpenRecordingFS::SstOpen> opens = fs->OpensSince(begin);
        check_opens.insert(check_opens.end(), opens.begin(), opens.end());
        begin = fs->NumOpens();
        ++checked;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(3, checked);
  ASSERT_EQ(3U, check_opens.size());
  int last_level_opens = 0;
  for (const SstOpenRecordingFS::SstOpen& open : check_opens) {
    SCOPED_TRACE("file " + std::to_string(open.file_number));
    ASSERT_EQ(Env::IO_LOW, open.priority);
    ASSERT_EQ(Env::IOActivity::kCompaction, open.activity);
    if (open.file_number == last_level_file) {
      ASSERT_EQ(Temperature::kCold, open.temperature);
      ++last_level_opens;
    }
  }
  ASSERT_EQ(1, last_level_opens);
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  VerifyReads({{"hot_a", "v1"}, {"hot_b", "v1"}, {"cold_a", "v1"}});
}

#if !defined(OS_MACOSX) && !defined(OS_OPENBSD) && !defined(OS_WIN)
// When only compaction reads use direct IO, the compaction input iterator opens
// each input file with a separate TableReader that is not added to the table
// cache. The range deletion check must do the same, so that a TableReader
// opened with the compaction's direct IO file options never serves other
// reads. The test checks that the table cache stays empty while the check runs.
TEST_F(OutputPlacementByUserKeyTest, RangeDeletionCheckWithCompactionDirectIO) {
  if (!IsDirectIOSupported()) {
    ROCKSDB_GTEST_BYPASS("Direct IO not supported");
    return;
  }
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  options.use_direct_io_for_compaction_reads = true;
  options.use_direct_reads = false;
  options.max_open_files = 100;
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot_a", "v1"));
  ASSERT_OK(Put("cold_a", "v1"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_OK(Put("hot_b", "v1"));
  ASSERT_OK(Flush());
  // Reopen without loading the table files, then remove the TableReaders that
  // the open added, so that the table cache is empty.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandler::LoadTables:skip_load_table_files",
      [&](void* skip_load) { *static_cast<bool*>(skip_load) = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  dbfull()->TEST_table_cache()->EraseUnRefEntries();
  ASSERT_EQ(0U, dbfull()->TEST_table_cache()->GetUsage());

  std::vector<size_t> cache_usage;
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:TableStatus", [&](void* arg) {
        ASSERT_OK(*static_cast<Status*>(arg));
        cache_usage.push_back(dbfull()->TEST_table_cache()->GetUsage());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(3U, cache_usage.size());
  for (size_t usage : cache_usage) {
    ASSERT_EQ(0U, usage);
  }
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  VerifyReads({{"hot_a", "v1"}, {"hot_b", "v1"}, {"cold_a", "v1"}});
}
#endif  // !defined(OS_MACOSX) && !defined(OS_OPENBSD) && !defined(OS_WIN)

// Only the last-level output counts blob garbage, so a compaction whose
// inputs reference blob files writes everything to the last level. Such
// references remain when a column family used enable_blob_files = true and
// then turned it off to use placement by user key. Worked example (the file
// numbers are examples):
//   1. With blob files on, flush "c1" and "h0" (blob file B1), then flush
//      "h1", "h2" and "h3" (blob file B2), and compact both into one L6 file.
//      The file metadata records only its oldest referenced blob file, B1.
//   2. Reopen with blob files off and a filter that marks keys starting with
//      "h" as hot. Write the cold key "z9" and run a full compaction. A
//      compaction records blob garbage only from the output that receives its
//      last key, so "z9" sorts last to make that the last-level output.
// If hot keys went to L5, their blob references would not be counted as
// still used. B2 would then look like all garbage and would be deleted while
// the new L5 file still references it, so reads of "h1" to "h3" would fail.
// A second full compaction must then also succeed: RocksDB rejects a
// compaction result in which the blob garbage of a file is larger than its
// totals.
TEST_F(OutputPlacementByUserKeyTest, OldBlobReferencesStayOnLastLevel) {
  Options options = PlacementOptions(/*filter=*/nullptr);
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);

  ASSERT_OK(Put("c1", "c1_value"));
  ASSERT_OK(Put("h0", "h0_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("h1", "h1_value"));
  ASSERT_OK(Put("h2", "h2_value"));
  ASSERT_OK(Put("h3", "h3_value"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(2U, GetBlobFileNumbers().size());

  HotKeyPlacementFilter filter(
      OutputPlacementMode::kByUserKey,
      [](const Slice& user_key) { return user_key.starts_with("h"); });
  options = PlacementOptions(&filter);
  options.enable_blob_files = false;
  Reopen(options);

  ASSERT_OK(Put("z9", "z9_value"));
  ASSERT_OK(Flush());
  const std::map<std::string, std::string> expected = {
      {"c1", "c1_value"}, {"h0", "h0_value"}, {"h1", "h1_value"},
      {"h2", "h2_value"}, {"h3", "h3_value"}, {"z9", "z9_value"}};
  // The blob reference check comes before the range deletion check, which may
  // open input files, so the range deletion check does not run.
  std::atomic<int> range_deletion_checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::InputsMayHaveRangeDeletions:NumRangeDeletions",
      [&](void* /*arg*/) { range_deletion_checks.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactAll();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(0, range_deletion_checks.load());
  VerifyReads(expected);
  ASSERT_EQ(2U, GetBlobFileNumbers().size());
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

  CompactAll();
  VerifyReads(expected);
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
}

// A manual compaction with CompactRangeOptions::skip_missing_blob_files = true
// can rewrite blob references, and only the last-level output counts blob
// garbage. So it writes every key to the last level and does not call
// GetOutputDecision(). The check does not look at the inputs, to keep this rare
// repair path simple, so this also happens when no input references a blob
// file.
TEST_F(OutputPlacementByUserKeyTest, SkipMissingBlobFilesWritesAllToLastLevel) {
  std::atomic<int> calls{0};
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix(),
                               &calls);
  DestroyAndReopen(PlacementOptions(&filter));

  ASSERT_OK(Put("hot1", "v1"));
  ASSERT_OK(Put("cold1", "v1"));
  ASSERT_OK(Flush());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  cro.skip_missing_blob_files = true;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(0, calls.load());
  VerifyReads({{"hot1", "v1"}, {"cold1", "v1"}});
}

// Best-efforts BlobDB repair records a missing blob file as dropped. A
// compaction whose inputs may reference a dropped blob file repairs those
// references. To keep this rare repair path simple, it writes every key to the
// last level and does not call GetOutputDecision(). Here the dropped file is
// the only blob file of the DB, so no input references a live blob file, and
// the dropped file is the only reason to turn placement off.
TEST_F(OutputPlacementByUserKeyTest, DroppedBlobFileWritesAllToLastLevel) {
  Options options = PlacementOptions(/*filter=*/nullptr);
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("cold1", "lost_value"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(1U, blob_files.size());
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, blob_files[0])));
  options.best_efforts_blob_db_repair = true;
  Reopen(options);
  ASSERT_TRUE(GetBlobFileNumbers().empty());

  std::atomic<int> calls{0};
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix(),
                               &calls);
  Reopen(PlacementOptions(&filter));
  ASSERT_EQ(blob_files, dbfull()
                            ->GetVersionSet()
                            ->GetColumnFamilySet()
                            ->GetDefault()
                            ->current()
                            ->storage_info()
                            ->GetDroppedBlobFiles());
  ASSERT_OK(Put("hot1", "v1"));
  ASSERT_OK(Flush());
  CompactAll();

  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  ASSERT_EQ(0, calls.load());
  VerifyReads({{"hot1", "v1"}, {"cold1", "NOT_FOUND"}});
}

// Deletions and merge operands are placed with their user key. The filter is
// not called for them through FilterV2/V3, so a placement made on that path
// would split the versions of a key between levels.
TEST_F(OutputPlacementByUserKeyTest, DeletionsAndMergesFollowTheirKey) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ASSERT_OK(Put("hot_deleted", "v1"));
  ASSERT_OK(Put("hot_single_deleted", "v1"));
  ASSERT_OK(Put("hot_merged", "base"));
  ASSERT_OK(Put("cold", "v1"));
  ASSERT_OK(Flush());
  // The snapshot keeps the older entries, so the compaction writes both
  // entries of each hot key.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Delete("hot_deleted"));
  ASSERT_OK(SingleDelete("hot_single_deleted"));
  ASSERT_OK(Merge("hot_merged", "m1"));
  ASSERT_OK(Flush());
  CompactAll();

  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  ASSERT_EQ((std::set<std::string>{"cold"}), KeysPerLevel()[kLastLevel]);
  VerifyReads({{"hot_deleted", "NOT_FOUND"},
               {"hot_single_deleted", "NOT_FOUND"},
               {"hot_merged", "base,m1"},
               {"cold", "v1"}});
  VerifyReads({{"hot_deleted", "v1"},
               {"hot_single_deleted", "v1"},
               {"hot_merged", "base"},
               {"cold", "v1"}},
              snapshot);
  db_->ReleaseSnapshot(snapshot);
}

// The empty user key is a valid key. Before the first entry, the previous
// output key is also empty, so the placement must not take an empty first key
// as a repeat of the previous key. Here the empty key is hot and is the first
// key of the compaction, and snapshots keep three versions of it. Hot "b" and
// cold "a" and "c" also have three versions each. All versions of a key go to
// the level of that key, in order, and the filter is called once per user key.
TEST_F(OutputPlacementByUserKeyTest, EmptyKeyAndSnapshotVersions) {
  std::atomic<int> calls{0};
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey,
                               HotKeys({"", "b"}), &calls);
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);

  // ManagedSnapshot releases each snapshot when the test returns, also when a
  // failed assertion returns early.
  std::vector<std::unique_ptr<ManagedSnapshot>> snapshots;
  for (int v = 0; v < 3; ++v) {
    const std::string value = "v" + std::to_string(v);
    ASSERT_OK(Put("", value));
    ASSERT_OK(Put("a", value));
    ASSERT_OK(Put("b", value));
    ASSERT_OK(Put("c", value));
    ASSERT_OK(Flush());
    snapshots.push_back(std::make_unique<ManagedSnapshot>(db_.get()));
  }
  CompactAll();

  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  const std::vector<std::set<std::string>> keys = KeysPerLevel();
  ASSERT_EQ((std::set<std::string>{"", "b"}), keys[kProximalLevel]);
  ASSERT_EQ((std::set<std::string>{"a", "c"}), keys[kLastLevel]);
  ASSERT_EQ(4, calls.load());

  // Every version is kept and sits on the level of its key.
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (int level : {kProximalLevel, kLastLevel}) {
    ASSERT_EQ(1u, meta.levels[level].files.size());
    const auto& file = meta.levels[level].files[0];
    SstFileReader reader(last_options_);
    ASSERT_OK(reader.Open(file.db_path + "/" + file.name));
    std::unique_ptr<Iterator> iter = reader.NewTableIterator();
    std::vector<std::string> seen;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ParsedInternalKey pik;
      ASSERT_OK(ParseInternalKey(iter->key(), &pik, /*log_err_key=*/true));
      seen.push_back(pik.user_key.ToString() + "@" + iter->value().ToString());
    }
    ASSERT_OK(iter->status());
    if (level == kProximalLevel) {
      ASSERT_EQ((std::vector<std::string>{"@v2", "@v1", "@v0", "b@v2", "b@v1",
                                          "b@v0"}),
                seen);
    } else {
      ASSERT_EQ((std::vector<std::string>{"a@v2", "a@v1", "a@v0", "c@v2",
                                          "c@v1", "c@v0"}),
                seen);
    }
  }
  for (int v = 0; v < 3; ++v) {
    const std::string value = "v" + std::to_string(v);
    VerifyReads({{"", value}, {"a", value}, {"b", value}, {"c", value}},
                snapshots[v]->snapshot());
  }
}

// A filter given in `compaction_filter` is shared by the subcompactions of a
// compaction, which call it from several threads. Each user key is still
// placed once and by its own answer.
TEST_F(OutputPlacementByUserKeyTest, SharedFilterWithSubcompactions) {
  class SubcompactionCounter : public EventListener {
   public:
    void OnSubcompactionCompleted(
        const SubcompactionJobInfo& /*info*/) override {
      count.fetch_add(1);
    }
    std::atomic<int> count{0};
  };
  constexpr int kNumKeys = 2000;
  std::set<std::string> hot_keys;
  std::set<std::string> cold_keys;
  for (int i = 0; i < kNumKeys; ++i) {
    (i % 3 == 0 ? hot_keys : cold_keys).insert(Key(i));
  }
  std::atomic<int> calls{0};
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey,
                               HotKeys(hot_keys), &calls);
  auto listener = std::make_shared<SubcompactionCounter>();
  Options options = PlacementOptions(&filter);
  options.max_subcompactions = 2;
  options.target_file_size_base = 32 << 10;
  options.compression = kNoCompression;
  options.listeners.push_back(listener);
  DestroyAndReopen(options);

  Random rnd(301);
  std::map<std::string, std::string> expected;
  // Two L0 files with the even and the odd keys, so that their key anchors
  // differ and the compaction can be split.
  for (int file = 0; file < 2; ++file) {
    for (int i = file; i < kNumKeys; i += 2) {
      expected[Key(i)] = rnd.RandomString(1000);
      ASSERT_OK(Put(Key(i), expected[Key(i)]));
    }
    ASSERT_OK(Flush());
  }
  CompactionOptions compact_options;
  compact_options.max_subcompactions = 2;
  ASSERT_OK(db_->CompactFiles(compact_options, FileNames({0, 0}, {0, 1}),
                              kLastLevel));

  ASSERT_GT(listener->count.load(), 1);
  const std::vector<std::set<std::string>> keys = KeysPerLevel();
  ASSERT_EQ(hot_keys, keys[kProximalLevel]);
  ASSERT_EQ(cold_keys, keys[kLastLevel]);
  ASSERT_EQ(kNumKeys, calls.load());
  VerifyReads(expected);
}

// Without a filter that places by user key, compactions write everything to
// the last level: a factory that returns no filter, a factory filter that
// reports kDefault, and a column family with a kDefault filter.
TEST_F(OutputPlacementByUserKeyTest, NoPlacementFilterWritesAllToLastLevel) {
  for (int test_case = 0; test_case < 3; ++test_case) {
    SCOPED_TRACE("test_case=" + std::to_string(test_case));
    std::atomic<int> calls{0};
    HotKeyPlacementFilter default_filter(OutputPlacementMode::kDefault,
                                         HotPrefix(), &calls);
    auto factory = std::make_shared<HotKeyPlacementFilterFactory>(
        OutputPlacementMode::kByUserKey,
        test_case == 1 ? OutputPlacementMode::kDefault
                       : OutputPlacementMode::kByUserKey,
        HotPrefix());
    factory->SetCreateFilter(test_case != 0);
    Options options = PlacementOptions(nullptr);
    if (test_case == 2) {
      options.compaction_filter = &default_filter;
    } else {
      options.compaction_filter_factory = factory;
    }
    DestroyAndReopen(options);

    ASSERT_OK(Put("hot", "v1"));
    ASSERT_OK(Put("cold", "v1"));
    ASSERT_OK(Flush());
    CompactAll();
    ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
    ASSERT_EQ(0, calls.load());
    ASSERT_EQ(0, factory->calls());
    VerifyReads({{"hot", "v1"}, {"cold", "v1"}});
    // Close the DB before default_filter goes out of scope: in test case 2,
    // options.compaction_filter points to it.
    Close();
  }
}

// Turning placement by user key off later is safe: the next full compaction
// writes the hot keys from the proximal level to the last level.
TEST_F(OutputPlacementByUserKeyTest, TurnOffPlacement) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_OK(Put("hot", "v1"));
  ASSERT_OK(Put("cold", "v1"));
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());

  HotKeyPlacementFilter default_filter(OutputPlacementMode::kDefault,
                                       HotPrefix());
  options.compaction_filter = &default_filter;
  Reopen(options);
  VerifyReads({{"hot", "v1"}, {"cold", "v1"}});
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());
  VerifyTemperatures();
  VerifyReads({{"hot", "v1"}, {"cold", "v1"}});
}

// Universal trivial moves into the last level are disabled in this mode,
// because the moved file would keep its hot keys on the last level. The
// first loop round (no placement filter) checks that the same writes do
// cause a trivial move.
TEST_F(OutputPlacementByUserKeyTest, TrivialMoveIntoLastLevelDisabled) {
  for (bool place_by_key : {false, true}) {
    SCOPED_TRACE("place_by_key=" + std::to_string(place_by_key));
    HotKeyPlacementFilter filter(place_by_key ? OutputPlacementMode::kByUserKey
                                              : OutputPlacementMode::kDefault,
                                 HotKeys({"b_hot", "d_hot"}));
    Options options = PlacementOptions(&filter);
    options.disable_auto_compactions = false;
    options.level0_file_num_compaction_trigger = 2;
    options.compaction_options_universal.allow_trivial_move = true;
    // Declared before `close_db`, so it outlives the background compactions
    // that Close() waits for.
    std::atomic<int> trivial_moves{0};
    DestroyAndReopen(options);
    // Stop background compactions before `filter` goes out of scope.
    Defer close_db([&] { Close(); });

    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:TrivialMove",
        [&](void*) { trivial_moves.fetch_add(1); });
    SyncPoint::GetInstance()->EnableProcessing();
    // Two L0 files with key ranges that do not overlap.
    ASSERT_OK(Put("a_cold", "v1"));
    ASSERT_OK(Put("b_hot", "v1"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("c_cold", "v1"));
    ASSERT_OK(Put("d_hot", "v1"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    if (place_by_key) {
      ASSERT_EQ(0, trivial_moves.load());
      ASSERT_EQ((std::set<std::string>{"b_hot", "d_hot"}),
                KeysPerLevel()[kProximalLevel]);
      VerifyTemperatures();
    } else {
      ASSERT_GT(trivial_moves.load(), 0);
    }
    VerifyReads(
        {{"a_cold", "v1"}, {"b_hot", "v1"}, {"c_cold", "v1"}, {"d_hot", "v1"}});
  }
}

// Counts the compactions that read a last level file.
class LastLevelInputListener : public EventListener {
 public:
  explicit LastLevelInputListener(int last_level) : last_level_(last_level) {}
  void OnCompactionBegin(DB* /*db*/, const CompactionJobInfo& info) override {
    for (const auto& file : info.input_file_infos) {
      if (file.level == last_level_) {
        count.fetch_add(1);
        break;
      }
    }
  }
  std::atomic<int> count{0};

 private:
  const int last_level_;
};

// After a compaction to the last level, the proximal run holds the hot keys
// and the last run holds the cold keys. The tests below keep much more hot
// data than cold data, so the size ratio rule would pick the proximal run and
// the last run together, and size amplification counting the last run would
// pick a full compaction. Either compaction only splits the keys into the
// same two runs again. Neither may happen; WaitForCompact() would time out if
// the picker picked them again and again.
TEST_F(OutputPlacementByUserKeyTest, NoRewriteOfProximalAndLastRunTrigger2) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  auto listener = std::make_shared<LastLevelInputListener>(kLastLevel);
  Options options = PlacementOptions(&filter);
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.push_back(listener);
  DestroyAndReopen(options);
  // Stop background compactions before `filter` goes out of scope.
  Defer close_db([&] { Close(); });

  Random rnd(301);
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("hot" + std::to_string(i), rnd.RandomString(1000)));
  }
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Put("cold" + std::to_string(i), rnd.RandomString(100)));
  }
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  const int initial_count = listener->count.load();

  // Two sorted runs already meet the trigger of 2.
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(50);
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  // Each new L0 file is merged into the proximal run only.
  for (int round = 0; round < 3; ++round) {
    for (int i = 0; i < 5; ++i) {
      ASSERT_OK(Put("hot" + std::to_string(i), rnd.RandomString(1000)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  }
  ASSERT_EQ(initial_count, listener->count.load());
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
}

// Same rule with the default trigger of 4 and this shape of sorted runs:
//   L0: small   L4: larger   L5: hot, largest   L6: cold, small
// The size ratio rule cannot start a candidate at L0 or L4 (each is much
// smaller than the next run), so without the rule it would pick L5 + L6 and
// leave four sorted runs, again and again.
TEST_F(OutputPlacementByUserKeyTest, NoRewriteOfProximalAndLastRunTrigger4) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  auto listener = std::make_shared<LastLevelInputListener>(kLastLevel);
  Options options = PlacementOptions(&filter);
  options.level0_file_num_compaction_trigger = 4;
  options.listeners.push_back(listener);
  DestroyAndReopen(options);
  // Stop background compactions before `filter` goes out of scope.
  Defer close_db([&] { Close(); });

  Random rnd(301);
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("hot" + std::to_string(i), rnd.RandomString(1000)));
  }
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Put("cold" + std::to_string(i), rnd.RandomString(100)));
  }
  ASSERT_OK(Flush());
  CompactAll();
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Put("warm" + std::to_string(i), rnd.RandomString(1000)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), FileNames({0}, {0}), 4));
  ASSERT_OK(Put("new", "v1"));
  ASSERT_OK(Flush());
  ASSERT_EQ("1,0,0,0,1,1,1", FilesPerLevel());
  const int initial_count = listener->count.load();

  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(50);
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_EQ(initial_count, listener->count.load());
  ASSERT_EQ("v1", Get("new"));
}

// Checks the write trigger limits in the CompactionFilter::OutputPlacementMode
// comment for one layout. The test uses level0_file_num_compaction_trigger = 3,
// the default max_read_amp (so the run limit is 3) and min_merge_width = 4.
// The larger of 3 - 1 and 3 + 4 - 2 is 5. The layout has five sorted runs:
//   L0: three small files   L5: hot, large   L6: cold, small
// The size amplification rule leaves out the last run in this mode and finds
// the L0 files small next to L5. The size ratio rule finds at most three runs
// in a row (the L0 files stop at the much larger L5), fewer than 4. The sorted
// run number rule may merge 5 - 3 + 1 = 3 runs, fewer than 4. So no compaction
// is picked, and with both write triggers at 5, writes stop. With both write
// triggers at 6, a write with five sorted runs goes on. The next flush makes
// six sorted runs, the sorted run number rule merges the four newest runs, and
// a write then goes on.
TEST_F(OutputPlacementByUserKeyTest, WriteStopLimitWithMinMergeWidth) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  Options options = PlacementOptions(&filter);
  options.level0_file_num_compaction_trigger = 3;
  options.level0_slowdown_writes_trigger = 5;
  options.level0_stop_writes_trigger = 5;
  options.compaction_options_universal.min_merge_width = 4;
  options.periodic_compaction_seconds = 0;
  options.ttl = 0;
  // Keeps each flush and each compaction output in one file.
  options.write_buffer_size = 64 << 20;
  options.target_file_size_base = 64 << 20;
  DestroyAndReopen(options);
  // Stop background compactions before `filter` goes out of scope.
  Defer close_db([&] { Close(); });

  Random rnd(301);
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Put("cold" + std::to_string(i), rnd.RandomString(1)));
  }
  ASSERT_OK(Flush());
  CompactAll();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("hot" + std::to_string(i), rnd.RandomString(1000)));
  }
  ASSERT_OK(Flush());
  CompactAll();
  ASSERT_EQ("0,0,0,0,0,1,1", FilesPerLevel());
  for (int i = 0; i < 3; ++i) {
    for (int j = 0; j < 10; ++j) {
      ASSERT_OK(Put("hot_new" + std::to_string(i * 10 + j), "v"));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_EQ("3,0,0,0,0,1,1", FilesPerLevel());

  std::atomic<int> compactions{0};
  std::atomic<int> sorted_run_num_picks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Run():End", [&](void*) { compactions.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "UniversalCompactionBuilder::PickCompaction:Return", [&](void* arg) {
        const Compaction* compaction = static_cast<Compaction*>(arg);
        if (compaction != nullptr &&
            compaction->compaction_reason() ==
                CompactionReason::kUniversalSortedRunNum) {
          sorted_run_num_picks.fetch_add(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(50);
  WriteOptions no_slowdown;
  no_slowdown.no_slowdown = true;
  // Both write triggers at 5: no compaction is picked and writes stop.
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_EQ(0, compactions.load());
  ASSERT_EQ("3,0,0,0,0,1,1", FilesPerLevel());
  Status s = db_->Put(no_slowdown, "hot_after", "v");
  ASSERT_TRUE(s.IsIncomplete()) << s.ToString();

  // Both write triggers at 6: a write goes on with the same five sorted runs.
  ASSERT_OK(db_->SetOptions({{"level0_slowdown_writes_trigger", "6"},
                             {"level0_stop_writes_trigger", "6"}}));
  ASSERT_OK(db_->Put(no_slowdown, "hot_after", "v"));
  // The flush makes the sixth sorted run, which causes a write stall. With the
  // default FlushOptions::allow_write_stall = false, Flush() waits until a
  // flush would not cause a stall, and no compaction can lower the five runs,
  // so Flush() would never return.
  FlushOptions flush_options;
  flush_options.allow_write_stall = true;
  ASSERT_OK(db_->Flush(flush_options));
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_EQ(1, compactions.load());
  ASSERT_EQ(1, sorted_run_num_picks.load());
  ASSERT_EQ("0,0,0,0,1,1,1", FilesPerLevel());
  ASSERT_OK(db_->Put(no_slowdown, "hot_last", "v"));
  ASSERT_EQ("v", Get("hot_after"));
  ASSERT_EQ("v", Get("hot_new0"));
  ASSERT_EQ(1000, Get("hot0").size());
}

// RocksDB checks ShouldFilterTableFileCreation() of a factory in this mode at
// DB open and column family creation only. SetOptions() and SetDBOptions()
// hold the DB mutex and do not call it.
TEST_F(OutputPlacementByUserKeyTest, SetOptionsDoesNotAskFactory) {
  auto factory = std::make_shared<HotKeyPlacementFilterFactory>(
      OutputPlacementMode::kByUserKey, OutputPlacementMode::kByUserKey,
      HotPrefix());
  Options options = PlacementOptions(nullptr);
  options.compaction_filter_factory = factory;
  DestroyAndReopen(options);
  const int calls_after_open = factory->should_filter_calls();
  ASSERT_GT(calls_after_open, 0);

  ASSERT_OK(db_->SetOptions({{"level0_slowdown_writes_trigger", "30"}}));
  // Same value again, so SetOptions() finds nothing to change.
  ASSERT_OK(db_->SetOptions({{"level0_slowdown_writes_trigger", "30"}}));
  ASSERT_OK(db_->SetDBOptions({{"max_background_jobs", "4"}}));
  ASSERT_EQ(calls_after_open, factory->should_filter_calls());
}

// Combinations that this mode does not support are rejected at DB open,
// column family creation and SetOptions().
TEST_F(OutputPlacementByUserKeyTest, RejectsUnsupportedOptions) {
  HotKeyPlacementFilter filter(OutputPlacementMode::kByUserKey, HotPrefix());
  HotKeyPlacementFilter default_filter(OutputPlacementMode::kDefault,
                                       HotPrefix());
  struct TestCase {
    std::string name;
    std::function<void(Options*)> change;
    bool not_supported;
    // A part of the error message that states why the options are rejected.
    std::string reason;
  };
  const std::vector<TestCase> test_cases = {
      {"preclude", [](Options* o) { o->preclude_last_level_data_seconds = 60; },
       true, "combined rule"},
      {"leveled",
       [](Options* o) { o->compaction_style = kCompactionStyleLevel; }, true,
       "designed and tested"},
      {"fifo",
       [](Options* o) {
         o->compaction_style = kCompactionStyleFIFO;
         o->num_levels = 1;
         o->max_open_files = -1;
       },
       true, "designed and tested"},
      {"num_levels", [](Options* o) { o->num_levels = 2; }, true,
       "would not exist"},
      {"incremental",
       [](Options* o) { o->compaction_options_universal.incremental = true; },
       true, "again and again"},
      {"allow_ingest_behind", [](Options* o) { o->allow_ingest_behind = true; },
       true, "reserved for ingested files"},
      {"cf_allow_ingest_behind",
       [](Options* o) { o->cf_allow_ingest_behind = true; }, true,
       "reserved for ingested files"},
      {"blob_files", [](Options* o) { o->enable_blob_files = true; }, true,
       "counts blob garbage"},
      {"timestamps",
       [](Options* o) {
         o->comparator = test::BytewiseComparatorWithU64TsWrapper();
       },
       true, "separate decisions"},
      {"mode_mismatch",
       [](Options* o) {
         o->compaction_filter_factory =
             std::make_shared<HotKeyPlacementFilterFactory>(
                 OutputPlacementMode::kDefault, OutputPlacementMode::kDefault,
                 HotPrefix());
       },
       false, "same mode"},
      {"mode_mismatch_default_filter",
       [&](Options* o) {
         o->compaction_filter = &default_filter;
         o->compaction_filter_factory =
             std::make_shared<HotKeyPlacementFilterFactory>(
                 OutputPlacementMode::kByUserKey,
                 OutputPlacementMode::kByUserKey, HotPrefix());
       },
       false, "same mode"},
      {"factory_skips_compaction",
       [](Options* o) {
         auto factory = std::make_shared<HotKeyPlacementFilterFactory>(
             OutputPlacementMode::kByUserKey, OutputPlacementMode::kByUserKey,
             HotPrefix());
         factory->SetFilterCompaction(false);
         o->compaction_filter = nullptr;
         o->compaction_filter_factory = factory;
       },
       false, "could ever be placed"},
  };
  for (const TestCase& test_case : test_cases) {
    SCOPED_TRACE(test_case.name);
    Options options = PlacementOptions(&filter);
    test_case.change(&options);
    Destroy(options);
    Status s = TryReopen(options);
    ASSERT_EQ(test_case.not_supported, s.IsNotSupported()) << s.ToString();
    ASSERT_EQ(!test_case.not_supported, s.IsInvalidArgument()) << s.ToString();
    ASSERT_NE(std::string::npos, s.ToString().find(test_case.reason))
        << s.ToString();

    // The same options are rejected for a new column family. FIFO needs
    // max_open_files = -1 in the DB options, or its own check fails first.
    Options db_options = PlacementOptions(nullptr);
    db_options.max_open_files = -1;
    DestroyAndReopen(db_options);
    ColumnFamilyHandle* handle = nullptr;
    s = db_->CreateColumnFamily(options, "placement_cf", &handle);
    if (test_case.name == "allow_ingest_behind") {
      // A DB option, checked with the options of the open DB.
      ASSERT_OK(s);
      ASSERT_OK(db_->DropColumnFamily(handle));
      ASSERT_OK(db_->DestroyColumnFamilyHandle(handle));
    } else {
      ASSERT_EQ(nullptr, handle);
      ASSERT_EQ(test_case.not_supported, s.IsNotSupported()) << s.ToString();
      ASSERT_EQ(!test_case.not_supported, s.IsInvalidArgument())
          << s.ToString();
      ASSERT_NE(std::string::npos, s.ToString().find(test_case.reason))
          << s.ToString();
    }
  }

  // SetOptions() cannot turn on an unsupported option.
  Options options = PlacementOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_EQ(
      Status::Code::kNotSupported,
      db_->SetOptions({{"preclude_last_level_data_seconds", "60"}}).code());
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->SetOptions({{"enable_blob_files", "true"}}).code());
  ASSERT_EQ(
      Status::Code::kNotSupported,
      db_->SetOptions({{"compaction_options_universal", "{incremental=true;}"}})
          .code());
  ASSERT_EQ(0, db_->GetOptions().preclude_last_level_data_seconds);
  ASSERT_FALSE(db_->GetOptions().enable_blob_files);
  ASSERT_FALSE(db_->GetOptions().compaction_options_universal.incremental);
  ASSERT_OK(db_->SetOptions({{"preserve_internal_time_seconds", "60"}}));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
