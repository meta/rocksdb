//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "env/mock_env.h"
#include "options/options_helper.h"
#include "port/stack_trace.h"
#include "rocksdb/cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/stats_history.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/options_type.h"
#include "rocksdb/utilities/options_util.h"
#include "test_util/mock_time_env.h"
#include "test_util/sync_point.h"
#include "test_util/testutil.h"
#include "util/cast_util.h"
#include "util/defer.h"
#include "util/random.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {

class SlowRecordCallbackLogger : public Logger {
 public:
  using Logger::Logv;
  void Logv(const char* format, va_list /*ap*/) override {
    if (std::strstr(format, "SLOW_GLOBAL_MUTEX") != nullptr &&
        !seen.exchange(true)) {
      on_slow_record();
    }
  }
  std::atomic<bool> seen{false};
  std::function<void()> on_slow_record;
};

class DBOptionsTest : public DBTestBase {
 public:
  DBOptionsTest() : DBTestBase("db_options_test", /*env_do_fsync=*/true) {}

  std::unordered_map<std::string, std::string> GetMutableDBOptionsMap(
      const DBOptions& options) {
    std::string options_str;
    std::unordered_map<std::string, std::string> mutable_map;
    ConfigOptions config_options(options);
    config_options.delimiter = "; ";

    EXPECT_OK(GetStringFromMutableDBOptions(
        config_options, MutableDBOptions(options), &options_str));
    EXPECT_OK(StringToMap(options_str, &mutable_map));

    return mutable_map;
  }

  std::unordered_map<std::string, std::string> GetMutableCFOptionsMap(
      const ColumnFamilyOptions& options) {
    std::string options_str;
    ConfigOptions config_options;
    config_options.delimiter = "; ";

    std::unordered_map<std::string, std::string> mutable_map;
    EXPECT_OK(GetStringFromMutableCFOptions(
        config_options, MutableCFOptions(options), &options_str));
    EXPECT_OK(StringToMap(options_str, &mutable_map));
    for (auto& opt : TEST_GetImmutableInMutableCFOptions()) {
      // Not yet mutable but migrated to MutableCFOptions in preparation for
      // being mutable
      mutable_map.erase(opt);
    }
    return mutable_map;
  }

  std::unordered_map<std::string, std::string> GetRandomizedMutableCFOptionsMap(
      Random* rnd) {
    Options options = CurrentOptions();
    options.env = env_;
    ImmutableDBOptions db_options(options);
    test::RandomInitCFOptions(&options, options, rnd);
    auto sanitized_options =
        SanitizeCfOptions(db_options, /*read_only*/ false, options);
    auto opt_map = GetMutableCFOptionsMap(sanitized_options);
    delete options.compaction_filter;
    return opt_map;
  }

  std::unordered_map<std::string, std::string> GetRandomizedMutableDBOptionsMap(
      Random* rnd) {
    DBOptions db_options;
    test::RandomInitDBOptions(&db_options, rnd);
    auto sanitized_options = SanitizeOptions(dbname_, db_options);
    return GetMutableDBOptionsMap(sanitized_options);
  }

  std::string LatestOptionsFileName() {
    std::string file_name;
    EXPECT_OK(GetLatestOptionsFileName(dbname_, env_, &file_name));
    return file_name;
  }

  // Returns the options of column family cf_name in the latest OPTIONS file.
  ColumnFamilyOptions PersistedCFOptions(const std::string& cf_name) {
    DBOptions db_options;
    std::vector<ColumnFamilyDescriptor> cf_descs;
    ConfigOptions config_options;
    config_options.env = env_;
    EXPECT_OK(
        LoadLatestOptions(config_options, dbname_, &db_options, &cf_descs));
    for (const auto& cf_desc : cf_descs) {
      if (cf_desc.name == cf_name) {
        return cf_desc.options;
      }
    }
    ADD_FAILURE() << "Column family " << cf_name
                  << " is not in the OPTIONS file";
    return ColumnFamilyOptions();
  }

  // Returns the text of the latest OPTIONS file.
  std::string LatestOptionsFileText() {
    std::string name;
    EXPECT_OK(GetLatestOptionsFileName(dbname_, env_, &name));
    std::string text;
    EXPECT_OK(ReadFileToString(env_, dbname_ + "/" + name, &text));
    return text;
  }

  // Returns the sorted column family names in the latest OPTIONS file. Unlike
  // LoadLatestOptions(), this keeps the names that MANIFEST does not list.
  std::vector<std::string> PersistedCFNames() {
    DBOptions db_options;
    std::vector<ColumnFamilyDescriptor> cf_descs;
    ConfigOptions config_options;
    config_options.env = env_;
    EXPECT_OK(LoadOptionsFromFile(config_options,
                                  dbname_ + "/" + LatestOptionsFileName(),
                                  &db_options, &cf_descs));
    std::vector<std::string> names;
    names.reserve(cf_descs.size());
    for (const auto& cf_desc : cf_descs) {
      names.push_back(cf_desc.name);
    }
    std::sort(names.begin(), names.end());
    return names;
  }

  // Returns true if fn() succeeds and writes a new OPTIONS file.
  bool WritesOptionsFile(const std::function<Status()>& fn) {
    const std::string file_before = LatestOptionsFileName();
    const Status s = fn();
    EXPECT_OK(s);
    return s.ok() && LatestOptionsFileName() != file_before;
  }

  // SetOptions() writes a new OPTIONS file exactly when it applies the request
  // instead of skipping it.
  bool SetOptionsWritesOptionsFile(
      ColumnFamilyHandle* cfh,
      const std::unordered_map<std::string, std::string>& opts) {
    return WritesOptionsFile([&]() { return db_->SetOptions(cfh, opts); });
  }

  // Runs the rounds of the SetOptionsFailureAfter*MarksOptionsFileStale tests.
  // These tests check one rule: when a failed SetOptions() call changed a
  // Customizable option in place before it failed, the next SetOptions() call
  // must write the OPTIONS file, even if it changes no option.
  //
  // There is one round for each column family. In round `invalid`,
  // handles_[invalid] gets the invalid map {"not_an_option", "1"} and every
  // other column family gets valid_map(invalid), so the call fails with
  // InvalidArgument. The call parses the maps in the map iteration order, so
  // only a round where a valid map comes before the invalid one can change the
  // live value. Then:
  // 1. changed(invalid) reports whether the live object holds the value of
  //    round `invalid`.
  // 2. If `persisted` is set, persisted(invalid) reports whether the latest
  //    OPTIONS file holds that value. It must not hold it yet.
  // 3. A SetOptions() call that changes no option must write the OPTIONS file
  //    exactly when the round changed the live value. After that call, the
  //    OPTIONS file must hold the value exactly when the round changed it.
  // 4. A second such call must not write the OPTIONS file.
  // Adds the number of rounds that changed the live value to
  // `*changed_rounds`.
  void RunFailedSetOptionsRounds(
      const std::function<std::unordered_map<std::string, std::string>(size_t)>&
          valid_map,
      const std::function<bool(size_t)>& changed,
      const std::function<bool(size_t)>& persisted, int* changed_rounds) {
    const std::unordered_map<std::string, std::string> no_op_options = {
        {"write_buffer_size",
         std::to_string(dbfull()->GetOptions(handles_[0]).write_buffer_size)}};
    for (size_t invalid = 0; invalid < handles_.size(); ++invalid) {
      SCOPED_TRACE("invalid column family " + std::to_string(invalid));
      std::unordered_map<ColumnFamilyHandle*,
                         std::unordered_map<std::string, std::string>>
          options_map;
      for (size_t i = 0; i < handles_.size(); ++i) {
        options_map[handles_[i]] =
            i == invalid
                ? std::unordered_map<std::string, std::string>{{"not_an_option",
                                                                "1"}}
                : valid_map(invalid);
      }
      ASSERT_EQ(dbfull()->SetOptions(options_map).code(),
                Status::Code::kInvalidArgument);
      const bool round_changed = changed(invalid);
      if (round_changed) {
        ++*changed_rounds;
      }
      if (persisted) {
        ASSERT_FALSE(persisted(invalid));
      }
      ASSERT_EQ(SetOptionsWritesOptionsFile(handles_[0], no_op_options),
                round_changed);
      if (persisted) {
        ASSERT_EQ(persisted(invalid), round_changed);
      }
      ASSERT_FALSE(SetOptionsWritesOptionsFile(handles_[0], no_op_options));
    }
  }

  // Runs fn() while OPTIONS file writes on fs fail, and returns its status.
  static Status FailOptionsFileWrites(FaultInjectionTestFS* fs,
                                      const std::function<Status()>& fn) {
    SyncPoint::GetInstance()->SetCallBack(
        "PersistRocksDBOptions:create",
        [fs](void* /*arg*/) { fs->SetFilesystemActive(false); });
    SyncPoint::GetInstance()->SetCallBack(
        "PersistRocksDBOptions:written",
        [fs](void* /*arg*/) { fs->SetFilesystemActive(true); });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status s = fn();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    return s;
  }

  // Runs fn() while the second and later MANIFEST writes on this thread fail,
  // and returns its status.
  static Status FailSecondManifestWrite(FaultInjectionTestFS* fs,
                                        const std::function<Status()>& fn) {
    std::atomic<int> manifest_writes{0};
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WriteManifest", [&](void* /*arg*/) {
          if (manifest_writes.fetch_add(1, std::memory_order_relaxed) == 1) {
            fs->SetThreadLocalErrorContext(
                FaultInjectionIOType::kWrite, /*seed=*/0, /*one_in=*/1,
                /*retryable=*/false, /*has_data_loss=*/false);
            fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status s = fn();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
    return s;
  }
};

TEST_F(DBOptionsTest, MutableMutexHoldLogThreshold) {
  Options options = CurrentOptions();
  ASSERT_EQ(options.mutex_hold_log_threshold_us, 0);
  options.mutex_hold_log_threshold_us = 25000;
  Reopen(options);
  ASSERT_EQ(dbfull()->GetDBOptions().mutex_hold_log_threshold_us, 25000);
  ASSERT_EQ(dbfull()->GetMutexHoldLogThreshold()->load(), 25000);
  for (uint64_t threshold : {uint64_t{500000}, uint64_t{0}, uint64_t{100000}}) {
    ASSERT_OK(dbfull()->SetDBOptions(
        {{"mutex_hold_log_threshold_us", std::to_string(threshold)}}));
    ASSERT_EQ(dbfull()->GetDBOptions().mutex_hold_log_threshold_us, threshold);
    ASSERT_EQ(dbfull()->GetMutexHoldLogThreshold()->load(), threshold);
  }
  ASSERT_FALSE(
      dbfull()
          ->SetDBOptions({{"mutex_hold_log_threshold_us", "not-an-integer"}})
          .ok());
  ASSERT_EQ(dbfull()->GetMutexHoldLogThreshold()->load(), 100000);
  DBOptions parsed;
  ASSERT_OK(GetDBOptionsFromString(ConfigOptions(), DBOptions(),
                                   "mutex_hold_log_threshold_us=50000",
                                   &parsed));
  ASSERT_EQ(parsed.mutex_hold_log_threshold_us, 50000);
}

TEST_F(DBOptionsTest, SlowSetOptionsRecordCanReenterDBOptions) {
  Options options = CurrentOptions();
  options.mutex_hold_log_threshold_us = 100000;
  options.statistics = CreateDBStatistics();
  options.statistics->set_stats_level(StatsLevel::kExceptTimeForMutex);
  std::shared_ptr<SlowRecordCallbackLogger> logger =
      std::make_shared<SlowRecordCallbackLogger>();
  options.info_log = logger;
  Reopen(options);
  env_->SetMockSleep(true);
  options.statistics->set_stats_level(StatsLevel::kAll);
  std::shared_ptr<Status> nested_status = std::make_shared<Status>();
  logger->on_slow_record = [&, nested_status] {
    *nested_status =
        db_->SetDBOptions({{"mutex_hold_log_threshold_us", "500000"}});
  };
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SetOptions:dummy_edit",
      [&](void*) { env_->MockSleepForMicroseconds(200000); });
  SyncPoint::GetInstance()->EnableProcessing();
  Status status = db_->SetOptions({{"write_buffer_size", "1048576"}});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_TRUE(logger->seen.load());
  ASSERT_OK(*nested_status);
  ASSERT_EQ(db_->GetDBOptions().mutex_hold_log_threshold_us, 500000);
  options.statistics->set_stats_level(StatsLevel::kExceptTimeForMutex);
  logger->on_slow_record = [] {};
}

TEST_F(DBOptionsTest, CloseDropsDeferredOwnedLoggerRecord) {
  Options options = CurrentOptions();
  options.mutex_hold_log_threshold_us = 100000;
  options.info_log.reset();
  options.statistics = CreateDBStatistics();
  options.statistics->set_stats_level(StatsLevel::kExceptTimeForMutex);
  Reopen(options);
  env_->SetMockSleep(true);
  options.statistics->set_stats_level(StatsLevel::kAll);
  std::shared_ptr<SlowMutexLoggingContext> context =
      dbfull()->GetSlowMutexLogging();
  ASSERT_NE(context, nullptr);
  {
    SlowMutexLogScope defer_logs(true);
    dbfull()->mutex()->Lock();
    env_->MockSleepForMicroseconds(200000);
    dbfull()->mutex()->Unlock();
    ASSERT_OK(db_->Close());
    ASSERT_TRUE(context->stopped.load());
  }
  ASSERT_EQ(options.statistics->get_stats_level(), StatsLevel::kAll);
  ASSERT_EQ(context->threshold_us->load(), 100000);
}

TEST_F(DBOptionsTest, ImmutableTrackAndVerifyWalsInManifest) {
  Options options;
  options.env = env_;
  options.track_and_verify_wals_in_manifest = true;

  ImmutableDBOptions db_options(options);
  ASSERT_TRUE(db_options.track_and_verify_wals_in_manifest);

  Reopen(options);
  ASSERT_TRUE(dbfull()->GetDBOptions().track_and_verify_wals_in_manifest);

  Status s =
      dbfull()->SetDBOptions({{"track_and_verify_wals_in_manifest", "false"}});
  ASSERT_FALSE(s.ok());
}

TEST_F(DBOptionsTest, ImmutableAsyncWalPrecreate) {
  Options options;
  options.env = env_;
  options.async_wal_precreate = true;

  ImmutableDBOptions db_options(options);
  ASSERT_TRUE(db_options.async_wal_precreate);

  Reopen(options);
  ASSERT_TRUE(dbfull()->GetDBOptions().async_wal_precreate);

  Status s = dbfull()->SetDBOptions({{"async_wal_precreate", "false"}});
  ASSERT_FALSE(s.ok());
}

TEST_F(DBOptionsTest, SanitizeAsyncWalPrecreateWithWalRecycle) {
  // This checks the option-level contract for the incompatible WAL paths:
  // SanitizeOptions() preserves WAL recycling and disables only the
  // opportunistic async precreation path, so the immutable options reflect
  // effective behavior.
  Options options;
  options.env = env_;
  options.async_wal_precreate = true;
  options.recycle_log_file_num = 1;

  Options sanitized_options = SanitizeOptions(dbname_, options);
  ASSERT_FALSE(sanitized_options.async_wal_precreate);
  ASSERT_EQ(1U, sanitized_options.recycle_log_file_num);

  options.recycle_log_file_num = 0;
  sanitized_options = SanitizeOptions(dbname_, options);
  ASSERT_TRUE(sanitized_options.async_wal_precreate);
}

TEST_F(DBOptionsTest, PipelinedWriteIncompatibleOptions) {
  // Each option opens on its own but is rejected at open together with
  // enable_pipelined_write, rather than failing every write after open.
  const std::vector<std::pair<std::string, std::function<void(Options*)>>>
      cases = {
          {"unordered_write", [](Options* o) { o->unordered_write = true; }},
          {"atomic_flush", [](Options* o) { o->atomic_flush = true; }},
          {"two_write_queues", [](Options* o) { o->two_write_queues = true; }},
      };
  for (const auto& [name, set_option] : cases) {
    SCOPED_TRACE(name);
    Options options;
    options.env = env_;
    set_option(&options);
    Reopen(options);
    ASSERT_OK(Put("key", "value"));

    options.enable_pipelined_write = true;
    ASSERT_EQ(TryReopen(options).code(), Status::Code::kInvalidArgument);
  }
}

TEST_F(DBOptionsTest, ImmutableVerifySstUniqueIdInManifest) {
  Options options;
  options.env = env_;
  options.verify_sst_unique_id_in_manifest = true;

  ImmutableDBOptions db_options(options);
  ASSERT_TRUE(db_options.verify_sst_unique_id_in_manifest);

  Reopen(options);
  ASSERT_TRUE(dbfull()->GetDBOptions().verify_sst_unique_id_in_manifest);

  Status s =
      dbfull()->SetDBOptions({{"verify_sst_unique_id_in_manifest", "false"}});
  ASSERT_FALSE(s.ok());
}

// RocksDB lite don't support dynamic options.

TEST_F(DBOptionsTest, AvoidUpdatingOptions) {
  Options options;
  options.env = env_;
  options.max_background_jobs = 4;
  options.delayed_write_rate = 1024;

  Reopen(options);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  bool is_changed_stats = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteOptionsFile:PersistOptions", [&](void* /*arg*/) {
        ASSERT_FALSE(is_changed_stats);  // should only save options file once
        is_changed_stats = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // helper function to check the status and reset after each check
  auto is_changed = [&] {
    bool ret = is_changed_stats;
    is_changed_stats = false;
    return ret;
  };

  // without changing the value, but it's sanitized to a different value
  ASSERT_OK(dbfull()->SetDBOptions({{"bytes_per_sync", "0"}}));
  ASSERT_TRUE(is_changed());

  // without changing the value
  ASSERT_OK(dbfull()->SetDBOptions({{"max_background_jobs", "4"}}));
  ASSERT_FALSE(is_changed());

  // changing the value
  ASSERT_OK(dbfull()->SetDBOptions({{"bytes_per_sync", "123"}}));
  ASSERT_TRUE(is_changed());

  // update again
  ASSERT_OK(dbfull()->SetDBOptions({{"bytes_per_sync", "123"}}));
  ASSERT_FALSE(is_changed());

  // without changing a default value
  ASSERT_OK(dbfull()->SetDBOptions({{"strict_bytes_per_sync", "false"}}));
  ASSERT_FALSE(is_changed());

  // now change
  ASSERT_OK(dbfull()->SetDBOptions({{"strict_bytes_per_sync", "true"}}));
  ASSERT_TRUE(is_changed());

  // multiple values without change
  ASSERT_OK(dbfull()->SetDBOptions(
      {{"max_total_wal_size", "0"}, {"stats_dump_period_sec", "600"}}));
  ASSERT_FALSE(is_changed());

  // multiple values with change
  ASSERT_OK(dbfull()->SetDBOptions(
      {{"max_open_files", "100"}, {"stats_dump_period_sec", "600"}}));
  ASSERT_TRUE(is_changed());
}

TEST_F(DBOptionsTest, GetLatestDBOptions) {
  // GetOptions should be able to get latest option changed by SetOptions.
  Options options;
  options.create_if_missing = true;
  options.env = env_;
  Random rnd(228);
  Reopen(options);
  auto new_options = GetRandomizedMutableDBOptionsMap(&rnd);
  ASSERT_OK(dbfull()->SetDBOptions(new_options));
  ASSERT_EQ(new_options, GetMutableDBOptionsMap(dbfull()->GetDBOptions()));
}

TEST_F(DBOptionsTest, GetLatestCFOptions) {
  // GetOptions should be able to get latest option changed by SetOptions.
  Options options;
  options.create_if_missing = true;
  options.env = env_;
  Random rnd(228);
  Reopen(options);
  CreateColumnFamilies({"foo"}, options);
  ReopenWithColumnFamilies({"default", "foo"}, options);
  auto options_default = GetRandomizedMutableCFOptionsMap(&rnd);
  auto options_foo = GetRandomizedMutableCFOptionsMap(&rnd);
  ASSERT_OK(dbfull()->SetOptions(handles_[0], options_default));
  ASSERT_OK(dbfull()->SetOptions(handles_[1], options_foo));
  ASSERT_EQ(options_default,
            GetMutableCFOptionsMap(dbfull()->GetOptions(handles_[0])));
  ASSERT_EQ(options_foo,
            GetMutableCFOptionsMap(dbfull()->GetOptions(handles_[1])));
}

TEST_F(DBOptionsTest, SetMutableTableOptions) {
  Options options;
  options.create_if_missing = true;
  options.env = env_;
  options.blob_file_size = 16384;
  BlockBasedTableOptions bbto;
  bbto.no_block_cache = true;
  bbto.block_size = 8192;
  bbto.block_restart_interval = 7;

  options.table_factory.reset(NewBlockBasedTableFactory(bbto));
  Reopen(options);

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  Options c_opts = dbfull()->GetOptions(cfh);

  const auto* c_bbto =
      c_opts.table_factory->GetOptions<BlockBasedTableOptions>();
  ASSERT_NE(c_bbto, nullptr);
  ASSERT_EQ(c_opts.blob_file_size, 16384);
  ASSERT_EQ(c_bbto->no_block_cache, true);
  ASSERT_EQ(c_bbto->block_size, 8192);
  ASSERT_EQ(c_bbto->block_restart_interval, 7);
  ASSERT_OK(dbfull()->SetOptions(
      cfh, {{"table_factory.block_size", "16384"},
            {"table_factory.block_restart_interval", "11"}}));
  // Old c_bbto
  ASSERT_EQ(c_bbto->block_size, 8192);
  ASSERT_EQ(c_bbto->block_restart_interval, 7);
  // New c_bbto
  c_opts = dbfull()->GetOptions(cfh);
  c_bbto = c_opts.table_factory->GetOptions<BlockBasedTableOptions>();
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 11);

  // Now set an option that is not mutable - options should not change
  // FIXME: find a way to make this fail again
  // ASSERT_NOK(
  //    dbfull()->SetOptions(cfh, {{"table_factory.no_block_cache", "false"}}));
  c_opts = dbfull()->GetOptions(cfh);
  ASSERT_EQ(c_bbto, c_opts.table_factory->GetOptions<BlockBasedTableOptions>());
  ASSERT_EQ(c_bbto->no_block_cache, true);
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 11);

  // Set some that are mutable and some that are not - options should not change
  // FIXME: find a way to make this fail again
  // ASSERT_NOK(dbfull()->SetOptions(
  //     cfh, {{"table_factory.no_block_cache", "false"},
  //           {"table_factory.block_size", "8192"},
  //           {"table_factory.block_restart_interval", "7"}}));
  c_opts = dbfull()->GetOptions(cfh);
  ASSERT_EQ(c_bbto, c_opts.table_factory->GetOptions<BlockBasedTableOptions>());
  ASSERT_EQ(c_bbto->no_block_cache, true);
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 11);

  // Set some that are mutable and some that do not exist - options should not
  // change
  ASSERT_NOK(dbfull()->SetOptions(
      cfh, {{"table_factory.block_size", "8192"},
            {"table_factory.does_not_exist", "true"},
            {"table_factory.block_restart_interval", "7"}}));
  c_opts = dbfull()->GetOptions(cfh);
  ASSERT_EQ(c_bbto, c_opts.table_factory->GetOptions<BlockBasedTableOptions>());
  ASSERT_EQ(c_bbto->no_block_cache, true);
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 11);

  // Trying to change the table factory fails while ttl or periodic compaction
  // is on
  ASSERT_NOK(dbfull()->SetOptions(
      cfh, {{"table_factory", TableFactory::kPlainTableName()}}));
  ASSERT_OK(dbfull()->SetOptions(
      cfh, {{"ttl", "0"}, {"periodic_compaction_seconds", "172800"}}));
  ASSERT_TRUE(dbfull()
                  ->SetOptions(
                      cfh, {{"table_factory", TableFactory::kPlainTableName()}})
                  .IsNotSupported());

  // Set some on the table and some on the Column Family
  ASSERT_OK(dbfull()->SetOptions(
      cfh, {{"table_factory.block_size", "16384"},
            {"blob_file_size", "32768"},
            {"table_factory.block_restart_interval", "13"}}));
  c_opts = dbfull()->GetOptions(cfh);
  ASSERT_EQ(c_opts.blob_file_size, 32768);
  c_bbto = c_opts.table_factory->GetOptions<BlockBasedTableOptions>();
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 13);
  // Set some on the table and a bad one on the ColumnFamily - options should
  // not change
  ASSERT_NOK(dbfull()->SetOptions(
      cfh, {{"table_factory.block_size", "1024"},
            {"no_such_option", "32768"},
            {"table_factory.block_restart_interval", "7"}}));
  ASSERT_EQ(c_bbto, c_opts.table_factory->GetOptions<BlockBasedTableOptions>());
  ASSERT_EQ(c_bbto->block_size, 16384);
  ASSERT_EQ(c_bbto->block_restart_interval, 13);
}

TEST_F(DBOptionsTest, SetWithCustomMemTableFactory) {
  class DummySkipListFactory : public SkipListFactory {
   public:
    static const char* kClassName() { return "DummySkipListFactory"; }
    const char* Name() const override { return kClassName(); }
    explicit DummySkipListFactory() : SkipListFactory(2) {}
  };
  {
    // Verify the DummySkipList cannot be created
    ConfigOptions config_options;
    config_options.ignore_unsupported_options = false;
    std::unique_ptr<MemTableRepFactory> factory;
    ASSERT_NOK(MemTableRepFactory::CreateFromString(
        config_options, DummySkipListFactory::kClassName(), &factory));
  }
  Options options;
  options.create_if_missing = true;
  options.env = env_;
  options.disable_auto_compactions = false;

  options.memtable_factory = std::make_shared<DummySkipListFactory>();
  Reopen(options);

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  ASSERT_OK(dbfull()->SetOptions(cfh, {{"disable_auto_compactions", "true"}}));
  ColumnFamilyDescriptor cfd;
  ASSERT_OK(cfh->GetDescriptor(&cfd));
  ASSERT_STREQ(cfd.options.memtable_factory->Name(),
               DummySkipListFactory::kClassName());
  ColumnFamilyHandle* test = nullptr;
  ASSERT_OK(dbfull()->CreateColumnFamily(options, "test", &test));
  ASSERT_OK(test->GetDescriptor(&cfd));
  ASSERT_STREQ(cfd.options.memtable_factory->Name(),
               DummySkipListFactory::kClassName());

  ASSERT_OK(dbfull()->DropColumnFamily(test));
  delete test;
}

TEST_F(DBOptionsTest, SetBytesPerSync) {
  const size_t kValueSize = 1024 * 1024;  // 1MB
  Options options;
  options.create_if_missing = true;
  options.bytes_per_sync = 1024 * 1024;
  options.use_direct_reads = false;
  options.write_buffer_size = 400 * kValueSize;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.env = env_;
  Reopen(options);
  int counter = 0;
  int low_bytes_per_sync = 0;
  int i = 0;
  const std::string kValue(kValueSize, 'v');
  ASSERT_EQ(options.bytes_per_sync, dbfull()->GetDBOptions().bytes_per_sync);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::RangeSync:0", [&](void* /*arg*/) { counter++; });

  WriteOptions write_opts;
  // should sync approximately 40MB/1MB ~= 40 times.
  for (i = 0; i < 40; i++) {
    ASSERT_OK(Put(Key(i), kValue, write_opts));
  }
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  low_bytes_per_sync = counter;
  ASSERT_GT(low_bytes_per_sync, 35);
  ASSERT_LT(low_bytes_per_sync, 45);

  counter = 0;
  // 8388608 = 8 * 1024 * 1024
  ASSERT_OK(dbfull()->SetDBOptions({{"bytes_per_sync", "8388608"}}));
  ASSERT_EQ(8388608, dbfull()->GetDBOptions().bytes_per_sync);
  // should sync approximately 40MB*2/8MB ~= 10 times.
  // data will be 40*2MB because of previous Puts too.
  for (i = 0; i < 40; i++) {
    ASSERT_OK(Put(Key(i), kValue, write_opts));
  }
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_GT(counter, 5);
  ASSERT_LT(counter, 15);

  // Redundant assert. But leaving it here just to get the point across that
  // low_bytes_per_sync > counter.
  ASSERT_GT(low_bytes_per_sync, counter);
}

TEST_F(DBOptionsTest, SetWalBytesPerSync) {
  const size_t kValueSize = 1024 * 1024 * 3;
  Options options;
  options.create_if_missing = true;
  options.wal_bytes_per_sync = 512;
  options.write_buffer_size = 100 * kValueSize;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(512, dbfull()->GetDBOptions().wal_bytes_per_sync);
  std::atomic_int counter{0};
  int low_bytes_per_sync = 0;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::RangeSync:0",
      [&](void* /*arg*/) { counter.fetch_add(1); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  const std::string kValue(kValueSize, 'v');
  int i = 0;
  for (; i < 10; i++) {
    ASSERT_OK(Put(Key(i), kValue));
  }
  // Do not flush. If we flush here, SwitchWAL will reuse old WAL file since its
  // empty and will not get the new wal_bytes_per_sync value.
  low_bytes_per_sync = counter;
  // 5242880 = 1024 * 1024 * 5
  ASSERT_OK(dbfull()->SetDBOptions({{"wal_bytes_per_sync", "5242880"}}));
  ASSERT_EQ(5242880, dbfull()->GetDBOptions().wal_bytes_per_sync);
  counter = 0;
  i = 0;
  for (; i < 10; i++) {
    ASSERT_OK(Put(Key(i), kValue));
  }
  ASSERT_GT(counter, 0);
  ASSERT_GT(low_bytes_per_sync, 0);
  ASSERT_GT(low_bytes_per_sync, counter);
}

TEST_F(DBOptionsTest, MutableManifestOptions) {
  // These aren't end-to-end tests, but sufficient to ensure the VersionSet
  // receives the updates with SetDBOptions
  for (int64_t i : {0, 1, 100, 100000, 10000000}) {
    ASSERT_OK(
        db_->SetDBOptions({{"max_manifest_file_size", std::to_string(i)}}));
    ASSERT_EQ(i,
              static_cast<int64_t>(db_->GetDBOptions().max_manifest_file_size));
    ASSERT_EQ(i,
              static_cast<int64_t>(
                  dbfull()->GetVersionSet()->TEST_GetMinMaxManifestFileSize()));
    if (i > 1) {
      ++i;
    }
    ASSERT_OK(
        db_->SetDBOptions({{"max_manifest_space_amp_pct", std::to_string(i)}}));
    ASSERT_EQ(i, static_cast<int64_t>(
                     db_->GetDBOptions().max_manifest_space_amp_pct));
    ASSERT_EQ(i,
              static_cast<int64_t>(
                  dbfull()->GetVersionSet()->TEST_GetMaxManifestSpaceAmpPct()));
    if (i > 1) {
      ++i;
    }
    ASSERT_OK(db_->SetDBOptions(
        {{"manifest_preallocation_size", std::to_string(i)}}));
    ASSERT_EQ(i, static_cast<int64_t>(
                     db_->GetDBOptions().manifest_preallocation_size));
    ASSERT_EQ(
        i, static_cast<int64_t>(
               dbfull()->GetVersionSet()->TEST_GetManifestPreallocationSize()));
  }
}

TEST_F(DBOptionsTest, WritableFileMaxBufferSize) {
  Options options;
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 1024 * 1024;
  options.level0_file_num_compaction_trigger = 3;
  options.max_manifest_file_size = 1;
  options.max_manifest_space_amp_pct = 0;
  options.env = env_;
  int buffer_size = 1024 * 1024;
  Reopen(options);
  ASSERT_EQ(buffer_size,
            dbfull()->GetDBOptions().writable_file_max_buffer_size);

  std::atomic<int> match_cnt(0);
  std::atomic<int> unmatch_cnt(0);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::WritableFileWriter:0", [&](void* arg) {
        int value = static_cast<int>(reinterpret_cast<uintptr_t>(arg));
        if (value == buffer_size) {
          match_cnt++;
        } else {
          unmatch_cnt++;
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  int i = 0;
  for (; i < 3; i++) {
    ASSERT_OK(Put("foo", std::to_string(i)));
    ASSERT_OK(Put("bar", std::to_string(i)));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(unmatch_cnt, 0);
  ASSERT_GE(match_cnt, 11);

  ASSERT_OK(
      dbfull()->SetDBOptions({{"writable_file_max_buffer_size", "524288"}}));
  buffer_size = 512 * 1024;
  match_cnt = 0;
  unmatch_cnt = 0;  // SetDBOptions() will create a WritableFileWriter

  ASSERT_EQ(buffer_size,
            dbfull()->GetDBOptions().writable_file_max_buffer_size);
  i = 0;
  for (; i < 3; i++) {
    ASSERT_OK(Put("foo", std::to_string(i)));
    ASSERT_OK(Put("bar", std::to_string(i)));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(unmatch_cnt, 0);
  ASSERT_GE(match_cnt, 11);
}

TEST_F(DBOptionsTest, SetOptionsAndReopen) {
  Random rnd(1044);
  auto rand_opts = GetRandomizedMutableCFOptionsMap(&rnd);
  ASSERT_OK(dbfull()->SetOptions(rand_opts));
  // Verify if DB can be reopen after setting options.
  Options options;
  options.env = env_;
  ASSERT_OK(TryReopen(options));
}

TEST_F(DBOptionsTest, SetBlobFileWritableFileMaxBufferSize) {
  constexpr uint64_t kBlobWriterBufferSize = 128 * 1024;

  Options options;
  options.env = env_;
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  Reopen(options);

  ASSERT_EQ(db_->GetOptions().blob_file_writable_file_max_buffer_size, 0U);

  ASSERT_OK(db_->SetOptions({{"blob_file_writable_file_max_buffer_size",
                              std::to_string(kBlobWriterBufferSize)}}));

  ASSERT_EQ(db_->GetOptions().blob_file_writable_file_max_buffer_size,
            kBlobWriterBufferSize);
}

TEST_F(DBOptionsTest, EnableAutoCompactionAndTriggerStall) {
  const std::string kValue(1024, 'v');
  for (int method_type = 0; method_type < 2; method_type++) {
    for (int option_type = 0; option_type < 4; option_type++) {
      Options options;
      options.create_if_missing = true;
      options.disable_auto_compactions = true;
      options.write_buffer_size = 1024 * 1024 * 10;
      options.compression = CompressionType::kNoCompression;
      options.level0_file_num_compaction_trigger = 1;
      options.level0_stop_writes_trigger = std::numeric_limits<int>::max();
      options.level0_slowdown_writes_trigger = std::numeric_limits<int>::max();
      options.hard_pending_compaction_bytes_limit =
          std::numeric_limits<uint64_t>::max();
      options.soft_pending_compaction_bytes_limit =
          std::numeric_limits<uint64_t>::max();
      options.env = env_;

      DestroyAndReopen(options);
      int i = 0;
      for (; i < 1024; i++) {
        ASSERT_OK(Put(Key(i), kValue));
      }
      ASSERT_OK(Flush());
      for (; i < 1024 * 2; i++) {
        ASSERT_OK(Put(Key(i), kValue));
      }
      ASSERT_OK(Flush());
      ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
      ASSERT_EQ(2, NumTableFilesAtLevel(0));
      uint64_t l0_size = SizeAtLevel(0);

      switch (option_type) {
        case 0:
          // test with level0_stop_writes_trigger
          options.level0_stop_writes_trigger = 2;
          options.level0_slowdown_writes_trigger = 2;
          break;
        case 1:
          options.level0_slowdown_writes_trigger = 2;
          break;
        case 2:
          options.hard_pending_compaction_bytes_limit = l0_size;
          options.soft_pending_compaction_bytes_limit = l0_size;
          break;
        case 3:
          options.soft_pending_compaction_bytes_limit = l0_size;
          break;
      }
      Reopen(options);
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
      ASSERT_FALSE(dbfull()->TEST_write_controler().IsStopped());
      ASSERT_FALSE(dbfull()->TEST_write_controler().NeedsDelay());

      SyncPoint::GetInstance()->LoadDependency(
          {{"DBOptionsTest::EnableAutoCompactionAndTriggerStall:1",
            "BackgroundCallCompaction:0"},
           {"DBImpl::BackgroundCompaction():BeforePickCompaction",
            "DBOptionsTest::EnableAutoCompactionAndTriggerStall:2"},
           {"DBOptionsTest::EnableAutoCompactionAndTriggerStall:3",
            "DBImpl::BackgroundCompaction():AfterPickCompaction"}});
      // Block background compaction.
      SyncPoint::GetInstance()->EnableProcessing();

      switch (method_type) {
        case 0:
          ASSERT_OK(
              dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));
          break;
        case 1:
          ASSERT_OK(dbfull()->EnableAutoCompaction(
              {dbfull()->DefaultColumnFamily()}));
          break;
      }
      TEST_SYNC_POINT("DBOptionsTest::EnableAutoCompactionAndTriggerStall:1");
      // Wait for stall condition recalculate.
      TEST_SYNC_POINT("DBOptionsTest::EnableAutoCompactionAndTriggerStall:2");

      switch (option_type) {
        case 0:
          ASSERT_TRUE(dbfull()->TEST_write_controler().IsStopped());
          break;
        case 1:
          ASSERT_FALSE(dbfull()->TEST_write_controler().IsStopped());
          ASSERT_TRUE(dbfull()->TEST_write_controler().NeedsDelay());
          break;
        case 2:
          ASSERT_TRUE(dbfull()->TEST_write_controler().IsStopped());
          break;
        case 3:
          ASSERT_FALSE(dbfull()->TEST_write_controler().IsStopped());
          ASSERT_TRUE(dbfull()->TEST_write_controler().NeedsDelay());
          break;
      }
      TEST_SYNC_POINT("DBOptionsTest::EnableAutoCompactionAndTriggerStall:3");

      // Background compaction executed.
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
      ASSERT_FALSE(dbfull()->TEST_write_controler().IsStopped());
      ASSERT_FALSE(dbfull()->TEST_write_controler().NeedsDelay());
    }
  }
}

TEST_F(DBOptionsTest, SetOptionsMayTriggerCompaction) {
  Options options;
  options.level_compaction_dynamic_level_bytes = false;
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 1000;
  options.env = env_;
  Reopen(options);
  for (int i = 0; i < 3; i++) {
    // Need to insert two keys to avoid trivial move.
    ASSERT_OK(Put("foo", std::to_string(i)));
    ASSERT_OK(Put("bar", std::to_string(i)));
    ASSERT_OK(Flush());
  }
  ASSERT_EQ("3", FilesPerLevel());
  ASSERT_OK(
      dbfull()->SetOptions({{"level0_file_num_compaction_trigger", "3"}}));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,1", FilesPerLevel());
}

TEST_F(DBOptionsTest, SetBackgroundCompactionThreads) {
  Options options;
  options.create_if_missing = true;
  options.max_background_compactions = 1;  // default value
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(1, dbfull()->TEST_BGCompactionsAllowed());
  ASSERT_OK(dbfull()->SetDBOptions({{"max_background_compactions", "3"}}));
  ASSERT_EQ(1, dbfull()->TEST_BGCompactionsAllowed());
  auto stop_token = dbfull()->TEST_write_controler().GetStopToken();
  ASSERT_EQ(3, dbfull()->TEST_BGCompactionsAllowed());
}

TEST_F(DBOptionsTest, SetBackgroundFlushThreads) {
  Options options;
  options.create_if_missing = true;
  options.max_background_flushes = 1;
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(1, dbfull()->TEST_BGFlushesAllowed());
  ASSERT_EQ(1, env_->GetBackgroundThreads(Env::Priority::HIGH));
  ASSERT_OK(dbfull()->SetDBOptions({{"max_background_flushes", "3"}}));
  ASSERT_EQ(3, env_->GetBackgroundThreads(Env::Priority::HIGH));
  ASSERT_EQ(3, dbfull()->TEST_BGFlushesAllowed());
}

TEST_F(DBOptionsTest, SetBackgroundJobs) {
  Options options;
  options.create_if_missing = true;
  options.max_background_jobs = 8;
  options.env = env_;
  Reopen(options);

  for (int i = 0; i < 2; ++i) {
    if (i > 0) {
      options.max_background_jobs = 12;
      ASSERT_OK(dbfull()->SetDBOptions(
          {{"max_background_jobs",
            std::to_string(options.max_background_jobs)}}));
    }

    const int expected_max_flushes = options.max_background_jobs / 4;

    ASSERT_EQ(expected_max_flushes, dbfull()->TEST_BGFlushesAllowed());
    ASSERT_EQ(1, dbfull()->TEST_BGCompactionsAllowed());

    auto stop_token = dbfull()->TEST_write_controler().GetStopToken();

    const int expected_max_compactions = 3 * expected_max_flushes;

    ASSERT_EQ(expected_max_flushes, dbfull()->TEST_BGFlushesAllowed());
    ASSERT_EQ(expected_max_compactions, dbfull()->TEST_BGCompactionsAllowed());

    ASSERT_EQ(expected_max_flushes,
              env_->GetBackgroundThreads(Env::Priority::HIGH));
    ASSERT_EQ(expected_max_compactions,
              env_->GetBackgroundThreads(Env::Priority::LOW));
  }
}

TEST_F(DBOptionsTest, AvoidFlushDuringShutdown) {
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.env = env_;
  WriteOptions write_without_wal;
  write_without_wal.disableWAL = true;

  ASSERT_FALSE(options.avoid_flush_during_shutdown);
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "v1", write_without_wal));
  Reopen(options);
  ASSERT_EQ("v1", Get("foo"));
  ASSERT_EQ("1", FilesPerLevel());

  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "v2", write_without_wal));
  ASSERT_OK(dbfull()->SetDBOptions({{"avoid_flush_during_shutdown", "true"}}));
  Reopen(options);
  ASSERT_EQ("NOT_FOUND", Get("foo"));
  ASSERT_EQ("", FilesPerLevel());
}

TEST_F(DBOptionsTest, SetDelayedWriteRateOption) {
  Options options;
  options.create_if_missing = true;
  options.delayed_write_rate = 2 * 1024U * 1024U;
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(2 * 1024U * 1024U,
            dbfull()->TEST_write_controler().max_delayed_write_rate());

  ASSERT_OK(dbfull()->SetDBOptions({{"delayed_write_rate", "20000"}}));
  ASSERT_EQ(20000, dbfull()->TEST_write_controler().max_delayed_write_rate());
}

TEST_F(DBOptionsTest, MaxTotalWalSizeChange) {
  Random rnd(1044);
  const auto value_size = size_t(1024);
  std::string value = rnd.RandomString(value_size);

  Options options;
  options.create_if_missing = true;
  options.env = env_;
  CreateColumnFamilies({"1", "2", "3"}, options);
  ReopenWithColumnFamilies({"default", "1", "2", "3"}, options);

  WriteOptions write_options;

  const int key_count = 100;
  for (int i = 0; i < key_count; ++i) {
    for (size_t cf = 0; cf < handles_.size(); ++cf) {
      ASSERT_OK(Put(static_cast<int>(cf), Key(i), value));
    }
  }
  ASSERT_OK(dbfull()->SetDBOptions({{"max_total_wal_size", "10"}}));

  for (size_t cf = 0; cf < handles_.size(); ++cf) {
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable(handles_[cf]));
    ASSERT_EQ("1", FilesPerLevel(static_cast<int>(cf)));
  }
}

TEST_F(DBOptionsTest, SetStatsDumpPeriodSec) {
  Options options;
  options.create_if_missing = true;
  options.stats_dump_period_sec = 5;
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(5u, dbfull()->GetDBOptions().stats_dump_period_sec);

  Random rnd(301);
  for (int i = 0; i < 20; i++) {
    unsigned int num = rnd.Uniform(5000) + 1;
    ASSERT_OK(dbfull()->SetDBOptions(
        {{"stats_dump_period_sec", std::to_string(num)}}));
    ASSERT_EQ(num, dbfull()->GetDBOptions().stats_dump_period_sec);
  }
  Close();
}

TEST_F(DBOptionsTest, SetStatsDumpPeriodSecRace) {
  // This is a mini-stress test looking for inconsistency between the reported
  // state of the option and the behavior in effect for the DB, after the last
  // modification to that option (indefinite inconsistency).
  std::vector<std::thread> threads;
  threads.reserve(12);
  for (int i = 0; i < 12; i++) {
    threads.emplace_back([this, i]() {
      ASSERT_OK(dbfull()->SetDBOptions(
          {{"stats_dump_period_sec", i % 2 ? "100" : "0"}}));
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  bool stats_dump_set = dbfull()->GetDBOptions().stats_dump_period_sec > 0;
  bool task_enabled = dbfull()->TEST_GetPeriodicTaskScheduler().TEST_HasTask(
      PeriodicTaskType::kDumpStats);

  ASSERT_EQ(stats_dump_set, task_enabled);
}

TEST_F(DBOptionsTest, SetOptionsAndFileRace) {
  // This is a mini-stress test looking for inconsistency between the reported
  // state of the option and what is persisted in the options file, after the
  // last modification to that option (indefinite inconsistency).
  std::vector<std::thread> threads;
  threads.reserve(12);
  for (int i = 0; i < 12; i++) {
    threads.emplace_back([this, i]() {
      ASSERT_OK(dbfull()->SetOptions({{"ttl", std::to_string(i * 100)}}));
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  auto setting_in_mem = dbfull()->GetOptions().ttl;

  std::vector<ColumnFamilyDescriptor> cf_descs;
  DBOptions db_options;
  ConfigOptions cfg;
  cfg.env = env_;
  ASSERT_OK(LoadLatestOptions(cfg, dbname_, &db_options, &cf_descs, nullptr));
  ASSERT_EQ(cf_descs.size(), 1);
  ASSERT_EQ(setting_in_mem, cf_descs[0].options.ttl);
}

TEST_F(DBOptionsTest, SetOptionsStatsPersistPeriodSec) {
  Options options;
  options.create_if_missing = true;
  options.stats_persist_period_sec = 5;
  options.env = env_;
  Reopen(options);
  ASSERT_EQ(5u, dbfull()->GetDBOptions().stats_persist_period_sec);

  ASSERT_OK(dbfull()->SetDBOptions({{"stats_persist_period_sec", "12345"}}));
  ASSERT_EQ(12345u, dbfull()->GetDBOptions().stats_persist_period_sec);
  ASSERT_NOK(dbfull()->SetDBOptions({{"stats_persist_period_sec", "abcde"}}));
  ASSERT_EQ(12345u, dbfull()->GetDBOptions().stats_persist_period_sec);
}

static void assert_candidate_files_empty(DBImpl* dbfull, const bool empty) {
  dbfull->TEST_LockMutex();
  JobContext job_context(0);
  dbfull->FindObsoleteFiles(&job_context, false);
  ASSERT_EQ(empty, job_context.full_scan_candidate_files.empty());
  dbfull->TEST_UnlockMutex();
  if (job_context.HaveSomethingToDelete()) {
    // fulfill the contract of FindObsoleteFiles by calling PurgeObsoleteFiles
    // afterwards; otherwise the test may hang on shutdown
    dbfull->PurgeObsoleteFiles(job_context);
  }
  job_context.Clean();
}

TEST_F(DBOptionsTest, DeleteObsoleteFilesPeriodChange) {
  Options options;
  options.env = env_;
  SetTimeElapseOnlySleepOnReopen(&options);
  options.create_if_missing = true;
  ASSERT_OK(TryReopen(options));

  // Verify that candidate files set is empty when no full scan requested.
  assert_candidate_files_empty(dbfull(), true);

  ASSERT_OK(
      dbfull()->SetDBOptions({{"delete_obsolete_files_period_micros", "0"}}));

  // After delete_obsolete_files_period_micros updated to 0, the next call
  // to FindObsoleteFiles should make a full scan
  assert_candidate_files_empty(dbfull(), false);

  ASSERT_OK(
      dbfull()->SetDBOptions({{"delete_obsolete_files_period_micros", "20"}}));

  assert_candidate_files_empty(dbfull(), true);

  env_->MockSleepForMicroseconds(20);
  assert_candidate_files_empty(dbfull(), true);

  env_->MockSleepForMicroseconds(1);
  assert_candidate_files_empty(dbfull(), false);

  Close();
}

TEST_F(DBOptionsTest, MaxOpenFilesChange) {
  SpecialEnv env(env_);
  Options options;
  options.env = CurrentOptions().env;
  options.max_open_files = -1;

  Reopen(options);

  Cache* tc = dbfull()->TEST_table_cache();

  ASSERT_EQ(-1, dbfull()->GetDBOptions().max_open_files);
  ASSERT_LT(2000, tc->GetCapacity());
  ASSERT_OK(dbfull()->SetDBOptions({{"max_open_files", "1024"}}));
  ASSERT_EQ(1024, dbfull()->GetDBOptions().max_open_files);
  // examine the table cache (actual size should be 1014)
  ASSERT_GT(1500, tc->GetCapacity());
  Close();
}

TEST_F(DBOptionsTest, SanitizeDelayedWriteRate) {
  Options options;
  options.env = CurrentOptions().env;
  options.delayed_write_rate = 0;
  Reopen(options);
  ASSERT_EQ(16 * 1024 * 1024, dbfull()->GetDBOptions().delayed_write_rate);

  options.rate_limiter.reset(NewGenericRateLimiter(31 * 1024 * 1024));
  Reopen(options);
  ASSERT_EQ(31 * 1024 * 1024, dbfull()->GetDBOptions().delayed_write_rate);
}

TEST_F(DBOptionsTest, SanitizeUniversalTTLCompaction) {
  Options options;
  options.env = CurrentOptions().env;
  options.compaction_style = kCompactionStyleUniversal;

  options.ttl = 0;
  options.periodic_compaction_seconds = 0;
  Reopen(options);
  ASSERT_EQ(0, dbfull()->GetOptions().ttl);
  ASSERT_EQ(0, dbfull()->GetOptions().periodic_compaction_seconds);

  options.ttl = 0;
  options.periodic_compaction_seconds = 100;
  Reopen(options);
  ASSERT_EQ(0, dbfull()->GetOptions().ttl);
  ASSERT_EQ(100, dbfull()->GetOptions().periodic_compaction_seconds);

  options.ttl = 100;
  options.periodic_compaction_seconds = 0;
  Reopen(options);
  ASSERT_EQ(100, dbfull()->GetOptions().ttl);
  ASSERT_EQ(100, dbfull()->GetOptions().periodic_compaction_seconds);

  options.ttl = 100;
  options.periodic_compaction_seconds = 500;
  Reopen(options);
  ASSERT_EQ(100, dbfull()->GetOptions().ttl);
  ASSERT_EQ(100, dbfull()->GetOptions().periodic_compaction_seconds);
}

TEST_F(DBOptionsTest, SanitizeTtlDefault) {
  Options options;
  options.env = CurrentOptions().env;
  Reopen(options);
  ASSERT_EQ(30 * 24 * 60 * 60, dbfull()->GetOptions().ttl);

  options.compaction_style = kCompactionStyleLevel;
  options.ttl = 0;
  Reopen(options);
  ASSERT_EQ(0, dbfull()->GetOptions().ttl);

  options.ttl = 100;
  Reopen(options);
  ASSERT_EQ(100, dbfull()->GetOptions().ttl);
}

TEST_F(DBOptionsTest, SanitizeFIFOPeriodicCompaction) {
  Options options;
  options.compaction_style = kCompactionStyleFIFO;
  options.env = CurrentOptions().env;
  // Default value allows RocksDB to set ttl to 30 days.
  ASSERT_EQ(30 * 24 * 60 * 60, dbfull()->GetOptions().ttl);

  // Disable
  options.ttl = 0;
  Reopen(options);
  ASSERT_EQ(0, dbfull()->GetOptions().ttl);

  options.ttl = 100;
  Reopen(options);
  ASSERT_EQ(100, dbfull()->GetOptions().ttl);

  options.ttl = 100 * 24 * 60 * 60;
  Reopen(options);
  ASSERT_EQ(100 * 24 * 60 * 60, dbfull()->GetOptions().ttl);

  // periodic_compaction_seconds should have no effect
  // on FIFO compaction.
  options.ttl = 500;
  options.periodic_compaction_seconds = 300;
  Reopen(options);
  ASSERT_EQ(500, dbfull()->GetOptions().ttl);
}

TEST_F(DBOptionsTest, SetFIFOCompactionOptions) {
  Options options;
  options.env = CurrentOptions().env;
  options.compaction_style = kCompactionStyleFIFO;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  options.write_buffer_size = 10 << 10;  // 10KB
  options.arena_block_size = 4096;
  options.compression = kNoCompression;
  options.create_if_missing = true;
  options.compaction_options_fifo.allow_compaction = false;
  options.num_levels = 1;
  env_->SetMockSleep();
  options.env = env_;

  // NOTE: Presumed unnecessary and removed: resetting mock time in env

  // Test dynamically changing ttl.
  options.ttl = 1 * 60 * 60;  // 1 hour
  ASSERT_OK(TryReopen(options));

  Random rnd(301);
  for (int i = 0; i < 10; i++) {
    // Generate and flush a file about 10KB.
    for (int j = 0; j < 10; j++) {
      ASSERT_OK(Put(std::to_string(i * 20 + j), rnd.RandomString(980)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  env_->MockSleepForSeconds(61);

  // No files should be compacted as ttl is set to 1 hour.
  ASSERT_EQ(dbfull()->GetOptions().ttl, 3600);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  ASSERT_EQ(options.statistics->getTickerCount(FIFO_TTL_COMPACTIONS), 0);
  ASSERT_EQ(options.statistics->getTickerCount(FIFO_MAX_SIZE_COMPACTIONS), 0);

  // Set ttl to 1 minute. So all files should get deleted.
  ASSERT_OK(dbfull()->SetOptions({{"ttl", "60"}}));
  ASSERT_EQ(dbfull()->GetOptions().ttl, 60);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);

  ASSERT_GT(options.statistics->getTickerCount(FIFO_TTL_COMPACTIONS), 0);
  ASSERT_EQ(options.statistics->getTickerCount(FIFO_MAX_SIZE_COMPACTIONS), 0);
  ASSERT_OK(options.statistics->Reset());

  // NOTE: Presumed unnecessary and removed: resetting mock time in env

  // Test dynamically changing compaction_options_fifo.max_table_files_size
  options.compaction_options_fifo.max_table_files_size = 500 << 10;  // 00KB
  options.ttl = 0;
  DestroyAndReopen(options);

  for (int i = 0; i < 10; i++) {
    // Generate and flush a file about 10KB.
    for (int j = 0; j < 10; j++) {
      ASSERT_OK(Put(std::to_string(i * 20 + j), rnd.RandomString(980)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  // No files should be compacted as max_table_files_size is set to 500 KB.
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.max_table_files_size,
            500 << 10);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  ASSERT_EQ(options.statistics->getTickerCount(FIFO_MAX_SIZE_COMPACTIONS), 0);
  ASSERT_EQ(options.statistics->getTickerCount(FIFO_TTL_COMPACTIONS), 0);

  // Set max_table_files_size to 12 KB. So only 1 file should remain now.
  ASSERT_OK(dbfull()->SetOptions(
      {{"compaction_options_fifo", "{max_table_files_size=12288;}"}}));
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.max_table_files_size,
            12 << 10);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 1);

  ASSERT_GT(options.statistics->getTickerCount(FIFO_MAX_SIZE_COMPACTIONS), 0);
  ASSERT_EQ(options.statistics->getTickerCount(FIFO_TTL_COMPACTIONS), 0);
  ASSERT_OK(options.statistics->Reset());

  // Test dynamically changing compaction_options_fifo.allow_compaction
  options.compaction_options_fifo.max_table_files_size = 500 << 10;  // 500KB
  options.ttl = 0;
  options.compaction_options_fifo.allow_compaction = false;
  options.level0_file_num_compaction_trigger = 6;
  DestroyAndReopen(options);

  for (int i = 0; i < 10; i++) {
    // Generate and flush a file about 10KB.
    for (int j = 0; j < 10; j++) {
      ASSERT_OK(Put(std::to_string(i * 20 + j), rnd.RandomString(980)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  // No files should be compacted as max_table_files_size is set to 500 KB and
  // allow_compaction is false
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.allow_compaction,
            false);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  // Set allow_compaction to true. So number of files should be between 1 and 5.
  ASSERT_OK(dbfull()->SetOptions(
      {{"compaction_options_fifo", "{allow_compaction=true;}"}}));
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.allow_compaction,
            true);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_GE(NumTableFilesAtLevel(0), 1);
  ASSERT_LE(NumTableFilesAtLevel(0), 5);

  // Test dynamically setting `file_temperature_age_thresholds`
  ASSERT_TRUE(
      dbfull()
          ->GetOptions()
          .compaction_options_fifo.file_temperature_age_thresholds.empty());
  ASSERT_OK(dbfull()->SetOptions({{"compaction_options_fifo",
                                   "{file_temperature_age_thresholds={{age=10;"
                                   "temperature=kWarm}:{age=30000;"
                                   "temperature=kCold}}}"}}));
  auto opts = dbfull()->GetOptions();
  const auto& fifo_temp_opt =
      opts.compaction_options_fifo.file_temperature_age_thresholds;
  ASSERT_EQ(fifo_temp_opt.size(), 2);
  ASSERT_EQ(fifo_temp_opt[0].temperature, Temperature::kWarm);
  ASSERT_EQ(fifo_temp_opt[0].age, 10);
  ASSERT_EQ(fifo_temp_opt[1].temperature, Temperature::kCold);
  ASSERT_EQ(fifo_temp_opt[1].age, 30000);
}

TEST_F(DBOptionsTest, OffpeakTimes) {
  Options options;
  options.create_if_missing = true;
  Random rnd(test::RandomSeed());

  auto verify_invalid = [&]() {
    Status s = DBImpl::TEST_ValidateOptions(options);
    ASSERT_NOK(s);
    ASSERT_TRUE(s.IsInvalidArgument());
  };

  auto verify_valid = [&]() {
    Status s = DBImpl::TEST_ValidateOptions(options);
    ASSERT_OK(s);
    ASSERT_FALSE(s.IsInvalidArgument());
  };
  std::vector<std::string> invalid_cases = {
      "06:30-",
      "-23:30",  // Both need to be set
      "00:00-00:00",
      "06:30-06:30"  //  Start time cannot be the same as end time
      "12:30 PM-23:30",
      "12:01AM-11:00PM",  // Invalid format
      "01:99-22:00",      // Invalid value for minutes
      "00:00-24:00",      // 24:00 is an invalid value
      "6-7",
      "6:-7",
      "06:31.42-7:00",
      "6.31:42-7:00",
      "6:0-7:",
      "15:0.2-3:.7",
      ":00-00:02",
      "02:00-:00",
      "random-value",
      "No:No-Hi:Hi",
  };

  std::vector<std::string> valid_cases = {
      "",  // Not enabled. Valid case
      "06:30-11:30",
      "06:30-23:30",
      "13:30-14:30",
      "00:00-23:59",  // Entire Day
      "23:30-01:15",  // From 11:30PM to 1:15AM next day. Valid case.
      "1:0000000000000-2:000000000042",  // Weird, but we can parse the int.
  };

  for (const std::string& invalid_case : invalid_cases) {
    options.daily_offpeak_time_utc = invalid_case;
    verify_invalid();
  }
  for (const std::string& valid_case : valid_cases) {
    options.daily_offpeak_time_utc = valid_case;
    verify_valid();
  }

  auto verify_offpeak_info = [&](bool expected_is_now_off_peak,
                                 int expected_seconds_till_next_offpeak_start,
                                 int now_utc_hour, int now_utc_minute,
                                 int now_utc_second = 0) {
    auto mock_clock = std::make_shared<MockSystemClock>(env_->GetSystemClock());
    // Add some extra random days to current time
    int days = rnd.Uniform(100);
    mock_clock->SetCurrentTime(
        days * OffpeakTimeOption::kSecondsPerDay +
        now_utc_hour * OffpeakTimeOption::kSecondsPerHour +
        now_utc_minute * OffpeakTimeOption::kSecondsPerMinute + now_utc_second);
    Status s = DBImpl::TEST_ValidateOptions(options);
    ASSERT_OK(s);
    auto offpeak_option = OffpeakTimeOption(options.daily_offpeak_time_utc);
    int64_t now;
    ASSERT_OK(mock_clock.get()->GetCurrentTime(&now));
    auto offpeak_info = offpeak_option.GetOffpeakTimeInfo(now);
    ASSERT_EQ(expected_is_now_off_peak, offpeak_info.is_now_offpeak);
    ASSERT_EQ(expected_seconds_till_next_offpeak_start,
              offpeak_info.seconds_till_next_offpeak_start);
  };

  options.daily_offpeak_time_utc = "";
  verify_offpeak_info(false, 0, 12, 30);

  options.daily_offpeak_time_utc = "06:30-11:30";
  verify_offpeak_info(false, 1 * OffpeakTimeOption::kSecondsPerHour, 5, 30);
  verify_offpeak_info(true, 24 * OffpeakTimeOption::kSecondsPerHour, 6, 30);
  verify_offpeak_info(true, 20 * OffpeakTimeOption::kSecondsPerHour, 10, 30);
  verify_offpeak_info(true, 19 * OffpeakTimeOption::kSecondsPerHour, 11, 30);
  verify_offpeak_info(false, 17 * OffpeakTimeOption::kSecondsPerHour, 13, 30);

  options.daily_offpeak_time_utc = "23:30-04:30";
  verify_offpeak_info(false, 17 * OffpeakTimeOption::kSecondsPerHour, 6, 30);
  verify_offpeak_info(true, 24 * OffpeakTimeOption::kSecondsPerHour, 23, 30);
  verify_offpeak_info(true,
                      23 * OffpeakTimeOption::kSecondsPerHour +
                          30 * OffpeakTimeOption::kSecondsPerMinute,
                      0, 0);
  verify_offpeak_info(true,
                      22 * OffpeakTimeOption::kSecondsPerHour +
                          30 * OffpeakTimeOption::kSecondsPerMinute,
                      1, 0);
  verify_offpeak_info(true, 19 * OffpeakTimeOption::kSecondsPerHour, 4, 30);
  verify_offpeak_info(false,
                      18 * OffpeakTimeOption::kSecondsPerHour +
                          59 * OffpeakTimeOption::kSecondsPerMinute,
                      4, 31);

  // Entire day offpeak
  options.daily_offpeak_time_utc = "00:00-23:59";
  verify_offpeak_info(true, 24 * OffpeakTimeOption::kSecondsPerHour, 0, 0);
  verify_offpeak_info(true, 12 * OffpeakTimeOption::kSecondsPerHour, 12, 00);
  verify_offpeak_info(true, 1 * OffpeakTimeOption::kSecondsPerMinute, 23, 59);
  verify_offpeak_info(true, 59, 23, 59, 1);
  verify_offpeak_info(true, 1, 23, 59, 59);

  // Start with a valid option
  options.daily_offpeak_time_utc = "01:30-04:15";
  DestroyAndReopen(options);
  ASSERT_EQ("01:30-04:15", dbfull()->GetDBOptions().daily_offpeak_time_utc);

  int may_schedule_compaction_called = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MaybeScheduleFlushOrCompaction:Start",
      [&](void*) { may_schedule_compaction_called++; });
  SyncPoint::GetInstance()->EnableProcessing();

  // Make sure calling SetDBOptions with invalid option does not change the
  // value nor call MaybeScheduleFlushOrCompaction()
  for (std::string invalid_case : invalid_cases) {
    ASSERT_NOK(
        dbfull()->SetDBOptions({{"daily_offpeak_time_utc", invalid_case}}));
    ASSERT_EQ("01:30-04:15", dbfull()
                                 ->GetVersionSet()
                                 ->offpeak_time_option()
                                 .daily_offpeak_time_utc);
    ASSERT_EQ(1 * kSecondInHour + 30 * kSecondInMinute,
              dbfull()
                  ->GetVersionSet()
                  ->offpeak_time_option()
                  .daily_offpeak_start_time_utc);
    ASSERT_EQ(4 * kSecondInHour + 15 * kSecondInMinute,
              dbfull()
                  ->GetVersionSet()
                  ->offpeak_time_option()
                  .daily_offpeak_end_time_utc);
  }
  ASSERT_EQ(0, may_schedule_compaction_called);

  // Changing to new valid values should call MaybeScheduleFlushOrCompaction()
  // and sets the offpeak_time_option in VersionSet
  int expected_count = 0;
  for (std::string valid_case : valid_cases) {
    if (dbfull()
            ->GetVersionSet()
            ->offpeak_time_option()
            .daily_offpeak_time_utc != valid_case) {
      expected_count++;
    }
    ASSERT_OK(dbfull()->SetDBOptions({{"daily_offpeak_time_utc", valid_case}}));
    ASSERT_EQ(valid_case, dbfull()->GetDBOptions().daily_offpeak_time_utc);
    ASSERT_EQ(valid_case, dbfull()
                              ->GetVersionSet()
                              ->offpeak_time_option()
                              .daily_offpeak_time_utc);
  }
  ASSERT_EQ(expected_count, may_schedule_compaction_called);

  // Changing to the same value should not call MaybeScheduleFlushOrCompaction()
  ASSERT_OK(
      dbfull()->SetDBOptions({{"daily_offpeak_time_utc", "06:30-11:30"}}));
  may_schedule_compaction_called = 0;
  ASSERT_OK(
      dbfull()->SetDBOptions({{"daily_offpeak_time_utc", "06:30-11:30"}}));
  ASSERT_EQ(0, may_schedule_compaction_called);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  Close();
}

TEST_F(DBOptionsTest, CompactionReadaheadSizeChange) {
  for (bool use_direct_reads : {true, false}) {
    SpecialEnv env(env_);
    Options options;
    options.env = &env;

    options.use_direct_reads = use_direct_reads;
    options.level0_file_num_compaction_trigger = 2;
    const std::string kValue(1024, 'v');
    Status s = TryReopen(options);
    if (use_direct_reads && (s.IsNotSupported() || s.IsInvalidArgument())) {
      continue;
    } else {
      ASSERT_OK(s);
    }

    ASSERT_EQ(1024 * 1024 * 2,
              dbfull()->GetDBOptions().compaction_readahead_size);
    ASSERT_OK(dbfull()->SetDBOptions({{"compaction_readahead_size", "256"}}));
    ASSERT_EQ(256, dbfull()->GetDBOptions().compaction_readahead_size);
    for (int i = 0; i < 1024; i++) {
      ASSERT_OK(Put(Key(i), kValue));
    }
    ASSERT_OK(Flush());
    for (int i = 0; i < 1024 * 2; i++) {
      ASSERT_OK(Put(Key(i), kValue));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_EQ(256, env_->compaction_readahead_size_);
    Close();
  }
}

TEST_F(DBOptionsTest, FIFOTtlBackwardCompatible) {
  Options options;
  options.compaction_style = kCompactionStyleFIFO;
  options.write_buffer_size = 10 << 10;  // 10KB
  options.create_if_missing = true;
  options.env = CurrentOptions().env;
  options.num_levels = 1;

  ASSERT_OK(TryReopen(options));

  Random rnd(301);
  for (int i = 0; i < 10; i++) {
    // Generate and flush a file about 10KB.
    for (int j = 0; j < 10; j++) {
      ASSERT_OK(Put(std::to_string(i * 20 + j), rnd.RandomString(980)));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 10);

  // In release 6.0, ttl was promoted from a secondary level option under
  // compaction_options_fifo to a top level option under ColumnFamilyOptions.
  // We still need to handle old SetOptions calls but should ignore
  // ttl under compaction_options_fifo.
  ASSERT_OK(dbfull()->SetOptions(
      {{"compaction_options_fifo",
        "{allow_compaction=true;max_table_files_size=1024;ttl=731;file_"
        "temperature_age_thresholds={temperature=kCold;age=12345}}"},
       {"ttl", "60"}}));
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.allow_compaction,
            true);
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.max_table_files_size,
            1024);
  auto opts = dbfull()->GetOptions();
  const auto& file_temp_age =
      opts.compaction_options_fifo.file_temperature_age_thresholds;
  ASSERT_EQ(file_temp_age.size(), 1);
  ASSERT_EQ(file_temp_age[0].temperature, Temperature::kCold);
  ASSERT_EQ(file_temp_age[0].age, 12345);
  ASSERT_EQ(dbfull()->GetOptions().ttl, 60);

  // Put ttl as the first option inside compaction_options_fifo. That works as
  // it doesn't overwrite any other option.
  ASSERT_OK(dbfull()->SetOptions(
      {{"compaction_options_fifo",
        "{ttl=985;allow_compaction=true;max_table_files_size=1024;}"},
       {"ttl", "191"}}));
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.allow_compaction,
            true);
  ASSERT_EQ(dbfull()->GetOptions().compaction_options_fifo.max_table_files_size,
            1024);
  ASSERT_EQ(file_temp_age.size(), 1);
  ASSERT_EQ(file_temp_age[0].temperature, Temperature::kCold);
  ASSERT_EQ(file_temp_age[0].age, 12345);
  ASSERT_EQ(dbfull()->GetOptions().ttl, 191);
}

TEST_F(DBOptionsTest, ChangeCompression) {
  if (!Snappy_Supported() || !LZ4_Supported()) {
    return;
  }
  Options options;
  options.write_buffer_size = 10 << 10;  // 10KB
  options.level0_file_num_compaction_trigger = 2;
  options.create_if_missing = true;
  options.compression = CompressionType::kLZ4Compression;
  options.bottommost_compression = CompressionType::kNoCompression;
  options.bottommost_compression_opts.level = 2;
  options.bottommost_compression_opts.parallel_threads = 1;
  options.env = CurrentOptions().env;

  ASSERT_OK(TryReopen(options));

  CompressionType compression_used = CompressionType::kLZ4Compression;
  CompressionOptions compression_opt_used;
  bool compacted = false;
  SyncPoint::GetInstance()->SetCallBack(
      "LevelCompactionPicker::PickCompaction:Return", [&](void* arg) {
        Compaction* c = static_cast<Compaction*>(arg);
        compression_used = c->output_compression();
        compression_opt_used = c->output_compression_opts();
        compacted = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put("foo", "foofoofoo"));
  ASSERT_OK(Put("bar", "foofoofoo"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("foo", "foofoofoo"));
  ASSERT_OK(Put("bar", "foofoofoo"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_TRUE(compacted);
  ASSERT_EQ(CompressionType::kNoCompression, compression_used);
  ASSERT_EQ(options.compression_opts.level, compression_opt_used.level);
  ASSERT_EQ(options.compression_opts.parallel_threads,
            compression_opt_used.parallel_threads);

  compression_used = CompressionType::kLZ4Compression;
  compacted = false;
  ASSERT_OK(dbfull()->SetOptions(
      {{"bottommost_compression", "kSnappyCompression"},
       {"bottommost_compression_opts", "0:6:0:0:4:true"}}));
  ASSERT_OK(Put("foo", "foofoofoo"));
  ASSERT_OK(Put("bar", "foofoofoo"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("foo", "foofoofoo"));
  ASSERT_OK(Put("bar", "foofoofoo"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_TRUE(compacted);
  ASSERT_EQ(CompressionType::kSnappyCompression, compression_used);
  ASSERT_EQ(6, compression_opt_used.level);
  // Right now parallel_level is not yet allowed to be changed.

  SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(DBOptionsTest, BottommostCompressionOptsWithFallbackType) {
  // Verify the bottommost compression options still take effect even when the
  // bottommost compression type is left at its default value. Verify for both
  // automatic and manual compaction.
  if (!Snappy_Supported() || !LZ4_Supported()) {
    return;
  }

  constexpr int kUpperCompressionLevel = 1;
  constexpr int kBottommostCompressionLevel = 2;
  constexpr int kNumL0Files = 2;

  Options options = CurrentOptions();
  options.level0_file_num_compaction_trigger = kNumL0Files;
  options.compression = CompressionType::kLZ4Compression;
  options.compression_opts.level = kUpperCompressionLevel;
  options.bottommost_compression_opts.level = kBottommostCompressionLevel;
  options.bottommost_compression_opts.enabled = true;
  Reopen(options);

  CompressionType compression_used = CompressionType::kDisableCompressionOption;
  CompressionOptions compression_opt_used;
  bool compacted = false;
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionPicker::RegisterCompaction:Registered", [&](void* arg) {
        Compaction* c = static_cast<Compaction*>(arg);
        compression_used = c->output_compression();
        compression_opt_used = c->output_compression_opts();
        compacted = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // First, verify for automatic compaction.
  for (int i = 0; i < kNumL0Files; ++i) {
    ASSERT_OK(Put("foo", "foofoofoo"));
    ASSERT_OK(Put("bar", "foofoofoo"));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ASSERT_TRUE(compacted);
  ASSERT_EQ(CompressionType::kLZ4Compression, compression_used);
  ASSERT_EQ(kBottommostCompressionLevel, compression_opt_used.level);

  // Second, verify for manual compaction.
  compacted = false;
  compression_used = CompressionType::kDisableCompressionOption;
  compression_opt_used = CompressionOptions();
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForceOptimized;
  ASSERT_OK(dbfull()->CompactRange(cro, nullptr, nullptr));

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_TRUE(compacted);
  ASSERT_EQ(CompressionType::kLZ4Compression, compression_used);
  ASSERT_EQ(kBottommostCompressionLevel, compression_opt_used.level);
}

TEST_F(DBOptionsTest, FIFOTemperatureAgeThresholdValidation) {
  Options options = CurrentOptions();
  Destroy(options);

  options.num_levels = 1;
  options.compaction_style = kCompactionStyleFIFO;
  options.max_open_files = -1;
  // elements are not sorted
  // During DB open
  options.compaction_options_fifo.file_temperature_age_thresholds.push_back(
      {Temperature::kCold, 1000});
  options.compaction_options_fifo.file_temperature_age_thresholds.push_back(
      {Temperature::kWarm, 500});
  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_TRUE(std::strstr(
      s.getState(),
      "Option file_temperature_age_thresholds requires elements to be sorted "
      "in increasing order with respect to `age` field."));
  // Dynamically set option
  options.compaction_options_fifo.file_temperature_age_thresholds.pop_back();
  ASSERT_OK(TryReopen(options));
  s = db_->SetOptions({{"compaction_options_fifo",
                        "{file_temperature_age_thresholds={{temperature=kCold;"
                        "age=1000000}:{temperature=kWarm;age=1}}}"}});
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_TRUE(std::strstr(
      s.getState(),
      "Option file_temperature_age_thresholds requires elements to be sorted "
      "in increasing order with respect to `age` field."));

  // not single level
  // During DB open
  options.num_levels = 2;
  s = TryReopen(options);
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_TRUE(std::strstr(s.getState(),
                          "Option file_temperature_age_thresholds is only "
                          "supported when num_levels = 1."));
  // Dynamically set option
  options.compaction_options_fifo.file_temperature_age_thresholds.clear();
  DestroyAndReopen(options);
  s = db_->SetOptions(
      {{"compaction_options_fifo",
        "{file_temperature_age_thresholds={temperature=kCold;age=1000}}"}});
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_TRUE(std::strstr(s.getState(),
                          "Option file_temperature_age_thresholds is only "
                          "supported when num_levels = 1."));
}

TEST_F(DBOptionsTest, TempOptionsFailTest) {
  std::shared_ptr<FaultInjectionTestFS> fs;
  std::unique_ptr<Env> env;

  fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  env = NewCompositeEnv(fs);
  Options options = CurrentOptions();
  options.env = env.get();

  SyncPoint::GetInstance()->SetCallBack(
      "PersistRocksDBOptions:create",
      [&](void* /*arg*/) { fs->SetFilesystemActive(false); });
  SyncPoint::GetInstance()->SetCallBack(
      "PersistRocksDBOptions:written",
      [&](void* /*arg*/) { fs->SetFilesystemActive(true); });

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(TryReopen(options));
  SyncPoint::GetInstance()->DisableProcessing();

  std::vector<std::string> filenames;
  ASSERT_OK(env_->GetChildren(dbname_, &filenames));
  uint64_t number;
  FileType type;
  bool found_temp_file = false;
  for (size_t i = 0; i < filenames.size(); i++) {
    if (ParseFileName(filenames[i], &number, &type) && type == kTempFile) {
      found_temp_file = true;
    }
  }
  ASSERT_FALSE(found_temp_file);
}

TEST_F(DBOptionsTest, SetOptionsNoManifestWrite) {
  ASSERT_OK(Put("x", "x"));
  ASSERT_OK(Flush());

  // Besides the manifest file, check what readers see. SetOptions builds the
  // new Version with the DB mutex released. Until it publishes, a reader must
  // see the old options with the old Version. After that, it must see the new
  // options with the new Version.
  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::optional<std::thread> t;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        // Option not yet modified
        ASSERT_FALSE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);
        ASSERT_FALSE(
            cfd->current()->GetMutableCFOptions().disable_auto_compactions);
        ASSERT_FALSE(
            cfd->GetCurrentMutableCFOptions().disable_auto_compactions);
        t = std::thread([mu, cfd]() {
          InstrumentedMutexLock l(mu);
          // Depending on thread timing, this reader runs before or after the
          // publication, but it never sees a mix of old and new state.
          const bool disabled =
              cfd->GetLatestMutableCFOptions().disable_auto_compactions;
          ASSERT_EQ(
              disabled,
              cfd->current()->GetMutableCFOptions().disable_auto_compactions);
          ASSERT_EQ(disabled,
                    cfd->GetCurrentMutableCFOptions().disable_auto_compactions);
        });
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Baseline manifest file info
  std::vector<std::string> live_files;
  uint64_t orig_manifest_file_size;
  ASSERT_OK(dbfull()->GetLiveFiles(live_files, &orig_manifest_file_size));
  uint64_t orig_manifest_file_num = dbfull()->TEST_Current_Manifest_FileNo();

  // Although this test mostly concerns SetOptions, we also include SetDBOptions
  // just for the added scope
  ASSERT_OK(db_->SetDBOptions({{"max_open_files", "100"}}));
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "true"}}));

  // Verify that our above check was activated and completed
  ASSERT_TRUE(t.has_value());
  t->join();
  ASSERT_TRUE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->current()->GetMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->GetCurrentMutableCFOptions().disable_auto_compactions);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // Verify manifest was not written to
  uint64_t new_manifest_file_size;
  ASSERT_OK(dbfull()->GetLiveFiles(live_files, &new_manifest_file_size));
  uint64_t new_manifest_file_num = dbfull()->TEST_Current_Manifest_FileNo();
  ASSERT_EQ(orig_manifest_file_num, new_manifest_file_num);
  ASSERT_EQ(orig_manifest_file_size, new_manifest_file_size);

  ASSERT_EQ(Get("x"), "x");
}

TEST_F(DBOptionsTest, SetOptionsForcedManifestRunsPreconditionOnce) {
  // The pre_cb of SetOptions() prepares the new options from the input map.
  // It runs once per call. If it ran again, a pointer-valued option such as
  // prefix_extractor would get a second new object, and the options that
  // SetOptions() publishes would differ from the options in the new Version.
  // The test makes the dummy edit a real MANIFEST edit, as in
  // SetOptionsForcedManifestPublishesPreparedState.
  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  bool forced_manifest_write = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SetOptions:dummy_edit", [&](void* arg) {
        static_cast<VersionEdit*>(arg)->Clear();
        forced_manifest_write = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status status =
      db_->SetOptions({{"prefix_extractor", "rocksdb.FixedPrefix.4"}});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(status);
  ASSERT_TRUE(forced_manifest_write);
  ASSERT_NE(cfd->GetLatestMutableCFOptions().prefix_extractor, nullptr);
  ASSERT_EQ(cfd->GetLatestMutableCFOptions().prefix_extractor,
            cfd->current()->GetMutableCFOptions().prefix_extractor);
}

TEST_F(DBOptionsTest, SetOptionsForcedManifestPublishesPreparedState) {
  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  ASSERT_FALSE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);

  bool forced_manifest_write = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SetOptions:dummy_edit", [&](void* arg) {
        auto* dummy_edit = static_cast<VersionEdit*>(arg);
        dummy_edit->Clear();
        forced_manifest_write = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status status = db_->SetOptions({{"disable_auto_compactions", "true"}});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(status);
  ASSERT_TRUE(forced_manifest_write);
  ASSERT_TRUE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->current()->GetMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->GetCurrentMutableCFOptions().disable_auto_compactions);
}

TEST_F(DBOptionsTest, SetOptionsForcedManifestWriterIsBatchBoundary) {
  // SetOptions normally uses dummy MANIFEST writers, one per column family,
  // that are never grouped with another caller's writers. A test can clear the
  // dummy flag (DBImpl::SetOptions:dummy_edit), and then the SetOptions writer
  // is a normal writer that carries prepared options. Such a writer must never
  // be grouped with another caller's writers, before or after, because the
  // batch publishes only the options of its leader's caller.
  //
  // Writer W0 (an empty edit) blocks inside its MANIFEST write. Behind it
  // queue the callers of one round in order: N is a caller with an empty edit,
  // S is the SetOptions caller. When W0 is done, the next caller leads the
  // next batch. The rounds:
  // - "NS": S comes right after the leader's own writers.
  // - "NNS": S comes after a caller that is not the leader's.
  // - "SN": S leads; the N after it must lead its own batch.
  // In each round SetOptions publishes its options. A writer that is woken
  // already done was grouped into an earlier batch
  // (VersionSet::LogAndApply:WakeUpAndDone); only the second N of "NNS" may
  // be.
  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  VersionSet* const versions = dbfull()->GetVersionSet();
  for (const std::string round : {"NS", "NNS", "SN"}) {
    SCOPED_TRACE(round);
    // Each round flips disable_auto_compactions.
    const bool new_value =
        !cfd->GetLatestMutableCFOptions().disable_auto_compactions;
    ManifestWriteBlocker manifest_write_blocker;
    std::atomic<int> woken_done{0};
    manifest_write_blocker.Install();
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WakeUpAndDone", [&](void*) { ++woken_done; });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SetOptions:dummy_edit",
        [&](void* arg) { static_cast<VersionEdit*>(arg)->Clear(); });
    SyncPoint::GetInstance()->EnableProcessing();
    const auto apply_empty_edit = [&](Status* status) {
      VersionEdit edit;
      edit.SetColumnFamily(cfd->GetID());
      dbfull()->TEST_LockMutex();
      *status = versions->LogAndApply(cfd, ReadOptions(), WriteOptions(), &edit,
                                      dbfull()->TEST_Mutex(),
                                      /*dir_contains_current_file=*/nullptr);
      dbfull()->TEST_UnlockMutex();
    };

    // W0, then the callers of the round in order.
    std::vector<Status> statuses(1 + round.size());
    std::vector<std::thread> callers;
    // The threads use the locals above, so they must end before this round
    // returns, also when an assertion fails.
    const auto release_and_join = [&] {
      manifest_write_blocker.ReleaseFirstWrite();
      for (std::thread& caller : callers) {
        caller.join();
      }
      callers.clear();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    };
    const Defer join_on_failure(release_and_join);
    callers.emplace_back([&] { apply_empty_edit(&statuses[0]); });
    ASSERT_TRUE(manifest_write_blocker.WaitForFirstWriteBlocked());
    for (size_t k = 0; k < round.size(); ++k) {
      Status* const status = &statuses[1 + k];
      if (round[k] == 'S') {
        callers.emplace_back([&, status] {
          *status = db_->SetOptions(
              {{"disable_auto_compactions", new_value ? "true" : "false"}});
        });
      } else {
        callers.emplace_back([&, status] { apply_empty_edit(status); });
      }
      ASSERT_TRUE(
          manifest_write_blocker.WaitForQueuedCallers(static_cast<int>(2 + k)));
    }
    release_and_join();

    for (const Status& status : statuses) {
      ASSERT_OK(status);
    }
    ASSERT_EQ(cfd->GetLatestMutableCFOptions().disable_auto_compactions,
              new_value);
    ASSERT_EQ(cfd->current()->GetMutableCFOptions().disable_auto_compactions,
              new_value);
    EXPECT_EQ(woken_done.load(), round == "NNS" ? 1 : 0);
  }
}

TEST_F(DBOptionsTest, SetOptionsPublishesCompactionPhaseAtomically) {
  env_->SetMockSleep();
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  options.periodic_compaction_phase_recovery_percent = 25;
  Reopen(options);

  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  VersionSet* const versions = dbfull()->GetVersionSet();
  const PeriodicCompactionPhaseParams before =
      versions->GetPeriodicCompactionPhaseParams(cfd->GetID());
  ASSERT_EQ(cfd->current()
                ->storage_info()
                ->TEST_GetPeriodicCompactionPhaseParams()
                .anchor_time,
            before.anchor_time);

  env_->MockSleepForSeconds(60);
  int callbacks = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:BeforeBlobFinalization", [&](void*) {
        ++callbacks;
        const PeriodicCompactionPhaseParams during =
            versions->GetPeriodicCompactionPhaseParams(cfd->GetID());
        ASSERT_EQ(during.anchor_time, before.anchor_time);
        ASSERT_EQ(cfd->current()
                      ->storage_info()
                      ->TEST_GetPeriodicCompactionPhaseParams()
                      .anchor_time,
                  before.anchor_time);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->SetOptions({{"periodic_compaction_seconds", "3600"}}));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(callbacks, 1);
  const PeriodicCompactionPhaseParams after =
      versions->GetPeriodicCompactionPhaseParams(cfd->GetID());
  ASSERT_GT(after.anchor_time, before.anchor_time);
  ASSERT_EQ(cfd->current()
                ->storage_info()
                ->TEST_GetPeriodicCompactionPhaseParams()
                .anchor_time,
            after.anchor_time);
}

TEST_F(DBOptionsTest, SetOptionsMultipleColumnFamilies) {
  Options options;
  options.create_if_missing = true;
  options.env = CurrentOptions().env;
  options.disable_auto_compactions = true;
  Reopen(options);

  const std::vector<std::string> column_family_names = {
      "cf1", "cf2", "cf3", "cf4", "cf5", "cf6", "cf7", "cf8"};
  CreateColumnFamilies(column_family_names, options);
  std::vector<std::string> reopen_column_family_names = {"default"};
  reopen_column_family_names.insert(reopen_column_family_names.end(),
                                    column_family_names.begin(),
                                    column_family_names.end());
  ReopenWithColumnFamilies(reopen_column_family_names, options);

  // Verify initial state - auto compaction should be disabled
  for (auto* handle : handles_) {
    ASSERT_TRUE(dbfull()->GetOptions(handle).disable_auto_compactions);
  }

  // Set options on multiple column families at once
  std::vector<ColumnFamilyHandle*> changed_handles(handles_.begin() + 1,
                                                   handles_.end());
  ASSERT_OK(dbfull()->SetOptions(changed_handles,
                                 {{"disable_auto_compactions", "false"}}));

  ASSERT_TRUE(
      dbfull()->GetOptions(handles_[0]).disable_auto_compactions);  // unchanged
  for (size_t i = 1; i < handles_.size(); ++i) {
    ASSERT_FALSE(
        dbfull()->GetOptions(handles_[i]).disable_auto_compactions);  // changed
  }

  std::unordered_map<ColumnFamilyHandle*,
                     std::unordered_map<std::string, std::string>>
      options_map;
  for (auto* handle : handles_) {
    options_map[handle] = {{"disable_auto_compactions", "true"}};
  }
  options_map[handles_[0]] = {{"disable_auto_compactions", "false"}};
  ASSERT_OK(dbfull()->SetOptions(options_map));

  ASSERT_FALSE(dbfull()->GetOptions(handles_[0]).disable_auto_compactions);
  for (size_t i = 1; i < handles_.size(); ++i) {
    ASSERT_TRUE(dbfull()->GetOptions(handles_[i]).disable_auto_compactions);
  }

  // Two different handles can point to one column family. SetOptions must apply
  // the maps of both handles in one update of that column family. Two writers
  // for one column family would share one Version in ProcessManifestWrites, and
  // the options of one writer would be lost.
  auto alias = dbfull()->GetColumnFamilyHandleUnlocked(handles_[1]->GetID());
  ASSERT_NE(alias, nullptr);
  options_map.clear();
  options_map[handles_[1]] = {{"write_buffer_size", "1048576"}};
  options_map[alias.get()] = {{"max_write_buffer_number", "4"}};
  ASSERT_OK(dbfull()->SetOptions(options_map));
  const ColumnFamilyOptions aliased_options = dbfull()->GetOptions(handles_[1]);
  ASSERT_EQ(aliased_options.write_buffer_size, 1048576U);
  ASSERT_EQ(aliased_options.max_write_buffer_number, 4);
}

TEST_F(DBOptionsTest, SetOptionsMultipleColumnFamiliesIsAllOrNothing) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.track_options_file_number_in_manifest = true;
  CreateAndReopenWithCF({"cf1", "cf2"}, options);
  ASSERT_EQ(handles_.size(), 3U);

  std::vector<size_t> write_buffer_sizes;
  for (auto* handle : handles_) {
    write_buffer_sizes.push_back(
        dbfull()->GetOptions(handle).write_buffer_size);
  }
  OptionsFileManifestState before;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &before));
  ASSERT_TRUE(before.has_committed_options_file_number);

  // Each round sets two valid maps and one invalid map, and the invalid map
  // must fail the whole call. Each round puts the invalid map on a different
  // column family. So, whatever the map iteration order is, at least one round
  // handles a valid column family before the invalid one.
  for (size_t invalid = 0; invalid < handles_.size(); ++invalid) {
    SCOPED_TRACE("invalid column family " + std::to_string(invalid));
    std::unordered_map<ColumnFamilyHandle*,
                       std::unordered_map<std::string, std::string>>
        options_map;
    for (size_t i = 0; i < handles_.size(); ++i) {
      options_map[handles_[i]] =
          i == invalid
              ? std::unordered_map<std::string, std::string>{{"not_an_option",
                                                              "1"}}
              : std::unordered_map<std::string, std::string>{
                    {"write_buffer_size", "1048576"}};
    }
    ASSERT_EQ(dbfull()->SetOptions(options_map).code(),
              Status::Code::kInvalidArgument);

    for (size_t i = 0; i < handles_.size(); ++i) {
      ASSERT_EQ(dbfull()->GetOptions(handles_[i]).write_buffer_size,
                write_buffer_sizes[i]);
      auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handles_[i])->cfd();
      ASSERT_EQ(cfd->current()->GetMutableCFOptions().write_buffer_size,
                write_buffer_sizes[i]);
    }
  }
  OptionsFileManifestState after;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &after));
  ASSERT_TRUE(after.has_committed_options_file_number);
  ASSERT_EQ(after.committed_options_file_number,
            before.committed_options_file_number);

  // A dropped column family also fails the whole call: the other column
  // families keep their options, and no OPTIONS file is committed. The drop
  // itself commits an OPTIONS file, so the state is read after it.
  ASSERT_OK(db_->DropColumnFamily(handles_[2]));
  OptionsFileManifestState after_drop;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &after_drop));
  std::unordered_map<ColumnFamilyHandle*,
                     std::unordered_map<std::string, std::string>>
      options_map;
  for (auto* handle : handles_) {
    options_map[handle] = {{"write_buffer_size", "1048576"}};
  }
  ASSERT_EQ(dbfull()->SetOptions(options_map).code(),
            Status::Code::kColumnFamilyDropped);
  for (size_t i = 0; i < 2; ++i) {
    ASSERT_EQ(dbfull()->GetOptions(handles_[i]).write_buffer_size,
              write_buffer_sizes[i]);
  }
  OptionsFileManifestState after_failed_call;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &after_failed_call));
  ASSERT_EQ(after_failed_call.committed_options_file_number,
            after_drop.committed_options_file_number);
}

namespace {
std::string BloomBeforeLevel(const std::shared_ptr<TableFactory>& factory) {
  const auto* table_options = factory->GetOptions<BlockBasedTableOptions>();
  std::string value;
  EXPECT_OK(table_options->filter_policy->GetOption({}, "bloom_before_level",
                                                    &value));
  return value;
}
}  // namespace

TEST_F(DBOptionsTest,
       SetOptionsFailureAfterInPlaceChangeMarksOptionsFileStale) {
  // filter_policy.bloom_before_level of a Ribbon filter policy is changed in
  // place inside the table factory (see the ATOMICITY NOTE at
  // DB::SetOptions()). Here all three column families share one policy. Each
  // round sets bloom_before_level on two column families and an invalid
  // option on the third, so the call fails (see RunFailedSetOptionsRounds()).
  // When the call parsed bloom_before_level before it failed, the new value is
  // live but not in the OPTIONS file, so the next SetOptions() call must write
  // the OPTIONS file even though it changes no option. Otherwise that call
  // does nothing. The map iteration order is the same in every round, so the
  // round with the invalid map on the column family that the map iterates
  // last parses bloom_before_level first.
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewRibbonFilterPolicy(10, 0));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  CreateAndReopenWithCF({"cf1", "cf2"}, options);
  ASSERT_EQ(handles_.size(), 3U);

  // Each round sets its own value, so a value that a later check finds comes
  // from that round. When the invalid map comes first, no map that sets
  // bloom_before_level was parsed. Then nothing changed and the OPTIONS file
  // is up to date.
  const auto round_value = [](size_t invalid) {
    return std::to_string(invalid + 1);
  };
  int changed_rounds = 0;
  ASSERT_NO_FATAL_FAILURE(RunFailedSetOptionsRounds(
      [&](size_t invalid) {
        return std::unordered_map<std::string, std::string>{
            {"table_factory.filter_policy.bloom_before_level",
             round_value(invalid)}};
      },
      [&](size_t invalid) {
        return BloomBeforeLevel(
                   dbfull()->GetOptions(handles_[0]).table_factory) ==
               round_value(invalid);
      },
      [&](size_t invalid) {
        return BloomBeforeLevel(PersistedCFOptions("cf1").table_factory) ==
               round_value(invalid);
      },
      &changed_rounds));
  ASSERT_GT(changed_rounds, 0);

  // A dropped column family fails the call before any map is parsed. So the
  // shared policy keeps its value, and the OPTIONS file stays up to date. The
  // test sets the option on cf1 and cf2, then drops the column family that the
  // map iterates last. If the call checked each column family only right
  // before it parses that column family's maps, it would parse the map of the
  // other column family first.
  const std::string before_drop =
      BloomBeforeLevel(dbfull()->GetOptions(handles_[0]).table_factory);
  const std::unordered_map<std::string, std::string> no_op_options = {
      {"write_buffer_size",
       std::to_string(dbfull()->GetOptions(handles_[0]).write_buffer_size)}};
  std::unordered_map<ColumnFamilyHandle*,
                     std::unordered_map<std::string, std::string>>
      options_map;
  for (size_t i = 1; i < handles_.size(); ++i) {
    options_map[handles_[i]] = {
        {"table_factory.filter_policy.bloom_before_level", "7"}};
  }
  ColumnFamilyHandle* last_handle = nullptr;
  for (const auto& entry : options_map) {
    last_handle = entry.first;
  }
  ASSERT_NE(last_handle, nullptr);
  ASSERT_OK(db_->DropColumnFamily(last_handle));
  ASSERT_EQ(dbfull()->SetOptions(options_map).code(),
            Status::Code::kColumnFamilyDropped);
  ASSERT_EQ(BloomBeforeLevel(dbfull()->GetOptions(handles_[0]).table_factory),
            before_drop);
  ASSERT_FALSE(SetOptionsWritesOptionsFile(handles_[0], no_op_options));
}

TEST_F(DBOptionsTest, SetOptionsFailureWhileBuildingVersionsPublishesNothing) {
  // SetOptions() prepares the new options, and then VersionSet builds the new
  // Versions in two steps: SaveTableFilesTo() and SaveBlobFilesAndCheckTo().
  // Each round fails one of the two steps for the second of two column
  // families, after the first one passed the step. The call must fail and
  // publish no options and no phasing anchor for any column family.
  //
  // In half of the rounds the call also sets filter_policy.bloom_before_level,
  // a key for a Customizable option. Parsing it changes the live filter policy
  // in place (see SetOptionsFailureAfterInPlaceChangeMarksOptionsFileStale), so
  // the OPTIONS file is stale after the failure, and the next SetOptions() call
  // must write it even if that call changes no option. In the other rounds the
  // OPTIONS file is not stale, and such a call must not write it.
  env_->SetMockSleep();
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  options.periodic_compaction_phase_recovery_percent = 25;
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewRibbonFilterPolicy(10, 0));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  CreateAndReopenWithCF({"cf1"}, options);
  ASSERT_EQ(handles_.size(), 2U);
  VersionSet* const versions = dbfull()->GetVersionSet();
  const auto get_cfd = [&](size_t i) {
    return static_cast_with_check<ColumnFamilyHandleImpl>(handles_[i])->cfd();
  };

  // Checks that every column family has this periodic_compaction_seconds, in
  // the latest options, the Version and the SuperVersion, and this phasing
  // anchor, in the VersionSet and the Version.
  const auto check_state = [&](uint64_t seconds, uint64_t anchor_time) {
    for (size_t i = 0; i < handles_.size(); ++i) {
      SCOPED_TRACE("column family " + std::to_string(i));
      ColumnFamilyData* const cfd = get_cfd(i);
      ASSERT_EQ(cfd->GetLatestMutableCFOptions().periodic_compaction_seconds,
                seconds);
      ASSERT_EQ(cfd->GetCurrentMutableCFOptions().periodic_compaction_seconds,
                seconds);
      ASSERT_EQ(
          cfd->current()->GetMutableCFOptions().periodic_compaction_seconds,
          seconds);
      ASSERT_EQ(
          versions->GetPeriodicCompactionPhaseParams(cfd->GetID()).anchor_time,
          anchor_time);
      ASSERT_EQ(cfd->current()
                    ->storage_info()
                    ->TEST_GetPeriodicCompactionPhaseParams()
                    .anchor_time,
                anchor_time);
    }
  };
  // Sets the options on both column families. The version builder of each
  // column family checks the consistency of files three times: the base
  // Version, then the new Version, still empty, at the start of
  // SaveTableFilesTo(), then the new Version with all its files in
  // SaveBlobFilesAndCheckTo(). Each kind of check runs for both column families
  // before the next kind starts. Fails check number `fail_check` (from 1), or
  // none if it is 0. Returns the number of checks in `*checks`.
  const auto set_options =
      [&](const std::unordered_map<std::string, std::string>& new_options,
          int fail_check, int* checks) {
        *checks = 0;
        SyncPoint::GetInstance()->SetCallBack(
            "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
              if (++*checks == fail_check) {
                *static_cast<Status*>(arg) = Status::Corruption("injected");
              }
            });
        SyncPoint::GetInstance()->EnableProcessing();
        const Status status = db_->SetOptions(handles_, new_options);
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        return status;
      };

  const uint64_t old_seconds =
      get_cfd(0)->GetLatestMutableCFOptions().periodic_compaction_seconds;
  const uint64_t old_anchor_time =
      versions->GetPeriodicCompactionPhaseParams(0).anchor_time;
  ASSERT_NE(old_seconds, 3600U);
  ASSERT_NO_FATAL_FAILURE(check_state(old_seconds, old_anchor_time));
  const std::unordered_map<std::string, std::string> no_op_options = {
      {"write_buffer_size", std::to_string(options.write_buffer_size)}};
  // The checks of the second column family in the two steps.
  constexpr int kTableFilesCheck = 4;
  constexpr int kBlobFilesCheck = 6;
  int bloom_before_level = 0;
  int checks = 0;
  for (const int fail_check : {kTableFilesCheck, kBlobFilesCheck}) {
    for (const bool sets_customizable : {false, true}) {
      SCOPED_TRACE("fail_check=" + std::to_string(fail_check) +
                   " sets_customizable=" + std::to_string(sets_customizable));
      std::unordered_map<std::string, std::string> new_options = {
          {"periodic_compaction_seconds", "3600"}};
      if (sets_customizable) {
        ++bloom_before_level;
        new_options["table_factory.filter_policy.bloom_before_level"] =
            std::to_string(bloom_before_level);
      }
      // A new anchor would differ from the old one.
      env_->MockSleepForSeconds(60);
      ASSERT_EQ(set_options(new_options, fail_check, &checks).code(),
                Status::Code::kCorruption);
      ASSERT_EQ(checks, fail_check);
      ASSERT_NO_FATAL_FAILURE(check_state(old_seconds, old_anchor_time));
      ASSERT_EQ(
          BloomBeforeLevel(dbfull()->GetOptions(handles_[0]).table_factory),
          std::to_string(bloom_before_level));
      ASSERT_EQ(SetOptionsWritesOptionsFile(handles_[0], no_op_options),
                sets_customizable);
      ASSERT_FALSE(SetOptionsWritesOptionsFile(handles_[0], no_op_options));
    }
  }

  // Without a failure, the same call publishes the options and a new anchor. It
  // runs all the checks, so the numbers above name the last check of each step.
  ASSERT_OK(set_options({{"periodic_compaction_seconds", "3600"}},
                        /*fail_check=*/0, &checks));
  ASSERT_EQ(checks, kBlobFilesCheck);
  const uint64_t new_anchor_time =
      versions->GetPeriodicCompactionPhaseParams(0).anchor_time;
  ASSERT_GT(new_anchor_time, old_anchor_time);
  ASSERT_NO_FATAL_FAILURE(check_state(3600, new_anchor_time));
}

namespace {
// A prefix extractor with one registered option, as an application could
// write. SetOptions() can set that option on the live object with the key
// "prefix_extractor.FieldPrefixExtractor.field".
class FieldPrefixExtractor : public SliceTransform {
 public:
  FieldPrefixExtractor() { RegisterOptions("field", &field_, &kTypeInfo); }
  static const char* kClassName() { return "FieldPrefixExtractor"; }
  const char* Name() const override { return kClassName(); }
  Slice Transform(const Slice& src) const override {
    return Slice(src.data(), 1);
  }
  bool InDomain(const Slice& src) const override { return !src.empty(); }
  int field() const { return field_; }

 private:
  int field_ = 0;
  static const std::unordered_map<std::string, OptionTypeInfo> kTypeInfo;
};
const std::unordered_map<std::string, OptionTypeInfo>
    FieldPrefixExtractor::kTypeInfo = {
        {"field",
         {0, OptionType::kInt, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}}};
}  // namespace

TEST_F(DBOptionsTest,
       SetOptionsFailureAfterCustomizableFieldChangeMarksOptionsFileStale) {
  // The same rule as in
  // SetOptionsFailureAfterInPlaceChangeMarksOptionsFileStale, for a field of a
  // custom prefix extractor that two column families share. Each round sets
  // the field on one column family and an invalid option on the other (see
  // RunFailedSetOptionsRounds()).
  Options options = CurrentOptions();
  options.create_if_missing = true;
  const auto prefix_extractor = std::make_shared<FieldPrefixExtractor>();
  options.prefix_extractor = prefix_extractor;
  CreateAndReopenWithCF({"cf1"}, options);
  ASSERT_EQ(handles_.size(), 2U);

  const auto round_value = [](size_t invalid) {
    return static_cast<int>(invalid) + 5;
  };
  int changed_rounds = 0;
  ASSERT_NO_FATAL_FAILURE(RunFailedSetOptionsRounds(
      [&](size_t invalid) {
        return std::unordered_map<std::string, std::string>{
            {"prefix_extractor.FieldPrefixExtractor.field",
             std::to_string(round_value(invalid))}};
      },
      [&](size_t invalid) {
        // The live object is still the one that the column families share.
        EXPECT_EQ(dbfull()->GetOptions(handles_[0]).prefix_extractor.get(),
                  prefix_extractor.get());
        return prefix_extractor->field() == round_value(invalid);
      },
      /*persisted=*/nullptr, &changed_rounds));
  ASSERT_GT(changed_rounds, 0);
}

namespace {
// A merge operator with one field that it registers as mutable, as an
// application could write. merge_operator is an option that SetOptions()
// cannot replace, but SetOptions() can set the mutable field on the live
// object with the key "merge_operator.field" or "merge_operator={field=<n>}".
class FieldMergeOperator : public MergeOperator {
 public:
  FieldMergeOperator() { RegisterOptions("field", &field_, &kTypeInfo); }
  static const char* kClassName() { return "FieldMergeOperator"; }
  const char* Name() const override { return kClassName(); }
  int field() const { return field_; }

 private:
  int field_ = 0;
  static const std::unordered_map<std::string, OptionTypeInfo> kTypeInfo;
};
const std::unordered_map<std::string, OptionTypeInfo>
    FieldMergeOperator::kTypeInfo = {
        {"field",
         {0, OptionType::kInt, OptionVerificationType::kNormal,
          OptionTypeFlags::kMutable}}};
}  // namespace

TEST_F(DBOptionsTest,
       SetOptionsFailureAfterMergeOperatorFieldChangeMarksOptionsFileStale) {
  // The same rule as in
  // SetOptionsFailureAfterInPlaceChangeMarksOptionsFileStale, for a mutable
  // field of a custom merge operator that two column families share. The test
  // tries two key forms, "merge_operator.field" and
  // "merge_operator={field=<n>}", in two rounds each. Each round sets the field
  // on one column family and an invalid option on the other (see
  // RunFailedSetOptionsRounds()).
  Options options = CurrentOptions();
  options.create_if_missing = true;
  const auto merge_operator = std::make_shared<FieldMergeOperator>();
  options.merge_operator = merge_operator;
  CreateAndReopenWithCF({"cf1"}, options);
  ASSERT_EQ(handles_.size(), 2U);

  int changed_rounds[2] = {0, 0};
  for (int form = 0; form < 2; ++form) {
    SCOPED_TRACE("form " + std::to_string(form));
    // Every round of both forms sets its own value.
    const auto round_value = [form](size_t invalid) {
      return form * 10 + static_cast<int>(invalid) + 5;
    };
    ASSERT_NO_FATAL_FAILURE(RunFailedSetOptionsRounds(
        [&](size_t invalid) {
          const std::string value = std::to_string(round_value(invalid));
          return form == 0
                     ? std::unordered_map<std::string,
                                          std::string>{{"merge_operator.field",
                                                        value}}
                     : std::unordered_map<std::string, std::string>{
                           {"merge_operator", "{field=" + value + "}"}};
        },
        [&](size_t invalid) {
          // The live object is still the one that the column families share.
          EXPECT_EQ(dbfull()->GetOptions(handles_[0]).merge_operator.get(),
                    merge_operator.get());
          return merge_operator->field() == round_value(invalid);
        },
        [&](size_t invalid) {
          // The type is not registered, so the test searches the file text.
          return LatestOptionsFileText().find(
                     "field=" + std::to_string(round_value(invalid))) !=
                 std::string::npos;
        },
        &changed_rounds[form]));
  }
  ASSERT_GT(changed_rounds[0], 0);
  ASSERT_GT(changed_rounds[1], 0);
}

namespace {
// A filter policy with one registered field, as an application could write.
// It uses a Bloom filter for the filter itself. When a block-based table
// factory with this policy is set through a whole-key value such as
// "block_based_table_factory={filter_policy.FieldFilterPolicy.field=<n>}",
// SetOptions() configures a clone of the factory, but the clone shares this
// policy, so the field changes on the live object.
class FieldFilterPolicy : public FilterPolicy {
 public:
  FieldFilterPolicy() : bloom_(NewBloomFilterPolicy(10)) {
    RegisterOptions("field", &field_, &kTypeInfo);
  }
  static const char* kClassName() { return "FieldFilterPolicy"; }
  const char* Name() const override { return kClassName(); }
  const char* CompatibilityName() const override {
    return bloom_->CompatibilityName();
  }
  FilterBitsBuilder* GetBuilderWithContext(
      const FilterBuildingContext& context) const override {
    return bloom_->GetBuilderWithContext(context);
  }
  FilterBitsReader* GetFilterBitsReader(const Slice& contents) const override {
    return bloom_->GetFilterBitsReader(contents);
  }
  int field() const { return field_; }

 private:
  std::unique_ptr<const FilterPolicy> bloom_;
  int field_ = 0;
  static const std::unordered_map<std::string, OptionTypeInfo> kTypeInfo;
};
const std::unordered_map<std::string, OptionTypeInfo>
    FieldFilterPolicy::kTypeInfo = {
        {"field",
         {0, OptionType::kInt, OptionVerificationType::kNormal,
          OptionTypeFlags::kMutable}}};
}  // namespace

TEST_F(DBOptionsTest,
       SetOptionsFailureAfterWholeKeyNestedFieldChangeMarksOptionsFileStale) {
  // The same rule as in
  // SetOptionsFailureAfterInPlaceChangeMarksOptionsFileStale, for the key
  // "block_based_table_factory", which sets the whole table factory. The call
  // configures a clone of the factory, but the clone shares the custom filter
  // policy of the two column families, so a field of that policy changes on
  // the live object. Each round sets the field on one column family and an
  // invalid option on the other (see RunFailedSetOptionsRounds()).
  Options options = CurrentOptions();
  options.create_if_missing = true;
  const auto filter_policy = std::make_shared<FieldFilterPolicy>();
  BlockBasedTableOptions table_options;
  table_options.filter_policy = filter_policy;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  CreateAndReopenWithCF({"cf1"}, options);
  ASSERT_EQ(handles_.size(), 2U);

  const auto round_value = [](size_t invalid) {
    return static_cast<int>(invalid) + 5;
  };
  int changed_rounds = 0;
  ASSERT_NO_FATAL_FAILURE(RunFailedSetOptionsRounds(
      [&](size_t invalid) {
        return std::unordered_map<std::string, std::string>{
            {"block_based_table_factory",
             "{filter_policy.FieldFilterPolicy.field=" +
                 std::to_string(round_value(invalid)) + "}"}};
      },
      [&](size_t invalid) {
        return filter_policy->field() == round_value(invalid);
      },
      [&](size_t invalid) {
        // The type is not registered, so the test searches the file text.
        return LatestOptionsFileText().find(
                   "field=" + std::to_string(round_value(invalid))) !=
               std::string::npos;
      },
      &changed_rounds));
  ASSERT_GT(changed_rounds, 0);
}

TEST_F(DBOptionsTest, SetOptionsMultipleColumnFamiliesCommitsOneOptionsFile) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.track_options_file_number_in_manifest = true;
  CreateAndReopenWithCF({"cf1", "cf2"}, options);
  ASSERT_EQ(handles_.size(), 3U);

  OptionsFileManifestState before;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &before));
  ASSERT_TRUE(before.has_committed_options_file_number);

  std::unordered_map<ColumnFamilyHandle*,
                     std::unordered_map<std::string, std::string>>
      options_map;
  options_map[handles_[1]] = {{"write_buffer_size", "1048576"}};
  options_map[handles_[2]] = {{"max_write_buffer_number", "5"}};
  ASSERT_OK(dbfull()->SetOptions(options_map));

  // One SetOptions call writes one OPTIONS file and commits its number once.
  OptionsFileManifestState after;
  ASSERT_OK(VersionSet::GetOptionsFileManifestState(
      dbname_, env_->GetFileSystem().get(), &after));
  ASSERT_TRUE(after.has_committed_options_file_number);
  ASSERT_GT(after.committed_options_file_number,
            before.committed_options_file_number);
  ASSERT_EQ(after.committed_options_file_number,
            dbfull()->GetVersionSet()->options_file_number());
  std::vector<std::string> children;
  ASSERT_OK(env_->GetChildren(dbname_, &children));
  int new_options_files = 0;
  for (const auto& child : children) {
    uint64_t number = 0;
    FileType type;
    if (ParseFileName(child, &number, &type) && type == kOptionsFile &&
        number > before.committed_options_file_number) {
      ++new_options_files;
    }
  }
  ASSERT_EQ(new_options_files, 1);

  // The committed OPTIONS file holds the new values of every column family.
  DBOptions loaded_db_options;
  std::vector<ColumnFamilyDescriptor> loaded_cfs;
  ConfigOptions config_options;
  config_options.env = env_;
  ASSERT_OK(LoadLatestOptions(config_options, dbname_, &loaded_db_options,
                              &loaded_cfs, nullptr));
  ASSERT_EQ(loaded_cfs.size(), 3U);
  for (const auto& cf : loaded_cfs) {
    if (cf.name == "cf1") {
      ASSERT_EQ(cf.options.write_buffer_size, 1048576U);
    } else if (cf.name == "cf2") {
      ASSERT_EQ(cf.options.max_write_buffer_number, 5);
    } else {
      ASSERT_EQ(cf.name, kDefaultColumnFamilyName);
      ASSERT_EQ(cf.options.write_buffer_size, options.write_buffer_size);
    }
  }
}

TEST_F(DBOptionsTest, SetOptionsSkipsUnchangedValues) {
  ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
  const std::unordered_map<std::string, std::string> opts = {
      {"periodic_compaction_seconds", "4800"},
      {"memtable_prefix_bloom_size_ratio", "0.1"},
      {"compaction_options_universal", "{min_merge_width=4}"}};
  ASSERT_TRUE(SetOptionsWritesOptionsFile(cfh, opts));
  ASSERT_FALSE(SetOptionsWritesOptionsFile(cfh, opts));

  // A request that does not parse changes nothing, so the next request that
  // changes nothing is still skipped.
  ASSERT_EQ(db_->SetOptions(cfh, {{"no_such_option", "1"}}).code(),
            Status::Code::kInvalidArgument);
  ASSERT_FALSE(SetOptionsWritesOptionsFile(cfh, opts));

  ASSERT_TRUE(SetOptionsWritesOptionsFile(
      cfh, {{"periodic_compaction_seconds", "9600"}}));
  ASSERT_EQ(db_->GetOptions(cfh).periodic_compaction_seconds, 9600);

  // A very small change to a double value is still a change.
  ASSERT_TRUE(SetOptionsWritesOptionsFile(
      cfh, {{"memtable_prefix_bloom_size_ratio", "0"}}));
  ASSERT_TRUE(SetOptionsWritesOptionsFile(
      cfh, {{"memtable_prefix_bloom_size_ratio", "0.0000001"}}));
}

TEST_F(DBOptionsTest, SetOptionsAlwaysAppliesTableFactoryFields) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(
      NewRibbonFilterPolicy(10, /*bloom_before_level=*/1));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  // SetOptions() changes this field in place on the live filter policy, so the
  // MutableCFOptions from before and after compare equal.
  const std::unordered_map<std::string, std::string> opts = {
      {"table_factory.filter_policy.bloom_before_level", "2"}};
  ASSERT_TRUE(SetOptionsWritesOptionsFile(db_->DefaultColumnFamily(), opts));
  ASSERT_TRUE(SetOptionsWritesOptionsFile(db_->DefaultColumnFamily(), opts));
}

TEST_F(DBOptionsTest, SetOptionsRewritesOptionsFileAfterWriteFailure) {
  auto fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = CurrentOptions();
  options.env = env.get();
  Reopen(options);

  const std::unordered_map<std::string, std::string> opts = {
      {"write_buffer_size", "1048576"}};
  ASSERT_EQ(
      FailOptionsFileWrites(fs.get(), [&]() { return db_->SetOptions(opts); })
          .code(),
      Status::Code::kIOError);
  ASSERT_EQ(db_->GetOptions().write_buffer_size, 1048576);

  // Only the OPTIONS file has the old value, so the same request is applied
  // again before it is skipped.
  ASSERT_TRUE(SetOptionsWritesOptionsFile(db_->DefaultColumnFamily(), opts));
  ASSERT_EQ(PersistedCFOptions(kDefaultColumnFamilyName).write_buffer_size,
            1048576);
  ASSERT_FALSE(SetOptionsWritesOptionsFile(db_->DefaultColumnFamily(), opts));
}

// FileSystem that fails one step of writing an OPTIONS file with an IOError.
// The steps are "open", "append", "fsync" and "close" of the temp file,
// "read back" (opening the temp file to verify it), "rename" of the temp file
// and "dir sync" (the directory sync for the new OPTIONS file). Separately, it
// can fail each delete of an OPTIONS temp file.
class OptionsFileFailFS : public FileSystemWrapper {
 public:
  explicit OptionsFileFailFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  const char* Name() const override { return "OptionsFileFailFS"; }

  void SetFailStep(const std::string& step) { fail_step_ = step; }
  void SetFailTempDelete(bool fail) { fail_temp_delete_ = fail; }

  IOStatus MaybeFail(const std::string& step) const {
    if (step == fail_step_) {
      return IOStatus::IOError("injected OPTIONS failure: " + step);
    }
    return IOStatus::OK();
  }

  IOStatus NewWritableFile(const std::string& fname,
                           const FileOptions& file_opts,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    if (!IsOptionsTempFile(fname)) {
      return target()->NewWritableFile(fname, file_opts, result, dbg);
    }
    IOStatus s = MaybeFail("open");
    if (s.ok()) {
      s = target()->NewWritableFile(fname, file_opts, result, dbg);
    }
    if (s.ok()) {
      result->reset(new FailFile(this, std::move(*result)));
    }
    return s;
  }

  IOStatus NewSequentialFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    if (IsOptionsTempFile(fname)) {
      IOStatus s = MaybeFail("read back");
      if (!s.ok()) {
        return s;
      }
    }
    return target()->NewSequentialFile(fname, file_opts, result, dbg);
  }

  IOStatus RenameFile(const std::string& src, const std::string& dst,
                      const IOOptions& options, IODebugContext* dbg) override {
    if (IsOptionsTempFile(src)) {
      IOStatus s = MaybeFail("rename");
      if (!s.ok()) {
        return s;
      }
    }
    return target()->RenameFile(src, dst, options, dbg);
  }

  IOStatus DeleteFile(const std::string& fname, const IOOptions& options,
                      IODebugContext* dbg) override {
    if (fail_temp_delete_ && IsOptionsTempFile(fname)) {
      return IOStatus::IOError("injected OPTIONS temp file delete failure");
    }
    return target()->DeleteFile(fname, options, dbg);
  }

  IOStatus NewDirectory(const std::string& name, const IOOptions& io_opts,
                        std::unique_ptr<FSDirectory>* result,
                        IODebugContext* dbg) override {
    IOStatus s = target()->NewDirectory(name, io_opts, result, dbg);
    if (s.ok()) {
      result->reset(new FailDirectory(this, std::move(*result)));
    }
    return s;
  }

 private:
  static bool IsOptionsTempFile(const std::string& fname) {
    return fname.find("/OPTIONS-") != std::string::npos &&
           Slice(fname).ends_with(".dbtmp");
  }

  class FailFile : public FSWritableFileOwnerWrapper {
   public:
    FailFile(const OptionsFileFailFS* fs, std::unique_ptr<FSWritableFile>&& f)
        : FSWritableFileOwnerWrapper(std::move(f)), fs_(fs) {}
    using FSWritableFileOwnerWrapper::Append;
    IOStatus Append(const Slice& data, const IOOptions& options,
                    IODebugContext* dbg) override {
      IOStatus s = fs_->MaybeFail("append");
      if (!s.ok()) {
        return s;
      }
      return target()->Append(data, options, dbg);
    }
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = fs_->MaybeFail("fsync");
      if (!s.ok()) {
        return s;
      }
      return target()->Fsync(options, dbg);
    }
    IOStatus Close(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = fs_->MaybeFail("close");
      if (!s.ok()) {
        return s;
      }
      return target()->Close(options, dbg);
    }

   private:
    const OptionsFileFailFS* fs_;
  };

  class FailDirectory : public FSDirectoryWrapper {
   public:
    FailDirectory(const OptionsFileFailFS* fs, std::unique_ptr<FSDirectory>&& d)
        : FSDirectoryWrapper(std::move(d)), fs_(fs) {}
    IOStatus FsyncWithDirOptions(
        const IOOptions& options, IODebugContext* dbg,
        const DirFsyncOptions& dir_fsync_options) override {
      if (dir_fsync_options.renamed_new_name.find("/OPTIONS-") !=
          std::string::npos) {
        IOStatus s = fs_->MaybeFail("dir sync");
        if (!s.ok()) {
          return s;
        }
      }
      return FSDirectoryWrapper::FsyncWithDirOptions(options, dbg,
                                                     dir_fsync_options);
    }

   private:
    const OptionsFileFailFS* fs_;
  };

  std::string fail_step_;
  bool fail_temp_delete_ = false;
};

// A failure at any step of an OPTIONS file write fails SetOptions() and leaves
// no temp file. A failure before the rename keeps the previous OPTIONS file as
// the latest one. A directory sync failure comes after the rename, so the new
// OPTIONS file exists. The next SetOptions() writes a new OPTIONS file.
TEST_F(DBOptionsTest, OptionsFileWriteFailureAtEachStep) {
  auto fs = std::make_shared<OptionsFileFailFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = CurrentOptions();
  options.env = env.get();
  Reopen(options);

  struct Case {
    std::string step;
    bool renamed;
  };
  const std::vector<Case> cases = {
      {"open", false},    {"append", false},    {"fsync", false},
      {"close", false},   {"read back", false}, {"rename", false},
      {"dir sync", true},
  };
  // Start at 1 MB and add 1 KB before each SetOptions() call, so that every
  // call changes the value and must write a new OPTIONS file.
  size_t write_buffer_size = 1 << 20;
  for (const Case& c : cases) {
    SCOPED_TRACE(c.step);
    const std::string file_before = LatestOptionsFileName();
    write_buffer_size += 1024;
    const std::unordered_map<std::string, std::string> opts = {
        {"write_buffer_size", std::to_string(write_buffer_size)}};
    fs->SetFailStep(c.step);
    const Status s = db_->SetOptions(opts);
    fs->SetFailStep("");
    ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();

    ASSERT_EQ(c.renamed, LatestOptionsFileName() != file_before);
    std::vector<std::string> children;
    ASSERT_OK(env_->GetChildren(dbname_, &children));
    for (const std::string& child : children) {
      ASSERT_FALSE(Slice(child).ends_with(".dbtmp")) << child;
    }

    write_buffer_size += 1024;
    ASSERT_TRUE(SetOptionsWritesOptionsFile(
        db_->DefaultColumnFamily(),
        {{"write_buffer_size", std::to_string(write_buffer_size)}}));
    ASSERT_EQ(PersistedCFOptions(kDefaultColumnFamilyName).write_buffer_size,
              write_buffer_size);
  }
}

// When an OPTIONS write fails and the delete of its temp file fails too, the
// DB logs a warning to its info log, because the obsolete file cleanup does
// not remove an OPTIONS temp file.
TEST_F(DBOptionsTest, OptionsTempFileDeleteFailureIsLogged) {
  auto fs = std::make_shared<OptionsFileFailFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  auto logger = std::make_shared<test::MessageCollectingLogger>();
  Options options = CurrentOptions();
  options.env = env.get();
  options.info_log = logger;
  Reopen(options);

  fs->SetFailStep("close");
  fs->SetFailTempDelete(true);
  const Status s = db_->SetOptions({{"write_buffer_size", "2097152"}});
  fs->SetFailStep("");
  fs->SetFailTempDelete(false);
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  ASSERT_EQ(1, logger->CountMessagesWith("Unable to delete temp file"));

  // Remove the temp file that the failed delete left.
  std::vector<std::string> children;
  ASSERT_OK(env_->GetChildren(dbname_, &children));
  int temp_files = 0;
  for (const std::string& child : children) {
    if (Slice(child).ends_with(".dbtmp")) {
      ++temp_files;
      ASSERT_OK(env_->DeleteFile(dbname_ + "/" + child));
    }
  }
  ASSERT_EQ(1, temp_files);
}

TEST_F(DBOptionsTest, SetDBOptionsRewritesStaleOptionsFile) {
  auto fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = CurrentOptions();
  options.env = env.get();
  // SetDBOptions() changes a bytes_per_sync of 0 to 1MB. Start with 1MB, so a
  // request with the current values changes nothing.
  options.bytes_per_sync = 1024 * 1024;
  Reopen(options);

  const std::unordered_map<std::string, std::string> db_opts = {
      {"max_background_jobs",
       std::to_string(db_->GetDBOptions().max_background_jobs)}};
  ASSERT_FALSE(WritesOptionsFile([&]() { return db_->SetDBOptions(db_opts); }));

  const std::unordered_map<std::string, std::string> cf_opts = {
      {"write_buffer_size", "1048576"}};
  ASSERT_EQ(FailOptionsFileWrites(fs.get(),
                                  [&]() { return db_->SetOptions(cf_opts); })
                .code(),
            Status::Code::kIOError);

  // The same SetDBOptions() request now writes the stale OPTIONS file again,
  // and then it is skipped.
  ASSERT_TRUE(WritesOptionsFile([&]() { return db_->SetDBOptions(db_opts); }));
  ASSERT_EQ(PersistedCFOptions(kDefaultColumnFamilyName).write_buffer_size,
            1048576);
  ASSERT_FALSE(WritesOptionsFile([&]() { return db_->SetDBOptions(db_opts); }));

  // The OPTIONS file is up to date, so SetOptions() skips the same request.
  ASSERT_FALSE(
      SetOptionsWritesOptionsFile(db_->DefaultColumnFamily(), cf_opts));
}

TEST_F(DBOptionsTest, SetOptionsFailureLeavesNoIncompleteUpdate) {
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"one", "two"}, options);

  // One valid and one invalid map. SetOptions() validates every map before it
  // changes any column family, so the valid map must not be applied either.
  std::unordered_map<ColumnFamilyHandle*,
                     std::unordered_map<std::string, std::string>>
      opts_map = {{handles_[1], {}}, {handles_[2], {}}};
  auto it = opts_map.begin();
  ColumnFamilyHandle* const changed_cfh = it->first;
  it->second = {{"preserve_internal_time_seconds", "3600"}};
  (++it)->second = {{"no_such_option", "1"}};
  ASSERT_EQ(db_->SetOptions(opts_map).code(), Status::Code::kInvalidArgument);

  // The options, the SuperVersion, the OPTIONS file and the seqno-to-time
  // worker all keep the old state.
  ColumnFamilyData* const changed_cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(changed_cfh)->cfd();
  ASSERT_EQ(db_->GetOptions(changed_cfh).preserve_internal_time_seconds, 0);
  {
    InstrumentedMutexLock l(dbfull()->mutex());
    ASSERT_EQ(changed_cfd->GetCurrentMutableCFOptions()
                  .preserve_internal_time_seconds,
              0);
  }
  ASSERT_EQ(
      PersistedCFOptions(changed_cfh->GetName()).preserve_internal_time_seconds,
      0);
  const PeriodicTaskScheduler& scheduler =
      dbfull()->TEST_GetPeriodicTaskScheduler();
  ASSERT_FALSE(scheduler.TEST_HasTask(PeriodicTaskType::kRecordSeqnoTime));

  // The failed call changed no column family, no OPTIONS file and no
  // seqno-to-time worker, so a request that changes nothing is skipped.
  ASSERT_FALSE(SetOptionsWritesOptionsFile(
      handles_[0],
      {{"write_buffer_size", std::to_string(options.write_buffer_size)}}));

  // The valid map on its own is applied in full. The same request again is then
  // skipped.
  const std::unordered_map<std::string, std::string> opts = {
      {"preserve_internal_time_seconds", "3600"}};
  ASSERT_TRUE(SetOptionsWritesOptionsFile(changed_cfh, opts));
  {
    InstrumentedMutexLock l(dbfull()->mutex());
    ASSERT_EQ(changed_cfd->GetCurrentMutableCFOptions()
                  .preserve_internal_time_seconds,
              3600);
  }
  ASSERT_EQ(
      PersistedCFOptions(changed_cfh->GetName()).preserve_internal_time_seconds,
      3600);
  ASSERT_TRUE(scheduler.TEST_HasTask(PeriodicTaskType::kRecordSeqnoTime));
  ASSERT_FALSE(SetOptionsWritesOptionsFile(changed_cfh, opts));
}

TEST_F(DBOptionsTest, SetOptionsReportsDroppedColumnFamily) {
  Options options = CurrentOptions();
  CreateColumnFamilies({"one"}, options);
  ASSERT_OK(db_->DropColumnFamily(handles_[0]));

  // A request that changes nothing still fails on a dropped column family.
  ASSERT_EQ(db_->SetOptions(handles_[0],
                            {{"write_buffer_size",
                              std::to_string(options.write_buffer_size)}})
                .code(),
            Status::Code::kColumnFamilyDropped);
}

TEST_F(DBOptionsTest, SetOptionsRewritesSnapshotAfterPartialTrackedBatch) {
  auto fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = CurrentOptions();
  options.env = env.get();
  options.track_options_file_number_in_manifest = true;
  Reopen(options);
  ColumnFamilyHandle* const default_cfh = db_->DefaultColumnFamily();
  const std::unordered_map<std::string, std::string> opts = {
      {"write_buffer_size",
       std::to_string(db_->GetOptions().write_buffer_size)}};

  // The first create commits a snapshot that lists both new column families,
  // and then the second create fails.
  std::vector<ColumnFamilyHandle*> created;
  ASSERT_NOK(FailSecondManifestWrite(fs.get(), [&]() {
    return db_->CreateColumnFamilies(ColumnFamilyOptions(), {"one", "two"},
                                     &created);
  }));
  handles_.insert(handles_.end(), created.begin(), created.end());
  ASSERT_EQ(created.size(), 1U);
  ASSERT_EQ(PersistedCFNames(),
            (std::vector<std::string>{kDefaultColumnFamilyName, "one", "two"}));

  // So a request that changes no option writes a current snapshot, and then
  // the same request is skipped.
  ASSERT_TRUE(SetOptionsWritesOptionsFile(default_cfh, opts));
  ASSERT_EQ(PersistedCFNames(),
            (std::vector<std::string>{kDefaultColumnFamilyName, "one"}));
  ASSERT_FALSE(SetOptionsWritesOptionsFile(default_cfh, opts));

  // Only the last drop of a batch commits the new snapshot. Here the second
  // drop fails, so the committed snapshot still lists the dropped column
  // family.
  ColumnFamilyHandle* two = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(), "two", &two));
  handles_.push_back(two);
  ASSERT_NOK(FailSecondManifestWrite(
      fs.get(), [&]() { return db_->DropColumnFamilies({created[0], two}); }));
  ASSERT_EQ(PersistedCFNames(),
            (std::vector<std::string>{kDefaultColumnFamilyName, "one", "two"}));

  ASSERT_TRUE(SetOptionsWritesOptionsFile(default_cfh, opts));
  ASSERT_EQ(PersistedCFNames(),
            (std::vector<std::string>{kDefaultColumnFamilyName, "two"}));
  ASSERT_FALSE(SetOptionsWritesOptionsFile(default_cfh, opts));
}

TEST_F(DBOptionsTest, TrackedColumnFamilyChangeCommitsCurrentSnapshot) {
  auto fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the DB before env is destroyed, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = CurrentOptions();
  options.env = env.get();
  options.track_options_file_number_in_manifest = true;
  Reopen(options);
  ColumnFamilyHandle* const default_cfh = db_->DefaultColumnFamily();

  // After a failed OPTIONS file write, each tracked column family change
  // commits a snapshot of the options in effect. So the request that failed is
  // then skipped.
  std::vector<ColumnFamilyHandle*> created;
  const std::vector<std::pair<size_t, std::function<Status()>>> changes = {
      {1048576,
       [&]() {
         const Status s = db_->CreateColumnFamilies(ColumnFamilyOptions(),
                                                    {"one", "two"}, &created);
         handles_.insert(handles_.end(), created.begin(), created.end());
         return s;
       }},
      {2097152, [&]() { return db_->DropColumnFamily(created[0]); }},
      {3145728, [&]() { return db_->DropColumnFamilies({created[1]}); }},
  };
  for (const auto& [write_buffer_size, change] : changes) {
    SCOPED_TRACE("write_buffer_size=" + std::to_string(write_buffer_size));
    const std::unordered_map<std::string, std::string> opts = {
        {"write_buffer_size", std::to_string(write_buffer_size)}};
    ASSERT_EQ(
        FailOptionsFileWrites(fs.get(), [&]() { return db_->SetOptions(opts); })
            .code(),
        Status::Code::kIOError);
    ASSERT_OK(change());
    ASSERT_EQ(PersistedCFOptions(kDefaultColumnFamilyName).write_buffer_size,
              write_buffer_size);
    ASSERT_FALSE(SetOptionsWritesOptionsFile(default_cfh, opts));
  }
}

TEST_F(DBOptionsTest, ReadIoExecutorThreadsNotSavedInOptionsFile) {
  // A positive value also checks that the OPTIONS file written at open still
  // verifies against the options that opened the DB.
  Options options = CurrentOptions();
  options.read_io_executor_threads = 1;
  Reopen(options);

  std::string contents;
  ASSERT_OK(ReadFileToString(env_, dbname_ + "/" + LatestOptionsFileName(),
                             &contents));
  ASSERT_EQ(contents.find("read_io_executor_threads"), std::string::npos);

  ConfigOptions config_options;
  config_options.env = env_;
  DBOptions loaded;
  std::vector<ColumnFamilyDescriptor> cf_descs;
  ASSERT_OK(LoadLatestOptions(config_options, dbname_, &loaded, &cf_descs));
  ASSERT_EQ(loaded.read_io_executor_threads,
            DBOptions().read_io_executor_threads);
}

// An OPTIONS write that fails after the rename (here, in the directory open
// that follows it) leaves the new OPTIONS file on disk, but the current
// OPTIONS file (VersionSet::options_file_number()) does not change. The test
// makes three such failures. Two failures put the current file below the two
// highest OPTIONS numbers. The third failure also puts one failed file below
// them, so the test checks that the purge still deletes it. A full-scan purge
// must keep the current file, so that GetLiveFilesStorageInfo() and a
// checkpoint can read it. Both values of track_options_file_number_in_manifest
// are checked.
TEST_F(DBOptionsTest, PurgeKeepsCurrentOptionsFileAfterFailedWrites) {
  class FailNewDirectoryFS : public FileSystemWrapper {
   public:
    explicit FailNewDirectoryFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}
    static const char* kClassName() { return "FailNewDirectoryFS"; }
    const char* Name() const override { return kClassName(); }
    IOStatus NewDirectory(const std::string& name, const IOOptions& io_opts,
                          std::unique_ptr<FSDirectory>* result,
                          IODebugContext* dbg) override {
      if (fail_next.exchange(false)) {
        return IOStatus::IOError("injected directory open error");
      }
      return target()->NewDirectory(name, io_opts, result, dbg);
    }
    std::atomic<bool> fail_next{false};
  };

  // Create fs and env once, before the loop. DBTestBase keeps a copy of the
  // last options, and DestroyAndReopen() in the second pass destroys the DB
  // with that copy. So the env of the first pass must still be alive then.
  auto fs = std::make_shared<FailNewDirectoryFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  for (const bool track : {false, true}) {
    SCOPED_TRACE("track_options_file_number_in_manifest=" +
                 std::to_string(track));
    // Close the DB before env is destroyed, also when an assertion fails.
    Defer close_db([this]() { Close(); });
    Options options = CurrentOptions();
    options.env = env.get();
    options.track_options_file_number_in_manifest = track;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Flush());

    auto options_files_on_disk = [&]() {
      std::vector<std::string> children;
      EXPECT_OK(env_->GetChildren(dbname_, &children));
      std::vector<uint64_t> numbers;
      for (const auto& child : children) {
        uint64_t number = 0;
        FileType type;
        if (ParseFileName(child, &number, &type) && type == kOptionsFile) {
          numbers.push_back(number);
        }
      }
      std::sort(numbers.begin(), numbers.end());
      return numbers;
    };
    // Returns the OPTIONS file that GetLiveFilesStorageInfo() reports.
    auto live_options_file = [&](std::string* name) {
      std::vector<LiveFileStorageInfo> live_files;
      Status s = db_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(),
                                              &live_files);
      for (const auto& info : live_files) {
        if (info.file_type == kOptionsFile) {
          *name = info.relative_filename;
        }
      }
      return s;
    };
    std::string current_name;
    ASSERT_OK(live_options_file(&current_name));
    uint64_t current = 0;
    FileType type;
    ASSERT_TRUE(ParseFileName(current_name, &current, &type));
    ASSERT_EQ(type, kOptionsFile);

    // Fail the directory open in RenameTempFileToOptionsFile(), which runs
    // after the rename.
    SyncPoint::GetInstance()->SetCallBack("DBImpl::WriteOptionsFile:1",
                                          [&](void*) { fs->fail_next = true; });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 3; ++i) {
      ASSERT_EQ(
          db_->SetOptions({{"max_write_buffer_number", std::to_string(5 + i)}})
              .code(),
          Status::Code::kIOError);
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The three failed writes are the three highest OPTIONS files on disk.
    // Read the list now, before the purge below. GetLiveFilesStorageInfo()
    // cannot be used to list the files, because it also ends with a full-scan
    // purge.
    const std::vector<uint64_t> before_purge = options_files_on_disk();
    ASSERT_GE(before_purge.size(), 4U);
    const size_t n = before_purge.size();
    ASSERT_GT(before_purge[n - 3], current);

    // EnableFileDeletions() runs a full-scan purge. It keeps the two highest
    // OPTIONS files and the current one, and deletes the others, including the
    // lowest failed write.
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(db_->EnableFileDeletions());
    ASSERT_EQ(options_files_on_disk(),
              (std::vector<uint64_t>{current, before_purge[n - 2],
                                     before_purge[n - 1]}));

    // GetLiveFilesStorageInfo() still reports the same current OPTIONS file.
    std::string name;
    ASSERT_OK(live_options_file(&name));
    ASSERT_EQ(name, current_name);

    Checkpoint* checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
    std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
    const std::string checkpoint_dir = dbname_ + "_checkpoint";
    ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
    ASSERT_OK(DestroyDB(checkpoint_dir, options));
  }
}

// Confirms the default value and serialization/parse round-trip of the new
// option. No DB open required; exercises only the options-metadata layer.
TEST_F(DBOptionsTest, UseDirectIoForCompactionReadsRoundTrip) {
  // Default value must remain false to preserve existing semantics.
  ASSERT_FALSE(DBOptions().use_direct_io_for_compaction_reads);

  DBOptions parsed;
  ConfigOptions config_options;
  ASSERT_OK(GetDBOptionsFromString(config_options, DBOptions(),
                                   "use_direct_io_for_compaction_reads=true",
                                   &parsed));
  ASSERT_TRUE(parsed.use_direct_io_for_compaction_reads);
  ASSERT_OK(GetDBOptionsFromString(config_options, DBOptions(),
                                   "use_direct_io_for_compaction_reads=false",
                                   &parsed));
  ASSERT_FALSE(parsed.use_direct_io_for_compaction_reads);
}

// Validates that Open rejects the documented incompatible combination.
TEST_F(DBOptionsTest, UseDirectIoForCompactionReadsValidation) {
  // mmap_reads + use_direct_io_for_compaction_reads is rejected at Open
  // time, the same way mmap_reads + use_direct_reads has always been
  // rejected.
  Options bad_options = CurrentOptions();
  bad_options.create_if_missing = true;
  bad_options.allow_mmap_reads = true;
  bad_options.use_direct_io_for_compaction_reads = true;
  Status bad_status = TryReopen(bad_options);
  ASSERT_TRUE(bad_status.IsNotSupported()) << bad_status.ToString();
}

// Confirms the option is plumbed all the way to the live DB's options API:
// after opening with the flag set, GetDBOptions() reports it back. Only runs
// when the environment supports direct I/O.
TEST_F(DBOptionsTest, UseDirectIoForCompactionReadsLiveReopen) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.use_direct_io_for_compaction_reads = true;
  // Use a buffered user-read setup so the new flag is the one doing the work.
  options.use_direct_reads = false;
  options.use_direct_io_for_flush_and_compaction = false;
  Status s = TryReopen(options);
  if (s.IsNotSupported() || s.IsInvalidArgument()) {
    ROCKSDB_GTEST_BYPASS(
        "Direct I/O not supported in this test environment; live reopen "
        "cannot be exercised.");
    return;
  }
  ASSERT_OK(s);
  ASSERT_TRUE(dbfull()->GetDBOptions().use_direct_io_for_compaction_reads);
  Close();
}

TEST_F(DBOptionsTest, UseDirectIoForCompactionReadsUnsupportedFileSystem) {
  auto fs = std::make_shared<MockFileSystem>(Env::Default()->GetSystemClock(),
                                             /*supports_direct_io=*/false);
  std::unique_ptr<Env> mock_env = NewCompositeEnv(fs);

  Options options = CurrentOptions();
  options.env = mock_env.get();
  options.create_if_missing = true;
  options.use_direct_reads = false;
  options.use_direct_io_for_flush_and_compaction = false;
  options.use_direct_io_for_compaction_reads = true;

  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_NE(s.ToString().find("Direct I/O is not supported"), std::string::npos)
      << s.ToString();
}

TEST_F(
    DBOptionsTest,
    UseDirectIoForCompactionReadsSetDBOptionsKeepsVerificationReadsBuffered) {
  auto fs = std::make_shared<MockFileSystem>(Env::Default()->GetSystemClock(),
                                             /*supports_direct_io=*/true);
  std::unique_ptr<Env> mock_env = NewCompositeEnv(fs);

  Options options = CurrentOptions();
  options.env = mock_env.get();
  options.create_if_missing = true;
  options.use_direct_reads = false;
  options.use_direct_io_for_flush_and_compaction = false;
  options.use_direct_io_for_compaction_reads = true;

  ASSERT_OK(TryReopen(options));

  bool observed = false;
  FileOptions observed_file_options;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SetDBOptions:FileOptionsForCompaction", [&](void* arg) {
        observed = true;
        observed_file_options = *static_cast<FileOptions*>(arg);
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(dbfull()->SetDBOptions({{"bytes_per_sync", "1024"}}));
  ASSERT_TRUE(observed);
  ASSERT_FALSE(observed_file_options.use_direct_reads);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  Close();
}

// Exercises the FileSystem::OptimizeForCompactionTableRead and
// OptimizeForBlobFileRead helpers directly, asserting that the compaction-only
// flag does not affect shared FileSystem hooks.
TEST_F(DBOptionsTest, OptimizeForCompactionTableReadUsesGlobalDirectReadsOnly) {
  FileOptions in_opts;
  in_opts.use_direct_reads = false;

  {
    Options check_options;
    check_options.use_direct_reads = false;
    check_options.use_direct_io_for_compaction_reads = true;
    check_options.use_direct_io_for_flush_and_compaction = false;
    ImmutableDBOptions immutable(check_options);
    FileOptions sst_read =
        env_->GetFileSystem()->OptimizeForCompactionTableRead(in_opts,
                                                              immutable);
    FileOptions blob_read =
        env_->GetFileSystem()->OptimizeForBlobFileRead(in_opts, immutable);
    EXPECT_FALSE(sst_read.use_direct_reads);
    EXPECT_FALSE(blob_read.use_direct_reads);
    EXPECT_FALSE(sst_read.use_direct_writes);
  }

  {
    Options off_options;
    off_options.use_direct_reads = false;
    off_options.use_direct_io_for_compaction_reads = false;
    off_options.use_direct_io_for_flush_and_compaction = false;
    ImmutableDBOptions immutable_off(off_options);
    FileOptions sst_read_off =
        env_->GetFileSystem()->OptimizeForCompactionTableRead(in_opts,
                                                              immutable_off);
    EXPECT_FALSE(sst_read_off.use_direct_reads);
  }

  {
    Options global_on_options;
    global_on_options.use_direct_reads = true;
    global_on_options.use_direct_io_for_compaction_reads = false;
    global_on_options.use_direct_io_for_flush_and_compaction = false;
    ImmutableDBOptions immutable_global(global_on_options);
    FileOptions sst_read_global =
        env_->GetFileSystem()->OptimizeForCompactionTableRead(in_opts,
                                                              immutable_global);
    EXPECT_TRUE(sst_read_global.use_direct_reads);
  }

  {
    Options both_on;
    both_on.use_direct_reads = true;
    both_on.use_direct_io_for_compaction_reads = true;
    both_on.use_direct_io_for_flush_and_compaction = false;
    ImmutableDBOptions immutable_both(both_on);
    FileOptions sst_read_both =
        env_->GetFileSystem()->OptimizeForCompactionTableRead(in_opts,
                                                              immutable_both);
    EXPECT_TRUE(sst_read_both.use_direct_reads);
  }
}

// min_tombstones_for_range_conversion accepts 0 (off) and values of at least
// 2. A value of 1 is rejected at DB open and by SetOptions(), because a run of
// one point tombstone gains nothing from a conversion.
TEST_F(DBOptionsTest, MinTombstonesForRangeConversionValidation) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.min_tombstones_for_range_conversion = 1;
  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();

  for (uint32_t threshold : {0u, 2u}) {
    SCOPED_TRACE("open with threshold " + std::to_string(threshold));
    options.min_tombstones_for_range_conversion = threshold;
    ASSERT_OK(TryReopen(options));
  }

  s = dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "1"}});
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(dbfull()->GetOptions().min_tombstones_for_range_conversion, 2u);
  ASSERT_OK(
      dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ASSERT_EQ(dbfull()->GetOptions().min_tombstones_for_range_conversion, 0u);
  ASSERT_OK(
      dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "2"}}));
  ASSERT_EQ(dbfull()->GetOptions().min_tombstones_for_range_conversion, 2u);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
