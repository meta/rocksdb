//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cache/cache_helpers.h"
#include "cache/compressed_secondary_cache.h"
#include "db/blob/blob_constants.h"
#include "db/blob/blob_file_cache.h"
#include "db/blob/blob_file_partition_manager.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/blob/blob_log_sequential_reader.h"
#include "db/blob/blob_reference_census.h"
#include "db/blob/blob_reference_metadata.h"
#include "db/blob/blob_relocation_gc.h"
#include "db/blob/blob_relocation_manifest.h"
#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/db_with_timestamp_test_util.h"
#include "db/dbformat.h"
#include "db/log_writer.h"
#include "db/manifest_ops.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/wide/wide_column_serialization.h"
#include "db/write_batch_internal.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
#include "file/random_access_file_reader.h"
#include "file/writable_file_writer.h"
#include "options/cf_options.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/cache.h"
#include "rocksdb/compaction_filter.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/experimental.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#include "rocksdb/iterator.h"
#include "rocksdb/lazy_wide_columns.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/sst_partitioner.h"
#include "rocksdb/status.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/trace_reader_writer.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/options_util.h"
#include "rocksdb/wide_columns.h"
#include "rocksdb/write_batch.h"
#include "table/adaptive/adaptive_table_factory.h"
#include "table/block_based/block_based_table_builder.h"
#include "table/block_based/block_based_table_factory.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/format.h"
#include "table/meta_blocks.h"
#include "table/multiget_context.h"
#include "table/sst_file_dumper.h"
#include "table/table_builder.h"
#include "table/table_properties_internal.h"
#include "table/table_reader.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "trace_replay/block_cache_tracer.h"
#include "trace_replay/io_tracer.h"
#include "util/cast_util.h"
#include "util/defer.h"
#include "util/random.h"
#include "util/thread_guard.h"
#include "utilities/fault_injection_env.h"
#include "utilities/merge_operators.h"
namespace ROCKSDB_NAMESPACE {

namespace {

// The longest time a census test waits for a background event, such as a
// census job run or an apply after an install. The event normally comes within
// milliseconds, and each wait returns as soon as it comes, so only a
// regression waits this long. The limit is long (5 minutes) so that a slow or
// overloaded CI machine does not make a test flaky, as the repo CLAUDE.md asks.
constexpr std::chrono::minutes kCensusTestWaitTimeout{5};

struct RelocationTestRecord {
  uint64_t origin_file_number;
  uint64_t original_value_offset;
  Slice stored_payload;
  CompressionType compression;
};

void WriteRelocationFileForDBTest(
    const ImmutableOptions& immutable_options,
    const MutableCFOptions& mutable_cf_options,
    const BlockBasedTableOptions& table_options, uint32_t column_family_id,
    uint64_t blob_file_number, const std::vector<RelocationTestRecord>& records,
    BlobRelocationFileMetadata* metadata, uint64_t* file_size) {
  assert(metadata != nullptr);
  assert(file_size != nullptr);
  const std::string file_path =
      BlobFileName(immutable_options.cf_paths.front().path, blob_file_number);
  std::unique_ptr<FSWritableFile> file;
  ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                  &file, /*dbg=*/nullptr));
  std::unique_ptr<WritableFileWriter> writer =
      std::make_unique<WritableFileWriter>(
          std::move(file), file_path, FileOptions(), immutable_options.clock);

  const InternalKeyComparator comparator(BytewiseComparator());
  std::unique_ptr<BlockBasedTableBuilder> builder;
  BlobRelocationTableFileInfo file_info;
  file_info.column_family_id = column_family_id;
  file_info.column_family_name = kDefaultColumnFamilyName;
  file_info.db_id = "test-db";
  file_info.db_session_id = "test-session";
  file_info.file_number = blob_file_number;
  ASSERT_OK(NewBlobRelocationTableBuilder(
      immutable_options, mutable_cf_options, table_options, ReadOptions(),
      WriteOptions(), comparator, file_info, writer.get(), &builder));
  for (const RelocationTestRecord& record : records) {
    ASSERT_OK(builder->AddBlobRelocation(
        record.origin_file_number, record.original_value_offset,
        record.stored_payload, record.compression,
        /*record_checksum=*/nullptr));
  }
  // List each origin file as a served file of the relocation file: an old file
  // number that a route may send to this file.
  for (const RelocationTestRecord& record : records) {
    ASSERT_OK(builder->AddBlobRelocationServedFile(record.origin_file_number));
  }
  ASSERT_OK(builder->Finish());
  ASSERT_OK(builder->GetBlobRelocationFileMetadata(metadata));
  ASSERT_OK(writer->Close(IOOptions(), /*dbg=*/nullptr));
  ASSERT_OK(immutable_options.fs->GetFileSize(file_path, IOOptions(), file_size,
                                              /*dbg=*/nullptr));
}

}  // namespace

class DBBlobBasicTest : public DBTestBase {
 protected:
  DBBlobBasicTest()
      : DBTestBase("db_blob_basic_test", /* env_do_fsync */ false) {}

  static uint64_t PhysicalBlobSize(const ColumnFamilyMetaData& metadata) {
    uint64_t size = 0;
    for (const BlobMetaData& blob : metadata.blob_files) {
      size += blob.blob_file_size;
    }
    return size;
  }

  static uint64_t SstSize(const ColumnFamilyMetaData& metadata) {
    uint64_t size = 0;
    for (const LevelMetaData& level : metadata.levels) {
      for (const SstFileMetaData& file : level.files) {
        size += file.size;
      }
    }
    return size;
  }

  Options MissingBlobRepairOptions() {
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.min_blob_size = 0;
    options.enable_blob_garbage_collection = false;
    options.disable_auto_compactions = true;
    options.num_levels = 3;
    options.level_compaction_dynamic_level_bytes = false;
    return options;
  }

  // Blob indirection is on. Indirect blob GC stays off, because blob GC and
  // auto compaction are disabled. EnableIndirectBlobGC() turns both on.
  Options IndirectBlobGCOptions() {
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = false;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.env->SetBackgroundThreads(2, Env::Priority::LOW);
    return options;
  }

  // WriteIndirectBlobGCCandidate() writes kIndirectBlobGCKeyCount (4) keys with
  // 4 KB values into one blob file, deletes all but the last `live_keys` of
  // them and compacts. It returns the blob file number.
  static constexpr size_t kIndirectBlobGCKeyCount = 4;
  static std::string IndirectBlobGCKey(size_t i) {
    return "key" + std::to_string(i);
  }
  static std::string IndirectBlobGCValue(size_t i) {
    return std::string(4096, static_cast<char>('a' + i));
  }
  uint64_t WriteIndirectBlobGCCandidate(size_t live_keys) {
    for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
      EXPECT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
    }
    EXPECT_OK(Flush());
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const uint64_t file_number = cfd->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
    for (size_t i = 0; i + live_keys < kIndirectBlobGCKeyCount; ++i) {
      EXPECT_OK(Delete(IndirectBlobGCKey(i)));
    }
    EXPECT_OK(Flush());
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    EXPECT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    return file_number;
  }

  void EnableIndirectBlobGC() {
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    for (int round = 0; round < 3; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
    }
  }

  std::set<uint64_t> BlobFilesOnDisk() {
    std::vector<std::string> files;
    EXPECT_OK(env_->GetChildren(dbname_, &files));
    std::set<uint64_t> result;
    for (const std::string& name : files) {
      uint64_t number = 0;
      FileType type;
      if (ParseFileName(name, &number, /*info_log_name_prefix=*/"", &type) &&
          type == kBlobFile) {
        result.insert(number);
      }
    }
    return result;
  }

  uint64_t RouteTarget(uint64_t file_number) {
    return dbfull()
        ->GetVersionSet()
        ->GetColumnFamilySet()
        ->GetDefault()
        ->current()
        ->storage_info()
        ->GetBlobRelocationRouteTarget(file_number);
  }

  bool HasBlobFile(uint64_t file_number) {
    return dbfull()
               ->GetVersionSet()
               ->GetColumnFamilySet()
               ->GetDefault()
               ->current()
               ->storage_info()
               ->GetBlobFileMetaData(file_number) != nullptr;
  }

  void AssertBlobReference(const Slice& key, uint64_t blob_file_number) {
    PinnableSlice value;
    bool is_blob_index = false;
    DBImpl::GetImplOptions get_options;
    get_options.column_family = db_->DefaultColumnFamily();
    get_options.value = &value;
    get_options.is_blob_index = &is_blob_index;
    ASSERT_OK(dbfull()->GetImpl(ReadOptions(), key, get_options));
    ASSERT_TRUE(is_blob_index);
    BlobIndex blob_index;
    ASSERT_OK(blob_index.DecodeFrom(value));
    ASSERT_EQ(blob_index.file_number(), blob_file_number);
  }

  // Writes "a" and "c" (plus an older "b" if `preserve_older_value`) to one
  // blob file and "b" and "d" to a newer one, compacts both into one SST file
  // that references both blob files, then closes the DB and deletes the newer
  // blob file, or the older one if `delete_oldest`. The SST file is linked
  // only to the older blob file, its oldest referenced one.
  void CreateSstWithMissingBlobFile(const Options& options,
                                    bool preserve_older_value,
                                    bool delete_oldest,
                                    uint64_t* missing_blob_file) {
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Put("c", "vc"));
    if (preserve_older_value) {
      ASSERT_OK(Put("b", "old"));
    }
    ASSERT_OK(Flush());
    const Snapshot* snapshot =
        preserve_older_value ? db_->GetSnapshot() : nullptr;
    {
      Defer release_snapshot([this, snapshot]() {
        if (snapshot) {
          db_->ReleaseSnapshot(snapshot);
        }
      });
      ASSERT_OK(Put("b", "vb"));
      ASSERT_OK(Put("d", "vd"));
      ASSERT_OK(Flush());
      const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
      ASSERT_EQ(blob_files.size(), 2);
      *missing_blob_file =
          delete_oldest ? blob_files.front() : blob_files.back();
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
      ASSERT_EQ(TotalTableFiles(), 1);
    }

    Close();
    ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *missing_blob_file)));
  }

  void RecoverMissingNonOldestBlob(const Options& options,
                                   bool preserve_older_value,
                                   uint64_t* missing_blob_file) {
    ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
        options, preserve_older_value, /*delete_oldest=*/false,
        missing_blob_file));
    Options recovery_options = options;
    recovery_options.best_efforts_recovery = true;
    Reopen(recovery_options);
    const std::vector<uint64_t> live_blob_files = GetBlobFileNumbers();
    ASSERT_EQ(live_blob_files.size(), 1);
    ASSERT_NE(live_blob_files.front(), *missing_blob_file);
    ASSERT_EQ(TotalTableFiles(), 1);
    ASSERT_NO_FATAL_FAILURE(AssertBlobReference("b", *missing_blob_file));
    ASSERT_NO_FATAL_FAILURE(AssertBlobReference("d", *missing_blob_file));
  }

  std::vector<uint64_t> GetDroppedBlobFiles() {
    return dbfull()
        ->GetVersionSet()
        ->GetColumnFamilySet()
        ->GetDefault()
        ->current()
        ->storage_info()
        ->GetDroppedBlobFiles();
  }

  static Options RepairOptions(Options options) {
    options.best_efforts_blob_db_repair = true;
    return options;
  }

  // Returns the keys and values a forward and a reverse scan read, which must
  // agree.
  std::string ScanAll(ReadOptions read_options = ReadOptions()) {
    std::string forward;
    std::string reverse;
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        EXPECT_TRUE(iter->PrepareValue());
        forward +=
            iter->key().ToString() + "=" + iter->value().ToString() + ";";
      }
      EXPECT_OK(iter->status());
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        EXPECT_TRUE(iter->PrepareValue());
        reverse.insert(
            0, iter->key().ToString() + "=" + iter->value().ToString() + ";");
      }
      EXPECT_OK(iter->status());
    }
    EXPECT_EQ(forward, reverse);
    return forward;
  }

  // Runs best-efforts BlobDB repair on a DB whose newer blob file is missing
  // (see CreateSstWithMissingBlobFile()) and checks what it recorded.
  void RepairMissingNonOldestBlob(const Options& options,
                                  uint64_t* missing_blob_file) {
    ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
        options, /*preserve_older_value=*/false, /*delete_oldest=*/false,
        missing_blob_file));
    Reopen(RepairOptions(options));
    ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{*missing_blob_file});
    ASSERT_EQ(TotalTableFiles(), 1);
  }

  // Reopens the DB and returns while a census build waits between two of its
  // runs. One run reads at most kMaxFilesPerSlice (16) SSTs, so the caller must
  // have made more SSTs than that in one column family. The first run schedules
  // `low_task` in the LOW pool, which has one thread here. So the next run
  // cannot start until the caller wakes up `low_task`.
  // REQUIRES: SyncPoint processing is off and stays off until this returns.
  void ReopenWithCensusBuildBetweenRuns(
      const std::vector<std::string>& column_families, const Options& options,
      test::SleepingBackgroundTask* low_task) {
    // Waits for the census job of the open DB, so only a run after the reopen
    // schedules `low_task`.
    Close();
    env_->SetBackgroundThreads(1, Env::Priority::LOW);
    std::atomic<bool> scheduled{false};
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
          if (!scheduled.exchange(true)) {
            env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, low_task,
                           Env::Priority::LOW);
          }
        });
    sync_point->EnableProcessing();
    ReopenWithColumnFamilies(column_families, options);
    low_task->WaitUntilSleeping();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  }

  static bool HasCensusBuild(ColumnFamilyHandle* handle) {
    return static_cast_with_check<ColumnFamilyHandleImpl>(handle)
               ->cfd()
               ->blob_reference_census()
               ->GetBuildContext() != nullptr;
  }

  // Uses every thread of the HIGH pool until the returned tasks wake up, so a
  // background purge cannot run.
  std::vector<test::SleepingBackgroundTask> BlockHighPool() {
    std::vector<test::SleepingBackgroundTask> tasks(
        env_->GetBackgroundThreads(Env::Priority::HIGH));
    for (test::SleepingBackgroundTask& task : tasks) {
      env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                     Env::Priority::HIGH);
      task.WaitUntilSleeping();
    }
    return tasks;
  }

  static void WakeUpTasks(std::vector<test::SleepingBackgroundTask>* tasks) {
    for (test::SleepingBackgroundTask& task : *tasks) {
      task.WakeUp();
      task.WaitUntilDone();
    }
    tasks->clear();
  }

  size_t CountFilesOnDisk(const std::vector<LiveFileMetaData>& files) {
    size_t count = 0;
    for (const LiveFileMetaData& file : files) {
      count += env_->FileExists(dbname_ + file.name).ok() ? 1 : 0;
    }
    return count;
  }

  std::shared_ptr<const BlobReferenceCensusState> GetCensusSnapshot(
      ColumnFamilyData* cfd) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    return cfd->blob_reference_census()->TEST_GetReadyState(
        cfd->current()->GetVersionNumber());
  }

  // Deletes the obsolete files, also the files that the census still holds. The
  // census job deletes such files itself, or in a background purge with
  // avoid_unnecessary_blocking_io, and TEST_DeleteObsoleteFiles() skips files
  // that another purge has taken. So this waits for the census first and then
  // for the purge.
  void DeleteObsoleteFilesAfterCensus() {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    EXPECT_OK(dbfull()->TEST_WaitForPurge());
    dbfull()->TEST_DeleteObsoleteFiles();
  }

  // The number of SSTs in the current Version of the default CF that have
  // exact blob reference metadata (a reference descriptor).
  size_t CountExactSsts() {
    VersionStorageInfo* const storage = dbfull()
                                            ->GetVersionSet()
                                            ->GetColumnFamilySet()
                                            ->GetDefault()
                                            ->current()
                                            ->storage_info();
    size_t count = 0;
    for (int level = 0; level < storage->num_levels(); ++level) {
      for (const FileMetaData* file : storage->LevelFiles(level)) {
        count += file->blob_reference_descriptor.empty() ? 0 : 1;
      }
    }
    return count;
  }

  // Builds a census for the current Version from the reference indexes of its
  // SSTs, and checks that the live census has the same generation numbers, SSTs
  // and totals.
  void ExpectCensusMatchesVersion() {
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    // Pin the current Version (a reference taken under the DB mutex, so that
    // a background install cannot free it), then read the census state of that
    // version number. If a background install replaced the Version before the
    // census caught up with it, try again with the new Version, at most
    // kAttempts (10) times.
    constexpr int kAttempts = 10;
    Version* version = nullptr;
    std::shared_ptr<const BlobReferenceCensusState> census;
    for (int attempt = 0; attempt < kAttempts && census == nullptr; ++attempt) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      {
        InstrumentedMutexLock lock(dbfull()->mutex());
        if (version != nullptr) {
          version->Unref();
        }
        version = cfd->current();
        version->Ref();
      }
      // Read without the DB mutex: the copy takes the census worker mutex.
      census = cfd->blob_reference_census()->TEST_GetReadyState(
          version->GetVersionNumber());
    }
    auto unref = Defer([this, version]() {
      InstrumentedMutexLock lock(dbfull()->mutex());
      version->Unref();
    });
    ASSERT_NE(census, nullptr);
    std::vector<std::shared_ptr<const BlobReferenceSstSummary>> files;
    VersionStorageInfo* const storage = version->storage_info();
    for (int level = 0; level < storage->num_levels(); ++level) {
      for (FileMetaData* file : storage->LevelFiles(level)) {
        if (file->blob_reference_descriptor.empty()) {
          continue;
        }
        std::shared_ptr<const BlobReferenceSstSummary> summary;
        ASSERT_OK(cfd->table_cache()->ReadBlobReferenceSstSummary(
            ReadOptions(), FileOptions(), cfd->internal_comparator(), *file,
            version->GetMutableCFOptions(), &summary,
            /*reservation_manager=*/nullptr, /*uncharged_reads=*/nullptr));
        files.push_back(std::move(summary));
      }
    }
    std::shared_ptr<BlobReferenceCensusState> expected;
    ASSERT_OK(BlobReferenceCensus::BuildState(version->GetVersionNumber(),
                                              files, &expected));
    std::string difference;
    EXPECT_TRUE(expected->SameMemberships(*census, &difference)) << difference;
  }

  // Options with a block cache that tracks the kBlobReferenceCensus charge.
  Options CensusChargeTrackingOptions(
      std::shared_ptr<
          TargetCacheChargeTrackingCache<CacheEntryRole::kBlobReferenceCensus>>*
          cache) {
    *cache = std::make_shared<
        TargetCacheChargeTrackingCache<CacheEntryRole::kBlobReferenceCensus>>(
        NewLRUCache(64 << 20));
    BlockBasedTableOptions table_options;
    table_options.block_cache = *cache;
    Options options = GetDefaultOptions();
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    return options;
  }

  // Counts census rebuild installs and SST reads by the census build.
  struct CensusEventCounter {
    CensusEventCounter() = default;
    CensusEventCounter(const CensusEventCounter&) = delete;
    CensusEventCounter& operator=(const CensusEventCounter&) = delete;
    CensusEventCounter(CensusEventCounter&&) = delete;
    CensusEventCounter& operator=(CensusEventCounter&&) = delete;
    std::atomic<int> rebuilds{0};
    std::atomic<int> reads{0};
    void Start() {
      SyncPoint::GetInstance()->SetCallBack(
          "BlobReferenceCensus::Install:Rebuild",
          [this](void*) { ++rebuilds; });
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::BuildBlobReferenceCensus:ReadSst",
          [this](void*) { ++reads; });
      SyncPoint::GetInstance()->EnableProcessing();
    }
    ~CensusEventCounter() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
  };

  // Opens the DB with small blob files (2 MB) and flushes kManyGroupsKeyCount
  // keys into one SST. The references of the SST form several groups, one per
  // blob file. A group spans more than one reference data block, and a group
  // can start inside a block that the previous group also uses. `compression`
  // is the table compression, which also compresses the reference data blocks.
  static constexpr int kManyGroupsKeyCount = 120000;
  Options FlushManyBlobReferenceGroups(
      CompressionType compression = kNoCompression) {
    Options options = GetDefaultOptions();
    options.compression = compression;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.blob_file_size = 2 << 20;
    options.disable_auto_compactions = true;
    // Keep every reference in one SST, also when it is compacted.
    options.target_file_size_base = 1 << 30;
    options.create_if_missing = true;
    DestroyAndReopen(options);
    for (int i = 0; i < kManyGroupsKeyCount; ++i) {
      EXPECT_OK(Put(Key(i), std::string(10 + i % 23, 'v')));
    }
    EXPECT_OK(Flush());
    EXPECT_OK(BuildExactSstAtLevel1());
    return options;
  }

  // The only SST of `cfd`, at any level, or nullptr if there is not exactly
  // one.
  static const FileMetaData* OnlySstForTest(ColumnFamilyData* cfd) {
    const VersionStorageInfo* storage = cfd->current()->storage_info();
    const FileMetaData* result = nullptr;
    for (int level = 0; level < storage->num_levels(); ++level) {
      for (const FileMetaData* file : storage->LevelFiles(level)) {
        if (result != nullptr) {
          return nullptr;
        }
        result = file;
      }
    }
    return result;
  }

  // Reads one batch of exact references from `file` (see
  // TableReader::ReadBlobReferences()) with a fresh table reader that is not
  // put into the table cache. The reader uses default FileOptions.
  static Status ReadBlobReferencesForTest(
      ColumnFamilyData* cfd, const FileMetaData& file,
      std::vector<BlobReferenceGroupRead>* requests) {
    return ReadBlobReferencesForTest(cfd, file, requests, FileOptions());
  }

  // The same, with the reader opened with `file_options` (for example, the
  // DB's file options, so that mmap reads really map the file).
  static Status ReadBlobReferencesForTest(
      ColumnFamilyData* cfd, const FileMetaData& file,
      std::vector<BlobReferenceGroupRead>* requests,
      const FileOptions& file_options) {
    TableCacheOpenOptions open_options;
    open_options.open_ephemeral_table_reader = true;
    open_options.avoid_shared_metadata_cache = true;
    TableCache::TypedHandle* handle = nullptr;
    TableReader* raw_reader = nullptr;
    std::unique_ptr<TableReader> reader;
    Status status = cfd->table_cache()->FindTable(
        ReadOptions(), file_options, cfd->internal_comparator(), file, &handle,
        cfd->GetLatestMutableCFOptions(), &raw_reader, /*no_io=*/false,
        /*file_read_hist=*/nullptr, /*skip_filters=*/true, /*level=*/-1,
        /*prefetch_index_and_filter_in_cache=*/false,
        /*max_file_size_for_l0_meta_pin=*/0, file.temperature,
        /*pin_table_handle=*/false, /*file_open_metadata=*/nullptr, &reader,
        open_options);
    if (!status.ok()) {
      return status;
    }
    return reader->ReadBlobReferences(ReadOptions(),
                                      file.blob_reference_descriptor,
                                      /*after_index_read=*/nullptr, requests);
  }

  // Writes one SST whose exact references span several reference data blocks.
  // Small blob files come first, so several small groups share a block, then
  // one large blob file, so one group spans several blocks. One compaction
  // puts every reference into one SST. `options` must turn on blob
  // indirection; this function sets the blob file and SST sizes.
  void WriteManyGroupSstForTest(Options options) {
    options.blob_file_size = 32 << 10;
    options.target_file_size_base = 1 << 30;
    DestroyAndReopen(options);
    for (int i = 0; i < 10000; ++i) {
      ASSERT_OK(Put(Key(i), std::string(10 + i % 23, 'v')));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->SetOptions({{"blob_file_size", "8388608"}}));
    for (int i = 10000; i < 40000; ++i) {
      ASSERT_OK(Put(Key(i), std::string(10 + i % 23, 'v')));
    }
    ASSERT_OK(Flush());
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  }

  // Returns the handle of the reference index block of an SST, from the
  // meta-index entry kBlobReferenceIndexBlockName.
  BlockHandle ReadBlobReferenceIndexHandleForTest(const FileMetaData& file) {
    const std::string path = MakeTableFileName(dbname_, file.fd.GetNumber());
    uint64_t file_size = 0;
    EXPECT_OK(env_->GetFileSize(path, &file_size));
    std::unique_ptr<RandomAccessFileReader> file_reader;
    EXPECT_OK(RandomAccessFileReader::Create(env_->GetFileSystem(), path,
                                             FileOptions(), &file_reader,
                                             /*dbg=*/nullptr));
    BlockHandle handle;
    EXPECT_OK(FindMetaBlockInFile(
        file_reader.get(), file_size, kBlockBasedTableMagicNumber,
        ImmutableOptions(CurrentOptions()), ReadOptions(),
        kBlobReferenceIndexBlockName, &handle));
    return handle;
  }

  // Reads and decodes the reference index of an SST from its file.
  BlobReferenceIndex ReadBlobReferenceIndexForTest(const FileMetaData& file) {
    BlobReferenceMetadataDescriptor descriptor;
    EXPECT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
        file.blob_reference_descriptor, &descriptor));
    const std::string path = MakeTableFileName(dbname_, file.fd.GetNumber());
    std::string contents;
    EXPECT_OK(ReadFileToString(env_, path, &contents));
    BlobReferenceIndex index;
    // The handle of the index block is in the meta-index.
    const BlockHandle handle = ReadBlobReferenceIndexHandleForTest(file);
    if (handle.IsNull() || handle.offset() + handle.size() > contents.size()) {
      ADD_FAILURE() << "Reference index is not in the file";
      return index;
    }
    EXPECT_OK(DecodeBlobReferenceIndex(
        Slice(contents.data() + handle.offset(), handle.size()), handle,
        descriptor, &index));
    return index;
  }

  // Compacts each L0 SST alone into `level`, so SSTs with separate key ranges
  // stay separate. When `level` is 1 or higher, each output has exact metadata.
  void CompactEachL0FileTo(int level) {
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    for (const auto& file : metadata.levels[0].files) {
      ASSERT_OK(db_->CompactFiles(CompactionOptions(), {file.name}, level));
    }
  }

  Status BuildExactSstAtLevel1() {
    CompactRangeOptions compact_options;
    compact_options.change_level = true;
    compact_options.target_level = 1;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    compact_options.blob_garbage_collection_policy =
        BlobGarbageCollectionPolicy::kDisable;
    return db_->CompactRange(compact_options, nullptr, nullptr);
  }

  // Flush output is always coarse. This helper uses the FlushJob test hook to
  // make one flush write exact reference metadata, for tests that need an exact
  // SST.
  Status FlushInjectedBlobIndexesWithExactMetadata() {
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack("FlushJob::WriteLevel0Table:TableBuilderOptions",
                            [](void* arg) {
                              static_cast<TableBuilderOptions*>(arg)
                                  ->collect_blob_reference_metadata = true;
                            });
    sync_point->EnableProcessing();
    const Defer cleanup([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    return Flush();
  }

  // Registers an indirect blob GC job on the census of `cfd` at its current
  // Version and ends it at once. Returns the status of
  // BlobReferenceCensus::BeginGcJob(): Busy while an indirect blob GC install
  // has an unknown MANIFEST result, OK when a GC job could start.
  Status TryBeginGcJob(ColumnFamilyData* cfd) {
    InstrumentedMutexLock lock(dbfull()->mutex());
    BlobReferenceCensus* const census = cfd->blob_reference_census();
    if (census == nullptr) {
      return Status::NotFound("No blob reference census");
    }
    uint64_t token = 0;
    Status status =
        census->BeginGcJob(cfd->current()->GetVersionNumber(), &token);
    if (status.ok()) {
      census->EndGcJob(token);
    }
    return status;
  }

  // Checks that Get() and MultiGet() find a live key next to a reference cap
  // cut inside a range tombstone.
  //
  // Setup: the cap cuts one compaction to L0 into two exact L0 files with one
  // epoch number (an epoch run). The cut is inside the range tombstone
  // [Key(4090), Key(4100)), so both files keep the whole tombstone, and the
  // left file ends with the exclusive sentinel
  // <Key(4095), kMaxSequenceNumber, kTypeRangeDeletion>. Key(4095) is the "cut
  // key": the first key of the right file. If Get() reads the file that does
  // not hold the key first, that file's untruncated tombstone must not end the
  // search: the key is live and newer than the tombstone.
  //
  // How the compaction to L0 is made: CompactFiles() with output level 0 (an
  // intra-L0 compaction). L1 and deeper are empty, so the compaction is
  // bottommost and its output gets exact reference metadata, which the cap
  // needs.
  //
  // Each case writes one more key (the "newer key") after the live key. The
  // output file that holds the newer key has the larger largest seqno, and L0
  // reads the files of one epoch in order of largest seqno, larger first. So
  // the newer key decides which file Get() reads first.
  //  - live key 4095 (the cut key), newer key 10 on the left: the left file is
  //    read first, and the lookup is at its sentinel;
  //  - live key 4092, newer key 4500 on the right: the right file is read
  //    first, and the key is live in the left file.
  //
  // Each case runs with 2 L0 files and with 4 L0 files (two newer flushes of
  // one key each). With at most 3 L0 files and no other level, FilePicker
  // asks every L0 file. With more than 3, it skips files whose user key range
  // does not hold the key, but it still asks the left file about the cut key,
  // because the left file's largest user key is the cut key. With 4 files, the
  // case with live key 4092 skips the right file, so only the cut-key case
  // reaches the check.
  void CheckPointLookupAcrossRangeTombstoneCut() {
    constexpr int kKeys = 5000;
    // Keys 0 to 4094 are 4095 references, and one of them (the live key or the
    // newer key) has a second version under the snapshot, so the left file
    // reaches the cap of 4096 references just before Key(4095).
    constexpr int kCut = 4095;
    struct Case {
      int live_key;
      int newer_key;
    };
    for (const int extra_l0_files : {0, 2}) {
      for (const Case& c : {Case{kCut, 10}, Case{4092, 4500}}) {
        SCOPED_TRACE("live_key=" + std::to_string(c.live_key) +
                     " extra_l0_files=" + std::to_string(extra_l0_files));
        Options options = GetDefaultOptions();
        options.create_if_missing = true;
        options.enable_blob_files = options.enable_blob_indirection = true;
        options.enable_blob_garbage_collection = false;
        options.disable_auto_compactions = true;
        options.min_blob_size = 0;
        options.target_file_size_base = 1ULL << 30;
        options.blob_indirection_max_references_per_sst = 4096;
        DestroyAndReopen(options);
        for (int i = 0; i < kKeys; ++i) {
          ASSERT_OK(Put(Key(i), "old" + std::to_string(i)));
        }
        // Keeps the tombstone and the covered versions in the bottommost
        // compaction below.
        const Snapshot* const snapshot = db_->GetSnapshot();
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   Key(4090), Key(4100)));
        ASSERT_OK(Put(Key(c.live_key), "live"));
        ASSERT_OK(Put(Key(c.newer_key), "newer"));
        ASSERT_OK(Flush());
        {
          std::vector<LiveFileMetaData> flushed;
          db_->GetLiveFilesMetaData(&flushed);
          ASSERT_EQ(flushed.size(), 1U);
          ASSERT_EQ(flushed[0].level, 0);
          ASSERT_OK(db_->CompactFiles(CompactionOptions(), {flushed[0].name},
                                      /*output_level=*/0));
        }

        ColumnFamilyData* const cfd =
            dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
        {
          const std::vector<FileMetaData*>& files =
              cfd->current()->storage_info()->LevelFiles(0);
          ASSERT_EQ(files.size(), 2U);
          ASSERT_EQ(files[0]->epoch_number, files[1]->epoch_number);
          // Both outputs have exact reference metadata.
          for (const FileMetaData* file : files) {
            ASSERT_FALSE(file->blob_reference_descriptor.empty());
          }
        }
        for (int i = 0; i < extra_l0_files; ++i) {
          ASSERT_OK(Put(Key(i), "extra"));
          ASSERT_OK(Flush());
        }
        std::vector<LiveFileMetaData> files;
        db_->GetLiveFilesMetaData(&files);
        ASSERT_EQ(files.size(), 2U + extra_l0_files);
        for (const LiveFileMetaData& file : files) {
          ASSERT_EQ(file.level, 0);
        }

        EXPECT_EQ(Get(Key(c.live_key)), "live");
        // One MultiGet batch with the live key and one covered key on each
        // side of the cut.
        const std::string live_key = Key(c.live_key);
        const std::string covered_left = Key(4091);
        const std::string covered_right = Key(4097);
        const std::vector<Slice> keys{covered_left, live_key, covered_right};
        std::vector<std::string> values;
        const std::vector<Status> statuses =
            db_->MultiGet(ReadOptions(), keys, &values);
        ASSERT_EQ(statuses.size(), 3U);
        EXPECT_TRUE(statuses[0].IsNotFound()) << statuses[0].ToString();
        EXPECT_OK(statuses[1]);
        EXPECT_EQ(values[1], "live");
        EXPECT_TRUE(statuses[2].IsNotFound()) << statuses[2].ToString();
        // Covered keys on both sides of the cut stay deleted.
        for (int i = 4090; i < 4100; ++i) {
          if (i != c.live_key) {
            ASSERT_EQ(Get(Key(i)), "NOT_FOUND") << i;
          }
        }
        // The snapshot still sees the old values.
        ASSERT_EQ(Get(Key(4093), snapshot), "old4093");
        ASSERT_EQ(Get(Key(kCut), snapshot), "old" + std::to_string(kCut));
        db_->ReleaseSnapshot(snapshot);
      }
    }
  }

  Status ApplyVersionEdit(VersionEdit* edit, bool new_descriptor_log) {
    assert(edit != nullptr);
    DBImpl* db_impl = dbfull();
    VersionSet* version_set = db_impl->GetVersionSet();
    ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
    return ApplyVersionEdit(cfd, edit, new_descriptor_log);
  }

  Status ApplyVersionEdit(ColumnFamilyData* cfd, VersionEdit* edit,
                          bool new_descriptor_log) {
    assert(cfd != nullptr);
    assert(edit != nullptr);
    DBImpl* db_impl = dbfull();
    VersionSet* version_set = db_impl->GetVersionSet();
    db_impl->TEST_LockMutex();
    Status status = version_set->LogAndApply(
        cfd, ReadOptions(), WriteOptions(), edit, db_impl->TEST_Mutex(),
        /*dir_contains_current_file=*/nullptr, new_descriptor_log,
        /*column_family_options=*/nullptr,
        /*manifest_wcb=*/{}, /*pre_cb=*/{});
    db_impl->TEST_UnlockMutex();
    return status;
  }

  // Writes a relocation file with one value (origin 1, offset 11) into the DB
  // directory and adds it to the default column family with a VersionEdit.
  // `*file` gets what a reader needs to open it.
  void InstallOneRelocationFile(const Options& options,
                                BlobPhysicalFile* file) {
    VersionSet* const version_set = dbfull()->GetVersionSet();
    ColumnFamilyData* const cfd =
        version_set->GetColumnFamilySet()->GetDefault();
    dbfull()->TEST_LockMutex();
    const uint64_t file_number = version_set->NewFileNumber();
    dbfull()->TEST_UnlockMutex();
    Options relocation_options = options;
    relocation_options.cf_paths.clear();
    relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
    BlockBasedTableOptions table_options;
    relocation_options.table_factory.reset(
        NewBlockBasedTableFactory(table_options));
    const ImmutableOptions immutable_options(relocation_options);
    const MutableCFOptions mutable_options(relocation_options);
    BlobRelocationFileMetadata metadata;
    uint64_t file_size = 0;
    WriteRelocationFileForDBTest(
        immutable_options, mutable_options, table_options, cfd->GetID(),
        file_number,
        {{/*origin_file_number=*/1, /*original_value_offset=*/11, "payload",
          kNoCompression}},
        &metadata, &file_size);
    VersionEdit install;
    install.SetColumnFamily(cfd->GetID());
    install.SetBlobIndirectionFormatVersion(
        kBlobIndirectionManifestFormatVersion);
    install.AddBlobRelocationFile(BlobRelocationFileAddition(
        file_number, file_size, /*checksum_method=*/std::string(),
        /*checksum_value=*/std::string(), metadata.encoded_directory,
        metadata.tail_size));
    ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
    const std::shared_ptr<BlobRelocationFileMetaData> installed =
        cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
            file_number);
    ASSERT_NE(installed, nullptr);
    *file = BlobPhysicalFile{
        BlobFileOpenInfo{file_number, installed->GetChecksumValue(),
                         installed->GetChecksumMethod()},
        installed->GetFileSize(), /*is_relocation=*/true,
        installed->GetTailSize(), installed->GetDirectoryDigest()};
  }

  // Coarse pin race tests. A flush takes its blob file number (for example 25)
  // early, and installs its coarse L0 SST (frontier 25; see "Coarse SST" in
  // db/blob/blob_reference_metadata.h) later. A GC job that selects an input
  // numbered above 25 in between sees the coarse pin appear before it installs.
  // These helpers make that order with sync points, without sleeps.
  //
  // SetUpCoarsePinRace() installs two one-shot pauses. Each pause holds a
  // background thread without the DB mutex:
  //   - Flush pause: the first flush that reaches
  //     "BuildTable:BeforeFinishBuildTable" after *pause_flush becomes true.
  //     Its blob file number is allocated, and its coarse SST is not
  //     installed yet. The test waits for it with
  //     "DBBlobBasicTest::CoarsePinRace:WaitFlushPaused" and lets it go on
  //     with "DBBlobBasicTest::CoarsePinRace:ResumeFlush".
  //   - GC pause: the first indirect blob GC job that reaches
  //     "DBImpl::RunIndirectBlobGC:BeforeOutputWork" after *pause_gc becomes
  //     true. It has selected its inputs and has not installed. The test
  //     waits for it with "DBBlobBasicTest::CoarsePinRace:WaitGcPaused" and
  //     lets it go on with "DBBlobBasicTest::CoarsePinRace:ResumeGc".
  // *stale_installs counts the install checks (in the LogAndApply
  // precondition) that found a stale input.
  void SetUpCoarsePinRace(std::atomic<bool>* pause_flush,
                          std::atomic<bool>* pause_gc,
                          std::atomic<int>* stale_installs) {
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->LoadDependency(
        {{"DBBlobBasicTest::CoarsePinRace:FlushPaused",
          "DBBlobBasicTest::CoarsePinRace:WaitFlushPaused"},
         {"DBBlobBasicTest::CoarsePinRace:ResumeFlush",
          "DBBlobBasicTest::CoarsePinRace:FlushResumed"},
         {"DBBlobBasicTest::CoarsePinRace:GcPaused",
          "DBBlobBasicTest::CoarsePinRace:WaitGcPaused"},
         {"DBBlobBasicTest::CoarsePinRace:ResumeGc",
          "DBBlobBasicTest::CoarsePinRace:GcResumed"}});
    sync_point->SetCallBack("BuildTable:BeforeFinishBuildTable",
                            [pause_flush](void* /*arg*/) {
                              if (pause_flush->exchange(false)) {
                                TEST_SYNC_POINT(
                                    "DBBlobBasicTest::CoarsePinRace:"
                                    "FlushPaused");
                                TEST_SYNC_POINT(
                                    "DBBlobBasicTest::CoarsePinRace:"
                                    "FlushResumed");
                              }
                            });
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:BeforeOutputWork",
        [pause_gc](void* /*arg*/) {
          if (pause_gc->exchange(false)) {
            TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:GcPaused");
            TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:GcResumed");
          }
        });
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:InstallPrecondition",
                            [stale_installs](void* arg) {
                              if (!*static_cast<bool*>(arg)) {
                                stale_installs->fetch_add(1);
                              }
                            });
    sync_point->EnableProcessing();
  }

  // Starts a background flush of `value` under `key`, and returns when the
  // flush pause of SetUpCoarsePinRace() holds it. The caller set *pause_flush
  // to true.
  void StartPausedCoarseFlush(const std::string& key,
                              const std::string& value) {
    ASSERT_OK(Put(key, value));
    FlushOptions flush_options;
    flush_options.wait = false;
    ASSERT_OK(db_->Flush(flush_options));
    TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:WaitFlushPaused");
  }

  // Compacts every L0 and L1 SST into L1, so a deletion in L0 drops the
  // references to the deleted values. CompactFiles() does not flush the
  // memtables, so it runs while a flush is paused. CompactFiles() has no
  // blob_garbage_collection_policy, so the helper turns compaction-time blob
  // GC off for the compaction. Otherwise the compaction may move live values
  // into a new blob file, and the test inputs would lose their live values.
  // The helper turns blob GC on again afterwards, because indirect blob GC
  // relocates live values only when enable_blob_garbage_collection is true.
  void CompactL0AndL1IntoL1() {
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_garbage_collection", "false"}}));
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    std::vector<std::string> inputs;
    for (int level = 0; level <= 1; ++level) {
      for (const auto& file : metadata.levels[level].files) {
        inputs.push_back(file.name);
      }
    }
    ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*level=*/1));
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_garbage_collection", "true"}}));
  }

  bool IsCoarsePinned(uint64_t file_number) {
    return dbfull()
        ->GetVersionSet()
        ->GetColumnFamilySet()
        ->GetDefault()
        ->current()
        ->storage_info()
        ->IsCoarseIndirectOriginBlobPinned(file_number);
  }
};
class BlobFileChecksumCapturingFS : public FileSystemWrapper {
 public:
  explicit BlobFileChecksumCapturingFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}

  static const char* kClassName() { return "BlobFileChecksumCapturingFS"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    if (fname.find(".blob") != std::string::npos) {
      std::lock_guard<std::mutex> lock(mu_);
      file_checksum_ = opts.file_checksum;
      file_checksum_func_name_ = opts.file_checksum_func_name;
      ++capture_count_;
    }
    return target()->NewRandomAccessFile(fname, opts, result, dbg);
  }

  std::string GetFileChecksum() {
    std::lock_guard<std::mutex> lock(mu_);
    return file_checksum_;
  }

  std::string GetFileChecksumFuncName() {
    std::lock_guard<std::mutex> lock(mu_);
    return file_checksum_func_name_;
  }

  int GetCaptureCount() {
    std::lock_guard<std::mutex> lock(mu_);
    return capture_count_;
  }

 private:
  std::mutex mu_;
  std::string file_checksum_;
  std::string file_checksum_func_name_;
  int capture_count_ = 0;
};

namespace {

// Keeps every info log line, so that the indirect blob GC signal tests can
// check the LOG lines that a job writes. A WARN or ERROR line starts with
// "[WARN] " or "[ERROR] " (see Logger::Logv()).
class IndirectBlobGcLogCapture : public Logger {
 public:
  using Logger::Logv;
  void Logv(const char* format, va_list ap) override {
    char buffer[4096];
    vsnprintf(buffer, sizeof(buffer), format, ap);
    {
      std::lock_guard<std::mutex> lock(mutex_);
      lines_.emplace_back(buffer);
    }
    line_added_.notify_all();
  }
  // The number of lines that contain every string of `parts`.
  size_t Count(const std::vector<std::string>& parts) {
    std::lock_guard<std::mutex> lock(mutex_);
    return CountLocked(parts);
  }

  // Waits until a line contains every string of `parts`. Returns false if no
  // such line arrives within `timeout`. The timeout only keeps a broken test
  // from hanging; a passing test never reaches it.
  bool WaitFor(const std::vector<std::string>& parts,
               std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return line_added_.wait_for(lock, timeout,
                                [&] { return CountLocked(parts) > 0; });
  }

 private:
  // REQUIRES: mutex_ held.
  size_t CountLocked(const std::vector<std::string>& parts) const {
    size_t count = 0;
    for (const std::string& line : lines_) {
      bool all = true;
      for (const std::string& part : parts) {
        all = all && line.find(part) != std::string::npos;
      }
      count += all ? 1 : 0;
    }
    return count;
  }

  std::mutex mutex_;
  std::condition_variable line_added_;
  std::vector<std::string> lines_;
};

// Records the path and the creation reason of each blob file that a listener
// sees start.
class BlobCreationReasonRecorder : public EventListener {
 public:
  void OnBlobFileCreationStarted(
      const BlobFileCreationBriefInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex_);
    started_.emplace_back(info.file_path, info.reason);
  }
  // The paths of the started blob files whose reason is `reason`.
  std::vector<std::string> Paths(BlobFileCreationReason reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> result;
    for (const auto& entry : started_) {
      if (entry.second == reason) {
        result.push_back(entry.first);
      }
    }
    return result;
  }

 private:
  std::mutex mutex_;
  std::vector<std::pair<std::string, BlobFileCreationReason>> started_;
};

// A DB clock that moves only when the test calls Advance(). The idle time
// test uses it, so that two reads of the idle time give the same value and
// the test can make the idle time longer than the stats period without a
// sleep. Only the DB clock is manual: sleeps and timed waits still use the
// real clock.
class ManualIndirectBlobGcClock : public SystemClockWrapper {
 public:
  explicit ManualIndirectBlobGcClock(const std::shared_ptr<SystemClock>& base)
      : SystemClockWrapper(base), now_micros_(base->NowMicros()) {}
  static const char* kClassName() { return "ManualIndirectBlobGcClock"; }
  const char* Name() const override { return kClassName(); }
  uint64_t NowMicros() override { return now_micros_.load(); }
  void Advance(uint64_t micros) { now_micros_.fetch_add(micros); }

 private:
  std::atomic<uint64_t> now_micros_;
};

// The indirect blob GC tickers and their values at one point in time.
struct IndirectBlobGcTickers {
  static constexpr std::array<Tickers, 14> kTickers{
      {INDIRECT_BLOB_GC_JOBS_STARTED, INDIRECT_BLOB_GC_JOBS_INSTALLED,
       INDIRECT_BLOB_GC_JOBS_STALE, INDIRECT_BLOB_GC_JOBS_NOTHING_INSTALLED,
       INDIRECT_BLOB_GC_JOBS_FAILED, INDIRECT_BLOB_GC_CORRUPT_INPUTS,
       INDIRECT_BLOB_GC_OVERSIZED_INPUTS, INDIRECT_BLOB_GC_KEYS_RELOCATED,
       INDIRECT_BLOB_GC_BYTES_RELOCATED, INDIRECT_BLOB_GC_BYTES_READ,
       INDIRECT_BLOB_GC_BYTES_RECLAIMED, INDIRECT_BLOB_GC_CENSUS_MISMATCHES,
       BLOB_DB_GC_FAILURES, BLOB_DB_GC_NUM_KEYS_RELOCATED}};
  explicit IndirectBlobGcTickers(Statistics* statistics) {
    for (Tickers ticker : kTickers) {
      values[ticker] = statistics->getTickerCount(ticker);
    }
  }
  std::map<uint32_t, uint64_t> values;
  // The count of `ticker` since `before`.
  uint64_t Since(const IndirectBlobGcTickers& before, Tickers ticker) const {
    return values.at(ticker) - before.values.at(ticker);
  }
};

}  // namespace

// Values larger than kIndirectBlobGCReadBatchBytes (1 MB) are streamed in
// chunks, not read in a batch. INDIRECT_BLOB_GC_BYTES_READ counts the bytes
// that the stream reads, as the batch path does: the stored bytes of each
// value, plus the record trailer (kSimpleGen2BlobTrailerSize) for a relocation
// file input.
TEST_F(DBBlobBasicTest, IndirectBlobGCBytesReadCountsStreamedValue) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  // Half of the values in each input become garbage. File overhead (headers,
  // footer, table blocks) keeps the exact garbage ratio a little below 0.5, so
  // the test uses a lower threshold.
  options.indirect_blob_gc_garbage_ratio = 0.25;
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  Statistics* const statistics = options.statistics.get();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  constexpr size_t kLargeValueSize = 2 * 1024 * 1024;
  const auto key = [](int i) { return "large" + std::to_string(i); };
  const auto large_value = [](int i) {
    return std::string(kLargeValueSize, static_cast<char>('a' + i));
  };
  // Four 2 MB values in one normal blob file. Two of them become garbage.
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put(key(i), large_value(i)));
  }
  ASSERT_OK(Flush());
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .back()
                              ->GetBlobFileNumber();
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Delete(key(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();

  // Normal input: GC streams the two live values.
  const IndirectBlobGcTickers before_normal(statistics);
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  const uint64_t relocation = RouteTarget(origin);
  ASSERT_NE(relocation, kInvalidBlobFileNumber);
  const IndirectBlobGcTickers after_normal(statistics);
  ASSERT_EQ(after_normal.Since(before_normal, INDIRECT_BLOB_GC_KEYS_RELOCATED),
            2U);
  ASSERT_EQ(after_normal.Since(before_normal, INDIRECT_BLOB_GC_BYTES_READ),
            2 * kLargeValueSize);

  // Relocation input: one of its two values becomes garbage, and GC streams
  // the other one.
  ASSERT_OK(Delete(key(2)));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const IndirectBlobGcTickers before_relocation(statistics);
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {relocation}));
  const IndirectBlobGcTickers after_relocation(statistics);
  ASSERT_EQ(after_relocation.Since(before_relocation,
                                   INDIRECT_BLOB_GC_KEYS_RELOCATED),
            1U);
  ASSERT_EQ(
      after_relocation.Since(before_relocation, INDIRECT_BLOB_GC_BYTES_READ),
      kLargeValueSize + kSimpleGen2BlobTrailerSize);
  ASSERT_EQ(Get(key(3)), large_value(3));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCStreamsRecordOverReadBatch) {
  // Indirect blob GC streams a value when its whole record (the record header,
  // the user key and the stored value) is larger than one read batch
  // (kIndirectBlobGCReadBatchBytes, 1 MB). In this test only the user key makes
  // the record of `large_value` too big: the value alone fits in a batch.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const std::string large_key(300 << 10, 'k');
  const std::string large_value(900 << 10, 'l');
  const std::string small_value(900 << 10, 's');
  ASSERT_OK(Put("dead", std::string(4 << 20, 'd')));
  ASSERT_OK(Put(large_key, large_value));
  ASSERT_OK(Put("small", small_value));
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto& blob_files = cfd->current()->storage_info()->GetBlobFiles();
  ASSERT_EQ(blob_files.size(), 1U);
  const uint64_t file_number = blob_files.front()->GetBlobFileNumber();
  ASSERT_OK(Delete("dead"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  std::atomic<int> streamed{0};
  std::atomic<size_t> batched{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:StreamSourceStatus",
                          [&](void*) { ++streamed; });
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:BatchReadStatuses", [&](void* arg) {
        batched += static_cast<std::vector<Status>*>(arg)->size();
      });
  sync_point->EnableProcessing();
  const auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  EXPECT_EQ(streamed.load(), 1);
  EXPECT_EQ(batched.load(), 1U);
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_EQ(Get(large_key), large_value);
  ASSERT_EQ(Get("small"), small_value);
}

// INDIRECT_BLOB_GC_BYTES_READ counts the stored bytes of the values that a
// job reads in a batch, the same as for streamed values. The record headers,
// user keys and merged gaps that the batch also reads count only in
// BLOB_DB_BLOB_FILE_BYTES_READ.
TEST_F(DBBlobBasicTest, IndirectBlobGCBytesReadCountsBatchValues) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  // Half of the values become garbage. File overhead keeps the exact garbage
  // ratio a little below 0.5, so the test uses a lower threshold.
  options.indirect_blob_gc_garbage_ratio = 0.25;
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // Keys 2 and 3 (4 KB values) stay live, so GC reads them in one batch.
  const uint64_t origin = WriteIndirectBlobGCCandidate(/*live_keys=*/2);
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const IndirectBlobGcTickers before(options.statistics.get());
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  ASSERT_NE(RouteTarget(origin), kInvalidBlobFileNumber);
  const IndirectBlobGcTickers after(options.statistics.get());
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 2U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_BYTES_READ),
            IndirectBlobGCValue(2).size() + IndirectBlobGCValue(3).size());
  ASSERT_EQ(Get(IndirectBlobGCKey(3)), IndirectBlobGCValue(3));
}

// Checks the signals of an indirect blob GC job that installs: the job
// outcome tickers, the job histogram, the relocation byte and key tickers, the
// creation reason that listeners see for the relocation file, the end-of-job
// LOG line, and the idle time: a job start clears it, and it is 0 after a job
// that leaves no file to collect.
TEST_F(DBBlobBasicTest, IndirectBlobGCInstalledJobSignals) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  auto recorder = std::make_shared<BlobCreationReasonRecorder>();
  options.listeners.push_back(recorder);
  DestroyAndReopen(options);
  // Three of the four values are garbage, so GC relocates the live one.
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  Statistics* const statistics = options.statistics.get();
  const IndirectBlobGcTickers before(statistics);
  ASSERT_TRUE(recorder->Paths(BlobFileCreationReason::kIndirectBlobGC).empty());

  // A job that has started clears the idle time of its column family. Blob GC
  // is off at first, so the census publish does not start the idle time. Then
  // GC is turned on while a sync point keeps the first GC pick from starting a
  // job, so the census publish notes the candidate (at time `noted_micros`).
  // During the job the idle time is 0: a census publish does not start it
  // while a GC job is registered.
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(cfd->IndirectBlobGcCandidatesSinceMicros(), 0U);
  std::atomic<bool> block_gc{true};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:IndirectBlobGCCandidates", [&](void* arg) {
        if (block_gc.load()) {
          static_cast<std::vector<uint64_t>*>(arg)->clear();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  const uint64_t noted_micros = cfd->IndirectBlobGcCandidatesSinceMicros();
  ASSERT_NE(noted_micros, 0U);
  block_gc.store(false);
  std::atomic<int> idle_reads{0};
  std::atomic<uint64_t> since_during_job{noted_micros};
  std::atomic<uint64_t> idle_during_job{1};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:BeforeOutputWork", [&](void*) {
        since_during_job.store(cfd->IndirectBlobGcCandidatesSinceMicros());
        uint64_t idle = 1;
        EXPECT_TRUE(db_->GetIntProperty(
            DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &idle));
        idle_during_job.store(idle);
        ++idle_reads;
      });
  // A flush installs a new Version, and its census publish queues GC again.
  ASSERT_OK(Put("other", "o"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  const uint64_t target = RouteTarget(file_number);
  ASSERT_NE(target, kInvalidBlobFileNumber);

  const IndirectBlobGcTickers after(statistics);
  const uint64_t started = after.Since(before, INDIRECT_BLOB_GC_JOBS_STARTED);
  ASSERT_GE(started, 1U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED), 1U);
  // Each started job has exactly one outcome.
  ASSERT_EQ(started,
            after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED) +
                after.Since(before, INDIRECT_BLOB_GC_JOBS_STALE) +
                after.Since(before, INDIRECT_BLOB_GC_JOBS_NOTHING_INSTALLED) +
                after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED));
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
  ASSERT_EQ(after.Since(before, BLOB_DB_GC_FAILURES), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CENSUS_MISMATCHES), 0U);
  // The job histogram has one sample per started job.
  HistogramData job_micros;
  statistics->histogramData(INDIRECT_BLOB_GC_JOB_MICROS, &job_micros);
  ASSERT_EQ(job_micros.count, started);

  // One live value was relocated. The base ticker counts the same keys,
  // because no compaction-time blob GC ran.
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 1U);
  ASSERT_EQ(after.Since(before, BLOB_DB_GC_NUM_KEYS_RELOCATED), 1U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_BYTES_RELOCATED),
            IndirectBlobGCValue(0).size());
  ASSERT_GT(after.Since(before, INDIRECT_BLOB_GC_BYTES_READ), 0U);
  // The input held four 4 KB values; the output holds one.
  ASSERT_GT(after.Since(before, INDIRECT_BLOB_GC_BYTES_RECLAIMED), 0U);

  // Listeners see the relocation file with the indirect blob GC reason.
  ASSERT_EQ(recorder->Paths(BlobFileCreationReason::kIndirectBlobGC),
            std::vector<std::string>{BlobFileName(dbname_, target)});

  // The end-of-job line names the outcome and the relocated value count.
  ASSERT_EQ(log->Count({"Indirect blob GC job ended: installed",
                        "1 values relocated"}),
            1U);

  ASSERT_GE(idle_reads.load(), 1);
  ASSERT_EQ(since_during_job.load(), 0U);
  ASSERT_EQ(idle_during_job.load(), 0U);
  // The job left no file that GC can pick (the relocation file has no
  // garbage), so the idle time stays 0.
  std::map<std::string, std::string> gc_stats;
  ASSERT_TRUE(
      db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &gc_stats));
  ASSERT_EQ(gc_stats["garbage-bytes-collectable"], "0");
  ASSERT_EQ(gc_stats["idle-micros-with-candidates"], "0");
  uint64_t idle = 1;
  ASSERT_TRUE(db_->GetIntProperty(
      DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &idle));
  ASSERT_EQ(idle, 0U);
}

// Checks the signals of stale jobs. A census mismatch (injected once) makes
// the first job stale before it reads any input, and rebuilds the census. A
// failed install check (injected once) makes the second job stale after it
// read its input. A later job installs. The end-of-job line of each stale job
// says that it installed nothing.
TEST_F(DBBlobBasicTest, IndirectBlobGCStaleJobSignals) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  Statistics* const statistics = options.statistics.get();
  const IndirectBlobGcTickers before(statistics);
  std::atomic<int> checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        if (checks++ == 0) {
          *static_cast<bool*>(arg) = true;
        }
      });
  std::atomic<int> install_checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InstallPrecondition", [&](void* arg) {
        if (install_checks++ == 0) {
          *static_cast<bool*>(arg) = false;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_GE(checks.load(), 2);
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);

  const IndirectBlobGcTickers after(statistics);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CENSUS_MISMATCHES), 1U);
  ASSERT_GE(install_checks.load(), 2);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_JOBS_STALE), 2U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED), 1U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
  // A stale job is not a failure.
  ASSERT_EQ(after.Since(before, BLOB_DB_GC_FAILURES), 0U);
  HistogramData job_micros;
  statistics->histogramData(INDIRECT_BLOB_GC_JOB_MICROS, &job_micros);
  ASSERT_EQ(job_micros.count,
            after.Since(before, INDIRECT_BLOB_GC_JOBS_STARTED));
  ASSERT_GE(log->Count({"Indirect blob GC job ended: stale",
                        "0 inputs read, 0 installed"}),
            1U);
  ASSERT_GE(log->Count({"Indirect blob GC job ended: stale",
                        "1 inputs read, 0 installed"}),
            1U);
  ASSERT_GE(log->Count({"Indirect blob GC job ended: installed",
                        "1 inputs read, 1 installed"}),
            1U);
}

// Checks the signals of a job that ends without an install and without an
// error: an injected live-set validation failure suppresses the only input.
TEST_F(DBBlobBasicTest, IndirectBlobGCNothingInstalledJobSignals) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  Statistics* const statistics = options.statistics.get();
  const IndirectBlobGcTickers before(statistics);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterLiveSet", [](void* arg) {
        *static_cast<Status*>(arg) = Status::Corruption("injected fault");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);

  const IndirectBlobGcTickers after(statistics);
  const uint64_t started = after.Since(before, INDIRECT_BLOB_GC_JOBS_STARTED);
  ASSERT_GE(started, 1U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_NOTHING_INSTALLED),
            started);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_BYTES_RELOCATED), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_BYTES_RECLAIMED), 0U);
  HistogramData job_micros;
  statistics->histogramData(INDIRECT_BLOB_GC_JOB_MICROS, &job_micros);
  ASSERT_EQ(job_micros.count, started);
  ASSERT_GE(log->Count({"Indirect blob GC job ended: nothing installed",
                        "0 inputs read, 0 installed"}),
            1U);
}

// Background: an iterator keeps its column family alive only through the
// SuperVersion it reads. It holds no column family reference of its own. So
// after DropColumnFamily() and DestroyColumnFamilyHandle(), the SuperVersion
// of an open iterator must still keep the column family and all files of its
// Version readable. With blob indirection, that includes the relocation files
// that indirect blob GC wrote and the routes that send old blob file numbers
// to them.
//
// Setup: in column family "gc", indirect blob GC moves the live values of one
// blob file (the origin) into a relocation file. The SST files still name the
// origin, so a read of such a value follows the route from the origin to the
// relocation file (BLOB_DB_INDIRECT_READ_ROUTED goes up). A later flush adds
// plain blob values that need no route. The test reads part of the keys, drops
// the column family, destroys its handle and runs the obsolete file purge.
// Then it reads the rest of the keys, refreshes, and reads all keys again.
//
// Two cases:
// - H1: a Put and a flush after the iterator is created install a newer
//   SuperVersion, so the iterator pins an older SuperVersion.
// - H2: a Put without a flush, so the iterator pins the installed
//   SuperVersion.
// In both cases the refresh sees the Put that came after the iterator.
TEST_F(DBBlobBasicTest, IteratorReadsRelocatedValuesAfterColumnFamilyDrop) {
  const auto key = [](int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "key%02d", i);
    return std::string(buf);
  };
  // Keys 0 to 11 go to the origin blob file. Only keys 3, 7 and 11 stay live,
  // so 9 of the 12 values are garbage, above the default
  // indirect_blob_gc_garbage_ratio (0.5). GC relocates the 3 live values. Keys
  // 12 to 15 are plain blob values that a later flush writes. Key 16 is the
  // Put after the iterator is created.
  constexpr int kOriginKeys = 12;
  constexpr int kPlainKeys = 4;
  constexpr int kLateKey = kOriginKeys + kPlainKeys;
  std::vector<int> live_keys;
  for (int i = 3; i < kOriginKeys; i += 4) {
    live_keys.push_back(i);
  }
  for (int i = kOriginKeys; i < kLateKey; ++i) {
    live_keys.push_back(i);
  }

  for (const bool flush_after_iterator : {true, false}) {
    SCOPED_TRACE(flush_after_iterator ? "H1: older SuperVersion"
                                      : "H2: installed SuperVersion");
    Options options = IndirectBlobGCOptions();
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"gc"}, options);
    ColumnFamilyData* const cfd =
        static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();

    for (int i = 0; i < kOriginKeys; ++i) {
      ASSERT_OK(Put(1, key(i), IndirectBlobGCValue(i)));
    }
    ASSERT_OK(Flush(1));
    const uint64_t origin =
        cfd->current()->storage_info()->GetBlobFiles()[0]->GetBlobFileNumber();
    for (int i = 0; i < kOriginKeys; ++i) {
      if (i % 4 != 3) {
        ASSERT_OK(Delete(1, key(i)));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));
    // Indirect blob GC moves the live values into a relocation file and routes
    // the origin to it. GC is turned off again, so nothing flattens the route.
    ASSERT_OK(db_->SetOptions(handles_[1],
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_OK(db_->SetOptions(handles_[1],
                              {{"disable_auto_compactions", "true"},
                               {"enable_blob_garbage_collection", "false"}}));
    VersionStorageInfo* const storage = cfd->current()->storage_info();
    ASSERT_NE(storage->GetBlobRelocationRouteTarget(origin),
              kInvalidBlobFileNumber);
    ASSERT_FALSE(storage->GetBlobRelocationFiles().empty());
    std::set<uint64_t> relocation_files;
    for (const auto& relocation_file : storage->GetBlobRelocationFiles()) {
      relocation_files.insert(relocation_file->GetFileNumber());
    }
    const auto relocation_files_on_disk = [&]() {
      size_t count = 0;
      for (uint64_t file_number : BlobFilesOnDisk()) {
        count += relocation_files.count(file_number);
      }
      return count;
    };

    for (int i = kOriginKeys; i < kLateKey; ++i) {
      ASSERT_OK(Put(1, key(i), IndirectBlobGCValue(i)));
    }
    ASSERT_OK(Flush(1));

    // Read the first two live keys (3 and 7), which are relocated values. The
    // iterator stays on key 7. Next() loads the value of the key it moves to,
    // so key 11 is read only after the drop.
    std::unique_ptr<Iterator> iter(
        db_->NewIterator(ReadOptions(), handles_[1]));
    iter->SeekToFirst();
    size_t next = 0;
    while (true) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), key(live_keys[next]));
      ASSERT_EQ(iter->value().ToString(), IndirectBlobGCValue(live_keys[next]));
      if (++next == 2) {
        break;
      }
      iter->Next();
    }

    ASSERT_OK(Put(1, key(kLateKey), IndirectBlobGCValue(kLateKey)));
    if (flush_after_iterator) {
      ASSERT_OK(Flush(1));
    }
    ASSERT_OK(db_->DropColumnFamily(handles_[1]));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
    handles_.resize(1);
    dbfull()->TEST_DeleteObsoleteFiles();
    // The iterator's SuperVersion keeps the relocation files on disk.
    ASSERT_EQ(relocation_files_on_disk(), relocation_files.size());

    // The rest of the scan: one more relocated value (key 11), read through
    // the route, then the plain values. The iterator does not see key 16.
    const uint64_t routed_before =
        options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED);
    for (iter->Next(); next < live_keys.size(); ++next, iter->Next()) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), key(live_keys[next]));
      ASSERT_EQ(iter->value().ToString(), IndirectBlobGCValue(live_keys[next]));
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_GT(options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED),
              routed_before);

    // The refresh sees key 16 and still reads the relocated values.
    ASSERT_OK(iter->Refresh());
    std::vector<int> expected = live_keys;
    expected.push_back(kLateKey);
    size_t found = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++found) {
      ASSERT_LT(found, expected.size());
      ASSERT_EQ(iter->key().ToString(), key(expected[found]));
      ASSERT_EQ(iter->value().ToString(), IndirectBlobGCValue(expected[found]));
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(found, expected.size());

    // Deleting the iterator releases the last SuperVersion of the dropped
    // column family, so the purge can delete its relocation files. A queued
    // census job also holds the column family until it runs.
    iter.reset();
    DeleteObsoleteFilesAfterCensus();
    ASSERT_EQ(relocation_files_on_disk(), 0U);
    ASSERT_OK(dbfull()->TEST_GetBGError());
    Close();
  }
}

// An indirect blob GC job that installs nothing writes no MANIFEST record, so
// it must not report an older MANIFEST write error as its own.
// VersionSet::io_status() keeps the first MANIFEST write error until a new
// MANIFEST is written. The test leaves such an error with a failed
// DropColumnFamily(), which sets no background error. Then a GC job runs
// whose only input is suppressed by an injected live-set failure, so the job
// returns OK without a MANIFEST write. The job must set no background error.
TEST_F(DBBlobBasicTest, IndirectBlobGCNothingInstalledIgnoresOldManifestError) {
  Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  CreateColumnFamilies({"dropped"}, options);
  ASSERT_NE(WriteIndirectBlobGCCandidate(/*live_keys=*/1),
            kInvalidBlobFileNumber);

  // Fails one MANIFEST write, after its record is synced, with a
  // non-retryable IOError.
  std::atomic<bool> fail_manifest{true};
  // Set to true when the GC job runs while the old error is still in
  // VersionSet::io_status(), which shows that the test checks the case.
  std::atomic<bool> old_error_at_gc{false};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (fail_manifest.exchange(false)) {
          IOStatus error = IOStatus::IOError("injected MANIFEST error");
          error.SetRetryable(false);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterLiveSet", [&](void* arg) {
        // The GC job does not hold the DB mutex here.
        dbfull()->TEST_LockMutex();
        old_error_at_gc = !dbfull()->GetVersionSet()->io_status().ok();
        dbfull()->TEST_UnlockMutex();
        *static_cast<Status*>(arg) = Status::Corruption("injected fault");
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_EQ(Status::Code::kIOError,
            db_->DropColumnFamily(handles_.back()).code());
  ASSERT_FALSE(fail_manifest.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_TRUE(old_error_at_gc.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
}

// An indirect blob GC job whose own MANIFEST write fails must report that
// error as a MANIFEST write error, not an older MANIFEST write error.
// VersionSet::io_status() keeps the first MANIFEST write error until a new
// MANIFEST is written. The test makes such an error: DropColumnFamily() fails
// its MANIFEST write with a non-retryable IOError, and DropColumnFamily() sets
// no background error. Then the MANIFEST write of a GC job fails with a
// retryable IOError. The job must report its
// own error with the reason kManifestWrite: the result of its metadata commit
// is unknown, and only the new MANIFEST that error recovery writes makes it
// known again. With the reason kCompaction, a retryable error sets no
// background error and starts no recovery, so GC would stay blocked.
TEST_F(DBBlobBasicTest, IndirectBlobGCManifestErrorIgnoresOldManifestError) {
  // Records every background error that the error handler reports. The error
  // handler sets the background error before it calls the listener, so a
  // wait for background work can return first. WaitFor() waits until an error
  // that contains `text` is recorded.
  class BackgroundErrorRecorder : public EventListener {
   public:
    void OnBackgroundError(BackgroundErrorReason reason,
                           Status* bg_error) override {
      std::lock_guard<std::mutex> lock(mutex_);
      errors_.emplace_back(reason, bg_error->ToString());
      cv_.notify_all();
    }

    // The error is retryable, so automatic recovery starts and calls this
    // method. The base method leaves its Status copy unchecked, which fails
    // the ASSERT_STATUS_CHECKED build.
    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      bg_error.PermitUncheckedError();
    }

    // Returns false if no such error is recorded within 10 seconds, a bound
    // far above the time the error handler needs.
    bool WaitFor(const std::string& text) {
      std::unique_lock<std::mutex> lock(mutex_);
      return cv_.wait_for(lock, std::chrono::seconds(10), [&] {
        for (const auto& entry : errors_) {
          if (entry.second.find(text) != std::string::npos) {
            return true;
          }
        }
        return false;
      });
    }
    std::vector<std::pair<BackgroundErrorReason, std::string>> Errors() {
      std::lock_guard<std::mutex> lock(mutex_);
      return errors_;
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::pair<BackgroundErrorReason, std::string>> errors_;
  };
  auto recorder = std::make_shared<BackgroundErrorRecorder>();
  Options options = IndirectBlobGCOptions();
  options.listeners.push_back(recorder);
  DestroyAndReopen(options);
  CreateColumnFamilies({"dropped"}, options);
  ASSERT_NE(WriteIndirectBlobGCCandidate(/*live_keys=*/1),
            kInvalidBlobFileNumber);

  // The next MANIFEST write fails, after its record is synced, with
  // `manifest_error`.
  std::atomic<bool> fail_manifest{false};
  IOStatus manifest_error;
  // Set to true when the GC job runs while the old error is still in
  // VersionSet::io_status(), which shows that the test checks the case.
  std::atomic<bool> old_error_at_gc{false};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("VersionSet::ProcessManifestWrites:AfterSyncManifest",
                          [&](void* arg) {
                            if (fail_manifest.exchange(false)) {
                              *static_cast<IOStatus*>(arg) = manifest_error;
                            }
                          });
  // The GC job does not hold the DB mutex here. It is about to rename its
  // outputs, and Install() takes the mutex later.
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:BeforeRenameOutputs", [&](void*) {
        if (old_error_at_gc.load()) {
          return;
        }
        dbfull()->TEST_LockMutex();
        const bool old_error = !dbfull()->GetVersionSet()->io_status().ok();
        dbfull()->TEST_UnlockMutex();
        if (old_error) {
          manifest_error = IOStatus::IOError("injected gc error");
          manifest_error.SetRetryable(true);
          old_error_at_gc = true;
          fail_manifest = true;
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  manifest_error = IOStatus::IOError("injected old error");
  manifest_error.SetRetryable(false);
  fail_manifest = true;
  ASSERT_EQ(Status::Code::kIOError,
            db_->DropColumnFamily(handles_.back()).code());
  ASSERT_FALSE(fail_manifest.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_TRUE(old_error_at_gc.load());
  ASSERT_FALSE(fail_manifest.load());
  ASSERT_TRUE(recorder->WaitFor("injected gc error"));

  bool own_error_reported = false;
  for (const auto& [reason, error] : recorder->Errors()) {
    ASSERT_EQ(error.find("injected old error"), std::string::npos) << error;
    if (error.find("injected gc error") != std::string::npos) {
      ASSERT_EQ(reason, BackgroundErrorReason::kManifestWrite) << error;
      own_error_reported = true;
    }
  }
  ASSERT_TRUE(own_error_reported);
}

// Checks the signals of a failed job: an injected write error of the output
// fails the job. The job counts in both the indirect blob GC failure ticker
// and the base BLOB_DB_GC_FAILURES ticker, and the error WARN line names
// indirect blob GC.
TEST_F(DBBlobBasicTest, IndirectBlobGCFailedJobSignals) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  Statistics* const statistics = options.statistics.get();
  const IndirectBlobGcTickers before(statistics);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterAddBlobRelocation", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected write fault");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());
  ASSERT_TRUE(HasBlobFile(file_number));
  // TEST_WaitForCompact() returns as soon as the job sets the background
  // error. The job writes its end-of-job line to the LogBuffer of the
  // background thread, and BackgroundCallCompaction() copies that buffer to
  // the LOG only after the error is set, right before it logs "Waiting after
  // background compaction error". Wait for that line, so that the end-of-job
  // line is in the LOG before the checks below.
  ASSERT_TRUE(log->WaitFor(
      {"Waiting after background compaction error", "injected write fault"},
      std::chrono::seconds(30)));

  const IndirectBlobGcTickers after(statistics);
  const uint64_t failed = after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED);
  ASSERT_GE(failed, 1U);
  ASSERT_EQ(after.Since(before, BLOB_DB_GC_FAILURES), failed);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED), 0U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 0U);
  HistogramData job_micros;
  statistics->histogramData(INDIRECT_BLOB_GC_JOB_MICROS, &job_micros);
  ASSERT_EQ(job_micros.count,
            after.Since(before, INDIRECT_BLOB_GC_JOBS_STARTED));
  // The job read its input and installed nothing.
  ASSERT_GE(log->Count({"Indirect blob GC job ended: failed",
                        "1 inputs read, 0 installed"}),
            1U);
  ASSERT_GE(
      log->Count({"[WARN] ",
                  "Indirect blob GC error: IO error: injected write fault"}),
      1U);
  ASSERT_EQ(log->Count({"Compaction error: ", "injected write fault"}), 0U);
}

// Checks the corrupt input signals: a flipped bit in the reference block of
// one input fails only that input. The ticker counts it and an ERROR line
// names the input and the Status, also when the other inputs install.
TEST_F(DBBlobBasicTest, IndirectBlobGCCorruptInputSignals) {
  if (encrypted_env_) {
    // test::CorruptFile() rewrites the whole SST, and the encrypted env gives
    // the new file a new encryption prefix that the open reader does not use.
    ROCKSDB_GTEST_BYPASS("Test corrupts an SST that has an open reader");
    return;
  }
  Options options = IndirectBlobGCOptions();
  // Corrupt SST metadata is skipped whatever paranoid_checks is. The test uses
  // true, the value that turns corrupt blob data into a background error.
  options.paranoid_checks = true;
  // Keep every reference in one SST.
  options.target_file_size_base = 1 << 30;
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // Origin 0 holds many 100-byte values, so its live group spans several
  // reference blocks. Origins 1 and 2 hold four 4 KB values each. Half of
  // origin 0 and three quarters of origins 1 and 2 become garbage.
  for (int o = 0; o < 3; ++o) {
    const int count = o == 0 ? 18000 : 4;
    for (int i = 0; i < count; ++i) {
      ASSERT_OK(
          Put("o" + std::to_string(o) + "-" + Key(i),
              std::string(o == 0 ? 100 : 4096, static_cast<char>('a' + o))));
    }
    ASSERT_OK(Flush());
  }
  std::vector<uint64_t> origins;
  for (const auto& blob_file : cfd->current()->storage_info()->GetBlobFiles()) {
    origins.push_back(blob_file->GetBlobFileNumber());
  }
  ASSERT_EQ(origins.size(), 3U);
  for (int o = 0; o < 3; ++o) {
    const int dead = o == 0 ? 9000 : 3;
    for (int i = 0; i < dead; ++i) {
      ASSERT_OK(Delete("o" + std::to_string(o) + "-" + Key(i)));
    }
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 3U);
  ASSERT_EQ(index.groups[0].group.origin_file_number, origins[0]);
  ASSERT_GE(index.groups[1].start_block, index.groups[0].start_block + 2);
  // Flip one byte in a middle reference block of origin 0.
  ASSERT_OK(test::CorruptFile(
      env_, MakeTableFileName(dbname_, sst->fd.GetNumber()),
      static_cast<int>(index.blocks[index.groups[0].start_block + 1].offset() +
                       1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  Statistics* const statistics = options.statistics.get();
  const IndirectBlobGcTickers before(statistics);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(RouteTarget(origins[0]), kInvalidBlobFileNumber);
  ASSERT_NE(RouteTarget(origins[1]), kInvalidBlobFileNumber);
  ASSERT_NE(RouteTarget(origins[2]), kInvalidBlobFileNumber);

  const IndirectBlobGcTickers after(statistics);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_JOBS_INSTALLED), 1U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 2U);
  // A corrupt input is not a job failure.
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
  ASSERT_GE(log->Count({"[ERROR] ", "Indirect blob GC found corrupt input #" +
                                        std::to_string(origins[0]) +
                                        ": Corruption: "}),
            1U);
  ASSERT_EQ(log->Count({"Indirect blob GC found corrupt input #" +
                        std::to_string(origins[1])}),
            0U);
}

// Background for the corrupt input tests below: indirect blob GC treats two
// kinds of corruption in different ways.
// - Corrupt blob data: a record that fails its checksum, or a header or footer
//   that cannot be read when GC opens the input. GC follows
//   DBOptions::paranoid_checks, like compaction. With paranoid_checks true, the
//   job returns Corruption and the DB gets a background error with reason
//   kCompaction. With paranoid_checks false, GC only skips the file.
// - Corrupt exact SST metadata: GC always skips the file and never sets a
//   background error.
// In both cases GC writes an ERROR line, counts INDIRECT_BLOB_GC_CORRUPT_INPUTS
// and marks the file as corrupt in the census. GC does the same for invalid
// input metadata and for a census mismatch that stays after a rebuild; these
// tests do not cover those two. The property rocksdb.indirect-blob-gc-stats
// shows the marked files (corrupt-input-files and corrupt-input-file-list)
// until the file changes or the census is rebuilt. A marked relocation file
// also leaves the list when the coarse frontier rises.

namespace {

// Records the reason of each background error, so that a test can check which
// reason an error was reported with.
class BackgroundErrorReasonRecorder : public EventListener {
 public:
  const char* Name() const override { return "BackgroundErrorReasonRecorder"; }
  void OnBackgroundError(BackgroundErrorReason reason,
                         Status* /*bg_error*/) override {
    std::lock_guard<std::mutex> lock(mutex_);
    reasons_.push_back(reason);
  }

  // The base method leaves its Status copy unchecked, which fails the
  // ASSERT_STATUS_CHECKED build when automatic recovery starts.
  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* /*auto_recovery*/) override {
    bg_error.PermitUncheckedError();
  }

  std::vector<BackgroundErrorReason> Reasons() {
    std::lock_guard<std::mutex> lock(mutex_);
    return reasons_;
  }

 private:
  std::mutex mutex_;
  std::vector<BackgroundErrorReason> reasons_;
};

}  // namespace

// Helpers for the corrupt input tests: they damage one blob file on disk,
// turn indirect blob GC on and check the outcome.
class DBBlobGCCorruptInputTest : public DBBlobBasicTest {
 protected:
  // Returns the names of the blob files and the temporary files in the DB
  // directory, sorted. A GC output is a temporary file until GC renames it.
  std::vector<std::string> BlobAndTempFilesOnDisk() {
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    std::vector<std::string> result;
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type = kTempFile;
      if (ParseFileName(child, &number, &type) &&
          (type == kBlobFile || type == kTempFile)) {
        result.push_back(child);
      }
    }
    std::sort(result.begin(), result.end());
    return result;
  }

  // IndirectBlobGCOptions() with the given paranoid_checks, statistics, a LOG
  // capture and a background error listener.
  Options CorruptInputOptions(bool paranoid_checks) {
    Options options = IndirectBlobGCOptions();
    options.paranoid_checks = paranoid_checks;
    options.statistics = CreateDBStatistics();
    log_ = std::make_shared<IndirectBlobGcLogCapture>();
    options.info_log = log_;
    errors_ = std::make_shared<BackgroundErrorReasonRecorder>();
    options.listeners.push_back(errors_);
    return options;
  }

  // Flips one bit in the middle of the first copy of `value` in the file. The
  // tests use 4 KB values of one repeated byte, and blob compression is off,
  // so the value bytes appear in the file as they are. After the flip, the
  // record no longer matches its stored checksum.
  Status FlipBitInValue(const std::string& path, const std::string& value) {
    std::string contents;
    Status s = ReadFileToString(env_, path, &contents);
    if (!s.ok()) {
      return s;
    }
    const size_t pos = contents.find(value);
    if (pos == std::string::npos) {
      return Status::NotFound("Value not found in " + path);
    }
    contents[pos + value.size() / 2] ^= 0x01;
    return WriteStringToFile(env_, contents, path, /*should_sync=*/true);
  }

  // Overwrites `count` bytes of the file with 0xff, starting at `offset` from
  // the start of the file, or from the end when `from_end` is true.
  Status OverwriteBytes(const std::string& path, size_t offset, size_t count,
                        bool from_end) {
    std::string contents;
    Status s = ReadFileToString(env_, path, &contents);
    if (!s.ok()) {
      return s;
    }
    if (offset + count > contents.size()) {
      return Status::InvalidArgument("Range is past the end of " + path);
    }
    const size_t start = from_end ? contents.size() - offset - count : offset;
    for (size_t i = 0; i < count; ++i) {
      contents[start + i] = static_cast<char>(0xff);
    }
    return WriteStringToFile(env_, contents, path, /*should_sync=*/true);
  }

  // The indirect blob GC candidates that the census published on the current
  // Version of `cfd`, in pick order.
  std::vector<uint64_t> GcCandidates(ColumnFamilyData* cfd) {
    std::vector<uint64_t> files;
    InstrumentedMutexLock lock(dbfull()->mutex());
    cfd->current()->storage_info()->GetBlobPhysicalFilesForIndirectBlobGC(
        BlobGcCandidateHeap::kMaxSelectedFiles, &files);
    return files;
  }

  std::map<std::string, std::string> GcStats() {
    std::map<std::string, std::string> stats;
    EXPECT_TRUE(
        db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &stats));
    return stats;
  }

  // Waits until corrupt-input-files is `expected`. The census publishes the
  // corrupt files in a background job after the GC job ends, so one wait for
  // the census may not be enough. The round limit only keeps a broken test
  // from hanging.
  void WaitForCorruptInputFiles(const std::string& expected) {
    for (int round = 0; round < 100; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      if (GcStats()["corrupt-input-files"] == expected) {
        return;
      }
      dbfull()->TEST_WaitForCompact().PermitUncheckedError();
    }
    FAIL() << "corrupt-input-files is " << GcStats()["corrupt-input-files"]
           << ", expected " << expected;
  }

  // Turns indirect blob GC on and checks the outcome for one input whose blob
  // data is corrupt.
  // - paranoid_checks true: the job fails with Corruption, the background
  //   error is a Corruption with reason kCompaction.
  // - paranoid_checks false: no background error, and the census lists the
  //   file as corrupt.
  // In both cases the ticker counts the file once and an ERROR line names it.
  void ExpectCorruptBlobDataOutcome(uint64_t file_number,
                                    bool paranoid_checks) {
    Statistics* const statistics = dbfull()->GetOptions().statistics.get();
    const IndirectBlobGcTickers before(statistics);
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    const std::string error_prefix =
        "Indirect blob GC found corrupt input #" + std::to_string(file_number);
    if (paranoid_checks) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      const Status wait_status = dbfull()->TEST_WaitForCompact();
      ASSERT_TRUE(wait_status.IsCorruption()) << wait_status.ToString();
      const Status background_error = dbfull()->TEST_GetBGError();
      ASSERT_TRUE(background_error.IsCorruption())
          << background_error.ToString();
      ASSERT_NE(
          background_error.ToString().find("#" + std::to_string(file_number) +
                                           " has corrupt blob data"),
          std::string::npos)
          << background_error.ToString();
      const std::vector<BackgroundErrorReason> reasons = errors_->Reasons();
      ASSERT_FALSE(reasons.empty());
      ASSERT_EQ(reasons.front(), BackgroundErrorReason::kCompaction);
      // The job writes the ERROR line before it returns, so the line is in
      // the LOG already. The wait only keeps a broken test from hanging.
      ASSERT_TRUE(log_->WaitFor({"[ERROR] ", error_prefix + ": Corruption: "},
                                std::chrono::seconds(30)));
    } else {
      for (int round = 0; round < 3; ++round) {
        dbfull()->TEST_WaitForBlobReferenceCensus();
        ASSERT_OK(dbfull()->TEST_WaitForCompact());
      }
      ASSERT_OK(dbfull()->TEST_GetBGError());
      ASSERT_TRUE(errors_->Reasons().empty());
      ASSERT_GE(log_->Count({"[ERROR] ", error_prefix + ": Corruption: "}), 1U);
      ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("1"));
      ASSERT_EQ(GcStats()["corrupt-input-file-list"],
                std::to_string(file_number));
    }
    const IndirectBlobGcTickers after(statistics);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
  }

  // Writes kIndirectBlobGCKeyCount (4) keys, and lets GC move the last two
  // into a relocation file. Then it deletes one of the two, so that the
  // relocation file is a GC input with half of its bytes as garbage. Returns
  // the relocation file number. Automatic compactions stay off, so GC does
  // not run on the relocation file yet.
  uint64_t WriteRelocationGCCandidate() {
    EXPECT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_garbage_collection", "true"}}));
    for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
      EXPECT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
    }
    EXPECT_OK(Flush());
    ColumnFamilyData* cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const uint64_t origin = cfd->current()
                                ->storage_info()
                                ->GetBlobFiles()
                                .back()
                                ->GetBlobFileNumber();
    for (size_t i = 0; i < 2; ++i) {
      EXPECT_OK(Delete(IndirectBlobGCKey(i)));
    }
    EXPECT_OK(Flush());
    EXPECT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();
    EXPECT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
    const uint64_t relocation_file = RouteTarget(origin);
    EXPECT_NE(relocation_file, kInvalidBlobFileNumber);
    EXPECT_OK(Delete(IndirectBlobGCKey(2)));
    EXPECT_OK(Flush());
    EXPECT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();
    return relocation_file;
  }

  bool HasRelocationFile(uint64_t file_number) {
    return dbfull()
               ->GetVersionSet()
               ->GetColumnFamilySet()
               ->GetDefault()
               ->current()
               ->storage_info()
               ->GetBlobRelocationFileMetaData(file_number) != nullptr;
  }

  std::shared_ptr<IndirectBlobGcLogCapture> log_;
  std::shared_ptr<BackgroundErrorReasonRecorder> errors_;
};

// Checks a corrupt record in a normal blob file input. Corrupt blob data means
// that a user value cannot be read, so GC follows paranoid_checks like
// compaction: with true the DB stops with a compaction background error, and
// with false GC only skips the file and shows it in the property. The file
// stays in both cases.
TEST_F(DBBlobGCCorruptInputTest, CorruptNormalBlobRecordFollowsParanoidChecks) {
  if (encrypted_env_) {
    // The test rewrites a blob file with a plain-text search for a value.
    ROCKSDB_GTEST_BYPASS("Test searches for a value in an encrypted file");
    return;
  }
  for (const bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    DestroyAndReopen(CorruptInputOptions(paranoid_checks));
    // Key 3 is the only live value of the file.
    const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
    ASSERT_OK(FlipBitInValue(BlobFileName(dbname_, file_number),
                             IndirectBlobGCValue(3)));
    ASSERT_NO_FATAL_FAILURE(
        ExpectCorruptBlobDataOutcome(file_number, paranoid_checks));
    ASSERT_TRUE(HasBlobFile(file_number));
    ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
    Close();
  }
}

// Checks a corrupt record in a relocation file input. A relocation file holds
// user values too, so the outcome is the same as for a normal blob file: with
// paranoid_checks true a compaction background error, with false a skip that
// the property shows.
TEST_F(DBBlobGCCorruptInputTest, CorruptRelocationRecordFollowsParanoidChecks) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test searches for a value in an encrypted file");
    return;
  }
  for (const bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    DestroyAndReopen(CorruptInputOptions(paranoid_checks));
    const uint64_t relocation_file = WriteRelocationGCCandidate();
    ASSERT_NE(relocation_file, kInvalidBlobFileNumber);
    // Key 3 is the only live value of the relocation file. GC reads the
    // relocation file with a reader that it opens itself, so no cached value
    // hides the flipped bit.
    ASSERT_OK(FlipBitInValue(BlobFileName(dbname_, relocation_file),
                             IndirectBlobGCValue(3)));
    ASSERT_NO_FATAL_FAILURE(
        ExpectCorruptBlobDataOutcome(relocation_file, paranoid_checks));
    ASSERT_TRUE(HasRelocationFile(relocation_file));
    Close();
  }
}

// Checks a relocation file input whose location entries overlap: a sync point
// in the relocation reader points the second live value at the record of the
// first. The reader reports Corruption for the second value, so GC handles it
// as corrupt blob data and follows paranoid_checks: with true the job fails
// with Corruption, with false GC only skips the file. In both cases GC counts
// the input in INDIRECT_BLOB_GC_CORRUPT_INPUTS and counts no failed job.
TEST_F(DBBlobGCCorruptInputTest, OverlappingRelocationEntriesAreCorrupt) {
  for (const bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = CorruptInputOptions(paranoid_checks);
    // The relocation file keeps 3 of its 4 values, so its exact garbage ratio
    // is about 0.25. The test uses a lower threshold.
    options.indirect_blob_gc_garbage_ratio = 0.2;
    options.enable_blob_garbage_collection = true;
    DestroyAndReopen(options);
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    // Keys 0 to 5 go to one normal blob file. GC moves keys 2 to 5 to a
    // relocation file. Then key 2 is deleted.
    for (int i = 0; i < 6; ++i) {
      ASSERT_OK(Put("key" + std::to_string(i),
                    std::string(4096, static_cast<char>('a' + i))));
    }
    ASSERT_OK(Flush());
    const uint64_t origin = cfd->current()
                                ->storage_info()
                                ->GetBlobFiles()
                                .back()
                                ->GetBlobFileNumber();
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(Delete("key" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
    const uint64_t relocation_file = RouteTarget(origin);
    ASSERT_NE(relocation_file, kInvalidBlobFileNumber);
    ASSERT_OK(Delete("key2"));
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();

    std::atomic<int> changed{0};
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "BlobRelocationFileReader::MultiGetStoredBlobs:FoundIndexes",
        [&](void* arg) {
          auto* const indexes = static_cast<std::vector<BlobIndex>*>(arg);
          if (indexes->size() >= 2 && changed++ == 0) {
            (*indexes)[1] = (*indexes)[0];
          }
        });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    Statistics* const statistics = options.statistics.get();
    const IndirectBlobGcTickers before(statistics);
    const Status s =
        dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {relocation_file});
    ASSERT_EQ(changed.load(), 1);
    if (paranoid_checks) {
      ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
    } else {
      ASSERT_OK(s);
    }
    const IndirectBlobGcTickers after(statistics);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED),
              paranoid_checks ? 1U : 0U);
    ASSERT_EQ(log_->Count({"Indirect blob GC internal error"}), 0U);
    ASSERT_GE(log_->Count({"[ERROR] ",
                           "Indirect blob GC found corrupt input #" +
                               std::to_string(relocation_file),
                           "location entries overlap"}),
              1U);
    ASSERT_TRUE(HasRelocationFile(relocation_file));
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    ASSERT_EQ(Get("key5"), std::string(4096, 'f'));
    Close();
  }
}

// A value read that fails with InvalidArgument means that the blob reader
// rejected the read request. DecideInputs() already rejects live values that
// overlap, so only a GC programming check returns it. It is a GC internal
// error, not corrupt data. A sync point makes the first value read of the job
// fail with InvalidArgument, or with Corruption for comparison. The batch read
// path (4 KB values) and the streaming path (2 MB values, above the 1 MB batch
// limit) follow the same rules:
// - InvalidArgument, with both values of paranoid_checks: the job returns OK,
//   so the caller sets no background error. GC writes an "internal error"
//   ERROR line, counts the job in INDIRECT_BLOB_GC_JOBS_FAILED and
//   BLOB_DB_GC_FAILURES, does not count INDIRECT_BLOB_GC_CORRUPT_INPUTS, and
//   suppresses the input, so the next census publish does not offer it.
// - Corruption: with paranoid_checks true the job fails with Corruption; with
//   false GC only skips the input. GC counts the input in
//   INDIRECT_BLOB_GC_CORRUPT_INPUTS and writes a corrupt-input ERROR line.
// In all cases GC installs nothing and keeps the file.
TEST_F(DBBlobGCCorruptInputTest, RejectedValueReadIsInternalError) {
  constexpr size_t kLargeValueSize = 2 * 1024 * 1024;
  for (int test_case = 0; test_case < 8; ++test_case) {
    const bool rejected = (test_case & 4) == 0;
    const Status injected_status =
        rejected ? Status::InvalidArgument("injected bad read")
                 : Status::Corruption("injected bad read");
    const bool streamed = (test_case & 2) != 0;
    const bool paranoid_checks = (test_case & 1) != 0;
    SCOPED_TRACE(injected_status.ToString() +
                 " streamed=" + std::to_string(streamed) +
                 " paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = CorruptInputOptions(paranoid_checks);
    // Half of the values become garbage. File overhead keeps the exact garbage
    // ratio a little below 0.5, so the test uses a lower threshold.
    options.indirect_blob_gc_garbage_ratio = 0.25;
    options.enable_blob_garbage_collection = true;
    DestroyAndReopen(options);
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const size_t value_size = streamed ? kLargeValueSize : 4096;
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put("key" + std::to_string(i),
                    std::string(value_size, static_cast<char>('a' + i))));
    }
    ASSERT_OK(Flush());
    const uint64_t file_number = cfd->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(Delete("key" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_EQ(GcCandidates(cfd), std::vector<uint64_t>{file_number});

    std::atomic<int> injected{0};
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:BatchReadStatuses", [&](void* arg) {
          auto* const statuses = static_cast<std::vector<Status>*>(arg);
          if (!statuses->empty() && injected++ == 0) {
            (*statuses)[0] = injected_status;
          }
        });
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:StreamSourceStatus",
                            [&](void* arg) {
                              if (injected++ == 0) {
                                *static_cast<Status*>(arg) = injected_status;
                              }
                            });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    Statistics* const statistics = options.statistics.get();
    const IndirectBlobGcTickers before(statistics);
    const std::vector<std::string> files_before = BlobAndTempFilesOnDisk();
    const Status s = dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_number});
    ASSERT_EQ(injected.load(), 1);
    // The failed output is deleted. On the streaming path the source has
    // already given every value byte to the output when the injected status
    // fails it, so this also checks that a partial output never stays.
    ASSERT_EQ(BlobAndTempFilesOnDisk(), files_before);
    const IndirectBlobGcTickers after(statistics);
    if (rejected) {
      ASSERT_OK(s);
      ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 0U);
      ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 1U);
      ASSERT_EQ(after.Since(before, BLOB_DB_GC_FAILURES), 1U);
      ASSERT_EQ(log_->Count(
                    {"[ERROR] ", "Indirect blob GC internal error on input #" +
                                     std::to_string(file_number) +
                                     ": Invalid argument: injected bad read"}),
                1U);
      ASSERT_EQ(log_->Count({"Indirect blob GC found corrupt input"}), 0U);
      ASSERT_EQ(log_->Count({"corrupt blob data"}), 0U);
    } else {
      if (paranoid_checks) {
        ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
        ASSERT_NE(s.ToString().find("#" + std::to_string(file_number) +
                                    " has corrupt blob data"),
                  std::string::npos)
            << s.ToString();
      } else {
        ASSERT_OK(s);
      }
      ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
      ASSERT_GE(log_->Count({"[ERROR] ",
                             "Indirect blob GC found corrupt input #" +
                                 std::to_string(file_number) + ": Corruption: ",
                             "injected bad read"}),
                1U);
    }
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 0U);
    ASSERT_TRUE(HasBlobFile(file_number));
    ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    // The census publishes the suppression in a background job after the GC
    // job ends.
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_TRUE(GcCandidates(cfd).empty());
    ASSERT_EQ(Get("key3"), std::string(value_size, 'd'));
    Close();
  }
}

// Two live values of one origin that overlap mean that the exact references
// in the SSTs are inconsistent. GC finds this from the finalized live set,
// before it reads any stored bytes, and handles it like a bad reference block
// in an SST: it suppresses the input, writes a corrupt-input ERROR line and
// counts INDIRECT_BLOB_GC_CORRUPT_INPUTS, and it never fails the job, with
// both values of paranoid_checks. The live set cannot hold an overlap in a
// correct DB, so a sync point changes the finalized live values. GC reads the
// whole record of a value (record header and user key, then the value), so
// the cases are:
//   kValueOverlap:      the second value starts 1 byte before the end of the
//                       first value.
//   kRecordOverlap:     the second value starts 1 byte after the end of the
//                       first value, so only its record overlaps the first
//                       value.
//   kSmallOverhead:     the record_overhead of the first value is 1 byte
//                       smaller than the record header.
//   kOverheadPastStart: the record_overhead of the first value is larger than
//                       its offset, so its record would start before the
//                       file.
TEST_F(DBBlobGCCorruptInputTest, OverlappingLiveValuesAreCorruptMetadata) {
  enum Case {
    kValueOverlap,
    kRecordOverlap,
    kSmallOverhead,
    kOverheadPastStart
  };
  for (int test_case = 0; test_case < 8; ++test_case) {
    const Case change = static_cast<Case>(test_case / 2);
    const bool paranoid_checks = (test_case & 1) != 0;
    SCOPED_TRACE("case=" + std::to_string(change) +
                 " paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = CorruptInputOptions(paranoid_checks);
    // Half of the values become garbage. File overhead keeps the exact garbage
    // ratio a little below 0.5, so the test uses a lower threshold.
    options.indirect_blob_gc_garbage_ratio = 0.25;
    options.enable_blob_garbage_collection = true;
    DestroyAndReopen(options);
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put("key" + std::to_string(i),
                    std::string(4096, static_cast<char>('a' + i))));
    }
    ASSERT_OK(Flush());
    const uint64_t file_number = cfd->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(Delete("key" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();

    int changed = 0;
    int reads = 0;
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:FinalizedLiveSet", [&](void* arg) {
          // The live set owns its values and is not const; references() only
          // gives a const view of them.
          auto& values = const_cast<std::vector<BlobRelocationLiveValue>&>(
              static_cast<BlobRelocationLiveSet*>(arg)->references());
          ASSERT_EQ(values.size(), 2U);
          // The sort order stays the same in every case.
          const uint64_t first_end =
              values[0].original_value_offset + values[0].stored_value_size;
          switch (change) {
            case kValueOverlap:
              values[1].original_value_offset = first_end - 1;
              break;
            case kRecordOverlap:
              values[1].original_value_offset = first_end + 1;
              break;
            case kSmallOverhead:
              values[0].record_overhead = BlobLogRecord::kHeaderSize - 1;
              break;
            case kOverheadPastStart:
              values[0].record_overhead =
                  static_cast<uint32_t>(values[0].original_value_offset + 1);
              break;
          }
          ++changed;
        });
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:BatchReadStatuses",
                            [&](void* /*arg*/) { ++reads; });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    Statistics* const statistics = options.statistics.get();
    const IndirectBlobGcTickers before(statistics);
    ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_number}));
    ASSERT_EQ(changed, 1);
    ASSERT_EQ(reads, 0);
    const IndirectBlobGcTickers after(statistics);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 0U);
    const char* const expected_message =
        change == kValueOverlap || change == kRecordOverlap
            ? "Overlapping live blob values"
            : "Live blob value has an invalid record size";
    ASSERT_EQ(log_->Count({"[ERROR] ",
                           "Indirect blob GC found corrupt input #" +
                               std::to_string(file_number) + ": Corruption: ",
                           expected_message}),
              1U);
    ASSERT_TRUE(HasBlobFile(file_number));
    ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("1"));
    ASSERT_EQ(GcStats()["corrupt-input-file-list"],
              std::to_string(file_number));
    ASSERT_EQ(Get("key3"), std::string(4096, 'd'));
    Close();
  }
}

// One read batch holds both corrupt blob data and a record whose sizes do not
// match the exact reference metadata. Corrupt blob data decides, so that it
// still follows paranoid_checks: with paranoid_checks true the job fails with
// Corruption and sets a background error. Keys 2 and 3 (4 KB values) are the
// live values, so they are read in one batch. Key 3 gets a flipped bit, and a
// sync point makes the stored size of key 2 1 byte smaller after the live set
// is finalized.
TEST_F(DBBlobGCCorruptInputTest, CorruptDataOutranksMetadataMismatchInBatch) {
  if (encrypted_env_) {
    // The test rewrites a blob file with a plain-text search for a value.
    ROCKSDB_GTEST_BYPASS("Test searches for a value in an encrypted file");
    return;
  }
  DestroyAndReopen(CorruptInputOptions(/*paranoid_checks=*/true));
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/2);
  ASSERT_OK(FlipBitInValue(BlobFileName(dbname_, file_number),
                           IndirectBlobGCValue(3)));
  int changed = 0;
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:FinalizedLiveSet", [&](void* arg) {
        // The live set owns its values and is not const; references() only
        // gives a const view of them.
        auto& values = const_cast<std::vector<BlobRelocationLiveValue>&>(
            static_cast<BlobRelocationLiveSet*>(arg)->references());
        if (changed++ == 0) {
          ASSERT_EQ(values.size(), 2U);
          --values[0].stored_value_size;
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(
      ExpectCorruptBlobDataOutcome(file_number, /*paranoid_checks=*/true));
  ASSERT_EQ(changed, 1);
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  Close();
}

// GC reads the whole record of each value of a normal blob file and checks
// that the record's key size and value size match the exact reference
// metadata. A record whose header CRC is good but whose value size differs is
// corrupt exact SST metadata, not corrupt blob data: GC suppresses the input,
// writes a corrupt-input ERROR line and counts INDIRECT_BLOB_GC_CORRUPT_INPUTS,
// and it never fails the job, with both values of paranoid_checks. The live
// set cannot hold a wrong size in a correct DB, so a sync point makes the
// stored size of the first live value 1 byte smaller. The batch read path
// (4 KB values) and the streaming path (2 MB values, above the 1 MB batch
// limit) follow the same rule. GC installs nothing, keeps the file, and leaves
// no output file on disk.
TEST_F(DBBlobGCCorruptInputTest, RecordSizeMismatchIsCorruptMetadata) {
  constexpr size_t kLargeValueSize = 2 * 1024 * 1024;
  for (int test_case = 0; test_case < 4; ++test_case) {
    const bool streamed = (test_case & 2) != 0;
    const bool paranoid_checks = (test_case & 1) != 0;
    SCOPED_TRACE("streamed=" + std::to_string(streamed) +
                 " paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = CorruptInputOptions(paranoid_checks);
    // Half of the values become garbage. File overhead keeps the exact garbage
    // ratio a little below 0.5, so the test uses a lower threshold.
    options.indirect_blob_gc_garbage_ratio = 0.25;
    options.enable_blob_garbage_collection = true;
    DestroyAndReopen(options);
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const size_t value_size = streamed ? kLargeValueSize : 4096;
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put("key" + std::to_string(i),
                    std::string(value_size, static_cast<char>('a' + i))));
    }
    ASSERT_OK(Flush());
    const uint64_t file_number = cfd->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(Delete("key" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();

    int changed = 0;
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:FinalizedLiveSet", [&](void* arg) {
          // The live set owns its values and is not const; references() only
          // gives a const view of them.
          auto& values = const_cast<std::vector<BlobRelocationLiveValue>&>(
              static_cast<BlobRelocationLiveSet*>(arg)->references());
          ASSERT_EQ(values.size(), 2U);
          --values[0].stored_value_size;
          ++changed;
        });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    Statistics* const statistics = options.statistics.get();
    const IndirectBlobGcTickers before(statistics);
    const std::vector<std::string> files_before = BlobAndTempFilesOnDisk();
    ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_number}));
    ASSERT_EQ(changed, 1);
    const IndirectBlobGcTickers after(statistics);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_KEYS_RELOCATED), 0U);
    ASSERT_EQ(log_->Count({"[ERROR] ",
                           "Indirect blob GC found corrupt input #" +
                               std::to_string(file_number) + ": Corruption: ",
                           "does not match the blob record"}),
              1U);
    ASSERT_EQ(log_->Count({"corrupt blob data"}), 0U);
    ASSERT_EQ(BlobAndTempFilesOnDisk(), files_before);
    ASSERT_TRUE(HasBlobFile(file_number));
    ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("1"));
    ASSERT_EQ(Get("key3"), std::string(value_size, 'd'));
    Close();
  }
}

// A backup holds the table and blob files of the DB (LiveFilesPinRequest), and
// re-enables file deletions before it copies them, only if the DB pinned every
// listed table and blob file. Relocation files are listed as blob files, so
// they must be pinned too. Here indirect blob GC removes a relocation file from
// the Version after deletions are re-enabled. The backup must still copy it,
// and the restored DB must read the value that it holds.
TEST_F(DBBlobBasicTest, PinnedBackupKeepsRelocationFileThatGcRemoves) {
  Options options = IndirectBlobGCOptions();
  // Indirect blob GC runs only with blob GC on. Auto compactions stay off,
  // so GC runs only when the test calls it.
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // Keys 0 to 3 go to one normal blob file. GC moves keys 2 and 3 to a
  // relocation file. Then key 2 is deleted, so key 3 is the only live value
  // of the relocation file, and the relocation file is a GC input.
  for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
  }
  ASSERT_OK(Flush());
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .back()
                              ->GetBlobFileNumber();
  for (size_t i = 0; i < 2; ++i) {
    ASSERT_OK(Delete(IndirectBlobGCKey(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  const uint64_t relocation = RouteTarget(origin);
  ASSERT_NE(relocation, kInvalidBlobFileNumber);
  ASSERT_OK(Delete(IndirectBlobGCKey(2)));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();

  // This sync point runs only on the pinned path, right after the backup
  // re-enables file deletions and before it copies table and blob files.
  int pinned_path_runs = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BackupEngineImpl::CreateNewBackupWithMetadata:"
      "FileDeletionsEnabledBeforeTableFiles",
      [&](void* /*arg*/) {
        ++pinned_path_runs;
        ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {relocation}));
        ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                      relocation),
                  nullptr);
        dbfull()->TEST_DeleteObsoleteFiles();
        EXPECT_OK(env_->FileExists(BlobFileName(dbname_, relocation)));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const std::string backup_dir = dbname_ + "_backup";
  const std::string restore_dir = dbname_ + "_restore";
  ASSERT_OK(DestroyDir(env_, backup_dir));
  BackupEngine* raw_engine = nullptr;
  ASSERT_OK(
      BackupEngine::Open(env_, BackupEngineOptions(backup_dir), &raw_engine));
  std::unique_ptr<BackupEngine> engine(raw_engine);
  ASSERT_OK(engine->CreateNewBackup(db_.get()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(pinned_path_runs, 1);
  // The backup released its pin, so the purge now deletes the file.
  DeleteObsoleteFilesAfterCensus();
  ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, relocation)).IsNotFound());

  Close();
  ASSERT_OK(DestroyDir(env_, restore_dir));
  ASSERT_OK(engine->RestoreDBFromLatestBackup(restore_dir, restore_dir));
  ASSERT_OK(env_->FileExists(BlobFileName(restore_dir, relocation)));
  std::unique_ptr<DB> restored;
  ASSERT_OK(DB::Open(options, restore_dir, &restored));
  for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
    std::string value;
    const Status s = restored->Get(ReadOptions(), IndirectBlobGCKey(i), &value);
    if (i == 3) {
      ASSERT_OK(s);
      ASSERT_EQ(value, IndirectBlobGCValue(i));
    } else {
      ASSERT_TRUE(s.IsNotFound()) << i;
    }
  }
  restored.reset();
  ASSERT_OK(DestroyDir(env_, restore_dir));
  ASSERT_OK(DestroyDir(env_, backup_dir));
}

// Checks that a corrupt record fails only its own input when paranoid_checks
// is false. Three blob files are GC inputs, and the second one has a corrupt
// live value. GC skips that file and still relocates the other two, maybe in a
// later job. With paranoid_checks true the same record stops the DB with a
// compaction background error, and the corrupt file is not relocated.
TEST_F(DBBlobGCCorruptInputTest,
       CorruptBlobRecordStaysLocalOnlyWithoutParanoid) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test searches for a value in an encrypted file");
    return;
  }
  for (const bool paranoid_checks : {false, true}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    DestroyAndReopen(CorruptInputOptions(paranoid_checks));
    // Each origin gets four 4 KB values with a byte of its own, and three of
    // the four values become garbage. The live value of origin o is key 3 of
    // that origin.
    const auto key = [](int o, int i) {
      return "o" + std::to_string(o) + "-key" + std::to_string(i);
    };
    const auto value = [](int o, int i) {
      return std::string(4096, static_cast<char>('a' + 4 * o + i));
    };
    std::vector<uint64_t> origins;
    for (int o = 0; o < 3; ++o) {
      for (int i = 0; i < 4; ++i) {
        ASSERT_OK(Put(key(o, i), value(o, i)));
      }
      ASSERT_OK(Flush());
      origins.push_back(dbfull()
                            ->GetVersionSet()
                            ->GetColumnFamilySet()
                            ->GetDefault()
                            ->current()
                            ->storage_info()
                            ->GetBlobFiles()
                            .back()
                            ->GetBlobFileNumber());
    }
    for (int o = 0; o < 3; ++o) {
      for (int i = 0; i < 3; ++i) {
        ASSERT_OK(Delete(key(o, i)));
      }
    }
    ASSERT_OK(Flush());
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_OK(FlipBitInValue(BlobFileName(dbname_, origins[1]), value(1, 3)));

    ASSERT_NO_FATAL_FAILURE(
        ExpectCorruptBlobDataOutcome(origins[1], paranoid_checks));
    ASSERT_EQ(RouteTarget(origins[1]), kInvalidBlobFileNumber);
    ASSERT_TRUE(HasBlobFile(origins[1]));
    if (!paranoid_checks) {
      ASSERT_NE(RouteTarget(origins[0]), kInvalidBlobFileNumber);
      ASSERT_NE(RouteTarget(origins[2]), kInvalidBlobFileNumber);
      ASSERT_EQ(Get(key(0, 3)), value(0, 3));
      ASSERT_EQ(Get(key(2, 3)), value(2, 3));
    }
    Close();
  }
}

// Checks a blob file that GC cannot open: a damaged header of a normal blob
// file, and a damaged footer of a relocation file. The file data cannot be
// read at all, so this is corrupt blob data with the same two outcomes as a
// corrupt record. The DB is reopened after the damage, so that no reader that
// was opened earlier is in the blob file cache.
TEST_F(DBBlobGCCorruptInputTest,
       CorruptHeaderOrFooterAtOpenFollowsParanoidChecks) {
  if (encrypted_env_) {
    // The encrypted env keeps a prefix at the start of the file, so the
    // offsets of the header and footer are not the plain-text offsets.
    ROCKSDB_GTEST_BYPASS("Test overwrites plain-text file offsets");
    return;
  }
  for (const bool relocation : {false, true}) {
    for (const bool paranoid_checks : {true, false}) {
      SCOPED_TRACE("relocation=" + std::to_string(relocation) +
                   " paranoid_checks=" + std::to_string(paranoid_checks));
      const Options options = CorruptInputOptions(paranoid_checks);
      DestroyAndReopen(options);
      uint64_t file_number = kInvalidBlobFileNumber;
      if (relocation) {
        file_number = WriteRelocationGCCandidate();
      } else {
        file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
      }
      ASSERT_NE(file_number, kInvalidBlobFileNumber);
      Close();
      // A normal blob file starts with the magic number of its header. A
      // relocation file is a block-based table, and it ends with the magic
      // number of its footer (8 bytes).
      ASSERT_OK(OverwriteBytes(BlobFileName(dbname_, file_number),
                               /*offset=*/0, /*count=*/4,
                               /*from_end=*/relocation));
      Reopen(options);
      ASSERT_NO_FATAL_FAILURE(
          ExpectCorruptBlobDataOutcome(file_number, paranoid_checks));
      if (relocation) {
        ASSERT_TRUE(HasRelocationFile(file_number));
      } else {
        ASSERT_TRUE(HasBlobFile(file_number));
      }
      Close();
    }
  }
}

// Checks corrupt exact SST metadata with paranoid_checks true. The blob data
// is still readable, and compaction does not read this metadata, so GC only
// skips the input: no background error, one ticker count, and the property
// lists the blob file.
TEST_F(DBBlobGCCorruptInputTest, CorruptSstMetadataNeverSetsBackgroundError) {
  if (encrypted_env_) {
    // test::CorruptFile() rewrites the whole SST, and the encrypted env gives
    // the new file a new encryption prefix that the open reader does not use.
    ROCKSDB_GTEST_BYPASS("Test corrupts an SST that has an open reader");
    return;
  }
  DestroyAndReopen(CorruptInputOptions(/*paranoid_checks=*/true));
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 1U);
  ASSERT_EQ(index.groups[0].group.origin_file_number, file_number);
  // Flip one byte in the reference block of the only group.
  ASSERT_OK(test::CorruptFile(
      env_, MakeTableFileName(dbname_, sst->fd.GetNumber()),
      static_cast<int>(index.blocks[index.groups[0].start_block].offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  Statistics* const statistics = dbfull()->GetOptions().statistics.get();
  const IndirectBlobGcTickers before(statistics);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_TRUE(errors_->Reasons().empty());
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_TRUE(HasBlobFile(file_number));
  const IndirectBlobGcTickers after(statistics);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 1U);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_JOBS_FAILED), 0U);
  ASSERT_GE(log_->Count({"[ERROR] ", "Indirect blob GC found corrupt input #" +
                                         std::to_string(file_number) +
                                         ": Corruption: "}),
            1U);
  ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("1"));
  ASSERT_EQ(GcStats()["corrupt-input-file-list"], std::to_string(file_number));
}

// Checks an SST that cannot be opened while GC reads its blob references. A
// sync point makes the open fail with Corruption, the way a bad footer would.
// An SST that cannot be opened means that user data is damaged, so GC follows
// paranoid_checks like compaction: with true the job fails with a Corruption
// background error (kCompaction); with false GC skips the blob files that the
// SST references. The blob files are not corrupt, so
// INDIRECT_BLOB_GC_CORRUPT_INPUTS stays 0 in both cases, and an ERROR line
// names the SST. The callback is armed after the census is ready, so only the
// GC job sees the failed open.
TEST_F(DBBlobGCCorruptInputTest, SstOpenFailureFollowsParanoidChecks) {
  for (const bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    DestroyAndReopen(CorruptInputOptions(paranoid_checks));
    const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const FileMetaData* const sst = OnlySstForTest(cfd);
    ASSERT_NE(sst, nullptr);
    const uint64_t sst_number = sst->fd.GetNumber();
    dbfull()->TEST_WaitForBlobReferenceCensus();

    std::atomic<int> failed_opens{0};
    SyncPoint::GetInstance()->SetCallBack(
        "TableCache::GetBlobReferenceReader:Lookup", [&](void* arg) {
          ++failed_opens;
          *static_cast<Status*>(arg) = Status::Corruption("bad SST footer");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    auto cleanup = Defer([] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });
    Statistics* const statistics = dbfull()->GetOptions().statistics.get();
    const IndirectBlobGcTickers before(statistics);
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    for (int round = 0; round < 3; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      dbfull()->TEST_WaitForCompact().PermitUncheckedError();
    }
    ASSERT_GE(failed_opens.load(), 1);
    const Status background_error = dbfull()->TEST_GetBGError();
    if (paranoid_checks) {
      ASSERT_TRUE(background_error.IsCorruption())
          << background_error.ToString();
      ASSERT_NE(background_error.ToString().find("cannot open SST #" +
                                                 std::to_string(sst_number)),
                std::string::npos)
          << background_error.ToString();
      const std::vector<BackgroundErrorReason> reasons = errors_->Reasons();
      ASSERT_FALSE(reasons.empty());
      ASSERT_EQ(reasons.front(), BackgroundErrorReason::kCompaction);
    } else {
      ASSERT_OK(background_error);
      ASSERT_TRUE(errors_->Reasons().empty());
    }
    ASSERT_TRUE(HasBlobFile(file_number));
    ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
    const IndirectBlobGcTickers after(statistics);
    ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 0U);
    ASSERT_GE(log_->Count({"[ERROR] ", "Indirect blob GC cannot open SST #" +
                                           std::to_string(sst_number)}),
              1U);
  }
}

// Checks a job that finds corrupt SST metadata and then ends stale on a census
// mismatch (injected through a sync point). The job ends before it decides its
// inputs, but it still reports the corrupt input: an ERROR line and one count
// in INDIRECT_BLOB_GC_CORRUPT_INPUTS. The mismatch rebuilds the census, which
// ends the suppression, so the next job finds the corruption again and reports
// it a second time. After that, the property lists the file and no more job
// picks it.
TEST_F(DBBlobGCCorruptInputTest, CorruptSstMetadataReportedOnStaleJob) {
  if (encrypted_env_) {
    // test::CorruptFile() rewrites the whole SST, and the encrypted env gives
    // the new file a new encryption prefix that the open reader does not use.
    ROCKSDB_GTEST_BYPASS("Test corrupts an SST that has an open reader");
    return;
  }
  DestroyAndReopen(CorruptInputOptions(/*paranoid_checks=*/true));
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 1U);
  ASSERT_OK(test::CorruptFile(
      env_, MakeTableFileName(dbname_, sst->fd.GetNumber()),
      static_cast<int>(index.blocks[index.groups[0].start_block].offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  // The first job's census check reports a mismatch, so that job ends stale.
  std::atomic<int> checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        if (checks++ == 0) {
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Statistics* const statistics = dbfull()->GetOptions().statistics.get();
  const IndirectBlobGcTickers before(statistics);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("1"));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_GE(checks.load(), 1);
  const IndirectBlobGcTickers after(statistics);
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CENSUS_MISMATCHES), 1U);
  ASSERT_GE(after.Since(before, INDIRECT_BLOB_GC_JOBS_STALE), 1U);
  // One report from the stale job and one from the job after the rebuild.
  ASSERT_EQ(after.Since(before, INDIRECT_BLOB_GC_CORRUPT_INPUTS), 2U);
  ASSERT_EQ(log_->Count({"[ERROR] ", "Indirect blob GC found corrupt input #" +
                                         std::to_string(file_number) +
                                         ": Corruption: "}),
            2U);
  ASSERT_EQ(GcStats()["corrupt-input-file-list"], std::to_string(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_TRUE(HasBlobFile(file_number));
}

// Checks when a file leaves the corrupt file list of the property. The census
// keeps the mark only while the file is unchanged and the census is not
// rebuilt:
// 1. GC skips a file with a corrupt record (paranoid_checks false).
// 2. A reopen rebuilds the census, so the list is empty.
// 3. GC skips the file again. Then the corrupt value is deleted, so the file
//    changes. The mark goes away, and GC relocates the other live value.
TEST_F(DBBlobGCCorruptInputTest, CorruptInputListClearsOnRebuildOrChange) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test searches for a value in an encrypted file");
    return;
  }
  const Options options = CorruptInputOptions(/*paranoid_checks=*/false);
  DestroyAndReopen(options);
  // Keys 2 and 3 are live. Key 2 gets the corrupt record.
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/2);
  ASSERT_OK(FlipBitInValue(BlobFileName(dbname_, file_number),
                           IndirectBlobGCValue(2)));
  ASSERT_NO_FATAL_FAILURE(
      ExpectCorruptBlobDataOutcome(file_number, /*paranoid_checks=*/false));

  // The options turn automatic compactions off, so no GC job runs after the
  // reopen.
  Reopen(options);
  ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("0"));
  ASSERT_EQ(GcStats()["corrupt-input-file-list"], "");

  ASSERT_NO_FATAL_FAILURE(
      ExpectCorruptBlobDataOutcome(file_number, /*paranoid_checks=*/false));
  ASSERT_OK(Delete(IndirectBlobGCKey(2)));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(WaitForCorruptInputFiles("0"));
  ASSERT_EQ(GcStats()["corrupt-input-file-list"], "");
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(Get(IndirectBlobGCKey(3)), IndirectBlobGCValue(3));
}

// Checks the idle time signals. Candidates exist and the options let GC run,
// but a sync point keeps every GC pick from starting a job. The idle time
// property grows with the DB clock and equals the idle-micros-with-candidates
// map key. DumpStats() writes a WARN line only when the idle time is longer
// than stats_dump_period_sec.
TEST_F(DBBlobBasicTest, IndirectBlobGCIdleTimeSignals) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  // 60 s is an example period; the test moves the clock past it.
  constexpr unsigned int kStatsPeriodSec = 60;
  options.stats_dump_period_sec = kStatsPeriodSec;
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:IndirectBlobGCCandidates",
      [](void* arg) { static_cast<std::vector<uint64_t>*>(arg)->clear(); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  const auto read_idle = [&](uint64_t* property, uint64_t* map_key) {
    ASSERT_TRUE(db_->GetIntProperty(
        DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, property));
    std::map<std::string, std::string> gc_stats;
    ASSERT_TRUE(
        db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &gc_stats));
    ASSERT_NE(gc_stats["tracked-files"], "0");
    *map_key = std::stoull(gc_stats["idle-micros-with-candidates"]);
  };
  const std::vector<std::string> warn{"[WARN] ",
                                      "Indirect blob GC has had candidates"};
  uint64_t idle = 0;
  uint64_t idle_key = 0;
  ASSERT_NO_FATAL_FAILURE(read_idle(&idle, &idle_key));
  ASSERT_EQ(idle, idle_key);
  // The idle time is shorter than the stats period: no WARN line.
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);

  // 30 s is half of the period: still no WARN line.
  clock->Advance(uint64_t{kStatsPeriodSec / 2} * 1000 * 1000);
  uint64_t half_period_idle = 0;
  ASSERT_NO_FATAL_FAILURE(read_idle(&half_period_idle, &idle_key));
  ASSERT_EQ(half_period_idle, idle_key);
  ASSERT_EQ(half_period_idle - idle, uint64_t{kStatsPeriodSec / 2} * 1000000);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);

  // Past the period, DumpStats() warns once per call.
  clock->Advance(uint64_t{kStatsPeriodSec} * 1000 * 1000);
  uint64_t long_idle = 0;
  ASSERT_NO_FATAL_FAILURE(read_idle(&long_idle, &idle_key));
  ASSERT_EQ(long_idle, idle_key);
  ASSERT_GT(long_idle, uint64_t{kStatsPeriodSec} * 1000000);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 1U);
  ASSERT_EQ(log->Count({"[default] Indirect blob GC has had candidates for " +
                        std::to_string(long_idle / 1000000) +
                        " s without starting a job"}),
            1U);
  Close();
}

// Checks that a DB without blob indirection keeps every indirect blob GC
// signal at 0, also when compaction-time blob GC relocates values and the
// clock passes the stats period.
// Checks that a GC job that runs longer than one stats period does not count
// as idle time. The test holds a GC job after it has started, makes the census
// publish a new Version while the job is held (a flush, then a census run),
// and moves the manual DB clock past stats_dump_period_sec. The publish sees
// that a GC job is registered, so it does not start the idle time again:
// DumpStats() writes no idle WARN, and the idle property stays 0. After the
// job is released and installs, no file is left to collect, so the idle time
// stays 0.
TEST_F(DBBlobBasicTest, IndirectBlobGCLongJobIsNotIdle) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  // 60 s is an example period; the test moves the clock past it.
  constexpr unsigned int kStatsPeriodSec = 60;
  options.stats_dump_period_sec = kStatsPeriodSec;
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  dbfull()->TEST_WaitForBlobReferenceCensus();

  // Holds the first GC job before its output work, after the job has started
  // and registered on the census.
  std::atomic<bool> hold_job{true};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->LoadDependency(
      {{"DBBlobBasicTest::LongJob:Held", "DBBlobBasicTest::LongJob:WaitHeld"},
       {"DBBlobBasicTest::LongJob:Release",
        "DBBlobBasicTest::LongJob:Released"}});
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:BeforeOutputWork", [&](void*) {
        if (hold_job.exchange(false)) {
          TEST_SYNC_POINT("DBBlobBasicTest::LongJob:Held");
          TEST_SYNC_POINT("DBBlobBasicTest::LongJob:Released");
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  TEST_SYNC_POINT("DBBlobBasicTest::LongJob:WaitHeld");

  // A flush installs a new Version, and the census publishes it while the job
  // is held. The GC input is still a file to collect in that Version.
  ASSERT_OK(Put("other", std::string(4096, 'o')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    ASSERT_TRUE(cfd->blob_reference_census()->IsReady(
        cfd->current()->GetVersionNumber()));
  }
  std::map<std::string, std::string> gc_stats;
  ASSERT_TRUE(
      db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &gc_stats));
  ASSERT_NE(gc_stats["garbage-bytes-collectable"], "0");

  // The job has run for longer than one stats period.
  clock->Advance(uint64_t{kStatsPeriodSec + 1} * 1000 * 1000);
  const std::vector<std::string> warn{"[WARN] ",
                                      "Indirect blob GC has had candidates"};
  uint64_t idle = 1;
  ASSERT_TRUE(db_->GetIntProperty(
      DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &idle));
  ASSERT_EQ(idle, 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);

  TEST_SYNC_POINT("DBBlobBasicTest::LongJob:Release");
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  // The job installed and left no file to collect, so the idle time stays 0
  // also after more time passes.
  clock->Advance(uint64_t{kStatsPeriodSec + 1} * 1000 * 1000);
  ASSERT_TRUE(db_->GetIntProperty(
      DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &idle));
  ASSERT_EQ(idle, 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);
  Close();
}

// Checks that the idle time counts only while the options let a GC job run.
// The census exists whenever the Version has the blob indirection format, but
// GC also needs blob GC on and auto compactions on. The test moves the manual
// DB clock past stats_dump_period_sec in each state:
// 1. Blob GC off: the idle time stays 0, and DumpStats() writes no WARN line.
// 2. Blob GC on, auto compactions off: the same.
// 3. Both on, and a sync point keeps the GC job from starting: the idle time
//    grows, and DumpStats() warns.
// 4. SetOptions() turns blob GC off again: the idle time goes back to 0.
TEST_F(DBBlobBasicTest, IndirectBlobGCIdleTimeOnlyWhenGcCanRun) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  // 60 s is an example period; the test moves the clock past it.
  constexpr unsigned int kStatsPeriodSec = 60;
  constexpr uint64_t kPastPeriodMicros =
      uint64_t{kStatsPeriodSec + 1} * 1000 * 1000;
  options.stats_dump_period_sec = kStatsPeriodSec;
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  // The DB uses `env` and `clock`, so close it before they go away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const std::vector<std::string> warn{"[WARN] ",
                                      "Indirect blob GC has had candidates"};
  const auto idle = [&]() {
    uint64_t value = 0;
    EXPECT_TRUE(db_->GetIntProperty(
        DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &value));
    return value;
  };

  // 1. Blob GC off.
  clock->Advance(kPastPeriodMicros);
  ASSERT_EQ(idle(), 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);

  // 2. Blob GC on, auto compactions off.
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  clock->Advance(kPastPeriodMicros);
  ASSERT_EQ(idle(), 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 0U);

  // 3. GC can run, but every GC pick finds no candidate, so no job starts.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:IndirectBlobGCCandidates",
      [](void* arg) { static_cast<std::vector<uint64_t>*>(arg)->clear(); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  clock->Advance(kPastPeriodMicros);
  ASSERT_GE(idle(), kPastPeriodMicros);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 1U);

  // 4. Blob GC off again.
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_garbage_collection", "false"}}));
  ASSERT_EQ(idle(), 0U);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  clock->Advance(kPastPeriodMicros);
  ASSERT_EQ(idle(), 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count(warn), 1U);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCSignalsStayZeroWithoutIndirection) {
  Options options = IndirectBlobGCOptions();
  options.enable_blob_indirection = false;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.stats_dump_period_sec = 1;
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  auto recorder = std::make_shared<BlobCreationReasonRecorder>();
  options.listeners.push_back(recorder);
  DestroyAndReopen(options);
  WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"}}));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  // Compaction-time blob GC relocated the live value.
  Statistics* const statistics = options.statistics.get();
  ASSERT_GT(statistics->getTickerCount(BLOB_DB_GC_NUM_KEYS_RELOCATED), 0U);
  for (Tickers ticker : IndirectBlobGcTickers::kTickers) {
    if (ticker != BLOB_DB_GC_NUM_KEYS_RELOCATED) {
      ASSERT_EQ(statistics->getTickerCount(ticker), 0U) << ticker;
    }
  }
  HistogramData job_micros;
  statistics->histogramData(INDIRECT_BLOB_GC_JOB_MICROS, &job_micros);
  ASSERT_EQ(job_micros.count, 0U);
  ASSERT_TRUE(recorder->Paths(BlobFileCreationReason::kIndirectBlobGC).empty());
  uint64_t idle = 1;
  ASSERT_TRUE(db_->GetIntProperty(
      DB::Properties::kIndirectBlobGcIdleMicrosWithCandidates, &idle));
  ASSERT_EQ(idle, 0U);
  dbfull()->DumpStats();
  ASSERT_EQ(log->Count({"Indirect blob GC"}), 0U);
}

TEST_F(DBBlobBasicTest, ExactReferenceBudgetKeepsCompleteL0Histories) {
  // A user key's history is all its kept versions, including deletions and
  // inline versions with no references. Compaction never splits a history.
  // a_references is the reference count of the only version of key A.
  // b_references gives the reference count of each kept version of key B,
  // oldest first. The test sets the cap to 4 with the sync point
  // BlockBasedTableBuilder::BlobReferenceLimit (below the option's minimum of
  // 4096). B starts a new output only when A already filled the output; `split`
  // says that this happens. B's history then stays in one output, also past the
  // cap.
  struct Scenario {
    int a_references;
    std::vector<int> b_references;
    int deletion;  // 0: none, 1: point deletion, 2: range deletion
    bool split;
  };
  const std::vector<Scenario> scenarios{{4, {3}, 1, true},
                                        {2, {4, 1}, 0, false},
                                        {4, {3, 0, 2}, 0, true},
                                        {4, {4, 3}, 0, true},
                                        {4, {3}, 2, true}};
  const std::string blob(4096, 'v');
  const std::array<const char*, 4> names{{"a", "b", "c", "d"}};
  const auto columns_for = [&](int references) {
    WideColumns columns;
    if (references == 0) {
      columns.emplace_back("a", "inline");
    } else {
      for (int i = 0; i < references; ++i) {
        columns.emplace_back(names[i], blob);
      }
    }
    return columns;
  };
  for (size_t scenario_index = 0; scenario_index < scenarios.size();
       ++scenario_index) {
    SCOPED_TRACE(scenario_index);
    const Scenario& scenario = scenarios[scenario_index];
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = false;
    options.disable_auto_compactions = true;
    options.min_blob_size = 1024;
    options.target_file_size_base = 1ULL << 30;
    DestroyAndReopen(options);
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "A",
                             columns_for(scenario.a_references)));
    std::vector<const Snapshot*> snapshots;
    const Defer release_snapshots([&] {
      for (const Snapshot* snapshot : snapshots) {
        db_->ReleaseSnapshot(snapshot);
      }
    });
    uint64_t b_references = 0;
    for (int references : scenario.b_references) {
      ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "B",
                               columns_for(references)));
      snapshots.push_back(db_->GetSnapshot());
      ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
      b_references += references;
    }
    if (scenario.deletion != 0) {
      if (scenario.deletion == 1) {
        ASSERT_OK(Delete("B"));
      } else {
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   "B", "C"));
      }
      ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
    }
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    std::vector<std::string> inputs;
    for (const auto& file : metadata.levels[0].files) {
      inputs.push_back(file.name);
    }
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "BlockBasedTableBuilder::BlobReferenceLimit",
        [](void* arg) { *static_cast<uint64_t*>(arg) = 4; });
    sync_point->EnableProcessing();
    const Defer cleanup([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, 0));
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
    std::multiset<uint64_t> counts;
    for (const auto& entry : properties) {
      BlobReferenceMetadataDescriptor descriptor;
      ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
          entry.second->blob_reference_descriptor, &descriptor));
      counts.insert(descriptor.reference_count);
    }
    const uint64_t a_references = scenario.a_references;
    const std::multiset<uint64_t> expected =
        scenario.split ? std::multiset<uint64_t>{a_references, b_references}
                       : std::multiset<uint64_t>{a_references + b_references};
    ASSERT_EQ(counts, expected);
    for (size_t i = 0; i < snapshots.size(); ++i) {
      ReadOptions read;
      read.snapshot = snapshots[i];
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(read, db_->DefaultColumnFamily(), "B", &result));
      ASSERT_EQ(result.columns(), columns_for(scenario.b_references[i]));
    }
    PinnableWideColumns result;
    const Status read_status =
        db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "B", &result);
    if (scenario.deletion != 0) {
      ASSERT_TRUE(read_status.IsNotFound());
    } else {
      ASSERT_OK(read_status);
      ASSERT_EQ(result.columns(), columns_for(scenario.b_references.back()));
    }
  }
}

// Keeps the table_file_creation lines of the event log.
class TableFileCreationEventLogger : public Logger {
 public:
  using Logger::Logv;
  void Logv(const char* format, va_list ap) override {
    char buffer[16384];
    vsnprintf(buffer, sizeof(buffer), format, ap);
    if (strstr(buffer, "\"table_file_creation\"") != nullptr) {
      std::lock_guard<std::mutex> lock(mutex_);
      lines_.emplace_back(buffer);
    }
  }
  std::vector<std::string> lines() {
    std::lock_guard<std::mutex> lock(mutex_);
    return lines_;
  }

 private:
  std::mutex mutex_;
  std::vector<std::string> lines_;
};

TEST_F(DBBlobBasicTest, BlobReferenceOptionCutsCompactionOutputs) {
  // 5000 user keys with two kept versions each (10000 references) and a cap of
  // 4096 references: three outputs, two cut by the cap, never inside a user
  // key's history.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.target_file_size_base = 1ULL << 30;
  options.blob_indirection_max_references_per_sst = 4096;
  options.statistics = CreateDBStatistics();
  auto logger = std::make_shared<TableFileCreationEventLogger>();
  options.info_log = logger;
  DestroyAndReopen(options);
  constexpr int kKeys = 5000;
  const auto key_of = [](int i) {
    char buffer[16];
    snprintf(buffer, sizeof(buffer), "key%05d", i);
    return std::string(buffer);
  };
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(key_of(i), "old" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  const Snapshot* const snapshot = db_->GetSnapshot();
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(key_of(i), "new" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(options.statistics->Reset());
  // One compaction of both L0 files into L1.
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  std::vector<std::string> inputs;
  for (const auto& file : metadata.levels[0].files) {
    inputs.push_back(file.name);
  }
  ASSERT_EQ(inputs.size(), 2U);
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/1));

  db_->GetColumnFamilyMetaData(&metadata);
  ASSERT_TRUE(metadata.levels[0].files.empty());
  ASSERT_EQ(metadata.levels[1].files.size(), 3U);
  // Files are sorted by key; no user key spans two files.
  const auto& files = metadata.levels[1].files;
  for (size_t i = 1; i < files.size(); ++i) {
    ASSERT_LT(files[i - 1].largestkey, files[i].smallestkey);
  }
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  uint64_t total = 0;
  for (const auto& entry : properties) {
    BlobReferenceMetadataDescriptor descriptor;
    ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
        entry.second->blob_reference_descriptor, &descriptor));
    ASSERT_LE(descriptor.reference_count, 4096U);
    ASSERT_EQ(descriptor.reference_count % 2, 0U);
    total += descriptor.reference_count;
  }
  ASSERT_EQ(total, 2U * kKeys);
  ASSERT_EQ(options.statistics->getTickerCount(
                COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
            2U);
  HistogramData histogram;
  options.statistics->histogramData(COMPACTION_OUTPUT_BLOB_REFERENCES,
                                    &histogram);
  ASSERT_EQ(histogram.count, 3U);
  ASSERT_EQ(histogram.sum, 2U * kKeys);

  // The table_file_creation event of each compaction output has
  // "blob_references". The events of the two outputs that the cap closed also
  // have "close_reason": "blob_reference_limit".
  int creations = 0;
  int cut_by_limit = 0;
  for (const std::string& line : logger->lines()) {
    if (line.find("\"reason\"") != std::string::npos ||
        line.find("\"blob_references\": ") == std::string::npos) {
      continue;
    }
    if (line.find("\"column_family_name\": \"default\"") == std::string::npos) {
      continue;
    }
    ++creations;
    cut_by_limit += line.find("\"close_reason\": \"blob_reference_limit\"") !=
                    std::string::npos;
  }
  // Two flushes write no blob_references field; three compaction outputs do.
  ASSERT_EQ(creations, 3);
  ASSERT_EQ(cut_by_limit, 2);

  for (int i = 0; i < kKeys; i += 997) {
    ASSERT_EQ(Get(key_of(i)), "new" + std::to_string(i));
    ASSERT_EQ(Get(key_of(i), snapshot), "old" + std::to_string(i));
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBBlobBasicTest, BlobReferenceOptionCutsLevel0Outputs) {
  // Universal compaction, with all data in L0 (L1 stays empty). The test hook
  // makes both flushed L0 files exact. A compaction to L0 that the cap cuts
  // then makes three exact L0 outputs with one epoch number. A later compaction
  // of one of them takes all three. Reads and the census are still correct
  // after reopen.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 2;
  options.target_file_size_base = 1ULL << 30;
  options.blob_indirection_max_references_per_sst = 4096;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  constexpr int kKeys = 5000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(Key(i), "old" + std::to_string(i)));
  }
  // A compaction to L0 makes exact output only from exact L0 inputs, or when
  // the compaction is bottommost. The compactions below are bottommost (L1 is
  // empty), but the test also makes the flushes exact (see
  // FlushInjectedBlobIndexesWithExactMetadata()), so the outputs are exact also
  // by the exact-input rule.
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  const Snapshot* const snapshot = db_->GetSnapshot();
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(Key(i), "new" + std::to_string(i)));
  }
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto l0_names = [&]() {
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    std::vector<std::string> names;
    for (const auto& file : metadata.levels[0].files) {
      names.push_back(file.name);
    }
    return names;
  };
  std::vector<std::string> inputs = l0_names();
  ASSERT_EQ(inputs.size(), 2U);
  ASSERT_OK(options.statistics->Reset());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/0));
  ASSERT_EQ(options.statistics->getTickerCount(
                COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
            2U);
  std::vector<std::string> outputs = l0_names();
  ASSERT_EQ(outputs.size(), 3U);
  {
    const auto& files = cfd->current()->storage_info()->LevelFiles(0);
    ASSERT_EQ(files.size(), 3U);
    for (const FileMetaData* file : files) {
      EXPECT_FALSE(file->blob_reference_descriptor.empty());
      EXPECT_EQ(file->epoch_number, files.front()->epoch_number);
    }
  }
  // Compacting one of the outputs takes its epoch siblings too.
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {outputs[1]},
                              /*output_level=*/0));
  const std::vector<std::string> after = l0_names();
  for (const std::string& name : outputs) {
    EXPECT_EQ(std::find(after.begin(), after.end(), name), after.end()) << name;
  }
  ASSERT_EQ(after.size(), 3U);

  // The snapshot belongs to this DB object, so release it before the reopen.
  db_->ReleaseSnapshot(snapshot);
  Reopen(options);
  for (int i = 0; i < kKeys; i += 499) {
    ASSERT_EQ(Get(Key(i)), "new" + std::to_string(i));
  }
  ExpectCensusMatchesVersion();
}

TEST_F(DBBlobBasicTest, CoarseL0TrivialMoveBlockedTicker) {
  // A coarse L0 file must be rewritten with exact blob reference metadata when
  // it leaves L0, so the leveled L0 trivial move stops before it and ticks
  // COMPACTION_COARSE_L0_TRIVIAL_MOVE_BLOCKED. Without blob indirection, L0
  // files are not coarse: the same workload makes trivial moves and the ticker
  // stays 0.
  for (const bool indirection : {false, true}) {
    SCOPED_TRACE(indirection);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.statistics = CreateDBStatistics();
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.min_blob_size = 0;
    options.level0_file_num_compaction_trigger = 4;
    DestroyAndReopen(options);
    // The L0 trivial move needs a non-empty output level, so the first key
    // range is compacted out of L0 first.
    ASSERT_OK(Put(Key(0), std::string(512, 'v')));
    ASSERT_OK(Flush());
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    std::atomic<int> trivial_moves{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:TrivialMove",
        [&](void*) { ++trivial_moves; });
    SyncPoint::GetInstance()->EnableProcessing();
    // Four L0 files with disjoint key ranges after Key(0) reach the compaction
    // trigger, and none of them overlaps the output level.
    constexpr int kFiles = 4;
    constexpr int kKeysPerFile = 10;
    for (int file = 0; file < kFiles; ++file) {
      for (int i = 0; i < kKeysPerFile; ++i) {
        ASSERT_OK(Put(Key(1 + file * kKeysPerFile + i), std::string(512, 'v')));
      }
      ASSERT_OK(Flush());
    }
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    const uint64_t blocked = options.statistics->getTickerCount(
        COMPACTION_COARSE_L0_TRIVIAL_MOVE_BLOCKED);
    if (indirection) {
      EXPECT_GT(blocked, 0U);
      EXPECT_EQ(trivial_moves.load(), 0);
    } else {
      EXPECT_EQ(blocked, 0U);
      EXPECT_GT(trivial_moves.load(), 0);
    }
    for (int key = 0; key <= kFiles * kKeysPerFile; ++key) {
      ASSERT_EQ(Get(Key(key)), std::string(512, 'v'));
    }
  }
}

TEST_F(DBBlobBasicTest, IndirectBlobGcStatsCoarseKeys) {
  // The keys coarse-sst-count and lowest-coarse-frontier of
  // rocksdb.indirect-blob-gc-stats show the coarse SSTs of the current
  // Version. A coarse SST records only its oldest indirect-origin blob file
  // number (its frontier), and blob files at or above the lowest frontier
  // cannot be collected. The keys are:
  // - 0 and 0 without blob indirection,
  // - the number of coarse flushes and the oldest blob file number after
  //   plain flushes,
  // - 0 and 0 after a full compaction, which writes exact SSTs, and after a
  //   flush that writes exact metadata.
  const auto coarse_keys = [&]() {
    std::map<std::string, std::string> values;
    EXPECT_TRUE(
        db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &values));
    EXPECT_EQ(values.count("coarse-sst-count"), 1U);
    EXPECT_EQ(values.count("lowest-coarse-frontier"), 1U);
    return std::make_pair(values["coarse-sst-count"],
                          values["lowest-coarse-frontier"]);
  };
  const auto zero = std::make_pair(std::string("0"), std::string("0"));
  for (const bool indirection : {false, true}) {
    SCOPED_TRACE(indirection);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    ASSERT_EQ(coarse_keys(), zero);
    ASSERT_OK(Put("a", "value_a"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("b", "value_b"));
    ASSERT_OK(Flush());
    if (!indirection) {
      ASSERT_EQ(coarse_keys(), zero);
      continue;
    }
    const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_EQ(blob_files.size(), 2U);
    // GetBlobFileNumbers() is sorted, so the oldest blob file comes first.
    ASSERT_EQ(
        coarse_keys(),
        std::make_pair(std::string("2"), std::to_string(blob_files.front())));
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    ASSERT_EQ(coarse_keys(), zero);
    ASSERT_OK(Put("c", "value_c"));
    ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
    ASSERT_EQ(NumTableFilesAtLevel(0), 1);
    ASSERT_EQ(coarse_keys(), zero);
  }
}

TEST_F(DBBlobBasicTest, RoutedReadIsInBlockCacheTrace) {
  // A Get of a value that indirect blob GC moved to a relocation file goes
  // through a route (BLOB_DB_INDIRECT_READ_ROUTED goes up). While a block
  // cache trace runs, the block reads of the relocation file are in the trace
  // with the caller kBlobRelocationFileRead, because the DB passes its block
  // cache tracer to the relocation file readers. The first Get misses in the
  // block cache. A second Get finds the data block in the block cache, and the
  // cache hit is traced too.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.statistics = CreateDBStatistics();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  // The table reader traces only block cache lookups. The index block is not
  // kept in the block cache (cache_index_and_filter_blocks is false), so the
  // records are data block lookups.
  //
  // The block cache has one shard (census_shard_safe_cache). The blob reference
  // census charges its memory to the block cache in reservation entries of
  // 256 KB each. NewLRUCache(8 MB) has 16 shards of 512 KB, and two such
  // entries can fill the shard that holds the data block of the relocation
  // file. Then the block does not stay in the cache, and the second Get misses
  // again. With one 8 MB shard, the census charge leaves room for the block.
  const auto set_block_cache = [&options]() {
    BlockBasedTableOptions table_options;
    LRUCacheOptions census_shard_safe_cache;
    census_shard_safe_cache.capacity = 8 << 20;
    census_shard_safe_cache.num_shard_bits = 0;
    table_options.block_cache = census_shard_safe_cache.MakeSharedCache();
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  };
  set_block_cache();
  DestroyAndReopen(options);
  // Four values go to one blob file. Three of them are deleted, so indirect
  // blob GC moves the live value of "key3" to a relocation file and adds a
  // route from the blob file to it.
  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), value));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(
      cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin),
      kInvalidBlobFileNumber);
  // Reopen with a new, empty block cache, so the traced Get reads the blocks
  // of the relocation file.
  set_block_cache();
  Reopen(options);
  // The census builds again in the background after the reopen. Wait for it,
  // so its block cache charge is in place before the traced Gets.
  dbfull()->TEST_WaitForBlobReferenceCensus();

  const std::string trace_path = dbname_ + "/block_cache_trace";
  {
    std::unique_ptr<TraceWriter> trace_writer;
    ASSERT_OK(
        NewFileTraceWriter(env_, EnvOptions(), trace_path, &trace_writer));
    ASSERT_OK(
        db_->StartBlockCacheTrace(TraceOptions(), std::move(trace_writer)));
  }
  const uint64_t routed_before =
      options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED);
  ASSERT_EQ(Get("key3"), value);
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED),
            routed_before + 1);
  ASSERT_EQ(Get("key3"), value);
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_INDIRECT_READ_ROUTED),
            routed_before + 2);
  ASSERT_OK(db_->EndBlockCacheTrace());

  std::unique_ptr<TraceReader> trace_reader;
  ASSERT_OK(NewFileTraceReader(env_, EnvOptions(), trace_path, &trace_reader));
  BlockCacheTraceReader reader(std::move(trace_reader));
  BlockCacheTraceHeader header{};
  ASSERT_OK(reader.ReadHeader(&header));
  size_t data_block_misses = 0;
  size_t data_block_hits = 0;
  BlockCacheTraceRecord record;
  while (reader.ReadAccess(&record).ok()) {
    if (record.caller == TableReaderCaller::kBlobRelocationFileRead &&
        record.block_type == TraceType::kBlockTraceDataBlock) {
      ++(record.is_cache_hit ? data_block_hits : data_block_misses);
    }
  }
  ASSERT_GT(data_block_misses, 0U);
  ASSERT_GT(data_block_hits, 0U);
}

namespace {
// Counts compactions as they start. `intra_l0` counts the ones that read L0
// and write L0.
class CompactionBeginCounter : public EventListener {
 public:
  void OnCompactionBegin(DB* /*db*/, const CompactionJobInfo& info) override {
    ++compactions;
    if (info.base_input_level == 0 && info.output_level == 0) {
      ++intra_l0;
    }
  }
  std::atomic<int> compactions{0};
  std::atomic<int> intra_l0{0};
};

// Sets the blob reference cap of every exact SST to `cap` references with the
// sync point BlockBasedTableBuilder::BlobReferenceLimit. The option
// blob_indirection_max_references_per_sst does not accept values below 4096,
// and a small cap keeps the tests small. The caller must disable sync point
// processing and clear the callbacks.
void SetBlobReferenceCapForTest(uint64_t cap) {
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "BlockBasedTableBuilder::BlobReferenceLimit",
      [cap](void* arg) { *static_cast<uint64_t*>(arg) = cap; });
  sync_point->EnableProcessing();
}
}  // namespace

// Background for the next three tests. With blob indirection, the reference
// cap can cut one exact compaction output to L0 into several L0 files. These
// files have one epoch number and do not overlap, so together they are one
// sorted run (an "exact epoch run"). The L0 compaction score, the L0
// compaction triggers and the L0 write stall triggers must count such a run
// as one sorted run, not as one run per file.

TEST_F(DBBlobBasicTest, UniversalLevel0ExactEpochRunSettles) {
  // Universal compaction writes to L0 when the sorted run right after the
  // picked runs is in L1: the output goes to the level above it. Setup:
  //  - L1 holds 2000 inline values of 1000 bytes each, with keys "a..." and
  //    one more key "zz".
  //  - L0 holds four flushes of 20 blob values each, with keys "z...". The
  //    newest flush is the largest (see below), so the size-ratio pick takes
  //    all four. L1 is much larger, so the pick stops before it, and the
  //    output goes to L0.
  //  - The output is not bottommost, because L1 holds keys in its range. So
  //    the test makes the newest flush exact
  //    (FlushInjectedBlobIndexesWithExactMetadata()), and a compaction to L0
  //    with an exact input writes exact output. The exact metadata also makes
  //    that flush the largest file.
  //
  // The trigger is 4. The cap of 16 references cuts the output (80
  // references) into 5 L0 files with one epoch number. The 5 files are one
  // sorted run, so L0 and L1 together hold 2 sorted runs, below the trigger,
  // and no other compaction starts. If each file counted as a sorted run, 5
  // runs would reach the trigger again after every compaction, and the DB
  // would compact the same data forever with no writes. The wait has a
  // timeout, so that case fails and does not hang.
  constexpr int kTrigger = 4;
  constexpr uint64_t kCap = 16;
  constexpr int kFlushes = 4;
  constexpr int kKeysPerFlush = 20;
  constexpr int kOutputs = kFlushes * kKeysPerFlush / static_cast<int>(kCap);
  constexpr int kBaseKeys = 2000;
  constexpr int kBaseValueSize = 1000;
  auto counter = std::make_shared<CompactionBeginCounter>();
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 2;
  // L1 values stay inline, so L1 is large. SetOptions() below sends the L0
  // values to blob files.
  options.min_blob_size = 1 << 20;
  options.level0_file_num_compaction_trigger = kTrigger;
  options.target_file_size_base = 1ULL << 30;
  // The flushes below must not start a compaction. SetOptions() turns
  // automatic compactions on after the last flush.
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();
  options.listeners.push_back(counter);
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kBaseKeys; ++i) {
    ASSERT_OK(Put("a" + Key(i), rnd.RandomString(kBaseValueSize)));
  }
  ASSERT_OK(Put("zz", "last"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  ASSERT_GT(NumTableFilesAtLevel(1), 0);

  ASSERT_OK(db_->SetOptions({{"min_blob_size", "0"}}));
  for (int flush = 0; flush < kFlushes; ++flush) {
    for (int i = 0; i < kKeysPerFlush; ++i) {
      const int key = flush * kKeysPerFlush + i;
      ASSERT_OK(Put("z" + Key(key), "value" + std::to_string(key)));
    }
    if (flush == kFlushes - 1) {
      ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
    } else {
      ASSERT_OK(Flush());
    }
  }
  ASSERT_EQ(NumTableFilesAtLevel(0), kFlushes);

  SetBlobReferenceCapForTest(kCap);
  const Defer cleanup([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(options.statistics->Reset());
  const int compactions_before = counter->compactions.load();
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  // A passing test returns as soon as the one compaction ends. The timeout is
  // 50 seconds, the longest that fits in the 60-second unit test limit, so a
  // loaded host does not fail it.
  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(50);
  const Status wait_status = dbfull()->WaitForCompact(wait_options);
  // Exactly one compaction: the compaction to L0 that makes the run.
  EXPECT_EQ(counter->intra_l0.load(), 1);
  EXPECT_EQ(counter->compactions.load() - compactions_before, 1);
  ASSERT_OK(wait_status);
  ASSERT_EQ(options.statistics->getTickerCount(
                COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
            static_cast<uint64_t>(kOutputs - 1));
  ASSERT_EQ(NumTableFilesAtLevel(0), kOutputs);
  ASSERT_GE(kOutputs, kTrigger);
  uint64_t pending = 1;
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kCompactionPending, &pending));
  ASSERT_EQ(pending, 0U);
  for (int key = 0; key < kFlushes * kKeysPerFlush; key += 7) {
    ASSERT_EQ(Get("z" + Key(key)), "value" + std::to_string(key));
  }
}

TEST_F(DBBlobBasicTest, LeveledSizeBasedIntraL0ExactEpochRunSettles) {
  // Leveled compaction picks a size-based intra-L0 compaction (L0 to L0) when
  // L0 has at least max(2, trigger) sorted runs (the files of one exact epoch
  // run count as one run; see VersionStorageInfo::NumL0SortedRuns()) and Lbase
  // is more than 20 times larger than L0 (PickSizeBasedIntraL0Compaction).
  //
  // Setup:
  //  - Lbase holds 2000 inline values of 1000 bytes each, with keys "a..."
  //    and one more key "zz".
  //  - L0 holds four flushes of 20 blob values each, with keys "z...". These
  //    keys are inside the key range of Lbase, so the L0 trivial move to
  //    Lbase cannot take the L0 files.
  //  - A compaction to L0 is not bottommost while a lower level has files, so
  //    the test makes the last flush exact
  //    (FlushInjectedBlobIndexesWithExactMetadata()). A compaction to L0 with
  //    an exact input writes exact output.
  //
  // The cap of 16 references cuts the output of the intra-L0 compaction into
  // 5 L0 files with one epoch number. The 5 files are one sorted run, so they
  // do not reach the trigger of 4, and no other compaction starts. If each
  // file counted, the picker would pick the same run again and again with no
  // writes. The wait has a timeout, so that case fails and does not hang.
  constexpr int kTrigger = 4;
  constexpr uint64_t kCap = 16;
  constexpr int kFlushes = 4;
  constexpr int kKeysPerFlush = 20;
  constexpr int kOutputs = kFlushes * kKeysPerFlush / static_cast<int>(kCap);
  constexpr int kBaseKeys = 2000;
  constexpr int kBaseValueSize = 1000;
  auto counter = std::make_shared<CompactionBeginCounter>();
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  // Lbase values stay inline, so Lbase is large. SetOptions() below sends the
  // L0 values to blob files.
  options.min_blob_size = 1 << 20;
  options.level0_file_num_compaction_trigger = kTrigger;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();
  options.listeners.push_back(counter);
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kBaseKeys; ++i) {
    ASSERT_OK(Put("a" + Key(i), rnd.RandomString(kBaseValueSize)));
  }
  ASSERT_OK(Put("zz", "last"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);

  ASSERT_OK(db_->SetOptions({{"min_blob_size", "0"}}));
  for (int flush = 0; flush < kFlushes; ++flush) {
    for (int i = 0; i < kKeysPerFlush; ++i) {
      const int key = flush * kKeysPerFlush + i;
      ASSERT_OK(Put("z" + Key(key), "value" + std::to_string(key)));
    }
    if (flush == kFlushes - 1) {
      ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
    } else {
      ASSERT_OK(Flush());
    }
  }
  ASSERT_EQ(NumTableFilesAtLevel(0), kFlushes);

  SetBlobReferenceCapForTest(kCap);
  const Defer cleanup([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(options.statistics->Reset());
  const int compactions_before = counter->compactions.load();
  ASSERT_EQ(counter->intra_l0.load(), 0);
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
  // See UniversalLevel0ExactEpochRunSettles for why the timeout is 50 s.
  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(50);
  const Status wait_status = dbfull()->WaitForCompact(wait_options);
  // Exactly one compaction: the intra-L0 compaction that makes the run.
  EXPECT_EQ(counter->intra_l0.load(), 1);
  EXPECT_EQ(counter->compactions.load() - compactions_before, 1);
  ASSERT_OK(wait_status);
  ASSERT_EQ(options.statistics->getTickerCount(
                COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
            static_cast<uint64_t>(kOutputs - 1));
  ASSERT_EQ(NumTableFilesAtLevel(0), kOutputs);
  ASSERT_GE(kOutputs, kTrigger);
  for (int key = 0; key < kFlushes * kKeysPerFlush; key += 7) {
    ASSERT_EQ(Get("z" + Key(key)), "value" + std::to_string(key));
  }
}

TEST_F(DBBlobBasicTest, WriteStallCountsExactEpochRunAsOneRun) {
  // L0 write stall triggers and the L0 part of the pending compaction bytes
  // estimate count sorted runs. The compaction trigger is 4, the slowdown
  // trigger is 8 and the stop trigger is 12, and L0 holds 10 files.
  //  - With blob indirection, the 10 files are one exact epoch run: the cap of
  //    16 references cuts one compaction to L0 of 160 references into 10
  //    files. This is one sorted run, so writes neither slow down nor stop,
  //    and the estimate has no L0 part.
  //  - Without blob indirection, 10 flushes make 10 sorted runs, so writes
  //    slow down and the estimate counts L0. This shows that 10 files do reach
  //    both triggers.
  // Write stall conditions apply only with automatic compactions on. All LOW
  // pool threads are busy while SetOptions() turns them on, so no compaction
  // can change L0 before the checks.
  constexpr uint64_t kCap = 16;
  constexpr int kFiles = 10;
  constexpr int kKeysPerFile = static_cast<int>(kCap);
  for (const bool indirection : {false, true}) {
    SCOPED_TRACE(indirection);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.enable_blob_garbage_collection = false;
    options.min_blob_size = 0;
    options.target_file_size_base = 1ULL << 30;
    options.level0_file_num_compaction_trigger = 4;
    options.level0_slowdown_writes_trigger = 8;
    options.level0_stop_writes_trigger = 12;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    if (indirection) {
      for (int key = 0; key < kFiles * kKeysPerFile; ++key) {
        ASSERT_OK(Put(Key(key), "value" + std::to_string(key)));
      }
      ASSERT_OK(Flush());
      // No lower level holds these keys, so the compaction to L0 is
      // bottommost and its output is exact, which the cap needs.
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(&metadata);
      ASSERT_EQ(metadata.levels[0].files.size(), 1U);
      SetBlobReferenceCapForTest(kCap);
      const Status compact_status = db_->CompactFiles(
          CompactionOptions(), {metadata.levels[0].files[0].name},
          /*output_level=*/0);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_OK(compact_status);
      ASSERT_EQ(options.statistics->getTickerCount(
                    COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
                static_cast<uint64_t>(kFiles - 1));
      ColumnFamilyData* const cfd =
          dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
      const std::vector<FileMetaData*>& files =
          cfd->current()->storage_info()->LevelFiles(0);
      ASSERT_EQ(files.size(), static_cast<size_t>(kFiles));
      for (const FileMetaData* file : files) {
        ASSERT_EQ(file->epoch_number, files.front()->epoch_number);
      }
    } else {
      for (int file = 0; file < kFiles; ++file) {
        for (int i = 0; i < kKeysPerFile; ++i) {
          const int key = file * kKeysPerFile + i;
          ASSERT_OK(Put(Key(key), "value" + std::to_string(key)));
        }
        ASSERT_OK(Flush());
      }
    }
    // NumTableFilesAtLevel() reads rocksdb.num-files-at-level0, which counts
    // files, not sorted runs.
    ASSERT_EQ(NumTableFilesAtLevel(0), kFiles);

    const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
    std::vector<test::SleepingBackgroundTask> sleeping_tasks(low_threads);
    for (test::SleepingBackgroundTask& task : sleeping_tasks) {
      env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                     Env::Priority::LOW);
      task.WaitUntilSleeping();
    }
    const Defer wake([&sleeping_tasks] {
      for (test::SleepingBackgroundTask& task : sleeping_tasks) {
        task.WakeUp();
        task.WaitUntilDone();
      }
    });
    ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "false"}}));
    uint64_t delayed_write_rate = 0;
    uint64_t write_stopped = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kActualDelayedWriteRate,
                                    &delayed_write_rate));
    ASSERT_TRUE(
        db_->GetIntProperty(DB::Properties::kIsWriteStopped, &write_stopped));
    // The pending compaction bytes estimate counts L0 only when L0 reaches the
    // compaction trigger of 4 sorted runs (or max_bytes_for_level_base, which
    // these small files do not reach). No other level holds data, so the
    // estimate is 0 when L0 does not count.
    uint64_t pending_bytes = 0;
    ASSERT_TRUE(db_->GetIntProperty(
        DB::Properties::kEstimatePendingCompactionBytes, &pending_bytes));
    EXPECT_EQ(write_stopped, 0U);
    if (indirection) {
      EXPECT_EQ(delayed_write_rate, 0U);
      EXPECT_EQ(pending_bytes, 0U);
    } else {
      EXPECT_GT(delayed_write_rate, 0U);
      EXPECT_GT(pending_bytes, 0U);
    }
  }
}

namespace {
// Records the write stall flags of FlushJobInfo that OnFlushBegin and
// OnFlushCompleted receive. Each entry is the pair (triggered_writes_slowdown,
// triggered_writes_stop).
class FlushStallFlagsRecorder : public EventListener {
 public:
  void OnFlushBegin(DB* /*db*/, const FlushJobInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex);
    begin.emplace_back(info.triggered_writes_slowdown,
                       info.triggered_writes_stop);
  }
  void OnFlushCompleted(DB* /*db*/, const FlushJobInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex);
    completed.emplace_back(info.triggered_writes_slowdown,
                           info.triggered_writes_stop);
  }
  std::mutex mutex;
  std::vector<std::pair<bool, bool>> begin;
  std::vector<std::pair<bool, bool>> completed;
};
}  // namespace

TEST_F(DBBlobBasicTest, FlushInfoStallFlagsCountExactEpochRunAsOneRun) {
  // FlushJobInfo::triggered_writes_slowdown and triggered_writes_stop must use
  // the same L0 count as the write stall decision: sorted runs, where an exact
  // epoch run counts once. The setup is the one of
  // WriteStallCountsExactEpochRunAsOneRun: the slowdown trigger is 8, the stop
  // trigger is 12, and L0 holds 10 files. Then one more flush runs, and a
  // listener records the flags. OnFlushBegin sees L0 before the new file is
  // added (10 files), and OnFlushCompleted sees it after (11 files).
  //  - With blob indirection, the 10 files are one exact epoch run, so L0 holds
  //    1 sorted run, and then 2. Both are below the slowdown trigger, so all
  //    flags are false.
  //  - Without blob indirection, the 10 files are 10 sorted runs, and then 11.
  //    Both reach the slowdown trigger but not the stop trigger.
  // Automatic compactions stay off, so no compaction changes L0 and writes do
  // not stall.
  constexpr uint64_t kCap = 16;
  constexpr int kFiles = 10;
  constexpr int kKeysPerFile = static_cast<int>(kCap);
  for (const bool indirection : {false, true}) {
    SCOPED_TRACE(indirection);
    auto recorder = std::make_shared<FlushStallFlagsRecorder>();
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.enable_blob_garbage_collection = false;
    options.min_blob_size = 0;
    options.target_file_size_base = 1ULL << 30;
    options.level0_file_num_compaction_trigger = 4;
    options.level0_slowdown_writes_trigger = 8;
    options.level0_stop_writes_trigger = 12;
    options.disable_auto_compactions = true;
    options.listeners.push_back(recorder);
    DestroyAndReopen(options);
    if (indirection) {
      for (int key = 0; key < kFiles * kKeysPerFile; ++key) {
        ASSERT_OK(Put(Key(key), "value" + std::to_string(key)));
      }
      ASSERT_OK(Flush());
      // No lower level holds these keys, so the compaction to L0 is
      // bottommost and its output is exact, which the cap needs.
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(&metadata);
      ASSERT_EQ(metadata.levels[0].files.size(), 1U);
      SetBlobReferenceCapForTest(kCap);
      const Status compact_status = db_->CompactFiles(
          CompactionOptions(), {metadata.levels[0].files[0].name},
          /*output_level=*/0);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_OK(compact_status);
      ColumnFamilyData* const cfd =
          dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
      const std::vector<FileMetaData*>& files =
          cfd->current()->storage_info()->LevelFiles(0);
      ASSERT_EQ(files.size(), static_cast<size_t>(kFiles));
      for (const FileMetaData* file : files) {
        ASSERT_EQ(file->epoch_number, files.front()->epoch_number);
      }
    } else {
      for (int file = 0; file < kFiles; ++file) {
        for (int i = 0; i < kKeysPerFile; ++i) {
          const int key = file * kKeysPerFile + i;
          ASSERT_OK(Put(Key(key), "value" + std::to_string(key)));
        }
        ASSERT_OK(Flush());
      }
    }
    ASSERT_EQ(NumTableFilesAtLevel(0), kFiles);
    // Flush() can return before the flush job calls OnFlushCompleted, so wait
    // for the setup flushes before the recorder is cleared.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

    {
      std::lock_guard<std::mutex> lock(recorder->mutex);
      recorder->begin.clear();
      recorder->completed.clear();
    }
    ASSERT_OK(Put("zz", "last"));
    ASSERT_OK(Flush());
    // Flush() can return before the flush job calls OnFlushCompleted, so wait
    // until the background work is done.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(NumTableFilesAtLevel(0), kFiles + 1);

    std::lock_guard<std::mutex> lock(recorder->mutex);
    ASSERT_EQ(recorder->begin.size(), 1U);
    ASSERT_EQ(recorder->completed.size(), 1U);
    const bool expect_slowdown = !indirection;
    EXPECT_EQ(recorder->begin[0].first, expect_slowdown);
    EXPECT_FALSE(recorder->begin[0].second);
    EXPECT_EQ(recorder->completed[0].first, expect_slowdown);
    EXPECT_FALSE(recorder->completed[0].second);
  }
}

// The L0 key range check of TableCache::RangeTombstonesMayCoverUserKey() is
// needed only where the reference cap can cut an L0 output into an epoch run,
// which needs the blob indirection format fence. In a column family without
// the fence, Get() and MultiGet() over L0 files with range tombstones never
// call it; with the fence they do. The test also runs an async MultiGet()
// (async_io with optimize_multiget_for_io). In a build with coroutines, it
// takes the path that filters each file first (TableCache::MultiGetFilter());
// in other builds it takes the same path as the sync MultiGet().
TEST_F(DBBlobBasicTest, L0RangeTombstoneCheckRunsOnlyWithFormatFence) {
  for (const bool fenced : {false, true}) {
    SCOPED_TRACE(fenced ? "fenced" : "no fence");
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = fenced;
    // Values stay inline; only the range tombstones matter here.
    options.min_blob_size = 1 << 20;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k0", "v0"));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "k1",
                               "k3"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("k2", "v2"));
    ASSERT_OK(Flush());
    ASSERT_EQ(NumTableFilesAtLevel(0), 2);
    ASSERT_EQ(dbfull()
                  ->GetVersionSet()
                  ->GetColumnFamilySet()
                  ->GetDefault()
                  ->current()
                  ->storage_info()
                  ->HasBlobIndirectionFormat(),
              fenced);

    std::atomic<int> checks{0};
    SyncPoint::GetInstance()->SetCallBack(
        "TableCache::RangeTombstonesMayCoverUserKey", [&](void*) { ++checks; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_EQ(Get("k0"), "v0");
    ASSERT_EQ(Get("k2"), "v2");
    std::vector<Slice> keys{"k0", "k1", "k2"};
    std::vector<std::string> values;
    const std::vector<Status> statuses =
        db_->MultiGet(ReadOptions(), keys, &values);
    ReadOptions async_read_options;
    async_read_options.async_io = true;
    async_read_options.optimize_multiget_for_io = true;
    std::vector<PinnableSlice> async_values(keys.size());
    std::vector<Status> async_statuses(keys.size());
    db_->MultiGet(async_read_options, db_->DefaultColumnFamily(), keys.size(),
                  keys.data(), async_values.data(), async_statuses.data());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], "v0");
    ASSERT_TRUE(statuses[1].IsNotFound());
    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], "v2");
    ASSERT_OK(async_statuses[0]);
    ASSERT_EQ(async_values[0], "v0");
    ASSERT_TRUE(async_statuses[1].IsNotFound());
    ASSERT_OK(async_statuses[2]);
    ASSERT_EQ(async_values[2], "v2");
    if (fenced) {
      EXPECT_GT(checks.load(), 0);
    } else {
      EXPECT_EQ(checks.load(), 0);
    }
  }
}

// With these options, a CompactFiles() call to L0 takes the same compaction and
// read path for leveled and universal compaction, so one style is enough.
TEST_F(DBBlobBasicTest, PointLookupAcrossRangeTombstoneCutInLeveledIntraL0) {
  CheckPointLookupAcrossRangeTombstoneCut();
}

TEST_F(DBBlobBasicTest, BlobReferenceOptionCutsEachPlacementTarget) {
  // Per-key placement, turned on by a sync point: versions newer than the
  // snapshot go to the proximal level (L5), and older versions go to the last
  // level (L6). Each of the two output levels counts its own references against
  // the cap, and no user key spans two files of one level.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 7;
  options.last_level_temperature = Temperature::kCold;
  options.target_file_size_base = 1ULL << 30;
  options.blob_indirection_max_references_per_sst = 4096;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  constexpr int kKeys = 5000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(Key(i), "old" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  const Snapshot* const snapshot = db_->GetSnapshot();
  const SequenceNumber split = snapshot->GetSequenceNumber();
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(Key(i), "new" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->SetCallBack(
      "Compaction::SupportsPerKeyPlacement:Enabled",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::PrepareTimes():preclude_last_level_min_seqno",
      [&](void* arg) { *static_cast<SequenceNumber*>(arg) = split; });
  SyncPoint::GetInstance()->EnableProcessing();
  const Defer cleanup([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(options.statistics->Reset());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  ASSERT_TRUE(metadata.levels[0].files.empty());
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  for (int level : {5, 6}) {
    SCOPED_TRACE(level);
    const auto& files = metadata.levels[level].files;
    // Each level gets 5000 references, so the cap cuts it once: one file has
    // 4096 references and the other has the rest.
    ASSERT_EQ(files.size(), 2U);
    ASSERT_LT(files[0].largestkey, files[1].smallestkey);
    std::multiset<uint64_t> counts;
    for (const auto& file : files) {
      const auto found = properties.find(file.db_path + file.name);
      ASSERT_NE(found, properties.end()) << file.name;
      BlobReferenceMetadataDescriptor descriptor;
      ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
          found->second->blob_reference_descriptor, &descriptor));
      counts.insert(descriptor.reference_count);
    }
    ASSERT_EQ(counts, (std::multiset<uint64_t>{4096, kKeys - 4096}));
  }
  ASSERT_EQ(options.statistics->getTickerCount(
                COMPACTION_OUTPUT_BLOB_REFERENCE_LIMIT_CUTS),
            2U);
  for (int i = 0; i < kKeys; i += 499) {
    ASSERT_EQ(Get(Key(i)), "new" + std::to_string(i));
    ASSERT_EQ(Get(Key(i), snapshot), "old" + std::to_string(i));
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBBlobBasicTest, BlobReferenceOptionRange) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.blob_indirection_max_references_per_sst = 4095;
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());
  options.blob_indirection_max_references_per_sst =
      kMaxBlobIndirectionMaxReferencesPerSst + 1;
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());
  options.blob_indirection_max_references_per_sst =
      kMaxBlobIndirectionMaxReferencesPerSst;
  Reopen(options);
  ASSERT_TRUE(
      db_->SetOptions({{"blob_indirection_max_references_per_sst", "4095"}})
          .IsInvalidArgument());
  ASSERT_OK(
      db_->SetOptions({{"blob_indirection_max_references_per_sst", "4096"}}));
  ASSERT_EQ(dbfull()->GetOptions().blob_indirection_max_references_per_sst,
            4096U);
}

TEST_F(DBBlobBasicTest, BlobMetadataAmbiguityResolvesAfterManifestRecovery) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.max_bgerror_resume_count = 0;
  CreateAndReopenWithCF({"blob"}, options);
  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put(1, "key" + std::to_string(i), value));
  }
  ASSERT_OK(Flush(1));
  ColumnFamilyData* const cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles_[1])->cfd();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete(1, "key" + std::to_string(i)));
  }
  ASSERT_OK(Flush(1));
  CompactRangeOptions exact_options;
  exact_options.change_level = true;
  exact_options.target_level = 1;
  exact_options.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  exact_options.blob_garbage_collection_policy =
      BlobGarbageCollectionPolicy::kDisable;
  ASSERT_OK(db_->CompactRange(exact_options, handles_[1], nullptr, nullptr));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  std::atomic<int> failures{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (failures.fetch_add(1) == 0) {
          auto* status = static_cast<IOStatus*>(arg);
          *status = IOStatus::IOError("Injected retryable blob MANIFEST error");
          status->SetRetryable(true);
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_TRUE(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}).IsIOError());
  ASSERT_EQ(failures.load(), 1);
  // The MANIFEST write result is unknown, so no indirect blob GC job can start
  // until MANIFEST recovery.
  ASSERT_TRUE(TryBeginGcJob(cfd).IsBusy());
  // TEST_RunIndirectBlobGCBatch does not report errors through
  // BackgroundCompaction. So the test sets the same retryable MANIFEST error as
  // the background error, and then calls Resume().
  const IOStatus io_status = dbfull()->GetVersionSet()->io_status();
  ASSERT_TRUE(io_status.IsIOError());
  dbfull()->TEST_SetBGError(io_status, BackgroundErrorReason::kManifestWrite);
  sync_point->ClearCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest");
  ASSERT_OK(db_->Resume());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(TryBeginGcJob(cfd));
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, handles_[1], nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(Get(1, "key3"), value);
  ASSERT_OK(Put(1, "after-recovery", value));
}
TEST_F(DBBlobBasicTest, IndirectBlobGCRunsAfterAmbiguityResolves) {
  // A background indirect blob GC install fails its MANIFEST write, so the
  // outcome of its metadata commit is unknown until recovery. A GC attempt in
  // that state (BeginGcJob returns Busy) ends with no error and no install.
  // After Resume() recovers the MANIFEST, GC runs again by itself: no new write
  // and no manual compaction is needed.
  Options options = IndirectBlobGCOptions();
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  std::atomic<int> failures{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (failures.fetch_add(1) == 0) {
          auto* status = static_cast<IOStatus*>(arg);
          *status = IOStatus::IOError("Injected retryable blob MANIFEST error");
          status->SetRetryable(true);
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_EQ(failures.load(), 1);
  ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_TRUE(TryBeginGcJob(cfd).IsBusy());
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);

  // While the outcome is unknown, a GC attempt ends quietly.
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_number}));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);

  sync_point->ClearCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest");
  ASSERT_OK(db_->Resume());
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

// A MANIFEST write can fail with a status code other than IOError, for
// example Corruption from a checksum handoff mismatch. Its record may still be
// in the MANIFEST, so the result of the GC install is unknown, as after an
// IOError. The test fails the MANIFEST write of a background GC job with a
// Corruption after the record is synced. The job must report its own error
// with the reason kManifestWrite, and no GC job can start (BeginGcJob()
// returns Busy) while the result is unknown. A MANIFEST error that is not an
// IOError is fatal, so DB::Resume() cannot clear it. The reopen recovers the
// MANIFEST and finds the synced GC edit.
TEST_F(DBBlobBasicTest, IndirectBlobGCNonIOErrorManifestFailureIsUnknown) {
  auto errors = std::make_shared<BackgroundErrorReasonRecorder>();
  Options options = IndirectBlobGCOptions();
  options.listeners.push_back(errors);
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  std::atomic<int> failures{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (failures.fetch_add(1) == 0) {
          *static_cast<IOStatus*>(arg) =
              IOStatus::Corruption("injected gc corruption");
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_EQ(failures.load(), 1);
  const Status bg_error = dbfull()->TEST_GetBGError();
  ASSERT_TRUE(bg_error.IsCorruption()) << bg_error.ToString();
  ASSERT_NE(bg_error.ToString().find("injected gc corruption"),
            std::string::npos)
      << bg_error.ToString();
  ASSERT_EQ(errors->Reasons(), std::vector<BackgroundErrorReason>{
                                   BackgroundErrorReason::kManifestWrite});
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_TRUE(TryBeginGcJob(cfd).IsBusy());

  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  Close();
  options.listeners.clear();
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

TEST_F(DBBlobBasicTest, RepairRefusesDbWithValidRelocationFile) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("legacy", "value"));
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  const ImmutableOptions immutable_options = cfd->ioptions();
  const MutableCFOptions mutable_options = cfd->GetLatestMutableCFOptions();
  Close();
  const std::string payload = "stored";
  BlobRelocationFileMetadata metadata;
  uint64_t size = 0;
  constexpr uint64_t number = 1000000;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, BlockBasedTableOptions(), 0, number,
      {{1, 42, payload, kNoCompression}}, &metadata, &size);
  const std::string path = BlobFileName(dbname_, number);
  std::string before;
  ASSERT_OK(ReadFileToString(env_, path, &before));
  ASSERT_TRUE(RepairDB(dbname_, options).IsNotSupported());
  std::string after;
  ASSERT_OK(ReadFileToString(env_, path, &after));
  ASSERT_EQ(before, after);
}
TEST_F(DBBlobBasicTest, BlobReferenceCensusShutdownAfterDispatch) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  Reopen(options);

  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  Close();
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->LoadDependency(
      {{"DBImpl::BGWorkBlobReferenceCensus:BeforeBuildReady",
        "DBBlobBasicTest::CensusShutdownWorkerDispatched"},
       {"DBBlobBasicTest::ReleaseCensusShutdownWorker",
        "DBImpl::BGWorkBlobReferenceCensus:BeforeBuildWait"},
       {"DBImpl::BGWorkBlobReferenceCensus:Done",
        "DBBlobBasicTest::CensusShutdownWorkerDone"}});
  sync_point->EnableProcessing();
  bool released = false;
  const Defer cleanup([&] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::ReleaseCensusShutdownWorker");
    }
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  Reopen(options);
  TEST_SYNC_POINT("DBBlobBasicTest::CensusShutdownWorkerDispatched");
  // The worker has taken a live CF from the queue, but shutdown starts before
  // the build sets up its state, so the build returns at once. In
  // ASSERT_STATUS_CHECKED builds, the default OK status that this path does not
  // use must still be marked as checked.
  dbfull()->CancelAllBackgroundWork(/*wait=*/false);
  TEST_SYNC_POINT("DBBlobBasicTest::ReleaseCensusShutdownWorker");
  released = true;
  TEST_SYNC_POINT("DBBlobBasicTest::CensusShutdownWorkerDone");
  Close();
}

namespace {
// Checks that DB::OpenForReadOnly(), DB::OpenAsSecondary() and DB::Open() with
// best_efforts_recovery = true all reject the DB at `dbname` with `options`.
// `is_expected` names the expected kind of error, for example
// &Status::IsNotSupported. A failed open leaves no DB open, and the check
// closes any DB that opens by mistake, so no DB stays open between checks.
void CheckLimitAppliesToOtherOpens(Env* env, const std::string& dbname,
                                   Options options,
                                   const std::string& secondary_name,
                                   bool (Status::*is_expected)() const) {
  std::unique_ptr<DB> readonly;
  Status s = DB::OpenForReadOnly(options, dbname, &readonly);
  EXPECT_TRUE((s.*is_expected)()) << "read-only open: " << s.ToString();
  readonly.reset();
  std::unique_ptr<DB> secondary;
  s = DB::OpenAsSecondary(
      options, dbname, test::PerThreadDBPath(env, secondary_name), &secondary);
  EXPECT_TRUE((s.*is_expected)()) << "secondary open: " << s.ToString();
  secondary.reset();
  options.best_efforts_recovery = true;
  std::unique_ptr<DB> best_efforts;
  s = DB::Open(options, dbname, &best_efforts);
  EXPECT_TRUE((s.*is_expected)()) << "best-efforts open: " << s.ToString();
  best_efforts.reset();
}
}  // namespace

TEST_F(DBBlobBasicTest, FifoRejectsOwnStickyFenceAfterPolicyDisable) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.max_open_files = -1;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("feature", "value"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_indirection", "false"}}));
  Close();
  options.enable_blob_indirection = false;
  options.compaction_style = kCompactionStyleFIFO;
  ASSERT_TRUE(TryReopen(options).IsNotSupported());
  CheckLimitAppliesToOtherOpens(env_, dbname_, options, "fifo_fence_secondary",
                                &Status::IsNotSupported);
  options.compaction_style = kCompactionStyleLevel;
  Reopen(options);
  ASSERT_EQ(Get("feature"), "value");
}

TEST_F(DBBlobBasicTest, FifoRejectsOnlyOwnColumnFamilyFence) {
  Options legacy = GetDefaultOptions();
  legacy.create_if_missing = true;
  legacy.max_open_files = -1;
  legacy.compaction_style = kCompactionStyleFIFO;
  legacy.num_levels = 1;
  DestroyAndReopen(legacy);
  ColumnFamilyOptions feature(GetDefaultOptions());
  feature.enable_blob_files = true;
  feature.enable_blob_indirection = true;
  feature.min_blob_size = 0;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(feature, "feature", &handle));
  ASSERT_OK(db_->Put(WriteOptions(), handle, "key", "value"));
  ASSERT_OK(db_->Flush(FlushOptions(), handle));
  delete handle;
  Close();
  // The first open writes a new MANIFEST that holds the DB-global format fence.
  // The second open replays it. Blob indirection, and so the per-CF fence, is
  // not supported with FIFO compaction (CheckBlobIndirectionCompactionStyle()).
  // Neither open sets the per-CF fence on the FIFO default CF, so both opens
  // succeed.
  for (int open = 0; open < 2; ++open) {
    SCOPED_TRACE(open);
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> database;
    ASSERT_OK(DB::Open(DBOptions(legacy), dbname_,
                       {{kDefaultColumnFamilyName, ColumnFamilyOptions(legacy)},
                        {"feature", feature}},
                       &handles, &database));
    std::string value;
    ASSERT_OK(database->Get(ReadOptions(), handles[1], "key", &value));
    ASSERT_EQ(value, "value");
    for (ColumnFamilyHandle* opened : handles) {
      delete opened;
    }
    database.reset();
  }
}

TEST_F(DBBlobBasicTest, FifoRejectsFeatureButPreservesLegacyBlobDb) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.max_open_files = -1;
  options.compaction_style = kCompactionStyleFIFO;
  options.num_levels = 1;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("legacy", "legacy_value"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("legacy"), "legacy_value");
  ASSERT_TRUE(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_indirection", "true"}})
                  .IsNotSupported());
  ColumnFamilyOptions feature(options);
  feature.enable_blob_indirection = true;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_TRUE(db_->CreateColumnFamily(feature, "unsupported", &handle)
                  .IsNotSupported());
  ASSERT_EQ(handle, nullptr);
  Close();
  options.enable_blob_indirection = true;
  ASSERT_TRUE(TryReopen(options).IsNotSupported());
  std::unique_ptr<DB> readonly;
  ASSERT_TRUE(
      DB::OpenForReadOnly(options, dbname_, &readonly).IsNotSupported());
  ASSERT_EQ(readonly, nullptr);
  // The multi-CF read-only open and the secondary open check each CF too.
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_TRUE(DB::OpenForReadOnly(
                  DBOptions(options), dbname_,
                  {ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                                          ColumnFamilyOptions(options))},
                  &handles, &readonly)
                  .IsNotSupported());
  ASSERT_EQ(readonly, nullptr);
  ASSERT_TRUE(handles.empty());
  std::unique_ptr<DB> secondary;
  ASSERT_TRUE(DB::OpenAsSecondary(options, dbname_,
                                  test::PerThreadDBPath(env_, "fifo_secondary"),
                                  &secondary)
                  .IsNotSupported());
  ASSERT_EQ(secondary, nullptr);
  options.enable_blob_indirection = false;
  Reopen(options);
  ASSERT_EQ(Get("legacy"), "legacy_value");
}

TEST_F(DBBlobBasicTest, SanitizedNumLevelsMatchesSanitizeCfOptions) {
  // CheckBlobIndirectionCompactionStyle() needs the level count that the CF
  // really gets, also when it checks the raw options of DB::Open() and
  // CreateColumnFamily(). SanitizedNumLevels() computes it, and
  // SanitizeCfOptions() must give the same result. Each case has an expected
  // value written by hand: at least one level, at least two for leveled
  // compaction, and at least three for universal compaction with ingest behind
  // (DB or CF option). The test checks both functions against this value, not
  // against each other. The SanitizeCfOptions() check also covers that it reads
  // the DB ingest-behind option from ImmutableDBOptions and that no later step
  // in SanitizeCfOptions() changes num_levels.
  struct Case {
    int num_levels;
    int expected;
    CompactionStyle style;
    bool db_ingest_behind;
    bool cf_ingest_behind;
  };
  const Case cases[] = {
      {0, 2, kCompactionStyleLevel, false, false},
      {1, 2, kCompactionStyleLevel, false, false},
      {5, 5, kCompactionStyleLevel, false, false},
      {0, 1, kCompactionStyleUniversal, false, false},
      {1, 1, kCompactionStyleUniversal, false, false},
      {2, 2, kCompactionStyleUniversal, false, false},
      {1, 3, kCompactionStyleUniversal, true, false},
      {1, 3, kCompactionStyleUniversal, false, true},
      {5, 5, kCompactionStyleUniversal, false, true},
      {1, 1, kCompactionStyleNone, false, false},
      {1, 1, kCompactionStyleNone, false, true},
      {1, 1, kCompactionStyleFIFO, false, false},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE("style=" + std::to_string(static_cast<int>(c.style)) +
                 " num_levels=" + std::to_string(c.num_levels) +
                 " db_ingest_behind=" + std::to_string(c.db_ingest_behind) +
                 " cf_ingest_behind=" + std::to_string(c.cf_ingest_behind));
    ColumnFamilyOptions cf_options;
    cf_options.compaction_style = c.style;
    cf_options.num_levels = c.num_levels;
    cf_options.cf_allow_ingest_behind = c.cf_ingest_behind;
    DBOptions db_options;
    db_options.allow_ingest_behind = c.db_ingest_behind;
    EXPECT_EQ(SanitizedNumLevels(cf_options, c.db_ingest_behind), c.expected);
    EXPECT_EQ(SanitizeCfOptions(ImmutableDBOptions(db_options),
                                /*read_only=*/false, cf_options)
                  .num_levels,
              c.expected);
  }
}

TEST_F(DBBlobBasicTest, BlobIndirectionRejectsOneLevel) {
  // Blob indirection rejects a CF that has only one level, for the reason in
  // CheckBlobIndirectionCompactionStyle(): universal compaction or
  // kCompactionStyleNone with num_levels = 1. Leveled compaction always gets
  // at least two levels, and universal compaction with ingest behind at least
  // three, so those are accepted with num_levels = 1. Every entry point gives
  // the same answer: DB::Open(), CreateColumnFamily(), SetOptions(), the
  // read-only and secondary opens, and the reopen of a CF that has used blob
  // indirection with the option off.
  const auto make_options = [this](CompactionStyle style, int num_levels,
                                   bool indirection) {
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.compaction_style = style;
    options.num_levels = num_levels;
    return options;
  };

  // DB::Open().
  struct OpenCase {
    CompactionStyle style;
    bool cf_ingest_behind;
    bool expect_ok;
  };
  for (const OpenCase& c : {OpenCase{kCompactionStyleUniversal, false, false},
                            OpenCase{kCompactionStyleNone, false, false},
                            OpenCase{kCompactionStyleLevel, false, true},
                            OpenCase{kCompactionStyleUniversal, true, true}}) {
    SCOPED_TRACE("style=" + std::to_string(static_cast<int>(c.style)) +
                 " cf_ingest_behind=" + std::to_string(c.cf_ingest_behind));
    Options options = make_options(c.style, /*num_levels=*/1, true);
    options.cf_allow_ingest_behind = c.cf_ingest_behind;
    Close();
    ASSERT_OK(DestroyDB(dbname_, options));
    const Status s = TryReopen(options);
    if (c.expect_ok) {
      ASSERT_OK(s);
      ASSERT_OK(Put("key", "value"));
      ASSERT_OK(Flush());
      ASSERT_EQ(Get("key"), "value");
    } else {
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    }
    Close();
  }
  {
    Options options =
        make_options(kCompactionStyleUniversal, /*num_levels=*/2, true);
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", "value"));
    ASSERT_OK(Flush());
    ASSERT_EQ(Get("key"), "value");
  }

  // CreateColumnFamily().
  {
    ColumnFamilyOptions one(
        make_options(kCompactionStyleUniversal, /*num_levels=*/1, true));
    ColumnFamilyHandle* handle = nullptr;
    const Status s = db_->CreateColumnFamily(one, "one", &handle);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_EQ(handle, nullptr);
    ColumnFamilyOptions two(
        make_options(kCompactionStyleUniversal, /*num_levels=*/2, true));
    ASSERT_OK(db_->CreateColumnFamily(two, "two", &handle));
    ASSERT_OK(db_->DropColumnFamily(handle));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(handle));
  }

  // SetOptions() turning the option on.
  for (const int num_levels : {1, 2}) {
    SCOPED_TRACE("num_levels=" + std::to_string(num_levels));
    DestroyAndReopen(
        make_options(kCompactionStyleUniversal, num_levels, false));
    const Status s = db_->SetOptions({{"enable_blob_indirection", "true"}});
    if (num_levels == 1) {
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    } else {
      ASSERT_OK(s);
    }
  }

  // Read-only and secondary opens of an existing DB.
  {
    Options options =
        make_options(kCompactionStyleUniversal, /*num_levels=*/1, false);
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", "value"));
    ASSERT_OK(Flush());
    Close();
    options.enable_blob_indirection = true;
    std::unique_ptr<DB> readonly;
    Status s = DB::OpenForReadOnly(options, dbname_, &readonly);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_EQ(readonly, nullptr);
    std::unique_ptr<DB> secondary;
    s = DB::OpenAsSecondary(options, dbname_,
                            test::PerThreadDBPath(env_, "one_level_secondary"),
                            &secondary);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_EQ(secondary, nullptr);
  }

  // A CF that has used blob indirection keeps its format fence after the
  // option is turned off, so a reopen with one level is rejected too. This
  // holds for DB::Open(), the read-only and secondary opens, and the
  // best-efforts open. The flush keeps all data in L0, so a reopen with
  // num_levels = 1 does not fail for a file in a deeper level.
  {
    Options options =
        make_options(kCompactionStyleUniversal, /*num_levels=*/2, true);
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", "value"));
    ASSERT_OK(Flush());
    ASSERT_EQ(NumTableFilesAtLevel(0), 1);
    ASSERT_OK(db_->SetOptions({{"enable_blob_indirection", "false"}}));
    Close();
    options.enable_blob_indirection = false;
    options.num_levels = 1;
    const Status s = TryReopen(options);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    CheckLimitAppliesToOtherOpens(env_, dbname_, options,
                                  "one_level_fence_secondary",
                                  &Status::IsNotSupported);
    options.num_levels = 2;
    Reopen(options);
    ASSERT_EQ(Get("key"), "value");
  }
}

TEST_F(DBBlobBasicTest, BatchWithRelocationChangesPublishesFlushAtomically) {
  // Background: a LogAndApply batch installs the new Versions and then runs the
  // writer callbacks, for example the one that removes the flushed memtables.
  // No other thread may take the DB mutex between these two steps. Otherwise
  // it sees the flushed data twice, once in the new L0 file and once in the
  // immutable memtable, and a memtable switch in that state builds a
  // SuperVersion that applies a merge operand twice.
  //
  // Setup: the default CF holds "base" in an SST and the merge operand "a" in
  // its memtable. CF "x" is fenced. A first LogAndApply call (thread w0)
  // blocks in its MANIFEST write. Meanwhile an install of a relocation file in
  // "x" (thread y) and a flush of the default CF queue behind it. When w0
  // finishes, y leads one batch with both edits, so the batch has relocation
  // changes. A prober thread takes the DB mutex whenever it is free and
  // checks that the default CF never has the new L0 file while the flushed
  // memtable is still listed.
  Options options_x = GetDefaultOptions();
  options_x.create_if_missing = true;
  options_x.disable_auto_compactions = true;
  options_x.enable_blob_files = true;
  options_x.enable_blob_indirection = true;
  options_x.min_blob_size = 0;
  DestroyAndReopen(options_x);
  Options options_d = options_x;
  options_d.enable_blob_files = false;
  options_d.enable_blob_indirection = false;
  options_d.merge_operator = MergeOperators::CreateStringAppendOperator();
  CreateColumnFamilies({"x"}, options_x);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "x"},
                           std::vector<Options>{options_d, options_x});
  const std::string key = "key";
  ASSERT_OK(Put(1, key, "x-value"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put(0, "k", "base"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(db_->Merge(WriteOptions(), handles_[0], "k", "a"));
  ASSERT_EQ(Get(0, "k"), "base,a");

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd =
      static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  ColumnFamilyData* default_cfd =
      static_cast<ColumnFamilyHandleImpl*>(handles_[0])->cfd();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options_x;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, "x-value", kNoCompression}},
      &metadata, &relocation_file_size);
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));

  ManifestWriteBlocker manifest_write_blocker;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  manifest_write_blocker.Install();
  SyncPoint::GetInstance()->EnableProcessing();

  std::atomic<bool> stop_prober{false};
  std::atomic<int> half_finished_views{0};
  port::Thread prober([&] {
    InstrumentedMutex* db_mutex = dbfull()->mutex();
    while (!stop_prober.load()) {
      if (!db_mutex->TryLock()) {
        continue;
      }
      if (default_cfd->current()->storage_info()->NumLevelFiles(0) == 2 &&
          default_cfd->imm()->NumNotFlushed() == 1) {
        half_finished_views.fetch_add(1);
      }
      db_mutex->Unlock();
    }
  });
  port::Thread w0([&] {
    VersionEdit edit;
    edit.SetColumnFamily(default_cfd->GetID());
    EXPECT_OK(ApplyVersionEdit(default_cfd, &edit, false));
  });
  ASSERT_TRUE(manifest_write_blocker.WaitForFirstWriteBlocked());
  port::Thread y([&] { EXPECT_OK(ApplyVersionEdit(cfd, &install, false)); });
  ASSERT_TRUE(manifest_write_blocker.WaitForQueuedCallers(2));
  port::Thread flusher([&] {
    FlushOptions flush_options;
    flush_options.wait = true;
    EXPECT_OK(db_->Flush(flush_options, handles_[0]));
  });
  ASSERT_TRUE(manifest_write_blocker.WaitForQueuedCallers(3));
  manifest_write_blocker.ReleaseFirstWrite();
  w0.join();
  y.join();
  flusher.join();
  stop_prober.store(true);
  prober.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // y and the flush shared one batch.
  ASSERT_EQ(2, manifest_write_blocker.manifest_writes());
  EXPECT_EQ(0, half_finished_views.load());
  ASSERT_EQ(2, default_cfd->current()->storage_info()->NumLevelFiles(0));
  ASSERT_EQ(0, default_cfd->imm()->NumNotFlushed());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable(default_cfd));
  EXPECT_EQ("base,a", Get(0, "k"));
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions(), handles_[0]));
  it->Seek("k");
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ("base,a", it->value().ToString());
  ASSERT_OK(it->status());
  EXPECT_EQ("x-value", Get(1, key));
}

TEST_F(DBBlobBasicTest, ReplacedVersionRelocationStateIsFreedUnlocked) {
  // Each flush of a fenced CF changes its blob files, so the new Version gets
  // its own relocation state. The replaced Version is destroyed under the DB
  // mutex. When it is the last owner of its relocation state, it hands the
  // state to a JobContext, which frees it without the mutex.
  // The census also owns the relocation state of a recent Version, through its
  // change log or its worker, and frees that state itself. So the test pins
  // the first Version with an iterator until the census no longer owns its
  // state. Then the iterator release destroys the Version, which is the last
  // owner and hands the state to a JobContext.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key0", "value0"));
  ASSERT_OK(Flush());
  std::unique_ptr<Iterator> pinned(db_->NewIterator(ReadOptions()));
  std::atomic<int> deferred{0};
  std::atomic<int> freed{0};
  SyncPoint::GetInstance()->SetCallBack(
      "Version::~Version:DeferRelocationState",
      [&](void*) { deferred.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "JobContext::Clean:FreeBlobRelocationStates", [&](void*) {
        // The DB mutex is free here: another thread can take it.
        std::thread locker([&]() {
          dbfull()->TEST_LockMutex();
          dbfull()->TEST_UnlockMutex();
        });
        locker.join();
        freed.fetch_add(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 1; i <= 3; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  // Let the census apply the flushes first, so it no longer owns the state of
  // the first Version and the iterator release is its last owner.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  pinned.reset();
  // The next flush runs FindObsoleteFiles(), which hands the state that the
  // iterator release deferred to its JobContext.
  ASSERT_OK(Put("key4", "value4"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_GE(deferred.load(), 1);
  EXPECT_GE(freed.load(), 1);
  // FindObsoleteFiles() moved every deferred state into a JobContext, so none
  // is left in the VersionSet.
  dbfull()->TEST_LockMutex();
  std::vector<std::shared_ptr<void>> left;
  dbfull()->GetVersionSet()->TakeObsoleteBlobRelocationStates(&left);
  dbfull()->TEST_UnlockMutex();
  EXPECT_TRUE(left.empty());
  for (int i = 0; i <= 4; ++i) {
    EXPECT_EQ(Get("key" + std::to_string(i)), "value" + std::to_string(i));
  }
}

TEST_F(DBBlobBasicTest, DeferredRelocationStateOutlivesDroppedColumnFamily) {
  // CF "x" deletes relocation file R, so the Version that held R dies. Its
  // relocation file metadata is freed under the DB mutex (the file's deleter
  // uses the CF), and only its file table is deferred. A flush of the default
  // CF takes the table into its JobContext; "x" is dropped and destroyed
  // before the JobContext frees it.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"x"}, options);
  const std::string key = "key";
  const std::string expected = "x-value";
  ASSERT_OK(Put(1, key, expected));
  ASSERT_OK(Flush(1));

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd =
      static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, expected, kNoCompression}},
      &metadata, &relocation_file_size);
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  ASSERT_OK(ApplyVersionEdit(cfd, &install, /*new_descriptor_log=*/false));
  VersionEdit deletion;
  deletion.SetColumnFamily(cfd->GetID());
  deletion.DeleteBlobRelocationFile(relocation_file_number);
  ASSERT_OK(ApplyVersionEdit(cfd, &deletion, /*new_descriptor_log=*/false));

  port::Mutex sync_mutex;
  port::CondVar sync_cv(&sync_mutex);
  bool found = false;
  bool dropped = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallFlush:FilesFound", [&](void*) {
        MutexLock lock(&sync_mutex);
        found = true;
        sync_cv.SignalAll();
        while (!dropped) {
          sync_cv.Wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put(0, "default-key", "default-value"));
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options, handles_[0]));
  {
    MutexLock lock(&sync_mutex);
    while (!found) {
      sync_cv.Wait();
    }
  }
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  handles_.resize(1);
  {
    MutexLock lock(&sync_mutex);
    dropped = true;
    sync_cv.SignalAll();
  }
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable(handles_[0]));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Get(0, "default-key"), "default-value");
}

TEST_F(DBBlobBasicTest, IndirectMultiGetUsesContiguousThirtyTwoRequestBatch) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_file_size = 1 << 20;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  constexpr size_t count = 32;
  std::array<std::string, count> key_strings;
  std::array<Slice, count> keys;
  const std::string expected(1024, 'v');
  for (size_t i = 0; i < count; ++i) {
    key_strings[i] = Key(static_cast<int>(i));
    keys[i] = key_strings[i];
    ASSERT_OK(Put(keys[i], expected));
  }
  ASSERT_OK(Flush());
  ReadOptions read_options;
  read_options.fill_cache = false;
  std::array<PinnableSlice, count> values;
  std::array<Status, count> statuses;
  db_->MultiGet(read_options, db_->DefaultColumnFamily(), count, keys.data(),
                values.data(), statuses.data(), /*sorted_input=*/true);
  for (size_t i = 0; i < count; ++i) {
    ASSERT_OK(statuses[i]);
    EXPECT_EQ(values[i], expected);
  }
}

TEST_F(DBBlobBasicTest, WalRecoveryPublishesFirstIndirectionFence) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = false;
  options.min_blob_size = 0;
  options.avoid_flush_during_shutdown = true;
  options.avoid_flush_during_recovery = false;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  const std::string value(4096, 'w');
  ASSERT_OK(Put("wal-only", value));
  ASSERT_OK(db_->FlushWAL(true));
  Close();

  options.enable_blob_indirection = true;
  Reopen(options);
  ASSERT_EQ(Get("wal-only"), value);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    const VersionStorageInfo* storage = dbfull()
                                            ->GetVersionSet()
                                            ->GetColumnFamilySet()
                                            ->GetDefault()
                                            ->current()
                                            ->storage_info();
    ASSERT_TRUE(storage->HasBlobIndirectionFormat());
    ASSERT_FALSE(storage->GetBlobFiles().empty());
    ASSERT_TRUE(storage->GetBlobFiles().front()->IsIndirectOrigin());
  }
  options.enable_blob_indirection = false;
  Reopen(options);
  ASSERT_EQ(Get("wal-only"), value);
}

TEST_F(DBBlobBasicTest, GetBlob) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  ASSERT_OK(Put(key, blob_value));

  ASSERT_OK(Flush());

  ASSERT_EQ(Get(key), blob_value);

  // Try again with no I/O allowed. The table and the necessary blocks should
  // already be in their respective caches; however, the blob itself can only be
  // read from the blob file, so the read should return Incomplete.
  ReadOptions read_options;
  read_options.read_tier = kBlockCacheTier;

  PinnableSlice result;
  ASSERT_TRUE(db_->Get(read_options, db_->DefaultColumnFamily(), key, &result)
                  .IsIncomplete());
}

TEST_F(DBBlobBasicTest, BlobIndirectionWritesExactSstMetadata) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;

  Reopen(options);
  ASSERT_OK(Put("key1", "blob_value_1"));
  ASSERT_OK(Put("key2", "blob_value_2"));
  ASSERT_OK(Flush());

  const VersionStorageInfo* storage = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->current()
                                          ->storage_info();
  ASSERT_TRUE(storage->HasBlobIndirectionFormat());
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  ASSERT_TRUE(storage->GetBlobFiles().front()->IsIndirectOrigin());

  // The flush writes unflattened references (generation == origin), so the
  // normal blob read path finds each value in its origin blob file.
  ASSERT_EQ(Get("key1"), "blob_value_1");
  ASSERT_EQ(Get("key2"), "blob_value_2");

  const FileMetaData* const coarse = storage->LevelFiles(0).front();
  ASSERT_TRUE(coarse->blob_reference_descriptor.empty());
  ASSERT_EQ(coarse->oldest_coarse_indirect_origin_file_number,
            storage->GetBlobFiles().front()->GetBlobFileNumber());
  ASSERT_OK(BuildExactSstAtLevel1());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  const std::string& encoded_descriptor =
      properties.begin()->second->blob_reference_descriptor;
  ASSERT_FALSE(encoded_descriptor.empty());

  BlobReferenceMetadataDescriptor descriptor;
  ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(encoded_descriptor,
                                                        &descriptor));
  EXPECT_FALSE(descriptor.IsEmpty());
  EXPECT_EQ(descriptor.reference_count, 2);
  EXPECT_EQ(descriptor.stored_value_bytes,
            strlen("blob_value_1") + strlen("blob_value_2"));
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusRebuildsAndTracksInstalledSsts) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;

  Reopen(options);
  ASSERT_OK(Put("key1", "blob_value_1"));
  ASSERT_OK(Put("key2", "blob_value_2"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 1);

  // The census is built in the background after open. Reopen now that the
  // format fence exists, so the initial build reads the recovered SST.
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 1);
  ASSERT_EQ(census->generation_count(), 1);

  ASSERT_OK(Put("key3", "blob_value_3"));
  ASSERT_OK(Flush());
  census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 1);
  ASSERT_OK(BuildExactSstAtLevel1());
  census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 1);
  ASSERT_EQ(census->generation_count(), 2);

  ASSERT_OK(Delete("key1"));
  ASSERT_OK(Delete("key2"));
  ASSERT_OK(Delete("key3"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->generation_count(), 0);
}

TEST_F(DBBlobBasicTest, SetOptionsOnFencedColumnFamilyPublishesAtomically) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  auto* const cfd =
      static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
  ASSERT_TRUE(cfd->current()->storage_info()->HasBlobIndirectionFormat());
  ASSERT_FALSE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);

  // With the format fence, the options publication also prepares a census
  // install. A reader that takes the DB mutex during SetOptions must see the
  // options, Version and SuperVersion all old or all new.
  std::unique_ptr<port::Thread> reader;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
        if (reader != nullptr) {
          return;
        }
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        reader = std::make_unique<port::Thread>([mu, cfd]() {
          InstrumentedMutexLock l(mu);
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
  ASSERT_OK(db_->SetDBOptions({{"max_open_files", "100"}}));
  ASSERT_OK(db_->SetOptions({{"disable_auto_compactions", "true"}}));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_NE(reader, nullptr);
  reader->join();
  ASSERT_TRUE(cfd->GetLatestMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->current()->GetMutableCFOptions().disable_auto_compactions);
  ASSERT_TRUE(cfd->GetCurrentMutableCFOptions().disable_auto_compactions);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRelocatesExactLiveSet) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  ASSERT_OK(Put("older", std::string(4096, 'o')));
  ASSERT_OK(Flush());
  const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
  const std::array<std::string, 4> values{
      {std::string(4096, 'a'), std::string(4096, 'b'), std::string(4096, 'c'),
       std::string(4096, 'd')}};
  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }
  ASSERT_OK(Flush());

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFiles().size(), 2U);
  const uint64_t older_file_number = cfd->current()
                                         ->storage_info()
                                         ->GetBlobFiles()
                                         .front()
                                         ->GetBlobFileNumber();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .back()
                                          ->GetBlobFileNumber();
  ASSERT_LT(older_file_number, origin_file_number);

  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_OK(Delete(keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  std::shared_ptr<BlobFileMetaData> source =
      cfd->current()->storage_info()->GetBlobFileMetaData(origin_file_number);
  ASSERT_NE(source, nullptr);
  ASSERT_GE(source->GetGarbageBlobBytes(),
            source->GetTotalBlobBytes() - source->GetGarbageBlobBytes());
  source.reset();

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  const uint64_t route_target =
      storage->GetBlobRelocationRouteTarget(origin_file_number);
  ASSERT_NE(route_target, kInvalidBlobFileNumber);
  ASSERT_NE(storage->GetBlobRelocationFileMetaData(route_target), nullptr);
  ASSERT_NE(storage->GetBlobFileMetaData(older_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    std::string ignored;
    ASSERT_TRUE(db_->Get(ReadOptions(), keys[i], &ignored).IsNotFound());
  }
  ASSERT_EQ(Get(keys.back()), values.back());
  ASSERT_EQ(Get("older"), std::string(4096, 'o'));

  // In MANIFEST replay, the old record that added the input comes before the
  // blob file retirement record of the input. Reopen must accept that the input
  // file is gone from disk, while the older normal blob file is still live.
  const std::string source_path =
      BlobFileName(cfd->ioptions().cf_paths.front().path, origin_file_number);
  DeleteObsoleteFilesAfterCensus();
  ASSERT_TRUE(options.env->FileExists(source_path).IsNotFound());
  Reopen(options);
  ASSERT_EQ(Get(keys.back()), values.back());
  ASSERT_EQ(Get("older"), std::string(4096, 'o'));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(older_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);

  // Compaction garbage accounting (the per-blob-file garbage counters) still
  // uses the value's origin file number. Indirect blob GC has done the blob
  // file retirement of the origin file, so the compaction must ignore that
  // garbage update instead of failing.
  ASSERT_OK(Delete(keys.back()));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  std::string ignored;
  ASSERT_TRUE(db_->Get(ReadOptions(), keys.back(), &ignored).IsNotFound());
  ASSERT_OK(Put("post_gc", "still writable"));
  ASSERT_OK(Flush());

  Reopen(options);
  ASSERT_EQ(Get("post_gc"), "still writable");
}

namespace {
// Sends every compaction back to local execution. With a separate remote
// compaction pool, background compactions still start on remote coordinator
// threads.
class LocalOnlyCompactionService : public CompactionService {
 public:
  const char* Name() const override { return "LocalOnlyCompactionService"; }
  CompactionServiceScheduleResponse Schedule(
      const CompactionServiceJobInfo& /*info*/,
      const std::string& /*compaction_service_input*/) override {
    return CompactionServiceScheduleResponse(
        CompactionServiceJobStatus::kUseLocal);
  }
  CompactionServiceJobStatus Wait(const std::string& /*scheduled_job_id*/,
                                  std::string* /*result*/) override {
    return CompactionServiceJobStatus::kUseLocal;
  }
};
}  // namespace

TEST_F(DBBlobBasicTest, IndirectBlobGCChargesItsOwnCacheRole) {
  const auto role_bytes = [](Cache* cache, CacheEntryRole role) {
    size_t bytes = 0;
    cache->ApplyToAllEntries(
        [&](const Slice& /*key*/, Cache::ObjectPtr /*value*/, size_t charge,
            const Cache::CacheItemHelper* helper) {
          if (helper != nullptr && helper->role == role) {
            bytes += charge;
          }
        },
        Cache::ApplyToAllEntriesOptions());
    return bytes;
  };
  for (const bool charged : {true, false}) {
    SCOPED_TRACE(charged);
    BlockBasedTableOptions table_options;
    table_options.block_cache = NewLRUCache(64 << 20);
    if (!charged) {
      table_options.cache_usage_options
          .options_overrides[CacheEntryRole::kIndirectBlobGcWorkingMemory] = {
          CacheEntryRoleOptions::Decision::kDisabled};
    }
    Cache* const cache = table_options.block_cache.get();
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = false;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.env->SetBackgroundThreads(2, Env::Priority::LOW);
    DestroyAndReopen(options);
    ASSERT_OK(Put("older", std::string(4096, 'o')));
    ASSERT_OK(Flush());
    const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
    for (const std::string& key : keys) {
      ASSERT_OK(Put(key, std::string(4096, key.back())));
    }
    ASSERT_OK(Flush());
    for (size_t i = 0; i + 1 < keys.size(); ++i) {
      ASSERT_OK(Delete(keys[i]));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

    // When charging is on, indirect blob GC charges its working memory to the
    // block cache under CacheEntryRole::kIndirectBlobGcWorkingMemory while the
    // live set exists. When that role is disabled, GC charges nothing.
    std::atomic<size_t> gc_bytes{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RunIndirectBlobGC:AfterLiveSet", [&](void* /*arg*/) {
          gc_bytes = std::max(
              gc_bytes.load(),
              role_bytes(cache, CacheEntryRole::kIndirectBlobGcWorkingMemory));
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFiles().size(),
              1U);
    if (charged) {
      ASSERT_GT(gc_bytes.load(), 0U);
    } else {
      ASSERT_EQ(gc_bytes.load(), 0U);
    }
    // The charge ends with the job. The block cache entry stats
    // (DB::Properties::kBlockCacheEntryStats) have a separate entry for
    // CacheEntryRole::kIndirectBlobGcWorkingMemory.
    ASSERT_EQ(role_bytes(cache, CacheEntryRole::kIndirectBlobGcWorkingMemory),
              0U);
    std::map<std::string, std::string> values;
    ASSERT_TRUE(
        db_->GetMapProperty(DB::Properties::kBlockCacheEntryStats, &values));
    ASSERT_EQ(values.count(BlockCacheEntryStatsMapKeys::UsedBytes(
                  CacheEntryRole::kIndirectBlobGcWorkingMemory)),
              1U);
    ASSERT_EQ(Get(keys.back()), std::string(4096, keys.back().back()));
    ASSERT_EQ(Get("older"), std::string(4096, 'o'));
  }
}

TEST_F(DBBlobBasicTest, RelocationFileOpenIOErrorIsNotRemembered) {
  // A short-lived open failure of a relocation file (IOError, or TimedOut from
  // one reader's deadline) fails only the read that hit it. The next read opens
  // the file again.
  class OpenFailureFS : public FileSystemWrapper {
   public:
    explicit OpenFailureFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}
    const char* Name() const override { return "OpenFailureFS"; }
    IOStatus NewRandomAccessFile(const std::string& fname,
                                 const FileOptions& opts,
                                 std::unique_ptr<FSRandomAccessFile>* result,
                                 IODebugContext* dbg) override {
      if (fname.size() >= fail_suffix.size() &&
          fname.compare(fname.size() - fail_suffix.size(), fail_suffix.size(),
                        fail_suffix) == 0 &&
          fail_next.exchange(false)) {
        return fail_with;
      }
      return target()->NewRandomAccessFile(fname, opts, result, dbg);
    }
    std::string fail_suffix;
    IOStatus fail_with;
    std::atomic<bool> fail_next{false};
  };
  const auto fs = std::make_shared<OpenFailureFS>(env_->GetFileSystem());
  CompositeEnvWrapper fault_env(env_, fs);
  Options options = GetDefaultOptions();
  options.env = &fault_env;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  Reopen(options);
  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), value));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t relocation_file =
      cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin);
  ASSERT_NE(relocation_file, kInvalidBlobFileNumber);

  fs->fail_suffix = BlobFileName("", relocation_file);
  for (const IOStatus& injected :
       {IOStatus::IOError("Injected relocation file open failure"),
        IOStatus::TimedOut("Injected relocation file open timeout")}) {
    SCOPED_TRACE(injected.ToString());
    fs->fail_with = injected;
    // Drop the cached reader, so the read opens the file again.
    // BlobFileCache::Evict() is for normal blob files only.
    TableCache::Evict(dbfull()->TEST_table_cache(), relocation_file);
    fs->fail_next.store(true);
    std::string result;
    const Status status = db_->Get(ReadOptions(), "key3", &result);
    EXPECT_EQ(status.code(), injected.code()) << status.ToString();
    ASSERT_FALSE(fs->fail_next.load());
    ASSERT_EQ(Get("key3"), value);
  }
  Close();
}

TEST_F(DBBlobBasicTest, SequentialL0FilesDoNotStall) {
  // Sequential inserts make L0 files with disjoint key ranges. Run twice:
  // - Coarse L0 files (plain Flush()) are never trivially moved, so the level
  //   picker must make a normal L0 pick each time instead of picking nothing.
  // - Exact L0 files (made exact by the test hook) are trivially moved.
  // In both runs L0 stays below the compaction trigger.
  for (const bool exact : {false, true}) {
    SCOPED_TRACE(exact);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.level0_file_num_compaction_trigger = 4;
    DestroyAndReopen(options);
    std::atomic<int> trivial_moves{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:TrivialMove",
        [&](void*) { ++trivial_moves; });
    SyncPoint::GetInstance()->EnableProcessing();
    constexpr int kFiles = 12;
    constexpr int kKeysPerFile = 20;
    for (int file = 0; file < kFiles; ++file) {
      for (int i = 0; i < kKeysPerFile; ++i) {
        ASSERT_OK(Put(Key(file * kKeysPerFile + i), std::string(512, 'v')));
      }
      if (exact) {
        // The helper turns sync point processing off and clears all callbacks
        // when it returns, so register the callback again.
        ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::BackgroundCompaction:TrivialMove",
            [&](void*) { ++trivial_moves; });
        SyncPoint::GetInstance()->EnableProcessing();
      } else {
        ASSERT_OK(Flush());
      }
    }
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_LT(NumTableFilesAtLevel(0),
              options.level0_file_num_compaction_trigger);
    if (exact) {
      EXPECT_GT(trivial_moves.load(), 0);
    } else {
      EXPECT_EQ(trivial_moves.load(), 0);
    }
    for (int key = 0; key < kFiles * kKeysPerFile; ++key) {
      ASSERT_EQ(Get(Key(key)), std::string(512, 'v'));
    }
  }
}

TEST_F(DBBlobBasicTest, IndirectBlobGCTotalsCheckRebuildsCensus) {
  // Indirect blob GC compares the SSTs it read with the census record. An
  // injected mismatch aborts the job and rebuilds the census; the retried job
  // then relocates the live value.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);
  DestroyAndReopen(options);
  ASSERT_OK(Put("older", std::string(4096, 'o')));
  ASSERT_OK(Flush());
  const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
  for (const std::string& key : keys) {
    ASSERT_OK(Put(key, std::string(4096, key.back())));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .back()
                                          ->GetBlobFileNumber();
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_OK(Delete(keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::atomic<int> checks{0};
  std::atomic<int> rebuilds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        if (checks++ == 0) {
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:ReadSst",
      [&](void* /*arg*/) { ++rebuilds; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  EXPECT_GE(checks.load(), 2);
  // The census was rebuilt by reading the SSTs again.
  EXPECT_GT(rebuilds.load(), 0);
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  EXPECT_NE(cfd->current()->storage_info()->GetBlobRelocationRouteTarget(
                origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get(keys.back()), std::string(4096, keys.back().back()));
  ASSERT_EQ(Get("older"), std::string(4096, 'o'));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCSuppressesMismatchRebuildCannotClear) {
  // A mismatch that stays after the census rebuild suppresses that input until
  // its census bytes change, instead of rebuilding at every Version. An
  // unrelated Version does not retry the input. A change to its references
  // does.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);
  DestroyAndReopen(options);
  const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
  for (const std::string& key : keys) {
    ASSERT_OK(Put(key, std::string(4096, key.back())));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .back()
                                          ->GetBlobFileNumber();
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_OK(Delete(keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::atomic<bool> inject{true};
  std::atomic<int> checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        ++checks;
        if (inject.load()) {
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  for (int round = 0; round < 5; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  // The first mismatch rebuilt the census. The second mismatch suppressed the
  // input. No more GC attempts followed.
  EXPECT_EQ(cfd->blob_reference_census()->gc_mismatch_suppress_count(), 1U);
  EXPECT_EQ(checks.load(), 2);
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  EXPECT_EQ(cfd->current()->storage_info()->GetBlobRelocationRouteTarget(
                origin_file_number),
            kInvalidBlobFileNumber);

  // An unrelated Version keeps the input suppressed.
  inject = false;
  ASSERT_OK(Put("other", "v"));
  ASSERT_OK(Flush());
  for (int round = 0; round < 5; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  EXPECT_EQ(checks.load(), 2);

  // Dropping the last live value changes the input's census bytes. GC runs
  // again, finds no live value, and removes the input by blob file retirement,
  // with no output.
  ASSERT_OK(Delete(keys.back()));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  for (int round = 0; round < 5; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  EXPECT_GT(checks.load(), 2);
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  EXPECT_EQ(
      cfd->current()->storage_info()->GetBlobFileMetaData(origin_file_number),
      nullptr);
  EXPECT_EQ(cfd->current()->storage_info()->GetBlobRelocationRouteTarget(
                origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get(keys.back()), "NOT_FOUND");
  ASSERT_EQ(Get("other"), "v");
}

// Writes two blob files with four 4 KB values each: keys "a0" to "a3" in the
// first and "b0" to "b3" in the second. It deletes all but the last value of
// each and compacts, so both files are indirect blob GC candidates. Returns
// the two blob file numbers.
static std::pair<uint64_t, uint64_t> WriteTwoMismatchCandidates(DBImpl* db) {
  std::array<uint64_t, 2> files{};
  const std::array<char, 2> prefixes{{'a', 'b'}};
  for (size_t f = 0; f < files.size(); ++f) {
    for (int i = 0; i < 4; ++i) {
      EXPECT_OK(db->Put(WriteOptions(),
                        std::string(1, prefixes[f]) + std::to_string(i),
                        std::string(4096, 'v')));
    }
    EXPECT_OK(db->Flush(FlushOptions()));
    files[f] = db->GetVersionSet()
                   ->GetColumnFamilySet()
                   ->GetDefault()
                   ->current()
                   ->storage_info()
                   ->GetBlobFiles()
                   .back()
                   ->GetBlobFileNumber();
  }
  for (size_t f = 0; f < files.size(); ++f) {
    for (int i = 0; i < 3; ++i) {
      EXPECT_OK(db->Delete(WriteOptions(),
                           std::string(1, prefixes[f]) + std::to_string(i)));
    }
  }
  EXPECT_OK(db->Flush(FlushOptions()));
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  EXPECT_OK(db->CompactRange(compact_options, nullptr, nullptr));
  return {files[0], files[1]};
}

// Two files whose census mismatch stays after every rebuild. The test injects
// a mismatch at every census totals check (up to 20 checks, an example bound
// that lets the test finish if the census loops). An injected mismatch is
// charged to the first input of the job. The census remembers both files, so
// after one rebuild for each file every later report suppresses its file, and
// the loop stops. GC skips the suppressed inputs: both files stay in the
// Version, with no route and no output.
TEST_F(DBBlobBasicTest, IndirectBlobGCTwoPersistentMismatchesDoNotLoop) {
  Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const auto files = WriteTwoMismatchCandidates(dbfull());
  std::atomic<int> checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        if (checks.fetch_add(1) < 20) {
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  ASSERT_NE(census, nullptr);
  // Wait for the first census build, so that the count below includes it.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const uint64_t builds_before = census->build_count();
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  for (int round = 0; round < 5; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  // One rebuild for each file, then only suppressions.
  EXPECT_LT(checks.load(), 20);
  EXPECT_LE(census->build_count() - builds_before, 2U);
  EXPECT_GE(census->gc_mismatch_suppress_count(), 2U);
  EXPECT_EQ(census->unresolved_mismatch_file_count(), 2U);
  {
    // The loop stopped because both files are suppressed, not because of the
    // rebuild backoff: the census is ready and no build failed.
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_EQ(cfd->blob_reference_census_failures(), 0U);
    EXPECT_TRUE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  EXPECT_TRUE(HasBlobFile(files.first));
  EXPECT_TRUE(HasBlobFile(files.second));
  EXPECT_EQ(RouteTarget(files.first), kInvalidBlobFileNumber);
  EXPECT_EQ(RouteTarget(files.second), kInvalidBlobFileNumber);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(Get("a3"), std::string(4096, 'v'));
  ASSERT_EQ(Get("b3"), std::string(4096, 'v'));
}

// Sets up the state that the mismatch file cap tests start from. It opens the
// DB with `options`, writes the two candidates of WriteTwoMismatchCandidates()
// and returns their file numbers in `files`. Two sync points inject a census
// mismatch at each totals check (up to 20 checks, an example bound that lets
// the test finish if the census loops; `checks` counts them) and set the cap
// of the remembered set to 1 file (an example value). Then it turns on GC and
// lets the census and GC run 5 rounds. The census is left in this state: it
// remembers 1 of the 2 files, so the set is full; the other file requested a
// rebuild at each report, so the count of mismatch rebuilds in a row is above
// 2 (kMismatchRebuildsWithoutBackoff); and the next rebuild waits 1 s. With a
// manual DB clock in `options.env`, the wait does not pass, so no census build
// runs after this function returns. The caller clears the sync points before
// `checks` goes away, and closes the DB before the clock goes away.
static void ReachMismatchFileCapBackoff(DBTestBase* test,
                                        const Options& options,
                                        std::atomic<int>* checks,
                                        std::pair<uint64_t, uint64_t>* files) {
  test->DestroyAndReopen(options);
  *files = WriteTwoMismatchCandidates(test->dbfull());
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [checks](void* arg) {
        if (checks->fetch_add(1) < 20) {
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlobReferenceCensus::ReportMismatch:MaxFiles",
      [](void* arg) { *static_cast<size_t*>(arg) = 1; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(
      test->db_->SetOptions(test->db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  for (int round = 0; round < 5; ++round) {
    test->dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(test->dbfull()->TEST_WaitForCompact());
  }
}

// The remembered set has a cap. ReachMismatchFileCapBackoff() sets it to 1
// file for two files whose mismatch stays. The census remembers only the first
// file, and the set does not grow. The second file then requests a rebuild at
// each report. The third mismatch rebuild in a row waits 1 s, with one ERROR
// line, and each later wait is twice as long, up to 32 s. The test uses a
// manual DB clock, so a wait passes only when the test moves the clock. The
// test moves the clock past each wait and lets the census and GC run again,
// and it checks every wait. Before one build publishes, the test injects one
// more mismatch report. The census job took the last report before that
// build, so the publish fails and the job waits before it counts the new
// report. That wait must still double, because the census counts the waits.
TEST_F(DBBlobBasicTest, IndirectBlobGCMismatchFileCapUsesBackoff) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  // The DB uses `env` and `clock`, so close it before they go away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  // The retry delay of each census build that waits. The test only reads the
  // delay and does not change it. The sync point callbacks use these and
  // report_before_publish (see below), so they are declared before `cleanup`,
  // which clears the callbacks.
  std::mutex delays_mutex;
  std::vector<uint64_t> delays;
  std::atomic<bool> report_before_publish{false};
  std::atomic<int> checks{0};
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay",
      [&delays_mutex, &delays](void* arg) {
        std::lock_guard<std::mutex> lock(delays_mutex);
        delays.push_back(*static_cast<uint64_t*>(arg));
      });
  const auto delay_count = [&delays_mutex, &delays]() {
    std::lock_guard<std::mutex> lock(delays_mutex);
    return delays.size();
  };
  std::pair<uint64_t, uint64_t> files;
  ASSERT_NO_FATAL_FAILURE(
      ReachMismatchFileCapBackoff(this, options, &checks, &files));
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  ASSERT_NE(census, nullptr);
  EXPECT_EQ(census->unresolved_mismatch_file_count(), 1U);
  EXPECT_TRUE(census->MismatchRebuildMustWait());
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_GE(cfd->blob_reference_census_failures(), 1U);
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  EXPECT_EQ(log->Count({"[ERROR] ",
                        "more than two rebuilds in a row; the next rebuild "
                        "waits "}),
            1U);
  EXPECT_LT(checks.load(), 20);
  ASSERT_EQ(delay_count(), 1U);

  // From here, every totals check injects a mismatch. For each later wait, the
  // test moves the clock to the end of the last wait, and runs the census and
  // GC until the next mismatch rebuild waits. That takes up to 5 rounds (an
  // example bound). The expected waits are 1 s, 2 s, 4 s, 8 s, 16 s, and then
  // 32 s (the limit) two times.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  // When armed, the next census publish first gets one mismatch report, as if
  // a GC job reported while the build ran. File number 0 is never remembered,
  // so the report always requests a rebuild. The test arms it once, before
  // the fourth wait (an example choice).
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PublishBlobReferenceCensusWorker:BeforeLockReady",
      [&report_before_publish, census](void*) {
        if (report_before_publish.exchange(false)) {
          census->ReportMismatch(0);
        }
      });
  constexpr uint64_t kSecondMicros = 1000 * 1000;
  const std::vector<uint64_t> expected_delays = {
      1 * kSecondMicros, 2 * kSecondMicros,  4 * kSecondMicros,
      8 * kSecondMicros, 16 * kSecondMicros, 32 * kSecondMicros,
      32 * kSecondMicros};
  for (size_t wait = 1; wait < expected_delays.size(); ++wait) {
    SCOPED_TRACE("wait " + std::to_string(wait));
    if (wait == 3) {
      report_before_publish.store(true);
    }
    clock->Advance(expected_delays[wait - 1]);
    for (int round = 0; round < 5 && delay_count() == wait; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
    }
    ASSERT_EQ(delay_count(), wait + 1);
  }
  EXPECT_FALSE(report_before_publish.load());
  {
    std::lock_guard<std::mutex> lock(delays_mutex);
    EXPECT_EQ(delays, expected_delays);
  }
  EXPECT_EQ(census->unresolved_mismatch_file_count(), 1U);
  EXPECT_EQ(log->Count({"[ERROR] ",
                        "more than two rebuilds in a row; the next rebuild "
                        "waits "}),
            expected_delays.size());
  // The ERROR line names the wait that the census job uses.
  EXPECT_EQ(
      log->Count({"[ERROR] ", "the next rebuild waits 2 s (wait 2 in a row"}),
      1U);
  EXPECT_EQ(log->Count({"[ERROR] ", "the next rebuild waits 32 s"}), 2U);
}

// A matching check that forgets a remembered file leaves room in the full
// remembered set. ReachMismatchFileCapBackoff() first fills the set (cap of 1
// file) and makes the next mismatch rebuild wait for the backoff. The manual
// DB clock keeps the census job in that wait, so no build runs during the rest
// of the test. The test then makes the census calls of a GC job whose check
// matched both files: ClearMismatch() for each checked input, then
// NoteCensusCheckMatched(). The set has room again, so the count of mismatch
// rebuilds in a row goes back to 0, and the next mismatch rebuild does not
// wait. A first report of a file is remembered again.
TEST_F(DBBlobBasicTest, IndirectBlobGCMismatchFileCapResetsAfterMatch) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  // The DB uses `env` and `clock`, so close it before they go away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  std::atomic<int> checks{0};
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  std::pair<uint64_t, uint64_t> files;
  ASSERT_NO_FATAL_FAILURE(
      ReachMismatchFileCapBackoff(this, options, &checks, &files));
  BlobReferenceCensus* const census = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->blob_reference_census();
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->unresolved_mismatch_file_count(), 1U);
  ASSERT_TRUE(census->MismatchRebuildMustWait());

  // The census calls of a GC job whose check matched both inputs. The test
  // does not know which file the census remembers, so it clears both. Clearing
  // a file that the census does not remember changes nothing.
  census->ClearMismatch(files.first);
  census->ClearMismatch(files.second);
  census->NoteCensusCheckMatched();
  EXPECT_EQ(census->unresolved_mismatch_file_count(), 0U);
  EXPECT_EQ(census->mismatch_rebuilds_in_a_row(), 0U);
  EXPECT_FALSE(census->MismatchRebuildMustWait());

  // A first report of a file is remembered again, and it does not suppress
  // the file.
  EXPECT_FALSE(census->ReportMismatch(files.second));
  EXPECT_EQ(census->unresolved_mismatch_file_count(), 1U);
}

// A census mismatch report that arrives after the census job took the last
// report (TakeMismatchReport()) and before the new build starts (BeginBuild())
// asks for the rebuild that starts there. BeginBuild() clears the report, so
// the new build publishes and the census is ready without a failed build and
// its backoff.
TEST_F(DBBlobBasicTest, CensusMismatchDuringBuildStartDoesNotBackOff) {
  Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  ASSERT_NE(census, nullptr);
  std::atomic<bool> armed{false};
  std::atomic<int> injected{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:AfterTakeMismatchReport",
      [&](void* arg) {
        // Inject at the first build slice that took no report: the restart
        // after the report below, right before BeginBuild().
        // The injected report names another file (an example number that no
        // report named yet), so the census treats it as a first report.
        if (!*static_cast<bool*>(arg) && armed.exchange(false)) {
          if (!census->ReportMismatch(file_number + 1000)) {
            ++injected;
          }
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // A first report fails the current build, and the census job restarts it
  // at once.
  census->ReportMismatch(file_number);
  armed = true;
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(injected.load(), 1);
  InstrumentedMutexLock lock(dbfull()->mutex());
  EXPECT_EQ(cfd->blob_reference_census_failures(), 0U);
  EXPECT_TRUE(census->IsReady(cfd->current()->GetVersionNumber()));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCMatchClearsRememberedMismatch) {
  // The census remembers the file of its last mismatch report. A second
  // mismatch of the same file, with no match in between, means the rebuild did
  // not help, so GC suppresses the file. When a GC job checks the file and the
  // census matches, GC forgets the mismatch. Then a later mismatch of the file
  // is a new problem: it must request a census rebuild, not suppress the file.
  //
  // The job checks (counted from 1) do this:
  //   1. An injected mismatch. The census is rebuilt.
  //   2. A match. The test stops this job before it decides any input (it sets
  //      plan_end to 0), so the file stays a candidate.
  //   3. An injected mismatch. It must request a census rebuild again.
  //   4. A match. The job relocates the live value.
  DestroyAndReopen(IndirectBlobGCOptions());
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);

  std::atomic<int> checks{0};
  std::atomic<int> rebuild_reads{0};
  std::atomic<int> rebuild_reads_at_check3{-1};
  std::atomic<bool> stop_job_after_match{false};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:CensusTotalsCheck", [&](void* arg) {
        const int check = ++checks;
        bool* const census_mismatch = static_cast<bool*>(arg);
        if (check == 1 || check == 3) {
          *census_mismatch = true;
        }
        if (check == 2) {
          EXPECT_FALSE(*census_mismatch);
          stop_job_after_match = true;
        }
        if (check == 3) {
          rebuild_reads_at_check3 = rebuild_reads.load();
        }
      });
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:PlanEnd", [&](void* arg) {
    if (stop_job_after_match.exchange(false)) {
      *static_cast<size_t*>(arg) = 0;
    }
  });
  sync_point->SetCallBack("DBImpl::BuildBlobReferenceCensus:ReadSst",
                          [&](void* /*arg*/) { ++rebuild_reads; });
  sync_point->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());

  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // The mismatch at check 3 was not suppressed: it rebuilt the census (the
  // build read the SSTs again), and a later job relocated the live value.
  EXPECT_EQ(cfd->blob_reference_census()->gc_mismatch_suppress_count(), 0U);
  ASSERT_GE(checks.load(), 4);
  EXPECT_GT(rebuild_reads.load(), rebuild_reads_at_check3.load());
  EXPECT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  const size_t live_key = kIndirectBlobGCKeyCount - 1;
  ASSERT_EQ(Get(IndirectBlobGCKey(live_key)), IndirectBlobGCValue(live_key));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCKeepsSnapshotVersions) {
  // A value hidden by a newer write but visible to a snapshot is live: indirect
  // blob GC relocates it, and the snapshot still reads it.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const std::string key = IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1);
  const std::string old_value =
      IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1);
  const Snapshot* const snapshot = db_->GetSnapshot();
  ASSERT_OK(Put(key, "new value"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_FALSE(HasBlobFile(file_number));
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db_->Get(snapshot_read, key, &value));
  ASSERT_EQ(value, old_value);
  ASSERT_EQ(Get(key), "new value");
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRetiresFileWithNoLiveValue) {
  // The real indirect blob GC path removes a file with no live value by blob
  // file retirement: no output, no route.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("other", std::string(4096, 'o')));
  ASSERT_OK(Flush());
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/0);
  ASSERT_TRUE(HasBlobFile(file_number));
  const std::set<uint64_t> before = BlobFilesOnDisk();

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  DeleteObsoleteFilesAfterCensus();
  std::set<uint64_t> expected = before;
  expected.erase(file_number);
  ASSERT_EQ(BlobFilesOnDisk(), expected);
  ASSERT_EQ(Get("other"), std::string(4096, 'o'));
  Reopen(options);
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_EQ(Get("other"), std::string(4096, 'o'));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRetriesStaleInputAtQueueHead) {
  // The install check in the MANIFEST queue fails once (injected), as if the
  // input changed while the install waited. The job deletes its output and is
  // retried, and the retry installs a new output.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const std::set<uint64_t> before = BlobFilesOnDisk();
  std::atomic<int> attempts{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InstallPrecondition", [&](void* arg) {
        if (attempts.fetch_add(1) == 0) {
          *static_cast<bool*>(arg) = false;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  // The first install check failed; a later attempt installed.
  ASSERT_GE(attempts.load(), 2);
  const uint64_t target = RouteTarget(file_number);
  ASSERT_NE(target, kInvalidBlobFileNumber);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  // Only the second output is left: the first was deleted.
  DeleteObsoleteFilesAfterCensus();
  std::set<uint64_t> expected = before;
  expected.erase(file_number);
  expected.insert(target);
  ASSERT_EQ(BlobFilesOnDisk(), expected);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCCompactionInstallsAfterGC) {
  // A compaction starts before GC and installs after GC installs. Its outputs
  // still use the input as the generation, and reads follow the route.
  Options options = IndirectBlobGCOptions();
  // GC needs a second compaction slot while the compaction waits. RocksDB runs
  // more than one compaction only under compaction pressure, so the test holds
  // a compaction pressure token.
  options.max_background_compactions = 2;
  options.env->SetBackgroundThreads(3, Env::Priority::LOW);
  DestroyAndReopen(options);
  std::unique_ptr<WriteControllerToken> pressure =
      dbfull()->TEST_write_controler().GetCompactionPressureToken();
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const std::string key = IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1);
  // A second SST over the same range, so the compaction rewrites the SST that
  // holds the reference.
  ASSERT_OK(Put("key9", "small"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BackgroundCompaction:NonTrivial:BeforeRun",
        "DBBlobBasicTest::EnableGC"},
       {"DBImpl::RunIndirectBlobGC:Installed",
        "DBImpl::BackgroundCompaction:NonTrivial:AfterRun"}});
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  port::Thread compaction([&]() {
    CompactRangeOptions compact_options;
    compact_options.exclusive_manual_compaction = false;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    // Keep the references: compaction-time blob GC would move the value to a
    // new blob file instead.
    compact_options.blob_garbage_collection_policy =
        BlobGarbageCollectionPolicy::kDisable;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  });
  TEST_SYNC_POINT("DBBlobBasicTest::EnableGC");
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  compaction.join();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  pressure.reset();

  const uint64_t target = RouteTarget(file_number);
  ASSERT_NE(target, kInvalidBlobFileNumber);
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(Get(key), IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
  ASSERT_EQ(Get("key9"), "small");
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  Reopen(options);
  ASSERT_EQ(Get(key), IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCInstallsAfterReferenceDropped) {
  // The input has two live values. A compaction drops the reference to one of
  // them after indirect blob GC has chosen its live set (the list of values
  // that it will copy) and before GC copies them. GC copies the live set it
  // chose, so the output holds both values, and the dropped one is garbage in
  // the output.
  //
  // GC does not follow that compaction: it installs on its first try, with
  // the routes of its census snapshot. The census job applies the
  // compaction's change, so the census then counts only the reference that
  // is left.
  //
  // Both values are 4 KB, so the output is then 50% garbage. GC skips a file
  // only when less than half of its bytes are garbage, so a later GC job may
  // relocate the output again. Sync point callbacks record two facts about
  // the first install: how many GC jobs had started, and how many entries the
  // output holds. The test checks the census and the values at the end.
  Options options = IndirectBlobGCOptions();
  // The compaction that drops the reference needs a second compaction slot
  // while GC runs. RocksDB runs more than one compaction only under compaction
  // pressure, so the test holds a compaction pressure token.
  options.max_background_compactions = 2;
  options.env->SetBackgroundThreads(3, Env::Priority::LOW);
  DestroyAndReopen(options);
  std::unique_ptr<WriteControllerToken> pressure =
      dbfull()->TEST_write_controler().GetCompactionPressureToken();
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/2);
  const std::string dropped_key =
      IndirectBlobGCKey(kIndirectBlobGCKeyCount - 2);
  const std::string kept_key = IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1);
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::RunIndirectBlobGC:AfterLiveSet",
        "DBBlobBasicTest::DropReference"},
       {"DBBlobBasicTest::ReferenceDropped",
        "DBImpl::RunIndirectBlobGC:BeforeOutputWork"}});
  int gc_jobs = 0;
  int jobs_at_first_install = 0;
  uint64_t first_target = kInvalidBlobFileNumber;
  uint64_t first_output_entries = 0;
  // Only GC jobs run these callbacks, and only one GC job runs per column
  // family at a time. The test thread reads the values only after all
  // background work ends.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterLiveSet", [&](void*) { ++gc_jobs; });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterMetadataInstall", [&](void* arg) {
        if (jobs_at_first_install != 0) {
          return;
        }
        jobs_at_first_install = gc_jobs;
        VersionStorageInfo* const storage =
            static_cast<ColumnFamilyData*>(arg)->current()->storage_info();
        first_target = storage->GetBlobRelocationRouteTarget(file_number);
        const std::shared_ptr<BlobRelocationFileMetaData> output =
            storage->GetBlobRelocationFileMetaData(first_target);
        first_output_entries =
            output != nullptr ? output->GetTotalEntries() : 0;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  TEST_SYNC_POINT("DBBlobBasicTest::DropReference");
  ASSERT_OK(Delete(dropped_key));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.exclusive_manual_compaction = false;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  const std::string begin = IndirectBlobGCKey(0);
  const Slice begin_slice(begin);
  const Slice end_slice(kept_key);
  ASSERT_OK(db_->CompactRange(compact_options, &begin_slice, &end_slice));
  TEST_SYNC_POINT("DBBlobBasicTest::ReferenceDropped");
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  pressure.reset();
  SyncPoint::GetInstance()->DisableProcessing();

  ASSERT_OK(dbfull()->TEST_GetBGError());
  // The first GC job installed, so it was not retried with a new live set. Its
  // output holds both values.
  ASSERT_EQ(jobs_at_first_install, 1);
  ASSERT_NE(first_target, kInvalidBlobFileNumber);
  ASSERT_EQ(first_output_entries, 2U);
  ASSERT_FALSE(HasBlobFile(file_number));
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  const BlobCensusGenerationTotals* const totals =
      census->FindTotals(file_number);
  ASSERT_NE(totals, nullptr);
  ASSERT_EQ(totals->reference_count, 1U);
  ASSERT_EQ(Get(kept_key), IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
  ASSERT_EQ(Get(dropped_key), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, IndirectBlobGCManifestFailureKeepsOutputUntilReopen) {
  // The indirect blob GC install fails to write the MANIFEST. The output is
  // quarantined, not deleted, and the input stays. This is also the state after
  // a crash between the output rename and the install: on reopen the output,
  // which the MANIFEST does not know, is removed and the input is kept.
  Options options = IndirectBlobGCOptions();
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const std::set<uint64_t> before = BlobFilesOnDisk();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InstallPrecondition",
      [&](void*) { env_->manifest_write_error_.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_NOK(dbfull()->TEST_GetBGError());
  SyncPoint::GetInstance()->DisableProcessing();
  env_->manifest_write_error_.store(false);

  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  const std::set<uint64_t> after_failure = BlobFilesOnDisk();
  std::vector<uint64_t> outputs;
  std::set_difference(after_failure.begin(), after_failure.end(),
                      before.begin(), before.end(),
                      std::back_inserter(outputs));
  ASSERT_EQ(outputs.size(), 1U);

  Close();
  Reopen(options);
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(BlobFilesOnDisk().count(outputs[0]), 0U);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

namespace {
// Checks that a failed invariant check is not retried on the same inputs. A
// sync point makes BuildEdit() fail its invariant check, a state that normal
// operation never reaches. The job ends stale and gives its input a normal
// suppression, in the census and in the current Version, so the retried pick
// does not take the input again. The callback injects the failure only for the
// first 20 jobs (an example bound): if the input were retried without end, the
// bound still lets the test finish.
TEST_F(DBBlobBasicTest, IndirectBlobGCInvariantFailureIsNotRetriedAtOnce) {
  Options options = IndirectBlobGCOptions();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  std::atomic<int> injected{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InjectInvariantFailure", [&](void* arg) {
        if (injected.load() < 20) {
          ++injected;
          *static_cast<bool*>(arg) = true;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InvariantFailed",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(injected.load(), 1);
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_GE(log->Count({"[ERROR] ",
                        "Indirect blob GC invariant check failed: "
                        "injected by a test"}),
            1U);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

// Checks that the disk space check never defers an input with no live value.
// Input A holds four 16 KB values, all deleted. Input B holds four 4 KB values,
// one of them live. A is larger on disk, but it needs no output and no space,
// and removing it frees space. The SstFileManager allows only 1 byte more than
// the current files, so the space check fails for B's output. A job with both
// inputs defers B and still removes A. Auto compactions stay off, so only the
// job that the test runs collects files.
TEST_F(DBBlobBasicTest, IndirectBlobGCDiskSpaceKeepsEmptyInputRemoval) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  DestroyAndReopen(options);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("dead" + std::to_string(i), std::string(16 << 10, 'd')));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t empty_input = cfd->current()
                                   ->storage_info()
                                   ->GetBlobFiles()
                                   .back()
                                   ->GetBlobFileNumber();
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Delete("dead" + std::to_string(i)));
  }
  const uint64_t live_input = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ASSERT_NE(empty_input, live_input);
  ASSERT_TRUE(HasBlobFile(empty_input));
  ASSERT_TRUE(HasBlobFile(live_input));
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  sst_file_manager->SetMaxAllowedSpaceUsage(sst_file_manager->GetTotalSize() +
                                            1);

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_OK(
      dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {empty_input, live_input}));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_FALSE(HasBlobFile(empty_input));
  ASSERT_EQ(RouteTarget(empty_input), kInvalidBlobFileNumber);
  ASSERT_TRUE(HasBlobFile(live_input));
  ASSERT_EQ(RouteTarget(live_input), kInvalidBlobFileNumber);
  ASSERT_EQ(options.statistics->getTickerCount(COMPACTION_CANCELLED), 0U);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

// Checks the CompactionTooLarge return of a GC job. Files A and B each hold
// four 4 KB values with one live value, so both are candidates. The
// SstFileManager allows only 1 byte more than the current files, so the disk
// space check fails for the output of a job whose only input is A. The job
// returns CompactionTooLarge, counts COMPACTION_CANCELLED, sets no background
// error and keeps A. A is then not picked first (the test does not tell the
// move of A behind B in the current Version apart from a census publish that
// already left A out), and the census gives A a transient suppression: with
// the manual DB clock stopped, the next census list has only B. After
// the disk space limit is lifted and the clock moves 1 s (the first retry
// delay), GC collects A. Auto compactions stay off until then, so only the job
// that the test runs collects files.
TEST_F(DBBlobBasicTest, IndirectBlobGCSingleInputCompactionTooLarge) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  options.statistics = CreateDBStatistics();
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  DestroyAndReopen(options);
  // The DB uses `env` and `clock`, so close it before they go away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  for (const char* prefix : {"a", "b"}) {
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put(prefix + std::to_string(i), std::string(4096, *prefix)));
    }
    ASSERT_OK(Flush());
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(Delete(prefix + std::to_string(i)));
    }
  }
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // The candidate list of the current Version, in pick order.
  const auto candidates = [&]() {
    std::vector<uint64_t> files;
    InstrumentedMutexLock lock(dbfull()->mutex());
    cfd->current()->storage_info()->GetBlobPhysicalFilesForIndirectBlobGC(
        BlobGcCandidateHeap::kMaxSelectedFiles, &files);
    return files;
  };
  const std::vector<uint64_t> before = candidates();
  ASSERT_EQ(before.size(), 2U);
  const uint64_t input = before[0];
  const uint64_t other = before[1];
  sst_file_manager->SetMaxAllowedSpaceUsage(sst_file_manager->GetTotalSize() +
                                            1);

  const Status s = dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {input});
  ASSERT_TRUE(s.IsCompactionTooLarge()) << s.ToString();
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(options.statistics->getTickerCount(COMPACTION_CANCELLED), 1U);
  ASSERT_TRUE(HasBlobFile(input));
  ASSERT_EQ(RouteTarget(input), kInvalidBlobFileNumber);
  // The deferred input is not picked first. The census may already have
  // published its new list, which does not hold the input at all. So this
  // check alone does not show which of the two keeps the input out.
  const std::vector<uint64_t> after_deferral = candidates();
  ASSERT_FALSE(after_deferral.empty());
  ASSERT_EQ(after_deferral.front(), other);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(candidates(), std::vector<uint64_t>{other});

  sst_file_manager->SetMaxAllowedSpaceUsage(0);
  clock->Advance(1000 * 1000);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NE(RouteTarget(input), kInvalidBlobFileNumber);
  ASSERT_EQ(Get("a3"), std::string(4096, 'a'));
  ASSERT_EQ(Get("b3"), std::string(4096, 'b'));
}

class BlobFileEventRecorder : public EventListener {
 public:
  // Tests check only some of the recorded statuses. A vector resize moves the
  // statuses, so they are marked checked here, not when they are recorded.
  ~BlobFileEventRecorder() override {
    for (const auto& file : created_) {
      file.second.PermitUncheckedError();
    }
  }
  void OnBlobFileCreated(const BlobFileCreationInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex_);
    created_.emplace_back(info.file_path, info.status);
  }
  void OnBlobFileDeleted(const BlobFileDeletionInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex_);
    deleted_.push_back(info.file_path);
  }
  // Tests check only some of the returned statuses.
  std::vector<std::pair<std::string, Status>> created() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::pair<std::string, Status>> result = created_;
    for (const auto& file : result) {
      file.second.PermitUncheckedError();
    }
    return result;
  }
  std::vector<std::string> deleted() {
    std::lock_guard<std::mutex> lock(mutex_);
    return deleted_;
  }

 private:
  std::mutex mutex_;
  std::vector<std::pair<std::string, Status>> created_;
  std::vector<std::string> deleted_;
};
}  // namespace

TEST_F(DBBlobBasicTest, IndirectBlobGCRelocatesValueOverReadBatch) {
  // A live value larger than one indirect blob GC read batch
  // (kIndirectBlobGCReadBatchBytes, 1 MB) is streamed in
  // kBlobRelocationStreamChunkSize (256 KB) chunks, so GC relocates the file
  // that holds it.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("dead" + std::to_string(i), std::string(4 << 20, 'd')));
  }
  ASSERT_OK(Put("large", std::string(9 << 20, 'l')));
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t file_number = cfd->current()
                                   ->storage_info()
                                   ->GetBlobFiles()
                                   .back()
                                   ->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("dead" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(Get("large"), std::string(9 << 20, 'l'));
  Reopen(options);
  ASSERT_EQ(Get("large"), std::string(9 << 20, 'l'));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCFailedOutputSendsNoDeleteEvent) {
  // An output that fails before its rename never had its final name:
  // listeners see a failed creation and no deletion of that name.
  Options options = IndirectBlobGCOptions();
  auto recorder = std::make_shared<BlobFileEventRecorder>();
  options.listeners.push_back(recorder);
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const size_t created_before = recorder->created().size();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterAddBlobRelocation", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected write fault");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());

  const std::vector<std::pair<std::string, Status>> created =
      recorder->created();
  ASSERT_EQ(created.size(), created_before + 1);
  const std::string& output_path = created.back().first;
  ASSERT_TRUE(created.back().second.IsIOError());
  for (const std::string& deleted : recorder->deleted()) {
    ASSERT_NE(deleted, output_path);
  }
  ASSERT_TRUE(env_->FileExists(output_path).IsNotFound());
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

// An output whose rename reported failure gets a failed creation event. The
// rename may still have created the final name, so the job deletes that name,
// but listeners see no deletion event for it. A sync point reports failure
// after the rename took effect.
TEST_F(DBBlobBasicTest, IndirectBlobGCFailedRenameSendsNoDeleteEvent) {
  Options options = IndirectBlobGCOptions();
  auto recorder = std::make_shared<BlobFileEventRecorder>();
  options.listeners.push_back(recorder);
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  const size_t created_before = recorder->created().size();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterRenameOutput", [](void* arg) {
        Status* const status = static_cast<Status*>(arg);
        if (status->ok()) {
          *status = Status::IOError("injected rename fault");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  dbfull()->TEST_WaitForCompact().PermitUncheckedError();
  ASSERT_TRUE(dbfull()->TEST_GetBGError().IsIOError());

  const std::vector<std::pair<std::string, Status>> created =
      recorder->created();
  ASSERT_EQ(created.size(), created_before + 1);
  const std::string& output_path = created.back().first;
  ASSERT_TRUE(created.back().second.IsIOError());
  for (const std::string& deleted : recorder->deleted()) {
    ASSERT_NE(deleted, output_path);
  }
  ASSERT_TRUE(env_->FileExists(output_path).IsNotFound());
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCTempOutputSurvivesFullPurge) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
  for (const std::string& key : keys) {
    ASSERT_OK(Put(key, std::string(4096, key.back())));
  }
  ASSERT_OK(Flush());
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_OK(Delete(keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();

  // A full obsolete-file scan runs while the output of indirect blob GC is
  // still a temp file.
  std::atomic<int> purges{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:BeforeRenameOutputs",
                          [&](void*) {
                            if (purges.fetch_add(1) == 0) {
                              dbfull()->TEST_DeleteObsoleteFiles();
                            }
                          });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_GE(purges.load(), 1);

  ASSERT_OK(dbfull()->TEST_GetBGError());
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get(keys.back()), std::string(4096, keys.back().back()));
}

// One catch-up of a secondary replays these records of column family "x":
//   1. add relocation file R
//   2. add another relocation file that is now missing, so the replay saves a
//      Version that holds R
//   3. delete R, so the saved Version is the last holder of R
//   4. drop "x", whose handle on the secondary is already destroyed
// The drop releases the ColumnFamilyData first and then deletes the saved
// Version. That delete frees the metadata of R without the DB mutex, and the
// metadata deleter uses the ColumnFamilyData. The published read view must keep
// the ColumnFamilyData alive until then. ASAN reports a heap-use-after-free if
// it does not.
TEST_F(DBBlobBasicTest, SecondaryDropFreesRelocationFileOfSavedVersion) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  // Keeps the files that the deletion and the drop make obsolete.
  ASSERT_OK(db_->DisableFileDeletions());
  CreateColumnFamilies({"x"}, options);
  ASSERT_EQ(1, handles_.size());
  ColumnFamilyHandle* cf = handles_[0];
  const std::string key = "key";
  const std::string value = "x-value";
  ASSERT_OK(db_->Put(WriteOptions(), cf, key, value));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  const std::string secondary_path = dbname_ + "_secondary";
  std::unique_ptr<DB> secondary;
  std::vector<ColumnFamilyHandle*> secondary_handles;
  ASSERT_OK(DB::OpenAsSecondary(
      secondary_options, dbname_, secondary_path,
      {{kDefaultColumnFamilyName, secondary_options}, {"x", secondary_options}},
      &secondary_handles, &secondary));
  Defer remove_secondary([&]() {
    secondary.reset();
    EXPECT_OK(DestroyDB(secondary_path, secondary_options));
  });
  ASSERT_EQ(2, secondary_handles.size());
  for (ColumnFamilyHandle* handle : secondary_handles) {
    ASSERT_OK(secondary->DestroyColumnFamilyHandle(handle));
  }

  // No key uses a value in the two relocation files. Background work could
  // remove such files, so pause it until the column family is dropped.
  ASSERT_OK(db_->PauseBackgroundWork());

  // Records 1 and 2: add relocation file R, and add the file that the test
  // deletes below.
  VersionSet* const version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* const cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(cf)->cfd();
  const uint32_t cf_id = cfd->GetID();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  const BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  std::vector<uint64_t> relocation_file_numbers;
  for (int i = 0; i < 2; ++i) {
    dbfull()->TEST_LockMutex();
    const uint64_t file_number = version_set->NewFileNumber();
    dbfull()->TEST_UnlockMutex();
    BlobRelocationFileMetadata metadata;
    uint64_t file_size = 0;
    WriteRelocationFileForDBTest(
        immutable_options, mutable_options, table_options, cf_id, file_number,
        {{origin_file_number, original_value_offset, value, kNoCompression}},
        &metadata, &file_size);
    VersionEdit install;
    install.SetColumnFamily(cf_id);
    install.AddBlobRelocationFile(BlobRelocationFileAddition(
        file_number, file_size, /*checksum_method=*/std::string(),
        /*checksum_value=*/std::string(), metadata.encoded_directory,
        metadata.tail_size));
    ASSERT_OK(ApplyVersionEdit(cfd, &install, /*new_descriptor_log=*/false));
    relocation_file_numbers.push_back(file_number);
  }
  const uint64_t relocation_file_number = relocation_file_numbers[0];
  const uint64_t missing_file_number = relocation_file_numbers[1];

  // Records 3 and 4: delete R, and drop the column family.
  VersionEdit deletion;
  deletion.SetColumnFamily(cf_id);
  deletion.DeleteBlobRelocationFile(relocation_file_number);
  ASSERT_OK(ApplyVersionEdit(cfd, &deletion, /*new_descriptor_log=*/false));
  ASSERT_OK(db_->DropColumnFamily(cf));
  ASSERT_OK(db_->ContinueBackgroundWork());
  // Close the primary before the delete, because not every platform allows
  // deleting an open file.
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_file_number)));

  ColumnFamilySet* const secondary_cfs =
      static_cast_with_check<DBImpl>(secondary->GetRootDB())
          ->GetVersionSet()
          ->GetColumnFamilySet();
  ASSERT_NE(nullptr, secondary_cfs->GetColumnFamily(cf_id));
  int unlocked_deletes = 0;
  bool dropped_before_delete = false;
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::DeleteVersion:Unlocked", [&](void* arg) {
        auto* const db_mutex = static_cast<InstrumentedMutex*>(arg);
        ASSERT_TRUE(db_mutex->TryLock());
        dropped_before_delete =
            secondary_cfs->GetColumnFamily(cf_id) == nullptr;
        db_mutex->Unlock();
        ++unlocked_deletes;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status catch_up_status = secondary->TryCatchUpWithPrimary();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(catch_up_status);
  ASSERT_EQ(1, unlocked_deletes);
  ASSERT_TRUE(dropped_before_delete);
  ASSERT_EQ(nullptr, secondary_cfs->GetColumnFamily(cf_id));
  // Only the primary may delete the file.
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, relocation_file_number)));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRunsAsLocalWorkWithSeparateRemotePool) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compaction_service = std::make_shared<LocalOnlyCompactionService>();
  options.use_separate_remote_compaction_pool = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);
  Reopen(options);

  ASSERT_OK(Put("older", std::string(4096, 'o')));
  ASSERT_OK(Flush());
  const std::array<std::string, 4> keys{{"key0", "key1", "key2", "key3"}};
  for (const std::string& key : keys) {
    ASSERT_OK(Put(key, std::string(4096, key.back())));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFiles().size(), 2U);
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .back()
                                          ->GetBlobFileNumber();
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_OK(Delete(keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::mutex threads_mutex;
  std::set<std::thread::id> local_work_threads;
  std::atomic<int> gc_output_phases{0};
  std::atomic<int> gc_output_phases_in_local_work{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::BGWorkLocalCompaction:Start", [&](void*) {
    std::lock_guard<std::mutex> lock(threads_mutex);
    local_work_threads.insert(std::this_thread::get_id());
  });
  sync_point->SetCallBack("DBImpl::BGWorkLocalCompaction:Finished", [&](void*) {
    std::lock_guard<std::mutex> lock(threads_mutex);
    local_work_threads.erase(std::this_thread::get_id());
  });
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:AfterLiveSet", [&](void*) {
    ++gc_output_phases;
    std::lock_guard<std::mutex> lock(threads_mutex);
    if (local_work_threads.count(std::this_thread::get_id()) != 0) {
      ++gc_output_phases_in_local_work;
    }
  });
  sync_point->EnableProcessing();
  auto cleanup = Defer([&] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // Indirect blob GC data work runs in the LOW pool under a local compaction
  // credit, not on the remote coordinator thread.
  ASSERT_GT(gc_output_phases.load(), 0);
  ASSERT_EQ(gc_output_phases_in_local_work.load(), gc_output_phases.load());
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(Get(keys.back()), std::string(4096, keys.back().back()));
}

// With a separate remote compaction pool, the scheduler releases the DB mutex
// while the GC job waits for a local compaction credit. Here SetOptions()
// turns blob GC off in that window (from a sync point at the start of the local
// work). The job then ends with no suppression, so after GC is turned on again,
// a later job collects the input.
TEST_F(DBBlobBasicTest,
       IndirectBlobGCOptionsOffBeforeLocalWorkDoesNotSuppress) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  options.compaction_service = std::make_shared<LocalOnlyCompactionService>();
  options.use_separate_remote_compaction_pool = true;
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);

  std::atomic<bool> turned_off{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BGWorkLocalCompaction:Start", [&](void*) {
        if (!turned_off.exchange(true)) {
          ASSERT_OK(
              db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_garbage_collection", "false"}}));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_TRUE(turned_off.load());
  // The job ended before it registered with the census, so it did not start
  // and the input is still there.
  ASSERT_EQ(options.statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED),
            0U);
  ASSERT_TRUE(HasBlobFile(file_number));

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_FALSE(HasBlobFile(file_number));
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCChangesDuringCopy) {
  // Indirect blob GC does not follow the Version changes after its census
  // snapshot. This test makes changes while GC copies its first output, in two
  // modes:
  // - kDropDuringCopy: the column family is dropped. The job installs
  //   nothing.
  // - kInstallsDuringCopy: two flushes install two other Versions. GC still
  //   installs its edit, and every value stays readable.
  // In both modes the job never sets a background error, and writes continue.
  enum Mode { kDropDuringCopy, kInstallsDuringCopy };
  for (int mode = kDropDuringCopy; mode <= kInstallsDuringCopy; ++mode) {
    SCOPED_TRACE(mode);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = false;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.env->SetBackgroundThreads(2, Env::Priority::LOW);
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"gc"}, options);
    const std::string live_value(4096, 'v');
    // Two input blob files, each with one live value, so the job writes two
    // outputs.
    for (const char* prefix : {"first", "second"}) {
      for (int i = 0; i < 4; ++i) {
        ASSERT_OK(Put(1, prefix + std::to_string(i),
                      i == 3 ? live_value : std::string(4096, 'd')));
      }
      ASSERT_OK(Flush(1));
    }
    for (const char* prefix : {"first", "second"}) {
      for (int i = 0; i < 3; ++i) {
        ASSERT_OK(Delete(1, prefix + std::to_string(i)));
      }
    }
    ASSERT_OK(Flush(1));
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr,
                                nullptr));

    std::atomic<int> copies{0};
    std::atomic<int> installs{0};
    SyncPoint* sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:AfterAddBlobRelocation", [&](void*) {
          if (copies.fetch_add(1) != 0) {
            return;
          }
          if (mode == kDropDuringCopy) {
            ASSERT_OK(db_->DropColumnFamily(handles_[1]));
            return;
          }
          for (int i = 0; i < 2; ++i) {
            ASSERT_OK(Put(1, "other" + std::to_string(i), "value"));
            ASSERT_OK(Flush(1));
          }
        });
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:Installed",
                            [&](void*) { installs.fetch_add(1); });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    // blob_file_size (6000) makes the indirect blob GC target output size 5400
    // bytes. Each input holds one live 4 KB value, and its estimated output
    // size (which includes a 64 KB fixed overhead) is larger than the target.
    // So each input gets its own output.
    ASSERT_OK(db_->SetOptions(handles_[1],
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"},
                               {"blob_file_size", "6000"}}));
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_GT(copies.load(), 0);
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_OK(Put("after", "write"));
    ASSERT_EQ(Get("after"), "write");
    if (mode == kDropDuringCopy) {
      // The job ended at its install check.
      ASSERT_EQ(installs.load(), 0);
    } else {
      // One job copied both live values and installed once.
      ASSERT_EQ(installs.load(), 1);
      ASSERT_EQ(copies.load(), 2);
      ASSERT_EQ(Get(1, "first3"), live_value);
      ASSERT_EQ(Get(1, "second3"), live_value);
      ASSERT_EQ(Get(1, "other1"), "value");
    }
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    Close();
  }
}

TEST_F(DBBlobBasicTest,
       IndirectBlobGCColumnFamilyDropAfterSnapshotEndsWithoutError) {
  // The CF is dropped right after indirect blob GC takes its census snapshot
  // (at the SnapshotSelected sync point). The job then ends with no background
  // error, and writes continue.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"gc"}, options);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put(1, "key" + std::to_string(i), std::string(4096, 'd')));
  }
  ASSERT_OK(Flush(1));
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete(1, "key" + std::to_string(i)));
  }
  ASSERT_OK(Flush(1));
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));

  std::atomic<bool> dropped{false};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:SnapshotSelected",
                          [&](void*) {
                            if (!dropped.exchange(true)) {
                              ASSERT_OK(db_->DropColumnFamily(handles_[1]));
                            }
                          });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(handles_[1],
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_TRUE(dropped.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(Put("after", "write"));
  ASSERT_EQ(Get("after"), "write");
}

TEST_F(DBBlobBasicTest, IndirectBlobGCWithMmapReads) {
  // Indirect blob GC opens normal blob-file inputs for direct reads, except
  // when mmap reads are on, because the two cannot be combined. GC still works
  // with mmap reads.
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test requires mmap reads");
    return;
  }
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.allow_mmap_reads = true;
  Reopen(options);
  const std::string live_value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i),
                  i == 3 ? live_value : std::string(4096, 'd')));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin =
      cfd->current()->storage_info()->GetBlobFiles()[0]->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(
      cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin),
      kInvalidBlobFileNumber);
  ASSERT_EQ(Get("key3"), live_value);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCPacksOriginsAndReclaimsRelocation) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  const std::array<std::string, 4> first_keys{
      {"first0", "first1", "first2", "first3"}};
  const std::array<std::string, 4> second_keys{
      {"second0", "second1", "second2", "second3"}};
  const std::string first_live_value(4096, 'a');
  const std::string second_live_value(4096, 'b');
  for (size_t i = 0; i < first_keys.size(); ++i) {
    ASSERT_OK(Put(first_keys[i],
                  i + 1 == first_keys.size()
                      ? first_live_value
                      : std::string(4096, static_cast<char>('c' + i))));
  }
  ASSERT_OK(Flush());
  for (size_t i = 0; i < second_keys.size(); ++i) {
    ASSERT_OK(Put(second_keys[i],
                  i + 1 == second_keys.size()
                      ? second_live_value
                      : std::string(4096, static_cast<char>('g' + i))));
  }
  ASSERT_OK(Flush());

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFiles().size(), 2U);
  const uint64_t first_origin =
      cfd->current()->storage_info()->GetBlobFiles()[0]->GetBlobFileNumber();
  const uint64_t second_origin =
      cfd->current()->storage_info()->GetBlobFiles()[1]->GetBlobFileNumber();
  for (size_t i = 0; i + 1 < first_keys.size(); ++i) {
    ASSERT_OK(Delete(first_keys[i]));
    ASSERT_OK(Delete(second_keys[i]));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::atomic<size_t> unlocked_apply_count{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("VersionSet::LogAndApplyHelper:ApplyUnlocked",
                          [&](void*) { unlocked_apply_count.fetch_add(1); });
  sync_point->EnableProcessing();
  auto cleanup_sync_point = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_GT(unlocked_apply_count.load(), 0U);

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  uint64_t first_route = storage->GetBlobRelocationRouteTarget(first_origin);
  uint64_t second_route = storage->GetBlobRelocationRouteTarget(second_origin);
  ASSERT_NE(first_route, kInvalidBlobFileNumber);
  ASSERT_NE(second_route, kInvalidBlobFileNumber);
  const uint64_t packed_file_number = first_route;
  ASSERT_EQ(second_route, packed_file_number);
  std::shared_ptr<BlobRelocationFileMetaData> packed_file =
      storage->GetBlobRelocationFileMetaData(packed_file_number);
  ASSERT_NE(packed_file, nullptr);
  // One output holds both inputs: one live value of each origin.
  ASSERT_EQ(packed_file->GetTotalEntries(), 2U);
  ASSERT_EQ(storage->GetBlobFileMetaData(first_origin), nullptr);
  ASSERT_EQ(storage->GetBlobFileMetaData(second_origin), nullptr);
  ASSERT_EQ(Get(first_keys.back()), first_live_value);
  ASSERT_EQ(Get(second_keys.back()), second_live_value);

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "true"},
                             {"enable_blob_garbage_collection", "false"}}));
  ASSERT_OK(Delete(first_keys.back()));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(second_origin),
            kInvalidBlobFileNumber);
  const std::shared_ptr<const BlobReferenceCensusState> before_regc_census =
      GetCensusSnapshot(cfd);
  ASSERT_NE(before_regc_census, nullptr);
  ASSERT_EQ(before_regc_census->GetSstCount(first_origin), 0U);
  ASSERT_GT(before_regc_census->GetSstCount(second_origin), 0U);
  ASSERT_EQ(Get(second_keys.back()), second_live_value);
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"},
                             {"blob_file_size", "0"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(first_origin),
            kInvalidBlobFileNumber);
  second_route = storage->GetBlobRelocationRouteTarget(second_origin);
  ASSERT_NE(second_route, kInvalidBlobFileNumber);
  ASSERT_NE(second_route, packed_file_number);
  ASSERT_EQ(storage->GetBlobRelocationFileMetaData(packed_file_number),
            nullptr);
  // Refresh this thread's cached SuperVersion after indirect blob GC before
  // checking that no reader still holds the relocation file that GC deleted
  // (kBlobRelocationFileDeletion).
  ASSERT_EQ(Get(second_keys.back()), second_live_value);
  ASSERT_EQ(packed_file.use_count(), 1U);
  std::string ignored;
  ASSERT_TRUE(
      db_->Get(ReadOptions(), first_keys.back(), &ignored).IsNotFound());

  const std::string packed_path =
      BlobFileName(cfd->ioptions().cf_paths.front().path, packed_file_number);
  packed_file.reset();
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_TRUE(options.env->FileExists(packed_path).IsNotFound());
  Reopen(options);
  ASSERT_EQ(Get(second_keys.back()), second_live_value);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRelocationInputIsNotPinned) {
  // With pin_blob_relocation_location_blocks on, indirect blob GC still opens a
  // relocation input without keeping its location blocks: GC is about to
  // reclaim the file. GC opens the input with its own reader, outside the blob
  // file cache, so user reads never reuse that unpinned reader. The test checks
  // that GC's reader pins no location block, and that the cache holds no reader
  // of the input while GC runs.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  Reopen(options);
  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), value));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  // GC moves the two live values of the origin into a relocation file.
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t relocation_file =
      cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin);
  ASSERT_NE(relocation_file, kInvalidBlobFileNumber);

  // One of the two relocated values becomes garbage, so the relocation file
  // is a GC input. No read opens it before GC does.
  ASSERT_OK(Delete("key2"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  ASSERT_OK(db_->SetOptions({{"pin_blob_relocation_location_blocks", "true"}}));
  // SetOptions() installs a new Version. GC starts only when the census is
  // ready at the current Version, so wait for the census job to catch up.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  TableCache::Evict(dbfull()->TEST_table_cache(), relocation_file);

  int checks = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:InputsOpened", [&](void*) {
        Cache* const cache = dbfull()->TEST_table_cache();
        uint64_t number = relocation_file;
        Cache::Handle* const handle = cache->Lookup(GetSliceForKey(&number));
        if (handle != nullptr) {
          cache->Release(handle);
        }
        EXPECT_EQ(handle, nullptr);
        ++checks;
      });
  int opened = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:RelocationInputOpened", [&](void* arg) {
        const auto* reader = static_cast<const BlobFileReader*>(arg);
        ASSERT_NE(reader, nullptr);
        ASSERT_NE(reader->relocation(), nullptr);
        EXPECT_EQ(reader->relocation()->pinned_location_block_bytes(), 0U);
        ++opened;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status status =
      dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {relocation_file});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(status);
  EXPECT_EQ(checks, 1);
  EXPECT_EQ(opened, 1);
  ASSERT_EQ(Get("key3"), value);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCRelocationInputHasNoGenerationCap) {
  // Indirect blob GC collects a relocation file together with the generation
  // numbers of every old file routed to it, with no cap on how many there are.
  // Here 300 old blob files route to one relocation file R. After two of every
  // three values die, GC collects R: the live generation numbers route to the
  // new output, and the routes of the dead generation numbers are removed.
  Options options = IndirectBlobGCOptions();
  // Each value goes to its own blob file.
  options.blob_file_size = 1;
  DestroyAndReopen(options);
  constexpr size_t kGenerationCount = 300;
  std::vector<std::string> keys;
  std::vector<std::string> values;
  for (size_t i = 0; i < kGenerationCount; ++i) {
    char key[16];
    snprintf(key, sizeof(key), "k%03zu", i);
    keys.emplace_back(key);
    values.push_back(std::string(100, static_cast<char>('a' + i % 26)) +
                     std::to_string(i));
    ASSERT_OK(Put(keys.back(), values.back()));
  }
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());

  VersionSet* const version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  std::vector<uint64_t> generations;
  for (const auto& file : cfd->current()->storage_info()->GetBlobFiles()) {
    generations.push_back(file->GetBlobFileNumber());
  }
  // The flush writes the values in key order, and blob_file_size = 1 closes
  // each blob file after one value. So the sorted generations[i] is the blob
  // file of keys[i].
  ASSERT_EQ(generations.size(), kGenerationCount);
  std::sort(generations.begin(), generations.end());

  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  std::vector<RelocationTestRecord> records;
  for (size_t i = 0; i < kGenerationCount; ++i) {
    const uint64_t value_offset =
        BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + keys[i].size();
    records.push_back(
        {generations[i], value_offset, values[i], kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number, records, &metadata, &relocation_file_size);
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  for (uint64_t generation : generations) {
    install.SetBlobRelocationRoute(
        BlobRelocationRoute(generation, relocation_file_number));
    install.RetireBlobFile(generation);
  }
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  // LogAndApply alone installs no SuperVersion; reopen to read the new Version.
  Reopen(options);
  for (size_t i = 0; i < kGenerationCount; ++i) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }

  // Keep one value in three.
  for (size_t i = 0; i < kGenerationCount; ++i) {
    if (i % 3 != 0) {
      ASSERT_OK(Delete(keys[i]));
    }
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  compact_options.blob_garbage_collection_policy =
      BlobGarbageCollectionPolicy::kDisable;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobRelocationFileMetaData(relocation_file_number),
            nullptr);
  const uint64_t output = RouteTarget(generations[0]);
  ASSERT_NE(output, kInvalidBlobFileNumber);
  ASSERT_NE(output, relocation_file_number);
  for (size_t i = 0; i < kGenerationCount; ++i) {
    SCOPED_TRACE(i);
    if (i % 3 == 0) {
      ASSERT_EQ(RouteTarget(generations[i]), output);
      ASSERT_EQ(Get(keys[i]), values[i]);
    } else {
      ASSERT_EQ(RouteTarget(generations[i]), kInvalidBlobFileNumber);
    }
  }
  Reopen(options);
  for (size_t i = 0; i < kGenerationCount; i += 3) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }
}

TEST_F(DBBlobBasicTest, RelocationFileRemovedByGcIsDeletedWithoutFlush) {
  // Indirect blob GC removes a relocation file from the Version. The census
  // worker still shares the old file table until it applies that change, which
  // is after the GC job's own obsolete-file pass. The file must be deleted
  // without a later flush, compaction or cleanup call. There are three paths:
  //   - kApplyStep: no census job runs, so the apply step at the end of the GC
  //     job applies the change and deletes the file. The test lets no census
  //     job start before the file check, so nothing else can delete it.
  //   - kCensusJob: a census job runs and holds worker_run_mutex(), so the
  //     apply step skips its work. The file is still there after the GC job.
  //     The end of the census job deletes it, when the job releases its
  //     reference to the column family.
  //   - kCensusJobFails: like kCensusJob, but the census job fails. It keeps
  //     its reference to the column family for the retry, so only the purge
  //     call at the end of the job deletes the file.
  enum class Path { kApplyStep, kCensusJob, kCensusJobFails };
  for (const Path path :
       {Path::kApplyStep, Path::kCensusJob, Path::kCensusJobFails}) {
    SCOPED_TRACE(static_cast<int>(path));
    // A run needs far less. With this limit, a wait that gets stuck fails
    // inside the 60 s limit of a unit test.
    constexpr std::chrono::seconds kWait{20};
    Options options = IndirectBlobGCOptions();
    DestroyAndReopen(options);
    const uint64_t origin = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
    ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
    const uint64_t relocation_file = RouteTarget(origin);
    ASSERT_NE(relocation_file, kInvalidBlobFileNumber);
    ASSERT_EQ(BlobFilesOnDisk().count(relocation_file), 1U);

    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    std::mutex mutex;
    std::condition_variable cv;
    // A census job that waits at its start does not count as running.
    bool census_running = false;
    bool hold_census_start = false;
    bool gc_held = false;
    bool release_gc = false;
    bool hold_census_run = false;
    bool census_holds_lock = false;
    bool release_census = false;
    bool file_removed = false;
    const auto wait_for = [&](const bool& flag) {
      std::unique_lock<std::mutex> lock(mutex);
      return cv.wait_for(lock, kWait, [&] { return flag; });
    };
    const auto set = [&](bool* flag) {
      std::lock_guard<std::mutex> lock(mutex);
      *flag = true;
      cv.notify_all();
    };
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::BGWorkBlobReferenceCensus:Start", [&](void*) {
          std::unique_lock<std::mutex> lock(mutex);
          cv.wait(lock, [&] { return !hold_census_start || release_census; });
          census_running = true;
        });
    sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done",
                            [&](void*) {
                              std::lock_guard<std::mutex> lock(mutex);
                              census_running = false;
                              cv.notify_all();
                            });
    // Runs with worker_run_mutex() held and without the DB mutex.
    sync_point->SetCallBack(
        "DBImpl::BuildBlobReferenceCensus:BeforeCatchUpReady", [&](void*) {
          std::unique_lock<std::mutex> lock(mutex);
          if (hold_census_run) {
            census_holds_lock = true;
            cv.notify_all();
            cv.wait(lock, [&] { return release_census; });
          }
        });
    if (path == Path::kCensusJobFails) {
      sync_point->SetCallBack(
          "DBImpl::BuildBlobReferenceCensus:CatchUpApplyStatus",
          [&](void* arg) {
            std::lock_guard<std::mutex> lock(mutex);
            if (census_holds_lock) {
              *static_cast<Status*>(arg) = Status::Corruption("injected");
            }
          });
      // No retry during the test. A later census job would also delete the
      // file.
      sync_point->SetCallBack(
          "DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay", [](void* arg) {
            *static_cast<uint64_t*>(arg) = uint64_t{3600} * 1000 * 1000;
          });
    }
    // Runs without the DB mutex. Only the GC job that removes the relocation
    // file comes here.
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:BeforeOutputWork", [&](void*) {
          std::unique_lock<std::mutex> lock(mutex);
          if (path == Path::kApplyStep) {
            hold_census_start = true;
            cv.wait(lock, [&] { return !census_running || release_gc; });
          } else {
            gc_held = true;
            cv.notify_all();
            cv.wait(lock, [&] { return release_gc; });
          }
        });
    // Runs with the DB mutex held.
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:Installed", [&](void*) {
      if (cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
              relocation_file) == nullptr) {
        set(&file_removed);
      }
    });
    sync_point->EnableProcessing();
    const Defer cleanup([&] {
      set(&release_gc);
      set(&release_census);
      // The background jobs must leave the callbacks before `mutex` is
      // destroyed.
      Close();
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });

    // The census must be complete first. The apply step skips a census that is
    // still scanning SSTs.
    dbfull()->TEST_WaitForBlobReferenceCensus();

    // Drop the last live value, so GC removes the relocation file.
    ASSERT_OK(Delete(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)));
    ASSERT_OK(Flush());
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    if (path != Path::kApplyStep) {
      ASSERT_TRUE(wait_for(gc_held));
      {
        // While the test holds this mutex, the apply step of the flush skips
        // its work (it only tries to lock the mutex, so the flush does not
        // wait). The change of the flush is left for a census job.
        std::lock_guard<std::mutex> run_lock(
            cfd->blob_reference_census()->worker_run_mutex());
        set(&hold_census_run);
        ASSERT_OK(Put("other", "value"));
        ASSERT_OK(Flush());
      }
      ASSERT_TRUE(wait_for(census_holds_lock));
      set(&release_gc);
    }
    ASSERT_TRUE(wait_for(file_removed));
    // The GC job is done after this wait, with its apply step.
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    if (path != Path::kApplyStep) {
      ASSERT_EQ(BlobFilesOnDisk().count(relocation_file), 1U);
      set(&release_census);
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_OK(dbfull()->TEST_WaitForPurge());
    }
    ASSERT_EQ(BlobFilesOnDisk().count(relocation_file), 0U);
  }
}

TEST_F(DBBlobBasicTest, IndirectBlobGCReclaimsEmptyRelocationFile) {
  // A relocation file with no live value left is removed together with its
  // routes, and indirect blob GC writes no output for it.
  const Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  const uint64_t relocation_file_number = RouteTarget(file_number);
  ASSERT_NE(relocation_file_number, kInvalidBlobFileNumber);

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "true"},
                             {"enable_blob_garbage_collection", "false"}}));
  ASSERT_OK(Delete(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  compact_options.blob_garbage_collection_policy =
      BlobGarbageCollectionPolicy::kDisable;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  dbfull()->TEST_DeleteObsoleteFiles();
  const std::set<uint64_t> before = BlobFilesOnDisk();
  ASSERT_EQ(before.count(relocation_file_number), 1U);

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                relocation_file_number),
            nullptr);
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  std::set<uint64_t> expected = before;
  expected.erase(relocation_file_number);
  ASSERT_EQ(BlobFilesOnDisk(), expected);
  Reopen(options);
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BlobReferenceReadChecksSharedOutputRoom) {
  // Indirect blob GC reads all generation numbers of one input into one live
  // set, so several requests of a batch read share one output. Each request is
  // checked against the room left after the earlier requests for the same
  // output. The output has room for one reference, so the second request gets
  // Aborted (as for a census mismatch), not Corruption, and adds nothing.
  Options options = IndirectBlobGCOptions();
  // Each value goes to its own blob file, so each generation number has one
  // reference.
  options.blob_file_size = 1;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k0", "value0"));
  ASSERT_OK(Put("k1", "value1"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  std::vector<uint64_t> generations;
  for (const auto& file : storage->GetBlobFiles()) {
    generations.push_back(file->GetBlobFileNumber());
  }
  ASSERT_EQ(generations.size(), 2U);
  std::sort(generations.begin(), generations.end());
  ASSERT_EQ(storage->LevelFiles(0).size(), 1U);
  const FileMetaData& sst = *storage->LevelFiles(0)[0];

  std::array<BlobReferenceGroup, 2> keys;
  std::vector<BlobReferenceGroupRead> requests(2);
  std::vector<BlobReference> output;
  output.reserve(1);
  for (size_t i = 0; i < 2; ++i) {
    keys[i].encoding_class = BlobReferenceEncodingClass::kIndirectUnflattened;
    keys[i].generation_file_number = generations[i];
    keys[i].origin_file_number = generations[i];
    requests[i].group = &keys[i];
    requests[i].output = &output;
  }
  ASSERT_EQ(output.capacity(), 1U);
  ASSERT_OK(ReadBlobReferencesForTest(cfd, sst, &requests));
  ASSERT_OK(requests[0].status);
  ASSERT_TRUE(requests[1].status.IsAborted()) << requests[1].status.ToString();
  ASSERT_EQ(output.size(), 1U);
  ASSERT_EQ(output[0].generation_file_number, generations[0]);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCCorruptionIsCandidateLocal) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  ASSERT_OK(Put("dead1", std::string(4096, 'a')));
  ASSERT_OK(Put("dead2", std::string(4096, 'b')));
  ASSERT_OK(Put("dead3", std::string(4096, 'c')));
  ASSERT_OK(Put("live", std::string(4096, 'd')));
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();

  ASSERT_OK(Delete("dead1"));
  ASSERT_OK(Delete("dead2"));
  ASSERT_OK(Delete("dead3"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  SyncPoint* sync_point = SyncPoint::GetInstance();
  std::atomic<int> attempts{0};
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:AfterLiveSet",
                          [&](void* argument) {
                            ++attempts;
                            *static_cast<Status*>(argument) =
                                Status::Corruption("injected candidate fault");
                          });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get("live"), std::string(4096, 'd'));
  ASSERT_EQ(attempts.load(), 1);
  ASSERT_OK(Put("after", "still writable"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("after"), "still writable");
  // The census keeps the candidate suppressed across the new Version.
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  ASSERT_EQ(attempts.load(), 1);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCOutputCorruptionIsBackgroundError) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  ASSERT_OK(Put("dead1", std::string(4096, 'a')));
  ASSERT_OK(Put("dead2", std::string(4096, 'b')));
  ASSERT_OK(Put("dead3", std::string(4096, 'c')));
  ASSERT_OK(Put("live", std::string(4096, 'd')));
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();

  ASSERT_OK(Delete("dead1"));
  ASSERT_OK(Delete("dead2"));
  ASSERT_OK(Delete("dead3"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:AfterOutputWork",
                          [](void* argument) {
                            *static_cast<Status*>(argument) =
                                Status::Corruption("injected output fault");
                          });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const Status wait_status = dbfull()->TEST_WaitForCompact();
  ASSERT_TRUE(wait_status.IsCorruption()) << wait_status.ToString();
  const Status background_error = dbfull()->TEST_GetBGError();
  ASSERT_TRUE(background_error.IsCorruption()) << background_error.ToString();

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get("live"), std::string(4096, 'd'));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCMixedReadErrorIsBackgroundError) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i),
                  std::string(4096, static_cast<char>('a' + i))));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "BlobFileReader::MultiGetStoredBlobsForRelocation:TamperWithResult",
      [](void* argument) {
        auto* statuses = static_cast<std::vector<Status>*>(argument);
        ASSERT_GE(statuses->size(), 2U);
        (*statuses)[0] =
            Status::Corruption("injected candidate-local read fault");
        (*statuses)[1] = Status::IOError("injected external read fault");
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const Status wait_status = dbfull()->TEST_WaitForCompact();
  ASSERT_TRUE(wait_status.IsIOError()) << wait_status.ToString();
  const Status background_error = dbfull()->TEST_GetBGError();
  ASSERT_TRUE(background_error.IsIOError()) << background_error.ToString();

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
}

TEST_F(DBBlobBasicTest,
       IndirectBlobGCOutputCorruptionPrecedesSourceCorruption) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i),
                  std::string(4096, static_cast<char>('a' + i))));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "BlobFileReader::MultiGetStoredBlobsForRelocation:TamperWithResult",
      [](void* argument) {
        auto* statuses = static_cast<std::vector<Status>*>(argument);
        ASSERT_GE(statuses->size(), 2U);
        (*statuses)[1] = Status::Corruption("injected source-record fault");
      });
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:AfterAddBlobRelocation", [](void* argument) {
        *static_cast<Status*>(argument) =
            Status::Corruption("injected output-format fault");
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const Status wait_status = dbfull()->TEST_WaitForCompact();
  ASSERT_TRUE(wait_status.IsCorruption()) << wait_status.ToString();
  const Status background_error = dbfull()->TEST_GetBGError();
  ASSERT_TRUE(background_error.IsCorruption()) << background_error.ToString();

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusCatchesDeletionDuringInitialScan) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);

  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  uint64_t starting_file_number = 0;
  for (int level = 1; level < options.num_levels; ++level) {
    const auto& files = cfd->current()->storage_info()->LevelFiles(level);
    if (!files.empty()) {
      starting_file_number = files.front()->fd.GetNumber();
      break;
    }
  }
  ASSERT_NE(starting_file_number, 0);

  // Wait for the census job of this DB instance. If it reached the sync point
  // below, it would wait for the test while the test waits in Reopen() for it.
  dbfull()->TEST_WaitForBlobReferenceCensus();

  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->LoadDependency(
      {{"DBBlobBasicTest::ReleaseCensusScan",
        "DBImpl::BuildBlobReferenceCensus:BeforeReadFile"}});
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] { sync_point->DisableProcessing(); });

  Reopen(options);
  ASSERT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(),
                               /*begin=*/nullptr, /*end=*/nullptr));
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetFileMetaDataByNumber(
                starting_file_number),
            nullptr);
  TEST_SYNC_POINT("DBBlobBasicTest::ReleaseCensusScan");
  dbfull()->TEST_WaitForBlobReferenceCensus();

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  const std::vector<uint64_t> files = census->SstFileNumbers();
  ASSERT_EQ(std::count(files.begin(), files.end(), starting_file_number), 0);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusReplaysLegacySnapshotMarker) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);
  ASSERT_OK(Put("legacy", "legacy_blob_value"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_indirection", "true"}}));
  ASSERT_OK(Put("feature", "feature_blob_value"));
  ASSERT_OK(Flush());

  VersionEdit rotate;
  rotate.SetColumnFamily(/*column_family_id=*/0);
  ASSERT_OK(ApplyVersionEdit(&rotate, /*new_descriptor_log=*/true));

  Close();
  options.enable_blob_indirection = true;
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 0);
  ASSERT_EQ(census->generation_count(), 0);
  ASSERT_EQ(Get("legacy"), "legacy_blob_value");
  ASSERT_EQ(Get("feature"), "feature_blob_value");
  ASSERT_OK(BuildExactSstAtLevel1());
  const auto exact_census = GetCensusSnapshot(cfd);
  ASSERT_NE(exact_census, nullptr);
  ASSERT_EQ(exact_census->SstFileNumbers().size(), 1);
  // Legacy direct references do not add generation numbers to the census.
  ASSERT_EQ(exact_census->generation_count(), 1);
}

TEST_F(DBBlobBasicTest,
       BlobReferenceCensusFailureDoesNotAbortFlushAndRebuilds) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);

  // Flush output is coarse, so both flushes use the test hook to write exact
  // metadata. The census rebuild then has two SSTs to read.
  ASSERT_OK(Put("first", "first_blob_value"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(GetCensusSnapshot(cfd), nullptr);

  SyncPoint* sync_point = SyncPoint::GetInstance();
  std::atomic<int> injected{0};
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:PrepareCensusInstall",
      [&](void* argument) {
        ++injected;
        *static_cast<Status*>(argument) =
            Status::IOError("injected census-only read failure");
      });
  sync_point->SetCallBack("FlushJob::WriteLevel0Table:TableBuilderOptions",
                          [](void* arg) {
                            static_cast<TableBuilderOptions*>(arg)
                                ->collect_blob_reference_metadata = true;
                          });
  // A rebuild reads the reference index of every SST again.
  std::atomic<int> rebuild_reads{0};
  sync_point->SetCallBack("DBImpl::BuildBlobReferenceCensus:ReadSst",
                          [&](void*) { ++rebuild_reads; });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  // The census install of the second flush fails to prepare. The flush still
  // commits, and the census is rebuilt for the new Version.
  ASSERT_OK(Put("second", "second_blob_value"));
  ASSERT_OK(Flush());
  ASSERT_GE(injected.load(), 1);
  ASSERT_EQ(Get("first"), "first_blob_value");
  ASSERT_EQ(Get("second"), "second_blob_value");
  dbfull()->TEST_WaitForBlobReferenceCensus();
  // The rebuild read both SSTs.
  ASSERT_GE(rebuild_reads.load(), 2);
  sync_point->DisableProcessing();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusAtReopenMatchesBuildTime) {
  // After the flush, the census uses the summary from the table builder. After
  // reopen, the census reads the groups from the reference index of the SST.
  // Both must give the same census.
  const Options options = FlushManyBlobReferenceGroups();
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const uint64_t file_number = sst->fd.GetNumber();
  const auto built = GetCensusSnapshot(cfd);
  ASSERT_NE(built, nullptr);
  ASSERT_GE(built->generation_count(), 3U);
  ASSERT_EQ(built->SstFileNumbers(), std::vector<uint64_t>{file_number});
  // Check the layout: there are more data blocks than groups, and at least one
  // group starts inside a block (run_offset > 0).
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_GT(index.blocks.size(), index.groups.size());
  ASSERT_TRUE(std::any_of(index.groups.begin(), index.groups.end(),
                          [](const BlobReferenceIndexEntry& entry) {
                            return entry.run_offset > 0;
                          }));

  Reopen(options);
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto loaded = GetCensusSnapshot(cfd);
  ASSERT_NE(loaded, nullptr);
  std::string difference;
  EXPECT_TRUE(built->SameMemberships(*loaded, &difference)) << difference;
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusReusesTableCacheReader) {
  // With max_open_files=-1, the DB open loads the table reader of every SST
  // before the census builds. The census then reads the reference index
  // through that reader and opens no new reader, so it does not read the table
  // tail of the SST again.
  Options options = FlushManyBlobReferenceGroups();
  options.max_open_files = -1;
  std::atomic<int> fresh_opens{0};
  std::atomic<int> cache_hits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::FindTable:FreshTableReader",
      [&](void*) { fresh_opens.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::GetBlobReferenceReader:Lookup", [&](void* argument) {
        if (static_cast<Status*>(argument)->ok()) {
          cache_hits.fetch_add(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(GetCensusSnapshot(cfd), nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // The debug self-check after a publish (DBImpl::CheckBlobReferenceCensus())
  // may read the SST once more, through the same table cache reader.
  EXPECT_EQ(fresh_opens.load(), 0);
  EXPECT_GE(cache_hits.load(), 1);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusMissDoesNotFillTableCache) {
  // With a limited table cache, the reader of an SST may be missing from the
  // table cache. The census then opens an ephemeral reader and does not insert
  // it, so a census build never evicts the reader of another SST.
  // max_open_files=20 gives a table cache capacity of 10 (the DB keeps 10 file
  // handles for other files). The open then loads at most capacity / 4 = 2
  // readers, so most of the L1 SSTs are not in the table cache when the census
  // builds.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 16 << 10;
  options.max_open_files = 20;
  options.create_if_missing = true;
  DestroyAndReopen(options);
  for (int i = 0; i < 8000; ++i) {
    ASSERT_OK(Put(Key(i), std::string(100, 'v')));
  }
  ASSERT_OK(Flush());
  // Compact into several exact SSTs at L1.
  CompactRangeOptions compact_options;
  compact_options.change_level = true;
  compact_options.target_level = 1;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_GE(NumTableFilesAtLevel(1), 4);
  std::atomic<int> fresh_opens{0};
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::FindTable:FreshTableReader",
      [&](void*) { fresh_opens.fetch_add(1); });
  // The census build at reopen waits after it starts until the test has read
  // the table cache usage.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
        "DBBlobBasicTest::MissBuildStarted"},
       {"DBBlobBasicTest::MissUsageRead",
        "DBImpl::BuildBlobReferenceCensus:NewBuildWait"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  TEST_SYNC_POINT("DBBlobBasicTest::MissBuildStarted");
  const size_t usage_before_build = dbfull()->TEST_table_cache()->GetUsage();
  TEST_SYNC_POINT("DBBlobBasicTest::MissUsageRead");
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(GetCensusSnapshot(cfd), nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_GE(fresh_opens.load(), 2);
  EXPECT_EQ(dbfull()->TEST_table_cache()->GetUsage(), usage_before_build);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusAppliesCompactionRemovedGroups) {
  // A compaction that does not remove every SST reads the summaries of its
  // inputs and passes them to the census in its edit. So the census applies a
  // delta and is not rebuilt. The job charges the summaries to
  // kBlobReferenceCensus while it holds them.
  std::shared_ptr<
      TargetCacheChargeTrackingCache<CacheEntryRole::kBlobReferenceCensus>>
      cache;
  Options options = CensusChargeTrackingOptions(&cache);
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  // Flush output is coarse. Compacting each L0 file to L1 rewrites it with
  // exact metadata.
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(1));
  ASSERT_OK(Put("c", "blob_c"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(1));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  std::vector<std::string> inputs;
  for (const auto& file : metadata.levels[1].files) {
    if (file.smallestkey != "a") {
      inputs.push_back(file.name);
    }
  }
  ASSERT_EQ(inputs.size(), 2U);
  const size_t charge_before = cache->GetCacheCharge();
  size_t charge_during = 0;
  SyncPoint::GetInstance()->SetCallBack("CompactionJob::Run():End", [&](void*) {
    charge_during = cache->GetCacheCharge();
  });
  CensusEventCounter counter;
  counter.Start();
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/2));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(counter.rebuilds.load(), 0);
  EXPECT_EQ(counter.reads.load(), 0);
  // The summaries are charged from the read at the start of the job until the
  // census has applied the install.
  EXPECT_GT(charge_during, charge_before);
  EXPECT_EQ(cache->GetCacheCharge(), charge_before);
  ASSERT_EQ(Get("a"), "blob_a");
  ASSERT_EQ(Get("b"), "blob_b");
  ASSERT_EQ(Get("c"), "blob_c");
}

TEST_F(DBBlobBasicTest, CoarseL0FilesStayInL0) {
  // A coarse L0 file pins every generation number at or above its frontier, so
  // it must be rewritten with exact metadata when it leaves L0. Under leveled
  // compaction, PromoteL0 returns NotSupported and CompactRange rewrites the
  // file instead of moving it. Under universal compaction, only an automatic
  // pick can be a trivial move (a manual CompactRange never is), so the test
  // turns on auto compaction with allow_trivial_move. The picker then picks
  // the two L0 files, whose key ranges do not overlap, as a trivial move, and
  // the coarse check in Compaction::IsTrivialMove() makes it a rewrite.
  for (const bool universal : {false, true}) {
    SCOPED_TRACE(universal);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    if (universal) {
      options.compaction_style = kCompactionStyleUniversal;
      options.compaction_options_universal.allow_trivial_move = true;
      options.num_levels = 4;
      options.level0_file_num_compaction_trigger = 2;
    }
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "value_a"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("b", "value_b"));
    ASSERT_OK(Flush());
    const auto files_by_level = [&]() {
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(&metadata);
      return metadata;
    };
    ASSERT_EQ(files_by_level().levels[0].files.size(), 2U);
    if (!universal) {
      const Status status =
          experimental::PromoteL0(db_.get(), db_->DefaultColumnFamily(), 1);
      ASSERT_TRUE(status.IsNotSupported()) << status.ToString();
      ASSERT_EQ(files_by_level().levels[0].files.size(), 2U);
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    } else {
      // Two L0 files reach the trigger, so the automatic pick takes both.
      ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
      ASSERT_EQ(files_by_level().levels[0].files.size(), 0U);
    }
    const VersionStorageInfo* const storage = dbfull()
                                                  ->GetVersionSet()
                                                  ->GetColumnFamilySet()
                                                  ->GetDefault()
                                                  ->current()
                                                  ->storage_info();
    size_t files = 0;
    for (int level = 1; level < storage->num_levels(); ++level) {
      for (const FileMetaData* file : storage->LevelFiles(level)) {
        EXPECT_EQ(file->oldest_coarse_indirect_origin_file_number, 0U);
        EXPECT_FALSE(file->blob_reference_descriptor.empty());
        ++files;
      }
    }
    EXPECT_GT(files, 0U);
    ASSERT_EQ(Get("a"), "value_a");
    ASSERT_EQ(Get("b"), "value_b");
  }
}

namespace {
// Turns on blob indirection with universal compaction and two levels. Auto
// compaction and blob GC are off, so the test decides when compactions run.
// Every value goes to a blob file (min_blob_size = 0).
Options UniversalIndirectionOptions(Options options) {
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 2;
  return options;
}

// Compacts all L0 files into L0 (CompactFiles() with output level 0) with a
// reference cap of `cap` references per output SST. When L1 is empty, the
// compaction is bottommost, so its output is exact and the cap can cut it into
// an exact epoch run. The option blob_indirection_max_references_per_sst has a
// minimum of 4096, so the cap is set with the sync point
// BlockBasedTableBuilder::BlobReferenceLimit, which lets a test cut outputs
// after a few keys.
Status CompactL0IntoL0WithReferenceCap(DB* db, uint64_t cap) {
  ColumnFamilyMetaData metadata;
  db->GetColumnFamilyMetaData(&metadata);
  std::vector<std::string> names;
  for (const SstFileMetaData& file : metadata.levels[0].files) {
    names.push_back(file.name);
  }
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "BlockBasedTableBuilder::BlobReferenceLimit",
      [cap](void* arg) { *static_cast<uint64_t*>(arg) = cap; });
  sync_point->EnableProcessing();
  const Defer cleanup([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  return db->CompactFiles(CompactionOptions(), names, /*output_level=*/0);
}
}  // namespace

TEST_F(DBBlobBasicTest, UniversalBottommostCompactionToL0WritesExactOutput) {
  // Background: a flush writes a coarse SST. A coarse SST records only its
  // oldest indirect-origin blob file number (its frontier). The Version pins
  // every indirect-origin blob file at or above the oldest frontier, so
  // indirect blob GC cannot collect those files. A bottommost compaction
  // writes exact output, also when its output level is L0. Here that is
  // CompactFiles() of all L0 files to L0 while L1 is empty.
  //
  // The test flushes three coarse SSTs with three blob files and compacts them
  // into L0. It checks that every output SST is exact, that the Version has no
  // coarse frontier, and that no blob file is pinned.
  DestroyAndReopen(UniversalIndirectionOptions(GetDefaultOptions()));
  constexpr int kFlushes = 3;
  constexpr int kKeysPerFlush = 4;
  for (int flush = 0; flush < kFlushes; ++flush) {
    for (int i = 0; i < kKeysPerFlush; ++i) {
      const int key = flush * kKeysPerFlush + i;
      ASSERT_OK(Put(Key(key), "value" + std::to_string(key)));
    }
    ASSERT_OK(Flush());
  }
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto storage = [cfd]() { return cfd->current()->storage_info(); };
  ASSERT_EQ(storage()->LevelFiles(0).size(), static_cast<size_t>(kFlushes));
  ASSERT_EQ(CountExactSsts(), 0U);
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), static_cast<size_t>(kFlushes));
  // GetBlobFileNumbers() is sorted, so the oldest blob file comes first.
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(),
            blob_files.front());
  for (uint64_t blob_file : blob_files) {
    ASSERT_TRUE(storage()->IsCoarseIndirectOriginBlobPinned(blob_file))
        << blob_file;
  }

  ASSERT_OK(CompactL0IntoL0WithReferenceCap(
      db_.get(), /*cap=*/std::numeric_limits<uint64_t>::max()));

  const std::vector<FileMetaData*>& files = storage()->LevelFiles(0);
  ASSERT_FALSE(files.empty());
  for (const FileMetaData* file : files) {
    EXPECT_FALSE(file->blob_reference_descriptor.empty());
    EXPECT_EQ(file->oldest_coarse_indirect_origin_file_number,
              kInvalidBlobFileNumber);
  }
  ASSERT_EQ(CountExactSsts(), files.size());
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(),
            kInvalidBlobFileNumber);
  // Every value is still live, so the compaction keeps all three blob files.
  ASSERT_EQ(GetBlobFileNumbers(), blob_files);
  for (uint64_t blob_file : blob_files) {
    ASSERT_FALSE(storage()->IsCoarseIndirectOriginBlobPinned(blob_file))
        << blob_file;
  }
  for (int key = 0; key < kFlushes * kKeysPerFlush; ++key) {
    ASSERT_EQ(Get(Key(key)), "value" + std::to_string(key));
  }
  ExpectCensusMatchesVersion();
}

TEST_F(DBBlobBasicTest, UniversalL0PartialCompactionKeepsNewerL0Coarse) {
  // Universal compaction with two levels and L1 empty: an exact epoch run
  // (several exact L0 files with one epoch number, written by one compaction
  // to L0) sits at the bottom of L0, and newer coarse flushes sit above it. The
  // test checks three things:
  //   1. A compaction of only the newer coarse files is not bottommost (their
  //      keys also exist in the older run) and has no exact input, so its
  //      output stays coarse. The exact run is not touched.
  //   2. A compaction that names one file of the exact run takes all files of
  //      the run (VersionStorageInfo::ExpandExactL0Inputs()), so no run is
  //      split.
  //   3. A later full compaction, which writes to L1, makes every SST exact
  //      again and removes the coarse frontier.
  DestroyAndReopen(UniversalIndirectionOptions(GetDefaultOptions()));
  constexpr int kKeys = 12;
  for (int key = 0; key < kKeys; ++key) {
    ASSERT_OK(Put(Key(key), "old" + std::to_string(key)));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto storage = [cfd]() { return cfd->current()->storage_info(); };
  const auto l0_numbers = [&]() {
    std::vector<uint64_t> numbers;
    for (const FileMetaData* file : storage()->LevelFiles(0)) {
      numbers.push_back(file->fd.GetNumber());
    }
    return numbers;
  };
  const auto table_names = [](const std::vector<uint64_t>& numbers) {
    std::vector<std::string> names;
    for (uint64_t number : numbers) {
      names.push_back(MakeTableFileName(number));
    }
    return names;
  };
  CompactRangeOptions full;
  full.bottommost_level_compaction = BottommostLevelCompaction::kForce;

  // The compaction to L0 runs with a reference cap of 4. It is bottommost (L1
  // is empty), so its output is exact. The 12 keys have one reference each, so
  // the cap cuts the output into three exact L0 files with one epoch number.
  ASSERT_OK(CompactL0IntoL0WithReferenceCap(db_.get(), /*cap=*/4));
  const std::vector<uint64_t> run = l0_numbers();
  ASSERT_EQ(run.size(), 3U);
  for (const FileMetaData* file : storage()->LevelFiles(0)) {
    ASSERT_FALSE(file->blob_reference_descriptor.empty());
    ASSERT_EQ(file->epoch_number,
              storage()->LevelFiles(0).front()->epoch_number);
  }
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(),
            kInvalidBlobFileNumber);
  const uint64_t run_blob_file = GetBlobFileNumbers().back();

  // Two coarse flushes overwrite keys at both ends and in the middle of the
  // run's key range.
  for (const int key : {0, 5, 11}) {
    ASSERT_OK(Put(Key(key), "mid" + std::to_string(key)));
  }
  ASSERT_OK(Flush());
  for (const int key : {0, 6, 11}) {
    ASSERT_OK(Put(Key(key), "new" + std::to_string(key)));
  }
  ASSERT_OK(Flush());
  std::vector<uint64_t> l0 = l0_numbers();
  ASSERT_EQ(l0.size(), 5U);
  // L0 is newest first: the two flushes, then the run.
  const std::vector<uint64_t> newer(l0.begin(), l0.begin() + 2);
  ASSERT_EQ(std::vector<uint64_t>(l0.begin() + 2, l0.end()), run);
  ASSERT_EQ(CountExactSsts(), run.size());
  const uint64_t frontier = storage()->OldestCoarseIndirectOriginFileNumber();
  ASSERT_GT(frontier, run_blob_file);
  ASSERT_FALSE(storage()->IsCoarseIndirectOriginBlobPinned(run_blob_file));

  // Step 1: compact only the two newer coarse files.
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), table_names(newer),
                              /*output_level=*/0));
  l0 = l0_numbers();
  ASSERT_EQ(l0.size(), 4U);
  ASSERT_EQ(std::vector<uint64_t>(l0.begin() + 1, l0.end()), run);
  const FileMetaData* const coarse = storage()->LevelFiles(0).front();
  ASSERT_TRUE(coarse->blob_reference_descriptor.empty());
  ASSERT_EQ(coarse->oldest_coarse_indirect_origin_file_number, frontier);
  ASSERT_EQ(CountExactSsts(), run.size());
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(), frontier);
  ASSERT_TRUE(storage()->IsCoarseIndirectOriginBlobPinned(frontier));
  ASSERT_FALSE(storage()->IsCoarseIndirectOriginBlobPinned(run_blob_file));
  const uint64_t coarse_number = coarse->fd.GetNumber();

  // Step 2: name only the middle file of the run. The compaction takes all
  // three run files and none of the newer coarse file. Its output is
  // bottommost (nothing older is left in L0, and L1 is empty), so it is exact.
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), table_names({run[1]}),
                              /*output_level=*/0));
  l0 = l0_numbers();
  ASSERT_EQ(l0.front(), coarse_number);
  for (uint64_t number : run) {
    EXPECT_EQ(std::find(l0.begin(), l0.end(), number), l0.end()) << number;
  }
  ASSERT_EQ(CountExactSsts(), l0.size() - 1);
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(), frontier);

  // Step 3: a full compaction makes every SST exact again.
  ASSERT_OK(db_->CompactRange(full, nullptr, nullptr));
  ASSERT_TRUE(storage()->LevelFiles(0).empty());
  ASSERT_FALSE(storage()->LevelFiles(1).empty());
  ASSERT_EQ(CountExactSsts(), storage()->LevelFiles(1).size());
  ASSERT_EQ(storage()->OldestCoarseIndirectOriginFileNumber(),
            kInvalidBlobFileNumber);
  for (uint64_t blob_file : GetBlobFileNumbers()) {
    ASSERT_FALSE(storage()->IsCoarseIndirectOriginBlobPinned(blob_file))
        << blob_file;
  }
  for (int key = 0; key < kKeys; ++key) {
    std::string expected = "old" + std::to_string(key);
    if (key == 0 || key == 6 || key == 11) {
      expected = "new" + std::to_string(key);
    } else if (key == 5) {
      expected = "mid" + std::to_string(key);
    }
    ASSERT_EQ(Get(Key(key)), expected);
  }
  ExpectCensusMatchesVersion();
}

TEST_F(DBBlobBasicTest, UniversalFullCompactionLetsIndirectBlobGcRun) {
  // Universal compaction: flushes are coarse, and a coarse SST pins its blob
  // file, so indirect blob GC skips it. The test makes one blob file 3/4
  // garbage and checks that GC skips it while only coarse SSTs exist. A full
  // compaction writes exact output to L1, which removes the pin. GC then
  // collects the blob file and the live value is still readable.
  Options options = UniversalIndirectionOptions(IndirectBlobGCOptions());
  // Indirect blob GC relocates live values only when blob GC is on. Auto
  // compaction stays off, so GC runs only when the test calls it.
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 1U);
  const uint64_t blob_file = blob_files.front();
  // Delete all keys but the last one, so 3 of the 4 values are garbage.
  for (size_t i = 0; i + 1 < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_OK(Delete(IndirectBlobGCKey(i)));
  }
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_TRUE(IsCoarsePinned(blob_file));
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {blob_file}));
  ASSERT_TRUE(HasBlobFile(blob_file));
  ASSERT_EQ(RouteTarget(blob_file), kInvalidBlobFileNumber);

  // The full compaction runs with compaction-time blob GC off, so the values
  // stay in their blob file and only indirect blob GC can move them.
  CompactRangeOptions full;
  full.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  full.blob_garbage_collection_policy = BlobGarbageCollectionPolicy::kDisable;
  ASSERT_OK(db_->CompactRange(full, nullptr, nullptr));
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  ASSERT_TRUE(storage->LevelFiles(0).empty());
  ASSERT_EQ(storage->LevelFiles(1).size(), 1U);
  ASSERT_FALSE(
      storage->LevelFiles(1).front()->blob_reference_descriptor.empty());
  ASSERT_EQ(GetBlobFileNumbers(), blob_files);
  ASSERT_FALSE(IsCoarsePinned(blob_file));

  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {blob_file}));
  ASSERT_FALSE(HasBlobFile(blob_file));
  ASSERT_NE(RouteTarget(blob_file), kInvalidBlobFileNumber);
  const size_t live = kIndirectBlobGCKeyCount - 1;
  ASSERT_EQ(Get(IndirectBlobGCKey(live)), IndirectBlobGCValue(live));
  for (size_t i = 0; i < live; ++i) {
    ASSERT_EQ(Get(IndirectBlobGCKey(i)), "NOT_FOUND");
  }
  ExpectCensusMatchesVersion();
}

TEST_F(DBBlobBasicTest, CompactFilesBelowL1TakesL1FilesOfWholeExactRun) {
  // Background: CompactFiles() takes all files of an exact epoch run (several
  // exact L0 files with one epoch number; see
  // VersionStorageInfo::ExpandExactL0Inputs()), also when the caller names
  // only one of them. A run file that the caller did not name can widen the
  // key range of the L0 inputs. For an output level below L1, the files of the
  // levels in between that overlap the wider range must be inputs too.
  // Otherwise the output, which holds the newer L0 data, is written below an
  // older L1 file, and reads return the older value.
  //
  // Example layout (the key numbers are examples; L0 is listed newest first):
  //
  //   L0: file A (keys 12..15), file B (keys 0..3)  <- one exact epoch run
  //   L1: file F (key 15, older value)
  //   L2: empty
  //
  // The test names only file B and compacts it to L2. The run adds file A,
  // which overlaps file F, so file F must be an input too. Then Get() of key
  // 15 returns the L0 value.
  //
  // The test runs twice, without and with
  // CompactionOptions::allow_trivial_move. Files A and B do not overlap, so
  // without file F as an input, CompactFiles() could also move them to L2
  // without a rewrite, below file F. With file F as an input, the compaction
  // reads two levels, so it is not a trivial move.
  for (const bool allow_trivial_move : {false, true}) {
    SCOPED_TRACE("allow_trivial_move=" + std::to_string(allow_trivial_move));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = false;
    options.disable_auto_compactions = true;
    options.min_blob_size = 0;
    options.num_levels = 3;
    DestroyAndReopen(options);

    // File F: key 15 with the older value, compacted from L0 to L1.
    ASSERT_OK(Put(Key(15), "l1_15"));
    ASSERT_OK(Flush());
    {
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(&metadata);
      ASSERT_EQ(metadata.levels[0].files.size(), 1U);
      ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                                  {metadata.levels[0].files[0].name},
                                  /*output_level=*/1));
    }
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    ASSERT_EQ(NumTableFilesAtLevel(1), 1);

    // Keys 0..3 are written before keys 12..15, so the file with keys 12..15
    // gets the larger largest sequence number and comes first in L0.
    // SanitizeCompactionInputFilesForAllLevels() takes the L0 files from the
    // first named file to the oldest file. B must be the oldest file, so that
    // naming B leaves out A.
    for (const int key : {0, 1, 2, 3, 12, 13, 14, 15}) {
      ASSERT_OK(Put(Key(key), "l0_" + std::to_string(key)));
    }
    // The flushed file is exact, so the compaction to L0 also writes exact
    // output (see Compaction::CollectExactBlobReferences()). The cap of 4
    // references cuts the output into file B (keys 0..3) and file A (keys
    // 12..15). Both files get one epoch number, so they form one exact epoch
    // run.
    ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
    std::string flushed;
    {
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(&metadata);
      ASSERT_EQ(metadata.levels[0].files.size(), 1U);
      flushed = metadata.levels[0].files[0].name;
    }
    SetBlobReferenceCapForTest(/*cap=*/4);
    Status status =
        db_->CompactFiles(CompactionOptions(), {flushed}, /*output_level=*/0);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(status);

    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    std::string file_b;
    {
      const std::vector<FileMetaData*>& files =
          cfd->current()->storage_info()->LevelFiles(0);
      ASSERT_EQ(files.size(), 2U);
      for (const FileMetaData* file : files) {
        ASSERT_FALSE(file->blob_reference_descriptor.empty());
        ASSERT_EQ(file->epoch_number, files.front()->epoch_number);
      }
      ASSERT_EQ(files[0]->smallest.user_key(), Key(12));
      ASSERT_EQ(files[1]->smallest.user_key(), Key(0));
      file_b = MakeTableFileName(files[1]->fd.GetNumber());
    }

    // Name only file B. SanitizeCompactionInputFilesForAllLevels() takes the L0
    // files from B to the oldest file, which is only B. So its range is keys
    // 0..3, and no L1 file overlaps it.
    CompactionOptions compact_options;
    compact_options.allow_trivial_move = allow_trivial_move;
    ASSERT_OK(db_->CompactFiles(compact_options, {file_b}, /*output_level=*/2));
    EXPECT_EQ(NumTableFilesAtLevel(0), 0);
    // File F overlaps file A, so it must be an input.
    EXPECT_EQ(NumTableFilesAtLevel(1), 0);
    EXPECT_GT(NumTableFilesAtLevel(2), 0);
    for (const int key : {0, 1, 2, 3, 12, 13, 14, 15}) {
      EXPECT_EQ(Get(Key(key)), "l0_" + std::to_string(key)) << key;
    }
    ExpectCensusMatchesVersion();
  }
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusSkipsTrivialMove) {
  // A trivial move deletes and re-adds the same SST in one edit, so the census
  // has no change to apply and does not rebuild.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(/*level=*/1));
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(/*level=*/1));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  std::atomic<int> changed_files{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:CensusRemovalWithoutGroups",
      [&](void*) { ++changed_files; });
  CensusEventCounter counter;
  counter.Start();
  MoveFilesToLevel(/*level=*/2);
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(counter.rebuilds.load(), 0);
  EXPECT_EQ(changed_files.load(), 0);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusRebuildsForSstWithoutSummary) {
  // If a new exact SST has no summary at install (a bug, injected here), the
  // commit still succeeds. The census is rebuilt from the SSTs on disk and is
  // not ready until the rebuild ends.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  ASSERT_EQ(census->missing_summary_rebuild_count(), 0U);

  CensusEventCounter counter;
  // Make the flush exact with the test hook (see
  // FlushInjectedBlobIndexesWithExactMetadata()).
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:TableBuilderOptions", [](void* arg) {
        static_cast<TableBuilderOptions*>(arg)
            ->collect_blob_reference_metadata = true;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BlobReferenceSummary", [](void* arg) {
        static_cast<FileMetaData*>(arg)->blob_reference_summary.reset();
      });
  // Debug builds assert on the missing summary. This callback turns the assert
  // off, so the test checks the release behavior.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:CensusAdditionWithoutSummary",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBBlobBasicTest::CensusNotReadyChecked",
        "DBImpl::BGWorkBlobReferenceCensus:BeforeBuildWait"}});
  counter.Start();
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  EXPECT_EQ(census->missing_summary_rebuild_count(), 1U);
  EXPECT_EQ(counter.rebuilds.load(), 1);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  TEST_SYNC_POINT("DBBlobBasicTest::CensusNotReadyChecked");
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_TRUE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  ASSERT_EQ(Get("a"), "blob_a");
  ASSERT_EQ(Get("b"), "blob_b");
}

TEST_F(DBBlobBasicTest, FlushThreadAppliesCensusWithoutCensusJob) {
  // Every LOW-pool thread is busy, so the census job stays in its run queue
  // and does not run. After its install, the flush thread applies the flush's
  // census delta and publishes the census for the new Version (see "Apply
  // after an install" in db/blob/blob_reference_census.h).
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  // The first flush thread can still be in its own apply step after Flush()
  // returns. Wait for it, so the sync point below comes from the second flush.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();

  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  std::vector<test::SleepingBackgroundTask> sleeping_tasks(low_threads);
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                   Env::Priority::LOW);
    task.WaitUntilSleeping();
  }
  auto wake = Defer([&sleeping_tasks] {
    for (test::SleepingBackgroundTask& task : sleeping_tasks) {
      task.WakeUp();
      task.WaitUntilDone();
    }
  });
  // The sync point is reached at the end of every apply step.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::ApplyBlobReferenceCensusAfterInstall:Done",
        "DBBlobBasicTest::BeforeInlineApplyCheck"}});
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT("DBBlobBasicTest::BeforeInlineApplyCheck");
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_TRUE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    task.WakeUp();
    task.WaitUntilDone();
  }
  sleeping_tasks.clear();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_EQ(Get("b"), "blob_b");
}

TEST_F(DBBlobBasicTest, FlushWithCensusInstallPublishesAtomically) {
  // Background: a flush installs its new Version in a LogAndApply batch, and
  // the batch's writer callback removes the flushed memtable. No other thread
  // may take the DB mutex between these two steps. Otherwise it sees the
  // flushed data twice, once in the new L0 file and once in the immutable
  // memtable, and a memtable switch in that state builds a SuperVersion that
  // applies a merge operand twice. A flush of a column family with a census
  // also installs census state and replaces the old census state. The batch
  // frees the old state later (the deferred census cleanup), so it never
  // releases the DB mutex for it.
  //
  // A prober thread takes the DB mutex whenever it is free, while the test
  // flushes 20 times. It counts the times it sees one more L0 file than the
  // flushes that returned, while the memtable of the running flush is still
  // in the immutable list.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_NE(cfd->blob_reference_census(), nullptr);

  std::atomic<bool> stop_prober{false};
  std::atomic<int> finished_flushes{1};
  std::atomic<int> half_finished_views{0};
  port::Thread prober([&] {
    InstrumentedMutex* const db_mutex = dbfull()->mutex();
    while (!stop_prober.load()) {
      if (!db_mutex->TryLock()) {
        continue;
      }
      if (cfd->current()->storage_info()->NumLevelFiles(0) >
              finished_flushes.load() &&
          cfd->imm()->NumNotFlushed() > 0) {
        half_finished_views.fetch_add(1);
      }
      db_mutex->Unlock();
    }
  });
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), "blob_value"));
    ASSERT_OK(Flush());
    finished_flushes.fetch_add(1);
  }
  stop_prober.store(true);
  prober.join();
  EXPECT_EQ(half_finished_views.load(), 0);
}

TEST_F(DBBlobBasicTest, DeferredCensusCleanupRunsAfterSuperVersion) {
  // The census state that a flush replaces is freed later without the DB
  // mutex, after the flush job has installed its SuperVersion (see
  // VersionSet::ReleaseDeferredPublicationCleanup()). The test checks in that
  // free that the DB mutex is free, and that the SuperVersion already has the
  // new L0 file and no flushed memtable.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();

  std::atomic<int> frees{0};
  std::atomic<int> frees_with_new_super_version{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ReleaseDeferredPublicationCleanup:Unlocked", [&](void*) {
        frees.fetch_add(1);
        // If this ran under the DB mutex, Lock() would never return and the
        // test would hang.
        InstrumentedMutex* const db_mutex = dbfull()->mutex();
        db_mutex->Lock();
        SuperVersion* const super_version = cfd->GetSuperVersion();
        if (super_version->current->storage_info()->NumLevelFiles(0) == 2 &&
            super_version->imm->NumNotFlushed() == 0) {
          frees_with_new_super_version.fetch_add(1);
        }
        db_mutex->Unlock();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_GE(frees.load(), 1);
  // Every free ran without the DB mutex and after the new SuperVersion was
  // installed.
  EXPECT_EQ(frees_with_new_super_version.load(), frees.load());
  ASSERT_EQ(Get("b"), "blob_b");
}

TEST_F(DBBlobBasicTest, CensusBuildDeletesObsoleteFilesOfStartingVersion) {
  // A census build holds the Version that it started from. A compaction that
  // ends during the build cannot delete its input SSTs, so the end of the build
  // must delete them. The test does this for a build that finishes, for a build
  // that fails and while file deletions are disabled. In these cases the census
  // job deletes the files itself, so the test keeps the HIGH pool busy.
  // With avoid_unnecessary_blocking_io, a background purge in the HIGH pool
  // deletes them (kBackground). Without a HIGH thread, that purge would never
  // run, so the census job must delete them itself again (kNoHighThread).
  enum class Case {
    kFinishes,
    kFails,
    kDeletionsDisabled,
    kBackground,
    kNoHighThread
  };
  const int high_threads = env_->GetBackgroundThreads(Env::Priority::HIGH);
  const Defer reset_high_threads([&] {
    env_->SetBackgroundThreads(std::max(high_threads, 1), Env::Priority::HIGH);
  });
  for (const Case test_case :
       {Case::kFinishes, Case::kFails, Case::kDeletionsDisabled,
        Case::kBackground, Case::kNoHighThread}) {
    SCOPED_TRACE("case " + std::to_string(static_cast<int>(test_case)));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.avoid_unnecessary_blocking_io =
        test_case == Case::kBackground || test_case == Case::kNoHighThread;
    // The held census build uses one LOW thread, and the compaction needs
    // another one.
    options.env->SetBackgroundThreads(2, Env::Priority::LOW);
    DestroyAndReopen(options);
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(Put("key", "blob_value" + std::to_string(i)));
      ASSERT_OK(Flush());
    }
    std::vector<LiveFileMetaData> inputs;
    db_->GetLiveFilesMetaData(&inputs);
    ASSERT_EQ(inputs.size(), 2U);
    Close();

    // The build that starts at open waits right after it took its Version.
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->LoadDependency(
        {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
          "DBBlobBasicTest::ObsoleteFilesBuildHeld"},
         {"DBBlobBasicTest::ObsoleteFilesReleaseBuild",
          "DBImpl::BuildBlobReferenceCensus:NewBuildWait"}});
    std::atomic<bool> failed{false};
    if (test_case == Case::kFails) {
      sync_point->SetCallBack(
          "DBImpl::BuildBlobReferenceCensus:CatchUpApplyStatus",
          [&](void* arg) {
            if (!failed.exchange(true)) {
              *static_cast<Status*>(arg) = Status::Corruption("injected");
            }
          });
    }
    sync_point->EnableProcessing();
    bool released = false;
    const Defer cleanup([&] {
      if (!released) {
        TEST_SYNC_POINT("DBBlobBasicTest::ObsoleteFilesReleaseBuild");
      }
      // Get() below can queue a background purge of a replaced SuperVersion.
      // Close() waits for it, so the HIGH pool needs a thread again.
      env_->SetBackgroundThreads(std::max(high_threads, 1),
                                 Env::Priority::HIGH);
      Close();
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    Reopen(options);
    TEST_SYNC_POINT("DBBlobBasicTest::ObsoleteFilesBuildHeld");
    // Force a rewrite. A trivial move would keep the input SSTs live.
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    // The input SSTs left the current Version. Only the held build keeps them.
    std::vector<LiveFileMetaData> live_files;
    db_->GetLiveFilesMetaData(&live_files);
    for (const LiveFileMetaData& live_file : live_files) {
      for (const LiveFileMetaData& input : inputs) {
        ASSERT_NE(live_file.name, input.name);
      }
    }
    ASSERT_EQ(CountFilesOnDisk(inputs), 2U);
    if (test_case == Case::kDeletionsDisabled) {
      ASSERT_OK(db_->DisableFileDeletions());
    }
    std::vector<test::SleepingBackgroundTask> high_tasks;
    const Defer wake_high_tasks([&] { WakeUpTasks(&high_tasks); });
    if (test_case == Case::kNoHighThread) {
      env_->SetBackgroundThreads(0, Env::Priority::HIGH);
    } else {
      high_tasks = BlockHighPool();
    }
    TEST_SYNC_POINT("DBBlobBasicTest::ObsoleteFilesReleaseBuild");
    released = true;
    dbfull()->TEST_WaitForBlobReferenceCensus();
    if (test_case == Case::kBackground) {
      ASSERT_EQ(CountFilesOnDisk(inputs), 2U);
      WakeUpTasks(&high_tasks);
      ASSERT_OK(dbfull()->TEST_WaitForPurge());
    }
    ASSERT_EQ(failed.load(), test_case == Case::kFails);
    if (test_case == Case::kDeletionsDisabled) {
      ASSERT_EQ(CountFilesOnDisk(inputs), 2U);
      ASSERT_OK(db_->EnableFileDeletions());
    }
    ASSERT_EQ(CountFilesOnDisk(inputs), 0U);
    ASSERT_EQ(Get("key"), "blob_value1");
  }
}

TEST_F(DBBlobBasicTest, DeleteFilesInRangeDuringCensusBuildDeletesFiles) {
  // DeleteFilesInRange() cancels a census build that waits between two runs,
  // and frees its state. The build holds its starting Version, so this free
  // also deletes the obsolete files of the DB, in the HIGH pool with
  // avoid_unnecessary_blocking_io. The SSTs of the range must not go there:
  // DeleteFilesInRange() deletes them itself, so they are gone when it returns,
  // also when the HIGH pool is busy.
  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  const Defer reset_low_threads([&] {
    env_->SetBackgroundThreads(std::max(low_threads, 1), Env::Priority::LOW);
  });
  for (const bool avoid_blocking_io : {false, true}) {
    SCOPED_TRACE("avoid_unnecessary_blocking_io " +
                 std::to_string(avoid_blocking_io));
    constexpr int kNumSsts = 20;
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    options.avoid_unnecessary_blocking_io = avoid_blocking_io;
    // One SST per key, because each 3-byte key is its own prefix.
    options.sst_partitioner_factory = NewSstPartitionerFixedPrefixFactory(3);
    DestroyAndReopen(options);
    for (int i = 0; i < kNumSsts; ++i) {
      ASSERT_OK(Put("k" + std::to_string(10 + i), "blob_value"));
    }
    ASSERT_OK(Flush());
    // DeleteFilesInRange() keeps L0 files.
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), static_cast<size_t>(kNumSsts));

    test::SleepingBackgroundTask low_task;
    ReopenWithCensusBuildBetweenRuns({kDefaultColumnFamilyName}, options,
                                     &low_task);
    std::vector<test::SleepingBackgroundTask> high_tasks = BlockHighPool();
    const Defer cleanup([&] {
      WakeUpTasks(&high_tasks);
      low_task.WakeUp();
      low_task.WaitUntilDone();
      Close();
    });
    ASSERT_TRUE(HasCensusBuild(db_->DefaultColumnFamily()));
    ASSERT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), nullptr,
                                 nullptr));
    EXPECT_EQ(CountFilesOnDisk(files), 0U);
    ASSERT_EQ(Get("k10"), "NOT_FOUND");
  }
}

TEST_F(DBBlobBasicTest, OtherJobDoesNotTakeFilesOfUserThreadInstall) {
  // DeleteFilesInRange() and CompactFiles() release the DB mutex to free the
  // deferred census cleanup. Another job can look for obsolete files at that
  // moment. It must not get the files that the call removed, because the call
  // could then return before they are deleted. The callback below acts as the
  // other job: it takes the obsolete files and deletes them only after the call
  // has returned.
  for (const bool use_compact_files : {false, true}) {
    SCOPED_TRACE(use_compact_files ? "CompactFiles" : "DeleteFilesInRange");
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "blob_a"));
    ASSERT_OK(Flush());
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), 1U);
    ASSERT_OK(dbfull()->PauseBackgroundWork());

    JobContext other_job(/*_job_id=*/0);
    std::atomic<int> calls{0};
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "VersionSet::ReleaseDeferredPublicationCleanup:Unlocked", [&](void*) {
          if (calls.fetch_add(1) == 0) {
            InstrumentedMutexLock lock(dbfull()->mutex());
            dbfull()->FindObsoleteFiles(&other_job, /*force=*/false);
          }
        });
    sync_point->EnableProcessing();
    Status status;
    if (use_compact_files) {
      status = db_->CompactFiles(CompactionOptions(), {files.front().name},
                                 files.front().level);
    } else {
      status = DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(),
                                  nullptr, nullptr);
    }
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    const size_t left_on_disk = CountFilesOnDisk(files);
    const size_t taken_by_other_job = other_job.sst_delete_files.size();
    if (other_job.HaveSomethingToDelete()) {
      dbfull()->PurgeObsoleteFiles(other_job);
    }
    other_job.Clean();
    ASSERT_OK(dbfull()->ContinueBackgroundWork());
    ASSERT_OK(status);
    EXPECT_GE(calls.load(), 1);
    EXPECT_EQ(taken_by_other_job, 0U);
    EXPECT_EQ(left_on_disk, 0U);
    ASSERT_EQ(Get("a"), use_compact_files ? "blob_a" : "NOT_FOUND");
  }
}

TEST_F(DBBlobBasicTest, FileDeletionListenerCanChangeOptionsAndDrop) {
  // The free of census state can delete obsolete files, which calls
  // OnTableFileDeleted(). The thread must not hold a mutex there that
  // SetOptions() or DropColumnFamily() needs (options_mutex_), or a listener
  // that calls them would wait for itself. The listener below makes these calls
  // in another thread and waits for them with a time limit, so a held mutex
  // fails the test but does not hang it. The census state is freed by
  // SetOptions(), by DropColumnFamily() and at the end of a build in the census
  // job. Each case also runs without a HIGH thread, where the thread always
  // deletes the files itself.
  class Listener : public EventListener {
   public:
    void OnTableFileDeleted(const TableFileDeletionInfo& /*info*/) override {
      if (armed.exchange(false)) {
        on_deleted();
      }
    }
    std::atomic<bool> armed{false};
    std::function<void()> on_deleted;
  };
  enum class Trigger { kSetOptions, kDropColumnFamily, kCensusJob };
  // Shorter than the 60-second limit of a unit test, so a held mutex fails the
  // check below and not the time limit.
  constexpr std::chrono::seconds kListenerWait{20};
  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  const int high_threads = env_->GetBackgroundThreads(Env::Priority::HIGH);
  const Defer reset_threads([&] {
    env_->SetBackgroundThreads(std::max(low_threads, 1), Env::Priority::LOW);
    env_->SetBackgroundThreads(std::max(high_threads, 1), Env::Priority::HIGH);
  });
  for (const Trigger trigger :
       {Trigger::kSetOptions, Trigger::kDropColumnFamily,
        Trigger::kCensusJob}) {
    for (const bool has_high_thread : {true, false}) {
      SCOPED_TRACE("trigger " + std::to_string(static_cast<int>(trigger)) +
                   ", HIGH thread " + std::to_string(has_high_thread));
      const std::shared_ptr<Listener> listener = std::make_shared<Listener>();
      Options options = GetDefaultOptions();
      options.create_if_missing = true;
      options.enable_blob_files = true;
      options.enable_blob_indirection = true;
      options.min_blob_size = 0;
      options.disable_auto_compactions = true;
      options.listeners = {listener};
      DestroyAndReopen(options);
      CreateAndReopenWithCF({"build", "other"}, options);
      // Only column family "build" has blob files, so only it gets a build.
      for (int i = 0; i < 20; ++i) {
        ASSERT_OK(Put(1, "k" + std::to_string(10 + i), "blob_value"));
        ASSERT_OK(Flush(1));
      }
      test::SleepingBackgroundTask low_task;
      ReopenWithCensusBuildBetweenRuns(
          {kDefaultColumnFamilyName, "build", "other"}, options, &low_task);
      std::future<Status> listener_calls;
      std::atomic<bool> calls_done{false};
      bool low_task_awake = false;
      const auto wake_low_task = [&] {
        if (!low_task_awake) {
          low_task_awake = true;
          low_task.WakeUp();
          low_task.WaitUntilDone();
        }
      };
      const Defer cleanup([&] {
        wake_low_task();
        listener->armed.store(false);
        if (listener_calls.valid()) {
          listener_calls.wait();
        }
        Close();
        env_->SetBackgroundThreads(std::max(high_threads, 1),
                                   Env::Priority::HIGH);
      });

      ASSERT_TRUE(HasCensusBuild(handles_[1]));

      // CompactFiles() runs in this thread. It replaces the oldest SST, which
      // the starting Version of the build then keeps on disk.
      std::vector<LiveFileMetaData> files;
      db_->GetLiveFilesMetaData(&files);
      const auto oldest = std::min_element(
          files.begin(), files.end(),
          [](const LiveFileMetaData& a, const LiveFileMetaData& b) {
            return a.smallest_seqno < b.smallest_seqno;
          });
      ASSERT_NE(oldest, files.end());
      const std::vector<LiveFileMetaData> inputs{*oldest};
      ASSERT_OK(db_->CompactFiles(CompactionOptions(), handles_[1],
                                  {inputs.front().name}, /*output_level=*/1));
      ASSERT_EQ(CountFilesOnDisk(inputs), 1U);

      if (trigger == Trigger::kSetOptions) {
        // Remove an SST with an edit from this test, which leaves the canceled
        // build in the deferred census cleanup. SetOptions() then frees it.
        std::vector<LiveFileMetaData> live_files;
        db_->GetLiveFilesMetaData(&live_files);
        const auto in_l1 = std::find_if(
            live_files.begin(), live_files.end(),
            [](const LiveFileMetaData& file) { return file.level == 1; });
        ASSERT_NE(in_l1, live_files.end());
        VersionEdit edit;
        edit.SetColumnFamily(handles_[1]->GetID());
        edit.DeleteFile(/*level=*/1, in_l1->file_number);
        ColumnFamilyData* const cfd =
            static_cast_with_check<ColumnFamilyHandleImpl>(handles_[1])->cfd();
        InstrumentedMutexLock lock(dbfull()->mutex());
        ASSERT_OK(dbfull()->GetVersionSet()->LogAndApply(
            cfd, ReadOptions(), WriteOptions(), &edit, dbfull()->mutex(),
            /*dir_contains_current_file=*/nullptr));
        ASSERT_TRUE(dbfull()->GetVersionSet()->HasDeferredPublicationCleanup());
      }
      if (!has_high_thread) {
        env_->SetBackgroundThreads(0, Env::Priority::HIGH);
      }
      listener->on_deleted = [&] {
        listener_calls = std::async(std::launch::async, [&]() -> Status {
          Status s =
              db_->SetOptions({{"max_sequential_skip_in_iterations", "16"}});
          s.UpdateIfOk(db_->DropColumnFamily(handles_[2]));
          return s;
        });
        calls_done.store(listener_calls.wait_for(kListenerWait) ==
                         std::future_status::ready);
      };
      listener->armed.store(true);
      switch (trigger) {
        case Trigger::kSetOptions:
          ASSERT_OK(
              db_->SetOptions({{"max_sequential_skip_in_iterations", "12"}}));
          break;
        case Trigger::kDropColumnFamily:
          ASSERT_OK(db_->DropColumnFamily(handles_[1]));
          break;
        case Trigger::kCensusJob:
          wake_low_task();
          dbfull()->TEST_WaitForBlobReferenceCensus();
          break;
      }
      ASSERT_OK(dbfull()->TEST_WaitForPurge());
      ASSERT_FALSE(listener->armed.load());
      ASSERT_TRUE(calls_done.load());
      ASSERT_TRUE(listener_calls.valid());
      ASSERT_OK(listener_calls.get());
      EXPECT_EQ(CountFilesOnDisk(inputs), 0U);
    }
  }
}

TEST_F(DBBlobBasicTest, CensusBuildDeletesFilesOfDroppedColumnFamily) {
  // The census job and its build also hold the column family. When it is
  // dropped during the build and its handle is gone, the census is the last
  // holder of its files, so the end of the census job must delete them.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"dropped"}, options);
  ASSERT_OK(Put(1, "key", "blob_value"));
  ASSERT_OK(Flush(1));
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  ASSERT_EQ(files.size(), 1U);
  const std::string sst_path = dbname_ + files.front().name;
  Close();

  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
        "DBBlobBasicTest::DroppedFilesBuildHeld"},
       {"DBBlobBasicTest::DroppedFilesReleaseBuild",
        "DBImpl::BuildBlobReferenceCensus:NewBuildWait"}});
  sync_point->EnableProcessing();
  bool released = false;
  const Defer cleanup([&] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::DroppedFilesReleaseBuild");
    }
    Close();
    sync_point->DisableProcessing();
  });
  // "default" has no blob files, so only "dropped" gets a census build.
  ReopenWithColumnFamilies({"default", "dropped"}, options);
  TEST_SYNC_POINT("DBBlobBasicTest::DroppedFilesBuildHeld");
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  handles_.pop_back();
  ASSERT_OK(env_->FileExists(sst_path));
  TEST_SYNC_POINT("DBBlobBasicTest::DroppedFilesReleaseBuild");
  released = true;
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_TRUE(env_->FileExists(sst_path).IsNotFound());
}

TEST_F(DBBlobBasicTest, DeleteFilesInRangeFreesDeferredCensusCleanup) {
  // DeleteFilesInRange() runs on a user thread. Its LogAndApply batch moves the
  // replaced census state to the deferred census cleanup, and the call frees
  // it after its SuperVersion install (see
  // VersionSet::ReleaseDeferredPublicationCleanup()). Background work is
  // paused here, so no flush, compaction or census job could free it instead.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  // DeleteFilesInRange() keeps L0 files, so move the SST out of L0.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  std::atomic<int> frees{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ReleaseDeferredPublicationCleanup:Unlocked",
      [&](void*) { frees.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(dbfull()->PauseBackgroundWork());
  ASSERT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), nullptr,
                               nullptr));
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(dbfull()->GetVersionSet()->HasDeferredPublicationCleanup());
  }
  EXPECT_GE(frees.load(), 1);
  ASSERT_OK(dbfull()->ContinueBackgroundWork());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_EQ(Get("a"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, CensusApplyAfterInstallStopsAtJobVersion) {
  // The apply after an install applies the deltas up to the Version that its
  // job installed, and leaves the later deltas to the census job (see "Apply
  // after an install" in db/blob/blob_reference_census.h).
  //   1. Every LOW-pool thread is busy, so the census job cannot run.
  //   2. A flush installs its Version, and its apply waits at its start.
  //   3. Flush() returns while the apply waits, because the flush wakes its
  //      waiters before the apply.
  //   4. A user CompactFiles() installs a later Version, so its delta is queued
  //      behind the flush's delta.
  //   5. The flush's apply goes on. It applies only the flush's delta, so the
  //      census is not ready for the current Version.
  //   6. When the LOW threads are free, the census job applies the
  //      CompactFiles() delta and the census becomes ready.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.num_levels = 3;
  options.level_compaction_dynamic_level_bytes = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();

  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  std::vector<test::SleepingBackgroundTask> sleeping_tasks(low_threads);
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                   Env::Priority::LOW);
    task.WaitUntilSleeping();
  }
  auto wake = Defer([&sleeping_tasks] {
    for (test::SleepingBackgroundTask& task : sleeping_tasks) {
      task.WakeUp();
      task.WaitUntilDone();
    }
  });
  std::mutex mutex;
  std::condition_variable cv;
  bool apply_waiting = false;
  bool release_apply = false;
  int applies_done = 0;
  std::atomic<int> apply_calls{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusDeltas:Start", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        apply_waiting = true;
        cv.notify_all();
        EXPECT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                                [&] { return release_apply; }));
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusDeltas:ApplyStatus",
      [&](void*) { apply_calls.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusAfterInstall:Done", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        ++applies_done;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      release_apply = true;
      cv.notify_all();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return apply_waiting; }));
  }
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  std::vector<std::string> input_files;
  for (const SstFileMetaData& file : metadata.levels[0].files) {
    input_files.push_back(file.name);
  }
  ASSERT_EQ(input_files.size(), 2U);
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), input_files,
                              /*output_level=*/1));
  {
    std::unique_lock<std::mutex> lock(mutex);
    release_apply = true;
    cv.notify_all();
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return applies_done >= 1; }));
  }
  EXPECT_EQ(apply_calls.load(), 1);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    task.WakeUp();
    task.WaitUntilDone();
  }
  sleeping_tasks.clear();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_EQ(Get("b"), "blob_b");
}

TEST_F(DBBlobBasicTest, CensusInlineFailureStopsLaterInlineApplies) {
  // Every LOW-pool thread is busy, so only flush threads apply census deltas.
  //   1. The first flush's apply fails (the test injects Corruption after the
  //      delta is applied). The thread stores the failure in
  //      BlobReferenceCensusBuildContext::failure.
  //   2. The second flush's apply sees the stored failure and applies nothing,
  //      so the failed delta is not applied again and the census stays not
  //      ready.
  //   3. When the LOW threads are free, the census job fails the build with the
  //      stored failure and builds the census again.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();

  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  std::vector<test::SleepingBackgroundTask> sleeping_tasks(low_threads);
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                   Env::Priority::LOW);
    task.WaitUntilSleeping();
  }
  auto wake = Defer([&sleeping_tasks] {
    for (test::SleepingBackgroundTask& task : sleeping_tasks) {
      task.WakeUp();
      task.WaitUntilDone();
    }
  });
  std::mutex mutex;
  std::condition_variable cv;
  int applies_done = 0;
  std::atomic<int> apply_calls{0};
  std::atomic<int> new_builds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusDeltas:ApplyStatus",
      [&](void* argument) {
        if (apply_calls.fetch_add(1) == 0) {
          *static_cast<Status*>(argument) = Status::Corruption("injected");
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusAfterInstall:Done", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        ++applies_done;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:NewBuildReady",
      [&](void*) { new_builds.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay",
      [](void* argument) { *static_cast<uint64_t*>(argument) = 0; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const auto wait_for_applies = [&](int count) {
    std::unique_lock<std::mutex> lock(mutex);
    return cv.wait_for(lock, kCensusTestWaitTimeout,
                       [&] { return applies_done >= count; });
  };
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(wait_for_applies(1));
  ASSERT_OK(Put("c", "blob_c"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(wait_for_applies(2));
  EXPECT_EQ(apply_calls.load(), 1);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    task.WakeUp();
    task.WaitUntilDone();
  }
  sleeping_tasks.clear();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_GE(new_builds.load(), 1);
  ASSERT_EQ(Get("c"), "blob_c");
}

TEST_F(DBBlobBasicTest, CensusJobFailureStopsInlineApplyBeforeFailBuild) {
  // A census job run that fails releases worker_run_mutex() before it calls
  // FailBuild(). The failed delta is still queued in the build context. A
  // flush that ends in between must apply nothing:
  //   1. An indirect blob GC job pauses the worker, so the first flush's apply
  //      step gets TryAgain and leaves its delta queued.
  //   2. The GC job ends. The census job applies the delta in its catch-up,
  //      and the test injects a failure there. The run stops after it releases
  //      the run lock and before FailBuild().
  //   3. A second flush ends in that window. Its apply step sees the stored
  //      failure and applies nothing.
  //   4. The run goes on, fails the build, and the census is built again.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  uint64_t gc_token = 0;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    ASSERT_OK(
        census->BeginGcJob(cfd->current()->GetVersionNumber(), &gc_token));
  }
  std::mutex mutex;
  std::condition_variable cv;
  int applies_done = 0;
  std::atomic<bool> inject{false};
  std::atomic<bool> injected{false};
  std::atomic<int> inline_applies{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:CatchUpApplyStatus",
      [&](void* argument) {
        Status* const status = static_cast<Status*>(argument);
        if (status->ok() && inject.load() && !injected.exchange(true)) {
          *status = Status::Corruption("injected");
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusDeltas:ApplyStatus",
      [&](void*) { inline_applies.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusAfterInstall:Done", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        ++applies_done;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay",
      [](void* argument) { *static_cast<uint64_t*>(argument) = 0; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkBlobReferenceCensus:FailedRunReady",
        "DBBlobBasicTest::JobRunFailed"},
       {"DBBlobBasicTest::SecondFlushApplied",
        "DBImpl::BGWorkBlobReferenceCensus:FailedRunWait"}});
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // If an assertion below returns early, still let the blocked census run go
  // on, so that the DB can close.
  bool released = false;
  auto release_run = Defer([&released] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::SecondFlushApplied");
    }
  });
  const auto wait_for_applies = [&](int count) {
    std::unique_lock<std::mutex> lock(mutex);
    return cv.wait_for(lock, kCensusTestWaitTimeout,
                       [&] { return applies_done >= count; });
  };
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(wait_for_applies(1));
  inject.store(true);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    census->EndGcJob(gc_token);
  }
  // The periodic task runs the census job again (the GC pause put it in the
  // retry list).
  TEST_SYNC_POINT("DBBlobBasicTest::JobRunFailed");
  EXPECT_TRUE(injected.load());
  const int inline_applies_before = inline_applies.load();
  ASSERT_OK(Put("c", "blob_c"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(wait_for_applies(2));
  EXPECT_EQ(inline_applies.load(), inline_applies_before);
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
  }
  released = true;
  TEST_SYNC_POINT("DBBlobBasicTest::SecondFlushApplied");
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_EQ(Get("c"), "blob_c");
}

TEST_F(DBBlobBasicTest, CensusApplyAfterInstallVisitsOnlyJobColumnFamilies) {
  // Every LOW-pool thread is busy, so the census job does not run. An indirect
  // blob GC job on column family "one" keeps its census paused, so a flush of
  // "one" leaves it queued for the census job. A later flush of the default
  // column family then visits only the default column family in its apply step,
  // not "one".
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  ASSERT_OK(Put(0, "a", "blob_a"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Put(1, "a", "blob_a"));
  ASSERT_OK(Flush(1));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const one =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles_[1])->cfd();
  BlobReferenceCensus* const one_census = one->blob_reference_census();
  uint64_t gc_token = 0;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    ASSERT_OK(
        one_census->BeginGcJob(one->current()->GetVersionNumber(), &gc_token));
  }

  const int low_threads = env_->GetBackgroundThreads(Env::Priority::LOW);
  std::vector<test::SleepingBackgroundTask> sleeping_tasks(low_threads);
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &task,
                   Env::Priority::LOW);
    task.WaitUntilSleeping();
  }
  auto wake = Defer([&sleeping_tasks] {
    for (test::SleepingBackgroundTask& task : sleeping_tasks) {
      task.WakeUp();
      task.WaitUntilDone();
    }
  });
  std::mutex mutex;
  std::condition_variable cv;
  int applies_done = 0;
  std::vector<uint32_t> visited;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusDeltas:Start", [&](void* argument) {
        std::lock_guard<std::mutex> lock(mutex);
        visited.push_back(static_cast<ColumnFamilyData*>(argument)->GetID());
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ApplyBlobReferenceCensusAfterInstall:Done", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        ++applies_done;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const auto wait_for_applies = [&](int count) {
    std::unique_lock<std::mutex> lock(mutex);
    return cv.wait_for(lock, kCensusTestWaitTimeout,
                       [&] { return applies_done >= count; });
  };
  ASSERT_OK(Put(1, "b", "blob_b"));
  ASSERT_OK(Flush(1));
  ASSERT_TRUE(wait_for_applies(1));
  {
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(visited, std::vector<uint32_t>{one->GetID()});
    visited.clear();
  }
  ASSERT_OK(Put(0, "b", "blob_b"));
  ASSERT_OK(Flush(0));
  ASSERT_TRUE(wait_for_applies(2));
  {
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(visited, std::vector<uint32_t>{0});
  }
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(one_census->IsReady(one->current()->GetVersionNumber()));
    one_census->EndGcJob(gc_token);
  }
  for (test::SleepingBackgroundTask& task : sleeping_tasks) {
    task.WakeUp();
    task.WaitUntilDone();
  }
  sleeping_tasks.clear();
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(Get(1, "b"), "blob_b");
}

TEST_F(DBBlobBasicTest, CensusApplyAfterInstallWaitsForGcSnapshot) {
  // A registered indirect blob GC job pauses the worker until it copies its
  // snapshot. The flush thread's apply step then gets TryAgain and leaves the
  // delta in the build context for the census job, so the census is not ready.
  // After the GC job ends, the census job applies the delta and publishes.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  uint64_t gc_token = 0;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    ASSERT_OK(
        census->BeginGcJob(cfd->current()->GetVersionNumber(), &gc_token));
  }
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
    const std::shared_ptr<BlobReferenceCensusBuildContext> context =
        census->GetBuildContext();
    ASSERT_NE(context, nullptr);
    EXPECT_EQ(context->pending_deltas.size(), 1U);
    census->EndGcJob(gc_token);
  }
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_EQ(Get("b"), "blob_b");
}

TEST_F(DBBlobBasicTest, CensusRestartBuildOverflowBacksOffThenFinishes) {
  // The change log limit is lowered to 1 byte (restart limit 4 bytes), so every
  // queued delta after the first overflows it.
  //   1. Three flushes while the test holds the worker run lock: the census
  //      cursor overflows, and the census job restarts the build with the
  //      restart limit.
  //   2. The restarted build stops right after its build cursor opened. Three
  //      more flushes overflow its restart limit. The build fails, the job
  //      bumps BLOB_DB_CENSUS_RESTART_OVERFLOW_COUNT, and it retries after a
  //      backoff (the test sets the backoff to 0).
  //   3. The test stops lowering the limit. The retried build, which still has
  //      the restart limit, publishes.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();

  // The callbacks run on background threads and share this state. It lives
  // on the heap, so it stays valid until the last callback returns.
  struct State {
    std::atomic<bool> tiny_limit{false};
    std::atomic<int> backoffs{0};
  };
  auto state = std::make_shared<State>();
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("BlobReferenceCensus::AppendChange:Limit",
                          [state](void* arg) {
                            if (state->tiny_limit.load()) {
                              *static_cast<size_t*>(arg) = 1;
                            }
                          });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay",
                          [state](void* arg) {
                            state->backoffs.fetch_add(1);
                            *static_cast<uint64_t*>(arg) = 0;
                          });
  // The first new build after EnableProcessing() is the restarted build: it
  // waits after its build cursor opened until the test has made its flushes.
  sync_point->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
        "DBBlobBasicTest::RestartBuildStopped"},
       {"DBBlobBasicTest::RestartFlushesDone",
        "DBImpl::BuildBlobReferenceCensus:NewBuildWait"}});
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });

  // Step 1.
  state->tiny_limit.store(true);
  {
    std::lock_guard<std::mutex> run_lock(census->worker_run_mutex());
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(Put("k" + std::to_string(i), "blob_k"));
      ASSERT_OK(Flush());
    }
  }
  // Step 2.
  TEST_SYNC_POINT("DBBlobBasicTest::RestartBuildStopped");
  ASSERT_EQ(census->overflow_restart_count(), 1U);
  for (int i = 3; i < 6; ++i) {
    ASSERT_OK(Put("k" + std::to_string(i), "blob_k"));
    ASSERT_OK(Flush());
  }
  state->tiny_limit.store(false);
  TEST_SYNC_POINT("DBBlobBasicTest::RestartFlushesDone");
  // Step 3.
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(
      options.statistics->getTickerCount(BLOB_DB_CENSUS_RESTART_OVERFLOW_COUNT),
      1U);
  EXPECT_GE(state->backoffs.load(), 1);
  EXPECT_EQ(census->overflow_restart_count(), 1U);
  ASSERT_EQ(Get("k5"), "blob_k");
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusRebuildsAfterFileDeletion) {
  // DeleteFilesInRange removes SSTs without passing their summaries, so the
  // census is rebuilt and then matches the Version.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(/*level=*/1));
  ASSERT_OK(Put("m", "blob_m"));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(CompactEachL0FileTo(/*level=*/1));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  CensusEventCounter counter;
  counter.Start();
  const Slice begin("a");
  const Slice end("b");
  ASSERT_OK(
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(counter.rebuilds.load(), 1);
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_EQ(Get("m"), "blob_m");
}

TEST_F(DBBlobBasicTest, CensusScanKeepsReadSstWhileGcJobPauses) {
  // An indirect blob GC job registers while the census is ready. Then
  // DeleteFilesInRange starts a rebuild before the job copies its snapshot, so
  // the job still pauses the worker during the rebuild's scan of the SSTs:
  //   1. The scan reads the first SST. A flush then queues a delta.
  //   2. The catch-up after the read gets TryAgain. The scan keeps the summary
  //      it read as a seed and stops; the build is incomplete.
  //   3. After the GC job ends, the census job runs again. The scan adds the
  //      SST from the seed without reading it again.
  // So every SST is read once, and the census then matches the Version.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 16 << 10;
  DestroyAndReopen(options);
  for (int i = 0; i < 8000; ++i) {
    ASSERT_OK(Put(Key(i), std::string(100, 'v')));
  }
  ASSERT_OK(Flush());
  // Compact into several exact SSTs at L1.
  CompactRangeOptions compact_options;
  compact_options.change_level = true;
  compact_options.target_level = 1;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_GE(NumTableFilesAtLevel(1), 3);
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobReferenceCensus* const census = cfd->blob_reference_census();
  std::string first_smallest;
  std::string first_largest;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    const FileMetaData* const first =
        cfd->current()->storage_info()->LevelFiles(1).front();
    first_smallest = first->smallest.user_key().ToString();
    first_largest = first->largest.user_key().ToString();
  }
  uint64_t gc_token = 0;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    ASSERT_OK(
        census->BeginGcJob(cfd->current()->GetVersionNumber(), &gc_token));
  }
  std::atomic<int> sst_reads{0};
  std::atomic<int> sst_adds{0};
  std::mutex mutex;
  std::condition_variable cv;
  int job_runs_done = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        ++job_runs_done;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:ReadSst",
      [&](void*) { sst_reads.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:AfterReadFile",
      [&](void*) { sst_adds.fetch_add(1); });
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:ReadSst",
        "DBBlobBasicTest::FirstSstRead"},
       {"DBBlobBasicTest::FlushQueued",
        "DBImpl::BuildBlobReferenceCensus:AfterReadFile"}});
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // If an assertion below returns early, still let the blocked census run go
  // on, so that the DB can close.
  bool flush_queued = false;
  auto release_run = Defer([&flush_queued] {
    if (!flush_queued) {
      TEST_SYNC_POINT("DBBlobBasicTest::FlushQueued");
    }
  });
  const Slice begin(first_smallest);
  const Slice end(first_largest);
  ASSERT_OK(
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end));
  const int starting_ssts = NumTableFilesAtLevel(1);
  TEST_SYNC_POINT("DBBlobBasicTest::FirstSstRead");
  ASSERT_OK(Put("z", "blob_z"));
  ASSERT_OK(Flush());
  int runs_before = 0;
  {
    std::lock_guard<std::mutex> lock(mutex);
    runs_before = job_runs_done;
  }
  flush_queued = true;
  TEST_SYNC_POINT("DBBlobBasicTest::FlushQueued");
  // The blocked run gets TryAgain after the read and ends. Later runs only get
  // TryAgain until the GC job ends, so the test ends it now.
  bool run_ended = false;
  {
    std::unique_lock<std::mutex> lock(mutex);
    run_ended = cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return job_runs_done > runs_before; });
  }
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    EXPECT_FALSE(census->IsReady(cfd->current()->GetVersionNumber()));
    census->EndGcJob(gc_token);
  }
  ASSERT_TRUE(run_ended);
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(sst_reads.load(), starting_ssts);
  // The first SST passes AfterReadFile twice: once after its read, and once
  // when the scan adds it from the seed.
  EXPECT_EQ(sst_adds.load(), starting_ssts + 1);
  ASSERT_EQ(Get("z"), "blob_z");
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusOverflowRestartsBuildOnce) {
  // The test sets the change log limit to 1 byte. While the initial build
  // waits, flush installs overflow its change log. The build restarts once with
  // no limit and then completes, instead of restarting after every overflow.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env->SetBackgroundThreads(2, Env::Priority::LOW);
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  // Write an exact SST, so the census build at reopen has a file to read and
  // waits before reading it.
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  Close();

  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("BlobReferenceCensus::AppendChange:Limit",
                          [](void* arg) { *static_cast<size_t*>(arg) = 1; });
  // Make the flushes exact with the test hook (see
  // FlushInjectedBlobIndexesWithExactMetadata()), so that each flush adds
  // census changes.
  sync_point->SetCallBack("FlushJob::WriteLevel0Table:TableBuilderOptions",
                          [](void* arg) {
                            static_cast<TableBuilderOptions*>(arg)
                                ->collect_blob_reference_metadata = true;
                          });
  sync_point->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
        "DBBlobBasicTest::OverflowBuildStarted"},
       {"DBBlobBasicTest::FlushedDuringBuild",
        "DBImpl::BuildBlobReferenceCensus:BeforeReadFile"}});
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    sync_point->ClearTrace();
  });
  Reopen(options);
  // Flush only after the build has started. A build that starts later begins
  // with the flushed SSTs, and its change log does not overflow.
  TEST_SYNC_POINT("DBBlobBasicTest::OverflowBuildStarted");
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("k" + std::to_string(i), "blob_value"));
    ASSERT_OK(Flush());
  }
  TEST_SYNC_POINT("DBBlobBasicTest::FlushedDuringBuild");
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  EXPECT_EQ(cfd->blob_reference_census()->overflow_restart_count(), 1U);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusOverflowAtPublishRestartsBuild) {
  // The change log can overflow after the last catch-up of a build, while the
  // census job is about to publish. The publish then finds the overflow. It
  // must restart the build as for an overflow that a slice finds, not fail it
  // like other errors. The test sets the change log limit to 1 byte. While the
  // census job waits just before its publish, two flushes install: the first
  // fills the change log, and the second overflows it.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  Close();

  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("BlobReferenceCensus::AppendChange:Limit",
                          [](void* arg) { *static_cast<size_t*>(arg) = 1; });
  // A failed build retries at once, so a run without the fix ends quickly.
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay",
                          [](void* arg) { *static_cast<uint64_t*>(arg) = 0; });
  sync_point->LoadDependency(
      {{"DBImpl::PublishBlobReferenceCensusWorker:BeforeLockReady",
        "DBBlobBasicTest::CensusAtPublish"},
       {"DBBlobBasicTest::FlushedBeforePublish",
        "DBImpl::PublishBlobReferenceCensusWorker:BeforeLockWait"}});
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    sync_point->ClearTrace();
  });
  Reopen(options);
  TEST_SYNC_POINT("DBBlobBasicTest::CensusAtPublish");
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Put("k" + std::to_string(i), "blob_value"));
    ASSERT_OK(Flush());
  }
  TEST_SYNC_POINT("DBBlobBasicTest::FlushedBeforePublish");
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  EXPECT_EQ(cfd->blob_reference_census()->overflow_restart_count(), 1U);
}

TEST_F(DBBlobBasicTest, ResumeDoesNotWaitForWholeCensusBuild) {
  // DB::Resume() and automatic recovery wait for background work to end. The
  // census job reads at most kMaxFilesPerSlice (16) SSTs per run and then
  // schedules itself again.
  // A recovery must wait for at most the running census run, not for the
  // whole build, so the background error does not stay set during the build.
  // With 64 SSTs, the build needs at least 4 runs.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.max_open_files = -1;
  DestroyAndReopen(options);
  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  Close();
  std::atomic<int> runs_done{0};
  std::atomic<int> runs_at_start{-1};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  // The first census run waits until Resume() starts to wait, so the build
  // has all of its runs still to do.
  sync_point->LoadDependency(
      {{"DBImpl::ResumeImpl:BeforeWaitForBackgroundWork",
        "DBImpl::BGWorkBlobReferenceCensus:BeforeBuildWait"}});
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done",
                          [&](void*) { runs_done.fetch_add(1); });
  sync_point->SetCallBack("DBImpl::ResumeImpl:Start", [&](void*) {
    runs_at_start.store(runs_done.load());
  });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    sync_point->ClearTrace();
  });
  // With automatic recovery off, a retryable flush error is a hard error that
  // stops writes until DB::Resume().
  options.max_bgerror_resume_count = 0;
  Reopen(options);
  IOStatus error = IOStatus::IOError("injected");
  error.SetRetryable(true);
  dbfull()->TEST_SetBGError(error, BackgroundErrorReason::kFlush);
  ASSERT_NOK(Put("after", "error"));
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(Put("after", "resume"));
  // Resume() waited for at most the census run that was already running.
  EXPECT_LE(runs_at_start.load(), 1);
  // The census job starts again after the wait and finishes the build.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  EXPECT_GT(runs_done.load(), runs_at_start.load());
  std::map<std::string, std::string> stats;
  ASSERT_TRUE(
      db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &stats));
  EXPECT_EQ(stats["census-state"], "ready");
}

TEST_F(DBBlobBasicTest, OptionOnWithoutColumnFamilyFenceReportsNoCensus) {
  // The default column family flushes, so it sets the DB-global format fence
  // and its own fence. Column family "b" has enable_blob_indirection on but
  // never flushes, so it has no fence of its own. Its first install after the
  // DB-global fence creates a census object, but the census job builds only
  // fenced column families. So "b" must report census-state "none" and an
  // unready time of 0, not a census that builds forever.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"b"}, options);
  ASSERT_OK(Put(0, "key", "value"));
  ASSERT_OK(Flush(0));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const cfd_b =
      static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  dbfull()->TEST_LockMutex();
  const bool b_fenced =
      cfd_b->current()->storage_info()->HasBlobIndirectionFormat();
  const bool b_has_census = cfd_b->blob_reference_census() != nullptr;
  dbfull()->TEST_UnlockMutex();
  ASSERT_FALSE(b_fenced);
  ASSERT_TRUE(b_has_census);
  std::map<std::string, std::string> stats0;
  std::map<std::string, std::string> stats1;
  ASSERT_TRUE(db_->GetMapProperty(
      handles_[0], DB::Properties::kIndirectBlobGcStats, &stats0));
  ASSERT_TRUE(db_->GetMapProperty(
      handles_[1], DB::Properties::kIndirectBlobGcStats, &stats1));
  EXPECT_EQ(stats0["census-state"], "ready");
  EXPECT_EQ(stats1["census-state"], "none");
  EXPECT_EQ(stats1["census-unready-micros"], "0");
  uint64_t unready = 1;
  ASSERT_TRUE(db_->GetIntProperty(
      handles_[1], DB::Properties::kBlobReferenceCensusUnreadyMicros,
      &unready));
  EXPECT_EQ(unready, 0U);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusSelfCheckRunsAfterPublish) {
  // After a publish, debug builds can compare the census with a census built
  // from the SSTs of the Version (DBImpl::CheckBlobReferenceCensus()). This
  // test forces the check after every publish. The check must pass after
  // flushes, a partial compaction and a full compaction.
  std::atomic<int> checks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CheckBlobReferenceCensus:Force", [&](void* arg) {
        *static_cast<bool*>(arg) = true;
        ++checks;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("a", "blob_a" + std::to_string(i)));
    ASSERT_OK(Put("k" + std::to_string(i), "blob_value"));
    ASSERT_OK(Flush());
    dbfull()->TEST_WaitForBlobReferenceCensus();
  }
  MoveFilesToLevel(/*level=*/1);
  ASSERT_OK(Put("z", "blob_z"));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_GT(checks.load(), 0);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusFullCompactionInstallsByDelta) {
  // A full compaction (every SST is an input) reads the summaries of its inputs
  // at job start, like any compaction. Its install applies a census delta: the
  // census is not rebuilt and reads no SST.
  std::shared_ptr<
      TargetCacheChargeTrackingCache<CacheEntryRole::kBlobReferenceCensus>>
      cache;
  Options options = CensusChargeTrackingOptions(&cache);
  DestroyAndReopen(options);
  // Every SST covers the whole key range, so the compaction is not a series
  // of trivial moves. A first compaction writes exact SSTs below L0, so the
  // full compaction below has exact inputs even when flushes write coarse
  // SSTs.
  for (int i = 0; i < 6; ++i) {
    ASSERT_OK(Put("key0", "blob_value" + std::to_string(i)));
    ASSERT_OK(Put("key3", "blob_value" + std::to_string(i)));
    ASSERT_OK(Put("key" + std::to_string(i), "blob_value" + std::to_string(i)));
    ASSERT_OK(Flush());
    if (i == 3) {
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    }
  }
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  const size_t exact_inputs = CountExactSsts();
  ASSERT_GT(exact_inputs, 0U);
  std::atomic<int> input_reads{0};
  std::atomic<int> removals_without_groups{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:CensusRemovalWithoutGroups",
      [&](void*) { ++removals_without_groups; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::ReadInputBlobReferenceSummaries:Status", [&](void* arg) {
        ASSERT_OK(*static_cast<Status*>(arg));
        ++input_reads;
      });
  CensusEventCounter counter;
  counter.Start();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  // The job reads the summary of each exact input once.
  EXPECT_EQ(static_cast<size_t>(input_reads.load()), exact_inputs);
  EXPECT_EQ(removals_without_groups.load(), 0);
  EXPECT_EQ(counter.rebuilds.load(), 0);
  EXPECT_EQ(counter.reads.load(), 0);
  ASSERT_EQ(Get("key0"), "blob_value5");
  ASSERT_EQ(Get("key1"), "blob_value1");
  ASSERT_EQ(Get("key3"), "blob_value5");
  ASSERT_EQ(Get("key4"), "blob_value4");
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusFullCompactionWithConcurrentFlush) {
  // A flush installs an SST while a full compaction runs. The compaction read
  // the summaries of its inputs at job start, so its install applies a census
  // delta, and the census is not rebuilt.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  // Make an exact SST in L1 and a coarse flushed SST in L0 that overlaps it.
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("key0", "blob_value" + std::to_string(i)));
    ASSERT_OK(Put("key3", "blob_value" + std::to_string(i)));
    ASSERT_OK(Flush());
    if (i == 1) {
      ASSERT_OK(BuildExactSstAtLevel1());
    }
  }
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  ASSERT_GT(CountExactSsts(), 0U);
  std::atomic<int> removals_without_groups{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:CensusRemovalWithoutGroups",
      [&](void*) { ++removals_without_groups; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"CompactionJob::Run():Start",
        "BlobReferenceCensusFullCompactionWithConcurrentFlush:Flush"},
       {"BlobReferenceCensusFullCompactionWithConcurrentFlush:Flushed",
        "CompactionJob::Run():End"}});
  CensusEventCounter counter;
  counter.Start();
  port::Thread compaction([this]() {
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  });
  TEST_SYNC_POINT("BlobReferenceCensusFullCompactionWithConcurrentFlush:Flush");
  ASSERT_OK(Put("key5", "blob_flushed"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT(
      "BlobReferenceCensusFullCompactionWithConcurrentFlush:Flushed");
  compaction.join();
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_NO_FATAL_FAILURE(ExpectCensusMatchesVersion());
  EXPECT_EQ(counter.rebuilds.load(), 0);
  EXPECT_EQ(removals_without_groups.load(), 0);
  ASSERT_EQ(Get("key0"), "blob_value2");
  ASSERT_EQ(Get("key3"), "blob_value2");
  ASSERT_EQ(Get("key5"), "blob_flushed");
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesWithMmapReadsMatchMultiRead) {
  // With mmap reads, the reference data blocks are read one at a time through
  // the normal block read path instead of MultiRead (see
  // ReadBlobReferenceDataBlocks()). Both paths must give the same references.
  // The SST has many groups over many blocks, so a read of the wrong block
  // changes the references of some group. The reader uses the DB's file
  // options, so with mmap reads the blocks are read through the mapping.
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("mmap reads are not supported with encryption");
    return;
  }
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  ASSERT_NO_FATAL_FAILURE(WriteManyGroupSstForTest(options));

  int multi_reads = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::ReadBlobReferenceDataBlocks:MultiRead",
      [&](void*) { ++multi_reads; });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // Reads every group of the only SST, with the DB opened by `open_options`.
  const auto read_all = [&](const Options& open_options,
                            std::vector<std::vector<BlobReference>>* outputs) {
    Reopen(open_options);
    ColumnFamilyData* cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const FileMetaData* const sst = OnlySstForTest(cfd);
    ASSERT_NE(sst, nullptr);
    const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
    ASSERT_GT(index.groups.size(), 1U);
    ASSERT_GT(index.blocks.size(), 1U);
    outputs->assign(index.groups.size(), {});
    std::vector<BlobReferenceGroupRead> requests(index.groups.size());
    for (size_t i = 0; i < index.groups.size(); ++i) {
      requests[i].group = &index.groups[i].group;
      requests[i].output = &(*outputs)[i];
      (*outputs)[i].reserve(
          static_cast<size_t>(index.groups[i].group.reference_count));
    }
    const FileOptions file_options(dbfull()->GetDBOptions());
    ASSERT_EQ(file_options.use_mmap_reads, open_options.allow_mmap_reads);
    ASSERT_OK(ReadBlobReferencesForTest(cfd, *sst, &requests, file_options));
    for (const BlobReferenceGroupRead& request : requests) {
      EXPECT_OK(request.status);
    }
  };
  Options mmap_options = options;
  mmap_options.allow_mmap_reads = true;
  std::vector<std::vector<BlobReference>> mmap_outputs;
  ASSERT_NO_FATAL_FAILURE(read_all(mmap_options, &mmap_outputs));
  EXPECT_EQ(multi_reads, 0);
  std::vector<std::vector<BlobReference>> multi_read_outputs;
  ASSERT_NO_FATAL_FAILURE(read_all(options, &multi_read_outputs));
  EXPECT_GT(multi_reads, 0);
  ASSERT_EQ(mmap_outputs.size(), multi_read_outputs.size());
  for (size_t g = 0; g < mmap_outputs.size(); ++g) {
    ASSERT_EQ(mmap_outputs[g].size(), multi_read_outputs[g].size()) << g;
    ASSERT_FALSE(mmap_outputs[g].empty()) << g;
    for (size_t r = 0; r < mmap_outputs[g].size(); ++r) {
      const BlobReference& a = mmap_outputs[g][r];
      const BlobReference& b = multi_read_outputs[g][r];
      EXPECT_EQ(a.generation_file_number, b.generation_file_number);
      EXPECT_EQ(a.origin_file_number, b.origin_file_number);
      EXPECT_EQ(a.original_value_offset, b.original_value_offset);
      EXPECT_EQ(a.stored_value_size, b.stored_value_size);
    }
  }
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesFailureKeepsEarlierOutput) {
  // Indirect blob GC reads every SST of one input into one output, one call per
  // SST. When the read of a later SST fails on the first block of its group,
  // the references that the earlier call appended stay in the output.
  if (encrypted_env_) {
    // test::CorruptFile() rewrites the whole SST. The encrypted env gives the
    // new file a new random encryption prefix, but the open table reader keeps
    // the old one. That reader then decrypts the whole file to garbage, so the
    // read does not see just one flipped bit.
    ROCKSDB_GTEST_BYPASS("Test corrupts an SST that has an open reader");
    return;
  }
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  // Flush output is always coarse, so the test hook makes these flushes exact.
  ASSERT_OK(Put("a", "value_a"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ASSERT_OK(Put("b", "value_b"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const std::vector<FileMetaData*>& files =
      cfd->current()->storage_info()->LevelFiles(0);
  ASSERT_EQ(files.size(), 2U);
  const FileMetaData& first = *files[0];
  const FileMetaData& second = *files[1];
  const BlobReferenceIndex first_index = ReadBlobReferenceIndexForTest(first);
  const BlobReferenceIndex second_index = ReadBlobReferenceIndexForTest(second);
  ASSERT_EQ(first_index.groups.size(), 1U);
  ASSERT_EQ(second_index.groups.size(), 1U);
  const BlobReferenceGroup first_group = first_index.groups[0].group;
  const BlobReferenceGroup second_group = second_index.groups[0].group;

  std::vector<BlobReference> output;
  output.reserve(static_cast<size_t>(first_group.reference_count +
                                     second_group.reference_count));
  const auto read = [&](const FileMetaData& file,
                        const BlobReferenceGroup& group, Status* status) {
    std::vector<BlobReferenceGroupRead> requests(1);
    requests[0].group = &group;
    requests[0].output = &output;
    ASSERT_OK(ReadBlobReferencesForTest(cfd, file, &requests));
    *status = requests[0].status;
  };
  Status status;
  read(first, first_group, &status);
  ASSERT_OK(status);
  ASSERT_EQ(output.size(), first_group.reference_count);

  // A flipped bit in the first (and only) reference data block of the second
  // SST makes its read fail before it appends anything.
  ASSERT_OK(
      test::CorruptFile(env_, MakeTableFileName(dbname_, second.fd.GetNumber()),
                        static_cast<int>(second_index.blocks[0].offset() + 1),
                        /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));
  read(second, second_group, &status);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_EQ(output.size(), first_group.reference_count);
  ASSERT_EQ(output[0].generation_file_number,
            first_group.generation_file_number);
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesMultiReadErrorFailsRequests) {
  // A read error that is not corruption (here an injected I/O error) fails the
  // whole MultiRead of the reference data blocks. The call returns the error,
  // and the request gets it too. In a build with ASSERT_STATUS_CHECKED, this
  // also checks that no read request status is left unchecked.
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(env_));
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.env = fault_env.get();
  DestroyAndReopen(options);
  // Close the DB before fault_env goes away, also when an assert fails.
  const Defer close_db([this]() { Close(); });
  ASSERT_OK(Put("a", "value_a"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 1U);
  const BlobReferenceGroup group = index.groups[0].group;

  std::vector<BlobReference> output;
  output.reserve(static_cast<size_t>(group.reference_count));
  std::vector<BlobReferenceGroupRead> requests(1);
  requests[0].group = &group;
  requests[0].output = &output;
  // The index is already read when this sync point runs. Only the data block
  // read fails.
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::ReadBlobReferenceDataBlocks:MultiRead",
      [&](void* /*arg*/) {
        fault_env->SetFilesystemActive(false,
                                       Status::IOError("injected MultiRead"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status status = ReadBlobReferencesForTest(cfd, *sst, &requests);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_env->SetFilesystemActive(true);
  ASSERT_TRUE(status.IsIOError()) << status.ToString();
  ASSERT_TRUE(requests[0].status.IsIOError()) << requests[0].status.ToString();
  ASSERT_TRUE(output.empty());
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesResetsFoundTotals) {
  // A request object can be read again, for example for the next SST. Each
  // read sets its found totals to this SST's totals: a whole-generation read
  // does not add to the totals of an earlier read, and a group that is absent
  // gets totals of 0.
  Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "value_a"));
  ASSERT_OK(Put("b", "value_b"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 1U);
  const BlobReferenceGroup group = index.groups[0].group;
  ASSERT_EQ(group.reference_count, 2U);

  std::vector<BlobReference> output;
  output.reserve(2 * static_cast<size_t>(group.reference_count));
  std::vector<BlobReferenceGroupRead> requests(1);
  requests[0].group = &group;
  requests[0].whole_generation = true;
  requests[0].output = &output;
  for (int read = 0; read < 2; ++read) {
    SCOPED_TRACE(read);
    ASSERT_OK(ReadBlobReferencesForTest(cfd, *sst, &requests));
    ASSERT_OK(requests[0].status);
    EXPECT_EQ(requests[0].found_reference_count, group.reference_count);
    EXPECT_EQ(requests[0].found_stored_value_bytes, group.stored_value_bytes);
    EXPECT_EQ(requests[0].found_record_bytes, group.record_bytes);
  }

  // Example: a generation number that this SST has no references for (the
  // real one + 1000).
  BlobReferenceGroup absent = group;
  absent.generation_file_number += 1000;
  absent.origin_file_number += 1000;
  requests[0].group = &absent;
  ASSERT_OK(ReadBlobReferencesForTest(cfd, *sst, &requests));
  ASSERT_TRUE(requests[0].status.IsNotFound()) << requests[0].status.ToString();
  EXPECT_EQ(requests[0].found_reference_count, 0U);
  EXPECT_EQ(requests[0].found_stored_value_bytes, 0U);
  EXPECT_EQ(requests[0].found_record_bytes, 0U);
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesWholeGenerationIntoLiveSet) {
  // Indirect blob GC reads all references of one generation number from an
  // SST with one whole-generation request, into the input's live set (a
  // sink). Example: three keys in one blob file give one group of three
  // references.
  Options options = IndirectBlobGCOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "value_a"));
  ASSERT_OK(Put("b", "value_bb"));
  ASSERT_OK(Put("c", "value_ccc"));
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 1U);
  const BlobReferenceGroup group = index.groups[0].group;
  ASSERT_EQ(group.reference_count, 3U);

  BlobRelocationLiveSet live_set{
      std::shared_ptr<CacheReservationManager>(),
      /*generation_numbers=*/{group.generation_file_number}};
  // Room for two references only: the read is Aborted and adds nothing.
  ASSERT_OK(live_set.Reserve(2));
  std::vector<BlobReferenceGroupRead> requests(1);
  requests[0].group = &group;
  requests[0].whole_generation = true;
  requests[0].sink = &live_set;
  ASSERT_OK(ReadBlobReferencesForTest(cfd, *sst, &requests));
  ASSERT_TRUE(requests[0].status.IsAborted()) << requests[0].status.ToString();
  EXPECT_EQ(live_set.size(), 0U);

  // With room for all three, the live set gets every reference.
  ASSERT_OK(live_set.Reserve(3));
  ASSERT_OK(ReadBlobReferencesForTest(cfd, *sst, &requests));
  ASSERT_OK(requests[0].status);
  EXPECT_EQ(requests[0].found_reference_count, 3U);
  ASSERT_OK(live_set.Finalize());
  ASSERT_EQ(live_set.references().size(), 3U);
  EXPECT_EQ(live_set.live_stored_value_bytes(), group.stored_value_bytes);
  EXPECT_EQ(live_set.live_record_bytes(), group.record_bytes);
  ASSERT_EQ(live_set.origin_runs().size(), 1U);
  EXPECT_EQ(live_set.origin_runs()[0].origin_file_number,
            group.generation_file_number);
}

TEST_F(DBBlobBasicTest, ReadBlobReferencesBatchReadsEachBlockOnce) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  ASSERT_NO_FATAL_FAILURE(WriteManyGroupSstForTest(options));

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const FileMetaData& file = *sst;
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(file);
  std::vector<BlobReferenceGroup> groups;
  for (const BlobReferenceIndexEntry& entry : index.groups) {
    groups.push_back(entry.group);
  }
  bool shared_block = false;
  size_t spanning_group = groups.size();
  for (size_t g = 0; g + 1 < index.groups.size(); ++g) {
    shared_block |=
        index.groups[g].start_block == index.groups[g + 1].start_block;
    if (index.groups[g + 1].start_block >= index.groups[g].start_block + 3) {
      spanning_group = g;
    }
  }
  if (index.blocks.size() >= index.groups.back().start_block + 3) {
    spanning_group = index.groups.size() - 1;
  }
  ASSERT_TRUE(shared_block);
  ASSERT_LT(spanning_group, groups.size());

  // Reads `selected` groups in one batch; each output is reserved first.
  const auto read_batch =
      [&](const std::vector<const BlobReferenceGroup*>& selected,
          std::vector<std::vector<BlobReference>>* outputs,
          std::vector<BlobReferenceGroupRead>* requests) {
        outputs->assign(selected.size(), {});
        requests->assign(selected.size(), {});
        for (size_t i = 0; i < selected.size(); ++i) {
          (*outputs)[i].reserve(
              static_cast<size_t>(selected[i]->reference_count));
          (*requests)[i].group = selected[i];
          (*requests)[i].output = &(*outputs)[i];
        }
        return ReadBlobReferencesForTest(cfd, file, requests);
      };
  std::vector<const BlobReferenceGroup*> all;
  for (const BlobReferenceGroup& group : groups) {
    all.push_back(&group);
  }

  // Count the MultiRead calls, their read requests and their bytes.
  size_t multi_reads = 0;
  size_t read_requests = 0;
  uint64_t bytes_read = 0;
  uint64_t largest_call = 0;
  // A batch budget of the largest on-disk block, so the reads split into
  // several batches.
  uint64_t test_batch_bytes = 0;
  for (const BlockHandle& handle : index.blocks) {
    test_batch_bytes = std::max<uint64_t>(
        test_batch_bytes, BlockBasedTable::BlockSizeWithTrailer(handle));
  }
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::ReadBlobReferenceDataBlocks:BatchBytes",
      [&](void* arg) {
        *static_cast<size_t*>(arg) = static_cast<size_t>(test_batch_bytes);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::ReadBlobReferenceDataBlocks:MultiRead", [&](void* arg) {
        const auto* requests = static_cast<std::vector<FSReadRequest>*>(arg);
        uint64_t call_bytes = 0;
        for (const FSReadRequest& request : *requests) {
          call_bytes += request.len;
        }
        ++multi_reads;
        read_requests += requests->size();
        bytes_read += call_bytes;
        largest_call = std::max(largest_call, call_bytes);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::vector<BlobReference>> batch_outputs;
  std::vector<BlobReferenceGroupRead> requests;
  ASSERT_OK(read_batch(all, &batch_outputs, &requests));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  for (const BlobReferenceGroupRead& request : requests) {
    ASSERT_OK(request.status);
  }
  // Every block is needed and read exactly once. The blocks are adjacent in the
  // file, so each MultiRead call is one coalesced request, and the calls split
  // at the batch budget.
  ASSERT_GT(index.blocks.size(), 2U);
  uint64_t all_block_bytes = 0;
  for (const BlockHandle& handle : index.blocks) {
    all_block_bytes += BlockBasedTable::BlockSizeWithTrailer(handle);
  }
  EXPECT_EQ(bytes_read, all_block_bytes);
  EXPECT_EQ(read_requests, multi_reads);
  EXPECT_LE(largest_call, test_batch_bytes);
  EXPECT_GE(multi_reads,
            (all_block_bytes + test_batch_bytes - 1) / test_batch_bytes);
  EXPECT_GE(multi_reads, 2U);

  // The batch gives the same references as reading each group alone.
  uint64_t total = 0;
  for (size_t g = 0; g < groups.size(); ++g) {
    std::vector<std::vector<BlobReference>> single;
    std::vector<BlobReferenceGroupRead> single_request;
    ASSERT_OK(read_batch({&groups[g]}, &single, &single_request));
    ASSERT_OK(single_request[0].status);
    ASSERT_EQ(single[0].size(), groups[g].reference_count);
    // The read reports the index totals of the group.
    EXPECT_EQ(single_request[0].found_reference_count,
              groups[g].reference_count);
    EXPECT_EQ(single_request[0].found_stored_value_bytes,
              groups[g].stored_value_bytes);
    EXPECT_EQ(single_request[0].found_record_bytes, groups[g].record_bytes);
    ASSERT_EQ(batch_outputs[g].size(), single[0].size());
    for (size_t i = 0; i < single[0].size(); ++i) {
      EXPECT_EQ(batch_outputs[g][i].original_value_offset,
                single[0][i].original_value_offset);
      EXPECT_EQ(batch_outputs[g][i].stored_value_size,
                single[0][i].stored_value_size);
    }
    total += single[0].size();
  }
  EXPECT_EQ(total, 40000U);

  // Unsorted or repeated requests are rejected.
  ASSERT_GE(all.size(), 2U);
  EXPECT_TRUE(read_batch({all[1], all[0]}, &batch_outputs, &requests)
                  .IsInvalidArgument());
  EXPECT_TRUE(read_batch({all[0], all[0]}, &batch_outputs, &requests)
                  .IsInvalidArgument());

  // A group the SST does not have (NotFound), or one larger than its output
  // (Aborted), fails only its own request and leaves its output empty.
  BlobReferenceGroup missing = groups.back();
  missing.generation_file_number += 1000;
  missing.origin_file_number += 1000;
  BlobReferenceGroup too_large = groups[1];
  --too_large.reference_count;
  // Fresh outputs, so each has exactly the reserved capacity.
  std::vector<std::vector<BlobReference>> fresh_outputs;
  ASSERT_OK(read_batch({&groups[0], &too_large, &groups[2], &missing},
                       &fresh_outputs, &requests));
  EXPECT_OK(requests[0].status);
  EXPECT_TRUE(requests[1].status.IsAborted());
  EXPECT_TRUE(fresh_outputs[1].empty());
  EXPECT_OK(requests[2].status);
  EXPECT_TRUE(requests[3].status.IsNotFound());
  EXPECT_TRUE(fresh_outputs[3].empty());

  // A flipped bit in a middle block of the spanning group fails only that
  // group's request. The encrypted env cannot run this part: see the comment
  // in ReadBlobReferencesFailureKeepsEarlierOutput.
  if (encrypted_env_) {
    return;
  }
  const size_t middle_block = index.groups[spanning_group].start_block + 1;
  ASSERT_OK(test::CorruptFile(
      env_, MakeTableFileName(dbname_, file.fd.GetNumber()),
      static_cast<int>(index.blocks[middle_block].offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));
  ASSERT_OK(read_batch(all, &batch_outputs, &requests));
  for (size_t g = 0; g < groups.size(); ++g) {
    if (g == spanning_group) {
      EXPECT_TRUE(requests[g].status.IsCorruption());
      EXPECT_TRUE(batch_outputs[g].empty());
    } else {
      EXPECT_OK(requests[g].status) << g;
      EXPECT_EQ(batch_outputs[g].size(), groups[g].reference_count) << g;
    }
  }
}

namespace {

// Writes `origins` blob files with `per_origin` values of `value_size` bytes
// each, and deletes all but the last `live` values of each file. One full
// compaction then writes every live reference into one SST (the caller sets a
// large target_file_size_base). Fills `origin_numbers` with the blob file
// numbers in file-number order, and `live_keys` with the keys of the live
// values.
void WriteGarbageHeavyOrigins(DBBlobBasicTest* test, DB* db, size_t origins,
                              size_t per_origin, size_t live, size_t value_size,
                              std::vector<uint64_t>* origin_numbers,
                              std::vector<std::string>* live_keys) {
  ColumnFamilyData* cfd = static_cast_with_check<DBImpl>(db)
                              ->GetVersionSet()
                              ->GetColumnFamilySet()
                              ->GetDefault();
  for (size_t o = 0; o < origins; ++o) {
    for (size_t i = 0; i < per_origin; ++i) {
      const std::string key =
          "o" + std::to_string(o) + "-" + DBTestBase::Key(static_cast<int>(i));
      ASSERT_OK(db->Put(WriteOptions(), key,
                        std::string(value_size, static_cast<char>('a' + o))));
      if (i + live >= per_origin) {
        live_keys->push_back(key);
      }
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  for (const auto& blob_file : cfd->current()->storage_info()->GetBlobFiles()) {
    origin_numbers->push_back(blob_file->GetBlobFileNumber());
  }
  for (size_t o = 0; o < origins; ++o) {
    for (size_t i = 0; i + live < per_origin; ++i) {
      ASSERT_OK(
          db->Delete(WriteOptions(), "o" + std::to_string(o) + "-" +
                                         DBTestBase::Key(static_cast<int>(i))));
    }
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(compact_options, nullptr, nullptr));
  (void)test;
}

Options SstMajorGCOptions(Options options) {
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 1 << 30;
  options.create_if_missing = true;
  return options;
}

}  // namespace

TEST_F(DBBlobBasicTest, IndirectBlobGCReadsSharedSstOnce) {
  // Four inputs whose live groups share one SST and one reference block. The
  // job reads that SST once, with all four groups in one batch, and closes its
  // reader before going on.
  Options options = SstMajorGCOptions(GetDefaultOptions());
  DestroyAndReopen(options);
  std::vector<uint64_t> origins;
  std::vector<std::string> live_keys;
  WriteGarbageHeavyOrigins(this, db_.get(), 4, 4, 1, 4096, &origins,
                           &live_keys);
  ASSERT_EQ(origins.size(), 4U);

  std::atomic<size_t> largest_batch{0};
  std::atomic<size_t> open_reader_charge{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:SstBatchRead", [&](void* arg) {
        const auto* report = static_cast<std::pair<size_t, size_t>*>(arg);
        largest_batch.store(std::max(largest_batch.load(), report->first));
        open_reader_charge.fetch_add(report->second);
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  EXPECT_EQ(largest_batch.load(), 4U);
  EXPECT_EQ(open_reader_charge.load(), 0U);
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  for (uint64_t origin : origins) {
    EXPECT_NE(
        cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin),
        kInvalidBlobFileNumber)
        << origin;
  }
  for (size_t i = 0; i < live_keys.size(); ++i) {
    EXPECT_EQ(Get(live_keys[i]), std::string(4096, static_cast<char>('a' + i)));
  }
}

TEST_F(DBBlobBasicTest, IndirectBlobGCCorruptGroupFailsOnlyItsInput) {
  // The first origin's live group spans several reference blocks; a flipped bit
  // in a middle block fails only that input. The other inputs, whose groups are
  // in other blocks of the same SST, are still relocated.
  if (encrypted_env_) {
    // test::CorruptFile() rewrites the whole SST. The encrypted env gives the
    // new file a new random encryption prefix, but the open table reader keeps
    // the old one. That reader then decrypts the whole file to garbage, so GC
    // does not see just one flipped bit.
    ROCKSDB_GTEST_BYPASS("Test corrupts an SST that has an open reader");
    return;
  }
  Options options = SstMajorGCOptions(GetDefaultOptions());
  DestroyAndReopen(options);
  std::vector<uint64_t> origins;
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  for (int o = 0; o < 3; ++o) {
    const int count = o == 0 ? 18000 : 4;
    for (int i = 0; i < count; ++i) {
      // Origin 0 holds many 100-byte values, so its live group spans several
      // reference blocks. Origins 1 and 2 hold four 4 KB values each.
      ASSERT_OK(
          Put("o" + std::to_string(o) + "-" + Key(i),
              std::string(o == 0 ? 100 : 4096, static_cast<char>('a' + o))));
    }
    ASSERT_OK(Flush());
  }
  for (const auto& blob_file : cfd->current()->storage_info()->GetBlobFiles()) {
    origins.push_back(blob_file->GetBlobFileNumber());
  }
  ASSERT_EQ(origins.size(), 3U);
  for (int o = 0; o < 3; ++o) {
    const int dead = o == 0 ? 9000 : 3;
    for (int i = 0; i < dead; ++i) {
      ASSERT_OK(Delete("o" + std::to_string(o) + "-" + Key(i)));
    }
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), 3U);
  ASSERT_EQ(index.groups[0].group.origin_file_number, origins[0]);
  ASSERT_GE(index.groups[1].start_block, index.groups[0].start_block + 2);
  ASSERT_OK(test::CorruptFile(
      env_, MakeTableFileName(dbname_, sst->fd.GetNumber()),
      static_cast<int>(index.blocks[index.groups[0].start_block + 1].offset() +
                       1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  EXPECT_EQ(storage->GetBlobRelocationRouteTarget(origins[0]),
            kInvalidBlobFileNumber);
  EXPECT_NE(storage->GetBlobFileMetaData(origins[0]), nullptr);
  for (size_t o = 1; o < origins.size(); ++o) {
    EXPECT_NE(storage->GetBlobRelocationRouteTarget(origins[o]),
              kInvalidBlobFileNumber)
        << o;
  }
}

// Checks an input whose exact live set cannot fit in the GC memory budget even
// as the only live set of the job. A sync point shrinks the budget to the
// fixed charges that a job holds next to the live set, plus 20 KB, an example
// size. The fixed charges are the I/O workspace (2 x 1 MB + 2 x 256 KB) and the
// SST reader (64 KB + 2 x 256 KB). Of the 20 KB, the estimate of the planned
// read list takes 1,152 bytes here (16 entries of 72 bytes), so a job can hold
// at most 604 live values ((20,480 - 1,152) / 32 bytes). The input has 800 live
// values, which need 25,600 bytes (32 bytes each), so they can never fit. The
// 800 values would fit in the budget minus the I/O workspace alone, so a limit
// that leaves out the SST reader charge would let the live set be reserved, and
// the reader charge would then fail with a transient suppression that is
// retried. GC counts the input in INDIRECT_BLOB_GC_OVERSIZED_INPUTS, writes a
// WARN line, and gives it a normal suppression. The test then moves the manual
// DB clock past the longest transient retry delay (32 s) and makes the census
// publish a new Version. No new GC job starts, because a normal suppression
// does not end with time. Then the test deletes 10 live values three times.
// Each delete changes the live bytes of the file, but the file still cannot
// fit, so no new GC job starts either. At last the file keeps 300 live values,
// which is at most 604, so the suppression ends. The test restores the full
// budget first, and GC then collects the file.
TEST_F(DBBlobBasicTest, IndirectBlobGCOversizedInputIsNotRetried) {
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  // The DB uses `env` and `clock`, so close it before they go away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  constexpr int kKeys = 2000;
  constexpr int kDeletedKeys = 1200;
  const auto key = [](int i) {
    std::string k = std::to_string(i);
    return "k" + std::string(4 - k.size(), '0') + k;
  };
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(key(i), std::string(64, 'v')));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t file_number = cfd->current()
                                   ->storage_info()
                                   ->GetBlobFiles()
                                   .back()
                                   ->GetBlobFileNumber();
  for (int i = 0; i < kDeletedKeys; ++i) {
    ASSERT_OK(Delete(key(i)));
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  constexpr size_t kIoWorkspaceBytes = 2 * (1 << 20) + 2 * (256 << 10);
  constexpr size_t kSstReaderBytes = (64 << 10) + 2 * (256 << 10);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:MemoryBudget", [](void* arg) {
        *static_cast<size_t*>(arg) =
            kIoWorkspaceBytes + kSstReaderBytes + (20 << 10);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Statistics* const statistics = options.statistics.get();
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  const uint64_t started =
      statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED);
  ASSERT_GE(started, 1U);
  ASSERT_EQ(statistics->getTickerCount(INDIRECT_BLOB_GC_OVERSIZED_INPUTS),
            started);
  ASSERT_GE(log->Count({"[WARN] ", "Indirect blob GC skips blob file #" +
                                       std::to_string(file_number) +
                                       ": its exact live set of 800 values"}),
            1U);
  ASSERT_TRUE(HasBlobFile(file_number));

  clock->Advance(uint64_t{64} * 1000 * 1000);
  ASSERT_OK(Put("other", "o"));
  ASSERT_OK(Flush());
  for (int round = 0; round < 3; ++round) {
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  ASSERT_EQ(statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED), started);
  ASSERT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(Get(key(kKeys - 1)), std::string(64, 'v'));

  // Deletes the keys [begin, end), and lets the compaction, the census and GC
  // run until no more work is queued.
  const auto delete_keys = [&](int begin, int end) {
    for (int i = begin; i < end; ++i) {
      ASSERT_OK(Delete(key(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    for (int round = 0; round < 3; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
    }
  };
  // 790, 780 and 770 live values are left: still too many.
  for (int round = 0; round < 3; ++round) {
    const int begin = kDeletedKeys + round * 10;
    ASSERT_NO_FATAL_FAILURE(delete_keys(begin, begin + 10));
    ASSERT_EQ(statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED),
              started);
    ASSERT_TRUE(HasBlobFile(file_number));
  }
  ASSERT_EQ(statistics->getTickerCount(INDIRECT_BLOB_GC_OVERSIZED_INPUTS),
            started);
  // 300 live values are left, which fit: GC moves them.
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_NO_FATAL_FAILURE(delete_keys(kDeletedKeys + 30, kKeys - 300));
  ASSERT_GT(statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED), started);
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(Get(key(kKeys - 1)), std::string(64, 'v'));
}

// Checks that an oversized input is suppressed also when the job ends before
// it decides its inputs. File B (input 0) has 2 live values and fits. File A
// (input 1) has 800 live values and never fits the shrunk budget (see
// IndirectBlobGCOversizedInputIsNotRetried for the budget). A sync point
// reports a census mismatch in the first two jobs. GC reports an injected
// mismatch for input 0, so the mismatch names B in both jobs:
// 1. Job 1: the first report of B rebuilds the census, and the job ends stale.
// 2. Job 2: the census remembers B from job 1 (see
//    BlobReferenceCensus::ReportMismatch()), so GC suppresses only B and
//    decides no input.
// A was planned as oversized in job 2 but never decided. GC must still suppress
// it, so the census does not offer it again and the next job does not plan it
// and count it again. Job 2 must also suppress A in the current Version, so
// that a job that runs before the census publishes its new candidate list does
// not plan A again. Before job 2, the test holds the next census job at its
// start, so after job 2 it can check the candidates of the current Version
// before the census publishes.
TEST_F(DBBlobBasicTest, IndirectBlobGCOversizedInputSuppressedOnEarlyEnd) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  // The census offers a file with at least this exact garbage ratio. File A
  // has 60% garbage, and file overhead keeps B a little below 50%.
  options.indirect_blob_gc_garbage_ratio = 0.25;
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  constexpr int kKeys = 2000;
  constexpr int kDeletedKeys = 1200;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put("a" + Key(i), std::string(64, 'v')));
  }
  ASSERT_OK(Flush());
  const uint64_t file_a = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .back()
                              ->GetBlobFileNumber();
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("b" + Key(i), std::string(4096, 'w')));
  }
  ASSERT_OK(Flush());
  const uint64_t file_b = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .back()
                              ->GetBlobFileNumber();
  ASSERT_NE(file_a, file_b);
  for (int i = 0; i < kDeletedKeys; ++i) {
    ASSERT_OK(Delete("a" + Key(i)));
  }
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Delete("b" + Key(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  // The census offers a file only after its candidate list is published.
  const auto candidates = [&]() {
    std::vector<uint64_t> files;
    InstrumentedMutexLock lock(dbfull()->mutex());
    cfd->current()->storage_info()->GetBlobPhysicalFilesForIndirectBlobGC(
        BlobGcCandidateHeap::kMaxSelectedFiles, &files);
    return std::set<uint64_t>(files.begin(), files.end());
  };
  ASSERT_EQ(candidates(), (std::set<uint64_t>{file_a, file_b}));

  constexpr size_t kIoWorkspaceBytes = 2 * (1 << 20) + 2 * (256 << 10);
  constexpr size_t kSstReaderBytes = (64 << 10) + 2 * (256 << 10);
  // While hold_census is true, the census job waits at its start, so it
  // cannot publish a new candidate list.
  std::mutex hold_mutex;
  std::condition_variable hold_cv;
  bool hold_census = false;
  std::atomic<int> checks{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:MemoryBudget", [](void* arg) {
        *static_cast<size_t*>(arg) =
            kIoWorkspaceBytes + kSstReaderBytes + (20 << 10);
      });
  sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:CensusTotalsCheck",
                          [&](void* arg) {
                            if (checks++ < 2) {
                              *static_cast<bool*>(arg) = true;
                            }
                          });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Start",
                          [&](void* /*arg*/) {
                            std::unique_lock<std::mutex> lock(hold_mutex);
                            hold_cv.wait(lock, [&] { return !hold_census; });
                          });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  const auto release_census = [&]() {
    {
      std::lock_guard<std::mutex> lock(hold_mutex);
      hold_census = false;
    }
    hold_cv.notify_all();
  };
  // Releases the census job also when an assertion ends the test early.
  auto release = Defer(release_census);
  Statistics* const statistics = options.statistics.get();
  const Status job1 =
      dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_b, file_a});
  ASSERT_EQ(job1.code(), Status::Code::kTryAgain) << job1.ToString();
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(candidates().count(file_a), 1U);
  {
    std::lock_guard<std::mutex> lock(hold_mutex);
    hold_census = true;
  }
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {file_b, file_a}));
  ASSERT_EQ(checks.load(), 2);
  ASSERT_EQ(statistics->getTickerCount(INDIRECT_BLOB_GC_OVERSIZED_INPUTS), 2U);
  ASSERT_EQ(candidates().count(file_a), 0U);
  release_census();
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_TRUE(candidates().empty());
  ASSERT_TRUE(HasBlobFile(file_a));
  ASSERT_TRUE(HasBlobFile(file_b));
}

// A failed block cache charge of GC working memory must degrade, not loop.
// The block cache is a strict 2 MB LRU cache (an example size). It is large
// enough for the flush and the compaction of the test, but it cannot hold the
// 2.5 MB I/O workspace charge of a GC job, so the charge fails. GC then
// skips every input with a transient suppression and an INFO "skipped file"
// line that names the reason, and the job is not retried at once: one job
// starts, and the input stays.
TEST_F(DBBlobBasicTest, IndirectBlobGCFullCacheSkipsWithLogLine) {
  Options options = IndirectBlobGCOptions();
  options.statistics = CreateDBStatistics();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  BlockBasedTableOptions table_options;
  table_options.block_cache = NewLRUCache(2 << 20, /*num_shard_bits=*/0,
                                          /*strict_capacity_limit=*/true);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  EXPECT_EQ(options.statistics->getTickerCount(INDIRECT_BLOB_GC_JOBS_STARTED),
            1U);
  EXPECT_GE(log->Count({"Indirect blob GC skipped file #" +
                        std::to_string(file_number) +
                        ": blob GC I/O workspace cache pressure"}),
            1U);
  EXPECT_TRUE(HasBlobFile(file_number));
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

// When the live set of a later input cannot be charged (injected through a
// sync point), that input and the later ones wait for a later job. The job
// writes an INFO line that names the deferred input, and it still relocates
// the first input.
TEST_F(DBBlobBasicTest, IndirectBlobGCMemoryDeferralIsLogged) {
  Options options = IndirectBlobGCOptions();
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  WriteTwoMismatchCandidates(dbfull());
  std::atomic<int> reservations{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RunIndirectBlobGC:ReserveLiveSet", [&](void* arg) {
        if (++reservations == 2) {
          *static_cast<Status*>(arg) =
              Status::MemoryLimit("injected live set limit");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_GE(reservations.load(), 2);
  EXPECT_GE(log->Count({"Indirect blob GC defers blob file #",
                        "the GC memory budget or its block cache charge is "
                        "full"}),
            1U);
  ASSERT_EQ(Get("a3"), std::string(4096, 'v'));
  ASSERT_EQ(Get("b3"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCMemoryLimitDefersOrSuppresses) {
  // If the live-set reservation fails for a later input, that input and every
  // input after it wait for a later job. If it fails for the first input,
  // indirect blob GC suppresses only that input and still plans the other
  // inputs. Neither case reports a census mismatch.
  for (const int failing_reservation : {2, 1}) {
    SCOPED_TRACE(failing_reservation);
    Options options = SstMajorGCOptions(GetDefaultOptions());
    DestroyAndReopen(options);
    std::vector<uint64_t> origins;
    std::vector<std::string> live_keys;
    WriteGarbageHeavyOrigins(this, db_.get(), 4, 4, 1, 4096, &origins,
                             &live_keys);

    std::atomic<int> reservations{0};
    std::atomic<int> first_plan_end{-1};
    std::atomic<int> census_mismatches{0};
    SyncPoint* sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:ReserveLiveSet", [&](void* arg) {
          if (++reservations == failing_reservation) {
            *static_cast<Status*>(arg) =
                Status::MemoryLimit("injected live set limit");
          }
        });
    // A deferred or suppressed input reads no groups, so GC must not check its
    // census totals. The callback counts mismatches; the test expects none.
    sync_point->SetCallBack("DBImpl::RunIndirectBlobGC:CensusTotalsCheck",
                            [&](void* arg) {
                              if (*static_cast<bool*>(arg)) {
                                ++census_mismatches;
                              }
                            });
    sync_point->SetCallBack(
        "DBImpl::RunIndirectBlobGC:PlanEnd", [&](void* arg) {
          int expected = -1;
          first_plan_end.compare_exchange_strong(
              expected, static_cast<int>(*static_cast<size_t*>(arg)));
        });
    sync_point->EnableProcessing();
    ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"disable_auto_compactions", "false"},
                               {"enable_blob_garbage_collection", "true"}}));
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    ASSERT_GE(reservations.load(), failing_reservation);
    EXPECT_EQ(census_mismatches.load(), 0);
    if (failing_reservation == 2) {
      // The inputs after the first input are deferred.
      EXPECT_EQ(first_plan_end.load(), 1);
    } else {
      // The first input is suppressed and the later ones are planned.
      EXPECT_GT(first_plan_end.load(), 1);
    }
  }
}

TEST_F(DBBlobBasicTest, IndirectBlobGCSnapshotMemoryLimitBacksOff) {
  // A census snapshot that does not fit the memory budget is transient: its
  // candidates back off, and the job is not retried every few milliseconds.
  Options options = SstMajorGCOptions(GetDefaultOptions());
  DestroyAndReopen(options);
  std::vector<uint64_t> origins;
  std::vector<std::string> live_keys;
  WriteGarbageHeavyOrigins(this, db_.get(), 4, 4, 1, 4096, &origins,
                           &live_keys);
  std::vector<std::string> live_values;
  for (const std::string& key : live_keys) {
    live_values.push_back(Get(key));
  }

  std::atomic<int> snapshots{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:SnapshotSelected", [&](void* arg) {
        ++snapshots;
        *static_cast<Status*>(arg) = Status::MemoryLimit("injected");
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  // Without the back-off this wait would not end: the retried pick would return
  // the same candidates again.
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_GE(snapshots.load(), 1);
  ASSERT_LE(snapshots.load(), 2);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  for (size_t i = 0; i < live_keys.size(); ++i) {
    ASSERT_EQ(Get(live_keys[i]), live_values[i]);
  }
}

// Tests of the indirect_blob_gc_garbage_ratio option. Indirect blob GC rewrites
// a blob file only when its garbage ratio (garbage record bytes / record bytes)
// is at least this option. The census applies the option when it publishes the
// candidates of a Version (BlobGcCandidateHeap::CutSelection()), and the GC job
// applies it again to the exact garbage of each input (DecideInputs()).
class DBBlobBasicGarbageRatioTest : public DBBlobBasicTest {
 protected:
  // Writes `total` keys with 4 KB values into one new blob file, deletes the
  // first `deleted` keys, and returns the blob file number. All keys of one
  // call have the same length, so after a compaction drops the deleted keys,
  // `deleted` / `total` is the exact garbage ratio of the file.
  uint64_t WriteBlobFileWithGarbage(const std::string& prefix, int total,
                                    int deleted) {
    for (int i = 0; i < total; ++i) {
      EXPECT_OK(Put(GarbageRatioKey(prefix, i), GarbageRatioValue(i)));
    }
    EXPECT_OK(Flush());
    const uint64_t file_number = DefaultCfd()
                                     ->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
    for (int i = 0; i < deleted; ++i) {
      EXPECT_OK(Delete(GarbageRatioKey(prefix, i)));
    }
    EXPECT_OK(Flush());
    return file_number;
  }
  static std::string GarbageRatioKey(const std::string& prefix, int i) {
    return prefix + std::to_string(i);
  }
  static std::string GarbageRatioValue(int i) {
    return std::string(4096, static_cast<char>('a' + i));
  }

  ColumnFamilyData* DefaultCfd() {
    return dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  }

  // The indirect blob GC candidates that the census published on the current
  // Version of the default column family.
  std::set<uint64_t> CurrentGcCandidates() {
    std::vector<uint64_t> files;
    InstrumentedMutexLock lock(dbfull()->mutex());
    DefaultCfd()
        ->current()
        ->storage_info()
        ->GetBlobPhysicalFilesForIndirectBlobGC(
            BlobGcCandidateHeap::kMaxSelectedFiles, &files);
    return std::set<uint64_t>(files.begin(), files.end());
  }

  // True if indirect blob GC collected the file: its live values moved to a
  // relocation file (a route exists), or the file is gone.
  bool Collected(uint64_t file_number) {
    return RouteTarget(file_number) != kInvalidBlobFileNumber ||
           !HasBlobFile(file_number);
  }

  // Checks that the live keys of a WriteBlobFileWithGarbage() call still read
  // their values.
  void CheckLiveKeys(const std::string& prefix, int total, int deleted) {
    for (int i = deleted; i < total; ++i) {
      ASSERT_EQ(Get(GarbageRatioKey(prefix, i)), GarbageRatioValue(i));
    }
  }
};

TEST_F(DBBlobBasicGarbageRatioTest, IndirectBlobGCGarbageRatioRange) {
  // indirect_blob_gc_garbage_ratio must be in (0, 1]. At 0, GC would pick files
  // with no garbage, and a value above 1 can never be reached. Option
  // validation rejects a bad value with InvalidArgument at open, at
  // CreateColumnFamily() and at SetOptions(). A failed SetOptions() keeps the
  // old value.
  Options options = IndirectBlobGCOptions();
  for (const double bad :
       {0.0, -0.1, 1.5, std::numeric_limits<double>::quiet_NaN()}) {
    SCOPED_TRACE("ratio=" + std::to_string(bad));
    options.indirect_blob_gc_garbage_ratio = bad;
    ASSERT_EQ(TryReopen(options).code(), Status::Code::kInvalidArgument);
  }
  for (const double good : {1.0, 0.01}) {
    SCOPED_TRACE("ratio=" + std::to_string(good));
    options.indirect_blob_gc_garbage_ratio = good;
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(db_->GetOptions().indirect_blob_gc_garbage_ratio, good);
  }

  options.indirect_blob_gc_garbage_ratio = 0.5;
  ASSERT_OK(TryReopen(options));
  ColumnFamilyOptions bad_cf_options(options);
  bad_cf_options.indirect_blob_gc_garbage_ratio = 0.0;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_EQ(
      db_->CreateColumnFamily(bad_cf_options, "bad_ratio", &handle).code(),
      Status::Code::kInvalidArgument);
  ASSERT_EQ(handle, nullptr);

  ASSERT_EQ(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"indirect_blob_gc_garbage_ratio", "0"}})
                .code(),
            Status::Code::kInvalidArgument);
  ASSERT_EQ(db_->GetOptions().indirect_blob_gc_garbage_ratio, 0.5);
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"indirect_blob_gc_garbage_ratio", "0.3"}}));
  ASSERT_EQ(db_->GetOptions().indirect_blob_gc_garbage_ratio, 0.3);
}

TEST_F(DBBlobBasicGarbageRatioTest,
       IndirectBlobGCGarbageRatioDecidesCollection) {
  // Indirect blob GC must skip a blob file whose garbage ratio is below
  // indirect_blob_gc_garbage_ratio, and must collect it when the ratio is low
  // enough. In this example, blob file "a" has 4 values with 3 deleted (75%
  // garbage), and blob file "b" has 10 values with 4 deleted (40% garbage).
  //
  // With the ratio 0.5, the census publishes only file "a" as a candidate. The
  // census never gives file "b" to a GC job, so the test also checks the GC
  // job's own check: a sync point puts file "b" into the candidate list of the
  // first GC run, as a stale candidate list could. The job reads the exact
  // garbage of file "b", skips it, and logs a reason that names the option.
  //
  // With the ratio 0.3 and the same files, the census publishes both files,
  // and GC collects file "b".
  constexpr int kTotalA = 4;
  constexpr int kDeletedA = 3;
  constexpr int kTotalB = 10;
  constexpr int kDeletedB = 4;
  for (const double ratio : {0.5, 0.3}) {
    SCOPED_TRACE("ratio=" + std::to_string(ratio));
    Options options = IndirectBlobGCOptions();
    options.indirect_blob_gc_garbage_ratio = ratio;
    auto log = std::make_shared<IndirectBlobGcLogCapture>();
    options.info_log = log;
    DestroyAndReopen(options);
    const uint64_t file_a = WriteBlobFileWithGarbage("a", kTotalA, kDeletedA);
    const uint64_t file_b = WriteBlobFileWithGarbage("b", kTotalB, kDeletedB);
    ASSERT_NE(file_a, file_b);
    ASSERT_OK(BuildExactSstAtLevel1());
    dbfull()->TEST_WaitForBlobReferenceCensus();

    const std::set<uint64_t> candidates = CurrentGcCandidates();
    ASSERT_EQ(candidates.count(file_a), 1U);
    ASSERT_EQ(candidates.count(file_b), ratio < 0.4 ? 1U : 0U);

    // With the ratio 0.5, the first background compaction run that sees a
    // ready census and a candidate gets file "b" as its only candidate. That
    // run then starts an indirect blob GC job on file "b".
    std::atomic<int> injected{0};
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    if (ratio >= 0.4) {
      sync_point->SetCallBack(
          "DBImpl::BackgroundCompaction():BeforePickCompaction",
          [&](void* /*arg*/) {
            // The DB mutex is held here.
            ColumnFamilyData* const cfd = DefaultCfd();
            Version* const current = cfd->current();
            BlobReferenceCensus* const census = cfd->blob_reference_census();
            if (injected.load() != 0 || census == nullptr ||
                !census->IsReady(current->GetVersionNumber()) ||
                current->storage_info()->BlobPhysicalFileForIndirectBlobGC() ==
                    kInvalidBlobFileNumber) {
              return;
            }
            BlobGcCandidateHeap::Selection only_b{};
            only_b[0] = file_b;
            current->storage_info()->SetBlobGcCandidates(only_b);
            ++injected;
          });
      sync_point->EnableProcessing();
    }
    const Defer cleanup([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });
    ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());

    const std::string skipped = "Indirect blob GC skipped file #" +
                                std::to_string(file_b) +
                                ": exact garbage ratio is below "
                                "indirect_blob_gc_garbage_ratio (";
    if (ratio >= 0.4) {
      ASSERT_EQ(injected.load(), 1);
      // The job logs the reason when the background run ends. The timeout only
      // keeps a broken test from hanging.
      ASSERT_TRUE(log->WaitFor({skipped + "0.5)"}, std::chrono::minutes(5)));
      ASSERT_EQ(RouteTarget(file_b), kInvalidBlobFileNumber);
      ASSERT_TRUE(HasBlobFile(file_b));
      ASSERT_EQ(CurrentGcCandidates().count(file_b), 0U);
    } else {
      ASSERT_TRUE(Collected(file_b));
      ASSERT_EQ(log->Count({"exact garbage ratio is below "
                            "indirect_blob_gc_garbage_ratio"}),
                0U);
    }
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_NO_FATAL_FAILURE(CheckLiveKeys("a", kTotalA, kDeletedA));
    ASSERT_NO_FATAL_FAILURE(CheckLiveKeys("b", kTotalB, kDeletedB));
    Close();
  }
}

TEST_F(DBBlobBasicGarbageRatioTest,
       IndirectBlobGCGarbageRatioSetOptionsReselects) {
  // SetOptions() runs the census again at once, so a new
  // indirect_blob_gc_garbage_ratio applies to the next candidate selection
  // without waiting for a flush or a compaction. In this example, blob file "b"
  // has 10 values with 4 deleted (40% garbage). With the ratio 0.5 it is not a
  // candidate. After SetOptions() sets the ratio to 0.3, the next census run
  // selects it, and GC collects it.
  constexpr int kTotal = 10;
  constexpr int kDeleted = 4;
  Options options = IndirectBlobGCOptions();
  options.indirect_blob_gc_garbage_ratio = 0.5;
  DestroyAndReopen(options);
  const uint64_t file_b = WriteBlobFileWithGarbage("b", kTotal, kDeleted);
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(CurrentGcCandidates().count(file_b), 0U);

  // Wait for the census run that SetOptions() schedules, without
  // TEST_WaitForBlobReferenceCensus(): that helper schedules a census run
  // itself, so it would hide a missing run. Blob GC is still off, so no GC job
  // takes the file before the check.
  std::mutex done_mutex;
  std::condition_variable done_cv;
  int census_runs = 0;
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done",
                          [&](void* /*arg*/) {
                            std::lock_guard<std::mutex> lock(done_mutex);
                            ++census_runs;
                            done_cv.notify_all();
                          });
  sync_point->EnableProcessing();
  const Defer cleanup([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"indirect_blob_gc_garbage_ratio", "0.3"}}));
  {
    // The timeout only keeps a broken test from hanging.
    std::unique_lock<std::mutex> lock(done_mutex);
    ASSERT_TRUE(done_cv.wait_for(lock, std::chrono::minutes(5),
                                 [&] { return census_runs > 0; }));
  }
  ASSERT_EQ(CurrentGcCandidates().count(file_b), 1U);
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();

  ASSERT_NO_FATAL_FAILURE(EnableIndirectBlobGC());
  ASSERT_TRUE(Collected(file_b));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_NO_FATAL_FAILURE(CheckLiveKeys("b", kTotal, kDeleted));
}

TEST_F(DBBlobBasicTest, IndirectBlobGCWorkspaceChargeFailureSuppressesOnce) {
  // Indirect blob GC charges its I/O workspace to the block cache before it
  // reads any input. When that charge fails, SelectInputs() suppresses every
  // input once, with a transient suppression. The check for the block-based
  // table format that follows must not suppress the inputs a second time.
  // A second suppression would count as a second failure and double the
  // first retry delay from 1 s to 2 s (see
  // BlobGcCandidateHeap::SuppressTransient()).
  //
  // This block cache fails the first insert of the GC working memory role
  // after the job has copied its census snapshot. The snapshot charge uses the
  // same role, so the cache is armed only after the snapshot. The workspace
  // charge is then the first insert of that role.
  class FailWorkspaceChargeCache : public CacheWrapper {
   public:
    explicit FailWorkspaceChargeCache(std::shared_ptr<Cache> target)
        : CacheWrapper(std::move(target)) {}
    const char* Name() const override { return "FailWorkspaceChargeCache"; }
    using Cache::Insert;
    Status Insert(const Slice& key, ObjectPtr value,
                  const CacheItemHelper* helper, size_t charge,
                  Handle** handle = nullptr, Priority priority = Priority::LOW,
                  const Slice& compressed_value = Slice(),
                  CompressionType type = kNoCompression) override {
      if (helper != nullptr &&
          helper->role == CacheEntryRole::kIndirectBlobGcWorkingMemory &&
          armed.exchange(false)) {
        ++failed_inserts;
        return Status::MemoryLimit("injected GC workspace charge failure");
      }
      return CacheWrapper::Insert(key, value, helper, charge, handle, priority,
                                  compressed_value, type);
    }
    std::atomic<bool> armed{false};
    std::atomic<int> failed_inserts{0};
  };
  auto cache =
      std::make_shared<FailWorkspaceChargeCache>(NewLRUCache(64 << 20));
  BlockBasedTableOptions table_options;
  table_options.block_cache = cache;
  auto clock =
      std::make_shared<ManualIndirectBlobGcClock>(env_->GetSystemClock());
  CompositeEnvWrapper env(env_, clock);
  Options options = IndirectBlobGCOptions();
  options.env = &env;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  auto log = std::make_shared<IndirectBlobGcLogCapture>();
  options.info_log = log;
  DestroyAndReopen(options);
  // The DB uses the local `env`, so close it before `env` goes away, also when
  // an assertion ends the test early.
  auto close_db = Defer([this] { Close(); });
  const uint64_t file_number = WriteIndirectBlobGCCandidate(/*live_keys=*/1);
  dbfull()->TEST_WaitForBlobReferenceCensus();

  // `jobs` counts the GC jobs that reach input selection (one census snapshot
  // per job). Only the first job gets the charge failure.
  std::atomic<int> jobs{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImpl::RunIndirectBlobGC:SnapshotSelected", [&](void* arg) {
        if (static_cast<Status*>(arg)->ok() && ++jobs == 1) {
          cache->armed = true;
        }
      });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  // Runs the census and the GC jobs until no more work is queued.
  const auto run_gc = [&]() {
    for (int round = 0; round < 3; ++round) {
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
    }
  };
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  ASSERT_NO_FATAL_FAILURE(run_gc());

  // The first job failed the charge, and suppressed its input once, for the
  // workspace reason only. The DB clock does not move, so no retry is due yet.
  ASSERT_EQ(cache->failed_inserts.load(), 1);
  ASSERT_EQ(jobs.load(), 1);
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);
  const std::string skipped =
      "Indirect blob GC skipped file #" + std::to_string(file_number) + ": ";
  ASSERT_EQ(log->Count({skipped + "blob GC I/O workspace cache pressure"}), 1U);
  ASSERT_EQ(log->Count({skipped + "block-based table format is required"}), 0U);
  ASSERT_EQ(log->Count({"Indirect blob GC skipped file #"}), 1U);

  // Just before 1 s, the input is still suppressed: no new job starts.
  constexpr uint64_t kFirstRetryMicros = 1000 * 1000;
  clock->Advance(kFirstRetryMicros - 1000);
  ASSERT_NO_FATAL_FAILURE(run_gc());
  ASSERT_EQ(jobs.load(), 1);
  ASSERT_EQ(RouteTarget(file_number), kInvalidBlobFileNumber);

  // At 1 s after the failure, the census brings the input back, and a new job
  // collects it. A double suppression would keep it out until 2 s.
  clock->Advance(1000);
  ASSERT_NO_FATAL_FAILURE(run_gc());
  ASSERT_EQ(jobs.load(), 2);
  ASSERT_NE(RouteTarget(file_number), kInvalidBlobFileNumber);
  ASSERT_EQ(cache->failed_inserts.load(), 1);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(Get(IndirectBlobGCKey(kIndirectBlobGCKeyCount - 1)),
            IndirectBlobGCValue(kIndirectBlobGCKeyCount - 1));
}

namespace {

// Opens a new table reader for `file`, outside the shared table cache.
Status OpenFreshTableReaderForTest(ColumnFamilyData* cfd,
                                   const FileMetaData& file,
                                   std::unique_ptr<TableReader>* reader) {
  TableCacheOpenOptions open_options;
  open_options.open_ephemeral_table_reader = true;
  open_options.avoid_shared_metadata_cache = true;
  TableCache::TypedHandle* handle = nullptr;
  TableReader* raw_reader = nullptr;
  return cfd->table_cache()->FindTable(
      ReadOptions(), FileOptions(), cfd->internal_comparator(), file, &handle,
      cfd->GetLatestMutableCFOptions(), &raw_reader, /*no_io=*/false,
      /*file_read_hist=*/nullptr, /*skip_filters=*/true, /*level=*/-1,
      /*prefetch_index_and_filter_in_cache=*/false,
      /*max_file_size_for_l0_meta_pin=*/0, file.temperature,
      /*pin_table_handle=*/false, /*file_open_metadata=*/nullptr, reader,
      open_options);
}

}  // namespace

TEST_F(DBBlobBasicTest, BlobReferenceReadReportsDecodedIndexSize) {
  // Indirect blob GC charges the decoded reference index of each SST at its
  // real size, which ReadBlobReferences() reports through `after_index_read`.
  // With blob_file_size = 1, each value gets its own blob file, so the SST has
  // one group per value. Each BlobReferenceIndexEntry is 56 bytes, so 1300
  // groups need about 71 KB (1300 x 56 bytes) of decoded index, which is more
  // than 64 KB. So a fixed estimate of the index size, such as 64 KB, would be
  // too small, and the read must report the real size.
  constexpr int kGroups = 1300;
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_file_size = 1;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  for (int i = 0; i < kGroups; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), "value" + std::to_string(i)));
  }
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(*sst);
  ASSERT_EQ(index.groups.size(), static_cast<size_t>(kGroups));
  const BlobReferenceGroup group = index.groups.back().group;
  std::unique_ptr<TableReader> reader;
  ASSERT_OK(OpenFreshTableReaderForTest(cfd, *sst, &reader));

  // The callback records the reported size and charges it to the cache, as
  // indirect blob GC does. After a successful read, the lambda checks that the
  // cache holds at least the reported size.
  const auto read = [&](const std::shared_ptr<Cache>& cache,
                        size_t* reported_bytes,
                        std::vector<BlobReference>* references) {
    CacheReservationManagerImpl<CacheEntryRole::kIndirectBlobGcWorkingMemory>
        charge(cache);
    references->reserve(1);
    std::vector<BlobReferenceGroupRead> requests(1);
    requests[0].group = &group;
    requests[0].output = references;
    const Status status = reader->ReadBlobReferences(
        ReadOptions(), sst->blob_reference_descriptor,
        [&](size_t index_bytes) {
          *reported_bytes = index_bytes;
          return charge.UpdateCacheReservation(index_bytes);
        },
        &requests);
    if (status.ok()) {
      EXPECT_OK(requests[0].status);
      EXPECT_GE(cache->GetPinnedUsage(), *reported_bytes);
    }
    return status;
  };
  size_t reported_bytes = 0;
  std::vector<BlobReference> references;
  // A 16 MB strict cache has room for the charge, so the read succeeds.
  ASSERT_OK(read(NewLRUCache(16 << 20, /*num_shard_bits=*/0,
                             /*strict_capacity_limit=*/true),
                 &reported_bytes, &references));
  ASSERT_GE(reported_bytes, kGroups * sizeof(BlobReferenceIndexEntry));
  ASSERT_GT(reported_bytes, size_t{64} << 10);
  ASSERT_EQ(references.size(), 1U);

  // A strict 32 KB cache fails the charge. CacheReservationManager reserves
  // memory in dummy entries of kSizeDummyEntry (256 KB), so this cache cannot
  // hold even one entry for the index. The read returns that status before it
  // reads any data block, and the output stays empty.
  reported_bytes = 0;
  references.clear();
  const Status status = read(NewLRUCache(32 << 10, /*num_shard_bits=*/0,
                                         /*strict_capacity_limit=*/true),
                             &reported_bytes, &references);
  ASSERT_TRUE(status.IsMemoryLimit()) << status.ToString();
  ASSERT_GT(reported_bytes, size_t{64} << 10);
  ASSERT_TRUE(references.empty());
}

TEST_F(DBBlobBasicTest, BlobReferenceBlockChecksumMismatchIsCorruption) {
  // A flipped bit in a group's start block fails the block checksum.
  // ReadBlobReferences fails the request with Corruption.
  // VerifyBlobReferenceMetadata returns Corruption. ReadBlobReferenceGroups
  // (the census read, which reads only the index block) still succeeds. A
  // flipped bit in the index block makes ReadBlobReferenceGroups fail too.
  FlushManyBlobReferenceGroups();
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const FileMetaData* const sst = OnlySstForTest(cfd);
  ASSERT_NE(sst, nullptr);
  const FileMetaData& file = *sst;
  ASSERT_NE(GetCensusSnapshot(cfd), nullptr);
  const BlobReferenceIndex index = ReadBlobReferenceIndexForTest(file);
  ASSERT_GE(index.groups.size(), 2U);
  const BlobReferenceIndexEntry& entry = index.groups[1];
  const BlobReferenceGroup& group = entry.group;
  const std::string file_name = MakeTableFileName(dbname_, file.fd.GetNumber());
  ASSERT_OK(test::CorruptFile(
      env_, file_name,
      static_cast<int>(index.blocks[entry.start_block].offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  std::unique_ptr<TableReader> reader;
  ASSERT_OK(OpenFreshTableReaderForTest(cfd, file, &reader));
  std::vector<BlobReferenceGroup> groups;
  ASSERT_OK(reader->ReadBlobReferenceGroups(
      ReadOptions(), file.blob_reference_descriptor,
      /*before_allocation=*/nullptr, &groups));
  EXPECT_EQ(groups.size(), index.groups.size());
  std::vector<BlobReference> references;
  references.reserve(static_cast<size_t>(group.reference_count));
  std::vector<BlobReferenceGroupRead> requests(1);
  requests[0].group = &group;
  requests[0].output = &references;
  ASSERT_OK(
      reader->ReadBlobReferences(ReadOptions(), file.blob_reference_descriptor,
                                 /*after_index_read=*/nullptr, &requests));
  ASSERT_TRUE(requests[0].status.IsCorruption());
  ASSERT_TRUE(references.empty());
  ASSERT_TRUE(reader
                  ->VerifyBlobReferenceMetadata(ReadOptions(),
                                                file.blob_reference_descriptor)
                  .IsCorruption());

  const BlockHandle index_handle = ReadBlobReferenceIndexHandleForTest(file);
  ASSERT_FALSE(index_handle.IsNull());
  ASSERT_OK(test::CorruptFile(
      env_, file_name, static_cast<int>(index_handle.offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));
  reader.reset();
  ASSERT_OK(OpenFreshTableReaderForTest(cfd, file, &reader));
  ASSERT_TRUE(reader
                  ->ReadBlobReferenceGroups(
                      ReadOptions(), file.blob_reference_descriptor,
                      /*before_allocation=*/nullptr, &groups)
                  .IsCorruption());
}

TEST_F(DBBlobBasicTest, BlobReferenceMetadataSurvivesTrivialMove) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);

  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto& l1_files = cfd->current()->storage_info()->LevelFiles(1);
  ASSERT_EQ(l1_files.size(), 1);
  const uint64_t file_number = l1_files.front()->fd.GetNumber();
  ASSERT_FALSE(l1_files.front()->blob_reference_descriptor.empty());

  MoveFilesToLevel(/*level=*/2);
  const auto& l2_files = cfd->current()->storage_info()->LevelFiles(2);
  ASSERT_EQ(l2_files.size(), 1);
  ASSERT_EQ(l2_files.front()->fd.GetNumber(), file_number);
  ASSERT_FALSE(l2_files.front()->blob_reference_descriptor.empty());

  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  const std::vector<uint64_t> files = census->SstFileNumbers();
  ASSERT_EQ(std::count(files.begin(), files.end(), file_number), 1);
  ASSERT_EQ(Get("key"), "blob_value");
}

TEST_F(DBBlobBasicTest, BlobReferenceMetadataSurvivesWalRecoveryFlush) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.avoid_flush_during_recovery = false;
  Reopen(options);

  ASSERT_OK(Put("flushed", "flushed_blob_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("recovered", "recovered_blob_value"));

  Close();
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(Get("flushed"), "flushed_blob_value");
  ASSERT_EQ(Get("recovered"), "recovered_blob_value");

  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  size_t file_count = 0;
  for (int level = 0; level < cfd->NumberLevels(); ++level) {
    for (const FileMetaData* file :
         cfd->current()->storage_info()->LevelFiles(level)) {
      ++file_count;
      ASSERT_TRUE(file->blob_reference_descriptor.empty());
      ASSERT_NE(file->oldest_coarse_indirect_origin_file_number,
                kInvalidBlobFileNumber);
      ASSERT_FALSE(file->blob_reference_legacy_metadata);
    }
  }
  ASSERT_GE(file_count, 2);
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->SstFileNumbers().size(), 0U);
  ASSERT_OK(BuildExactSstAtLevel1());
  const auto exact_census = GetCensusSnapshot(cfd);
  ASSERT_NE(exact_census, nullptr);
  ASSERT_EQ(exact_census->SstFileNumbers().size(), 1U);
}

TEST_F(DBBlobBasicTest, BlobIndirectionReadsCompressedUnflattenedIndexes) {
  if (!CompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD is required for this test");
    return;
  }
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_compression_type = kZSTD;
  options.blob_cache = NewLRUCache(1 << 20);

  Reopen(options);
  const std::array<std::string, 2> expected{std::string(4096, 'a'),
                                            std::string(4096, 'b')};
  ASSERT_OK(Put("key1", expected[0]));
  ASSERT_OK(Put("key2", expected[1]));
  ASSERT_OK(Flush());

  const std::array<Slice, 2> keys{{"key2", "key1"}};
  std::array<PinnableSlice, 2> values;
  std::array<Status, 2> statuses;
  ReadOptions read_options;
  read_options.fill_cache = false;
  db_->MultiGet(read_options, db_->DefaultColumnFamily(), keys.size(),
                keys.data(), values.data(), statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  EXPECT_EQ(values[0], expected[1]);
  EXPECT_EQ(values[1], expected[0]);

  PinnableSlice value;
  read_options.fill_cache = true;
  ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), "key1", &value));
  EXPECT_EQ(value, expected[0]);
  value.Reset();
  read_options.fill_cache = false;
  read_options.read_tier = kBlockCacheTier;
  ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), "key1", &value));
  EXPECT_EQ(value, expected[0]);
}

TEST_F(DBBlobBasicTest, FlattenedReferenceReadChecksOriginInReader) {
  // A flattened reference has generation = a relocation file, so the read goes
  // to that file directly, with no route. The Version does not search the
  // file's directory. The relocation file reader seeks (origin, original
  // offset) and checks that the group it finds has the same origin, so a
  // reference to an origin that the file does not hold fails with Corruption.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);
  const std::string key = "key";
  const std::string expected = "relocated-value";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Flush());

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number =
      storage->GetBlobFiles().front()->GetBlobFileNumber();
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();

  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const std::vector<RelocationTestRecord> records{
      {origin_file_number, original_value_offset, expected, kNoCompression}};
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number, records, &metadata, &relocation_file_size);

  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));

  const auto put_flattened = [&](const std::string& flattened_key,
                                 uint64_t flattened_origin) {
    std::string blob_index;
    BlobIndex::EncodeIndirectBlob(
        &blob_index, relocation_file_number,
        {.origin_file_number = flattened_origin,
         .original_value_offset = original_value_offset,
         .stored_value_size = expected.size(),
         .compression = kNoCompression});
    WriteBatch batch;
    ASSERT_OK(
        WriteBatchInternal::PutBlobIndex(&batch, 0, flattened_key, blob_index));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  };
  put_flattened("flattened", origin_file_number);
  // A flattened generation is above its origin, so use a lower origin that the
  // relocation file does not hold.
  ASSERT_GT(origin_file_number, 1U);
  put_flattened("outside", origin_file_number - 1);
  // A coarse SST cannot hold a flattened reference, so the flush writes exact
  // metadata (see FlushInjectedBlobIndexesWithExactMetadata()).
  ASSERT_OK(FlushInjectedBlobIndexesWithExactMetadata());
  ASSERT_EQ(Get("flattened"), expected);
  PinnableSlice result;
  const Status status =
      db_->Get(ReadOptions(), db_->DefaultColumnFamily(), "outside", &result);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
}

TEST_F(DBBlobBasicTest, CensusStartsWhenFenceIsWrittenAfterOpen) {
  // A new DB has no format fence at open, so open schedules no census. The
  // first flush writes the fence, and installing its SuperVersion starts the
  // census. The test does not call TEST_WaitForBlobReferenceCensus(), which
  // would schedule the census by itself.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.create_if_missing = true;
  DestroyAndReopen(options);
  ASSERT_FALSE(dbfull()
                   ->GetVersionSet()
                   ->GetColumnFamilySet()
                   ->GetDefault()
                   ->current()
                   ->storage_info()
                   ->HasBlobIndirectionFormat());
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkBlobReferenceCensus:Start",
        "DBBlobBasicTest::CensusStartsWhenFenceIsWrittenAfterOpen:Wait"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT(
      "DBBlobBasicTest::CensusStartsWhenFenceIsWrittenAfterOpen:Wait");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(dbfull()
                  ->GetVersionSet()
                  ->GetColumnFamilySet()
                  ->GetDefault()
                  ->current()
                  ->storage_info()
                  ->HasBlobIndirectionFormat());
  ASSERT_EQ(Get("key"), "value");
}

TEST_F(DBBlobBasicTest, BlobRelocationLossAndFingerprintSurviveReopen) {
  // The test routes a new, unused file number (routed_generation), which stands
  // for an old blob file, to a relocation file (relocation_file_number). The
  // fingerprint of the relocation state must be the same after a reopen and
  // after a MANIFEST snapshot. Then a loss record (MarkBlobPhysicalFileLost())
  // marks the relocation file lost, so a read that follows the route returns
  // NotFound. The lost mark and the new fingerprint must also stay the same
  // after a reopen and after a snapshot.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  dbfull()->TEST_LockMutex();
  const uint64_t routed_generation = version_set->NewFileNumber();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  const std::string expected = "relocated-value";
  const uint64_t original_value_offset = 100;
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{routed_generation, original_value_offset, expected, kNoCompression}},
      &metadata, &relocation_file_size);
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(routed_generation, relocation_file_number));
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  {
    std::string blob_index;
    BlobIndex::EncodeIndirectBlob(
        &blob_index, routed_generation,
        {.origin_file_number = routed_generation,
         .original_value_offset = original_value_offset,
         .stored_value_size = expected.size(),
         .compression = kNoCompression});
    WriteBatch batch;
    ASSERT_OK(
        WriteBatchInternal::PutBlobIndex(&batch, 0, "routed", blob_index));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Flush());
  }
  ASSERT_EQ(Get("routed"), expected);

  const auto fingerprint = [&]() {
    const VersionStorageInfo* storage = dbfull()
                                            ->GetVersionSet()
                                            ->GetColumnFamilySet()
                                            ->GetDefault()
                                            ->current()
                                            ->storage_info();
    return std::make_pair(storage->GetBlobRelocationStateFingerprintHigh(),
                          storage->GetBlobRelocationStateFingerprintLow());
  };
  const auto reopen_both_ways = [&]() {
    Close();
    Reopen(options);
    const auto replayed = fingerprint();
    VersionEdit snapshot;
    snapshot.SetColumnFamily(/*column_family_id=*/0);
    EXPECT_OK(ApplyVersionEdit(&snapshot, /*new_descriptor_log=*/true));
    Close();
    Reopen(options);
    EXPECT_EQ(fingerprint(), replayed);
    return replayed;
  };
  const auto before_loss = fingerprint();
  ASSERT_EQ(reopen_both_ways(), before_loss);
  ASSERT_EQ(Get("routed"), expected);

  VersionEdit loss;
  loss.SetColumnFamily(0);
  loss.MarkBlobPhysicalFileLost(relocation_file_number);
  ASSERT_OK(ApplyVersionEdit(&loss, /*new_descriptor_log=*/false));
  const auto after_loss = fingerprint();
  ASSERT_NE(after_loss, before_loss);
  const auto check_lost = [&]() {
    const VersionStorageInfo* storage = dbfull()
                                            ->GetVersionSet()
                                            ->GetColumnFamilySet()
                                            ->GetDefault()
                                            ->current()
                                            ->storage_info();
    ASSERT_TRUE(storage->HasLostBlobRelocationFiles());
    ASSERT_TRUE(storage->GetBlobRelocationFileMetaData(relocation_file_number)
                    ->IsMarkedLost());
    PinnableSlice value;
    const Status status =
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), "routed", &value);
    ASSERT_TRUE(status.IsNotFound()) << status.ToString();
    ASSERT_EQ(Get("key"), "value");
  };
  // LogAndApply alone installs no SuperVersion; reopen to read the new
  // Version.
  ASSERT_EQ(reopen_both_ways(), after_loss);
  check_lost();
}

TEST_F(DBBlobBasicTest, IndirectBlobGCKeepsRelocationPinnedByCoarseSst) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);
  const std::string key = "key";
  const std::string value = "value-routed-from-a-coarse-sst";
  ASSERT_OK(Put(key, value));
  // Flush output is coarse: the exact census does not index it.
  ASSERT_OK(Flush());

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number =
      storage->GetBlobFiles().front()->GetBlobFileNumber();
  ASSERT_TRUE(storage->IsCoarseIndirectOriginBlobPinned(origin_file_number));
  const uint64_t value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();

  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, value_offset, value, kNoCompression}}, &metadata,
      &relocation_file_size);

  // Route the coarse-pinned indirect-origin file to the relocation file.
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(origin_file_number, relocation_file_number));
  install.RetireBlobFile(origin_file_number);
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  // The coarse SST still needs the route, so indirect blob GC must not treat
  // the routed relocation file as empty and delete it
  // (kBlobRelocationFileDeletion).
  storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobRelocationFileMetaData(relocation_file_number),
            nullptr);
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(Get(key), value);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCCollectsRelocationInputAboveCoarseFlush) {
  // A coarse SST pins indirect-origin blob files only. A relocation input is
  // never pinned, even when its number is at or above the frontier of a coarse
  // SST. This test makes that case with a real flush:
  //   1. A flush takes its blob file number (for example 25) and pauses.
  //   2. GC job 1 collects normal file A (below 25) into relocation file R
  //      (for example 30, above 25).
  //   3. A compaction drops one of the two values in R, so R is half garbage.
  //   4. GC job 2 selects R and pauses before it installs.
  //   5. The flush installs its coarse SST (frontier 25). R is now at or above
  //      the frontier.
  //   6. GC job 2 installs: R is collected, with no stale job and no assert.
  Options options = IndirectBlobGCOptions();
  // Indirect blob GC relocates live values only when blob GC is on. Auto
  // compaction stays off, so GC runs only when the test calls it.
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .back()
                              ->GetBlobFileNumber();
  // Keys 2 and 3 stay live in A. Key 2 is deleted by an L0 SST that the test
  // compacts after GC job 1.
  ASSERT_OK(Delete(IndirectBlobGCKey(0)));
  ASSERT_OK(Delete(IndirectBlobGCKey(1)));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  ASSERT_OK(Delete(IndirectBlobGCKey(2)));
  ASSERT_OK(Flush());

  std::atomic<bool> pause_flush{true};
  std::atomic<bool> pause_gc{false};
  std::atomic<int> stale_installs{0};
  SetUpCoarsePinRace(&pause_flush, &pause_gc, &stale_installs);
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string flush_key = "flush-key";
  const std::string flush_value(4096, 'f');
  ASSERT_NO_FATAL_FAILURE(StartPausedCoarseFlush(flush_key, flush_value));

  // GC job 1 allocates R after the flush took its blob file number, so R is
  // above it.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  const uint64_t relocation_file = RouteTarget(origin);
  ASSERT_NE(relocation_file, kInvalidBlobFileNumber);
  ASSERT_NO_FATAL_FAILURE(CompactL0AndL1IntoL1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_FALSE(IsCoarsePinned(relocation_file));

  pause_gc = true;
  Status gc_status;
  port::Thread gc_thread([&]() {
    gc_status = dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {relocation_file});
  });
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:WaitGcPaused");
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:ResumeFlush");
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  // The coarse SST of the flush is installed, and R is at or above its
  // frontier.
  ASSERT_NE(
      cfd->current()->storage_info()->OldestCoarseIndirectOriginFileNumber(),
      kInvalidBlobFileNumber);
  ASSERT_TRUE(IsCoarsePinned(relocation_file));
  ASSERT_FALSE(IsCoarsePinned(origin));
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:ResumeGc");
  gc_thread.join();

  ASSERT_OK(gc_status);
  ASSERT_EQ(stale_installs.load(), 0);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  // R is collected: its live value moved to a new relocation file, and the
  // route of A now points to that file.
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobRelocationFileMetaData(relocation_file), nullptr);
  const uint64_t new_target = RouteTarget(origin);
  ASSERT_NE(new_target, kInvalidBlobFileNumber);
  ASSERT_NE(new_target, relocation_file);
  ASSERT_NE(storage->GetBlobRelocationFileMetaData(new_target), nullptr);
  const size_t live_key = kIndirectBlobGCKeyCount - 1;
  ASSERT_EQ(Get(IndirectBlobGCKey(live_key)), IndirectBlobGCValue(live_key));
  ASSERT_EQ(Get(IndirectBlobGCKey(2)), "NOT_FOUND");
  ASSERT_EQ(Get(flush_key), flush_value);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Reopen(options);
  ASSERT_EQ(Get(IndirectBlobGCKey(live_key)), IndirectBlobGCValue(live_key));
  ASSERT_EQ(Get(flush_key), flush_value);
}

TEST_F(DBBlobBasicTest, IndirectBlobGCNormalInputPinnedByCoarseFlushIsStale) {
  // A normal input that becomes coarse pinned while a GC job runs makes the
  // job stale: the install check returns TryAgain and nothing is installed.
  // The coarse SST may reference the input, so GC must not move it. It is a
  // normal race, not a broken invariant, so a debug build does not assert.
  //   1. A flush takes its blob file number (for example 25) and pauses.
  //   2. An L0 to L0 compaction with compaction-time blob GC moves 4 values
  //      into a new normal blob file N (for example 28, above 25). Its output
  //      is a coarse L0 SST, because compaction-time blob GC rewrites an
  //      indirect value only into coarse L0 output. An exact L1 SST below the
  //      key range, written first, makes this compaction not bottommost,
  //      because a bottommost compaction writes exact output.
  //   3. A second compaction, without blob GC, writes the L0 and L1 SSTs as
  //      one exact L1 SST and drops 2 of the 4 values, so N is half garbage
  //      and no coarse SST is left.
  //   4. GC job 1 selects N and pauses before it installs.
  //   5. The flush installs its coarse SST (frontier 25), which pins N.
  //   6. GC job 1 is stale and installs nothing.
  //   7. When the coarse SST is rewritten as an exact SST, the pin goes away
  //      and GC job 2 collects N.
  Options options = IndirectBlobGCOptions();
  // Indirect blob GC relocates live values only when blob GC is on. Auto
  // compaction stays off, so GC runs only when the test calls it.
  options.enable_blob_garbage_collection = true;
  DestroyAndReopen(options);
  // The L1 SST covers the key range of the L0 SSTs: "key" sorts before "key0",
  // and "key9" sorts after "key3".
  ASSERT_OK(Put("key", "low"));
  ASSERT_OK(Put("key9", "high"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  for (size_t i = 0; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_OK(Put(IndirectBlobGCKey(i), IndirectBlobGCValue(i)));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t flushed_blob_file = cfd->current()
                                         ->storage_info()
                                         ->GetBlobFiles()
                                         .back()
                                         ->GetBlobFileNumber();
  std::string value_sst;
  {
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_EQ(metadata.levels[0].files.size(), 1U);
    value_sst = metadata.levels[0].files.front().name;
  }
  ASSERT_OK(Delete(IndirectBlobGCKey(0)));
  ASSERT_OK(Delete(IndirectBlobGCKey(1)));
  ASSERT_OK(Flush());

  std::atomic<bool> pause_flush{true};
  std::atomic<bool> pause_gc{false};
  std::atomic<int> stale_installs{0};
  SetUpCoarsePinRace(&pause_flush, &pause_gc, &stale_installs);
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string flush_key = "flush-key";
  const std::string flush_value(4096, 'f');
  ASSERT_NO_FATAL_FAILURE(StartPausedCoarseFlush(flush_key, flush_value));

  // Compaction-time blob GC with age cutoff 1.0 (every blob file is old
  // enough) moves every value of the first L0 SST into a new blob file N,
  // which is numbered above the flush's blob file.
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"blob_garbage_collection_age_cutoff", "1.0"}}));
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {value_sst}, /*level=*/0));
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  const uint64_t input = storage->GetBlobFiles().back()->GetBlobFileNumber();
  ASSERT_GT(input, flushed_blob_file);
  ASSERT_TRUE(storage->GetBlobFileMetaData(input)->IsIndirectOrigin());
  // Drop keys 0 and 1, so half of N is garbage.
  ASSERT_NO_FATAL_FAILURE(CompactL0AndL1IntoL1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_FALSE(IsCoarsePinned(input));

  pause_gc = true;
  Status gc_status;
  port::Thread gc_thread([&]() {
    gc_status = dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {input});
  });
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:WaitGcPaused");
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:ResumeFlush");
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_TRUE(IsCoarsePinned(input));
  TEST_SYNC_POINT("DBBlobBasicTest::CoarsePinRace:ResumeGc");
  gc_thread.join();

  // The job is stale (TryAgain) and installs nothing: N keeps its values and
  // has no route.
  ASSERT_EQ(gc_status.code(), Status::Code::kTryAgain) << gc_status.ToString();
  ASSERT_EQ(stale_installs.load(), 1);
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_TRUE(HasBlobFile(input));
  ASSERT_EQ(RouteTarget(input), kInvalidBlobFileNumber);
  for (size_t i = 2; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_EQ(Get(IndirectBlobGCKey(i)), IndirectBlobGCValue(i));
  }
  ASSERT_EQ(Get(IndirectBlobGCKey(0)), "NOT_FOUND");
  ASSERT_EQ(Get(flush_key), flush_value);

  // Rewriting the coarse L0 SST as an exact SST removes the pin, and a later
  // job collects N.
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_FALSE(IsCoarsePinned(input));
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {input}));
  ASSERT_EQ(stale_installs.load(), 1);
  ASSERT_FALSE(HasBlobFile(input));
  ASSERT_NE(RouteTarget(input), kInvalidBlobFileNumber);
  for (size_t i = 2; i < kIndirectBlobGCKeyCount; ++i) {
    ASSERT_EQ(Get(IndirectBlobGCKey(i)), IndirectBlobGCValue(i));
  }
  ASSERT_EQ(Get(flush_key), flush_value);
}

TEST_F(DBBlobBasicTest, BlobRelocationRouteSurvivesReplayAndManifestSnapshot) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);
  const std::string key = "key";
  const std::string expected = "relocated-value";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number =
      storage->GetBlobFiles().front()->GetBlobFileNumber();
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();

  // An old blob file G that indirect blob GC already collected into relocation
  // file R: a reference to G (generation == origin == G, so flush output can
  // hold it) is read through route[G].
  dbfull()->TEST_LockMutex();
  const uint64_t routed_generation = version_set->NewFileNumber();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const std::vector<RelocationTestRecord> records{
      {origin_file_number, original_value_offset, expected, kNoCompression},
      {routed_generation, original_value_offset, expected, kNoCompression}};
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number, records, &metadata, &relocation_file_size);

  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(routed_generation, relocation_file_number));
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  {
    std::string blob_index;
    BlobIndex::EncodeIndirectBlob(
        &blob_index, routed_generation,
        {.origin_file_number = routed_generation,
         .original_value_offset = original_value_offset,
         .stored_value_size = expected.size(),
         .compression = kNoCompression});
    WriteBatch batch;
    ASSERT_OK(
        WriteBatchInternal::PutBlobIndex(&batch, 0, "routed", blob_index));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Flush());
  }
  const std::string key_through_route = "routed";

  // Reopen once from incremental records, then rewrite the MANIFEST and reopen
  // again from the complete state snapshot.
  Close();
  Reopen(options);
  ASSERT_EQ(Get(key_through_route), expected);
  VersionEdit snapshot;
  snapshot.SetColumnFamily(/*column_family_id=*/0);
  ASSERT_OK(ApplyVersionEdit(&snapshot, /*new_descriptor_log=*/true));
  Close();
  Reopen(options);

  // A checkpoint copies the relocation file together with the MANIFEST that
  // names it. After the origin file is deleted from the checkpoint, the
  // checkpoint still reads the value through the route.
  const std::string checkpoint_path = dbname_ + "_relocation_checkpoint";
  {
    Checkpoint* raw_checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
    std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
    ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_path));
  }
  ASSERT_OK(
      env_->FileExists(BlobFileName(checkpoint_path, relocation_file_number)));
  ASSERT_OK(
      env_->DeleteFile(BlobFileName(checkpoint_path, origin_file_number)));
  {
    std::unique_ptr<DB> checkpoint_db;
    ASSERT_OK(DB::Open(options, checkpoint_path, &checkpoint_db));
    std::string value;
    ASSERT_OK(checkpoint_db->Get(ReadOptions(), key_through_route, &value));
    ASSERT_EQ(value, expected);
  }
  ASSERT_OK(DestroyDB(checkpoint_path, options));

  // Reads must use the route, not the origin file. Delete the indirect-origin
  // file after recovery, then check that Get, MultiGet and an iterator all
  // still return the value.
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, origin_file_number)));
  ASSERT_EQ(Get(key_through_route), expected);

  const std::array<Slice, 1> keys{{key_through_route}};
  std::array<PinnableSlice, 1> values;
  std::array<Status, 1> statuses;
  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), keys.size(),
                keys.data(), values.data(), statuses.data());
  ASSERT_OK(statuses.front());
  ASSERT_EQ(values.front(), expected);

  std::unique_ptr<Iterator> iterator(db_->NewIterator(ReadOptions()));
  iterator->Seek(key_through_route);
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), key_through_route);
  ASSERT_EQ(iterator->value(), expected);
  ASSERT_OK(iterator->status());
}

TEST_F(DBBlobBasicTest, BlobFileRetirementSurvivesReplayAndManifestSnapshot) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);
  const std::string key = "key";
  const std::string expected = "relocated-value";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Flush());
  // Write a second blob file whose only value is then deleted. After a
  // compaction that rewrites every SST, no SST uses that file. The file still
  // stays in the Version, because an indirect-origin blob file stays until a
  // blob file retirement record removes it.
  ASSERT_OK(Put("doomed", "doomed-value"));
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("doomed"));
  ASSERT_OK(Flush());
  {
    CompactRangeOptions rewrite_all;
    rewrite_all.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(rewrite_all, nullptr, nullptr));
  }

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobFiles().size(), 2U);
  const uint64_t origin_file_number =
      storage->GetBlobFiles().front()->GetBlobFileNumber();
  const uint64_t empty_file_number =
      storage->GetBlobFiles().back()->GetBlobFileNumber();
  ASSERT_TRUE(storage->GetBlobFiles().front()->IsIndirectOrigin());
  ASSERT_TRUE(storage->GetBlobFiles().back()->IsIndirectOrigin());
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();

  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const std::vector<RelocationTestRecord> records{
      {origin_file_number, original_value_offset, expected, kNoCompression}};
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number, records, &metadata, &relocation_file_size);

  // The test writes by hand an edit with the same form as an indirect blob GC
  // install edit, in one record batch. It adds relocation file
  // relocation_file_number, routes origin_file_number to it, and records the
  // blob file retirement of origin_file_number. It also records the blob file
  // retirement of empty_file_number with no route, because no SST uses that
  // file.
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(origin_file_number, relocation_file_number));
  install.RetireBlobFile(origin_file_number);
  install.RetireBlobFile(empty_file_number);
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  // After its blob file retirement, this MANIFEST rejects adding the collected
  // file back.
  {
    VersionEdit readd;
    readd.SetColumnFamily(cfd->GetID());
    readd.AddBlobFile(origin_file_number, /*total_blob_count=*/1,
                      /*total_blob_bytes=*/10, /*checksum_method=*/{},
                      /*checksum_value=*/{}, /*is_indirect_origin=*/true);
    ASSERT_TRUE(
        ApplyVersionEdit(&readd, /*new_descriptor_log=*/false).IsCorruption());
  }

  const auto check = [&]() {
    const VersionStorageInfo* current = dbfull()
                                            ->GetVersionSet()
                                            ->GetColumnFamilySet()
                                            ->GetDefault()
                                            ->current()
                                            ->storage_info();
    ASSERT_EQ(current->GetBlobFileMetaData(origin_file_number), nullptr);
    ASSERT_EQ(current->GetBlobFileMetaData(empty_file_number), nullptr);
    ASSERT_EQ(current->GetBlobRelocationRouteTarget(origin_file_number),
              relocation_file_number);
    ASSERT_EQ(current->GetBlobRelocationRouteTarget(empty_file_number),
              kInvalidBlobFileNumber);
    ASSERT_EQ(Get(key), expected);
  };
  check();
  // Reopen from incremental records, then from a MANIFEST snapshot, without
  // the collected files (the DB may have deleted them already).
  Close();
  for (uint64_t file_number : {origin_file_number, empty_file_number}) {
    const Status deleted = env_->DeleteFile(BlobFileName(dbname_, file_number));
    ASSERT_TRUE(deleted.ok() || deleted.IsNotFound()) << deleted.ToString();
  }
  Reopen(options);
  check();
  VersionEdit snapshot;
  snapshot.SetColumnFamily(/*column_family_id=*/0);
  ASSERT_OK(ApplyVersionEdit(&snapshot, /*new_descriptor_log=*/true));
  Close();
  Reopen(options);
  check();

  // SSTs still hold the reference with the collected file's number as its
  // generation number. A compaction that drops the reference finds a route for
  // that number in its input Version. So it writes no garbage record
  // (BlobFileGarbage) for the collected file, and the compaction succeeds.
  ASSERT_OK(Put(key, "overwritten"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_EQ(Get(key), "overwritten");
}

TEST_F(DBBlobBasicTest, CompactionPickedBeforeRetirementInstallsAfterIt) {
  // A compaction is picked while blob file F is live, and it drops a reference
  // to F. Before the compaction installs, an indirect blob GC install edit
  // records the blob file retirement of F and routes F to relocation file R.
  // The compaction's garbage for F is ignored, and its install succeeds.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  const std::string key = "key";
  const std::string expected = "relocated-value";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Put("other", "other-value"));
  ASSERT_OK(Flush());
  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  const uint64_t other_value_offset = original_value_offset + expected.size() +
                                      BlobLogRecord::kHeaderSize +
                                      std::string("other").size();
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, expected, kNoCompression},
       {origin_file_number, other_value_offset, "other-value", kNoCompression}},
      &metadata, &relocation_file_size);

  // The compaction drops the old value of "key".
  ASSERT_OK(Put(key, "overwritten"));
  ASSERT_OK(Flush());
  port::Mutex sync_mutex;
  port::CondVar sync_cv(&sync_mutex);
  bool picked = false;
  bool installed = false;
  SyncPoint::GetInstance()->SetCallBack("CompactionJob::Run():Start",
                                        [&](void*) {
                                          MutexLock lock(&sync_mutex);
                                          picked = true;
                                          sync_cv.SignalAll();
                                          while (!installed) {
                                            sync_cv.Wait();
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  // Force a rewrite, so the compaction runs and drops the old value.
  std::thread compaction([&]() {
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  });
  {
    MutexLock lock(&sync_mutex);
    while (!picked) {
      sync_cv.Wait();
    }
  }
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(origin_file_number, relocation_file_number));
  install.RetireBlobFile(origin_file_number);
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  {
    MutexLock lock(&sync_mutex);
    installed = true;
    sync_cv.SignalAll();
  }
  compaction.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Get(key), "overwritten");
  ASSERT_EQ(Get("other"), "other-value");
  ASSERT_EQ(
      cfd->current()->storage_info()->GetBlobFileMetaData(origin_file_number),
      nullptr);
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryRollsBackRetirement) {
  // An indirect blob GC install edit records the blob file retirement of blob
  // file F and routes F to relocation file R. When R is missing at a
  // best-efforts open, recovery drops the whole edit: F is live again and reads
  // use it.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  const std::string key = "key";
  const std::string expected = "value-in-origin";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Flush());
  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const uint64_t origin_file_number = cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, expected, kNoCompression}},
      &metadata, &relocation_file_size);
  // Keep a copy of F: the DB may delete it once its blob file retirement is
  // installed.
  const std::string origin_path = BlobFileName(dbname_, origin_file_number);
  const std::string origin_copy = origin_path + ".copy";
  CopyFile(origin_path, origin_copy);

  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(origin_file_number, relocation_file_number));
  install.RetireBlobFile(origin_file_number);
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  Close();

  const Status deleted = env_->DeleteFile(origin_path);
  ASSERT_TRUE(deleted.ok() || deleted.IsNotFound()) << deleted.ToString();
  ASSERT_OK(env_->RenameFile(origin_copy, origin_path));
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, relocation_file_number)));
  options.best_efforts_recovery = true;
  Reopen(options);
  const VersionStorageInfo* storage = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->current()
                                          ->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(origin_file_number), nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(origin_file_number),
            kInvalidBlobFileNumber);
  ASSERT_EQ(storage->GetBlobRelocationFileMetaData(relocation_file_number),
            nullptr);
  ASSERT_EQ(Get(key), expected);
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFallbackPastGcOfNonOldestBlob) {
  // Best-efforts recovery (without best_efforts_blob_db_repair) falls back to
  // the newest point in the MANIFEST that it accepts as complete. In a column
  // family with the blob indirection format fence, a point is complete only
  // when every blob file that it lists exists. The base rule (a missing blob
  // file below the smallest oldest_blob_file_number of the SSTs, or linked
  // only to missing L0 files, is not needed) does not hold there: indirect
  // blob GC deletes its input files without rewriting the SSTs that reference
  // them.
  //
  // In this example, blob file B1 holds "a1" and "b1", and blob file B2 holds
  // "a2", "b2" and some deleted keys. A full compaction writes two SSTs, one
  // with "a1" and "a2" and one with "b1" and "b2". B1 is the oldest blob file
  // of both SSTs, so no SST links B2. Indirect blob GC moves the live values
  // of B2 to relocation file R and deletes B2. Then the newest point is made
  // unusable:
  // - kDeleteRelocationFile: R is deleted, so the point after the GC edit
  //   needs a missing relocation file.
  // - kTruncateManifest: the MANIFEST is cut right before the GC edit.
  // The point before the GC edit lists B2, which is gone from disk, so
  // recovery does not accept it. The points before the compaction miss the
  // flushed SSTs that the compaction deleted. So recovery falls back to the
  // first point, an empty DB: every read is NotFound, never Corruption.
  enum class Variant { kDeleteRelocationFile, kTruncateManifest };
  for (const Variant variant :
       {Variant::kDeleteRelocationFile, Variant::kTruncateManifest}) {
    SCOPED_TRACE(variant == Variant::kDeleteRelocationFile
                     ? "kDeleteRelocationFile"
                     : "kTruncateManifest");
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.enable_blob_garbage_collection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    // Cut compaction output at each change of the first key byte, so the
    // "a*" keys and the "b*" keys go to different SSTs.
    options.sst_partitioner_factory = NewSstPartitionerFixedPrefixFactory(1);
    DestroyAndReopen(options);

    const std::string value_a2(1024, '2');
    const std::string value_b2(1024, '3');
    ASSERT_OK(Put("a1", "value-a1"));
    ASSERT_OK(Put("b1", "value-b1"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("a2", value_a2));
    ASSERT_OK(Put("b2", value_b2));
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put("c" + std::to_string(i), std::string(1024, 'g')));
    }
    ASSERT_OK(Flush());
    std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_EQ(blob_files.size(), 2U);
    const uint64_t b1 = blob_files[0];
    const uint64_t b2 = blob_files[1];
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Delete("c" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(BuildExactSstAtLevel1());
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    ASSERT_EQ(NumTableFilesAtLevel(1), 2);

    ColumnFamilyData* cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    {
      const VersionStorageInfo* storage = cfd->current()->storage_info();
      for (const FileMetaData* file : storage->LevelFiles(1)) {
        ASSERT_EQ(file->oldest_blob_file_number, b1);
      }
      const auto b2_meta = storage->GetBlobFileMetaData(b2);
      ASSERT_NE(b2_meta, nullptr);
      ASSERT_TRUE(b2_meta->GetLinkedSsts().empty());
    }

    const uint64_t manifest_number = dbfull()->TEST_Current_Manifest_FileNo();
    const std::string manifest_path =
        DescriptorFileName(dbname_, manifest_number);
    uint64_t manifest_size_before_gc = 0;
    ASSERT_OK(env_->GetFileSize(manifest_path, &manifest_size_before_gc));

    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {b2}));
    cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const uint64_t relocation =
        cfd->current()->storage_info()->GetBlobRelocationRouteTarget(b2);
    ASSERT_NE(relocation, kInvalidBlobFileNumber);
    ASSERT_EQ(dbfull()->TEST_Current_Manifest_FileNo(), manifest_number);
    // The GC edit retires B2, so B2 leaves the Version and is deleted.
    ASSERT_EQ(cfd->current()->storage_info()->GetBlobFileMetaData(b2), nullptr);
    DeleteObsoleteFilesAfterCensus();
    ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, b2)).IsNotFound());
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, relocation)));
    ASSERT_EQ(Get("a2"), value_a2);
    ASSERT_EQ(Get("b2"), value_b2);
    Close();

    if (variant == Variant::kDeleteRelocationFile) {
      ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, relocation)));
    } else {
      ASSERT_OK(
          test::TruncateFile(env_, manifest_path, manifest_size_before_gc));
    }

    options.best_efforts_recovery = true;
    ASSERT_OK(TryReopen(options));
    for (const char* key : {"a1", "b1", "a2", "b2"}) {
      SCOPED_TRACE(key);
      std::string value;
      const Status s = db_->Get(ReadOptions(), key, &value);
      ASSERT_TRUE(s.IsNotFound()) << s.ToString();
    }
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->SeekToFirst();
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    ASSERT_TRUE(GetBlobFileNumbers().empty());
  }
}

TEST_F(DBBlobBasicTest, PinnedOldVersionReadsReplacedBlobMetadata) {
  // The file table of a Version does not own its blob file entries; the
  // Version's blob file vector does. An iterator pins an old Version; later
  // Versions replace the metadata of its blob file (new links) and the
  // Versions in between are freed. The pinned Version still reads through
  // its own entries (checked by the sanitizers).
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Put("b", "value-b"));
  ASSERT_OK(Flush());
  const uint64_t blob_file_number = dbfull()
                                        ->GetVersionSet()
                                        ->GetColumnFamilySet()
                                        ->GetDefault()
                                        ->current()
                                        ->storage_info()
                                        ->GetBlobFiles()
                                        .front()
                                        ->GetBlobFileNumber();
  // The iterator does not see "old-a", so a compaction can drop it and add
  // garbage to the blob file.
  ASSERT_OK(Put("a", "new-a"));
  std::unique_ptr<Iterator> iterator(db_->NewIterator(ReadOptions()));
  // Keep only a copy of the links: holding the metadata here would keep it
  // alive.
  const BlobFileMetaData::LinkedSsts pinned_links =
      dbfull()
          ->GetVersionSet()
          ->GetColumnFamilySet()
          ->GetDefault()
          ->current()
          ->storage_info()
          ->GetBlobFileMetaData(blob_file_number)
          ->GetLinkedSsts();
  // Each forced compaction rewrites every SST, so each new Version links the
  // blob file from a new SST.
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Flush());
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_OK(Put("c" + std::to_string(i), "value-c"));
  }
  const std::shared_ptr<BlobFileMetaData> current_metadata =
      dbfull()
          ->GetVersionSet()
          ->GetColumnFamilySet()
          ->GetDefault()
          ->current()
          ->storage_info()
          ->GetBlobFileMetaData(blob_file_number);
  // Compaction rewrote the SSTs that link the blob file, so later Versions
  // have new metadata for it.
  ASSERT_NE(current_metadata, nullptr);
  ASSERT_NE(current_metadata->GetLinkedSsts(), pinned_links);

  iterator->Seek("b");
  ASSERT_TRUE(iterator->Valid());
  ASSERT_EQ(iterator->key(), "b");
  ASSERT_EQ(iterator->value(), "value-b");
  ASSERT_OK(iterator->status());
}

TEST_F(DBBlobBasicTest,
       BestEffortsRecoveryMissingRelocationFileUsesPriorVersion) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);
  const std::string key = "key";
  const std::string expected = "original-value-remains-readable";
  ASSERT_OK(Put(key, expected));
  ASSERT_OK(Flush());

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number =
      storage->GetBlobFiles().front()->GetBlobFileNumber();
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();

  dbfull()->TEST_LockMutex();
  const uint64_t routed_generation = version_set->NewFileNumber();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, expected, kNoCompression}},
      &metadata, &relocation_file_size);

  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size));
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(routed_generation, relocation_file_number));
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));
  Close();

  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, relocation_file_number)));
  options.best_efforts_recovery = true;
  // A read-only open cannot write a new MANIFEST at the older complete Version.
  // Its fallback would differ from the state that the MANIFEST still holds, so
  // it fails instead (see VersionEditHandlerPointInTime::
  // CheckIterationResult()).
  const Status read_only_status = ReadOnlyReopen(options);
  ASSERT_TRUE(read_only_status.IsNotFound()) << read_only_status.ToString();
  ASSERT_NE(read_only_status.ToString().find(
                "Current MANIFEST requires a missing relocation file"),
            std::string::npos);
  // A read-write open falls back to the Version before the install.
  Reopen(options);
  ASSERT_EQ(Get(key), expected);

  storage = dbfull()
                ->GetVersionSet()
                ->GetColumnFamilySet()
                ->GetDefault()
                ->current()
                ->storage_info();
  ASSERT_EQ(storage->GetBlobRelocationFileMetaData(relocation_file_number),
            nullptr);
  ASSERT_EQ(storage->GetBlobRelocationRouteTarget(routed_generation),
            kInvalidBlobFileNumber);
}

TEST_F(DBBlobBasicTest, DroppedRelocationFileIsPurgedAndEvicted) {
  // A relocation file that no Version owns is deleted by PurgeObsoleteFiles(),
  // which also evicts its cached reader. The file has no blob log footer, so
  // the purge must recognize it by its prefix.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobPhysicalFile file;
  ASSERT_NO_FATAL_FAILURE(InstallOneRelocationFile(options, &file));
  const uint64_t file_number = file.open_info.file_number;
  {
    CacheHandleGuard<BlobFileReader> reader;
    ASSERT_OK(cfd->blob_file_cache()->GetRelocationFileReader(
        ReadOptions(), file, cfd->GetLatestMutableCFOptions(), &reader));
  }
  const auto reader_is_cached = [&]() {
    Cache::Handle* const handle =
        dbfull()->TEST_table_cache()->Lookup(GetSliceForKey(&file_number));
    if (handle == nullptr) {
      return false;
    }
    dbfull()->TEST_table_cache()->Release(handle);
    return true;
  };
  ASSERT_TRUE(reader_is_cached());

  VersionEdit deletion;
  deletion.SetColumnFamily(cfd->GetID());
  deletion.DeleteBlobRelocationFile(file_number);
  ASSERT_OK(ApplyVersionEdit(&deletion, /*new_descriptor_log=*/false));
  dbfull()->TEST_DeleteObsoleteFiles();
  EXPECT_FALSE(reader_is_cached());
  EXPECT_TRUE(
      env_->FileExists(BlobFileName(dbname_, file_number)).IsNotFound());
}

TEST_F(DBBlobBasicTest, ObsoleteBlobFileWithFooterIsPurgedWithoutPrefixRead) {
  // The purge reads the blob log footer of an obsolete blob file first. A file
  // with a valid footer is a finished blob file, so the purge deletes it and
  // does not also read the relocation prefix. Here a compaction drops the only
  // value of a blob file, and the purge must delete that file with no prefix
  // read.
  Options options = CurrentOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "old_value"));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> old_blob_files = GetBlobFileNumbers();
  ASSERT_EQ(old_blob_files.size(), 1U);
  const std::string old_blob_path = BlobFileName(dbname_, old_blob_files[0]);
  ASSERT_OK(Put("key", "new_value"));
  ASSERT_OK(Flush());

  std::atomic<int> prefix_reads{0};
  SyncPoint::GetInstance()->SetCallBack(
      "ShouldKeepFooterlessBlobFile:PrefixRead",
      [&](void* /*arg*/) { ++prefix_reads; });
  SyncPoint::GetInstance()->EnableProcessing();
  // The two SSTs hold the same user key with different sequence numbers, so
  // their internal key ranges do not overlap and a plain CompactRange() could
  // move both to L1 without a rewrite. kForce makes the compaction rewrite
  // them and drop the old value.
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  dbfull()->TEST_DeleteObsoleteFiles();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_TRUE(env_->FileExists(old_blob_path).IsNotFound());
  EXPECT_EQ(prefix_reads.load(), 0);
  ASSERT_EQ(Get("key"), "new_value");
}

TEST_F(DBBlobBasicTest, SmallUnownedRelocationFileIsPurged) {
  // A relocation file has no blob log footer, so the purge reads its prefix.
  // A file smaller than BlobLogHeader::kSize + BlobLogFooter::kSize is too
  // small to hold a footer, so the purge skips the footer read, but it must
  // still read the prefix and delete the file. The test writes such a file:
  // the prefix and a few bytes, under a file number that no Version owns. A
  // full-scan purge must delete it after one prefix read.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  DestroyAndReopen(options);
  dbfull()->TEST_LockMutex();
  const uint64_t file_number = dbfull()->GetVersionSet()->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  const std::string path = BlobFileName(dbname_, file_number);
  std::string contents(kBlobRelocationFilePrefix,
                       kBlobRelocationFilePrefixSize);
  contents.append("tail");
  ASSERT_LT(contents.size(), BlobLogHeader::kSize + BlobLogFooter::kSize);
  ASSERT_OK(WriteStringToFile(env_, contents, path, /*should_sync=*/true));

  std::atomic<int> prefix_reads{0};
  SyncPoint::GetInstance()->SetCallBack(
      "ShouldKeepFooterlessBlobFile:PrefixRead",
      [&](void* /*arg*/) { ++prefix_reads; });
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_DeleteObsoleteFiles();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_TRUE(env_->FileExists(path).IsNotFound());
  EXPECT_EQ(prefix_reads.load(), 1);
}

TEST_F(DBBlobBasicTest, RelocationFileListedByOneColumnFamilyIsNotPurged) {
  // The obsolete file purge is DB-wide: it keeps a .blob file while any column
  // family's Version lists the file as a blob file or as a relocation file
  // (Version::RemoveLiveFiles()). This test checks that a relocation file of
  // column family "one" stays on disk and still serves reads when column
  // family "two" puts the same file number on the obsolete list.
  //
  // Setup: "one" writes a value to blob file B. The test writes relocation
  // file R with that value and installs it in "one" like indirect blob GC
  // does: add R, route B to R, and retire B. Reads in "one" now go to R.
  //
  // Checks:
  //  1. "two" adds R and then deletes R. This destroys the relocation file
  //     metadata of "two", so R goes on the obsolete file list. The purge
  //     after the next flush checks each listed file against all Versions
  //     (VersionSet::RemoveLiveFiles()) and keeps R.
  //  2. VersionSet::RemoveLiveFiles() drops a candidate for R, the case of a
  //     column family that never listed R.
  //  3. A full-scan purge (DBImpl::TEST_DeleteObsoleteFiles() and the purge at
  //     open) uses the live file list (VersionSet::AddLiveFiles()) and keeps R
  //     too.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one", "two"}, options);
  const std::string key = "key";
  const std::string expected = "relocated-value";
  ASSERT_OK(Put(1, key, expected));
  ASSERT_OK(Flush(1));
  // A flush of "two" sets the format fence of "two".
  ASSERT_OK(Put(2, "other-key", "other-value"));
  ASSERT_OK(Flush(2));

  VersionSet* const version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* const one_cfd =
      static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  ColumnFamilyData* const two_cfd =
      static_cast<ColumnFamilyHandleImpl*>(handles_[2])->cfd();
  ASSERT_EQ(one_cfd->current()->storage_info()->GetBlobFiles().size(), 1U);
  const uint64_t origin_file_number = one_cfd->current()
                                          ->storage_info()
                                          ->GetBlobFiles()
                                          .front()
                                          ->GetBlobFileNumber();
  const uint64_t original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, one_cfd->GetID(),
      relocation_file_number,
      {{origin_file_number, original_value_offset, expected, kNoCompression}},
      &metadata, &relocation_file_size);
  const BlobRelocationFileAddition addition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size);

  VersionEdit install;
  install.SetColumnFamily(one_cfd->GetID());
  install.AddBlobRelocationFile(addition);
  install.SetBlobRelocationRoute(
      BlobRelocationRoute(origin_file_number, relocation_file_number));
  install.RetireBlobFile(origin_file_number);
  ASSERT_OK(ApplyVersionEdit(one_cfd, &install, /*new_descriptor_log=*/false));
  ASSERT_EQ(Get(1, key), expected);

  const std::string relocation_path =
      BlobFileName(dbname_, relocation_file_number);

  // Check 1: "two" lists R, then deletes R.
  //
  // In "two", R has no route and no SST uses it, so R holds no live value. The
  // background census job can then list R as a file to remove, and indirect
  // blob GC can remove R from "two" before the deletion edit below. Then the
  // deletion edit would fail, because R is no longer live in "two". The test
  // calls PauseBackgroundWork() so that no census job and no GC job runs
  // between the two edits. PauseBackgroundWork() also waits for the jobs that
  // already run.
  ASSERT_OK(db_->PauseBackgroundWork());
  {
    VersionEdit two_addition;
    two_addition.SetColumnFamily(two_cfd->GetID());
    two_addition.AddBlobRelocationFile(addition);
    ASSERT_OK(ApplyVersionEdit(two_cfd, &two_addition,
                               /*new_descriptor_log=*/false));
    VersionEdit two_deletion;
    two_deletion.SetColumnFamily(two_cfd->GetID());
    two_deletion.DeleteBlobRelocationFile(relocation_file_number);
    ASSERT_OK(ApplyVersionEdit(two_cfd, &two_deletion,
                               /*new_descriptor_log=*/false));
  }
  ASSERT_OK(db_->ContinueBackgroundWork());
  ASSERT_EQ(two_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                relocation_file_number),
            nullptr);
  // The flush job runs the purge that is not a full scan, and
  // TEST_WaitForBackgroundWork() waits until that purge is done.
  ASSERT_OK(Put(0, "flush-key", "flush-value"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(env_->FileExists(relocation_path));
  ASSERT_NE(one_cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                relocation_file_number),
            nullptr);
  ASSERT_EQ(Get(1, key), expected);

  // Check 2: a candidate for R from a column family that never listed R.
  {
    std::vector<ObsoleteFileInfo> sst_candidates;
    std::vector<ObsoleteBlobFileInfo> blob_candidates;
    blob_candidates.emplace_back(relocation_file_number, dbname_);
    dbfull()->TEST_LockMutex();
    version_set->RemoveLiveFiles(sst_candidates, blob_candidates);
    dbfull()->TEST_UnlockMutex();
    ASSERT_TRUE(blob_candidates.empty());
  }

  // Check 3: the full-scan purges keep R, and after the reopen the value reads
  // from R with a new reader.
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_OK(env_->FileExists(relocation_path));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "one", "two"}, options);
  ASSERT_OK(env_->FileExists(relocation_path));
  ASSERT_EQ(Get(1, key), expected);
}

TEST_F(DBBlobBasicTest, KeptObsoleteRelocationFileReaderIsEvicted) {
  // The purge keeps an obsolete relocation file when it cannot read the file's
  // prefix (here an injected I/O error). The file has then left the obsolete
  // list, but its cached reader is still evicted.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobPhysicalFile file;
  ASSERT_NO_FATAL_FAILURE(InstallOneRelocationFile(options, &file));
  const uint64_t file_number = file.open_info.file_number;
  {
    CacheHandleGuard<BlobFileReader> reader;
    ASSERT_OK(cfd->blob_file_cache()->GetRelocationFileReader(
        ReadOptions(), file, cfd->GetLatestMutableCFOptions(), &reader));
  }
  const auto reader_is_cached = [&]() {
    Cache::Handle* const handle =
        dbfull()->TEST_table_cache()->Lookup(GetSliceForKey(&file_number));
    if (handle == nullptr) {
      return false;
    }
    dbfull()->TEST_table_cache()->Release(handle);
    return true;
  };
  ASSERT_TRUE(reader_is_cached());

  SyncPoint::GetInstance()->SetCallBack(
      "ShouldKeepFooterlessBlobFile:PrefixRead", [](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  VersionEdit deletion;
  deletion.SetColumnFamily(cfd->GetID());
  deletion.DeleteBlobRelocationFile(file_number);
  ASSERT_OK(ApplyVersionEdit(&deletion, /*new_descriptor_log=*/false));
  dbfull()->TEST_DeleteObsoleteFiles();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(env_->FileExists(BlobFileName(dbname_, file_number)));
  EXPECT_FALSE(reader_is_cached());
}

TEST_F(DBBlobBasicTest, RelocationPinDoesNotBlockVersionRelease) {
  // A relocation file open with pin_blob_relocation_location_blocks holds the
  // stripe mutex of its file in the blob file cache while it reads the
  // location blocks. The release of a Version that drops the same file runs
  // the file's deleter under the DB mutex. The deleter must not wait for that
  // stripe mutex: here the open waits inside the pin until the release is
  // done, so a deleter that waited would never finish.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  BlobPhysicalFile file;
  ASSERT_NO_FATAL_FAILURE(InstallOneRelocationFile(options, &file));
  const uint64_t relocation_file_number = file.open_info.file_number;
  std::shared_ptr<BlobRelocationFileMetaData> installed =
      cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
          relocation_file_number);
  ASSERT_NE(installed, nullptr);
  // The deleter runs when the last owner of the metadata goes away, so the
  // test keeps only a weak pointer.
  const std::weak_ptr<BlobRelocationFileMetaData> weak_installed = installed;
  installed.reset();

  std::promise<void> pin_started;
  std::promise<void> release_done;
  std::shared_future<void> release_done_future = release_done.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "BlobRelocationFileReader::Open:PinLocationBlocks", [&](void*) {
        pin_started.set_value();
        release_done_future.wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  MutableCFOptions pin_options(options);
  pin_options.pin_blob_relocation_location_blocks = true;
  Status open_status;
  std::thread opener([&]() {
    CacheHandleGuard<BlobFileReader> reader;
    open_status = cfd->blob_file_cache()->GetRelocationFileReader(
        ReadOptions(), file, pin_options, &reader);
  });
  pin_started.get_future().wait();

  // Drop the file from the current Version. No SuperVersion holds the Version
  // that added the file, so LogAndApply() releases it under the DB mutex when
  // it replaces it.
  VersionEdit deletion;
  deletion.SetColumnFamily(cfd->GetID());
  deletion.DeleteBlobRelocationFile(relocation_file_number);
  const Status deletion_status =
      ApplyVersionEdit(&deletion, /*new_descriptor_log=*/false);
  release_done.set_value();
  opener.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(deletion_status);
  ASSERT_OK(open_status);
  EXPECT_TRUE(weak_installed.expired());
}

TEST_F(DBBlobBasicTest, BlobRelocationDeletionIsElidedFromManifestSnapshot) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* cfd = version_set->GetColumnFamilySet()->GetDefault();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  Options relocation_options = options;
  relocation_options.cf_paths.clear();
  relocation_options.cf_paths.emplace_back(dbname_, /*target_size=*/0);
  BlockBasedTableOptions table_options;
  relocation_options.table_factory.reset(
      NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  BlobRelocationFileMetadata metadata;
  uint64_t relocation_file_size = 0;
  WriteRelocationFileForDBTest(
      immutable_options, mutable_options, table_options, cfd->GetID(),
      relocation_file_number,
      {{/*origin_file_number=*/1, /*original_value_offset=*/11, "payload",
        kNoCompression}},
      &metadata, &relocation_file_size);

  const BlobRelocationFileAddition addition(
      relocation_file_number, relocation_file_size,
      /*checksum_method=*/std::string(), /*checksum_value=*/std::string(),
      metadata.encoded_directory, metadata.tail_size);
  VersionEdit install;
  install.SetColumnFamily(cfd->GetID());
  install.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  install.AddBlobRelocationFile(addition);
  ASSERT_OK(ApplyVersionEdit(&install, /*new_descriptor_log=*/false));

  VersionEdit retirement;
  retirement.SetColumnFamily(cfd->GetID());
  retirement.DeleteBlobRelocationFile(relocation_file_number);
  ASSERT_OK(ApplyVersionEdit(&retirement, /*new_descriptor_log=*/false));
  // Each LogAndApply builds on the current Version, which no longer lists the
  // file. So a repeated deletion in a later LogAndApply names no live file.
  const auto expect_no_live_file = [&]() {
    const Status status =
        ApplyVersionEdit(&retirement, /*new_descriptor_log=*/false);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find(
                  "Blob relocation file deletion names no live file"),
              std::string::npos)
        << status.ToString();
  };
  expect_no_live_file();

  VersionEdit rotate;
  rotate.SetColumnFamily(cfd->GetID());
  ASSERT_OK(ApplyVersionEdit(&rotate, /*new_descriptor_log=*/true));
  Close();
  Reopen(options);

  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                relocation_file_number),
            nullptr);
  expect_no_live_file();
}

TEST_F(DBBlobBasicTest, BlobIndirectionPrepopulatesOnlyStableCacheKey) {
  Options options = GetDefaultOptions();
  std::shared_ptr<Cache> blob_cache = NewLRUCache(1 << 20);
  std::shared_ptr<Cache> block_cache = NewLRUCache(1 << 20);
  options.blob_cache = blob_cache;
  BlockBasedTableOptions table_options;
  table_options.block_cache = block_cache;
  table_options.cache_index_and_filter_blocks = false;
  table_options.cache_usage_options.options_overrides.insert(
      {CacheEntryRole::kBlobCache,
       {/* charged = */ CacheEntryRoleOptions::Decision::kEnabled}});
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.prepopulate_blob_cache = PrepopulateBlobCache::kFlushOnly;
  options.statistics = CreateDBStatistics();

  Reopen(options);
  const std::string expected = "prepopulated-stable-value";
  ASSERT_OK(Put("key", expected));
  const size_t block_cache_usage_before_flush = block_cache->GetUsage();
  ASSERT_OK(Flush());
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_CACHE_ADD), 1U);
  EXPECT_GT(block_cache->GetUsage(), block_cache_usage_before_flush);

  std::atomic<int> blob_file_opens{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileReader::OpenFile:NewRandomAccessFile",
      [&blob_file_opens](void* /*arg*/) { ++blob_file_opens; });
  SyncPoint::GetInstance()->EnableProcessing();
  PinnableSlice value;
  const Status status =
      db_->Get(ReadOptions(), db_->DefaultColumnFamily(), "key", &value);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(status);
  EXPECT_EQ(value, expected);
  EXPECT_EQ(blob_file_opens.load(), 0);
  EXPECT_EQ(options.statistics->getTickerCount(BLOB_DB_CACHE_MISS), 0U);
  EXPECT_EQ(options.statistics->getTickerCount(BLOB_DB_CACHE_HIT), 1U);
}

TEST_F(DBBlobBasicTest, BlobIndirectionCacheHitSkipsResolve) {
  // A read of an indirect value looks up the stable blob cache before
  // ResolveBlobPhysicalFile(). A miss calls ResolveBlobPhysicalFile() once. A
  // hit, from Get or MultiGet, does not call it: it only checks the file table
  // (Version::CheckStableCacheHitHasFile()) and opens no file.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_cache = NewLRUCache(1 << 20);
  Reopen(options);
  ASSERT_OK(Put("key", "stable-value"));
  ASSERT_OK(Flush());
  std::atomic<int> resolves{0};
  SyncPoint::GetInstance()->SetCallBack("Version::ResolveBlobPhysicalFile",
                                        [&](void*) { ++resolves; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_EQ(Get("key"), "stable-value");
  EXPECT_EQ(resolves.load(), 1);
  resolves = 0;
  ASSERT_EQ(Get("key"), "stable-value");
  EXPECT_EQ(resolves.load(), 0);
  const Slice key("key");
  PinnableSlice value;
  Status status;
  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), 1, &key, &value,
                &status);
  ASSERT_OK(status);
  EXPECT_EQ(value, "stable-value");
  EXPECT_EQ(resolves.load(), 0);
}

TEST_F(DBBlobBasicTest, StableCacheHitChecksBlobFileInVersion) {
  // The stable blob cache key names a value by (origin file, offset), not by
  // column family. Setup: CF "a" writes a value to blob file O and reads it, so
  // the value is in the shared blob cache. CF "b" then gets a BlobIndex that
  // names the same (O, offset), written with WriteBatchInternal as a corrupt
  // index would be. O is not in CF b's Version, so reads in CF b must fail
  // with Corruption even though the cache holds the value. This covers Get and
  // MultiGet (Version::GetBlob and Version::MultiGetBlob), and the lazy reads
  // (Version::GetBlobRange and Version::MultiGetBlobLazy).
  std::shared_ptr<Cache> blob_cache = NewLRUCache(1 << 20);
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  // Required by GetEntityLazy.
  options.max_open_files = -1;
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_cache = blob_cache;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"a", "b"}, options);
  const std::string key = "key";
  const std::string value = "a-value";
  ASSERT_OK(Put(1, key, value));
  ASSERT_OK(Flush(1));
  // This read puts the value into the stable blob cache.
  ASSERT_EQ(Get(1, key), value);

  ColumnFamilyData* cfd_a =
      static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  const uint64_t origin = cfd_a->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  BlobIndex::IndirectBlobFields fields;
  fields.origin_file_number = origin;
  fields.original_value_offset =
      BlobLogHeader::kSize + BlobLogRecord::kHeaderSize + key.size();
  fields.stored_value_size = value.size();
  fields.compression = kNoCompression;
  std::string encoded;
  BlobIndex::EncodeUnflattenedIndirectBlob(&encoded, fields);
  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::PutBlobIndex(&batch, 2, "foreign", encoded));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(Flush(2));
  // The lazy reads below need an entity with a blob column (a plain value is
  // read at once by GetEntityLazy()). One SST must not hold the same blob
  // reference twice, so the entity goes to a second SST.
  WriteBatch entity_batch;
  BlobIndex foreign_index;
  ASSERT_OK(foreign_index.DecodeFrom(encoded));
  std::string entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(WideColumns{{"data", ""}},
                                                 {{0, foreign_index}}, entity));
  ASSERT_OK(WriteBatchInternal::PutEntitySerialized(&entity_batch, 2,
                                                    "foreign_entity", entity));
  ASSERT_OK(db_->Write(WriteOptions(), &entity_batch));
  ASSERT_OK(Flush(2));
  ColumnFamilyData* cfd_b =
      static_cast<ColumnFamilyHandleImpl*>(handles_[2])->cfd();
  ASSERT_EQ(cfd_b->current()->storage_info()->GetBlobFileMetaData(origin),
            nullptr);

  PinnableSlice result;
  Status s = db_->Get(ReadOptions(), handles_[2], "foreign", &result);
  ASSERT_EQ(s.code(), Status::kCorruption) << s.ToString();
  EXPECT_NE(s.ToString().find("Invalid indirect blob physical file"),
            std::string::npos)
      << s.ToString();

  std::array<Slice, 1> keys{{"foreign"}};
  std::array<PinnableSlice, 1> values;
  std::array<Status, 1> statuses;
  db_->MultiGet(ReadOptions(), handles_[2], keys.size(), keys.data(),
                values.data(), statuses.data());
  ASSERT_EQ(statuses[0].code(), Status::kCorruption) << statuses[0].ToString();

  // Lazy reads of the entity's blob column. A single strict range read goes
  // through Version::GetBlobRange. A batch of reads over a MultiGetEntityLazy
  // result goes through Version::MultiGetBlobLazy.
  LazyWideColumns lazy;
  ASSERT_OK(
      db_->GetEntityLazy(ReadOptions(), handles_[2], "foreign_entity", &lazy));
  ASSERT_EQ(lazy.size(), 1U);
  PinnableSlice range;
  s = lazy.ResolveColumnRange(lazy[0], /*offset=*/1, /*length=*/3, &range);
  ASSERT_EQ(s.code(), Status::kCorruption) << s.ToString();

  const std::array<Slice, 1> lazy_keys{{"foreign_entity"}};
  LazyWideColumnsBatch lazy_batch;
  std::array<Status, 1> lazy_get_statuses;
  db_->MultiGetEntityLazy(ReadOptions(), handles_[2], lazy_keys.size(),
                          lazy_keys.data(), &lazy_batch,
                          lazy_get_statuses.data());
  ASSERT_OK(lazy_get_statuses[0]);
  ASSERT_EQ(lazy_batch.size(), 1U);
  std::array<PinnableSlice, 2> lazy_results;
  std::array<Status, 2> lazy_statuses;
  std::array<LazyColumnReadRequest, 2> reads;
  for (size_t i = 0; i < reads.size(); ++i) {
    reads[i].column = &lazy_batch[0][0];
    reads[i].offset = i;
    reads[i].length = 3;
    reads[i].result = &lazy_results[i];
    reads[i].status = &lazy_statuses[i];
  }
  ASSERT_OK(lazy_batch.MultiResolve(reads.size(), reads.data()));
  for (const Status& lazy_status : lazy_statuses) {
    ASSERT_EQ(lazy_status.code(), Status::kCorruption)
        << lazy_status.ToString();
  }

  // CF a still reads its value from the cache.
  ASSERT_EQ(Get(1, key), value);
}

TEST_F(DBBlobBasicTest, BlobIndirectionMultiGetReadsOnlyCacheMisses) {
  // MultiGet looks up every indirect value in the stable blob cache first. A
  // hit is filled at once; only the misses are grouped by file and read. Each
  // key is looked up in the cache once.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.blob_cache = NewLRUCache(1 << 20);
  options.statistics = CreateDBStatistics();
  Reopen(options);
  constexpr int kKeys = 8;
  std::vector<std::string> keys;
  std::vector<std::string> expected;
  for (int i = 0; i < kKeys; ++i) {
    keys.push_back("key" + std::to_string(i));
    expected.push_back("stable-value-" + std::to_string(i));
    ASSERT_OK(Put(keys.back(), expected.back()));
  }
  ASSERT_OK(Flush());
  // Cache the even keys.
  for (int i = 0; i < kKeys; i += 2) {
    ASSERT_EQ(Get(keys[i]), expected[i]);
  }

  Statistics* const statistics = options.statistics.get();
  const uint64_t hits = statistics->getTickerCount(BLOB_DB_CACHE_HIT);
  const uint64_t misses = statistics->getTickerCount(BLOB_DB_CACHE_MISS);
  std::atomic<size_t> file_reads{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileReader::MultiGetBlob:Requests", [&](void* arg) {
        file_reads += static_cast<std::vector<FSReadRequest>*>(arg)->size();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<Slice> key_slices(keys.begin(), keys.end());
  std::vector<PinnableSlice> values(kKeys);
  std::vector<Status> statuses(kKeys);
  ReadOptions read_options;
  read_options.fill_cache = false;
  db_->MultiGet(read_options, db_->DefaultColumnFamily(), kKeys,
                key_slices.data(), values.data(), statuses.data());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(statuses[i]) << i;
    EXPECT_EQ(values[i], expected[i]) << i;
  }
  EXPECT_EQ(statistics->getTickerCount(BLOB_DB_CACHE_HIT), hits + kKeys / 2);
  EXPECT_EQ(statistics->getTickerCount(BLOB_DB_CACHE_MISS), misses + kKeys / 2);
  EXPECT_EQ(file_reads.load(), static_cast<size_t>(kKeys / 2));
}

TEST_F(DBBlobBasicTest, BlobIndirectionWritesCompleteEmptySstMetadata) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 1024;

  Reopen(options);
  ASSERT_OK(Put("key", "inline"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  ASSERT_TRUE(dbfull()
                  ->GetVersionSet()
                  ->GetColumnFamilySet()
                  ->GetDefault()
                  ->current()
                  ->storage_info()
                  ->HasBlobIndirectionFormat());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  const std::string& encoded_descriptor =
      properties.begin()->second->blob_reference_descriptor;
  ASSERT_FALSE(encoded_descriptor.empty());

  BlobReferenceMetadataDescriptor descriptor;
  ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(encoded_descriptor,
                                                        &descriptor));
  EXPECT_TRUE(descriptor.IsEmpty());
}

namespace {

// A table reader of one SST file, opened with the table factory of the given
// options. The reader keeps a reference to the ImmutableOptions, so this
// object owns both.
class SstReaderForTest {
 public:
  Status Open(const Options& options, const std::string& path) {
    ioptions_.emplace(options);
    const MutableCFOptions moptions(options);
    const std::shared_ptr<FileSystem>& fs = options.env->GetFileSystem();
    uint64_t file_size = 0;
    Status s = fs->GetFileSize(path, IOOptions(), &file_size, /*dbg=*/nullptr);
    std::unique_ptr<FSRandomAccessFile> file;
    if (s.ok()) {
      s = fs->NewRandomAccessFile(path, FileOptions(), &file, /*dbg=*/nullptr);
    }
    if (!s.ok()) {
      return s;
    }
    return options.table_factory->NewTableReader(
        TableReaderOptions(*ioptions_, moptions.prefix_extractor,
                           moptions.compression_manager.get(), env_options_,
                           ioptions_->internal_comparator,
                           moptions.block_protection_bytes_per_key),
        std::make_unique<RandomAccessFileReader>(std::move(file), path),
        file_size, &reader_);
  }
  TableReader* operator->() const { return reader_.get(); }

 private:
  // The table reader keeps references to both options objects.
  const EnvOptions env_options_;
  std::optional<ImmutableOptions> ioptions_;
  std::unique_ptr<TableReader> reader_;
};

// The path of the only live SST of the DB.
std::string OnlyLiveSstPathForTest(DB* db) {
  std::vector<LiveFileMetaData> files;
  db->GetLiveFilesMetaData(&files);
  EXPECT_EQ(files.size(), 1);
  return files.empty() ? std::string()
                       : files[0].directory + "/" + files[0].relative_filename;
}

// Flush writes only the coarse classification. With one L0 file and nothing
// deeper, a full compaction moves it into L1 in a bottommost compaction, whose
// output has exact reference metadata.
void CompactToExactMetadataForTest(DB* db) {
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
}

// Adds fixed user properties to every SST it collects.
class FixedPropertiesCollectorForTest : public TablePropertiesCollector {
 public:
  explicit FixedPropertiesCollectorForTest(UserCollectedProperties properties)
      : properties_(std::move(properties)) {}
  Status AddUserKey(const Slice& /*key*/, const Slice& /*value*/,
                    EntryType /*type*/, SequenceNumber /*seq*/,
                    uint64_t /*file_size*/) override {
    return Status::OK();
  }
  Status Finish(UserCollectedProperties* properties) override {
    properties->insert(properties_.begin(), properties_.end());
    return Status::OK();
  }
  UserCollectedProperties GetReadableProperties() const override { return {}; }
  const char* Name() const override {
    return "FixedPropertiesCollectorForTest";
  }

 private:
  const UserCollectedProperties properties_;
};

class FixedPropertiesCollectorFactoryForTest
    : public TablePropertiesCollectorFactory {
 public:
  explicit FixedPropertiesCollectorFactoryForTest(
      UserCollectedProperties properties)
      : properties_(std::move(properties)) {}
  TablePropertiesCollector* CreateTablePropertiesCollector(
      TablePropertiesCollectorFactory::Context /*context*/) override {
    return new FixedPropertiesCollectorForTest(properties_);
  }
  const char* Name() const override {
    return "FixedPropertiesCollectorFactoryForTest";
  }

 private:
  const UserCollectedProperties properties_;
};

// Reads the blob reference index of the SST at `path`, without a table
// reader. A test uses it to find the file offsets of the reference data
// blocks. `encoded_descriptor` is the descriptor property of the SST.
Status ReadBlobReferenceIndexFromFileForTest(
    const Options& options, const std::string& path,
    const std::string& encoded_descriptor, BlobReferenceIndex* index) {
  const ImmutableOptions ioptions(options);
  const std::shared_ptr<FileSystem>& fs = options.env->GetFileSystem();
  uint64_t file_size = 0;
  Status s = fs->GetFileSize(path, IOOptions(), &file_size, /*dbg=*/nullptr);
  std::unique_ptr<FSRandomAccessFile> file;
  if (s.ok()) {
    s = fs->NewRandomAccessFile(path, FileOptions(), &file, /*dbg=*/nullptr);
  }
  if (!s.ok()) {
    return s;
  }
  RandomAccessFileReader reader(std::move(file), path);
  BlockHandle index_handle;
  s = FindMetaBlockInFile(&reader, file_size, kBlockBasedTableMagicNumber,
                          ioptions, ReadOptions(), kBlobReferenceIndexBlockName,
                          &index_handle);
  // The writer never compresses the index block, so ReadMetaBlock(), which
  // does not uncompress, can read it.
  BlockContents contents;
  if (s.ok()) {
    s = ReadMetaBlock(&reader, /*prefetch_buffer=*/nullptr, file_size,
                      kBlockBasedTableMagicNumber, ioptions, ReadOptions(),
                      kBlobReferenceIndexBlockName,
                      BlockType::kUserDefinedIndex, &contents);
  }
  BlobReferenceMetadataDescriptor descriptor;
  if (s.ok()) {
    s = BlobReferenceMetadataDescriptor::DecodeFrom(encoded_descriptor,
                                                    &descriptor);
  }
  if (s.ok()) {
    s = DecodeBlobReferenceIndex(contents.data, index_handle, descriptor,
                                 index);
  }
  return s;
}

}  // namespace

TEST_F(DBBlobBasicTest, BlobReferenceDescriptorIsATableProperty) {
  // The descriptor is a recognized table property: it is read into
  // TableProperties::blob_reference_descriptor, not into the user collected
  // properties, and it survives the TableProperties serialization, including
  // the one of PreparedFileInfo, which ingestion trusts without opening the
  // file.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  CompactToExactMetadataForTest(db_.get());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  const TableProperties& table_properties = *properties.begin()->second;
  ASSERT_EQ(table_properties.blob_reference_descriptor.size(),
            BlobReferenceMetadataDescriptor::kEncodedSize);
  EXPECT_EQ(table_properties.user_collected_properties.count(
                TablePropertiesNames::kBlobReferenceDescriptorProperty),
            0);
  EXPECT_NE(table_properties.ToString().find("blob reference descriptor"),
            std::string::npos);

  const ConfigOptions config_options;
  std::string serialized;
  ASSERT_OK(table_properties.Serialize(config_options, &serialized));
  TableProperties parsed;
  ASSERT_OK(TableProperties::Parse(config_options, serialized, &parsed));
  EXPECT_EQ(parsed.blob_reference_descriptor,
            table_properties.blob_reference_descriptor);

  // The serializer appends to its output, so start from an empty string.
  serialized.clear();
  ASSERT_OK(SerializeTablePropertiesForPreparedFileInfo(
      config_options, table_properties, &serialized));
  TableProperties prepared;
  ASSERT_OK(TableProperties::Parse(config_options, serialized, &prepared));
  EXPECT_EQ(prepared.blob_reference_descriptor,
            table_properties.blob_reference_descriptor);

  // Without a descriptor, the PreparedFileInfo string has no key for it. Some
  // readers reject a string with a key that they do not know, so a DB that does
  // not use enable_blob_indirection must not write one.
  EXPECT_NE(serialized.find("blob_reference_descriptor"), std::string::npos);
  EXPECT_EQ(serialized.find("blob_reference_classification"),
            std::string::npos);
  serialized.clear();
  ASSERT_OK(SerializeTablePropertiesForPreparedFileInfo(
      config_options, TableProperties(), &serialized));
  EXPECT_NE(serialized.find("num_entries"), std::string::npos);
  EXPECT_EQ(serialized.find("blob_reference"), std::string::npos);

  // A coarse SST has only the classification.
  TableProperties coarse;
  coarse.blob_reference_classification = "classification";
  serialized.clear();
  ASSERT_OK(SerializeTablePropertiesForPreparedFileInfo(config_options, coarse,
                                                        &serialized));
  EXPECT_EQ(serialized.find("blob_reference_descriptor"), std::string::npos);
  // Parse() sets only the fields that it finds, so parse into a new object.
  TableProperties prepared_coarse;
  ASSERT_OK(
      TableProperties::Parse(config_options, serialized, &prepared_coarse));
  EXPECT_EQ(prepared_coarse.blob_reference_classification, "classification");
  EXPECT_TRUE(prepared_coarse.blob_reference_descriptor.empty());
}

TEST_F(DBBlobBasicTest, BlobReferenceMetadataMatchesTableEntries) {
  // The metadata of an SST lists exactly the references of its entries:
  // plain blob values, an older version kept by a snapshot, and the blob
  // columns of a wide-column entity.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 4;
  Reopen(options);
  ASSERT_OK(Put("a", "blob_value_a"));
  ASSERT_OK(Put("b", "blob_value_b_old"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("b", "blob_value_b_new"));
  ASSERT_OK(Put("c", "x"));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "d",
                           {{kDefaultWideColumnName, "default_blob"},
                            {"inline", "y"},
                            {"secondary", "secondary_blob"}}));
  ASSERT_OK(Flush());
  CompactToExactMetadataForTest(db_.get());
  db_->ReleaseSnapshot(snapshot);

  SstReaderForTest reader;
  ASSERT_OK(reader.Open(options, OnlyLiveSstPathForTest(db_.get())));
  const std::string descriptor =
      reader->GetTableProperties()->blob_reference_descriptor;
  ASSERT_FALSE(descriptor.empty());

  // Five blob values: a, both versions of b, and two columns of d.
  uint64_t references = 0;
  ASSERT_OK(reader->ForEachBlobReferenceInEntries(
      ReadOptions(), [&](const BlobReference& reference) {
        EXPECT_EQ(reference.encoding_class,
                  BlobReferenceEncodingClass::kIndirectUnflattened);
        ++references;
        return Status::OK();
      }));
  EXPECT_EQ(references, 5);
  ASSERT_OK(
      reader->VerifyBlobReferencesMatchEntries(ReadOptions(), descriptor));
  ASSERT_OK(reader->VerifyBlobReferenceMetadata(ReadOptions(), descriptor));
  ASSERT_OK(reader->VerifyChecksum(ReadOptions(),
                                   TableReaderCaller::kUserVerifyChecksum));

  // The expected descriptor must match the property byte for byte.
  std::string other = descriptor;
  other[other.size() - 1] ^= 1;
  const Status s =
      reader->VerifyBlobReferencesMatchEntries(ReadOptions(), other);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_NE(s.ToString().find("descriptor mismatch"), std::string::npos);
}

TEST_F(DBBlobBasicTest, BlobReferenceMetadataCompareFindsDamagedEntry) {
  // A sync point damages the stored size of one reference before the
  // collector encodes it. The metadata stays well formed, so only the compare
  // with the entries finds the damage.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);
  ASSERT_OK(Put("a", "blob_value_a"));
  ASSERT_OK(Put("b", "blob_value_b"));
  int seen = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobReferenceMetadataCollector::Add:Reference", [&](void* arg) {
        if (seen++ == 1) {
          // Keep the record bytes, so the entry still encodes a valid user key
          // size.
          static_cast<BlobReference*>(arg)->stored_value_size += 1;
        }
      });
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->EnableProcessing();
  CompactToExactMetadataForTest(db_.get());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(seen, 2);

  SstReaderForTest reader;
  ASSERT_OK(reader.Open(options, OnlyLiveSstPathForTest(db_.get())));
  const std::string descriptor =
      reader->GetTableProperties()->blob_reference_descriptor;
  ASSERT_OK(reader->VerifyBlobReferenceMetadata(ReadOptions(), descriptor));
  const Status s =
      reader->VerifyBlobReferencesMatchEntries(ReadOptions(), descriptor);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_NE(s.ToString().find("differs from the entries"), std::string::npos);
}

TEST_F(DBBlobBasicTest, VerifyChecksumRejectsDescriptorWithoutIndexBlock) {
  // A user collector that writes the reserved descriptor name makes an SST
  // with the descriptor property but no reference index block. The reader
  // keeps the value, and VerifyChecksum() reports Corruption.
  BlobReferenceMetadataDescriptor descriptor;
  descriptor.column_family_id = 0;
  descriptor.sst_file_number = 12;
  std::string encoded_descriptor;
  descriptor.EncodeTo(&encoded_descriptor);

  Options options = GetDefaultOptions();
  options.table_properties_collector_factories.emplace_back(
      std::make_shared<FixedPropertiesCollectorFactoryForTest>(
          UserCollectedProperties{
              {TablePropertiesNames::kBlobReferenceDescriptorProperty,
               encoded_descriptor}}));
  const std::string path = dbname_ + "/descriptor_without_index.sst";
  SstFileWriter writer(EnvOptions(), options);
  ASSERT_OK(writer.Open(path));
  ASSERT_OK(writer.Put("key", "value"));
  ASSERT_OK(writer.Finish());

  SstReaderForTest reader;
  ASSERT_OK(reader.Open(options, path));
  EXPECT_EQ(reader->GetTableProperties()->blob_reference_descriptor,
            encoded_descriptor);
  const Status s = reader->VerifyChecksum(
      ReadOptions(), TableReaderCaller::kUserVerifyChecksum);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_NE(s.ToString().find("do not match"), std::string::npos);
  // A metadata read finds no index block.
  const Status read =
      reader->VerifyBlobReferenceMetadata(ReadOptions(), encoded_descriptor);
  ASSERT_TRUE(read.IsCorruption()) << read.ToString();
  EXPECT_NE(read.ToString().find("Missing blob reference index block"),
            std::string::npos);
}

TEST_F(DBBlobBasicTest, VerifyChecksumRejectsIndexBlockWithoutDescriptor) {
  // A sync point makes the table builder write the reference index block and
  // its meta-index entry, but not the descriptor, in a compaction output. The
  // compaction fails, because its output needs exact metadata. A copy of the
  // output, taken before that check, shows that VerifyChecksum() and a
  // metadata read return Corruption.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  const std::string copy_path = dbname_ + "/index_without_descriptor.copy";
  // DestroyDB() skips file names that it does not know, so delete the copy
  // here. The delete fails when the test stops before it made the copy.
  const Defer delete_copy(
      [&] { env_->DeleteFile(copy_path).PermitUncheckedError(); });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::WriteBlobReferenceMetadata:SkipDescriptor",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Run():AfterVerifyOutputFiles", [&](void*) {
        // The compaction output is the SST with the largest file number.
        std::vector<std::string> names;
        ASSERT_OK(env_->GetChildren(dbname_, &names));
        uint64_t newest = 0;
        for (const std::string& name : names) {
          uint64_t number = 0;
          FileType type;
          if (ParseFileName(name, &number, &type) && type == kTableFile) {
            newest = std::max(newest, number);
          }
        }
        std::string contents;
        ASSERT_OK(ReadFileToString(env_, MakeTableFileName(dbname_, newest),
                                   &contents));
        ASSERT_OK(WriteStringToFile(env_, contents, copy_path));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  const Status compact_status =
      db_->CompactRange(compact_options, nullptr, nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(compact_status.IsCorruption()) << compact_status.ToString();
  EXPECT_NE(
      compact_status.ToString().find("has no exact blob reference metadata"),
      std::string::npos)
      << compact_status.ToString();

  SstReaderForTest reader;
  ASSERT_OK(reader.Open(options, copy_path));
  ASSERT_TRUE(reader->GetTableProperties()->blob_reference_descriptor.empty());
  const Status s = reader->VerifyChecksum(
      ReadOptions(), TableReaderCaller::kUserVerifyChecksum);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_NE(s.ToString().find("do not match"), std::string::npos);
  const Status read = reader->VerifyBlobReferenceMetadata(ReadOptions(), "");
  ASSERT_TRUE(read.IsCorruption()) << read.ToString();
  EXPECT_NE(read.ToString().find("Missing required blob reference descriptor"),
            std::string::npos);
}

TEST_F(DBBlobBasicTest, VerifyChecksumFindsCorruptBlobReferenceDataBlock) {
  // The meta index of an SST names only the index block of the exact blob
  // reference metadata, not the reference data blocks. So the table check
  // must read the data blocks on its own. This test flips one byte in a
  // reference data block. DB::VerifyChecksum() must then return Corruption,
  // and so must the table check that `sst_dump --command=verify` runs
  // (SstFileDumper).
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  // A blob file is closed once it reaches blob_file_size, so a size of 1 byte
  // puts each blob in its own blob file. Each blob file is a separate group
  // of the metadata, so the SST has one group per key. Flush writes coarse
  // metadata, so a compaction writes the SST with exact metadata.
  options.blob_file_size = 1;
  Reopen(options);
  ASSERT_OK(Put("key1", "blob_value_1"));
  ASSERT_OK(Put("key2", "blob_value_2"));
  ASSERT_OK(Flush());
  CompactToExactMetadataForTest(db_.get());

  const std::string file_name = OnlyLiveSstPathForTest(db_.get());
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  BlobReferenceIndex index;
  ASSERT_OK(ReadBlobReferenceIndexFromFileForTest(
      options, file_name, properties.begin()->second->blob_reference_descriptor,
      &index));
  ASSERT_GE(index.groups.size(), 2U);

  // The dumper uses 2 MB of readahead, the default of sst_dump.
  constexpr size_t kReadaheadSize = 2 << 20;
  ASSERT_OK(db_->VerifyChecksum());
  {
    SstFileDumper dumper(options, file_name, Temperature::kUnknown,
                         kReadaheadSize, /*verify_checksum=*/true,
                         /*output_hex=*/false, /*decode_blob_index=*/false);
    ASSERT_OK(dumper.getStatus());
    ASSERT_OK(dumper.VerifyChecksum());
  }

  // Damage the data block where the second group starts. With few references
  // this is often the first data block. The byte at offset 1 of the block is
  // in the block contents, so only the block checksum can find the damage.
  const BlobReferenceIndexEntry& entry = index.groups[1];
  ASSERT_LT(entry.start_block, index.blocks.size());
  ASSERT_OK(test::CorruptFile(
      env_, file_name,
      static_cast<int>(index.blocks[entry.start_block].offset() + 1),
      /*bytes_to_corrupt=*/1, /*verify_checksum=*/false));

  ASSERT_EQ(db_->VerifyChecksum().code(), Status::Code::kCorruption);
  SstFileDumper dumper(options, file_name, Temperature::kUnknown,
                       kReadaheadSize, /*verify_checksum=*/true,
                       /*output_hex=*/false, /*decode_blob_index=*/false);
  ASSERT_OK(dumper.getStatus());
  ASSERT_EQ(dumper.VerifyChecksum().code(), Status::Code::kCorruption);
}

TEST_F(DBBlobBasicTest, BlobIndirectionIsDisabledByDefault) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("key"), "blob_value");

  const VersionStorageInfo* storage = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->current()
                                          ->storage_info();
  ASSERT_FALSE(storage->HasBlobIndirectionFormat());
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  ASSERT_FALSE(storage->GetBlobFiles().front()->IsIndirectOrigin());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  EXPECT_TRUE(properties.begin()->second->blob_reference_descriptor.empty());
}

TEST_F(DBBlobBasicTest, BlobIndirectionCanBeEnabledDynamically) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"enable_blob_indirection", "true"}}));
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  EXPECT_TRUE(properties.begin()->second->blob_reference_descriptor.empty());
  EXPECT_FALSE(
      properties.begin()->second->blob_reference_classification.empty());

  // Reopen with the option off (only SetOptions() turned it on). The per-CF
  // format fence is permanent, so it stays set, and the blob file stays an
  // indirect origin.
  Close();
  Reopen(options);
  const VersionStorageInfo* storage = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->current()
                                          ->storage_info();
  ASSERT_TRUE(storage->HasBlobIndirectionFormat());
  ASSERT_EQ(storage->GetBlobFiles().size(), 1U);
  ASSERT_TRUE(storage->GetBlobFiles().front()->IsIndirectOrigin());
  ASSERT_EQ(Get("key"), "blob_value");
}

TEST_F(DBBlobBasicTest, BlobIndirectionFormatFenceSurvivesActivatedCfDrop) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  Reopen(options);

  ColumnFamilyHandle* activated = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "activated",
                                    &activated));
  ASSERT_NE(activated, nullptr);
  ASSERT_OK(db_->SetOptions(activated, {{"enable_blob_indirection", "true"}}));
  ASSERT_OK(db_->Put(WriteOptions(), activated, "key", "blob_value"));
  ASSERT_OK(db_->Flush(FlushOptions(), activated));
  ASSERT_OK(db_->DropColumnFamily(activated));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(activated));

  VersionEdit rotate;
  rotate.SetColumnFamily(/*column_family_id=*/0);
  ASSERT_OK(ApplyVersionEdit(&rotate, /*new_descriptor_log=*/true));
  Close();
  Reopen(options);

  const VersionStorageInfo* storage = dbfull()
                                          ->GetVersionSet()
                                          ->GetColumnFamilySet()
                                          ->GetDefault()
                                          ->current()
                                          ->storage_info();
  ASSERT_FALSE(storage->HasBlobIndirectionFormat());
  ASSERT_EQ(dbfull()->GetVersionSet()->TEST_GetDbBlobIndirectionFormatVersion(),
            kBlobIndirectionManifestFormatVersion);
}

TEST_F(DBBlobBasicTest,
       BlobIndirectionSnapshotDoesNotActivateUnrelatedColumnFamily) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  Reopen(options);

  ASSERT_OK(Put("legacy", "legacy_blob_value"));
  ASSERT_OK(Flush());

  ColumnFamilyHandle* activated = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "activated",
                                    &activated));
  ASSERT_OK(db_->SetOptions(activated, {{"enable_blob_indirection", "true"}}));
  ASSERT_OK(
      db_->Put(WriteOptions(), activated, "feature", "feature_blob_value"));
  ASSERT_OK(db_->Flush(FlushOptions(), activated));

  VersionEdit rotate;
  rotate.SetColumnFamily(/*column_family_id=*/0);
  ASSERT_OK(ApplyVersionEdit(&rotate, /*new_descriptor_log=*/true));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(activated));
  ASSERT_OK(TryReopenWithColumnFamilies({"default", "activated"}, options));

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* default_cfd =
      version_set->GetColumnFamilySet()->GetDefault();
  ColumnFamilyData* activated_cfd =
      version_set->GetColumnFamilySet()->GetColumnFamily("activated");
  ASSERT_NE(activated_cfd, nullptr);
  ASSERT_FALSE(
      default_cfd->current()->storage_info()->HasBlobIndirectionFormat());
  ASSERT_TRUE(
      activated_cfd->current()->storage_info()->HasBlobIndirectionFormat());
  ASSERT_EQ(version_set->TEST_GetDbBlobIndirectionFormatVersion(),
            kBlobIndirectionManifestFormatVersion);
  ASSERT_EQ(Get("legacy"), "legacy_blob_value");
  std::string feature_value;
  ASSERT_OK(db_->Get(ReadOptions(), handles_[1], "feature", &feature_value));
  ASSERT_EQ(feature_value, "feature_blob_value");
}

TEST_F(DBBlobBasicTest, BlobRelocationRecordsApplyToOwnColumnFamily) {
  // VersionBuilder applies relocation records to the state of the edit's own
  // column family. Column family "first" adds a relocation file. A deletion of
  // that file by column family "second" names no live file of "second", so
  // LogAndApply rejects it. An addition of the same file number by "second" is
  // accepted: no check spans column families. A valid writer never does this,
  // because new file numbers come from one DB-wide counter. The obsolete file
  // purge keeps such a file while any column family lists it
  // (RelocationFileListedByOneColumnFamilyIsNotPurged).
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);

  ColumnFamilyHandle* first_handle = nullptr;
  ColumnFamilyHandle* second_handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "first",
                                    &first_handle));
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "second",
                                    &second_handle));

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* first_cfd =
      version_set->GetColumnFamilySet()->GetColumnFamily(first_handle->GetID());
  ColumnFamilyData* second_cfd =
      version_set->GetColumnFamilySet()->GetColumnFamily(
          second_handle->GetID());
  ASSERT_NE(first_cfd, nullptr);
  ASSERT_NE(second_cfd, nullptr);
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/100, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*generation_file_number=*/100));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);

  VersionEdit first_addition;
  first_addition.SetColumnFamily(first_cfd->GetID());
  first_addition.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  first_addition.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, /*file_size=*/4096,
      /*checksum_method=*/"crc32c", /*checksum_value=*/"checksum",
      encoded_directory, /*tail_size=*/1));
  ASSERT_OK(ApplyVersionEdit(first_cfd, &first_addition,
                             /*new_descriptor_log=*/false));

  VersionEdit other_cf_deletion;
  other_cf_deletion.SetColumnFamily(second_cfd->GetID());
  other_cf_deletion.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  other_cf_deletion.DeleteBlobRelocationFile(relocation_file_number);
  const Status deletion_status = ApplyVersionEdit(
      second_cfd, &other_cf_deletion, /*new_descriptor_log=*/false);
  ASSERT_TRUE(deletion_status.IsCorruption()) << deletion_status.ToString();
  ASSERT_NE(deletion_status.ToString().find(
                "Blob relocation file deletion names no live file"),
            std::string::npos)
      << deletion_status.ToString();

  VersionEdit same_number_addition;
  same_number_addition.SetColumnFamily(second_cfd->GetID());
  same_number_addition.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  same_number_addition.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, /*file_size=*/4096,
      /*checksum_method=*/"crc32c", /*checksum_value=*/"checksum",
      encoded_directory, /*tail_size=*/1));
  ASSERT_OK(ApplyVersionEdit(second_cfd, &same_number_addition,
                             /*new_descriptor_log=*/false));
  for (ColumnFamilyData* cfd : {first_cfd, second_cfd}) {
    ASSERT_NE(cfd->current()->storage_info()->GetBlobRelocationFileMetaData(
                  relocation_file_number),
              nullptr);
  }

  ASSERT_OK(db_->DropColumnFamily(first_handle));
  ASSERT_OK(db_->DropColumnFamily(second_handle));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(first_handle));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(second_handle));
}

TEST_F(DBBlobBasicTest,
       BlobRelocationDeletionOfAnotherColumnFamilyIsRejectedDuringRecovery) {
  // A MANIFEST record of column family "second" deletes a relocation file that
  // only column family "first" lists. Replay applies the record to the state
  // of "second", which has no such live file, so the reopen fails.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  Reopen(options);

  ColumnFamilyHandle* first_handle = nullptr;
  ColumnFamilyHandle* second_handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "first",
                                    &first_handle));
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "second",
                                    &second_handle));

  VersionSet* version_set = dbfull()->GetVersionSet();
  ColumnFamilyData* first_cfd =
      version_set->GetColumnFamilySet()->GetColumnFamily(first_handle->GetID());
  ColumnFamilyData* second_cfd =
      version_set->GetColumnFamilySet()->GetColumnFamily(
          second_handle->GetID());
  ASSERT_NE(first_cfd, nullptr);
  ASSERT_NE(second_cfd, nullptr);
  const uint32_t second_cf_id = second_handle->GetID();
  dbfull()->TEST_LockMutex();
  const uint64_t relocation_file_number = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();

  BlobRelocationDirectoryBuilder directory_builder;
  ASSERT_OK(directory_builder.Add(
      /*origin_file_number=*/100, /*original_value_offset=*/11,
      /*stored_value_size=*/17, kNoCompression));
  ASSERT_OK(directory_builder.AddServedFile(/*generation_file_number=*/100));
  BlobRelocationDirectory directory;
  ASSERT_OK(directory_builder.Finish(&directory));
  std::string encoded_directory;
  directory.EncodeTo(&encoded_directory);

  VersionEdit first_addition;
  first_addition.SetColumnFamily(first_cfd->GetID());
  first_addition.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  first_addition.AddBlobRelocationFile(BlobRelocationFileAddition(
      relocation_file_number, /*file_size=*/4096,
      /*checksum_method=*/"crc32c", /*checksum_value=*/"checksum",
      encoded_directory, /*tail_size=*/1));
  ASSERT_OK(ApplyVersionEdit(first_cfd, &first_addition,
                             /*new_descriptor_log=*/false));

  // Set the per-CF format fence on the second CF before adding the bad record.
  // Recovery must then fail on the per-CF deletion check, not on a missing
  // per-CF fence.
  VersionEdit second_fence;
  second_fence.SetColumnFamily(second_cfd->GetID());
  second_fence.SetBlobIndirectionFormatVersion(
      kBlobIndirectionManifestFormatVersion);
  ASSERT_OK(ApplyVersionEdit(second_cfd, &second_fence,
                             /*new_descriptor_log=*/false));

  ASSERT_OK(db_->DestroyColumnFamilyHandle(first_handle));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(second_handle));
  Close();

  std::string manifest_path;
  uint64_t manifest_file_number = 0;
  const auto& fs = env_->GetFileSystem();
  ASSERT_OK(GetCurrentManifestPath(dbname_, fs.get(), /*is_retry=*/false,
                                   &manifest_path, &manifest_file_number));
  ASSERT_GT(manifest_file_number, 0U);
  uint64_t manifest_size = 0;
  ASSERT_OK(fs->GetFileSize(manifest_path, IOOptions(), &manifest_size,
                            /*dbg=*/nullptr));
  std::unique_ptr<FSWritableFile> manifest_file;
  ASSERT_OK(fs->ReopenWritableFile(manifest_path, FileOptions(), &manifest_file,
                                   /*dbg=*/nullptr));
  std::unique_ptr<WritableFileWriter> manifest_writer(new WritableFileWriter(
      std::move(manifest_file), manifest_path, FileOptions()));
  log::Writer log_writer(std::move(manifest_writer), /*log_number=*/0,
                         /*recycle_log_files=*/false,
                         /*manual_flush=*/false, kNoCompression,
                         /*track_and_verify_wals=*/false,
                         manifest_size % log::kBlockSize);
  VersionEdit conflicting_tombstone;
  conflicting_tombstone.SetColumnFamily(second_cf_id);
  conflicting_tombstone.DeleteBlobRelocationFile(relocation_file_number);
  std::string record;
  ASSERT_TRUE(conflicting_tombstone.EncodeTo(&record));
  ASSERT_OK(log_writer.AddRecord(WriteOptions(), record));
  ASSERT_OK(log_writer.Close(WriteOptions()));

  const Status status =
      TryReopenWithColumnFamilies({"default", "first", "second"}, options);
  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_NE(status.ToString().find(
                "Blob relocation file deletion names no live file"),
            std::string::npos)
      << status.ToString();
}

TEST_F(DBBlobBasicTest, BlobIndirectionTracksAllWideColumnBlobReferences) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 4;

  Reopen(options);
  const WideColumns columns{{kDefaultWideColumnName, "default_blob"},
                            {"inline", "x"},
                            {"secondary", "secondary_blob"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           columns));
  ASSERT_OK(Flush());

  PinnableWideColumns result;
  ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "key",
                           &result));
  ASSERT_EQ(result.columns(), columns);
  ASSERT_OK(BuildExactSstAtLevel1());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1);
  const std::string& encoded_descriptor =
      properties.begin()->second->blob_reference_descriptor;
  ASSERT_FALSE(encoded_descriptor.empty());
  BlobReferenceMetadataDescriptor descriptor;
  ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(encoded_descriptor,
                                                        &descriptor));
  EXPECT_EQ(descriptor.reference_count, 2);
  EXPECT_EQ(descriptor.stored_value_bytes,
            strlen("default_blob") + strlen("secondary_blob"));
}

TEST_F(DBBlobBasicTest, WideColumnReferencedBlobBytesWithAndWithoutCollector) {
  // With the option on, the table builder walks an entity once for both the
  // referenced_blob_bytes property and the reference work: the coarse
  // classification of a flush output, or the reference collector of a
  // compaction output with exact metadata. The property must be the same as
  // with the option off, where only the property walk runs.
  const std::string key = "key";
  const std::string default_blob = "default_blob";
  const std::string secondary_blob = "secondary_blob";
  const WideColumns columns{{kDefaultWideColumnName, default_blob},
                            {"inline", "x"},
                            {"secondary", secondary_blob}};
  const uint64_t expected =
      default_blob.size() + secondary_blob.size() +
      2 * BlobLogRecord::CalculateAdjustmentForRecordHeader(key.size());
  const auto check_single_table = [&](bool indirection, bool exact) {
    TablePropertiesCollection properties;
    ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
    ASSERT_EQ(properties.size(), 1);
    const auto& table_properties = *properties.begin()->second;
    ASSERT_EQ(!table_properties.blob_reference_descriptor.empty(),
              indirection && exact);
    ASSERT_EQ(!table_properties.blob_reference_classification.empty(),
              indirection && !exact);
    ASSERT_EQ(table_properties.referenced_blob_bytes, expected);
  };
  for (bool indirection : {false, true}) {
    SCOPED_TRACE(indirection);
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.min_blob_size = 4;
    DestroyAndReopen(options);
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key,
                             columns));
    // The flush output is coarse: it records only the classification.
    ASSERT_OK(Flush());
    check_single_table(indirection, /*exact=*/false);
    // A full compaction to L1 rewrites the SST with exact metadata.
    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    check_single_table(indirection, /*exact=*/true);
  }
}

TEST_F(DBBlobBasicTest, BlobIndirectionRejectsUnsupportedOptionCombinations) {
  Options options = GetDefaultOptions();
  options.enable_blob_indirection = true;
  ASSERT_TRUE(TryReopen(options).IsInvalidArgument());

  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  ASSERT_TRUE(TryReopen(options).IsNotSupported());

  options.enable_blob_direct_write = false;
  options.table_factory.reset(NewPlainTableFactory());
  ASSERT_TRUE(TryReopen(options).IsNotSupported());
}

TEST_F(DBBlobBasicTest,
       BlobIndirectionRejectsDynamicEnableForUnsupportedTableFactory) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.table_factory.reset(NewPlainTableFactory());
  options.prefix_extractor.reset(NewNoopTransform());
  Reopen(options);

  ASSERT_TRUE(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"enable_blob_indirection", "true"}})
                  .IsNotSupported());
}

// A column family gets the blob indirection format fence when its first flush
// writes with enable_blob_indirection on. The fence stays after the option is
// turned off, because the old SSTs and blob files still use the format. Blob
// direct write cannot write that format, so a reopen that turns on
// enable_blob_direct_write must fail with NotSupported.
TEST_F(DBBlobBasicTest, ActivatedBlobIndirectionRejectsDirectWriteReopen) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  Reopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  Close();

  options.enable_blob_indirection = false;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  ASSERT_TRUE(TryReopen(options).IsNotSupported());
}

// A column family with the blob indirection format fence must keep a table
// factory that writes Block-Based Tables, even after enable_blob_indirection
// is turned off: its later flush and compaction outputs must store blob
// reference metadata, and only the Block-Based Table writes it. This test
// checks both ways to change the table factory:
//   1. SetOptions with "table_factory" = "PlainTable" fails with NotSupported
//      and leaves the options unchanged.
//   2. A reopen with an adaptive table factory that writes PlainTable files
//      (it can still read the old Block-Based Table files) fails with
//      NotSupported.
// The column family "other" never used blob indirection, so it has no fence.
// It is the control: both changes succeed for it.
TEST_F(DBBlobBasicTest, BlobIndirectionFenceRejectsNonBlockBasedTableFactory) {
  Options fenced_options = GetDefaultOptions();
  fenced_options.create_if_missing = true;
  fenced_options.enable_blob_files = true;
  fenced_options.enable_blob_indirection = true;
  fenced_options.min_blob_size = 0;
  fenced_options.disable_auto_compactions = true;
  Options other_options = fenced_options;
  other_options.enable_blob_indirection = false;
  DestroyAndReopen(fenced_options);
  CreateColumnFamilies({"other"}, other_options);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                           std::vector<Options>{fenced_options, other_options});

  ASSERT_OK(Put(0, "fenced_key", "fenced_value"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Put(1, "other_key", "other_value"));
  ASSERT_OK(Flush(1));
  ASSERT_TRUE(dbfull()
                  ->GetVersionSet()
                  ->GetColumnFamilySet()
                  ->GetDefault()
                  ->current()
                  ->storage_info()
                  ->HasBlobIndirectionFormat());

  // Part 1: SetOptions. Turning the option off does not remove the fence.
  ASSERT_OK(
      db_->SetOptions(handles_[0], {{"enable_blob_indirection", "false"}}));
  // PlainTable needs a prefix extractor and does not support TTL or periodic
  // compaction, so the map also sets those. Then only the fence can reject it.
  const std::unordered_map<std::string, std::string> plain_table_options{
      {"table_factory", "PlainTable"},
      {"prefix_extractor", "rocksdb.Noop"},
      {"ttl", "0"},
      {"periodic_compaction_seconds", "0"}};
  Status s = db_->SetOptions(handles_[0], plain_table_options);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_NE(s.ToString().find("Block-Based Table writer"), std::string::npos)
      << s.ToString();
  const Options fenced_after = db_->GetOptions(handles_[0]);
  ASSERT_STREQ(fenced_after.table_factory->Name(),
               TableFactory::kBlockBasedTableName());
  ASSERT_EQ(fenced_after.prefix_extractor, nullptr);
  ASSERT_FALSE(fenced_after.enable_blob_indirection);

  ASSERT_OK(db_->SetOptions(handles_[1], plain_table_options));
  ASSERT_STREQ(db_->GetOptions(handles_[1]).table_factory->Name(),
               TableFactory::kPlainTableName());
  ASSERT_EQ(Get(0, "fenced_key"), "fenced_value");
  ASSERT_EQ(Get(1, "other_key"), "other_value");
  Close();

  // Part 2: reopen. The adaptive factory reads the existing Block-Based Table
  // files but writes PlainTable files, so it has no Block-Based Table writer.
  Options plain_writer_options = GetDefaultOptions();
  plain_writer_options.enable_blob_files = true;
  plain_writer_options.min_blob_size = 0;
  plain_writer_options.disable_auto_compactions = true;
  plain_writer_options.prefix_extractor.reset(NewNoopTransform());
  plain_writer_options.table_factory.reset(NewAdaptiveTableFactory(
      std::shared_ptr<TableFactory>(NewPlainTableFactory()), nullptr, nullptr,
      nullptr));
  fenced_options.enable_blob_indirection = false;

  s = TryReopenWithColumnFamilies(
      {kDefaultColumnFamilyName, "other"},
      std::vector<Options>{plain_writer_options, plain_writer_options});
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_NE(s.ToString().find("Block-Based Table writer"), std::string::npos)
      << s.ToString();

  ASSERT_OK(TryReopenWithColumnFamilies(
      {kDefaultColumnFamilyName, "other"},
      std::vector<Options>{fenced_options, plain_writer_options}));
  ASSERT_EQ(Get(0, "fenced_key"), "fenced_value");
  ASSERT_EQ(Get(1, "other_key"), "other_value");
  ASSERT_OK(Put(1, "other_key2", "other_value2"));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(Get(1, "other_key2"), "other_value2");
}

TEST_F(DBBlobBasicTest, BlobIndirectionCompactsWhenMetadataCannotBeCharged) {
  // A block cache of capacity 1 with strict_capacity_limit rejects every
  // charge of the blob reference buffers. A flush writes coarse metadata, so
  // the compaction below is the first job that collects exact metadata. It
  // still succeeds, with the buffers uncharged, and sets no background error.
  LRUCacheOptions cache_options;
  cache_options.capacity = 1;
  cache_options.num_shard_bits = 0;
  cache_options.strict_capacity_limit = true;
  BlockBasedTableOptions table_options;
  table_options.block_cache = NewLRUCache(cache_options);

  Options options = GetDefaultOptions();
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;

  Reopen(options);
  std::atomic<int> failed_charges{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobReferenceMetadataCollector::CountUnchargedCharge",
      [&](void*) { failed_charges.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  // A flush collects no references, so it makes no charge.
  ASSERT_EQ(failed_charges.load(std::memory_order_relaxed), 0);
  ASSERT_OK(BuildExactSstAtLevel1());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  ASSERT_EQ(files.size(), 1U);
  ASSERT_EQ(files[0].level, 1);
  // The compaction's collector ran and its charges failed, and the L1 SST
  // still has the exact reference metadata.
  ASSERT_GT(failed_charges.load(std::memory_order_relaxed), 0);
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  const std::string& encoded_descriptor =
      properties.begin()->second->blob_reference_descriptor;
  ASSERT_FALSE(encoded_descriptor.empty());
  BlobReferenceMetadataDescriptor descriptor;
  ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(encoded_descriptor,
                                                        &descriptor));
  EXPECT_EQ(descriptor.reference_count, 1);
  // A read that tries to add a block to this full cache fails, so read
  // without filling the cache.
  ReadOptions read_options;
  read_options.fill_cache = false;
  std::string value;
  ASSERT_OK(db_->Get(read_options, "key", &value));
  ASSERT_EQ(value, "blob_value");
}

TEST_F(DBBlobBasicTest, BlobReferenceSummaryReadGoesOnWhenCacheIsFull) {
  // A caller that passes no reservation manager (for example, a compaction
  // that reads its input summaries) charges the summary to the
  // kBlobReferenceMetadataBuildingBuffer manager of the table factory. When
  // the block cache is full, the read still succeeds, with the summary
  // uncharged. A flush writes coarse metadata, which has no summary, so a
  // compaction writes the exact SST whose summary the test reads. Both run
  // with room in the cache. Then the cache shrinks to 1 byte with
  // strict_capacity_limit, so every new charge fails.
  LRUCacheOptions cache_options;
  cache_options.capacity = 64 << 20;
  cache_options.num_shard_bits = 0;
  std::shared_ptr<Cache> cache = NewLRUCache(cache_options);
  BlockBasedTableOptions table_options;
  table_options.block_cache = cache;
  Options options = GetDefaultOptions();
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();

  std::atomic<int> uncharged_reads{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("TableCache::ReadBlobReferenceSstSummary:Uncharged",
                          [&](void*) { uncharged_reads.fetch_add(1); });
  sync_point->EnableProcessing();
  auto cleanup = Defer([&] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    cache->SetStrictCapacityLimit(false);
    cache->SetCapacity(64 << 20);
  });
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  Version* version = nullptr;
  {
    InstrumentedMutexLock lock(dbfull()->mutex());
    version = cfd->current();
    version->Ref();
  }
  auto unref = Defer([this, version]() {
    InstrumentedMutexLock lock(dbfull()->mutex());
    version->Unref();
  });
  cache->SetStrictCapacityLimit(true);
  cache->SetCapacity(1);

  ReadOptions read_options;
  read_options.fill_cache = false;
  int read_files = 0;
  VersionStorageInfo* const storage = version->storage_info();
  for (int level = 0; level < storage->num_levels(); ++level) {
    for (FileMetaData* file : storage->LevelFiles(level)) {
      if (file->blob_reference_descriptor.empty()) {
        continue;
      }
      std::shared_ptr<const BlobReferenceSstSummary> summary;
      ASSERT_OK(cfd->table_cache()->ReadBlobReferenceSstSummary(
          read_options, FileOptions(), cfd->internal_comparator(), *file,
          version->GetMutableCFOptions(), &summary,
          /*reservation_manager=*/nullptr, /*uncharged_reads=*/nullptr));
      ASSERT_NE(summary, nullptr);
      ASSERT_FALSE(summary->groups.empty());
      ++read_files;
    }
  }
  ASSERT_EQ(read_files, 1);
  ASSERT_EQ(uncharged_reads.load(), 1);
}

TEST_F(DBBlobBasicTest, BlobReferenceCensusChargesItsOwnCacheRole) {
  for (const bool charged : {true, false}) {
    SCOPED_TRACE(charged);
    BlockBasedTableOptions table_options;
    table_options.block_cache = NewLRUCache(64 << 20);
    if (!charged) {
      table_options.cache_usage_options
          .options_overrides[CacheEntryRole::kBlobReferenceCensus] = {
          CacheEntryRoleOptions::Decision::kDisabled};
    }
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    for (int file = 0; file < 4; ++file) {
      for (int key = 0; key < 16; ++key) {
        ASSERT_OK(Put("key" + std::to_string(file * 16 + key),
                      std::string(1024, 'v')));
      }
      ASSERT_OK(Flush());
    }
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    ASSERT_NE(GetCensusSnapshot(cfd), nullptr);

    // The census has its own line in the block cache entry stats.
    std::map<std::string, std::string> values;
    ASSERT_TRUE(
        db_->GetMapProperty(DB::Properties::kBlockCacheEntryStats, &values));
    const std::string census_key = BlockCacheEntryStatsMapKeys::UsedBytes(
        CacheEntryRole::kBlobReferenceCensus);
    ASSERT_EQ(values.count(census_key), 1);
    const uint64_t census_bytes = std::stoull(values[census_key]);
    if (charged) {
      ASSERT_GT(census_bytes, 0);
    } else {
      ASSERT_EQ(census_bytes, 0);
    }
    ASSERT_EQ(Get("key0"), std::string(1024, 'v'));
  }
}

TEST_F(DBBlobBasicTest, BlobFileChecksumInFileOptions) {
  auto capturing_fs =
      std::make_shared<BlobFileChecksumCapturingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, capturing_fs));

  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.env = env.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  Defer close_db([this]() { Close(); });
  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";
  ASSERT_OK(Put(key, blob_value));
  ASSERT_OK(Flush());

  std::vector<ColumnFamilyMetaData> column_family_metadata;
  db_->GetAllColumnFamilyMetaData(&column_family_metadata);
  ASSERT_EQ(column_family_metadata.size(), 1);
  ASSERT_EQ(column_family_metadata[0].blob_files.size(), 1);
  const BlobMetaData& blob_metadata = column_family_metadata[0].blob_files[0];
  ASSERT_FALSE(blob_metadata.checksum_value.empty());
  ASSERT_EQ(blob_metadata.checksum_method, "FileChecksumCrc32c");

  ASSERT_EQ(Get(key), blob_value);

  ASSERT_GT(capturing_fs->GetCaptureCount(), 0);
  ASSERT_EQ(capturing_fs->GetFileChecksum(), blob_metadata.checksum_value);
  ASSERT_EQ(capturing_fs->GetFileChecksumFuncName(),
            blob_metadata.checksum_method);
}

TEST_F(DBBlobBasicTest, BlobFileWritableFileMaxBufferSize) {
  constexpr uint64_t kBlobWriterBufferSize = 128 * 1024;

  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.writable_file_max_buffer_size = 1024 * 1024;
  options.blob_file_writable_file_max_buffer_size = kBlobWriterBufferSize;

  Reopen(options);

  std::atomic<int> matching_blob_writer_count{0};
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::WritableFileWriter:0", [&](void* arg) {
        const uint64_t max_buffer_size =
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(arg));
        if (max_buffer_size == kBlobWriterBufferSize) {
          ++matching_blob_writer_count;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put("key", std::string(1024, 'v')));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GE(matching_blob_writer_count.load(), 1);
}

TEST_F(DBBlobBasicTest,
       DirectWriteBlobFileWritableFileMaxBufferSizeSetOptions) {
  constexpr uint64_t kBlobWriterBufferSize = 64 * 1024;

  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  options.min_blob_size = 0;
  options.blob_file_size = 200;
  options.writable_file_max_buffer_size = 1024 * 1024;

  Reopen(options);

  std::atomic<int> matching_blob_writer_count{0};
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::WritableFileWriter:0", [&](void* arg) {
        const uint64_t max_buffer_size =
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(arg));
        if (max_buffer_size == kBlobWriterBufferSize) {
          ++matching_blob_writer_count;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put("first", std::string(300, 'a')));
  ASSERT_OK(db_->SetOptions({{"blob_file_writable_file_max_buffer_size",
                              std::to_string(kBlobWriterBufferSize)}}));
  ASSERT_OK(Put("second", std::string(300, 'b')));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GE(matching_blob_writer_count.load(), 1);
}

TEST_F(DBBlobBasicTest, EmptyValueNotStoredAsBlob) {
  // Regression test for crash when empty blob value is evicted to
  // CompressedSecondaryCache (T261142690). Empty values should always be
  // stored inline in the SST, never as blobs, even with min_blob_size=0.
  // A BlobIndex for an empty value is strictly larger than the value itself,
  // so storing it as a blob is pure overhead.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;

  Reopen(options);

  // Write an empty value and a non-empty value.
  ASSERT_OK(Put("empty_key", ""));
  constexpr char blob_value[] = "blob_value";
  ASSERT_OK(Put("nonempty_key", blob_value));
  ASSERT_OK(Flush());

  // Both values should be readable.
  ASSERT_EQ(Get("empty_key"), "");
  ASSERT_EQ(Get("nonempty_key"), blob_value);

  // The empty value should be stored inline (readable from block cache
  // without blob file I/O), while the non-empty value requires blob I/O.
  ReadOptions ro;
  ro.read_tier = kBlockCacheTier;

  PinnableSlice result;
  ASSERT_OK(db_->Get(ro, db_->DefaultColumnFamily(), "empty_key", &result));
  ASSERT_EQ(result, "");

  result.Reset();
  ASSERT_TRUE(db_->Get(ro, db_->DefaultColumnFamily(), "nonempty_key", &result)
                  .IsIncomplete());
}

TEST_F(DBBlobBasicTest, GetBlobFromCache) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 2 << 20;  // 2MB
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  options.enable_blob_files = true;
  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  ASSERT_OK(Put(key, blob_value));

  ASSERT_OK(Flush());

  ReadOptions read_options;

  read_options.fill_cache = false;

  {
    PinnableSlice result;

    read_options.read_tier = kReadAllTier;
    ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, blob_value);

    result.Reset();
    read_options.read_tier = kBlockCacheTier;

    // Try again with no I/O allowed. Since we didn't re-fill the cache, the
    // blob itself can only be read from the blob file, so the read should
    // return Incomplete.
    ASSERT_TRUE(db_->Get(read_options, db_->DefaultColumnFamily(), key, &result)
                    .IsIncomplete());
    ASSERT_TRUE(result.empty());
  }

  read_options.fill_cache = true;

  {
    PinnableSlice result;

    read_options.read_tier = kReadAllTier;
    ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, blob_value);

    result.Reset();
    read_options.read_tier = kBlockCacheTier;

    // Try again with no I/O allowed. The table and the necessary blocks/blobs
    // should already be in their respective caches.
    ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, blob_value);
  }
}

TEST_F(DBBlobBasicTest, IterateBlobsFromCache) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 2 << 20;  // 2MB
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  options.enable_blob_files = true;
  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  options.statistics = CreateDBStatistics();

  Reopen(options);

  int num_blobs = 5;
  std::vector<std::string> keys;
  std::vector<std::string> blobs;

  for (int i = 0; i < num_blobs; ++i) {
    keys.push_back("key" + std::to_string(i));
    blobs.push_back("blob" + std::to_string(i));
    ASSERT_OK(Put(keys[i], blobs[i]));
  }
  ASSERT_OK(Flush());

  ReadOptions read_options;

  {
    read_options.fill_cache = false;
    read_options.read_tier = kReadAllTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    int i = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key().ToString(), keys[i]);
      ASSERT_EQ(iter->value().ToString(), blobs[i]);
      ++i;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
    ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD), 0);
  }

  {
    read_options.fill_cache = false;
    read_options.read_tier = kBlockCacheTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    // Try again with no I/O allowed. Since we didn't re-fill the cache,
    // the blob itself can only be read from the blob file, so iter->Valid()
    // should be false.
    iter->SeekToFirst();
    ASSERT_NOK(iter->status());
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD), 0);
  }

  {
    read_options.fill_cache = true;
    read_options.read_tier = kReadAllTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    // Read blobs from the file and refill the cache.
    int i = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key().ToString(), keys[i]);
      ASSERT_EQ(iter->value().ToString(), blobs[i]);
      ++i;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
    ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD),
              num_blobs);
  }

  {
    read_options.fill_cache = false;
    read_options.read_tier = kBlockCacheTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    // Try again with no I/O allowed. The table and the necessary blocks/blobs
    // should already be in their respective caches.
    int i = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key().ToString(), keys[i]);
      ASSERT_EQ(iter->value().ToString(), blobs[i]);
      ++i;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
    ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD), 0);
  }
}

TEST_F(DBBlobBasicTest, IterateBlobsFromCachePinning) {
  constexpr size_t min_blob_size = 6;

  Options options = GetDefaultOptions();

  LRUCacheOptions cache_options;
  cache_options.capacity = 2048;
  cache_options.num_shard_bits = 0;
  cache_options.metadata_charge_policy = kDontChargeCacheMetadata;

  options.blob_cache = NewLRUCache(cache_options);
  options.enable_blob_files = true;
  options.min_blob_size = min_blob_size;

  Reopen(options);

  // Put then iterate over three key-values. The second value is below the size
  // limit and is thus stored inline; the other two are stored separately as
  // blobs. We expect to have something pinned in the cache iff we are
  // positioned on a blob.

  constexpr char first_key[] = "first_key";
  constexpr char first_value[] = "long_value";
  static_assert(sizeof(first_value) - 1 >= min_blob_size,
                "first_value too short to be stored as blob");

  ASSERT_OK(Put(first_key, first_value));

  constexpr char second_key[] = "second_key";
  constexpr char second_value[] = "short";
  static_assert(sizeof(second_value) - 1 < min_blob_size,
                "second_value too long to be inlined");

  ASSERT_OK(Put(second_key, second_value));

  constexpr char third_key[] = "third_key";
  constexpr char third_value[] = "other_long_value";
  static_assert(sizeof(third_value) - 1 >= min_blob_size,
                "third_value too short to be stored as blob");

  ASSERT_OK(Put(third_key, third_value));

  ASSERT_OK(Flush());

  {
    ReadOptions read_options;
    read_options.fill_cache = true;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), first_key);
    ASSERT_EQ(iter->value(), first_value);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), second_key);
    ASSERT_EQ(iter->value(), second_value);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), third_key);
    ASSERT_EQ(iter->value(), third_value);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  {
    ReadOptions read_options;
    read_options.fill_cache = false;
    read_options.read_tier = kBlockCacheTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), first_key);
    ASSERT_EQ(iter->value(), first_value);
    ASSERT_GT(options.blob_cache->GetPinnedUsage(), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), second_key);
    ASSERT_EQ(iter->value(), second_value);
    ASSERT_EQ(options.blob_cache->GetPinnedUsage(), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), third_key);
    ASSERT_EQ(iter->value(), third_value);
    ASSERT_GT(options.blob_cache->GetPinnedUsage(), 0);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(options.blob_cache->GetPinnedUsage(), 0);
  }

  {
    ReadOptions read_options;
    read_options.fill_cache = false;
    read_options.read_tier = kBlockCacheTier;

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), third_key);
    ASSERT_EQ(iter->value(), third_value);
    ASSERT_GT(options.blob_cache->GetPinnedUsage(), 0);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), second_key);
    ASSERT_EQ(iter->value(), second_value);
    ASSERT_EQ(options.blob_cache->GetPinnedUsage(), 0);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), first_key);
    ASSERT_EQ(iter->value(), first_value);
    ASSERT_GT(options.blob_cache->GetPinnedUsage(), 0);

    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(options.blob_cache->GetPinnedUsage(), 0);
  }
}

TEST_F(DBBlobBasicTest, IterateMergeWithBlobBase) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.blob_cache = NewLRUCache(1 << 20);
  options.merge_operator = MergeOperators::CreateMaxOperator();
  Reopen(options);

  ASSERT_OK(Put("key", "z"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("key", "a"));

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_GT(options.blob_cache->GetPinnedUsage(), 0);
  ASSERT_EQ(iter->value(), "z");

  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(options.blob_cache->GetPinnedUsage(), 0);
}

TEST_F(DBBlobBasicTest, IterateBlobsAllowUnpreparedValue) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;

  Reopen(options);

  constexpr size_t num_blobs = 5;
  std::vector<std::string> keys;
  std::vector<std::string> blobs;

  for (size_t i = 0; i < num_blobs; ++i) {
    keys.emplace_back("key" + std::to_string(i));
    blobs.emplace_back("blob" + std::to_string(i));
    ASSERT_OK(Put(keys[i], blobs[i]));
  }

  ASSERT_OK(Flush());

  ReadOptions read_options;
  read_options.allow_unprepared_value = true;

  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

  {
    size_t i = 0;

    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_OK(iter->status());

      ASSERT_TRUE(iter->PrepareValue());

      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_EQ(iter->value(), blobs[i]);
      ASSERT_OK(iter->status());

      ++i;
    }

    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
  }

  {
    size_t i = 0;

    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      ASSERT_EQ(iter->key(), keys[num_blobs - 1 - i]);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_OK(iter->status());

      ASSERT_TRUE(iter->PrepareValue());

      ASSERT_EQ(iter->key(), keys[num_blobs - 1 - i]);
      ASSERT_EQ(iter->value(), blobs[num_blobs - 1 - i]);
      ASSERT_OK(iter->status());

      ++i;
    }

    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
  }

  {
    size_t i = 1;

    for (iter->Seek(keys[i]); iter->Valid(); iter->Next()) {
      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_OK(iter->status());

      ASSERT_TRUE(iter->PrepareValue());

      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_EQ(iter->value(), blobs[i]);
      ASSERT_OK(iter->status());

      ++i;
    }

    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
  }

  {
    size_t i = 1;

    for (iter->SeekForPrev(keys[num_blobs - 1 - i]); iter->Valid();
         iter->Prev()) {
      ASSERT_EQ(iter->key(), keys[num_blobs - 1 - i]);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_OK(iter->status());

      ASSERT_TRUE(iter->PrepareValue());

      ASSERT_EQ(iter->key(), keys[num_blobs - 1 - i]);
      ASSERT_EQ(iter->value(), blobs[num_blobs - 1 - i]);
      ASSERT_OK(iter->status());

      ++i;
    }

    ASSERT_OK(iter->status());
    ASSERT_EQ(i, num_blobs);
  }
}

TEST_F(DBBlobBasicTest, MultiGetBlobs) {
  constexpr size_t min_blob_size = 6;

  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = min_blob_size;

  Reopen(options);

  // Put then retrieve three key-values. The first value is below the size limit
  // and is thus stored inline; the other two are stored separately as blobs.
  constexpr size_t num_keys = 3;

  constexpr char first_key[] = "first_key";
  constexpr char first_value[] = "short";
  static_assert(sizeof(first_value) - 1 < min_blob_size,
                "first_value too long to be inlined");

  ASSERT_OK(Put(first_key, first_value));

  constexpr char second_key[] = "second_key";
  constexpr char second_value[] = "long_value";
  static_assert(sizeof(second_value) - 1 >= min_blob_size,
                "second_value too short to be stored as blob");

  ASSERT_OK(Put(second_key, second_value));

  constexpr char third_key[] = "third_key";
  constexpr char third_value[] = "other_long_value";
  static_assert(sizeof(third_value) - 1 >= min_blob_size,
                "third_value too short to be stored as blob");

  ASSERT_OK(Put(third_key, third_value));

  ASSERT_OK(Flush());

  ReadOptions read_options;

  std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], second_value);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], third_value);
  }

  // Try again with no I/O allowed. The table and the necessary blocks should
  // already be in their respective caches. The first (inlined) value should be
  // successfully read; however, the two blob values could only be read from the
  // blob file, so for those the read should return Incomplete.
  read_options.read_tier = kBlockCacheTier;

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_TRUE(statuses[1].IsIncomplete());

    ASSERT_TRUE(statuses[2].IsIncomplete());
  }
}

TEST_F(DBBlobBasicTest, MultiGetBlobsFromCache) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 2 << 20;  // 2MB
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  constexpr size_t min_blob_size = 6;
  options.min_blob_size = min_blob_size;
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  DestroyAndReopen(options);

  // Put then retrieve three key-values. The first value is below the size limit
  // and is thus stored inline; the other two are stored separately as blobs.
  constexpr size_t num_keys = 3;

  constexpr char first_key[] = "first_key";
  constexpr char first_value[] = "short";
  static_assert(sizeof(first_value) - 1 < min_blob_size,
                "first_value too long to be inlined");

  ASSERT_OK(Put(first_key, first_value));

  constexpr char second_key[] = "second_key";
  constexpr char second_value[] = "long_value";
  static_assert(sizeof(second_value) - 1 >= min_blob_size,
                "second_value too short to be stored as blob");

  ASSERT_OK(Put(second_key, second_value));

  constexpr char third_key[] = "third_key";
  constexpr char third_value[] = "other_long_value";
  static_assert(sizeof(third_value) - 1 >= min_blob_size,
                "third_value too short to be stored as blob");

  ASSERT_OK(Put(third_key, third_value));

  ASSERT_OK(Flush());

  ReadOptions read_options;
  read_options.fill_cache = false;

  std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], second_value);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], third_value);
  }

  // Load the SST blocks into the block cache. The inlined key does not read
  // the blob file, so the blob cache stays empty.
  {
    ReadOptions fill_block_cache_options;
    std::string value;
    ASSERT_OK(db_->Get(fill_block_cache_options, first_key, &value));
    ASSERT_EQ(value, first_value);
  }

  // Try again with no I/O allowed. The first (inlined) value should be
  // successfully read; however, the two blob values could only be read from the
  // blob file, so for those the read should return Incomplete.
  read_options.read_tier = kBlockCacheTier;

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_TRUE(statuses[1].IsIncomplete());

    ASSERT_TRUE(statuses[2].IsIncomplete());
  }

  // Fill the cache when reading blobs from the blob file.
  read_options.read_tier = kReadAllTier;
  read_options.fill_cache = true;

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], second_value);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], third_value);
  }

  // Try again with no I/O allowed. All blobs should be successfully read from
  // the cache.
  read_options.read_tier = kBlockCacheTier;

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], second_value);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], third_value);
  }
}

TEST_F(DBBlobBasicTest, MultiGetWithDirectIO) {
  Options options = GetDefaultOptions();

  // First, create an external SST file ["b"].
  const std::string file_path = dbname_ + "/test.sst";
  {
    SstFileWriter sst_file_writer(EnvOptions(), GetDefaultOptions());
    Status s = sst_file_writer.Open(file_path);
    ASSERT_OK(s);
    ASSERT_OK(sst_file_writer.Put("b", "b_value"));
    ASSERT_OK(sst_file_writer.Finish());
  }

  options.enable_blob_files = true;
  options.min_blob_size = 1000;
  options.use_direct_reads = true;
  options.allow_ingest_behind = true;

  // Open DB with fixed-prefix sst-partitioner so that compaction will cut
  // new table file when encountering a new key whose 1-byte prefix changes.
  constexpr size_t key_len = 1;
  options.sst_partitioner_factory =
      NewSstPartitionerFixedPrefixFactory(key_len);

  Status s = TryReopen(options);
  if (s.IsInvalidArgument()) {
    ROCKSDB_GTEST_SKIP("This test requires direct IO support");
    return;
  }
  ASSERT_OK(s);

  constexpr size_t num_keys = 3;
  constexpr size_t blob_size = 3000;

  constexpr char first_key[] = "a";
  const std::string first_blob(blob_size, 'a');
  ASSERT_OK(Put(first_key, first_blob));

  constexpr char second_key[] = "b";
  const std::string second_blob(2 * blob_size, 'b');
  ASSERT_OK(Put(second_key, second_blob));

  constexpr char third_key[] = "d";
  const std::string third_blob(blob_size, 'd');
  ASSERT_OK(Put(third_key, third_blob));

  // first_blob, second_blob and third_blob in the same blob file.
  //      SST                    Blob file
  // L0  ["a",    "b",    "d"]   |'aaaa', 'bbbb', 'dddd'|
  //       |       |       |         ^       ^        ^
  //       |       |       |         |       |        |
  //       |       |       +---------|-------|--------+
  //       |       +-----------------|-------+
  //       +-------------------------+
  ASSERT_OK(Flush());

  constexpr char fourth_key[] = "c";
  const std::string fourth_blob(blob_size, 'c');
  ASSERT_OK(Put(fourth_key, fourth_blob));
  // fourth_blob in another blob file.
  //      SST                    Blob file                 SST     Blob file
  // L0  ["a",    "b",    "d"]   |'aaaa', 'bbbb', 'dddd'|  ["c"]   |'cccc'|
  //       |       |       |         ^       ^        ^      |       ^
  //       |       |       |         |       |        |      |       |
  //       |       |       +---------|-------|--------+      +-------+
  //       |       +-----------------|-------+
  //       +-------------------------+
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                              /*end=*/nullptr));

  // Due to the above sst partitioner, we get 4 L1 files. The blob files are
  // unchanged.
  //                             |'aaaa', 'bbbb', 'dddd'|  |'cccc'|
  //                                 ^       ^     ^         ^
  //                                 |       |     |         |
  // L0                              |       |     |         |
  // L1  ["a"]   ["b"]   ["c"]       |       |   ["d"]       |
  //       |       |       |         |       |               |
  //       |       |       +---------|-------|---------------+
  //       |       +-----------------|-------+
  //       +-------------------------+
  ASSERT_EQ(4, NumTableFilesAtLevel(/*level=*/1));

  {
    // Ingest the external SST file into bottommost level.
    std::vector<std::string> ext_files{file_path};
    IngestExternalFileOptions opts;
    opts.ingest_behind = true;
    ASSERT_OK(
        db_->IngestExternalFile(db_->DefaultColumnFamily(), ext_files, opts));
  }

  // Now the database becomes as follows.
  //                             |'aaaa', 'bbbb', 'dddd'|  |'cccc'|
  //                                 ^       ^     ^         ^
  //                                 |       |     |         |
  // L0                              |       |     |         |
  // L1  ["a"]   ["b"]   ["c"]       |       |   ["d"]       |
  //       |       |       |         |       |               |
  //       |       |       +---------|-------|---------------+
  //       |       +-----------------|-------+
  //       +-------------------------+
  //
  // L6          ["b"]

  {
    // Compact ["b"] to bottommost level.
    Slice begin = Slice(second_key);
    Slice end = Slice(second_key);
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(cro, &begin, &end));
  }

  //                             |'aaaa', 'bbbb', 'dddd'|  |'cccc'|
  //                                 ^       ^     ^         ^
  //                                 |       |     |         |
  // L0                              |       |     |         |
  // L1  ["a"]           ["c"]       |       |   ["d"]       |
  //       |               |         |       |               |
  //       |               +---------|-------|---------------+
  //       |       +-----------------|-------+
  //       +-------|-----------------+
  //               |
  // L6          ["b"]
  ASSERT_EQ(3, NumTableFilesAtLevel(/*level=*/1));
  ASSERT_EQ(1, NumTableFilesAtLevel(/*level=*/6));

  bool called = false;
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::MultiRead:AlignedReqs", [&](void* arg) {
        auto* aligned_reqs = static_cast<std::vector<FSReadRequest>*>(arg);
        assert(aligned_reqs);
        ASSERT_EQ(1, aligned_reqs->size());
        called = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::array<Slice, num_keys> keys{{first_key, third_key, second_key}};

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    // The MultiGet(), when constructing the KeyContexts, will process the keys
    // in such order: a, d, b. The reason is that ["a"] and ["d"] are in L1,
    // while ["b"] resides in L6.
    // Consequently, the original FSReadRequest list prepared by
    // Version::MultiGetblob() will be for "a", "d" and "b". It is unsorted as
    // follows:
    //
    // ["a", offset=30, len=3033],
    // ["d", offset=9096, len=3033],
    // ["b", offset=3063, len=6033]
    //
    // If we do not sort them before calling MultiRead() in DirectIO, then the
    // underlying IO merging logic will yield two requests.
    //
    // [offset=0, len=4096] (for "a")
    // [offset=0, len=12288] (result of merging the request for "d" and "b")
    //
    // We need to sort them in Version::MultiGetBlob() so that the underlying
    // IO merging logic in DirectIO mode works as expected. The correct
    // behavior will be one aligned request:
    //
    // [offset=0, len=12288]

    db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    ASSERT_TRUE(called);

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_blob);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], third_blob);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], second_blob);
  }
}

TEST_F(DBBlobBasicTest, MultiGetBlobsFromMultipleFiles) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 2 << 20;  // 2MB
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  options.min_blob_size = 0;
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  Reopen(options);

  constexpr size_t kNumBlobFiles = 3;
  constexpr size_t kNumBlobsPerFile = 3;
  constexpr size_t kNumKeys = kNumBlobsPerFile * kNumBlobFiles;

  std::vector<std::string> key_strs;
  std::vector<std::string> value_strs;
  for (size_t i = 0; i < kNumBlobFiles; ++i) {
    for (size_t j = 0; j < kNumBlobsPerFile; ++j) {
      std::string key = "key" + std::to_string(i) + "_" + std::to_string(j);
      std::string value =
          "value_as_blob" + std::to_string(i) + "_" + std::to_string(j);
      ASSERT_OK(Put(key, value));
      key_strs.push_back(key);
      value_strs.push_back(value);
    }
    ASSERT_OK(Flush());
  }
  assert(key_strs.size() == kNumKeys);
  std::array<Slice, kNumKeys> keys;
  for (size_t i = 0; i < keys.size(); ++i) {
    keys[i] = key_strs[i];
  }

  ReadOptions read_options;
  read_options.read_tier = kReadAllTier;
  read_options.fill_cache = false;

  {
    std::array<PinnableSlice, kNumKeys> values;
    std::array<Status, kNumKeys> statuses;
    db_->MultiGet(read_options, db_->DefaultColumnFamily(), kNumKeys,
                  keys.data(), values.data(), statuses.data());

    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(value_strs[i], values[i]);
    }
  }

  read_options.read_tier = kBlockCacheTier;

  {
    std::array<PinnableSlice, kNumKeys> values;
    std::array<Status, kNumKeys> statuses;
    db_->MultiGet(read_options, db_->DefaultColumnFamily(), kNumKeys,
                  keys.data(), values.data(), statuses.data());

    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_TRUE(statuses[i].IsIncomplete());
      ASSERT_TRUE(values[i].empty());
    }
  }

  read_options.read_tier = kReadAllTier;
  read_options.fill_cache = true;

  {
    std::array<PinnableSlice, kNumKeys> values;
    std::array<Status, kNumKeys> statuses;
    db_->MultiGet(read_options, db_->DefaultColumnFamily(), kNumKeys,
                  keys.data(), values.data(), statuses.data());

    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(value_strs[i], values[i]);
    }
  }

  read_options.read_tier = kBlockCacheTier;

  {
    std::array<PinnableSlice, kNumKeys> values;
    std::array<Status, kNumKeys> statuses;
    db_->MultiGet(read_options, db_->DefaultColumnFamily(), kNumKeys,
                  keys.data(), values.data(), statuses.data());

    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(value_strs[i], values[i]);
    }
  }
}

TEST_F(DBBlobBasicTest, GetBlobCorruptIndex) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  ASSERT_OK(Put(key, blob));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(
      "Version::Get::TamperWithBlobIndex", [](void* arg) {
        Slice* const blob_index = static_cast<Slice*>(arg);
        assert(blob_index);
        assert(!blob_index->empty());
        blob_index->remove_prefix(1);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  PinnableSlice result;
  ASSERT_TRUE(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result)
                  .IsCorruption());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBBlobBasicTest, MultiGetBlobCorruptIndex) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;

  DestroyAndReopen(options);

  constexpr size_t kNumOfKeys = 3;
  std::array<std::string, kNumOfKeys> key_strs;
  std::array<std::string, kNumOfKeys> value_strs;
  std::array<Slice, kNumOfKeys + 1> keys;
  for (size_t i = 0; i < kNumOfKeys; ++i) {
    key_strs[i] = "foo" + std::to_string(i);
    value_strs[i] = "blob_value" + std::to_string(i);
    ASSERT_OK(Put(key_strs[i], value_strs[i]));
    keys[i] = key_strs[i];
  }

  constexpr char key[] = "key";
  constexpr char blob[] = "blob";
  ASSERT_OK(Put(key, blob));
  keys[kNumOfKeys] = key;

  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(
      "Version::MultiGet::TamperWithBlobIndex", [&key](void* arg) {
        KeyContext* const key_context = static_cast<KeyContext*>(arg);
        assert(key_context);
        assert(key_context->key);

        if (*(key_context->key) == key) {
          Slice* const blob_index = key_context->value;
          assert(blob_index);
          assert(!blob_index->empty());
          blob_index->remove_prefix(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::array<PinnableSlice, kNumOfKeys + 1> values;
  std::array<Status, kNumOfKeys + 1> statuses;
  db_->MultiGet(ReadOptions(), dbfull()->DefaultColumnFamily(), kNumOfKeys + 1,
                keys.data(), values.data(), statuses.data(),
                /*sorted_input=*/false);
  for (size_t i = 0; i < kNumOfKeys + 1; ++i) {
    if (i != kNumOfKeys) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ("blob_value" + std::to_string(i), values[i]);
    } else {
      ASSERT_TRUE(statuses[i].IsCorruption());
    }
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBBlobBasicTest, MultiGetBlobExceedSoftLimit) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr size_t kNumOfKeys = 3;
  std::array<std::string, kNumOfKeys> key_bufs;
  std::array<std::string, kNumOfKeys> value_bufs;
  std::array<Slice, kNumOfKeys> keys;
  for (size_t i = 0; i < kNumOfKeys; ++i) {
    key_bufs[i] = "foo" + std::to_string(i);
    value_bufs[i] = "blob_value" + std::to_string(i);
    ASSERT_OK(Put(key_bufs[i], value_bufs[i]));
    keys[i] = key_bufs[i];
  }
  ASSERT_OK(Flush());

  std::array<PinnableSlice, kNumOfKeys> values;
  std::array<Status, kNumOfKeys> statuses;
  ReadOptions read_opts;
  read_opts.value_size_soft_limit = 1;
  db_->MultiGet(read_opts, dbfull()->DefaultColumnFamily(), kNumOfKeys,
                keys.data(), values.data(), statuses.data(),
                /*sorted_input=*/true);
  for (const auto& s : statuses) {
    ASSERT_TRUE(s.IsAborted());
  }
}

TEST_F(DBBlobBasicTest, GetBlobInlinedTTLIndex) {
  constexpr uint64_t min_blob_size = 10;

  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = min_blob_size;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob[] = "short";
  static_assert(sizeof(short) - 1 < min_blob_size,
                "Blob too long to be inlined");

  // Fake an inlined TTL blob index.
  std::string blob_index;

  constexpr uint64_t expiration = 1234567890;

  BlobIndex::EncodeInlinedTTL(&blob_index, expiration, blob);

  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::PutBlobIndex(&batch, 0, key, blob_index));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  ASSERT_OK(Flush());

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  ASSERT_EQ(properties.begin()->second->referenced_blob_bytes, 0U);

  PinnableSlice result;
  ASSERT_TRUE(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result)
                  .IsCorruption());
}

TEST_F(DBBlobBasicTest, GetBlobIndexWithInvalidFileNumber) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key[] = "key";

  // Fake a blob index referencing a non-existent blob file.
  std::string blob_index;

  constexpr uint64_t blob_file_number = 1000;
  constexpr uint64_t offset = 1234;
  constexpr uint64_t size = 5678;

  BlobIndex::EncodeBlob(&blob_index, blob_file_number, offset, size,
                        kNoCompression);

  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::PutBlobIndex(&batch, 0, key, blob_index));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  ASSERT_OK(Flush());

  PinnableSlice result;
  ASSERT_TRUE(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result)
                  .IsCorruption());
}

TEST_F(DBBlobBasicTest, GenerateIOTracing) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  std::string trace_file = dbname_ + "/io_trace_file";

  Reopen(options);
  {
    // Create IO trace file
    std::unique_ptr<TraceWriter> trace_writer;
    ASSERT_OK(
        NewFileTraceWriter(env_, EnvOptions(), trace_file, &trace_writer));
    ASSERT_OK(db_->StartIOTrace(TraceOptions(), std::move(trace_writer)));

    constexpr char key[] = "key";
    constexpr char blob_value[] = "blob_value";

    ASSERT_OK(Put(key, blob_value));
    ASSERT_OK(Flush());
    ASSERT_EQ(Get(key), blob_value);

    ASSERT_OK(db_->EndIOTrace());
    ASSERT_OK(env_->FileExists(trace_file));
  }
  {
    // Parse trace file to check file operations related to blob files are
    // recorded.
    std::unique_ptr<TraceReader> trace_reader;
    ASSERT_OK(
        NewFileTraceReader(env_, EnvOptions(), trace_file, &trace_reader));
    IOTraceReader reader(std::move(trace_reader));

    IOTraceHeader header{};
    ASSERT_OK(reader.ReadHeader(&header));
    ASSERT_EQ(kMajorVersion, static_cast<int>(header.rocksdb_major_version));
    ASSERT_EQ(kMinorVersion, static_cast<int>(header.rocksdb_minor_version));

    // Read records.
    int blob_files_op_count = 0;
    Status status;
    while (true) {
      IOTraceRecord record;
      status = reader.ReadIOOp(&record);
      if (!status.ok()) {
        break;
      }
      if (record.file_name.find("blob") != std::string::npos) {
        blob_files_op_count++;
      }
    }
    // Assuming blob files will have Append, Close and then Read operations.
    ASSERT_GT(blob_files_op_count, 2);
  }
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryMissingNewestBlobFile) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;
  Reopen(options);

  ASSERT_OK(dbfull()->DisableFileDeletions());
  constexpr int kNumTableFiles = 2;
  for (int i = 0; i < kNumTableFiles; ++i) {
    for (char ch = 'a'; ch != 'c'; ++ch) {
      std::string key(1, ch);
      ASSERT_OK(Put(key, "value" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
  }

  Close();

  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  std::string blob_file_path;
  uint64_t max_blob_file_num = kInvalidBlobFileNumber;
  for (const auto& fname : files) {
    uint64_t file_num = 0;
    FileType type;
    if (ParseFileName(fname, &file_num, /*info_log_name_prefix=*/"", &type) &&
        type == kBlobFile) {
      if (file_num > max_blob_file_num) {
        max_blob_file_num = file_num;
        blob_file_path = dbname_ + "/" + fname;
      }
    }
  }
  ASSERT_OK(env_->DeleteFile(blob_file_path));

  options.best_efforts_recovery = true;
  Reopen(options);
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "a", &value));
  ASSERT_EQ("value" + std::to_string(kNumTableFiles - 2), value);
}

TEST_F(DBBlobBasicTest,
       BestEffortsRecoveryAcceptsObsoleteBlobFileInAtomicGroup) {
  // With two column families, atomic flush writes atomic groups. Best-efforts
  // recovery then installs only a point (the state after one MANIFEST edit)
  // whose files are all present. A blob file that the primary deleted as
  // obsolete is not part of any later point, so it must not stop recovery at
  // an older point.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;
  options.atomic_flush = true;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  const std::vector<std::string> cf_names{kDefaultColumnFamilyName, "pikachu"};
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put(1, "a", "va1"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  ASSERT_OK(Put("z", "vz"));
  ASSERT_OK(Put(1, "z", "vz1"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  const uint64_t garbage_blob = GetBlobFileNumbers().back();
  ASSERT_OK(Delete("z"));
  ASSERT_OK(Put(1, "b", "vb1"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  // The compaction reads only the SSTs of "z" in the default column family.
  // It drops the value and the tombstone, so no SST links the blob file of
  // "z" and all its values count as garbage. The primary deletes that file.
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  const Slice begin("y");
  const Slice end("zz");
  ASSERT_OK(db_->CompactRange(compact, handles_[0], &begin, &end));
  WaitForCompactOptions wait_options;
  wait_options.wait_for_purge = true;
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, garbage_blob)).code(),
            Status::kNotFound);
  ASSERT_OK(Put("late", "vl"));
  ASSERT_OK(Put(1, "late", "vl1"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  Close();

  options.best_efforts_recovery = true;
  ReopenWithColumnFamilies(cf_names, options);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("z"), "NOT_FOUND");
  ASSERT_EQ(Get("late"), "vl");
  ASSERT_EQ(Get(1, "z"), "vz1");
  ASSERT_EQ(Get(1, "late"), "vl1");
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFencedNeedsEveryListedBlobFile) {
  // In a column family with the blob indirection format fence, best-efforts
  // recovery accepts a MANIFEST point only when every blob file that the
  // point lists exists (see BlobFileLinksDescribeAllReferences() in
  // db/version_builder.cc).
  //
  // In this example, blob file B1 holds "a1" and "b1", and blob file B2 holds
  // "a2" and "b2". A full compaction writes one SST with all four keys, whose
  // oldest blob file is B1, so no SST links B2. File deletions are disabled,
  // so the flushed SSTs stay on disk. Then B2 is deleted. The points after the
  // second flush and after the compaction list B2, so recovery does not accept
  // them. It falls back to the point after the first flush: "a1" and "b1"
  // read their values and "a2" and "b2" are NotFound, never Corruption.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(dbfull()->DisableFileDeletions());
  ASSERT_OK(Put("a1", "value-a1"));
  ASSERT_OK(Put("b1", "value-b1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a2", "value-a2"));
  ASSERT_OK(Put("b2", "value-b2"));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2U);
  const uint64_t b2 = blob_files[1];
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  {
    ColumnFamilyData* const cfd =
        dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
    const VersionStorageInfo* const storage = cfd->current()->storage_info();
    ASSERT_TRUE(storage->HasBlobIndirectionFormat());
    const auto b2_meta = storage->GetBlobFileMetaData(b2);
    ASSERT_NE(b2_meta, nullptr);
    ASSERT_TRUE(b2_meta->GetLinkedSsts().empty());
  }
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, b2)));

  options.best_efforts_recovery = true;
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("a1"), "value-a1");
  ASSERT_EQ(Get("b1"), "value-b1");
  for (const char* key : {"a2", "b2"}) {
    std::string value;
    const Status s = db_->Get(ReadOptions(), key, &value);
    ASSERT_TRUE(s.IsNotFound()) << key << ": " << s.ToString();
  }
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFencedKeepsObsoleteNormalBlobFile) {
  // A normal blob file (not an indirect origin) leaves the Version without a
  // MANIFEST record when no SST links it and all its values are garbage, and
  // the DB then deletes it. Its addition stays in the MANIFEST. In a column
  // family with the format fence, best-efforts recovery must still accept the
  // newest point of a healthy DB, so such a file does not count as a missing
  // needed file.
  //
  // Normal blob file N is written with enable_blob_indirection off. A reopen
  // turns the option on (the new MANIFEST lists N), and a flush writes the
  // fence. Then new values and a full compaction make all of N garbage, so N
  // leaves the Version and is deleted, in the same MANIFEST.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Put("b", "old-b"));
  ASSERT_OK(Flush());
  const uint64_t normal = GetBlobFileNumbers().back();

  options.enable_blob_indirection = true;
  Reopen(options);
  ASSERT_OK(Put("fence", "value-fence"));
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_TRUE(cfd->current()->storage_info()->HasBlobIndirectionFormat());
  {
    const auto meta =
        cfd->current()->storage_info()->GetBlobFileMetaData(normal);
    ASSERT_NE(meta, nullptr);
    ASSERT_FALSE(meta->IsIndirectOrigin());
  }
  ASSERT_OK(Put("a", "new-a"));
  ASSERT_OK(Put("b", "new-b"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  dbfull()->TEST_DeleteObsoleteFiles();
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFileMetaData(normal),
            nullptr);
  ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, normal)).IsNotFound());
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());
  Close();

  options.best_efforts_recovery = true;
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ(Get("a"), "new-a");
  EXPECT_EQ(Get("b"), "new-b");
  EXPECT_EQ(Get("fence"), "value-fence");
  EXPECT_EQ(Get("late"), "value-late");
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFencedAfterRepairOpenKeepsData) {
  // An open with best_efforts_blob_db_repair records a missing blob file as
  // dropped. A later plain best-efforts open of the then healthy DB must not
  // count the dropped file as a missing needed file, so it keeps the data
  // written after the repair open.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("kept", "value-kept"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("lost", "value-lost"));
  ASSERT_OK(Flush());
  const uint64_t lost = GetBlobFileNumbers().back();
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, lost)));

  Options repair = options;
  repair.best_efforts_recovery = true;
  repair.best_efforts_blob_db_repair = true;
  ASSERT_OK(TryReopen(repair));
  ASSERT_EQ(Get("kept"), "value-kept");
  ASSERT_EQ(Get("lost"), "NOT_FOUND");
  ASSERT_OK(Put("after", "value-after"));
  ASSERT_OK(Flush());
  Close();

  Options plain = options;
  plain.best_efforts_recovery = true;
  ASSERT_OK(TryReopen(plain));
  EXPECT_EQ(Get("kept"), "value-kept");
  EXPECT_EQ(Get("lost"), "NOT_FOUND");
  EXPECT_EQ(Get("after"), "value-after");
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFencedKeepsNormalBlobBelowOldest) {
  // The save rule drops a normal blob file that is below the smallest
  // oldest_blob_file_number of the saved SSTs, whatever its garbage count. So
  // the DB deletes such a file, and best-efforts recovery in a fenced column
  // family must not count it as a missing needed file.
  //
  // Normal blob file N holds "a" and is written with enable_blob_indirection
  // off. A reopen turns the option on (the new MANIFEST lists N), and a flush
  // writes the fence. DeleteFilesInRange() then removes the SST that holds
  // "a". No SST links N any more, and N is below the oldest blob file of the
  // remaining SSTs, so N leaves the Version and is deleted.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "value-a"));
  ASSERT_OK(Flush());
  const uint64_t normal = GetBlobFileNumbers().back();
  MoveFilesToLevel(1);

  options.enable_blob_indirection = true;
  Reopen(options);
  ASSERT_OK(Put("m", "value-m"));
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_TRUE(cfd->current()->storage_info()->HasBlobIndirectionFormat());
  const Slice begin("a");
  const Slice end("b");
  ASSERT_OK(
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end));
  // A census build that still runs holds the Version with N.
  DeleteObsoleteFilesAfterCensus();
  cfd = dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobFileMetaData(normal),
            nullptr);
  ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, normal)).IsNotFound());
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());
  Close();

  options.best_efforts_recovery = true;
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ(Get("a"), "NOT_FOUND");
  EXPECT_EQ(Get("m"), "value-m");
  EXPECT_EQ(Get("late"), "value-late");
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryFencedNeedsUnretiredOrigin) {
  // The save rule keeps an indirect origin until a blob file retirement record
  // removes it, even when all its values count as garbage. So best-efforts
  // recovery in a fenced column family counts a missing, unretired indirect
  // origin as needed, whatever its garbage count, and does not accept a point
  // that lists it.
  //
  // Indirect origin O holds the first value of "x". A new value and a full
  // compaction make all of O garbage, but no GC retires O. Then O is deleted
  // from disk. Every point after O's addition lists O, so recovery falls back
  // to the first point, an empty DB: no read returns Corruption.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("x", "old-x"));
  ASSERT_OK(Flush());
  const uint64_t origin = GetBlobFileNumbers().back();
  ASSERT_OK(Put("x", "new-x"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  {
    const auto meta =
        cfd->current()->storage_info()->GetBlobFileMetaData(origin);
    ASSERT_NE(meta, nullptr);
    ASSERT_TRUE(meta->IsIndirectOrigin());
    ASSERT_TRUE(meta->GetLinkedSsts().empty());
    ASSERT_EQ(meta->GetGarbageBlobCount(), meta->GetTotalBlobCount());
  }
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, origin)));

  options.best_efforts_recovery = true;
  ASSERT_OK(TryReopen(options));
  for (const char* key : {"x", "late"}) {
    std::string value;
    const Status s = db_->Get(ReadOptions(), key, &value);
    ASSERT_TRUE(s.IsNotFound()) << key << ": " << s.ToString();
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairRecordsMissingBlobFile) {
  Options options = MissingBlobRepairOptions();
  options.statistics = CreateDBStatistics();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  // Values in the dropped blob file read as deleted.
  ASSERT_OK(options.statistics->Reset());
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_DROPPED_BLOB_READ_COUNT),
            0);
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(options.statistics->getAndResetTickerCount(
                BLOB_DB_DROPPED_BLOB_READ_COUNT),
            2);

  std::vector<std::string> values;
  const std::vector<Status> statuses =
      db_->MultiGet(ReadOptions(), {"a", "b", "c", "d"}, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va");
  ASSERT_EQ(statuses[1].code(), Status::kNotFound) << statuses[1].ToString();
  ASSERT_OK(statuses[2]);
  ASSERT_EQ(values[2], "vc");
  ASSERT_EQ(statuses[3].code(), Status::kNotFound) << statuses[3].ToString();
  ASSERT_EQ(options.statistics->getAndResetTickerCount(
                BLOB_DB_DROPPED_BLOB_READ_COUNT),
            2);

  ASSERT_EQ(ScanAll(), "a=va;c=vc;");
  ReadOptions unprepared_read_options;
  unprepared_read_options.allow_unprepared_value = true;
  ASSERT_EQ(ScanAll(unprepared_read_options), "a=va;c=vc;");
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    ASSERT_OK(options.statistics->Reset());
    iter->Seek("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "c");
    ASSERT_EQ(options.statistics->getAndResetTickerCount(
                  BLOB_DB_DROPPED_BLOB_READ_COUNT),
              1);
    iter->SeekForPrev("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "a");
    iter->Seek("d");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // The record is persisted in the MANIFEST. It outlives regular reopens and
  // is replayed by later best-efforts recovery or repair.
  Options recovery_options = options;
  recovery_options.best_efforts_recovery = true;
  for (const Options& reopen_options :
       {options, options, recovery_options, RepairOptions(options)}) {
    Reopen(reopen_options);
    ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
    ASSERT_EQ(Get("a"), "va");
    ASSERT_EQ(Get("b"), "NOT_FOUND");
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairCountsOnlyDecidingEntries) {
  // Reads count a lost value once, and only when it decides what they return,
  // in either scan direction.
  Options options = MissingBlobRepairOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  // "b" and "c" get two versions each in the newer blob file.
  ASSERT_OK(Put("b", "b1"));
  ASSERT_OK(Put("c", "c1"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("b", "b2"));
  ASSERT_OK(Put("c", "c2"));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2);
  const uint64_t missing_blob_file = blob_files.back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  db_->ReleaseSnapshot(snapshot);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));

  Reopen(RepairOptions(options));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  // A newer healthy version hides the lost versions of "c".
  ASSERT_OK(Put("c", "c3"));
  ASSERT_OK(Flush());

  // With max_sequential_skip_in_iterations=1, reverse iteration seeks to the
  // newest version of "b" and "c" after reading their oldest one.
  for (const char* const max_skip : {"8", "1"}) {
    SCOPED_TRACE(std::string("max_skip=") + max_skip);
    ASSERT_OK(dbfull()->SetOptions(
        {{"max_sequential_skip_in_iterations", max_skip}}));
    ASSERT_OK(options.statistics->Reset());
    // A forward and a reverse scan each count "b" once and "c" never.
    ASSERT_EQ(ScanAll(), "a=va;c=c3;");
    ASSERT_EQ(
        options.statistics->getTickerCount(BLOB_DB_DROPPED_BLOB_READ_COUNT), 2);
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairKeepsOlderVersionsHidden) {
  // A value in a dropped blob file hides the older versions of its key, as the
  // deletion that compaction writes in its place does.
  Options options = MissingBlobRepairOptions();
  // Makes reverse iteration over "b" seek to its newest version.
  options.max_sequential_skip_in_iterations = 1;
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
      options, /*preserve_older_value=*/true, /*delete_oldest=*/false,
      &missing_blob_file));
  Reopen(RepairOptions(options));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});

  for (const bool compacted : {false, true}) {
    SCOPED_TRACE(compacted ? "after compaction" : "before compaction");
    ASSERT_EQ(Get("b"), "NOT_FOUND");
    std::vector<std::string> values;
    const std::vector<Status> statuses =
        db_->MultiGet(ReadOptions(), {"b"}, &values);
    ASSERT_EQ(statuses[0].code(), Status::kNotFound) << statuses[0].ToString();
    ASSERT_EQ(ScanAll(), "a=va;c=vc;");
    ReadOptions unprepared_read_options;
    unprepared_read_options.allow_unprepared_value = true;
    ASSERT_EQ(ScanAll(unprepared_read_options), "a=va;c=vc;");
    ReadOptions cache_only_read_options;
    cache_only_read_options.read_tier = kBlockCacheTier;
    std::string value;
    ASSERT_EQ(db_->Get(cache_only_read_options, "b", &value).code(),
              Status::kNotFound);

    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairMergesWithoutLostBase) {
  // A merge on top of a value in a dropped blob file merges with no base
  // value, as it does on top of the deletion that compaction writes.
  Options options = MissingBlobRepairOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  // A lost value that is the only version of its key has no merge operands.
  {
    std::vector<PinnableSlice> operands(1);
    GetMergeOperandsOptions merge_operands_options;
    merge_operands_options.expected_max_number_of_operands = 1;
    int number_of_operands = 0;
    ASSERT_EQ(
        db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(), "d",
                              operands.data(), &merge_operands_options,
                              &number_of_operands)
            .code(),
        Status::kNotFound);
  }

  ASSERT_OK(Merge("a", "ma"));
  ASSERT_OK(Merge("b", "mb"));
  for (const char* const stage : {"memtable", "flushed", "compacted"}) {
    SCOPED_TRACE(stage);
    if (std::string(stage) == "flushed") {
      ASSERT_OK(Flush());
    } else if (std::string(stage) == "compacted") {
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    }
    ASSERT_EQ(Get("a"), "va,ma");
    ASSERT_EQ(Get("b"), "mb");
    std::vector<std::string> values;
    const std::vector<Status> statuses =
        db_->MultiGet(ReadOptions(), {"a", "b"}, &values);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], "va,ma");
    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], "mb");
    ASSERT_EQ(ScanAll(), "a=va,ma;b=mb;c=vc;");
    // Makes reverse iteration over "a" and "b" seek to their newest versions.
    ASSERT_OK(
        dbfull()->SetOptions({{"max_sequential_skip_in_iterations", "1"}}));
    ASSERT_EQ(ScanAll(), "a=va,ma;b=mb;c=vc;");
    ASSERT_OK(
        dbfull()->SetOptions({{"max_sequential_skip_in_iterations", "8"}}));

    std::vector<PinnableSlice> operands(2);
    GetMergeOperandsOptions merge_operands_options;
    merge_operands_options.expected_max_number_of_operands = 2;
    int number_of_operands = 0;
    ASSERT_OK(db_->GetMergeOperands(
        ReadOptions(), db_->DefaultColumnFamily(), "b", operands.data(),
        &merge_operands_options, &number_of_operands));
    ASSERT_EQ(number_of_operands, 1);
    ASSERT_EQ(operands[0], "mb");
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairDropsLostWideColumns) {
  // A wide-column entity loses its columns stored in a dropped blob file, as
  // in compaction, and reads as deleted once it has no column left.
  Options options = MissingBlobRepairOptions();
  options.min_blob_size = 8;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.statistics = CreateDBStatistics();
  // Required by GetEntityLazy.
  options.max_open_files = -1;
  DestroyAndReopen(options);
  const std::string big(16, 'b');
  ASSERT_OK(Put("a", big));
  ASSERT_OK(Flush());
  ColumnFamilyHandle* cf = db_->DefaultColumnFamily();
  // "e1" keeps its small inline column. "e2", and "e3" without a default
  // column, lose every column. "e4" and "e5" get merges on top.
  for (const char* const key : {"e1", "e4"}) {
    ASSERT_OK(db_->PutEntity(WriteOptions(), cf, key,
                             {{kDefaultWideColumnName, big}, {"small", "s"}}));
  }
  for (const char* const key : {"e2", "e5"}) {
    ASSERT_OK(db_->PutEntity(WriteOptions(), cf, key,
                             {{kDefaultWideColumnName, big}, {"x", big}}));
  }
  ASSERT_OK(db_->PutEntity(WriteOptions(), cf, "e3", {{"x", big}, {"y", big}}));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2);
  const uint64_t missing_blob_file = blob_files.back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));

  Reopen(RepairOptions(options));
  cf = db_->DefaultColumnFamily();
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_OK(Merge("e4", "m4"));
  ASSERT_OK(Merge("e5", "m5"));
  ASSERT_OK(Flush());

  auto columns_to_string = [](const WideColumns& columns) {
    std::string result;
    for (const WideColumn& column : columns) {
      result += (result.empty() ? "" : ";") + column.name().ToString() + ":" +
                column.value().ToString();
    }
    return result;
  };
  const std::vector<std::string> keys{"a", "e1", "e2", "e3", "e4", "e5"};
  // A merge treats a missing default column as an empty value.
  const std::vector<std::string> expected_values{
      big, "", "NOT_FOUND", "NOT_FOUND", ",m4", "m5"};
  const std::vector<std::string> expected_entities{
      ":" + big, "small:s", "NOT_FOUND", "NOT_FOUND", ":,m4;small:s", ":m5"};
  const std::string expected_scan =
      "a{:" + big + "}e1{small:s}e4{:,m4;small:s}e5{:m5}";

  for (const bool compacted : {false, true}) {
    SCOPED_TRACE(compacted ? "after compaction" : "before compaction");
    ASSERT_OK(options.statistics->Reset());
    for (size_t i = 0; i < keys.size(); ++i) {
      SCOPED_TRACE(keys[i]);
      ASSERT_EQ(Get(keys[i]), expected_values[i]);
      PinnableWideColumns entity;
      const Status s = db_->GetEntity(ReadOptions(), cf, keys[i], &entity);
      ASSERT_TRUE(s.ok() || s.IsNotFound()) << s.ToString();
      ASSERT_EQ(s.ok() ? columns_to_string(entity.columns()) : "NOT_FOUND",
                expected_entities[i]);

      LazyWideColumns lazy_entity;
      const Status lazy_s =
          db_->GetEntityLazy(ReadOptions(), cf, keys[i], &lazy_entity);
      ASSERT_TRUE(lazy_s.ok() || lazy_s.IsNotFound()) << lazy_s.ToString();
      std::string lazy_columns = lazy_s.ok() ? "" : "NOT_FOUND";
      for (size_t j = 0; lazy_s.ok() && j < lazy_entity.size(); ++j) {
        PinnableSlice value;
        ASSERT_OK(lazy_entity.ResolveColumn(lazy_entity[j], &value));
        lazy_columns += (j == 0 ? "" : ";") + lazy_entity[j].name().ToString() +
                        ":" + value.ToString();
      }
      ASSERT_EQ(lazy_columns, expected_entities[i]);
    }
    if (!compacted) {
      // Get, GetEntity and GetEntityLazy each read the five entities with
      // columns in the dropped blob file.
      ASSERT_EQ(
          options.statistics->getTickerCount(BLOB_DB_DROPPED_BLOB_READ_COUNT),
          3 * 5);
    }

    std::vector<Slice> key_slices(keys.begin(), keys.end());
    std::vector<PinnableWideColumns> entities(keys.size());
    std::vector<Status> statuses(keys.size());
    db_->MultiGetEntity(ReadOptions(), cf, keys.size(), key_slices.data(),
                        entities.data(), statuses.data());
    for (size_t i = 0; i < keys.size(); ++i) {
      SCOPED_TRACE(keys[i]);
      ASSERT_TRUE(statuses[i].ok() || statuses[i].IsNotFound())
          << statuses[i].ToString();
      ASSERT_EQ(statuses[i].ok() ? columns_to_string(entities[i].columns())
                                 : "NOT_FOUND",
                expected_entities[i]);
    }

    // With max_sequential_skip_in_iterations=0, reverse iteration seeks to
    // the newest version of every key.
    for (const char* const max_skip : {"8", "0"}) {
      ASSERT_OK(dbfull()->SetOptions(
          {{"max_sequential_skip_in_iterations", max_skip}}));
      for (const bool allow_unprepared_value : {false, true}) {
        SCOPED_TRACE(std::string("max_skip=") + max_skip +
                     (allow_unprepared_value ? " unprepared" : ""));
        ReadOptions read_options;
        read_options.allow_unprepared_value = allow_unprepared_value;
        std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
        std::string forward;
        for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
          ASSERT_TRUE(iter->PrepareValue());
          forward += iter->key().ToString() + "{" +
                     columns_to_string(iter->columns()) + "}";
        }
        ASSERT_OK(iter->status());
        ASSERT_EQ(forward, expected_scan);
        std::string reverse;
        for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
          ASSERT_TRUE(iter->PrepareValue());
          reverse.insert(0, iter->key().ToString() + "{" +
                                columns_to_string(iter->columns()) + "}");
        }
        ASSERT_OK(iter->status());
        ASSERT_EQ(reverse, expected_scan);
      }
    }
    ASSERT_OK(
        dbfull()->SetOptions({{"max_sequential_skip_in_iterations", "8"}}));
    if (!compacted) {
      // An iterator counts an entity that loses some columns, whether it
      // reads it directly or as a merge base.
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      for (const char* const key : {"e1", "e4"}) {
        ASSERT_OK(options.statistics->Reset());
        iter->Seek(key);
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key(), key);
        ASSERT_EQ(
            options.statistics->getTickerCount(BLOB_DB_DROPPED_BLOB_READ_COUNT),
            1);
      }
    }

    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairTailingIterator) {
  // A tailing iterator keeps skipping lost values after the Version it was
  // created with is freed. It reads keys only, without fetching blobs.
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  ReadOptions read_options;
  read_options.tailing = true;
  read_options.allow_unprepared_value = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "a");

  // Installs a new Version. Moving the iterator releases the old one.
  ASSERT_OK(Put("e", "ve"));
  ASSERT_OK(Flush());
  std::string keys;
  for (iter->Next(); iter->Valid(); iter->Next()) {
    keys += iter->key().ToString();
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(keys, "ce");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairWithBlobDirectWrite) {
  // With blob direct write, iterators can read blob files that the Version
  // does not know yet, but a dropped blob file is never one of them.
  Options options = MissingBlobRepairOptions();
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  std::vector<std::string> values;
  const std::vector<Status> statuses =
      db_->MultiGet(ReadOptions(), {"a", "b"}, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "va");
  ASSERT_EQ(statuses[1].code(), Status::kNotFound) << statuses[1].ToString();
  ASSERT_EQ(ScanAll(), "a=va;c=vc;");

  // Blob direct write resolves blob values after the SST lookup, and cannot
  // do that without I/O, but a lost value needs no resolution.
  ReadOptions cache_only_read_options;
  cache_only_read_options.read_tier = kBlockCacheTier;
  std::string value;
  ASSERT_EQ(db_->Get(cache_only_read_options, "b", &value).code(),
            Status::kNotFound);
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairCorruptBlobFile) {
  // A blob file that is present but cannot be opened counts as missing.
  Options options = MissingBlobRepairOptions();
  uint64_t corrupt_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
      options, /*preserve_older_value=*/false, /*delete_oldest=*/false,
      &corrupt_blob_file));
  ASSERT_OK(WriteStringToFile(env_, "not a blob file",
                              BlobFileName(dbname_, corrupt_blob_file),
                              /*should_sync=*/true));
  Reopen(RepairOptions(options));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{corrupt_blob_file});
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairRecordSurvivesManifestRollover) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  // Tiny MANIFEST size limits make each flush start a new MANIFEST.
  options.max_manifest_file_size = 1;
  options.max_manifest_space_amp_pct = 0;
  Reopen(options);
  const uint64_t manifest_file_number =
      dbfull()->TEST_Current_Manifest_FileNo();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("e" + std::to_string(i), "ve"));
    ASSERT_OK(Flush());
  }
  ASSERT_GT(dbfull()->TEST_Current_Manifest_FileNo(), manifest_file_number);
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});

  Reopen(options);
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_EQ(Get("b"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairFallsBackForMissingSst) {
  // As in best-efforts recovery, a missing non-L0 SST file makes repair fall
  // back to an older point in time, even when a blob file is missing too.
  // Before the compaction that wrote the SST file, both flushed files existed,
  // and they are gone now, so the column family recovers empty.
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
      options, /*preserve_older_value=*/false, /*delete_oldest=*/false,
      &missing_blob_file));
  std::vector<std::string> children;
  ASSERT_OK(env_->GetChildren(dbname_, &children));
  std::vector<std::string> table_files;
  for (const std::string& child : children) {
    uint64_t number = 0;
    FileType type = kTempFile;
    if (ParseFileName(child, &number, &type) && type == kTableFile) {
      table_files.push_back(child);
    }
  }
  ASSERT_EQ(table_files.size(), 1);
  ASSERT_OK(env_->DeleteFile(dbname_ + "/" + table_files[0]));

  Reopen(RepairOptions(options));
  ASSERT_EQ(TotalTableFiles(), 0);
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  ASSERT_EQ(Get("a"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairOnHealthyDb) {
  // Leaves a blob file that compaction made obsolete and deleted, while an
  // older blob file stays live. The obsolete blob file is newer than the
  // oldest referenced one, so repair must not record it as dropped.
  Options options = MissingBlobRepairOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(Put("b", "vb2"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, blob_files[1])).code(),
            Status::kNotFound);
  ASSERT_EQ(GetBlobFileNumbers().front(), blob_files[0]);
  const std::vector<uint64_t> live_blob_files = GetBlobFileNumbers();

  Reopen(RepairOptions(options));
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  ASSERT_EQ(GetBlobFileNumbers(), live_blob_files);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "vb2");

  Reopen(options);
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  ASSERT_EQ(Get("b"), "vb2");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairDropsBlobOfMissingL0File) {
  // The newest L0 file is missing, but its blob file is present. Both modes
  // leave the L0 file and its blob file out; only repair records the blob
  // file as dropped.
  Options options = MissingBlobRepairOptions();
  for (const bool repair : {false, true}) {
    SCOPED_TRACE(repair ? "repair" : "best-efforts recovery");
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("b", "vb"));
    ASSERT_OK(Flush());
    const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_EQ(blob_files.size(), 2);
    std::vector<LiveFileMetaData> table_files;
    db_->GetLiveFilesMetaData(&table_files);
    ASSERT_EQ(table_files.size(), 2);
    const LiveFileMetaData& newest_table_file =
        table_files[0].file_number > table_files[1].file_number
            ? table_files[0]
            : table_files[1];
    const std::string newest_table_file_name =
        newest_table_file.db_path + "/" + newest_table_file.relative_filename;
    Close();
    ASSERT_OK(env_->DeleteFile(newest_table_file_name));

    Options reopen_options = repair ? RepairOptions(options) : options;
    reopen_options.best_efforts_recovery = !repair;
    Reopen(reopen_options);
    ASSERT_EQ(TotalTableFiles(), 1);
    ASSERT_EQ(Get("a"), "va");
    ASSERT_EQ(Get("b"), "NOT_FOUND");
    ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{blob_files[0]});
    ASSERT_EQ(GetDroppedBlobFiles(), repair
                                         ? std::vector<uint64_t>{blob_files[1]}
                                         : std::vector<uint64_t>{});
  }
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairReadOnly) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(CreateSstWithMissingBlobFile(
      options, /*preserve_older_value=*/false, /*delete_oldest=*/false,
      &missing_blob_file));

  // A read-only DB applies the repair in memory only.
  ASSERT_OK(ReadOnlyReopen(RepairOptions(options)));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");

  // Nothing was recorded, so a regular open still has the blob file's
  // metadata.
  Reopen(options);
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  ASSERT_EQ(GetBlobFileNumbers().back(), missing_blob_file);
}

TEST_F(DBBlobBasicTest, BestEffortsRecoveryDoesNotRecordDroppedBlobFiles) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RecoverMissingNonOldestBlob(options, false, &missing_blob_file));
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  std::string value;
  const Status s = db_->Get(ReadOptions(), "b", &value);
  ASSERT_EQ(s.code(), Status::kCorruption);
  ASSERT_NE(s.ToString().find("Invalid blob file number"), std::string::npos)
      << s.ToString();
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairKeepsSstMissingOldestBlob) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;

  // Best-efforts recovery can only recover a point in time before the SST
  // file existed, which leaves the column family empty.
  ASSERT_NO_FATAL_FAILURE(
      CreateSstWithMissingBlobFile(options, /*preserve_older_value=*/false,
                                   /*delete_oldest=*/true, &missing_blob_file));
  Options recovery_options = options;
  recovery_options.best_efforts_recovery = true;
  Reopen(recovery_options);
  ASSERT_EQ(TotalTableFiles(), 0);
  ASSERT_EQ(Get("b"), "NOT_FOUND");

  // Repair keeps the SST file and the newer blob file.
  ASSERT_NO_FATAL_FAILURE(
      CreateSstWithMissingBlobFile(options, /*preserve_older_value=*/false,
                                   /*delete_oldest=*/true, &missing_blob_file));
  Reopen(RepairOptions(options));
  ASSERT_EQ(TotalTableFiles(), 1);
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_EQ(Get("b"), "vb");
  ASSERT_EQ(Get("d"), "vd");
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_EQ(Get("c"), "NOT_FOUND");

  Reopen(options);
  ASSERT_EQ(Get("b"), "vb");
  ASSERT_EQ(Get("a"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairWithAtomicFlush) {
  // With two column families, atomic flush writes atomic groups, which keeps
  // best-efforts recovery from accepting a Version that misses any file.
  // Repair does not need that.
  Options options = MissingBlobRepairOptions();
  options.atomic_flush = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  const std::vector<std::string> cf_names{kDefaultColumnFamilyName, "pikachu"};
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Put(1, "x", "vx"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put(1, "y", "vy"));
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2);
  const uint64_t missing_blob_file = blob_files.back();
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[0], nullptr, nullptr));
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));

  ReopenWithColumnFamilies(cf_names, RepairOptions(options));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(Get(1, "x"), "vx");
  ASSERT_EQ(Get(1, "y"), "vy");
}

TEST_F(DBBlobBasicTest,
       BestEffortsBlobDbRepairAutomaticCompactionDiscardsDroppedValues) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));
  ASSERT_EQ(NumTableFilesAtLevel(1), 1);

  // Reopen without repair. Overwriting "b" makes an automatic compaction drop
  // its old value, which is in the dropped blob file.
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 1;
  Reopen(options);
  ASSERT_OK(Put("b", "vb2"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  uint64_t background_errors = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kBackgroundErrors,
                                  &background_errors));
  ASSERT_EQ(background_errors, 0);

  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "vb2");
  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(Get("d"), "NOT_FOUND");

  Reopen(options);
  ASSERT_EQ(Get("b"), "vb2");
  ASSERT_EQ(Get("d"), "NOT_FOUND");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairWithBlobGarbageCollection) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  // Garbage collection relocates every blob, so it would read the dropped
  // blob file if the compaction did not discard its values first.
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  Reopen(options);
  CompactRangeOptions compact_range_options;
  compact_range_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_range_options, nullptr, nullptr));
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(Get("d"), "NOT_FOUND");

  // The surviving values were relocated to a new blob file, so no SST file
  // can reference the dropped blob file anymore.
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  Reopen(options);
  ASSERT_TRUE(GetDroppedBlobFiles().empty());
  ASSERT_EQ(Get("a"), "va");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairMissingOldestBlobWithForcedGc) {
  // After repair drops the oldest blob file an SST file references, the
  // oldest blob file left in the Version has no linked SST file.
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      CreateSstWithMissingBlobFile(options, /*preserve_older_value=*/false,
                                   /*delete_oldest=*/true, &missing_blob_file));
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.blob_garbage_collection_force_threshold = 0.5;
  Reopen(RepairOptions(options));
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
  ASSERT_EQ(Get("b"), "vb");

  Reopen(options);
  ASSERT_EQ(Get("b"), "vb");
  ASSERT_EQ(Get("d"), "vd");
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairRequiresBlobFiles) {
  Options options = MissingBlobRepairOptions();
  options.enable_blob_files = false;
  options.best_efforts_blob_db_repair = true;
  const Status s = TryReopen(options);
  ASSERT_EQ(s.code(), Status::kInvalidArgument) << s.ToString();
}

TEST_F(DBBlobBasicTest, BestEffortsBlobDbRepairNotSavedInOptionsFile) {
  // A repair applies only to the open that sets it. Reopening with the options
  // in the OPTIONS file replays the WAL and does not repair again.
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RepairMissingNonOldestBlob(options, &missing_blob_file));

  ConfigOptions config_options;
  config_options.env = env_;
  DBOptions loaded_db_options;
  std::vector<ColumnFamilyDescriptor> loaded_cf_descs;
  ASSERT_OK(LoadLatestOptions(config_options, dbname_, &loaded_db_options,
                              &loaded_cf_descs));
  ASSERT_FALSE(loaded_db_options.best_efforts_blob_db_repair);
  ASSERT_EQ(loaded_cf_descs.size(), 1);
  // Env pointers are not persisted in OPTIONS files.
  loaded_db_options.env = env_;

  // Only the WAL holds "e" when the DB closes.
  ASSERT_OK(Put("e", "ve"));
  ASSERT_OK(TryReopen(Options(loaded_db_options, loaded_cf_descs[0].options)));
  ASSERT_EQ(Get("e"), "ve");
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(GetDroppedBlobFiles(), std::vector<uint64_t>{missing_blob_file});
}

TEST_F(DBBlobBasicTest, RepairMissingNonOldestBlobAfterBestEffortsRecovery) {
  Options options = MissingBlobRepairOptions();
  options.statistics = CreateDBStatistics();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RecoverMissingNonOldestBlob(options, false, &missing_blob_file));
  const std::vector<uint64_t> healthy_blob_files = GetBlobFileNumbers();
  ColumnFamilyMetaData before;
  db_->GetColumnFamilyMetaData(db_->DefaultColumnFamily(), &before);

  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  repair.bottommost_level_compaction = BottommostLevelCompaction::kSkip;
  repair.max_subcompactions = 2;
  repair.blob_garbage_collection_policy = BlobGarbageCollectionPolicy::kDisable;
  ASSERT_OK(options.statistics->Reset());
  ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
  ASSERT_GT(options.statistics->getTickerCount(COMPACT_READ_BYTES), 0);
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_BLOB_FILE_BYTES_READ),
            0);

  ColumnFamilyMetaData after;
  db_->GetColumnFamilyMetaData(db_->DefaultColumnFamily(), &after);
  std::set<std::string> input_files;
  for (const LevelMetaData& before_level : before.levels) {
    for (const SstFileMetaData& input : before_level.files) {
      input_files.insert(input.name);
    }
  }
  for (const LevelMetaData& after_level : after.levels) {
    for (const SstFileMetaData& output : after_level.files) {
      ASSERT_EQ(input_files.count(output.name), 0);
    }
  }
  ASSERT_EQ(GetBlobFileNumbers(), healthy_blob_files);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);

  Reopen(options);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);
}

TEST_F(DBBlobBasicTest, MissingBlobRepairIsScopedToCompactRange) {
  Options options = MissingBlobRepairOptions();
  options.paranoid_checks = false;
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RecoverMissingNonOldestBlob(options, false, &missing_blob_file));
  ASSERT_OK(Put("b", "replacement"));
  ASSERT_OK(Flush());

  const Status normal_compaction =
      db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
  ASSERT_EQ(normal_compaction.code(), Status::kCorruption);
  ASSERT_NE(normal_compaction.ToString().find("unknown blob file"),
            std::string::npos);

  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
  ASSERT_EQ(Get("b"), "replacement");
  ASSERT_EQ(Get("a"), "va");
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  Reopen(options);
  ASSERT_EQ(Get("b"), "replacement");

  const uint64_t later_missing_blob = GetBlobFileNumbers().back();
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, later_missing_blob)));
  Reopen(options);
  const Status later_corruption = db_->Get(ReadOptions(), "b", &value);
  ASSERT_FALSE(later_corruption.ok());
  ASSERT_TRUE(later_corruption.IsCorruption() || later_corruption.IsIOError() ||
              later_corruption.IsNotFound())
      << later_corruption.ToString();
}

TEST_F(DBBlobBasicTest, RepairMissingBlobsAcrossSubcompactions) {
  Options options = MissingBlobRepairOptions();
  options.statistics = CreateDBStatistics();
  options.compression = kNoCompression;
  options.target_file_size_base = 1024 * 1024;
  BlockBasedTableOptions table_options;
  table_options.block_size = 256;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  constexpr int kNumKeys = 512;
  for (int key = 0; key < kNumKeys; key += 2) {
    ASSERT_OK(Put(Key(key), "healthy"));
  }
  ASSERT_OK(Flush());
  const uint64_t healthy_blob_file = GetBlobFileNumbers().back();
  for (int key = 1; key < kNumKeys; key += 2) {
    ASSERT_OK(Put(Key(key), "lost"));
  }
  ASSERT_OK(Flush());
  const uint64_t missing_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(TotalTableFiles(), 1);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));
  Options recovery_options = options;
  recovery_options.best_efforts_recovery = true;
  Reopen(recovery_options);
  ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{healthy_blob_file});
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference(Key(1), missing_blob_file));
  ASSERT_OK(db_->SetOptions({{"target_file_size_base", "1024"}}));

  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  repair.max_subcompactions = 4;
  ASSERT_OK(options.statistics->Reset());
  ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
  HistogramData subcompactions;
  options.statistics->histogramData(NUM_SUBCOMPACTIONS_SCHEDULED,
                                    &subcompactions);
  ASSERT_GT(subcompactions.max, 1);
  ASSERT_EQ(options.statistics->getTickerCount(BLOB_DB_BLOB_FILE_BYTES_READ),
            0);
  std::string value;
  for (int key = 0; key < kNumKeys; ++key) {
    if (key % 2 == 0) {
      ASSERT_OK(db_->Get(ReadOptions(), Key(key), &value));
      ASSERT_EQ(value, "healthy");
    } else {
      ASSERT_EQ(db_->Get(ReadOptions(), Key(key), &value).code(),
                Status::kNotFound);
    }
  }
}

TEST_F(DBBlobBasicTest, RepairPropagatesKnownBlobFileIoFailureDuringGc) {
  Options options = MissingBlobRepairOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 1);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, blob_files.front())));
  Reopen(options);
  ASSERT_EQ(GetBlobFileNumbers(), blob_files);
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("key", blob_files.front()));

  std::atomic<size_t> blob_file_opens{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileReader::OpenFile:NewRandomAccessFile",
      [&blob_file_opens](void*) { ++blob_file_opens; });
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  repair.blob_garbage_collection_policy = BlobGarbageCollectionPolicy::kForce;
  repair.blob_garbage_collection_age_cutoff = 1.0;
  const Status status = db_->CompactRange(repair, nullptr, nullptr);
  ASSERT_FALSE(status.ok());
  ASSERT_TRUE(status.IsIOError() || status.IsCorruption() ||
              status.IsNotFound())
      << status.ToString();
  ASSERT_GT(blob_file_opens.load(), 0);
  ASSERT_EQ(GetBlobFileNumbers(), blob_files);
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("key", blob_files.front()));
}

TEST_F(DBBlobBasicTest, RepairMissingBlobPreservesSnapshotDeletionSemantics) {
  for (const bool use_merge : {false, true}) {
    SCOPED_TRACE("use_merge=" + std::to_string(use_merge));
    Options options = MissingBlobRepairOptions();
    if (use_merge) {
      options.merge_operator = MergeOperators::CreateStringAppendOperator();
    }
    uint64_t missing_blob_file = 0;
    ASSERT_NO_FATAL_FAILURE(
        RecoverMissingNonOldestBlob(options, true, &missing_blob_file));
    {
      const Snapshot* snapshot = db_->GetSnapshot();
      Defer release_snapshot(
          [this, snapshot]() { db_->ReleaseSnapshot(snapshot); });
      if (use_merge) {
        ASSERT_OK(Merge("b", "replacement"));
      } else {
        ASSERT_OK(Put("b", "replacement"));
      }
      ASSERT_OK(Flush());

      CompactRangeOptions repair;
      repair.skip_missing_blob_files = true;
      ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
      ASSERT_EQ(Get("b"), "replacement");
      ReadOptions read;
      read.snapshot = snapshot;
      std::string value;
      ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
      ASSERT_OK(db_->Get(read, "a", &value));
      ASSERT_EQ(value, "va");
    }
    Reopen(options);
    ASSERT_EQ(Get("b"), "replacement");
  }
}

TEST_F(DBBlobBasicTest, RepairMissingBlobPairedWithSingleDelete) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RecoverMissingNonOldestBlob(options, false, &missing_blob_file));
  {
    const Snapshot* snapshot = db_->GetSnapshot();
    Defer release_snapshot(
        [this, snapshot]() { db_->ReleaseSnapshot(snapshot); });
    ASSERT_OK(SingleDelete("b"));
    ASSERT_OK(Flush());

    CompactRangeOptions repair;
    repair.skip_missing_blob_files = true;
    ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
    std::string value;
    ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
    ReadOptions read;
    read.snapshot = snapshot;
    ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
    ASSERT_OK(db_->Get(read, "a", &value));
    ASSERT_EQ(value, "va");
  }

  CompactRangeOptions normal;
  normal.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(normal, nullptr, nullptr));
  Reopen(options);
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("c"), "vc");
}

TEST_F(DBBlobBasicTest, RepairMissingBlobWithNoLiveBlobMetadata) {
  Options options = MissingBlobRepairOptions();
  uint64_t missing_blob_file = 0;
  ASSERT_NO_FATAL_FAILURE(
      RecoverMissingNonOldestBlob(options, false, &missing_blob_file));
  ASSERT_OK(Delete("a"));
  ASSERT_OK(Delete("c"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_TRUE(GetBlobFileNumbers().empty());
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("b", missing_blob_file));
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("d", missing_blob_file));
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kCorruption);

  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);
  Reopen(options);
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(ReadOptions(), "d", &value).code(), Status::kNotFound);
}

TEST_F(DBBlobBasicTest, RepairRetainsHealthyBlobsReferencedByUntouchedSsts) {
  Options options = MissingBlobRepairOptions();
  options.sst_partitioner_factory = NewSstPartitionerFixedPrefixFactory(1);
  DestroyAndReopen(options);
  ASSERT_OK(Put("a_anchor", "anchor"));
  ASSERT_OK(Put("z_anchor", "anchor"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a_lost", "lost"));
  ASSERT_OK(Flush());
  const uint64_t missing_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(TotalTableFiles(), 2);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));
  Options recovery_options = options;
  recovery_options.best_efforts_recovery = true;
  Reopen(recovery_options);

  ASSERT_OK(Put("a_live", "healthy"));
  ASSERT_OK(Flush());
  const uint64_t healthy_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(Delete("a_anchor"));
  ASSERT_OK(Flush());
  const Slice a_begin("a");
  const Slice a_end("b");
  CompactRangeOptions rewrite;
  rewrite.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(rewrite, &a_begin, &a_end));
  ASSERT_EQ(Get("a_live"), "healthy");

  ASSERT_OK(Delete("z_anchor"));
  ASSERT_OK(Flush());
  const Slice z_begin("z");
  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  ASSERT_OK(db_->CompactRange(repair, &z_begin, nullptr));
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("a_lost", missing_blob_file));
  ASSERT_NO_FATAL_FAILURE(AssertBlobReference("a_live", healthy_blob_file));
  ASSERT_EQ(Get("a_live"), "healthy");
  const std::vector<uint64_t> retained_blob_files = GetBlobFileNumbers();
  ASSERT_NE(std::find(retained_blob_files.begin(), retained_blob_files.end(),
                      healthy_blob_file),
            retained_blob_files.end());
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "a_lost", &value).code(),
            Status::kCorruption);

  ASSERT_OK(db_->CompactRange(repair, &a_begin, &a_end));
  ASSERT_EQ(db_->Get(ReadOptions(), "a_lost", &value).code(),
            Status::kNotFound);
  ASSERT_EQ(Get("a_live"), "healthy");
  Reopen(options);
  ASSERT_EQ(db_->Get(ReadOptions(), "a_lost", &value).code(),
            Status::kNotFound);
  ASSERT_EQ(Get("a_live"), "healthy");
}

TEST_F(DBBlobBasicTest, GetMergeBlobWithPut) {
  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  ASSERT_OK(Put("Key1", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("Key1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("Key1", "v3"));
  ASSERT_OK(Flush());

  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "Key1", &value));
  ASSERT_EQ(Get("Key1"), "v1,v2,v3");
}

TEST_F(DBBlobBasicTest, GetMergeBlobFromMemoryTier) {
  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  ASSERT_OK(Put(Key(0), "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge(Key(0), "v2"));
  ASSERT_OK(Flush());

  // Regular `Get()` loads data block to cache.
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), Key(0), &value));
  ASSERT_EQ("v1,v2", value);

  // Base value blob is still uncached, so an in-memory read will fail.
  ReadOptions read_options;
  read_options.read_tier = kBlockCacheTier;
  ASSERT_TRUE(db_->Get(read_options, Key(0), &value).IsIncomplete());
}

TEST_F(DBBlobBasicTest, MultiGetMergeBlobWithPut) {
  constexpr size_t num_keys = 3;

  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  ASSERT_OK(Put("Key0", "v0_0"));
  ASSERT_OK(Put("Key1", "v1_0"));
  ASSERT_OK(Put("Key2", "v2_0"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("Key0", "v0_1"));
  ASSERT_OK(Merge("Key1", "v1_1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("Key0", "v0_2"));
  ASSERT_OK(Flush());

  std::array<Slice, num_keys> keys{{"Key0", "Key1", "Key2"}};
  std::array<PinnableSlice, num_keys> values;
  std::array<Status, num_keys> statuses;

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                keys.data(), values.data(), statuses.data());

  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "v0_0,v0_1,v0_2");

  ASSERT_OK(statuses[1]);
  ASSERT_EQ(values[1], "v1_0,v1_1");

  ASSERT_OK(statuses[2]);
  ASSERT_EQ(values[2], "v2_0");
}

TEST_F(DBBlobBasicTest, Properties) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key1[] = "key1";
  constexpr size_t key1_size = sizeof(key1) - 1;

  constexpr char key2[] = "key2";
  constexpr size_t key2_size = sizeof(key2) - 1;

  constexpr char key3[] = "key3";
  constexpr size_t key3_size = sizeof(key3) - 1;

  constexpr char blob[] = "00000000000000";
  constexpr size_t blob_size = sizeof(blob) - 1;

  constexpr char longer_blob[] = "00000000000000000000";
  constexpr size_t longer_blob_size = sizeof(longer_blob) - 1;

  ASSERT_OK(Put(key1, blob));
  ASSERT_OK(Put(key2, longer_blob));
  ASSERT_OK(Flush());

  constexpr size_t first_blob_file_expected_size =
      BlobLogHeader::kSize +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(key1_size) + blob_size +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(key2_size) +
      longer_blob_size + BlobLogFooter::kSize;

  ASSERT_OK(Put(key3, blob));
  ASSERT_OK(Flush());

  constexpr size_t second_blob_file_expected_size =
      BlobLogHeader::kSize +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(key3_size) + blob_size +
      BlobLogFooter::kSize;

  constexpr size_t total_expected_size =
      first_blob_file_expected_size + second_blob_file_expected_size;

  // Number of blob files
  uint64_t num_blob_files = 0;
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kNumBlobFiles, &num_blob_files));
  ASSERT_EQ(num_blob_files, 2);

  // Total size of live blob files
  uint64_t live_blob_file_size = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kLiveBlobFileSize,
                                  &live_blob_file_size));
  ASSERT_EQ(live_blob_file_size, total_expected_size);

  // Total amount of garbage in live blob files
  {
    uint64_t live_blob_file_garbage_size = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kLiveBlobFileGarbageSize,
                                    &live_blob_file_garbage_size));
    ASSERT_EQ(live_blob_file_garbage_size, 0);
  }

  // Total size of all blob files across all versions
  // Note: this should be the same as above since we only have one
  // version at this point.
  uint64_t total_blob_file_size = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kTotalBlobFileSize,
                                  &total_blob_file_size));
  ASSERT_EQ(total_blob_file_size, total_expected_size);

  // Delete key2 to create some garbage
  ASSERT_OK(Delete(key2));
  ASSERT_OK(Flush());

  constexpr Slice* begin = nullptr;
  constexpr Slice* end = nullptr;
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), begin, end));

  constexpr size_t expected_garbage_size =
      BlobLogRecord::CalculateAdjustmentForRecordHeader(key2_size) +
      longer_blob_size;

  constexpr double expected_space_amp =
      static_cast<double>(total_expected_size) /
      (total_expected_size - expected_garbage_size);

  // Blob file stats
  std::string blob_stats;
  ASSERT_TRUE(db_->GetProperty(DB::Properties::kBlobStats, &blob_stats));

  std::ostringstream oss;
  oss << "Number of blob files: 2\nTotal size of blob files: "
      << total_expected_size
      << "\nTotal size of garbage in blob files: " << expected_garbage_size
      << "\nBlob file space amplification: " << expected_space_amp << '\n';

  ASSERT_EQ(blob_stats, oss.str());

  // Total amount of garbage in live blob files
  {
    uint64_t live_blob_file_garbage_size = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kLiveBlobFileGarbageSize,
                                    &live_blob_file_garbage_size));
    ASSERT_EQ(live_blob_file_garbage_size, expected_garbage_size);
  }
}

TEST_F(DBBlobBasicTest, PropertiesMultiVersion) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key1[] = "key1";
  constexpr char key2[] = "key2";
  constexpr char key3[] = "key3";

  constexpr size_t key_size = sizeof(key1) - 1;
  static_assert(sizeof(key2) - 1 == key_size, "unexpected size: key2");
  static_assert(sizeof(key3) - 1 == key_size, "unexpected size: key3");

  constexpr char blob[] = "0000000000";
  constexpr size_t blob_size = sizeof(blob) - 1;

  ASSERT_OK(Put(key1, blob));
  ASSERT_OK(Flush());

  ASSERT_OK(Put(key2, blob));
  ASSERT_OK(Flush());

  // Create an iterator to keep the current version alive
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  ASSERT_OK(iter->status());

  // Note: the Delete and subsequent compaction results in the first blob file
  // not making it to the final version. (It is still part of the previous
  // version kept alive by the iterator though.) On the other hand, the Put
  // results in a third blob file.
  ASSERT_OK(Delete(key1));
  ASSERT_OK(Put(key3, blob));
  ASSERT_OK(Flush());

  constexpr Slice* begin = nullptr;
  constexpr Slice* end = nullptr;
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), begin, end));

  // Total size of all blob files across all versions: between the two versions,
  // we should have three blob files of the same size with one blob each.
  // The version kept alive by the iterator contains the first and the second
  // blob file, while the final version contains the second and the third blob
  // file. (The second blob file is thus shared by the two versions but should
  // be counted only once.)
  uint64_t total_blob_file_size = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kTotalBlobFileSize,
                                  &total_blob_file_size));
  ASSERT_EQ(total_blob_file_size,
            3 * (BlobLogHeader::kSize +
                 BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size) +
                 blob_size + BlobLogFooter::kSize));
}

class DBBlobBasicIOErrorTest : public DBBlobBasicTest,
                               public testing::WithParamInterface<std::string> {
 public:
  ~DBBlobBasicIOErrorTest() override { Close(); }

 protected:
  DBBlobBasicIOErrorTest() : sync_point_(GetParam()) {
    fault_injection_env_.reset(new FaultInjectionTestEnv(env_));
  }

  std::unique_ptr<FaultInjectionTestEnv> fault_injection_env_;
  std::string sync_point_;
};

class DBBlobBasicIOErrorMultiGetTest : public DBBlobBasicIOErrorTest {
 public:
  DBBlobBasicIOErrorMultiGetTest() : DBBlobBasicIOErrorTest() {}
};

INSTANTIATE_TEST_CASE_P(DBBlobBasicTest, DBBlobBasicIOErrorTest,
                        ::testing::ValuesIn(std::vector<std::string>{
                            "BlobFileReader::OpenFile:NewRandomAccessFile",
                            "BlobFileReader::GetBlob:ReadFromFile"}));

INSTANTIATE_TEST_CASE_P(DBBlobBasicTest, DBBlobBasicIOErrorMultiGetTest,
                        ::testing::ValuesIn(std::vector<std::string>{
                            "BlobFileReader::OpenFile:NewRandomAccessFile",
                            "BlobFileReader::MultiGetBlob:ReadFromFile"}));

TEST_P(DBBlobBasicIOErrorTest, GetBlobIOError) {
  Options options;
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  ASSERT_OK(Put(key, blob_value));

  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  PinnableSlice result;
  ASSERT_TRUE(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result)
                  .IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_P(DBBlobBasicIOErrorTest, GetEntityMergeWithBlobBaseIOError) {
  // Goal: verify GetEntity preserves injected blob-read IOErrors when merge
  // reads a blob-backed base value, instead of laundering them into Corruption.
  // The test writes a blob-backed base value plus a merge operand, then injects
  // an IOError at blob read time and checks both GetEntity and Get see it.
  Options options;
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char base_value[] = "base_value";

  ASSERT_OK(Put(key, base_value));
  ASSERT_OK(Flush());

  ASSERT_OK(Merge(key, "merge_operand"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  PinnableWideColumns entity_result;
  Status s = db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                            &entity_result);
  ASSERT_TRUE(s.IsIOError()) << "Expected IOError but got: " << s.ToString();

  PinnableSlice get_result;
  s = db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &get_result);
  ASSERT_TRUE(s.IsIOError()) << "Expected IOError but got: " << s.ToString();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_P(DBBlobBasicIOErrorMultiGetTest, MultiGetBlobsIOError) {
  Options options = GetDefaultOptions();
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr size_t num_keys = 2;

  constexpr char first_key[] = "first_key";
  constexpr char first_value[] = "first_value";

  ASSERT_OK(Put(first_key, first_value));

  constexpr char second_key[] = "second_key";
  constexpr char second_value[] = "second_value";

  ASSERT_OK(Put(second_key, second_value));

  ASSERT_OK(Flush());

  std::array<Slice, num_keys> keys{{first_key, second_key}};
  std::array<PinnableSlice, num_keys> values;
  std::array<Status, num_keys> statuses;

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                keys.data(), values.data(), statuses.data());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_TRUE(statuses[0].IsIOError());
  ASSERT_TRUE(statuses[1].IsIOError());
}

TEST_P(DBBlobBasicIOErrorMultiGetTest, MultipleBlobFiles) {
  Options options = GetDefaultOptions();
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr size_t num_keys = 2;

  constexpr char key1[] = "key1";
  constexpr char value1[] = "blob1";

  ASSERT_OK(Put(key1, value1));
  ASSERT_OK(Flush());

  constexpr char key2[] = "key2";
  constexpr char value2[] = "blob2";

  ASSERT_OK(Put(key2, value2));
  ASSERT_OK(Flush());

  std::array<Slice, num_keys> keys{{key1, key2}};
  std::array<PinnableSlice, num_keys> values;
  std::array<Status, num_keys> statuses;

  bool first_blob_file = true;
  SyncPoint::GetInstance()->SetCallBack(
      sync_point_, [&first_blob_file, this](void* /* arg */) {
        if (first_blob_file) {
          first_blob_file = false;
          return;
        }
        fault_injection_env_->SetFilesystemActive(false,
                                                  Status::IOError(sync_point_));
      });
  SyncPoint::GetInstance()->EnableProcessing();

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                keys.data(), values.data(), statuses.data());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(value1, values[0]);
  ASSERT_TRUE(statuses[1].IsIOError());
}

TEST_F(DBBlobBasicTest, MultiGetFindTableIOError) {
  // Repro test for a specific bug where `MultiGet()` would fail to open a table
  // in `FindTable()` and then proceed to return raw blob handles for the other
  // keys.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  // Force no table cache so every read will preload the SST file.
  dbfull()->TEST_table_cache()->SetCapacity(0);

  constexpr size_t num_keys = 2;

  constexpr char key1[] = "key1";
  constexpr char value1[] = "blob1";

  ASSERT_OK(Put(key1, value1));
  ASSERT_OK(Flush());

  constexpr char key2[] = "key2";
  constexpr char value2[] = "blob2";

  ASSERT_OK(Put(key2, value2));
  ASSERT_OK(Flush());

  std::atomic<int> num_files_opened = 0;
  // This test would be more realistic if we injected an `IOError` from the
  // `FileSystem`
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::MultiGet:FindTable", [&](void* status) {
        num_files_opened++;
        if (num_files_opened == 2) {
          Status* s = static_cast<Status*>(status);
          *s = Status::IOError();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::array<Slice, num_keys> keys{{key1, key2}};
  std::array<PinnableSlice, num_keys> values;
  std::array<Status, num_keys> statuses;
  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                keys.data(), values.data(), statuses.data());

  ASSERT_TRUE(statuses[0].IsIOError());
  ASSERT_OK(statuses[1]);
  ASSERT_EQ(value2, values[1]);
}

namespace {

class ReadBlobCompactionFilter : public CompactionFilter {
 public:
  ReadBlobCompactionFilter() = default;
  const char* Name() const override {
    return "rocksdb.compaction.filter.read.blob";
  }
  CompactionFilter::Decision FilterV2(
      int /*level*/, const Slice& /*key*/, ValueType value_type,
      const Slice& existing_value, std::string* new_value,
      std::string* /*skip_until*/) const override {
    if (value_type != CompactionFilter::ValueType::kValue) {
      return CompactionFilter::Decision::kKeep;
    }
    assert(new_value);
    new_value->assign(existing_value.data(), existing_value.size());
    return CompactionFilter::Decision::kChangeValue;
  }
};

}  // anonymous namespace

TEST_P(DBBlobBasicIOErrorTest, CompactionFilterReadBlobIOError) {
  Options options = GetDefaultOptions();
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;
  std::unique_ptr<CompactionFilter> compaction_filter_guard(
      new ReadBlobCompactionFilter);
  options.compaction_filter = compaction_filter_guard.get();

  DestroyAndReopen(options);
  constexpr char key[] = "foo";
  constexpr char blob_value[] = "foo_blob_value";
  ASSERT_OK(Put(key, blob_value));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_TRUE(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                                /*end=*/nullptr)
                  .IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_P(DBBlobBasicIOErrorTest, IterateBlobsAllowUnpreparedValueIOError) {
  Options options;
  options.env = fault_injection_env_.get();
  options.enable_blob_files = true;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  ASSERT_OK(Put(key, blob_value));

  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  ReadOptions read_options;
  read_options.allow_unprepared_value = true;

  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->SeekToFirst();

  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), key);
  ASSERT_TRUE(iter->value().empty());
  ASSERT_OK(iter->status());

  ASSERT_FALSE(iter->PrepareValue());

  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBBlobBasicTest, WarmCacheWithBlobsDuringFlush) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 1 << 25;
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  options.enable_blob_files = true;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.prepopulate_blob_cache = PrepopulateBlobCache::kFlushOnly;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();

  DestroyAndReopen(options);

  constexpr size_t kNumBlobs = 10;
  constexpr size_t kValueSize = 100;

  std::string value(kValueSize, 'a');

  for (size_t i = 1; i <= kNumBlobs; i++) {
    ASSERT_OK(Put(std::to_string(i), value));
    ASSERT_OK(Put(std::to_string(i + kNumBlobs), value));  // Add some overlap
    ASSERT_OK(Flush());
    ASSERT_EQ(i * 2, options.statistics->getTickerCount(BLOB_DB_CACHE_ADD));
    ASSERT_EQ(value, Get(std::to_string(i)));
    ASSERT_EQ(value, Get(std::to_string(i + kNumBlobs)));
    ASSERT_EQ(0, options.statistics->getTickerCount(BLOB_DB_CACHE_MISS));
    ASSERT_EQ(i * 2, options.statistics->getTickerCount(BLOB_DB_CACHE_HIT));
  }

  // Verify compaction not counted
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                              /*end=*/nullptr));
  EXPECT_EQ(kNumBlobs * 2,
            options.statistics->getTickerCount(BLOB_DB_CACHE_ADD));
}

TEST_F(DBBlobBasicTest, DynamicallyWarmCacheDuringFlush) {
  Options options = GetDefaultOptions();

  LRUCacheOptions co;
  co.capacity = 1 << 25;
  co.num_shard_bits = 2;
  co.metadata_charge_policy = kDontChargeCacheMetadata;
  auto backing_cache = NewLRUCache(co);

  options.blob_cache = backing_cache;

  BlockBasedTableOptions block_based_options;
  block_based_options.no_block_cache = false;
  block_based_options.block_cache = backing_cache;
  block_based_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(block_based_options));

  options.enable_blob_files = true;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.prepopulate_blob_cache = PrepopulateBlobCache::kFlushOnly;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();

  DestroyAndReopen(options);

  constexpr size_t kNumBlobs = 10;
  constexpr size_t kValueSize = 100;

  std::string value(kValueSize, 'a');

  for (size_t i = 1; i <= 5; i++) {
    ASSERT_OK(Put(std::to_string(i), value));
    ASSERT_OK(Put(std::to_string(i + kNumBlobs), value));  // Add some overlap
    ASSERT_OK(Flush());
    ASSERT_EQ(2, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD));

    ASSERT_EQ(value, Get(std::to_string(i)));
    ASSERT_EQ(value, Get(std::to_string(i + kNumBlobs)));
    ASSERT_EQ(0, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD));
    ASSERT_EQ(0,
              options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS));
    ASSERT_EQ(2, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT));
  }

  ASSERT_OK(dbfull()->SetOptions({{"prepopulate_blob_cache", "kDisable"}}));

  for (size_t i = 6; i <= kNumBlobs; i++) {
    ASSERT_OK(Put(std::to_string(i), value));
    ASSERT_OK(Put(std::to_string(i + kNumBlobs), value));  // Add some overlap
    ASSERT_OK(Flush());
    ASSERT_EQ(0, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD));

    ASSERT_EQ(value, Get(std::to_string(i)));
    ASSERT_EQ(value, Get(std::to_string(i + kNumBlobs)));
    ASSERT_EQ(2, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD));
    ASSERT_EQ(2,
              options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS));
    ASSERT_EQ(0, options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT));
  }

  // Verify compaction not counted
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                              /*end=*/nullptr));
  EXPECT_EQ(0, options.statistics->getTickerCount(BLOB_DB_CACHE_ADD));
}

TEST_F(DBBlobBasicTest, WarmCacheWithBlobsSecondary) {
  CompressedSecondaryCacheOptions secondary_cache_opts;
  secondary_cache_opts.capacity = 1 << 20;
  secondary_cache_opts.num_shard_bits = 0;
  secondary_cache_opts.metadata_charge_policy = kDontChargeCacheMetadata;
  secondary_cache_opts.compression_type = kNoCompression;

  LRUCacheOptions primary_cache_opts;
  primary_cache_opts.capacity = 1024;
  primary_cache_opts.num_shard_bits = 0;
  primary_cache_opts.metadata_charge_policy = kDontChargeCacheMetadata;
  primary_cache_opts.secondary_cache =
      NewCompressedSecondaryCache(secondary_cache_opts);

  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.statistics = CreateDBStatistics();
  options.enable_blob_files = true;
  options.blob_cache = NewLRUCache(primary_cache_opts);
  options.prepopulate_blob_cache = PrepopulateBlobCache::kFlushOnly;

  DestroyAndReopen(options);

  // Note: only one of the two blobs fit in the primary cache at any given time.
  constexpr char first_key[] = "foo";
  constexpr size_t first_blob_size = 512;
  const std::string first_blob(first_blob_size, 'a');

  constexpr char second_key[] = "bar";
  constexpr size_t second_blob_size = 768;
  const std::string second_blob(second_blob_size, 'b');

  // First blob is inserted into primary cache during flush.
  ASSERT_OK(Put(first_key, first_blob));
  ASSERT_OK(Flush());
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD), 1);

  // Second blob is inserted into primary cache during flush,
  // First blob is evicted but only a dummy handle is inserted into secondary
  // cache.
  ASSERT_OK(Put(second_key, second_blob));
  ASSERT_OK(Flush());
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_ADD), 1);

  // First blob is inserted into primary cache.
  // Second blob is evicted but only a dummy handle is inserted into secondary
  // cache.
  ASSERT_EQ(Get(first_key), first_blob);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS), 1);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT), 0);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(SECONDARY_CACHE_HITS),
            0);
  // Second blob is inserted into primary cache,
  // First blob is evicted and is inserted into secondary cache.
  ASSERT_EQ(Get(second_key), second_blob);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS), 1);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT), 0);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(SECONDARY_CACHE_HITS),
            0);

  // First blob's dummy item is inserted into primary cache b/c of lookup.
  // Second blob is still in primary cache.
  ASSERT_EQ(Get(first_key), first_blob);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS), 0);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT), 1);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(SECONDARY_CACHE_HITS),
            1);

  // First blob's item is inserted into primary cache b/c of lookup.
  // Second blob is evicted and inserted into secondary cache.
  ASSERT_EQ(Get(first_key), first_blob);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_MISS), 0);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(BLOB_DB_CACHE_HIT), 1);
  ASSERT_EQ(options.statistics->getAndResetTickerCount(SECONDARY_CACHE_HITS),
            1);
}

TEST_F(DBBlobBasicTest, GetEntityBlob) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  constexpr char other_key[] = "other_key";
  constexpr char other_blob_value[] = "other_blob_value";

  ASSERT_OK(Put(key, blob_value));
  ASSERT_OK(Put(other_key, other_blob_value));

  ASSERT_OK(Flush());

  WideColumns expected_columns{{kDefaultWideColumnName, blob_value}};
  WideColumns other_expected_columns{
      {kDefaultWideColumnName, other_blob_value}};

  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), expected_columns);
  }

  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             other_key, &result));

    ASSERT_EQ(result.columns(), other_expected_columns);
  }

  {
    constexpr size_t num_keys = 2;

    std::array<Slice, num_keys> keys{{key, other_key}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), expected_columns);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), other_expected_columns);
  }
}

class DBBlobWithTimestampTest : public DBBasicTestWithTimestampBase {
 protected:
  DBBlobWithTimestampTest()
      : DBBasicTestWithTimestampBase("db_blob_with_timestamp_test") {}

  // Writes "key0", "key1" and "key2" at timestamp 1 and flushes them, so that
  // their values go to a blob file, then writes merge operands "m2" and "m3"
  // for "key1" at timestamps 2 and 3 and flushes them.
  void WriteMergeOperandsOntoOlderBlob() {
    const WriteOptions write_opts;
    const std::string ts1 = Timestamp(1, 0);
    ASSERT_OK(db_->Put(write_opts, "key0", ts1, "v0"));
    ASSERT_OK(db_->Put(write_opts, "key1", ts1, "v1"));
    ASSERT_OK(db_->Put(write_opts, "key2", ts1, "v2"));
    ASSERT_OK(Flush());
    ASSERT_OK(db_->Merge(write_opts, db_->DefaultColumnFamily(), "key1",
                         Timestamp(2, 0), "m2"));
    ASSERT_OK(db_->Merge(write_opts, db_->DefaultColumnFamily(), "key1",
                         Timestamp(3, 0), "m3"));
    ASSERT_OK(Flush());
  }
};

TEST_F(DBBlobWithTimestampTest, RepairPreservesTimestampHistoryAfterRecovery) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.num_levels = 3;
  options.level_compaction_dynamic_level_bytes = false;
  TestComparator test_cmp(Timestamp(0, 0).size());
  options.comparator = &test_cmp;
  DestroyAndReopen(options);
  Defer close_db([this]() { Close(); });
  const std::string old_timestamp = Timestamp(1, 0);
  const std::string middle_timestamp = Timestamp(2, 0);
  const std::string lost_timestamp = Timestamp(3, 0);
  const std::string latest_timestamp = Timestamp(4, 0);
  const Slice old_ts(old_timestamp);
  const Slice middle_ts(middle_timestamp);
  const Slice lost_ts(lost_timestamp);
  const Slice latest_ts(latest_timestamp);
  ReadOptions healthy_read;
  healthy_read.verify_checksums = true;
  healthy_read.timestamp = &latest_ts;
  std::string healthy_value;
  ASSERT_OK(db_->Put(WriteOptions(), "a", old_ts, "healthy"));
  ASSERT_OK(db_->Put(WriteOptions(), "b", old_ts, "older"));
  const SequenceNumber older_sequence = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush());
  const uint64_t healthy_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(db_->Get(healthy_read, "a", &healthy_value));
  ASSERT_EQ(healthy_value, "healthy");
  ASSERT_OK(db_->Put(WriteOptions(), "b", lost_ts, "lost"));
  const SequenceNumber lost_sequence = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->Put(WriteOptions(), "d", lost_ts, "lost"));
  const SequenceNumber other_lost_sequence = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush());
  const uint64_t missing_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(TotalTableFiles(), 1);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));
  Options recovery_options = options;
  recovery_options.best_efforts_recovery = true;
  Reopen(recovery_options);
  ASSERT_EQ(TotalTableFiles(), 1);
  ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{healthy_blob_file});
  ASSERT_OK(db_->Get(healthy_read, "a", &healthy_value));
  ASSERT_EQ(healthy_value, "healthy");
  {
    ReadOptions read;
    read.timestamp = &lost_ts;
    PinnableSlice value;
    bool is_blob_index = false;
    DBImpl::GetImplOptions get_options;
    get_options.column_family = db_->DefaultColumnFamily();
    get_options.value = &value;
    get_options.is_blob_index = &is_blob_index;
    ASSERT_OK(dbfull()->GetImpl(read, "b", get_options));
    ASSERT_TRUE(is_blob_index);
    BlobIndex blob_index;
    ASSERT_OK(blob_index.DecodeFrom(value));
    ASSERT_EQ(blob_index.file_number(), missing_blob_file);
  }

  CompactRangeOptions repair;
  repair.skip_missing_blob_files = true;
  repair.full_history_ts_low = &old_ts;
  ASSERT_OK(db_->CompactRange(repair, nullptr, nullptr));
  for (int reopen = 0; reopen < 2; ++reopen) {
    SCOPED_TRACE(reopen);
    if (reopen != 0) {
      Reopen(options);
    }
    std::string full_history_ts_low;
    ASSERT_OK(db_->GetFullHistoryTsLow(db_->DefaultColumnFamily(),
                                       &full_history_ts_low));
    ASSERT_EQ(full_history_ts_low, old_timestamp);
    ReadOptions read;
    read.verify_checksums = true;
    std::string value;
    read.timestamp = &old_ts;
    ASSERT_OK(db_->Get(read, "b", &value));
    ASSERT_EQ(value, "older");
    read.timestamp = &middle_ts;
    ASSERT_OK(db_->Get(read, "b", &value));
    ASSERT_EQ(value, "older");
    read.timestamp = &lost_ts;
    ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
    ASSERT_EQ(db_->Get(read, "d", &value).code(), Status::kNotFound);
    read.timestamp = &latest_ts;
    ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
    ASSERT_OK(db_->Get(read, "a", &value));
    ASSERT_EQ(value, "healthy");

    read.iter_start_ts = &old_ts;
    std::unique_ptr<Iterator> history(db_->NewIterator(read));
    history->Seek("b");
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", lost_sequence,
                                           kTypeDeletionWithTimestamp, Slice(),
                                           lost_ts));
    history->Next();
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", older_sequence,
                                           kTypeBlobIndex, "older", old_ts));
    ASSERT_EQ(history->value(), "older");
    history->Next();
    ASSERT_NO_FATAL_FAILURE(
        CheckIterEntry(history.get(), "d", other_lost_sequence,
                       kTypeDeletionWithTimestamp, Slice(), lost_ts));
    history->Next();
    ASSERT_FALSE(history->Valid());
    ASSERT_OK(history->status());
  }

  CompactRangeOptions normal;
  normal.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  normal.full_history_ts_low = &latest_ts;
  ASSERT_OK(db_->Get(healthy_read, "a", &healthy_value));
  ASSERT_EQ(healthy_value, "healthy");
  ASSERT_OK(db_->CompactRange(normal, nullptr, nullptr));
  ASSERT_OK(db_->Get(healthy_read, "a", &healthy_value));
  ASSERT_EQ(healthy_value, "healthy");
  Reopen(options);
  ReadOptions read;
  read.verify_checksums = true;
  read.timestamp = &latest_ts;
  std::string value;
  ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
  ASSERT_EQ(db_->Get(read, "d", &value).code(), Status::kNotFound);
  ASSERT_OK(db_->Get(read, "a", &value));
  ASSERT_EQ(value, "healthy");
  read.timestamp = &old_ts;
  ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kInvalidArgument);
}

TEST_F(DBBlobWithTimestampTest, BestEffortsBlobDbRepairReadsTimestampHistory) {
  // Reads see a version in a dropped blob file as the deletion with the same
  // timestamp that compaction writes in its place, and older versions stay
  // readable at older timestamps.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.num_levels = 3;
  options.level_compaction_dynamic_level_bytes = false;
  TestComparator test_cmp(Timestamp(0, 0).size());
  options.comparator = &test_cmp;
  DestroyAndReopen(options);
  Defer close_db([this]() { Close(); });
  const std::string old_timestamp = Timestamp(1, 0);
  const std::string lost_timestamp = Timestamp(3, 0);
  const std::string latest_timestamp = Timestamp(4, 0);
  const Slice old_ts(old_timestamp);
  const Slice lost_ts(lost_timestamp);
  const Slice latest_ts(latest_timestamp);
  ASSERT_OK(db_->Put(WriteOptions(), "a", old_ts, "healthy"));
  ASSERT_OK(db_->Put(WriteOptions(), "b", old_ts, "older"));
  const SequenceNumber older_sequence = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(db_->Put(WriteOptions(), "b", lost_ts, "lost"));
  const SequenceNumber lost_sequence = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush());
  const uint64_t missing_blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(TotalTableFiles(), 1);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, missing_blob_file)));

  Options repair_options = options;
  repair_options.best_efforts_blob_db_repair = true;
  Reopen(repair_options);
  for (const bool compacted : {false, true}) {
    SCOPED_TRACE(compacted ? "after compaction" : "before compaction");
    ReadOptions read;
    std::string value;
    read.timestamp = &old_ts;
    ASSERT_OK(db_->Get(read, "b", &value));
    ASSERT_EQ(value, "older");
    read.timestamp = &latest_ts;
    ASSERT_EQ(db_->Get(read, "b", &value).code(), Status::kNotFound);
    ASSERT_OK(db_->Get(read, "a", &value));
    ASSERT_EQ(value, "healthy");
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(read));
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "a");
      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "a");
    }

    read.iter_start_ts = &old_ts;
    std::unique_ptr<Iterator> history(db_->NewIterator(read));
    history->Seek("b");
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", lost_sequence,
                                           kTypeDeletionWithTimestamp, Slice(),
                                           lost_ts));
    history->Next();
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", older_sequence,
                                           kTypeBlobIndex, "older", old_ts));
    history->Next();
    ASSERT_FALSE(history->Valid());
    ASSERT_OK(history->status());
    history->SeekForPrev("b");
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", older_sequence,
                                           kTypeBlobIndex, "older", old_ts));
    history->Prev();
    ASSERT_NO_FATAL_FAILURE(CheckIterEntry(history.get(), "b", lost_sequence,
                                           kTypeDeletionWithTimestamp, Slice(),
                                           lost_ts));

    CompactRangeOptions compact_range_options;
    compact_range_options.full_history_ts_low = &old_ts;
    ASSERT_OK(db_->CompactRange(compact_range_options, nullptr, nullptr));
  }
}

TEST_F(DBBlobWithTimestampTest, HistoryCompactionPreservesHealthyBlobKey) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.num_levels = 3;
  options.level_compaction_dynamic_level_bytes = false;
  TestComparator test_cmp(Timestamp(0, 0).size());
  options.comparator = &test_cmp;
  DestroyAndReopen(options);
  Defer close_db([this]() { Close(); });
  const std::string old_timestamp = Timestamp(1, 0);
  const std::string history_floor = Timestamp(4, 0);
  const Slice old_ts(old_timestamp);
  const Slice history_floor_ts(history_floor);
  ASSERT_OK(db_->Put(WriteOptions(), "a", old_ts, "healthy"));
  ASSERT_OK(Flush());
  ASSERT_EQ(GetBlobFileNumbers().size(), 1);

  ReadOptions read;
  read.verify_checksums = true;
  read.timestamp = &history_floor_ts;
  std::string value;
  ASSERT_OK(db_->Get(read, "a", &value));
  ASSERT_EQ(value, "healthy");
  CompactRangeOptions normal;
  normal.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  normal.full_history_ts_low = &history_floor_ts;
  ASSERT_OK(db_->CompactRange(normal, nullptr, nullptr));
  ASSERT_OK(db_->Get(read, "a", &value));
  ASSERT_EQ(value, "healthy");
  Reopen(options);
  ASSERT_OK(db_->Get(read, "a", &value));
  ASSERT_EQ(value, "healthy");
}

TEST_F(DBBlobWithTimestampTest, ExactReferenceBudgetGroupsAllTimestamps) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  options.target_file_size_base = 1ULL << 30;
  TestComparator comparator(Timestamp(0, 0).size());
  options.comparator = &comparator;
  DestroyAndReopen(options);
  const std::string value(4096, 'v');
  // The test sets the cap to 2 with the sync point
  // BlockBasedTableBuilder::BlobReferenceLimit. Key A has two timestamped
  // versions, so it fills the first output. B starts a new output and keeps all
  // three of its timestamps there, past the cap.
  ASSERT_OK(db_->Put(WriteOptions(), "A", Timestamp(1, 0), value));
  ASSERT_OK(db_->Put(WriteOptions(), "A", Timestamp(2, 0), value));
  for (int i = 1; i <= 3; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "B", Timestamp(i, 0), value));
  }
  ASSERT_OK(Flush());
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("BlockBasedTableBuilder::BlobReferenceLimit",
                          [](void* arg) { *static_cast<uint64_t*>(arg) = 2; });
  sync_point->EnableProcessing();
  const Defer cleanup([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  CompactRangeOptions compact;
  compact.change_level = true;
  compact.target_level = 1;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 2U);
  for (int i = 1; i <= 3; ++i) {
    const std::string timestamp = Timestamp(i, 0);
    const Slice read_timestamp(timestamp);
    ReadOptions read;
    read.timestamp = &read_timestamp;
    std::string result;
    ASSERT_OK(db_->Get(read, "B", &result));
    ASSERT_EQ(result, value);
  }
}

TEST_F(DBBlobWithTimestampTest, GetBlob) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  DestroyAndReopen(options);
  WriteOptions write_opts;
  const std::string ts = Timestamp(1, 0);
  constexpr char key[] = "key";
  constexpr char blob_value[] = "blob_value";

  ASSERT_OK(db_->Put(write_opts, key, ts, blob_value));

  ASSERT_OK(Flush());

  const std::string read_ts = Timestamp(2, 0);
  Slice read_ts_slice(read_ts);
  ReadOptions read_opts;
  read_opts.timestamp = &read_ts_slice;
  std::string value;
  ASSERT_OK(db_->Get(read_opts, key, &value));
  ASSERT_EQ(value, blob_value);
}

TEST_F(DBBlobWithTimestampTest, MultiGetBlobs) {
  constexpr size_t min_blob_size = 6;

  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = min_blob_size;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  DestroyAndReopen(options);

  // Put then retrieve three key-values. The first value is below the size limit
  // and is thus stored inline; the other two are stored separately as blobs.
  constexpr size_t num_keys = 3;

  constexpr char first_key[] = "first_key";
  constexpr char first_value[] = "short";
  static_assert(sizeof(first_value) - 1 < min_blob_size,
                "first_value too long to be inlined");

  DestroyAndReopen(options);
  WriteOptions write_opts;
  const std::string ts = Timestamp(1, 0);
  ASSERT_OK(db_->Put(write_opts, first_key, ts, first_value));

  constexpr char second_key[] = "second_key";
  constexpr char second_value[] = "long_value";
  static_assert(sizeof(second_value) - 1 >= min_blob_size,
                "second_value too short to be stored as blob");

  ASSERT_OK(db_->Put(write_opts, second_key, ts, second_value));

  constexpr char third_key[] = "third_key";
  constexpr char third_value[] = "other_long_value";
  static_assert(sizeof(third_value) - 1 >= min_blob_size,
                "third_value too short to be stored as blob");

  ASSERT_OK(db_->Put(write_opts, third_key, ts, third_value));

  ASSERT_OK(Flush());

  ReadOptions read_options;
  const std::string read_ts = Timestamp(2, 0);
  Slice read_ts_slice(read_ts);
  read_options.timestamp = &read_ts_slice;
  std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};

  {
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(read_options, db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], first_value);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(values[1], second_value);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], third_value);
  }
}

TEST_F(DBBlobWithTimestampTest, GetMergeBlobWithPut) {
  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  DestroyAndReopen(options);

  WriteOptions write_opts;
  const std::string ts = Timestamp(1, 0);
  ASSERT_OK(db_->Put(write_opts, "Key1", ts, "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(
      db_->Merge(write_opts, db_->DefaultColumnFamily(), "Key1", ts, "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(
      db_->Merge(write_opts, db_->DefaultColumnFamily(), "Key1", ts, "v3"));
  ASSERT_OK(Flush());

  std::string value;
  const std::string read_ts = Timestamp(2, 0);
  Slice read_ts_slice(read_ts);
  ReadOptions read_opts;
  read_opts.timestamp = &read_ts_slice;
  ASSERT_OK(db_->Get(read_opts, "Key1", &value));
  ASSERT_EQ(value, "v1,v2,v3");
}

TEST_F(DBBlobWithTimestampTest, MultiGetMergeBlobWithPut) {
  constexpr size_t num_keys = 3;

  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  DestroyAndReopen(options);

  WriteOptions write_opts;
  const std::string ts = Timestamp(1, 0);

  ASSERT_OK(db_->Put(write_opts, "Key0", ts, "v0_0"));
  ASSERT_OK(db_->Put(write_opts, "Key1", ts, "v1_0"));
  ASSERT_OK(db_->Put(write_opts, "Key2", ts, "v2_0"));
  ASSERT_OK(Flush());
  ASSERT_OK(
      db_->Merge(write_opts, db_->DefaultColumnFamily(), "Key0", ts, "v0_1"));
  ASSERT_OK(
      db_->Merge(write_opts, db_->DefaultColumnFamily(), "Key1", ts, "v1_1"));
  ASSERT_OK(Flush());
  ASSERT_OK(
      db_->Merge(write_opts, db_->DefaultColumnFamily(), "Key0", ts, "v0_2"));
  ASSERT_OK(Flush());

  const std::string read_ts = Timestamp(2, 0);
  Slice read_ts_slice(read_ts);
  ReadOptions read_opts;
  read_opts.timestamp = &read_ts_slice;
  std::array<Slice, num_keys> keys{{"Key0", "Key1", "Key2"}};
  std::array<PinnableSlice, num_keys> values;
  std::array<Status, num_keys> statuses;

  db_->MultiGet(read_opts, db_->DefaultColumnFamily(), num_keys, keys.data(),
                values.data(), statuses.data());

  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], "v0_0,v0_1,v0_2");

  ASSERT_OK(statuses[1]);
  ASSERT_EQ(values[1], "v1_0,v1_1");

  ASSERT_OK(statuses[2]);
  ASSERT_EQ(values[2], "v2_0");
}

TEST_F(DBBlobWithTimestampTest, IterateMergeBlobWithOlderPut) {
  // The merge operands of "key1" have newer timestamps than its base value,
  // which is in a blob file. The blob record stores the key with the timestamp
  // of the base, so both iteration directions must read the base with that
  // key. With max_sequential_skip_in_iterations=2, reverse iteration reads
  // "key1" by seeking to its newest version instead of stepping back over all
  // of its versions. MaxOperator returns the base value itself as the merge
  // result, so the iterator's value is the blob value, which no blob cache
  // keeps here.
  struct MergeCase {
    std::shared_ptr<MergeOperator> merge_operator;
    std::string merged_value;
  };
  const std::vector<MergeCase> merge_cases = {
      {MergeOperators::CreateStringAppendOperator(), "v1,m2,m3"},
      {MergeOperators::CreateMaxOperator(), "v1"}};
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  Defer close_db([this]() { Close(); });
  const std::string ts1 = Timestamp(1, 0);
  const std::string ts3 = Timestamp(3, 0);
  const std::string read_ts = Timestamp(4, 0);
  const Slice read_ts_slice(read_ts);

  for (const MergeCase& merge_case : merge_cases) {
    const std::string& merged = merge_case.merged_value;
    for (const uint64_t max_skip : {uint64_t{8}, uint64_t{2}}) {
      for (const bool allow_unprepared_value : {false, true}) {
        SCOPED_TRACE(std::string(merge_case.merge_operator->Name()) +
                     " max_skip=" + std::to_string(max_skip) +
                     " allow_unprepared_value=" +
                     std::to_string(allow_unprepared_value));
        Options options = GetDefaultOptions();
        options.create_if_missing = true;
        options.enable_blob_files = true;
        options.min_blob_size = 0;
        options.merge_operator = merge_case.merge_operator;
        options.max_sequential_skip_in_iterations = max_skip;
        options.comparator = &test_cmp;
        DestroyAndReopen(options);
        ASSERT_NO_FATAL_FAILURE(WriteMergeOperandsOntoOlderBlob());

        ReadOptions read_opts;
        read_opts.timestamp = &read_ts_slice;
        read_opts.allow_unprepared_value = allow_unprepared_value;
        std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
        auto check_entry = [&iter](const std::string& key,
                                   const std::string& ts,
                                   const std::string& value) {
          ASSERT_OK(iter->status());
          ASSERT_TRUE(iter->Valid());
          ASSERT_TRUE(iter->PrepareValue());
          ASSERT_EQ(iter->key(), key);
          ASSERT_EQ(iter->timestamp(), ts);
          ASSERT_EQ(iter->value(), value);
        };

        iter->SeekToFirst();
        ASSERT_NO_FATAL_FAILURE(check_entry("key0", ts1, "v0"));
        iter->Next();
        ASSERT_NO_FATAL_FAILURE(check_entry("key1", ts3, merged));
        iter->Next();
        ASSERT_NO_FATAL_FAILURE(check_entry("key2", ts1, "v2"));
        // Change direction on "key2".
        iter->Prev();
        ASSERT_NO_FATAL_FAILURE(check_entry("key1", ts3, merged));
        iter->Prev();
        ASSERT_NO_FATAL_FAILURE(check_entry("key0", ts1, "v0"));

        iter->SeekForPrev("key2");
        ASSERT_NO_FATAL_FAILURE(check_entry("key2", ts1, "v2"));
        iter->Prev();
        ASSERT_NO_FATAL_FAILURE(check_entry("key1", ts3, merged));

        iter->SeekForPrev("key1");
        ASSERT_NO_FATAL_FAILURE(check_entry("key1", ts3, merged));
      }
    }
  }
}

namespace {
// Records the key that its last full merge got. The merge result is the newest
// operand.
class KeyRecordingMergeOperator : public MergeOperator {
 public:
  bool FullMergeV2(const MergeOperationInput& merge_in,
                   MergeOperationOutput* merge_out) const override {
    last_key_ = merge_in.key.ToString();
    merge_out->new_value = merge_in.operand_list.back().ToString();
    return true;
  }
  const char* Name() const override { return "KeyRecordingMergeOperator"; }

  const std::string& last_key() const { return last_key_; }
  void ClearLastKey() { last_key_.clear(); }

 private:
  mutable std::string last_key_;
};
}  // namespace

TEST_F(DBBlobWithTimestampTest, IterateMergeOntoBlobKeepsMergeKey) {
  // Keeping the base value in a blob file instead of in the SST file does not
  // change the key that iteration gives the merge operator. In reverse, that
  // key is saved_key_, which can have the timestamp of a newer version than the
  // base, while the blob read needs the key of the base's own entry. Reads that
  // skip the check of the key stored in the blob record, a blob cache hit or a
  // file read with verify_checksums=false, already reached the merge operator
  // before the blob reads used the base's key. With
  // max_sequential_skip_in_iterations=2, reverse iteration reads "key1" by
  // seeking.
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  Defer close_db([this]() { Close(); });
  const std::string read_ts = Timestamp(4, 0);
  const Slice read_ts_slice(read_ts);
  const auto merge_operator = std::make_shared<KeyRecordingMergeOperator>();

  // Reads "key1" forward and in reverse, and returns the keys that the merge
  // operator got.
  auto read_merge_keys = [&](uint64_t max_skip, bool blob_base,
                             bool use_blob_cache, std::string* forward_key,
                             std::string* reverse_key) {
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = blob_base;
    options.min_blob_size = 0;
    options.merge_operator = merge_operator;
    options.max_sequential_skip_in_iterations = max_skip;
    options.comparator = &test_cmp;
    if (use_blob_cache) {
      options.blob_cache = NewLRUCache(1 << 20);
    }
    DestroyAndReopen(options);
    ASSERT_NO_FATAL_FAILURE(WriteMergeOperandsOntoOlderBlob());

    ReadOptions read_opts;
    read_opts.timestamp = &read_ts_slice;
    // Without the blob cache, skip the key check of the file read instead.
    read_opts.verify_checksums = use_blob_cache;
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    for (const bool forward : {true, false}) {
      merge_operator->ClearLastKey();
      // The forward read fills the blob cache for the reverse read.
      if (forward) {
        iter->Seek("key1");
      } else {
        iter->SeekForPrev("key1");
      }
      ASSERT_OK(iter->status());
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "key1");
      ASSERT_EQ(iter->value(), "m3");
      *(forward ? forward_key : reverse_key) = merge_operator->last_key();
    }
  };

  for (const uint64_t max_skip : {uint64_t{8}, uint64_t{2}}) {
    std::string inline_forward_key;
    std::string inline_reverse_key;
    ASSERT_NO_FATAL_FAILURE(read_merge_keys(
        max_skip, /*blob_base=*/false,
        /*use_blob_cache=*/false, &inline_forward_key, &inline_reverse_key));
    ASSERT_FALSE(inline_forward_key.empty());
    ASSERT_FALSE(inline_reverse_key.empty());
    for (const bool use_blob_cache : {false, true}) {
      SCOPED_TRACE("max_skip=" + std::to_string(max_skip) +
                   " use_blob_cache=" + std::to_string(use_blob_cache));
      std::string forward_key;
      std::string reverse_key;
      ASSERT_NO_FATAL_FAILURE(read_merge_keys(max_skip, /*blob_base=*/true,
                                              use_blob_cache, &forward_key,
                                              &reverse_key));
      ASSERT_EQ(forward_key, inline_forward_key);
      ASSERT_EQ(reverse_key, inline_reverse_key);
    }
  }
}

TEST_F(DBBlobWithTimestampTest, IterateBlobs) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  DestroyAndReopen(options);

  int num_blobs = 5;
  std::vector<std::string> keys;
  std::vector<std::string> blobs;

  WriteOptions write_opts;
  std::vector<std::string> write_timestamps = {Timestamp(1, 0),
                                               Timestamp(2, 0)};

  // For each key in ["key0", ... "keyi", ...], write two versions:
  // Timestamp(1, 0), "blobi0"
  // Timestamp(2, 0), "blobi1"
  for (int i = 0; i < num_blobs; i++) {
    keys.push_back("key" + std::to_string(i));
    blobs.push_back("blob" + std::to_string(i));
    for (size_t j = 0; j < write_timestamps.size(); j++) {
      ASSERT_OK(db_->Put(write_opts, keys[i], write_timestamps[j],
                         blobs[i] + std::to_string(j)));
    }
  }
  ASSERT_OK(Flush());

  ReadOptions read_options;
  std::vector<std::string> read_timestamps = {Timestamp(0, 0), Timestamp(3, 0)};
  Slice ts_upper_bound(read_timestamps[1]);
  read_options.timestamp = &ts_upper_bound;

  auto check_iter_entry =
      [](const Iterator* iter, const std::string& expected_key,
         const std::string& expected_ts, const std::string& expected_value,
         bool key_is_internal = true) {
        ASSERT_OK(iter->status());
        if (key_is_internal) {
          std::string expected_ukey_and_ts;
          expected_ukey_and_ts.assign(expected_key.data(), expected_key.size());
          expected_ukey_and_ts.append(expected_ts.data(), expected_ts.size());

          ParsedInternalKey parsed_ikey;
          ASSERT_OK(ParseInternalKey(iter->key(), &parsed_ikey,
                                     true /* log_err_key */));
          ASSERT_EQ(parsed_ikey.user_key, expected_ukey_and_ts);
        } else {
          ASSERT_EQ(iter->key(), expected_key);
        }
        ASSERT_EQ(iter->timestamp(), expected_ts);
        ASSERT_EQ(iter->value(), expected_value);
      };

  // Forward iterating one version of each key, get in this order:
  // [("key0", Timestamp(2, 0), "blob01"),
  //  ("key1", Timestamp(2, 0), "blob11")...]
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToFirst();
    for (int i = 0; i < num_blobs; i++) {
      check_iter_entry(iter.get(), keys[i], write_timestamps[1],
                       blobs[i] + std::to_string(1), /*key_is_internal*/ false);
      iter->Next();
    }
  }

  // Forward iteration, then reverse to backward.
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToFirst();
    for (int i = 0; i < num_blobs * 2 - 1; i++) {
      if (i < num_blobs) {
        check_iter_entry(iter.get(), keys[i], write_timestamps[1],
                         blobs[i] + std::to_string(1),
                         /*key_is_internal*/ false);
        if (i != num_blobs - 1) {
          iter->Next();
        }
      } else {
        if (i != num_blobs) {
          check_iter_entry(iter.get(), keys[num_blobs * 2 - 1 - i],
                           write_timestamps[1],
                           blobs[num_blobs * 2 - 1 - i] + std::to_string(1),
                           /*key_is_internal*/ false);
        }
        iter->Prev();
      }
    }
  }

  // Backward iterating one versions of each key, get in this order:
  // [("key4", Timestamp(2, 0), "blob41"),
  //  ("key3", Timestamp(2, 0), "blob31")...]
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToLast();
    for (int i = 0; i < num_blobs; i++) {
      check_iter_entry(iter.get(), keys[num_blobs - 1 - i], write_timestamps[1],
                       blobs[num_blobs - 1 - i] + std::to_string(1),
                       /*key_is_internal*/ false);
      iter->Prev();
    }
    ASSERT_OK(iter->status());
  }

  // Backward iteration, then reverse to forward.
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToLast();
    for (int i = 0; i < num_blobs * 2 - 1; i++) {
      if (i < num_blobs) {
        check_iter_entry(iter.get(), keys[num_blobs - 1 - i],
                         write_timestamps[1],
                         blobs[num_blobs - 1 - i] + std::to_string(1),
                         /*key_is_internal*/ false);
        if (i != num_blobs - 1) {
          iter->Prev();
        }
      } else {
        if (i != num_blobs) {
          check_iter_entry(iter.get(), keys[i - num_blobs], write_timestamps[1],
                           blobs[i - num_blobs] + std::to_string(1),
                           /*key_is_internal*/ false);
        }
        iter->Next();
      }
    }
  }

  Slice ts_lower_bound(read_timestamps[0]);
  read_options.iter_start_ts = &ts_lower_bound;
  // Forward iterating multiple versions of the same key, get in this order:
  // [("key0", Timestamp(2, 0), "blob01"),
  //  ("key0", Timestamp(1, 0), "blob00"),
  //  ("key1", Timestamp(2, 0), "blob11")...]
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToFirst();
    for (int i = 0; i < num_blobs; i++) {
      for (size_t j = write_timestamps.size(); j > 0; --j) {
        check_iter_entry(iter.get(), keys[i], write_timestamps[j - 1],
                         blobs[i] + std::to_string(j - 1));
        iter->Next();
      }
    }
    ASSERT_OK(iter->status());
  }

  // Backward iterating multiple versions of the same key, get in this order:
  // [("key4", Timestamp(1, 0), "blob00"),
  //  ("key4", Timestamp(2, 0), "blob01"),
  //  ("key3", Timestamp(1, 0), "blob10")...]
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToLast();
    for (int i = num_blobs; i > 0; i--) {
      for (size_t j = 0; j < write_timestamps.size(); j++) {
        check_iter_entry(iter.get(), keys[i - 1], write_timestamps[j],
                         blobs[i - 1] + std::to_string(j));
        iter->Prev();
      }
    }
    ASSERT_OK(iter->status());
  }

  int upper_bound_idx = num_blobs - 2;
  int lower_bound_idx = 1;
  Slice upper_bound_slice(keys[upper_bound_idx]);
  Slice lower_bound_slice(keys[lower_bound_idx]);
  read_options.iterate_upper_bound = &upper_bound_slice;
  read_options.iterate_lower_bound = &lower_bound_slice;

  // Forward iteration with upper and lower bound.
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToFirst();
    for (int i = lower_bound_idx; i < upper_bound_idx; i++) {
      for (size_t j = write_timestamps.size(); j > 0; --j) {
        check_iter_entry(iter.get(), keys[i], write_timestamps[j - 1],
                         blobs[i] + std::to_string(j - 1));
        iter->Next();
      }
    }
    ASSERT_OK(iter->status());
  }

  // Backward iteration with upper and lower bound.
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    ASSERT_OK(iter->status());

    iter->SeekToLast();
    for (int i = upper_bound_idx; i > lower_bound_idx; i--) {
      for (size_t j = 0; j < write_timestamps.size(); j++) {
        check_iter_entry(iter.get(), keys[i - 1], write_timestamps[j],
                         blobs[i - 1] + std::to_string(j));
        iter->Prev();
      }
    }
    ASSERT_OK(iter->status());
  }
}

TEST_F(DBBlobBasicTest, GetApproximateSizesIncludingBlobFiles) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;

  Reopen(options);

  // Write some key-value pairs with blob values and flush to create blob files.
  constexpr int kNumKeys = 1000;
  constexpr int kValueSize = 1024;

  Random rnd(301);
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(kValueSize)));
  }
  ASSERT_OK(Flush());

  // Verify blob files exist.
  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  bool has_blob_files = false;
  for (const auto& f : files) {
    if (f.size() > 5 && f.substr(f.size() - 5) == ".blob") {
      has_blob_files = true;
      break;
    }
  }
  ASSERT_TRUE(has_blob_files);

  // Query the full range - all keys are covered.
  std::string start = Key(0);
  std::string end = Key(kNumKeys);
  Range r(start, end);

  // Without include_blob_files (default behavior): should not include blob
  // file sizes.
  uint64_t size_without_blobs = 0;
  {
    SizeApproximationOptions size_approx_options;
    size_approx_options.include_files = true;
    size_approx_options.include_blob_files = false;
    ASSERT_OK(db_->GetApproximateSizes(size_approx_options,
                                       db_->DefaultColumnFamily(), &r, 1,
                                       &size_without_blobs));
    ASSERT_GT(size_without_blobs, 0);
  }

  // With include_blob_files: should be strictly larger.
  {
    SizeApproximationOptions size_approx_options;
    size_approx_options.include_files = true;
    size_approx_options.include_blob_files = true;
    uint64_t size_with_blobs = 0;
    ASSERT_OK(db_->GetApproximateSizes(size_approx_options,
                                       db_->DefaultColumnFamily(), &r, 1,
                                       &size_with_blobs));
    ASSERT_GT(size_with_blobs, size_without_blobs);
  }

  // Range that doesn't overlap any data should return 0.
  {
    std::string no_start = Key(kNumKeys + 100);
    std::string no_end = Key(kNumKeys + 200);
    Range no_r(no_start, no_end);
    SizeApproximationOptions size_approx_options;
    size_approx_options.include_files = true;
    size_approx_options.include_blob_files = true;
    uint64_t no_size = 0;
    ASSERT_OK(db_->GetApproximateSizes(
        size_approx_options, db_->DefaultColumnFamily(), &no_r, 1, &no_size));
    ASSERT_EQ(no_size, 0);
  }

  // Partial range should return proportionally less blob size than full range.
  {
    SizeApproximationOptions size_approx_options;
    size_approx_options.include_files = true;
    size_approx_options.include_blob_files = true;

    uint64_t full_size = 0;
    ASSERT_OK(db_->GetApproximateSizes(
        size_approx_options, db_->DefaultColumnFamily(), &r, 1, &full_size));

    // Query roughly the first half of keys.
    std::string half_end = Key(kNumKeys / 2);
    Range half_r(start, half_end);
    uint64_t half_size = 0;
    ASSERT_OK(db_->GetApproximateSizes(size_approx_options,
                                       db_->DefaultColumnFamily(), &half_r, 1,
                                       &half_size));
    ASSERT_GT(half_size, 0);
    ASSERT_LT(half_size, full_size);
  }

  // Via SizeApproximationFlags API.
  {
    uint64_t size_flags = 0;
    ASSERT_OK(db_->GetApproximateSizes(
        db_->DefaultColumnFamily(), &r, 1, &size_flags,
        DB::SizeApproximationFlags::INCLUDE_FILES |
            DB::SizeApproximationFlags::INCLUDE_BLOB_FILES));
    ASSERT_GT(size_flags, size_without_blobs);
  }

  // Multi-range query: two non-overlapping sub-ranges should sum to
  // approximately the full-range result.
  {
    SizeApproximationOptions size_approx_options;
    size_approx_options.include_files = true;
    size_approx_options.include_blob_files = true;

    std::string mid = Key(kNumKeys / 2);
    std::string r1_start = Key(0);
    const std::string& r1_end = mid;
    const std::string& r2_start = mid;
    std::string r2_end = Key(kNumKeys);
    Range ranges[2] = {Range(r1_start, r1_end), Range(r2_start, r2_end)};
    uint64_t sizes[2] = {0, 0};
    ASSERT_OK(db_->GetApproximateSizes(
        size_approx_options, db_->DefaultColumnFamily(), ranges, 2, sizes));
    // Each sub-range should return a positive size.
    ASSERT_GT(sizes[0], 0);
    ASSERT_GT(sizes[1], 0);
    // Sum of sub-ranges should be close to the full-range result.
    uint64_t full_size = 0;
    ASSERT_OK(db_->GetApproximateSizes(
        size_approx_options, db_->DefaultColumnFamily(), &r, 1, &full_size));
    ASSERT_NEAR(static_cast<double>(sizes[0] + sizes[1]),
                static_cast<double>(full_size), full_size * 0.1);
  }
}

TEST_F(DBBlobBasicTest,
       ReferencedBlobBytesReadFromTablePropertiesAfterReopenAndCompaction) {
  ASSERT_EQ(TablePropertiesNames::kReferencedBlobBytes,
            "rocksdb.referenced.blob.bytes");
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 100;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  const std::string first_key = "blob_a";
  const std::string first_value(1000, 'a');
  ASSERT_OK(Put(first_key, first_value));
  ASSERT_OK(Put("inline", "small"));
  ASSERT_OK(Flush());

  const uint64_t first_record_bytes =
      first_value.size() +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(first_key.size());
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  ASSERT_EQ(properties.begin()->second->referenced_blob_bytes,
            first_record_bytes);

  Reopen(options);
  properties.clear();
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  ASSERT_EQ(properties.begin()->second->referenced_blob_bytes,
            first_record_bytes);

  const std::string second_key = "blob_z";
  const std::string second_value(1500, 'z');
  ASSERT_OK(Put(second_key, second_value));
  ASSERT_OK(Flush());
  const uint64_t second_record_bytes =
      second_value.size() +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(second_key.size());

  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  properties.clear();
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  uint64_t compacted_referenced_bytes = 0;
  for (const auto& property : properties) {
    ASSERT_TRUE(property.second->referenced_blob_bytes.has_value());
    compacted_referenced_bytes += *property.second->referenced_blob_bytes;
  }
  ASSERT_GT(properties.size(), 0U);
  ASSERT_EQ(compacted_referenced_bytes,
            first_record_bytes + second_record_bytes);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesAccountsForOrphanedBlobFiles) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.enable_blob_garbage_collection = false;
  options.compression = kNoCompression;
  Reopen(options);

  constexpr int kKeysPerRange = 100;
  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("a" + Key(i), std::string(1000, 'a')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("z" + Key(i), std::string(3000, 'z')));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ColumnFamilyMetaData before;
  db_->GetColumnFamilyMetaData(&before);
  ASSERT_EQ(before.blob_files.size(), 2U);
  const uint64_t physical_size = PhysicalBlobSize(before);

  const Slice b_start("z");
  const Slice b_limit("{");
  ASSERT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &b_start,
                               &b_limit));
  ColumnFamilyMetaData after;
  db_->GetColumnFamilyMetaData(&after);
  ASSERT_EQ(after.blob_files.size(), 2U);
  ASSERT_EQ(PhysicalBlobSize(after), physical_size);
  ASSERT_EQ(Get("a" + Key(0)), std::string(1000, 'a'));
  ASSERT_EQ(Get("z" + Key(0)), "NOT_FOUND");
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  ASSERT_TRUE(properties.begin()->second->referenced_blob_bytes.has_value());
  const uint64_t referenced =
      *properties.begin()->second->referenced_blob_bytes;
  ASSERT_GT(referenced, 0U);
  ASSERT_LT(referenced, physical_size / 2);

  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  const Range ranges[] = {{"a", "b"}, {"z", "{"}, {"a", "{"}};
  uint64_t sizes[3] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 3, sizes));
  ASSERT_NEAR(static_cast<double>(sizes[0]), static_cast<double>(physical_size),
              physical_size * 0.05);
  ASSERT_EQ(sizes[1], 0U);
  ASSERT_NEAR(static_cast<double>(sizes[2]), static_cast<double>(physical_size),
              physical_size * 0.05);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesFallsBackWithNoReferenceWeights) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);
  // Model a recorded zero count with a positive physical budget. The SST's
  // real blob indexes retain that budget while its optional statistic is zero.
  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:Start", [](void* arg) {
        static_cast<TableProperties*>(arg)->referenced_blob_bytes = 0;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(Key(i), std::string(1000, 'v')));
  }
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(properties.size(), 1U);
  ASSERT_EQ(properties.begin()->second->referenced_blob_bytes, 0U);
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_size = PhysicalBlobSize(metadata);
  ASSERT_GT(physical_size, 0U);
  const std::string start = Key(0);
  const std::string limit = Key(100);
  const Range range(start, limit);
  SizeApproximationOptions options_for_size;
  options_for_size.include_files = false;
  options_for_size.include_blob_files = true;
  options_for_size.allow_expensive_query = true;
  uint64_t size = 0;
  ASSERT_OK(db_->GetApproximateSizes(
      options_for_size, db_->DefaultColumnFamily(), &range, 1, &size));
  ASSERT_NEAR(static_cast<double>(size), static_cast<double>(physical_size),
              physical_size * 0.05);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesDistinguishesBlobHeavyRange) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 512;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  BlockBasedTableOptions table_options;
  table_options.block_size = 256;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  constexpr int kKeysPerRange = 200;
  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("a" + Key(i), std::string(4096, 'a')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("z" + Key(i), std::string(48, 'z')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("m" + Key(i), std::string(4096, 'm')));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(/*level=*/1);

  const std::string a_start = "a";
  const std::string a_limit = "b";
  const std::string z_start = "z";
  const std::string z_limit = "{";
  const Range ranges[] = {{a_start, a_limit}, {z_start, z_limit}};

  SizeApproximationOptions file_options;
  file_options.include_files = true;
  file_options.include_blob_files = false;
  uint64_t sst_sizes[2] = {};
  ASSERT_OK(db_->GetApproximateSizes(file_options, db_->DefaultColumnFamily(),
                                     ranges, 2, sst_sizes));
  ASSERT_GT(sst_sizes[0], 0U);
  ASSERT_GT(sst_sizes[1], 0U);
  ASSERT_LT(sst_sizes[0], 4 * sst_sizes[1]);
  ASSERT_LT(sst_sizes[1], 4 * sst_sizes[0]);

  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t blob_sizes[2] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 2, blob_sizes));
  ASSERT_GT(blob_sizes[0], 0U);
  ASSERT_EQ(blob_sizes[1], 0U);

  const std::string half_limit = "a" + Key(kKeysPerRange / 2);
  const Range half_range(a_start, half_limit);
  uint64_t half_blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &half_range, 1, &half_blob_size));
  ASSERT_GT(half_blob_size, blob_sizes[0] / 3);
  ASSERT_LT(half_blob_size, blob_sizes[0] * 2 / 3);

  SizeApproximationOptions margin_options = blob_options;
  margin_options.files_size_error_margin = 100.0;
  const std::string margin_start = "a" + Key(kKeysPerRange / 2);
  const std::string margin_limit = "z" + Key(kKeysPerRange / 2);
  const Range margin_range(margin_start, margin_limit);
  std::vector<uint64_t> intersecting_referenced_blob_bytes;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ApproximateSize:IntersectingReferencedBlobBytes",
      [&](void* arg) {
        intersecting_referenced_blob_bytes.push_back(
            *static_cast<uint64_t*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  uint64_t margin_blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(margin_options, db_->DefaultColumnFamily(),
                                     &margin_range, 1, &margin_blob_size));
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  ASSERT_GT(margin_blob_size, physical_blob_size / 2);
  ASSERT_LT(margin_blob_size, physical_blob_size);

  for (int i = 0; i < kKeysPerRange; ++i) {
    ASSERT_OK(Put("~" + Key(i), std::string(8192, 'o')));
  }
  ASSERT_OK(Flush());
  uint64_t margin_blob_size_with_disjoint_l0_file = 0;
  ASSERT_OK(db_->GetApproximateSizes(margin_options, db_->DefaultColumnFamily(),
                                     &margin_range, 1,
                                     &margin_blob_size_with_disjoint_l0_file));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(intersecting_referenced_blob_bytes.size(), 2U);
  ASSERT_EQ(intersecting_referenced_blob_bytes[0],
            intersecting_referenced_blob_bytes[1]);

  uint64_t sst_sizes_again[2] = {};
  ASSERT_OK(db_->GetApproximateSizes(file_options, db_->DefaultColumnFamily(),
                                     ranges, 2, sst_sizes_again));
  ASSERT_EQ(sst_sizes_again[0], sst_sizes[0]);
  ASSERT_EQ(sst_sizes_again[1], sst_sizes[1]);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesMetadataReuseAcrossReopen) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 512;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.max_open_files = -1;
  options.create_if_missing = true;
  options.level0_slowdown_writes_trigger = 1000;
  options.level0_stop_writes_trigger = 1000;
  Reopen(options);

  constexpr int kNumFiles = 64;
  for (int i = 0; i < kNumFiles; ++i) {
    const std::string key = (i % 2 == 0 ? "a" : "z") + Key(i);
    ASSERT_OK(Put(key, std::string(i % 2 == 0 ? 2048 : 48, 'v')));
    ASSERT_OK(Flush());
  }
  const Range ranges[] = {{"a", "b"}, {"z", "{"}};
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  blob_options.files_size_error_margin = 0;

  struct Mode {
    int max_open_files;
    bool skip_stats;
  };
  const Mode modes[] = {{-1, false}, {20, false}, {20, true}};
  constexpr int kIterations = 5;
  for (const Mode& mode : modes) {
    SCOPED_TRACE("max_open_files=" + std::to_string(mode.max_open_files) +
                 ",skip_stats=" + std::to_string(mode.skip_stats));
    options.max_open_files = mode.max_open_files;
    options.skip_stats_update_on_db_open = mode.skip_stats;
    Reopen(options);
    int property_reads = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::GetApproximateSizes:TablePropertiesStatus",
        [&](void*) { ++property_reads; });
    SyncPoint::GetInstance()->EnableProcessing();
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    SizeApproximationOptions sst_options;
    uint64_t sst_sizes[2] = {};
    ASSERT_OK(db_->GetApproximateSizes(sst_options, db_->DefaultColumnFamily(),
                                       ranges, 2, sst_sizes));
    SizeApproximationOptions fast_options;
    fast_options.include_files = false;
    fast_options.include_blob_files = true;
    const double ratio = static_cast<double>(PhysicalBlobSize(metadata)) /
                         static_cast<double>(SstSize(metadata));
    for (int i = 0; i < kIterations; ++i) {
      uint64_t fast_sizes[2] = {};
      ASSERT_OK(db_->GetApproximateSizes(
          fast_options, db_->DefaultColumnFamily(), ranges, 2, fast_sizes));
      for (int range = 0; range < 2; ++range) {
        ASSERT_EQ(fast_sizes[range],
                  static_cast<uint64_t>(static_cast<double>(sst_sizes[range]) *
                                        ratio));
      }
    }
    ASSERT_EQ(property_reads, 0);
    for (int i = 0; i < kIterations; ++i) {
      uint64_t sizes[2] = {};
      ASSERT_OK(db_->GetApproximateSizes(
          blob_options, db_->DefaultColumnFamily(), ranges, 2, sizes));
      ASSERT_GT(sizes[0], 0U);
      ASSERT_EQ(sizes[1], 0U);
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    if (mode.max_open_files == -1) {
      ASSERT_EQ(property_reads, 0);
    } else if (mode.skip_stats) {
      ASSERT_EQ(property_reads, kNumFiles * kIterations);
    } else {
      ASSERT_GT(property_reads, 0);
      ASSERT_LT(property_reads, kNumFiles * kIterations);
    }
  }

  options.max_open_files = -1;
  options.skip_stats_update_on_db_open = false;
  Reopen(options);
  std::mutex start_mutex;
  std::condition_variable start_cv;
  bool start = false;
  std::atomic<bool> read_failed{false};
  {
    std::vector<ThreadGuard> readers;
    readers.reserve(3);
    for (int reader = 0; reader < 3; ++reader) {
      readers.emplace_back(port::Thread([&] {
        {
          std::unique_lock<std::mutex> lock(start_mutex);
          start_cv.wait(lock, [&] { return start; });
        }
        for (int i = 0; i < 100; ++i) {
          uint64_t sizes[2] = {};
          const Status s = db_->GetApproximateSizes(
              blob_options, db_->DefaultColumnFamily(), ranges, 2, sizes);
          if (!s.ok() || sizes[0] == 0 || sizes[1] != 0) {
            read_failed.store(true);
          }
        }
      }));
    }
    {
      std::lock_guard<std::mutex> lock(start_mutex);
      start = true;
    }
    start_cv.notify_all();
    for (int i = 0; i < 4; ++i) {
      ASSERT_OK(Put("m" + Key(i), std::string(2048, 'm')));
      ASSERT_OK(Flush());
    }
  }
  ASSERT_FALSE(read_failed.load());
}

TEST_F(DBBlobBasicTest, GetApproximateSizesLegacyFallbackIsUnchanged) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:SkipReferencedBlobBytes",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(Key(i), std::string(1000, 'v')));
  }
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  const std::string start = Key(0);
  const std::string limit = Key(100);
  const Range range(start, limit);
  SizeApproximationOptions file_options;
  file_options.include_files = true;
  file_options.include_blob_files = false;
  uint64_t sst_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(file_options, db_->DefaultColumnFamily(),
                                     &range, 1, &sst_size));

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  const uint64_t total_sst_size = SstSize(metadata);

  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &blob_size));
  const uint64_t expected = static_cast<uint64_t>(
      static_cast<double>(sst_size) * (static_cast<double>(physical_blob_size) /
                                       static_cast<double>(total_sst_size)));
  ASSERT_EQ(blob_size, expected);
}

TEST_F(DBBlobBasicTest,
       GetApproximateSizesFallsBackWhenTablePropertiesUnavailable) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.skip_stats_update_on_db_open = true;
  Reopen(options);

  constexpr int kNumKeys = 100;
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), std::string(1000, 'v')));
  }
  ASSERT_OK(Flush());
  Reopen(options);

  const std::string start = Key(0);
  const std::string limit = Key(kNumKeys / 2);
  const Range range(start, limit);
  SizeApproximationOptions file_options;
  file_options.include_files = true;
  uint64_t sst_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(file_options, db_->DefaultColumnFamily(),
                                     &range, 1, &sst_size));

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  const uint64_t total_sst_size = SstSize(metadata);

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:TablePropertiesStatus", [](void* arg) {
        *static_cast<Status*>(arg) =
            Status::IOError("injected table properties failure");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &blob_size));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  const uint64_t expected = static_cast<uint64_t>(
      static_cast<double>(sst_size) * (static_cast<double>(physical_blob_size) /
                                       static_cast<double>(total_sst_size)));
  ASSERT_EQ(blob_size, expected);
}

TEST_F(DBBlobBasicTest,
       GetApproximateSizesClassifiesEachTablePropertiesReadOnce) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.skip_stats_update_on_db_open = true;
  Reopen(options);

  constexpr int kNumKeys = 100;
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), std::string(1000, 'v')));
  }
  ASSERT_OK(Flush());
  Reopen(options);

  int table_properties_reads = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:TablePropertiesStatus", [&](void* arg) {
        ++table_properties_reads;
        if (table_properties_reads == 1) {
          *static_cast<Status*>(arg) =
              Status::IOError("injected table properties failure");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string start = Key(0);
  const std::string middle = Key(kNumKeys / 2);
  const std::string limit = Key(kNumKeys);
  const Range ranges[] = {{start, middle}, {middle, limit}, {start, limit}};
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t sst_sizes[3] = {};
  SizeApproximationOptions sst_options;
  ASSERT_OK(db_->GetApproximateSizes(sst_options, db_->DefaultColumnFamily(),
                                     ranges, 3, sst_sizes));
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const double ratio = static_cast<double>(PhysicalBlobSize(metadata)) /
                       static_cast<double>(SstSize(metadata));
  uint64_t blob_sizes[3] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 3, blob_sizes));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(table_properties_reads, 1);
  for (int i = 0; i < 3; ++i) {
    ASSERT_EQ(blob_sizes[i],
              static_cast<uint64_t>(static_cast<double>(sst_sizes[i]) * ratio));
  }
  ASSERT_GT(blob_sizes[2], 0U);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesInflatesForGarbage) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  constexpr int kNumKeys = 200;
  constexpr int kNumOverwrittenKeys = kNumKeys / 2;
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), std::string(2000, 'a')));
  }
  ASSERT_OK(Flush());
  const std::string start = Key(0);
  const std::string limit = Key(kNumKeys);
  const Range range(start, limit);
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t clean_blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &clean_blob_size));
  ColumnFamilyMetaData clean_metadata;
  db_->GetColumnFamilyMetaData(&clean_metadata);
  const uint64_t clean_physical_blob_size = PhysicalBlobSize(clean_metadata);
  ASSERT_NEAR(static_cast<double>(clean_blob_size),
              static_cast<double>(clean_physical_blob_size),
              static_cast<double>(clean_physical_blob_size) * 0.05);

  for (int i = 0; i < kNumOverwrittenKeys; ++i) {
    ASSERT_OK(Put(Key(i), std::string(2000, 'b')));
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  uint64_t live_referenced_bytes = 0;
  for (const auto& property : properties) {
    ASSERT_TRUE(property.second->referenced_blob_bytes.has_value());
    live_referenced_bytes += *property.second->referenced_blob_bytes;
  }
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  uint64_t garbage_blob_bytes = 0;
  for (const BlobMetaData& blob : metadata.blob_files) {
    garbage_blob_bytes += blob.garbage_blob_bytes;
  }
  uint64_t expected_garbage_blob_bytes = 0;
  for (int i = 0; i < kNumOverwrittenKeys; ++i) {
    expected_garbage_blob_bytes +=
        2000 + BlobLogRecord::CalculateAdjustmentForRecordHeader(Key(i).size());
  }
  ASSERT_EQ(garbage_blob_bytes, expected_garbage_blob_bytes);

  uint64_t blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &blob_size));
  ASSERT_GT(blob_size, live_referenced_bytes);
  ASSERT_NEAR(static_cast<double>(blob_size),
              static_cast<double>(physical_blob_size),
              static_cast<double>(physical_blob_size) * 0.05);

  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Delete(Key(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  uint64_t all_garbage_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &all_garbage_size));
  ASSERT_EQ(all_garbage_size, 0U);
}

TEST_F(DBBlobBasicTest,
       GetApproximateSizesCapsOvercountedReferencesAtPhysicalBudget) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 512;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  constexpr int kKeysPerRange = 50;
  for (const char prefix : {'a', 'z'}) {
    for (int i = 0; i < kKeysPerRange; ++i) {
      ASSERT_OK(Put(std::string(1, prefix) + Key(i), std::string(2000, 'a')));
    }
  }
  ASSERT_OK(Flush());
  for (const char prefix : {'a', 'z'}) {
    for (int i = 0; i < kKeysPerRange - 5; ++i) {
      ASSERT_OK(Put(std::string(1, prefix) + Key(i), std::string(2000, 'b')));
    }
  }
  ASSERT_OK(Flush());
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));

  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:Start", [](void* arg) {
        auto* properties = static_cast<TableProperties*>(arg);
        ASSERT_TRUE(properties->referenced_blob_bytes.has_value());
        *properties->referenced_blob_bytes *= 100;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (const char prefix : {'a', 'z'}) {
    for (int i = 0; i < kKeysPerRange; ++i) {
      ASSERT_OK(Put(std::string(1, prefix) + Key(i), std::string(2000, 'c')));
    }
  }
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  uint64_t garbage_blob_bytes = 0;
  for (const BlobMetaData& blob : metadata.blob_files) {
    garbage_blob_bytes += blob.garbage_blob_bytes;
  }
  ASSERT_GT(physical_blob_size, 0U);
  ASSERT_GT(garbage_blob_bytes, 0U);
  ASSERT_EQ(FilesPerLevel(), "1,1");

  const std::string a_start = "a";
  const std::string a_limit = "b";
  const std::string z_start = "z";
  const std::string z_limit = "{";
  const Range ranges[] = {{a_start, a_limit}, {z_start, z_limit}};
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t sizes[2] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 2, sizes));
  EXPECT_LE(sizes[0], physical_blob_size);
  EXPECT_LE(sizes[1], physical_blob_size);
  EXPECT_LE(sizes[0] + sizes[1], physical_blob_size);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesDistributesZeroLiveBudgetBySstSize) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 512;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  BlockBasedTableOptions table_options;
  table_options.block_size = 256;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  constexpr int kKeysPerRange = 50;
  for (const char prefix : {'a', 'z'}) {
    for (int i = 0; i < kKeysPerRange; ++i) {
      ASSERT_OK(Put(std::string(1, prefix) + Key(i), std::string(2000, 'b')));
    }
  }
  ASSERT_OK(Flush());
  for (const char prefix : {'a', 'z'}) {
    for (int i = 0; i < kKeysPerRange; ++i) {
      ASSERT_OK(Put(std::string(1, prefix) + Key(i), std::string(48, 'i')));
    }
  }
  ASSERT_OK(Flush());

  // A fully garbage blob file is normally retired with its last linked SST.
  // Override the computed live budget to exercise the zero-live-byte fallback
  // while retaining real live SSTs and a physical blob file.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:LiveBlobBytes",
      [](void* arg) { *static_cast<uint64_t*>(arg) = 0; });
  int table_properties_reads = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:TablePropertiesStatus",
      [&](void*) { ++table_properties_reads; });
  SyncPoint::GetInstance()->EnableProcessing();

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  ASSERT_GT(physical_blob_size, 0U);
  ASSERT_NE(FilesPerLevel(), "");

  const std::string a_start = "a";
  const std::string a_limit = "b";
  const std::string z_start = "z";
  const std::string z_limit = "{";
  const Range ranges[] = {{a_start, a_limit}, {z_start, z_limit}};
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t sizes[2] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 2, sizes));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(table_properties_reads, 0);
  ASSERT_GT(sizes[0], 0U);
  ASSERT_GT(sizes[1], 0U);
  ASSERT_NEAR(static_cast<double>(sizes[0] + sizes[1]),
              static_cast<double>(physical_blob_size),
              static_cast<double>(physical_blob_size) * 0.15);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesSaturatesInvalidBlobGarbageTotals) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  ASSERT_OK(Put("key", std::string(2000, 'b')));
  ASSERT_OK(Flush());

  uint64_t observed_total_blob_bytes = 0;
  uint64_t observed_garbage_blob_bytes = 0;
  uint64_t observed_live_blob_bytes = std::numeric_limits<uint64_t>::max();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:BlobByteTotals", [&](void* arg) {
        auto* const totals = static_cast<std::pair<uint64_t*, uint64_t*>*>(arg);
        ASSERT_NE(totals, nullptr);
        observed_total_blob_bytes = *totals->first;
        ASSERT_LT(observed_total_blob_bytes,
                  std::numeric_limits<uint64_t>::max());
        *totals->second = observed_total_blob_bytes + 1;
        observed_garbage_blob_bytes = *totals->second;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetApproximateSizes:LiveBlobBytes", [&](void* arg) {
        observed_live_blob_bytes = *static_cast<uint64_t*>(arg);
      });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string start = "a";
  const std::string limit = "z";
  const Range range(start, limit);
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t blob_size = 0;
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     &range, 1, &blob_size));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GT(observed_total_blob_bytes, 0U);
  ASSERT_GT(observed_garbage_blob_bytes, observed_total_blob_bytes);
  ASSERT_EQ(observed_live_blob_bytes, 0U);
  ASSERT_GT(blob_size, 0U);
}

TEST_F(DBBlobBasicTest, GetApproximateSizesConservesMixedMetadataBudget) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 512;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  Reopen(options);

  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:SkipReferencedBlobBytes",
      [](void* arg) { *static_cast<bool*>(arg) = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("a" + Key(i), std::string(2000, 'a')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("m" + Key(i), std::string(48, 'm')));
  }
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("z" + Key(i), std::string(1000, 'z')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("z" + Key(i), std::string(1200, 'y')));
  }
  ASSERT_OK(Flush());

  const std::string a_start = "a";
  const std::string a_limit = "b";
  const std::string m_start = "m";
  const std::string m_limit = "n";
  const std::string z_start = "z";
  const std::string z_limit = "{";
  const Range ranges[] = {
      {a_start, a_limit}, {m_start, m_limit}, {z_start, z_limit}};
  SizeApproximationOptions blob_options;
  blob_options.include_files = false;
  blob_options.include_blob_files = true;
  blob_options.allow_expensive_query = true;
  uint64_t before[3] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 3, before));

  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  const uint64_t physical_blob_size = PhysicalBlobSize(metadata);
  const uint64_t before_total = before[0] + before[1] + before[2];
  ASSERT_NEAR(static_cast<double>(before_total),
              static_cast<double>(physical_blob_size),
              static_cast<double>(physical_blob_size) * 0.15);
  ASSERT_GT(before[1], 0U);

  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  uint64_t after[3] = {};
  ASSERT_OK(db_->GetApproximateSizes(blob_options, db_->DefaultColumnFamily(),
                                     ranges, 3, after));
  ColumnFamilyMetaData after_metadata;
  db_->GetColumnFamilyMetaData(&after_metadata);
  const uint64_t after_physical_blob_size = PhysicalBlobSize(after_metadata);
  const uint64_t after_total = after[0] + after[1] + after[2];
  ASSERT_NEAR(static_cast<double>(after_total),
              static_cast<double>(after_physical_blob_size),
              static_cast<double>(after_physical_blob_size) * 0.15);
  const uint64_t distribution_change =
      after[1] > before[1] ? after[1] - before[1] : before[1] - after[1];
  ASSERT_GT(distribution_change, physical_blob_size / 100);
}

TEST_F(DBBlobBasicTest,
       ExactReferenceBudgetCutsEachOutputWithoutSplittingEntities) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);

  const WideColumns columns{
      {"a", "value_a"}, {"b", "value_b"}, {"c", "value_c"}};
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             "key" + std::to_string(i), columns));
  }
  ASSERT_OK(Flush());
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  // Each entity fills the output, so the next key starts a new one.
  sync_point->SetCallBack("BlockBasedTableBuilder::BlobReferenceLimit",
                          [](void* arg) { *static_cast<uint64_t*>(arg) = 3; });
  sync_point->EnableProcessing();
  const Defer cleanup([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(BuildExactSstAtLevel1());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto& files = cfd->current()->storage_info()->LevelFiles(1);
  ASSERT_EQ(files.size(), 3U);
  for (const FileMetaData* file : files) {
    BlobReferenceMetadataDescriptor descriptor;
    ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
        file->blob_reference_descriptor, &descriptor));
    ASSERT_EQ(descriptor.reference_count, 3U);
    ASSERT_EQ(file->num_entries, 1U);
  }
  for (int i = 0; i < 3; ++i) {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             "key" + std::to_string(i), &result));
    ASSERT_EQ(result.columns(), columns);
  }
}
TEST_F(DBBlobBasicTest, ExactReferenceBudgetKeepsOneOversizedEntity) {
  // The limit is soft: one entity with more references than the limit stays
  // whole in one output.
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  const WideColumns columns{
      {"a", "value_a"}, {"b", "value_b"}, {"c", "value_c"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           columns));
  ASSERT_OK(Flush());
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("BlockBasedTableBuilder::BlobReferenceLimit",
                          [](void* arg) { *static_cast<uint64_t*>(arg) = 2; });
  sync_point->EnableProcessing();
  const Defer cleanup([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(BuildExactSstAtLevel1());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto& files = cfd->current()->storage_info()->LevelFiles(1);
  ASSERT_EQ(files.size(), 1U);
  BlobReferenceMetadataDescriptor descriptor;
  ASSERT_OK(BlobReferenceMetadataDescriptor::DecodeFrom(
      files.front()->blob_reference_descriptor, &descriptor));
  ASSERT_EQ(descriptor.reference_count, 3U);
  PinnableWideColumns result;
  ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "key",
                           &result));
  ASSERT_EQ(result.columns(), columns);
}

TEST_F(DBBlobBasicTest, CoarseIntraL0CompactionUsesAgeBasedBlobGc) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  // A bottommost compaction writes exact output. An exact L1 SST with the same
  // key makes the L0 to L0 compaction below not bottommost, so its output is
  // coarse.
  ASSERT_OK(Put("key", "low"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  // Background jobs can install a new Version. The test reads cfd->current()
  // without the DB mutex, so it waits until no background job runs before each
  // read.
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  // The blob file of the L0 SST is the newest one.
  const uint64_t original_blob = cfd->current()
                                     ->storage_info()
                                     ->GetBlobFiles()
                                     .back()
                                     ->GetBlobFileNumber();
  const FileMetaData* const sst =
      cfd->current()->storage_info()->LevelFiles(0).front();
  const std::string input = TableFileName(
      cfd->ioptions().cf_paths, sst->fd.GetNumber(), sst->fd.GetPathId());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {input}, 0));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  ASSERT_EQ(storage->LevelFiles(0).size(), 1U);
  ASSERT_TRUE(
      storage->LevelFiles(0).front()->blob_reference_descriptor.empty());
  ASSERT_GT(
      storage->LevelFiles(0).front()->oldest_coarse_indirect_origin_file_number,
      original_blob);
  ASSERT_TRUE(storage->GetBlobRelocationFiles().empty());
  ASSERT_EQ(Get("key"), "blob_value");
}

TEST_F(DBBlobBasicTest, RelocatingOldestRootPreservesUnlinkedIndirectOrigins) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  Reopen(options);

  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("old" + std::to_string(i), value));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(Put("new", value));
  ASSERT_OK(Flush());
  ColumnFamilyData* cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const auto& roots = cfd->current()->storage_info()->GetBlobFiles();
  ASSERT_EQ(roots.size(), 2U);
  const uint64_t oldest = roots.front()->GetBlobFileNumber();
  const uint64_t newer = roots.back()->GetBlobFileNumber();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("old" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Both generations now occur in one exact SST, but the legacy linkage
  // records only the oldest one. Relocating it must not drop the newer root.
  const VersionStorageInfo* storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobFileMetaData(newer), nullptr);
  ASSERT_TRUE(storage->GetBlobFileMetaData(newer)->GetLinkedSsts().empty());
  const auto census = GetCensusSnapshot(cfd);
  ASSERT_NE(census, nullptr);
  ASSERT_EQ(census->GetSstCount(oldest), 1U);
  ASSERT_EQ(census->GetSstCount(newer), 1U);
  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"disable_auto_compactions", "false"},
                             {"enable_blob_garbage_collection", "true"}}));
  // SetOptions installs a new Version; indirect blob GC is scheduled only after
  // the census has caught up with it and published its candidates.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  storage = cfd->current()->storage_info();
  ASSERT_NE(storage->GetBlobRelocationRouteTarget(oldest),
            kInvalidBlobFileNumber);
  ASSERT_EQ(storage->GetBlobFileMetaData(oldest), nullptr);
  ASSERT_NE(storage->GetBlobFileMetaData(newer), nullptr);
  ASSERT_EQ(Get("old3"), value);
  ASSERT_EQ(Get("new"), value);

  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = false;
  Reopen(options);
  ASSERT_EQ(Get("old3"), value);
  ASSERT_EQ(Get("new"), value);
}

TEST_F(DBBlobBasicTest, RelocationPropertiesIncludePhysicalOverheadAndGarbage) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = true;
  options.disable_auto_compactions = true;
  options.min_blob_size = 0;
  Reopen(options);
  const std::string value(4096, 'v');
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), value));
  }
  ASSERT_OK(Flush());
  ColumnFamilyData* const cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  const uint64_t origin = cfd->current()
                              ->storage_info()
                              ->GetBlobFiles()
                              .front()
                              ->GetBlobFileNumber();
  ASSERT_OK(Delete("key0"));
  ASSERT_OK(Delete("key1"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_RunIndirectBlobGCBatch(cfd, {origin}));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const uint64_t physical =
      cfd->current()->storage_info()->GetBlobRelocationRouteTarget(origin);
  ASSERT_NE(physical, kInvalidBlobFileNumber);
  auto relocation =
      cfd->current()->storage_info()->GetBlobRelocationFileMetaData(physical);
  ASSERT_NE(relocation, nullptr);
  ASSERT_EQ(cfd->current()->storage_info()->GetBlobStats().total_file_size,
            relocation->GetFileSize());
  ASSERT_OK(Delete("key2"));
  ASSERT_OK(Flush());
  ASSERT_OK(BuildExactSstAtLevel1());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  const VersionStorageInfo* const storage = cfd->current()->storage_info();
  const auto stats = storage->GetBlobStats();
  ASSERT_EQ(stats.total_file_size, relocation->GetFileSize());
  ASSERT_EQ(stats.total_garbage_size,
            value.size() + kSimpleGen2BlobTrailerSize);
  uint64_t table_bytes = 0;
  for (int level = 0; level < storage->num_levels(); ++level) {
    for (const FileMetaData* file : storage->LevelFiles(level)) {
      table_bytes += file->fd.GetFileSize();
    }
  }
  ASSERT_EQ(storage->EstimateLiveDataSize(),
            table_bytes + stats.total_file_size - stats.total_garbage_size);
  ASSERT_GT(stats.total_file_size - stats.total_garbage_size,
            value.size() + kSimpleGen2BlobTrailerSize);
  // Version-owned metadata must be released before its VersionSet is closed.
  relocation.reset();
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ColumnFamilyData* const reopened_cfd =
      dbfull()->GetVersionSet()->GetColumnFamilySet()->GetDefault();
  ASSERT_EQ(reopened_cfd->current()
                ->storage_info()
                ->GetBlobStats()
                .total_garbage_size,
            stats.total_garbage_size);
  ASSERT_EQ(Get("key3"), value);
}

namespace {

// The keys that "rocksdb.indirect-blob-gc-stats" reports from the census diff
// on. Later diffs add more keys, so the tests check that these keys exist, not
// that the map has exactly these keys.
constexpr const char* kCensusSignalKeys[] = {"census-state",
                                             "census-unready-micros",
                                             "census-consecutive-failures",
                                             "census-builds",
                                             "census-bytes",
                                             "route-count",
                                             "relocation-file-count",
                                             "relocation-file-bytes",
                                             "tracked-files",
                                             "garbage-bytes-collectable",
                                             "garbage-bytes-suppressed",
                                             "coarse-pinned-files",
                                             "coarse-pinned-bytes",
                                             "coarse-pinned-garbage-bytes",
                                             "relocation-garbage-bytes"};

// The census tests read the census LOG lines (INFO when a build is ready, WARN
// from DumpStats when the census stays unready). This logger keeps every line
// with its level, so a test can count the lines that contain a text.
class CensusSignalLog : public Logger {
 public:
  CensusSignalLog() : Logger(InfoLogLevel::DEBUG_LEVEL) {}

  using Logger::Logv;
  void Logv(const InfoLogLevel log_level, const char* format,
            va_list ap) override {
    char buffer[4096];
    vsnprintf(buffer, sizeof(buffer), format, ap);
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.emplace_back(log_level, buffer);
  }

  // Returns the lines at `log_level` that contain `text`.
  std::vector<std::string> Find(InfoLogLevel log_level,
                                const std::string& text) const {
    std::vector<std::string> found;
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& line : lines_) {
      if (line.first == log_level &&
          line.second.find(text) != std::string::npos) {
        found.push_back(line.second);
      }
    }
    return found;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::pair<InfoLogLevel, std::string>> lines_;
};

// The DB clock of the census tests: the real clock plus an offset that the
// test adds. A test moves DB time forward by minutes without a sleep, and
// timers and condition variables still work in real time.
class CensusSignalClock : public SystemClockWrapper {
 public:
  explicit CensusSignalClock(const std::shared_ptr<SystemClock>& target)
      : SystemClockWrapper(target) {}

  static const char* kClassName() { return "CensusSignalClock"; }
  const char* Name() const override { return kClassName(); }
  uint64_t NowMicros() override {
    return target_->NowMicros() + offset_micros_.load();
  }
  uint64_t NowNanos() override {
    return target_->NowNanos() + offset_micros_.load() * 1000;
  }
  void Advance(uint64_t micros) { offset_micros_.fetch_add(micros); }

 private:
  std::atomic<uint64_t> offset_micros_{0};
};

// The 10 minutes after which DumpStats warns about an unready census
// (kCensusUnreadyWarnMicros in DBImpl::DumpStats()).
constexpr uint64_t kCensusUnreadyWarnMicros = 10ULL * 60 * 1000 * 1000;
constexpr char kCensusReadyLine[] = "Blob reference census is ready at Version";
constexpr char kCensusUnreadyLine[] =
    "Blob reference census has been unready for";

// Options for the census tests: blob indirection with every value in a blob
// file, and no automatic compaction or blob GC, so the tests decide when the
// census changes.
Options CensusSignalOptions(Options options) {
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.enable_blob_garbage_collection = false;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  // The tests call DumpStats() directly, so the periodic dump does not add
  // lines.
  options.stats_dump_period_sec = 0;
  return options;
}

std::map<std::string, std::string> GetCensusSignals(DB* db) {
  std::map<std::string, std::string> stats;
  EXPECT_TRUE(db->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &stats));
  for (const char* key : kCensusSignalKeys) {
    EXPECT_EQ(stats.count(key), 1U) << key;
  }
  return stats;
}

// Returns the number of a numeric key of "rocksdb.indirect-blob-gc-stats".
uint64_t GetCensusSignal(DB* db, const std::string& key) {
  const std::map<std::string, std::string> stats = GetCensusSignals(db);
  const auto it = stats.find(key);
  EXPECT_NE(it, stats.end()) << key;
  return it == stats.end() ? 0 : std::stoull(it->second);
}

std::string GetCensusState(DB* db) {
  return GetCensusSignals(db)["census-state"];
}

uint64_t GetCensusUnreadyProperty(DB* db) {
  uint64_t value = 0;
  EXPECT_TRUE(db->GetIntProperty(
      DB::Properties::kBlobReferenceCensusUnreadyMicros, &value));
  return value;
}

// Reads the number that follows `prefix` in `line` (0 when it is not there).
uint64_t NumberAfter(const std::string& line, const std::string& prefix) {
  const size_t position = line.find(prefix);
  if (position == std::string::npos) {
    return 0;
  }
  return std::strtoull(line.c_str() + position + prefix.size(), nullptr, 10);
}

}  // namespace

TEST_F(DBBlobBasicTest, CloseWaitsForCensusCallbackCleanup) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  dbfull()->TEST_WaitForBlobReferenceCensus();

  std::mutex gate_mutex;
  std::condition_variable gate_cv;
  bool callback_entered = false;
  bool close_waiting = false;
  bool release_callback = false;
  std::atomic<bool> closed{false};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
    std::unique_lock<std::mutex> lock(gate_mutex);
    callback_entered = true;
    gate_cv.notify_all();
    gate_cv.wait(lock, [&] { return release_callback; });
  });
  sync_point->SetCallBack("DBImpl::~DBImpl:WaitJob", [&](void*) {
    std::lock_guard<std::mutex> lock(gate_mutex);
    close_waiting = true;
    gate_cv.notify_all();
  });
  sync_point->EnableProcessing();
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  ASSERT_OK(Put("key", "blob_value"));
  ASSERT_OK(Flush());
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    gate_cv.wait(lock, [&] { return callback_entered; });
  }
  port::Thread closer([&] {
    Close();
    closed.store(true);
  });
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    gate_cv.wait(lock, [&] { return close_waiting; });
    EXPECT_FALSE(closed.load());
    release_callback = true;
    gate_cv.notify_all();
  }
  closer.join();
  EXPECT_TRUE(closed.load());
}

TEST_F(DBBlobBasicTest, CensusSignalsStayOffWithoutBlobIndirection) {
  // A DB with blob files but without blob indirection has no census. Every
  // census signal must stay at its "off" value: census-state is "none", every
  // number is 0, the census LOG lines never appear, and rocksdb.blob-stats has
  // the base RocksDB text without a relocation file count.
  auto log = std::make_shared<CensusSignalLog>();
  auto clock = std::make_shared<CensusSignalClock>(env_->GetSystemClock());
  std::unique_ptr<Env> clock_env(new CompositeEnvWrapper(env_, clock));
  auto cleanup = Defer([this] { Close(); });
  Options options = CensusSignalOptions(GetDefaultOptions());
  options.enable_blob_indirection = false;
  options.env = clock_env.get();
  options.info_log = log;
  Reopen(options);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), std::string(1024, 'v')));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  const std::map<std::string, std::string> stats = GetCensusSignals(db_.get());
  for (const auto& entry : stats) {
    // corrupt-input-file-list is a list of file numbers, so it is empty (not
    // "0") when no file is corrupt.
    const char* const off_value = entry.first == "census-state" ? "none"
                                  : entry.first == "corrupt-input-file-list"
                                      ? ""
                                      : "0";
    EXPECT_EQ(entry.second, off_value) << entry.first;
  }
  ASSERT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);

  // Even after more than 10 minutes, DumpStats has no census to warn about.
  clock->Advance(kCensusUnreadyWarnMicros + 60ULL * 1000 * 1000);
  dbfull()->DumpStats();
  EXPECT_TRUE(log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine).empty());
  EXPECT_TRUE(log->Find(InfoLogLevel::INFO_LEVEL, kCensusReadyLine).empty());

  std::string blob_stats;
  ASSERT_TRUE(db_->GetProperty(DB::Properties::kBlobStats, &blob_stats));
  EXPECT_EQ(blob_stats.rfind("Number of blob files: 1\n", 0), 0U) << blob_stats;
  EXPECT_EQ(blob_stats.find("relocation files"), std::string::npos)
      << blob_stats;
}

TEST_F(DBBlobBasicTest, CensusSignalsTrackBuildAndGarbage) {
  // After a census build, the map reports a ready census with memory and
  // tracked files, and the LOG has the "ready" line. After deletes and a
  // compaction, the census publishes collectable garbage.
  auto log = std::make_shared<CensusSignalLog>();
  Options options = CensusSignalOptions(GetDefaultOptions());
  options.info_log = log;
  Reopen(options);
  // The census starts when the first flush writes the format fence.
  ASSERT_EQ(GetCensusState(db_.get()), "none");

  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), std::string(4096, 'v')));
  }
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-unready-micros"), 0U);
  EXPECT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 0U);
  EXPECT_GE(GetCensusSignal(db_.get(), "census-builds"), 1U);
  EXPECT_GT(GetCensusSignal(db_.get(), "census-bytes"), 0U);
  // Every value is still live, so no garbage is reported yet.
  EXPECT_EQ(GetCensusSignal(db_.get(), "garbage-bytes-collectable"), 0U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "route-count"), 0U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "relocation-file-count"), 0U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "relocation-file-bytes"), 0U);
  EXPECT_FALSE(log->Find(InfoLogLevel::INFO_LEVEL, kCensusReadyLine).empty());

  // Three of the four values become garbage in their blob file.
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Delete("key" + std::to_string(i)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  EXPECT_GT(GetCensusSignal(db_.get(), "tracked-files"), 0U);
  EXPECT_GE(GetCensusSignal(db_.get(), "garbage-bytes-collectable"),
            3U * 4096U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "garbage-bytes-suppressed"), 0U);
  ASSERT_EQ(Get("key3"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, CensusSignalsReportHeldBuild) {
  // While a census build is held, the census is "building": its unready time
  // grows, both unready signals agree, and change log entries add to
  // census-bytes. After 10 minutes DumpStats warns. When the build finishes,
  // the census is ready, the change log is freed, and the "ready" LOG line
  // reports how long the build took.
  auto log = std::make_shared<CensusSignalLog>();
  auto clock = std::make_shared<CensusSignalClock>(env_->GetSystemClock());
  std::unique_ptr<Env> clock_env(new CompositeEnvWrapper(env_, clock));
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  bool released = false;
  auto cleanup = Defer([&] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::CensusSignalsReleaseBuild");
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->LoadDependency({});
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  options.env = clock_env.get();
  options.info_log = log;
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  Close();

  // Hold the build that starts at open after its build cursor opened. The
  // build has started, so the census has an unready start time, and the cursor
  // keeps the change log entries of later installs.
  sync_point->LoadDependency(
      {{"DBImpl::BuildBlobReferenceCensus:NewBuildReady",
        "DBBlobBasicTest::CensusSignalsBuildHeld"},
       {"DBBlobBasicTest::CensusSignalsReleaseBuild",
        "DBImpl::BuildBlobReferenceCensus:NewBuildWait"}});
  sync_point->EnableProcessing();
  Reopen(options);
  TEST_SYNC_POINT("DBBlobBasicTest::CensusSignalsBuildHeld");
  ASSERT_EQ(GetCensusState(db_.get()), "building");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 0U);

  // The unready time is a duration. The int property and the map key read the
  // same value, so the property is between two reads of the key.
  clock->Advance(1000 * 1000);
  const uint64_t unready_before =
      GetCensusSignal(db_.get(), "census-unready-micros");
  const uint64_t unready_property = GetCensusUnreadyProperty(db_.get());
  const uint64_t unready_after =
      GetCensusSignal(db_.get(), "census-unready-micros");
  EXPECT_GE(unready_before, 1000U * 1000U);
  EXPECT_LE(unready_before, unready_property);
  EXPECT_LE(unready_property, unready_after);

  // Each flush installs a new Version while the build cursor holds the change
  // log, so the log grows and census-bytes goes up.
  uint64_t bytes = GetCensusSignal(db_.get(), "census-bytes");
  EXPECT_GT(bytes, 0U);
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Put("held" + std::to_string(i), std::string(4096, 'h')));
    ASSERT_OK(Flush());
    const uint64_t grown = GetCensusSignal(db_.get(), "census-bytes");
    EXPECT_GT(grown, bytes);
    bytes = grown;
  }
  ASSERT_EQ(GetCensusState(db_.get()), "building");

  // Below 10 minutes DumpStats does not warn. Above, it warns once per call.
  dbfull()->DumpStats();
  EXPECT_TRUE(log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine).empty());
  clock->Advance(kCensusUnreadyWarnMicros);
  dbfull()->DumpStats();
  const std::vector<std::string> warnings =
      log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine);
  ASSERT_EQ(warnings.size(), 1U);
  EXPECT_GT(NumberAfter(warnings[0], kCensusUnreadyLine),
            kCensusUnreadyWarnMicros / 1000000);
  EXPECT_NE(
      warnings[0].find("(state: building, failed builds in a row (max 6): 0)"),
      std::string::npos)
      << warnings[0];

  const size_t ready_lines_before =
      log->Find(InfoLogLevel::INFO_LEVEL, kCensusReadyLine).size();
  TEST_SYNC_POINT("DBBlobBasicTest::CensusSignalsReleaseBuild");
  released = true;
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-unready-micros"), 0U);
  EXPECT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);
  // The publish frees the change log entries that the build cursor held.
  EXPECT_LT(GetCensusSignal(db_.get(), "census-bytes"), bytes);
  const std::vector<std::string> ready_lines =
      log->Find(InfoLogLevel::INFO_LEVEL, kCensusReadyLine);
  ASSERT_GT(ready_lines.size(), ready_lines_before);
  // The held build took more than 10 minutes of DB time.
  EXPECT_GT(NumberAfter(ready_lines[ready_lines_before], " after "),
            kCensusUnreadyWarnMicros / 1000);
  // A ready census gives no more warnings.
  dbfull()->DumpStats();
  EXPECT_EQ(log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine).size(), 1U);
  ASSERT_EQ(Get("held1"), std::string(4096, 'h'));
}

TEST_F(DBBlobBasicTest, CensusSignalsReportFailedBuild) {
  // A census build that fails makes the census "failed" and counts the failure.
  // After 10 minutes DumpStats warns with the failed state. When the next build
  // succeeds, the census is ready, the failure count is 0, and census-builds
  // went up.
  auto log = std::make_shared<CensusSignalLog>();
  auto clock = std::make_shared<CensusSignalClock>(env_->GetSystemClock());
  std::unique_ptr<Env> clock_env(new CompositeEnvWrapper(env_, clock));
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::mutex mutex;
  std::condition_variable cv;
  int finished_jobs = 0;
  std::atomic<bool> inject_failure{true};
  auto cleanup = Defer([&] {
    Close();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  options.env = clock_env.get();
  options.info_log = log;
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  // A forced compaction writes an SST with exact reference metadata, which
  // the census build at open reads (a flush can write a coarse SST, which the
  // build does not read).
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
  dbfull()->TEST_WaitForBlobReferenceCensus();
  Close();

  sync_point->SetCallBack(
      "DBImpl::BuildBlobReferenceCensus:ReadFileStatus", [&](void* arg) {
        if (inject_failure.load()) {
          *static_cast<Status*>(arg) = Status::IOError("injected failure");
        }
      });
  // A long retry delay (one day) keeps the periodic retry from running a
  // second build while the test checks the failed state.
  sync_point->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:FailureRetryDelay", [](void* arg) {
        *static_cast<uint64_t*>(arg) = 24ULL * 3600 * 1000 * 1000;
      });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
    std::lock_guard<std::mutex> lock(mutex);
    ++finished_jobs;
    cv.notify_all();
  });
  sync_point->EnableProcessing();
  Reopen(options);
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return finished_jobs >= 1; }));
  }
  ASSERT_EQ(GetCensusState(db_.get()), "failed");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 1U);
  const uint64_t failed_builds = GetCensusSignal(db_.get(), "census-builds");
  EXPECT_GE(failed_builds, 1U);
  clock->Advance(1000 * 1000);
  EXPECT_GE(GetCensusSignal(db_.get(), "census-unready-micros"), 1000U * 1000U);
  EXPECT_GE(GetCensusUnreadyProperty(db_.get()), 1000U * 1000U);

  dbfull()->DumpStats();
  EXPECT_TRUE(log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine).empty());
  clock->Advance(kCensusUnreadyWarnMicros);
  dbfull()->DumpStats();
  const std::vector<std::string> warnings =
      log->Find(InfoLogLevel::WARN_LEVEL, kCensusUnreadyLine);
  ASSERT_EQ(warnings.size(), 1U);
  EXPECT_NE(
      warnings[0].find("(state: failed, failed builds in a row (max 6): 1)"),
      std::string::npos)
      << warnings[0];

  // Move past the retry delay. The wait moves the census to the run queue, and
  // the new build succeeds.
  inject_failure.store(false);
  clock->Advance(2 * 24ULL * 3600 * 1000 * 1000);
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 0U);
  EXPECT_GT(GetCensusSignal(db_.get(), "census-builds"), failed_builds);
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-unready-micros"), 0U);
  EXPECT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, CensusSignalsCountRelocationFilesAndRoutes) {
  // The relocation file and route keys of the map, and the relocation file
  // count in rocksdb.blob-stats, follow the relocation state of the current
  // Version. Without relocation files, rocksdb.blob-stats has the base RocksDB
  // text; with them, it adds "(+N relocation files)".
  Options options = CensusSignalOptions(GetDefaultOptions());
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  std::string blob_stats;
  ASSERT_TRUE(db_->GetProperty(DB::Properties::kBlobStats, &blob_stats));
  EXPECT_EQ(blob_stats.rfind("Number of blob files: 1\n", 0), 0U) << blob_stats;
  EXPECT_EQ(blob_stats.find("relocation files"), std::string::npos)
      << blob_stats;

  BlobPhysicalFile relocation_file;
  ASSERT_NO_FATAL_FAILURE(InstallOneRelocationFile(options, &relocation_file));
  EXPECT_EQ(GetCensusSignal(db_.get(), "relocation-file-count"), 1U);
  EXPECT_GT(GetCensusSignal(db_.get(), "relocation-file-bytes"), 0U);
  EXPECT_EQ(GetCensusSignal(db_.get(), "route-count"), 0U);
  blob_stats.clear();
  ASSERT_TRUE(db_->GetProperty(DB::Properties::kBlobStats, &blob_stats));
  const size_t relocation_files = dbfull()
                                      ->GetVersionSet()
                                      ->GetColumnFamilySet()
                                      ->GetDefault()
                                      ->current()
                                      ->storage_info()
                                      ->GetBlobRelocationFiles()
                                      .size();
  ASSERT_EQ(relocation_files, 1U);
  EXPECT_EQ(blob_stats.rfind("Number of blob files: 1 (+" +
                                 std::to_string(relocation_files) +
                                 " relocation files)\n",
                             0),
            0U)
      << blob_stats;

  // A route from an old file number (not a live file) to the relocation file.
  VersionSet* const version_set = dbfull()->GetVersionSet();
  dbfull()->TEST_LockMutex();
  const uint64_t routed_generation = version_set->NewFileNumber();
  dbfull()->TEST_UnlockMutex();
  VersionEdit route;
  route.SetColumnFamily(0);
  route.SetBlobRelocationRoute(BlobRelocationRoute(
      routed_generation, relocation_file.open_info.file_number));
  ASSERT_OK(ApplyVersionEdit(&route, /*new_descriptor_log=*/false));
  EXPECT_EQ(GetCensusSignal(db_.get(), "route-count"), 1U);
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, PauseBackgroundWorkWaitsForRunningCensusJob) {
  // The census job is background work: it reads SSTs, stores GC candidates in
  // the current Version and schedules compactions. So PauseBackgroundWork()
  // must wait for a running census job and return only after the job ends,
  // without a deadlock.
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::mutex mutex;
  std::condition_variable cv;
  bool pause_waiting = false;
  std::atomic<int> finished_jobs{0};
  bool released = false;
  std::unique_ptr<port::Thread> pauser;
  auto cleanup = Defer([&] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::PauseReleaseCensusJob");
    }
    if (pauser != nullptr) {
      pauser->join();
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->LoadDependency({});
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  Close();

  // Hold the census job that starts at open before it builds.
  sync_point->LoadDependency(
      {{"DBImpl::BGWorkBlobReferenceCensus:BeforeBuildReady",
        "DBBlobBasicTest::PauseCensusJobHeld"},
       {"DBBlobBasicTest::PauseReleaseCensusJob",
        "DBImpl::BGWorkBlobReferenceCensus:BeforeBuildWait"}});
  sync_point->SetCallBack("DBImpl::PauseBackgroundWork:Wait", [&](void*) {
    std::lock_guard<std::mutex> lock(mutex);
    pause_waiting = true;
    cv.notify_all();
  });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done",
                          [&](void*) { finished_jobs.fetch_add(1); });
  sync_point->EnableProcessing();
  Reopen(options);
  TEST_SYNC_POINT("DBBlobBasicTest::PauseCensusJobHeld");

  std::atomic<bool> pause_returned{false};
  Status pause_status;
  int finished_at_return = -1;
  pauser.reset(new port::Thread([&] {
    pause_status = dbfull()->PauseBackgroundWork();
    finished_at_return = finished_jobs.load();
    pause_returned.store(true);
  }));
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return pause_waiting; }));
  }
  // The census job is still held, so the pause still waits.
  EXPECT_FALSE(pause_returned.load());
  TEST_SYNC_POINT("DBBlobBasicTest::PauseReleaseCensusJob");
  released = true;
  pauser->join();
  pauser.reset();
  ASSERT_OK(pause_status);
  EXPECT_GE(finished_at_return, 1);
  ASSERT_OK(dbfull()->ContinueBackgroundWork());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, CloseFreesDeferredCensusCleanupBeforeVersionSet) {
  // DB close can write the MANIFEST after its first census cleanup release:
  // with optimize_manifest_for_recovery it writes WAL markers and rewrites the
  // MANIFEST, and such a write can add census state to the deferred census
  // cleanup. Close frees that state before it destroys the VersionSet, so
  // ~VersionSet() finds the list empty and frees nothing under the DB mutex.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  options.optimize_manifest_for_recovery = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "blob_a"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "blob_b"));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();

  std::atomic<int> left_at_destruction{0};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::~VersionSet:DeferredCensusCleanupLeft",
      [&](void*) { left_at_destruction.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Close();
  EXPECT_EQ(left_at_destruction.load(), 0);
}

TEST_F(DBBlobBasicTest, OptimizeManifestCloseWritesNextFileEditWithCensus) {
  // With optimize_manifest_for_recovery, a clean reopen should write nothing
  // to the MANIFEST. When the column family still has unflushed data at close,
  // close writes no WAL marker (a LogNumber or MinLogNumberToKeep edit). Close
  // writes one NextFileNumber edit instead, so that the next open does not
  // need to write it.
  // DBBasicTest.OptimizeManifestForRecoveryCloseKeepsNextFileCurrent checks
  // this for many option combinations without blob indirection. This test
  // takes only the combination where close writes the edit, and turns on blob
  // indirection, so that every close also tears down a blob reference census
  // in the ready state. Close cancels the census before it writes the
  // MANIFEST. That write installs a new Version and can replace census state.
  // Close frees the replaced state after the write (DBImpl::CloseHelper()).
  // The test checks that the census teardown adds no MANIFEST record, that
  // close still writes the edit, that close leaves no census state for
  // ~VersionSet() to free, and that the reopen writes nothing.
  std::atomic<int> records{0};
  std::atomic<int> open_next_file_edits{0};
  std::atomic<int> left_at_destruction{0};
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("VersionSet::ProcessManifestWrites:AddRecord",
                          [&](void*) { records.fetch_add(1); });
  sync_point->SetCallBack("DBImpl::MaybeUpdateNextFileNumber:EmitEdit",
                          [&](void*) { open_next_file_edits.fetch_add(1); });
  sync_point->SetCallBack("VersionSet::~VersionSet:DeferredCensusCleanupLeft",
                          [&](void*) { left_at_destruction.fetch_add(1); });
  auto cleanup = Defer([sync_point] {
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  // Async WAL precreation creates one more WAL after each open and after each
  // memtable switch. Its number is taken from the file number counter when
  // the precreation is scheduled, right after the live WAL got its number.
  // Close compares the larger of the two numbers with the NextFileNumber in
  // the MANIFEST (DBImpl::MaybeWriteWalMarkersToManifestOnClose()). So close
  // writes the edit in the same rounds, and the expected counts are the same
  // with precreation off and on.
  for (bool precreate : {false, true}) {
    SCOPED_TRACE("async_wal_precreate=" + std::to_string(precreate));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.optimize_manifest_for_recovery = true;
    // The close-time edit needs a MANIFEST file that is open for appending.
    // With reuse_manifest_on_open, a reopen keeps the MANIFEST file open even
    // when it writes nothing.
    options.reuse_manifest_on_open = true;
    // Without avoid_flush_during_recovery, every reopen flushes and writes the
    // MANIFEST, so close would not write the edit.
    options.avoid_flush_during_recovery = true;
    options.async_wal_precreate = precreate;
    // WAL recycling turns off async WAL precreation.
    options.recycle_log_file_num = 0;
    // A compaction would add MANIFEST records at close.
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", "v"));
    ASSERT_OK(Flush());
    // The flush writes the value to a blob file, so the column family has the
    // blob indirection format and the census builds for it.
    uint64_t blob_files = 0;
    ASSERT_TRUE(
        db_->GetIntProperty(DB::Properties::kNumBlobFiles, &blob_files));
    ASSERT_GT(blob_files, 0);
    // This value stays in the memtable and the WAL, so the column family is
    // not empty at close.
    ASSERT_OK(Put("k2", "v2"));
    // Round 0 checks the first close after the flush. Rounds 1 to 3 check that
    // the edit repeats on each later close.
    for (int round = 0; round < 4; ++round) {
      SCOPED_TRACE("round=" + std::to_string(round));
      dbfull()->TEST_WaitForBlobReferenceCensus();
      ASSERT_EQ(GetCensusState(db_.get()), "ready");
      sync_point->EnableProcessing();
      records = 0;
      left_at_destruction = 0;
      Close();
      const int close_records = records.load();
      const int close_left = left_at_destruction.load();
      records = 0;
      open_next_file_edits = 0;
      Reopen(options);
      const int reopen_records = records.load();
      sync_point->DisableProcessing();
      // The flush wrote the MANIFEST after the current WAL (and, with
      // precreation on, the precreated WAL) got its number, so the first close
      // has nothing to write. A reopen writes nothing, so each later close
      // follows an open whose WAL number is larger than the NextFileNumber in
      // the MANIFEST. That close writes exactly one record: the NextFileNumber
      // edit.
      ASSERT_EQ(round > 0 ? 1 : 0, close_records);
      ASSERT_EQ(0, close_left);
      ASSERT_EQ(0, reopen_records);
      ASSERT_EQ(0, open_next_file_edits.load());
      ASSERT_EQ("v", Get("k"));
      ASSERT_EQ("v2", Get("k2"));
    }
    Close();
  }
}

TEST_F(DBBlobBasicTest, DropColumnFamilyWhileCensusBuildWaitsBetweenSlices) {
  // A census build runs in slices. Between two slices the census keeps a build
  // context, and the context holds a reference to the Version where the scan
  // started. Releasing that Version takes the DB mutex. A column family drop
  // cancels the census under the DB mutex, so it must free the canceled build
  // context only after it releases the DB mutex. Otherwise the drop locks the
  // DB mutex that it already holds and never returns.
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::mutex mutex;
  std::condition_variable cv;
  int started_jobs = 0;
  int finished_jobs = 0;
  bool pause_waiting = false;
  std::atomic<int> read_ssts{0};
  bool paused = false;
  auto cleanup = Defer([&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      pause_waiting = true;
      cv.notify_all();
    }
    if (paused) {
      EXPECT_OK(dbfull()->ContinueBackgroundWork());
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  // Small output files, so the compaction below writes many SSTs.
  options.target_file_size_base = 1024;
  CreateAndReopenWithCF({"pikachu"}, options);
  // The census build reads the SSTs that have exact reference metadata, which
  // compaction outputs have. A slice visits at most 16 SSTs
  // (kMaxFilesPerSlice in DBImpl::BuildBlobReferenceCensus()), so at least 64
  // SSTs need at least 4 slices.
  for (int i = 0; i < 16000; ++i) {
    char key[16];
    snprintf(key, sizeof(key), "key%06d", i);
    ASSERT_OK(Put(1, key, std::string(100, 'v')));
    if (i % 4000 == 3999) {
      ASSERT_OK(Flush(1));
    }
  }
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));
  const int num_ssts = NumTableFilesAtLevel(1, 1);
  ASSERT_GE(num_ssts, 64);

  sync_point->SetCallBack("DBImpl::BuildBlobReferenceCensus:ReadSst",
                          [&](void*) { read_ssts.fetch_add(1); });
  // The third census job waits until PauseBackgroundWork() has set the pause.
  // Then it runs one slice and cannot schedule the next one. If the pause is
  // set before job 2 schedules job 3, no third job starts, and the pause waits
  // only for job 2. In both cases the build stops between slices, which the
  // read count below checks.
  sync_point->SetCallBack(
      "DBImpl::BGWorkBlobReferenceCensus:Start", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        if (++started_jobs == 3) {
          EXPECT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                                  [&] { return pause_waiting; }));
        }
      });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
    std::lock_guard<std::mutex> lock(mutex);
    ++finished_jobs;
    cv.notify_all();
  });
  sync_point->SetCallBack("DBImpl::PauseBackgroundWork:Wait", [&](void*) {
    std::lock_guard<std::mutex> lock(mutex);
    pause_waiting = true;
    cv.notify_all();
  });
  sync_point->EnableProcessing();
  // The reopen starts a new census build for "pikachu".
  ReopenWithColumnFamilies({"default", "pikachu"}, options);
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return finished_jobs >= 2; }));
  }
  ASSERT_OK(dbfull()->PauseBackgroundWork());
  paused = true;
  // The build has read some SSTs but not all, so it waits between slices.
  ASSERT_GT(read_ssts.load(), 0);
  ASSERT_LT(read_ssts.load(), num_ssts);

  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  paused = false;
  ASSERT_OK(dbfull()->ContinueBackgroundWork());
}

TEST_F(DBBlobBasicTest, ContinueBackgroundWorkSchedulesPausedCensusJob) {
  // While background work is paused, a Version install that leaves the census
  // behind does not start the census job. ContinueBackgroundWork() schedules
  // the job again by itself, and the census becomes ready.
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::mutex mutex;
  std::condition_variable cv;
  int started_jobs = 0;
  int finished_jobs = 0;
  bool paused = false;
  auto cleanup = Defer([&] {
    if (paused) {
      EXPECT_OK(dbfull()->ContinueBackgroundWork());
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");

  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Start",
                          [&](void*) {
                            std::lock_guard<std::mutex> lock(mutex);
                            ++started_jobs;
                          });
  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Done", [&](void*) {
    std::lock_guard<std::mutex> lock(mutex);
    ++finished_jobs;
    cv.notify_all();
  });
  sync_point->EnableProcessing();
  ASSERT_OK(dbfull()->PauseBackgroundWork());
  paused = true;
  // A flush or compaction cannot run while paused, so install a new Version
  // directly. The census must catch up with it in its job.
  VersionEdit edit;
  edit.SetColumnFamily(0);
  ASSERT_OK(ApplyVersionEdit(&edit, /*new_descriptor_log=*/false));
  ASSERT_EQ(GetCensusState(db_.get()), "building");
  {
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(started_jobs, 0);
  }

  // Do not call TEST_WaitForBlobReferenceCensus() before the job ends: it
  // schedules the job itself. Wait for the job that ContinueBackgroundWork()
  // schedules.
  paused = false;
  ASSERT_OK(dbfull()->ContinueBackgroundWork());
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, kCensusTestWaitTimeout,
                            [&] { return finished_jobs >= 1; }));
    EXPECT_GE(started_jobs, 1);
  }
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, PausedCensusJobDoesNotStartWhenRequested) {
  // While background work is paused, a request to schedule the census job
  // (what a Version install makes) keeps the column family in the queue and
  // does not start the job. After ContinueBackgroundWork() the census becomes
  // ready.
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::atomic<int> started_jobs{0};
  bool paused = false;
  auto cleanup = Defer([&] {
    if (paused) {
      EXPECT_OK(dbfull()->ContinueBackgroundWork());
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  Reopen(options);
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  ASSERT_OK(Flush());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");

  sync_point->SetCallBack("DBImpl::BGWorkBlobReferenceCensus:Start",
                          [&](void*) { started_jobs.fetch_add(1); });
  sync_point->EnableProcessing();
  ASSERT_OK(dbfull()->PauseBackgroundWork());
  paused = true;
  VersionEdit edit;
  edit.SetColumnFamily(0);
  ASSERT_OK(ApplyVersionEdit(&edit, /*new_descriptor_log=*/false));
  ASSERT_EQ(GetCensusState(db_.get()), "building");
  // The test wait asks to schedule the census job of every column family and
  // then waits for a scheduled job. While paused, no job is scheduled, so the
  // wait returns at once and the census stays behind.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  EXPECT_EQ(started_jobs.load(), 0);
  ASSERT_EQ(GetCensusState(db_.get()), "building");

  paused = false;
  ASSERT_OK(dbfull()->ContinueBackgroundWork());
  dbfull()->TEST_WaitForBlobReferenceCensus();
  EXPECT_GE(started_jobs.load(), 1);
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, CensusBuildsAndInstallsWhenCacheIsFull) {
  // A block cache of capacity 1 with strict_capacity_limit rejects every
  // charge: the SST reference metadata, the census worker and build state,
  // the summaries that the census build and a compaction read, and the change
  // log entries of the installs. Flush, compaction and the census build still
  // succeed, with that memory uncharged. The census becomes ready, a
  // compaction installs by delta (no rebuild), no background error is set,
  // and census-uncharged-builds and census-uncharged-charges count the
  // failures. The second round disables the kBlobReferenceCensus charge: then
  // only the summary reads of the census build are charged (to
  // kBlobReferenceMetadataBuildingBuffer), and the build still counts them.
  for (const bool census_charged : {true, false}) {
    SCOPED_TRACE(census_charged);
    LRUCacheOptions cache_options;
    cache_options.capacity = 1;
    cache_options.num_shard_bits = 0;
    cache_options.strict_capacity_limit = true;
    BlockBasedTableOptions table_options;
    table_options.block_cache = NewLRUCache(cache_options);
    if (!census_charged) {
      table_options.cache_usage_options
          .options_overrides[CacheEntryRole::kBlobReferenceCensus] = {
          CacheEntryRoleOptions::Decision::kDisabled};
    }
    Options options = GetDefaultOptions();
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options.create_if_missing = true;
    options.enable_blob_files = true;
    options.enable_blob_indirection = true;
    options.min_blob_size = 0;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    // Force the debug self-check after every publish. Its full census copy
    // keeps a strict charge, so with this cache it skips the comparison.
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    sync_point->SetCallBack("DBImpl::CheckBlobReferenceCensus:Force",
                            [](void* arg) { *static_cast<bool*>(arg) = true; });
    // A flush writes coarse metadata, which has no summary for the census
    // build to read. The FlushJob test hook makes each flush write exact
    // metadata, so the census build reads two summaries.
    sync_point->SetCallBack("FlushJob::WriteLevel0Table:TableBuilderOptions",
                            [](void* arg) {
                              static_cast<TableBuilderOptions*>(arg)
                                  ->collect_blob_reference_metadata = true;
                            });
    sync_point->EnableProcessing();
    auto cleanup = Defer([sync_point] {
      sync_point->DisableProcessing();
      sync_point->ClearAllCallBacks();
    });

    for (int file = 0; file < 2; ++file) {
      ASSERT_OK(Put("key" + std::to_string(file), "blob_value"));
      ASSERT_OK(Flush());
    }
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_EQ(GetCensusState(db_.get()), "ready");
    ASSERT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 0U);
    const uint64_t builds = GetCensusSignal(db_.get(), "census-builds");
    ASSERT_GE(GetCensusSignal(db_.get(), "census-uncharged-builds"), 1U);
    const uint64_t uncharged_charges =
        GetCensusSignal(db_.get(), "census-uncharged-charges");
    ASSERT_GE(uncharged_charges, 1U);

    // The compaction reads its input summaries uncharged, and its install
    // prepares an uncharged change log entry, so the census follows it by
    // delta. That change log charge comes after the census is ready, so only
    // census-uncharged-charges shows it.
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    dbfull()->TEST_WaitForBlobReferenceCensus();
    ASSERT_EQ(GetCensusState(db_.get()), "ready");
    ASSERT_EQ(GetCensusSignal(db_.get(), "census-builds"), builds);
    ASSERT_EQ(GetCensusSignal(db_.get(), "census-consecutive-failures"), 0U);
    if (census_charged) {
      ASSERT_GT(GetCensusSignal(db_.get(), "census-uncharged-charges"),
                uncharged_charges);
    }
    ASSERT_OK(dbfull()->TEST_GetBGError());

    // A read that tries to add a block to this full cache fails, so read
    // without filling the cache.
    ReadOptions read_options;
    read_options.fill_cache = false;
    std::string value;
    ASSERT_OK(db_->Get(read_options, "key1", &value));
    ASSERT_EQ(value, "blob_value");
  }
}

TEST_F(DBBlobBasicTest, CensusUnreadyTimeStartsWhenCensusIsCreated) {
  // A Version install that adds the format fence creates the census of the
  // column family before it writes the MANIFEST. When that MANIFEST write
  // fails, no census install follows, and the census job is not scheduled.
  // The census then exists without a build. While the column family has no
  // per-CF fence, the census job does not build it, so it reports
  // census-state "none" and an unready time of 0. Once a later flush sets the
  // fence, the census is unready, and its unready time counts from the install
  // that set the fence. So census-unready-micros and the int property do not
  // include the time before the fence.
  auto clock = std::make_shared<CensusSignalClock>(env_->GetSystemClock());
  std::unique_ptr<Env> clock_env(new CompositeEnvWrapper(env_, clock));
  SyncPoint* const sync_point = SyncPoint::GetInstance();
  std::atomic<bool> fail_manifest{false};
  bool released = false;
  auto cleanup = Defer([&] {
    if (!released) {
      TEST_SYNC_POINT("DBBlobBasicTest::CensusCreatedReleaseJob");
    }
    Close();
    sync_point->DisableProcessing();
    sync_point->LoadDependency({});
    sync_point->ClearAllCallBacks();
  });
  Options options = CensusSignalOptions(GetDefaultOptions());
  options.env = clock_env.get();
  options.create_if_missing = true;
  // The test resumes by hand, so an automatic resume cannot install a Version
  // (and start the unready time) before the checks.
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  ASSERT_EQ(GetCensusState(db_.get()), "none");

  // If a census job starts, hold it before it starts the build (before
  // BeginBuild()), so only the census creation can set the unready time.
  sync_point->LoadDependency(
      {{"DBBlobBasicTest::CensusCreatedReleaseJob",
        "DBImpl::BGWorkBlobReferenceCensus:BeforeBuildWait"}});
  sync_point->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (fail_manifest.load()) {
          // A retryable error lets Resume() recover the DB below.
          IOStatus error = IOStatus::IOError("injected failure");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  sync_point->EnableProcessing();
  // The first flush writes the format fence. Its MANIFEST write fails.
  ASSERT_OK(Put("key", std::string(4096, 'v')));
  fail_manifest.store(true);
  ASSERT_NOK(Flush());
  fail_manifest.store(false);
  ASSERT_EQ(GetCensusState(db_.get()), "none");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-unready-micros"), 0U);
  EXPECT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);
  clock->Advance(1000 * 1000);

  // This flush sets the fence. The census job is held before its build.
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(Flush());
  ASSERT_EQ(GetCensusState(db_.get()), "building");
  EXPECT_LT(GetCensusSignal(db_.get(), "census-unready-micros"), 1000U * 1000U);
  EXPECT_LT(GetCensusUnreadyProperty(db_.get()), 1000U * 1000U);

  TEST_SYNC_POINT("DBBlobBasicTest::CensusCreatedReleaseJob");
  released = true;
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_EQ(GetCensusState(db_.get()), "ready");
  EXPECT_EQ(GetCensusSignal(db_.get(), "census-unready-micros"), 0U);
  EXPECT_EQ(GetCensusUnreadyProperty(db_.get()), 0U);
  ASSERT_EQ(Get("key"), std::string(4096, 'v'));
}

TEST_F(DBBlobBasicTest, EveryPropertyHasAStringForm) {
  // DB::GetProperty() asserts that each property has a string, int or DBImpl
  // string handler, and db_stress reads every property with it. A property
  // with only a map handler would crash a debug build there.
  for (const auto& [name, info] : InternalStats::ppt_name_to_info) {
    SCOPED_TRACE(name);
    EXPECT_TRUE(info.handle_string != nullptr || info.handle_int != nullptr ||
                info.handle_string_dbimpl != nullptr);
  }
  // The blob indirection properties work in every form that they support,
  // with the feature off and on.
  for (const bool indirection : {false, true}) {
    SCOPED_TRACE(indirection ? "indirection on" : "indirection off");
    Options options = CurrentOptions();
    options.enable_blob_files = true;
    options.enable_blob_indirection = indirection;
    options.min_blob_size = 0;
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", std::string(4096, 'v')));
    ASSERT_OK(Flush());
    dbfull()->TEST_WaitForBlobReferenceCensus();

    std::string value;
    std::map<std::string, std::string> map_value;
    ASSERT_TRUE(db_->GetProperty(DB::Properties::kIndirectBlobGcStats, &value));
    ASSERT_TRUE(
        db_->GetMapProperty(DB::Properties::kIndirectBlobGcStats, &map_value));
    EXPECT_EQ(map_value["census-state"], indirection ? "ready" : "none");
    // The string form has one "key=value" line per map key.
    std::string expected;
    for (const auto& [key, key_value] : map_value) {
      expected.append(key).append("=").append(key_value).append("\n");
    }
    EXPECT_EQ(value, expected);

    for (const std::string& name :
         {DB::Properties::kBlobIndirectionFormatVersion,
          DB::Properties::kBlobReferenceCensusUnreadyMicros}) {
      SCOPED_TRACE(name);
      uint64_t int_value = 0;
      ASSERT_TRUE(db_->GetProperty(name, &value));
      ASSERT_TRUE(db_->GetIntProperty(name, &int_value));
      EXPECT_EQ(value, std::to_string(int_value));
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
