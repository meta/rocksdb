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
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <limits>
#include <mutex>
#include <set>
#include <thread>

#include "db/blob/blob_index.h"
#include "db/db_impl/db_impl_secondary.h"
#include "db/db_test_util.h"
#include "db/db_with_timestamp_test_util.h"
#include "db/log_reader.h"
#include "db/manifest_ops.h"
#include "db/version_edit.h"
#include "db/wide/wide_column_test_util.h"
#include "db/write_batch_internal.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
#include "file/sequence_file_reader.h"
#include "port/stack_trace.h"
#include "rocksdb/convenience.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/defer.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators/string_append/stringappend2.h"

namespace ROCKSDB_NAMESPACE {
class DBSecondaryTestBase : public DBBasicTestWithTimestampBase {
 public:
  explicit DBSecondaryTestBase(const std::string& dbname)
      : DBBasicTestWithTimestampBase(dbname),
        secondary_path_(),
        handles_secondary_(),
        db_secondary_(nullptr) {
    secondary_path_ =
        test::PerThreadDBPath(env_, "/db_secondary_test_secondary");
  }

  ~DBSecondaryTestBase() override {
    CloseSecondary();
    if (getenv("KEEP_DB") != nullptr) {  // NOLINT(concurrency-mt-unsafe)
      fprintf(stdout, "Secondary DB is still at %s\n", secondary_path_.c_str());
    } else {
      Options options;
      options.env = env_;
      EXPECT_OK(DestroyDB(secondary_path_, options));
    }
  }

 protected:
  Status ReopenAsSecondary(const Options& options) {
    return DB::OpenAsSecondary(options, dbname_, secondary_path_, &db_);
  }

  void OpenSecondary(const Options& options);

  Status TryOpenSecondary(const Options& options);

  void OpenSecondaryWithColumnFamilies(
      const std::vector<std::string>& column_families, const Options& options);

  void CloseSecondary() {
    for (auto h : handles_secondary_) {
      ASSERT_OK(db_secondary_->DestroyColumnFamilyHandle(h));
    }
    handles_secondary_.clear();
    db_secondary_.reset();
  }

  // Reopens the primary with `options`, opens a secondary on
  // `secondary_options` and catches it up after writing "foo"="v1" to the
  // primary's WAL without flushing, so that the value is readable only from the
  // secondary's WAL-replayed active memtable. An earlier flush makes the column
  // family's log number equal the WAL that the secondary then replays, which is
  // the boundary case for deciding whether that WAL has been flushed.
  void OpenSecondaryOnWalOnlyPut(const Options& options,
                                 const Options& secondary_options) {
    Reopen(options);
    ASSERT_OK(Put("seed", "s"));
    ASSERT_OK(Flush());

    OpenSecondary(secondary_options);
    ASSERT_OK(Put("foo", "v1"));
    ASSERT_OK(db_->FlushWAL(/*sync=*/true));
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    VerifySecondaryValue("foo", "v1");
  }

  // Destroys the primary and recreates it as a TransactionDB, so that its WAL
  // carries 2PC markers. `db_` takes ownership; `*txn_db` is a borrowed view of
  // it for the transaction API. Call under ASSERT_NO_FATAL_FAILURE: on a failed
  // open `*txn_db` is left null.
  void RecreatePrimaryAsTransactionDB(const Options& options,
                                      TransactionDB** txn_db) {
    Close();
    Destroy(options, true);
    *txn_db = nullptr;
    TransactionDBOptions txn_db_opts;
    ASSERT_OK(TransactionDB::Open(options, txn_db_opts, dbname_, txn_db));
    ASSERT_NE(nullptr, *txn_db);
    db_.reset(*txn_db);
  }

  // Opens a secondary that can replay the primary's 2PC markers.
  // OpenAsSecondary() does not force allow_2pc the way TransactionDB::Open()
  // does for the primary, and without it MarkBeginPrepare() rejects the
  // prepared section with NotSupported.
  void OpenSecondaryFor2PC(const Options& options) {
    Options secondary_options = options;
    secondary_options.max_open_files = -1;
    secondary_options.allow_2pc = true;
    OpenSecondary(secondary_options);
  }

  // Prepares a transaction named `name` on the primary and catches the
  // secondary up to it, so that `*txn` awaits resolution and the secondary
  // holds its prepared batch as a recovered transaction. Call under
  // ASSERT_NO_FATAL_FAILURE.
  void PrepareTransactionAndCatchUp(TransactionDB* txn_db,
                                    const std::string& name,
                                    const std::string& key,
                                    const std::string& value,
                                    std::unique_ptr<Transaction>* txn) {
    txn->reset(txn_db->BeginTransaction(WriteOptions(), TransactionOptions()));
    ASSERT_NE(nullptr, txn->get());
    ASSERT_OK((*txn)->SetName(name));
    ASSERT_OK((*txn)->Put(key, value));
    ASSERT_OK((*txn)->Prepare());
    ASSERT_OK(db_->FlushWAL(/*sync=*/true));
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    ASSERT_NE(nullptr, db_secondary_full()->GetRecoveredTransaction(name));
  }

  // Commits `*txn` on the primary and flushes, then purges the WAL holding its
  // commit marker, so that no later round can replay that marker. Reports the
  // purged WAL's log number in `*commit_log_number`. Call under
  // ASSERT_NO_FATAL_FAILURE.
  void CommitAndPurgeMarkerWal(TransactionDB* txn_db,
                               std::unique_ptr<Transaction>* txn,
                               uint64_t* commit_log_number) {
    DBImpl* primary = static_cast_with_check<DBImpl>(txn_db->GetRootDB());
    ASSERT_OK((*txn)->Commit());
    txn->reset();
    *commit_log_number = primary->TEST_GetCurrentLogNumber();
    ASSERT_OK(db_->Flush(FlushOptions()));
    ASSERT_OK(db_->Put(WriteOptions(), "spacer", "s"));
    ASSERT_OK(db_->Flush(FlushOptions()));
    primary->TEST_DeleteObsoleteFiles();
    ASSERT_OK(primary->TEST_WaitForPurge());
    ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, *commit_log_number))
                    .IsNotFound());
  }

  // Checks that the secondary reads `expected` for `key` through both Get() and
  // an iterator. The two paths order the active memtable against the file set
  // differently, so they can disagree on a stale memtable entry.
  void VerifySecondaryValue(const std::string& key,
                            const std::string& expected) {
    VerifySecondaryValue(db_secondary_->DefaultColumnFamily(), key, expected);
  }

  void VerifySecondaryValue(ColumnFamilyHandle* cfh, const std::string& key,
                            const std::string& expected) {
    SCOPED_TRACE("key=" + key);
    ReadOptions ropts;
    std::string value;
    ASSERT_OK(db_secondary_->Get(ropts, cfh, key, &value));
    ASSERT_EQ(expected, value);
    std::unique_ptr<Iterator> iter(db_secondary_->NewIterator(ropts, cfh));
    iter->Seek(key);
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(key, iter->key().ToString());
    ASSERT_EQ(expected, iter->value().ToString());
  }

  void VerifySecondaryBatchValue(ColumnFamilyHandle* cfh,
                                 const std::string& key,
                                 const std::string& expected) {
    std::vector<Iterator*> iterators;
    ASSERT_OK(db_secondary_->NewIterators(ReadOptions(), {cfh}, &iterators));
    ASSERT_EQ(1U, iterators.size());
    std::unique_ptr<Iterator> iterator(iterators[0]);
    iterator->Seek(key);
    ASSERT_OK(iterator->status());
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(expected, iterator->value());
  }

  // Returns the path of the primary's newest table file for `cf_name`.
  std::string GetNewestTableFilePath(const std::string& cf_name) {
    std::vector<LiveFileMetaData> live_files;
    db_->GetLiveFilesMetaData(&live_files);
    std::string path;
    uint64_t newest_file_number = 0;
    for (const auto& md : live_files) {
      if (md.column_family_name == cf_name &&
          md.file_number > newest_file_number) {
        newest_file_number = md.file_number;
        path = md.directory + "/" + md.relative_filename;
      }
    }
    EXPECT_FALSE(path.empty());
    return path;
  }

  struct ManifestRecord {
    // The offset in the file where the record ends.
    uint64_t end_offset;
    VersionEdit edit;
  };

  // Returns the records of the primary's current MANIFEST.
  std::vector<ManifestRecord> ReadPrimaryManifestRecords() {
    std::string manifest_path;
    uint64_t manifest_number = 0;
    EXPECT_OK(GetCurrentManifestPath(dbname_, env_->GetFileSystem().get(),
                                     /*is_retry=*/false, &manifest_path,
                                     &manifest_number));
    std::unique_ptr<SequentialFileReader> file_reader;
    EXPECT_OK(SequentialFileReader::Create(
        env_->GetFileSystem(), manifest_path, FileOptions(), &file_reader,
        /*dbg=*/nullptr, /*rate_limiter=*/nullptr));
    log::Reader reader(/*info_log=*/nullptr, std::move(file_reader),
                       /*reporter=*/nullptr, /*checksum=*/true,
                       /*log_num=*/0);
    std::vector<ManifestRecord> records;
    Slice record;
    std::string scratch;
    while (reader.ReadRecord(&record, &scratch)) {
      VersionEdit edit;
      EXPECT_OK(edit.DecodeFrom(record));
      records.push_back({reader.LastRecordEnd(), std::move(edit)});
    }
    return records;
  }

  // Returns the value of `rocksdb.secondary-has-missing-files` for `db`.
  static uint64_t GetSecondaryHasMissingFiles(DB* db) {
    uint64_t value = 0;
    EXPECT_TRUE(
        db->GetIntProperty(DB::Properties::kSecondaryHasMissingFiles, &value));
    return value;
  }

  // Moves `path` aside so that opening it fails, and returns where it went.
  // Every DB holding the file open must be closed first, because not every
  // platform allows renaming an open file. The caller must move it back before
  // the fixture is destroyed - DestroyDB() does not recognize the new name, so
  // it would otherwise be left behind for the next test sharing `dbname_` - and
  // must do so with a Defer, since a failing assertion leaves the test body
  // early.
  std::string MoveFileAside(const std::string& path) {
    const std::string aside_path = path + ".aside";
    EXPECT_OK(env_->RenameFile(path, aside_path));
    return aside_path;
  }

  // Returns the secondary's ColumnFamilyData behind `cfh`, for the tests that
  // assert on memtable state directly rather than through a read.
  static ColumnFamilyData* GetSecondaryCfd(ColumnFamilyHandle* cfh) {
    return static_cast_with_check<ColumnFamilyHandleImpl>(cfh)->cfd();
  }

  DBImplSecondary* db_secondary_full() {
    return static_cast<DBImplSecondary*>(db_secondary_.get());
  }

  void CheckFileTypeCounts(const std::string& dir, int expected_log,
                           int expected_sst, int expected_manifest) const;

  std::string secondary_path_;
  std::vector<ColumnFamilyHandle*> handles_secondary_;
  std::unique_ptr<DB> db_secondary_;
};

void DBSecondaryTestBase::OpenSecondary(const Options& options) {
  ASSERT_OK(TryOpenSecondary(options));
}

Status DBSecondaryTestBase::TryOpenSecondary(const Options& options) {
  Status s =
      DB::OpenAsSecondary(options, dbname_, secondary_path_, &db_secondary_);
  return s;
}

void DBSecondaryTestBase::OpenSecondaryWithColumnFamilies(
    const std::vector<std::string>& column_families, const Options& options) {
  std::vector<ColumnFamilyDescriptor> cf_descs;
  cf_descs.emplace_back(kDefaultColumnFamilyName, options);
  for (const auto& cf_name : column_families) {
    cf_descs.emplace_back(cf_name, options);
  }
  Status s = DB::OpenAsSecondary(options, dbname_, secondary_path_, cf_descs,
                                 &handles_secondary_, &db_secondary_);
  ASSERT_OK(s);
}

void DBSecondaryTestBase::CheckFileTypeCounts(const std::string& dir,
                                              int expected_log,
                                              int expected_sst,
                                              int expected_manifest) const {
  std::vector<std::string> filenames;
  ASSERT_OK(env_->GetChildren(dir, &filenames));

  int log_cnt = 0;
  int sst_cnt = 0;
  int manifest_cnt = 0;
  for (const auto& file : filenames) {
    uint64_t number;
    FileType type;
    if (ParseFileName(file, &number, &type)) {
      log_cnt += (type == kWalFile);
      sst_cnt += (type == kTableFile);
      manifest_cnt += (type == kDescriptorFile);
    }
  }
  ASSERT_EQ(expected_log, log_cnt);
  ASSERT_EQ(expected_sst, sst_cnt);
  ASSERT_EQ(expected_manifest, manifest_cnt);
}

class DBSecondaryTest : public DBSecondaryTestBase {
 public:
  explicit DBSecondaryTest() : DBSecondaryTestBase("db_secondary_test") {}
};

TEST_F(DBSecondaryTest, FailOpenIfLoggerCreationFail) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  Reopen(options);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "rocksdb::CreateLoggerFromOptions:AfterGetPath", [&](void* arg) {
        auto* s = static_cast<Status*>(arg);
        assert(s);
        *s = Status::IOError("Injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  options.max_open_files = -1;
  Status s = TryOpenSecondary(options);
  ASSERT_EQ(nullptr, options.info_log);
  ASSERT_TRUE(s.IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBSecondaryTest, NonExistingDb) {
  Destroy(last_options_);

  Options options = GetDefaultOptions();
  options.env = env_;
  options.max_open_files = -1;
  const std::string dbname = "/doesnt/exist";
  std::unique_ptr<DB> dbptr;
  Status s = DB::OpenAsSecondary(options, dbname, secondary_path_, &dbptr);
  ASSERT_TRUE(s.IsIOError());
}

TEST_F(DBSecondaryTest, ReopenAsSecondary) {
  Options options;
  options.env = env_;
  options.preserve_internal_time_seconds = 300;
  Reopen(options);
  ASSERT_OK(Put("foo", "foo_value"));
  ASSERT_OK(Put("bar", "bar_value"));
  WideColumns columns{{kDefaultWideColumnName, "attr_default_val"},
                      {"attr_name1", "attr_value_1"},
                      {"attr_name2", "attr_value_2"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "baz",
                           columns));
  ASSERT_OK(dbfull()->Flush(FlushOptions()));
  Close();

  ASSERT_OK(ReopenAsSecondary(options));
  ASSERT_EQ("foo_value", Get("foo"));
  ASSERT_EQ("bar_value", Get("bar"));

  MultiGetOutputMetadata output_metadata;
  output_metadata.WantNewerVersionPresent();
  std::vector<Slice> metadata_keys{"foo", "missing"};
  std::vector<std::string> metadata_values;
  const std::vector<Status> metadata_statuses = db_->MultiGetWithMetadata(
      ReadOptions(), metadata_keys, &metadata_values, &output_metadata);
  ASSERT_OK(metadata_statuses[0]);
  ASSERT_EQ("foo_value", metadata_values[0]);
  ASSERT_FALSE((*output_metadata.newer_version_present)[0]);
  ASSERT_TRUE(metadata_statuses[1].IsNotFound());
  ASSERT_FALSE((*output_metadata.newer_version_present)[1]);

  PinnableWideColumns result;
  ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "baz",
                           &result));
  ASSERT_EQ(result.columns(), columns);

  {
    PinnableWideColumns get_entity_result;
    OutputMetadata get_entity_output_metadata;
    get_entity_output_metadata.WantNewerVersionPresent();
    ASSERT_OK(db_->GetEntityWithMetadata(
        ReadOptions(), "baz", &get_entity_result, &get_entity_output_metadata));
    ASSERT_EQ(get_entity_result.columns(), columns);
    ASSERT_FALSE(*get_entity_output_metadata.newer_version_present);

    const std::array<Slice, 2> entity_keys{{"baz", "missing"}};
    std::array<PinnableWideColumns, 2> entity_results;
    std::array<Status, 2> entity_statuses;
    MultiGetOutputMetadata entity_output_metadata;
    entity_output_metadata.WantNewerVersionPresent();
    db_->MultiGetEntityWithMetadata(
        ReadOptions(), db_->DefaultColumnFamily(), entity_keys.size(),
        entity_keys.data(), entity_results.data(), entity_statuses.data(),
        &entity_output_metadata);
    ASSERT_OK(entity_statuses[0]);
    ASSERT_EQ(entity_results[0].columns(), columns);
    ASSERT_TRUE(entity_statuses[1].IsNotFound());
    ASSERT_EQ(*entity_output_metadata.newer_version_present,
              (std::vector<uint8_t>{0, 0}));

    std::array<PinnableAttributeGroups, 2> attribute_group_results;
    attribute_group_results[0].emplace_back(db_->DefaultColumnFamily());
    attribute_group_results[1].emplace_back(db_->DefaultColumnFamily());
    db_->MultiGetEntityWithMetadata(
        ReadOptions(), entity_keys.size(), entity_keys.data(),
        attribute_group_results.data(), &entity_output_metadata);
    ASSERT_OK(attribute_group_results[0][0].status());
    ASSERT_EQ(attribute_group_results[0][0].columns(), columns);
    ASSERT_TRUE(attribute_group_results[1][0].status().IsNotFound());
    ASSERT_EQ(*entity_output_metadata.newer_version_present,
              (std::vector<uint8_t>{0, 0}));

    // Explicit-snapshot tracking is rejected in secondary mode.
    ManagedSnapshot snapshot(db_.get());
    ReadOptions snapshot_read_options;
    snapshot_read_options.snapshot = snapshot.snapshot();
    ASSERT_NE(snapshot_read_options.snapshot, nullptr);
    ASSERT_TRUE(db_->GetEntityWithMetadata(snapshot_read_options, "baz",
                                           &get_entity_result,
                                           &get_entity_output_metadata)
                    .IsNotSupported());
    db_->MultiGetEntityWithMetadata(
        snapshot_read_options, db_->DefaultColumnFamily(), entity_keys.size(),
        entity_keys.data(), entity_results.data(), entity_statuses.data(),
        &entity_output_metadata);
    for (const Status& s : entity_statuses) {
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    }
    db_->MultiGetEntityWithMetadata(
        snapshot_read_options, entity_keys.size(), entity_keys.data(),
        attribute_group_results.data(), &entity_output_metadata);
    for (const auto& group : attribute_group_results) {
      ASSERT_TRUE(group[0].status().IsNotSupported())
          << group[0].status().ToString();
    }
  }

  ReadOptions ropts;
  ropts.verify_checksums = true;
  auto db1 = static_cast<DBImplSecondary*>(db_.get());
  ASSERT_NE(nullptr, db1);
  Iterator* iter = db1->NewIterator(ropts);
  ASSERT_NE(nullptr, iter);
  size_t count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    if (0 == count) {
      ASSERT_EQ("bar", iter->key().ToString());
      ASSERT_EQ("bar_value", iter->value().ToString());
    } else if (1 == count) {
      ASSERT_EQ("baz", iter->key().ToString());
      ASSERT_EQ(columns, iter->columns());
    } else if (2 == count) {
      ASSERT_EQ("foo", iter->key().ToString());
      ASSERT_EQ("foo_value", iter->value().ToString());
    }
    ++count;
  }
  ASSERT_OK(iter->status());
  delete iter;
  ASSERT_EQ(3, count);
}

TEST_F(DBSecondaryTest, SimpleInternalCompaction) {
  Options options;
  options.env = env_;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  CompactionServiceInput input;

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (auto& file : meta.levels[0].files) {
    ASSERT_EQ(0, meta.levels[0].level);
    input.input_files.push_back(file.name);
  }
  ASSERT_EQ(input.input_files.size(), 3);

  input.output_level = 1;
  ASSERT_OK(db_->GetDbIdentity(input.db_id));
  Close();

  options.max_open_files = -1;
  OpenSecondary(options);
  auto cfh = db_secondary_->DefaultColumnFamily();

  CompactionServiceResult result;
  ASSERT_OK(db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input, &result));

  ASSERT_EQ(result.output_files.size(), 1);
  InternalKey smallest;
  InternalKey largest;
  smallest.DecodeFrom(result.output_files[0].smallest_internal_key);
  largest.DecodeFrom(result.output_files[0].largest_internal_key);
  ASSERT_EQ(smallest.user_key().ToString(), "bar");
  ASSERT_EQ(largest.user_key().ToString(), "foo");
  ASSERT_EQ(result.output_level, 1);
  ASSERT_EQ(result.output_path, this->secondary_path_);
  ASSERT_EQ(result.stats.num_output_records, 2);
  ASSERT_GT(result.bytes_written, 0);
  ASSERT_OK(result.status);
}

TEST_F(DBSecondaryTest, InternalCompactionMultiLevels) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Reopen(options);
  const int kRangeL2 = 10;
  const int kRangeL1 = 30;
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(Put(Key(i * kRangeL2), "value" + std::to_string(i)));
    ASSERT_OK(Put(Key((i + 1) * kRangeL2 - 1), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  MoveFilesToLevel(2);
  for (int i = 0; i < 5; i++) {
    ASSERT_OK(Put(Key(i * kRangeL1), "value" + std::to_string(i)));
    ASSERT_OK(Put(Key((i + 1) * kRangeL1 - 1), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  MoveFilesToLevel(1);
  for (int i = 0; i < 4; i++) {
    ASSERT_OK(Put(Key(i * 30), "value" + std::to_string(i)));
    ASSERT_OK(Put(Key(i * 30 + 50), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);

  // pick 2 files on level 0 for compaction, which has 3 overlap files on L1
  CompactionServiceInput input1;
  input1.input_files.push_back(meta.levels[0].files[2].name);
  input1.input_files.push_back(meta.levels[0].files[3].name);
  input1.input_files.push_back(meta.levels[1].files[0].name);
  input1.input_files.push_back(meta.levels[1].files[1].name);
  input1.input_files.push_back(meta.levels[1].files[2].name);

  input1.output_level = 1;
  ASSERT_OK(db_->GetDbIdentity(input1.db_id));

  options.max_open_files = -1;
  Close();

  OpenSecondary(options);
  auto cfh = db_secondary_->DefaultColumnFamily();
  CompactionServiceResult result;
  ASSERT_OK(db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input1, &result));
  ASSERT_OK(result.status);

  // pick 2 files on level 1 for compaction, which has 6 overlap files on L2
  CompactionServiceInput input2;
  input2.input_files.push_back(meta.levels[1].files[1].name);
  input2.input_files.push_back(meta.levels[1].files[2].name);
  for (int i = 3; i < 9; i++) {
    input2.input_files.push_back(meta.levels[2].files[i].name);
  }

  input2.output_level = 2;
  input2.db_id = input1.db_id;
  ASSERT_OK(db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input2, &result));
  ASSERT_OK(result.status);

  CloseSecondary();

  // delete all l2 files, without update manifest
  for (auto& file : meta.levels[2].files) {
    ASSERT_OK(env_->DeleteFile(dbname_ + file.name));
  }
  OpenSecondary(options);
  cfh = db_secondary_->DefaultColumnFamily();
  Status s = db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input2, &result);
  ASSERT_TRUE(s.IsInvalidArgument());
  ASSERT_OK(result.status);

  // TODO: L0 -> L1 compaction should success, currently version is not built
  // if files is missing.
  //  ASSERT_OK(db_secondary_full()->TEST_CompactWithoutInstallation(OpenAndCompactOptions(),
  //  cfh, input1, &result));
}

// The parameter is whether the secondary opens after the primary deleted the
// newer blob file (open path) instead of before it (catch-up path).
class DBSecondaryObsoleteMissingBlobFileTest
    : public DBSecondaryTestBase,
      public testing::WithParamInterface<bool> {
 public:
  DBSecondaryObsoleteMissingBlobFileTest()
      : DBSecondaryTestBase("db_secondary_obsolete_missing_blob_file_test") {}
};

TEST_P(DBSecondaryObsoleteMissingBlobFileTest, AcceptsUnlinkedGarbageBlobFile) {
  // An SST keeps linking an older blob file, while a newer blob file loses its
  // only linked SST and all its values become garbage. The primary deletes the
  // newer file as obsolete. The secondary reads a MANIFEST that has the newer
  // file's addition. It must still accept the newest point, because the
  // Version would not keep that file anyway.
  const bool open_secondary_after_delete = GetParam();
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("a", "value-a"));
  ASSERT_OK(Flush());
  const uint64_t live_blob = GetBlobFileNumbers().back();
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  if (!open_secondary_after_delete) {
    // No catch-up runs between the newer file's addition and its deletion,
    // so the catch-up below applies the addition when the file is gone.
    OpenSecondary(secondary_options);
  }

  ASSERT_OK(Put("z", "value-z"));
  ASSERT_OK(Flush());
  const uint64_t garbage_blob = GetBlobFileNumbers().back();
  ASSERT_GT(garbage_blob, live_blob);
  ASSERT_OK(Delete("z"));
  ASSERT_OK(Flush());
  // The compaction reads only the two SSTs of "z". It drops the value and the
  // tombstone, so every value of the newer blob file counts as garbage and no
  // SST links it. The primary deletes the two SSTs of "z" too. The secondary
  // finds them missing when it applies their additions, and the compaction's
  // MANIFEST edit removes them again.
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  const Slice begin("y");
  const Slice end("zz");
  ASSERT_OK(db_->CompactRange(compact, &begin, &end));
  // CompactRange() can return before the compaction thread purges the
  // obsolete files, so wait for the purge too.
  WaitForCompactOptions wait_options;
  wait_options.wait_for_purge = true;
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, garbage_blob)).code(),
            Status::kNotFound);
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, live_blob)));
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());

  if (open_secondary_after_delete) {
    OpenSecondary(secondary_options);
  } else {
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  }
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  std::string value;
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "late", &value));
  ASSERT_EQ(value, "value-late");
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "a", &value));
  ASSERT_EQ(value, "value-a");
  ASSERT_EQ(db_secondary_->Get(ReadOptions(), "z", &value).code(),
            Status::kNotFound);
}

INSTANTIATE_TEST_CASE_P(DBSecondaryObsoleteMissingBlobFileTest,
                        DBSecondaryObsoleteMissingBlobFileTest,
                        ::testing::Bool());

TEST_F(DBSecondaryTest, CatchUpAfterPrimaryDeletesOnlyBlobFile) {
  // The only blob value is overwritten by an inline value, and a compaction
  // drops the blob value. Then no SST references any blob file, and the
  // primary deletes the blob file as obsolete before the secondary catches
  // up. The Version keeps no blob file, so catch-up must accept the newest
  // point.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  ASSERT_OK(Put("a", "blob-value"));
  ASSERT_OK(Flush());
  const uint64_t blob_file = GetBlobFileNumbers().back();
  ASSERT_OK(dbfull()->SetOptions({{"min_blob_size", "1000"}}));
  ASSERT_OK(Put("a", "inline-value"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  WaitForCompactOptions wait_options;
  wait_options.wait_for_purge = true;
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_TRUE(GetBlobFileNumbers().empty());
  ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, blob_file)).code(),
            Status::kNotFound);
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  VerifySecondaryValue("a", "inline-value");
  VerifySecondaryValue("late", "value-late");
}

TEST_F(DBSecondaryTest, CatchUpAfterDeleteFilesInRangeDropsLiveBlobFile) {
  // DeleteFilesInRange() drops the only SST, which links the only blob file.
  // The blob file still holds live values, because deleting an SST adds no
  // garbage. No SST references any blob file, so the primary deletes the blob
  // file as obsolete before the secondary catches up. The Version keeps no
  // blob file, so catch-up must accept the newest point even though the
  // missing blob file is not all garbage.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  ASSERT_OK(Put("a", "blob-value"));
  ASSERT_OK(Flush());
  const uint64_t blob_file = GetBlobFileNumbers().back();
  // DeleteFilesInRange() skips L0 files.
  MoveFilesToLevel(1);
  const Slice begin("a");
  const Slice end("b");
  ASSERT_OK(
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end));
  WaitForCompactOptions wait_options;
  wait_options.wait_for_purge = true;
  ASSERT_OK(dbfull()->WaitForCompact(wait_options));
  ASSERT_TRUE(GetBlobFileNumbers().empty());
  ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, blob_file)).code(),
            Status::kNotFound);
  // Store "late" inline, so that no SST references a blob file. A newer
  // linked blob file would make the missing blob file obsolete by number.
  ASSERT_OK(dbfull()->SetOptions({{"min_blob_size", "1000"}}));
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(GetBlobFileNumbers().empty());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  VerifySecondaryValue("late", "value-late");
  std::string value;
  ASSERT_EQ(db_secondary_->Get(ReadOptions(), "a", &value).code(),
            Status::kNotFound);
}

TEST_F(DBSecondaryTest, MissingUnlinkedBlobFileWithLiveValuesStaysMissing) {
  // A compaction merges two SSTs into one that links only the older blob file
  // but also keeps live values in the newer blob file. No SST links the newer
  // file, but the Version keeps it. When it is missing, the newest point is
  // incomplete.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("a", "value-a"));
  ASSERT_OK(Flush());
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  ASSERT_OK(Put("b", "value-b"));
  ASSERT_OK(Flush());
  const uint64_t newer_blob = GetBlobFileNumbers().back();
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  ASSERT_EQ(GetBlobFileNumbers().size(), 2U);
  const std::string blob_path = BlobFileName(dbname_, newer_blob);
  Close();
  const std::string aside_path = MoveFileAside(blob_path);
  Defer restore_file(
      [&] { EXPECT_OK(env_->RenameFile(aside_path, blob_path)); });

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(1U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  VerifySecondaryValue("a", "value-a");
}

TEST_F(DBSecondaryTest, OpenAfterBlobRepairReportsMissingReferencedBlobFile) {
  // A compaction merges two SSTs into one whose oldest blob file is the older
  // blob file. The SST also keeps live values in the newer blob file, which
  // no SST links. Best-efforts BlobDB repair then records the older blob file
  // as dropped and keeps the SST, so the SST's oldest blob file has no
  // metadata. When the newer blob file is missing for a secondary, the
  // secondary must report the newest point as incomplete.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("a", "value-a"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "value-b"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  const std::vector<uint64_t> blob_files = GetBlobFileNumbers();
  ASSERT_EQ(blob_files.size(), 2U);
  Close();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, blob_files.front())));
  Options repair_options = options;
  repair_options.best_efforts_blob_db_repair = true;
  Reopen(repair_options);
  ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{blob_files.back()});
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_EQ(Get("b"), "value-b");
  Close();

  const std::string blob_path = BlobFileName(dbname_, blob_files.back());
  const std::string aside_path = MoveFileAside(blob_path);
  Defer restore_file(
      [&] { EXPECT_OK(env_->RenameFile(aside_path, blob_path)); });
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);
  ASSERT_EQ(1U, GetSecondaryHasMissingFiles(db_secondary_.get()));
}

TEST_F(DBSecondaryTest, CatchUpAfterPrimaryDeletesObsoleteNormalBlobFile) {
  // In a column family with the blob indirection format fence, the primary
  // turns enable_blob_indirection off and writes a normal blob file, which
  // later becomes obsolete and is deleted. The secondary tails the MANIFEST
  // that has the file's addition. Its catch-up (ManifestTailer) must still
  // accept the newest point, so the obsolete file does not count as a missing
  // needed file.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("fence", "value-fence"));
  ASSERT_OK(Flush());
  options.enable_blob_indirection = false;
  Reopen(options);
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  // No catch-up runs between the file's addition and its deletion, so the
  // catch-up below applies the addition when the file is already gone.
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());
  const uint64_t obsolete = GetBlobFileNumbers().back();
  ASSERT_OK(Put("a", "new-a"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact;
  compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact, nullptr, nullptr));
  // The census job of the primary can still hold the Version with the obsolete
  // file and then deletes the file, possibly in a background purge. Wait for
  // both.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, obsolete)).IsNotFound());
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  std::string value;
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "late", &value));
  ASSERT_EQ(value, "value-late");
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "a", &value));
  ASSERT_EQ(value, "new-a");
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "fence", &value));
  ASSERT_EQ(value, "value-fence");
}

TEST_F(DBSecondaryTest, CatchUpAfterPrimaryDropsNormalBlobBelowOldest) {
  // In a column family with the blob indirection format fence, the primary
  // turns enable_blob_indirection off, writes normal blob file N, and then
  // removes, with DeleteFilesInRange(), the only SST that links N. N is then
  // below the oldest blob file of every remaining SST, so it leaves the
  // Version and is deleted. The secondary tails the MANIFEST that has N's
  // addition. Its catch-up must still accept the newest point.
  Options options = CurrentOptions();
  options.env = env_;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  // The fence SST holds an inline value, so it has no oldest blob file.
  options.min_blob_size = 1 << 20;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("fence", "value-fence"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(dbfull()
                  ->GetVersionSet()
                  ->GetColumnFamilySet()
                  ->GetDefault()
                  ->current()
                  ->storage_info()
                  ->HasBlobIndirectionFormat());
  MoveFilesToLevel(2);
  options.enable_blob_indirection = false;
  options.min_blob_size = 0;
  Reopen(options);
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  ASSERT_OK(Put("a", "value-a"));
  ASSERT_OK(Flush());
  const uint64_t normal = GetBlobFileNumbers().back();
  // DeleteFilesInRange() does not delete L0 files. No catch-up runs between
  // N's addition and its deletion, so the catch-up below applies the addition
  // when N is already gone.
  MoveFilesToLevel(1);
  ASSERT_OK(Put("m", "value-m"));
  ASSERT_OK(Flush());
  const Slice begin("a");
  const Slice end("b");
  ASSERT_OK(
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end));
  // The census job of the primary can still hold the Version with N and then
  // deletes N, possibly in a background purge. Wait for both.
  dbfull()->TEST_WaitForBlobReferenceCensus();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_TRUE(env_->FileExists(BlobFileName(dbname_, normal)).IsNotFound());
  ASSERT_OK(Put("late", "value-late"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  std::string value;
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "late", &value));
  ASSERT_EQ(value, "value-late");
  ASSERT_OK(db_secondary_->Get(ReadOptions(), "m", &value));
  ASSERT_EQ(value, "value-m");
}

TEST_F(DBSecondaryTest, GetMergeOperands) {
  Options options;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.env = env_;
  Reopen(options);

  ASSERT_OK(Merge("k1", "v1"));
  ASSERT_OK(Merge("k1", "v2"));
  ASSERT_OK(Merge("k1", "v3"));
  ASSERT_OK(Merge("k1", "v4"));

  options.max_open_files = -1;
  OpenSecondary(options);

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  int num_records = 4;
  int number_of_operands = 0;
  std::vector<PinnableSlice> values(num_records);
  GetMergeOperandsOptions merge_operands_info;
  merge_operands_info.expected_max_number_of_operands = num_records;

  auto cfh = db_secondary_->DefaultColumnFamily();

  const Status s = db_secondary_->GetMergeOperands(
      ReadOptions(), cfh, "k1", values.data(), &merge_operands_info,
      &number_of_operands);
  ASSERT_OK(s);

  ASSERT_EQ(number_of_operands, 4);
  ASSERT_EQ(values[0].ToString(), "v1");
  ASSERT_EQ(values[1].ToString(), "v2");
  ASSERT_EQ(values[2].ToString(), "v3");
  ASSERT_EQ(values[3].ToString(), "v4");
}

TEST_F(DBSecondaryTest, GetMergeOperandsWithBlobBackedEntityDefaultColumn) {
  // Goal: exercise the secondary read path with a blob-backed V2 entity base
  // in SST and a newer merge operand applied through catch-up. The secondary
  // DB must resolve the blob-backed default column for both Get() and
  // GetMergeOperands() while combining the newer memtable merge with the older
  // SST-backed base entity.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 50;
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");
  options.env = env_;
  Reopen(options);

  const std::string key = "secondary_blob_entity";
  const std::string default_value(100, 'd');
  const std::string large_value(120, 'l');
  const std::string merge_operand = "suffix";
  const std::string expected_merged = default_value + "|" + merge_operand;
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"meta", "inline"}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  options.max_open_files = -1;
  OpenSecondary(options);
  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  auto* cfh = db_secondary_->DefaultColumnFamily();

  {
    PinnableSlice result;
    ASSERT_OK(db_secondary_->Get(ReadOptions(), cfh, key, &result));
    ASSERT_EQ(result, expected_merged);
  }

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 2;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_secondary_->GetMergeOperands(
        ReadOptions(), cfh, key, merge_operands.data(), &get_merge_opts,
        &number_of_operands));
    ASSERT_EQ(number_of_operands, 2);
    ASSERT_EQ(merge_operands[0], default_value);
    ASSERT_EQ(merge_operands[1], merge_operand);
  }
}

TEST_F(DBSecondaryTest, GetImplReturnsBlobIndexWhenRequested) {
  // Goal: cover the internal secondary GetImpl contract when the caller
  // explicitly asks for raw blob-index bytes via `is_blob_index`. Catch-up
  // rebuilds the blob index into the secondary memtable, and this path must
  // preserve the encoded index instead of eagerly resolving or rejecting it.
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.env = env_;

  Reopen(options);

  options.max_open_files = -1;
  OpenSecondary(options);

  std::string blob_index;
  BlobIndex::EncodeInlinedTTL(&blob_index, /*expiration=*/9876543210, "blob");

  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::PutBlobIndex(
      &batch, db_->DefaultColumnFamily()->GetID(), "blob_key", blob_index));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  PinnableSlice value;
  bool is_blob_index = false;
  DBImpl::GetImplOptions get_impl_options;
  get_impl_options.column_family = db_secondary_->DefaultColumnFamily();
  get_impl_options.value = &value;
  get_impl_options.is_blob_index = &is_blob_index;

  ASSERT_OK(db_secondary_full()->GetImpl(ReadOptions(), Slice("blob_key"),
                                         get_impl_options));
  ASSERT_TRUE(is_blob_index);
  ASSERT_EQ(value, blob_index);
}

TEST_F(DBSecondaryTest,
       GetAndGetEntityWithBlobBackedDefaultColumnDirectWriteMemtable) {
  // Goal: cover the secondary memtable path after catch-up replays a blob
  // direct-write entity from the primary WAL. The test checks both `Get()`,
  // which must resolve the blob-backed default column, and `GetEntity()`,
  // which must eagerly resolve all unresolved blob columns instead of exposing
  // encoded blob indices to the caller.
  Options options =
      wide_column_test_util::GetDirectWriteOptions(GetDefaultOptions());
  options.create_if_missing = true;
  options.min_blob_size = 50;
  options.env = env_;

  Reopen(options);

  options.max_open_files = -1;
  OpenSecondary(options);

  const std::string key = "secondary_direct_write_memtable_entity";
  const std::string default_value =
      wide_column_test_util::GenerateLargeValue(100, 'd');
  const std::string large_value =
      wide_column_test_util::GenerateLargeValue(120, 'l');
  const std::string small_value = wide_column_test_util::GenerateSmallValue();
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  auto* cfh = db_secondary_->DefaultColumnFamily();

  {
    PinnableSlice result;
    ASSERT_OK(db_secondary_->Get(ReadOptions(), cfh, key, &result));
    ASSERT_EQ(result, default_value);
  }

  {
    PinnableWideColumns result;
    ASSERT_OK(db_secondary_->GetEntity(ReadOptions(), cfh, key, &result));
    ASSERT_EQ(result.columns(), columns);
  }
}

TEST_F(DBSecondaryTest, SecondaryDirectWriteMemtableBlobBlockCacheTier) {
  // Goal: cover the secondary memtable path under kBlockCacheTier. Catch-up
  // rebuilds the blob-backed direct-write entity from WAL, so serving Get() or
  // GetEntity() would require blob I/O through the memtable resolution path,
  // which must return Incomplete instead of issuing that I/O.
  Options options =
      wide_column_test_util::GetDirectWriteOptions(GetDefaultOptions());
  options.create_if_missing = true;
  options.min_blob_size = 50;
  options.env = env_;

  Reopen(options);

  options.max_open_files = -1;
  OpenSecondary(options);

  const std::string key = "secondary_direct_write_memtable_block_cache_tier";
  const std::string default_value =
      wide_column_test_util::GenerateLargeValue(100, 'd');
  const std::string large_value =
      wide_column_test_util::GenerateLargeValue(120, 'l');
  const std::string small_value = wide_column_test_util::GenerateSmallValue();
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  auto* cfh = db_secondary_->DefaultColumnFamily();
  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;

  {
    PinnableSlice result;
    const Status s = db_secondary_->Get(read_opts, cfh, key, &result);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
    ASSERT_TRUE(result.empty());
  }

  {
    PinnableWideColumns result;
    const Status s = db_secondary_->GetEntity(read_opts, cfh, key, &result);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
    ASSERT_TRUE(result.columns().empty());
  }
}

TEST_F(DBSecondaryTest, InternalCompactionCompactedFiles) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  CompactionServiceInput input;

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (auto& file : meta.levels[0].files) {
    ASSERT_EQ(0, meta.levels[0].level);
    input.input_files.push_back(file.name);
  }
  ASSERT_EQ(input.input_files.size(), 3);

  input.output_level = 1;
  ASSERT_OK(db_->GetDbIdentity(input.db_id));

  // trigger compaction to delete the files for secondary instance compaction
  ASSERT_OK(Put("foo", "foo_value" + std::to_string(3)));
  ASSERT_OK(Put("bar", "bar_value" + std::to_string(3)));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  Close();

  options.max_open_files = -1;
  OpenSecondary(options);
  auto cfh = db_secondary_->DefaultColumnFamily();

  CompactionServiceResult result;
  Status s = db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input, &result);
  ASSERT_TRUE(s.IsInvalidArgument());
  ASSERT_OK(result.status);
}

TEST_F(DBSecondaryTest, InternalCompactionMissingFiles) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  CompactionServiceInput input;

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (auto& file : meta.levels[0].files) {
    ASSERT_EQ(0, meta.levels[0].level);
    input.input_files.push_back(file.name);
  }
  ASSERT_EQ(input.input_files.size(), 3);

  input.output_level = 1;
  ASSERT_OK(db_->GetDbIdentity(input.db_id));

  Close();

  ASSERT_OK(env_->DeleteFile(dbname_ + input.input_files[0]));

  options.max_open_files = -1;
  OpenSecondary(options);
  auto cfh = db_secondary_->DefaultColumnFamily();

  CompactionServiceResult result;
  Status s = db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input, &result);
  ASSERT_TRUE(s.IsInvalidArgument());
  ASSERT_OK(result.status);

  input.input_files.erase(input.input_files.begin());

  ASSERT_OK(db_secondary_full()->TEST_CompactWithoutInstallation(
      OpenAndCompactOptions(), cfh, input, &result));
  ASSERT_OK(result.status);
}

TEST_F(DBSecondaryTest, LiveFilesPinRequestNotFulfilled) {
  Options options;
  options.env = env_;
  Reopen(options);
  ASSERT_OK(Put("foo", "foo_value"));
  ASSERT_OK(Flush());
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  LiveFilesStorageInfoOptions opts;
  opts.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
  std::vector<LiveFileStorageInfo> files;
  Cleanable pin;
  {
    LiveFilesPinRequest pin_request(&pin);
    ASSERT_OK(db_secondary_->GetLiveFilesStorageInfo(opts, &files));
    ASSERT_FALSE(pin_request.pinned());
  }
  ASSERT_FALSE(files.empty());
  ASSERT_FALSE(pin.HasCleanups());
}

TEST_F(DBSecondaryTest, OpenAsSecondary) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }
  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ReadOptions ropts;
  ropts.verify_checksums = true;
  const auto verify_db_func = [&](const std::string& foo_val,
                                  const std::string& bar_val) {
    std::string value;
    ASSERT_OK(db_secondary_->Get(ropts, "foo", &value));
    ASSERT_EQ(foo_val, value);
    ASSERT_OK(db_secondary_->Get(ropts, "bar", &value));
    ASSERT_EQ(bar_val, value);
    Iterator* iter = db_secondary_->NewIterator(ropts);
    ASSERT_NE(nullptr, iter);
    iter->Seek("foo");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("foo", iter->key().ToString());
    ASSERT_EQ(foo_val, iter->value().ToString());
    iter->Seek("bar");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("bar", iter->key().ToString());
    ASSERT_EQ(bar_val, iter->value().ToString());
    size_t count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ++count;
    }
    ASSERT_EQ(2, count);
    delete iter;
  };

  verify_db_func("foo_value2", "bar_value2");

  ASSERT_OK(Put("foo", "new_foo_value"));
  ASSERT_OK(Put("bar", "new_bar_value"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  verify_db_func("new_foo_value", "new_bar_value");
}

// The primary flushes column family "pikachu", writes an atomic flush group,
// and then drops "pikachu". A secondary that opens with this column family name
// replays all of these MANIFEST records. At the start of the group, the replay
// saves a Version of "pikachu" that holds the first table file. When the replay
// applies the drop, it must delete this saved Version before it frees the
// ColumnFamilyData, because the Version uses the ColumnFamilyData when it
// releases its files. ASAN reports a heap-use-after-free if the order is wrong.
TEST_F(DBSecondaryTest, OpenReplaysDropOfColumnFamilyWithSavedVersion) {
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* dropped_cf = nullptr;
  ColumnFamilyHandle* cf = nullptr;
  // Destroys the primary's handles even when an assertion below fails.
  Defer destroy_cfs([&]() {
    for (ColumnFamilyHandle* handle : {dropped_cf, cf}) {
      if (handle != nullptr) {
        EXPECT_OK(db_->DestroyColumnFamilyHandle(handle));
      }
    }
  });
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &dropped_cf));
  // This flush covers one column family, so it writes no atomic group.
  ASSERT_OK(db_->Put(WriteOptions(), dropped_cf, "foo", "old1"));
  ASSERT_OK(db_->Flush(FlushOptions(), dropped_cf));
  // This flush covers two column families with data, so it writes an atomic
  // group.
  ASSERT_OK(db_->Put(WriteOptions(), "bar", "w1"));
  ASSERT_OK(db_->Put(WriteOptions(), dropped_cf, "foo", "old2"));
  ASSERT_OK(
      db_->Flush(FlushOptions(), {db_->DefaultColumnFamily(), dropped_cf}));
  // `dropped_cf` stays open, so the primary keeps the table files of the
  // dropped column family. This secondary saves a Version only if it can open
  // the files of that Version.
  ASSERT_OK(db_->DropColumnFamily(dropped_cf));
  // The secondary can only open column families that exist, so create "pikachu"
  // again.
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &cf));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "new"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());
  VerifySecondaryValue(handles_secondary_[0], "bar", "w1");
  VerifySecondaryValue(handles_secondary_[1], "foo", "new");
}

// Same problem as in OpenReplaysDropOfColumnFamilyWithSavedVersion, without an
// atomic flush. The first table file of the dropped column family still exists
// and the second one is missing. When the replay reads the record that adds the
// missing file, it saves a Version that holds only the first file. The drop
// must delete this Version before it frees the ColumnFamilyData.
TEST_F(DBSecondaryTest, OpenReplaysDropOfColumnFamilyWithMissingNewerFile) {
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* dropped_cf = nullptr;
  ColumnFamilyHandle* cf = nullptr;
  // Destroys the primary's handles even when an assertion below fails.
  Defer destroy_cfs([&]() {
    for (ColumnFamilyHandle* handle : {dropped_cf, cf}) {
      if (handle != nullptr) {
        EXPECT_OK(db_->DestroyColumnFamilyHandle(handle));
      }
    }
  });
  // Keeps the table files of the dropped column family after its last handle is
  // destroyed.
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &dropped_cf));
  ASSERT_OK(db_->Put(WriteOptions(), dropped_cf, "foo", "old1"));
  ASSERT_OK(db_->Flush(FlushOptions(), dropped_cf));
  ASSERT_OK(db_->Put(WriteOptions(), dropped_cf, "foo", "old2"));
  ASSERT_OK(db_->Flush(FlushOptions(), dropped_cf));
  const std::string second_file = GetNewestTableFilePath("pikachu");
  ASSERT_OK(db_->DropColumnFamily(dropped_cf));
  // The secondary can only open column families that exist, so create "pikachu"
  // again.
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &cf));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "new"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));

  // Close the primary before the delete, because not every platform allows
  // deleting an open file.
  ASSERT_OK(db_->DestroyColumnFamilyHandle(dropped_cf));
  dropped_cf = nullptr;
  ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
  cf = nullptr;
  Close();
  ASSERT_OK(env_->DeleteFile(second_file));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());
  VerifySecondaryValue(handles_secondary_[1], "foo", "new");
}

// A catch-up replays the drop of column family "pikachu" after the application
// destroyed its handle on the secondary. The same catch-up also replays what
// the primary did before the drop: it added a table file, added another one
// that is now missing, and compacted both away. The missing file makes the
// replay save a Version, and this Version is the last holder of the first file.
// The catch-up frees the ColumnFamilyData before it closes that file. With
// uncache_aggressiveness > 0, the close can use the options in the
// ColumnFamilyData, so the replay must not request uncaching for this file.
// ASAN reports a heap-use-after-free if it does.
TEST_F(DBSecondaryTest, CatchUpReplaysDropAfterHandleDestroyedWithUncache) {
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = nullptr;
  // Destroys the primary's handle even when an assertion below fails.
  Defer destroy_cf([&]() {
    if (cf != nullptr) {
      EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  });
  // Keeps the table files that the compaction and the drop make obsolete.
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &cf));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.uncache_aggressiveness = 300;
  OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());
  ASSERT_OK(db_secondary_->DestroyColumnFamilyHandle(handles_secondary_[1]));
  handles_secondary_.pop_back();

  // Both files cover the keys "a" to "z", so the compaction rewrites them. It
  // would only move files that hold a single key to another level.
  for (const char* value : {"v1", "v2"}) {
    ASSERT_OK(db_->Put(WriteOptions(), cf, "a", value));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "z", value));
    ASSERT_OK(db_->Flush(FlushOptions(), cf));
  }
  const std::string second_file = GetNewestTableFilePath("pikachu");
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), cf, nullptr, nullptr));
  ASSERT_OK(db_->DropColumnFamily(cf));
  // Close the primary before the delete, because not every platform allows
  // deleting an open file.
  ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
  cf = nullptr;
  Close();
  ASSERT_OK(env_->DeleteFile(second_file));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
}

// The primary creates column family "pikachu", drops it and creates it again
// without a reopen, so its MANIFEST holds the records of both copies. A
// secondary opened with "pikachu" replays all of them. It builds a
// ColumnFamilyData for the first copy and frees it when it applies the drop.
// The first catch-up after the open must not use that freed ColumnFamilyData.
// ASAN reports a heap-use-after-free if it does.
TEST_F(DBSecondaryTest, CatchUpAfterOpenReplaysDroppedColumnFamily) {
  Options options = CurrentOptions();
  options.env = env_;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = nullptr;
  // Destroys the primary's handle even when an assertion below fails.
  Defer destroy_cf([&]() {
    if (cf != nullptr) {
      EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  });
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &cf));
  ASSERT_OK(db_->DropColumnFamily(cf));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
  cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(options, "pikachu", &cf));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "v1"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());
  ColumnFamilyHandle* secondary_pikachu = handles_secondary_[1];
  std::string value;
  ASSERT_OK(
      db_secondary_->Get(ReadOptions(), secondary_pikachu, "foo", &value));
  ASSERT_EQ("v1", value);

  // The catch-up still installs the changes that the primary makes after the
  // open.
  ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "v2"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_OK(
      db_secondary_->Get(ReadOptions(), secondary_pikachu, "foo", &value));
  ASSERT_EQ("v2", value);
}

// One file of an atomic flush, the one of "cf1", is missing when a secondary
// opens. So the open holds the new Versions of the group's other column
// families, here only the default one, without installing them (the group is
// parked). Both column families keep their older Versions. The primary then
// compacts away the file that was missing at the open. The first catch-up after
// the open completes the group and installs the default column family's newer
// Version, although no new MANIFEST record names the default column family. The
// catch-up must still install a SuperVersion for it, so that reads see the
// flushed value.
TEST_F(DBSecondaryTest, FirstCatchUpCompletesAtomicGroupParkedAtOpen) {
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cf1"}, options);
  ASSERT_OK(Put(0, "foo", "v1"));
  ASSERT_OK(Put(1, "bar", "w1"));
  ASSERT_OK(Flush({0, 1}));
  // Wait until the primary deletes the WAL that the flush made obsolete, so
  // that the secondary cannot read "foo" from a WAL.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  const std::string cf1_table_file = GetNewestTableFilePath("cf1");
  const std::string aside_file = MoveFileAside(cf1_table_file);
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);
  ASSERT_OK(env_->RenameFile(aside_file, cf1_table_file));
  ASSERT_EQ(2, handles_secondary_.size());
  std::string value;
  ASSERT_TRUE(
      db_secondary_->Get(ReadOptions(), handles_secondary_[0], "foo", &value)
          .IsNotFound());

  // The compaction writes a MANIFEST record for "cf1" only. It deletes the
  // file that was missing at the open, which completes the parked group.
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, handles_[1], nullptr, nullptr));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "foo", "v1");
  VerifySecondaryValue(handles_secondary_[1], "bar", "w1");
}

// A secondary shares the primary's DB folder, which only the primary may write.
// A column family create on a secondary must not write a MANIFEST or CURRENT
// there, because the primary would then reopen from that MANIFEST and lose its
// later writes. A create or drop must not write an OPTIONS file there either.
// So every column family change on a secondary must return NotSupported and
// leave the primary's folder as it was.
TEST_F(DBSecondaryTest, ColumnFamilyChangesNotSupported) {
  // With track_options_file_number_in_manifest, a create or drop writes an
  // OPTIONS file before its MANIFEST record, so both values are checked.
  for (bool track_options_file : {false, true}) {
    SCOPED_TRACE("track_options_file_number_in_manifest=" +
                 std::to_string(track_options_file));
    CloseSecondary();
    Options options = CurrentOptions();
    options.env = env_;
    options.track_options_file_number_in_manifest = track_options_file;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    ASSERT_OK(Put("foo", "v1"));
    ASSERT_OK(Flush());

    Options secondary_options = options;
    secondary_options.max_open_files = -1;
    OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
    ASSERT_EQ(2, handles_secondary_.size());
    ColumnFamilyHandle* secondary_pikachu = handles_secondary_[1];

    const auto read_primary_folder = [&](std::vector<std::string>* children,
                                         std::string* current) {
      ASSERT_OK(env_->GetChildren(dbname_, children));
      std::sort(children->begin(), children->end());
      ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), current));
    };
    std::vector<std::string> children_before;
    std::string current_before;
    read_primary_folder(&children_before, &current_before);

    ExportImportFilesMetaData import_metadata;
    import_metadata.db_comparator_name = options.comparator->Name();
    const std::vector<const ExportImportFilesMetaData*> import_metadatas{
        &import_metadata};
    DBImplSecondary* secondary = db_secondary_full();
    // A call that wrongly creates a column family returns a handle. The test
    // destroys it, so the test fails at the asserts below and the DB still
    // closes cleanly.
    const auto expect_no_handle = [&](ColumnFamilyHandle* handle) {
      EXPECT_EQ(nullptr, handle);
      if (handle != nullptr) {
        EXPECT_OK(secondary->DestroyColumnFamilyHandle(handle));
      }
    };
    const std::vector<std::pair<std::string, std::function<Status()>>> calls = {
        {"CreateColumnFamily",
         [&]() {
           ColumnFamilyHandle* handle = nullptr;
           Status s = secondary->CreateColumnFamily(options, "new_cf", &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"CreateColumnFamily with ReadOptions",
         [&]() {
           ColumnFamilyHandle* handle = nullptr;
           Status s = secondary->CreateColumnFamily(
               ReadOptions(), WriteOptions(), options, "new_cf", &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"CreateColumnFamilies by names",
         [&]() {
           std::vector<ColumnFamilyHandle*> handles;
           Status s =
               secondary->CreateColumnFamilies(options, {"new_cf"}, &handles);
           EXPECT_TRUE(handles.empty());
           for (ColumnFamilyHandle* handle : handles) {
             expect_no_handle(handle);
           }
           return s;
         }},
        {"CreateColumnFamilies by descriptors",
         [&]() {
           std::vector<ColumnFamilyHandle*> handles;
           Status s = secondary->CreateColumnFamilies(
               {ColumnFamilyDescriptor("new_cf", options)}, &handles);
           EXPECT_TRUE(handles.empty());
           for (ColumnFamilyHandle* handle : handles) {
             expect_no_handle(handle);
           }
           return s;
         }},
        {"CreateColumnFamilyWithImport",
         [&]() {
           ColumnFamilyHandle* handle = nullptr;
           Status s = secondary->CreateColumnFamilyWithImport(
               options, "new_cf", ImportColumnFamilyOptions(), import_metadata,
               &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"CreateColumnFamilyWithImport of several exports",
         [&]() {
           ColumnFamilyHandle* handle = nullptr;
           Status s = secondary->CreateColumnFamilyWithImport(
               options, "new_cf", ImportColumnFamilyOptions(), import_metadatas,
               &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"DropColumnFamily",
         [&]() { return secondary->DropColumnFamily(secondary_pikachu); }},
        {"DropColumnFamilies",
         [&]() { return secondary->DropColumnFamilies({secondary_pikachu}); }},
    };
    for (const auto& [name, call] : calls) {
      SCOPED_TRACE(name);
      Status s = call();
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
      std::vector<std::string> children_after;
      std::string current_after;
      read_primary_folder(&children_after, &current_after);
      ASSERT_EQ(children_before, children_after);
      ASSERT_EQ(current_before, current_after);
    }

    // The primary's later writes survive its reopen, and the secondary still
    // follows the primary.
    ASSERT_OK(Put("foo", "v2"));
    ASSERT_OK(Flush());
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    VerifySecondaryValue("foo", "v2");
    CloseSecondary();
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
    ASSERT_EQ("v2", Get("foo"));
  }
}

// ClipColumnFamily() first flushes the memtable and waits for that flush. A
// secondary never schedules a flush, so ClipColumnFamily() must return
// NotSupported before that step. The secondary's memtable holds data replayed
// from the primary's WAL, so a call that reaches the flush would wait forever.
// If the call reaches the flush, the sync point callback below cancels the
// secondary's background work. This ends the wait, so the test fails instead of
// hanging.
TEST_F(DBSecondaryTest, ClipColumnFamilyNotSupported) {
  Options options = CurrentOptions();
  options.env = env_;
  Reopen(options);
  ASSERT_OK(Put("a", "v1"));
  ASSERT_OK(Flush());
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);
  // "b" is only in the primary's WAL, so the secondary replays it into its
  // memtable.
  ASSERT_OK(Put("b", "v2"));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("b", "v2");

  std::atomic<int> flush_waits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushMemTable:BeforeWaitForBgFlush", [&](void* /*arg*/) {
        ++flush_waits;
        CancelAllBackgroundWork(db_secondary_.get(), /*wait=*/false);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  Status s = db_secondary_->ClipColumnFamily(
      db_secondary_->DefaultColumnFamily(), "a", "c");
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_EQ(0, flush_waits.load());
  VerifySecondaryValue("a", "v1");
  VerifySecondaryValue("b", "v2");
}

TEST_F(DBSecondaryTest, WaitForCompactAfterSnapshotRelease) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 100;
  Reopen(options);
  ASSERT_OK(Put("key1", "value1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "value2"));
  ASSERT_OK(Flush());

  options.max_open_files = -1;
  OpenSecondary(options);
  const Snapshot* snapshot = db_secondary_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  db_secondary_->ReleaseSnapshot(snapshot);

  WaitForCompactOptions wait_options;
  wait_options.timeout = std::chrono::seconds(1);
  ASSERT_OK(db_secondary_->WaitForCompact(wait_options));
}

TEST_F(DBSecondaryTest, GetSnapshotReadsClockBeforeLockingDBMutex) {
  class ReentrantSnapshotClock : public SystemClockWrapper {
   public:
    explicit ReentrantSnapshotClock(const std::shared_ptr<SystemClock>& target)
        : SystemClockWrapper(target) {}

    void SetDB(DB* db) { db_ = db; }
    bool nested_snapshot_created() const { return nested_snapshot_created_; }
    const char* Name() const override { return "ReentrantSnapshotClock"; }

    Status GetCurrentTime(int64_t* unix_time) override {
      if (db_ != nullptr && !reentered_) {
        reentered_ = true;
        const Snapshot* snapshot = db_->GetSnapshot();
        if (snapshot != nullptr) {
          db_->ReleaseSnapshot(snapshot);
          nested_snapshot_created_ = true;
        }
      }
      return SystemClockWrapper::GetCurrentTime(unix_time);
    }

   private:
    DB* db_ = nullptr;
    bool reentered_ = false;
    bool nested_snapshot_created_ = false;
  };

  Options options;
  options.env = env_;
  Reopen(options);

  auto clock = std::make_shared<ReentrantSnapshotClock>(env_->GetSystemClock());
  CompositeEnvWrapper secondary_env(env_, clock);
  options.env = &secondary_env;
  options.max_open_files = -1;
  OpenSecondary(options);

  clock->SetDB(db_secondary_.get());
  const Snapshot* snapshot = db_secondary_->GetSnapshot();
  ASSERT_NE(snapshot, nullptr);
  ASSERT_TRUE(clock->nested_snapshot_created());
  db_secondary_->ReleaseSnapshot(snapshot);
  CloseSecondary();
}

TEST_F(DBSecondaryTest, GetSnapshotWaitsForCatchUpViewInstallation) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "old"));
  ASSERT_OK(Flush());

  options.max_open_files = -1;
  OpenSecondary(options);

  WriteOptions write_options;
  write_options.disableWAL = true;
  ASSERT_OK(db_->Put(write_options, "key", "new"));
  ASSERT_OK(Flush());

  std::mutex state_mutex;
  std::condition_variable state_cv;
  bool catch_up_paused = false;
  bool allow_catch_up = false;
  bool snapshot_at_mutex_boundary = false;
  bool snapshot_created = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::FindAndRecoverLogFiles:Begin", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        catch_up_paused = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&] { return allow_catch_up; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::GetSnapshot:BeforeMutexLock", [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        snapshot_at_mutex_boundary = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  Status catch_up_status;
  port::Thread catch_up_thread(
      [&] { catch_up_status = db_secondary_->TryCatchUpWithPrimary(); });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&] { return catch_up_paused; });
  }

  const Snapshot* snapshot = nullptr;
  port::Thread snapshot_thread([&] {
    snapshot = db_secondary_->GetSnapshot();
    {
      std::lock_guard<std::mutex> lock(state_mutex);
      snapshot_created = true;
      state_cv.notify_all();
    }
  });

  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&] { return snapshot_at_mutex_boundary; });
    ASSERT_FALSE(snapshot_created);
    allow_catch_up = true;
    state_cv.notify_all();
  }

  catch_up_thread.join();
  snapshot_thread.join();
  ASSERT_OK(catch_up_status);
  ASSERT_NE(nullptr, snapshot);

  ReadOptions read_options;
  read_options.snapshot = snapshot;
  std::vector<std::string> values;
  const std::vector<Status> statuses =
      db_secondary_->MultiGet(read_options, std::vector<Slice>{"key"}, &values);
  ASSERT_EQ(1U, statuses.size());
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("new", values[0]);
  db_secondary_->ReleaseSnapshot(snapshot);
}

TEST_F(DBSecondaryTest, OpenFilesAsync) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("key", "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;
  secondary_options.statistics = CreateDBStatistics();

  std::atomic<uint32_t> file_opens = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::BeforeFindTable",
      [&](void* /*arg*/) { ++file_opens; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBSecondaryTest::OpenFilesAsync:Release",
        "DBImpl::BGWorkAsyncFileOpen::Start"},
       {"DBImpl::BGWorkAsyncFileOpen:Done",
        "DBSecondaryTest::OpenFilesAsync:Done"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondary(secondary_options);
  ASSERT_EQ(0, file_opens.load());
  ASSERT_EQ(0, TestGetTickerCount(secondary_options, NO_FILE_OPENS));

  TEST_SYNC_POINT("DBSecondaryTest::OpenFilesAsync:Release");
  TEST_SYNC_POINT("DBSecondaryTest::OpenFilesAsync:Done");
  ASSERT_EQ(3, file_opens.load());
  ASSERT_EQ(3, TestGetTickerCount(secondary_options, NO_FILE_OPENS));
  VerifySecondaryValue("key", "value2");

  const uint32_t initial_file_opens = file_opens.load();
  const uint64_t initial_no_file_opens =
      TestGetTickerCount(secondary_options, NO_FILE_OPENS);
  ASSERT_OK(Put("key", "value3"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_GT(file_opens.load(), initial_file_opens);
  ASSERT_GT(TestGetTickerCount(secondary_options, NO_FILE_OPENS),
            initial_no_file_opens);
  VerifySecondaryValue("key", "value3");
}

TEST_F(DBSecondaryTest, OpenFilesAsyncNonDefaultCfCatchUp) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"cf1"}, options);
  // One open-time table in the non-default column family.
  ASSERT_OK(Put(1, "key", "v1"));
  ASSERT_OK(Flush(1));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;

  // Give the HIGH pool enough threads that holding the async opener back does
  // not block the primary's own flushes.
  const int original_high_threads =
      env_->GetBackgroundThreads(Env::Priority::HIGH);
  Defer restore_high_threads([&] {
    env_->SetBackgroundThreads(original_high_threads, Env::Priority::HIGH);
  });
  env_->SetBackgroundThreads(4, Env::Priority::HIGH);

  // Hold the background opener back so cf1's open-time table stays unpinned
  // through catch-up.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBSecondaryTest::OpenFilesAsyncNonDefaultCfCatchUp:Release",
        "DBImpl::BGWorkAsyncFileOpen::Start"},
       {"DBImpl::BGWorkAsyncFileOpen:Done",
        "DBSecondaryTest::OpenFilesAsyncNonDefaultCfCatchUp:Done"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());

  // The primary replaces cf1's open-time table and deletes it.
  ASSERT_OK(Put(1, "key", "v2"));
  ASSERT_OK(Flush(1));
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, handles_[1], nullptr, nullptr));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));

  // Before the fix, catch-up re-opened cf1's compacted-away open-time table and
  // failed with PathNotFound, latching the tailer.
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[1], "key", "v2");

  // Let the held-back opener drain before teardown.
  TEST_SYNC_POINT("DBSecondaryTest::OpenFilesAsyncNonDefaultCfCatchUp:Release");
  TEST_SYNC_POINT("DBSecondaryTest::OpenFilesAsyncNonDefaultCfCatchUp:Done");
  CloseSecondary();
}

TEST_F(DBSecondaryTest, OpenFilesAsyncRequiresSkipStatsUpdate) {
  Options options = CurrentOptions();
  options.open_files_async = true;
  options.skip_stats_update_on_db_open = false;

  ASSERT_TRUE(TryOpenSecondary(options).IsInvalidArgument());
}

TEST_F(DBSecondaryTest, OpenFilesAsyncRejectsFIFOCompaction) {
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleFIFO;
  options.open_files_async = true;
  options.skip_stats_update_on_db_open = true;

  const Status s = TryOpenSecondary(options);
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_NE(std::string::npos, s.ToString().find("FIFO compaction"));
}

TEST_F(DBSecondaryTest, OpenFilesAsyncQueuedJobCanceledDuringShutdown) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;

  const int original_high_threads =
      env_->GetBackgroundThreads(Env::Priority::HIGH);
  Defer restore_high_threads([&] {
    env_->SetBackgroundThreads(original_high_threads, Env::Priority::HIGH);
  });
  std::atomic<uint32_t> async_open_cancellations = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::UnscheduleAsyncFileOpenCallback",
      [&](void* /*arg*/) { ++async_open_cancellations; });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  for (int mode = 0; mode < 2; ++mode) {
    const bool cancel_directly = mode == 1;
    SCOPED_TRACE(cancel_directly ? "CancelAllBackgroundWork" : "Close");

    env_->SetBackgroundThreads(1, Env::Priority::HIGH);
    test::SleepingBackgroundTask sleeping_task;
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                   Env::Priority::HIGH);
    sleeping_task.WaitUntilSleeping();

    OpenSecondary(secondary_options);
    ASSERT_EQ(1U, env_->GetThreadPoolQueueLen(Env::Priority::HIGH));
    env_->SetBackgroundThreads(0, Env::Priority::HIGH);
    sleeping_task.WakeUp();
    sleeping_task.WaitUntilDone();

    std::mutex close_mutex;
    std::condition_variable close_cv;
    bool close_done = false;
    Status close_status;
    port::Thread close_thread([&] {
      if (cancel_directly) {
        CancelAllBackgroundWork(db_secondary_.get(), /*wait=*/true);
      } else {
        close_status = db_secondary_->Close();
      }
      {
        std::lock_guard<std::mutex> lock(close_mutex);
        close_done = true;
      }
      close_cv.notify_all();
    });
    bool closed_without_worker;
    {
      std::unique_lock<std::mutex> lock(close_mutex);
      closed_without_worker = close_cv.wait_for(lock, std::chrono::seconds(10),
                                                [&] { return close_done; });
    }
    if (!closed_without_worker) {
      // Let an uncanceled opener drain so a regression fails without hanging
      // the test process.
      env_->SetBackgroundThreads(1, Env::Priority::HIGH);
    }
    close_thread.join();

    ASSERT_TRUE(closed_without_worker);
    ASSERT_OK(close_status);
    ASSERT_EQ(static_cast<uint32_t>(mode + 1), async_open_cancellations.load());
    if (cancel_directly) {
      CloseSecondary();
    } else {
      db_secondary_.reset();
    }
  }
}

TEST_F(DBSecondaryTest, OpenFilesAsyncDetectsFileSizeMismatch) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  const std::string table_path =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  uint64_t table_size = 0;
  ASSERT_OK(env_->GetFileSize(table_path, &table_size));
  Close();

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;

  SyncPoint::GetInstance()->LoadDependency(
      {{"DBSecondaryTest::OpenFilesAsyncDetectsFileSizeMismatch:Release",
        "DBImpl::BGWorkAsyncFileOpen::Start"},
       {"DBImpl::BGWorkAsyncFileOpen:Done",
        "DBSecondaryTest::OpenFilesAsyncDetectsFileSizeMismatch:Done"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondary(secondary_options);
  std::unique_ptr<WritableFile> table_file;
  ASSERT_OK(env_->ReopenWritableFile(table_path, &table_file, EnvOptions()));
  ASSERT_OK(table_file->Truncate(table_size + 1));
  ASSERT_OK(table_file->Close());
  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncDetectsFileSizeMismatch:Release");
  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncDetectsFileSizeMismatch:Done");

  const Status bg_error = db_secondary_full()->TEST_GetBGError();
  ASSERT_TRUE(bg_error.IsCorruption());
  ASSERT_NE(std::string::npos,
            bg_error.ToString().find("Sst file size mismatch"));
}

TEST_F(DBSecondaryTest, OpenFilesAsyncStopsOpeningDuringShutdown) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("key", "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.max_file_opening_threads = 1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;

  std::mutex state_mutex;
  std::condition_variable state_cv;
  uint32_t file_opens = 0;
  bool allow_async_open = false;
  bool close_waiting = false;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::BeforeFindTable",
      [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        ++file_opens;
        if (file_opens == 1) {
          state_cv.notify_all();
          state_cv.wait(lock, [&] { return allow_async_open; });
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::~DBImpl:WaitJob", [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        close_waiting = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondary(secondary_options);
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&] { return file_opens == 1; });
  }

  Status close_status;
  port::Thread close_thread([&] { close_status = db_secondary_->Close(); });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&] { return close_waiting; });
    allow_async_open = true;
    state_cv.notify_all();
  }
  close_thread.join();

  ASSERT_OK(close_status);
  ASSERT_EQ(1, file_opens);
  db_secondary_.reset();
}

TEST_F(DBSecondaryTest, OpenFilesAsyncErrorDoesNotStartRecovery) {
  class CountingListener final : public EventListener {
   public:
    void OnBackgroundError(BackgroundErrorReason /*reason*/,
                           Status* bg_error) override {
      *bg_error = Status::IOError("listener-adjusted file-open error");
      ++background_errors;
    }

    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      bg_error.PermitUncheckedError();
      ++recovery_begins;
    }

    std::atomic<uint32_t> background_errors{0};
    std::atomic<uint32_t> recovery_begins{0};
  };

  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());

  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  Options secondary_options = options;
  secondary_options.env = fault_env.get();
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;
  auto listener = std::make_shared<CountingListener>();
  secondary_options.listeners.emplace_back(listener);

  SyncPoint::GetInstance()->LoadDependency(
      {{"DBSecondaryTest::OpenFilesAsyncErrorDoesNotStartRecovery:Release",
        "DBImpl::BGWorkAsyncFileOpen::Start"},
       {"DBImpl::BGWorkAsyncFileOpen:Done",
        "DBSecondaryTest::OpenFilesAsyncErrorDoesNotStartRecovery:Done"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup([&] {
    fault_fs->SetFilesystemActive(true);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondary(secondary_options);
  IOStatus error = IOStatus::IOError("injected retryable file-open error");
  error.SetRetryable(true);
  fault_fs->SetFilesystemActive(false, error);
  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncErrorDoesNotStartRecovery:Release");
  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncErrorDoesNotStartRecovery:Done");

  const Status bg_error = db_secondary_full()->TEST_GetBGError();
  ASSERT_OK(bg_error);
  ASSERT_FALSE(db_secondary_full()->TEST_IsRecoveryInProgress());
  ASSERT_EQ(1, listener->background_errors.load());
  ASSERT_EQ(0, listener->recovery_begins.load());
  std::string value;
  ASSERT_TRUE(db_secondary_->Get(ReadOptions(), "key", &value).IsIOError());
  ASSERT_OK(db_secondary_->Resume());
  fault_fs->SetFilesystemActive(true);
  VerifySecondaryValue("key", "value");
  CloseSecondary();
}

TEST_F(DBSecondaryTest, OptionsOverrideTest) {
  Options options;
  options.env = env_;
  options.preserve_internal_time_seconds = 300;
  options.compaction_readahead_size = 200;
  options.blob_compaction_readahead_size = 100;
  Reopen(options);

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }

  CompactionServiceInput input;

  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (auto& file : meta.levels[0].files) {
    ASSERT_EQ(0, meta.levels[0].level);
    input.input_files.push_back(file.name);
  }
  ASSERT_EQ(input.input_files.size(), 3);

  input.output_level = 1;
  input.options_file_number = dbfull()->GetVersionSet()->options_file_number();
  input.cf_name = kDefaultColumnFamilyName;
  ASSERT_OK(db_->GetDbIdentity(input.db_id));

  ASSERT_EQ(db_->GetOptions().compaction_readahead_size, 200);
  ASSERT_EQ(db_->GetOptions().blob_compaction_readahead_size, 100);

  Close();

  std::string compaction_input_binary;
  ASSERT_OK(input.Write(&compaction_input_binary));
  std::string compaction_result_binary;

  CompactionServiceOptionsOverride override_options;
  override_options.env = env_;
  override_options.table_factory.reset(
      NewBlockBasedTableFactory(BlockBasedTableOptions()));

  ASSERT_OK(
      StringToMap("compaction_readahead_size=8388608;"
                  "blob_compaction_readahead_size=4194304;"
                  "some_invalid_option=ignore_me;"
                  "env=this_should_not_fail;"
                  "max_open_files=100;",
                  &override_options.options_map));

  bool verified = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::OpenAndCompact::AfterOpenAsSecondary:0",
      [&](void* arg) {
        auto secondary_db = static_cast<DB*>(arg);
        auto secondary_db_options = secondary_db->GetOptions();
        // DBOption
        ASSERT_EQ(secondary_db_options.compaction_readahead_size, 8388608);
        ASSERT_EQ(secondary_db_options.max_open_files, 100);
        // CFOption
        ASSERT_EQ(secondary_db_options.blob_compaction_readahead_size, 4194304);
        verified = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(DB::OpenAndCompact(OpenAndCompactOptions(), dbname_,
                               "options_override", compaction_input_binary,
                               &compaction_result_binary, override_options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(verified);

  CompactionServiceResult result;
  ASSERT_OK(CompactionServiceResult::Read(compaction_result_binary, &result));
  ASSERT_OK(result.status);
  ASSERT_EQ(result.output_path, dbname_ + "/options_override");
}

namespace {
class TraceFileEnv : public EnvWrapper {
 public:
  explicit TraceFileEnv(Env* _target) : EnvWrapper(_target) {}
  static const char* kClassName() { return "TraceFileEnv"; }
  const char* Name() const override { return kClassName(); }

  Status NewRandomAccessFile(const std::string& f,
                             std::unique_ptr<RandomAccessFile>* r,
                             const EnvOptions& env_options) override {
    class TracedRandomAccessFile : public RandomAccessFile {
     public:
      TracedRandomAccessFile(std::unique_ptr<RandomAccessFile>&& target,
                             std::atomic<int>& counter)
          : target_(std::move(target)), files_closed_(counter) {}
      ~TracedRandomAccessFile() override {
        files_closed_.fetch_add(1, std::memory_order_relaxed);
      }
      Status Read(uint64_t offset, size_t n, Slice* result,
                  char* scratch) const override {
        return target_->Read(offset, n, result, scratch);
      }
      Status GetFileSize(uint64_t* file_size) override {
        return target_->GetFileSize(file_size);
      }

     private:
      std::unique_ptr<RandomAccessFile> target_;
      std::atomic<int>& files_closed_;
    };
    Status s = target()->NewRandomAccessFile(f, r, env_options);
    if (s.ok()) {
      r->reset(new TracedRandomAccessFile(std::move(*r), files_closed_));
    }
    return s;
  }

  int files_closed() const {
    return files_closed_.load(std::memory_order_relaxed);
  }

 private:
  std::atomic<int> files_closed_{0};
};
}  // anonymous namespace

TEST_F(DBSecondaryTest, SecondaryCloseFiles) {
  Options options;
  options.env = env_;
  options.max_open_files = 1;
  options.disable_auto_compactions = true;
  Reopen(options);
  Options options1;
  std::unique_ptr<Env> traced_env(new TraceFileEnv(env_));
  options1.env = traced_env.get();
  OpenSecondary(options1);

  // `db_secondary_` holds `traced_env` as its Env and touches it during close
  // (CloseHelper unschedules background work through env_). traced_env is a
  // local here, but db_secondary_ is a fixture member torn down later in
  // ~DBSecondaryTestBase; an early return from a failed ASSERT below would free
  // traced_env first and leave that later close calling into a destroyed Env.
  // Close the secondary now, before traced_env is destroyed, on every path.
  Defer close_secondary([this]() { CloseSecondary(); });

  const auto verify_db = [&]() {
    std::unique_ptr<Iterator> iter1(dbfull()->NewIterator(ReadOptions()));
    std::unique_ptr<Iterator> iter2(db_secondary_->NewIterator(ReadOptions()));
    for (iter1->SeekToFirst(), iter2->SeekToFirst();
         iter1->Valid() && iter2->Valid(); iter1->Next(), iter2->Next()) {
      ASSERT_EQ(iter1->key(), iter2->key());
      ASSERT_EQ(iter1->value(), iter2->value());
    }
    ASSERT_FALSE(iter1->Valid());
    ASSERT_FALSE(iter2->Valid());
    ASSERT_OK(iter1->status());
    ASSERT_OK(iter2->status());
  };

  ASSERT_OK(Put("a", "value"));
  ASSERT_OK(Put("c", "value"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  verify_db();

  ASSERT_OK(Put("b", "value"));
  ASSERT_OK(Put("d", "value"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  verify_db();

  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(2, static_cast<TraceFileEnv*>(traced_env.get())->files_closed());

  Status s = db_secondary_->SetDBOptions({{"max_open_files", "-1"}});
  ASSERT_TRUE(s.IsNotSupported());
}

TEST_F(DBSecondaryTest, OpenAsSecondaryWALTailing) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
  }
  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  ReadOptions ropts;
  ropts.verify_checksums = true;
  const auto verify_db_func = [&](const std::string& foo_val,
                                  const std::string& bar_val) {
    std::string value;
    ASSERT_OK(db_secondary_->Get(ropts, "foo", &value));
    ASSERT_EQ(foo_val, value);
    ASSERT_OK(db_secondary_->Get(ropts, "bar", &value));
    ASSERT_EQ(bar_val, value);
    Iterator* iter = db_secondary_->NewIterator(ropts);
    ASSERT_NE(nullptr, iter);
    iter->Seek("foo");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("foo", iter->key().ToString());
    ASSERT_EQ(foo_val, iter->value().ToString());
    iter->Seek("bar");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("bar", iter->key().ToString());
    ASSERT_EQ(bar_val, iter->value().ToString());
    size_t count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ++count;
    }
    ASSERT_EQ(2, count);
    delete iter;
  };

  verify_db_func("foo_value2", "bar_value2");

  ASSERT_OK(Put("foo", "new_foo_value"));
  ASSERT_OK(Put("bar", "new_bar_value"));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  verify_db_func("new_foo_value", "new_bar_value");

  ASSERT_OK(Flush());
  ASSERT_OK(Put("foo", "new_foo_value_1"));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  verify_db_func("new_foo_value_1", "new_bar_value");
}

TEST_F(DBSecondaryTest, CatchUpTailsCurrentWalWhenFutureWalExists) {
  // Goal: secondary catch-up must keep tailing the current WAL even when a
  // higher-number empty WAL is present. This reproduces the async WAL
  // precreation shape by creating a future WAL before opening the secondary,
  // then appending another write to the current WAL and catching up again.
  Options options;
  options.env = env_;
  Reopen(options);

  ASSERT_OK(Put("foo", "value0"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("foo", "value1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));

  std::unique_ptr<WalFile> current_wal;
  ASSERT_OK(db_->GetCurrentWalFile(&current_wal));
  ASSERT_NE(nullptr, current_wal);

  const uint64_t future_wal_number = current_wal->LogNumber() + 1000;
  std::unique_ptr<WritableFile> future_wal_file;
  ASSERT_OK(env_->NewWritableFile(LogFileName(dbname_, future_wal_number),
                                  &future_wal_file, EnvOptions()));
  ASSERT_OK(future_wal_file->Close());

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);

  ReadOptions read_options;
  std::string value;
  ASSERT_OK(db_secondary_->Get(read_options, "foo", &value));
  ASSERT_EQ("value1", value);

  ASSERT_OK(Put("foo", "value2"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_OK(db_secondary_->Get(read_options, "foo", &value));
  ASSERT_EQ("value2", value);
}

TEST_F(DBSecondaryTest, SecondaryTailingBugISSUE8467) {
  Options options;
  options.env = env_;
  Reopen(options);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
  }

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  const auto verify_db = [&](const std::string& foo_val,
                             const std::string& bar_val) {
    std::string value;
    ReadOptions ropts;
    Status s = db_secondary_->Get(ropts, "foo", &value);
    ASSERT_OK(s);
    ASSERT_EQ(foo_val, value);

    s = db_secondary_->Get(ropts, "bar", &value);
    ASSERT_OK(s);
    ASSERT_EQ(bar_val, value);
  };

  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    verify_db("foo_value2", "bar_value2");
  }
}

// Fixture for the catch-up rounds that fail partway through. The
// fault-injecting Env is a member, and the destructor closes the secondary
// before that member is destroyed, so the Env outlives the DB opened on it even
// when an ASSERT returns from a test early.
class DBSecondaryCatchUpFaultTest : public DBSecondaryTestBase {
 public:
  DBSecondaryCatchUpFaultTest()
      : DBSecondaryTestBase("db_secondary_catch_up_fault_test"),
        fault_fs_(
            std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem())),
        fault_env_(new CompositeEnvWrapper(env_, fault_fs_)) {}

  ~DBSecondaryCatchUpFaultTest() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
    CloseSecondary();
  }

 protected:
  std::shared_ptr<FaultInjectionTestFS> fault_fs_;
  std::unique_ptr<Env> fault_env_;
};

// A catch-up round can fail after ReadAndApply() has already advanced the
// column family's log number, here because WAL discovery fails. Later rounds
// see no new MANIFEST record for that column family, so they must still
// reconcile its active memtable against the installed Version rather than
// considering only the column families that changed in the round.
TEST_F(DBSecondaryCatchUpFaultTest, ReconcilesMemtableAfterFailedRound) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Options secondary_options;
  secondary_options.env = fault_env_.get();
  secondary_options.max_open_files = -1;
  OpenSecondaryOnWalOnlyPut(options, secondary_options);

  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Flush());

  // The round that would have reconciled the memtable fails right after the
  // MANIFEST tail has been applied, which is where the log number advances.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::FindAndRecoverLogFiles:Begin", [this](void* /*arg*/) {
        fault_fs_->SetFilesystemActive(
            false, IOStatus::IOError("injected WAL discovery failure"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(db_secondary_->TryCatchUpWithPrimary());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);

  VerifySecondaryBatchValue(db_secondary_->DefaultColumnFamily(), "foo", "v1");

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v2");
  VerifySecondaryBatchValue(db_secondary_->DefaultColumnFamily(), "foo", "v2");
}

// A round whose WAL discovery reports a purged path replays nothing, yet
// reports success. A marker still eligible for replay has not had its chance to
// resolve its prepared section, so that round must drop no recovered
// transaction, however far the watermark has moved past its prepare.
TEST_F(DBSecondaryCatchUpFaultTest,
       KeepsRecoveredTransactionAfterUnreplayedRound) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));

  Options secondary_options = options;
  secondary_options.env = fault_env_.get();
  OpenSecondaryFor2PC(secondary_options);

  std::unique_ptr<Transaction> txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t4", "k3", "v3", &txn));

  // Leave the transaction resolved and its marker's WAL purged, so any round
  // that replayed every WAL it found would drop it.
  uint64_t commit_log_number = 0;
  ASSERT_NO_FATAL_FAILURE(
      CommitAndPurgeMarkerWal(txn_db, &txn, &commit_log_number));

  // Discovery fails the way a WAL purged mid-round fails, which the round
  // reports as success after replaying nothing.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::FindAndRecoverLogFiles:Begin", [this](void* /*arg*/) {
        fault_fs_->SetFilesystemActive(
            false, IOStatus::PathNotFound("injected purged WAL"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_GT(db_secondary_full()->GetVersionSet()->min_log_number_to_keep(),
            commit_log_number);
  ASSERT_NE(nullptr, db_secondary_full()->GetRecoveredTransaction("t4"));

  // The next round replays every WAL it finds, so it may drop the transaction.
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(nullptr, db_secondary_full()->GetRecoveredTransaction("t4"));
}

// The column family's log number advances as soon as the flush record is read,
// even when the flushed file cannot be opened and no Version reflecting it can
// be installed. The active memtable then holds the only readable copy of what
// was flushed, so dropping it would turn a stale read into data loss.
TEST_F(DBSecondaryTest, KeepsMemtableWhenFlushedFileIsMissing) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondaryOnWalOnlyPut(options, secondary_options);

  // The primary flushes "v2", then its file goes away before the secondary
  // reads the MANIFEST record that adds it.
  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Flush());
  const std::string table_file =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  Close();
  const std::string aside_file = MoveFileAside(table_file);
  Defer restore_file(
      [&] { EXPECT_OK(env_->RenameFile(aside_file, table_file)); });

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  // "v1" is stale but the newest value readable here: "v2"'s file is absent
  // from the installed Version and its WAL is obsolete. Reaching "v2" needs a
  // reopen. What must not happen is the key disappearing.
  VerifySecondaryValue("foo", "v1");
}

// TryCatchUpWithPrimary() returns OK while a file that the newest MANIFEST
// state lists is missing, so the property is how a caller can tell that the
// secondary still serves an older Version.
TEST_F(DBSecondaryTest, SecondaryHasMissingFilesProperty) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_.get()));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));

  // The file of the next flush goes away before the secondary reads the
  // MANIFEST record that adds it.
  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Flush());
  const std::string table_file =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  Close();
  const std::string aside_file = MoveFileAside(table_file);
  bool restored = false;
  Defer restore_file([&] {
    if (!restored) {
      EXPECT_OK(env_->RenameFile(aside_file, table_file));
    }
  });

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(1U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  VerifySecondaryValue("foo", "v1");

  // The primary compacts the file into a new one, so the newest state no
  // longer lists it.
  ASSERT_OK(env_->RenameFile(aside_file, table_file));
  restored = true;
  Reopen(options);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));
  VerifySecondaryValue("foo", "v2");
}

// The parameter is whether the primary drops the column family whose file is
// missing. Either way, the primary then starts a new MANIFEST before the
// secondary catches up again. The new MANIFEST leaves out a dropped column
// family, so the property returns to 0. A column family that the new MANIFEST
// lists again is checked again, and its missing file keeps the value at 1.
class DBSecondaryMissingFileAcrossManifestSwitchTest
    : public DBSecondaryTestBase,
      public testing::WithParamInterface<bool> {
 public:
  DBSecondaryMissingFileAcrossManifestSwitchTest()
      : DBSecondaryTestBase(
            "db_secondary_missing_file_across_manifest_switch_test") {}
};

TEST_P(DBSecondaryMissingFileAcrossManifestSwitchTest,
       PropertyFollowsNewManifest) {
  const bool drop_column_family = GetParam();
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(1, "foo", "v1"));
  ASSERT_OK(Flush(1));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"pikachu"}, secondary_options);
  ASSERT_EQ(0U, GetSecondaryHasMissingFiles(db_secondary_.get()));

  // The file of the next flush of "pikachu" is away while the secondary reads
  // the MANIFEST record that adds it.
  ASSERT_OK(Put(1, "foo", "v2"));
  ASSERT_OK(Flush(1));
  const std::string table_file = GetNewestTableFilePath("pikachu");
  Close();
  std::string aside_file = MoveFileAside(table_file);
  bool file_is_aside = true;
  Defer restore_file([&] {
    if (file_is_aside) {
      EXPECT_OK(env_->RenameFile(aside_file, table_file));
    }
  });
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(1U, GetSecondaryHasMissingFiles(db_secondary_.get()));

  // The primary needs the file to open. Each open starts a new MANIFEST, so the
  // MANIFEST of the second open leaves out a column family that was dropped
  // after the first open.
  ASSERT_OK(env_->RenameFile(aside_file, table_file));
  file_is_aside = false;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
  if (drop_column_family) {
    ASSERT_OK(db_->DropColumnFamily(handles_[1]));
    Reopen(options);
  } else {
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
  }
  ASSERT_OK(Put("bar", "b1"));
  ASSERT_OK(Flush());
  Close();
  if (!drop_column_family) {
    aside_file = MoveFileAside(table_file);
    file_is_aside = true;
  }

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("bar", "b1");
  ASSERT_EQ(drop_column_family ? 0U : 1U,
            GetSecondaryHasMissingFiles(db_secondary_.get()));
}

INSTANTIATE_TEST_CASE_P(DBSecondaryMissingFileAcrossManifestSwitchTest,
                        DBSecondaryMissingFileAcrossManifestSwitchTest,
                        ::testing::Bool());

// Same hazard reached without any missing file of the column family's own: an
// atomic flush whose group is incomplete parks the new Version of every column
// family in the group, including those whose files are all readable, while
// their log numbers have already advanced.
TEST_F(DBSecondaryTest, KeepsMemtableWhenAtomicFlushSiblingFileIsMissing) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  CreateAndReopenWithCF({"cf1"}, options);

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  secondary_options.atomic_flush = true;
  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());

  ASSERT_OK(Put(0, "foo", "v1"));
  ASSERT_OK(Put(1, "bar", "w1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "foo", "v1");
  VerifySecondaryValue(handles_secondary_[1], "bar", "w1");

  // Both column families are flushed in one atomic group, but only the default
  // column family's file stays readable.
  ASSERT_OK(Flush({0, 1}));
  const std::string cf1_table_file = GetNewestTableFilePath("cf1");
  Close();
  const std::string aside_file = MoveFileAside(cf1_table_file);
  Defer restore_file(
      [&] { EXPECT_OK(env_->RenameFile(aside_file, cf1_table_file)); });

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  // Neither column family may lose its key. The default one has no missing
  // file of its own, but its Version is parked while the group is incomplete,
  // leaving its memtable the only source of "foo"; assert that directly too.
  ASSERT_FALSE(GetSecondaryCfd(handles_secondary_[0])->mem()->IsEmpty());
  VerifySecondaryValue(handles_secondary_[0], "foo", "v1");
  VerifySecondaryValue(handles_secondary_[1], "bar", "w1");
}

// Same hazard for a flushed file that is present and the right size but
// unreadable. With verify_sst_unique_id_in_manifest disabled nothing records it
// missing, yet opening it fails while the Version is built and that failure is
// swallowed so replay can continue, so again no Version covers the flush.
TEST_F(DBSecondaryTest, KeepsMemtableWhenFlushedFileIsCorrupt) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  secondary_options.verify_sst_unique_id_in_manifest = false;
  OpenSecondaryOnWalOnlyPut(options, secondary_options);

  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Flush());
  const std::string table_file =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  Close();
  // Corrupting the footer in place keeps the file size that the MANIFEST
  // records, which is the only thing verified without unique id verification.
  ASSERT_OK(test::CorruptFile(env_, table_file, /*offset=*/-8,
                              /*bytes_to_corrupt=*/8,
                              /*verify_checksum=*/false));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v1");
}

// The same hazard for an *immutable* memtable. RecoverLogFiles() stamps a
// memtable sealed on a WAL switch with the newer WAL, and the column family's
// log number reaches that WAL as soon as the flush record is read, so the
// watermark collecting it has to come from the installed Version too.
TEST_F(DBSecondaryTest, KeepsImmutableMemtableWhenFlushedFileIsMissing) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondaryOnWalOnlyPut(options, secondary_options);

  // Only "foo" is overwritten later, so "bar" ends up readable from nowhere
  // but this memtable once the flushed file is gone.
  ASSERT_OK(Put("bar", "w1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v1");
  VerifySecondaryValue("bar", "w1");

  // "v2" goes through the WAL, so closing the primary leaves it there for the
  // secondary to replay after the flush record. The flushed file disappears
  // before the secondary reads the MANIFEST record adding it.
  ASSERT_OK(Flush());
  const std::string table_file =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  Close();
  const std::string aside_file = MoveFileAside(table_file);
  Defer restore_file(
      [&] { EXPECT_OK(env_->RenameFile(aside_file, table_file)); });

  // This round advances the log number and seals the memtable holding both
  // keys, stamped with the new WAL. No Version covers the flush, so it must
  // survive: "v2" supersedes "foo", but nothing supersedes "bar".
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  // "bar" survives in an immutable memtable, unlike the test above.
  ASSERT_EQ(1, GetSecondaryCfd(db_secondary_->DefaultColumnFamily())
                   ->imm()
                   ->NumNotFlushed());
  VerifySecondaryValue("foo", "v2");
  VerifySecondaryValue("bar", "w1");
}

// WriteBatch::Iterate() stops at its first failure with earlier entries already
// inserted, so a batch rejected partway leaves entries from the newer WAL in
// the active memtable. The recorded WAL has to cover them, or the gate passes
// as soon as the installed Version reaches the newer WAL and drops them.
TEST_F(DBSecondaryTest, KeepsMemtableAfterPartialReplayFailure) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"cf1"}, options);

  // Rejecting writes to "cf1" on the secondary only is what fails a batch
  // partway: the default column family's entry is inserted, then "cf1" stops
  // it. The primary allows both, so it can write such a batch.
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  Options secondary_cf1_options = secondary_options;
  secondary_cf1_options.disallow_memtable_writes = true;
  std::vector<ColumnFamilyDescriptor> cf_descs;
  cf_descs.emplace_back(kDefaultColumnFamilyName, secondary_options);
  cf_descs.emplace_back("cf1", secondary_cf1_options);
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, dbname_, secondary_path_,
                                cf_descs, &handles_secondary_, &db_secondary_));
  ASSERT_EQ(2, handles_secondary_.size());

  // The hazard needs an older WAL already recorded: with no entry at all the
  // gate keeps the memtable regardless.
  ASSERT_OK(Put(0, "keep", "v1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "keep", "v1");

  // "keep" becomes file-readable and the primary moves to the WAL the rejected
  // batch below lands in.
  ASSERT_OK(Flush(0));

  {
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[0], "lost", "w1"));
    ASSERT_OK(batch.Put(handles_[1], "x", "y"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  }
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_NOK(db_secondary_->TryCatchUpWithPrimary());

  // Both column families, so that WAL goes obsolete: until it does, the reader
  // the failed round poisoned fails every later round before the gate. The new
  // file then goes missing, so no Version covers "lost".
  ASSERT_OK(Flush({0, 1}));
  const std::string table_file =
      GetNewestTableFilePath(kDefaultColumnFamilyName);
  Close();
  const std::string aside_file = MoveFileAside(table_file);
  Defer restore_file(
      [&]() { EXPECT_OK(env_->RenameFile(aside_file, table_file)); });

  // "lost" is readable only from the memtable the rejected batch wrote to, so
  // that memtable must survive.
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "keep", "v1");
  VerifySecondaryValue(handles_secondary_[0], "lost", "w1");
}

// A 2PC commit record names no column family, so
// CollectColumnFamilyIdsFromWriteBatch() reports nothing, yet MarkCommit()
// replays the prepared batch into the memtables. The recorded WAL has to
// advance anyway, or the gate drops committed data no file covers yet.
TEST_F(DBSecondaryTest, KeepsMemtableAfterTwoPhaseCommitReplay) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  // Recreate the primary as a TransactionDB so its WAL carries 2PC markers.
  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));

  // Flush so the WAL the prepared section lands in is not the one the column
  // family's log number already names.
  ASSERT_OK(db_->Put(WriteOptions(), "seed", "s"));
  ASSERT_OK(db_->Flush(FlushOptions()));

  OpenSecondaryFor2PC(options);

  // The prepared batch names the default column family, so the secondary
  // records this WAL for it, but buffers the entries instead of inserting.
  std::unique_ptr<Transaction> txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t1", "x", "2", &txn));
  ASSERT_TRUE(
      GetSecondaryCfd(db_secondary_->DefaultColumnFamily())->mem()->IsEmpty());

  // No catch-up between this write and its flush: the secondary then applies
  // the flush record first and skips replaying "z" as already flushed, which
  // advances the installed Version while leaving its memtable empty.
  ASSERT_OK(db_->Put(WriteOptions(), "z", "1"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  // Had "z" been replayed instead of skipped, this round would seal and the
  // commit below would record its own WAL, leaving nothing to get wrong.
  ColumnFamilyData* cfd_secondary =
      GetSecondaryCfd(db_secondary_->DefaultColumnFamily());
  ASSERT_TRUE(cfd_secondary->mem()->IsEmpty());
  ASSERT_EQ(0, cfd_secondary->imm()->NumNotFlushed());

  // Replaying the marker inserts "x", which no file covers.
  ASSERT_OK(txn->Commit());
  txn.reset();
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("x", "2");
}

// A secondary that observes a prepare but never its commit marker holds the
// prepared batch until close: DeleteRecoveredTransaction() runs only from
// MarkCommit() and MarkRollback(). Once the primary commits, flushes, and
// purges the WAL holding the marker nothing can resolve the batch, so a
// long-lived secondary accumulates them without bound while serving correct
// reads from the SST.
TEST_F(DBSecondaryTest, DropsRecoveredTransactionAfterCommitWalIsPurged) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));

  OpenSecondaryFor2PC(options);

  std::unique_ptr<Transaction> txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t2", "k1", "v2", &txn));

  // The primary commits and flushes, then the WAL holding the marker is purged
  // before the secondary catches up again, so the marker is never replayed.
  uint64_t commit_log_number = 0;
  ASSERT_NO_FATAL_FAILURE(
      CommitAndPurgeMarkerWal(txn_db, &txn, &commit_log_number));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("k1", "v2");
  // The drop reads the secondary's own watermark, replicated by the MANIFEST.
  ASSERT_GT(db_secondary_full()->GetVersionSet()->min_log_number_to_keep(),
            commit_log_number);
  ASSERT_EQ(nullptr, db_secondary_full()->GetRecoveredTransaction("t2"));
  ASSERT_EQ(0, db_secondary_full()->TEST_LogsWithPrepSize());
  ASSERT_EQ(0, db_secondary_full()->TEST_PreparedSectionCompletedSize());
}

// A primary can reuse a transaction name after commit unregisters it. If the
// secondary missed the old marker, it must remove that generation before
// replaying a new prepare with the same name.
TEST_F(DBSecondaryTest, ReusesTransactionNameAfterResolvedBatchIsPurged) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));
  OpenSecondaryFor2PC(options);

  std::unique_ptr<Transaction> old_txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t6", "reuse", "v1", &old_txn));
  uint64_t old_commit_log_number = 0;
  ASSERT_NO_FATAL_FAILURE(
      CommitAndPurgeMarkerWal(txn_db, &old_txn, &old_commit_log_number));

  std::unique_ptr<Transaction> new_txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t6", "reuse", "v2", &new_txn));
  // The drop, not a replayed marker, is what removed the old generation.
  ASSERT_GT(db_secondary_full()->GetVersionSet()->min_log_number_to_keep(),
            old_commit_log_number);
  DBImpl::RecoveredTransaction* recovered =
      db_secondary_full()->GetRecoveredTransaction("t6");
  ASSERT_NE(nullptr, recovered);
  ASSERT_EQ(1, recovered->batches_.size());
  VerifySecondaryValue("reuse", "v1");

  ASSERT_OK(new_txn->Commit());
  new_txn.reset();
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(nullptr, db_secondary_full()->GetRecoveredTransaction("t6"));
  VerifySecondaryValue("reuse", "v2");
  ASSERT_EQ(0, db_secondary_full()->TEST_LogsWithPrepSize());
  ASSERT_EQ(0, db_secondary_full()->TEST_PreparedSectionCompletedSize());
}

// Commit replay deletes the recovered transaction and records its prepare WAL
// as complete. A secondary never runs the primary flush and write paths that
// normally prune that tracking state, so catch-up must do it.
TEST_F(DBSecondaryTest, PrunesRecoveredTransactionTrackingAfterCommitReplay) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));
  OpenSecondaryFor2PC(options);

  std::unique_ptr<Transaction> txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t5", "k3", "v3", &txn));
  ASSERT_EQ(1, db_secondary_full()->TEST_LogsWithPrepSize());
  ASSERT_EQ(0, db_secondary_full()->TEST_PreparedSectionCompletedSize());

  ASSERT_OK(txn->Commit());
  txn.reset();
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(nullptr, db_secondary_full()->GetRecoveredTransaction("t5"));
  ASSERT_EQ(0, db_secondary_full()->TEST_LogsWithPrepSize());
  ASSERT_EQ(0, db_secondary_full()->TEST_PreparedSectionCompletedSize());
}

// A transaction whose prepare is still outstanding must be kept, no matter how
// much unrelated data the primary flushes and purges.
TEST_F(DBSecondaryTest, KeepsRecoveredTransactionWhilePrepareIsOutstanding) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));
  DBImpl* primary = static_cast_with_check<DBImpl>(db_->GetRootDB());

  OpenSecondaryFor2PC(options);

  std::unique_ptr<Transaction> txn;
  ASSERT_NO_FATAL_FAILURE(
      PrepareTransactionAndCatchUp(txn_db, "t3", "k2", "w2", &txn));
  const uint64_t prepare_log_number = primary->TEST_GetCurrentLogNumber();

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "spacer" + std::to_string(i), "s"));
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  primary->TEST_DeleteObsoleteFiles();
  ASSERT_OK(primary->TEST_WaitForPurge());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  // The watermark the drop reads stops exactly at the prepare's WAL, which is
  // what makes comparing against it with `>=` load-bearing.
  ASSERT_EQ(prepare_log_number,
            db_secondary_full()->GetVersionSet()->min_log_number_to_keep());
  ASSERT_NE(nullptr, db_secondary_full()->GetRecoveredTransaction("t3"));

  // MarkCommit() resolves it and applies the batch, so an early drop would have
  // lost "k2".
  ASSERT_OK(txn->Commit());
  txn.reset();
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(nullptr, db_secondary_full()->GetRecoveredTransaction("t3"));
  VerifySecondaryValue("k2", "w2");
}

// Once the primary flushes and drops a WAL, its files are the authority for
// that WAL's contents, but entries the secondary already replayed linger in the
// active memtable and are consulted first, shadowing the newer file value.
// Bottommost compaction rewrites the file entry's sequence number to 0, which
// makes the shadowing permanent even for a seqno-aware read path.
TEST_F(DBSecondaryTest, StaleActiveMemtableDoesNotShadowFlushedData) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondaryOnWalOnlyPut(options, secondary_options);

  // "v2" is appended to the same WAL and flushed, and that WAL is deleted
  // before the secondary reads its tail, so the memtable is stuck at "v1".
  // Before the fix Get() returned "v1" here while an iterator returned "v2",
  // which is why both read paths are checked.
  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v2");

  // A second flush gives the bottommost compaction below more than one input
  // file, so it has to rewrite rather than trivially move.
  ASSERT_OK(Put("foo", "v3"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v3");

  // Rewriting the surviving entry's sequence number to 0 puts it below any
  // residual memtable entry, which used to make the iterator go stale too.
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  ASSERT_EQ(1, live_files.size());
  ASSERT_EQ(0, live_files[0].largest_seqno);

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v3");
}

// Complements the test above: dropping the active memtable on catch-up is only
// safe for the column families whose contents the primary has flushed. A column
// family whose data still lives solely in a WAL must keep its memtable, even
// when another column family in the same WAL gets flushed.
TEST_F(DBSecondaryTest, CatchUpKeepsUnflushedWalData) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"cf1"}, options);

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());

  // Both column families write to the same WAL and neither is flushed, so the
  // secondary can only serve them from its WAL-replayed memtables.
  ASSERT_OK(Put(0, "foo", "v1"));
  ASSERT_OK(Put(1, "bar", "v1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "foo", "v1");
  VerifySecondaryValue(handles_secondary_[1], "bar", "v1");

  // Flushing only "cf1" advances that column family's log number while the WAL
  // is retained for the default column family, whose memtable must survive.
  ASSERT_OK(Flush(1));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue(handles_secondary_[0], "foo", "v1");
  VerifySecondaryValue(handles_secondary_[1], "bar", "v1");
}

namespace {
// Leaves out LOG itself (number 0), which is not an old info log.
std::set<std::string> ListFilesOfType(Env* env, const std::string& dir,
                                      FileType want) {
  std::vector<std::string> files;
  EXPECT_OK(env->GetChildren(dir, &files));
  std::set<std::string> matching;
  for (const std::string& file : files) {
    uint64_t number = 0;
    FileType type;
    if (ParseFileName(file, &number, "LOG", &type) && type == want &&
        number != 0) {
      matching.insert(file);
    }
  }
  return matching;
}
}  // namespace

TEST_F(DBSecondaryTest, CatchUpKeepsPrimaryInfoLogs) {
  Options options;
  options.env = env_;
  // Each open renames the primary's LOG to LOG.old.<timestamp>.
  for (int i = 0; i < 3; ++i) {
    Reopen(options);
  }
  const std::set<std::string> before =
      ListFilesOfType(env_, dbname_, kInfoLogFile);
  ASSERT_EQ(3, before.size());

  // A zero period would make every catch-up scan the directories.
  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.keep_log_file_num = 1;
  secondary_options.delete_obsolete_files_period_micros = 0;
  OpenSecondary(secondary_options);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(before, ListFilesOfType(env_, dbname_, kInfoLogFile));
}

TEST_F(DBSecondaryTest, DeleteFilesInRangeKeepsPrimaryInfoLogs) {
  Options options;
  options.env = env_;
  ASSERT_OK(Put("a", "v1"));
  ASSERT_OK(Flush());
  // DeleteFilesInRange() only drops files below L0.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  for (int i = 0; i < 3; ++i) {
    Reopen(options);
  }
  const std::set<std::string> before =
      ListFilesOfType(env_, dbname_, kInfoLogFile);
  ASSERT_EQ(3, before.size());

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.keep_log_file_num = 1;
  secondary_options.delete_obsolete_files_period_micros = 0;
  OpenSecondary(secondary_options);
  const Status s = DeleteFilesInRange(db_secondary_.get(),
                                      db_secondary_->DefaultColumnFamily(),
                                      nullptr, nullptr);
  ASSERT_EQ(Status::Code::kNotSupported, s.code());
  ASSERT_EQ(before, ListFilesOfType(env_, dbname_, kInfoLogFile));
}

TEST_F(DBSecondaryTest, CatchUpKeepsPrimaryWals) {
  Options options;
  options.env = env_;
  options.WAL_ttl_seconds = 3600;
  Reopen(options);
  ASSERT_OK(Put("a", "v1"));
  // Keeps the WAL that the flush makes obsolete in the primary's directory.
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "v1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  const std::string archive = ArchivalDirectory(dbname_);
  const std::set<std::string> wals = ListFilesOfType(env_, dbname_, kWalFile);
  ASSERT_EQ(2, wals.size());
  const std::set<std::string> archived =
      ListFilesOfType(env_, archive, kWalFile);

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.WAL_ttl_seconds = 1;
  secondary_options.delete_obsolete_files_period_micros = 0;
  OpenSecondary(secondary_options);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(wals, ListFilesOfType(env_, dbname_, kWalFile));
  ASSERT_EQ(archived, ListFilesOfType(env_, archive, kWalFile));
  ASSERT_OK(db_->EnableFileDeletions());
}

TEST_F(DBSecondaryTest, CatchUpKeepsPrimaryArchivedWals) {
  Options options;
  options.env = env_;
  options.WAL_ttl_seconds = 3600;
  Reopen(options);
  ASSERT_OK(Put("a", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "v1"));
  ASSERT_OK(Flush());
  // The flush job archives the WAL it made obsolete after Flush() returns.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  const std::string archive = ArchivalDirectory(dbname_);
  const std::set<std::string> archived =
      ListFilesOfType(env_, archive, kWalFile);
  ASSERT_FALSE(archived.empty());

  Options secondary_options;
  secondary_options.env = env_;
  secondary_options.WAL_ttl_seconds = 1;
  OpenSecondary(secondary_options);
  // Only a catch-up that releases obsolete SSTs reaches PurgeObsoleteFiles().
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  // Ages the archived WALs past the secondary's WAL_ttl_seconds.
  env_->SetMockSleep();
  env_->MockSleepForSeconds(2);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(archived, ListFilesOfType(env_, archive, kWalFile));
}

TEST_F(DBSecondaryTest, OpenKeepsPrimaryTrashFiles) {
  Options options;
  options.env = env_;
  // The cleanup at open covers cf_paths that are set, not the default.
  options.cf_paths.emplace_back(dbname_, std::numeric_limits<uint64_t>::max());
  options.wal_dir = alternative_wal_dir_;
  Reopen(options);
  const std::string trash = dbname_ + "/000999.sst.trash";
  const std::string wal_trash = options.wal_dir + "/000999.log.trash";
  ASSERT_OK(WriteStringToFile(env_, "", trash, /*should_sync=*/false));
  ASSERT_OK(WriteStringToFile(env_, "", wal_trash, /*should_sync=*/false));

  Options secondary_options = options;
  OpenSecondary(secondary_options);
  ASSERT_OK(env_->FileExists(trash));
  ASSERT_OK(env_->FileExists(wal_trash));
  CloseSecondary();

  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_OK(env_->FileExists(trash));
  ASSERT_OK(env_->FileExists(wal_trash));
}

TEST_F(DBSecondaryTest, ConcurrentCatchUpWaitsAcrossUnlockedManifestWork) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("key", "old"));
  ASSERT_OK(Flush());
  options.max_open_files = -1;
  OpenSecondary(options);
  ASSERT_OK(Put("key", "new"));
  ASSERT_OK(Flush());

  std::mutex gate_mutex;
  std::condition_variable gate_cv;
  bool paused = false;
  bool release = false;
  unsigned attempts = 0;
  std::atomic<bool> second_completed{false};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(
      "DBImplSecondary::TryCatchUpWithPrimary:BeforeCatchUpLock", [&](void*) {
        std::lock_guard<std::mutex> lock(gate_mutex);
        ++attempts;
        gate_cv.notify_all();
      });
  sync_point->SetCallBack("ManifestTailer::DecodeVersionEdit:Unlocked",
                          [&](void*) {
                            std::unique_lock<std::mutex> lock(gate_mutex);
                            if (paused) {
                              return;
                            }
                            paused = true;
                            gate_cv.notify_all();
                            gate_cv.wait(lock, [&] { return release; });
                          });
  sync_point->EnableProcessing();
  Status first_status;
  Status second_status;
  port::Thread first(
      [&] { first_status = db_secondary_->TryCatchUpWithPrimary(); });
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    gate_cv.wait(lock, [&] { return paused; });
  }
  port::Thread second([&] {
    second_status = db_secondary_->TryCatchUpWithPrimary();
    second_completed.store(true);
  });
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    gate_cv.wait(lock, [&] { return attempts == 2; });
    EXPECT_FALSE(second_completed.load());
    release = true;
    gate_cv.notify_all();
  }
  first.join();
  second.join();
  sync_point->DisableProcessing();
  sync_point->ClearAllCallBacks();
  ASSERT_OK(first_status);
  ASSERT_OK(second_status);
  VerifySecondaryValue("key", "new");
}

// A catch-up releases the DB mutex while it decodes a MANIFEST record. Close()
// and the destructor destroy the VersionSet that the catch-up uses. So when one
// of them starts at this moment, it must take the catch-up mutex, which it gets
// only after the catch-up has ended.
TEST_F(DBSecondaryTest, CloseAndDestructorWaitForRunningCatchUp) {
  Options options = CurrentOptions();
  options.env = env_;
  options.disable_auto_compactions = true;
  Reopen(options);
  options.max_open_files = -1;

  for (const bool call_close : {true, false}) {
    SCOPED_TRACE(call_close ? "Close()" : "destructor");
    OpenSecondary(options);
    // Gives the catch-up a MANIFEST record to decode.
    ASSERT_OK(Put("key", "value"));
    ASSERT_OK(Flush());

    std::mutex gate_mutex;
    std::condition_variable gate_cv;
    bool catch_up_paused = false;
    bool close_started = false;
    bool catch_up_returned = false;
    bool close_holds_mutex = false;
    const std::string prefix = call_close
                                   ? "DBImplSecondary::CloseImpl:"
                                   : "DBImplSecondary::~DBImplSecondary:";
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    // Pauses the catch-up until the close has started.
    sync_point->SetCallBack("ManifestTailer::DecodeVersionEdit:Unlocked",
                            [&](void*) {
                              std::unique_lock<std::mutex> lock(gate_mutex);
                              catch_up_paused = true;
                              gate_cv.notify_all();
                              gate_cv.wait(lock, [&] { return close_started; });
                            });
    sync_point->SetCallBack(prefix + "BeforeCatchUpLock", [&](void*) {
      std::lock_guard<std::mutex> lock(gate_mutex);
      close_started = true;
      gate_cv.notify_all();
    });
    // The close waits here until the catch-up has returned. So a close that
    // does not take the mutex fails the check below, and never destroys a
    // VersionSet that the catch-up still uses. Another thread calls try_lock(),
    // because a thread must not call it on a mutex that it holds.
    sync_point->SetCallBack(prefix + "AfterCatchUpLock", [&](void* arg) {
      auto* const catch_up_mutex = static_cast<std::mutex*>(arg);
      std::unique_lock<std::mutex> lock(gate_mutex);
      gate_cv.wait(lock, [&] { return catch_up_returned; });
      port::Thread prober([&] {
        close_holds_mutex = !catch_up_mutex->try_lock();
        if (!close_holds_mutex) {
          catch_up_mutex->unlock();
        }
      });
      prober.join();
    });
    sync_point->EnableProcessing();

    Status catch_up_status;
    DB* const secondary = db_secondary_.get();
    port::Thread catch_up_thread([&] {
      catch_up_status = secondary->TryCatchUpWithPrimary();
      std::lock_guard<std::mutex> lock(gate_mutex);
      // Also set here, so that the test does not hang if the catch-up fails
      // before it decodes a record.
      catch_up_paused = true;
      catch_up_returned = true;
      gate_cv.notify_all();
    });
    {
      std::unique_lock<std::mutex> lock(gate_mutex);
      gate_cv.wait(lock, [&] { return catch_up_paused; });
    }
    Status close_status;
    if (call_close) {
      close_status = db_secondary_->Close();
    } else {
      db_secondary_.reset();
    }
    catch_up_thread.join();
    sync_point->DisableProcessing();
    sync_point->ClearAllCallBacks();
    db_secondary_.reset();

    ASSERT_OK(catch_up_status);
    ASSERT_OK(close_status);
    ASSERT_TRUE(close_holds_mutex);
  }
}

TEST_F(DBSecondaryTest, NewIteratorsConsistentViewDuringCatchUp) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"cf1"}, options);

  ASSERT_OK(Put(0, "key", "old"));
  ASSERT_OK(Put(1, "key", "old"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());

  WriteOptions write_options;
  write_options.disableWAL = true;
  ASSERT_OK(db_->Put(write_options, handles_[0], "key", "new"));
  ASSERT_OK(db_->Put(write_options, handles_[1], "key", "new"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[0], nullptr, nullptr));
  ASSERT_OK(
      db_->CompactRange(CompactRangeOptions(), handles_[1], nullptr, nullptr));

  Status catch_up_status;
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplSecondary::TryCatchUpWithPrimary:BeforePublishReadView",
       "DBImplSecondary::NewIterators:AfterLoadReadView"},
      {"DBImplSecondary::NewIterators:AfterLoadReadView",
       "DBImplSecondary::TryCatchUpWithPrimary:AllowPublishReadView"},
  });
  SyncPoint::GetInstance()->EnableProcessing();

  port::Thread catch_up_thread(
      [&]() { catch_up_status = db_secondary_->TryCatchUpWithPrimary(); });

  std::vector<Iterator*> iterators;
  const Status new_iterators_status = db_secondary_->NewIterators(
      ReadOptions(), handles_secondary_, &iterators);
  catch_up_thread.join();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearTrace();

  std::vector<std::unique_ptr<Iterator>> owned_iterators;
  owned_iterators.reserve(iterators.size());
  for (Iterator* iterator : iterators) {
    owned_iterators.emplace_back(iterator);
  }

  ASSERT_OK(catch_up_status);
  ASSERT_OK(new_iterators_status);
  ASSERT_EQ(2, owned_iterators.size());
  for (const auto& iterator : owned_iterators) {
    iterator->Seek("key");
    ASSERT_OK(iterator->status());
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ("old", iterator->value());
  }

  VerifySecondaryValue(handles_secondary_[0], "key", "new");
  VerifySecondaryValue(handles_secondary_[1], "key", "new");
}

TEST_F(DBSecondaryTest, RetiredReadViewIsNotReclaimedByReader) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"cf1"}, options);

  ASSERT_OK(Put(0, "key", "old"));
  ASSERT_OK(Put(1, "key", "old"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, secondary_options);

  WriteOptions write_options;
  write_options.disableWAL = true;
  ASSERT_OK(db_->Put(write_options, handles_[1], "key", "new"));
  ASSERT_OK(Flush(1));

  std::mutex state_mutex;
  std::condition_variable state_cv;
  bool reader_loaded = false;
  bool allow_reader = false;
  bool second_catch_up_locked = false;
  bool reader_done = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterators:AfterLoadReadView", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        reader_loaded = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reader; });
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status reader_status;
  std::vector<Iterator*> iterators;
  port::Thread reader_thread([&]() {
    reader_status = db_secondary_->NewIterators(
        ReadOptions(), {handles_secondary_[0]}, &iterators);
    std::lock_guard<std::mutex> lock(state_mutex);
    reader_done = true;
    state_cv.notify_all();
  });

  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return reader_loaded; });
  }
  const Status first_catch_up_status = db_secondary_->TryCatchUpWithPrimary();

  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::TryCatchUpWithPrimary:BeforePublishReadView",
      [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        second_catch_up_locked = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return reader_done; });
      });
  Status second_catch_up_status;
  port::Thread second_catch_up_thread([&]() {
    second_catch_up_status = db_secondary_->TryCatchUpWithPrimary();
  });

  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return second_catch_up_locked; });
    allow_reader = true;
    state_cv.notify_all();
  }

  reader_thread.join();
  second_catch_up_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::vector<std::unique_ptr<Iterator>> owned_iterators;
  owned_iterators.reserve(iterators.size());
  for (Iterator* iterator : iterators) {
    owned_iterators.emplace_back(iterator);
  }
  ASSERT_OK(first_catch_up_status);
  ASSERT_OK(second_catch_up_status);
  ASSERT_OK(reader_status);
  ASSERT_EQ(1U, owned_iterators.size());
  owned_iterators[0]->Seek("key");
  ASSERT_OK(owned_iterators[0]->status());
  ASSERT_TRUE(owned_iterators[0]->Valid());
  ASSERT_EQ("old", owned_iterators[0]->value());
}

TEST_F(DBSecondaryTest, RefreshIterator) {
  Options options;
  options.env = env_;
  Reopen(options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  std::unique_ptr<Iterator> it(db_secondary_->NewIterator(ReadOptions()));
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));

    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    if (0 == i) {
      it->Seek("foo");
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());

      ASSERT_OK(it->Refresh());

      it->Seek("foo");
      ASSERT_OK(it->status());
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ("foo", it->key());
      ASSERT_EQ("foo_value0", it->value());
    } else {
      it->Seek("foo");
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ("foo", it->key());
      ASSERT_EQ("foo_value" + std::to_string(i - 1), it->value());
      ASSERT_OK(it->status());

      ASSERT_OK(it->Refresh());

      it->Seek("foo");
      ASSERT_OK(it->status());
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ("foo", it->key());
      ASSERT_EQ("foo_value" + std::to_string(i), it->value());
    }
  }
}

TEST_F(DBSecondaryTest, OpenWithNonExistColumnFamily) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"pikachu"}, options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  std::vector<ColumnFamilyDescriptor> cf_descs;
  cf_descs.emplace_back(kDefaultColumnFamilyName, options1);
  cf_descs.emplace_back("pikachu", options1);
  cf_descs.emplace_back("eevee", options1);
  Status s = DB::OpenAsSecondary(options1, dbname_, secondary_path_, cf_descs,
                                 &handles_secondary_, &db_secondary_);
  ASSERT_NOK(s);
}

TEST_F(DBSecondaryTest, OpenWithSubsetOfColumnFamilies) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"pikachu"}, options);
  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);
  ASSERT_EQ(0, handles_secondary_.size());
  ASSERT_NE(nullptr, db_secondary_.get());

  ASSERT_OK(Put(0 /*cf*/, "foo", "foo_value"));
  ASSERT_OK(Put(1 /*cf*/, "foo", "foo_value"));
  ASSERT_OK(Flush(0 /*cf*/));
  ASSERT_OK(Flush(1 /*cf*/));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ReadOptions ropts;
  ropts.verify_checksums = true;
  std::string value;
  ASSERT_OK(db_secondary_->Get(ropts, "foo", &value));
  ASSERT_EQ("foo_value", value);
}

TEST_F(DBSecondaryTest, SwitchToNewManifestDuringOpen) {
  Options options;
  options.env = env_;
  Reopen(options);
  Close();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->LoadDependency(
      {{"ReactiveVersionSet::MaybeSwitchManifest:AfterGetCurrentManifestPath:0",
        "VersionSet::ProcessManifestWrites:BeforeNewManifest"},
       {"DBImpl::Open:AfterDeleteFiles",
        "ReactiveVersionSet::MaybeSwitchManifest:AfterGetCurrentManifestPath:"
        "1"}});
  SyncPoint::GetInstance()->EnableProcessing();

  port::Thread ro_db_thread([&]() {
    Options options1;
    options1.env = env_;
    options1.max_open_files = -1;
    Status s = TryOpenSecondary(options1);
    ASSERT_TRUE(s.IsTryAgain());

    // Try again
    OpenSecondary(options1);
    CloseSecondary();
  });
  Reopen(options);
  ro_db_thread.join();
}

TEST_F(DBSecondaryTest, CatchUpAfterInitialRecoveryFindsOnlyMissingFiles) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.max_manifest_file_size = 1;
  options.max_manifest_space_amp_pct = 0;
  Reopen(options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  // Start recovery from a manifest snapshot containing the old SST.
  Reopen(options);
  const std::string old_table =
      GetNewestTableFilePath(kDefaultColumnFamilyName);

  bool rewritten = false;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:Begin1",
      [&](void*) {
        if (rewritten) {
          return;
        }
        rewritten = true;
        // Replace the snapshot's SST before the secondary applies it.
        ASSERT_OK(Put("foo", "v2"));
        ASSERT_OK(Flush());
        CompactRangeOptions compact_options;
        compact_options.bottommost_level_compaction =
            BottommostLevelCompaction::kForce;
        ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
        // CompactRange() can return before the compaction thread purges
        // the obsolete files, and TEST_WaitForPurge() only waits for the
        // separate purge thread. Wait for both.
        WaitForCompactOptions wait_options;
        wait_options.wait_for_purge = true;
        ASSERT_OK(dbfull()->WaitForCompact(wait_options));
        const Status old_table_status = env_->FileExists(old_table);
        ASSERT_TRUE(old_table_status.IsNotFound())
            << old_table_status.ToString();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_points([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);
  ASSERT_TRUE(rewritten);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("foo", "v2");
}

TEST_F(DBSecondaryTest, CatchUpKeepsViewWhenNewManifestListsDeletedFiles) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.max_manifest_file_size = 1;
  options.max_manifest_space_amp_pct = 0;
  const std::string cf_name = "pikachu";
  CreateAndReopenWithCF({cf_name}, options);
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "foo", "v1"));
    ASSERT_OK(Flush(cf));
  }

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({cf_name}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());

  // Roll the MANIFEST past the one the secondary opened.
  std::vector<std::string> newest_tables;
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "bar", "v1"));
    ASSERT_OK(Flush(cf));
  }
  for (const std::string& name : {kDefaultColumnFamilyName, cf_name}) {
    newest_tables.push_back(GetNewestTableFilePath(name));
  }

  bool compacted = false;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:Begin1",
      [&](void*) {
        if (compacted) {
          return;
        }
        compacted = true;
        // Delete every file the new MANIFEST lists before the secondary
        // applies its snapshot, recording the deletions in a newer MANIFEST.
        CompactRangeOptions compact_options;
        compact_options.bottommost_level_compaction =
            BottommostLevelCompaction::kForce;
        for (auto* handle : handles_) {
          ASSERT_OK(
              db_->CompactRange(compact_options, handle, nullptr, nullptr));
        }
        // CompactRange() can return before the compaction thread purges
        // the obsolete files, and TEST_WaitForPurge() only waits for the
        // separate purge thread. Wait for both.
        WaitForCompactOptions wait_options;
        wait_options.wait_for_purge = true;
        ASSERT_OK(dbfull()->WaitForCompact(wait_options));
        for (const std::string& table : newest_tables) {
          const Status table_status = env_->FileExists(table);
          ASSERT_TRUE(table_status.IsNotFound()) << table_status.ToString();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_points([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_TRUE(compacted);
  for (auto* handle : handles_secondary_) {
    VerifySecondaryValue(handle, "foo", "v1");
  }

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  for (auto* handle : handles_secondary_) {
    VerifySecondaryValue(handle, "foo", "v1");
    VerifySecondaryValue(handle, "bar", "v1");
  }
}

namespace {
// Table cache keys are file numbers; see GetSliceForFileNumber() in
// db/table_cache.cc.
std::set<uint64_t> TableCacheFileNumbers(Cache* cache) {
  std::set<uint64_t> numbers;
  cache->ApplyToAllEntries(
      [&numbers](const Slice& key, Cache::ObjectPtr, size_t,
                 const Cache::CacheItemHelper*) {
        ASSERT_EQ(sizeof(uint64_t), key.size());
        uint64_t number = 0;
        std::memcpy(&number, key.data(), sizeof(number));
        numbers.insert(number);
      },
      {});
  return numbers;
}

std::set<uint64_t> LiveTableFileNumbers(DB* db) {
  std::vector<LiveFileMetaData> files;
  db->GetLiveFilesMetaData(&files);
  std::set<uint64_t> numbers;
  for (const auto& file : files) {
    numbers.insert(file.file_number);
  }
  return numbers;
}
}  // anonymous namespace

// Catch-up caches a reader for each SST whose unique ID it verifies. Normally
// the obsolete-file purge evicts the reader after the last Version referencing
// that SST is released. Here each round flushes and compacts before catch-up
// and leaves all SSTs on disk. Catch-up builds no intermediate Version, so
// only UnrefFile() can evict readers for SSTs both added and deleted that
// round.
class DBSecondaryTableCacheTest : public DBSecondaryTestBase {
 public:
  DBSecondaryTableCacheTest()
      : DBSecondaryTestBase("db_secondary_table_cache_test") {}

 protected:
  void OpenPrimaryAndSecondary() {
    Options options;
    options.env = env_;
    options.disable_auto_compactions = true;
    ASSERT_OK(TryReopen(options));

    // Verify unique IDs to open each added SST, keep its reader cached, and
    // count those opens in NO_FILE_OPENS.
    Options secondary_options;
    secondary_options.env = env_;
    secondary_options.max_open_files = -1;
    secondary_options.verify_sst_unique_id_in_manifest = true;
    secondary_options.statistics = CreateDBStatistics();
    ASSERT_OK(TryOpenSecondary(secondary_options));

    // Keep obsolete SSTs available to open, as if catch-up won the race
    // against the primary's purge.
    ASSERT_OK(db_->DisableFileDeletions());
  }

  // CompactRange() merges the two flush outputs into the last level. kForce
  // then rewrites that level, so the round adds four SSTs and leaves one live.
  void FlushTwiceAndCompact(int round) {
    const std::string value = "v" + std::to_string(round);
    ASSERT_OK(Put("a", value));
    ASSERT_OK(Put("c", value));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("b", value));
    ASSERT_OK(Put("c", value + "c"));
    ASSERT_OK(Flush());
    ASSERT_EQ(2, NumTableFilesAtLevel(0));

    CompactRangeOptions compact_options;
    compact_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
    ASSERT_EQ(1, LiveTableFileNumbers(db_.get()).size());
  }

  void VerifySecondaryRound(int round) {
    const std::string value = "v" + std::to_string(round);
    VerifySecondaryValue("a", value);
    VerifySecondaryValue("b", value);
    VerifySecondaryValue("c", value + "c");
  }
};

TEST_F(DBSecondaryTableCacheTest, CatchUpEvictsFilesAddedAndDeleted) {
  // After round 0, also check that the purge evicts the previous round's
  // live SST when the secondary releases its Version.
  constexpr int kRounds = 5;
  // Unique-ID verification opens all four SSTs added in the round, including
  // the intermediate compaction output.
  constexpr uint64_t kMinFileOpensPerRound = 4;
  ASSERT_NO_FATAL_FAILURE(OpenPrimaryAndSecondary());
  const Options secondary_options = db_secondary_->GetOptions();
  Cache* cache = db_secondary_full()->TEST_table_cache();
  for (int round = 0; round < kRounds; ++round) {
    SCOPED_TRACE("round " + std::to_string(round));
    ASSERT_NO_FATAL_FAILURE(FlushTwiceAndCompact(round));

    const uint64_t file_opens =
        TestGetTickerCount(secondary_options, NO_FILE_OPENS);
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    // This aggregate count guards against a vacuous cache check: if catch-up
    // opened only the live SST, no obsolete reader would need to be evicted.
    ASSERT_GE(TestGetTickerCount(secondary_options, NO_FILE_OPENS) - file_opens,
              kMinFileOpensPerRound);
    ASSERT_NO_FATAL_FAILURE(VerifySecondaryRound(round));
    ASSERT_EQ(LiveTableFileNumbers(db_secondary_.get()),
              TableCacheFileNumbers(cache));
  }
}

// Makes the MANIFEST files opened while a cap is set appear to end after `cap`
// bytes until the cap is lifted, as a file system can show a new MANIFEST
// before all of it is visible.
class CappedManifestFS : public FileSystemWrapper {
 public:
  explicit CappedManifestFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  static const char* kClassName() { return "CappedManifestFS"; }
  const char* Name() const override { return kClassName(); }

  // A cap of 0 lifts it.
  void SetCap(uint64_t cap) { cap_.store(cap); }

  IOStatus NewSequentialFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    IOStatus s = target()->NewSequentialFile(fname, file_opts, result, dbg);
    uint64_t number = 0;
    FileType type = kWalFile;
    if (s.ok() && cap_.load() > 0 &&
        ParseFileName(fname.substr(fname.find_last_of('/') + 1), &number,
                      &type) &&
        type == kDescriptorFile) {
      *result = std::make_unique<CappedFile>(std::move(*result), &cap_);
    }
    return s;
  }

 private:
  class CappedFile : public FSSequentialFileOwnerWrapper {
   public:
    CappedFile(std::unique_ptr<FSSequentialFile>&& target,
               const std::atomic<uint64_t>* cap)
        : FSSequentialFileOwnerWrapper(std::move(target)), cap_(cap) {}

    IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                  char* scratch, IODebugContext* dbg) override {
      const uint64_t cap = cap_->load();
      if (cap > 0) {
        n = static_cast<size_t>(
            std::min<uint64_t>(n, cap - std::min(cap, offset_)));
      }
      IOStatus s =
          FSSequentialFileOwnerWrapper::Read(n, options, result, scratch, dbg);
      if (s.ok()) {
        offset_ += result->size();
      }
      return s;
    }

   private:
    const std::atomic<uint64_t>* const cap_;
    uint64_t offset_ = 0;
  };

  std::atomic<uint64_t> cap_{0};
};

// The destructor closes the secondary before the capped Env it was opened on is
// destroyed.
class DBSecondaryPartialManifestTest : public DBSecondaryTestBase {
 public:
  DBSecondaryPartialManifestTest()
      : DBSecondaryTestBase("db_secondary_partial_manifest_test"),
        capped_fs_(std::make_shared<CappedManifestFS>(env_->GetFileSystem())),
        capped_env_(new CompositeEnvWrapper(env_, capped_fs_)) {}

  ~DBSecondaryPartialManifestTest() override { CloseSecondary(); }

 protected:
  static Options PrimaryOptions(Env* env) {
    Options options;
    options.env = env;
    options.disable_auto_compactions = true;
    options.max_manifest_file_size = 1;
    options.max_manifest_space_amp_pct = 0;
    return options;
  }

  Options SecondaryOptions(const Options& primary_options) const {
    Options options = primary_options;
    options.env = capped_env_.get();
    options.max_open_files = -1;
    return options;
  }

  // Returns the offset where the first record adding a column family ends in
  // the primary's current MANIFEST.
  uint64_t EndOfFirstColumnFamilyAddRecord() {
    for (const ManifestRecord& record : ReadPrimaryManifestRecords()) {
      if (record.edit.IsColumnFamilyAdd()) {
        return record.end_offset;
      }
    }
    ADD_FAILURE() << "No column family add record in the primary's MANIFEST";
    return 0;
  }

  std::shared_ptr<CappedManifestFS> capped_fs_;
  std::unique_ptr<Env> capped_env_;
};

// With the parameter false, catch-up sees no record of the new MANIFEST, so the
// default column family has not been listed. With it true, catch-up sees the
// records up to the one adding "pikachu", which has not been listed.
class DBSecondaryManifestCutTest : public DBSecondaryPartialManifestTest,
                                   public testing::WithParamInterface<bool> {};

TEST_P(DBSecondaryManifestCutTest, CatchUpKeepsViewOfColumnFamilyNotListed) {
  const Options options = PrimaryOptions(env_);
  const std::string cf_name = "pikachu";
  CreateAndReopenWithCF({cf_name}, options);
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "foo", "v1"));
    ASSERT_OK(Flush(cf));
  }
  OpenSecondaryWithColumnFamilies({cf_name}, SecondaryOptions(options));
  ASSERT_EQ(2, handles_secondary_.size());

  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "bar", "v1"));
    ASSERT_OK(Flush(cf));
  }
  capped_fs_->SetCap(GetParam() ? EndOfFirstColumnFamilyAddRecord() : 1);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  for (auto* handle : handles_secondary_) {
    VerifySecondaryValue(handle, "foo", "v1");
  }

  capped_fs_->SetCap(0);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  for (auto* handle : handles_secondary_) {
    VerifySecondaryValue(handle, "foo", "v1");
    VerifySecondaryValue(handle, "bar", "v1");
  }
}

INSTANTIATE_TEST_CASE_P(DBSecondaryManifestCutTest, DBSecondaryManifestCutTest,
                        ::testing::Bool());

// Catch-up sees the new MANIFEST only up to the record adding "pikachu". The
// primary then drops "pikachu", so no later MANIFEST lists it, and atomically
// flushes the other column families.
TEST_F(DBSecondaryPartialManifestTest,
       CatchUpReleasesColumnFamilyDroppedBeforeItWasListed) {
  Options options = PrimaryOptions(env_);
  options.atomic_flush = true;
  CreateAndReopenWithCF({"pikachu", "eevee"}, options);
  for (int cf : {0, 1, 2}) {
    ASSERT_OK(Put(cf, "foo", "v1"));
  }
  ASSERT_OK(Flush({0, 1, 2}));
  OpenSecondaryWithColumnFamilies({"pikachu", "eevee"},
                                  SecondaryOptions(options));
  ASSERT_EQ(3, handles_secondary_.size());

  for (int cf : {0, 1, 2}) {
    ASSERT_OK(Put(cf, "bar", "v1"));
  }
  ASSERT_OK(Flush({0, 1, 2}));
  capped_fs_->SetCap(EndOfFirstColumnFamilyAddRecord());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  capped_fs_->SetCap(0);

  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  for (int cf : {0, 2}) {
    ASSERT_OK(Put(cf, "baz", "v1", no_wal));
  }
  ASSERT_OK(Flush({0, 2}));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  for (auto* handle : {handles_secondary_[0], handles_secondary_[2]}) {
    VerifySecondaryValue(handle, "baz", "v1");
  }
}

// Makes MANIFEST reads fail while armed, as a remote file system can fail
// reads for a short time.
class FailingManifestReadFS : public FileSystemWrapper {
 public:
  explicit FailingManifestReadFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  static const char* kClassName() { return "FailingManifestReadFS"; }
  const char* Name() const override { return kClassName(); }

  // Lets `reads_that_succeed` more MANIFEST reads succeed, then fails every
  // later MANIFEST read until Disarm().
  void FailReadsAfter(int reads_that_succeed) {
    fail_offset_.store(kAnyOffset);
    reads_that_succeed_.store(reads_that_succeed);
    armed_.store(true);
  }

  // Fails every MANIFEST read that starts at `offset` in the file, until
  // Disarm().
  void FailReadsAt(uint64_t offset) {
    reads_that_succeed_.store(0);
    fail_offset_.store(offset);
    armed_.store(true);
  }

  void Disarm() { armed_.store(false); }
  int failed_reads() const { return failed_reads_.load(); }

  IOStatus NewSequentialFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    IOStatus s = target()->NewSequentialFile(fname, file_opts, result, dbg);
    if (s.ok() && test::GetFileType(fname) == kDescriptorFile) {
      *result = std::make_unique<FailingFile>(std::move(*result), this);
    }
    return s;
  }

 private:
  static constexpr uint64_t kAnyOffset = std::numeric_limits<uint64_t>::max();

  class FailingFile : public FSSequentialFileOwnerWrapper {
   public:
    FailingFile(std::unique_ptr<FSSequentialFile>&& target,
                FailingManifestReadFS* fs)
        : FSSequentialFileOwnerWrapper(std::move(target)), fs_(fs) {}

    IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                  char* scratch, IODebugContext* dbg) override {
      if (fs_->ShouldFailRead(offset_)) {
        *result = Slice();
        return IOStatus::IOError("Injected MANIFEST read error");
      }
      IOStatus s =
          FSSequentialFileOwnerWrapper::Read(n, options, result, scratch, dbg);
      if (s.ok()) {
        offset_ += result->size();
      }
      return s;
    }

    IOStatus Skip(uint64_t n) override {
      IOStatus s = FSSequentialFileOwnerWrapper::Skip(n);
      if (s.ok()) {
        offset_ += n;
      }
      return s;
    }

   private:
    FailingManifestReadFS* const fs_;
    // The offset in the file where the next read starts.
    uint64_t offset_ = 0;
  };

  bool ShouldFailRead(uint64_t offset) {
    if (!armed_.load()) {
      return false;
    }
    const uint64_t fail_offset = fail_offset_.load();
    if (fail_offset != kAnyOffset) {
      if (offset != fail_offset) {
        return false;
      }
    } else if (reads_that_succeed_.load() > 0) {
      reads_that_succeed_.fetch_sub(1);
      return false;
    }
    failed_reads_.fetch_add(1);
    return true;
  }

  std::atomic<bool> armed_{false};
  std::atomic<uint64_t> fail_offset_{kAnyOffset};
  std::atomic<int> reads_that_succeed_{0};
  std::atomic<int> failed_reads_{0};
};

// The destructor closes the secondary before the Env it was opened on is
// destroyed.
class DBSecondaryManifestReadErrorTest : public DBSecondaryTestBase {
 public:
  DBSecondaryManifestReadErrorTest()
      : DBSecondaryTestBase("db_secondary_manifest_read_error_test"),
        failing_fs_(
            std::make_shared<FailingManifestReadFS>(env_->GetFileSystem())),
        failing_env_(new CompositeEnvWrapper(env_, failing_fs_)) {}

  ~DBSecondaryManifestReadErrorTest() override { CloseSecondary(); }

 protected:
  // Opens the secondary on the failing file system, with the default column
  // family and `cf_names`.
  void OpenSecondaryOnFailingFs(const Options& options,
                                const std::vector<std::string>& cf_names) {
    Options secondary_options = options;
    secondary_options.env = failing_env_.get();
    secondary_options.max_open_files = -1;
    OpenSecondaryWithColumnFamilies(cf_names, secondary_options);
  }

  // Flushes the column families `cfs` together `num_flushes` times. Flush `i`
  // writes the key LongKey(key_size, i) and "foo"="v<i + 2>" to each of them.
  // The long key is the largest key of each new table file, so each MANIFEST
  // record that a flush adds is longer than `key_size` bytes.
  void FlushWithLongKeys(const std::vector<int>& cfs, int num_flushes,
                         size_t key_size) {
    for (int i = 0; i < num_flushes; ++i) {
      for (int cf : cfs) {
        ASSERT_OK(Put(cf, LongKey(key_size, i), "v"));
        ASSERT_OK(Put(cf, "foo", "v" + std::to_string(i + 2)));
      }
      ASSERT_OK(Flush(cfs));
    }
  }

  // Checks that the secondary reads every key that
  // FlushWithLongKeys(cfs, num_flushes, key_size) wrote, so that a record that
  // catch-up skipped makes the check fail.
  void VerifySecondaryHasFlushes(const std::vector<int>& cfs, int num_flushes,
                                 size_t key_size) {
    for (int cf : cfs) {
      for (int i = 0; i < num_flushes; ++i) {
        VerifySecondaryValue(handles_secondary_[cf], LongKey(key_size, i), "v");
      }
      VerifySecondaryValue(handles_secondary_[cf], "foo",
                           "v" + std::to_string(num_flushes + 1));
    }
  }

  static std::string LongKey(size_t key_size, int i) {
    std::string key = "k" + std::to_string(i);
    key.resize(key_size, 'k');
    return key;
  }

  std::shared_ptr<FailingManifestReadFS> failing_fs_;
  std::unique_ptr<Env> failing_env_;
};

enum class ManifestReadFailure {
  // The failed read continues the log block that the secondary read in part at
  // its last EOF. The MANIFEST reader does not report it.
  kUnreported,
  // The first read succeeds, and the failed read starts the next block. The
  // MANIFEST reader reports it.
  kReported,
  // As kUnreported, and the two calls after the failed one fail too.
  kFailedRetries,
  // As kReported, and the primary starts a new MANIFEST before the next call.
  // The new reader shares the status that holds the reported error.
  kManifestSwitch,
};

class DBSecondaryManifestReadFailureTest
    : public DBSecondaryManifestReadErrorTest,
      public testing::WithParamInterface<ManifestReadFailure> {};

TEST_P(DBSecondaryManifestReadFailureTest,
       CatchUpResumesAfterManifestReadError) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName}, options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  OpenSecondaryOnFailingFs(options, /*cf_names=*/{});
  VerifySecondaryValue("foo", "v1");

  // Each of the 40 MANIFEST records is longer than 1000 bytes, so together they
  // fill more than the rest of the log block (log::kBlockSize, 32 KiB) that
  // the secondary read in part, and catch-up reads at least one more block.
  constexpr int kNumFlushes = 40;
  constexpr size_t kKeySize = 1000;
  FlushWithLongKeys({0}, kNumFlushes, kKeySize);

  const ManifestReadFailure failure = GetParam();
  const bool reported = failure == ManifestReadFailure::kReported ||
                        failure == ManifestReadFailure::kManifestSwitch;
  failing_fs_->FailReadsAfter(reported ? 1 : 0);
  Status s = db_secondary_->TryCatchUpWithPrimary();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  ASSERT_GT(failing_fs_->failed_reads(), 0);
  if (failure == ManifestReadFailure::kFailedRetries) {
    for (int retry = 0; retry < 2; ++retry) {
      s = db_secondary_->TryCatchUpWithPrimary();
      ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
    }
  }
  failing_fs_->Disarm();
  if (failure == ManifestReadFailure::kManifestSwitch) {
    // The new MANIFEST lists every table file in its first records.
    Reopen(options);
  }

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryHasFlushes({0}, kNumFlushes, kKeySize);
}

INSTANTIATE_TEST_CASE_P(
    DBSecondaryManifestReadFailureTest, DBSecondaryManifestReadFailureTest,
    ::testing::Values(ManifestReadFailure::kUnreported,
                      ManifestReadFailure::kReported,
                      ManifestReadFailure::kFailedRetries,
                      ManifestReadFailure::kManifestSwitch));

// The failed read cuts an atomic group: it starts a log block after the first
// record of the group ends and before its last record ends. The tailer has
// read the first records of the group but applied none of them, and the next
// call must read the whole group again.
TEST_F(DBSecondaryManifestReadErrorTest, CatchUpResumesInsideAtomicGroup) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  const std::vector<std::string> cf_names = {"cf1", "cf2", "cf3"};
  const std::vector<int> cfs = {0, 1, 2, 3};
  CreateAndReopenWithCF(cf_names, options);
  for (int cf : cfs) {
    ASSERT_OK(Put(cf, "foo", "v1"));
  }
  ASSERT_OK(Flush(cfs));
  OpenSecondaryOnFailingFs(options, cf_names);
  const size_t records_read_at_open = ReadPrimaryManifestRecords().size();

  // Each flush adds an atomic group of 4 records, one for each column family.
  // Each record is longer than 10000 bytes, so each group is longer than a log
  // block (log::kBlockSize, 32 KiB), and the block boundaries cut groups.
  constexpr int kNumFlushes = 4;
  constexpr size_t kKeySize = 10000;
  FlushWithLongKeys(cfs, kNumFlushes, kKeySize);

  // Catch-up reads the rest of the block that the secondary read in part at
  // open, and then one whole block at a time. Find the first block boundary
  // after the first record of a group and before the end of that group.
  const std::vector<ManifestRecord> records = ReadPrimaryManifestRecords();
  uint64_t cut = 0;
  for (size_t i = records_read_at_open; cut == 0 && i < records.size(); ++i) {
    const VersionEdit& first = records[i].edit;
    if (!first.IsInAtomicGroup()) {
      continue;
    }
    const size_t last = i + first.GetRemainingEntries();
    ASSERT_LT(last, records.size());
    const uint64_t boundary = (records[i].end_offset + log::kBlockSize - 1) /
                              log::kBlockSize * log::kBlockSize;
    if (boundary < records[last].end_offset) {
      cut = boundary;
    }
    i = last;
  }
  ASSERT_GT(cut, 0);

  failing_fs_->FailReadsAt(cut);
  const Status s = db_secondary_->TryCatchUpWithPrimary();
  failing_fs_->Disarm();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  ASSERT_EQ(1, failing_fs_->failed_reads());
  // The tailer holds the first records of the cut group.
  ASSERT_GT(static_cast_with_check<ReactiveVersionSet>(
                db_secondary_full()->GetVersionSet())
                ->TEST_read_edits_in_atomic_group(),
            0);

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryHasFlushes(cfs, kNumFlushes, kKeySize);
}

// As in CatchUpResumesInsideAtomicGroup, a failed MANIFEST read cuts an atomic
// group, so the tailer holds the first records of the group. Then the primary
// starts a new MANIFEST, so the next call switches to it. The new MANIFEST
// lists every table file again in its first records, so the switch must drop
// the records of the cut group. The tailer resets its read state without the
// DB mutex when it switches.
TEST_F(DBSecondaryManifestReadErrorTest,
       CatchUpSwitchesManifestAfterReadErrorInsideAtomicGroup) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  const std::vector<std::string> cf_names = {"cf1", "cf2", "cf3"};
  const std::vector<int> cfs = {0, 1, 2, 3};
  CreateAndReopenWithCF(cf_names, options);
  for (int cf : cfs) {
    ASSERT_OK(Put(cf, "foo", "v1"));
  }
  ASSERT_OK(Flush(cfs));
  OpenSecondaryOnFailingFs(options, cf_names);
  const size_t records_read_at_open = ReadPrimaryManifestRecords().size();

  // As in CatchUpResumesInsideAtomicGroup, the block boundaries cut groups.
  constexpr int kNumFlushes = 4;
  constexpr size_t kKeySize = 10000;
  FlushWithLongKeys(cfs, kNumFlushes, kKeySize);

  // Find the first block boundary after the first record of a group and before
  // the end of that group.
  const std::vector<ManifestRecord> records = ReadPrimaryManifestRecords();
  uint64_t cut = 0;
  for (size_t i = records_read_at_open; cut == 0 && i < records.size(); ++i) {
    const VersionEdit& first = records[i].edit;
    if (!first.IsInAtomicGroup()) {
      continue;
    }
    const size_t last = i + first.GetRemainingEntries();
    ASSERT_LT(last, records.size());
    const uint64_t boundary = (records[i].end_offset + log::kBlockSize - 1) /
                              log::kBlockSize * log::kBlockSize;
    if (boundary < records[last].end_offset) {
      cut = boundary;
    }
    i = last;
  }
  ASSERT_GT(cut, 0);

  failing_fs_->FailReadsAt(cut);
  const Status s = db_secondary_->TryCatchUpWithPrimary();
  failing_fs_->Disarm();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  ASSERT_EQ(1, failing_fs_->failed_reads());
  auto* const reactive_versions = static_cast_with_check<ReactiveVersionSet>(
      db_secondary_full()->GetVersionSet());
  // The tailer holds the first records of the cut group.
  ASSERT_GT(reactive_versions->TEST_read_edits_in_atomic_group(), 0);

  // The primary writes a new MANIFEST when it opens, and CURRENT names it.
  const uint64_t old_manifest_number = dbfull()->TEST_Current_Manifest_FileNo();
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "cf1", "cf2", "cf3"},
                           options);
  ASSERT_NE(old_manifest_number, dbfull()->TEST_Current_Manifest_FileNo());

  int unlocked_switch_calls = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ManifestTailer::PrepareToReadNewManifest:Unlocked", [&](void* arg) {
        auto* const mu = static_cast<InstrumentedMutex*>(arg);
        ASSERT_TRUE(mu->TryLock());
        mu->Unlock();
        ++unlocked_switch_calls;
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_EQ(0, reactive_versions->TEST_read_edits_in_atomic_group());
  ASSERT_EQ(1, unlocked_switch_calls);
  VerifySecondaryHasFlushes(cfs, kNumFlushes, kKeySize);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// The next two tests replace the MANIFEST while the secondary has it open,
// which not every platform allows.
#ifndef OS_WIN
// Between the failed read and the next call, the name of the MANIFEST comes to
// name the MANIFEST of another DB. The next call must not continue in that
// file.
TEST_F(DBSecondaryManifestReadErrorTest,
       CatchUpRejectsReopenedManifestOfAnotherDb) {
  Options options;
  options.env = env_;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName}, options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  OpenSecondaryOnFailingFs(options, /*cf_names=*/{});
  constexpr int kNumFlushes = 40;
  constexpr size_t kKeySize = 1000;
  FlushWithLongKeys({0}, kNumFlushes, kKeySize);

  failing_fs_->FailReadsAfter(0);
  Status s = db_secondary_->TryCatchUpWithPrimary();
  failing_fs_->Disarm();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();

  // Replace the primary's MANIFEST with the MANIFEST of a new DB, under the
  // same name.
  std::string manifest_path;
  uint64_t manifest_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, env_->GetFileSystem().get(),
                                   /*is_retry=*/false, &manifest_path,
                                   &manifest_number));
  Close();
  const std::string other_db = dbname_ + "_other";
  ASSERT_OK(DestroyDB(other_db, options));
  std::string other_manifest_path;
  {
    std::unique_ptr<DB> other;
    ASSERT_OK(DB::Open(options, other_db, &other));
    ASSERT_OK(GetCurrentManifestPath(other_db, env_->GetFileSystem().get(),
                                     /*is_retry=*/false, &other_manifest_path,
                                     &manifest_number));
  }
  ASSERT_OK(env_->RenameFile(other_manifest_path, manifest_path));
  ASSERT_OK(DestroyDB(other_db, options));

  for (int call = 0; call < 2; ++call) {
    s = db_secondary_->TryCatchUpWithPrimary();
    ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
    VerifySecondaryValue("foo", "v1");
  }
}

// Between the failed read and the next call, the MANIFEST looks shorter than
// what the secondary applied, as a remote file system can show an old view of
// a file for a short time. The next call returns a retryable error, and the
// call after the file looks whole again resumes.
TEST_F(DBSecondaryManifestReadErrorTest,
       CatchUpRetriesReopenOfShorterManifest) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName}, options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  OpenSecondaryOnFailingFs(options, /*cf_names=*/{});
  constexpr int kNumFlushes = 40;
  constexpr size_t kKeySize = 1000;
  FlushWithLongKeys({0}, kNumFlushes, kKeySize);

  // The first read succeeds, so the secondary applies the records in the rest
  // of the block that it read in part at open.
  failing_fs_->FailReadsAfter(1);
  Status s = db_secondary_->TryCatchUpWithPrimary();
  failing_fs_->Disarm();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();

  std::string manifest_path;
  uint64_t manifest_number = 0;
  ASSERT_OK(GetCurrentManifestPath(dbname_, env_->GetFileSystem().get(),
                                   /*is_retry=*/false, &manifest_path,
                                   &manifest_number));
  Close();
  std::string manifest;
  ASSERT_OK(ReadFileToString(env_, manifest_path, &manifest));
  ASSERT_GT(manifest.size(), size_t{log::kBlockSize});
  // Half of the first block still holds the record with the DB ID.
  ASSERT_OK(WriteStringToFile(env_, manifest.substr(0, log::kBlockSize / 2),
                              manifest_path));
  s = db_secondary_->TryCatchUpWithPrimary();
  ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();

  ASSERT_OK(WriteStringToFile(env_, manifest, manifest_path));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryHasFlushes({0}, kNumFlushes, kKeySize);
}
#endif  // !OS_WIN

TEST_F(DBSecondaryTest, MissingTableFileDuringOpen) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);
  for (int i = 0; i != options.level0_file_num_compaction_trigger; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(dbfull()->Flush(FlushOptions()));
  }
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);
  ReadOptions ropts;
  ropts.verify_checksums = true;
  std::string value;
  ASSERT_OK(db_secondary_->Get(ropts, "foo", &value));
  ASSERT_EQ("foo_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            value);
  ASSERT_OK(db_secondary_->Get(ropts, "bar", &value));
  ASSERT_EQ("bar_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            value);
  Iterator* iter = db_secondary_->NewIterator(ropts);
  ASSERT_NE(nullptr, iter);
  iter->Seek("bar");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("bar", iter->key().ToString());
  ASSERT_EQ("bar_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            iter->value().ToString());
  iter->Seek("foo");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("foo", iter->key().ToString());
  ASSERT_EQ("foo_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            iter->value().ToString());
  size_t count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ++count;
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(2, count);
  delete iter;
}

TEST_F(DBSecondaryTest, MissingTableFile) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  for (int i = 0; i != options.level0_file_num_compaction_trigger; ++i) {
    ASSERT_OK(Put("foo", "foo_value" + std::to_string(i)));
    ASSERT_OK(Put("bar", "bar_value" + std::to_string(i)));
    ASSERT_OK(dbfull()->Flush(FlushOptions()));
  }
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ASSERT_NE(nullptr, db_secondary_full());
  ReadOptions ropts;
  ropts.verify_checksums = true;
  std::string value;
  ASSERT_NOK(db_secondary_->Get(ropts, "foo", &value));
  ASSERT_NOK(db_secondary_->Get(ropts, "bar", &value));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ASSERT_OK(db_secondary_->Get(ropts, "foo", &value));
  ASSERT_EQ("foo_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            value);
  ASSERT_OK(db_secondary_->Get(ropts, "bar", &value));
  ASSERT_EQ("bar_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            value);
  Iterator* iter = db_secondary_->NewIterator(ropts);
  ASSERT_NE(nullptr, iter);
  iter->Seek("bar");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("bar", iter->key().ToString());
  ASSERT_EQ("bar_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            iter->value().ToString());
  iter->Seek("foo");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("foo", iter->key().ToString());
  ASSERT_EQ("foo_value" +
                std::to_string(options.level0_file_num_compaction_trigger - 1),
            iter->value().ToString());
  size_t count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ++count;
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(2, count);
  delete iter;
}

TEST_F(DBSecondaryTest, PrimaryDropColumnFamily) {
  Options options;
  options.env = env_;
  const std::string kCfName1 = "pikachu";
  CreateAndReopenWithCF({kCfName1}, options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({kCfName1}, options1);
  ASSERT_EQ(2, handles_secondary_.size());

  ASSERT_OK(Put(1 /*cf*/, "foo", "foo_val_1"));
  ASSERT_OK(Flush(1 /*cf*/));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  ReadOptions ropts;
  ropts.verify_checksums = true;
  std::string value;
  ASSERT_OK(db_secondary_->Get(ropts, handles_secondary_[1], "foo", &value));
  ASSERT_EQ("foo_val_1", value);

  ASSERT_OK(dbfull()->DropColumnFamily(handles_[1]));
  Close();
  CheckFileTypeCounts(dbname_, 1, 0, 1);
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  value.clear();
  ASSERT_OK(db_secondary_->Get(ropts, handles_secondary_[1], "foo", &value));
  ASSERT_EQ("foo_val_1", value);

  std::vector<Iterator*> raw_iterators;
  Status new_iterators_status = db_secondary_->NewIterators(
      ropts, {handles_secondary_[1]}, &raw_iterators);
  std::vector<std::unique_ptr<Iterator>> iterators;
  iterators.reserve(raw_iterators.size());
  for (Iterator* iterator : raw_iterators) {
    iterators.emplace_back(iterator);
  }
  ASSERT_OK(new_iterators_status);
  ASSERT_EQ(1U, iterators.size());
  iterators[0]->SeekToFirst();
  ASSERT_TRUE(iterators[0]->Valid());
  ASSERT_EQ("foo", iterators[0]->key().ToString());
  ASSERT_EQ("foo_val_1", iterators[0]->value().ToString());

  // A later publication must keep skipping the dropped column family after
  // releasing the previous view's SuperVersion.
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  raw_iterators.clear();
  new_iterators_status = db_secondary_->NewIterators(
      ropts, {handles_secondary_[0], handles_secondary_[1]}, &raw_iterators);
  iterators.clear();
  for (Iterator* iterator : raw_iterators) {
    iterators.emplace_back(iterator);
  }
  ASSERT_OK(new_iterators_status);
  ASSERT_EQ(2U, iterators.size());
  iterators[0]->SeekToFirst();
  ASSERT_FALSE(iterators[0]->Valid());
  ASSERT_OK(iterators[0]->status());
  iterators[1]->SeekToFirst();
  ASSERT_TRUE(iterators[1]->Valid());
  ASSERT_EQ("foo", iterators[1]->key().ToString());
  ASSERT_EQ("foo_val_1", iterators[1]->value().ToString());
}

TEST_F(DBSecondaryTest, OpenFilesAsyncPrimaryDropColumnFamily) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  const std::string kCfName = "pikachu";
  CreateAndReopenWithCF({kCfName}, options);
  ASSERT_OK(Put(1 /*cf*/, "foo", "foo_val"));
  ASSERT_OK(Flush(1 /*cf*/));
  const std::string table_path = GetNewestTableFilePath(kCfName);

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  secondary_options.open_files_async = true;
  secondary_options.skip_stats_update_on_db_open = true;
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBSecondaryTest::OpenFilesAsyncPrimaryDropColumnFamily:Release",
        "DBImpl::BGWorkAsyncFileOpen::Start"},
       {"DBImpl::BGWorkAsyncFileOpen:Done",
        "DBSecondaryTest::OpenFilesAsyncPrimaryDropColumnFamily:Done"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer cleanup_sync_point([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  OpenSecondaryWithColumnFamilies({kCfName}, secondary_options);
  ASSERT_EQ(2, handles_secondary_.size());
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  handles_[1] = nullptr;
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncPrimaryDropColumnFamily:Release");
  TEST_SYNC_POINT(
      "DBSecondaryTest::OpenFilesAsyncPrimaryDropColumnFamily:Done");
  ASSERT_OK(db_->EnableFileDeletions());
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_TRUE(env_->FileExists(table_path).IsNotFound());
  VerifySecondaryValue(handles_secondary_[1], "foo", "foo_val");
}

TEST_F(DBSecondaryTest, ReclaimsRetiredReadViewAfterLastReader) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"cf1"}, options);

  options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, options);

  std::mutex state_mutex;
  std::condition_variable state_cv;
  bool reader_loaded = false;
  bool allow_reader = false;
  bool view_reclaimed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterators:AfterLoadReadView", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        reader_loaded = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reader; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::ReclaimRetiredReadViews:AfterReclaim",
      [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        view_reclaimed = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status reader_status;
  std::vector<Iterator*> iterators;
  port::Thread reader_thread([&]() {
    reader_status = db_secondary_->NewIterators(ReadOptions(),
                                                handles_secondary_, &iterators);
  });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return reader_loaded; });
  }

  const Status catch_up_status = db_secondary_->TryCatchUpWithPrimary();
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    allow_reader = true;
    state_cv.notify_all();
    if (catch_up_status.ok()) {
      state_cv.wait(lock, [&]() { return view_reclaimed; });
    }
  }

  reader_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::vector<std::unique_ptr<Iterator>> owned_iterators;
  owned_iterators.reserve(iterators.size());
  for (Iterator* iterator : iterators) {
    owned_iterators.emplace_back(iterator);
  }
  ASSERT_OK(catch_up_status);
  ASSERT_OK(reader_status);
  ASSERT_EQ(handles_secondary_.size(), owned_iterators.size());
}

TEST_F(DBSecondaryTest, CloseWaitsForInFlightReadViewReclamation) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"cf1"}, options);

  options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, options);

  std::mutex state_mutex;
  std::condition_variable state_cv;
  std::thread::id reclaimer_thread_id;
  bool reader_loaded = false;
  bool allow_reader = false;
  bool reclaimer_ready = false;
  bool allow_reclaimer = false;
  bool reclamation_in_flight = false;
  bool allow_reclamation = false;
  bool close_waiting = false;
  bool close_reached_stop = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterators:AfterLoadReadView", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        reader_loaded = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reader; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::ReclaimRetiredReadViewsLoop:BeforeReclaim",
      [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        reclaimer_thread_id = std::this_thread::get_id();
        reclaimer_ready = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reclaimer; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::ReclaimRetiredReadViews:BeforeReclaim",
      [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        if (std::this_thread::get_id() != reclaimer_thread_id) {
          return;
        }
        reclamation_in_flight = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reclamation; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::DrainRetiredReadViews:Wait", [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        close_waiting = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::StopSecondaryReadViewReclaimer:BeforeJoin",
      [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        close_reached_stop = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status reader_status;
  std::vector<Iterator*> iterators;
  port::Thread reader_thread([&]() {
    reader_status = db_secondary_->NewIterators(ReadOptions(),
                                                handles_secondary_, &iterators);
  });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return reader_loaded; });
  }
  const Status catch_up_status = db_secondary_->TryCatchUpWithPrimary();
  {
    std::lock_guard<std::mutex> lock(state_mutex);
    allow_reader = true;
    state_cv.notify_all();
  }
  reader_thread.join();

  for (Iterator* iterator : iterators) {
    delete iterator;
  }
  iterators.clear();
  Status destroy_handles_status;
  for (ColumnFamilyHandle* handle : handles_secondary_) {
    const Status s = db_secondary_->DestroyColumnFamilyHandle(handle);
    if (!s.ok() && destroy_handles_status.ok()) {
      destroy_handles_status = s;
    }
  }
  handles_secondary_.clear();

  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return reclaimer_ready; });
    allow_reclaimer = true;
    state_cv.notify_all();
    state_cv.wait(lock, [&]() { return reclamation_in_flight; });
  }

  Status close_status;
  port::Thread close_thread([&]() { close_status = db_secondary_->Close(); });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return close_waiting || close_reached_stop; });
    EXPECT_TRUE(close_waiting);
    EXPECT_FALSE(close_reached_stop);
    allow_reclamation = true;
    state_cv.notify_all();
  }
  close_thread.join();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(catch_up_status);
  ASSERT_OK(reader_status);
  ASSERT_OK(destroy_handles_status);
  ASSERT_OK(close_status);
  db_secondary_.reset();
}

TEST_F(DBSecondaryTest, ExplicitCloseReleasesPublishedReadView) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"cf1"}, options);

  options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, options);
  ASSERT_OK(Put(0, "key", "value"));
  ASSERT_OK(Put(1, "key", "value"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  for (ColumnFamilyHandle* handle : handles_secondary_) {
    ASSERT_OK(db_secondary_->DestroyColumnFamilyHandle(handle));
  }
  handles_secondary_.clear();
  ASSERT_OK(db_secondary_->Close());
  db_secondary_.reset();
}

TEST_F(DBSecondaryTest, ExplicitCloseWaitsForRetiredReadView) {
  Options options;
  options.env = env_;
  CreateAndReopenWithCF({"cf1"}, options);

  options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({"cf1"}, options);

  std::mutex state_mutex;
  std::condition_variable state_cv;
  bool reader_loaded = false;
  bool allow_reader = false;
  bool close_waiting = false;
  bool close_reclaiming = false;
  bool allow_close = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterators:AfterLoadReadView", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        reader_loaded = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_reader; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::DrainRetiredReadViews:Wait", [&](void* /*arg*/) {
        std::lock_guard<std::mutex> lock(state_mutex);
        close_waiting = true;
        state_cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::DrainRetiredReadViews:AfterWait", [&](void* /*arg*/) {
        std::unique_lock<std::mutex> lock(state_mutex);
        close_reclaiming = true;
        state_cv.notify_all();
        state_cv.wait(lock, [&]() { return allow_close; });
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status reader_status;
  std::vector<Iterator*> iterators;
  port::Thread reader_thread([&]() {
    reader_status = db_secondary_->NewIterators(ReadOptions(),
                                                handles_secondary_, &iterators);
  });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return reader_loaded; });
  }

  Status close_status;
  port::Thread close_thread([&]() { close_status = db_secondary_->Close(); });
  {
    std::unique_lock<std::mutex> lock(state_mutex);
    state_cv.wait(lock, [&]() { return close_waiting; });
    allow_reader = true;
    state_cv.notify_all();
    state_cv.wait(lock, [&]() { return close_reclaiming; });
  }

  reader_thread.join();
  const size_t num_iterators = iterators.size();
  for (Iterator* iterator : iterators) {
    delete iterator;
  }
  iterators.clear();
  Status destroy_handles_status;
  for (ColumnFamilyHandle* handle : handles_secondary_) {
    const Status s = db_secondary_->DestroyColumnFamilyHandle(handle);
    if (!s.ok() && destroy_handles_status.ok()) {
      destroy_handles_status = s;
    }
  }
  handles_secondary_.clear();
  {
    std::lock_guard<std::mutex> lock(state_mutex);
    allow_close = true;
    state_cv.notify_all();
  }
  close_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(reader_status);
  ASSERT_EQ(2U, num_iterators);
  ASSERT_OK(destroy_handles_status);
  ASSERT_OK(close_status);
  db_secondary_.reset();
}

TEST_F(DBSecondaryTest, SwitchManifest) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  const std::string cf1_name("test_cf");
  CreateAndReopenWithCF({cf1_name}, options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({kDefaultColumnFamilyName, cf1_name},
                                  options1);

  const int kNumFiles = options.level0_file_num_compaction_trigger - 1;
  // Keep it smaller than 10 so that key0, key1, ..., key9 are sorted as 0, 1,
  // ..., 9.
  const int kNumKeys = 10;
  // Create two sst
  for (int i = 0; i != kNumFiles; ++i) {
    for (int j = 0; j != kNumKeys; ++j) {
      ASSERT_OK(Put("key" + std::to_string(j), "value_" + std::to_string(i)));
    }
    ASSERT_OK(Flush());
  }

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  const auto& range_scan_db = [&]() {
    ReadOptions tmp_ropts;
    tmp_ropts.total_order_seek = true;
    tmp_ropts.verify_checksums = true;
    std::unique_ptr<Iterator> iter(db_secondary_->NewIterator(tmp_ropts));
    int cnt = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++cnt) {
      ASSERT_EQ("key" + std::to_string(cnt), iter->key().ToString());
      ASSERT_EQ("value_" + std::to_string(kNumFiles - 1),
                iter->value().ToString());
    }
    EXPECT_OK(iter->status());
  };

  range_scan_db();

  // While secondary instance still keeps old MANIFEST open, we close primary,
  // restart primary, performs full compaction, close again, restart again so
  // that next time secondary tries to catch up with primary, the secondary
  // will skip the MANIFEST in middle.
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, cf1_name}, options);
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, cf1_name}, options);
  ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  range_scan_db();
}

TEST_F(DBSecondaryTest, SwitchManifestTwice) {
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  const std::string cf1_name("test_cf");
  CreateAndReopenWithCF({cf1_name}, options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({kDefaultColumnFamilyName, cf1_name},
                                  options1);

  ASSERT_OK(Put("0", "value0"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  std::string value;
  ReadOptions ropts;
  ropts.verify_checksums = true;
  ASSERT_OK(db_secondary_->Get(ropts, "0", &value));
  ASSERT_EQ("value0", value);

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, cf1_name}, options);
  ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, cf1_name}, options);
  ASSERT_OK(Put("0", "value1"));
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  ASSERT_OK(db_secondary_->Get(ropts, "0", &value));
  ASSERT_EQ("value1", value);
}

// A new DB created at the primary's path writes a MANIFEST with another DB ID.
// Catch-up must not replay that MANIFEST on top of the Versions of the old DB,
// in the call that finds the DB ID or in a later one.
TEST_F(DBSecondaryTest, CatchUpRejectsManifestOfAnotherDb) {
  Options options;
  options.env = env_;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());
  std::string first_db_id;
  ASSERT_OK(db_->GetDbIdentity(first_db_id));
  const uint64_t first_manifest_number =
      dbfull()->TEST_Current_Manifest_FileNo();

  // With max_open_files = -1, the secondary keeps the table file of the old DB
  // open, so it can still read it after the primary DB is destroyed.
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondary(secondary_options);
  VerifySecondaryValue("foo", "v1");
  const auto live_file_numbers = [this]() {
    std::vector<LiveFileMetaData> live_files;
    db_secondary_->GetLiveFilesMetaData(&live_files);
    std::set<uint64_t> numbers;
    for (const auto& file : live_files) {
      numbers.insert(file.file_number);
    }
    return numbers;
  };
  const std::set<uint64_t> old_live_file_numbers = live_file_numbers();
  const SequenceNumber old_last_sequence =
      db_secondary_->GetLatestSequenceNumber();

  // A new DB numbers its files from the start, so its MANIFEST can get the
  // number of the MANIFEST of the old DB. Each open writes a MANIFEST with a
  // higher number. Reopen until the name differs, because catch-up reads a new
  // MANIFEST only when CURRENT names another file.
  DestroyAndReopen(options);
  while (dbfull()->TEST_Current_Manifest_FileNo() == first_manifest_number) {
    Reopen(options);
  }
  ASSERT_OK(Put("foo", "other_db"));
  ASSERT_OK(Flush());
  std::string second_db_id;
  ASSERT_OK(db_->GetDbIdentity(second_db_id));
  ASSERT_NE(first_db_id, second_db_id);

  // Only the first record of the new MANIFEST has a DB ID. The second call
  // must not read the records after it.
  for (int call = 0; call < 2; ++call) {
    const Status s = db_secondary_->TryCatchUpWithPrimary();
    ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
    VerifySecondaryValue("foo", "v1");
    ASSERT_EQ(old_live_file_numbers, live_file_numbers());
    ASSERT_EQ(old_last_sequence, db_secondary_->GetLatestSequenceNumber());
  }
}

// A DB restored from an older copy keeps its DB ID, and the MANIFEST that it
// writes at open has a lower last sequence number than the MANIFEST that the
// secondary read. Catch-up switches to it and reads the restored data, and the
// last sequence number of the secondary does not go down.
TEST_F(DBSecondaryTest, CatchUpSwitchesToManifestWithLowerLastSequence) {
  Options options;
  options.env = env_;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("restored", "v1"));
  ASSERT_OK(Flush());
  const std::string copy_dir = dbname_ + "_older_copy";
  ASSERT_OK(DestroyDir(env_, copy_dir));
  {
    Checkpoint* raw_checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
    std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
    ASSERT_OK(checkpoint->CreateCheckpoint(copy_dir));
  }
  ASSERT_OK(Put("lost1", "v2"));
  ASSERT_OK(Put("lost2", "v3"));
  ASSERT_OK(Flush());
  std::string db_id;
  ASSERT_OK(db_->GetDbIdentity(db_id));
  const uint64_t old_manifest_number = dbfull()->TEST_Current_Manifest_FileNo();

  OpenSecondary(options);
  VerifySecondaryValue("lost1", "v2");
  const SequenceNumber old_last_sequence =
      db_secondary_->GetLatestSequenceNumber();

  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  ASSERT_OK(env_->CreateDirIfMissing(dbname_));
  std::vector<std::string> children;
  ASSERT_OK(env_->GetChildren(copy_dir, &children));
  for (const std::string& child : children) {
    if (child != "." && child != "..") {
      std::string from = copy_dir;
      from.append("/").append(child);
      std::string to = dbname_;
      to.append("/").append(child);
      ASSERT_OK(env_->RenameFile(from, to));
    }
  }
  ASSERT_OK(env_->DeleteDir(copy_dir));
  // Catch-up reads a new MANIFEST only when CURRENT names another file. The
  // copy has the old MANIFEST under its number, and the restored DB numbers new
  // files from the copy's next file number, which is higher. So the MANIFEST
  // that it writes at open has a new number.
  Reopen(options);
  ASSERT_NE(old_manifest_number, dbfull()->TEST_Current_Manifest_FileNo());
  std::string restored_db_id;
  ASSERT_OK(db_->GetDbIdentity(restored_db_id));
  ASSERT_EQ(db_id, restored_db_id);
  ASSERT_LT(db_->GetLatestSequenceNumber(), old_last_sequence);

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  VerifySecondaryValue("restored", "v1");
  // The later keys were flushed before the secondary opened, so they were in
  // files that the restored MANIFEST does not list.
  std::string value;
  ASSERT_EQ(Status::Code::kNotFound,
            db_secondary_->Get(ReadOptions(), "lost1", &value).code());
  ASSERT_EQ(old_last_sequence, db_secondary_->GetLatestSequenceNumber());
}

TEST_F(DBSecondaryTest, DISABLED_SwitchWAL) {
  const int kNumKeysPerMemtable = 1;
  Options options;
  options.env = env_;
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerMemtable));
  Reopen(options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  const auto& verify_db = [](DB* db1, DB* db2) {
    ASSERT_NE(nullptr, db1);
    ASSERT_NE(nullptr, db2);
    ReadOptions read_opts;
    read_opts.verify_checksums = true;
    std::unique_ptr<Iterator> it1(db1->NewIterator(read_opts));
    std::unique_ptr<Iterator> it2(db2->NewIterator(read_opts));
    it1->SeekToFirst();
    it2->SeekToFirst();
    for (; it1->Valid() && it2->Valid(); it1->Next(), it2->Next()) {
      ASSERT_EQ(it1->key(), it2->key());
      ASSERT_EQ(it1->value(), it2->value());
    }
    ASSERT_FALSE(it1->Valid());
    ASSERT_FALSE(it2->Valid());

    for (it1->SeekToFirst(); it1->Valid(); it1->Next()) {
      std::string value;
      ASSERT_OK(db2->Get(read_opts, it1->key(), &value));
      ASSERT_EQ(it1->value(), value);
    }
    for (it2->SeekToFirst(); it2->Valid(); it2->Next()) {
      std::string value;
      ASSERT_OK(db1->Get(read_opts, it2->key(), &value));
      ASSERT_EQ(it2->value(), value);
    }
  };
  for (int k = 0; k != 16; ++k) {
    ASSERT_OK(Put("key" + std::to_string(k), "value" + std::to_string(k)));
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    verify_db(dbfull(), db_secondary_.get());
  }
}

TEST_F(DBSecondaryTest, DISABLED_SwitchWALMultiColumnFamilies) {
  const int kNumKeysPerMemtable = 1;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BackgroundCallFlush:ContextCleanedUp",
        "DBSecondaryTest::SwitchWALMultipleColumnFamilies:BeforeCatchUp"}});
  SyncPoint::GetInstance()->EnableProcessing();
  const std::string kCFName1 = "pikachu";
  Options options;
  options.env = env_;
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerMemtable));
  CreateAndReopenWithCF({kCFName1}, options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({kCFName1}, options1);
  ASSERT_EQ(2, handles_secondary_.size());

  const auto& verify_db = [](DB* db1,
                             const std::vector<ColumnFamilyHandle*>& handles1,
                             DB* db2,
                             const std::vector<ColumnFamilyHandle*>& handles2) {
    ASSERT_NE(nullptr, db1);
    ASSERT_NE(nullptr, db2);
    ReadOptions read_opts;
    read_opts.verify_checksums = true;
    ASSERT_EQ(handles1.size(), handles2.size());
    for (size_t i = 0; i != handles1.size(); ++i) {
      std::unique_ptr<Iterator> it1(db1->NewIterator(read_opts, handles1[i]));
      std::unique_ptr<Iterator> it2(db2->NewIterator(read_opts, handles2[i]));
      it1->SeekToFirst();
      it2->SeekToFirst();
      for (; it1->Valid() && it2->Valid(); it1->Next(), it2->Next()) {
        ASSERT_EQ(it1->key(), it2->key());
        ASSERT_EQ(it1->value(), it2->value());
      }
      ASSERT_FALSE(it1->Valid());
      ASSERT_FALSE(it2->Valid());

      for (it1->SeekToFirst(); it1->Valid(); it1->Next()) {
        std::string value;
        ASSERT_OK(db2->Get(read_opts, handles2[i], it1->key(), &value));
        ASSERT_EQ(it1->value(), value);
      }
      for (it2->SeekToFirst(); it2->Valid(); it2->Next()) {
        std::string value;
        ASSERT_OK(db1->Get(read_opts, handles1[i], it2->key(), &value));
        ASSERT_EQ(it2->value(), value);
      }
    }
  };
  for (int k = 0; k != 8; ++k) {
    for (int j = 0; j < 2; ++j) {
      ASSERT_OK(Put(0 /*cf*/, "key" + std::to_string(k),
                    "value" + std::to_string(k)));
      ASSERT_OK(Put(1 /*cf*/, "key" + std::to_string(k),
                    "value" + std::to_string(k)));
    }
    TEST_SYNC_POINT(
        "DBSecondaryTest::SwitchWALMultipleColumnFamilies:BeforeCatchUp");
    ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
    verify_db(dbfull(), handles_, db_secondary_.get(), handles_secondary_);
    SyncPoint::GetInstance()->ClearTrace();
  }
}

TEST_F(DBSecondaryTest, CatchUpAfterFlush) {
  const int kNumKeysPerMemtable = 16;
  Options options;
  options.env = env_;
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerMemtable));
  Reopen(options);

  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  WriteOptions write_opts;
  WriteBatch wb;
  ASSERT_OK(wb.Put("key0", "value0"));
  ASSERT_OK(wb.Put("key1", "value1"));
  ASSERT_OK(dbfull()->Write(write_opts, &wb));
  ReadOptions read_opts;
  std::unique_ptr<Iterator> iter1(db_secondary_->NewIterator(read_opts));
  iter1->Seek("key0");
  ASSERT_FALSE(iter1->Valid());
  iter1->Seek("key1");
  ASSERT_FALSE(iter1->Valid());
  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  iter1->Seek("key0");
  ASSERT_FALSE(iter1->Valid());
  iter1->Seek("key1");
  ASSERT_FALSE(iter1->Valid());
  ASSERT_OK(iter1->status());
  std::unique_ptr<Iterator> iter2(db_secondary_->NewIterator(read_opts));
  iter2->Seek("key0");
  ASSERT_TRUE(iter2->Valid());
  ASSERT_EQ("value0", iter2->value());
  iter2->Seek("key1");
  ASSERT_TRUE(iter2->Valid());
  ASSERT_OK(iter2->status());
  ASSERT_EQ("value1", iter2->value());

  {
    WriteBatch wb1;
    ASSERT_OK(wb1.Put("key0", "value01"));
    ASSERT_OK(wb1.Put("key1", "value11"));
    ASSERT_OK(dbfull()->Write(write_opts, &wb1));
  }

  {
    WriteBatch wb2;
    ASSERT_OK(wb2.Put("key0", "new_value0"));
    ASSERT_OK(wb2.Delete("key1"));
    ASSERT_OK(dbfull()->Write(write_opts, &wb2));
  }

  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
  std::unique_ptr<Iterator> iter3(db_secondary_->NewIterator(read_opts));
  // iter3 should not see value01 and value11 at all.
  iter3->Seek("key0");
  ASSERT_TRUE(iter3->Valid());
  ASSERT_EQ("new_value0", iter3->value());
  iter3->Seek("key1");
  ASSERT_FALSE(iter3->Valid());
  ASSERT_OK(iter3->status());
}

TEST_F(DBSecondaryTest, NewIteratorsPerColumnFamilyOptionsConsistentView) {
  const std::string kCFName = "cf_1";
  Options options;
  options.env = env_;
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({kCFName}, options);

  ASSERT_OK(Put(0, "key", "old_default"));
  ASSERT_OK(Put(1, "key", "old_cf_1"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  OpenSecondaryWithColumnFamilies({kCFName}, secondary_options);

  ASSERT_OK(Put(0, "key", "new_default"));
  ASSERT_OK(Put(1, "key", "new_cf_1"));
  ASSERT_OK(db_->FlushWAL(/*sync=*/true));

  bool caught_up = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterators:AfterCreateIterator", [&](void* /*arg*/) {
        if (!caught_up) {
          ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());
          caught_up = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<ReadOptions> read_options(2);
  read_options[0].total_order_seek = false;
  read_options[1].total_order_seek = true;
  std::vector<Iterator*> iterators;
  ASSERT_OK(db_secondary_->NewIterators(read_options, handles_secondary_,
                                        &iterators));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(caught_up);
  ASSERT_EQ(2U, iterators.size());
  const std::vector<std::string> expected_values = {"old_default", "old_cf_1"};
  for (size_t i = 0; i < iterators.size(); ++i) {
    iterators[i]->Seek("key");
    ASSERT_OK(iterators[i]->status());
    ASSERT_TRUE(iterators[i]->Valid());
    ASSERT_EQ(expected_values[i], iterators[i]->value());
    ASSERT_TRUE(iterators[i]->Refresh().IsNotSupported());
    delete iterators[i];
  }

  iterators.clear();
  ASSERT_OK(db_secondary_->NewIterators(read_options, handles_secondary_,
                                        &iterators));
  const std::vector<std::string> new_values = {"new_default", "new_cf_1"};
  for (size_t i = 0; i < iterators.size(); ++i) {
    iterators[i]->Seek("key");
    ASSERT_OK(iterators[i]->status());
    ASSERT_TRUE(iterators[i]->Valid());
    ASSERT_EQ(new_values[i], iterators[i]->value());
    delete iterators[i];
  }
}

TEST_F(DBSecondaryTest, StartFromInconsistent) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        ASSERT_NE(nullptr, arg);
        *(static_cast<Status*>(arg)) = Status::Corruption("Inject corruption");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Options options1;
  options1.env = env_;
  Status s = TryOpenSecondary(options1);
  ASSERT_TRUE(s.IsCorruption());
}

TEST_F(DBSecondaryTest, InconsistencyDuringCatchUp) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Flush());

  Options options1;
  options1.env = env_;
  OpenSecondary(options1);

  {
    std::string value;
    ASSERT_OK(db_secondary_->Get(ReadOptions(), "foo", &value));
    ASSERT_EQ("value", value);
  }

  ASSERT_OK(Put("bar", "value1"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::CheckConsistencyBeforeReturn", [&](void* arg) {
        ASSERT_NE(nullptr, arg);
        *(static_cast<Status*>(arg)) = Status::Corruption("Inject corruption");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = db_secondary_->TryCatchUpWithPrimary();
  ASSERT_TRUE(s.IsCorruption());
}

TEST_F(DBSecondaryTest, OpenWithTransactionDB) {
  Options options = CurrentOptions();
  options.create_if_missing = true;

  TransactionDB* txn_db = nullptr;
  ASSERT_NO_FATAL_FAILURE(RecreatePrimaryAsTransactionDB(options, &txn_db));

  std::vector<std::string> cfs = {"new_CF"};
  CreateColumnFamilies(cfs, options);
  ASSERT_EQ(handles_.size(), 1);

  WriteOptions wopts;
  TransactionOptions txn_opts;
  Transaction* txn1 = txn_db->BeginTransaction(wopts, txn_opts, nullptr);
  ASSERT_NE(txn1, nullptr);
  ASSERT_OK(txn1->Put(handles_[0], "k1", "v1"));
  ASSERT_OK(txn1->Commit());
  delete txn1;

  options = CurrentOptions();
  options.max_open_files = -1;
  ASSERT_OK(TryOpenSecondary(options));
}

class DBSecondaryTestWithTimestamp : public DBSecondaryTestBase {
 public:
  explicit DBSecondaryTestWithTimestamp()
      : DBSecondaryTestBase("db_secondary_test_with_timestamp") {}
};
TEST_F(DBSecondaryTestWithTimestamp, IteratorAndGetReadTimestampSizeMismatch) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::string write_timestamp = Timestamp(1, 0);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), write_timestamp,
                        "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  std::string different_size_read_timestamp;
  PutFixed32(&different_size_read_timestamp, 2);
  Slice different_size_read_ts = different_size_read_timestamp;
  read_opts.timestamp = &different_size_read_ts;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
  }

  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    std::string value_from_get;
    std::string timestamp;
    ASSERT_TRUE(db_->Get(read_opts, Key1(key), &value_from_get, &timestamp)
                    .IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp,
       IteratorAndGetReadTimestampSpecifiedWithoutWriteTimestamp) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  const std::string read_timestamp = Timestamp(2, 0);
  Slice read_ts = read_timestamp;
  read_opts.timestamp = &read_ts;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
  }

  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    std::string value_from_get;
    std::string timestamp;
    ASSERT_TRUE(db_->Get(read_opts, Key1(key), &value_from_get, &timestamp)
                    .IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp,
       IteratorAndGetWriteWithTimestampReadWithoutTimestamp) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::string write_timestamp = Timestamp(1, 0);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), write_timestamp,
                        "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
  }

  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    std::string value_from_get;
    ASSERT_TRUE(
        db_->Get(read_opts, Key1(key), &value_from_get).IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp, IteratorAndGet) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::vector<uint64_t> start_keys = {1, 0};
  const std::vector<std::string> write_timestamps = {Timestamp(1, 0),
                                                     Timestamp(3, 0)};
  const std::vector<std::string> read_timestamps = {Timestamp(2, 0),
                                                    Timestamp(4, 0)};
  for (size_t i = 0; i < write_timestamps.size(); ++i) {
    WriteOptions write_opts;
    for (uint64_t key = start_keys[i]; key <= kMaxKey; ++key) {
      Status s = db_->Put(write_opts, Key1(key), write_timestamps[i],
                          "value" + std::to_string(i));
      ASSERT_OK(s);
    }
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  auto get_value_and_check = [](DB* db, ReadOptions read_opts, Slice key,
                                Slice expected_value,
                                const std::string& expected_ts) {
    std::string value_from_get;
    std::string timestamp;
    ASSERT_OK(db->Get(read_opts, key.ToString(), &value_from_get, &timestamp));
    ASSERT_EQ(expected_value, value_from_get);
    ASSERT_EQ(expected_ts, timestamp);
  };
  for (size_t i = 0; i < read_timestamps.size(); ++i) {
    ReadOptions read_opts;
    Slice read_ts = read_timestamps[i];
    read_opts.timestamp = &read_ts;
    std::unique_ptr<Iterator> it(db_->NewIterator(read_opts));
    int count = 0;
    uint64_t key = 0;
    // Forward iterate.
    for (it->Seek(Key1(0)), key = start_keys[i]; it->Valid();
         it->Next(), ++count, ++key) {
      CheckIterUserEntry(it.get(), Key1(key), kTypeValue,
                         "value" + std::to_string(i), write_timestamps[i]);
      get_value_and_check(db_.get(), read_opts, it->key(), it->value(),
                          write_timestamps[i]);
    }
    ASSERT_OK(it->status());
    size_t expected_count = kMaxKey - start_keys[i] + 1;
    ASSERT_EQ(expected_count, count);

    // Backward iterate.
    count = 0;
    for (it->SeekForPrev(Key1(kMaxKey)), key = kMaxKey; it->Valid();
         it->Prev(), ++count, --key) {
      CheckIterUserEntry(it.get(), Key1(key), kTypeValue,
                         "value" + std::to_string(i), write_timestamps[i]);
      get_value_and_check(db_.get(), read_opts, it->key(), it->value(),
                          write_timestamps[i]);
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(static_cast<size_t>(kMaxKey) - start_keys[i] + 1, count);

    // SeekToFirst()/SeekToLast() with lower/upper bounds.
    // Then iter with lower and upper bounds.
    uint64_t l = 0;
    uint64_t r = kMaxKey + 1;
    while (l < r) {
      std::string lb_str = Key1(l);
      Slice lb = lb_str;
      std::string ub_str = Key1(r);
      Slice ub = ub_str;
      read_opts.iterate_lower_bound = &lb;
      read_opts.iterate_upper_bound = &ub;
      it.reset(db_->NewIterator(read_opts));
      for (it->SeekToFirst(), key = std::max(l, start_keys[i]), count = 0;
           it->Valid(); it->Next(), ++key, ++count) {
        CheckIterUserEntry(it.get(), Key1(key), kTypeValue,
                           "value" + std::to_string(i), write_timestamps[i]);
        get_value_and_check(db_.get(), read_opts, it->key(), it->value(),
                            write_timestamps[i]);
      }
      ASSERT_OK(it->status());
      ASSERT_EQ(r - std::max(l, start_keys[i]), count);

      for (it->SeekToLast(), key = std::min(r, kMaxKey + 1), count = 0;
           it->Valid(); it->Prev(), --key, ++count) {
        CheckIterUserEntry(it.get(), Key1(key - 1), kTypeValue,
                           "value" + std::to_string(i), write_timestamps[i]);
        get_value_and_check(db_.get(), read_opts, it->key(), it->value(),
                            write_timestamps[i]);
      }
      ASSERT_OK(it->status());
      l += (kMaxKey / 100);
      r -= (kMaxKey / 100);
    }
  }
  Close();
}

TEST_F(DBSecondaryTestWithTimestamp, IteratorsReadTimestampSizeMismatch) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::string write_timestamp = Timestamp(1, 0);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), write_timestamp,
                        "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  std::string different_size_read_timestamp;
  PutFixed32(&different_size_read_timestamp, 2);
  Slice different_size_read_ts = different_size_read_timestamp;
  read_opts.timestamp = &different_size_read_ts;
  {
    std::vector<Iterator*> iters;
    ASSERT_TRUE(
        db_->NewIterators(read_opts, {db_->DefaultColumnFamily()}, &iters)
            .IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp, FullHistoryTsLowSanityCheckFail) {
  Options options = CurrentOptions();
  options.env = env_;
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  // Use UDT in memtable only feature for this test, so we can control that
  // newly set `full_history_ts_low` collapse history when Flush happens.
  options.persist_user_defined_timestamps = false;
  options.allow_concurrent_memtable_write = false;
  DestroyAndReopen(options);

  std::string write_ts;
  PutFixed64(&write_ts, 1);
  ASSERT_OK(db_->Put(WriteOptions(), "foo", write_ts, "val1"));

  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, 3);
  ASSERT_OK(db_->IncreaseFullHistoryTsLow(db_->DefaultColumnFamily(),
                                          full_history_ts_low));
  ASSERT_OK(Flush(0));

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  // Reading below full_history_ts_low fails a sanity check.
  std::string read_ts;
  PutFixed64(&read_ts, 2);
  Slice read_ts_slice = read_ts;
  ReadOptions read_opts;
  read_opts.timestamp = &read_ts_slice;

  // Get()
  std::string value;
  ASSERT_TRUE(db_->Get(read_opts, "foo", &value).IsInvalidArgument());

  // NewIterator()
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_opts, db_->DefaultColumnFamily()));
  ASSERT_TRUE(iter->status().IsInvalidArgument());

  // NewIterators()
  std::vector<ColumnFamilyHandle*> cfhs = {db_->DefaultColumnFamily()};
  std::vector<Iterator*> iterators;
  ASSERT_TRUE(
      db_->NewIterators(read_opts, cfhs, &iterators).IsInvalidArgument());
  Close();
}

TEST_F(DBSecondaryTestWithTimestamp,
       IteratorsReadTimestampSpecifiedWithoutWriteTimestamp) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  const std::string read_timestamp = Timestamp(2, 0);
  Slice read_ts = read_timestamp;
  read_opts.timestamp = &read_ts;
  {
    std::vector<Iterator*> iters;
    ASSERT_TRUE(
        db_->NewIterators(read_opts, {db_->DefaultColumnFamily()}, &iters)
            .IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp,
       IteratorsWriteWithTimestampReadWithoutTimestamp) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::string write_timestamp = Timestamp(1, 0);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), write_timestamp,
                        "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  {
    std::vector<Iterator*> iters;
    ASSERT_TRUE(
        db_->NewIterators(read_opts, {db_->DefaultColumnFamily()}, &iters)
            .IsInvalidArgument());
  }

  Close();
}

TEST_F(DBSecondaryTestWithTimestamp, Iterators) {
  const int kNumKeysPerFile = 128;
  const uint64_t kMaxKey = 1024;
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(kNumKeysPerFile));
  DestroyAndReopen(options);
  const std::string write_timestamp = Timestamp(1, 0);
  const std::string read_timestamp = Timestamp(2, 0);
  WriteOptions write_opts;
  for (uint64_t key = 0; key <= kMaxKey; ++key) {
    Status s = db_->Put(write_opts, Key1(key), write_timestamp,
                        "value" + std::to_string(key));
    ASSERT_OK(s);
  }

  // Reopen the database as secondary instance to test its timestamp support.
  Close();
  options.max_open_files = -1;
  ASSERT_OK(ReopenAsSecondary(options));

  ReadOptions read_opts;
  Slice read_ts = read_timestamp;
  read_opts.timestamp = &read_ts;
  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(read_opts, {db_->DefaultColumnFamily()}, &iters));
  ASSERT_EQ(static_cast<uint64_t>(1), iters.size());

  int count = 0;
  uint64_t key = 0;
  // Forward iterate.
  for (iters[0]->Seek(Key1(0)), key = 0; iters[0]->Valid();
       iters[0]->Next(), ++count, ++key) {
    CheckIterUserEntry(iters[0], Key1(key), kTypeValue,
                       "value" + std::to_string(key), write_timestamp);
  }
  ASSERT_OK(iters[0]->status());

  size_t expected_count = kMaxKey - 0 + 1;
  ASSERT_EQ(expected_count, count);
  delete iters[0];

  Close();
}

TEST_F(DBSecondaryTest, GetLiveFilesOnSecondary) {
  Options options;
  options.env = env_;
  options.level0_file_num_compaction_trigger = 4;
  Reopen(options);

  // Write some data and flush to create SST files on the primary.
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(Flush());
  }

  // Open secondary and verify GetLiveFiles works.
  Options options1;
  options1.env = env_;
  options1.max_open_files = -1;
  OpenSecondary(options1);

  std::vector<std::string> live_files;
  uint64_t manifest_size = 0;
  ASSERT_OK(db_secondary_->GetLiveFiles(live_files, &manifest_size));
  ASSERT_GT(live_files.size(), 0);
  ASSERT_GT(manifest_size, 0);

  // Should contain SST files, CURRENT, MANIFEST, and OPTIONS.
  bool has_sst = false;
  bool has_current = false;
  bool has_manifest = false;
  for (const auto& f : live_files) {
    if (f.find(".sst") != std::string::npos) {
      has_sst = true;
    } else if (f.find("CURRENT") != std::string::npos) {
      has_current = true;
    } else if (f.find("MANIFEST") != std::string::npos) {
      has_manifest = true;
    }
  }
  ASSERT_TRUE(has_sst);
  ASSERT_TRUE(has_current);
  ASSERT_TRUE(has_manifest);

  // Write more data on primary, catch up, and verify the file list updates.
  ASSERT_OK(Put("key3", "value3"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_secondary_->TryCatchUpWithPrimary());

  std::vector<std::string> live_files_after;
  uint64_t manifest_size_after = 0;
  ASSERT_OK(
      db_secondary_->GetLiveFiles(live_files_after, &manifest_size_after));
  ASSERT_GT(live_files_after.size(), live_files.size());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
