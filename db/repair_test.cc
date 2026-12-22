//  Copyright (c) 2016-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <atomic>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "db/blob/blob_index.h"
#include "db/blog/blog_format.h"
#include "db/blog/blog_reader.h"
#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/db_with_timestamp_test_util.h"
#include "db/log_format.h"
#include "db/write_batch_internal.h"
#include "file/file_util.h"
#include "file/sequence_file_reader.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/wal_iterator.h"
#include "table/unique_id_impl.h"
#include "util/random.h"
#include "util/string_util.h"
#include "utilities/blob_db/blob_db.h"

namespace ROCKSDB_NAMESPACE {

class RepairTest : public DBTestBase {
 public:
  RepairTest() : DBTestBase("repair_test", /*env_do_fsync=*/true) {}

  Status GetFirstSstPath(std::string* first_sst_path) {
    assert(first_sst_path != nullptr);
    first_sst_path->clear();
    uint64_t manifest_size;
    std::vector<std::string> files;
    Status s = db_->GetLiveFiles(files, &manifest_size);
    if (s.ok()) {
      auto sst_iter =
          std::find_if(files.begin(), files.end(), [](const std::string& file) {
            uint64_t number;
            FileType type;
            bool ok = ParseFileName(file, &number, &type);
            return ok && type == kTableFile;
          });
      *first_sst_path = sst_iter == files.end() ? "" : dbname_ + *sst_iter;
    }
    return s;
  }

  void ReopenWithSstIdVerify() {
    std::atomic_int verify_passed{0};
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTable::Open::PassedVerifyUniqueId", [&](void* arg) {
          // override job status
          auto id = static_cast<UniqueId64x2*>(arg);
          assert(*id != kNullUniqueId64x2);
          verify_passed++;
        });
    SyncPoint::GetInstance()->EnableProcessing();
    auto options = CurrentOptions();
    options.verify_sst_unique_id_in_manifest = true;
    Reopen(options);

    ASSERT_GT(verify_passed, 0);
    SyncPoint::GetInstance()->DisableProcessing();
  }
};

TEST_F(RepairTest, SortRepairedDBL0ByEpochNumber) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);

  ASSERT_OK(Put("k1", "oldest"));
  ASSERT_OK(Put("k1", "older"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_OK(Put("k1", "old"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("k1", "new"));

  std::vector<FileMetaData*> level0_files = GetLevelFileMetadatas(0 /* level*/);
  ASSERT_EQ(level0_files.size(), 1);
  ASSERT_EQ(level0_files[0]->epoch_number, 2);
  std::vector<FileMetaData*> level1_files = GetLevelFileMetadatas(1 /* level*/);
  ASSERT_EQ(level1_files.size(), 1);
  ASSERT_EQ(level1_files[0]->epoch_number, 1);

  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));

  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));
  ReopenWithSstIdVerify();

  EXPECT_EQ(Get("k1"), "new");

  level0_files = GetLevelFileMetadatas(0 /* level*/);
  ASSERT_EQ(level0_files.size(), 3);
  EXPECT_EQ(level0_files[0]->epoch_number, 3);
  EXPECT_EQ(level0_files[1]->epoch_number, 2);
  EXPECT_EQ(level0_files[2]->epoch_number, 1);
  level1_files = GetLevelFileMetadatas(1 /* level*/);
  ASSERT_EQ(level1_files.size(), 0);
}

TEST_F(RepairTest, LostManifest) {
  // Add a couple SST files, delete the manifest, and verify RepairDB() saves
  // the day.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  // Need to get path before Close() deletes db_, but delete it after Close() to
  // ensure Close() didn't change the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));
  ReopenWithSstIdVerify();

  ASSERT_EQ(Get("key"), "val");
  ASSERT_EQ(Get("key2"), "val2");
}

TEST_F(RepairTest, RecoverPastCorruptedWalRecord) {
  for (bool blog : {false, true}) {
    SCOPED_TRACE(blog ? "blog WAL" : "legacy WAL");
    Options options = CurrentOptions();
    options.use_blog_format_for_wals = blog;
    options.wal_compression = kNoCompression;
    DestroyAndReopen(options);
    ASSERT_OK(Put("key1", std::string(1000, 'a')));
    ASSERT_OK(Put("key2", std::string(1000, 'b')));
    // Legacy readers resynchronize at block boundaries after a bad checksum.
    ASSERT_OK(Put("filler", std::string(40000, 'f')));
    ASSERT_OK(Put("key3", std::string(1000, 'c')));
    VectorLogPtr wal_files;
    ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
    ASSERT_EQ(wal_files.size(), 1U);
    const std::string wal_path =
        LogFileName(dbname_, wal_files[0]->LogNumber());
    const std::string manifest_path =
        DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
    Close();

    std::string contents;
    ASSERT_OK(ReadFileToString(env_, wal_path, &contents));
    const size_t pos = contents.find(std::string(1000, 'b'));
    ASSERT_NE(pos, std::string::npos);
    contents[pos + 500] = 'Z';
    ASSERT_OK(
        WriteStringToFile(env_, contents, wal_path, /*should_sync=*/true));
    ASSERT_OK(env_->DeleteFile(manifest_path));
    ASSERT_OK(RepairDB(dbname_, options));
    Reopen(options);
    EXPECT_EQ(Get("key1"), std::string(1000, 'a'));
    EXPECT_EQ(Get("key2"), "NOT_FOUND");
    EXPECT_EQ(Get("key3"), std::string(1000, 'c'));
    Close();
  }
}

TEST_F(RepairTest, RecycledLegacyWalReportsNoCorruption) {
  class WalDropCountingLogger : public Logger {
   public:
    using Logger::Logv;
    void Logv(const char* format, va_list /*ap*/) override {
      if (std::strstr(format, "dropping") != nullptr) {
        drop_count++;
      }
    }
    std::atomic<int> drop_count{0};
  };

  Options options = CurrentOptions();
  // Legacy WAL recycling is disabled in kTolerateCorruptedTailRecords.
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  options.recycle_log_file_num = 1;
  options.wal_compression = kNoCompression;
  DestroyAndReopen(options);
  // Retire WALs holding large records so the current WAL reuses one of them.
  // The stale tail must extend past the first block, or the legacy reader
  // reaches EOF and stops quietly in every mode.
  constexpr size_t kLargeValueSize = 3 * log::kBlockSize;
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(
        Put("large" + std::to_string(i), std::string(kLargeValueSize, 'x')));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  }
  ASSERT_OK(Put("small", "value"));
  std::unique_ptr<LogFile> wal;
  ASSERT_OK(dbfull()->GetCurrentWalFile(&wal));
  const std::string wal_path = LogFileName(dbname_, wal->LogNumber());
  std::string contents;
  ASSERT_OK(ReadFileToString(env_, wal_path, &contents));
  Close();
  ASSERT_GT(contents.size(), kLargeValueSize);
  // Close trims the previous incarnation's stale tail; restore it as a crash
  // would have left it.
  ASSERT_OK(WriteStringToFile(env_, contents, wal_path, /*should_sync=*/true));

  auto logger = std::make_shared<WalDropCountingLogger>();
  options.info_log = logger;
  ASSERT_OK(RepairDB(dbname_, options));
  EXPECT_EQ(logger->drop_count.load(), 0);
  Reopen(options);
  EXPECT_EQ(Get("small"), "value");
  Close();
}

TEST_F(RepairTest, LostManifestMoreDbFeatures) {
  // Add a couple SST files, delete the manifest, and verify RepairDB() saves
  // the day.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Put("key3", "val3"));
  ASSERT_OK(Put("key4", "val4"));
  ASSERT_OK(Flush());
  // Test an SST file containing only a range tombstone
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "key2",
                             "key3z"));
  ASSERT_OK(Flush());
  // Need to get path before Close() deletes db_, but delete it after Close() to
  // ensure Close() didn't change the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));

  // repair from sst should work with unique_id verification
  ReopenWithSstIdVerify();

  ASSERT_EQ(Get("key"), "val");
  ASSERT_EQ(Get("key2"), "NOT_FOUND");
  ASSERT_EQ(Get("key3"), "NOT_FOUND");
  ASSERT_EQ(Get("key4"), "val4");
}

TEST_F(RepairTest, CorruptManifest) {
  // Manifest is in an invalid format. Expect a full recovery.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  // Need to get path before Close() deletes db_, but overwrite it after Close()
  // to ensure Close() didn't change the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(manifest_path));

  ASSERT_OK(CreateFile(env_->GetFileSystem(), manifest_path, "blah",
                       false /* use_fsync */));
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));

  ReopenWithSstIdVerify();

  ASSERT_EQ(Get("key"), "val");
  ASSERT_EQ(Get("key2"), "val2");
}

TEST_F(RepairTest, IncompleteManifest) {
  // In this case, the manifest is valid but does not reference all of the SST
  // files. Expect a full recovery.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  std::string orig_manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  CopyFile(orig_manifest_path, orig_manifest_path + ".tmp");
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  // Need to get path before Close() deletes db_, but overwrite it after Close()
  // to ensure Close() didn't change the manifest.
  std::string new_manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(new_manifest_path));
  // Replace the manifest with one that is only aware of the first SST file.
  CopyFile(orig_manifest_path + ".tmp", new_manifest_path);
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));

  ReopenWithSstIdVerify();

  ASSERT_EQ(Get("key"), "val");
  ASSERT_EQ(Get("key2"), "val2");
}

TEST_F(RepairTest, PostRepairSstFileNumbering) {
  // Verify after a DB is repaired, new files will be assigned higher numbers
  // than old files.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  uint64_t pre_repair_file_num = dbfull()->TEST_Current_Next_FileNo();
  Close();

  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));

  ReopenWithSstIdVerify();

  uint64_t post_repair_file_num = dbfull()->TEST_Current_Next_FileNo();
  ASSERT_GE(post_repair_file_num, pre_repair_file_num);
}

TEST_F(RepairTest, LostSst) {
  // Delete one of the SST files but preserve the manifest that refers to it,
  // then verify the DB is still usable for the intact SST.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  std::string sst_path;
  ASSERT_OK(GetFirstSstPath(&sst_path));
  ASSERT_FALSE(sst_path.empty());
  ASSERT_OK(env_->DeleteFile(sst_path));

  Close();
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));
  ReopenWithSstIdVerify();

  // Exactly one of the key-value pairs should be in the DB now.
  ASSERT_TRUE((Get("key") == "val") != (Get("key2") == "val2"));
}

TEST_F(RepairTest, CorruptSst) {
  // Corrupt one of the SST files but preserve the manifest that refers to it,
  // then verify the DB is still usable for the intact SST.
  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key2", "val2"));
  ASSERT_OK(Flush());
  std::string sst_path;
  ASSERT_OK(GetFirstSstPath(&sst_path));
  ASSERT_FALSE(sst_path.empty());

  ASSERT_OK(CreateFile(env_->GetFileSystem(), sst_path, "blah",
                       false /* use_fsync */));

  Close();
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));
  ReopenWithSstIdVerify();

  // Exactly one of the key-value pairs should be in the DB now.
  ASSERT_TRUE((Get("key") == "val") != (Get("key2") == "val2"));
}

TEST_F(RepairTest, UnflushedSst) {
  // This test case invokes repair while some data is unflushed, then verifies
  // that data is in the db.
  ASSERT_OK(Put("key", "val"));
  VectorLogPtr wal_files;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 1);
  {
    uint64_t total_ssts_size;
    std::unordered_map<std::string, uint64_t> sst_files;
    ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
    ASSERT_EQ(total_ssts_size, 0);
  }
  // Need to get path before Close() deletes db_, but delete it after Close() to
  // ensure Close() didn't change the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));
  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));
  ReopenWithSstIdVerify();

  ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 0);
  {
    uint64_t total_ssts_size;
    std::unordered_map<std::string, uint64_t> sst_files;
    ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
    ASSERT_GT(total_ssts_size, 0);
  }
  ASSERT_EQ(Get("key"), "val");
}

TEST_F(RepairTest, RepairBlogWal) {
  // Repair must replay blog-format WALs, not misparse them as legacy framing
  // (repair continues past corruption, so a misparse silently drops data).
  Options options = CurrentOptions();
  options.use_blog_format_for_wals = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "val"));
  VectorLogPtr wal_files;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 1);
  // Guard against a vacuous pass: the WAL under repair must be blog-format.
  {
    std::string wal_contents;
    ASSERT_OK(ReadFileToString(
        env_, LogFileName(dbname_, wal_files[0]->LogNumber()), &wal_contents));
    ASSERT_TRUE(
        BlogFileHeader::IsBlogFormat(wal_contents.data(), wal_contents.size()));
  }
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));
  ASSERT_OK(RepairDB(dbname_, options));
  ReopenWithSstIdVerify();
  ASSERT_EQ(Get("key"), "val");
}

// Test parameters:
// param 0): paranoid file check
// param 1): user-defined timestamp test mode
class RepairTestWithTimestamp
    : public DBBasicTestWithTimestampBase,
      public testing::WithParamInterface<
          std::tuple<bool, test::UserDefinedTimestampTestMode>> {
 public:
  RepairTestWithTimestamp()
      : DBBasicTestWithTimestampBase("repair_test_with_timestamp") {}

  Status Put(const Slice& key, const Slice& ts, const Slice& value) {
    WriteOptions write_opts;
    return db_->Put(write_opts, handles_[0], key, ts, value);
  }

  void CheckGet(const ReadOptions& read_opts, const Slice& key,
                const std::string& expected_value,
                const std::string& expected_ts) {
    std::string actual_value;
    std::string actual_ts;
    ASSERT_OK(db_->Get(read_opts, handles_[0], key, &actual_value, &actual_ts));
    ASSERT_EQ(expected_value, actual_value);
    ASSERT_EQ(expected_ts, actual_ts);
  }

  void CheckFileBoundaries(const Slice& smallest_user_key,
                           const Slice& largest_user_key) {
    std::vector<std::vector<FileMetaData>> level_to_files;
    dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                    &level_to_files);
    ASSERT_GT(level_to_files.size(), 1);
    // L0 only has one SST file.
    ASSERT_EQ(level_to_files[0].size(), 1);
    auto file_meta = level_to_files[0][0];
    ASSERT_EQ(smallest_user_key, file_meta.smallest.user_key());
    ASSERT_EQ(largest_user_key, file_meta.largest.user_key());
  }
};

TEST_P(RepairTestWithTimestamp, UnflushedSst) {
  Destroy(last_options_);

  bool paranoid_file_checks = std::get<0>(GetParam());
  bool persist_udt = test::ShouldPersistUDT(std::get<1>(GetParam()));
  std::string smallest_ukey_without_ts = "bar";
  std::string largest_ukey_without_ts = "foo";
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  std::string min_ts;
  std::string write_ts;
  PutFixed64(&min_ts, 0);
  PutFixed64(&write_ts, 1);
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  options.persist_user_defined_timestamps = persist_udt;
  if (!persist_udt) {
    options.allow_concurrent_memtable_write = false;
  }
  options.paranoid_file_checks = paranoid_file_checks;

  ColumnFamilyOptions cf_options(options);
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.emplace_back(kDefaultColumnFamilyName, cf_options);

  ASSERT_OK(DB::Open(options, dbname_, column_families, &handles_, &db_));

  ASSERT_OK(Put(smallest_ukey_without_ts, write_ts,
                smallest_ukey_without_ts + ":val"));
  ASSERT_OK(
      Put(largest_ukey_without_ts, write_ts, largest_ukey_without_ts + ":val"));
  VectorLogPtr wal_files;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 1);
  {
    uint64_t total_ssts_size;
    std::unordered_map<std::string, uint64_t> sst_files;
    ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
    ASSERT_EQ(total_ssts_size, 0);
  }
  // Need to get path before Close() deletes db_, but delete it after Close() to
  // ensure Close() didn't change the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));
  ASSERT_OK(RepairDB(dbname_, options));
  ASSERT_OK(DB::Open(options, dbname_, column_families, &handles_, &db_));

  ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
  ASSERT_EQ(wal_files.size(), 0);
  {
    uint64_t total_ssts_size;
    std::unordered_map<std::string, uint64_t> sst_files;
    ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
    ASSERT_GT(total_ssts_size, 0);
  }

  // Check file boundaries are correct for different
  // `persist_user_defined_timestamps` option values.
  if (persist_udt) {
    CheckFileBoundaries(smallest_ukey_without_ts + write_ts,
                        largest_ukey_without_ts + write_ts);
  } else {
    CheckFileBoundaries(smallest_ukey_without_ts + min_ts,
                        largest_ukey_without_ts + min_ts);
  }

  ReadOptions read_opts;
  Slice read_ts_slice = write_ts;
  read_opts.timestamp = &read_ts_slice;
  if (persist_udt) {
    CheckGet(read_opts, smallest_ukey_without_ts,
             smallest_ukey_without_ts + ":val", write_ts);
    CheckGet(read_opts, largest_ukey_without_ts,
             largest_ukey_without_ts + ":val", write_ts);
  } else {
    // TODO(yuzhangyu): currently when `persist_user_defined_timestamps` is
    //  false, ts is unconditionally stripped during flush.
    //  When `full_history_ts_low` is set and respected during flush.
    //  We should prohibit reading below `full_history_ts_low` all together.
    CheckGet(read_opts, smallest_ukey_without_ts,
             smallest_ukey_without_ts + ":val", min_ts);
    CheckGet(read_opts, largest_ukey_without_ts,
             largest_ukey_without_ts + ":val", min_ts);
  }
}

// Param 0: paranoid file check
// Param 1: test mode for the user-defined timestamp feature
INSTANTIATE_TEST_CASE_P(
    UnflushedSst, RepairTestWithTimestamp,
    ::testing::Combine(
        ::testing::Bool(),
        ::testing::Values(
            test::UserDefinedTimestampTestMode::kStripUserDefinedTimestamp,
            test::UserDefinedTimestampTestMode::kNormal)));

// Without the MANIFEST, RepairDB() cannot tell a WAL (blob_direct_write_v2)
// that flushes already recorded as a blob file from one that holds unflushed
// writes, so it refuses a DB whose WALs, or WALs renamed to blob files, hold
// blob records, before changing anything.
class RepairBlobDirectWriteV2Test : public RepairTest {
 protected:
  Options BdwV2Options(bool separate_wal_dir) {
    Options options = CurrentOptions();
    options.use_blog_format_for_wals = true;
    options.blob_direct_write_v2 = true;
    options.enable_blob_files = true;
    options.min_blob_size = 64;
    // Keeps unflushed writes in the active WAL at close.
    options.avoid_flush_during_shutdown = true;
    if (separate_wal_dir) {
      options.wal_dir = alternative_wal_dir_;
    }
    return options;
  }

  // The contents of every DB file in the DB and WAL directories, by path,
  // except the info logs and the lock file, which RepairDB() opens; other
  // entries (directories) by name only.
  std::map<std::string, std::string> DbFiles(const Options& options) {
    std::map<std::string, std::string> files;
    std::set<std::string> dirs{dbname_};
    if (!options.wal_dir.empty()) {
      dirs.insert(options.wal_dir);
    }
    for (const DbPath& db_path : options.db_paths) {
      dirs.insert(db_path.path);
    }
    for (const std::string& dir : dirs) {
      std::vector<std::string> children;
      EXPECT_OK(env_->GetChildren(dir, &children));
      for (const std::string& child : children) {
        if (child.rfind("LOG", 0) == 0) {
          continue;
        }
        std::string path = dir;
        path.push_back('/');
        path.append(child);
        uint64_t number = 0;
        FileType type;
        if (!ParseFileName(child, &number, &type)) {
          files[path] = "<not a DB file>";
        } else if (type != kDBLockFile) {
          EXPECT_OK(ReadFileToString(env_, path, &files[path])) << path;
        }
      }
    }
    return files;
  }

  // Asserts that RepairDB() refuses the DB with NotSupported naming
  // `file_name`, and changes no file.
  void AssertRepairRefused(const Options& options,
                           const std::string& file_name) {
    const std::map<std::string, std::string> before = DbFiles(options);
    const Status s = RepairDB(dbname_, options);
    ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
    ASSERT_NE(s.ToString().find(file_name), std::string::npos) << s.ToString();
    const std::map<std::string, std::string> after = DbFiles(options);
    std::vector<std::string> before_paths;
    before_paths.reserve(before.size());
    for (const auto& [path, contents] : before) {
      before_paths.push_back(path);
    }
    std::vector<std::string> after_paths;
    after_paths.reserve(after.size());
    for (const auto& [path, contents] : after) {
      after_paths.push_back(path);
    }
    ASSERT_EQ(after_paths, before_paths);
    for (const auto& [path, contents] : before) {
      ASSERT_TRUE(after.at(path) == contents) << path;
    }
  }

  // Puts `count` values of `value_size` bytes and one small inline value
  // under keys starting with `prefix`, recording them in `expected`.
  void PutValues(const std::string& prefix, int count, int value_size,
                 Random* rnd, std::map<std::string, std::string>* expected) {
    for (int i = 0; i < count; ++i) {
      const std::string key = prefix + std::to_string(i);
      (*expected)[key] = rnd->RandomString(value_size);
      ASSERT_OK(Put(key, (*expected)[key]));
    }
    (*expected)[prefix + "small"] = "s";
    ASSERT_OK(Put(prefix + "small", "s"));
  }

  void VerifyValues(const std::map<std::string, std::string>& expected) {
    for (const auto& [key, value] : expected) {
      ASSERT_EQ(Get(key), value) << key;
    }
  }

  // Flips every byte of the records of the blog file at `path` whose types
  // `damaged` holds, from its first blob preamble on.
  void DamageRecords(const std::string& path,
                     const std::set<BlogRecordType>& damaged) {
    std::unique_ptr<SequentialFileReader> file_reader;
    ASSERT_OK(SequentialFileReader::Create(env_->GetFileSystem(), path,
                                           FileOptions(), &file_reader,
                                           /*dbg=*/nullptr,
                                           /*rate_limiter=*/nullptr));
    BlogFileReader reader(std::move(file_reader), /*reporter=*/nullptr,
                          /*verify_checksums=*/true,
                          /*initial_data=*/std::string());
    BlogFileHeader header;
    ASSERT_OK(reader.ReadHeader(&header));
    std::vector<std::pair<uint64_t, bool>> starts;
    BlogRecordType type;
    Slice record;
    std::string scratch;
    uint64_t offset = 0;
    bool preamble_seen = false;
    while (reader.ReadRecord(&type, &record, &scratch, &offset).ok()) {
      preamble_seen |= type == kBlogPreambleStartRecord;
      starts.emplace_back(offset, preamble_seen && damaged.count(type) > 0);
    }
    std::string contents;
    ASSERT_OK(ReadFileToString(env_, path, &contents));
    for (size_t i = 0; i < starts.size(); ++i) {
      const size_t end = i + 1 < starts.size()
                             ? lossless_cast<size_t>(starts[i + 1].first)
                             : contents.size();
      for (size_t pos = lossless_cast<size_t>(starts[i].first);
           starts[i].second && pos < end; ++pos) {
        contents[pos] ^= 0x55;
      }
    }
    ASSERT_OK(WriteStringToFile(env_, contents, path, /*should_sync=*/true));
  }

  // Writes values that a flush records in a WAL renamed to a blob file, closes
  // the DB, and returns the renamed file's path, setting `*number` to its
  // number.
  std::string CloseWithRenamedWal(const Options& options, uint64_t* number) {
    DestroyAndReopen(options);
    EXPECT_OK(Put("separated", std::string(1000, 'v')));
    EXPECT_OK(Put("inline", "i"));
    *number = dbfull()->TEST_LogfileNumber();
    EXPECT_OK(Flush());
    EXPECT_OK(dbfull()->TEST_WaitForBackgroundWork());
    EXPECT_OK(dbfull()->TEST_WaitForPurge());
    const std::string path = BlobFileName(
        options.wal_dir.empty() ? dbname_ : options.wal_dir, *number);
    EXPECT_OK(env_->FileExists(path));
    Close();
    return path;
  }

  // Closes the DB, deletes its MANIFEST and repairs it.
  void LoseManifestAndRepair(const Options& options) {
    const std::string manifest_path =
        DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
    Close();
    ASSERT_OK(env_->DeleteFile(manifest_path));
    ASSERT_OK(RepairDB(dbname_, options));
  }
};

// The active WAL holds blob records: refused, and the DB still opens with
// every value.
TEST_F(RepairBlobDirectWriteV2Test, RefusesActiveBlobBearingBlog) {
  for (bool separate_wal_dir : {false, true}) {
    SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir));
    Options options = BdwV2Options(separate_wal_dir);
    DestroyAndReopen(options);
    Random rnd(301);
    std::map<std::string, std::string> expected;
    ASSERT_NO_FATAL_FAILURE(PutValues("k", 4, 1000, &rnd, &expected));
    const uint64_t active = dbfull()->TEST_LogfileNumber();
    Close();

    ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, LogFileName(active)));
    Reopen(options);
    ASSERT_NO_FATAL_FAILURE(VerifyValues(expected));
    Close();
  }
}

// Every blob and preamble record of the WAL is lost, but a batch still
// references them: refused.
TEST_F(RepairBlobDirectWriteV2Test, RefusesWalWithAllBlobRecordsDamaged) {
  Options options = BdwV2Options(/*separate_wal_dir=*/false);
  DestroyAndReopen(options);
  ASSERT_OK(Put("separated", std::string(1000, 'v')));
  ASSERT_OK(Put("inline", "i"));
  const uint64_t active = dbfull()->TEST_LogfileNumber();
  Close();
  ASSERT_NO_FATAL_FAILURE(
      DamageRecords(LogFileName(dbname_, active),
                    {kBlogPreambleStartRecord, kBlogBlobRecord}));
  ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, LogFileName(active)));
}

// Every batch referencing the WAL's blob records is lost, but its blob
// records are intact and inline batches survive: refused.
TEST_F(RepairBlobDirectWriteV2Test,
       RefusesWalWithAllReferencingBatchesDamaged) {
  Options options = BdwV2Options(/*separate_wal_dir=*/false);
  DestroyAndReopen(options);
  ASSERT_OK(Put("inline", "i"));
  ASSERT_OK(Put("separated", std::string(1000, 'v')));
  const uint64_t active = dbfull()->TEST_LogfileNumber();
  Close();
  // The WriteBatch record after the preamble references its blob.
  ASSERT_NO_FATAL_FAILURE(
      DamageRecords(LogFileName(dbname_, active), {kBlogWriteBatchRecord}));
  ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, LogFileName(active)));
}

// A blob file written by flush in the WAL directory, blog-format or legacy,
// is not a WAL: repair goes on and ignores it, as it does for blob files
// without the option.
TEST_F(RepairBlobDirectWriteV2Test, IgnoresOrdinaryBlobFileInWalDir) {
  for (bool blog_format : {true, false}) {
    SCOPED_TRACE("blog_format=" + std::to_string(blog_format));
    Options options = BdwV2Options(/*separate_wal_dir=*/false);
    options.blob_direct_write_v2 = false;
    options.use_blog_format_for_blobs = blog_format;
    DestroyAndReopen(options);
    ASSERT_OK(Put("separated", std::string(1000, 'v')));
    ASSERT_OK(Flush());
    std::vector<std::string> children;
    ASSERT_OK(env_->GetChildren(dbname_, &children));
    bool has_blob_file = false;
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type;
      has_blob_file |=
          ParseFileName(child, &number, &type) && type == kBlobFile;
    }
    ASSERT_TRUE(has_blob_file);
    Close();
    ASSERT_OK(RepairDB(dbname_, options));
  }
}

// A flush promoted the only WAL with blob records to a blob file, renamed to
// NNNNNN.blob in the WAL directory once no longer a WAL; the active WAL holds
// only inline values. Refused with and without the MANIFEST.
TEST_F(RepairBlobDirectWriteV2Test, RefusesPromotedBlobBearingWal) {
  for (bool separate_wal_dir : {false, true}) {
    SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir));
    Options options = BdwV2Options(separate_wal_dir);
    DestroyAndReopen(options);
    Random rnd(302);
    std::map<std::string, std::string> expected;
    ASSERT_NO_FATAL_FAILURE(PutValues("k", 4, 1000, &rnd, &expected));
    const uint64_t promoted = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    // Renamed to a blob file by the flush's purge.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{promoted});
    ASSERT_OK(env_->FileExists(BlobFileName(
        separate_wal_dir ? alternative_wal_dir_ : dbname_, promoted)));
    ASSERT_NO_FATAL_FAILURE(PutValues("u", 4, 10, &rnd, &expected));
    ASSERT_NE(dbfull()->TEST_LogfileNumber(), promoted);
    Close();

    ASSERT_NO_FATAL_FAILURE(
        AssertRepairRefused(options, BlobFileName(promoted)));
    Reopen(options);
    ASSERT_NO_FATAL_FAILURE(VerifyValues(expected));
    ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{promoted});

    const std::string manifest_path =
        DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
    Close();
    ASSERT_OK(env_->DeleteFile(manifest_path));
    ASSERT_NO_FATAL_FAILURE(
        AssertRepairRefused(options, BlobFileName(promoted)));
  }
}

// When db_paths[0] != dbname_ and wal_dir is default (dbname_), renamed WALs
// live in dbname_, not db_paths[0]: RepairDB() must still find and refuse them.
TEST_F(RepairBlobDirectWriteV2Test, RefusesPromotedBlogWithCustomDbPaths) {
  Options options = BdwV2Options(/*separate_wal_dir=*/false);
  const std::string custom_db_path = dbname_ + "_db_path";
  ASSERT_OK(DestroyDir(env_, custom_db_path));
  ASSERT_OK(env_->CreateDirIfMissing(custom_db_path));
  options.db_paths.emplace_back(custom_db_path, 1024 * 1024 * 1024);
  DestroyAndReopen(options);
  Random rnd(305);
  std::map<std::string, std::string> expected;
  ASSERT_NO_FATAL_FAILURE(PutValues("k", 4, 1000, &rnd, &expected));
  const uint64_t promoted = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(GetBlobFileNumbers(), std::vector<uint64_t>{promoted});
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, promoted)));
  ASSERT_NO_FATAL_FAILURE(PutValues("u", 4, 10, &rnd, &expected));
  ASSERT_NE(dbfull()->TEST_LogfileNumber(), promoted);
  Close();

  ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, BlobFileName(promoted)));
  Reopen(options);
  ASSERT_NO_FATAL_FAILURE(VerifyValues(expected));
  Close();
  ASSERT_OK(DestroyDir(env_, custom_db_path));
}

// A renamed WAL whose records are all damaged is still refused: its header
// declares the WAL role.
TEST_F(RepairBlobDirectWriteV2Test, RefusesRenamedWalWithDamagedRecords) {
  for (bool separate_wal_dir : {false, true}) {
    SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir));
    const Options options = BdwV2Options(separate_wal_dir);
    uint64_t number = 0;
    const std::string path = CloseWithRenamedWal(options, &number);
    ASSERT_NO_FATAL_FAILURE(DamageRecords(
        path,
        {kBlogPreambleStartRecord, kBlogBlobRecord, kBlogWriteBatchRecord}));
    ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, BlobFileName(number)));
  }
}

// A blog-format blob file in the WAL directory whose fixed header fails its
// checksum (here its record type byte, which tells a WAL) may be a renamed
// WAL: refused.
TEST_F(RepairBlobDirectWriteV2Test, RefusesBlogBlobFileWithDamagedHeader) {
  for (bool separate_wal_dir : {false, true}) {
    SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir));
    const Options options = BdwV2Options(separate_wal_dir);
    uint64_t number = 0;
    const std::string path = CloseWithRenamedWal(options, &number);
    std::string contents;
    ASSERT_OK(ReadFileToString(env_, path, &contents));
    contents[14] ^= 0x7f;
    ASSERT_OK(WriteStringToFile(env_, contents, path, /*should_sync=*/true));
    ASSERT_NO_FATAL_FAILURE(AssertRepairRefused(options, BlobFileName(number)));
  }
}

// WALs without blob records (all values below min_blob_size) are
// repaired as without the option: converted to tables and moved to "lost".
TEST_F(RepairBlobDirectWriteV2Test, RepairsBlogsWithoutBlobRecords) {
  for (bool separate_wal_dir : {false, true}) {
    SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir));
    Options options = BdwV2Options(separate_wal_dir);
    const std::string wal_dir =
        separate_wal_dir ? alternative_wal_dir_ : dbname_;
    DestroyAndReopen(options);
    Random rnd(303);
    std::map<std::string, std::string> expected;
    ASSERT_NO_FATAL_FAILURE(PutValues("k", 4, 10, &rnd, &expected));
    const uint64_t flushed = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    ASSERT_NO_FATAL_FAILURE(PutValues("u", 4, 10, &rnd, &expected));
    const uint64_t active = dbfull()->TEST_LogfileNumber();
    ASSERT_NE(active, flushed);
    ASSERT_NO_FATAL_FAILURE(LoseManifestAndRepair(options));

    ASSERT_TRUE(env_->FileExists(LogFileName(wal_dir, active)).IsNotFound());
    ASSERT_OK(env_->FileExists(wal_dir + "/lost/" + LogFileName(active)));
    Reopen(options);
    ASSERT_NO_FATAL_FAILURE(VerifyValues(expected));
    ASSERT_TRUE(GetBlobFileNumbers().empty());
    Close();
  }
}

// Without blob_direct_write_v2 no WAL holds blob records, so nothing is
// refused: large values of integrated BlobDB in plain or blog-format WALs
// are repaired as without the option.
TEST_F(RepairBlobDirectWriteV2Test, RepairsWithoutBlobDirectWriteV2) {
  for (bool blog_format : {false, true}) {
    SCOPED_TRACE("use_blog_format_for_wals=" + std::to_string(blog_format));
    Options options = CurrentOptions();
    options.use_blog_format_for_wals = blog_format;
    options.enable_blob_files = true;
    options.min_blob_size = 64;
    options.avoid_flush_during_shutdown = true;
    DestroyAndReopen(options);
    Random rnd(304);
    std::map<std::string, std::string> expected;
    ASSERT_NO_FATAL_FAILURE(PutValues("k", 4, 1000, &rnd, &expected));
    ASSERT_NO_FATAL_FAILURE(LoseManifestAndRepair(options));

    Reopen(options);
    ASSERT_NO_FATAL_FAILURE(VerifyValues(expected));
    Close();
  }
}

// Legacy-format WALs are repaired as without blob_direct_write_v2: a
// BlobIndex of stacked BlobDB whose blob file number equals its WAL's number
// is not a reference into the WAL, and a late read error keeps the tables.
TEST_F(RepairBlobDirectWriteV2Test, RepairsStackedBlobDbLegacyWal) {
  Options options = CurrentOptions();
  options.use_blog_format_for_wals = false;
  options.min_blob_size = 64;
  options.write_buffer_size = 8 * 1024 * 1024;
  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  blob_db::BlobDBOptions blob_options;
  blob_options.blob_file_size = 1024;
  blob_options.disable_background_tasks = true;
  blob_db::BlobDB* stacked = nullptr;
  ASSERT_OK(blob_db::BlobDB::Open(options, blob_options, dbname_, &stacked));
  std::unique_ptr<blob_db::BlobDB> holder(stacked);
  DBImpl* const base = static_cast_with_check<DBImpl>(stacked->GetBaseDB());
  const uint64_t wal_number = base->TEST_LogfileNumber();
  for (int i = 0; i < 24; ++i) {
    ASSERT_OK(stacked->Put(WriteOptions(), "large" + std::to_string(i),
                           std::string(4096, 'v')));
  }
  ASSERT_OK(stacked->Put(WriteOptions(), "inline", "retained"));
  ASSERT_EQ(base->TEST_LogfileNumber(), wal_number);
  // Every value got its own blob file, one of them numbered as the WAL.
  ASSERT_OK(env_->FileExists(
      BlobFileName(dbname_ + "/" + blob_db::kBlobDirName, wal_number)));
  const std::string manifest =
      DescriptorFileName(dbname_, base->TEST_Current_Manifest_FileNo());
  holder.reset();
  ASSERT_OK(env_->DeleteFile(manifest));
  ASSERT_OK(RepairDB(dbname_, options));
}

TEST_F(RepairBlobDirectWriteV2Test, LegacyWalBlobIndexNumberedAsWalRepairs) {
  Options options = CurrentOptions();
  options.use_blog_format_for_wals = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put("sst_key", "sst_value"));
  ASSERT_OK(Flush());
  const uint64_t wal_number = dbfull()->TEST_LogfileNumber();
  std::string index;
  BlobIndex::EncodeBlob(&index, wal_number, /*offset=*/100, /*size=*/1000,
                        kNoCompression);
  WriteBatch batch;
  ASSERT_OK(
      WriteBatchInternal::PutBlobIndex(&batch, 0, "stacked_blob_key", index));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  const std::string manifest =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->DeleteFile(manifest));
  ASSERT_OK(RepairDB(dbname_, options));
  Reopen(options);
  ASSERT_EQ(Get("sst_key"), "sst_value");
}

// Fails reads of WALs after their first `kReadable` bytes while `enabled`.
class LateWalReadErrorFS : public FileSystemWrapper {
 public:
  static constexpr size_t kReadable = 32 * 1024;

  explicit LateWalReadErrorFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}
  const char* Name() const override { return "LateWalReadErrorFS"; }
  IOStatus NewSequentialFile(const std::string& path,
                             const FileOptions& options,
                             std::unique_ptr<FSSequentialFile>* file,
                             IODebugContext* dbg) override {
    IOStatus s = target()->NewSequentialFile(path, options, file, dbg);
    if (s.ok() && enabled && Slice(path).ends_with(".log")) {
      file->reset(new LateErrorFile(std::move(*file)));
    }
    return s;
  }
  std::atomic<bool> enabled{false};

 private:
  class LateErrorFile : public FSSequentialFileOwnerWrapper {
   public:
    explicit LateErrorFile(std::unique_ptr<FSSequentialFile>&& file)
        : FSSequentialFileOwnerWrapper(std::move(file)) {}
    IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                  char* scratch, IODebugContext* dbg) override {
      if (read_bytes_ >= kReadable) {
        *result = Slice();
        return IOStatus::IOError("injected WAL read error");
      }
      IOStatus s = target()->Read(n, options, result, scratch, dbg);
      if (s.ok()) {
        read_bytes_ += result->size();
      }
      return s;
    }

   private:
    size_t read_bytes_ = 0;
  };
};

TEST_F(RepairBlobDirectWriteV2Test, LegacyWalLateReadErrorKeepsTables) {
  const std::shared_ptr<LateWalReadErrorFS> fs =
      std::make_shared<LateWalReadErrorFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env = NewCompositeEnv(fs);
  Options options = CurrentOptions();
  options.env = fs_env.get();
  options.use_blog_format_for_wals = false;
  options.write_buffer_size = 8 * 1024 * 1024;
  DestroyAndReopen(options);
  ASSERT_OK(Put("sst_key", "sst_value"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("wal_prefix", "wal_value"));
  ASSERT_OK(Put("wal_large", std::string(100000, 'v')));
  const std::string manifest =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->DeleteFile(manifest));
  fs->enabled = true;
  const Status s = RepairDB(dbname_, options);
  fs->enabled = false;
  ASSERT_OK(s);
  Reopen(options);
  ASSERT_EQ(Get("sst_key"), "sst_value");
  ASSERT_EQ(Get("wal_prefix"), "wal_value");
  Close();
}

TEST_F(RepairTest, SeparateWalDir) {
  do {
    Options options = CurrentOptions();
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", "val"));
    ASSERT_OK(Put("foo", "bar"));
    VectorLogPtr wal_files;
    ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
    ASSERT_EQ(wal_files.size(), 1);
    {
      uint64_t total_ssts_size;
      std::unordered_map<std::string, uint64_t> sst_files;
      ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
      ASSERT_EQ(total_ssts_size, 0);
    }
    std::string manifest_path =
        DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());

    Close();
    ASSERT_OK(env_->FileExists(manifest_path));
    ASSERT_OK(env_->DeleteFile(manifest_path));
    ASSERT_OK(RepairDB(dbname_, options));

    // make sure that all WALs are converted to SSTables.
    options.wal_dir = "";

    ReopenWithSstIdVerify();
    ASSERT_OK(dbfull()->GetSortedWalFiles(wal_files));
    // Only the new, empty WAL remains; a blog-format one is listed because it
    // starts with a header.
    ASSERT_EQ(wal_files.size(), options.use_blog_format_for_wals ? 1 : 0);
    {
      uint64_t total_ssts_size;
      std::unordered_map<std::string, uint64_t> sst_files;
      ASSERT_OK(GetAllDataFiles(kTableFile, &sst_files, &total_ssts_size));
      ASSERT_GT(total_ssts_size, 0);
    }
    ASSERT_EQ(Get("key"), "val");
    ASSERT_EQ(Get("foo"), "bar");

  } while (ChangeWalOptions());
}

TEST_F(RepairTest, RepairMultipleColumnFamilies) {
  // Verify repair logic associates SST files with their original column
  // families.
  const int kNumCfs = 3;
  const int kEntriesPerCf = 2;
  DestroyAndReopen(CurrentOptions());
  CreateAndReopenWithCF({"pikachu1", "pikachu2"}, CurrentOptions());
  for (int i = 0; i < kNumCfs; ++i) {
    for (int j = 0; j < kEntriesPerCf; ++j) {
      ASSERT_OK(Put(i, "key" + std::to_string(j), "val" + std::to_string(j)));
      if (j == kEntriesPerCf - 1 && i == kNumCfs - 1) {
        // Leave one unflushed so we can verify WAL entries are properly
        // associated with column families.
        continue;
      }
      ASSERT_OK(Flush(i));
    }
  }

  // Need to get path before Close() deletes db_, but delete it after Close() to
  // ensure Close() doesn't re-create the manifest.
  std::string manifest_path =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->FileExists(manifest_path));
  ASSERT_OK(env_->DeleteFile(manifest_path));

  ASSERT_OK(RepairDB(dbname_, CurrentOptions()));

  ReopenWithColumnFamilies({"default", "pikachu1", "pikachu2"},
                           CurrentOptions());
  for (int i = 0; i < kNumCfs; ++i) {
    for (int j = 0; j < kEntriesPerCf; ++j) {
      ASSERT_EQ(Get(i, "key" + std::to_string(j)), "val" + std::to_string(j));
    }
  }
}

TEST_F(RepairTest, RepairColumnFamilyOptions) {
  // Verify repair logic uses correct ColumnFamilyOptions when repairing a
  // database with different options for column families.
  const int kNumCfs = 2;
  const int kEntriesPerCf = 2;

  Options opts(CurrentOptions());
  Options rev_opts(CurrentOptions());
  opts.comparator = BytewiseComparator();
  rev_opts.comparator = ReverseBytewiseComparator();

  DestroyAndReopen(opts);
  CreateColumnFamilies({"reverse"}, rev_opts);
  ReopenWithColumnFamilies({"default", "reverse"},
                           std::vector<Options>{opts, rev_opts});
  for (int i = 0; i < kNumCfs; ++i) {
    for (int j = 0; j < kEntriesPerCf; ++j) {
      ASSERT_OK(Put(i, "key" + std::to_string(j), "val" + std::to_string(j)));
      if (i == kNumCfs - 1 && j == kEntriesPerCf - 1) {
        // Leave one unflushed so we can verify RepairDB's flush logic
        continue;
      }
      ASSERT_OK(Flush(i));
    }
  }
  Close();

  // RepairDB() records the comparator in the manifest, and DB::Open would fail
  // if a different comparator were used.
  ASSERT_OK(RepairDB(dbname_, opts, {{"default", opts}, {"reverse", rev_opts}},
                     opts /* unknown_cf_opts */));
  ASSERT_OK(TryReopenWithColumnFamilies({"default", "reverse"},
                                        std::vector<Options>{opts, rev_opts}));
  for (int i = 0; i < kNumCfs; ++i) {
    for (int j = 0; j < kEntriesPerCf; ++j) {
      ASSERT_EQ(Get(i, "key" + std::to_string(j)), "val" + std::to_string(j));
    }
  }

  // Examine table properties to verify RepairDB() used the right options when
  // converting WAL->SST
  TablePropertiesCollection fname_to_props;
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[1], &fname_to_props));
  ASSERT_EQ(fname_to_props.size(), 2U);
  for (const auto& fname_and_props : fname_to_props) {
    std::string comparator_name(rev_opts.comparator->Name());
    ASSERT_EQ(comparator_name, fname_and_props.second->comparator_name);
  }
  Close();

  // Also check comparator when it's provided via "unknown" CF options
  ASSERT_OK(RepairDB(dbname_, opts, {{"default", opts}},
                     rev_opts /* unknown_cf_opts */));
  ASSERT_OK(TryReopenWithColumnFamilies({"default", "reverse"},
                                        std::vector<Options>{opts, rev_opts}));
  for (int i = 0; i < kNumCfs; ++i) {
    for (int j = 0; j < kEntriesPerCf; ++j) {
      ASSERT_EQ(Get(i, "key" + std::to_string(j)), "val" + std::to_string(j));
    }
  }
}

TEST_F(RepairTest, DbNameContainsTrailingSlash) {
  {
    bool tmp;
    if (env_->AreFilesSame("", "", &tmp).IsNotSupported()) {
      fprintf(stderr,
              "skipping RepairTest.DbNameContainsTrailingSlash due to "
              "unsupported Env::AreFilesSame\n");
      return;
    }
  }

  ASSERT_OK(Put("key", "val"));
  ASSERT_OK(Flush());
  Close();

  ASSERT_OK(RepairDB(dbname_ + "/", CurrentOptions()));
  ReopenWithSstIdVerify();
  ASSERT_EQ(Get("key"), "val");
}
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
