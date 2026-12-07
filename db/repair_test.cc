//  Copyright (c) 2016-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <string>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/db_with_timestamp_test_util.h"
#include "env/composite_env_wrapper.h"
#include "file/file_util.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/lsm_edit.h"
#include "rocksdb/options.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/wal_iterator.h"
#include "table/format.h"
#include "table/unique_id_impl.h"
#include "util/coding.h"
#include "util/defer.h"
#include "util/string_util.h"
#include "utilities/merge_operators.h"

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

TEST_F(RepairTest, UnmarkedManifestsRemainUnmarkedAndRepairable) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.compression_per_level.clear();
  DestroyAndReopen(options);
  const std::string payload = "old";
  CompactionOptions compact;
  compact.allow_trivial_move = false;
  for (const std::string& key : {std::string("a"), std::string("z")}) {
    ASSERT_OK(Put(key, payload));
    ASSERT_OK(Flush());
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_OK(db_->CompactFiles(
        compact, {metadata.levels[0].files.front().relative_filename}, 6));
  }
  ASSERT_EQ(2, NumTableFilesAtLevel(6));
  for (const FileMetaData* file : GetLevelFileMetadatas(6)) {
    EXPECT_EQ(0, file->fd.smallest_seqno);
    EXPECT_EQ(0, file->fd.largest_seqno);
  }
  ASSERT_OK(Put("a", "new"));
  ASSERT_OK(Flush());
  for (int attempt = 0; attempt < 2; ++attempt) {
    Close();
    ASSERT_OK(RepairDB(dbname_, options));
    Reopen(options);
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    EXPECT_FALSE(metadata.requires_source_priority_for_equal_sequences);
    EXPECT_EQ("new", Get("a"));
    EXPECT_EQ(payload, Get("z"));
  }
}

TEST_F(RepairTest, ReplayedWalDuplicatesDoNotRequireSourcePriority) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "seed", "retained"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put(0, "k", "v"));
  ASSERT_OK(Put(1, "x", "y"));
  ASSERT_OK(Flush(0));
  const std::vector<ColumnFamilyDescriptor> descriptors = {
      {kDefaultColumnFamilyName, options}, {"other", options}};
  for (int attempt = 0; attempt < 2; ++attempt) {
    SCOPED_TRACE(attempt);
    Close();
    ASSERT_OK(RepairDB(dbname_, options, descriptors));
    ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                          options));
    EXPECT_EQ("v", Get(0, "k"));
    EXPECT_EQ("y", Get(1, "x"));
    for (auto* handle : handles_) {
      ColumnFamilyMetaData metadata;
      db_->GetColumnFamilyMetaData(handle, &metadata);
      EXPECT_FALSE(metadata.requires_source_priority_for_equal_sequences);
    }
  }
}

TEST_F(RepairTest, FailedTieScanPreservesOriginalRecoveryInputs) {
  struct State {
    std::atomic<bool> fail{false};
    std::atomic<int> failures{0};
    std::atomic<bool> earlier_marker{false};
    std::atomic<bool> fail_size{false};
  };
  class File : public FSRandomAccessFileWrapper {
   public:
    File(std::unique_ptr<FSRandomAccessFile> file, std::shared_ptr<State> state)
        : FSRandomAccessFileWrapper(file.get()),
          file_(std::move(file)),
          state_(state) {}
    IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                  Slice* result, char* scratch,
                  IODebugContext* dbg) const override {
      if (state_->fail.exchange(false)) {
        ++state_->failures;
        *result = Slice();
        return IOStatus::IOError("injected post-metadata repair read failure");
      }
      return target()->Read(offset, n, options, result, scratch, dbg);
    }

   private:
    std::unique_ptr<FSRandomAccessFile> file_;
    std::shared_ptr<State> state_;
  };
  class FS : public FileSystemWrapper {
   public:
    FS(std::shared_ptr<FileSystem> fs, std::shared_ptr<State> state)
        : FileSystemWrapper(std::move(fs)), state_(state) {}
    const char* Name() const override { return "RepairTieFailureFS"; }
    IOStatus GetFileSize(const std::string& path, const IOOptions& options,
                         uint64_t* size, IODebugContext* dbg) override {
      if (state_->fail_size.exchange(false)) {
        ++state_->failures;
        return IOStatus::IOError("generated table metadata failure");
      }
      return target()->GetFileSize(path, options, size, dbg);
    }
    IOStatus NewRandomAccessFile(const std::string& path,
                                 const FileOptions& options,
                                 std::unique_ptr<FSRandomAccessFile>* file,
                                 IODebugContext* dbg) override {
      IOStatus status = target()->NewRandomAccessFile(path, options, file, dbg);
      if (status.ok()) {
        file->reset(new File(std::move(*file), state_));
      }
      return status;
    }

   private:
    std::shared_ptr<State> state_;
  };
  for (int failure_kind : {0, 1, 2}) {
    const bool earlier_marker = failure_kind == 1;
    SCOPED_TRACE(failure_kind);
    SCOPED_TRACE(earlier_marker);
    const auto state = std::make_shared<State>();
    const auto fs = std::make_shared<FS>(env_->GetFileSystem(), state);
    CompositeEnvWrapper composite(env_, fs);
    Options options = CurrentOptions();
    options.env = &composite;
    options.disable_auto_compactions = true;
    BlockBasedTableOptions table;
    table.no_block_cache = true;
    options.table_factory.reset(NewBlockBasedTableFactory(table));
    Defer cleanup([&]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      Close();
      last_options_.env = env_;
    });
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"other"}, options);
    ASSERT_OK(Put(1, "seed", "retained"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Put(0, "k", "value"));
    ASSERT_OK(Put(1, "x", "wal"));
    ASSERT_OK(Flush(0));
    const std::vector<ColumnFamilyDescriptor> descriptors = {
        {kDefaultColumnFamilyName, options}, {"other", options}};
    Close();
    if (earlier_marker) {
      const std::string source_name = dbname_ + "_foreign_ties";
      ASSERT_OK(DestroyDB(source_name, options));
      std::unique_ptr<DB> source;
      std::vector<ColumnFamilyHandle*> source_handles;
      Options source_options = options;
      source_options.create_if_missing = true;
      source_options.create_missing_column_families = true;
      ASSERT_OK(DB::Open(source_options, source_name, descriptors,
                         &source_handles, &source));
      ASSERT_OK(
          source->Put(WriteOptions(), source_handles[1], "seed", "other_seed"));
      ASSERT_OK(source->Put(WriteOptions(), source_handles[0], "k", "other"));
      for (auto* handle : source_handles) {
        ASSERT_OK(source->Flush(FlushOptions(), handle));
      }
      std::vector<LiveFileMetaData> source_files;
      source->GetLiveFilesMetaData(&source_files);
      uint64_t number = 10000;
      for (const auto& file : source_files) {
        ASSERT_OK(ROCKSDB_NAMESPACE::CopyFile(
            env_->GetFileSystem(), source_name + "/" + file.relative_filename,
            Temperature::kUnknown, MakeTableFileName(dbname_, number++),
            Temperature::kUnknown, 0, true, nullptr));
      }
      for (auto* handle : source_handles) {
        delete handle;
      }
      ASSERT_OK(source->Close());
      source.reset();
      ASSERT_OK(DestroyDB(source_name, source_options));
    }
    std::string before;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &before));
    SyncPoint::GetInstance()->SetCallBack(
        "Repairer::BeforeTieScan", [&](void*) {
          if (failure_kind < 2 &&
              (!earlier_marker || state->earlier_marker.load())) {
            state->fail = true;
          }
        });
    SyncPoint::GetInstance()->SetCallBack("Repairer::BeforeGeneratedTableScan",
                                          [&](void*) {
                                            if (failure_kind == 2) {
                                              state->fail_size = true;
                                            }
                                          });
    SyncPoint::GetInstance()->SetCallBack(
        "Repairer::AfterColumnFamilyStaged", [&](void* arg) {
          auto* cfd = static_cast<ColumnFamilyData*>(arg);
          if (cfd->current()
                  ->storage_info()
                  ->RequiresSourcePriorityForEqualSequences()) {
            state->earlier_marker = true;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status repaired = RepairDB(dbname_, options, descriptors);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_TRUE(repaired.IsIOError()) << repaired.ToString();
    EXPECT_GT(state->failures, 0);
    state->fail = false;
    std::string after;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &after));
    EXPECT_EQ(before, after);
    if (!earlier_marker) {
      ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                            options));
      EXPECT_EQ("value", Get(0, "k"));
      EXPECT_EQ("wal", Get(1, "x"));
      Close();
    } else {
      EXPECT_TRUE(state->earlier_marker.load());
    }
    ASSERT_OK(RepairDB(dbname_, options, descriptors));
    ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                          options));
    const std::string value = Get(0, "k");
    EXPECT_TRUE(value == "value" || (earlier_marker && value == "other"));
    EXPECT_EQ("wal", Get(1, "x"));
  }
}

TEST_F(RepairTest, PostPublicationFailureDoesNotReplayMergeOperands) {
  class RenameFS : public FileSystemWrapper {
   public:
    explicit RenameFS(std::shared_ptr<FileSystem> fs)
        : FileSystemWrapper(std::move(fs)) {}
    const char* Name() const override { return "RepairRenameFailureFS"; }
    std::atomic<bool> fail{false};
    std::atomic<bool> injected{false};
    IOStatus RenameFile(const std::string& src, const std::string& dst,
                        const IOOptions& options,
                        IODebugContext* dbg) override {
      if (fail.exchange(false)) {
        injected = true;
        return IOStatus::IOError("backend rename failure");
      }
      return target()->RenameFile(src, dst, options, dbg);
    }
  };
  for (int failure_kind : {0, 1, 2}) {
    const bool after_rename = failure_kind != 0;
    SCOPED_TRACE(after_rename);
    SCOPED_TRACE(failure_kind);
    const auto fs = std::make_shared<RenameFS>(env_->GetFileSystem());
    CompositeEnvWrapper composite(env_, fs);
    Options options = CurrentOptions();
    options.env = &composite;
    options.db_paths = {DbPath(dbname_ + "/repair_data", 0)};
    Defer cleanup([&]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      Close();
      last_options_.env = env_;
    });
    options.disable_auto_compactions = true;
    options.merge_operator = MergeOperators::CreateUInt64AddOperator();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"other"}, options);
    std::string zero;
    std::string one;
    PutFixed64(&zero, 0);
    PutFixed64(&one, 1);
    ASSERT_OK(Put(0, "k", zero));
    ASSERT_OK(Put(1, "x", zero));
    ASSERT_OK(Flush(0));
    ASSERT_OK(Flush(1));
    ASSERT_OK(db_->Merge(WriteOptions(), handles_[0], "k", one));
    ASSERT_OK(db_->Merge(WriteOptions(), handles_[1], "x", one));
    Close();
    bool publishing = false;
    bool injected = false;
    SyncPoint::GetInstance()->SetCallBack("Repairer::BeforePublishManifest",
                                          [&](void*) {
                                            publishing = true;
                                            fs->fail = failure_kind == 2;
                                          });
    SyncPoint::GetInstance()->SetCallBack(
        after_rename ? "SetCurrentFile:AfterRename"
                     : "SetCurrentFile:BeforeRename",
        [&](void* arg) {
          if (failure_kind != 2 && publishing && !injected) {
            *static_cast<IOStatus*>(arg) =
                IOStatus::IOError("post-publication failure");
            injected = true;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status repaired =
        RepairDB(dbname_, options,
                 {{kDefaultColumnFamilyName, options}, {"other", options}});
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_TRUE(repaired.IsIOError()) << repaired.ToString();
    EXPECT_TRUE(injected || fs->injected.load());
    const Status retried =
        RepairDB(dbname_, options,
                 {{kDefaultColumnFamilyName, options}, {"other", options}});
    ASSERT_OK(retried);
    ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                          options));
    for (int cf : {0, 1}) {
      const std::string value = Get(cf, cf == 0 ? "k" : "x");
      ASSERT_EQ(8, value.size());
      EXPECT_EQ(1, DecodeFixed64(value.data()));
    }
  }
}

TEST_F(RepairTest, ChangedEmptyWalCannotReuseEarlierRepairOutput) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "wal"));
  VectorLogPtr logs;
  ASSERT_OK(db_->GetSortedWalFiles(logs));
  ASSERT_FALSE(logs.empty());
  const std::string wal = dbname_ + logs.back()->PathName();
  Close();
  bool publishing = false;
  bool injected = false;
  SyncPoint::GetInstance()->SetCallBack("Repairer::BeforePublishManifest",
                                        [&](void*) { publishing = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "SetCurrentFile:AfterRename", [&](void* arg) {
        if (publishing && !injected) {
          injected = true;
          *static_cast<IOStatus*>(arg) =
              IOStatus::IOError("publication failure");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status failed = RepairDB(dbname_, options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected);
  ASSERT_TRUE(failed.IsIOError()) << failed.ToString();
  ASSERT_OK(WriteStringToFile(env_, "", wal, true));
  const Status retried = RepairDB(dbname_, options);
  EXPECT_TRUE(retried.IsNotSupported()) << retried.ToString();
  Reopen(options);
  EXPECT_EQ("wal", Get("k"));
}

TEST_F(RepairTest, PublishedRepairKeepsSalvageCopiesOnReopen) {
  class BackupFS : public FileSystemWrapper {
   public:
    BackupFS(std::shared_ptr<FileSystem> fs, int mode)
        : FileSystemWrapper(std::move(fs)), mode_(mode) {}
    const char* Name() const override { return "RepairBackupFS"; }
    bool enabled = true;
    bool exercised = false;
    std::string db_directory;
    size_t original_manifests = 0;
    size_t manifests_at_failure = 0;
    IOStatus LinkFile(const std::string& source, const std::string& target,
                      const IOOptions& options,
                      IODebugContext* debug) override {
      if (enabled && target.find("/lost/repair-") != std::string::npos &&
          (mode_ == 1 || mode_ == 4 || mode_ == 5)) {
        exercised = true;
        if (mode_ == 4) {
          const IOStatus linked =
              FileSystemWrapper::LinkFile(source, target, options, debug);
          if (!linked.ok()) {
            return linked;
          }
        }
        return mode_ == 5
                   ? IOStatus::IOError("Operation not permitted")
                   : IOStatus::NotSupported("injected unsupported hard link");
      }
      return FileSystemWrapper::LinkFile(source, target, options, debug);
    }
    IOStatus SyncFile(const std::string& path, const FileOptions& files,
                      const IOOptions& options, bool use_fsync,
                      IODebugContext* debug) override {
      if (enabled && path.find("/lost/repair-") != std::string::npos &&
          (mode_ == 2 || mode_ == 3)) {
        exercised = true;
        if (mode_ == 3) {
          std::vector<std::string> children;
          const IOStatus listed =
              target()->GetChildren(db_directory, options, &children, debug);
          if (!listed.ok()) {
            return listed;
          }
          for (const std::string& file : children) {
            uint64_t number;
            FileType type;
            manifests_at_failure +=
                ParseFileName(file, &number, &type) && type == kDescriptorFile;
          }
        }
        return mode_ == 2
                   ? IOStatus::NotSupported("injected unsupported link sync")
                   : IOStatus::IOError("injected backup sync failure");
      }
      return FileSystemWrapper::SyncFile(path, files, options, use_fsync,
                                         debug);
    }

   private:
    const int mode_;
  };
  for (int mode : {0, 1, 2, 3, 4, 5}) {
    SCOPED_TRACE(mode);
    const auto fs = std::make_shared<BackupFS>(env_->GetFileSystem(), mode);
    fs->db_directory = dbname_;
    CompositeEnvWrapper composite(env_, fs);
    Options options = CurrentOptions();
    options.env = &composite;
    options.disable_auto_compactions = true;
    Defer cleanup([&]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      Close();
      last_options_.env = env_;
    });
    DestroyAndReopen(options);
    ASSERT_OK(Put("bad", "partly salvageable"));
    ASSERT_OK(Flush());
    std::string corrupt_path;
    ASSERT_OK(GetFirstSstPath(&corrupt_path));
    ASSERT_OK(Put("good", "live"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("wal", "retained"));
    Close();
    std::string current;
    std::vector<std::string> children;
    ASSERT_OK(env_->GetChildren(dbname_, &children));
    for (const std::string& child : children) {
      uint64_t number;
      FileType type;
      fs->original_manifests +=
          ParseFileName(child, &number, &type) && type == kDescriptorFile;
    }
    ASSERT_OK(ReadFileToString(&composite, CurrentFileName(dbname_), &current));
    const std::string old_manifest =
        dbname_ + "/" + current.substr(0, current.size() - 1);
    std::string corrupt;
    ASSERT_OK(ReadFileToString(&composite, corrupt_path, &corrupt));
    ASSERT_FALSE(corrupt.empty());
    corrupt.back() ^= 0x7f;
    ASSERT_OK(WriteStringToFile(&composite, corrupt, corrupt_path));
    std::map<std::string, std::string> backups;
    bool publishing = false;
    bool inject_after = mode != 3;
    SyncPoint::GetInstance()->SetCallBack(
        "Repairer::BackupReady", [&](void* arg) {
          const auto& entry =
              *static_cast<std::pair<std::string, std::string>*>(arg);
          backups[entry.first] = entry.second;
        });
    SyncPoint::GetInstance()->SetCallBack("Repairer::BeforePublishManifest",
                                          [&](void*) { publishing = true; });
    SyncPoint::GetInstance()->SetCallBack(
        "SetCurrentFile:AfterRename", [&](void* arg) {
          if (publishing && inject_after) {
            inject_after = false;
            *static_cast<IOStatus*>(arg) =
                IOStatus::IOError("injected after rename");
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status repaired = RepairDB(dbname_, options);
    EXPECT_TRUE(repaired.IsIOError()) << repaired.ToString();
    if (mode != 0) {
      EXPECT_TRUE(fs->exercised);
    }
    std::string unchanged;
    ASSERT_OK(ReadFileToString(&composite, corrupt_path, &unchanged));
    EXPECT_EQ(corrupt, unchanged);
    if (mode == 3) {
      EXPECT_FALSE(publishing);
      EXPECT_EQ(fs->original_manifests, fs->manifests_at_failure);
      ASSERT_OK(
          ReadFileToString(&composite, CurrentFileName(dbname_), &unchanged));
      EXPECT_EQ(current, unchanged);
      fs->enabled = false;
      ASSERT_OK(RepairDB(dbname_, options));
    } else {
      EXPECT_TRUE(publishing);
      EXPECT_FALSE(inject_after);
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_NE(backups.end(), backups.find(corrupt_path));
    ASSERT_NE(backups.end(), backups.find(old_manifest));
    Reopen(options);
    EXPECT_EQ("live", Get("good"));
    EXPECT_EQ("retained", Get("wal"));
    EXPECT_EQ("NOT_FOUND", Get("bad"));
    bool kept_wal = false;
    for (const auto& [source, backup] : backups) {
      EXPECT_OK(composite.FileExists(backup));
      kept_wal |=
          source.size() >= 4 && source.substr(source.size() - 4) == ".log";
    }
    EXPECT_TRUE(kept_wal);
    ASSERT_OK(
        ReadFileToString(&composite, backups.at(corrupt_path), &unchanged));
    EXPECT_EQ(corrupt, unchanged);
  }
}

TEST_F(RepairTest, WalDiscoveryPreservesActualPathsAndIdentity) {
  for (int mode : {0, 1, 2}) {
    SCOPED_TRACE(mode);
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.wal_dir = dbname_ + "_wal_location";
    options.merge_operator = MergeOperators::CreateUInt64AddOperator();
    DestroyAndReopen(options);
    std::string zero;
    std::string one;
    PutFixed64(&zero, 0);
    PutFixed64(&one, 1);
    ASSERT_OK(Put("k", zero));
    ASSERT_OK(Flush());
    ASSERT_OK(db_->Merge(WriteOptions(), "k", one));
    Close();
    std::vector<std::string> names;
    ASSERT_OK(env_->GetChildren(options.wal_dir, &names));
    int wal_count = 0;
    for (const std::string& name : names) {
      uint64_t number;
      FileType type;
      if (!ParseFileName(name, &number, &type) || type != kWalFile) {
        continue;
      }
      ++wal_count;
      const std::string source = options.wal_dir + "/" + name;
      const std::string target = dbname_ + "/" + name;
      if (mode == 0) {
        ASSERT_OK(env_->RenameFile(source, target));
      } else {
        std::string bytes;
        ASSERT_OK(ReadFileToString(env_, source, &bytes));
        if (mode == 2) {
          bytes.push_back(0);
        }
        ASSERT_OK(WriteStringToFile(env_, bytes, target));
      }
    }
    ASSERT_GT(wal_count, 0);
    std::string before;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &before));
    const Status repaired = RepairDB(dbname_, options);
    if (mode == 2) {
      EXPECT_TRUE(repaired.IsNotSupported()) << repaired.ToString();
      std::string after;
      ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &after));
      EXPECT_EQ(before, after);
    } else {
      ASSERT_OK(repaired);
      Reopen(options);
      EXPECT_EQ(one, Get("k"));
    }
  }
}

TEST_F(RepairTest, AliasedMetadataPathsReplayEachWalOnce) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.db_paths = {DbPath(dbname_ + "/.", 0)};
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();
  DestroyAndReopen(options);
  std::string zero;
  std::string one;
  PutFixed64(&zero, 0);
  PutFixed64(&one, 1);
  ASSERT_OK(Put("k", zero));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->Merge(WriteOptions(), "k", one));
  Close();
  ASSERT_OK(RepairDB(dbname_, options));
  Reopen(options);
  const std::string value = Get("k");
  ASSERT_EQ(8, value.size());
  EXPECT_EQ(1, DecodeFixed64(value.data()));
}

TEST_F(RepairTest, ImportedRepairWalProvenanceDoesNotClaimLocalWal) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  const std::string source_name = dbname_ + "_provenance_source";
  ASSERT_OK(DestroyDB(source_name, options));
  Defer cleanup([&]() { EXPECT_OK(DestroyDB(source_name, options)); });
  Options source_options = options;
  source_options.create_if_missing = true;
  std::unique_ptr<DB> source;
  ASSERT_OK(DB::Open(source_options, source_name, &source));
  ASSERT_OK(source->Put(WriteOptions(), "a", "foreign"));
  ASSERT_OK(source->Close());
  source.reset();
  ASSERT_OK(RepairDB(source_name, source_options));
  ASSERT_OK(DB::Open(source_options, source_name, &source));
  std::vector<LiveFileMetaData> files;
  source->GetLiveFilesMetaData(&files);
  ASSERT_EQ(1, files.size());
  ASSERT_OK(Put("b", "local"));
  LsmEdit edit;
  edit.column_family = db_->DefaultColumnFamily();
  edit.deletion_mode = LsmEditDeletionMode::kExplicitFiles;
  edit.range = RangeOpt("a", "b");
  edit.add_files = {{source_name + "/" + files.front().relative_filename, 5}};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions(), {edit}));
  ASSERT_OK(source->Close());
  source.reset();
  Close();
  ASSERT_OK(RepairDB(dbname_, options));
  Reopen(options);
  EXPECT_EQ("foreign", Get("a"));
  EXPECT_EQ("local", Get("b"));
}

TEST_F(RepairTest, WalBatchSkipsUnrecoveredColumnFamilies) {
  for (bool dropped : {false, true}) {
    SCOPED_TRACE(dropped);
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"unflushed"}, options);
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[0], "a", "one"));
    ASSERT_OK(batch.Put(handles_[1], "b", "two"));
    ASSERT_OK(batch.Put(handles_[0], "c", "three"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    if (dropped) {
      ASSERT_OK(db_->DropColumnFamily(handles_[1]));
    }
    Close();
    ASSERT_OK(RepairDB(
        dbname_, options,
        {{kDefaultColumnFamilyName, options}, {"unflushed", options}}));
    Reopen(options);
    EXPECT_EQ("one", Get("a"));
    EXPECT_EQ("three", Get("c"));
  }
}

TEST_F(RepairTest, WalBatchSkipsExcludedColumnFamilies) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"excluded"}, options);
  ASSERT_OK(Put(0, "seed", "default"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Put(1, "seed", "excluded"));
  ASSERT_OK(Flush(1));
  WriteBatch batch;
  ASSERT_OK(batch.Put(handles_[0], "a", "one"));
  ASSERT_OK(batch.Put(handles_[1], "b", "two"));
  ASSERT_OK(batch.Put(handles_[0], "c", "three"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  Close();
  ASSERT_OK(RepairDB(dbname_, options, {{kDefaultColumnFamilyName, options}}));
  Reopen(options);
  EXPECT_EQ("one", Get("a"));
  EXPECT_EQ("three", Get("c"));
}

TEST_F(RepairTest, IdenticalMergeDuplicatesRequireConsolidation) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "seed", "retained"));
  ASSERT_OK(Flush(1));
  std::string zero;
  std::string one;
  PutFixed64(&zero, 0);
  PutFixed64(&one, 1);
  ASSERT_OK(Put(0, "k", zero));
  ASSERT_OK(Flush(0));
  ASSERT_OK(db_->Merge(WriteOptions(), handles_[0], "k", one));
  ASSERT_OK(Put(1, "x", "pending"));
  ASSERT_OK(Flush(0));
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[0], &properties));
  uint64_t operands = 0;
  for (const auto& [name, table] : properties) {
    operands += table->num_merge_operands;
  }
  ASSERT_GT(operands, 0);
  Close();
  std::string before;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &before));
  const Status repaired =
      RepairDB(dbname_, options,
               {{kDefaultColumnFamilyName, options}, {"other", options}});
  EXPECT_TRUE(repaired.IsNotSupported()) << repaired.ToString();
  std::string after;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &after));
  EXPECT_EQ(before, after);
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                        options));
  EXPECT_EQ(one, Get(0, "k"));
}

TEST_F(RepairTest, ManifestReadErrorsPreserveOriginalMetadata) {
  struct FaultState {
    std::atomic<bool> armed{false};
    std::atomic<int> failures{0};
    bool fail_open = false;
    bool corruption = false;
  };
  class ManifestFile : public FSSequentialFileWrapper {
   public:
    ManifestFile(std::unique_ptr<FSSequentialFile> file,
                 std::shared_ptr<FaultState> state)
        : FSSequentialFileWrapper(file.get()),
          file_(std::move(file)),
          state_(std::move(state)) {}
    IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                  char* scratch, IODebugContext* dbg) override {
      if (state_->armed.exchange(false)) {
        ++state_->failures;
        *result = Slice();
        return state_->corruption
                   ? IOStatus::Corruption("injected MANIFEST read corruption")
                   : IOStatus::IOError("injected MANIFEST read failure");
      }
      return target()->Read(n, options, result, scratch, dbg);
    }

   private:
    std::unique_ptr<FSSequentialFile> file_;
    std::shared_ptr<FaultState> state_;
  };
  class ManifestFS : public FileSystemWrapper {
   public:
    ManifestFS(std::shared_ptr<FileSystem> fs,
               std::shared_ptr<FaultState> state)
        : FileSystemWrapper(std::move(fs)), state_(std::move(state)) {}
    const char* Name() const override { return "RepairManifestFaultFS"; }
    IOStatus NewSequentialFile(const std::string& path,
                               const FileOptions& options,
                               std::unique_ptr<FSSequentialFile>* file,
                               IODebugContext* dbg) override {
      if (path.find("MANIFEST-") == std::string::npos || !state_->armed) {
        return target()->NewSequentialFile(path, options, file, dbg);
      }
      if (state_->fail_open && state_->armed.exchange(false)) {
        ++state_->failures;
        return state_->corruption
                   ? IOStatus::Corruption("injected MANIFEST open corruption")
                   : IOStatus::IOError("injected MANIFEST open failure");
      }
      IOStatus status = target()->NewSequentialFile(path, options, file, dbg);
      if (status.ok()) {
        file->reset(new ManifestFile(std::move(*file), state_));
      }
      return status;
    }

   private:
    std::shared_ptr<FaultState> state_;
  };
  for (const auto& [marked, corruption] :
       {std::pair<bool, bool>{false, false}, {false, true}, {true, false}}) {
    SCOPED_TRACE(marked);
    SCOPED_TRACE(corruption);
    for (bool fail_open : {false, true}) {
      SCOPED_TRACE(fail_open);
      const auto state = std::make_shared<FaultState>();
      state->fail_open = fail_open;
      state->corruption = corruption;
      const auto fs =
          std::make_shared<ManifestFS>(env_->GetFileSystem(), state);
      CompositeEnvWrapper composite(env_, fs);
      Options options = CurrentOptions();
      options.env = &composite;
      options.disable_auto_compactions = true;
      Defer close_env([&]() {
        Close();
        last_options_.env = env_;
      });
      DestroyAndReopen(options);
      ASSERT_OK(Put("key", "recovered"));
      ASSERT_OK(Flush());
      std::vector<std::string> inputs;
      if (marked) {
        LsmEdit edit;
        edit.column_family = db_->DefaultColumnFamily();
        edit.deletion_mode = LsmEditDeletionMode::kExplicitFiles;
        for (int level : {6, 5}) {
          const std::string path =
              dbname_ + "_marked_" + std::to_string(level) + ".sst";
          SstFileWriter writer(EnvOptions(), options,
                               db_->DefaultColumnFamily());
          ASSERT_OK(writer.Open(path));
          ASSERT_OK(writer.Put("m", level == 5 ? "new" : "old"));
          ASSERT_OK(writer.Finish());
          inputs.push_back(path);
          edit.add_files.push_back({path, level});
        }
        ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions(), {edit}));
      }
      Close();
      std::string before;
      ASSERT_OK(
          ReadFileToString(&composite, CurrentFileName(dbname_), &before));
      state->armed = true;
      const Status repaired = RepairDB(dbname_, options);
      if (corruption) {
        EXPECT_OK(repaired);
      } else {
        EXPECT_TRUE(repaired.IsIOError()) << repaired.ToString();
        std::string after;
        ASSERT_OK(
            ReadFileToString(&composite, CurrentFileName(dbname_), &after));
        EXPECT_EQ(before, after);
        const Status retried = RepairDB(dbname_, options);
        if (marked) {
          EXPECT_TRUE(retried.IsNotSupported()) << retried.ToString();
        } else {
          EXPECT_OK(retried);
        }
      }
      EXPECT_EQ(1, state->failures.load());
      Reopen(options);
      EXPECT_EQ("recovered", Get("key"));
      if (marked) {
        EXPECT_EQ("new", Get("m"));
      }
      for (const std::string& path : inputs) {
        ASSERT_OK(composite.DeleteFile(path));
      }
    }
  }
}

TEST_F(RepairTest, UnpublishedMarkedManifestDoesNotBlockRetry) {
  class RenameFS : public FileSystemWrapper {
   public:
    RenameFS(std::shared_ptr<FileSystem> fs, std::string current)
        : FileSystemWrapper(std::move(fs)), current_(std::move(current)) {}
    const char* Name() const override { return "RepairRenameFailureFS"; }
    IOStatus RenameFile(const std::string& source, const std::string& target,
                        const IOOptions& options,
                        IODebugContext* debug) override {
      if (target == current_ && armed.exchange(false)) {
        return IOStatus::IOError("injected CURRENT rename failure");
      }
      return FileSystemWrapper::RenameFile(source, target, options, debug);
    }
    IOStatus NewWritableFile(const std::string& path,
                             const FileOptions& options,
                             std::unique_ptr<FSWritableFile>* file,
                             IODebugContext* debug) override {
      if (path == referenced_manifest) {
        referenced_manifest_created = true;
      }
      return FileSystemWrapper::NewWritableFile(path, options, file, debug);
    }
    std::atomic<bool> armed{false};
    std::string referenced_manifest;
    bool referenced_manifest_created = false;

   private:
    const std::string current_;
  };
  enum class CurrentState { kPresent, kMissing, kDangling };
  for (CurrentState state : {CurrentState::kPresent, CurrentState::kMissing,
                             CurrentState::kDangling}) {
    SCOPED_TRACE(static_cast<int>(state));
    const bool current_missing = state == CurrentState::kMissing;
    const auto fs = std::make_shared<RenameFS>(env_->GetFileSystem(),
                                               CurrentFileName(dbname_));
    CompositeEnvWrapper composite(env_, fs);
    Options options = CurrentOptions();
    options.env = &composite;
    options.disable_auto_compactions = true;
    Defer close_env([&]() {
      Close();
      last_options_.env = env_;
    });
    DestroyAndReopen(options);
    std::vector<std::pair<std::string, uint64_t>> inputs;
    for (uint64_t number : {100001, 100002}) {
      const std::string path =
          dbname_ + "_repair_input_" + std::to_string(number);
      SstFileWriter writer(EnvOptions(), options, db_->DefaultColumnFamily());
      ASSERT_OK(writer.Open(path));
      ASSERT_OK(writer.Put("k", number == 100001 ? "old" : "new"));
      ASSERT_OK(writer.Finish());
      inputs.emplace_back(path, number);
    }
    Close();
    for (const auto& [path, number] : inputs) {
      ASSERT_OK(composite.RenameFile(path, MakeTableFileName(dbname_, number)));
    }
    std::string before;
    if (state == CurrentState::kDangling) {
      fs->referenced_manifest = DescriptorFileName(dbname_, 500000);
      ASSERT_OK(WriteStringToFile(&composite, "MANIFEST-500000\n",
                                  CurrentFileName(dbname_)));
    }
    if (current_missing) {
      ASSERT_OK(composite.DeleteFile(CurrentFileName(dbname_)));
    } else {
      ASSERT_OK(
          ReadFileToString(&composite, CurrentFileName(dbname_), &before));
    }
    fs->armed = true;
    const Status failed = RepairDB(dbname_, options);
    EXPECT_TRUE(failed.IsIOError()) << failed.ToString();
    EXPECT_FALSE(fs->armed);
    EXPECT_FALSE(fs->referenced_manifest_created);
    if (current_missing) {
      EXPECT_TRUE(composite.FileExists(CurrentFileName(dbname_)).IsNotFound());
    } else {
      std::string after;
      ASSERT_OK(ReadFileToString(&composite, CurrentFileName(dbname_), &after));
      EXPECT_EQ(before, after);
    }
    ASSERT_OK(RepairDB(dbname_, options));
    EXPECT_FALSE(fs->referenced_manifest_created);
    Reopen(options);
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    EXPECT_TRUE(metadata.requires_source_priority_for_equal_sequences);
    const std::string recovered = Get("k");
    EXPECT_TRUE(recovered == "old" || recovered == "new");
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek("k");
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ(recovered, iter->value().ToString());
    ASSERT_OK(iter->status());
    iter.reset();
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    EXPECT_EQ(recovered, Get("k"));
  }
}

TEST_F(RepairTest, LostManifestDoesNotConfuseIndependentOverlapPairs) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.compression_per_level.clear();
  DestroyAndReopen(options);
  CompactionOptions compact;
  compact.allow_trivial_move = false;
  for (const auto& keys : {std::pair<std::string, std::string>{"a", "h"},
                           std::pair<std::string, std::string>{"i", "p"}}) {
    ASSERT_OK(Put(keys.first, "bottom"));
    ASSERT_OK(Put(keys.second, "bottom"));
    ASSERT_OK(Flush());
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_OK(db_->CompactFiles(
        compact, {metadata.levels[0].files.front().relative_filename}, 6));
  }
  ASSERT_EQ(2, NumTableFilesAtLevel(6));
  ASSERT_OK(Put("c", "upper"));
  ASSERT_OK(Put("k", "upper"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);
  const std::string manifest =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->DeleteFile(manifest));
  ASSERT_OK(env_->DeleteFile(CurrentFileName(dbname_)));
  for (int attempt = 0; attempt < 2; ++attempt) {
    ASSERT_OK(RepairDB(dbname_, options));
    Reopen(options);
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    EXPECT_FALSE(metadata.requires_source_priority_for_equal_sequences);
    EXPECT_EQ("bottom", Get("a"));
    EXPECT_EQ("bottom", Get("p"));
    EXPECT_EQ("upper", Get("c"));
    EXPECT_EQ("upper", Get("k"));
    Close();
  }
}

TEST_F(RepairTest, TieScanSkipsChecksumValidMalformedKeys) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.compression = kNoCompression;
  options.compression_per_level.clear();
  BlockBasedTableOptions table_options;
  table_options.format_version = 5;
  table_options.checksum = kxxHash;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  const std::string peer_name = dbname_ + "_peer";
  ASSERT_OK(DestroyDB(peer_name, options));
  Defer remove_peer([&]() { EXPECT_OK(DestroyDB(peer_name, options)); });
  std::unique_ptr<DB> peer;
  ASSERT_OK(DB::Open(options, peer_name, &peer));
  ASSERT_OK(peer->Put(WriteOptions(), "c", "peer-left"));
  ASSERT_OK(peer->Put(WriteOptions(), "p", "peer-right"));
  ASSERT_OK(peer->Flush(FlushOptions()));
  ColumnFamilyMetaData peer_metadata;
  peer->GetColumnFamilyMetaData(&peer_metadata);
  const auto& peer_file = peer_metadata.levels[0].files.front();
  const std::string peer_path = peer_file.db_path + peer_file.name;
  ASSERT_OK(peer->Close());
  peer.reset();

  const InternalKey target("f", 2, kTypeValue);
  bool corrupted = false;
  bool rewrite_trailer = false;
  uint32_t checksum = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::Append:Before", [&](void* arg) {
        const auto* info =
            static_cast<std::pair<Slice, const Crc32cChecksum*>*>(arg);
        if (corrupted) {
          return;
        }
        const std::string bytes = info->first.ToString();
        const size_t offset = bytes.find(target.Encode().ToString());
        if (offset == std::string::npos) {
          return;
        }
        char* data = const_cast<char*>(info->first.data());
        data[offset + 1] = '\x7f';
        checksum = ComputeBuiltinChecksumWithLastByte(
            table_options.checksum, data, info->first.size(), kNoCompression);
        corrupted = true;
        rewrite_trailer = true;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::WriteMaybeCompressedBlock:TamperWithChecksum",
      [&](void* arg) {
        if (rewrite_trailer) {
          EncodeFixed32(static_cast<char*>(arg) + 1, checksum);
          rewrite_trailer = false;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("a", "left"));
  ASSERT_OK(Put("f", "bad-key"));
  ASSERT_OK(Put("m", "right"));
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(corrupted);
  ASSERT_FALSE(rewrite_trailer);
  const std::string manifest =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  CopyFile(peer_path, MakeTableFileName(dbname_, 42));
  ASSERT_OK(env_->DeleteFile(manifest));
  ASSERT_OK(RepairDB(dbname_, options));
  Reopen(options);
  EXPECT_EQ("left", Get("a"));
  EXPECT_EQ("right", Get("m"));
  EXPECT_EQ("peer-right", Get("p"));
  EXPECT_EQ(2, NumTableFilesAtLevel(0));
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

TEST_F(RepairTest, LegacyTableExtensionRemainsRepairable) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "legacy"));
  ASSERT_OK(Flush());
  std::string table;
  ASSERT_OK(GetFirstSstPath(&table));
  const std::string manifest =
      DescriptorFileName(dbname_, dbfull()->TEST_Current_Manifest_FileNo());
  Close();
  ASSERT_OK(env_->RenameFile(table, Rocks2LevelTableFileName(table)));
  ASSERT_OK(env_->DeleteFile(manifest));
  ASSERT_OK(RepairDB(dbname_, options));
  Reopen(options);
  EXPECT_EQ("legacy", Get("key"));
}

TEST_F(RepairTest, PreexistingTableReadFailureStopsBeforePublication) {
  class ReadFailureFS : public FileSystemWrapper {
   public:
    explicit ReadFailureFS(std::shared_ptr<FileSystem> fs)
        : FileSystemWrapper(std::move(fs)) {}
    const char* Name() const override { return "RepairTableReadFailureFS"; }
    std::string failed_path;
    bool injected = false;
    IOStatus NewRandomAccessFile(const std::string& path,
                                 const FileOptions& options,
                                 std::unique_ptr<FSRandomAccessFile>* result,
                                 IODebugContext* debug) override {
      if (path == failed_path) {
        injected = true;
        return IOStatus::IOError("pre-existing table read failure");
      }
      return target()->NewRandomAccessFile(path, options, result, debug);
    }
  };
  const auto fs = std::make_shared<ReadFailureFS>(env_->GetFileSystem());
  CompositeEnvWrapper composite(env_, fs);
  Options options = CurrentOptions();
  options.env = &composite;
  options.disable_auto_compactions = true;
  Defer cleanup([&]() {
    Close();
    last_options_.env = env_;
  });
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "preserved"));
  ASSERT_OK(Flush());
  std::string table;
  ASSERT_OK(GetFirstSstPath(&table));
  Close();
  std::string before;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &before));
  fs->failed_path = table;
  const Status repaired = RepairDB(dbname_, options);
  EXPECT_EQ(Status::kIOError, repaired.code());
  EXPECT_TRUE(fs->injected);
  std::string after;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &after));
  EXPECT_EQ(before, after);
  ASSERT_OK(env_->FileExists(table));
  fs->failed_path.clear();
  Reopen(options);
  EXPECT_EQ("preserved", Get("key"));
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
    ASSERT_EQ(wal_files.size(), 0);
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
