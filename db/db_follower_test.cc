//  Copyright (c) 2024-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <limits>

#include "db/db_test_util.h"
#include "port/stack_trace.h"
#include "test_util/sync_point.h"
#include "util/defer.h"

namespace ROCKSDB_NAMESPACE {

#ifdef OS_LINUX

class DBFollowerTest : public DBTestBase {
 public:
  // Create directories for leader and follower
  // Create the leader DB object
  DBFollowerTest() : DBTestBase("/db_follower_test", /*env_do_fsync*/ false) {
    follower_name_ = dbname_ + "/follower";
    db_parent_ = dbname_;
    Close();
    Destroy(CurrentOptions());
    EXPECT_EQ(env_->CreateDirIfMissing(dbname_), Status::OK());
    dbname_ = dbname_ + "/leader";
    Reopen(CurrentOptions());
  }

  ~DBFollowerTest() override {
    follower_.reset();
    EXPECT_EQ(DestroyDB(follower_name_, CurrentOptions()), Status::OK());
    Destroy(CurrentOptions());
    dbname_ = db_parent_;
  }

 protected:
  class DBFollowerTestFS : public FileSystemWrapper {
   public:
    explicit DBFollowerTestFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target),
          cv_(&mutex_),
          barrier_(false),
          count_(0),
          reinit_count_(0) {}

    const char* Name() const override { return "DBFollowerTestFS"; }

    IOStatus NewSequentialFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSSequentialFile>* result,
                               IODebugContext* dbg = nullptr) override {
      class DBFollowerTestSeqFile : public FSSequentialFileWrapper {
       public:
        DBFollowerTestSeqFile(DBFollowerTestFS* fs,
                              std::unique_ptr<FSSequentialFile>&& file,
                              uint64_t /*size*/)
            : FSSequentialFileWrapper(file.get()),
              fs_(fs),
              file_(std::move(file)) {}

        IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                      char* scratch, IODebugContext* dbg) override {
          fs_->BarrierWait();
          return target()->Read(n, options, result, scratch, dbg);
        }

       private:
        DBFollowerTestFS* fs_;
        std::unique_ptr<FSSequentialFile> file_;
      };

      std::unique_ptr<FSSequentialFile> file;
      IOStatus s = target()->NewSequentialFile(fname, file_opts, &file, dbg);

      if (s.ok() && test::GetFileType(fname) == kDescriptorFile) {
        uint64_t size = 0;
        EXPECT_EQ(target()->GetFileSize(fname, IOOptions(), &size, nullptr),
                  IOStatus::OK());
        result->reset(new DBFollowerTestSeqFile(this, std::move(file), size));
      } else {
        *result = std::move(file);
      }
      return s;
    }

    void BarrierInit(int count) {
      MutexLock l(&mutex_);
      barrier_ = true;
      count_ = count;
    }

    void BarrierWait() {
      MutexLock l(&mutex_);
      if (!barrier_) {
        return;
      }
      if (--count_ == 0) {
        if (reinit_count_ > 0) {
          count_ = reinit_count_;
          reinit_count_ = 0;
        } else {
          barrier_ = false;
        }
        cv_.SignalAll();
      } else {
        cv_.Wait();
      }
    }

    void BarrierWaitAndReinit(int count) {
      MutexLock l(&mutex_);
      if (!barrier_) {
        return;
      }
      reinit_count_ = count;
      if (--count_ == 0) {
        if (reinit_count_ > 0) {
          count_ = reinit_count_;
          reinit_count_ = 0;
        } else {
          barrier_ = false;
        }
        cv_.SignalAll();
      } else {
        cv_.Wait();
      }
    }

   private:
    port::Mutex mutex_;
    port::CondVar cv_;
    bool barrier_;
    int count_;
    int reinit_count_;
  };

  class DBFollowerTestSstPartitioner : public SstPartitioner {
   public:
    explicit DBFollowerTestSstPartitioner(uint64_t max_keys)
        : max_keys_(max_keys), num_keys_(0) {}

    const char* Name() const override { return "DBFollowerTestSstPartitioner"; }

    PartitionerResult ShouldPartition(
        const PartitionerRequest& /*request*/) override {
      if (++num_keys_ > max_keys_) {
        num_keys_ = 0;
        return PartitionerResult::kRequired;
      } else {
        return PartitionerResult::kNotRequired;
      }
    }

    bool CanDoTrivialMove(const Slice& /*smallest_user_key*/,
                          const Slice& /*largest_user_key*/) override {
      return true;
    }

   private:
    uint64_t max_keys_;
    uint64_t num_keys_;
  };

  class DBFollowerTestSstPartitionerFactory : public SstPartitionerFactory {
   public:
    explicit DBFollowerTestSstPartitionerFactory(uint64_t max_keys)
        : max_keys_(max_keys) {}

    std::unique_ptr<SstPartitioner> CreatePartitioner(
        const SstPartitioner::Context& /*context*/) const override {
      std::unique_ptr<SstPartitioner> partitioner;
      partitioner.reset(new DBFollowerTestSstPartitioner(max_keys_));
      return partitioner;
    }

    const char* Name() const override {
      return "DBFollowerTestSstPartitionerFactory";
    }

   private:
    uint64_t max_keys_;
  };

  Status OpenAsFollower() { return OpenAsFollower(CurrentOptions()); }

  Status OpenAsFollower(Options opts) {
    return DB::OpenAsFollower(FollowerOptions(std::move(opts)), follower_name_,
                              dbname_, &follower_);
  }

  // Opens the follower with the column families `cf_names` and puts their
  // handles into `handles`. The caller destroys the handles.
  Status OpenAsFollowerWithColumnFamilies(
      const Options& options, const std::vector<std::string>& cf_names,
      std::vector<ColumnFamilyHandle*>* handles) {
    std::vector<ColumnFamilyDescriptor> column_families;
    column_families.reserve(cf_names.size());
    for (const std::string& cf_name : cf_names) {
      column_families.emplace_back(cf_name, options);
    }
    return DB::OpenAsFollower(FollowerOptions(options), follower_name_, dbname_,
                              column_families, handles, &follower_);
  }

  // Closes the follower and deletes its folder.
  Status CloseAndDestroyFollower() {
    follower_.reset();
    return DestroyDB(follower_name_, CurrentOptions());
  }

  // Returns `options` set up for the follower: its own Env on top of
  // DBFollowerTestFS and a short catch-up period.
  Options FollowerOptions(Options options) {
    if (!follower_env_) {
      follower_env_ = NewCompositeEnv(
          std::make_shared<DBFollowerTestFS>(env_->GetFileSystem()));
    }
    options.env = follower_env_.get();
    options.follower_refresh_catchup_period_ms = 100;
    return options;
  }

  std::string FollowerGet(const std::string& k) {
    ReadOptions options;
    options.verify_checksums = true;
    std::string result;
    Status s = follower()->Get(options, k, &result);
    if (s.IsNotFound()) {
      result = "NOT_FOUND";
    } else if (!s.ok()) {
      result = s.ToString();
    }
    return result;
  }

  void VerifyFollowerBatchValue(const std::string& key,
                                const std::string& expected) {
    std::vector<Iterator*> iterators;
    ASSERT_OK(follower()->NewIterators(
        ReadOptions(), {follower()->DefaultColumnFamily()}, &iterators));
    ASSERT_EQ(1U, iterators.size());
    std::unique_ptr<Iterator> iterator(iterators[0]);
    iterator->Seek(key);
    ASSERT_OK(iterator->status());
    ASSERT_TRUE(iterator->Valid());
    ASSERT_EQ(expected, iterator->value());
  }

  DB* follower() { return follower_.get(); }
  DBFollowerTestFS* follower_fs() {
    return static_cast<DBFollowerTestFS*>(follower_env_->GetFileSystem().get());
  }

  void CheckDirs() {
    std::vector<std::string> db_children;
    std::vector<std::string> follower_children;
    EXPECT_OK(env_->GetChildren(dbname_, &db_children));
    EXPECT_OK(env_->GetChildren(follower_name_, &follower_children));

    std::set<uint64_t> db_filenums;
    std::set<uint64_t> follower_filenums;
    for (auto& name : db_children) {
      if (test::GetFileType(name) != kTableFile) {
        continue;
      }
      db_filenums.insert(test::GetFileNumber(name));
    }
    for (auto& name : follower_children) {
      if (test::GetFileType(name) != kTableFile) {
        continue;
      }
      follower_filenums.insert(test::GetFileNumber(name));
    }
    db_filenums.merge(follower_filenums);
    EXPECT_EQ(follower_filenums.size(), db_filenums.size());
  }

  std::string follower_name_;

 private:
  std::string db_parent_;
  std::unique_ptr<Env> follower_env_;
  std::unique_ptr<DB> follower_;
};

TEST_F(DBFollowerTest, Basic) {
  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k2", "v2"));
  ASSERT_OK(Flush());

  ASSERT_OK(OpenAsFollower());
  std::string val;
  ASSERT_OK(follower()->Get(ReadOptions(), "k1", &val));
  ASSERT_EQ(val, "v1");
  CheckDirs();
}

TEST_F(DBFollowerTest, OpenCleansLocalTrashFiles) {
  Options options = CurrentOptions();
  options.cf_paths.emplace_back(follower_name_,
                                std::numeric_limits<uint64_t>::max());
  ASSERT_OK(env_->CreateDirIfMissing(follower_name_));
  options.wal_dir = follower_name_ + "/wal";
  ASSERT_OK(env_->CreateDirIfMissing(options.wal_dir));
  const std::string wal_trash = options.wal_dir + "/000999.log.trash";
  ASSERT_OK(WriteStringToFile(env_, "", wal_trash));
  const std::string other_trash = options.wal_dir + "/000999.sst.trash";
  ASSERT_OK(WriteStringToFile(env_, "", other_trash));
  const std::string trash = "/000999.sst.trash";
  ASSERT_OK(WriteStringToFile(env_, "", follower_name_ + trash));
  ASSERT_OK(WriteStringToFile(env_, "", dbname_ + trash));

  ASSERT_OK(OpenAsFollower(options));
  ASSERT_EQ(Status::kNotFound, env_->FileExists(follower_name_ + trash).code());
  ASSERT_EQ(Status::kNotFound, env_->FileExists(wal_trash).code());
  ASSERT_OK(env_->FileExists(other_trash));
  ASSERT_OK(env_->FileExists(dbname_ + trash));
  ASSERT_OK(follower()->Close());
  ASSERT_OK(env_->DeleteFile(other_trash));
  ASSERT_OK(env_->DeleteDir(options.wal_dir));
}

// The leader creates column family "pikachu", drops it and creates it again
// without a reopen, so its MANIFEST holds the records of both copies. A
// follower opened with "pikachu" replays all of them. It builds a
// ColumnFamilyData for the first copy and frees it when it applies the drop.
// The first catch-up after the open must not use that freed ColumnFamilyData.
// ASAN reports a heap-use-after-free if it does.
TEST_F(DBFollowerTest, CatchUpAfterOpenReplaysDroppedColumnFamily) {
  Options options = CurrentOptions();
  ColumnFamilyHandle* cf = nullptr;
  // Destroys the leader's handle even when an assertion below fails.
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

  // The follower catches up in a background thread. The test waits for the
  // end of the first catch-up after the open and checks its result. A failed
  // catch-up gets an empty set of changed column families from ReadAndApply(),
  // so without this check the test could pass even if the freed
  // ColumnFamilyData were still in the tailer's set. The callback keeps the
  // result as a string, so no Status is left unchecked if an assertion fails.
  std::atomic<bool> first_catch_up_seen{false};
  std::string first_catch_up_result;
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End", "Follower::WaitForCatchup"},
  });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplFollower::TryCatchupWithLeader:End", [&](void* arg) {
        if (!first_catch_up_seen.exchange(true)) {
          first_catch_up_result = static_cast<Status*>(arg)->ToString();
        }
      });
  // The callback uses this scope, so remove it before the scope ends.
  Defer remove_callback([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<ColumnFamilyHandle*> follower_handles;
  // Destroys the follower's handles before the fixture closes the follower,
  // even when an assertion below fails.
  Defer destroy_follower_handles([&]() {
    for (ColumnFamilyHandle* handle : follower_handles) {
      EXPECT_OK(follower()->DestroyColumnFamilyHandle(handle));
    }
  });
  ASSERT_OK(OpenAsFollowerWithColumnFamilies(
      options, {kDefaultColumnFamilyName, "pikachu"}, &follower_handles));
  ASSERT_EQ(2, follower_handles.size());
  TEST_SYNC_POINT("Follower::WaitForCatchup");
  ASSERT_EQ("OK", first_catch_up_result);

  std::string value;
  ASSERT_OK(follower()->Get(ReadOptions(), follower_handles[1], "foo", &value));
  ASSERT_EQ("v1", value);
}

// A follower reads the leader's MANIFEST, so it must not change column
// families. Each column family create, import and drop returns NotSupported and
// never reaches the MANIFEST writer. The leader's CURRENT stays as it was, and
// the leader's later writes survive its reopen.
TEST_F(DBFollowerTest, ColumnFamilyChangesNotSupported) {
  // With track_options_file_number_in_manifest, a create or drop first writes
  // an OPTIONS file, so both values are checked.
  for (bool track_options_file : {false, true}) {
    SCOPED_TRACE("track_options_file_number_in_manifest=" +
                 std::to_string(track_options_file));
    // A follower stops catching up when its leader is created again at the
    // same path, so each pass starts with a new follower.
    ASSERT_OK(CloseAndDestroyFollower());
    Options options = CurrentOptions();
    options.track_options_file_number_in_manifest = track_options_file;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    ASSERT_OK(Put("k1", "v1"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    std::string current_before;
    ASSERT_OK(
        ReadFileToString(env_, CurrentFileName(dbname_), &current_before));

    std::vector<ColumnFamilyHandle*> follower_handles;
    ASSERT_OK(OpenAsFollowerWithColumnFamilies(
        options, {kDefaultColumnFamilyName, "pikachu"}, &follower_handles));
    Defer destroy_follower_handles([&]() {
      for (ColumnFamilyHandle* handle : follower_handles) {
        EXPECT_OK(follower()->DestroyColumnFamilyHandle(handle));
      }
    });
    ASSERT_EQ(2, follower_handles.size());
    ColumnFamilyHandle* follower_pikachu = follower_handles[1];

    // The leader has no background work left, so only the follower can reach
    // the MANIFEST writer while the calls below run.
    std::atomic<int> manifest_writes{0};
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:BeforeWriterWaiting",
        [&](void* /*arg*/) { ++manifest_writes; });
    SyncPoint::GetInstance()->EnableProcessing();
    Defer cleanup([]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });

    // A call that wrongly creates a column family returns a handle. The test
    // destroys it, so the test fails at the asserts below and the follower
    // still closes cleanly.
    const auto expect_no_handle = [&](ColumnFamilyHandle* handle) {
      EXPECT_EQ(nullptr, handle);
      if (handle != nullptr) {
        EXPECT_OK(follower()->DestroyColumnFamilyHandle(handle));
      }
    };
    ExportImportFilesMetaData import_metadata;
    import_metadata.db_comparator_name = options.comparator->Name();
    const std::vector<std::pair<std::string, std::function<Status()>>> calls = {
        {"CreateColumnFamily",
         [&]() {
           ColumnFamilyHandle* handle = nullptr;
           Status s =
               follower()->CreateColumnFamily(options, "new_cf", &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"CreateColumnFamilies by names",
         [&]() {
           std::vector<ColumnFamilyHandle*> handles;
           Status s =
               follower()->CreateColumnFamilies(options, {"new_cf"}, &handles);
           EXPECT_TRUE(handles.empty());
           for (ColumnFamilyHandle* handle : handles) {
             expect_no_handle(handle);
           }
           return s;
         }},
        {"CreateColumnFamilies by descriptors",
         [&]() {
           std::vector<ColumnFamilyHandle*> handles;
           Status s = follower()->CreateColumnFamilies(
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
           Status s = follower()->CreateColumnFamilyWithImport(
               options, "new_cf", ImportColumnFamilyOptions(), import_metadata,
               &handle);
           expect_no_handle(handle);
           return s;
         }},
        {"DropColumnFamily",
         [&]() { return follower()->DropColumnFamily(follower_pikachu); }},
        {"DropColumnFamilies",
         [&]() { return follower()->DropColumnFamilies({follower_pikachu}); }},
    };
    for (const auto& [name, call] : calls) {
      SCOPED_TRACE(name);
      Status s = call();
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
      ASSERT_EQ(0, manifest_writes.load());
    }

    std::string current_after;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_after));
    ASSERT_EQ(current_before, current_after);
    ASSERT_OK(Put("k1", "v2"));
    ASSERT_OK(Flush());
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
    ASSERT_EQ("v2", Get("k1"));
  }
}

TEST_F(DBFollowerTest, NewIteratorsRefreshesAfterCatchUp) {
  ASSERT_OK(Put("key", "v1"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1", "Leader::Start"},
      {"Leader::Done", "DBImplFollower::TryCatchupWithLeader:Begin2"},
      {"DBImplFollower::TryCatchupWithLeader:End", "Follower::WaitForCatchup"},
  });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(OpenAsFollower());
  VerifyFollowerBatchValue("key", "v1");

  TEST_SYNC_POINT("Leader::Start");
  ASSERT_OK(Put("key", "v2"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT("Leader::Done");
  TEST_SYNC_POINT("Follower::WaitForCatchup");

  VerifyFollowerBatchValue("key", "v2");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearTrace();
}

TEST_F(DBFollowerTest, Flush) {
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1", "Leader::Start"},
      {"Leader::Done", "DBImplFollower::TryCatchupWithLeader:Begin2"},
      {"DBImplFollower::TryCatchupWithLeader:End", "Follower::WaitForCatchup"},
  });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(OpenAsFollower());
  TEST_SYNC_POINT("Leader::Start");
  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT("Leader::Done");

  TEST_SYNC_POINT("Follower::WaitForCatchup");
  std::string val;
  ASSERT_OK(follower()->Get(ReadOptions(), "k1", &val));
  ASSERT_EQ(val, "v1");
  CheckDirs();

  SyncPoint::GetInstance()->DisableProcessing();
}

// This test creates 4 L0 files, immediately followed by a compaction to L1.
// The follower replays the 4 flush records from the MANIFEST unsuccessfully,
// and then successfully recovers a Version from the compaction record
TEST_F(DBFollowerTest, RetryCatchup) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  Reopen(opts);

  ASSERT_OK(OpenAsFollower());
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1", "Leader::Start"},
      {"DBImpl::BackgroundCompaction:Start",
       "DBImplFollower::TryCatchupWithLeader:Begin2"},
      {"VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
       "Begin1",
       "DBImpl::BackgroundCompaction:BeforeCompaction"},
      {"DBImpl::BackgroundCallCompaction:PurgedObsoleteFiles",
       "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
       "Begin2"},
      {"DBImplFollower::TryCatchupWithLeader:End", "Follower::WaitForCatchup"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("Leader::Start");
  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v3"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v4"));
  ASSERT_OK(Flush());

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr, true));

  TEST_SYNC_POINT("Follower::WaitForCatchup");
  ASSERT_EQ(FollowerGet("k1"), "v4");
  CheckDirs();

  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
}

// This test validates the same as the previous test, except there is a
// MANIFEST rollover between the flushes and compaction. The follower
// does not switch to a new MANIFEST in ReadAndApply. So it would require
// another round of refresh before catching up.
TEST_F(DBFollowerTest, RetryCatchupManifestRollover) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  Reopen(opts);

  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v3"));
  ASSERT_OK(Flush());
  ASSERT_OK(OpenAsFollower());
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1", "Leader::Start"},
      {"Leader::Flushed", "DBImplFollower::TryCatchupWithLeader:Begin2"},
      {"VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
       "Begin1",
       "Leader::Done"},
      {"DBImpl::BackgroundCallCompaction:PurgedObsoleteFiles",
       "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
       "Begin2"},
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:1"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("Leader::Start");
  ASSERT_OK(Put("k1", "v4"));
  ASSERT_OK(Flush());

  TEST_SYNC_POINT("Leader::Flushed");
  TEST_SYNC_POINT("Leader::Done");
  Reopen(opts);
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr, true));

  TEST_SYNC_POINT("Follower::WaitForCatchup:1");
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:2"},
  });
  TEST_SYNC_POINT("Follower::WaitForCatchup:2");
  ASSERT_EQ(FollowerGet("k1"), "v4");

  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(DBFollowerTest, CatchUpKeepsViewWhenNewManifestListsDeletedFiles) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.max_manifest_file_size = 1;
  opts.max_manifest_space_amp_pct = 0;
  Reopen(opts);
  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1", "Leader::Start"},
      {"Leader::Done", "DBImplFollower::TryCatchupWithLeader:Begin2"},
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:1"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(OpenAsFollower());
  ASSERT_EQ(FollowerGet("foo"), "v1");

  std::atomic<bool> compacted{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:Begin1",
      [&](void*) {
        if (compacted.exchange(true)) {
          return;
        }
        std::vector<LiveFileMetaData> tables;
        db_->GetLiveFilesMetaData(&tables);
        CompactRangeOptions compact_options;
        compact_options.bottommost_level_compaction =
            BottommostLevelCompaction::kForce;
        ASSERT_OK(db_->CompactRange(compact_options, nullptr, nullptr));
        ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
        for (const auto& table : tables) {
          const Status table_status =
              env_->FileExists(MakeTableFileName(dbname_, table.file_number));
          ASSERT_TRUE(table_status.IsNotFound()) << table_status.ToString();
        }
      });

  TEST_SYNC_POINT("Leader::Start");
  // The second flush rolls the MANIFEST again, so that the newest one lists
  // the file of the first flush in its snapshot.
  ASSERT_OK(Put("bar", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("baz", "v1"));
  ASSERT_OK(Flush());
  TEST_SYNC_POINT("Leader::Done");

  TEST_SYNC_POINT("Follower::WaitForCatchup:1");
  ASSERT_TRUE(compacted.load());
  ASSERT_EQ(FollowerGet("foo"), "v1");

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:2"},
  });
  TEST_SYNC_POINT("Follower::WaitForCatchup:2");
  ASSERT_EQ(FollowerGet("foo"), "v1");
  ASSERT_EQ(FollowerGet("bar"), "v1");
  ASSERT_EQ(FollowerGet("baz"), "v1");

  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
}

// This test creates 4 L0 files and compacts them. The follower, during catchup,
// successfully instantiates 4 Versions corresponding to the 4 files (but
// doesn't install them yet), followed by deleting those 4 and adding a new
// file from compaction. The test verifies that the 4 L0 files are deleted
// correctly by the follower.
// We use the Barrier* functions to ensure that the follower first sees the 4
// L0 files and is able to link them, and then sees the compaction that
// obsoletes those L0 files (so those L0 files are intermediates that it has
// to explicitly delete). Suppose we don't have any barriers, its possible
// the follower reads the L0 records and compaction records from the MANIFEST
// in one read, which means those L0 files would have already been deleted
// by the leader and the follower cannot link to them.
TEST_F(DBFollowerTest, IntermediateObsoleteFiles) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  Reopen(opts);
  ASSERT_OK(OpenAsFollower());

  follower_fs()->BarrierInit(2);
  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v3"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k1", "v4"));
  ASSERT_OK(Flush());
  follower_fs()->BarrierWaitAndReinit(2);

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr, true));
  follower_fs()->BarrierWait();

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:1"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("Follower::WaitForCatchup:1");
  CheckDirs();
  ASSERT_EQ(FollowerGet("k1"), "v4");
}

// This test verifies a scenario where the follower can recover a Version
// partially (i.e some of the additions cannot be found), and the files
// that are found are obsoleted by a subsequent VersionEdit.
TEST_F(DBFollowerTest, PartialVersionRecovery) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.sst_partitioner_factory =
      std::make_shared<DBFollowerTestSstPartitionerFactory>(1);
  Reopen(opts);

  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Put("k2", "v1"));
  ASSERT_OK(Put("k3", "v1"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  ASSERT_OK(Put("k1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k3", "v2"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_OK(OpenAsFollower());
  ASSERT_OK(dbfull()->SetOptions(dbfull()->DefaultColumnFamily(),
                                 {{"max_compaction_bytes", "1"}}));

  follower_fs()->BarrierInit(2);
  Slice key("k1");
  ASSERT_OK(dbfull()->TEST_CompactRange(1, &key, &key, nullptr, true));

  follower_fs()->BarrierWaitAndReinit(2);

  // The second compaction input overlaps the previous compaction outputs
  // by one file. This file is never added to  VersionStorageInfo since it
  // was added and deleted before the catch up completes. We later verify that
  // the follower correctly deleted this file.
  key = Slice("k3");
  ASSERT_OK(dbfull()->TEST_CompactRange(1, &key, &key, nullptr, true));
  follower_fs()->BarrierWait();

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:1"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("Follower::WaitForCatchup:1");
  CheckDirs();
  ASSERT_EQ(FollowerGet("k1"), "v2");
  ASSERT_EQ(FollowerGet("k2"), "v1");
  ASSERT_EQ(FollowerGet("k3"), "v2");
  SyncPoint::GetInstance()->DisableProcessing();
}

// This test verifies a scenario similar to the PartialVersionRecovery, except
// with a MANIFEST rollover in between. When there is a rollover, the
// follower's attempt ends without installing a new Version. The next catch up
// attempt will recover a full Version.
TEST_F(DBFollowerTest, PartialVersionRecoveryWithRollover) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.sst_partitioner_factory =
      std::make_shared<DBFollowerTestSstPartitionerFactory>(1);
  Reopen(opts);

  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Put("k2", "v1"));
  ASSERT_OK(Put("k3", "v1"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  ASSERT_OK(Put("k1", "v2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k3", "v2"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  opts.max_compaction_bytes = 1;
  Reopen(opts);

  ASSERT_OK(OpenAsFollower());

  follower_fs()->BarrierInit(2);
  Slice key("k1");
  ASSERT_OK(dbfull()->TEST_CompactRange(1, &key, &key, nullptr, true));

  follower_fs()->BarrierWaitAndReinit(2);
  Reopen(opts);
  key = Slice("k3");
  ASSERT_OK(dbfull()->TEST_CompactRange(1, &key, &key, nullptr, true));
  follower_fs()->BarrierWait();

  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:Begin1",
       "Follower::WaitForCatchup:1"},
      {"Follower::WaitForCatchup:2",
       "DBImplFollower::TryCatchupWithLeader:Begin2"},
  });
  SyncPoint::GetInstance()->EnableProcessing();
  TEST_SYNC_POINT("Follower::WaitForCatchup:1");
  TEST_SYNC_POINT("Follower::WaitForCatchup:2");
  SyncPoint::GetInstance()->LoadDependency({
      {"DBImplFollower::TryCatchupWithLeader:End",
       "Follower::WaitForCatchup:3"},
  });
  TEST_SYNC_POINT("Follower::WaitForCatchup:3");
  CheckDirs();
  ASSERT_EQ(FollowerGet("k1"), "v2");
  ASSERT_EQ(FollowerGet("k2"), "v1");
  ASSERT_EQ(FollowerGet("k3"), "v2");
  SyncPoint::GetInstance()->DisableProcessing();
}

// The follower catches up in a background thread, which retries a failed
// catch-up. After the leader DB is created again at the same path, the first
// catch-up that reads the new MANIFEST finds another DB ID. Every later retry
// must return the same error without reading the records of the new DB.
TEST_F(DBFollowerTest, StopsCatchUpOnManifestOfAnotherDb) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  Reopen(opts);
  ASSERT_OK(Put("k1", "v1"));
  ASSERT_OK(Flush());
  const uint64_t first_manifest_number =
      dbfull()->TEST_Current_Manifest_FileNo();
  ASSERT_OK(OpenAsFollower());
  ASSERT_EQ(FollowerGet("k1"), "v1");
  const SequenceNumber old_last_sequence =
      follower()->GetLatestSequenceNumber();

  // Catch-up reads a new MANIFEST only when CURRENT names another file, so
  // reopen the new DB until its MANIFEST has another name than the old one.
  DestroyAndReopen(opts);
  while (dbfull()->TEST_Current_Manifest_FileNo() == first_manifest_number) {
    Reopen(opts);
  }
  ASSERT_OK(Put("k1", "other_db"));
  ASSERT_OK(Flush());

  // Wait for three catch-ups that return Corruption: the one that finds the
  // DB ID and two retries.
  std::atomic<int> corruptions{0};
  std::promise<void> three_corruptions;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplFollower::TryCatchupWithLeader:End", [&](void* arg) {
        if (static_cast<Status*>(arg)->IsCorruption() &&
            corruptions.fetch_add(1) + 1 == 3) {
          three_corruptions.set_value();
        }
      });
  // The callback uses this scope, so remove it before the scope ends.
  Defer remove_callback([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(std::future_status::ready,
            three_corruptions.get_future().wait_for(std::chrono::seconds(30)));

  ASSERT_EQ(FollowerGet("k1"), "v1");
  ASSERT_EQ(old_last_sequence, follower()->GetLatestSequenceNumber());
}
#endif
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
