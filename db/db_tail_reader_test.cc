//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Tests for the tail reader (DB::OpenAsTailReader()): a follower of a
// fence-mode writer that the application also writes to. Each test runs the
// writer (the DBTestBase DB, in fence mode) and one reader in one process.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl_tail_reader.h"
#include "db/db_test_util.h"
#include "db/table_cache.h"
#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/lazy_wide_columns.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "test_util/sync_point.h"
#include "util/defer.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

#ifdef OS_LINUX

class DBTailReaderTest : public DBTestBase {
 public:
  DBTailReaderTest()
      : DBTestBase("/db_tail_reader_test", /*env_do_fsync=*/false) {
    reader_name_ = dbname_ + "_reader";
    EXPECT_OK(DestroyDB(reader_name_, ReaderOptions()));
  }

  ~DBTailReaderTest() override {
    CloseReader();
    EXPECT_OK(DestroyDB(reader_name_, ReaderOptions()));
    for (const std::string& path : sst_paths_) {
      // A file that an ingestion moved is already gone.
      Status s = env_->DeleteFile(path);
      EXPECT_TRUE(s.ok() || s.IsNotFound() || s.IsPathNotFound())
          << s.ToString();
    }
  }

 protected:
  // Writer options: fence mode, as the reader requires.
  Options WriterOptions() {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.fence_mode = true;
    options.atomic_flush = true;
    options.write_buffer_size = 64 << 20;
    options.max_write_buffer_number = 16;
    // The tests write tokens only through seals and their flushes.
    options.fence_publish_interval_sec = 0;
    return options;
  }

  Options ReaderOptions() {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.env = env_;
    options.write_buffer_size = 64 << 20;
    // Tests run the catch-up with TEST_CatchUp(); a reader seal also wakes
    // the refresh thread, which then finds the same work.
    options.follower_refresh_catchup_period_ms = 3600 * 1000;
    return options;
  }

  WriteOptions NoWal() {
    WriteOptions wo;
    wo.disableWAL = true;
    return wo;
  }

  Status SealWriter(uint64_t ordinal) {
    Status s =
        db_->SealAtFence(SealAtFenceOptions(),
                         FenceToken{ordinal, "w" + std::to_string(ordinal)});
    if (s.ok()) {
      s = dbfull()->TEST_WaitForBackgroundWork();
    }
    return s;
  }

  Status SealReader(uint64_t ordinal) {
    return reader_->SealAtFence(
        SealAtFenceOptions(),
        FenceToken{ordinal, "r" + std::to_string(ordinal)});
  }

  // Seals the reader at the bulk fence `ordinal` (wait_for_install).
  Status BulkSealReader(uint64_t ordinal) {
    SealAtFenceOptions bulk;
    bulk.wait_for_install = true;
    return reader_->SealAtFence(
        bulk, FenceToken{ordinal, "r" + std::to_string(ordinal)});
  }

  // Opens a writer with a string append merge operator, writes "a" and seals
  // fence 10, opens the reader on it with its catch-up thread stopped, and
  // seals fence 20 on the writer. The bulk load tests start from here.
  // `writer_options`, if not null, receives the writer's options.
  void OpenMergeWriterAndReader(DBImplTailReader** reader,
                                Options* writer_options = nullptr) {
    Options options = WriterOptions();
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    Reopen(options);
    ASSERT_OK(Put("a", "writer", NoWal()));
    ASSERT_OK(SealWriter(10));
    Options reader_options = ReaderOptions();
    reader_options.merge_operator = options.merge_operator;
    ASSERT_OK(OpenReader(reader_options));
    *reader = static_cast_with_check<DBImplTailReader>(reader_.get());
    (*reader)->TEST_StopCatchUpThread();
    ASSERT_OK(SealWriter(20));
    if (writer_options != nullptr) {
      *writer_options = options;
    }
  }

  // Opens the reader on the column families `cf_names` of the writer.
  Status OpenReader(const Options& options,
                    const std::vector<std::string>& cf_names = {
                        kDefaultColumnFamilyName}) {
    CloseReader();
    std::vector<ColumnFamilyDescriptor> descs;
    for (const auto& name : cf_names) {
      descs.emplace_back(name, options);
    }
    std::unique_ptr<DB> db;
    std::vector<ColumnFamilyHandle*> handles;
    Status s = DB::OpenAsTailReader(options, reader_name_, dbname_, descs,
                                    &handles, &db);
    if (s.ok()) {
      reader_ = std::move(db);
      reader_handles_ = std::move(handles);
    }
    return s;
  }

  void CloseReader() {
    for (ColumnFamilyHandle* h : reader_handles_) {
      EXPECT_OK(reader_->DestroyColumnFamilyHandle(h));
    }
    reader_handles_.clear();
    reader_.reset();
  }

  std::string ReaderGet(int cf, const std::string& key) {
    std::string value;
    Status s = reader_->Get(ReadOptions(), reader_handles_[cf], key, &value);
    if (s.IsNotFound()) {
      return "NOT_FOUND";
    }
    EXPECT_OK(s);
    return value;
  }

  // Writes an SST file with one key and returns its path. `tag` keeps the
  // paths of files with the same key apart. The fixture deletes the file at
  // the end of the test.
  std::string MakeSst(const std::string& key, const std::string& value,
                      const std::string& tag = "") {
    const std::string path = dbname_ + "_ingest_" + key + tag + ".sst";
    SstFileWriter writer(EnvOptions(), CurrentOptions());
    EXPECT_OK(writer.Open(path));
    EXPECT_OK(writer.Put(key, value));
    EXPECT_OK(writer.Finish());
    sst_paths_.push_back(path);
    return path;
  }

  // Bulk loads `keys[cf]` = `values[cf]` into the writer column families 0 and
  // 1 in one fence-step ingestion with the token (`fence`, `payload`), then
  // deletes the external files, which the ingestion copied into the DB. `tag`
  // makes the file names unique.
  void IngestTwoCfBulkLoad(const std::string (&keys)[2],
                           const std::string (&values)[2], uint64_t fence,
                           const std::string& payload, const std::string& tag) {
    std::vector<IngestExternalFileArg> args(2);
    for (int cf : {0, 1}) {
      args[cf].column_family = handles_[cf];
      args[cf].external_files = {
          MakeSst(keys[cf], values[cf], tag + "_" + std::to_string(cf))};
      args[cf].options.fence_token = FenceToken{fence, payload};
    }
    ASSERT_OK(db_->IngestExternalFiles(args));
    for (const IngestExternalFileArg& arg : args) {
      ASSERT_OK(env_->DeleteFile(arg.external_files[0]));
    }
  }

  ColumnFamilyData* ReaderCfd(int cf) {
    return static_cast_with_check<ColumnFamilyHandleImpl>(reader_handles_[cf])
        ->cfd();
  }

  // Creates a writer with one fence token (10) with the default column family
  // and `extra_cfs`, and the keys "a" and "b" in every column family.
  void MakeTokenedWriter(const std::vector<std::string>& extra_cfs = {}) {
    if (extra_cfs.empty()) {
      Reopen(WriterOptions());
    } else {
      CreateAndReopenWithCF(extra_cfs, WriterOptions());
    }
    // Without extra column families, the test base has no handles_.
    std::vector<ColumnFamilyHandle*> cfs = handles_;
    if (cfs.empty()) {
      cfs.push_back(db_->DefaultColumnFamily());
    }
    for (ColumnFamilyHandle* cf : cfs) {
      ASSERT_OK(db_->Put(NoWal(), cf, "a", "writer"));
      ASSERT_OK(db_->Put(NoWal(), cf, "b", "writer"));
    }
    ASSERT_OK(SealWriter(10));
  }

  std::string reader_name_;
  // The files that MakeSst() wrote.
  std::vector<std::string> sst_paths_;
  std::unique_ptr<DB> reader_;
  std::vector<ColumnFamilyHandle*> reader_handles_;
};

// The refresh thread starts during the open. A catch-up that runs after an
// open failed (here: no writer token yet) returns without doing anything and
// leaves no unchecked Status (ASSERT_STATUS_CHECKED builds).
TEST_F(DBTailReaderTest, CatchUpAfterFailedOpen) {
  Reopen(WriterOptions());
  ASSERT_OK(Put("a", "writer", NoWal()));
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImplFollower::PeriodicRefresh:BeforeCatchUp",
        "DBImplTailReader::FinishOpen:Begin"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Options options = ReaderOptions();
  options.follower_refresh_catchup_period_ms = 1;
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(options).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// A reader seal wakes the refresh thread. A seal during the last failed
// catch-up attempt of a refresh pass must start the next pass at once. Here
// each pass makes one attempt, and the refresh period and the retry wait are
// one hour each, so a lost wake makes the test fail at its wait timeout.
TEST_F(DBTailReaderTest, SealDuringLastFailedAttemptWakesNextPass) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.follower_catchup_retry_count = 1;
  options.follower_catchup_retry_wait_ms = 3600 * 1000;
  ASSERT_OK(OpenReader(options));
  // A lost wake fails the test after this wait instead of hanging it.
  constexpr auto kWaitTimeout = std::chrono::minutes(5);
  int passes = 0;
  std::promise<void> first_pass_running;
  std::promise<void> sealed;
  std::shared_future<void> sealed_future = sealed.get_future().share();
  std::promise<void> second_pass_done;
  std::future<void> first_pass_future = first_pass_running.get_future();
  std::future<void> second_pass_future = second_pass_done.get_future();
  bool sealed_set = false;
  auto set_sealed = [&]() {
    if (!sealed_set) {
      sealed_set = true;
      sealed.set_value();
    }
  };
  // Only the refresh thread runs catch-up passes in this test.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplTailReader::CatchUp:End", [&](void* arg) {
        ++passes;
        if (passes == 1) {
          first_pass_running.set_value();
          sealed_future.wait_for(kWaitTimeout);
          Status* s = static_cast<Status*>(arg);
          s->PermitUncheckedError();
          *s = Status::TryAgain("injected");
        } else if (passes == 2) {
          second_pass_done.set_value();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // On every exit, release a first pass that still waits, then remove the
  // callback (ClearAllCallBacks() waits for a running callback to return).
  Defer cleanup([&]() {
    set_sealed();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(reader_->Put(NoWal(), "r", "11"));
  ASSERT_OK(SealReader(11));
  ASSERT_EQ(std::future_status::ready,
            first_pass_future.wait_for(kWaitTimeout));
  ASSERT_OK(reader_->Put(NoWal(), "r", "12"));
  ASSERT_OK(SealReader(12));
  set_sealed();
  ASSERT_EQ(std::future_status::ready,
            second_pass_future.wait_for(kWaitTimeout));
}

TEST_F(DBTailReaderTest, OpenNeedsTokenAndAllColumnFamilies) {
  CreateAndReopenWithCF({"pikachu"}, WriterOptions());
  ASSERT_OK(Put(0, "a", "writer", NoWal()));
  // No fence token yet: the writer state matches no stream position.
  ASSERT_EQ(Status::Code::kTryAgain,
            OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"})
                .code());
  ASSERT_OK(SealWriter(10));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            OpenReader(ReaderOptions(), {kDefaultColumnFamilyName}).code());
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("w10", token.payload);
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// The writer can add a column family until its first fence. If it adds one
// after the open listed the writer's column families, the open returns
// TryAgain, so that it never opens only some of them.
TEST_F(DBTailReaderTest, OpenRetriesWhenWriterAddsColumnFamily) {
  const Options writer_options = WriterOptions();
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  // The callback must not call WriterOptions(): CurrentOptions() clears sync
  // point callbacks, which waits for the running callback.
  SyncPoint::GetInstance()->SetCallBack(
      "DB::OpenAsTailReader:AfterFirstListing", [&](void*) {
        ColumnFamilyHandle* cf = nullptr;
        ASSERT_OK(db_->CreateColumnFamily(writer_options, "x", &cf));
        // The test base deletes the handles in handles_ at Close().
        handles_.push_back(cf);
        ASSERT_OK(SealWriter(10));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions()).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Status::Code::kInvalidArgument, OpenReader(ReaderOptions()).code());
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "x"}));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// The writer persisted data after its newest token (a flush without a
// token). The open ends at the token and holds the later flush, which
// installs with the next token that the reader has sealed.
TEST_F(DBTailReaderTest, OpenEndsAtTokenAndHoldsLaterFlush) {
  MakeTokenedWriter();
  ASSERT_OK(Put("a", "after", NoWal()));
  ASSERT_OK(Flush());
  ASSERT_OK(OpenReader(ReaderOptions()));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("writer", ReaderGet(0, "a"));
  // The reader replays the stream after fence 10.
  ASSERT_OK(reader_->Put(NoWal(), "a", "after"));
  ASSERT_EQ("after", ReaderGet(0, "a"));
  // The seal writes token 20 alone, because the flush persisted the interval.
  ASSERT_OK(SealWriter(20));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("after", ReaderGet(0, "a"));
  // The reader memtables through fence 20 are retired.
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

// The open returns TryAgain, not Corruption or InvalidArgument, for writer
// states that the gate of the open must not hold, or that it holds only in
// part:
// 0. Flushes without a token before the first token, then a writer reopen:
//    the full state lists files and has no token.
// 1. A flush without a token that starts a new writer MANIFEST: the full
//    state carries no next file number, and the flush is held.
// 2. A column family created after a flush without a token, before the
//    first token.
// 3. A writer reopen, then a flush without a token before the next seal. The
//    held flush is the last unit the open reads.
// After the next writer seal, the open succeeds.
TEST_F(DBTailReaderTest, OpenReturnsTryAgainForHeldWriterStates) {
  for (int c = 0; c < 4; ++c) {
    SCOPED_TRACE("case " + std::to_string(c));
    CloseReader();
    ASSERT_OK(DestroyDB(reader_name_, ReaderOptions()));
    Options writer_options = WriterOptions();
    DestroyAndReopen(writer_options);
    std::vector<std::string> cfs = {kDefaultColumnFamilyName};
    if (c == 0) {
      ASSERT_OK(Put("a", "writer", NoWal()));
      ASSERT_OK(Flush());
      Reopen(writer_options);
    } else if (c == 1) {
      MakeTokenedWriter();
      // Every MANIFEST write starts a new MANIFEST (see
      // DBFenceModeTest.TokenSurvivesManifestRollAndReopen).
      writer_options.max_manifest_file_size = 1;
      writer_options.max_manifest_space_amp_pct = 0;
      Reopen(writer_options);
      ASSERT_OK(Put("a", "after", NoWal()));
      ASSERT_OK(Flush());
    } else if (c == 2) {
      ASSERT_OK(Put("a", "writer", NoWal()));
      ASSERT_OK(Flush());
      CreateColumnFamilies({"pikachu"}, writer_options);
      cfs.push_back("pikachu");
    } else {
      MakeTokenedWriter();
      Reopen(writer_options);
      ASSERT_OK(Put("a", "after", NoWal()));
      ASSERT_OK(Flush());
    }
    const Status open_status = OpenReader(ReaderOptions(), cfs);
    // Report every case that fails, then go on with the next case.
    EXPECT_TRUE(open_status.IsTryAgain()) << open_status.ToString();
    if (!open_status.IsTryAgain()) {
      continue;
    }
    ASSERT_OK(Put("z", "writer", NoWal()));
    ASSERT_OK(SealWriter(20));
    ASSERT_OK(OpenReader(ReaderOptions(), cfs));
    FenceToken token;
    ASSERT_OK(reader_->GetLatestFence(&token));
    ASSERT_EQ(20, token.ordinal);
    ASSERT_EQ("writer", ReaderGet(0, "z"));
  }
}

// A writer reopen (without reuse_manifest_on_open) writes a new MANIFEST
// whose full state restates the token, and can hold data after it (here, what
// the shutdown flush persisted). The open waits for the next token, also when
// the reopen added no data. With two column families, the full state ends
// with an atomic group of two records.
TEST_F(DBTailReaderTest, OpenWaitsAfterWriterReopen) {
  const std::vector<std::string> cfs = {kDefaultColumnFamilyName, "pikachu"};
  for (bool data_after_token : {true, false}) {
    SCOPED_TRACE("data_after_token " + std::to_string(data_after_token));
    CloseReader();
    ASSERT_OK(DestroyDB(reader_name_, ReaderOptions()));
    DestroyAndReopen(WriterOptions());
    MakeTokenedWriter({"pikachu"});
    if (data_after_token) {
      ASSERT_OK(Put("c", "after", NoWal()));
    }
    ReopenWithColumnFamilies(cfs, WriterOptions());
    ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions(), cfs).code());
    ASSERT_OK(SealWriter(20));
    ASSERT_OK(OpenReader(ReaderOptions(), cfs));
    ASSERT_EQ(data_after_token ? "after" : "NOT_FOUND", ReaderGet(0, "c"));
    ASSERT_EQ("writer", ReaderGet(0, "a"));
  }
}

// Fails the next read of a MANIFEST file with PathNotFound once. Before it
// fails the read, it runs `on_fail_` if set, which can make the writer start
// a new MANIFEST, as when the writer deletes the MANIFEST that CURRENT named
// right after the read of CURRENT.
class ManifestGoneOnceFS : public FileSystemWrapper {
 public:
  explicit ManifestGoneOnceFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  static const char* kClassName() { return "ManifestGoneOnceFS"; }
  const char* Name() const override { return kClassName(); }
  IOStatus NewSequentialFile(const std::string& fname,
                             const FileOptions& options,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    if (fname.find("MANIFEST") != std::string::npos && fail_.exchange(false)) {
      if (on_fail_) {
        on_fail_();
      }
      return IOStatus::PathNotFound("injected: the MANIFEST is gone");
    }
    return target()->NewSequentialFile(fname, options, result, dbg);
  }
  std::atomic<bool> fail_{false};
  std::function<void()> on_fail_;
};

// A writer MANIFEST that goes away during the open because the writer started
// a new MANIFEST is reported as TryAgain. A PathNotFound without a new writer
// MANIFEST, a reader directory whose parent does not exist and a writer path
// with no DB keep their errors.
TEST_F(DBTailReaderTest, OpenReportsManifestRollAsTryAgain) {
  MakeTokenedWriter();
  auto fs = std::make_shared<ManifestGoneOnceFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(fs);
  // Close the reader before env goes away, also after a failed assert.
  Defer close_reader([this]() { CloseReader(); });
  Options options = ReaderOptions();
  options.env = env.get();

  // CURRENT still names the same MANIFEST.
  fs->fail_ = true;
  const Status no_roll = OpenReader(options);
  ASSERT_TRUE(no_roll.IsPathNotFound()) << no_roll.ToString();

  // The writer reopens, which starts a new MANIFEST, and then writes a new
  // token, so that the next open finds the newest token.
  fs->on_fail_ = [this]() {
    // EXPECT, because an ASSERT would return only from this hook.
    Reopen(WriterOptions());
    EXPECT_OK(Put("c", "writer", NoWal()));
    EXPECT_OK(SealWriter(20));
  };
  fs->fail_ = true;
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(options).code());
  fs->on_fail_ = nullptr;
  ASSERT_OK(OpenReader(options));
  ASSERT_EQ("writer", ReaderGet(0, "c"));
  CloseReader();

  std::unique_ptr<DB> db;
  std::vector<ColumnFamilyHandle*> handles;
  Status s;
  // The mock file system of MEM_ENV creates a directory without checking its
  // parent, so this open would succeed there.
  if (mem_env_ == nullptr) {
    s = DB::OpenAsTailReader(
        options, dbname_ + "_no_such_parent/reader", dbname_,
        {ColumnFamilyDescriptor(kDefaultColumnFamilyName, options)}, &handles,
        &db);
    ASSERT_TRUE(s.IsPathNotFound()) << s.ToString();
  }
  s = DB::OpenAsTailReader(
      options, reader_name_, dbname_ + "_no_such_writer",
      {ColumnFamilyDescriptor(kDefaultColumnFamilyName, options)}, &handles,
      &db);
  ASSERT_NOK(s);
  ASSERT_FALSE(s.IsTryAgain());
}

// A reader applies every kind of stream write: a Merge over a writer base
// value, a DeleteRange over writer keys, a SingleDelete and a PutEntity. Get,
// MultiGet and an iterator see them before and after their memtable is
// sealed, by SealAtFence() and by a full memtable. A sealed memtable with a
// range tombstone needs its fragmented tombstone list for reads.
TEST_F(DBTailReaderTest, ReaderAppliesAllWriteTypesAcrossSeals) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  for (const char* key : {"k1", "k2", "k3", "k4", "k5"}) {
    ASSERT_OK(Put(key, "w", NoWal()));
  }
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.write_buffer_size = 64 << 10;
  ASSERT_OK(OpenReader(options));
  ColumnFamilyHandle* cf = reader_handles_[0];
  ASSERT_OK(reader_->Merge(NoWal(), cf, "k1", "r"));
  ASSERT_OK(reader_->DeleteRange(NoWal(), cf, "k2", "k4"));
  ASSERT_OK(reader_->SingleDelete(NoWal(), cf, "k5"));
  ASSERT_OK(reader_->PutEntity(NoWal(), cf, "k6",
                               WideColumns{{kDefaultWideColumnName, "e"}}));

  // Checks the keys k1 to k6; `k4_deleted` says whether a later range
  // tombstone covers k4.
  auto check = [&](bool k4_deleted) {
    const std::string k4 = k4_deleted ? "NOT_FOUND" : "w";
    ASSERT_EQ("w,r", ReaderGet(0, "k1"));
    ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k2"));
    ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k3"));
    ASSERT_EQ(k4, ReaderGet(0, "k4"));
    ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k5"));
    ASSERT_EQ("e", ReaderGet(0, "k6"));
    std::vector<Slice> keys = {"k1", "k3", "k4", "k6"};
    std::vector<std::string> values;
    std::vector<Status> statuses = reader_->MultiGet(
        ReadOptions(), std::vector<ColumnFamilyHandle*>(keys.size(), cf), keys,
        &values);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ("w,r", values[0]);
    ASSERT_TRUE(statuses[1].IsNotFound());
    ASSERT_EQ(k4_deleted, statuses[2].IsNotFound());
    ASSERT_OK(statuses[3]);
    ASSERT_EQ("e", values[3]);
    std::string seen;
    std::unique_ptr<Iterator> it(reader_->NewIterator(ReadOptions(), cf));
    for (it->Seek("k"); it->Valid() && it->key().starts_with("k"); it->Next()) {
      seen += it->key().ToString() + "=" + it->value().ToString() + " ";
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(k4_deleted ? "k1=w,r k6=e " : "k1=w,r k4=w k6=e ", seen);
  };
  check(false);
  ASSERT_OK(SealReader(20));
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
  check(false);

  // A range tombstone in a memtable that the write path seals when it is
  // full.
  ASSERT_OK(reader_->DeleteRange(NoWal(), cf, "k4", "k5"));
  const std::string filler(1024, 'x');
  for (int i = 0; i < 10000 && ReaderCfd(0)->imm()->NumNotFlushed() < 2; ++i) {
    ASSERT_OK(reader_->Put(NoWal(), cf, "z" + std::to_string(i), filler));
  }
  ASSERT_EQ(2, ReaderCfd(0)->imm()->NumNotFlushed());
  check(true);
}

TEST_F(DBTailReaderTest, ReaderRecordsWinOverWriterRecords) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));

  // Reader sequence numbers start at reader_seqno_base.
  const SequenceNumber base = ReaderOptions().reader_seqno_base;
  ASSERT_EQ(base - 1, reader_->GetLatestSequenceNumber());
  WriteBatch batch;
  ASSERT_OK(batch.Put(reader_handles_[0], "a", "reader"));
  ASSERT_OK(batch.Delete(reader_handles_[1], "b"));
  ASSERT_OK(batch.Put(reader_handles_[1], "c", "reader"));
  // The WAL options are ignored: a tail reader has no WAL.
  ASSERT_OK(reader_->Write(WriteOptions(), &batch));
  ASSERT_EQ(base + 2, reader_->GetLatestSequenceNumber());

  ASSERT_EQ("reader", ReaderGet(0, "a"));
  ASSERT_EQ("writer", ReaderGet(0, "b"));
  ASSERT_EQ("NOT_FOUND", ReaderGet(1, "b"));
  ASSERT_EQ("reader", ReaderGet(1, "c"));

  // MultiGet and iterators over several column families see the same state.
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0], reader_handles_[1]},
                        {"a", "a"}, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("reader", values[0]);
  ASSERT_EQ("writer", values[1]);
  std::vector<Iterator*> iterators;
  ASSERT_OK(reader_->NewIterators(ReadOptions(), reader_handles_, &iterators));
  std::vector<std::string> keys;
  for (Iterator* it : iterators) {
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      keys.push_back(it->key().ToString() + "=" + it->value().ToString());
    }
    EXPECT_OK(it->status());
    delete it;
  }
  const std::vector<std::string> expected = {"a=reader", "b=writer", "a=writer",
                                             "c=reader"};
  ASSERT_EQ(expected, keys);

  // sync and the rate limiter priority Env::IO_USER are ignored too.
  WriteOptions user_priority;
  user_priority.sync = true;
  user_priority.rate_limiter_priority = Env::IO_USER;
  ASSERT_OK(reader_->Put(user_priority, "d", "reader"));
  ASSERT_EQ("reader", ReaderGet(0, "d"));
  // Env::IO_USER alone (no WAL asked for) is ignored too.
  WriteOptions user_only = NoWal();
  user_only.rate_limiter_priority = Env::IO_USER;
  ASSERT_OK(reader_->Put(user_only, "e", "reader"));
  // Other priorities fail as on every DB, with or without the WAL option.
  for (bool disable_wal : {false, true}) {
    WriteOptions low_priority;
    low_priority.disableWAL = disable_wal;
    low_priority.rate_limiter_priority = Env::IO_LOW;
    ASSERT_EQ(Status::Code::kInvalidArgument,
              reader_->Put(low_priority, "f", "reader").code());
  }
}

TEST_F(DBTailReaderTest, SealNeverFlushes) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  // A small memtable makes the write path seal early.
  options.write_buffer_size = 64 << 10;
  ASSERT_OK(OpenReader(options));
  ASSERT_OK(reader_->Put(NoWal(), "x", "reader"));

  // The ordinal must be larger than the open-time token.
  ASSERT_EQ(Status::Code::kInvalidArgument, SealReader(10).code());
  // A bulk seal after a reader write since the open returns InvalidArgument.
  ASSERT_EQ(Status::Code::kInvalidArgument, BulkSealReader(11).code());
  ASSERT_OK(SealReader(11));
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("reader", ReaderGet(0, "x"));

  const std::string value(4 << 10, 'v');
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(i), value));
  }
  ASSERT_GT(ReaderCfd(0)->imm()->NumNotFlushed(), 2);
  ASSERT_EQ(value, ReaderGet(0, "k0"));

  // The reader wrote no WAL and no SST file of its own. Its directory holds
  // only links to the writer's SST files, which the follower creates.
  CloseReader();
  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(reader_name_, &files));
  for (const std::string& f : files) {
    uint64_t number = 0;
    FileType type;
    if (ParseFileName(f, &number, &type)) {
      EXPECT_NE(kWalFile, type) << f;
      if (type == kTableFile) {
        EXPECT_OK(env_->FileExists(dbname_ + "/" + f)) << f;
      }
    }
  }
  // The next open starts again from the writer's state.
  ASSERT_OK(OpenReader(options));
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "x"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

TEST_F(DBTailReaderTest, WritesStopWhenMemoryIsFull) {
  MakeTokenedWriter();
  for (bool by_count : {false, true}) {
    SCOPED_TRACE("by_count " + std::to_string(by_count));
    Options options = ReaderOptions();
    // The stop is checked at each seal, so use small memtables.
    options.write_buffer_size = 64 << 10;
    if (by_count) {
      options.tail_reader_max_immutable_memtables = 3;
    } else {
      // A high cap, so that only the budget (about four memtables) stops.
      options.tail_reader_max_immutable_memtables = 1000;
      options.tail_reader_memtable_budget_bytes = 256 << 10;
    }
    ASSERT_OK(OpenReader(options));
    WriteOptions no_slowdown = NoWal();
    no_slowdown.no_slowdown = true;
    const std::string value(4 << 10, 'v');
    Status s;
    for (uint64_t i = 0; i < 1000 && s.ok(); ++i) {
      s = reader_->Put(no_slowdown, "k" + std::to_string(i), value);
      if (by_count && s.ok() && i % 10 == 9) {
        // The cap does not stop a seal, so it runs even at the cap.
        ASSERT_OK(SealReader(11 + i));
      }
    }
    ASSERT_EQ(Status::Code::kIncomplete, s.code());
    uint64_t stopped = 0;
    ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
    ASSERT_EQ(1, stopped);
    if (by_count) {
      // Writes stop at exactly the cap. A seal still runs while the stop is
      // held. The mutable memtable is empty here (the stopped Put inserted
      // nothing), so the seal switches no memtable.
      ASSERT_EQ(3, ReaderCfd(0)->imm()->NumNotFlushed());
      ASSERT_OK(SealReader(2000));
      ASSERT_EQ(3, ReaderCfd(0)->imm()->NumNotFlushed());
    } else {
      ASSERT_LT(ReaderCfd(0)->imm()->NumNotFlushed(), 10);
    }

    // A blocked writer is released by the shutdown that
    // CancelAllBackgroundWork() starts.
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::DelayWrite:Wait",
          "DBTailReaderTest::WritesStopWhenMemoryIsFull:Cancel"}});
    SyncPoint::GetInstance()->EnableProcessing();
    Status blocked_status;
    port::Thread writer(
        [&]() { blocked_status = reader_->Put(NoWal(), "blocked", "v"); });
    TEST_SYNC_POINT("DBTailReaderTest::WritesStopWhenMemoryIsFull:Cancel");
    static_cast_with_check<DBImpl>(reader_.get())
        ->CancelAllBackgroundWork(false /* wait */);
    writer.join();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    ASSERT_TRUE(blocked_status.IsShutdownInProgress())
        << blocked_status.ToString();
    CloseReader();
  }
}

// One column family at the cap stops the writes to every column family, also
// to an empty one.
TEST_F(DBTailReaderTest, WritesStopWhenOneColumnFamilyIsAtCap) {
  MakeTokenedWriter({"pikachu"});
  Options options = ReaderOptions();
  options.tail_reader_max_immutable_memtables = 2;
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  for (uint64_t fence = 11; fence <= 12; ++fence) {
    ASSERT_OK(reader_->Put(no_slowdown, reader_handles_[1],
                           "k" + std::to_string(fence), "v"));
    ASSERT_OK(SealReader(fence));
  }
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ(2, ReaderCfd(1)->imm()->NumNotFlushed());
  ASSERT_EQ(Status::Code::kIncomplete,
            reader_->Put(no_slowdown, reader_handles_[0], "x", "v").code());
  ASSERT_EQ(Status::Code::kIncomplete,
            reader_->Put(no_slowdown, reader_handles_[1], "x", "v").code());
  CloseReader();
}

// A cap of INT_MAX (no cap) does not overflow the base memtable limit, and a
// seal moves the sealed memtable out of the write buffer manager's mutable
// memory.
TEST_F(DBTailReaderTest, HugeCapAndSealedMemoryAccounting) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.tail_reader_max_immutable_memtables = std::numeric_limits<int>::max();
  options.write_buffer_manager =
      std::make_shared<WriteBufferManager>(size_t{1} << 30);
  ASSERT_OK(OpenReader(options));
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  const std::string value(1 << 10, 'v');
  for (uint64_t fence = 11; fence < 15; ++fence) {
    for (int i = 0; i < 100; ++i) {
      ASSERT_OK(reader_->Put(
          no_slowdown, std::to_string(fence) + "_" + std::to_string(i), value));
    }
    ASSERT_OK(SealReader(fence));
  }
  ASSERT_EQ(4, ReaderCfd(0)->imm()->NumNotFlushed());
  // Only the empty mutable memtable counts as mutable memory.
  ASSERT_LT(options.write_buffer_manager->mutable_memtable_memory_usage(),
            options.write_buffer_manager->memory_usage() / 2);
}

// A failed memtable insert (a merge on a column family without a merge
// operator) stops the reader; the next write fails with a fatal background
// error.
TEST_F(DBTailReaderTest, WriteAfterReaderStops) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  WriteBatch batch;
  ASSERT_OK(batch.Merge("a", "m"));
  ASSERT_NOK(reader_->Write(NoWal(), &batch));
  const Status s = reader_->Put(NoWal(), "b", "v");
  ASSERT_NOK(s);
  ASSERT_EQ(Status::Severity::kFatalError, s.severity());
}

TEST_F(DBTailReaderTest, SequenceNumbersStayApart) {
  // The writer guard: in fence mode a write that would reach
  // reader_seqno_base fails.
  Options writer_options = WriterOptions();
  // A base out of range fails the writer open, as it fails a reader open.
  for (uint64_t bad_base : {uint64_t{0}, uint64_t{kMaxSequenceNumber}}) {
    writer_options.reader_seqno_base = bad_base;
    ASSERT_EQ(Status::Code::kInvalidArgument, TryReopen(writer_options).code());
  }
  writer_options.reader_seqno_base = 20;
  Reopen(writer_options);
  Status s;
  int written = 0;
  for (int i = 0; i < 30 && s.ok(); ++i) {
    s = Put("k" + std::to_string(i), "v", NoWal());
    written += s.ok() ? 1 : 0;
  }
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code());
  ASSERT_EQ(19, written);
  ASSERT_OK(SealWriter(10));

  // A reader whose base is below the writer's sequence numbers fails to open.
  Options reader_options = ReaderOptions();
  reader_options.reader_seqno_base = 10;
  ASSERT_EQ(Status::Code::kInvalidArgument, OpenReader(reader_options).code());
  reader_options.reader_seqno_base = 20;
  ASSERT_OK(OpenReader(reader_options));
  ASSERT_OK(reader_->Put(NoWal(), "k0", "reader"));
  ASSERT_EQ(20, reader_->GetLatestSequenceNumber());
  ASSERT_EQ("reader", ReaderGet(0, "k0"));
}

// A reader write that would reach kMaxSequenceNumber fails with
// InvalidArgument. Here the reader base leaves room for three writes.
TEST_F(DBTailReaderTest, ReaderWritesStayBelowMaxSequenceNumber) {
  MakeTokenedWriter();
  Options reader_options = ReaderOptions();
  reader_options.reader_seqno_base = kMaxSequenceNumber - 3;
  ASSERT_OK(OpenReader(reader_options));
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(i), "reader"));
  }
  ASSERT_EQ(kMaxSequenceNumber - 1, reader_->GetLatestSequenceNumber());
  ASSERT_EQ(Status::Code::kInvalidArgument,
            reader_->Put(NoWal(), "k3", "reader").code());
  ASSERT_EQ("reader", ReaderGet(0, "k2"));
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k3"));
}

TEST_F(DBTailReaderTest, UnsupportedOptionsAndCalls) {
  MakeTokenedWriter();
  struct Case {
    const char* name;
    std::function<void(Options*)> change;
    Status::Code code;
  };
  const std::vector<Case> cases = {
      // atomic_flush, so that the base fence-mode check passes.
      {"fence_mode",
       [](Options* o) {
         o->fence_mode = true;
         o->atomic_flush = true;
       },
       Status::Code::kInvalidArgument},
      {"unordered_write", [](Options* o) { o->unordered_write = true; },
       Status::Code::kInvalidArgument},
      {"two_write_queues", [](Options* o) { o->two_write_queues = true; },
       Status::Code::kInvalidArgument},
      {"manual_wal_flush", [](Options* o) { o->manual_wal_flush = true; },
       Status::Code::kInvalidArgument},
      // A combination that a normal open rejects.
      {"normal_open_checks",
       [](Options* o) {
         o->memtable_factory.reset(NewHashSkipListRepFactory());
         o->allow_concurrent_memtable_write = true;
       },
       Status::Code::kInvalidArgument},
      {"inplace_update_support",
       [](Options* o) {
         // A normal open needs this off with inplace_update_support.
         o->allow_concurrent_memtable_write = false;
         o->inplace_update_support = true;
       },
       Status::Code::kNotSupported},
      {"max_successive_merges",
       [](Options* o) { o->max_successive_merges = 2; },
       Status::Code::kNotSupported},
      {"blob_direct_write",
       [](Options* o) {
         o->enable_blob_files = true;
         o->enable_blob_direct_write = true;
         // Else the base check rejects it first.
         o->allow_concurrent_memtable_write = false;
       },
       Status::Code::kNotSupported},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = ReaderOptions();
    c.change(&options);
    ASSERT_EQ(c.code, OpenReader(options).code());
  }

  // With atomic_flush, Flush() of several column families does not go
  // through the single column family Flush().
  Options atomic_options = ReaderOptions();
  atomic_options.atomic_flush = true;
  ASSERT_OK(OpenReader(atomic_options));
  // A snapshot from another DB is rejected.
  const Snapshot* writer_snapshot = db_->GetSnapshot();
  ReadOptions foreign;
  foreign.snapshot = writer_snapshot;
  std::string value;
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->Get(foreign, "a", &value).code());
  // Also by NewIterators() with no column family.
  std::vector<Iterator*> no_iterators;
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->NewIterators(foreign, {}, &no_iterators).code());
  db_->ReleaseSnapshot(writer_snapshot);
  // A low_pri write is not throttled, although the reader always holds a
  // compaction pressure token.
  WriteOptions low_pri = NoWal();
  low_pri.low_pri = true;
  low_pri.no_slowdown = true;
  ASSERT_OK(reader_->Put(low_pri, "low_pri", "v"));
  // A tail reader never flushes.
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->Flush(FlushOptions(), reader_handles_).code());
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->Flush(FlushOptions(), reader_handles_[0]).code());
  WaitForCompactOptions wait_flush;
  wait_flush.flush = true;
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->WaitForCompact(wait_flush).code());
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->TryCatchUpWithPrimary().code());
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_
                ->IngestExternalFile({"/nonexistent.sst"},
                                     IngestExternalFileOptions())
                .code());
  // Checkpoints and backups: take them on the writer.
  std::vector<std::string> live_files;
  uint64_t manifest_size = 0;
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->GetLiveFiles(live_files, &manifest_size).code());
  std::vector<LiveFileStorageInfo> infos;
  ASSERT_EQ(
      Status::Code::kNotSupported,
      reader_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(), &infos)
          .code());
  std::unique_ptr<FileChecksumList> checksums(NewFileChecksumList());
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->GetLiveFilesChecksumInfo(checksums.get()).code());
  Checkpoint* checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(reader_.get(), &checkpoint));
  std::unique_ptr<Checkpoint> checkpoint_owner(checkpoint);
  ASSERT_EQ(Status::Code::kNotSupported,
            checkpoint->CreateCheckpoint(dbname_ + "_reader_ckpt").code());
  ASSERT_EQ(Status::Code::kNotSupported,
            checkpoint
                ->CreateCheckpoint(dbname_ + "_reader_ckpt2",
                                   {reader_->DefaultColumnFamily()})
                .code());
  BackupEngine* backup_engine = nullptr;
  ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(dbname_ + "_bk"),
                               &backup_engine));
  std::unique_ptr<BackupEngine> backup_owner(backup_engine);
  ASSERT_EQ(Status::Code::kNotSupported,
            backup_engine->CreateNewBackup(reader_.get()).code());
  backup_owner.reset();
  for (const char* suffix : {"_reader_ckpt", "_reader_ckpt2", "_bk"}) {
    ASSERT_OK(DestroyDir(env_, dbname_ + suffix));
  }
}

// A live writer file that is missing makes the open return TryAgain, because
// the recovery would keep an older state of that column family, which would
// not match the token. The open succeeds once the file is back.
TEST_F(DBTailReaderTest, MissingWriterFileReturnsTryAgain) {
  MakeTokenedWriter();
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  ASSERT_FALSE(files.empty());
  const std::string path =
      files[0].directory + "/" + files[0].relative_filename;
  const std::string moved = path + ".moved";
  Close();
  ASSERT_OK(env_->RenameFile(path, moved));
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions()).code());
  ASSERT_OK(env_->RenameFile(moved, path));
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// A stream with records before and after fence 20 is applied to both DBs.
// The reader installs the writer state of fence 20 only once it has sealed
// fence 20 itself, and then drops its own memtables for fence 20 in the same
// step, so a merge operand is never applied twice.
TEST_F(DBTailReaderTest, InstallAndRetireAtReaderSeal) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  ASSERT_OK(OpenReader(options));

  // Stream records between fences 10 and 20, applied to both DBs.
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Merge(NoWal(), "m", "x"));
    ASSERT_OK(db->Put(NoWal(), "b", "v20"));
  }
  ASSERT_OK(SealWriter(20));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());

  // The writer is ahead: the reader has not sealed 20, so it installs nothing.
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("x", ReaderGet(0, "m"));

  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("w20", token.payload);
  // The reader memtables of fence 20 are gone; the SST files hold the data.
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("x", ReaderGet(0, "m"));
  ASSERT_EQ("v20", ReaderGet(0, "b"));

  // Records after fence 20 stay in the reader memtable until fence 30.
  ASSERT_OK(reader_->Merge(NoWal(), "m", "y"));
  ASSERT_EQ("x,y", ReaderGet(0, "m"));
}

// The writer is behind: groups the writer has not published stay.
TEST_F(DBTailReaderTest, WriterBehindKeepsNewerGroups) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  for (uint64_t fence : {20, 30}) {
    for (DB* db : {db_.get(), reader_.get()}) {
      ASSERT_OK(db->Put(NoWal(), "k" + std::to_string(fence), "v"));
    }
    ASSERT_OK(SealReader(fence));
  }
  ASSERT_OK(SealWriter(20));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
}

// A writer compaction after the newest installable token is content-neutral
// and installs even while the next token waits.
TEST_F(DBTailReaderTest, CompactionInstallsWhileNextTokenWaits) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Put(NoWal(), "c", "v20"));
  }
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(Put("d", "v30", NoWal()));
  ASSERT_OK(SealWriter(30));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  // The compaction is installed; the data of fence 30 is not.
  ASSERT_EQ("v20", ReaderGet(0, "c"));
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "d"));
  // The reader has the compaction output: the writer files below L0 (L0
  // holds only the file of fence 30).
  auto files_below_l0 = [](DB* db) {
    ColumnFamilyMetaData md;
    db->GetColumnFamilyMetaData(&md);
    std::vector<std::string> names;
    for (const LevelMetaData& level : md.levels) {
      for (const SstFileMetaData& f : level.files) {
        if (level.level > 0) {
          names.push_back(f.name);
        }
      }
    }
    return names;
  };
  ASSERT_FALSE(files_below_l0(db_.get()).empty());
  ASSERT_EQ(files_below_l0(db_.get()), files_below_l0(reader_.get()));
  ColumnFamilyMetaData reader_md;
  reader_->GetColumnFamilyMetaData(&reader_md);
  ASSERT_TRUE(reader_md.levels[0].files.empty());
}

// The reader seals the bulk fence 21 without wait_for_install, so the
// catch-up holds the bulk unit.
TEST_F(DBTailReaderTest, IngestionUnitHoldsWithoutBulkSeal) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealReader(21));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_EQ(Status::Code::kNotSupported, reader->TEST_CatchUp().code());
  // The seal of 20 wrote its token alone (no memtable left), so the reader
  // installs 20 and holds at the bulk load.
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "bulk"));
}

// A writer flush without a token in (10, 20], then the seal of 20 (its token
// alone) and a bulk load at 21: the reader applies the run of fence 20 and the
// bulk load in one pass, and installs both at 21.
TEST_F(DBTailReaderTest, RunBeforeBulkLoadInstalls) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("c", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "c", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "c"));
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

// A run that ends at a bulk unit: a writer flush without a token in
// (10, 20], then the seal of 20, whose token-only commit is skipped because
// the bulk load at 21 queues its newer token first. The writer MANIFEST holds
// [flush without a token][bulk load with token 21], and the reader installs
// both at 21.
TEST_F(DBTailReaderTest, RunEndingAtBulkLoadInstalls) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("c", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "c", "v"));
  ASSERT_OK(Flush());
  // The paused flush thread cannot run the token-only commit of 20 before
  // the ingestion queues token 21. The ingestion has no memtable to flush.
  ASSERT_OK(db_->PauseBackgroundWork());
  ASSERT_OK(db_->SealAtFence(SealAtFenceOptions(), FenceToken{20, "w20"}));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(db_->ContinueBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  FenceToken token;
  ASSERT_OK(db_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);

  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "c"));
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

// Bulk load at fence 21, after a seal at fence 20. After the reader's bulk
// seal, its writes stop until it installs fence 21; until then a read shows
// the state at fence 20. A merge after the bulk load applies to the bulk
// value.
TEST_F(DBTailReaderTest, BulkSealHoldsWritesUntilInstall) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  ASSERT_EQ(Status::Code::kIncomplete,
            reader_->Merge(no_slowdown, "a", "m").code());
  uint64_t stopped = 0;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(1, stopped);
  ASSERT_EQ("writer", ReaderGet(0, "a"));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);

  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
  ASSERT_OK(reader_->Merge(no_slowdown, "a", "m"));
  ASSERT_EQ("bulk,m", ReaderGet(0, "a"));
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
}

// A catch-up pass that runs after a bulk seal recorded its fence but before
// the seal moved the reader position must not stop writes: the seal would
// then wait behind a stopped write. After the seal, writes stop.
TEST_F(DBTailReaderTest, BulkFenceHoldsWritesOnlyAfterItsSeal) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  uint64_t stopped_before_seal = 1;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplTailReader::SealAtFence:BeforeSeal", [&](void*) {
        EXPECT_OK(reader->TEST_CatchUp());
        EXPECT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped",
                                            &stopped_before_seal));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(BulkSealReader(21));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(0, stopped_before_seal);
  uint64_t stopped = 0;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(1, stopped);
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
}

// Two bulk loads in a row (21, then 22) with no plain seal in between, which
// the writer publishes one at a time. Writes stay stopped until the writer
// publishes 22, and the install of 22 ends the stop of both bulk seals.
TEST_F(DBTailReaderTest, TwoBulkLoadsInARow) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(BulkSealReader(22));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("b", "bulk21")}, ifo));
  // Only 21 is published: the stop of the bulk seal at 22 stays.
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  uint64_t stopped = 0;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(1, stopped);
  ifo.fence_token = FenceToken{22, "w22"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("c", "bulk22")}, ifo));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(22, token.ordinal);
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  ASSERT_EQ("bulk21", ReaderGet(0, "b"));
  ASSERT_EQ("bulk22", ReaderGet(0, "c"));
  // A merge after 22 applies to the bulk value.
  ASSERT_OK(reader_->Merge(NoWal(), "c", "m"));
  ASSERT_EQ("bulk22,m", ReaderGet(0, "c"));
}

// Two bulk loads that the writer publishes before the reader catches up
// install in one pass.
TEST_F(DBTailReaderTest, TwoPublishedBulkLoadsInstallTogether) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("b", "bulk21")}, ifo));
  ifo.fence_token = FenceToken{22, "w22"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("c", "bulk22")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(BulkSealReader(22));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(22, token.ordinal);
  uint64_t stopped = 0;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  ASSERT_EQ("bulk22", ReaderGet(0, "c"));
}

// A bulk seal whose ordinal 15 is below the reader's last fence 20 fails
// before it records its fence, so writes do not stop, also not in a catch-up
// pass that would run before the seal.
TEST_F(DBTailReaderTest, FailedBulkSealDoesNotStopWrites) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealReader(20));
  bool window_reached = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplTailReader::SealAtFence:BeforeSeal", [&](void*) {
        window_reached = true;
        EXPECT_OK(reader->TEST_CatchUp());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kInvalidArgument, BulkSealReader(15).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(window_reached);
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  ASSERT_OK(reader_->Put(no_slowdown, "k", "v"));
}

// A write that blocks after the bulk seal of 21 resumes when the catch-up
// installs 21, and its merge applies to the bulk value.
TEST_F(DBTailReaderTest, BlockedWriteResumesAtBulkInstall) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  // The catch-up runs only after the write waits in the write stop. Both
  // waits below are bounded (300 seconds), so that a missing stop or a missing
  // release fails the test instead of hanging it.
  std::promise<void> write_waits;
  std::future<void> write_waits_future = write_waits.get_future();
  std::atomic<bool> write_waits_set{false};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::DelayWrite:Wait", [&](void*) {
    if (!write_waits_set.exchange(true)) {
      write_waits.set_value();
    }
  });
  SyncPoint::GetInstance()->EnableProcessing();
  Status write_status;
  std::promise<void> write_done;
  std::future<void> write_done_future = write_done.get_future();
  port::Thread writer([&]() {
    write_status = reader_->Merge(NoWal(), "a", "m");
    write_done.set_value();
  });
  // If an assertion fails before the join, the shutdown releases the stopped
  // write, so the thread can be joined.
  Defer join_writer([&]() {
    if (writer.joinable()) {
      static_cast_with_check<DBImpl>(reader_.get())
          ->CancelAllBackgroundWork(false /* wait */);
      writer.join();
    }
  });
  ASSERT_EQ(std::future_status::ready,
            write_waits_future.wait_for(std::chrono::seconds(300)))
      << "the merge did not wait in the bulk write stop";
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ(std::future_status::ready,
            write_done_future.wait_for(std::chrono::seconds(300)))
      << "the merge did not resume after the install";
  writer.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(write_status);
  ASSERT_EQ("bulk,m", ReaderGet(0, "a"));
}

// A bulk seal that fails after it recorded its fence (here: the calling
// thread holds LockWAL()) removes the record again, so a later plain seal of
// the same fence does not stop writes.
TEST_F(DBTailReaderTest, FailedBulkSealRemovesItsFence) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(reader_->LockWAL());
  ASSERT_EQ(Status::Code::kAborted, BulkSealReader(21).code());
  ASSERT_OK(reader_->UnlockWAL());
  ASSERT_OK(SealReader(21));
  // The pass finds nothing new on the writer, and its write stop check would
  // stop writes if fence 21 were still recorded as a bulk fence.
  ASSERT_OK(reader->TEST_CatchUp());
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
}

// After a writer restart at token 10, the writer bulk loads at 11 at once (the
// writer open is a fence step). A reader open waits for the writer's next
// token after a restart, and the bulk load's token 11 is that token: the open
// ends at 11 with the bulk data.
TEST_F(DBTailReaderTest, ReaderOpensAtBulkLoadRightAfterWriterRestart) {
  MakeTokenedWriter();
  Reopen(WriterOptions());
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions()).code());
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(OpenReader(ReaderOptions()));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(11, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// A reader that opened at the writer's token 10 cannot seal 10 again. When the
// next record of the stream is the bulk load at 11, the bulk seal of 11 is the
// first seal after the open.
TEST_F(DBTailReaderTest, FirstSealAfterOpenCanBeABulkSeal) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(BulkSealReader(11));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(11, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
}

// Runs catch-up passes until the reader's token is `fence`, at most
// `max_passes`. A pass may return OK or TryAgain (the reader moves to a new
// writer MANIFEST), and with `allow_io_error` also IOError (the writer deleted
// its old MANIFEST, a lost tail); any other status ends the loop and is
// returned.
static Status CatchUpUntilFence(DBImplTailReader* reader, uint64_t fence,
                                int max_passes, bool allow_io_error = false) {
  FenceToken token;
  Status s = reader->GetLatestFence(&token);
  for (int i = 0; s.ok() && i < max_passes && token.ordinal != fence; ++i) {
    s = reader->TEST_CatchUp();
    if (s.IsTryAgain() || (allow_io_error && s.IsIOError())) {
      s = Status::OK();
    }
    if (s.ok()) {
      s = reader->GetLatestFence(&token);
    }
  }
  return s;
}

// The writer seals 10, then "x" is written after 10 on both processes, and
// the writer restarts: its shutdown flush persists "x" without a token. The
// writer open is then no fence step, so the bulk load between 10 and 11 is
// refused on both processes, the writer with InvalidArgument at the
// ingestion, and the reader with InvalidArgument at the bulk seal (it wrote
// "x" after its open, its newest fence step). The application seals 11 on
// both, and bulk loads at 12; the reader installs 12 with the bulk data and
// "x".
TEST_F(DBTailReaderTest, BulkLoadAfterWriterRestartWithDataAfterToken) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("x", "after10", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "after10"));
  Reopen(WriterOptions());
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  Status s = db_->IngestExternalFile({MakeSst("bulk11", "v")}, ifo);
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();
  ASSERT_NE(std::string::npos, s.ToString().find("requires a seal first"));
  ASSERT_EQ(Status::Code::kInvalidArgument, BulkSealReader(11).code());

  ASSERT_OK(SealWriter(11));
  ASSERT_OK(SealReader(11));
  ifo.fence_token = FenceToken{12, "w12"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk12", "v")}, ifo));
  ASSERT_OK(BulkSealReader(12));
  // The writer deleted its old MANIFEST at the restart, so a pass can fail to
  // read it (a lost tail) before the reader moves to the new one. The held
  // full state then applies with the run that ends at the writer's token-only
  // commit of 11, the bulk unit applies after it in the same pass, and the
  // pass installs 12.
  ASSERT_OK(CatchUpUntilFence(reader, 12, 4, /*allow_io_error=*/true));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(12, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "bulk12"));
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "bulk11"));
  ASSERT_EQ("after10", ReaderGet(0, "x"));
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
}

// A write after the newest token fills a reader memtable; the next reader
// write group has no record (an empty batch), but it seals the full memtable
// and leaves the mutable one empty. After a writer restart, the writer refuses
// a bulk load at 11, because a write came after its newest fence step, and the
// reader must refuse the bulk seal of 11 for the same reason, so that both keep
// the same ordinals.
TEST_F(DBTailReaderTest, BulkSealAfterRecordFreeWriteGroupIsRefused) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.write_buffer_size = 64 << 10;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  const std::string big(128 << 10, 'v');
  ASSERT_OK(Put("x", big, NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", big));
  WriteBatch empty;
  ASSERT_OK(reader_->Write(NoWal(), &empty));
  uint64_t active_entries = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.num-entries-active-mem-table",
                                      &active_entries));
  ASSERT_EQ(0, active_entries);
  Reopen(WriterOptions());
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  Status s = db_->IngestExternalFile({MakeSst("bulk11", "v")}, ifo);
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();
  s = BulkSealReader(11);
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();
  // Both then seal 11, and a bulk load at 12 is accepted on both.
  ASSERT_OK(SealWriter(11));
  ASSERT_OK(SealReader(11));
  ifo.fence_token = FenceToken{12, "w12"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk12", "v")}, ifo));
  ASSERT_OK(BulkSealReader(12));
}

// The pass that applies the held bulk unit appends its Versions, then fails
// to read the old MANIFEST, which the writer deleted at a reopen. The changed
// column families of that pass hold column family 0, so its install gives
// column family 0 its new SuperVersion.
TEST_F(DBTailReaderTest, BulkInstallAfterReadError) {
  DBImplTailReader* reader = nullptr;
  Options writer_options;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader, &writer_options));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  // The first pass reads the bulk unit and holds it (the reader is at 20).
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  Reopen(writer_options);
  ASSERT_OK(BulkSealReader(21));
  // The held bulk unit applies, then the read of the deleted old MANIFEST
  // fails.
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
  // The install ends the bulk stop, although the pass then failed.
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  ASSERT_OK(reader_->Merge(no_slowdown, "a", "m"));
}

// A single column family iterator takes its SuperVersion before the bulk
// install, and a merge after the bulk load is written before the iterator
// would read its sequence number. The iterator must not show that merge over
// the SuperVersion without the bulk data.
TEST_F(DBTailReaderTest, BulkInstallDuringIteratorCreation) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  bool done = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::NewIterator:AfterRefSV", [&](void*) {
        if (done) {
          return;
        }
        done = true;
        ASSERT_OK(reader->TEST_CatchUp());
        ASSERT_OK(reader_->Merge(NoWal(), "a", "m"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Iterator> it(reader_->NewIterator(ReadOptions()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(done);
  it->Seek("a");
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("writer", it->value().ToString());
  ASSERT_OK(it->status());
  it.reset();
  ASSERT_EQ("bulk,m", ReaderGet(0, "a"));
}

// A single column family MultiGet takes its SuperVersion before the bulk
// install, then reads its sequence number after a merge that the install
// released. The last-ingest mark makes it take the new SuperVersion.
TEST_F(DBTailReaderTest, BulkInstallDuringSingleCfMultiGet) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  bool done = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::SingleCFAfterRefSV", [&](void*) {
        if (done) {
          return;
        }
        done = true;
        ASSERT_OK(reader->TEST_CatchUp());
        ASSERT_OK(reader_->Merge(NoWal(), "a", "m"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0]}, {"a"}, &values);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(done);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("bulk,m", values[0]);
}

// The install of a bulk load in two column families runs between the two
// SuperVersion references of a multi column family read. The reader writes
// nothing at the bulk load, so only the ingestion counter makes the read
// retry; both column families then show the bulk data.
TEST_F(DBTailReaderTest, BulkInstallMakesMultiCfReadRetry) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  IngestExternalFileArg arg0;
  arg0.column_family = handles_[0];
  arg0.external_files = {MakeSst("a", "bulk", "0")};
  arg0.options.fence_token = FenceToken{21, "w21"};
  IngestExternalFileArg arg1 = arg0;
  arg1.column_family = handles_[1];
  arg1.external_files = {MakeSst("a", "bulk", "1")};
  ASSERT_OK(db_->IngestExternalFiles({arg0, arg1}));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  int ref_count = 0;
  int before_ref_count = 0;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::MultiCFSnapshot::BeforeRefSV",
                                        [&](void*) { ++before_ref_count; });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::MultiCFSnapshot::AfterRefSV",
                                        [&](void*) {
                                          if (++ref_count == 1) {
                                            ASSERT_OK(reader->TEST_CatchUp());
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0], reader_handles_[1]},
                        {"a", "a"}, &values);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("bulk", values[0]);
  ASSERT_EQ("bulk", values[1]);
  // The read retried after the install.
  ASSERT_GT(before_ref_count, 2);
}

// Runs catch-up passes until one returns OK, at most `max_passes`. The
// passes before it can fail while the reader moves to a new writer MANIFEST.
static Status CatchUpUntilOk(DBImplTailReader* reader, int max_passes) {
  Status s;
  for (int i = 0; i < max_passes; ++i) {
    s = reader->TEST_CatchUp();
    if (s.ok()) {
      break;
    }
  }
  return s;
}

// Makes every writer MANIFEST write start a new MANIFEST.
static Status RollManifestOnEveryWrite(DB* db) {
  return db->SetDBOptions(
      {{"max_manifest_file_size", "1"}, {"max_manifest_space_amp_pct", "0"}});
}

// The writer starts a new MANIFEST (here: a writer reopen, which deletes the
// old one). The reader moves to it: its full state restates the installed
// fence 20, so it installs and retires nothing. Later fences install from the
// new MANIFEST.
TEST_F(DBTailReaderTest, ReaderFollowsWriterManifestSwitch) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Put(NoWal(), "k20", "v"));
  }
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->Put(NoWal(), "r", "v"));
  ASSERT_OK(SealReader(21));

  Reopen(WriterOptions());
  ASSERT_OK(CatchUpUntilOk(reader, 4));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  // The reader's own fence 21 stays.
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());

  ASSERT_OK(Put("r", "v", NoWal()));
  ASSERT_OK(SealWriter(21));
  ASSERT_OK(CatchUpUntilOk(reader, 2));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "r"));
}

// The writer starts a new MANIFEST at each MANIFEST write and keeps the old
// one (file deletions are disabled). The reader reads the old one to its end,
// then moves to the new one, whose full state restates fence 10, and installs
// fence 20 from it.
TEST_F(DBTailReaderTest, ReaderSwitchesAfterReadingOldManifestToEnd) {
  Options writer_options = WriterOptions();
  writer_options.max_manifest_file_size = 1;
  writer_options.max_manifest_space_amp_pct = 0;
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Put(NoWal(), "k20", "v"));
  }
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealWriter(20));
  // The first pass reads the old MANIFEST to its end; the next one switches.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
  ASSERT_OK(db_->EnableFileDeletions());
}

// Two column families: the full state of a new MANIFEST has an add record for
// the non-default column family. First a switch whose full state restates the
// installed fence, then a lost tail, whose full state waits for the writer's
// next token; both column families go from fence 20 to fence 40 in one
// install.
TEST_F(DBTailReaderTest, TwoColumnFamilySwitches) {
  MakeTokenedWriter({"pikachu"});
  Options writer_options = WriterOptions();
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  auto write_both = [&](DB* db, std::vector<ColumnFamilyHandle*>& cfs,
                        const std::string& key) {
    for (ColumnFamilyHandle* cf : cfs) {
      ASSERT_OK(db->Put(NoWal(), cf, key, "v"));
    }
  };
  write_both(db_.get(), handles_, "k20");
  write_both(reader_.get(), reader_handles_, "k20");
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  // Equal ordinal: the new full state restates fence 20.
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                           writer_options);
  ASSERT_OK(CatchUpUntilOk(reader, 4));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  // Lost tail: the writer seals 30, reopens and seals 40 while the reader is
  // at 20.
  write_both(db_.get(), handles_, "k30");
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(reader->TEST_CatchUp());
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                           writer_options);
  write_both(db_.get(), handles_, "k40");
  ASSERT_OK(SealWriter(40));
  for (const char* key : {"k30", "k40"}) {
    write_both(reader_.get(), reader_handles_, key);
    ASSERT_OK(SealReader(key == std::string("k30") ? 30 : 40));
  }
  ASSERT_OK(CatchUpUntilOk(reader, 4));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(40, token.ordinal);
  for (int cf : {0, 1}) {
    ASSERT_EQ(0, ReaderCfd(cf)->imm()->NumNotFlushed());
    for (const char* key : {"k20", "k30", "k40"}) {
      ASSERT_EQ("v", ReaderGet(cf, key));
    }
  }
}

// The writer keeps its old MANIFEST (file deletions disabled) while the reader
// holds the old unit of fence 20. The reader installs fence 20 from the old
// MANIFEST first, then switches.
TEST_F(DBTailReaderTest, HeldUnitInstallsBeforeSwitch) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  // The writer is ahead: the unit of fence 20 is held.
  ASSERT_OK(reader->TEST_CatchUp());
  // The next MANIFEST write starts a new MANIFEST.
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  // The held unit installs from the old MANIFEST.
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(reader_->Put(NoWal(), "k30", "v"));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(CatchUpUntilOk(reader, 3));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_OK(db_->EnableFileDeletions());
}

// The writer keeps its old MANIFEST and seals 20 and 25 in it, then starts a
// new MANIFEST, whose full state carries 25. A reader at 10 holds both old
// units and has read the old MANIFEST to its end. It must not switch while it
// holds them: after it seals 20, it installs 20 from the old MANIFEST.
TEST_F(DBTailReaderTest, SwitchWaitsForHeldUnits) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  for (uint64_t fence : {20, 25}) {
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
  }
  // The writer is ahead: the units of fences 20 and 25 are held, and the
  // pass reads the old MANIFEST to its end.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // The reader is still at 10: the pass keeps the held units.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_OK(db_->EnableFileDeletions());
}

// The writer keeps its old MANIFEST, seals 20 and 25 in it, then starts a
// new MANIFEST whose full state carries 25. No reader pass ran before, so the
// reader has not read the old MANIFEST to its end. Once it seals 20, its next
// pass must read the old tail first and install 20 from it, instead of
// switching at once and holding the full state at 25.
TEST_F(DBTailReaderTest, SwitchWaitsForOldManifestEnd) {
  Options writer_options = WriterOptions();
  writer_options.disable_auto_compactions = true;
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  for (uint64_t fence : {20, 25}) {
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
  }
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_OK(db_->EnableFileDeletions());
}

// The reader links the files of fences 20 and 25 when it reads their held
// units. The writer then compacts those files away and reopens, so the reader
// drops the held units at the lost tail. No Version and no held unit uses the
// links any more, and the pass deletes them.
TEST_F(DBTailReaderTest, SwitchReleasesLinksOfDroppedUnits) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  std::vector<std::string> dropped;
  for (uint64_t fence : {20, 25}) {
    std::vector<LiveFileMetaData> before;
    db_->GetLiveFilesMetaData(&before);
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
    std::vector<LiveFileMetaData> after;
    db_->GetLiveFilesMetaData(&after);
    for (const LiveFileMetaData& f : after) {
      if (std::none_of(before.begin(), before.end(),
                       [&](const LiveFileMetaData& b) {
                         return b.file_number == f.file_number;
                       })) {
        dropped.push_back(f.relative_filename);
      }
    }
  }
  ASSERT_EQ(2, dropped.size());
  // The writer is ahead: both units are held, and their files linked.
  ASSERT_OK(reader->TEST_CatchUp());
  for (const std::string& f : dropped) {
    ASSERT_OK(env_->FileExists(reader_name_ + "/" + f));
  }
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Reopen(WriterOptions());
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  for (const std::string& f : dropped) {
    ASSERT_TRUE(env_->FileExists(reader_name_ + "/" + f).IsNotFound()) << f;
  }
}

// The writer keeps its old MANIFEST, and the reader reads it to its end and
// holds a writer flush without a token at its tail. The writer then starts new
// MANIFESTs (every MANIFEST write starts a new file), whose full states
// restate token 10 together with data after it. Held units without a new
// token do not block the switch; the reader drops them, moves to the newest
// MANIFEST, holds its full state, and installs at 20. A Merge in (10, 20] reads
// once.
TEST_F(DBTailReaderTest, RollWithDataAfterTokenInstallsAtNextToken) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  writer_options.disable_auto_compactions = true;
  Reopen(writer_options);
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(Put("m", "a", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());

  ASSERT_OK(db_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(Flush());
  // The reader reads the old MANIFEST to its end and holds the flush.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("x", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  for (int i = 0; i < 4 && token.ordinal != 20; ++i) {
    Status s = reader->TEST_CatchUp();
    ASSERT_TRUE(s.ok() || s.IsTryAgain()) << s.ToString();
    ASSERT_EQ("a,b", ReaderGet(0, "m"));
    ASSERT_OK(reader_->GetLatestFence(&token));
  }
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  ASSERT_EQ("v", ReaderGet(0, "x"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(db_->EnableFileDeletions());
}

// Counts the full states of new writer MANIFESTs that wait for the next token
// (DBImplTailReader::FullStateRestatesAppliedState() is false).
class FullStateWaitCounter {
 public:
  FullStateWaitCounter() {
    SyncPoint::GetInstance()->SetCallBack(
        "DBImplTailReader::CheckUnit:FullStateWaits",
        [this](void*) { ++waits_; });
    SyncPoint::GetInstance()->EnableProcessing();
  }
  ~FullStateWaitCounter() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
  int waits() const { return waits_.load(); }

 private:
  std::atomic<int> waits_{0};
};

// A writer MANIFEST roll right after a token, with no data after it, restates
// the reader's applied state: the full state applies at once and never waits.
// The same holds after a bottommost compaction that zeroed sequence numbers,
// because zeroing never raises the last sequence number.
TEST_F(DBTailReaderTest, CleanRollAppliesFullStateAtOnce) {
  for (bool zeroing_compaction : {false, true}) {
    SCOPED_TRACE("zeroing_compaction " + std::to_string(zeroing_compaction));
    CloseReader();
    ASSERT_OK(DestroyDB(reader_name_, ReaderOptions()));
    Options writer_options = WriterOptions();
    writer_options.disable_auto_compactions = true;
    DestroyAndReopen(writer_options);
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(SealWriter(10));
    if (zeroing_compaction) {
      CompactRangeOptions cro;
      cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
    }
    ASSERT_OK(OpenReader(ReaderOptions()));
    auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
    reader->TEST_StopCatchUpThread();
    ASSERT_OK(db_->DisableFileDeletions());
    FullStateWaitCounter counter;
    ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
    ASSERT_OK(Put("b", "v", NoWal()));
    ASSERT_OK(reader_->Put(NoWal(), "b", "v"));
    ASSERT_OK(SealWriter(20));
    ASSERT_OK(SealReader(20));
    ASSERT_OK(CatchUpUntilFence(reader, 20, 3));
    FenceToken token;
    ASSERT_OK(reader_->GetLatestFence(&token));
    ASSERT_EQ(20, token.ordinal);
    ASSERT_EQ(0, counter.waits());
    ASSERT_EQ("v", ReaderGet(0, "b"));
    ASSERT_OK(db_->EnableFileDeletions());
  }
}

// The file-set check does not depend on the sequence number rule: a full
// state that holds a file the reader never applied waits, also when its last
// sequence number equals that of the last applied token (here a sync point
// lowers it).
TEST_F(DBTailReaderTest, FullStateWithUnknownFileWaits) {
  Options writer_options = WriterOptions();
  writer_options.disable_auto_compactions = true;
  Reopen(writer_options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(SealWriter(10));
  const SequenceNumber token_seq = db_->GetLatestSequenceNumber();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Put("x", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(reader->TEST_CatchUp());
  FullStateWaitCounter counter;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::WriteCurrentStateToManifest:FileRecord", [&](void* arg) {
        static_cast<VersionEdit*>(arg)->SetLastSequence(token_seq);
      });
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  // The seal writes token 20 alone, in a new MANIFEST.
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(CatchUpUntilFence(reader, 20, 4));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_GE(counter.waits(), 1);
  ASSERT_EQ("v", ReaderGet(0, "x"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(db_->EnableFileDeletions());
}

// A writer flush without a token fails in its MANIFEST write. The error stays
// recoverable (no token in that write); Resume() writes a new MANIFEST and
// flushes again. The reader switches and installs at the next token.
TEST_F(DBTailReaderTest, UntokenedManifestErrorThenNewManifest) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  Options writer_options = WriterOptions();
  writer_options.env = fault_env.get();
  writer_options.max_bgerror_resume_count = 0;
  Reopen(writer_options);
  Defer close_writer([this]() { Close(); });
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();

  ASSERT_OK(Put("x", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "v"));
  IOStatus error = IOStatus::IOError("Retryable IO Error");
  error.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs->SetFilesystemActive(false, error); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs->SetFilesystemActive(true);
  ASSERT_LT(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kUnrecoverableError);
  // The new full state restates token 10, so it applies at once and never
  // waits for a token.
  FullStateWaitCounter counter;
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(CatchUpUntilFence(reader, 20, 4, /*allow_io_error=*/true));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(0, counter.waits());
  ASSERT_EQ("v", ReaderGet(0, "x"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  CloseReader();
}

// The writer restarts at token 10 (a new MANIFEST) and bulk loads at 11 at
// once, because its open is a fence step. A reader that stays open bulk seals
// 11, follows the writer to the new MANIFEST and installs 11.
TEST_F(DBTailReaderTest, BulkLoadRightAfterWriterRestartInstalls) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  Reopen(WriterOptions());
  ASSERT_OK(BulkSealReader(11));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  // The writer deleted its old MANIFEST, so a pass can fail to read it (a
  // lost tail) before the reader moves to the new one.
  ASSERT_OK(CatchUpUntilFence(reader, 11, 4, /*allow_io_error=*/true));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(11, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  uint64_t stopped = 1;
  ASSERT_TRUE(reader_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
}

// The writer seals 20, persists a Merge after 20 without a token, and
// reopens. Its new full state restates token 20 together with the Merge. The
// reader did not apply token 20 before the switch, so the full state waits
// for the next token instead of installing 20 with the Merge in it (the
// reader holds the Merge in its memtables after 20, so it would read twice).
TEST_F(DBTailReaderTest, WriterReopenWithDataAfterTokenInstallsAtNextToken) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(Put("m", "a", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();

  ASSERT_OK(Put("d", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "d", "v"));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(db_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "b"));
  // The shutdown flush persists the Merge without a token.
  Reopen(writer_options);
  FenceToken token;
  for (int i = 0; i < 4; ++i) {
    Status s = reader->TEST_CatchUp();
    ASSERT_TRUE(s.ok() || s.IsTryAgain() || s.IsIOError()) << s.ToString();
    ASSERT_EQ("a,b", ReaderGet(0, "m"));
  }
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(CatchUpUntilFence(reader, 30, 3));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  ASSERT_EQ("v", ReaderGet(0, "d"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

// The writer seals 20 and reopens before any reader pass, so its old
// MANIFEST is gone. After the switch, the full state at 20 waits for the next
// token. The writer seals 30, and the reader seals 25 and 35 but not 30: the
// run's tokened unit at 30 has no matching reader fence group, and the pass
// returns Corruption, not the TryAgain of an incomplete pass.
TEST_F(DBTailReaderTest, HeldFullStateGateErrorIsReported) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  Reopen(WriterOptions());
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(25));
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(reader_->Put(NoWal(), "k30", "v"));
  ASSERT_OK(SealReader(35));
  ASSERT_EQ(Status::Code::kCorruption, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
}

// The writer DB is destroyed and created again at the same path while the
// reader tails it. At the switch, the new MANIFEST has another DB ID, so the
// pass returns Corruption, as a base follower does.
TEST_F(DBTailReaderTest, WriterCreatedAgainIsDetected) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  DestroyAndReopen(WriterOptions());
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  Status s = reader->TEST_CatchUp();
  if (s.IsIOError()) {
    // The first pass may fail to read the deleted old MANIFEST.
    s = reader->TEST_CatchUp();
  }
  ASSERT_EQ(Status::Code::kCorruption, s.code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
}

// A lost tail across a bulk fence: the writer seals 20 (its token alone),
// bulk loads at 21, seals 30 and reopens (deleting the old MANIFEST). The
// reader installs 20, drops the held bulk unit at the lost tail and holds the
// full state at 30. Its bulk seal of 21 then stops writes until the reader is
// reopened, because the next install is at the first fence that the writer
// publishes after the switch, above 21.
TEST_F(DBTailReaderTest, LostTailAcrossBulkFenceNeedsReopen) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // The reader reads and holds the bulk unit (it is at 20). The writer then
  // reopens, so its new full state carries token 30.
  ASSERT_OK(reader->TEST_CatchUp());
  Reopen(WriterOptions());
  // The passes fail to read the deleted old MANIFEST, drop the held bulk
  // unit, switch, and hold the full state at 30, which the reader has not
  // reached.
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  for (int i = 0; i < 2; ++i) {
    ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  }
  SealAtFenceOptions bulk;
  bulk.wait_for_install = true;
  ASSERT_OK(reader_->SealAtFence(bulk, FenceToken{21, "r21"}));
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  ASSERT_EQ(Status::Code::kIncomplete,
            reader_->Put(no_slowdown, "x", "v").code());
  // A reopen takes the writer's newest state, after the writer's next seal
  // (a writer reopen leaves only the full state with the newest token).
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions()).code());
  ASSERT_OK(SealWriter(40));
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(40, token.ordinal);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
}

// A transient read error on the old MANIFEST, after the writer started a new
// MANIFEST and kept the old one, is not a lost tail. The writer seals 20, bulk
// loads at 21 and seals 30 in new MANIFEST files. The reader holds the bulk
// unit of 21 (it is at 20). One pass fails to read the old MANIFEST (an
// injected error). The next pass opens the old MANIFEST again, keeps the held
// unit and installs 21 after the reader's bulk seal, which ends the bulk stop.
TEST_F(DBTailReaderTest, TransientOldManifestReadErrorKeepsHeldUnit) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  // CURRENT stays readable, so that the pass sees the new MANIFEST and fails
  // only in its read of the old one.
  fault_fs->SetFileTypesExcludedFromFaultInjection({FileType::kCurrentFile});
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.env = fault_env.get();
  ASSERT_OK(OpenReader(options));
  Defer close_reader([this]() { CloseReader(); });
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  // The reader installs 20 and holds the bulk unit of 21.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // TEST_CatchUp() runs on this thread, so a thread-local read error hits
  // only the reader's pass.
  fault_fs->SetThreadLocalErrorContext(FaultInjectionIOType::kRead, 7,
                                       1 /* one_in */, true /* retryable */,
                                       false /* has_data_loss */);
  fault_fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  const Status read_status = reader->TEST_CatchUp();
  fault_fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  ASSERT_EQ(Status::Code::kIOError, read_status.code())
      << read_status.ToString();
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(CatchUpUntilFence(reader, 21, 2));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  ASSERT_OK(reader_->Put(no_slowdown, "x", "v"));
  ASSERT_OK(db_->EnableFileDeletions());
}

// A failed read after the reader drained the old MANIFEST does not keep the
// reader on that MANIFEST. The writer seals 20, bulk loads at 21 and seals 30
// in new MANIFEST files, and keeps the old one. One pass reads the old
// MANIFEST to its end and holds the bulk unit of 21. After the reader's bulk
// seal, the next pass installs 21 and then fails to read at the end of the old
// MANIFEST (an injected error). Every later reopen of the old MANIFEST fails
// too, with an IOError (not NotFound), which the reader retries. The reader
// still switches to the new MANIFEST and installs 30.
TEST_F(DBTailReaderTest, ReadErrorAfterDrainedOldManifestStillSwitches) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  // CURRENT and the table files stay readable, so that the pass sees the new
  // MANIFEST, installs 21, and fails only in its read of the old MANIFEST.
  fault_fs->SetFileTypesExcludedFromFaultInjection(
      {FileType::kCurrentFile, FileType::kTableFile});
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.env = fault_env.get();
  ASSERT_OK(OpenReader(options));
  Defer close_reader([this]() { CloseReader(); });
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // This pass reads the old MANIFEST to its end and holds the bulk unit.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(BulkSealReader(21));
  // TEST_CatchUp() runs on this thread, so a thread-local read error hits
  // only the reader's pass.
  fault_fs->SetThreadLocalErrorContext(FaultInjectionIOType::kRead, 7,
                                       1 /* one_in */, true /* retryable */,
                                       false /* has_data_loss */);
  fault_fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  const Status read_status = reader->TEST_CatchUp();
  fault_fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  ASSERT_EQ(Status::Code::kIOError, read_status.code())
      << read_status.ToString();
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);

  SyncPoint::GetInstance()->SetCallBack(
      "ReactiveVersionSet::ReopenManifestAfterReadError:GetFileSize",
      [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected reopen error");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(SealReader(30));
  ASSERT_OK(CatchUpUntilFence(reader, 30, 3));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_EQ("bulk", ReaderGet(0, "a"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
  ASSERT_OK(db_->EnableFileDeletions());
}

// A writer restored from an older copy (same DB ID) has a full state whose
// token 10 is below the token 20 that the reader applied. The catch-up
// returns Corruption, so the application reopens the reader.
TEST_F(DBTailReaderTest, FullStateBelowAppliedTokenIsCorruption) {
  MakeTokenedWriter();
  const std::string copy_dir = dbname_ + "_copy10";
  ASSERT_OK(DestroyDB(copy_dir, CurrentOptions()));
  {
    Checkpoint* checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
    std::unique_ptr<Checkpoint> owner(checkpoint);
    ASSERT_OK(checkpoint->CreateCheckpoint(copy_dir));
  }
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("c", "writer", NoWal()));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(reader_->Put(NoWal(), "c", "writer"));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);

  // Replace the writer with the copy at token 10; the old MANIFEST is gone.
  Close();
  ASSERT_OK(DestroyDB(dbname_, CurrentOptions()));
  ASSERT_OK(env_->RenameFile(copy_dir, dbname_));
  Reopen(WriterOptions());
  // The first pass fails to read the old MANIFEST; the next one switches.
  Status s = reader->TEST_CatchUp();
  if (s.IsIOError()) {
    s = reader->TEST_CatchUp();
  }
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
}

// As RollWithDataAfterTokenInstallsAtNextToken, but the reader already holds
// the full state of the second MANIFEST (token 10 with data after it) when the
// writer starts a third one, while the writer keeps the second. A held full
// state does not block the switch (HasHeldTokenedUnit() skips it), so the
// reader leaves the second MANIFEST and installs at 20. A Merge in (10, 20]
// reads once.
TEST_F(DBTailReaderTest, HeldFullStateDoesNotBlockSwitch) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  writer_options.disable_auto_compactions = true;
  Reopen(writer_options);
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(Put("m", "a", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());

  ASSERT_OK(db_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(Flush());
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(Put("x", "v", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "v"));
  ASSERT_OK(Flush());
  // The first pass reads the first MANIFEST to its end; the second switches
  // to the second MANIFEST and holds its full state.
  for (int i = 0; i < 2; ++i) {
    Status s = reader->TEST_CatchUp();
    ASSERT_TRUE(s.ok() || s.IsTryAgain()) << s.ToString();
  }
  // The seal's MANIFEST write starts a third MANIFEST (a full state, then
  // token 20); the writer keeps the second.
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  for (int i = 0; i < 4 && token.ordinal != 20; ++i) {
    Status s = reader->TEST_CatchUp();
    ASSERT_TRUE(s.ok() || s.IsTryAgain()) << s.ToString();
    ASSERT_EQ("a,b", ReaderGet(0, "m"));
    ASSERT_OK(reader_->GetLatestFence(&token));
  }
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  ASSERT_EQ("v", ReaderGet(0, "x"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(db_->EnableFileDeletions());
}

// The writer seals fence 20 in the old MANIFEST, then reopens (its new
// MANIFEST restates fence 20) and seals 30, while the reader is still at
// fence 10. The reader holds the old unit of fence 20, cannot read the rest
// of the deleted old MANIFEST, drops the held unit (a lost tail) and moves to
// the new MANIFEST. The reader never applied fence 20 (it held that unit), so
// the full state at 20 does not restate the reader's state and waits for the
// next writer token. Once the reader seals 20 and 30, it installs once, at 30.
TEST_F(DBTailReaderTest, LostManifestTailContinuesFromNewFullState) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  // The writer is ahead: the unit of fence 20 is held.
  ASSERT_OK(reader->TEST_CatchUp());
  Reopen(WriterOptions());
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // The passes read the deleted old MANIFEST (a read error), then move to
  // the new one, whose full state at fence 20 waits for the reader.
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  for (int i = 0; i < 2; ++i) {
    ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  }
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);

  for (uint64_t fence : {20, 30}) {
    ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(fence), "v"));
    ASSERT_OK(SealReader(fence));
  }
  ASSERT_OK(CatchUpUntilOk(reader, 2));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  // The install of the full state marks an ingestion, because the full state
  // can carry files that no reader memtable holds.
  ASSERT_EQ(ReaderCfd(0)->current()->GetVersionNumber(),
            ReaderCfd(0)->GetLastIngestVersionNumber());
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
}

// The writer bulk loads at fence 21, which the reader installs, then seals 30,
// restarts and seals 40. The reader loses the tail of the deleted old MANIFEST,
// holds the full state of the new one (at fence 30) until the next writer
// token, and installs both at 40. That full state lists the ingested file
// again, at a fence that the reader did not bulk seal. It does not restate the
// reader's state, so it applies in the run of fence 40, and its checks stop
// before the bulk rule; FullStateRestatingAppliedTokenWithIngestedFile covers
// that rule.
TEST_F(DBTailReaderTest, NewManifestFullStateWithIngestedFileInstalls) {
  DBImplTailReader* reader = nullptr;
  Options writer_options;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader, &writer_options));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  // The writer is ahead: the unit of fence 30 is held.
  ASSERT_OK(reader->TEST_CatchUp());
  Reopen(writer_options);
  // The passes read the deleted old MANIFEST (a read error), then move to the
  // new one, whose full state at fence 30 waits for the reader.
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);

  ASSERT_OK(Put("k40", "v", NoWal()));
  ASSERT_OK(SealWriter(40));
  for (uint64_t fence : {30, 40}) {
    ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(fence), "v"));
    ASSERT_OK(SealReader(fence));
  }
  ASSERT_OK(CatchUpUntilOk(reader, 2));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(40, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
  ASSERT_EQ("v", ReaderGet(0, "k40"));
}

// A full state can restate a token that an earlier pass applied but did not
// install. That full state reaches the bulk rule, and the rule must not apply
// to it. The writer bulk loads at fence 21, which the reader installs. Then
// the writer seals 30 with no data (a token-only commit), moves the ingested
// file to L1 without rewriting it (a refit, no token), and starts a new
// MANIFEST at its seal of 40; it keeps the old MANIFEST. The first pass reads
// the old MANIFEST to its end and applies fence 30, but the refit file fails
// to open, so the pass installs nothing. The next pass switches to the new
// MANIFEST. Its full state restates fence 30 (same token and last sequence
// number, and only file numbers that the reader installed) and lists the
// ingested file, at a fence that the reader did not bulk seal.
TEST_F(DBTailReaderTest, FullStateRestatingAppliedTokenWithIngestedFile) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  // See IncompleteAtomicGroupHolds.
  options.verify_sst_unique_id_in_manifest = false;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("z", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ("bulk", ReaderGet(0, "z"));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(SealReader(30));
  // The ingested file overlaps nothing, so it is at the bottom level.
  ASSERT_EQ("1,0,0,0,0,0,1", FilesPerLevel(0));
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 1;
  const Slice z("z");
  ASSERT_OK(db_->CompactRange(cro, &z, &z));
  ASSERT_EQ("1,1", FilesPerLevel(0));
  ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
  ASSERT_OK(SealWriter(40));

  // The refit adds the file again, so the end of the pass opens it. The
  // injected failure comes after the table open succeeded, so the handle stays
  // pinned, and a later build of the same file record does not open it again;
  // the new MANIFEST's full state has new file records, which open again.
  // The counter shows that the full state restates and does not wait, so the
  // second pass reaches the bulk rule.
  FullStateWaitCounter counter;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        *static_cast<Status*>(arg) = Status::Corruption("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // The first pass applies fence 30 and the refit, and installs nothing.
  Status s = reader->TEST_CatchUp();
  ASSERT_TRUE(s.IsTryAgain()) << s.ToString();
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  // The second pass applies the full state, holds fence 40 (the writer is
  // ahead), and installs nothing because the tables fail to open. With the
  // bulk rule on the full state, this pass returns NotSupported.
  s = reader->TEST_CatchUp();
  ASSERT_TRUE(s.IsTryAgain()) << s.ToString();
  ASSERT_EQ(0, counter.waits());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(21, token.ordinal);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(SealReader(40));
  ASSERT_OK(CatchUpUntilOk(reader, 2));
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(40, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("bulk", ReaderGet(0, "z"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
  ASSERT_OK(db_->EnableFileDeletions());
}

// A read across two column families takes the first SuperVersion, then a
// stream record writes both column families, both DBs seal fence 20, and the
// reader installs it, before the read takes the second SuperVersion. The read
// must still return one point of the stream: both old values or both new
// values. Base MultiCFSnapshot retries because the reader's seal gave the
// column families new memtables.
class DBTailReaderReadTest : public DBTailReaderTest,
                             public testing::WithParamInterface<std::string> {};

TEST_P(DBTailReaderReadTest, ReadAcrossInstallSeesOnePoint) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  int ref_count = 0;
  int before_ref_count = 0;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::MultiCFSnapshot::BeforeRefSV",
                                        [&](void*) { ++before_ref_count; });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::AfterRefSV", [&](void*) {
        if (++ref_count != 1) {
          return;
        }
        WriteBatch reader_batch;
        ASSERT_OK(reader_batch.Put(reader_handles_[0], "a", "new"));
        ASSERT_OK(reader_batch.Put(reader_handles_[1], "a", "new"));
        ASSERT_OK(reader_->Write(NoWal(), &reader_batch));
        WriteBatch writer_batch;
        ASSERT_OK(writer_batch.Put(handles_[0], "a", "new"));
        ASSERT_OK(writer_batch.Put(handles_[1], "a", "new"));
        ASSERT_OK(db_->Write(NoWal(), &writer_batch));
        ASSERT_OK(SealReader(20));
        ASSERT_OK(SealWriter(20));
        ASSERT_OK(reader->TEST_CatchUp());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values(2);
  std::vector<Status> statuses(2);
  ColumnFamilyHandle* cfs[2] = {reader_handles_[0], reader_handles_[1]};
  Slice keys[2] = {"a", "a"};
  if (GetParam() == "MultiGet") {
    std::vector<Status> got = reader_->MultiGet(
        ReadOptions(), {reader_handles_[0], reader_handles_[1]}, {"a", "a"},
        &values);
    statuses[0] = got[0];
    statuses[1] = got[1];
    ASSERT_OK(got[0]);
    ASSERT_OK(got[1]);
  } else if (GetParam() == "BatchedMultiGet") {
    PinnableSlice pinned[2];
    Status batched[2];
    reader_->MultiGet(ReadOptions(), 2, cfs, keys, pinned, batched);
    for (int i = 0; i < 2; ++i) {
      statuses[i] = batched[i];
      values[i] = pinned[i].ToString();
    }
  } else {
    ASSERT_EQ("MultiGetEntity", GetParam());
    PinnableWideColumns columns[2];
    Status batched[2];
    reader_->MultiGetEntity(ReadOptions(), 2, cfs, keys, columns, batched);
    for (int i = 0; i < 2; ++i) {
      statuses[i] = batched[i];
      ASSERT_OK(batched[i]);
      values[i] = columns[i].columns().front().value().ToString();
    }
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GE(ref_count, 2);
  // The read retried after the install.
  ASSERT_GT(before_ref_count, 2);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ(values[0], values[1]);
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

INSTANTIATE_TEST_CASE_P(DBTailReaderReadTest, DBTailReaderReadTest,
                        testing::Values("MultiGet", "BatchedMultiGet",
                                        "MultiGetEntity"));

// Waits on `cv` until `pred` holds or 300 seconds pass, and returns `pred`.
// 300 seconds is far longer than any wait here takes, so that a slow host does
// not fail a test; a wait that never ends fails the test instead of hanging
// it. The deadline uses the system clock, because libstdc++ waits on the
// steady clock with pthread_cond_clockwait(), which TSAN does not intercept.
template <typename Pred>
static bool WaitUpTo300s(std::condition_variable& cv,
                         std::unique_lock<std::mutex>& lock, Pred pred) {
  return cv.wait_until(
      lock, std::chrono::system_clock::now() + std::chrono::seconds(300), pred);
}

// Runs one catch-up pass of a tail reader on its own thread and stops it in
// its first DB mutex hold (the sync point "DBImplTailReader::CatchUp:Begin")
// until Release(). The tests below check that reads finish while the pass
// holds the DB mutex. The caller stops the reader's refresh thread first, so
// that the pass of this class is the only one.
class CatchUpBlocker {
 public:
  explicit CatchUpBlocker(DBImplTailReader* reader)
      : state_(std::make_shared<State>()) {
    // The callback holds the state, not this object: it stays installed
    // after the destructor, because clearing a callback waits for every
    // callback that is still running, such as one that a test holds.
    std::shared_ptr<State> state = state_;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImplTailReader::CatchUp:Begin", [state](void*) {
          std::unique_lock<std::mutex> lock(state->mu);
          if (state->blocked) {
            return;
          }
          state->blocked = true;
          state->cv.notify_all();
          state->cv.wait(lock, [&] { return state->released; });
        });
    SyncPoint::GetInstance()->EnableProcessing();
    thread_ = port::Thread([reader] { EXPECT_OK(reader->TEST_CatchUp()); });
    std::unique_lock<std::mutex> lock(state_->mu);
    // A pass that never reaches the sync point fails the test here; the
    // destructor still joins the pass.
    EXPECT_TRUE(WaitUpTo300s(state_->cv, lock, [this] {
      return state_->blocked;
    })) << "the catch-up pass did not reach DBImplTailReader::CatchUp:Begin";
  }

  ~CatchUpBlocker() { Release(); }

  // Lets the pass finish and waits for it.
  void Release() {
    {
      std::lock_guard<std::mutex> lock(state_->mu);
      state_->released = true;
    }
    state_->cv.notify_all();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  // Runs `read` on its own thread (so it starts with empty thread-local
  // SuperVersion slots) and returns whether it finished within 300 seconds
  // while the pass holds the DB mutex. On a timeout it releases the pass, so
  // that the read can finish and the test fails instead of hanging.
  bool Finishes(const std::function<void()>& read) {
    std::promise<void> done;
    std::future<void> done_future = done.get_future();
    port::Thread thread([&] {
      read();
      done.set_value();
    });
    const bool finished = done_future.wait_for(std::chrono::seconds(300)) ==
                          std::future_status::ready;
    if (!finished) {
      Release();
    }
    thread.join();
    return finished;
  }

 private:
  struct State {
    std::mutex mu;
    std::condition_variable cv;
    bool blocked = false;
    bool released = false;
  };
  std::shared_ptr<State> state_;
  port::Thread thread_;
};

// The reads of a tail reader never wait for the DB mutex, which a catch-up
// pass holds while it reads the writer's MANIFEST and opens table files. Each
// read below runs on a new thread, so it refills its thread-local
// SuperVersion slot, while a pass is stopped in its first DB mutex hold. The
// reads see the reader writes after the last seal (b in the default column
// family, c in the second one).
TEST_F(DBTailReaderTest, ReadsFinishWhileCatchUpHoldsDBMutex) {
  MakeTokenedWriter({"pikachu"});
  Options options = ReaderOptions();
  options.statistics = CreateDBStatistics();
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  // An iterator on the open state, refreshed below.
  std::unique_ptr<Iterator> old_iter(
      reader_->NewIterator(ReadOptions(), reader_handles_[0]));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r1"));
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[1], "c", "r2"));
  const uint64_t acquires =
      options.statistics->getTickerCount(NUMBER_SUPERVERSION_ACQUIRES);

  CatchUpBlocker blocker(reader);
  std::string value;
  ASSERT_TRUE(blocker.Finishes([&] {
    EXPECT_OK(reader_->Get(ReadOptions(), reader_handles_[0], "b", &value));
  }));
  ASSERT_EQ("r1", value);

  std::vector<std::string> values;
  std::vector<Status> statuses;
  ASSERT_TRUE(blocker.Finishes([&] {
    statuses =
        reader_->MultiGet(ReadOptions(), {reader_handles_[1]}, {"c"}, &values);
  }));
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("r2", values[0]);

  ASSERT_TRUE(blocker.Finishes([&] {
    statuses = reader_->MultiGet(ReadOptions(),
                                 {reader_handles_[0], reader_handles_[1]},
                                 {"b", "c"}, &values);
  }));
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("r1", values[0]);
  ASSERT_EQ("r2", values[1]);

  // kPersistedTier takes the locked try of DBImpl::MultiCFSnapshot() on its
  // first try. It still reads the reader memtables (see
  // DB::OpenAsTailReader()); "a" is only in the writer's files, so it reads
  // "writer".
  ReadOptions persisted;
  persisted.read_tier = kPersistedTier;
  ASSERT_TRUE(blocker.Finishes([&] {
    statuses =
        reader_->MultiGet(persisted, {reader_handles_[0], reader_handles_[1]},
                          {"a", "a"}, &values);
  }));
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("writer", values[0]);
  ASSERT_EQ("writer", values[1]);

  ASSERT_TRUE(blocker.Finishes([&] {
    std::unique_ptr<Iterator> iter(
        reader_->NewIterator(ReadOptions(), reader_handles_[1]));
    iter->Seek("c");
    EXPECT_TRUE(iter->Valid());
    EXPECT_EQ("r2", iter->value().ToString());
  }));

  ASSERT_TRUE(blocker.Finishes([&] {
    std::vector<Iterator*> iters;
    EXPECT_OK(reader_->NewIterators(
        ReadOptions(), {reader_handles_[0], reader_handles_[1]}, &iters));
    if (iters.size() != 2) {
      ADD_FAILURE() << "NewIterators returned " << iters.size();
      return;
    }
    iters[0]->Seek("b");
    EXPECT_TRUE(iters[0]->Valid());
    EXPECT_EQ("r1", iters[0]->value().ToString());
    iters[1]->Seek("c");
    EXPECT_TRUE(iters[1]->Valid());
    EXPECT_EQ("r2", iters[1]->value().ToString());
    for (Iterator* iter : iters) {
      delete iter;
    }
  }));

  ASSERT_TRUE(blocker.Finishes([&] {
    EXPECT_OK(old_iter->Refresh());
    old_iter->Seek("b");
    EXPECT_TRUE(old_iter->Valid());
    EXPECT_EQ("r1", old_iter->value().ToString());
  }));
  ASSERT_TRUE(blocker.Finishes([&] {
    const Snapshot* snapshot = reader_->GetSnapshot();
    ReadOptions at_snapshot;
    at_snapshot.snapshot = snapshot;
    std::string at_value;
    EXPECT_OK(reader_->Get(at_snapshot, reader_handles_[1], "c", &at_value));
    EXPECT_EQ("r2", at_value);
    reader_->ReleaseSnapshot(snapshot);
  }));
  // The reads refilled their slots.
  ASSERT_GT(options.statistics->getTickerCount(NUMBER_SUPERVERSION_ACQUIRES),
            acquires);
  blocker.Release();
  old_iter.reset();
  SyncPoint::GetInstance()->DisableProcessing();
}

// A read that drops the last reference to a SuperVersion does not clean it up
// under the DB mutex on its own thread: the SuperVersion goes to a queue, and
// the read returns while a catch-up pass holds the DB mutex. The next pass
// cleans up the queue after its first DB mutex hold, before its obsolete file
// scan. Close cleans up what is still queued.
TEST_F(DBTailReaderTest, LastSuperVersionReferenceIsCleanedUpLater) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  // The read view of the open pins the open SuperVersions. After this seal,
  // the SuperVersions below are pinned only by the reads.
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r1"));
  ASSERT_OK(SealReader(20));
  std::unique_ptr<Iterator> iter(
      reader_->NewIterator(ReadOptions(), reader_handles_[0]));
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r2"));
  ASSERT_OK(SealReader(30));

  std::atomic<int> deferred{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::CleanupSuperVersion:Deferred",
                                        [&](void*) { ++deferred; });
  // Holds the reclaimer thread before it takes queued SuperVersions, so that
  // only the catch-up pass below cleans them up.
  std::mutex mu;
  std::condition_variable cv;
  bool reclaimer_released = false;
  bool read_has_sv = false;
  bool sealed = false;
  auto release_reclaimer = [&] {
    {
      std::lock_guard<std::mutex> lock(mu);
      reclaimer_released = true;
    }
    cv.notify_all();
  };
  // Also on an early return of a failed assert: release the reclaimer thread
  // so that the close can join it, and close before the callbacks that use
  // the locals of this test go away.
  Defer release_at_end([&] {
    release_reclaimer();
    CloseReader();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::ReclaimRetiredReadViewsLoop:BeforeReclaim", [&](void*) {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return reclaimer_released; });
      });
  // A one-CF MultiGet that holds its SuperVersion across a seal.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::SingleCFAfterRefSV", [&](void*) {
        std::unique_lock<std::mutex> lock(mu);
        if (read_has_sv) {
          return;
        }
        read_has_sv = true;
        cv.notify_all();
        cv.wait(lock, [&] { return sealed; });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses;
  std::promise<void> read_done;
  std::future<void> read_done_future = read_done.get_future();
  port::Thread read_thread([&] {
    statuses =
        reader_->MultiGet(ReadOptions(), {reader_handles_[0]}, {"b"}, &values);
    read_done.set_value();
  });
  // Also on an early return of a failed assert: release the read and join it
  // before the thread object goes away (a joinable thread would terminate the
  // binary).
  Defer join_read([&] {
    {
      std::lock_guard<std::mutex> lock(mu);
      sealed = true;
    }
    cv.notify_all();
    if (read_thread.joinable()) {
      read_thread.join();
    }
  });
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(WaitUpTo300s(cv, lock, [&] { return read_has_sv; }));
  }
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r3"));
  ASSERT_OK(SealReader(40));

  {
    CatchUpBlocker blocker(reader);
    {
      std::lock_guard<std::mutex> lock(mu);
      sealed = true;
    }
    cv.notify_all();
    const bool read_finished =
        read_done_future.wait_for(std::chrono::seconds(300)) ==
        std::future_status::ready;
    if (!read_finished) {
      blocker.Release();
    }
    read_thread.join();
    ASSERT_TRUE(read_finished);
    ASSERT_OK(statuses[0]);
    // The read sequence number is loaded after the reference, and r3 is in
    // the memtable of that SuperVersion.
    ASSERT_EQ("r3", values[0]);
    ASSERT_TRUE(blocker.Finishes([&] { iter.reset(); }));
    ASSERT_GE(deferred.load(), 2);
    ASSERT_GE(reader->TEST_PendingSuperVersionCleanups(), 2);
  }
  // The pass of the blocker finished: it cleaned up the queue.
  ASSERT_EQ(0, reader->TEST_PendingSuperVersionCleanups());

  // Close with queued SuperVersions. The first seal replaces the open
  // SuperVersion of the second column family, which the read view of the open
  // pins.
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[1], "c", "r4"));
  ASSERT_OK(SealReader(50));
  iter.reset(reader_->NewIterator(ReadOptions(), reader_handles_[1]));
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[1], "c", "r5"));
  ASSERT_OK(SealReader(60));
  const int deferred_before = deferred.load();
  iter.reset();
  ASSERT_GT(deferred.load(), deferred_before);
  ASSERT_GE(reader->TEST_PendingSuperVersionCleanups(), 1);
}

// A publish window stores the SuperVersion, clears the thread-local slots,
// and only then raises the SuperVersion number. An iterator Refresh() that
// reads the new number while the window is open must then not find the
// replaced SuperVersion in its warm slot (DoRefresh() asserts this in debug
// builds); it refills the slot after the window.
TEST_F(DBTailReaderTest, RefreshDuringPublishWindow) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(reader_->Put(NoWal(), "b", "r1"));

  std::mutex mu;
  std::condition_variable cv;
  bool iter_ready = false;
  bool go = false;
  bool refresh_reached_slot = false;
  bool window_wait_timed_out = false;
  port::Thread read_thread([&] {
    // Warm this thread's slot, then take an iterator on the same SuperVersion.
    EXPECT_EQ("r1", ReaderGet(0, "b"));
    std::unique_ptr<Iterator> iter(reader_->NewIterator(ReadOptions()));
    {
      std::unique_lock<std::mutex> lock(mu);
      iter_ready = true;
      cv.notify_all();
      EXPECT_TRUE(WaitUpTo300s(cv, lock, [&] { return go; }));
    }
    EXPECT_OK(iter->Refresh());
    iter->Seek("b");
    EXPECT_TRUE(iter->Valid());
    EXPECT_EQ("r2", iter->value().ToString());
  });
  // Also on an early return of a failed assert: release both waits and join
  // the read before the thread object goes away (a joinable thread would
  // terminate the binary).
  Defer join_read([&] {
    {
      std::lock_guard<std::mutex> lock(mu);
      go = true;
      refresh_reached_slot = true;
    }
    cv.notify_all();
    if (read_thread.joinable()) {
      read_thread.join();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(WaitUpTo300s(cv, lock, [&] { return iter_ready; }));
  }
  ASSERT_OK(reader_->Put(NoWal(), "b", "r2"));
  auto reached_slot = [&](void*) {
    std::lock_guard<std::mutex> lock(mu);
    refresh_reached_slot = true;
    cv.notify_all();
  };
  SyncPoint::GetInstance()->SetCallBack(
      "ColumnFamilyData::GetThreadLocalSuperVersion:TailRefill", reached_slot);
  SyncPoint::GetInstance()->SetCallBack(
      "ColumnFamilyData::GetReferencedSuperVersion:ThreadLocalInUse",
      reached_slot);
  // In the window of the seal below: let the Refresh() run, and wait until
  // it read its slot (it then waits for the window to close).
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PublishTailSuperVersions:AfterStores", [&](void*) {
        std::unique_lock<std::mutex> lock(mu);
        if (go) {
          return;
        }
        go = true;
        cv.notify_all();
        window_wait_timed_out =
            !WaitUpTo300s(cv, lock, [&] { return refresh_reached_slot; });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(SealReader(20));
  read_thread.join();
  // Both callbacks ran: the window callback released the Refresh(), and the
  // Refresh() read its slot while the window was open.
  std::lock_guard<std::mutex> lock(mu);
  ASSERT_TRUE(go);
  ASSERT_TRUE(refresh_reached_slot);
  ASSERT_FALSE(window_wait_timed_out);
}

// A seal whose switch fails for the second column family still publishes the
// SuperVersion of the first one, which already switched its memtable. So a
// later write to the first column family, which goes to its new memtable, is
// readable.
TEST_F(DBTailReaderTest, FailedSealPublishesSwitchedColumnFamilies) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r1"));
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[1], "c", "r1"));
  int switches = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplTailReader::SwitchMemtableForSeal:Begin", [&](void* arg) {
        if (++switches == 2) {
          *static_cast<Status*>(arg) = Status::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kIOError, SealReader(20).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(2, switches);
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "b", "r2"));
  ASSERT_EQ("r2", ReaderGet(0, "b"));
  ASSERT_EQ("r1", ReaderGet(1, "c"));
}

// A bulk load in the default column family only, while the second column
// family has reader records that the same install retires. Reads that run
// while the catch-up holds the DB mutex with the new Versions current but no
// SuperVersion published yet (the sync point before the publish window)
// finish and see the state before the install in both column families; reads
// after the install see the bulk data.
TEST_F(DBTailReaderTest, ReadsFinishDuringBulkInstall) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (DB* db : {db_.get(), reader_.get()}) {
    ColumnFamilyHandle* cf = db == db_.get() ? handles_[1] : reader_handles_[1];
    ASSERT_OK(db->Put(NoWal(), cf, "c", "stream"));
  }
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile(handles_[0], {MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  ReadOptions persisted;
  persisted.read_tier = kPersistedTier;
  // The reads that run while the catch-up holds the DB mutex. The new
  // Versions are current, but no read can see them yet.
  std::vector<std::function<void()>> reads;
  reads.emplace_back([&] {
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(persisted, {reader_handles_[0], reader_handles_[1]},
                          {"a", "c"}, &values);
    EXPECT_OK(statuses[0]);
    EXPECT_EQ("writer", values[0]);
    EXPECT_OK(statuses[1]);
    EXPECT_EQ("stream", values[1]);
  });
  reads.emplace_back([&] {
    std::vector<std::string> values;
    std::vector<Status> statuses = reader_->MultiGet(
        ReadOptions(), {reader_handles_[0], reader_handles_[1]}, {"a", "c"},
        &values);
    EXPECT_OK(statuses[0]);
    EXPECT_OK(statuses[1]);
    EXPECT_EQ("writer", values[0]);
    EXPECT_EQ("stream", values[1]);
  });
  reads.emplace_back([&] {
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(ReadOptions(), {reader_handles_[0]}, {"a"}, &values);
    EXPECT_OK(statuses[0]);
    EXPECT_EQ("writer", values[0]);
  });
  reads.emplace_back([&] {
    std::vector<Iterator*> iters;
    EXPECT_OK(reader_->NewIterators(
        ReadOptions(), {reader_handles_[0], reader_handles_[1]}, &iters));
    for (Iterator* iter : iters) {
      iter->SeekToFirst();
      EXPECT_TRUE(iter->Valid());
      if (iter->Valid()) {
        EXPECT_NE("bulk", iter->value().ToString());
      }
      EXPECT_OK(iter->status());
      delete iter;
    }
  });
  // The callback starts each read on its own thread and waits up to 300
  // seconds for it. A read that does not finish in time is a failure. The
  // test joins the threads only after the pass, so a read that waits for the
  // DB mutex finishes once the pass releases it.
  std::vector<std::promise<void>> done(reads.size());
  std::vector<port::Thread> threads;
  bool reads_ran = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PublishTailSuperVersions:BeforeWindow", [&](void*) {
        if (reads_ran) {
          return;
        }
        reads_ran = true;
        for (size_t i = 0; i < reads.size(); ++i) {
          std::future<void> done_future = done[i].get_future();
          threads.emplace_back([&reads, &done, i] {
            reads[i]();
            done[i].set_value();
          });
          if (done_future.wait_for(std::chrono::seconds(300)) !=
              std::future_status::ready) {
            ADD_FAILURE() << "Read " << i << " waited for the catch-up";
          }
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // EXPECT, not ASSERT: the threads must be joined below.
  EXPECT_OK(reader->TEST_CatchUp());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearCallBack(
      "DBImpl::PublishTailSuperVersions:BeforeWindow");
  for (port::Thread& thread : threads) {
    thread.join();
  }
  ASSERT_TRUE(reads_ran);
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0], reader_handles_[1]},
                        {"a", "c"}, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("bulk", values[0]);
  ASSERT_EQ("stream", values[1]);
  ASSERT_EQ(0, ReaderCfd(1)->imm()->NumNotFlushed());
}

// A one column family MultiGet that took its SuperVersion before a bulk
// install finds that it misses the bulk load and takes a new reference
// (DBImpl::ReplaceSuperVersionMissingIngestion()) without the DB mutex, while
// the next catch-up pass holds it.
TEST_F(DBTailReaderTest, MissedBulkLoadReReferenceSkipsDBMutex) {
  DBImplTailReader* reader = nullptr;
  ASSERT_NO_FATAL_FAILURE(OpenMergeWriterAndReader(&reader));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("a", "bulk")}, ifo));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(BulkSealReader(21));

  std::mutex mu;
  std::condition_variable cv;
  bool read_has_sv = false;
  bool installed = false;
  std::atomic<int> re_references{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::SingleCFAfterRefSV", [&](void*) {
        std::unique_lock<std::mutex> lock(mu);
        if (read_has_sv) {
          return;
        }
        read_has_sv = true;
        cv.notify_all();
        cv.wait(lock, [&] { return installed; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock",
      [&](void*) { ++re_references; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses;
  std::promise<void> read_done;
  std::future<void> read_done_future = read_done.get_future();
  port::Thread read_thread([&] {
    statuses =
        reader_->MultiGet(ReadOptions(), {reader_handles_[0]}, {"a"}, &values);
    read_done.set_value();
  });
  // If an assertion fails before the join, release the read and join it.
  Defer join_read([&]() {
    if (read_thread.joinable()) {
      {
        std::lock_guard<std::mutex> lock(mu);
        installed = true;
      }
      cv.notify_all();
      read_thread.join();
    }
  });
  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(WaitUpTo300s(cv, lock, [&] { return read_has_sv; }));
  }
  ASSERT_OK(reader->TEST_CatchUp());
  {
    CatchUpBlocker blocker(reader);
    {
      std::lock_guard<std::mutex> lock(mu);
      installed = true;
    }
    cv.notify_all();
    const bool read_finished =
        read_done_future.wait_for(std::chrono::seconds(300)) ==
        std::future_status::ready;
    if (!read_finished) {
      blocker.Release();
    }
    read_thread.join();
    ASSERT_TRUE(read_finished);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GE(re_references.load(), 1);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("bulk", values[0]);
}

// The writer flushes fence 20 (file F) and fence 30 (file H), then compacts F
// and H into one file and deletes them. A reader at position 20 needs F,
// which is gone: it installs nothing and keeps fence 20 in its memtables.
// Once the reader seals 30, the cut includes the compaction, needs no missing
// file, and installs fence 30.
TEST_F(DBTailReaderTest, MissingFileHoldsThenHeals) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  // The reader applies the stream through fence 20; the writer through 30.
  for (uint64_t fence : {20, 30}) {
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
  }
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  // The seal also wakes the refresh thread, which finds the same hold.
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));

  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k30"));

  ASSERT_OK(reader_->Put(NoWal(), "k30", "v"));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
}

// The installed Version can use a file that a held pass already applied as
// deleted. Here the open-time file F (fence 10) is compacted away together
// with the fence 20 file, and the compaction output is compacted away too
// before the reader reaches fence 20. The pass that applies fence 20 and the
// first compaction is incomplete (missing files) and installs nothing, so the
// installed Version still uses F. The pass must keep the reader's link of F:
// with a finite table cache, a read opens F again, and the writer has already
// deleted it. Once the reader installs fence 30, no Version uses F, and the
// purge deletes the link.
TEST_F(DBTailReaderTest, IncompletePassKeepsLinksOfInstalledFiles) {
  MakeTokenedWriter();
  std::vector<LiveFileMetaData> writer_files;
  db_->GetLiveFilesMetaData(&writer_files);
  ASSERT_EQ(1, writer_files.size());
  const std::string f_name = writer_files[0].relative_filename;
  const uint64_t f_number = writer_files[0].file_number;
  Options options = ReaderOptions();
  options.max_open_files = 20;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  ASSERT_OK(env_->FileExists(reader_name_ + "/" + f_name));
  // A read that opens F again finds the link.
  TableCache::Evict(ReaderCfd(0)->table_cache()->get_cache().get(), f_number);
  ASSERT_EQ("writer", ReaderGet(0, "a"));

  ASSERT_OK(reader_->Put(NoWal(), "k30", "v"));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_EQ("writer", ReaderGet(0, "a"));
  ASSERT_TRUE(env_->FileExists(reader_name_ + "/" + f_name).IsNotFound());
}

// The same with a trivial move first: the writer moves F from L0 to L1 with
// the same file number (no token), so the pass re-adds F before the
// compaction deletes it again.
TEST_F(DBTailReaderTest, IncompletePassKeepsLinkAfterTrivialMove) {
  MakeTokenedWriter();
  std::vector<LiveFileMetaData> writer_files;
  db_->GetLiveFilesMetaData(&writer_files);
  ASSERT_EQ(1, writer_files.size());
  const std::string f_name = writer_files[0].relative_filename;
  const uint64_t f_number = writer_files[0].file_number;
  Options options = ReaderOptions();
  options.max_open_files = 20;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  // An L0 -> L1 compaction of one file with no overlap is a trivial move.
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr));
  writer_files.clear();
  db_->GetLiveFilesMetaData(&writer_files);
  ASSERT_EQ(1, writer_files.size());
  ASSERT_EQ(f_number, writer_files[0].file_number);
  ASSERT_EQ(1, writer_files[0].level);
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  ASSERT_OK(env_->FileExists(reader_name_ + "/" + f_name));
  TableCache::Evict(ReaderCfd(0)->table_cache()->get_cache().get(), f_number);
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// A pass whose table opens fail (here: injected Corruption) installs nothing,
// but the catch-up still needs the new files of fence 20. Every purge, also
// a full scan (delete_obsolete_files_period_micros = 0), keeps their links,
// and the next pass installs fence 20.
TEST_F(DBTailReaderTest, FailedPassKeepsLinksOfPendingFiles) {
  MakeTokenedWriter({"pikachu"});
  Options options = ReaderOptions();
  // Large enough that a pass opens the new tables, so the fault can hit.
  options.max_open_files = 200;
  options.delete_obsolete_files_period_micros = 0;
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  std::vector<LiveFileMetaData> before;
  db_->GetLiveFilesMetaData(&before);
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "k20", "v20", NoWal()));
    ASSERT_OK(reader_->Put(NoWal(), reader_handles_[cf], "k20", "v20"));
  }
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  std::vector<LiveFileMetaData> after;
  db_->GetLiveFilesMetaData(&after);
  std::vector<std::string> new_files;
  for (const LiveFileMetaData& f : after) {
    if (std::none_of(before.begin(), before.end(),
                     [&](const LiveFileMetaData& b) {
                       return b.file_number == f.file_number;
                     })) {
      new_files.push_back(f.relative_filename);
    }
  }
  ASSERT_EQ(2, new_files.size());
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [](void* arg) {
        *static_cast<Status*>(arg) = Status::Corruption("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(reader->TEST_CatchUp());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  for (const std::string& f : new_files) {
    ASSERT_OK(env_->FileExists(reader_name_ + "/" + f));
  }
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  for (int cf : {0, 1}) {
    ASSERT_EQ("v20", ReaderGet(cf, "k20"));
  }
}

// The reader stays one fence behind a writer that compacts after every flush
// (level0_file_num_compaction_trigger = 1), so the writer deletes the files of
// each fence before the reader reaches it. The reader links the files of a
// unit when it reads the unit, before the hold, so it still installs and
// retires at every fence that it seals.
TEST_F(DBTailReaderTest, ReaderBehindStillInstalls) {
  Options writer_options = WriterOptions();
  writer_options.level0_file_num_compaction_trigger = 1;
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  FenceToken token;
  for (uint64_t fence = 20; fence <= 60; fence += 10) {
    // Every fence writes "a", so each compaction rewrites the L1 file.
    ASSERT_OK(Put("a", "v" + std::to_string(fence), NoWal()));
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    // The reader reads the units of this fence now, one fence behind.
    const Status read_status = reader->TEST_CatchUp();
    ASSERT_TRUE(read_status.ok() || read_status.IsTryAgain())
        << read_status.ToString();
    if (fence >= 30) {
      const uint64_t behind = fence - 10;
      ASSERT_OK(reader_->Put(NoWal(), "a", "v" + std::to_string(behind)));
      ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(behind), "v"));
      ASSERT_OK(SealReader(behind));
      ASSERT_OK(reader->TEST_CatchUp());
      ASSERT_OK(reader_->GetLatestFence(&token));
      ASSERT_EQ(behind, token.ordinal);
    }
  }
  ASSERT_OK(reader_->Put(NoWal(), "a", "v60"));
  ASSERT_OK(reader_->Put(NoWal(), "k60", "v"));
  ASSERT_OK(SealReader(60));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(60, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("v60", ReaderGet(0, "a"));
  for (uint64_t fence = 20; fence <= 60; fence += 10) {
    ASSERT_EQ("v", ReaderGet(0, "k" + std::to_string(fence)));
  }
}

// A bulk load holds the catch-up until the reader is reopened (NotSupported).
// The reader does not link the files of the units behind that hold, because
// they do not install before the reopen.
TEST_F(DBTailReaderTest, PermanentHoldDoesNotLinkLaterFiles) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(SealWriter(20));
  const std::string sst = MakeSst("bulk", "v", "_nolink");
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({sst}, ifo));
  std::vector<LiveFileMetaData> before;
  db_->GetLiveFilesMetaData(&before);
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  std::vector<LiveFileMetaData> after;
  db_->GetLiveFilesMetaData(&after);
  std::string f30;
  for (const LiveFileMetaData& f : after) {
    if (std::none_of(before.begin(), before.end(),
                     [&](const LiveFileMetaData& b) {
                       return b.file_number == f.file_number;
                     })) {
      f30 = f.relative_filename;
    }
  }
  ASSERT_FALSE(f30.empty());
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealReader(21));
  ASSERT_EQ(Status::Code::kNotSupported, reader->TEST_CatchUp().code());
  ASSERT_TRUE(env_->FileExists(reader_name_ + "/" + f30).IsNotFound());
}

// The fence 20 file is compacted away before the reader applies fence 20, so
// the pass is incomplete; the next unit is a bulk load at fence 21, which holds
// until the reader is reopened. The pass reports that hold (NotSupported), not
// the retryable TryAgain of a missing file.
TEST_F(DBTailReaderTest, PermanentHoldReportedOverMissingFile) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  const std::string sst = MakeSst("bulk", "v", "_hold");
  ASSERT_OK(db_->IngestExternalFile({sst}, ifo));
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealReader(21));
  ASSERT_EQ(Status::Code::kNotSupported, reader->TEST_CatchUp().code());
}

// A writer compaction of column family P is applied in a pass that a missing
// file of the default column family makes incomplete. The pass that later
// installs changes only the default column family; P must get its new
// SuperVersion too.
//
// The reader also runs a purge with a full scan after each pass. The file
// that the incomplete pass linked for P is in no Version yet, so the purge
// must keep its link.
TEST_F(DBTailReaderTest, CfChangedInIncompletePassGetsNewSuperVersion) {
  MakeTokenedWriter({"pikachu"});
  Options options = ReaderOptions();
  options.delete_obsolete_files_period_micros = 0;
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  // Fence 20 adds file F to the default column family; then P is compacted
  // (no token); fence 30 adds file H, and a compaction of the default
  // column family deletes F and H.
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(db_->CompactRange(cro, handles_[1], nullptr, nullptr));
  ASSERT_OK(Put(0, "k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(db_->CompactRange(cro, handles_[0], nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  // F is missing: the pass applies fence 20 and the compaction of P, and
  // installs nothing.
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());
  std::vector<LiveFileMetaData> writer_files;
  db_->GetLiveFilesMetaData(&writer_files);
  std::string p_file;
  for (const LiveFileMetaData& f : writer_files) {
    if (f.column_family_name == "pikachu") {
      p_file = f.relative_filename;
    }
  }
  ASSERT_FALSE(p_file.empty());
  ASSERT_OK(env_->FileExists(reader_name_ + "/" + p_file));
  ASSERT_OK(reader_->Put(NoWal(), "k30", "v"));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ColumnFamilyData* p = ReaderCfd(1);
  InstrumentedMutexLock l(reader->mutex());
  ASSERT_EQ(p->current(), p->GetSuperVersion()->current);
}

// The reader seals fences 15 and 25 but not the writer's fence 20. Retiring
// through 15 or 25 instead of 20 would apply the records between them twice,
// so the unit holds with Corruption and nothing installs.
TEST_F(DBTailReaderTest, WriterFenceWithoutReaderGroupHolds) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(db_->Merge(NoWal(), "m", "x"));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "x"));
  ASSERT_OK(SealReader(15));
  ASSERT_OK(reader_->Put(NoWal(), "b", "v"));
  ASSERT_OK(SealReader(25));
  ASSERT_EQ(Status::Code::kCorruption, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ(2, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ("x", ReaderGet(0, "m"));
}

// After an incomplete pass applied fence 20, the writer DB is created again,
// which deletes the old MANIFEST. The passes that then fail early must not
// retire fence 20, whose writer Version was never installed.
TEST_F(DBTailReaderTest, EarlyReturnAfterIncompletePassDoesNotRetire) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (uint64_t fence : {20, 30}) {
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(SealWriter(fence));
  }
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(reader_->Put(NoWal(), "k20", "v"));
  ASSERT_OK(SealReader(20));
  ASSERT_EQ(Status::Code::kTryAgain, reader->TEST_CatchUp().code());

  // A writer created again at the same path: the reader cannot switch to its
  // MANIFEST (another DB ID), so every later pass returns early.
  DestroyAndReopen(WriterOptions());
  for (int i = 0; i < 2; ++i) {
    ASSERT_NOK(reader->TEST_CatchUp());
  }
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
}

// The fence 20 flush of two column families is one atomic group. When a new
// table fails to open at the end of the pass, the group is not complete, so
// the pass installs nothing and retires nothing. The next pass installs it.
TEST_F(DBTailReaderTest, IncompleteAtomicGroupHolds) {
  MakeTokenedWriter({"pikachu"});
  Options options = ReaderOptions();
  // With the check on, the open-time unique ID check marks a file that fails
  // to open as missing, so the pass would not reach the end-of-pass checks.
  options.verify_sst_unique_id_in_manifest = false;
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "k20", "v", NoWal()));
    ASSERT_OK(reader_->Put(NoWal(), reader_handles_[cf], "k20", "v"));
  }
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));

  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        *static_cast<Status*>(arg) = Status::Corruption("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = reader->TEST_CatchUp();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_NOK(s);
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ(1, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_EQ(1, ReaderCfd(1)->imm()->NumNotFlushed());

  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(1, "k20"));
}

// One column family. The pass applies fence 20, whose file was compacted
// away (a missing file, so a Version of the fence 10 state is saved), then
// the compaction that deletes it and fence 30. The end-of-pass Version skips
// its tables, which fail to open. The saved Version must not install, and
// nothing is retired; the next pass installs fence 30.
TEST_F(DBTailReaderTest, SavedVersionDoesNotInstallWhenEndOfPassFails) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  // See IncompleteAtomicGroupHolds.
  options.verify_sst_unique_id_in_manifest = false;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(SealWriter(20));
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(Put("k30", "v", NoWal()));
  ASSERT_OK(SealWriter(30));
  for (uint64_t fence : {20, 30}) {
    ASSERT_OK(reader_->Put(NoWal(), "k" + std::to_string(fence), "v"));
    ASSERT_OK(SealReader(fence));
  }

  bool end_of_pass = false;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionEditHandlerPointInTime::CheckIterationResult:BeforeBuild",
      [&](void*) { end_of_pass = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        if (end_of_pass) {
          *static_cast<Status*>(arg) = Status::Corruption("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status s = reader->TEST_CatchUp();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(end_of_pass);
  ASSERT_EQ(Status::Code::kTryAgain, s.code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));

  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  ASSERT_EQ("v", ReaderGet(0, "k20"));
  ASSERT_EQ("v", ReaderGet(0, "k30"));
}

// A MultiGet reads its sequence number S, then, before it takes any
// SuperVersion, a stream record writes both column families and the reader
// installs its fence. The read retries and sees the new values in both.
TEST_F(DBTailReaderTest, MultiGetWithSBeforeIntervalRecords) {
  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  int before_ref_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::BeforeRefSV", [&](void*) {
        if (++before_ref_count != 1) {
          return;
        }
        WriteBatch reader_batch;
        ASSERT_OK(reader_batch.Put(reader_handles_[0], "a", "new"));
        ASSERT_OK(reader_batch.Put(reader_handles_[1], "a", "new"));
        ASSERT_OK(reader_->Write(NoWal(), &reader_batch));
        WriteBatch writer_batch;
        ASSERT_OK(writer_batch.Put(handles_[0], "a", "new"));
        ASSERT_OK(writer_batch.Put(handles_[1], "a", "new"));
        ASSERT_OK(db_->Write(NoWal(), &writer_batch));
        ASSERT_OK(SealReader(20));
        ASSERT_OK(SealWriter(20));
        ASSERT_OK(reader->TEST_CatchUp());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0], reader_handles_[1]},
                        {"a", "a"}, &values);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GT(before_ref_count, 2);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("new", values[0]);
  ASSERT_EQ("new", values[1]);
}

// A column family without records in the fence interval keeps its data
// across an install that also installs a writer compaction of it.
TEST_F(DBTailReaderTest, ColumnFamilyWithoutIntervalRecords) {
  MakeTokenedWriter({"pikachu", "eevee"});
  ASSERT_OK(OpenReader(ReaderOptions(),
                       {kDefaultColumnFamilyName, "pikachu", "eevee"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  int ref_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::AfterRefSV", [&](void*) {
        if (++ref_count != 1) {
          return;
        }
        ASSERT_OK(reader_->Put(NoWal(), reader_handles_[0], "a", "new"));
        ASSERT_OK(db_->Put(NoWal(), handles_[0], "a", "new"));
        ASSERT_OK(db_->CompactRange(CompactRangeOptions(), handles_[2], nullptr,
                                    nullptr));
        ASSERT_OK(SealReader(20));
        ASSERT_OK(SealWriter(20));
        ASSERT_OK(reader->TEST_CatchUp());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> values;
  std::vector<Status> statuses =
      reader_->MultiGet(ReadOptions(), {reader_handles_[0], reader_handles_[2]},
                        {"a", "a"}, &values);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("writer", values[1]);
  ASSERT_EQ("writer", ReaderGet(2, "a"));
  ASSERT_EQ("new", ReaderGet(0, "a"));
}

// A pass applies a held merge unit and appends Version(20), and then the read
// of the old MANIFEST fails because the writer reopened and deleted it. The
// same DB mutex hold still retires the memtables of fence 20, so a later seal
// never installs Version(20) together with them: the merge operand counts
// once.
TEST_F(DBTailReaderTest, ReadErrorAfterAppendStillRetires) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Merge(NoWal(), "m", "x"));
  }
  ASSERT_OK(SealWriter(20));
  // The writer is ahead: the unit of fence 20 is held.
  ASSERT_OK(reader->TEST_CatchUp());
  Reopen(writer_options);
  ASSERT_OK(SealReader(20));
  // The held unit applies, then the read of the deleted old MANIFEST fails.
  ASSERT_EQ(Status::Code::kIOError, reader->TEST_CatchUp().code());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_OK(reader_->Put(NoWal(), "after", "v"));
  ASSERT_OK(SealReader(21));
  ASSERT_EQ("x", ReaderGet(0, "m"));
}

// A writer refit of a file that was ingested before the reader opened is not
// a bulk load, so the reader installs it.
TEST_F(DBTailReaderTest, TrivialMoveOfIngestedFileInstalls) {
  Reopen(WriterOptions());
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{11, "w11"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("z", "bulk")}, ifo));
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_EQ("bulk", ReaderGet(0, "z"));
  // The ingested file overlaps nothing, so it is at the bottom level. Move it
  // up to L1 without rewriting it (a refit: the edit deletes and adds the
  // same file number), with no fence token.
  ASSERT_EQ("1,0,0,0,0,0,1", FilesPerLevel(0));
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 1;
  const Slice z("z");
  ASSERT_OK(db_->CompactRange(cro, &z, &z));
  ASSERT_EQ("1,1", FilesPerLevel(0));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ("bulk", ReaderGet(0, "z"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// Each catch-up pass counts itself and the time it held the DB mutex.
TEST_F(DBTailReaderTest, CatchUpCountsMutexHold) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.statistics = CreateDBStatistics();
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  uint64_t passes_before = 0;
  uint64_t micros = 0;
  uint64_t max_micros = 0;
  reader->GetCatchUpStats(&passes_before, &micros, &max_micros);
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader->TEST_CatchUp());
  uint64_t passes = 0;
  reader->GetCatchUpStats(&passes, &micros, &max_micros);
  ASSERT_EQ(passes_before + 2, passes);
  ASSERT_LE(max_micros, micros);
  // The same holds go to the statistics, and a seal is timed.
  HistogramData data;
  options.statistics->histogramData(TAIL_READER_CATCH_UP_MUTEX_MICROS, &data);
  ASSERT_EQ(passes, data.count);
  ASSERT_OK(SealReader(11));
  options.statistics->histogramData(TAIL_READER_SEAL_MICROS, &data);
  ASSERT_EQ(1, data.count);
}

// A reader snapshot pins one point of the stream in every column family. It
// keeps its view across a catch-up that installs and retires the fence, and
// across a writer compaction (the links that the snapshot uses stay until the
// release). Reads, multi-key reads and iterators created later use it;
// Refresh() with it is not supported. Its release frees the pinned memtables
// and links.
TEST_F(DBTailReaderTest, SnapshotPinsOnePointAcrossCatchUp) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  CreateAndReopenWithCF({"pikachu"}, writer_options);
  for (int cf : {0, 1}) {
    ASSERT_OK(Put(cf, "b", "v10", NoWal()));
  }
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  // MultiGetEntityLazy() needs every table file open.
  options.max_open_files = -1;
  ASSERT_OK(OpenReader(options, {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (int cf : {0, 1}) {
    ASSERT_OK(db_->Put(NoWal(), handles_[cf], "b", "v20"));
    ASSERT_OK(db_->Merge(NoWal(), handles_[cf], "m", "x"));
    ASSERT_OK(reader_->Put(NoWal(), reader_handles_[cf], "b", "v20"));
    ASSERT_OK(reader_->Merge(NoWal(), reader_handles_[cf], "m", "x"));
  }
  ASSERT_OK(SealReader(20));
  const Snapshot* snapshot = reader_->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  for (int cf : {0, 1}) {
    ASSERT_OK(reader_->Put(NoWal(), reader_handles_[cf], "b", "v30"));
  }
  // The catch-up installs fence 20 and drops the reader memtables of it;
  // then a writer compaction installs and the old links can go.
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(reader->TEST_CatchUp());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  for (int cf : {0, 1}) {
    ASSERT_OK(db_->CompactRange(cro, handles_[cf], nullptr, nullptr));
  }
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  // Fence 30: the writer copy of the newer value is installed too. Its
  // writer sequence number is below the snapshot's, so only the pinned view
  // keeps it out.
  for (int cf : {0, 1}) {
    ASSERT_OK(db_->Put(NoWal(), handles_[cf], "b", "v30"));
  }
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);

  ReadOptions at_snapshot;
  at_snapshot.snapshot = snapshot;
  for (int cf : {0, 1}) {
    std::string value;
    ASSERT_OK(reader_->Get(at_snapshot, reader_handles_[cf], "b", &value));
    ASSERT_EQ("v20", value);
    ASSERT_OK(reader_->Get(at_snapshot, reader_handles_[cf], "m", &value));
    ASSERT_EQ("x", value);
    ASSERT_EQ("v30", ReaderGet(cf, "b"));
  }
  // An iterator created now with the snapshot sees the snapshot state.
  {
    std::unique_ptr<Iterator> it(
        reader_->NewIterator(at_snapshot, reader_handles_[1]));
    it->Seek("b");
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ("v20", it->value().ToString());
    // A refresh to the snapshot is not supported, also for an iterator
    // created without it.
    ASSERT_EQ(Status::Code::kNotSupported, it->Refresh(snapshot).code());
    std::unique_ptr<Iterator> plain(
        reader_->NewIterator(ReadOptions(), reader_handles_[1]));
    ASSERT_EQ(Status::Code::kNotSupported, plain->Refresh(snapshot).code());
    std::vector<Iterator*> raw_iterators;
    ASSERT_OK(
        reader_->NewIterators(at_snapshot, reader_handles_, &raw_iterators));
    std::vector<std::unique_ptr<Iterator>> iterators(raw_iterators.begin(),
                                                     raw_iterators.end());
    for (const std::unique_ptr<Iterator>& cf_it : iterators) {
      cf_it->Seek("b");
      ASSERT_TRUE(cf_it->Valid());
      ASSERT_EQ("v20", cf_it->value().ToString());
    }
  }
  // This block reads column family 1 at the snapshot with MultiGet() and with
  // MultiGetEntity() for one column family. MultiGet() goes through the multi
  // column family MultiGetCommon(), and MultiGetEntity() goes through
  // MultiGetWithCallbackImpl(). Before each call, a plain Get() of column
  // family 1 on this thread (in the Get() loop after at_snapshot is set, and
  // between the two calls) leaves the current SuperVersion in this thread's
  // cache slot for column family 1. If the pinned SuperVersion took the
  // thread-local return path, ReturnThreadLocalSuperVersion() would fail its
  // assert in a debug build. A SuperVersion install of column family 1 sets the
  // slot to kSVObsolete, which that assert accepts, so no such install may run
  // between that Get() and the call.
  {
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(at_snapshot, {reader_handles_[1]}, {"b"}, &values);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ("v20", values[0]);
    ASSERT_EQ("v30", ReaderGet(1, "b"));
    {
      // MultiGetEntity() for one column family reads through
      // MultiGetWithCallbackImpl(). The plain read above left the current
      // SuperVersion in this thread's cache slot.
      Slice key("b");
      PinnableWideColumns columns;
      Status s;
      reader_->MultiGetEntity(at_snapshot, reader_handles_[1], 1, &key,
                              &columns, &s);
      ASSERT_OK(s);
      ASSERT_EQ("v20", columns.columns().front().value().ToString());
      ASSERT_EQ("v30", ReaderGet(1, "b"));
    }
    values.clear();
    statuses =
        reader_->MultiGet(ReadOptions(), {reader_handles_[1]}, {"b"}, &values);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ("v30", values[0]);
  }
  {
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(at_snapshot, {reader_handles_[0], reader_handles_[1]},
                          {"b", "m"}, &values);
    ASSERT_OK(statuses[0]);
    ASSERT_OK(statuses[1]);
    ASSERT_EQ("v20", values[0]);
    ASSERT_EQ("x", values[1]);
    ColumnFamilyHandle* cfs[2] = {reader_handles_[0], reader_handles_[1]};
    Slice keys[2] = {"b", "b"};
    PinnableWideColumns columns[2];
    Status batched[2];
    reader_->MultiGetEntity(at_snapshot, 2, cfs, keys, columns, batched);
    for (int i = 0; i < 2; ++i) {
      ASSERT_OK(batched[i]);
      ASSERT_EQ("v20", columns[i].columns().front().value().ToString());
    }
    // The next calls read at the snapshot with the attribute group forms of
    // MultiGetEntity() and GetEntity().
    PinnableAttributeGroups groups;
    groups.emplace_back(reader_handles_[1]);
    Slice key("b");
    reader_->MultiGetEntity(at_snapshot, 1, &key, &groups);
    ASSERT_OK(groups[0].status());
    ASSERT_EQ("v20", groups[0].columns().front().value().ToString());
    PinnableAttributeGroups entity_groups;
    entity_groups.emplace_back(reader_handles_[1]);
    ASSERT_OK(reader_->GetEntity(at_snapshot, key, &entity_groups));
    ASSERT_OK(entity_groups[0].status());
    ASSERT_EQ("v20", entity_groups[0].columns().front().value().ToString());
  }
  {
    // The lazy batched read uses the pinned view.
    Slice key("b");
    Status s;
    LazyWideColumnsBatch batch;
    reader_->MultiGetEntityLazy(at_snapshot, reader_handles_[1], 1, &key,
                                &batch, &s);
    ASSERT_OK(s);
    ASSERT_EQ(1, batch.size());
    PinnableSlice value;
    ASSERT_OK(batch[0].ResolveColumn(batch[0][0], &value));
    ASSERT_EQ("v20", value.ToString());
  }
  {
    // A snapshot that this reader did not create is rejected.
    const Snapshot* writer_snapshot = db_->GetSnapshot();
    ReadOptions foreign;
    foreign.snapshot = writer_snapshot;
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(foreign, {reader_handles_[1]}, {"b"}, &values);
    db_->ReleaseSnapshot(writer_snapshot);
    ASSERT_EQ(Status::Code::kNotSupported, statuses[0].code());
  }

  // The release frees the retired memtables that only the snapshot pinned,
  // and the next pass deletes the links of the compacted files.
  std::vector<std::string> files_before;
  ASSERT_OK(env_->GetChildren(reader_name_, &files_before));
  // Both column families: the single column family reads above read column
  // family 1, so a leaked reference to its pinned SuperVersion shows here.
  size_t imm_bytes_before[2];
  for (int cf : {0, 1}) {
    imm_bytes_before[cf] = ReaderCfd(cf)->imm()->ApproximateMemoryUsage();
  }
  reader_->ReleaseSnapshot(snapshot);
  // The release queues the last references; the reclaimer thread cleans them
  // up (see DBImplSecondary::EnableSuperVersionCleanupDeferral()).
  reader->TEST_WaitForSuperVersionCleanups();
  for (int cf : {0, 1}) {
    ASSERT_LT(ReaderCfd(cf)->imm()->ApproximateMemoryUsage(),
              imm_bytes_before[cf]);
  }
  ASSERT_OK(reader->TEST_CatchUp());
  std::vector<std::string> files_after;
  ASSERT_OK(env_->GetChildren(reader_name_, &files_after));
  auto count_sst = [](const std::vector<std::string>& files) {
    return std::count_if(files.begin(), files.end(), [](const std::string& f) {
      return f.size() > 4 && f.substr(f.size() - 4) == ".sst";
    });
  };
  ASSERT_LT(count_sst(files_after), count_sst(files_before));
}

namespace {
// Forwards to a skip list, but reports that it does not support snapshots. It
// stands in for a custom memtable without snapshot support.
class NoSnapshotMemTableRep : public MemTableRep {
 public:
  NoSnapshotMemTableRep(Allocator* allocator, MemTableRep* rep)
      : MemTableRep(allocator), rep_(rep) {}
  KeyHandle Allocate(const size_t len, char** buf) override {
    return rep_->Allocate(len, buf);
  }
  void Insert(KeyHandle handle) override { rep_->Insert(handle); }
  bool Contains(const char* key) const override { return rep_->Contains(key); }
  void Get(const LookupKey& k, void* callback_args,
           bool (*callback_func)(void* arg, const char* entry)) override {
    rep_->Get(k, callback_args, callback_func);
  }
  size_t ApproximateMemoryUsage() override {
    return rep_->ApproximateMemoryUsage();
  }
  Iterator* GetIterator(Arena* arena) override {
    return rep_->GetIterator(arena);
  }
  bool IsSnapshotSupported() const override { return false; }

 private:
  std::unique_ptr<MemTableRep> rep_;
};

class NoSnapshotMemTableRepFactory : public MemTableRepFactory {
 public:
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger) override {
    return new NoSnapshotMemTableRep(
        allocator, skip_list_factory_.CreateMemTableRep(cmp, allocator,
                                                        transform, logger));
  }
  const char* Name() const override { return "NoSnapshotMemTableRepFactory"; }

 private:
  SkipListFactory skip_list_factory_;
};
}  // namespace

// As on other DBs, GetSnapshot() returns nullptr when a memtable does not
// support snapshots. Reads without a snapshot still work.
TEST_F(DBTailReaderTest, NoSnapshotWithoutMemtableSupport) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.memtable_factory = std::make_shared<NoSnapshotMemTableRepFactory>();
  // The factory does not support concurrent inserts.
  options.allow_concurrent_memtable_write = false;
  ASSERT_OK(OpenReader(options));
  ASSERT_OK(reader_->Put(NoWal(), "r", "reader"));
  ASSERT_EQ(nullptr, reader_->GetSnapshot());
  ASSERT_EQ("reader", ReaderGet(0, "r"));
  ASSERT_EQ("writer", ReaderGet(0, "a"));
}

// Close() returns Aborted while a reader snapshot is unreleased, and the
// reader stays usable; after the release, Close() succeeds. An iterator
// created with the snapshot keeps its view after the release.
TEST_F(DBTailReaderTest, CloseWithLiveSnapshot) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_OK(reader_->Put(NoWal(), "a", "reader"));
  const Snapshot* snapshot = reader_->GetSnapshot();
  ASSERT_OK(reader_->Put(NoWal(), "a", "newer"));
  ASSERT_EQ(Status::Code::kAborted, reader_->Close().code());
  ReadOptions at_snapshot;
  at_snapshot.snapshot = snapshot;
  std::string value;
  ASSERT_OK(reader_->Get(at_snapshot, "a", &value));
  ASSERT_EQ("reader", value);
  std::unique_ptr<Iterator> it(reader_->NewIterator(at_snapshot));
  reader_->ReleaseSnapshot(snapshot);
  it->Seek("a");
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("reader", it->value().ToString());
  it.reset();
  // Column family handles go before a successful Close().
  for (ColumnFamilyHandle* h : reader_handles_) {
    ASSERT_OK(reader_->DestroyColumnFamilyHandle(h));
  }
  reader_handles_.clear();
  ASSERT_OK(reader_->Close());
}

// A reader destroyed without Close() while a snapshot is left releases it, so
// no column family reference outlives the column families.
TEST_F(DBTailReaderTest, DestroyWithLiveSnapshot) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_OK(reader_->Put(NoWal(), "a", "reader"));
  ASSERT_NE(nullptr, reader_->GetSnapshot());
  CloseReader();
}

// A reader snapshot and a plain iterator taken before an install keep reading
// the merge operands of the memtables that the install retires. The writer then
// installs fence 30 with the later operand at a writer sequence number below
// the snapshot's, so only the pinned view still returns "x,y".
TEST_F(DBTailReaderTest, SnapshotAndIteratorKeepMergeOperandsAcrossInstall) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  ASSERT_OK(Put("a", "writer", NoWal()));
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  for (DB* db : {db_.get(), reader_.get()}) {
    ASSERT_OK(db->Merge(NoWal(), "m", "x"));
    ASSERT_OK(db->Merge(NoWal(), "m", "y"));
  }
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  const Snapshot* snapshot = reader_->GetSnapshot();
  std::unique_ptr<Iterator> iter(reader_->NewIterator(ReadOptions()));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "z"));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  ASSERT_OK(db_->Merge(NoWal(), "m", "z"));
  ASSERT_OK(SealWriter(30));
  ASSERT_OK(SealReader(30));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());

  ReadOptions at_snapshot;
  at_snapshot.snapshot = snapshot;
  std::string value;
  ASSERT_OK(reader_->Get(at_snapshot, "m", &value));
  ASSERT_EQ("x,y", value);
  iter->Seek("m");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("x,y", iter->value().ToString());
  ASSERT_EQ("x,y,z", ReaderGet(0, "m"));
  reader_->ReleaseSnapshot(snapshot);
  iter.reset();
  ASSERT_EQ("x,y,z", ReaderGet(0, "m"));
}

// GetSnapshot() reads its sequence number inside its tail_pub_mu_ hold, right
// after the GetSnapshot:Locked sync point. This test writes "k1" at that sync
// point, so the write finishes inside the hold and before the sequence read,
// and the snapshot sees it. The seal, the bulk seal and the bulk install that
// the other thread starts there wait for the hold, so the snapshot sees none
// of them. The writer's fence 20 file does not have "k1", so the install
// drops it from the current view: a snapshot that saw the bulk data would
// miss it.
TEST_F(DBTailReaderTest, SnapshotSequenceIncludesFinishedWrite) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  ASSERT_OK(Put("w", "writer", NoWal()));
  ASSERT_OK(SealWriter(20));
  IngestExternalFileOptions ifo;
  ifo.fence_token = FenceToken{21, "w21"};
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk", "v")}, ifo));

  std::mutex mu;
  std::condition_variable cv;
  bool other_at_window = false;
  bool other_done = false;
  bool started = false;
  bool window_wait_timed_out = false;
  port::Thread other;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PublishTailSuperVersions:BeforeWindow", [&](void*) {
        std::lock_guard<std::mutex> lock(mu);
        other_at_window = true;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplTailReader::GetSnapshot:Locked", [&](void*) {
        {
          std::lock_guard<std::mutex> lock(mu);
          if (started) {
            return;
          }
          started = true;
        }
        other = port::Thread([&] {
          EXPECT_OK(reader_->Put(NoWal(), "k1", "reader"));
          EXPECT_OK(SealReader(20));
          EXPECT_OK(BulkSealReader(21));
          EXPECT_OK(reader->TEST_CatchUp());
          std::lock_guard<std::mutex> lock(mu);
          other_done = true;
          cv.notify_all();
        });
        // The other thread stops at its first publish window, which waits
        // for this snapshot, or it finishes. The wait is bounded: this
        // callback holds tail_pub_mu_, so if the window's sync point is never
        // reached, the other thread blocks on it, and an unbounded wait would
        // deadlock. A timeout returns, which lets the other thread go on, and
        // fails the test below.
        std::unique_lock<std::mutex> lock(mu);
        window_wait_timed_out = !WaitUpTo300s(
            cv, lock, [&] { return other_at_window || other_done; });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Snapshot* snapshot = reader_->GetSnapshot();
  other.join();
  ASSERT_FALSE(window_wait_timed_out);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ReadOptions at_snapshot;
  at_snapshot.snapshot = snapshot;
  std::string k1;
  std::string bulk;
  const Status k1_status = reader_->Get(at_snapshot, "k1", &k1);
  const Status bulk_status = reader_->Get(at_snapshot, "bulk", &bulk);
  ASSERT_TRUE(k1_status.ok() || k1_status.IsNotFound());
  ASSERT_TRUE(bulk_status.ok() || bulk_status.IsNotFound());
  if (bulk_status.ok()) {
    ASSERT_OK(k1_status);
  }
  // The other thread writes k1 before the snapshot reads its sequence number.
  ASSERT_OK(k1_status);
  ASSERT_EQ("reader", k1);
  ASSERT_TRUE(bulk_status.IsNotFound());
  reader_->ReleaseSnapshot(snapshot);
  ASSERT_EQ("v", ReaderGet(0, "bulk"));
  // The install dropped the reader-only key, so a view after the install has
  // the bulk data and not k1.
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "k1"));
}

// Writer flushes without a token in the interval (10, 20] form a run with the
// tokened unit of 20. The reader holds the run while the writer is ahead, and
// installs it once, at 20, in the first pass after the reader sealed 20. A
// Merge in the interval reads once.
TEST_F(DBTailReaderTest, RunOfFlushesWithoutTokenInstallsOnce) {
  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(writer_options);
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  ASSERT_OK(Put("m", "a", NoWal()));
  ASSERT_OK(SealWriter(10));
  ASSERT_OK(OpenReader(options));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());

  // Interval (10, 20] on both DBs: a Put and a Merge, with a writer flush
  // between them and one after them.
  ASSERT_OK(Put("x", "1", NoWal()));
  ASSERT_OK(reader_->Put(NoWal(), "x", "1"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(reader_->Merge(NoWal(), "m", "b"));
  ASSERT_OK(Flush());
  // The reader reads the two flushes and holds them: no token yet.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  // Token 20 is written alone. The reader has not sealed 20 yet, so it holds.
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  // The reader seals 20 and installs the run in one pass.
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("a,b", ReaderGet(0, "m"));
  ASSERT_EQ("1", ReaderGet(0, "x"));
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
}

// A writer compaction can delete the files of a run before the run's token
// is written. The reader read those units already, holds the whole run, and
// installs the compaction output at the token.
TEST_F(DBTailReaderTest, RunWithCompactionBeforeToken) {
  MakeTokenedWriter();
  ASSERT_OK(OpenReader(ReaderOptions()));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  for (const char* key : {"c", "d"}) {
    ASSERT_OK(Put(key, "v", NoWal()));
    ASSERT_OK(reader_->Put(NoWal(), key, "v"));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(reader->TEST_CatchUp());
  // The compaction deletes the two flushed files (and the open-time file),
  // and the writer purges them.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(SealReader(20));
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ(0, ReaderCfd(0)->imm()->NumNotFlushed());
  for (const char* key : {"a", "b", "c", "d"}) {
    ASSERT_EQ(key[0] < 'c' ? "writer" : "v", ReaderGet(0, key));
  }
}

// A retire frees memory, which ends a budget write stop.
TEST_F(DBTailReaderTest, RetireEndsBudgetStop) {
  MakeTokenedWriter();
  Options options = ReaderOptions();
  options.write_buffer_size = 64 << 10;
  options.tail_reader_memtable_budget_bytes = 512 << 10;
  ASSERT_OK(OpenReader(options));
  static_cast_with_check<DBImplTailReader>(reader_.get())
      ->TEST_StopCatchUpThread();
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  const std::string value(4 << 10, 'v');
  Status s;
  int written = 0;
  for (; written < 1000 && s.ok(); ++written) {
    const std::string key = "k" + std::to_string(written);
    s = reader_->Put(no_slowdown, key, value);
    if (s.ok()) {
      ASSERT_OK(db_->Put(NoWal(), key, value));
    }
  }
  ASSERT_EQ(Status::Code::kIncomplete, s.code());
  ASSERT_OK(SealReader(20));
  ASSERT_OK(SealWriter(20));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->Put(no_slowdown, "after", "v"));
  ASSERT_EQ(value, ReaderGet(0, "k0"));
}

// Returns a seed from the clock, above the fixed seeds; SCOPED_TRACE prints
// it, so a failure can be rerun with it. DBTailReaderRandomTest and
// DBTailReaderConcurrentReadTest below both use it.
static int TimeBasedSeed() {
  return static_cast<int>(
             std::chrono::system_clock::now().time_since_epoch().count() %
             1000000) +
         1000;
}

// Randomized catch-up test. Background: the catch-up must install writer state
// only when the result shows exactly the stream position of the reader: no
// record lost and no merge operand applied twice. The unit tests above check
// one hold or fault each; this test mixes them in random order.
//
// The stream is a list of steps. Each step is a few records (Put, Merge or
// Delete over 8 keys in 2 column families) that end with a seal at the step's
// fence, or a bulk load (one ingested key at a fence that follows the seal or
// the bulk load of the step before, see SealAtFenceOptions::wait_for_install).
// The writer and the reader apply the same steps in the same order, each at its
// own pace. A model holds the expected value of every key after each step.
//
// Positions: a position is the number of steps that one side (the writer or the
// reader) has applied. Steps have 0-based indexes. Position 0 is the start
// state at fence 10, and position p > 0 is the state after step p - 1, at the
// fence of that step. A position counts steps; it is not a fence ordinal, so it
// is not the "reader position" of DBImplTailReader (the newest fence that the
// reader has sealed). reader_fence() maps the reader's position to that fence.
//
// Random actions: advance the writer or the reader by one step (a writer step
// can include a flush without a token or a writer reopen inside the step,
// before its seal), run a catch-up pass (sometimes with a failed table open, a
// failed read of the writer's CURRENT file, or, while a bulk fence waits for
// its install, inside a MultiGet), compact the writer, reopen the writer (a
// MANIFEST switch), make the writer roll its MANIFEST, or reopen the reader. A
// reader write that a write stop holds gets a few catch-up passes, then the
// reader is reopened, as an application would. A random action can also check
// the reads. Variants per seed: a writer that compacts after every flush, a
// finite table cache, and the reader's immutable memtable cap.
//
// Checked after every catch-up pass and reopen: every key reads the model value
// at the reader's position (Get and MultiGet across both column families), the
// installed fence is at or below the reader's fence, and it never goes down
// within one reader session. When a reader write gets Incomplete (a write
// stop), the test runs a catch-up pass, up to 3 times. If after such a pass the
// installed fence is the reader's fence, the write stop (a bulk-seal stop, and
// in a few seeds a memtable cap stop) must be over: the write right after that
// pass must not get Incomplete. At the end both sides reach the last step, and
// the reader must hold the last fence (see the final phase for why).
//
// Then both sides apply one more record step, which one catch-up pass must
// install (the progress check), and the reader has no immutable memtables left.
// In the seeds without a table cache limit, a pass with a failed table open
// runs just before it and must install nothing. This also proves that the test
// can inject that fault.
//
// The seeds 1 to 32 are fixed, so that CI runs the same streams, and one more
// seed per run comes from the clock (TimeBasedSeed()). To run more seeds,
// change the range of INSTANTIATE_TEST_CASE_P below.

class DBTailReaderRandomTest : public DBTailReaderTest,
                               public testing::WithParamInterface<int> {
 protected:
  struct Op {
    int cf;
    int type;  // 0: Put, 1: Merge, 2: Delete (see Apply())
    std::string key;
    std::string value;
  };
  struct Step {
    uint64_t fence;
    bool bulk;
    std::vector<Op> ops;
  };
  // The value of each key in each column family; a missing key is absent.
  using State = std::map<std::pair<int, std::string>, std::string>;

  // Fails reads of the writer's CURRENT file while `fail_current` is set, so
  // that a catch-up pass returns early, before it reads any MANIFEST record.
  class FailCurrentFS : public FileSystemWrapper {
   public:
    explicit FailCurrentFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}
    static const char* kClassName() { return "FailCurrentFS"; }
    const char* Name() const override { return kClassName(); }
    IOStatus NewSequentialFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSSequentialFile>* result,
                               IODebugContext* dbg) override {
      if (fail_current.load() && fname.size() >= 8 &&
          fname.compare(fname.size() - 8, 8, "/CURRENT") == 0) {
        return IOStatus::IOError("injected CURRENT read error");
      }
      return target()->NewSequentialFile(fname, opts, result, dbg);
    }
    std::atomic<bool> fail_current{false};
  };

  // 8 keys make the steps overwrite and merge the same keys often, and 24 steps
  // leave room for several bulk loads, reopens and MANIFEST switches in one
  // seed, while a seed stays far below the 60-second test limit (coverage
  // choices).
  static constexpr int kKeys = 8;
  static constexpr int kSteps = 24;

  // Applies `op` to `state`. Op::type codes: 0 Put, 1 Merge, 2 Delete.
  static void Apply(const Op& op, State* state) {
    const auto k = std::make_pair(op.cf, op.key);
    if (op.type == 0) {
      (*state)[k] = op.value;
    } else if (op.type == 1) {
      auto it = state->find(k);
      if (it == state->end()) {
        (*state)[k] = op.value;
      } else {
        it->second += "," + op.value;
      }
    } else {
      state->erase(k);
    }
  }

  // Writes `op` to `db` through the column family handle `cf`. Op::type
  // codes: 0 Put, 1 Merge, 2 Delete.
  static Status WriteOp(DB* db, const WriteOptions& wo, ColumnFamilyHandle* cf,
                        const Op& op) {
    if (op.type == 0) {
      return db->Put(wo, cf, op.key, op.value);
    } else if (op.type == 1) {
      return db->Merge(wo, cf, op.key, op.value);
    }
    return db->Delete(wo, cf, op.key);
  }

  // The value of `key` in column family `cf` of `state`, or "NOT_FOUND".
  static std::string ValueIn(const State& state, int cf,
                             const std::string& key) {
    auto it = state.find(std::make_pair(cf, key));
    return it == state.end() ? "NOT_FOUND" : it->second;
  }

  // Checks every key of both column families against `expected`.
  void CheckReads(const State& expected) {
    std::vector<ColumnFamilyHandle*> cfs;
    std::vector<Slice> keys;
    std::vector<std::string> key_strings;
    key_strings.reserve(2 * kKeys + 4);
    for (int cf : {0, 1}) {
      for (int i = 0; i < kKeys + 2; ++i) {
        key_strings.push_back(i < kKeys ? "k" + std::to_string(i)
                                        : (i == kKeys ? "a" : "b"));
        cfs.push_back(reader_handles_[cf]);
      }
    }
    for (const std::string& k : key_strings) {
      keys.emplace_back(k);
    }
    std::vector<std::string> values;
    std::vector<Status> statuses =
        reader_->MultiGet(ReadOptions(), cfs, keys, &values);
    for (size_t i = 0; i < keys.size(); ++i) {
      const int cf = i < static_cast<size_t>(kKeys + 2) ? 0 : 1;
      SCOPED_TRACE("cf " + std::to_string(cf) + " key " + key_strings[i]);
      const std::string want = ValueIn(expected, cf, key_strings[i]);
      ASSERT_EQ(want, ReaderGet(cf, key_strings[i]));
      if (statuses[i].IsNotFound()) {
        ASSERT_EQ("NOT_FOUND", want);
      } else {
        ASSERT_OK(statuses[i]);
        ASSERT_EQ(want, values[i]);
      }
    }
  }
};

TEST_P(DBTailReaderRandomTest, CatchUpKeepsStreamPosition) {
  const int seed = GetParam();
  SCOPED_TRACE("seed " + std::to_string(seed));
  Random rnd(seed);

  // The stream and the model state at each position: states[p] is the state
  // after p steps (state 0 is fence 10).
  std::vector<Step> steps;
  std::vector<State> states(1);
  for (int cf : {0, 1}) {
    states[0][std::make_pair(cf, std::string("a"))] = "writer";
    states[0][std::make_pair(cf, std::string("b"))] = "writer";
  }
  uint64_t fence = 10;
  for (int i = 0; i < kSteps; ++i) {
    Step step;
    // A bulk load follows the seal of a record step or another bulk load. A
    // step after the first is a bulk step with a chance of 1 in 6, so most
    // seeds have a few bulk loads, some of them two in a row, and most steps
    // carry records (a test-coverage choice, not measured). Step 0 is a record
    // step only so that every seed starts the same way; the unit test
    // FirstSealAfterOpenCanBeABulkSeal covers a bulk seal right after the open.
    step.bulk = i > 0 && rnd.OneIn(6);
    // The gaps of 5 and 10 are arbitrary (any growing fences work). The gap to
    // the fence before shows the kind of a step: 5 before a bulk fence, 10
    // before a record fence.
    fence += step.bulk ? 5 : 10;
    step.fence = fence;
    if (step.bulk) {
      // One bulk load ingests the same key into both column families.
      const std::string key = "k" + std::to_string(rnd.Uniform(kKeys));
      for (int cf : {0, 1}) {
        step.ops.push_back(Op{
            cf, 0, key, "bulk" + std::to_string(i) + "_" + std::to_string(cf)});
      }
    } else {
      const int n = 1 + static_cast<int>(rnd.Uniform(4));
      for (int j = 0; j < n; ++j) {
        step.ops.push_back(Op{
            static_cast<int>(rnd.Uniform(2)), static_cast<int>(rnd.Uniform(3)),
            "k" + std::to_string(rnd.Uniform(kKeys)),
            "v" + std::to_string(i) + "_" + std::to_string(j)});
      }
    }
    State next = states.back();
    for (const Op& op : step.ops) {
      Apply(op, &next);
    }
    steps.push_back(step);
    states.push_back(next);
  }
  // The position whose fence is `f`, or -1 if no step has that fence.
  auto pos_of_fence = [&](uint64_t f) -> int {
    if (f == 10) {
      return 0;
    }
    for (int i = 0; i < kSteps; ++i) {
      if (steps[i].fence == f) {
        return i + 1;
      }
    }
    return -1;
  };

  Options writer_options = WriterOptions();
  writer_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  // Lag variant: a writer that compacts after every flush deletes the files
  // of a fence soon, often before a lagging reader reaches it.
  writer_options.level0_file_num_compaction_trigger = rnd.OneIn(2) ? 1 : 4;
  CreateAndReopenWithCF({"pikachu"}, writer_options);
  for (int cf : {0, 1}) {
    ASSERT_OK(db_->Put(NoWal(), handles_[cf], "a", "writer"));
    ASSERT_OK(db_->Put(NoWal(), handles_[cf], "b", "writer"));
  }
  ASSERT_OK(SealWriter(10));
  Options options = ReaderOptions();
  options.merge_operator = writer_options.merge_operator;
  auto fail_current_fs = std::make_shared<FailCurrentFS>(env_->GetFileSystem());
  std::unique_ptr<Env> reader_env = NewCompositeEnv(fail_current_fs);
  options.env = reader_env.get();
  // The reader uses `reader_env`, so close it before the env goes away.
  Defer close_reader([this]() { CloseReader(); });
  // A cap of 4 to 11 immutable memtables: small enough that some seeds hit the
  // write stop within the steps of a seed, large enough that most do not (an
  // estimate).
  options.tail_reader_max_immutable_memtables = 4 + rnd.Uniform(8);
  // A finite table cache opens only a few files per build, and reads open the
  // others again. 20 is the smallest value: the open raises smaller ones to 20.
  options.max_open_files = rnd.OneIn(2) ? -1 : 20;
  const std::vector<std::string> cf_names = {kDefaultColumnFamilyName,
                                             "pikachu"};
  DBImplTailReader* reader = nullptr;
  // The positions of the reader and the writer: the number of steps each has
  // applied (see "Positions" in the overview).
  int reader_pos = 0;
  int writer_pos = 0;
  // The reader's installed fence, as GetLatestFence() returns it.
  uint64_t installed_fence = 10;
  // The position whose state the reads must show. This is the reader position,
  // except after bulk seals that the catch-up has not installed yet: their bulk
  // keys are not visible until the install, so the reads show the state before
  // the oldest such bulk step (writes stop until the install). Record steps
  // above the installed fence are visible from the reader's own memtables.
  auto visible_pos = [&]() {
    int p = reader_pos;
    while (p > 0 && steps[p - 1].bulk && installed_fence < steps[p - 1].fence) {
      --p;
    }
    return p;
  };
  auto expected = [&]() -> const State& { return states[visible_pos()]; };
  // Whether a writer open now would be a fence step, so that the next step may
  // be a bulk load right after the open. A writer open is a fence step only
  // when its MANIFEST still holds the edit with the newest token and no data
  // after it (see IngestExternalFileOptions::fence_token). The writer reopen
  // action and the MANIFEST roll action below rely on this rule:
  // - Each writer step writes such an edit (a seal or an ingestion), so
  //   advance_writer() sets this to true.
  // - A writer reopen starts a new MANIFEST whose full state only restates the
  //   token, so it sets this to false.
  // - The MANIFEST roll action applies one writer step with the roll setting
  //   on, and restores the MANIFEST limits right after that step. The
  //   compactions that the step starts finish before the step returns, and one
  //   of them can start a new MANIFEST after the step's edit. So the roll
  //   action sets this to false after the step.
  bool writer_open_is_fence_step = true;
  auto advance_writer = [&]() {
    const Step& step = steps[writer_pos];
    if (step.bulk) {
      ASSERT_NO_FATAL_FAILURE(IngestTwoCfBulkLoad(
          {step.ops[0].key, step.ops[1].key},
          {step.ops[0].value, step.ops[1].value}, step.fence, "w",
          "_s" + std::to_string(seed) + "_" + std::to_string(writer_pos)));
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    } else {
      // A flush without a token, or a writer reopen (whose shutdown flush
      // persists the records so far without a token), inside the step, before
      // its seal. One step in three draws a flush and one in twelve a reopen,
      // so most steps still end with records in memtables (a coverage choice).
      // A flush drawn at record index 0 (before the step's first record) finds
      // the writer memtables empty, so it writes nothing.
      const size_t n = step.ops.size();
      const size_t flush_at =
          rnd.OneIn(3) ? rnd.Uniform(static_cast<int>(n) + 1) : n + 1;
      const size_t reopen_at =
          rnd.OneIn(12) ? rnd.Uniform(static_cast<int>(n) + 1) : n + 1;
      for (size_t j = 0; j <= n; ++j) {
        if (j == flush_at) {
          ASSERT_OK(db_->Flush(FlushOptions()));
          // A compaction that the flush starts must commit before the seal,
          // so that a seed replays the same MANIFEST order.
          ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
        }
        if (j == reopen_at) {
          // The shutdown flush of the reopen must start no compaction: whether
          // such a compaction commits before the close depends on thread
          // timing, and a seed must replay the same MANIFEST order. The
          // reopen with writer_options turns compactions on again.
          for (int cf : {0, 1}) {
            ASSERT_OK(db_->SetOptions(handles_[cf],
                                      {{"disable_auto_compactions", "true"}}));
          }
          ASSERT_NO_FATAL_FAILURE(
              ReopenWithColumnFamilies(cf_names, writer_options));
          ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
        }
        if (j == n) {
          break;
        }
        const Op& op = step.ops[j];
        ASSERT_OK(WriteOp(db_.get(), NoWal(), handles_[op.cf], op));
      }
      ASSERT_OK(SealWriter(step.fence));
    }
    writer_open_is_fence_step = true;
    ++writer_pos;
  };

  auto open_reader = [&]() {
    // After a writer reopen or MANIFEST roll, a new reader gets TryAgain
    // until the writer writes a tokened record (a seal or a fence-step
    // ingestion) in its new MANIFEST, so the retry advances the writer by one
    // step. One retry is enough: a writer reopen or roll is followed by
    // at least one more step (see the guards in the action loop).
    Status open_s = OpenReader(options, cf_names);
    for (int attempt = 0; open_s.IsTryAgain() && attempt < 1; ++attempt) {
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
      if (writer_pos < kSteps) {
        ASSERT_NO_FATAL_FAILURE(advance_writer());
      }
      open_s = OpenReader(options, cf_names);
    }
    ASSERT_OK(open_s);
    reader = static_cast_with_check<DBImplTailReader>(reader_.get());
    reader->TEST_StopCatchUpThread();
    FenceToken token;
    ASSERT_OK(reader_->GetLatestFence(&token));
    reader_pos = pos_of_fence(token.ordinal);
    ASSERT_GE(reader_pos, 0);
    // The open lands at the writer's newest fence.
    ASSERT_EQ(writer_pos == 0 ? uint64_t{10} : steps[writer_pos - 1].fence,
              token.ordinal);
    installed_fence = token.ordinal;
    CheckReads(expected());
  };
  // The fence of the reader's position: the newest fence that it has sealed.
  auto reader_fence = [&]() {
    return reader_pos == 0 ? 10 : steps[reader_pos - 1].fence;
  };
  // Counts the injected table-open faults of fault-1 passes (see `fault` at
  // catch_up below, and the progress check at the end of the test).
  std::atomic<int> fault1_hits{0};
  // Runs one fault-1 pass and returns its status.
  auto fault1_pass = [&]() {
    // Only the table opens of this pass fail, not those of writer jobs.
    const std::thread::id pass_thread = std::this_thread::get_id();
    SyncPoint::GetInstance()->SetCallBack(
        "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable",
        [pass_thread, &fault1_hits](void* arg) {
          if (std::this_thread::get_id() == pass_thread) {
            fault1_hits.fetch_add(1, std::memory_order_relaxed);
            *static_cast<Status*>(arg) = Status::Corruption("injected");
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    Status pass_s = reader->TEST_CatchUp();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    return pass_s;
  };
  // One catch-up pass. `fault`: 0 none; 1 a failed table open in the pass; 2 a
  // failed read of CURRENT, so the pass returns before it reads the MANIFEST
  // (after an incomplete pass, such a pass must not retire). While a bulk fence
  // waits for its install, a pass without a fault sometimes runs inside a
  // MultiGet of both column families, between its two SuperVersion references;
  // the MultiGet must return the bulk key from one stream point (the state
  // before the waiting bulk loads, or the state at one of them). A pass without
  // an injected CURRENT fault returns OK, TryAgain or IOError (a lost MANIFEST
  // tail); any other code (a gate hold, or an error from applying a MANIFEST
  // record) is one that a valid stream never causes.
  auto catch_up = [&](int fault) {
    const int pending_from = visible_pos();
    const bool bulk_pending = pending_from < reader_pos;
    Status s;
    if (fault == 1) {
      s = fault1_pass();
      // Allowed: OK, TryAgain when the injected fault (or a missing file)
      // leaves the pass incomplete, and IOError from a lost MANIFEST tail.
      ASSERT_TRUE(s.ok() || s.IsTryAgain() || s.IsIOError()) << s.ToString();
    } else if (fault == 2) {
      fail_current_fs->fail_current.store(true);
      s = reader->TEST_CatchUp();
      fail_current_fs->fail_current.store(false);
      ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
    } else if (bulk_pending && rnd.OneIn(2)) {
      const Op& op0 = steps[reader_pos - 1].ops[0];
      int refs = 0;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::MultiCFSnapshot::AfterRefSV", [&](void*) {
            if (++refs == 1) {
              s = reader->TEST_CatchUp();
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      std::vector<std::string> values;
      std::vector<Status> statuses = reader_->MultiGet(
          ReadOptions(), {reader_handles_[0], reader_handles_[1]},
          {op0.key, op0.key}, &values);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      // Without the hook, this would be a plain read.
      ASSERT_GE(refs, 1);
      auto value_of = [&](const State& st, int cf, size_t i) {
        return ValueIn(st, cf, op0.key) ==
               (statuses[i].IsNotFound() ? "NOT_FOUND" : values[i]);
      };
      for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(statuses[i].ok() || statuses[i].IsNotFound())
            << statuses[i].ToString();
      }
      // With bulk loads in a row, the pass can install any of them.
      bool one_point = false;
      for (int p = pending_from; p <= reader_pos && !one_point; ++p) {
        one_point = value_of(states[p], 0, 0) && value_of(states[p], 1, 1);
      }
      ASSERT_TRUE(one_point) << values[0] << " / " << values[1];
      ASSERT_TRUE(s.ok() || s.IsTryAgain() || s.IsIOError()) << s.ToString();
    } else {
      s = reader->TEST_CatchUp();
      ASSERT_TRUE(s.ok() || s.IsTryAgain() || s.IsIOError()) << s.ToString();
    }
    FenceToken token;
    ASSERT_OK(reader_->GetLatestFence(&token));
    ASSERT_LE(token.ordinal, reader_fence());
    ASSERT_GE(token.ordinal, installed_fence);
    installed_fence = token.ordinal;
    CheckReads(expected());
  };
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  // Applies the next step to the reader, or reopens the reader when a write
  // stop does not end after a few catch-up passes.
  auto advance_reader = [&]() {
    const Step& step = steps[reader_pos];
    if (step.bulk) {
      ASSERT_OK(BulkSealReader(step.fence));
      ++reader_pos;
      return;
    }
    for (const Op& op : step.ops) {
      Status s;
      // Up to 4 write attempts with a catch-up pass between them, then a
      // reopen, as an application would. A write stop can hit only the first
      // record of a step. The stop changes only at seals and at catch-up passes
      // (DBImplTailReader::UpdateWriteStop()), and no write here fills the
      // 64 MB reader memtable, so no write here seals. So when the stop hits,
      // no record of this step is in the reader yet, and catch_up() can check
      // the reads against expected().
      for (int attempt = 0; attempt < 4; ++attempt) {
        s = WriteOp(reader_.get(), no_slowdown, reader_handles_[op.cf], op);
        if (!s.IsIncomplete() || attempt == 3) {
          break;
        }
        // A write stop: the catch-up may end it. A pass that installs
        // through the reader's fence retires every reader memtable and
        // erases the bulk fences through it, so the write stop must end
        // (tail_reader_memtable_budget_bytes is 0 here, its default).
        ASSERT_NO_FATAL_FAILURE(catch_up(0));
        if (installed_fence == reader_fence()) {
          s = WriteOp(reader_.get(), no_slowdown, reader_handles_[op.cf], op);
          ASSERT_FALSE(s.IsIncomplete())
              << "an install through the reader position left the write stop";
          break;
        }
      }
      if (s.IsIncomplete()) {
        // The reopen moves the reader to the writer's newest fence (see
        // open_reader). The step is then either already part of that fence, or
        // a later advance_reader() applies it.
        ASSERT_NO_FATAL_FAILURE(open_reader());
        return;
      }
      ASSERT_OK(s);
    }
    ASSERT_OK(SealReader(step.fence));
    ++reader_pos;
  };
  ASSERT_NO_FATAL_FAILURE(open_reader());
  // 12 actions per step: a writer or reader step is a quarter of the actions
  // each, so both sides usually reach the last step before the loop ends. The
  // split of the other actions (25% catch-up, 8% compaction, 5% writer reopen,
  // 5% roll, 3% reader open, 4% read check) is a coverage choice, not
  // measured.
  for (int iter = 0; iter < 12 * kSteps; ++iter) {
    SCOPED_TRACE("iter " + std::to_string(iter) + " writer " +
                 std::to_string(writer_pos) + " reader " +
                 std::to_string(reader_pos));
    const uint32_t action = rnd.Uniform(100);
    if (action < 25) {
      if (writer_pos < kSteps) {
        ASSERT_NO_FATAL_FAILURE(advance_writer());
      }
    } else if (action < 50) {
      if (reader_pos < kSteps) {
        ASSERT_NO_FATAL_FAILURE(advance_reader());
      }
    } else if (action < 75) {
      // One pass in four has a fault: 1 a failed table open, 2 a failed read
      // of CURRENT (see catch_up).
      catch_up(rnd.OneIn(4) ? 1 + static_cast<int>(rnd.Uniform(2)) : 0);
    } else if (action < 83) {
      CompactRangeOptions cro;
      if (rnd.OneIn(2)) {
        cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      }
      ASSERT_OK(
          db_->CompactRange(cro, handles_[rnd.Uniform(2)], nullptr, nullptr));
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    } else if (action < 88) {
      // A writer reopen starts a new MANIFEST and deletes the old one. A new
      // reader can open only after the writer's next tokened write, so a
      // later step must follow. That step can be a bulk load only when a
      // writer open is a fence step (see writer_open_is_fence_step).
      if (writer_pos < kSteps &&
          (!steps[writer_pos].bulk || writer_open_is_fence_step)) {
        ASSERT_NO_FATAL_FAILURE(
            ReopenWithColumnFamilies(cf_names, writer_options));
        ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
        writer_open_is_fence_step = false;
      }
    } else if (action < 93) {
      // RollManifestOnEveryWrite() makes the MANIFEST writes of the next
      // writer step, and of the compactions that the step starts, start a new
      // MANIFEST. An ingestion may still write to the old MANIFEST:
      // VersionSet::ProcessManifestWrites() lets a batch with a foreground
      // operation go 25% over the current MANIFEST size limit, so a bulk step
      // may not roll. The SetDBOptions() call below restores the writer's
      // limits, so the roll lasts for one step only. A later writer step must
      // follow, so that a new reader can open (see the writer reopen above).
      if (writer_pos < kSteps - 1) {
        ASSERT_OK(RollManifestOnEveryWrite(db_.get()));
        ASSERT_NO_FATAL_FAILURE(advance_writer());
        // See writer_open_is_fence_step.
        writer_open_is_fence_step = false;
      }
      ASSERT_OK(db_->SetDBOptions(
          {{"max_manifest_file_size",
            std::to_string(writer_options.max_manifest_file_size)},
           {"max_manifest_space_amp_pct",
            std::to_string(writer_options.max_manifest_space_amp_pct)}}));
    } else if (action < 96) {
      // Only before the writer's last step, so that catch-up passes must
      // install the last fence in most seeds (an estimate).
      if (writer_pos < kSteps) {
        ASSERT_NO_FATAL_FAILURE(open_reader());
      }
    } else {
      ASSERT_NO_FATAL_FAILURE(CheckReads(expected()));
    }
    if (HasFatalFailure()) {
      return;
    }
  }

  // Both sides reach the last step; the reader installs it.
  SCOPED_TRACE("final phase");
  while (writer_pos < kSteps) {
    ASSERT_NO_FATAL_FAILURE(advance_writer());
  }
  while (reader_pos < kSteps) {
    ASSERT_NO_FATAL_FAILURE(advance_reader());
  }
  // The reader must hold the last fence. No random reader open starts after
  // the writer's last step. So catch-up passes must install it, unless a reader
  // open that finished after the writer's last step already moved the reader
  // there: a write-stop reopen, or a random open whose TryAgain retry applied
  // the writer's last step. 6 passes are enough for a held run, a MANIFEST
  // switch and an incomplete pass to resolve (an estimate with margin).
  for (int i = 0; i < 6 && installed_fence != steps.back().fence; ++i) {
    ASSERT_NO_FATAL_FAILURE(catch_up(0));
  }
  ASSERT_EQ(steps.back().fence, installed_fence);
  ASSERT_NO_FATAL_FAILURE(CheckReads(states[kSteps]));

  // Progress check: a catch-up that never installs would still pass the value
  // checks above, through the write-stop reopens and reader opens. So both
  // sides apply one more record step, with no writer reopen or MANIFEST roll
  // after it, and a catch-up pass (not a reopen) must install it. A lagging
  // reader can legitimately install nothing during the random actions, for
  // example when the writer compacts away the files of each older fence, or
  // starts a new MANIFEST, before the reader reaches it.
  const uint64_t extra_fence = steps.back().fence + 10;
  State extra_state = states[kSteps];
  for (int cf : {0, 1}) {
    ASSERT_OK(db_->Put(NoWal(), handles_[cf], "a", "extra"));
    // no_slowdown: no write stop is on here, and a regression that leaves one
    // on fails with the seed instead of hanging.
    ASSERT_OK(reader_->Put(no_slowdown, reader_handles_[cf], "a", "extra"));
    extra_state[std::make_pair(cf, std::string("a"))] = "extra";
  }
  ASSERT_OK(SealWriter(extra_fence));
  ASSERT_OK(SealReader(extra_fence));
  FenceToken token;
  if (options.max_open_files == -1) {
    // The table opens of this pass fail, so it must install nothing. The hit
    // count proves that the fault-1 hook fires. Without this check, the fault-1
    // passes above could run with no fault and nobody would notice, for example
    // after the sync point is renamed, or when table opens move off the pass
    // thread. This pass always has a table to open: the new files of the extra
    // step. The seeds with max_open_files = 20 skip it, because the load limit
    // of VersionBuilder::Rep::LoadTableHandlers() (a part of the table cache
    // capacity) can skip the open.
    const int hits_before = fault1_hits.load();
    Status fault_s = fault1_pass();
    ASSERT_GT(fault1_hits.load(), hits_before);
    ASSERT_TRUE(fault_s.IsTryAgain()) << fault_s.ToString();
    ASSERT_OK(reader_->GetLatestFence(&token));
    ASSERT_EQ(steps.back().fence, token.ordinal);
    ASSERT_NO_FATAL_FAILURE(CheckReads(extra_state));
  }
  // One pass without a fault installs the extra step: it is a record step after
  // a fully installed state, and the writer starts no new MANIFEST after its
  // last step.
  ASSERT_OK(reader->TEST_CatchUp());
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(extra_fence, token.ordinal);
  ASSERT_NO_FATAL_FAILURE(CheckReads(extra_state));
  for (int cf : {0, 1}) {
    ASSERT_EQ(0, ReaderCfd(cf)->imm()->NumNotFlushed());
  }
}

INSTANTIATE_TEST_CASE_P(DBTailReaderRandomTest, DBTailReaderRandomTest,
                        ::testing::Range(1, 33));
// One more seed per run, taken from the clock, so that each CI run also tries
// a new stream. SCOPED_TRACE prints it; to rerun it, put it in the range above.
INSTANTIATE_TEST_CASE_P(TimeSeed, DBTailReaderRandomTest,
                        ::testing::Values(TimeBasedSeed()));

// Randomized concurrent read test. Background: tail reader reads take no DB
// mutex; seals and installs publish their SuperVersions under tail_pub_mu_
// (see DBImpl::tail_pub_mu_). This test checks the results of reads that run
// during seals, catch-up passes and bulk installs.
//
// The stream is a list of steps made from a seed: a Put of the next value to
// one of 8 keys (each key belongs to one of 2 column families), a seal at the
// next fence, or, after every fourth seal, a bulk load at the next fence. A
// bulk load writes key "bk0" into column family 0 and key "bk1" into column
// family 1 in one ingestion. Step i writes the value i (zero-padded), so a read
// result names the stream position of each key. The driver thread applies each
// step to the writer and then to the reader; a catch-up thread runs passes in a
// loop, and each pass must return OK or TryAgain. Four read threads check, in a
// loop:
// - Get of one key: the value is the key's value at some stream position at or
//   after every Put that returned before the read started.
// - A MultiGet of every key over both column families, NewIterators() over both
//   column families, and a MultiGet at a reader snapshot (read twice): the
//   result is the state of the stream at one position P, and P is at or after
//   every Put that returned before the read started (for the snapshot, before
//   GetSnapshot()).
//
// What the checks can see: a read must never miss a Put that returned before
// it started. Only a bulk install changes both column families at once. A Put
// changes one key, and a seal or an install of the reader's own records changes
// no value. So a read that takes one column family's SuperVersion before such a
// step and the other's after it still returns one stream position, and the
// check cannot tell. The lock-free try of MultiGet() can take its references
// this way: it loads its sequence number first, so it hides any later Put.
// NewIterators() and GetSnapshot() take all their references under
// tail_pub_mu_. A read that sees one bulk key from after a bulk install and the
// other from before it fails the check. The checks do not see whether a read
// overlapped an install.
//
// The sizes (about 600 steps, 8 seals per 100 steps, a bulk load after every
// fourth seal, four read threads, seeds 1 to 4) are coverage choices that keep
// each seed well inside the 60-second unit-test limit. The seeds 1 to 4 are
// fixed, so that CI runs the same streams, and one more seed per run comes from
// the clock (TimeBasedSeed()).
class DBTailReaderConcurrentReadTest : public DBTailReaderTest,
                                       public testing::WithParamInterface<int> {
 protected:
  enum class StepType { kPut, kSeal, kBulk };
  struct Step {
    StepType type;
    // The key of a Put; empty for a seal and a bulk load.
    std::string key;
  };
  static constexpr int kKeys = 8;
  // The result of a failed read, or of a value that names no step.
  static constexpr size_t kBadRead = std::numeric_limits<size_t>::max();

  static std::string Key(int k) { return "k" + std::to_string(k); }
  static std::string BulkKey(int cf) { return "bk" + std::to_string(cf); }
  // Key k belongs to column family k % 2; bulk key "bk<cf>" to column family
  // cf.
  static int CfOf(const std::string& key) {
    return key[0] == 'b' ? key[2] - '0' : (key[1] - '0') % 2;
  }
  static std::string Value(size_t index) {
    // The largest size_t has 20 digits, so 24 bytes always hold the text and
    // the terminating NUL.
    char buf[24];
    snprintf(buf, sizeof(buf), "%08zu", index);
    return buf;
  }

  // Whether `step` writes `key`.
  static bool Writes(const Step& step, const std::string& key) {
    if (step.type == StepType::kBulk) {
      return key == BulkKey(0) || key == BulkKey(1);
    }
    return step.type == StepType::kPut && step.key == key;
  }

  // The last step at or before `pos` that writes `key`, or 0.
  size_t LastWrite(const std::string& key, size_t pos) const {
    for (size_t i = std::min(pos, steps_.size() - 1); i > 0; --i) {
      if (Writes(steps_[i], key)) {
        return i;
      }
    }
    return 0;
  }

  // `observed` maps every key to the step index of its value (0 if not
  // found). Returns an empty string when it is the stream state at one
  // position at or after `published`, else a description of the problem.
  std::string CheckOnePosition(const std::map<std::string, size_t>& observed,
                               size_t published) const {
    size_t pos = 0;
    for (const auto& [key, index] : observed) {
      if (index >= steps_.size() ||
          (index != 0 && !Writes(steps_[index], key))) {
        return "key " + key + " has a failed read or a wrong value";
      }
      pos = std::max(pos, index);
    }
    if (pos < published) {
      return "position " + std::to_string(pos) + " is before published " +
             std::to_string(published);
    }
    for (const auto& [key, index] : observed) {
      if (LastWrite(key, pos) != index) {
        return "key " + key + " reads step " + std::to_string(index) +
               " at position " + std::to_string(pos);
      }
    }
    return "";
  }

  // Returns the step index that `value` names, or kBadRead if it names none.
  static size_t ParseValue(const std::string& value) {
    if (value.size() != 8 ||
        value.find_first_not_of("0123456789") != std::string::npos) {
      return kBadRead;
    }
    return static_cast<size_t>(std::stoull(value));
  }
  // Returns 0 for NotFound, kBadRead for another failed read, else the step
  // index of `value`.
  static size_t Parse(const Status& s, const std::string& value) {
    if (s.IsNotFound()) {
      return 0;
    }
    return s.ok() ? ParseValue(value) : kBadRead;
  }

  std::vector<Step> steps_;
};

TEST_P(DBTailReaderConcurrentReadTest, ReadsSeeOneStreamPosition) {
  const int seed = GetParam();
  SCOPED_TRACE("seed " + std::to_string(seed));
  Random rnd(seed);
  // Step 0 is a placeholder, so that step indexes start at 1.
  steps_.push_back({StepType::kSeal, ""});
  int fences = 0;
  while (steps_.size() < 600) {
    const uint32_t r = rnd.Uniform(100);
    if (r < 8) {
      steps_.push_back({StepType::kSeal, ""});
      ++fences;
      // A bulk load follows every fourth seal.
      if (fences % 4 == 0) {
        steps_.push_back({StepType::kBulk, ""});
      }
    } else {
      steps_.push_back(
          {StepType::kPut, Key(static_cast<int>(rnd.Uniform(kKeys)))});
    }
  }
  steps_.push_back({StepType::kSeal, ""});

  MakeTokenedWriter({"pikachu"});
  ASSERT_OK(OpenReader(ReaderOptions(), {kDefaultColumnFamilyName, "pikachu"}));
  auto* reader = static_cast_with_check<DBImplTailReader>(reader_.get());
  reader->TEST_StopCatchUpThread();
  // MakeTokenedWriter() wrote "a" and "b"; this test uses other keys.

  std::atomic<size_t> published{0};
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> checks{0};
  // Reader threads report a problem through fail(); the driver checks
  // `failed` and the test thread reads `failure` after the join.
  std::atomic<bool> failed{false};
  std::mutex failure_mu;
  std::string failure;
  auto fail = [&](const std::string& what) {
    std::lock_guard<std::mutex> lock(failure_mu);
    if (failure.empty()) {
      failure = "seed " + std::to_string(seed) + ": " + what;
    }
    failed.store(true);
  };
  std::vector<std::string> all_keys;
  for (int k = 0; k < kKeys; ++k) {
    all_keys.push_back(Key(k));
  }
  all_keys.push_back(BulkKey(0));
  all_keys.push_back(BulkKey(1));
  auto multi_get = [&](const ReadOptions& ro) {
    std::vector<ColumnFamilyHandle*> cfs;
    std::vector<Slice> keys;
    for (const std::string& key : all_keys) {
      cfs.push_back(reader_handles_[CfOf(key)]);
      keys.emplace_back(key);
    }
    std::vector<std::string> values;
    std::vector<Status> statuses = reader_->MultiGet(ro, cfs, keys, &values);
    std::map<std::string, size_t> observed;
    for (size_t i = 0; i < all_keys.size(); ++i) {
      observed[all_keys[i]] = Parse(statuses[i], values[i]);
      if (observed[all_keys[i]] == kBadRead) {
        fail("MultiGet of " + all_keys[i] + ": " + statuses[i].ToString());
      }
    }
    return observed;
  };

  std::vector<port::Thread> threads;
  // Stops and joins the threads also when an ASSERT returns early, so that no
  // joinable thread is destroyed.
  Defer join_threads([&]() {
    stop.store(true);
    for (port::Thread& thread : threads) {
      if (thread.joinable()) {
        thread.join();
      }
    }
  });
  threads.emplace_back([&] {
    while (!stop.load()) {
      // With no faults and no writer MANIFEST switch, a pass returns OK, or
      // TryAgain when it is incomplete (for example, a writer compaction
      // deleted a file that the pass needs; a later edit heals that). Any
      // other code is a gate hold, a failed install, or an error from reading
      // or applying the writer's CURRENT or MANIFEST file; none of them
      // happens here on correct code.
      const Status s = reader->TEST_CatchUp();
      if (!s.ok() && !s.IsTryAgain()) {
        fail("catch-up thread: a pass returns " + s.ToString());
      }
    }
  });
  // Thread 0 runs Get, thread 1 MultiGet, thread 2 NewIterators(), and thread
  // 3 a MultiGet at a snapshot.
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      Random thread_rnd(seed * 10 + t);
      while (!stop.load()) {
        const size_t before = published.load();
        std::string problem;
        if (t == 0) {
          const std::string key =
              all_keys[thread_rnd.Uniform(static_cast<int>(all_keys.size()))];
          std::string value;
          const Status s = reader_->Get(
              ReadOptions(), reader_handles_[CfOf(key)], key, &value);
          const size_t index = Parse(s, value);
          if (index == kBadRead || index >= steps_.size() ||
              (index != 0 && !Writes(steps_[index], key))) {
            problem =
                "Get of " + key + " returns " + s.ToString() + " " + value;
          } else if (LastWrite(key, before) > index) {
            problem = "Get of " + key + " misses step " +
                      std::to_string(LastWrite(key, before));
          }
        } else if (t == 1) {
          problem = CheckOnePosition(multi_get(ReadOptions()), before);
        } else if (t == 2) {
          std::vector<Iterator*> iters;
          Status s =
              reader_->NewIterators(ReadOptions(), reader_handles_, &iters);
          std::map<std::string, size_t> observed;
          for (const std::string& key : all_keys) {
            observed[key] = 0;
          }
          if (!s.ok()) {
            problem = "NewIterators() returns " + s.ToString();
          }
          for (Iterator* iter : iters) {
            for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
              const std::string key = iter->key().ToString();
              if (observed.count(key) > 0) {
                observed[key] = ParseValue(iter->value().ToString());
              }
            }
            if (!iter->status().ok() && problem.empty()) {
              problem = "iterator status " + iter->status().ToString();
            }
            delete iter;
          }
          if (problem.empty()) {
            problem = CheckOnePosition(observed, before);
          }
        } else {
          const Snapshot* snapshot = reader_->GetSnapshot();
          ReadOptions at_snapshot;
          at_snapshot.snapshot = snapshot;
          const std::map<std::string, size_t> first = multi_get(at_snapshot);
          problem = CheckOnePosition(first, before);
          if (problem.empty() && multi_get(at_snapshot) != first) {
            problem = "a snapshot read changed";
          }
          reader_->ReleaseSnapshot(snapshot);
        }
        if (!problem.empty()) {
          fail("reader thread " + std::to_string(t) + ": " + problem);
        }
        checks.fetch_add(1);
      }
    });
  }

  // After a bulk seal, reader writes stop until the catch-up thread installs
  // that fence. The reader writes use no_slowdown and retry, so that an install
  // that never comes fails the test with its seed after a bound, instead of
  // blocking it until the test runner kills it. The bound is 300 seconds, as
  // for the other waits in this file, so that a slow host does not fail the
  // test; on correct code the install comes within a few catch-up passes.
  WriteOptions no_slowdown = NoWal();
  no_slowdown.no_slowdown = true;
  uint64_t fence = 10;
  for (size_t i = 1; i < steps_.size() && !failed.load(); ++i) {
    const Step& step = steps_[i];
    if (step.type == StepType::kPut) {
      const int cf = CfOf(step.key);
      ASSERT_OK(db_->Put(NoWal(), handles_[cf], step.key, Value(i)));
      const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(300);
      Status s =
          reader_->Put(no_slowdown, reader_handles_[cf], step.key, Value(i));
      while (s.IsIncomplete() && !failed.load() &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
        s = reader_->Put(no_slowdown, reader_handles_[cf], step.key, Value(i));
      }
      if (failed.load()) {
        break;
      }
      ASSERT_OK(s) << "seed " << seed << ": the reader write of step " << i
                   << " stays stopped";
      published.store(i);
    } else if (step.type == StepType::kSeal) {
      ++fence;
      ASSERT_OK(SealWriter(fence));
      ASSERT_OK(SealReader(fence));
    } else {
      ++fence;
      ASSERT_NO_FATAL_FAILURE(IngestTwoCfBulkLoad(
          {BulkKey(0), BulkKey(1)}, {Value(i), Value(i)}, fence,
          "w" + std::to_string(fence),
          "_c" + std::to_string(seed) + "_" + std::to_string(i)));
      ASSERT_OK(BulkSealReader(fence));
    }
  }
  stop.store(true);
  for (port::Thread& thread : threads) {
    thread.join();
  }
  ASSERT_EQ("", failure);
  ASSERT_GT(checks.load(), 0);
  // At the end one more catch-up pass installs the last seal: the reader token
  // is the last fence, no reader immutable memtable is left, and every key
  // reads its last value.
  ASSERT_OK(reader->TEST_CatchUp());
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(fence, token.ordinal);
  for (int cf : {0, 1}) {
    ASSERT_EQ(0, ReaderCfd(cf)->imm()->NumNotFlushed());
  }
  for (const std::string& key : all_keys) {
    std::string value;
    const Status s =
        reader_->Get(ReadOptions(), reader_handles_[CfOf(key)], key, &value);
    ASSERT_EQ(LastWrite(key, steps_.size() - 1), Parse(s, value)) << key;
  }
}

INSTANTIATE_TEST_CASE_P(DBTailReaderConcurrentReadTest,
                        DBTailReaderConcurrentReadTest, ::testing::Range(1, 5));
// One more seed per run from the clock, as for DBTailReaderRandomTest.
INSTANTIATE_TEST_CASE_P(TimeSeed, DBTailReaderConcurrentReadTest,
                        ::testing::Values(TimeBasedSeed()));

#endif  // OS_LINUX

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
