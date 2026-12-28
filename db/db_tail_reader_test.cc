//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Tests for the tail reader (DB::OpenAsTailReader()): a follower of a
// fence-mode writer that the application also writes to. Each test runs the
// writer (the DBTestBase DB, in fence mode) and one reader in one process.

#include <atomic>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "db/db_impl/db_impl_tail_reader.h"
#include "db/db_test_util.h"
#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "test_util/sync_point.h"
#include "util/defer.h"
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
  std::unique_ptr<DB> reader_;
  std::vector<ColumnFamilyHandle*> reader_handles_;
};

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
// token). The reader starts at the token's fence, so the open waits for the
// next token.
TEST_F(DBTailReaderTest, OpenWaitsWhileWriterHasDataAfterToken) {
  MakeTokenedWriter();
  ASSERT_OK(Put("a", "after", NoWal()));
  ASSERT_OK(Flush());
  ASSERT_EQ(Status::Code::kTryAgain, OpenReader(ReaderOptions()).code());
  // The seal writes token 20 alone, because the flush persisted the interval.
  ASSERT_OK(SealWriter(20));
  ASSERT_OK(OpenReader(ReaderOptions()));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);
  ASSERT_EQ("after", ReaderGet(0, "a"));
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
  SealAtFenceOptions bulk;
  bulk.wait_for_install = true;
  ASSERT_EQ(Status::Code::kNotSupported,
            reader_->SealAtFence(bulk, FenceToken{11, "r11"}).code());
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
  ASSERT_EQ(nullptr, reader_->GetSnapshot());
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

// The reader takes the writer state only at open: it starts no catch-up
// thread, and a later writer fence does not change its state.
TEST_F(DBTailReaderTest, ReaderKeepsOpenTimeWriterState) {
  MakeTokenedWriter();
  std::atomic<bool> catch_up_started{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplFollower::Recover:StartCatchUpThread",
      [&](void*) { catch_up_started = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  // Control: a plain follower of the same writer starts the catch-up thread,
  // so the sync point is on the path that the reader skips.
  {
    const std::string follower_name = dbname_ + "_follower";
    std::unique_ptr<DB> follower;
    ASSERT_OK(
        DB::OpenAsFollower(ReaderOptions(), follower_name, dbname_, &follower));
    ASSERT_TRUE(catch_up_started.load());
    follower.reset();
    ASSERT_OK(DestroyDB(follower_name, ReaderOptions()));
  }
  catch_up_started = false;
  // A tail reader starts no catch-up thread.
  ASSERT_OK(OpenReader(ReaderOptions()));
  ASSERT_FALSE(catch_up_started.load());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(Put("later", "writer", NoWal()));
  ASSERT_OK(SealWriter(20));
  FenceToken token;
  ASSERT_OK(reader_->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  ASSERT_EQ("NOT_FOUND", ReaderGet(0, "later"));
}

#endif  // OS_LINUX

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
