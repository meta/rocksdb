//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

// Introduction of SyncPoint effectively disabled building and running this test
// in Release build.
// which is a pity, it is a good test

#include <optional>

#include "db/db_test_util.h"
#include "env/composite_env_wrapper.h"
#include "env/mock_env.h"
#include "port/stack_trace.h"
#include "test_util/testutil.h"
#include "util/atomic.h"
#include "util/defer.h"

namespace ROCKSDB_NAMESPACE {

class DBWalIteratorTest : public DBTestBase {
 public:
  DBWalIteratorTest() : DBTestBase("db_log_iter_test", /*env_do_fsync=*/true) {}

  std::unique_ptr<WalIterator> OpenWalIter(const SequenceNumber seq) {
    std::unique_ptr<WalIterator> iter;
    Status status = dbfull()->GetUpdatesSince(seq, &iter);
    EXPECT_OK(status);
    EXPECT_TRUE(iter->Valid());
    return iter;
  }

  // Returns the start sequence that GetSortedWalFiles() reports for the WAL
  // with the given number, or 0 if the WAL is not listed.
  SequenceNumber ListedStartSequence(const uint64_t wal_number) {
    VectorWalPtr wals;
    EXPECT_OK(dbfull()->GetSortedWalFiles(wals));
    for (const auto& wal : wals) {
      if (wal->LogNumber() == wal_number) {
        return wal->StartSequence();
      }
    }
    return 0;
  }
};

namespace {
SequenceNumber ReadRecords(std::unique_ptr<WalIterator>& iter, int& count,
                           bool expect_ok = true) {
  count = 0;
  SequenceNumber lastSequence = 0;
  BatchResult res;
  while (iter->Valid()) {
    res = iter->GetBatch();
    EXPECT_TRUE(res.sequence > lastSequence);
    ++count;
    lastSequence = res.sequence;
    EXPECT_OK(iter->status());
    iter->Next();
  }
  if (expect_ok) {
    EXPECT_OK(iter->status());
  } else {
    EXPECT_NOK(iter->status());
  }
  return res.sequence;
}

void ExpectRecords(const int expected_no_records,
                   std::unique_ptr<WalIterator>& iter) {
  int num_records;
  ReadRecords(iter, num_records);
  ASSERT_EQ(num_records, expected_no_records);
}
}  // anonymous namespace

// A WAL iterator tailing a recycled blog WAL must resume past the stale tail
// left by the previous incarnation: bytes past the writer's frontier are old
// data, not corruption, and later appends must become visible via Next().
TEST_F(DBWalIteratorTest, RecycledWalResumesAfterCachedStaleTail) {
  Options options = OptionsForLogIterTest();
  options.use_blog_format_for_wals = true;
  options.recycle_log_file_num = 1;
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  DestroyAndReopen(options);
  Random rnd(301);
  ASSERT_OK(Put("big", rnd.RandomString(256 * 1024)));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("seed", "s"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("first", "v"));
  ASSERT_OK(db_->FlushWAL(true));
  const SequenceNumber first_sequence = db_->GetLatestSequenceNumber();
  std::unique_ptr<WalIterator> iter = OpenWalIter(first_sequence);
  ExpectRecords(1, iter);
  for (int round = 0; round < 4; ++round) {
    ASSERT_OK(Put(Key(round), rnd.RandomString(40000)));
    ASSERT_OK(db_->FlushWAL(true));
    iter->Next();
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    ASSERT_EQ(iter->GetBatch().sequence, first_sequence + round + 1);
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

// A live reader on a non-recycled blog WAL hits short tails as the file
// grows, but those bytes are never invalidated, so the tail must be
// continued sequentially without reopening the input.
TEST_F(DBWalIteratorTest, LiveNonRecycledTailDoesNotRefresh) {
  Options options = OptionsForLogIterTest();
  options.use_blog_format_for_wals = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key1", DummyString(128)));
  auto iter = OpenWalIter(0);
  ASSERT_TRUE(iter->Valid());
  // Short tail on a live file: nothing to deliver yet, no error.
  iter->Next();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_OK(iter->status());
  // The writer finishes the tail; the next poll delivers it in place.
  ASSERT_OK(Put("key2", DummyString(128)));
  ASSERT_OK(db_->FlushWAL(true));
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(iter->GetBatch().sequence, 2U);
  ASSERT_OK(iter->status());
}

TEST_F(DBWalIteratorTest, Basic) {
  do {
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    ASSERT_OK(Put(0, "key1", DummyString(1024)));
    ASSERT_OK(Put(1, "key2", DummyString(1024)));
    ASSERT_OK(Put(1, "key2", DummyString(1024)));
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 3U);
    {
      auto iter = OpenWalIter(0);
      ExpectRecords(3, iter);
    }
    ReopenWithColumnFamilies({"default", "pikachu"}, options);
    env_->SleepForMicroseconds(2 * 1000 * 1000);
    {
      ASSERT_OK(Put(0, "key4", DummyString(1024)));
      ASSERT_OK(Put(1, "key5", DummyString(1024)));
      ASSERT_OK(Put(0, "key6", DummyString(1024)));
    }
    {
      auto iter = OpenWalIter(0);
      ExpectRecords(6, iter);
    }
  } while (ChangeCompactOptions());
}

#ifndef NDEBUG  // sync point is not included with DNDEBUG build
TEST_F(DBWalIteratorTest, Race) {
  static const int LOG_ITERATOR_RACE_TEST_COUNT = 2;
  static const char* sync_points[LOG_ITERATOR_RACE_TEST_COUNT][4] = {
      {"WalManager::GetSortedWalFiles:1", "WalManager::PurgeObsoleteFiles:1",
       "WalManager::PurgeObsoleteFiles:2", "WalManager::GetSortedWalFiles:2"},
      {"WalManager::GetSortedWalsOfType:1", "WalManager::PurgeObsoleteFiles:1",
       "WalManager::PurgeObsoleteFiles:2",
       "WalManager::GetSortedWalsOfType:2"}};
  for (int test = 0; test < LOG_ITERATOR_RACE_TEST_COUNT; ++test) {
    // Setup sync point dependency to reproduce the race condition of
    // a log file moved to archived dir, in the middle of GetSortedWalFiles
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency({
        {sync_points[test][0], sync_points[test][1]},
        {sync_points[test][2], sync_points[test][3]},
    });

    do {
      ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearTrace();
      ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
      Options options = OptionsForLogIterTest();
      DestroyAndReopen(options);
      ASSERT_OK(Put("key1", DummyString(1024)));
      ASSERT_OK(dbfull()->Flush(FlushOptions()));
      ASSERT_OK(Put("key2", DummyString(1024)));
      ASSERT_OK(dbfull()->Flush(FlushOptions()));
      ASSERT_OK(Put("key3", DummyString(1024)));
      ASSERT_OK(dbfull()->Flush(FlushOptions()));
      ASSERT_OK(Put("key4", DummyString(1024)));
      ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 4U);
      ASSERT_OK(dbfull()->FlushWAL(false));

      {
        auto iter = OpenWalIter(0);
        ExpectRecords(4, iter);
      }

      ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
      // trigger async flush, and log move. Well, log move will
      // wait until the GetSortedWalFiles:1 to reproduce the race
      // condition
      FlushOptions flush_options;
      flush_options.wait = false;
      ASSERT_OK(dbfull()->Flush(flush_options));

      // "key5" would be written in a new memtable and log
      ASSERT_OK(Put("key5", DummyString(1024)));
      ASSERT_OK(dbfull()->FlushWAL(false));
      {
        // this iter would miss "key4" if not fixed
        auto iter = OpenWalIter(0);
        ExpectRecords(5, iter);
      }
    } while (ChangeCompactOptions());
  }
}

TEST_F(DBWalIteratorTest, CheckWhenArchive) {
  RelaxedAtomic<bool> callback_hit{};
  do {
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearTrace();
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);
    ColumnFamilyHandle* cf;
    auto s = dbfull()->CreateColumnFamily(ColumnFamilyOptions(), "CF", &cf);
    ASSERT_TRUE(s.ok());

    ASSERT_OK(dbfull()->Put(WriteOptions(), cf, "key1", DummyString(1024)));

    ASSERT_OK(dbfull()->Put(WriteOptions(), "key2", DummyString(1024)));

    ASSERT_OK(dbfull()->Flush(FlushOptions()));

    ASSERT_OK(dbfull()->Put(WriteOptions(), "key3", DummyString(1024)));

    ASSERT_OK(dbfull()->Flush(FlushOptions()));

    ASSERT_OK(dbfull()->Put(WriteOptions(), "key4", DummyString(1024)));
    ASSERT_OK(dbfull()->Flush(FlushOptions()));

    callback_hit.StoreRelaxed(false);
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "WalManager::PurgeObsoleteFiles:1", [&](void*) {
          auto iter = OpenWalIter(0);
          ExpectRecords(4, iter);
          callback_hit.StoreRelaxed(true);
        });

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(dbfull()->Flush(FlushOptions(), cf));
    // Try lots of things to ensure callback is triggered
    ASSERT_OK(dbfull()->TEST_SwitchWAL());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    delete cf;
    ASSERT_TRUE(callback_hit.LoadRelaxed());
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
    Close();
  } while (ChangeCompactOptions());
}
#endif

TEST_F(DBWalIteratorTest, StallAtLastRecord) {
  do {
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);
    ASSERT_OK(Put("key1", DummyString(1024)));
    auto iter = OpenWalIter(0);
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    iter->Next();
    ASSERT_TRUE(!iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_OK(Put("key2", DummyString(1024)));
    iter->Next();
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
  } while (ChangeCompactOptions());
}

TEST_F(DBWalIteratorTest, CheckAfterRestart) {
  do {
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);
    ASSERT_OK(Put("key1", DummyString(1024)));
    ASSERT_OK(Put("key2", DummyString(1023)));
    ASSERT_OK(dbfull()->Flush(FlushOptions()));
    Reopen(options);
    auto iter = OpenWalIter(0);
    ExpectRecords(2, iter);
  } while (ChangeCompactOptions());
}

TEST_F(DBWalIteratorTest, CorruptedLog) {
  do {
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);

    for (int i = 0; i < 1024; i++) {
      ASSERT_OK(Put("key" + std::to_string(i), DummyString(10)));
    }

    ASSERT_OK(Flush());
    ASSERT_OK(db_->FlushWAL(false));

    // Corrupt this log to create a gap
    ASSERT_OK(db_->DisableFileDeletions());

    VectorLogPtr wal_files;
    ASSERT_OK(db_->GetSortedWalFiles(wal_files));
    ASSERT_FALSE(wal_files.empty());

    const auto logfile_path = dbname_ + "/" + wal_files.front()->PathName();
    ASSERT_OK(test::TruncateFile(env_, logfile_path,
                                 wal_files.front()->SizeFileBytes() / 2));

    ASSERT_OK(db_->EnableFileDeletions());

    // Insert a new entry to a new log file
    ASSERT_OK(Put("key1025", DummyString(10)));
    ASSERT_OK(db_->FlushWAL(false));

    // Try to read from the beginning. Should stop before the gap and read less
    // than 1025 entries
    auto iter = OpenWalIter(0);
    int count = 0;
    SequenceNumber last_sequence_read = ReadRecords(iter, count, false);
    ASSERT_LT(last_sequence_read, 1025U);

    // Try to read past the gap, should be able to seek to key1025
    auto iter2 = OpenWalIter(last_sequence_read + 1);
    ExpectRecords(1, iter2);
  } while (ChangeCompactOptions());
}

TEST_F(DBWalIteratorTest, BatchOperations) {
  do {
    Options options = OptionsForLogIterTest();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[1], "key1", DummyString(1024)));
    ASSERT_OK(batch.Put(handles_[0], "key2", DummyString(1024)));
    ASSERT_OK(batch.Put(handles_[1], "key3", DummyString(1024)));
    ASSERT_OK(batch.Delete(handles_[0], "key2"));
    ASSERT_OK(dbfull()->Write(WriteOptions(), &batch));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Flush(0));
    ReopenWithColumnFamilies({"default", "pikachu"}, options);
    ASSERT_OK(Put(1, "key4", DummyString(1024)));
    auto iter = OpenWalIter(3);
    ExpectRecords(2, iter);
  } while (ChangeCompactOptions());
}

TEST_F(DBWalIteratorTest, Blobs) {
  Options options = OptionsForLogIterTest();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  {
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[1], "key1", DummyString(1024)));
    ASSERT_OK(batch.Put(handles_[0], "key2", DummyString(1024)));
    ASSERT_OK(batch.PutLogData(Slice("blob1")));
    ASSERT_OK(batch.Put(handles_[1], "key3", DummyString(1024)));
    ASSERT_OK(batch.PutLogData(Slice("blob2")));
    ASSERT_OK(batch.Delete(handles_[0], "key2"));
    ASSERT_OK(dbfull()->Write(WriteOptions(), &batch));
    ReopenWithColumnFamilies({"default", "pikachu"}, options);
  }

  auto res = OpenWalIter(0)->GetBatch();
  struct Handler : public WriteBatch::Handler {
    std::string seen;
    Status PutCF(uint32_t cf, const Slice& key, const Slice& value) override {
      seen += "Put(" + std::to_string(cf) + ", " + key.ToString() + ", " +
              std::to_string(value.size()) + ")";
      return Status::OK();
    }
    Status MergeCF(uint32_t cf, const Slice& key, const Slice& value) override {
      seen += "Merge(" + std::to_string(cf) + ", " + key.ToString() + ", " +
              std::to_string(value.size()) + ")";
      return Status::OK();
    }
    void LogData(const Slice& blob) override {
      seen += "LogData(" + blob.ToString() + ")";
    }
    Status DeleteCF(uint32_t cf, const Slice& key) override {
      seen += "Delete(" + std::to_string(cf) + ", " + key.ToString() + ")";
      return Status::OK();
    }
  } handler;
  ASSERT_OK(res.writeBatchPtr->Iterate(&handler));
  ASSERT_EQ(
      "Put(1, key1, 1024)"
      "Put(0, key2, 1024)"
      "LogData(blob1)"
      "Put(1, key3, 1024)"
      "LogData(blob2)"
      "Delete(0, key2)",
      handler.seen);
}

// The tests below pin the semantics documented on WalIterator and
// DB::GetUpdatesSince, including the sharp edges, so that changing any of
// them is a deliberate and visible decision rather than an accident.

// A caught-up iterator is usable, not finished: Next() is how a consumer
// tails a DB.
TEST_F(DBWalIteratorTest, CaughtUpThenResumes) {
  Options options = OptionsForLogIterTest();
  DestroyAndReopen(options);
  ASSERT_OK(Put("key1", DummyString(128)));

  auto iter = OpenWalIter(0);
  ASSERT_TRUE(iter->Valid());
  iter->Next();

  // Caught up: !Valid(), but status() is OK and the iterator is not spent.
  ASSERT_TRUE(!iter->Valid());
  ASSERT_OK(iter->status());

  // A later write to the same WAL is picked up by calling Next() again,
  // without rebuilding the iterator.
  ASSERT_OK(Put("key2", DummyString(128)));
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_OK(iter->status());
  ASSERT_EQ(2U, iter->GetBatch().sequence);
}

TEST_F(DBWalIteratorTest, CaughtUpAfterShortReadResumesBothFormats) {
  for (bool blog : {false, true}) {
    SCOPED_TRACE(blog ? "blog WAL" : "legacy WAL");
    Options options = OptionsForLogIterTest();
    options.use_blog_format_for_wals = blog;
    options.wal_compression = kNoCompression;
    DestroyAndReopen(options);

    for (int i = 0; i < 40; ++i) {
      ASSERT_OK(Put(Key(i), DummyString(1024)));
    }
    std::unique_ptr<WalIterator> iter = OpenWalIter(0);
    ExpectRecords(40, iter);
    ASSERT_OK(iter->status());

    for (SequenceNumber sequence = 41; sequence <= 43; ++sequence) {
      ASSERT_OK(Put("tail", DummyString(128)));
      iter->Next();
      ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
      ASSERT_OK(iter->status());
      ASSERT_EQ(sequence, iter->GetBatch().sequence);
      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
    Close();
  }
}

// A WAL with no records yet (blog header only, or a legacy compression type
// record only) is listed with a placeholder start sequence. Neither listing it
// in that state nor searching past it may hide the earlier WAL that holds the
// requested sequence.
TEST_F(DBWalIteratorTest, NoRecordWalDoesNotHideEarlierWal) {
  for (bool blog : {false, true}) {
    if (!blog && !StreamingCompressionTypeSupported(kZSTD)) {
      continue;
    }
    SCOPED_TRACE(blog ? "blog WAL" : "legacy compressed WAL");
    Options options = OptionsForLogIterTest();
    options.use_blog_format_for_wals = blog;
    options.wal_compression = blog ? kNoCompression : kZSTD;
    DestroyAndReopen(options);
    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(Put(Key(i), DummyString(16)));
    }
    // The new live WAL holds no records until the next write.
    Reopen(options);
    VectorWalPtr wals;
    ASSERT_OK(db_->GetSortedWalFiles(wals));
    {
      std::unique_ptr<WalIterator> iter = OpenWalIter(5);
      ASSERT_EQ(iter->GetBatch().sequence, 5U);
    }
    ASSERT_OK(Put("after", DummyString(16)));
    {
      std::unique_ptr<WalIterator> iter = OpenWalIter(5);
      ASSERT_EQ(iter->GetBatch().sequence, 5U);
    }
    Close();
  }
}

// Writes that bypass the WAL still consume sequence numbers, so they leave
// holes that this API surfaces as the end of the run.
TEST_F(DBWalIteratorTest, GapFromDisableWAL) {
  Options options = OptionsForLogIterTest();
  DestroyAndReopen(options);

  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(Put("key1", DummyString(128)));          // seq 1, in the WAL
  ASSERT_OK(Put("key2", DummyString(128), no_wal));  // seq 2, not in the WAL
  ASSERT_OK(Put("key3", DummyString(128)));          // seq 3, in the WAL

  auto iter = OpenWalIter(0);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(1U, iter->GetBatch().sequence);

  // The run stops at the hole rather than silently jumping to seq 3.
  iter->Next();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_TRUE(iter->status().IsNotFound()) << iter->status().ToString();

  // And the iterator is spent: further Next() calls do nothing and the
  // status never changes.
  iter->Next();
  iter->Next();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_TRUE(iter->status().IsNotFound());
}

// GetUpdatesSince is permissive about its starting point: if the requested
// sequence number is not in the WAL it silently starts later and still
// reports OK. This is the path by which a consumer recovering from a spent
// iterator can lose data without noticing.
TEST_F(DBWalIteratorTest, SilentlySkipsUnavailableStart) {
  Options options = OptionsForLogIterTest();
  DestroyAndReopen(options);

  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(Put("key1", DummyString(128), no_wal));  // seq 1, not in the WAL
  ASSERT_OK(Put("key2", DummyString(128)));          // seq 2, in the WAL

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(1, &iter));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  // Asked for seq 1, silently given seq 2, with no error anywhere.
  ASSERT_EQ(2U, iter->GetBatch().sequence);
}

namespace {
// Watches one file name. Counts the NewSequentialFile() calls for it, and fails
// them with a given status while armed.
class FailOpenFS : public FileSystemWrapper {
 public:
  explicit FailOpenFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  static const char* kClassName() { return "FailOpenFS"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewSequentialFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    {
      MutexLock lock(&mutex_);
      if (fname == watched_fname_) {
        ++num_opens_;
        if (fail_status_.has_value()) {
          return *fail_status_;
        }
      }
    }
    return target()->NewSequentialFile(fname, file_opts, result, dbg);
  }
  void Watch(const std::string& fname) {
    MutexLock lock(&mutex_);
    watched_fname_ = fname;
  }
  int NumOpens() {
    MutexLock lock(&mutex_);
    return num_opens_;
  }
  void FailOpen(const IOStatus& status) {
    MutexLock lock(&mutex_);
    fail_status_ = status;
    // If no open happens before Disarm(), nothing checks the stored status.
    fail_status_->PermitUncheckedError();
  }
  void Disarm() {
    MutexLock lock(&mutex_);
    fail_status_.reset();
  }

 private:
  port::Mutex mutex_;
  std::string watched_fname_;
  int num_opens_ = 0;
  // Set only while armed.
  std::optional<IOStatus> fail_status_;
};
}  // namespace

// Two WALs can have the same start sequence, when the first WAL holds only
// batches that take no sequence number, for example an empty WriteBatch. In
// this test, the first write of the DB is an empty WriteBatch, so both WALs
// start at 1. The WAL list looks like this (the file numbers are only an
// example):
//
//   WAL file   start sequence   holds
//   4          1                an empty WriteBatch
//   8          1                writes 1-3
//
// WalManager::RetainProbableWalFiles() takes the last WAL that has writes and
// starts at or below the target, so the read starts at WAL 8 for every target
// and never opens WAL 4. The test checks this by counting the opens of WAL 4.
// GetUpdatesSince() must also start at the target and not return writes below
// it.
TEST_F(DBWalIteratorTest, StartsAtTargetAfterWalsWithEqualStartSequence) {
  auto fail_open_fs = std::make_shared<FailOpenFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fail_open_env(
      new CompositeEnvWrapper(env_, fail_open_fs));
  Options options = OptionsForLogIterTest();
  options.env = fail_open_env.get();
  DestroyAndReopen(options);
  // Close the DB before fail_open_env is freed, also when an assertion fails.
  const Defer close_db([this]() { Close(); });
  const uint64_t empty_batch_wal = dbfull()->TEST_GetCurrentLogNumber();
  WriteBatch empty_batch;
  ASSERT_OK(dbfull()->Write(WriteOptions(), &empty_batch));
  // The reopen creates a new WAL. A WAL switch in a running DB needs a
  // memtable with data, which the empty batch does not add.
  Reopen(options);
  const uint64_t last_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(last_wal, empty_batch_wal);
  ASSERT_OK(Put("key1", "v"));  // seq 1
  ASSERT_OK(Put("key2", "v"));  // seq 2
  ASSERT_OK(Put("key3", "v"));  // seq 3
  // The reopen moved WAL 4 to the archive (WAL_ttl_seconds is set).
  fail_open_fs->Watch(ArchivedLogFileName(dbname_, empty_batch_wal));
  // This listing opens WAL 4 and caches its start sequence, because WAL 4
  // holds a write batch. Later listings then do not open WAL 4.
  ASSERT_EQ(1U, ListedStartSequence(empty_batch_wal));
  ASSERT_EQ(1U, ListedStartSequence(last_wal));
  const int opens_after_listing = fail_open_fs->NumOpens();
  ASSERT_EQ(1, opens_after_listing);

  for (SequenceNumber start = 1; start <= 3; ++start) {
    SCOPED_TRACE("start=" + std::to_string(start));
    ASSERT_NO_FATAL_FAILURE(ExpectUpdatesFrom(start, /*last=*/3));
    // The read started at WAL 8, so WAL 4 was not opened.
    ASSERT_EQ(opens_after_listing, fail_open_fs->NumOpens());
  }
}

// With manual_wal_flush, a WAL that the listing gives as having no writes can
// get writes after GetUpdatesSince(), also writes below the target. Then
// Next() reads batches below the target in a file after the first. With WAL
// compression and archiving, the WAL list in this test is (the file numbers
// are only an example):
//
//   WAL file   type       start sequence   holds
//   4          archived   1 (placeholder)  no writes
//   5          live       1 (placeholder)  no writes yet; writes 1-3 are in
//                                          the WAL buffer
//
// No listed WAL has writes, so WalManager::RetainProbableWalFiles() starts at
// WAL 4. The iterator from target 2 is not valid. After FlushWAL(), writes 1-3
// reach WAL 5, and Next() must drop write 1 there and return write 2, then
// write 3.
TEST_F(DBWalIteratorTest, NextDropsBelowTargetBatchesInLaterFile) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  Options options = OptionsForLogIterTest();
  options.wal_compression = kZSTD;
  options.manual_wal_flush = true;
  DestroyAndReopen(options);
  const uint64_t no_write_wal = dbfull()->TEST_GetCurrentLogNumber();
  // The reopen archives the first WAL, which got no writes.
  Reopen(options);
  const uint64_t live_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(Put("key1", "v"));  // seq 1, in the WAL buffer only
  ASSERT_OK(Put("key2", "v"));  // seq 2, in the WAL buffer only
  ASSERT_OK(Put("key3", "v"));  // seq 3, in the WAL buffer only
  VectorWalPtr wals;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wals));
  ASSERT_EQ(2U, wals.size());
  ASSERT_EQ(no_write_wal, wals[0]->LogNumber());
  ASSERT_EQ(kArchivedLogFile, wals[0]->Type());
  ASSERT_EQ(live_wal, wals[1]->LogNumber());
  ASSERT_EQ(kAliveLogFile, wals[1]->Type());

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(2, &iter));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));  // writes 1-3 reach WAL 5
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(2U, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(3U, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

// The target sequence can be missing from every WAL, for example because it
// was written without the WAL. GetUpdatesSince() then returns OK and an
// iterator that is not valid, with or without WAL compression. With WAL
// compression, the WAL list is the archived WAL with writes 1-2 and the current
// WAL with no writes, so the iterator reads past the first WAL before it finds
// that no file holds the target.
TEST_F(DBWalIteratorTest, TargetWrittenWithoutWal) {
  for (const CompressionType wal_compression : {kNoCompression, kZSTD}) {
    if (!StreamingCompressionTypeSupported(wal_compression)) {
      continue;
    }
    SCOPED_TRACE("wal_compression=" + std::to_string(wal_compression));
    Options options = OptionsForLogIterTest();
    options.wal_compression = wal_compression;
    DestroyAndReopen(options);
    WriteOptions no_wal;
    no_wal.disableWAL = true;
    ASSERT_OK(Put("key1", "v"));          // seq 1
    ASSERT_OK(Put("key2", "v"));          // seq 2
    ASSERT_OK(Put("key3", "v", no_wal));  // seq 3, not in the WAL
    ASSERT_OK(Flush());

    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    // A new iterator from the same target returns the next write.
    ASSERT_OK(Put("key4", "v"));  // seq 4
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(4U, iter->GetBatch().sequence);
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

// An iterator from GetUpdatesSince() that has not found its target yet (not
// valid, status OK) is polled with Next(). Each Next() seeks to the target
// again. In this test the target, sequence 3, was written without the WAL, so
// the next write that the iterator can return is sequence 4. The test checks
// two cases:
// - Writes 4 and 5 go to a WAL that the iterator lists. Next() returns write
//   4, then write 5, and then the iterator is caught up. With WAL compression
//   and a flush before GetUpdatesSince(), the list has two WALs (the WAL with
//   writes 1-2 and the new WAL with no writes), so the seek must walk the list
//   from its first WAL again.
// - Writes 4 and 5 go to a WAL that the iterator does not list, because a
//   flush switched to a new WAL after GetUpdatesSince(). Next() ends the run
//   with TryAgain, so that the caller builds a new iterator.
TEST_F(DBWalIteratorTest, NextBeforeTargetIsFound) {
  struct Case {
    CompressionType wal_compression;
    bool flush_before_iterator;
    bool flush_after_iterator;
  };
  for (const Case& c :
       {Case{kNoCompression, false, false}, Case{kZSTD, false, false},
        Case{kZSTD, true, false}, Case{kNoCompression, false, true},
        Case{kZSTD, false, true}}) {
    if (!StreamingCompressionTypeSupported(c.wal_compression)) {
      continue;
    }
    SCOPED_TRACE(
        "wal_compression=" + std::to_string(c.wal_compression) +
        " flush_before_iterator=" + std::to_string(c.flush_before_iterator) +
        " flush_after_iterator=" + std::to_string(c.flush_after_iterator));
    Options options = OptionsForLogIterTest();
    options.wal_compression = c.wal_compression;
    DestroyAndReopen(options);
    WriteOptions no_wal;
    no_wal.disableWAL = true;
    ASSERT_OK(Put("key1", "v"));          // seq 1
    ASSERT_OK(Put("key2", "v"));          // seq 2
    ASSERT_OK(Put("key3", "v", no_wal));  // seq 3, not in the WAL
    if (c.flush_before_iterator) {
      // The new WAL has no writes, so it gets the placeholder start sequence 1
      // and is listed after the WAL with writes 1-2.
      ASSERT_OK(Flush());
      ASSERT_EQ(1U, ListedStartSequence(dbfull()->TEST_GetCurrentLogNumber()));
    }

    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    if (c.flush_after_iterator) {
      // Writes 4 and 5 go to a WAL that the iterator does not list.
      ASSERT_OK(Flush());
    }
    ASSERT_OK(Put("key4", "v"));  // seq 4
    ASSERT_OK(Put("key5", "v"));  // seq 5

    iter->Next();
    if (c.flush_after_iterator) {
      ASSERT_FALSE(iter->Valid());
      ASSERT_EQ(Status::Code::kTryAgain, iter->status().code());
      // A new iterator returns writes 4 and 5.
      ASSERT_NO_FATAL_FAILURE(ExpectUpdatesFrom(4, /*last=*/5));
      continue;
    }
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    ASSERT_EQ(4U, iter->GetBatch().sequence);
    iter->Next();
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    ASSERT_EQ(5U, iter->GetBatch().sequence);
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

// With WAL compression, a WAL with no writes gets the placeholder start
// sequence 1 in the WAL list. The current WAL right after a switch is such a
// WAL. After it gets its first write, the list must report its real start
// sequence, even if an earlier listing saw the placeholder.
TEST_F(DBWalIteratorTest, WalStartSequenceAfterFirstWrite) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  Options options = OptionsForLogIterTest();
  options.wal_compression = kZSTD;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key1", "v"));  // seq 1
  ASSERT_OK(Put("key2", "v"));  // seq 2
  // The flush switches to a new WAL, which has no writes yet.
  ASSERT_OK(Flush());
  const uint64_t wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_EQ(1U, ListedStartSequence(wal));
  for (SequenceNumber start = 1; start <= 2; ++start) {
    ASSERT_NO_FATAL_FAILURE(ExpectUpdatesFrom(start, /*last=*/2));
  }

  ASSERT_OK(Put("key3", "v"));  // seq 3, the first write in the WAL
  ASSERT_OK(dbfull()->TEST_SwitchWAL());
  ASSERT_GT(dbfull()->TEST_GetCurrentLogNumber(), wal);
  ASSERT_OK(Put("key4", "v"));  // seq 4
  ASSERT_EQ(3U, ListedStartSequence(wal));
  for (SequenceNumber start = 1; start <= 4; ++start) {
    ASSERT_NO_FATAL_FAILURE(ExpectUpdatesFrom(start, /*last=*/4));
  }
}

// A point-in-time recovery (the default WALRecoveryMode) can stop in a WAL that
// is not the last one. The later WALs are not replayed, but with WAL archiving
// they stay listed, and new writes reuse their sequence numbers in a newer WAL
// that starts lower. In this test (the file numbers are only an example), the
// WAL list after recovery looks like this:
//
//   WAL file   start sequence   holds
//   4          1                writes 1-9 (write 10 is cut off)
//   8          11               writes 11-20, which recovery discarded
//   10         10               an empty batch at 10, then the new writes
//
// A crash can leave WAL 4 cut off in a record while WAL 8 survives, when only
// part of WAL 4 was synced. The test cuts the file by hand to get the same
// state. GetUpdatesSince() from every target in 10-29 must return the new
// writes, not the discarded ones.
//
// The test runs twice. In the first run, the new writes 10-29 all go to WAL
// 10. In the second run, the new write 10 skips the WAL (disableWAL), and only
// writes 11-29 go to WAL 10. WAL 10 still starts at 10, because DB::Open()
// writes an empty batch with sequence 10 to it after the recovery. Without
// that batch, WAL 10 would start at 11, and target 10 would return the
// discarded write 11 from WAL 8.
TEST_F(DBWalIteratorTest, GetUpdatesSinceAfterPointInTimeRecovery) {
  for (const bool first_write_without_wal : {false, true}) {
    SCOPED_TRACE("first_write_without_wal=" +
                 std::to_string(first_write_without_wal));
    Options options = OptionsForLogIterTest();
    options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
    // Keep both WALs alive, so that the recovery below reads both.
    options.avoid_flush_during_recovery = true;
    options.avoid_flush_during_shutdown = true;
    DestroyAndReopen(options);
    for (int i = 1; i <= 10; ++i) {
      ASSERT_OK(Put("old_" + std::to_string(i), "v"));  // seq 1-10
    }
    const uint64_t cut_wal = dbfull()->TEST_GetCurrentLogNumber();
    Reopen(options);
    const uint64_t discarded_wal = dbfull()->TEST_GetCurrentLogNumber();
    ASSERT_GT(discarded_wal, cut_wal);
    for (int i = 11; i <= 20; ++i) {
      ASSERT_OK(Put("old_" + std::to_string(i), "v"));  // seq 11-20
    }
    Close();

    // Cut the last record (write 10) of the first WAL. Recovery then stops
    // after write 9. The next WAL starts at 11, not 10, so recovery does not
    // replay it.
    const std::string cut_wal_name = LogFileName(dbname_, cut_wal);
    uint64_t cut_wal_size = 0;
    ASSERT_OK(env_->GetFileSize(cut_wal_name, &cut_wal_size));
    ASSERT_OK(test::TruncateFile(env_, cut_wal_name, cut_wal_size - 1));
    options.avoid_flush_during_recovery = false;
    Reopen(options);
    ASSERT_EQ(9U, dbfull()->GetLatestSequenceNumber());
    const uint64_t new_wal = dbfull()->TEST_GetCurrentLogNumber();
    constexpr SequenceNumber kFirstNewSeq = 10;
    constexpr SequenceNumber kLastSeq = 29;
    WriteOptions no_wal;
    no_wal.disableWAL = true;
    for (SequenceNumber seq = kFirstNewSeq; seq <= kLastSeq; ++seq) {
      const bool skip_wal = first_write_without_wal && seq == kFirstNewSeq;
      ASSERT_OK(Put("new_" + std::to_string(seq) + "_", "v",
                    skip_wal ? no_wal : WriteOptions()));
    }
    ASSERT_EQ(kLastSeq, dbfull()->GetLatestSequenceNumber());
    ASSERT_EQ(1U, ListedStartSequence(cut_wal));
    ASSERT_EQ(11U, ListedStartSequence(discarded_wal));
    ASSERT_EQ(kFirstNewSeq, ListedStartSequence(new_wal));

    // The first new write in the WAL.
    const SequenceNumber first_wal_seq =
        first_write_without_wal ? kFirstNewSeq + 1 : kFirstNewSeq;
    for (SequenceNumber target = kFirstNewSeq; target <= kLastSeq; ++target) {
      SCOPED_TRACE("target=" + std::to_string(target));
      std::unique_ptr<WalIterator> iter;
      ASSERT_OK(dbfull()->GetUpdatesSince(target, &iter));
      SequenceNumber expected_seq = std::max(target, first_wal_seq);
      for (; iter->Valid(); iter->Next()) {
        BatchResult batch = iter->GetBatch();
        ASSERT_EQ(expected_seq, batch.sequence);
        // The batch must be the new write, not the discarded write with the
        // same sequence number.
        ASSERT_NE(std::string::npos,
                  batch.writeBatchPtr->Data().find(
                      "new_" + std::to_string(expected_seq) + "_"));
        ++expected_seq;
      }
      ASSERT_OK(iter->status());
      ASSERT_EQ(kLastSeq + 1, expected_seq);
    }
  }
}

// A point-in-time recovery can also replay no write at all, when the first
// record of the DB's first WAL is cut off. DB::Open() then writes no empty
// batch to the new WAL. The new WAL gets its real start sequence 1 from the
// first new write, which goes to the WAL in this test. In this test (the file
// numbers are only an example), the WAL list after the new writes looks like
// this:
//
//   WAL file   start sequence   holds
//   8          2                writes 2-5, which recovery discarded
//   12         1                the new writes 1-8
//
// The WAL with the cut write 1 is not listed, because it holds no complete
// record. GetUpdatesSince() from every target must start at WAL 12 and return
// the new writes. A scan that skips every WAL with start sequence 1 starts at
// WAL 8 for targets 1-5 and returns the discarded writes. The case where the
// first new writes skip the WAL is a known gap (see
// WalManager::RetainProbableWalFiles()).
TEST_F(DBWalIteratorTest, GetUpdatesSinceAfterRecoveryWithNoReplayedWrite) {
  Options options = OptionsForLogIterTest();
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  // Keep both WALs alive, so that the recovery below reads both.
  options.avoid_flush_during_recovery = true;
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("old_1", "v"));  // seq 1
  const uint64_t cut_wal = dbfull()->TEST_GetCurrentLogNumber();
  Reopen(options);
  const uint64_t discarded_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(discarded_wal, cut_wal);
  for (int i = 2; i <= 5; ++i) {
    ASSERT_OK(Put("old_" + std::to_string(i), "v"));  // seq 2-5
  }
  Close();

  // Cut the only record (write 1) of the first WAL. Recovery then replays no
  // write, and does not replay the next WAL either.
  const std::string cut_wal_name = LogFileName(dbname_, cut_wal);
  uint64_t cut_wal_size = 0;
  ASSERT_OK(env_->GetFileSize(cut_wal_name, &cut_wal_size));
  ASSERT_OK(test::TruncateFile(env_, cut_wal_name, cut_wal_size - 1));
  options.avoid_flush_during_recovery = false;
  Reopen(options);
  ASSERT_EQ(0U, dbfull()->GetLatestSequenceNumber());
  const uint64_t new_wal = dbfull()->TEST_GetCurrentLogNumber();
  constexpr SequenceNumber kLastSeq = 8;
  for (SequenceNumber seq = 1; seq <= kLastSeq; ++seq) {
    ASSERT_OK(Put("new_" + std::to_string(seq) + "_", "v"));
  }
  ASSERT_EQ(2U, ListedStartSequence(discarded_wal));
  ASSERT_EQ(1U, ListedStartSequence(new_wal));

  for (SequenceNumber target = 1; target <= kLastSeq; ++target) {
    SCOPED_TRACE("target=" + std::to_string(target));
    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(dbfull()->GetUpdatesSince(target, &iter));
    SequenceNumber expected_seq = target;
    for (; iter->Valid(); iter->Next()) {
      BatchResult batch = iter->GetBatch();
      ASSERT_EQ(expected_seq, batch.sequence);
      // The batch must be the new write, not the discarded write with the
      // same sequence number.
      ASSERT_NE(std::string::npos,
                batch.writeBatchPtr->Data().find(
                    "new_" + std::to_string(expected_seq) + "_"));
      ++expected_seq;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kLastSeq + 1, expected_seq);
  }
}

// Without WAL archiving, a flush deletes the WAL with the writes, and the new
// WAL has no writes, so GetUpdatesSince() lists no WAL. It returns OK and an
// iterator that is not valid. Next() then has no file to read, and must end
// the run with TryAgain, because the DB has written past the iterator.
TEST_F(DBWalIteratorTest, NextWithNoWalListed) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("key1", "v"));  // seq 1
  ASSERT_OK(Flush());
  VectorWalPtr wals;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wals));
  ASSERT_TRUE(wals.empty());

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(1, &iter));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_EQ(Status::Code::kTryAgain, iter->status().code());
}

// An iterator that has not found its target reopens the listed WAL files on
// every Next(). With WAL compression and archiving, the WAL list in this test
// is three WALs (the file numbers are only an example):
//
//   WAL file   type       start sequence   holds
//   4          archived   1                writes 1-2
//   5          archived   1 (placeholder)  no writes
//   7          live       1 (placeholder)  no writes
//
// The target, write 3, was written without the WAL. Between GetUpdatesSince()
// and Next(), the archive purge deletes WAL 4, WAL 5 or both (the test deletes
// the files by hand). This covers the first file of the seek and a later file.
// An archived WAL never changes and the first seek already read it, so Next()
// reads a missing archived WAL as empty and reads the other listed files. It
// finds no batch at or after the target, so it ends the run with TryAgain, not
// with an I/O error.
TEST_F(DBWalIteratorTest, NextAfterArchivedWalIsPurged) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  struct Case {
    bool delete_no_write_wal;
    bool delete_write_wal;
  };
  for (const Case& c :
       {Case{true, false}, Case{false, true}, Case{true, true}}) {
    SCOPED_TRACE(
        "delete_no_write_wal=" + std::to_string(c.delete_no_write_wal) +
        " delete_write_wal=" + std::to_string(c.delete_write_wal));
    Options options = OptionsForLogIterTest();
    options.wal_compression = kZSTD;
    DestroyAndReopen(options);
    const uint64_t write_wal = dbfull()->TEST_GetCurrentLogNumber();
    ASSERT_OK(Put("key1", "v"));  // seq 1
    ASSERT_OK(Put("key2", "v"));  // seq 2
    // This reopen keeps the WAL with writes 1-2 and creates a WAL with no
    // writes.
    Options keep_wals = options;
    keep_wals.avoid_flush_during_recovery = true;
    keep_wals.avoid_flush_during_shutdown = true;
    Reopen(keep_wals);
    const uint64_t no_write_wal = dbfull()->TEST_GetCurrentLogNumber();
    // This reopen flushes the recovered writes and archives both WALs.
    Reopen(options);
    WriteOptions no_wal;
    no_wal.disableWAL = true;
    ASSERT_OK(Put("key3", "v", no_wal));  // seq 3, not in the WAL
    VectorWalPtr wals;
    ASSERT_OK(dbfull()->GetSortedWalFiles(wals));
    ASSERT_EQ(3U, wals.size());
    ASSERT_EQ(write_wal, wals[0]->LogNumber());
    ASSERT_EQ(kArchivedLogFile, wals[0]->Type());
    ASSERT_EQ(no_write_wal, wals[1]->LogNumber());
    ASSERT_EQ(kArchivedLogFile, wals[1]->Type());

    std::unique_ptr<WalIterator> iter;
    // The listing above cached the start sequences of both archived WALs.
    // GetUpdatesSince() reads them from the cache, which must keep the mark of
    // the WAL with no writes, so that the search does not start at it.
    ASSERT_OK(dbfull()->GetUpdatesSince(1, &iter));
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    ASSERT_EQ(1U, iter->GetBatch().sequence);
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    if (c.delete_no_write_wal) {
      ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, no_write_wal)));
    }
    if (c.delete_write_wal) {
      ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, write_wal)));
    }
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(Status::Code::kTryAgain, iter->status().code())
        << iter->status().ToString();

    // A new iterator from the same target returns the next write.
    ASSERT_OK(Put("key4", "v"));  // seq 4
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
    ASSERT_EQ(4U, iter->GetBatch().sequence);
  }
}

// With manual_wal_flush, the target can be in the WAL buffer when
// GetUpdatesSince() runs, and reach the live WAL file later. So a WAL file that
// the listing gave as live can get the target after the first seek. The test
// checks two cases:
// - The WAL is moved to the archive. Next() finds it there and returns the
//   target.
// - The WAL is moved to the archive and then deleted (the test deletes the
//   file by hand, as the archive purge would). Next() must keep the error,
//   because the lost file can hold the target. TryAgain would make the caller
//   build a new iterator, which silently starts after the target.
TEST_F(DBWalIteratorTest, NextAfterLiveWalIsLost) {
  for (const bool delete_wal : {false, true}) {
    SCOPED_TRACE("delete_wal=" + std::to_string(delete_wal));
    Options options = OptionsForLogIterTest();
    options.manual_wal_flush = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("key1", "v"));  // seq 1
    ASSERT_OK(Put("key2", "v"));  // seq 2
    ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));
    ASSERT_OK(Put("key3", "v"));  // seq 3, in the WAL buffer only
    const uint64_t wal = dbfull()->TEST_GetCurrentLogNumber();

    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));  // write 3 reaches the WAL
    // The flush switches to a new WAL. The purge after the flush moves the old
    // WAL to the archive. Flush() can return before that purge, so the test
    // waits for the background work.
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(env_->FileExists(ArchivedLogFileName(dbname_, wal)));
    if (delete_wal) {
      ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, wal)));
    }
    iter->Next();
    if (delete_wal) {
      ASSERT_FALSE(iter->Valid());
      ASSERT_TRUE(iter->status().IsPathNotFound()) << iter->status().ToString();
    } else {
      ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
      ASSERT_EQ(3U, iter->GetBatch().sequence);
    }
  }
}

// A missing archived WAL is read as empty only when the listing gave it as
// archived. In this test, the WAL list at GetUpdatesSince() is the archived WAL
// with writes 1-2 and the live WAL, which has no writes yet. With
// manual_wal_flush, the target, write 3, is still in the WAL buffer, and
// reaches the live WAL after GetUpdatesSince(). A flush then archives that WAL,
// and the archive purge deletes both WALs (the test deletes the files by hand).
// Next() reads the archived WAL as empty, but must keep the error for the WAL
// that was listed as live, because that WAL held the target. TryAgain would
// make the caller build a new iterator, which silently starts after the target.
TEST_F(DBWalIteratorTest, NextAfterArchivedAndLiveWalsArePurged) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  Options options = OptionsForLogIterTest();
  options.wal_compression = kZSTD;
  options.manual_wal_flush = true;
  DestroyAndReopen(options);
  const uint64_t archived_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(Put("key1", "v"));  // seq 1
  ASSERT_OK(Put("key2", "v"));  // seq 2
  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));
  // The reopen archives the WAL with writes 1-2.
  Reopen(options);
  const uint64_t live_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(Put("key3", "v"));  // seq 3, in the WAL buffer only
  VectorWalPtr wals;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wals));
  ASSERT_EQ(2U, wals.size());
  ASSERT_EQ(archived_wal, wals[0]->LogNumber());
  ASSERT_EQ(kArchivedLogFile, wals[0]->Type());
  ASSERT_EQ(live_wal, wals[1]->LogNumber());
  ASSERT_EQ(kAliveLogFile, wals[1]->Type());

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));  // write 3 reaches the WAL
  // The flush switches to a new WAL. The purge after the flush moves the old
  // WAL to the archive. Flush() can return before that purge, so the test
  // waits for the background work.
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("key4", "v"));  // seq 4
  ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, archived_wal)));
  ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, live_wal)));
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsPathNotFound()) << iter->status().ToString();
  // The error must come from the WAL that was listed as live. The iterator
  // looks for that WAL in the archive last, so the error names its archived
  // file name. An error for the WAL listed as archived would mean that the
  // seek did not read the missing archived WAL as empty.
  ASSERT_NE(std::string::npos, iter->status().ToString().find(
                                   ArchivedLogFileName(dbname_, live_wal)))
      << iter->status().ToString();
}

// After a re-seek reads a missing archived WAL as empty, it reads the next
// listed files and can find the target there. In this test, the WAL list at
// GetUpdatesSince() is the archived WAL with writes 1-2 and the live WAL, which
// has no writes yet. With manual_wal_flush, the target, write 3, is still in
// the WAL buffer, and reaches the live WAL after GetUpdatesSince(). The archive
// purge then deletes only the archived WAL (the test deletes the file by hand).
// Next() must return write 3, then write 4, and then be caught up.
TEST_F(DBWalIteratorTest, NextFindsTargetAfterArchivedWalIsPurged) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  Options options = OptionsForLogIterTest();
  options.wal_compression = kZSTD;
  options.manual_wal_flush = true;
  DestroyAndReopen(options);
  const uint64_t archived_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(Put("key1", "v"));  // seq 1
  ASSERT_OK(Put("key2", "v"));  // seq 2
  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));
  // The reopen archives the WAL with writes 1-2.
  Reopen(options);
  const uint64_t live_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(Put("key3", "v"));  // seq 3, in the WAL buffer only
  VectorWalPtr wals;
  ASSERT_OK(dbfull()->GetSortedWalFiles(wals));
  ASSERT_EQ(2U, wals.size());
  ASSERT_EQ(archived_wal, wals[0]->LogNumber());
  ASSERT_EQ(kArchivedLogFile, wals[0]->Type());
  ASSERT_EQ(live_wal, wals[1]->LogNumber());
  ASSERT_EQ(kAliveLogFile, wals[1]->Type());

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  ASSERT_OK(Put("key4", "v"));  // seq 4
  // Writes 3 and 4 reach the live WAL.
  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));
  ASSERT_OK(env_->DeleteFile(ArchivedLogFileName(dbname_, archived_wal)));
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(3U, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_TRUE(iter->Valid()) << iter->status().ToString();
  ASSERT_EQ(4U, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

// Errors when a listed archived WAL cannot be opened. The WAL list is the
// archived WAL with writes 1-2 and the current WAL with no writes, and the
// target, sequence 3, was written without the WAL, so the iterator starts at
// the archived WAL and does not find the target. The test checks that:
// - The first seek, inside GetUpdatesSince(), returns the error when the
//   archived WAL is missing.
// - The seek that Next() runs keeps an I/O error that is not a missing file.
TEST_F(DBWalIteratorTest, ArchivedWalOpenErrors) {
  if (!StreamingCompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD WAL compression not supported");
    return;
  }
  auto fail_open_fs = std::make_shared<FailOpenFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fail_open_env(
      new CompositeEnvWrapper(env_, fail_open_fs));
  Options options = OptionsForLogIterTest();
  options.env = fail_open_env.get();
  options.wal_compression = kZSTD;
  DestroyAndReopen(options);
  // Close the DB before fail_open_env is freed, also when an assertion fails.
  const Defer close_db([this]() { Close(); });
  const uint64_t archived_wal = dbfull()->TEST_GetCurrentLogNumber();
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(Put("key1", "v"));          // seq 1
  ASSERT_OK(Put("key2", "v"));          // seq 2
  ASSERT_OK(Put("key3", "v", no_wal));  // seq 3, not in the WAL
  ASSERT_OK(Flush());
  fail_open_fs->Watch(ArchivedLogFileName(dbname_, archived_wal));
  // This listing caches the start sequence of the archived WAL. A second
  // listing then does not open the file, so the listing inside
  // GetUpdatesSince() does not open it either. So the error below comes from
  // the first seek, and not from the listing.
  ASSERT_EQ(1U, ListedStartSequence(archived_wal));
  const int opens_after_first_listing = fail_open_fs->NumOpens();
  ASSERT_EQ(1U, ListedStartSequence(archived_wal));
  ASSERT_EQ(opens_after_first_listing, fail_open_fs->NumOpens());

  // The first seek keeps the error of a missing archived WAL.
  fail_open_fs->FailOpen(IOStatus::PathNotFound("missing"));
  std::unique_ptr<WalIterator> iter;
  Status s = dbfull()->GetUpdatesSince(3, &iter);
  ASSERT_TRUE(s.IsPathNotFound()) << s.ToString();
  // The error comes from the one failed open of the archived WAL.
  ASSERT_EQ(opens_after_first_listing + 1, fail_open_fs->NumOpens());
  fail_open_fs->Disarm();

  // The seek in Next() keeps an I/O error that is not a missing file.
  ASSERT_OK(dbfull()->GetUpdatesSince(3, &iter));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  fail_open_fs->FailOpen(IOStatus::IOError("injected"));
  iter->Next();
  fail_open_fs->Disarm();
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsIOError()) << iter->status().ToString();
  ASSERT_FALSE(iter->status().IsPathNotFound());
}

// A WAL missing from the history, as one deleted once its role as a WAL
// ends: in the middle of the requested range, the run ends at the gap it
// leaves; at the requested start, the iterator silently starts at the next
// available batch (after logging that the start sequence was not found).
TEST_F(DBWalIteratorTest, MissingWalInHistory) {
  Options options = OptionsForLogIterTest();
  DestroyAndReopen(options);
  // Sequence numbers 1, 2 and 3, each in its own WAL, archived by the flush.
  for (int i = 1; i <= 3; ++i) {
    ASSERT_OK(Put(Key(i), DummyString(16)));
    ASSERT_OK(Flush());
  }
  VectorWalPtr wals;
  ASSERT_OK(db_->GetSortedWalFiles(wals));
  std::string missing;
  for (const std::unique_ptr<WalFile>& wal : wals) {
    if (wal->StartSequence() == 2) {
      missing = dbname_ + wal->PathName();
    }
  }
  ASSERT_FALSE(missing.empty());
  ASSERT_OK(env_->DeleteFile(missing));

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(dbfull()->GetUpdatesSince(1, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->GetBatch().sequence, 1U);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_EQ(iter->status().code(), Status::Code::kNotFound);
  ASSERT_EQ(iter->status().ToString(), "NotFound: Gap in sequence numbers");

  ASSERT_OK(dbfull()->GetUpdatesSince(2, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->GetBatch().sequence, 3U);
}
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
