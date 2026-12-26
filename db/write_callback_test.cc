//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#include "db/write_callback.h"

#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/post_memtable_callback.h"
#include "db/write_batch_internal.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/listener.h"
#include "rocksdb/statistics.h"
#include "rocksdb/user_write_callback.h"
#include "rocksdb/write_batch.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/cast_util.h"
#include "util/random.h"

using std::string;

namespace ROCKSDB_NAMESPACE {

class WriteCallbackTest : public testing::Test {
 public:
  string dbname;

  WriteCallbackTest() {
    dbname = test::PerThreadDBPath("write_callback_testdb");
  }
};

class WriteCallbackTestWriteCallback1 : public WriteCallback {
 public:
  bool was_called = false;

  Status Callback(DB* db) override {
    was_called = true;

    // Make sure db is a DBImpl
    DBImpl* db_impl = dynamic_cast<DBImpl*>(db);
    if (db_impl == nullptr) {
      return Status::InvalidArgument("");
    }

    return Status::OK();
  }

  bool AllowWriteBatching() override { return true; }
};

class WriteCallbackTestWriteCallback2 : public WriteCallback {
 public:
  Status Callback(DB* /*db*/) override { return Status::Busy(); }
  bool AllowWriteBatching() override { return true; }
};

class MockWriteCallback : public WriteCallback {
 public:
  bool should_fail_ = false;
  bool allow_batching_ = false;
  std::atomic<bool> was_called_{false};

  MockWriteCallback() = default;

  MockWriteCallback(const MockWriteCallback& other) {
    should_fail_ = other.should_fail_;
    allow_batching_ = other.allow_batching_;
    was_called_.store(other.was_called_.load());
  }

  Status Callback(DB* /*db*/) override {
    was_called_.store(true);
    if (should_fail_) {
      return Status::Busy();
    } else {
      return Status::OK();
    }
  }

  bool AllowWriteBatching() override { return allow_batching_; }
};

class MockUserWriteCallback : public UserWriteCallback {
 public:
  std::atomic<bool> write_enqueued_{false};
  std::atomic<bool> wal_write_done_{false};

  MockUserWriteCallback() = default;

  MockUserWriteCallback(const MockUserWriteCallback& other) {
    write_enqueued_.store(other.write_enqueued_.load());
    wal_write_done_.store(other.wal_write_done_.load());
  }

  void OnWriteEnqueued() override { write_enqueued_.store(true); }

  void OnWalWriteFinish() override { wal_write_done_.store(true); }

  void Reset() {
    write_enqueued_.store(false);
    wal_write_done_.store(false);
  }
};

#if !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)
class WriteCallbackPTest
    : public WriteCallbackTest,
      public ::testing::WithParamInterface<
          std::tuple<bool, bool, bool, bool, bool, bool, bool>> {
 public:
  WriteCallbackPTest() {
    std::tie(unordered_write_, seq_per_batch_, two_queues_, allow_parallel_,
             allow_batching_, enable_WAL_, enable_pipelined_write_) =
        GetParam();
  }

 protected:
  bool unordered_write_ = false;
  bool seq_per_batch_ = false;
  bool two_queues_ = false;
  bool allow_parallel_ = false;
  bool allow_batching_ = false;
  bool enable_WAL_ = false;
  bool enable_pipelined_write_ = false;
};

TEST_P(WriteCallbackPTest, WriteWithCallbackTest) {
  struct WriteOP {
    WriteOP(bool should_fail = false) { callback_.should_fail_ = should_fail; }

    void Put(const string& key, const string& val) {
      kvs_.emplace_back(key, val);
      ASSERT_OK(write_batch_.Put(key, val));
    }

    void Clear() {
      kvs_.clear();
      write_batch_.Clear();
      callback_.was_called_.store(false);
      user_write_cb_.Reset();
    }

    MockWriteCallback callback_;
    MockUserWriteCallback user_write_cb_;
    WriteBatch write_batch_;
    std::vector<std::pair<string, string>> kvs_;
  };

  // In each scenario we'll launch multiple threads to write.
  // The size of each array equals to number of threads, and
  // each boolean in it denote whether callback of corresponding
  // thread should succeed or fail.
  std::vector<std::vector<WriteOP>> write_scenarios = {
      {true},
      {false},
      {false, false},
      {true, true},
      {true, false},
      {false, true},
      {false, false, false},
      {true, true, true},
      {false, true, false},
      {true, false, true},
      {true, false, false, false, false},
      {false, false, false, false, true},
      {false, false, true, false, true},
  };

  for (auto& write_group : write_scenarios) {
    Options options;
    options.create_if_missing = true;
    options.unordered_write = unordered_write_;
    options.allow_concurrent_memtable_write = allow_parallel_;
    options.enable_pipelined_write = enable_pipelined_write_;
    options.two_write_queues = two_queues_;
    // Skip unsupported combinations
    if (options.enable_pipelined_write && seq_per_batch_) {
      continue;
    }
    if (options.enable_pipelined_write && options.two_write_queues) {
      continue;
    }
    if (options.unordered_write && !options.allow_concurrent_memtable_write) {
      continue;
    }
    if (options.unordered_write && options.enable_pipelined_write) {
      continue;
    }

    ReadOptions read_options;
    std::unique_ptr<DB> db;
    DBImpl* db_impl;

    ASSERT_OK(DestroyDB(dbname, options));

    DBOptions db_options(options);
    ColumnFamilyOptions cf_options(options);
    std::vector<ColumnFamilyDescriptor> column_families;
    column_families.emplace_back(kDefaultColumnFamilyName, cf_options);
    std::vector<ColumnFamilyHandle*> handles;
    auto open_s = DBImpl::Open(db_options, dbname, column_families, &handles,
                               &db, seq_per_batch_, true /* batch_per_txn */,
                               false /* is_retry */, nullptr /* can_retry */);
    ASSERT_OK(open_s);
    assert(handles.size() == 1);
    delete handles[0];

    db_impl = dynamic_cast<DBImpl*>(db.get());
    ASSERT_TRUE(db_impl);

    // Writers that have called JoinBatchGroup.
    std::atomic<uint64_t> threads_joining(0);
    // Writers that have linked to the queue
    std::atomic<uint64_t> threads_linked(0);
    // Writers that pass WriteThread::JoinBatchGroup:Wait sync-point.
    std::atomic<uint64_t> threads_verified(0);

    std::atomic<uint64_t> seq(db_impl->GetLatestSequenceNumber());
    ASSERT_EQ(db_impl->GetLatestSequenceNumber(), 0);

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "WriteThread::JoinBatchGroup:Start", [&](void*) {
          uint64_t cur_threads_joining = threads_joining.fetch_add(1);
          // Wait for the last joined writer to link to the queue.
          // In this way the writers link to the queue one by one.
          // This allows us to confidently detect the first writer
          // who increases threads_linked as the leader.
          while (threads_linked.load() < cur_threads_joining) {
          }
        });

    // Verification once writers call JoinBatchGroup.
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "WriteThread::JoinBatchGroup:Wait", [&](void* arg) {
          uint64_t cur_threads_linked = threads_linked.fetch_add(1);
          bool is_leader = false;
          bool is_last = false;

          // who am i
          is_leader = (cur_threads_linked == 0);
          is_last = (cur_threads_linked == write_group.size() - 1);

          // check my state
          auto* writer = static_cast<WriteThread::Writer*>(arg);

          if (is_leader) {
            ASSERT_TRUE(writer->state ==
                        WriteThread::State::STATE_GROUP_LEADER);
          } else {
            ASSERT_TRUE(writer->state == WriteThread::State::STATE_INIT);
          }

          // (meta test) the first WriteOP should indeed be the first
          // and the last should be the last (all others can be out of
          // order)
          if (is_leader) {
            ASSERT_TRUE(writer->callback->Callback(nullptr).ok() ==
                        !write_group.front().callback_.should_fail_);
          } else if (is_last) {
            ASSERT_TRUE(writer->callback->Callback(nullptr).ok() ==
                        !write_group.back().callback_.should_fail_);
          }

          threads_verified.fetch_add(1);
          // Wait here until all verification in this sync-point
          // callback finish for all writers.
          while (threads_verified.load() < write_group.size()) {
          }
        });

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "WriteThread::JoinBatchGroup:DoneWaiting", [&](void* arg) {
          // check my state
          auto* writer = static_cast<WriteThread::Writer*>(arg);

          if (!allow_batching_) {
            // no batching so everyone should be a leader
            ASSERT_TRUE(writer->state ==
                        WriteThread::State::STATE_GROUP_LEADER);
          } else if (!allow_parallel_) {
            ASSERT_TRUE(writer->state == WriteThread::State::STATE_COMPLETED ||
                        (enable_pipelined_write_ &&
                         writer->state ==
                             WriteThread::State::STATE_MEMTABLE_WRITER_LEADER));
          }
        });

    std::atomic<uint32_t> thread_num(0);
    std::atomic<char> dummy_key(0);

    // Each write thread create a random write batch and write to DB
    // with a write callback.
    std::function<void()> write_with_callback_func = [&]() {
      uint32_t i = thread_num.fetch_add(1);
      Random rnd(i);

      // leaders gotta lead
      while (i > 0 && threads_verified.load() < 1) {
      }

      // loser has to lose
      while (i == write_group.size() - 1 &&
             threads_verified.load() < write_group.size() - 1) {
      }

      auto& write_op = write_group.at(i);
      write_op.Clear();
      write_op.callback_.allow_batching_ = allow_batching_;

      // insert some keys
      for (uint32_t j = 0; j < rnd.Next() % 50; j++) {
        // grab unique key
        char my_key = dummy_key.fetch_add(1);

        string skey(5, my_key);
        string sval(10, my_key);
        write_op.Put(skey, sval);

        if (!write_op.callback_.should_fail_ && !seq_per_batch_) {
          seq.fetch_add(1);
        }
      }
      if (!write_op.callback_.should_fail_ && seq_per_batch_) {
        seq.fetch_add(1);
      }

      WriteOptions woptions;
      woptions.disableWAL = !enable_WAL_;
      woptions.sync = enable_WAL_;
      if (woptions.protection_bytes_per_key > 0) {
        ASSERT_OK(WriteBatchInternal::UpdateProtectionInfo(
            &write_op.write_batch_, woptions.protection_bytes_per_key));
      }
      Status s;
      if (seq_per_batch_) {
        class PublishSeqCallback : public PreReleaseCallback {
         public:
          explicit PublishSeqCallback(DBImpl* db_impl_in)
              : db_impl_(db_impl_in) {}
          Status Callback(SequenceNumber last_seq, bool /*not used*/, uint64_t,
                          size_t /*index*/, size_t /*total*/) override {
            db_impl_->SetLastPublishedSequence(last_seq);
            return Status::OK();
          }
          DBImpl* db_impl_;
        } publish_seq_callback(db_impl);
        // seq_per_batch_ requires a natural batch separator or Noop
        ASSERT_OK(WriteBatchInternal::InsertNoop(&write_op.write_batch_));
        const size_t ONE_BATCH = 1;
        s = db_impl->WriteImpl(woptions, &write_op.write_batch_,
                               &write_op.callback_, &write_op.user_write_cb_,
                               nullptr, 0, false, nullptr, ONE_BATCH,
                               two_queues_ ? &publish_seq_callback : nullptr);
      } else {
        s = db_impl->WriteWithCallback(woptions, &write_op.write_batch_,
                                       &write_op.callback_,
                                       &write_op.user_write_cb_);
      }

      ASSERT_TRUE(write_op.user_write_cb_.write_enqueued_.load());
      if (write_op.callback_.should_fail_) {
        ASSERT_TRUE(s.IsBusy());
        ASSERT_FALSE(write_op.user_write_cb_.wal_write_done_.load());
      } else {
        ASSERT_OK(s);
        if (enable_WAL_) {
          ASSERT_TRUE(write_op.user_write_cb_.wal_write_done_.load());
        } else {
          ASSERT_FALSE(write_op.user_write_cb_.wal_write_done_.load());
        }
      }
    };

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

    // do all the writes
    std::vector<port::Thread> threads;
    threads.reserve(write_group.size());
    for (uint32_t i = 0; i < write_group.size(); i++) {
      threads.emplace_back(write_with_callback_func);
    }
    for (auto& t : threads) {
      t.join();
    }

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();

    // check for keys
    string value;
    for (auto& w : write_group) {
      ASSERT_TRUE(w.callback_.was_called_.load());
      for (auto& kvp : w.kvs_) {
        if (w.callback_.should_fail_) {
          ASSERT_TRUE(db->Get(read_options, kvp.first, &value).IsNotFound());
        } else {
          ASSERT_OK(db->Get(read_options, kvp.first, &value));
          ASSERT_EQ(value, kvp.second);
        }
      }
    }

    ASSERT_EQ(seq.load(), db_impl->TEST_GetLastVisibleSequence());

    db.reset();
    ASSERT_OK(DestroyDB(dbname, options));
  }
}

INSTANTIATE_TEST_CASE_P(WriteCallbackPTest, WriteCallbackPTest,
                        ::testing::Combine(::testing::Bool(), ::testing::Bool(),
                                           ::testing::Bool(), ::testing::Bool(),
                                           ::testing::Bool(), ::testing::Bool(),
                                           ::testing::Bool()));
#endif  // !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)

TEST_F(WriteCallbackTest, WriteCallBackTest) {
  Options options;
  WriteOptions write_options;
  ReadOptions read_options;
  string value;
  std::unique_ptr<DB> db;
  DBImpl* db_impl;

  ASSERT_OK(DestroyDB(dbname, options));

  options.create_if_missing = true;
  Status s = DB::Open(options, dbname, &db);
  ASSERT_OK(s);

  db_impl = dynamic_cast<DBImpl*>(db.get());
  ASSERT_TRUE(db_impl);

  WriteBatch wb;

  ASSERT_OK(wb.Put("a", "value.a"));
  ASSERT_OK(wb.Delete("x"));

  // Test a simple Write
  s = db->Write(write_options, &wb);
  ASSERT_OK(s);

  s = db->Get(read_options, "a", &value);
  ASSERT_OK(s);
  ASSERT_EQ("value.a", value);

  // Test WriteWithCallback
  WriteCallbackTestWriteCallback1 callback1;
  WriteBatch wb2;

  ASSERT_OK(wb2.Put("a", "value.a2"));

  s = db_impl->WriteWithCallback(write_options, &wb2, &callback1);
  ASSERT_OK(s);
  ASSERT_TRUE(callback1.was_called);

  s = db->Get(read_options, "a", &value);
  ASSERT_OK(s);
  ASSERT_EQ("value.a2", value);

  // Test WriteWithCallback for a callback that fails
  WriteCallbackTestWriteCallback2 callback2;
  WriteBatch wb3;

  ASSERT_OK(wb3.Put("a", "value.a3"));

  s = db_impl->WriteWithCallback(write_options, &wb3, &callback2);
  ASSERT_NOK(s);

  s = db->Get(read_options, "a", &value);
  ASSERT_OK(s);
  ASSERT_EQ("value.a2", value);

  MockUserWriteCallback user_write_cb;
  WriteBatch wb4;
  ASSERT_OK(wb4.Put("a", "value.a4"));

  ASSERT_OK(db->WriteWithCallback(write_options, &wb4, &user_write_cb));
  ASSERT_OK(db->Get(read_options, "a", &value));
  ASSERT_EQ(value, "value.a4");
  ASSERT_TRUE(user_write_cb.write_enqueued_.load());
  ASSERT_TRUE(user_write_cb.wal_write_done_.load());

  db.reset();
  ASSERT_OK(DestroyDB(dbname, options));
}

Status WriteWithRejectingCallback(DB* db, const WriteOptions& write_options,
                                  const Slice& key, const Slice& value) {
  WriteBatch batch;
  Status s = batch.Put(key, value);
  if (!s.ok()) {
    return s;
  }
  WriteCallbackTestWriteCallback2 callback;
  return static_cast_with_check<DBImpl>(db)->WriteWithCallback(
      write_options, &batch, &callback);
}

// When a write group fails, a writer whose callback failed gets the error of
// the group too, as the leader and as a follower.
TEST_F(WriteCallbackTest, RejectedWriterInFailedGroup) {
  for (const bool pipelined : {false, true}) {
    for (const bool rejected_leads : {false, true}) {
      SCOPED_TRACE("pipelined=" + std::to_string(pipelined) +
                   " rejected_leads=" + std::to_string(rejected_leads));
      Options options;
      options.create_if_missing = true;
      options.enable_pipelined_write = pipelined;
      options.statistics = CreateDBStatistics();
      ASSERT_OK(DestroyDB(dbname, options));
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(options, dbname, &db));
      const auto good = [&] { return db->Put(WriteOptions(), "good", "v"); };
      const auto rejected = [&] {
        return WriteWithRejectingCallback(db.get(), WriteOptions(), "bad", "v");
      };
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::WriteToWAL:AfterAddRecord", [](void* arg) {
            *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
          });
      Status leader_status;
      Status follower_status;
      if (rejected_leads) {
        test::RunInOneWriteGroup(rejected, good, &leader_status,
                                 &follower_status);
      } else {
        test::RunInOneWriteGroup(good, rejected, &leader_status,
                                 &follower_status);
      }
      ASSERT_TRUE(leader_status.IsIOError()) << leader_status.ToString();
      ASSERT_TRUE(follower_status.IsIOError()) << follower_status.ToString();
      ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
      db.reset();
      ASSERT_OK(DestroyDB(dbname, options));
    }
  }
}

// Keeps the DB writable after a failed memtable insert.
class IgnoreMemTableErrorListener : public EventListener {
 public:
  void OnBackgroundError(BackgroundErrorReason reason,
                         Status* bg_error) override {
    if (reason == BackgroundErrorReason::kMemTable) {
      *bg_error = Status::OK();
    }
  }
};

// With blob direct write, the group leader writes the blobs of all writers.
// - A writer whose callback fails gets no blob, as the leader and as a
//   follower, and the blob of the other writer stays live.
// - If the group fails after its blobs were written, or if the memtable insert
//   of the group fails, they become garbage, also when the callback of the
//   leader failed.
TEST_F(WriteCallbackTest, RejectedWriterAndBlobsOfWriteGroup) {
  enum class Failure { kNone, kAfterBlobWrite, kMemtableInsert };
  for (const bool rejected_leads : {false, true}) {
    for (const Failure failure :
         {Failure::kNone, Failure::kAfterBlobWrite, Failure::kMemtableInsert}) {
      SCOPED_TRACE("rejected_leads=" + std::to_string(rejected_leads) +
                   " failure=" + std::to_string(static_cast<int>(failure)));
      Options options;
      options.create_if_missing = true;
      options.enable_blob_files = true;
      options.enable_blob_direct_write = true;
      options.min_blob_size = 100;
      // Blob direct write does not support concurrent memtable writes.
      options.allow_concurrent_memtable_write = false;
      if (failure == Failure::kMemtableInsert) {
        // The DB goes on after the failed insert, so that the flush below can
        // save the garbage count.
        options.listeners.push_back(
            std::make_shared<IgnoreMemTableErrorListener>());
      }
      options.statistics = CreateDBStatistics();
      ASSERT_OK(DestroyDB(dbname, options));
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(options, dbname, &db));
      const std::string blob_value(1000, 'b');
      const auto good = [&]() -> Status {
        WriteBatch batch;
        if (failure == Failure::kMemtableInsert) {
          // No column family has this id, so the insert stops here.
          constexpr uint32_t kUnknownColumnFamilyId = 77;
          Status s = WriteBatchInternal::Put(&batch, kUnknownColumnFamilyId,
                                             "unknown", "v");
          if (!s.ok()) {
            return s;
          }
        }
        Status s = batch.Put("good", blob_value);
        if (!s.ok()) {
          return s;
        }
        return db->Write(WriteOptions(), &batch);
      };
      const auto rejected = [&] {
        return WriteWithRejectingCallback(db.get(), WriteOptions(), "bad",
                                          blob_value);
      };
      if (failure == Failure::kAfterBlobWrite) {
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::WriteImpl:AfterBlobDirectWrite", [](void* arg) {
              *static_cast<Status*>(arg) = Status::Aborted("injected");
            });
      }
      Status leader_status;
      Status follower_status;
      if (rejected_leads) {
        test::RunInOneWriteGroup(rejected, good, &leader_status,
                                 &follower_status);
      } else {
        test::RunInOneWriteGroup(good, rejected, &leader_status,
                                 &follower_status);
      }
      const Status& good_status =
          rejected_leads ? follower_status : leader_status;
      const Status& rejected_status =
          rejected_leads ? leader_status : follower_status;
      if (failure == Failure::kAfterBlobWrite) {
        // Both writers get the error of the group.
        ASSERT_TRUE(good_status.IsAborted()) << good_status.ToString();
        ASSERT_TRUE(rejected_status.IsAborted()) << rejected_status.ToString();
      } else if (failure == Failure::kMemtableInsert) {
        ASSERT_TRUE(leader_status.IsInvalidArgument())
            << leader_status.ToString();
        // A failed serial memtable insert may not reach the followers, so the
        // good writer can return OK, and the rejected writer its own error.
        ASSERT_TRUE(
            follower_status.IsInvalidArgument() ||
            (rejected_leads ? follower_status.ok() : follower_status.IsBusy()))
            << follower_status.ToString();
        ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
      } else {
        ASSERT_OK(good_status);
        ASSERT_TRUE(rejected_status.IsBusy()) << rejected_status.ToString();
        ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
      }

      // One more live blob, because a blob file with only garbage is not added.
      ASSERT_OK(db->Put(WriteOptions(), "last", blob_value));
      ASSERT_OK(db->Flush(FlushOptions()));
      ColumnFamilyMetaData metadata;
      db->GetColumnFamilyMetaData(&metadata);
      uint64_t total_blobs = 0;
      uint64_t garbage_blobs = 0;
      for (const auto& blob_file : metadata.blob_files) {
        total_blobs += blob_file.total_blob_count;
        garbage_blobs += blob_file.garbage_blob_count;
      }
      ASSERT_EQ(2, total_blobs);
      ASSERT_EQ(failure == Failure::kNone ? 0 : 1, garbage_blobs);

      db.reset();
      ASSERT_OK(DB::Open(options, dbname, &db));
      std::string value;
      if (failure != Failure::kNone) {
        ASSERT_TRUE(db->Get(ReadOptions(), "good", &value).IsNotFound());
      } else {
        ASSERT_OK(db->Get(ReadOptions(), "good", &value));
        ASSERT_EQ(blob_value, value);
      }
      ASSERT_TRUE(db->Get(ReadOptions(), "bad", &value).IsNotFound());
      db.reset();
      ASSERT_OK(DestroyDB(dbname, options));
    }
  }
}

// If the callbacks of all writers of a group fail, no key and no blob is
// written (the WAL gets an empty batch), every writer gets the error of its own
// callback, and later writes work.
TEST_F(WriteCallbackTest, WriteGroupWithOnlyRejectedWriters) {
  Options options;
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.min_blob_size = 100;
  // Blob direct write does not support concurrent memtable writes.
  options.allow_concurrent_memtable_write = false;
  options.statistics = CreateDBStatistics();
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  const std::string blob_value(1000, 'b');
  const auto rejected = [&] {
    return WriteWithRejectingCallback(db.get(), WriteOptions(), "bad",
                                      blob_value);
  };
  const SequenceNumber sequence = db->GetLatestSequenceNumber();
  Status leader_status;
  Status follower_status;
  test::RunInOneWriteGroup(rejected, rejected, &leader_status,
                           &follower_status);
  ASSERT_TRUE(leader_status.IsBusy()) << leader_status.ToString();
  ASSERT_TRUE(follower_status.IsBusy()) << follower_status.ToString();
  ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
  ASSERT_EQ(sequence, db->GetLatestSequenceNumber());

  ASSERT_OK(db->Put(WriteOptions(), "good", blob_value));
  ASSERT_OK(db->Flush(FlushOptions()));
  ColumnFamilyMetaData metadata;
  db->GetColumnFamilyMetaData(&metadata);
  ASSERT_EQ(1, metadata.blob_files.size());
  ASSERT_EQ(1, metadata.blob_files[0].total_blob_count);
  ASSERT_EQ(0, metadata.blob_files[0].garbage_blob_count);
  db.reset();
  ASSERT_OK(DB::Open(options, dbname, &db));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "good", &value));
  ASSERT_EQ(blob_value, value);
  ASSERT_TRUE(db->Get(ReadOptions(), "bad", &value).IsNotFound());
  db.reset();
  ASSERT_OK(DestroyDB(dbname, options));
}

// A group of writes with protection bytes leaves protection info in the merged
// batch that the DB reuses. A writer whose callback fails, alone in its group,
// then writes that batch without records to the WAL. In builds with
// ASSERT_STATUS_CHECKED, this must not leave a status unchecked.
TEST_F(WriteCallbackTest, RejectedWriteAfterGroupWithProtectionInfo) {
  Options options;
  options.create_if_missing = true;
  options.statistics = CreateDBStatistics();
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  WriteOptions protected_write;
  protected_write.protection_bytes_per_key = 8;
  Status leader_status;
  Status follower_status;
  test::RunInOneWriteGroup([&] { return db->Put(protected_write, "a", "v"); },
                           [&] { return db->Put(protected_write, "b", "v"); },
                           &leader_status, &follower_status);
  ASSERT_OK(leader_status);
  ASSERT_OK(follower_status);
  ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
  ASSERT_TRUE(WriteWithRejectingCallback(db.get(), WriteOptions(), "bad", "v")
                  .IsBusy());
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "b", &value));
  ASSERT_TRUE(db->Get(ReadOptions(), "bad", &value).IsNotFound());
  db.reset();
  ASSERT_OK(DestroyDB(dbname, options));
}

// A writer gets the number of the WAL that holds its batch, also when the
// callback of the other writer in its group fails. Writer::wal_used of the
// rejected writer stays 0. Covers both functions that write the WAL record of a
// group: unordered_write uses ConcurrentWriteGroupToWAL().
TEST_F(WriteCallbackTest, WalNumberInGroupWithRejectedWriter) {
  for (const bool unordered : {false, true}) {
    for (const bool rejected_leads : {false, true}) {
      SCOPED_TRACE("unordered=" + std::to_string(unordered) +
                   " rejected_leads=" + std::to_string(rejected_leads));
      Options options;
      options.create_if_missing = true;
      options.unordered_write = unordered;
      options.statistics = CreateDBStatistics();
      ASSERT_OK(DestroyDB(dbname, options));
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(options, dbname, &db));
      auto* const db_impl = static_cast_with_check<DBImpl>(db.get());
      // Records the WAL number that each writer has when it leaves the group.
      std::atomic<uint64_t> good_wal{0};
      std::atomic<uint64_t> rejected_wal{0};
      SyncPoint::GetInstance()->SetCallBack(
          "WriteThread::ExitAsBatchGroupLeader:Start", [&](void* arg) {
            for (auto* writer : *static_cast<WriteThread::WriteGroup*>(arg)) {
              (writer->CallbackFailed() ? rejected_wal : good_wal) =
                  writer->wal_used;
            }
          });
      uint64_t good_wal_used = 0;
      const auto good = [&] {
        WriteBatch batch;
        Status s = batch.Put("good", "v");
        if (!s.ok()) {
          return s;
        }
        return db_impl->WriteImpl(WriteOptions(), &batch, /*callback=*/nullptr,
                                  /*user_write_cb=*/nullptr, &good_wal_used);
      };
      const auto rejected = [&] {
        return WriteWithRejectingCallback(db.get(), WriteOptions(), "bad", "v");
      };
      Status leader_status;
      Status follower_status;
      if (rejected_leads) {
        test::RunInOneWriteGroup(rejected, good, &leader_status,
                                 &follower_status);
      } else {
        test::RunInOneWriteGroup(good, rejected, &leader_status,
                                 &follower_status);
      }
      ASSERT_OK(rejected_leads ? follower_status : leader_status);
      ASSERT_TRUE((rejected_leads ? leader_status : follower_status).IsBusy());
      ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
      ASSERT_GT(good_wal_used, 0);
      ASSERT_EQ(good_wal_used, good_wal.load());
      ASSERT_EQ(0, rejected_wal.load());
      db.reset();
      ASSERT_OK(DestroyDB(dbname, options));
    }
  }
}

// The callback that runs after the memtable insert is called only for writers
// that wrote something.
TEST_F(WriteCallbackTest, RejectedWriterSkipsPostMemTableCallback) {
  class CountingCallback : public PostMemTableCallback {
   public:
    Status operator()(SequenceNumber /*seq*/,
                      bool /*disable_memtable*/) override {
      ++num_calls;
      return Status::OK();
    }
    std::atomic<int> num_calls{0};
  };
  for (const bool parallel : {false, true}) {
    for (const bool rejected_leads : {false, true}) {
      SCOPED_TRACE("parallel=" + std::to_string(parallel) +
                   " rejected_leads=" + std::to_string(rejected_leads));
      Options options;
      options.create_if_missing = true;
      options.allow_concurrent_memtable_write = parallel;
      options.statistics = CreateDBStatistics();
      ASSERT_OK(DestroyDB(dbname, options));
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(options, dbname, &db));
      auto* const db_impl = static_cast_with_check<DBImpl>(db.get());
      CountingCallback good_post;
      CountingCallback rejected_post;
      const auto write = [&](const Slice& key, WriteCallback* callback,
                             CountingCallback* post) {
        WriteBatch batch;
        Status s = batch.Put(key, "v");
        if (!s.ok()) {
          return s;
        }
        return db_impl->WriteImpl(
            WriteOptions(), &batch, callback, /*user_write_cb=*/nullptr,
            /*wal_used=*/nullptr, /*log_ref=*/0, /*disable_memtable=*/false,
            /*seq_used=*/nullptr, /*batch_cnt=*/0,
            /*pre_release_callback=*/nullptr, post);
      };
      const auto good = [&] { return write("good", nullptr, &good_post); };
      const auto rejected = [&] {
        WriteCallbackTestWriteCallback2 callback;
        return write("bad", &callback, &rejected_post);
      };
      Status leader_status;
      Status follower_status;
      if (rejected_leads) {
        test::RunInOneWriteGroup(rejected, good, &leader_status,
                                 &follower_status);
      } else {
        test::RunInOneWriteGroup(good, rejected, &leader_status,
                                 &follower_status);
      }
      ASSERT_OK(rejected_leads ? follower_status : leader_status);
      ASSERT_TRUE((rejected_leads ? leader_status : follower_status).IsBusy());
      ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
      ASSERT_EQ(1, good_post.num_calls.load());
      ASSERT_EQ(0, rejected_post.num_calls.load());
      db.reset();
      ASSERT_OK(DestroyDB(dbname, options));
    }
  }
}

// With unordered_write, a sync write whose WAL directory sync fails stops the
// DB, also when the callback of the group leader failed: the record of the
// other writer is in the WAL, but not in the memtable.
TEST_F(WriteCallbackTest, RejectedLeaderAndFailedWalDirSync) {
  // Fails the sync of directories while `fail_dir_sync` is set.
  class FailingDirSyncFS : public FileSystemWrapper {
   public:
    explicit FailingDirSyncFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}
    const char* Name() const override { return "FailingDirSyncFS"; }
    IOStatus NewDirectory(const std::string& name, const IOOptions& io_opts,
                          std::unique_ptr<FSDirectory>* result,
                          IODebugContext* dbg) override {
      std::unique_ptr<FSDirectory> directory;
      IOStatus io_s = target()->NewDirectory(name, io_opts, &directory, dbg);
      if (io_s.ok()) {
        result->reset(new Directory(std::move(directory), this));
      }
      return io_s;
    }
    std::atomic<bool> fail_dir_sync{false};

   private:
    class Directory : public FSDirectoryWrapper {
     public:
      Directory(std::unique_ptr<FSDirectory>&& target, FailingDirSyncFS* fs)
          : FSDirectoryWrapper(std::move(target)), fs_(fs) {}
      IOStatus FsyncWithDirOptions(
          const IOOptions& options, IODebugContext* dbg,
          const DirFsyncOptions& dir_options) override {
        if (fs_->fail_dir_sync) {
          return IOStatus::IOError("injected directory sync error");
        }
        return FSDirectoryWrapper::FsyncWithDirOptions(options, dbg,
                                                       dir_options);
      }

     private:
      FailingDirSyncFS* const fs_;
    };
  };
  for (const bool rejected_leads : {false, true}) {
    SCOPED_TRACE("rejected_leads=" + std::to_string(rejected_leads));
    auto fs = std::make_shared<FailingDirSyncFS>(FileSystem::Default());
    const std::unique_ptr<Env> env = NewCompositeEnv(fs);
    Options options;
    options.env = env.get();
    options.create_if_missing = true;
    options.unordered_write = true;
    options.statistics = CreateDBStatistics();
    ASSERT_OK(DestroyDB(dbname, options));
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(options, dbname, &db));
    WriteOptions sync_write;
    sync_write.sync = true;
    const auto good = [&] { return db->Put(sync_write, "good", "v"); };
    const auto rejected = [&] {
      return WriteWithRejectingCallback(db.get(), sync_write, "bad", "v");
    };
    // The first sync write of a WAL also syncs the WAL directory.
    fs->fail_dir_sync = true;
    Status leader_status;
    Status follower_status;
    if (rejected_leads) {
      test::RunInOneWriteGroup(rejected, good, &leader_status,
                               &follower_status);
    } else {
      test::RunInOneWriteGroup(good, rejected, &leader_status,
                               &follower_status);
    }
    fs->fail_dir_sync = false;
    ASSERT_TRUE(leader_status.IsIOError()) << leader_status.ToString();
    ASSERT_TRUE(follower_status.IsIOError()) << follower_status.ToString();
    ASSERT_EQ(1, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
    ASSERT_NOK(static_cast_with_check<DBImpl>(db.get())->TEST_GetBGError());
    ASSERT_NOK(db->Put(WriteOptions(), "later", "v"));
    db.reset();
    ASSERT_OK(DestroyDB(dbname, options));
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
