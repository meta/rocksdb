//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <algorithm>
#include <atomic>
#include <cinttypes>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/mock_table.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "test_util/transaction_test_util.h"
#include "util/defer.h"
#include "util/random.h"
#include "util/string_util.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators.h"
#include "utilities/merge_operators/string_append/stringappend.h"
#include "utilities/transactions/pessimistic_transaction_db.h"
#include "utilities/transactions/write_unprepared_txn_db.h"

namespace ROCKSDB_NAMESPACE {

// Return true if the ith bit is set in combination represented by comb
inline bool IsInCombination(size_t i, size_t comb) {
  return comb & (size_t(1) << i);
}

enum WriteOrdering : bool { kOrderedWrite, kUnorderedWrite };

class TransactionTestBase : public ::testing::Test {
 public:
  TransactionDB* db;
  SpecialEnv special_env;
  std::shared_ptr<FaultInjectionTestFS> fault_fs;
  std::unique_ptr<Env> env;
  std::string dbname;
  Options options;

  TransactionDBOptions txn_db_options;
  bool use_stackable_db_;
  int64_t deadlock_timeout_us_;

  TransactionTestBase(bool use_stackable_db, bool two_write_queue,
                      TxnDBWritePolicy write_policy,
                      WriteOrdering write_ordering,
                      bool use_per_key_point_lock_mgr,
                      int64_t deadlock_timeout_us)
      : db(nullptr),
        special_env(Env::Default()),
        env(nullptr),
        use_stackable_db_(use_stackable_db),
        deadlock_timeout_us_(deadlock_timeout_us) {
    options.create_if_missing = true;
    options.max_write_buffer_number = 2;
    options.write_buffer_size = 4 * 1024;
    options.unordered_write = write_ordering == kUnorderedWrite;
    options.level0_file_num_compaction_trigger = 2;
    options.merge_operator = MergeOperators::CreateFromStringId("stringappend");
    // Recycling log file is generally more challenging for correctness
    options.recycle_log_file_num = 2;
    special_env.skip_fsync_ = true;
    fault_fs = std::make_shared<FaultInjectionTestFS>(FileSystem::Default());
    env.reset(new CompositeEnvWrapper(&special_env, fault_fs));
    options.env = env.get();
    options.two_write_queues = two_write_queue;
    dbname = test::PerThreadDBPath("transaction_testdb");

    EXPECT_OK(DestroyDB(dbname, options));
    txn_db_options.transaction_lock_timeout = 0;
    txn_db_options.default_lock_timeout = 0;
    txn_db_options.write_policy = write_policy;
    txn_db_options.rollback_merge_operands = true;
    txn_db_options.use_per_key_point_lock_mgr = use_per_key_point_lock_mgr;
    // Reduce commit cache size from the default 2^23 (64MB) to 2^13 (64KB).
    // The default is sized for production workloads but makes TSAN builds
    // very slow because value-initializing 8M atomics triggers __tsan_memset,
    // which updates shadow memory for every 8-byte cell.  Tests that need
    // specific cache sizes (e.g., for wrapping/eviction) override this.
    txn_db_options.wp_commit_cache_bits = 13;
    // This will stress write unprepared, by forcing write batch flush on every
    // write.
    txn_db_options.default_write_batch_flush_threshold = 1;
    // Write unprepared requires all transactions to be named. This setting
    // autogenerates the name so that existing tests can pass.
    txn_db_options.autogenerate_name = true;
    Status s;
    if (use_stackable_db == false) {
      s = TransactionDB::Open(options, txn_db_options, dbname, &db);
    } else {
      s = OpenWithStackableDB();
    }
    EXPECT_OK(s);
  }

  ~TransactionTestBase() override {
    delete db;
    db = nullptr;
    // This is to skip the assert statement in FaultInjectionTestEnv. There
    // seems to be a bug in btrfs that the makes readdir return recently
    // unlink-ed files. By using the default fs we simply ignore errors resulted
    // from attempting to delete such files in DestroyDB.
    if (getenv("KEEP_DB") == nullptr) {  // NOLINT(concurrency-mt-unsafe)
      options.env = Env::Default();
      EXPECT_OK(DestroyDB(dbname, options));
    } else {
      fprintf(stdout, "db is still in %s\n", dbname.c_str());
    }
  }

  Status ReOpenNoDelete() {
    delete db;
    db = nullptr;
    fault_fs->AssertNoOpenFile();
    EXPECT_OK(fault_fs->DropUnsyncedFileData());
    fault_fs->ResetState();
    Status s;
    if (use_stackable_db_ == false) {
      s = TransactionDB::Open(options, txn_db_options, dbname, &db);
    } else {
      s = OpenWithStackableDB();
    }
    assert(!s.ok() || db != nullptr);
    return s;
  }

  Status ReOpenNoDelete(std::vector<ColumnFamilyDescriptor>& cfs,
                        std::vector<ColumnFamilyHandle*>* handles) {
    for (auto h : *handles) {
      delete h;
    }
    handles->clear();
    delete db;
    db = nullptr;
    fault_fs->AssertNoOpenFile();
    EXPECT_OK(fault_fs->DropUnsyncedFileData());
    fault_fs->ResetState();
    Status s;
    if (use_stackable_db_ == false) {
      s = TransactionDB::Open(options, txn_db_options, dbname, cfs, handles,
                              &db);
    } else {
      s = OpenWithStackableDB(cfs, handles);
    }
    assert(!s.ok() || db != nullptr);
    return s;
  }

  Status ReOpen() {
    delete db;
    db = nullptr;
    EXPECT_OK(DestroyDB(dbname, options));
    Status s;
    if (use_stackable_db_ == false) {
      s = TransactionDB::Open(options, txn_db_options, dbname, &db);
    } else {
      s = OpenWithStackableDB();
    }
    assert(!s.ok() || db != nullptr);
    return s;
  }

  Status OpenWithStackableDB(std::vector<ColumnFamilyDescriptor>& cfs,
                             std::vector<ColumnFamilyHandle*>* handles) {
    std::vector<size_t> compaction_enabled_cf_indices;
    TransactionDB::PrepareWrap(&options, &cfs, &compaction_enabled_cf_indices);
    std::unique_ptr<DB> root_db;
    Options options_copy(options);
    const bool use_seq_per_batch =
        txn_db_options.write_policy == WRITE_PREPARED ||
        txn_db_options.write_policy == WRITE_UNPREPARED;
    const bool use_batch_per_txn =
        txn_db_options.write_policy == WRITE_COMMITTED ||
        txn_db_options.write_policy == WRITE_PREPARED;
    Status s = DBImpl::Open(options_copy, dbname, cfs, handles, &root_db,
                            use_seq_per_batch, use_batch_per_txn,
                            /*is_retry=*/false, /*can_retry=*/nullptr);
    auto stackable_db = std::make_unique<StackableDB>(std::move(root_db));
    if (s.ok()) {
      // If WrapStackableDB() returns non-ok, then stackable_db is already
      // deleted within WrapStackableDB().
      s = TransactionDB::WrapStackableDB(stackable_db.release(), txn_db_options,
                                         compaction_enabled_cf_indices,
                                         *handles, &db);
    }
    return s;
  }

  Status OpenWithStackableDB() {
    std::vector<size_t> compaction_enabled_cf_indices;
    std::vector<ColumnFamilyDescriptor> column_families{ColumnFamilyDescriptor(
        kDefaultColumnFamilyName, ColumnFamilyOptions(options))};

    TransactionDB::PrepareWrap(&options, &column_families,
                               &compaction_enabled_cf_indices);
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> root_db;
    Options options_copy(options);
    const bool use_seq_per_batch =
        txn_db_options.write_policy == WRITE_PREPARED ||
        txn_db_options.write_policy == WRITE_UNPREPARED;
    const bool use_batch_per_txn =
        txn_db_options.write_policy == WRITE_COMMITTED ||
        txn_db_options.write_policy == WRITE_PREPARED;
    Status s = DBImpl::Open(options_copy, dbname, column_families, &handles,
                            &root_db, use_seq_per_batch, use_batch_per_txn,
                            /*is_retry=*/false, /*can_retry=*/nullptr);
    if (!s.ok()) {
      return s;
    }
    StackableDB* stackable_db = new StackableDB(std::move(root_db));
    assert(handles.size() == 1);
    // If WrapStackableDB() returns non-ok, it has already deleted the handles
    // and stackable_db.
    s = TransactionDB::WrapStackableDB(stackable_db, txn_db_options,
                                       compaction_enabled_cf_indices, handles,
                                       &db);
    if (s.ok()) {
      delete handles[0];
    }
    return s;
  }

  // Verifies that both Transaction::GetEntity and Transaction::MultiGetEntity
  // read `expected_value` for `key` in the default column family.
  void VerifyTxnGetEntity(Transaction* txn, const ReadOptions& read_options,
                          const Slice& key, const std::string& expected_value) {
    const WideColumns expected_columns{
        {kDefaultWideColumnName, expected_value}};
    ColumnFamilyHandle* const cfh = db->DefaultColumnFamily();

    PinnableWideColumns columns;
    ASSERT_OK(txn->GetEntity(read_options, cfh, key, &columns));
    ASSERT_EQ(columns.columns(), expected_columns);

    PinnableWideColumns multi_get_columns;
    Status s;
    txn->MultiGetEntity(read_options, cfh, 1, &key, &multi_get_columns, &s);
    ASSERT_OK(s);
    ASSERT_EQ(multi_get_columns.columns(), expected_columns);
  }

  void VerifyTxnGetEntityForUpdate(Transaction* txn,
                                   const ReadOptions& read_options,
                                   const Slice& key,
                                   const std::string& expected_value) {
    const WideColumns expected_columns{
        {kDefaultWideColumnName, expected_value}};
    PinnableWideColumns columns;
    ASSERT_OK(txn->GetEntityForUpdate(read_options, db->DefaultColumnFamily(),
                                      key, &columns));
    ASSERT_EQ(columns.columns(), expected_columns);
  }

  std::atomic<size_t> linked = {0};
  std::atomic<size_t> exp_seq = {0};
  std::atomic<size_t> commit_writes = {0};
  std::atomic<size_t> expected_commits = {0};
  // Without Prepare, the commit does not write to WAL
  std::atomic<size_t> with_empty_commits = {0};
  void TestTxn0(size_t index) {
    // Test DB's internal txn. It involves no prepare phase nor a commit marker.
    auto s = db->Put(WriteOptions(), "key" + std::to_string(index), "value");
    ASSERT_OK(s);
    if (txn_db_options.write_policy == TxnDBWritePolicy::WRITE_COMMITTED) {
      // Consume one seq per key
      exp_seq++;
    } else {
      // Consume one seq per batch
      exp_seq++;
      if (options.two_write_queues) {
        // Consume one seq for commit
        exp_seq++;
      }
    }
    with_empty_commits++;
  }

  void TestTxn1(size_t index) {
    // Testing directly writing a write batch. Functionality-wise it is
    // equivalent to commit without prepare.
    WriteBatch wb;
    auto istr = std::to_string(index);
    ASSERT_OK(wb.Put("k1" + istr, "v1"));
    ASSERT_OK(wb.Put("k2" + istr, "v2"));
    ASSERT_OK(wb.Put("k3" + istr, "v3"));
    auto s = db->Write(WriteOptions(), &wb);
    if (txn_db_options.write_policy == TxnDBWritePolicy::WRITE_COMMITTED) {
      // Consume one seq per key
      exp_seq += 3;
    } else {
      // Consume one seq per batch
      exp_seq++;
      if (options.two_write_queues) {
        // Consume one seq for commit
        exp_seq++;
      }
    }
    ASSERT_OK(s);
    with_empty_commits++;
  }

  void TestTxn2(size_t index) {
    // Commit without prepare. It should write to DB without a commit marker.
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    auto istr = std::to_string(index);
    ASSERT_OK(txn->SetName("xid" + istr));
    ASSERT_OK(txn->Put(Slice("foo" + istr), Slice("bar")));
    ASSERT_OK(txn->Put(Slice("foo2" + istr), Slice("bar2")));
    ASSERT_OK(txn->Put(Slice("foo3" + istr), Slice("bar3")));
    ASSERT_OK(txn->Put(Slice("foo4" + istr), Slice("bar4")));
    ASSERT_OK(txn->Commit());
    if (txn_db_options.write_policy == TxnDBWritePolicy::WRITE_COMMITTED) {
      // Consume one seq per key
      exp_seq += 4;
    } else if (txn_db_options.write_policy ==
               TxnDBWritePolicy::WRITE_PREPARED) {
      // Consume one seq per batch
      exp_seq++;
      if (options.two_write_queues) {
        // Consume one seq for commit
        exp_seq++;
      }
    } else {
      // Flushed after each key, consume one seq per flushed batch
      exp_seq += 4;
      // WriteUnprepared implements CommitWithoutPrepareInternal by simply
      // calling Prepare then Commit. Consume one seq for the prepare.
      exp_seq++;
    }
    delete txn;
    with_empty_commits++;
  }

  void TestTxn3(size_t index) {
    // A full 2pc txn that also involves a commit marker.
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    auto istr = std::to_string(index);
    ASSERT_OK(txn->SetName("xid" + istr));
    ASSERT_OK(txn->Put(Slice("foo" + istr), Slice("bar")));
    ASSERT_OK(txn->Put(Slice("foo2" + istr), Slice("bar2")));
    ASSERT_OK(txn->Put(Slice("foo3" + istr), Slice("bar3")));
    ASSERT_OK(txn->Put(Slice("foo4" + istr), Slice("bar4")));
    ASSERT_OK(txn->Put(Slice("foo5" + istr), Slice("bar5")));
    expected_commits++;
    ASSERT_OK(txn->Prepare());
    commit_writes++;
    ASSERT_OK(txn->Commit());
    if (txn_db_options.write_policy == TxnDBWritePolicy::WRITE_COMMITTED) {
      // Consume one seq per key
      exp_seq += 5;
    } else if (txn_db_options.write_policy ==
               TxnDBWritePolicy::WRITE_PREPARED) {
      // Consume one seq per batch
      exp_seq++;
      // Consume one seq per commit marker
      exp_seq++;
    } else {
      // Flushed after each key, consume one seq per flushed batch
      exp_seq += 5;
      // Consume one seq per commit marker
      exp_seq++;
    }
    delete txn;
  }

  void TestTxn4(size_t index) {
    // A full 2pc txn that also involves a commit marker.
    Transaction* txn =
        db->BeginTransaction(WriteOptions(), TransactionOptions());
    auto istr = std::to_string(index);
    ASSERT_OK(txn->SetName("xid" + istr));
    ASSERT_OK(txn->Put(Slice("foo" + istr), Slice("bar")));
    ASSERT_OK(txn->Put(Slice("foo2" + istr), Slice("bar2")));
    ASSERT_OK(txn->Put(Slice("foo3" + istr), Slice("bar3")));
    ASSERT_OK(txn->Put(Slice("foo4" + istr), Slice("bar4")));
    ASSERT_OK(txn->Put(Slice("foo5" + istr), Slice("bar5")));
    expected_commits++;
    ASSERT_OK(txn->Prepare());
    commit_writes++;
    ASSERT_OK(txn->Rollback());
    if (txn_db_options.write_policy == TxnDBWritePolicy::WRITE_COMMITTED) {
      // No seq is consumed for deleting the txn buffer
      exp_seq += 0;
    } else if (txn_db_options.write_policy ==
               TxnDBWritePolicy::WRITE_PREPARED) {
      // Consume one seq per batch
      exp_seq++;
      // Consume one seq per rollback batch
      exp_seq++;
      if (options.two_write_queues) {
        // Consume one seq for rollback commit
        exp_seq++;
      }
    } else {
      // Flushed after each key, consume one seq per flushed batch
      exp_seq += 5;
      // Consume one seq per rollback batch
      exp_seq++;
      if (options.two_write_queues) {
        // Consume one seq for rollback commit
        exp_seq++;
      }
    }
    delete txn;
  }

  // Test that we can change write policy after a clean shutdown (which would
  // empty the WAL)
  void CrossCompatibilityTest(TxnDBWritePolicy from_policy,
                              TxnDBWritePolicy to_policy, bool empty_wal) {
    TransactionOptions txn_options;
    ReadOptions read_options;
    WriteOptions write_options;
    uint32_t index = 0;
    Random rnd(1103);
    options.write_buffer_size = 1024;  // To create more sst files
    std::unordered_map<std::string, std::string> committed_kvs;
    Transaction* txn;

    txn_db_options.write_policy = from_policy;
    if (txn_db_options.write_policy == WRITE_COMMITTED) {
      options.unordered_write = false;
    }
    ASSERT_OK(ReOpen());

    for (int i = 0; i < 1024; i++) {
      auto istr = std::to_string(index);
      auto k = Slice("foo-" + istr).ToString();
      auto v = Slice("bar-" + istr).ToString();
      // For test the duplicate keys
      auto v2 = Slice("bar2-" + istr).ToString();
      auto type = rnd.Uniform(4);
      switch (type) {
        case 0:
          committed_kvs[k] = v;
          ASSERT_OK(db->Put(write_options, k, v));
          committed_kvs[k] = v2;
          ASSERT_OK(db->Put(write_options, k, v2));
          break;
        case 1: {
          WriteBatch wb;
          committed_kvs[k] = v;
          ASSERT_OK(wb.Put(k, v));
          committed_kvs[k] = v2;
          ASSERT_OK(wb.Put(k, v2));
          ASSERT_OK(db->Write(write_options, &wb));

        } break;
        case 2:
        case 3:
          txn = db->BeginTransaction(write_options, txn_options);
          ASSERT_OK(txn->SetName("xid" + istr));
          committed_kvs[k] = v;
          ASSERT_OK(txn->Put(k, v));
          committed_kvs[k] = v2;
          ASSERT_OK(txn->Put(k, v2));

          if (type == 3) {
            ASSERT_OK(txn->Prepare());
          }
          ASSERT_OK(txn->Commit());
          delete txn;
          break;
        default:
          FAIL();
      }

      index++;
    }  // for i

    txn_db_options.write_policy = to_policy;
    if (txn_db_options.write_policy == WRITE_COMMITTED) {
      options.unordered_write = false;
    }
    auto db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());
    // Before upgrade/downgrade the WAL must be emptied
    if (empty_wal) {
      ASSERT_OK(db_impl->TEST_FlushMemTable());
    } else {
      ASSERT_OK(db_impl->FlushWAL(true));
    }
    auto s = ReOpenNoDelete();
    if (empty_wal) {
      ASSERT_OK(s);
    } else {
      // Test that we can detect the WAL that is produced by an incompatible
      // WritePolicy and fail fast before mis-interpreting the WAL.
      ASSERT_TRUE(s.IsNotSupported());
      return;
    }
    db_impl = static_cast_with_check<DBImpl>(db->GetRootDB());
    // Check that WAL is empty
    VectorWalPtr log_files;
    ASSERT_OK(db_impl->GetSortedWalFiles(log_files));
    ASSERT_EQ(0, log_files.size());

    for (auto& kv : committed_kvs) {
      std::string value;
      s = db->Get(read_options, kv.first, &value);
      if (s.IsNotFound()) {
        printf("key = %s\n", kv.first.c_str());
      }
      ASSERT_OK(s);
      if (kv.second != value) {
        printf("key = %s\n", kv.first.c_str());
      }
      ASSERT_EQ(kv.second, value);
    }
  }

  // Seeks `iter` to `lower` and returns all keys from there to the end.
  static std::vector<std::string> ScanKeys(Iterator* iter,
                                           const std::string& lower) {
    std::vector<std::string> keys;
    for (iter->Seek(lower); iter->Valid(); iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
    return keys;
  }

  // Background: min_tombstones_for_range_conversion lets an iterator insert a
  // range tombstone over a run of adjacent point tombstones it steps over. A
  // read through the base DB (TransactionDB::GetBaseDB()) of a WritePrepared
  // or WriteUnprepared DB has no read callback. So it treats every entry at or
  // below its sequence number as committed, also the writes of a transaction
  // that is not committed yet. A TransactionDB read skips those writes through
  // its read callback, but a range tombstone hides older values by sequence
  // number only.
  //
  // In this test, "a" and "c" are live, "b1" to "b5" were written as "old",
  // and "b1", "b2", "b4" and "b5" are deleted. txn1 deletes "b3" and does not
  // commit. If `prepare` is true, txn1 is prepared. If it is false (only for
  // WriteUnprepared), txn1 writes its Delete to the DB as an unprepared batch.
  // A base DB scan then sees five adjacent deletes from "b1" to "b5". A range
  // tombstone over them would hide "old" from TransactionDB reads while txn1 is
  // not committed. Then txn1 rolls back. The rollback reads the value of "b3"
  // before txn1 to write it back. The range tombstone would hide "old" there
  // too, so the rollback would write a Delete, and "old" would be lost for
  // every reader. The test checks that the base DB scan does not convert and
  // that "b3" keeps "old" after the rollback, a flush and a full compaction.
  void TestBaseDBScanOverUncommittedDelete(bool prepare) {
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    ASSERT_OK(ReOpenNoDelete());
    for (const char* k : {"a", "b1", "b2", "b3", "b4", "b5", "c"}) {
      ASSERT_OK(db->Put(WriteOptions(), k, "old"));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    for (const char* k : {"b1", "b2", "b4", "b5"}) {
      ASSERT_OK(db->Delete(WriteOptions(), k));
    }
    TransactionOptions txn_options;
    if (!prepare) {
      // With a threshold of 1 byte, WriteUnprepared writes its batch to the DB
      // before it adds the next change.
      txn_options.write_batch_flush_threshold = 1;
    }
    std::unique_ptr<Transaction> txn1(
        db->BeginTransaction(WriteOptions(), txn_options));
    ASSERT_OK(txn1->SetName("txn1"));
    ASSERT_OK(txn1->Delete("b3"));
    if (prepare) {
      ASSERT_OK(txn1->Prepare());
    } else {
      // This Put makes txn1 write the Delete of "b3" to the DB as an
      // unprepared batch. "zz" stays in the batch of txn1.
      ASSERT_OK(txn1->Put("zz", "new"));
    }
    {
      // EXPECT, not ASSERT, until txn1 rolls back: an early return would leave
      // a prepared txn1, and the fixture teardown would then abort the binary.
      std::unique_ptr<Iterator> iter(
          db->GetBaseDB()->NewIterator(ReadOptions()));
      // The base DB scan sees the uncommitted Delete of "b3".
      EXPECT_EQ((std::vector<std::string>{"a", "c"}),
                ScanKeys(iter.get(), "a"));
      EXPECT_OK(iter->status());
    }
    EXPECT_EQ(0, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));
    std::string value;
    EXPECT_OK(db->Get(ReadOptions(), "b3", &value));
    EXPECT_EQ("old", value);
    ASSERT_OK(txn1->Rollback());
    txn1.reset();

    ASSERT_OK(db->Flush(FlushOptions()));
    ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    value.clear();
    ASSERT_OK(db->Get(ReadOptions(), "b3", &value));
    ASSERT_EQ("old", value);
    std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
    ASSERT_EQ((std::vector<std::string>{"a", "b3", "c"}),
              ScanKeys(iter.get(), "a"));
    ASSERT_OK(iter->status());
  }

  // With two_write_queues, a commit in the second queue can publish a sequence
  // number above a prepare that has its sequence number but has not inserted
  // its keys into the memtable yet. In this test, "a" and "c" are live, "b1",
  // "b2", "b4" and "b5" are deleted, and txn1's prepare of "b3" is paused in
  // that state while txn2's commit publishes a higher sequence number. A scan
  // at a snapshot above txn1's prepare does not see "b3" and steps over the
  // four deletes. A converted range tombstone over them would hide "b3" after
  // txn1 commits, for every reader. A transaction DB iterator refuses the
  // conversion, because its snapshot is at or above the oldest uncommitted
  // sequence number. A base DB iterator has no read callback, so conversion is
  // off for it. RangeTombstoneInsertionWithWritePrepared in
  // write_prepared_transaction_test.cc checks that a transaction DB iterator
  // with two write queues still converts.
  void TestBaseDBScanSkipsPendingPrepare() {
    if (!options.two_write_queues || options.unordered_write) {
      ROCKSDB_GTEST_BYPASS(
          "needs two_write_queues with ordered writes, where a commit can "
          "publish past a pending prepare");
      return;
    }
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    ASSERT_OK(ReOpenNoDelete());
    for (const char* k : {"a", "b1", "b2", "b4", "b5", "c"}) {
      ASSERT_OK(db->Put(WriteOptions(), k, "old"));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    for (const char* k : {"b1", "b2", "b4", "b5"}) {
      ASSERT_OK(db->Delete(WriteOptions(), k));
    }
    // txn2 is prepared first, and its commit goes through the second queue.
    std::unique_ptr<Transaction> txn2(db->BeginTransaction(WriteOptions()));
    ASSERT_OK(txn2->SetName("txn2"));
    ASSERT_OK(txn2->Put("zz", "v2"));
    ASSERT_OK(txn2->Prepare());

    // Only the first prepare after this point stops in the callback.
    std::atomic<bool> armed{true};
    std::promise<void> paused;
    std::promise<void> release;
    std::shared_future<void> release_future = release.get_future().share();
    SyncPoint::GetInstance()->SetCallBack(
        "AddPreparedCallback::AddPrepared::end", [&](void*) {
          if (armed.exchange(false)) {
            paused.set_value();
            // A bounded wait: the test thread releases it below.
            release_future.wait_for(std::chrono::minutes(5));
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    // The callback above uses local variables of this function. This Defer
    // removes it on every exit path, also when an assertion fails, so that a
    // later write cannot call it after these variables are gone.
    Defer clear_sync_point([] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });

    std::unique_ptr<Transaction> txn1(db->BeginTransaction(WriteOptions()));
    ASSERT_OK(txn1->SetName("txn1"));
    ASSERT_OK(txn1->Put("b3", "new"));
    Status prepare_status;
    const Snapshot* snapshot = nullptr;
    {
      port::Thread prepare_thread([&] { prepare_status = txn1->Prepare(); });
      // This Defer releases and joins the prepare, even when an assertion below
      // fails.
      Defer release_prepare([&] {
        release.set_value();
        prepare_thread.join();
      });
      ASSERT_EQ(std::future_status::ready,
                paused.get_future().wait_for(std::chrono::minutes(5)));
      // txn1 has its prepare sequence number, but "b3" is not in the memtable.
      ASSERT_OK(txn2->Commit());
      snapshot = db->GetSnapshot();
      ReadOptions ro;
      ro.snapshot = snapshot;
      for (bool base_db : {true, false}) {
        SCOPED_TRACE(base_db ? "base DB iterator" : "transaction DB iterator");
        std::unique_ptr<Iterator> iter(
            base_db ? db->GetBaseDB()->NewIterator(ro) : db->NewIterator(ro));
        // EXPECT, not ASSERT, until txn1 commits: an early return would leave
        // it prepared, and the fixture teardown would then abort the binary.
        EXPECT_EQ((std::vector<std::string>{"a", "c", "zz"}),
                  ScanKeys(iter.get(), "a"));
        EXPECT_OK(iter->status());
      }
      EXPECT_EQ(0, options.statistics->getTickerCount(
                       READ_PATH_RANGE_TOMBSTONES_INSERTED));
    }
    ASSERT_OK(prepare_status);
    ASSERT_OK(txn1->Commit());
    db->ReleaseSnapshot(snapshot);

    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "b3", &value));
    ASSERT_EQ("new", value);
    std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
    ASSERT_EQ((std::vector<std::string>{"a", "b3", "c", "zz"}),
              ScanKeys(iter.get(), "a"));
    ASSERT_OK(iter->status());
  }
};

class TransactionTest
    : public TransactionTestBase,
      virtual public ::testing::WithParamInterface<std::tuple<
          bool, bool, TxnDBWritePolicy, WriteOrdering, bool, int64_t>> {
 public:
  TransactionTest()
      : TransactionTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                            std::get<2>(GetParam()), std::get<3>(GetParam()),
                            std::get<4>(GetParam()), std::get<5>(GetParam())) {}
};

class TransactionDBTest
    : public TransactionTestBase,
      virtual public ::testing::WithParamInterface<std::tuple<bool, int64_t>> {
 public:
  TransactionDBTest()
      : TransactionTestBase(false, false, WRITE_COMMITTED, kOrderedWrite,
                            std::get<0>(GetParam()), std::get<1>(GetParam())) {}
};

class TransactionStressTest : public TransactionTest {};

class MySQLStyleTransactionTest
    : public TransactionTestBase,
      virtual public ::testing::WithParamInterface<std::tuple<
          bool, bool, TxnDBWritePolicy, WriteOrdering, bool, bool, int64_t>> {
 public:
  MySQLStyleTransactionTest()
      : TransactionTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                            std::get<2>(GetParam()), std::get<3>(GetParam()),
                            std::get<5>(GetParam()), std::get<6>(GetParam())),
        with_slow_threads_(std::get<4>(GetParam())) {
    if (with_slow_threads_ &&
        (txn_db_options.write_policy == WRITE_PREPARED ||
         txn_db_options.write_policy == WRITE_UNPREPARED)) {
      // The corner case with slow threads involves the caches filling
      // over which would not happen even with artifial delays. To help
      // such cases to show up we lower the size of the cache-related data
      // structures.
      txn_db_options.wp_snapshot_cache_bits = 1;
      txn_db_options.wp_commit_cache_bits = 10;
      options.write_buffer_size = 1024;
      EXPECT_OK(ReOpen());
    }
  }

 protected:
  // Also emulate slow threads by addin artiftial delays
  const bool with_slow_threads_;
};

class WriteCommittedTxnWithTsTest
    : public ::testing::WithParamInterface<
          std::tuple<bool, bool, bool, bool, int64_t>>,
      public TransactionTestBase {
 public:
  WriteCommittedTxnWithTsTest()
      : TransactionTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                            WRITE_COMMITTED, kOrderedWrite,
                            std::get<3>(GetParam()), std::get<4>(GetParam())) {}
  ~WriteCommittedTxnWithTsTest() override {
    for (auto* h : handles_) {
      delete h;
    }
  }

  Status GetFromDb(ReadOptions read_opts, ColumnFamilyHandle* column_family,
                   const Slice& key, TxnTimestamp ts, std::string* value) {
    std::string ts_buf;
    PutFixed64(&ts_buf, ts);
    Slice ts_slc = ts_buf;
    read_opts.timestamp = &ts_slc;
    assert(db);
    return db->Get(read_opts, column_family, key, value);
  }

  Transaction* NewTxn(WriteOptions write_opts, TransactionOptions txn_opts) {
    assert(db);
    auto* txn = db->BeginTransaction(write_opts, txn_opts);
    assert(txn);
    const bool enable_indexing = std::get<2>(GetParam());
    if (enable_indexing) {
      txn->EnableIndexing();
    } else {
      txn->DisableIndexing();
    }
    return txn;
  }

 protected:
  std::vector<ColumnFamilyHandle*> handles_{};
};

class TimestampedSnapshotWithTsSanityCheck
    : public ::testing::WithParamInterface<std::tuple<
          bool, bool, TxnDBWritePolicy, WriteOrdering, bool, int64_t>>,
      public TransactionTestBase {
 public:
  explicit TimestampedSnapshotWithTsSanityCheck()
      : TransactionTestBase(std::get<0>(GetParam()), std::get<1>(GetParam()),
                            std::get<2>(GetParam()), std::get<3>(GetParam()),
                            std::get<4>(GetParam()), std::get<5>(GetParam())) {}
  ~TimestampedSnapshotWithTsSanityCheck() override {
    for (auto* h : handles_) {
      delete h;
    }
  }

 protected:
  std::vector<ColumnFamilyHandle*> handles_{};
};

// The following templates causes a bug in GCC 14, ignore the error for now
#if defined(__GNUC__) && __GNUC__ == 14
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wstringop-overflow"
#endif

// Wrap existing params with per-key point lock manager parameters
template <typename TargetParamType, typename SourceParamType, std::size_t... Is>
std::vector<TargetParamType> WrapParamWithPerKeyPointLockManagerParamsImpl(
    SourceParamType&& source_param, std::index_sequence<Is...>) {
  std::vector<TargetParamType> wrapped_params;
  // Use original PointLockManager
  wrapped_params.push_back(TargetParamType(
      std::get<Is>(std::forward<SourceParamType>(source_param))..., false,
      INT64_C(0)));
  // Use PerKeyPointLockManager with deadlock timeout 0
  wrapped_params.push_back(TargetParamType(
      std::get<Is>(std::forward<SourceParamType>(source_param))..., true,
      INT64_C(0)));
  // Use PerKeyPointLockManager with deadlock timeout 1000
  wrapped_params.push_back(TargetParamType(
      std::get<Is>(std::forward<SourceParamType>(source_param))..., true,
      INT64_C(1000)));

  return wrapped_params;
}

template <typename TargetParamType, typename SourceParamType>
std::vector<TargetParamType> WrapParamWithPerKeyPointLockManagerParams(
    SourceParamType&& source_param) {
  // Get the size of the source param
  constexpr std::size_t N = std::tuple_size_v<std::decay_t<SourceParamType>>;
  // Create an index sequence from 0 to N-1
  return WrapParamWithPerKeyPointLockManagerParamsImpl<TargetParamType>(
      std::forward<SourceParamType>(source_param),
      std::make_index_sequence<N>{});
}

template <typename TargetParamType, typename SourceParamType, size_t M>
std::vector<TargetParamType> WrapParamsWithPerKeyPointLockManagerParams(
    std::array<SourceParamType, M> source_param) {
  std::vector<TargetParamType> wrapped_params;
  for (auto& param : source_param) {
    // Create an index sequence from 0 to N-1
    auto new_params =
        WrapParamWithPerKeyPointLockManagerParams<TargetParamType>(
            std::forward<SourceParamType>(param));
    wrapped_params.insert(wrapped_params.end(), new_params.begin(),
                          new_params.end());
  }
  return wrapped_params;
}

#if defined(__GNUC__) && __GNUC__ == 14
#pragma GCC diagnostic pop
#endif

#define WRAP_PARAM(...) __VA_ARGS__

#define WRAP_PARAM_WITH_PER_KEY_POINT_LOCK_MANAGER_PARAMS(SOURCE_PARAM_TYPES, \
                                                          PARAMS)             \
  WrapParamsWithPerKeyPointLockManagerParams<                                 \
      std::tuple<SOURCE_PARAM_TYPES, bool, int64_t>>(PARAMS)

}  // namespace ROCKSDB_NAMESPACE
