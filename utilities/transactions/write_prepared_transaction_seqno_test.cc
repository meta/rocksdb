//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Test coverage for sequence numbers during error recovery with
// WritePrepared/WriteUnprepared TransactionDB and two_write_queues=true.
//
// The fix keeps LastSequence() caught up to LastAllocatedSequence() at recovery
// fences that create memtables/WALs. Without that sync, WAL-only writes on the
// nonmem queue can leave recovery using a stale LastSequence(), which later
// surfaces as "sequence number going backwards" corruption.

#include <atomic>
#include <cassert>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "db/snapshot_impl.h"
#include "db/version_set.h"
#include "file/file_util.h"
#include "port/stack_trace.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {

namespace {

template <typename T>
T& AssertNotNull(T* ptr) {
  assert(ptr != nullptr);
  return *ptr;
}

// Ends a write stop and wakes the writers that wait for it. A stalled writer
// checks WriteController::IsStopped() and then waits on the background
// condition variable, both with the DB mutex held. So the token is released
// and the signal is sent with the DB mutex held too. Otherwise both can happen
// between the writer's check and its wait, the signal is lost, and the writer
// waits forever.
void EndWriteStop(DBImpl& db_impl,
                  std::unique_ptr<WriteControllerToken>* stop_token) {
  InstrumentedMutexLock lock(db_impl.mutex());
  stop_token->reset();
  db_impl.TEST_SignalAllBgCv();
}

}  // namespace

class WritePreparedTransactionSeqnoTest : public ::testing::Test {
 public:
  WritePreparedTransactionSeqnoTest()
      : db_(nullptr),
        special_env_(Env::Default()),
        fault_fs_(new FaultInjectionTestFS(FileSystem::Default())),
        env_(new CompositeEnvWrapper(&special_env_, fault_fs_)) {
    options_.create_if_missing = true;
    options_.max_write_buffer_number = 2;
    options_.write_buffer_size = 4 * 1024;
    options_.level0_file_num_compaction_trigger = 2;
    options_.env = env_.get();
    // Use two_write_queues which is typical for WritePrepared
    options_.two_write_queues = true;
    // Enable auto recovery from retryable errors
    options_.max_bgerror_resume_count = 2;
    options_.bgerror_resume_retry_interval = 100000;  // 100ms

    dbname_ = test::PerThreadDBPath("write_prepared_seqno_test");
    EXPECT_OK(DestroyDB(dbname_, options_));

    txn_db_options_.transaction_lock_timeout = 0;
    txn_db_options_.default_lock_timeout = 0;
    txn_db_options_.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  }

  ~WritePreparedTransactionSeqnoTest() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    if (db_) {
      for (auto h : handles_) {
        if (h) {
          EXPECT_OK(db_->DestroyColumnFamilyHandle(h));
        }
      }
      handles_.clear();
      delete db_;
      db_ = nullptr;
    }
  }

  Status Open() {
    return TransactionDB::Open(options_, txn_db_options_, dbname_, &db_);
  }

  void Close() {
    for (auto h : handles_) {
      if (h) {
        EXPECT_OK(db_->DestroyColumnFamilyHandle(h));
      }
    }
    handles_.clear();
    delete db_;
    db_ = nullptr;
  }

  DBImpl* dbimpl() { return static_cast_with_check<DBImpl>(db_->GetRootDB()); }

 protected:
  TransactionDB* db_;
  SpecialEnv special_env_;
  std::shared_ptr<FaultInjectionTestFS> fault_fs_;
  std::unique_ptr<Env> env_;
  std::string dbname_;
  Options options_;
  TransactionDBOptions txn_db_options_;
  std::vector<ColumnFamilyHandle*> handles_;
};

// Regression test for a WriteUnprepared sequence-number race during error
// recovery. The test pauses a prepare after it has allocated and ingested its
// sequence range but before it publishes that range with SetLastSequence().
// While the prepare is paused, a WAL-only commit on the nonmem write queue
// advances LastAllocatedSequence(). ResumeImpl() must enter both write queues
// before SyncLastAndPublishedSequenceWithAllocated(); otherwise recovery can
// publish the newer allocation first, and the paused prepare later trips the
// s >= last_sequence_ assertion in SetLastSequence().
TEST_F(WritePreparedTransactionSeqnoTest,
       WriteUnpreparedInFlightPrepareDoesNotRaceWithRecoverySeqnoSync) {
  // WRITE_UNPREPARED exercises the split path where Prepare writes data and
  // Commit can later write only a WAL marker on the nonmem write queue.
  txn_db_options_.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  ASSERT_OK(Open());
  TransactionDB& db = AssertNotNull(db_);
  DBImpl& db_impl =
      AssertNotNull(static_cast_with_check<DBImpl>(db.GetRootDB()));
  VersionSet& versions = AssertNotNull(db_impl.GetVersionSet());
  SyncPoint& sync_point = AssertNotNull(SyncPoint::GetInstance());

  WriteOptions write_opts;
  TransactionOptions txn_opts;
  // Prepare a transaction whose later WAL-only commit will advance
  // LastAllocatedSequence() while another prepare is paused.
  std::unique_ptr<Transaction> wal_only_commit_txn(
      db.BeginTransaction(write_opts, txn_opts));
  Transaction& wal_only_commit_txn_ref =
      AssertNotNull(wal_only_commit_txn.get());
  ASSERT_OK(wal_only_commit_txn_ref.SetName("wal_only_commit_txn"));
  ASSERT_OK(wal_only_commit_txn_ref.Put("commit_key", "commit_value"));
  ASSERT_OK(wal_only_commit_txn_ref.Prepare());

  // Pause the second prepare after WBWI ingestion and before it publishes its
  // allocated sequence range with SetLastSequence().
  const std::string test_prefix =
      "WriteUnpreparedInFlightPrepareDoesNotRaceWithRecoverySeqnoSync";
  sync_point.LoadDependency(
      {{"DBImpl::WriteImpl:AfterWBWIIngestBeforeSetLastSequence:pause",
        test_prefix + ":writer_paused"},
       {test_prefix + ":release_writer",
        "DBImpl::WriteImpl:AfterWBWIIngestBeforeSetLastSequence:resume"}});

  std::atomic<bool> release_writer_called{false};
  std::atomic<bool> recovery_waited_for_writer{false};
  auto release_writer = [&]() {
    if (!release_writer_called.exchange(true)) {
      sync_point.Process(test_prefix + ":release_writer");
    }
  };
  // The fixed path reaches EnterUnbatched() and releases the paused writer only
  // after recovery is waiting for in-flight writes. The AfterSyncSeq callback
  // prevents a hang on the buggy path, where recovery syncs without waiting.
  sync_point.SetCallBack("WriteThread::EnterUnbatched:Wait", [&](void*) {
    recovery_waited_for_writer.store(true);
    release_writer();
  });
  sync_point.SetCallBack("DBImpl::ResumeImpl:AfterSyncSeq",
                         [&](void*) { release_writer(); });
  sync_point.EnableProcessing();

  Status blocked_prepare_status;
  Transaction* blocked_prepare_txn = nullptr;
  // This prepare owns an allocated-but-not-yet-published sequence range while
  // it is paused at the sync point above.
  std::thread blocked_prepare([&]() {
    blocked_prepare_txn = db.BeginTransaction(write_opts, txn_opts);
    if (blocked_prepare_txn == nullptr) {
      blocked_prepare_status =
          Status::Aborted("failed to create blocked prepare transaction");
      return;
    }
    blocked_prepare_status =
        blocked_prepare_txn->SetName("blocked_prepare_txn");
    if (blocked_prepare_status.ok()) {
      blocked_prepare_status =
          blocked_prepare_txn->Put("blocked_key", "blocked_value");
    }
    if (blocked_prepare_status.ok()) {
      blocked_prepare_status = blocked_prepare_txn->Prepare();
    }
  });

  // Wait until the vulnerable window is open: allocation has advanced, but
  // LastSequence() still reflects the previous published writer.
  sync_point.Process(test_prefix + ":writer_paused");

  const SequenceNumber last_sequence_before_commit = versions.LastSequence();
  const SequenceNumber allocated_after_prepare =
      versions.LastAllocatedSequence();
  EXPECT_LT(last_sequence_before_commit, allocated_after_prepare);

  // Advance LastAllocatedSequence() again through the nonmem queue while the
  // first prepare is still paused before SetLastSequence().
  Status commit_status = wal_only_commit_txn_ref.Commit();
  const SequenceNumber allocated_after_commit =
      versions.LastAllocatedSequence();
  EXPECT_OK(commit_status);
  EXPECT_LT(allocated_after_prepare, allocated_after_commit);

  // Recovery must wait for both write queues before syncing LastSequence() to
  // LastAllocatedSequence(); otherwise it can publish past the paused writer.
  Status resume_status;
  std::thread resume_thread([&]() {
    DBRecoverContext context(FlushReason::kErrorRecoveryRetryFlush);
    resume_status = db_impl.TEST_ResumeImpl(context);
  });

  resume_thread.join();
  blocked_prepare.join();
  std::unique_ptr<Transaction> blocked_prepare_txn_guard(blocked_prepare_txn);
  sync_point.DisableProcessing();

  ASSERT_OK(commit_status);
  ASSERT_OK(resume_status);
  ASSERT_OK(blocked_prepare_status);
  Transaction& blocked_prepare_txn_ref =
      AssertNotNull(blocked_prepare_txn_guard.get());
  // The expected fixed behavior is that ResumeImpl() waited in the write queue,
  // then sequence state ended up fully published and still covers the WAL-only
  // commit allocation.
  ASSERT_TRUE(recovery_waited_for_writer.load());
  ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());
  ASSERT_GE(versions.LastSequence(), allocated_after_commit);
  ASSERT_OK(blocked_prepare_txn_ref.Commit());

  blocked_prepare_txn_guard.reset();
  wal_only_commit_txn.reset();
  Close();
}

// Recovery does not wait for a main write queue whose leader is in a write
// stall. If that stall ends while recovery is joining the nonmem queue, the
// leader can allocate a sequence range before recovery syncs. Recovery must
// then retry and wait for the leader to publish, instead of publishing the
// leader's allocation for it.
TEST_F(WritePreparedTransactionSeqnoTest,
       RecoverySeqnoSyncRetriesWhenStallEndsDuringNonmemJoin) {
  txn_db_options_.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  ASSERT_OK(Open());
  TransactionDB& db = AssertNotNull(db_);
  DBImpl& db_impl =
      AssertNotNull(static_cast_with_check<DBImpl>(db.GetRootDB()));
  VersionSet& versions = AssertNotNull(db_impl.GetVersionSet());
  SyncPoint& sync_point = AssertNotNull(SyncPoint::GetInstance());

  const std::string test_prefix =
      "RecoverySeqnoSyncRetriesWhenStallEndsDuringNonmemJoin";
  sync_point.LoadDependency(
      {{"DBImpl::DelayWrite:Wait", test_prefix + ":writer_stalled"},
       {"DBImpl::WriteImpl:AfterWBWIIngestBeforeSetLastSequence:pause",
        test_prefix + ":writer_paused"},
       {test_prefix + ":release_writer",
        "DBImpl::WriteImpl:AfterWBWIIngestBeforeSetLastSequence:resume"}});

  std::unique_ptr<WriteControllerToken> stop_token =
      db_impl.TEST_write_controler().GetStopToken();
  std::atomic<int> non_blocking_joins{0};
  std::atomic<bool> release_writer_called{false};
  std::atomic<bool> recovery_waited_for_writer{false};
  std::atomic<bool> writer_published_before_sync{false};
  auto release_writer = [&]() {
    if (!release_writer_called.exchange(true)) {
      sync_point.Process(test_prefix + ":release_writer");
    }
  };
  // The first non-blocking join is refused by the main queue stall. The second
  // one joins the nonmem queue without the DB mutex. End the stall there and
  // let the stalled writer allocate and pause before it publishes.
  sync_point.SetCallBack("WriteThread::EnterUnbatchedNonBlocking:BeforeLock",
                         [&](void*) {
                           if (non_blocking_joins.fetch_add(1) == 1) {
                             EndWriteStop(db_impl, &stop_token);
                             sync_point.Process(test_prefix + ":writer_paused");
                           }
                         });
  // On retry, recovery queues behind the paused writer in the main queue.
  sync_point.SetCallBack("WriteThread::EnterUnbatched:Wait", [&](void*) {
    recovery_waited_for_writer.store(true);
    release_writer();
  });
  // Fallback so a path that syncs without retrying fails instead of hanging.
  sync_point.SetCallBack("DBImpl::ResumeImpl:AfterSyncSeq", [&](void*) {
    writer_published_before_sync.store(release_writer_called.load());
    release_writer();
  });
  sync_point.EnableProcessing();

  WriteOptions write_opts;
  TransactionOptions txn_opts;
  Status prepare_status;
  std::unique_ptr<Transaction> stalled_txn(
      db.BeginTransaction(write_opts, txn_opts));
  Transaction& stalled_txn_ref = AssertNotNull(stalled_txn.get());
  ASSERT_OK(stalled_txn_ref.SetName("stalled_txn"));
  ASSERT_OK(stalled_txn_ref.Put("stalled_key", "stalled_value"));
  std::thread writer([&]() { prepare_status = stalled_txn_ref.Prepare(); });

  // The writer leads the main queue and waits on the write stop.
  TEST_SYNC_POINT(test_prefix + ":writer_stalled");
  DBRecoverContext context(FlushReason::kErrorRecoveryRetryFlush);
  Status resume_status = db_impl.TEST_ResumeImpl(context);
  writer.join();
  sync_point.DisableProcessing();
  sync_point.ClearAllCallBacks();
  sync_point.LoadDependency({});

  ASSERT_OK(resume_status);
  ASSERT_OK(prepare_status);
  ASSERT_GE(non_blocking_joins.load(), 3);
  ASSERT_TRUE(recovery_waited_for_writer.load());
  ASSERT_TRUE(writer_published_before_sync.load());
  ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());
  ASSERT_OK(stalled_txn_ref.Commit());

  stalled_txn.reset();
  Close();
}

// Recovery does not wait for a nonmem write queue whose leader, a WAL-only
// commit, is in a write stall. The stalled commit has not allocated, so
// recovery syncs and finishes while the commit is still waiting.
TEST_F(WritePreparedTransactionSeqnoTest,
       RecoverySeqnoSyncSkipsStalledWalOnlyCommit) {
  txn_db_options_.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  ASSERT_OK(Open());
  TransactionDB& db = AssertNotNull(db_);
  DBImpl& db_impl =
      AssertNotNull(static_cast_with_check<DBImpl>(db.GetRootDB()));
  VersionSet& versions = AssertNotNull(db_impl.GetVersionSet());
  SyncPoint& sync_point = AssertNotNull(SyncPoint::GetInstance());

  WriteOptions write_opts;
  TransactionOptions txn_opts;
  // The data goes to the memtable at Prepare(), so Commit() writes only a WAL
  // marker on the nonmem write queue.
  std::unique_ptr<Transaction> wal_only_commit_txn(
      db.BeginTransaction(write_opts, txn_opts));
  Transaction& wal_only_commit_txn_ref =
      AssertNotNull(wal_only_commit_txn.get());
  ASSERT_OK(wal_only_commit_txn_ref.SetName("wal_only_commit_txn"));
  ASSERT_OK(wal_only_commit_txn_ref.Put("commit_key", "commit_value"));
  ASSERT_OK(wal_only_commit_txn_ref.Prepare());

  const std::string test_prefix = "RecoverySeqnoSyncSkipsStalledWalOnlyCommit";
  sync_point.LoadDependency(
      {{"DBImpl::DelayWrite:NonmemWait", test_prefix + ":commit_stalled"}});
  sync_point.EnableProcessing();

  std::unique_ptr<WriteControllerToken> stop_token =
      db_impl.TEST_write_controler().GetStopToken();
  std::atomic<bool> commit_done{false};
  Status commit_status;
  std::thread committer([&]() {
    commit_status = wal_only_commit_txn_ref.Commit();
    commit_done.store(true);
  });

  // The commit leads the nonmem queue and waits on the write stop.
  TEST_SYNC_POINT(test_prefix + ":commit_stalled");
  DBRecoverContext context(FlushReason::kErrorRecoveryRetryFlush);
  Status resume_status = db_impl.TEST_ResumeImpl(context);
  const bool commit_done_at_recovery_end = commit_done.load();
  const bool synced =
      versions.LastSequence() == versions.LastAllocatedSequence();

  EndWriteStop(db_impl, &stop_token);
  committer.join();
  sync_point.DisableProcessing();
  sync_point.LoadDependency({});

  ASSERT_OK(resume_status);
  ASSERT_FALSE(commit_done_at_recovery_end);
  ASSERT_TRUE(synced);
  ASSERT_OK(commit_status);
  std::string value;
  ASSERT_OK(db.Get(ReadOptions(), "commit_key", &value));
  ASSERT_EQ("commit_value", value);

  wal_only_commit_txn.reset();
  Close();
}

// Regression test for the gap left by syncing only at the start of
// ResumeImpl(). Recovery drops mutex_ in FlushAllColumnFamilies() before it
// enters AtomicFlushMemTables(), so a WriteUnprepared WAL-only commit can
// advance LastAllocatedSequence() after the early sync but before
// SwitchMemtable() reads LastSequence(). The fix syncs again at the recovery
// flush fence, after both write queues are drained and immediately before
// switching memtables.
TEST_F(WritePreparedTransactionSeqnoTest,
       WriteUnpreparedWalOnlyCommitDuringRecoveryFlushUpdatesSwitchSeq) {
  // Use WRITE_UNPREPARED because a prepared transaction's commit marker is a
  // WAL-only write on nonmem_write_thread_ when there is no commit-time data.
  txn_db_options_.write_policy = TxnDBWritePolicy::WRITE_UNPREPARED;
  ASSERT_OK(Open());
  TransactionDB& db = AssertNotNull(db_);
  DBImpl& db_impl =
      AssertNotNull(static_cast_with_check<DBImpl>(db.GetRootDB()));
  VersionSet& versions = AssertNotNull(db_impl.GetVersionSet());
  SyncPoint& sync_point = AssertNotNull(SyncPoint::GetInstance());

  WriteOptions write_opts;
  TransactionOptions txn_opts;

  // Prepare a transaction that already put its data in the memtable. Its later
  // Commit() will only write the commit marker to WAL, which advances
  // LastAllocatedSequence() without publishing LastSequence().
  std::unique_ptr<Transaction> wal_only_commit_txn(
      db.BeginTransaction(write_opts, txn_opts));
  Transaction& wal_only_commit_txn_ref =
      AssertNotNull(wal_only_commit_txn.get());
  ASSERT_OK(wal_only_commit_txn_ref.SetName("wal_only_commit_txn"));
  ASSERT_OK(wal_only_commit_txn_ref.Put("gap_key", "gap_value"));
  ASSERT_OK(wal_only_commit_txn_ref.Prepare());

  const SequenceNumber allocated_after_prepare =
      versions.LastAllocatedSequence();

  std::atomic<bool> committed_in_flush_gap{false};
  Status commit_status;
  SequenceNumber last_sequence_before_gap_commit = 0;
  SequenceNumber allocated_before_gap_commit = 0;
  SequenceNumber last_sequence_after_gap_commit = 0;
  SequenceNumber allocated_after_gap_commit = 0;

  // Force the reviewed interleaving: ResumeImpl() has completed its early sync
  // and FlushAllColumnFamilies() has released mutex_, but
  // AtomicFlushMemTables() has not yet joined/drained both write queues before
  // SwitchMemtable().
  sync_point.SetCallBack(
      "DBImpl::FlushAllColumnFamilies:BeforeAtomicFlushMemTables", [&](void*) {
        if (committed_in_flush_gap.exchange(true)) {
          return;
        }
        last_sequence_before_gap_commit = versions.LastSequence();
        allocated_before_gap_commit = versions.LastAllocatedSequence();
        commit_status = wal_only_commit_txn_ref.Commit();
        last_sequence_after_gap_commit = versions.LastSequence();
        allocated_after_gap_commit = versions.LastAllocatedSequence();
      });
  sync_point.EnableProcessing();

  // Run the recovery path that force-flushes all column families. This is the
  // path where the unlocked gap exists before the recovery memtable switch.
  DBRecoverContext context(FlushReason::kErrorRecovery);
  Status resume_status = db_impl.TEST_ResumeImpl(context);
  sync_point.DisableProcessing();

  ASSERT_TRUE(committed_in_flush_gap.load());
  ASSERT_OK(commit_status);
  ASSERT_OK(resume_status);

  // Confirm the test actually created the intended nonmem sequence gap.
  ASSERT_GE(allocated_before_gap_commit, allocated_after_prepare);
  ASSERT_EQ(last_sequence_before_gap_commit, last_sequence_after_gap_commit);
  ASSERT_LT(allocated_before_gap_commit, allocated_after_gap_commit);
  ASSERT_LT(last_sequence_after_gap_commit, allocated_after_gap_commit);

  // Without the flush-fence sync, LastSequence() remains at the stale value
  // consumed by SwitchMemtable(). The fixed path catches it up before the
  // switch creates a new memtable/WAL boundary.
  ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());
  ASSERT_GE(versions.LastSequence(), allocated_after_gap_commit);

  wal_only_commit_txn.reset();
  Close();
}

// Regression test: verify that after error recovery with two_write_queues,
// the DB can be closed and reopened without sequence number corruption.
TEST_F(WritePreparedTransactionSeqnoTest,
       SeqnoGoesBackwardsDuringErrorRecovery) {
  ASSERT_OK(Open());

  // Write some initial data and flush to establish baseline
  WriteOptions write_opts;
  TransactionOptions txn_opts;
  for (int i = 0; i < 10; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }
  ASSERT_OK(db_->Flush(FlushOptions()));

  // Write more data - these will allocate sequence numbers
  for (int i = 10; i < 20; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }

  // Set up sync point dependency chain for deterministic recovery
  // synchronization, following the pattern from
  // ManifestWriteRetryableErrorAutoRecover in error_handler_fs_test.cc.
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeStart",
        "SeqnoGoesBackwardsDuringErrorRecovery:0"},
       {"SeqnoGoesBackwardsDuringErrorRecovery:1",
        "RecoverFromRetryableBGIOError:BeforeWait1"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "SeqnoGoesBackwardsDuringErrorRecovery:2"}});

  // Inject a retryable MANIFEST write error on the next flush
  IOStatus error_to_inject = IOStatus::IOError("Injected MANIFEST error");
  error_to_inject.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_to_inject); });
  SyncPoint::GetInstance()->EnableProcessing();

  // Trigger a flush that will fail due to MANIFEST write error
  Status s = db_->Flush(FlushOptions());
  ASSERT_NOK(s);

  // Wait for recovery to start, then re-enable filesystem and let it proceed.
  // Clear the callback first to prevent it from re-disabling the filesystem
  // if recovery's ResumeImpl triggers WriteManifest before we re-enable.
  TEST_SYNC_POINT("SeqnoGoesBackwardsDuringErrorRecovery:0");
  SyncPoint::GetInstance()->ClearCallBack(
      "VersionSet::LogAndApply:WriteManifest");
  fault_fs_->SetFilesystemActive(true);
  TEST_SYNC_POINT("SeqnoGoesBackwardsDuringErrorRecovery:1");

  // Wait for recovery to complete
  TEST_SYNC_POINT("SeqnoGoesBackwardsDuringErrorRecovery:2");
  SyncPoint::GetInstance()->DisableProcessing();

  // Write some more data after recovery
  for (int i = 20; i < 30; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("txn_after_" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }

  // Close and reopen - this would fail with "sequence number going backwards"
  // before the fix.
  Close();

  Status reopen_s = Open();
  ASSERT_OK(reopen_s);

  // Verify data integrity
  ReadOptions read_opts;
  for (int i = 0; i < 20; i++) {
    std::string value;
    ASSERT_OK(db_->Get(read_opts, "key" + std::to_string(i), &value));
    ASSERT_EQ(value, "value" + std::to_string(i));
  }

  Close();
}

// Test that verifies the sequence number discrepancy is resolved by checking
// that LastSequence >= LastAllocatedSequence after recovery completes.
TEST_F(WritePreparedTransactionSeqnoTest, SeqnoDiscrepancyDuringErrorRecovery) {
  ASSERT_OK(Open());

  WriteOptions write_opts;
  TransactionOptions txn_opts;

  // Write initial data and flush
  for (int i = 0; i < 5; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("init_txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }
  ASSERT_OK(db_->Flush(FlushOptions()));

  // Write more transactions with two_write_queues to potentially create a gap
  // between allocated and published sequence numbers. These must be written
  // before installing the error injection callback, since the small write
  // buffer (4KB) could trigger an automatic flush during these writes.
  for (int i = 5; i < 10; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }

  // Track sequence numbers at key points
  std::atomic<uint64_t> last_seq_after_recovery{0};
  std::atomic<uint64_t> last_allocated_seq_after_recovery{0};
  std::atomic<bool> captured_seqs_after{false};

  IOStatus error_to_inject = IOStatus::IOError("Injected error");
  error_to_inject.SetRetryable(true);

  // Set up sync point dependency chain for deterministic synchronization
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeStart",
        "SeqnoDiscrepancyDuringErrorRecovery:0"},
       {"SeqnoDiscrepancyDuringErrorRecovery:1",
        "RecoverFromRetryableBGIOError:BeforeWait1"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "SeqnoDiscrepancyDuringErrorRecovery:2"}});

  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_to_inject); });

  // Capture sequence numbers after recovery completes to verify the fix
  SyncPoint::GetInstance()->SetCallBack(
      "RecoverFromRetryableBGIOError:RecoverSuccess", [&](void*) {
        DBImpl* db_impl = dbimpl();
        if (db_impl) {
          VersionSet* vs = db_impl->GetVersionSet();
          if (vs) {
            last_seq_after_recovery.store(vs->LastSequence());
            last_allocated_seq_after_recovery.store(
                vs->LastAllocatedSequence());
            captured_seqs_after.store(true);
          }
        }
      });

  SyncPoint::GetInstance()->EnableProcessing();

  // Trigger a flush that will fail
  Status flush_s = db_->Flush(FlushOptions());
  ASSERT_NOK(flush_s);

  // Wait for recovery to start, re-enable filesystem, let it proceed.
  // Clear the callback first to prevent it from re-disabling the filesystem
  // if recovery's ResumeImpl triggers WriteManifest before we re-enable.
  TEST_SYNC_POINT("SeqnoDiscrepancyDuringErrorRecovery:0");
  SyncPoint::GetInstance()->ClearCallBack(
      "VersionSet::LogAndApply:WriteManifest");
  fault_fs_->SetFilesystemActive(true);
  TEST_SYNC_POINT("SeqnoDiscrepancyDuringErrorRecovery:1");

  // Wait for recovery to complete
  TEST_SYNC_POINT("SeqnoDiscrepancyDuringErrorRecovery:2");
  SyncPoint::GetInstance()->DisableProcessing();

  // Verify that sequences were captured and are in sync after recovery
  ASSERT_TRUE(captured_seqs_after.load());
  ASSERT_GE(last_seq_after_recovery.load(),
            last_allocated_seq_after_recovery.load())
      << "LastSequence should be >= LastAllocatedSequence after recovery";

  // Close and reopen should succeed without corruption
  Close();
  ASSERT_OK(Open());

  // Verify data integrity
  ReadOptions read_opts;
  for (int i = 0; i < 10; i++) {
    std::string value;
    ASSERT_OK(db_->Get(read_opts, "key" + std::to_string(i), &value));
    ASSERT_EQ(value, "value" + std::to_string(i));
  }

  Close();
}

// Test that verifies SyncLastAndPublishedSequenceWithAllocated is called during
// ResumeImpl by checking sequence numbers before and after the sync point.
TEST_F(WritePreparedTransactionSeqnoTest, ConcurrentWritesDuringErrorRecovery) {
  ASSERT_OK(Open());

  WriteOptions write_opts;
  TransactionOptions txn_opts;

  // Write initial data and flush
  for (int i = 0; i < 5; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("init_txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }
  ASSERT_OK(db_->Flush(FlushOptions()));

  // Write more transactions. These must be written before installing the error
  // injection callback, since the small write buffer (4KB) could trigger an
  // automatic flush during these writes.
  for (int i = 5; i < 10; i++) {
    Transaction* txn = db_->BeginTransaction(write_opts, txn_opts);
    ASSERT_NE(txn, nullptr);
    ASSERT_OK(txn->SetName("txn" + std::to_string(i)));
    ASSERT_OK(txn->Put("key" + std::to_string(i), "value" + std::to_string(i)));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn->Commit());
    delete txn;
  }

  // Track sequence numbers at key points during recovery
  std::atomic<uint64_t> seq_before_resume{0};
  std::atomic<uint64_t> alloc_seq_before_resume{0};
  std::atomic<uint64_t> seq_after_resume{0};
  std::atomic<uint64_t> alloc_seq_after_resume{0};

  IOStatus error_to_inject = IOStatus::IOError("Injected error");
  error_to_inject.SetRetryable(true);

  // Set up sync point dependency chain for deterministic synchronization
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeStart",
        "ConcurrentWritesDuringErrorRecovery:0"},
       {"ConcurrentWritesDuringErrorRecovery:1",
        "RecoverFromRetryableBGIOError:BeforeWait1"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "ConcurrentWritesDuringErrorRecovery:2"}});

  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_to_inject); });

  // Capture sequences right before ResumeImpl runs the sync
  SyncPoint::GetInstance()->SetCallBack("DBImpl::ResumeImpl:Start", [&](void*) {
    DBImpl* db_impl = dbimpl();
    if (db_impl) {
      VersionSet* vs = db_impl->GetVersionSet();
      if (vs) {
        seq_before_resume.store(vs->LastSequence());
        alloc_seq_before_resume.store(vs->LastAllocatedSequence());
      }
    }
  });

  // Capture sequences right after ResumeImpl syncs them
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ResumeImpl:AfterSyncSeq", [&](void*) {
        DBImpl* db_impl = dbimpl();
        if (db_impl) {
          VersionSet* vs = db_impl->GetVersionSet();
          if (vs) {
            seq_after_resume.store(vs->LastSequence());
            alloc_seq_after_resume.store(vs->LastAllocatedSequence());
          }
        }
      });

  SyncPoint::GetInstance()->EnableProcessing();

  // Trigger a flush that will fail
  Status flush_s = db_->Flush(FlushOptions());
  ASSERT_NOK(flush_s);

  // Wait for recovery to start, re-enable filesystem, let it proceed.
  // Clear the callback first to prevent it from re-disabling the filesystem
  // if recovery's ResumeImpl triggers WriteManifest before we re-enable.
  TEST_SYNC_POINT("ConcurrentWritesDuringErrorRecovery:0");
  SyncPoint::GetInstance()->ClearCallBack(
      "VersionSet::LogAndApply:WriteManifest");
  fault_fs_->SetFilesystemActive(true);
  TEST_SYNC_POINT("ConcurrentWritesDuringErrorRecovery:1");

  // Wait for recovery to complete
  TEST_SYNC_POINT("ConcurrentWritesDuringErrorRecovery:2");
  SyncPoint::GetInstance()->DisableProcessing();

  // Verify that the AfterSyncSeq callback fired and sequences are in sync
  ASSERT_GT(seq_after_resume.load(), 0u)
      << "DBImpl::ResumeImpl:AfterSyncSeq callback should have fired";
  ASSERT_EQ(seq_after_resume.load(), alloc_seq_after_resume.load())
      << "Fix should have synced sequences";

  // Close and reopen
  Close();
  ASSERT_OK(Open());

  // Verify data integrity
  ReadOptions read_opts;
  for (int i = 0; i < 10; i++) {
    std::string value;
    ASSERT_OK(db_->Get(read_opts, "key" + std::to_string(i), &value));
    ASSERT_EQ(value, "value" + std::to_string(i));
  }

  Close();
}

// A write on the main write queue can fail after it has allocated its sequence
// numbers: its WAL record is written, and then SyncWAL() for
// WriteOptions::sync fails to record a synced closed WAL in the MANIFEST. The
// failed write skips its PreReleaseCallback, so its sequence numbers are never
// added to prepared_txns_ and are never published. A snapshot takes the
// sequence number LastPublishedSequence(), and SmallestUnCommittedSeq() can
// return LastSequence() + 1, so LastSequence() must not move past those
// sequence numbers unless LastPublishedSequence() moves too. Otherwise every
// GetSnapshot() fails the `min_uncommitted <= snapshot->number_ + 1` assertion
// in WritePreparedTxnDB::EnhanceSnapshot() until a later commit publishes past
// them. The parameter selects unordered_write, in which WriteImplWALOnly()
// sets LastSequence() for its write group; without it, the recovery fences of
// DB::Resume() are what move LastSequence() past the failed write.
class WritePreparedTransactionSeqnoFailedSyncTest
    : public WritePreparedTransactionSeqnoTest,
      public ::testing::WithParamInterface<bool> {
 protected:
  void CheckSnapshotMinUncommitted() {
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_NE(snapshot, nullptr);
    const SnapshotImpl* snapshot_impl =
        static_cast_with_check<const SnapshotImpl>(snapshot);
    EXPECT_LE(snapshot_impl->min_uncommitted_,
              snapshot_impl->GetSequenceNumber() + 1);
    db_->ReleaseSnapshot(snapshot);
  }

  void CheckValue(const std::string& key, const std::string& expected) {
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), key, &value));
    ASSERT_EQ(value, expected);
  }

  // Makes the WAL sync of a Put() with WriteOptions::sync fail after its WAL
  // write. With paranoid_checks=false, the failure sets no background error,
  // so the DB keeps running without DB::Resume().
  void FailWalSyncOfSyncPut(const std::string& key, const std::string& value) {
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SyncWalImpl:AfterSyncWAL", [](void* arg) {
          auto* wal_and_status =
              static_cast<std::pair<log::Writer*, IOStatus*>*>(arg);
          *wal_and_status->second =
              IOStatus::IOError("Injected WAL sync error");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions sync_write_options;
    sync_write_options.sync = true;
    const Status s = db_->Put(sync_write_options, key, value);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(s.code(), Status::Code::kIOError);
  }

  void WriteSstFile(const std::string& path, const std::string& key,
                    const std::string& value) {
    SstFileWriter sst_file_writer(EnvOptions(), options_);
    ASSERT_OK(sst_file_writer.Open(path));
    ASSERT_OK(sst_file_writer.Put(key, value));
    ASSERT_OK(sst_file_writer.Finish());
  }
};

TEST_P(WritePreparedTransactionSeqnoFailedSyncTest,
       SnapshotAfterFailedSyncWrite) {
  options_.unordered_write = GetParam();
  options_.track_and_verify_wals_in_manifest = true;
  // No automatic flush may sync the closed WAL before the sync write does.
  options_.write_buffer_size = 1 << 20;
  options_.max_write_buffer_number = 4;
  // Recover only through the Resume() call below.
  options_.max_bgerror_resume_count = 0;
  ASSERT_OK(Open());

  ASSERT_OK(db_->Put(WriteOptions(), "key0", "value0"));
  // Leave a closed WAL with data, which the next SyncWAL() records in the
  // MANIFEST.
  ASSERT_OK(dbimpl()->TEST_SwitchMemtable());

  VersionSet& versions = AssertNotNull(dbimpl()->GetVersionSet());
  const SequenceNumber published_before_failure =
      versions.LastPublishedSequence();

  IOStatus error_to_inject = IOStatus::IOError("Injected MANIFEST write error");
  error_to_inject.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_to_inject); });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteOptions sync_write_options;
  sync_write_options.sync = true;
  const Status s = db_->Put(sync_write_options, "key1", "value1");
  ASSERT_EQ(s.code(), Status::Code::kIOError);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);

  // The failed write allocated sequence numbers that nothing published.
  ASSERT_GT(versions.LastAllocatedSequence(), published_before_failure);
  ASSERT_EQ(versions.LastPublishedSequence(), published_before_failure);
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());

  ASSERT_OK(db_->Resume());
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
  ASSERT_EQ(versions.LastPublishedSequence(), versions.LastAllocatedSequence());
  ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());

  // The outcome of the failed write is indeterminate, so key1 is not checked.
  ASSERT_OK(db_->Put(WriteOptions(), "key2", "value2"));
  ASSERT_NO_FATAL_FAILURE(CheckValue("key0", "value0"));
  ASSERT_NO_FATAL_FAILURE(CheckValue("key2", "value2"));

  Close();
  ASSERT_OK(Open());
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
  ASSERT_NO_FATAL_FAILURE(CheckValue("key0", "value0"));
  ASSERT_NO_FATAL_FAILURE(CheckValue("key2", "value2"));
  Close();
}

// File ingestion takes sequence numbers relative to LastSequence() while all
// writes are stopped. After a failed write, LastSequence() can be behind
// LastAllocatedSequence(). An ingestion without a global sequence number must
// still publish the failed write's sequence numbers along with LastSequence(),
// and one with a global sequence number must not reuse them.
TEST_P(WritePreparedTransactionSeqnoFailedSyncTest,
       IngestionAfterFailedSyncWrite) {
  options_.unordered_write = GetParam();
  options_.paranoid_checks = false;
  ASSERT_OK(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "key0", "value0"));
  const std::string sst_file1 =
      test::PerThreadDBPath("write_prepared_seqno_test_ingest1.sst");
  const std::string sst_file2 =
      test::PerThreadDBPath("write_prepared_seqno_test_ingest2.sst");
  ASSERT_NO_FATAL_FAILURE(WriteSstFile(sst_file1, "key3", "value3"));
  ASSERT_NO_FATAL_FAILURE(WriteSstFile(sst_file2, "key4", "value4"));
  VersionSet& versions = AssertNotNull(dbimpl()->GetVersionSet());

  // Without a snapshot or an overlap, the file gets no global sequence number.
  ASSERT_NO_FATAL_FAILURE(FailWalSyncOfSyncPut("key1", "value1"));
  const SequenceNumber allocated_before_first =
      versions.LastAllocatedSequence();
  ASSERT_GT(allocated_before_first, versions.LastSequence());
  ASSERT_OK(db_->IngestExternalFile({sst_file1}, IngestExternalFileOptions()));
  // The ingestion marks one new sequence number as committed for its one file
  // before it knows that the file needs none. It uses that sequence number up,
  // so that a later prepared transaction never gets a sequence number that the
  // commit cache already lists as committed.
  ASSERT_EQ(versions.LastAllocatedSequence(), allocated_before_first + 1);
  ASSERT_EQ(versions.LastPublishedSequence(), allocated_before_first + 1);
  ASSERT_EQ(versions.LastSequence(), allocated_before_first + 1);
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());

  // With a live snapshot, the file gets a global sequence number.
  ASSERT_NO_FATAL_FAILURE(FailWalSyncOfSyncPut("key2", "value2"));
  const SequenceNumber allocated_before_second =
      versions.LastAllocatedSequence();
  ASSERT_GT(allocated_before_second, versions.LastSequence());
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->IngestExternalFile({sst_file2}, IngestExternalFileOptions()));
  db_->ReleaseSnapshot(snapshot);
  ASSERT_GT(versions.LastAllocatedSequence(), allocated_before_second);
  ASSERT_EQ(versions.LastPublishedSequence(), versions.LastAllocatedSequence());
  ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
  ASSERT_OK(env_->DeleteFile(sst_file1));
  ASSERT_OK(env_->DeleteFile(sst_file2));

  ASSERT_OK(db_->Put(WriteOptions(), "key5", "value5"));
  for (int reopen = 0; reopen < 2; ++reopen) {
    if (reopen) {
      Close();
      ASSERT_OK(Open());
      ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
    }
    ASSERT_NO_FATAL_FAILURE(CheckValue("key0", "value0"));
    ASSERT_NO_FATAL_FAILURE(CheckValue("key3", "value3"));
    ASSERT_NO_FATAL_FAILURE(CheckValue("key4", "value4"));
    ASSERT_NO_FATAL_FAILURE(CheckValue("key5", "value5"));
  }
  Close();
}

// With two write queues, WritePrepared writes its commits on the second write
// queue, which moves LastAllocatedSequence() and LastPublishedSequence() but
// not LastSequence(). An ingested file must still get a sequence number above
// every published one. After one commit, it would otherwise get the sequence
// number of the latest snapshot, which then sees the file or not depending on
// whether it was taken before or after the ingestion; after two commits,
// ingestion would also lower LastAllocatedSequence().
TEST_P(WritePreparedTransactionSeqnoFailedSyncTest, IngestionAfterCommits) {
  options_.unordered_write = GetParam();
  ASSERT_OK(Open());
  VersionSet& versions = AssertNotNull(dbimpl()->GetVersionSet());
  for (int num_commits = 1; num_commits <= 2; ++num_commits) {
    SCOPED_TRACE("num_commits=" + std::to_string(num_commits));
    const std::string suffix = std::to_string(num_commits);
    std::vector<std::unique_ptr<Transaction>> txns;
    for (int i = 0; i < num_commits; ++i) {
      txns.emplace_back(db_->BeginTransaction(WriteOptions()));
      const std::string name = "txn" + suffix + "_" + std::to_string(i);
      ASSERT_OK(txns.back()->SetName(name));
      ASSERT_OK(txns.back()->Put("key_" + name, "value"));
      ASSERT_OK(txns.back()->Prepare());
    }
    for (auto& txn : txns) {
      ASSERT_OK(txn->Commit());
    }
    ASSERT_GE(versions.LastAllocatedSequence(),
              versions.LastSequence() + num_commits);

    const std::string ingested_key = "ingested" + suffix;
    const std::string sst_file =
        test::PerThreadDBPath("write_prepared_seqno_test_ingest.sst");
    ASSERT_NO_FATAL_FAILURE(WriteSstFile(sst_file, ingested_key, "value"));
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(db_->IngestExternalFile({sst_file}, IngestExternalFileOptions()));
    ASSERT_OK(env_->DeleteFile(sst_file));

    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    SequenceNumber ingested_seqno = 0;
    for (const LiveFileMetaData& file : files) {
      if (file.smallestkey == ingested_key) {
        ingested_seqno = file.largest_seqno;
      }
    }
    ASSERT_GT(ingested_seqno, snapshot->GetSequenceNumber());
    ReadOptions snapshot_read_options;
    snapshot_read_options.snapshot = snapshot;
    std::string value;
    ASSERT_EQ(db_->Get(snapshot_read_options, ingested_key, &value).code(),
              Status::Code::kNotFound);
    db_->ReleaseSnapshot(snapshot);
    ASSERT_NO_FATAL_FAILURE(CheckValue(ingested_key, "value"));

    ASSERT_EQ(versions.LastPublishedSequence(),
              versions.LastAllocatedSequence());
    ASSERT_EQ(versions.LastSequence(), versions.LastAllocatedSequence());
    ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
  }
  Close();
}

// CreateColumnFamilyWithImport() keeps the imported files' sequence numbers and
// raises the DB's sequence numbers to the largest one if it is above
// LastSequence(). After a failed write, LastSequence() can be behind
// LastAllocatedSequence(); an imported sequence number in between must not
// lower LastAllocatedSequence().
TEST_P(WritePreparedTransactionSeqnoFailedSyncTest,
       ImportAfterFailedSyncWrite) {
  options_.unordered_write = GetParam();
  options_.paranoid_checks = false;
  ASSERT_OK(Open());
  ASSERT_OK(db_->Put(WriteOptions(), "key0", "value0"));

  ASSERT_NO_FATAL_FAILURE(FailWalSyncOfSyncPut("key1", "value1"));
  VersionSet& versions = AssertNotNull(dbimpl()->GetVersionSet());
  const SequenceNumber last_before_import = versions.LastSequence();
  const SequenceNumber allocated_before_import =
      versions.LastAllocatedSequence();
  ASSERT_GE(allocated_before_import, last_before_import + 2);

  // Export a column family whose largest sequence number lies strictly between
  // LastSequence() and LastAllocatedSequence() of the transaction DB.
  const std::string source_dbname =
      test::PerThreadDBPath("write_prepared_seqno_test_export_source");
  const std::string export_dir =
      test::PerThreadDBPath("write_prepared_seqno_test_export");
  Options source_options;
  source_options.create_if_missing = true;
  source_options.env = env_.get();
  ASSERT_OK(DestroyDB(source_dbname, source_options));
  if (env_->FileExists(export_dir).ok()) {
    ASSERT_OK(DestroyDir(env_.get(), export_dir));
  }
  ExportImportFilesMetaData* metadata = nullptr;
  {
    std::unique_ptr<DB> source_db;
    ASSERT_OK(DB::Open(source_options, source_dbname, &source_db));
    for (SequenceNumber i = 0; i <= last_before_import; ++i) {
      ASSERT_OK(source_db->Put(WriteOptions(), "import_key" + std::to_string(i),
                               "value"));
    }
    Checkpoint* checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(source_db.get(), &checkpoint));
    std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
    ASSERT_OK(checkpoint->ExportColumnFamily(source_db->DefaultColumnFamily(),
                                             export_dir, &metadata));
  }
  ASSERT_NE(metadata, nullptr);
  std::unique_ptr<ExportImportFilesMetaData> metadata_guard(metadata);
  ASSERT_EQ(metadata->files.size(), 1U);
  ASSERT_EQ(metadata->files[0].largest_seqno, last_before_import + 1);

  ColumnFamilyHandle* import_cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamilyWithImport(
      ColumnFamilyOptions(options_), "imported", ImportColumnFamilyOptions(),
      *metadata, &import_cf));
  handles_.push_back(import_cf);

  ASSERT_EQ(versions.LastAllocatedSequence(), allocated_before_import);
  ASSERT_EQ(versions.LastPublishedSequence(), allocated_before_import);
  ASSERT_EQ(versions.LastSequence(), allocated_before_import);
  ASSERT_NO_FATAL_FAILURE(CheckSnapshotMinUncommitted());
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), import_cf, "import_key0", &value));
  ASSERT_EQ(value, "value");

  Close();
  ASSERT_OK(DestroyDB(source_dbname, source_options));
  ASSERT_OK(DestroyDir(env_.get(), export_dir));
}

INSTANTIATE_TEST_CASE_P(WritePreparedTransactionSeqnoFailedSyncTest,
                        WritePreparedTransactionSeqnoFailedSyncTest,
                        ::testing::Bool());

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
