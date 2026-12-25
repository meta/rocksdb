//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Tests for fence groups on a primary DB: DBImpl::SealAtFenceImpl() seals all
// column families at a fence and records the newest immutable memtable of
// each, and DBImpl::RetireFenceGroupsThrough() drops those memtables without a
// flush. See DBImpl::FenceGroup. DBFenceModeTest tests writer fence mode
// (DBOptions::fence_mode).

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "db/db_test_util.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/periodic_task_scheduler.h"
#include "db/version_util.h"
#include "file/filename.h"
#include "file/writable_file_writer.h"
#include "memtable/flush_initiator.h"
#include "port/stack_trace.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/mock_time_env.h"
#include "test_util/sync_point.h"
#include "util/defer.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {

class DBFenceTest : public DBTestBase {
 public:
  DBFenceTest() : DBTestBase("db_fence_test", /*env_do_fsync=*/false) {}

 protected:
  using FenceGroup = DBImpl::FenceGroup;

  // Options that keep every memtable in memory until a test drops it: no
  // automatic flush (large write buffer, many memtables). Tests write with
  // NoWal(), so the WAL stays empty.
  Options FenceOptions() {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.write_buffer_size = 64 << 20;
    options.max_write_buffer_number = 16;
    return options;
  }

  WriteOptions NoWal() {
    WriteOptions wo;
    wo.disableWAL = true;
    return wo;
  }

  // A test that opens only the default column family has no handles_.
  ColumnFamilyHandle* Handle(int cf) {
    return handles_.empty() ? db_->DefaultColumnFamily() : handles_[cf];
  }

  ColumnFamilyData* Cfd(int cf) {
    return static_cast_with_check<ColumnFamilyHandleImpl>(Handle(cf))->cfd();
  }

  uint32_t CfId(int cf) { return Handle(cf)->GetID(); }

  // The ID of the mutable memtable of `cf`. A seal turns this memtable into
  // the newest immutable memtable when it is not empty.
  uint64_t MutableMemId(int cf) { return Cfd(cf)->mem()->GetID(); }

  int NumImm(int cf) { return Cfd(cf)->imm()->NumNotFlushed(); }

  std::vector<std::pair<uint64_t, std::vector<std::pair<uint32_t, uint64_t>>>>
  Groups() {
    std::vector<std::pair<uint64_t, std::vector<std::pair<uint32_t, uint64_t>>>>
        result;
    for (const FenceGroup& g : dbfull()->TEST_GetFenceGroups()) {
      result.emplace_back(g.ordinal, g.last_memtable_ids);
    }
    return result;
  }
};

TEST_F(DBFenceTest, SealRecordsNewestImmutableMemtablePerColumnFamily) {
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());

  // Fence 10: only the default column family has data. The empty "pikachu"
  // column family is not switched and has no immutable memtable.
  ASSERT_OK(Put(0, "a", "v1", NoWal()));
  const uint64_t default_mem_at_10 = MutableMemId(0);
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(0, NumImm(1));

  // Fence 20: both column families have data, and the default column family
  // is also sealed early (memtable full) between the fences. The early seal
  // joins the group of fence 20.
  ASSERT_OK(Put(0, "b", "v1", NoWal()));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable(Cfd(0)));
  ASSERT_OK(Put(0, "c", "v1", NoWal()));
  ASSERT_OK(Put(1, "d", "v1", NoWal()));
  const uint64_t default_mem_at_20 = MutableMemId(0);
  const uint64_t pikachu_mem_at_20 = MutableMemId(1);
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));
  ASSERT_EQ(3, NumImm(0));
  ASSERT_EQ(1, NumImm(1));

  const decltype(Groups()) expected = {
      {10, {{CfId(0), default_mem_at_10}, {CfId(1), 0}}},
      {20, {{CfId(0), default_mem_at_20}, {CfId(1), pikachu_mem_at_20}}}};
  ASSERT_EQ(expected, Groups());

  // An empty fence (no write since the last seal) switches nothing and
  // repeats the newest memtable IDs.
  ASSERT_OK(dbfull()->SealAtFenceImpl(30, Slice()));
  ASSERT_EQ(3, NumImm(0));
  ASSERT_EQ(1, NumImm(1));
  ASSERT_EQ(3, Groups().size());
  ASSERT_EQ(expected[1].second, Groups()[2].second);
}

TEST_F(DBFenceTest, SealRejectsNonIncreasingOrdinal) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("a", "v1", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(5, Slice()));

  ASSERT_OK(Put("b", "v1", NoWal()));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(5, Slice()).code());
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(3, Slice()).code());
  // A rejected seal switches nothing and records no group.
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, Groups().size());

  ASSERT_OK(dbfull()->SealAtFenceImpl(6, Slice()));
  ASSERT_EQ(2, NumImm(0));
  ASSERT_EQ(2, Groups().size());

  // The ordinal must keep growing after its groups are retired.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(6));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(6, Slice()).code());
  ASSERT_OK(dbfull()->SealAtFenceImpl(7, Slice()));
}

TEST_F(DBFenceTest, RetireDropsMemtablesThroughGroupWithoutFlush) {
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());

  // Records before fence 10, between fences 10 and 20, and after fence 20.
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(Put(1, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_OK(Put(1, "k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));
  ASSERT_OK(Put(0, "k30", "v", NoWal()));
  ASSERT_OK(Put(1, "k30", "v", NoWal()));

  // An iterator opened before the retire keeps its SuperVersion, so it still
  // sees the dropped records.
  std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  for (int cf : {0, 1}) {
    SCOPED_TRACE("cf " + std::to_string(cf));
    ASSERT_EQ("NOT_FOUND", Get(cf, "k10"));
    ASSERT_EQ("v", Get(cf, "k20"));
    ASSERT_EQ("v", Get(cf, "k30"));
    ASSERT_EQ(1, NumImm(cf));
  }
  ASSERT_EQ(1, Groups().size());
  ASSERT_EQ(20, Groups()[0].first);

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(20));
  for (int cf : {0, 1}) {
    SCOPED_TRACE("cf " + std::to_string(cf));
    ASSERT_EQ("NOT_FOUND", Get(cf, "k20"));
    // The mutable memtable is never dropped.
    ASSERT_EQ("v", Get(cf, "k30"));
    ASSERT_EQ(0, NumImm(cf));
  }
  ASSERT_TRUE(Groups().empty());

  // No flush ran: the DB has no SST file.
  ASSERT_EQ(0, NumTableFilesAtLevel(0, 0));
  ASSERT_EQ(0, NumTableFilesAtLevel(0, 1));

  old_iter->Seek("k10");
  ASSERT_TRUE(old_iter->Valid());
  ASSERT_EQ("k10", old_iter->key().ToString());
  ASSERT_OK(old_iter->status());
}

TEST_F(DBFenceTest, RetireCoversOlderGroups) {
  Reopen(FenceOptions());
  for (uint64_t fence : {10, 20, 30}) {
    ASSERT_OK(Put("k" + std::to_string(fence), "v", NoWal()));
    ASSERT_OK(dbfull()->SealAtFenceImpl(fence, Slice()));
  }

  // Retiring fence 20 also retires the older fence 10.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(20));
  ASSERT_EQ("NOT_FOUND", Get("k10"));
  ASSERT_EQ("NOT_FOUND", Get("k20"));
  ASSERT_EQ("v", Get("k30"));
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, Groups().size());
  ASSERT_EQ(30, Groups()[0].first);
}

TEST_F(DBFenceTest, RetireUnknownOrdinalChangesNothing) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));

  // Only an exact ordinal matches; a nearby ordinal does not.
  ASSERT_EQ(Status::Code::kNotFound,
            dbfull()->TEST_RetireFenceGroupsThrough(15).code());
  ASSERT_EQ(Status::Code::kNotFound,
            dbfull()->TEST_RetireFenceGroupsThrough(25).code());
  ASSERT_EQ(2, NumImm(0));
  ASSERT_EQ(2, Groups().size());

  // A retired ordinal is not found again.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ(Status::Code::kNotFound,
            dbfull()->TEST_RetireFenceGroupsThrough(10).code());
  ASSERT_EQ("v", Get("k20"));
}

TEST_F(DBFenceTest, RetireSkipsDroppedColumnFamily) {
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(Put(1, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));

  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));
  ASSERT_TRUE(Groups().empty());
  // The dropped column family keeps its memtable, which its handle reads.
  ASSERT_EQ(1, NumImm(1));
  ASSERT_EQ("v", Get(1, "k10"));
}

TEST_F(DBFenceTest, RetireKeepsSuperVersionOfColumnFamilyWithNothingToDrop) {
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());

  // Fence 10: "pikachu" has no data, so its group entry is 0.
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  uint64_t pikachu_sv = Cfd(1)->GetSuperVersionNumber();
  uint64_t default_sv = Cfd(0)->GetSuperVersionNumber();
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ(pikachu_sv, Cfd(1)->GetSuperVersionNumber());
  ASSERT_NE(default_sv, Cfd(0)->GetSuperVersionNumber());
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));

  // Fence 20: a flush already removed the sealed memtable of "pikachu".
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_OK(Put(1, "k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(0, NumImm(1));
  pikachu_sv = Cfd(1)->GetSuperVersionNumber();
  default_sv = Cfd(0)->GetSuperVersionNumber();
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(20));
  ASSERT_EQ(pikachu_sv, Cfd(1)->GetSuperVersionNumber());
  ASSERT_NE(default_sv, Cfd(0)->GetSuperVersionNumber());
  ASSERT_EQ("NOT_FOUND", Get(0, "k20"));
  ASSERT_EQ("v", Get(1, "k20"));
  ASSERT_TRUE(Groups().empty());
}

TEST_F(DBFenceTest, SealReturnsAbortedWhenThreadHoldsLockWAL) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("k10", "v", NoWal()));

  // The seal would wait for this thread's own LockWAL() forever.
  ASSERT_OK(db_->LockWAL());
  ASSERT_EQ(Status::Code::kAborted,
            dbfull()->SealAtFenceImpl(10, Slice()).code());
  ASSERT_EQ(0, NumImm(0));
  ASSERT_TRUE(Groups().empty());
  ASSERT_OK(db_->UnlockWAL());

  // The rejected seal did not use the ordinal.
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, Groups().size());
}

TEST_F(DBFenceTest, RetireReturnsBusyWhileFlushRuns) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));

  // Hold a flush of the sealed memtable inside the flush job.
  SyncPoint::GetInstance()->LoadDependency(
      {{"FlushJob::Start",
        "DBFenceTest::RetireReturnsBusyWhileFlushRuns:Retire"},
       {"DBFenceTest::RetireReturnsBusyWhileFlushRuns:Retired",
        "FlushJob::WriteLevel0Table"}});
  SyncPoint::GetInstance()->EnableProcessing();
  FlushOptions fo;
  fo.wait = false;
  ASSERT_OK(db_->Flush(fo));

  TEST_SYNC_POINT("DBFenceTest::RetireReturnsBusyWhileFlushRuns:Retire");
  ASSERT_EQ(Status::Code::kBusy,
            dbfull()->TEST_RetireFenceGroupsThrough(10).code());
  ASSERT_EQ(1, Groups().size());
  TEST_SYNC_POINT("DBFenceTest::RetireReturnsBusyWhileFlushRuns:Retired");

  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // After the flush, the group has nothing left to drop, and the record is
  // in the SST file.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("v", Get("k10"));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
}

TEST_F(DBFenceTest, RetireBusyInSecondColumnFamilyChangesNothing) {
  // Group entries follow the column family order, default first. A flush of
  // "pikachu" makes the retire Busy only after it has checked the default
  // column family, which has a memtable to drop. That memtable must stay.
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(Put(1, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));

  SyncPoint::GetInstance()->LoadDependency(
      {{"FlushJob::Start",
        "DBFenceTest::RetireBusyInSecondColumnFamilyChangesNothing:Retire"},
       {"DBFenceTest::RetireBusyInSecondColumnFamilyChangesNothing:Retired",
        "FlushJob::WriteLevel0Table"}});
  SyncPoint::GetInstance()->EnableProcessing();
  FlushOptions fo;
  fo.wait = false;
  ASSERT_OK(db_->Flush(fo, handles_[1]));

  TEST_SYNC_POINT(
      "DBFenceTest::RetireBusyInSecondColumnFamilyChangesNothing:Retire");
  const uint64_t default_sv = Cfd(0)->GetSuperVersionNumber();
  Status retire_status = dbfull()->TEST_RetireFenceGroupsThrough(10);
  TEST_SYNC_POINT(
      "DBFenceTest::RetireBusyInSecondColumnFamilyChangesNothing:Retired");
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable(handles_[1]));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(Status::Code::kBusy, retire_status.code());
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(default_sv, Cfd(0)->GetSuperVersionNumber());
  ASSERT_EQ("v", Get(0, "k10"));
  ASSERT_EQ(1, Groups().size());

  // After the flush, the retire drops the memtable of the default column
  // family.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));
  ASSERT_EQ("v", Get(1, "k10"));
  ASSERT_TRUE(Groups().empty());
}

// The seal works with two_write_queues, and with atomic_flush it marks the
// sealed memtables for the next atomic flush.
TEST_F(DBFenceTest, SealWithTwoWriteQueuesAndAtomicFlush) {
  Options options = FenceOptions();
  options.two_write_queues = true;
  options.atomic_flush = true;
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(Put(1, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  for (int cf : {0, 1}) {
    SCOPED_TRACE("cf " + std::to_string(cf));
    ASSERT_EQ(Groups()[0].second[cf].second,
              Cfd(cf)->imm()->GetLatestMemTableID(true /* for_atomic_flush */));
  }
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, NumImm(1));

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));
  ASSERT_EQ("NOT_FOUND", Get(1, "k10"));
  ASSERT_EQ("v", Get(0, "k20"));

  // A later atomic flush writes only the data after the fence.
  ASSERT_OK(Flush({0, 1}));
  ASSERT_EQ(1, NumTableFilesAtLevel(0, 0));
  ASSERT_EQ(0, NumTableFilesAtLevel(0, 1));
  ASSERT_EQ("v", Get(0, "k20"));
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));
}

TEST_F(DBFenceTest, RetireWakesWriterStoppedByImmutableMemtableCount) {
  // With max_write_buffer_number = 2, two sealed memtables stop writes, and
  // no flush is queued to end the stop.
  Options options = FenceOptions();
  options.max_write_buffer_number = 2;
  // The periodic task that triggers compactions also signals bg_cv_, and it
  // runs at least as often as the stats periods. Turn them off, so that its
  // next run is hours away (see max_compaction_trigger_wakeup_seconds) and
  // only the retire can wake the stopped writer.
  options.stats_dump_period_sec = 0;
  options.stats_persist_period_sec = 0;
  Reopen(options);
  // Retire the newest group on every exit, also after a failed assert.
  // Otherwise the flush at close waits for the sealed memtable to be flushed
  // first, and nothing has queued that flush.
  Defer retire_groups([this]() {
    std::vector<FenceGroup> groups = dbfull()->TEST_GetFenceGroups();
    if (!groups.empty()) {
      EXPECT_OK(dbfull()->TEST_RetireFenceGroupsThrough(groups.back().ordinal));
    }
  });
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));
  ASSERT_EQ(2, NumImm(0));

  // Retire only after the writer waits in DelayWrite().
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::DelayWrite:Wait",
        "DBFenceTest::RetireWakesWriterStoppedByImmutableMemtableCount:"
        "Retire"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Status put_status;
  port::Thread writer([&]() { put_status = Put("k30", "v", NoWal()); });

  TEST_SYNC_POINT(
      "DBFenceTest::RetireWakesWriterStoppedByImmutableMemtableCount:Retire");
  Status retire_status = dbfull()->TEST_RetireFenceGroupsThrough(10);
  // Join before any assert, so that a failed assert does not destroy a
  // joinable thread.
  writer.join();
  ASSERT_OK(retire_status);
  ASSERT_OK(put_status);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ("NOT_FOUND", Get("k10"));
  ASSERT_EQ("v", Get("k20"));
  ASSERT_EQ("v", Get("k30"));
}

// The retire refreshes the write buffer manager accounting: a column family
// whose sealed memtables are gone becomes a flush candidate again.
TEST_F(DBFenceTest, RetireRefreshesWriteBufferManagerFlushableMemory) {
  Options options = FenceOptions();
  // kFlushLargestAcrossDBs makes the manager track flushable memory. The
  // large buffer and no stall keep the write buffer manager from flushing.
  options.write_buffer_manager = std::make_shared<WriteBufferManager>(
      size_t{1} << 30 /* buffer_size */, nullptr /* cache */,
      false /* allow_stall */, WriteBufferFlushPolicy::kFlushLargestAcrossDBs);
  Reopen(options);
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_OK(Put("k20", "v", NoWal()));
  // Rebuild the accounting now, and let the manager's refresh thread finish
  // the refresh that the first write to each memtable requested. After this,
  // only the retire below can change the value.
  dbfull()->TEST_GetWBMFlushableMemUsage();
  options.write_buffer_manager->TEST_WaitForFlushInitiatorRefresh();
  FlushInitiator* initiator = dbfull()->TEST_GetWBMFlushInitiator();
  // The sealed memtable makes the column family count as a pending flush, so
  // it is not a flush candidate.
  ASSERT_EQ(0, initiator->GetLargestFlushableCFMem());

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  // With no sealed memtable left, the mutable memtable makes it a candidate.
  ASSERT_GT(initiator->GetLargestFlushableCFMem(), 0);
}

// A flush that runs on newer memtables only makes the retire Busy, even if
// the memtables of the group are not being flushed. This happens when two
// flush jobs of one column family run and the older one rolls back. The test
// makes that state directly: it picks both sealed memtables for a flush, then
// rolls back the older one, which belongs to fence group 10.
TEST_F(DBFenceTest, RetireReturnsBusyWhileNewerFlushRuns) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20, Slice()));
  ASSERT_EQ(2, NumImm(0));

  // No flush job runs behind this pick, so every assert below comes after
  // the pick is rolled back. A memtable that stays marked as being flushed
  // would make the flush at close wait forever.
  autovector<ReadOnlyMemTable*> picked;
  {
    InstrumentedMutexLock l(dbfull()->mutex());
    Cfd(0)->imm()->PickMemtablesToFlush(MutableMemId(0) - 1, &picked);
    if (picked.size() != 2) {
      Cfd(0)->imm()->RollbackMemtableFlush(
          picked, /*rollback_succeeding_memtables=*/false);
    }
  }
  ASSERT_EQ(2, picked.size());
  {
    InstrumentedMutexLock l(dbfull()->mutex());
    autovector<ReadOnlyMemTable*> older;
    older.push_back(picked[0]);
    Cfd(0)->imm()->RollbackMemtableFlush(
        older, /*rollback_succeeding_memtables=*/false);
  }
  const Status busy_status = dbfull()->TEST_RetireFenceGroupsThrough(10);
  const int num_imm_while_busy = NumImm(0);
  const std::string k10_while_busy = Get("k10");
  // End the newer flush (here: roll it back) before any assert.
  {
    InstrumentedMutexLock l(dbfull()->mutex());
    autovector<ReadOnlyMemTable*> newer;
    newer.push_back(picked[1]);
    Cfd(0)->imm()->RollbackMemtableFlush(
        newer, /*rollback_succeeding_memtables=*/false);
  }
  ASSERT_EQ(Status::Code::kBusy, busy_status.code());
  ASSERT_EQ(2, num_imm_while_busy);
  ASSERT_EQ("v", k10_while_busy);
  // With the newer flush ended, the retire runs.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(20));
  ASSERT_EQ(0, NumImm(0));
}

TEST_F(DBFenceTest, RetireBeforeQueuedFlushStarts) {
  // A manual flush is queued but cannot start, because a sleeping task holds
  // the only flush thread. The retire then drops the memtable that the flush
  // request covers, and the flush later finds nothing to write.
  Reopen(FenceOptions());
  env_->SetBackgroundThreads(1, Env::Priority::HIGH);
  test::SleepingBackgroundTask sleeping_task;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                 Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();

  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));
  FlushOptions fo;
  fo.wait = false;
  ASSERT_OK(db_->Flush(fo));

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  sleeping_task.WakeUp();
  sleeping_task.WaitUntilDone();
  // Wait for the flush job itself, not only for the immutable memtable count,
  // which is already 0 after the retire.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_EQ("NOT_FOUND", Get("k10"));
  ASSERT_EQ(0, NumImm(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
}

TEST_F(DBFenceTest, RetireMovesMemtablesToHistory) {
  // With max_write_buffer_size_to_maintain > 0, a dropped memtable moves to
  // the memtable history like a flushed one. Reads no longer see it.
  Options options = FenceOptions();
  options.max_write_buffer_size_to_maintain = 64 << 20;
  Reopen(options);
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10, Slice()));

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("NOT_FOUND", Get("k10"));
  ASSERT_EQ(0, NumImm(0));
  ASSERT_EQ(1, Cfd(0)->imm()->NumFlushed());
}

// Tests for writer fence mode (DBOptions::fence_mode): after DB::SealAtFence(),
// the flush job that completes a fence group, or a token-only commit, writes a
// fence token to the MANIFEST (DBImpl::FenceTokenForCommit()).
class DBFenceModeTest : public DBFenceTest {
 protected:
  Options FenceModeOptions() {
    Options options = FenceOptions();
    options.fence_mode = true;
    options.atomic_flush = true;
    return options;
  }

  Status Seal(uint64_t ordinal) {
    FenceToken token;
    token.ordinal = ordinal;
    token.payload = "p" + std::to_string(ordinal);
    return db_->SealAtFence(SealAtFenceOptions(), token);
  }

  // Returns the latest fence ordinal in the MANIFEST, or 0 if none, and
  // checks that its payload matches Seal().
  uint64_t LatestFence() {
    FenceToken token;
    Status s = db_->GetLatestFence(&token);
    if (s.IsNotFound()) {
      return 0;
    }
    EXPECT_OK(s);
    EXPECT_EQ("p" + std::to_string(token.ordinal), token.payload);
    return token.ordinal;
  }

  // Seals at `ordinal` while an automatic error recovery stops background
  // work, then lets the recovery finish. The recovery thread waits before it
  // takes the DB mutex, so that the seal can run. The flush queue drops the
  // seal's request, and the recovery queues no flush when no memtable is left.
  void SealDuringErrorRecovery(uint64_t ordinal) {
    // On every exit, also after a failed ASSERT, release the recovery thread,
    // so that Close() does not wait for it.
    Defer release([]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->LoadDependency({});
      SyncPoint::GetInstance()->ClearTrace();
    });
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBFenceModeTest::SealDuringErrorRecovery:Sealed",
          "RecoverFromRetryableBGIOError:BeforeStart"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess",
          "DBFenceModeTest::SealDuringErrorRecovery:Recovered"}});
    SyncPoint::GetInstance()->EnableProcessing();
    IOStatus error = IOStatus::IOError("Retryable IO Error");
    error.SetRetryable(true);
    dbfull()->TEST_SetBGError(error, BackgroundErrorReason::kFlushNoWAL);
    ASSERT_EQ(Status::Severity::kSoftError,
              dbfull()->TEST_GetBGError().severity());
    ASSERT_OK(Seal(ordinal));
    // While background work is stopped, the task does not call
    // ScheduleFenceFlush() either.
    std::atomic<int> queued{0};
    SyncPoint::GetInstance()->SetCallBack("DBImpl::PublishFenceToken:Queued",
                                          [&](void*) { queued++; });
    dbfull()->TEST_PublishFenceToken();
    SyncPoint::GetInstance()->ClearCallBack("DBImpl::PublishFenceToken:Queued");
    ASSERT_EQ(0, queued.load());
    TEST_SYNC_POINT("DBFenceModeTest::SealDuringErrorRecovery:Sealed");
    TEST_SYNC_POINT("DBFenceModeTest::SealDuringErrorRecovery:Recovered");
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }

  // One MANIFEST record, as the fence tests check it.
  struct ManifestRecord {
    uint64_t fence_ordinal = 0;  // 0 if the record has no fence token
    size_t new_files = 0;
    SequenceNumber last_sequence = 0;
  };

  // Reads the records of the current MANIFEST of the open DB, in order.
  std::vector<ManifestRecord> ReadManifest() {
    std::vector<ManifestRecord> records;
    std::string current;
    EXPECT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current));
    if (current.empty()) {
      return records;
    }
    current.resize(current.size() - 1);  // Remove the trailing newline.
    std::unique_ptr<SequentialFileReader> file_reader;
    EXPECT_OK(SequentialFileReader::Create(
        env_->GetFileSystem(), dbname_ + "/" + current, FileOptions(),
        &file_reader, nullptr, nullptr));
    log::Reader reader(nullptr, std::move(file_reader), nullptr,
                       true /* checksum */, 0 /* log_number */);
    std::string scratch;
    Slice record;
    while (reader.ReadRecord(&record, &scratch)) {
      VersionEdit edit;
      EXPECT_OK(edit.DecodeFrom(record));
      ManifestRecord r;
      r.fence_ordinal = edit.HasFenceToken() ? edit.GetFenceOrdinal() : 0;
      r.new_files = edit.GetNewFiles().size();
      r.last_sequence = edit.HasLastSequence() ? edit.GetLastSequence() : 0;
      records.push_back(r);
    }
    return records;
  }

  // Returns the order of the token and file records in the current MANIFEST:
  // the token ordinal for a record with a token, or 0 for a file edit.
  std::vector<uint64_t> TokenAndFileOrder() {
    std::vector<uint64_t> order;
    for (const ManifestRecord& r : ReadManifest()) {
      if (r.fence_ordinal > 0) {
        order.push_back(r.fence_ordinal);
      } else if (r.new_files > 0) {
        order.push_back(0);
      }
    }
    return order;
  }
};

// Collects the largest sequence number of each flushed file.
class FlushSeqnoListener : public EventListener {
 public:
  void OnFlushCompleted(DB* /*db*/, const FlushJobInfo& info) override {
    std::lock_guard<std::mutex> lock(mu_);
    largest_seqnos_.push_back(info.largest_seqno);
  }
  std::vector<SequenceNumber> LargestSeqnos() {
    std::lock_guard<std::mutex> lock(mu_);
    return largest_seqnos_;
  }

 private:
  std::mutex mu_;
  std::vector<SequenceNumber> largest_seqnos_;
};

TEST_F(DBFenceModeTest, SealFlushesThroughFenceAndWritesToken) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_EQ(0, LatestFence());

  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Put(1, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  // Written after fence 10, so the job through fence 10 does not persist it.
  ASSERT_OK(Put(0, "b", "v", NoWal()));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ(1, NumTableFilesAtLevel(0, 0));
  ASSERT_EQ(1, NumTableFilesAtLevel(0, 1));
  ASSERT_EQ(0, NumImm(0));
  ASSERT_FALSE(Cfd(0)->mem()->IsEmpty());

  // The shutdown flush of Close() also persists the data after the fence,
  // with no token. The reopen recovers token 10 plus that later data
  // (DBOptions::fence_mode).
  ReopenWithColumnFamilies({"default", "pikachu"}, FenceModeOptions());
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get(0, "a"));
  ASSERT_EQ("v", Get(1, "a"));
  ASSERT_EQ("v", Get(0, "b"));
}

// A Flush() persists everything, also the data after the newest fence: first
// one job through the fence, which writes the token, then one job for the
// later data, which writes no token.
TEST_F(DBFenceModeTest, FlushPersistsDataAfterFenceWithoutToken) {
  for (bool wait : {true, false}) {
    SCOPED_TRACE("wait " + std::to_string(wait));
    Options options = FenceModeOptions();
    auto listener = std::make_shared<FlushSeqnoListener>();
    options.listeners.push_back(listener);
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    const SequenceNumber seal_seq = db_->GetLatestSequenceNumber();
    ASSERT_OK(Put("b", "v", NoWal()));
    FlushOptions fo;
    fo.wait = wait;
    // With wait = true, this also checks that the job for the later data is
    // queued after the job through the fence.
    ASSERT_OK(db_->Flush(fo));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

    ASSERT_EQ(10, LatestFence());
    ASSERT_EQ(2, NumTableFilesAtLevel(0));
    ASSERT_EQ(0, NumImm(0));
    ASSERT_TRUE(Cfd(0)->mem()->IsEmpty());
    const std::vector<SequenceNumber> largest = listener->LargestSeqnos();
    ASSERT_EQ(2, largest.size());
    ASSERT_LE(largest[0], seal_seq);
    ASSERT_GT(largest[1], seal_seq);

    // MANIFEST: the token edit comes first, and the edit of the later data
    // has no token. Its last sequence number is above the token edit's, which
    // the open uses to tell that data after the token was persisted
    // (VersionSet::latest_fence_token_last_sequence()).
    std::vector<ManifestRecord> records;
    for (const ManifestRecord& r : ReadManifest()) {
      if (r.new_files > 0) {
        records.push_back(r);
      }
    }
    ASSERT_EQ(2, records.size());
    ASSERT_EQ(10, records[0].fence_ordinal);
    ASSERT_EQ(0, records[1].fence_ordinal);
    ASSERT_GT(records[1].last_sequence, records[0].last_sequence);

    // The seal of an interval with no memtable left writes its token alone,
    // at once.
    ASSERT_OK(Seal(20));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(20, LatestFence());
    ASSERT_EQ(2, NumTableFilesAtLevel(0));
  }
}

// A memtable flush of data after the fence never commits before the token of
// a fence whose interval a flush persisted before the seal.
TEST_F(DBFenceModeTest, TokenOfFlushedIntervalCommitsBeforeLaterData) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions()));
  // Interval (10, 20] is already persisted, so the seal switches nothing.
  ASSERT_OK(Seal(20));
  ASSERT_OK(Put("c", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
  ASSERT_EQ((std::vector<uint64_t>{10, 0, 20, 0}), TokenAndFileOrder());
}

// The token is decided at the commit: a seal that comes after an untokened
// job picked its memtables gives that job the token, if nothing was written
// between the pick and the seal. With a write in that window, in either of
// two column families, the job gets no token, and the next job writes it.
TEST_F(DBFenceModeTest, SealAfterJobPickedMemtables) {
  for (int write_before_seal : {-1, 0, 1}) {
    SCOPED_TRACE("write_before_seal " + std::to_string(write_before_seal));
    DestroyAndReopen(FenceModeOptions());
    CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
    ASSERT_OK(Put(0, "a", "v", NoWal()));
    ASSERT_OK(Put(1, "a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(10, LatestFence());

    // Only column family 0 has data in (10, 20].
    ASSERT_OK(Put(0, "b", "v", NoWal()));
    SyncPoint::GetInstance()->LoadDependency(
        {{"FlushJob::Start", "DBFenceModeTest::SealAfterJobPicked:Seal"},
         {"DBFenceModeTest::SealAfterJobPicked:Sealed",
          "FlushJob::WriteLevel0Table"}});
    SyncPoint::GetInstance()->EnableProcessing();
    FlushOptions fo;
    fo.wait = false;
    ASSERT_OK(db_->Flush(fo));
    TEST_SYNC_POINT("DBFenceModeTest::SealAfterJobPicked:Seal");
    if (write_before_seal >= 0) {
      ASSERT_OK(Put(write_before_seal, "c", "v", NoWal()));
    }
    ASSERT_OK(Seal(20));
    TEST_SYNC_POINT("DBFenceModeTest::SealAfterJobPicked:Sealed");
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();

    ASSERT_EQ(20, LatestFence());
    // One entry per flush job: a job over two column families writes one
    // edit per column family, with the same token.
    std::vector<uint64_t> tokens_of_file_edits;
    for (const ManifestRecord& r : ReadManifest()) {
      if (r.new_files > 0 && (tokens_of_file_edits.empty() ||
                              tokens_of_file_edits.back() != r.fence_ordinal)) {
        tokens_of_file_edits.push_back(r.fence_ordinal);
      }
    }
    if (write_before_seal < 0) {
      // The job of "b" holds the rest of fence group 20.
      ASSERT_EQ((std::vector<uint64_t>{10, 20}), tokens_of_file_edits);
    } else {
      // The job of "b" misses "c", so the job of "c" writes the token.
      ASSERT_EQ((std::vector<uint64_t>{10, 0, 20}), tokens_of_file_edits);
    }
    ASSERT_EQ("v", Get(0, "b"));
  }
}

// The token-only commit releases the DB mutex for its MANIFEST write. A seal
// that switches no memtable, then a write and a memtable switch, can land in
// that window. The job then commits the newer token alone before it flushes
// the later write, so the MANIFEST keeps each token before the data after its
// fence.
TEST_F(DBFenceModeTest, SealDuringTokenOnlyCommitKeepsOrder) {
  Options options = FenceModeOptions();
  // A compaction edit must not add a file record to the asserted order.
  options.disable_auto_compactions = true;
  Reopen(options);
  // Persist "a" before the first seal, so that the seal at 10 switches
  // nothing and needs a token-only commit.
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions()));

  // Only the first token-only commit (token 10) runs the window.
  std::atomic<int> token_commits{0};
  std::atomic<bool> in_token_commit{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CommitFenceTokenOnly:BeforeLogAndApply", [&](void*) {
        if (token_commits.fetch_add(1) == 0) {
          in_token_commit = true;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (!in_token_commit.exchange(false)) {
          return;
        }
        // The DB mutex is released here. Group 20 has no memtable, and "x"
        // is after fence 20.
        port::Thread t([&]() {
          EXPECT_OK(Seal(20));
          EXPECT_OK(Put("x", "v", NoWal()));
          FlushOptions fo;
          fo.wait = false;
          EXPECT_OK(db_->Flush(fo));
        });
        t.join();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(20, LatestFence());
  // The file of "a", token 10, token 20, then the file of "x".
  ASSERT_EQ((std::vector<uint64_t>{0, 10, 20, 0}), TokenAndFileOrder());
  ASSERT_EQ("v", Get("x"));
}

// A job that persists the memtables through a fence group still writes that
// group's token when a newer seal drops the group while the job runs. So
// tokens keep growing when each job takes longer than the time between two
// seals.
TEST_F(DBFenceModeTest, NewerSealKeepsTokenOfRunningJob) {
  Options options = FenceModeOptions();
  // A compaction edit would add files with no token.
  options.disable_auto_compactions = true;
  Reopen(options);
  for (uint64_t round = 1; round <= 3; ++round) {
    SCOPED_TRACE("round " + std::to_string(round));
    const uint64_t job_fence = round * 10;
    const uint64_t newer_fence = job_fence + 5;
    // The job through job_fence waits after it picked its memtables, until
    // the test sealed the newer fence.
    SyncPoint::GetInstance()->LoadDependency(
        {{"FlushJob::Start", "DBFenceModeTest::NewerSealKeepsToken:Seal"},
         {"DBFenceModeTest::NewerSealKeepsToken:Sealed",
          "FlushJob::WriteLevel0Table"}});
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Put("a" + std::to_string(round), "v", NoWal()));
    ASSERT_OK(Seal(job_fence));
    TEST_SYNC_POINT("DBFenceModeTest::NewerSealKeepsToken:Seal");
    ASSERT_OK(Put("b" + std::to_string(round), "v", NoWal()));
    ASSERT_OK(Seal(newer_fence));
    TEST_SYNC_POINT("DBFenceModeTest::NewerSealKeepsToken:Sealed");
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearTrace();

    ASSERT_EQ(newer_fence, LatestFence());
    // Each file edit carries the token of the group that its job completed.
    std::vector<uint64_t> tokens_of_file_edits;
    for (const ManifestRecord& r : ReadManifest()) {
      if (r.new_files > 0) {
        tokens_of_file_edits.push_back(r.fence_ordinal);
      }
    }
    ASSERT_GE(tokens_of_file_edits.size(), 2);
    ASSERT_EQ(job_fence, tokens_of_file_edits[tokens_of_file_edits.size() - 2]);
    ASSERT_EQ(newer_fence, tokens_of_file_edits.back());
  }
}

// A memtable switch over several column families releases the DB mutex
// between them. A flush that runs in that window persists nothing of the
// partial switch, so that every flush is a consistent cut across column
// families.
TEST_F(DBFenceModeTest, FlushDuringMultiColumnFamilySwitchTakesNoPartialCut) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Put(1, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(0, "b", "v", NoWal()));
  ASSERT_OK(Put(1, "b", "v", NoWal()));

  std::atomic<bool> in_seal{false};
  std::atomic<int> switches{0};
  int files_in_window = -1;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:BeforeRelock", [&](void*) {
        // The second switch of the seal: column family 0 is switched, column
        // family 1 is not yet.
        if (in_seal && switches.fetch_add(1) == 1) {
          dbfull()->TEST_ScheduleFenceFlush();
          EXPECT_OK(dbfull()->TEST_WaitForBackgroundWork());
          files_in_window =
              NumTableFilesAtLevel(0, 0) + NumTableFilesAtLevel(0, 1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  in_seal = true;
  ASSERT_OK(Seal(20));
  in_seal = false;
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(2, files_in_window);
  ASSERT_EQ(20, LatestFence());
  ASSERT_EQ(2, NumTableFilesAtLevel(0, 0));
  ASSERT_EQ(2, NumTableFilesAtLevel(0, 1));
}

// CompactRange() flushes the data after the fence too, and compacts it.
TEST_F(DBFenceModeTest, CompactRangeCompactsDataAfterFence) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_TRUE(Cfd(0)->mem()->IsEmpty());
  ASSERT_EQ(0, NumImm(0));
  ASSERT_EQ("v", Get("a"));
  ASSERT_EQ("v", Get("b"));
}

// A checkpoint flushes the data after the fence too. Opened as a writer, it
// holds token 10 plus that later data.
TEST_F(DBFenceModeTest, CheckpointHoldsDataAfterFence) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Put("b", "v", NoWal()));
  Checkpoint* checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
  std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  ASSERT_OK(DestroyDir(env_, checkpoint_dir));
  ASSERT_OK(
      checkpoint->CreateCheckpoint(checkpoint_dir, 0 /* log_size_for_flush */));
  Close();
  std::unique_ptr<DB> copy;
  ASSERT_OK(DB::Open(FenceModeOptions(), checkpoint_dir, &copy));
  FenceToken token;
  ASSERT_OK(copy->GetLatestFence(&token));
  ASSERT_EQ(10, token.ordinal);
  std::string value;
  ASSERT_OK(copy->Get(ReadOptions(), "b", &value));
  ASSERT_EQ("v", value);
  copy.reset();
  ASSERT_OK(DestroyDir(env_, checkpoint_dir));
}

TEST_F(DBFenceModeTest, TokenSurvivesManifestRollAndReopen) {
  Options options = FenceModeOptions();
  // A tiny limit makes every MANIFEST write start a new MANIFEST file, which
  // restates the token in its full state.
  options.max_manifest_file_size = 1;
  // max_manifest_file_size is only a lower bound; with a space
  // amplification limit of 0, every MANIFEST write starts a new MANIFEST.
  options.max_manifest_space_amp_pct = 0;
  CreateAndReopenWithCF({"pikachu", "eevee"}, options);
  for (uint64_t fence : {10, 20, 30}) {
    for (int cf : {0, 1, 2}) {
      ASSERT_OK(Put(cf, "k" + std::to_string(fence), "v", NoWal()));
    }
    const uint64_t manifest_before = dbfull()->TEST_Current_Manifest_FileNo();
    ASSERT_OK(Seal(fence));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(fence, LatestFence());
    // The fence flush started a new MANIFEST.
    ASSERT_NE(manifest_before, dbfull()->TEST_Current_Manifest_FileNo());
  }
  // Each open writes a new MANIFEST from the full state of the previous one.
  for (int i = 0; i < 3; ++i) {
    ReopenWithColumnFamilies({"default", "pikachu", "eevee"}, options);
    ASSERT_EQ(30, LatestFence());
    for (int cf : {0, 1, 2}) {
      ASSERT_EQ("v", Get(cf, "k30"));
    }
  }
  ASSERT_OK(Put(0, "k40", "v", NoWal()));
  ASSERT_OK(Seal(40));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ReopenWithColumnFamilies({"default", "pikachu", "eevee"}, options);
  ASSERT_EQ(40, LatestFence());
}

TEST_F(DBFenceModeTest, TokenedDbRejectsReadWriteOpenWithoutFenceMode) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();

  Options options = FenceModeOptions();
  options.fence_mode = false;
  ASSERT_EQ(Status::Code::kInvalidArgument, TryReopen(options).code());
  // A read-only open never flushes, so it is allowed.
  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_EQ("v", Get("a"));
  Close();
  ASSERT_OK(TryReopen(FenceModeOptions()));
  ASSERT_EQ(10, LatestFence());
}

// A failed MANIFEST write of a fence token is unrecoverable, for the commit of
// a flush and for a token-only commit (a seal with no write after the previous
// fence).
TEST_F(DBFenceModeTest, FailedTokenedManifestWriteIsUnrecoverable) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  // Close before fault_env goes away, also after a failed assert.
  Defer close_before_env([this]() { Close(); });
  for (bool token_only : {false, true}) {
    SCOPED_TRACE("token_only " + std::to_string(token_only));
    Options options = FenceModeOptions();
    options.env = fault_env.get();
    // Automatic recovery is on, and must not run for this error.
    options.max_bgerror_resume_count = 2;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(10, LatestFence());

    IOStatus error = IOStatus::IOError("Retryable IO Error");
    error.SetRetryable(true);
    int token_only_commits = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::CommitFenceTokenOnly:BeforeLogAndApply",
        [&](void*) { ++token_only_commits; });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AddRecord",
        [&](void*) { fault_fs->SetFilesystemActive(false, error); });
    SyncPoint::GetInstance()->EnableProcessing();
    if (!token_only) {
      ASSERT_OK(Put("b", "v", NoWal()));
    }
    ASSERT_OK(Seal(20));
    ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs->SetFilesystemActive(true);

    ASSERT_EQ(token_only ? 1 : 0, token_only_commits);
    ASSERT_EQ(Status::Severity::kUnrecoverableError,
              dbfull()->TEST_GetBGError().severity());
    ASSERT_NOK(dbfull()->Resume());
    ASSERT_EQ(10, LatestFence());

    // A reopen recovers from what the MANIFEST holds.
    Close();
    Reopen(options);
    ASSERT_EQ(10, LatestFence());
    ASSERT_EQ("v", Get("a"));
    ASSERT_OK(Put("b", "v", NoWal()));
    ASSERT_OK(Seal(20));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(20, LatestFence());
    Close();
  }
}

TEST_F(DBFenceModeTest, OfflineToolsKeepOrRejectToken) {
  Options options = FenceModeOptions();
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();

  // RepairDB would write a MANIFEST without the token.
  ASSERT_EQ(Status::Code::kNotSupported, RepairDB(dbname_, options).code());

  // ldb reduce_levels writes a new MANIFEST from the full state, which keeps
  // the token. Like ldb, pass options with the DB path set.
  options.db_paths.emplace_back(dbname_, std::numeric_limits<uint64_t>::max());
  ASSERT_OK(VersionSet::ReduceNumberOfLevels(dbname_, &options, FileOptions(),
                                             3 /* new_levels */));
  options.num_levels = 3;
  options.db_paths.clear();
  Reopen(options);
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get("a"));
}

// With fence_mode set, RepairDB fails when it cannot open a MANIFEST, because
// it cannot tell whether that MANIFEST holds a token. The DB keeps its MANIFEST
// and token, so a retry gets the usual rejection.
TEST_F(DBFenceModeTest, RepairFailsOnManifestOpenError) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  // Close before fault_env goes away, also after a failed assert.
  Defer close_before_env([this]() { Close(); });
  Options options = FenceModeOptions();
  options.env = fault_env.get();
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();

  // RepairDB runs on this thread, so a thread-local read error hits its first
  // read: the open of the MANIFEST in the token scan.
  fault_fs->SetThreadLocalErrorContext(FaultInjectionIOType::kRead, 7,
                                       1 /* one_in */, true /* retryable */,
                                       false /* has_data_loss */);
  fault_fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  const Status repair_status = RepairDB(dbname_, options);
  fault_fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  ASSERT_EQ(Status::Code::kIOError, repair_status.code())
      << repair_status.ToString();

  ASSERT_EQ(Status::Code::kNotSupported, RepairDB(dbname_, options).code());
  Reopen(options);
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get("a"));
}

// The token scan of RepairDB finds the MANIFEST in the DB directory also when
// db_paths does not include that directory.
TEST_F(DBFenceModeTest, RepairSeesTokenWhenDbPathsSkipDbDir) {
  Options options = FenceModeOptions();
  options.db_paths = {{dbname_ + "/sst", std::numeric_limits<uint64_t>::max()}};
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();

  ASSERT_EQ(Status::Code::kNotSupported, RepairDB(dbname_, options).code());
  Reopen(options);
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get("a"));
}

// With fence_mode set, RepairDB also fails on a read error after the MANIFEST
// open, because the unread part may hold a token.
TEST_F(DBFenceModeTest, RepairFailsOnManifestReadError) {
  Options options = FenceModeOptions();
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();

  // The first log read of RepairDB is the read of the MANIFEST in the token
  // scan. Fail only that read.
  int reads = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "LogReader::ReadMore:AfterReadFile", [&](void* arg) {
        if (reads++ == 0) {
          *static_cast<Status*>(arg) = Status::IOError("injected read error");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status repair_status = RepairDB(dbname_, options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Status::Code::kIOError, repair_status.code())
      << repair_status.ToString();

  ASSERT_EQ(Status::Code::kNotSupported, RepairDB(dbname_, options).code());
  Reopen(options);
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get("a"));
}

// Without fence_mode, RepairDB skips a MANIFEST that it cannot open and
// repairs the DB, as it does without the token scan.
TEST_F(DBFenceModeTest, PlainRepairSkipsManifestOpenError) {
  Options options = CurrentOptions();
  Reopen(options);
  ASSERT_OK(Put("a", "v"));
  ASSERT_OK(Flush());
  Close();

  int opens = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "Repairer::CheckNoFenceToken:AfterOpen", [&](void* arg) {
        ++opens;
        *static_cast<Status*>(arg) = Status::IOError("injected open error");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status repair_status = RepairDB(dbname_, options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(repair_status);
  ASSERT_GE(opens, 1);

  Reopen(options);
  ASSERT_EQ("v", Get("a"));
}

TEST_F(DBFenceModeTest, FlushOfOneColumnFamilyFlushesAllColumnFamilies) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Put(1, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  // Only the default column family has data after the fence. A flush of the
  // other column family still persists it, because a fence-mode flush covers
  // every column family.
  ASSERT_OK(Put(0, "b", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions(), handles_[1]));
  ASSERT_EQ(2, NumTableFilesAtLevel(0, 0));
  ASSERT_OK(Put(0, "c", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions(),
                       std::vector<ColumnFamilyHandle*>{handles_[1]}));
  ASSERT_EQ(3, NumTableFilesAtLevel(0, 0));
  ASSERT_EQ(1, NumTableFilesAtLevel(0, 1));
  ASSERT_TRUE(Cfd(0)->mem()->IsEmpty());
  ASSERT_EQ(10, LatestFence());
}

// With several flush threads and several flush requests, fence mode runs only
// one flush job at a time, in the HIGH pool and in the LOW pool fallback.
TEST_F(DBFenceModeTest, OneFlushJobAtATime) {
  // Restore the shared Env pools even when an assert fails.
  Defer restore_pools([this]() {
    env_->SetBackgroundThreads(1, Env::Priority::HIGH);
    env_->SetBackgroundThreads(1, Env::Priority::LOW);
  });
  for (bool use_low_pool : {false, true}) {
    SCOPED_TRACE("use_low_pool " + std::to_string(use_low_pool));
    Options options = FenceModeOptions();
    options.max_background_flushes = 4;
    options.max_background_jobs = 8;
    env_->SetBackgroundThreads(use_low_pool ? 0 : 4, Env::Priority::HIGH);
    env_->SetBackgroundThreads(4, Env::Priority::LOW);
    DestroyAndReopen(options);

    // The first flush job takes its request before the test makes more flush
    // requests, and then waits inside the job until the test has made them.
    // So a second job would start at once without the one-job rule.
    SyncPoint::GetInstance()->LoadDependency(
        {{"FlushJob::Start", "DBFenceModeTest::OneFlushJobAtATime:JobStarted"},
         {"DBFenceModeTest::OneFlushJobAtATime:Queued",
          "FlushJob::WriteLevel0Table"}});
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    TEST_SYNC_POINT("DBFenceModeTest::OneFlushJobAtATime:JobStarted");
    ASSERT_OK(Put("b", "v", NoWal()));
    ASSERT_OK(Seal(20));
    FlushOptions fo;
    fo.wait = false;
    ASSERT_OK(Put("c", "v", NoWal()));
    ASSERT_OK(Seal(30));
    ASSERT_OK(db_->Flush(fo));
    ASSERT_EQ(1, dbfull()->TEST_BGFlushScheduled());
    TEST_SYNC_POINT("DBFenceModeTest::OneFlushJobAtATime:Queued");
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    ASSERT_EQ(30, LatestFence());
    ASSERT_EQ("v", Get("c"));
  }
  env_->SetBackgroundThreads(1, Env::Priority::HIGH);
}

// A seal that switches no memtable while a job through the previous fence runs
// replaces that fence's token: the job completes both groups and writes only
// the newer token, so token 10 is never written.
TEST_F(DBFenceModeTest, SealWithoutSwitchDuringJobSkipsOlderToken) {
  Reopen(FenceModeOptions());
  SyncPoint::GetInstance()->LoadDependency(
      {{"FlushJob::Start", "DBFenceModeTest::SealWithoutSwitch:JobStarted"},
       {"DBFenceModeTest::SealWithoutSwitch:Sealed",
        "FlushJob::WriteLevel0Table"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  TEST_SYNC_POINT("DBFenceModeTest::SealWithoutSwitch:JobStarted");
  ASSERT_OK(Seal(20));
  TEST_SYNC_POINT("DBFenceModeTest::SealWithoutSwitch:Sealed");
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(20, LatestFence());
  std::vector<uint64_t> tokens;
  for (const ManifestRecord& r : ReadManifest()) {
    if (r.fence_ordinal != 0) {
      tokens.push_back(r.fence_ordinal);
    }
  }
  ASSERT_EQ(std::vector<uint64_t>({20}), tokens);
}

// A writer whose memtables fill while each flush runs keeps at most one flush
// request queued. A memtable switch during a job queues a request, and the end
// of the job finds the switched memtable and asks for one more flush. The
// queued request covers the second one (FenceFlushQueueCovers()).
TEST_F(DBFenceModeTest, FlushBoundWriterKeepsOneQueuedRequest) {
  Options options = FenceModeOptions();
  // A memtable is full after one entry, so the next write switches it.
  options.memtable_factory.reset(test::NewSpecialSkipListFactory(1));
  options.disable_auto_compactions = true;
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  // Each of the first 5 jobs writes two keys while it builds its file. Each
  // Put switches the memtable that holds the key before it, except the first
  // Put of the first job, because Flush() already switched that memtable.
  // Without the rule the queue holds about one more request after each job, so
  // 5 jobs show the growth. The callback runs without the DB mutex.
  constexpr int kJobsWithWrites = 5;
  int jobs_with_writes = 0;
  size_t max_queued = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table", [&](void* /*arg*/) {
        if (jobs_with_writes < kJobsWithWrites) {
          ++jobs_with_writes;
          const std::string key = "k" + std::to_string(jobs_with_writes);
          EXPECT_OK(Put(key + "a", "v", NoWal()));
          EXPECT_OK(Put(key + "b", "v", NoWal()));
        }
        max_queued = std::max(max_queued, dbfull()->TEST_FlushQueueSize());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("b", "v", NoWal()));
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(kJobsWithWrites, jobs_with_writes);
  ASSERT_LE(max_queued, 1);
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ("v", Get("k" + std::to_string(kJobsWithWrites) + "b"));
}

// An interval larger than the memtable budget does not stop writes for good:
// full memtables are flushed without a token, as without fence mode.
TEST_F(DBFenceModeTest, IntervalLargerThanMemtableBudgetIsFlushed) {
  Options options = FenceModeOptions();
  options.write_buffer_size = 64 << 10;
  options.max_write_buffer_number = 3;
  auto listener = std::make_shared<FlushSeqnoListener>();
  options.listeners.push_back(listener);
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  // About 1 MB, which is more than 3 memtables of 64 KB.
  const std::string value(4 << 10, 'x');
  for (int i = 0; i < 256; ++i) {
    ASSERT_OK(db_->Put(NoWal(), "k" + std::to_string(i), value));
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(10, LatestFence());
  uint64_t stopped = 0;
  ASSERT_TRUE(db_->GetIntProperty("rocksdb.is-write-stopped", &stopped));
  ASSERT_EQ(0, stopped);
  // The flush of "a" and at least three flushes after the fence. Compactions
  // can merge the files, so count flushes, not files.
  ASSERT_GE(listener->LargestSeqnos().size(), 4);
  ASSERT_OK(Seal(20));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(20, LatestFence());
  ASSERT_EQ(value, Get("k0"));
  ASSERT_EQ(value, Get("k255"));
}

// A DB that an open without fence mode left with blob files cannot be opened
// in fence mode, also with enable_blob_files off.
TEST_F(DBFenceModeTest, OpenRejectsExistingBlobFiles) {
  Options options = CurrentOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "blob value"));
  ASSERT_OK(Flush());
  Close();
  Options fence = FenceModeOptions();
  fence.enable_blob_files = false;
  ASSERT_EQ(Status::Code::kNotSupported, TryReopen(fence).code());
}

TEST_F(DBFenceModeTest, OpenRejectsIncompatibleOptions) {
  struct Case {
    const char* name;
    std::function<void(Options*)> change;
    Status::Code code;
  };
  const std::vector<Case> cases = {
      {"atomic_flush", [](Options* o) { o->atomic_flush = false; },
       Status::Code::kInvalidArgument},
      {"unordered_write", [](Options* o) { o->unordered_write = true; },
       Status::Code::kNotSupported},
      {"two_write_queues", [](Options* o) { o->two_write_queues = true; },
       Status::Code::kNotSupported},
      {"best_efforts_recovery",
       [](Options* o) { o->best_efforts_recovery = true; },
       Status::Code::kInvalidArgument},
      {"min_write_buffer_number_to_merge",
       [](Options* o) { o->min_write_buffer_number_to_merge = 2; },
       Status::Code::kInvalidArgument},
      {"mempurge", [](Options* o) { o->experimental_mempurge_threshold = 1.0; },
       Status::Code::kInvalidArgument},
      // FIFO needs max_open_files = -1 here, so the older FIFO check with a
      // TTL does not reject the open first.
      {"fifo",
       [](Options* o) {
         o->compaction_style = kCompactionStyleFIFO;
         o->max_open_files = -1;
       },
       Status::Code::kNotSupported},
      // Blob direct write needs allow_concurrent_memtable_write = false here,
      // so the older blob direct write check does not reject the open first.
      {"blob_direct_write",
       [](Options* o) {
         o->enable_blob_direct_write = true;
         o->allow_concurrent_memtable_write = false;
       },
       Status::Code::kNotSupported},
      {"best_efforts_blob_db_repair",
       [](Options* o) { o->best_efforts_blob_db_repair = true; },
       Status::Code::kInvalidArgument},
      {"blob_files", [](Options* o) { o->enable_blob_files = true; },
       Status::Code::kNotSupported},
      {"persist_stats_to_disk",
       [](Options* o) { o->persist_stats_to_disk = true; },
       Status::Code::kNotSupported},
      {"user_defined_timestamps",
       [](Options* o) {
         o->comparator = test::BytewiseComparatorWithU64TsWrapper();
       },
       Status::Code::kNotSupported},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = FenceModeOptions();
    c.change(&options);
    Destroy(options);
    Status s = TryReopen(options);
    ASSERT_EQ(c.code, s.code());
    // Every fence check names fence_mode in its message, which proves that the
    // fence check fired and not an older option check. The fence half of the
    // best_efforts_blob_db_repair check cannot be reached: the older check
    // rejects the open first when no column family has blob files.
    if (std::string(c.name) != "best_efforts_blob_db_repair") {
      ASSERT_NE(std::string::npos, s.ToString().find("fence_mode"))
          << s.ToString();
    }
  }

  Options options = FenceModeOptions();
  DestroyAndReopen(options);
  // Blob files cannot be turned on later either, also not in a new column
  // family before the first fence.
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->SetOptions({{"enable_blob_files", "true"}}).code());
  {
    ColumnFamilyOptions cf_opts(options);
    cf_opts.enable_blob_files = true;
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->CreateColumnFamily(cf_opts, "blob_cf", &handle).code());
    ASSERT_EQ(nullptr, handle);
  }
  Close();
  TransactionDB* txn_db = nullptr;
  ASSERT_EQ(
      Status::Code::kNotSupported,
      TransactionDB::Open(options, TransactionDBOptions(), dbname_, &txn_db)
          .code());
  ASSERT_EQ(nullptr, txn_db);
  // WrapDB() rejects it too, and deletes the DB, which releases its lock.
  DB* raw_db = nullptr;
  {
    std::unique_ptr<DB> opened;
    ASSERT_OK(DB::Open(options, dbname_, &opened));
    raw_db = opened.release();
  }
  ASSERT_EQ(
      Status::Code::kNotSupported,
      TransactionDB::WrapDB(raw_db, TransactionDBOptions(), {}, {}, &txn_db)
          .code());
  ASSERT_EQ(nullptr, txn_db);
  ASSERT_OK(TryReopen(options));
}

TEST_F(DBFenceModeTest, RejectsWalWritesAndOperationsWithoutFence) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->Put(WriteOptions(), "a", "v").code());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ColumnFamilyHandle* handle = nullptr;
  ASSERT_EQ(
      Status::Code::kNotSupported,
      db_->CreateColumnFamily(ColumnFamilyOptions(), "eevee", &handle).code());
  ASSERT_EQ(nullptr, handle);
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->DropColumnFamily(handles_[1]).code());
  // An ingestion without a fence token adds data without a fence.
  ASSERT_EQ(
      Status::Code::kInvalidArgument,
      db_->IngestExternalFile({"/nonexistent.sst"}, IngestExternalFileOptions())
          .code());
  Slice begin("a");
  Slice end("z");
  ASSERT_EQ(
      Status::Code::kNotSupported,
      DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin, &end)
          .code());
  ASSERT_EQ(
      Status::Code::kNotSupported,
      db_->ClipColumnFamily(db_->DefaultColumnFamily(), begin, end).code());
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->CreateColumnFamilyWithImport(
                   ColumnFamilyOptions(), "eevee", ImportColumnFamilyOptions(),
                   ExportImportFilesMetaData(), &handle)
                .code());
  ASSERT_EQ("v", Get(0, "a"));
}

// Recovery checks that tokens in the MANIFEST strictly grow. The test appends
// one edit to the MANIFEST of a closed DB and reopens it.
class DBFenceModeManifestTest : public DBFenceModeTest {
 protected:
  void AppendToManifest(const VersionEdit& extra) {
    std::string current;
    ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current));
    ASSERT_FALSE(current.empty());
    current.resize(current.size() - 1);  // Remove the trailing newline.
    const std::string manifest = dbname_ + "/" + current;

    // Copy the records into a new file, add `extra`, and replace the file.
    const std::shared_ptr<FileSystem>& fs = env_->GetFileSystem();
    std::unique_ptr<SequentialFileReader> file_reader;
    ASSERT_OK(SequentialFileReader::Create(fs, manifest, FileOptions(),
                                           &file_reader, nullptr, nullptr));
    log::Reader reader(nullptr, std::move(file_reader), nullptr,
                       true /* checksum */, 0 /* log_number */);
    const std::string tmp = manifest + ".tmp";
    std::unique_ptr<WritableFileWriter> file_writer;
    ASSERT_OK(WritableFileWriter::Create(fs, tmp, FileOptions(), &file_writer,
                                         nullptr));
    log::Writer writer(std::move(file_writer), 0 /* log_number */,
                       false /* recycle_log_files */);
    std::string scratch;
    Slice record;
    while (reader.ReadRecord(&record, &scratch)) {
      ASSERT_OK(writer.AddRecord(WriteOptions(), record));
    }
    std::string encoded;
    ASSERT_TRUE(extra.EncodeTo(&encoded, 0 /* ts_sz */));
    ASSERT_OK(writer.AddRecord(WriteOptions(), encoded));
    ASSERT_OK(writer.Close(WriteOptions()));
    ASSERT_OK(env_->RenameFile(tmp, manifest));
  }

  void MakeTokenedDb() {
    Reopen(FenceModeOptions());
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    Close();
  }
};

// With two column families a flush writes an atomic group of one tokened edit
// per column family, followed by an untokened WAL edit outside the group
// (VersionSet::LogAndApplyFlushResults()). An edit after them must not repeat
// the ordinal.
TEST_F(DBFenceModeManifestTest, RecoveryRejectsRepeatAfterMultiCfFlush) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Put(1, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();
  VersionEdit extra;
  extra.SetColumnFamily(0);
  extra.SetFenceToken(10, "p10");
  AppendToManifest(extra);
  ASSERT_EQ(
      Status::Code::kCorruption,
      TryReopenWithColumnFamilies({"default", "pikachu"}, FenceModeOptions())
          .code());
}

TEST_F(DBFenceModeManifestTest, RecoveryRejectsTokenThatDoesNotGrow) {
  for (uint64_t ordinal : {10, 5}) {
    SCOPED_TRACE("ordinal " + std::to_string(ordinal));
    Destroy(FenceModeOptions());
    MakeTokenedDb();
    VersionEdit extra;
    extra.SetColumnFamily(0);
    extra.SetFenceToken(ordinal, "p" + std::to_string(ordinal));
    AppendToManifest(extra);
    ASSERT_EQ(Status::Code::kCorruption, TryReopen(FenceModeOptions()).code());
  }

  Destroy(FenceModeOptions());
  MakeTokenedDb();
  VersionEdit extra;
  extra.SetColumnFamily(0);
  extra.SetFenceToken(11, "p11");
  AppendToManifest(extra);
  ASSERT_OK(TryReopen(FenceModeOptions()));
  ASSERT_EQ(11, LatestFence());
}

// Seals that switch no memtable write no file. Seals that land before the next
// flush job merge, and only the newest token is written. Fence mode keeps only
// the newest fence group, so they do not grow memory.
TEST_F(DBFenceModeTest, EmptySealsKeepOneGroup) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(1));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  for (uint64_t ordinal = 2; ordinal <= 100; ++ordinal) {
    ASSERT_OK(Seal(ordinal));
  }
  ASSERT_EQ(1, dbfull()->TEST_GetFenceGroups().size());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(100, LatestFence());
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(Seal(101));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(101, LatestFence());
  ASSERT_EQ(1, dbfull()->TEST_GetFenceGroups().size());
}

// A secondary instance reads the MANIFEST of a fence-mode DB, including the
// full state that a MANIFEST roll writes with the token in an atomic group.
TEST_F(DBFenceModeTest, SecondaryReadsTokenedManifest) {
  Options options = FenceModeOptions();
  options.max_manifest_file_size = 1;
  // max_manifest_file_size is only a lower bound; with a space
  // amplification limit of 0, every MANIFEST write starts a new MANIFEST.
  options.max_manifest_space_amp_pct = 0;
  CreateAndReopenWithCF({"pikachu"}, options);
  // A new MANIFEST holds the state from before the write that starts it. So
  // the first tokened full state (token 10) is in the MANIFEST that the flush
  // of fence 20 starts.
  for (uint64_t ordinal : {10, 20}) {
    const std::string key = "k" + std::to_string(ordinal);
    ASSERT_OK(Put(0, key, "v", NoWal()));
    ASSERT_OK(Put(1, key, "v", NoWal()));
    ASSERT_OK(Seal(ordinal));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  }

  Options secondary_options = options;
  secondary_options.fence_mode = false;
  secondary_options.max_open_files = -1;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      {kDefaultColumnFamilyName, secondary_options},
      {"pikachu", secondary_options}};
  std::vector<ColumnFamilyHandle*> secondary_handles;
  std::unique_ptr<DB> secondary;
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, dbname_,
                                dbname_ + "/secondary", cf_descs,
                                &secondary_handles, &secondary));
  std::string value;
  for (const char* key : {"k10", "k20"}) {
    ASSERT_OK(secondary->Get(ReadOptions(), secondary_handles[0], key, &value));
    ASSERT_OK(secondary->Get(ReadOptions(), secondary_handles[1], key, &value));
  }
  FenceToken token;
  ASSERT_OK(secondary->GetLatestFence(&token));
  ASSERT_EQ(20, token.ordinal);

  // Catch up across another MANIFEST roll.
  ASSERT_OK(Put(0, "k30", "v", NoWal()));
  ASSERT_OK(Put(1, "k30", "v", NoWal()));
  ASSERT_OK(Seal(30));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  ASSERT_OK(secondary->Get(ReadOptions(), secondary_handles[0], "k30", &value));
  ASSERT_OK(secondary->Get(ReadOptions(), secondary_handles[1], "k30", &value));
  ASSERT_OK(secondary->GetLatestFence(&token));
  ASSERT_EQ(30, token.ordinal);
  for (ColumnFamilyHandle* h : secondary_handles) {
    ASSERT_OK(secondary->DestroyColumnFamilyHandle(h));
  }
  secondary.reset();
}

// A flush job that starts while background work is stopped returns early and
// leaves its request in the flush queue, with no job for it (base behavior).
// With two data paths, a soft error starts no auto recovery, and DB::Resume()
// clears it directly, so that request stays queued. A later seal must still
// get a flush job and write its token.
TEST_F(DBFenceModeTest, OrphanFlushRequestDoesNotBlockLaterFenceFlushes) {
  Options options = FenceModeOptions();
  // More than one data path turns off auto recovery (DB::Open()).
  options.db_paths = {{dbname_, std::numeric_limits<uint64_t>::max()},
                      {dbname_ + "_p2", std::numeric_limits<uint64_t>::max()}};
  // Without a flush job, the shutdown flush of the close would wait without
  // end; skip it, so that a failure ends the test.
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  env_->SetBackgroundThreads(1, Env::Priority::HIGH);
  test::SleepingBackgroundTask sleeping_task;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                 Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();

  // The seal queues a fence flush request and schedules its job, which waits
  // behind the sleeping task for the only flush thread.
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_EQ(Status::Severity::kSoftError,
            dbfull()->TEST_GetBGError().severity());
  // The job starts while background work is stopped and returns early. The
  // wait returns the background error.
  sleeping_task.WakeUp();
  sleeping_task.WaitUntilDone();
  ASSERT_EQ(Status::Code::kIOError,
            dbfull()->TEST_WaitForBackgroundWork().code());
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(dbfull()->TEST_GetBGError());

  // The new seal must schedule a flush job. Without one, the wait returns at
  // once and the token check fails.
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(Seal(20));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
  ASSERT_EQ("v", Get("a"));
  ASSERT_EQ("v", Get("b"));
}

// A MANIFEST write error of another operation leaves VersionSet::io_status()
// set. A later fence flush that fails before its own MANIFEST write (after it
// writes its SST file, at the directory sync, or while its commit opens the new
// file) keeps the base error mapping and stays recoverable; only a failed
// MANIFEST write of the fence token itself is unrecoverable.
TEST_F(DBFenceModeTest, OtherManifestErrorKeepsFenceFlushRecoverable) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  // Close before fault_env goes away, also after a failed assert.
  Defer close_before_env([this]() { Close(); });
  Options options = FenceModeOptions();
  options.env = fault_env.get();
  options.max_bgerror_resume_count = 0;
  Reopen(options);
  IOStatus error = IOStatus::IOError("Retryable IO Error");
  error.SetRetryable(true);

  // A column family create (allowed before the first fence) fails in its
  // MANIFEST write.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs->SetFilesystemActive(false, error); });
  SyncPoint::GetInstance()->EnableProcessing();
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_NOK(db_->CreateColumnFamily(ColumnFamilyOptions(), "eevee", &handle));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs->SetFilesystemActive(true);

  // The fence flush fails after it writes its SST file, at the directory
  // sync.
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table",
      [&](void*) { fault_fs->SetFilesystemActive(false, error); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs->SetFilesystemActive(true);

  ASSERT_LT(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kUnrecoverableError);
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(10, LatestFence());

  // The commit of the next fence flush fails before its MANIFEST write: the
  // new table file fails to open. Its token cannot be in the MANIFEST.
  bool fail_table_open = false;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        // The flush job opened the new file to check it; drop that reader
        // so that the commit opens the file again.
        dbfull()->TEST_table_cache()->EraseUnRefEntries();
        fail_table_open = true;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::GetTableReader:BeforeOpenFile", [&](void* arg) {
        if (fail_table_open) {
          *static_cast<Status*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(Seal(20));
  ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(fail_table_open);
  ASSERT_LT(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kUnrecoverableError);
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(20, LatestFence());
  Close();
}

// Column family changes in fence mode: a create before the first fence gets
// the fence-mode option checks, and DropColumnFamilies() is rejected after
// the first fence like DropColumnFamily().
TEST_F(DBFenceModeTest, ColumnFamilyChangesFollowFenceRules) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ColumnFamilyOptions merge_two;
  merge_two.min_write_buffer_number_to_merge = 2;
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->CreateColumnFamily(merge_two, "eevee", &handle).code());
  ASSERT_EQ(nullptr, handle);
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->DropColumnFamilies({handles_[1]}).code());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(10, LatestFence());
}

// The early fence check of a column family create or drop releases the DB
// mutex, so a first seal can run before the column family set changes. The
// step that writes the MANIFEST checks again, so the create or drop still
// fails and the column family set stays the same. The sync point callback
// seals once, from the thread of the create or drop.
TEST_F(DBFenceModeTest, FirstSealAfterEarlyCheckRejectsColumnFamilyChange) {
  for (const bool create : {true, false}) {
    SCOPED_TRACE(create ? "create" : "drop");
    DestroyAndReopen(FenceModeOptions());
    CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
    ASSERT_OK(Put(0, "a", "v", NoWal()));
    int seals = 0;
    Status seal_status;
    SyncPoint::GetInstance()->SetCallBack(
        create ? "DBImpl::CreateColumnFamilyImpl:AfterPersistOptions"
               : "DBImpl::DropColumnFamilyWithOptionsFile:BeforeLock",
        [&](void* /*arg*/) {
          if (seals++ == 0) {
            seal_status = Seal(10);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    if (create) {
      ColumnFamilyHandle* handle = nullptr;
      ASSERT_EQ(Status::Code::kNotSupported,
                db_->CreateColumnFamily(ColumnFamilyOptions(), "eevee", &handle)
                    .code());
      ASSERT_EQ(nullptr, handle);
    } else {
      ASSERT_EQ(Status::Code::kNotSupported,
                db_->DropColumnFamily(handles_[1]).code());
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(1, seals);
    ASSERT_OK(seal_status);
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(10, LatestFence());

    // The column family set in the MANIFEST is unchanged, and the column
    // family that the drop named still takes writes.
    std::vector<std::string> names;
    ASSERT_OK(DB::ListColumnFamilies(CurrentOptions(), dbname_, &names));
    std::sort(names.begin(), names.end());
    ASSERT_EQ((std::vector<std::string>{"default", "pikachu"}), names);
    ASSERT_OK(Put(1, "b", "v", NoWal()));
    ASSERT_EQ("v", Get(1, "b"));
  }
}

// Checkpoint::ExportColumnFamily() flushes and exports the data after the
// newest fence too.
TEST_F(DBFenceModeTest, ExportColumnFamilyFlushesDataAfterFence) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Put("b", "v", NoWal()));
  Checkpoint* checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
  std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
  ExportImportFilesMetaData* metadata = nullptr;
  const std::string export_dir = dbname_ + "_export";
  ASSERT_OK(DestroyDir(env_, export_dir));
  ASSERT_OK(checkpoint->ExportColumnFamily(db_->DefaultColumnFamily(),
                                           export_dir, &metadata));
  ASSERT_EQ(2, metadata->files.size());
  delete metadata;
  ASSERT_OK(DestroyDir(env_, export_dir));
}

// SealAtFence() on a read-only DB, which never flushes, returns NotSupported.
TEST_F(DBFenceModeTest, SealOnReadOnlyDbIsNotSupported) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();
  ASSERT_OK(ReadOnlyReopen(FenceModeOptions()));
  ASSERT_EQ(Status::Code::kNotSupported, Seal(20).code());
}

// The seal of a fence with no memtable left queues the flush request that
// writes its token. A background error that stops background work makes the
// flush queue drop that request, and the recovery queues no flush when no
// memtable is left. The kPublishFence periodic task then queues the request
// again, and the flush thread writes the token.
TEST_F(DBFenceModeTest, PublishQueuesTokenAfterErrorRecovery) {
  Options options = FenceModeOptions();
  // Registered, but too slow to run during the test, which calls the task by
  // hand.
  options.fence_publish_interval_sec = 3600;
  Reopen(options);
  ASSERT_TRUE(dbfull()->TEST_GetPeriodicTaskScheduler().TEST_HasTask(
      PeriodicTaskType::kPublishFence));
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  ASSERT_NO_FATAL_FAILURE(SealDuringErrorRecovery(20));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(10, LatestFence());

  dbfull()->TEST_PublishFenceToken();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
  // Nothing new to write: no MANIFEST write.
  int manifest_writes = 0;
  SyncPoint::GetInstance()->SetCallBack("VersionSet::LogAndApply:WriteManifest",
                                        [&](void*) { ++manifest_writes; });
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_PublishFenceToken();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(0, manifest_writes);

  Reopen(options);
  ASSERT_EQ(20, LatestFence());
  ASSERT_EQ(Status::Code::kInvalidArgument, Seal(20).code());
  ASSERT_OK(Seal(21));

  // 0 disables the task.
  options.fence_publish_interval_sec = 0;
  Reopen(options);
  ASSERT_FALSE(dbfull()->TEST_GetPeriodicTaskScheduler().TEST_HasTask(
      PeriodicTaskType::kPublishFence));
}

// A paused DB runs no flush: the seal's request and the task write nothing
// until ContinueBackgroundWork().
TEST_F(DBFenceModeTest, PublishWaitsWhileBackgroundWorkIsPaused) {
  Options options = FenceModeOptions();
  options.fence_publish_interval_sec = 3600;
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(db_->PauseBackgroundWork());
  ASSERT_OK(Seal(20));
  int manifest_writes = 0;
  SyncPoint::GetInstance()->SetCallBack("VersionSet::LogAndApply:WriteManifest",
                                        [&](void*) { ++manifest_writes; });
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_PublishFenceToken();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(0, manifest_writes);
  ASSERT_EQ(10, LatestFence());
  // The flush request of the seal writes the token.
  ASSERT_OK(db_->ContinueBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
}

// The task does not write a token while an older fence still waits for its
// flush; the flush writes the newest token instead.
TEST_F(DBFenceModeTest, PublishWaitsForOlderFenceFlush) {
  Reopen(FenceModeOptions());
  test::SleepingBackgroundTask sleeping_task;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                 Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Seal(20));
  std::atomic<int> queued{0};
  SyncPoint::GetInstance()->SetCallBack("DBImpl::PublishFenceToken:Queued",
                                        [&](void*) { queued++; });
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_PublishFenceToken();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearCallBack("DBImpl::PublishFenceToken:Queued");
  ASSERT_EQ(0, queued.load());
  ASSERT_EQ(0, LatestFence());
  sleeping_task.WakeUp();
  sleeping_task.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
}

class DBFenceModeIngestTest : public DBFenceModeTest {
 protected:
  ~DBFenceModeIngestTest() override {
    for (const std::string& path : sst_paths_) {
      // A file that an ingestion moved is already gone.
      Status s = env_->DeleteFile(path);
      EXPECT_TRUE(s.ok() || s.IsNotFound() || s.IsPathNotFound())
          << s.ToString();
    }
  }

  // Writes an SST file with `key` and returns its path. The fixture deletes
  // the file at the end of the test.
  std::string MakeSst(const std::string& key) {
    const std::string path = dbname_ + "_ingest_" + key + ".sst";
    SstFileWriter writer(EnvOptions(), CurrentOptions());
    EXPECT_OK(writer.Open(path));
    EXPECT_OK(writer.Put(key, "bulk"));
    EXPECT_OK(writer.Finish());
    sst_paths_.push_back(path);
    return path;
  }

  std::vector<std::string> sst_paths_;

  IngestExternalFileOptions WithToken(uint64_t ordinal) {
    IngestExternalFileOptions ifo;
    ifo.fence_token = FenceToken{ordinal, "p" + std::to_string(ordinal)};
    return ifo;
  }
};

// An ingested file that overlaps a key in the sealed memtable makes the
// ingestion flush that memtable first. Whichever job runs that flush (the
// seal's own job or the ingestion's), it writes token 10 before the ingestion
// writes token 11, and the bulk value hides the older one.
TEST_F(DBFenceModeIngestTest, IngestOverlappingSealedMemtable) {
  DestroyAndReopen(FenceModeOptions());
  ASSERT_OK(Put("k", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(db_->IngestExternalFile({MakeSst("k")}, WithToken(11)));
  ASSERT_EQ(11, LatestFence());
  ASSERT_EQ((std::vector<uint64_t>{10, 11}), TokenAndFileOrder());
  ASSERT_EQ("bulk", Get("k"));
}

TEST_F(DBFenceModeIngestTest, IngestIsAFenceStep) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Put(1, "a", "v", NoWal()));
  // The seal's own flush cannot run before the ingestion has counted itself,
  // so the ingestion must flush through fence 10 itself.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::IngestExternalFile:AfterIncIngestFileCounter",
        "DBImpl::BGWorkFlush"}});
  SyncPoint::GetInstance()->EnableProcessing();
  // Fence A = 10 is sealed right before the bulk load; B = 11 is its token.
  // The seal's flush may still be queued: the ingestion flushes through A.
  ASSERT_OK(Seal(10));
  IngestExternalFileArg arg0;
  arg0.column_family = handles_[0];
  arg0.external_files = {MakeSst("bulk0")};
  arg0.options = WithToken(11);
  IngestExternalFileArg arg1 = arg0;
  arg1.column_family = handles_[1];
  arg1.external_files = {MakeSst("bulk1")};
  ASSERT_OK(db_->IngestExternalFiles({arg0, arg1}));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearTrace();
  ASSERT_EQ(11, LatestFence());
  // The flush through fence 10 commits before the record of token 11: one
  // file edit per column family with token 10, then the ingestion's edits.
  std::vector<std::pair<uint64_t, size_t>> file_edits;  // (token, files)
  for (const ManifestRecord& r : ReadManifest()) {
    if (r.new_files > 0) {
      file_edits.emplace_back(r.fence_ordinal, r.new_files);
    }
  }
  ASSERT_EQ(4, file_edits.size());
  ASSERT_EQ(10, file_edits[0].first);
  ASSERT_EQ(10, file_edits[1].first);
  ASSERT_EQ(11, file_edits[2].first);
  ASSERT_EQ(11, file_edits[3].first);
  ASSERT_EQ("bulk", Get(0, "bulk0"));
  ASSERT_EQ("bulk", Get(1, "bulk1"));
  ASSERT_EQ("v", Get(1, "a"));
  ASSERT_EQ(Status::Code::kInvalidArgument, Seal(11).code());

  ReopenWithColumnFamilies({"default", "pikachu"}, FenceModeOptions());
  ASSERT_EQ(11, LatestFence());
  ASSERT_EQ("bulk", Get(0, "bulk0"));
  ASSERT_OK(Put(0, "b", "v", NoWal()));
  ASSERT_OK(Seal(12));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(12, LatestFence());
}

TEST_F(DBFenceModeIngestTest, IngestRejectsBadFenceSteps) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  const std::string file = MakeSst("bulk");
  // No seal yet.
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({file}, WithToken(11)).code());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  // No token.
  ASSERT_EQ(
      Status::Code::kInvalidArgument,
      db_->IngestExternalFile({file}, IngestExternalFileOptions()).code());
  // A token that is not larger than the newest fence.
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({file}, WithToken(10)).code());
  // A write after the seal.
  ASSERT_OK(Put(0, "b", "v", NoWal()));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({file}, WithToken(11)).code());
  ASSERT_OK(Seal(20));
  // Different tokens in one call.
  IngestExternalFileArg arg0;
  arg0.column_family = handles_[0];
  arg0.external_files = {file};
  arg0.options = WithToken(21);
  IngestExternalFileArg arg1 = arg0;
  arg1.column_family = handles_[1];
  arg1.external_files = {MakeSst("bulk1")};
  arg1.options = WithToken(22);
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFiles({arg0, arg1}).code());
  IngestExternalFileOptions behind = WithToken(21);
  behind.ingest_behind = true;
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->IngestExternalFile({file}, behind).code());
  IngestExternalFileOptions generated = WithToken(21);
  generated.allow_db_generated_files = true;
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->IngestExternalFile({file}, generated).code());
  arg0.atomic_replace_range = RangeOpt();
  // Base rejects atomic_replace_range with snapshot_consistency; turn that off
  // so that only the fence check rejects it.
  arg0.options.snapshot_consistency = false;
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->IngestExternalFiles({arg0}).code());
  // A good step still works after the rejects.
  ASSERT_OK(db_->IngestExternalFile({file}, WithToken(21)));
  ASSERT_EQ(21, LatestFence());

  // A token without fence mode.
  Close();
  DestroyAndReopen(FenceOptions());
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({MakeSst("plain")}, WithToken(1)).code());
  ASSERT_OK(
      db_->IngestExternalFile({MakeSst("plain")}, IngestExternalFileOptions()));
}

// A fence-step ingestion writes a newer token while the token-only commit of
// an empty fence waits in the flush thread. The flush thread must not write
// the older token after the ingestion's record, which would lower the ordinal
// in the MANIFEST.
TEST_F(DBFenceModeIngestTest,
       TokenOnlyCommitSkipsWhileIngestionWritesNewerToken) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  // Keep the only flush thread busy, so that the token-only commit of fence
  // 20 waits.
  test::SleepingBackgroundTask sleeping_task;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                 Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();
  ASSERT_OK(Seal(20));
  ASSERT_EQ(10, LatestFence());
  const std::string file = MakeSst("bulk");

  // Arm the callback only for the MANIFEST write that carries the
  // ingestion's token; the ingestion can write other MANIFEST records first.
  // Then wake the flush thread, and wait until its job has decided on the
  // token-only commit: it either starts the commit or ends with nothing.
  bool armed = false;
  bool woken = false;
  port::Mutex mu;
  port::CondVar cv(&mu);
  bool flush_decided = false;
  auto decided = [&](void*) {
    MutexLock l(&mu);
    flush_decided = true;
    cv.SignalAll();
  };
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CommitFenceTokenOnly:BeforeLogAndApply", decided);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallFlush:FlushFinish:0", decided);
  SyncPoint::GetInstance()->SetCallBack("VersionSet::LogAndApply:WriteManifest",
                                        [&](void*) {
                                          if (!armed || woken) {
                                            return;
                                          }
                                          woken = true;
                                          // The ingestion's record is in the
                                          // MANIFEST queue and the DB mutex is
                                          // released.
                                          sleeping_task.WakeUp();
                                          MutexLock l(&mu);
                                          while (!flush_decided) {
                                            cv.Wait();
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->IngestExternalFile({file}, WithToken(21)));
  sleeping_task.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(woken);
  ASSERT_EQ(21, LatestFence());
  std::vector<uint64_t> tokens;
  for (const ManifestRecord& r : ReadManifest()) {
    if (r.fence_ordinal > 0) {
      tokens.push_back(r.fence_ordinal);
    }
  }
  ASSERT_EQ((std::vector<uint64_t>{10, 21}), tokens);
  Reopen(FenceModeOptions());
  ASSERT_EQ(21, LatestFence());
}

TEST_F(DBFenceModeTest, LdbUpdateManifestKeepsToken) {
  Options options = FenceModeOptions();
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  Close();
  // ldb update_manifest recovers the MANIFEST and writes a new one through
  // OfflineManifestWriter.
  OfflineManifestWriter writer(options, dbname_);
  ASSERT_OK(writer.Recover({{kDefaultColumnFamilyName, options}}));
  VersionEdit edit;
  edit.SetColumnFamily(0);
  std::unique_ptr<FSDirectory> db_dir;
  ASSERT_OK(env_->GetFileSystem()->NewDirectory(dbname_, IOOptions(), &db_dir,
                                                nullptr));
  ASSERT_OK(
      writer.LogAndApply(ReadOptions(), WriteOptions(),
                         writer.Versions().GetColumnFamilySet()->GetDefault(),
                         &edit, db_dir.get()));
  Reopen(options);
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("v", Get("a"));
}

// A failed MANIFEST write of a fence-step ingestion, after the record was
// synced, is unrecoverable, keeps the staged files, and the reopen finds the
// record with its files.
TEST_F(DBFenceModeIngestTest,
       FailedIngestionWriteIsUnrecoverableAndKeepsFiles) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  const std::string file = MakeSst("bulk");
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (armed) {
          *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kIOError,
            db_->IngestExternalFile({file}, WithToken(11)).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Status::Severity::kUnrecoverableError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_EQ(dbfull()->TEST_GetBGError().code(), dbfull()->Resume().code());
  Close();
  ASSERT_NO_FATAL_FAILURE(Reopen(FenceModeOptions()));
  ASSERT_EQ(11, LatestFence());
  ASSERT_EQ("bulk", Get("bulk"));
}

// A handle prepared before an unrecoverable error takes no fence step: its
// commit returns the background error. Otherwise its token would claim the
// data of the failed bulk load, whose files the new MANIFEST would not hold.
TEST_F(DBFenceModeIngestTest, PreparedHandleCommitFailsOnStoppedDB) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareFileIngestion(
      db_->DefaultColumnFamily(), {MakeSst("bulk12")}, WithToken(12), &handle));
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (armed) {
          *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kIOError,
            db_->IngestExternalFile({MakeSst("bulk11")}, WithToken(11)).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Status::Severity::kUnrecoverableError,
            dbfull()->TEST_GetBGError().severity());
  std::vector<std::unique_ptr<FileIngestionHandle>> handles;
  handles.push_back(std::move(handle));
  ASSERT_EQ(dbfull()->TEST_GetBGError().code(),
            db_->CommitFileIngestionHandles(std::move(handles)).code());
  Close();
  Reopen(FenceModeOptions());
  ASSERT_EQ(11, LatestFence());
  ASSERT_EQ("bulk", Get("bulk11"));
  ASSERT_EQ("NOT_FOUND", Get("bulk12"));
}

// A fence-step ingestion whose MANIFEST write reaches the head of the queue
// after the DB stopped does not commit. In the field, the write that stops the
// DB is, for example, a token-only commit or a compaction install whose
// MANIFEST I/O fails ahead of the ingestion. The test sets an unrecoverable
// error when the ingestion's write reaches the head of the queue. The
// ingestion returns the background error, and after a reopen the DB holds
// neither its token nor its file. An ingestion that an earlier writer commits
// in its own batch skips this check (not tested).
TEST_F(DBFenceModeIngestTest, IngestionAtQueueHeadAfterStopDoesNotCommit) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  bool armed = false;
  bool stopped = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
        if (!armed || stopped) {
          return;
        }
        stopped = true;
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        mu->Unlock();
        IOStatus error = IOStatus::IOError("injected");
        error.SetDataLoss(true);
        dbfull()->TEST_SetBGError(error, BackgroundErrorReason::kManifestWrite);
        mu->Lock();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status s = db_->IngestExternalFile({MakeSst("bulk")}, WithToken(11));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(stopped);
  ASSERT_EQ(Status::Severity::kUnrecoverableError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_EQ(dbfull()->TEST_GetBGError().code(), s.code());
  Close();
  Reopen(FenceModeOptions());
  ASSERT_EQ(10, LatestFence());
  ASSERT_EQ("NOT_FOUND", Get("bulk"));
}

// A rejected fence-step ingestion flushes nothing, even when its file
// overlaps a memtable. Here a write after the seal makes it fail the
// fence-step check.
TEST_F(DBFenceModeIngestTest, RejectedIngestionFlushesNothing) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("k", "v", NoWal()));
  std::vector<LiveFileMetaData> files_before;
  db_->GetLiveFilesMetaData(&files_before);
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({MakeSst("k")}, WithToken(11)).code());
  std::vector<LiveFileMetaData> files_after;
  db_->GetLiveFilesMetaData(&files_after);
  ASSERT_EQ(files_before.size(), files_after.size());
  uint64_t active_entries = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kNumEntriesActiveMemTable,
                                  &active_entries));
  ASSERT_EQ(1, active_entries);
}

// A fence-step ingestion whose commit fails before its MANIFEST I/O (here, a
// new file fails to open) sets no background error, as in base, and leaves
// its ordinal free for a retry. This holds also when the file overlaps a key
// in the DB: it then gets a global sequence number, and the failed commit
// still raises the last sequence number.
TEST_F(DBFenceModeIngestTest, FailureBeforeIngestionWriteKeepsOrdinalFree) {
  for (const std::string key : {"bulk", "a"}) {
    SCOPED_TRACE("key " + key);
    DestroyAndReopen(FenceModeOptions());
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    const SequenceNumber seq_before = db_->GetLatestSequenceNumber();
    bool armed = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::IngestExternalFiles:BeforeLogAndApply",
        [&](void*) { armed = true; });
    SyncPoint::GetInstance()->SetCallBack(
        "TableCache::GetTableReader:BeforeOpenFile", [&](void* arg) {
          if (armed) {
            *static_cast<Status*>(arg) = Status::IOError("Table open error");
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_EQ(Status::Code::kIOError,
              db_->IngestExternalFile({MakeSst(key)}, WithToken(11)).code());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(armed);
    ASSERT_OK(dbfull()->TEST_GetBGError());
    if (key == "a") {
      ASSERT_GT(db_->GetLatestSequenceNumber(), seq_before);
    }
    ASSERT_OK(db_->IngestExternalFile({MakeSst(key)}, WithToken(11)));
    ASSERT_EQ(11, LatestFence());
    ASSERT_EQ("bulk", Get(key));
  }
}

// Repeated "seal, then ingest" steps keep one fence group.
TEST_F(DBFenceModeIngestTest, SealAndIngestKeepOneGroup) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  for (uint64_t ordinal = 10; ordinal < 50; ordinal += 2) {
    ASSERT_OK(Seal(ordinal));
    ASSERT_OK(db_->IngestExternalFile(
        {MakeSst("bulk" + std::to_string(ordinal))}, WithToken(ordinal + 1)));
  }
  ASSERT_EQ(49, LatestFence());
  ASSERT_EQ(1, dbfull()->TEST_GetFenceGroups().size());
}

// A failed MANIFEST write of a token-only commit is unrecoverable.
TEST_F(DBFenceModeTest, FailedTokenOnlyCommitIsUnrecoverable) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CommitFenceTokenOnly:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (armed) {
          *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Seal(20));
  ASSERT_EQ(Status::Code::kIOError,
            dbfull()->TEST_WaitForBackgroundWork().code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(armed);
  ASSERT_EQ(Status::Severity::kUnrecoverableError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_EQ(dbfull()->TEST_GetBGError().code(), dbfull()->Resume().code());
  Close();
  Reopen(FenceModeOptions());
  ASSERT_EQ(20, LatestFence());
}

// Handles committed together must carry one fence token.
TEST_F(DBFenceModeIngestTest, HandlesCommittedTogetherNeedOneToken) {
  CreateAndReopenWithCF({"pikachu"}, FenceModeOptions());
  ASSERT_OK(Put(0, "a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  std::unique_ptr<FileIngestionHandle> h0;
  std::unique_ptr<FileIngestionHandle> h1;
  ASSERT_OK(db_->PrepareFileIngestion(handles_[0], {MakeSst("bulk0")},
                                      WithToken(11), &h0));
  ASSERT_OK(db_->PrepareFileIngestion(handles_[1], {MakeSst("bulk1")},
                                      WithToken(12), &h1));
  std::vector<std::unique_ptr<FileIngestionHandle>> handles;
  handles.push_back(std::move(h0));
  handles.push_back(std::move(h1));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->CommitFileIngestionHandles(std::move(handles)).code());
  ASSERT_EQ("NOT_FOUND", Get(0, "bulk0"));
}

// Two bulk loads in a row need no seal in between. The reopen of a DB with a
// token and no data after it is a fence step too, so a bulk load may follow it
// at once.
TEST_F(DBFenceModeIngestTest, BackToBackAndAfterReopen) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk1")}, WithToken(11)));
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk2")}, WithToken(12)));
  ASSERT_EQ(12, LatestFence());
  // The reopen is a fence step, so the next bulk load needs no seal first.
  Reopen(FenceModeOptions());
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk3")}, WithToken(13)));
  ASSERT_EQ(13, LatestFence());
  // A write after the open needs a seal before the next bulk load.
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({MakeSst("bulk4")}, WithToken(14)).code());
  ASSERT_OK(Seal(14));
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk4")}, WithToken(15)));
  ASSERT_EQ(15, LatestFence());
  ASSERT_EQ("bulk", Get("bulk1"));
  ASSERT_EQ("bulk", Get("bulk3"));
  ASSERT_EQ("bulk", Get("bulk4"));
}

// The open is not a fence step when the DB has data after its newest token,
// or when the MANIFEST does not show where that token ends:
// 1. A flush without a token (here the shutdown flush) persists "x" after 10.
//    Another process that applies the same stream holds "x" in memory and
//    cannot take a bulk load at 11 either. The application seals 11 and
//    bulk loads at 12 instead.
// 2. Two restarts with no seal in between: the second open reads token 10
//    only from the state that starts the MANIFEST file of the first open.
//    This needs each open to start a new MANIFEST file, so the test turns off
//    the options that reuse the old one.
TEST_F(DBFenceModeIngestTest, OpenWithDataAfterTokenIsNoFenceStep) {
  Options options = FenceModeOptions();
  options.reuse_manifest_on_open = false;
  options.optimize_manifest_for_recovery = false;
  for (bool data_after_token : {true, false}) {
    SCOPED_TRACE("data_after_token " + std::to_string(data_after_token));
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    if (data_after_token) {
      ASSERT_OK(Put("x", "v", NoWal()));
    } else {
      Reopen(options);
    }
    Reopen(options);
    Status s = db_->IngestExternalFile({MakeSst("bulk11")}, WithToken(11));
    ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();
    ASSERT_NE(std::string::npos, s.ToString().find("requires a seal first"));
    ASSERT_OK(Seal(11));
    ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk12")}, WithToken(12)));
    ASSERT_EQ(12, LatestFence());
    ASSERT_EQ("bulk", Get("bulk12"));
    ASSERT_EQ("NOT_FOUND", Get("bulk11"));
    ASSERT_EQ(data_after_token ? "v" : "NOT_FOUND", Get("x"));
  }
}

// After a restart at token 10, a bulk load between fences 10 and 11 can still
// be applied with token 11, because the open is a fence step. Each case
// leaves token 10 in the MANIFEST without the bulk load:
// 1. A restart after the seal of 10, before the ingestion.
// 2. An ingestion whose MANIFEST write failed before the record reached the
//    file. The error is unrecoverable, so the DB is reopened.
// BackToBackAndAfterReopen covers a clean restart between two bulk loads.
TEST_F(DBFenceModeIngestTest, BulkLoadAtNextOrdinalAfterRestart) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  // Close before fault_env goes away, also after a failed assert.
  Defer close_before_env([this]() { Close(); });
  Options options = FenceModeOptions();
  options.env = fault_env.get();
  for (bool failed_write : {false, true}) {
    SCOPED_TRACE("failed_write " + std::to_string(failed_write));
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "v", NoWal()));
    ASSERT_OK(Seal(10));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    if (failed_write) {
      // Fail the MANIFEST append of the ingestion's record, after the table
      // files are opened, so no byte of the record reaches the file.
      bool armed = false;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::IngestExternalFiles:BeforeLogAndApply",
          [&](void*) { armed = true; });
      SyncPoint::GetInstance()->SetCallBack(
          "VersionSet::ProcessManifestWrites:AddRecord", [&](void*) {
            if (armed) {
              fault_fs->SetFilesystemActive(false,
                                            IOStatus::IOError("injected"));
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_EQ(
          Status::Code::kIOError,
          db_->IngestExternalFile({MakeSst("bulk")}, WithToken(11)).code());
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      fault_fs->SetFilesystemActive(true);
      ASSERT_EQ(Status::Severity::kUnrecoverableError,
                dbfull()->TEST_GetBGError().severity());
    }
    Close();
    Reopen(options);
    ASSERT_EQ(10, LatestFence());
    ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk")}, WithToken(11)));
    ASSERT_EQ(11, LatestFence());
    ASSERT_EQ("bulk", Get("bulk"));
  }
}

// Data written after the newest seal blocks a fence-step ingestion also when
// a flush without a token already persisted it.
TEST_F(DBFenceModeIngestTest, RejectsDataAfterSealThatIsFlushed) {
  Reopen(FenceModeOptions());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(Put("b", "v", NoWal()));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_TRUE(Cfd(0)->mem()->IsEmpty());
  ASSERT_EQ(0, NumImm(0));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->IngestExternalFile({MakeSst("bulk")}, WithToken(11)).code());
  ASSERT_OK(Seal(11));
  ASSERT_OK(db_->IngestExternalFile({MakeSst("bulk")}, WithToken(12)));
  ASSERT_EQ(12, LatestFence());
}

// A huge publish interval would overflow the timer's microsecond math.
TEST_F(DBFenceModeTest, PublishIntervalHasAnUpperBound) {
  Options options = FenceModeOptions();
  options.fence_publish_interval_sec = std::numeric_limits<uint64_t>::max();
  ASSERT_EQ(Status::Code::kInvalidArgument, TryReopen(options).code());
  options.fence_publish_interval_sec = std::numeric_limits<uint32_t>::max();
  ASSERT_OK(TryReopen(options));
}

// The kPublishFence periodic task runs on its timer and queues the request
// that writes the token. A mock clock drives the timer, so the task cannot run
// during the error recovery, and the test does not wait for real time.
TEST_F(DBFenceModeTest, PublishTaskRunsOnItsTimer) {
  auto mock_clock = std::make_shared<MockSystemClock>(env_->GetSystemClock());
  // Clears all callbacks and enables processing, so it comes first.
  mock_clock->InstallTimedWaitFixCallback();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::StartPeriodicTaskScheduler:Init", [&](void* arg) {
        static_cast<PeriodicTaskScheduler*>(arg)->TEST_OverrideTimer(
            mock_clock.get());
      });
  // The test timer keeps a raw pointer to the clock, so close the DB first.
  Defer close_before_clock([this]() { Close(); });
  Options options = FenceModeOptions();
  options.fence_publish_interval_sec = 1;
  Reopen(options);
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  // The mock clock stands still, so the task cannot run during the recovery.
  ASSERT_NO_FATAL_FAILURE(SealDuringErrorRecovery(20));
  ASSERT_EQ(10, LatestFence());
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_WaitForPeriodicTaskRun(
      [&] { mock_clock->MockSleepForSeconds(1); });
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(20, LatestFence());
}

TEST_F(DBFenceModeTest, SealRequiresFenceModeAndLargerOrdinal) {
  Reopen(FenceOptions());
  ASSERT_EQ(Status::Code::kInvalidArgument, Seal(10).code());

  Reopen(FenceModeOptions());
  SealAtFenceOptions seal_options;
  seal_options.wait_for_install = true;
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->SealAtFence(seal_options, FenceToken{10, "p10"}).code());
  ASSERT_OK(Put("a", "v", NoWal()));
  ASSERT_OK(Seal(10));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(10, LatestFence());

  // After a reopen, the ordinal must be larger than the token in the MANIFEST.
  Reopen(FenceModeOptions());
  ASSERT_EQ(Status::Code::kInvalidArgument, Seal(10).code());
  ASSERT_EQ(Status::Code::kInvalidArgument, Seal(5).code());
  ASSERT_OK(Seal(11));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
