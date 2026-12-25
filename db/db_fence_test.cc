//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Tests for fence groups on a primary DB: DBImpl::SealAtFenceImpl() seals all
// column families at a fence and records the newest immutable memtable of
// each, and DBImpl::RetireFenceGroupsThrough() drops those memtables without a
// flush. See DBImpl::FenceGroup.

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/db_test_util.h"
#include "memtable/flush_initiator.h"
#include "port/stack_trace.h"
#include "test_util/sync_point.h"
#include "util/defer.h"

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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));
  ASSERT_EQ(3, NumImm(0));
  ASSERT_EQ(1, NumImm(1));

  const decltype(Groups()) expected = {
      {10, {{CfId(0), default_mem_at_10}, {CfId(1), 0}}},
      {20, {{CfId(0), default_mem_at_20}, {CfId(1), pikachu_mem_at_20}}}};
  ASSERT_EQ(expected, Groups());

  // An empty fence (no write since the last seal) switches nothing and
  // repeats the newest memtable IDs.
  ASSERT_OK(dbfull()->SealAtFenceImpl(30));
  ASSERT_EQ(3, NumImm(0));
  ASSERT_EQ(1, NumImm(1));
  ASSERT_EQ(3, Groups().size());
  ASSERT_EQ(expected[1].second, Groups()[2].second);
}

TEST_F(DBFenceTest, SealRejectsNonIncreasingOrdinal) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("a", "v1", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(5));

  ASSERT_OK(Put("b", "v1", NoWal()));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(5).code());
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(3).code());
  // A rejected seal switches nothing and records no group.
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, Groups().size());

  ASSERT_OK(dbfull()->SealAtFenceImpl(6));
  ASSERT_EQ(2, NumImm(0));
  ASSERT_EQ(2, Groups().size());

  // The ordinal must keep growing after its groups are retired.
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(6));
  ASSERT_EQ(Status::Code::kInvalidArgument,
            dbfull()->SealAtFenceImpl(6).code());
  ASSERT_OK(dbfull()->SealAtFenceImpl(7));
}

TEST_F(DBFenceTest, RetireDropsMemtablesThroughGroupWithoutFlush) {
  CreateAndReopenWithCF({"pikachu"}, FenceOptions());

  // Records before fence 10, between fences 10 and 20, and after fence 20.
  ASSERT_OK(Put(0, "k10", "v", NoWal()));
  ASSERT_OK(Put(1, "k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_OK(Put(1, "k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));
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
    ASSERT_OK(dbfull()->SealAtFenceImpl(fence));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));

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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));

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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  uint64_t pikachu_sv = Cfd(1)->GetSuperVersionNumber();
  uint64_t default_sv = Cfd(0)->GetSuperVersionNumber();
  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ(pikachu_sv, Cfd(1)->GetSuperVersionNumber());
  ASSERT_NE(default_sv, Cfd(0)->GetSuperVersionNumber());
  ASSERT_EQ("NOT_FOUND", Get(0, "k10"));

  // Fence 20: a flush already removed the sealed memtable of "pikachu".
  ASSERT_OK(Put(0, "k20", "v", NoWal()));
  ASSERT_OK(Put(1, "k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));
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
  ASSERT_EQ(Status::Code::kAborted, dbfull()->SealAtFenceImpl(10).code());
  ASSERT_EQ(0, NumImm(0));
  ASSERT_TRUE(Groups().empty());
  ASSERT_OK(db_->UnlockWAL());

  // The rejected seal did not use the ordinal.
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  ASSERT_EQ(1, NumImm(0));
  ASSERT_EQ(1, Groups().size());
}

TEST_F(DBFenceTest, RetireReturnsBusyWhileFlushRuns) {
  Reopen(FenceOptions());
  ASSERT_OK(Put("k10", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));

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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));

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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
  ASSERT_OK(Put("k20", "v", NoWal()));
  ASSERT_OK(dbfull()->SealAtFenceImpl(20));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));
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
  ASSERT_OK(dbfull()->SealAtFenceImpl(10));

  ASSERT_OK(dbfull()->TEST_RetireFenceGroupsThrough(10));
  ASSERT_EQ("NOT_FOUND", Get("k10"));
  ASSERT_EQ(0, NumImm(0));
  ASSERT_EQ(1, Cfd(0)->imm()->NumFlushed());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
