//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "db/arena_wrapped_db_iter.h"
#include "db/db_iter.h"
#include "db/db_test_util.h"
#include "env/composite_env_wrapper.h"
#include "port/port.h"
#include "port/stack_trace.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_dispatcher.h"
#include "rocksdb/iostats_context.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/persistent_cache.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/sst_file_reader.h"
#include "table/block_based/flush_block_policy_impl.h"
#include "test_util/testutil.h"
#include "util/defer.h"
#include "util/random.h"
#include "utilities/merge_operators/string_append/stringappend2.h"

#ifdef OS_LINUX
namespace {
struct QueryAbortState {
  int check_count = 0;
  int abort_after_check_count = -1;
};

QueryAbortState& GetQueryAbortState() {
  static thread_local QueryAbortState state;
  return state;
}

class ScopedQueryAbort {
 public:
  explicit ScopedQueryAbort(int abort_after_check_count) {
    QueryAbortState& state = GetQueryAbortState();
    state.check_count = 0;
    state.abort_after_check_count = abort_after_check_count;
  }

  ~ScopedQueryAbort() { GetQueryAbortState().abort_after_check_count = -1; }

  int check_count() const { return GetQueryAbortState().check_count; }
};
}  // namespace

extern "C" bool RocksDbThreadYieldAndCheckAbort() {
  QueryAbortState& state = GetQueryAbortState();
  if (state.abort_after_check_count < 0) {
    return false;
  }
  ++state.check_count;
  return state.abort_after_check_count > 0 &&
         state.check_count >= state.abort_after_check_count;
}
#endif  // OS_LINUX

namespace ROCKSDB_NAMESPACE {

// A dumb ReadCallback which saying every key is committed.
class DummyReadCallback : public ReadCallback {
 public:
  DummyReadCallback() : ReadCallback(kMaxSequenceNumber) {}
  bool IsVisibleFullCheck(SequenceNumber /*seq*/) override { return true; }
  void SetSnapshot(SequenceNumber seq) { max_visible_seq_ = seq; }
};

class DBIteratorBaseTest : public DBTestBase {
 public:
  DBIteratorBaseTest()
      : DBTestBase("db_iterator_test", /*env_do_fsync=*/true) {}
};

#ifdef OS_LINUX
TEST_F(DBIteratorBaseTest, PrefixSameAsStartDirectionChange) {
  // prefix_same_as_start uses prefix seek even with total_order_seek=true (as
  // forced by prefix_seek_opt_in_only) or auto_prefix_mode. On Next() after
  // Prev(), the inner iterator stands on a key with another prefix (bbbb1).
  // DBIter must reseek it to the current key; moving it without a reseek
  // seeks the other children to bbbb1, where a prefix filter drops the child
  // holding kkkk1 and kkkk3.
  struct ReadCase {
    const char* name;
    bool opt_in;
    bool total_order_seek;
    bool auto_prefix_mode;
  };
  const std::vector<ReadCase> read_cases = {
      {"prefix_same_as_start", false, false, false},
      {"+total_order_seek", false, true, false},
      {"+auto_prefix_mode", false, false, true},
      {"+prefix_seek_opt_in_only", true, false, false},
  };
  for (bool memtable_bloom : {false, true}) {
    for (const ReadCase& rc : read_cases) {
      SCOPED_TRACE(std::string(rc.name) +
                   (memtable_bloom ? " memtable_bloom" : " sst_filter"));
      Options options = CurrentOptions();
      options.disable_auto_compactions = true;
      options.prefix_extractor.reset(NewFixedPrefixTransform(4));
      options.prefix_seek_opt_in_only = rc.opt_in;
      BlockBasedTableOptions table_options;
      if (memtable_bloom) {
        options.memtable_prefix_bloom_size_ratio = 0.1;
      } else {
        table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
        table_options.whole_key_filtering = false;
      }
      options.table_factory.reset(NewBlockBasedTableFactory(table_options));
      DestroyAndReopen(options);
      // The child that gets filtered has prefix kkkk only: the SST for the
      // SST filter case, the memtable for the memtable bloom case.
      const std::vector<std::string> kkkk_only = {"kkkk1", "kkkk3"};
      const std::vector<std::string> mixed = {"bbbb1", "kkkk2"};
      for (const std::string& key : memtable_bloom ? mixed : kkkk_only) {
        ASSERT_OK(Put(key, "v"));
      }
      ASSERT_OK(Flush());
      for (const std::string& key : memtable_bloom ? kkkk_only : mixed) {
        ASSERT_OK(Put(key, "v"));
      }

      ReadOptions ro;
      ro.prefix_same_as_start = true;
      ro.total_order_seek = rc.total_order_seek;
      ro.auto_prefix_mode = rc.auto_prefix_mode;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      iter->Seek("kkkk1");
      std::vector<std::string> keys;
      // Seek, Next, Prev, then Next until the end of the prefix.
      for (int step = 0; iter->Valid(); ++step) {
        keys.push_back(iter->key().ToString());
        if (step == 1) {
          iter->Prev();
        } else {
          iter->Next();
        }
      }
      ASSERT_OK(iter->status());
      const std::vector<std::string> expected = {"kkkk1", "kkkk2", "kkkk1",
                                                 "kkkk2", "kkkk3"};
      EXPECT_EQ(expected, keys);
    }
  }
}

TEST_F(DBIteratorBaseTest, PrefixSameAsStartWithExplicitBounds) {
  // prefix_same_as_start implies a bound at the end of the seek prefix. With
  // or without auto_prefix_mode, the iterator returns only keys within both
  // that implied bound and the explicit iterate_lower_bound /
  // iterate_upper_bound, whichever is narrower.
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(4));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  for (const char* key : {"kkkj9", "kkkk1", "kkkk5"}) {
    ASSERT_OK(Put(key, "v"));
  }
  ASSERT_OK(Flush());
  for (const char* key : {"kkkk3", "kkkl1"}) {
    ASSERT_OK(Put(key, "v"));
  }

  struct BoundCase {
    const char* name;
    const char* bound;
    std::vector<std::string> expected;
  };
  const std::vector<BoundCase> forward_cases = {
      {"upper bound inside prefix", "kkkk4", {"kkkk1", "kkkk3"}},
      {"upper bound past prefix", "kkkm", {"kkkk1", "kkkk3", "kkkk5"}},
  };
  const std::vector<BoundCase> backward_cases = {
      {"lower bound inside prefix", "kkkk2", {"kkkk5", "kkkk3"}},
      {"lower bound before prefix", "kkkj", {"kkkk5", "kkkk3", "kkkk1"}},
  };
  for (bool auto_prefix_mode : {false, true}) {
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    ro.auto_prefix_mode = auto_prefix_mode;
    for (const BoundCase& bc : forward_cases) {
      SCOPED_TRACE(std::string(bc.name) +
                   (auto_prefix_mode ? " auto_prefix_mode" : ""));
      Slice upper_bound(bc.bound);
      ro.iterate_upper_bound = &upper_bound;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      std::vector<std::string> keys;
      for (iter->Seek("kkkk1"); iter->Valid(); iter->Next()) {
        keys.push_back(iter->key().ToString());
      }
      ASSERT_OK(iter->status());
      EXPECT_EQ(bc.expected, keys);
    }
    ro.iterate_upper_bound = nullptr;
    for (const BoundCase& bc : backward_cases) {
      SCOPED_TRACE(std::string(bc.name) +
                   (auto_prefix_mode ? " auto_prefix_mode" : ""));
      Slice lower_bound(bc.bound);
      ro.iterate_lower_bound = &lower_bound;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      std::vector<std::string> keys;
      for (iter->SeekForPrev("kkkk5"); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      ASSERT_OK(iter->status());
      EXPECT_EQ(bc.expected, keys);
    }
    ro.iterate_lower_bound = nullptr;
  }
}

TEST_F(DBIteratorBaseTest, PrevChecksQueryAbort) {
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("c", "vc"));

  for (int abort_after_check_count = 1; abort_after_check_count <= 2;
       ++abort_after_check_count) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek("c");
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());

    ScopedQueryAbort abort(abort_after_check_count);
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsAborted());
  }
}

TEST_F(DBIteratorBaseTest, ForwardMergeChecksQueryAbort) {
  Options options = CurrentOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ASSERT_OK(Put("b", "base"));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db_->Merge(WriteOptions(), "b", "operand"));
  }

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/0);
    iter->Seek("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), "b");
    ASSERT_EQ(iter->value(), "base,operand,operand,operand,operand");
    ASSERT_EQ(abort.check_count(), 4);
  }

  iter.reset(db_->NewIterator(ReadOptions()));
  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/3);
    iter->Seek("b");
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsAborted());
    ASSERT_EQ(abort.check_count(), 3);
  }
}

TEST_F(DBIteratorBaseTest, PrevReseekMergeChecksQueryAbort) {
  Options options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 2;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "base"));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db_->Merge(WriteOptions(), "b", "operand"));
  }
  ASSERT_OK(Put("c", "vc"));

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek("c");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());

  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/0);
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), "b");
    // One check reaches "b", two trigger the reseek, four scan merge
    // operands, and three finish positioning before "b".
    ASSERT_EQ(abort.check_count(), 10);
  }

  iter.reset(db_->NewIterator(ReadOptions()));
  iter->Seek("c");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/4);
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsAborted());
    ASSERT_EQ(abort.check_count(), 4);
  }
}
#endif  // OS_LINUX

TEST_F(DBIteratorBaseTest, APICallsWithPerfContext) {
  // Set up the DB
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 1; i <= 3; i++) {
    ASSERT_OK(Put(std::to_string(i), std::to_string(i)));
  }

  // Setup iterator and PerfContext
  Iterator* iter = db_->NewIterator(ReadOptions());
  std::string key_str = std::to_string(2);
  Slice key(key_str);
  SetPerfLevel(kEnableCount);
  get_perf_context()->Reset();

  // Initial PerfContext counters
  ASSERT_EQ(0, get_perf_context()->iter_seek_count);
  ASSERT_EQ(0, get_perf_context()->iter_next_count);
  ASSERT_EQ(0, get_perf_context()->iter_prev_count);

  // Test Seek-related API calls PerfContext counter
  iter->Seek(key);
  iter->SeekToFirst();
  iter->SeekToLast();
  iter->SeekForPrev(key);
  ASSERT_EQ(4, get_perf_context()->iter_seek_count);
  ASSERT_EQ(0, get_perf_context()->iter_next_count);
  ASSERT_EQ(0, get_perf_context()->iter_prev_count);

  // Test Next() calls PerfContext counter
  iter->Next();
  ASSERT_EQ(4, get_perf_context()->iter_seek_count);
  ASSERT_EQ(1, get_perf_context()->iter_next_count);
  ASSERT_EQ(0, get_perf_context()->iter_prev_count);

  // Test Prev() calls PerfContext counter
  iter->Prev();
  ASSERT_EQ(4, get_perf_context()->iter_seek_count);
  ASSERT_EQ(1, get_perf_context()->iter_next_count);
  ASSERT_EQ(1, get_perf_context()->iter_prev_count);

  delete iter;
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanPrunesNonIntersectingFiles) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("z", "vz"));
  ASSERT_OK(Flush());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));

  int table_iterators_created = 0;
  int files_added = 0;
  int block_based_iterators = 0;
  int level_iterators = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::NewIterator::BeforeFindTable",
      [&](void* /*arg*/) { ++table_iterators_created; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:AddedFile",
      [&](void* /*arg*/) { ++files_added; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:IteratorType", [&](void* arg) {
        auto* iterator_type = static_cast<std::pair<bool, bool>*>(arg);
        if (iterator_type->first) {
          ++block_based_iterators;
        }
        if (iterator_type->second) {
          ++level_iterators;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("b"));
  Slice upper_bound("b");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(0, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  iter->Prepare(scan_opts);
  ASSERT_EQ(1, table_iterators_created);
  ASSERT_EQ(1, files_added);
  ASSERT_EQ(1, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  std::vector<std::string> keys;
  for (iter->Seek("a"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanPrunesNonIntersectingLevels) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("z", "vz"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_OK(Put("m", "vm"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  int table_iterators_created = 0;
  int files_added = 0;
  int block_based_iterators = 0;
  int level_iterators = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::NewIterator::BeforeFindTable",
      [&](void* /*arg*/) { ++table_iterators_created; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:AddedFile",
      [&](void* /*arg*/) { ++files_added; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:IteratorType", [&](void* arg) {
        auto* iterator_type = static_cast<std::pair<bool, bool>*>(arg);
        if (iterator_type->first) {
          ++block_based_iterators;
        }
        if (iterator_type->second) {
          ++level_iterators;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("n"));
  Slice upper_bound("n");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(0, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  iter->Prepare(scan_opts);
  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(2, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(1, level_iterators);
  std::vector<std::string> keys;
  for (iter->Seek("a"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a", "m"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanAllowsSingleUnboundedRange) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  // L0 table iterators receive the unbounded Prepare() directly.
  ASSERT_OK(Put("d", "vd"));
  ASSERT_OK(Flush());

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("b"));
  ReadOptions read_options;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  iter->Prepare(scan_opts);
  std::vector<std::string> keys;
  for (iter->Seek("b"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"b", "c", "d"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanRejectsRepeatedPrepare) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("b"));
  Slice upper_bound("b");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  iter->Prepare(scan_opts);
  ASSERT_OK(iter->status());
  iter->Prepare(scan_opts);
  ASSERT_NOK(iter->status());
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanDedupsMultipleRangesInSameFile) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("m", "vm"));
  ASSERT_OK(Put("z", "vz"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  int table_iterators_created = 0;
  int files_added = 0;
  int block_based_iterators = 0;
  int level_iterators = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::NewIterator::BeforeFindTable",
      [&](void* /*arg*/) { ++table_iterators_created; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:AddedFile",
      [&](void* /*arg*/) { ++files_added; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:IteratorType", [&](void* arg) {
        auto* iterator_type = static_cast<std::pair<bool, bool>*>(arg);
        if (iterator_type->first) {
          ++block_based_iterators;
        }
        if (iterator_type->second) {
          ++level_iterators;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("b"));
  scan_opts.insert(Slice("m"), Slice("n"));
  Slice upper_bound("b");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(0, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  iter->Prepare(scan_opts);
  ASSERT_EQ(1, table_iterators_created);
  ASSERT_EQ(1, files_added);
  ASSERT_EQ(1, block_based_iterators);
  ASSERT_EQ(0, level_iterators);

  std::vector<std::string> keys;
  for (iter->Seek("a"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(keys, std::vector<std::string>({"a"}));

  upper_bound = "n";
  for (iter->Seek("m"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a", "m"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanPrunesOverlappingL0Files) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("m", "vm"));
  ASSERT_OK(Flush());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));

  int table_iterators_created = 0;
  int files_added = 0;
  int block_based_iterators = 0;
  int level_iterators = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::NewIterator::BeforeFindTable",
      [&](void* /*arg*/) { ++table_iterators_created; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:AddedFile",
      [&](void* /*arg*/) { ++files_added; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:IteratorType", [&](void* arg) {
        auto* iterator_type = static_cast<std::pair<bool, bool>*>(arg);
        if (iterator_type->first) {
          ++block_based_iterators;
        }
        if (iterator_type->second) {
          ++level_iterators;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("n"));
  Slice upper_bound("n");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(0, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  iter->Prepare(scan_opts);
  ASSERT_EQ(2, table_iterators_created);
  ASSERT_EQ(2, files_added);
  ASSERT_EQ(2, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  std::vector<std::string> keys;
  for (iter->Seek("a"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a", "m"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBIteratorBaseTest, PrepareWithMultiScanPrunesNonIntersectingMemTables) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_OK(db_->PauseBackgroundWork());
  ASSERT_OK(Put("z_imm", "vz"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("z_mem", "vz"));

  int table_iterators_created = 0;
  int files_added = 0;
  int block_based_iterators = 0;
  int level_iterators = 0;
  int merging_iterators = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "TableCache::NewIterator::BeforeFindTable",
      [&](void* /*arg*/) { ++table_iterators_created; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:AddedFile",
      [&](void* /*arg*/) { ++files_added; });
  SyncPoint::GetInstance()->SetCallBack(
      "Version::AddIteratorsForLevel:IteratorType", [&](void* arg) {
        auto* iterator_type = static_cast<std::pair<bool, bool>*>(arg);
        if (iterator_type->first) {
          ++block_based_iterators;
        }
        if (iterator_type->second) {
          ++level_iterators;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "MergeIteratorBuilder::Finish:UseMergingIterator", [&](void* arg) {
        if (*static_cast<bool*>(arg)) {
          ++merging_iterators;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("a"), Slice("b"));
  Slice upper_bound("b");
  ReadOptions read_options;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(read_options, db_->DefaultColumnFamily()));

  ASSERT_EQ(0, table_iterators_created);
  ASSERT_EQ(0, files_added);
  ASSERT_EQ(0, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  ASSERT_EQ(0, merging_iterators);
  iter->Prepare(scan_opts);
  ASSERT_EQ(1, table_iterators_created);
  ASSERT_EQ(1, files_added);
  ASSERT_EQ(1, block_based_iterators);
  ASSERT_EQ(0, level_iterators);
  ASSERT_EQ(0, merging_iterators);
  std::vector<std::string> keys;
  for (iter->Seek("a"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_EQ(keys, std::vector<std::string>({"a"}));
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(db_->ContinueBackgroundWork());
}

// Prepare() on an iterator that is already positioned must discard that
// position and yield the same results as on a fresh iterator. The test needs
// an L0 file, because L0 table iterators receive Prepare() directly from the
// merging iterator rather than through LevelIterator, so they are positioned
// on a data block.
TEST_F(DBIteratorBaseTest, PrepareWithMultiScanAfterPositioning) {
  // Other tests can leave counting disabled on this thread.
  const PerfLevel prev_perf_level = GetPerfLevel();
  SetPerfLevel(kEnableCount);
  Defer restore_perf_level(
      [prev_perf_level]() { SetPerfLevel(prev_perf_level); });

  constexpr int kNumKeys = 200;
  std::vector<std::string> keys;
  for (int i = 0; i <= kNumKeys; ++i) {
    keys.push_back(Key(i));
  }
  const std::string l1_value(50, '1');
  const std::string l0_value(50, '0');
  const std::vector<std::pair<int, int>> ranges = {{10, 20}, {120, 140}};

  struct Case {
    const char* name;
    std::function<void(Iterator*)> position;
    bool reverse;
  };
  const std::vector<Case> cases = {
      {"Seek inside a range", [&](Iterator* it) { it->Seek(keys[15]); }, false},
      {"Seek outside the ranges", [&](Iterator* it) { it->Seek(keys[190]); },
       false},
      {"Seek then Next",
       [&](Iterator* it) {
         it->Seek(keys[5]);
         for (int i = 0; i < 10; ++i) {
           it->Next();
         }
       },
       false},
      {"SeekToFirst", [](Iterator* it) { it->SeekToFirst(); }, false},
      {"SeekToLast", [](Iterator* it) { it->SeekToLast(); }, false},
      {"SeekForPrev", [&](Iterator* it) { it->SeekForPrev(keys[130]); }, false},
      {"Seek then reverse MultiScan", [&](Iterator* it) { it->Seek(keys[15]); },
       true},
  };

  for (bool first_key_index : {false, true}) {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.compression = kNoCompression;
    BlockBasedTableOptions table_options;
    table_options.block_size = 256;
    if (first_key_index) {
      table_options.index_type =
          BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
    }
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    DestroyAndReopen(options);
    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(Put(keys[i], l1_value));
    }
    ASSERT_OK(Flush());
    MoveFilesToLevel(1);
    for (int i = 0; i < kNumKeys; i += 7) {
      ASSERT_OK(Put(keys[i], l0_value));
    }
    ASSERT_OK(Flush());
    ASSERT_EQ(1, NumTableFilesAtLevel(0));
    ASSERT_EQ(1, NumTableFilesAtLevel(1));

    for (bool pin_data : {false, true}) {
      for (const Case& c : cases) {
        SCOPED_TRACE(std::string(c.name) +
                     " first_key_index=" + std::to_string(first_key_index) +
                     " pin_data=" + std::to_string(pin_data));
        Slice lower_bound = keys[0];
        Slice upper_bound = keys[kNumKeys];
        ReadOptions read_options;
        read_options.pin_data = pin_data;
        read_options.iterate_lower_bound = &lower_bound;
        read_options.iterate_upper_bound = &upper_bound;
        std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
        c.position(iter.get());
        ASSERT_TRUE(iter->Valid());
        ASSERT_OK(iter->status());

        MultiScanArgs scan_opts(BytewiseComparator());
        scan_opts.reverse = c.reverse;
        for (const auto& range : ranges) {
          scan_opts.insert(keys[range.first], keys[range.second]);
        }
        get_perf_context()->Reset();
        iter->Prepare(scan_opts);
        ASSERT_OK(iter->status());
        ASSERT_FALSE(iter->Valid());
        // The L0 table iterator took the MultiScan path.
        ASSERT_GT(get_perf_context()->multiscan_prepare_count, 0);

        std::vector<std::pair<std::string, std::string>> expected;
        std::vector<std::pair<std::string, std::string>> actual;
        for (const auto& range : ranges) {
          lower_bound = keys[range.first];
          upper_bound = keys[range.second];
          if (c.reverse) {
            for (int i = range.second - 1; i >= range.first; --i) {
              expected.emplace_back(keys[i], i % 7 == 0 ? l0_value : l1_value);
            }
            for (iter->SeekForPrev(upper_bound); iter->Valid(); iter->Prev()) {
              actual.emplace_back(iter->key().ToString(),
                                  iter->value().ToString());
            }
          } else {
            for (int i = range.first; i < range.second; ++i) {
              expected.emplace_back(keys[i], i % 7 == 0 ? l0_value : l1_value);
            }
            for (iter->Seek(lower_bound); iter->Valid(); iter->Next()) {
              actual.emplace_back(iter->key().ToString(),
                                  iter->value().ToString());
            }
          }
          ASSERT_OK(iter->status());
        }
        ASSERT_EQ(expected, actual);
      }
    }
  }
}

// Test param:
//   bool: whether to pass read_callback to NewIterator().
class DBIteratorTest : public DBIteratorBaseTest,
                       public testing::WithParamInterface<bool> {
 public:
  DBIteratorTest() = default;

  Iterator* NewIterator(const ReadOptions& read_options,
                        ColumnFamilyHandle* column_family = nullptr) {
    if (column_family == nullptr) {
      column_family = db_->DefaultColumnFamily();
    }
    auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
    auto* cfd = cfh->cfd();
    SequenceNumber seq = read_options.snapshot != nullptr
                             ? read_options.snapshot->GetSequenceNumber()
                             : db_->GetLatestSequenceNumber();
    bool use_read_callback = GetParam();
    DummyReadCallback* read_callback = nullptr;
    if (use_read_callback) {
      read_callback = new DummyReadCallback();
      read_callback->SetSnapshot(seq);
      InstrumentedMutexLock lock(&mutex_);
      read_callbacks_.push_back(
          std::unique_ptr<DummyReadCallback>(read_callback));
    }
    DBImpl* db_impl = dbfull();
    SuperVersion* super_version = cfd->GetReferencedSuperVersion(db_impl);
    return db_impl->NewIteratorImpl(read_options, cfh, super_version, seq,
                                    read_callback);
  }

 private:
  InstrumentedMutex mutex_;
  std::vector<std::unique_ptr<DummyReadCallback>> read_callbacks_;
};

TEST_P(DBIteratorTest, IteratorProperty) {
  // The test needs to be changed if kPersistedTier is supported in iterator.
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(1, "1", "2"));
  ASSERT_OK(Delete(1, "2"));
  ReadOptions ropt;
  ropt.pin_data = false;
  {
    std::unique_ptr<Iterator> iter(NewIterator(ropt, handles_[1]));
    iter->SeekToFirst();
    std::string prop_value;
    ASSERT_NOK(iter->GetProperty("non_existing.value", &prop_value));
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
    ASSERT_EQ("0", prop_value);
    ASSERT_OK(
        iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop_value));
    ASSERT_EQ("0", prop_value);
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop_value));
    ASSERT_EQ("1", prop_value);
    iter->Next();
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
    ASSERT_EQ("Iterator is not valid.", prop_value);
    ASSERT_OK(
        iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop_value));
    ASSERT_EQ("Iterator is not valid.", prop_value);

    // Get internal key at which the iteration stopped (tombstone in this case).
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop_value));
    ASSERT_EQ("2", prop_value);

    prop_value.clear();
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.write-time", &prop_value));
    uint64_t write_time;
    Slice prop_slice = prop_value;
    ASSERT_TRUE(GetFixed64(&prop_slice, &write_time));
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(), write_time);
  }
  Close();
}

// GetProperty("rocksdb.iterator.internal-key") also works when the iterator is
// not valid. When the inner iterator has no entries, as in this empty DB, a
// Seek() or SeekForPrev() leaves its target in saved_key_ as an internal key.
// A later SeekToLast() that finds no key must leave a valid empty key there,
// so the property returns an empty string. The 1-byte target fits in the
// inline buffer of IterKey (39 bytes), and the 100-byte target needs a heap
// buffer. Both are tested because IterKey moves the two kinds of buffer
// differently. Range tombstone conversion is checked off and on, because it
// moves saved_key_ in PrevInternal().
TEST_P(DBIteratorTest, InternalKeyPropertyAfterSeekToLastFindsNoKey) {
  for (const int threshold : {0, 2}) {
    for (const bool seek_for_prev : {false, true}) {
      for (const std::string& target :
           {std::string("a"), std::string(100, 'a')}) {
        SCOPED_TRACE("threshold=" + std::to_string(threshold) +
                     " seek_for_prev=" + std::to_string(seek_for_prev) +
                     " target size=" + std::to_string(target.size()));
        Options options = CurrentOptions();
        options.min_tombstones_for_range_conversion = threshold;
        DestroyAndReopen(options);
        std::unique_ptr<Iterator> iter(NewIterator(ReadOptions()));
        if (seek_for_prev) {
          iter->SeekForPrev(target);
        } else {
          iter->Seek(target);
        }
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
        iter->SeekToLast();
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
        std::string prop;
        ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop));
        ASSERT_EQ(prop, "");
      }
    }
  }
}

// An unbounded SeekToLast() whose inner iterator has no entry, here because
// every SST read fails, must not bring back a key left by an earlier reverse
// seek. SeekForPrev("b") visits the point tombstones of b and a, finds no live
// key, and converts the run to the range [a, b), so range tombstone conversion
// has already tracked a run on this iterator. Each data block holds one entry
// (block_size 1), and there is no block cache, so SeekToLast() must read the
// file.
TEST_P(DBIteratorTest, InternalKeyPropertyAfterSeekToLastReadError) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  BlockBasedTableOptions table_options;
  table_options.no_block_cache = true;
  table_options.block_size = 1;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  for (char c = 'a'; c <= 'e'; c++) {
    ASSERT_OK(Put(std::string(1, c), "v"));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("a"));
  ASSERT_OK(Delete("b"));

  std::unique_ptr<Iterator> iter(NewIterator(ReadOptions()));
  iter->SeekForPrev("b");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::Read::AnyOffset", [](void* arg) {
        auto* p = static_cast<std::pair<std::string*, IOStatus*>*>(arg);
        *p->second = IOStatus::IOError("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  iter->SeekToLast();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsIOError());
  std::string prop;
  ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop));
  ASSERT_EQ(prop, "");
}

// After a reverse scan runs out of keys, rocksdb.iterator.internal-key gives
// the user key where the iteration stopped: the first key of the DB. This must
// hold with range tombstone conversion off and on, for a key in the inline
// buffer of IterKey (1 byte; the inline buffer holds up to 39 bytes), a key in
// a heap buffer (100 bytes), and a pinned key (ReadOptions::pin_data with the
// keys in an SST file). Delta encoding is off, so that every key in a data
// block is stored whole and can be pinned, as in the pinned-data tests.
TEST_P(DBIteratorTest, InternalKeyPropertyAfterReverseScanEnds) {
  for (const int threshold : {0, 2}) {
    for (const size_t key_size : {size_t{1}, size_t{100}}) {
      for (const bool pin_data : {false, true}) {
        SCOPED_TRACE("threshold=" + std::to_string(threshold) +
                     " key_size=" + std::to_string(key_size) +
                     " pin_data=" + std::to_string(pin_data));
        Options options = CurrentOptions();
        options.min_tombstones_for_range_conversion = threshold;
        BlockBasedTableOptions table_options;
        table_options.use_delta_encoding = false;
        options.table_factory.reset(NewBlockBasedTableFactory(table_options));
        DestroyAndReopen(options);
        auto key = [&](char c) { return std::string(key_size, c); };
        for (char c = 'a'; c <= 'c'; c++) {
          ASSERT_OK(Put(key(c), "v"));
        }
        ASSERT_OK(Flush());

        ReadOptions ro;
        ro.pin_data = pin_data;
        std::unique_ptr<Iterator> iter(NewIterator(ro));
        std::string seen;
        for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
          seen += iter->key().ToString().substr(0, 1);
          if (iter->key() == key('a')) {
            // The last live key is pinned exactly when pin_data is on.
            std::string pinned;
            ASSERT_OK(
                iter->GetProperty("rocksdb.iterator.is-key-pinned", &pinned));
            ASSERT_EQ(pinned, pin_data ? "1" : "0");
          }
        }
        ASSERT_OK(iter->status());
        ASSERT_EQ(seen, "cba");
        std::string prop;
        ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop));
        ASSERT_EQ(prop, key('a'));
      }
    }
  }
}

TEST_P(DBIteratorTest, PersistedTierOnIterator) {
  // The test needs to be changed if kPersistedTier is supported in iterator.
  Options options = CurrentOptions();
  CreateAndReopenWithCF({"pikachu"}, options);
  ReadOptions ropt;
  ropt.read_tier = kPersistedTier;

  auto* iter = db_->NewIterator(ropt, handles_[1]);
  ASSERT_TRUE(iter->status().IsNotSupported());
  delete iter;

  std::vector<Iterator*> iters;
  ASSERT_TRUE(db_->NewIterators(ropt, {handles_[1]}, &iters).IsNotSupported());
  Close();
}

TEST_P(DBIteratorTest, NonBlockingIteration) {
  do {
    ReadOptions non_blocking_opts;
    ReadOptions regular_opts;
    anon::OptionsOverride options_override;
    options_override.full_block_cache = true;
    Options options = CurrentOptions(options_override);
    options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
    non_blocking_opts.read_tier = kBlockCacheTier;

    CreateAndReopenWithCF({"pikachu"}, options);
    // write one kv to the database.
    ASSERT_OK(Put(1, "a", "b"));

    // scan using non-blocking iterator. We should find it because
    // it is in memtable.
    Iterator* iter = NewIterator(non_blocking_opts, handles_[1]);
    int count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      count++;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, 1);
    delete iter;

    // flush memtable to storage. Now, the key should not be in the
    // memtable neither in the block cache.
    ASSERT_OK(Flush(1));

    // verify that a non-blocking iterator does not find any
    // kvs. Neither does it do any IOs to storage.
    uint64_t numopen = TestGetTickerCount(options, NO_FILE_OPENS);
    uint64_t cache_added = TestGetTickerCount(options, BLOCK_CACHE_ADD);
    iter = NewIterator(non_blocking_opts, handles_[1]);
    count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      count++;
    }
    ASSERT_EQ(count, 0);
    ASSERT_TRUE(iter->status().IsIncomplete());
    ASSERT_EQ(numopen, TestGetTickerCount(options, NO_FILE_OPENS));
    ASSERT_EQ(cache_added, TestGetTickerCount(options, BLOCK_CACHE_ADD));
    delete iter;

    // read in the specified block via a regular get
    ASSERT_EQ(Get(1, "a"), "b");

    // verify that we can find it via a non-blocking scan
    numopen = TestGetTickerCount(options, NO_FILE_OPENS);
    cache_added = TestGetTickerCount(options, BLOCK_CACHE_ADD);
    iter = NewIterator(non_blocking_opts, handles_[1]);
    count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      count++;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, 1);
    ASSERT_EQ(numopen, TestGetTickerCount(options, NO_FILE_OPENS));
    ASSERT_EQ(cache_added, TestGetTickerCount(options, BLOCK_CACHE_ADD));
    delete iter;

    // This test verifies block cache behaviors, which is not used by plain
    // table format.
  } while (ChangeOptions(kSkipPlainTable | kSkipNoSeekToLast | kSkipMmapReads));
}

TEST_P(DBIteratorTest, IterSeekBeforePrev) {
  ASSERT_OK(Put("a", "b"));
  ASSERT_OK(Put("c", "d"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("0", "f"));
  ASSERT_OK(Put("1", "h"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("2", "j"));
  auto iter = NewIterator(ReadOptions());
  iter->Seek(Slice("c"));
  iter->Prev();
  iter->Seek(Slice("a"));
  iter->Prev();
  delete iter;
}

TEST_P(DBIteratorTest, IterReseekNewUpperBound) {
  Random rnd(301);
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.block_size = 1024;
  table_options.block_size_deviation = 50;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.compression = kNoCompression;
  Reopen(options);

  ASSERT_OK(Put("a", rnd.RandomString(400)));
  ASSERT_OK(Put("aabb", rnd.RandomString(400)));
  ASSERT_OK(Put("aaef", rnd.RandomString(400)));
  ASSERT_OK(Put("b", rnd.RandomString(400)));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ReadOptions opts;
  Slice ub = Slice("aa");
  opts.iterate_upper_bound = &ub;
  auto iter = NewIterator(opts);
  iter->Seek(Slice("a"));
  ub = Slice("b");
  iter->Seek(Slice("aabc"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "aaef");
  delete iter;
}

TEST_P(DBIteratorTest, IterSeekForPrevBeforeNext) {
  ASSERT_OK(Put("a", "b"));
  ASSERT_OK(Put("c", "d"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("0", "f"));
  ASSERT_OK(Put("1", "h"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("2", "j"));
  auto iter = NewIterator(ReadOptions());
  iter->SeekForPrev(Slice("0"));
  iter->Next();
  iter->SeekForPrev(Slice("1"));
  iter->Next();
  delete iter;
}

namespace {
std::string MakeLongKey(size_t length, char c) {
  return std::string(length, c);
}
}  // anonymous namespace

TEST_P(DBIteratorTest, IterLongKeys) {
  ASSERT_OK(Put(MakeLongKey(20, 0), "0"));
  ASSERT_OK(Put(MakeLongKey(32, 2), "2"));
  ASSERT_OK(Put("a", "b"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put(MakeLongKey(50, 1), "1"));
  ASSERT_OK(Put(MakeLongKey(127, 3), "3"));
  ASSERT_OK(Put(MakeLongKey(64, 4), "4"));
  auto iter = NewIterator(ReadOptions());

  // Create a key that needs to be skipped for Seq too new
  iter->Seek(MakeLongKey(20, 0));
  ASSERT_EQ(IterStatus(iter), MakeLongKey(20, 0) + "->0");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(50, 1) + "->1");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(32, 2) + "->2");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(127, 3) + "->3");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(64, 4) + "->4");

  iter->SeekForPrev(MakeLongKey(127, 3));
  ASSERT_EQ(IterStatus(iter), MakeLongKey(127, 3) + "->3");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(32, 2) + "->2");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(50, 1) + "->1");
  delete iter;

  iter = NewIterator(ReadOptions());
  iter->Seek(MakeLongKey(50, 1));
  ASSERT_EQ(IterStatus(iter), MakeLongKey(50, 1) + "->1");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(32, 2) + "->2");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), MakeLongKey(127, 3) + "->3");
  delete iter;
}

TEST_P(DBIteratorTest, IterNextWithNewerSeq) {
  ASSERT_OK(Put("0", "0"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("a", "b"));
  ASSERT_OK(Put("c", "d"));
  ASSERT_OK(Put("d", "e"));
  auto iter = NewIterator(ReadOptions());

  // Create a key that needs to be skipped for Seq too new
  for (uint64_t i = 0; i < last_options_.max_sequential_skip_in_iterations + 1;
       i++) {
    ASSERT_OK(Put("b", "f"));
  }

  iter->Seek(Slice("a"));
  ASSERT_EQ(IterStatus(iter), "a->b");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), "c->d");
  iter->SeekForPrev(Slice("b"));
  ASSERT_EQ(IterStatus(iter), "a->b");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), "c->d");

  delete iter;
}

TEST_P(DBIteratorTest, IterPrevWithNewerSeq) {
  ASSERT_OK(Put("0", "0"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("a", "b"));
  ASSERT_OK(Put("c", "d"));
  ASSERT_OK(Put("d", "e"));
  auto iter = NewIterator(ReadOptions());

  // Create a key that needs to be skipped for Seq too new
  for (uint64_t i = 0; i < last_options_.max_sequential_skip_in_iterations + 1;
       i++) {
    ASSERT_OK(Put("b", "f"));
  }

  iter->Seek(Slice("d"));
  ASSERT_EQ(IterStatus(iter), "d->e");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), "c->d");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), "a->b");
  iter->Prev();
  iter->SeekForPrev(Slice("d"));
  ASSERT_EQ(IterStatus(iter), "d->e");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), "c->d");
  iter->Prev();
  ASSERT_EQ(IterStatus(iter), "a->b");
  iter->Prev();
  delete iter;
}

TEST_P(DBIteratorTest, IterPrevWithNewerSeq2) {
  ASSERT_OK(Put("0", "0"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("a", "b"));
  ASSERT_OK(Put("c", "d"));
  ASSERT_OK(Put("e", "f"));
  auto iter = NewIterator(ReadOptions());
  auto iter2 = NewIterator(ReadOptions());
  iter->Seek(Slice("c"));
  iter2->SeekForPrev(Slice("d"));
  ASSERT_EQ(IterStatus(iter), "c->d");
  ASSERT_EQ(IterStatus(iter2), "c->d");

  // Create a key that needs to be skipped for Seq too new
  for (uint64_t i = 0; i < last_options_.max_sequential_skip_in_iterations + 1;
       i++) {
    ASSERT_OK(Put("b", "f"));
  }

  iter->Prev();
  ASSERT_EQ(IterStatus(iter), "a->b");
  iter->Prev();
  iter2->Prev();
  ASSERT_EQ(IterStatus(iter2), "a->b");
  iter2->Prev();
  delete iter;
  delete iter2;
}

TEST_P(DBIteratorTest, IterEmpty) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);

    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->Seek("foo");
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->SeekForPrev("foo");
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    ASSERT_OK(iter->status());

    delete iter;
  } while (ChangeCompactOptions());
}

TEST_P(DBIteratorTest, IterSingle) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "a", "va"));
    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);

    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->Seek("");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekForPrev("");
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->Seek("a");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekForPrev("a");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->Seek("b");
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekForPrev("b");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    delete iter;
  } while (ChangeCompactOptions());
}

TEST_P(DBIteratorTest, IterMulti) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "a", "va"));
    ASSERT_OK(Put(1, "b", "vb"));
    ASSERT_OK(Put(1, "c", "vc"));
    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);

    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->Seek("");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Seek("a");
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Seek("ax");
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->SeekForPrev("d");
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->SeekForPrev("c");
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->SeekForPrev("bx");
    ASSERT_EQ(IterStatus(iter), "b->vb");

    iter->Seek("b");
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->Seek("z");
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekForPrev("b");
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->SeekForPrev("");
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    // Switch from reverse to forward
    iter->SeekToLast();
    iter->Prev();
    iter->Prev();
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "b->vb");

    // Switch from forward to reverse
    iter->SeekToFirst();
    iter->Next();
    iter->Next();
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "b->vb");

    // Make sure iter stays at snapshot
    ASSERT_OK(Put(1, "a", "va2"));
    ASSERT_OK(Put(1, "a2", "va3"));
    ASSERT_OK(Put(1, "b", "vb2"));
    ASSERT_OK(Put(1, "c", "vc2"));
    ASSERT_OK(Delete(1, "b"));
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");
    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "b->vb");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    delete iter;
  } while (ChangeCompactOptions());
}

// Check that we can skip over a run of user keys
// by using reseek rather than sequential scan
TEST_P(DBIteratorTest, IterReseek) {
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  Options options = CurrentOptions(options_override);
  options.max_sequential_skip_in_iterations = 3;
  options.create_if_missing = true;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);

  // insert three keys with same userkey and verify that
  // reseek is not invoked. For each of these test cases,
  // verify that we can find the next key "b".
  ASSERT_OK(Put(1, "a", "zero"));
  ASSERT_OK(Put(1, "a", "one"));
  ASSERT_OK(Put(1, "a", "two"));
  ASSERT_OK(Put(1, "b", "bone"));
  Iterator* iter = NewIterator(ReadOptions(), handles_[1]);
  iter->SeekToFirst();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  ASSERT_EQ(IterStatus(iter), "a->two");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  ASSERT_EQ(IterStatus(iter), "b->bone");
  delete iter;

  // insert a total of three keys with same userkey and verify
  // that reseek is still not invoked.
  ASSERT_OK(Put(1, "a", "three"));
  iter = NewIterator(ReadOptions(), handles_[1]);
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "a->three");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  ASSERT_EQ(IterStatus(iter), "b->bone");
  delete iter;

  // insert a total of four keys with same userkey and verify
  // that reseek is invoked.
  ASSERT_OK(Put(1, "a", "four"));
  iter = NewIterator(ReadOptions(), handles_[1]);
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "a->four");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "b->bone");
  delete iter;

  // Testing reverse iterator
  // At this point, we have three versions of "a" and one version of "b".
  // The reseek statistics is already at 1.
  int num_reseeks = static_cast<int>(
      TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION));

  // Insert another version of b and assert that reseek is not invoked
  ASSERT_OK(Put(1, "b", "btwo"));
  iter = NewIterator(ReadOptions(), handles_[1]);
  iter->SeekToLast();
  ASSERT_EQ(IterStatus(iter), "b->btwo");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION),
            num_reseeks);
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION),
            num_reseeks + 1);
  ASSERT_EQ(IterStatus(iter), "a->four");
  delete iter;

  // insert two more versions of b. This makes a total of 4 versions
  // of b and 4 versions of a.
  ASSERT_OK(Put(1, "b", "bthree"));
  ASSERT_OK(Put(1, "b", "bfour"));
  iter = NewIterator(ReadOptions(), handles_[1]);
  iter->SeekToLast();
  ASSERT_EQ(IterStatus(iter), "b->bfour");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION),
            num_reseeks + 2);
  iter->Prev();

  // the previous Prev call should have invoked reseek
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION),
            num_reseeks + 3);
  ASSERT_EQ(IterStatus(iter), "a->four");
  delete iter;
}

TEST_F(DBIteratorTest, ReseekUponDirectionChange) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  options.merge_operator = std::make_shared<StringAppendTESTOperator>(
      /*delim_char=*/' ');
  DestroyAndReopen(options);
  ASSERT_OK(Put("foo", "value"));
  ASSERT_OK(Put("bar", "value"));
  {
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->SeekToLast();
    it->Prev();
    it->Next();
  }
  ASSERT_EQ(1,
            options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION));

  const std::string merge_key("good");
  ASSERT_OK(Put(merge_key, "orig"));
  ASSERT_OK(Merge(merge_key, "suffix"));
  {
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->Seek(merge_key);
    ASSERT_TRUE(it->Valid());
    const uint64_t prev_reseek_count =
        options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION);
    it->Prev();
    ASSERT_EQ(prev_reseek_count + 1, options.statistics->getTickerCount(
                                         NUMBER_OF_RESEEKS_IN_ITERATION));
  }
}

TEST_P(DBIteratorTest, IterSmallAndLargeMix) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "a", "va"));
    ASSERT_OK(Put(1, "b", std::string(100000, 'b')));
    ASSERT_OK(Put(1, "c", "vc"));
    ASSERT_OK(Put(1, "d", std::string(100000, 'd')));
    ASSERT_OK(Put(1, "e", std::string(100000, 'e')));

    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);

    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "b->" + std::string(100000, 'b'));
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "d->" + std::string(100000, 'd'));
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "e->" + std::string(100000, 'e'));
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    iter->SeekToLast();
    ASSERT_EQ(IterStatus(iter), "e->" + std::string(100000, 'e'));
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "d->" + std::string(100000, 'd'));
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "c->vc");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "b->" + std::string(100000, 'b'));
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "a->va");
    iter->Prev();
    ASSERT_EQ(IterStatus(iter), "(invalid)");

    delete iter;
  } while (ChangeCompactOptions());
}

TEST_P(DBIteratorTest, IterMultiWithDelete) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "ka", "va"));
    ASSERT_OK(Put(1, "kb", "vb"));
    ASSERT_OK(Put(1, "kc", "vc"));
    ASSERT_OK(Delete(1, "kb"));
    ASSERT_EQ("NOT_FOUND", Get(1, "kb"));

    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);
    iter->Seek("kc");
    ASSERT_EQ(IterStatus(iter), "kc->vc");
    if (!CurrentOptions().merge_operator) {
      // TODO: merge operator does not support backward iteration yet
      if (kPlainTableAllBytesPrefix != option_config_ &&
          kBlockBasedTableWithWholeKeyHashIndex != option_config_ &&
          kHashLinkList != option_config_ &&
          kHashSkipList != option_config_) {  // doesn't support SeekToLast
        iter->Prev();
        ASSERT_EQ(IterStatus(iter), "ka->va");
      }
    }
    delete iter;
  } while (ChangeOptions());
}

TEST_P(DBIteratorTest, IterPrevMaxSkip) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    for (int i = 0; i < 2; i++) {
      ASSERT_OK(Put(1, "key1", "v1"));
      ASSERT_OK(Put(1, "key2", "v2"));
      ASSERT_OK(Put(1, "key3", "v3"));
      ASSERT_OK(Put(1, "key4", "v4"));
      ASSERT_OK(Put(1, "key5", "v5"));
    }

    VerifyIterLast("key5->v5", 1);

    ASSERT_OK(Delete(1, "key5"));
    VerifyIterLast("key4->v4", 1);

    ASSERT_OK(Delete(1, "key4"));
    VerifyIterLast("key3->v3", 1);

    ASSERT_OK(Delete(1, "key3"));
    VerifyIterLast("key2->v2", 1);

    ASSERT_OK(Delete(1, "key2"));
    VerifyIterLast("key1->v1", 1);

    ASSERT_OK(Delete(1, "key1"));
    VerifyIterLast("(invalid)", 1);
  } while (ChangeOptions(kSkipMergePut | kSkipNoSeekToLast));
}

TEST_P(DBIteratorTest, IterWithSnapshot) {
  anon::OptionsOverride options_override;
  options_override.skip_policy = kSkipNoSnapshot;
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions(options_override));
    ASSERT_OK(Put(1, "key1", "val1"));
    ASSERT_OK(Put(1, "key2", "val2"));
    ASSERT_OK(Put(1, "key3", "val3"));
    ASSERT_OK(Put(1, "key4", "val4"));
    ASSERT_OK(Put(1, "key5", "val5"));

    const Snapshot* snapshot = db_->GetSnapshot();
    ReadOptions options;
    options.snapshot = snapshot;
    Iterator* iter = NewIterator(options, handles_[1]);

    ASSERT_OK(Put(1, "key0", "val0"));
    // Put more values after the snapshot
    ASSERT_OK(Put(1, "key100", "val100"));
    ASSERT_OK(Put(1, "key101", "val101"));

    iter->Seek("key5");
    ASSERT_EQ(IterStatus(iter), "key5->val5");
    if (!CurrentOptions().merge_operator) {
      // TODO: merge operator does not support backward iteration yet
      if (kPlainTableAllBytesPrefix != option_config_ &&
          kBlockBasedTableWithWholeKeyHashIndex != option_config_ &&
          kHashLinkList != option_config_ && kHashSkipList != option_config_) {
        iter->Prev();
        ASSERT_EQ(IterStatus(iter), "key4->val4");
        iter->Prev();
        ASSERT_EQ(IterStatus(iter), "key3->val3");

        iter->Next();
        ASSERT_EQ(IterStatus(iter), "key4->val4");
        iter->Next();
        ASSERT_EQ(IterStatus(iter), "key5->val5");
      }
      iter->Next();
      ASSERT_TRUE(!iter->Valid());
    }

    if (!CurrentOptions().merge_operator) {
      // TODO(gzh): merge operator does not support backward iteration yet
      if (kPlainTableAllBytesPrefix != option_config_ &&
          kBlockBasedTableWithWholeKeyHashIndex != option_config_ &&
          kHashLinkList != option_config_ && kHashSkipList != option_config_) {
        iter->SeekForPrev("key1");
        ASSERT_EQ(IterStatus(iter), "key1->val1");
        iter->Next();
        ASSERT_EQ(IterStatus(iter), "key2->val2");
        iter->Next();
        ASSERT_EQ(IterStatus(iter), "key3->val3");
        iter->Prev();
        ASSERT_EQ(IterStatus(iter), "key2->val2");
        iter->Prev();
        ASSERT_EQ(IterStatus(iter), "key1->val1");
        iter->Prev();
        ASSERT_TRUE(!iter->Valid());
      }
    }
    db_->ReleaseSnapshot(snapshot);
    ASSERT_OK(iter->status());
    delete iter;
  } while (ChangeOptions());
}

TEST_P(DBIteratorTest, IteratorPinsRef) {
  do {
    CreateAndReopenWithCF({"pikachu"}, CurrentOptions());
    ASSERT_OK(Put(1, "foo", "hello"));

    // Get iterator that will yield the current contents of the DB.
    Iterator* iter = NewIterator(ReadOptions(), handles_[1]);

    // Write to force compactions
    ASSERT_OK(Put(1, "foo", "newvalue1"));
    for (int i = 0; i < 100; i++) {
      // 100K values
      ASSERT_OK(Put(1, Key(i), Key(i) + std::string(100000, 'v')));
    }
    ASSERT_OK(Put(1, "foo", "newvalue2"));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("foo", iter->key().ToString());
    ASSERT_EQ("hello", iter->value().ToString());
    iter->Next();
    ASSERT_TRUE(!iter->Valid());
    delete iter;
  } while (ChangeCompactOptions());
}

TEST_P(DBIteratorTest, IteratorDeleteAfterCfDelete) {
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());

  ASSERT_OK(Put(1, "foo", "delete-cf-then-delete-iter"));
  ASSERT_OK(Put(1, "hello", "value2"));

  ColumnFamilyHandle* cf = handles_[1];
  ReadOptions ro;

  auto* iter = db_->NewIterator(ro, cf);
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "foo->delete-cf-then-delete-iter");

  // delete CF handle
  EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
  handles_.erase(std::begin(handles_) + 1);

  // delete Iterator after CF handle is deleted
  iter->Next();
  ASSERT_EQ(IterStatus(iter), "hello->value2");
  delete iter;
}

TEST_P(DBIteratorTest, IteratorSeekAfterCfDelete) {
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());

  ASSERT_OK(Put(1, "foo", "delete-cf-then-seek-iter"));
  ASSERT_OK(Put(1, "hello", "value2"));

  ColumnFamilyHandle* cf = handles_[1];
  ReadOptions ro;

  auto* iter = db_->NewIterator(ro, cf);

  // Delete the CF handle before the lazy iterator tree is materialized.
  EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
  handles_.erase(std::begin(handles_) + 1);

  iter->Seek("foo");
  ASSERT_EQ(IterStatus(iter), "foo->delete-cf-then-seek-iter");
  iter->SeekForPrev("hello");
  ASSERT_EQ(IterStatus(iter), "hello->value2");
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "foo->delete-cf-then-seek-iter");
  iter->Next();
  ASSERT_EQ(IterStatus(iter), "hello->value2");
  delete iter;
}

TEST_P(DBIteratorTest, IteratorAutoRefreshAfterCfDeleteBeforeLazyInit) {
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());

  ASSERT_OK(Put(1, "foo", "delete-cf-then-auto-refresh"));
  ASSERT_OK(Flush(1));

  ColumnFamilyHandle* cf = handles_[1];
  const Snapshot* snapshot = db_->GetSnapshot();

  ReadOptions ro;
  ro.snapshot = snapshot;
  ro.auto_refresh_iterator_with_snapshot = true;

  auto* iter = db_->NewIterator(ro, cf);

  ASSERT_OK(Put(1, "zzz", "after-snapshot"));
  ASSERT_OK(Flush(1));

  // Delete the CF handle before the lazy iterator tree is materialized. The
  // following operations force auto-refresh to acquire a newer SuperVersion.
  EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
  handles_.erase(std::begin(handles_) + 1);

  iter->Seek("foo");
  ASSERT_EQ(IterStatus(iter), "foo->delete-cf-then-auto-refresh");
  ASSERT_OK(iter->status());
  iter->SeekForPrev("foo");
  ASSERT_EQ(IterStatus(iter), "foo->delete-cf-then-auto-refresh");
  ASSERT_OK(iter->status());
  iter->Next();
  ASSERT_OK(iter->status());

  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_P(DBIteratorTest, IteratorDeleteAfterCfDrop) {
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());

  ASSERT_OK(Put(1, "foo", "drop-cf-then-delete-iter"));

  ReadOptions ro;
  ColumnFamilyHandle* cf = handles_[1];

  auto* iter = db_->NewIterator(ro, cf);
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "foo->drop-cf-then-delete-iter");

  // drop and delete CF
  EXPECT_OK(db_->DropColumnFamily(cf));
  EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
  handles_.erase(std::begin(handles_) + 1);

  // delete Iterator after CF handle is dropped
  delete iter;
}

TEST_P(DBIteratorTest, IteratorSeekAfterCfDrop) {
  CreateAndReopenWithCF({"pikachu"}, CurrentOptions());

  ASSERT_OK(Put(1, "foo", "drop-cf-then-seek-iter"));

  ReadOptions ro;
  ColumnFamilyHandle* cf = handles_[1];

  auto* iter = db_->NewIterator(ro, cf);

  // Drop and delete the CF before the lazy iterator tree is materialized.
  EXPECT_OK(db_->DropColumnFamily(cf));
  EXPECT_OK(db_->DestroyColumnFamilyHandle(cf));
  handles_.erase(std::begin(handles_) + 1);

  iter->Seek("foo");
  ASSERT_EQ(IterStatus(iter), "foo->drop-cf-then-seek-iter");
  iter->SeekForPrev("foo");
  ASSERT_EQ(IterStatus(iter), "foo->drop-cf-then-seek-iter");
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter), "foo->drop-cf-then-seek-iter");
  delete iter;
}

namespace {
// A passing run never waits this long: each wait ends as soon as its event
// happens. The limit is long so that a slow or loaded host does not fail by
// accident. Only a regression waits the full time, and then the test fails
// instead of hanging.
constexpr std::chrono::minutes kDBMutexTestTimeout{5};

// Holds the DB mutex on this thread while `work` runs on another thread,
// until `event` is ready or kDBMutexTestTimeout passes. Then releases the
// mutex, joins the other thread, and returns whether `event` was ready while
// the mutex was held. The caller must not hold the DB mutex.
bool RunWhileHoldingDBMutex(DBImpl* db, std::function<void()> work,
                            std::future<void> event) {
  db->TEST_LockMutex();
  port::Thread worker(std::move(work));
  const bool ready =
      event.wait_for(kDBMutexTestTimeout) == std::future_status::ready;
  db->TEST_UnlockMutex();
  worker.join();
  return ready;
}

// Reads the entries from the current position with Next(). The status is
// checked separately.
std::string ReadToEnd(Iterator* iter) {
  std::string result;
  for (; iter->Valid(); iter->Next()) {
    result += iter->key().ToString() + "->" + iter->value().ToString() + ";";
  }
  return result;
}

// Reads every entry with Seek() and Next(), which also run auto-refresh.
std::string ReadAllEntries(Iterator* iter) {
  iter->Seek("");
  return ReadToEnd(iter);
}
}  // namespace

// Destroying an iterator releases its SuperVersion, which takes the DB mutex
// only for the last reference to a SuperVersion that is no longer installed.
// In none of these cases does the iterator hold such a reference, so
// destruction completes while another thread holds the DB mutex.
TEST_F(DBIteratorBaseTest, IteratorDestroyDoesNotWaitForDBMutex) {
  enum class Setup {
    kLazy,
    kPrepared,
    kPositioned,
    kRefreshed,
    kHandleDestroyed,
    kCfDropped,
    // Another iterator pins the same SuperVersion. Destroying the handle
    // releases the installed SuperVersion. Without the other iterator, this
    // iterator would then hold the last reference to it, and its destruction
    // would take the DB mutex.
    kCfDroppedAndHandleDestroyed,
  };
  struct Case {
    const char* name;
    Setup setup;
  };
  const std::vector<Case> cases = {
      {"lazy", Setup::kLazy},
      {"prepared", Setup::kPrepared},
      {"positioned", Setup::kPositioned},
      {"refreshed", Setup::kRefreshed},
      {"handle destroyed", Setup::kHandleDestroyed},
      {"cf dropped", Setup::kCfDropped},
      {"cf dropped and handle destroyed", Setup::kCfDroppedAndHandleDestroyed},
  };
  for (size_t i = 0; i < cases.size(); ++i) {
    const Case& c = cases[i];
    SCOPED_TRACE(c.name);
    ColumnFamilyHandle* cf = nullptr;
    ASSERT_OK(db_->CreateColumnFamily(CurrentOptions(),
                                      "cf" + std::to_string(i), &cf));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "v"));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cf));
    std::unique_ptr<Iterator> other;
    if (c.setup == Setup::kPrepared) {
      MultiScanArgs scan_opts(BytewiseComparator());
      scan_opts.insert(Slice("foo"));
      iter->Prepare(scan_opts);
      ASSERT_OK(iter->status());
    } else if (c.setup != Setup::kLazy) {
      if (c.setup == Setup::kRefreshed) {
        ASSERT_OK(iter->Refresh());
      }
      iter->SeekToFirst();
      ASSERT_EQ(IterStatus(iter.get()), "foo->v");
    }
    if (c.setup == Setup::kCfDroppedAndHandleDestroyed) {
      other.reset(db_->NewIterator(ReadOptions(), cf));
      other->SeekToFirst();
      ASSERT_EQ(IterStatus(other.get()), "foo->v");
    }
    if (c.setup == Setup::kCfDropped ||
        c.setup == Setup::kCfDroppedAndHandleDestroyed) {
      ASSERT_OK(db_->DropColumnFamily(cf));
    }
    if (c.setup == Setup::kHandleDestroyed ||
        c.setup == Setup::kCfDroppedAndHandleDestroyed) {
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
      cf = nullptr;
    }

    std::promise<void> destroyed;
    const bool destroyed_while_held = RunWhileHoldingDBMutex(
        dbfull(),
        [&] {
          iter.reset();
          destroyed.set_value();
        },
        destroyed.get_future());
    ASSERT_TRUE(destroyed_while_held);

    other.reset();
    if (cf != nullptr) {
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  }
}

// An iterator keeps its column family allocated only through the SuperVersion
// it pins. Refresh must keep working after the column family is dropped and
// its last handle destroyed, both when the iterator pins an older SuperVersion
// (a flush installed a newer one before the drop) and when it pins the
// installed one. In the second case, destroying the last handle releases the
// installed SuperVersion and the thread-local SuperVersion cache while the
// iterator still reads the column family. The explicit-refresh cases refresh
// twice, so the second refresh starts from that state. The auto-refresh cases
// refresh once, in the first scan, and the second scan checks that the
// iterator stays current.
//
// Explicit refreshes see the writes made after the iterator was created. With
// the installed SuperVersion, a refresh keeps the iterator in place if the
// memtable already had a range deletion when the iterator built its internal
// iterator, and rebuilds it if the range deletion is new to the memtable or
// the memtable does not support tailing iteration. A DB iterator builds its
// internal iterator at its first use: a prepared or positioned iterator builds
// it before the writes below, and a lazy one in its first refresh, after them,
// so a lazy iterator already holds the new range deletion. The lazy row that
// must rebuild therefore uses a memtable without tailing iterator support.
// Auto-refresh moves the iterator to the newer SuperVersion but keeps reading
// the original snapshot.
TEST_P(DBIteratorTest, RefreshAfterCfDropAndHandleDestroy) {
  enum class Init { kLazy, kPrepared, kPositioned };
  enum class Refresh { kRefresh, kRefreshWithSnapshot, kAutoRefresh };
  struct Case {
    const char* name;
    Init init;
    bool flush_before_drop;
    Refresh refresh;
    // A memtable without tailing iterator support.
    bool sorted_hash_memtable;
    bool ignore_range_deletions;
    bool range_del_before_iter;
  };
  const std::vector<Case> cases = {
      {.name = "installed sv, lazy, sorted hash memtable",
       .init = Init::kLazy,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = true,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "installed sv, prepared",
       .init = Init::kPrepared,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "installed sv, positioned",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "installed sv, ignore range deletions",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = true,
       .range_del_before_iter = false},
      {.name = "installed sv, refresh with snapshot",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefreshWithSnapshot,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "installed sv, sorted hash memtable",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = true,
       .ignore_range_deletions = false,
       .range_del_before_iter = true},
      {.name = "installed sv, in place, lazy",
       .init = Init::kLazy,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = true},
      {.name = "installed sv, in place, positioned",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = true},
      {.name = "installed sv, in place, refresh with snapshot",
       .init = Init::kPositioned,
       .flush_before_drop = false,
       .refresh = Refresh::kRefreshWithSnapshot,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = true},
      {.name = "older sv, lazy",
       .init = Init::kLazy,
       .flush_before_drop = true,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "older sv, prepared",
       .init = Init::kPrepared,
       .flush_before_drop = true,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "older sv, positioned",
       .init = Init::kPositioned,
       .flush_before_drop = true,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "older sv, ignore range deletions",
       .init = Init::kPositioned,
       .flush_before_drop = true,
       .refresh = Refresh::kRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = true,
       .range_del_before_iter = false},
      {.name = "older sv, refresh with snapshot, sorted hash memtable",
       .init = Init::kPositioned,
       .flush_before_drop = true,
       .refresh = Refresh::kRefreshWithSnapshot,
       .sorted_hash_memtable = true,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "older sv, auto refresh, lazy",
       .init = Init::kLazy,
       .flush_before_drop = true,
       .refresh = Refresh::kAutoRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
      {.name = "older sv, auto refresh, positioned",
       .init = Init::kPositioned,
       .flush_before_drop = true,
       .refresh = Refresh::kAutoRefresh,
       .sorted_hash_memtable = false,
       .ignore_range_deletions = false,
       .range_del_before_iter = false},
  };

  const Options options = CurrentOptions();
  for (size_t i = 0; i < cases.size(); ++i) {
    const Case& c = cases[i];
    SCOPED_TRACE(c.name);
    ColumnFamilyOptions cf_options(options);
    if (c.sorted_hash_memtable) {
      cf_options.memtable_factory.reset(NewSortedHashRepFactory(16));
    }
    ColumnFamilyHandle* cf = nullptr;
    ASSERT_OK(
        db_->CreateColumnFamily(cf_options, "cf" + std::to_string(i), &cf));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "1"));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "b", "1"));
    if (c.range_del_before_iter) {
      // Covers no key.
      ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "x", "y"));
    }

    ReadOptions ro;
    ro.ignore_range_deletions = c.ignore_range_deletions;
    const Snapshot* snapshot = nullptr;
    if (c.refresh == Refresh::kAutoRefresh) {
      snapshot = db_->GetSnapshot();
      ro.snapshot = snapshot;
      ro.auto_refresh_iterator_with_snapshot = true;
    }
    std::unique_ptr<Iterator> iter(NewIterator(ro, cf));
    if (c.init == Init::kPrepared) {
      MultiScanArgs scan_opts(BytewiseComparator());
      scan_opts.insert(Slice("a"));
      iter->Prepare(scan_opts);
      ASSERT_OK(iter->status());
    } else if (c.init == Init::kPositioned) {
      iter->SeekToFirst();
      ASSERT_EQ(IterStatus(iter.get()), "a->1");
    }

    // Writes the iterator does not see until it refreshes.
    ASSERT_OK(db_->Put(WriteOptions(), cf, "c", "2"));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "a", "b"));
    if (c.flush_before_drop) {
      ASSERT_OK(db_->Flush(FlushOptions(), cf));
    }
    if (c.refresh == Refresh::kRefreshWithSnapshot) {
      snapshot = db_->GetSnapshot();
    }
    ASSERT_OK(db_->DropColumnFamily(cf));
    uint64_t installed_sv_number = 0;
    ASSERT_TRUE(db_->GetIntProperty(
        cf, DB::Properties::kCurrentSuperVersionNumber, &installed_sv_number));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    std::string iter_sv_number;
    if (c.refresh == Refresh::kAutoRefresh) {
      ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                  &iter_sv_number));
      ASSERT_NE(iter_sv_number, std::to_string(installed_sv_number));
    }

    std::string expected;
    if (c.refresh == Refresh::kAutoRefresh) {
      expected = "a->1;b->1;";
    } else if (c.ignore_range_deletions && !c.flush_before_drop) {
      // The iterator ignores the range deletion, and an in-place refresh does
      // not reload the memtable range tombstones, so key a stays visible
      // unless a flush already dropped it.
      expected = "a->1;b->1;c->2;";
    } else {
      expected = "b->1;c->2;";
    }
    for (int round = 0; round < 2; ++round) {
      SCOPED_TRACE("refresh " + std::to_string(round));
      if (c.refresh == Refresh::kRefresh) {
        ASSERT_OK(iter->Refresh());
      } else if (c.refresh == Refresh::kRefreshWithSnapshot) {
        ASSERT_OK(iter->Refresh(snapshot));
      }
      ASSERT_EQ(ReadAllEntries(iter.get()), expected);
      ASSERT_OK(iter->status());
      // For auto-refresh, the first scan refreshes the iterator, and the
      // second one finds it current.
      ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                  &iter_sv_number));
      ASSERT_EQ(iter_sv_number, std::to_string(installed_sv_number));
    }
    iter.reset();
    if (snapshot != nullptr) {
      db_->ReleaseSnapshot(snapshot);
    }
  }
}

// The column family is dropped and its last handle destroyed while a refresh
// that rebuilds the iterator holds the thread-local SuperVersion. The refresh
// must keep the thread-local SuperVersion cache from being released under it.
// The next refresh then runs in the state where no SuperVersion is installed.
TEST_P(DBIteratorTest, RefreshWhileCfDroppedAndHandleDestroyed) {
  ColumnFamilyOptions cf_options(CurrentOptions());
  // A memtable without tailing iterator support makes every refresh rebuild.
  cf_options.memtable_factory.reset(NewSortedHashRepFactory(16));
  ColumnFamilyHandle* cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(cf_options, "pikachu", &cf));
  ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "1"));

  std::unique_ptr<Iterator> iter(NewIterator(ReadOptions(), cf));
  iter->SeekToFirst();
  ASSERT_EQ(IterStatus(iter.get()), "a->1");
  ASSERT_OK(db_->Put(WriteOptions(), cf, "b", "2"));

  const std::thread::id test_thread = std::this_thread::get_id();
  bool armed = true;
  int drops = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ColumnFamilyData::GetReferencedSuperVersion:ThreadLocalInUse",
      [&](void* arg) {
        // armed is read only by the test thread.
        if (std::this_thread::get_id() != test_thread || !armed ||
            static_cast<ColumnFamilyData*>(arg)->GetName() != "pikachu") {
          return;
        }
        armed = false;
        ++drops;
        ASSERT_OK(db_->DropColumnFamily(cf));
        ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(iter->Refresh());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(drops, 1);

  for (int round = 0; round < 2; ++round) {
    SCOPED_TRACE("refresh " + std::to_string(round));
    if (round > 0) {
      ASSERT_OK(iter->Refresh());
    }
    ASSERT_EQ(ReadAllEntries(iter.get()), "a->1;b->2;");
    ASSERT_OK(iter->status());
  }
}

// An in-place refresh reads only the SuperVersion the iterator pins, so it
// completes while another thread holds the DB mutex. That includes a column
// family that was dropped and whose last handle was destroyed, which has no
// installed SuperVersion and no thread-local SuperVersion cache left.
TEST_P(DBIteratorTest, RefreshInPlaceDoesNotWaitForDBMutex) {
  for (bool drop : {false, true}) {
    SCOPED_TRACE(drop ? "cf dropped and handle destroyed" : "live cf");
    ColumnFamilyHandle* cf = nullptr;
    ASSERT_OK(db_->CreateColumnFamily(CurrentOptions(),
                                      drop ? "dropped" : "live", &cf));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "1"));
    // A range deletion in the memtable before the iterator is created makes
    // the in-place refresh reload the memtable range tombstones.
    ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "x", "y"));
    std::unique_ptr<Iterator> iter(NewIterator(ReadOptions(), cf));
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter.get()), "a->1");
    std::string sv_number_before;
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                &sv_number_before));

    // A memtable write leaves the SuperVersion unchanged.
    ASSERT_OK(db_->Put(WriteOptions(), cf, "b", "2"));
    if (drop) {
      ASSERT_OK(db_->DropColumnFamily(cf));
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
      cf = nullptr;
    }

    std::promise<void> refreshed;
    Status refresh_status;
    const bool refreshed_while_held = RunWhileHoldingDBMutex(
        dbfull(),
        [&] {
          refresh_status = iter->Refresh();
          refreshed.set_value();
        },
        refreshed.get_future());
    ASSERT_TRUE(refreshed_while_held);
    ASSERT_OK(refresh_status);

    ASSERT_EQ(ReadAllEntries(iter.get()), "a->1;b->2;");
    ASSERT_OK(iter->status());
    std::string sv_number_after;
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                &sv_number_after));
    ASSERT_EQ(sv_number_after, sv_number_before);
    iter.reset();
    if (cf != nullptr) {
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  }
}

// A refresh that rebuilds the iterator returns the error of the new internal
// iterator. On a dropped column family whose last handle is destroyed, the
// SuperVersion that keeps the column family allocated must stay pinned through
// failed builds, at lazy initialization and at refresh, so that a later refresh
// can still rebuild the iterator. The memtable has no tailing iterator
// support, so every refresh rebuilds.
TEST_F(DBIteratorBaseTest, RefreshReturnsInternalIteratorError) {
  for (bool drop : {false, true}) {
    SCOPED_TRACE(drop ? "cf dropped and handle destroyed" : "live cf");
    ColumnFamilyOptions cf_options(CurrentOptions());
    cf_options.memtable_factory.reset(NewSortedHashRepFactory(16));
    ColumnFamilyHandle* cf = nullptr;
    ASSERT_OK(
        db_->CreateColumnFamily(cf_options, drop ? "dropped" : "live", &cf));
    ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", "v"));
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cf));
    if (drop) {
      ASSERT_OK(db_->DropColumnFamily(cf));
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
      cf = nullptr;
    }

    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::NewInternalIterator:StatusCallback", [](void* arg) {
          *static_cast<Status*>(arg) = Status::IOError("injected");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(iter->status().code(), Status::kIOError);
    ASSERT_EQ(iter->Refresh().code(), Status::kIOError);
    ASSERT_EQ(iter->status().code(), Status::kIOError);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    ASSERT_OK(iter->Refresh());
    ASSERT_EQ(ReadAllEntries(iter.get()), "foo->v;");
    ASSERT_OK(iter->status());
    iter.reset();
    if (cf != nullptr) {
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  }
}

// A refresh after a failed rebuild rebuilds the iterator again, also when the
// SuperVersion did not change. The default skip-list memtable lets a refresh
// with the same SuperVersion keep the iterator in place, which would keep the
// error of the failed rebuild.
TEST_F(DBIteratorBaseTest, RefreshAfterFailedRebuildRecovers) {
  ASSERT_OK(Put("foo", "v"));
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  ASSERT_EQ(ReadAllEntries(iter.get()), "foo->v;");
  ASSERT_OK(iter->status());

  // A flush installs a new SuperVersion, so the next refresh rebuilds.
  ASSERT_OK(Flush());
  // Each rebuild builds a new internal iterator, which runs this callback.
  bool inject = true;
  int rebuilds = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::NewInternalIterator:StatusCallback", [&](void* arg) {
        ++rebuilds;
        if (inject) {
          *static_cast<Status*>(arg) = Status::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(iter->Refresh().code(), Status::kIOError);
  ASSERT_EQ(iter->status().code(), Status::kIOError);
  ASSERT_EQ(rebuilds, 1);

  // The SuperVersion is the same as at the failed rebuild, and the refresh
  // rebuilds the iterator again.
  inject = false;
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(rebuilds, 2);
  ASSERT_OK(iter->status());
  ASSERT_EQ(ReadAllEntries(iter.get()), "foo->v;");

  // A later refresh with the same SuperVersion stays in place, with no
  // rebuild, and sees a new write.
  ASSERT_OK(Put("goo", "w"));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(rebuilds, 2);
  ASSERT_EQ(ReadAllEntries(iter.get()), "foo->v;goo->w;");
  ASSERT_OK(iter->status());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// A refresh that keeps the SuperVersion keeps the iterator in place, and with
// it the scan options of an earlier Prepare(). That includes a column family
// that was dropped and whose last handle was destroyed, which has no installed
// SuperVersion left.
TEST_P(DBIteratorTest, RefreshWithSameSuperVersionKeepsPreparedScan) {
  for (bool drop : {false, true}) {
    SCOPED_TRACE(drop ? "cf dropped and handle destroyed" : "live cf");
    ColumnFamilyHandle* cf = nullptr;
    ASSERT_OK(db_->CreateColumnFamily(CurrentOptions(),
                                      drop ? "dropped" : "live", &cf));
    for (const char* key : {"a", "b", "d"}) {
      ASSERT_OK(db_->Put(WriteOptions(), cf, key, "1"));
    }
    ASSERT_OK(db_->Flush(FlushOptions(), cf));
    // Prepare() keeps the memtable in the iterator only if it overlaps a
    // prepared range.
    ASSERT_OK(db_->Put(WriteOptions(), cf, "c", "1"));

    Slice upper_bound("b");
    ReadOptions ro;
    ro.iterate_upper_bound = &upper_bound;
    std::unique_ptr<Iterator> iter(NewIterator(ro, cf));
    MultiScanArgs scan_opts(BytewiseComparator());
    scan_opts.insert(Slice("a"), Slice("b"));
    scan_opts.insert(Slice("c"), Slice("d"));
    iter->Prepare(scan_opts);
    ASSERT_OK(iter->status());
    iter->Seek("a");
    ASSERT_EQ(ReadToEnd(iter.get()), "a->1;");
    ASSERT_OK(iter->status());

    // A memtable write leaves the SuperVersion unchanged.
    ASSERT_OK(db_->Put(WriteOptions(), cf, "c1", "2"));
    if (drop) {
      ASSERT_OK(db_->DropColumnFamily(cf));
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
      cf = nullptr;
    }
    ASSERT_OK(iter->Refresh());

    // The prepared scan still checks the bound of its next range.
    upper_bound = "e";
    iter->Seek("c");
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(iter->status().code(), Status::kInvalidArgument);
    // That error comes from DBIter, not from the internal iterator, so a
    // refresh with the same SuperVersion stays in place and keeps the
    // prepared scan, which still rejects the wrong bound.
    ASSERT_OK(iter->Refresh());
    iter->Seek("c");
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(iter->status().code(), Status::kInvalidArgument);

    upper_bound = "d";
    iter->Seek("c");
    ASSERT_EQ(ReadToEnd(iter.get()), "c->1;c1->2;");
    ASSERT_OK(iter->status());
    iter.reset();
    if (cf != nullptr) {
      ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    }
  }
}

// Destroying the last iterator on a dropped column family whose handles are
// destroyed frees the column family, and with it the blob cache when the
// column family options held its last reference. The blob values the iterator
// still pins, as a plain value or as resolved entity columns, must be released
// before that.
TEST_F(DBIteratorBaseTest, IteratorDestroyAfterCfDropReleasesPinnedBlob) {
  const std::string blob_value(64, 'x');
  for (bool entity : {false, true}) {
    SCOPED_TRACE(entity ? "entity" : "plain value");
    ColumnFamilyHandle* cf = nullptr;
    {
      ColumnFamilyOptions cf_options(CurrentOptions());
      cf_options.enable_blob_files = true;
      cf_options.min_blob_size = 0;
      cf_options.blob_cache = NewLRUCache(1 << 20);
      ASSERT_OK(db_->CreateColumnFamily(cf_options, entity ? "entity" : "plain",
                                        &cf));
    }
    const WideColumns columns{{"col", blob_value}};
    if (entity) {
      ASSERT_OK(db_->PutEntity(WriteOptions(), cf, "foo", columns));
    } else {
      ASSERT_OK(db_->Put(WriteOptions(), cf, "foo", blob_value));
    }
    ASSERT_OK(db_->Flush(FlushOptions(), cf));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cf));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    if (entity) {
      ASSERT_EQ(iter->columns(), columns);
    } else {
      ASSERT_EQ(iter->value(), blob_value);
    }

    ASSERT_OK(db_->DropColumnFamily(cf));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(cf));
    iter.reset();
  }
}

// SetOptions not defined in ROCKSDB LITE
TEST_P(DBIteratorTest, DBIteratorBoundTest) {
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;

  options.prefix_extractor = nullptr;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "0"));
  ASSERT_OK(Put("foo", "bar"));
  ASSERT_OK(Put("foo1", "bar1"));
  ASSERT_OK(Put("g1", "0"));

  // testing basic case with no iterate_upper_bound and no prefix_extractor
  {
    ReadOptions ro;
    ro.iterate_upper_bound = nullptr;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("foo");

    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo")), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo1")), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("g1")), 0);

    iter->SeekForPrev("g1");

    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("g1")), 0);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo1")), 0);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo")), 0);
  }

  // testing iterate_upper_bound and forward iterator
  // to make sure it stops at bound
  {
    ReadOptions ro;
    // iterate_upper_bound points beyond the last expected entry
    Slice prefix("foo2");
    ro.iterate_upper_bound = &prefix;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("foo");

    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo")), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(("foo1")), 0);

    iter->Next();
    // should stop here...
    ASSERT_TRUE(!iter->Valid());
  }
  // Testing SeekToLast with iterate_upper_bound set
  {
    ReadOptions ro;

    Slice prefix("foo");
    ro.iterate_upper_bound = &prefix;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("a")), 0);
  }

  // prefix is the first letter of the key
  ASSERT_OK(dbfull()->SetOptions({{"prefix_extractor", "fixed:1"}}));
  ASSERT_OK(Put("a", "0"));
  ASSERT_OK(Put("foo", "bar"));
  ASSERT_OK(Put("foo1", "bar1"));
  ASSERT_OK(Put("g1", "0"));

  // testing with iterate_upper_bound and prefix_extractor
  // Seek target and iterate_upper_bound are not is same prefix
  // This should be an error
  {
    ReadOptions ro;
    Slice upper_bound("g");
    ro.iterate_upper_bound = &upper_bound;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("foo");

    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("foo", iter->key().ToString());

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("foo1", iter->key().ToString());

    iter->Next();
    ASSERT_TRUE(!iter->Valid());
  }

  // testing that iterate_upper_bound prevents iterating over deleted items
  // if the bound has already reached
  {
    options.prefix_extractor = nullptr;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "0"));
    ASSERT_OK(Put("b", "0"));
    ASSERT_OK(Put("b1", "0"));
    ASSERT_OK(Put("c", "0"));
    ASSERT_OK(Put("d", "0"));
    ASSERT_OK(Put("e", "0"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Delete("d"));

    // base case with no bound
    ReadOptions ro;
    ro.iterate_upper_bound = nullptr;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("b")), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(("b1")), 0);

    get_perf_context()->Reset();
    iter->Next();

    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(
        static_cast<int>(get_perf_context()->internal_delete_skipped_count), 2);

    // now testing with iterate_bound
    Slice prefix("c");
    ro.iterate_upper_bound = &prefix;

    iter.reset(NewIterator(ro));

    get_perf_context()->Reset();

    iter->Seek("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("b")), 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(("b1")), 0);

    iter->Next();
    // the iteration should stop as soon as the bound key is reached
    // even though the key is deleted
    // hence internal_delete_skipped_count should be 0
    ASSERT_TRUE(!iter->Valid());
    ASSERT_EQ(
        static_cast<int>(get_perf_context()->internal_delete_skipped_count), 0);
  }
}

TEST_P(DBIteratorTest, DBIteratorBoundMultiSeek) {
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  options.prefix_extractor = nullptr;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "0"));
  ASSERT_OK(Put("z", "0"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("foo1", "bar1"));
  ASSERT_OK(Put("foo2", "bar2"));
  ASSERT_OK(Put("foo3", "bar3"));
  ASSERT_OK(Put("foo4", "bar4"));

  {
    std::string up_str = "foo5";
    Slice up(up_str);
    ReadOptions ro;
    ro.iterate_upper_bound = &up;
    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("foo1");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo1")), 0);

    uint64_t prev_block_cache_hit =
        TestGetTickerCount(options, BLOCK_CACHE_HIT);
    uint64_t prev_block_cache_miss =
        TestGetTickerCount(options, BLOCK_CACHE_MISS);

    ASSERT_GT(prev_block_cache_hit + prev_block_cache_miss, 0);

    iter->Seek("foo4");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo4")), 0);
    ASSERT_EQ(prev_block_cache_hit,
              TestGetTickerCount(options, BLOCK_CACHE_HIT));
    ASSERT_EQ(prev_block_cache_miss,
              TestGetTickerCount(options, BLOCK_CACHE_MISS));

    iter->Seek("foo2");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo2")), 0);
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo3")), 0);
    ASSERT_EQ(prev_block_cache_hit,
              TestGetTickerCount(options, BLOCK_CACHE_HIT));
    ASSERT_EQ(prev_block_cache_miss,
              TestGetTickerCount(options, BLOCK_CACHE_MISS));
  }
}

TEST_P(DBIteratorTest, DBIteratorBoundOptimizationTest) {
  for (auto format_version : {2, 3, 4}) {
    int upper_bound_hits = 0;
    Options options = CurrentOptions();
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTableIterator:out_of_bound",
        [&upper_bound_hits](void*) { upper_bound_hits++; });
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
    options.env = env_;
    options.create_if_missing = true;
    options.prefix_extractor = nullptr;
    BlockBasedTableOptions table_options;
    table_options.format_version = format_version;
    table_options.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));

    DestroyAndReopen(options);
    ASSERT_OK(Put("foo1", "bar1"));
    ASSERT_OK(Put("foo2", "bar2"));
    ASSERT_OK(Put("foo4", "bar4"));
    ASSERT_OK(Flush());

    Slice ub("foo3");
    ReadOptions ro;
    ro.iterate_upper_bound = &ub;

    std::unique_ptr<Iterator> iter(NewIterator(ro));

    iter->Seek("foo");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo1")), 0);
    ASSERT_EQ(upper_bound_hits, 0);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().compare(Slice("foo2")), 0);
    ASSERT_EQ(upper_bound_hits, 0);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(upper_bound_hits, 1);
  }
}

// Enable kBinarySearchWithFirstKey, do some iterator operations and check that
// they don't do unnecessary block reads.
TEST_P(DBIteratorTest, IndexWithFirstKey) {
  for (int tailing = 0; tailing < 2; ++tailing) {
    SCOPED_TRACE("tailing = " + std::to_string(tailing));
    Options options = CurrentOptions();
    options.env = env_;
    options.create_if_missing = true;
    options.prefix_extractor = nullptr;
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
    Statistics* stats = options.statistics.get();
    BlockBasedTableOptions table_options;
    table_options.index_type =
        BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
    table_options.index_shortening =
        BlockBasedTableOptions::IndexShorteningMode::kNoShortening;
    table_options.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    table_options.block_cache =
        NewLRUCache(8000);  // fits all blocks and their cache metadata overhead
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));

    DestroyAndReopen(options);
    ASSERT_OK(Merge("a1", "x1"));
    ASSERT_OK(Merge("b1", "y1"));
    ASSERT_OK(Merge("c0", "z1"));
    ASSERT_OK(Flush());
    ASSERT_OK(Merge("a2", "x2"));
    ASSERT_OK(Merge("b2", "y2"));
    ASSERT_OK(Merge("c0", "z2"));
    ASSERT_OK(Flush());
    ASSERT_OK(Merge("a3", "x3"));
    ASSERT_OK(Merge("b3", "y3"));
    ASSERT_OK(Merge("c3", "z3"));
    ASSERT_OK(Flush());

    // Block cache is not important for this test.
    // We use BLOCK_CACHE_DATA_* counters just because they're the most readily
    // available way of counting block accesses.

    ReadOptions ropt;
    ropt.tailing = tailing;
    std::unique_ptr<Iterator> iter(NewIterator(ropt));

    ropt.read_tier = ReadTier::kBlockCacheTier;
    std::unique_ptr<Iterator> nonblocking_iter(NewIterator(ropt));

    iter->Seek("b10");
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ("b2", iter->key().ToString());
    EXPECT_EQ("y2", iter->value().ToString());
    EXPECT_EQ(1, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));

    // The cache-only iterator should succeed too, using the blocks pulled into
    // the cache by the previous iterator.
    nonblocking_iter->Seek("b10");
    ASSERT_TRUE(nonblocking_iter->Valid());
    EXPECT_EQ("b2", nonblocking_iter->key().ToString());
    EXPECT_EQ("y2", nonblocking_iter->value().ToString());
    EXPECT_EQ(1, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

    // ... but it shouldn't be able to step forward since the next block is
    // not in cache yet.
    nonblocking_iter->Next();
    ASSERT_FALSE(nonblocking_iter->Valid());
    ASSERT_TRUE(nonblocking_iter->status().IsIncomplete());

    // ... nor should a seek to the next key succeed.
    nonblocking_iter->Seek("b20");
    ASSERT_FALSE(nonblocking_iter->Valid());
    ASSERT_TRUE(nonblocking_iter->status().IsIncomplete());

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ("b3", iter->key().ToString());
    EXPECT_EQ("y3", iter->value().ToString());
    EXPECT_EQ(4, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
    EXPECT_EQ(1, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

    // After the blocking iterator loaded the next block, the nonblocking
    // iterator's seek should succeed.
    nonblocking_iter->Seek("b20");
    ASSERT_TRUE(nonblocking_iter->Valid());
    EXPECT_EQ("b3", nonblocking_iter->key().ToString());
    EXPECT_EQ("y3", nonblocking_iter->value().ToString());
    EXPECT_EQ(2, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

    iter->Seek("c0");
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ("c0", iter->key().ToString());
    EXPECT_EQ("z1,z2", iter->value().ToString());
    EXPECT_EQ(2, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));
    EXPECT_EQ(6, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ("c3", iter->key().ToString());
    EXPECT_EQ("z3", iter->value().ToString());
    EXPECT_EQ(2, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));
    EXPECT_EQ(7, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));

    iter.reset();

    // Enable iterate_upper_bound and check that iterator is not trying to read
    // blocks that are fully above upper bound.
    std::string ub = "b3";
    Slice ub_slice(ub);
    ropt.iterate_upper_bound = &ub_slice;
    iter.reset(NewIterator(ropt));

    iter->Seek("b2");
    ASSERT_TRUE(iter->Valid());
    EXPECT_EQ("b2", iter->key().ToString());
    EXPECT_EQ("y2", iter->value().ToString());
    EXPECT_EQ(3, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));
    EXPECT_EQ(7, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    EXPECT_EQ(3, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));
    EXPECT_EQ(7, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
  }
}

TEST_P(DBIteratorTest, IndexWithFirstKeyGet) {
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.prefix_extractor = nullptr;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  Statistics* stats = options.statistics.get();
  BlockBasedTableOptions table_options;
  table_options.index_type =
      BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
  table_options.index_shortening =
      BlockBasedTableOptions::IndexShorteningMode::kNoShortening;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(1000);  // fits all blocks
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));

  DestroyAndReopen(options);
  ASSERT_OK(Merge("a", "x1"));
  ASSERT_OK(Merge("c", "y1"));
  ASSERT_OK(Merge("e", "z1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Merge("c", "y2"));
  ASSERT_OK(Merge("e", "z2"));
  ASSERT_OK(Flush());

  // Get() between blocks shouldn't read any blocks.
  ASSERT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ(0, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
  EXPECT_EQ(0, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

  // Get() of an existing key shouldn't read any unnecessary blocks when there's
  // only one key per block.

  ASSERT_EQ("y1,y2", Get("c"));
  EXPECT_EQ(2, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
  EXPECT_EQ(0, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

  ASSERT_EQ("x1", Get("a"));
  EXPECT_EQ(3, stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
  EXPECT_EQ(0, stats->getTickerCount(BLOCK_CACHE_DATA_HIT));

  EXPECT_EQ(std::vector<std::string>({"NOT_FOUND", "z1,z2"}),
            MultiGet({"b", "e"}));
}

// TODO(3.13): fix the issue of Seek() + Prev() which might not necessary
//             return the biggest key which is smaller than the seek key.
TEST_P(DBIteratorTest, PrevAfterAndNextAfterMerge) {
  Options options;
  options.create_if_missing = true;
  options.merge_operator = MergeOperators::CreatePutOperator();
  options.env = env_;
  DestroyAndReopen(options);

  // write three entries with different keys using Merge()
  WriteOptions wopts;
  ASSERT_OK(db_->Merge(wopts, "1", "data1"));
  ASSERT_OK(db_->Merge(wopts, "2", "data2"));
  ASSERT_OK(db_->Merge(wopts, "3", "data3"));

  std::unique_ptr<Iterator> it(NewIterator(ReadOptions()));

  it->Seek("2");
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("2", it->key().ToString());

  it->Prev();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("1", it->key().ToString());

  it->SeekForPrev("1");
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("1", it->key().ToString());

  it->Next();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("2", it->key().ToString());
}

class DBIteratorTestForPinnedData : public DBIteratorTest {
 public:
  enum TestConfig {
    NORMAL,
    CLOSE_AND_OPEN,
    COMPACT_BEFORE_READ,
    FLUSH_EVERY_1000,
    MAX
  };
  DBIteratorTestForPinnedData() : DBIteratorTest() {}
  void PinnedDataIteratorRandomized(TestConfig run_config) {
    // Generate Random data
    Random rnd(301);

    int puts = 100000;
    int key_pool = static_cast<int>(puts * 0.7);
    int key_size = 100;
    int val_size = 1000;
    int seeks_percentage = 20;   // 20% of keys will be used to test seek()
    int delete_percentage = 20;  // 20% of keys will be deleted
    int merge_percentage = 20;   // 20% of keys will be added using Merge()

    Options options = CurrentOptions();
    BlockBasedTableOptions table_options;
    table_options.use_delta_encoding = false;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options.merge_operator = MergeOperators::CreatePutOperator();
    DestroyAndReopen(options);

    std::vector<std::string> generated_keys(key_pool);
    for (int i = 0; i < key_pool; i++) {
      generated_keys[i] = rnd.RandomString(key_size);
    }

    std::map<std::string, std::string> true_data;
    std::vector<std::string> random_keys;
    std::vector<std::string> deleted_keys;
    for (int i = 0; i < puts; i++) {
      auto& k = generated_keys[rnd.Next() % key_pool];
      auto v = rnd.RandomString(val_size);

      // Insert data to true_data map and to DB
      true_data[k] = v;
      if (rnd.PercentTrue(merge_percentage)) {
        ASSERT_OK(db_->Merge(WriteOptions(), k, v));
      } else {
        ASSERT_OK(Put(k, v));
      }

      // Pick random keys to be used to test Seek()
      if (rnd.PercentTrue(seeks_percentage)) {
        random_keys.push_back(k);
      }

      // Delete some random keys
      if (rnd.PercentTrue(delete_percentage)) {
        deleted_keys.push_back(k);
        true_data.erase(k);
        ASSERT_OK(Delete(k));
      }

      if (run_config == TestConfig::FLUSH_EVERY_1000) {
        if (i && i % 1000 == 0) {
          ASSERT_OK(Flush());
        }
      }
    }

    if (run_config == TestConfig::CLOSE_AND_OPEN) {
      Close();
      Reopen(options);
    } else if (run_config == TestConfig::COMPACT_BEFORE_READ) {
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
    }

    ReadOptions ro;
    ro.pin_data = true;
    auto iter = NewIterator(ro);

    {
      // Test Seek to random keys
      std::vector<Slice> keys_slices;
      std::vector<std::string> true_keys;
      for (auto& k : random_keys) {
        iter->Seek(k);
        if (!iter->Valid()) {
          ASSERT_EQ(true_data.lower_bound(k), true_data.end());
          continue;
        }
        std::string prop_value;
        ASSERT_OK(
            iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
        ASSERT_EQ("1", prop_value);
        keys_slices.push_back(iter->key());
        true_keys.push_back(true_data.lower_bound(k)->first);
      }

      for (size_t i = 0; i < keys_slices.size(); i++) {
        ASSERT_EQ(keys_slices[i].ToString(), true_keys[i]);
      }
    }

    {
      // Test SeekForPrev to random keys
      std::vector<Slice> keys_slices;
      std::vector<std::string> true_keys;
      for (auto& k : random_keys) {
        iter->SeekForPrev(k);
        if (!iter->Valid()) {
          ASSERT_EQ(true_data.upper_bound(k), true_data.begin());
          continue;
        }
        std::string prop_value;
        ASSERT_OK(
            iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
        ASSERT_EQ("1", prop_value);
        keys_slices.push_back(iter->key());
        true_keys.push_back((--true_data.upper_bound(k))->first);
      }

      for (size_t i = 0; i < keys_slices.size(); i++) {
        ASSERT_EQ(keys_slices[i].ToString(), true_keys[i]);
      }
    }

    {
      // Test iterating all data forward
      std::vector<Slice> all_keys;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        std::string prop_value;
        ASSERT_OK(
            iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
        ASSERT_EQ("1", prop_value);
        all_keys.push_back(iter->key());
      }
      ASSERT_EQ(all_keys.size(), true_data.size());

      // Verify that all keys slices are valid
      auto data_iter = true_data.begin();
      for (size_t i = 0; i < all_keys.size(); i++) {
        ASSERT_EQ(all_keys[i].ToString(), data_iter->first);
        data_iter++;
      }
    }

    {
      // Test iterating all data backward
      std::vector<Slice> all_keys;
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        std::string prop_value;
        ASSERT_OK(
            iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
        ASSERT_EQ("1", prop_value);
        all_keys.push_back(iter->key());
      }
      ASSERT_OK(iter->status());
      ASSERT_EQ(all_keys.size(), true_data.size());

      // Verify that all keys slices are valid (backward)
      auto data_iter = true_data.rbegin();
      for (size_t i = 0; i < all_keys.size(); i++) {
        ASSERT_EQ(all_keys[i].ToString(), data_iter->first);
        data_iter++;
      }
    }

    delete iter;
  }
};

#if !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)
TEST_P(DBIteratorTestForPinnedData, PinnedDataIteratorRandomizedNormal) {
  PinnedDataIteratorRandomized(TestConfig::NORMAL);
}
#endif  // !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)

TEST_P(DBIteratorTestForPinnedData, PinnedDataIteratorRandomizedCLoseAndOpen) {
  PinnedDataIteratorRandomized(TestConfig::CLOSE_AND_OPEN);
}

TEST_P(DBIteratorTestForPinnedData,
       PinnedDataIteratorRandomizedCompactBeforeRead) {
  PinnedDataIteratorRandomized(TestConfig::COMPACT_BEFORE_READ);
}

TEST_P(DBIteratorTestForPinnedData, PinnedDataIteratorRandomizedFlush) {
  PinnedDataIteratorRandomized(TestConfig::FLUSH_EVERY_1000);
}

INSTANTIATE_TEST_CASE_P(DBIteratorTestForPinnedDataInstance,
                        DBIteratorTestForPinnedData,
                        testing::Values(true, false));

TEST_P(DBIteratorTest, PinnedDataIteratorMultipleFiles) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.use_delta_encoding = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.disable_auto_compactions = true;
  options.write_buffer_size = 1024 * 1024 * 10;  // 10 Mb
  DestroyAndReopen(options);

  std::map<std::string, std::string> true_data;

  // Generate 4 sst files in L2
  Random rnd(301);
  for (int i = 1; i <= 1000; i++) {
    std::string k = Key(i * 3);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(Put(k, v));
    true_data[k] = v;
    if (i % 250 == 0) {
      ASSERT_OK(Flush());
    }
  }
  ASSERT_EQ(FilesPerLevel(0), "4");
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(FilesPerLevel(0), "0,4");

  // Generate 4 sst files in L0
  for (int i = 1; i <= 1000; i++) {
    std::string k = Key(i * 2);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(Put(k, v));
    true_data[k] = v;
    if (i % 250 == 0) {
      ASSERT_OK(Flush());
    }
  }
  ASSERT_EQ(FilesPerLevel(0), "4,4");

  // Add some keys/values in memtables
  for (int i = 1; i <= 1000; i++) {
    std::string k = Key(i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(Put(k, v));
    true_data[k] = v;
  }
  ASSERT_EQ(FilesPerLevel(0), "4,4");

  ReadOptions ro;
  ro.pin_data = true;
  auto iter = NewIterator(ro);

  std::vector<std::pair<Slice, Slice>> results;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    std::string prop_value;
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
    ASSERT_EQ("1", prop_value);
    ASSERT_OK(
        iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop_value));
    ASSERT_EQ("1", prop_value);
    results.emplace_back(iter->key(), iter->value());
  }

  ASSERT_EQ(results.size(), true_data.size());
  auto data_iter = true_data.begin();
  for (size_t i = 0; i < results.size(); i++, data_iter++) {
    auto& kv = results[i];
    ASSERT_EQ(kv.first, data_iter->first);
    ASSERT_EQ(kv.second, data_iter->second);
  }
  ASSERT_OK(iter->status());
  delete iter;
}

// The PinnedDataIteratorImmortalMmap* tests below are heavy (thousands of
// seeks plus full scans over a multi-level DB), so they are skipped under
// Valgrind like the neighbouring PinnedDataIteratorRandomized tests.
#if !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)
namespace {
// Forces TableReaderOptions::immortal, like a wrapping factory may do for a
// DB whose table files never go away.
class ImmortalTableFactory : public TableFactory {
 public:
  explicit ImmortalTableFactory(std::shared_ptr<TableFactory> inner)
      : inner_(std::move(inner)) {}
  const char* Name() const override { return "ImmortalTableFactory"; }
  using TableFactory::NewTableReader;
  Status NewTableReader(const ReadOptions& ro, const TableReaderOptions& tro,
                        std::unique_ptr<RandomAccessFileReader>&& file,
                        uint64_t file_size,
                        std::unique_ptr<TableReader>* table_reader,
                        bool prefetch_index_and_filter) const override {
    TableReaderOptions immortal_tro(tro);
    immortal_tro.immortal = true;
    return inner_->NewTableReader(ro, immortal_tro, std::move(file), file_size,
                                  table_reader, prefetch_index_and_filter);
  }
  TableBuilder* NewTableBuilder(const TableBuilderOptions& tbo,
                                WritableFileWriter* file) const override {
    return inner_->NewTableBuilder(tbo, file);
  }
  std::unique_ptr<TableFactory> Clone() const override {
    return std::make_unique<ImmortalTableFactory>(inner_->Clone());
  }

 private:
  std::shared_ptr<TableFactory> inner_;
};

// Uncompressed persistent cache keeping about half of the blocks. Blocks
// read back from it are heap-owned; the others keep coming from the file.
class UncompressedPersistentCache : public PersistentCache {
 public:
  Status Insert(const Slice& key, const char* data, size_t size) override {
    MutexLock l(&mu_);
    if (std::hash<std::string>()(key.ToString()) % 2 == 0) {
      data_[key.ToString()].assign(data, size);
    }
    return Status::OK();
  }
  Status Lookup(const Slice& key, std::unique_ptr<char[]>* data,
                size_t* size) override {
    MutexLock l(&mu_);
    auto it = data_.find(key.ToString());
    if (it == data_.end()) {
      return Status::NotFound();
    }
    data->reset(new char[it->second.size()]);
    memcpy(data->get(), it->second.data(), it->second.size());
    *size = it->second.size();
    return Status::OK();
  }
  bool IsCompressed() override { return false; }
  StatsType Stats() override { return StatsType(); }
  std::string GetPrintableOptions() const override { return ""; }
  uint64_t NewId() override { return next_id_++; }

 private:
  port::Mutex mu_;
  std::map<std::string, std::string> data_;
  std::atomic<uint64_t> next_id_{1};
};

// Shared setup of the PinnedDataIteratorImmortalMmap* tests.
constexpr int kImmortalKeys = 3000;
constexpr int kImmortalKeysPerFile = 100;
constexpr int kImmortalSeeks = 2000;
constexpr int kImmortalRangeDelBegin = 1500;
constexpr int kImmortalRangeDelEnd = 1560;

// Counts how LevelIterator disposes of the file iterators it leaves and how
// many data blocks BlockBasedTableIterator delegates to the
// PinnedIteratorsManager.
struct PinCounters {
  std::atomic<int> pinned_file_iters{0};
  std::atomic<int> dropped_file_iters{0};
  std::atomic<int> delegated_blocks{0};
  // Dropped iterators must never hold a cleanup (table cache handle).
  std::atomic<int> dropped_with_cleanups{0};

  PinCounters() {
    SyncPoint::GetInstance()->SetCallBack(
        "LevelIterator::SetFileIterator:PinIterator",
        [this](void*) { pinned_file_iters++; });
    SyncPoint::GetInstance()->SetCallBack(
        "LevelIterator::SetFileIterator:DeleteIterator", [this](void* arg) {
          if (arg != nullptr) {
            dropped_file_iters++;
            if (static_cast<InternalIterator*>(arg)->HasCleanups()) {
              dropped_with_cleanups++;
            }
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTableIterator::ResetDataIter:DelegateBlock",
        [this](void*) { delegated_blocks++; });
    SyncPoint::GetInstance()->EnableProcessing();
  }
  ~PinCounters() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
  void Reset() {
    pinned_file_iters = 0;
    dropped_file_iters = 0;
    delegated_blocks = 0;
    dropped_with_cleanups = 0;
  }
};

// Writes Key(0) .. Key(kImmortalKeys - 1) interleaved into L3, L2 and L1
// (key i goes to level (i % 3) + 1), several files per level, calling
// before_level(level) first, e.g. to reopen with other table options. One L1
// file also holds a range tombstone (within its own key range, so the files
// still move down without being compacted) that deletes keys of all three
// levels. true_data receives the surviving keys.
void WriteInterleavedLevels(DBTestBase* t, Random* rnd,
                            const std::function<void(int level)>& before_level,
                            std::map<std::string, std::string>* true_data) {
  for (int level = 3; level >= 1; level--) {
    before_level(level);
    for (int i = level - 1; i < kImmortalKeys; i += 3) {
      if (level == 1 && i == kImmortalRangeDelEnd) {
        ASSERT_OK(t->db_->DeleteRange(WriteOptions(),
                                      t->db_->DefaultColumnFamily(),
                                      DBTestBase::Key(kImmortalRangeDelBegin),
                                      DBTestBase::Key(kImmortalRangeDelEnd)));
        true_data->erase(
            true_data->lower_bound(DBTestBase::Key(kImmortalRangeDelBegin)),
            true_data->lower_bound(DBTestBase::Key(kImmortalRangeDelEnd)));
      }
      std::string k = DBTestBase::Key(i);
      std::string v = test::CompressibleString(rnd, 0.5, 100);
      ASSERT_OK(t->Put(k, v));
      (*true_data)[k] = v;
      if ((i / 3) % kImmortalKeysPerFile == kImmortalKeysPerFile - 1) {
        ASSERT_OK(t->Flush());
      }
    }
    ASSERT_OK(t->Flush());
    t->MoveFilesToLevel(level);
  }
  for (int level = 1; level <= 3; level++) {
    ASSERT_GT(t->NumTableFilesAtLevel(level), 4);
  }
  ASSERT_EQ(kImmortalKeys - (kImmortalRangeDelEnd - kImmortalRangeDelBegin),
            true_data->size());
}

// A key/value pair as the iterator returned it, plus copies to compare
// against after the iterator moved on (and, under ASan, to detect slices
// into freed memory). Unpinned keys live in DBIter's buffer and are not
// saved; values are always pinned.
struct SavedEntry {
  Slice key, value;
  std::string key_copy, value_copy;
};

// Checks the iterator's current entry against true_data and the expected
// is-key-pinned property (nullptr: varies by block), then saves it.
// Forward steps also check is-value-pinned.
void CheckAndSave(Iterator* iter,
                  const std::map<std::string, std::string>& true_data,
                  const char* expected_keys_pinned, bool forward,
                  std::vector<SavedEntry>* saved) {
  ASSERT_TRUE(iter->Valid());
  std::string prop;
  ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop));
  if (expected_keys_pinned != nullptr) {
    ASSERT_EQ(expected_keys_pinned, prop);
  }
  const bool key_pinned = prop == "1";
  if (forward) {
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop));
    ASSERT_EQ("1", prop);
  }
  auto it = true_data.find(iter->key().ToString());
  ASSERT_TRUE(it != true_data.end());
  ASSERT_EQ(it->second, iter->value().ToString());
  saved->push_back({key_pinned ? iter->key() : Slice(), iter->value(),
                    key_pinned ? iter->key().ToString() : "",
                    iter->value().ToString()});
}

// Random seeks with Next/Prev/Prev around each, then a full forward and a
// full backward scan, saving every entry.
void SeekAndScanAll(Iterator* iter, Random* rnd,
                    const std::map<std::string, std::string>& true_data,
                    const char* expected_keys_pinned,
                    std::vector<SavedEntry>* saved) {
  for (int i = 0; i < kImmortalSeeks; i++) {
    // kImmortalKeys - 1 so that Next() stays valid.
    iter->Seek(
        DBTestBase::Key(static_cast<int>(rnd->Uniform(kImmortalKeys - 1))));
    ASSERT_NO_FATAL_FAILURE(
        CheckAndSave(iter, true_data, expected_keys_pinned, true, saved));
    iter->Next();
    ASSERT_NO_FATAL_FAILURE(
        CheckAndSave(iter, true_data, expected_keys_pinned, true, saved));
    iter->Prev();
    iter->Prev();
    if (iter->Valid()) {
      ASSERT_NO_FATAL_FAILURE(
          CheckAndSave(iter, true_data, expected_keys_pinned, false, saved));
    }
  }
  size_t n = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next(), n++) {
    ASSERT_NO_FATAL_FAILURE(
        CheckAndSave(iter, true_data, expected_keys_pinned, true, saved));
  }
  ASSERT_EQ(true_data.size(), n);
  for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
    ASSERT_NO_FATAL_FAILURE(
        CheckAndSave(iter, true_data, expected_keys_pinned, false, saved));
  }
  ASSERT_OK(iter->status());
}

void VerifySaved(const std::vector<SavedEntry>& saved) {
  ASSERT_GT(saved.size(), 0u);
  for (const SavedEntry& s : saved) {
    ASSERT_EQ(s.key_copy, s.key.ToString());
    ASSERT_EQ(s.value_copy, s.value.ToString());
  }
}
}  // namespace

// LevelIterator drops old file iterators instead of pinning them only for
// immortal tables (ReadOnly with max_open_files=-1, or an immortal factory)
// without table cache handles or first-key indexes, while positioned on no
// block or on a block in the immortal source (mmap, uncompressed, no cache
// handle). Owned blocks it left earlier (here: persistent cache hits, mixed
// with mmap blocks in the same iterator) are delegated to the
// PinnedIteratorsManager. Every other setup must keep pinning. Run under ASan
// to check that saved slices stay valid.
//
// These tests use TEST_F(DBIteratorBaseTest) rather than the parameterized
// DBIteratorTest fixture of their neighbours: the read_callback parameter is
// irrelevant here and would only double an already heavy test's runtime.
TEST_F(DBIteratorBaseTest, PinnedDataIteratorImmortalMmapNoPin) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test requires mmap reads");
    return;
  }
  PinCounters counters;

  // kPinNone: all dropped. kPinSome: pinned while on an owned block.
  // kPinMost: most pinned, some dropped (e.g. exhausted ones). kPinAll: never
  // dropped.
  enum Pins { kPinNone, kPinSome, kPinMost, kPinAll };
  struct Mode {
    bool read_only, mmap, block_cache, persistent_cache, immortal_factory,
        fill_cache;
    int max_open_files;
    Pins pins;
    // Expected is-key-pinned, or nullptr if it varies by block.
    const char* keys_pinned;
  };
  // {read_only, mmap, block_cache, persistent_cache, immortal_factory,
  //  fill_cache, max_open_files, pins, keys_pinned}
  const std::vector<Mode> kModes = {
      // Immortal, mmap: dropped. The reader does not insert unowned (mmap,
      // uncompressed) blocks into the block cache, so also with a cache.
      {true, true, false, false, false, true, -1, kPinNone, "1"},
      {true, true, true, false, false, true, -1, kPinNone, "1"},
      {false, true, false, false, true, true, -1, kPinNone, "1"},
      // fill_cache=false charges a placeholder for each block to the block
      // cache through a cleanup on the block iterator; dropping the block
      // releases it right away instead of keeping it until the iterator dies.
      {true, true, true, false, false, false, -1, kPinNone, "1"},
      // Immortal, mmap blocks mixed with owned persistent cache hits.
      {true, true, false, true, false, true, -1, kPinSome, nullptr},
      // Immortal, cached or heap-owned blocks.
      {true, false, true, false, false, true, -1, kPinMost, "1"},
      {true, false, false, false, false, true, -1, kPinMost, "0"},
      // Not immortal: cached blocks pin through the handle; unowned mmap
      // blocks are not pinned at all.
      {false, false, true, false, false, true, -1, kPinAll, "1"},
      {false, true, false, false, false, true, -1, kPinAll, "0"},
      // Immortal with table cache handles (only files whose readers were
      // preloaded into FileMetaData have none and are dropped).
      {false, true, false, false, true, true, 20, kPinMost, "1"},
  };
  // Keys taken from index values: always pin.
  const std::vector<Mode> kFirstKeyModes = {
      {true, true, false, false, false, true, -1, kPinAll, "1"}};
  for (bool first_key_index : {false, true}) {
    Options options = CurrentOptions();
    options.compression = kNoCompression;
    options.disable_auto_compactions = true;
    options.level_compaction_dynamic_level_bytes = false;
    BlockBasedTableOptions table_options;
    table_options.use_delta_encoding = false;
    table_options.block_size = 1024;
    if (first_key_index) {
      table_options.index_type =
          BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
    }
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    DestroyAndReopen(options);

    std::map<std::string, std::string> true_data;
    Random rnd(301);
    ASSERT_NO_FATAL_FAILURE(
        WriteInterleavedLevels(this, &rnd, [](int /*level*/) {}, &true_data));

    const std::vector<Mode>& modes = first_key_index ? kFirstKeyModes : kModes;
    for (const Mode& mode : modes) {
      SCOPED_TRACE(
          "first_key_index=" + std::to_string(first_key_index) +
          " read_only=" + std::to_string(mode.read_only) +
          " mmap=" + std::to_string(mode.mmap) +
          " block_cache=" + std::to_string(mode.block_cache) +
          " persistent_cache=" + std::to_string(mode.persistent_cache) +
          " immortal_factory=" + std::to_string(mode.immortal_factory) +
          " fill_cache=" + std::to_string(mode.fill_cache) +
          " max_open_files=" + std::to_string(mode.max_open_files));
      options.allow_mmap_reads = mode.mmap;
      options.max_open_files = mode.max_open_files;
      std::shared_ptr<Cache> block_cache =
          mode.block_cache ? NewLRUCache(32 << 20) : nullptr;
      table_options.no_block_cache = !mode.block_cache;
      table_options.block_cache = block_cache;
      table_options.persistent_cache =
          mode.persistent_cache
              ? std::make_shared<UncompressedPersistentCache>()
              : nullptr;
      options.table_factory.reset(NewBlockBasedTableFactory(table_options));
      if (mode.immortal_factory) {
        options.table_factory =
            std::make_shared<ImmortalTableFactory>(options.table_factory);
      }
      if (mode.read_only) {
        ASSERT_OK(ReadOnlyReopen(options));
      } else {
        Reopen(options);
      }
      counters.Reset();

      ReadOptions ro;
      ro.pin_data = true;
      ro.fill_cache = mode.fill_cache;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      std::vector<SavedEntry> saved;
      ASSERT_NO_FATAL_FAILURE(SeekAndScanAll(iter.get(), &rnd, true_data,
                                             mode.keys_pinned, &saved));
#ifndef NDEBUG
      ASSERT_EQ(0, counters.dropped_with_cleanups.load());
#endif
      if (!mode.fill_cache) {
        // Placeholder charges of dropped blocks were released; only the
        // blocks the live file iterators are on (one per level) may be
        // charged, far below what pinning every block visited would cost.
        ASSERT_NE(nullptr, block_cache);
        ASSERT_LT(block_cache->GetUsage(), 16u << 10);
      }
      ASSERT_NO_FATAL_FAILURE(VerifySaved(saved));
#ifndef NDEBUG
      if (mode.pins == kPinAll || mode.pins == kPinMost) {
        // Most seeks switch files at least once.
        ASSERT_GT(counters.pinned_file_iters.load(), kImmortalSeeks / 2);
        if (mode.pins == kPinAll) {
          ASSERT_EQ(0, counters.dropped_file_iters.load());
        } else {
          ASSERT_GT(counters.dropped_file_iters.load(), 0);
        }
      } else if (mode.pins == kPinSome) {
        // Owned blocks were delegated; iterators on an owned block were
        // pinned, the others dropped.
        ASSERT_GT(counters.delegated_blocks.load(), 0);
        ASSERT_GT(counters.pinned_file_iters.load(), 0);
        ASSERT_GT(counters.dropped_file_iters.load(), 0);
      } else {
        ASSERT_EQ(0, counters.pinned_file_iters.load());
        ASSERT_EQ(0, counters.delegated_blocks.load());
        ASSERT_GT(counters.dropped_file_iters.load(), kImmortalSeeks / 2);
      }
#endif
    }
  }
}

// The same column family with table options that changed between flushes:
// L3 is plain (dropped), L2 has a first-key index (pinned), L1 has delta
// encoding, a hash index and compression (its decompressed blocks are
// heap-owned and delegated; keys are not pinned). Each file iterator is
// judged by its own table's properties.
TEST_F(DBIteratorBaseTest, PinnedDataIteratorImmortalMmapMixedTableOptions) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test requires mmap reads");
    return;
  }
  PinCounters counters;

  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.level_compaction_dynamic_level_bytes = false;
  BlockBasedTableOptions table_options;
  table_options.block_size = 1024;
  table_options.no_block_cache = true;
  DestroyAndReopen(options);

  CompressionType l1_compression = kNoCompression;
  for (CompressionType type : GetSupportedCompressions()) {
    if (type != kNoCompression) {
      l1_compression = type;
      break;
    }
  }
  std::map<std::string, std::string> true_data;
  Random rnd(301);
  ASSERT_NO_FATAL_FAILURE(WriteInterleavedLevels(
      this, &rnd,
      [&](int level) {
        switch (level) {
          case 3:
            options.compression = kNoCompression;
            table_options.use_delta_encoding = false;
            break;
          case 2:
            table_options.index_type =
                BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
            break;
          case 1:
            options.compression = l1_compression;
            table_options.index_type =
                BlockBasedTableOptions::IndexType::kBinarySearch;
            table_options.use_delta_encoding = true;
            table_options.data_block_index_type =
                BlockBasedTableOptions::kDataBlockBinaryAndHash;
            break;
        }
        options.table_factory.reset(NewBlockBasedTableFactory(table_options));
        Reopen(options);
      },
      &true_data));

  options.allow_mmap_reads = true;
  options.max_open_files = -1;
  ASSERT_OK(ReadOnlyReopen(options));
  counters.Reset();

  ReadOptions ro;
  ro.pin_data = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  std::vector<SavedEntry> saved;
  ASSERT_NO_FATAL_FAILURE(SeekAndScanAll(iter.get(), &rnd, true_data,
                                         /*expected_keys_pinned=*/nullptr,
                                         &saved));
#ifndef NDEBUG
  ASSERT_EQ(0, counters.dropped_with_cleanups.load());
  ASSERT_GT(counters.pinned_file_iters.load(), 0);
  ASSERT_GT(counters.dropped_file_iters.load(), 0);
  if (l1_compression != kNoCompression) {
    ASSERT_GT(counters.delegated_blocks.load(), 0);
  }
#endif
  ASSERT_NO_FATAL_FAILURE(VerifySaved(saved));
}

// A MultiScan iterator owns the ReadSet its blocks were read into, so it is
// pinned like before even over an immortal mmap table.
TEST_F(DBIteratorBaseTest, PinnedDataIteratorImmortalMmapMultiScan) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test requires mmap reads");
    return;
  }
  PinCounters counters;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.level_compaction_dynamic_level_bytes = false;
  BlockBasedTableOptions table_options;
  table_options.use_delta_encoding = false;
  table_options.block_size = 1024;
  table_options.no_block_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  std::map<std::string, std::string> true_data;
  Random rnd(301);
  ASSERT_NO_FATAL_FAILURE(
      WriteInterleavedLevels(this, &rnd, [](int /*level*/) {}, &true_data));

  options.allow_mmap_reads = true;
  options.max_open_files = -1;
  options.statistics = CreateDBStatistics();
  ASSERT_OK(ReadOnlyReopen(options));
  counters.Reset();

  // Disjoint ranges, each spanning several files of every level; the second
  // one covers the range tombstone. MultiScanArgs keeps Slices of the bounds.
  const std::vector<std::pair<std::string, std::string>> kRanges = {
      {Key(10), Key(400)}, {Key(1450), Key(1700)}, {Key(2200), Key(2990)}};
  MultiScanArgs scan_opts(BytewiseComparator());
  for (const auto& range : kRanges) {
    scan_opts.insert(range.first, range.second);
  }
  ReadOptions ro;
  ro.pin_data = true;
  // A prepared iterator expects the upper bound to follow the ranges.
  Slice upper_bound;
  ro.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  iter->Prepare(scan_opts);
  ASSERT_OK(iter->status());
  std::vector<SavedEntry> saved;
  for (const auto& range : kRanges) {
    const std::string& limit = range.second;
    upper_bound = limit;
    auto expected = true_data.lower_bound(range.first);
    for (iter->Seek(range.first); iter->Valid(); iter->Next(), ++expected) {
      ASSERT_LT(iter->key().compare(limit), 0);
      ASSERT_TRUE(expected != true_data.end());
      ASSERT_EQ(expected->first, iter->key().ToString());
      ASSERT_NO_FATAL_FAILURE(CheckAndSave(iter.get(), true_data,
                                           /*expected_keys_pinned=*/nullptr,
                                           /*forward=*/true, &saved));
    }
    ASSERT_OK(iter->status());
    ASSERT_TRUE(expected == true_data.end() || expected->first >= limit);
  }
  // LevelIterator prepares its file iterators as it opens them.
  ASSERT_GT(options.statistics->getTickerCount(MULTISCAN_PREPARE_CALLS), 0u);
  ASSERT_EQ(0u, options.statistics->getTickerCount(MULTISCAN_PREPARE_ERRORS));
#ifndef NDEBUG
  ASSERT_EQ(0, counters.dropped_with_cleanups.load());
  // Every file iterator the scan left was prepared and is pinned.
  ASSERT_GT(counters.pinned_file_iters.load(), 0);
  ASSERT_EQ(0, counters.dropped_file_iters.load());
#endif
  ASSERT_NO_FATAL_FAILURE(VerifySaved(saved));
}

// An immortal mmap table whose data-block keys are delta encoded: the values
// still point into the mapping (so the file iterators are dropped), but keys
// that are not at a restart point are reconstructed into the DBIter's buffer
// and are not pinned. Checks that dropping the iterators while pinning leaves
// both the saved values (pinned, in the mapping) and keys (copied out) valid.
TEST_F(DBIteratorBaseTest, PinnedDataIteratorImmortalMmapDeltaEncodedKeys) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_BYPASS("Test requires mmap reads");
    return;
  }
  PinCounters counters;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.level_compaction_dynamic_level_bytes = false;
  BlockBasedTableOptions table_options;
  table_options.use_delta_encoding = true;
  table_options.index_type = BlockBasedTableOptions::IndexType::kBinarySearch;
  table_options.block_size = 1024;
  table_options.no_block_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  std::map<std::string, std::string> true_data;
  Random rnd(301);
  ASSERT_NO_FATAL_FAILURE(
      WriteInterleavedLevels(this, &rnd, [](int /*level*/) {}, &true_data));

  options.allow_mmap_reads = true;
  options.max_open_files = -1;
  ASSERT_OK(ReadOnlyReopen(options));
  counters.Reset();

  ReadOptions ro;
  ro.pin_data = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  std::vector<SavedEntry> saved;
  // is-key-pinned varies: restart-point keys are stored in full (pinned),
  // delta-encoded keys are not.
  ASSERT_NO_FATAL_FAILURE(SeekAndScanAll(iter.get(), &rnd, true_data,
                                         /*expected_keys_pinned=*/nullptr,
                                         &saved));
#ifndef NDEBUG
  ASSERT_EQ(0, counters.dropped_with_cleanups.load());
  ASSERT_GT(counters.dropped_file_iters.load(), 0);
#endif
  ASSERT_NO_FATAL_FAILURE(VerifySaved(saved));
}
#endif  // !defined(ROCKSDB_VALGRIND_RUN) || defined(ROCKSDB_FULL_VALGRIND_RUN)

TEST_P(DBIteratorTest, PinnedDataIteratorMergeOperator) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.use_delta_encoding = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();
  DestroyAndReopen(options);

  std::string numbers[7];
  for (int val = 0; val <= 6; val++) {
    PutFixed64(numbers + val, val);
  }

  // +1 all keys in range [ 0 => 999]
  for (int i = 0; i < 1000; i++) {
    WriteOptions wo;
    ASSERT_OK(db_->Merge(wo, Key(i), numbers[1]));
  }

  // +2 all keys divisible by 2 in range [ 0 => 999]
  for (int i = 0; i < 1000; i += 2) {
    WriteOptions wo;
    ASSERT_OK(db_->Merge(wo, Key(i), numbers[2]));
  }

  // +3 all keys divisible by 5 in range [ 0 => 999]
  for (int i = 0; i < 1000; i += 5) {
    WriteOptions wo;
    ASSERT_OK(db_->Merge(wo, Key(i), numbers[3]));
  }

  ReadOptions ro;
  ro.pin_data = true;
  auto iter = NewIterator(ro);

  std::vector<std::pair<Slice, std::string>> results;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    std::string prop_value;
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
    ASSERT_EQ("1", prop_value);
    ASSERT_OK(
        iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop_value));
    ASSERT_EQ("0", prop_value);
    results.emplace_back(iter->key(), iter->value().ToString());
  }
  ASSERT_OK(iter->status());

  ASSERT_EQ(results.size(), 1000);
  for (size_t i = 0; i < results.size(); i++) {
    auto& kv = results[i];
    ASSERT_EQ(kv.first, Key(static_cast<int>(i)));
    int expected_val = 1;
    if (i % 2 == 0) {
      expected_val += 2;
    }
    if (i % 5 == 0) {
      expected_val += 3;
    }
    ASSERT_EQ(kv.second, numbers[expected_val]);
  }

  delete iter;
}

TEST_P(DBIteratorTest, PinnedDataIteratorReadAfterUpdate) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.use_delta_encoding = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.write_buffer_size = 100000;
  DestroyAndReopen(options);

  Random rnd(301);

  std::map<std::string, std::string> true_data;
  for (int i = 0; i < 1000; i++) {
    std::string k = rnd.RandomString(10);
    std::string v = rnd.RandomString(1000);
    ASSERT_OK(Put(k, v));
    true_data[k] = v;
  }

  ReadOptions ro;
  ro.pin_data = true;
  auto iter = NewIterator(ro);

  // Delete 50% of the keys and update the other 50%
  for (auto& kv : true_data) {
    if (rnd.OneIn(2)) {
      ASSERT_OK(Delete(kv.first));
    } else {
      std::string new_val = rnd.RandomString(1000);
      ASSERT_OK(Put(kv.first, new_val));
    }
  }

  std::vector<std::pair<Slice, Slice>> results;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    std::string prop_value;
    ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
    ASSERT_EQ("1", prop_value);
    ASSERT_OK(
        iter->GetProperty("rocksdb.iterator.is-value-pinned", &prop_value));
    ASSERT_EQ("1", prop_value);
    results.emplace_back(iter->key(), iter->value());
  }
  ASSERT_OK(iter->status());

  auto data_iter = true_data.begin();
  for (size_t i = 0; i < results.size(); i++, data_iter++) {
    auto& kv = results[i];
    ASSERT_EQ(kv.first, data_iter->first);
    ASSERT_EQ(kv.second, data_iter->second);
  }

  delete iter;
}

class SliceTransformLimitedDomainGeneric : public SliceTransform {
  const char* Name() const override {
    return "SliceTransformLimitedDomainGeneric";
  }

  Slice Transform(const Slice& src) const override {
    return Slice(src.data(), 1);
  }

  bool InDomain(const Slice& src) const override {
    // prefix will be x????
    return src.size() >= 1;
  }
};

TEST_P(DBIteratorTest, IterSeekForPrevCrossingFiles) {
  Options options = CurrentOptions();
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  options.disable_auto_compactions = true;
  // Enable prefix bloom for SST files
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, true));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  ASSERT_OK(Put("a1", "va1"));
  ASSERT_OK(Put("a2", "va2"));
  ASSERT_OK(Put("a3", "va3"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("b1", "vb1"));
  ASSERT_OK(Put("b2", "vb2"));
  ASSERT_OK(Put("b3", "vb3"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("b4", "vb4"));
  ASSERT_OK(Put("d1", "vd1"));
  ASSERT_OK(Put("d2", "vd2"));
  ASSERT_OK(Put("d4", "vd4"));
  ASSERT_OK(Flush());

  MoveFilesToLevel(1);
  {
    ReadOptions ro;
    Iterator* iter = NewIterator(ro);

    iter->SeekForPrev("a4");
    ASSERT_EQ(iter->key().ToString(), "a3");
    ASSERT_EQ(iter->value().ToString(), "va3");

    iter->SeekForPrev("c2");
    ASSERT_EQ(iter->key().ToString(), "b3");
    iter->SeekForPrev("d3");
    ASSERT_EQ(iter->key().ToString(), "d2");
    iter->SeekForPrev("b5");
    ASSERT_EQ(iter->key().ToString(), "b4");
    delete iter;
  }

  {
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    Iterator* iter = NewIterator(ro);
    iter->SeekForPrev("c2");
    ASSERT_TRUE(!iter->Valid());
    ASSERT_OK(iter->status());
    delete iter;
  }
}

TEST_P(DBIteratorTest, IterSeekForPrevCrossingFilesCustomPrefixExtractor) {
  Options options = CurrentOptions();
  options.prefix_extractor =
      std::make_shared<SliceTransformLimitedDomainGeneric>();
  options.disable_auto_compactions = true;
  // Enable prefix bloom for SST files
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, true));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  ASSERT_OK(Put("a1", "va1"));
  ASSERT_OK(Put("a2", "va2"));
  ASSERT_OK(Put("a3", "va3"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("b1", "vb1"));
  ASSERT_OK(Put("b2", "vb2"));
  ASSERT_OK(Put("b3", "vb3"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("b4", "vb4"));
  ASSERT_OK(Put("d1", "vd1"));
  ASSERT_OK(Put("d2", "vd2"));
  ASSERT_OK(Put("d4", "vd4"));
  ASSERT_OK(Flush());

  MoveFilesToLevel(1);
  {
    ReadOptions ro;
    Iterator* iter = NewIterator(ro);

    iter->SeekForPrev("a4");
    ASSERT_EQ(iter->key().ToString(), "a3");
    ASSERT_EQ(iter->value().ToString(), "va3");

    iter->SeekForPrev("c2");
    ASSERT_EQ(iter->key().ToString(), "b3");
    iter->SeekForPrev("d3");
    ASSERT_EQ(iter->key().ToString(), "d2");
    iter->SeekForPrev("b5");
    ASSERT_EQ(iter->key().ToString(), "b4");
    delete iter;
  }

  {
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    Iterator* iter = NewIterator(ro);
    iter->SeekForPrev("c2");
    ASSERT_TRUE(!iter->Valid());
    ASSERT_OK(iter->status());
    delete iter;
  }
}

TEST_P(DBIteratorTest, IterPrevKeyCrossingBlocks) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  table_options.block_size = 1;  // every block will contain one entry
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  options.merge_operator = MergeOperators::CreateStringAppendTESTOperator();
  options.disable_auto_compactions = true;
  options.max_sequential_skip_in_iterations = 8;

  DestroyAndReopen(options);

  // Putting such deletes will force DBIter::Prev() to fallback to a Seek
  for (int file_num = 0; file_num < 10; file_num++) {
    ASSERT_OK(Delete("key4"));
    ASSERT_OK(Flush());
  }

  // First File containing 5 blocks of puts
  ASSERT_OK(Put("key1", "val1.0"));
  ASSERT_OK(Put("key2", "val2.0"));
  ASSERT_OK(Put("key3", "val3.0"));
  ASSERT_OK(Put("key4", "val4.0"));
  ASSERT_OK(Put("key5", "val5.0"));
  ASSERT_OK(Flush());

  // Second file containing 9 blocks of merge operands
  ASSERT_OK(db_->Merge(WriteOptions(), "key1", "val1.1"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key1", "val1.2"));

  ASSERT_OK(db_->Merge(WriteOptions(), "key2", "val2.1"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key2", "val2.2"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key2", "val2.3"));

  ASSERT_OK(db_->Merge(WriteOptions(), "key3", "val3.1"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key3", "val3.2"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key3", "val3.3"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key3", "val3.4"));
  ASSERT_OK(Flush());

  {
    ReadOptions ro;
    ro.fill_cache = false;
    Iterator* iter = NewIterator(ro);

    iter->SeekToLast();
    ASSERT_EQ(iter->key().ToString(), "key5");
    ASSERT_EQ(iter->value().ToString(), "val5.0");

    iter->Prev();
    ASSERT_EQ(iter->key().ToString(), "key4");
    ASSERT_EQ(iter->value().ToString(), "val4.0");

    iter->Prev();
    ASSERT_EQ(iter->key().ToString(), "key3");
    ASSERT_EQ(iter->value().ToString(), "val3.0,val3.1,val3.2,val3.3,val3.4");

    iter->Prev();
    ASSERT_EQ(iter->key().ToString(), "key2");
    ASSERT_EQ(iter->value().ToString(), "val2.0,val2.1,val2.2,val2.3");

    iter->Prev();
    ASSERT_EQ(iter->key().ToString(), "key1");
    ASSERT_EQ(iter->value().ToString(), "val1.0,val1.1,val1.2");

    delete iter;
  }
}

TEST_P(DBIteratorTest, IterPrevKeyCrossingBlocksRandomized) {
  Options options = CurrentOptions();
  options.merge_operator = MergeOperators::CreateStringAppendTESTOperator();
  options.disable_auto_compactions = true;
  options.level0_slowdown_writes_trigger = (1 << 30);
  options.level0_stop_writes_trigger = (1 << 30);
  options.max_sequential_skip_in_iterations = 8;
  DestroyAndReopen(options);

  const int kNumKeys = 500;
  // Small number of merge operands to make sure that DBIter::Prev() don't
  // fall back to Seek()
  const int kNumMergeOperands = 3;
  // Use value size that will make sure that every block contain 1 key
  const int kValSize =
      static_cast<int>(BlockBasedTableOptions().block_size) * 4;
  // Percentage of keys that wont get merge operations
  const int kNoMergeOpPercentage = 20;
  // Percentage of keys that will be deleted
  const int kDeletePercentage = 10;

  // For half of the key range we will write multiple deletes first to
  // force DBIter::Prev() to fall back to Seek()
  for (int file_num = 0; file_num < 10; file_num++) {
    for (int i = 0; i < kNumKeys; i += 2) {
      ASSERT_OK(Delete(Key(i)));
    }
    ASSERT_OK(Flush());
  }

  Random rnd(301);
  std::map<std::string, std::string> true_data;
  std::string gen_key;
  std::string gen_val;

  for (int i = 0; i < kNumKeys; i++) {
    gen_key = Key(i);
    gen_val = rnd.RandomString(kValSize);

    ASSERT_OK(Put(gen_key, gen_val));
    true_data[gen_key] = gen_val;
  }
  ASSERT_OK(Flush());

  // Separate values and merge operands in different file so that we
  // make sure that we don't merge them while flushing but actually
  // merge them in the read path
  for (int i = 0; i < kNumKeys; i++) {
    if (rnd.PercentTrue(kNoMergeOpPercentage)) {
      // Dont give merge operations for some keys
      continue;
    }

    for (int j = 0; j < kNumMergeOperands; j++) {
      gen_key = Key(i);
      gen_val = rnd.RandomString(kValSize);

      ASSERT_OK(db_->Merge(WriteOptions(), gen_key, gen_val));
      true_data[gen_key] += "," + gen_val;
    }
  }
  ASSERT_OK(Flush());

  for (int i = 0; i < kNumKeys; i++) {
    if (rnd.PercentTrue(kDeletePercentage)) {
      gen_key = Key(i);

      ASSERT_OK(Delete(gen_key));
      true_data.erase(gen_key);
    }
  }
  ASSERT_OK(Flush());

  {
    ReadOptions ro;
    ro.fill_cache = false;
    Iterator* iter = NewIterator(ro);
    auto data_iter = true_data.rbegin();

    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      ASSERT_EQ(iter->key().ToString(), data_iter->first);
      ASSERT_EQ(iter->value().ToString(), data_iter->second);
      data_iter++;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(data_iter, true_data.rend());

    delete iter;
  }

  {
    ReadOptions ro;
    ro.fill_cache = false;
    Iterator* iter = NewIterator(ro);
    auto data_iter = true_data.rbegin();

    int entries_right = 0;
    std::string seek_key;
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      // Verify key/value of current position
      ASSERT_EQ(iter->key().ToString(), data_iter->first);
      ASSERT_EQ(iter->value().ToString(), data_iter->second);

      bool restore_position_with_seek = rnd.Uniform(2);
      if (restore_position_with_seek) {
        seek_key = iter->key().ToString();
      }

      // Do some Next() operations the restore the iterator to orignal position
      int next_count =
          entries_right > 0 ? rnd.Uniform(std::min(entries_right, 10)) : 0;
      for (int i = 0; i < next_count; i++) {
        iter->Next();
        data_iter--;

        ASSERT_EQ(iter->key().ToString(), data_iter->first);
        ASSERT_EQ(iter->value().ToString(), data_iter->second);
      }

      if (restore_position_with_seek) {
        // Restore orignal position using Seek()
        iter->Seek(seek_key);
        for (int i = 0; i < next_count; i++) {
          data_iter++;
        }

        ASSERT_EQ(iter->key().ToString(), data_iter->first);
        ASSERT_EQ(iter->value().ToString(), data_iter->second);
      } else {
        // Restore original position using Prev()
        for (int i = 0; i < next_count; i++) {
          iter->Prev();
          data_iter++;

          ASSERT_EQ(iter->key().ToString(), data_iter->first);
          ASSERT_EQ(iter->value().ToString(), data_iter->second);
        }
      }

      entries_right++;
      data_iter++;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(data_iter, true_data.rend());

    delete iter;
  }
}

TEST_P(DBIteratorTest, IteratorWithLocalStatistics) {
  Options options = CurrentOptions();
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  DestroyAndReopen(options);

  Random rnd(301);
  for (int i = 0; i < 1000; i++) {
    // Key 10 bytes / Value 10 bytes
    ASSERT_OK(Put(rnd.RandomString(10), rnd.RandomString(10)));
  }

  std::atomic<uint64_t> total_next(0);
  std::atomic<uint64_t> total_next_found(0);
  std::atomic<uint64_t> total_prev(0);
  std::atomic<uint64_t> total_prev_found(0);
  std::atomic<uint64_t> total_bytes(0);

  std::vector<port::Thread> threads;
  std::function<void()> reader_func_next = [&]() {
    SetPerfLevel(kEnableCount);
    get_perf_context()->Reset();
    Iterator* iter = NewIterator(ReadOptions());

    iter->SeekToFirst();
    // Seek will bump ITER_BYTES_READ
    uint64_t bytes = 0;
    bytes += iter->key().size();
    bytes += iter->value().size();
    while (true) {
      iter->Next();
      total_next++;

      if (!iter->Valid()) {
        EXPECT_OK(iter->status());
        break;
      }
      total_next_found++;
      bytes += iter->key().size();
      bytes += iter->value().size();
    }

    delete iter;
    ASSERT_EQ(bytes, get_perf_context()->iter_read_bytes);
    SetPerfLevel(kDisable);
    total_bytes += bytes;
  };

  std::function<void()> reader_func_prev = [&]() {
    SetPerfLevel(kEnableCount);
    Iterator* iter = NewIterator(ReadOptions());

    iter->SeekToLast();
    // Seek will bump ITER_BYTES_READ
    uint64_t bytes = 0;
    bytes += iter->key().size();
    bytes += iter->value().size();
    while (true) {
      iter->Prev();
      total_prev++;

      if (!iter->Valid()) {
        EXPECT_OK(iter->status());
        break;
      }
      total_prev_found++;
      bytes += iter->key().size();
      bytes += iter->value().size();
    }

    delete iter;
    ASSERT_EQ(bytes, get_perf_context()->iter_read_bytes);
    SetPerfLevel(kDisable);
    total_bytes += bytes;
  };

  threads.reserve(10 + 15);
  for (int i = 0; i < 10; i++) {
    threads.emplace_back(reader_func_next);
  }
  for (int i = 0; i < 15; i++) {
    threads.emplace_back(reader_func_prev);
  }

  for (auto& t : threads) {
    t.join();
  }

  ASSERT_EQ(TestGetTickerCount(options, NUMBER_DB_NEXT), (uint64_t)total_next);
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_DB_NEXT_FOUND),
            (uint64_t)total_next_found);
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_DB_PREV), (uint64_t)total_prev);
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_DB_PREV_FOUND),
            (uint64_t)total_prev_found);
  ASSERT_EQ(TestGetTickerCount(options, ITER_BYTES_READ),
            (uint64_t)total_bytes);
}

TEST_P(DBIteratorTest, ReadAhead) {
  Options options;
  env_->count_random_reads_ = true;
  options.env = env_;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 4 << 20;
  // Pin compression so the readahead byte thresholds below don't depend on the
  // default compression type. kNoCompression keeps the SST files large enough
  // to exercise readahead and is always available.
  options.compression = kNoCompression;
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.block_size = 1024;
  table_options.no_block_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  std::string value(1024, 'a');
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(Put(Key(i), value));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  for (int i = 0; i < 100; i++) {
    ASSERT_OK(Put(Key(i), value));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  for (int i = 0; i < 100; i++) {
    ASSERT_OK(Put(Key(i), value));
  }
  ASSERT_OK(Flush());
  ASSERT_EQ("1,1,1", FilesPerLevel());

  env_->random_read_bytes_counter_ = 0;
  options.statistics->setTickerCount(NO_FILE_OPENS, 0);
  ReadOptions read_options;
  auto* iter = NewIterator(read_options);
  iter->SeekToFirst();
  int64_t num_file_opens = TestGetTickerCount(options, NO_FILE_OPENS);
  size_t bytes_read = env_->random_read_bytes_counter_;
  delete iter;

  env_->random_read_bytes_counter_ = 0;
  options.statistics->setTickerCount(NO_FILE_OPENS, 0);
  read_options.readahead_size = 1024 * 10;
  iter = NewIterator(read_options);
  iter->SeekToFirst();
  int64_t num_file_opens_readahead = TestGetTickerCount(options, NO_FILE_OPENS);
  size_t bytes_read_readahead = env_->random_read_bytes_counter_;
  delete iter;
  ASSERT_EQ(num_file_opens, num_file_opens_readahead);
  ASSERT_GT(bytes_read_readahead, bytes_read);
  ASSERT_GT(bytes_read_readahead, read_options.readahead_size * 3);

  // Verify correctness.
  iter = NewIterator(read_options);
  int count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_EQ(value, iter->value());
    count++;
  }
  ASSERT_EQ(100, count);
  for (int i = 0; i < 100; i++) {
    iter->Seek(Key(i));
    ASSERT_EQ(value, iter->value());
  }
  delete iter;
}

// Insert a key, create a snapshot iterator, overwrite key lots of times,
// seek to a smaller key. Expect DBIter to fall back to a seek instead of
// going through all the overwrites linearly.
TEST_P(DBIteratorTest, DBIteratorSkipRecentDuplicatesTest) {
  Options options = CurrentOptions();
  options.env = env_;
  options.create_if_missing = true;
  options.max_sequential_skip_in_iterations = 3;
  options.prefix_extractor = nullptr;
  options.write_buffer_size = 1 << 27;  // big enough to avoid flush
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  DestroyAndReopen(options);

  // Insert.
  ASSERT_OK(Put("b", "0"));

  // Create iterator.
  ReadOptions ro;
  std::unique_ptr<Iterator> iter(NewIterator(ro));

  // Insert a lot.
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put("b", std::to_string(i + 1).c_str()));
  }

  // Check that memtable wasn't flushed.
  std::string val;
  ASSERT_TRUE(db_->GetProperty("rocksdb.num-files-at-level0", &val));
  EXPECT_EQ("0", val);

  // Seek iterator to a smaller key.
  get_perf_context()->Reset();
  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ("b", iter->key().ToString());
  EXPECT_EQ("0", iter->value().ToString());

  // Check that the seek didn't do too much work.
  // Checks are not tight, just make sure that everything is well below 100.
  EXPECT_LT(get_perf_context()->internal_key_skipped_count, 4);
  EXPECT_LT(get_perf_context()->internal_recent_skipped_count, 8);
  EXPECT_LT(get_perf_context()->seek_on_memtable_count, 10);
  EXPECT_LT(get_perf_context()->next_on_memtable_count, 10);
  EXPECT_LT(get_perf_context()->prev_on_memtable_count, 10);

  // Check that iterator did something like what we expect.
  EXPECT_EQ(get_perf_context()->internal_delete_skipped_count, 0);
  EXPECT_EQ(get_perf_context()->internal_merge_count, 0);
  EXPECT_GE(get_perf_context()->internal_recent_skipped_count, 2);
  EXPECT_GE(get_perf_context()->seek_on_memtable_count, 2);
  EXPECT_EQ(1,
            options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION));
}

TEST_P(DBIteratorTest, Refresh) {
  ASSERT_OK(Put("x", "y"));

  std::unique_ptr<Iterator> iter(NewIterator(ReadOptions()));
  ASSERT_OK(iter->status());
  iter->Seek(Slice("a"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("x")), 0);
  iter->Next();
  ASSERT_FALSE(iter->Valid());

  ASSERT_OK(Put("c", "d"));

  iter->Seek(Slice("a"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("x")), 0);
  iter->Next();
  ASSERT_FALSE(iter->Valid());

  ASSERT_OK(iter->status());
  ASSERT_OK(iter->Refresh());

  iter->Seek(Slice("a"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("c")), 0);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("x")), 0);
  iter->Next();
  ASSERT_FALSE(iter->Valid());

  EXPECT_OK(dbfull()->Flush(FlushOptions()));

  ASSERT_OK(Put("m", "n"));

  iter->Seek(Slice("a"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("c")), 0);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("x")), 0);
  iter->Next();
  ASSERT_FALSE(iter->Valid());

  ASSERT_OK(iter->status());
  ASSERT_OK(iter->Refresh());

  iter->Seek(Slice("a"));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("c")), 0);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("m")), 0);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().compare(Slice("x")), 0);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  iter.reset();
}

TEST_P(DBIteratorTest, RefreshWithSnapshot) {
  // L1 file, uses LevelIterator internally
  ASSERT_OK(Put(Key(0), "val0"));
  ASSERT_OK(Put(Key(5), "val5"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  // L0 file, uses table iterator internally
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Put(Key(4), "val4"));
  ASSERT_OK(Flush());

  // Memtable
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Put(Key(3), "val3"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put(Key(2), "new val"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(7)));
  const Snapshot* snapshot2 = db_->GetSnapshot();

  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  ReadOptions options;
  options.snapshot = snapshot;
  Iterator* iter = NewIterator(options);
  ASSERT_OK(Put(Key(6), "val6"));
  ASSERT_OK(iter->status());

  auto verify_iter = [&](int start, int end, bool new_key2 = false) {
    for (int i = start; i < end; ++i) {
      ASSERT_OK(iter->status());
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), Key(i));
      if (i == 2 && new_key2) {
        ASSERT_EQ(iter->value(), "new val");
      } else {
        ASSERT_EQ(iter->value(), "val" + std::to_string(i));
      }
      iter->Next();
    }
  };

  for (int j = 0; j < 2; j++) {
    iter->Seek(Key(1));
    verify_iter(1, 3);
    // Refresh to same snapshot
    ASSERT_OK(iter->Refresh(snapshot));
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());
    iter->Seek(Key(3));
    verify_iter(3, 6);
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());

    // Refresh to a newer snapshot
    ASSERT_OK(iter->Refresh(snapshot2));
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());
    iter->SeekToFirst();
    verify_iter(0, 4, /*new_key2=*/true);
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());

    // Refresh to an older snapshot
    ASSERT_OK(iter->Refresh(snapshot));
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());
    iter->Seek(Key(3));
    verify_iter(3, 6);
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());

    // Refresh to no snapshot
    ASSERT_OK(iter->Refresh());
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());
    iter->Seek(Key(2));
    verify_iter(2, 4, /*new_key2=*/true);
    verify_iter(6, 7);
    ASSERT_TRUE(!iter->Valid() && iter->status().ok());

    // Change LSM shape, new SuperVersion is created.
    ASSERT_OK(Flush());

    // Refresh back to original snapshot
    ASSERT_OK(iter->Refresh(snapshot));
  }

  delete iter;
  db_->ReleaseSnapshot(snapshot);
  db_->ReleaseSnapshot(snapshot2);
  ASSERT_OK(db_->Close());
}

TEST_P(DBIteratorTest, AutoRefreshIterator) {
  constexpr int kNumKeys = 1000;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  for (const DBIter::Direction direction :
       {DBIter::kForward, DBIter::kReverse}) {
    for (const bool auto_refresh_enabled : {false, true}) {
      for (const bool explicit_snapshot : {false, true}) {
        DestroyAndReopen(options);
        // Multi dimensional iterator:
        //
        // L0 (level iterator): [key000000]
        // L1 (table iterator): [key000001]
        // Memtable           : [key000000, key000999]
        for (int i = 0; i < kNumKeys + 2; i++) {
          ASSERT_OK(Put(Key(i % kNumKeys), "val" + std::to_string(i)));
          if (i <= 1) {
            ASSERT_OK(Flush());
          }
          if (i == 0) {
            MoveFilesToLevel(1);
          }
        }

        ReadOptions read_options;
        std::unique_ptr<ManagedSnapshot> snapshot = nullptr;
        if (explicit_snapshot) {
          snapshot = std::make_unique<ManagedSnapshot>(db_.get());
        }
        read_options.snapshot =
            explicit_snapshot ? snapshot->snapshot() : nullptr;
        read_options.auto_refresh_iterator_with_snapshot = auto_refresh_enabled;
        std::unique_ptr<Iterator> iter(NewIterator(read_options));

        int trigger_compact_on_it = kNumKeys / 2;

        // This update should NOT be visible from the iterator.
        ASSERT_OK(Put(Key(trigger_compact_on_it + 1), "new val"));

        ASSERT_EQ(1, NumTableFilesAtLevel(1));
        ASSERT_EQ(1, NumTableFilesAtLevel(0));

        uint64_t all_memtables_size_before_refresh;
        uint64_t all_memtables_size_after_refresh;

        std::string prop_value;
        ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                    &prop_value));
        int superversion_number = std::stoi(prop_value);

        std::vector<LiveFileMetaData> old_files;
        db_->GetLiveFilesMetaData(&old_files);

        int expected_next_key_int;
        if (direction == DBIter::kForward) {
          expected_next_key_int = 0;
          iter->SeekToFirst();
        } else {  // DBIter::kReverse
          expected_next_key_int = kNumKeys - 1;
          iter->SeekToLast();
        }

        int it_num = 0;
        std::unordered_map<std::string, std::string> kvs;
        while (iter->Valid()) {
          ASSERT_OK(iter->status());
          it_num++;
          if (it_num == trigger_compact_on_it) {
            // Bump the superversion by manually scheduling flush + compaction.
            ASSERT_OK(Flush());
            ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr,
                                             nullptr));
            ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

            // For accuracy, capture the memtables size right before consecutive
            // iterator call to Next() will update its' stale superversion ref.
            dbfull()->GetIntProperty("rocksdb.size-all-mem-tables",
                                     &all_memtables_size_before_refresh);
          }

          if (it_num == trigger_compact_on_it + 1) {
            dbfull()->GetIntProperty("rocksdb.size-all-mem-tables",
                                     &all_memtables_size_after_refresh);
            ASSERT_OK(iter->GetProperty("rocksdb.iterator.super-version-number",
                                        &prop_value));
            uint64_t new_superversion_number = std::stoi(prop_value);
            Status expected_status_for_preexisting_files;
            if (auto_refresh_enabled && explicit_snapshot) {
              // Iterator is expected to detect its' superversion staleness.
              ASSERT_LT(superversion_number, new_superversion_number);
              // ... and since our iterator was the only reference to that very
              // superversion, we expect most of the active memory to be
              // returned upon automatical iterator refresh.
              ASSERT_GT(all_memtables_size_before_refresh,
                        all_memtables_size_after_refresh);
              expected_status_for_preexisting_files = Status::NotFound();
            } else {
              ASSERT_EQ(superversion_number, new_superversion_number);
              ASSERT_EQ(all_memtables_size_after_refresh,
                        all_memtables_size_before_refresh);
              expected_status_for_preexisting_files = Status::OK();
            }

            for (const auto& file : old_files) {
              ASSERT_EQ(env_->FileExists(file.db_path + "/" + file.name),
                        expected_status_for_preexisting_files);
            }
          }

          // Ensure we're visiting the keys in desired order and at most once!
          ASSERT_EQ(IdFromKey(iter->key().ToString()), expected_next_key_int);
          kvs[iter->key().ToString()] = iter->value().ToString();

          if (direction == DBIter::kForward) {
            iter->Next();
            expected_next_key_int++;
          } else {
            iter->Prev();
            expected_next_key_int--;
          }
        }
        ASSERT_OK(iter->status());

        // Data validation.
        ASSERT_EQ(kvs.size(), kNumKeys);
        for (int i = 0; i < kNumKeys; i++) {
          auto kv = kvs.find(Key(i));
          ASSERT_TRUE(kv != kvs.end());
          int val = i;
          if (i <= 1) {
            val += kNumKeys;
          }
          ASSERT_EQ(kv->second, "val" + std::to_string(val));
        }
      }
    }
  }
}

TEST_P(DBIteratorTest, CreationFailure) {
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::NewInternalIterator:StatusCallback", [](void* arg) {
        *(static_cast<Status*>(arg)) = Status::Corruption("test status");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Iterator* iter = NewIterator(ReadOptions());
  ASSERT_FALSE(iter->Valid());
  iter->SeekToFirst();
  ASSERT_FALSE(iter->Valid());
  ASSERT_TRUE(iter->status().IsCorruption());
  delete iter;
}

TEST_P(DBIteratorTest, UpperBoundWithChangeDirection) {
  Options options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 3;
  DestroyAndReopen(options);

  // write a bunch of kvs to the database.
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(Put("y", "1"));
  ASSERT_OK(Put("y1", "1"));
  ASSERT_OK(Put("y2", "1"));
  ASSERT_OK(Put("y3", "1"));
  ASSERT_OK(Put("z", "1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(Put("z", "1"));
  ASSERT_OK(Put("bar", "1"));
  ASSERT_OK(Put("foo", "1"));

  std::string upper_bound = "x";
  Slice ub_slice(upper_bound);
  ReadOptions ro;
  ro.iterate_upper_bound = &ub_slice;
  ro.max_skippable_internal_keys = 1000;

  Iterator* iter = NewIterator(ro);
  iter->Seek("foo");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("foo", iter->key().ToString());

  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("bar", iter->key().ToString());

  delete iter;
}

TEST_P(DBIteratorTest, TableFilter) {
  ASSERT_OK(Put("a", "1"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("b", "2"));
  ASSERT_OK(Put("c", "3"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));
  ASSERT_OK(Put("d", "4"));
  ASSERT_OK(Put("e", "5"));
  ASSERT_OK(Put("f", "6"));
  EXPECT_OK(dbfull()->Flush(FlushOptions()));

  // Ensure the table_filter callback is called once for each table.
  {
    std::set<uint64_t> unseen{1, 2, 3};
    ReadOptions opts;
    std::function<bool(const TableProperties&)> filter =
        [&](const TableProperties& props) {
          auto it = unseen.find(props.num_entries);
          if (it == unseen.end()) {
            ADD_FAILURE() << "saw table properties with an unexpected "
                          << props.num_entries << " entries";
          } else {
            unseen.erase(it);
          }
          return true;
        };
    opts.table_filter = &filter;
    auto iter = NewIterator(opts);
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->1");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "b->2");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "c->3");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "d->4");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "e->5");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "f->6");
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_TRUE(unseen.empty());
    delete iter;
  }

  // Ensure returning false in the table_filter hides the keys from that table
  // during iteration.
  {
    ReadOptions opts;
    std::function<bool(const TableProperties&)> filter =
        [](const TableProperties& props) { return props.num_entries != 2; };
    opts.table_filter = &filter;
    auto iter = NewIterator(opts);
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "a->1");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "d->4");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "e->5");
    iter->Next();
    ASSERT_EQ(IterStatus(iter), "f->6");
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    delete iter;
  }
}

TEST_P(DBIteratorTest, UpperBoundWithPrevReseek) {
  Options options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 3;
  DestroyAndReopen(options);

  // write a bunch of kvs to the database.
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(Put("y", "1"));
  ASSERT_OK(Put("z", "1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(Put("z", "1"));
  ASSERT_OK(Put("bar", "1"));
  ASSERT_OK(Put("foo", "1"));
  ASSERT_OK(Put("foo", "2"));

  ASSERT_OK(Put("foo", "3"));
  ASSERT_OK(Put("foo", "4"));
  ASSERT_OK(Put("foo", "5"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("foo", "6"));

  std::string upper_bound = "x";
  Slice ub_slice(upper_bound);
  ReadOptions ro;
  ro.snapshot = snapshot;
  ro.iterate_upper_bound = &ub_slice;

  Iterator* iter = NewIterator(ro);
  iter->SeekForPrev("goo");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("foo", iter->key().ToString());
  iter->Prev();

  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("bar", iter->key().ToString());

  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_P(DBIteratorTest, SkipStatistics) {
  Options options = CurrentOptions();
  options.statistics = ROCKSDB_NAMESPACE::CreateDBStatistics();
  DestroyAndReopen(options);

  int skip_count = 0;

  // write a bunch of kvs to the database.
  ASSERT_OK(Put("a", "1"));
  ASSERT_OK(Put("b", "1"));
  ASSERT_OK(Put("c", "1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("d", "1"));
  ASSERT_OK(Put("e", "1"));
  ASSERT_OK(Put("f", "1"));
  ASSERT_OK(Put("a", "2"));
  ASSERT_OK(Put("b", "2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("d"));
  ASSERT_OK(Delete("e"));
  ASSERT_OK(Delete("f"));

  Iterator* iter = NewIterator(ReadOptions());
  int count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_OK(iter->status());
    count++;
  }
  ASSERT_EQ(count, 3);
  delete iter;
  skip_count += 8;  // 3 deletes + 3 original keys + 2 lower in sequence
  ASSERT_EQ(skip_count, TestGetTickerCount(options, NUMBER_ITER_SKIP));

  iter = NewIterator(ReadOptions());
  count = 0;
  for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
    ASSERT_OK(iter->status());
    count++;
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(count, 3);
  delete iter;
  skip_count += 8;  // Same as above, but in reverse order
  ASSERT_EQ(skip_count, TestGetTickerCount(options, NUMBER_ITER_SKIP));

  ASSERT_OK(Put("aa", "1"));
  ASSERT_OK(Put("ab", "1"));
  ASSERT_OK(Put("ac", "1"));
  ASSERT_OK(Put("ad", "1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("ab"));
  ASSERT_OK(Delete("ac"));
  ASSERT_OK(Delete("ad"));

  ReadOptions ro;
  Slice prefix("b");
  ro.iterate_upper_bound = &prefix;

  iter = NewIterator(ro);
  count = 0;
  for (iter->Seek("aa"); iter->Valid(); iter->Next()) {
    ASSERT_OK(iter->status());
    count++;
  }
  ASSERT_EQ(count, 1);
  delete iter;
  skip_count += 6;  // 3 deletes + 3 original keys
  ASSERT_EQ(skip_count, TestGetTickerCount(options, NUMBER_ITER_SKIP));

  iter = NewIterator(ro);
  count = 0;
  for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
    ASSERT_OK(iter->status());
    count++;
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(count, 2);
  delete iter;
  // 3 deletes + 3 original keys + lower sequence of "a"
  skip_count += 7;
  ASSERT_EQ(skip_count, TestGetTickerCount(options, NUMBER_ITER_SKIP));
}

TEST_P(DBIteratorTest, SeekAfterHittingManyInternalKeys) {
  Options options = CurrentOptions();
  DestroyAndReopen(options);
  ReadOptions ropts;
  ropts.max_skippable_internal_keys = 2;

  ASSERT_OK(Put("1", "val_1"));
  // Add more tombstones than max_skippable_internal_keys so that Next() fails.
  ASSERT_OK(Delete("2"));
  ASSERT_OK(Delete("3"));
  ASSERT_OK(Delete("4"));
  ASSERT_OK(Delete("5"));
  ASSERT_OK(Put("6", "val_6"));

  std::unique_ptr<Iterator> iter(NewIterator(ropts));
  iter->SeekToFirst();

  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "1");
  ASSERT_EQ(iter->value().ToString(), "val_1");

  // This should fail as incomplete due to too many non-visible internal keys on
  // the way to the next valid user key.
  iter->Next();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_TRUE(iter->status().IsIncomplete());

  // Get the internal key at which Next() failed.
  std::string prop_value;
  ASSERT_OK(iter->GetProperty("rocksdb.iterator.internal-key", &prop_value));
  ASSERT_EQ("4", prop_value);

  // Create a new iterator to seek to the internal key.
  std::unique_ptr<Iterator> iter2(NewIterator(ropts));
  iter2->Seek(prop_value);
  ASSERT_TRUE(iter2->Valid());
  ASSERT_OK(iter2->status());

  ASSERT_EQ(iter2->key().ToString(), "6");
  ASSERT_EQ(iter2->value().ToString(), "val_6");
}

// Reproduces a former bug where iterator would skip some records when DBIter
// re-seeks subiterator with Incomplete status.
TEST_P(DBIteratorTest, NonBlockingIterationBugRepro) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table_options;
  // Make sure the sst file has more than one block.
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Two records in sst file, each in its own block.
  ASSERT_OK(Put("b", ""));
  ASSERT_OK(Put("d", ""));
  ASSERT_OK(Flush());

  // Create a nonblocking iterator before writing to memtable.
  ReadOptions ropt;
  ropt.read_tier = kBlockCacheTier;
  std::unique_ptr<Iterator> iter(NewIterator(ropt));

  // Overwrite a key in memtable many times to hit
  // max_sequential_skip_in_iterations (which is 8 by default).
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Put("c", ""));
  }

  // Load the second block in sst file into the block cache.
  {
    std::unique_ptr<Iterator> iter2(NewIterator(ReadOptions()));
    iter2->Seek("d");
  }

  // Finally seek the nonblocking iterator.
  iter->Seek("a");
  // With the bug, the status used to be OK, and the iterator used to point to
  // "d".
  EXPECT_TRUE(iter->status().IsIncomplete());
}

TEST_P(DBIteratorTest, SeekBackwardAfterOutOfUpperBound) {
  ASSERT_OK(Put("a", ""));
  ASSERT_OK(Put("b", ""));
  ASSERT_OK(Flush());

  ReadOptions ropt;
  Slice ub = "b";
  ropt.iterate_upper_bound = &ub;

  std::unique_ptr<Iterator> it(dbfull()->NewIterator(ropt));
  it->SeekForPrev("a");
  ASSERT_TRUE(it->Valid());
  ASSERT_OK(it->status());
  ASSERT_EQ("a", it->key().ToString());
  it->Next();
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());
  it->SeekForPrev("a");
  ASSERT_OK(it->status());

  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("a", it->key().ToString());
}

TEST_P(DBIteratorTest, AvoidReseekLevelIterator) {
  Options options = CurrentOptions();
  options.compression = CompressionType::kNoCompression;
  BlockBasedTableOptions table_options;
  table_options.block_size = 800;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  Random rnd(301);
  std::string random_str = rnd.RandomString(180);

  ASSERT_OK(Put("1", random_str));
  ASSERT_OK(Put("2", random_str));
  ASSERT_OK(Put("3", random_str));
  ASSERT_OK(Put("4", random_str));
  // A new block
  ASSERT_OK(Put("5", random_str));
  ASSERT_OK(Put("6", random_str));
  ASSERT_OK(Put("7", random_str));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("8", random_str));
  ASSERT_OK(Put("9", random_str));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  int num_find_file_in_level = 0;
  int num_idx_blk_seek = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "LevelIterator::Seek:BeforeFindFile",
      [&](void* /*arg*/) { num_find_file_in_level++; });
  SyncPoint::GetInstance()->SetCallBack(
      "IndexBlockIter::Seek:0", [&](void* /*arg*/) { num_idx_blk_seek++; });
  SyncPoint::GetInstance()->EnableProcessing();

  {
    std::unique_ptr<Iterator> iter(NewIterator(ReadOptions()));
    iter->Seek("1");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(1, num_idx_blk_seek);

    iter->Seek("2");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(1, num_idx_blk_seek);

    iter->Seek("3");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(1, num_idx_blk_seek);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(1, num_idx_blk_seek);

    iter->Seek("5");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(2, num_idx_blk_seek);

    iter->Seek("6");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(2, num_idx_blk_seek);

    iter->Seek("7");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(1, num_find_file_in_level);
    ASSERT_EQ(3, num_idx_blk_seek);

    iter->Seek("8");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(2, num_find_file_in_level);
    // Still re-seek because "8" is the boundary key, which has
    // the same user key as the seek key.
    ASSERT_EQ(4, num_idx_blk_seek);

    iter->Seek("5");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(3, num_find_file_in_level);
    ASSERT_EQ(5, num_idx_blk_seek);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(3, num_find_file_in_level);
    ASSERT_EQ(5, num_idx_blk_seek);

    // Seek backward never triggers the index block seek to be skipped
    iter->Seek("5");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(3, num_find_file_in_level);
    ASSERT_EQ(6, num_idx_blk_seek);
  }

  SyncPoint::GetInstance()->DisableProcessing();
}

// MyRocks may change iterate bounds before seek. Simply test to make sure such
// usage doesn't break iterator.
TEST_P(DBIteratorTest, IterateBoundChangedBeforeSeek) {
  Options options = CurrentOptions();
  options.compression = CompressionType::kNoCompression;
  BlockBasedTableOptions table_options;
  table_options.block_size = 100;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  std::string value(50, 'v');
  Reopen(options);
  ASSERT_OK(Put("aaa", value));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("bbb", "v"));
  ASSERT_OK(Put("ccc", "v"));
  ASSERT_OK(Put("ddd", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("eee", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::string ub1 = "e";
  std::string ub2 = "c";
  Slice ub(ub1);
  ReadOptions read_opts1;
  read_opts1.iterate_upper_bound = &ub;
  Iterator* iter = NewIterator(read_opts1);
  // Seek and iterate accross block boundary.
  iter->Seek("b");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("bbb", iter->key());
  ub = Slice(ub2);
  iter->Seek("b");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("bbb", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;

  std::string lb1 = "a";
  std::string lb2 = "c";
  Slice lb(lb1);
  ReadOptions read_opts2;
  read_opts2.iterate_lower_bound = &lb;
  iter = NewIterator(read_opts2);
  iter->SeekForPrev("d");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("ccc", iter->key());
  lb = Slice(lb2);
  iter->SeekForPrev("d");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("ccc", iter->key());
  iter->Prev();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
}

TEST_P(DBIteratorTest, IterateWithLowerBoundAcrossFileBoundary) {
  ASSERT_OK(Put("aaa", "v"));
  ASSERT_OK(Put("bbb", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("ccc", "v"));
  ASSERT_OK(Put("ddd", "v"));
  ASSERT_OK(Flush());
  // Move both files to bottom level.
  ASSERT_OK(dbfull()->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  Slice lower_bound("b");
  ReadOptions read_opts;
  read_opts.iterate_lower_bound = &lower_bound;
  std::unique_ptr<Iterator> iter(NewIterator(read_opts));
  iter->SeekForPrev("d");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("ccc", iter->key());
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("bbb", iter->key());
  iter->Prev();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_P(DBIteratorTest, Blob) {
  Options options = CurrentOptions();
  options.enable_blob_files = true;
  options.max_sequential_skip_in_iterations = 2;
  options.statistics = CreateDBStatistics();

  Reopen(options);

  // Note: we have 4 KVs (3 of which are hidden) for key "b" and
  // max_sequential_skip_in_iterations is set to 2. Thus, we need to do a reseek
  // anytime we move from "b" to "c" or vice versa.
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "vb0"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "vb1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "vb2"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "vb3"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Flush());

  std::unique_ptr<Iterator> iter_guard(NewIterator(ReadOptions()));
  Iterator* const iter = iter_guard.get();

  iter->SeekToFirst();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  ASSERT_EQ(IterStatus(iter), "a->va");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 0);
  ASSERT_EQ(IterStatus(iter), "b->vb3");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "c->vc");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "(invalid)");
  iter->SeekToFirst();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "a->va");
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "(invalid)");

  iter->SeekToLast();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 1);
  ASSERT_EQ(IterStatus(iter), "c->vc");
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "b->vb3");
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "a->va");
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "(invalid)");
  iter->SeekToLast();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "c->vc");
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "(invalid)");

  iter->Seek("");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "a->va");
  iter->Seek("a");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "a->va");
  iter->Seek("ax");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "b->vb3");

  iter->SeekForPrev("d");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "c->vc");
  iter->SeekForPrev("c");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 2);
  ASSERT_EQ(IterStatus(iter), "c->vc");
  iter->SeekForPrev("bx");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 3);
  ASSERT_EQ(IterStatus(iter), "b->vb3");

  iter->Seek("b");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 3);
  ASSERT_EQ(IterStatus(iter), "b->vb3");
  iter->Seek("z");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 3);
  ASSERT_EQ(IterStatus(iter), "(invalid)");
  iter->SeekForPrev("b");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 4);
  ASSERT_EQ(IterStatus(iter), "b->vb3");
  iter->SeekForPrev("");
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 4);
  ASSERT_EQ(IterStatus(iter), "(invalid)");

  // Switch from reverse to forward
  iter->SeekToLast();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 4);
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 5);
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 5);
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 6);
  ASSERT_EQ(IterStatus(iter), "b->vb3");

  // Switch from forward to reverse
  iter->SeekToFirst();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 6);
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 6);
  iter->Next();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 7);
  iter->Prev();
  ASSERT_EQ(TestGetTickerCount(options, NUMBER_OF_RESEEKS_IN_ITERATION), 8);
  ASSERT_EQ(IterStatus(iter), "b->vb3");
}

INSTANTIATE_TEST_CASE_P(DBIteratorTestInstance, DBIteratorTest,
                        testing::Values(true, false));

// Tests how DBIter work with ReadCallback
class DBIteratorWithReadCallbackTest : public DBIteratorTest {};

#ifdef OS_LINUX
TEST_F(DBIteratorWithReadCallbackTest,
       PrevReseekVisibilityScanChecksQueryAbort) {
  class TestReadCallback : public ReadCallback {
   public:
    explicit TestReadCallback(SequenceNumber max_visible_seq)
        : ReadCallback(max_visible_seq) {}

    bool IsVisibleFullCheck(SequenceNumber seq) override {
      return seq <= max_visible_seq_;
    }
  };

  Options options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 2;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put("b", "visible"));
  }
  ASSERT_OK(Put("c", "vc"));
  TestReadCallback callback(db_->GetLatestSequenceNumber());
  ASSERT_OK(Put("b", "hidden"));

  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      db_->DefaultColumnFamily());
  auto* cfd = cfh->cfd();
  DBImpl* db_impl = dbfull();
  SuperVersion* super_version = cfd->GetReferencedSuperVersion(db_impl);
  std::unique_ptr<Iterator> iter(
      db_impl->NewIteratorImpl(ReadOptions(), cfh, super_version,
                               db_->GetLatestSequenceNumber(), &callback));
  iter->Seek("c");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());

  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/0);
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), "b");
    // One check reaches "b", two trigger the reseek, one skips the invisible
    // value, and two finish positioning before "b".
    ASSERT_EQ(abort.check_count(), 6);
  }

  super_version = cfd->GetReferencedSuperVersion(db_impl);
  iter.reset(db_impl->NewIteratorImpl(ReadOptions(), cfh, super_version,
                                      db_->GetLatestSequenceNumber(),
                                      &callback));
  iter->Seek("c");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  {
    ScopedQueryAbort abort(/*abort_after_check_count=*/4);
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsAborted());
    ASSERT_EQ(abort.check_count(), 4);
  }
}
#endif  // OS_LINUX

TEST_F(DBIteratorWithReadCallbackTest, ReadCallback) {
  class TestReadCallback : public ReadCallback {
   public:
    explicit TestReadCallback(SequenceNumber _max_visible_seq)
        : ReadCallback(_max_visible_seq) {}

    bool IsVisibleFullCheck(SequenceNumber seq) override {
      return seq <= max_visible_seq_;
    }
  };

  ASSERT_OK(Put("foo", "v1"));
  ASSERT_OK(Put("foo", "v2"));
  ASSERT_OK(Put("foo", "v3"));
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("z", "vz"));
  SequenceNumber seq1 = db_->GetLatestSequenceNumber();
  TestReadCallback callback1(seq1);
  ASSERT_OK(Put("foo", "v4"));
  ASSERT_OK(Put("foo", "v5"));
  ASSERT_OK(Put("bar", "v7"));

  SequenceNumber seq2 = db_->GetLatestSequenceNumber();
  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      db_->DefaultColumnFamily());
  auto* cfd = cfh->cfd();
  // The iterator are suppose to see data before seq1.
  DBImpl* db_impl = dbfull();
  SuperVersion* super_version = cfd->GetReferencedSuperVersion(db_impl);
  Iterator* iter = db_impl->NewIteratorImpl(ReadOptions(), cfh, super_version,
                                            seq2, &callback1);

  // Seek
  // The latest value of "foo" before seq1 is "v3"
  iter->Seek("foo");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v3", iter->value());
  // "bar" is not visible to the iterator. It will move on to the next key
  // "foo".
  iter->Seek("bar");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v3", iter->value());

  // Next
  // Seek to "a"
  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("va", iter->value());
  // "bar" is not visible to the iterator. It will move on to the next key
  // "foo".
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v3", iter->value());

  // Prev
  // Seek to "z"
  iter->Seek("z");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("vz", iter->value());
  // The previous key is "foo", which is visible to the iterator.
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v3", iter->value());
  // "bar" is not visible to the iterator. It will move on to the next key "a".
  iter->Prev();  // skipping "bar"
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("a", iter->key());
  ASSERT_EQ("va", iter->value());

  // SeekForPrev
  // The previous key is "foo", which is visible to the iterator.
  iter->SeekForPrev("y");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v3", iter->value());
  // "bar" is not visible to the iterator. It will move on to the next key "a".
  iter->SeekForPrev("bar");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("a", iter->key());
  ASSERT_EQ("va", iter->value());

  delete iter;

  // Prev beyond max_sequential_skip_in_iterations
  uint64_t num_versions =
      CurrentOptions().max_sequential_skip_in_iterations + 10;
  for (uint64_t i = 0; i < num_versions; i++) {
    ASSERT_OK(Put("bar", std::to_string(i)));
  }
  SequenceNumber seq3 = db_->GetLatestSequenceNumber();
  TestReadCallback callback2(seq3);
  ASSERT_OK(Put("bar", "v8"));
  SequenceNumber seq4 = db_->GetLatestSequenceNumber();

  // The iterator is suppose to see data before seq3.
  super_version = cfd->GetReferencedSuperVersion(db_impl);
  iter = db_impl->NewIteratorImpl(ReadOptions(), cfh, super_version, seq4,
                                  &callback2);
  // Seek to "z", which is visible.
  iter->Seek("z");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("vz", iter->value());
  // Previous key is "foo" and the last value "v5" is visible.
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("foo", iter->key());
  ASSERT_EQ("v5", iter->value());
  // Since the number of values of "bar" is more than
  // max_sequential_skip_in_iterations, Prev() will ultimately fallback to
  // seek in forward direction. Here we test the fallback seek is correct.
  // The last visible value should be (num_versions - 1), as "v8" is not
  // visible.
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("bar", iter->key());
  ASSERT_EQ(std::to_string(num_versions - 1), iter->value());

  delete iter;
}

TEST_F(DBIteratorTest, BackwardIterationOnInplaceUpdateMemtable) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.inplace_update_support = false;
  options.env = env_;
  DestroyAndReopen(options);
  constexpr int kNumKeys = 10;

  // Write kNumKeys to WAL.
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), "val"));
  }
  ReadOptions read_opts;
  read_opts.total_order_seek = true;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    int count = 0;
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kNumKeys, count);
  }

  // Reopen and rebuild the memtable from WAL.
  options.create_if_missing = false;
  options.avoid_flush_during_recovery = true;
  options.inplace_update_support = true;
  options.allow_concurrent_memtable_write = false;
  Reopen(options);
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    iter->SeekToLast();
    // Backward iteration not supported due to inplace_update_support = true.
    ASSERT_TRUE(iter->status().IsNotSupported());
    ASSERT_FALSE(iter->Valid());
  }

  // An older version of the key in an SST puts a MergingIterator above the
  // memtable, which must still report the memtable value as mutable.
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(kNumKeys - 1), "new"));
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
    iter->SeekToLast();
    ASSERT_TRUE(iter->status().IsNotSupported());
    ASSERT_FALSE(iter->Valid());
  }
}

TEST_F(DBIteratorTest, IteratorRefreshReturnSV) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  SyncPoint::GetInstance()->SetCallBack(
      "ArenaWrappedDBIter::Refresh:SV", [&](void*) {
        ASSERT_OK(db_->Put(WriteOptions(), "dummy", "new SV"));
        // This makes the local SV obselete.
        ASSERT_OK(Flush());
        SyncPoint::GetInstance()->DisableProcessing();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(iter->Refresh());
  iter.reset();
  // iter used to not cleanup SV, so the Close() below would hit an assertion
  // error.
  Close();
}

TEST_F(DBIteratorTest, ErrorWhenReadFile) {
  // This is to test a bug that is fixed in
  // https://github.com/meta/rocksdb/pull/11782.
  //
  // Ingest error when reading from a file, and
  // see if Iterator handles it correctly.
  Options opts = CurrentOptions();
  opts.num_levels = 7;
  opts.compression = kNoCompression;
  BlockBasedTableOptions bbto;
  // Always do I/O
  bbto.no_block_cache = true;
  opts.table_factory.reset(NewBlockBasedTableFactory(bbto));
  DestroyAndReopen(opts);

  // Set up LSM
  // L5: F1 [key0, key99], F2 [key100, key199]
  // L6:        F3 [key50, key149]
  Random rnd(301);
  const int kValLen = 100;
  for (int i = 50; i < 150; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(kValLen)));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  std::vector<std::string> values;
  for (int i = 0; i < 100; ++i) {
    values.emplace_back(rnd.RandomString(kValLen));
    ASSERT_OK(Put(Key(i), values.back()));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);

  for (int i = 100; i < 200; ++i) {
    values.emplace_back(rnd.RandomString(kValLen));
    ASSERT_OK(Put(Key(i), values.back()));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);

  ASSERT_EQ(2, NumTableFilesAtLevel(5));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));

  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  // Get file names for F1, F2 and F3.
  // These are file names, not full paths.
  std::string f1;
  std::string f2;
  std::string f3;
  for (auto& file_meta : files) {
    if (file_meta.level == 6) {
      f3 = file_meta.name;
    } else {
      if (file_meta.smallestkey == Key(0)) {
        f1 = file_meta.name;
      } else {
        f2 = file_meta.name;
      }
    }
  }
  ASSERT_TRUE(!f1.empty());
  ASSERT_TRUE(!f2.empty());
  ASSERT_TRUE(!f3.empty());

  std::string error_file;
  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::Read::BeforeReturn",
      [&error_file](void* io_s_ptr) {
        auto p = static_cast<std::pair<std::string*, IOStatus*>*>(io_s_ptr);
        if (p->first->find(error_file) != std::string::npos) {
          *p->second = IOStatus::IOError();
          p->second->SetRetryable(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // Error reading F1
  error_file = f1;
  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  iter->SeekToFirst();
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  // This does not require reading the first block.
  iter->Seek(Key(90));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[90]);
  // iter has ok status before this Seek.
  iter->Seek(Key(1));
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());

  // Error reading F2
  error_file = f2;
  iter.reset(db_->NewIterator(ReadOptions()));
  iter->Seek(Key(99));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[99]);
  // Need to read from F2.
  iter->Next();
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  iter->Seek(Key(190));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[190]);
  // Seek for first key of F2.
  iter->Seek(Key(100));
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  iter->SeekToLast();
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[199]);
  // SeekForPrev for first key of F2.
  iter->SeekForPrev(Key(100));
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  // Does not read first block (offset 0).
  iter->SeekForPrev(Key(98));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[98]);

  // Error reading F3
  error_file = f3;
  iter.reset(db_->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  iter->Seek(Key(50));
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  iter->SeekForPrev(Key(50));
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  // Does not read file 3
  iter->Seek(Key(150));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[150]);

  // Test when file read error occurs during Prev().
  // This requires returning an error when reading near the end of a file
  // instead of offset 0.
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::Read::AnyOffset", [&f1](void* pair_ptr) {
        auto p = static_cast<std::pair<std::string*, IOStatus*>*>(pair_ptr);
        if (p->first->find(f1) != std::string::npos) {
          *p->second = IOStatus::IOError();
          p->second->SetRetryable(true);
        }
      });
  iter->SeekForPrev(Key(101));
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), values[101]);
  // DBIter will not stop at Key(100) since it needs
  // to make sure the key it returns has the max sequence number for Key(100).
  // So it will call MergingIterator::Prev() which will read F1.
  iter->Prev();
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  SyncPoint::GetInstance()->DisableProcessing();
  iter->Reset();
}

TEST_F(DBIteratorTest, IteratorsConsistentViewImplicitSnapshot) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"cf_1", "cf_2"}, options);

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                  "cf" + std::to_string(i) + "_val"));
  }

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkFlush:done",
        "DBImpl::MultiCFSnapshot::BeforeCheckingSnapshot"}});

  bool flushed = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::AfterRefSV", [&](void* /*arg*/) {
        if (!flushed) {
          for (int i = 0; i < 3; ++i) {
            ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                          "cf" + std::to_string(i) + "_val_new"));
          }
          // After SV is obtained for the first CF, flush for the second CF
          ASSERT_OK(Flush(1));
          flushed = true;
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  ReadOptions read_options;
  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(read_options, handles_, &iters));

  for (int i = 0; i < 3; ++i) {
    auto iter = iters[i];
    ASSERT_OK(iter->status());
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "cf" + std::to_string(i) + "_key->cf" +
                                    std::to_string(i) + "_val_new");
  }
  for (auto* iter : iters) {
    delete iter;
  }

  // Thread-local SVs are no longer obsolete nor in use
  for (int i = 0; i < 3; ++i) {
    auto* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(handles_[i])->cfd();
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVObsolete);
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
  }
}

TEST_F(DBIteratorTest, IteratorsConsistentViewExplicitSnapshot) {
  Options options = GetDefaultOptions();
  options.atomic_flush = true;
  CreateAndReopenWithCF({"cf_1", "cf_2"}, options);

  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                  "cf" + std::to_string(i) + "_val"));
  }

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkFlush:done",
        "DBImpl::MultiCFSnapshot::BeforeCheckingSnapshot"}});

  bool flushed = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MultiCFSnapshot::AfterRefSV", [&](void* /*arg*/) {
        if (!flushed) {
          for (int i = 0; i < 3; ++i) {
            ASSERT_OK(Put(i, "cf" + std::to_string(i) + "_key",
                          "cf" + std::to_string(i) + "_val_new"));
          }
          // After SV is obtained for the first CF, do the atomic flush()
          ASSERT_OK(Flush());
          flushed = true;
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  // Explicit snapshot wouldn't force reloading all svs. We should expect old
  // values
  const Snapshot* snapshot = db_->GetSnapshot();
  ReadOptions read_options;
  read_options.snapshot = snapshot;
  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(read_options, handles_, &iters));

  for (int i = 0; i < 3; ++i) {
    auto iter = iters[i];
    ASSERT_OK(iter->status());
    iter->SeekToFirst();
    ASSERT_EQ(IterStatus(iter), "cf" + std::to_string(i) + "_key->cf" +
                                    std::to_string(i) + "_val");
  }
  db_->ReleaseSnapshot(snapshot);
  for (auto* iter : iters) {
    delete iter;
  }

  // Thread-local SV for cf_0 is obsolete (atomic flush happened after the first
  // SV Ref)
  auto* cfd0 =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles_[0])->cfd();
  ASSERT_EQ(cfd0->TEST_GetLocalSV()->Get(), SuperVersion::kSVObsolete);
  ASSERT_NE(cfd0->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);

  // Rest are not InUse nor Obsolete
  for (int i = 1; i < 3; ++i) {
    auto* cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(handles_[i])->cfd();
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVObsolete);
    ASSERT_NE(cfd->TEST_GetLocalSV()->Get(), SuperVersion::kSVInUse);
  }
}

TEST_F(DBIteratorTest, NewIteratorsWithPerColumnFamilyReadOptions) {
  Options options = GetDefaultOptions();
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  CreateAndReopenWithCF({"cf_1"}, options);

  ASSERT_OK(Put(0, "b1", "default_value"));
  ASSERT_OK(Put(1, "b1", "cf_1_value"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  ReadOptions prefix_read_options;
  prefix_read_options.total_order_seek = false;
  ReadOptions total_order_read_options;
  total_order_read_options.total_order_seek = true;
  std::vector<ReadOptions> read_options = {prefix_read_options,
                                           total_order_read_options};
  std::vector<Iterator*> iterators;
  ASSERT_OK(db_->NewIterators(read_options, handles_, &iterators));
  ASSERT_EQ(2U, iterators.size());

  iterators[0]->Seek("a9");
  ASSERT_FALSE(iterators[0]->Valid());
  ASSERT_OK(iterators[0]->status());
  iterators[1]->Seek("a9");
  ASSERT_TRUE(iterators[1]->Valid());
  ASSERT_EQ("b1", iterators[1]->key());
  ASSERT_OK(iterators[1]->status());

  for (auto* iterator : iterators) {
    delete iterator;
  }
}

TEST_F(DBIteratorTest, NewIteratorsPerColumnFamilyOptionsValidation) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"cf_1"}, options);

  std::vector<Iterator*> iterators;
  ASSERT_TRUE(
      db_->NewIterators(std::vector<ReadOptions>(1), handles_, &iterators)
          .IsInvalidArgument());

  std::vector<ReadOptions> read_options(2);
  read_options[1].tailing = true;
  ASSERT_TRUE(db_->NewIterators(read_options, handles_, &iterators)
                  .IsInvalidArgument());

  read_options[1].tailing = false;
  const Snapshot* first_snapshot = db_->GetSnapshot();
  ASSERT_OK(Put(0, "key", "value"));
  const Snapshot* second_snapshot = db_->GetSnapshot();
  read_options[0].snapshot = second_snapshot;
  read_options[1].snapshot = second_snapshot;
  ASSERT_OK(db_->NewIterators(read_options, handles_, &iterators));
  for (auto* iterator : iterators) {
    delete iterator;
  }

  read_options[0].snapshot = first_snapshot;
  read_options[1].snapshot = second_snapshot;
  ASSERT_TRUE(db_->NewIterators(read_options, handles_, &iterators)
                  .IsInvalidArgument());
  db_->ReleaseSnapshot(first_snapshot);
  db_->ReleaseSnapshot(second_snapshot);
}

TEST_F(DBIteratorTest,
       ReadOnlyNewIteratorsAllowsTableFilterWithRangeConversion) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "value"));
  ASSERT_OK(Flush());
  ASSERT_OK(ReadOnlyReopen(options));

  std::function<bool(const TableProperties&)> table_filter =
      [](const TableProperties&) { return true; };
  ReadOptions read_options;
  read_options.table_filter = &table_filter;
  const std::vector<ReadOptions> per_cf_read_options = {read_options};
  const std::vector<ColumnFamilyHandle*> column_families = {
      db_->DefaultColumnFamily()};
  for (bool use_per_cf_read_options : {false, true}) {
    std::vector<Iterator*> iterators;
    const Status s =
        use_per_cf_read_options
            ? db_->NewIterators(per_cf_read_options, column_families,
                                &iterators)
            : db_->NewIterators(read_options, column_families, &iterators);
    ASSERT_OK(s);
    ASSERT_EQ(1U, iterators.size());
    iterators[0]->SeekToFirst();
    ASSERT_OK(iterators[0]->status());
    ASSERT_TRUE(iterators[0]->Valid());
    ASSERT_EQ("key", iterators[0]->key());
    delete iterators[0];
  }
}

TEST_P(DBIteratorTest, MemtableOpsScanFlushTriggerWithSeek) {
  // Tests that option memtable_op_scan_flush_trigger works when the limit
  // is reached during a Seek() operation.
  const int kTrigger = 10;
  Random* r = Random::GetTLSInstance();

  for (int trigger : {kTrigger, kTrigger + 1}) {
    for (bool delete_only : {false, true}) {
      Options options;
      options.create_if_missing = true;
      options.memtable_op_scan_flush_trigger = trigger;
      options.level_compaction_dynamic_level_bytes = true;
      DestroyAndReopen(options);

      // Base data that will be covered by a consecutive sequence of tombstones.
      int kNumKeys = delete_only ? kTrigger : kTrigger / 2;
      for (int i = 0; i < kNumKeys; ++i) {
        ASSERT_OK(Put(Key(i), r->RandomString(100)));
      }
      ASSERT_OK(Flush());
      ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
      ASSERT_EQ(1, NumTableFilesAtLevel(6));

      if (delete_only) {
        for (int i = 0; i < kNumKeys; ++i) {
          ASSERT_OK(SingleDelete(Key(i)));
        }
      } else {
        for (int i = 0; i < kNumKeys; ++i) {
          ASSERT_OK(Put(Key(i), r->RandomString(100)));
        }
        for (int i = 0; i < kNumKeys; ++i) {
          ASSERT_OK(Delete(Key(i)));
        }
      }

      SetPerfLevel(PerfLevel::kEnableCount);
      get_perf_context()->Reset();
      ReadOptions ro;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));

      // Seek to the first key, this will scan through all the tombstones and
      // hidden puts
      iter->Seek(Key(0));
      ASSERT_FALSE(
          iter->Valid());  // All keys are deleted, so iterator is not valid
      ASSERT_OK(iter->status());
      ASSERT_EQ(get_perf_context()->next_on_memtable_count, kTrigger);

      // Skipping kNumTrigger memtable entries in a single iterator operation
      // should mark the memtable for flush.
      //
      // At the end of a write, we check and update memtable to request a flush
      ASSERT_OK(Put(Key(11), "val"));
      // Before a write, we schedule memtables for flush if requested.
      ASSERT_OK(Put(Key(12), "val"));
      ASSERT_OK(db_->WaitForCompact({}));

      if (trigger <= kTrigger) {
        // Check if memtable was flushed due to scan trigger
        ASSERT_EQ(1, NumTableFilesAtLevel(0));
        uint64_t val = 0;
        ASSERT_TRUE(
            db_->GetIntProperty("rocksdb.num-deletes-active-mem-table", &val));
        ASSERT_EQ(0, val);
      } else {
        ASSERT_EQ(0, NumTableFilesAtLevel(0));
        uint64_t val = 0;
        ASSERT_TRUE(
            db_->GetIntProperty("rocksdb.num-deletes-active-mem-table", &val));
        ASSERT_EQ(kNumKeys, val);
      }
    }
  }
}

TEST_P(DBIteratorTest, MemtableOpsScanFlushTriggerWithNext) {
  // Tests that option memtable_op_scan_flush_trigger works when the limit
  // is reached during a Next() operation, and not trigger a flush when
  // the limit is reached across multiple Next() operations.
  const int kTrigger = 10;
  Random* r = Random::GetTLSInstance();

  for (int trigger : {kTrigger, kTrigger + 1}) {
    for (bool delete_only : {false, true}) {
      Options options;
      options.create_if_missing = true;
      options.memtable_op_scan_flush_trigger = trigger;
      options.level_compaction_dynamic_level_bytes = true;
      DestroyAndReopen(options);

      // Base data that will be covered by a consecutive sequence of tombstones.
      int kNumKeys = delete_only ? kTrigger : kTrigger / 2;
      for (int i = 0; i <= kNumKeys; ++i) {
        ASSERT_OK(Put(Key(i), r->RandomString(100)));
      }
      ASSERT_OK(Flush());
      ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
      ASSERT_EQ(1, NumTableFilesAtLevel(6));

      ASSERT_OK(Put(Key(0), "val"));
      if (delete_only) {
        for (int i = 1; i <= kNumKeys; ++i) {
          ASSERT_OK(SingleDelete(Key(i)));
        }
      } else {
        for (int i = 1; i <= kNumKeys; ++i) {
          ASSERT_OK(Put(Key(i), r->RandomString(100)));
        }
        for (int i = 1; i <= kNumKeys; ++i) {
          ASSERT_OK(Delete(Key(i)));
        }
      }

      // Total number of tombstones and hidden puts scanned across multiple
      // Next() operations below will be kTrigger, and it should not trigger a
      // flush when the limit is kTrigger + 1.
      ASSERT_OK(Put(Key(kNumKeys + 1), "v1"));
      ASSERT_OK(Delete(Key(kNumKeys + 2)));
      ASSERT_OK(Put(Key(kNumKeys + 3), "v3"));

      SetPerfLevel(PerfLevel::kEnableCount);
      get_perf_context()->Reset();
      ReadOptions ro;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      iter->Seek(Key(0));
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->value(), "val");
      ASSERT_OK(iter->status());
      ASSERT_EQ(get_perf_context()->next_on_memtable_count, 0);
      iter->Next();
      // kTrigger tombstones and invisible puts and 1 for the visible put
      ASSERT_EQ(get_perf_context()->next_on_memtable_count, kTrigger + 1);
      iter->Next();
      ASSERT_EQ(get_perf_context()->next_on_memtable_count, kTrigger + 3);

      // Skipping kNumTrigger memtable entries in a single iterator operation
      // should mark the memtable for flush.
      //
      // At the end of a write, we check and update memtable to request a flush
      ASSERT_OK(Put(Key(11), "val"));
      // Before a write, we schedule memtables for flush if requested.
      ASSERT_OK(Put(Key(12), "val"));
      ASSERT_OK(db_->WaitForCompact({}));

      if (trigger <= kTrigger) {
        // Check if memtable was flushed due to scan trigger
        ASSERT_EQ(1, NumTableFilesAtLevel(0));
        uint64_t val = 0;
        ASSERT_TRUE(
            db_->GetIntProperty("rocksdb.num-deletes-active-mem-table", &val));
        ASSERT_EQ(0, val);
      } else {
        uint64_t val = 0;
        ASSERT_TRUE(
            db_->GetIntProperty("rocksdb.num-deletes-active-mem-table", &val));
        ASSERT_EQ(kNumKeys + 1, val);
      }
    }
  }
}

TEST_P(DBIteratorTest, AverageMemtableOpsScanFlushTrigger) {
  // Tests option memtable_avg_op_scan_flush_trigger with
  // long tombstone sequences.
  Random* r = Random::GetTLSInstance();

  const int kAvgTrigger = 10;
  const int kMaxTrigger = 500;
  Options options;
  options.create_if_missing = true;
  options.memtable_op_scan_flush_trigger = kMaxTrigger;
  options.memtable_avg_op_scan_flush_trigger = kAvgTrigger;
  options.level_compaction_dynamic_level_bytes = true;
  DestroyAndReopen(options);

  const int kNumKeys = 1000;
  // Base data that will be covered by a consecutive sequence of tombstones.
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), r->RandomString(50)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));

  for (int i = 0; i < kNumKeys; ++i) {
    // We issue slightly more deletions than kAvgTrigger between visible keys
    // to ensure avg skipped entries exceed kAvgTrigger.
    if (i % (kAvgTrigger + 2) != 0) {
      ASSERT_OK(SingleDelete(Key(i)));
    }
  }

  // Each operation, except the first Seek, is expected to see kAvgTrigger + 1
  // tombstones (from the active memtable) before it finds the next visible key.
  SetPerfLevel(PerfLevel::kEnableCount);
  get_perf_context()->Reset();
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek(Key(1));
  ASSERT_EQ(get_perf_context()->next_on_memtable_count, kAvgTrigger + 1);
  iter.reset();
  // Should not flush since total entries skipped is below
  // memtable_op_scan_flush_trigger
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(db_->WaitForCompact({}));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));

  get_perf_context()->Reset();
  iter.reset(db_->NewIterator(ReadOptions()));
  int num_ops = 1;
  uint64_t num_skipped = 0;
  iter->Seek(Key(0));
  ASSERT_EQ(iter->key(), Key(0));
  uint64_t last_memtable_next_count =
      get_perf_context()->next_on_memtable_count;
  iter->Next();
  num_ops++;
  while (iter->Valid()) {
    ASSERT_OK(iter->status());
    uint64_t num_skipped_in_op =
        get_perf_context()->next_on_memtable_count - last_memtable_next_count;
    ASSERT_GE(num_skipped_in_op, kAvgTrigger + 1);
    last_memtable_next_count = get_perf_context()->next_on_memtable_count;
    num_skipped += num_skipped_in_op;
    iter->Next();
    num_ops++;
  }
  // During iterator destruction we mark memtable for flush
  iter.reset();

  // avg trigger
  ASSERT_GE(num_skipped, kAvgTrigger * num_ops);
  // memtable_op_scan_flush_trigger
  ASSERT_GE(num_skipped, kMaxTrigger);
  // Average hidden entries scanned from memtable per operation is more than
  // kAvgTrigger and the total skipped is more than
  // memtable_op_scan_flush_trigger, the current memtable should be marked for
  // flush. The following two writes will trigger the flush.
  ASSERT_OK(Put(Key(0), "dummy write"));
  // Before a write, we schedule memtables for flush if requested.
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(db_->WaitForCompact({}));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
}

TEST_P(DBIteratorTest, AverageMemtableOpsScanFlushTriggerByOverwrites) {
  // Tests option memtable_avg_op_scan_flush_trigger with overwrites to keys.
  Random* r = Random::GetTLSInstance();

  const int kAvgTrigger = 25;
  Options options;
  options.create_if_missing = true;
  options.memtable_op_scan_flush_trigger = 250;
  options.memtable_avg_op_scan_flush_trigger = kAvgTrigger;
  options.level_compaction_dynamic_level_bytes = true;
  DestroyAndReopen(options);

  const int kNumKeys = 100;
  // Base data that will be covered by a consecutive sequence of tombstones.
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), r->RandomString(50)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));

  // One visible key every 10 keys.
  // Each non-visible user key has 3 non-visible entries in the active memtable.
  for (int i = 0; i < kNumKeys; ++i) {
    if (i % 10 != 0) {
      ASSERT_OK(Put(Key(i), r->RandomString(50)));
      ASSERT_OK(Put(Key(i), r->RandomString(50)));
      ASSERT_OK(Delete(Key(i)));
    }
  }

  SetPerfLevel(PerfLevel::kEnableCount);
  get_perf_context()->Reset();
  ReadOptions ro;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  iter->Seek(Key(1));
  ASSERT_GT(get_perf_context()->next_on_memtable_count, kAvgTrigger);
  // Re-seek to trigger check for flush trigger
  iter->Seek(Key(1));
  // Should not flush since total entries skipped is below
  // memtable_op_scan_flush_trigger
  ASSERT_FALSE(static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())
                   ->cfd()
                   ->mem()
                   ->IsMarkedForFlush());
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(db_->WaitForCompact({}));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  get_perf_context()->Reset();

  int num_ops = 1;
  iter->Seek(Key(1));
  while (iter->Valid()) {
    num_ops++;
    iter->Next();
  }
  ASSERT_GT(get_perf_context()->next_on_memtable_count, num_ops * kAvgTrigger);

  // Re-seek should check conditions for marking memtable for flush
  iter->Seek(Key(80));

  // Average hidden entries scanned from memtable per operation is 2.
  ASSERT_OK(Put(Key(0), "dummy write"));
  // Before a write, we schedule memtables for flush if requested.
  ASSERT_OK(Put(Key(0), "dummy write"));
  ASSERT_OK(db_->WaitForCompact({}));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
}

TEST_P(DBIteratorTest, PrefixSameAsStartSeekToNonInDomainKey) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(3));
  DestroyAndReopen(options);

  ASSERT_OK(Put("abc1", "v1"));
  ASSERT_OK(Put("abc2", "v2"));
  ASSERT_OK(Put("abc3", "v3"));

  // Seek to "ab" (2 bytes) -- out-of-domain for FixedPrefixTransform(3).
  // ShouldSetPrefix returns false for out-of-domain targets, so no prefix
  // constraint is set. The seek should find "abc1" and iteration should
  // proceed without prefix_same_as_start enforcement.
  ReadOptions ro;
  ro.prefix_same_as_start = true;
  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
  iter->Seek("ab");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "abc1");
  ASSERT_EQ(iter->value().ToString(), "v1");

  // Since prefix_ was not set (out-of-domain seek target), Next should
  // continue without prefix boundary checking.
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "abc2");

  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "abc3");
}

TEST_P(DBIteratorTest, PrefixSameAsStartIteratePastOutOfDomainKey) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  // FixedPrefixTransform(3): keys shorter than 3 bytes are out-of-domain.
  options.prefix_extractor.reset(NewFixedPrefixTransform(3));
  DestroyAndReopen(options);

  ASSERT_OK(Put("abc1", "v1"));
  ASSERT_OK(Put("abc2", "v2"));
  ASSERT_OK(Put("zz", "short"));  // out-of-domain: only 2 bytes

  ReadOptions ro;
  ro.prefix_same_as_start = true;
  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
  iter->Seek("abc1");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "abc1");

  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), "abc2");

  // Next encounters "zz" (out-of-domain for FixedPrefixTransform(3)).
  // PrefixCheck returns false for out-of-domain keys, so the iterator
  // invalidates cleanly instead of calling Transform() on the short key.
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

class DBMultiScanIteratorTest : public DBTestBase,
                                public ::testing::WithParamInterface<bool> {
 public:
  DBMultiScanIteratorTest()
      : DBTestBase("db_multi_scan_iterator_test", /*env_do_fsync=*/true) {}

  void CheckReverseRanges(
      const MultiScanArgs& args,
      const std::vector<std::vector<std::string>>& expected,
      const Slice* timestamp) {
    ReadOptions ro;
    ro.fill_cache = GetParam();
    ro.timestamp = timestamp;
    std::vector<std::vector<std::string>> actual;

    try {
      std::unique_ptr<MultiScan> scan =
          dbfull()->NewMultiScan(ro, db_->DefaultColumnFamily(), args);
      ASSERT_NE(nullptr, scan);
      for (auto& range : *scan) {
        actual.emplace_back();
        for (const auto& row : range) {
          actual.back().push_back(row.first.ToString());
        }
      }
    } catch (MultiScanException& ex) {
      FAIL() << ex.status().ToString();
    }
    ASSERT_EQ(expected, actual);

    // Keep the bound objects alive and update them in preparation order.
    Slice lower = *args.GetScanRanges().front().range.start;
    Slice upper = *args.GetScanRanges().front().range.limit;
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;

    std::unique_ptr<Iterator> it(db_->NewIterator(ro));
    it->Prepare(args);
    ASSERT_OK(it->status());

    actual.clear();
    for (const auto& opt : args.GetScanRanges()) {
      lower = *opt.range.start;
      upper = *opt.range.limit;
      actual.emplace_back();
      for (it->SeekForPrev(upper); it->Valid(); it->Prev()) {
        actual.back().push_back(it->key().ToString());
      }
      ASSERT_OK(it->status());
    }
    ASSERT_EQ(expected, actual);
  }
};

// Param 0: ReadOptions::fill_cache
INSTANTIATE_TEST_CASE_P(DBMultiScanIteratorTest, DBMultiScanIteratorTest,
                        ::testing::Bool());

TEST_P(DBMultiScanIteratorTest, BasicTest) {
  auto options = CurrentOptions();
  DestroyAndReopen(options);

  // Create a file
  for (int i = 0; i < 100; ++i) {
    std::stringstream ss;
    ss << std::setw(2) << std::setfill('0') << i;
    ASSERT_OK(Put("k" + ss.str(), "val" + ss.str()));
  }
  ASSERT_OK(Flush());

  std::vector<std::string> key_ranges({"k03", "k10", "k25", "k50"});
  ReadOptions ro;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int idx = 0;
    int count = 0;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(it.first.ToString().compare(key_ranges[idx]), 0);
        ASSERT_LT(it.first.ToString().compare(key_ranges[idx + 1]), 0);
        count++;
      }
      idx += 2;
    }
    ASSERT_EQ(count, 32);
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, MixedBoundsTest) {
  auto options = CurrentOptions();
  DestroyAndReopen(options);
  // Create a file
  for (int i = 0; i < 100; ++i) {
    std::stringstream ss;
    ss << std::setw(2) << std::setfill('0') << i;
    ASSERT_OK(Put("k" + ss.str(), "val" + ss.str()));
  }
  ASSERT_OK(Flush());

  std::vector<std::string> key_ranges(
      {"k03", "k10", "k25", "k50", "k75", "k90"});
  ReadOptions ro;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2]);
  scan_options.insert(key_ranges[4], key_ranges[5]);
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int idx = 0;
    int count = 0;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(
            it.first.ToString().compare(
                scan_options.GetScanRanges()[idx].range.start->ToString()),
            0);
        if (scan_options.GetScanRanges()[idx].range.limit) {
          ASSERT_LT(
              it.first.ToString().compare(
                  scan_options.GetScanRanges()[idx].range.limit->ToString()),
              0);
        }
        count++;
      }
      idx++;
    }
    ASSERT_EQ(count, 97);
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();
  scan_options = MultiScanArgs(BytewiseComparator());
  scan_options.insert(key_ranges[0]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.insert(key_ranges[4]);
  iter = dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int idx = 0;
    int count = 0;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(
            it.first.ToString().compare(
                scan_options.GetScanRanges()[idx].range.start->ToString()),
            0);
        if (scan_options.GetScanRanges()[idx].range.limit) {
          ASSERT_LT(
              it.first.ToString().compare(
                  scan_options.GetScanRanges()[idx].range.limit->ToString()),
              0);
        }
        count++;
      }
      idx++;
    }
    ASSERT_EQ(count, 147);
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, RangeAcrossFiles) {
  auto options = CurrentOptions();
  options.target_file_size_base = 100 << 10;  // 20KB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  auto rnd = Random::GetTLSInstance();
  // Write ~200KB data
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(Key(i), rnd->RandomString(2 << 10)));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_EQ(2, NumTableFilesAtLevel(49));
  std::vector<std::string> key_ranges({Key(10), Key(90)});
  ReadOptions ro;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int i = 10;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_EQ(it.first.ToString(), Key(i));
        ++i;
      }
    }
    ASSERT_EQ(i, 90);
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, SortedRangesSkipIODispatcherSort) {
  auto options = CurrentOptions();
  options.target_file_size_base = 100 << 10;
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  auto key = [](int i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    return ss.str();
  };

  auto rnd = Random::GetTLSInstance();
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(key(i), rnd->RandomString(2 << 10)));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_EQ(2, NumTableFilesAtLevel(49));

  int sort_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "IODispatcherImpl::SubmitJob:SortBlockHandles",
      [&](void* /*arg*/) { ++sort_count; });
  SyncPoint::GetInstance()->EnableProcessing();

  auto tracking_dispatcher = std::make_shared<TrackingIODispatcher>();
  std::vector<std::string> key_ranges({key(10), key(90)});
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.io_dispatcher = tracking_dispatcher;
  scan_options.use_async_io = false;
  scan_options.insert(key_ranges[0], key_ranges[1]);

  ReadOptions ro;
  ro.fill_cache = GetParam();
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);

  try {
    int i = 10;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_EQ(it.first.ToString(), key(i));
        ++i;
      }
    }
    ASSERT_EQ(i, 90);
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  ASSERT_GT(tracking_dispatcher->GetReadSets().size(), 0);
  EXPECT_EQ(sort_count, 0);
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, FailureTest) {
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(301);
  // Create a file
  for (int i = 0; i < 100; ++i) {
    std::stringstream ss;
    ss << std::setw(2) << std::setfill('0') << i;
    ASSERT_OK(Put("k" + ss.str(), rnd.RandomString(1024)));
  }
  ASSERT_OK(Flush());

  std::vector<std::string> key_ranges({"k04", "k06", "k12", "k14"});
  ReadOptions ro;
  Slice ub;
  ro.iterate_upper_bound = &ub;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.max_prefetch_size = 4500;
  scan_options.rolling_prefetch = true;
  scan_options.rolling_prefetch_window_size = 4500;
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ro, cfh));
  ASSERT_NE(iter, nullptr);
  iter->Prepare(scan_options);
  int count = 0;
  ub = key_ranges[1];
  iter->Seek(key_ranges[0]);
  while (iter->status().ok() && iter->Valid()) {
    ASSERT_GE(iter->key().compare(key_ranges[0]), 0);
    ASSERT_LT(iter->key().compare(key_ranges[1]), 0);
    count++;
    iter->Next();
  }
  ASSERT_OK(iter->status()) << iter->status().ToString();
  ASSERT_EQ(count, 2);

  // Second seek should hit the max_prefetch_size limit
  ub = key_ranges[3];
  iter->Seek(key_ranges[2]);
  ASSERT_NOK(iter->status());
  iter.reset();

  // Test the case of unexpected Seek key
  iter.reset(dbfull()->NewIterator(ro, cfh));
  ASSERT_NE(iter, nullptr);
  scan_options.max_prefetch_size = 0;
  iter->Prepare(scan_options);
  ub = key_ranges[3];
  iter->Seek(key_ranges[2]);
  ASSERT_NOK(iter->status());
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, OutOfL0FileRange) {
  // Test that prepare does not fail scan when a scan range
  // is outside of a L0 file's key range.
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(301);
  // Create a Lmax file
  // key01 ~ key99
  for (int i = 0; i < 100; ++i) {
    std::stringstream ss;
    ss << std::setw(2) << std::setfill('0') << i;
    ASSERT_OK(Put("k" + ss.str(), rnd.RandomString(1024)));
  }
  ASSERT_OK(Flush());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  // Create a L0 file
  // key00 ~ key09
  for (int i = 0; i < 10; ++i) {
    std::stringstream ss;
    ss << std::setw(2) << std::setfill('0') << i;
    ASSERT_OK(Put("k" + ss.str(), rnd.RandomString(1024)));
  }
  ASSERT_OK(Flush());
  ASSERT_EQ(NumTableFilesAtLevel(0), 1);

  // The second range is outside of L0 file's key range
  std::vector<std::string> key_ranges({"k04", "k06", "k12", "k14"});
  ReadOptions ro;
  Slice ub;
  ro.iterate_upper_bound = &ub;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;
  scan_options.max_prefetch_size = 64 << 10;
  scan_options.rolling_prefetch = true;
  scan_options.rolling_prefetch_window_size = 128 << 10;
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ro, cfh));
  ASSERT_NE(iter, nullptr);
  iter->Prepare(scan_options);
  int count = 0;
  ub = key_ranges[1];
  iter->Seek(key_ranges[0]);
  while (iter->status().ok() && iter->Valid()) {
    ASSERT_GE(iter->key().compare(key_ranges[0]), 0);
    ASSERT_LT(iter->key().compare(key_ranges[1]), 0);
    count++;
    iter->Next();
  }
  ASSERT_OK(iter->status()) << iter->status().ToString();
  ASSERT_EQ(count, 2);

  ub = key_ranges[3];
  count = 0;
  iter->Seek(key_ranges[2]);
  while (iter->status().ok() && iter->Valid()) {
    ASSERT_GE(iter->key().compare(key_ranges[2]), 0);
    ASSERT_LT(iter->key().compare(key_ranges[3]), 0);
    count++;
    iter->Next();
  }
  ASSERT_OK(iter->status()) << iter->status().ToString();
  ASSERT_EQ(count, 2);
}

TEST_P(DBMultiScanIteratorTest, RangeBetweenFiles) {
  auto options = CurrentOptions();
  options.target_file_size_base = 100 << 10;  // 20KB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  auto rnd = Random::GetTLSInstance();
  // Write ~200KB data
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(Key(i), rnd->RandomString(2 << 10)));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_EQ(2, NumTableFilesAtLevel(49));

  // Test with a scan range that overlaps an entire file, with upper bound
  // between 2 files
  std::vector<LiveFileMetaData> file_meta;
  dbfull()->GetLiveFilesMetaData(&file_meta);
  ASSERT_EQ(file_meta.size(), 2);
  std::vector<std::string> key_ranges(4);
  key_ranges[0] = file_meta[0].smallestkey;
  key_ranges[1] = file_meta[0].largestkey + "0";
  key_ranges[2] = file_meta[1].smallestkey + "0";
  key_ranges[3] = file_meta[1].largestkey;
  ReadOptions ro;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(it.first.ToString(), key_ranges[0]);
      }
    }
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();

  // Test multiscan with a range entirely between adjacent files
  key_ranges[0] = file_meta[0].largestkey + "0";
  key_ranges[1] = file_meta[0].largestkey + "1";
  key_ranges[2] = file_meta[1].smallestkey + "0";
  key_ranges[3] = file_meta[1].largestkey;
  (*scan_options).clear();
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  iter = dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(it.first.ToString(), key_ranges[0]);
      }
    }
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }
  iter.reset();
}

// This test case tests multiscan in the presence of fragmented range
// tombstones in the LSM.
TEST_P(DBMultiScanIteratorTest, FragmentedRangeTombstones) {
  auto options = CurrentOptions();
  // Compaction may create files 2x the target_file_size_base,
  // so set this to 50KB so we atleast end up with 2 files of
  // 100KB
  options.target_file_size_base = 50 << 10;  // 50KB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  // Setup the LSM as follows -
  // 1. Ingest a file with 100 keys
  // 2. Ingest a file with one overlapping key
  // 3. Do a Put and flush a file to L0 with one overlapping key
  // 4. Ingest a standalone delete range file that covers the full key space
  //    and a file with the same 100 keys with new values. This will ingest
  //    into L0 due to the presence of an existing file in L0
  // The final LSM will have an SST in Lmax with 100 keys, and 2 SST files
  // in Lmax-1 with half the keys each and completely overlapping delete ranges
  std::unordered_map<std::string, std::string> kvs;
  auto rnd = Random::GetTLSInstance();
  auto create_ingestion_data_file_and_update_key_value =
      [&](const std::string& filename, int start_key, int end_key) {
        std::unique_ptr<SstFileWriter> writer;
        writer.reset(new SstFileWriter(EnvOptions(), options));
        ASSERT_OK(writer->Open(filename));
        for (int i = start_key; i < end_key; ++i) {
          auto kiter = kvs.find(Key(i));
          if (kiter != kvs.end()) {
            kvs.erase(kiter);
          }
          auto res = kvs.emplace(Key(i), rnd->RandomString(2 << 10));
          ASSERT_OK(writer->Put(res.first->first, res.first->second));
        }
        ASSERT_OK(writer->Finish());
        writer.reset();
      };

  CreateColumnFamilies({"new_cf"}, options);
  std::string ingest_file = dbname_ + "test.sst";
  // Write ~200KB data
  create_ingestion_data_file_and_update_key_value(ingest_file + "_0", 0, 100);
  create_ingestion_data_file_and_update_key_value(ingest_file + "_1", 50, 51);
  ColumnFamilyHandle* cfh = handles_[0];
  IngestExternalFileOptions ifo;
  Status s = dbfull()->IngestExternalFile(
      cfh, {ingest_file + "_0", ingest_file + "_1"}, ifo);
  ASSERT_OK(s);

  ASSERT_OK(Put(0, Key(50), rnd->RandomString(2 << 10)));
  ASSERT_OK(Flush());

  {
    std::unique_ptr<SstFileWriter> writer;
    writer.reset(new SstFileWriter(EnvOptions(), options));
    ASSERT_OK(writer->Open(ingest_file + "_2"));
    ASSERT_OK(writer->DeleteRange("a", "z"));
    ASSERT_OK(writer->Finish());
    writer.reset();
  }
  create_ingestion_data_file_and_update_key_value(ingest_file + "_3", 0, 100);
  s = dbfull()->IngestExternalFile(
      cfh, {ingest_file + "_2", ingest_file + "_3"}, ifo);
  ASSERT_OK(s);

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ColumnFamilyMetaData cf_meta;
  dbfull()->GetColumnFamilyMetaData(cfh, &cf_meta);
  // Only the L0 with range deletion is compacted.
  ASSERT_EQ(1, cf_meta.levels[0].files.size());
  ASSERT_EQ(0, cf_meta.levels[0].files[0].num_deletions);

  // The first scan range overlaps the DB key range, while the second extends
  // beyond but overlaps the delete range
  std::vector<std::string> key_ranges({"key000085", "key000090", "l", "n"});
  ReadOptions ro;
  ro.fill_cache = GetParam();
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int i = 0;
    int count = 0;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(it.first.ToString(), key_ranges[i]);
        ASSERT_LT(it.first.ToString(), key_ranges[i + 1]);
        auto kiter = kvs.find(it.first.ToString());
        ASSERT_NE(kiter, kvs.end());
        ASSERT_EQ(kiter->second, it.second.ToString());
        count++;
      }
      i += 2;
    }
    ASSERT_EQ(i, 4);
    ASSERT_EQ(count, 5);
  } catch (MultiScanException& ex) {
    ASSERT_OK(ex.status());
  }
  iter.reset();

  // The second scan range start overlaps the delete range in the first file
  // in Lmax-1, while the end overlaps the keys in the second file
  (*scan_options).clear();
  key_ranges[0] = "key000010";
  key_ranges[1] = "key000020";
  key_ranges[2] = "key0000500";
  key_ranges[3] = "key000060";
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  iter = dbfull()->NewMultiScan(ro, cfh, scan_options);
  try {
    int i = 0;
    int count = 0;
    for (auto range : *iter) {
      for (auto it : range) {
        ASSERT_GE(it.first.ToString(), key_ranges[i]);
        ASSERT_LT(it.first.ToString(), key_ranges[i + 1]);
        auto kiter = kvs.find(it.first.ToString());
        ASSERT_NE(kiter, kvs.end());
        ASSERT_EQ(kiter->second, it.second.ToString());
        count++;
      }
      i += 2;
    }
    ASSERT_EQ(i, 4);
    ASSERT_EQ(count, 19);
  } catch (MultiScanException& ex) {
    ASSERT_OK(ex.status());
  }
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, ReseekAcrossBlocksSameUserKey) {
  // This test exposes a bug where multiscan reseeks backwards when
  // max_sequential_skip_in_iterations is triggered with the same user key
  // spanning multiple data blocks.

  auto options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 3;
  options.compression = kNoCompression;

  // Force each internal key into its own block
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Taking a snapshot after each Put to preserve all versions during flush.
  std::vector<const Snapshot*> snapshots;
  for (int i = 0; i < 7; ++i) {
    ASSERT_OK(Put("key_a", "value_" + std::to_string(i)));
    snapshots.push_back(db_->GetSnapshot());
  }
  ASSERT_OK(Put("key_b", "value_b"));

  ASSERT_OK(Flush());
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // Setup multiscan range covering both keys
  std::vector<std::string> key_ranges({"key_a", "key_c"});
  ReadOptions ro;
  Slice ub = key_ranges[1];
  ro.iterate_upper_bound = &ub;
  ro.fill_cache = GetParam();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert(key_ranges[0], key_ranges[1]);

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  std::unique_ptr<Iterator> iter(dbfull()->NewIterator(ro, cfh));
  ASSERT_NE(iter, nullptr);
  iter->Prepare(scan_options);

  std::vector<std::string> seen_keys;
  std::vector<std::string> seen_values;
  iter->Seek(key_ranges[0]);
  while (iter->status().ok() && iter->Valid()) {
    seen_keys.push_back(iter->key().ToString());
    seen_values.push_back(iter->value().ToString());
    iter->Next();
  }
  ASSERT_OK(iter->status()) << iter->status().ToString();

  ASSERT_EQ(seen_keys.size(), 2) << "Should see key_a and key_b";
  ASSERT_EQ(seen_keys[0], "key_a");
  ASSERT_EQ(seen_keys[1], "key_b");
  ASSERT_EQ(seen_values[0], "value_6");
  ASSERT_EQ(seen_values[1], "value_b");

  for (auto* snapshot : snapshots) {
    db_->ReleaseSnapshot(snapshot);
  }
}

TEST_P(DBMultiScanIteratorTest, AsyncPrefetchAcrossMultipleFiles) {
  // Test async prefetch with multiple ranges within a single file
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  Random rnd(303);

  // Create a single large file with many keys
  // ~1MiB of data
  // Should be lots of files now
  for (int i = 0; i < 1000; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    // 1KiB values
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  ASSERT_GT(NumTableFilesAtLevel(49), 3);

  // Set up multiple non-overlapping ranges in the same file
  // Every 32 values should be a file or so
  std::vector<std::string> key_ranges(
      {"k00000", "k00100", "k00500", "k00600", "k00800", "k00900"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.insert(key_ranges[4], key_ranges[5]);

  auto read_count_before =
      options.statistics->getTickerCount(NON_LAST_LEVEL_READ_COUNT);
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);
  auto read_count_after =
      options.statistics->getTickerCount(NON_LAST_LEVEL_READ_COUNT);
  ASSERT_EQ(read_count_after, read_count_before);

  // Verify all three ranges can be scanned successfully
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
      }
    }
  } catch (MultiScanException& ex) {
    // Make sure exception contains the status
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, ReverseAdjacentRanges) {
  MultiScanArgs args(BytewiseComparator());
  args.reverse = true;
  args.insert("a", "f");
  args.insert("f", "i");
  args.insert("i", "q");

  for (bool first_key : {false, true}) {
    SCOPED_TRACE(first_key);
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.compression = kNoCompression;
    options.statistics = CreateDBStatistics();

    BlockBasedTableOptions table;
    // Two entries per block. In one SST, e and f share a block and
    // i starts a new one.
    table.block_size = 256;
    table.block_size_deviation = 0;
    if (first_key) {
      table.index_type = BlockBasedTableOptions::kBinarySearchWithFirstKey;
    }
    options.table_factory.reset(NewBlockBasedTableFactory(table));

    for (int files : {1, 2}) {
      SCOPED_TRACE(files);
      DestroyAndReopen(options);

      // With two SSTs, interleave their keys so both files participate
      // in each range.
      for (int file = 0; file < files; ++file) {
        for (char c = 'a'; c <= 'p'; ++c) {
          if ((c - 'a') % files == file) {
            ASSERT_OK(Put(std::string(1, c), std::string(128, 'v')));
          }
        }
        ASSERT_OK(Flush());
      }
      ASSERT_EQ(files, NumTableFilesAtLevel(0));

      ASSERT_NO_FATAL_FAILURE(CheckReverseRanges(
          args,
          {{"e", "d", "c", "b", "a"},
           {"h", "g", "f"},
           {"p", "o", "n", "m", "l", "k", "j", "i"}},
          nullptr));

      ASSERT_EQ(0U, options.statistics->getTickerCount(
                        MULTISCAN_PREFETCH_BLOCKS_WASTED));
    }
  }
}

TEST_P(DBMultiScanIteratorTest, ReverseEmptyRangeInSst) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;

  BlockBasedTableOptions table;
  table.index_type = BlockBasedTableOptions::kBinarySearchWithFirstKey;
  table.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);

  // The SST has no block for [a, d), but four blocks for [m, q).
  for (const char* key : {"m", "n", "o", "p"}) {
    ASSERT_OK(Put(key, "v"));
  }
  ASSERT_OK(Flush());

  MultiScanArgs args(BytewiseComparator());
  args.reverse = true;
  args.insert("a", "d");
  args.insert("m", "q");

  // The first range is globally empty.
  ASSERT_NO_FATAL_FAILURE(
      CheckReverseRanges(args, {{}, {"p", "o", "n", "m"}}, nullptr));

  // Only the memtable contributes to the first range.
  ASSERT_OK(Put("a", "v"));
  ASSERT_OK(Put("c", "v"));
  CheckReverseRanges(args, {{"c", "a"}, {"p", "o", "n", "m"}}, nullptr);
}

TEST_P(DBMultiScanIteratorTest, ReversePreparedSeekStatus) {
  Options options = CurrentOptions();
  BlockBasedTableOptions table;
  table.index_type = BlockBasedTableOptions::kBinarySearchWithFirstKey;
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);

  ASSERT_OK(Put("p", "v"));
  ASSERT_OK(Flush());

  MultiScanArgs args(BytewiseComparator());
  args.reverse = true;
  args.insert("m", "p");
  args.insert("p", "t");
  args.insert("v", "x");

  Slice lower("m");
  Slice upper("p");
  ReadOptions ro;
  ro.fill_cache = GetParam();
  ro.iterate_lower_bound = &lower;
  ro.iterate_upper_bound = &upper;

  // Only the first prepared limit, p, is currently legal.
  for (const char* target : {"a", "m", "n", "t", "u", "v", "z"}) {
    SCOPED_TRACE(target);
    std::unique_ptr<Iterator> it(db_->NewIterator(ro));
    it->Prepare(args);
    ASSERT_OK(it->status());

    it->SeekForPrev(target);
    ASSERT_FALSE(it->Valid());
    ASSERT_EQ(Status::kInvalidArgument, it->status().code());
  }

  // The first range is empty. The second has a block outside the budget.
  args.max_prefetch_size = 1;
  std::unique_ptr<Iterator> it(db_->NewIterator(ro));
  it->Prepare(args);
  ASSERT_OK(it->status());

  it->SeekForPrev(upper);
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());

  lower = "p";
  upper = "t";
  it->SeekForPrev(upper);
  ASSERT_FALSE(it->Valid());
  ASSERT_TRUE(it->status().IsPrefetchLimitReached());
}

TEST_P(DBMultiScanIteratorTest, ReverseAdjacentRangesWithTimestamps) {
  Options options = CurrentOptions();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();

  BlockBasedTableOptions table;
  table.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  DestroyAndReopen(options);

  // The timestamp byte on "a" sorts after 'c' if treated as key data.
  std::string storage;
  PutFixed64(&storage, 127);
  const Slice ts(storage);
  for (const char* key : {"a", "ab", "ac", "ad"}) {
    ASSERT_OK(db_->Put(WriteOptions(), key, ts, "v"));
  }
  ASSERT_OK(Flush());

  MultiScanArgs args(options.comparator);
  args.reverse = true;
  args.insert("a", "ac");
  args.insert("ac", "ae");

  CheckReverseRanges(args, {{"ab", "a"}, {"ad", "ac"}}, &ts);
}

TEST_P(DBMultiScanIteratorTest, ReversePrefetchAcrossMultipleRanges) {
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(303);
  for (int i = 0; i < 1000; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_GT(NumTableFilesAtLevel(49), 3);

  ReadOptions ro;
  ro.fill_cache = GetParam();
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  auto tracking_dispatcher = std::make_shared<TrackingIODispatcher>();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = false;
  scan_options.reverse = true;
  scan_options.rolling_prefetch = true;
  scan_options.rolling_prefetch_window_size = 64 << 10;
  scan_options.io_dispatcher = tracking_dispatcher;
  std::vector<std::string> key_ranges(
      {Key(100), Key(200), Key(500), Key(600), Key(800), Key(900)});
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.insert(key_ranges[4], key_ranges[5]);

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  std::vector<std::string> actual_keys;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        actual_keys.push_back(it.first.ToString());
      }
    }
  } catch (MultiScanException& ex) {
    FAIL() << "Iterator returned status " << ex.what();
  } catch (std::logic_error& ex) {
    FAIL() << "Iterator returned logic error " << ex.what();
  }

  std::vector<std::string> expected_keys;
  for (int i = 199; i >= 100; --i) {
    expected_keys.push_back(Key(i));
  }
  for (int i = 599; i >= 500; --i) {
    expected_keys.push_back(Key(i));
  }
  for (int i = 899; i >= 800; --i) {
    expected_keys.push_back(Key(i));
  }
  ASSERT_EQ(actual_keys, expected_keys);
  ASSERT_GT(tracking_dispatcher->GetReadSets().size(), 0);
}

TEST_P(DBMultiScanIteratorTest, ReverseUnreleasedPrefetchBlocksCountAsWasted) {
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();

  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(10 * 1024 * 1024);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  constexpr int kNumKeys = 40;
  const std::string value(100, 'v');
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), value));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  ReadOptions ro;
  ro.fill_cache = GetParam();
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  auto tracking_dispatcher = std::make_shared<TrackingIODispatcher>();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = false;
  scan_options.reverse = true;
  scan_options.io_dispatcher = tracking_dispatcher;
  const std::string start_key = Key(0);
  const std::string limit_key = Key(kNumKeys);
  scan_options.insert(start_key, limit_key);

  {
    std::unique_ptr<MultiScan> iter =
        dbfull()->NewMultiScan(ro, cfh, scan_options);
    ASSERT_NE(iter, nullptr);

    try {
      auto range_it = iter->begin();
      ASSERT_NE(range_it, iter->end());
      auto range = *range_it;
      auto row_it = range.begin();
      ASSERT_NE(row_it, range.end());
      ASSERT_EQ((*row_it).first.ToString(), Key(kNumKeys - 1));
    } catch (MultiScanException& ex) {
      FAIL() << "Iterator returned status " << ex.what();
    } catch (std::logic_error& ex) {
      FAIL() << "Iterator returned logic error " << ex.what();
    }

    ASSERT_GT(tracking_dispatcher->GetReadSets().size(), 0);
  }

  ASSERT_GT(
      options.statistics->getTickerCount(MULTISCAN_PREFETCH_BLOCKS_WASTED), 0);
}

TEST_P(DBMultiScanIteratorTest, ReverseRequiresLimits) {
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Flush());

  ReadOptions ro;
  ro.fill_cache = GetParam();
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.reverse = true;
  scan_options.insert("a");
  scan_options.insert("b", "c");

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);
  try {
    (void)iter->begin();
    FAIL() << "Expected reverse MultiScan without an upper bound to fail";
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    ASSERT_TRUE(ex.status().IsInvalidArgument());
  }
}

// Wrapper filesystem that does not support async IO.
// Used to verify that MultiScan gracefully falls back to sync IO.
class NoAsyncIOFS : public FileSystemWrapper {
 public:
  explicit NoAsyncIOFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}
  static const char* kClassName() { return "NoAsyncIOFS"; }
  const char* Name() const override { return kClassName(); }

  void SupportedOps(int64_t& supported_ops) override {
    target()->SupportedOps(supported_ops);
    supported_ops &= ~(1 << FSSupportedOps::kAsyncIO);
  }

  IOStatus Poll(std::vector<void*>& /*io_handles*/,
                size_t /*min_completions*/) override {
    ADD_FAILURE() << "Poll should not be called when kAsyncIO is unsupported";
    return IOStatus::NotSupported();
  }

  IOStatus AbortIO(std::vector<void*>& /*io_handles*/) override {
    ADD_FAILURE()
        << "AbortIO should not be called when kAsyncIO is unsupported";
    return IOStatus::NotSupported();
  }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    IOStatus s = target()->NewRandomAccessFile(fname, opts, result, dbg);
    if (s.ok()) {
      *result = std::make_unique<NoAsyncIOFile>(std::move(*result));
    }
    return s;
  }

 private:
  class NoAsyncIOFile : public FSRandomAccessFileOwnerWrapper {
   public:
    using FSRandomAccessFileOwnerWrapper::FSRandomAccessFileOwnerWrapper;
    IOStatus ReadAsync(FSReadRequest& /*req*/, const IOOptions& /*opts*/,
                       std::function<void(FSReadRequest&, void*)> /*cb*/,
                       void* /*cb_arg*/, void** /*io_handle*/,
                       IOHandleDeleter* /*del_fn*/,
                       IODebugContext* /*dbg*/) override {
      ADD_FAILURE()
          << "ReadAsync should not be called when kAsyncIO is unsupported";
      return IOStatus::NotSupported();
    }
  };
};

TEST_P(DBMultiScanIteratorTest, AsyncIOFallbackWithoutFSSupport) {
  // Verify that MultiScan works correctly when use_async_io = true but the
  // filesystem does NOT support kAsyncIO. The constructor should silently
  // disable async IO, and no async operations should be attempted.
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;

  auto no_async_fs = std::make_shared<NoAsyncIOFS>(env_->GetFileSystem());
  std::unique_ptr<Env> wrapped_env(new CompositeEnvWrapper(env_, no_async_fs));
  options.env = wrapped_env.get();

  DestroyAndReopen(options);

  Random rnd(305);

  // Create data across multiple files
  for (int i = 0; i < 1000; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  // Set up multiple non-overlapping ranges
  std::vector<std::string> key_ranges(
      {"k00000", "k00100", "k00500", "k00600", "k00800", "k00900"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;  // Deliberately request async IO
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.insert(key_ranges[4], key_ranges[5]);

  // The MultiScan constructor should disable async IO since the FS
  // doesn't support it. If it doesn't, the NoAsyncIOFS wrapper will
  // cause ADD_FAILURE() when ReadAsync/Poll/AbortIO are called.
  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Iterate all ranges and verify keys are returned correctly
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
      }
    }
  } catch (MultiScanException& ex) {
    FAIL() << "Iterator returned status " << ex.what();
  } catch (std::logic_error& ex) {
    FAIL() << "Iterator returned logic error " << ex.what();
  }

  iter.reset();
  Close();
}

TEST_P(DBMultiScanIteratorTest, AsyncPrefetchMultipleLevels) {
  // Test async prefetch with files in L0 and non-L0 levels
  // Similar setup to AsyncPrefetchAcrossMultipleFiles but with L0 files
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  Random rnd(304);

  // Create base files and compact to bottom level - ~500KiB of data
  for (int i = 0; i < 500; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  // Verify we have files at bottom level
  ASSERT_GT(NumTableFilesAtLevel(49), 0);

  // Create additional L0 files with overlapping key ranges
  for (int i = 100; i < 150; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());

  // Verify we now have files in both L0 and bottom level
  ASSERT_GT(NumTableFilesAtLevel(0), 0);
  ASSERT_GT(NumTableFilesAtLevel(49), 0);

  // Set up multiple non-overlapping ranges
  std::vector<std::string> key_ranges(
      {"k00000", "k00100", "k00200", "k00300", "k00400", "k00500"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);
  scan_options.insert(key_ranges[4], key_ranges[5]);

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Verify all three ranges can be scanned successfully
  int total_keys = 0;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
        total_keys++;
      }
    }
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  // Should have keys from all three ranges
  ASSERT_GT(total_keys, 0);
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, AsyncPrefetchWithDeleteRange) {
  // Test async prefetch with delete ranges
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(305);

  // Create base data - ~500KiB
  for (int i = 0; i < 500; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());

  // Add delete ranges
  ASSERT_OK(db_->DeleteRange(WriteOptions(), dbfull()->DefaultColumnFamily(),
                             "k00100", "k00200"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));
  ASSERT_GT(NumTableFilesAtLevel(49), 0);

  // Set up scan ranges that interact with delete ranges
  std::vector<std::string> key_ranges({"k00000", "k00500"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;
  scan_options.insert(key_ranges[0], key_ranges[1]);

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Verify ranges can be scanned successfully
  int total_keys = 0;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        std::string key = it.first.ToString();
        // Verify deleted keys are not returned
        ASSERT_TRUE((key < "k00100" || key >= "k00200"));
        total_keys++;
      }
    }
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  // Should have keys excluding deleted ranges
  ASSERT_EQ(total_keys, 400);
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, AsyncPrefetchWithExternalFileIngestion) {
  // Test async prefetch with externally ingested files
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(306);

  // Create base data - ~200KiB
  for (int i = 0; i < 200; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  // Create and ingest external SST file with new data
  std::string ingest_file = dbname_ + "/test_ingest.sst";
  {
    std::unique_ptr<SstFileWriter> writer;
    writer.reset(new SstFileWriter(EnvOptions(), options));
    ASSERT_OK(writer->Open(ingest_file));
    for (int i = 300; i < 500; ++i) {
      std::stringstream ss;
      ss << "k" << std::setw(5) << std::setfill('0') << i;
      ASSERT_OK(writer->Put(ss.str(), rnd.RandomString(1 << 10)));
    }
    ASSERT_OK(writer->Finish());
  }

  IngestExternalFileOptions ifo;
  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();
  ASSERT_OK(dbfull()->IngestExternalFile(cfh, {ingest_file}, ifo));

  // Set up scan ranges that span both regular and ingested files
  std::vector<std::string> key_ranges({"k00000", "k00500"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = true;
  scan_options.insert(key_ranges[0], key_ranges[1]);

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Verify all ranges can be scanned successfully
  int total_keys = 0;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
        total_keys++;
      }
    }
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  ASSERT_EQ(total_keys, 400);
  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, IODispatcherStatsVerification) {
  // Test that verifies all IOs go through the IODispatcher by checking stats
  auto options = CurrentOptions();
  options.target_file_size_base = 1 << 15;  // 32KiB
  options.compaction_style = kCompactionStyleUniversal;
  options.num_levels = 50;
  options.compression = kNoCompression;
  DestroyAndReopen(options);

  Random rnd(307);

  // Create data - enough to create multiple data blocks
  for (int i = 0; i < 500; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(5) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), rnd.RandomString(1 << 10)));  // 1KiB values
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  // Set up scan ranges
  std::vector<std::string> key_ranges({"k00000", "k00200", "k00300", "k00400"});
  ReadOptions ro;
  ro.fill_cache = GetParam();

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  // Create a tracking IODispatcher to verify IO statistics
  auto tracking_dispatcher = std::make_shared<TrackingIODispatcher>();

  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = false;  // Use sync IO for predictable stats
  scan_options.io_dispatcher = tracking_dispatcher;
  scan_options.insert(key_ranges[0], key_ranges[1]);
  scan_options.insert(key_ranges[2], key_ranges[3]);

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Scan through all data
  int total_keys = 0;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
        total_keys++;
      }
    }
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  // We scanned ~200 keys in range 1 and ~100 keys in range 2
  ASSERT_EQ(total_keys, 300);

  // Verify that IO operations went through the IODispatcher
  // The total IO operations should be > 0 (either sync reads, async reads, or
  // cache hits)
  uint64_t total_ops = tracking_dispatcher->GetTotalIOOperations();
  ASSERT_GT(total_ops, 0) << "Expected some IO operations through IODispatcher";

  // Verify that we have at least one ReadSet created
  ASSERT_GT(tracking_dispatcher->GetReadSets().size(), 0)
      << "Expected at least one ReadSet to be created";

  // Since we used sync IO, we should have sync reads (or cache hits if cached)
  uint64_t sync_reads = tracking_dispatcher->GetTotalSyncReads();
  uint64_t cache_hits = tracking_dispatcher->GetTotalCacheHits();
  ASSERT_GT(sync_reads + cache_hits, 0)
      << "Expected sync reads or cache hits for sync IO mode";

  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, IODispatcherPrefetchKnownBlocks) {
  // Test that verifies we prefetch a known/expected number of blocks.
  // Uses FlushBlockEveryKeyPolicyFactory to create exactly one block per key,
  // making the block count predictable and verifiable.
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;

  // Configure to create exactly one block per key
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  // Use a block cache (required by IODispatcher), but use a fresh one
  // that won't have any cached data
  table_options.block_cache = NewLRUCache(10 * 1024 * 1024);  // 10MB cache
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Create exactly 100 keys, each in its own block
  const int kNumKeys = 100;
  const int kValueSize = 100;  // Fixed value size for predictability
  std::string value(kValueSize, 'v');

  for (int i = 0; i < kNumKeys; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(3) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), value));
  }
  ASSERT_OK(Flush());

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  // Create a tracking IODispatcher to verify IO statistics
  auto tracking_dispatcher = std::make_shared<TrackingIODispatcher>();

  // Define scan ranges with known block counts:
  // Range 1: k000 to k020 (20 keys = 20 blocks)
  // Range 2: k050 to k060 (10 keys = 10 blocks)
  // Total expected blocks to read: 30
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = false;  // Use sync IO for predictable stats
  scan_options.io_dispatcher = tracking_dispatcher;
  scan_options.insert("k000", "k020");
  scan_options.insert("k050", "k060");

  ReadOptions ro;
  ro.fill_cache = false;  // Don't fill cache, ensure fresh reads

  std::unique_ptr<MultiScan> iter =
      dbfull()->NewMultiScan(ro, cfh, scan_options);
  ASSERT_NE(iter, nullptr);

  // Scan through all data and count keys
  int total_keys = 0;
  try {
    for (auto range : *iter) {
      for (auto it : range) {
        it.first.ToString();
        total_keys++;
      }
    }
  } catch (MultiScanException& ex) {
    ASSERT_NOK(ex.status());
    std::cerr << "Iterator returned status " << ex.what();
    abort();
  } catch (std::logic_error& ex) {
    std::cerr << "Iterator returned logic error " << ex.what();
    abort();
  }

  // Verify we scanned the expected number of keys
  // Range 1: k000-k019 = 20 keys, Range 2: k050-k059 = 10 keys
  ASSERT_EQ(total_keys, 30) << "Expected 30 keys from two ranges";

  // Verify IODispatcher statistics
  uint64_t total_ops = tracking_dispatcher->GetTotalIOOperations();
  uint64_t sync_reads = tracking_dispatcher->GetTotalSyncReads();

  // We should have at least as many IO operations as blocks we need to read
  // (could be more due to index/filter blocks)
  ASSERT_GE(total_ops, 30)
      << "Expected at least 30 IO operations for 30 data blocks";

  // Since cache is fresh and fill_cache=false, all should be sync reads
  ASSERT_GE(sync_reads, 30)
      << "Expected at least 30 sync reads for 30 data blocks";

  // Verify we created ReadSets (one per range)
  size_t num_readsets = tracking_dispatcher->GetReadSets().size();
  ASSERT_GE(num_readsets, 1) << "Expected at least one ReadSet";

  // Log the stats for debugging
  std::cout << "IODispatcher Stats: total_ops=" << total_ops
            << ", sync_reads=" << sync_reads
            << ", async_reads=" << tracking_dispatcher->GetTotalAsyncReads()
            << ", cache_hits=" << tracking_dispatcher->GetTotalCacheHits()
            << ", readsets=" << num_readsets << std::endl;

  iter.reset();
}

TEST_P(DBMultiScanIteratorTest, IODispatcherCacheHitVerification) {
  // Test that verifies cache hits are properly tracked through IODispatcher.
  // First scan populates cache, second scan should show cache hits.
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;

  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  // Enable block cache with enough space for all blocks
  table_options.block_cache = NewLRUCache(10 * 1024 * 1024);  // 10MB cache
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Create 50 keys, each in its own block
  const int kNumKeys = 50;
  std::string value(100, 'v');

  for (int i = 0; i < kNumKeys; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(3) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), value));
  }
  ASSERT_OK(Flush());

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  // First scan: populate the cache
  {
    auto dispatcher1 = std::make_shared<TrackingIODispatcher>();
    MultiScanArgs scan_options(BytewiseComparator());
    scan_options.use_async_io = false;
    scan_options.io_dispatcher = dispatcher1;
    scan_options.insert("k000", "k025");  // 25 keys

    ReadOptions ro;
    ro.fill_cache = true;  // Fill cache on first scan

    std::unique_ptr<MultiScan> iter =
        dbfull()->NewMultiScan(ro, cfh, scan_options);
    ASSERT_NE(iter, nullptr);

    int count = 0;
    try {
      for (auto range : *iter) {
        for (auto it : range) {
          it.first.ToString();
          count++;
        }
      }
    } catch (MultiScanException& ex) {
      FAIL() << "First scan failed: " << ex.what();
    }
    ASSERT_EQ(count, 25);

    // First scan should have sync reads (cache was empty)
    uint64_t first_sync = dispatcher1->GetTotalSyncReads();
    ASSERT_GE(first_sync, 25) << "First scan should have sync reads";

    std::cout << "First scan stats: sync_reads=" << first_sync
              << ", cache_hits=" << dispatcher1->GetTotalCacheHits()
              << std::endl;
  }

  // Second scan: should get cache hits
  {
    auto dispatcher2 = std::make_shared<TrackingIODispatcher>();
    MultiScanArgs scan_options(BytewiseComparator());
    scan_options.use_async_io = false;
    scan_options.io_dispatcher = dispatcher2;
    scan_options.insert("k000", "k025");  // Same range as before

    ReadOptions ro;
    ro.fill_cache = true;

    std::unique_ptr<MultiScan> iter =
        dbfull()->NewMultiScan(ro, cfh, scan_options);
    ASSERT_NE(iter, nullptr);

    int count = 0;
    try {
      for (auto range : *iter) {
        for (auto it : range) {
          it.first.ToString();
          count++;
        }
      }
    } catch (MultiScanException& ex) {
      FAIL() << "Second scan failed: " << ex.what();
    }
    ASSERT_EQ(count, 25);

    // Second scan should have cache hits (blocks were cached in first scan)
    uint64_t second_cache_hits = dispatcher2->GetTotalCacheHits();
    uint64_t second_sync = dispatcher2->GetTotalSyncReads();

    std::cout << "Second scan stats: sync_reads=" << second_sync
              << ", cache_hits=" << second_cache_hits << std::endl;

    // We expect cache hits on the second scan for data blocks
    // Note: Some blocks might still need sync reads (e.g., if cache was
    // evicted)
    ASSERT_GE(second_cache_hits, 20)
        << "Second scan should have cache hits for most blocks";
  }
}

TEST_P(DBMultiScanIteratorTest, WastedBlocksTracking) {
  // Test that verifies wasted prefetch blocks are properly tracked.
  // When blocks are prefetched but skipped (e.g., due to seek), they should
  // be counted as wasted and recorded to MULTISCAN_PREFETCH_BLOCKS_WASTED.
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();

  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(10 * 1024 * 1024);  // 10MB cache
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Create 100 keys, each in its own block
  const int kNumKeys = 100;
  std::string value(100, 'v');

  for (int i = 0; i < kNumKeys; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(3) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), value));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  // Reset the wasted blocks counter before test
  options.statistics->setTickerCount(MULTISCAN_PREFETCH_BLOCKS_WASTED, 0);

  // Set up MultiScan with two non-contiguous ranges:
  // Range 1: k000-k020 (20 keys/blocks)
  // Range 2: k050-k070 (20 keys/blocks)
  // The blocks between k020-k050 (30 blocks) should be wasted if prefetched
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.use_async_io = false;
  scan_options.insert("k000", "k020");
  scan_options.insert("k050", "k070");

  ReadOptions ro;
  ro.fill_cache = GetParam();

  {
    std::unique_ptr<MultiScan> iter =
        dbfull()->NewMultiScan(ro, cfh, scan_options);
    ASSERT_NE(iter, nullptr);

    int count = 0;
    try {
      for (auto range : *iter) {
        for (auto it : range) {
          it.first.ToString();
          count++;
        }
      }
    } catch (MultiScanException& ex) {
      FAIL() << "Scan failed: " << ex.what();
    }

    // We should have scanned 40 keys total (20 + 20)
    ASSERT_EQ(count, 40);
  }  // Iterator destroyed here, wasted blocks recorded

  // Check that wasted blocks were recorded
  // The exact count depends on how many blocks were prefetched between ranges
  uint64_t wasted =
      options.statistics->getTickerCount(MULTISCAN_PREFETCH_BLOCKS_WASTED);

  ASSERT_GT(wasted, 0);
}

TEST_P(DBMultiScanIteratorTest, PrefetchStatsRecorded) {
  // Regression test: the MultiScan prefetch stats must still be published after
  // the prefetch path moved into the IODispatcher. A cold scan populates the
  // prefetch counters; a warm re-scan registers cache hits.
  auto options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();

  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(10 * 1024 * 1024);  // 10MB cache
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  const int kNumKeys = 50;
  std::string value(100, 'v');
  for (int i = 0; i < kNumKeys; ++i) {
    std::stringstream ss;
    ss << "k" << std::setw(3) << std::setfill('0') << i;
    ASSERT_OK(Put(ss.str(), value));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange({}, nullptr, nullptr));

  ColumnFamilyHandle* cfh = dbfull()->DefaultColumnFamily();

  auto run_scan = [&]() {
    MultiScanArgs scan_options(BytewiseComparator());
    scan_options.use_async_io = false;  // deterministic sync path
    scan_options.insert("k000", "k049");
    ReadOptions ro;
    ro.fill_cache = true;
    std::unique_ptr<MultiScan> iter =
        dbfull()->NewMultiScan(ro, cfh, scan_options);
    ASSERT_NE(iter, nullptr);
    if (iter == nullptr) {
      return;
    }
    int count = 0;
    try {
      for (auto range : *iter) {
        for (auto it : range) {
          it.first.ToString();
          count++;
        }
      }
    } catch (MultiScanException& ex) {
      FAIL() << "Scan failed: " << ex.what();
    }
    ASSERT_GT(count, 0);
  };

  // Cold scan: force blocks to be read from disk so the prefetch path runs.
  table_options.block_cache->EraseUnRefEntries();
  SetPerfLevel(kEnableCount);
  PerfContext* perf = get_perf_context();
  ASSERT_NE(perf, nullptr);
  if (perf == nullptr) {
    return;
  }
  perf->Reset();
  run_scan();  // MultiScanIndexIterator destroyed here -> stats recorded

  ASSERT_GT(TestGetTickerCount(options, MULTISCAN_PREPARE_CALLS), 0);
  ASSERT_GT(TestGetTickerCount(options, MULTISCAN_BLOCKS_PREFETCHED), 0);
  ASSERT_GT(TestGetTickerCount(options, MULTISCAN_PREFETCH_BYTES), 0);
  ASSERT_GT(TestGetTickerCount(options, MULTISCAN_IO_REQUESTS), 0);
  HistogramData blocks_per_prepare;
  options.statistics->histogramData(MULTISCAN_BLOCKS_PER_PREPARE,
                                    &blocks_per_prepare);
  ASSERT_GT(blocks_per_prepare.count, 0);

  // PerfContext mirrors the same metrics scoped to this operation/thread.
  ASSERT_GT(perf->multiscan_prepare_count, 0);
  ASSERT_GT(perf->multiscan_blocks_prefetched, 0);
  ASSERT_GT(perf->multiscan_prefetch_bytes, 0);
  ASSERT_GT(perf->multiscan_io_requests, 0);
  SetPerfLevel(kDisable);

  // Warm scan: the just-cached blocks now count as cache hits.
  uint64_t cache_hits_before =
      TestGetTickerCount(options, MULTISCAN_BLOCKS_FROM_CACHE);
  run_scan();
  ASSERT_GT(TestGetTickerCount(options, MULTISCAN_BLOCKS_FROM_CACHE),
            cache_hits_before);
}

class ReadPathRangeTombstoneTest : public DBIteratorBaseTest,
                                   public ::testing::WithParamInterface<bool> {
 protected:
  static constexpr char kRangeTombstoneListBuildSyncPoint[] =
      "MemTable::NewRangeTombstoneIterator:BuildRangeTombstoneList";

  bool Forward() const { return GetParam(); }

  void SetUp() override {
    attempted_insert_ranges_.clear();
    SyncPoint::GetInstance()->SetCallBack(
        "MemTable::AddLogicallyRedundantRangeTombstone:AddRange",
        [this](void* arg) {
          auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
          attempted_insert_ranges_.emplace_back(range->first.ToString(),
                                                range->second.ToString());
        });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void TearDown() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  void SetupTestData(char first_key, char last_key,
                     const std::vector<std::string>& flushed_point_dels,
                     const std::vector<std::string>& memtable_point_dels,
                     const Slice* ts = nullptr) {
    for (char c = first_key; c <= last_key; c++) {
      if (ts) {
        ASSERT_OK(db_->Put(WriteOptions(), std::string(1, c), *ts,
                           std::string("v") + c));
      } else {
        ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
      }
    }
    ASSERT_OK(Flush());
    for (const auto& key : flushed_point_dels) {
      if (ts) {
        ASSERT_OK(db_->Delete(WriteOptions(), key, *ts));
      } else {
        ASSERT_OK(Delete(key));
      }
    }
    if (!flushed_point_dels.empty()) {
      ASSERT_OK(Flush());
    }
    for (const auto& key : memtable_point_dels) {
      if (ts) {
        ASSERT_OK(db_->Delete(WriteOptions(), key, *ts));
      } else {
        ASSERT_OK(Delete(key));
      }
    }
  }

  void AssertRange(size_t idx, const std::string& start,
                   const std::string& end) {
    ASSERT_LT(idx, attempted_insert_ranges_.size());
    ASSERT_EQ(attempted_insert_ranges_[idx].first, start);
    ASSERT_EQ(attempted_insert_ranges_[idx].second, end);
  }

  Slice MaxTimestamp(std::string* storage) const {
    storage->assign(sizeof(uint64_t), static_cast<char>(0xff));
    return Slice(*storage);
  }

  void VerifyIteration(const std::vector<std::string>& expected_keys,
                       const ReadOptions& ro = ReadOptions()) {
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    if (Forward()) {
      iter->SeekToFirst();
      for (const auto& key : expected_keys) {
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(key, iter->key().ToString());
        iter->Next();
      }
    } else {
      iter->SeekToLast();
      for (auto it = expected_keys.rbegin(); it != expected_keys.rend(); ++it) {
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(*it, iter->key().ToString());
        iter->Prev();
      }
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  void AssertTableFilterRangeConversionRejected(
      const ReadOptions& ro, ColumnFamilyHandle* cfh = nullptr) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(
        ro, cfh != nullptr ? cfh : db_->DefaultColumnFamily()));
    ASSERT_TRUE(iter->status().IsInvalidArgument());
    ASSERT_TRUE(iter->status().ToString().find(
                    "table_filter is not supported") != std::string::npos)
        << iter->status().ToString();
  }

  std::vector<std::pair<std::string, std::string>> attempted_insert_ranges_;
};

INSTANTIATE_TEST_CASE_P(ReadPathRangeTombstoneTest, ReadPathRangeTombstoneTest,
                        ::testing::Bool());

TEST_P(ReadPathRangeTombstoneTest, BasicInsertion) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;

  bool forward = Forward();
  for (bool flush_before_read : {false, true}) {
    SCOPED_TRACE(flush_before_read ? "flush before read"
                                   : "no flush before read");
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);

    SetupTestData(/*first_key=*/'a', /*last_key=*/'n',
                  /*flushed_point_dels=*/{"b", "c", "d", "e", "f"},
                  /*memtable_point_dels=*/{"i", "j", "k", "l", "m"});

    if (flush_before_read) {
      ASSERT_OK(Flush());
      // After dropping the IsEmpty() fast-path in conversion, the active
      // memtable after the flush is a valid conversion target; the per-CF
      // ingest_sst_lock (held shared by ingestion) is the mechanism that
      // gates conversion vs ingestion, not memtable emptiness.
      //
      // A conversion needs a read seqno above the earliest seqno of the
      // mutable memtable (see DBIter::MaybeInsertRangeTombstone()), so one
      // more write follows the flush. It deletes a key that does not exist.
      ASSERT_OK(Delete("z"));
      attempted_insert_ranges_.clear();
      VerifyIteration({"a", "g", "h", "n"});
      ASSERT_EQ(attempted_insert_ranges_.size(), 2);
      if (forward) {
        AssertRange(0, "b", "g");
        AssertRange(1, "i", "n");
      } else {
        AssertRange(0, "i", "n");
        AssertRange(1, "b", "g");
      }
      break;
    }

    attempted_insert_ranges_.clear();

    VerifyIteration({"a", "g", "h", "n"});

    ASSERT_EQ(attempted_insert_ranges_.size(), 2);
    if (forward) {
      AssertRange(0, "b", "g");
      AssertRange(1, "i", "n");
    } else {
      AssertRange(0, "i", "n");
      AssertRange(1, "b", "g");
    }
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        2);

    attempted_insert_ranges_.clear();
    VerifyIteration({"a", "g", "h", "n"});
    ASSERT_EQ(attempted_insert_ranges_.size(), 0);
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        2);

    ASSERT_OK(Put("b", "b_new"));
    ASSERT_EQ(Get("b"), "b_new");
  }
}

TEST_P(ReadPathRangeTombstoneTest, ConversionCacheInvalidationThreshold) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.range_tombstone_conversion_cache_invalidation_threshold = 0;
  DestroyAndReopen(options);
  SetupTestData('a', 'j', {}, {"b", "c", "e", "f", "h", "i"});
  auto* cfh = static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily());
  auto* mem = cfh->cfd()->mem();

  std::atomic<int> builds{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(kRangeTombstoneListBuildSyncPoint,
                          [&builds](void*) { ++builds; });
  Defer clear_callback([sync_point] {
    sync_point->ClearCallBack(kRangeTombstoneListBuildSyncPoint);
  });
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cfh, "k", "l"));
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(builds.exchange(0), 1);

  ASSERT_OK(db_->SetOptions(
      {{"range_tombstone_conversion_cache_invalidation_threshold", "1"}}));
  ASSERT_EQ(mem, cfh->cfd()->mem());

  // Take both snapshots before converting, with a write outside the deleted
  // ranges so both scans see the same runs at different sequence numbers.
  ManagedSnapshot older_snapshot(db_.get());
  ASSERT_OK(Put("a", "va"));
  ManagedSnapshot newer_snapshot(db_.get());
  ReadOptions older_read_options;
  older_read_options.snapshot = older_snapshot.snapshot();
  ReadOptions newer_read_options;
  newer_read_options.snapshot = newer_snapshot.snapshot();
  ASSERT_LT(older_read_options.snapshot->GetSequenceNumber(),
            newer_read_options.snapshot->GetSequenceNumber());

  VerifyIteration({"a", "d", "g", "j"}, older_read_options);
  ASSERT_EQ(mem->NumRangeDeletion(), 4u);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(builds.load(), 0);

  // A second scan at the same sequence should not allocate duplicate entries.
  const size_t memory_usage = mem->ApproximateMemoryUsage();
  VerifyIteration({"a", "d", "g", "j"}, older_read_options);
  EXPECT_EQ(mem->ApproximateMemoryUsage(), memory_usage);

  attempted_insert_ranges_.clear();
  VerifyIteration({"a", "d", "g", "j"}, newer_read_options);
  ASSERT_EQ(attempted_insert_ranges_.size(), 3u);
  ASSERT_EQ(mem->NumRangeDeletion(), 4u);
  ASSERT_EQ(builds.load(), 0);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), cfh, "d", "e"));
  VerifyIteration({"a", "g", "j"});
  ASSERT_EQ(builds.load(), 1);
}

TEST_P(ReadPathRangeTombstoneTest,
       ConversionCacheInvalidationThresholdDuringMemtableSwitch) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.range_tombstone_conversion_cache_invalidation_threshold = 0;
  DestroyAndReopen(options);

  auto* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack("DBImpl::SwitchMemtable:AfterCreateWAL", [&](void*) {
    ASSERT_OK(db_->SetOptions(
        {{"range_tombstone_conversion_cache_invalidation_threshold", "1"}}));
  });
  SetupTestData('a', 'd', {}, {"b", "c"});
  sync_point->ClearCallBack("DBImpl::SwitchMemtable:AfterCreateWAL");
  ASSERT_EQ(
      db_->GetOptions().range_tombstone_conversion_cache_invalidation_threshold,
      1u);

  std::atomic<int> builds{0};
  sync_point->SetCallBack(kRangeTombstoneListBuildSyncPoint,
                          [&builds](void*) { ++builds; });
  Defer clear_callback([sync_point] {
    sync_point->ClearCallBack(kRangeTombstoneListBuildSyncPoint);
  });

  auto* cfh = static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cfh, "e", "f"));
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(builds.exchange(0), 1);
  VerifyIteration({"a", "d"});
  ASSERT_EQ(cfh->cfd()->mem()->NumRangeDeletion(), 2u);
  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(builds.load(), 0);
}

TEST_P(ReadPathRangeTombstoneTest, BoundedCompactionOverlapsConvertedRange) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.range_tombstone_conversion_cache_invalidation_threshold = 1;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  SetupTestData('a', 'd', {}, {"b", "c"});
  auto* cfh = static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cfh, "k", "l"));
  ASSERT_EQ(Get("a"), "va");
  VerifyIteration({"a", "d"});
  ASSERT_EQ(cfh->cfd()->mem()->NumRangeDeletion(), 2u);

  // Only the converted range overlaps these bounds between the point deletes.
  const Slice begin("bb");
  const Slice end("bc");
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), &begin, &end));
  uint64_t active_entries = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kNumEntriesActiveMemTable,
                                  &active_entries));
  ASSERT_EQ(active_entries, 0u);
  VerifyIteration({"a", "d"});
}

TEST_P(ReadPathRangeTombstoneTest, NonContiguous) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  SetupTestData(/*first_key=*/'a', /*last_key=*/'h',
                /*flushed_point_dels=*/{"b", "c"},
                /*memtable_point_dels=*/{"e", "f"});

  VerifyIteration({"a", "d", "g", "h"});

  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
}

TEST_P(ReadPathRangeTombstoneTest, MemtableSwitch) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  SetupTestData(/*first_key=*/'a', /*last_key=*/'h',
                /*flushed_point_dels=*/{},
                /*memtable_point_dels=*/{"b", "c", "d", "e", "f"});

  attempted_insert_ranges_.clear();
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::AddLogicallyRedundantRangeTombstone:AddRange",
      [this](void* arg) {
        auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
        attempted_insert_ranges_.emplace_back(range->first.ToString(),
                                              range->second.ToString());
        auto* cfh =
            static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily());
        cfh->cfd()->mem()->MarkImmutable();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  VerifyIteration({"a", "g", "h"});

  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "g");
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_DISCARDED),
      1);

  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(Get("g"), "vg");
}

TEST_P(ReadPathRangeTombstoneTest, ExhaustedIteratorWithBounds) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // Keys a-j with tombstones at both ends: a-d deleted, g-j deleted.
  // Live keys: e, f.
  SetupTestData(/*first_key=*/'a', /*last_key=*/'j',
                /*flushed_point_dels=*/{"a", "b", "c", "d"},
                /*memtable_point_dels=*/{"g", "h", "i", "j"});

  ReadOptions ro;
  Slice lower("a");
  Slice upper("z");
  ro.iterate_lower_bound = &lower;
  ro.iterate_upper_bound = &upper;

  VerifyIteration({"e", "f"}, ro);

  // Both directions encounter two tombstone runs (a-d and g-j).
  ASSERT_EQ(attempted_insert_ranges_.size(), 2);
  if (Forward()) {
    // Forward: sees a-d tombstones first -> live e terminates -> [a, e).
    // Then g-j -> exhaustion past j, saved_key_="j" fallback -> [g, j),
    // covering g,h,i. j remains a point tombstone.
    AssertRange(0, "a", "e");
    AssertRange(1, "g", "j");
  } else {
    // Reverse: sees j-g tombstones first, then f,e live, then d-a -> exhausts.
    AssertRange(0, "g", "z");
    AssertRange(1, "a", "e");
  }
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      2);
  ASSERT_EQ(Get("e"), "ve");
  ASSERT_EQ(Get("f"), "vf");
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(Get("g"), "NOT_FOUND");
  ASSERT_EQ(Get("j"), "NOT_FOUND");

  // Second read: range tombstones already in memtable, no new insertion.
  attempted_insert_ranges_.clear();
  VerifyIteration({"e", "f"}, ro);
  ASSERT_EQ(attempted_insert_ranges_.size(), 0);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      2);
}

TEST_P(ReadPathRangeTombstoneTest, ExhaustedIteratorNoBounds) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // Same data as ExhaustedIteratorWithBounds but no bounds set.
  SetupTestData(/*first_key=*/'a', /*last_key=*/'j',
                /*flushed_point_dels=*/{"a", "b", "c", "d"},
                /*memtable_point_dels=*/{"g", "h", "i", "j"});

  VerifyIteration({"e", "f"});

  if (Forward()) {
    // Forward: a-d run terminates at live e -> [a, e). g-j run exhausts
    // past j -> saved_key_ fallback -> [g, j), covering g,h,i with j as a
    // point tombstone.
    ASSERT_EQ(attempted_insert_ranges_.size(), 2);
    AssertRange(0, "a", "e");
    AssertRange(1, "g", "j");
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        2);
  } else {
    // Reverse fallback path remains prefix-gated.
    ASSERT_EQ(attempted_insert_ranges_.size(), 1);
    AssertRange(0, "a", "e");
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        1);
  }
}

// IterKey stores a key of up to 39 bytes in its inline buffer and a longer key
// in a heap buffer. This test uses 100-byte keys, so the end key of a run
// (the live key g next to the run: after it in a forward scan, before it in a
// reverse scan) lives in a heap buffer. Only the reverse scan uses
// IterKey::TakeKeyFrom(). The test runs with ReadOptions::pin_data off, where
// the end key is copied into a heap buffer, and on, where the iterator refers
// to the pinned key bytes. The live keys are in an SST file, so they can be
// pinned; the point tombstones are in the memtable.
TEST_P(ReadPathRangeTombstoneTest, KeysLongerThanInlineBuffer) {
  auto key = [](char c) { return std::string(1, c) + std::string(99, 'x'); };
  for (const bool pin_data : {false, true}) {
    SCOPED_TRACE("pin_data=" + std::to_string(pin_data));
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    for (char c = 'a'; c <= 'j'; c++) {
      ASSERT_OK(Put(key(c), std::string("v") + c));
    }
    ASSERT_OK(Flush());
    for (const char c : {'c', 'd', 'e', 'f'}) {
      ASSERT_OK(Delete(key(c)));
    }
    attempted_insert_ranges_.clear();

    ReadOptions ro;
    ro.pin_data = pin_data;
    std::vector<std::string> seen;
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      // Key g ends the run of tombstones in both directions. Its pinning
      // decides which IterKey case keeps the end key.
      auto record = [&]() {
        seen.push_back(iter->key().ToString());
        if (iter->key() == key('g')) {
          std::string pinned;
          ASSERT_OK(
              iter->GetProperty("rocksdb.iterator.is-key-pinned", &pinned));
          ASSERT_EQ(pinned, pin_data ? "1" : "0");
        }
      };
      if (Forward()) {
        for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
          record();
        }
      } else {
        for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
          record();
        }
      }
      ASSERT_OK(iter->status());
    }
    std::vector<std::string> expected = {key('a'), key('b'), key('g'),
                                         key('h'), key('i'), key('j')};
    if (!Forward()) {
      std::reverse(expected.begin(), expected.end());
    }
    ASSERT_EQ(seen, expected);
    ASSERT_EQ(attempted_insert_ranges_.size(), 1);
    AssertRange(0, key('c'), key('g'));
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        1);
  }
}

TEST_P(ReadPathRangeTombstoneTest, DirectionChange) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  bool forward_first = Forward();
  SetupTestData(/*first_key=*/'a', /*last_key=*/'p',
                /*flushed_point_dels=*/{"c", "d", "e"},
                /*memtable_point_dels=*/{"f", "g", "j", "k", "l", "m", "n"});

  attempted_insert_ranges_.clear();

  {
    ReadOptions ro;
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    if (forward_first) {
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("a", iter->key().ToString());
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("b", iter->key().ToString());
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("h", iter->key().ToString());
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("i", iter->key().ToString());
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("o", iter->key().ToString());
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("i", iter->key().ToString());
    } else {
      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("p", iter->key().ToString());
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("o", iter->key().ToString());
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("i", iter->key().ToString());
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("h", iter->key().ToString());
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("b", iter->key().ToString());
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("h", iter->key().ToString());
    }
    ASSERT_OK(iter->status());
  }

  // Reversing direction revisits the last run. The memtable rejects the retry.
  ASSERT_EQ(attempted_insert_ranges_.size(), 3);
  if (forward_first) {
    AssertRange(0, "c", "h");
    AssertRange(1, "j", "o");
    AssertRange(2, "j", "o");
  } else {
    AssertRange(0, "j", "o");
    AssertRange(1, "c", "h");
    AssertRange(2, "c", "h");
  }

  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      2);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_DISCARDED),
      1);
}

TEST_P(ReadPathRangeTombstoneTest, MixedDeleteAndSingleDelete) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  SetupTestData(/*first_key=*/'a', /*last_key=*/'h',
                /*flushed_point_dels=*/{},
                /*memtable_point_dels=*/{"b", "d", "f"});

  ASSERT_OK(SingleDelete("c"));
  ASSERT_OK(SingleDelete("e"));

  attempted_insert_ranges_.clear();

  VerifyIteration({"a", "g", "h"});

  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "g");
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      1);

  ASSERT_EQ(Get("a"), "va");
  ASSERT_EQ(Get("b"), "NOT_FOUND");
  ASSERT_EQ(Get("c"), "NOT_FOUND");
  ASSERT_EQ(Get("d"), "NOT_FOUND");
  ASSERT_EQ(Get("e"), "NOT_FOUND");
  ASSERT_EQ(Get("f"), "NOT_FOUND");
  ASSERT_EQ(Get("g"), "vg");
}

TEST_P(ReadPathRangeTombstoneTest, SingleDeleteOnlyRun) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  SetupTestData(/*first_key=*/'a', /*last_key=*/'h',
                /*flushed_point_dels=*/{}, /*memtable_point_dels=*/{});

  ASSERT_OK(SingleDelete("b"));
  ASSERT_OK(SingleDelete("c"));
  ASSERT_OK(SingleDelete("d"));
  ASSERT_OK(SingleDelete("e"));
  ASSERT_OK(SingleDelete("f"));

  attempted_insert_ranges_.clear();

  VerifyIteration({"a", "g", "h"});

  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "g");
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      1);
}

// A run can end at its own last point tombstone. In this test, "a" is live and
// "b" and "c" are deleted, and the threshold is 2. Forward, the scan reaches
// the end of the data after the tombstone at "c", so the run ends at "c".
// Reverse, SeekForPrev("c") lands on the tombstone at "c", and the run ends at
// the seek target "c". In both directions the scan inserts ["b", "c"), which
// covers "b" and leaves the point tombstone at "c". In the first case, a flush
// before the scan leaves the active memtable empty, and a write to another
// column family raises the read sequence number above the memtable's earliest
// sequence number, so the scan can convert. The range is then the memtable's
// only entry, and the flush after the scan must still succeed.
TEST_P(ReadPathRangeTombstoneTest, RunEndingAtItsLastKeyCoversTheOthers) {
  for (bool flush_first : {true, false}) {
    SCOPED_TRACE(flush_first ? "flush before the scan" : "no flush");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"other"}, options);
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("c"));
    if (flush_first) {
      ASSERT_OK(Flush());
      ASSERT_OK(Put(1, "x", "vx"));
    }

    attempted_insert_ranges_.clear();
    {
      auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ReadOptions()));
      if (Forward()) {
        iter->Seek("a");
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ("a", iter->key());
        iter->Next();
      } else {
        iter->SeekForPrev("c");
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ("a", iter->key());
        iter->Prev();
      }
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
    ASSERT_EQ(attempted_insert_ranges_.size(), 1u);
    AssertRange(0, "b", "c");
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        1);
    ASSERT_OK(Flush());
    ASSERT_OK(Put("d", "vd"));
    ASSERT_EQ("NOT_FOUND", Get("b"));
    ASSERT_EQ("NOT_FOUND", Get("c"));
    ASSERT_EQ("va", Get("a"));
  }
}

TEST_P(ReadPathRangeTombstoneTest, PrefixFilterDefaultReadOptions) {
  // total_order_seek=false (default) with prefix extractor. Even when the
  // visible scan contains a valid in-prefix tombstone run [ba, bc), read-path
  // range conversion is disabled in this legacy prefix mode, so no
  // converted memtable tombstone is inserted.
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // One live key is enough to terminate the same-prefix run [ba, bc).
  ASSERT_OK(Put("bc", "live_b"));
  ASSERT_OK(Flush());

  // Two point tombstones make [ba, bc) a valid same-prefix conversion
  // candidate, but default legacy prefix reads must still not materialize it.
  ASSERT_OK(Delete("ba"));
  ASSERT_OK(Delete("bb"));

  attempted_insert_ranges_.clear();
  auto it = std::unique_ptr<Iterator>(db_->NewIterator(ReadOptions()));
  if (Forward()) {
    it->Seek("b");
    while (it->Valid()) {
      it->Next();
    }
  } else {
    it->Seek("bc");
    ASSERT_TRUE(it->Valid());
    while (it->Valid()) {
      it->Prev();
    }
  }
  ASSERT_OK(it->status());
  ASSERT_EQ(attempted_insert_ranges_.size(), 0u);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0u);
}

TEST_P(ReadPathRangeTombstoneTest, PrefixFilterTotalOrderSeek) {
  // total_order_seek=true disables prefix filtering -- all files visible.
  // The delete run spans from prefix 'b' into prefix 'c', terminated by
  // live key "cb" from L0. The tombstone [ba, cb) crosses prefix boundaries,
  // which is safe because total_order_seek makes all files visible.
  for (bool use_udt : {false, true}) {
    SCOPED_TRACE(use_udt ? "with UDT" : "without UDT");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    options.disable_auto_compactions = true;
    options.prefix_extractor.reset(NewFixedPrefixTransform(1));
    if (use_udt) {
      options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    }
    BlockBasedTableOptions table_options;
    table_options.filter_policy.reset(NewBloomFilterPolicy(10));
    table_options.whole_key_filtering = false;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    DestroyAndReopen(options);

    std::string ts;
    Slice ts_slice;
    std::string read_ts;
    Slice read_ts_slice;
    if (use_udt) {
      PutFixed64(&ts, 1);
      ts_slice = Slice(ts);
      read_ts_slice = MaxTimestamp(&read_ts);
    }

    auto put = [&](const std::string& k, const std::string& v) {
      return use_udt ? db_->Put(WriteOptions(), k, ts_slice, v) : Put(k, v);
    };
    auto del = [&](const std::string& k) {
      return use_udt ? db_->Delete(WriteOptions(), k, ts_slice) : Delete(k);
    };

    // L0: live key "cb" (prefix 'c').
    ASSERT_OK(put("cb", "live_value"));
    ASSERT_OK(Flush());

    // Memtable: contiguous deletes spanning prefixes 'b' and 'c'.
    // No live key between "bb" and "cb" -- the run crosses prefix boundaries.
    ASSERT_OK(put("aa", "below"));
    ASSERT_OK(del("ba"));
    ASSERT_OK(del("bb"));
    ASSERT_OK(del("ca"));
    ASSERT_OK(put("fa", "above"));

    attempted_insert_ranges_.clear();
    ReadOptions ro;
    ro.total_order_seek = true;
    if (use_udt) {
      ro.timestamp = &read_ts_slice;
    }
    auto it = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    if (Forward()) {
      it->Seek("b");
      while (it->Valid()) {
        it->Next();
      }
    } else {
      it->Seek("fa");
      ASSERT_TRUE(it->Valid());
      while (it->Valid()) {
        it->Prev();
      }
    }
    ASSERT_OK(it->status());
    // Tombstone crosses from prefix 'b' into 'c', terminated by live "cb".
    // With user-defined timestamps, no read converts.
    ASSERT_EQ(attempted_insert_ranges_.size(), use_udt ? 0u : 1u);
    if (!use_udt) {
      AssertRange(0, "ba", "cb");
    }
  }
}

TEST_P(ReadPathRangeTombstoneTest, PrefixFilterPrefixSameAsStart) {
  // prefix_same_as_start=true: prefix filtering active, DBIter bounds the
  // scan to the seek prefix. An out-of-prefix tombstone ends the visible run,
  // but the converted range still stays within prefix by flushing to the
  // last tracked in-prefix tombstone.
  // total_order_seek should not matter as we are guaranteed a total order view
  // within the prefix bounds.
  for (bool use_udt : {false, true}) {
    for (bool total_order : {false, true}) {
      SCOPED_TRACE(std::string(use_udt ? "UDT" : "no-UDT") + ", " +
                   (total_order ? "total_order" : "prefix_seek"));
      Options options = CurrentOptions();
      options.min_tombstones_for_range_conversion = 2;
      options.statistics = CreateDBStatistics();
      options.disable_auto_compactions = true;
      options.prefix_extractor.reset(NewFixedPrefixTransform(1));
      if (use_udt) {
        options.comparator = test::BytewiseComparatorWithU64TsWrapper();
      }
      BlockBasedTableOptions table_options;
      table_options.filter_policy.reset(NewBloomFilterPolicy(10));
      table_options.whole_key_filtering = false;
      options.table_factory.reset(NewBlockBasedTableFactory(table_options));
      DestroyAndReopen(options);

      std::string ts;
      Slice ts_slice;
      std::string read_ts;
      Slice read_ts_slice;
      if (use_udt) {
        PutFixed64(&ts, 1);
        ts_slice = Slice(ts);
        read_ts_slice = MaxTimestamp(&read_ts);
      }

      auto put = [&](const std::string& k, const std::string& v) {
        return use_udt ? db_->Put(WriteOptions(), k, ts_slice, v) : Put(k, v);
      };
      auto del = [&](const std::string& k) {
        return use_udt ? db_->Delete(WriteOptions(), k, ts_slice) : Delete(k);
      };

      ASSERT_OK(put("cb", "live_value"));
      ASSERT_OK(Flush());

      ASSERT_OK(put("aa", "below"));
      ASSERT_OK(del("ba"));
      ASSERT_OK(del("bb"));
      ASSERT_OK(del("ca"));
      ASSERT_OK(put("fa", "above"));

      attempted_insert_ranges_.clear();
      ReadOptions ro;
      ro.prefix_same_as_start = true;
      ro.total_order_seek = total_order;
      if (use_udt) {
        ro.timestamp = &read_ts_slice;
      }
      auto it = std::unique_ptr<Iterator>(db_->NewIterator(ro));
      if (Forward()) {
        it->Seek("ba");
        while (it->Valid()) {
          it->Next();
        }
      } else {
        it->SeekForPrev("bb");
        ASSERT_FALSE(it->Valid());
      }
      ASSERT_OK(it->status());
      // With user-defined timestamps, no read converts.
      const uint64_t expected_insertions = use_udt ? 0 : 1;
      ASSERT_EQ(attempted_insert_ranges_.size(), expected_insertions);
      ASSERT_EQ(options.statistics->getTickerCount(
                    READ_PATH_RANGE_TOMBSTONES_INSERTED),
                expected_insertions);
      if (!use_udt) {
        AssertRange(0, "ba", "bb");
      }
      if (use_udt) {
        std::string val;
        ASSERT_OK(db_->Get(ro, db_->DefaultColumnFamily(), "cb", &val));
        ASSERT_EQ(val, "live_value");
      } else {
        ASSERT_EQ(Get("cb"), "live_value");
      }
    }
  }
}

TEST_P(ReadPathRangeTombstoneTest,
       PrefixFilterUpperBoundDoesNotCoverSkippedLiveKey) {
  if (!Forward()) {
    return;
  }

  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 3;
  options.statistics = CreateDBStatistics();
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Keep a live in-prefix key above the user upper bound in an SST so the
  // bounded prefix scan cannot return it, then leave a later same-prefix
  // memtable key available as the internal stop key. If cleanup uses that
  // late memtable key as the synthetic range end, it will cover "be".
  ASSERT_OK(Put("be", "live_b"));
  ASSERT_OK(Flush());

  ASSERT_OK(Delete("ba"));
  ASSERT_OK(Delete("bb"));
  ASSERT_OK(Delete("bc"));
  ASSERT_OK(Put("bz", "live_z"));

  attempted_insert_ranges_.clear();
  ReadOptions ro;
  ro.prefix_same_as_start = true;
  std::string upper_str = "bd";
  Slice upper(upper_str);
  ro.iterate_upper_bound = &upper;
  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));

  std::vector<std::string> keys;
  for (iter->Seek("ba"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_OK(iter->status());
  ASSERT_TRUE(keys.empty());

  ASSERT_EQ(attempted_insert_ranges_.size(), 1u);

  ASSERT_EQ(Get("be"), "live_b");
}

TEST_P(ReadPathRangeTombstoneTest, PrefixFilterOutOfDomainSeek) {
  // With an out-of-domain seek target, prefix_same_as_start cannot establish
  // a seek-prefix bound. The iterator scans past the seek prefix while the
  // child iterators still use prefix seek, which can skip live keys, so the
  // run [bbbb, bbdd) must not be converted. The scan must still avoid
  // Transform() on the short seek target.
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  options.disable_auto_compactions = true;
  // FixedPrefixTransform(4): keys shorter than 4 bytes are out-of-domain.
  options.prefix_extractor.reset(NewFixedPrefixTransform(4));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // All keys are in-domain (>= 4 bytes).
  ASSERT_OK(Put("aaaa", "v1"));
  ASSERT_OK(Delete("bbbb"));
  ASSERT_OK(Delete("bbcc"));
  ASSERT_OK(Delete("bbcd"));
  ASSERT_OK(Put("bbdd", "v2"));
  ASSERT_OK(Put("cccc", "v3"));

  attempted_insert_ranges_.clear();
  ReadOptions ro;
  ro.prefix_same_as_start = true;
  auto it = std::unique_ptr<Iterator>(db_->NewIterator(ro));
  if (Forward()) {
    // Seek with a 1-byte key -- out-of-domain for FixedPrefixTransform(4).
    // prefix_same_as_start cannot set a prefix bound for this target.
    it->Seek("b");
    while (it->Valid()) {
      it->Next();
    }
  } else {
    it->Seek("c");
    ASSERT_TRUE(it->Valid());
    while (it->Valid()) {
      it->Prev();
    }
  }
  ASSERT_OK(it->status());
  ASSERT_TRUE(attempted_insert_ranges_.empty());
}

TEST_P(ReadPathRangeTombstoneTest, TableFilterNotAllowed) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  // Base data lives in one SST.
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Put("d", "vd"));
  ASSERT_OK(Flush());

  // Two point tombstones in a second SST are enough to trigger range
  // conversion during a subsequent unfiltered scan.
  ASSERT_OK(Delete("a"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Flush());

  // Keep the active memtable non-empty so the read path has somewhere to store
  // the converted memtable range tombstone.
  ASSERT_OK(Put("zz", "tail_mem"));

  attempted_insert_ranges_.clear();
  {
    // First iterator sees the full SST set, so converting [a, c) into a
    // memtable range tombstone is safe.
    ReadOptions ro;
    auto it = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    it->SeekToFirst();
    while (it->Valid()) {
      it->Next();
    }
    ASSERT_OK(it->status());
  }

  ASSERT_GE(attempted_insert_ranges_.size(), 1u);
  AssertRange(0, "a", "c");

  {
    ReadOptions filtered_ro;
    std::function<bool(const TableProperties&)> filter =
        [](const TableProperties& props) { return props.num_entries != 2; };
    filtered_ro.table_filter = &filter;
    // Hiding the two-delete SST would otherwise leave this iterator with a
    // partial SST view plus the previously converted memtable tombstone,
    // allowing hidden SST state to affect the filtered read result.
    AssertTableFilterRangeConversionRejected(filtered_ro);
  }

  // Rejecting the filtered iterator preserves the correct full-DB view.
  VerifyIteration({"c", "d", "zz"});
}

TEST_P(ReadPathRangeTombstoneTest, SnapshotPredatesMemtable) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  SetupTestData(/*first_key=*/'a', /*last_key=*/'h',
                /*flushed_point_dels=*/{"b", "c", "d", "e", "f"},
                /*memtable_point_dels=*/{});

  const Snapshot* snap = db_->GetSnapshot();

  ASSERT_OK(Put("x", "vx"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("y", "vy"));

  attempted_insert_ranges_.clear();

  ReadOptions ro;
  ro.snapshot = snap;
  VerifyIteration({"a", "g", "h"}, ro);

  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
  ASSERT_GT(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_DISCARDED),
      0);

  db_->ReleaseSnapshot(snap);
}

TEST_P(ReadPathRangeTombstoneTest, NoInsertionOnBlockCacheTierIncomplete) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();

  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(1 << 20);
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'h'; c++) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());

  if (Forward()) {
    // Warm cache for a-g, leave h uncached.
    for (char c = 'a'; c <= 'g'; c++) {
      ASSERT_EQ(Get(std::string(1, c)), std::string("v") + c);
    }
    // Delete d-g (4 contiguous tombstones).
    for (char c = 'd'; c <= 'g'; c++) {
      ASSERT_OK(Delete(std::string(1, c)));
    }
  } else {
    // Warm cache for b-h, leave a uncached.
    for (char c = 'b'; c <= 'h'; c++) {
      ASSERT_EQ(Get(std::string(1, c)), std::string("v") + c);
    }
    // Delete b-e (4 contiguous tombstones).
    for (char c = 'b'; c <= 'e'; c++) {
      ASSERT_OK(Delete(std::string(1, c)));
    }
  }

  {
    ReadOptions ro;
    ro.read_tier = kBlockCacheTier;
    Slice upper("z");
    ro.iterate_upper_bound = &upper;
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      }
    }
    ASSERT_TRUE(iter->status().IsIncomplete());
  }

  // No range tombstone should have been inserted despite meeting threshold:
  // conversion is disabled for kBlockCacheTier, and the iterator terminated
  // with Incomplete (cache miss).
  ASSERT_EQ(attempted_insert_ranges_.size(), 0);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);

  // All keys must still be readable via normal Get.
  if (Forward()) {
    ASSERT_EQ(Get("h"), "vh");
  } else {
    ASSERT_EQ(Get("a"), "va");
  }
}

TEST_P(ReadPathRangeTombstoneTest, NoInsertionFromMemtableTierIterator) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // "c" is live and only exists in an SST file, which a kMemtableTier
  // iterator does not read.
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Flush());

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("d"));
  ASSERT_OK(Put("e", "ve"));

  {
    ReadOptions ro;
    ro.read_tier = kMemtableTier;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    std::vector<std::string> seen;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        seen.push_back(iter->key().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        seen.insert(seen.begin(), iter->key().ToString());
      }
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(seen, std::vector<std::string>({"a", "e"}));
  }

  ASSERT_EQ(Get("c"), "vc");
  ASSERT_EQ(attempted_insert_ranges_.size(), 0);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(Get("c"), "vc");
}

TEST_P(ReadPathRangeTombstoneTest, PartialTierReadsAfterConversion) {
  Options options = CurrentOptions();
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  std::shared_ptr<Cache> block_cache = NewLRUCache(1 << 20);
  table_options.block_cache = block_cache;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  // Conversion starts disabled so the reads recorded before it do not insert.
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'h'; c++) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("c"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a", "va2"));
  ASSERT_OK(Delete("d"));
  ASSERT_OK(Put("e", "ve2"));
  ASSERT_OK(Delete("e"));

  auto scan = [&](ReadTier tier) {
    ReadOptions ro;
    ro.read_tier = tier;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    std::vector<std::string> out;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        out.push_back(iter->key().ToString() + "=" + iter->value().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        out.insert(out.begin(),
                   iter->key().ToString() + "=" + iter->value().ToString());
      }
    }
    out.push_back(iter->status().ToString());
    return out;
  };
  // kMemtableTier only affects iterators, so point reads compare
  // kBlockCacheTier with kReadAllTier.
  auto gets = [&](ReadTier tier) {
    ReadOptions ro;
    ro.read_tier = tier;
    std::vector<std::string> out;
    for (char c = 'a'; c <= 'h'; c++) {
      std::string value;
      Status s = db_->Get(ro, std::string(1, c), &value);
      out.push_back(std::string(1, c) + ":" + (s.ok() ? value : s.ToString()));
    }
    return out;
  };

  const auto cold_cache_scan_before = scan(kBlockCacheTier);
  const auto cold_cache_gets_before = gets(kBlockCacheTier);
  const std::string incomplete =
      Status::Incomplete("no blocking io").ToString();
  ASSERT_EQ(cold_cache_scan_before.back(), incomplete);
  ASSERT_EQ(cold_cache_gets_before[1], "b:" + incomplete);
  ASSERT_EQ(cold_cache_gets_before[2], "c:" + incomplete);

  // A full scan with conversion disabled reads every block into the cache.
  const std::vector<std::string> full_view = {"a=va2", "f=vf", "g=vg", "h=vh",
                                              "OK"};
  ASSERT_EQ(scan(kReadAllTier), full_view);
  ASSERT_EQ(attempted_insert_ranges_.size(), 0);

  const auto mem_scan_before = scan(kMemtableTier);
  ASSERT_EQ(mem_scan_before, std::vector<std::string>({"a=va2", "OK"}));
  const auto warm_cache_scan_before = scan(kBlockCacheTier);
  ASSERT_EQ(warm_cache_scan_before, full_view);
  const auto warm_cache_gets_before = gets(kBlockCacheTier);
  const auto full_gets = gets(kReadAllTier);
  ASSERT_EQ(warm_cache_gets_before, full_gets);

  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "2"}}));
  // A complete kBlockCacheTier scan does not convert. Only kReadAllTier does.
  ASSERT_EQ(scan(kBlockCacheTier), warm_cache_scan_before);
  ASSERT_EQ(attempted_insert_ranges_.size(), 0);
  ASSERT_EQ(scan(kReadAllTier), full_view);
  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "f");
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      1);

  ASSERT_EQ(scan(kMemtableTier), mem_scan_before);
  ASSERT_EQ(scan(kBlockCacheTier), warm_cache_scan_before);
  ASSERT_EQ(gets(kBlockCacheTier), warm_cache_gets_before);

  // With a cold cache, Gets of the covered keys "b" and "c" now stop at the
  // memtable range tombstone and return the full-tier NotFound instead of
  // Incomplete. No read returns a different value.
  block_cache->EraseUnRefEntries();
  ASSERT_EQ(scan(kBlockCacheTier), cold_cache_scan_before);
  auto expected_cold_cache_gets = cold_cache_gets_before;
  expected_cold_cache_gets[1] = full_gets[1];
  expected_cold_cache_gets[2] = full_gets[2];
  ASSERT_EQ(gets(kBlockCacheTier), expected_cold_cache_gets);
}

TEST_P(ReadPathRangeTombstoneTest,
       SkipInsertionWhenCoveredByOlderSameStartRange) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'h'; c++) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());

  // The newest same-start tombstone only covers part of the conversion.
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "d", "h"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "d", "f"));

  for (char c = 'd'; c <= 'g'; c++) {
    ASSERT_OK(Delete(std::string(1, c)));
  }

  attempted_insert_ranges_.clear();
  ReadOptions ro;
  Slice upper("z");
  ro.iterate_upper_bound = &upper;
  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
  if (Forward()) {
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    }
  } else {
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
    }
  }
  ASSERT_OK(iter->status());

  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
  ASSERT_GT(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_DISCARDED),
      0);
}

// With user-defined timestamps (UDT), a reader at timestamp T sees the range
// tombstones whose end key has a timestamp at or below T. A converted range
// tombstone would get the timestamp of its end key. In this test, "a" to "h"
// are written at timestamp 1 and "b" to "f" are deleted at timestamp 2. In
// both directions, a conversion by a scan at the max timestamp would insert
// ["b"@2, "g"@1). Its end key has timestamp 1, so a read at timestamp 1 would
// see it and miss "b" to "f". So no read converts in a column family with UDT.
TEST_P(ReadPathRangeTombstoneTest, UDTOlderTimestampReadAfterMaxTimestampScan) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  DestroyAndReopen(options);

  std::string ts1;
  std::string ts2;
  PutFixed64(&ts1, 1);
  PutFixed64(&ts2, 2);
  Slice ts1_slice(ts1);
  Slice ts2_slice(ts2);
  std::string max_ts;
  Slice max_ts_slice = MaxTimestamp(&max_ts);
  for (char c = 'a'; c <= 'h'; c++) {
    ASSERT_OK(db_->Put(WriteOptions(), std::string(1, c), ts1_slice,
                       std::string("v") + c));
  }
  ASSERT_OK(Flush());
  for (char c = 'b'; c <= 'f'; c++) {
    ASSERT_OK(db_->Delete(WriteOptions(), std::string(1, c), ts2_slice));
  }

  // The scan at the max timestamp steps over the five deletes.
  ReadOptions latest_ro;
  latest_ro.timestamp = &max_ts_slice;
  {
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(latest_ro));
    if (Forward()) {
      iter->Seek("a");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("a", iter->key());
      iter->Next();
    } else {
      iter->SeekForPrev("g");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ("g", iter->key());
      iter->Prev();
    }
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(Forward() ? "g" : "a", iter->key());
    ASSERT_OK(iter->status());
  }
  // A read at timestamp 1 does not see the deletes, so it finds every key.
  // The data checks come first, so that they show the loss if a conversion
  // happens.
  ReadOptions old_ro;
  old_ro.timestamp = &ts1_slice;
  for (char c = 'a'; c <= 'h'; c++) {
    std::string value;
    ASSERT_OK(db_->Get(old_ro, std::string(1, c), &value));
    ASSERT_EQ(std::string("v") + c, value);
  }
  VerifyIteration({"a", "b", "c", "d", "e", "f", "g", "h"}, old_ro);
  VerifyIteration({"a", "g", "h"}, latest_ro);
  ASSERT_EQ(attempted_insert_ranges_.size(), 0u);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
}

// With user-defined timestamps (UDT), the range tombstones that cover a key
// must have their sequence numbers and timestamps in the same order. The
// fragmenter sorts the two lists separately, and a reader picks one position
// and uses it in both lists. A converted range tombstone would break that
// order: it gets the newest sequence number (the scan's), but the timestamp of
// its end key, which can be older than the timestamp of an overlapping range
// tombstone written before it. Then a reader that cannot see the converted
// range tombstone at all can still lose keys.
//
// In this test, all writes use non-decreasing timestamps. "a" to "h" are
// written at timestamp 1. "b", "d", "e" and "f" are deleted at timestamp 2, and
// a DeleteRange ["c", "d") is written at timestamp 3. The DeleteRange hides "c"
// from the scan, so the scan sees four adjacent deletes, which reaches
// min_tombstones_for_range_conversion (4). The write of "z" after the snapshot
// puts the scan's sequence number above the snapshot, so the snapshot cannot
// see a converted range tombstone. A conversion by the scan at the max
// timestamp would insert ["b"@2, "g"@1). A read at timestamp 2 on the snapshot
// would then pair the sequence number of the DeleteRange with timestamp 1 and
// miss "c"@1.
TEST_P(ReadPathRangeTombstoneTest, UDTSnapshotReadAfterOverlappingDeleteRange) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 4;
  options.statistics = CreateDBStatistics();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  DestroyAndReopen(options);

  std::string ts1;
  std::string ts2;
  std::string ts3;
  PutFixed64(&ts1, 1);
  PutFixed64(&ts2, 2);
  PutFixed64(&ts3, 3);
  Slice ts1_slice(ts1);
  Slice ts2_slice(ts2);
  Slice ts3_slice(ts3);
  std::string max_ts;
  Slice max_ts_slice = MaxTimestamp(&max_ts);
  for (char c = 'a'; c <= 'h'; c++) {
    ASSERT_OK(db_->Put(WriteOptions(), std::string(1, c), ts1_slice,
                       std::string("v") + c));
  }
  ASSERT_OK(Flush());
  for (const char* key : {"b", "d", "e", "f"}) {
    ASSERT_OK(db_->Delete(WriteOptions(), key, ts2_slice));
  }
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "c",
                             "d", ts3_slice));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->Put(WriteOptions(), "z", ts3_slice, "vz"));

  // The scan at the max timestamp steps over "b" to "f".
  ReadOptions latest_ro;
  latest_ro.timestamp = &max_ts_slice;
  VerifyIteration({"a", "g", "h", "z"}, latest_ro);

  // A read at timestamp 2 on the snapshot does not see the DeleteRange at
  // timestamp 3, so it finds "c"@1. It sees the deletes at timestamp 2. The
  // data checks come first, so that they show the loss if a conversion happens.
  ReadOptions old_ro;
  old_ro.timestamp = &ts2_slice;
  old_ro.snapshot = snapshot.snapshot();
  std::string value;
  Status s = db_->Get(old_ro, "c", &value);
  ASSERT_OK(s);
  ASSERT_EQ("vc", value);
  for (const char* key : {"b", "d", "e", "f"}) {
    s = db_->Get(old_ro, key, &value);
    ASSERT_TRUE(s.IsNotFound()) << key << ": " << s.ToString();
  }
  VerifyIteration({"a", "c", "g", "h"}, old_ro);

  ASSERT_EQ(attempted_insert_ranges_.size(), 0u);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);
}

// Regression test: an older UDT read timestamp can hide newer live versions
// inside a delete run. Range conversion must stay disabled in that case, or
// the converted range tombstone will incorrectly hide those newer versions
// for later max-timestamp reads.
TEST_P(ReadPathRangeTombstoneTest, UDTOlderTimestampDisablesInsertion) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  DestroyAndReopen(options);

  std::string ts1;
  std::string ts2;
  std::string ts3;
  PutFixed64(&ts1, 1);
  PutFixed64(&ts2, 2);
  PutFixed64(&ts3, 3);
  Slice ts1_slice(ts1);
  Slice ts2_slice(ts2);
  Slice ts3_slice(ts3);
  std::string max_ts;
  Slice max_ts_slice = MaxTimestamp(&max_ts);

  ASSERT_OK(db_->Put(WriteOptions(), "a", ts1_slice, "va1"));
  ASSERT_OK(db_->Put(WriteOptions(), "c", ts1_slice, "vc1"));
  ASSERT_OK(db_->Put(WriteOptions(), "d", ts1_slice, "vd1"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->Delete(WriteOptions(), "a", ts2_slice));
  ASSERT_OK(db_->Delete(WriteOptions(), "c", ts2_slice));

  ASSERT_OK(db_->Put(WriteOptions(), "a", ts3_slice, "va3"));
  ASSERT_OK(db_->Put(WriteOptions(), "b", ts3_slice, "vb3"));
  ASSERT_OK(db_->Put(WriteOptions(), "c", ts3_slice, "vc3"));

  attempted_insert_ranges_.clear();
  ReadOptions old_ro;
  old_ro.timestamp = &ts2_slice;
  VerifyIteration({"d"}, old_ro);

  ASSERT_EQ(attempted_insert_ranges_.size(), 0u);
  ASSERT_EQ(
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
      0);

  ReadOptions latest_ro;
  latest_ro.timestamp = &max_ts_slice;
  VerifyIteration({"a", "b", "c", "d"}, latest_ro);
}

TEST_P(ReadPathRangeTombstoneTest, SeekForPrevTombstone) {
  // SeekForPrev lands directly on tombstones. No upper bound. Forward
  // exhaustion past h falls back to saved_key_="h" -> [e, h), covering
  // e,f,g with h as a point tombstone.
  // Reverse: SeekForPrev("h") -> Delete(h,g,f,e) -> live "d" -> range [e, h).
  for (bool use_udt : {false, true}) {
    SCOPED_TRACE(use_udt ? "with UDT" : "without UDT");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 4;
    options.statistics = CreateDBStatistics();
    if (use_udt) {
      options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    }
    DestroyAndReopen(options);

    std::string ts;
    Slice ts_slice;
    std::string read_ts;
    Slice read_ts_slice;
    Slice* ts_ptr = nullptr;
    if (use_udt) {
      PutFixed64(&ts, 1);
      ts_slice = Slice(ts);
      read_ts_slice = MaxTimestamp(&read_ts);
      ts_ptr = &ts_slice;
    }
    SetupTestData('a', 'h', /*flushed_point_dels=*/{},
                  /*memtable_point_dels=*/{"e", "f", "g", "h"}, ts_ptr);
    attempted_insert_ranges_.clear();

    ReadOptions ro;
    if (use_udt) {
      ro.timestamp = &read_ts_slice;
    }
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));

    std::vector<std::string> keys;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        keys.push_back(iter->key().ToString());
      }
    } else {
      // SeekForPrev("h") lands on Delete(h), traverses g,f,e -> finds "d".
      for (iter->SeekForPrev("h"); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      std::reverse(keys.begin(), keys.end());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(keys, (std::vector<std::string>{"a", "b", "c", "d"}));

    // With user-defined timestamps, no read converts. Without them, forward
    // exhausts past h -> saved_key_="h" fallback -> [e, h), covering e,f,g
    // with h as a point tombstone; reverse ends at the seek target "h".
    const uint64_t expected_insertions = use_udt ? 0 : 1;
    ASSERT_EQ(attempted_insert_ranges_.size(), expected_insertions);
    if (!use_udt) {
      AssertRange(0, "e", "h");
    }
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        expected_insertions);
  }
}

TEST_P(ReadPathRangeTombstoneTest, UpperBoundTombstone) {
  // iterate_upper_bound lands past the data. Both directions see tombstones
  // e-h. Forward exhausts naturally past h (no key in DB >= upper) so the
  // forward path falls back to saved_key_ ("h") as the exclusive end_key,
  // covering n-1 of n deletes -- [e, h). The remaining tombstone for h
  // stays as a point delete. Reverse captures the live key "d" before the
  // run and uses it via range_tomb_end_key_ -- [e, i) when SeekToLast
  // delegates to SeekForPrev("i").
  for (bool use_udt : {false, true}) {
    SCOPED_TRACE(use_udt ? "with UDT" : "without UDT");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 4;
    options.statistics = CreateDBStatistics();
    if (use_udt) {
      options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    }
    DestroyAndReopen(options);

    std::string ts;
    Slice ts_slice;
    std::string read_ts;
    Slice read_ts_slice;
    Slice* ts_ptr = nullptr;
    if (use_udt) {
      PutFixed64(&ts, 1);
      ts_slice = Slice(ts);
      read_ts_slice = MaxTimestamp(&read_ts);
      ts_ptr = &ts_slice;
    }
    SetupTestData('a', 'h', /*flushed_point_dels=*/{},
                  /*memtable_point_dels=*/{"e", "f", "g", "h"}, ts_ptr);
    attempted_insert_ranges_.clear();

    ReadOptions ro;
    if (use_udt) {
      ro.timestamp = &read_ts_slice;
    }
    std::string upper_str = "i";
    Slice upper(upper_str);
    ro.iterate_upper_bound = &upper;
    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));

    std::vector<std::string> keys;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        keys.push_back(iter->key().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      std::reverse(keys.begin(), keys.end());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(keys, (std::vector<std::string>{"a", "b", "c", "d"}));

    // With user-defined timestamps, no read converts.
    const uint64_t expected_insertions = use_udt ? 0 : 1;
    ASSERT_EQ(attempted_insert_ranges_.size(), expected_insertions);
    if (!use_udt) {
      AssertRange(0, "e", Forward() ? "h" : "i");
    }
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        expected_insertions);
  }
}

TEST_P(ReadPathRangeTombstoneTest, LowerBoundTruncatesReverse) {
  // Keys a-j, delete a-h. Lower bound "e" truncates reverse iteration
  // mid-tombstone-run. Forward: tombstones e-h ended by live key i -> [e, i).
  // Reverse: tombstones h,g,f,e then lower_bound hit -> flush [e, i).
  for (bool use_udt : {false, true}) {
    SCOPED_TRACE(use_udt ? "with UDT" : "without UDT");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 4;
    options.statistics = CreateDBStatistics();
    if (use_udt) {
      options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    }
    DestroyAndReopen(options);

    std::string ts;
    Slice ts_slice;
    std::string read_ts;
    Slice read_ts_slice;
    Slice* ts_ptr = nullptr;
    if (use_udt) {
      PutFixed64(&ts, 1);
      ts_slice = Slice(ts);
      read_ts_slice = MaxTimestamp(&read_ts);
      ts_ptr = &ts_slice;
    }
    SetupTestData(
        'a', 'j', /*flushed_point_dels=*/{},
        /*memtable_point_dels=*/{"a", "b", "c", "d", "e", "f", "g", "h"},
        ts_ptr);
    attempted_insert_ranges_.clear();

    ReadOptions ro;
    if (use_udt) {
      ro.timestamp = &read_ts_slice;
    }
    std::string lower_str = "e";
    Slice lower(lower_str);
    ro.iterate_lower_bound = &lower;
    std::string upper_str = "z";
    Slice upper(upper_str);
    ro.iterate_upper_bound = &upper;

    auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ro));
    std::vector<std::string> keys;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        keys.push_back(iter->key().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      std::reverse(keys.begin(), keys.end());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(keys, (std::vector<std::string>{"i", "j"}));

    // Without user-defined timestamps, both directions produce one range
    // covering tombstones e-h. With them, no read converts.
    const uint64_t expected_insertions = use_udt ? 0 : 1;
    ASSERT_EQ(attempted_insert_ranges_.size(), expected_insertions);
    if (!use_udt) {
      AssertRange(0, "e", "i");
    }
    ASSERT_EQ(
        options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED),
        expected_insertions);
  }
}

// Regression test: a delete run discovered through the reseek path must be
// materialized at the reader's sequence so older snapshots keep seeing the
// pre-delete values.
TEST_P(ReadPathRangeTombstoneTest,
       ReseekDiscoveredDeleteRunPreservesOlderSnapshots) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  // Low skip threshold forces FindValueForCurrentKeyUsingSeek for keys with
  // many versions.
  options.max_sequential_skip_in_iterations = 2;
  DestroyAndReopen(options);

  // Put keys a-d, flush so they get low sequence numbers.
  //   seq 1: Put(a)  seq 2: Put(b)  seq 3: Put(c)  seq 4: Put(d)
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Put("d", "vd"));
  ASSERT_OK(Flush());

  // Give both b and c extra versions so FindValueForCurrentKey triggers the
  // reseek path for each.
  //   seq 5-7: Put(b) x3     seq 8-10: Put(c) x3
  ASSERT_OK(Put("b", "b_v2"));
  ASSERT_OK(Put("b", "b_v3"));
  ASSERT_OK(Put("b", "b_v4"));
  ASSERT_OK(Put("c", "c_v2"));
  ASSERT_OK(Put("c", "c_v3"));
  ASSERT_OK(Put("c", "c_v4"));

  // Snapshot BEFORE the deletes. At this snapshot b and c are live.
  const Snapshot* snap = db_->GetSnapshot();

  // Delete b and c (2 tombstones = threshold).
  //   seq 11: Del(b)   seq 12: Del(c)
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("c"));

  // Iterate at the latest sequence. Both b and c hit the reseek path and
  // convert a range tombstone [b, d) for later readers at the same seq.
  attempted_insert_ranges_.clear();
  VerifyIteration({"a", "d"});

  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "d");

  // Read with the earlier snapshot. The point deletes (seq 11-12) are not
  // visible, so b and c must remain live after the latest iterator ran.
  ReadOptions ro;
  ro.snapshot = snap;
  VerifyIteration({"a", "b", "c", "d"}, ro);

  db_->ReleaseSnapshot(snap);
}

// Regression test: keys written entirely after the snapshot do not break a
// tombstone run discovered by reverse iteration.
TEST_P(ReadPathRangeTombstoneTest, InvisibleKeysDontBreakTombstoneRun) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // Base keys: a, b, d, f.
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("d", "vd"));
  ASSERT_OK(Put("f", "vf"));
  ASSERT_OK(Flush());

  // Delete b, d -- visible tombstones.
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("d"));

  // Snapshot S.  At S: a(live), b(del), d(del), f(live).
  const Snapshot* snap = db_->GetSnapshot();

  // Write c, e AFTER the snapshot -- invisible at S.
  // At S the iterator sees: a(live), b(del), c(invis), d(del),
  //   e(invis), f(live).
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Put("e", "ve"));

  ReadOptions ro;
  ro.snapshot = snap;
  attempted_insert_ranges_.clear();
  VerifyIteration({"a", "f"}, ro);

  // Invisible keys c and e should not break the tombstone run.
  // 2 tombstones (b, d) >= threshold -> range [b, f).
  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "f");

  db_->ReleaseSnapshot(snap);
}

// Regression test: a converted tombstone can land in the current memtable at
// an older snapshot sequence than a live point already ingested into an older
// L0 file. Latest point lookups must continue searching that older file when
// its sequence range can still contain a newer point version.
TEST_P(ReadPathRangeTombstoneTest, NewerPointInOlderFileStillVisible) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.disable_auto_compactions = true;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  ASSERT_OK(Put("b", "vb"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(Put("d", "vd"));
  ASSERT_OK(Flush());

  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("c"));
  ASSERT_OK(Flush());

  // Keep the active memtable older than the snapshot so the read path is
  // allowed to convert a tombstone into it later.
  ASSERT_OK(Put("z", "vz_anchor"));
  const Snapshot* snap = db_->GetSnapshot();

  const std::string ingest_file = dbname_ + "_live_c.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(ingest_file));
    ASSERT_OK(writer.Put("c", "vc_live"));
    ASSERT_OK(writer.Finish());
  }

  IngestExternalFileOptions ifo;
  ifo.allow_blocking_flush = false;
  ASSERT_OK(db_->IngestExternalFile({ingest_file}, ifo));
  ASSERT_EQ(Get("c"), "vc_live");

  attempted_insert_ranges_.clear();
  ReadOptions snap_ro;
  snap_ro.snapshot = snap;
  VerifyIteration({"d", "z"}, snap_ro);

  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "d");

  const Snapshot* latest = db_->GetSnapshot();
  ASSERT_EQ(Get("c", latest), "vc_live");
  ASSERT_EQ(MultiGet({"c"}, latest), (std::vector<std::string>{"vc_live"}));

  db_->ReleaseSnapshot(latest);
  db_->ReleaseSnapshot(snap);
}

// Regression test: SeekToLast() after Seek() must clear stale saved_key_ to
// avoid corrupting range tombstone tracking bounds.
TEST_P(ReadPathRangeTombstoneTest, SeekToLastStaleSavedKey) {
  if (Forward()) {
    return;
  }

  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'z'; c++) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(Delete("x"));
  ASSERT_OK(Delete("y"));

  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ReadOptions()));

  // Seek populates saved_key_ with "a".
  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key().ToString());

  // SeekToLast must not carry the stale saved_key_ into range tombstone bounds.
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("z", iter->key().ToString());

  // Reverse iteration skips deleted x and y.
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("w", iter->key().ToString());

  // A SeekForPrev() that finds no key leaves its target in saved_key_ as an
  // internal key. SeekToLast() clears it, and must then start with no end key.
  // The long target is kept in a heap buffer, the short one inline.
  for (const std::string& target : {std::string("0"), std::string(100, '0')}) {
    SCOPED_TRACE("target size=" + std::to_string(target.size()));
    iter->SeekForPrev(target);
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ("z", iter->key().ToString());
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("w", iter->key().ToString());
  }

  // The other ways into a reverse scan, after each other on one iterator:
  // SeekForPrev() that finds a key, Prev() after Next(), and SeekToLast()
  // after Refresh().
  iter->SeekForPrev("m");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("m", iter->key().ToString());
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("l", iter->key().ToString());
  iter->Seek("a");
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("b", iter->key().ToString());
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key().ToString());
  iter->Prev();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_OK(iter->Refresh());
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("z", iter->key().ToString());
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("w", iter->key().ToString());
  ASSERT_OK(iter->status());
}

// SeekForPrev("") gives the first run of a reverse scan an end key: the empty
// key. An unbounded SeekToLast() gives it no end key. With
// ReverseBytewiseComparator the empty key sorts after every other key, so
// SeekForPrev("") starts at the largest key and the run before the first live
// key can convert.
TEST_P(ReadPathRangeTombstoneTest, EmptySeekForPrevTargetIsAnEndKey) {
  if (Forward()) {
    ROCKSDB_GTEST_BYPASS("SeekForPrev() starts a reverse scan.");
  }
  for (const bool seek_for_prev : {false, true}) {
    SCOPED_TRACE("seek_for_prev=" + std::to_string(seek_for_prev));
    Options options = CurrentOptions();
    options.comparator = ReverseBytewiseComparator();
    options.min_tombstones_for_range_conversion = 2;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    // In comparator order the keys are e < d < c < b < a < "".
    SetupTestData('a', 'e', {}, {"a", "b"});
    attempted_insert_ranges_.clear();

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    if (seek_for_prev) {
      iter->SeekForPrev("");
    } else {
      iter->SeekToLast();
    }
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ("c", iter->key().ToString());
    if (seek_for_prev) {
      ASSERT_EQ(attempted_insert_ranges_.size(), 1);
      AssertRange(0, "b", "");
      ASSERT_EQ(options.statistics->getTickerCount(
                    READ_PATH_RANGE_TOMBSTONES_INSERTED),
                1);
    } else {
      ASSERT_TRUE(attempted_insert_ranges_.empty());
      ASSERT_EQ(options.statistics->getTickerCount(
                    READ_PATH_RANGE_TOMBSTONES_INSERTED),
                0);
    }
  }
}

TEST_P(ReadPathRangeTombstoneTest, SeekToLastTombstones) {
  if (Forward()) {
    ROCKSDB_GTEST_BYPASS(
        "SeekToLast tombstone materialization is reverse-only.");
  }

  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'z'; c++) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(Delete("x"));
  ASSERT_OK(Delete("y"));
  auto iter = std::unique_ptr<Iterator>(db_->NewIterator(ReadOptions()));
  attempted_insert_ranges_.clear();

  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key().ToString());

  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("z", iter->key().ToString());
  ASSERT_EQ(attempted_insert_ranges_.size(), 0u);

  // Reverse iteration skips deleted x and y.
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ("w", iter->key().ToString());
  ASSERT_EQ(attempted_insert_ranges_.size(), 1u);
  AssertRange(0, "x", "z");
}

// Regression test for a crash-test pattern where the interior between two
// point tombstones is hidden by a later DeleteRange. A latest iterator may
// still convert a redundant range tombstone, but an older snapshot must
// continue to see the pre-DeleteRange live key after iteration.
TEST_P(ReadPathRangeTombstoneTest,
       RangeDeletedInteriorPreservesOlderSnapshots) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  for (char c = 'a'; c <= 'n'; ++c) {
    ASSERT_OK(Put(std::string(1, c), std::string("v") + c));
  }
  ASSERT_OK(Flush());

  // Point tombstones at the boundaries of the future range-deleted interior.
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("m"));

  const Snapshot* snap = db_->GetSnapshot();
  ReadOptions snap_ro;
  snap_ro.snapshot = snap;
  std::string snap_value;
  ASSERT_OK(db_->Get(snap_ro, "c", &snap_value));
  ASSERT_EQ(snap_value, "vc");

  // Latest readers now see c-l deleted by range tombstone, but the older
  // snapshot above must still see them live.
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "c", "m"));

  attempted_insert_ranges_.clear();
  VerifyIteration({"a", "n"});

  // Materialize the redundant tombstone at the latest read sequence only.
  ASSERT_EQ(attempted_insert_ranges_.size(), 1);
  AssertRange(0, "b", "n");

  snap_value.clear();
  ASSERT_OK(db_->Get(snap_ro, "c", &snap_value));
  ASSERT_EQ(snap_value, "vc");

  db_->ReleaseSnapshot(snap);
}

// An ingested file that gets no new sequence number is invisible to an
// iterator created before the ingestion. That iterator must not convert the
// deleted keys around the file into a range tombstone that covers it.
TEST_P(ReadPathRangeTombstoneTest, IngestedFileSurvivesOlderIterator) {
  enum class IngestMode { kSeqnoZero, kIngestBehind, kDbGenerated };
  for (IngestMode mode : {IngestMode::kSeqnoZero, IngestMode::kIngestBehind,
                          IngestMode::kDbGenerated}) {
    SCOPED_TRACE("ingest mode " + std::to_string(static_cast<int>(mode)));
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    options.cf_allow_ingest_behind = mode == IngestMode::kIngestBehind;
    DestroyAndReopen(options);

    std::string file = dbname_ + "/ingest_c.sst";
    SequenceNumber expected_file_seqno = 0;
    if (mode == IngestMode::kDbGenerated) {
      const std::string src_path = dbname_ + "_src";
      ASSERT_OK(DestroyDB(src_path, options));
      std::unique_ptr<DB> src;
      ASSERT_OK(DB::Open(options, src_path, &src));
      ASSERT_OK(src->Put(WriteOptions(), "c", "vc"));
      ASSERT_OK(src->Flush(FlushOptions()));
      std::vector<LiveFileMetaData> src_files;
      src->GetLiveFilesMetaData(&src_files);
      ASSERT_EQ(src_files.size(), 1);
      expected_file_seqno = src_files[0].largest_seqno;
      ASSERT_GT(expected_file_seqno, 0);
      file = src_files[0].directory + "/" + src_files[0].relative_filename;
      ASSERT_OK(src->Close());
    } else {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("c", "vc"));
      ASSERT_OK(writer.Finish());
    }

    for (const char* key : {"a", "b", "d", "e", "f", "g"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("d"));
    // The iterator sequence number must be above the DB-generated file's.
    ASSERT_OK(Delete("f"));
    ASSERT_GT(db_->GetLatestSequenceNumber(), expected_file_seqno);

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

    // "c" falls between the deleted keys and overlaps no key in the DB.
    IngestExternalFileOptions ifo;
    ifo.ingest_behind = mode == IngestMode::kIngestBehind;
    ifo.allow_db_generated_files = mode == IngestMode::kDbGenerated;
    ASSERT_OK(db_->IngestExternalFile({file}, ifo));
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    bool found = false;
    for (const auto& f : files) {
      if (f.smallestkey == "c") {
        found = true;
        ASSERT_EQ(f.level, options.num_levels - 1);
        ASSERT_EQ(f.largest_seqno, expected_file_seqno);
      }
    }
    ASSERT_TRUE(found);
    ASSERT_EQ(Get("c"), "vc");

    // The iterator predates the ingestion, so it sees b and d as one run of
    // deleted keys.
    attempted_insert_ranges_.clear();
    if (Forward()) {
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "a");
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "e");
    } else {
      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "g");
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "e");
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "a");
    }
    ASSERT_OK(iter->status());
    iter.reset();
    ASSERT_EQ(attempted_insert_ranges_.size(), 1);
    AssertRange(0, "b", "e");

    EXPECT_EQ(Get("c"), "vc");
    VerifyIteration({"a", "c", "e", "g"});
    ASSERT_OK(Flush());
    Reopen(options);
    EXPECT_EQ(Get("c"), "vc");
  }
}

// NewIterator() references the SuperVersion before it reads the sequence
// number. An ingestion plus a write in between gives the iterator a sequence
// number above the ingested files'. The iterator must then read with the
// SuperVersion that has the files, so it sees them and does not convert the
// deleted keys around them into a range tombstone.
TEST_P(ReadPathRangeTombstoneTest, IteratorWithOlderSuperVersionSeesIngestion) {
  for (bool new_seqno : {false, true}) {
    SCOPED_TRACE(new_seqno ? "ingested with a new seqno"
                           : "ingested with seqno zero");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);

    for (const char* key : {"a", "b", "d", "e"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("d"));
    // The memtable stays empty, so the ingestion does not switch it.
    ASSERT_OK(Flush());

    // "c" alone overlaps no key, so it gets seqno zero. Adding "b" overlaps
    // the deleted "b" in L0, so the file gets a new seqno.
    const std::string file = dbname_ + "/ingest.sst";
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    if (new_seqno) {
      ASSERT_OK(writer.Put("b", "vb2"));
    }
    ASSERT_OK(writer.Put("c", "vc"));
    ASSERT_OK(writer.Finish());

    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::NewIterator:1",
          "ReadPathRangeTombstoneTest::OlderSuperVersion:Ingest"},
         {"ReadPathRangeTombstoneTest::OlderSuperVersion:Written",
          "DBImpl::NewIterator:2"}});
    std::unique_ptr<Iterator> iter;
    port::Thread reader([&]() { iter.reset(db_->NewIterator(ReadOptions())); });
    TEST_SYNC_POINT("ReadPathRangeTombstoneTest::OlderSuperVersion:Ingest");
    ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
    ASSERT_OK(Put("z", "vz"));
    TEST_SYNC_POINT("ReadPathRangeTombstoneTest::OlderSuperVersion:Written");
    reader.join();
    SyncPoint::GetInstance()->ClearTrace();
    SyncPoint::GetInstance()->LoadDependency({});

    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    bool found = false;
    for (const auto& f : files) {
      if (f.largestkey == "c") {
        found = true;
        ASSERT_EQ(f.largest_seqno > 0, new_seqno);
      }
    }
    ASSERT_TRUE(found);

    // The iterator reads past the write of "z" and sees the ingested file.
    attempted_insert_ranges_.clear();
    std::vector<std::string> seen;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        seen.push_back(iter->key().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        seen.insert(seen.begin(), iter->key().ToString());
      }
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(seen, new_seqno
                        ? std::vector<std::string>({"a", "b", "c", "e", "z"})
                        : std::vector<std::string>({"a", "c", "e", "z"}));
    iter.reset();
    // No two deleted keys are next to each other in that view.
    ASSERT_EQ(attempted_insert_ranges_.size(), 0);

    EXPECT_EQ(Get("c"), "vc");
    EXPECT_EQ(Get("b"), new_seqno ? "vb2" : "NOT_FOUND");
    ASSERT_OK(Flush());
    Reopen(options);
    EXPECT_EQ(Get("c"), "vc");
  }
}

namespace {
// Several tests below pause a single column family read after it references
// its SuperVersion and before it reads its sequence number. Each test then
// changes the DB in that window. SingleCFRead names the kind of read.
enum class SingleCFRead {
  kIterator,
  kMultiGet,
  kRefresh,
  kGet,
  kMultiGetEntity
};

// Returns the sync point where `read` has referenced its SuperVersion and has
// not yet read its sequence number.
const char* PauseAfterRefSV(SingleCFRead read) {
  switch (read) {
    case SingleCFRead::kIterator:
      return "DBImpl::NewIterator:1";
    case SingleCFRead::kMultiGet:
    case SingleCFRead::kMultiGetEntity:
      return "DBImpl::MultiCFSnapshot::SingleCFAfterRefSV";
    case SingleCFRead::kRefresh:
      return "ArenaWrappedDBIter::DoRefresh:AfterRefSV";
    case SingleCFRead::kGet:
      return "DBImpl::GetImpl:1";
  }
  return nullptr;
}

// Some tests need an atomic ingestion that is stopped in the middle. This
// class runs one IngestExternalFiles() call on a background thread. The call
// ingests `first_file` into `first_cf` and `second_file` into `second_cf`. It
// pauses at the sync point "DBImpl::IngestExternalFiles:InstallSVForFirstCF:0".
// At that point the call holds the DB mutex, has published its sequence
// number, and has installed the new SuperVersion of `first_cf` only.
// `second_cf` still has its old SuperVersion. The test reads in this pause and
// then calls Finish(). The destructor finishes the ingestion too, so the
// thread is joined even after a failed assertion.
class PausedAtomicIngestion {
 public:
  PausedAtomicIngestion(DB* db, ColumnFamilyHandle* first_cf,
                        const std::string& first_file,
                        ColumnFamilyHandle* second_cf,
                        const std::string& second_file)
      : release_future_(release_.get_future().share()) {
    SyncPoint::GetInstance()->SetCallBack(kPause, [this](void*) {
      if (!once_.exchange(true)) {
        paused_.set_value(true);
        release_future_.wait_for(std::chrono::minutes(5));
      }
    });
    ingester_ = port::Thread(
        [this, db, first_cf, first_file, second_cf, second_file]() {
          IngestExternalFileArg first_arg;
          first_arg.column_family = first_cf;
          first_arg.external_files = {first_file};
          IngestExternalFileArg second_arg;
          second_arg.column_family = second_cf;
          second_arg.external_files = {second_file};
          EXPECT_OK(db->IngestExternalFiles({first_arg, second_arg}));
          // The call returned without a pause. Tell WaitForPause().
          if (!once_.exchange(true)) {
            paused_.set_value(false);
          }
        });
  }

  ~PausedAtomicIngestion() {
    Finish();
    SyncPoint::GetInstance()->ClearCallBack(kPause);
  }

  // Waits up to 5 minutes for the ingestion to pause. Returns false if it
  // returned without a pause or did not pause in time.
  bool WaitForPause() {
    std::future<bool> paused_future = paused_.get_future();
    return paused_future.wait_for(std::chrono::minutes(5)) ==
               std::future_status::ready &&
           paused_future.get();
  }

  // Lets the ingestion finish and waits for its thread. Calls after the first
  // do nothing.
  void Finish() {
    if (!released_) {
      released_ = true;
      release_.set_value();
    }
    if (ingester_.joinable()) {
      ingester_.join();
    }
  }

 private:
  static constexpr char kPause[] =
      "DBImpl::IngestExternalFiles:InstallSVForFirstCF:0";
  // `paused_` gets true when the ingestion pauses, or false if the ingestion
  // returns without pausing. `once_` makes sure only one of them sets it.
  std::atomic<bool> once_{false};
  std::promise<bool> paused_;
  std::promise<void> release_;
  std::shared_future<void> release_future_;
  bool released_ = false;
  port::Thread ingester_;
};
}  // namespace

// A read references its SuperVersion before it reads the sequence number. If
// a file ingestion and one more write run in between, the read gets the
// sequence number S of that write but a SuperVersion without the ingested
// file. A newer iterator can then convert a run that the file's delete
// completes, at S. Without a fix, the old read sees that range tombstone but
// not the rest of the file: it sees the ingested delete of "b" but not the
// ingested put of "ax". The read must see either the whole ingestion or none
// of it.
TEST_P(ReadPathRangeTombstoneTest, ReadDoesNotSeePartOfIngestion) {
  using Read = SingleCFRead;
  for (Read read : {Read::kIterator, Read::kMultiGet, Read::kRefresh}) {
    SCOPED_TRACE("read " + std::to_string(static_cast<int>(read)));
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);

    // An SST file holds "b". The memtable deletes "a" and "c" around it.
    ASSERT_OK(Put("b", "old"));
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("a"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Put("d", "vd"));
    // The ingested file puts "ax" and deletes "b". No memtable key is in
    // ["ax", "b"], so the ingestion does not flush the memtable. The file
    // overlaps the SST file, so it gets a new sequence number.
    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("ax", "new"));
      ASSERT_OK(writer.Delete("b"));
      ASSERT_OK(writer.Finish());
    }

    std::unique_ptr<Iterator> refreshed;
    if (read == Read::kRefresh) {
      refreshed.reset(db_->NewIterator(ReadOptions()));
      // An unrelated ingestion changes the SuperVersion, so Refresh() builds
      // a new iterator tree.
      const std::string other = dbname_ + "/other.sst";
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(other));
      ASSERT_OK(writer.Put("z", "vz"));
      ASSERT_OK(writer.Finish());
      ASSERT_OK(db_->IngestExternalFile({other}, IngestExternalFileOptions()));
    }

    // Runs once, after the read references its SuperVersion and before it
    // reads the sequence number: ingest the file, write once more, then let a
    // new iterator convert the run "b", "c". The memtable refuses a conversion
    // at the ingested sequence number, so the write raises the read sequence
    // number above it; it deletes a key that does not exist. This runs on
    // another thread, because MultiGet() holds this thread's thread-local
    // SuperVersion slot.
    const char* pause = PauseAfterRefSV(read);
    bool paused = false;
    SyncPoint::GetInstance()->SetCallBack(pause, [&](void*) {
      if (paused) {
        return;
      }
      paused = true;
      port::Thread writer([&]() {
        ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
        ASSERT_OK(Delete("zz"));
        std::unique_ptr<Iterator> converter(db_->NewIterator(ReadOptions()));
        if (Forward()) {
          converter->Seek("b");
          ASSERT_TRUE(converter->Valid());
          ASSERT_EQ("d", converter->key().ToString());
        } else {
          converter->SeekForPrev("cc");
          ASSERT_TRUE(converter->Valid());
          ASSERT_EQ("ax", converter->key().ToString());
        }
        ASSERT_OK(converter->status());
      });
      writer.join();
    });
    attempted_insert_ranges_.clear();

    std::vector<std::string> seen;
    if (read == Read::kMultiGet) {
      const Slice keys[] = {"ax", "b"};
      PinnableSlice values[2];
      Status statuses[2];
      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), 2, keys, values,
                    statuses);
      for (int i = 0; i < 2; ++i) {
        if (statuses[i].ok()) {
          seen.push_back(keys[i].ToString());
        } else {
          ASSERT_TRUE(statuses[i].IsNotFound());
        }
      }
    } else {
      std::unique_ptr<Iterator> iter;
      if (read == Read::kIterator) {
        iter.reset(db_->NewIterator(ReadOptions()));
      } else {
        ASSERT_OK(refreshed->Refresh());
        iter = std::move(refreshed);
      }
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        seen.push_back(iter->key().ToString());
      }
      ASSERT_OK(iter->status());
    }
    SyncPoint::GetInstance()->ClearCallBack(pause);
    ASSERT_TRUE(paused);
    ASSERT_EQ(1, attempted_insert_ranges_.size());

    // The read sees the ingested put of "ax" with the ingested delete of "b".
    std::vector<std::string> expected;
    if (read == Read::kMultiGet) {
      expected = {"ax"};
    } else if (read == Read::kIterator) {
      expected = {"ax", "d"};
    } else {
      expected = {"ax", "d", "z"};
    }
    ASSERT_EQ(expected, seen);
  }
}

// The multi column family form of ReadDoesNotSeePartOfIngestion. A multi
// column family read without a snapshot reads its sequence number first and
// references its SuperVersions after that. One IngestExternalFiles() call
// ingests into the column families "other" and default, and pauses after it
// has published its sequence number S and installed the SuperVersion of
// "other". A read in this pause gets S, then references the old SuperVersion
// of default from its thread-local cache, which takes no DB mutex. Then the
// ingestion finishes. The read must see that its SuperVersion of default
// misses the ingestion and retry. Otherwise it sees the ingested put of "x" in
// "other" but not the ingested file of default: it finds the old "b" and not
// "ax". A conversion of the run "b", "c" cannot add to this, because the
// memtable refuses a conversion at the ingested sequence number S.
TEST_P(ReadPathRangeTombstoneTest, MultiCFReadDoesNotSeePartOfIngestion) {
  enum class Read { kMultiGet, kNewIterators };
  for (Read read : {Read::kMultiGet, Read::kNewIterators}) {
    SCOPED_TRACE("read " + std::to_string(static_cast<int>(read)));
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"other"}, options);

    // Each ingested file overlaps an SST file, so it gets a new sequence
    // number. In default, an SST file holds "b", and the memtable deletes "a"
    // and "c" around it. No memtable key is in ["ax", "b"], so the ingestion
    // does not flush the memtable.
    ASSERT_OK(Put(1, "x", "old"));
    ASSERT_OK(Flush(1));
    ASSERT_OK(Put("b", "old"));
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("a"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Put("d", "vd"));
    // This Get() caches the current SuperVersion of default in this thread's
    // thread-local slot, so the read below can reference it without the DB
    // mutex, which the paused ingestion holds.
    ASSERT_EQ("vd", Get("d"));
    const std::string other_file = dbname_ + "/other.sst";
    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(other_file));
      ASSERT_OK(writer.Put("x", "new"));
      ASSERT_OK(writer.Finish());
    }
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("ax", "new"));
      ASSERT_OK(writer.Delete("b"));
      ASSERT_OK(writer.Finish());
    }

    // The ingestion pauses after the SuperVersion of "other" is installed.
    PausedAtomicIngestion ingestion(db_.get(), handles_[1], other_file,
                                    handles_[0], file);
    ASSERT_TRUE(ingestion.WaitForPause());

    // Runs once, after the read references its first column family, which is
    // default: finish the ingestion.
    constexpr char kAfterRef[] = "DBImpl::MultiCFSnapshot::AfterRefSV";
    bool released = false;
    SyncPoint::GetInstance()->SetCallBack(kAfterRef, [&](void*) {
      if (released) {
        return;
      }
      released = true;
      ingestion.Finish();
    });

    // `seen` lists the keys that the read finds, as "<column family>:<key>".
    std::vector<std::string> seen;
    if (read == Read::kMultiGet) {
      // MultiGet() orders its column families by ID, so default comes first.
      ColumnFamilyHandle* cfs[] = {handles_[0], handles_[0], handles_[1]};
      const Slice keys[] = {"ax", "b", "x"};
      PinnableSlice values[3];
      Status statuses[3];
      db_->MultiGet(ReadOptions(), 3, cfs, keys, values, statuses);
      for (int i = 0; i < 3; ++i) {
        if (statuses[i].ok()) {
          seen.push_back(cfs[i]->GetName() + ":" + keys[i].ToString());
        } else {
          ASSERT_TRUE(statuses[i].IsNotFound());
        }
      }
    } else {
      std::vector<ColumnFamilyHandle*> cfs = {handles_[0], handles_[1]};
      std::vector<Iterator*> raw;
      ASSERT_OK(db_->NewIterators(ReadOptions(), cfs, &raw));
      std::vector<std::unique_ptr<Iterator>> iters(raw.begin(), raw.end());
      for (size_t i = 0; i < iters.size(); ++i) {
        for (iters[i]->SeekToFirst(); iters[i]->Valid(); iters[i]->Next()) {
          seen.push_back(cfs[i]->GetName() + ":" + iters[i]->key().ToString());
        }
        ASSERT_OK(iters[i]->status());
      }
    }
    SyncPoint::GetInstance()->ClearCallBack(kAfterRef);
    ASSERT_TRUE(released);

    // The read sees the ingested put of "ax" with the ingested delete of "b".
    std::vector<std::string> expected;
    if (read == Read::kMultiGet) {
      expected = {"default:ax", "other:x"};
    } else {
      expected = {"default:ax", "default:d", "other:x"};
    }
    ASSERT_EQ(expected, seen);
  }
}

// An ingestion with atomic_replace_range deletes the SST files inside the
// range. With snapshot_consistency = false it skips the overlap check against
// the existing SST files, so its file gets sequence number 0. A DB-generated
// file (allow_db_generated_files) keeps its own sequence numbers, which in
// this test are at or below the DB's last sequence number S. In both cases the
// ingestion publishes no new sequence number. An iterator created before it
// keeps the old view at S. A newer iterator reads at the same S with the new
// view, so a conversion of a run that the ingested file completes would be
// inserted at S, and the old iterator would see it over keys of the deleted
// file. The ingestion raises the memtable's seqno barrier to S, which refuses
// a conversion at S, so such a conversion waits for the next write.
//
// In this test an SST file holds "b", the memtable puts "0", deletes "a" and
// puts "d", and the ingestion replaces ["b", "c") with a file that deletes
// "bb" and puts "bz".
TEST_P(ReadPathRangeTombstoneTest, ReplaceRangeIngestionWithoutSequenceNumber) {
  for (bool db_generated : {false, true}) {
    SCOPED_TRACE(db_generated ? "DB-generated file" : "SstFileWriter file");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    attempted_insert_ranges_.clear();

    std::string file = dbname_ + "/replace.sst";
    if (db_generated) {
      // The source DB writes "bb" at sequence number 1 and "bz" at 2. The
      // target DB below reaches sequence number 4, so the ingested file keeps
      // sequence numbers below the read sequence number.
      const std::string src_path = dbname_ + "_src";
      ASSERT_OK(DestroyDB(src_path, options));
      std::unique_ptr<DB> src;
      ASSERT_OK(DB::Open(options, src_path, &src));
      ASSERT_OK(src->Delete(WriteOptions(), "bb"));
      ASSERT_OK(src->Put(WriteOptions(), "bz", "new"));
      ASSERT_OK(src->Flush(FlushOptions()));
      std::vector<LiveFileMetaData> src_files;
      src->GetLiveFilesMetaData(&src_files);
      ASSERT_EQ(1, src_files.size());
      ASSERT_EQ(2, src_files[0].largest_seqno);
      file = src_files[0].directory + "/" + src_files[0].relative_filename;
      ASSERT_OK(src->Close());
    } else {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Delete("bb"));
      ASSERT_OK(writer.Put("bz", "new"));
      ASSERT_OK(writer.Finish());
    }

    ASSERT_OK(Put("b", "old"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("0", "v0"));
    ASSERT_OK(Delete("a"));
    ASSERT_OK(Put("d", "vd"));
    const SequenceNumber seq = db_->GetLatestSequenceNumber();
    ASSERT_EQ(4, seq);
    // Do not position old_iter before the ingestion and the newer iterator's
    // scan. An iterator reads the range tombstones of the active memtable
    // when it is first positioned. If old_iter did that now, it would never
    // see the range tombstone that the newer iterator could insert later, and
    // the test would pass without the barrier.
    std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));

    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = {file};
    arg.options.snapshot_consistency = false;
    arg.options.allow_db_generated_files = db_generated;
    arg.atomic_replace_range = {{"b", "c"}};
    ASSERT_OK(db_->IngestExternalFiles({arg}));
    ASSERT_EQ(seq, db_->GetLatestSequenceNumber());

    // The newer iterator sees the run "a", "bb" and tries to convert it. The
    // barrier refuses the insert.
    {
      std::unique_ptr<Iterator> converter(db_->NewIterator(ReadOptions()));
      if (Forward()) {
        converter->Seek("a");
        ASSERT_TRUE(converter->Valid());
        ASSERT_EQ("bz", converter->key().ToString());
      } else {
        converter->SeekForPrev("by");
        ASSERT_TRUE(converter->Valid());
        ASSERT_EQ("0", converter->key().ToString());
      }
      ASSERT_OK(converter->status());
    }
    ASSERT_EQ(1, attempted_insert_ranges_.size());
    ASSERT_EQ(0, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));

    // The old iterator still sees the whole old view.
    std::vector<std::string> seen;
    for (old_iter->SeekToFirst(); old_iter->Valid(); old_iter->Next()) {
      seen.push_back(old_iter->key().ToString());
    }
    ASSERT_OK(old_iter->status());
    const std::vector<std::string> expected = {"0", "b", "d"};
    ASSERT_EQ(expected, seen);
    seen.clear();
    for (old_iter->SeekToLast(); old_iter->Valid(); old_iter->Prev()) {
      seen.push_back(old_iter->key().ToString());
    }
    ASSERT_OK(old_iter->status());
    const std::vector<std::string> expected_reverse = {"d", "b", "0"};
    ASSERT_EQ(expected_reverse, seen);

    // After the next write, a new iterator converts the run again, and the
    // insert goes through: the old iterator above is now the only reader at
    // S. SeekToFirst() reads every key from the start of the data, so it
    // reads the run "a", "bb" after the live "0" even if a seek to "a" could
    // skip it.
    ASSERT_OK(Put("e", "ve"));
    old_iter.reset();
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("0", iter->key().ToString());
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("bz", iter->key().ToString());
    ASSERT_OK(iter->status());
    iter.reset();
    ASSERT_EQ(2, attempted_insert_ranges_.size());
    ASSERT_EQ(1, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));
    ASSERT_EQ("NOT_FOUND", Get("bb"));
    ASSERT_EQ("new", Get("bz"));
    ASSERT_EQ("NOT_FOUND", Get("b"));
  }
}

// DeleteFilesInRanges() and FIFO compaction drop SST files without a new
// sequence number. In the DeleteFilesInRanges() tests an L2 file puts "a",
// "b", "c" and "z", an L1 file deletes "b" and "c", and the memtable puts "0".
// Dropping the L1 file makes "b" and "c" visible again. An iterator created
// before the drop still sees the run of deleted keys "b", "c". If it converted
// the run after the drop, the range tombstone would delete "b" and "c" again
// for every later read. The drop takes the ingestion lock, and before it
// releases the lock it raises the Version barrier of the active memtable, which
// refuses that conversion.
class FileDropReadPathRangeTombstoneTest : public ReadPathRangeTombstoneTest {
 protected:
  // Opens the DB and writes the data that is described above.
  // `before_memtable_writes`, if set, runs after the SST files are written and
  // before the memtable write.
  void OpenAndWrite(Options* options,
                    const std::function<void()>& before_memtable_writes = {}) {
    *options = CurrentOptions();
    options->min_tombstones_for_range_conversion = 2;
    options->disable_auto_compactions = true;
    options->statistics = CreateDBStatistics();
    DestroyAndReopen(*options);
    attempted_insert_ranges_.clear();
    for (const char* key : {"a", "b", "c", "z"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    MoveFilesToLevel(2);
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Flush());
    // DeleteFilesInRanges() does not drop L0 files.
    MoveFilesToLevel(1);
    if (before_memtable_writes) {
      before_memtable_writes();
    }
    ASSERT_OK(Put("0", "v0"));
  }

  // Drops the L1 file. The L2 file is not inside the range, so it stays.
  void DropL1File() {
    RangeOpt range("b", "c");
    ASSERT_OK(DeleteFilesInRanges(db_.get(), db_->DefaultColumnFamily(), &range,
                                  1, true /* include_end */));
  }

  // Returns the levels of the live SST files, in increasing order.
  std::vector<int> LiveFileLevels() {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    std::vector<int> levels;
    levels.reserve(files.size());
    for (const auto& f : files) {
      levels.push_back(f.level);
    }
    std::sort(levels.begin(), levels.end());
    return levels;
  }

  // Reads all keys with `iter` in the direction of the test.
  std::vector<std::string> ReadAll(Iterator* iter) {
    std::vector<std::string> seen;
    if (Forward()) {
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        seen.push_back(iter->key().ToString());
      }
    } else {
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        seen.insert(seen.begin(), iter->key().ToString());
      }
    }
    EXPECT_OK(iter->status());
    return seen;
  }

  // Scans `old_iter`, whose Version is from before the drop. The scan sees
  // the run "b", "c" and tries to convert it, and the conversion is refused.
  // Then checks that reads after the drop see "b" and "c": a snapshot taken
  // after the drop and before the scan, and a new iterator.
  void AssertOldIteratorCannotConvert(Iterator* old_iter,
                                      const Snapshot* snapshot,
                                      const std::vector<std::string>& old_view,
                                      const std::vector<std::string>& new_view,
                                      const Options& options) {
    ASSERT_EQ(old_view, ReadAll(old_iter));
    ASSERT_EQ(1, attempted_insert_ranges_.size());
    ASSERT_EQ(0, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));
    ASSERT_EQ("vb", Get("b", snapshot));
    ASSERT_EQ("vc", Get("c", snapshot));
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    ASSERT_EQ(new_view, ReadAll(iter.get()));
  }

  // Writes the same keys as OpenAndWrite() into a column family that migrates
  // from level compaction to FIFO compaction with a TTL. The L2 file is
  // written with level compaction, and the DB is reopened with FIFO
  // compaction. Then the L0 file deletes "b" and "c". The test makes the L0
  // file expire with the mock clock, and the TTL drop removes it. The
  // arguments are as in OpenAndWrite().
  void OpenFifoAndWrite(
      Options* options,
      const std::function<void()>& before_memtable_writes = {}) {
    env_->SetMockSleep();
    *options = CurrentOptions();
    options->env = env_;
    options->min_tombstones_for_range_conversion = 2;
    options->disable_auto_compactions = true;
    options->statistics = CreateDBStatistics();
    DestroyAndReopen(*options);
    attempted_insert_ranges_.clear();
    for (const char* key : {"a", "b", "c", "z"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    MoveFilesToLevel(2);

    options->compaction_style = kCompactionStyleFIFO;
    options->max_open_files = -1;
    options->ttl = 60 * 60;
    // Large enough that only the TTL drops files.
    options->compaction_options_fifo.max_table_files_size = uint64_t{1} << 40;
    Reopen(*options);
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Flush());
    ASSERT_EQ(std::vector<int>({0, 2}), LiveFileLevels());
    if (before_memtable_writes) {
      before_memtable_writes();
    }
    ASSERT_OK(Put("0", "v0"));
  }

  // Makes the L0 file of OpenFifoAndWrite() expire, and runs the TTL drop.
  void ExpireAndDropFifoFile() {
    env_->MockSleepForSeconds(2 * 60 * 60);
    // CompactRange() would flush the memtable first.
    ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr));
  }

  // LogAndApply() groups queued MANIFEST writes, and the first writer in the
  // queue (the leader) applies all of them. This groups the MANIFEST write of
  // a drop behind the write of a flush. The leader makes the Version with the
  // drop current and releases the DB mutex, and only later does the dropping
  // thread wake up and raise the barrier. In that gap, an iterator from
  // before the drop scans and tries to convert the run "b", "c". The drop
  // still holds the ingestion lock, so the conversion is refused.
  //
  // `open_and_write` is OpenAndWrite() or OpenFifoAndWrite(). Before the
  // memtable write, it writes "y" and starts a flush without waiting, so the
  // flush leads the batch. `drop` drops the file with the tombstones of "b"
  // and "c".
  void CheckDropGroupedBehindFlush(
      const std::function<void(Options*, const std::function<void()>&)>&
          open_and_write,
      const std::function<void()>& drop) {
    std::atomic<bool> armed{false};
    std::thread::id leader_thread;
    std::thread::id drop_thread;
    std::promise<void> old_iter_created;
    std::promise<void> drop_queued;
    port::Thread dropper;
    std::unique_ptr<Iterator> old_iter;
    std::vector<std::string> gap_view;
    bool scanned_in_gap = false;
    bool wait_timed_out = false;
    int same_cf_batches = 0;
    // Each callback runs under the DB mutex, which orders the accesses to the
    // variables above. The waits are bounded, so that a drop that never
    // queues fails the test instead of hanging it.
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
          if (!armed.load() || leader_thread != std::thread::id()) {
            return;
          }
          // The flush is the leader. It starts the drop on another thread
          // and waits until the drop is queued behind it.
          leader_thread = std::this_thread::get_id();
          auto* mu = static_cast<InstrumentedMutex*>(arg);
          mu->Unlock();
          if (old_iter_created.get_future().wait_for(std::chrono::minutes(5)) ==
              std::future_status::ready) {
            dropper = port::Thread(drop);
            wait_timed_out =
                drop_queued.get_future().wait_for(std::chrono::minutes(5)) !=
                std::future_status::ready;
          } else {
            wait_timed_out = true;
          }
          mu->Lock();
        });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
          if (leader_thread == std::thread::id() ||
              leader_thread == std::this_thread::get_id() ||
              drop_thread != std::thread::id()) {
            return;
          }
          drop_thread = std::this_thread::get_id();
          drop_queued.set_value();
        });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:SameColumnFamily", [&](void*) {
          if (armed.load()) {
            ++same_cf_batches;
          }
        });
    // The grouped drop wakes up here, after the leader applied it and
    // released the DB mutex, and before the drop raises the barrier.
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WakeUpAndDone", [&](void* arg) {
          if (drop_thread != std::this_thread::get_id() || scanned_in_gap) {
            return;
          }
          scanned_in_gap = true;
          auto* mu = static_cast<InstrumentedMutex*>(arg);
          mu->Unlock();
          port::Thread scanner([&]() { gap_view = ReadAll(old_iter.get()); });
          scanner.join();
          mu->Lock();
        });

    // The flush starts on a memtable that holds only "y", so the memtable
    // write of `open_and_write` goes to the next memtable, which stays active.
    Options options;
    open_and_write(&options, [&]() {
      ASSERT_OK(Put("y", "vy"));
      armed.store(true);
      FlushOptions flush_options;
      flush_options.wait = false;
      ASSERT_OK(db_->Flush(flush_options));
    });
    old_iter.reset(db_->NewIterator(ReadOptions()));
    old_iter_created.set_value();
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    if (dropper.joinable()) {
      dropper.join();
    }
    SyncPoint::GetInstance()->ClearCallBack(
        "VersionSet::LogAndApply:WakeUpAndNotDone");
    SyncPoint::GetInstance()->ClearCallBack(
        "VersionSet::LogAndApply:BeforeWriterWaiting");
    SyncPoint::GetInstance()->ClearCallBack(
        "VersionSet::ProcessManifestWrites:SameColumnFamily");
    SyncPoint::GetInstance()->ClearCallBack(
        "VersionSet::LogAndApply:WakeUpAndDone");
    ASSERT_FALSE(wait_timed_out);
    ASSERT_TRUE(scanned_in_gap);
    ASSERT_EQ(1, same_cf_batches);
    ASSERT_EQ(std::vector<int>({0, 2}), LiveFileLevels());
    const std::vector<std::string> old_view = {"0", "a", "y", "z"};
    ASSERT_EQ(old_view, gap_view);
    ASSERT_EQ(1, attempted_insert_ranges_.size());
    ASSERT_EQ(0, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));

    // After the drop, the barrier refuses the next try too.
    attempted_insert_ranges_.clear();
    const Snapshot* snapshot = db_->GetSnapshot();
    Defer release_snapshot([&]() { db_->ReleaseSnapshot(snapshot); });
    AssertOldIteratorCannotConvert(old_iter.get(), snapshot, old_view,
                                   {"0", "a", "b", "c", "y", "z"}, options);
  }
};

INSTANTIATE_TEST_CASE_P(FileDropReadPathRangeTombstoneTest,
                        FileDropReadPathRangeTombstoneTest, ::testing::Bool());

// The iterator is created before the drop and first positioned after it. An
// iterator reads the range tombstones of the active memtable when it is first
// positioned, so a later read sees a range tombstone that it inserts.
TEST_P(FileDropReadPathRangeTombstoneTest, OldIteratorCannotConvertAfterDrop) {
  Options options;
  OpenAndWrite(&options);
  std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));
  DropL1File();
  ASSERT_EQ(std::vector<int>({2}), LiveFileLevels());
  const Snapshot* snapshot = db_->GetSnapshot();
  Defer release_snapshot([&]() { db_->ReleaseSnapshot(snapshot); });
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    ASSERT_EQ(std::vector<std::string>({"0", "a", "b", "c", "z"}),
              ReadAll(iter.get()));
  }
  AssertOldIteratorCannotConvert(old_iter.get(), snapshot, {"0", "a", "z"},
                                 {"0", "a", "b", "c", "z"}, options);
}

// The MANIFEST write of DeleteFilesInRanges() is grouped behind a flush (see
// CheckDropGroupedBehindFlush()).
TEST_P(FileDropReadPathRangeTombstoneTest, DropGroupedBehindFlush) {
  CheckDropGroupedBehindFlush(
      [&](Options* options, const std::function<void()>& before) {
        OpenAndWrite(options, before);
      },
      [&]() { DropL1File(); });
}

// The drop raises the barrier of the memtable that is active when the drop
// finishes. Here a flush switches the memtable while the drop writes the
// MANIFEST without the DB mutex. Then a write goes to the new memtable, and
// an iterator is created with the new memtable and the Version from before
// the drop. After the drop, the iterator tries to convert the run "b", "c"
// into the new memtable, and the barrier of that memtable refuses it.
TEST_P(FileDropReadPathRangeTombstoneTest, MemtableSwitchDuringDrop) {
  Options options;
  OpenAndWrite(&options);
  std::atomic<bool> armed{true};
  std::unique_ptr<Iterator> old_iter;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (!armed.exchange(false)) {
          return;
        }
        port::Thread writer([&]() {
          FlushOptions flush_options;
          flush_options.wait = false;
          ASSERT_OK(db_->Flush(flush_options));
          ASSERT_OK(Put("1", "v1"));
          old_iter.reset(db_->NewIterator(ReadOptions()));
        });
        writer.join();
      });
  DropL1File();
  SyncPoint::GetInstance()->ClearCallBack(
      "VersionSet::LogAndApply:WriteManifest");
  ASSERT_FALSE(armed.load());
  ASSERT_NE(nullptr, old_iter);
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(std::vector<int>({0, 2}), LiveFileLevels());
  const Snapshot* snapshot = db_->GetSnapshot();
  Defer release_snapshot([&]() { db_->ReleaseSnapshot(snapshot); });
  AssertOldIteratorCannotConvert(old_iter.get(), snapshot, {"0", "1", "a", "z"},
                                 {"0", "1", "a", "b", "c", "z"}, options);
}

// A column family that migrates from level compaction to FIFO compaction
// still has files below L0, and FIFO TTL compaction drops expired L0 files
// without looking at them. Here the L2 file puts "a", "b", "c" and "z", and
// the expired L0 file deletes "b" and "c", so the TTL drop makes "b" and "c"
// visible again, as DeleteFilesInRanges() does in the tests above.
TEST_P(FileDropReadPathRangeTombstoneTest, MultiLevelFifoTtlDrop) {
  Options options;
  OpenFifoAndWrite(&options);
  std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));
  ExpireAndDropFifoFile();
  ASSERT_EQ(std::vector<int>({2}), LiveFileLevels());
  const Snapshot* snapshot = db_->GetSnapshot();
  Defer release_snapshot([&]() { db_->ReleaseSnapshot(snapshot); });
  AssertOldIteratorCannotConvert(old_iter.get(), snapshot, {"0", "a", "z"},
                                 {"0", "a", "b", "c", "z"}, options);
}

// The MANIFEST write of the FIFO TTL drop of MultiLevelFifoTtlDrop is grouped
// behind a flush (see CheckDropGroupedBehindFlush()).
TEST_P(FileDropReadPathRangeTombstoneTest, FifoDropGroupedBehindFlush) {
  CheckDropGroupedBehindFlush(
      [&](Options* options, const std::function<void()>& before) {
        OpenFifoAndWrite(options, before);
      },
      [&]() { ExpireAndDropFifoFile(); });
}

// A FIFO drop takes the ingestion lock. Here the test holds the lock in write
// mode, as a conversion does while it inserts its range tombstone, and starts
// a drop of the oldest of two L0 files. The drop waits for the lock without
// the DB mutex, and it finishes after the lock is released. This runs for an
// automatic compaction and for a manual CompactRange().
TEST_F(DBIteratorBaseTest, FifoDropWaitsForConversion) {
  SyncPoint::GetInstance()->EnableProcessing();
  Defer disable_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  for (bool manual : {false, true}) {
    SCOPED_TRACE(manual ? "manual CompactRange()" : "automatic compaction");
    Options options = CurrentOptions();
    options.compaction_style = kCompactionStyleFIFO;
    options.max_open_files = -1;
    options.compaction_options_fifo.max_table_files_size = uint64_t{1} << 40;
    options.disable_auto_compactions = manual;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("b", "vb"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(2, files.size());
    // FIFO compaction drops the oldest file until the total size is at most
    // the limit, so a limit of the larger file size drops only the oldest.
    const uint64_t limit = std::max(files[0].size, files[1].size);
    const std::unordered_map<std::string, std::string> new_limit = {
        {"compaction_options_fifo",
         "{max_table_files_size=" + std::to_string(limit) + ";}"}};
    if (manual) {
      // With automatic compactions off, this schedules nothing.
      ASSERT_OK(db_->SetOptions(new_limit));
    }

    port::RWMutex& ingest_sst_lock =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            db_->DefaultColumnFamily())
            ->cfd()
            ->GetIngestSstLock();
    std::atomic<bool> waited{false};
    std::promise<void> waiting;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:WaitForIngestSstLock", [&](void*) {
          if (!waited.exchange(true)) {
            waiting.set_value();
          }
        });
    ingest_sst_lock.WriteLock();
    bool locked = true;
    port::Thread trigger;
    port::Thread mutex_checker;
    // Releases the lock also when an assertion below fails, so that the drop
    // and the DB close can finish, and then joins the helper threads.
    Defer unlock([&]() {
      if (locked) {
        ingest_sst_lock.WriteUnlock();
      }
      if (trigger.joinable()) {
        trigger.join();
      }
      if (mutex_checker.joinable()) {
        mutex_checker.join();
      }
    });
    // Another thread starts the drop, because a drop that waited with the
    // DB mutex held would block it. With automatic compactions on,
    // SetOptions() schedules the drop and then takes the DB mutex to write
    // the options file.
    trigger = port::Thread([&]() {
      if (manual) {
        ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr));
      } else {
        ASSERT_OK(db_->SetOptions(new_limit));
      }
    });
    // The waits are bounded, so that a drop that does not wait for the lock,
    // or that waits with the DB mutex held, fails the test instead of hanging
    // it.
    const bool drop_waits =
        waiting.get_future().wait_for(std::chrono::minutes(5)) ==
        std::future_status::ready;
    bool mutex_free = false;
    if (drop_waits) {
      // The drop waits without the DB mutex: another thread can take it.
      std::promise<void> mutex_taken;
      std::future<void> mutex_taken_future = mutex_taken.get_future();
      mutex_checker = port::Thread([&]() {
        dbfull()->TEST_LockMutex();
        dbfull()->TEST_UnlockMutex();
        mutex_taken.set_value();
      });
      mutex_free = mutex_taken_future.wait_for(std::chrono::minutes(5)) ==
                   std::future_status::ready;
      if (mutex_free) {
        // The drop has not dropped the file.
        EXPECT_EQ(2, NumTableFilesAtLevel(0));
      }
    }
    ingest_sst_lock.WriteUnlock();
    locked = false;
    trigger.join();
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::BackgroundCompaction:WaitForIngestSstLock");
    ASSERT_TRUE(drop_waits);
    ASSERT_TRUE(mutex_free);
    ASSERT_EQ(1, NumTableFilesAtLevel(0));
    ASSERT_EQ("NOT_FOUND", Get("a"));
    ASSERT_EQ("vb", Get("b"));
  }
}

// The in-place path of Iterator::Refresh() can still pair an old Version
// with an ingested sequence number. One IngestExternalFiles() call ingests
// into the column families "other" and default, and pauses after it has
// published sequence number S and installed the first column family. The
// "other" file overlaps an existing key, so it gets S. The default file
// overlaps nothing, so it gets sequence number 0. An iterator of the default
// column family refreshes in place during the pause: it keeps its tree,
// without the ingested file, and reads at S. A conversion at S would hide
// the ingested key "c". The memtable's version barrier refuses it, because
// the iterator's Version predates the ingestion.
TEST_P(ReadPathRangeTombstoneTest, RefreshDuringAtomicIngestionDoesNotConvert) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "x", "old"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put("0", "v0"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("d"));
  ASSERT_OK(Put("e", "ve"));
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

  const std::string other_file = dbname_ + "/other.sst";
  const std::string file = dbname_ + "/ingest.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(other_file));
    ASSERT_OK(writer.Put("x", "new"));
    ASSERT_OK(writer.Finish());
  }
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("c", "vc"));
    ASSERT_OK(writer.Finish());
  }
  {
    // The ingestion finishes when `ingestion` goes out of scope.
    PausedAtomicIngestion ingestion(db_.get(), handles_[1], other_file,
                                    db_->DefaultColumnFamily(), file);
    ASSERT_TRUE(ingestion.WaitForPause());
    // The ingestion holds the DB mutex here. The default column family still
    // has its old SuperVersion, so the refresh keeps the iterator tree and
    // reads the new sequence number without the mutex.
    ASSERT_OK(iter->Refresh());
  }

  // The refreshed iterator does not see "c" and finds the run "b", "d".
  attempted_insert_ranges_.clear();
  if (Forward()) {
    iter->Seek("a");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("e", iter->key().ToString());
  } else {
    iter->SeekForPrev("dd");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("0", iter->key().ToString());
  }
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_EQ(1, attempted_insert_ranges_.size());
  ASSERT_EQ("vc", Get("c"));
  ASSERT_OK(Flush());
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ("vc", Get("c"));
  ASSERT_EQ("new", Get(1, "x"));
}

// Tests of reads that replace a SuperVersion that misses a file ingestion
// (see DBImpl::SuperVersionMissesIngestion()). The bug that they cover affects
// every user, also without range tombstone conversion, and the tests do not
// depend on the scan direction, so they use a plain fixture.
class ReplacedSuperVersionTest : public DBIteratorBaseTest {
 protected:
  void SetUp() override { SyncPoint::GetInstance()->EnableProcessing(); }

  void TearDown() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
};

// A read that replaces its SuperVersion (see ReadDoesNotSeePartOfIngestion)
// must read its sequence number again after it references the new
// SuperVersion. In this test the memtable holds "k" = "v1". The read
// references its SuperVersion, and an ingestion of an unrelated key runs. The
// ingested file overlaps nothing, so it gets sequence number 0 and publishes
// no new sequence number. The read still replaces its SuperVersion, because
// the ingestion records its Version in this case too (see
// DBImpl::SuperVersionMissesIngestion()). The read reads sequence number S,
// the sequence number of "v1". Before the read references the new
// SuperVersion, "k" = "v2" is written at a sequence number above S and
// flushed. No snapshot needs "v1", so the flush keeps only "v2". A read at S
// with the new SuperVersion would find no version of "k".
TEST_F(ReplacedSuperVersionTest, ReplacedSuperVersionReadsNewSequence) {
  using Read = SingleCFRead;
  for (Read read :
       {Read::kIterator, Read::kMultiGet, Read::kRefresh, Read::kGet}) {
    SCOPED_TRACE("read " + std::to_string(static_cast<int>(read)));
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    // Get() replaces its SuperVersion only in a column family with a merge
    // operator (see DBImpl::GetImpl()). The test writes no merge operands.
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", "v1"));
    auto write_file = [&](const std::string& name, const std::string& key) {
      const std::string file = dbname_ + "/" + name;
      SstFileWriter writer(EnvOptions(), options);
      EXPECT_OK(writer.Open(file));
      EXPECT_OK(writer.Put(key, "v"));
      EXPECT_OK(writer.Finish());
      return file;
    };
    const std::string file = write_file("ingest.sst", "z");

    std::unique_ptr<Iterator> refreshed;
    if (read == Read::kRefresh) {
      refreshed.reset(db_->NewIterator(ReadOptions()));
      // An unrelated ingestion changes the SuperVersion, so Refresh() builds
      // a new iterator tree.
      ASSERT_OK(db_->IngestExternalFile({write_file("other.sst", "y")},
                                        IngestExternalFileOptions()));
    }

    // The ingestion and the write run on another thread, because MultiGet()
    // and Get() hold this thread's thread-local SuperVersion slot.
    const char* pause = PauseAfterRefSV(read);
    bool paused = false;
    SyncPoint::GetInstance()->SetCallBack(pause, [&](void*) {
      if (paused) {
        return;
      }
      paused = true;
      port::Thread ingester([&]() {
        ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
      });
      ingester.join();
    });
    bool replaced = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock", [&](void*) {
          if (replaced) {
            return;
          }
          replaced = true;
          port::Thread writer([&]() {
            ASSERT_OK(Put("k", "v2"));
            ASSERT_OK(Flush());
          });
          writer.join();
        });

    std::vector<std::string> seen;
    if (read == Read::kMultiGet) {
      PinnableSlice value;
      Status status;
      const Slice key("k");
      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), 1, &key, &value,
                    &status);
      ASSERT_OK(status);
      seen.push_back("k=" + value.ToString());
    } else if (read == Read::kGet) {
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), "k", &value));
      seen.push_back("k=" + value);
    } else {
      std::unique_ptr<Iterator> iter;
      if (read == Read::kIterator) {
        iter.reset(db_->NewIterator(ReadOptions()));
      } else {
        ASSERT_OK(refreshed->Refresh());
        iter = std::move(refreshed);
      }
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        seen.push_back(iter->key().ToString() + "=" + iter->value().ToString());
      }
      ASSERT_OK(iter->status());
    }
    SyncPoint::GetInstance()->ClearCallBack(pause);
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock");
    ASSERT_TRUE(paused);
    ASSERT_TRUE(replaced);

    std::vector<std::string> expected;
    if (read == Read::kMultiGet || read == Read::kGet) {
      expected = {"k=v2"};
    } else if (read == Read::kIterator) {
      expected = {"k=v2", "z=v"};
    } else {
      expected = {"k=v2", "y=v", "z=v"};
    }
    ASSERT_EQ(expected, seen);
  }
}

// The Get() form of the missed ingestion, with conversion off. A Get()
// references its SuperVersion before it reads the sequence number. If a file
// ingestion and a merge run in between, the Get() gets a sequence number that
// sees the merge but a SuperVersion without the ingested file. Without a fix,
// it applies the merge to the value from before the ingestion and returns
// "old,x", a value that the DB never held. Before the ingestion "k" was
// "old", and after it "new,x".
TEST_F(ReplacedSuperVersionTest, GetDoesNotApplyLaterMergeToReplacedValue) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "old"));
  ASSERT_OK(Flush());
  // The ingested file overlaps the flushed SST file, so the ingestion assigns
  // it a new sequence number.
  const std::string file = dbname_ + "/ingest.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("k", "new"));
    ASSERT_OK(writer.Finish());
  }
  // The ingestion and the merge run on another thread, because Get() holds
  // this thread's thread-local SuperVersion slot.
  const char* pause = PauseAfterRefSV(SingleCFRead::kGet);
  bool paused = false;
  SyncPoint::GetInstance()->SetCallBack(pause, [&](void*) {
    if (paused) {
      return;
    }
    paused = true;
    port::Thread writer([&]() {
      ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
      ASSERT_OK(db_->Merge(WriteOptions(), "k", "x"));
    });
    writer.join();
  });
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "k", &value));
  SyncPoint::GetInstance()->ClearCallBack(pause);
  ASSERT_TRUE(paused);
  ASSERT_EQ("new,x", value);
}

// A Get() in a column family without a merge operator keeps the SuperVersion
// that misses an ingestion (see DBImpl::GetImpl()). Such a Get() still returns
// a state that the DB held. In this test an SST file holds "k" = "old", and
// the Get() pauses after it references its SuperVersion. An ingestion of
// "k" = "new" runs in the pause. In the first case nothing else is written,
// so the Get() returns "old", the value from before the ingestion. In the
// second case "k" = "later" is written after the ingestion, so the Get()
// returns "later", the value after that write. The test also checks that the
// Get() does not replace its SuperVersion: skipping the check keeps its cost
// off column families without a merge operator.
TEST_F(ReplacedSuperVersionTest, GetWithoutMergeOperatorKeepsSuperVersion) {
  for (bool write_after_ingestion : {false, true}) {
    SCOPED_TRACE("write_after_ingestion " +
                 std::to_string(write_after_ingestion));
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", "old"));
    ASSERT_OK(Flush());
    // The ingested file overlaps the flushed SST file, so the ingestion
    // assigns it a new sequence number.
    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("k", "new"));
      ASSERT_OK(writer.Finish());
    }
    // The ingestion and the write run on another thread, because Get() holds
    // this thread's thread-local SuperVersion slot.
    const char* pause = PauseAfterRefSV(SingleCFRead::kGet);
    bool paused = false;
    SyncPoint::GetInstance()->SetCallBack(pause, [&](void*) {
      if (paused) {
        return;
      }
      paused = true;
      port::Thread writer([&]() {
        ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
        if (write_after_ingestion) {
          ASSERT_OK(Put("k", "later"));
        }
      });
      writer.join();
    });
    int replacements = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock",
        [&](void*) { ++replacements; });
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), "k", &value));
    SyncPoint::GetInstance()->ClearCallBack(pause);
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock");
    ASSERT_TRUE(paused);
    ASSERT_EQ(0, replacements);
    ASSERT_EQ(write_after_ingestion ? "later" : "old", value);
  }
}

// A read with a timestamp checks it against full_history_ts_low of its
// SuperVersion. A read that replaces its SuperVersion (see
// ReadDoesNotSeePartOfIngestion) checks the new SuperVersion too. In this
// test the read at timestamp 10 references its SuperVersion, which passes
// the check, and an unrelated ingestion runs. Before the read references the
// new SuperVersion, full_history_ts_low rises to 20 and a flush installs a
// SuperVersion with it. The read must fail as if it had started after that.
TEST_F(ReplacedSuperVersionTest, ReplacedSuperVersionChecksReadTimestamp) {
  using Read = SingleCFRead;
  for (Read read : {Read::kIterator, Read::kMultiGet, Read::kRefresh,
                    Read::kGet, Read::kMultiGetEntity}) {
    SCOPED_TRACE("read " + std::to_string(static_cast<int>(read)));
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    // Get() replaces its SuperVersion only in a column family with a merge
    // operator (see DBImpl::GetImpl()). The test writes no merge operands.
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    DestroyAndReopen(options);
    std::string ts_buf;
    ASSERT_OK(db_->Put(WriteOptions(), "k", EncodeU64Ts(1, &ts_buf), "v"));
    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("z", EncodeU64Ts(1, &ts_buf), "v"));
      ASSERT_OK(writer.Finish());
    }
    std::string read_ts_buf;
    const Slice read_ts = EncodeU64Ts(10, &read_ts_buf);
    ReadOptions ro;
    ro.timestamp = &read_ts;
    std::unique_ptr<Iterator> refreshed;
    if (read == Read::kRefresh) {
      refreshed.reset(db_->NewIterator(ro));
      // An unrelated write and flush change the SuperVersion, so Refresh()
      // builds a new iterator tree.
      ASSERT_OK(db_->Put(WriteOptions(), "y", EncodeU64Ts(1, &ts_buf), "v"));
      ASSERT_OK(Flush());
    }

    // The ingestion, the write and the flush run on another thread, because
    // MultiGet(), MultiGetEntity() and Get() hold this thread's thread-local
    // SuperVersion slot.
    const char* pause = PauseAfterRefSV(read);
    bool paused = false;
    SyncPoint::GetInstance()->SetCallBack(pause, [&](void*) {
      if (paused) {
        return;
      }
      paused = true;
      port::Thread ingester([&]() {
        ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
      });
      ingester.join();
    });
    bool replaced = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock", [&](void*) {
          if (replaced) {
            return;
          }
          replaced = true;
          port::Thread writer([&]() {
            std::string buf;
            ASSERT_OK(db_->IncreaseFullHistoryTsLow(
                db_->DefaultColumnFamily(), EncodeU64Ts(20, &buf).ToString()));
            ASSERT_OK(
                db_->Put(WriteOptions(), "k", EncodeU64Ts(30, &buf), "v2"));
            ASSERT_OK(Flush());
          });
          writer.join();
        });

    Status status;
    if (read == Read::kMultiGet) {
      PinnableSlice value;
      const Slice key("k");
      db_->MultiGet(ro, db_->DefaultColumnFamily(), 1, &key, &value, &status);
    } else if (read == Read::kMultiGetEntity) {
      PinnableWideColumns columns;
      const Slice key("k");
      db_->MultiGetEntity(ro, db_->DefaultColumnFamily(), 1, &key, &columns,
                          &status);
    } else if (read == Read::kGet) {
      std::string value;
      status = db_->Get(ro, "k", &value);
    } else if (read == Read::kRefresh) {
      status = refreshed->Refresh();
    } else {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      iter->SeekToFirst();
      status = iter->status();
    }
    SyncPoint::GetInstance()->ClearCallBack(pause);
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::ReplaceSuperVersionMissingIngestion:BeforeLock");
    ASSERT_TRUE(paused);
    ASSERT_TRUE(replaced);
    ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();
  }
}

// A read with a table_filter fails when conversion is on (see
// ReadOptions::table_filter). A read that replaces its SuperVersion (see
// ReadDoesNotSeePartOfIngestion) checks the new SuperVersion too. In this test
// conversion is off when the iterator references its SuperVersion. Before it
// reads the sequence number, SetOptions() turns conversion on and an unrelated
// ingestion runs, so the iterator replaces its SuperVersion with one that has
// conversion on. The iterator must fail as if it had started after that.
TEST_F(ReplacedSuperVersionTest, ReplacedSuperVersionChecksTableFilter) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 0;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "v"));
  const std::string file = dbname_ + "/ingest.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("z", "v"));
    ASSERT_OK(writer.Finish());
  }
  bool paused = false;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::NewIterator:1", [&](void*) {
    if (paused) {
      return;
    }
    paused = true;
    ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "2"}}));
    ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
  });
  std::function<bool(const TableProperties&)> filter =
      [](const TableProperties&) { return true; };
  ReadOptions ro;
  ro.table_filter = &filter;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  SyncPoint::GetInstance()->ClearCallBack("DBImpl::NewIterator:1");
  ASSERT_TRUE(paused);
  ASSERT_TRUE(iter->status().IsInvalidArgument()) << iter->status().ToString();
}

// One IngestExternalFiles() call installs files in two column families. Each
// column family's older iterator must refuse its conversion.
TEST_P(ReadPathRangeTombstoneTest, AtomicIngestionSurvivesOlderIterators) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  std::vector<std::string> files;
  for (int cf = 0; cf < 2; cf++) {
    files.push_back(dbname_ + "/ingest_c" + std::to_string(cf) + ".sst");
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(files.back()));
    ASSERT_OK(writer.Put("c", "vc"));
    ASSERT_OK(writer.Finish());
    for (const char* key : {"a", "b", "d", "e"}) {
      ASSERT_OK(Put(cf, key, std::string("v") + key));
    }
    ASSERT_OK(Flush(cf));
    ASSERT_OK(Delete(cf, "b"));
    ASSERT_OK(Delete(cf, "d"));
  }
  std::unique_ptr<Iterator> it0(db_->NewIterator(ReadOptions(), handles_[0]));
  std::unique_ptr<Iterator> it1(db_->NewIterator(ReadOptions(), handles_[1]));
  std::vector<IngestExternalFileArg> args(2);
  for (int cf = 0; cf < 2; cf++) {
    args[cf].column_family = handles_[cf];
    args[cf].external_files = {files[cf]};
  }
  ASSERT_OK(db_->IngestExternalFiles(args));

  attempted_insert_ranges_.clear();
  for (auto* it : {it0.get(), it1.get()}) {
    if (Forward()) {
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
      }
    } else {
      for (it->SeekToLast(); it->Valid(); it->Prev()) {
      }
    }
    ASSERT_OK(it->status());
  }
  it0.reset();
  it1.reset();
  EXPECT_EQ(attempted_insert_ranges_.size(), 2);
  EXPECT_EQ(Get(0, "c"), "vc");
  EXPECT_EQ(Get(1, "c"), "vc");
}

// An iterator created after an ingestion sees the ingested files, so the
// barrier must still let it convert once one more write follows the
// ingestion.
TEST_P(ReadPathRangeTombstoneTest, IteratorCreatedAfterIngestionConverts) {
  for (bool seqno_zero : {true, false}) {
    SCOPED_TRACE(seqno_zero ? "ingested with seqno zero"
                            : "ingested with a new seqno");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);

    // "x" alone overlaps no key, so it gets seqno zero. Adding "e" overlaps
    // the flushed "e", so the file gets a new seqno.
    const std::string file = dbname_ + "/ingest_x.sst";
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    if (!seqno_zero) {
      ASSERT_OK(writer.Put("e", "ve2"));
    }
    ASSERT_OK(writer.Put("x", "vx"));
    ASSERT_OK(writer.Finish());
    for (const char* key : {"a", "b", "c", "d", "e"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("c"));
    ASSERT_OK(Delete("d"));
    IngestExternalFileOptions ifo;
    ifo.allow_blocking_flush = false;
    ASSERT_OK(db_->IngestExternalFile({file}, ifo));
    // When the file gets a new seqno, a conversion needs a read seqno above it
    // (see MemTable::AddLogicallyRedundantRangeTombstone()), so one more write
    // follows the ingestion. It deletes a key that does not exist. An
    // ingestion with seqno zero assigns no new seqno, so the scan converts
    // with no extra write.
    if (!seqno_zero) {
      ASSERT_OK(Delete("z"));
    }

    {
      std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
      }
      ASSERT_OK(it->status());
    }
    EXPECT_EQ(TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED),
              1);
    VerifyIteration({"a", "e", "x"});
    EXPECT_EQ(Get("e"), seqno_zero ? "ve" : "ve2");
  }
}

TEST_P(ReadPathRangeTombstoneTest, IngestionReusesCacheWithoutConversion) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 0;
  options.range_tombstone_conversion_cache_invalidation_threshold = 1;
  DestroyAndReopen(options);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", "d"));

  const std::string file = dbname_ + "/ingest_c.sst";
  SstFileWriter writer(EnvOptions(), options);
  ASSERT_OK(writer.Open(file));
  ASSERT_OK(writer.Put("c", "vc"));
  ASSERT_OK(writer.Finish());

  std::atomic<int> builds{0};
  SyncPoint* sync_point = SyncPoint::GetInstance();
  sync_point->SetCallBack(kRangeTombstoneListBuildSyncPoint,
                          [&builds](void*) { ++builds; });
  Defer clear_callback([sync_point] {
    sync_point->ClearCallBack(kRangeTombstoneListBuildSyncPoint);
  });
  VerifyIteration({});
  ASSERT_EQ(builds.exchange(0), 1);

  IngestExternalFileOptions ifo;
  ifo.allow_global_seqno = false;
  ifo.allow_blocking_flush = false;
  Status s = db_->IngestExternalFile({file}, ifo);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_EQ(builds.load(), 0);
}

// A conversion that runs before an ingestion leaves a range tombstone in the
// memtable over the gap where the file lands. The ingestion must either fail
// or make the file visible, whatever the ingestion options.
TEST_P(ReadPathRangeTombstoneTest, IngestionAfterConversionIsNeverHidden) {
  enum class IngestMode {
    kNoGlobalSeqnoNoFlush,
    kNoGlobalSeqno,
    kGlobalSeqno,
    kDbGenerated
  };
  for (IngestMode mode :
       {IngestMode::kNoGlobalSeqnoNoFlush, IngestMode::kNoGlobalSeqno,
        IngestMode::kGlobalSeqno, IngestMode::kDbGenerated}) {
    SCOPED_TRACE("ingest mode " + std::to_string(static_cast<int>(mode)));
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.range_tombstone_conversion_cache_invalidation_threshold = 1;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);

    std::string file = dbname_ + "/ingest_c.sst";
    if (mode == IngestMode::kDbGenerated) {
      const std::string src_path = dbname_ + "_src";
      ASSERT_OK(DestroyDB(src_path, options));
      std::unique_ptr<DB> src;
      ASSERT_OK(DB::Open(options, src_path, &src));
      ASSERT_OK(src->Put(WriteOptions(), "c", "vc"));
      ASSERT_OK(src->Flush(FlushOptions()));
      std::vector<LiveFileMetaData> src_files;
      src->GetLiveFilesMetaData(&src_files);
      ASSERT_EQ(src_files.size(), 1);
      file = src_files[0].directory + "/" + src_files[0].relative_filename;
      ASSERT_OK(src->Close());
    } else {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("c", "vc"));
      ASSERT_OK(writer.Finish());
    }

    for (const char* key : {"a", "b", "d", "e"}) {
      ASSERT_OK(Put(key, std::string("v") + key));
    }
    ASSERT_OK(Flush());
    ASSERT_OK(Delete("b"));
    ASSERT_OK(Delete("d"));
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "k", "l"));
    ASSERT_EQ(Get("a"), "va");
    attempted_insert_ranges_.clear();
    VerifyIteration({"a", "e"});
    ASSERT_EQ(TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED),
              1);
    AssertRange(0, "b", "e");

    auto* cfh =
        static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily());
    auto* mem = cfh->cfd()->mem();
    auto covering_seq = [mem] {
      std::unique_ptr<FragmentedRangeTombstoneIterator> ranges(
          mem->NewRangeTombstoneIterator(ReadOptions(), kMaxSequenceNumber,
                                         false /* immutable_memtable */));
      return ranges->MaxCoveringTombstoneSeqnum("c");
    };
    ASSERT_EQ(covering_seq(), 0u);

    IngestExternalFileOptions ifo;
    ifo.allow_global_seqno = mode == IngestMode::kGlobalSeqno;
    ifo.allow_blocking_flush = mode != IngestMode::kNoGlobalSeqnoNoFlush;
    ifo.allow_db_generated_files = mode == IngestMode::kDbGenerated;
    Status s = db_->IngestExternalFile({file}, ifo);
    if (mode == IngestMode::kGlobalSeqno) {
      ASSERT_OK(s);
    } else {
      ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
    }

    if (mode == IngestMode::kNoGlobalSeqnoNoFlush) {
      ASSERT_EQ(cfh->cfd()->mem(), mem);
      ASSERT_GT(covering_seq(), 0u);

      std::atomic<int> builds{0};
      SyncPoint* sync_point = SyncPoint::GetInstance();
      sync_point->SetCallBack(kRangeTombstoneListBuildSyncPoint,
                              [&builds](void*) { ++builds; });
      Status retry = db_->IngestExternalFile({file}, ifo);
      sync_point->ClearCallBack(kRangeTombstoneListBuildSyncPoint);
      ASSERT_TRUE(retry.IsInvalidArgument()) << retry.ToString();
      ASSERT_EQ(builds.load(), 1);
    }

    const std::string expected_c = s.ok() ? "vc" : "NOT_FOUND";
    EXPECT_EQ(Get("c"), expected_c);
    VerifyIteration(s.ok() ? std::vector<std::string>{"a", "c", "e"}
                           : std::vector<std::string>{"a", "e"});
    ASSERT_OK(Flush());
    Reopen(options);
    EXPECT_EQ(Get("c"), expected_c);
  }
}

// SeekForPrev uses the reverse path: PrevInternal -> FindValueForCurrentKey.
// When a key has more versions than max_sequential_skip_in_iterations,
// FindValueForCurrentKey delegates to FindValueForCurrentKeyUsingSeek which
// re-seeks forward to the newest visible version. That function must preserve
// key pinning by passing the correct `copy` parameter to
// saved_key_.SetUserKey().
TEST_P(DBIteratorTest, SeekForPrevKeyPinnedWithManyVersions) {
  Options options = CurrentOptions();
  options.max_sequential_skip_in_iterations = 8;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // 20 versions > max_sequential_skip (8), forcing the reseek path.
  // No flush: keeps all versions alive in the memtable.
  for (int i = 0; i < 20; i++) {
    ASSERT_OK(Put("key1", "value" + std::to_string(i)));
  }

  ReadOptions ro;
  ro.pin_data = true;

  std::unique_ptr<Iterator> iter(NewIterator(ro));
  std::string prop_value;

  // Seek (forward) correctly reports key as pinned.
  iter->Seek("key1");
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
  ASSERT_EQ("1", prop_value);

  uint64_t reseeks_before =
      options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION);

  iter->SeekForPrev("key1");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("key1", iter->key().ToString());

  // Confirm FindValueForCurrentKeyUsingSeek was actually taken.
  uint64_t reseeks_after =
      options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION);
  ASSERT_GT(reseeks_after, reseeks_before);

  ASSERT_OK(iter->GetProperty("rocksdb.iterator.is-key-pinned", &prop_value));
  ASSERT_EQ("1", prop_value);
}

TEST_F(DBIteratorTest, BoundedReverseScanMultiFileNoWalkBack) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 1024;
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(8 * 1024 * 1024);
  table_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  // Create 20 non-overlapping SST files in L1 (keys k00_00 .. k19_19), with
  // one key per data block so boundary pruning is exact.
  for (int f = 0; f < 20; ++f) {
    for (int k = 0; k < 20; ++k) {
      char buf[16];
      snprintf(buf, sizeof(buf), "k%02d_%02d", f, k);
      ASSERT_OK(Put(buf, std::string(100, 'v')));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(1), 20);

  auto data_accesses = [&]() {
    return options.statistics->getTickerCount(BLOCK_CACHE_DATA_HIT) +
           options.statistics->getTickerCount(BLOCK_CACHE_DATA_MISS);
  };
  auto index_accesses = [&]() {
    return options.statistics->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
           options.statistics->getTickerCount(BLOCK_CACHE_INDEX_MISS);
  };

  // 1. Bounded reverse scan inside the last file ("k19_05" .. "k19_15"):
  //    exact 11 data block accesses (parent: 12) and 1 index access (without
  //    LevelIterator lower-bound stop: 20).
  std::string lower = "k19_05";
  Slice lower_slice(lower);
  ReadOptions ro;
  ro.iterate_lower_bound = &lower_slice;

  ASSERT_OK(options.statistics->Reset());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    int count = 0;
    for (iter->SeekForPrev("k19_15"); iter->Valid(); iter->Prev()) {
      ASSERT_GE(iter->key().ToString(), lower);
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, 11);
  }
  EXPECT_EQ(data_accesses(), 11U);
  EXPECT_EQ(index_accesses(), 1U);

  // 2. SeekForPrev strictly below iterate_lower_bound inside the last file:
  //    0 data block accesses (parent: 1) and 1 index access (without
  //    LevelIterator stop: 20).
  ASSERT_OK(options.statistics->Reset());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekForPrev("k19_04");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  EXPECT_EQ(data_accesses(), 0U);
  EXPECT_EQ(index_accesses(), 1U);

  // 3. SeekToLast + Prev down to the first key of the last file ("k19_00"):
  //    exact 20 data block accesses (parent: 21) and 1 index access (parent: 2,
  //    without LevelIterator stop: 20).
  std::string last_file_first = "k19_00";
  Slice last_file_first_slice(last_file_first);
  ro.iterate_lower_bound = &last_file_first_slice;
  ASSERT_OK(options.statistics->Reset());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    int count = 0;
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      ASSERT_GE(iter->key().ToString(), last_file_first);
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, 20);
  }
  EXPECT_EQ(data_accesses(), 20U);
  EXPECT_EQ(index_accesses(), 1U);

  // 4. SeekForPrev("k18_10") with lower="k19_05" -> LevelIterator::SeekForPrev
  //    early-returns without opening any file (0 index accesses vs 1 without
  //    the LevelIterator::SeekForPrev lower-bound check).
  ro.iterate_lower_bound = &lower_slice;
  ASSERT_OK(options.statistics->Reset());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekForPrev("k18_10");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  EXPECT_EQ(index_accesses(), 0U);

  // 5. SeekToLast() with lower="k99" -> LevelIterator::SeekToLast early-returns
  //    without opening any file (0 index accesses vs 1 without the
  //    LevelIterator::SeekToLast lower-bound check).
  std::string above_all = "k99";
  Slice above_all_slice(above_all);
  ro.iterate_lower_bound = &above_all_slice;
  ASSERT_OK(options.statistics->Reset());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekToLast();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  EXPECT_EQ(index_accesses(), 0U);

  // 6. BlockBasedTableIterator::SeekToLast() lower-bound check: two L0 files
  //    ("a0".."a9" and "c0".."c9"), lower="b0" (strictly greater than the
  //    shortened successor "b" of "a9"). SeekToLast() + Prev() must read only
  //    the 10 data blocks of "c0".."c9" and skip "a0".."a9" (10 data accesses
  //    vs 11 without the SeekToLast lower-bound check).
  {
    Options l0_opts = CurrentOptions();
    l0_opts.disable_auto_compactions = true;
    l0_opts.statistics = CreateDBStatistics();
    BlockBasedTableOptions l0_topts;
    l0_topts.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    l0_topts.block_cache = NewLRUCache(8 * 1024 * 1024);
    l0_topts.cache_index_and_filter_blocks = true;
    l0_opts.table_factory.reset(NewBlockBasedTableFactory(l0_topts));
    DestroyAndReopen(l0_opts);

    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(Put("a" + std::to_string(i), "va"));
    }
    ASSERT_OK(Flush());
    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(Put("c" + std::to_string(i), "vc"));
    }
    ASSERT_OK(Flush());
    ASSERT_EQ(NumTableFilesAtLevel(0), 2);

    std::string l0_lower = "b0";
    Slice l0_lower_slice(l0_lower);
    ReadOptions l0_ro;
    l0_ro.iterate_lower_bound = &l0_lower_slice;
    ASSERT_OK(l0_opts.statistics->Reset());
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(l0_ro));
      int count = 0;
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        ASSERT_GE(iter->key().ToString(), l0_lower);
        ++count;
      }
      ASSERT_OK(iter->status());
      ASSERT_EQ(count, 10);
    }
    EXPECT_EQ(l0_opts.statistics->getTickerCount(BLOCK_CACHE_DATA_HIT) +
                  l0_opts.statistics->getTickerCount(BLOCK_CACHE_DATA_MISS),
              10U);
  }
}

TEST_F(DBIteratorTest, BoundedScanFirstKeyPruning) {
  auto data_accesses = [](const std::shared_ptr<Statistics>& stats) {
    return stats->getTickerCount(BLOCK_CACHE_DATA_HIT) +
           stats->getTickerCount(BLOCK_CACHE_DATA_MISS);
  };

  // 1. Gap SeekForPrev with kNoShortening so index separators equal block
  //    last keys ("k00", "k10", "k20", "k30"). SeekForPrev("k15") lands on
  //    block ["k20"] whose first key > "k15": must skip loading ["k20"] and
  //    step directly to ["k10"] (then DBIter checks ["k00"] for older versions
  //    of "k10": 2 data block accesses instead of 3 on parent).
  {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    BlockBasedTableOptions table_options;
    table_options.index_type =
        BlockBasedTableOptions::kBinarySearchWithFirstKey;
    table_options.index_shortening =
        BlockBasedTableOptions::IndexShorteningMode::kNoShortening;
    table_options.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    table_options.block_cache = NewLRUCache(8 * 1024 * 1024);
    table_options.cache_index_and_filter_blocks = true;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    Reopen(options);

    ASSERT_OK(Put("k00", "v00"));
    ASSERT_OK(Put("k10", "v10"));
    ASSERT_OK(Put("k20", "v20"));
    ASSERT_OK(Put("k30", "v30"));
    ASSERT_OK(Flush());

    ASSERT_OK(options.statistics->Reset());
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->SeekForPrev("k15");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), "k10");
      ASSERT_OK(iter->status());
    }
    EXPECT_EQ(data_accesses(options.statistics), 2U);

    // 3. SstFileReader (allow_unprepared_value = false): bounded Seek("k15")
    //    with iterate_upper_bound="k20" lands on block ["k20"] whose first key
    //    >= upper_bound. Must skip loading ["k20"] (0 data accesses vs 1 on
    //    parent).
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    ASSERT_EQ(files.size(), 1U);
    SstFileReader sst_reader(options);
    ASSERT_OK(sst_reader.Open(files[0].directory + files[0].name));
    std::string upper = "k20";
    Slice upper_slice(upper);
    ReadOptions ro;
    ro.iterate_upper_bound = &upper_slice;
    ASSERT_OK(options.statistics->Reset());
    {
      std::unique_ptr<Iterator> iter(sst_reader.NewIterator(ro));
      iter->Seek("k15");
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
    EXPECT_EQ(data_accesses(options.statistics), 0U);

    // 4. InternalIterator with allow_unprepared_value = true: Seek("k20"@max)
    //    defers loading block ["k20"]; Prev() with lower="k20" must prune
    //    block ["k10"] without loading any data block (0 data accesses vs 1
    //    without the deferred-first-key Prev() lower-bound check).
    {
      std::string lower = "k20";
      Slice lower_slice(lower);
      ReadOptions iro;
      iro.iterate_lower_bound = &lower_slice;
      Arena arena;
      ASSERT_OK(options.statistics->Reset());
      ScopedArenaPtr<InternalIterator> iiter(dbfull()->NewInternalIterator(
          iro, &arena, kMaxSequenceNumber, db_->DefaultColumnFamily(),
          /*allow_unprepared_value=*/true));
      std::string seek_ikey =
          InternalKey("k20", kMaxSequenceNumber, kValueTypeForSeek)
              .Encode()
              .ToString();
      iiter->Seek(seek_ikey);
      ASSERT_TRUE(iiter->Valid());
      iiter->Prev();
      ASSERT_FALSE(iiter->Valid());
      ASSERT_OK(iiter->status());
      EXPECT_EQ(data_accesses(options.statistics), 0U);
    }

    // 5. Gap-skip strict '<' vs '<=' boundary on exact internal keys:
    //    SeekForPrev() to each existing internal key must land on that key
    //    (using '<=' would skip its own block).
    {
      Arena arena;
      ReadOptions iro;
      ScopedArenaPtr<InternalIterator> iiter(dbfull()->NewInternalIterator(
          iro, &arena, kMaxSequenceNumber, db_->DefaultColumnFamily(),
          /*allow_unprepared_value=*/false));
      std::vector<std::string> exact_ikeys;
      for (iiter->SeekToFirst(); iiter->Valid(); iiter->Next()) {
        exact_ikeys.push_back(iiter->key().ToString());
      }
      ASSERT_OK(iiter->status());
      ASSERT_EQ(exact_ikeys.size(), 4U);
      for (const std::string& ik : exact_ikeys) {
        iiter->SeekForPrev(ik);
        ASSERT_TRUE(iiter->Valid()) << ik;
        ASSERT_EQ(iiter->key().ToString(), ik);
        ASSERT_OK(iiter->status());
      }
    }
  }

  // 2. Default kShortenSeparators: bounded Seek("k25") with
  //    iterate_upper_bound="k20" lands on block ["k20"] with
  //    target > first_key >= upper_bound (non-deferred path). Must skip loading
  //    ["k20"] (0 data accesses instead of 1 on parent).
  {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    BlockBasedTableOptions table_options;
    table_options.index_type =
        BlockBasedTableOptions::kBinarySearchWithFirstKey;
    table_options.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    table_options.block_cache = NewLRUCache(8 * 1024 * 1024);
    table_options.cache_index_and_filter_blocks = true;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    DestroyAndReopen(options);

    ASSERT_OK(Put("k00", "v00"));
    ASSERT_OK(Put("k10", "v10"));
    ASSERT_OK(Put("k20", "v20"));
    ASSERT_OK(Put("k30", "v30"));
    ASSERT_OK(Flush());

    std::string upper = "k20";
    Slice upper_slice(upper);
    ReadOptions ro;
    ro.iterate_upper_bound = &upper_slice;
    ASSERT_OK(options.statistics->Reset());
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      iter->Seek("k25");
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
    EXPECT_EQ(data_accesses(options.statistics), 0U);
  }
}

TEST_F(DBIteratorTest, BoundedReverseScanBlockCacheTier) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 1024;
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(8 * 1024 * 1024);
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  // Build 4 non-overlapping L1 SSTs (k00_00..k03_09, 1 key per data block).
  for (int f = 0; f < 4; ++f) {
    for (int k = 0; k < 10; ++k) {
      char buf[16];
      snprintf(buf, sizeof(buf), "k%02d_%02d", f, k);
      ASSERT_OK(Put(buf, std::string(100, 'v')));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(1), 4);

  // Under kBlockCacheTier:
  // (a) Evict everything, then warm ONLY ["k03_02", "k03_05"] so "k03_01" is
  //     NOT cached. Intra-file lower bound "k03_02" must stop without reading
  //     uncached "k03_01", returning all 4 keys with Status::OK() (parent
  //     returns Status::Incomplete()).
  table_options.block_cache->EraseUnRefEntries();
  {
    std::string upper = "k03_06";
    Slice upper_slice(upper);
    ReadOptions warm_ro;
    warm_ro.iterate_upper_bound = &upper_slice;
    std::unique_ptr<Iterator> it(db_->NewIterator(warm_ro));
    for (it->Seek("k03_02"); it->Valid(); it->Next()) {
    }
    ASSERT_OK(it->status());
  }
  {
    std::string lower = "k03_02";
    Slice lower_slice(lower);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower_slice;
    ro.read_tier = ReadTier::kBlockCacheTier;
    std::unique_ptr<Iterator> it(db_->NewIterator(ro));
    int count = 0;
    for (it->SeekForPrev("k03_05"); it->Valid(); it->Prev()) {
      ASSERT_GE(it->key().ToString(), lower);
      ++count;
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(count, 4);
  }

  // (b) Now widen the warm-up to ["k02_00", "k03_05"] (file 1 stays uncached).
  //     Cross-file lower bound "k02_00" steps from file 3 into file 2, then
  //     stops at file 2's lower bound without opening uncached file 1,
  //     returning all 16 in-range keys with Status::OK().
  {
    std::string upper = "k03_06";
    Slice upper_slice(upper);
    ReadOptions warm_ro;
    warm_ro.iterate_upper_bound = &upper_slice;
    std::unique_ptr<Iterator> it(db_->NewIterator(warm_ro));
    for (it->Seek("k02_00"); it->Valid(); it->Next()) {
    }
    ASSERT_OK(it->status());
  }
  {
    std::string lower = "k02_00";
    Slice lower_slice(lower);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower_slice;
    ro.read_tier = ReadTier::kBlockCacheTier;
    std::unique_ptr<Iterator> it(db_->NewIterator(ro));
    int count = 0;
    for (it->SeekForPrev("k03_05"); it->Valid(); it->Prev()) {
      ASSERT_GE(it->key().ToString(), lower);
      ++count;
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(count, 16);
  }
}

TEST_F(DBIteratorTest, BoundedReverseScanRangeDeletions) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 1024;
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  // Base keys in L2: k00..k39.
  for (int i = 0; i < 40; ++i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "k%02d", i);
    ASSERT_OK(Put(buf, std::string(80, 'a')));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  ASSERT_GT(NumTableFilesAtLevel(2), 0);

  // Add three non-overlapping L1 SSTs whose largest keys are range tombstone
  // ends ("k08", "k25", "k33") sitting over L2 data so LevelIterator walks L1
  // files bounded by range tombstones:
  // 1) Completely below lower bound ("k02".."k08")
  // 2) Straddling lower bound ("k10".."k25") -- starts below "k20", covers
  //    k20..k24 inside the bounded reverse scan!
  // 3) Starting at/above lower bound ("k30".."k33")
  const std::vector<std::pair<std::string, std::string>> range_dels = {
      {"k02", "k08"}, {"k10", "k25"}, {"k30", "k33"}};
  for (const auto& rd : range_dels) {
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               rd.first, rd.second));
    ASSERT_OK(Flush());
    std::vector<LiveFileMetaData> live_files;
    db_->GetLiveFilesMetaData(&live_files);
    std::vector<std::string> l0_files;
    for (const LiveFileMetaData& f : live_files) {
      if (f.level == 0) {
        l0_files.push_back(f.name);
      }
    }
    ASSERT_EQ(l0_files.size(), 1U);
    ASSERT_OK(db_->CompactFiles(CompactionOptions(), l0_files, 1));
  }
  ASSERT_EQ(NumTableFilesAtLevel(1), 3);
  ASSERT_GT(NumTableFilesAtLevel(2), 0);
  // Add a newer point key in L0 inside the straddling tombstone ("k22").
  ASSERT_OK(Put("k22", "new_v22"));
  ASSERT_OK(Flush());

  // Collect full ground truth via unbounded forward scan.
  std::vector<std::pair<std::string, std::string>> all_kv;
  {
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      all_kv.emplace_back(it->key().ToString(), it->value().ToString());
    }
    ASSERT_OK(it->status());
  }

  const std::vector<std::string> lowers = {"k00", "k08", "k15", "k20", "k22",
                                           "k25", "k30", "k33", "k39", "k99"};
  const std::vector<std::string> targets = {"k05", "k19", "k22", "k24",
                                            "k31", "k39", "k99"};
  for (const std::string& lower : lowers) {
    Slice lower_slice(lower);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower_slice;

    std::vector<std::pair<std::string, std::string>> expected_rev;
    for (auto rit = all_kv.rbegin(); rit != all_kv.rend(); ++rit) {
      if (rit->first >= lower) {
        expected_rev.push_back(*rit);
      }
    }

    // SeekToLast + Prev
    std::vector<std::pair<std::string, std::string>> actual;
    {
      std::unique_ptr<Iterator> it(db_->NewIterator(ro));
      for (it->SeekToLast(); it->Valid(); it->Prev()) {
        actual.emplace_back(it->key().ToString(), it->value().ToString());
      }
      ASSERT_OK(it->status());
    }
    ASSERT_EQ(actual, expected_rev) << "SeekToLast lower=" << lower;

    // SeekForPrev from several targets (including inside deleted ranges)
    for (const std::string& target : targets) {
      std::vector<std::pair<std::string, std::string>> expected_sfp;
      for (const auto& kv : expected_rev) {
        if (kv.first <= target) {
          expected_sfp.push_back(kv);
        }
      }
      actual.clear();
      std::unique_ptr<Iterator> it(db_->NewIterator(ro));
      for (it->SeekForPrev(target); it->Valid(); it->Prev()) {
        actual.emplace_back(it->key().ToString(), it->value().ToString());
      }
      ASSERT_OK(it->status());
      ASSERT_EQ(actual, expected_sfp)
          << "SeekForPrev target=" << target << " lower=" << lower;
    }
  }
}

TEST_F(DBIteratorTest, BoundedReverseScanReverseComparator) {
  Options options = CurrentOptions();
  options.comparator = ReverseBytewiseComparator();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 1024;
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options.block_cache = NewLRUCache(8 * 1024 * 1024);
  table_options.cache_index_and_filter_blocks = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);

  // Create 8 L1 SSTs under ReverseBytewiseComparator (largest-in-reverse is
  // smallest bytewise, i.e., "k00_00" is in the last file).
  for (int f = 0; f < 8; ++f) {
    for (int k = 0; k < 15; ++k) {
      char buf[16];
      snprintf(buf, sizeof(buf), "k%02d_%02d", f, k);
      ASSERT_OK(Put(buf, std::string(100, 'r')));
    }
    ASSERT_OK(Flush());
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_GE(NumTableFilesAtLevel(1), 6);

  // Ground truth via unbounded forward scan (already in reverse-bytewise
  // order).
  std::vector<std::string> all_keys;
  {
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      all_keys.push_back(it->key().ToString());
    }
    ASSERT_OK(it->status());
  }

  const Comparator* cmp = ReverseBytewiseComparator();
  auto index_accesses = [&]() {
    return options.statistics->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
           options.statistics->getTickerCount(BLOCK_CACHE_INDEX_MISS);
  };

  // Bounded reverse scan in the last file (smallest bytewise keys "k00_02"..
  // "k00_10"): in reverse order, lower="k00_10" < "k00_02" (target).
  {
    std::string lower = "k00_10";
    Slice lower_slice(lower);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower_slice;
    ASSERT_OK(options.statistics->Reset());
    std::vector<std::string> actual;
    {
      std::unique_ptr<Iterator> it(db_->NewIterator(ro));
      for (it->SeekForPrev("k00_02"); it->Valid(); it->Prev()) {
        actual.push_back(it->key().ToString());
      }
      ASSERT_OK(it->status());
    }
    std::vector<std::string> expected;
    for (auto rit = all_keys.rbegin(); rit != all_keys.rend(); ++rit) {
      if (cmp->Compare(*rit, lower) >= 0 && cmp->Compare(*rit, "k00_02") <= 0) {
        expected.push_back(*rit);
      }
    }
    ASSERT_EQ(actual, expected);
    ASSERT_EQ(actual.size(), 9U);
    // Must not walk back through earlier L1 files.
    EXPECT_EQ(index_accesses(), 1U);
  }

  // Empty bounded reverse seek (target strictly below lower in reverse order):
  // e.g., lower="k00_05", SeekForPrev("k00_06") (since cmp("k00_06", "k00_05")
  // < 0). Must return empty with at most 1 index access.
  {
    std::string lower = "k00_05";
    Slice lower_slice(lower);
    ReadOptions ro;
    ro.iterate_lower_bound = &lower_slice;
    ASSERT_OK(options.statistics->Reset());
    {
      std::unique_ptr<Iterator> it(db_->NewIterator(ro));
      it->SeekForPrev("k00_06");
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
    }
    EXPECT_LE(index_accesses(), 1U);
  }
}

TEST_F(DBIteratorTest, BoundedReverseScanWithTimestamps) {
  for (BlockBasedTableOptions::IndexType index_type :
       {BlockBasedTableOptions::kBinarySearch,
        BlockBasedTableOptions::kBinarySearchWithFirstKey}) {
    Options options = CurrentOptions();
    options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    options.disable_auto_compactions = true;
    options.target_file_size_base = 1024;
    BlockBasedTableOptions table_options;
    table_options.index_type = index_type;
    table_options.flush_block_policy_factory =
        std::make_shared<FlushBlockEveryKeyPolicyFactory>();
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    DestroyAndReopen(options);

    auto encode_ts = [](uint64_t ts) {
      std::string s;
      PutFixed64(&s, ts);
      return s;
    };

    for (uint64_t ts : {10ULL, 20ULL, 30ULL}) {
      std::string ts_str = encode_ts(ts);
      for (int i = 0; i < 30; ++i) {
        char buf[16];
        snprintf(buf, sizeof(buf), "tk%02d", i);
        if (ts == 20 && i % 3 == 0) {
          ASSERT_OK(db_->Delete(WriteOptions(), db_->DefaultColumnFamily(), buf,
                                ts_str));
        } else {
          ASSERT_OK(
              db_->Put(WriteOptions(), db_->DefaultColumnFamily(), buf, ts_str,
                       "val_" + std::to_string(i) + "_" + std::to_string(ts)));
        }
      }
      ASSERT_OK(Flush());
    }
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

    for (uint64_t read_ts : {10ULL, 20ULL, 30ULL}) {
      std::string ts_str = encode_ts(read_ts);
      Slice ts_slice(ts_str);
      ReadOptions base_ro;
      base_ro.timestamp = &ts_slice;

      std::vector<std::pair<std::string, std::string>> all_kv;
      {
        std::unique_ptr<Iterator> it(db_->NewIterator(base_ro));
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          all_kv.emplace_back(it->key().ToString(), it->value().ToString());
        }
        ASSERT_OK(it->status());
      }

      std::string lower = "tk10";
      std::string upper = "tk24";
      Slice lower_slice(lower);
      Slice upper_slice(upper);
      ReadOptions ro = base_ro;
      ro.iterate_lower_bound = &lower_slice;
      ro.iterate_upper_bound = &upper_slice;

      std::vector<std::pair<std::string, std::string>> expected_rev;
      for (auto rit = all_kv.rbegin(); rit != all_kv.rend(); ++rit) {
        if (rit->first >= lower && rit->first < upper) {
          expected_rev.push_back(*rit);
        }
      }

      std::vector<std::pair<std::string, std::string>> actual;
      {
        std::unique_ptr<Iterator> it(db_->NewIterator(ro));
        for (it->SeekForPrev("tk23"); it->Valid(); it->Prev()) {
          actual.emplace_back(it->key().ToString(), it->value().ToString());
        }
        ASSERT_OK(it->status());
      }
      ASSERT_EQ(actual, expected_rev);

      // Bounded forward Seek beyond upper bound must be invalid.
      {
        std::unique_ptr<Iterator> it(db_->NewIterator(ro));
        it->Seek("tk25");
        ASSERT_FALSE(it->Valid());
        ASSERT_OK(it->status());
      }
    }
  }
}

TEST_F(DBIteratorTest, BoundedScanEmptyAndBoundaryMatrix) {
  for (BlockBasedTableOptions::IndexType index_type :
       {BlockBasedTableOptions::kBinarySearch,
        BlockBasedTableOptions::kBinarySearchWithFirstKey}) {
    for (BlockBasedTableOptions::IndexShorteningMode shortening :
         {BlockBasedTableOptions::IndexShorteningMode::kShortenSeparators,
          BlockBasedTableOptions::IndexShorteningMode::kNoShortening}) {
      Options options = CurrentOptions();
      options.disable_auto_compactions = true;
      options.target_file_size_base = 1024;
      BlockBasedTableOptions table_options;
      table_options.index_type = index_type;
      table_options.index_shortening = shortening;
      table_options.block_size = 256;
      options.table_factory.reset(NewBlockBasedTableFactory(table_options));
      DestroyAndReopen(options);

      // Build keys with gaps (000, 004, 008, ..., 196), multi-version updates,
      // point deletes, and a snapshot across L1 + L0.
      for (int i = 0; i < 50; ++i) {
        char buf[16];
        snprintf(buf, sizeof(buf), "k%03d", i * 4);
        ASSERT_OK(Put(buf, std::string(64, 'a')));
      }
      ASSERT_OK(Flush());
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
      const Snapshot* snap = db_->GetSnapshot();
      for (int i = 0; i < 50; i += 5) {
        char buf[16];
        snprintf(buf, sizeof(buf), "k%03d", i * 4);
        if (i % 10 == 0) {
          ASSERT_OK(Delete(buf));
        } else {
          ASSERT_OK(Put(buf, std::string(64, 'b')));
        }
      }
      ASSERT_OK(Flush());

      for (const Snapshot* s : {static_cast<const Snapshot*>(nullptr), snap}) {
        ReadOptions base_ro;
        base_ro.snapshot = s;
        std::vector<std::pair<std::string, std::string>> all_kv;
        {
          std::unique_ptr<Iterator> it(db_->NewIterator(base_ro));
          for (it->SeekToFirst(); it->Valid(); it->Next()) {
            all_kv.emplace_back(it->key().ToString(), it->value().ToString());
          }
          ASSERT_OK(it->status());
        }

        // Test ranges: empty before all, empty inside gap, single key,
        // multi-block, empty after all.
        const std::vector<std::pair<std::string, std::string>> ranges = {
            {"a000", "a999"}, {"k001", "k003"}, {"k040", "k041"},
            {"k041", "k043"}, {"k060", "k120"}, {"k196", "k200"},
            {"k197", "k250"},
        };
        for (const std::pair<std::string, std::string>& r : ranges) {
          Slice lower_slice(r.first);
          Slice upper_slice(r.second);
          ReadOptions ro = base_ro;
          ro.iterate_lower_bound = &lower_slice;
          ro.iterate_upper_bound = &upper_slice;

          std::vector<std::pair<std::string, std::string>> exp_fwd;
          for (const auto& kv : all_kv) {
            if (kv.first >= r.first && kv.first < r.second) {
              exp_fwd.push_back(kv);
            }
          }
          std::vector<std::pair<std::string, std::string>> exp_rev(
              exp_fwd.rbegin(), exp_fwd.rend());

          // SeekToLast + Prev
          std::vector<std::pair<std::string, std::string>> got;
          {
            std::unique_ptr<Iterator> it(db_->NewIterator(ro));
            for (it->SeekToLast(); it->Valid(); it->Prev()) {
              got.emplace_back(it->key().ToString(), it->value().ToString());
            }
            ASSERT_OK(it->status());
          }
          ASSERT_EQ(got, exp_rev);

          // SeekForPrev(upper) + Prev, and direction switch (Prev -> Next ->
          // Prev) when non-empty.
          got.clear();
          {
            std::unique_ptr<Iterator> it(db_->NewIterator(ro));
            it->SeekForPrev(r.second);
            while (it->Valid() && it->key().ToString() >= r.second) {
              it->Prev();
            }
            if (it->Valid()) {
              std::string top_k = it->key().ToString();
              it->Prev();
              if (it->Valid()) {
                it->Next();
                ASSERT_TRUE(it->Valid());
                ASSERT_EQ(it->key().ToString(), top_k);
              } else {
                it->SeekForPrev(top_k);
              }
            }
            for (; it->Valid(); it->Prev()) {
              got.emplace_back(it->key().ToString(), it->value().ToString());
            }
            ASSERT_OK(it->status());
          }
          ASSERT_EQ(got, exp_rev);

          // Forward Seek(lower) + Next
          got.clear();
          {
            std::unique_ptr<Iterator> it(db_->NewIterator(ro));
            for (it->Seek(r.first); it->Valid(); it->Next()) {
              got.emplace_back(it->key().ToString(), it->value().ToString());
            }
            ASSERT_OK(it->status());
          }
          ASSERT_EQ(got, exp_fwd);
        }
      }
      db_->ReleaseSnapshot(snap);
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
