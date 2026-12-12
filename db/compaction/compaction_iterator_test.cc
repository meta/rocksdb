//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/compaction/compaction_iterator.h"

#include <cstdlib>
#include <deque>
#include <initializer_list>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/blob/blob_fetcher.h"
#include "db/blob/blob_file_addition.h"
#include "db/blob/blob_file_builder.h"
#include "db/blob/blob_file_meta.h"
#include "db/blob/blob_index.h"
#include "db/blob/missing_blob_repair_iterator.h"
#include "db/dbformat.h"
#include "db/history_trimming_iterator.h"
#include "db/periodic_compaction_phaser.h"
#include "db/range_tombstone_fragmenter.h"
#include "db/wide/wide_column_serialization.h"
#include "env/mock_env.h"
#include "file/filename.h"
#include "options/cf_options.h"
#include "options/offpeak_time_info.h"
#include "port/port.h"
#include "rocksdb/advanced_iterator.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/file_system.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/options.h"
#include "test_util/entity_merge_test_util.h"
#include "test_util/merge_filter_test_util.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/vector_iterator.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {
namespace {
std::string ValueWithPreferredSeqno(std::string val,
                                    SequenceNumber preferred_seqno = 0) {
  std::string result = std::move(val);
  PutFixed64(&result, preferred_seqno);
  return result;
}

std::string BlobIndexForFile(uint64_t file_number) {
  std::string result;
  BlobIndex::EncodeBlob(&result, file_number, /*offset=*/100, /*size=*/200,
                        kNoCompression);
  return result;
}
}  // namespace

// Expects no merging attempts.
class NoMergingMergeOp : public MergeOperator {
 public:
  bool FullMergeV2(const MergeOperationInput& /*merge_in*/,
                   MergeOperationOutput* /*merge_out*/) const override {
    ADD_FAILURE();
    return false;
  }
  bool PartialMergeMulti(const Slice& /*key*/,
                         const std::deque<Slice>& /*operand_list*/,
                         std::string* /*new_value*/,
                         Logger* /*logger*/) const override {
    ADD_FAILURE();
    return false;
  }
  const char* Name() const override {
    return "CompactionIteratorTest NoMergingMergeOp";
  }
};

// Compaction filter that gets stuck when it sees a particular key,
// then gets unstuck when told to.
// Always returns Decision::kRemove.
class StallingFilter : public CompactionFilter {
 public:
  Decision FilterV2(int /*level*/, const Slice& key, ValueType /*type*/,
                    const Slice& /*existing_value*/, std::string* /*new_value*/,
                    std::string* /*skip_until*/) const override {
    int k = std::atoi(key.ToString().c_str());
    last_seen.store(k);
    while (k >= stall_at.load()) {
      std::this_thread::yield();
    }
    return Decision::kRemove;
  }

  const char* Name() const override {
    return "CompactionIteratorTest StallingFilter";
  }

  // Wait until the filter sees a key >= k and stalls at that key.
  // If `exact`, asserts that the seen key is equal to k.
  void WaitForStall(int k, bool exact = true) {
    stall_at.store(k);
    while (last_seen.load() < k) {
      std::this_thread::yield();
    }
    if (exact) {
      EXPECT_EQ(k, last_seen.load());
    }
  }

  // Filter will stall on key >= stall_at. Advance stall_at to unstall.
  mutable std::atomic<int> stall_at{0};
  // Last key the filter was called with.
  mutable std::atomic<int> last_seen{0};
};

// Compaction filter that filter out all keys.
class FilterAllKeysCompactionFilter : public CompactionFilter {
 public:
  Decision FilterV2(int /*level*/, const Slice& /*key*/, ValueType /*type*/,
                    const Slice& /*existing_value*/, std::string* /*new_value*/,
                    std::string* /*skip_until*/) const override {
    return Decision::kRemove;
  }

  const char* Name() const override { return "AllKeysCompactionFilter"; }
};

class LoggingForwardVectorIterator : public VectorIterator {
 public:
  struct Action {
    enum class Type {
      SEEK_TO_FIRST,
      SEEK,
      NEXT,
    };

    Type type;
    std::string arg;

    explicit Action(Type _type, std::string _arg = "")
        : type(_type), arg(std::move(_arg)) {}

    bool operator==(const Action& rhs) const {
      return std::tie(type, arg) == std::tie(rhs.type, rhs.arg);
    }
  };

  LoggingForwardVectorIterator(const std::vector<std::string>& keys,
                               const std::vector<std::string>& values)
      : VectorIterator(keys, values) {
    current_ = keys_.size();
  }

  void SeekToFirst() override {
    log.emplace_back(Action::Type::SEEK_TO_FIRST);
    VectorIterator::SeekToFirst();
  }
  void SeekToLast() override { assert(false); }

  void Seek(const Slice& target) override {
    log.emplace_back(Action::Type::SEEK, target.ToString());
    VectorIterator::Seek(target);
  }

  void SeekForPrev(const Slice& /*target*/) override { assert(false); }

  void Next() override {
    assert(Valid());
    log.emplace_back(Action::Type::NEXT);
    VectorIterator::Next();
  }
  void Prev() override { assert(false); }

  Slice key() const override {
    assert(Valid());
    return VectorIterator::key();
  }
  Slice value() const override {
    assert(Valid());
    return VectorIterator::value();
  }

  std::vector<Action> log;
};

class FakeCompaction : public CompactionIterator::CompactionProxy {
 public:
  int level() const override { return 0; }

  bool KeyNotExistsBeyondOutputLevel(
      const Slice& /*user_key*/,
      std::vector<size_t>* /*level_ptrs*/) const override {
    return is_bottommost_level || key_not_exists_beyond_output_level;
  }

  bool bottommost_level() const override { return is_bottommost_level; }

  int number_levels() const override { return 1; }

  Slice GetLargestUserKey() const override {
    return "\xff\xff\xff\xff\xff\xff\xff\xff\xff";
  }

  bool allow_ingest_behind() const override { return is_allow_ingest_behind; }

  bool allow_mmap_reads() const override { return false; }

  bool enable_blob_garbage_collection() const override { return false; }

  double blob_garbage_collection_age_cutoff() const override { return 0.0; }

  uint64_t blob_compaction_readahead_size() const override { return 0; }

  const Version* input_version() const override { return nullptr; }

  bool DoesInputReferenceBlobFiles() const override { return false; }

  const Compaction* real_compaction() const override { return nullptr; }

  bool SupportsPerKeyPlacement() const override {
    return supports_per_key_placement;
  }

  bool key_not_exists_beyond_output_level = false;

  bool is_bottommost_level = false;

  bool is_allow_ingest_behind = false;

  bool supports_per_key_placement = false;
};

// A simplified snapshot checker which assumes each snapshot has a global
// last visible sequence.
class TestSnapshotChecker : public SnapshotChecker {
 public:
  explicit TestSnapshotChecker(
      SequenceNumber last_committed_sequence,
      const std::unordered_map<SequenceNumber, SequenceNumber>& snapshots =
          {{}})
      : last_committed_sequence_(last_committed_sequence),
        snapshots_(snapshots) {}

  SnapshotCheckerResult CheckInSnapshot(
      SequenceNumber seq, SequenceNumber snapshot_seq) const override {
    if (snapshot_seq == kMaxSequenceNumber) {
      return seq <= last_committed_sequence_
                 ? SnapshotCheckerResult::kInSnapshot
                 : SnapshotCheckerResult::kNotInSnapshot;
    }
    assert(snapshots_.count(snapshot_seq) > 0);
    return seq <= snapshots_.at(snapshot_seq)
               ? SnapshotCheckerResult::kInSnapshot
               : SnapshotCheckerResult::kNotInSnapshot;
  }

 private:
  SequenceNumber last_committed_sequence_;
  // A map of valid snapshot to last visible sequence to the snapshot.
  std::unordered_map<SequenceNumber, SequenceNumber> snapshots_;
};

// Test param:
//   bool: whether to pass snapshot_checker to compaction iterator.
class CompactionIteratorTest : public testing::TestWithParam<bool> {
 public:
  CompactionIteratorTest()
      : cmp_(BytewiseComparator()), icmp_(cmp_), snapshots_({}) {}

  explicit CompactionIteratorTest(const Comparator* ucmp)
      : cmp_(ucmp), icmp_(cmp_), snapshots_({}) {}

  void InitIterators(
      const std::vector<std::string>& ks, const std::vector<std::string>& vs,
      const std::vector<std::string>& range_del_ks,
      const std::vector<std::string>& range_del_vs,
      SequenceNumber last_sequence,
      SequenceNumber last_committed_sequence = kMaxSequenceNumber,
      MergeOperator* merge_op = nullptr, CompactionFilter* filter = nullptr,
      bool bottommost_level = false,
      SequenceNumber earliest_write_conflict_snapshot = kMaxSequenceNumber,
      bool key_not_exists_beyond_output_level = false,
      const std::string* full_history_ts_low = nullptr) {
    std::unique_ptr<InternalIterator> unfragmented_range_del_iter(
        new VectorIterator(range_del_ks, range_del_vs, &icmp_));
    auto tombstone_list = std::make_shared<FragmentedRangeTombstoneList>(
        std::move(unfragmented_range_del_iter), icmp_);
    std::unique_ptr<FragmentedRangeTombstoneIterator> range_del_iter(
        new FragmentedRangeTombstoneIterator(tombstone_list, icmp_,
                                             kMaxSequenceNumber));
    range_del_agg_.reset(new CompactionRangeDelAggregator(&icmp_, snapshots_));
    range_del_agg_->AddTombstones(std::move(range_del_iter));

    std::unique_ptr<CompactionIterator::CompactionProxy> compaction;
    if (filter || bottommost_level || key_not_exists_beyond_output_level) {
      compaction_proxy_ = new FakeCompaction();
      compaction_proxy_->is_bottommost_level = bottommost_level;
      compaction_proxy_->is_allow_ingest_behind = AllowIngestBehind();
      compaction_proxy_->key_not_exists_beyond_output_level =
          key_not_exists_beyond_output_level;
      compaction_proxy_->supports_per_key_placement = SupportsPerKeyPlacement();
      compaction.reset(compaction_proxy_);
    }
    bool use_snapshot_checker = UseSnapshotChecker() || GetParam();
    if (use_snapshot_checker || last_committed_sequence < kMaxSequenceNumber) {
      snapshot_checker_.reset(
          new TestSnapshotChecker(last_committed_sequence, snapshot_map_));
    }
    CompactionFilter::MergeOrder merge_order =
        filter ? filter->GetMergeOrder()
               : CompactionFilter::MergeOrder::kFilterBeforeMerge;
    SequenceNumber latest_merge_snapshot =
        merge_order == CompactionFilter::MergeOrder::kMergeBeforeFilter &&
                !snapshots_.empty()
            ? snapshots_.back()
            : 0;
    merge_helper_.reset(new MergeHelper(
        Env::Default(), cmp_, merge_op, filter, merge_order, nullptr, false,
        latest_merge_snapshot, snapshot_checker_.get(), 0 /*level*/,
        nullptr /*statistics*/, &shutting_down_));

    if (c_iter_) {
      // Since iter_ is still used in ~CompactionIterator(), we call
      // ~CompactionIterator() first.
      c_iter_.reset();
    }
    repair_iter_.reset();
    iter_.reset(new LoggingForwardVectorIterator(ks, vs));
    iter_->SeekToFirst();
    InternalIterator* input = iter_.get();
    if (repair_enabled_) {
      repair_iter_ = std::make_unique<MissingBlobRepairIterator>(
          input, repair_storage_.get(), cmp_->timestamp_size(),
          repair_only_dropped_blob_files_);
      input = repair_iter_.get();
    }
    c_iter_.reset(new CompactionIterator(
        input, cmp_, merge_helper_.get(), last_sequence, &snapshots_,
        snapshots_.empty() ? kMaxSequenceNumber : snapshots_.at(0),
        earliest_write_conflict_snapshot, kMaxSequenceNumber,
        snapshot_checker_.get(), Env::Default(),
        false /* report_detailed_time */, range_del_agg_.get(),
        nullptr /* blob_file_builder */, true /*allow_data_in_errors*/,
        true /*enforce_single_del_contracts*/,
        /*manual_compaction_canceled=*/kManualCompactionCanceledFalse_,
        std::move(compaction), /*must_count_input_entries=*/false, filter,
        &shutting_down_, /*info_log=*/nullptr, full_history_ts_low));
    c_iter_->SetMissingBlobRepairIterator(repair_iter_.get());
  }

  // Repairs only references to `dropped_files`, which are recorded as dropped
  // in a Version that holds `healthy_files`.
  void EnableDroppedBlobRepair(const std::vector<uint64_t>& healthy_files,
                               std::vector<uint64_t> dropped_files) {
    EnableMissingBlobRepair(healthy_files);
    repair_storage_->SetDroppedBlobFiles(std::move(dropped_files));
    repair_only_dropped_blob_files_ = true;
  }

  void EnableMissingBlobRepair(const std::vector<uint64_t>& healthy_files) {
    repair_enabled_ = true;
    repair_storage_ = std::make_unique<VersionStorageInfo>(
        &icmp_, cmp_, 1, kCompactionStyleLevel, nullptr, false,
        EpochNumberRequirement::kMustPresent,
        Env::Default()->GetSystemClock().get(), 0, OffpeakTimeOption(""),
        PeriodicCompactionPhaseParams{});
    for (uint64_t file_number : healthy_files) {
      repair_storage_->AddBlobFile(BlobFileMetaData::Create(
          SharedBlobFileMetaData::Create(file_number, 1, 1000, "", ""), {}, 0,
          0));
    }
  }

  void AddSnapshot(SequenceNumber snapshot,
                   SequenceNumber last_visible_seq = kMaxSequenceNumber) {
    snapshots_.push_back(snapshot);
    snapshot_map_[snapshot] = last_visible_seq;
  }

  virtual bool UseSnapshotChecker() const { return false; }

  virtual bool AllowIngestBehind() const { return false; }

  virtual bool SupportsPerKeyPlacement() const { return false; }

  void RunTest(
      const std::vector<std::string>& input_keys,
      const std::vector<std::string>& input_values,
      const std::vector<std::string>& expected_keys,
      const std::vector<std::string>& expected_values,
      SequenceNumber last_committed_seq = kMaxSequenceNumber,
      MergeOperator* merge_operator = nullptr,
      CompactionFilter* compaction_filter = nullptr,
      bool bottommost_level = false,
      SequenceNumber earliest_write_conflict_snapshot = kMaxSequenceNumber,
      bool key_not_exists_beyond_output_level = false,
      const std::string* full_history_ts_low = nullptr) {
    InitIterators(input_keys, input_values, {}, {}, kMaxSequenceNumber,
                  last_committed_seq, merge_operator, compaction_filter,
                  bottommost_level, earliest_write_conflict_snapshot,
                  key_not_exists_beyond_output_level, full_history_ts_low);
    c_iter_->SeekToFirst();
    for (size_t i = 0; i < expected_keys.size(); i++) {
      std::string info = "i = " + std::to_string(i);
      ASSERT_TRUE(c_iter_->Valid())
          << info << " " << c_iter_->status().ToString();
      ASSERT_OK(c_iter_->status()) << info;
      ASSERT_EQ(expected_keys[i], c_iter_->key().ToString()) << info;
      ASSERT_EQ(expected_values[i], c_iter_->value().ToString()) << info;
      c_iter_->Next();
    }
    ASSERT_OK(c_iter_->status());
    ASSERT_FALSE(c_iter_->Valid());
  }

  void ClearSnapshots() {
    snapshots_.clear();
    snapshot_map_.clear();
  }

  const Comparator* cmp_;
  const InternalKeyComparator icmp_;
  std::vector<SequenceNumber> snapshots_;
  // A map of valid snapshot to last visible sequence to the snapshot.
  std::unordered_map<SequenceNumber, SequenceNumber> snapshot_map_;
  std::unique_ptr<MergeHelper> merge_helper_;
  std::unique_ptr<VersionStorageInfo> repair_storage_;
  std::unique_ptr<LoggingForwardVectorIterator> iter_;
  std::unique_ptr<MissingBlobRepairIterator> repair_iter_;
  std::unique_ptr<CompactionIterator> c_iter_;
  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg_;
  std::unique_ptr<SnapshotChecker> snapshot_checker_;
  std::atomic<bool> shutting_down_{false};
  const std::atomic<bool> kManualCompactionCanceledFalse_{false};
  FakeCompaction* compaction_proxy_ = nullptr;
  bool repair_enabled_ = false;
  bool repair_only_dropped_blob_files_ = false;
};

TEST_P(CompactionIteratorTest, MergeBeforeFilterFullOrder) {
  if (GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  RunTest({test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeMerge),
           test::KeyStr("a", 3, kTypeValue), test::KeyStr("b", 2, kTypeValue)},
          {"C", "B", "A", "next"},
          {test::KeyStr("a", 5, kTypeValue), test::KeyStr("b", 2, kTypeValue)},
          {"ABC", "next"}, kMaxSequenceNumber, &merge, &filter);
  ASSERT_EQ(
      (std::vector<std::string>{"full:a:ABC", "value:a:ABC", "value:b:next"}),
      trace.Events());
  ASSERT_EQ(MergeHelper::Outcome::kFull, merge_helper_->outcome());
  ASSERT_TRUE(merge_helper_->aggregate_eligible());
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterPartialAndDecline) {
  if (GetParam()) {
    return;
  }
  for (bool partial_success : {true, false}) {
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    merge.partial_success = partial_success;
    test::RecordingMergeFilter filter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
    filter.operand_decision = CompactionFilter::Decision::kChangeValue;
    filter.replacement = "replacement";
    const std::vector<std::string> inputs{test::KeyStr("a", 5, kTypeMerge),
                                          test::KeyStr("a", 4, kTypeMerge)};
    RunTest(inputs, {"B", "A"},
            partial_success ? std::vector<std::string>{inputs[0]} : inputs,
            partial_success
                ? std::vector<std::string>{"replacement"}
                : std::vector<std::string>{"replacement", "replacement"},
            kMaxSequenceNumber, &merge, &filter);
    ASSERT_EQ(partial_success ? MergeHelper::Outcome::kPartial
                              : MergeHelper::Outcome::kUncombined,
              merge_helper_->outcome());
    ASSERT_EQ(partial_success
                  ? (std::vector<std::string>{"partial:a:AB", "operand:a:AB"})
                  : (std::vector<std::string>{"partial:a:AB", "operand:a:B",
                                              "operand:a:A"}),
              trace.Events());
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterSingleOperand) {
  if (GetParam()) {
    return;
  }
  for (bool allow_single : {false, true}) {
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    merge.allow_single = allow_single;
    test::RecordingMergeFilter filter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
    RunTest({test::KeyStr("a", 5, kTypeMerge)}, {"A"},
            {test::KeyStr("a", 5, kTypeMerge)}, {"A"}, kMaxSequenceNumber,
            &merge, &filter);
    ASSERT_EQ(allow_single
                  ? (std::vector<std::string>{"partial:a:A", "operand:a:A"})
                  : (std::vector<std::string>{"operand:a:A"}),
              trace.Events());
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterFullRemovalCursor) {
  if (GetParam()) {
    return;
  }
  for (bool bottommost : {false, true}) {
    for (bool snapshot : {false, true}) {
      for (CompactionFilter::Decision decision :
           {CompactionFilter::Decision::kRemove,
            CompactionFilter::Decision::kPurge}) {
        ClearSnapshots();
        if (snapshot) {
          AddSnapshot(1);
        }
        test::MergeFilterTrace trace;
        test::RecordingMergeOperator merge(&trace);
        test::RecordingMergeFilter filter(
            CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
        filter.action_key = "a";
        filter.value_decision = decision;
        InitIterators(
            {test::KeyStr("a", 3, kTypeMerge), test::KeyStr("a", 2, kTypeValue),
             test::KeyStr("a", 1, kTypeValue),
             test::KeyStr("b", 4, kTypeValue)},
            {"M", "base", "old", "next"}, {}, {}, 4, kMaxSequenceNumber, &merge,
            &filter, bottommost);
        c_iter_->SeekToFirst();
        if (!bottommost || snapshot) {
          ASSERT_TRUE(c_iter_->Valid());
          ASSERT_EQ(kTypeDeletion, c_iter_->ikey().type);
          ASSERT_EQ(3, c_iter_->ikey().sequence);
          c_iter_->Next();
        }
        if (snapshot) {
          ASSERT_TRUE(c_iter_->Valid());
          ASSERT_EQ("old", c_iter_->value());
          ASSERT_EQ(kTypeValue, c_iter_->ikey().type);
          c_iter_->Next();
        }
        ASSERT_TRUE(c_iter_->Valid());
        ASSERT_EQ("b", c_iter_->ikey().user_key);
        ASSERT_EQ("next", c_iter_->value());
        c_iter_->Next();
        ASSERT_OK(c_iter_->status());
        ASSERT_FALSE(c_iter_->Valid());
        ASSERT_EQ(1, c_iter_->iter_stats().num_record_drop_user);
        ASSERT_EQ((std::vector<std::string>{"full:a:baseM", "value:a:baseM",
                                            "value:b:next"}),
                  trace.Events());
      }
    }
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterPartialRemovalPreservesBase) {
  if (GetParam()) {
    return;
  }
  AddSnapshot(2);
  for (bool partial_success : {true, false}) {
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    merge.partial_success = partial_success;
    test::RecordingMergeFilter filter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
    filter.operand_decision = CompactionFilter::Decision::kRemove;
    RunTest({test::KeyStr("a", 4, kTypeMerge), test::KeyStr("a", 3, kTypeMerge),
             test::KeyStr("a", 2, kTypeValue)},
            {"B", "A", "base"}, {test::KeyStr("a", 2, kTypeValue)}, {"base"},
            kMaxSequenceNumber, &merge, &filter);
    ASSERT_EQ(partial_success ? 1 : 2,
              c_iter_->iter_stats().num_record_drop_user);
    ASSERT_EQ(partial_success
                  ? (std::vector<std::string>{"partial:a:AB", "operand:a:AB",
                                              "value:a:base"})
                  : (std::vector<std::string>{"partial:a:AB", "operand:a:B",
                                              "operand:a:A", "value:a:base"}),
              trace.Events());
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterInvalidOperandDecision) {
  if (GetParam()) {
    return;
  }
  for (CompactionFilter::Decision decision :
       {CompactionFilter::Decision::kPurge,
        CompactionFilter::Decision::kChangeWideColumnEntity,
        CompactionFilter::Decision::kUndetermined,
        CompactionFilter::Decision::kChangeBlobIndex,
        CompactionFilter::Decision::kIOError}) {
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    test::RecordingMergeFilter filter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
    filter.operand_decision = decision;
    InitIterators({test::KeyStr("a", 5, kTypeMerge)}, {"A"}, {}, {}, 5,
                  kMaxSequenceNumber, &merge, &filter);
    c_iter_->SeekToFirst();
    ASSERT_TRUE(c_iter_->status().IsNotSupported());
    ASSERT_FALSE(c_iter_->Valid());
    ASSERT_EQ(0, c_iter_->iter_stats().num_record_drop_user);
    ASSERT_EQ((std::vector<std::string>{"operand:a:A"}), trace.Events());
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterSingleDeleteAndCancellation) {
  if (GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  RunTest({test::KeyStr("a", 5, kTypeSingleDeletion),
           test::KeyStr("a", 4, kTypeValue)},
          {"", "A"}, {}, {}, kMaxSequenceNumber, &merge, &filter);
  ASSERT_TRUE(trace.Events().empty());
  for (ValueType type : {kTypeMerge, kTypeDeletion}) {
    InitIterators(
        {test::KeyStr("a", 5, kTypeSingleDeletion), test::KeyStr("a", 4, type)},
        {"", "A"}, {}, {}, 5, kMaxSequenceNumber, &merge, &filter);
    c_iter_->SeekToFirst();
    if (type == kTypeDeletion) {
      ASSERT_TRUE(c_iter_->status().IsCorruption());
    } else {
      // Preserve the existing mismatch accounting; this is not valid history.
      ASSERT_OK(c_iter_->status());
      ASSERT_EQ(1, c_iter_->iter_stats().num_single_del_mismatch);
    }
    ASSERT_FALSE(c_iter_->Valid());
  }
  merge.partial_success = false;
  InitIterators(
      {test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeMerge)},
      {"B", "A"}, {}, {}, 5, kMaxSequenceNumber, &merge, &filter);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  shutting_down_.store(true);
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->status().IsShutdownInProgress());
  ASSERT_FALSE(c_iter_->Valid());
  // The whole uncombined batch is filtered before its first operand is output.
  ASSERT_EQ(
      (std::vector<std::string>{"partial:a:AB", "operand:a:B", "operand:a:A"}),
      trace.Events());
}

// A DB close can start while PrefilterUncombinedOutputs() filters an
// uncombined operand batch (the merge operator declines partial merges, and
// the compaction has no base value). The filter below sets the shutdown flag
// when it runs. The iterator must then stop with ShutdownInProgress and return
// no row from the batch. The test runs with one and with two operands in the
// batch.
TEST_P(CompactionIteratorTest, MergeBeforeFilterShutdownDuringPrefilter) {
  if (GetParam()) {
    return;
  }
  class ShutdownFilter : public test::RecordingMergeFilter {
   public:
    ShutdownFilter(test::MergeFilterTrace* trace,
                   std::atomic<bool>* shutting_down)
        : RecordingMergeFilter(MergeOrder::kMergeBeforeFilter, trace),
          shutting_down_(shutting_down) {}
    Decision FilterV4(
        int level, const Slice& key, ValueType type, const Slice* value,
        const WideColumns* columns, std::string* new_value,
        std::vector<std::pair<std::string, std::string>>* new_columns,
        std::string* skip_until,
        WideColumnBlobResolver* resolver) const override {
      shutting_down_->store(true);
      return RecordingMergeFilter::FilterV4(level, key, type, value, columns,
                                            new_value, new_columns, skip_until,
                                            resolver);
    }

   private:
    std::atomic<bool>* const shutting_down_;
  };
  for (int num_operands : {1, 2}) {
    SCOPED_TRACE("num_operands=" + std::to_string(num_operands));
    shutting_down_.store(false);
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    merge.partial_success = false;
    ShutdownFilter filter(&trace, &shutting_down_);
    std::vector<std::string> ks{test::KeyStr("a", 5, kTypeMerge)};
    std::vector<std::string> vs{"B"};
    if (num_operands == 2) {
      ks.emplace_back(test::KeyStr("a", 4, kTypeMerge));
      vs.emplace_back("A");
    }
    InitIterators(ks, vs, {}, {}, 5, kMaxSequenceNumber, &merge, &filter);
    c_iter_->SeekToFirst();
    EXPECT_FALSE(c_iter_->Valid());
    EXPECT_TRUE(c_iter_->status().IsShutdownInProgress())
        << c_iter_->status().ToString();
    c_iter_.reset();
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterStackedFilterRejected) {
  class StackedFilter : public test::RecordingMergeFilter {
   public:
    explicit StackedFilter(test::MergeFilterTrace* trace)
        : RecordingMergeFilter(MergeOrder::kMergeBeforeFilter, trace) {}
    bool IsStackedBlobDbInternalCompactionFilter() const override {
      return true;
    }
  };
  test::MergeFilterTrace trace;
  StackedFilter filter(&trace);
  test::RecordingMergeOperator merge(&trace);
  InitIterators({test::KeyStr("a", 5, kTypeMerge)}, {"A"}, {}, {}, 5,
                kMaxSequenceNumber, &merge, &filter);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->status().IsNotSupported());
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_TRUE(trace.Events().empty());
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterDeletionAndExhaustedHistory) {
  if (GetParam()) {
    return;
  }
  for (bool deletion_base : {false, true}) {
    for (bool remove : {false, true}) {
      test::MergeFilterTrace trace;
      test::RecordingMergeOperator merge(&trace);
      test::RecordingMergeFilter filter(
          CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
      filter.action_key = "a";
      filter.value_decision = remove ? CompactionFilter::Decision::kPurge
                                     : CompactionFilter::Decision::kKeep;
      std::vector<std::string> keys{test::KeyStr("a", 5, kTypeMerge)};
      std::vector<std::string> values{"A"};
      if (deletion_base) {
        keys.emplace_back(test::KeyStr("a", 4, kTypeDeletion));
        values.emplace_back("");
      }
      keys.emplace_back(test::KeyStr("b", 3, kTypeValue));
      values.emplace_back("next");
      InitIterators(keys, values, {}, {}, 5, kMaxSequenceNumber, &merge,
                    &filter,
                    /*bottommost_level=*/true);
      c_iter_->SeekToFirst();
      if (!remove) {
        ASSERT_TRUE(c_iter_->Valid());
        ASSERT_EQ("A", c_iter_->value());
        ASSERT_EQ(kTypeValue, c_iter_->ikey().type);
        ASSERT_EQ(0, c_iter_->ikey().sequence);
        c_iter_->Next();
      }
      ASSERT_TRUE(c_iter_->Valid());
      ASSERT_EQ("b", c_iter_->ikey().user_key);
      c_iter_->Next();
      ASSERT_OK(c_iter_->status());
      ASSERT_FALSE(c_iter_->Valid());
      ASSERT_EQ(remove ? 1 : 0, c_iter_->iter_stats().num_record_drop_user);
      ASSERT_EQ(
          (std::vector<std::string>{"full:a:A", "value:a:A", "value:b:next"}),
          trace.Events());
    }
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterSequenceZero) {
  if (GetParam()) {
    return;
  }
  for (bool full : {false, true}) {
    for (bool partial_success : {false, true}) {
      for (bool all_zero : {false, true}) {
        test::MergeFilterTrace trace;
        test::RecordingMergeOperator merge(&trace);
        merge.partial_success = partial_success;
        test::RecordingMergeFilter filter(
            CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
        std::vector<std::string> keys{
            test::KeyStr("a", all_zero ? 0 : 5, kTypeMerge),
            test::KeyStr("a", 0, kTypeMerge)};
        std::vector<std::string> values{"B", "A"};
        if (full) {
          keys.emplace_back(test::KeyStr("a", 0, kTypeValue));
          values.emplace_back("base");
        }
        InitIterators(keys, values, {}, {}, 5, kMaxSequenceNumber, &merge,
                      &filter);
        c_iter_->SeekToFirst();
        std::vector<std::string> output_keys;
        std::vector<std::string> output_values;
        while (c_iter_->Valid()) {
          output_keys.push_back(c_iter_->key().ToString());
          output_values.push_back(c_iter_->value().ToString());
          c_iter_->Next();
        }
        ASSERT_OK(c_iter_->status());
        ASSERT_FALSE(merge_helper_->aggregate_eligible());
        std::vector<std::string> expected{full ? "full:a:baseAB"
                                               : "partial:a:AB"};
        if (!full && !partial_success && !all_zero) {
          expected.emplace_back("operand:a:B");
        }
        ASSERT_EQ(expected, trace.Events());
        if (full) {
          ASSERT_EQ(1, output_keys.size());
          trace.Clear();
          RunTest(output_keys, output_values, output_keys, output_values,
                  kMaxSequenceNumber, &merge, &filter);
          ASSERT_EQ((std::vector<std::string>{"value:a:baseAB"}),
                    trace.Events());
        } else if (partial_success) {
          ASSERT_EQ(test::KeyStr("a", all_zero ? 0 : 5, kTypeMerge),
                    output_keys[0]);
        }
      }
    }
  }
}

// With kMergeBeforeFilter, operands that are not merged are filtered one by
// one. A kChangeValue decision on an entity operand outputs a plain operand
// with the plain operand type.
TEST_P(CompactionIteratorTest, MergeBeforeFilterEntityOperandToPlain) {
  if (GetParam()) {
    return;
  }
  class ToPlainFilter : public CompactionFilter {
   public:
    const char* Name() const override { return "ToPlainFilter"; }
    MergeOrder GetMergeOrder() const override {
      return MergeOrder::kMergeBeforeFilter;
    }
    Decision FilterV3(int /* level */, const Slice& /* key */,
                      ValueType value_type, const Slice* /* existing_value */,
                      const WideColumns* existing_columns,
                      std::string* new_value,
                      std::vector<std::pair<std::string, std::string>>*
                      /* new_columns */,
                      std::string* /* skip_until */) const override {
      if (value_type != ValueType::kMergeOperandEntity) {
        return Decision::kKeep;
      }
      *new_value = "plain:" + existing_columns->front().value().ToString();
      return Decision::kChangeValue;
    }
  };
  ToPlainFilter filter;
  // The picked operand is never used: without a base value or the bottom
  // level, the operands are only partially merged, and this operator keeps
  // them.
  test::PickOperandMergeOperator merge(-1);
  std::string entity;
  ASSERT_OK(WideColumnSerialization::Serialize({{"c", "x"}}, entity));
  RunTest({test::KeyStr("a", 5, kTypeMergeEntity),
           test::KeyStr("a", 4, kTypeMerge)},
          {entity, "p"},
          {test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeMerge)},
          {"plain:x", "p"}, kMaxSequenceNumber, &merge, &filter);
}

// A merge-before-filter compaction filter for entity operand tests. It records
// the value type of each operand it sees, and returns `decision` for entity
// operands and kKeep for everything else. kChangeValue sets a plain operand
// "plain", and kChangeWideColumnEntity sets the entity {c: y}.
class EntityOperandMergeBeforeFilter : public CompactionFilter {
 public:
  explicit EntityOperandMergeBeforeFilter(Decision decision)
      : decision_(decision) {}

  const char* Name() const override { return "EntityOperandMergeBeforeFilter"; }
  MergeOrder GetMergeOrder() const override {
    return MergeOrder::kMergeBeforeFilter;
  }
  Decision FilterV3(
      int /* level */, const Slice& /* key */, ValueType value_type,
      const Slice* /* existing_value */,
      const WideColumns* /* existing_columns */, std::string* new_value,
      std::vector<std::pair<std::string, std::string>>* new_columns,
      std::string* /* skip_until */) const override {
    seen_types_.push_back(value_type);
    if (value_type != ValueType::kMergeOperandEntity) {
      return Decision::kKeep;
    }
    if (decision_ == Decision::kChangeValue) {
      *new_value = "plain";
    } else if (decision_ == Decision::kChangeWideColumnEntity) {
      *new_columns = {{"c", "y"}};
    }
    return decision_;
  }

  const std::vector<ValueType>& seen_types() const { return seen_types_; }

 private:
  const Decision decision_;
  mutable std::vector<ValueType> seen_types_;
};

// With kMergeBeforeFilter, an entity replacement of an operand is not a valid
// merge operand, so it fails the compaction.
TEST_P(CompactionIteratorTest, MergeBeforeFilterEntityOperandToEntityFails) {
  if (GetParam()) {
    return;
  }
  EntityOperandMergeBeforeFilter filter(
      CompactionFilter::Decision::kChangeWideColumnEntity);
  // This operator keeps the operands in a partial merge, so the operand is
  // filtered alone.
  test::PickOperandMergeOperator merge(-1);
  std::string entity;
  ASSERT_OK(WideColumnSerialization::Serialize({{"c", "x"}}, entity));
  InitIterators({test::KeyStr("a", 5, kTypeMergeEntity)}, {entity}, {}, {},
                kMaxSequenceNumber, kMaxSequenceNumber, &merge, &filter);
  c_iter_->SeekToFirst();
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_TRUE(c_iter_->status().IsNotSupported())
      << c_iter_->status().ToString();
  ASSERT_EQ(
      std::vector<CompactionFilter::ValueType>{
          CompactionFilter::ValueType::kMergeOperandEntity},
      filter.seen_types());
}

// With kMergeBeforeFilter, a partial merge that gives an entity result is
// filtered as one entity operand. kKeep keeps the entity operand, and
// kChangeValue gives a plain operand with the plain operand type.
TEST_P(CompactionIteratorTest, MergeBeforeFilterEntityPartialResult) {
  if (GetParam()) {
    return;
  }
  test::ColumnUpsertMergeOperator merge;
  std::string entity;
  ASSERT_OK(WideColumnSerialization::Serialize({{"c", "x"}}, entity));
  // The partial merge of the plain operand "p" and the entity operand {c: x}.
  std::string partial_result;
  ASSERT_OK(WideColumnSerialization::Serialize({{"", "p"}, {"c", "x"}},
                                               partial_result));
  for (CompactionFilter::Decision decision :
       {CompactionFilter::Decision::kKeep,
        CompactionFilter::Decision::kChangeValue}) {
    SCOPED_TRACE(static_cast<int>(decision));
    EntityOperandMergeBeforeFilter filter(decision);
    const bool keep = decision == CompactionFilter::Decision::kKeep;
    RunTest({test::KeyStr("a", 5, kTypeMergeEntity),
             test::KeyStr("a", 4, kTypeMerge)},
            {entity, "p"},
            {test::KeyStr("a", 5, keep ? kTypeMergeEntity : kTypeMerge)},
            {keep ? partial_result : std::string("plain")}, kMaxSequenceNumber,
            &merge, &filter);
    ASSERT_EQ(MergeHelper::Outcome::kPartial, merge_helper_->outcome());
    ASSERT_EQ(
        std::vector<CompactionFilter::ValueType>{
            CompactionFilter::ValueType::kMergeOperandEntity},
        filter.seen_types());
  }
}

// At the bottommost level, entity operands that stay unmerged keep their
// sequence numbers, like plain operands, so two operands of one key never get
// the same internal key.
TEST_P(CompactionIteratorTest, EntityOperandsKeepSequenceAtBottom) {
  if (GetParam()) {
    return;
  }
  // This operator does not support entity operands, so the operands are kept
  // (kMustMerge) even at the bottom.
  auto merge = MergeOperators::CreateStringAppendOperator();
  std::string entity;
  ASSERT_OK(WideColumnSerialization::Serialize({{"c", "x"}}, entity));
  const std::vector<std::string> keys{test::KeyStr("a", 5, kTypeMergeEntity),
                                      test::KeyStr("a", 4, kTypeMerge)};
  const std::vector<std::string> values{entity, "p"};
  RunTest(keys, values, keys, values, kMaxSequenceNumber, merge.get(),
          nullptr /* compaction_filter */, true /* bottommost_level */);
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterProtectedAggregate) {
  if (GetParam()) {
    return;
  }
  AddSnapshot(6);
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  filter.operand_decision = CompactionFilter::Decision::kRemove;
  RunTest({test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeMerge)},
          {"B", "A"}, {test::KeyStr("a", 5, kTypeMerge)}, {"AB"},
          kMaxSequenceNumber, &merge, &filter);
  ASSERT_FALSE(merge_helper_->aggregate_eligible());
  ASSERT_EQ((std::vector<std::string>{"partial:a:AB"}), trace.Events());
  // A stored partial operand can become eligible in a later, explicit pass.
  ClearSnapshots();
  trace.Clear();
  RunTest({test::KeyStr("a", 5, kTypeMerge)}, {"AB"}, {}, {},
          kMaxSequenceNumber, &merge, &filter);
  ASSERT_EQ((std::vector<std::string>{"operand:a:AB"}), trace.Events());
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterRangeAndSkips) {
  if (GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  InitIterators(
      {test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 3, kTypeMerge),
       test::KeyStr("b", 2, kTypeValue)},
      {"new", "covered", "next"}, {test::KeyStr("a", 4, kTypeRangeDeletion)},
      {"b"}, 5, kMaxSequenceNumber, &merge, &filter);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ("new", c_iter_->value());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ("b", c_iter_->ikey().user_key);
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_EQ((std::vector<std::string>{"operand:a:new", "value:b:next"}),
            trace.Events());
  for (bool valid_skip : {false, true}) {
    trace.Clear();
    merge.partial_success = false;
    filter.action_key = "a";
    filter.operand_decision = CompactionFilter::Decision::kRemoveAndSkipUntil;
    filter.skip_target = valid_skip ? "b+" : "a";
    const std::vector<std::string> keys{
        test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeMerge),
        test::KeyStr("b", 3, kTypeValue), test::KeyStr("c", 2, kTypeValue)};
    RunTest(keys, {"B", "A", "skipped", "next"},
            valid_skip ? std::vector<std::string>{keys[3]} : keys,
            valid_skip ? std::vector<std::string>{"next"}
                       : std::vector<std::string>{"B", "A", "skipped", "next"},
            kMaxSequenceNumber, &merge, &filter);
    ASSERT_EQ(valid_skip ? (std::vector<std::string>{
                               "partial:a:AB", "operand:a:B", "value:c:next"})
                         : (std::vector<std::string>{
                               "partial:a:AB", "operand:a:B", "operand:a:A",
                               "value:b:skipped", "value:c:next"}),
              trace.Events());
    ASSERT_EQ(0, c_iter_->iter_stats().num_record_drop_user);
  }
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterSkipOnOlderOperandDropsBatch) {
  if (GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  merge.partial_success = false;
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  filter.action_value = "A";
  filter.operand_decision = CompactionFilter::Decision::kRemoveAndSkipUntil;
  filter.skip_target = "b";
  const std::vector<std::string> keys{test::KeyStr("a", 5, kTypeMerge),
                                      test::KeyStr("a", 4, kTypeMerge),
                                      test::KeyStr("c", 2, kTypeValue)};
  // The skip on the older operand also drops the newer kept operand.
  RunTest(keys, {"B", "A", "next"}, {keys[2]}, {"next"}, kMaxSequenceNumber,
          &merge, &filter);
  ASSERT_EQ((std::vector<std::string>{"partial:a:AB", "operand:a:B",
                                      "operand:a:A", "value:c:next"}),
            trace.Events());
  ASSERT_EQ(0, c_iter_->iter_stats().num_record_drop_user);
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterFullReplacementAndFailure) {
  if (GetParam()) {
    return;
  }
  for (CompactionFilter::Decision decision :
       {CompactionFilter::Decision::kChangeValue,
        CompactionFilter::Decision::kChangeWideColumnEntity}) {
    test::MergeFilterTrace trace;
    test::RecordingMergeOperator merge(&trace);
    test::RecordingMergeFilter filter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
    filter.value_decision = decision;
    filter.replacement = "changed";
    filter.replacement_columns = {{"extra", "payload"}, {"", "changed"}};
    std::string expected = "changed";
    ValueType type = kTypeValue;
    if (decision == CompactionFilter::Decision::kChangeWideColumnEntity) {
      type = kTypeWideColumnEntity;
      expected.clear();
      ASSERT_OK(WideColumnSerialization::Serialize(
          {{"", "changed"}, {"extra", "payload"}}, expected));
    }
    RunTest(
        {test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeValue)},
        {"B", "A"}, {test::KeyStr("a", 5, type)}, {expected},
        kMaxSequenceNumber, &merge, &filter);
    ASSERT_EQ((std::vector<std::string>{"full:a:AB", "value:a:AB"}),
              trace.Events());
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  merge.fail_full = true;
  merge.failure_scope = MergeOperator::OpFailureScope::kMustMerge;
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  filter.operand_decision = CompactionFilter::Decision::kChangeValue;
  filter.replacement = "changed";
  RunTest({test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeValue)},
          {"B", "A"},
          {test::KeyStr("a", 5, kTypeMerge), test::KeyStr("a", 4, kTypeValue)},
          {"changed", "A"}, kMaxSequenceNumber, &merge, &filter);
  ASSERT_EQ((std::vector<std::string>{"full:a:AB", "operand:a:B", "value:a:A"}),
            trace.Events());
}

TEST_P(CompactionIteratorTest, MergeBeforeFilterSnapshotCheckerRejected) {
  if (!GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  InitIterators({test::KeyStr("a", 5, kTypeMerge)}, {"A"}, {}, {}, 5,
                kMaxSequenceNumber, &merge, &filter);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->status().IsNotSupported());
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_TRUE(trace.Events().empty());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairPreservesHealthyScalar) {
  EnableMissingBlobRepair({20});
  const std::string healthy = BlobIndexForFile(20);
  const std::vector<std::string> expected_keys = {
      test::KeyStr("a", 5, kTypeDeletion),
      test::KeyStr("b", 4, kTypeBlobIndex)};
  const std::vector<std::string> expected_values = {"", healthy};
  RunTest(
      {test::KeyStr("a", 5, kTypeBlobIndex), test::KeyStr("a", 3, kTypeValue),
       test::KeyStr("b", 4, kTypeBlobIndex)},
      {BlobIndexForFile(10), "older", healthy}, expected_keys, expected_values);

  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values);
}

TEST_P(CompactionIteratorTest, MissingBlobRepairPreservesSnapshotHistory) {
  EnableMissingBlobRepair({});
  AddSnapshot(4);
  RunTest(
      {test::KeyStr("a", 5, kTypeBlobIndex), test::KeyStr("a", 3, kTypeValue)},
      {BlobIndexForFile(10), "older"},
      {test::KeyStr("a", 5, kTypeDeletion), test::KeyStr("a", 3, kTypeValue)},
      {"", "older"});
}

TEST_P(CompactionIteratorTest, MissingBlobRepairNormalizesMergeBase) {
  EnableMissingBlobRepair({});
  const std::shared_ptr<MergeOperator> merge_operator =
      MergeOperators::CreateStringAppendOperator();
  RunTest(
      {test::KeyStr("a", 6, kTypeMerge), test::KeyStr("a", 5, kTypeMerge),
       test::KeyStr("a", 4, kTypeBlobIndex), test::KeyStr("a", 2, kTypeValue)},
      {"new", "middle", BlobIndexForFile(10), "older"},
      {test::KeyStr("a", 6, kTypeValue)}, {"middle,new"}, kMaxSequenceNumber,
      merge_operator.get());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairMergesSurvivingWideColumns) {
  EnableMissingBlobRepair({});
  BlobIndex missing;
  ASSERT_OK(missing.DecodeFrom(BlobIndexForFile(10)));
  std::string entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", "base"}, {"a", ""}, {"b", "retained"}}, {{1, missing}},
      entity));
  std::string merged;
  ASSERT_OK(WideColumnSerialization::Serialize(
      WideColumns{{"", "base,new"}, {"b", "retained"}}, merged));
  const std::shared_ptr<MergeOperator> merge_operator =
      MergeOperators::CreateStringAppendOperator();
  RunTest({test::KeyStr("a", 6, kTypeMerge),
           test::KeyStr("a", 5, kTypeWideColumnEntity),
           test::KeyStr("b", 4, kTypeValue)},
          {"new", entity, "other"},
          {test::KeyStr("a", 6, kTypeWideColumnEntity),
           test::KeyStr("b", 4, kTypeValue)},
          {merged, "other"}, kMaxSequenceNumber, merge_operator.get());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairRunsBeforeValueFilters) {
  EnableMissingBlobRepair({20});
  FilterAllKeysCompactionFilter filter;
  InitIterators({test::KeyStr("a", 5, kTypeBlobIndex),
                 test::KeyStr("b", 4, kTypeBlobIndex)},
                {BlobIndexForFile(10), BlobIndexForFile(20)}, {}, {}, 5,
                kMaxSequenceNumber, nullptr, &filter);
  c_iter_->SeekToFirst();
  ASSERT_OK(c_iter_->status());
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(c_iter_->key(), test::KeyStr("a", 5, kTypeDeletion));
  c_iter_->Next();
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_EQ(c_iter_->status().code(), Status::Code::kNotSupported);
}

TEST_P(CompactionIteratorTest, MissingBlobRepairSingleDeleteRemainsValid) {
  EnableMissingBlobRepair({});
  const std::vector<std::string> expected_keys = {
      test::KeyStr("a", 5, kTypeDeletion)};
  const std::vector<std::string> expected_values = {""};
  RunTest(
      {test::KeyStr("a", 5, kTypeSingleDeletion),
       test::KeyStr("a", 3, kTypeBlobIndex), test::KeyStr("a", 1, kTypeValue)},
      {"", BlobIndexForFile(10), "older"}, expected_keys, expected_values);
  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values);
}

TEST_P(CompactionIteratorTest, MissingBlobRepairSingleDeleteSnapshotStripes) {
  EnableMissingBlobRepair({});
  AddSnapshot(2);
  AddSnapshot(4);
  const std::vector<std::string> expected_keys = {
      test::KeyStr("a", 5, kTypeDeletion), test::KeyStr("a", 3, kTypeDeletion),
      test::KeyStr("a", 1, kTypeValue)};
  const std::vector<std::string> expected_values = {"", "", "older"};
  RunTest(
      {test::KeyStr("a", 5, kTypeSingleDeletion),
       test::KeyStr("a", 3, kTypeBlobIndex), test::KeyStr("a", 1, kTypeValue)},
      {"", BlobIndexForFile(10), "older"}, expected_keys, expected_values);
  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values);
}

TEST_P(CompactionIteratorTest, MissingBlobRepairSingleDeleteAtBottommost) {
  EnableMissingBlobRepair({});
  RunTest(
      {test::KeyStr("a", 5, kTypeSingleDeletion),
       test::KeyStr("a", 3, kTypeBlobIndex), test::KeyStr("b", 2, kTypeValue)},
      {"", BlobIndexForFile(10), "healthy"}, {test::KeyStr("b", 0, kTypeValue)},
      {"healthy"}, kMaxSequenceNumber, nullptr, nullptr, true);
}

TEST_P(CompactionIteratorTest, MissingBlobRepairKeepsSingleDeleteEnforcement) {
  EnableMissingBlobRepair({});
  InitIterators({test::KeyStr("a", 5, kTypeSingleDeletion),
                 test::KeyStr("a", 3, kTypeDeletion)},
                {"", ""}, {}, {}, 5);
  c_iter_->SeekToFirst();
  ASSERT_EQ(c_iter_->status().code(), Status::Code::kCorruption);
  ASSERT_FALSE(c_iter_->Valid());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairPreservesSurvivingWideColumns) {
  EnableMissingBlobRepair({20});
  BlobIndex missing;
  BlobIndex healthy;
  ASSERT_OK(missing.DecodeFrom(BlobIndexForFile(10)));
  ASSERT_OK(healthy.DecodeFrom(BlobIndexForFile(20)));
  std::string entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", ""}, {"b", ""}, {"c", "inline"}},
      {{0, missing}, {1, healthy}}, entity));
  std::string repaired;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"b", ""}, {"c", "inline"}}, {{0, healthy}}, repaired));
  RunTest({test::KeyStr("a", 5, kTypeWideColumnEntity)}, {entity},
          {test::KeyStr("a", 5, kTypeWideColumnEntity)}, {repaired});
}

TEST_P(CompactionIteratorTest, MissingBlobRepairDeletesAllLostWideColumns) {
  EnableMissingBlobRepair({});
  BlobIndex missing;
  ASSERT_OK(missing.DecodeFrom(BlobIndexForFile(10)));
  std::string entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(WideColumns{{"a", ""}},
                                                 {{0, missing}}, entity));
  RunTest({test::KeyStr("a", 5, kTypeWideColumnEntity),
           test::KeyStr("a", 3, kTypeValue)},
          {entity, "older"}, {test::KeyStr("a", 5, kTypeDeletion)}, {""});
}

TEST_P(CompactionIteratorTest, MissingBlobRepairPreservesExistingEmptyEntity) {
  EnableMissingBlobRepair({});
  std::string entity;
  ASSERT_OK(WideColumnSerialization::Serialize({}, entity));
  RunTest({test::KeyStr("a", 5, kTypeWideColumnEntity)}, {entity},
          {test::KeyStr("a", 5, kTypeWideColumnEntity)}, {entity});
}

TEST_P(CompactionIteratorTest, MissingBlobRepairRejectsMalformedIndices) {
  EnableMissingBlobRepair({});
  const std::vector<std::string> malformed_indices = {
      "", std::string(1, static_cast<char>(BlobIndex::Type::kUnknown)),
      BlobIndexForFile(10).substr(0, 2)};
  for (const std::string& index : malformed_indices) {
    InitIterators({test::KeyStr("a", 5, kTypeBlobIndex)}, {index}, {}, {}, 5);
    c_iter_->SeekToFirst();
    ASSERT_EQ(c_iter_->status().code(), Status::Code::kCorruption);
    ASSERT_FALSE(c_iter_->Valid());
  }
}

TEST_P(CompactionIteratorTest, MissingBlobRepairPreservesInputErrors) {
  EnableMissingBlobRepair({20});
  std::unique_ptr<InternalIterator> failed_input(
      NewErrorInternalIterator(Status::IOError("Failed SST read")));
  MissingBlobRepairIterator failed_repair(failed_input.get(),
                                          repair_storage_.get(), 0,
                                          /*only_dropped_blob_files=*/false);
  failed_repair.SeekToFirst();
  ASSERT_FALSE(failed_repair.Valid());
  ASSERT_EQ(failed_repair.status().code(), Status::Code::kIOError);

  class FailingNextIterator : public VectorIterator {
   public:
    using VectorIterator::VectorIterator;

    bool Valid() const override {
      return status_.ok() && VectorIterator::Valid();
    }
    void SeekToFirst() override {
      status_ = Status::OK();
      VectorIterator::SeekToFirst();
    }
    void SeekToLast() override {
      status_ = Status::OK();
      VectorIterator::SeekToLast();
    }
    void Seek(const Slice& target) override {
      status_ = Status::OK();
      VectorIterator::Seek(target);
    }
    void SeekForPrev(const Slice& target) override {
      status_ = Status::OK();
      VectorIterator::SeekForPrev(target);
    }
    void Next() override { status_ = Status::IOError("Failed SST scan"); }
    bool PrepareValue() override {
      ADD_FAILURE() << "Compaction input values are already prepared";
      return false;
    }
    Status status() const override { return status_; }

   private:
    Status status_;
  };

  FailingNextIterator input({test::KeyStr("a", 5, kTypeBlobIndex)},
                            {BlobIndexForFile(20)}, &icmp_);
  MissingBlobRepairIterator repair(&input, repair_storage_.get(), 0,
                                   /*only_dropped_blob_files=*/false);
  repair.SeekToFirst();
  ASSERT_OK(repair.status());
  ASSERT_TRUE(repair.Valid());
  ASSERT_TRUE(repair.PrepareValue());
  ASSERT_EQ(repair.value(), BlobIndexForFile(20));
  repair.Next();
  ASSERT_FALSE(repair.Valid());
  ASSERT_EQ(repair.status().code(), Status::Code::kIOError);
  ASSERT_FALSE(repair.IsRepairDeletion());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairOnlyDroppedBlobFiles) {
  // Blob file 10 is in the Version, 20 is recorded as dropped and 30 is
  // missing without a record.
  EnableMissingBlobRepair({10});
  repair_storage_->SetDroppedBlobFiles({20});
  VectorIterator input(
      {test::KeyStr("a", 5, kTypeBlobIndex),
       test::KeyStr("b", 4, kTypeBlobIndex),
       test::KeyStr("c", 3, kTypeBlobIndex)},
      {BlobIndexForFile(10), BlobIndexForFile(20), BlobIndexForFile(30)},
      &icmp_);
  MissingBlobRepairIterator repair(&input, repair_storage_.get(), 0,
                                   /*only_dropped_blob_files=*/true);
  repair.SeekToFirst();
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(), test::KeyStr("a", 5, kTypeBlobIndex));
  ASSERT_FALSE(repair.IsRepairDeletion());
  repair.Next();
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(), test::KeyStr("b", 4, kTypeDeletion));
  ASSERT_TRUE(repair.IsRepairDeletion());
  repair.Next();
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(), test::KeyStr("c", 3, kTypeBlobIndex));
  ASSERT_EQ(repair.value(), BlobIndexForFile(30));
  ASSERT_FALSE(repair.IsRepairDeletion());
  repair.Next();
  ASSERT_FALSE(repair.Valid());
  ASSERT_OK(repair.status());
}

TEST_P(CompactionIteratorTest, MissingBlobRepairOnlyDroppedWideColumns) {
  // Blob file 20 is in the Version, 30 is recorded as dropped and 40 is
  // missing without a record.
  EnableDroppedBlobRepair({20}, {30});
  BlobIndex healthy;
  BlobIndex dropped;
  BlobIndex unrecorded;
  ASSERT_OK(healthy.DecodeFrom(BlobIndexForFile(20)));
  ASSERT_OK(dropped.DecodeFrom(BlobIndexForFile(30)));
  ASSERT_OK(unrecorded.DecodeFrom(BlobIndexForFile(40)));

  // Only the column in the dropped blob file is removed.
  std::string mixed;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", "x"}, {"c1", ""}, {"c2", ""}, {"c3", ""}},
      {{1, dropped}, {2, healthy}, {3, unrecorded}}, mixed));
  std::string mixed_repaired;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", "x"}, {"c2", ""}, {"c3", ""}},
      {{1, healthy}, {2, unrecorded}}, mixed_repaired));
  // An entity without dropped columns is left as is.
  std::string healthy_only;
  ASSERT_OK(WideColumnSerialization::SerializeV2(WideColumns{{"c2", ""}},
                                                 {{0, healthy}}, healthy_only));
  // An entity that loses every column becomes a deletion.
  std::string dropped_only;
  ASSERT_OK(WideColumnSerialization::SerializeV2(WideColumns{{"c1", ""}},
                                                 {{0, dropped}}, dropped_only));

  RunTest({test::KeyStr("a", 5, kTypeWideColumnEntity),
           test::KeyStr("b", 5, kTypeWideColumnEntity),
           test::KeyStr("c", 5, kTypeWideColumnEntity),
           test::KeyStr("c", 3, kTypeValue)},
          {mixed, healthy_only, dropped_only, "older"},
          {test::KeyStr("a", 5, kTypeWideColumnEntity),
           test::KeyStr("b", 5, kTypeWideColumnEntity),
           test::KeyStr("c", 5, kTypeDeletion)},
          {mixed_repaired, healthy_only, ""});
}

TEST_P(CompactionIteratorTest, MissingBlobRepairSeekAndNextUseRewrittenKeys) {
  EnableMissingBlobRepair({});
  VectorIterator input(
      {test::KeyStr("a", 5, kTypeBlobIndex), test::KeyStr("b", 4, kTypeValue)},
      {BlobIndexForFile(10), "healthy"}, &icmp_);
  MissingBlobRepairIterator repair(&input, repair_storage_.get(), 0,
                                   /*only_dropped_blob_files=*/false);
  const std::string deletion = test::KeyStr("a", 5, kTypeDeletion);
  repair.Seek(deletion);
  ASSERT_OK(repair.status());
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(), deletion);
  ASSERT_TRUE(repair.IsRepairDeletion());
  ASSERT_FALSE(repair.IsKeyPinned());
  ASSERT_FALSE(repair.IsValuePinned());
  repair.Seek(repair.key());
  ASSERT_OK(repair.status());
  ASSERT_EQ(repair.key(), deletion);
  IterateResult result;
  ASSERT_TRUE(repair.NextAndGetResult(&result));
  ASSERT_EQ(result.key, test::KeyStr("b", 4, kTypeValue));
  ASSERT_FALSE(repair.IsRepairDeletion());
  ASSERT_TRUE(repair.IsKeyPinned());
  ASSERT_TRUE(repair.IsValuePinned());
  ASSERT_OK(repair.status());
}

TEST_P(CompactionIteratorTest,
       MissingBlobRepairChecksCachedStatusWhenDiscarded) {
  EnableMissingBlobRepair({});
  {
    std::unique_ptr<InternalIterator> input(
        NewErrorInternalIterator(Status::IOError("Failed SST read")));
    MissingBlobRepairIterator repair(input.get(), repair_storage_.get(), 0,
                                     /*only_dropped_blob_files=*/false);
    ASSERT_FALSE(repair.Valid());
  }
  VectorIterator input({test::KeyStr("a", 5, kTypeWideColumnEntity)},
                       {"invalid entity"});
  input.SeekToFirst();
  ASSERT_TRUE(input.Valid());
  MissingBlobRepairIterator repair(&input, repair_storage_.get(), 0,
                                   /*only_dropped_blob_files=*/false);
}

// It is possible that the output of the compaction iterator is empty even if
// the input is not.
TEST_P(CompactionIteratorTest, EmptyResult) {
  InitIterators({test::KeyStr("a", 5, kTypeSingleDeletion),
                 test::KeyStr("a", 3, kTypeValue)},
                {"", "val"}, {}, {}, 5);
  c_iter_->SeekToFirst();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());
}

// If there is a corruption after a single deletion, the compaction should fail.
TEST_P(CompactionIteratorTest, CorruptionAfterSingleDeletion) {
  InitIterators({test::KeyStr("a", 5, kTypeSingleDeletion),
                 test::KeyStr("a", 3, kTypeValue, true),
                 test::KeyStr("b", 10, kTypeValue)},
                {"", "val", "val2"}, {}, {}, 10);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 5, kTypeSingleDeletion),
            c_iter_->key().ToString());
  c_iter_->Next();
  // The iterator should now fail when encountering the corrupted key
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_FALSE(c_iter_->status().ok());
  ASSERT_TRUE(c_iter_->status().IsCorruption());
}

// Tests compatibility of TimedPut and SingleDelete. TimedPut should act as if
// it's a Put.
TEST_P(CompactionIteratorTest, TimedPutAndSingleDelete) {
  InitIterators({test::KeyStr("a", 5, kTypeSingleDeletion),
                 test::KeyStr("a", 3, kTypeValuePreferredSeqno)},
                {"", "val"}, {}, {}, 5);
  c_iter_->SeekToFirst();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());
}

TEST_P(CompactionIteratorTest, SimpleRangeDeletion) {
  InitIterators({test::KeyStr("morning", 5, kTypeValue),
                 test::KeyStr("morning", 2, kTypeValue),
                 test::KeyStr("night", 3, kTypeValue)},
                {"zao", "zao", "wan"},
                {test::KeyStr("ma", 4, kTypeRangeDeletion)}, {"mz"}, 5);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("morning", 5, kTypeValue), c_iter_->key().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 3, kTypeValue), c_iter_->key().ToString());
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());
}

TEST_P(CompactionIteratorTest, TracksConsumedEarlierEntriesUntilNextUserKey) {
  AddSnapshot(4);
  InitIterators(
      {test::KeyStr("a", 6, kTypeValue), test::KeyStr("a", 5, kTypeValue),
       test::KeyStr("a", 3, kTypeValue), test::KeyStr("b", 2, kTypeValue)},
      {"a6", "a5", "a3", "b2"}, {}, {}, 6);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 6, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 3, kTypeValue), c_iter_->key().ToString());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("b", 2, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());
}

TEST_P(CompactionIteratorTest, TracksRangeDeletedEarlierEntry) {
  AddSnapshot(10);
  InitIterators({test::KeyStr("morning", 15, kTypeValue),
                 test::KeyStr("morning", 5, kTypeValue),
                 test::KeyStr("night", 40, kTypeValue)},
                {"morning15", "morning5", "night40"},
                {test::KeyStr("ma", 28, kTypeRangeDeletion)}, {"mz"}, 40);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("morning", 5, kTypeValue), c_iter_->key().ToString());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 40, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());
}

TEST_P(CompactionIteratorTest, RangeDeletionWithSnapshots) {
  AddSnapshot(10);
  std::vector<std::string> ks1;
  ks1.push_back(test::KeyStr("ma", 28, kTypeRangeDeletion));
  std::vector<std::string> vs1{"mz"};
  std::vector<std::string> ks2{test::KeyStr("morning", 15, kTypeValue),
                               test::KeyStr("morning", 5, kTypeValue),
                               test::KeyStr("night", 40, kTypeValue),
                               test::KeyStr("night", 20, kTypeValue)};
  std::vector<std::string> vs2{"zao 15", "zao 5", "wan 40", "wan 20"};
  InitIterators(ks2, vs2, ks1, vs1, 40);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("morning", 5, kTypeValue), c_iter_->key().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 40, kTypeValue), c_iter_->key().ToString());
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());
}

// Tests compatibility of TimedPut and Range delete. TimedPut should act as if
// it's a Put.
TEST_P(CompactionIteratorTest, TimedPutAndRangeDeletion) {
  InitIterators(
      {test::KeyStr("morning", 5, kTypeValuePreferredSeqno),
       test::KeyStr("morning", 2, kTypeValuePreferredSeqno),
       test::KeyStr("night", 3, kTypeValuePreferredSeqno)},
      {ValueWithPreferredSeqno("zao5"), ValueWithPreferredSeqno("zao2"),
       ValueWithPreferredSeqno("wan")},
      {test::KeyStr("ma", 4, kTypeRangeDeletion)}, {"mz"}, 5);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("morning", 5, kTypeValuePreferredSeqno),
            c_iter_->key().ToString());
  ASSERT_EQ(ValueWithPreferredSeqno("zao5"), c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 3, kTypeValuePreferredSeqno),
            c_iter_->key().ToString());
  ASSERT_EQ(ValueWithPreferredSeqno("wan"), c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());
}

TEST_P(CompactionIteratorTest, CompactionFilterSkipUntil) {
  class Filter : public CompactionFilter {
    Decision FilterV2(int /*level*/, const Slice& key, ValueType t,
                      const Slice& existing_value, std::string* /*new_value*/,
                      std::string* skip_until) const override {
      std::string k = key.ToString();
      std::string v = existing_value.ToString();
      // See InitIterators() call below for the sequence of keys and their
      // filtering decisions. Here we closely assert that compaction filter is
      // called with the expected keys and only them, and with the right values.
      if (k == "a") {
        EXPECT_EQ(ValueType::kValue, t);
        EXPECT_EQ("av50", v);
        return Decision::kKeep;
      }
      if (k == "b") {
        EXPECT_EQ(ValueType::kValue, t);
        EXPECT_EQ("bv60", v);
        *skip_until = "d+";
        return Decision::kRemoveAndSkipUntil;
      }
      if (k == "e") {
        EXPECT_EQ(ValueType::kMergeOperand, t);
        EXPECT_EQ("em71", v);
        return Decision::kKeep;
      }
      if (k == "f") {
        if (v == "fm65") {
          EXPECT_EQ(ValueType::kMergeOperand, t);
          *skip_until = "f";
        } else {
          EXPECT_EQ("fm30", v);
          EXPECT_EQ(ValueType::kMergeOperand, t);
          *skip_until = "g+";
        }
        return Decision::kRemoveAndSkipUntil;
      }
      if (k == "h") {
        EXPECT_EQ(ValueType::kValue, t);
        EXPECT_EQ("hv91", v);
        return Decision::kKeep;
      }
      if (k == "i") {
        EXPECT_EQ(ValueType::kMergeOperand, t);
        EXPECT_EQ("im95", v);
        *skip_until = "z";
        return Decision::kRemoveAndSkipUntil;
      }
      ADD_FAILURE();
      return Decision::kKeep;
    }

    const char* Name() const override {
      return "CompactionIteratorTest.CompactionFilterSkipUntil::Filter";
    }
  };

  NoMergingMergeOp merge_op;
  Filter filter;
  InitIterators(
      {test::KeyStr("a", 50, kTypeValue),  // keep
       test::KeyStr("a", 45, kTypeMerge),
       test::KeyStr("b", 60, kTypeValue),  // skip to "d+"
       test::KeyStr("b", 40, kTypeValue), test::KeyStr("c", 35, kTypeValue),
       test::KeyStr("d", 70, kTypeMerge),
       test::KeyStr("e", 71, kTypeMerge),  // keep
       test::KeyStr("f", 65, kTypeMerge),  // skip to "f", aka keep
       test::KeyStr("f", 30, kTypeMerge),  // skip to "g+"
       test::KeyStr("f", 25, kTypeValue), test::KeyStr("g", 90, kTypeValue),
       test::KeyStr("h", 91, kTypeValue),  // keep
       test::KeyStr("i", 95, kTypeMerge),  // skip to "z"
       test::KeyStr("j", 99, kTypeValue),
       test::KeyStr("k", 100, kTypeValuePreferredSeqno)},
      {"av50", "am45", "bv60", "bv40", "cv35", "dm70", "em71", "fm65", "fm30",
       "fv25", "gv90", "hv91", "im95", "jv99",
       ValueWithPreferredSeqno("kv100")},
      {}, {}, kMaxSequenceNumber, kMaxSequenceNumber, &merge_op, &filter);

  // Compaction should output just "a", "e" and "h" keys.
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 50, kTypeValue), c_iter_->key().ToString());
  ASSERT_EQ("av50", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("e", 71, kTypeMerge), c_iter_->key().ToString());
  ASSERT_EQ("em71", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("h", 91, kTypeValue), c_iter_->key().ToString());
  ASSERT_EQ("hv91", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_FALSE(c_iter_->Valid());

  // Check that the compaction iterator did the correct sequence of calls on
  // the underlying iterator.
  using A = LoggingForwardVectorIterator::Action;
  using T = A::Type;
  std::vector<A> expected_actions = {
      A(T::SEEK_TO_FIRST),
      A(T::NEXT),
      A(T::NEXT),
      A(T::SEEK, test::KeyStr("d+", kMaxSequenceNumber, kValueTypeForSeek)),
      A(T::NEXT),
      A(T::NEXT),
      A(T::SEEK, test::KeyStr("g+", kMaxSequenceNumber, kValueTypeForSeek)),
      A(T::NEXT),
      A(T::SEEK, test::KeyStr("z", kMaxSequenceNumber, kValueTypeForSeek))};
  ASSERT_EQ(expected_actions, iter_->log);
}

TEST_P(CompactionIteratorTest, ShuttingDownInFilter) {
  NoMergingMergeOp merge_op;
  StallingFilter filter;
  InitIterators(
      {test::KeyStr("1", 1, kTypeValue), test::KeyStr("2", 2, kTypeValue),
       test::KeyStr("3", 3, kTypeValue), test::KeyStr("4", 4, kTypeValue)},
      {"v1", "v2", "v3", "v4"}, {}, {}, kMaxSequenceNumber, kMaxSequenceNumber,
      &merge_op, &filter);
  // Don't leave tombstones (kTypeDeletion) for filtered keys.
  compaction_proxy_->key_not_exists_beyond_output_level = true;

  std::atomic<bool> seek_done{false};
  ROCKSDB_NAMESPACE::port::Thread compaction_thread([&] {
    c_iter_->SeekToFirst();
    EXPECT_FALSE(c_iter_->Valid());
    EXPECT_TRUE(c_iter_->status().IsShutdownInProgress());
    seek_done.store(true);
  });

  // Let key 1 through.
  filter.WaitForStall(1);

  // Shutdown during compaction filter call for key 2.
  filter.WaitForStall(2);
  shutting_down_.store(true);
  EXPECT_FALSE(seek_done.load());

  // Unstall filter and wait for SeekToFirst() to return.
  filter.stall_at.store(3);
  compaction_thread.join();
  assert(seek_done.load());

  // Check that filter was never called again.
  EXPECT_EQ(2, filter.last_seen.load());
}

// Same as ShuttingDownInFilter, but shutdown happens during filter call for
// a merge operand, not for a value.
TEST_P(CompactionIteratorTest, ShuttingDownInMerge) {
  NoMergingMergeOp merge_op;
  StallingFilter filter;
  InitIterators(
      {test::KeyStr("1", 1, kTypeValue), test::KeyStr("2", 2, kTypeMerge),
       test::KeyStr("3", 3, kTypeMerge), test::KeyStr("4", 4, kTypeValue)},
      {"v1", "v2", "v3", "v4"}, {}, {}, kMaxSequenceNumber, kMaxSequenceNumber,
      &merge_op, &filter);
  compaction_proxy_->key_not_exists_beyond_output_level = true;

  std::atomic<bool> seek_done{false};
  ROCKSDB_NAMESPACE::port::Thread compaction_thread([&] {
    c_iter_->SeekToFirst();
    ASSERT_FALSE(c_iter_->Valid());
    ASSERT_TRUE(c_iter_->status().IsShutdownInProgress());
    seek_done.store(true);
  });

  // Let key 1 through.
  filter.WaitForStall(1);

  // Shutdown during compaction filter call for key 2.
  filter.WaitForStall(2);
  shutting_down_.store(true);
  EXPECT_FALSE(seek_done.load());

  // Unstall filter and wait for SeekToFirst() to return.
  filter.stall_at.store(3);
  compaction_thread.join();
  assert(seek_done.load());

  // Check that filter was never called again.
  EXPECT_EQ(2, filter.last_seen.load());
}

class Filter : public CompactionFilter {
  Decision FilterV2(int /*level*/, const Slice& key, ValueType t,
                    const Slice& existing_value, std::string* /*new_value*/,
                    std::string* /*skip_until*/) const override {
    std::string k = key.ToString();
    std::string v = existing_value.ToString();

    // See InitIterators() call below for the sequence of keys and their
    // filtering decisions. Here we closely assert that compaction filter is
    // called with the expected keys and only them, and with the right values.
    if (k == "a") {
      EXPECT_EQ(ValueType::kMergeOperand, t);
      EXPECT_EQ("av1", v);
      return Decision::kKeep;
    } else if (k == "b") {
      EXPECT_EQ(ValueType::kMergeOperand, t);
      return Decision::kKeep;
    } else if (k == "c") {
      return Decision::kKeep;
    }

    ADD_FAILURE();
    return Decision::kKeep;
  }

  const char* Name() const override {
    return "CompactionIteratorTest.SingleMergeOperand::Filter";
  }
};

class SingleMergeOp : public MergeOperator {
 public:
  bool FullMergeV2(const MergeOperationInput& merge_in,
                   MergeOperationOutput* merge_out) const override {
    // See InitIterators() call below for why "c" is the only key for which
    // FullMergeV2 should be called.
    EXPECT_EQ("c", merge_in.key.ToString());

    std::string temp_value;
    if (merge_in.existing_value != nullptr) {
      temp_value = merge_in.existing_value->ToString();
    }

    for (auto& operand : merge_in.operand_list) {
      temp_value.append(operand.ToString());
    }
    merge_out->new_value = temp_value;

    return true;
  }

  bool PartialMergeMulti(const Slice& key,
                         const std::deque<Slice>& operand_list,
                         std::string* new_value,
                         Logger* /*logger*/) const override {
    std::string string_key = key.ToString();
    EXPECT_TRUE(string_key == "a" || string_key == "b");

    if (string_key == "a") {
      EXPECT_EQ(1, operand_list.size());
    } else if (string_key == "b") {
      EXPECT_EQ(2, operand_list.size());
    }

    std::string temp_value;
    for (auto& operand : operand_list) {
      temp_value.append(operand.ToString());
    }
    swap(temp_value, *new_value);

    return true;
  }

  const char* Name() const override {
    return "CompactionIteratorTest SingleMergeOp";
  }

  bool AllowSingleOperand() const override { return true; }
};

TEST_P(CompactionIteratorTest, SingleMergeOperand) {
  SingleMergeOp merge_op;
  Filter filter;
  InitIterators(
      // a should invoke PartialMergeMulti with a single merge operand.
      {test::KeyStr("a", 50, kTypeMerge),
       // b should invoke PartialMergeMulti with two operands.
       test::KeyStr("b", 70, kTypeMerge), test::KeyStr("b", 60, kTypeMerge),
       // c should invoke FullMerge due to kTypeValue at the beginning.
       test::KeyStr("c", 90, kTypeMerge), test::KeyStr("c", 80, kTypeValue)},
      {"av1", "bv2", "bv1", "cv2", "cv1"}, {}, {}, kMaxSequenceNumber,
      kMaxSequenceNumber, &merge_op, &filter);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 50, kTypeMerge), c_iter_->key().ToString());
  ASSERT_EQ("av1", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ("bv1bv2", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_OK(c_iter_->status());
  ASSERT_EQ("cv1cv2", c_iter_->value().ToString());
}

// Tests compatibility of TimedPut and Merge operation. When a TimedPut is
// merged with some merge operand in compaction, it will become a regular Put
// and lose its preferred sequence number.
TEST_P(CompactionIteratorTest, TimedPutAndMerge) {
  SingleMergeOp merge_op;
  Filter filter;
  InitIterators({test::KeyStr("c", 90, kTypeMerge),
                 test::KeyStr("c", 80, kTypeValuePreferredSeqno)},
                {"cv2", ValueWithPreferredSeqno("cv1")}, {}, {},
                kMaxSequenceNumber, kMaxSequenceNumber, &merge_op, &filter);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("c", 90, kTypeValue), c_iter_->key().ToString());
  ASSERT_OK(c_iter_->status());
  ASSERT_EQ("cv1cv2", c_iter_->value().ToString());
}

// In bottommost level, values earlier than earliest snapshot can be output
// with sequence = 0.
TEST_P(CompactionIteratorTest, ZeroOutSequenceAtBottomLevel) {
  AddSnapshot(1);
  RunTest({test::KeyStr("a", 1, kTypeValue), test::KeyStr("b", 2, kTypeValue)},
          {"v1", "v2"},
          {test::KeyStr("a", 0, kTypeValue), test::KeyStr("b", 2, kTypeValue)},
          {"v1", "v2"}, kMaxSequenceNumber /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          true /*bottommost_level*/);
}

// In bottommost level, deletions earlier than earliest snapshot can be removed
// permanently.
TEST_P(CompactionIteratorTest, RemoveDeletionAtBottomLevel) {
  AddSnapshot(1);
  RunTest(
      {test::KeyStr("a", 1, kTypeDeletion), test::KeyStr("b", 3, kTypeDeletion),
       test::KeyStr("b", 1, kTypeValue)},
      {"", "", ""},
      {test::KeyStr("b", 3, kTypeDeletion), test::KeyStr("b", 0, kTypeValue)},
      {"", ""}, kMaxSequenceNumber /*last_committed_seq*/,
      nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
      true /*bottommost_level*/);
}

// In bottommost level, single deletions earlier than earliest snapshot can be
// removed permanently.
TEST_P(CompactionIteratorTest, RemoveSingleDeletionAtBottomLevel) {
  AddSnapshot(1);
  RunTest({test::KeyStr("a", 1, kTypeSingleDeletion),
           test::KeyStr("b", 2, kTypeSingleDeletion)},
          {"", ""}, {test::KeyStr("b", 2, kTypeSingleDeletion)}, {""},
          kMaxSequenceNumber /*last_committed_seq*/, nullptr /*merge_operator*/,
          nullptr /*compaction_filter*/, true /*bottommost_level*/);
}

TEST_P(CompactionIteratorTest, ConvertToPutAtBottom) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  RunTest({test::KeyStr("a", 4, kTypeMerge), test::KeyStr("a", 3, kTypeMerge),
           test::KeyStr("a", 2, kTypeMerge), test::KeyStr("b", 1, kTypeValue)},
          {"a4", "a3", "a2", "b1"},
          {test::KeyStr("a", 0, kTypeValue), test::KeyStr("b", 0, kTypeValue)},
          {"a2,a3,a4", "b1"}, kMaxSequenceNumber /*last_committed_seq*/,
          merge_op.get(), nullptr /*compaction_filter*/,
          true /*bottomost_level*/);
}

TEST_P(CompactionIteratorTest, TracksConsumedMergeThroughBaseValue) {
  class MustMergeOperator : public MergeOperator {
   public:
    bool FullMergeV2(const MergeOperationInput& /*merge_in*/,
                     MergeOperationOutput* merge_out) const override {
      merge_out->op_failure_scope = OpFailureScope::kMustMerge;
      return false;
    }

    const char* Name() const override { return "MustMergeOperator"; }
  } merge_operator;

  InitIterators(
      {test::KeyStr("a", 3, kTypeMerge), test::KeyStr("a", 2, kTypeValue),
       test::KeyStr("b", 1, kTypeValue)},
      {"a3", "a2", "b1"}, {}, {}, kMaxSequenceNumber,
      /*last_committed_sequence=*/kMaxSequenceNumber, &merge_operator);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 3, kTypeMerge), c_iter_->key().ToString());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 2, kTypeValue), c_iter_->key().ToString());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("b", 1, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());
}

TEST_P(CompactionIteratorTest, ZeroSeqOfKeyAndSnapshot) {
  AddSnapshot(0);
  const std::vector<std::string> input_keys = {
      test::KeyStr("a", 0, kTypeValue), test::KeyStr("b", 0, kTypeValue)};
  const std::vector<std::string> input_values = {"a1", "b1"};
  RunTest(input_keys, input_values, input_keys, input_values);
}

INSTANTIATE_TEST_CASE_P(CompactionIteratorTestInstance, CompactionIteratorTest,
                        testing::Values(true, false));

// Tests how CompactionIterator work together with SnapshotChecker.
class CompactionIteratorWithSnapshotCheckerTest
    : public CompactionIteratorTest {
 public:
  bool UseSnapshotChecker() const override { return true; }
};

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       MissingBlobRepairSingleDeletePreservesWriteConflictCheck) {
  EnableMissingBlobRepair({});
  AddSnapshot(2, 0);
  const std::vector<std::string> expected_keys = {
      test::KeyStr("a", 2, kTypeDeletion)};
  const std::vector<std::string> expected_values = {""};
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeBlobIndex)},
          {"", BlobIndexForFile(10)}, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, false, 0);
  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, false, 0);
}

// Uncommitted keys (keys with seq > last_committed_seq) should be output as-is
// while committed version of these keys should get compacted as usual.

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       PreserveUncommittedKeysValue) {
  RunTest(
      {test::KeyStr("foo", 3, kTypeValue), test::KeyStr("foo", 2, kTypeValue),
       test::KeyStr("foo", 1, kTypeValue)},
      {"v3", "v2", "v1"},
      {test::KeyStr("foo", 3, kTypeValue), test::KeyStr("foo", 2, kTypeValue)},
      {"v3", "v2"}, 2 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       PreserveUncommittedKeysDeletion) {
  RunTest({test::KeyStr("foo", 2, kTypeDeletion),
           test::KeyStr("foo", 1, kTypeValue)},
          {"", "v1"},
          {test::KeyStr("foo", 2, kTypeDeletion),
           test::KeyStr("foo", 1, kTypeValue)},
          {"", "v1"}, 1 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       PreserveUncommittedKeysMerge) {
  auto merge_op = MergeOperators::CreateStringAppendOperator();
  RunTest(
      {test::KeyStr("foo", 3, kTypeMerge), test::KeyStr("foo", 2, kTypeMerge),
       test::KeyStr("foo", 1, kTypeValue)},
      {"v3", "v2", "v1"},
      {test::KeyStr("foo", 3, kTypeMerge), test::KeyStr("foo", 2, kTypeValue)},
      {"v3", "v1,v2"}, 2 /*last_committed_seq*/, merge_op.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       PreserveUncommittedKeysSingleDelete) {
  RunTest({test::KeyStr("foo", 2, kTypeSingleDeletion),
           test::KeyStr("foo", 1, kTypeValue)},
          {"", "v1"},
          {test::KeyStr("foo", 2, kTypeSingleDeletion),
           test::KeyStr("foo", 1, kTypeValue)},
          {"", "v1"}, 1 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       PreserveUncommittedKeysBlobIndex) {
  RunTest({test::KeyStr("foo", 3, kTypeBlobIndex),
           test::KeyStr("foo", 2, kTypeBlobIndex),
           test::KeyStr("foo", 1, kTypeBlobIndex)},
          {"v3", "v2", "v1"},
          {test::KeyStr("foo", 3, kTypeBlobIndex),
           test::KeyStr("foo", 2, kTypeBlobIndex)},
          {"v3", "v2"}, 2 /*last_committed_seq*/);
}

// Test compaction iterator dedup keys visible to the same snapshot.

TEST_F(CompactionIteratorWithSnapshotCheckerTest, DedupSameSnapshotValue) {
  AddSnapshot(2, 1);
  RunTest(
      {test::KeyStr("foo", 4, kTypeValue), test::KeyStr("foo", 3, kTypeValue),
       test::KeyStr("foo", 2, kTypeValue), test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "v3", "v2", "v1"},
      {test::KeyStr("foo", 4, kTypeValue), test::KeyStr("foo", 3, kTypeValue),
       test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "v3", "v1"}, 3 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, DedupSameSnapshotTimedPut) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("foo", 4, kTypeValuePreferredSeqno),
           test::KeyStr("foo", 3, kTypeValuePreferredSeqno),
           test::KeyStr("foo", 2, kTypeValuePreferredSeqno),
           test::KeyStr("foo", 1, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("v4"), ValueWithPreferredSeqno("v3"),
           ValueWithPreferredSeqno("v2"), ValueWithPreferredSeqno("v1")},
          {test::KeyStr("foo", 4, kTypeValuePreferredSeqno),
           test::KeyStr("foo", 3, kTypeValuePreferredSeqno),
           test::KeyStr("foo", 1, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("v4"), ValueWithPreferredSeqno("v3"),
           ValueWithPreferredSeqno("v1")},
          3 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, DedupSameSnapshotDeletion) {
  AddSnapshot(2, 1);
  RunTest(
      {test::KeyStr("foo", 4, kTypeValue),
       test::KeyStr("foo", 3, kTypeDeletion),
       test::KeyStr("foo", 2, kTypeValue), test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "", "v2", "v1"},
      {test::KeyStr("foo", 4, kTypeValue),
       test::KeyStr("foo", 3, kTypeDeletion),
       test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "", "v1"}, 3 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, DedupSameSnapshotMerge) {
  AddSnapshot(2, 1);
  AddSnapshot(4, 3);
  auto merge_op = MergeOperators::CreateStringAppendOperator();
  RunTest(
      {test::KeyStr("foo", 5, kTypeMerge), test::KeyStr("foo", 4, kTypeMerge),
       test::KeyStr("foo", 3, kTypeMerge), test::KeyStr("foo", 2, kTypeMerge),
       test::KeyStr("foo", 1, kTypeValue)},
      {"v5", "v4", "v3", "v2", "v1"},
      {test::KeyStr("foo", 5, kTypeMerge), test::KeyStr("foo", 4, kTypeMerge),
       test::KeyStr("foo", 3, kTypeMerge), test::KeyStr("foo", 1, kTypeValue)},
      {"v5", "v4", "v2,v3", "v1"}, 4 /*last_committed_seq*/, merge_op.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       DedupSameSnapshotSingleDeletion) {
  AddSnapshot(2, 1);
  RunTest(
      {test::KeyStr("foo", 4, kTypeValue),
       test::KeyStr("foo", 3, kTypeSingleDeletion),
       test::KeyStr("foo", 2, kTypeValue), test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "", "v2", "v1"},
      {test::KeyStr("foo", 4, kTypeValue), test::KeyStr("foo", 1, kTypeValue)},
      {"v4", "v1"}, 3 /*last_committed_seq*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, DedupSameSnapshotBlobIndex) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("foo", 4, kTypeBlobIndex),
           test::KeyStr("foo", 3, kTypeBlobIndex),
           test::KeyStr("foo", 2, kTypeBlobIndex),
           test::KeyStr("foo", 1, kTypeBlobIndex)},
          {"v4", "v3", "v2", "v1"},
          {test::KeyStr("foo", 4, kTypeBlobIndex),
           test::KeyStr("foo", 3, kTypeBlobIndex),
           test::KeyStr("foo", 1, kTypeBlobIndex)},
          {"v4", "v3", "v1"}, 3 /*last_committed_seq*/);
}

// At bottom level, sequence numbers can be zero out, and deletions can be
// removed, but only when they are visible to earliest snapshot.

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       NotZeroOutSequenceIfNotVisibleToEarliestSnapshot) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("a", 1, kTypeValue), test::KeyStr("b", 2, kTypeValue),
           test::KeyStr("c", 3, kTypeValue)},
          {"v1", "v2", "v3"},
          {test::KeyStr("a", 0, kTypeValue), test::KeyStr("b", 2, kTypeValue),
           test::KeyStr("c", 3, kTypeValue)},
          {"v1", "v2", "v3"}, kMaxSequenceNumber /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          true /*bottommost_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       NotRemoveDeletionIfNotVisibleToEarliestSnapshot) {
  AddSnapshot(2, 1);
  RunTest(
      {test::KeyStr("a", 1, kTypeDeletion), test::KeyStr("b", 2, kTypeDeletion),
       test::KeyStr("c", 3, kTypeDeletion)},
      {"", "", ""}, {}, {"", ""}, kMaxSequenceNumber /*last_committed_seq*/,
      nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
      true /*bottommost_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       NotRemoveDeletionIfValuePresentToEarlierSnapshot) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("a", 4, kTypeDeletion),
           test::KeyStr("a", 1, kTypeValue), test::KeyStr("b", 3, kTypeValue)},
          {"", "", ""},
          {test::KeyStr("a", 4, kTypeDeletion),
           test::KeyStr("a", 0, kTypeValue), test::KeyStr("b", 3, kTypeValue)},
          {"", "", ""}, kMaxSequenceNumber /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          true /*bottommost_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       NotRemoveSingleDeletionIfNotVisibleToEarliestSnapshot) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("a", 1, kTypeSingleDeletion),
           test::KeyStr("b", 2, kTypeSingleDeletion),
           test::KeyStr("c", 3, kTypeSingleDeletion)},
          {"", "", ""},
          {test::KeyStr("b", 2, kTypeSingleDeletion),
           test::KeyStr("c", 3, kTypeSingleDeletion)},
          {"", ""}, kMaxSequenceNumber /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          true /*bottommost_level*/);
}

// Single delete should not cancel out values that not visible to the
// same set of snapshots
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       SingleDeleteAcrossSnapshotBoundary) {
  AddSnapshot(2, 1);
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", "v1"},
          {test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", "v1"}, 2 /*last_committed_seq*/);
}

// Single delete should be kept in case it is not visible to the
// earliest write conflict snapshot. If a single delete is kept for this reason,
// corresponding value can be trimmed to save space.
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       KeepSingleDeletionForWriteConflictChecking) {
  AddSnapshot(2, 0);
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", "v1"},
          {test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", ""}, 2 /*last_committed_seq*/, nullptr /*merge_operator*/,
          nullptr /*compaction_filter*/, false /*bottommost_level*/,
          2 /*earliest_write_conflict_snapshot*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TracksConsumedSingleDeleteForClearedPut) {
  AddSnapshot(2, 0);
  InitIterators(
      {test::KeyStr("a", 2, kTypeSingleDeletion),
       test::KeyStr("a", 1, kTypeValue), test::KeyStr("b", 1, kTypeValue)},
      {"", "a1", "b1"}, {}, {}, kMaxSequenceNumber,
      /*last_committed_sequence=*/2, /*merge_op=*/nullptr,
      /*filter=*/nullptr, /*bottommost_level=*/false,
      /*earliest_write_conflict_snapshot=*/2);

  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 2, kTypeSingleDeletion),
            c_iter_->key().ToString());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 1, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->IsCurrentKeyAlreadyScanned());
  EXPECT_TRUE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());

  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("b", 1, kTypeValue), c_iter_->key().ToString());
  EXPECT_FALSE(c_iter_->HasConsumedEarlierEntriesOfCurrentKey());
}

// Same as above but with a blob index. In addition to the value getting
// trimmed, the type of the KV is changed to kTypeValue.
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       KeepSingleDeletionForWriteConflictCheckingBlobIndex) {
  AddSnapshot(2, 0);
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeBlobIndex)},
          {"", "fake_blob_index"},
          {test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", ""}, 2 /*last_committed_seq*/, nullptr /*merge_operator*/,
          nullptr /*compaction_filter*/, false /*bottommost_level*/,
          2 /*earliest_write_conflict_snapshot*/);
}

// Same as above but with a wide-column entity. In addition to the value getting
// trimmed, the type of the KV is changed to kTypeValue.
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       KeepSingleDeletionForWriteConflictCheckingWideColumnEntity) {
  AddSnapshot(2, 0);
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeWideColumnEntity)},
          {"", "fake_entity"},
          {test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", ""}, 2 /* last_committed_seq */, nullptr /* merge_operator */,
          nullptr /* compaction_filter */, false /* bottommost_level */,
          2 /* earliest_write_conflict_snapshot */);
}

// Same as above but with a value with preferred seqno entry. In addition to the
// value getting trimmed, the type of the KV is changed to kTypeValue.
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       KeepSingleDeletionForWriteConflictCheckingTimedPut) {
  AddSnapshot(2, 0);
  RunTest({test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValuePreferredSeqno)},
          {"", ValueWithPreferredSeqno("v1")},
          {test::KeyStr("a", 2, kTypeSingleDeletion),
           test::KeyStr("a", 1, kTypeValue)},
          {"", ""}, 2 /* last_committed_seq */, nullptr /* merge_operator */,
          nullptr /* compaction_filter */, false /* bottommost_level */,
          2 /* earliest_write_conflict_snapshot */);
}

// Tests when a kTypeValuePreferredSeqno entry can have its preferred sequence
// number swapped in. The required and sufficient conditions for an entry's
// preferred sequence number to get swapped in are:
// 1) The entry is visible to the earliest snapshot, AND
// 2) No more entries with the same user key on lower levels, AND
//    This is either because:
//    2a) This is a compaction to the bottommost level, OR
//    2b) Keys do not exist beyond output level
// 3) The entry will not resurface a range deletion entry after swapping in the
//    preferred sequence number.
TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutNotVisibleToEarliestSnapshotNoSwapPreferredSeqno) {
  AddSnapshot(3);
  RunTest({test::KeyStr("bar", 5, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("bv2", 2)},
          {test::KeyStr("bar", 5, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("bv2", 2), "bv1"}, 5 /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          true /*bottommost_level*/,
          kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
          true /*key_not_exists_beyond_output_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutMoreEntriesInLowerLevelsNoSwapPreferredSeqno) {
  // This tests mimics more entries in lower levels with `bottommost_level` and
  // `key_not_exists_beyond_output_level` set to false.
  RunTest({test::KeyStr("bar", 5, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("bv2", 2)},
          {test::KeyStr("bar", 5, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("bv2", 2)}, 5 /*last_committed_seq*/,
          nullptr /*merge_operator*/, nullptr /*compaction_filter*/,
          false /*bottommost_level*/,
          kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
          false /*key_not_exists_beyond_output_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutShouldBeCoverredByRangeDeletionBeforeSwapNoOutput) {
  InitIterators({test::KeyStr("morning", 5, kTypeValuePreferredSeqno),
                 test::KeyStr("morning", 2, kTypeValuePreferredSeqno),
                 test::KeyStr("night", 6, kTypeValue)},
                {ValueWithPreferredSeqno("zao", 3),
                 ValueWithPreferredSeqno("zao", 1), "wan"},
                {test::KeyStr("ma", 6, kTypeRangeDeletion)}, {"mz"}, 6,
                kMaxSequenceNumber /*last_committed_sequence*/,
                nullptr /*merge_op*/, nullptr /*filter*/,
                false /*bottommost_level*/,
                kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
                true /*key_not_exists_beyond_output_level*/);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 6, kTypeValue), c_iter_->key().ToString());
  ASSERT_EQ("wan", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_OK(c_iter_->status());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutWillBeHiddenByRangeDeletionAfterSwapNoSwap) {
  InitIterators({test::KeyStr("morning", 5, kTypeValuePreferredSeqno),
                 test::KeyStr("night", 6, kTypeValue)},
                {ValueWithPreferredSeqno("zao", 3), "wan"},
                {test::KeyStr("ma", 4, kTypeRangeDeletion)}, {"mz"}, 6,
                kMaxSequenceNumber /*last_committed_sequence*/,
                nullptr /*merge_op*/, nullptr /*filter*/,
                false /*bottommost_level*/,
                kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
                true /*key_not_exists_beyond_output_level*/);
  c_iter_->SeekToFirst();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("morning", 5, kTypeValuePreferredSeqno),
            c_iter_->key().ToString());
  ASSERT_EQ(ValueWithPreferredSeqno("zao", 3), c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_TRUE(c_iter_->Valid());
  ASSERT_EQ(test::KeyStr("night", 6, kTypeValue), c_iter_->key().ToString());
  ASSERT_EQ("wan", c_iter_->value().ToString());
  c_iter_->Next();
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_OK(c_iter_->status());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutBottomMostLevelVisibleToEarliestSnapshotSwapPreferredSeqno) {
  // Preferred seqno got swapped in and also zeroed out as a bottommost level
  // optimization.
  RunTest(
      {test::KeyStr("bar", 5, kTypeValuePreferredSeqno),
       test::KeyStr("bar", 4, kTypeValuePreferredSeqno),
       test::KeyStr("foo", 6, kTypeValue)},
      {ValueWithPreferredSeqno("bv2", 2), ValueWithPreferredSeqno("bv1", 1),
       "fv1"},
      {test::KeyStr("bar", 0, kTypeValue), test::KeyStr("foo", 0, kTypeValue)},
      {"bv2", "fv1"}, 6 /*last_committed_seq*/, nullptr /*merge_operator*/,
      nullptr /*compaction_filter*/, true /*bottommost_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutNonBottomMostLevelVisibleToEarliestSnapshotSwapPreferredSeqno) {
  RunTest(
      {test::KeyStr("bar", 5, kTypeValuePreferredSeqno),
       test::KeyStr("bar", 4, kTypeValuePreferredSeqno),
       test::KeyStr("foo", 6, kTypeValue)},
      {ValueWithPreferredSeqno("bv2", 2), ValueWithPreferredSeqno("bv1", 1),
       "fv1"},
      {test::KeyStr("bar", 2, kTypeValue), test::KeyStr("foo", 6, kTypeValue)},
      {"bv2", "fv1"}, 6 /*last_committed_seq*/, nullptr /*merge_operator*/,
      nullptr /*compaction_filter*/, false /*bottommost_level*/,
      kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
      true /*key_not_exists_beyond_output_level*/);
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       TimedPutSequenceNumberAlreadyZeroedOutChangeType) {
  RunTest(
      {test::KeyStr("bar", 0, kTypeValuePreferredSeqno),
       test::KeyStr("bar", 0, kTypeValuePreferredSeqno),
       test::KeyStr("foo", 0, kTypeValue)},
      {ValueWithPreferredSeqno("bv2", 2), ValueWithPreferredSeqno("bv1", 1),
       "fv1"},
      {test::KeyStr("bar", 0, kTypeValue), test::KeyStr("foo", 0, kTypeValue)},
      {"bv2", "fv1"}, 6 /*last_committed_seq*/, nullptr /*merge_operator*/,
      nullptr /*compaction_filter*/, true /*bottommost_level*/);
}

// Compaction filter should keep uncommitted key as-is, and
//   * Convert the latest value to deletion, and/or
//   * if latest value is a merge, apply filter to all subsequent merges.

TEST_F(CompactionIteratorWithSnapshotCheckerTest, CompactionFilterValue) {
  std::unique_ptr<CompactionFilter> compaction_filter(
      new FilterAllKeysCompactionFilter());
  RunTest(
      {test::KeyStr("a", 2, kTypeValue), test::KeyStr("a", 1, kTypeValue),
       test::KeyStr("b", 3, kTypeValue), test::KeyStr("c", 1, kTypeValue)},
      {"v2", "v1", "v3", "v4"},
      {test::KeyStr("a", 2, kTypeValue), test::KeyStr("a", 1, kTypeDeletion),
       test::KeyStr("b", 3, kTypeValue), test::KeyStr("c", 1, kTypeDeletion)},
      {"v2", "", "v3", ""}, 1 /*last_committed_seq*/,
      nullptr /*merge_operator*/, compaction_filter.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, CompactionFilterTimedPut) {
  // TODO(yuzhangyu): Add support for this type in compaction filter.
  // Type kTypeValuePreferredSeqno is not explicitly exposed in the compaction
  // filter API, so users can not operate on it through compaction filter API
  // to remove/purge/change value etc. But this type of entry can be impacted by
  // other entries' filter result, currently only kRemoveAndSkip type of result
  // can affect it.
  std::unique_ptr<CompactionFilter> compaction_filter(
      new FilterAllKeysCompactionFilter());
  RunTest({test::KeyStr("a", 2, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("v1")},
          {test::KeyStr("a", 2, kTypeValuePreferredSeqno)},
          {ValueWithPreferredSeqno("v1")}, 2 /*last_committed_seq*/,
          nullptr /*merge_operator*/, compaction_filter.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, CompactionFilterDeletion) {
  std::unique_ptr<CompactionFilter> compaction_filter(
      new FilterAllKeysCompactionFilter());
  RunTest(
      {test::KeyStr("a", 2, kTypeDeletion), test::KeyStr("a", 1, kTypeValue)},
      {"", "v1"},
      {test::KeyStr("a", 2, kTypeDeletion),
       test::KeyStr("a", 1, kTypeDeletion)},
      {"", ""}, 1 /*last_committed_seq*/, nullptr /*merge_operator*/,
      compaction_filter.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest,
       CompactionFilterPartialMerge) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  std::unique_ptr<CompactionFilter> compaction_filter(
      new FilterAllKeysCompactionFilter());
  RunTest({test::KeyStr("a", 3, kTypeMerge), test::KeyStr("a", 2, kTypeMerge),
           test::KeyStr("a", 1, kTypeMerge)},
          {"v3", "v2", "v1"}, {test::KeyStr("a", 3, kTypeMerge)}, {"v3"},
          2 /*last_committed_seq*/, merge_op.get(), compaction_filter.get());
}

TEST_F(CompactionIteratorWithSnapshotCheckerTest, CompactionFilterFullMerge) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  std::unique_ptr<CompactionFilter> compaction_filter(
      new FilterAllKeysCompactionFilter());
  RunTest(
      {test::KeyStr("a", 3, kTypeMerge), test::KeyStr("a", 2, kTypeMerge),
       test::KeyStr("a", 1, kTypeValue)},
      {"v3", "v2", "v1"},
      {test::KeyStr("a", 3, kTypeMerge), test::KeyStr("a", 1, kTypeDeletion)},
      {"v3", ""}, 2 /*last_committed_seq*/, merge_op.get(),
      compaction_filter.get());
}

// Tests how CompactionIterator work together with AllowIngestBehind.
class CompactionIteratorWithAllowIngestBehindTest
    : public CompactionIteratorTest {
 public:
  bool AllowIngestBehind() const override { return true; }
};

// When allow_ingest_behind is set, compaction iterator is not targeting
// the bottommost level since there is no guarantee there won't be further
// data ingested under the compaction output in future.
TEST_P(CompactionIteratorWithAllowIngestBehindTest,
       MergeBeforeFilterRetainsDelete) {
  if (GetParam()) {
    return;
  }
  test::MergeFilterTrace trace;
  test::RecordingMergeOperator merge(&trace);
  test::RecordingMergeFilter filter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace);
  filter.action_key = "a";
  filter.value_decision = CompactionFilter::Decision::kPurge;
  RunTest(
      {test::KeyStr("a", 4, kTypeMerge), test::KeyStr("a", 3, kTypeValue),
       test::KeyStr("b", 2, kTypeValue)},
      {"B", "A", "next"},
      {test::KeyStr("a", 4, kTypeDeletion), test::KeyStr("b", 2, kTypeValue)},
      {"", "next"}, kMaxSequenceNumber, &merge, &filter,
      /*bottommost_level=*/true, kMaxSequenceNumber,
      /*key_not_exists_beyond_output_level=*/true);
  ASSERT_EQ(
      (std::vector<std::string>{"full:a:AB", "value:a:AB", "value:b:next"}),
      trace.Events());
}

TEST_P(CompactionIteratorWithAllowIngestBehindTest, NoConvertToPutAtBottom) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  RunTest({test::KeyStr("a", 4, kTypeMerge), test::KeyStr("a", 3, kTypeMerge),
           test::KeyStr("a", 2, kTypeMerge), test::KeyStr("b", 1, kTypeValue)},
          {"a4", "a3", "a2", "b1"},
          {test::KeyStr("a", 4, kTypeMerge), test::KeyStr("b", 1, kTypeValue)},
          {"a2,a3,a4", "b1"}, kMaxSequenceNumber /*last_committed_seq*/,
          merge_op.get(), nullptr /*compaction_filter*/,
          true /*bottomost_level*/);
}

TEST_P(CompactionIteratorWithAllowIngestBehindTest,
       MergeToPutIfEncounteredPutAtBottom) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  RunTest({test::KeyStr("a", 4, kTypeMerge), test::KeyStr("a", 3, kTypeMerge),
           test::KeyStr("a", 2, kTypeValue), test::KeyStr("b", 1, kTypeValue)},
          {"a4", "a3", "a2", "b1"},
          {test::KeyStr("a", 4, kTypeValue), test::KeyStr("b", 1, kTypeValue)},
          {"a2,a3,a4", "b1"}, kMaxSequenceNumber /*last_committed_seq*/,
          merge_op.get(), nullptr /*compaction_filter*/,
          true /*bottomost_level*/);
}

INSTANTIATE_TEST_CASE_P(CompactionIteratorWithAllowIngestBehindTestInstance,
                        CompactionIteratorWithAllowIngestBehindTest,
                        testing::Values(true, false));

class CompactionIteratorTsGcTest : public CompactionIteratorTest {
 public:
  CompactionIteratorTsGcTest()
      : CompactionIteratorTest(test::BytewiseComparatorWithU64TsWrapper()) {}
};

TEST_P(CompactionIteratorTsGcTest,
       MissingBlobRepairChecksCachedTimestampErrorWhenDiscarded) {
  EnableMissingBlobRepair({});
  VectorIterator input({test::KeyStr("a", 5, kTypeBlobIndex)},
                       {BlobIndexForFile(10)});
  input.SeekToFirst();
  ASSERT_TRUE(input.Valid());
  MissingBlobRepairIterator repair(&input, repair_storage_.get(),
                                   cmp_->timestamp_size(),
                                   /*only_dropped_blob_files=*/false);
}

TEST_P(CompactionIteratorTsGcTest, MissingBlobRepairRespectsHistoryTrimming) {
  EnableMissingBlobRepair({20});
  VectorIterator input(
      {test::KeyStr(104, "a", 5, kTypeBlobIndex),
       test::KeyStr(103, "b", 4, kTypeBlobIndex),
       test::KeyStr(101, "c", 3, kTypeBlobIndex)},
      {BlobIndexForFile(10), BlobIndexForFile(10), BlobIndexForFile(20)},
      &icmp_);
  std::string trim_timestamp;
  PutFixed64(&trim_timestamp, 103);
  HistoryTrimmingIterator trimmed(&input, cmp_, trim_timestamp);
  MissingBlobRepairIterator repair(&trimmed, repair_storage_.get(),
                                   cmp_->timestamp_size(),
                                   /*only_dropped_blob_files=*/false);
  repair.SeekToFirst();
  ASSERT_OK(repair.status());
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(),
            test::KeyStr(103, "b", 4, kTypeDeletionWithTimestamp));
  ASSERT_TRUE(repair.IsRepairDeletion());
  repair.Next();
  ASSERT_OK(repair.status());
  ASSERT_TRUE(repair.Valid());
  ASSERT_EQ(repair.key(), test::KeyStr(101, "c", 3, kTypeBlobIndex));
  ASSERT_EQ(repair.value(), BlobIndexForFile(20));
  ASSERT_FALSE(repair.IsRepairDeletion());
  repair.Next();
  ASSERT_OK(repair.status());
  ASSERT_FALSE(repair.Valid());
}

TEST_P(CompactionIteratorTsGcTest, MissingBlobRepairPreservesTimestampHistory) {
  EnableMissingBlobRepair({});
  const std::vector<std::string> expected_keys = {
      test::KeyStr(103, "a", 5, kTypeDeletionWithTimestamp),
      test::KeyStr(101, "a", 3, kTypeValue)};
  const std::vector<std::string> expected_values = {"", "older"};
  RunTest({test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 3, kTypeValue)},
          {BlobIndexForFile(10), "older"}, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, true);
  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, true);
}

TEST_P(CompactionIteratorTsGcTest,
       MissingBlobRepairSingleDeletePreservesTimestampHistory) {
  EnableMissingBlobRepair({});
  const std::vector<std::string> expected_keys = {
      test::KeyStr(104, "a", 6, kTypeDeletionWithTimestamp),
      test::KeyStr(103, "a", 5, kTypeDeletionWithTimestamp),
      test::KeyStr(101, "a", 3, kTypeValue)};
  const std::vector<std::string> expected_values = {"", "", "older"};
  RunTest({test::KeyStr(104, "a", 6, kTypeSingleDeletion),
           test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 3, kTypeValue)},
          {"", BlobIndexForFile(10), "older"}, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, true);
  repair_enabled_ = false;
  RunTest(expected_keys, expected_values, expected_keys, expected_values,
          kMaxSequenceNumber, nullptr, nullptr, true);
}

TEST_P(CompactionIteratorTsGcTest, MissingBlobRepairRespectsHistoryGcFloor) {
  EnableMissingBlobRepair({});
  std::string history_low;
  PutFixed64(&history_low, 102);
  RunTest({test::KeyStr(104, "a", 6, kTypeSingleDeletion),
           test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 3, kTypeValue)},
          {"", BlobIndexForFile(10), "older"},
          {test::KeyStr(104, "a", 6, kTypeDeletionWithTimestamp),
           test::KeyStr(103, "a", 5, kTypeDeletionWithTimestamp),
           test::KeyStr(0, "a", 0, kTypeValue)},
          {"", "", "older"}, kMaxSequenceNumber, nullptr, nullptr, true,
          kMaxSequenceNumber, false, &history_low);
}

TEST_P(CompactionIteratorTsGcTest, HistoryGcKeepsScalarBlobTimestamp) {
  std::string history_low;
  PutFixed64(&history_low, 104);
  const std::string blob = BlobIndexForFile(20);
  RunTest({test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 3, kTypeValue),
           test::KeyStr(102, "b", 4, kTypeValue)},
          {blob, "older", "inline"},
          {test::KeyStr(103, "a", 0, kTypeBlobIndex),
           test::KeyStr(0, "b", 0, kTypeValue)},
          {blob, "inline"}, kMaxSequenceNumber, nullptr, nullptr, true,
          kMaxSequenceNumber, false, &history_low);
  ASSERT_EQ(c_iter_->iter_stats().num_blobs_read, 0);
}

TEST_P(CompactionIteratorTsGcTest, HistoryGcKeepsWideBlobTimestamp) {
  std::string history_low;
  PutFixed64(&history_low, 104);
  BlobIndex blob;
  ASSERT_OK(blob.DecodeFrom(BlobIndexForFile(20)));
  std::string entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", "inline"}, {"b", ""}}, {{1, blob}}, entity));
  std::string inline_entity;
  ASSERT_OK(WideColumnSerialization::Serialize(WideColumns{{"", "inline"}},
                                               inline_entity));
  RunTest({test::KeyStr(103, "a", 5, kTypeWideColumnEntity),
           test::KeyStr(101, "a", 3, kTypeValue),
           test::KeyStr(102, "b", 4, kTypeWideColumnEntity)},
          {entity, "older", inline_entity},
          {test::KeyStr(103, "a", 0, kTypeWideColumnEntity),
           test::KeyStr(0, "b", 0, kTypeWideColumnEntity)},
          {entity, inline_entity}, kMaxSequenceNumber, nullptr, nullptr, true,
          kMaxSequenceNumber, false, &history_low);
  ASSERT_EQ(c_iter_->iter_stats().num_blobs_read, 0);
}

TEST_P(CompactionIteratorTsGcTest, HistoryGcKeepsBlobSnapshotStripes) {
  AddSnapshot(4, 4);
  std::string history_low;
  PutFixed64(&history_low, 104);
  const std::string newer = BlobIndexForFile(10);
  const std::string older = BlobIndexForFile(20);
  RunTest({test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 3, kTypeBlobIndex),
           test::KeyStr(100, "a", 1, kTypeValue)},
          {newer, older, "oldest"},
          {test::KeyStr(103, "a", 5, kTypeBlobIndex),
           test::KeyStr(101, "a", 0, kTypeBlobIndex)},
          {newer, older}, kMaxSequenceNumber, nullptr, nullptr, true,
          kMaxSequenceNumber, false, &history_low);
  ASSERT_EQ(c_iter_->iter_stats().num_blobs_read, 0);
}

TEST_P(CompactionIteratorTsGcTest,
       MissingBlobRepairHistoryGcKeepsSurvivingBlobTimestamp) {
  EnableMissingBlobRepair({20});
  std::string history_low;
  PutFixed64(&history_low, 104);
  BlobIndex missing;
  BlobIndex healthy;
  ASSERT_OK(missing.DecodeFrom(BlobIndexForFile(10)));
  ASSERT_OK(healthy.DecodeFrom(BlobIndexForFile(20)));
  std::string blob_entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", ""}, {"b", ""}}, {{0, missing}, {1, healthy}},
      blob_entity));
  std::string inline_entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"", ""}, {"c", "inline"}}, {{0, missing}}, inline_entity));
  std::string repaired_blob_entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"b", ""}}, {{0, healthy}}, repaired_blob_entity));
  std::string repaired_inline_entity;
  ASSERT_OK(WideColumnSerialization::Serialize(WideColumns{{"c", "inline"}},
                                               repaired_inline_entity));
  RunTest({test::KeyStr(103, "a", 5, kTypeWideColumnEntity),
           test::KeyStr(102, "b", 4, kTypeWideColumnEntity),
           test::KeyStr(101, "c", 3, kTypeBlobIndex)},
          {blob_entity, inline_entity, BlobIndexForFile(10)},
          {test::KeyStr(103, "a", 0, kTypeWideColumnEntity),
           test::KeyStr(0, "b", 0, kTypeWideColumnEntity)},
          {repaired_blob_entity, repaired_inline_entity}, kMaxSequenceNumber,
          nullptr, nullptr, true, kMaxSequenceNumber, false, &history_low);
  ASSERT_EQ(c_iter_->iter_stats().num_blobs_read, 0);
}

TEST_P(CompactionIteratorTsGcTest, HistoryGcRejectsMalformedBlobIndex) {
  std::string history_low;
  PutFixed64(&history_low, 104);
  InitIterators({test::KeyStr(103, "a", 5, kTypeBlobIndex)}, {""}, {}, {}, 5,
                kMaxSequenceNumber, nullptr, nullptr, true, kMaxSequenceNumber,
                false, &history_low);
  c_iter_->SeekToFirst();
  ASSERT_FALSE(c_iter_->Valid());
  ASSERT_EQ(c_iter_->status().code(), Status::Code::kCorruption);
}

TEST_P(CompactionIteratorTsGcTest, NoKeyEligibleForGC) {
  constexpr char user_key[][2] = {{'a', '\0'}, {'b', '\0'}};
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key[0], /*seq=*/4, kTypeValue),
      test::KeyStr(/*ts=*/102, user_key[0], /*seq=*/3,
                   kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/104, user_key[1], /*seq=*/5, kTypeValue)};
  const std::vector<std::string> input_values = {"a3", "", "b2"};
  std::string full_history_ts_low;
  // All keys' timestamps are newer than or equal to 102, thus none of them
  // will be eligible for GC.
  PutFixed64(&full_history_ts_low, 102);
  const std::vector<std::string>& expected_keys = input_keys;
  const std::vector<std::string>& expected_values = input_values;
  const std::vector<std::pair<bool, bool>> params = {
      {false, false}, {false, true}, {true, true}};
  for (const std::pair<bool, bool>& param : params) {
    const bool bottommost_level = param.first;
    const bool key_not_exists_beyond_output_level = param.second;
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            bottommost_level,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            key_not_exists_beyond_output_level, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, NoMergeEligibleForGc) {
  constexpr char user_key[] = "a";
  const std::vector<std::string> input_keys = {
      test::KeyStr(10002, user_key, 102, kTypeMerge),
      test::KeyStr(10001, user_key, 101, kTypeMerge),
      test::KeyStr(10000, user_key, 100, kTypeValue)};
  const std::vector<std::string> input_values = {"2", "1", "a0"};
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendTESTOperator();
  const std::vector<std::string>& expected_keys = input_keys;
  const std::vector<std::string>& expected_values = input_values;
  const std::vector<std::pair<bool, bool>> params = {
      {false, false}, {false, true}, {true, true}};
  for (const auto& param : params) {
    const bool bottommost_level = param.first;
    const bool key_not_exists_beyond_output_level = param.second;
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(),
            /*compaction_filter=*/nullptr, bottommost_level,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            key_not_exists_beyond_output_level,
            /*full_history_ts_low=*/nullptr);
  }
}

TEST_P(CompactionIteratorTsGcTest, AllKeysOlderThanThreshold) {
  constexpr char user_key[][2] = {{'a', '\0'}, {'b', '\0'}};
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key[0], /*seq=*/4,
                   kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/102, user_key[0], /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/101, user_key[0], /*seq=*/2, kTypeValue),
      test::KeyStr(/*ts=*/104, user_key[1], /*seq=*/5, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "a1", "b5"};
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, std::numeric_limits<uint64_t>::max());
  {
    // With a snapshot at seq 3, both the deletion marker and the key at 3 must
    // be preserved.
    AddSnapshot(3);
    const std::vector<std::string> expected_keys = {
        input_keys[0], input_keys[1], input_keys[3]};
    const std::vector<std::string> expected_values = {"", "a2", "b5"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
    ClearSnapshots();
  }
  {
    // No snapshot, the deletion marker should be preserved because the user
    // key may appear beyond output level.
    const std::vector<std::string> expected_keys = {input_keys[0],
                                                    input_keys[3]};
    const std::vector<std::string> expected_values = {"", "b5"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }
  {
    // No snapshot, the deletion marker can be dropped because the user key
    // does not appear in higher levels.
    const std::vector<std::string> expected_keys = {input_keys[3]};
    const std::vector<std::string> expected_values = {"b5"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/true, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, SomeMergesOlderThanThreshold) {
  constexpr char user_key[][2] = {"a", "f"};
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/25000, user_key[0], /*seq=*/2500, kTypeMerge),
      test::KeyStr(/*ts=*/19000, user_key[0], /*seq=*/2300, kTypeMerge),
      test::KeyStr(/*ts=*/18000, user_key[0], /*seq=*/1800, kTypeMerge),
      test::KeyStr(/*ts=*/16000, user_key[0], /*seq=*/1600, kTypeValue),
      test::KeyStr(/*ts=*/19000, user_key[1], /*seq=*/2000, kTypeMerge),
      test::KeyStr(/*ts=*/17000, user_key[1], /*seq=*/1700, kTypeMerge),
      test::KeyStr(/*ts=*/15000, user_key[1], /*seq=*/1600,
                   kTypeDeletionWithTimestamp)};
  const std::vector<std::string> input_values = {"25", "19", "18", "16",
                                                 "19", "17", ""};
  // StringAppendTESTOperator cannot do a partial merge, so MergeUntil() leaves
  // operands that it cannot fully merge as they are. StringAppendOperator can,
  // so it also covers the partial merge path. Both must give the same output.
  const std::shared_ptr<MergeOperator> merge_ops[] = {
      MergeOperators::CreateStringAppendTESTOperator(),
      MergeOperators::CreateStringAppendOperator()};
  for (const auto& merge_op : merge_ops) {
    SCOPED_TRACE(merge_op->Name());
    std::string full_history_ts_low;
    PutFixed64(&full_history_ts_low, 20000);

    const std::vector<std::pair<bool, bool>> params = {
        {false, false}, {false, true}, {true, true}};

    {
      AddSnapshot(1600);
      AddSnapshot(1900);
      const std::vector<std::string> expected_keys = {
          test::KeyStr(/*ts=*/25000, user_key[0], /*seq=*/2500, kTypeMerge),
          test::KeyStr(/*ts=*/19000, user_key[0], /*seq=*/2300, kTypeMerge),
          test::KeyStr(/*ts=*/18000, user_key[0], /*seq=*/1800, kTypeMerge),
          test::KeyStr(/*ts=*/16000, user_key[0], /*seq=*/1600, kTypeValue),
          test::KeyStr(/*ts=*/19000, user_key[1], /*seq=*/2000, kTypeMerge),
          test::KeyStr(/*ts=*/17000, user_key[1], /*seq=*/1700, kTypeMerge),
          test::KeyStr(/*ts=*/15000, user_key[1], /*seq=*/1600,
                       kTypeDeletionWithTimestamp)};
      const std::vector<std::string> expected_values = {"25", "19", "18", "16",
                                                        "19", "17", ""};
      for (const auto& param : params) {
        const bool bottommost_level = param.first;
        const bool key_not_exists_beyond_output_level = param.second;
        auto expected_keys_copy = expected_keys;
        auto expected_values_copy = expected_values;
        if (bottommost_level || key_not_exists_beyond_output_level) {
          // the kTypeDeletionWithTimestamp will be dropped
          expected_keys_copy.pop_back();
          expected_values_copy.pop_back();
          if (bottommost_level) {
            // seq zero
            expected_keys_copy[3] =
                test::KeyStr(/*ts=*/0, user_key[0], /*seq=*/0, kTypeValue);
          }
        }
        RunTest(input_keys, input_values, expected_keys_copy,
                expected_values_copy,
                /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(),
                /*compaction_filter=*/nullptr, bottommost_level,
                /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
                key_not_exists_beyond_output_level, &full_history_ts_low);
      }
      ClearSnapshots();
    }

    // No snapshots. The merge operand of "a" at 25000 is not eligible for GC,
    // so it stays separate: a read at a timestamp from 20000 to 24999 must see
    // only the older versions. The older versions of "a", which are all below
    // full_history_ts_low, are combined into one value.
    {
      const std::vector<std::string> expected_keys = {
          test::KeyStr(/*ts=*/25000, user_key[0], /*seq=*/2500, kTypeMerge),
          test::KeyStr(/*ts=*/19000, user_key[0], /*seq=*/2300, kTypeValue),
          test::KeyStr(/*ts=*/19000, user_key[1], /*seq=*/2000, kTypeValue)};
      const std::vector<std::string> expected_values = {"25", "16,18,19",
                                                        "17,19"};
      for (const auto& param : params) {
        const bool bottommost_level = param.first;
        const bool key_not_exists_beyond_output_level = param.second;
        auto expected_keys_copy = expected_keys;
        if (bottommost_level) {
          expected_keys_copy[1] =
              test::KeyStr(/*ts=*/0, user_key[0], /*seq=*/0, kTypeValue);
          expected_keys_copy[2] =
              test::KeyStr(/*ts=*/0, user_key[1], /*seq=*/0, kTypeValue);
        }
        RunTest(input_keys, input_values, expected_keys_copy, expected_values,
                /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(),
                /*compaction_filter=*/nullptr, bottommost_level,
                /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
                key_not_exists_beyond_output_level, &full_history_ts_low);
      }
    }
  }
}

// A compaction filter removes the newest merge operand of "a" (at 25000), which
// is not eligible for GC with full_history_ts_low 20000. The older operand (at
// 19000) must keep its own timestamp: a read at a timestamp from 20000 to 24999
// must still see "19". It must not be written out with the timestamp of the
// removed operand.
TEST_P(CompactionIteratorTsGcTest, FilterRemovesNewestMergeAboveThreshold) {
  class RemoveValueFilter : public CompactionFilter {
   public:
    Decision FilterV2(int /*level*/, const Slice& /*key*/, ValueType /*type*/,
                      const Slice& existing_value, std::string* /*new_value*/,
                      std::string* /*skip_until*/) const override {
      return existing_value == "25" ? Decision::kRemove : Decision::kKeep;
    }
    const char* Name() const override { return "RemoveValueFilter"; }
  };
  RemoveValueFilter filter;
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendOperator();
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, 20000);
  RunTest({test::KeyStr(/*ts=*/25000, "a", /*seq=*/2500, kTypeMerge),
           test::KeyStr(/*ts=*/19000, "a", /*seq=*/1900, kTypeMerge)},
          {"25", "19"},
          {test::KeyStr(/*ts=*/19000, "a", /*seq=*/1900, kTypeMerge)}, {"19"},
          /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(), &filter,
          /*bottommost_level=*/false,
          /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
          /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
}

// MergeHelper::MergeUntil() decides whether it may do a full merge (with no
// base value) at the bottommost level from the timestamps of the current user
// key only. The next user key must not change that decision. In both cases
// below full_history_ts_low is 20000 and there are no snapshots.
TEST_P(CompactionIteratorTsGcTest, FullMergeDependsOnCurrentKeyOnly) {
  std::shared_ptr<MergeOperator> merge_op =
      MergeOperators::CreateStringAppendTESTOperator();
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, 20000);

  // The operands of "a" are both below full_history_ts_low. This is the
  // bottommost level and the loop reaches the next user key "b", so
  // MergeUntil() knows it has seen the whole history of "a" and combines the
  // operands into a value. The key "b" is above full_history_ts_low and is kept
  // as it is.
  {
    const std::vector<std::string> input_keys = {
        test::KeyStr(/*ts=*/19000, "a", /*seq=*/1900, kTypeMerge),
        test::KeyStr(/*ts=*/18000, "a", /*seq=*/1800, kTypeMerge),
        test::KeyStr(/*ts=*/25000, "b", /*seq=*/2500, kTypeValue)};
    const std::vector<std::string> input_values = {"19", "18", "v"};
    const std::vector<std::string> expected_keys = {
        test::KeyStr(/*ts=*/0, "a", /*seq=*/0, kTypeValue),
        test::KeyStr(/*ts=*/25000, "b", /*seq=*/2500, kTypeValue)};
    const std::vector<std::string> expected_values = {"18,19", "v"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(),
            /*compaction_filter=*/nullptr, /*bottommost_level=*/true,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }

  // The only operand of "a" is above full_history_ts_low, so it is not eligible
  // for GC and stays a merge operand. The next key "b" is below
  // full_history_ts_low.
  {
    const std::vector<std::string> input_keys = {
        test::KeyStr(/*ts=*/25000, "a", /*seq=*/2500, kTypeMerge),
        test::KeyStr(/*ts=*/19000, "b", /*seq=*/1900, kTypeValue)};
    const std::vector<std::string> input_values = {"25", "v"};
    const std::vector<std::string> expected_keys = {
        test::KeyStr(/*ts=*/25000, "a", /*seq=*/2500, kTypeMerge),
        test::KeyStr(/*ts=*/0, "b", /*seq=*/0, kTypeValue)};
    const std::vector<std::string> expected_values = {"25", "v"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber, merge_op.get(),
            /*compaction_filter=*/nullptr, /*bottommost_level=*/true,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, NewHidesOldSameSnapshot) {
  constexpr char user_key[] = "a";
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key, /*seq=*/4, kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/102, user_key, /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/101, user_key, /*seq=*/2, kTypeValue),
      test::KeyStr(/*ts=*/100, user_key, /*seq=*/1, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "a1", "a0"};
  {
    std::string full_history_ts_low;
    // Keys whose timestamps larger than or equal to 102 will be preserved.
    PutFixed64(&full_history_ts_low, 102);
    const std::vector<std::string> expected_keys = {
        input_keys[0], input_keys[1], input_keys[2]};
    const std::vector<std::string> expected_values = {"", input_values[1],
                                                      input_values[2]};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, DropTombstones) {
  constexpr char user_key[] = "a";
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key, /*seq=*/4, kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/102, user_key, /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/101, user_key, /*seq=*/2, kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/100, user_key, /*seq=*/1, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "", "a0"};
  const std::vector<std::string> expected_keys = {input_keys[0], input_keys[1]};
  const std::vector<std::string> expected_values = {"", "a2"};

  // Take a snapshot at seq 2.
  AddSnapshot(2);

  {
    // Non-bottommost level, but key does not exist beyond output level.
    std::string full_history_ts_low;
    PutFixed64(&full_history_ts_low, 102);
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/true, &full_history_ts_low);
  }
  {
    // Bottommost level
    std::string full_history_ts_low;
    PutFixed64(&full_history_ts_low, 102);
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/true,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, RewriteTs) {
  constexpr char user_key[] = "a";
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key, /*seq=*/4, kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/102, user_key, /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/101, user_key, /*seq=*/2, kTypeDeletionWithTimestamp),
      test::KeyStr(/*ts=*/100, user_key, /*seq=*/1, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "", "a0"};
  const std::vector<std::string> expected_keys = {
      input_keys[0], input_keys[1], input_keys[2],
      test::KeyStr(/*ts=*/0, user_key, /*seq=*/0, kTypeValue)};
  const std::vector<std::string> expected_values = {"", "a2", "", "a0"};

  AddSnapshot(1);
  AddSnapshot(2);

  {
    // Bottommost level and need to rewrite both ts and seq.
    std::string full_history_ts_low;
    PutFixed64(&full_history_ts_low, 102);
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/true,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/true, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, SingleDeleteNoKeyEligibleForGC) {
  constexpr char user_key[][2] = {{'a', '\0'}, {'b', '\0'}};
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/104, user_key[0], /*seq=*/4, kTypeSingleDeletion),
      test::KeyStr(/*ts=*/103, user_key[0], /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/102, user_key[1], /*seq=*/2, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a3", "b2"};
  std::string full_history_ts_low;
  // All keys' timestamps are newer than or equal to 102, thus none of them
  // will be eligible for GC.
  PutFixed64(&full_history_ts_low, 102);
  const std::vector<std::string>& expected_keys = input_keys;
  const std::vector<std::string>& expected_values = input_values;
  const std::vector<std::pair<bool, bool>> params = {
      {false, false}, {false, true}, {true, true}};
  for (const std::pair<bool, bool>& param : params) {
    const bool bottommost_level = param.first;
    const bool key_not_exists_beyond_output_level = param.second;
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            bottommost_level,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            key_not_exists_beyond_output_level, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, SingleDeleteDropTombstones) {
  constexpr char user_key[] = "a";
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key, /*seq=*/4, kTypeSingleDeletion),
      test::KeyStr(/*ts=*/102, user_key, /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/101, user_key, /*seq=*/2, kTypeSingleDeletion),
      test::KeyStr(/*ts=*/100, user_key, /*seq=*/1, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "", "a0"};
  const std::vector<std::string> expected_keys = {input_keys[0], input_keys[1]};
  const std::vector<std::string> expected_values = {"", "a2"};

  // Take a snapshot at seq 2.
  AddSnapshot(2);
  {
    const std::vector<std::pair<bool, bool>> params = {
        {false, false}, {false, true}, {true, true}};
    for (const std::pair<bool, bool>& param : params) {
      const bool bottommost_level = param.first;
      const bool key_not_exists_beyond_output_level = param.second;
      std::string full_history_ts_low;
      PutFixed64(&full_history_ts_low, 102);
      RunTest(input_keys, input_values, expected_keys, expected_values,
              /*last_committed_seq=*/kMaxSequenceNumber,
              /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
              bottommost_level,
              /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
              key_not_exists_beyond_output_level, &full_history_ts_low);
    }
  }
}

TEST_P(CompactionIteratorTsGcTest, SingleDeleteAllKeysOlderThanThreshold) {
  constexpr char user_key[][2] = {{'a', '\0'}, {'b', '\0'}};
  const std::vector<std::string> input_keys = {
      test::KeyStr(/*ts=*/103, user_key[0], /*seq=*/4, kTypeSingleDeletion),
      test::KeyStr(/*ts=*/102, user_key[0], /*seq=*/3, kTypeValue),
      test::KeyStr(/*ts=*/104, user_key[1], /*seq=*/5, kTypeValue)};
  const std::vector<std::string> input_values = {"", "a2", "b5"};
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, std::numeric_limits<uint64_t>::max());
  {
    // With a snapshot at seq 3, both the deletion marker and the key at 3 must
    // be preserved.
    AddSnapshot(3);
    const std::vector<std::string> expected_keys = {
        input_keys[0], input_keys[1], input_keys[2]};
    const std::vector<std::string> expected_values = {"", "a2", "b5"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
    ClearSnapshots();
  }
  {
    // No snapshot.
    const std::vector<std::string> expected_keys = {input_keys[2]};
    const std::vector<std::string> expected_values = {"b5"};
    RunTest(input_keys, input_values, expected_keys, expected_values,
            /*last_committed_seq=*/kMaxSequenceNumber,
            /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
            /*bottommost_level=*/false,
            /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
            /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
  }
}

TEST_P(CompactionIteratorTsGcTest, ZeroSeqOfKeyAndSnapshot) {
  AddSnapshot(0);
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, std::numeric_limits<uint64_t>::max());
  const std::vector<std::string> input_keys = {
      test::KeyStr(101, "a", 0, kTypeValue),
      test::KeyStr(102, "b", 0, kTypeValue)};
  const std::vector<std::string> input_values = {"a1", "b1"};
  RunTest(input_keys, input_values, input_keys, input_values,
          /*last_committed_seq=*/kMaxSequenceNumber,
          /*merge_operator=*/nullptr, /*compaction_filter=*/nullptr,
          /*bottommost_level=*/false,
          /*earliest_write_conflict_snapshot=*/kMaxSequenceNumber,
          /*key_not_exists_beyond_output_level=*/false, &full_history_ts_low);
}

INSTANTIATE_TEST_CASE_P(CompactionIteratorTsGcTestInstance,
                        CompactionIteratorTsGcTest,
                        testing::Values(true, false));

// Test fixture for wide column entity blob extraction tests
class WideColumnEntityBlobExtractionTest : public testing::Test {
 public:
  WideColumnEntityBlobExtractionTest() {
    mock_env_.reset(MockEnv::Create(Env::Default()));
    fs_ = mock_env_->GetFileSystem().get();
  }

  void SetUp() override {
    blob_file_paths_.clear();
    blob_file_additions_.clear();
    next_file_number_ = 2;
  }

  uint64_t GetNextFileNumber() { return next_file_number_++; }

  // Helper to create a serialized wide column entity
  std::string CreateEntity(const WideColumns& columns) {
    std::string entity;
    EXPECT_OK(WideColumnSerialization::Serialize(columns, entity));
    return entity;
  }

  // Run compaction iterator with blob file builder enabled
  void RunCompactionWithBlobExtraction(
      const std::vector<std::string>& input_keys,
      const std::vector<std::string>& input_values, uint64_t min_blob_size,
      std::vector<std::string>* output_keys,
      std::vector<std::string>* output_values) {
    // Set up options with blob files enabled
    Options options;
    options.cf_paths.emplace_back(
        test::PerThreadDBPath(mock_env_.get(),
                              "WideColumnEntityBlobExtractionTest"),
        0);
    options.enable_blob_files = true;
    options.min_blob_size = min_blob_size;
    options.env = mock_env_.get();

    ImmutableOptions immutable_options(options);
    MutableCFOptions mutable_cf_options(options);

    constexpr int job_id = 1;
    constexpr uint32_t column_family_id = 0;
    constexpr char column_family_name[] = "default";
    constexpr Env::WriteLifeTimeHint write_hint = Env::WLTH_MEDIUM;

    FileOptions file_options;
    WriteOptions write_options;

    BlobFileBuilder blob_file_builder(
        [this]() { return GetNextFileNumber(); }, fs_, &immutable_options,
        &mutable_cf_options, &file_options, &write_options, "" /*db_id*/,
        "" /*db_session_id*/, job_id, column_family_id, column_family_name,
        write_hint, nullptr /*IOTracer*/,
        nullptr /*BlobFileCompletionCallback*/, BlobFileCreationReason::kFlush,
        immutable_options.cf_paths.front().path, &blob_file_paths_,
        &blob_file_additions_);

    // Set up the input iterator
    const Comparator* cmp = BytewiseComparator();
    InternalKeyComparator icmp(cmp);
    std::vector<SequenceNumber> snapshots;

    std::unique_ptr<VectorIterator> iter(
        new VectorIterator(input_keys, input_values, &icmp));

    std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
        new CompactionRangeDelAggregator(&icmp, snapshots));

    std::atomic<bool> shutting_down{false};
    const std::atomic<bool> manual_compaction_canceled{false};

    MergeHelper merge_helper(
        Env::Default(), cmp, nullptr /*merge_op*/, nullptr /*filter*/,
        CompactionFilter::MergeOrder::kFilterBeforeMerge,
        nullptr /*db_options*/, false, 0 /*latest_snapshot*/,
        nullptr /*snapshot_checker*/, 0 /*level*/, nullptr /*statistics*/,
        &shutting_down);

    iter->SeekToFirst();
    CompactionIterator c_iter(
        iter.get(), cmp, &merge_helper, kMaxSequenceNumber, &snapshots,
        kMaxSequenceNumber /*earliest_snapshot*/,
        kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
        kMaxSequenceNumber /*job_snapshot*/, nullptr /*snapshot_checker*/,
        Env::Default(), false /*report_detailed_time*/, range_del_agg.get(),
        &blob_file_builder, true /*allow_data_in_errors*/,
        true /*enforce_single_del_contracts*/, manual_compaction_canceled,
        nullptr /*compaction*/, false /*must_count_input_entries*/,
        nullptr /*compaction_filter*/, &shutting_down);

    c_iter.SeekToFirst();
    while (c_iter.Valid()) {
      ASSERT_OK(c_iter.status());
      output_keys->push_back(c_iter.key().ToString());
      output_values->push_back(c_iter.value().ToString());
      c_iter.Next();
    }
    ASSERT_OK(c_iter.status());

    ASSERT_OK(blob_file_builder.Finish());
  }

  std::unique_ptr<Env> mock_env_;
  FileSystem* fs_;
  std::vector<std::string> blob_file_paths_;
  std::vector<BlobFileAddition> blob_file_additions_;
  uint64_t next_file_number_ = 2;
};

// Test extracting a single large column to blob
TEST_F(WideColumnEntityBlobExtractionTest,
       WideColumnEntityBlobExtractionSingleColumn) {
  // Create an entity with one column larger than min_blob_size
  const std::string large_value(1000, 'x');  // 1000 bytes
  WideColumns columns{{"col1", large_value}};
  std::string entity = CreateEntity(columns);

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // min_blob_size = 100, so the 1000-byte column should be extracted
  RunCompactionWithBlobExtraction(input_keys, input_values, 100, &output_keys,
                                  &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Verify the key is still a wide column entity
  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(kTypeWideColumnEntity, ikey.type);

  // Verify the value has blob columns
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns));

  // The large column should now be a blob reference
  ASSERT_EQ(1, blob_columns.size());
  ASSERT_EQ(0, blob_columns[0].first);  // Column index 0

  // Verify blob index is valid
  const BlobIndex& blob_idx = blob_columns[0].second;
  ASSERT_FALSE(blob_idx.IsInlined());
  ASSERT_EQ(large_value.size(), blob_idx.size());

  // Verify blob file was created
  ASSERT_EQ(1, blob_file_additions_.size());
}

// Test extracting multiple large columns to blobs
TEST_F(WideColumnEntityBlobExtractionTest,
       WideColumnEntityBlobExtractionMultipleColumns) {
  // Create an entity with multiple large columns
  const std::string large_value1(500, 'a');
  const std::string large_value2(600, 'b');
  const std::string large_value3(700, 'c');
  WideColumns columns{
      {"col1", large_value1}, {"col2", large_value2}, {"col3", large_value3}};
  std::string entity = CreateEntity(columns);

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // min_blob_size = 100, all columns should be extracted
  RunCompactionWithBlobExtraction(input_keys, input_values, 100, &output_keys,
                                  &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Verify the value has all columns as blob references
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns));

  // All three columns should be blob references
  ASSERT_EQ(3, blob_columns.size());

  // Verify the blob indices
  ASSERT_EQ(0, blob_columns[0].first);
  ASSERT_EQ(large_value1.size(), blob_columns[0].second.size());
  ASSERT_EQ(1, blob_columns[1].first);
  ASSERT_EQ(large_value2.size(), blob_columns[1].second.size());
  ASSERT_EQ(2, blob_columns[2].first);
  ASSERT_EQ(large_value3.size(), blob_columns[2].second.size());
}

// Test that columns below min_blob_size are not extracted
TEST_F(WideColumnEntityBlobExtractionTest,
       WideColumnEntityNoExtractionBelowThreshold) {
  // Create an entity with columns smaller than min_blob_size
  const std::string small_value1(50, 'x');
  const std::string small_value2(80, 'y');
  WideColumns columns{{"col1", small_value1}, {"col2", small_value2}};
  std::string entity = CreateEntity(columns);

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // min_blob_size = 100, no columns should be extracted
  RunCompactionWithBlobExtraction(input_keys, input_values, 100, &output_keys,
                                  &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Since no columns were extracted, the entity should remain unchanged
  // (version 1 format, no blob columns)
  ASSERT_EQ(entity, output_values[0]);

  // No blob files should be created
  ASSERT_EQ(0, blob_file_additions_.size());
}

// Test entity with some columns above and some below threshold
TEST_F(WideColumnEntityBlobExtractionTest, WideColumnEntityMixedSizes) {
  // Create an entity with mixed-size columns
  // Note: columns must be in sorted order by name
  const std::string large_value(200, 'l');  // Above threshold
  const std::string small_value(50, 's');   // Below threshold
  WideColumns columns{{"large_col", large_value}, {"small_col", small_value}};
  std::string entity = CreateEntity(columns);

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // min_blob_size = 100, only large_col should be extracted
  RunCompactionWithBlobExtraction(input_keys, input_values, 100, &output_keys,
                                  &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Verify the value has one blob column
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns));

  // Only the large column should be a blob reference
  ASSERT_EQ(1, blob_columns.size());
  ASSERT_EQ(0, blob_columns[0].first);  // Column index 0 (large_col)
  ASSERT_EQ(large_value.size(), blob_columns[0].second.size());

  // The small column should still be inline
  ASSERT_EQ(2, output_columns.size());
  ASSERT_EQ("large_col", output_columns[0].name().ToString());
  ASSERT_EQ("small_col", output_columns[1].name().ToString());
  ASSERT_EQ(small_value, output_columns[1].value().ToString());
}

// Test extracting the default column (empty column name) to blob
TEST_F(WideColumnEntityBlobExtractionTest,
       WideColumnEntityDefaultColumnBlobExtraction) {
  // Create an entity with the default column (empty name) that is large
  const std::string large_default_value(500, 'd');
  const std::string regular_value(30, 'r');
  WideColumns columns{
      {kDefaultWideColumnName, large_default_value},  // Default column
      {"regular", regular_value}};
  std::string entity = CreateEntity(columns);

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // min_blob_size = 100, only the default column should be extracted
  RunCompactionWithBlobExtraction(input_keys, input_values, 100, &output_keys,
                                  &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Verify the value has blob columns
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns));

  // The default column should be a blob reference
  ASSERT_EQ(1, blob_columns.size());
  ASSERT_EQ(0, blob_columns[0].first);  // Column index 0 (default column)
  ASSERT_EQ(large_default_value.size(), blob_columns[0].second.size());

  // Verify the default column name is preserved
  ASSERT_EQ(2, output_columns.size());
  ASSERT_EQ(kDefaultWideColumnName, output_columns[0].name());

  // The regular column should still be inline
  ASSERT_EQ("regular", output_columns[1].name().ToString());
  ASSERT_EQ(regular_value, output_columns[1].value().ToString());
}

// Mock BlobFetcher for testing blob GC without a real Version
class MockBlobFetcher : public BlobFetcher {
 public:
  MockBlobFetcher() = default;

  using BlobFetcher::FetchBlob;

  Status FetchBlob(const Slice& /* user_key */, const BlobIndex& blob_index,
                   FilePrefetchBuffer* /* prefetch_buffer */,
                   PinnableSlice* blob_value,
                   uint64_t* bytes_read) const override {
    auto it = blob_data_.find(
        std::make_pair(blob_index.file_number(), blob_index.offset()));
    if (it == blob_data_.end()) {
      return Status::NotFound("Blob not found in mock");
    }
    blob_value->Reset();
    blob_value->PinSelf(it->second);
    if (bytes_read) {
      *bytes_read = it->second.size();
    }
    return Status::OK();
  }

  const ReadOptions& read_options() const override { return read_options_; }

  void AddBlob(uint64_t file_number, uint64_t offset,
               const std::string& value) {
    blob_data_[std::make_pair(file_number, offset)] = value;
  }

 private:
  std::map<std::pair<uint64_t, uint64_t>, std::string> blob_data_;
  ReadOptions read_options_;
};

// FakeCompaction that supports blob garbage collection
class FakeCompactionWithBlobGC : public CompactionIterator::CompactionProxy {
 public:
  int level() const override { return 0; }

  bool KeyNotExistsBeyondOutputLevel(
      const Slice& /*user_key*/,
      std::vector<size_t>* /*level_ptrs*/) const override {
    return is_bottommost_level;
  }

  bool bottommost_level() const override { return is_bottommost_level; }

  int number_levels() const override { return 1; }

  Slice GetLargestUserKey() const override {
    return "\xff\xff\xff\xff\xff\xff\xff\xff\xff";
  }

  bool allow_ingest_behind() const override { return false; }

  bool allow_mmap_reads() const override { return false; }

  bool enable_blob_garbage_collection() const override {
    return enable_blob_gc_;
  }

  double blob_garbage_collection_age_cutoff() const override {
    return blob_gc_age_cutoff_;
  }

  uint64_t blob_compaction_readahead_size() const override { return 0; }

  const Version* input_version() const override { return nullptr; }

  bool DoesInputReferenceBlobFiles() const override { return true; }

  const Compaction* real_compaction() const override { return nullptr; }

  bool SupportsPerKeyPlacement() const override { return false; }

  bool is_bottommost_level = true;
  // Note: enable_blob_gc_ must be false when input_version() returns nullptr
  // because ComputeBlobGarbageCollectionCutoffFileNumber asserts that version
  // is not null when blob GC is enabled. Without a real Version, we cannot
  // test the full blob GC flow, but we can test that entities with blob
  // indices pass through correctly.
  // NOTE: Integration tests for entity blob GC with a real Version exist in
  // db_wide_basic_test.cc (CompactionFilterWithBlobGC test).
  bool enable_blob_gc_ = false;
  double blob_gc_age_cutoff_ = 1.0;
};

// Test fixture for wide column entity blob GC tests
class WideColumnEntityBlobGCTest : public testing::Test {
 public:
  WideColumnEntityBlobGCTest() {
    mock_env_.reset(MockEnv::Create(Env::Default()));
    fs_ = mock_env_->GetFileSystem().get();
  }

  void SetUp() override {
    blob_file_paths_.clear();
    blob_file_additions_.clear();
    next_file_number_ = 2;
    mock_blob_fetcher_ = std::make_unique<MockBlobFetcher>();
  }

  uint64_t GetNextFileNumber() { return next_file_number_++; }

  // Helper to create a serialized entity with blob indices (version 2 format)
  std::string CreateEntityWithBlobIndices(
      const std::vector<std::pair<std::string, std::string>>& columns,
      const std::vector<std::tuple<size_t, uint64_t, uint64_t, uint64_t>>&
          blob_info) {
    // blob_info: vector of (column_index, file_number, offset, size)
    std::vector<std::pair<size_t, BlobIndex>> blob_columns;

    for (const auto& info : blob_info) {
      size_t col_idx = std::get<0>(info);
      uint64_t file_number = std::get<1>(info);
      uint64_t offset = std::get<2>(info);
      uint64_t size = std::get<3>(info);

      std::string blob_index_str;
      BlobIndex::EncodeBlob(&blob_index_str, file_number, offset, size,
                            kNoCompression);

      BlobIndex blob_idx;
      Slice blob_slice(blob_index_str);
      Status s = blob_idx.DecodeFrom(blob_slice);
      EXPECT_OK(s);

      blob_columns.emplace_back(col_idx, blob_idx);
    }

    std::string output;
    Status s =
        WideColumnSerialization::SerializeV2(columns, blob_columns, output);
    EXPECT_OK(s);
    return output;
  }

  // Run compaction with blob GC enabled
  void RunCompactionWithBlobGC(
      const std::vector<std::string>& input_keys,
      const std::vector<std::string>& input_values,
      uint64_t gc_cutoff_file_number, uint64_t min_blob_size,
      std::vector<std::string>* output_keys,
      std::vector<std::string>* output_values,
      const CompactionFilter* compaction_filter = nullptr) {
    // Set up options with blob files enabled
    Options options;
    options.cf_paths.emplace_back(
        test::PerThreadDBPath(mock_env_.get(), "WideColumnEntityBlobGCTest"),
        0);
    options.enable_blob_files = true;
    options.min_blob_size = min_blob_size;
    options.env = mock_env_.get();
    options.enable_blob_garbage_collection = true;
    options.blob_garbage_collection_age_cutoff = 1.0;

    ImmutableOptions immutable_options(options);
    MutableCFOptions mutable_cf_options(options);

    constexpr int job_id = 1;
    constexpr uint32_t column_family_id = 0;
    constexpr char column_family_name[] = "default";
    constexpr Env::WriteLifeTimeHint write_hint = Env::WLTH_MEDIUM;

    FileOptions file_options;
    WriteOptions write_options;

    std::unique_ptr<BlobFileBuilder> blob_file_builder;
    if (min_blob_size < std::numeric_limits<uint64_t>::max()) {
      blob_file_builder = std::make_unique<BlobFileBuilder>(
          [this]() { return GetNextFileNumber(); }, fs_, &immutable_options,
          &mutable_cf_options, &file_options, &write_options, "" /*db_id*/,
          "" /*db_session_id*/, job_id, column_family_id, column_family_name,
          write_hint, nullptr /*IOTracer*/,
          nullptr /*BlobFileCompletionCallback*/,
          BlobFileCreationReason::kCompaction,
          immutable_options.cf_paths.front().path, &blob_file_paths_,
          &blob_file_additions_);
    }

    // Set up the input iterator
    const Comparator* cmp = BytewiseComparator();
    InternalKeyComparator icmp(cmp);
    std::vector<SequenceNumber> snapshots;

    std::unique_ptr<VectorIterator> iter(
        new VectorIterator(input_keys, input_values, &icmp));

    std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
        new CompactionRangeDelAggregator(&icmp, snapshots));

    std::atomic<bool> shutting_down{false};
    const std::atomic<bool> manual_compaction_canceled{false};

    MergeHelper merge_helper(
        Env::Default(), cmp, nullptr /*merge_op*/, nullptr /*filter*/,
        CompactionFilter::MergeOrder::kFilterBeforeMerge,
        nullptr /*db_options*/, false, 0 /*latest_snapshot*/,
        nullptr /*snapshot_checker*/, 0 /*level*/, nullptr /*statistics*/,
        &shutting_down);

    // Create compaction proxy. Note: blob GC is disabled since we don't have
    // a real Version object. These tests verify that entities with blob indices
    // (version 2 format) pass through the compaction iterator correctly.
    auto fake_compaction = std::make_unique<FakeCompactionWithBlobGC>();

    iter->SeekToFirst();

    CompactionIterator c_iter(
        iter.get(), cmp, &merge_helper, kMaxSequenceNumber, &snapshots,
        kMaxSequenceNumber /*earliest_snapshot*/,
        kMaxSequenceNumber /*earliest_write_conflict_snapshot*/,
        kMaxSequenceNumber /*job_snapshot*/, nullptr /*snapshot_checker*/,
        Env::Default(), false /*report_detailed_time*/, range_del_agg.get(),
        blob_file_builder.get(), true /*allow_data_in_errors*/,
        true /*enforce_single_del_contracts*/, manual_compaction_canceled,
        std::move(fake_compaction), false /*must_count_input_entries*/,
        compaction_filter, &shutting_down);

    c_iter.SeekToFirst();
    while (c_iter.Valid()) {
      ASSERT_OK(c_iter.status());
      output_keys->push_back(c_iter.key().ToString());
      output_values->push_back(c_iter.value().ToString());
      c_iter.Next();
    }
    ASSERT_OK(c_iter.status());

    if (blob_file_builder) {
      ASSERT_OK(blob_file_builder->Finish());
    }

    // Unused parameters kept for potential future extension
    (void)gc_cutoff_file_number;
  }

  std::unique_ptr<Env> mock_env_;
  FileSystem* fs_;
  std::vector<std::string> blob_file_paths_;
  std::vector<BlobFileAddition> blob_file_additions_;
  uint64_t next_file_number_ = 2;
  std::unique_ptr<MockBlobFetcher> mock_blob_fetcher_;
};

// Test 1: Verify that wide column entities with blob indices (version 2 format)
// pass through the compaction iterator correctly with preserved structure.
// This tests the serialization/deserialization path for entities containing
// blob column references.
TEST_F(WideColumnEntityBlobGCTest, WideColumnEntityBlobGCRelocate) {
  // Create an entity that already has blob indices (simulating a previously
  // extracted blob)
  const std::string blob_value = std::string(500, 'B');

  // Column data with placeholder for the blob column
  std::vector<std::pair<std::string, std::string>> columns = {
      {"blob_col", blob_value},  // This will be marked as a blob
      {"inline_col", "inline_data"}};

  // Create entity with blob index for column 0
  // Blob is in file 1, which should be below our GC cutoff
  std::string entity = CreateEntityWithBlobIndices(
      columns, {{0, /* file_number */ 1, /* offset */ 100, /* size */ 500}});

  // Verify the entity was created with blob columns
  {
    bool hb = false;
    ASSERT_OK(WideColumnSerialization::HasBlobColumns(Slice(entity), hb));
    ASSERT_TRUE(hb);
  }
  {
    Slice entity_slice(entity);
    uint32_t v = 0;
    ASSERT_TRUE(GetVarint32(&entity_slice, &v));
    ASSERT_EQ(v, WideColumnSerialization::kVersion2);
  }

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // Run compaction - blob GC is not enabled (no Version available),
  // so the entity should pass through unchanged
  RunCompactionWithBlobGC(input_keys, input_values,
                          /* gc_cutoff_file_number */ 5,
                          /* min_blob_size */ 100, &output_keys,
                          &output_values);

  // The entity should pass through the compaction iterator
  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  // Verify the key is still a wide column entity
  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(kTypeWideColumnEntity, ikey.type);

  // Entity with blob columns should be preserved through compaction
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns_out;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns_out));

  // Entity structure should be preserved
  ASSERT_EQ(2, output_columns.size());
  ASSERT_EQ("blob_col", output_columns[0].name().ToString());
  ASSERT_EQ("inline_col", output_columns[1].name().ToString());

  // Blob column reference should be preserved
  ASSERT_EQ(1, blob_columns_out.size());
  ASSERT_EQ(0, blob_columns_out[0].first);  // Column index 0
  const BlobIndex& blob_idx = blob_columns_out[0].second;
  ASSERT_EQ(1, blob_idx.file_number());
  ASSERT_EQ(100, blob_idx.offset());
  ASSERT_EQ(500, blob_idx.size());
}

// Test 2: Verify that entities with blob references to different file numbers
// are correctly preserved, maintaining the exact blob index information.
TEST_F(WideColumnEntityBlobGCTest, WideColumnEntityBlobGCNoRelocateNewerFile) {
  const std::string blob_value = std::string(500, 'B');

  std::vector<std::pair<std::string, std::string>> columns = {
      {"blob_col", blob_value}, {"inline_col", "inline_data"}};

  // Create entity with blob index in file 10
  std::string entity = CreateEntityWithBlobIndices(
      columns, {{0, /* file_number */ 10, /* offset */ 100, /* size */ 500}});

  {
    bool hb = false;
    ASSERT_OK(WideColumnSerialization::HasBlobColumns(Slice(entity), hb));
    ASSERT_TRUE(hb);
  }

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // Run compaction - entity should pass through unchanged
  RunCompactionWithBlobGC(input_keys, input_values,
                          /* gc_cutoff_file_number */ 5,
                          /* min_blob_size */ 100, &output_keys,
                          &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(kTypeWideColumnEntity, ikey.type);

  // The entity should remain unchanged
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns_out;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns_out));

  // Blob column should still exist and reference the same file
  ASSERT_EQ(1, blob_columns_out.size());
  ASSERT_EQ(0, blob_columns_out[0].first);  // Column index 0

  const BlobIndex& blob_idx = blob_columns_out[0].second;
  ASSERT_EQ(10, blob_idx.file_number());
  ASSERT_EQ(100, blob_idx.offset());
  ASSERT_EQ(500, blob_idx.size());
}

// Test 3: Verify that entities with multiple blob columns referencing different
// blob files are correctly preserved with all blob indices intact.
TEST_F(WideColumnEntityBlobGCTest, WideColumnEntityBlobGCPartialRelocation) {
  const std::string blob_value1 = std::string(500, 'A');
  const std::string blob_value2 = std::string(600, 'B');
  const std::string blob_value3 = std::string(700, 'C');

  std::vector<std::pair<std::string, std::string>> columns = {
      {"col1", blob_value1}, {"col2", blob_value2}, {"col3", blob_value3}};

  // Create entity with multiple blob columns referencing different files
  // col1 -> file 2, col2 -> file 8, col3 -> file 3
  std::string entity = CreateEntityWithBlobIndices(
      columns, {{0, /* file */ 2, /* offset */ 100, /* size */ 500},
                {1, /* file */ 8, /* offset */ 200, /* size */ 600},
                {2, /* file */ 3, /* offset */ 300, /* size */ 700}});

  {
    bool hb = false;
    ASSERT_OK(WideColumnSerialization::HasBlobColumns(Slice(entity), hb));
    ASSERT_TRUE(hb);
  }

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // Run compaction - entity should pass through with all blob references
  RunCompactionWithBlobGC(input_keys, input_values,
                          /* gc_cutoff_file_number */ 5,
                          /* min_blob_size */ 100, &output_keys,
                          &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(kTypeWideColumnEntity, ikey.type);

  // Verify the entity structure
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns_out;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns_out));

  // All three columns should exist
  ASSERT_EQ(3, output_columns.size());
  ASSERT_EQ("col1", output_columns[0].name().ToString());
  ASSERT_EQ("col2", output_columns[1].name().ToString());
  ASSERT_EQ("col3", output_columns[2].name().ToString());

  // All three blob references should be preserved
  ASSERT_EQ(3, blob_columns_out.size());

  // Verify each blob index
  ASSERT_EQ(0, blob_columns_out[0].first);
  ASSERT_EQ(2, blob_columns_out[0].second.file_number());
  ASSERT_EQ(100, blob_columns_out[0].second.offset());
  ASSERT_EQ(500, blob_columns_out[0].second.size());

  ASSERT_EQ(1, blob_columns_out[1].first);
  ASSERT_EQ(8, blob_columns_out[1].second.file_number());
  ASSERT_EQ(200, blob_columns_out[1].second.offset());
  ASSERT_EQ(600, blob_columns_out[1].second.size());

  ASSERT_EQ(2, blob_columns_out[2].first);
  ASSERT_EQ(3, blob_columns_out[2].second.file_number());
  ASSERT_EQ(300, blob_columns_out[2].second.offset());
  ASSERT_EQ(700, blob_columns_out[2].second.size());
}

// Test 4: Verify that entities with small blob values (that could be inlined
// if actually GC'd) are correctly preserved with their blob indices.
TEST_F(WideColumnEntityBlobGCTest, WideColumnEntityBlobGCToInline) {
  const std::string blob_value = std::string(50, 'X');  // Small value

  // Note: Column names must be sorted alphabetically
  std::vector<std::pair<std::string, std::string>> columns = {
      {"inline", "regular"}, {"small_blob", blob_value}};

  // Create entity with blob index for column 1 (small_blob)
  std::string entity = CreateEntityWithBlobIndices(
      columns, {{1, /* file_number */ 1, /* offset */ 100, /* size */ 50}});

  {
    bool hb = false;
    ASSERT_OK(WideColumnSerialization::HasBlobColumns(Slice(entity), hb));
    ASSERT_TRUE(hb);
  }

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity};

  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;

  // High min_blob_size - in a real GC scenario, fetched values would be inlined
  RunCompactionWithBlobGC(input_keys, input_values,
                          /* gc_cutoff_file_number */ 5,
                          /* min_blob_size */ 1000,  // High threshold
                          &output_keys, &output_values);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());

  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(kTypeWideColumnEntity, ikey.type);

  // Verify entity structure
  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns_out;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &blob_columns_out));

  // Both columns should exist
  ASSERT_EQ(2, output_columns.size());
  ASSERT_EQ("inline", output_columns[0].name().ToString());
  ASSERT_EQ("regular", output_columns[0].value().ToString());
  ASSERT_EQ("small_blob", output_columns[1].name().ToString());

  // Blob reference should be preserved (no GC happened)
  ASSERT_EQ(1, blob_columns_out.size());
  ASSERT_EQ(1, blob_columns_out[0].first);  // Column index 1 (small_blob)
  ASSERT_EQ(1, blob_columns_out[0].second.file_number());
  ASSERT_EQ(100, blob_columns_out[0].second.offset());
  ASSERT_EQ(50, blob_columns_out[0].second.size());
}

// Test that CompactionBlobResolver handles nullptr blob_fetcher gracefully
TEST_F(WideColumnEntityBlobGCTest, BlobResolverNullFetcher) {
  // Create a resolver with nullptr blob_fetcher
  std::vector<WideColumn> columns{{"blob_col", "blob_ref_placeholder"},
                                  {"inline_col", "value1"}};

  BlobIndex blob_idx;
  std::string encoded;
  BlobIndex::EncodeBlob(&encoded, 1 /* file_number */, 0 /* offset */,
                        100 /* size */, kNoCompression);
  Slice blob_slice(encoded);
  ASSERT_OK(blob_idx.DecodeFrom(blob_slice));

  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  blob_columns.emplace_back(0, blob_idx);

  CompactionBlobResolver resolver;
  resolver.Init(nullptr /* blob_fetcher */, nullptr /* prefetch_buffers */,
                nullptr /* iter_stats */);
  resolver.Reset(Slice("test_key"), &columns, &blob_columns);

  // IsBlobColumn should work without blob_fetcher
  ASSERT_TRUE(resolver.IsBlobColumn(0));
  ASSERT_FALSE(resolver.IsBlobColumn(1));
  ASSERT_EQ(resolver.NumColumns(), 2);

  // ResolveColumn on a blob column with null fetcher should return error
  Slice resolved_value;
  Status s = resolver.ResolveColumn(0, &resolved_value);
  ASSERT_TRUE(s.IsNotSupported());

  // ResolveColumn on a non-blob column should still work.
  ASSERT_OK(resolver.ResolveColumn(1, &resolved_value));
  ASSERT_EQ("value1", resolved_value.ToString());

  // ResolveColumns uses the same behavior as repeated ResolveColumn calls.
  std::vector<Slice> resolved_values;
  ASSERT_OK(resolver.ResolveColumns({1}, &resolved_values));
  ASSERT_EQ(1U, resolved_values.size());
  ASSERT_EQ("value1", resolved_values[0].ToString());

  s = resolver.ResolveColumns({1, 0}, &resolved_values);
  ASSERT_TRUE(s.IsNotSupported());
  ASSERT_TRUE(resolved_values.empty());
}

// A compaction filter that always returns kKeep (no changes).
// Supports FilterV4 to enable lazy blob loading path.
class KeepAllCompactionFilter : public CompactionFilter {
 public:
  Decision FilterV2(int /*level*/, const Slice& /*key*/, ValueType /*type*/,
                    const Slice& /*existing_value*/, std::string* /*new_value*/,
                    std::string* /*skip_until*/) const override {
    return Decision::kKeep;
  }
  bool SupportsFilterV4() const override { return true; }
  const char* Name() const override { return "KeepAllCompactionFilter"; }
};

class DropKeyKeepRestCompactionFilter : public CompactionFilter {
 public:
  explicit DropKeyKeepRestCompactionFilter(std::string dropped_key)
      : dropped_key_(std::move(dropped_key)) {}

  Decision FilterV4(
      int /*level*/, const Slice& key, ValueType value_type,
      const Slice* /*existing_value*/, const WideColumns* /*existing_columns*/,
      std::string* /*new_value*/,
      std::vector<std::pair<std::string, std::string>>* /*new_columns*/,
      std::string* /*skip_until*/,
      WideColumnBlobResolver* /*blob_resolver*/) const override {
    if (value_type == ValueType::kWideColumnEntity && key == dropped_key_) {
      return Decision::kRemove;
    }
    return Decision::kKeep;
  }

  bool SupportsFilterV4() const override { return true; }
  const char* Name() const override {
    return "DropKeyKeepRestCompactionFilter";
  }

 private:
  std::string dropped_key_;
};

// A compaction filter without FilterV4 support, so the iterator resolves blob
// columns before it calls the filter.
class KeepAllWithoutFilterV4CompactionFilter : public CompactionFilter {
 public:
  Decision FilterV2(int /*level*/, const Slice& /*key*/, ValueType /*type*/,
                    const Slice& /*existing_value*/, std::string* /*new_value*/,
                    std::string* /*skip_until*/) const override {
    return Decision::kKeep;
  }
  const char* Name() const override {
    return "KeepAllWithoutFilterV4CompactionFilter";
  }
};

// Without a blob fetcher, resolving the blob columns of an entity for a filter
// without FilterV4 support fails with NotSupported, as the FilterV4 resolver
// does.
TEST_F(WideColumnEntityBlobGCTest, EagerBlobResolutionWithoutFetcher) {
  const std::string entity_value = CreateEntityWithBlobIndices(
      {{"col1", "value1"}, {"col2", std::string(100, 'X')}},
      {{1 /*col_idx*/, 5 /*file_number*/, 0 /*offset*/, 100 /*size*/}});
  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity_value};

  KeepAllWithoutFilterV4CompactionFilter filter;

  const Comparator* cmp = BytewiseComparator();
  InternalKeyComparator icmp(cmp);
  std::vector<SequenceNumber> snapshots;
  std::atomic<bool> shutting_down{false};
  const std::atomic<bool> manual_compaction_canceled{false};

  MergeHelper merge_helper(Env::Default(), cmp, nullptr, nullptr,
                           CompactionFilter::MergeOrder::kFilterBeforeMerge,
                           nullptr, false, 0, nullptr, 0, nullptr,
                           &shutting_down);

  // FakeCompactionWithBlobGC has no input version, so the iterator has no
  // blob fetcher.
  auto fake_compaction = std::make_unique<FakeCompactionWithBlobGC>();

  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
      new CompactionRangeDelAggregator(&icmp, snapshots));

  std::unique_ptr<VectorIterator> iter(
      new VectorIterator(input_keys, input_values, &icmp));
  iter->SeekToFirst();

  CompactionIterator c_iter(
      iter.get(), cmp, &merge_helper, kMaxSequenceNumber, &snapshots,
      kMaxSequenceNumber, kMaxSequenceNumber, kMaxSequenceNumber, nullptr,
      Env::Default(), false, range_del_agg.get(), nullptr /*blob_file_builder*/,
      true, true, manual_compaction_canceled, std::move(fake_compaction), false,
      &filter, &shutting_down);

  c_iter.SeekToFirst();
  ASSERT_FALSE(c_iter.Valid());
  ASSERT_TRUE(c_iter.status().IsNotSupported()) << c_iter.status().ToString();
}

// Test that when a compaction filter is active and returns kKeep for a
// wide column entity with blob columns, PrepareOutput skips redundant
// deserialization (since InvokeFilterIfNeeded already deserialized it).
TEST_F(WideColumnEntityBlobGCTest,
       EntityDeserializationSkippedAfterFilterKeep) {
  // Create a V2 entity with a blob column
  std::vector<std::pair<std::string, std::string>> columns = {
      {"col1", "value1"}, {"col2", std::string(100, 'X')}};

  std::string entity_value = CreateEntityWithBlobIndices(
      columns,
      {{1 /*col_idx*/, 5 /*file_number*/, 0 /*offset*/, 100 /*size*/}});

  std::vector<std::string> input_keys = {
      test::KeyStr("key1", 10, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {entity_value};

  // Track sync point hits
  int deserialize_count = 0;
  int skip_count = 0;

  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput:DeserializeEntity",
      [&](void*) { deserialize_count++; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput:SkipDeserializeEntity",
      [&](void*) { skip_count++; });
  SyncPoint::GetInstance()->EnableProcessing();

  // Set up compaction with a kKeep filter
  KeepAllCompactionFilter keep_filter;

  const Comparator* cmp = BytewiseComparator();
  InternalKeyComparator icmp(cmp);
  std::vector<SequenceNumber> snapshots;
  std::atomic<bool> shutting_down{false};
  const std::atomic<bool> manual_compaction_canceled{false};

  MergeHelper merge_helper(Env::Default(), cmp, nullptr, nullptr,
                           CompactionFilter::MergeOrder::kFilterBeforeMerge,
                           nullptr, false, 0, nullptr, 0, nullptr,
                           &shutting_down);

  auto fake_compaction = std::make_unique<FakeCompactionWithBlobGC>();

  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
      new CompactionRangeDelAggregator(&icmp, snapshots));

  std::unique_ptr<VectorIterator> iter(
      new VectorIterator(input_keys, input_values, &icmp));
  iter->SeekToFirst();

  CompactionIterator c_iter(
      iter.get(), cmp, &merge_helper, kMaxSequenceNumber, &snapshots,
      kMaxSequenceNumber, kMaxSequenceNumber, kMaxSequenceNumber, nullptr,
      Env::Default(), false, range_del_agg.get(), nullptr /*blob_file_builder*/,
      true, true, manual_compaction_canceled, std::move(fake_compaction), false,
      &keep_filter, &shutting_down);

  c_iter.SeekToFirst();
  ASSERT_TRUE(c_iter.Valid());
  ASSERT_OK(c_iter.status());

  // With the fix: InvokeFilterIfNeeded deserializes the entity, and
  // PrepareOutput skips re-deserialization (skip_count == 1).
  // Without the fix: PrepareOutput would deserialize again
  // (deserialize_count == 1).
  ASSERT_EQ(deserialize_count, 0);
  ASSERT_EQ(skip_count, 1);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// Test that state from a dropped blob-backed entity does not leak into the
// next entity processed within the same NextFromInput() loop iteration.
TEST_F(WideColumnEntityBlobGCTest,
       EntityDeserializedStateResetAfterDroppedEntity) {
  const std::string dropped_key = "drop_key";
  const std::string kept_key = "keep_key";
  const std::string kept_large_value(128, 'K');

  const std::string dropped_entity = CreateEntityWithBlobIndices(
      {{"alpha", "small"}, {"zeta", std::string(128, 'D')}},
      {{1 /*col_idx*/, 5 /*file_number*/, 0 /*offset*/, 128 /*size*/}});
  const std::string kept_entity = CreateEntityWithBlobIndices(
      {{"alpha", kept_large_value}, {"zeta", "inline"}}, {});

  std::vector<std::string> input_keys = {
      test::KeyStr(dropped_key, 10, kTypeWideColumnEntity),
      test::KeyStr(kept_key, 9, kTypeWideColumnEntity)};
  std::vector<std::string> input_values = {dropped_entity, kept_entity};

  int deserialize_count = 0;
  int skip_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput:DeserializeEntity",
      [&](void*) { ++deserialize_count; });
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionIterator::PrepareOutput:SkipDeserializeEntity",
      [&](void*) { ++skip_count; });
  SyncPoint::GetInstance()->EnableProcessing();

  DropKeyKeepRestCompactionFilter filter(dropped_key);
  std::vector<std::string> output_keys;
  std::vector<std::string> output_values;
  RunCompactionWithBlobGC(input_keys, input_values,
                          /*gc_cutoff_file_number=*/5,
                          /*min_blob_size=*/100, &output_keys, &output_values,
                          &filter);

  ASSERT_EQ(1, output_keys.size());
  ASSERT_EQ(1, output_values.size());
  ASSERT_EQ(deserialize_count, 1);
  ASSERT_EQ(skip_count, 0);

  ParsedInternalKey ikey;
  ASSERT_OK(ParseInternalKey(output_keys[0], &ikey, true));
  ASSERT_EQ(ikey.user_key.ToString(), kept_key);
  ASSERT_EQ(ikey.type, kTypeWideColumnEntity);

  Slice value_slice(output_values[0]);
  std::vector<WideColumn> output_columns;
  std::vector<std::pair<size_t, BlobIndex>> output_blob_columns;
  ASSERT_OK(WideColumnSerialization::Deserialize(value_slice, output_columns,
                                                 &output_blob_columns));

  ASSERT_EQ(2, output_columns.size());
  ASSERT_EQ("alpha", output_columns[0].name().ToString());
  ASSERT_EQ("zeta", output_columns[1].name().ToString());
  ASSERT_EQ("inline", output_columns[1].value().ToString());
  ASSERT_EQ(1, output_blob_columns.size());
  ASSERT_EQ(0U, output_blob_columns[0].first);
  ASSERT_EQ(kept_large_value.size(), output_blob_columns[0].second.size());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
