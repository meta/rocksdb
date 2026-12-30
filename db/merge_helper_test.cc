//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/merge_helper.h"

#include <algorithm>
#include <cstddef>
#include <initializer_list>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "db/dbformat.h"
#include "db/merge_context.h"
#include "db/wide/wide_column_serialization.h"
#include "rocksdb/comparator.h"
#include "rocksdb/statistics.h"
#include "test_util/entity_merge_test_util.h"
#include "test_util/merge_filter_test_util.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/vector_iterator.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

class MergeHelperTest : public testing::Test {
 public:
  MergeHelperTest() : icmp_(BytewiseComparator()) { env_ = Env::Default(); }

  ~MergeHelperTest() override = default;

  Status Run(SequenceNumber stop_before, bool at_bottom,
             SequenceNumber latest_snapshot = 0) {
    iter_.reset(new VectorIterator(ks_, vs_, &icmp_));
    iter_->SeekToFirst();
    CompactionFilter* filter =
        order_filter_ ? order_filter_.get() : filter_.get();
    merge_helper_.reset(new MergeHelper(
        env_, icmp_.user_comparator(), merge_op_.get(), filter,
        filter ? filter->GetMergeOrder()
               : CompactionFilter::MergeOrder::kFilterBeforeMerge,
        nullptr, false, latest_snapshot));
    return merge_helper_->MergeUntil(
        iter_.get(), nullptr /* range_del_agg */, stop_before, at_bottom,
        false /* allow_data_in_errors */, nullptr /* blob_fetcher */,
        nullptr /* full_history_ts_low */, nullptr /* prefetch_buffers */,
        nullptr /* c_iter_stats */);
  }

  void AddKeyVal(const std::string& user_key, const SequenceNumber& seq,
                 const ValueType& t, const std::string& val,
                 bool corrupt = false) {
    InternalKey ikey(user_key, seq, t);
    if (corrupt) {
      test::CorruptKeyType(&ikey);
    }
    ks_.push_back(ikey.Encode().ToString());
    vs_.push_back(val);
  }

  void AddEntity(const std::string& user_key, const SequenceNumber& seq,
                 const ValueType& t, const WideColumns& columns) {
    std::string entity;
    ASSERT_OK(WideColumnSerialization::Serialize(columns, entity));
    AddKeyVal(user_key, seq, t, entity);
  }

  // Checks the i-th output entry of the last MergeUntil(): its internal key
  // and, for an entity, its columns.
  void CheckOutput(size_t i, const std::string& user_key, SequenceNumber seq,
                   ValueType type, const WideColumns& expected_columns) {
    const auto& keys = merge_helper_->keys();
    const auto& values = merge_helper_->values();
    ASSERT_LT(i, keys.size());
    ASSERT_EQ(test::KeyStr(user_key, seq, type), keys[i]);
    WideColumns columns;
    ASSERT_OK(WideColumnSerialization::DeserializeSimple(values[i], columns));
    ASSERT_EQ(expected_columns, columns);
  }

  Env* env_;
  InternalKeyComparator icmp_;
  std::unique_ptr<VectorIterator> iter_;
  std::shared_ptr<MergeOperator> merge_op_;
  std::unique_ptr<MergeHelper> merge_helper_;
  std::vector<std::string> ks_;
  std::vector<std::string> vs_;
  std::unique_ptr<test::FilterNumber> filter_;
  std::unique_ptr<CompactionFilter> order_filter_;
};

TEST_F(MergeHelperTest, MergeBeforeFilterOutcomeAndReset) {
  test::MergeFilterTrace trace;
  merge_op_ = std::make_shared<test::RecordingMergeOperator>(&trace);
  order_filter_.reset(new test::RecordingMergeFilter(
      CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace));
  AddKeyVal("a", 6, kTypeMerge, "C");
  AddKeyVal("a", 5, kTypeMerge, "B");
  AddKeyVal("a", 4, kTypeValue, "A");
  AddKeyVal("b", 3, kTypeMerge, "B");
  AddKeyVal("b", 0, kTypeMerge, "A");
  ASSERT_OK(Run(0, false));
  ASSERT_EQ(MergeHelper::Outcome::kFull, merge_helper_->outcome());
  ASSERT_TRUE(merge_helper_->aggregate_eligible());
  ASSERT_EQ((std::vector<std::string>{"full:a:ABC"}), trace.Events());
  ASSERT_TRUE(merge_helper_
                  ->MergeUntil(iter_.get(), nullptr, 0, false, false, nullptr,
                               nullptr, nullptr, nullptr)
                  .IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kPartial, merge_helper_->outcome());
  ASSERT_FALSE(merge_helper_->aggregate_eligible());
  ASSERT_EQ("AB", merge_helper_->values()[0]);
  ASSERT_EQ((std::vector<std::string>{"full:a:ABC", "partial:b:AB"}),
            trace.Events());
}

TEST_F(MergeHelperTest, MergeBeforeFilterBottomMergeAndFailure) {
  for (bool fail_full : {false, true}) {
    test::MergeFilterTrace trace;
    auto merge = std::make_shared<test::RecordingMergeOperator>(&trace);
    merge->fail_full = fail_full;
    merge->failure_scope = MergeOperator::OpFailureScope::kMustMerge;
    merge_op_ = merge;
    order_filter_.reset(new test::RecordingMergeFilter(
        CompactionFilter::MergeOrder::kMergeBeforeFilter, &trace));
    ks_.clear();
    vs_.clear();
    AddKeyVal("a", 0, kTypeMerge, "A");
    Status s = Run(0, true);
    ASSERT_TRUE(fail_full ? s.IsMergeInProgress() : s.ok());
    ASSERT_EQ(fail_full ? MergeHelper::Outcome::kUncombined
                        : MergeHelper::Outcome::kFull,
              merge_helper_->outcome());
    ASSERT_FALSE(merge_helper_->aggregate_eligible());
    ASSERT_EQ((std::vector<std::string>{"full:a:A"}), trace.Events());
  }
}

// If MergeHelper encounters a new key on the last level, we know that
// the key has no more history and it can merge keys.
TEST_F(MergeHelperTest, MergeAtBottomSuccess) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 20, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 10, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("b", 10, kTypeMerge, test::EncodeInt(4U));  // <- iter_ after merge

  ASSERT_TRUE(Run(0, true).ok());
  ASSERT_EQ(ks_[2], iter_->key());
  ASSERT_EQ(test::KeyStr("a", 20, kTypeValue), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(4U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// Merging with a value results in a successful merge.
TEST_F(MergeHelperTest, MergeValue) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 40, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 20, kTypeValue, test::EncodeInt(4U));  // <- iter_ after merge
  AddKeyVal("a", 10, kTypeMerge, test::EncodeInt(1U));

  ASSERT_TRUE(Run(0, false).ok());
  ASSERT_EQ(ks_[3], iter_->key());
  ASSERT_EQ(test::KeyStr("a", 40, kTypeValue), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(8U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// Merging stops before a snapshot.
TEST_F(MergeHelperTest, SnapshotBeforeValue) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 50, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 40, kTypeMerge, test::EncodeInt(3U));  // <- iter_ after merge
  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 20, kTypeValue, test::EncodeInt(4U));
  AddKeyVal("a", 10, kTypeMerge, test::EncodeInt(1U));

  ASSERT_TRUE(Run(31, true).IsMergeInProgress());
  ASSERT_EQ(ks_[2], iter_->key());
  ASSERT_EQ(test::KeyStr("a", 50, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(4U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// MergeHelper preserves the operand stack for merge operators that
// cannot do a partial merge.
TEST_F(MergeHelperTest, NoPartialMerge) {
  merge_op_ = MergeOperators::CreateStringAppendTESTOperator();

  AddKeyVal("a", 50, kTypeMerge, "v2");
  AddKeyVal("a", 40, kTypeMerge, "v");  // <- iter_ after merge
  AddKeyVal("a", 30, kTypeMerge, "v");

  ASSERT_TRUE(Run(31, true).IsMergeInProgress());
  ASSERT_EQ(ks_[2], iter_->key());
  ASSERT_EQ(test::KeyStr("a", 40, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ("v", merge_helper_->values()[0]);
  ASSERT_EQ(test::KeyStr("a", 50, kTypeMerge), merge_helper_->keys()[1]);
  ASSERT_EQ("v2", merge_helper_->values()[1]);
  ASSERT_EQ(2U, merge_helper_->keys().size());
  ASSERT_EQ(2U, merge_helper_->values().size());
}

// A single operand can not be merged.
TEST_F(MergeHelperTest, SingleOperand) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 50, kTypeMerge, test::EncodeInt(1U));

  ASSERT_TRUE(Run(31, false).IsMergeInProgress());
  ASSERT_FALSE(iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 50, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(1U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// Merging with a deletion turns the deletion into a value
TEST_F(MergeHelperTest, MergeDeletion) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 20, kTypeDeletion, "");

  ASSERT_TRUE(Run(15, false).ok());
  ASSERT_FALSE(iter_->Valid());
  ASSERT_EQ(test::KeyStr("a", 30, kTypeValue), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(3U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// The merge helper stops upon encountering a corrupt key
TEST_F(MergeHelperTest, CorruptKey) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();

  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 25, kTypeMerge, test::EncodeInt(1U));
  // Corrupt key
  AddKeyVal("a", 20, kTypeDeletion, "", true);  // <- iter_ after merge

  ASSERT_TRUE(Run(15, false).IsMergeInProgress());
  ASSERT_EQ(ks_[2], iter_->key());
  ASSERT_EQ(test::KeyStr("a", 30, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ(test::EncodeInt(4U), merge_helper_->values()[0]);
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(1U, merge_helper_->values().size());
}

// The compaction filter is called on every merge operand
TEST_F(MergeHelperTest, FilterMergeOperands) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();
  filter_.reset(new test::FilterNumber(5U));

  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 29, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("a", 28, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 27, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 26, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("a", 25, kTypeValue, test::EncodeInt(1U));

  ASSERT_TRUE(Run(15, false).ok());
  ASSERT_FALSE(iter_->Valid());
  MergeOutputIterator merge_output_iter(merge_helper_.get());
  merge_output_iter.SeekToFirst();
  ASSERT_EQ(test::KeyStr("a", 30, kTypeValue),
            merge_output_iter.key().ToString());
  ASSERT_EQ(test::EncodeInt(8U), merge_output_iter.value().ToString());
  merge_output_iter.Next();
  ASSERT_FALSE(merge_output_iter.Valid());
}

TEST_F(MergeHelperTest, FilterAllMergeOperands) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();
  filter_.reset(new test::FilterNumber(5U));

  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 29, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 28, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 27, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 26, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 25, kTypeMerge, test::EncodeInt(5U));

  // filtered out all
  ASSERT_TRUE(Run(15, false).ok());
  ASSERT_FALSE(iter_->Valid());
  MergeOutputIterator merge_output_iter(merge_helper_.get());
  merge_output_iter.SeekToFirst();
  ASSERT_FALSE(merge_output_iter.Valid());

  // we have one operand that will survive because it's a delete
  AddKeyVal("a", 24, kTypeDeletion, test::EncodeInt(5U));
  AddKeyVal("b", 23, kTypeValue, test::EncodeInt(5U));
  ASSERT_TRUE(Run(15, true).ok());
  merge_output_iter = MergeOutputIterator(merge_helper_.get());
  ASSERT_TRUE(iter_->Valid());
  merge_output_iter.SeekToFirst();
  ASSERT_FALSE(merge_output_iter.Valid());

  // when all merge operands are filtered out, we leave the iterator pointing to
  // the Put/Delete that survived
  ASSERT_EQ(test::KeyStr("a", 24, kTypeDeletion), iter_->key().ToString());
  ASSERT_EQ(test::EncodeInt(5U), iter_->value().ToString());
}

// Make sure that merge operands are filtered at the beginning
TEST_F(MergeHelperTest, FilterFirstMergeOperand) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();
  filter_.reset(new test::FilterNumber(5U));

  AddKeyVal("a", 31, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("a", 29, kTypeMerge, test::EncodeInt(2U));
  AddKeyVal("a", 28, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 27, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 26, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("a", 25, kTypeMerge, test::EncodeInt(5U));  // Filtered
  AddKeyVal("b", 24, kTypeValue, test::EncodeInt(5U));  // next user key

  ASSERT_OK(Run(15, true));
  ASSERT_TRUE(iter_->Valid());
  MergeOutputIterator merge_output_iter(merge_helper_.get());
  merge_output_iter.SeekToFirst();
  // sequence number is 29 here, because the first merge operand got filtered
  // out
  ASSERT_EQ(test::KeyStr("a", 29, kTypeValue),
            merge_output_iter.key().ToString());
  ASSERT_EQ(test::EncodeInt(6U), merge_output_iter.value().ToString());
  merge_output_iter.Next();
  ASSERT_FALSE(merge_output_iter.Valid());

  // make sure that we're passing user keys into the filter
  ASSERT_EQ("a", filter_->last_merge_operand_key());
}

// Make sure that merge operands are not filtered out if there's a snapshot
// pointing at them
TEST_F(MergeHelperTest, DontFilterMergeOperandsBeforeSnapshotTest) {
  merge_op_ = MergeOperators::CreateUInt64AddOperator();
  filter_.reset(new test::FilterNumber(5U));

  AddKeyVal("a", 31, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 30, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 29, kTypeMerge, test::EncodeInt(2U));
  AddKeyVal("a", 28, kTypeMerge, test::EncodeInt(1U));
  AddKeyVal("a", 27, kTypeMerge, test::EncodeInt(3U));
  AddKeyVal("a", 26, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 25, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("b", 24, kTypeValue, test::EncodeInt(5U));

  ASSERT_OK(Run(15, true, 32));
  ASSERT_TRUE(iter_->Valid());
  MergeOutputIterator merge_output_iter(merge_helper_.get());
  merge_output_iter.SeekToFirst();
  ASSERT_EQ(test::KeyStr("a", 31, kTypeValue),
            merge_output_iter.key().ToString());
  ASSERT_EQ(test::EncodeInt(26U), merge_output_iter.value().ToString());
  merge_output_iter.Next();
  ASSERT_FALSE(merge_output_iter.Valid());
}

// Requires ~8GB+ RAM due to large std::string operands that are copied into
// the MergeHelper's internal iterator.
TEST_F(MergeHelperTest, LargePartialMergeResultRejected) {
  if (!test::HasBigMem()) {
    ROCKSDB_GTEST_BYPASS("insufficient memory for reliable continuous testing");
    return;
  }

  // A merge operator whose PartialMergeMulti concatenates operands
  class ConcatMergeOp : public MergeOperator {
   public:
    bool FullMergeV2(const MergeOperationInput& merge_in,
                     MergeOperationOutput* merge_out) const override {
      merge_out->new_value.clear();
      if (merge_in.existing_value) {
        merge_out->new_value.append(merge_in.existing_value->data(),
                                    merge_in.existing_value->size());
      }
      for (const auto& op : merge_in.operand_list) {
        merge_out->new_value.append(op.data(), op.size());
      }
      return true;
    }
    bool PartialMergeMulti(const Slice& /*key*/,
                           const std::deque<Slice>& operand_list,
                           std::string* new_value,
                           Logger* /*logger*/) const override {
      new_value->clear();
      for (const auto& op : operand_list) {
        new_value->append(op.data(), op.size());
      }
      return true;
    }
    const char* Name() const override { return "ConcatMergeOp"; }
  };

  merge_op_ = std::make_shared<ConcatMergeOp>();

  // Two merge operands that sum to > 4GB
  constexpr size_t kHalfSize =
      (size_t{std::numeric_limits<uint32_t>::max()} + 1) / 2;
  std::string op1(kHalfSize, 'A');
  std::string op2(kHalfSize, 'B');

  AddKeyVal("a", 20, kTypeMerge, op1);
  AddKeyVal("a", 10, kTypeMerge, op2);
  AddKeyVal("b", 10, kTypeMerge, "x");  // different key to stop iteration

  // at_bottom=false forces PartialMergeMulti path (not FullMerge)
  ASSERT_TRUE(Run(0, false).IsCorruption());

  // Control: just under 4GB should be accepted
  ks_.clear();
  vs_.clear();
  op2.resize(kHalfSize - 1);
  AddKeyVal("a", 20, kTypeMerge, op1);
  AddKeyVal("a", 10, kTypeMerge, op2);
  AddKeyVal("b", 10, kTypeMerge, "x");

  Status s = Run(0, false);
  ASSERT_TRUE(s.IsMergeInProgress()) << s.ToString();
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(size_t{std::numeric_limits<uint32_t>::max()},
            merge_helper_->values()[0].size());
}

// MergeContext keeps the type of each operand in the same order as the
// operands, in both directions and with pushes at both ends, and reports no
// types while all are plain.
TEST(MergeContextTest, OperandTypes) {
  MergeContext context;
  context.PushOperand("p3");
  ASSERT_EQ(nullptr, context.GetOperandTypes());
  context.PushEntityOperand("e2", false /* operand_pinned */);
  context.PushOperand(kTypeMerge, "p1", false /* operand_pinned */);
  ASSERT_TRUE(context.HasEntityOperand());

  // Forward order is the oldest first.
  ASSERT_EQ((std::vector<Slice>{"p1", "e2", "p3"}), context.GetOperands());
  ASSERT_EQ((std::vector<ValueType>{kTypeMerge, kTypeMergeEntity, kTypeMerge}),
            *context.GetOperandTypes());
  ASSERT_EQ((std::vector<Slice>{"p3", "e2", "p1"}),
            context.GetOperandsDirectionBackward());
  context.PushEntityOperandBack("e4", false /* operand_pinned */);
  context.PushOperandBack("p5", false /* operand_pinned */);
  context.PushOperand(kTypeMergeEntity, "e0", false /* operand_pinned */);
  ASSERT_EQ((std::vector<Slice>{"e0", "p1", "e2", "p3", "e4", "p5"}),
            context.GetOperands());
  ASSERT_EQ(
      (std::vector<ValueType>{kTypeMergeEntity, kTypeMerge, kTypeMergeEntity,
                              kTypeMerge, kTypeMergeEntity, kTypeMerge}),
      *context.GetOperandTypes());

  context.Clear();
  ASSERT_FALSE(context.HasEntityOperand());
  context.PushOperand("p");
  ASSERT_EQ(nullptr, context.GetOperandTypes());

  // After Clear(), a new entity operand does not use the stale entity
  // positions from before Clear().
  context.PushEntityOperandBack("e", false /* operand_pinned */);
  ASSERT_EQ((std::vector<ValueType>{kTypeMerge, kTypeMergeEntity}),
            *context.GetOperandTypes());
}

// A full merge with a base value reads plain and entity operands in order and
// gives an entity.
TEST_F(MergeHelperTest, EntityOperandsWithBaseValue) {
  merge_op_ = std::make_shared<test::ColumnUpsertMergeOperator>();
  AddEntity("a", 30, kTypeMergeEntity, {{"b", "b2"}, {"c", "c1"}});
  AddKeyVal("a", 20, kTypeMerge, "p");
  AddEntity("a", 10, kTypeWideColumnEntity, {{"", "d0"}, {"b", "b1"}});
  AddKeyVal("b", 10, kTypeValue, "x");

  ASSERT_OK(Run(0, false));
  ASSERT_EQ(MergeHelper::Outcome::kFull, merge_helper_->outcome());
  ASSERT_EQ(1U, merge_helper_->keys().size());
  CheckOutput(0, "a", 30, kTypeWideColumnEntity,
              {{"", "p"}, {"b", "b2"}, {"c", "c1"}});
  ASSERT_EQ(ks_[3], iter_->key().ToString());
}

// At the bottom level, operands with no base value are fully merged.
TEST_F(MergeHelperTest, EntityOperandsAtBottom) {
  merge_op_ = std::make_shared<test::ColumnUpsertMergeOperator>();
  AddKeyVal("a", 20, kTypeMerge, "p");
  AddEntity("a", 10, kTypeMergeEntity, {{"c", "c1"}});

  ASSERT_OK(Run(0, true));
  CheckOutput(0, "a", 20, kTypeWideColumnEntity, {{"", "p"}, {"c", "c1"}});
}

// A partial merge result keeps the newest operand's key, and its type follows
// the result: an entity result over a plain newest operand gives an entity
// operand, and plain operands give a plain operand.
TEST_F(MergeHelperTest, EntityOperandsPartialMerge) {
  merge_op_ = std::make_shared<test::ColumnUpsertMergeOperator>();
  AddKeyVal("a", 30, kTypeMerge, "p");
  AddEntity("a", 20, kTypeMergeEntity, {{"c", "c1"}});
  AddKeyVal("b", 20, kTypeMerge, "p2");
  AddKeyVal("b", 10, kTypeMerge, "p1");
  AddKeyVal("c", 10, kTypeValue, "x");

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kPartial, merge_helper_->outcome());
  ASSERT_EQ(1U, merge_helper_->keys().size());
  CheckOutput(0, "a", 30, kTypeMergeEntity, {{"", "p"}, {"c", "c1"}});

  ASSERT_TRUE(merge_helper_
                  ->MergeUntil(iter_.get(), nullptr, 0, false, false, nullptr,
                               nullptr, nullptr, nullptr)
                  .IsMergeInProgress());
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(test::KeyStr("b", 20, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ("p2", merge_helper_->values()[0]);
}

// A merge operator that does not support entity operands keeps them, and the
// plain operands around them, unmerged and unchanged.
TEST_F(MergeHelperTest, EntityOperandsUnsupportedOperator) {
  merge_op_ = MergeOperators::CreateStringAppendOperator();
  // The first two cases try a full merge, and the last one a partial merge.
  enum class Case { kBaseValue, kAtBottom, kPartialMerge };
  for (Case test_case :
       {Case::kBaseValue, Case::kAtBottom, Case::kPartialMerge}) {
    SCOPED_TRACE("case=" + std::to_string(static_cast<int>(test_case)));
    ks_.clear();
    vs_.clear();
    AddKeyVal("a", 30, kTypeMerge, "p2");
    AddEntity("a", 20, kTypeMergeEntity, {{"c", "c1"}});
    AddKeyVal("a", 15, kTypeMerge, "p1");
    if (test_case == Case::kBaseValue) {
      AddKeyVal("a", 10, kTypeValue, "v");
    }

    ASSERT_TRUE(Run(0, test_case == Case::kAtBottom).IsMergeInProgress());
    ASSERT_EQ(MergeHelper::Outcome::kUncombined, merge_helper_->outcome());
    ASSERT_EQ(3U, merge_helper_->keys().size());
    for (size_t i = 0; i < 3; ++i) {
      ASSERT_EQ(ks_[2 - i], merge_helper_->keys()[i]);
      ASSERT_EQ(vs_[2 - i], merge_helper_->values()[i].ToString());
    }
  }
}

// FullMergeV4() can return one of its operands. The result type follows that
// operand: an entity operand gives an entity, a plain operand a plain value.
TEST_F(MergeHelperTest, EntityOperandsExistingOperandResult) {
  for (int index : {0, 1}) {
    SCOPED_TRACE("index=" + std::to_string(index));
    merge_op_ = std::make_shared<test::PickOperandMergeOperator>(index);
    ks_.clear();
    vs_.clear();
    AddKeyVal("a", 30, kTypeMerge, "p");
    AddEntity("a", 20, kTypeMergeEntity, {{"c", "c1"}});

    ASSERT_OK(Run(0, true));
    if (index == 0) {
      CheckOutput(0, "a", 30, kTypeWideColumnEntity, {{"c", "c1"}});
    } else {
      ASSERT_EQ(test::KeyStr("a", 30, kTypeValue), merge_helper_->keys()[0]);
      ASSERT_EQ("p", merge_helper_->values()[0]);
    }
  }

  // An index out of range is a failed merge.
  merge_op_ = std::make_shared<test::PickOperandMergeOperator>(5);
  ks_.clear();
  vs_.clear();
  AddKeyVal("a", 30, kTypeMerge, "p");
  ASSERT_TRUE(Run(0, true).IsCorruption());
}

// The point-lookup form of TimedFullMerge() returns an entity operand result
// as columns, or as its default column for a plain-value read.
TEST_F(MergeHelperTest, EntityOperandResultForPointLookup) {
  test::PickOperandMergeOperator merge_op(-1);
  std::string entity;
  ASSERT_OK(
      WideColumnSerialization::Serialize({{"", "d"}, {"c", "c1"}}, entity));
  const std::vector<Slice> operands{"p", entity};
  const std::vector<ValueType> types{kTypeMerge, kTypeMergeEntity};

  std::string value;
  ASSERT_OK(MergeHelper::TimedFullMerge(
      &merge_op, merge_op.SupportsEntityOperands(), "a",
      MergeHelper::kNoBaseValue, operands, &types, nullptr /* logger */,
      nullptr /* statistics */, SystemClock::Default().get(),
      false /* update_num_ops_stats */, nullptr /* op_failure_scope */, &value,
      static_cast<PinnableWideColumns*>(nullptr)));
  ASSERT_EQ("d", value);

  PinnableWideColumns result;
  ASSERT_OK(MergeHelper::TimedFullMerge(
      &merge_op, merge_op.SupportsEntityOperands(), "a",
      MergeHelper::kNoBaseValue, operands, &types, nullptr /* logger */,
      nullptr /* statistics */, SystemClock::Default().get(),
      false /* update_num_ops_stats */, nullptr /* op_failure_scope */,
      static_cast<std::string*>(nullptr), &result));
  ASSERT_EQ((WideColumns{{"", "d"}, {"c", "c1"}}), result.columns());

  // An operator without entity operand support fails with NotSupported and
  // kMustMerge, so flush and compaction keep the operands.
  auto string_append = MergeOperators::CreateStringAppendOperator();
  MergeOperator::OpFailureScope scope = MergeOperator::OpFailureScope::kDefault;
  const Status s = MergeHelper::TimedFullMerge(
      string_append.get(), string_append->SupportsEntityOperands(), "a",
      MergeHelper::kNoBaseValue, operands, &types, nullptr /* logger */,
      nullptr /* statistics */, SystemClock::Default().get(),
      false /* update_num_ops_stats */, &scope, &value,
      static_cast<PinnableWideColumns*>(nullptr));
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  ASSERT_EQ(MergeOperator::OpFailureScope::kMustMerge, scope);
}

// The default FullMergeV4() calls FullMergeV3() when every operand is plain,
// and maps a returned operand to its index. With an entity operand it fails
// with kMustMerge. The default PartialMergeMultiV2() keeps entity operands.
TEST_F(MergeHelperTest, DefaultEntityOperandFallbacks) {
  // Wraps the put operator (the newest operand wins) and only opts in to
  // entity operands.
  class OptInPutOperator : public MergeOperator {
   public:
    OptInPutOperator() : put_(MergeOperators::CreatePutOperator()) {}
    const char* Name() const override { return "OptInPutOperator"; }
    bool SupportsEntityOperands() const override { return true; }
    bool FullMergeV3(const MergeOperationInputV3& merge_in,
                     MergeOperationOutputV3* merge_out) const override {
      return put_->FullMergeV3(merge_in, merge_out);
    }
    bool PartialMergeMulti(const Slice& key,
                           const std::deque<Slice>& operand_list,
                           std::string* new_value,
                           Logger* logger) const override {
      return put_->PartialMergeMulti(key, operand_list, new_value, logger);
    }

   private:
    std::shared_ptr<MergeOperator> put_;
  };
  merge_op_ = std::make_shared<OptInPutOperator>();

  AddKeyVal("a", 30, kTypeMerge, "p2");
  AddKeyVal("a", 20, kTypeMerge, "p1");
  ASSERT_OK(Run(0, true));
  ASSERT_EQ(test::KeyStr("a", 30, kTypeValue), merge_helper_->keys()[0]);
  ASSERT_EQ("p2", merge_helper_->values()[0]);

  ks_.clear();
  vs_.clear();
  AddKeyVal("a", 30, kTypeMerge, "p2");
  AddEntity("a", 20, kTypeMergeEntity, {{"c", "c1"}});
  ASSERT_TRUE(Run(0, true).IsMergeInProgress());
  ASSERT_EQ(2U, merge_helper_->keys().size());

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kUncombined, merge_helper_->outcome());
  ASSERT_EQ(2U, merge_helper_->keys().size());
}

// The compaction filter sees an entity operand as kMergeOperandEntity with its
// columns, and can keep, remove or replace it. kChangeWideColumnEntity on a
// plain operand drops the operand.
TEST_F(MergeHelperTest, FilterEntityOperands) {
  class EntityOperandFilter : public CompactionFilter {
   public:
    const char* Name() const override { return "EntityOperandFilter"; }
    Decision FilterV3(
        int /* level */, const Slice& /* key */, ValueType value_type,
        const Slice* existing_value, const WideColumns* existing_columns,
        std::string* new_value,
        std::vector<std::pair<std::string, std::string>>* new_columns,
        std::string* /* skip_until */) const override {
      if (value_type != ValueType::kMergeOperandEntity) {
        EXPECT_EQ(ValueType::kMergeOperand, value_type);
        EXPECT_NE(nullptr, existing_value);
        if (*existing_value == "plain_to_entity") {
          // A plain operand gets no new_columns output.
          EXPECT_EQ(nullptr, new_columns);
          return Decision::kChangeWideColumnEntity;
        }
        return Decision::kKeep;
      }
      EXPECT_EQ(nullptr, existing_value);
      EXPECT_EQ(1U, existing_columns->size());
      const Slice decision = existing_columns->front().value();
      if (decision == "remove") {
        return Decision::kRemove;
      }
      if (decision == "to_plain") {
        *new_value = "plain";
        return Decision::kChangeValue;
      }
      if (decision == "to_entity") {
        new_columns->emplace_back("z", "z1");
        new_columns->emplace_back("y", "y1");
        return Decision::kChangeWideColumnEntity;
      }
      return Decision::kKeep;
    }
  };
  // Without a base value or the bottom level, nothing is merged, so the
  // output shows each filter decision.
  merge_op_ = std::make_shared<test::PickOperandMergeOperator>(-1);
  order_filter_.reset(new EntityOperandFilter());
  AddEntity("a", 50, kTypeMergeEntity, {{"c", "keep"}});
  AddEntity("a", 40, kTypeMergeEntity, {{"c", "remove"}});
  AddEntity("a", 30, kTypeMergeEntity, {{"c", "to_plain"}});
  AddEntity("a", 20, kTypeMergeEntity, {{"c", "to_entity"}});
  AddKeyVal("a", 15, kTypeMerge, "plain_to_entity");
  AddKeyVal("a", 10, kTypeMerge, "p");

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(4U, merge_helper_->keys().size());
  ASSERT_EQ(test::KeyStr("a", 10, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ("p", merge_helper_->values()[0]);
  CheckOutput(1, "a", 20, kTypeMergeEntity, {{"y", "y1"}, {"z", "z1"}});
  ASSERT_EQ(test::KeyStr("a", 30, kTypeMerge), merge_helper_->keys()[2]);
  ASSERT_EQ("plain", merge_helper_->values()[2]);
  CheckOutput(3, "a", 50, kTypeMergeEntity, {{"c", "keep"}});
}

// Changes an entity operand with a column "to_plain" to a plain operand.
class ToPlainFilter : public CompactionFilter {
 public:
  const char* Name() const override { return "ToPlainFilter"; }
  Decision FilterV3(
      int /* level */, const Slice& /* key */, ValueType value_type,
      const Slice* /* existing_value */, const WideColumns* existing_columns,
      std::string* new_value,
      std::vector<std::pair<std::string, std::string>>* /* new_columns */,
      std::string* /* skip_until */) const override {
    if (value_type == ValueType::kMergeOperandEntity &&
        existing_columns->front().name() == "to_plain") {
      *new_value = "p";
      return Decision::kChangeValue;
    }
    return Decision::kKeep;
  }
};

// A compaction filter changes the type of the newest operand, and then the
// partial merge gives a result of another type. The output key has the type of
// the result.
TEST_F(MergeHelperTest, FilterChangesOperandTypeBeforePartialMerge) {
  merge_op_ = std::make_shared<test::ColumnUpsertMergeOperator>();
  order_filter_.reset(new ToPlainFilter());
  AddEntity("a", 30, kTypeMergeEntity, {{"to_plain", "x"}});
  AddEntity("a", 20, kTypeMergeEntity, {{"c", "c1"}});

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kPartial, merge_helper_->outcome());
  ASSERT_EQ(1U, merge_helper_->keys().size());
  CheckOutput(0, "a", 30, kTypeMergeEntity, {{"", "p"}, {"c", "c1"}});
}

// The merge operator does not support entity operands, and a compaction filter
// changes the only entity operand to a plain one. So all operands are plain,
// and the partial merge runs. The output key has the plain operand type.
TEST_F(MergeHelperTest, FilterMakesOperandsPlainForPlainPartialMerge) {
  merge_op_ = MergeOperators::CreateStringAppendOperator();
  order_filter_.reset(new ToPlainFilter());
  AddEntity("a", 30, kTypeMergeEntity, {{"to_plain", "x"}});
  AddKeyVal("a", 20, kTypeMerge, "q");

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kPartial, merge_helper_->outcome());
  ASSERT_EQ(1U, merge_helper_->keys().size());
  ASSERT_EQ(test::KeyStr("a", 30, kTypeMerge), merge_helper_->keys()[0]);
  ASSERT_EQ("q,p", merge_helper_->values()[0]);
}

// A filter that only implements FilterV2() keeps entity operands (the default
// FilterV3() keeps them without calling FilterV2()).
TEST_F(MergeHelperTest, LegacyFilterKeepsEntityOperands) {
  merge_op_ = std::make_shared<test::PickOperandMergeOperator>(-1);
  filter_.reset(new test::FilterNumber(5U));
  AddEntity("a", 30, kTypeMergeEntity, {{"c", "c1"}});
  AddKeyVal("a", 20, kTypeMerge, test::EncodeInt(5U));
  AddKeyVal("a", 10, kTypeMerge, test::EncodeInt(4U));

  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(2U, merge_helper_->keys().size());
  ASSERT_EQ(test::KeyStr("a", 10, kTypeMerge), merge_helper_->keys()[0]);
  CheckOutput(1, "a", 30, kTypeMergeEntity, {{"c", "c1"}});
}

// A corrupt entity operand payload: the compaction filter path returns the
// decode error, a partial merge keeps the operands, and a full merge fails
// with Corruption and the default failure scope (kTryMerge).
TEST_F(MergeHelperTest, CorruptEntityOperand) {
  // An incomplete varint, so the entity cannot be decoded.
  const std::string corrupt_entity = "\xff";

  // Filter path.
  merge_op_ = std::make_shared<test::ColumnUpsertMergeOperator>();
  filter_.reset(new test::FilterNumber(5U));
  AddKeyVal("a", 30, kTypeMergeEntity, corrupt_entity);
  ASSERT_TRUE(Run(0, false).IsCorruption());
  filter_.reset();

  // Partial merge path: the operands stay unmerged and unchanged.
  ks_.clear();
  vs_.clear();
  AddKeyVal("a", 30, kTypeMerge, "p");
  AddKeyVal("a", 20, kTypeMergeEntity, corrupt_entity);
  ASSERT_TRUE(Run(0, false).IsMergeInProgress());
  ASSERT_EQ(MergeHelper::Outcome::kUncombined, merge_helper_->outcome());
  ASSERT_EQ(2U, merge_helper_->keys().size());
  for (size_t i = 0; i < 2; ++i) {
    ASSERT_EQ(ks_[1 - i], merge_helper_->keys()[i]);
    ASSERT_EQ(vs_[1 - i], merge_helper_->values()[i].ToString());
  }

  // Full merge path.
  ASSERT_TRUE(Run(0, true).IsCorruption());
  const std::vector<Slice> operands{"p", corrupt_entity};
  const std::vector<ValueType> types{kTypeMerge, kTypeMergeEntity};
  std::shared_ptr<Statistics> stats = CreateDBStatistics();
  MergeOperator::OpFailureScope scope = MergeOperator::OpFailureScope::kDefault;
  std::string value;
  const Status s = MergeHelper::TimedFullMerge(
      merge_op_.get(), merge_op_->SupportsEntityOperands(), "a",
      MergeHelper::kNoBaseValue, operands, &types, nullptr /* logger */,
      stats.get(), SystemClock::Default().get(),
      false /* update_num_ops_stats */, &scope, &value,
      static_cast<PinnableWideColumns*>(nullptr));
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_EQ(MergeOperator::OpFailureScope::kTryMerge, scope);
  ASSERT_EQ(1U, stats->getTickerCount(NUMBER_MERGE_FAILURES));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
