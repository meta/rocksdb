//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <array>
#include <cctype>
#include <functional>
#include <memory>
#include <thread>

#include "db/db_test_util.h"
#include "db/wide/wide_column_test_util.h"
#include "db/wide/wide_columns_helper.h"
#include "db/write_batch_internal.h"
#include "db/write_callback.h"
#include "db/write_thread.h"
#include "port/stack_trace.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/stackable_db.h"
#include "test_util/entity_merge_test_util.h"
#include "test_util/simple_external_table_factory.h"
#include "test_util/testutil.h"
#include "util/defer.h"
#include "util/overload.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

// Use shared test utilities for Wide Column + Blob integration tests
using wide_column_test_util::GenerateLargeValue;
using wide_column_test_util::GenerateSmallValue;
using wide_column_test_util::GetOptionsForBlobTest;

class DBWideBasicTest : public DBTestBase {
 protected:
  explicit DBWideBasicTest()
      : DBTestBase("db_wide_basic_test", /* env_do_fsync */ false) {}

  Options GetBlobTestOptions() {
    return wide_column_test_util::GetOptionsForBlobTest(GetDefaultOptions());
  }

  Options GetDirectWriteOptions() {
    return wide_column_test_util::GetDirectWriteOptions(GetDefaultOptions());
  }

  // Helper: runs the EntityBlobAfterFlush test logic with the given options.
  void RunEntityBlobAfterFlush(const Options& options);

  // Helper: runs the EntityBlobAfterCompaction test logic with the given
  // options.
  void RunEntityBlobAfterCompaction(const Options& options);

  // Helper: runs the CompactionFilterWithBlobGC test logic with the given
  // options. The options must have compaction_filter already set.
  void RunCompactionFilterWithBlobGC(const Options& options,
                                     std::atomic<int>* ttl_threshold);
};

TEST_F(DBWideBasicTest, PutEntity) {
  Options options = GetDefaultOptions();

  // Write a couple of wide-column entities and a plain old key-value, then read
  // them back.
  constexpr char first_key[] = "first";
  constexpr char first_value_of_default_column[] = "hello";
  WideColumns first_columns{
      {kDefaultWideColumnName, first_value_of_default_column},
      {"attr_name1", "foo"},
      {"attr_name2", "bar"}};

  constexpr char second_key[] = "second";
  WideColumns second_columns{{"attr_one", "two"}, {"attr_three", "four"}};

  constexpr char third_key[] = "third";
  constexpr char third_value[] = "baz";

  auto verify = [&]() {
    const WideColumns expected_third_columns{
        {kDefaultWideColumnName, third_value}};

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), first_key,
                         &result));
      ASSERT_EQ(result, first_value_of_default_column);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), first_columns);
    }

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), second_key,
                         &result));
      ASSERT_TRUE(result.empty());
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), second_columns);
    }

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), third_key,
                         &result));
      ASSERT_EQ(result, third_value);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               third_key, &result));

      ASSERT_EQ(result.columns(), expected_third_columns);
    }

    {
      constexpr size_t num_keys = 3;

      std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};
      std::array<PinnableSlice, num_keys> values;
      std::array<Status, num_keys> statuses;

      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                    keys.data(), values.data(), statuses.data());

      ASSERT_OK(statuses[0]);
      ASSERT_EQ(values[0], first_value_of_default_column);

      ASSERT_OK(statuses[1]);
      ASSERT_TRUE(values[1].empty());

      ASSERT_OK(statuses[2]);
      ASSERT_EQ(values[2], third_value);
    }

    {
      constexpr size_t num_keys = 3;

      std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};
      std::array<PinnableWideColumns, num_keys> results;
      std::array<Status, num_keys> statuses;

      db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                          keys.data(), results.data(), statuses.data());

      ASSERT_OK(statuses[0]);
      ASSERT_EQ(results[0].columns(), first_columns);

      ASSERT_OK(statuses[1]);
      ASSERT_EQ(results[1].columns(), second_columns);

      ASSERT_OK(statuses[2]);
      ASSERT_EQ(results[2].columns(), expected_third_columns);
    }

    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_value_of_default_column);
      ASSERT_EQ(iter->columns(), first_columns);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_EQ(iter->columns(), second_columns);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), third_value);
      ASSERT_EQ(iter->columns(), expected_third_columns);

      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());

      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), third_value);
      ASSERT_EQ(iter->columns(), expected_third_columns);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_TRUE(iter->value().empty());
      ASSERT_EQ(iter->columns(), second_columns);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_value_of_default_column);
      ASSERT_EQ(iter->columns(), first_columns);

      iter->Prev();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
  };

  // Use the DB::PutEntity API to write the first entity
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           first_key, first_columns));

  // Use WriteBatch to write the second entity
  WriteBatch batch;
  ASSERT_OK(
      batch.PutEntity(db_->DefaultColumnFamily(), second_key, second_columns));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  // Use Put to write the plain key-value
  ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), third_key,
                     third_value));

  // Try reading from memtable
  verify();

  // Try reading after recovery
  Close();
  options.avoid_flush_during_recovery = true;
  Reopen(options);

  verify();

  // Try reading from storage
  ASSERT_OK(Flush());

  verify();

  // Reopen as Readonly DB and verify
  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  verify();
}

TEST_F(DBWideBasicTest, PutEntityColumnFamily) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"corinthian"}, options);

  // Use the DB::PutEntity API
  constexpr char first_key[] = "first";
  WideColumns first_columns{{"attr_name1", "foo"}, {"attr_name2", "bar"}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), handles_[1], first_key, first_columns));

  // Use WriteBatch
  constexpr char second_key[] = "second";
  WideColumns second_columns{{"attr_one", "two"}, {"attr_three", "four"}};

  WriteBatch batch;
  ASSERT_OK(batch.PutEntity(handles_[1], second_key, second_columns));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
}

TEST_F(DBWideBasicTest, GetEntityAsPinnableAttributeGroups) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"hot_cf", "cold_cf"}, options);

  constexpr int kDefaultCfHandleIndex = 0;
  constexpr int kHotCfHandleIndex = 1;
  constexpr int kColdCfHandleIndex = 2;

  constexpr char first_key[] = "first";
  WideColumns first_default_columns{
      {"default_cf_col_1_name", "first_key_default_cf_col_1_value"},
      {"default_cf_col_2_name", "first_key_default_cf_col_2_value"}};
  WideColumns first_hot_columns{
      {"hot_cf_col_1_name", "first_key_hot_cf_col_1_value"},
      {"hot_cf_col_2_name", "first_key_hot_cf_col_2_value"}};
  WideColumns first_cold_columns{
      {"cold_cf_col_1_name", "first_key_cold_cf_col_1_value"}};

  constexpr char second_key[] = "second";
  WideColumns second_hot_columns{
      {"hot_cf_col_1_name", "second_key_hot_cf_col_1_value"}};
  WideColumns second_cold_columns{
      {"cold_cf_col_1_name", "second_key_cold_cf_col_1_value"}};

  AttributeGroups first_key_attribute_groups{
      AttributeGroup(handles_[kDefaultCfHandleIndex], first_default_columns),
      AttributeGroup(handles_[kHotCfHandleIndex], first_hot_columns),
      AttributeGroup(handles_[kColdCfHandleIndex], first_cold_columns)};
  AttributeGroups second_key_attribute_groups{
      AttributeGroup(handles_[kHotCfHandleIndex], second_hot_columns),
      AttributeGroup(handles_[kColdCfHandleIndex], second_cold_columns)};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), first_key, first_key_attribute_groups));
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), second_key, second_key_attribute_groups));

  std::vector<ColumnFamilyHandle*> all_cfs = handles_;
  std::vector<ColumnFamilyHandle*> default_and_hot_cfs{
      {handles_[kDefaultCfHandleIndex], handles_[kHotCfHandleIndex]}};
  std::vector<ColumnFamilyHandle*> hot_and_cold_cfs{
      {handles_[kHotCfHandleIndex], handles_[kColdCfHandleIndex]}};
  std::vector<ColumnFamilyHandle*> default_null_and_hot_cfs{
      handles_[kDefaultCfHandleIndex], nullptr, handles_[kHotCfHandleIndex],
      nullptr};
  auto create_result =
      [](const std::vector<ColumnFamilyHandle*>& column_families)
      -> PinnableAttributeGroups {
    PinnableAttributeGroups result;
    for (size_t i = 0; i < column_families.size(); ++i) {
      result.emplace_back(column_families[i]);
    }
    return result;
  };
  {
    // Case 1. Invalid Argument (passing in null CF)
    AttributeGroups ag{
        AttributeGroup(nullptr, first_default_columns),
        AttributeGroup(handles_[kHotCfHandleIndex], first_hot_columns)};
    ASSERT_NOK(db_->PutEntity(WriteOptions(), first_key, ag));

    PinnableAttributeGroups result = create_result(default_null_and_hot_cfs);
    Status s = db_->GetEntity(ReadOptions(), first_key, &result);
    ASSERT_NOK(s);
    ASSERT_TRUE(s.IsInvalidArgument());
    // Valid CF, but failed with Incomplete status due to other attribute groups
    ASSERT_TRUE(result[0].status().IsIncomplete());
    // Null CF
    ASSERT_TRUE(result[1].status().IsInvalidArgument());
    // Valid CF, but failed with Incomplete status due to other attribute groups
    ASSERT_TRUE(result[2].status().IsIncomplete());
    // Null CF, but failed with Incomplete status because the nullcheck break
    // out early in the loop
    ASSERT_TRUE(result[3].status().IsIncomplete());
  }
  {
    // Case 2. Get first key from default cf and hot_cf and second key from
    // hot_cf and cold_cf
    constexpr size_t num_column_families = 2;
    PinnableAttributeGroups first_key_result =
        create_result(default_and_hot_cfs);
    PinnableAttributeGroups second_key_result = create_result(hot_and_cold_cfs);

    // GetEntity for first_key
    ASSERT_OK(db_->GetEntity(ReadOptions(), first_key, &first_key_result));
    ASSERT_EQ(num_column_families, first_key_result.size());
    // We expect to get values for all keys and CFs
    for (size_t i = 0; i < num_column_families; ++i) {
      ASSERT_OK(first_key_result[i].status());
    }
    // verify values for first key (default cf and hot cf)
    ASSERT_EQ(first_default_columns, first_key_result[0].columns());
    ASSERT_EQ(first_hot_columns, first_key_result[1].columns());

    // GetEntity for second_key
    ASSERT_OK(db_->GetEntity(ReadOptions(), second_key, &second_key_result));
    ASSERT_EQ(num_column_families, second_key_result.size());
    // We expect to get values for all keys and CFs
    for (size_t i = 0; i < num_column_families; ++i) {
      ASSERT_OK(second_key_result[i].status());
    }
    // verify values for second key (hot cf and cold cf)
    ASSERT_EQ(second_hot_columns, second_key_result[0].columns());
    ASSERT_EQ(second_cold_columns, second_key_result[1].columns());
  }
  {
    // Case 3. Get first key and second key from all cfs. For the second key, we
    // don't expect to get columns from default cf.
    constexpr size_t num_column_families = 3;
    PinnableAttributeGroups first_key_result = create_result(all_cfs);
    PinnableAttributeGroups second_key_result = create_result(all_cfs);

    // GetEntity for first_key
    ASSERT_OK(db_->GetEntity(ReadOptions(), first_key, &first_key_result));
    ASSERT_EQ(num_column_families, first_key_result.size());
    // We expect to get values for all keys and CFs
    for (size_t i = 0; i < num_column_families; ++i) {
      ASSERT_OK(first_key_result[i].status());
    }
    // verify values for first key
    ASSERT_EQ(first_default_columns, first_key_result[0].columns());
    ASSERT_EQ(first_hot_columns, first_key_result[1].columns());
    ASSERT_EQ(first_cold_columns, first_key_result[2].columns());

    // GetEntity for second_key
    ASSERT_OK(db_->GetEntity(ReadOptions(), second_key, &second_key_result));
    ASSERT_EQ(num_column_families, second_key_result.size());
    // key does not exist in default cf
    ASSERT_NOK(second_key_result[0].status());
    ASSERT_TRUE(second_key_result[0].status().IsNotFound());

    // verify values for second key (hot cf and cold cf)
    ASSERT_OK(second_key_result[1].status());
    ASSERT_OK(second_key_result[2].status());
    ASSERT_EQ(second_hot_columns, second_key_result[1].columns());
    ASSERT_EQ(second_cold_columns, second_key_result[2].columns());
  }
}

TEST_F(DBWideBasicTest, MultiCFMultiGetEntity) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"corinthian"}, options);

  constexpr char first_key[] = "first";
  WideColumns first_columns{{"attr_name1", "foo"}, {"attr_name2", "bar"}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           first_key, first_columns));

  constexpr char second_key[] = "second";
  WideColumns second_columns{{"attr_one", "two"}, {"attr_three", "four"}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), handles_[1], second_key, second_columns));

  constexpr size_t num_keys = 2;

  std::array<ColumnFamilyHandle*, num_keys> column_families{
      {db_->DefaultColumnFamily(), handles_[1]}};
  std::array<Slice, num_keys> keys{{first_key, second_key}};
  std::array<PinnableWideColumns, num_keys> results;
  std::array<Status, num_keys> statuses;

  db_->MultiGetEntity(ReadOptions(), num_keys, column_families.data(),
                      keys.data(), results.data(), statuses.data());

  ASSERT_OK(statuses[0]);
  ASSERT_EQ(results[0].columns(), first_columns);

  ASSERT_OK(statuses[1]);
  ASSERT_EQ(results[1].columns(), second_columns);
}

TEST_F(DBWideBasicTest, MultiCFMultiGetEntityAsPinnableAttributeGroups) {
  Options options = GetDefaultOptions();
  CreateAndReopenWithCF({"hot_cf", "cold_cf"}, options);

  constexpr int kDefaultCfHandleIndex = 0;
  constexpr int kHotCfHandleIndex = 1;
  constexpr int kColdCfHandleIndex = 2;

  constexpr char first_key[] = "first";
  WideColumns first_default_columns{
      {"default_cf_col_1_name", "first_key_default_cf_col_1_value"},
      {"default_cf_col_2_name", "first_key_default_cf_col_2_value"}};
  WideColumns first_hot_columns{
      {"hot_cf_col_1_name", "first_key_hot_cf_col_1_value"},
      {"hot_cf_col_2_name", "first_key_hot_cf_col_2_value"}};
  WideColumns first_cold_columns{
      {"cold_cf_col_1_name", "first_key_cold_cf_col_1_value"}};
  constexpr char second_key[] = "second";
  WideColumns second_hot_columns{
      {"hot_cf_col_1_name", "second_key_hot_cf_col_1_value"}};
  WideColumns second_cold_columns{
      {"cold_cf_col_1_name", "second_key_cold_cf_col_1_value"}};

  AttributeGroups first_key_attribute_groups{
      AttributeGroup(handles_[kDefaultCfHandleIndex], first_default_columns),
      AttributeGroup(handles_[kHotCfHandleIndex], first_hot_columns),
      AttributeGroup(handles_[kColdCfHandleIndex], first_cold_columns)};
  AttributeGroups second_key_attribute_groups{
      AttributeGroup(handles_[kHotCfHandleIndex], second_hot_columns),
      AttributeGroup(handles_[kColdCfHandleIndex], second_cold_columns)};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), first_key, first_key_attribute_groups));
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), second_key, second_key_attribute_groups));

  constexpr size_t num_keys = 2;
  std::array<Slice, num_keys> keys = {first_key, second_key};
  std::vector<ColumnFamilyHandle*> all_cfs = handles_;
  std::vector<ColumnFamilyHandle*> default_and_hot_cfs{
      {handles_[kDefaultCfHandleIndex], handles_[kHotCfHandleIndex]}};
  std::vector<ColumnFamilyHandle*> hot_and_cold_cfs{
      {handles_[kHotCfHandleIndex], handles_[kColdCfHandleIndex]}};
  std::vector<ColumnFamilyHandle*> null_and_hot_cfs{
      nullptr, handles_[kHotCfHandleIndex], nullptr};
  auto create_result =
      [](const std::vector<ColumnFamilyHandle*>& column_families)
      -> PinnableAttributeGroups {
    PinnableAttributeGroups result;
    for (size_t i = 0; i < column_families.size(); ++i) {
      result.emplace_back(column_families[i]);
    }
    return result;
  };
  {
    // Check for invalid read option argument
    ReadOptions read_options;
    read_options.io_activity = Env::IOActivity::kGetEntity;
    std::vector<PinnableAttributeGroups> results;
    results.reserve(num_keys);
    for (size_t i = 0; i < num_keys; ++i) {
      results.emplace_back(create_result(all_cfs));
    }
    db_->MultiGetEntity(read_options, num_keys, keys.data(), results.data());
    for (size_t i = 0; i < num_keys; ++i) {
      for (size_t j = 0; j < all_cfs.size(); ++j) {
        ASSERT_NOK(results[i][j].status());
        ASSERT_TRUE(results[i][j].status().IsInvalidArgument());
      }
    }
    // Check for invalid column family in Attribute Group result
    results.clear();
    results.emplace_back(create_result(null_and_hot_cfs));
    results.emplace_back(create_result(all_cfs));
    db_->MultiGetEntity(ReadOptions(), num_keys, keys.data(), results.data());

    // First one failed due to null CFs in the AttributeGroup
    // Null CF
    ASSERT_NOK(results[0][0].status());
    ASSERT_TRUE(results[0][0].status().IsInvalidArgument());
    // Valid CF, but failed with incomplete status because of other attribute
    // groups
    ASSERT_NOK(results[0][1].status());
    ASSERT_TRUE(results[0][1].status().IsIncomplete());
    // Null CF
    ASSERT_NOK(results[0][2].status());
    ASSERT_TRUE(results[0][2].status().IsInvalidArgument());

    // Second one failed with Incomplete because first one failed
    ASSERT_NOK(results[1][0].status());
    ASSERT_TRUE(results[1][0].status().IsIncomplete());
    ASSERT_NOK(results[1][1].status());
    ASSERT_TRUE(results[1][1].status().IsIncomplete());
    ASSERT_NOK(results[1][2].status());
    ASSERT_TRUE(results[1][2].status().IsIncomplete());
  }
  {
    // Case 1. Get first key from default cf and hot_cf and second key from
    // hot_cf and cold_cf
    std::vector<PinnableAttributeGroups> results;
    PinnableAttributeGroups first_key_result =
        create_result(default_and_hot_cfs);
    PinnableAttributeGroups second_key_result = create_result(hot_and_cold_cfs);
    results.emplace_back(std::move(first_key_result));
    results.emplace_back(std::move(second_key_result));

    db_->MultiGetEntity(ReadOptions(), num_keys, keys.data(), results.data());
    ASSERT_EQ(2, results.size());
    // We expect to get values for all keys and CFs
    for (size_t i = 0; i < num_keys; ++i) {
      for (size_t j = 0; j < 2; ++j) {
        ASSERT_OK(results[i][j].status());
      }
    }
    // verify values for first key (default cf and hot cf)
    ASSERT_EQ(2, results[0].size());
    ASSERT_EQ(first_default_columns, results[0][0].columns());
    ASSERT_EQ(first_hot_columns, results[0][1].columns());

    // verify values for second key (hot cf and cold cf)
    ASSERT_EQ(2, results[1].size());
    ASSERT_EQ(second_hot_columns, results[1][0].columns());
    ASSERT_EQ(second_cold_columns, results[1][1].columns());
  }
  {
    // Case 2. Get first key and second key from all cfs. For the second key, we
    // don't expect to get columns from default cf.
    std::vector<PinnableAttributeGroups> results;
    PinnableAttributeGroups first_key_result = create_result(all_cfs);
    PinnableAttributeGroups second_key_result = create_result(all_cfs);
    results.emplace_back(std::move(first_key_result));
    results.emplace_back(std::move(second_key_result));

    db_->MultiGetEntity(ReadOptions(), num_keys, keys.data(), results.data());
    // verify first key
    for (size_t i = 0; i < all_cfs.size(); ++i) {
      ASSERT_OK(results[0][i].status());
    }
    ASSERT_EQ(3, results[0].size());
    ASSERT_EQ(first_default_columns, results[0][0].columns());
    ASSERT_EQ(first_hot_columns, results[0][1].columns());
    ASSERT_EQ(first_cold_columns, results[0][2].columns());

    // verify second key
    // key does not exist in default cf
    ASSERT_NOK(results[1][0].status());
    ASSERT_TRUE(results[1][0].status().IsNotFound());
    ASSERT_TRUE(results[1][0].columns().empty());

    // key exists in hot_cf and cold_cf
    ASSERT_OK(results[1][1].status());
    ASSERT_EQ(second_hot_columns, results[1][1].columns());
    ASSERT_OK(results[1][2].status());
    ASSERT_EQ(second_cold_columns, results[1][2].columns());
  }
}

TEST_F(DBWideBasicTest, MergePlainKeyValue) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(options);

  // Put + Merge
  constexpr char first_key[] = "first";
  constexpr char first_base_value[] = "hello";
  constexpr char first_merge_op[] = "world";

  // Delete + Merge
  constexpr char second_key[] = "second";
  constexpr char second_merge_op[] = "foo";

  // Merge without any preceding KV
  constexpr char third_key[] = "third";
  constexpr char third_merge_op[] = "bar";

  auto write_base = [&]() {
    // Write "base" KVs: a Put for the 1st key and a Delete for the 2nd one;
    // note there is no "base" KV for the 3rd
    ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), first_key,
                       first_base_value));
    ASSERT_OK(
        db_->Delete(WriteOptions(), db_->DefaultColumnFamily(), second_key));
  };

  auto write_merge = [&]() {
    // Write Merge operands
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), first_key,
                         first_merge_op));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), second_key,
                         second_merge_op));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), third_key,
                         third_merge_op));
  };

  const std::string expected_first_column(std::string(first_base_value) + "," +
                                          first_merge_op);
  const WideColumns expected_first_columns{
      {kDefaultWideColumnName, expected_first_column}};
  const WideColumns expected_second_columns{
      {kDefaultWideColumnName, second_merge_op}};
  const WideColumns expected_third_columns{
      {kDefaultWideColumnName, third_merge_op}};

  auto verify = [&]() {
    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), expected_first_columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), expected_second_columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               third_key, &result));

      ASSERT_EQ(result.columns(), expected_third_columns);
    }

    {
      constexpr size_t num_keys = 3;

      std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};
      std::array<PinnableWideColumns, num_keys> results;
      std::array<Status, num_keys> statuses;

      db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                          keys.data(), results.data(), statuses.data());

      ASSERT_OK(statuses[0]);
      ASSERT_EQ(results[0].columns(), expected_first_columns);

      ASSERT_OK(statuses[1]);
      ASSERT_EQ(results[1].columns(), expected_second_columns);

      ASSERT_OK(statuses[2]);
      ASSERT_EQ(results[2].columns(), expected_third_columns);
    }

    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), expected_first_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_first_columns);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), expected_second_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_second_columns);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), expected_third_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_third_columns);

      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());

      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), expected_third_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_third_columns);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), expected_second_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_second_columns);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), expected_first_columns[0].value());
      ASSERT_EQ(iter->columns(), expected_first_columns);

      iter->Prev();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
  };

  {
    // Base KVs (if any) and Merge operands both in memtable (note: we take a
    // snapshot in between to make sure they do not get reconciled during the
    // subsequent flush)
    write_base();
    ManagedSnapshot snapshot(db_.get());
    write_merge();
    verify();

    // Base KVs (if any) and Merge operands both in storage
    ASSERT_OK(Flush());
    verify();
  }

  // Base KVs (if any) in storage, Merge operands in memtable
  DestroyAndReopen(options);
  write_base();
  ASSERT_OK(Flush());
  write_merge();
  verify();
}

TEST_F(DBWideBasicTest, MergeEntity) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;

  const std::string delim("|");
  options.merge_operator = MergeOperators::CreateStringAppendOperator(delim);

  Reopen(options);

  // Test Merge with two entities: one that has the default column and one that
  // doesn't
  constexpr char first_key[] = "first";
  WideColumns first_columns{{kDefaultWideColumnName, "a"},
                            {"attr_name1", "foo"},
                            {"attr_name2", "bar"}};
  constexpr char first_merge_operand[] = "bla1";

  constexpr char second_key[] = "second";
  WideColumns second_columns{{"attr_one", "two"}, {"attr_three", "four"}};
  constexpr char second_merge_operand[] = "bla2";

  auto write_base = [&]() {
    // Use the DB::PutEntity API
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             first_key, first_columns));

    // Use WriteBatch
    WriteBatch batch;
    ASSERT_OK(batch.PutEntity(db_->DefaultColumnFamily(), second_key,
                              second_columns));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  };

  auto write_merge = [&]() {
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), first_key,
                         first_merge_operand));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), second_key,
                         second_merge_operand));
  };

  const std::string first_expected_default(first_columns[0].value().ToString() +
                                           delim + first_merge_operand);
  const std::string second_expected_default(delim + second_merge_operand);

  auto verify_basic = [&]() {
    WideColumns first_expected_columns{
        {kDefaultWideColumnName, first_expected_default},
        first_columns[1],
        first_columns[2]};

    WideColumns second_expected_columns{
        {kDefaultWideColumnName, second_expected_default},
        second_columns[0],
        second_columns[1]};

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), first_key,
                         &result));
      ASSERT_EQ(result, first_expected_default);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), first_expected_columns);
    }

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), second_key,
                         &result));
      ASSERT_EQ(result, second_expected_default);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), second_expected_columns);
    }

    {
      constexpr size_t num_keys = 2;

      std::array<Slice, num_keys> keys{{first_key, second_key}};
      std::array<PinnableSlice, num_keys> values;
      std::array<Status, num_keys> statuses;

      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                    keys.data(), values.data(), statuses.data());

      ASSERT_EQ(values[0], first_expected_default);
      ASSERT_OK(statuses[0]);

      ASSERT_EQ(values[1], second_expected_default);
      ASSERT_OK(statuses[1]);
    }

    {
      constexpr size_t num_keys = 2;

      std::array<Slice, num_keys> keys{{first_key, second_key}};
      std::array<PinnableWideColumns, num_keys> results;
      std::array<Status, num_keys> statuses;

      db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                          keys.data(), results.data(), statuses.data());

      ASSERT_OK(statuses[0]);
      ASSERT_EQ(results[0].columns(), first_expected_columns);

      ASSERT_OK(statuses[1]);
      ASSERT_EQ(results[1].columns(), second_expected_columns);
    }

    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_expected_default);
      ASSERT_EQ(iter->columns(), first_expected_columns);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), second_expected_default);
      ASSERT_EQ(iter->columns(), second_expected_columns);

      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());

      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), second_expected_default);
      ASSERT_EQ(iter->columns(), second_expected_columns);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_expected_default);
      ASSERT_EQ(iter->columns(), first_expected_columns);

      iter->Prev();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
  };

  auto verify_merge_ops_pre_compaction = [&]() {
    constexpr size_t num_merge_operands = 2;

    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = num_merge_operands;

    {
      std::array<PinnableSlice, num_merge_operands> merge_operands;
      int number_of_operands = 0;

      ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                      first_key, merge_operands.data(),
                                      &get_merge_opts, &number_of_operands));

      ASSERT_EQ(number_of_operands, num_merge_operands);
      ASSERT_EQ(merge_operands[0], first_columns[0].value());
      ASSERT_EQ(merge_operands[1], first_merge_operand);
    }

    {
      std::array<PinnableSlice, num_merge_operands> merge_operands;
      int number_of_operands = 0;

      ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                      second_key, merge_operands.data(),
                                      &get_merge_opts, &number_of_operands));

      ASSERT_EQ(number_of_operands, num_merge_operands);
      ASSERT_TRUE(merge_operands[0].empty());
      ASSERT_EQ(merge_operands[1], second_merge_operand);
    }
  };

  auto verify_merge_ops_post_compaction = [&]() {
    constexpr size_t num_merge_operands = 1;

    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = num_merge_operands;

    {
      std::array<PinnableSlice, num_merge_operands> merge_operands;
      int number_of_operands = 0;

      ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                      first_key, merge_operands.data(),
                                      &get_merge_opts, &number_of_operands));

      ASSERT_EQ(number_of_operands, num_merge_operands);
      ASSERT_EQ(merge_operands[0], first_expected_default);
    }

    {
      std::array<PinnableSlice, num_merge_operands> merge_operands;
      int number_of_operands = 0;

      ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                      second_key, merge_operands.data(),
                                      &get_merge_opts, &number_of_operands));

      ASSERT_EQ(number_of_operands, num_merge_operands);
      ASSERT_EQ(merge_operands[0], second_expected_default);
    }
  };

  {
    // Base KVs and Merge operands both in memtable (note: we take a snapshot in
    // between to make sure they do not get reconciled during the subsequent
    // flush)
    write_base();
    ManagedSnapshot snapshot(db_.get());
    write_merge();
    verify_basic();
    verify_merge_ops_pre_compaction();

    // Base KVs and Merge operands both in storage
    ASSERT_OK(Flush());
    verify_basic();
    verify_merge_ops_pre_compaction();
  }

  // Base KVs in storage, Merge operands in memtable
  DestroyAndReopen(options);
  write_base();
  ASSERT_OK(Flush());
  write_merge();
  verify_basic();
  verify_merge_ops_pre_compaction();

  // Flush and compact
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /* begin */ nullptr,
                              /* end */ nullptr));
  verify_basic();
  verify_merge_ops_post_compaction();
}

class DBWideMergeV3Test : public DBWideBasicTest {
 protected:
  void RunTest(const WideColumns& first_expected,
               const WideColumns& second_expected,
               const WideColumns& third_expected) {
    // Note: we'll take some snapshots to prevent merging during flush
    snapshots_.reserve(6);

    // Test reading from memtables
    WriteKeyValues();
    VerifyKeyValues(first_expected, second_expected, third_expected);
    VerifyMergeOperandCount(first_key, 2);
    VerifyMergeOperandCount(second_key, 3);
    VerifyMergeOperandCount(third_key, 3);

    // Test reading from SST files
    ASSERT_OK(Flush());
    VerifyKeyValues(first_expected, second_expected, third_expected);
    VerifyMergeOperandCount(first_key, 2);
    VerifyMergeOperandCount(second_key, 3);
    VerifyMergeOperandCount(third_key, 3);

    // Test reading from SSTs after compaction. Note that we write the same KVs
    // and flush again so we have two overlapping files. We also release the
    // snapshots so that the compaction can merge all keys.
    WriteKeyValues();
    ASSERT_OK(Flush());

    snapshots_.clear();

    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /* begin */ nullptr,
                                /* end */ nullptr));
    VerifyKeyValues(first_expected, second_expected, third_expected);
    VerifyMergeOperandCount(first_key, 1);
    VerifyMergeOperandCount(second_key, 1);
    VerifyMergeOperandCount(third_key, 1);
  }

  void WriteKeyValues() {
    // Base values
    ASSERT_OK(db_->Delete(WriteOptions(), db_->DefaultColumnFamily(),
                          first_key));  // no base value
    ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), second_key,
                       second_base_value));  // plain base value
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             third_key,
                             third_columns));  // wide-column base value

    snapshots_.emplace_back(db_.get());

    // First round of merge operands
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), first_key,
                         first_merge_op1));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), second_key,
                         second_merge_op1));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), third_key,
                         third_merge_op1));

    snapshots_.emplace_back(db_.get());

    // Second round of merge operands
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), first_key,
                         first_merge_op2));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), second_key,
                         second_merge_op2));
    ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), third_key,
                         third_merge_op2));

    snapshots_.emplace_back(db_.get());
  }

  void VerifyKeyValues(const WideColumns& first_expected,
                       const WideColumns& second_expected,
                       const WideColumns& third_expected) {
    assert(!first_expected.empty() &&
           first_expected[0].name() == kDefaultWideColumnName);
    assert(!second_expected.empty() &&
           second_expected[0].name() == kDefaultWideColumnName);
    assert(!third_expected.empty() &&
           third_expected[0].name() == kDefaultWideColumnName);

    // Get
    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), first_key,
                         &result));
      ASSERT_EQ(result, first_expected[0].value());
    }

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), second_key,
                         &result));
      ASSERT_EQ(result, second_expected[0].value());
    }

    {
      PinnableSlice result;
      ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), third_key,
                         &result));
      ASSERT_EQ(result, third_expected[0].value());
    }

    // MultiGet
    {
      std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};
      std::array<PinnableSlice, num_keys> values;
      std::array<Status, num_keys> statuses;

      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                    keys.data(), values.data(), statuses.data());
      ASSERT_OK(statuses[0]);
      ASSERT_EQ(values[0], first_expected[0].value());
      ASSERT_OK(statuses[1]);
      ASSERT_EQ(values[1], second_expected[0].value());
      ASSERT_OK(statuses[2]);
      ASSERT_EQ(values[2], third_expected[0].value());
    }

    // GetEntity
    {
      PinnableWideColumns result;

      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), first_expected);
    }

    {
      PinnableWideColumns result;

      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), second_expected);
    }

    {
      PinnableWideColumns result;

      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               third_key, &result));
      ASSERT_EQ(result.columns(), third_expected);
    }

    // MultiGetEntity
    {
      std::array<Slice, num_keys> keys{{first_key, second_key, third_key}};
      std::array<PinnableWideColumns, num_keys> results;
      std::array<Status, num_keys> statuses;

      db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                          keys.data(), results.data(), statuses.data());
      ASSERT_OK(statuses[0]);
      ASSERT_EQ(results[0].columns(), first_expected);
      ASSERT_OK(statuses[1]);
      ASSERT_EQ(results[1].columns(), second_expected);
      ASSERT_OK(statuses[2]);
      ASSERT_EQ(results[2].columns(), third_expected);
    }

    // Iterator
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_expected[0].value());
      ASSERT_EQ(iter->columns(), first_expected);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), second_expected[0].value());
      ASSERT_EQ(iter->columns(), second_expected);

      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), third_expected[0].value());
      ASSERT_EQ(iter->columns(), third_expected);

      iter->Next();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());

      iter->SeekToLast();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), third_key);
      ASSERT_EQ(iter->value(), third_expected[0].value());
      ASSERT_EQ(iter->columns(), third_expected);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), second_key);
      ASSERT_EQ(iter->value(), second_expected[0].value());
      ASSERT_EQ(iter->columns(), second_expected);

      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_OK(iter->status());
      ASSERT_EQ(iter->key(), first_key);
      ASSERT_EQ(iter->value(), first_expected[0].value());
      ASSERT_EQ(iter->columns(), first_expected);

      iter->Prev();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
    }
  }

  void VerifyMergeOperandCount(const Slice& key, int expected_merge_ops) {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = expected_merge_ops;

    std::vector<PinnableSlice> merge_operands(expected_merge_ops);
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, expected_merge_ops);
  }

  std::vector<ManagedSnapshot> snapshots_;

  static constexpr size_t num_keys = 3;

  static constexpr char first_key[] = "first";
  static constexpr char first_merge_op1[] = "hello";
  static constexpr char first_merge_op1_upper[] = "HELLO";
  static constexpr char first_merge_op2[] = "world";
  static constexpr char first_merge_op2_upper[] = "WORLD";

  static constexpr char second_key[] = "second";
  static constexpr char second_base_value[] = "foo";
  static constexpr char second_base_value_upper[] = "FOO";
  static constexpr char second_merge_op1[] = "bar";
  static constexpr char second_merge_op1_upper[] = "BAR";
  static constexpr char second_merge_op2[] = "baz";
  static constexpr char second_merge_op2_upper[] = "BAZ";

  static constexpr char third_key[] = "third";
  static const WideColumns third_columns;
  static constexpr char third_merge_op1[] = "three";
  static constexpr char third_merge_op1_upper[] = "THREE";
  static constexpr char third_merge_op2[] = "four";
  static constexpr char third_merge_op2_upper[] = "FOUR";
};

const WideColumns DBWideMergeV3Test::third_columns{{"one", "ONE"},
                                                   {"two", "TWO"}};

TEST_F(DBWideMergeV3Test, MergeV3WideColumnOutput) {
  // A test merge operator that always returns a wide-column result. It adds any
  // base values and merge operands to a single wide-column entity, and converts
  // all column values to uppercase. In addition, it puts "none", "plain", or
  // "wide" into the value of the default column depending on the type of the
  // base value (if any).
  static constexpr char kNone[] = "none";
  static constexpr char kPlain[] = "plain";
  static constexpr char kWide[] = "wide";

  class WideColumnOutputMergeOperator : public MergeOperator {
   public:
    bool FullMergeV3(const MergeOperationInputV3& merge_in,
                     MergeOperationOutputV3* merge_out) const override {
      assert(merge_out);

      merge_out->new_value = MergeOperationOutputV3::NewColumns();
      auto& new_columns =
          std::get<MergeOperationOutputV3::NewColumns>(merge_out->new_value);

      auto upper = [](std::string str) {
        for (char& c : str) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }

        return str;
      };

      std::visit(overload{[&](const std::monostate&) {
                            new_columns.emplace_back(
                                kDefaultWideColumnName.ToString(), kNone);
                          },
                          [&](const Slice& value) {
                            new_columns.emplace_back(
                                kDefaultWideColumnName.ToString(), kPlain);

                            const std::string val = value.ToString();
                            new_columns.emplace_back(val, upper(val));
                          },
                          [&](const WideColumns& columns) {
                            new_columns.emplace_back(
                                kDefaultWideColumnName.ToString(), kWide);

                            for (const auto& column : columns) {
                              new_columns.emplace_back(
                                  column.name().ToString(),
                                  upper(column.value().ToString()));
                            }
                          }},
                 merge_in.existing_value);

      for (const auto& operand : merge_in.operand_list) {
        const std::string op = operand.ToString();
        new_columns.emplace_back(op, upper(op));
      }

      return true;
    }

    const char* Name() const override {
      return "WideColumnOutputMergeOperator";
    }
  };

  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.merge_operator = std::make_shared<WideColumnOutputMergeOperator>();
  Reopen(options);

  // Expected results
  // Lexicographical order: [default] < hello < world
  const WideColumns first_expected{{kDefaultWideColumnName, kNone},
                                   {first_merge_op1, first_merge_op1_upper},
                                   {first_merge_op2, first_merge_op2_upper}};
  // Lexicographical order: [default] < bar < baz < foo
  const WideColumns second_expected{
      {kDefaultWideColumnName, kPlain},
      {second_merge_op1, second_merge_op1_upper},
      {second_merge_op2, second_merge_op2_upper},
      {second_base_value, second_base_value_upper}};
  // Lexicographical order: [default] < four < one < three < two
  const WideColumns third_expected{
      {kDefaultWideColumnName, kWide},
      {third_merge_op2, third_merge_op2_upper},
      {third_columns[0].name(), third_columns[0].value()},
      {third_merge_op1, third_merge_op1_upper},
      {third_columns[1].name(), third_columns[1].value()}};

  RunTest(first_expected, second_expected, third_expected);
}

TEST_F(DBWideMergeV3Test, MergeV3PlainOutput) {
  // A test merge operator that always returns a plain value as result, namely
  // the total number of operands serialized as a string. Base values are also
  // counted as operands; specifically, a plain base value is counted as one
  // operand, while a wide-column base value is counted as as many operands as
  // the number of columns.
  class PlainOutputMergeOperator : public MergeOperator {
   public:
    bool FullMergeV3(const MergeOperationInputV3& merge_in,
                     MergeOperationOutputV3* merge_out) const override {
      assert(merge_out);

      size_t count = 0;
      std::visit(
          overload{[&](const std::monostate&) {},
                   [&](const Slice&) { count = 1; },
                   [&](const WideColumns& columns) { count = columns.size(); }},
          merge_in.existing_value);

      count += merge_in.operand_list.size();

      merge_out->new_value = std::string();
      std::get<std::string>(merge_out->new_value) = std::to_string(count);

      return true;
    }

    const char* Name() const override { return "PlainOutputMergeOperator"; }
  };

  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.merge_operator = std::make_shared<PlainOutputMergeOperator>();
  Reopen(options);

  const WideColumns first_expected{{kDefaultWideColumnName, "2"}};
  const WideColumns second_expected{{kDefaultWideColumnName, "3"}};
  const WideColumns third_expected{{kDefaultWideColumnName, "4"}};

  RunTest(first_expected, second_expected, third_expected);
}

TEST_F(DBWideBasicTest, CompactionFilter) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;

  // Wide-column entity with default column
  constexpr char first_key[] = "first";
  WideColumns first_columns{{kDefaultWideColumnName, "a"},
                            {"attr_name1", "foo"},
                            {"attr_name2", "bar"}};
  WideColumns first_columns_uppercase{{kDefaultWideColumnName, "A"},
                                      {"attr_name1", "FOO"},
                                      {"attr_name2", "BAR"}};

  // Wide-column entity without default column
  constexpr char second_key[] = "second";
  WideColumns second_columns{{"attr_one", "two"}, {"attr_three", "four"}};
  WideColumns second_columns_uppercase{{"attr_one", "TWO"},
                                       {"attr_three", "FOUR"}};

  // Plain old key-value
  constexpr char last_key[] = "last";
  constexpr char last_value[] = "baz";
  constexpr char last_value_uppercase[] = "BAZ";

  auto write = [&] {
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             first_key, first_columns));
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             second_key, second_columns));

    ASSERT_OK(Flush());

    ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), last_key,
                       last_value));

    ASSERT_OK(Flush());
    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /* begin */ nullptr,
                                /* end */ nullptr));
  };

  // Test a compaction filter that keeps all entries
  {
    class KeepFilter : public CompactionFilter {
     public:
      Decision FilterV4(
          int /* level */, const Slice& /* key */, ValueType /* value_type */,
          const Slice* /* existing_value */,
          const WideColumns* /* existing_columns */,
          std::string* /* new_value */,
          std::vector<std::pair<std::string, std::string>>* /* new_columns */,
          std::string* /* skip_until */,
          WideColumnBlobResolver* /* blob_resolver */) const override {
        return Decision::kKeep;
      }

      bool SupportsFilterV4() const override { return true; }
      const char* Name() const override { return "KeepFilter"; }
    };

    KeepFilter filter;
    options.compaction_filter = &filter;

    DestroyAndReopen(options);

    write();

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), first_columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), second_columns);
    }

    // Note: GetEntity should return an entity with a single default column,
    // since last_key is a plain key-value
    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               last_key, &result));

      WideColumns expected_columns{{kDefaultWideColumnName, last_value}};
      ASSERT_EQ(result.columns(), expected_columns);
    }
  }

  // Test a compaction filter that removes all entries
  {
    class RemoveFilter : public CompactionFilter {
     public:
      Decision FilterV4(
          int /* level */, const Slice& /* key */, ValueType /* value_type */,
          const Slice* /* existing_value */,
          const WideColumns* /* existing_columns */,
          std::string* /* new_value */,
          std::vector<std::pair<std::string, std::string>>* /* new_columns */,
          std::string* /* skip_until */,
          WideColumnBlobResolver* /* blob_resolver */) const override {
        return Decision::kRemove;
      }

      bool SupportsFilterV4() const override { return true; }
      const char* Name() const override { return "RemoveFilter"; }
    };

    RemoveFilter filter;
    options.compaction_filter = &filter;

    DestroyAndReopen(options);

    write();

    {
      PinnableWideColumns result;
      ASSERT_TRUE(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                                 first_key, &result)
                      .IsNotFound());
    }

    {
      PinnableWideColumns result;
      ASSERT_TRUE(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                                 second_key, &result)
                      .IsNotFound());
    }

    {
      PinnableWideColumns result;
      ASSERT_TRUE(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                                 last_key, &result)
                      .IsNotFound());
    }
  }

  // Test a compaction filter that changes the values of entries to uppercase.
  // The new entry is always a plain key-value; if the existing entry is a
  // wide-column entity, only the value of its first column is kept.
  {
    class ChangeValueFilter : public CompactionFilter {
     public:
      Decision FilterV4(
          int /* level */, const Slice& /* key */, ValueType value_type,
          const Slice* existing_value, const WideColumns* existing_columns,
          std::string* new_value,
          std::vector<std::pair<std::string, std::string>>* /* new_columns */,
          std::string* /* skip_until */,
          WideColumnBlobResolver* /* blob_resolver */) const override {
        assert(new_value);

        auto upper = [](const std::string& str) {
          std::string result(str);

          for (char& c : result) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
          }

          return result;
        };

        if (value_type == ValueType::kWideColumnEntity) {
          assert(existing_columns);

          if (!existing_columns->empty()) {
            *new_value = upper(existing_columns->front().value().ToString());
          }
        } else {
          assert(existing_value);

          *new_value = upper(existing_value->ToString());
        }

        return Decision::kChangeValue;
      }

      bool SupportsFilterV4() const override { return true; }
      const char* Name() const override { return "ChangeValueFilter"; }
    };

    ChangeValueFilter filter;
    options.compaction_filter = &filter;

    DestroyAndReopen(options);

    write();

    // Note: GetEntity should return entities with a single default column,
    // since all entries are now plain key-values
    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));

      WideColumns expected_columns{
          {kDefaultWideColumnName, first_columns_uppercase[0].value()}};
      ASSERT_EQ(result.columns(), expected_columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));

      WideColumns expected_columns{
          {kDefaultWideColumnName, second_columns_uppercase[0].value()}};
      ASSERT_EQ(result.columns(), expected_columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               last_key, &result));

      WideColumns expected_columns{
          {kDefaultWideColumnName, last_value_uppercase}};
      ASSERT_EQ(result.columns(), expected_columns);
    }
  }

  // Test a compaction filter that changes the column values of entries to
  // uppercase. The new entry is always a wide-column entity; if the existing
  // entry is a plain key-value, it is converted to a wide-column entity with a
  // single default column.
  {
    class ChangeEntityFilter : public CompactionFilter {
     public:
      Decision FilterV4(
          int /* level */, const Slice& /* key */, ValueType value_type,
          const Slice* existing_value, const WideColumns* existing_columns,
          std::string* /* new_value */,
          std::vector<std::pair<std::string, std::string>>* new_columns,
          std::string* /* skip_until */,
          WideColumnBlobResolver* /* blob_resolver */) const override {
        assert(new_columns);

        auto upper = [](const std::string& str) {
          std::string result(str);

          for (char& c : result) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
          }

          return result;
        };

        if (value_type == ValueType::kWideColumnEntity) {
          assert(existing_columns);

          for (const auto& column : *existing_columns) {
            new_columns->emplace_back(column.name().ToString(),
                                      upper(column.value().ToString()));
          }
        } else {
          assert(existing_value);

          new_columns->emplace_back(kDefaultWideColumnName.ToString(),
                                    upper(existing_value->ToString()));
        }

        return Decision::kChangeWideColumnEntity;
      }

      bool SupportsFilterV4() const override { return true; }
      const char* Name() const override { return "ChangeEntityFilter"; }
    };

    ChangeEntityFilter filter;
    options.compaction_filter = &filter;

    DestroyAndReopen(options);

    write();

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               first_key, &result));
      ASSERT_EQ(result.columns(), first_columns_uppercase);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               second_key, &result));
      ASSERT_EQ(result.columns(), second_columns_uppercase);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               last_key, &result));

      WideColumns expected_columns{
          {kDefaultWideColumnName, last_value_uppercase}};
      ASSERT_EQ(result.columns(), expected_columns);
    }
  }
}

TEST_F(DBWideBasicTest, PutEntityTimestampError) {
  // Note: timestamps are currently not supported

  Options options = GetDefaultOptions();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();

  ColumnFamilyHandle* handle = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(options, "corinthian", &handle));
  std::unique_ptr<ColumnFamilyHandle> handle_guard(handle);

  // Use the DB::PutEntity API
  constexpr char first_key[] = "first";
  WideColumns first_columns{{"attr_name1", "foo"}, {"attr_name2", "bar"}};

  ASSERT_TRUE(db_->PutEntity(WriteOptions(), handle, first_key, first_columns)
                  .IsInvalidArgument());

  // Use WriteBatch
  constexpr char second_key[] = "second";
  WideColumns second_columns{{"doric", "column"}, {"ionic", "column"}};

  WriteBatch batch;
  ASSERT_TRUE(
      batch.PutEntity(handle, second_key, second_columns).IsInvalidArgument());
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
}

TEST_F(DBWideBasicTest, PutEntitySerializationError) {
  // Make sure duplicate columns are caught

  Options options = GetDefaultOptions();

  // Use the DB::PutEntity API
  constexpr char first_key[] = "first";
  WideColumns first_columns{{"foo", "bar"}, {"foo", "baz"}};

  ASSERT_TRUE(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             first_key, first_columns)
                  .IsCorruption());

  // Use WriteBatch
  constexpr char second_key[] = "second";
  WideColumns second_columns{{"column", "doric"}, {"column", "ionic"}};

  WriteBatch batch;
  ASSERT_TRUE(
      batch.PutEntity(db_->DefaultColumnFamily(), second_key, second_columns)
          .IsCorruption());
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
}

TEST_F(DBWideBasicTest, PinnableWideColumnsMove) {
  Options options = GetDefaultOptions();

  constexpr char key1[] = "foo";
  constexpr char value[] = "bar";
  ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), key1, value));

  constexpr char key2[] = "baz";
  const WideColumns columns{{"quux", "corge"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns));

  ASSERT_OK(db_->Flush(FlushOptions()));

  const auto test_move = [&](bool fill_cache) {
    ReadOptions read_options;
    read_options.fill_cache = fill_cache;

    {
      const WideColumns expected_columns{{kDefaultWideColumnName, value}};

      {
        PinnableWideColumns result;
        ASSERT_OK(db_->GetEntity(read_options, db_->DefaultColumnFamily(), key1,
                                 &result));
        ASSERT_EQ(result.columns(), expected_columns);

        PinnableWideColumns move_target(std::move(result));
        ASSERT_EQ(move_target.columns(), expected_columns);
      }

      {
        PinnableWideColumns result;
        ASSERT_OK(db_->GetEntity(read_options, db_->DefaultColumnFamily(), key1,
                                 &result));
        ASSERT_EQ(result.columns(), expected_columns);

        PinnableWideColumns move_target;
        move_target = std::move(result);
        ASSERT_EQ(move_target.columns(), expected_columns);
      }
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(read_options, db_->DefaultColumnFamily(), key2,
                               &result));
      ASSERT_EQ(result.columns(), columns);

      PinnableWideColumns move_target(std::move(result));
      ASSERT_EQ(move_target.columns(), columns);
    }

    {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(read_options, db_->DefaultColumnFamily(), key2,
                               &result));
      ASSERT_EQ(result.columns(), columns);

      PinnableWideColumns move_target;
      move_target = std::move(result);
      ASSERT_EQ(move_target.columns(), columns);
    }
  };

  // Test with and without fill_cache to cover both the case when pointers are
  // invalidated during PinnableSlice's move and when they are not.
  test_move(/* fill_cache*/ false);
  test_move(/* fill_cache*/ true);
}

TEST_F(DBWideBasicTest, PutEntityWithBlobValue) {
  // Test that PutEntity works and after compaction with blob options,
  // large columns are stored as blobs

  Options options = GetBlobTestOptions();
  options.min_blob_size = 100;  // Values >= 100 bytes go to blob files

  Reopen(options);

  // Create columns with values larger than min_blob_size
  constexpr char key[] = "blob_entity_key";
  const std::string large_value =
      GenerateLargeValue(200);  // 200 bytes, larger than threshold
  const std::string small_value =
      GenerateSmallValue();  // Less than min_blob_size

  // Columns must be in sorted order by name
  // kDefaultWideColumnName (empty string) < "large_col" < "small_col"
  WideColumns columns{{kDefaultWideColumnName, large_value},
                      {"large_col", large_value},
                      {"small_col", small_value}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));

  // Verify from memtable
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), columns);
  }

  // Flush to create SST file (and blob file for large values)
  ASSERT_OK(Flush());

  // Verify after flush
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), columns);
  }

  // Compact to ensure blob files are properly created
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify after compaction - blob resolution should return correct values
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), columns);
  }

  // Explicit verification: blob files were actually created
  {
    // Verify at least one blob file exists
    std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_GE(blob_files.size(), 1)
        << "Expected at least one blob file after compaction with large values";

    // Verify using DB property
    uint64_t num_blob_files = 0;
    ASSERT_TRUE(
        db_->GetIntProperty(DB::Properties::kNumBlobFiles, &num_blob_files));
    ASSERT_GE(num_blob_files, 1)
        << "kNumBlobFiles property should report at least one blob file";

    // Verify blob file size is non-zero (data was written)
    uint64_t total_blob_file_size = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kTotalBlobFileSize,
                                    &total_blob_file_size));
    ASSERT_GT(total_blob_file_size, 0)
        << "Total blob file size should be greater than zero";
  }
}

TEST_F(DBWideBasicTest, GetEntityWithBlobResolution) {
  // Test GetEntity() returns the correct entity with blob values resolved
  // Also verify blob statistics to confirm data is stored in blob files

  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  options.statistics = CreateDBStatistics();

  Reopen(options);

  constexpr char first_key[] = "first";
  constexpr char second_key[] = "second";

  const std::string blob_value1 =
      GenerateLargeValue(100);  // Will be stored as blob
  const std::string blob_value2 =
      GenerateLargeValue(150);                // Will be stored as blob
  const std::string inline_value = "inline";  // Won't be stored as blob

  WideColumns first_columns{{kDefaultWideColumnName, blob_value1},
                            {"attr1", inline_value},
                            {"attr2", blob_value2}};

  WideColumns second_columns{{"col1", blob_value1}, {"col2", inline_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           first_key, first_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           second_key, second_columns));

  // Reset statistics before flush/compaction
  ASSERT_OK(options.statistics->Reset());

  // Flush and compact to ensure data goes to blob files
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify blob statistics - confirm data was written to blob files
  {
    uint64_t blob_bytes_written =
        options.statistics->getTickerCount(BLOB_DB_BLOB_FILE_BYTES_WRITTEN);
    ASSERT_GT(blob_bytes_written, 0)
        << "Expected non-zero bytes written to blob files";

    // The total bytes should account for the large column values
    // We have 3 blob values: blob_value1 (100 bytes) x 2 + blob_value2 (150
    // bytes) Each blob record has header overhead, so actual written bytes
    // will be larger
    const uint64_t expected_min_bytes =
        blob_value1.size() * 2 + blob_value2.size();
    ASSERT_GE(blob_bytes_written, expected_min_bytes)
        << "Blob bytes written should account for all large column values";
  }

  // Verify blob files exist
  {
    std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_GE(blob_files.size(), 1)
        << "Expected at least one blob file after compaction";
  }

  // Verify GetEntity resolves blob references correctly
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             first_key, &result));
    ASSERT_EQ(result.columns(), first_columns);
  }

  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             second_key, &result));
    ASSERT_EQ(result.columns(), second_columns);
  }

  // Also verify Get returns correct default column value
  {
    PinnableSlice result;
    ASSERT_OK(db_->Get(ReadOptions(), db_->DefaultColumnFamily(), first_key,
                       &result));
    ASSERT_EQ(result, blob_value1);
  }
}

TEST_F(DBWideBasicTest, IterateEntityWithBlobResolution) {
  // Test that iterating over entities correctly resolves blob columns

  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;

  Reopen(options);

  constexpr char key1[] = "key1";
  constexpr char key2[] = "key2";
  constexpr char key3[] = "key3";

  const std::string blob_value =
      GenerateLargeValue(100);  // Will be stored as blob
  const std::string small_value =
      GenerateSmallValue();  // Won't be stored as blob

  WideColumns columns1{{kDefaultWideColumnName, blob_value},
                       {"a", small_value}};
  WideColumns columns2{{"b", blob_value}, {"c", small_value}};
  WideColumns columns3{{kDefaultWideColumnName, small_value},
                       {"d", blob_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key1,
                           columns1));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns2));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key3,
                           columns3));

  // Flush and compact to move data to blob files
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Forward iteration
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);
    ASSERT_EQ(iter->value(), blob_value);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);
    ASSERT_TRUE(iter->value().empty());  // No default column

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key3);
    ASSERT_EQ(iter->columns(), columns3);
    ASSERT_EQ(iter->value(), small_value);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // Backward iteration
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key3);
    ASSERT_EQ(iter->columns(), columns3);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);

    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
}

TEST_F(DBWideBasicTest, MultiGetEntityWithBlobResolution) {
  // Test MultiGetEntity with entities that have blob columns

  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;

  Reopen(options);

  constexpr size_t num_keys = 4;
  constexpr char key1[] = "key1";
  constexpr char key2[] = "key2";
  constexpr char key3[] = "key3";
  constexpr char key4[] = "key4";

  const std::string blob_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();

  WideColumns columns1{{kDefaultWideColumnName, blob_value}};
  WideColumns columns2{{"attr", blob_value}, {"attr2", small_value}};
  WideColumns columns3{{kDefaultWideColumnName, small_value}};
  WideColumns columns4{{"x", blob_value}, {"y", blob_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key1,
                           columns1));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns2));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key3,
                           columns3));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key4,
                           columns4));

  // Flush and compact
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Test MultiGetEntity
  {
    std::array<Slice, num_keys> keys{{key1, key2, key3, key4}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), columns1);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), columns2);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(results[2].columns(), columns3);

    ASSERT_OK(statuses[3]);
    ASSERT_EQ(results[3].columns(), columns4);
  }

  // Test MultiGet for default column values
  {
    std::array<Slice, num_keys> keys{{key1, key2, key3, key4}};
    std::array<PinnableSlice, num_keys> values;
    std::array<Status, num_keys> statuses;

    db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                  keys.data(), values.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], blob_value);

    ASSERT_OK(statuses[1]);
    ASSERT_TRUE(values[1].empty());  // No default column

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(values[2], small_value);

    ASSERT_OK(statuses[3]);
    ASSERT_TRUE(values[3].empty());  // No default column
  }
}

TEST_F(DBWideBasicTest,
       MultiGetBlobBackedEntityDirectWriteMemtableBatchLookup) {
  // Goal: force the memtable batch MultiGet optimization to read a direct-write
  // blob-backed entity from the active memtable. One key exercises merge
  // resolution against a blob-backed entity base, which requires Saver to carry
  // the BlobFetcher through the batched callback path. The second key proves
  // the non-merge default-column path still resolves correctly in the same
  // batched request.
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 50;
  options.memtable_batch_lookup_optimization = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");

  DestroyAndReopen(options);

  const std::string merge_key = "multiget_direct_write_merge_key";
  const std::string plain_key = "multiget_direct_write_plain_key";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string other_default_value = GenerateLargeValue(110, 'p');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  const std::string merge_operand = "tail";

  WideColumns merge_columns{{kDefaultWideColumnName, default_value},
                            {"col_large", large_value},
                            {"col_small", small_value}};
  WideColumns plain_columns{{kDefaultWideColumnName, other_default_value},
                            {"col_large", large_value},
                            {"col_small", small_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           merge_key, merge_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           plain_key, plain_columns));
  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), merge_key,
                       merge_operand));

  std::array<Slice, 2> keys{{merge_key, plain_key}};
  std::array<PinnableSlice, 2> values;
  std::array<Status, 2> statuses;

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), keys.size(),
                keys.data(), values.data(), statuses.data());

  ASSERT_OK(statuses[0]);
  ASSERT_EQ(values[0], default_value + "|" + merge_operand);

  ASSERT_OK(statuses[1]);
  ASSERT_EQ(values[1], other_default_value);
}

void DBWideBasicTest::RunEntityBlobAfterFlush(const Options& options) {
  Reopen(options);

  constexpr char key1[] = "flush_key1";
  constexpr char key2[] = "flush_key2";

  const std::string blob_value = GenerateLargeValue(128);
  const std::string small_value = "tiny";

  WideColumns columns1{{kDefaultWideColumnName, blob_value},
                       {"col1", small_value}};
  WideColumns columns2{{"col2", blob_value}, {"col3", blob_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key1,
                           columns1));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns2));

  // Verify before flush (from memtable)
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key1,
                             &result));
    ASSERT_EQ(result.columns(), columns1);
  }

  // Flush
  ASSERT_OK(Flush());

  // Verify after flush
  {
    PinnableWideColumns result1;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key1,
                             &result1));
    ASSERT_EQ(result1.columns(), columns1);

    PinnableWideColumns result2;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key2,
                             &result2));
    ASSERT_EQ(result2.columns(), columns2);
  }

  // Verify with iterator
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // Write more data and flush again
  constexpr char key3[] = "flush_key3";
  WideColumns columns3{{kDefaultWideColumnName, small_value},
                       {"col4", blob_value}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key3,
                           columns3));
  ASSERT_OK(Flush());

  // Verify all three keys via MultiGetEntity
  {
    constexpr size_t num_keys = 3;
    std::array<Slice, num_keys> keys{{key1, key2, key3}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), columns1);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), columns2);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(results[2].columns(), columns3);
  }
}

TEST_F(DBWideBasicTest, EntityBlobAfterFlush) {
  Options options = GetBlobTestOptions();
  options.min_blob_size = 64;
  RunEntityBlobAfterFlush(options);
}

void DBWideBasicTest::RunEntityBlobAfterCompaction(const Options& options) {
  Reopen(options);

  constexpr char key1[] = "compact_key1";
  constexpr char key2[] = "compact_key2";
  constexpr char key3[] = "compact_key3";

  const std::string blob_value1 = GenerateLargeValue(128);
  const std::string blob_value2 = GenerateLargeValue(256);
  const std::string small_value = GenerateSmallValue();

  WideColumns columns1{{kDefaultWideColumnName, blob_value1},
                       {"attr1", small_value}};
  WideColumns columns2{{"attr2", blob_value1}, {"attr3", blob_value2}};
  WideColumns columns3{{kDefaultWideColumnName, small_value},
                       {"attr4", blob_value2}};

  // Write and flush first batch
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key1,
                           columns1));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns2));
  ASSERT_OK(Flush());

  // Write and flush second batch
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key3,
                           columns3));
  ASSERT_OK(Flush());

  // Verify before compaction
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key1,
                             &result));
    ASSERT_EQ(result.columns(), columns1);
  }

  // Compact
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify after compaction - GetEntity
  {
    PinnableWideColumns result1;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key1,
                             &result1));
    ASSERT_EQ(result1.columns(), columns1);

    PinnableWideColumns result2;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key2,
                             &result2));
    ASSERT_EQ(result2.columns(), columns2);

    PinnableWideColumns result3;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key3,
                             &result3));
    ASSERT_EQ(result3.columns(), columns3);
  }

  // Get (for default column)
  {
    PinnableSlice result1;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key1, &result1));
    ASSERT_EQ(result1, blob_value1);

    PinnableSlice result2;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key2, &result2));
    ASSERT_TRUE(result2.empty());  // No default column

    PinnableSlice result3;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key3, &result3));
    ASSERT_EQ(result3, small_value);
  }

  // Iterator
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));

    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);
    ASSERT_EQ(iter->value(), blob_value1);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);

    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key3);
    ASSERT_EQ(iter->columns(), columns3);
    ASSERT_EQ(iter->value(), small_value);

    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // MultiGetEntity
  {
    constexpr size_t num_keys = 3;
    std::array<Slice, num_keys> keys{{key1, key2, key3}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results.data(), statuses.data());

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), columns1);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), columns2);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(results[2].columns(), columns3);
  }

  // Reopen and verify persistence
  Reopen(options);

  {
    PinnableWideColumns result1;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key1,
                             &result1));
    ASSERT_EQ(result1.columns(), columns1);

    PinnableWideColumns result2;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key2,
                             &result2));
    ASSERT_EQ(result2.columns(), columns2);

    PinnableWideColumns result3;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key3,
                             &result3));
    ASSERT_EQ(result3.columns(), columns3);
  }
}

TEST_F(DBWideBasicTest, EntityBlobAfterCompaction) {
  Options options = GetBlobTestOptions();
  options.min_blob_size = 64;
  RunEntityBlobAfterCompaction(options);
}

TEST_F(DBWideBasicTest, SanityChecks) {
  constexpr char foo[] = "foo";
  constexpr char bar[] = "bar";
  constexpr size_t num_keys = 2;

  {
    constexpr ColumnFamilyHandle* column_family = nullptr;
    PinnableWideColumns columns;
    ASSERT_TRUE(db_->GetEntity(ReadOptions(), column_family, foo, &columns)
                    .IsInvalidArgument());
  }

  {
    constexpr PinnableWideColumns* columns = nullptr;
    ASSERT_TRUE(
        db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), foo, columns)
            .IsInvalidArgument());
  }

  {
    ReadOptions read_options;
    read_options.io_activity = Env::IOActivity::kGet;

    PinnableWideColumns columns;
    ASSERT_TRUE(
        db_->GetEntity(read_options, db_->DefaultColumnFamily(), foo, &columns)
            .IsInvalidArgument());
  }

  {
    constexpr ColumnFamilyHandle* column_family = nullptr;
    std::array<Slice, num_keys> keys{{foo, bar}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), column_family, num_keys, keys.data(),
                        results.data(), statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    constexpr Slice* keys = nullptr;
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys, results.data(), statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    std::array<Slice, num_keys> keys{{foo, bar}};
    constexpr PinnableWideColumns* results = nullptr;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results, statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    ReadOptions read_options;
    read_options.io_activity = Env::IOActivity::kMultiGet;

    std::array<Slice, num_keys> keys{{foo, bar}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(read_options, db_->DefaultColumnFamily(), num_keys,
                        keys.data(), results.data(), statuses.data());
    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    constexpr ColumnFamilyHandle** column_families = nullptr;
    std::array<Slice, num_keys> keys{{foo, bar}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), num_keys, column_families, keys.data(),
                        results.data(), statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    std::array<ColumnFamilyHandle*, num_keys> column_families{
        {db_->DefaultColumnFamily(), db_->DefaultColumnFamily()}};
    constexpr Slice* keys = nullptr;
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), num_keys, column_families.data(), keys,
                        results.data(), statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    std::array<ColumnFamilyHandle*, num_keys> column_families{
        {db_->DefaultColumnFamily(), db_->DefaultColumnFamily()}};
    std::array<Slice, num_keys> keys{{foo, bar}};
    constexpr PinnableWideColumns* results = nullptr;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(ReadOptions(), num_keys, column_families.data(),
                        keys.data(), results, statuses.data());

    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }

  {
    ReadOptions read_options;
    read_options.io_activity = Env::IOActivity::kMultiGet;

    std::array<ColumnFamilyHandle*, num_keys> column_families{
        {db_->DefaultColumnFamily(), db_->DefaultColumnFamily()}};
    std::array<Slice, num_keys> keys{{foo, bar}};
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;

    db_->MultiGetEntity(read_options, num_keys, column_families.data(),
                        keys.data(), results.data(), statuses.data());
    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_TRUE(statuses[1].IsInvalidArgument());
  }
}

// Compaction filter that removes wide-column entities based on TTL threshold.
// Used by CompactionFilterWithBlobGC and its universal compaction variant.
class TTLCompactionFilter : public CompactionFilter {
 public:
  explicit TTLCompactionFilter(std::atomic<int>* ttl_threshold)
      : ttl_threshold_(ttl_threshold) {}

  Decision FilterV4(
      int /* level */, const Slice& /* key */, ValueType value_type,
      const Slice* /* existing_value */, const WideColumns* existing_columns,
      std::string* /* new_value */,
      std::vector<std::pair<std::string, std::string>>* /* new_columns */,
      std::string* /* skip_until */,
      WideColumnBlobResolver* /* blob_resolver */) const override {
    if (value_type != ValueType::kWideColumnEntity || !existing_columns) {
      return Decision::kKeep;
    }

    for (const auto& column : *existing_columns) {
      if (column.name() == "ttl") {
        int ttl_value = std::stoi(column.value().ToString());
        if (ttl_value < ttl_threshold_->load()) {
          return Decision::kRemove;
        }
        break;
      }
    }
    return Decision::kKeep;
  }

  bool SupportsFilterV4() const override { return true; }
  const char* Name() const override { return "TTLCompactionFilter"; }

 private:
  std::atomic<int>* ttl_threshold_;
};

void DBWideBasicTest::RunCompactionFilterWithBlobGC(
    const Options& options, std::atomic<int>* ttl_threshold) {
  constexpr int kNumRecords = 100;
  constexpr int kRecordsPerFlush = 10;
  constexpr int kNumFlushes = kNumRecords / kRecordsPerFlush;
  constexpr size_t kBlobValueSize = 1024;  // 1KB

  DestroyAndReopen(options);

  const std::string blob_value1 = GenerateLargeValue(kBlobValueSize, 'x');
  const std::string blob_value2 = GenerateLargeValue(kBlobValueSize, 'y');

  // Write 100 records, flushing every 10 records
  for (int i = 0; i < kNumRecords; ++i) {
    char key_buf[20];
    snprintf(key_buf, sizeof(key_buf), "key_%04d", i);
    std::string key(key_buf);

    std::string ttl_value = std::to_string(i);

    WideColumns columns{
        {"ttl", ttl_value}, {"value1", blob_value1}, {"value2", blob_value2}};

    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key,
                             columns));

    if ((i + 1) % kRecordsPerFlush == 0) {
      ASSERT_OK(Flush());
    }
  }

  // Verify we have kNumFlushes blob files (one per flush)
  {
    std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_EQ(blob_files.size(), static_cast<size_t>(kNumFlushes))
        << "Expected " << kNumFlushes << " blob files after " << kNumFlushes
        << " flushes";
  }

  // Verify all records exist
  {
    int count = 0;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, kNumRecords);
  }

  // Incrementally remove records and verify blob files are garbage collected
  for (int round = 1; round <= kNumFlushes; ++round) {
    int threshold = round * kRecordsPerFlush;
    ttl_threshold->store(threshold);

    ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

    int expected_remaining_records = kNumRecords - threshold;

    // Verify remaining records count and all column values
    {
      int count = 0;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        ++count;

        const WideColumns& columns = iter->columns();
        ASSERT_EQ(columns.size(), 3)
            << "Expected 3 columns (ttl, value1, value2)";

        bool found_ttl = false;
        bool found_value1 = false;
        bool found_value2 = false;

        for (const auto& column : columns) {
          if (column.name() == "ttl") {
            int ttl_value = std::stoi(column.value().ToString());
            ASSERT_GE(ttl_value, threshold)
                << "Key with ttl " << ttl_value
                << " should have been removed (threshold=" << threshold << ")";
            found_ttl = true;
          } else if (column.name() == "value1") {
            ASSERT_EQ(column.value().ToString(), blob_value1)
                << "Blob value1 mismatch for key " << iter->key().ToString();
            found_value1 = true;
          } else if (column.name() == "value2") {
            ASSERT_EQ(column.value().ToString(), blob_value2)
                << "Blob value2 mismatch for key " << iter->key().ToString();
            found_value2 = true;
          }
        }

        ASSERT_TRUE(found_ttl)
            << "TTL column not found for key " << iter->key().ToString();
        ASSERT_TRUE(found_value1)
            << "value1 column not found for key " << iter->key().ToString();
        ASSERT_TRUE(found_value2)
            << "value2 column not found for key " << iter->key().ToString();
      }
      ASSERT_OK(iter->status());
      ASSERT_EQ(count, expected_remaining_records)
          << "Round " << round << ": expected " << expected_remaining_records
          << " records after removing ttl < " << threshold;
    }

    if (expected_remaining_records == 0) {
      std::vector<uint64_t> blob_files = GetBlobFileNumbers();
      ASSERT_EQ(blob_files.size(), 0)
          << "All blob files should be garbage collected after all records "
             "are removed";
    }
  }

  // Final verification: database should be empty
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid()) << "Database should be empty";
    ASSERT_OK(iter->status());
  }

  // Final verification: no blob files should remain
  {
    std::vector<uint64_t> blob_files = GetBlobFileNumbers();
    ASSERT_EQ(blob_files.size(), 0) << "All blob files should be removed";
  }
}

TEST_F(DBWideBasicTest, CompactionFilterWithBlobGC) {
  std::atomic<int> ttl_threshold{0};
  TTLCompactionFilter filter(&ttl_threshold);

  Options options = GetBlobTestOptions();
  options.min_blob_size = 100;
  options.compaction_filter = &filter;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 0.0;

  RunCompactionFilterWithBlobGC(options, &ttl_threshold);
}

TEST_F(DBWideBasicTest, EntityBlobAfterFlushUniversal) {
  Options options = GetBlobTestOptions();
  options.min_blob_size = 64;
  options.compaction_style = kCompactionStyleUniversal;
  RunEntityBlobAfterFlush(options);
}

TEST_F(DBWideBasicTest, EntityBlobAfterCompactionUniversal) {
  Options options = GetBlobTestOptions();
  options.min_blob_size = 64;
  options.compaction_style = kCompactionStyleUniversal;
  RunEntityBlobAfterCompaction(options);
}

TEST_F(DBWideBasicTest, CompactionFilterWithBlobGCUniversal) {
  std::atomic<int> ttl_threshold{0};
  TTLCompactionFilter filter(&ttl_threshold);

  Options options = GetBlobTestOptions();
  options.min_blob_size = 100;
  options.compaction_filter = &filter;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 0.0;
  options.compaction_style = kCompactionStyleUniversal;

  RunCompactionFilterWithBlobGC(options, &ttl_threshold);
}

TEST_F(DBWideBasicTest, EntityBlobBlockCacheTierGet) {
  // Verify that Get with kBlockCacheTier handles blob cache misses
  // gracefully (not Corruption) when the entity has blob columns.
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;

  DestroyAndReopen(options);

  const std::string key = "test_key";
  const std::string large_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();

  // Write entity with a blob-backed default column so DB::Get() must touch the
  // blob-backed path rather than returning an inline empty default column.
  WideColumns columns{{kDefaultWideColumnName, large_value},
                      {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());

  // Reopen to clear any caches
  Reopen(options);

  // Read with kBlockCacheTier -- blob is not in cache
  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;
  PinnableSlice result;
  Status s = db_->Get(read_opts, db_->DefaultColumnFamily(), key, &result);
  ASSERT_TRUE(s.ok() || s.IsIncomplete()) << s.ToString();
  if (s.ok()) {
    ASSERT_EQ(result, large_value);
  }
}

TEST_F(DBWideBasicTest, EntityBlobBlockCacheTierGetEntity) {
  // Verify that GetEntity with kBlockCacheTier handles blob cache misses
  // gracefully (not Corruption).
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;

  DestroyAndReopen(options);

  const std::string key = "test_key";
  const std::string large_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();

  WideColumns columns{{"col_large", large_value}, {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());

  Reopen(options);

  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;
  PinnableWideColumns result;
  Status s =
      db_->GetEntity(read_opts, db_->DefaultColumnFamily(), key, &result);
  ASSERT_TRUE(s.ok() || s.IsIncomplete()) << s.ToString();
}

TEST_F(DBWideBasicTest, MergeEntityWithBlobColumns) {
  // Test: Merge on top of a V2 entity (with blob columns) should resolve
  // blob columns to V1 before merging. This tests the iterator merge path
  // (DBIter::MergeWithWideColumnBaseValue) and the compaction merge path
  // (MergeHelper::MergeUntil).

  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  const std::string delim("|");
  options.merge_operator = MergeOperators::CreateStringAppendOperator(delim);

  DestroyAndReopen(options);

  const std::string key = "merge_test";
  const std::string default_value = "hello";
  const std::string large_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();

  // Write entity with a default column, a large blob column, and a small
  // inline column
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());

  // Compact to produce V2 entity with blob columns
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Now merge on top of the V2 entity
  const std::string merge_operand = "world";
  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));

  // Expected: default column value = "hello|world"
  const std::string expected_default = default_value + delim + merge_operand;

  // Verify via Get (uses GetContext merge path)
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_default);
  }

  // Verify via GetEntity
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    // After merge, should have the merged default column plus original columns
    bool found_default = false;
    bool found_large = false;
    bool found_small = false;
    for (const auto& col : result.columns()) {
      if (col.name() == kDefaultWideColumnName) {
        ASSERT_EQ(col.value(), expected_default);
        found_default = true;
      } else if (col.name() == "col_large") {
        ASSERT_EQ(col.value(), large_value);
        found_large = true;
      } else if (col.name() == "col_small") {
        ASSERT_EQ(col.value(), small_value);
        found_small = true;
      }
    }
    ASSERT_TRUE(found_default);
    ASSERT_TRUE(found_large);
    ASSERT_TRUE(found_small);
  }

  // Verify via Iterator (tests DBIter::MergeWithWideColumnBaseValue)
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek(key);
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key);
    ASSERT_EQ(iter->value(), expected_default);
  }

  // Now compact again to exercise the compaction merge path
  // (MergeHelper::MergeUntil with V2 entity base)
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify after compaction
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_default);
  }
}

TEST_F(DBWideBasicTest, GetMergeOperandsWithBlobBackedEntityDefaultColumn) {
  // Goal: cover both GetMergeOperands code paths that read a compacted V2
  // wide-column entity whose default column was moved to a blob file. The
  // first read exercises the base-value path directly, then a merge operand is
  // added so the second read exercises the merge-plus-base path.
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");

  DestroyAndReopen(options);

  const std::string key = "merge_operands_blob_entity";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  const std::string merge_operand = "suffix";

  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_FALSE(GetBlobFileNumbers().empty());

  {
    // The compacted V2 entity becomes the first operand when there are no
    // newer merge operands above it.
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 1;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, 1);
    ASSERT_EQ(merge_operands[0], default_value);
  }

  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));

  {
    // After a merge is added, GetMergeOperands must still resolve the blob
    // backed base default column while traversing the older base entry below
    // the newer merge operand.
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 2;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, 2);
    ASSERT_EQ(merge_operands[0], default_value);
    ASSERT_EQ(merge_operands[1], merge_operand);
  }
}

TEST_F(DBWideBasicTest,
       GetMergeOperandsWithBlobBackedEntityDefaultColumnDirectWriteMemtable) {
  // Goal: cover the pre-flush memtable path when blob direct write stores a
  // blob-backed V2 entity in memory. The first GetMergeOperands call exercises
  // the no-merge base-operand path. After adding a merge, DB::Get exercises
  // merge resolution against the same memtable entity, and a second
  // GetMergeOperands call exercises the merge-plus-base path.
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 50;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");

  DestroyAndReopen(options);

  const std::string key = "direct_write_merge_operands_blob_entity";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  const std::string merge_operand = "suffix";
  const std::string expected_merged = default_value + "|" + merge_operand;

  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 1;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, 1);
    ASSERT_EQ(merge_operands[0], default_value);
  }

  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));

  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_merged);
  }

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 2;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, 2);
    ASSERT_EQ(merge_operands[0], default_value);
    ASSERT_EQ(merge_operands[1], merge_operand);
  }
}

TEST_F(DBWideBasicTest,
       GetAndGetEntityWithBlobBackedDefaultColumnDirectWriteMemtableReadOnly) {
  // Goal: cover the read-only reopen path after writing a blob-backed
  // direct-write entity without manually flushing it first. The test checks
  // both `Get()`, which must resolve the default-column blob reference, and
  // `GetEntity()`, which must eagerly resolve the entity's unresolved blob
  // columns before returning them to the caller.
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 50;

  DestroyAndReopen(options);

  const std::string key = "readonly_direct_write_memtable_entity";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));

  Close();
  options.avoid_flush_during_recovery = true;
  ASSERT_OK(ReadOnlyReopen(options));

  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, default_value);
  }

  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), columns);
  }
}

TEST_F(DBWideBasicTest, ReadOnlyDirectWriteMemtableBlobBlockCacheTier) {
  // Goal: cover the read-only memtable path under kBlockCacheTier. The test
  // keeps a blob-backed direct-write entity in WAL-backed recovery state so
  // resolving either Get() or GetEntity() would require blob I/O, which must
  // surface as Incomplete rather than silently reading the blob file.
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 50;

  DestroyAndReopen(options);

  const std::string key = "readonly_direct_write_memtable_block_cache_tier";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));

  Close();
  options.avoid_flush_during_recovery = true;
  ASSERT_OK(ReadOnlyReopen(options));

  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;

  {
    PinnableSlice result;
    const Status s =
        db_->Get(read_opts, db_->DefaultColumnFamily(), key, &result);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
    ASSERT_TRUE(result.empty());
  }

  {
    PinnableWideColumns result;
    const Status s =
        db_->GetEntity(read_opts, db_->DefaultColumnFamily(), key, &result);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
    ASSERT_TRUE(result.columns().empty());
  }
}

TEST_F(DBWideBasicTest,
       GetMergeOperandsWithBlobBackedEntityDefaultColumnReadOnly) {
  // Goal: exercise OpenForReadOnly on a blob-backed V2 entity base in SST with
  // a newer merge operand in a separate SST. The read-only DB must resolve the
  // blob-backed default column for both Get() and GetMergeOperands() without
  // relying on mutable memtable state.
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");

  DestroyAndReopen(options);

  const std::string key = "readonly_merge_operands_blob_entity";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();
  const std::string merge_operand = "suffix";
  const std::string expected_merged = default_value + "|" + merge_operand;

  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_FALSE(GetBlobFileNumbers().empty());

  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));
  ASSERT_OK(Flush());

  Close();
  ASSERT_OK(ReadOnlyReopen(options));

  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_merged);
  }

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 2;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    key, merge_operands.data(), &get_merge_opts,
                                    &number_of_operands));
    ASSERT_EQ(number_of_operands, 2);
    ASSERT_EQ(merge_operands[0], default_value);
    ASSERT_EQ(merge_operands[1], merge_operand);
  }
}

TEST_F(DBWideBasicTest,
       GetMergeOperandsWithBlobBackedEntityDefaultColumnBlockCacheTier) {
  // Goal: prove the SST-backed GetMergeOperands path propagates Incomplete
  // when resolving a blob-backed default column would require I/O. One key
  // covers the direct base-entity path, and the other covers the merge-plus-
  // base path with the merge operand flushed to a newer SST.
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  options.merge_operator = MergeOperators::CreateStringAppendOperator("|");

  DestroyAndReopen(options);

  const std::string base_key = "merge_operands_blob_entity_cache_base";
  const std::string merge_key = "merge_operands_blob_entity_cache_merge";
  const std::string default_value = GenerateLargeValue(100, 'd');
  const std::string large_value = GenerateLargeValue(120, 'l');
  const std::string small_value = GenerateSmallValue();

  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value},
                      {"col_small", small_value}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), base_key,
                           columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           merge_key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), merge_key,
                       "tail"));
  ASSERT_OK(Flush());

  // Reopen to clear any cached blob readers/values so kBlockCacheTier must
  // report Incomplete instead of succeeding through a warm cache.
  Reopen(options);

  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 1;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    const Status s = db_->GetMergeOperands(
        read_opts, db_->DefaultColumnFamily(), base_key, merge_operands.data(),
        &get_merge_opts, &number_of_operands);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
  }

  {
    GetMergeOperandsOptions get_merge_opts;
    get_merge_opts.expected_max_number_of_operands = 2;

    std::array<PinnableSlice, 2> merge_operands;
    int number_of_operands = 0;

    const Status s = db_->GetMergeOperands(
        read_opts, db_->DefaultColumnFamily(), merge_key, merge_operands.data(),
        &get_merge_opts, &number_of_operands);
    ASSERT_TRUE(s.IsIncomplete()) << s.ToString();
  }
}

TEST_F(DBWideBasicTest, MergeEntityWithBlobColumnsNoDefault) {
  // Test: Merge on a V2 entity without a default column. The merge result
  // should produce a valid entity with all original columns plus a default
  // column from the merge operand.

  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  const std::string delim("|");
  options.merge_operator = MergeOperators::CreateStringAppendOperator(delim);

  DestroyAndReopen(options);

  const std::string key = "merge_no_default";
  const std::string large_value = GenerateLargeValue(100);

  // Entity without default column
  WideColumns columns{{"col_large", large_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Merge on top
  const std::string merge_operand = "merged";
  ASSERT_OK(db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key,
                       merge_operand));

  // Expected default = "|merged" (empty default + delim + merge_operand)
  const std::string expected_default = delim + merge_operand;

  // Verify via Get
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_default);
  }

  // Verify via Iterator
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek(key);
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->value(), expected_default);
  }

  // Compact to exercise compaction merge path
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify after compaction
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, expected_default);
  }
}

TEST_F(DBWideBasicTest, MergeEntityWithBlobColumnsBlockCacheTier) {
  // Test: Merge on a V2 entity with kBlockCacheTier should return
  // Incomplete (not Corruption) when blob values are not in cache.
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  const std::string delim("|");
  options.merge_operator = MergeOperators::CreateStringAppendOperator(delim);

  DestroyAndReopen(options);

  const std::string key = "merge_cache_test";
  const std::string default_value = "hello";
  const std::string large_value = GenerateLargeValue(100);

  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"col_large", large_value}};
  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());

  // Compact to produce V2 entity with blob columns
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Merge on top of the V2 entity
  ASSERT_OK(
      db_->Merge(WriteOptions(), db_->DefaultColumnFamily(), key, "world"));

  // Reopen to clear caches
  Reopen(options);

  // Read with kBlockCacheTier -- blob not in cache, merge needs blob resolution
  ReadOptions read_opts;
  read_opts.read_tier = kBlockCacheTier;
  PinnableSlice result;
  Status s = db_->Get(read_opts, db_->DefaultColumnFamily(), key, &result);
  ASSERT_TRUE(s.ok() || s.IsIncomplete()) << s.ToString();
}

TEST_F(DBWideBasicTest, AllBlobColumnsEntity) {
  // Test entity where ALL columns exceed min_blob_size
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  Reopen(options);

  constexpr char key[] = "all_blob_key";
  const std::string blob_value1 = GenerateLargeValue(100, 'a');
  const std::string blob_value2 = GenerateLargeValue(200, 'b');
  const std::string blob_value3 = GenerateLargeValue(300, 'c');

  WideColumns columns{{kDefaultWideColumnName, blob_value1},
                      {"col1", blob_value2},
                      {"col2", blob_value3}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify GetEntity resolves all blob columns
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_EQ(result.columns(), columns);
  }

  // Verify Get returns default column
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_EQ(result, blob_value1);
  }

  // Verify iterator
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key);
    ASSERT_EQ(iter->columns(), columns);
    ASSERT_EQ(iter->value(), blob_value1);
  }
}

TEST_F(DBWideBasicTest, EmptyEntityWithBlobOptions) {
  // Test empty entity (zero columns) with blob options enabled
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  Reopen(options);

  constexpr char key[] = "empty_entity_key";
  WideColumns empty_columns{};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key,
                           empty_columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Verify GetEntity returns empty columns
  {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), key,
                             &result));
    ASSERT_TRUE(result.columns().empty());
  }

  // Verify Get returns empty value (no default column)
  {
    PinnableSlice result;
    ASSERT_OK(
        db_->Get(ReadOptions(), db_->DefaultColumnFamily(), key, &result));
    ASSERT_TRUE(result.empty());
  }
}

TEST_F(DBWideBasicTest, EntityBlobReverseIteration) {
  // Test SeekForPrev and SeekToLast with blob entities
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  Reopen(options);

  constexpr char key1[] = "key1";
  constexpr char key2[] = "key2";

  const std::string blob_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();

  WideColumns columns1{{kDefaultWideColumnName, blob_value},
                       {"a", small_value}};
  WideColumns columns2{{"b", blob_value}, {"c", small_value}};

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key1,
                           columns1));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key2,
                           columns2));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // SeekToLast
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);

    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);
    ASSERT_EQ(iter->value(), blob_value);

    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // SeekForPrev
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekForPrev("key2");
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key2);
    ASSERT_EQ(iter->columns(), columns2);

    iter->SeekForPrev("key1");
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    ASSERT_EQ(iter->key(), key1);
    ASSERT_EQ(iter->columns(), columns1);
    ASSERT_EQ(iter->value(), blob_value);
  }
}

namespace {
OutputMetadata NewerVersionOutputMetadata() {
  OutputMetadata output_metadata;
  output_metadata.WantNewerVersionPresent();
  return output_metadata;
}

MultiGetOutputMetadata NewerVersionMultiGetOutputMetadata() {
  MultiGetOutputMetadata output_metadata;
  output_metadata.WantNewerVersionPresent();
  return output_metadata;
}
}  // namespace

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataNewerVersionPresent) {
  // A mixed batch reports newer writes independently for each key, whether
  // the versions live in the mutable memtable, an immutable memtable, or SSTs.
  Options options = GetDefaultOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(options);

  const WideColumns updated_columns{{"a", "1"}, {"b", "2"}};
  const WideColumns unchanged_columns{{"c", "3"}};
  const WideColumns deleted_columns{{"d", "4"}};
  const WideColumns range_deleted_columns{{"f", "6"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "updated", updated_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "unchanged", unchanged_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "deleted", deleted_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "range_deleted", range_deleted_columns));
  ASSERT_OK(Put("plain_updated", "old"));
  ASSERT_OK(Put("merged", "old"));
  ManagedSnapshot snapshot(db_.get());

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "updated", WideColumns{{"a", "10"}}));
  ASSERT_OK(Delete("deleted"));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "plain_updated", WideColumns{{"e", "5"}}));
  ASSERT_OK(Merge("merged", "new"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             "range_deleted", "range_deleted~"));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "created", WideColumns{{"g", "7"}}));

  constexpr size_t num_keys = 8;
  const std::array<Slice, num_keys> keys{
      {"updated", "unchanged", "deleted", "plain_updated", "merged",
       "range_deleted", "created", "missing"}};
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();

  auto verify = [&]() {
    std::array<ColumnFamilyHandle*, num_keys> column_families{};
    column_families.fill(db_->DefaultColumnFamily());
    std::array<PinnableWideColumns, num_keys> results;
    std::array<Status, num_keys> statuses;
    MultiGetOutputMetadata output_metadata =
        NewerVersionMultiGetOutputMetadata();
    db_->MultiGetEntityWithMetadata(
        read_options, num_keys, column_families.data(), keys.data(),
        results.data(), statuses.data(), &output_metadata);
    ASSERT_EQ(output_metadata.newer_version_present->size(), num_keys);
    const std::vector<uint8_t>& newer = *output_metadata.newer_version_present;

    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), updated_columns);
    ASSERT_TRUE(newer[0]);

    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), unchanged_columns);
    ASSERT_FALSE(newer[1]);

    ASSERT_OK(statuses[2]);
    ASSERT_EQ(results[2].columns(), deleted_columns);
    ASSERT_TRUE(newer[2]);

    ASSERT_OK(statuses[3]);
    ASSERT_EQ(results[3].columns(),
              (WideColumns{{kDefaultWideColumnName, "old"}}));
    ASSERT_TRUE(newer[3]);

    ASSERT_OK(statuses[4]);
    ASSERT_EQ(results[4].columns(),
              (WideColumns{{kDefaultWideColumnName, "old"}}));
    ASSERT_TRUE(newer[4]);

    ASSERT_OK(statuses[5]);
    ASSERT_EQ(results[5].columns(), range_deleted_columns);
    ASSERT_TRUE(newer[5]);

    ASSERT_TRUE(statuses[6].IsNotFound());
    ASSERT_TRUE(newer[6]);

    ASSERT_TRUE(statuses[7].IsNotFound());
    ASSERT_FALSE(newer[7]);

    for (size_t i = 0; i < num_keys; ++i) {
      SCOPED_TRACE(keys[i].ToString());
      PinnableWideColumns get_result;
      OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
      const Status get_status = db_->GetEntityWithMetadata(
          read_options, keys[i], &get_result, &get_output_metadata);
      ASSERT_EQ(get_status.code(), statuses[i].code()) << get_status.ToString();
      if (get_status.ok()) {
        ASSERT_EQ(get_result.columns(), results[i].columns());
      }
      ASSERT_EQ(*get_output_metadata.newer_version_present, newer[i] != 0);
    }
  };

  {
    SCOPED_TRACE("mutable memtable");
    verify();
  }
  Status resume_status;
  {
    SCOPED_TRACE("immutable memtable");
    ASSERT_OK(db_->PauseBackgroundWork());
    Defer resume_background(
        [&] { resume_status = db_->ContinueBackgroundWork(); });
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    verify();
  }
  ASSERT_OK(resume_status);
  {
    SCOPED_TRACE("SST files");
    ASSERT_OK(Flush());
    verify();
  }

  // ignore_range_deletions affects the returned entity, not newer-version
  // metadata about covering range tombstones.
  read_options.ignore_range_deletions = true;
  const Slice range_deleted_key("range_deleted");
  PinnableWideColumns result;
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  ASSERT_OK(db_->GetEntityWithMetadata(read_options, range_deleted_key, &result,
                                       &get_output_metadata));
  ASSERT_EQ(result.columns(), range_deleted_columns);
  ASSERT_TRUE(*get_output_metadata.newer_version_present);

  Status status;
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(), 1,
                                  &range_deleted_key, &result, &status,
                                  &output_metadata);
  ASSERT_OK(status);
  ASSERT_EQ(result.columns(), range_deleted_columns);
  ASSERT_TRUE((*output_metadata.newer_version_present)[0]);
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataAsPinnableAttributeGroups) {
  CreateAndReopenWithCF({"hot_cf", "cold_cf"}, GetDefaultOptions());

  const WideColumns first_default_old{{"d", "1"}};
  const WideColumns first_hot_unchanged{{"h", "1"}};
  const WideColumns first_cold_range_deleted{{"c", "1"}};
  const WideColumns second_hot_deleted{{"h", "2"}};
  ASSERT_OK(db_->PutEntity(
      WriteOptions(), "first",
      AttributeGroups{AttributeGroup(handles_[0], first_default_old),
                      AttributeGroup(handles_[1], first_hot_unchanged),
                      AttributeGroup(handles_[2], first_cold_range_deleted)}));
  ASSERT_OK(db_->PutEntity(
      WriteOptions(), "second",
      AttributeGroups{AttributeGroup(handles_[1], second_hot_deleted)}));
  ManagedSnapshot snapshot(db_.get());

  ASSERT_OK(db_->PutEntity(
      WriteOptions(), "first",
      AttributeGroups{AttributeGroup(handles_[0], WideColumns{{"d", "2"}})}));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[2], "first", "first~"));
  ASSERT_OK(db_->PutEntity(
      WriteOptions(), "second",
      AttributeGroups{AttributeGroup(handles_[0], WideColumns{{"d", "new"}})}));
  ASSERT_OK(db_->Delete(WriteOptions(), handles_[1], "second"));

  constexpr size_t num_keys = 2;
  const std::array<Slice, num_keys> keys{{"first", "second"}};
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();

  auto verify = [&]() {
    // Key 0 queries 3 CFs; key 1 queries 2 CFs (varying group counts per key).
    std::array<PinnableAttributeGroups, num_keys> results;
    results[0].emplace_back(handles_[0]);
    results[0].emplace_back(handles_[1]);
    results[0].emplace_back(handles_[2]);
    results[1].emplace_back(handles_[0]);
    results[1].emplace_back(handles_[1]);
    MultiGetOutputMetadata output_metadata =
        NewerVersionMultiGetOutputMetadata();
    db_->MultiGetEntityWithMetadata(read_options, num_keys, keys.data(),
                                    results.data(), &output_metadata);

    ASSERT_OK(results[0][0].status());
    ASSERT_EQ(results[0][0].columns(), first_default_old);
    ASSERT_OK(results[0][1].status());
    ASSERT_EQ(results[0][1].columns(), first_hot_unchanged);
    ASSERT_OK(results[0][2].status());
    ASSERT_EQ(results[0][2].columns(), first_cold_range_deleted);

    ASSERT_TRUE(results[1][0].status().IsNotFound());
    ASSERT_OK(results[1][1].status());
    ASSERT_EQ(results[1][1].columns(), second_hot_deleted);

    ASSERT_EQ(*output_metadata.newer_version_present,
              (std::vector<uint8_t>{1, 0, 1, 1, 1}));
  };

  {
    SCOPED_TRACE("mutable memtable");
    verify();
  }
  Status resume_status;
  {
    SCOPED_TRACE("immutable memtable");
    ASSERT_OK(db_->PauseBackgroundWork());
    Defer resume_background(
        [&] { resume_status = db_->ContinueBackgroundWork(); });
    for (int cf = 0; cf < 3; ++cf) {
      auto* cfd =
          static_cast_with_check<ColumnFamilyHandleImpl>(handles_[cf])->cfd();
      ASSERT_OK(dbfull()->TEST_SwitchMemtable(cfd));
    }
    verify();
  }
  ASSERT_OK(resume_status);
  {
    SCOPED_TRACE("SST files");
    for (int cf = 0; cf < 3; ++cf) {
      ASSERT_OK(Flush(cf));
    }
    verify();
  }
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataAcrossColumnFamilies) {
  // Unsorted mixed-CF reads keep metadata aligned with input order.
  CreateAndReopenWithCF({"corinthian"}, GetDefaultOptions());

  const WideColumns default_old{{"x", "1"}};
  const WideColumns cf_old{{"y", "1"}};
  const WideColumns cf_stable{{"z", "1"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "k1",
                           default_old));
  ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], "k2", cf_old));
  ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], "k3", cf_stable));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "k1",
                           WideColumns{{"x", "2"}}));
  ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], "k2",
                           WideColumns{{"y", "2"}}));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  constexpr size_t num_keys = 3;
  const std::array<ColumnFamilyHandle*, num_keys> column_families{
      {handles_[1], db_->DefaultColumnFamily(), handles_[1]}};
  const std::array<Slice, num_keys> keys{{"k2", "k1", "k3"}};
  std::array<PinnableWideColumns, num_keys> results;
  std::array<Status, num_keys> statuses;
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  db_->MultiGetEntityWithMetadata(
      read_options, num_keys, column_families.data(), keys.data(),
      results.data(), statuses.data(), &output_metadata);

  for (const Status& s : statuses) {
    ASSERT_OK(s);
  }
  ASSERT_EQ(results[0].columns(), cf_old);
  ASSERT_EQ(results[1].columns(), default_old);
  ASSERT_EQ(results[2].columns(), cf_stable);
  ASSERT_EQ(*output_metadata.newer_version_present,
            (std::vector<uint8_t>{1, 1, 0}));
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataWithoutSnapshotOrRequest) {
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           WideColumns{{"a", "1"}}));
  ManagedSnapshot snapshot(db_.get());
  const WideColumns latest_columns{{"a", "2"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           latest_columns));

  const Slice key("key");
  PinnableWideColumns result;
  Status status;

  // Without a snapshot the flag is requested but always left false.
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  ASSERT_OK(db_->GetEntityWithMetadata(ReadOptions(), key, &result,
                                       &get_output_metadata));
  ASSERT_EQ(result.columns(), latest_columns);
  ASSERT_FALSE(*get_output_metadata.newer_version_present);

  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  db_->MultiGetEntityWithMetadata(ReadOptions(), db_->DefaultColumnFamily(), 1,
                                  &key, &result, &status, &output_metadata);
  ASSERT_OK(status);
  ASSERT_EQ(result.columns(), latest_columns);
  ASSERT_EQ(*output_metadata.newer_version_present, std::vector<uint8_t>{0});

  PinnableAttributeGroups attribute_groups;
  attribute_groups.emplace_back(db_->DefaultColumnFamily());
  db_->MultiGetEntityWithMetadata(ReadOptions(), 1, &key, &attribute_groups,
                                  &output_metadata);
  ASSERT_OK(attribute_groups[0].status());
  ASSERT_EQ(attribute_groups[0].columns(), latest_columns);
  ASSERT_EQ(*output_metadata.newer_version_present, std::vector<uint8_t>{0});

  // Unrequested metadata stays disengaged, and null metadata is allowed.
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  OutputMetadata get_unrequested;
  ASSERT_OK(
      db_->GetEntityWithMetadata(read_options, key, &result, &get_unrequested));
  ASSERT_EQ(result.columns(), (WideColumns{{"a", "1"}}));
  ASSERT_FALSE(get_unrequested.newer_version_present.has_value());
  ASSERT_FALSE(get_unrequested.timestamp.has_value());
  ASSERT_OK(db_->GetEntityWithMetadata(read_options, key, &result,
                                       /*output_metadata=*/nullptr));
  ASSERT_EQ(result.columns(), (WideColumns{{"a", "1"}}));

  MultiGetOutputMetadata unrequested;
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(), 1,
                                  &key, &result, &status, &unrequested);
  ASSERT_OK(status);
  ASSERT_EQ(result.columns(), (WideColumns{{"a", "1"}}));
  ASSERT_FALSE(unrequested.newer_version_present.has_value());
  ASSERT_FALSE(unrequested.timestamps.has_value());

  db_->MultiGetEntityWithMetadata(read_options, 1, &key, &attribute_groups,
                                  &unrequested);
  ASSERT_OK(attribute_groups[0].status());
  ASSERT_EQ(attribute_groups[0].columns(), (WideColumns{{"a", "1"}}));
  ASSERT_FALSE(unrequested.newer_version_present.has_value());
  ASSERT_FALSE(unrequested.timestamps.has_value());

  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(), 1,
                                  &key, &result, &status,
                                  /*output_metadata=*/nullptr);
  ASSERT_OK(status);
  ASSERT_EQ(result.columns(), (WideColumns{{"a", "1"}}));

  db_->MultiGetEntityWithMetadata(read_options, 1, &key, &attribute_groups,
                                  /*output_metadata=*/nullptr);
  ASSERT_OK(attribute_groups[0].status());
  ASSERT_EQ(attribute_groups[0].columns(), (WideColumns{{"a", "1"}}));
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataNotSupported) {
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           WideColumns{{"a", "1"}}));
  ManagedSnapshot snapshot(db_.get());

  constexpr size_t num_keys = 2;
  const std::array<Slice, num_keys> keys{{"key", "missing"}};
  std::array<PinnableWideColumns, num_keys> results;
  std::array<Status, num_keys> statuses;
  std::array<PinnableAttributeGroups, num_keys> attribute_groups;
  attribute_groups[0].emplace_back(db_->DefaultColumnFamily());
  attribute_groups[1].emplace_back(db_->DefaultColumnFamily());

  // Timestamps are rejected with or without a snapshot.
  for (const Snapshot* read_snapshot :
       {static_cast<const Snapshot*>(nullptr), snapshot.snapshot()}) {
    SCOPED_TRACE(read_snapshot == nullptr ? "no snapshot" : "snapshot");
    ReadOptions read_options;
    read_options.snapshot = read_snapshot;
    OutputMetadata get_output_metadata;
    get_output_metadata.WantTimestamp().WantNewerVersionPresent();
    *get_output_metadata.newer_version_present = true;
    ASSERT_TRUE(db_->GetEntityWithMetadata(read_options, "key", &results[0],
                                           &get_output_metadata)
                    .IsNotSupported());
    ASSERT_FALSE(*get_output_metadata.newer_version_present);

    MultiGetOutputMetadata output_metadata;
    output_metadata.WantTimestamps().WantNewerVersionPresent();
    db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                    num_keys, keys.data(), results.data(),
                                    statuses.data(), &output_metadata);
    for (const Status& s : statuses) {
      ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    }
    ASSERT_EQ(output_metadata.timestamps->size(), num_keys);
    ASSERT_EQ(*output_metadata.newer_version_present,
              std::vector<uint8_t>(num_keys, 0));

    db_->MultiGetEntityWithMetadata(read_options, num_keys, keys.data(),
                                    attribute_groups.data(), &output_metadata);
    for (const auto& group : attribute_groups) {
      ASSERT_TRUE(group[0].status().IsNotSupported())
          << group[0].status().ToString();
    }
    ASSERT_EQ(output_metadata.timestamps->size(), num_keys);
    ASSERT_EQ(*output_metadata.newer_version_present,
              std::vector<uint8_t>(num_keys, 0));
  }

  // kPersistedTier rejects tracked snapshot reads only.
  ReadOptions read_options;
  read_options.read_tier = kPersistedTier;
  read_options.snapshot = snapshot.snapshot();
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  ASSERT_TRUE(db_->GetEntityWithMetadata(read_options, "key", &results[0],
                                         &get_output_metadata)
                  .IsNotSupported());
  ASSERT_FALSE(*get_output_metadata.newer_version_present);

  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                  num_keys, keys.data(), results.data(),
                                  statuses.data(), &output_metadata);
  for (const Status& s : statuses) {
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
  }
  ASSERT_EQ(*output_metadata.newer_version_present,
            std::vector<uint8_t>(num_keys, 0));

  db_->MultiGetEntityWithMetadata(read_options, num_keys, keys.data(),
                                  attribute_groups.data(), &output_metadata);
  for (const auto& group : attribute_groups) {
    ASSERT_TRUE(group[0].status().IsNotSupported())
        << group[0].status().ToString();
  }
  ASSERT_EQ(*output_metadata.newer_version_present,
            std::vector<uint8_t>(num_keys, 0));

  read_options.snapshot = nullptr;
  ASSERT_OK(db_->GetEntityWithMetadata(read_options, "key", &results[0],
                                       &get_output_metadata));
  ASSERT_EQ(results[0].columns(), (WideColumns{{"a", "1"}}));
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                  num_keys, keys.data(), results.data(),
                                  statuses.data(), &output_metadata);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(results[0].columns(), (WideColumns{{"a", "1"}}));
  ASSERT_TRUE(statuses[1].IsNotFound());

  db_->MultiGetEntityWithMetadata(read_options, num_keys, keys.data(),
                                  attribute_groups.data(), &output_metadata);
  ASSERT_OK(attribute_groups[0][0].status());
  ASSERT_EQ(attribute_groups[0][0].columns(), (WideColumns{{"a", "1"}}));
  ASSERT_TRUE(attribute_groups[1][0].status().IsNotFound());
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataInvalidArguments) {
  const Slice key("key");
  ColumnFamilyHandle* column_family = db_->DefaultColumnFamily();
  ColumnFamilyHandle* null_column_family = nullptr;
  PinnableWideColumns result;
  Status status;
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  constexpr size_t num_keys = 1;

  ASSERT_TRUE(db_->GetEntityWithMetadata(ReadOptions(),
                                         /*column_family=*/nullptr, key,
                                         &result, &get_output_metadata)
                  .IsInvalidArgument());
  ASSERT_TRUE(db_->GetEntityWithMetadata(ReadOptions(), column_family, key,
                                         /*columns=*/nullptr,
                                         &get_output_metadata)
                  .IsInvalidArgument());

  db_->MultiGetEntityWithMetadata(
      ReadOptions(), num_keys, static_cast<ColumnFamilyHandle* const*>(nullptr),
      &key, &result, &status, &output_metadata);
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();
  ASSERT_EQ(*output_metadata.newer_version_present, std::vector<uint8_t>{0});

  db_->MultiGetEntityWithMetadata(ReadOptions(), num_keys, &column_family,
                                  /*keys=*/nullptr, &result, &status,
                                  &output_metadata);
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();

  db_->MultiGetEntityWithMetadata(ReadOptions(), num_keys, &column_family, &key,
                                  /*results=*/nullptr, &status,
                                  &output_metadata);
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();

  db_->MultiGetEntityWithMetadata(ReadOptions(), num_keys, &null_column_family,
                                  &key, &result, &status, &output_metadata);
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();

  PinnableAttributeGroups attribute_groups;
  attribute_groups.emplace_back(column_family);
  attribute_groups.emplace_back(/*column_family=*/nullptr);
  db_->MultiGetEntityWithMetadata(
      ReadOptions(), num_keys, &key,
      static_cast<PinnableAttributeGroups*>(nullptr), &output_metadata);
  ASSERT_TRUE(output_metadata.newer_version_present->empty());

  db_->MultiGetEntityWithMetadata(ReadOptions(), num_keys, /*keys=*/nullptr,
                                  &attribute_groups, &output_metadata);
  ASSERT_TRUE(attribute_groups[0].status().IsInvalidArgument());
  ASSERT_TRUE(attribute_groups[1].status().IsInvalidArgument());

  db_->MultiGetEntityWithMetadata(ReadOptions(), num_keys, &key,
                                  &attribute_groups, &output_metadata);
  ASSERT_TRUE(attribute_groups[0].status().IsIncomplete());
  ASSERT_TRUE(attribute_groups[1].status().IsInvalidArgument());

  ReadOptions read_options;
  read_options.io_activity = Env::IOActivity::kGet;
  ASSERT_TRUE(db_->GetEntityWithMetadata(read_options, column_family, key,
                                         &result, &get_output_metadata)
                  .IsInvalidArgument());
  db_->MultiGetEntityWithMetadata(read_options, num_keys, &column_family, &key,
                                  &result, &status, &output_metadata);
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();
  db_->MultiGetEntityWithMetadata(read_options, num_keys, &key,
                                  &attribute_groups, &output_metadata);
  ASSERT_TRUE(attribute_groups[0].status().IsInvalidArgument());
  ASSERT_TRUE(attribute_groups[1].status().IsInvalidArgument());
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataRowCache) {
  Options options = GetDefaultOptions();
  options.row_cache = NewLRUCache(1 << 20);
  options.statistics = CreateDBStatistics();
  Reopen(options);

  const WideColumns old_columns{{"a", "old"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "sst_key", old_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "memtable_key", old_columns));
  ASSERT_OK(Flush());
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "sst_key", WideColumns{{"a", "new"}}));
  ASSERT_OK(Flush());

  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  constexpr size_t num_keys = 2;
  const std::array<Slice, num_keys> keys{{"sst_key", "memtable_key"}};
  std::array<PinnableWideColumns, num_keys> results;
  std::array<Status, num_keys> statuses;

  // Prime row-cache entries for the snapshot-visible entities.
  db_->MultiGetEntity(read_options, db_->DefaultColumnFamily(), num_keys,
                      keys.data(), results.data(), statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "memtable_key", WideColumns{{"a", "new"}}));

  // The newer SST version must still be observed even though the snapshot
  // entity is cached, and the newer memtable version must allow the cached
  // snapshot entity to be replayed.
  for (int i = 0; i < 2; ++i) {
    SCOPED_TRACE(i);
    const uint64_t row_cache_hits =
        options.statistics->getTickerCount(ROW_CACHE_HIT);
    MultiGetOutputMetadata output_metadata =
        NewerVersionMultiGetOutputMetadata();
    db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                    num_keys, keys.data(), results.data(),
                                    statuses.data(), &output_metadata);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ(results[0].columns(), old_columns);
    ASSERT_OK(statuses[1]);
    ASSERT_EQ(results[1].columns(), old_columns);
    ASSERT_EQ(*output_metadata.newer_version_present,
              (std::vector<uint8_t>{1, 1}));
    ASSERT_GE(options.statistics->getTickerCount(ROW_CACHE_HIT),
              row_cache_hits + 1);

    PinnableWideColumns get_result;
    OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
    ASSERT_OK(db_->GetEntityWithMetadata(read_options, "sst_key", &get_result,
                                         &get_output_metadata));
    ASSERT_EQ(get_result.columns(), old_columns);
    ASSERT_TRUE(*get_output_metadata.newer_version_present);
  }
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataBlobColumns) {
  Options options = GetBlobTestOptions();
  options.min_blob_size = 50;
  Reopen(options);

  const std::string blob_value = GenerateLargeValue(100);
  const std::string small_value = GenerateSmallValue();
  const WideColumns updated_columns{{kDefaultWideColumnName, blob_value},
                                    {"attr", small_value}};
  const WideColumns unchanged_columns{{"x", blob_value}, {"y", blob_value}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "updated", updated_columns));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "unchanged", unchanged_columns));
  ASSERT_OK(Flush());
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                           "updated", WideColumns{{"attr", blob_value}}));
  ASSERT_OK(Flush());

  constexpr size_t num_keys = 2;
  const std::array<Slice, num_keys> keys{{"updated", "unchanged"}};
  std::array<PinnableWideColumns, num_keys> results;
  std::array<Status, num_keys> statuses;
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                  num_keys, keys.data(), results.data(),
                                  statuses.data(), &output_metadata);

  ASSERT_OK(statuses[0]);
  ASSERT_EQ(results[0].columns(), updated_columns);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ(results[1].columns(), unchanged_columns);
  ASSERT_EQ(*output_metadata.newer_version_present,
            (std::vector<uint8_t>{1, 0}));

  PinnableWideColumns get_result;
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  ASSERT_OK(db_->GetEntityWithMetadata(read_options, "updated", &get_result,
                                       &get_output_metadata));
  ASSERT_EQ(get_result.columns(), updated_columns);
  ASSERT_TRUE(*get_output_metadata.newer_version_present);
  ASSERT_OK(db_->GetEntityWithMetadata(read_options, "unchanged", &get_result,
                                       &get_output_metadata));
  ASSERT_EQ(get_result.columns(), unchanged_columns);
  ASSERT_FALSE(*get_output_metadata.newer_version_present);
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataLargeBatch) {
  // Exceeds MultiGetContext::MAX_BATCH_SIZE so the single-CF overload builds
  // its column family array on the heap.
  constexpr size_t num_keys = MultiGetContext::MAX_BATCH_SIZE + 8;
  std::vector<std::string> key_strings;
  for (size_t i = 0; i < num_keys; ++i) {
    key_strings.push_back("key" + std::to_string(i));
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             key_strings.back(), WideColumns{{"v", "old"}}));
  }
  ManagedSnapshot snapshot(db_.get());
  for (size_t i = 1; i < num_keys; i += 2) {
    ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                             key_strings[i], WideColumns{{"v", "new"}}));
  }

  const std::vector<Slice> keys(key_strings.begin(), key_strings.end());
  std::vector<PinnableWideColumns> results(num_keys);
  std::vector<Status> statuses(num_keys);
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  db_->MultiGetEntityWithMetadata(read_options, db_->DefaultColumnFamily(),
                                  num_keys, keys.data(), results.data(),
                                  statuses.data(), &output_metadata);

  ASSERT_EQ(output_metadata.newer_version_present->size(), num_keys);
  for (size_t i = 0; i < num_keys; ++i) {
    SCOPED_TRACE(i);
    ASSERT_OK(statuses[i]);
    ASSERT_EQ(results[i].columns(), (WideColumns{{"v", "old"}}));
    ASSERT_EQ((*output_metadata.newer_version_present)[i],
              static_cast<uint8_t>(i % 2));
  }
}

TEST_F(DBWideBasicTest, MultiGetEntityWithMetadataThroughStackableDB) {
  const WideColumns old_columns{{"a", "1"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           old_columns));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                           WideColumns{{"a", "2"}}));

  StackableDB stackable_db(std::shared_ptr<DB>(db_.get(), [](DB*) {}));
  const Slice key("key");
  PinnableWideColumns result;
  Status status;
  OutputMetadata get_output_metadata = NewerVersionOutputMetadata();
  MultiGetOutputMetadata output_metadata = NewerVersionMultiGetOutputMetadata();
  ReadOptions read_options;
  read_options.snapshot = snapshot.snapshot();
  ASSERT_OK(stackable_db.GetEntityWithMetadata(read_options, key, &result,
                                               &get_output_metadata));
  ASSERT_EQ(result.columns(), old_columns);
  ASSERT_TRUE(*get_output_metadata.newer_version_present);

  stackable_db.MultiGetEntityWithMetadata(
      read_options, stackable_db.DefaultColumnFamily(), 1, &key, &result,
      &status, &output_metadata);

  ASSERT_OK(status);
  ASSERT_EQ(result.columns(), old_columns);
  ASSERT_EQ(*output_metadata.newer_version_present, std::vector<uint8_t>{1});

  PinnableAttributeGroups attribute_groups;
  attribute_groups.emplace_back(stackable_db.DefaultColumnFamily());
  output_metadata = NewerVersionMultiGetOutputMetadata();
  stackable_db.MultiGetEntityWithMetadata(read_options, 1, &key,
                                          &attribute_groups, &output_metadata);
  ASSERT_OK(attribute_groups[0].status());
  ASSERT_EQ(attribute_groups[0].columns(), old_columns);
  ASSERT_EQ(*output_metadata.newer_version_present, std::vector<uint8_t>{1});
}

// Tests of entity merge operands: merge operands whose value is a wide-column
// entity. Most tests use test::ColumnUpsertMergeOperator: the newest write of
// each column wins, and a plain value or plain operand sets the default
// column.
class DBMergeEntityTest : public DBWideBasicTest {
 protected:
  // The stage of the data when the test reads it.
  enum class Stage {
    kMemtable,
    // Reopened, so the data is read back from the WAL into the memtable.
    kWalRecovery,
    // Flushed after each write, so each SST file has one entry and a read
    // merges operands from several files.
    kFlushEach,
    // Flushed after each write, then compacted to the bottom level, which
    // runs the full merges.
    kCompacted,
  };

  static std::string StageName(Stage stage) {
    switch (stage) {
      case Stage::kMemtable:
        return "memtable";
      case Stage::kWalRecovery:
        return "wal_recovery";
      case Stage::kFlushEach:
        return "flush_each";
      case Stage::kCompacted:
        return "compacted";
    }
    return "unknown";
  }

  // Runs `write` to make one write, then flushes it in the stages that flush
  // after each write.
  void Write(Stage stage, const std::function<Status()>& write) {
    ASSERT_OK(write());
    if (stage == Stage::kFlushEach || stage == Stage::kCompacted) {
      ASSERT_OK(Flush());
    }
  }

  // Moves the data written by Write() to its final place for `stage`.
  void FinishStage(Stage stage, const Options& options) {
    if (stage == Stage::kWalRecovery) {
      Reopen(options);
    } else if (stage == Stage::kCompacted) {
      ASSERT_NO_FATAL_FAILURE(CompactAll());
    }
  }

  Options GetMergeEntityOptions(std::shared_ptr<MergeOperator> merge_operator) {
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.merge_operator = std::move(merge_operator);
    return options;
  }

  // Checks that the DB holds exactly `expected` (key and columns, sorted by
  // key), through Get(), GetEntity(), MultiGet(), MultiGetEntity(), and
  // forward and reverse iteration. A plain-value read returns the value of
  // the default column, or an empty value if there is none.
  void VerifyKeys(
      const ReadOptions& read_options,
      const std::vector<std::pair<std::string, WideColumns>>& expected) {
    ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
    std::vector<Slice> keys;
    for (const auto& [key, columns] : expected) {
      SCOPED_TRACE("key=" + key);
      keys.emplace_back(key);
      const std::string value =
          WideColumnsHelper::HasDefaultColumn(columns)
              ? WideColumnsHelper::GetDefaultColumn(columns).ToString()
              : std::string();

      PinnableSlice get_value;
      ASSERT_OK(db_->Get(read_options, cfh, key, &get_value));
      ASSERT_EQ(value, get_value);

      PinnableWideColumns get_columns;
      ASSERT_OK(db_->GetEntity(read_options, cfh, key, &get_columns));
      ASSERT_EQ(columns, get_columns.columns());
    }

    const size_t num_keys = keys.size();
    std::vector<PinnableSlice> values(num_keys);
    std::vector<Status> statuses(num_keys);
    db_->MultiGet(read_options, cfh, num_keys, keys.data(), values.data(),
                  statuses.data());
    std::vector<PinnableWideColumns> results(num_keys);
    std::vector<Status> entity_statuses(num_keys);
    db_->MultiGetEntity(read_options, cfh, num_keys, keys.data(),
                        results.data(), entity_statuses.data());
    for (size_t i = 0; i < num_keys; ++i) {
      SCOPED_TRACE("multiget key=" + expected[i].first);
      const WideColumns& columns = expected[i].second;
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(WideColumnsHelper::HasDefaultColumn(columns)
                    ? WideColumnsHelper::GetDefaultColumn(columns)
                    : Slice(),
                values[i]);
      ASSERT_OK(entity_statuses[i]);
      ASSERT_EQ(columns, results[i].columns());
    }

    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options, cfh));
    size_t i = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++i) {
      ASSERT_LT(i, num_keys);
      ASSERT_EQ(expected[i].first, iter->key());
      ASSERT_EQ(expected[i].second, iter->columns());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(num_keys, i);
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      ASSERT_GT(i, 0U);
      --i;
      ASSERT_EQ(expected[i].first, iter->key());
      ASSERT_EQ(expected[i].second, iter->columns());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(0U, i);
  }

  // Compacts all files into the bottom level and rewrites that level, so
  // the compaction runs the merges (a trivial move would not).
  void CompactAll() {
    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  }

  // Returns FileMetaData::has_entity_merge_operands of each file of a column
  // family, in level order.
  std::vector<bool> EntityOperandFileFlags(ColumnFamilyHandle* cfh) {
    std::vector<std::vector<FileMetaData>> files_by_level;
    dbfull()->TEST_GetFilesMetaData(cfh, &files_by_level);
    std::vector<bool> flags;
    for (const auto& level : files_by_level) {
      for (const auto& file : level) {
        flags.push_back(file.has_entity_merge_operands);
      }
    }
    return flags;
  }

  // Opens the DB with `options` for the default column family, plus three
  // column families that cannot store entity merge operands: "append" (a
  // merge operator without entity operand support), "no_operator" and "udt"
  // (user-defined timestamps). Sets `*cf_names` and `*cf_options` in the
  // order of handles_.
  void OpenWithUnsupportedColumnFamilies(const Options& options,
                                         std::vector<std::string>* cf_names,
                                         std::vector<Options>* cf_options) {
    DestroyAndReopen(options);
    Options append_options = options;
    append_options.merge_operator =
        MergeOperators::CreateStringAppendOperator();
    Options no_operator_options = options;
    no_operator_options.merge_operator = nullptr;
    Options udt_options = options;
    udt_options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    CreateColumnFamilies({"append"}, append_options);
    CreateColumnFamilies({"no_operator"}, no_operator_options);
    CreateColumnFamilies({"udt"}, udt_options);
    *cf_names = {"default", "append", "no_operator", "udt"};
    *cf_options = {options, append_options, no_operator_options, udt_options};
    ReopenWithColumnFamilies(*cf_names, *cf_options);
  }

  // Returns a batch with a Put of `put_key` to the default column family and
  // an entity merge operand for column family `handles_[cf]`.
  WriteBatch MakeEntityBatch(int cf, const std::string& put_key) {
    WriteBatch batch;
    EXPECT_OK(batch.Put(handles_[0], put_key, "v"));
    // WriteBatch::MergeEntity() rejects a column family with user-defined
    // timestamps, so use the internal API to build the batch.
    EXPECT_OK(WriteBatchInternal::MergeEntity(&batch, handles_[cf]->GetID(),
                                              "k", {{"c", "x"}}));
    return batch;
  }

  // Returns the sum of num_merge_operands over all SST files.
  uint64_t NumMergeOperandsInFiles() {
    TablePropertiesCollection props;
    EXPECT_OK(db_->GetPropertiesOfAllTables(&props));
    uint64_t num = 0;
    for (const auto& file_props : props) {
      num += file_props.second->num_merge_operands;
    }
    return num;
  }
};

// A merge operator whose partial merge always gives an entity operand, even
// for plain operands, so a flush stores entity operands without any write
// API that writes them. A plain operand always sets the column "partial", in
// a full merge and in a partial merge, so a test can tell the operands apart
// and a partial merge does not change the result. An entity operand updates
// its columns, and a plain base value is the default column. Every full
// merge gives an entity. Optionally, ShouldMerge() always returns true.
class EntityPartialMergeOperator : public MergeOperator {
 public:
  explicit EntityPartialMergeOperator(bool should_merge)
      : should_merge_(should_merge) {}

  const char* Name() const override { return "EntityPartialMergeOperator"; }

  bool SupportsEntityOperands() const override { return true; }

  bool FullMergeV4(const MergeOperationInputV4& merge_in,
                   MergeOperationOutputV4* merge_out) const override {
    const std::map<std::string, std::string> columns = MergedColumns(merge_in);
    merge_out->new_value =
        MergeOperationOutputV4::NewColumns(columns.begin(), columns.end());
    return true;
  }

  bool PartialMergeMultiV2(
      const Slice& /* key */, const std::vector<MergeOperand>& operand_list,
      std::variant<std::string, MergeOperationOutputV4::NewColumns>* new_value,
      Logger* /* logger */) const override {
    std::map<std::string, std::string> columns;
    Apply(operand_list, &columns);
    *new_value =
        MergeOperationOutputV4::NewColumns(columns.begin(), columns.end());
    return true;
  }

  bool ShouldMerge(const std::vector<Slice>& /* operands */) const override {
    return should_merge_;
  }

 protected:
  // Returns the columns of the full merge result.
  static std::map<std::string, std::string> MergedColumns(
      const MergeOperationInputV4& merge_in) {
    std::map<std::string, std::string> columns;
    if (const Slice* value = std::get_if<Slice>(&merge_in.existing_value)) {
      columns[""] = value->ToString();
    } else if (const WideColumns* existing =
                   std::get_if<WideColumns>(&merge_in.existing_value)) {
      for (const auto& column : *existing) {
        columns[column.name().ToString()] = column.value().ToString();
      }
    }
    Apply(merge_in.operand_list, &columns);
    return columns;
  }

 private:
  static void Apply(const std::vector<MergeOperand>& operands,
                    std::map<std::string, std::string>* columns) {
    for (const auto& operand : operands) {
      if (const Slice* plain = std::get_if<Slice>(&operand)) {
        (*columns)["partial"] = plain->ToString();
      } else {
        for (const auto& column : std::get<WideColumns>(operand)) {
          (*columns)[column.name().ToString()] = column.value().ToString();
        }
      }
    }
  }

  const bool should_merge_;
};

// Entity merge operands made by a flush (a partial merge of plain operands)
// are read correctly with base values in a lower level: through Get(),
// MultiGet(), GetEntity(), MultiGetEntity() and iteration in both directions,
// also with the reverse-iteration reseek path
// (max_sequential_skip_in_iterations=1) and with a newer plain operand in the
// memtable. Without ShouldMerge(), reads give the same result before and
// after the flush. GetMergeOperands() returns NotSupported. A ShouldMerge()
// that always returns true is not called once an entity operand is
// collected, so the base value is still merged in.
TEST_F(DBMergeEntityTest, ReadEntityOperandsFromPartialMerge) {
  for (bool should_merge : {false, true}) {
    for (uint64_t max_skip : {uint64_t{8}, uint64_t{1}}) {
      SCOPED_TRACE("should_merge=" + std::to_string(should_merge) +
                   " max_skip=" + std::to_string(max_skip));
      Options options = GetMergeEntityOptions(
          std::make_shared<EntityPartialMergeOperator>(should_merge));
      options.max_sequential_skip_in_iterations = max_skip;
      DestroyAndReopen(options);
      const WriteOptions wo;
      ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
      ASSERT_OK(db_->PutEntity(wo, cfh, "a", {{"b", "base"}}));
      ASSERT_OK(db_->Put(wo, "c", "cbase"));
      ASSERT_NO_FATAL_FAILURE(CompactAll());
      ASSERT_OK(db_->Merge(wo, "a", "p1"));
      ASSERT_OK(db_->Merge(wo, "a", "p2"));
      ASSERT_OK(db_->Merge(wo, "c", "q1"));
      ASSERT_OK(db_->Merge(wo, "c", "q2"));
      std::vector<std::pair<std::string, WideColumns>> expected{
          {"a", {{"b", "base"}, {"partial", "p2"}}},
          {"c", {{"", "cbase"}, {"partial", "q2"}}},
      };
      if (!should_merge) {
        // The plain operands are still in the memtable. The flush below
        // replaces them with one entity operand per key, and the reads must
        // not change.
        ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
      }
      ASSERT_OK(Flush());

      std::vector<KeyVersion> versions;
      ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(),
                                  std::numeric_limits<size_t>::max(),
                                  &versions));
      ASSERT_EQ(4U, versions.size());
      ASSERT_EQ(kTypeMergeEntity, versions[0].type);
      ASSERT_EQ(kTypeMergeEntity, versions[2].type);
      ASSERT_EQ(2U, NumMergeOperandsInFiles());
      // The flushed entity operands alone give the same result as before the
      // flush (with ShouldMerge() too, because the lookup reads down to the
      // base value once it has collected an entity operand).
      ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));

      // Without ShouldMerge(), a newer plain operand in the memtable gives
      // each key two operands, so iteration collects the entity operand after
      // the first operand. With ShouldMerge() returning true, a newer plain
      // operand would be collected first and stop the lookup.
      if (!should_merge) {
        ASSERT_OK(db_->Merge(wo, "a", "p3"));
        ASSERT_OK(db_->Merge(wo, "c", "q3"));
        expected = {{"a", {{"b", "base"}, {"partial", "p3"}}},
                    {"c", {{"", "cbase"}, {"partial", "q3"}}}};
      }
      ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));

      GetMergeOperandsOptions merge_operands_options;
      merge_operands_options.expected_max_number_of_operands = 4;
      std::vector<PinnableSlice> operands(4);
      int num_operands = 0;
      ASSERT_EQ(Status::Code::kNotSupported,
                db_->GetMergeOperands(ReadOptions(), cfh, "a", operands.data(),
                                      &merge_operands_options, &num_operands)
                    .code());

      ASSERT_OK(Flush());
      ASSERT_NO_FATAL_FAILURE(CompactAll());
      ASSERT_EQ(0U, NumMergeOperandsInFiles());
      ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
    }
  }
}

// A merge operator like EntityPartialMergeOperator whose full merge returns
// an existing entity operand (ExistingOperand) when that operand already has
// exactly the columns of the result. So the result is the same whether or not
// a partial merge made that entity operand, and the ExistingOperand path runs
// only after a partial merge. num_existing_operand_results counts it.
class PickEntityOperandMergeOperator : public EntityPartialMergeOperator {
 public:
  PickEntityOperandMergeOperator()
      : EntityPartialMergeOperator(/*should_merge=*/false) {}

  const char* Name() const override { return "PickEntityOperandMergeOperator"; }

  bool FullMergeV4(const MergeOperationInputV4& merge_in,
                   MergeOperationOutputV4* merge_out) const override {
    const std::map<std::string, std::string> columns = MergedColumns(merge_in);
    for (size_t i = merge_in.operand_list.size(); i > 0; --i) {
      const WideColumns* operand =
          std::get_if<WideColumns>(&merge_in.operand_list[i - 1]);
      if (operand == nullptr || operand->size() != columns.size()) {
        continue;
      }
      bool same = true;
      for (const auto& column : *operand) {
        const auto it = columns.find(column.name().ToString());
        if (it == columns.end() || it->second != column.value()) {
          same = false;
          break;
        }
      }
      if (same) {
        ++num_existing_operand_results;
        merge_out->new_value = MergeOperationOutputV4::ExistingOperand{i - 1};
        return true;
      }
    }
    merge_out->new_value =
        MergeOperationOutputV4::NewColumns(columns.begin(), columns.end());
    return true;
  }

  mutable std::atomic<int> num_existing_operand_results{0};
};

// A reverse scan moves the internal iterator past an entry before it returns
// the value, so it must copy a value that the table cannot pin. Here a
// full-mode external table refuses to pin, and frees each value when its
// iterator moves. The keys have one or two entity operands on an entity base,
// on a plain base and without a base, and the merge operator returns an
// existing operand as the result where it can. SeekToLast(), Prev() and
// SeekForPrev() return the right columns, both when the scan reads the entries
// of a key backward (max_sequential_skip_in_iterations=8) and when it seeks to
// the newest entry of the key (0).
TEST_F(DBMergeEntityTest, ReverseScanCopiesUnpinnedEntityOperands) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_SKIP("Test requires non-encrypted environment");
    return;
  }
  // Long values are in heap memory of their own, so ASAN finds a read of a
  // value that was freed.
  const std::string base(100, 'b');
  const std::string op1(100, '1');
  const std::string op2(100, '2');
  const std::string op3(100, '3');
  const std::string op4(100, '4');
  for (uint64_t max_skip : {uint64_t{8}, uint64_t{0}}) {
    SCOPED_TRACE("max_skip=" + std::to_string(max_skip));
    auto merge_operator = std::make_shared<PickEntityOperandMergeOperator>();
    Options options = GetMergeEntityOptions(merge_operator);
    options.max_sequential_skip_in_iterations = max_skip;
    options.table_factory = NewExternalTableFactory(
        std::make_shared<SimpleFullExternalTableFactory>());
    DestroyAndReopen(options);
    const WriteOptions wo;
    ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
    ASSERT_OK(db_->PutEntity(wo, cfh, "a", {{"b", base}}));
    ASSERT_OK(db_->Put(wo, "c", base));
    ASSERT_OK(db_->PutEntity(wo, cfh, "g", {{"b", base}}));
    ASSERT_OK(db_->Put(wo, "i", base));
    ASSERT_NO_FATAL_FAILURE(CompactAll());
    // Each flush stores one entity operand per key.
    for (const std::string key : {"a", "c", "e"}) {
      ASSERT_OK(db_->Merge(wo, key, op1));
      ASSERT_OK(db_->Merge(wo, key, op2));
    }
    ASSERT_OK(Flush());
    for (const std::string key : {"a", "e"}) {
      ASSERT_OK(db_->Merge(wo, key, op3));
      ASSERT_OK(db_->Merge(wo, key, op4));
    }
    ASSERT_OK(Flush());
    ASSERT_EQ(5U, NumMergeOperandsInFiles());

    std::atomic<int> refused_pins{0};
    std::atomic<int> seek_path_count{0};
    SyncPoint::GetInstance()->SetCallBack(
        "SimpleExternalTableIterator::PinValue", [&](void* arg) {
          *static_cast<bool*>(arg) = false;
          refused_pins++;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBIter::FindValueForCurrentKeyUsingSeek:ikey_updated",
        [&](void* /*arg*/) { seek_path_count++; });
    SyncPoint::GetInstance()->EnableProcessing();
    const Defer clear_callbacks([] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });

    const std::vector<std::pair<std::string, WideColumns>> expected{
        {"a", {{"b", base}, {"partial", op4}}},
        {"c", {{"", base}, {"partial", op2}}},
        {"e", {{"partial", op4}}},
        {"g", {{"b", base}}},
        {"i", {{"", base}}}};
    ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
    // Count only the results of the reverse scan below.
    merge_operator->num_existing_operand_results = 0;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    for (const auto& [key, columns] : expected) {
      SCOPED_TRACE("key=" + key);
      iter->SeekForPrev(key);
      ASSERT_OK(iter->status());
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(key, iter->key());
      ASSERT_EQ(columns, iter->columns());
    }
    ASSERT_GT(refused_pins.load(), 0);
    if (max_skip == 0) {
      ASSERT_GT(seek_path_count.load(), 0);
    } else {
      ASSERT_EQ(0, seek_path_count.load());
    }
    ASSERT_GT(merge_operator->num_existing_operand_results.load(), 0);
  }
}

// MemPurge (experimental_mempurge_threshold) runs the merges of a flush into
// a new immutable memtable instead of an SST file. The entity operands that
// its partial merge makes stay in that memtable, and reads through Get(),
// GetEntity(), MultiGet(), MultiGetEntity() and iteration combine them with
// base values in an SST file and with a newer plain operand. The reads give
// the same result before and after MemPurge. A full merge can also return
// such an entity operand as the result (ExistingOperand), here for key "e",
// which has no base value. GetMergeOperands() returns NotSupported when it
// reaches the entity operand in the memtable.
TEST_F(DBMergeEntityTest, ReadEntityOperandsFromMemPurge) {
  for (bool pick_operand : {false, true}) {
    SCOPED_TRACE("pick_operand=" + std::to_string(pick_operand));
    std::shared_ptr<PickEntityOperandMergeOperator> pick_operator;
    std::shared_ptr<MergeOperator> merge_operator;
    if (pick_operand) {
      pick_operator = std::make_shared<PickEntityOperandMergeOperator>();
      merge_operator = pick_operator;
    } else {
      merge_operator = std::make_shared<EntityPartialMergeOperator>(false);
    }
    Options options = GetMergeEntityOptions(merge_operator);
    // The memtable is full after 6 entries, so the 6 merges below fill it and
    // the next write switches to a new memtable, with the flush reason
    // kWriteBufferFull that MemPurge needs.
    options.memtable_factory.reset(test::NewSpecialSkipListFactory(6));
    // A threshold larger than the number of memtables to flush makes every
    // such flush try MemPurge (see FlushJob::MemPurgeDecider()).
    options.experimental_mempurge_threshold = 100.0;
    DestroyAndReopen(options);
    const WriteOptions wo;
    ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
    ASSERT_OK(db_->PutEntity(wo, cfh, "a", {{"b", "base"}}));
    ASSERT_OK(db_->Put(wo, "c", "cbase"));
    ASSERT_NO_FATAL_FAILURE(CompactAll());

    std::atomic<int> mempurge_count{0};
    std::atomic<int> sst_count{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::FlushJob:MemPurgeSuccessful",
        [&](void* /*arg*/) { mempurge_count++; });
    SyncPoint::GetInstance()->SetCallBack("DBImpl::FlushJob:SSTFileCreated",
                                          [&](void* /*arg*/) { sst_count++; });
    SyncPoint::GetInstance()->EnableProcessing();
    // The callbacks use the local counters, so remove them before the
    // counters go away, also when an assertion returns early.
    const Defer clear_callbacks([] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });

    ASSERT_OK(db_->Merge(wo, "a", "p1"));
    ASSERT_OK(db_->Merge(wo, "a", "p2"));
    ASSERT_OK(db_->Merge(wo, "c", "q1"));
    ASSERT_OK(db_->Merge(wo, "c", "q2"));
    ASSERT_OK(db_->Merge(wo, "e", "e1"));
    ASSERT_OK(db_->Merge(wo, "e", "e2"));
    // The plain operands are still in the active memtable.
    ASSERT_NO_FATAL_FAILURE(
        VerifyKeys(ReadOptions(), {{"a", {{"b", "base"}, {"partial", "p2"}}},
                                   {"c", {{"", "cbase"}, {"partial", "q2"}}},
                                   {"e", {{"partial", "e2"}}}}));
    if (pick_operand) {
      ASSERT_EQ(0, pick_operator->num_existing_operand_results.load());
    }
    ASSERT_OK(db_->Merge(wo, "a", "p3"));
    // MemPurge keeps its output as an immutable memtable, so wait for the
    // background job, not for the immutable memtables to go away.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(1, mempurge_count.load());
    ASSERT_EQ(0, sst_count.load());

    // The partial merge replaced the plain operands of each key with one
    // entity operand in the immutable memtable. "p3" is in the active
    // memtable.
    std::vector<KeyVersion> versions;
    ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(),
                                std::numeric_limits<size_t>::max(), &versions));
    std::map<std::string, std::vector<ValueType>> types_by_key;
    for (const auto& version : versions) {
      types_by_key[version.user_key].push_back(
          static_cast<ValueType>(version.type));
    }
    ASSERT_EQ((std::vector<ValueType>{kTypeMerge, kTypeMergeEntity,
                                      kTypeWideColumnEntity}),
              types_by_key["a"]);
    ASSERT_EQ((std::vector<ValueType>{kTypeMergeEntity, kTypeValue}),
              types_by_key["c"]);
    ASSERT_EQ((std::vector<ValueType>{kTypeMergeEntity}), types_by_key["e"]);
    ASSERT_EQ(0U, NumMergeOperandsInFiles());

    ASSERT_NO_FATAL_FAILURE(
        VerifyKeys(ReadOptions(), {{"a", {{"b", "base"}, {"partial", "p3"}}},
                                   {"c", {{"", "cbase"}, {"partial", "q2"}}},
                                   {"e", {{"partial", "e2"}}}}));
    if (pick_operand) {
      // The reads of "e" returned its entity operand as the result.
      ASSERT_GT(pick_operator->num_existing_operand_results.load(), 0);
    }

    // The first operand of "c" is the entity operand in the immutable
    // memtable.
    GetMergeOperandsOptions merge_operands_options;
    merge_operands_options.expected_max_number_of_operands = 4;
    std::vector<PinnableSlice> operands(4);
    int num_operands = 0;
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->GetMergeOperands(ReadOptions(), cfh, "c", operands.data(),
                                    &merge_operands_options, &num_operands)
                  .code());

    // A flush of the MemPurge output writes the entity operands to an SST
    // file, which gets the flag.
    FlushOptions flush_options;
    // Auto compactions are off, so do not wait for a write stall to clear.
    flush_options.allow_write_stall = true;
    ASSERT_OK(db_->Flush(flush_options));
    std::vector<std::vector<FileMetaData>> files_by_level;
    dbfull()->TEST_GetFilesMetaData(cfh, &files_by_level);
    ASSERT_EQ(1U, files_by_level[0].size());
    ASSERT_TRUE(files_by_level[0][0].has_entity_merge_operands);
  }
}

// A DB that holds entity merge operands is reopened with a merge operator
// that does not support entity operands. Reads of the key fail with
// NotSupported, and a compaction succeeds and keeps the operands. After a
// reopen with the merge operator that supports them, the reads work again.
TEST_F(DBMergeEntityTest, ReopenWithMergeOperatorWithoutEntitySupport) {
  Options options = GetMergeEntityOptions(
      std::make_shared<EntityPartialMergeOperator>(false));
  DestroyAndReopen(options);
  const WriteOptions wo;
  ColumnFamilyHandle* cfh = db_->DefaultColumnFamily();
  ASSERT_OK(db_->PutEntity(wo, cfh, "a", {{"b", "base"}}));
  ASSERT_NO_FATAL_FAILURE(CompactAll());
  ASSERT_OK(db_->Merge(wo, "a", "p1"));
  ASSERT_OK(db_->Merge(wo, "a", "p2"));
  // The partial merge of the flush stores one entity operand.
  ASSERT_OK(Flush());
  ASSERT_EQ(1U, NumMergeOperandsInFiles());

  Options plain_options = options;
  plain_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(plain_options);
  cfh = db_->DefaultColumnFamily();
  PinnableSlice value;
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->Get(ReadOptions(), cfh, "a", &value).code());
  PinnableWideColumns columns;
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->GetEntity(ReadOptions(), cfh, "a", &columns).code());
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(Status::Code::kNotSupported, iter->status().code());
  }
  ASSERT_NO_FATAL_FAILURE(CompactAll());
  ASSERT_EQ(1U, NumMergeOperandsInFiles());

  Reopen(options);
  ASSERT_NO_FATAL_FAILURE(
      VerifyKeys(ReadOptions(), {{"a", {{"b", "base"}, {"partial", "p2"}}}}));
}

// An SST file that holds entity merge operands records this in its table
// properties (num_entity_merge_operands) and in its MANIFEST entry
// (FileMetaData::has_entity_merge_operands), so that older releases fail to
// open the DB. The flag stays with the file when it is moved to another level,
// after a reopen (a new MANIFEST), after RepairDB() and after an import into a
// new column family. A compaction that merges the operands into values writes
// files without the flag. A file without entity merge operands has neither.
// Block-based, plain and full-mode external tables all count the operands.
TEST_F(DBMergeEntityTest, FileFlagForEntityMergeOperands) {
  enum class Table { kBlockBased, kPlain, kExternal };
  for (Table table : {Table::kBlockBased, Table::kPlain, Table::kExternal}) {
    if (table == Table::kExternal && encrypted_env_) {
      // The external test table does not support an encrypted environment.
      continue;
    }
    SCOPED_TRACE("table=" + std::to_string(static_cast<int>(table)));
    Options options = GetMergeEntityOptions(
        std::make_shared<EntityPartialMergeOperator>(false));
    if (table == Table::kPlain) {
      options.table_factory.reset(NewPlainTableFactory());
      options.prefix_extractor.reset(NewFixedPrefixTransform(1));
      options.allow_mmap_reads = true;
    } else if (table == Table::kExternal) {
      options.table_factory = NewExternalTableFactory(
          std::make_shared<SimpleFullExternalTableFactory>());
    }
    DestroyAndReopen(options);

    auto num_entity_merge_operands = [&]() {
      TablePropertiesCollection props;
      EXPECT_OK(db_->GetPropertiesOfAllTables(&props));
      uint64_t num = 0;
      for (const auto& file_props : props) {
        num += file_props.second->num_entity_merge_operands;
      }
      return num;
    };

    // A file without entity merge operands.
    ASSERT_OK(Put("z", "v"));
    ASSERT_OK(Flush());
    ASSERT_EQ(std::vector<bool>{false},
              EntityOperandFileFlags(db_->DefaultColumnFamily()));
    ASSERT_EQ(0U, num_entity_merge_operands());
    MoveFilesToLevel(2);

    // The partial merge of the flush stores one entity operand.
    ASSERT_OK(Merge("a", "p1"));
    ASSERT_OK(Merge("a", "p2"));
    ASSERT_OK(Flush());
    ASSERT_EQ((std::vector<bool>{true, false}),
              EntityOperandFileFlags(db_->DefaultColumnFamily()));
    ASSERT_EQ(1U, num_entity_merge_operands());
    // The count is also in the aggregated table properties and in the string
    // form of the table properties of that file.
    {
      std::map<std::string, std::string> aggregated;
      ASSERT_TRUE(db_->GetMapProperty(
          DB::Properties::kAggregatedTableProperties, &aggregated));
      ASSERT_EQ("1", aggregated["num_entity_merge_operands"]);
      TablePropertiesCollection props;
      ASSERT_OK(db_->GetPropertiesOfAllTables(&props));
      int num_with_count = 0;
      for (const auto& file_props : props) {
        if (file_props.second->ToString().find("# entity merge operands") !=
            std::string::npos) {
          ++num_with_count;
        }
      }
      ASSERT_EQ(1, num_with_count);
    }

    MoveFilesToLevel(1);
    ASSERT_EQ((std::vector<bool>{true, false}),
              EntityOperandFileFlags(db_->DefaultColumnFamily()));
    Reopen(options);
    ASSERT_EQ((std::vector<bool>{true, false}),
              EntityOperandFileFlags(db_->DefaultColumnFamily()));
    Close();
    ASSERT_OK(RepairDB(dbname_, options));
    Reopen(options);
    // RepairDB() puts every file in L0.
    std::vector<bool> flags =
        EntityOperandFileFlags(db_->DefaultColumnFamily());
    std::sort(flags.begin(), flags.end());
    ASSERT_EQ((std::vector<bool>{false, true}), flags);

    if (table != Table::kPlain) {
      const std::string export_dir = dbname_ + "/export";
      ASSERT_OK(DestroyDir(env_, export_dir));
      Checkpoint* checkpoint = nullptr;
      ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
      std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
      ExportImportFilesMetaData* metadata = nullptr;
      ASSERT_OK(checkpoint->ExportColumnFamily(db_->DefaultColumnFamily(),
                                               export_dir, &metadata));
      std::unique_ptr<ExportImportFilesMetaData> metadata_guard(metadata);
      ColumnFamilyHandle* import_cfh = nullptr;
      ASSERT_OK(db_->CreateColumnFamilyWithImport(options, "imported",
                                                  ImportColumnFamilyOptions(),
                                                  *metadata, &import_cfh));
      std::unique_ptr<ColumnFamilyHandle> import_cfh_guard(import_cfh);
      flags = EntityOperandFileFlags(import_cfh);
      std::sort(flags.begin(), flags.end());
      ASSERT_EQ((std::vector<bool>{false, true}), flags);
      ASSERT_OK(db_->DropColumnFamily(import_cfh));
    }

    // The flush at WAL recovery runs the partial merge too, and its file has
    // the flag.
    ASSERT_OK(Merge("r", "r1"));
    ASSERT_OK(Merge("r", "r2"));
    Reopen(options);
    flags = EntityOperandFileFlags(db_->DefaultColumnFamily());
    ASSERT_EQ(3U, flags.size());
    ASSERT_EQ(2, std::count(flags.begin(), flags.end(), true));
    ASSERT_EQ(2U, num_entity_merge_operands());

    // The full compaction is bottommost, so it runs the full merge of "a"
    // and "r" without a base value and writes the results, not operands.
    ASSERT_NO_FATAL_FAILURE(CompactAll());
    for (bool flag : EntityOperandFileFlags(db_->DefaultColumnFamily())) {
      ASSERT_FALSE(flag);
    }
    ASSERT_EQ(0U, num_entity_merge_operands());
    {
      std::map<std::string, std::string> aggregated;
      ASSERT_TRUE(db_->GetMapProperty(
          DB::Properties::kAggregatedTableProperties, &aggregated));
      ASSERT_EQ("0", aggregated["num_entity_merge_operands"]);
    }

    // A compaction that is not bottommost (the value of "a" is in a lower
    // level) runs the partial merge, and its output file has the flag.
    MoveFilesToLevel(2);
    ASSERT_OK(Merge("a", "p3"));
    ASSERT_OK(Flush());
    ASSERT_OK(Merge("a", "p4"));
    ASSERT_OK(Flush());
    std::vector<std::vector<FileMetaData>> files_by_level;
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(),
                                    &files_by_level);
    std::vector<std::string> inputs;
    for (const auto& file : files_by_level[0]) {
      inputs.push_back(MakeTableFileName(file.fd.GetNumber()));
    }
    ASSERT_EQ(2U, inputs.size());
    ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, 1));
    files_by_level.clear();
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(),
                                    &files_by_level);
    ASSERT_EQ(1U, files_by_level[1].size());
    ASSERT_TRUE(files_by_level[1][0].has_entity_merge_operands);
    ASSERT_EQ(1U, num_entity_merge_operands());
  }
}

// An external table plugin can choose not to store the RocksDB properties
// block. RocksDB then adds its own counts to the properties that the table
// builder returns, so a file with entity merge operands still gets the flag in
// the MANIFEST.
TEST_F(DBMergeEntityTest, FileFlagWithoutExternalPropertiesBlock) {
  if (encrypted_env_) {
    ROCKSDB_GTEST_SKIP("Test requires non-encrypted environment");
    return;
  }
  Options options = GetMergeEntityOptions(
      std::make_shared<EntityPartialMergeOperator>(false));
  options.table_factory = NewExternalTableFactory(
      std::make_shared<SimpleFullExternalTableFactory>());
  DestroyAndReopen(options);
  std::atomic<int> refused_blocks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "SimpleExternalTableBuilder::PutPropertiesBlock", [&](void* arg) {
        *static_cast<Status*>(arg) = Status::NotSupported();
        refused_blocks++;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Defer clear_callbacks([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
  ASSERT_OK(Put("a", "base"));
  ASSERT_OK(Flush());
  ASSERT_EQ(std::vector<bool>{false}, EntityOperandFileFlags(cfh));
  // The partial merge of the flush stores one entity operand.
  ASSERT_OK(Merge("a", "p1"));
  ASSERT_OK(Merge("a", "p2"));
  ASSERT_OK(Flush());
  // The newest file comes first.
  ASSERT_EQ((std::vector<bool>{true, false}), EntityOperandFileFlags(cfh));
  ASSERT_EQ(2, refused_blocks.load());
}

// Counts the calls of EntityAttemptFilter, by the kind of job that runs it.
struct EntityAttemptCounts {
  // Calls from flush and MemPurge, which both use
  // TableFileCreationReason::kFlush.
  std::atomic<int> calls_in_flush{0};
  std::atomic<int> calls_in_compaction{0};
  std::atomic<int> entity_changes_of_operands{0};
};

// A compaction filter that tries to make entity results: it changes merge
// operands that contain 'e' (to an entity with kFilterBeforeMerge, to a plain
// value with kMergeBeforeFilter, which does not allow an entity there) and
// changes keys that start with 'w' to an entity.
class EntityAttemptFilter : public CompactionFilter {
 public:
  EntityAttemptFilter(MergeOrder order, TableFileCreationReason reason,
                      EntityAttemptCounts* counts)
      : order_(order), reason_(reason), counts_(counts) {}
  const char* Name() const override { return "EntityAttemptFilter"; }
  MergeOrder GetMergeOrder() const override { return order_; }
  Decision FilterV3(
      int /*level*/, const Slice& key, ValueType value_type,
      const Slice* existing_value, const WideColumns* /*existing_columns*/,
      std::string* new_value,
      std::vector<std::pair<std::string, std::string>>* new_columns,
      std::string* /*skip_until*/) const override {
    if (reason_ == TableFileCreationReason::kFlush) {
      ++counts_->calls_in_flush;
    } else {
      ++counts_->calls_in_compaction;
    }
    if (value_type == ValueType::kMergeOperand) {
      if (existing_value != nullptr &&
          existing_value->ToString().find('e') != std::string::npos) {
        if (order_ == MergeOrder::kFilterBeforeMerge) {
          ++counts_->entity_changes_of_operands;
          return Decision::kChangeWideColumnEntity;
        }
        *new_value = "v";
        return Decision::kChangeValue;
      }
      return Decision::kKeep;
    }
    if (key.starts_with("w") && new_columns != nullptr) {
      new_columns->emplace_back("x", "1");
      return Decision::kChangeWideColumnEntity;
    }
    return Decision::kKeep;
  }

 private:
  const MergeOrder order_;
  const TableFileCreationReason reason_;
  EntityAttemptCounts* const counts_;
};

// Creates an EntityAttemptFilter for compaction and, with kFilterBeforeMerge,
// also for flush and MemPurge. Flush and MemPurge take a filter only from a
// factory, not from Options::compaction_filter, and only with
// kFilterBeforeMerge (a kMergeBeforeFilter factory must filter only
// compactions).
class EntityAttemptFilterFactory : public CompactionFilterFactory {
 public:
  EntityAttemptFilterFactory(CompactionFilter::MergeOrder order,
                             EntityAttemptCounts* counts)
      : order_(order), counts_(counts) {}
  const char* Name() const override { return "EntityAttemptFilterFactory"; }
  CompactionFilter::MergeOrder GetMergeOrder() const override { return order_; }
  bool ShouldFilterTableFileCreation(
      TableFileCreationReason reason) const override {
    return order_ == CompactionFilter::MergeOrder::kFilterBeforeMerge ||
           reason == TableFileCreationReason::kCompaction;
  }
  std::unique_ptr<CompactionFilter> CreateCompactionFilter(
      const CompactionFilter::Context& context) override {
    return std::make_unique<EntityAttemptFilter>(order_, context.reason,
                                                 counts_);
  }

 private:
  const CompactionFilter::MergeOrder order_;
  EntityAttemptCounts* const counts_;
};

// With the feature off (a merge operator that does not opt in through
// SupportsEntityOperands(), and no write API for entity operands), no flush,
// MemPurge or compaction stores an entity merge operand, also with a
// compaction filter that returns kChangeWideColumnEntity, in both merge
// orders, with and without a snapshot. Flush and MemPurge run the filter too
// with kFilterBeforeMerge, the only order that they run. No table counts entity
// merge operands, and no file has the MANIFEST flag, so older releases can open
// the DB.
TEST_F(DBMergeEntityTest, FeatureOffStoresNoEntityOperands) {
  for (auto order : {CompactionFilter::MergeOrder::kFilterBeforeMerge,
                     CompactionFilter::MergeOrder::kMergeBeforeFilter}) {
    for (bool mempurge : {false, true}) {
      SCOPED_TRACE("order=" + std::to_string(static_cast<int>(order)) +
                   " mempurge=" + std::to_string(mempurge));
      EntityAttemptCounts counts;
      Options options = CurrentOptions();
      options.create_if_missing = true;
      options.disable_auto_compactions = true;
      options.merge_operator = MergeOperators::CreateStringAppendOperator();
      ASSERT_FALSE(options.merge_operator->SupportsEntityOperands());
      options.compaction_filter_factory =
          std::make_shared<EntityAttemptFilterFactory>(order, &counts);
      // The memtable is full after 4 entries, so the writes below switch
      // memtables, with the flush reason that MemPurge needs. MemPurge
      // succeeds only while its output memtable is not full (fewer than 4
      // entries), and the merges below keep its output that small.
      options.memtable_factory.reset(test::NewSpecialSkipListFactory(4));
      if (mempurge) {
        options.experimental_mempurge_threshold = 100.0;
      }
      DestroyAndReopen(options);
      // Releases the snapshot and closes the DB also after a failed assert,
      // before `counts`, which the filter factory points to, goes away.
      const Snapshot* snapshot = nullptr;
      const Defer close_db([&] {
        if (snapshot != nullptr) {
          db_->ReleaseSnapshot(snapshot);
        }
        Close();
      });
      std::atomic<int> mempurge_count{0};
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::FlushJob:MemPurgeSuccessful",
          [&](void* /*arg*/) { mempurge_count++; });
      SyncPoint::GetInstance()->EnableProcessing();
      const Defer clear_callbacks([] {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
      });

      auto check_no_entity_operand = [&](const char* where) {
        SCOPED_TRACE(where);
        std::vector<KeyVersion> versions;
        ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(),
                                    std::numeric_limits<size_t>::max(),
                                    &versions));
        for (const auto& version : versions) {
          ASSERT_NE(static_cast<int>(kTypeMergeEntity), version.type);
        }
        TablePropertiesCollection props;
        ASSERT_OK(db_->GetPropertiesOfAllTables(&props));
        for (const auto& file_props : props) {
          ASSERT_EQ(0U, file_props.second->num_entity_merge_operands);
        }
        std::vector<std::vector<FileMetaData>> files_by_level;
        dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(),
                                        &files_by_level);
        for (const auto& level : files_by_level) {
          for (const auto& file : level) {
            ASSERT_FALSE(file.has_entity_merge_operands);
          }
        }
      };

      const WriteOptions wo;
      ASSERT_OK(db_->Put(wo, "w", "base"));
      ASSERT_OK(db_->Merge(wo, "a", "a1"));
      snapshot = db_->GetSnapshot();
      ASSERT_OK(db_->Merge(wo, "a", "a2"));
      ASSERT_OK(db_->Merge(wo, "a", "e3"));
      ASSERT_OK(db_->Merge(wo, "b", "b1"));
      ASSERT_OK(db_->Merge(wo, "b", "e2"));
      ASSERT_OK(db_->Merge(wo, "w", "w1"));
      ASSERT_OK(db_->Merge(wo, "w", "e1"));
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
      if (mempurge) {
        ASSERT_GE(mempurge_count.load(), 1);
        // MemPurge wrote no SST file, so the filter calls below come from
        // MemPurge.
        ASSERT_EQ(0, NumTableFilesAtLevel(0));
      } else {
        // An automatic flush wrote an L0 file, so the checks below test a real
        // flush.
        ASSERT_GE(NumTableFilesAtLevel(0), 1);
      }
      ASSERT_EQ(0, counts.calls_in_compaction.load());
      if (order == CompactionFilter::MergeOrder::kFilterBeforeMerge) {
        ASSERT_GT(counts.calls_in_flush.load(), 0);
        ASSERT_GT(counts.entity_changes_of_operands.load(), 0);
      } else {
        ASSERT_EQ(0, counts.calls_in_flush.load());
      }
      ASSERT_NO_FATAL_FAILURE(check_no_entity_operand("flush or MemPurge"));
      FlushOptions flush_options;
      // Auto compactions are off, so do not wait for a write stall to clear.
      flush_options.allow_write_stall = true;
      ASSERT_OK(db_->Flush(flush_options));
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
      ASSERT_NO_FATAL_FAILURE(check_no_entity_operand("flush"));
      if (order == CompactionFilter::MergeOrder::kMergeBeforeFilter) {
        ASSERT_EQ(0, counts.calls_in_flush.load());
      }
      CompactRangeOptions cro;
      cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
      ASSERT_NO_FATAL_FAILURE(
          check_no_entity_operand("compaction with a snapshot"));
      db_->ReleaseSnapshot(snapshot);
      snapshot = nullptr;
      ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
      ASSERT_NO_FATAL_FAILURE(check_no_entity_operand("full compaction"));
      ASSERT_GT(counts.calls_in_compaction.load(), 0);
    }
  }
}

// A compaction filter can change an entity merge operand to an entity whose
// serialized size is 4 GB or more. When no merge combines the new operand with
// other entries, the merge step of the compaction fails with Corruption
// before the operand reaches the table builder. This test needs more than
// 8 GB of memory.
TEST_F(DBMergeEntityTest, FilterResultOfEntityOperandOver4GBRejected) {
  if (!test::HasBigMem()) {
    ROCKSDB_GTEST_BYPASS("insufficient memory for reliable continuous testing");
    return;
  }
  // Changes each entity merge operand to two columns of 2 GB each. Each value
  // fits in 32 bits, but the serialized entity does not.
  class InflatingFilter : public CompactionFilter {
   public:
    Decision FilterV4(
        int /*level*/, const Slice& /*key*/, ValueType value_type,
        const Slice* /*existing_value*/,
        const WideColumns* /*existing_columns*/, std::string* /*new_value*/,
        std::vector<std::pair<std::string, std::string>>* new_columns,
        std::string* /*skip_until*/,
        WideColumnBlobResolver* /*blob_resolver*/) const override {
      if (value_type != ValueType::kMergeOperandEntity) {
        return Decision::kKeep;
      }
      new_columns->emplace_back("c1", std::string(size_t{1} << 31, 'x'));
      new_columns->emplace_back("c2", std::string(size_t{1} << 31, 'y'));
      return Decision::kChangeWideColumnEntity;
    }
    const char* Name() const override { return "InflatingFilter"; }
  };
  InflatingFilter filter;
  Options options = GetMergeEntityOptions(
      std::make_shared<EntityPartialMergeOperator>(false));
  options.compaction_filter = &filter;
  DestroyAndReopen(options);
  // The base value in the last level makes the compaction of L0 into L1 below
  // not bottommost, so the single entity operand is not merged.
  ASSERT_OK(Put("a", "base"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);
  ASSERT_OK(Merge("a", "p1"));
  ASSERT_OK(Merge("a", "p2"));
  ASSERT_OK(Flush());
  ASSERT_EQ(1U, NumMergeOperandsInFiles());

  const Status s = dbfull()->TEST_CompactRange(0, nullptr, nullptr);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  // The block-based table builder would also reject the value, with its own
  // message; other table formats may not check it.
  ASSERT_NE(
      std::string::npos,
      s.ToString().find("CompactionFilter result value size exceeds 4GB limit"))
      << s.ToString();
}

// Entity operands, plain operands and base values of each kind give the same
// result from every read API, in the memtable, after WAL recovery, across
// SST files and after a full compaction. max_sequential_skip_in_iterations=1
// makes reverse iteration use the reseek path.
TEST_F(DBMergeEntityTest, ReadPaths) {
  const std::vector<std::pair<std::string, WideColumns>> expected{
      {"a", {{"", "p"}, {"c1", "x"}, {"c2", "y"}}},
      {"b", {{"c", "z"}}},
      {"c", {{"", "p2"}}},
      {"d", {{"", "d0"}, {"c1", "new"}}},
      {"e", {{"c", "e2"}}},
  };
  for (uint64_t max_skip : {uint64_t{8}, uint64_t{1}}) {
    for (Stage stage : {Stage::kMemtable, Stage::kWalRecovery,
                        Stage::kFlushEach, Stage::kCompacted}) {
      SCOPED_TRACE("stage=" + StageName(stage) +
                   " max_skip=" + std::to_string(max_skip));
      Options options = GetMergeEntityOptions(
          std::make_shared<test::ColumnUpsertMergeOperator>());
      options.max_sequential_skip_in_iterations = max_skip;
      DestroyAndReopen(options);
      const WriteOptions wo;
      ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
      // a: plain base value, then entity and plain operands.
      Write(stage, [&] { return db_->Put(wo, "a", "v0"); });
      Write(stage, [&] { return db_->MergeEntity(wo, "a", {{"c1", "x"}}); });
      Write(stage, [&] { return db_->Merge(wo, "a", "p"); });
      Write(stage, [&] { return db_->MergeEntity(wo, "a", {{"c2", "y"}}); });
      // b: an entity operand with no base value.
      Write(stage, [&] { return db_->MergeEntity(wo, "b", {{"c", "z"}}); });
      // c: plain operands only. The operator is still called through
      // FullMergeV4() and gives a plain value.
      Write(stage, [&] { return db_->Merge(wo, "c", "p1"); });
      Write(stage, [&] { return db_->Merge(wo, "c", "p2"); });
      // d: an entity base value.
      Write(stage, [&] {
        return db_->PutEntity(wo, cfh, "d", {{"", "d0"}, {"c1", "old"}});
      });
      Write(stage, [&] { return db_->MergeEntity(wo, "d", {{"c1", "new"}}); });
      // e: a deletion between two entity operands.
      Write(stage, [&] { return db_->MergeEntity(wo, "e", {{"c", "e1"}}); });
      Write(stage, [&] { return db_->Delete(wo, "e"); });
      Write(stage, [&] { return db_->MergeEntity(wo, "e", {{"c", "e2"}}); });
      if (stage == Stage::kFlushEach) {
        // Both forms of merge operand are counted.
        ASSERT_EQ(9U, NumMergeOperandsInFiles());
      }
      FinishStage(stage, options);
      ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
      if (stage == Stage::kCompacted) {
        ASSERT_EQ(0U, NumMergeOperandsInFiles());
      }
    }
  }
}

// FullMergeV4() can return one of its operands (ExistingOperand). An entity
// operand gives an entity result, and a plain operand gives a plain result,
// for every read API.
TEST_F(DBMergeEntityTest, ExistingOperandResult) {
  for (int index : {-1, 0}) {
    for (Stage stage :
         {Stage::kMemtable, Stage::kFlushEach, Stage::kCompacted}) {
      SCOPED_TRACE("stage=" + StageName(stage) +
                   " index=" + std::to_string(index));
      Options options = GetMergeEntityOptions(
          std::make_shared<test::PickOperandMergeOperator>(index));
      DestroyAndReopen(options);
      const WriteOptions wo;
      Write(stage, [&] { return db_->Put(wo, "a", "v0"); });
      Write(stage, [&] { return db_->Merge(wo, "a", "p"); });
      Write(stage,
            [&] { return db_->MergeEntity(wo, "a", {{"", "d"}, {"c", "x"}}); });
      FinishStage(stage, options);
      const WideColumns expected = index == -1
                                       ? WideColumns{{"", "d"}, {"c", "x"}}
                                       : WideColumns{{"", "p"}};
      ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), {{"a", expected}}));
    }
  }
}

// A range deletion hides the entity operands that it covers, both in the
// memtable and in an SST file that holds the operands and the range deletion.
// A snapshot taken before the range deletion keeps the covered operand in the
// SST file.
TEST_F(DBMergeEntityTest, RangeDeletionCoversEntityOperands) {
  for (Stage stage : {Stage::kMemtable, Stage::kFlushEach, Stage::kCompacted}) {
    SCOPED_TRACE("stage=" + StageName(stage));
    Options options = GetMergeEntityOptions(
        std::make_shared<test::ColumnUpsertMergeOperator>());
    DestroyAndReopen(options);
    const WriteOptions wo;
    ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
    ASSERT_OK(db_->Put(wo, "b", "b0"));
    ASSERT_OK(db_->MergeEntity(wo, "a", {{"c1", "old"}}));
    ManagedSnapshot snapshot(db_.get());
    ASSERT_OK(db_->DeleteRange(wo, cfh, "a", "b"));
    ASSERT_OK(db_->MergeEntity(wo, "a", {{"c2", "new"}}));
    if (stage != Stage::kMemtable) {
      // One file holds the covered operand, the range deletion and the newer
      // operand.
      ASSERT_OK(Flush());
    }
    FinishStage(stage, options);
    ASSERT_NO_FATAL_FAILURE(VerifyKeys(
        ReadOptions(), {{"a", {{"c2", "new"}}}, {"b", {{"", "b0"}}}}));
    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshot.snapshot();
    ASSERT_NO_FATAL_FAILURE(VerifyKeys(
        snapshot_read, {{"a", {{"c1", "old"}}}, {"b", {{"", "b0"}}}}));
  }
}

// A snapshot reads only the entity operands written before it, also after a
// flush and a compaction that must keep the older operand for the snapshot.
TEST_F(DBMergeEntityTest, Snapshot) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  const WriteOptions wo;
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c", "1"}, {"d", "1"}}));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c", "2"}}));
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot.snapshot();
  for (int round = 0; round < 3; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    if (round == 1) {
      ASSERT_OK(Flush());
    } else if (round == 2) {
      ASSERT_NO_FATAL_FAILURE(CompactAll());
    }
    ASSERT_NO_FATAL_FAILURE(
        VerifyKeys(snapshot_read, {{"a", {{"c", "1"}, {"d", "1"}}}}));
    ASSERT_NO_FATAL_FAILURE(
        VerifyKeys(ReadOptions(), {{"a", {{"c", "2"}, {"d", "1"}}}}));
  }
}

// A column family reopened with a merge operator that does not support
// entity operands: WAL recovery keeps the entity operands, reads of the key
// fail with NotSupported, new entity operands are rejected before the WAL
// write, and flush and compaction keep the operands. Reopening with a merge
// operator that supports them reads the right result.
TEST_F(DBMergeEntityTest, UnsupportedMergeOperator) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  const WriteOptions wo;
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c", "x"}}));
  ASSERT_OK(db_->Merge(wo, "a", "p"));
  ASSERT_OK(db_->Put(wo, "b", "v"));

  Options unsupported_options = options;
  unsupported_options.merge_operator =
      MergeOperators::CreateStringAppendOperator();
  Reopen(unsupported_options);
  ColumnFamilyHandle* cfh = db_->DefaultColumnFamily();

  for (bool flushed : {false, true}) {
    SCOPED_TRACE("flushed=" + std::to_string(flushed));
    if (flushed) {
      ASSERT_OK(Flush());
    }
    PinnableSlice value;
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->Get(ReadOptions(), cfh, "a", &value).code());
    PinnableWideColumns columns;
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->GetEntity(ReadOptions(), cfh, "a", &columns).code());
    const Slice keys[] = {"a", "b"};
    PinnableSlice values[2];
    Status statuses[2];
    db_->MultiGet(ReadOptions(), cfh, 2, keys, values, statuses);
    ASSERT_EQ(Status::Code::kNotSupported, statuses[0].code());
    ASSERT_OK(statuses[1]);
    ASSERT_EQ("v", values[1]);
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(Status::Code::kNotSupported, iter->status().code());
    // The reverse scan fails the same way. The test checks the returned keys
    // and the NotSupported status. DBIter must not read the merge result type
    // after a failed merge, but only an MSAN build would detect such an
    // uninitialized read.
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("b", iter->key());
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(Status::Code::kNotSupported, iter->status().code());
    iter->SeekForPrev("a");
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(Status::Code::kNotSupported, iter->status().code());
    ASSERT_EQ("v", Get("b"));
  }

  ASSERT_EQ(Status::Code::kNotSupported,
            db_->MergeEntity(wo, "a", {{"c", "y"}}).code());
  // The rejected write left the DB writable.
  ASSERT_OK(db_->Put(wo, "b", "v2"));
  ASSERT_NO_FATAL_FAILURE(CompactAll());

  Reopen(options);
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(
      ReadOptions(), {{"a", {{"", "p"}, {"c", "x"}}}, {"b", {{"", "v2"}}}}));

  // Without a merge operator, DB::MergeEntity() fails before the write.
  Options no_operator_options = options;
  no_operator_options.merge_operator = nullptr;
  ASSERT_NO_FATAL_FAILURE(CompactAll());
  Reopen(no_operator_options);
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->MergeEntity(wo, "c", {{"c", "z"}}).code());
  ASSERT_OK(db_->Put(wo, "c", "v"));
}

// ShouldMerge() gets the operands as raw bytes, so a lookup does not call it
// once it has collected an entity operand. Here ShouldMerge() always returns
// true, and the newest operand is an entity, so the lookup still reads down
// to the base value. AllEntriesFor() also shows the entity operand.
TEST_F(DBMergeEntityTest, ShouldMergeSkippedAfterEntityOperand) {
  class AlwaysShouldMergeOperator : public test::ColumnUpsertMergeOperator {
   public:
    bool ShouldMerge(const std::vector<Slice>& /* operands */) const override {
      return true;
    }
  };
  for (Stage stage : {Stage::kMemtable, Stage::kFlushEach}) {
    SCOPED_TRACE("stage=" + StageName(stage));
    Options options =
        GetMergeEntityOptions(std::make_shared<AlwaysShouldMergeOperator>());
    DestroyAndReopen(options);
    const WriteOptions wo;
    Write(stage, [&] { return db_->Put(wo, "a", "base"); });
    Write(stage, [&] { return db_->MergeEntity(wo, "a", {{"c", "x"}}); });
    ASSERT_NO_FATAL_FAILURE(
        VerifyKeys(ReadOptions(), {{"a", {{"", "base"}, {"c", "x"}}}}));
    if (stage == Stage::kMemtable) {
      ASSERT_EQ("[ MERGE_ENTITY(c:x), base ]", AllEntriesFor("a"));
    }
  }
}

// As above, but the older operand is plain. A lookup that has collected an
// entity operand does not call ShouldMerge() for an older plain operand either,
// so it reads down to the base value. Covers the memtable and SST files.
TEST_F(DBMergeEntityTest, ShouldMergeSkippedForOlderPlainOperand) {
  for (int num_flushed_operands = 0; num_flushed_operands <= 2;
       ++num_flushed_operands) {
    SCOPED_TRACE("num_flushed_operands=" +
                 std::to_string(num_flushed_operands));
    const Options options = GetMergeEntityOptions(
        std::make_shared<EntityPartialMergeOperator>(/*should_merge=*/true));
    DestroyAndReopen(options);
    const WriteOptions wo;
    ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
    ASSERT_OK(db_->PutEntity(wo, cfh, "a", {{"b", "base"}}));
    ASSERT_OK(Flush());
    ASSERT_OK(db_->Merge(wo, "a", "p1"));
    if (num_flushed_operands >= 1) {
      ASSERT_OK(Flush());
    }
    ASSERT_OK(db_->MergeEntity(wo, "a", {{"e", "entity"}}));
    if (num_flushed_operands == 2) {
      ASSERT_OK(Flush());
    }
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), cfh, "a", &result));
    ASSERT_EQ((WideColumns{{"b", "base"}, {"e", "entity"}, {"partial", "p1"}}),
              result.columns());
  }
}

// DB::Write() checks a batch with entity merge operands before the WAL write.
// If a column family that gets one has no merge operator, a merge operator
// without entity operand support, or user-defined timestamps, the write fails
// with NotSupported. Nothing of the batch is written, not even to the WAL, and
// the DB stays writable.
TEST_F(DBMergeEntityTest, WriteCheckedBeforeWal) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  std::vector<std::string> cf_names;
  std::vector<Options> cf_options;
  OpenWithUnsupportedColumnFamilies(options, &cf_names, &cf_options);

  for (int cf = 1; cf <= 3; ++cf) {
    SCOPED_TRACE("cf=" + cf_names[cf]);
    WriteBatch batch = MakeEntityBatch(cf, "x");
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->Write(WriteOptions(), &batch).code());
    ASSERT_EQ("NOT_FOUND", Get(0, "x"));
    // The failed write did not stop the DB with a background error.
    ASSERT_OK(db_->Put(WriteOptions(), handles_[0], "y" + cf_names[cf], "v"));
  }

  // No WAL record of the failed writes is replayed.
  ReopenWithColumnFamilies(cf_names, cf_options);
  ASSERT_EQ("NOT_FOUND", Get(0, "x"));
  WriteBatch batch;
  ASSERT_OK(batch.Put(handles_[0], "x", "v"));
  ASSERT_OK(batch.MergeEntity(handles_[0], "k", {{"c", "x"}}));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_EQ("v", Get(0, "x"));
  PinnableWideColumns columns;
  ASSERT_OK(db_->GetEntity(ReadOptions(), handles_[0], "k", &columns));
  ASSERT_EQ((WideColumns{{"c", "x"}}), columns.columns());
}

// A valid batch with entity merge operands can fail before the write group
// leader runs the check, here because of a background error. The write
// returns that error and writes nothing. In builds with
// ASSERT_STATUS_CHECKED, the check result that no one read does not abort.
TEST_F(DBMergeEntityTest, WriteFailsBeforeCheck) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  dbfull()->TEST_SetBGError(IOStatus::IOError("injected"),
                            BackgroundErrorReason::kFlush);
  WriteBatch batch;
  ASSERT_OK(batch.Put("y", "v"));
  ASSERT_OK(batch.MergeEntity(db_->DefaultColumnFamily(), "x", {{"c", "1"}}));
  ASSERT_TRUE(db_->Write(WriteOptions(), &batch).IsIOError());
  ASSERT_TRUE(db_->MergeEntity(WriteOptions(), "x", {{"c", "1"}}).IsIOError());

  Reopen(options);
  ASSERT_EQ("NOT_FOUND", Get("x"));
  ASSERT_EQ("NOT_FOUND", Get("y"));
  ASSERT_OK(db_->MergeEntity(WriteOptions(), "x", {{"c", "1"}}));
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), {{"x", {{"c", "1"}}}}));
}

// A batch that is rebuilt from its bytes and starts with a no-op record gets
// the check too. A WriteCommitted transaction writes such a batch, and an
// application can read it with GetUpdatesSince() and write it to another DB.
TEST_F(DBMergeEntityTest, WriteCheckedForBatchThatStartsWithNoop) {
  const Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  std::vector<std::string> cf_names;
  std::vector<Options> cf_options;
  OpenWithUnsupportedColumnFamilies(options, &cf_names, &cf_options);

  WriteBatch supported;
  ASSERT_OK(WriteBatchInternal::InsertNoop(&supported));
  ASSERT_OK(supported.Put(handles_[0], "a", "v"));
  ASSERT_OK(supported.MergeEntity(handles_[0], "k", {{"c", "x"}}));
  WriteBatch rebuilt_supported(supported.Data());
  ASSERT_OK(db_->Write(WriteOptions(), &rebuilt_supported));
  ASSERT_EQ("v", Get(0, "a"));

  WriteBatch unsupported;
  ASSERT_OK(WriteBatchInternal::InsertNoop(&unsupported));
  ASSERT_OK(unsupported.Put(handles_[0], "b", "v"));
  ASSERT_OK(
      unsupported.MergeEntity(handles_[1] /* append */, "k", {{"c", "x"}}));
  WriteBatch rebuilt_unsupported(unsupported.Data());
  ASSERT_EQ(Status::Code::kNotSupported,
            db_->Write(WriteOptions(), &rebuilt_unsupported).code());
  ASSERT_EQ("NOT_FOUND", Get(0, "b"));
  ASSERT_OK(db_->Put(WriteOptions(), handles_[0], "after", "v"));
}

// A batch with an entity merge operand that cannot be read (here, a record
// with an unknown tag after the operand) fails with Corruption before the
// write joins the write thread, and writes nothing.
TEST_F(DBMergeEntityTest, CorruptBatchFailsBeforeWrite) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  WriteBatch valid;
  ASSERT_OK(valid.Put("y", "v"));
  ASSERT_OK(valid.MergeEntity(db_->DefaultColumnFamily(), "x", {{"c", "1"}}));
  // Append one byte that is not a valid record tag, and count it as a record.
  std::string rep = valid.Data();
  rep.push_back(static_cast<char>(0x7F));
  WriteBatch corrupt(rep);
  WriteBatchInternal::SetCount(&corrupt, valid.Count() + 1);
  ASSERT_TRUE(WriteBatchInternal::HasMergeEntity(corrupt));
  ASSERT_TRUE(db_->Write(WriteOptions(), &corrupt).IsCorruption());

  ASSERT_EQ("NOT_FOUND", Get("x"));
  ASSERT_EQ("NOT_FOUND", Get("y"));
  ASSERT_OK(db_->Put(WriteOptions(), "y", "v"));
  Reopen(options);
  ASSERT_EQ("NOT_FOUND", Get("x"));
  ASSERT_EQ("v", Get("y"));
}

// A write with a callback of its caller and entity merge operands runs both the
// check of the merge operator and that callback. If the check fails, the
// callback is not called. If the callback fails, the write returns its error.
// Nothing is written in either case.
TEST_F(DBMergeEntityTest, WriteCheckedBeforeWalWithCallerCallback) {
  class CountingCallback : public WriteCallback {
   public:
    explicit CountingCallback(bool fail) : fail_(fail) {}
    Status Callback(DB* /* db */) override {
      ++num_calls;
      return fail_ ? Status::Busy() : Status::OK();
    }
    bool AllowWriteBatching() override { return false; }

    int num_calls = 0;

   private:
    const bool fail_;
  };

  const Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  std::vector<std::string> cf_names;
  std::vector<Options> cf_options;
  OpenWithUnsupportedColumnFamilies(options, &cf_names, &cf_options);

  WriteBatch unsupported = MakeEntityBatch(1 /* append */, "a");
  CountingCallback not_called(/*fail=*/false);
  ASSERT_EQ(Status::Code::kNotSupported,
            dbfull()
                ->WriteWithCallback(WriteOptions(), &unsupported, &not_called)
                .code());
  ASSERT_EQ(0, not_called.num_calls);
  ASSERT_EQ("NOT_FOUND", Get(0, "a"));

  WriteBatch busy = MakeEntityBatch(0 /* default */, "b");
  CountingCallback failing(/*fail=*/true);
  ASSERT_TRUE(
      dbfull()->WriteWithCallback(WriteOptions(), &busy, &failing).IsBusy());
  ASSERT_EQ(1, failing.num_calls);
  ASSERT_EQ("NOT_FOUND", Get(0, "b"));

  WriteBatch good = MakeEntityBatch(0 /* default */, "c");
  CountingCallback passing(/*fail=*/false);
  ASSERT_OK(dbfull()->WriteWithCallback(WriteOptions(), &good, &passing));
  ASSERT_EQ(1, passing.num_calls);
  ASSERT_EQ("v", Get(0, "c"));
}

// The check runs for each writer of a write group: a writer whose batch
// fails it writes nothing, and the other writer of the same group still
// writes. Covers the default write path, pipelined writes and
// unordered_write.
TEST_F(DBMergeEntityTest, WriteCheckedBeforeWalInWriteGroup) {
  enum class Mode { kGrouped, kPipelined, kUnordered };
  for (Mode mode : {Mode::kGrouped, Mode::kPipelined, Mode::kUnordered}) {
    for (bool leader_fails : {false, true}) {
      SCOPED_TRACE("mode=" + std::to_string(static_cast<int>(mode)) +
                   " leader_fails=" + std::to_string(leader_fails));
      Options options = GetMergeEntityOptions(
          std::make_shared<test::ColumnUpsertMergeOperator>());
      options.enable_pipelined_write = mode == Mode::kPipelined;
      options.unordered_write = mode == Mode::kUnordered;
      options.statistics = CreateDBStatistics();
      std::vector<std::string> cf_names;
      std::vector<Options> cf_options;
      OpenWithUnsupportedColumnFamilies(options, &cf_names, &cf_options);

      WriteBatch bad_batch = MakeEntityBatch(1 /* append */, "bad");
      WriteBatch good_batch;
      ASSERT_OK(good_batch.Put(handles_[0], "good", "v"));
      ASSERT_OK(good_batch.MergeEntity(handles_[0], "k", {{"c", "x"}}));
      WriteBatch* const leader_batch = leader_fails ? &bad_batch : &good_batch;
      WriteBatch* const follower_batch =
          leader_fails ? &good_batch : &bad_batch;

      Status leader_status;
      Status follower_status;
      test::RunInOneWriteGroup(
          [&] { return db_->Write(WriteOptions(), leader_batch); },
          [&] { return db_->Write(WriteOptions(), follower_batch); },
          &leader_status, &follower_status);
      ASSERT_EQ(Status::Code::kNotSupported,
                (leader_fails ? leader_status : follower_status).code());
      ASSERT_OK(leader_fails ? follower_status : leader_status);
      ASSERT_EQ(1U, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));

      ASSERT_EQ("NOT_FOUND", Get(0, "bad"));
      ASSERT_EQ("v", Get(0, "good"));
      ASSERT_OK(db_->Put(WriteOptions(), handles_[0], "after", "v"));
      ReopenWithColumnFamilies(cf_names, cf_options);
      ASSERT_EQ("NOT_FOUND", Get(0, "bad"));
      ASSERT_EQ("v", Get(0, "good"));
      PinnableWideColumns columns;
      ASSERT_OK(db_->GetEntity(ReadOptions(), handles_[0], "k", &columns));
      ASSERT_EQ((WideColumns{{"c", "x"}}), columns.columns());
    }
  }
}

// RepairDB() replays the WAL without the merge operator check, so entity
// merge operands reach the repaired SST files even when the repair options
// have a merge operator without entity operand support.
TEST_F(DBMergeEntityTest, RepairKeepsEntityOperands) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  ASSERT_OK(db_->Put(WriteOptions(), "a", "v0"));
  ASSERT_OK(db_->MergeEntity(WriteOptions(), "a", {{"c", "x"}}));
  Close();

  Options repair_options = options;
  repair_options.merge_operator = MergeOperators::CreateStringAppendOperator();
  ASSERT_OK(RepairDB(dbname_, repair_options));
  Reopen(options);
  ASSERT_NO_FATAL_FAILURE(
      VerifyKeys(ReadOptions(), {{"a", {{"", "v0"}, {"c", "x"}}}}));
  // The repair wrote the WAL into an SST file that keeps the entity operand,
  // and that file has the MANIFEST flag.
  std::vector<std::vector<FileMetaData>> files_by_level;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files_by_level);
  ASSERT_EQ(1U, files_by_level[0].size());
  ASSERT_TRUE(files_by_level[0][0].has_entity_merge_operands);
}

// GetMergeOperands() returns NotSupported when it meets an entity operand,
// in the memtable and in SST files, and still works for plain operands. Key
// "a" has no base value, so the flush keeps an entity operand (the partial
// merge result).
TEST_F(DBMergeEntityTest, GetMergeOperandsNotSupported) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  const WriteOptions wo;
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c", "x"}}));
  ASSERT_OK(db_->Merge(wo, "a", "p"));
  ASSERT_OK(db_->Merge(wo, "b", "p1"));
  ASSERT_OK(db_->Merge(wo, "b", "p2"));
  for (bool flushed : {false, true}) {
    SCOPED_TRACE("flushed=" + std::to_string(flushed));
    if (flushed) {
      ASSERT_OK(Flush());
    }
    GetMergeOperandsOptions merge_operands_options;
    merge_operands_options.expected_max_number_of_operands = 4;
    std::vector<PinnableSlice> operands(4);
    int num_operands = 0;
    ASSERT_EQ(Status::Code::kNotSupported,
              db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    "a", operands.data(),
                                    &merge_operands_options, &num_operands)
                  .code());
    ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                    "b", operands.data(),
                                    &merge_operands_options, &num_operands));
    // The flush partially merges the plain operands into the newest one.
    if (flushed) {
      ASSERT_EQ(1, num_operands);
      ASSERT_EQ("p2", operands[0]);
    } else {
      ASSERT_EQ(2, num_operands);
      ASSERT_EQ("p1", operands[0]);
      ASSERT_EQ("p2", operands[1]);
    }
  }
}

// With max_successive_merges, a write of an entity operand can merge the key
// in the write path and store the result as an entity. With per-key
// protection, the stored result must pass its checksum.
TEST_F(DBMergeEntityTest, MaxSuccessiveMerges) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  options.max_successive_merges = 2;
  options.memtable_protection_bytes_per_key = 8;
  DestroyAndReopen(options);
  WriteOptions wo;
  wo.protection_bytes_per_key = 8;
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c1", "1"}}));
  ASSERT_OK(db_->Merge(wo, "a", "p"));
  // Two operands are in the memtable, so this write merges the key.
  ASSERT_OK(db_->MergeEntity(wo, "a", {{"c2", "2"}}));

  std::vector<KeyVersion> versions;
  ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(),
                              std::numeric_limits<size_t>::max(), &versions));
  ASSERT_EQ(3U, versions.size());
  // The newest entry is the merge result.
  ASSERT_EQ(kTypeWideColumnEntity, versions[0].type);
  ASSERT_EQ(kTypeMerge, versions[1].type);
  ASSERT_EQ(kTypeMergeEntity, versions[2].type);
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(
      ReadOptions(), {{"a", {{"", "p"}, {"c1", "1"}, {"c2", "2"}}}}));
}

// A prepared but uncommitted two-phase-commit batch is rebuilt from the WAL
// on recovery. Its entity operands stay entity operands.
TEST_F(DBMergeEntityTest, RecoveredPreparedBatchKeepsEntityOperands) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  options.allow_2pc = true;
  DestroyAndReopen(options);

  // A prepared batch starts with a Noop that MarkEndPrepare() turns into the
  // begin-prepare marker.
  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::InsertNoop(&batch));
  ASSERT_OK(batch.MergeEntity(db_->DefaultColumnFamily(), "a", {{"c", "x"}}));
  ASSERT_OK(batch.Merge("a", "p"));
  ASSERT_OK(WriteBatchInternal::MarkEndPrepare(&batch, "xid"));
  // A normal write applies the batch to the memtable and writes it to the WAL
  // with the prepare markers. On recovery the markers make the batch a
  // prepared transaction that is not committed.
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  Reopen(options);

  DBImpl::RecoveredTransaction* recovered =
      dbfull()->GetRecoveredTransaction("xid");
  ASSERT_NE(nullptr, recovered);
  ASSERT_EQ(1U, recovered->batches_.size());
  struct Recorder : public WriteBatch::Handler {
    std::string seen;
    Status MergeCF(uint32_t /* cf */, const Slice& key,
                   const Slice& value) override {
      seen += "Merge(" + key.ToString() + ", " + value.ToString() + ")";
      return Status::OK();
    }
    Status MergeEntityCF(uint32_t /* cf */, const Slice& key,
                         const Slice& entity) override {
      std::ostringstream oss;
      Status s = WideColumnsHelper::DumpSliceAsWideColumns(entity, oss, false);
      seen += "MergeEntity(" + key.ToString() + ", " + oss.str() + ")";
      return s;
    }
  } recorder;
  ASSERT_OK(recovered->batches_.begin()->second.batch_->Iterate(&recorder));
  ASSERT_EQ("MergeEntity(a, c:x)Merge(a, p)", recorder.seen);
}

// SstFileWriter::MergeEntity() writes entity operands to an external file,
// and reads merge them with the DB data after ingestion. The ingested file
// records that it holds entity operands.
TEST_F(DBMergeEntityTest, SstFileWriterMergeEntity) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  DestroyAndReopen(options);
  ASSERT_OK(db_->Put(WriteOptions(), "a", "v0"));
  ASSERT_OK(Flush());

  const std::string file = dbname_ + "/entity_merge.sst";
  SstFileWriter writer(EnvOptions(), options);
  ASSERT_OK(writer.Open(file));
  ASSERT_OK(writer.MergeEntity("a", {{"c", "x"}}));
  ASSERT_OK(writer.MergeEntity("b", {{"c", "y"}}));
  ExternalSstFileInfo info;
  ASSERT_OK(writer.Finish(&info));
  ASSERT_EQ(2U, info.num_entries);
  ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));

  // The ingested file counts its entity operands in its table properties, and
  // its MANIFEST entry records that it holds them (see
  // FileMetaData::has_entity_merge_operands). The flushed file does neither.
  {
    std::vector<std::vector<FileMetaData>> files_by_level;
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(),
                                    &files_by_level);
    int num_with_flag = 0;
    int num_without_flag = 0;
    for (const auto& level : files_by_level) {
      for (const auto& f : level) {
        ++(f.has_entity_merge_operands ? num_with_flag : num_without_flag);
      }
    }
    ASSERT_EQ(1, num_with_flag);
    ASSERT_EQ(1, num_without_flag);
    TablePropertiesCollection props;
    ASSERT_OK(db_->GetPropertiesOfAllTables(&props));
    uint64_t num_entity_merge_operands = 0;
    for (const auto& file_props : props) {
      num_entity_merge_operands += file_props.second->num_entity_merge_operands;
    }
    ASSERT_EQ(2U, num_entity_merge_operands);
  }

  ASSERT_NO_FATAL_FAILURE(VerifyKeys(
      ReadOptions(), {{"a", {{"", "v0"}, {"c", "x"}}}, {"b", {{"c", "y"}}}}));
  ASSERT_NO_FATAL_FAILURE(CompactAll());
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(
      ReadOptions(), {{"a", {{"", "v0"}, {"c", "x"}}}, {"b", {{"c", "y"}}}}));
}

// A column family without a merge operator can get merge operands through
// file ingestion. Every read that must merge such a key fails with
// InvalidArgument, for both plain and entity operands. The keys are:
// - "a": an entity operand over a base value in an older file;
// - "b": an entity operand without a base value;
// - "m1" and "m2": a plain and an entity operand, in both orders;
// - "c": a plain value with no merge operands;
// - "s": a plain operand under a newer Put, so no merge is needed.
// The reverse scan runs once with max_sequential_skip_in_iterations=8 (the
// default) and once with 0, which makes it use the reseek path.
TEST_F(DBMergeEntityTest, IngestedEntityOperandWithoutMergeOperator) {
  Options options = CurrentOptions();
  options.merge_operator = nullptr;
  DestroyAndReopen(options);
  ASSERT_OK(db_->Put(WriteOptions(), "a", "v0"));
  ASSERT_OK(db_->Put(WriteOptions(), "c", "v1"));
  ASSERT_OK(Flush());

  const std::string older_file = dbname_ + "/older.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(older_file));
    ASSERT_OK(writer.MergeEntity("a", {{"c", "x"}}));
    ASSERT_OK(writer.MergeEntity("b", {{"c", "y"}}));
    ASSERT_OK(writer.MergeEntity("m1", {{"c", "z"}}));
    ASSERT_OK(writer.Merge("m2", "p"));
    ASSERT_OK(writer.Merge("s", "p"));
    ASSERT_OK(writer.Finish());
  }
  ASSERT_OK(db_->IngestExternalFile({older_file}, IngestExternalFileOptions()));
  const std::string newer_file = dbname_ + "/newer.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(newer_file));
    ASSERT_OK(writer.Merge("m1", "p"));
    ASSERT_OK(writer.MergeEntity("m2", {{"c", "z"}}));
    ASSERT_OK(writer.Put("s", "vs"));
    ASSERT_OK(writer.Finish());
  }
  ASSERT_OK(db_->IngestExternalFile({newer_file}, IngestExternalFileOptions()));

  ColumnFamilyHandle* const cfh = db_->DefaultColumnFamily();
  for (const char* key : {"a", "b", "m1", "m2"}) {
    SCOPED_TRACE(key);
    PinnableSlice value;
    ASSERT_TRUE(db_->Get(ReadOptions(), cfh, key, &value).IsInvalidArgument());
    PinnableWideColumns columns;
    ASSERT_TRUE(
        db_->GetEntity(ReadOptions(), cfh, key, &columns).IsInvalidArgument());
    const Slice keys[] = {key, "s"};
    PinnableSlice values[2];
    Status statuses[2];
    db_->MultiGet(ReadOptions(), cfh, 2, keys, values, statuses);
    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_OK(statuses[1]);
    ASSERT_EQ("vs", values[1]);
    PinnableWideColumns results[2];
    db_->MultiGetEntity(ReadOptions(), cfh, 2, keys, results, statuses);
    ASSERT_TRUE(statuses[0].IsInvalidArgument());
    ASSERT_OK(statuses[1]);
    ASSERT_EQ((WideColumns{{kDefaultWideColumnName, "vs"}}),
              results[1].columns());
  }
  ASSERT_EQ("vs", Get("s"));

  for (const char* max_skip : {"8", "0"}) {
    SCOPED_TRACE(std::string("max_sequential_skip_in_iterations=") + max_skip);
    ASSERT_OK(db_->SetOptions(
        cfh, {{"max_sequential_skip_in_iterations", max_skip}}));
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("s", iter->key());
    ASSERT_EQ("vs", iter->value());
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
    for (const char* key : {"a", "b", "m1", "m2"}) {
      SCOPED_TRACE(key);
      iter->SeekForPrev(key);
      ASSERT_FALSE(iter->Valid());
      ASSERT_TRUE(iter->status().IsInvalidArgument());
    }
    iter->SeekForPrev("c");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("c", iter->key());
    ASSERT_OK(iter->status());
  }
}

// With blob direct write, large values of entities are written to blob files
// before the WAL write. Entity merge operands are never blob-separated: a
// batch with a merge operand skips the blob transform, so its large values
// stay inline. They still merge with blob-backed base values.
TEST_F(DBMergeEntityTest, BlobDirectWrite) {
  Options options = GetDirectWriteOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = std::make_shared<test::ColumnUpsertMergeOperator>();
  DestroyAndReopen(options);
  const std::string large_base = GenerateLargeValue(100, 'b');
  const std::string large_operand = GenerateLargeValue(100, 'o');
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "a",
                           {{"c1", large_base}}));
  WriteBatch batch;
  ASSERT_OK(batch.MergeEntity(db_->DefaultColumnFamily(), "a",
                              {{"c2", large_operand}}));
  ASSERT_OK(batch.Put("b", large_base));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(db_->MergeEntity(WriteOptions(), "b", {{"c", large_operand}}));
  const std::vector<std::pair<std::string, WideColumns>> expected{
      {"a", {{"c1", large_base}, {"c2", large_operand}}},
      {"b", {{"", large_base}, {"c", large_operand}}},
  };
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
  ASSERT_OK(Flush());
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
  ASSERT_NO_FATAL_FAILURE(CompactAll());
  ASSERT_NO_FATAL_FAILURE(VerifyKeys(ReadOptions(), expected));
}

// MergeEntity() is not supported on column families with user-defined
// timestamps.
TEST_F(DBMergeEntityTest, UserDefinedTimestampsNotSupported) {
  Options options = GetMergeEntityOptions(
      std::make_shared<test::ColumnUpsertMergeOperator>());
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  DestroyAndReopen(options);
  ASSERT_EQ(Status::Code::kInvalidArgument,
            db_->MergeEntity(WriteOptions(), "a", {{"c", "x"}}).code());
  WriteBatch batch;
  ASSERT_EQ(
      Status::Code::kInvalidArgument,
      batch.MergeEntity(db_->DefaultColumnFamily(), "a", {{"c", "x"}}).code());
}

// Write groups that contain an entity write that fails the check of the merge
// operator ("rejected write").
class DBMergeEntityWriteGroupTest : public DBMergeEntityTest {
 protected:
  // Options without a merge operator, so every entity write is rejected.
  Options GetNoMergeOperatorOptions() {
    Options options = GetMergeEntityOptions(nullptr /* merge_operator */);
    options.statistics = CreateDBStatistics();
    return options;
  }

  Status WriteEntity(ColumnFamilyHandle* cfh) {
    return db_->MergeEntity(WriteOptions(), cfh, "k", {{"c", "x"}});
  }
};

// With blob direct write, the leader writes the blobs of the whole group. When
// the leader is a rejected write, the blob of the follower must not be counted
// as garbage. If it was, the flush (one blob in the file) or the compaction
// (another blob in the file is deleted) would fail with Corruption.
TEST_F(DBMergeEntityWriteGroupTest, RejectedLeaderKeepsBlobOfFollower) {
  for (const bool other_blob : {false, true}) {
    SCOPED_TRACE("other_blob=" + std::to_string(other_blob));
    Options options = GetDirectWriteOptions();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    const Options no_operator_options = GetNoMergeOperatorOptions();
    CreateColumnFamilies({"no_operator"}, no_operator_options);
    const std::vector<std::string> cf_names{"default", "no_operator"};
    const std::vector<Options> cf_options{options, no_operator_options};
    ReopenWithColumnFamilies(cf_names, cf_options);

    const std::string large = GenerateLargeValue(100, 'b');
    if (other_blob) {
      ASSERT_OK(db_->Put(WriteOptions(), handles_[0], "other", large));
    }
    Status leader_status;
    Status follower_status;
    test::RunInOneWriteGroup(
        [&] { return WriteEntity(handles_[1]); },
        [&] { return db_->Put(WriteOptions(), handles_[0], "good", large); },
        &leader_status, &follower_status);
    ASSERT_EQ(Status::Code::kNotSupported, leader_status.code());
    ASSERT_OK(follower_status);
    ASSERT_EQ(1U, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
    ASSERT_EQ(large, Get(0, "good"));

    ASSERT_OK(Flush(0));
    if (other_blob) {
      ASSERT_OK(db_->Delete(WriteOptions(), handles_[0], "other"));
      ASSERT_OK(Flush(0));
      CompactRangeOptions cro;
      cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(cro, handles_[0], nullptr, nullptr));
    }
    ASSERT_EQ(large, Get(0, "good"));
    ReopenWithColumnFamilies(cf_names, cf_options);
    ASSERT_EQ(large, Get(0, "good"));
  }
}

// A write with a callback that does not allow batching stays out of the write
// group of another writer, also when its batch has entity merge operands. An
// optimistic commit with serial validation relies on this for its conflict
// check.
TEST_F(DBMergeEntityWriteGroupTest, CallerCallbackDecidesBatching) {
  class BatchingCallback : public WriteCallback {
   public:
    explicit BatchingCallback(bool allow) : allow_(allow) {}
    Status Callback(DB* /* db */) override { return Status::OK(); }
    bool AllowWriteBatching() override { return allow_; }

   private:
    const bool allow_;
  };
  for (const bool allow : {false, true}) {
    SCOPED_TRACE("allow=" + std::to_string(allow));
    Options options = GetMergeEntityOptions(
        std::make_shared<test::ColumnUpsertMergeOperator>());
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    WriteBatch batch;
    ASSERT_OK(batch.MergeEntity(db_->DefaultColumnFamily(), "k", {{"c", "x"}}));
    BatchingCallback callback(allow);
    Status leader_status;
    Status follower_status;
    test::RunInOneWriteGroup([&] { return db_->Put(WriteOptions(), "a", "v"); },
                             [&] {
                               return dbfull()->WriteWithCallback(
                                   WriteOptions(), &batch, &callback);
                             },
                             &leader_status, &follower_status);
    ASSERT_OK(leader_status);
    ASSERT_OK(follower_status);
    ASSERT_EQ(allow ? 1U : 0U,
              options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
  }
}

// A rejected write follows a write whose WAL write fails. Both writes return
// the error of the WAL write.
TEST_F(DBMergeEntityWriteGroupTest, RejectedFollowerInGroupWithWalError) {
  const Options options = GetNoMergeOperatorOptions();
  DestroyAndReopen(options);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
      });
  Status leader_status;
  Status follower_status;
  test::RunInOneWriteGroup(
      [&] { return db_->Put(WriteOptions(), "a", "v"); },
      [&] { return WriteEntity(db_->DefaultColumnFamily()); }, &leader_status,
      &follower_status);
  ASSERT_EQ(Status::Code::kIOError, leader_status.code());
  ASSERT_EQ(Status::Code::kIOError, follower_status.code());
  ASSERT_EQ(1U, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
}

// A rejected write leads, and the memtable insert of the follower fails,
// because its column family was dropped. The leader inserts for the whole group
// here, because concurrent memtable writes are off (with them, this failure
// aborts for another reason, also with a plain Put() as the leader).
TEST_F(DBMergeEntityWriteGroupTest, RejectedLeaderInGroupWithInsertError) {
  Options options = GetNoMergeOperatorOptions();
  options.allow_concurrent_memtable_write = false;
  DestroyAndReopen(options);
  CreateColumnFamilies({"dropped"}, options);
  WriteBatch batch;
  ASSERT_OK(batch.Put(handles_[0], "k", "v"));
  ASSERT_OK(db_->DropColumnFamily(handles_[0]));
  Status leader_status;
  Status follower_status;
  test::RunInOneWriteGroup(
      [&] { return WriteEntity(db_->DefaultColumnFamily()); },
      [&] { return db_->Write(WriteOptions(), &batch); }, &leader_status,
      &follower_status);
  ASSERT_NOK(leader_status);
  // Existing behavior: the leader does not pass an insert error on to its
  // followers, so the status of the follower is not checked here.
  follower_status.PermitUncheckedError();
  ASSERT_EQ(1U, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
}

// A group of two writes with protection bytes leaves protection info in the
// merged batch that the DB reuses. A rejected write that is alone in its group
// then writes that batch, which has no records, to the WAL. In builds with
// ASSERT_STATUS_CHECKED, this must not leave a status unchecked.
TEST_F(DBMergeEntityWriteGroupTest, RejectedWriteAfterGroupWithProtection) {
  const Options options = GetNoMergeOperatorOptions();
  DestroyAndReopen(options);
  WriteOptions protected_write;
  protected_write.protection_bytes_per_key = 8;
  Status leader_status;
  Status follower_status;
  test::RunInOneWriteGroup([&] { return db_->Put(protected_write, "a", "v"); },
                           [&] { return db_->Put(protected_write, "b", "v"); },
                           &leader_status, &follower_status);
  ASSERT_OK(leader_status);
  ASSERT_OK(follower_status);
  ASSERT_EQ(1U, options.statistics->getTickerCount(WRITE_DONE_BY_OTHER));
  ASSERT_EQ(Status::Code::kNotSupported,
            WriteEntity(db_->DefaultColumnFamily()).code());
  ASSERT_EQ("v", Get("a"));
  ASSERT_EQ("v", Get("b"));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
