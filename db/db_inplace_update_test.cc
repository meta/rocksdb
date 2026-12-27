//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include "db/db_test_util.h"
#include "port/stack_trace.h"

namespace ROCKSDB_NAMESPACE {

class DBTestInPlaceUpdate : public DBTestBase {
 public:
  DBTestInPlaceUpdate()
      : DBTestBase("db_inplace_update_test", /*env_do_fsync=*/true) {}
};

TEST_F(DBTestInPlaceUpdate, InPlaceUpdate) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;
    options.env = env_;
    options.write_buffer_size = 100000;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of smaller size
    int numValues = 10;
    for (int i = numValues; i > 0; i--) {
      std::string value = DummyString(i, 'a');
      ASSERT_OK(Put(1, "key", value));
      ASSERT_EQ(value, Get(1, "key"));
    }

    // Only 1 instance for that key.
    validateNumberOfEntries(1, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateLargeNewValue) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;
    options.env = env_;
    options.write_buffer_size = 100000;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of larger size
    int numValues = 10;
    for (int i = 0; i < numValues; i++) {
      std::string value = DummyString(i, 'a');
      ASSERT_OK(Put(1, "key", value));
      ASSERT_EQ(value, Get(1, "key"));
    }

    // All 10 updates exist in the internal iterator
    validateNumberOfEntries(numValues, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateEntitySmallerNewValue) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;
    options.env = env_;
    options.allow_concurrent_memtable_write = false;

    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of smaller size
    constexpr int num_values = 10;
    for (int i = num_values; i > 0; --i) {
      constexpr char key[] = "key";
      const std::string value = DummyString(i, 'a');
      WideColumns wide_columns{{"attr", value}};

      ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], key, wide_columns));
      // TODO: use Get to check entity once it's supported
    }

    // Only 1 instance for that key.
    validateNumberOfEntries(1, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateEntityLargerNewValue) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;
    options.env = env_;
    options.allow_concurrent_memtable_write = false;

    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of larger size
    constexpr int num_values = 10;
    for (int i = 0; i < num_values; ++i) {
      constexpr char key[] = "key";
      const std::string value = DummyString(i, 'a');
      WideColumns wide_columns{{"attr", value}};

      ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], key, wide_columns));
      // TODO: use Get to check entity once it's supported
    }

    // All 10 updates exist in the internal iterator
    validateNumberOfEntries(num_values, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateCallbackSmallerSize) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;

    options.env = env_;
    options.write_buffer_size = 100000;
    options.inplace_callback =
        ROCKSDB_NAMESPACE::DBTestInPlaceUpdate::updateInPlaceSmallerSize;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of smaller size
    int numValues = 10;
    ASSERT_OK(Put(1, "key", DummyString(numValues, 'a')));
    ASSERT_EQ(DummyString(numValues, 'c'), Get(1, "key"));

    for (int i = numValues; i > 0; i--) {
      ASSERT_OK(Put(1, "key", DummyString(i, 'a')));
      ASSERT_EQ(DummyString(i - 1, 'b'), Get(1, "key"));
    }

    // Only 1 instance for that key.
    validateNumberOfEntries(1, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateCallbackSmallerVarintSize) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;

    options.env = env_;
    options.write_buffer_size = 100000;
    options.inplace_callback =
        ROCKSDB_NAMESPACE::DBTestInPlaceUpdate::updateInPlaceSmallerVarintSize;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of smaller varint size
    int numValues = 265;
    ASSERT_OK(Put(1, "key", DummyString(numValues, 'a')));
    ASSERT_EQ(DummyString(numValues, 'c'), Get(1, "key"));

    for (int i = numValues; i > 0; i--) {
      ASSERT_OK(Put(1, "key", DummyString(i, 'a')));
      ASSERT_EQ(DummyString(1, 'b'), Get(1, "key"));
    }

    // Only 1 instance for that key.
    validateNumberOfEntries(1, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateCallbackLargeNewValue) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;

    options.env = env_;
    options.write_buffer_size = 100000;
    options.inplace_callback =
        ROCKSDB_NAMESPACE::DBTestInPlaceUpdate::updateInPlaceLargerSize;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of larger size
    int numValues = 10;
    for (int i = 0; i < numValues; i++) {
      ASSERT_OK(Put(1, "key", DummyString(i, 'a')));
      ASSERT_EQ(DummyString(i, 'c'), Get(1, "key"));
    }

    // No inplace updates. All updates are puts with new seq number
    // All 10 updates exist in the internal iterator
    validateNumberOfEntries(numValues, 1);
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateCallbackNoAction) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;

    options.env = env_;
    options.write_buffer_size = 100000;
    options.inplace_callback =
        ROCKSDB_NAMESPACE::DBTestInPlaceUpdate::updateInPlaceNoAction;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Callback function requests no actions from db
    ASSERT_OK(Put(1, "key", DummyString(1, 'a')));
    ASSERT_EQ(Get(1, "key"), "NOT_FOUND");
  } while (ChangeCompactOptions());
}

TEST_F(DBTestInPlaceUpdate, InPlaceUpdateAndSnapshot) {
  do {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.inplace_update_support = true;
    options.env = env_;
    options.write_buffer_size = 100000;
    options.allow_concurrent_memtable_write = false;
    Reopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);

    // Update key with values of smaller size, and
    // run GetSnapshot and ReleaseSnapshot
    int numValues = 2;
    for (int i = numValues; i > 0; i--) {
      const Snapshot* s = db_->GetSnapshot();
      ASSERT_EQ(nullptr, s);
      std::string value = DummyString(i, 'a');
      ASSERT_OK(Put(1, "key", value));
      ASSERT_EQ(value, Get(1, "key"));
      // release s (nullptr)
      db_->ReleaseSnapshot(s);
    }

    // Only 1 instance for that key.
    validateNumberOfEntries(1, 1);
  } while (ChangeCompactOptions());
}

// An in-place update keeps the sequence number of the entry it overwrites. An
// entry that a newer range tombstone in the memtable deletes is not updated in
// place, so that the new value is not deleted along with it.
TEST_F(DBTestInPlaceUpdate, UpdateAfterRangeDeletion) {
  Options options = CurrentOptions();
  options.inplace_update_support = true;
  options.allow_concurrent_memtable_write = false;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  ASSERT_OK(Put("k", "v1"));
  ASSERT_OK(Put("x", "v1"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "m"));
  // "v2" fits in the space of "v1", but the range tombstone deletes "v1".
  ASSERT_OK(Put("k", "v2"));
  ASSERT_EQ(0, TestGetTickerCount(options, NUMBER_KEYS_UPDATED));
  ASSERT_EQ("v2", Get("k"));
  // "v2" is newer than the range tombstone, and "x" is outside it, so both are
  // updated in place.
  ASSERT_OK(Put("k", "v3"));
  ASSERT_OK(Put("x", "v2"));
  ASSERT_EQ(2, TestGetTickerCount(options, NUMBER_KEYS_UPDATED));
  ASSERT_EQ("v3", Get("k"));
  ASSERT_EQ("v2", Get("x"));
  ASSERT_OK(Flush());
  ASSERT_EQ("v3", Get("k"));
  ASSERT_EQ("v2", Get("x"));
}

// The same holds when the range tombstone is in the same write batch as the
// update, and for PutEntity(), which also updates in place.
TEST_F(DBTestInPlaceUpdate, UpdateAfterRangeDeletionInBatchOrEntity) {
  Options options = CurrentOptions();
  options.inplace_update_support = true;
  options.allow_concurrent_memtable_write = false;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = db_->DefaultColumnFamily();

  ASSERT_OK(Put("k", "v1"));
  WriteBatch batch;
  ASSERT_OK(batch.DeleteRange(cf, "a", "m"));
  ASSERT_OK(batch.Put(cf, "k", "v2"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  const WideColumns columns1{{"attr", "value1"}};
  const WideColumns columns2{{"attr", "v2"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), cf, "n", columns1));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "n", "z"));
  ASSERT_OK(db_->PutEntity(WriteOptions(), cf, "n", columns2));

  for (bool flushed : {false, true}) {
    SCOPED_TRACE(flushed);
    if (flushed) {
      ASSERT_OK(Flush());
    }
    ASSERT_EQ("v2", Get("k"));
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), cf, "n", &result));
    ASSERT_EQ(columns2, result.columns());
  }
}

// With inplace_callback, a value that a newer range tombstone in the memtable
// deletes is not passed to the callback as the existing value.
TEST_F(DBTestInPlaceUpdate, UpdateCallbackAfterRangeDeletion) {
  Options options = CurrentOptions();
  options.inplace_update_support = true;
  options.inplace_callback =
      ROCKSDB_NAMESPACE::DBTestInPlaceUpdate::updateInPlaceSmallerSize;
  options.allow_concurrent_memtable_write = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("key", DummyString(10, 'a')));
  ASSERT_EQ(DummyString(10, 'c'), Get("key"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "key",
                             "kez"));
  // With no existing value, the callback stores 'c's of the new value's size.
  // With the deleted value, it would shorten that value to 9 'b's in place.
  ASSERT_OK(Put("key", DummyString(5, 'a')));
  ASSERT_EQ(DummyString(5, 'c'), Get("key"));
  ASSERT_OK(Flush());
  ASSERT_EQ(DummyString(5, 'c'), Get("key"));
}

// WAL replay also updates values in place when the DB is opened with
// inplace_update_support, including a WAL written without it. A value written
// after a range tombstone that deletes the key's older value is kept.
TEST_F(DBTestInPlaceUpdate, WalReplayAfterRangeDeletion) {
  for (bool avoid_flush_during_recovery : {false, true}) {
    SCOPED_TRACE(avoid_flush_during_recovery);
    Options options = CurrentOptions();
    options.allow_concurrent_memtable_write = false;
    options.avoid_flush_during_recovery = avoid_flush_during_recovery;
    DestroyAndReopen(options);
    ASSERT_OK(Put("j", "v1"));
    ASSERT_OK(Put("k", "v1"));
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "m"));
    ASSERT_OK(Put("k", "v2"));

    options.inplace_update_support = true;
    Reopen(options);
    ASSERT_EQ("v2", Get("k"));
    // With avoid_flush_during_recovery, the replayed "v1" of "j" and the range
    // tombstone that deletes it stay in the memtable.
    ASSERT_OK(Put("j", "v2"));
    ASSERT_EQ("v2", Get("j"));

    // Without avoid_flush_during_recovery, the values above are in an SST
    // file written by the recovery flush.
    options.inplace_update_support = false;
    Reopen(options);
    ASSERT_EQ("v2", Get("j"));
    ASSERT_EQ("v2", Get("k"));
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
