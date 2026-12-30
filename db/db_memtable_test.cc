//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <array>
#include <atomic>
#include <deque>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/db_test_util.h"
#include "db/memtable.h"
#include "db/range_del_aggregator.h"
#include "db/write_batch_internal.h"
#include "memory/arena.h"
#include "port/stack_trace.h"
#include "rocksdb/experimental.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/options_util.h"
#include "test_util/testutil.h"
#include "util/coding.h"
#include "util/defer.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

class DBMemTableTest : public DBTestBase {
 public:
  DBMemTableTest() : DBTestBase("db_memtable_test", /*env_do_fsync=*/true) {}

  void AssertOpensWithoutWritesReject(const Options& options);
};

class MockMemTableRep : public MemTableRep {
 public:
  explicit MockMemTableRep(Allocator* allocator, MemTableRep* rep)
      : MemTableRep(allocator), rep_(rep), num_insert_with_hint_(0) {}

  KeyHandle Allocate(const size_t len, char** buf) override {
    return rep_->Allocate(len, buf);
  }

  void Insert(KeyHandle handle) override { rep_->Insert(handle); }

  void InsertWithHint(KeyHandle handle, void** hint) override {
    num_insert_with_hint_++;
    EXPECT_NE(nullptr, hint);
    last_hint_in_ = *hint;
    rep_->InsertWithHint(handle, hint);
    last_hint_out_ = *hint;
  }

  bool Contains(const char* key) const override { return rep_->Contains(key); }

  void Get(const LookupKey& k, void* callback_args,
           bool (*callback_func)(void* arg, const char* entry)) override {
    rep_->Get(k, callback_args, callback_func);
  }

  size_t ApproximateMemoryUsage() override {
    return rep_->ApproximateMemoryUsage();
  }

  Iterator* GetIterator(Arena* arena) override {
    return rep_->GetIterator(arena);
  }

  void* last_hint_in() { return last_hint_in_; }
  void* last_hint_out() { return last_hint_out_; }
  int num_insert_with_hint() { return num_insert_with_hint_; }

 private:
  std::unique_ptr<MemTableRep> rep_;
  void* last_hint_in_ = nullptr;
  void* last_hint_out_ = nullptr;
  int num_insert_with_hint_;
};

class MockMemTableRepFactory : public MemTableRepFactory {
 public:
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger) override {
    SkipListFactory factory;
    MemTableRep* skiplist_rep =
        factory.CreateMemTableRep(cmp, allocator, transform, logger);
    mock_rep_ = new MockMemTableRep(allocator, skiplist_rep);
    return mock_rep_;
  }

  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger,
                                 uint32_t column_family_id) override {
    last_column_family_id_ = column_family_id;
    return CreateMemTableRep(cmp, allocator, transform, logger);
  }

  const char* Name() const override { return "MockMemTableRepFactory"; }

  MockMemTableRep* rep() { return mock_rep_; }

  bool IsInsertConcurrentlySupported() const override { return false; }

  uint32_t GetLastColumnFamilyId() { return last_column_family_id_; }

 private:
  MockMemTableRep* mock_rep_ = nullptr;
  // workaround since there's no std::numeric_limits<uint32_t>::max() yet.
  uint32_t last_column_family_id_ = static_cast<uint32_t>(-1);
};

class TestPrefixExtractor : public SliceTransform {
 public:
  const char* Name() const override { return "TestPrefixExtractor"; }

  Slice Transform(const Slice& key) const override {
    const char* p = separator(key);
    if (p == nullptr) {
      return Slice();
    }
    return Slice(key.data(), p - key.data() + 1);
  }

  bool InDomain(const Slice& key) const override {
    return separator(key) != nullptr;
  }

 private:
  const char* separator(const Slice& key) const {
    return static_cast<const char*>(memchr(key.data(), '_', key.size()));
  }
};

TEST_F(DBMemTableTest, HashSkipListUnsupportedOptions) {
  // NewHashSkipListRepFactory() replaces heights and branching factors that
  // SkipList cannot use with the nearest supported value, with a warning in
  // the info log, so the DB works normally.
  struct Case {
    int32_t height;
    int32_t branching_factor;
    // Warning expected in the info log, or nullptr for none
    const char* expected_warning;
  };
  const Case kCases[] = {
      {4, 0,
       "using skiplist_branching_factor 2 instead of unsupported value 0"},
      {4, 1,
       "using skiplist_branching_factor 2 instead of unsupported value 1"},
      {4, -1,
       "using skiplist_branching_factor 2 instead of unsupported value -1"},
      {4, 65536,
       "using skiplist_branching_factor 65535 instead of unsupported value "
       "65536"},
      {0, 4, "using skiplist_height 1 instead of unsupported value 0"},
      {-1, 4, "using skiplist_height 1 instead of unsupported value -1"},
      {65536, 4, "using skiplist_height 32 instead of unsupported value 65536"},
      {1, 2, nullptr},
      {32, 65535, nullptr},
  };
  for (const Case& c : kCases) {
    SCOPED_TRACE("height=" + std::to_string(c.height) +
                 " branching_factor=" + std::to_string(c.branching_factor));
    Options options = CurrentOptions();
    options.create_if_missing = true;
    std::shared_ptr<test::MessageCollectingLogger> logger =
        std::make_shared<test::MessageCollectingLogger>();
    options.info_log = logger;
    options.prefix_extractor.reset(NewFixedPrefixTransform(8));
    options.memtable_factory.reset(NewHashSkipListRepFactory(
        /*bucket_count=*/16, c.height, c.branching_factor));
    options.allow_concurrent_memtable_write = false;
    DestroyAndReopen(options);

    constexpr int kNumKeys = 100;
    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(Put(Key(i), "v" + std::to_string(i)));
    }
    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_EQ(Get(Key(i)), "v" + std::to_string(i));
    }
    ReadOptions read_options;
    read_options.total_order_seek = true;
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
    int count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_EQ(iter->key().ToString(), Key(count));
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(count, kNumKeys);

    // Only an unsupported value is replaced, with the nearest supported one
    const size_t num_replaced =
        logger->CountMessagesWith("instead of unsupported value");
    if (c.expected_warning == nullptr) {
      EXPECT_EQ(num_replaced, 0U);
    } else {
      EXPECT_GT(logger->CountMessagesWith(c.expected_warning), 0U);
      EXPECT_EQ(num_replaced, logger->CountMessagesWith(c.expected_warning));
    }
  }
}

// Test that ::Add properly returns false when inserting duplicate keys
TEST_F(DBMemTableTest, DuplicateSeq) {
  SequenceNumber seq = 123;
  std::string value;
  MergeContext merge_context;
  Options options;
  InternalKeyComparator ikey_cmp(options.comparator);
  ReadRangeDelAggregator range_del_agg(&ikey_cmp,
                                       kMaxSequenceNumber /* upper_bound */);

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */,
                               nullptr /* flush_initiator */);

  // Write some keys and make sure it returns false on duplicates
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the type should still cause the duplicatae key
  ASSERT_TRUE(
      mem->Add(seq, kTypeMerge, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the seq number will make the key fresh
  ASSERT_OK(mem->Add(seq + 1, kTypeMerge, "key", "value2",
                     nullptr /* kv_prot_info */));
  // Test with different types for duplicate keys
  ASSERT_TRUE(
      mem->Add(seq, kTypeDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());
  ASSERT_TRUE(
      mem->Add(seq, kTypeSingleDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());

  ASSERT_EQ(mem->NumEntries(), 2u);
  ASSERT_EQ(mem->NumDeletion(), 0u);
  ASSERT_EQ(mem->NumRangeDeletion(), 0u);

  // Test the duplicate keys under stress
  for (int i = 0; i < 10000; i++) {
    bool insert_dup = i % 10 == 1;
    if (!insert_dup) {
      seq++;
    }
    Status s = mem->Add(seq, kTypeValue, "foo", "value" + std::to_string(seq),
                        nullptr /* kv_prot_info */);
    if (insert_dup) {
      ASSERT_TRUE(s.IsTryAgain());
    } else {
      ASSERT_OK(s);
    }
  }
  delete mem;

  // Test with InsertWithHint
  // TestPrefixExtractor uses _ to extract the prefix
  options.memtable_insert_with_hint_prefix_extractor =
      std::make_shared<TestPrefixExtractor>();
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */,
                     nullptr /* flush_initiator */);
  // Insert a duplicate key with _ in it
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */)
          .IsTryAgain());
  delete mem;

  // Test when InsertConcurrently will be invoked
  options.allow_concurrent_memtable_write = true;
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */,
                     nullptr /* flush_initiator */);
  MemTablePostProcessInfo post_process_info;
  ASSERT_OK(mem->Add(seq, kTypeValue, "key", "value",
                     nullptr /* kv_prot_info */, true, &post_process_info));
  ASSERT_TRUE(mem->Add(seq, kTypeValue, "key", "value",
                       nullptr /* kv_prot_info */, true, &post_process_info)
                  .IsTryAgain());

  mem->BatchPostProcess(post_process_info);
  ASSERT_EQ(mem->NumEntries(), 1u);
  ASSERT_EQ(mem->NumDeletion(), 0u);
  ASSERT_EQ(mem->NumRangeDeletion(), 0u);
  delete mem;
}

// A simple test to verify that the concurrent merge writes is functional
TEST_F(DBMemTableTest, ConcurrentMergeWrite) {
  int num_ops = 1000;
  std::string value;
  MergeContext merge_context;
  Options options;
  // A merge operator that is not sensitive to concurrent writes since in this
  // test we don't order the writes.
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  options.allow_concurrent_memtable_write = true;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */,
                               nullptr /* flush_initiator */);

  // Put 0 as the base
  PutFixed64(&value, static_cast<uint64_t>(0));
  ASSERT_OK(mem->Add(0, kTypeValue, "key", value, nullptr /* kv_prot_info */));
  value.clear();

  // Write Merge concurrently
  ROCKSDB_NAMESPACE::port::Thread write_thread1([&]() {
    MemTablePostProcessInfo post_process_info1;
    std::string v1;
    for (int seq = 1; seq < num_ops / 2; seq++) {
      PutFixed64(&v1, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v1, nullptr /* kv_prot_info */,
                         true, &post_process_info1));
      v1.clear();
    }
    mem->BatchPostProcess(post_process_info1);
  });
  ROCKSDB_NAMESPACE::port::Thread write_thread2([&]() {
    MemTablePostProcessInfo post_process_info2;
    std::string v2;
    for (int seq = num_ops / 2; seq < num_ops; seq++) {
      PutFixed64(&v2, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v2, nullptr /* kv_prot_info */,
                         true, &post_process_info2));
      v2.clear();
    }
    mem->BatchPostProcess(post_process_info2);
  });
  write_thread1.join();
  write_thread2.join();
  // 1 non-concurrent Put + (num_ops - 1) concurrent Merges
  ASSERT_EQ(mem->NumEntries(), static_cast<uint64_t>(num_ops));
  ASSERT_EQ(mem->NumDeletion(), 0u);
  ASSERT_EQ(mem->NumRangeDeletion(), 0u);

  Status status;
  ReadOptions roptions;
  SequenceNumber max_covering_tombstone_seq = 0;
  LookupKey lkey("key", kMaxSequenceNumber);
  bool res = mem->Get(lkey, &value, /*columns=*/nullptr, /*timestamp=*/nullptr,
                      &status, &merge_context, &max_covering_tombstone_seq,
                      roptions, false /* immutable_memtable */);
  ASSERT_OK(status);
  ASSERT_TRUE(res);
  uint64_t ivalue = DecodeFixed64(Slice(value).data());
  uint64_t sum = 0;
  for (int seq = 0; seq < num_ops; seq++) {
    sum += seq;
  }
  ASSERT_EQ(ivalue, sum);

  delete mem;
}

TEST_F(DBMemTableTest, InsertWithHint) {
  Options options;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<MockMemTableRepFactory>();
  options.memtable_insert_with_hint_prefix_extractor =
      std::make_shared<TestPrefixExtractor>();
  options.env = env_;
  Reopen(options);
  MockMemTableRep* rep =
      static_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
          ->rep();
  ASSERT_OK(Put("foo_k1", "foo_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_foo = rep->last_hint_out();
  ASSERT_OK(Put("foo_k2", "foo_v2"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("foo_k3", "foo_v3"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("bar_k1", "bar_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_bar = rep->last_hint_out();
  ASSERT_NE(hint_foo, hint_bar);
  ASSERT_OK(Put("bar_k2", "bar_v2"));
  ASSERT_EQ(hint_bar, rep->last_hint_in());
  ASSERT_EQ(hint_bar, rep->last_hint_out());
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_OK(Put("NotInPrefixDomain", "vvv"));
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_EQ("foo_v1", Get("foo_k1"));
  ASSERT_EQ("foo_v2", Get("foo_k2"));
  ASSERT_EQ("foo_v3", Get("foo_k3"));
  ASSERT_EQ("bar_v1", Get("bar_k1"));
  ASSERT_EQ("bar_v2", Get("bar_k2"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), "foo_k1", "foo_k4"));
  ASSERT_EQ(hint_bar, rep->last_hint_in());
  ASSERT_EQ(hint_bar, rep->last_hint_out());
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_EQ("vvv", Get("NotInPrefixDomain"));
}

TEST_F(DBMemTableTest, ColumnFamilyId) {
  // Verifies MemTableRepFactory is told the right column family id.
  Options options;
  options.env = CurrentOptions().env;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<MockMemTableRepFactory>();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);

  for (uint32_t cf = 0; cf < 2; ++cf) {
    ASSERT_OK(Put(cf, "key", "val"));
    ASSERT_OK(Flush(cf));
    ASSERT_EQ(
        cf, static_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
                ->GetLastColumnFamilyId());
  }
}

class DBMemTableTestForSeek : public DBMemTableTest,
                              virtual public ::testing::WithParamInterface<
                                  std::tuple<bool, bool, bool>> {};

TEST_P(DBMemTableTestForSeek, IntegrityChecks) {
  // Validate key corruption could be detected during seek.
  // We insert many keys into skiplist. Then we corrupt the each key one at a
  // time. With memtable_verify_per_key_checksum_on_seek enabled, when the
  // corrupted key is searched, the checksum of every key visited during the
  // seek is validated. It will report data corruption. Otherwise seek returns
  // not found.
  auto allow_data_in_error = std::get<0>(GetParam());
  Options options = CurrentOptions();
  options.allow_data_in_errors = allow_data_in_error;
  options.paranoid_memory_checks = std::get<1>(GetParam());
  options.memtable_verify_per_key_checksum_on_seek = std::get<2>(GetParam());
  options.memtable_protection_bytes_per_key = 8;
  DestroyAndReopen(options);

  // capture the data pointer of all of the keys
  std::vector<char*> raw_data_pointer;

  // Insert enough keys, so memtable would create multiple levels.
  auto key_count = 100;
  for (int i = 0; i < key_count; i++) {
    // The last digit of the key will be corrupted from value 0 to value 5
    ASSERT_OK(Put(Key(i * 10), "val0"));
  }

  ReadOptions rops;

  // Iterate all the keys to get key pointers
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->SetCallBack("InlineSkipList::Iterator::Next::key",
                                        [&raw_data_pointer](void* key) {
                                          auto p = static_cast<char*>(key);
                                          raw_data_pointer.push_back(p);
                                        });
  SyncPoint::GetInstance()->EnableProcessing();

  {
    std::unique_ptr<Iterator> iter{db_->NewIterator(rops)};
    iter->Seek(Key(0));
    while (iter->Valid()) {
      ASSERT_OK(iter->status());
      iter->Next();
    }
    // check status after valid returned false.
    auto status = iter->status();
    ASSERT_TRUE(status.ok());
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(raw_data_pointer.size(), key_count);

  bool enable_key_validation_on_seek =
      options.memtable_verify_per_key_checksum_on_seek;

  // For each key, corrupt it, validate corruption is detected correctly, then
  // revert it.
  for (int i = 0; i < key_count; i++) {
    std::string key_to_corrupt = Key(i * 10);
    raw_data_pointer[i][key_to_corrupt.size()] = '5';

    auto corrupted_key = key_to_corrupt;
    corrupted_key.data()[key_to_corrupt.size() - 1] = '5';
    auto corrupted_key_slice =
        Slice(corrupted_key.data(), corrupted_key.length());
    auto corrupted_key_hex = corrupted_key_slice.ToString(/*hex=*/true);

    {
      // Test Get API
      std::string val;
      auto status = db_->Get(rops, key_to_corrupt, &val);
      if (enable_key_validation_on_seek) {
        ASSERT_TRUE(status.IsCorruption()) << key_to_corrupt;
        ASSERT_EQ(
            status.ToString().find(corrupted_key_hex) != std::string::npos,
            allow_data_in_error)
            << status.ToString() << "\n"
            << corrupted_key_hex;
      } else {
        ASSERT_TRUE(status.IsNotFound());
      }
    }

    {
      // Test MultiGet API
      std::vector<std::string> vals;
      std::vector<Status> statuses = db_->MultiGet(
          rops, {db_->DefaultColumnFamily()}, {key_to_corrupt}, &vals, nullptr);
      if (enable_key_validation_on_seek) {
        ASSERT_TRUE(statuses[0].IsCorruption());
        ASSERT_EQ(
            statuses[0].ToString().find(corrupted_key_hex) != std::string::npos,
            allow_data_in_error);
      } else {
        ASSERT_TRUE(statuses[0].IsNotFound());
      }
    }

    {
      // Test Iterator Seek API
      std::unique_ptr<Iterator> iter{db_->NewIterator(rops)};
      ASSERT_OK(iter->status());
      iter->Seek(key_to_corrupt);
      auto status = iter->status();
      if (enable_key_validation_on_seek) {
        ASSERT_TRUE(status.IsCorruption());
        ASSERT_EQ(
            status.ToString().find(corrupted_key_hex) != std::string::npos,
            allow_data_in_error);
      } else {
        ASSERT_FALSE(iter->Valid());
        ASSERT_FALSE(status.ok());
      }
    }

    // revert the key corruption.
    raw_data_pointer[i][key_to_corrupt.size()] = '0';
  }
}

INSTANTIATE_TEST_CASE_P(DBMemTableTestForSeek, DBMemTableTestForSeek,
                        ::testing::Combine(::testing::Bool(), ::testing::Bool(),
                                           ::testing::Bool()));

TEST_F(DBMemTableTest, IntegrityChecks) {
  // We insert keys key000000, key000001 and key000002 into skiplist at fixed
  // height 1 (smallest height). Then we corrupt the second key to aey000001 to
  // make it smaller. With `paranoid_memory_checks` set to true, if the
  // skip list sees key000000 and then aey000001, then it will report out of
  // order keys with corruption status. With `paranoid_memory_checks` set
  // to false, read/scan may return wrong results.
  for (bool allow_data_in_error : {false, true}) {
    Options options = CurrentOptions();
    options.allow_data_in_errors = allow_data_in_error;
    options.paranoid_memory_checks = true;
    DestroyAndReopen(options);
    SyncPoint::GetInstance()->SetCallBack(
        "InlineSkipList::RandomHeight::height", [](void* h) {
          auto height_ptr = static_cast<int*>(h);
          *height_ptr = 1;
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_OK(Put(Key(2), "val2"));
    // p will point to the buffer for encoded key000001
    char* p = nullptr;
    SyncPoint::GetInstance()->SetCallBack(
        "MemTable::Add:BeforeReturn:Encoded", [&](void* encoded) {
          p = const_cast<char*>(static_cast<Slice*>(encoded)->data());
        });
    ASSERT_OK(Put(Key(1), "val1"));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(p);
    // Offset 0 is key size, key bytes start at offset 1.
    // "key000001 -> aey000001"
    p[1] = 'a';

    ReadOptions rops;
    std::string val;
    Status s = db_->Get(rops, Key(1), &val);
    ASSERT_TRUE(s.IsCorruption());
    std::string key0 = Slice(Key(0)).ToString(true);
    ASSERT_EQ(s.ToString().find(key0) != std::string::npos,
              allow_data_in_error);
    // Without `paranoid_memory_checks`, NotFound will be returned.
    // This would fail an assertion in InlineSkipList::FindGreaterOrEqual().
    // If we remove the assertion, this passes.
    // ASSERT_TRUE(db_->Get(ReadOptions(), Key(1), &val).IsNotFound());

    std::vector<std::string> vals;
    std::vector<Status> statuses = db_->MultiGet(
        rops, {db_->DefaultColumnFamily()}, {Key(1)}, &vals, nullptr);
    ASSERT_TRUE(statuses[0].IsCorruption());
    ASSERT_EQ(statuses[0].ToString().find(key0) != std::string::npos,
              allow_data_in_error);

    std::unique_ptr<Iterator> iter{db_->NewIterator(rops)};
    ASSERT_OK(iter->status());
    iter->Seek(Key(1));
    ASSERT_TRUE(iter->status().IsCorruption());
    ASSERT_EQ(iter->status().ToString().find(key0) != std::string::npos,
              allow_data_in_error);

    iter->Seek(Key(0));
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    // iterating through skip list at height at 1 should catch out-of-order keys
    iter->Next();
    ASSERT_TRUE(iter->status().IsCorruption());
    ASSERT_EQ(iter->status().ToString().find(key0) != std::string::npos,
              allow_data_in_error);
    ASSERT_FALSE(iter->Valid());

    iter->SeekForPrev(Key(2));
    ASSERT_TRUE(iter->status().IsCorruption());
    ASSERT_EQ(iter->status().ToString().find(key0) != std::string::npos,
              allow_data_in_error);

    // Internally DB Iter will iterate backwards (call Prev()) after
    // SeekToLast() to find the correct internal key with the last user key.
    // Prev() will do integrity checks and catch corruption.
    iter->SeekToLast();
    ASSERT_TRUE(iter->status().IsCorruption());
    ASSERT_EQ(iter->status().ToString().find(key0) != std::string::npos,
              allow_data_in_error);
    ASSERT_FALSE(iter->Valid());
  }
}

namespace {
constexpr size_t kSortedHashBucketCount = 8192;

Options SortedHashOptions(Options options) {
  options.create_if_missing = true;
  options.memtable_factory.reset(
      NewSortedHashRepFactory(kSortedHashBucketCount));
  return options;
}

// Bytewise ordering that keeps the default
// CanKeysWithDifferentByteContentsBeEqual() == true.
class ByteDifferentKeysMayBeEqualComparator : public Comparator {
 public:
  const char* Name() const override {
    return "ByteDifferentKeysMayBeEqualComparator";
  }
  int Compare(const Slice& a, const Slice& b) const override {
    return BytewiseComparator()->Compare(a, b);
  }
  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}
  void FindShortSuccessor(std::string* /*key*/) const override {}
};

std::vector<std::pair<std::string, std::string>> ReadAll(Iterator* iter) {
  std::vector<std::pair<std::string, std::string>> contents;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    contents.emplace_back(iter->key().ToString(), iter->value().ToString());
  }
  EXPECT_OK(iter->status());
  return contents;
}
}  // namespace

TEST_F(DBMemTableTest, SortedHashConcurrentInsertAndFlush) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  options.allow_concurrent_memtable_write = true;
  options.memtable_batch_lookup_optimization = true;
  // One bucket forces all writers through the same collision chain.
  options.memtable_factory.reset(NewSortedHashRepFactory(1));
  DestroyAndReopen(options);

  constexpr int kNumThreads = 8;
  constexpr int kEntriesPerThread = 128;
  std::vector<Status> write_statuses(kNumThreads);
  std::vector<port::Thread> threads;
  threads.reserve(kNumThreads);
  for (int thread = 0; thread < kNumThreads; ++thread) {
    threads.emplace_back([&, thread]() {
      const int begin = thread * kEntriesPerThread;
      WriteBatch batch;
      for (int key = begin; key < begin + kEntriesPerThread; ++key) {
        Status s = batch.Put(Key(key), "value" + std::to_string(key));
        if (!s.ok()) {
          write_statuses[thread] = s;
          return;
        }
      }
      write_statuses[thread] = db_->Write(WriteOptions(), &batch);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (const Status& s : write_statuses) {
    ASSERT_OK(s);
  }

  std::vector<std::string> key_storage;
  std::vector<Slice> keys;
  key_storage.reserve(kNumThreads);
  keys.reserve(kNumThreads);
  for (int thread = 0; thread < kNumThreads; ++thread) {
    key_storage.push_back(Key(thread * kEntriesPerThread));
    keys.emplace_back(key_storage.back());
  }
  std::vector<std::string> values;
  const std::vector<Status> statuses =
      db_->MultiGet(ReadOptions(), keys, &values);
  for (int thread = 0; thread < kNumThreads; ++thread) {
    ASSERT_OK(statuses[thread]);
    ASSERT_EQ(values[thread],
              "value" + std::to_string(thread * kEntriesPerThread));
  }

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  for (int key = 0; key < kNumThreads * kEntriesPerThread; ++key) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(key));
    ASSERT_EQ(iter->value().ToString(), "value" + std::to_string(key));
    iter->Next();
  }
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  iter->SeekToLast();
  for (int key = kNumThreads * kEntriesPerThread - 1; key >= 0; --key) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(key));
    iter->Prev();
  }
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter.reset();

  constexpr int kLastKey = kNumThreads * kEntriesPerThread;
  ASSERT_OK(Put(Key(kLastKey), "last-value"));
  iter.reset(db_->NewIterator(ReadOptions()));
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(kLastKey));
  ASSERT_EQ(iter->value().ToString(), "last-value");
  iter.reset();

  ASSERT_OK(Flush());
  Reopen(options);
  ASSERT_EQ(Get(Key(0)), "value0");
  ASSERT_EQ(Get(Key(kLastKey)), "last-value");
}

TEST_F(DBMemTableTest, SortedHashRejectsUnsupportedOptions) {
  ByteDifferentKeysMayBeEqualComparator byte_different_keys_cmp;
  struct Case {
    const char* name;
    std::function<void(Options*)> mutate;
    Status::Code expected;
  };
  const std::vector<Case> cases = {
      {"user-defined timestamps",
       [](Options* o) {
         o->comparator = test::BytewiseComparatorWithU64TsWrapper();
       },
       Status::kNotSupported},
      {"byte-different keys may compare equal",
       [&](Options* o) { o->comparator = &byte_different_keys_cmp; },
       Status::kNotSupported},
      {"paranoid_memory_checks",
       [](Options* o) { o->paranoid_memory_checks = true; },
       Status::kNotSupported},
      {"memtable_verify_per_key_checksum_on_seek",
       [](Options* o) { o->memtable_verify_per_key_checksum_on_seek = true; },
       Status::kNotSupported},
      {"inplace_update_support",
       [](Options* o) { o->inplace_update_support = true; },
       Status::kNotSupported},
      {"max_successive_merges",
       [](Options* o) { o->max_successive_merges = 2; }, Status::kNotSupported},
      {"zero bucket_count",
       [](Options* o) {
         o->memtable_factory.reset(NewSortedHashRepFactory(0));
       },
       Status::kInvalidArgument},
      {"bucket array as large as write_buffer_size",
       [](Options* o) {
         o->write_buffer_size = 64 << 10;
         o->memtable_factory.reset(NewSortedHashRepFactory(4096));
       },
       Status::kInvalidArgument},
  };

  Options base = SortedHashOptions(CurrentOptions());
  // inplace_update_support is rejected earlier with concurrent writes.
  base.allow_concurrent_memtable_write = false;
  DestroyAndReopen(base);
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = base;
    c.mutate(&options);
    ASSERT_EQ(TryReopen(options).code(), c.expected);

    Reopen(base);
    ColumnFamilyHandle* handle = nullptr;
    ASSERT_EQ(db_->CreateColumnFamily(ColumnFamilyOptions(options),
                                      "unsupported", &handle)
                  .code(),
              c.expected);
    ASSERT_EQ(handle, nullptr);
  }
}

TEST_F(DBMemTableTest, SortedHashRejectsUnsupportedSetOptions) {
  const Options options = SortedHashOptions(CurrentOptions());
  DestroyAndReopen(options);
  const std::string array_sized_write_buffer =
      std::to_string(kSortedHashBucketCount * 16);
  const std::vector<
      std::pair<std::unordered_map<std::string, std::string>, Status::Code>>
      cases = {
          {{{"paranoid_memory_checks", "true"}}, Status::kNotSupported},
          {{{"memtable_verify_per_key_checksum_on_seek", "true"}},
           Status::kNotSupported},
          {{{"max_successive_merges", "2"}}, Status::kNotSupported},
          {{{"write_buffer_size", array_sized_write_buffer}},
           Status::kInvalidArgument},
      };
  for (const auto& [new_options, expected] : cases) {
    SCOPED_TRACE(new_options.begin()->first);
    ASSERT_EQ(db_->SetOptions(new_options).code(), expected);
  }

  const Options current = db_->GetOptions();
  ASSERT_FALSE(current.paranoid_memory_checks);
  ASSERT_FALSE(current.memtable_verify_per_key_checksum_on_seek);
  ASSERT_EQ(current.max_successive_merges, size_t{0});
  ASSERT_EQ(current.write_buffer_size, options.write_buffer_size);
}

TEST_F(DBMemTableTest, SortedHashRejectsTailingIterators) {
  DestroyAndReopen(SortedHashOptions(CurrentOptions()));
  ReadOptions read_options;
  read_options.tailing = true;

  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  ASSERT_EQ(iter->status().code(), Status::kNotSupported);

  std::vector<Iterator*> iterators;
  ASSERT_EQ(
      db_->NewIterators(read_options, {db_->DefaultColumnFamily()}, &iterators)
          .code(),
      Status::kNotSupported);
  ASSERT_TRUE(iterators.empty());
}

TEST_F(DBMemTableTest, SortedHashIteratorRefreshSeesNewWrites) {
  DestroyAndReopen(SortedHashOptions(CurrentOptions()));
  using Contents = std::vector<std::pair<std::string, std::string>>;

  ASSERT_OK(Put("a", "v1"));
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  ASSERT_EQ(ReadAll(iter.get()), (Contents{{"a", "v1"}}));

  ASSERT_OK(Put("a", "v2"));
  ASSERT_OK(Put("b", "x"));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(ReadAll(iter.get()), (Contents{{"a", "v2"}, {"b", "x"}}));

  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", "c"));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(ReadAll(iter.get()), (Contents{{"a", "v2"}}));

  // With range tombstones already in the memtable, a refresh that kept the
  // memtable iterator would apply the tombstones but miss the new put.
  ASSERT_OK(Put("b", "y"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("c", "z"));
  ASSERT_OK(iter->Refresh(snapshot));
  ASSERT_EQ(ReadAll(iter.get()), (Contents{{"a", "v2"}, {"b", "y"}}));
  ASSERT_OK(iter->status());
  iter.reset();
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBMemTableTest, SortedHashMemoryUsageIndependentOfReads) {
  std::unique_ptr<MemTableRepFactory> factory(NewSortedHashRepFactory(16));
  const InternalKeyComparator icmp(BytewiseComparator());
  const MemTable::KeyComparator cmp(icmp);
  Arena arena;
  std::unique_ptr<MemTableRep> rep(
      factory->CreateMemTableRep(cmp, &arena, nullptr, nullptr));
  constexpr int kNumEntries = 100;
  for (int i = 0; i < kNumEntries; ++i) {
    std::string entry;
    PutLengthPrefixedSlice(&entry,
                           InternalKey(Key(i), i + 1, kTypeValue).Encode());
    PutLengthPrefixedSlice(&entry, "value");
    char* buf = nullptr;
    const KeyHandle handle = rep->Allocate(entry.size(), &buf);
    memcpy(buf, entry.data(), entry.size());
    ASSERT_TRUE(rep->InsertKey(handle));
  }
  const size_t usage = rep->ApproximateMemoryUsage();
  ASSERT_GT(usage, size_t{0});

  std::unique_ptr<MemTableRep::Iterator> iter(rep->GetIterator());
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(rep->ApproximateMemoryUsage(), usage);
  iter.reset();

  rep->MarkReadOnly();
  ASSERT_EQ(rep->ApproximateMemoryUsage(), usage);
}

TEST_F(DBMemTableTest, SortedHashReadSemantics) {
  Options options = SortedHashOptions(CurrentOptions());
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "a1"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(Put("a", "a2"));
  ASSERT_OK(Put("b", "b1"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Put("c", "c1"));
  ASSERT_OK(SingleDelete("c"));
  ASSERT_OK(Put("d", "d1"));
  ASSERT_OK(Merge("d", "d2"));
  ASSERT_OK(Put("e", "e1"));
  ASSERT_OK(Put("f", "f1"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "e", "f"));
  ASSERT_OK(Put("g", "g1"));

  const std::vector<std::pair<std::string, std::string>> expected = {
      {"a", "a2"}, {"d", "d1,d2"}, {"f", "f1"}, {"g", "g1"}};
  const std::vector<std::pair<std::string, std::string>> expected_at_snapshot =
      {{"a", "a1"}};

  // Run once against the memtable and once after flushing it.
  for (bool flushed : {false, true}) {
    SCOPED_TRACE(flushed ? "after flush" : "memtable");
    if (flushed) {
      ASSERT_OK(Flush());
    }
    for (const auto& [key, value] : expected) {
      ASSERT_EQ(Get(key), value);
    }
    for (const char* key : {"b", "c", "e"}) {
      ASSERT_EQ(Get(key), "NOT_FOUND");
    }
    ASSERT_EQ(Get("a", snapshot), "a1");

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    ASSERT_EQ(ReadAll(iter.get()), expected);
    ASSERT_OK(iter->status());

    iter->Seek("b");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "d");
    iter->Seek("h");
    ASSERT_FALSE(iter->Valid());
    iter->SeekForPrev("e");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "d");
    iter->SeekForPrev("0");
    ASSERT_FALSE(iter->Valid());
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "g");
    iter->SeekToFirst();
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    ReadOptions snapshot_read;
    snapshot_read.snapshot = snapshot;
    iter.reset(db_->NewIterator(snapshot_read));
    ASSERT_EQ(ReadAll(iter.get()), expected_at_snapshot);
    ASSERT_OK(iter->status());
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBMemTableTest, SortedHashIteratorsDuringConcurrentWrites) {
  Options options = SortedHashOptions(CurrentOptions());
  options.allow_concurrent_memtable_write = true;
  DestroyAndReopen(options);

  constexpr int kNumWriters = 4;
  constexpr int kKeysPerWriter = 500;
  std::array<std::atomic<int>, kNumWriters> completed{};
  std::atomic<int> finished_writers{0};
  std::vector<Status> write_statuses(kNumWriters);
  std::vector<port::Thread> writers;
  writers.reserve(kNumWriters);
  for (int writer = 0; writer < kNumWriters; ++writer) {
    writers.emplace_back([&, writer]() {
      for (int i = 0; i < kKeysPerWriter; ++i) {
        Status s = Put(Key(writer * kKeysPerWriter + i), "v");
        if (!s.ok()) {
          write_statuses[writer] = s;
          break;
        }
        completed[writer].store(i + 1, std::memory_order_release);
      }
      finished_writers.fetch_add(1, std::memory_order_release);
    });
  }
  Defer join_writers([&writers]() {
    for (auto& writer : writers) {
      writer.join();
    }
  });

  bool writers_done = false;
  while (!writers_done) {
    // Read before the progress counters so the last pass checks final counts.
    writers_done =
        finished_writers.load(std::memory_order_acquire) == kNumWriters;
    std::array<int, kNumWriters> completed_before{};
    for (int writer = 0; writer < kNumWriters; ++writer) {
      completed_before[writer] =
          completed[writer].load(std::memory_order_acquire);
    }

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    std::set<std::string> seen;
    std::string previous;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      const std::string key = iter->key().ToString();
      ASSERT_LT(previous, key);
      seen.insert(key);
      previous = key;
    }
    ASSERT_OK(iter->status());
    for (int writer = 0; writer < kNumWriters; ++writer) {
      for (int i = 0; i < completed_before[writer]; ++i) {
        ASSERT_EQ(seen.count(Key(writer * kKeysPerWriter + i)), 1u);
      }
    }
  }
  for (const Status& s : write_statuses) {
    ASSERT_OK(s);
  }
}

TEST_F(DBMemTableTest, SortedHashDuplicateSeq) {
  Options options;
  options.allow_concurrent_memtable_write = true;
  options.memtable_factory.reset(NewSortedHashRepFactory(16));
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  std::unique_ptr<MemTable> mem(new MemTable(
      cmp, ioptions, MutableCFOptions(options), &wb, kMaxSequenceNumber,
      0 /* column_family_id */, nullptr /* flush_initiator */));

  ASSERT_OK(mem->Add(100, kTypeValue, "key", "v1", nullptr /* kv_prot_info */));
  ASSERT_EQ(
      mem->Add(100, kTypeValue, "key", "v2", nullptr /* kv_prot_info */).code(),
      Status::kTryAgain);
  ASSERT_OK(mem->Add(101, kTypeValue, "key", "v3", nullptr /* kv_prot_info */));

  MemTablePostProcessInfo post_process_info;
  ASSERT_OK(mem->Add(102, kTypeValue, "key", "v4", nullptr /* kv_prot_info */,
                     true /* allow_concurrent */, &post_process_info));
  ASSERT_EQ(mem->Add(102, kTypeValue, "key", "v5", nullptr /* kv_prot_info */,
                     true /* allow_concurrent */, &post_process_info)
                .code(),
            Status::kTryAgain);
  mem->BatchPostProcess(post_process_info);
  ASSERT_EQ(mem->NumEntries(), 3u);
}

TEST_F(DBMemTableTest, SortedHashFactoryFromString) {
  ConfigOptions config_options;
  config_options.ignore_unsupported_options = false;
  std::unique_ptr<MemTableRepFactory> factory;
  std::string bucket_count;

  ASSERT_OK(MemTableRepFactory::CreateFromString(config_options,
                                                 "sorted_hash:32", &factory));
  ASSERT_STREQ(factory->Name(), "SortedHashRepFactory");
  ASSERT_TRUE(factory->IsInsertConcurrentlySupported());
  ASSERT_FALSE(factory->IsTailingIteratorSupported());
  ASSERT_OK(factory->GetOption(config_options, "bucket_count", &bucket_count));
  ASSERT_EQ(bucket_count, "32");

  ASSERT_OK(MemTableRepFactory::CreateFromString(
      config_options, "id=SortedHashRepFactory;bucket_count=64", &factory));
  ASSERT_OK(factory->GetOption(config_options, "bucket_count", &bucket_count));
  ASSERT_EQ(bucket_count, "64");
}

TEST_F(DBMemTableTest, SortedHashOptionsFileRoundTrip) {
  DestroyAndReopen(SortedHashOptions(CurrentOptions()));

  ConfigOptions config_options;
  config_options.env = env_;
  DBOptions db_options;
  std::vector<ColumnFamilyDescriptor> cf_descs;
  ASSERT_OK(LoadLatestOptions(config_options, dbname_, &db_options, &cf_descs));
  ASSERT_EQ(cf_descs.size(), 1u);
  const std::shared_ptr<MemTableRepFactory>& factory =
      cf_descs[0].options.memtable_factory;
  ASSERT_STREQ(factory->Name(), "SortedHashRepFactory");
  std::string bucket_count;
  ASSERT_OK(factory->GetOption(config_options, "bucket_count", &bucket_count));
  ASSERT_EQ(bucket_count, std::to_string(kSortedHashBucketCount));
}

TEST_F(DBMemTableTest, VectorConcurrentInsert) {
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.allow_concurrent_memtable_write = true;
  options.memtable_factory = std::make_shared<VectorRepFactory>();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cf1"}, options);

  // Multi-threaded writes
  {
    WriteOptions write_options;
    std::vector<port::Thread> threads;
    threads.reserve(10);
    for (int i = 0; i < 10; ++i) {
      threads.emplace_back([&, i]() {
        int start = i * 100;
        int end = start + 100;
        WriteBatch batch;
        for (int j = start; j < end; ++j) {
          ASSERT_OK(
              batch.Put(handles_[0], Key(j), "value" + std::to_string(j)));
        }
        ASSERT_OK(db_->Write(write_options, &batch));
      });
    }
    for (auto& t : threads) {
      t.join();
    }

    std::unique_ptr<Iterator> iter(
        db_->NewIterator(ReadOptions(), handles_[0]));
    iter->SeekToFirst();
    for (int i = 0; i < 1000; ++i) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), Key(i));
      ASSERT_EQ(iter->value().ToString(), "value" + std::to_string(i));
      iter->Next();
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // Multi-threaded writes, multi CF
  {
    WriteOptions write_options;
    std::vector<port::Thread> threads;
    threads.reserve(10);
    for (int i = 0; i < 10; ++i) {
      threads.emplace_back([&, i]() {
        int start = i * 100;
        int end = start + 100;
        WriteBatch batch;
        for (int j = start; j < end; ++j) {
          ASSERT_OK(batch.Put(handles_[0], Key(j), "CF0" + std::to_string(j)));
          ASSERT_OK(batch.Put(handles_[1], Key(j), "CF1" + std::to_string(j)));
        }
        ASSERT_OK(db_->Write(write_options, &batch));
      });
    }

    for (auto& t : threads) {
      t.join();
    }

    std::unique_ptr<Iterator> iter0(
        db_->NewIterator(ReadOptions(), handles_[0]));
    std::unique_ptr<Iterator> iter1(
        db_->NewIterator(ReadOptions(), handles_[1]));
    iter0->SeekToFirst();
    iter1->SeekToFirst();
    for (int i = 0; i < 1000; ++i) {
      ASSERT_TRUE(iter0->Valid());
      ASSERT_EQ(iter0->key().ToString(), Key(i));
      ASSERT_EQ(iter0->value().ToString(), "CF0" + std::to_string(i));
      iter0->Next();

      ASSERT_TRUE(iter1->Valid());
      ASSERT_EQ(iter1->key().ToString(), Key(i));
      ASSERT_EQ(iter1->value().ToString(), "CF1" + std::to_string(i));
      iter1->Next();
    }
    ASSERT_FALSE(iter0->Valid());
    ASSERT_OK(iter0->status());
    ASSERT_FALSE(iter1->Valid());
    ASSERT_OK(iter1->status());
  }

  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
}

// A minimal MemTableRep with custom key storage, backed by a std::map keyed by
// internal key, to exercise the UseCustomKeyStorage() interface
// (AllocateValueForKey / GetWithEntryView / EntryView / Iterator::entry_view /
// IsKeyPinned, the validating calls, GetIteratorWithOptions and
// CreateMemTableRepWithOptions) and the MemTable plumbing for reps with custom
// key storage without depending on a production rep. Like a rep that rebuilds
// keys, it hands out keys that stay valid only until its iterator moves
// (unless the iterator was created with pin_keys) or the GetWithEntryView()
// callback returns, so a reader that keeps a key longer reads overwritten
// bytes.
namespace {
// Test-only counter: how many times the custom-key-storage read path
// (GetWithEntryView) ran.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<int> g_custom_key_storage_get_with_entry_view_calls{0};
// Test-only counter: how many entries the custom-key-storage write path
// (AllocateValueForKey) allocated.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<int> g_custom_key_storage_allocate_value_for_key_calls{0};
// Test-only counter: how many inserts used an insert hint.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<int> g_custom_key_storage_insert_with_hint_calls{0};
// Test-only: which validating calls ran (a bit per ValidatedCall), and
// whether they report an injected corruption.
enum ValidatedCall : int {
  kGetValidated = 1 << 0,
  kSeekValidated = 1 << 1,
  kNextValidated = 1 << 2,
  kPrevValidated = 1 << 3,
  kSeekToFirstValidated = 1 << 4,
  kSeekToLastValidated = 1 << 5,
};
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<int> g_custom_key_storage_validated_calls{0};
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<bool> g_custom_key_storage_inject_corruption{false};
// Test-only: how many entries the rep passed to MemTable's EntryView check
// (memtable_verify_per_key_checksum_on_seek).
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<int> g_custom_key_storage_entry_checks{0};
// Test-only: the MemTableRepOptions the factory last created a rep with.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<bool> g_custom_key_storage_paranoid{false};
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<uint32_t> g_custom_key_storage_protection_bytes{0};

Status ValidatedCallStatus(ValidatedCall call) {
  g_custom_key_storage_validated_calls.fetch_or(call);
  return g_custom_key_storage_inject_corruption.load()
             ? Status::Corruption("injected by CustomKeyStorageMapRep")
             : Status::OK();
}

class CustomKeyStorageMapRep;
// Test-only: the most recently created CustomKeyStorageMapRep, so a test can
// corrupt its stored entries.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<CustomKeyStorageMapRep*> g_last_custom_key_storage_rep{nullptr};

class CustomKeyStorageMapRep : public MemTableRep {
 public:
  // Orders internal keys with the user comparator directly (user key
  // ascending, then sequence number and type descending), since the passed-in
  // KeyComparator compares length-prefixed keys.
  // With use_default_get_with_entry_view, GetWithEntryView() is the MemTableRep
  // default, which reads through Iterator::entry_view().
  CustomKeyStorageMapRep(const MemTableRep::KeyComparator& cmp,
                         Allocator* allocator,
                         bool use_default_get_with_entry_view)
      : MemTableRep(allocator),
        ikc_(cmp.user_comparator()),
        entries_(KeyCmp{&ikc_}),
        use_default_get_with_entry_view_(use_default_get_with_entry_view) {
    g_last_custom_key_storage_rep.store(this);
  }

  ~CustomKeyStorageMapRep() override {
    CustomKeyStorageMapRep* self = this;
    g_last_custom_key_storage_rep.compare_exchange_strong(self, nullptr);
  }

  bool UseCustomKeyStorage() const override { return true; }

  size_t NumEntriesForTesting() const { return entries_.size(); }
  const MemTableRepIteratorOptions& last_iterator_options() const {
    return last_iterator_options_;
  }

  // Flips the first value byte of every stored entry (after the one-byte
  // varint32 value length), so the entry checksums no longer match.
  void CorruptStoredValuesForTesting() {
    for (auto& entry : entries_) {
      const_cast<char*>(entry.second)[1] ^= 0x01;
    }
  }

  KeyHandle AllocateValueForKey(const Slice& user_key, uint64_t packed_seq_type,
                                size_t encoded_value_len,
                                char** encoded_value_buf,
                                const char** stored_timestamp) override {
    g_custom_key_storage_allocate_value_for_key_calls.fetch_add(1);
    // The map's key strings may move, so keep the timestamp in the allocator.
    const size_t ts_sz = ikc_.user_comparator()->timestamp_size();
    *stored_timestamp = nullptr;
    if (ts_sz > 0) {
      char* ts = allocator_->Allocate(ts_sz);
      memcpy(ts, user_key.data() + user_key.size() - ts_sz, ts_sz);
      *stored_timestamp = ts;
    }
    pending_key_.assign(user_key.data(), user_key.size());
    PutFixed64(&pending_key_, packed_seq_type);
    char* buf = allocator_->Allocate(encoded_value_len);
    pending_encoded_value_ = buf;
    *encoded_value_buf = buf;
    return static_cast<KeyHandle>(buf);
  }

  void Insert(KeyHandle handle) override { InsertKey(handle); }

  bool InsertKeyWithHint(KeyHandle handle, void** /*hint*/) override {
    g_custom_key_storage_insert_with_hint_calls.fetch_add(1);
    return InsertKey(handle);
  }

  bool InsertKey(KeyHandle handle) override {
    assert(static_cast<char*>(handle) == pending_encoded_value_);
    (void)handle;
    // Keep the allocator buffer itself, as EntryView::encoded_value requires
    // (in-place updates rewrite it).
    entries_[pending_key_] = pending_encoded_value_;
    return true;
  }

  bool Contains(const char* key) const override {
    return entries_.count(GetLengthPrefixedSlice(key).ToString()) > 0;
  }

  void Get(const LookupKey& /*k*/, void* /*callback_args*/,
           bool (* /*callback_func*/)(void* arg, const char* entry)) override {
    assert(false);  // read through GetWithEntryView()
  }

  void GetWithEntryView(
      const LookupKey& k, void* callback_args,
      bool (*callback_func)(void* arg, const EntryView& entry)) override {
    g_custom_key_storage_get_with_entry_view_calls.fetch_add(1);
    if (use_default_get_with_entry_view_) {
      MemTableRep::GetWithEntryView(k, callback_args, callback_func);
      return;
    }
    const Slice user_key = k.user_key();
    std::string key_copy;
    for (Map::const_iterator it =
             entries_.lower_bound(k.internal_key().ToString());
         it != entries_.end() && SameUserKey(it->first, user_key); ++it) {
      key_copy = it->first;
      const bool keep_going =
          callback_func(callback_args, EntryView{Slice(key_copy), it->second});
      // The key is valid only during the callback.
      std::fill(key_copy.begin(), key_copy.end(), 'x');
      if (!keep_going) {
        break;
      }
    }
  }

  // Calls key_validation_callback on each version it offers.
  Status GetWithEntryViewAndValidate(
      const LookupKey& k, void* callback_args,
      bool (*callback_func)(void* arg, const EntryView& entry),
      bool allow_data_in_errors, bool /*detect_key_out_of_order*/,
      const EntryViewValidationCallback& key_validation_callback) override {
    Status s = ValidatedCallStatus(kGetValidated);
    const Slice user_key = k.user_key();
    for (Map::const_iterator it =
             entries_.lower_bound(k.internal_key().ToString());
         s.ok() && it != entries_.end() && SameUserKey(it->first, user_key);
         ++it) {
      const EntryView entry{Slice(it->first), it->second};
      if (key_validation_callback != nullptr) {
        g_custom_key_storage_entry_checks.fetch_add(1);
        s = key_validation_callback(entry, allow_data_in_errors);
      }
      if (s.ok() && !callback_func(callback_args, entry)) {
        break;
      }
    }
    return s;
  }

  size_t ApproximateMemoryUsage() override { return 0; }

  // Whether an internal key has user_key's user key, ignoring timestamps
  // (versions of a key may have any timestamp).
  bool SameUserKey(const std::string& internal_key,
                   const Slice& user_key) const {
    return ikc_.user_comparator()->EqualWithoutTimestamp(
        ExtractUserKey(internal_key), user_key);
  }

  MemTableRep::Iterator* GetIterator(Arena* arena) override {
    return GetIteratorWithOptions(arena, MemTableRepIteratorOptions{});
  }

  MemTableRep::Iterator* GetIteratorWithOptions(
      Arena* arena, const MemTableRepIteratorOptions& options) override {
    last_iterator_options_ = options;
    if (arena != nullptr) {
      void* mem = arena->AllocateAligned(sizeof(Iter));
      return new (mem) Iter(&entries_, options.pin_keys);
    }
    return new Iter(&entries_, options.pin_keys);
  }

 private:
  struct KeyCmp {
    const InternalKeyComparator* ikc;
    bool operator()(const std::string& a, const std::string& b) const {
      return ikc->Compare(a, b) < 0;
    }
  };
  // Internal key to the encoded value's buffer from AllocateValueForKey().
  using Map = std::map<std::string, const char*, KeyCmp>;

  class Iter : public MemTableRep::Iterator {
   public:
    Iter(const Map* m, bool pin_keys)
        : map_(m), it_(m->end()), pin_keys_(pin_keys) {}
    bool Valid() const override { return it_ != map_->end(); }
    const char* key() const override { return key_.data(); }
    EntryView entry_view() const override {
      return EntryView{key_, it_->second};
    }
    bool IsKeyPinned() const override { return pin_keys_; }
    void Next() override {
      ++it_;
      RebuildKey();
    }
    void Prev() override {
      if (it_ == map_->begin()) {
        it_ = map_->end();
      } else {
        --it_;
      }
      RebuildKey();
    }
    void Seek(const Slice& internal_key, const char* memtable_key) override {
      const Slice target = memtable_key != nullptr
                               ? GetLengthPrefixedSlice(memtable_key)
                               : internal_key;
      it_ = map_->lower_bound(target.ToString());
      RebuildKey();
    }
    void SeekForPrev(const Slice& internal_key,
                     const char* memtable_key) override {
      const Slice target = memtable_key != nullptr
                               ? GetLengthPrefixedSlice(memtable_key)
                               : internal_key;
      it_ = map_->lower_bound(target.ToString());
      if (!Valid()) {
        SeekToLast();
      } else if (it_->first != target.ToString()) {
        Prev();
      } else {
        RebuildKey();
      }
    }
    void SeekToFirst() override {
      it_ = map_->begin();
      RebuildKey();
    }
    void SeekToLast() override {
      it_ = map_->empty() ? map_->end() : std::prev(map_->end());
      RebuildKey();
    }
    // Each validating call makes the plain move, then reports an injected
    // corruption if a test asked for one.
    Status SeekWithEntryViewAndValidate(
        const Slice& internal_key, const char* memtable_key,
        bool allow_data_in_errors, bool /*detect_key_out_of_order*/,
        const EntryViewValidationCallback& key_validation_callback) override {
      Seek(internal_key, memtable_key);
      if (Valid() && key_validation_callback != nullptr) {
        g_custom_key_storage_entry_checks.fetch_add(1);
        Status s = key_validation_callback(entry_view(), allow_data_in_errors);
        if (!s.ok()) {
          it_ = map_->end();
          RebuildKey();
          return s;
        }
      }
      return AfterValidatedMove(kSeekValidated);
    }
    Status NextAndValidate(bool /*allow_data_in_errors*/) override {
      Next();
      return AfterValidatedMove(kNextValidated);
    }
    Status PrevAndValidate(bool /*allow_data_in_errors*/) override {
      Prev();
      return AfterValidatedMove(kPrevValidated);
    }
    Status SeekToFirstAndValidate(bool /*allow_data_in_errors*/) override {
      SeekToFirst();
      return AfterValidatedMove(kSeekToFirstValidated);
    }
    Status SeekToLastAndValidate(bool /*allow_data_in_errors*/) override {
      SeekToLast();
      return AfterValidatedMove(kSeekToLastValidated);
    }

   private:
    Status AfterValidatedMove(ValidatedCall call) {
      Status s = ValidatedCallStatus(call);
      if (!s.ok()) {
        it_ = map_->end();
        RebuildKey();
      }
      return s;
    }

    // Without pin_keys, overwrites the previous key in place, so a key from an
    // earlier position that a reader kept now reads the current key's bytes.
    // With pin_keys, keeps a copy of every key for the iterator's lifetime.
    void RebuildKey() {
      if (!Valid()) {
        key_ = Slice();
        return;
      }
      if (pin_keys_) {
        pinned_keys_.push_back(it_->first);
        key_ = pinned_keys_.back();
      } else {
        key_buf_.assign(it_->first);
        key_ = key_buf_;
      }
    }

    const Map* map_;
    Map::const_iterator it_;
    const bool pin_keys_;
    std::string key_buf_;
    std::deque<std::string> pinned_keys_;
    Slice key_;
  };

  // The settings of the most recently created iterator; std::map iterators
  // see later inserts, so tailing needs no handling.
  MemTableRepIteratorOptions last_iterator_options_;
  InternalKeyComparator ikc_;
  Map entries_;
  std::string pending_key_;
  char* pending_encoded_value_ = nullptr;
  bool use_default_get_with_entry_view_;
};

class CustomKeyStorageMapRepFactory : public MemTableRepFactory {
 public:
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* /*transform*/,
                                 Logger* /*logger*/) override {
    return new CustomKeyStorageMapRep(cmp, allocator,
                                      use_default_get_with_entry_view_);
  }
  MemTableRep* CreateMemTableRepWithOptions(
      const MemTableRep::KeyComparator& cmp, Allocator* allocator,
      const SliceTransform* transform, Logger* logger,
      uint32_t /*column_family_id*/,
      const MemTableRepOptions& rep_options) override {
    g_custom_key_storage_paranoid.store(rep_options.paranoid_memory_checks);
    g_custom_key_storage_protection_bytes.store(
        rep_options.protection_bytes_per_key);
    return CreateMemTableRep(cmp, allocator, transform, logger);
  }
  const char* Name() const override { return "CustomKeyStorageMapRepFactory"; }
  bool IsInsertConcurrentlySupported() const override {
    return report_concurrent_inserts_;
  }
  bool UseCustomKeyStorage() const override { return true; }

  // Breaks the contract that a factory with custom key storage reports no
  // concurrent insert support.
  bool report_concurrent_inserts_ = false;

 protected:
  bool use_default_get_with_entry_view_ = false;
};

// Its reps use the default MemTableRep::GetWithEntryView().
class CustomKeyStorageMapRepFactoryWithDefaultGetWithEntryView
    : public CustomKeyStorageMapRepFactory {
 public:
  CustomKeyStorageMapRepFactoryWithDefaultGetWithEntryView() {
    use_default_get_with_entry_view_ = true;
  }
  const char* Name() const override {
    return "CustomKeyStorageMapRepFactoryWithDefaultGetWithEntryView";
  }
};

// Writes Put("k", "value") in a batch with protection info, after flipping
// the batch's last byte (the value's last byte) once the info was computed.
Status WriteCorruptedProtectedPut(DB* db) {
  WriteBatch batch(/*reserved_bytes=*/0, /*max_bytes=*/0,
                   /*protection_bytes_per_key=*/8, /*default_cf_ts_sz=*/0);
  Status s = batch.Put("k", "value");
  if (!s.ok()) {
    return s;
  }
  const Slice contents = WriteBatchInternal::Contents(&batch);
  const_cast<char*>(contents.data())[contents.size() - 1] ^= 0x01;
  WriteOptions write_options;
  write_options.disableWAL = true;
  return db->Write(write_options, &batch);
}

// Options whose memtables use CustomKeyStorageMapRepFactory, single-writer as
// reps with custom key storage require, with the test rep's call counters
// reset.
Options CustomKeyStorageRepOptions(Options options) {
  options.memtable_factory = std::make_shared<CustomKeyStorageMapRepFactory>();
  options.allow_concurrent_memtable_write = false;
  g_custom_key_storage_get_with_entry_view_calls.store(0);
  g_custom_key_storage_allocate_value_for_key_calls.store(0);
  g_custom_key_storage_insert_with_hint_calls.store(0);
  g_custom_key_storage_validated_calls.store(0);
  g_custom_key_storage_inject_corruption.store(false);
  return options;
}
}  // namespace

// Expects every open that does not run DB::Open's validation, and
// UpdateManifestForFilesState(), to reject `options` with NotSupported.
void DBMemTableTest::AssertOpensWithoutWritesReject(const Options& options) {
  std::unique_ptr<DB> db;
  ASSERT_EQ(DB::OpenForReadOnly(options, dbname_, &db).code(),
            Status::kNotSupported);
  ASSERT_EQ(
      DB::OpenAsSecondary(options, dbname_, dbname_ + "_secondary", &db).code(),
      Status::kNotSupported);
  ASSERT_EQ(
      DB::OpenAsFollower(options, dbname_ + "_follower", dbname_, &db).code(),
      Status::kNotSupported);
  ASSERT_EQ(db, nullptr);
  ASSERT_EQ(RepairDB(dbname_, options).code(), Status::kNotSupported);
  ASSERT_EQ(experimental::UpdateManifestForFilesState(
                options, dbname_, {{kDefaultColumnFamilyName, options}})
                .code(),
            Status::kNotSupported);
}

TEST_F(DBMemTableTest, CustomKeyStorageRoundTrip) {
  // Also with the default MemTableRep::GetWithEntryView().
  const std::shared_ptr<MemTableRepFactory> factories[] = {
      std::make_shared<CustomKeyStorageMapRepFactory>(),
      std::make_shared<
          CustomKeyStorageMapRepFactoryWithDefaultGetWithEntryView>()};
  for (const auto& factory : factories) {
    SCOPED_TRACE(factory->Name());
    Options options = CustomKeyStorageRepOptions(CurrentOptions());
    options.memtable_factory = factory;
    // Exercise VerifyEntryChecksum(EntryView) on the custom-key-storage read
    // path.
    options.memtable_protection_bytes_per_key = 8;
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    DestroyAndReopen(options);

    ASSERT_OK(Put("b", "vb1"));
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Put("c", "vc"));
    ASSERT_OK(Put("b", "vb2"));  // overwrite; newest version wins
    // A point read of "b" must go past the Merge to the Put below it.
    ASSERT_OK(Merge("b", "m"));

    ASSERT_EQ("va", Get("a"));
    ASSERT_EQ("vb2,m", Get("b"));
    ASSERT_EQ("vc", Get("c"));
    // The custom-key-storage write and read paths were actually used.
    ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);
    ASSERT_GT(g_custom_key_storage_get_with_entry_view_calls.load(), 0);

    // Scans in both directions return keys in order through the EntryView
    // path.
    ASSERT_EQ("(a->va)(b->vb2,m)(c->vc)", Contents());

    // DB-level SeekForPrev() reaches the rep as Seek() then Prev(), so the
    // rep's own SeekForPrev() is not exercised.
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->SeekForPrev("bb");
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ("b", it->key().ToString());
    it.reset();

    // Flush reads the memtable through unpinned keys (IsKeyPinned()==false).
    ASSERT_OK(Flush());
    ASSERT_EQ("vb2,m", Get("b"));
  }
}

TEST_F(DBMemTableTest, CustomKeyStorageRangeDeletion) {
  // Range deletions go to range_del_table_, a skip list, even when the
  // point-key rep uses custom key storage; reads combine the two.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb1"));
  ASSERT_OK(Put("c", "vc"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "c"));
  ASSERT_OK(Put("b", "vb2"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);

  auto check = [&]() {
    ASSERT_EQ("NOT_FOUND", Get("a"));
    ASSERT_EQ("vb2", Get("b"));
    ASSERT_EQ("vc", Get("c"));
    ASSERT_EQ("(b->vb2)(c->vc)", Contents());
  };
  check();
  ASSERT_OK(Flush());
  check();
}

TEST_F(DBMemTableTest, CustomKeyStoragePinDataPinsKeys) {
  // The rep rebuilds each key into one buffer when its iterator moves. With
  // pin_data, MemTable asks it to pin keys, so every key a DB iterator returns
  // stays valid until the iterator is destroyed. Without pin_data, keys are not
  // pinned and DBIter copies each one.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  DestroyAndReopen(options);

  std::vector<std::string> expected;
  for (int i = 0; i < 50; ++i) {
    expected.push_back(Key(i));
    ASSERT_OK(Put(expected.back(), "v"));
  }

  for (bool pin_data : {false, true}) {
    SCOPED_TRACE("pin_data=" + std::to_string(pin_data));
    ReadOptions read_options;
    read_options.pin_data = pin_data;
    std::unique_ptr<Iterator> it(db_->NewIterator(read_options));
    std::vector<Slice> kept;
    std::vector<std::string> copied;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      std::string pinned;
      ASSERT_OK(it->GetProperty("rocksdb.iterator.is-key-pinned", &pinned));
      ASSERT_EQ(pin_data ? "1" : "0", pinned);
      kept.push_back(it->key());
      copied.push_back(it->key().ToString());
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(expected, copied);
    if (pin_data) {
      std::vector<std::string> from_kept;
      for (const Slice& key : kept) {
        from_kept.push_back(key.ToString());
      }
      ASSERT_EQ(expected, from_kept);
    }
  }
}

TEST_F(DBMemTableTest, CustomKeyStorageIteratorGetsReadOptions) {
  // MemTable creates the rep iterator with ReadOptions::pin_data and
  // ReadOptions::tailing, and a tailing iterator's Next() returns entries
  // inserted after it was positioned.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "va"));
  CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
  ASSERT_NE(rep, nullptr);

  for (const bool pin_data : {false, true}) {
    for (const bool tailing : {false, true}) {
      SCOPED_TRACE(std::to_string(pin_data) + "/" + std::to_string(tailing));
      ReadOptions read_options;
      read_options.pin_data = pin_data;
      read_options.tailing = tailing;
      std::unique_ptr<Iterator> it(db_->NewIterator(read_options));
      it->SeekToFirst();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(rep->last_iterator_options().pin_keys, pin_data);
      ASSERT_EQ(rep->last_iterator_options().tailing, tailing);
    }
  }

  ReadOptions read_options;
  read_options.tailing = true;
  std::unique_ptr<Iterator> it(db_->NewIterator(read_options));
  it->Seek("a");
  ASSERT_TRUE(it->Valid());
  ASSERT_OK(Put("b", "vb"));
  it->Next();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ("b", it->key().ToString());
  ASSERT_OK(it->status());
}

TEST_F(DBMemTableTest, CustomKeyStorageDetectsCorruptionThroughEntryView) {
  // With memtable_protection_bytes_per_key, MemTable verifies each entry's
  // checksum against the rep's stored key and encoded value (the EntryView
  // overload of VerifyEntryChecksum), on point reads and when an iterator
  // moves.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.memtable_protection_bytes_per_key = 8;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb"));
  CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
  ASSERT_NE(nullptr, rep);
  rep->CorruptStoredValuesForTesting();

  std::string value;
  ASSERT_EQ(Status::kCorruption, db_->Get(ReadOptions(), "a", &value).code());
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
  it->SeekToFirst();
  ASSERT_FALSE(it->Valid());
  ASSERT_EQ(Status::kCorruption, it->status().code());
}

TEST_F(DBMemTableTest, CustomKeyStorageReadsMergeOnBlobDirectWriteValue) {
  // With blob direct write, the memtable holds a blob reference as the base
  // value of a merge until a flush. Reads fetch the base value from the blob
  // file, taking the reference from the entry's encoded value, which a rep with
  // custom key storage stores apart from the key.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.min_blob_size = 32;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  // At least min_blob_size, so direct write stores it in a blob file.
  const std::string base_value(96, 'b');
  ASSERT_OK(Put("key", base_value));
  ASSERT_OK(Merge("key", "op"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);

  ASSERT_EQ(base_value + ",op", Get("key"));

  std::vector<PinnableSlice> operands(2);
  GetMergeOperandsOptions merge_operands_options;
  merge_operands_options.expected_max_number_of_operands = 2;
  int number_of_operands = 0;
  ASSERT_OK(db_->GetMergeOperands(
      ReadOptions(), db_->DefaultColumnFamily(), "key", operands.data(),
      &merge_operands_options, &number_of_operands));
  ASSERT_EQ(2, number_of_operands);
  ASSERT_EQ(base_value, operands[0].ToString());
  ASSERT_EQ("op", operands[1].ToString());
}

TEST_F(DBMemTableTest, CustomKeyStorageRejectsUnsupportedOptions) {
  // A rep with custom key storage cannot serve MemPurge, so opening, creating
  // a column family or changing the option to it fails with NotSupported.
  const Options base = CustomKeyStorageRepOptions(CurrentOptions());
  DestroyAndReopen(base);
  Options mempurge = base;
  mempurge.experimental_mempurge_threshold = 1.0;
  ASSERT_EQ(TryReopen(mempurge).code(), Status::kNotSupported);

  Reopen(base);
  ColumnFamilyHandle* handle = nullptr;
  ASSERT_EQ(db_->CreateColumnFamily(ColumnFamilyOptions(mempurge),
                                    "unsupported", &handle)
                .code(),
            Status::kNotSupported);
  ASSERT_EQ(handle, nullptr);
  ASSERT_EQ(
      db_->SetOptions({{"experimental_mempurge_threshold", "1.0"}}).code(),
      Status::kNotSupported);
  // Rejected changes leave the options as they were.
  const Options current = db_->GetOptions();
  ASSERT_EQ(current.experimental_mempurge_threshold, 0.0);
  // The memtable still uses the rep.
  ASSERT_OK(Put("k", "v"));
  ASSERT_EQ("v", Get("k"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);

  // DB::Open rejects concurrent writes with InvalidArgument.
  Options concurrent = base;
  concurrent.allow_concurrent_memtable_write = true;
  ASSERT_EQ(TryReopen(concurrent).code(), Status::kInvalidArgument);

  // A factory that also reports concurrent insert support is rejected, even
  // with allow_concurrent_memtable_write = false.
  auto factory = std::make_shared<CustomKeyStorageMapRepFactory>();
  factory->report_concurrent_inserts_ = true;
  Options misreporting = base;
  misreporting.memtable_factory = factory;
  ASSERT_EQ(TryReopen(misreporting).code(), Status::kInvalidArgument);
}

TEST_F(DBMemTableTest, CustomKeyStorageRejectsUnsupportedOptionsWithoutWrites) {
  // Opens that do not run DB::Open's validation also build memtables (to
  // replay the WAL), so they reject the same settings.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  // Keep the write in the WAL, so the opens below replay it into a memtable.
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "v"));
  Close();

  Options unsupported = options;
  unsupported.experimental_mempurge_threshold = 1.0;
  AssertOpensWithoutWritesReject(unsupported);

  // These opens replay the WAL on one thread, so they accept
  // allow_concurrent_memtable_write (true by default), and the replayed
  // memtable uses the rep.
  Options read_only = options;
  read_only.allow_concurrent_memtable_write = true;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::OpenForReadOnly(read_only, dbname_, &db));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "k", &value));
  ASSERT_EQ("v", value);
  ASSERT_GT(g_custom_key_storage_get_with_entry_view_calls.load(), 0);
}

TEST_F(DBMemTableTest, OpensWithoutWritesValidateMemTableFactory) {
  // The read-only, secondary and follower opens, RepairDB and
  // UpdateManifestForFilesState() run each memtable factory's
  // ValidateOptions(), as DB::Open does, for any factory.
  Options options = CurrentOptions();
  options.memtable_factory.reset(NewSortedHashRepFactory(16));
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "v"));
  Close();

  Options unsupported = options;
  unsupported.paranoid_memory_checks = true;
  AssertOpensWithoutWritesReject(unsupported);

  // The overloads that take column family descriptors check each column
  // family, not only the default one.
  const std::vector<ColumnFamilyDescriptor> column_families = {
      {kDefaultColumnFamilyName, options}, {"cf1", unsupported}};
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<DB> multi_cf_db;
  ASSERT_EQ(DB::OpenForReadOnly(options, dbname_, column_families, &handles,
                                &multi_cf_db)
                .code(),
            Status::kNotSupported);
  ASSERT_EQ(multi_cf_db, nullptr);
  ASSERT_EQ(RepairDB(dbname_, options, column_families).code(),
            Status::kNotSupported);

  // A fully compacted DB opened read-only (max_open_files = -1, no merge
  // operator, no WAL) takes the CompactedDBImpl path, which also builds a
  // memtable.
  Options compacted = CustomKeyStorageRepOptions(CurrentOptions());
  compacted.max_open_files = -1;
  compacted.merge_operator.reset();
  DestroyAndReopen(compacted);
  ASSERT_OK(Put("k", "v"));
  ASSERT_OK(Flush());
  Close();
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::OpenForReadOnly(compacted, dbname_, &db));
  db.reset();
  compacted.experimental_mempurge_threshold = 1.0;
  ASSERT_EQ(DB::OpenForReadOnly(compacted, dbname_, &db).code(),
            Status::kNotSupported);
  ASSERT_EQ(db, nullptr);
}

TEST_F(DBMemTableTest, CustomKeyStorageParanoidChecksUseValidatingCalls) {
  // With paranoid_memory_checks, reads and flushes go through the rep's
  // validating calls, including SeekToFirst() and SeekToLast(); without it,
  // through the plain ones.
  constexpr int kAllCalls = kGetValidated | kSeekValidated | kNextValidated |
                            kPrevValidated | kSeekToFirstValidated |
                            kSeekToLastValidated;
  for (const bool paranoid : {true, false}) {
    SCOPED_TRACE(paranoid ? "paranoid" : "not paranoid");
    Options options = CustomKeyStorageRepOptions(CurrentOptions());
    options.paranoid_memory_checks = paranoid;
    DestroyAndReopen(options);
    for (const char* k : {"a", "b", "c"}) {
      ASSERT_OK(Put(k, std::string("v") + k));
    }

    ASSERT_EQ("vb", Get("b"));
    {
      std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
      it->SeekToFirst();
      it->Next();
      ASSERT_EQ("b", it->key().ToString());
      it->SeekToLast();
      it->Prev();
      ASSERT_EQ("b", it->key().ToString());
      it->Seek("b");
      ASSERT_EQ("b", it->key().ToString());
      it->SeekForPrev("b");
      ASSERT_EQ("b", it->key().ToString());
      ASSERT_OK(it->status());
    }
    ASSERT_EQ(g_custom_key_storage_validated_calls.load(),
              paranoid ? kAllCalls : 0);

    // A flush reads the memtable with SeekToFirst() and Next().
    g_custom_key_storage_validated_calls.store(0);
    ASSERT_OK(Flush());
    ASSERT_EQ(g_custom_key_storage_validated_calls.load(),
              paranoid ? (kSeekToFirstValidated | kNextValidated) : 0);
    ASSERT_EQ("vb", Get("b"));
  }
}

TEST_F(DBMemTableTest, CustomKeyStorageParanoidChecksReportCorruption) {
  // A Corruption from the rep's validating calls fails the read or flush.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.paranoid_memory_checks = true;
  DestroyAndReopen(options);
  for (const char* k : {"a", "b", "c"}) {
    ASSERT_OK(Put(k, "v"));
  }

  g_custom_key_storage_inject_corruption.store(true);
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kCorruption);
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
  const std::vector<std::function<void()>> seeks = {
      [&] { it->SeekToFirst(); }, [&] { it->SeekToLast(); },
      [&] { it->Seek("b"); }, [&] { it->SeekForPrev("b"); }};
  for (const auto& seek : seeks) {
    seek();
    ASSERT_FALSE(it->Valid());
    ASSERT_EQ(it->status().code(), Status::kCorruption);
  }
  for (const bool forward : {true, false}) {
    g_custom_key_storage_inject_corruption.store(false);
    it->Seek("b");
    ASSERT_TRUE(it->Valid());
    g_custom_key_storage_inject_corruption.store(true);
    if (forward) {
      it->Next();
    } else {
      it->Prev();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_EQ(it->status().code(), Status::kCorruption);
  }
  it.reset();
  ASSERT_EQ(Flush().code(), Status::kCorruption);
}

TEST_F(DBMemTableTest, CustomKeyStorageVerifiesChecksumOnSeek) {
  // memtable_verify_per_key_checksum_on_seek hands the rep MemTable's checksum
  // check as an EntryView callback, for point reads and seeks; a failing check
  // fails the read.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.memtable_protection_bytes_per_key = 8;
  options.memtable_verify_per_key_checksum_on_seek = true;
  DestroyAndReopen(options);
  for (const char* k : {"a", "b", "c"}) {
    ASSERT_OK(Put(k, std::string("v") + k));
  }
  g_custom_key_storage_entry_checks.store(0);
  ASSERT_EQ("vb", Get("b"));
  const int after_get = g_custom_key_storage_entry_checks.load();
  ASSERT_GT(after_get, 0);
  {
    std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
    it->Seek("b");
    ASSERT_EQ("b", it->key().ToString());
    it->SeekForPrev("b");
    ASSERT_EQ("b", it->key().ToString());
    ASSERT_OK(it->status());
  }
  ASSERT_GT(g_custom_key_storage_entry_checks.load(), after_get);
  ASSERT_EQ(g_custom_key_storage_validated_calls.load(),
            kGetValidated | kSeekValidated);

  CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
  ASSERT_NE(rep, nullptr);
  rep->CorruptStoredValuesForTesting();
  std::string value;
  ASSERT_EQ(db_->Get(ReadOptions(), "b", &value).code(), Status::kCorruption);
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
  it->Seek("b");
  ASSERT_FALSE(it->Valid());
  ASSERT_EQ(it->status().code(), Status::kCorruption);
}

TEST_F(DBMemTableTest, CustomKeyStorageFactoryGetsRepOptions) {
  // The factory learns each memtable's paranoid_memory_checks and
  // memtable_protection_bytes_per_key, which can change between memtables.
  for (const bool paranoid : {false, true}) {
    for (const uint32_t bytes : {0u, 8u}) {
      SCOPED_TRACE(std::to_string(paranoid) + "/" + std::to_string(bytes));
      Options options = CustomKeyStorageRepOptions(CurrentOptions());
      options.paranoid_memory_checks = paranoid;
      options.memtable_protection_bytes_per_key = bytes;
      DestroyAndReopen(options);
      ASSERT_EQ(g_custom_key_storage_paranoid.load(), paranoid);
      ASSERT_EQ(g_custom_key_storage_protection_bytes.load(), bytes);

      ASSERT_OK(db_->SetOptions(
          {{"paranoid_memory_checks", paranoid ? "false" : "true"}}));
      ASSERT_OK(Put("k", "v"));
      ASSERT_OK(Flush());
      ASSERT_EQ(g_custom_key_storage_paranoid.load(), !paranoid);
      ASSERT_EQ("v", Get("k"));
    }
  }
}

TEST_F(DBMemTableTest, CustomKeyStorageInPlaceUpdates) {
  // With inplace_update_support, MemTable rewrites a value that fits in the
  // old one's space inside the rep's encoded value buffer, keeping the old
  // sequence number, and adds an entry otherwise.
  for (const uint32_t protection_bytes : {0u, 8u}) {
    SCOPED_TRACE(protection_bytes);
    Options options = CustomKeyStorageRepOptions(CurrentOptions());
    options.inplace_update_support = true;
    options.memtable_protection_bytes_per_key = protection_bytes;
    DestroyAndReopen(options);
    CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
    ASSERT_NE(rep, nullptr);

    // 128 bytes take a 2-byte length; 127 bytes, 1 byte, so the value moves.
    ASSERT_OK(Put("k", std::string(128, 'a')));
    const SequenceNumber first_seq = db_->GetLatestSequenceNumber();
    ASSERT_OK(Put("k", std::string(127, 'b')));
    ASSERT_OK(Put("k", "short"));
    ASSERT_EQ(rep->NumEntriesForTesting(), size_t{1});
    ASSERT_EQ("short", Get("k"));
    std::vector<KeyVersion> versions;
    ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(),
                                std::numeric_limits<size_t>::max(), &versions));
    ASSERT_EQ(versions.size(), size_t{1});
    ASSERT_EQ(versions[0].value, "short");
    ASSERT_EQ(versions[0].sequence, first_seq);

    // A larger value does not fit, so it is a new entry.
    ASSERT_OK(Put("k", "a longer value"));
    ASSERT_EQ(rep->NumEntriesForTesting(), size_t{2});
    ASSERT_EQ("a longer value", Get("k"));

    // A value a range tombstone in this memtable deletes is not updated in
    // place (the entry would stay deleted).
    ASSERT_OK(Put("r", "value"));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), "r", "s"));
    ASSERT_OK(Put("r", "v"));
    ASSERT_EQ("v", Get("r"));

    ASSERT_OK(Flush());
    ASSERT_EQ("a longer value", Get("k"));
    ASSERT_EQ("v", Get("r"));
  }
}

TEST_F(DBMemTableTest, CustomKeyStorageInPlaceUpdateCallback) {
  // inplace_callback edits the value in place (shrinking it), asks for a new
  // entry, or makes no change, for a rep with custom key storage too.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.inplace_update_support = true;
  options.memtable_protection_bytes_per_key = 8;
  options.inplace_callback =
      [](char* existing_value, uint32_t* existing_value_size, Slice delta_value,
         std::string* merged_value) -> UpdateStatus {
    if (existing_value == nullptr) {
      merged_value->assign(delta_value.data(), delta_value.size());
      return UpdateStatus::UPDATED;
    }
    if (delta_value == "shrink") {
      *existing_value_size = 1;
      existing_value[0] = 's';
      return UpdateStatus::UPDATED_INPLACE;
    }
    if (delta_value == "grow") {
      merged_value->assign(existing_value, *existing_value_size);
      merged_value->append("-grown");
      return UpdateStatus::UPDATED;
    }
    return UpdateStatus::UPDATE_FAILED;
  };
  DestroyAndReopen(options);
  CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
  ASSERT_NE(rep, nullptr);

  ASSERT_OK(Put("k", std::string(200, 'x')));
  ASSERT_OK(Put("k", "shrink"));
  ASSERT_EQ("s", Get("k"));
  ASSERT_EQ(rep->NumEntriesForTesting(), size_t{1});
  ASSERT_OK(Put("k", "grow"));
  ASSERT_EQ("s-grown", Get("k"));
  ASSERT_EQ(rep->NumEntriesForTesting(), size_t{2});
  ASSERT_OK(Put("k", "unchanged"));
  ASSERT_EQ("s-grown", Get("k"));
  ASSERT_EQ(rep->NumEntriesForTesting(), size_t{2});
}

TEST_F(DBMemTableTest, CustomKeyStorageInPlaceUpdateChecksWriteProtection) {
  // The write's protection info is checked against the updated entry: a
  // batch corrupted after the protection info was computed fails the write.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.inplace_update_support = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", "value1"));

  ASSERT_EQ(Status::kCorruption, WriteCorruptedProtectedPut(db_.get()).code());
}

TEST_F(DBMemTableTest, CustomKeyStorageUserTimestamps) {
  // With user-defined timestamps, MemTable tracks its newest timestamp through
  // the copy the rep keeps (AllocateValueForKey()'s stored_timestamp), not the
  // caller's key buffer, which is freed after each write.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  options.persist_user_defined_timestamps = false;
  options.allow_concurrent_memtable_write = false;
  DestroyAndReopen(options);
  auto ts = [](uint64_t v) {
    std::string s;
    PutFixed64(&s, v);
    return s;
  };
  // Separate writes, so each WriteBatch buffer is freed before the next.
  ASSERT_OK(db_->Put(WriteOptions(), "k", ts(10), "v10"));
  ASSERT_OK(db_->Put(WriteOptions(), "k", ts(30), "v30"));
  ASSERT_OK(db_->Put(WriteOptions(), "j", ts(20), "j20"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);

  std::string newest;
  ASSERT_OK(
      db_->GetNewestUserDefinedTimestamp(db_->DefaultColumnFamily(), &newest));
  ASSERT_EQ(newest, ts(30));

  for (const auto& [read_ts, expected] :
       std::vector<std::pair<uint64_t, std::string>>{
           {5, "NOT_FOUND"}, {10, "v10"}, {29, "v10"}, {30, "v30"}}) {
    SCOPED_TRACE(read_ts);
    const std::string read_ts_str = ts(read_ts);
    Slice read_ts_slice(read_ts_str);
    ReadOptions ro;
    ro.timestamp = &read_ts_slice;
    std::string value;
    Status s = db_->Get(ro, "k", &value);
    ASSERT_EQ(s.ok() ? value : "NOT_FOUND", expected);
  }

  // Without persisted timestamps, flushes (also the one during recovery) read
  // the memtable through a timestamp-stripping iterator, which must read the
  // rep's keys through entry_view() too.
  auto get_latest = [&](const std::string& key) {
    const std::string max_ts = ts(std::numeric_limits<uint64_t>::max());
    Slice max_ts_slice(max_ts);
    ReadOptions ro;
    ro.timestamp = &max_ts_slice;
    std::string value;
    Status s = db_->Get(ro, key, &value);
    return s.ok() ? value : s.ToString();
  };
  ASSERT_OK(Flush());
  ASSERT_EQ(get_latest("k"), "v30");
  ASSERT_EQ(get_latest("j"), "j20");
  ASSERT_OK(db_->Put(WriteOptions(), "m", ts(40), "m40"));
  Reopen(options);
  ASSERT_EQ(get_latest("m"), "m40");
  ASSERT_EQ(get_latest("k"), "v30");
}

TEST_F(DBMemTableTest, CustomKeyStorageSkipsBatchedMultiGet) {
  // The batched memtable lookup reads encoded entries, so MemTable::MultiGet
  // must look up keys of a rep with custom key storage one at a time (through
  // GetWithEntryView).
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.memtable_batch_lookup_optimization = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("b", "vb1"));
  ASSERT_OK(Put("b", "vb2"));
  ASSERT_OK(Put("c", "vc"));
  g_custom_key_storage_get_with_entry_view_calls.store(0);
  ASSERT_EQ(MultiGet({"a", "b", "c", "d"}),
            std::vector<std::string>({"va", "vb2", "vc", "NOT_FOUND"}));
  ASSERT_GT(g_custom_key_storage_get_with_entry_view_calls.load(), 0);
}

TEST_F(DBMemTableTest, CustomKeyStorageSkipsInsertHints) {
  // A custom-key-storage rep's key_slice aliases the caller's key buffer, so
  // MemTable must not store its prefix in insert_hints_ (it would dangle after
  // the write): with an insert-hint prefix extractor, every insert goes through
  // InsertKey().
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.memtable_insert_with_hint_prefix_extractor.reset(
      NewFixedPrefixTransform(1));
  DestroyAndReopen(options);

  ASSERT_OK(Put("a1", "v1"));
  ASSERT_OK(Put("a2", "v2"));
  ASSERT_OK(Put("b1", "v3"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);
  ASSERT_EQ(0, g_custom_key_storage_insert_with_hint_calls.load());
  ASSERT_EQ("v1", Get("a1"));
  ASSERT_EQ("v2", Get("a2"));
  ASSERT_EQ("v3", Get("b1"));
}

TEST_F(DBMemTableTest, CustomKeyStorageAbandonsHandleOnProtectionFailure) {
  // When the write's protection check fails, MemTable::Add returns before
  // Insert*(), abandoning the handle from AllocateValueForKey(): the entry
  // never becomes visible.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  DestroyAndReopen(options);

  ASSERT_EQ(Status::kCorruption, WriteCorruptedProtectedPut(db_.get()).code());
  // The custom-key-storage write path ran (AllocateValueForKey) before the
  // check failed, and the handle never reached the rep.
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);
  CustomKeyStorageMapRep* rep = g_last_custom_key_storage_rep.load();
  ASSERT_NE(nullptr, rep);
  ASSERT_EQ(0, rep->NumEntriesForTesting());

  ASSERT_EQ("NOT_FOUND", Get("k"));
  std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions()));
  it->SeekToFirst();
  ASSERT_FALSE(it->Valid());
  ASSERT_OK(it->status());
}

TEST_F(DBMemTableTest, CustomKeyStorageCountsSuccessiveMerges) {
  // With max_successive_merges = 2, the third Merge finds two merge operands
  // in the memtable (MemTable::CountSuccessiveMergeEntries, which reads keys
  // through Iterator::entry_view() for a rep with custom key storage) and
  // writes the merged value instead of another operand.
  Options options = CustomKeyStorageRepOptions(CurrentOptions());
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.max_successive_merges = 2;
  DestroyAndReopen(options);

  ASSERT_OK(Merge("k", "a"));
  ASSERT_OK(Merge("k", "b"));
  ASSERT_OK(Merge("k", "c"));
  ASSERT_GT(g_custom_key_storage_allocate_value_for_key_calls.load(), 0);
  ASSERT_EQ("a,b,c", Get("k"));
  // Newest first: the merged value, then the two earlier operands.
  ASSERT_EQ("[ a,b,c, b, a ]", AllEntriesFor("k"));
}

TEST_F(DBMemTableTest, DefaultGetWithEntryViewDecodesEncodedEntries) {
  // The default GetWithEntryView() reads through the default
  // Iterator::entry_view(), which decodes the encoded entry that key() points
  // to, and offers every version of the key while the callback returns true.
  InternalKeyComparator ikc(BytewiseComparator());
  MemTable::KeyComparator cmp(ikc);
  Arena arena;
  std::unique_ptr<MemTableRep> rep(SkipListFactory().CreateMemTableRep(
      cmp, &arena, /*transform=*/nullptr, /*logger=*/nullptr));
  using Entries = std::vector<std::pair<std::string, std::string>>;
  Entries expected;
  for (const SequenceNumber seq : {SequenceNumber{5}, SequenceNumber{6}}) {
    const std::string internal_key =
        InternalKey("k", seq, kTypeValue).Encode().ToString();
    const std::string value = "v" + std::to_string(seq);
    std::string encoded;
    PutLengthPrefixedSlice(&encoded, internal_key);
    PutLengthPrefixedSlice(&encoded, value);
    char* buf = nullptr;
    KeyHandle handle = rep->Allocate(encoded.size(), &buf);
    memcpy(buf, encoded.data(), encoded.size());
    rep->Insert(handle);
    // Newest first.
    expected.insert(expected.begin(), {internal_key, value});
  }

  Entries seen;
  rep->GetWithEntryView(
      LookupKey("k", kMaxSequenceNumber), &seen,
      [](void* arg, const MemTableRep::EntryView& entry) {
        static_cast<Entries*>(arg)->emplace_back(
            entry.internal_key.ToString(),
            GetLengthPrefixedSlice(entry.encoded_value).ToString());
        return true;
      });
  ASSERT_EQ(expected, seen);
}

// The MemTableRep key comparator exposes the wrapped user comparator so a rep
// can check it was given a comparator it supports.
TEST_F(DBMemTableTest, KeyComparatorExposesUserComparator) {
  InternalKeyComparator ikc(BytewiseComparator());
  MemTable::KeyComparator cmp(ikc);
  const MemTableRep::KeyComparator& base = cmp;
  ASSERT_EQ(base.user_comparator(), BytewiseComparator());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
