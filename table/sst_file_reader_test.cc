// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/sst_file_reader.h"

#include <atomic>
#include <cinttypes>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

#include "db/db_test_util.h"
#include "db/dbformat.h"
#include "env/composite_env_wrapper.h"
#include "file/random_access_file_reader.h"
#include "options/cf_options.h"
#include "port/stack_trace.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/listener.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/types_util.h"
#include "rocksdb/wide_columns.h"
#include "table/block_based/block.h"
#include "table/block_based/block_based_table_factory.h"
#include "table/block_based/block_cache.h"
#include "table/block_based/flush_block_policy_impl.h"
#include "table/embedded_blob_sst.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "table/meta_blocks.h"
#include "table/multiget_context.h"
#include "table/sst_file_writer_collectors.h"
#include "table/table_reader.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/compression.h"
#include "util/defer.h"
#include "utilities/merge_operators.h"
#include "utilities/trie_index/trie_index_factory.h"

#if USE_COROUTINES
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Task.h"
#include "folly/executors/IOThreadPoolExecutor.h"
#include "folly/io/async/Liburing.h"  // FOLLY_HAS_LIBURING
#if FOLLY_HAS_LIBURING
#include "folly/io/async/IoUringBackend.h"
#endif  // FOLLY_HAS_LIBURING
#include "rocksdb/coro_db.h"
#endif

namespace ROCKSDB_NAMESPACE {

std::string EncodeAsString(uint64_t v) {
  char buf[16];
  snprintf(buf, sizeof(buf), "%08" PRIu64, v);
  return std::string(buf);
}

std::string EncodeAsUint64(uint64_t v) {
  std::string dst;
  PutFixed64(&dst, v);
  return dst;
}

class SstFileReaderTest : public testing::Test {
 public:
  SstFileReaderTest() {
    options_.merge_operator = MergeOperators::CreateUInt64AddOperator();
    sst_name_ = test::PerThreadDBPath("sst_file");

    Env* base_env = Env::Default();
    EXPECT_OK(
        test::CreateEnvFromSystem(ConfigOptions(), &base_env, &env_guard_));
    EXPECT_NE(nullptr, base_env);
    env_ = base_env;
    options_.env = env_;
    options_.read_io_executor_threads = 1;
  }

  ~SstFileReaderTest() override {
    if (env_->FileExists(sst_name_).ok()) {
      EXPECT_OK(env_->DeleteFile(sst_name_));
    }
  }

  void CreateFile(const std::string& file_name,
                  const std::vector<std::string>& keys) {
    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.Open(file_name));
    for (size_t i = 0; i + 2 < keys.size(); i += 3) {
      ASSERT_OK(writer.Put(keys[i], keys[i]));
      ASSERT_OK(writer.Merge(keys[i + 1], EncodeAsUint64(i + 1)));
      ASSERT_OK(writer.Delete(keys[i + 2]));
    }
    ASSERT_OK(writer.Finish());
  }

  void CheckFile(const std::string& file_name,
                 const std::vector<std::string>& keys,
                 bool check_global_seqno = false) {
    ReadOptions ropts;
    SstFileReader reader(options_);
    ASSERT_OK(reader.Open(file_name));
    ASSERT_OK(reader.VerifyChecksum());
    std::unique_ptr<Iterator> iter(reader.NewIterator(ropts));
    iter->SeekToFirst();
    for (size_t i = 0; i + 2 < keys.size(); i += 3) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().compare(keys[i]), 0);
      ASSERT_EQ(iter->value().compare(keys[i]), 0);
      iter->Next();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().compare(keys[i + 1]), 0);
      ASSERT_EQ(iter->value().compare(EncodeAsUint64(i + 1)), 0);
      iter->Next();
    }
    ASSERT_FALSE(iter->Valid());
    if (check_global_seqno) {
      auto properties = reader.GetTableProperties();
      ASSERT_TRUE(properties);
      std::string hostname;
      ASSERT_OK(env_->GetHostNameString(&hostname));
      ASSERT_EQ(properties->db_host_id, hostname);
      auto& user_properties = properties->user_collected_properties;
      ASSERT_TRUE(
          user_properties.count(ExternalSstFilePropertyNames::kGlobalSeqno));
    }
  }

  void CreateFileAndCheck(const std::vector<std::string>& keys) {
    CreateFile(sst_name_, keys);
    CheckFile(sst_name_, keys);
  }

  void GetEmbeddedBlobStats(SstFileReader* reader, EmbeddedBlobStats* stats) {
    ASSERT_NE(reader, nullptr);
    ASSERT_NE(stats, nullptr);

    std::shared_ptr<const TableProperties> properties =
        reader->GetTableProperties();
    ASSERT_NE(properties, nullptr);
    const auto& user_properties = properties->user_collected_properties;
    auto stats_iter = user_properties.find(kEmbeddedBlobSstStatsPropertyName);
    ASSERT_NE(stats_iter, user_properties.end());
    ASSERT_OK(DecodeEmbeddedBlobStats(Slice(stats_iter->second), stats));
  }

  void ReadFileBytes(const std::string& file_name, uint64_t offset, size_t size,
                     std::string* bytes) {
    ASSERT_NE(bytes, nullptr);

    std::unique_ptr<FSRandomAccessFile> file;
    ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
        file_name, FileOptions(), &file, nullptr));
    std::unique_ptr<RandomAccessFileReader> file_reader;
    file_reader.reset(new RandomAccessFileReader(std::move(file), file_name));

    std::string scratch(size, '\0');
    Slice result;
    ASSERT_OK(file_reader->Read(offset, size, IOOptions(), &result,
                                scratch.data(), nullptr));
    ASSERT_EQ(result.size(), size);
    bytes->assign(result.data(), result.size());
  }

 protected:
  Options options_;
  EnvOptions soptions_;
  std::string sst_name_;
  std::shared_ptr<Env> env_guard_;
  Env* env_;
};

#if USE_COROUTINES
TEST_F(SstFileReaderTest, CoroutinePointReads) {
  const std::vector<std::string> keys = {"a", "b", "c", "d", "e", "f"};
  CreateFile(sst_name_, keys);

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  int coroutine_read_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::ReadCoroutine:SubmitReadAsync",
      [&](void*) { ++coroutine_read_count; });
  SyncPoint::GetInstance()->EnableProcessing();

  ReadOptions read_options;
  read_options.fill_cache = false;
  std::string string_value;
  ASSERT_OK(folly::coro::blockingWait(
      CoroDB::CoGet(&reader, read_options, keys[0], &string_value)));
  ASSERT_EQ(string_value, keys[0]);

  PinnableSlice pinnable_value;
  ASSERT_OK(folly::coro::blockingWait(
      CoroDB::CoGet(&reader, read_options, keys[3], &pinnable_value)));
  ASSERT_EQ(pinnable_value, keys[3]);

  const std::vector<Slice> read_keys = {keys[0], keys[2], "missing"};
  std::vector<std::string> string_values;
  std::vector<Status> statuses = folly::coro::blockingWait(
      CoroDB::CoMultiGet(&reader, read_options, read_keys, &string_values));
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(string_values[0], keys[0]);
  ASSERT_TRUE(statuses[1].IsNotFound());
  ASSERT_TRUE(statuses[2].IsNotFound());

  std::vector<PinnableSlice> pinnable_values;
  statuses = folly::coro::blockingWait(
      CoroDB::CoMultiGet(&reader, read_options, read_keys, &pinnable_values));
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(pinnable_values[0], keys[0]);
  ASSERT_TRUE(statuses[1].IsNotFound());
  ASSERT_TRUE(statuses[2].IsNotFound());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  if (options_.env->GetFileSystem()->GetReadExecutor() != nullptr) {
    ASSERT_GT(coroutine_read_count, 0);
  }
}

TEST_F(SstFileReaderTest, CoroutinePointReadFallback) {
  class NoReadExecutorFileSystem final : public FileSystemWrapper {
   public:
    explicit NoReadExecutorFileSystem(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}

    const char* Name() const override { return "NoReadExecutorFileSystem"; }
    folly::IOExecutor* GetReadExecutor() override { return nullptr; }
    void SetReadIOExecutorThreads(int /*number*/) override {}
  };

  const std::vector<std::string> keys = {"a", "b", "c"};
  CreateFile(sst_name_, keys);

  auto file_system =
      std::make_shared<NoReadExecutorFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> env = NewCompositeEnv(file_system);
  Options options = options_;
  options.env = env.get();
  SstFileReader reader(options);
  ASSERT_OK(reader.Open(sst_name_));

  int coroutine_read_count = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::ReadCoroutine:SubmitReadAsync",
      [&](void*) { ++coroutine_read_count; });
  SyncPoint::GetInstance()->EnableProcessing();

  std::string value;
  ASSERT_OK(folly::coro::blockingWait(
      CoroDB::CoGet(&reader, ReadOptions(), keys[0], &value)));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(value, keys[0]);
  ASSERT_EQ(coroutine_read_count, 0);
}

// Tests for SstPointLookup (include/rocksdb/coro_db.h).
//
// Most lookups run from a task on `caller_executor_`, a one-thread pool with
// its own EventBase (default backend, no io_uring). It stands for the request
// executor of a server. Some tests call Get() directly on the test thread. The
// SST has kNumKeys / 2 (100) keys, "key000000" to "key000198" with even numbers
// only, in data blocks of about 256 bytes (table_options_.block_size), so it
// has many data blocks. Odd numbers are absent keys inside the key range.
class SstPointLookupTestBase : public SstFileReaderTest {
 public:
  static constexpr int kNumKeys = 200;

  // Thread placement and counts of one lookup.
  struct LookupTrace {
    Status status;
    std::string value;
    // Threads of the calling task before and after the lookup.
    std::thread::id caller_before;
    std::thread::id caller_after;
    // Number of handoffs to the read executor.
    int handoffs = 0;
    // Number of filter checks, one per first phase or BlockBasedTable::Get()
    // call, and the threads they ran on.
    int filter_checks = 0;
    // Number of index seeks in the first phase, one per lookup that passed the
    // filter.
    int index_seeks = 0;
    // Number of index block iterators built, by the lookup or anything else
    // that runs while the trace is on.
    int index_iters = 0;
    std::vector<std::thread::id> filter_threads;
    // Number of async read submissions and the threads they ran on.
    int submits = 0;
    std::vector<std::thread::id> submit_threads;
    // Threads that started the tail, one per tail start, with or without a
    // handoff.
    std::vector<std::thread::id> tail_threads;
    // True when Get() returned false.
    bool pending = false;
    // Number of ReadPending() calls.
    int read_pending_calls = 0;
    // Increase of FILE_SUBMIT_ASYNC_READ_FALLBACK during the lookup. A read
    // submitted from a thread whose EventBase does not use io_uring falls back
    // to a synchronous read and counts here.
    uint64_t fallbacks = 0;
  };

  SstPointLookupTestBase() {
    options_.statistics = CreateDBStatistics();
    table_options_.block_size = 256;
    table_options_.filter_policy.reset(NewBloomFilterPolicy(10));
    table_options_.block_cache = NewLRUCache(1 << 20);
    table_options_.cache_index_and_filter_blocks = false;
    caller_executor_ = std::make_unique<folly::IOThreadPoolExecutor>(1);
  }

  ~SstPointLookupTestBase() override {
    caller_executor_->join();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // Records whether the read executor of the test FileSystem uses io_uring.
  // Folly built without liburing gives no read executor, and a kernel or
  // container that blocks io_uring gives EventBases with the default backend.
  // Without io_uring, the SstPointLookup tests use a read executor whose
  // EventBase uses the default backend (see AnyReadExecutor()).
  void SetUp() override {
    const std::shared_ptr<FileSystem>& fs = env_->GetFileSystem();
    fs->SetReadIOExecutorThreads(options_.read_io_executor_threads);
    folly::IOExecutor* executor = fs->GetReadExecutor();
    if (executor == nullptr) {
      return;
    }
#if FOLLY_HAS_LIBURING
    folly::EventBase* evb = executor->getEventBase();
    evb->runInEventBaseThreadAndWait([&] {
      io_uring_ready_ =
          dynamic_cast<folly::IoUringBackend*>(evb->getBackend()) != nullptr;
    });
#endif  // FOLLY_HAS_LIBURING
  }

  static std::string KeyAt(int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
  }

  static std::string ValueOf(int i) { return "value_" + KeyAt(i); }

  static constexpr const char* kMergeKey = "merge_key";
  static constexpr const char* kFirstKey = "a_first_key";

  void OpenMergeKeyTable(const std::string& db_name, std::unique_ptr<DB>* db,
                         uint64_t* expected_sum);

  void CreateTableAndOpen() {
    options_.table_factory.reset(NewBlockBasedTableFactory(table_options_));
    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.Open(sst_name_));
    for (int i = 0; i < kNumKeys; i += 2) {
      ASSERT_OK(writer.Put(KeyAt(i), ValueOf(i)));
    }
    ASSERT_OK(writer.Finish());
    reader_ = std::make_unique<SstFileReader>(options_);
    ASSERT_OK(reader_->Open(sst_name_));
    ASSERT_NE(options_.env->GetFileSystem()->GetReadExecutor(), nullptr);
  }

  // Clears all sync point callbacks, then records the counts and threads of the
  // next lookups in `trace`. The caller enables processing.
  static void InstallTraceCallbacks(LookupTrace* trace, std::mutex* mutex) {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The task from ReadPending() hands off to the read executor here.
    SyncPoint::GetInstance()->SetCallBack(
        "SstPointLookup::ReadPending:Handoff", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          ++trace->handoffs;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTable::GetLateHandoffFirstPhase:IndexSeek", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          ++trace->index_seeks;
        });
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::IndexBlockIter", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          ++trace->index_iters;
        });
    // The first phase checks the filter in GetLateHandoffFirstPhase(), and
    // the other paths in BlockBasedTable::Get().
    for (const char* filter_point :
         {"BlockBasedTable::GetLateHandoffFirstPhase:BeforeFilterMatch",
          "BlockBasedTable::Get:BeforeFilterMatch"}) {
      SyncPoint::GetInstance()->SetCallBack(filter_point, [=](void*) {
        std::lock_guard<std::mutex> lock(*mutex);
        ++trace->filter_checks;
        trace->filter_threads.push_back(std::this_thread::get_id());
      });
    }
    SyncPoint::GetInstance()->SetCallBack(
        "RandomAccessFileReader::ReadCoroutine:SubmitReadAsync", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          ++trace->submits;
          trace->submit_threads.push_back(std::this_thread::get_id());
        });
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTable::GetLateHandoffTailFromCursor:Start", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          trace->tail_threads.push_back(std::this_thread::get_id());
        });
    SyncPoint::GetInstance()->SetCallBack(
        "SstPointLookup::ReadPending", [=](void*) {
          std::lock_guard<std::mutex> lock(*mutex);
          ++trace->read_pending_calls;
        });
  }

  uint64_t Ticker(Tickers ticker) const {
    return options_.statistics->getTickerCount(ticker);
  }

  // Checks that a lookup finished on the calling thread without touching the
  // read executor.
  static void AssertStayedOnCaller(const LookupTrace& trace) {
    // CoroDB::CoGet() runs the filter check on the read executor instead.
    ASSERT_EQ(trace.filter_threads.size(), 1U);
    ASSERT_EQ(trace.filter_threads[0], trace.caller_before);
    ASSERT_EQ(trace.handoffs, 0);
    ASSERT_EQ(trace.submits, 0);
    ASSERT_TRUE(trace.tail_threads.empty());
    ASSERT_EQ(trace.caller_before, trace.caller_after);
  }

  // Checks that a lookup handed off once, read on the read executor, and
  // resumed on the calling thread. The reads use io_uring when the host has an
  // io_uring read executor, and otherwise fall back to synchronous reads on the
  // read executor.
  void AssertHandedOffOnce(const LookupTrace& trace, int expected_submits) {
    ASSERT_EQ(trace.handoffs, 1);
    ASSERT_EQ(trace.filter_checks, 1);
    ASSERT_EQ(trace.index_seeks, 1);
    ASSERT_EQ(trace.filter_threads[0], trace.caller_before);
    ASSERT_EQ(trace.submits, expected_submits);
    ASSERT_EQ(trace.tail_threads.size(), 1U);
    ASSERT_NE(trace.tail_threads[0], trace.caller_before);
    for (const std::thread::id& submit_thread : trace.submit_threads) {
      ASSERT_EQ(submit_thread, trace.tail_threads[0]);
    }
    ASSERT_EQ(trace.caller_before, trace.caller_after);
    ASSERT_EQ(trace.fallbacks, ExpectedFallbacks(expected_submits));
  }

  // Returns the fallback count that `submits` read submissions from the read
  // executor add: none with io_uring, one each without it.
  uint64_t ExpectedFallbacks(int submits) const {
    return io_uring_ready_ ? 0 : static_cast<uint64_t>(submits);
  }

 protected:
  BlockBasedTableOptions table_options_;
  std::unique_ptr<SstFileReader> reader_;
  std::unique_ptr<folly::IOThreadPoolExecutor> caller_executor_;
  // Set by SetUp() when the read executor uses io_uring.
  bool io_uring_ready_ = false;
};

// Builds an SST in which the entries of one user key span several data blocks,
// and opens reader_ on it. SstFileWriter writes one entry per user key, so this
// flushes a DB that holds a Put and kNumOperands merge operands for one key. A
// snapshot after each write keeps every operand through the flush. The SST also
// holds kFirstKey, which sorts before kMergeKey, so it shares the first data
// block with the newest operands. The DB stays open in `*db` (it owns the SST)
// until the test closes it.
void SstPointLookupTestBase::OpenMergeKeyTable(const std::string& db_name,
                                               std::unique_ptr<DB>* db,
                                               uint64_t* expected_sum) {
  constexpr int kNumOperands = 60;
  ASSERT_OK(DestroyDB(db_name, Options()));
  Options db_options = options_;
  db_options.create_if_missing = true;
  db_options.disable_auto_compactions = true;
  db_options.table_factory.reset(NewBlockBasedTableFactory(table_options_));
  ASSERT_OK(DB::Open(db_options, db_name, db));
  std::vector<const Snapshot*> snapshots;
  ASSERT_OK((*db)->Put(WriteOptions(), kFirstKey, EncodeAsUint64(1)));
  ASSERT_OK((*db)->Put(WriteOptions(), kMergeKey, EncodeAsUint64(1000)));
  snapshots.push_back((*db)->GetSnapshot());
  *expected_sum = 1000;
  for (int i = 1; i <= kNumOperands; ++i) {
    ASSERT_OK((*db)->Merge(WriteOptions(), kMergeKey, EncodeAsUint64(i)));
    *expected_sum += i;
    snapshots.push_back((*db)->GetSnapshot());
  }
  ASSERT_OK((*db)->Flush(FlushOptions()));
  for (const Snapshot* snapshot : snapshots) {
    (*db)->ReleaseSnapshot(snapshot);
  }
  std::vector<LiveFileMetaData> files;
  (*db)->GetLiveFilesMetaData(&files);
  ASSERT_EQ(files.size(), 1U);
  // The entries of the key fill several data blocks of about 256 bytes.
  options_.table_factory.reset(NewBlockBasedTableFactory(table_options_));
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(files[0].directory + "/" + files[0].name));
}

class SstPointLookupTest : public SstPointLookupTestBase {
 public:
  // The reader may use a read executor that this class owns, so close it
  // first.
  ~SstPointLookupTest() override { reader_.reset(); }

  // Newer folly declares the pure virtual IOExecutor::getEventBaseKeepAlive(),
  // but public builds can use an older folly revision without it (folly.mk).
  // So this base implements it only when `Base` declares it, as
  // db_bench_tool.cc does for its use. RocksDB reads call only getEventBase().
  template <typename Base,
            bool = requires(Base& base) { base.getEventBaseKeepAlive(); }>
  class EventBaseKeepAliveFromGetEventBase : public Base {};

  template <typename Base>
  class EventBaseKeepAliveFromGetEventBase<Base, true> : public Base {
   public:
    folly::Executor::KeepAlive<folly::EventBase> getEventBaseKeepAlive()
        override {
      return folly::getKeepAliveToken(this->getEventBase());
    }
  };

  // A read executor that counts the calls that pick an EventBase and forwards
  // everything to `target`, so reads run on the EventBases of `target`.
  class CountingReadExecutor final
      : public EventBaseKeepAliveFromGetEventBase<folly::IOExecutor> {
   public:
    explicit CountingReadExecutor(folly::IOExecutor* target)
        : target_(target) {}
    void add(folly::Func func) override { target_->add(std::move(func)); }
    folly::EventBase* getEventBase() override {
      get_event_base_calls_.fetch_add(1);
      return target_->getEventBase();
    }
    int get_event_base_calls() const { return get_event_base_calls_.load(); }

   private:
    folly::IOExecutor* const target_;
    std::atomic<int> get_event_base_calls_{0};
  };

  // A FileSystem that returns `executor` as its read executor.
  class ReadExecutorFileSystem final : public FileSystemWrapper {
   public:
    ReadExecutorFileSystem(const std::shared_ptr<FileSystem>& target,
                           folly::IOExecutor* executor)
        : FileSystemWrapper(target), executor_(executor) {}
    const char* Name() const override { return "ReadExecutorFileSystem"; }
    folly::IOExecutor* GetReadExecutor() override { return executor_; }
    void SetReadIOExecutorThreads(int /*number*/) override {}

   private:
    folly::IOExecutor* const executor_;
  };

  // Returns the io_uring read executor of the test FileSystem. It is created
  // by the first SetReadIOExecutorThreads() call, which SstFileReader::Open()
  // makes, so make that call here first.
  folly::IOExecutor* RealReadExecutor() {
    const std::shared_ptr<FileSystem>& fs = env_->GetFileSystem();
    fs->SetReadIOExecutorThreads(options_.read_io_executor_threads);
    folly::IOExecutor* executor = fs->GetReadExecutor();
    // Callers check io_uring_ready_ first, so there is one.
    assert(executor != nullptr);
    return executor;
  }

  // Returns the read executor for the SstPointLookup tests: the io_uring read
  // executor when the host has one, else a read executor whose EventBase
  // uses the default backend, where a read falls back to a synchronous read on
  // the read executor.
  folly::IOExecutor* AnyReadExecutor() {
    if (io_uring_ready_) {
      return RealReadExecutor();
    }
    if (no_ring_executor_ == nullptr) {
      no_ring_executor_ = std::make_unique<folly::IOThreadPoolExecutor>(1);
    }
    return no_ring_executor_.get();
  }

  // Lets a test run on every host. Without an io_uring read executor, the
  // readers that the test opens use AnyReadExecutor().
  void UseAnyReadExecutor() {
    if (!io_uring_ready_) {
      UseReadExecutor(AnyReadExecutor());
    }
  }

  // Makes the readers that tests open use `executor` as the read executor.
  void UseReadExecutor(folly::IOExecutor* executor) {
    read_executor_fs_ = std::make_shared<ReadExecutorFileSystem>(
        env_->GetFileSystem(), executor);
    read_executor_env_ = NewCompositeEnv(read_executor_fs_);
    options_.env = read_executor_env_.get();
  }

  // Runs the cases of StatusMatchesSstFileReaderGet with the read executor
  // that options_ uses.
  void RunStatusParityCases();

  // Checks that a lookup on a file that SstPointLookup does not support ran
  // CoroDB::CoGet() from the task: the task does the whole lookup, including
  // the filter check, on the read executor, without the handoff tail.
  static void AssertRanBaseCoGet(const LookupTrace& trace) {
    ASSERT_TRUE(trace.pending);
    ASSERT_EQ(trace.handoffs, 0);
    ASSERT_TRUE(trace.tail_threads.empty());
    ASSERT_EQ(trace.filter_threads.size(), 1U);
    ASSERT_NE(trace.filter_threads[0], trace.caller_before);
    ASSERT_EQ(trace.caller_before, trace.caller_after);
  }

  // Runs one SstPointLookup lookup from a task on `executor` (default
  // caller_executor_) and records where it ran.
  LookupTrace PointLookup(SstPointLookup* lookup, const std::string& key,
                          const ReadOptions& read_options = ReadOptions(),
                          folly::Executor* executor = nullptr) {
    LookupTrace trace;
    std::mutex mutex;
    InstallTraceCallbacks(&trace, &mutex);
    const uint64_t fallbacks_before = Ticker(FILE_SUBMIT_ASYNC_READ_FALLBACK);
    SyncPoint::GetInstance()->EnableProcessing();
    folly::coro::blockingWait(folly::coro::co_withExecutor(
        folly::getKeepAliveToken(executor != nullptr ? executor
                                                     : caller_executor_.get()),
        [](SstPointLookup* l, const ReadOptions* ro, std::string k,
           LookupTrace* t) -> folly::coro::Task<void> {
          t->caller_before = std::this_thread::get_id();
          PinnableSlice value;
          Status s;
          if (!l->Get(*ro, k, &value, &s)) {
            t->pending = true;
            s = co_await l->ReadPending();
          }
          t->status = s;
          t->value = value.ToString();
          t->caller_after = std::this_thread::get_id();
        }(lookup, &read_options, key, &trace)));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    trace.fallbacks =
        Ticker(FILE_SUBMIT_ASYNC_READ_FALLBACK) - fallbacks_before;
    return trace;
  }

 protected:
  // Declared first, so it is destroyed after the members that point to it.
  std::unique_ptr<folly::IOThreadPoolExecutor> no_ring_executor_;
  std::shared_ptr<FileSystem> read_executor_fs_;
  std::unique_ptr<Env> read_executor_env_;
};

TEST_F(SstPointLookupTest, MemoryResultsFinishOnPlainThread) {
  // Get() runs on this test thread, which has no folly executor. A hit and a
  // Bloom filter rejection finish there with no coroutine and no read executor
  // use.
  CountingReadExecutor executor(AnyReadExecutor());
  UseReadExecutor(&executor);
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  // Cache every data block, so that a Bloom filter false positive also
  // finishes from memory.
  {
    std::unique_ptr<Iterator> iter(reader_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    }
    ASSERT_OK(iter->status());
  }
  SstPointLookup lookup(reader_.get());

  LookupTrace trace;
  std::mutex mutex;
  InstallTraceCallbacks(&trace, &mutex);
  SyncPoint::GetInstance()->EnableProcessing();
  PinnableSlice value;
  Status s;
  const std::string present_key = KeyAt(10);
  ASSERT_TRUE(lookup.Get(ReadOptions(), present_key, &value, &s));
  ASSERT_OK(s);
  ASSERT_EQ(value.ToString(), ValueOf(10));
  value.Reset();

  // Find an absent key that the Bloom filter rejects. A false positive on the
  // way also finishes in Get(), with NotFound from its cached block.
  bool found_rejected_key = false;
  for (int i = 1; i < kNumKeys && !found_rejected_key; i += 2) {
    const uint64_t useful = Ticker(BLOOM_FILTER_USEFUL);
    const std::string absent_key = KeyAt(i);
    ASSERT_TRUE(lookup.Get(ReadOptions(), absent_key, &value, &s));
    ASSERT_EQ(s.code(), Status::Code::kNotFound) << s.ToString();
    found_rejected_key = Ticker(BLOOM_FILTER_USEFUL) > useful;
  }
  ASSERT_TRUE(found_rejected_key);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // This test calls Get() directly, so the trace holds the default status.
  // Check it, because ASSERT_STATUS_CHECKED aborts on an unchecked Status.
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.read_pending_calls, 0);
  ASSERT_EQ(trace.handoffs, 0);
  ASSERT_EQ(trace.submits, 0);
  ASSERT_TRUE(trace.tail_threads.empty());
  ASSERT_GE(trace.filter_threads.size(), 2U);
  for (const std::thread::id& filter_thread : trace.filter_threads) {
    ASSERT_EQ(filter_thread, std::this_thread::get_id());
  }
  ASSERT_EQ(executor.get_event_base_calls(), 0);
  // The reader uses `executor`, which this test owns.
  reader_.reset();
}

TEST_F(SstPointLookupTest, ColdKeyReadsOnceWithoutRepeatedLookup) {
  CountingReadExecutor executor(AnyReadExecutor());
  UseReadExecutor(&executor);
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  const uint64_t data_miss = Ticker(BLOCK_CACHE_DATA_MISS);
  const uint64_t data_add = Ticker(BLOCK_CACHE_DATA_ADD);
  const uint64_t true_positive = Ticker(BLOOM_FILTER_FULL_TRUE_POSITIVE);

  LookupTrace trace = PointLookup(&lookup, KeyAt(10));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(10));
  ASSERT_TRUE(trace.pending);
  ASSERT_EQ(trace.read_pending_calls, 1);
  // One filter check and one first-phase index seek ran, on the caller, and the
  // tail read the block on the read executor. The caller resumed on its own
  // thread.
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_MISS) - data_miss, 1);
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_ADD) - data_add, 1);
  ASSERT_EQ(Ticker(BLOOM_FILTER_FULL_TRUE_POSITIVE) - true_positive, 1);
  // The EventBase is picked once, at the miss.
  ASSERT_EQ(executor.get_event_base_calls(), 1);

  // The same handle runs the next lookup: a hit on the caller.
  trace = PointLookup(&lookup, KeyAt(10));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(10));
  ASSERT_FALSE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertStayedOnCaller(trace));
  ASSERT_EQ(executor.get_event_base_calls(), 1);
  // The reader uses `executor`, which this test owns.
  reader_.reset();
}

TEST_F(SstPointLookupTest, BuildsOneIndexIteratorPerFilterPass) {
  // A lookup that passes the filter builds only the index iterator in the
  // lookup's LateHandoffCursor, and the task continues with that iterator. A
  // Bloom filter rejection builds no index iterator.
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  const uint64_t data_miss = Ticker(BLOCK_CACHE_DATA_MISS);

  // Cold: one index iterator, built and seeked once in Get(). The task builds
  // no index iterator. The block is read on the read executor.
  LookupTrace trace = PointLookup(&lookup, KeyAt(20));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(20));
  ASSERT_TRUE(trace.pending);
  ASSERT_EQ(trace.index_iters, 1);
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_MISS) - data_miss, 1);

  // Warm: one index iterator.
  trace = PointLookup(&lookup, KeyAt(20));
  ASSERT_OK(trace.status);
  ASSERT_FALSE(trace.pending);
  ASSERT_EQ(trace.index_iters, 1);
  ASSERT_EQ(trace.index_seeks, 1);

  // Bloom filter rejection: no index iterator. A false positive passes the
  // filter and builds one; skip such keys.
  bool found_rejected_key = false;
  for (int i = 1; i < kNumKeys && !found_rejected_key; i += 2) {
    const uint64_t useful = Ticker(BLOOM_FILTER_USEFUL);
    trace = PointLookup(&lookup, KeyAt(i));
    ASSERT_EQ(trace.status.code(), Status::Code::kNotFound)
        << trace.status.ToString();
    if (Ticker(BLOOM_FILTER_USEFUL) == useful) {
      ASSERT_EQ(trace.index_iters, 1);
      continue;
    }
    ASSERT_FALSE(trace.pending);
    ASSERT_EQ(trace.index_iters, 0);
    ASSERT_EQ(trace.index_seeks, 0);
    found_rejected_key = true;
  }
  ASSERT_TRUE(found_rejected_key);

  // A lookup with read_tier = kBlockCacheTier takes the synchronous
  // SstFileReader::Get(), which also builds one index iterator.
  ReadOptions cache_only;
  cache_only.read_tier = kBlockCacheTier;
  trace = PointLookup(&lookup, KeyAt(20), cache_only);
  ASSERT_OK(trace.status);
  ASSERT_FALSE(trace.pending);
  ASSERT_EQ(trace.index_iters, 1);
}

TEST_F(SstPointLookupTest, StatusMatchesSstFileReaderGet) {
  // This test needs no io_uring. It runs with a read executor whose EventBase
  // uses the default backend, where a read falls back to a synchronous read on
  // the read executor, and also with the io_uring read executor when the host
  // has one.
  folly::IOThreadPoolExecutor no_ring_executor(1);
  std::vector<folly::IOExecutor*> executors = {&no_ring_executor};
  if (io_uring_ready_) {
    executors.push_back(RealReadExecutor());
  }
  for (folly::IOExecutor* executor : executors) {
    SCOPED_TRACE(executor == &no_ring_executor ? "no_ring" : "io_uring");
    UseReadExecutor(executor);
    ASSERT_NO_FATAL_FAILURE(RunStatusParityCases());
  }
}

void SstPointLookupTest::RunStatusParityCases() {
  // The first phase and the tail copy the Get() loop for the supported files.
  // Each case compares SstPointLookup with SstFileReader::Get() on the same
  // keys: present (Put), deleted, merged (one operand), and absent keys between
  // them. Each key is looked up twice. With a block cache that is filled, the
  // first lookup in each data block runs the tail and later ones finish in
  // Get(). With fill_cache=false or without a block cache, every lookup that
  // passes the filter and has a candidate data block runs the tail. The Bloom
  // filter tickers of the two calls must match too.
  enum class Filter { kNone, kWholeKey, kPrefixOnly };
  struct Case {
    const char* name = nullptr;
    Filter filter = Filter::kWholeKey;
    bool block_cache = true;
    bool fill_cache = true;
    BlockBasedTableOptions::IndexShorteningMode shortening =
        BlockBasedTableOptions::IndexShorteningMode::kNoShortening;
    BlockBasedTableOptions::IndexType index_type =
        BlockBasedTableOptions::kBinarySearch;
    bool data_block_hash_index = false;
    bool dictionary = false;
    bool flush_every_key = false;
  };
  std::vector<Case> cases(10);
  cases[0].name = "bloom";
  cases[1].name = "no_filter";
  cases[1].filter = Filter::kNone;
  cases[2].name = "no_filter_shorten_separators";
  cases[2].filter = Filter::kNone;
  cases[2].shortening =
      BlockBasedTableOptions::IndexShorteningMode::kShortenSeparators;
  cases[3].name = "fill_cache_false";
  cases[3].fill_cache = false;
  cases[4].name = "no_block_cache";
  cases[4].block_cache = false;
  cases[5].name = "hash_search_index";
  cases[5].index_type = BlockBasedTableOptions::kHashSearch;
  cases[6].name = "first_key_index";
  cases[6].filter = Filter::kNone;
  cases[6].index_type = BlockBasedTableOptions::kBinarySearchWithFirstKey;
  cases[7].name = "data_block_hash_index_and_prefix_bloom";
  cases[7].filter = Filter::kPrefixOnly;
  cases[7].data_block_hash_index = true;
  cases[8].name = "compression_dictionary";
  cases[8].dictionary = true;
  // One entry per data block. A merged key then ends its block, and the lookup
  // goes on to the next block, which holds another key. Before the lookups, an
  // iterator caches only the blocks of the merged keys. So the first lookup of
  // a merged key finds its operand in Get() and reads the next block in the
  // tail, which must keep the filter match of the first phase for the Bloom
  // filter true positive ticker.
  cases[9].name = "flush_every_key";
  cases[9].flush_every_key = true;
  cases[9].shortening =
      BlockBasedTableOptions::IndexShorteningMode::kShortenSeparators;
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    if (c.dictionary && !ZSTD_Supported()) {
      continue;
    }
    table_options_.filter_policy.reset(
        c.filter == Filter::kNone ? nullptr : NewBloomFilterPolicy(10));
    table_options_.whole_key_filtering = c.filter != Filter::kPrefixOnly;
    table_options_.index_shortening = c.shortening;
    table_options_.index_type = c.index_type;
    table_options_.data_block_index_type =
        c.data_block_hash_index
            ? BlockBasedTableOptions::kDataBlockBinaryAndHash
            : BlockBasedTableOptions::kDataBlockBinarySearch;
    table_options_.no_block_cache = !c.block_cache;
    table_options_.block_cache =
        c.block_cache ? NewLRUCache(1 << 20) : std::shared_ptr<Cache>();
    // A 7-byte prefix such as "key0000" covers 100 key numbers (50 present keys
    // and 50 absent ones), for the hash index and the prefix Bloom filter.
    options_.prefix_extractor.reset(
        c.index_type == BlockBasedTableOptions::kHashSearch ||
                c.filter == Filter::kPrefixOnly
            ? NewFixedPrefixTransform(7)
            : nullptr);
    table_options_.flush_block_policy_factory =
        c.flush_every_key ? std::make_shared<FlushBlockEveryKeyPolicyFactory>()
                          : std::shared_ptr<FlushBlockPolicyFactory>();
    options_.compression = c.dictionary ? kZSTD : kNoCompression;
    options_.compression_opts.max_dict_bytes = c.dictionary ? 4096 : 0;
    options_.table_factory.reset(NewBlockBasedTableFactory(table_options_));
    size_t dictionary_size = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTableBuilder::WriteCompressionDictBlock:RawDict",
        [&](void* arg) { dictionary_size = static_cast<Slice*>(arg)->size(); });
    SyncPoint::GetInstance()->EnableProcessing();
    {
      SstFileWriter writer(soptions_, options_);
      ASSERT_OK(writer.Open(sst_name_));
      for (int i = 0; i < kNumKeys; i += 2) {
        if (i % 6 == 2) {
          ASSERT_OK(writer.Delete(KeyAt(i)));
        } else if (i % 10 == 4) {
          ASSERT_OK(writer.Merge(KeyAt(i), EncodeAsUint64(i)));
        } else {
          ASSERT_OK(writer.Put(KeyAt(i), ValueOf(i)));
        }
      }
      ASSERT_OK(writer.Finish());
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The file has a dictionary exactly when the case asks for one.
    ASSERT_EQ(dictionary_size > 0, c.dictionary);
    reader_ = std::make_unique<SstFileReader>(options_);
    ASSERT_OK(reader_->Open(sst_name_));
    SstPointLookup lookup(reader_.get());
    ReadOptions read_options;
    read_options.fill_cache = c.fill_cache;
    if (c.flush_every_key) {
      // The index key of a merged key's block is the shortened separator, for
      // example "key000005" between "key000004" and "key000006". An upper
      // bound equal to it stops the iterator at the end of the block, so it
      // does not read the next block.
      const uint64_t adds_before = Ticker(BLOCK_CACHE_DATA_ADD);
      int merged_keys = 0;
      for (int i = 4; i < kNumKeys; i += 10) {
        if (i % 6 == 2) {
          continue;  // A deleted key.
        }
        const std::string upper = KeyAt(i + 1);
        Slice upper_slice(upper);
        ReadOptions warm_options;
        warm_options.iterate_upper_bound = &upper_slice;
        std::unique_ptr<Iterator> iter(reader_->NewIterator(warm_options));
        iter->Seek(KeyAt(i));
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->key(), KeyAt(i));
        iter->Next();
        ASSERT_FALSE(iter->Valid());
        ASSERT_OK(iter->status());
        ++merged_keys;
      }
      ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_ADD) - adds_before,
                static_cast<uint64_t>(merged_keys));
    }
    auto filter_tickers = [&]() {
      return std::vector<uint64_t>{Ticker(BLOOM_FILTER_USEFUL),
                                   Ticker(BLOOM_FILTER_FULL_POSITIVE),
                                   Ticker(BLOOM_FILTER_FULL_TRUE_POSITIVE),
                                   Ticker(BLOOM_FILTER_PREFIX_CHECKED),
                                   Ticker(BLOOM_FILTER_PREFIX_USEFUL),
                                   Ticker(BLOOM_FILTER_PREFIX_TRUE_POSITIVE)};
    };
    int pending = 0;
    for (int round = 0; round < 2; ++round) {
      for (int i = 0; i < kNumKeys; ++i) {
        SCOPED_TRACE("round " + std::to_string(round) + " key " +
                     std::to_string(i));
        // SstFileReader::Get() with kBlockCacheTier returns Incomplete exactly
        // where the first phase leaves the lookup pending. It runs before
        // `before`, because it counts filter tickers and moves the LRU order.
        ReadOptions cache_only = read_options;
        cache_only.read_tier = kBlockCacheTier;
        std::string cache_only_value;
        const Status cache_only_status =
            reader_->Get(cache_only, KeyAt(i), &cache_only_value);
        const std::vector<uint64_t> before = filter_tickers();
        LookupTrace trace = PointLookup(&lookup, KeyAt(i), read_options);
        const std::vector<uint64_t> middle = filter_tickers();
        ASSERT_EQ(trace.pending, cache_only_status.IsIncomplete())
            << cache_only_status.ToString();
        if (trace.pending) {
          // A supported file: the task ran the handoff tail, not
          // CoroDB::CoGet().
          ASSERT_EQ(trace.tail_threads.size(), 1U);
          ++pending;
        }
        std::string expected_value;
        Status expected = reader_->Get(read_options, KeyAt(i), &expected_value);
        const std::vector<uint64_t> after = filter_tickers();
        ASSERT_EQ(trace.status.code(), expected.code())
            << trace.status.ToString() << " vs " << expected.ToString();
        if (expected.ok()) {
          ASSERT_EQ(trace.value, expected_value);
        }
        for (size_t t = 0; t < before.size(); ++t) {
          ASSERT_EQ(middle[t] - before[t], after[t] - middle[t])
              << "ticker " << t;
        }
      }
    }
    // Some lookups took the tail.
    ASSERT_GT(pending, 0);
    reader_.reset();
  }
}

TEST_F(SstPointLookupTest, AbsentKeyWithUncachedBlock) {
  // Without a filter, an absent key inside the key range needs its candidate
  // data block to prove the absence. kNoShortening keeps the index separator
  // equal to the last key of each block, so the seek lands on the one block
  // that can hold the key, whatever the block layout is.
  table_options_.filter_policy.reset();
  table_options_.index_shortening =
      BlockBasedTableOptions::IndexShorteningMode::kNoShortening;
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());

  LookupTrace trace = PointLookup(&lookup, KeyAt(11));
  ASSERT_EQ(trace.status.code(), Status::Code::kNotFound)
      << trace.status.ToString();
  ASSERT_TRUE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));

  // With the candidate block cached, the absence is final on the caller.
  trace = PointLookup(&lookup, KeyAt(11));
  ASSERT_EQ(trace.status.code(), Status::Code::kNotFound)
      << trace.status.ToString();
  ASSERT_FALSE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertStayedOnCaller(trace));
}

// A TableReader that wraps another reader, as a reader from a custom table
// factory can do to add its own work. It forwards the calls that these tests
// use, and keeps the default AsLateHandoffTable(), so it does not expose the
// wrapped BlockBasedTable.
class ForwardingTableReader : public TableReader {
 public:
  explicit ForwardingTableReader(std::unique_ptr<TableReader>&& target)
      : target_(std::move(target)) {}
  InternalIterator* NewIterator(const ReadOptions& read_options,
                                const SliceTransform* prefix_extractor,
                                Arena* arena, bool skip_filters,
                                TableReaderCaller caller,
                                size_t compaction_readahead_size,
                                bool allow_unprepared_value) override {
    return target_->NewIterator(read_options, prefix_extractor, arena,
                                skip_filters, caller, compaction_readahead_size,
                                allow_unprepared_value);
  }
  uint64_t ApproximateOffsetOf(const ReadOptions& read_options,
                               const Slice& key,
                               TableReaderCaller caller) override {
    return target_->ApproximateOffsetOf(read_options, key, caller);
  }
  uint64_t ApproximateSize(const ReadOptions& read_options, const Slice& start,
                           const Slice& end,
                           TableReaderCaller caller) override {
    return target_->ApproximateSize(read_options, start, end, caller);
  }
  void SetupForCompaction() override { target_->SetupForCompaction(); }
  std::shared_ptr<const TableProperties> GetTableProperties() const override {
    return target_->GetTableProperties();
  }
  size_t ApproximateMemoryUsage() const override {
    return target_->ApproximateMemoryUsage();
  }
  Status Get(const ReadOptions& read_options, const Slice& key,
             GetContext* get_context, const SliceTransform* prefix_extractor,
             bool skip_filters) override {
    return target_->Get(read_options, key, get_context, prefix_extractor,
                        skip_filters);
  }
  folly::coro::Task<Status> GetCoroutine(const ReadOptions& read_options,
                                         const Slice& key,
                                         GetContext* get_context,
                                         const SliceTransform* prefix_extractor,
                                         bool skip_filters) override {
    co_return co_await target_->GetCoroutine(read_options, key, get_context,
                                             prefix_extractor, skip_filters);
  }

 private:
  std::unique_ptr<TableReader> target_;
};

// A block-based table factory that keeps the name BlockBasedTable but returns
// its reader wrapped in a ForwardingTableReader.
class ForwardingReaderTableFactory : public BlockBasedTableFactory {
 public:
  explicit ForwardingReaderTableFactory(const BlockBasedTableOptions& options)
      : BlockBasedTableFactory(options) {}
  using BlockBasedTableFactory::NewTableReader;
  Status NewTableReader(
      const ReadOptions& ro, const TableReaderOptions& table_reader_options,
      std::unique_ptr<RandomAccessFileReader>&& file, uint64_t file_size,
      std::unique_ptr<TableReader>* table_reader,
      bool prefetch_index_and_filter_in_cache) const override {
    std::unique_ptr<TableReader> target;
    Status s = BlockBasedTableFactory::NewTableReader(
        ro, table_reader_options, std::move(file), file_size, &target,
        prefetch_index_and_filter_in_cache);
    if (s.ok()) {
      *table_reader =
          std::make_unique<ForwardingTableReader>(std::move(target));
    }
    return s;
  }
};

TEST_F(SstPointLookupTest, WrappingReaderOfBlockBasedFactoryRunsBaseCoGet) {
  // The factory names itself BlockBasedTable, but its reader is not a
  // BlockBasedTable. Open() must not treat it as one, so SstPointLookup runs
  // CoroDB::CoGet() for the file and returns the right results.
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  auto factory = std::make_shared<ForwardingReaderTableFactory>(table_options_);
  ASSERT_TRUE(factory->IsInstanceOf(TableFactory::kBlockBasedTableName()));
  options_.table_factory = factory;
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(sst_name_));
  SstPointLookup lookup(reader_.get());

  LookupTrace trace = PointLookup(&lookup, KeyAt(10));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(10));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  // The block is cached now, and the lookup still runs CoroDB::CoGet().
  trace = PointLookup(&lookup, KeyAt(10));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(10));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  trace = PointLookup(&lookup, KeyAt(11));
  ASSERT_EQ(trace.status.code(), Status::Code::kNotFound)
      << trace.status.ToString();
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
}

// The three FailedInsert tests below use a block cache with one shard and
// strict_capacity_limit (the last one wraps it in CorruptDataBlockCache).
// Lowering its capacity to its usage leaves no room for another entry while the
// current entries are in use, so a block insert fails with MemoryLimit.
TEST_F(SstPointLookupTest, FailedInsertUsesBlockCachedMeanwhile) {
  // Between the miss in Get() and the task's read, an iterator of the same
  // SstFileReader caches the block and keeps it in use. The insert of the
  // task's copy fails, so the task looks up the block again and returns the
  // cached copy, as SstFileReader::Get() does at that time.
  std::shared_ptr<Cache> cache = NewLRUCache(1 << 20, /*num_shard_bits=*/0,
                                             /*strict_capacity_limit=*/true);
  table_options_.block_cache = cache;
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  const std::string key = KeyAt(10);
  // Holds the block of `key` in the cache until it is destroyed.
  std::unique_ptr<Iterator> pin_iter;
  // A sentinel that Get() overwrites only when it returns true.
  Status get_status = Status::Aborted("not set by Get()");
  Status task_status = Status::Aborted("task did not run");
  bool pending = false;
  PinnableSlice value;
  const uint64_t add_failures = Ticker(BLOCK_CACHE_ADD_FAILURES);
  // Ticker values just before the task starts.
  uint64_t data_miss = 0;
  uint64_t data_hit = 0;
  folly::coro::blockingWait(folly::coro::co_withExecutor(
      folly::getKeepAliveToken(caller_executor_.get()),
      [&]() -> folly::coro::Task<void> {
        if (lookup.Get(ReadOptions(), key, &value, &get_status)) {
          co_return;
        }
        pending = true;
        pin_iter.reset(reader_->NewIterator(ReadOptions()));
        pin_iter->Seek(key);
        cache->SetCapacity(cache->GetUsage());
        data_miss = Ticker(BLOCK_CACHE_DATA_MISS);
        data_hit = Ticker(BLOCK_CACHE_DATA_HIT);
        task_status = co_await lookup.ReadPending();
      }()));
  ASSERT_TRUE(pending) << get_status.ToString();
  ASSERT_EQ(get_status.code(), Status::Code::kAborted);
  ASSERT_NE(pin_iter, nullptr);
  ASSERT_TRUE(pin_iter->Valid());
  ASSERT_OK(pin_iter->status());
  ASSERT_EQ(pin_iter->key().ToString(), key);
  ASSERT_OK(task_status);
  ASSERT_EQ(value.ToString(), ValueOf(10));
  // The insert of the task's copy failed. The lookup counts its block cache
  // counters when it ends, so these deltas cover the whole lookup: one miss
  // (in Get(); the tail read does not count a second one) and one hit (the
  // second lookup).
  ASSERT_EQ(Ticker(BLOCK_CACHE_ADD_FAILURES) - add_failures, 1);
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_MISS) - data_miss, 1);
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_HIT) - data_hit, 1);
  // SstFileReader::Get() finds the same cached block.
  std::string expected_value;
  ASSERT_OK(reader_->Get(ReadOptions(), key, &expected_value));
  ASSERT_EQ(expected_value, ValueOf(10));
  ASSERT_EQ(Ticker(BLOCK_CACHE_ADD_FAILURES) - add_failures, 1);
  pin_iter.reset();
}

TEST_F(SstPointLookupTest, FailedInsertWithoutCachedBlockReturnsMemoryLimit) {
  // Another block in use fills the cache, and the missed block is not in the
  // cache. The insert of the task's copy fails, the second lookup finds
  // nothing, and the task returns MemoryLimit, as SstFileReader::Get() does.
  std::shared_ptr<Cache> cache = NewLRUCache(1 << 20, /*num_shard_bits=*/0,
                                             /*strict_capacity_limit=*/true);
  table_options_.block_cache = cache;
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  // The last key is in another data block than KeyAt(10): each 256-byte block
  // holds about 10 of the 100 keys.
  std::unique_ptr<Iterator> pin_iter(reader_->NewIterator(ReadOptions()));
  pin_iter->Seek(KeyAt(kNumKeys - 2));
  ASSERT_TRUE(pin_iter->Valid());
  ASSERT_OK(pin_iter->status());
  cache->SetCapacity(cache->GetUsage());
  const uint64_t add_failures = Ticker(BLOCK_CACHE_ADD_FAILURES);

  LookupTrace trace = PointLookup(&lookup, KeyAt(10));
  ASSERT_TRUE(trace.status.IsMemoryLimit()) << trace.status.ToString();
  ASSERT_TRUE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));
  ASSERT_EQ(Ticker(BLOCK_CACHE_ADD_FAILURES) - add_failures, 1);
  std::string expected_value;
  const Status get_status =
      reader_->Get(ReadOptions(), KeyAt(10), &expected_value);
  ASSERT_TRUE(get_status.IsMemoryLimit()) << get_status.ToString();
  pin_iter.reset();
}

// A block cache that, once armed, returns a block that fails parsing for each
// cached data block that a lookup finds. The test below uses it to give the
// tail's second block cache lookup a cached block whose iterator returns
// Corruption.
class CorruptDataBlockCache : public CacheWrapper {
 public:
  explicit CorruptDataBlockCache(std::shared_ptr<Cache> target)
      : CacheWrapper(std::move(target)),
        // A data block needs at least 8 bytes (Block::NewDataIterator() checks
        // 2 * sizeof(uint32_t)), so the iterator of this 4-byte block returns
        // Corruption.
        corrupt_block_(BlockContents(Slice("abcd", 4))) {}

  const char* Name() const override { return "CorruptDataBlockCache"; }

  ObjectPtr Value(Handle* handle) override {
    if (armed_ && target_->GetCacheItemHelper(handle)->role ==
                      CacheEntryRole::kDataBlock) {
      return &corrupt_block_;
    }
    return target_->Value(handle);
  }

  void Arm(bool armed) { armed_ = armed; }

 private:
  Block_kData corrupt_block_;
  std::atomic<bool> armed_{false};
};

TEST_F(SstPointLookupTest, FailedInsertReturnsErrorOfCachedBlock) {
  // As in FailedInsertUsesBlockCachedMeanwhile, the insert of the task's copy
  // fails and the second lookup finds the block cached meanwhile. That cached
  // block fails parsing, so the task returns Corruption, as
  // SstFileReader::Get() does for the same cached block, not MemoryLimit.
  auto cache = std::make_shared<CorruptDataBlockCache>(
      NewLRUCache(1 << 20, /*num_shard_bits=*/0,
                  /*strict_capacity_limit=*/true));
  table_options_.block_cache = cache;
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  const std::string key = KeyAt(10);
  // Holds the block of `key` in the cache until it is destroyed.
  std::unique_ptr<Iterator> pin_iter;
  // A sentinel that Get() overwrites only when it returns true.
  Status get_status = Status::Aborted("not set by Get()");
  Status task_status = Status::Aborted("task did not run");
  bool pending = false;
  PinnableSlice value;
  const uint64_t add_failures = Ticker(BLOCK_CACHE_ADD_FAILURES);
  folly::coro::blockingWait(folly::coro::co_withExecutor(
      folly::getKeepAliveToken(caller_executor_.get()),
      [&]() -> folly::coro::Task<void> {
        if (lookup.Get(ReadOptions(), key, &value, &get_status)) {
          co_return;
        }
        pending = true;
        pin_iter.reset(reader_->NewIterator(ReadOptions()));
        pin_iter->Seek(key);
        cache->SetCapacity(cache->GetUsage());
        cache->Arm(true);
        task_status = co_await lookup.ReadPending();
      }()));
  ASSERT_TRUE(pending) << get_status.ToString();
  ASSERT_EQ(get_status.code(), Status::Code::kAborted);
  ASSERT_NE(pin_iter, nullptr);
  ASSERT_TRUE(pin_iter->Valid());
  ASSERT_OK(pin_iter->status());
  ASSERT_TRUE(task_status.IsCorruption()) << task_status.ToString();
  ASSERT_EQ(Ticker(BLOCK_CACHE_ADD_FAILURES) - add_failures, 1);
  // SstFileReader::Get() finds the same cached block and returns Corruption.
  std::string expected_value;
  const Status reader_status =
      reader_->Get(ReadOptions(), key, &expected_value);
  ASSERT_TRUE(reader_status.IsCorruption()) << reader_status.ToString();
  cache->Arm(false);
  pin_iter.reset();
}

TEST_F(SstPointLookupTest, TailStopsAtFirstKeyOfNextBlock) {
  // One entry per data block and an index that stores the first key of each
  // block. The merged key KeyAt(4) ends its block, so the lookup goes on to the
  // next block. Its first key, KeyAt(6), is another user key, so the tail stops
  // without reading that block.
  table_options_.filter_policy.reset();
  table_options_.index_type = BlockBasedTableOptions::kBinarySearchWithFirstKey;
  table_options_.flush_block_policy_factory =
      std::make_shared<FlushBlockEveryKeyPolicyFactory>();
  table_options_.block_cache = NewLRUCache(1 << 20);
  options_.table_factory.reset(NewBlockBasedTableFactory(table_options_));
  UseAnyReadExecutor();
  {
    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.Open(sst_name_));
    for (int i = 0; i < 20; i += 2) {
      if (i == 4) {
        ASSERT_OK(writer.Merge(KeyAt(i), EncodeAsUint64(i)));
      } else {
        ASSERT_OK(writer.Put(KeyAt(i), ValueOf(i)));
      }
    }
    ASSERT_OK(writer.Finish());
  }
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(sst_name_));
  SstPointLookup lookup(reader_.get());
  const uint64_t data_miss = Ticker(BLOCK_CACHE_DATA_MISS);
  const uint64_t data_add = Ticker(BLOCK_CACHE_DATA_ADD);

  LookupTrace trace = PointLookup(&lookup, KeyAt(4));
  ASSERT_TRUE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_MISS) - data_miss, 1);
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_ADD) - data_add, 1);
  std::string expected_value;
  const Status expected =
      reader_->Get(ReadOptions(), KeyAt(4), &expected_value);
  ASSERT_EQ(trace.status.code(), expected.code())
      << trace.status.ToString() << " vs " << expected.ToString();
  if (expected.ok()) {
    ASSERT_EQ(trace.value, expected_value);
  }
}

TEST_F(SstPointLookupTest, MergeOperandsInLaterBlocks) {
  // See OpenMergeKeyTable. Only the first data block of the key is cached, so
  // Get() takes the operands of that block, and the task reads the later
  // blocks.
  table_options_.block_cache = NewLRUCache(1 << 20);
  UseAnyReadExecutor();
  const std::string db_name = test::PerThreadDBPath("point_lookup_merge_db");
  std::unique_ptr<DB> db;
  uint64_t expected_sum = 0;
  ASSERT_NO_FATAL_FAILURE(OpenMergeKeyTable(db_name, &db, &expected_sum));
  std::string first_value;
  ASSERT_OK(reader_->Get(ReadOptions(), kFirstKey, &first_value));
  const uint64_t data_miss = Ticker(BLOCK_CACHE_DATA_MISS);
  const uint64_t data_hit = Ticker(BLOCK_CACHE_DATA_HIT);
  SstPointLookup lookup(reader_.get());

  LookupTrace trace = PointLookup(&lookup, kMergeKey);
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, EncodeAsUint64(expected_sum));
  ASSERT_TRUE(trace.pending);
  // At least 2, so the miss check below covers a later block that the tail
  // looks up in the block cache.
  ASSERT_GE(trace.submits, 2);
  ASSERT_NO_FATAL_FAILURE(
      AssertHandedOffOnce(trace, /*expected_submits=*/trace.submits));
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_MISS) - data_miss,
            static_cast<uint64_t>(trace.submits));
  // The tail reads the later blocks with the index iterator that Get() built.
  ASSERT_EQ(trace.index_iters, 1);
  // Get() took the operands of the cached first block (one hit), so the merge
  // state carried across the handoff.
  ASSERT_EQ(Ticker(BLOCK_CACHE_DATA_HIT) - data_hit, 1);

  reader_.reset();
  db.reset();
  ASSERT_OK(DestroyDB(db_name, Options()));
}

TEST_F(SstPointLookupTest, ReadErrorsAreReturned) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());

  // An injected I/O error on the data block read of the task. The ReadOptions
  // passed to Get() is a temporary: Get() copies it for the task.
  LookupTrace trace;
  {
    // PointLookup() clears the callbacks, so run the lookup here.
    std::mutex mutex;
    InstallTraceCallbacks(&trace, &mutex);
    SyncPoint::GetInstance()->SetCallBack(
        "RandomAccessFileReader::Read::AnyOffset", [](void* arg) {
          auto* pair = static_cast<std::pair<std::string*, IOStatus*>*>(arg);
          *pair->second = IOStatus::IOError("injected");
        });
    SyncPoint::GetInstance()->EnableProcessing();
    PinnableSlice value;
    Status s;
    // The key must stay alive until the task ends.
    const std::string key = KeyAt(20);
    ASSERT_FALSE(lookup.Get(ReadOptions(), key, &value, &s));
    s = folly::coro::blockingWait(folly::coro::co_withExecutor(
        folly::getKeepAliveToken(caller_executor_.get()),
        lookup.ReadPending()));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(s.code(), Status::Code::kIOError) << s.ToString();
  }
  ASSERT_EQ(trace.handoffs, 1);

  // A corrupted data block: flip bytes 8 to 39 of the file, inside the first
  // data block, which holds KeyAt(0). The block checksum then fails.
  {
    std::string contents;
    ASSERT_OK(ReadFileToString(options_.env, sst_name_, &contents));
    for (size_t i = 8; i < 40; ++i) {
      contents[i] = static_cast<char>(contents[i] ^ 0x5a);
    }
    ASSERT_OK(WriteStringToFile(options_.env, contents, sst_name_));
  }
  trace = PointLookup(&lookup, KeyAt(0));
  ASSERT_EQ(trace.status.code(), Status::Code::kCorruption)
      << trace.status.ToString();
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));
  // SstFileReader::Get() returns Corruption too.
  std::string value;
  ASSERT_EQ(reader_->Get(ReadOptions(), KeyAt(0), &value).code(),
            Status::Code::kCorruption);
}

TEST_F(SstPointLookupTest, SyncResultWithoutReadExecutorPath) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  // kBlockCacheTier: a final Incomplete for a cold key, as
  // SstFileReader::Get() returns.
  ReadOptions cache_only;
  cache_only.read_tier = kBlockCacheTier;
  LookupTrace trace = PointLookup(&lookup, KeyAt(40), cache_only);
  ASSERT_EQ(trace.status.code(), Status::Code::kIncomplete)
      << trace.status.ToString();
  ASSERT_FALSE(trace.pending);
  ASSERT_EQ(trace.submits, 0);
  reader_.reset();

  // No read executor: a final result from a synchronous read on the caller.
  // CreateTableAndOpen() requires a read executor, so open the same SST here.
  UseReadExecutor(nullptr);
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(sst_name_));
  SstPointLookup sync_lookup(reader_.get());
  trace = PointLookup(&sync_lookup, KeyAt(40));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(40));
  ASSERT_FALSE(trace.pending);
  ASSERT_EQ(trace.submits, 0);
  ASSERT_EQ(trace.filter_threads.size(), 1U);
  ASSERT_EQ(trace.filter_threads[0], trace.caller_before);
}

TEST_F(SstPointLookupTest, UnsupportedTablesRunBaseCoGet) {
  UseAnyReadExecutor();
  struct Config {
    const char* name;
    bool cache_index_and_filter_blocks;
    BlockBasedTableOptions::IndexType index_type;
    bool partition_filters;
  };
  const Config configs[] = {
      {"cache_index_and_filter_blocks", true,
       BlockBasedTableOptions::kBinarySearch, false},
      {"partitioned", false, BlockBasedTableOptions::kTwoLevelIndexSearch,
       true},
  };
  for (const Config& config : configs) {
    SCOPED_TRACE(config.name);
    table_options_.cache_index_and_filter_blocks =
        config.cache_index_and_filter_blocks;
    table_options_.index_type = config.index_type;
    table_options_.partition_filters = config.partition_filters;
    ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
    SstPointLookup lookup(reader_.get());

    LookupTrace trace = PointLookup(&lookup, KeyAt(60));
    ASSERT_OK(trace.status);
    ASSERT_EQ(trace.value, ValueOf(60));
    ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
    reader_.reset();
  }

  // A user-defined index.
  table_options_.cache_index_and_filter_blocks = false;
  table_options_.index_type = BlockBasedTableOptions::kBinarySearch;
  table_options_.partition_filters = false;
  table_options_.user_defined_index_factory =
      std::make_shared<trie_index::TrieIndexFactory>();
  table_options_.index_mode = BlockBasedTableOptions::IndexMode::kCustomDefault;
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  LookupTrace trace = PointLookup(&lookup, KeyAt(80));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(80));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  reader_.reset();

  // mmap reads.
  table_options_.user_defined_index_factory.reset();
  table_options_.index_mode = BlockBasedTableOptions().index_mode;
  options_.allow_mmap_reads = true;
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup mmap_lookup(reader_.get());
  trace = PointLookup(&mmap_lookup, KeyAt(80));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(80));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  reader_.reset();
  options_.allow_mmap_reads = false;
  options_.table_factory.reset(NewBlockBasedTableFactory(table_options_));

  // Embedded blob values: every value here is stored as an embedded blob.
  {
    SstFileWriterEmbeddedBlobOptions embedded_blob_options;
    embedded_blob_options.min_blob_size = 6;
    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
    for (int i = 0; i < kNumKeys; i += 2) {
      ASSERT_OK(writer.Put(KeyAt(i), ValueOf(i)));
    }
    ASSERT_OK(writer.Finish());
  }
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(sst_name_));
  SstPointLookup blob_lookup(reader_.get());
  trace = PointLookup(&blob_lookup, KeyAt(80));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(80));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  reader_.reset();

  // User-defined timestamps. The lookup key carries the read timestamp.
  options_.comparator = test::BytewiseComparatorWithU64TsWrapper();
  {
    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.Open(sst_name_));
    for (int i = 0; i < kNumKeys; i += 2) {
      ASSERT_OK(writer.Put(KeyAt(i), EncodeAsUint64(1), ValueOf(i)));
    }
    ASSERT_OK(writer.Finish());
  }
  reader_ = std::make_unique<SstFileReader>(options_);
  ASSERT_OK(reader_->Open(sst_name_));
  SstPointLookup ts_lookup(reader_.get());
  const std::string ts_key = KeyAt(80) + EncodeAsUint64(2);
  trace = PointLookup(&ts_lookup, ts_key);
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(80));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));
  reader_.reset();
}

TEST_F(SstPointLookupTest, ReopenOnUnsupportedFileRunsBaseCoGet) {
  // SstFileReader::Open() may open another file on the same reader. It
  // destroys the old table and checks again whether the new file supports the
  // handoff, so an SstPointLookup on the reader follows the new file.
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());
  LookupTrace trace = PointLookup(&lookup, KeyAt(60));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(60));
  ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));

  // The index type and the partitioned filter come from the file, so the
  // reader options stay the same.
  const std::string partitioned_sst = sst_name_ + "_partitioned";
  {
    BlockBasedTableOptions partitioned_options = table_options_;
    partitioned_options.index_type =
        BlockBasedTableOptions::kTwoLevelIndexSearch;
    partitioned_options.partition_filters = true;
    Options write_options = options_;
    write_options.table_factory.reset(
        NewBlockBasedTableFactory(partitioned_options));
    SstFileWriter writer(soptions_, write_options);
    ASSERT_OK(writer.Open(partitioned_sst));
    for (int i = 0; i < kNumKeys; i += 2) {
      ASSERT_OK(writer.Put(KeyAt(i), ValueOf(i)));
    }
    ASSERT_OK(writer.Finish());
  }
  ASSERT_OK(reader_->Open(partitioned_sst));
  trace = PointLookup(&lookup, KeyAt(80));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(80));
  ASSERT_NO_FATAL_FAILURE(AssertRanBaseCoGet(trace));

  // Open the supported file again. The second lookup of a key finds its data
  // block in the block cache and finishes in Get() on the calling thread.
  ASSERT_OK(reader_->Open(sst_name_));
  trace = PointLookup(&lookup, KeyAt(100));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(100));
  ASSERT_EQ(trace.filter_threads.size(), 1U);
  ASSERT_EQ(trace.filter_threads[0], trace.caller_before);
  trace = PointLookup(&lookup, KeyAt(100));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(100));
  ASSERT_FALSE(trace.pending);
  ASSERT_NO_FATAL_FAILURE(AssertStayedOnCaller(trace));
  reader_.reset();
  ASSERT_OK(env_->DeleteFile(partitioned_sst));
}

TEST_F(SstPointLookupTest, NoRingReadExecutorFallsBackToSyncRead) {
  // A read executor whose EventBase uses the default backend, not io_uring. A
  // read submitted on it falls back to a synchronous read.
  folly::IOThreadPoolExecutor no_ring_executor(1);
  std::thread::id no_ring_thread;
  no_ring_executor.getEventBase()->runInEventBaseThreadAndWait(
      [&] { no_ring_thread = std::this_thread::get_id(); });
  UseReadExecutor(&no_ring_executor);
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());

  LookupTrace trace = PointLookup(&lookup, KeyAt(70));
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(70));
  ASSERT_EQ(trace.handoffs, 1);
  ASSERT_EQ(trace.tail_threads.size(), 1U);
  ASSERT_EQ(trace.tail_threads[0], no_ring_thread);
  ASSERT_EQ(trace.caller_before, trace.caller_after);
  ASSERT_EQ(Ticker(FILE_SUBMIT_ASYNC_READ_FALLBACK), 1);
  reader_.reset();
}

TEST_F(SstPointLookupTest, CallerOnReadEventBaseRunsInline) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  folly::EventBase* read_event_base =
      options_.env->GetFileSystem()->GetReadExecutor()->getEventBase();
  ASSERT_NE(read_event_base, nullptr);
  SstPointLookup lookup(reader_.get());

  LookupTrace trace =
      PointLookup(&lookup, KeyAt(50), ReadOptions(), read_event_base);
  ASSERT_OK(trace.status);
  ASSERT_EQ(trace.value, ValueOf(50));
  ASSERT_TRUE(trace.pending);
  ASSERT_EQ(trace.handoffs, 0);
  ASSERT_EQ(trace.tail_threads.size(), 1U);
  ASSERT_EQ(trace.tail_threads[0], trace.caller_before);
  ASSERT_EQ(trace.submits, 1);
  ASSERT_EQ(trace.fallbacks, ExpectedFallbacks(/*submits=*/1));
}

TEST_F(SstPointLookupTest, StatsRules) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  std::string warm_value;
  ASSERT_OK(reader_->Get(ReadOptions(), KeyAt(10), &warm_value));
  SstPointLookup lookup(reader_.get());

  // Get() counts on the calling thread and keeps its perf level, as
  // SstFileReader::Get() does.
  SetPerfLevel(PerfLevel::kEnableCount);
  get_perf_context()->Reset();
  PinnableSlice value;
  Status s;
  ASSERT_TRUE(lookup.Get(ReadOptions(), KeyAt(10), &value, &s));
  ASSERT_OK(s);
  ASSERT_EQ(get_perf_context()->block_cache_hit_count, 1);
  ASSERT_EQ(GetPerfLevel(), PerfLevel::kEnableCount);
  SetPerfLevel(PerfLevel::kDisable);

  // The task follows the CoroDB rule: starting it captures the perf level of
  // the thread and resets it to disabled.
  PerfLevel level_after_task = PerfLevel::kEnableCount;
  Status task_status;
  folly::coro::blockingWait(folly::coro::co_withExecutor(
      folly::getKeepAliveToken(caller_executor_.get()),
      [](SstPointLookup* l, std::string k, Status* status,
         PerfLevel* level) -> folly::coro::Task<void> {
        PinnableSlice v;
        // A sentinel that Get() overwrites only when it returns true.
        Status get_status = Status::Aborted("not set by Get()");
        const bool done = l->Get(ReadOptions(), k, &v, &get_status);
        if (done) {
          *status = Status::Aborted("expected a pending read, got " +
                                    get_status.ToString());
          co_return;
        }
        EXPECT_EQ(get_status.code(), Status::Code::kAborted);
        SetPerfLevel(PerfLevel::kEnableCount);
        *status = co_await l->ReadPending();
        *level = GetPerfLevel();
      }(&lookup, KeyAt(30), &task_status, &level_after_task)));
  ASSERT_OK(task_status);
  ASSERT_EQ(level_after_task, PerfLevel::kDisable);
}

TEST_F(SstPointLookupTest, TailRunsWithCallerStatsConfig) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  SstPointLookup lookup(reader_.get());

  // The caller uses a perf level that no read executor thread has, so the
  // level that the tail sees shows whose configuration it runs with.
  constexpr PerfLevel kCallerLevel = PerfLevel::kEnableTimeExceptForMutex;
  std::thread::id caller_thread;
  std::thread::id tail_thread;
  PerfLevel tail_level = PerfLevel::kUninitialized;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::GetLateHandoffTailFromCursor:Start", [&](void*) {
        tail_thread = std::this_thread::get_id();
        tail_level = GetPerfLevel();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status task_status;
  folly::coro::blockingWait(folly::coro::co_withExecutor(
      folly::getKeepAliveToken(caller_executor_.get()),
      [&]() -> folly::coro::Task<void> {
        caller_thread = std::this_thread::get_id();
        PinnableSlice v;
        // A sentinel that Get() overwrites only when it returns true.
        Status get_status = Status::Aborted("not set by Get()");
        // The key must stay alive until the task ends.
        const std::string key = KeyAt(30);
        const bool done = lookup.Get(ReadOptions(), key, &v, &get_status);
        if (done) {
          task_status = Status::Aborted("expected a pending read, got " +
                                        get_status.ToString());
          co_return;
        }
        EXPECT_EQ(get_status.code(), Status::Code::kAborted);
        SetPerfLevel(kCallerLevel);
        task_status = co_await lookup.ReadPending();
        SetPerfLevel(PerfLevel::kDisable);
      }()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(task_status);
  // The tail moved to the read executor and ran with the caller's captured
  // configuration, as the work of CoroDB::CoGet() does.
  ASSERT_NE(tail_thread, caller_thread);
  ASSERT_EQ(tail_level, kCallerLevel);
}

TEST_F(SstPointLookupTest, DestroyUnstartedTask) {
  UseAnyReadExecutor();
  ASSERT_NO_FATAL_FAILURE(CreateTableAndOpen());
  {
    // Declared before the handle, so the handle, the key and the value are
    // destroyed before this unstarted task, which the contract allows.
    std::optional<folly::coro::Task<Status>> late_task;
    SstPointLookup lookup(reader_.get());
    PinnableSlice value;
    // A sentinel that Get() overwrites only when it returns true.
    Status s = Status::Aborted("not set by Get()");
    const std::string key = KeyAt(90);
    ASSERT_FALSE(lookup.Get(ReadOptions(), key, &value, &s));
    {
      folly::coro::Task<Status> task = lookup.ReadPending();
    }
    // The handle runs the next lookup as usual.
    LookupTrace trace = PointLookup(&lookup, KeyAt(90));
    ASSERT_OK(trace.status);
    ASSERT_EQ(trace.value, ValueOf(90));
    ASSERT_TRUE(trace.pending);
    ASSERT_NO_FATAL_FAILURE(AssertHandedOffOnce(trace, /*expected_submits=*/1));

    // Leave a pending lookup with an unstarted task, then destroy the handle
    // first.
    PinnableSlice other_value;
    const std::string other_key = KeyAt(190);
    ASSERT_FALSE(lookup.Get(ReadOptions(), other_key, &other_value, &s));
    late_task.emplace(lookup.ReadPending());
    // Get() leaves `s` unset when it returns false.
    ASSERT_EQ(s.code(), Status::Code::kAborted);
  }
}
#endif  // USE_COROUTINES

TEST_F(SstFileReaderTest, MultiGetBatchBoundaries) {
  constexpr size_t kNumKeys = MultiGetContext::MAX_BATCH_SIZE * 2 + 1;
  std::vector<std::string> key_storage;
  key_storage.reserve(kNumKeys);

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.Open(sst_name_));
  for (size_t i = 0; i < kNumKeys; ++i) {
    key_storage.emplace_back(EncodeAsString(i));
    ASSERT_OK(writer.Put(key_storage.back(), key_storage.back()));
  }
  ASSERT_OK(writer.Finish());

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  std::vector<Slice> keys;
  std::vector<std::string> expected_values;
  keys.reserve(key_storage.size());
  expected_values.reserve(key_storage.size());
  for (size_t i = 0; i < kNumKeys; ++i) {
    const size_t key_index = (i * 17) % kNumKeys;
    keys.emplace_back(key_storage[key_index]);
    expected_values.emplace_back(key_storage[key_index]);
  }

  std::vector<std::string> values;
  std::vector<Status> statuses = reader.MultiGet(ReadOptions(), keys, &values);
  ASSERT_EQ(statuses.size(), kNumKeys);
  for (size_t i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(statuses[i]);
  }
  ASSERT_EQ(values, expected_values);

  statuses = reader.MultiGet(ReadOptions(), {}, &values);
  ASSERT_TRUE(statuses.empty());
  ASSERT_TRUE(values.empty());

#if USE_COROUTINES
  statuses = folly::coro::blockingWait(
      CoroDB::CoMultiGet(&reader, ReadOptions(), keys, &values));
  ASSERT_EQ(statuses.size(), kNumKeys);
  for (size_t i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(statuses[i]);
  }
  ASSERT_EQ(values, expected_values);

  statuses = folly::coro::blockingWait(
      CoroDB::CoMultiGet(&reader, ReadOptions(), {}, &values));
  ASSERT_TRUE(statuses.empty());
  ASSERT_TRUE(values.empty());
#endif  // USE_COROUTINES
}

class FailingAppendWritableFile : public FSWritableFileOwnerWrapper {
 public:
  FailingAppendWritableFile(std::unique_ptr<FSWritableFile>&& target,
                            std::atomic<bool>* fail_writes)
      : FSWritableFileOwnerWrapper(std::move(target)),
        fail_writes_(fail_writes) {}

  IOStatus Append(const Slice& data, const IOOptions& options,
                  IODebugContext* dbg) override {
    if (fail_writes_->load()) {
      return IOStatus::IOError("Injected embedded blob append failure");
    }
    return FSWritableFileOwnerWrapper::Append(data, options, dbg);
  }

  IOStatus Append(const Slice& data, const IOOptions& options,
                  const DataVerificationInfo& verification_info,
                  IODebugContext* dbg) override {
    if (fail_writes_->load()) {
      return IOStatus::IOError("Injected embedded blob append failure");
    }
    return FSWritableFileOwnerWrapper::Append(data, options, verification_info,
                                              dbg);
  }

 private:
  std::atomic<bool>* fail_writes_;
};

class FailingAppendFileSystem : public FileSystemWrapper {
 public:
  explicit FailingAppendFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailingAppendFileSystem"; }

  IOStatus NewWritableFile(const std::string& fname,
                           const FileOptions& file_opts,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    IOStatus s = target()->NewWritableFile(fname, file_opts, result, dbg);
    if (s.ok()) {
      result->reset(
          new FailingAppendWritableFile(std::move(*result), &fail_writes_));
    }
    return s;
  }

  void SetFailWrites(bool fail_writes) { fail_writes_.store(fail_writes); }

 private:
  std::atomic<bool> fail_writes_{false};
};

const uint64_t kNumKeys = 100;

TEST_F(SstFileReaderTest, Basic) {
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (uint64_t i = 0; i < kNumKeys; i++) {
    keys.emplace_back(EncodeAsString(i));
  }
  CreateFileAndCheck(keys);
}

TEST_F(SstFileReaderTest, ReportsFileReads) {
  class CountingFileReadListener : public EventListener {
   public:
    bool ShouldBeNotifiedOnFileIO() override { return true; }

    void OnFileReadFinish(const FileOperationInfo& info) override {
      if (info.status.ok()) {
        read_count_.fetch_add(1);
        read_bytes_.fetch_add(info.length);
      }
    }

    uint64_t read_count() const { return read_count_.load(); }
    uint64_t read_bytes() const { return read_bytes_.load(); }

   private:
    std::atomic<uint64_t> read_count_{0};
    std::atomic<uint64_t> read_bytes_{0};
  };

  CreateFile(sst_name_, {"a", "b", "c"});

  options_.statistics = CreateDBStatistics();
  options_.statistics->set_stats_level(StatsLevel::kAll);
  auto listener = std::make_shared<CountingFileReadListener>();
  options_.listeners.emplace_back(listener);

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  EXPECT_GT(options_.statistics->getTickerCount(NON_LAST_LEVEL_READ_COUNT), 0);
  EXPECT_GT(options_.statistics->getTickerCount(NON_LAST_LEVEL_READ_BYTES), 0);
  HistogramData sst_read_micros;
  options_.statistics->histogramData(SST_READ_MICROS, &sst_read_micros);
  EXPECT_GT(sst_read_micros.count, 0);
  EXPECT_GT(listener->read_count(), 0);
  EXPECT_GT(listener->read_bytes(), 0);
}

TEST_F(SstFileReaderTest, MultiGetExceedingMaxBatchSize) {
  // A MultiGetContext holds at most MAX_BATCH_SIZE keys, so a larger request
  // has to be split into batches. Query the keys in descending order and mix
  // in absent ones so that results have to survive the sort back into the
  // caller's order.
  const size_t num_keys = MultiGetContext::MAX_BATCH_SIZE * 2 + 5;

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.Open(sst_name_));
  for (size_t i = 0; i < num_keys; ++i) {
    ASSERT_OK(writer.Put(EncodeAsString(i), "val" + std::to_string(i)));
  }
  ASSERT_OK(writer.Finish());

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  std::vector<std::string> key_storage;
  std::vector<std::string> expected_values;
  std::vector<bool> expected_found;
  for (size_t i = num_keys; i > 0; --i) {
    key_storage.emplace_back(EncodeAsString(i - 1));
    expected_values.emplace_back("val" + std::to_string(i - 1));
    expected_found.push_back(true);

    key_storage.emplace_back("absent" + std::to_string(i - 1));
    // A key that is not in the file leaves its output slot untouched.
    expected_values.emplace_back("");
    expected_found.push_back(false);
  }
  std::vector<Slice> keys(key_storage.begin(), key_storage.end());

  auto found_flags = [](const std::vector<Status>& statuses) {
    std::vector<bool> found;
    found.reserve(statuses.size());
    for (const Status& s : statuses) {
      EXPECT_TRUE(s.ok() || s.IsNotFound()) << s.ToString();
      found.push_back(s.ok());
    }
    return found;
  };

  std::vector<std::string> values;
  std::vector<Status> statuses = reader.MultiGet(ReadOptions(), keys, &values);
  EXPECT_EQ(found_flags(statuses), expected_found);
  EXPECT_EQ(values, expected_values);

  std::vector<PinnableSlice> pinnable_values;
  std::vector<Status> pinnable_statuses =
      reader.MultiGet(ReadOptions(), keys, &pinnable_values);
  std::vector<std::string> pinnable_as_strings;
  pinnable_as_strings.reserve(pinnable_values.size());
  for (const PinnableSlice& value : pinnable_values) {
    pinnable_as_strings.emplace_back(value.data(), value.size());
  }
  EXPECT_EQ(found_flags(pinnable_statuses), expected_found);
  EXPECT_EQ(pinnable_as_strings, expected_values);
}

TEST_F(SstFileReaderTest, EmbeddedBlobRoundTrip) {
  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 6;
  const std::string embedded_value(4096, 'v');
  const std::string embedded_default_column_value(4096, 'd');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  ASSERT_OK(writer.Put("a", "tiny"));
  ASSERT_OK(writer.Put("b", embedded_value));
  ASSERT_OK(writer.PutEntity(
      "c", {{kDefaultWideColumnName, embedded_default_column_value},
            {"meta", "x"}}));

  ExternalSstFileInfo file_info;
  ASSERT_OK(writer.Finish(&file_info));
  ASSERT_GT(file_info.file_size, 0);

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  ASSERT_OK(reader.VerifyChecksum());

  std::string value;
  ASSERT_OK(reader.Get(ReadOptions(), "a", &value));
  ASSERT_EQ(value, "tiny");
  ASSERT_OK(reader.Get(ReadOptions(), "b", &value));
  ASSERT_EQ(value, embedded_value);
  ASSERT_OK(reader.Get(ReadOptions(), "c", &value));
  ASSERT_EQ(value, embedded_default_column_value);

  std::vector<std::string> key_storage = {"a", "b", "c"};
  std::vector<Slice> keys;
  keys.reserve(key_storage.size());
  for (const std::string& key : key_storage) {
    keys.emplace_back(key);
  }
  std::vector<std::string> values;
  std::vector<Status> statuses = reader.MultiGet(ReadOptions(), keys, &values);
  ASSERT_EQ(statuses.size(), keys.size());
  ASSERT_EQ(values.size(), keys.size());
  for (const Status& status : statuses) {
    ASSERT_OK(status);
  }
  EXPECT_EQ(values[0], "tiny");
  EXPECT_EQ(values[1], embedded_value);
  EXPECT_EQ(values[2], embedded_default_column_value);

  std::unique_ptr<Iterator> iter(reader.NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), "a");
  EXPECT_EQ(iter->value(), "tiny");
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), "b");
  EXPECT_EQ(iter->value(), embedded_value);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ(iter->key(), "c");
  EXPECT_EQ(iter->value(), embedded_default_column_value);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  // Embedded-blob SSTs disable index value delta encoding so blob records can
  // be written interleaved with data blocks.
  std::shared_ptr<const TableProperties> props = reader.GetTableProperties();
  ASSERT_NE(props, nullptr);
  EXPECT_EQ(props->index_value_is_delta_encoded, 0);
  ASSERT_TRUE(props->referenced_blob_bytes.has_value());
  // Embedded blob records live in the SST and do not consume external blob
  // file space.
  EXPECT_EQ(*props->referenced_blob_bytes, 0U);

  EmbeddedBlobStats stats;
  GetEmbeddedBlobStats(&reader, &stats);
  EXPECT_EQ(stats.blob_count, 2);
  EXPECT_GT(stats.payload_bytes, 0);
}

// Invariant: the internal block-based table iterator must never expose an
// unresolved same-file kTypeBlobIndex internal key through key(). With
// index_type=kBinarySearchWithFirstKey and allow_unprepared_value, the iterator
// can sit in the is_at_first_key_from_index_ state and return the raw first key
// from the index (type kTypeBlobIndex) while value() resolves the same-file
// blob to its plain payload. DBIter happens to tolerate this (it re-parses the
// key after PrepareValue), but other internal-iterator consumers must not see
// an unresolved same-file blob index. Forcing one entry per data block makes
// every embedded blob the first key of a block, exercising the deferred path on
// SeekToFirst, forward block transitions, and Seek.
TEST_F(SstFileReaderTest, EmbeddedBlobIteratorKeyTypeWithFirstKeyIndex) {
  BlockBasedTableOptions bbto;
  bbto.index_type =
      BlockBasedTableOptions::IndexType::kBinarySearchWithFirstKey;
  // Soft limit of 1 byte starts a new data block after every entry.
  bbto.block_size = 1;
  options_.table_factory.reset(NewBlockBasedTableFactory(bbto));

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 8;
  const std::string big1(1024, 'x');
  const std::string big2(1024, 'y');
  const std::string big3(1024, 'z');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  ASSERT_OK(writer.Put("k1", big1));
  ASSERT_OK(writer.Put("k2", big2));
  ASSERT_OK(writer.Put("k3", big3));
  ASSERT_OK(writer.Finish());

  // Open a BlockBasedTable reader directly so we can request an internal
  // iterator with allow_unprepared_value=true. The public SstFileReader
  // iterator uses allow_unprepared_value=false, which never defers.
  ImmutableOptions ioptions(options_);
  MutableCFOptions moptions(options_);
  InternalKeyComparator icomp(options_.comparator);

  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(sst_name_, &file_size));

  std::unique_ptr<FSRandomAccessFile> file;
  ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(sst_name_, FileOptions(),
                                                       &file, nullptr));
  std::unique_ptr<RandomAccessFileReader> file_reader(
      new RandomAccessFileReader(std::move(file), sst_name_));

  ReadOptions read_opts;
  read_opts.verify_checksums = true;
  TableReaderOptions table_reader_options(
      ioptions, moptions.prefix_extractor, moptions.compression_manager.get(),
      soptions_, icomp, /*block_protection_bytes_per_key=*/0);
  std::unique_ptr<TableReader> table_reader;
  ASSERT_OK(options_.table_factory->NewTableReader(
      read_opts, table_reader_options, std::move(file_reader), file_size,
      &table_reader, /*prefetch_index_and_filter_in_cache=*/true));

  std::unique_ptr<InternalIterator> iter(table_reader->NewIterator(
      read_opts, moptions.prefix_extractor.get(), /*arena=*/nullptr,
      /*skip_filters=*/false, TableReaderCaller::kUncategorized,
      /*compaction_readahead_size=*/0, /*allow_unprepared_value=*/true));

  auto check_current = [&](const std::string& user_key,
                           const std::string& value) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_OK(iter->status());
    // key() must already present the resolved value type, never the raw
    // same-file blob index type.
    ParsedInternalKey parsed;
    ASSERT_OK(ParseInternalKey(iter->key(), &parsed, /*log_err_key=*/true));
    EXPECT_EQ(parsed.user_key, user_key);
    EXPECT_NE(parsed.type, kTypeBlobIndex);
    EXPECT_EQ(parsed.type, kTypeValue);
    ASSERT_TRUE(iter->PrepareValue());
    EXPECT_EQ(iter->value(), value);
  };

  const std::vector<std::pair<std::string, std::string>> expected = {
      {"k1", big1}, {"k2", big2}, {"k3", big3}};

  size_t idx = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++idx) {
    ASSERT_LT(idx, expected.size());
    check_current(expected[idx].first, expected[idx].second);
  }
  ASSERT_OK(iter->status());
  EXPECT_EQ(idx, expected.size());

  // Seek directly onto a block whose first key is an embedded blob.
  InternalKey seek_target("k2", kMaxSequenceNumber, kValueTypeForSeek);
  iter->Seek(seek_target.Encode());
  check_current("k2", big2);
}

// Regression test for a use-after-free in EmbeddedBlobResolvingIterator:
// calling key() followed by value() on the same entry must not invalidate the
// Slice previously returned by key(). The bug was that MaterializeValue()
// (triggered by value()) could overwrite resolved_internal_key_ via
// move-assignment, freeing the buffer that the key() Slice pointed to.
TEST_F(SstFileReaderTest, EmbeddedBlobKeyStableAcrossValueCall) {
  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 8;
  const std::string big_value(4096, 'v');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  ASSERT_OK(writer.Put("key1", big_value));
  ASSERT_OK(writer.Put("key2", big_value));
  ASSERT_OK(writer.Finish());

  // Open a BlockBasedTable reader directly to get an InternalIterator,
  // mimicking what CompactionIterator does.
  ImmutableOptions ioptions(options_);
  MutableCFOptions moptions(options_);
  InternalKeyComparator icomp(options_.comparator);

  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(sst_name_, &file_size));

  std::unique_ptr<FSRandomAccessFile> file;
  ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(sst_name_, FileOptions(),
                                                       &file, nullptr));
  std::unique_ptr<RandomAccessFileReader> file_reader(
      new RandomAccessFileReader(std::move(file), sst_name_));

  ReadOptions read_opts;
  TableReaderOptions table_reader_options(
      ioptions, moptions.prefix_extractor, moptions.compression_manager.get(),
      soptions_, icomp, /*block_protection_bytes_per_key=*/0);
  std::unique_ptr<TableReader> table_reader;
  ASSERT_OK(options_.table_factory->NewTableReader(
      read_opts, table_reader_options, std::move(file_reader), file_size,
      &table_reader, /*prefetch_index_and_filter_in_cache=*/true));

  // Use allow_unprepared_value=false so values are always materialized.
  std::unique_ptr<InternalIterator> iter(table_reader->NewIterator(
      read_opts, moptions.prefix_extractor.get(), /*arena=*/nullptr,
      /*skip_filters=*/false, TableReaderCaller::kCompaction));

  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());

  // Mimic CompactionIterator: save key Slice, then call value().
  Slice saved_key = iter->key();
  // Copy the key data for comparison (before value() potentially invalidates).
  std::string expected_key(saved_key.data(), saved_key.size());

  // Calling value() triggers MaterializeValue(). Before the fix, this would
  // free the buffer backing saved_key.
  Slice val = iter->value();
  ASSERT_EQ(val, big_value);

  // Verify the key Slice is still valid (not pointing to freed memory).
  // Under ASAN, this would catch a heap-use-after-free without the fix.
  ParsedInternalKey parsed;
  ASSERT_OK(ParseInternalKey(saved_key, &parsed, /*log_err_key=*/true));
  EXPECT_EQ(parsed.user_key, "key1");
  EXPECT_EQ(parsed.type, kTypeValue);

  // Also verify the key data hasn't changed.
  EXPECT_EQ(Slice(expected_key), saved_key);

  // Advance and repeat for the second entry.
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  saved_key = iter->key();
  val = iter->value();
  ASSERT_EQ(val, big_value);
  ASSERT_OK(ParseInternalKey(saved_key, &parsed, /*log_err_key=*/true));
  EXPECT_EQ(parsed.user_key, "key2");
  EXPECT_EQ(parsed.type, kTypeValue);
}

TEST_F(SstFileReaderTest, EmbeddedBlobRequiresFormatVersion7) {
  Options options = options_;
  BlockBasedTableOptions table_options;
  table_options.format_version = 6;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  SstFileWriter writer(soptions_, options);
  Status s = writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options);
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
}

TEST_F(SstFileReaderTest, EmbeddedBlobCompressionOptionsIgnored) {
  const std::string value(16 * 1024, 'x');

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 1;
  embedded_blob_options.compression_type = kSnappyCompression;
  embedded_blob_options.compression_options.SetMinRatio(100.0);

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  ASSERT_OK(writer.Put("a", value));
  ASSERT_OK(writer.Finish());

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  std::string read_value;
  ASSERT_OK(reader.Get(ReadOptions(), "a", &read_value));
  ASSERT_EQ(read_value, value);

  EmbeddedBlobStats stats;
  GetEmbeddedBlobStats(&reader, &stats);
  EXPECT_EQ(stats.blob_count, 1);
  EXPECT_EQ(stats.payload_bytes, value.size());
}

TEST_F(SstFileReaderTest, EmbeddedBlobDefaultMinBlobSize) {
  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  const std::string small_value(2047, 's');
  const std::string large_value(2048, 'l');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  ASSERT_OK(writer.Put("a", small_value));
  ASSERT_OK(writer.Put("b", large_value));
  ASSERT_OK(writer.Finish());

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  std::string read_value;
  ASSERT_OK(reader.Get(ReadOptions(), "a", &read_value));
  ASSERT_EQ(read_value, small_value);
  ASSERT_OK(reader.Get(ReadOptions(), "b", &read_value));
  ASSERT_EQ(read_value, large_value);

  EmbeddedBlobStats stats;
  GetEmbeddedBlobStats(&reader, &stats);
  EXPECT_EQ(stats.blob_count, 1);
  EXPECT_EQ(stats.payload_bytes, large_value.size());
}

TEST_F(SstFileReaderTest, EmbeddedBlobInterleavedLayout) {
  // Force one entry per data block so blob records (written inline as values
  // are added) end up interleaved between data blocks rather than buffered in a
  // strict front prefix.
  BlockBasedTableOptions bbto;
  bbto.block_size = 1;
  options_.table_factory.reset(NewBlockBasedTableFactory(bbto));

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 64;
  const std::string large0(4096, '0');
  const std::string large1(4096, '1');
  const std::string large2(4096, '2');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  // The first entry is small, so data block 0 is flushed (at file offset 0)
  // before any blob record is written.
  ASSERT_OK(writer.Put("a", "tiny"));
  ASSERT_OK(writer.Put("b", large0));
  ASSERT_OK(writer.Put("c", "tiny"));
  ASSERT_OK(writer.Put("d", large1));
  ASSERT_OK(writer.Put("e", "tiny"));
  ASSERT_OK(writer.Put("f", large2));
  ASSERT_OK(writer.Finish());

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  ASSERT_OK(reader.VerifyChecksum());

  // Index value delta encoding is off for embedded-blob SSTs (the mechanism
  // that allows interleaving blob records with data blocks), and there is more
  // than one data block.
  std::shared_ptr<const TableProperties> props = reader.GetTableProperties();
  ASSERT_NE(props, nullptr);
  EXPECT_EQ(props->index_value_is_delta_encoded, 0);
  EXPECT_GT(props->num_data_blocks, 1);

  // The blob records are interleaved with data blocks rather than buffered as a
  // contiguous front prefix: immediately after the first blob record sits a
  // data block, not the second blob's payload (which is what a strict prefix
  // layout would place there).
  const size_t first_record_size = large0.size() + kSimpleGen2BlobTrailerSize;
  std::string after_first_record;
  ReadFileBytes(sst_name_, first_record_size, 32, &after_first_record);
  EXPECT_NE(after_first_record, std::string(32, '1'));

  EmbeddedBlobStats stats;
  GetEmbeddedBlobStats(&reader, &stats);
  EXPECT_EQ(stats.blob_count, 3);
  EXPECT_EQ(stats.payload_bytes, large0.size() + large1.size() + large2.size());

  // All values, large and small, read back correctly.
  const std::vector<std::pair<std::string, std::string>> expected = {
      {"a", "tiny"}, {"b", large0}, {"c", "tiny"},
      {"d", large1}, {"e", "tiny"}, {"f", large2}};
  std::string value;
  for (const auto& kv : expected) {
    ASSERT_OK(reader.Get(ReadOptions(), kv.first, &value));
    EXPECT_EQ(value, kv.second);
  }

  std::unique_ptr<Iterator> iter(reader.NewIterator(ReadOptions()));
  size_t idx = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_LT(idx, expected.size());
    EXPECT_EQ(iter->key(), expected[idx].first);
    EXPECT_EQ(iter->value(), expected[idx].second);
    ++idx;
  }
  ASSERT_OK(iter->status());
  EXPECT_EQ(idx, expected.size());
}

// format_version >= 8 lets embedded-blob SSTs use index value-delta encoding:
// the interleaved blob records make some data blocks non-contiguous, and those
// index entries use the in-value escape (see IndexValue::EncodeTo) while the
// rest are delta encoded. This verifies correct round-trip at fv8 and that fv8
// (unlike fv7) marks the index as delta encoded, all with a > 1 index restart
// interval so deltas (and the escape) are actually produced.
TEST_F(SstFileReaderTest, EmbeddedBlobValueDeltaEscapeFv8) {
  // Writing the unpublished draft format_version 8 requires this opt-in.
  SaveAndRestore<bool> allow_draft(&TEST_AllowUnsupportedFormatVersion(), true);

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 64;

  // Interleave small (inline) and large (embedded-blob) values so that some
  // data blocks follow a blob record (non-contiguous -> escape) and some do
  // not (contiguous -> delta).
  std::vector<std::pair<std::string, std::string>> expected;
  for (int i = 0; i < 200; ++i) {
    char keybuf[16];
    snprintf(keybuf, sizeof(keybuf), "%06d", i);
    std::string key(keybuf);
    std::string value =
        (i % 2 == 0) ? std::string(4096, static_cast<char>('a' + (i % 26)))
                     : ("tiny" + std::to_string(i));
    expected.emplace_back(std::move(key), std::move(value));
  }

  auto build_and_read = [&](uint32_t format_version, bool* index_delta_encoded,
                            int* escape_count, std::vector<std::string>* got) {
    BlockBasedTableOptions bbto;
    bbto.format_version = format_version;
    bbto.block_size = 1;                    // one entry per data block
    bbto.index_block_restart_interval = 4;  // > 1 so value delta encoding is on
    options_.table_factory.reset(NewBlockBasedTableFactory(bbto));

    // Count index entries actually written with the in-value escape, rather
    // than inferring it from the layout.
    *escape_count = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "IndexValue::EncodeTo:ValueDeltaEscape",
        [escape_count](void*) { ++*escape_count; });
    SyncPoint::GetInstance()->EnableProcessing();

    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
    for (const auto& kv : expected) {
      ASSERT_OK(writer.Put(kv.first, kv.second));
    }
    ASSERT_OK(writer.Finish());

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    SstFileReader reader(options_);
    ASSERT_OK(reader.Open(sst_name_));
    ASSERT_OK(reader.VerifyChecksum());

    std::shared_ptr<const TableProperties> props = reader.GetTableProperties();
    ASSERT_NE(props, nullptr);
    *index_delta_encoded = props->index_value_is_delta_encoded != 0;

    got->clear();
    std::unique_ptr<Iterator> iter(reader.NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ASSERT_OK(iter->status());
      got->push_back(iter->value().ToString());
    }
    ASSERT_OK(iter->status());

    // Point lookups too (exercise index Seek + escape decode).
    std::string value;
    for (const auto& kv : expected) {
      ASSERT_OK(reader.Get(ReadOptions(), kv.first, &value));
      ASSERT_EQ(value, kv.second);
    }
  };

  std::vector<std::string> got7;
  std::vector<std::string> got8;
  bool delta7 = false;
  bool delta8 = false;
  int escapes7 = 0;
  int escapes8 = 0;
  build_and_read(7, &delta7, &escapes7, &got7);
  build_and_read(/*format_version=*/8, &delta8, &escapes8, &got8);

  // Reads identical across versions.
  ASSERT_EQ(static_cast<int>(got8.size()), static_cast<int>(expected.size()));
  ASSERT_EQ(got7, got8);
  std::vector<std::string> expected_values;
  expected_values.reserve(expected.size());
  for (const auto& kv : expected) {
    expected_values.push_back(kv.second);
  }
  ASSERT_EQ(got8, expected_values);

  // Escape entries were actually produced at fv8 (interleaved blob records
  // make some data blocks non-contiguous), and never at fv7.
  EXPECT_GT(escapes8, 0);
  EXPECT_EQ(escapes7, 0);
  // fv7 embedded blobs disable index value delta encoding; fv8 enables it.
  EXPECT_FALSE(delta7);
  EXPECT_TRUE(delta8);
}

TEST_F(SstFileReaderTest, EmbeddedBlobRecordCorruptionDetected) {
  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 1;
  const std::string value(4096, 'v');

  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.OpenWithEmbeddedBlobs(sst_name_, embedded_blob_options));
  // A single large value: its blob record is written first, at file offset 0,
  // so byte 100 falls within the blob payload.
  ASSERT_OK(writer.Put("a", value));
  ASSERT_OK(writer.Finish());

  // Flip a byte inside the embedded blob record's payload. The offset-keyed
  // record checksum is now the only guard against this (no range pre-check).
  {
    std::unique_ptr<RandomRWFile> rw_file;
    ASSERT_OK(env_->NewRandomRWFile(sst_name_, &rw_file, EnvOptions()));
    char scratch = 0;
    Slice chunk;
    ASSERT_OK(rw_file->Read(100, 1, &chunk, &scratch));
    ASSERT_EQ(chunk.size(), 1);
    char corrupted = static_cast<char>(chunk[0] ^ 0xff);
    ASSERT_OK(rw_file->Write(100, Slice(&corrupted, 1)));
    ASSERT_OK(rw_file->Close());
  }

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));

  std::string read_value;
  Status s = reader.Get(ReadOptions(), "a", &read_value);
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();
}

TEST_F(SstFileReaderTest, EmbeddedBlobAppendErrorsSurfaceEarly) {
  std::shared_ptr<FailingAppendFileSystem> fs(
      new FailingAppendFileSystem(env_->GetFileSystem()));
  std::unique_ptr<Env> failing_env(new CompositeEnvWrapper(env_, fs));

  Options options = options_;
  options.env = failing_env.get();
  EnvOptions env_options = soptions_;
  env_options.writable_file_max_buffer_size = 1;

  SstFileWriterEmbeddedBlobOptions embedded_blob_options;
  embedded_blob_options.min_blob_size = 1;

  const std::string put_file = sst_name_ + "_put";
  const std::string entity_file = sst_name_ + "_entity";
  const std::string value(4096, 'v');

  {
    SstFileWriter writer(env_options, options);
    ASSERT_OK(writer.OpenWithEmbeddedBlobs(put_file, embedded_blob_options));
    fs->SetFailWrites(true);
    Status s = writer.Put("a", value);
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    s = writer.Finish();
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    fs->SetFailWrites(false);
  }

  {
    SstFileWriter writer(env_options, options);
    ASSERT_OK(writer.OpenWithEmbeddedBlobs(entity_file, embedded_blob_options));
    fs->SetFailWrites(true);
    Status s =
        writer.PutEntity("a", {{kDefaultWideColumnName, value}, {"meta", "m"}});
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    s = writer.Finish();
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    fs->SetFailWrites(false);
  }

  Status s = env_->DeleteFile(put_file);
  s.PermitUncheckedError();
  s = env_->DeleteFile(entity_file);
  s.PermitUncheckedError();
}

TEST_F(SstFileReaderTest, ParseTableIteratorKey) {
  // Verify that callers of the raw table iterator can decode key metadata
  // through the public SstFileReader API instead of duplicating dbformat.h.
  std::vector<std::string> keys = {EncodeAsString(0), EncodeAsString(1),
                                   EncodeAsString(2)};
  CreateFile(sst_name_, keys);

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  std::unique_ptr<Iterator> iter = reader.NewTableIterator();
  ASSERT_NE(iter, nullptr);
  iter->SeekToFirst();

  ASSERT_TRUE(iter->Valid());
  ParsedEntryInfo parsed_key;
  ASSERT_OK(reader.ParseTableIteratorKey(iter->key(), &parsed_key));
  EXPECT_EQ(parsed_key.user_key, keys[0]);
  EXPECT_EQ(parsed_key.sequence, 0);
  EXPECT_EQ(parsed_key.type, kEntryPut);
  iter->Next();

  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(reader.ParseTableIteratorKey(iter->key(), &parsed_key));
  EXPECT_EQ(parsed_key.user_key, keys[1]);
  EXPECT_EQ(parsed_key.sequence, 0);
  EXPECT_EQ(parsed_key.type, kEntryMerge);
  iter->Next();

  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(reader.ParseTableIteratorKey(iter->key(), &parsed_key));
  EXPECT_EQ(parsed_key.user_key, keys[2]);
  EXPECT_EQ(parsed_key.sequence, 0);
  EXPECT_EQ(parsed_key.type, kEntryDelete);
  iter->Next();

  EXPECT_FALSE(iter->Valid());
}

TEST_F(SstFileReaderTest, ParseTableIteratorKeyFromDbGeneratedSst) {
  // Verify that the parser decodes real DB sequence numbers, not only the
  // zero sequence numbers generated by SstFileWriter-created external files.
  Options options = options_;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  std::string db_name = test::PerThreadDBPath("parse_table_iterator_key_db");
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, db_name, &db));

  std::vector<std::string> keys = {EncodeAsString(0), EncodeAsString(1)};
  ASSERT_OK(db->Put(WriteOptions(), keys[0], "value0"));
  ASSERT_OK(db->Put(WriteOptions(), keys[1], "value1"));
  ASSERT_OK(db->Flush(FlushOptions()));

  std::vector<std::string> live_files;
  uint64_t manifest_file_size = 0;
  ASSERT_OK(db->GetLiveFiles(live_files, &manifest_file_size));
  std::string flushed_file;
  for (const auto& live_file : live_files) {
    if (live_file.substr(live_file.size() - 4) == ".sst") {
      ASSERT_TRUE(flushed_file.empty()) << flushed_file << " " << live_file;
      flushed_file = db_name + live_file;
    }
  }
  ASSERT_FALSE(flushed_file.empty());
  db.reset();

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(flushed_file));
  std::unique_ptr<Iterator> iter = reader.NewTableIterator();
  ASSERT_NE(iter, nullptr);
  iter->SeekToFirst();

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_TRUE(iter->Valid());
    ParsedEntryInfo parsed_key;
    ASSERT_OK(reader.ParseTableIteratorKey(iter->key(), &parsed_key));
    EXPECT_EQ(parsed_key.user_key, keys[i]);
    EXPECT_EQ(parsed_key.sequence, i + 1);
    EXPECT_EQ(parsed_key.type, kEntryPut);
    iter->Next();
  }

  EXPECT_FALSE(iter->Valid());

  ASSERT_OK(DestroyDB(db_name, options));
}

TEST_F(SstFileReaderTest, ParseTableIteratorKeyRejectsShortKey) {
  // Verify that invalid raw table keys fail through the public parser before
  // callers can accidentally interpret a missing internal-key trailer.
  CreateFile(sst_name_,
             {EncodeAsString(0), EncodeAsString(1), EncodeAsString(2)});
  SstFileReader reader(options_);
  ParsedEntryInfo parsed_key;

  const Status status = reader.ParseTableIteratorKey("short", &parsed_key);
  EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
}

TEST_F(SstFileReaderTest, Uint64Comparator) {
  options_.comparator = test::Uint64Comparator();
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (uint64_t i = 0; i < kNumKeys; i++) {
    keys.emplace_back(EncodeAsUint64(i));
  }
  CreateFileAndCheck(keys);
}

TEST_F(SstFileReaderTest, ReadOptionsOutOfScope) {
  // Repro a bug where the SstFileReader depended on its configured ReadOptions
  // outliving it.
  options_.comparator = test::Uint64Comparator();
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (uint64_t i = 0; i < kNumKeys; i++) {
    keys.emplace_back(EncodeAsUint64(i));
  }
  CreateFile(sst_name_, keys);

  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  std::unique_ptr<Iterator> iter;
  {
    // Make sure ReadOptions go out of scope ASAP so we know the iterator
    // operations do not depend on it.
    ReadOptions ropts;
    iter.reset(reader.NewIterator(ropts));
  }
  iter->SeekToFirst();
  while (iter->Valid()) {
    iter->Next();
  }
}

TEST_F(SstFileReaderTest, ReadFileWithGlobalSeqno) {
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (uint64_t i = 0; i < kNumKeys; i++) {
    keys.emplace_back(EncodeAsString(i));
  }
  // Generate a SST file.
  CreateFile(sst_name_, keys);

  // Ingest the file into a db, to assign it a global sequence number.
  Options options;
  options.create_if_missing = true;
  std::string db_name = test::PerThreadDBPath("test_db");
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, db_name, &db));
  // Bump sequence number.
  ASSERT_OK(db->Put(WriteOptions(), keys[0], "foo"));
  ASSERT_OK(db->Flush(FlushOptions()));
  // Ingest the file.
  IngestExternalFileOptions ingest_options;
  ASSERT_OK(db->IngestExternalFile({sst_name_}, ingest_options));
  std::vector<std::string> live_files;
  uint64_t manifest_file_size = 0;
  ASSERT_OK(db->GetLiveFiles(live_files, &manifest_file_size));
  // Get the ingested file.
  std::string ingested_file;
  for (auto& live_file : live_files) {
    if (live_file.substr(live_file.size() - 4, std::string::npos) == ".sst") {
      if (ingested_file.empty() || ingested_file < live_file) {
        ingested_file = live_file;
      }
    }
  }
  ASSERT_FALSE(ingested_file.empty());
  db.reset();

  // Verify the file can be open and read by SstFileReader.
  CheckFile(db_name + ingested_file, keys, true /* check_global_seqno */);

  // Cleanup.
  ASSERT_OK(DestroyDB(db_name, options));
}

TEST_F(SstFileReaderTest, TimestampSizeMismatch) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  // Comparator is not timestamp-aware; calls to APIs taking timestamps should
  // fail.
  ASSERT_NOK(writer.Put("key", EncodeAsUint64(100), "value"));
  ASSERT_NOK(writer.Delete("another_key", EncodeAsUint64(200)));
}

class SstFileReaderTimestampTest : public testing::Test {
 public:
  SstFileReaderTimestampTest() {
    Env* env = Env::Default();
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env, &env_guard_));
    EXPECT_NE(nullptr, env);

    options_.env = env;

    options_.comparator = test::BytewiseComparatorWithU64TsWrapper();

    sst_name_ = test::PerThreadDBPath("sst_file_ts");
  }

  ~SstFileReaderTimestampTest() override {
    EXPECT_OK(options_.env->DeleteFile(sst_name_));
  }

  struct KeyValueDesc {
    KeyValueDesc(std::string k, std::string ts, std::string v)
        : key(std::move(k)), timestamp(std::move(ts)), value(std::move(v)) {}

    std::string key;
    std::string timestamp;
    std::string value;
  };

  struct InputKeyValueDesc : public KeyValueDesc {
    InputKeyValueDesc(std::string k, std::string ts, std::string v, bool is_del,
                      bool use_contig_buf)
        : KeyValueDesc(std::move(k), std::move(ts), std::move(v)),
          is_delete(is_del),
          use_contiguous_buffer(use_contig_buf) {}

    bool is_delete = false;
    bool use_contiguous_buffer = false;
  };

  struct OutputKeyValueDesc : public KeyValueDesc {
    OutputKeyValueDesc(std::string k, std::string ts, std::string v)
        : KeyValueDesc(std::move(k), std::move(ts), std::move(v)) {}
  };

  void CreateFile(const std::vector<InputKeyValueDesc>& descs,
                  ExternalSstFileInfo* file_info = nullptr) {
    SstFileWriter writer(soptions_, options_);

    ASSERT_OK(writer.Open(sst_name_));

    for (const auto& desc : descs) {
      if (desc.is_delete) {
        if (desc.use_contiguous_buffer) {
          std::string key_with_ts(desc.key + desc.timestamp);
          ASSERT_OK(writer.Delete(Slice(key_with_ts.data(), desc.key.size()),
                                  Slice(key_with_ts.data() + desc.key.size(),
                                        desc.timestamp.size())));
        } else {
          ASSERT_OK(writer.Delete(desc.key, desc.timestamp));
        }
      } else {
        if (desc.use_contiguous_buffer) {
          std::string key_with_ts(desc.key + desc.timestamp);
          ASSERT_OK(writer.Put(Slice(key_with_ts.data(), desc.key.size()),
                               Slice(key_with_ts.data() + desc.key.size(),
                                     desc.timestamp.size()),
                               desc.value));
        } else {
          ASSERT_OK(writer.Put(desc.key, desc.timestamp, desc.value));
        }
      }
    }

    ASSERT_OK(writer.Finish(file_info));
  }

  void CheckFile(const std::string& timestamp,
                 const std::vector<OutputKeyValueDesc>& descs) {
    SstFileReader reader(options_);

    ASSERT_OK(reader.Open(sst_name_));
    ASSERT_OK(reader.VerifyChecksum());

    Slice ts_slice(timestamp);

    ReadOptions read_options;
    read_options.timestamp = &ts_slice;

    std::unique_ptr<Iterator> iter(reader.NewIterator(read_options));
    iter->SeekToFirst();

    for (const auto& desc : descs) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), desc.key);
      ASSERT_EQ(iter->timestamp(), desc.timestamp);
      ASSERT_EQ(iter->value(), desc.value);

      iter->Next();
    }

    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }

  // Writes a file holding a single timestamped range tombstone. Each key gets
  // its own exactly sized heap buffer so that reading past one is caught, and
  // `timestamp` is placed right after whichever key `timestamp_follows_end_key`
  // selects -- a lone timestamp can only ever be adjacent to one of the two.
  void CreateFileWithDeleteRange(const std::string& begin_key,
                                 const std::string& end_key,
                                 const std::string& timestamp,
                                 bool timestamp_follows_end_key,
                                 ExternalSstFileInfo* file_info) {
    const std::string& adjacent_key =
        timestamp_follows_end_key ? end_key : begin_key;
    const std::string& lone_key =
        timestamp_follows_end_key ? begin_key : end_key;

    std::unique_ptr<char[]> adjacent_buf(
        new char[adjacent_key.size() + timestamp.size()]);
    memcpy(adjacent_buf.get(), adjacent_key.data(), adjacent_key.size());
    memcpy(adjacent_buf.get() + adjacent_key.size(), timestamp.data(),
           timestamp.size());
    std::unique_ptr<char[]> lone_buf(new char[lone_key.size()]);
    memcpy(lone_buf.get(), lone_key.data(), lone_key.size());

    const Slice adjacent_slice(adjacent_buf.get(), adjacent_key.size());
    const Slice lone_slice(lone_buf.get(), lone_key.size());
    const Slice timestamp_slice(adjacent_buf.get() + adjacent_key.size(),
                                timestamp.size());

    SstFileWriter writer(soptions_, options_);
    ASSERT_OK(writer.Open(sst_name_));
    if (timestamp_follows_end_key) {
      ASSERT_OK(
          writer.DeleteRange(lone_slice, adjacent_slice, timestamp_slice));
    } else {
      ASSERT_OK(
          writer.DeleteRange(adjacent_slice, lone_slice, timestamp_slice));
    }
    ASSERT_OK(writer.Finish(file_info));
  }

 protected:
  std::shared_ptr<Env> env_guard_;
  Options options_;
  EnvOptions soptions_;
  std::string sst_name_;
};

TEST_F(SstFileReaderTimestampTest, Basic) {
  std::vector<InputKeyValueDesc> input_descs;

  for (uint64_t k = 0; k < kNumKeys; k += 4) {
    // A Put with key k, timestamp k that gets overwritten by a subsequent Put
    // with timestamp (k + 1). Note that the comparator uses descending order
    // for the timestamp part, so we add the later Put first.
    input_descs.emplace_back(
        /* key */ EncodeAsString(k), /* timestamp */ EncodeAsUint64(k + 1),
        /* value */ EncodeAsString(k * 2), /* is_delete */ false,
        /* use_contiguous_buffer */ false);
    input_descs.emplace_back(
        /* key */ EncodeAsString(k), /* timestamp */ EncodeAsUint64(k),
        /* value */ EncodeAsString(k * 3), /* is_delete */ false,
        /* use_contiguous_buffer */ true);

    // A Put with key (k + 2), timestamp (k + 2) that gets cancelled out by a
    // Delete with timestamp (k + 3).  Note that the comparator uses descending
    // order for the timestamp part, so we add the Delete first.
    input_descs.emplace_back(/* key */ EncodeAsString(k + 2),
                             /* timestamp */ EncodeAsUint64(k + 3),
                             /* value */ std::string(), /* is_delete */ true,
                             /* use_contiguous_buffer */ (k % 8) == 0);
    input_descs.emplace_back(
        /* key */ EncodeAsString(k + 2), /* timestamp */ EncodeAsUint64(k + 2),
        /* value */ EncodeAsString(k * 5), /* is_delete */ false,
        /* use_contiguous_buffer */ (k % 8) != 0);
  }

  CreateFile(input_descs);

  // Note: below, we check the results as of each timestamp in the range,
  // updating the expected result as needed.
  std::vector<OutputKeyValueDesc> output_descs;

  for (uint64_t ts = 0; ts < kNumKeys; ++ts) {
    const uint64_t k = ts - (ts % 4);

    switch (ts % 4) {
      case 0:  // Initial Put for key k
        output_descs.emplace_back(/* key */ EncodeAsString(k),
                                  /* timestamp */ EncodeAsUint64(ts),
                                  /* value */ EncodeAsString(k * 3));
        break;

      case 1:  // Second Put for key k
        assert(output_descs.back().key == EncodeAsString(k));
        assert(output_descs.back().timestamp == EncodeAsUint64(ts - 1));
        assert(output_descs.back().value == EncodeAsString(k * 3));
        output_descs.back().timestamp = EncodeAsUint64(ts);
        output_descs.back().value = EncodeAsString(k * 2);
        break;

      case 2:  // Put for key (k + 2)
        output_descs.emplace_back(/* key */ EncodeAsString(k + 2),
                                  /* timestamp */ EncodeAsUint64(ts),
                                  /* value */ EncodeAsString(k * 5));
        break;

      case 3:  // Delete for key (k + 2)
        assert(output_descs.back().key == EncodeAsString(k + 2));
        assert(output_descs.back().timestamp == EncodeAsUint64(ts - 1));
        assert(output_descs.back().value == EncodeAsString(k * 5));
        output_descs.pop_back();
        break;
    }

    CheckFile(EncodeAsUint64(ts), output_descs);
  }
}

TEST_F(SstFileReaderTimestampTest, DeleteRangeTimestampAdjacentToOneKey) {
  const std::string timestamp = EncodeAsUint64(1);

  {
    // Only begin_key is followed in memory by the timestamp.
    ExternalSstFileInfo file_info;
    CreateFileWithDeleteRange("begin", "end", timestamp,
                              /* timestamp_follows_end_key */ false,
                              &file_info);
    ASSERT_EQ(file_info.smallest_range_del_key, "begin" + timestamp);
    ASSERT_EQ(file_info.largest_range_del_key, "end" + timestamp);
  }

  {
    // Only end_key is followed in memory by the timestamp, and the two keys
    // are the same length, so testing end_key's adjacency with begin_key's
    // size would match here.
    ExternalSstFileInfo file_info;
    CreateFileWithDeleteRange("aaa", "bbb", timestamp,
                              /* timestamp_follows_end_key */ true, &file_info);
    ASSERT_EQ(file_info.smallest_range_del_key, "aaa" + timestamp);
    ASSERT_EQ(file_info.largest_range_del_key, "bbb" + timestamp);
  }
}

TEST_F(SstFileReaderTimestampTest, TimestampsOutOfOrder) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  // Note: KVs that have the same user key disregarding timestamps should be in
  // descending order of timestamps.
  ASSERT_OK(writer.Put("key", EncodeAsUint64(1), "value1"));
  ASSERT_NOK(writer.Put("key", EncodeAsUint64(2), "value2"));
}

TEST_F(SstFileReaderTimestampTest, TimestampSizeMismatch) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  // Comparator expects 64-bit timestamps; timestamps with other sizes as well
  // as calls to the timestamp-less APIs should be rejected.
  ASSERT_NOK(writer.Put("key", "not_an_actual_64_bit_timestamp", "value"));
  ASSERT_NOK(writer.Delete("another_key", "timestamp_of_unexpected_size"));

  ASSERT_NOK(writer.Put("key_without_timestamp", "value"));
  ASSERT_NOK(writer.Merge("another_key_missing_a_timestamp", "merge_operand"));
  ASSERT_NOK(writer.Delete("yet_another_key_still_no_timestamp"));
  ASSERT_NOK(writer.DeleteRange("begin_key_timestamp_absent",
                                "end_key_with_a_complete_lack_of_timestamps"));
}

class SstFileReaderTimestampNotPersistedTest
    : public SstFileReaderTimestampTest {
 public:
  SstFileReaderTimestampNotPersistedTest() {
    Env* env = Env::Default();
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env, &env_guard_));
    EXPECT_NE(nullptr, env);

    options_.env = env;

    options_.comparator = test::BytewiseComparatorWithU64TsWrapper();

    options_.persist_user_defined_timestamps = false;

    sst_name_ = test::PerThreadDBPath("sst_file_ts_not_persisted");
  }

  ~SstFileReaderTimestampNotPersistedTest() override = default;
};

TEST_F(SstFileReaderTimestampNotPersistedTest, Basic) {
  std::vector<InputKeyValueDesc> input_descs;

  input_descs.reserve(kNumKeys);
  for (uint64_t k = 0; k < kNumKeys; k++) {
    input_descs.emplace_back(
        /* key */ EncodeAsString(k), /* timestamp */ EncodeAsUint64(0),
        /* value */ EncodeAsString(k), /* is_delete */ false,
        /* use_contiguous_buffer */ (k % 2) == 0);
  }

  ExternalSstFileInfo external_sst_file_info;

  CreateFile(input_descs, &external_sst_file_info);
  std::vector<OutputKeyValueDesc> output_descs;

  output_descs.reserve(kNumKeys);
  for (uint64_t k = 0; k < kNumKeys; k++) {
    output_descs.emplace_back(/* key */ EncodeAsString(k),
                              /* timestamp */ EncodeAsUint64(0),
                              /* value */ EncodeAsString(k));
  }
  CheckFile(EncodeAsUint64(0), output_descs);
  ASSERT_EQ(external_sst_file_info.smallest_key, EncodeAsString(0));
  ASSERT_EQ(external_sst_file_info.largest_key, EncodeAsString(kNumKeys - 1));
  ASSERT_EQ(external_sst_file_info.smallest_range_del_key, "");
  ASSERT_EQ(external_sst_file_info.largest_range_del_key, "");
}

TEST_F(SstFileReaderTimestampNotPersistedTest, NonMinTimestampNotAllowed) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  ASSERT_NOK(writer.Delete("baz", EncodeAsUint64(2)));
  ASSERT_OK(writer.Put("baz", EncodeAsUint64(0), "foo_val"));

  ASSERT_NOK(writer.Put("key", EncodeAsUint64(2), "value1"));
  ASSERT_OK(writer.Put("key", EncodeAsUint64(0), "value2"));

  // The `SstFileWriter::DeleteRange` API documentation specifies that
  // a range deletion tombstone added in the file does NOT delete point
  // (Put/Merge/Delete) keys in the same file. While there is no checks in
  // `SstFileWriter` to ensure this requirement is met, when such a range
  // deletion does exist, it will get over-written by point data in the same
  // file after ingestion because they have the same sequence number.
  // We allow having a point data entry and having a range deletion entry for
  // a key in the same file when timestamps are removed for the same reason.
  // After the file is ingested, the range deletion will effectively get
  // over-written by the point data since they will have the same sequence
  // number and the same user-defined timestamps.
  ASSERT_NOK(writer.DeleteRange("bar", "foo", EncodeAsUint64(2)));
  ASSERT_OK(writer.DeleteRange("bar", "foo", EncodeAsUint64(0)));

  ExternalSstFileInfo external_sst_file_info;

  ASSERT_OK(writer.Finish(&external_sst_file_info));
  ASSERT_EQ(external_sst_file_info.smallest_key, "baz");
  ASSERT_EQ(external_sst_file_info.largest_key, "key");
  ASSERT_EQ(external_sst_file_info.smallest_range_del_key, "bar");
  ASSERT_EQ(external_sst_file_info.largest_range_del_key, "foo");
}

TEST_F(SstFileReaderTimestampNotPersistedTest, KeyWithoutTimestampOutOfOrder) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  ASSERT_OK(writer.Put("foo", EncodeAsUint64(0), "value1"));
  ASSERT_NOK(writer.Put("bar", EncodeAsUint64(0), "value2"));
}

TEST_F(SstFileReaderTimestampNotPersistedTest, IncompatibleTimestampFormat) {
  SstFileWriter writer(soptions_, options_);

  ASSERT_OK(writer.Open(sst_name_));

  // Even though in this mode timestamps are not persisted, we require users
  // to call the timestamp-aware APIs only.
  ASSERT_TRUE(writer.Put("key", "not_an_actual_64_bit_timestamp", "value")
                  .IsInvalidArgument());
  ASSERT_TRUE(writer.Delete("another_key", "timestamp_of_unexpected_size")
                  .IsInvalidArgument());

  ASSERT_TRUE(writer.Put("key_without_timestamp", "value").IsInvalidArgument());
  ASSERT_TRUE(writer.Merge("another_key_missing_a_timestamp", "merge_operand")
                  .IsInvalidArgument());
  ASSERT_TRUE(
      writer.Delete("yet_another_key_still_no_timestamp").IsInvalidArgument());
  ASSERT_TRUE(writer
                  .DeleteRange("begin_key_timestamp_absent",
                               "end_key_with_a_complete_lack_of_timestamps")
                  .IsInvalidArgument());
}

TEST_F(SstFileReaderTest, VerifyNumEntriesBasic) {
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (uint64_t i = 0; i < kNumKeys; i++) {
    keys.emplace_back(EncodeAsUint64(i));
  }
  CreateFile(sst_name_, keys);
  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  ASSERT_OK(reader.VerifyNumEntries(ReadOptions()));
}

TEST_F(SstFileReaderTest, VerifyNumEntriesDeleteRange) {
  SstFileWriter writer(soptions_, options_);
  ASSERT_OK(writer.Open(sst_name_));

  for (uint64_t i = 0; i < kNumKeys; i++) {
    ASSERT_OK(writer.Put(EncodeAsUint64(i), EncodeAsUint64(i + 1)));
  }
  ASSERT_OK(
      writer.DeleteRange(EncodeAsUint64(0), EncodeAsUint64(kNumKeys / 2)));
  ASSERT_OK(writer.Finish());
  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  ASSERT_OK(reader.VerifyNumEntries(ReadOptions()));
}

TEST_F(SstFileReaderTest, VerifyNumEntriesCorruption) {
  const int num_keys = 99;
  const int corrupted_num_keys = num_keys + 2;
  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:Start", [&](void* arg) {
        TableProperties* props = reinterpret_cast<TableProperties*>(arg);
        props->num_entries = corrupted_num_keys;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<std::string> keys;
  keys.reserve(num_keys);
  for (uint64_t i = 0; i < num_keys; i++) {
    keys.emplace_back(EncodeAsUint64(i));
  }
  CreateFile(sst_name_, keys);
  SstFileReader reader(options_);
  ASSERT_OK(reader.Open(sst_name_));
  Status s = reader.VerifyNumEntries(ReadOptions());
  ASSERT_TRUE(s.IsCorruption());
  std::ostringstream oss;
  oss << "Table property expects " << corrupted_num_keys
      << " entries when excluding range deletions,"
      << " but scanning the table returned " << num_keys << " entries";
  ASSERT_TRUE(std::strstr(oss.str().c_str(), s.getState()));
}

class SstFileReaderTableIteratorTest : public DBTestBase {
 public:
  SstFileReaderTableIteratorTest()
      : DBTestBase("sst_file_reader_table_iterator_test",
                   /*env_do_fsync=*/false) {}

  void VerifyTableEntry(Iterator* iter, const std::string& user_key,
                        ValueType value_type,
                        std::optional<std::string> expected_value,
                        bool backward_iteration = false) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_TRUE(iter->status().ok());
    ParsedInternalKey pikey;
    ASSERT_OK(ParseInternalKey(iter->key(), &pikey, /*log_err_key=*/false));
    ASSERT_EQ(pikey.user_key, user_key);
    ASSERT_EQ(pikey.type, value_type);
    if (expected_value.has_value()) {
      ASSERT_EQ(iter->value(), expected_value.value());
    }
    if (!backward_iteration) {
      iter->Next();
    } else {
      iter->Prev();
    }
  }
};

TEST_F(SstFileReaderTableIteratorTest, Basic) {
  Options options = CurrentOptions();
  const Comparator* ucmp = BytewiseComparator();
  options.comparator = ucmp;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);

  // Create a L0 sst file with 4 entries, two for each user key.
  // The file should have these entries in ascending internal key order:
  // 'bar, seq: 4, type: kTypeValue => val2'
  // 'bar, seq: 3, type: kTypeDeletion'
  // 'foo, seq: 2, type: kTypeDeletion'
  // 'foo, seq: 1, type: kTypeValue => val1'
  ASSERT_OK(Put("foo", "val1"));
  const Snapshot* snapshot1 = dbfull()->GetSnapshot();
  ASSERT_OK(Delete("foo"));
  ASSERT_OK(Delete("bar"));
  const Snapshot* snapshot2 = dbfull()->GetSnapshot();
  ASSERT_OK(Put("bar", "val2"));

  ASSERT_OK(Flush());

  std::vector<LiveFileMetaData> files;
  dbfull()->GetLiveFilesMetaData(&files);
  ASSERT_TRUE(files.size() == 1);
  ASSERT_TRUE(files[0].level == 0);
  std::string file_name = files[0].directory + "/" + files[0].relative_filename;

  SstFileReader reader(options);
  ASSERT_OK(reader.Open(file_name));
  ASSERT_OK(reader.VerifyChecksum());

  // When iterating the file as a DB iterator, only one data entry for "bar" is
  // visible.
  std::unique_ptr<Iterator> db_iter(reader.NewIterator(ReadOptions()));
  db_iter->SeekToFirst();
  ASSERT_TRUE(db_iter->Valid());
  ASSERT_EQ(db_iter->key(), "bar");
  ASSERT_EQ(db_iter->value(), "val2");
  db_iter->Next();
  ASSERT_FALSE(db_iter->Valid());
  db_iter.reset();

  // When iterating the file with a raw table iterator, all the data entries are
  // surfaced in ascending internal key order.
  std::unique_ptr<Iterator> table_iter = reader.NewTableIterator();

  table_iter->SeekToFirst();
  VerifyTableEntry(table_iter.get(), "bar", kTypeValue, "val2");
  VerifyTableEntry(table_iter.get(), "bar", kTypeDeletion, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo", kTypeDeletion, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo", kTypeValue, "val1");
  ASSERT_FALSE(table_iter->Valid());

  std::string seek_key_buf;
  ASSERT_OK(GetInternalKeyForSeek("foo", ucmp, &seek_key_buf));
  Slice seek_target = seek_key_buf;
  table_iter->Seek(seek_target);
  VerifyTableEntry(table_iter.get(), "foo", kTypeDeletion, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo", kTypeValue, "val1");
  ASSERT_FALSE(table_iter->Valid());

  ASSERT_OK(GetInternalKeyForSeekForPrev("bar", ucmp, &seek_key_buf));
  Slice seek_for_prev_target = seek_key_buf;
  table_iter->SeekForPrev(seek_for_prev_target);
  VerifyTableEntry(table_iter.get(), "bar", kTypeDeletion, std::nullopt,
                   /*backward_iteration=*/true);
  VerifyTableEntry(table_iter.get(), "bar", kTypeValue, "val2",
                   /*backward_iteration=*/true);
  ASSERT_FALSE(table_iter->Valid());

  dbfull()->ReleaseSnapshot(snapshot1);
  dbfull()->ReleaseSnapshot(snapshot2);
  Close();
}

TEST_F(SstFileReaderTableIteratorTest, UserDefinedTimestampsEnabled) {
  Options options = CurrentOptions();
  const Comparator* ucmp = test::BytewiseComparatorWithU64TsWrapper();
  options.comparator = ucmp;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);

  // Create a L0 sst file with 4 entries, two for each user key.
  // The file should have these entries in ascending internal key order:
  // 'bar, ts=3, seq: 4, type: kTypeValue => val2'
  // 'bar, ts=2, seq: 3, type: kTypeDeletionWithTimestamp'
  // 'foo, ts=4, seq: 2, type: kTypeDeletionWithTimestamp'
  // 'foo, ts=3, seq: 1, type: kTypeValue => val1'
  WriteOptions wopt;
  ColumnFamilyHandle* cfd = db_->DefaultColumnFamily();
  ASSERT_OK(db_->Put(wopt, cfd, "foo", EncodeAsUint64(3), "val1"));
  ASSERT_OK(db_->Delete(wopt, cfd, "foo", EncodeAsUint64(4)));
  ASSERT_OK(db_->Delete(wopt, cfd, "bar", EncodeAsUint64(2)));
  ASSERT_OK(db_->Put(wopt, cfd, "bar", EncodeAsUint64(3), "val2"));

  ASSERT_OK(Flush());

  std::vector<LiveFileMetaData> files;
  dbfull()->GetLiveFilesMetaData(&files);
  ASSERT_TRUE(files.size() == 1);
  ASSERT_TRUE(files[0].level == 0);
  std::string file_name = files[0].directory + "/" + files[0].relative_filename;

  SstFileReader reader(options);
  ASSERT_OK(reader.Open(file_name));
  ASSERT_OK(reader.VerifyChecksum());

  // When iterating the file as a DB iterator, only one data entry for "bar" is
  // visible.
  ReadOptions ropts;
  std::string read_ts = EncodeAsUint64(4);
  Slice read_ts_slice = read_ts;
  ropts.timestamp = &read_ts_slice;
  std::unique_ptr<Iterator> db_iter(reader.NewIterator(ropts));
  db_iter->SeekToFirst();
  ASSERT_TRUE(db_iter->Valid());
  ASSERT_EQ(db_iter->key(), "bar");
  ASSERT_EQ(db_iter->value(), "val2");
  ASSERT_EQ(db_iter->timestamp(), EncodeAsUint64(3));
  db_iter->Next();
  ASSERT_FALSE(db_iter->Valid());
  db_iter.reset();

  std::unique_ptr<Iterator> table_iter = reader.NewTableIterator();

  table_iter->SeekToFirst();
  VerifyTableEntry(table_iter.get(), "bar" + EncodeAsUint64(3), kTypeValue,
                   "val2");
  VerifyTableEntry(table_iter.get(), "bar" + EncodeAsUint64(2),
                   kTypeDeletionWithTimestamp, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo" + EncodeAsUint64(4),
                   kTypeDeletionWithTimestamp, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo" + EncodeAsUint64(3), kTypeValue,
                   "val1");
  ASSERT_FALSE(table_iter->Valid());

  std::string seek_key_buf;
  ASSERT_OK(GetInternalKeyForSeek("foo", ucmp, &seek_key_buf));
  Slice seek_target = seek_key_buf;
  table_iter->Seek(seek_target);
  VerifyTableEntry(table_iter.get(), "foo" + EncodeAsUint64(4),
                   kTypeDeletionWithTimestamp, std::nullopt);
  VerifyTableEntry(table_iter.get(), "foo" + EncodeAsUint64(3), kTypeValue,
                   "val1");
  ASSERT_FALSE(table_iter->Valid());

  ASSERT_OK(GetInternalKeyForSeekForPrev("bar", ucmp, &seek_key_buf));
  Slice seek_for_prev_target = seek_key_buf;
  table_iter->SeekForPrev(seek_for_prev_target);
  VerifyTableEntry(table_iter.get(), "bar" + EncodeAsUint64(2),
                   kTypeDeletionWithTimestamp, std::nullopt,
                   /*backward_iteration=*/true);
  VerifyTableEntry(table_iter.get(), "bar" + EncodeAsUint64(3), kTypeValue,
                   "val2", /*backward_iteration=*/true);
  ASSERT_FALSE(table_iter->Valid());

  Close();
}

class SstFileReaderTableGetTest : public DBTestBase,
                                  public testing::WithParamInterface<bool> {
 public:
  SstFileReaderTableGetTest()
      : DBTestBase("sst_file_reader_table_get_test",
                   /*env_do_fsync=*/false) {}

  bool UseMultiGet() const { return GetParam(); }

  std::vector<Status> DoGet(SstFileReader& reader,
                            const std::vector<Slice>& keys,
                            std::vector<std::string>* values) {
    if (UseMultiGet()) {
      return reader.MultiGet(ReadOptions(), keys, values);
    } else {
      values->resize(keys.size());
      std::vector<Status> statuses(keys.size());
      for (size_t i = 0; i < keys.size(); ++i) {
        statuses[i] = reader.Get(ReadOptions(), keys[i], &(*values)[i]);
      }
      return statuses;
    }
  }
};

TEST_P(SstFileReaderTableGetTest, Basic) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions bbto;
  bbto.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(bbto));

  DestroyAndReopen(options);

  ASSERT_OK(Put("foo", "val1"));
  const Snapshot* snapshot1 = dbfull()->GetSnapshot();
  ASSERT_OK(Delete("foo"));
  ASSERT_OK(Delete("bar"));
  const Snapshot* snapshot2 = dbfull()->GetSnapshot();
  ASSERT_OK(Put("bar", "val2"));
  ASSERT_OK(Put("baz", "val3"));
  ASSERT_OK(Put("aaa", "val4"));
  const Snapshot* snapshot3 = dbfull()->GetSnapshot();
  ASSERT_OK(Merge("aaa", "val5"));

  ASSERT_OK(Flush());

  std::vector<LiveFileMetaData> files;
  dbfull()->GetLiveFilesMetaData(&files);
  ASSERT_EQ(files.size(), 1);
  ASSERT_TRUE(files[0].level == 0);
  std::string file_name = files[0].directory + "/" + files[0].relative_filename;

  SstFileReader reader(options);
  ASSERT_OK(reader.Open(file_name));
  ASSERT_OK(reader.VerifyChecksum());

  ASSERT_OK(options.statistics->Reset());

  std::vector<Slice> keys = {"fo1", "foo", "baz",
                             "bar", "aaa", "zzz_not_in_sst"};
  std::vector<std::string> values;
  auto statuses = DoGet(reader, keys, &values);

  // Non-existent key returns NotFound
  ASSERT_TRUE(statuses[0].IsNotFound());

  // Deleted key returns NotFound
  ASSERT_TRUE(statuses[1].IsNotFound());

  // Found keys
  ASSERT_OK(statuses[2]);
  ASSERT_EQ(values[2], "val3");

  ASSERT_OK(statuses[3]);
  ASSERT_EQ(values[3], "val2");

  // Merged key
  ASSERT_OK(statuses[4]);
  ASSERT_EQ(values[4], "val4,val5");

  // Bloom filter filtered key
  ASSERT_TRUE(statuses[5].IsNotFound());

  uint64_t cache_hits = options.statistics->getTickerCount(BLOCK_CACHE_HIT);
  uint64_t cache_misses = options.statistics->getTickerCount(BLOCK_CACHE_MISS);
  ASSERT_GT(cache_hits + cache_misses, 0);

  dbfull()->ReleaseSnapshot(snapshot1);
  dbfull()->ReleaseSnapshot(snapshot2);
  dbfull()->ReleaseSnapshot(snapshot3);
  Close();
}

TEST_P(SstFileReaderTableGetTest, BlobBackedWideColumnDefaultWithoutFetcher) {
  // Goal: cover the SstFileReader path where GetContext has no BlobFetcher.
  // The test writes a blob-backed wide-column entity, compacts it so the SST
  // stores blob references, and then verifies SstFileReader reports a clean
  // Corruption status instead of dereferencing a null BlobFetcher.
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.enable_blob_files = true;
  options.min_blob_size = 50;

  DestroyAndReopen(options);

  const std::string key = "blob_backed_entity";
  const std::string default_value(100, 'd');
  WideColumns columns{{kDefaultWideColumnName, default_value},
                      {"meta", "inline"}};

  ASSERT_OK(
      db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), key, columns));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  std::vector<LiveFileMetaData> files;
  dbfull()->GetLiveFilesMetaData(&files);
  ASSERT_EQ(files.size(), 1);
  std::string file_name = files[0].directory + "/" + files[0].relative_filename;

  SstFileReader reader(options);
  ASSERT_OK(reader.Open(file_name));

  std::vector<Slice> keys = {key};
  std::vector<std::string> values;
  auto statuses = DoGet(reader, keys, &values);

  ASSERT_TRUE(statuses[0].IsCorruption()) << statuses[0].ToString();
  ASSERT_NE(statuses[0].ToString().find("blob fetcher"), std::string::npos)
      << statuses[0].ToString();

  Close();
}

INSTANTIATE_TEST_CASE_P(SingleAndMulti, SstFileReaderTableGetTest,
                        testing::Bool());

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
