//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Blob direct write v2: large values separated into the active blog WAL
// before flush (write path, reads of unflushed data, replay). Data stays in
// memtables throughout: flushing memtables that reference blog WALs is not
// supported yet, so these tests use a large write buffer, never flush such
// memtables, and set avoid_flush_during_recovery.

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cache/cache_helpers.h"
#include "db/blob/blob_contents.h"
#include "db/blob/blob_file_cache.h"
#include "db/blob/blob_file_reader.h"
#include "db/blob/blob_index.h"
#include "db/blog/blog_format.h"
#include "db/blog/blog_reader.h"
#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/write_controller.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
#include "file/sequence_file_reader.h"
#include "options/options_helper.h"
#include "port/stack_trace.h"
#include "rocksdb/lazy_wide_columns.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/perf_level.h"
#include "rocksdb/trace_reader_writer.h"
#include "rocksdb/trace_record.h"
#include "rocksdb/utilities/object_registry.h"
#include "rocksdb/utilities/options_util.h"
#include "rocksdb/utilities/replayer.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "rocksdb/wal_filter.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/compression.h"
#include "util/random.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Path of blog WAL file `number` in `dir`.
std::string BlogPath(Env* env, const std::string& dir, uint64_t number) {
  const std::string blob_path = BlobFileName(dir, number);
  return env->FileExists(blob_path).ok() ? blob_path : LogFileName(dir, number);
}
}  // namespace

class DBBlobDirectWriteV2Test : public DBTestBase {
 public:
  DBBlobDirectWriteV2Test()
      : DBTestBase("db_blob_direct_write_v2_test", /*env_do_fsync=*/false) {}

 protected:
  static constexpr uint64_t kMinBlobSize = 64;

  // Waits for background jobs and the obsolete-file purges they started.
  void WaitForPurges() {
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
  }

  Options BdwV2Options() {
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.use_blog_format_for_wals = true;
    options.blob_direct_write_v2 = true;
    options.enable_blob_files = true;
    options.min_blob_size = kMinBlobSize;
    options.write_buffer_size = 64 << 20;
    options.disable_auto_compactions = true;
    options.avoid_flush_during_recovery = true;
    return options;
  }

  // Reads what the memtable stores for `key`: true and the decoded BlobIndex
  // for a separated value, false for an inline value.
  bool GetStoredBlobIndex(ColumnFamilyHandle* column_family, const Slice& key,
                          BlobIndex* blob_index,
                          const Slice* timestamp = nullptr) {
    ReadOptions read_options;
    read_options.timestamp = timestamp;
    PinnableSlice value;
    std::string ts;
    bool is_blob_index = false;
    DBImpl::GetImplOptions get_impl_options;
    get_impl_options.column_family = column_family;
    get_impl_options.value = &value;
    get_impl_options.is_blob_index = &is_blob_index;
    if (timestamp != nullptr) {
      get_impl_options.timestamp = &ts;
    }
    EXPECT_OK(dbfull()->GetImpl(read_options, key, get_impl_options));
    if (is_blob_index) {
      EXPECT_OK(blob_index->DecodeFrom(value));
    }
    return is_blob_index;
  }

  // Asserts that the value of `key` was separated into the active WAL.
  void AssertSeparatedIntoActiveWal(ColumnFamilyHandle* column_family,
                                    const Slice& key) {
    BlobIndex blob_index;
    ASSERT_TRUE(GetStoredBlobIndex(column_family, key, &blob_index))
        << key.ToString();
    ASSERT_FALSE(blob_index.IsInlined());
    ASSERT_EQ(blob_index.file_number(), dbfull()->TEST_LogfileNumber());
  }

  void AssertInline(ColumnFamilyHandle* column_family, const Slice& key) {
    BlobIndex blob_index;
    ASSERT_FALSE(GetStoredBlobIndex(column_family, key, &blob_index))
        << key.ToString();
  }

  // Reads every key of `expected` through Get, MultiGet and iterators in both
  // directions, and checks that nothing else is visible.
  void VerifyContents(ColumnFamilyHandle* column_family,
                      const std::map<std::string, std::string>& expected,
                      const Snapshot* snapshot = nullptr) {
    ReadOptions read_options;
    read_options.snapshot = snapshot;
    std::vector<Slice> keys;
    for (const auto& [key, value] : expected) {
      PinnableSlice result;
      ASSERT_OK(db_->Get(read_options, column_family, key, &result)) << key;
      ASSERT_EQ(result, value) << key;
      keys.emplace_back(key);
    }

    std::vector<PinnableSlice> results(keys.size());
    std::vector<Status> statuses(keys.size());
    db_->MultiGet(read_options, column_family, keys.size(), keys.data(),
                  results.data(), statuses.data());
    size_t i = 0;
    for (const auto& [key, value] : expected) {
      ASSERT_OK(statuses[i]) << key;
      ASSERT_EQ(results[i], value) << key;
      ++i;
    }

    std::unique_ptr<Iterator> iter(
        db_->NewIterator(read_options, column_family));
    auto it = expected.begin();
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++it) {
      ASSERT_NE(it, expected.end());
      ASSERT_EQ(iter->key(), it->first);
      ASSERT_EQ(iter->value(), it->second);
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(it, expected.end());
    auto rit = expected.rbegin();
    for (iter->SeekToLast(); iter->Valid(); iter->Prev(), ++rit) {
      ASSERT_NE(rit, expected.rend());
      ASSERT_EQ(iter->key(), rit->first);
      ASSERT_EQ(iter->value(), rit->second);
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(rit, expected.rend());
  }

  // Runs each of `writes` on its own thread, in one write group led by the
  // first and joined by the others in order; returns each write's status.
  std::vector<Status> WriteInOneGroup(
      const std::vector<std::function<Status()>>& writes) {
    const int writers = static_cast<int>(writes.size());
    std::atomic<int> waiting_followers{0};
    std::atomic<bool> leader_held{false};
    SyncPoint::GetInstance()->SetCallBack(
        "WriteThread::JoinBatchGroup:BeganWaiting",
        [&](void*) { waiting_followers.fetch_add(1); });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::WriteImpl:BeforeLeaderEnters", [&](void*) {
          if (!leader_held.exchange(true)) {
            while (waiting_followers.load() < writers - 1) {
              std::this_thread::yield();
            }
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    std::vector<Status> statuses(writers);
    std::vector<std::thread> threads;
    for (int t = 0; t < writers; ++t) {
      threads.emplace_back(
          [&writes, t, &statuses]() { statuses[t] = writes[t](); });
      // The next writer starts once this one leads or waits in the group.
      while (t == 0 ? !leader_held.load() : waiting_followers.load() < t) {
        std::this_thread::yield();
      }
    }
    for (auto& thread : threads) {
      thread.join();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    return statuses;
  }

  // Writes key<t> from `writers` threads in one group (WriteInOneGroup()),
  // mixing the Put, PutEntity and batch paths; returns each writer's status
  // and fills `expected` with what the writes put.
  std::vector<Status> WriteInOneGroup(
      int writers, std::map<std::string, std::string>* expected) {
    std::vector<std::function<Status()>> writes;
    for (int t = 0; t < writers; ++t) {
      const std::string key = "key" + std::to_string(t);
      const std::string value(200 + t, static_cast<char>('a' + t));
      (*expected)[key] = value;
      if (t % 3 == 2) {
        (*expected)[key + "_small"] = "s";
      }
      writes.emplace_back([this, t, key, value]() {
        switch (t % 3) {
          case 0:
            return db_->Put(WriteOptions(), key, value);
          case 1:
            return db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                                  key, {{kDefaultWideColumnName, value}});
          default: {
            WriteBatch batch;
            EXPECT_OK(batch.Put(key, value));
            EXPECT_OK(batch.Put(key + "_small", "s"));
            return db_->Write(WriteOptions(), &batch);
          }
        }
      });
    }
    return WriteInOneGroup(writes);
  }

  std::string ActiveBlogPath() {
    return LogFileName(dbname_, dbfull()->TEST_LogfileNumber());
  }

  // Asserts that `s` refuses the file named by `path` (its last component)
  // whose header declares blob compression manager `manager_name`.
  static void AssertCustomBlobManagerRefused(const Status& s,
                                             const std::string& manager_name,
                                             const std::string& path) {
    ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
    ASSERT_NE(s.ToString().find("\"" + manager_name + "\""), std::string::npos)
        << s.ToString();
    ASSERT_NE(s.ToString().find(path.substr(path.rfind('/') + 1)),
              std::string::npos)
        << s.ToString();
  }

  // A builtin compression type for blobs, or kNoCompression if none is
  // supported.
  static CompressionType SupportedBlobCompression() {
    for (CompressionType type : {kLZ4Compression, kZSTD, kSnappyCompression}) {
      if (CompressionTypeSupported(type)) {
        return type;
      }
    }
    return kNoCompression;
  }

  // Asserts the compression manager properties of the active blog WAL's header:
  // `write_batch_manager` for CompressionCompatibilityName and `blob_manager`
  // for BlobCompressionCompatibilityName, each null for absent.
  void AssertActiveBlogCompressionProperties(const char* write_batch_manager,
                                             const char* blob_manager) {
    BlogFileHeader header;
    ReadRecordTypes(ActiveBlogPath(), &header);
    for (const auto& [property, manager] :
         {std::make_pair(kBlogPropCompressionCompatibilityName,
                         write_batch_manager),
          std::make_pair(kBlogPropBlobCompressionCompatibilityName,
                         blob_manager)}) {
      SCOPED_TRACE(property);
      if (manager == nullptr) {
        ASSERT_FALSE(header.HasProperty(property));
      } else {
        ASSERT_EQ(header.GetProperty(property), manager);
      }
    }
  }

  // Asserts that the value of `key` was separated into the active WAL with
  // `compression` (and actually compressed, unless kNoCompression).
  void AssertSeparatedWithCompression(ColumnFamilyHandle* column_family,
                                      const Slice& key, size_t value_size,
                                      CompressionType compression) {
    AssertSeparatedIntoActiveWal(column_family, key);
    BlobIndex blob_index;
    ASSERT_TRUE(GetStoredBlobIndex(column_family, key, &blob_index));
    ASSERT_EQ(blob_index.compression(), compression) << key.ToString();
    if (compression == kNoCompression) {
      ASSERT_EQ(blob_index.size(), value_size) << key.ToString();
    } else {
      ASSERT_LT(blob_index.size(), value_size) << key.ToString();
    }
  }

  // The record types of the blog file at `path`, in file order. Also returns
  // its header in `*header` if non-null.
  std::vector<BlogRecordType> ReadRecordTypes(const std::string& path,
                                              BlogFileHeader* header) {
    std::vector<BlogRecordType> types;
    std::unique_ptr<SequentialFileReader> file_reader;
    EXPECT_OK(SequentialFileReader::Create(env_->GetFileSystem(), path,
                                           FileOptions(), &file_reader,
                                           /*dbg=*/nullptr,
                                           /*rate_limiter=*/nullptr));
    BlogFileReader reader(std::move(file_reader), /*reporter=*/nullptr,
                          /*checksum=*/true, /*initial_data=*/std::string());
    BlogFileHeader local_header;
    EXPECT_OK(reader.ReadHeader(header != nullptr ? header : &local_header));
    BlogRecordType type;
    Slice record;
    std::string scratch;
    while (reader.ReadRecord(&type, &record, &scratch).ok()) {
      types.push_back(type);
    }
    return types;
  }

  // The stored compression types of the blob records of the blog file at
  // `path`, in file order.
  std::vector<CompressionType> ReadBlobRecordCompressionTypes(
      const std::string& path) {
    std::vector<CompressionType> compression_types;
    std::unique_ptr<SequentialFileReader> file_reader;
    EXPECT_OK(SequentialFileReader::Create(env_->GetFileSystem(), path,
                                           FileOptions(), &file_reader,
                                           /*dbg=*/nullptr,
                                           /*rate_limiter=*/nullptr));
    BlogFileReader reader(std::move(file_reader), /*reporter=*/nullptr,
                          /*checksum=*/true, /*initial_data=*/std::string());
    BlogFileHeader header;
    EXPECT_OK(reader.ReadHeader(&header));
    BlogRecordType type;
    Slice record;
    std::string scratch;
    CompressionType compression_type = kNoCompression;
    while (reader
               .ReadRecord(&type, &record, &scratch, /*record_offset=*/nullptr,
                           &compression_type)
               .ok()) {
      if (type == kBlogBlobRecord) {
        compression_types.push_back(compression_type);
      }
    }
    return compression_types;
  }

  // The type and file offset (of its escape sequence) of each record of the
  // blog file at `path`, in file order.
  std::vector<std::pair<BlogRecordType, uint64_t>> ReadRecordOffsets(
      const std::string& path) {
    std::vector<std::pair<BlogRecordType, uint64_t>> records;
    std::unique_ptr<SequentialFileReader> file_reader;
    EXPECT_OK(SequentialFileReader::Create(env_->GetFileSystem(), path,
                                           FileOptions(), &file_reader,
                                           /*dbg=*/nullptr,
                                           /*rate_limiter=*/nullptr));
    BlogFileReader reader(std::move(file_reader), /*reporter=*/nullptr,
                          /*checksum=*/true, /*initial_data=*/std::string());
    BlogFileHeader header;
    EXPECT_OK(reader.ReadHeader(&header));
    BlogRecordType type;
    Slice record;
    std::string scratch;
    uint64_t record_offset = 0;
    while (reader.ReadRecord(&type, &record, &scratch, &record_offset).ok()) {
      records.emplace_back(type, record_offset);
    }
    return records;
  }

  // Flips bits in `size` bytes at `offset` of the file at `path`, in place,
  // so the DB may keep the file open for write.
  void DamageFile(const std::string& path, uint64_t offset, size_t size) {
    std::unique_ptr<FSRandomRWFile> file;
    ASSERT_OK(env_->GetFileSystem()->NewRandomRWFile(path, FileOptions(), &file,
                                                     /*dbg=*/nullptr));
    std::string buf(size, '\0');
    Slice read;
    ASSERT_OK(file->Read(offset, size, IOOptions(), &read, buf.data(),
                         /*dbg=*/nullptr));
    ASSERT_EQ(read.size(), size);
    std::string damaged = read.ToString();
    for (char& c : damaged) {
      c ^= 0x55;
    }
    ASSERT_OK(file->Write(offset, damaged, IOOptions(), /*dbg=*/nullptr));
    ASSERT_OK(file->Close(IOOptions(), /*dbg=*/nullptr));
  }

  // Whether the DB's shared table cache holds a reader for file `number`
  // (see BlobFileCache).
  bool ReaderCached(uint64_t number) {
    Cache* const cache = dbfull()->TEST_table_cache();
    Cache::Handle* const handle = cache->Lookup(GetSliceForKey(&number));
    if (handle == nullptr) {
      return false;
    }
    cache->Release(handle);
    return true;
  }

  bool BlogRegistered(uint64_t number) {
    return dbfull()->TEST_blog_file_registry().IsBlogFile(number);
  }

  // Counts blob file readers opened from now on into `*opens`.
  static void CountReaderOpens(std::atomic<int>* opens) {
    SyncPoint::GetInstance()->SetCallBack(
        "BlobFileReader::OpenFile:NewRandomAccessFile",
        [opens](void*) { opens->fetch_add(1); });
  }
};
TEST_F(DBBlobDirectWriteV2Test, ValuesAtLeastMinBlobSizeAreSeparated) {
  Options options = BdwV2Options();
  Reopen(options);

  std::map<std::string, std::string> expected;
  const std::vector<size_t> sizes = {
      0, 1, kMinBlobSize - 1, kMinBlobSize, kMinBlobSize + 1, 4096, 100 * 1024};
  Random rnd(301);
  for (size_t size : sizes) {
    const std::string key = "key" + std::to_string(size);
    expected[key] = rnd.RandomString(static_cast<int>(size));
    ASSERT_OK(Put(key, expected[key]));
  }

  for (size_t size : sizes) {
    const std::string key = "key" + std::to_string(size);
    if (size >= kMinBlobSize) {
      AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), key);
    } else {
      AssertInline(db_->DefaultColumnFamily(), key);
    }
  }
  VerifyContents(db_->DefaultColumnFamily(), expected);

  // The memtable holds BlobIndex entries, not the values.
  uint64_t memtable_size = 0;
  ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kCurSizeAllMemTables,
                                  &memtable_size));
  ASSERT_LT(memtable_size, 100 * 1024);

  // Close, then replay the blog WAL.
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

TEST_F(DBBlobDirectWriteV2Test, ReadAfterWriteThroughCachedReader) {
  Options options = BdwV2Options();
  Reopen(options);

  const std::string first(200, 'a');
  const std::string second(300, 'b');
  const std::string third(400, 'c');
  ASSERT_OK(Put("k1", first));
  // Caches a reader for the active blog WAL.
  ASSERT_EQ(Get("k1"), first);

  // Both values lie past the size the cached reader saw.
  ASSERT_OK(Put("k2", second));
  ASSERT_OK(Put("k3", third));
  ASSERT_EQ(Get("k2"), second);
  ASSERT_EQ(Get("k3"), third);
  VerifyContents(db_->DefaultColumnFamily(),
                 {{"k1", first}, {"k2", second}, {"k3", third}});
}

TEST_F(DBBlobDirectWriteV2Test, SnapshotsDeletesAndReputs) {
  Options options = BdwV2Options();
  Reopen(options);

  const std::string v1(100, '1');
  const std::string v2(150, '2');
  const std::string v3(200, '3');
  ASSERT_OK(Put("a", v1));
  ASSERT_OK(Put("b", v1));
  const Snapshot* snap1 = db_->GetSnapshot();
  ASSERT_OK(Put("a", v2));
  ASSERT_OK(Delete("b"));
  const Snapshot* snap2 = db_->GetSnapshot();
  ASSERT_OK(Put("b", v3));
  ASSERT_OK(SingleDelete("a"));

  VerifyContents(db_->DefaultColumnFamily(), {{"a", v1}, {"b", v1}}, snap1);
  VerifyContents(db_->DefaultColumnFamily(), {{"a", v2}}, snap2);
  VerifyContents(db_->DefaultColumnFamily(), {{"b", v3}});

  db_->ReleaseSnapshot(snap1);
  db_->ReleaseSnapshot(snap2);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), {{"b", v3}});
}

TEST_F(DBBlobDirectWriteV2Test, MixedBatchLeavesCallerBatchUnchanged) {
  Options options = BdwV2Options();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(options);

  const std::string large1(kMinBlobSize, 'L');
  const std::string large2(5000, 'M');
  const std::string large_operand(kMinBlobSize * 2, 'O');
  ASSERT_OK(Put("deleted", large1));

  WriteBatch batch;
  ASSERT_OK(batch.Put("small", "s"));
  ASSERT_OK(batch.Put("large1", large1));
  ASSERT_OK(batch.Delete("deleted"));
  ASSERT_OK(batch.PutLogData("log data"));
  ASSERT_OK(batch.Put("large2", large2));
  ASSERT_OK(batch.Merge("large1", large_operand));
  ASSERT_OK(batch.Merge("merged", large_operand));
  const std::string contents_before = batch.Data();
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  // Never edited in place.
  ASSERT_EQ(batch.Data(), contents_before);

  AssertInline(db_->DefaultColumnFamily(), "small");
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "large2");
  // Merge operands stay inline, also on top of a separated base value.
  std::string merge_result;
  ASSERT_OK(db_->Get(ReadOptions(), "large1", &merge_result));
  ASSERT_EQ(merge_result, large1 + "," + large_operand);
  std::vector<PinnableSlice> operands(2);
  GetMergeOperandsOptions merge_operands_options;
  merge_operands_options.expected_max_number_of_operands = 2;
  int num_operands = 0;
  ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                  "large1", operands.data(),
                                  &merge_operands_options, &num_operands));
  ASSERT_EQ(num_operands, 2);
  ASSERT_EQ(operands[0], large1);
  ASSERT_EQ(operands[1], large_operand);
  const std::map<std::string, std::string> expected = {
      {"small", "s"},
      {"large1", large1 + "," + large_operand},
      {"large2", large2},
      {"merged", large_operand}};
  VerifyContents(db_->DefaultColumnFamily(), expected);

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

TEST_F(DBBlobDirectWriteV2Test, InlineWrites) {
  Options options = BdwV2Options();
  Reopen(options);

  const std::string large(1000, 'x');
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "no_wal", large));
  AssertInline(db_->DefaultColumnFamily(), "no_wal");

  WriteBatch timed_put;
  ASSERT_OK(timed_put.TimedPut(db_->DefaultColumnFamily(), "timed", large,
                               /*write_unix_time=*/100));
  ASSERT_OK(db_->Write(WriteOptions(), &timed_put));
  ASSERT_EQ(Get("timed"), large);

  // With the option off, or a column family without blob files, values stay
  // inline.
  Options no_blob_files = options;
  no_blob_files.enable_blob_files = false;
  CreateColumnFamilies({"no_blob_files"}, no_blob_files);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "no_blob_files"},
                           std::vector<Options>{options, no_blob_files});
  ASSERT_OK(Put(1, "k", large));
  AssertInline(handles_[1], "k");
  ASSERT_OK(db_->SetOptions(handles_[1], {{"enable_blob_files", "true"}}));
  ASSERT_OK(Put(1, "k2", large));
  AssertSeparatedIntoActiveWal(handles_[1], "k2");

  Close();
  options.blob_direct_write_v2 = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", large));
  AssertInline(db_->DefaultColumnFamily(), "k");
}

TEST_F(DBBlobDirectWriteV2Test, IngestedWriteBatchWithIndexStaysInline) {
  const std::string large(1000, 'x');
  for (bool enable_blob_files : {false, true}) {
    SCOPED_TRACE("enable_blob_files=" + std::to_string(enable_blob_files));
    Options options = BdwV2Options();
    options.enable_blob_files = enable_blob_files;
    // Room for both immutable memtables while their flush is held below.
    options.max_write_buffer_number = 4;
    DestroyAndReopen(options);
    ASSERT_TRUE(BlogRegistered(dbfull()->TEST_LogfileNumber()));

    // The ingestion flushes this memtable, so it holds only an inline value
    // (flushing blog WAL indexes is not supported yet).
    std::map<std::string, std::string> expected;
    expected["a_before"] = "small";
    ASSERT_OK(Put("a_before", expected["a_before"]));

    // Holds the flush the ingestion requests, so reads below see the
    // WBWI-based immutable memtable.
    test::SleepingBackgroundTask sleeping_task;
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                   Env::Priority::HIGH);
    sleeping_task.WaitUntilSleeping();

    // Reads pass a blob fetcher to every memtable once a blog WAL is
    // registered, including the WBWI-based memtable.
    auto wbwi = std::make_shared<WriteBatchWithIndex>(options.comparator, 0,
                                                      /*overwrite_key=*/true);
    expected["b_large"] = large + "b";
    expected["c_small"] = "small";
    ASSERT_OK(wbwi->Put("b_large", expected["b_large"]));
    ASSERT_OK(wbwi->Put("c_small", expected["c_small"]));
    WriteOptions no_wal;
    no_wal.disableWAL = true;
    ASSERT_OK(db_->IngestWriteBatchWithIndex(no_wal, wbwi));
    AssertInline(db_->DefaultColumnFamily(), "b_large");
    VerifyContents(db_->DefaultColumnFamily(), expected);

    expected["d_after"] = large + "d";
    ASSERT_OK(Put("d_after", expected["d_after"]));
    if (enable_blob_files) {
      AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "d_after");
    }
    VerifyContents(db_->DefaultColumnFamily(), expected);

    sleeping_task.WakeUp();
    sleeping_task.WaitUntilDone();
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
}

TEST_F(DBBlobDirectWriteV2Test, PutEntityWithMixedColumns) {
  Options options = BdwV2Options();
  // Required by GetEntityLazy().
  options.max_open_files = -1;
  CreateAndReopenWithCF({"other"}, options);

  const std::string large(500, 'v');
  const std::string big(kMinBlobSize, 'b');
  // Sorted by name, as reads return them.
  const WideColumns columns{
      {kDefaultWideColumnName, large}, {"big", big}, {"small", "s"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[1], "entity", columns));
  // Through the batch path too.
  WriteBatch batch;
  ASSERT_OK(batch.PutEntity(handles_[1], "batch_entity", columns));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  // Attribute groups across column families.
  ASSERT_OK(db_->PutEntity(WriteOptions(), "ag",
                           {AttributeGroup(db_->DefaultColumnFamily(), columns),
                            AttributeGroup(handles_[1], {{"tiny", "t"}})}));

  auto verify = [&]() {
    for (const char* key : {"entity", "batch_entity"}) {
      PinnableWideColumns result;
      ASSERT_OK(db_->GetEntity(ReadOptions(), handles_[1], key, &result));
      ASSERT_EQ(result.columns(), columns) << key;
    }
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "ag",
                             &result));
    ASSERT_EQ(result.columns(), columns);
    ASSERT_OK(db_->GetEntity(ReadOptions(), handles_[1], "ag", &result));
    ASSERT_EQ(result.columns(), WideColumns({{"tiny", "t"}}));
    ASSERT_EQ(Get(1, "entity"), large);

    std::unique_ptr<Iterator> iter(
        db_->NewIterator(ReadOptions(), handles_[1]));
    iter->Seek("batch_entity");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->columns(), columns);
    ASSERT_EQ(iter->value(), large);
    iter->SeekForPrev("entity");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), "entity");
    ASSERT_EQ(iter->columns(), columns);
    ASSERT_OK(iter->status());

    std::array<Slice, 2> keys{{"entity", "batch_entity"}};
    std::array<PinnableWideColumns, 2> entities;
    std::array<Status, 2> statuses;
    db_->MultiGetEntity(ReadOptions(), handles_[1], keys.size(), keys.data(),
                        entities.data(), statuses.data());
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(entities[i].columns(), columns);
    }

    LazyWideColumns lazy;
    ASSERT_OK(db_->GetEntityLazy(ReadOptions(), handles_[1], "entity", &lazy));
    ASSERT_EQ(lazy.size(), columns.size());
    for (size_t i = 0; i < columns.size(); ++i) {
      ASSERT_EQ(lazy[i].name(), columns[i].name());
      PinnableSlice column_value;
      ASSERT_OK(lazy.ResolveColumn(lazy[i], &column_value));
      ASSERT_EQ(column_value, columns[i].value());
    }
    LazyWideColumnsBatch lazy_batch;
    db_->MultiGetEntityLazy(ReadOptions(), handles_[1], keys.size(),
                            keys.data(), &lazy_batch, statuses.data());
    std::array<PinnableSlice, 2> results;
    std::array<Status, 2> read_statuses;
    std::array<LazyColumnReadRequest, 2> reads;
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_OK(statuses[i]);
      reads[i].column = &lazy_batch[i][1];
      reads[i].offset = 0;
      reads[i].length = kLazyWholeColumn;
      reads[i].result = &results[i];
      reads[i].status = &read_statuses[i];
    }
    ASSERT_OK(lazy_batch.MultiResolve(reads.size(), reads.data()));
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_OK(read_statuses[i]);
      ASSERT_EQ(results[i], big);
    }
  };
  verify();

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  verify();
}

TEST_F(DBBlobDirectWriteV2Test, ColumnFamiliesWithAndWithoutBlobFiles) {
  Options options = BdwV2Options();
  Options small_threshold = options;
  small_threshold.min_blob_size = 8;
  Options no_blobs = options;
  no_blobs.enable_blob_files = false;
  const std::vector<std::string> names = {kDefaultColumnFamilyName,
                                          "small_threshold", "no_blobs"};
  const std::vector<Options> cf_options = {options, small_threshold, no_blobs};
  Reopen(options);
  CreateColumnFamilies({"small_threshold"}, small_threshold);
  CreateColumnFamilies({"no_blobs"}, no_blobs);
  ReopenWithColumnFamilies(names, cf_options);

  const std::string value(32, 'v');
  const std::string large(kMinBlobSize, 'L');
  WriteBatch batch;
  for (int cf = 0; cf < 3; ++cf) {
    ASSERT_OK(batch.Put(handles_[cf], "value", value));
    ASSERT_OK(batch.Put(handles_[cf], "large", large));
  }
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  AssertInline(handles_[0], "value");
  AssertSeparatedIntoActiveWal(handles_[0], "large");
  AssertSeparatedIntoActiveWal(handles_[1], "value");
  AssertSeparatedIntoActiveWal(handles_[1], "large");
  AssertInline(handles_[2], "value");
  AssertInline(handles_[2], "large");

  // One preamble for the batch: the blobs of every column family share the
  // WAL.
  BlobIndex a;
  BlobIndex b;
  ASSERT_TRUE(GetStoredBlobIndex(handles_[0], "large", &a));
  ASSERT_TRUE(GetStoredBlobIndex(handles_[1], "large", &b));
  ASSERT_EQ(a.file_number(), b.file_number());

  // A batch whose values pass the bound over all column families (the
  // smallest min_blob_size) but that no column family separates is applied as
  // is, without being copied.
  std::atomic<int> transforms{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlogBlobSeparator::TransformBatch",
      [&](void*) { transforms.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  WriteBatch inline_batch;
  ASSERT_OK(inline_batch.Put(handles_[0], "value2", value));
  ASSERT_OK(inline_batch.Put(handles_[2], "large2", large));
  ASSERT_OK(db_->Write(WriteOptions(), &inline_batch));
  ASSERT_EQ(transforms.load(), 0);
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_EQ(transforms.load(), 1);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  AssertInline(handles_[0], "value2");
  AssertInline(handles_[2], "large2");

  const std::map<std::string, std::string> expected[] = {
      {{"large", large}, {"value", value}, {"value2", value}},
      {{"large", large}, {"value", value}},
      {{"large", large}, {"large2", large}, {"value", value}}};
  for (int cf = 0; cf < 3; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ReopenWithColumnFamilies(names, cf_options);
  for (int cf = 0; cf < 3; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

TEST_F(DBBlobDirectWriteV2Test, UserDefinedTimestamps) {
  Options options = BdwV2Options();
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  DestroyAndReopen(options);

  auto ts_of = [](uint64_t ts) {
    std::string encoded;
    PutFixed64(&encoded, ts);
    return encoded;
  };
  const std::string ts1 = ts_of(1);
  const std::string ts2 = ts_of(2);
  const std::string v1(300, '1');
  const std::string v2(400, '2');
  ASSERT_OK(db_->Put(WriteOptions(), "key", ts1, v1));
  WriteBatch batch(0, 0, 0, sizeof(uint64_t));
  ASSERT_OK(batch.Put(db_->DefaultColumnFamily(), "key", ts2, v2));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  // The timestamp size record precedes the first preamble.
  const std::vector<BlogRecordType> types =
      ReadRecordTypes(ActiveBlogPath(), /*header=*/nullptr);
  auto ts_record = std::find(types.begin(), types.end(),
                             kBlogUserDefinedTimestampSizeRecord);
  auto preamble =
      std::find(types.begin(), types.end(), kBlogPreambleStartRecord);
  ASSERT_NE(ts_record, types.end());
  ASSERT_NE(preamble, types.end());
  ASSERT_LT(ts_record - types.begin(), preamble - types.begin());

  auto verify = [&]() {
    for (const auto& [ts, value] :
         std::vector<std::pair<std::string, std::string>>{{ts1, v1},
                                                          {ts2, v2}}) {
      Slice read_ts(ts);
      ReadOptions read_options;
      read_options.timestamp = &read_ts;
      std::string result;
      ASSERT_OK(db_->Get(read_options, "key", &result));
      ASSERT_EQ(result, value);
    }
  };
  verify();
  Slice read_ts(ts2);
  BlobIndex blob_index;
  ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "key", &blob_index,
                                 &read_ts));
  Reopen(options);
  verify();
}

// A Put whose key is one byte over WriteBatch's bound fails with
// InvalidArgument before anything allocates the key's size (its bytes are
// never read), as without the option. One configuration per test, so that
// each can run alone under an address-space limit.
class DBBlobDirectWriteV2OversizedPutTest : public DBBlobDirectWriteV2Test {
 protected:
  void Check(bool enabled, bool timestamped) {
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = enabled;
    if (timestamped) {
      options.comparator = test::BytewiseComparatorWithU64TsWrapper();
    }
    DestroyAndReopen(options);
    std::string ts;
    PutFixed64(&ts, 1);
    const size_t key_size = size_t{std::numeric_limits<uint32_t>::max()} -
                            kNumInternalBytes + 1 -
                            (timestamped ? ts.size() : 0);
    const Slice invalid_key("k", key_size);
    const std::string value(128, 'v');
    const Status s = timestamped
                         ? db_->Put(WriteOptions(), db_->DefaultColumnFamily(),
                                    invalid_key, ts, value)
                         : db_->Put(WriteOptions(), invalid_key, value);
    EXPECT_EQ(s.code(), Status::Code::kInvalidArgument) << s.ToString();
    EXPECT_EQ(s.ToString(), "Invalid argument: key is too large");
    Close();
  }
};

TEST_F(DBBlobDirectWriteV2OversizedPutTest, FeatureOff) { Check(false, false); }
TEST_F(DBBlobDirectWriteV2OversizedPutTest, FeatureOn) { Check(true, false); }
TEST_F(DBBlobDirectWriteV2OversizedPutTest, TimestampedFeatureOff) {
  Check(false, true);
}
TEST_F(DBBlobDirectWriteV2OversizedPutTest, TimestampedFeatureOn) {
  Check(true, true);
}

TEST_F(DBBlobDirectWriteV2Test, StreamingCompressionAndBlobCompression) {
  if (!ZSTD_Supported()) {
    ROCKSDB_GTEST_SKIP("Requires ZSTD");
    return;
  }
  Options options = BdwV2Options();
  options.wal_compression = kZSTD;
  options.blog_wal_streaming_compression = true;
  options.blob_compression_type = kZSTD;
  Reopen(options);

  std::map<std::string, std::string> expected;
  Random rnd(17);
  for (int i = 0; i < 50; ++i) {
    // Compressible blobs, and batches large enough to stream directly.
    const std::string key = "key" + std::to_string(i);
    expected[key] = std::string(1000 + i, static_cast<char>('a' + i % 26));
    WriteBatch batch;
    ASSERT_OK(batch.Put(key, expected[key]));
    const std::string small_key = "small" + std::to_string(i);
    expected[small_key] = rnd.RandomString(50);
    ASSERT_OK(batch.Put(small_key, expected[small_key]));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  }
  // A batch over 16 KiB streams straight into an unspecified-size record.
  WriteBatch big_batch;
  for (int i = 0; i < 400; ++i) {
    const std::string key = "inline" + std::to_string(i);
    expected[key] = rnd.RandomString(50);
    ASSERT_OK(big_batch.Put(key, expected[key]));
  }
  expected["big_batch_blob"] = std::string(3000, 'q');
  ASSERT_OK(big_batch.Put("big_batch_blob", expected["big_batch_blob"]));
  ASSERT_OK(db_->Write(WriteOptions(), &big_batch));

  BlobIndex blob_index;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "key0", &blob_index));
  ASSERT_EQ(blob_index.compression(), kZSTD);
  ASSERT_LT(blob_index.size(), 1000);
  VerifyContents(db_->DefaultColumnFamily(), expected);

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// Which compression manager properties a blog WAL header declares: each only
// when the file may hold compressed records of its kind.
TEST_F(DBBlobDirectWriteV2Test, HeaderCompressionProperties) {
  const CompressionType blob_compression = SupportedBlobCompression();
  if (blob_compression == kNoCompression || !ZSTD_Supported()) {
    ROCKSDB_GTEST_SKIP("Requires ZSTD and a blob compression library");
    return;
  }
  const std::string builtin_name =
      GetBuiltinV2CompressionManager()->CompatibilityName();
  struct Case {
    bool enable_blob_files;
    CompressionType blob_compression_type;
    CompressionType wal_compression;
    bool expect_write_batch_manager;
    bool expect_blob_manager;
  };
  const Case cases[] = {
      {true, kNoCompression, kNoCompression, false, false},
      {true, blob_compression, kNoCompression, false, true},
      {true, kNoCompression, kZSTD, true, false},
      {true, blob_compression, kZSTD, true, true},
      {false, blob_compression, kNoCompression, false, false},
      {false, blob_compression, kZSTD, true, false},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(
        "enable_blob_files=" + std::to_string(c.enable_blob_files) +
        " blob_compression_type=" + std::to_string(c.blob_compression_type) +
        " wal_compression=" + std::to_string(c.wal_compression));
    Options options = BdwV2Options();
    options.enable_blob_files = c.enable_blob_files;
    options.blob_compression_type = c.blob_compression_type;
    options.wal_compression = c.wal_compression;
    DestroyAndReopen(options);
    const std::string value(2000, 'v');
    ASSERT_OK(Put("k", value));
    AssertActiveBlogCompressionProperties(
        c.expect_write_batch_manager ? builtin_name.c_str() : nullptr,
        c.expect_blob_manager ? builtin_name.c_str() : nullptr);
    if (c.enable_blob_files) {
      AssertSeparatedWithCompression(db_->DefaultColumnFamily(), "k",
                                     value.size(), c.blob_compression_type);
    } else {
      AssertInline(db_->DefaultColumnFamily(), "k");
    }
    Reopen(options);
    ASSERT_EQ(Get("k"), value);
  }
}

// A blog WAL whose header declares no blob compression manager, because no
// column family compressed blobs when it was created, holds uncompressed
// blob records if blob compression is enabled while it is active: through a
// new column family or SetOptions. The next blog WAL declares the built-in
// manager and holds compressed blob records, unless it was precreated
// asynchronously before the change.
TEST_F(DBBlobDirectWriteV2Test, BlogCreatedBeforeBlobCompression) {
  const CompressionType blob_compression = SupportedBlobCompression();
  if (blob_compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("Requires a blob compression library");
    return;
  }
  const std::string builtin_name =
      GetBuiltinV2CompressionManager()->CompatibilityName();
  for (int variant = 0; variant < 4; ++variant) {
    const bool create_column_family = (variant & 1) == 0;
    const bool async_wal_precreate = (variant & 2) != 0;
    SCOPED_TRACE(
        "async_wal_precreate=" + std::to_string(async_wal_precreate) +
        " create_column_family=" + std::to_string(create_column_family));
    // Column family 0 never has blob files; flushing it switches the WAL.
    Options plain = BdwV2Options();
    plain.enable_blob_files = false;
    plain.async_wal_precreate = async_wal_precreate;
    Options blob = BdwV2Options();
    blob.async_wal_precreate = async_wal_precreate;
    ColumnFamilyHandle* blob_cf = nullptr;
    if (create_column_family) {
      blob.blob_compression_type = blob_compression;
      DestroyAndReopen(plain);
      AssertActiveBlogCompressionProperties(nullptr, nullptr);
      CreateColumnFamilies({"blob"}, blob);
      blob_cf = handles_[0];
    } else {
      DestroyAndReopen(plain);
      CreateColumnFamilies({"blob"}, blob);
      ReopenWithColumnFamilies({kDefaultColumnFamilyName, "blob"},
                               std::vector<Options>{plain, blob});
      blob_cf = handles_[1];
      AssertActiveBlogCompressionProperties(nullptr, nullptr);
      std::string blob_compression_name;
      ASSERT_OK(GetStringFromCompressionType(&blob_compression_name,
                                             blob_compression));
      ASSERT_OK(db_->SetOptions(
          blob_cf, {{"blob_compression_type", blob_compression_name}}));
      blob.blob_compression_type = blob_compression;
    }

    std::map<std::string, std::string> expected;
    const std::string value1(3000, '1');
    expected["k1"] = value1;
    ASSERT_OK(db_->Put(WriteOptions(), blob_cf, "k1", value1));
    AssertSeparatedWithCompression(blob_cf, "k1", value1.size(),
                                   kNoCompression);
    AssertActiveBlogCompressionProperties(nullptr, nullptr);

    ASSERT_OK(db_->Put(WriteOptions(), "plain", "p"));
    ASSERT_OK(db_->Flush(FlushOptions()));
    const std::string value2(3000, '2');
    expected["k2"] = value2;
    ASSERT_OK(db_->Put(WriteOptions(), blob_cf, "k2", value2));
    BlogFileHeader header;
    ReadRecordTypes(ActiveBlogPath(), &header);
    const bool declared =
        header.HasProperty(kBlogPropBlobCompressionCompatibilityName);
    ASSERT_TRUE(declared || async_wal_precreate);
    AssertSeparatedWithCompression(
        blob_cf, "k2", value2.size(),
        declared ? blob_compression : kNoCompression);
    AssertActiveBlogCompressionProperties(
        nullptr, declared ? builtin_name.c_str() : nullptr);
    VerifyContents(blob_cf, expected);

    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "blob"},
                             std::vector<Options>{plain, blob});
    VerifyContents(handles_[1], expected);
  }
}

TEST_F(DBBlobDirectWriteV2Test, RecycledBlogFile) {
  Options options = BdwV2Options();
  options.recycle_log_file_num = 2;
  // The reused file declares the built-in blob compression manager.
  const CompressionType blob_compression = SupportedBlobCompression();
  options.blob_compression_type = blob_compression;
  const std::string builtin_name =
      GetBuiltinV2CompressionManager()->CompatibilityName();
  Reopen(options);

  // Memtables with inline values only can flush; their blog WAL becomes
  // recyclable.
  ASSERT_OK(Put("small", "s"));
  const uint64_t first_wal = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  // The flush job queues the obsolete WAL for recycling after the flush
  // itself completes; the next WAL switch must find it there.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("small2", "s"));
  ASSERT_OK(Flush());

  std::map<std::string, std::string> expected = {{"small", "s"},
                                                 {"small2", "s"}};
  Random rnd(5);
  for (int i = 0; i < 20; ++i) {
    const std::string key = "large" + std::to_string(i);
    expected[key] = rnd.RandomString(500);
    ASSERT_OK(Put(key, expected[key]));
  }
  const std::string compressible(2000, 'c');
  expected["compressible"] = compressible;
  ASSERT_OK(Put("compressible", compressible));
  // The active WAL reuses the first one, renamed to a new number.
  ASSERT_NE(dbfull()->TEST_LogfileNumber(), first_wal);
  ASSERT_FALSE(env_->FileExists(BlogPath(env_, dbname_, first_wal)).ok());
  BlogFileHeader header;
  ReadRecordTypes(ActiveBlogPath(), &header);
  ASSERT_TRUE(header.is_recycled());
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "large0");
  AssertActiveBlogCompressionProperties(
      nullptr,
      blob_compression != kNoCompression ? builtin_name.c_str() : nullptr);
  AssertSeparatedWithCompression(db_->DefaultColumnFamily(), "compressible",
                                 compressible.size(), blob_compression);
  VerifyContents(db_->DefaultColumnFamily(), expected);

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A recycled WAL's reader caches the physical size of the reused file, which
// can exceed the size of the file once its old tail is trimmed at close; the
// referenced blob stays readable through the cached reader.
TEST_F(DBBlobDirectWriteV2Test, RecycledWalCachedSizeMayExceedClosedSize) {
  if (mem_env_) {
    ROCKSDB_GTEST_SKIP("MockFileSystem::ReuseWritableFile truncates on reuse");
    return;
  }
  Options options = BdwV2Options();
  options.min_blob_size = 128 * 1024;
  options.recycle_log_file_num = 2;
  options.background_close_inactive_wals = true;
  DestroyAndReopen(options);
  // A large first incarnation, recycled with only an inline value after it.
  ASSERT_OK(Put("old", std::string(64 * 1024, 'x')));
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(Put("small", "s"));
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(db_->SetOptions({{"min_blob_size", "64"}}));
  const std::string value(600, 'b');
  ASSERT_OK(Put("key", value));
  BlobIndex index;
  ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "key", &index));
  BlogFileHeader header;
  ReadRecordTypes(ActiveBlogPath(), &header);
  ASSERT_TRUE(header.is_recycled());
  ColumnFamilyData* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd();
  std::unique_ptr<BlobFileReader> reader;
  BlobFileOpenInfo file_info{index.file_number(), Slice(), Slice()};
  ASSERT_OK(cfd->blob_file_cache()->OpenBlobFileReaderUncached(
      ReadOptions(), file_info, /*file_read_hist=*/nullptr, &reader,
      /*dbg=*/nullptr));
  const uint64_t cached_size = reader->GetFileSize();
  ASSERT_OK(Flush());
  WaitForPurges();
  uint64_t closed_size = 0;
  ASSERT_OK(env_->GetFileSize(BlogPath(env_, dbname_, index.file_number()),
                              &closed_size));
  ASSERT_LT(closed_size, cached_size);
  std::unique_ptr<BlobContents> result;
  ASSERT_OK(reader->GetBlob(ReadOptions(), "key", index.offset(), index.size(),
                            index.compression(), /*prefetch_buffer=*/nullptr,
                            /*allocator=*/nullptr, &result,
                            /*bytes_read=*/nullptr));
  ASSERT_EQ(result->data(), value);
}

// Retiring a blog WAL (recycling, or deletion) removes it from the registry and
// evicts its cached reader before the file is reused or deleted, so no reader
// of the old file reads the reused one, which reads through a fresh reader
// under its new number.
TEST_F(DBBlobDirectWriteV2Test, RetiredBlogEvictsCachedReader) {
  for (bool recycle : {true, false}) {
    SCOPED_TRACE("recycle=" + std::to_string(recycle));
    Options options = BdwV2Options();
    options.recycle_log_file_num = recycle ? 1 : 0;
    DestroyAndReopen(options);

    const std::string v1(500, 'a');
    ASSERT_OK(Put("k1", v1));
    const uint64_t old_number = dbfull()->TEST_LogfileNumber();
    ASSERT_EQ(Get("k1"), v1);
    ASSERT_TRUE(ReaderCached(old_number));
    // A registered blog WAL may have a cached reader (checked only when
    // kMustFreeHeapAllocations).
    dbfull()->TEST_VerifyNoObsoleteFilesCached(/*db_mutex_already_held=*/false);
    // With the BlobIndex shadowed by a tombstone, the memtable flushes to an
    // SST without it, and the blog WAL becomes obsolete.
    ASSERT_OK(Delete("k1"));

    std::atomic<int> retired{0};
    auto check_retired = [&]() {
      retired.fetch_add(1);
      EXPECT_FALSE(BlogRegistered(old_number));
      EXPECT_FALSE(ReaderCached(old_number));
    };
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::CreateWAL:BeforeReuseWritableFile1",
        [&](void*) { check_retired(); });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::DeleteObsoleteFileImpl::BeforeDeletion", [&](void* arg) {
          const std::string& fname = *static_cast<std::string*>(arg);
          if (fname == BlogPath(env_, dbname_, old_number)) {
            check_retired();
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    // A recycled file is reused at the next WAL switch.
    ASSERT_OK(Put("small", "s"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(retired.load(), 1);
    ASSERT_FALSE(env_->FileExists(BlogPath(env_, dbname_, old_number)).ok());
    dbfull()->TEST_VerifyNoObsoleteFilesCached(/*db_mutex_already_held=*/false);

    const std::string v2(600, 'b');
    ASSERT_OK(Put("k2", v2));
    BlogFileHeader header;
    ReadRecordTypes(ActiveBlogPath(), &header);
    ASSERT_EQ(header.is_recycled(), recycle);
    std::atomic<int> opens{0};
    CountReaderOpens(&opens);
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_EQ(Get("k2"), v2);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(opens.load(), 1);
    ASSERT_EQ(Get("k1"), "NOT_FOUND");
    ASSERT_EQ(Get("small"), "s");
  }
}

// At reopen, recovery truncates the last replayed blog WAL (trimming
// preallocated space) before registering it, so no reader of it exists yet;
// reads then go through a fresh reader.
TEST_F(DBBlobDirectWriteV2Test, RecoveryTruncatesBlogBeforeRegistration) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  const std::string v1(500, 'a');
  ASSERT_OK(Put("k1", v1));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_EQ(Get("k1"), v1);
  ASSERT_TRUE(ReaderCached(blog_number));

  std::vector<std::string> events;
  std::mutex events_mutex;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::GetLogSizeAndMaybeTruncate:0", [&](void*) {
        std::lock_guard<std::mutex> lock(events_mutex);
        events.emplace_back("size");
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RestoreAliveLogFiles:RegisterBlog", [&](void* arg) {
        std::lock_guard<std::mutex> lock(events_mutex);
        events.emplace_back("register " +
                            std::to_string(*static_cast<uint64_t*>(arg)));
      });
  std::atomic<int> opens{0};
  CountReaderOpens(&opens);
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  ASSERT_EQ(Get("k1"), v1);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  const std::vector<std::string> expected = {
      "size", "register " + std::to_string(blog_number)};
  ASSERT_EQ(events, expected);
  ASSERT_EQ(opens.load(), 1);
  ASSERT_TRUE(BlogRegistered(blog_number));
}

// A Corruption read from a registered blog WAL is returned as is: its reader is
// neither evicted nor replaced by a freshly opened one (unlike BDW v1's
// files), whether the damaged blob lies within the size the cached reader saw
// or past it (refreshed in place first).
TEST_F(DBBlobDirectWriteV2Test, BlogReadCorruptionIsNotRetried) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  const std::string v1(500, 'a');
  const std::string v2(600, 'b');
  const std::string v3(700, 'c');
  ASSERT_OK(Put("k1", v1));
  ASSERT_OK(Put("k2", v2));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  const std::string path = ActiveBlogPath();
  ASSERT_EQ(Get("k1"), v1);
  ASSERT_TRUE(ReaderCached(blog_number));
  ASSERT_OK(Put("k3", v3));

  std::atomic<int> opens{0};
  CountReaderOpens(&opens);
  SyncPoint::GetInstance()->EnableProcessing();
  for (const char* key : {"k2", "k3"}) {
    SCOPED_TRACE(key);
    BlobIndex blob_index;
    ASSERT_TRUE(
        GetStoredBlobIndex(db_->DefaultColumnFamily(), key, &blob_index));
    DamageFile(path, blob_index.offset() + 10, 1);
    std::string value;
    const Status s = db_->Get(ReadOptions(), key, &value);
    ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
    ASSERT_TRUE(ReaderCached(blog_number));
  }
  ASSERT_EQ(Get("k1"), v1);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(opens.load(), 0);
}

TEST_F(DBBlobDirectWriteV2Test, WalBytesIncludeBlobs) {
  Options options = BdwV2Options();
  options.statistics = CreateDBStatistics();
  Reopen(options);

  const std::string large(10000, 'x');
  ASSERT_OK(Put("k", large));
  const uint64_t wal_bytes = options.statistics->getTickerCount(WAL_FILE_BYTES);
  ASSERT_GE(wal_bytes, large.size());
  ASSERT_LT(wal_bytes, large.size() + 200);
  ASSERT_GE(dbfull()->TEST_wals_total_size(), large.size());
}

TEST_F(DBBlobDirectWriteV2Test, BlogFilesAllowReadersWhileOpenForWrite) {
  class ContractCheckingFS : public FileSystemWrapper {
   public:
    explicit ContractCheckingFS(const std::shared_ptr<FileSystem>& target)
        : FileSystemWrapper(target) {}
    const char* Name() const override { return "ContractCheckingFS"; }
    IOStatus NewWritableFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSWritableFile>* result,
                             IODebugContext* dbg) override {
      Check(fname, file_opts);
      return target()->NewWritableFile(fname, file_opts, result, dbg);
    }
    IOStatus ReuseWritableFile(const std::string& fname,
                               const std::string& old_fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSWritableFile>* result,
                               IODebugContext* dbg) override {
      Check(fname, file_opts);
      return target()->ReuseWritableFile(fname, old_fname, file_opts, result,
                                         dbg);
    }
    std::atomic<int> blog_files_opened{0};

   private:
    void Check(const std::string& fname, const FileOptions& file_opts) {
      uint64_t number = 0;
      FileType type = kTempFile;
      if (ParseFileName(fname.substr(fname.rfind('/') + 1), &number, &type) &&
          type == kWalFile) {
        EXPECT_FALSE(
            HasFileOpenContract(file_opts.open_contract,
                                FileOpenContract::kNoReadersWhileOpenForWrite));
        blog_files_opened.fetch_add(1);
      }
    }
  };
  auto fs = std::make_shared<ContractCheckingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Options options = BdwV2Options();
  options.env = env.get();
  Reopen(options);
  ASSERT_OK(Put("k", std::string(100, 'x')));
  ASSERT_EQ(Get("k"), std::string(100, 'x'));
  ASSERT_GT(fs->blog_files_opened.load(), 0);
  Close();
}

TEST_F(DBBlobDirectWriteV2Test, PerKeyProtectionInfo) {
  Options options = BdwV2Options();
  options.memtable_protection_bytes_per_key = 8;
  Reopen(options);

  WriteOptions write_options;
  write_options.protection_bytes_per_key = 8;
  const std::string large(300, 'p');
  ASSERT_OK(db_->Put(write_options, "put", large));
  ASSERT_OK(db_->PutEntity(write_options, db_->DefaultColumnFamily(), "entity",
                           {{kDefaultWideColumnName, large}}));
  WriteBatch batch(/*reserved_bytes=*/0, /*max_bytes=*/0,
                   /*protection_bytes_per_key=*/8, /*default_cf_ts_sz=*/0);
  ASSERT_OK(batch.Put("batch", large));
  ASSERT_OK(batch.Put("small", "s"));
  ASSERT_OK(db_->Write(write_options, &batch));

  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "put");
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "batch");
  VerifyContents(
      db_->DefaultColumnFamily(),
      {{"put", large}, {"entity", large}, {"batch", large}, {"small", "s"}});
}

// Traces record the logical writes, with values, not the applied batches.
TEST_F(DBBlobDirectWriteV2Test, TracesLogicalWrites) {
  for (bool preserve_write_order : {false, true}) {
    SCOPED_TRACE("preserve_write_order=" +
                 std::to_string(preserve_write_order));
    Options options = BdwV2Options();
    DestroyAndReopen(options);
    const std::string trace_file = dbname_ + "/trace";
    TraceOptions trace_options;
    trace_options.preserve_write_order = preserve_write_order;
    std::unique_ptr<TraceWriter> trace_writer;
    ASSERT_OK(
        NewFileTraceWriter(env_, EnvOptions(), trace_file, &trace_writer));
    ASSERT_OK(db_->StartTrace(trace_options, std::move(trace_writer)));
    const std::string large(200, 't');
    ASSERT_OK(Put("put", large));
    WriteBatch batch;
    ASSERT_OK(batch.Put("batch", large));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(db_->EndTrace());
    AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "put");
    AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "batch");

    std::unique_ptr<TraceReader> trace_reader;
    ASSERT_OK(
        NewFileTraceReader(env_, EnvOptions(), trace_file, &trace_reader));
    std::unique_ptr<Replayer> replayer;
    ASSERT_OK(db_->NewDefaultReplayer({db_->DefaultColumnFamily()},
                                      std::move(trace_reader), &replayer));
    ASSERT_OK(replayer->Prepare());

    struct Inspector : public WriteBatch::Handler {
      Status PutCF(uint32_t, const Slice& key, const Slice& value) override {
        puts[key.ToString()] = value.ToString();
        return Status::OK();
      }
      Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
        ++blob_indexes;
        return Status::OK();
      }
      std::map<std::string, std::string> puts;
      int blob_indexes = 0;
    } inspector;
    for (int i = 0; i < 2; ++i) {
      std::unique_ptr<TraceRecord> record;
      ASSERT_OK(replayer->Next(&record));
      ASSERT_EQ(record->GetTraceType(), kTraceWrite);
      WriteBatch traced(static_cast<WriteQueryTraceRecord*>(record.get())
                            ->GetWriteBatchRep()
                            .ToString());
      ASSERT_OK(traced.Iterate(&inspector));
    }
    ASSERT_EQ(inspector.blob_indexes, 0);
    ASSERT_EQ(inspector.puts, (std::map<std::string, std::string>{
                                  {"put", large}, {"batch", large}}));
  }
}

// Writers of one group, from the Put, PutEntity and batch paths, with
// concurrent memtable writes: one preamble, then each writer inserts its own
// batch.
TEST_F(DBBlobDirectWriteV2Test, GroupCommitWithConcurrentMemtableWrites) {
  Options options = BdwV2Options();
  options.allow_concurrent_memtable_write = true;
  options.statistics = CreateDBStatistics();
  Reopen(options);

  constexpr int kWriters = 6;
  std::map<std::string, std::string> expected;
  for (const Status& s : WriteInOneGroup(kWriters, &expected)) {
    ASSERT_OK(s);
  }

  ASSERT_GE(options.statistics->getTickerCount(WRITE_DONE_BY_OTHER),
            static_cast<uint64_t>(kWriters - 1));
  for (int t = 0; t < kWriters; ++t) {
    AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(),
                                 "key" + std::to_string(t));
  }
  VerifyContents(db_->DefaultColumnFamily(), expected);

  // A single preamble served the group.
  const std::vector<BlogRecordType> types =
      ReadRecordTypes(ActiveBlogPath(), /*header=*/nullptr);
  ASSERT_EQ(std::count(types.begin(), types.end(), kBlogPreambleStartRecord),
            1);
  ASSERT_EQ(std::count(types.begin(), types.end(), kBlogBlobRecord), kWriters);

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

TEST_F(DBBlobDirectWriteV2Test, ManyWriterThreads) {
  Options options = BdwV2Options();
  options.allow_concurrent_memtable_write = true;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  Reopen(options);

  constexpr int kThreads = 8;
  constexpr int kOpsPerThread = 200;
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t]() {
      Random rnd(seed + t);
      for (int i = 0; i < kOpsPerThread; ++i) {
        const std::string key =
            "t" + std::to_string(t) + "_" + std::to_string(i);
        const std::string value(rnd.Uniform(2 * kMinBlobSize) + 1,
                                static_cast<char>('a' + t));
        WriteOptions write_options;
        write_options.sync = (i % 50) == 0;
        switch (i % 4) {
          case 0: {
            ASSERT_OK(db_->Put(write_options, key, value));
            // Read while other threads append to the same blog WAL: the cached
            // reader refreshes its size concurrently.
            std::string result;
            ASSERT_OK(db_->Get(ReadOptions(), key, &result));
            ASSERT_EQ(result, value);
            break;
          }
          case 1:
            ASSERT_OK(db_->PutEntity(write_options, db_->DefaultColumnFamily(),
                                     key, {{kDefaultWideColumnName, value}}));
            break;
          case 2: {
            WriteBatch batch;
            ASSERT_OK(batch.Put(key, value));
            ASSERT_OK(batch.Merge(key, "m"));
            ASSERT_OK(db_->Write(write_options, &batch));
            break;
          }
          default: {
            WriteBatch batch;
            ASSERT_OK(batch.Put(key, value));
            ASSERT_OK(batch.Put(key + "_copy", value));
            ASSERT_OK(db_->Write(write_options, &batch));
            break;
          }
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  auto verify = [&]() {
    for (int t = 0; t < kThreads; ++t) {
      Random rnd(seed + t);
      for (int i = 0; i < kOpsPerThread; ++i) {
        const std::string key =
            "t" + std::to_string(t) + "_" + std::to_string(i);
        std::string value(rnd.Uniform(2 * kMinBlobSize) + 1,
                          static_cast<char>('a' + t));
        if (i % 4 == 2) {
          value += ",m";
        }
        ASSERT_EQ(Get(key), value);
        if (i % 4 == 3) {
          ASSERT_EQ(Get(key + "_copy"), value);
        }
      }
    }
  };
  verify();
  Reopen(options);
  verify();
}

// A failed blob or WAL append fails the whole group, like a failed WAL write:
// nothing reaches the memtable, and the bytes left behind are ignored on
// recovery.
TEST_F(DBBlobDirectWriteV2Test, FailedBlobAppendFailsWrite) {
  Options options = BdwV2Options();
  Reopen(options);

  const std::string before(300, 'b');
  ASSERT_OK(Put("before", before));

  std::atomic<int> appends{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlogBlobSeparator::WriteBlob:AfterAddBlobRecord", [&](void* arg) {
        // Fail the second blob of the batch.
        if (appends.fetch_add(1) == 1) {
          *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteBatch batch;
  ASSERT_OK(batch.Put("x", std::string(200, 'x')));
  ASSERT_OK(batch.Put("y", std::string(200, 'y')));
  ASSERT_EQ(db_->Write(WriteOptions(), &batch).code(), Status::Code::kIOError);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), "x", &value).IsNotFound());
  ASSERT_EQ(Get("before"), before);

  Reopen(options);
  ASSERT_TRUE(db_->Get(ReadOptions(), "x", &value).IsNotFound());
  ASSERT_TRUE(db_->Get(ReadOptions(), "y", &value).IsNotFound());
  ASSERT_EQ(Get("before"), before);
  ASSERT_OK(Put("after", before));
  ASSERT_EQ(Get("after"), before);
}

// Unsynced data is lost on a crash; a batch is lost together with its blobs.
TEST_F(DBBlobDirectWriteV2Test, DropUnsyncedData) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  for (bool random_prefix : {false, true}) {
    SCOPED_TRACE("random_prefix=" + std::to_string(random_prefix));
    Options options = BdwV2Options();
    options.env = fault_env.get();
    DestroyAndReopen(options);

    std::map<std::string, std::string> synced;
    // In write order.
    std::vector<std::pair<std::string, std::string>> unsynced;
    Random rnd(static_cast<uint32_t>(random_prefix ? 7 : 3));
    for (int i = 0; i < 40; ++i) {
      const std::string key = "key" + std::to_string(i);
      const std::string value =
          rnd.RandomString(static_cast<int>(rnd.Uniform(3 * kMinBlobSize) + 1));
      WriteOptions write_options;
      write_options.sync = (i % 5) == 4;
      WriteBatch batch;
      ASSERT_OK(batch.Put(key, value));
      ASSERT_OK(batch.Put(key + "_b", value));
      ASSERT_OK(db_->Write(write_options, &batch));
      if (write_options.sync) {
        // A sync covers everything before it.
        for (auto& [k, v] : unsynced) {
          synced[k] = v;
        }
        unsynced.clear();
        synced[key] = value;
      } else {
        unsynced.emplace_back(key, value);
      }
    }

    Close();
    if (random_prefix) {
      // Keeps a random prefix of each file's unsynced data.
      Random drop_rnd(11);
      ASSERT_OK(fault_fs->DropRandomUnsyncedFileData(&drop_rnd));
    } else {
      ASSERT_OK(fault_fs->DropUnsyncedFileData());
    }
    options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
    Reopen(options);

    for (const auto& [key, value] : synced) {
      ASSERT_EQ(Get(key), value);
      ASSERT_EQ(Get(key + "_b"), value);
    }
    bool lost = false;
    for (const auto& [key, value] : unsynced) {
      std::string result;
      Status s = db_->Get(ReadOptions(), key, &result);
      if (s.IsNotFound()) {
        lost = true;
        continue;
      }
      // Present only with its blob, never as a dangling index; and never
      // after a lost batch.
      ASSERT_OK(s);
      ASSERT_FALSE(lost);
      ASSERT_EQ(result, value);
      ASSERT_EQ(Get(key + "_b"), value);
    }
    if (!random_prefix) {
      ASSERT_TRUE(unsynced.empty() || lost);
    }
  }
  Destroy(last_options_);
}

class DBBlobDirectWriteV2RecoveryTest
    : public DBBlobDirectWriteV2Test,
      public testing::WithParamInterface<WALRecoveryMode> {};

// Truncates the active blog WAL at points inside the last write group, as a
// crash can, and reopens: earlier batches survive; the last batch is lost with
// its blobs. A complete preamble with no WriteBatch after it is not corruption.
TEST_P(DBBlobDirectWriteV2RecoveryTest, TruncatedTail) {
  const WALRecoveryMode mode = GetParam();
  enum class Cut {
    kInsideBlob,
    kAfterBlobs,
    kInsideBatch,
  };
  for (Cut cut : {Cut::kInsideBlob, Cut::kAfterBlobs, Cut::kInsideBatch}) {
    SCOPED_TRACE("cut=" + std::to_string(static_cast<int>(cut)));
    Options options = BdwV2Options();
    DestroyAndReopen(options);

    const std::string v1(500, '1');
    ASSERT_OK(Put("first", v1));
    WriteBatch batch;
    // A batch bigger than the compact format so its record is long.
    ASSERT_OK(batch.Put("last_a", std::string(400, 'a')));
    ASSERT_OK(batch.Put("last_b", std::string(400, 'b')));
    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(batch.Put("small" + std::to_string(i), "s"));
    }
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    BlobIndex last_blob;
    ASSERT_TRUE(
        GetStoredBlobIndex(db_->DefaultColumnFamily(), "last_b", &last_blob));
    const std::string path = ActiveBlogPath();
    Close();

    // Blob record: payload, then the 5-byte trailer and padding to 4 bytes.
    const uint64_t blobs_end =
        (last_blob.offset() + last_blob.size() + kBlogBlockTrailerSize + 3) &
        ~uint64_t{3};
    uint64_t truncate_at = 0;
    switch (cut) {
      case Cut::kInsideBlob:
        truncate_at = last_blob.offset() + last_blob.size() / 2;
        break;
      case Cut::kAfterBlobs:
        truncate_at = blobs_end;
        break;
      case Cut::kInsideBatch:
        truncate_at = blobs_end + 20;
        break;
    }
    uint64_t file_size = 0;
    ASSERT_OK(env_->GetFileSize(path, &file_size));
    ASSERT_LT(truncate_at, file_size);
    ASSERT_OK(test::TruncateFile(env_, path, truncate_at));

    options.wal_recovery_mode = mode;
    Status s = TryReopen(options);
    if (mode == WALRecoveryMode::kAbsoluteConsistency &&
        cut != Cut::kAfterBlobs) {
      // A torn record fails this mode.
      ASSERT_EQ(s.code(), Status::Code::kCorruption);
      continue;
    }
    ASSERT_OK(s);
    ASSERT_EQ(Get("first"), v1);
    std::string value;
    ASSERT_TRUE(db_->Get(ReadOptions(), "last_a", &value).IsNotFound());
    ASSERT_TRUE(db_->Get(ReadOptions(), "last_b", &value).IsNotFound());
    ASSERT_TRUE(db_->Get(ReadOptions(), "small0", &value).IsNotFound());
    // Writes continue in a new blog WAL.
    ASSERT_OK(Put("again", v1));
    Reopen(options);
    ASSERT_EQ(Get("again"), v1);
    ASSERT_EQ(Get("first"), v1);
  }
}

// WAL archival is not supported with blob_direct_write_v2: DB::Open refuses
// a nonzero WAL_ttl_seconds or WAL_size_limit_MB, which are not mutable
// (SetDBOptions() does not recognize them). Without the option, archival
// works as usual.
TEST_F(DBBlobDirectWriteV2Test, WalArchivalNotSupported) {
  for (bool ttl : {true, false}) {
    SCOPED_TRACE(ttl ? "WAL_ttl_seconds" : "WAL_size_limit_MB");
    Options options = BdwV2Options();
    // Large enough that the archived WAL checked below stays.
    (ttl ? options.WAL_ttl_seconds : options.WAL_size_limit_MB) = 1000;
    Close();
    ASSERT_OK(DestroyDB(dbname_, options));
    const Status s = TryReopen(options);
    ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
    ASSERT_NE(s.ToString().find("WAL archival"), std::string::npos);
    options.blob_direct_write_v2 = false;
    Reopen(options);
    ASSERT_OK(Put("k", "v"));
    const uint64_t wal = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    WaitForPurges();
    ASSERT_OK(env_->FileExists(ArchivedLogFileName(dbname_, wal)));
  }
  Reopen(BdwV2Options());
  for (const char* name : {"WAL_ttl_seconds", "WAL_size_limit_MB"}) {
    const Status s = db_->SetDBOptions({{name, "1"}});
    ASSERT_EQ(s.code(), Status::Code::kNotFound) << s.ToString();
  }
}

// A WalFilter that changes nothing and counts the records it sees.
class CountingWalFilter : public WalFilter {
 public:
  WalProcessingOption LogRecordFound(unsigned long long /*log_number*/,
                                     const std::string& /*log_file_name*/,
                                     const WriteBatch& /*batch*/,
                                     WriteBatch* /*new_batch*/,
                                     bool* /*batch_changed*/) override {
    ++records;
    return WalProcessingOption::kContinueProcessing;
  }
  const char* Name() const override { return "CountingWalFilter"; }
  int records = 0;
};

// DB::Open refuses a WalFilter together with blob_direct_write_v2.
TEST_F(DBBlobDirectWriteV2Test, WalFilterNotSupported) {
  Options options = BdwV2Options();
  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  CountingWalFilter filter;
  options.wal_filter = &filter;
  const Status s = TryReopen(options);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_NE(s.ToString().find("wal_filter"), std::string::npos);
  ASSERT_NE(s.ToString().find("blob_direct_write_v2"), std::string::npos);
}

// Replay of an entity that does not decode inserts it as written, with or
// without blob_direct_write_v2; reading it fails.
TEST_F(DBBlobDirectWriteV2Test, ReplayUndecodableEntityMatchesUpstream) {
  for (bool enabled : {false, true}) {
    SCOPED_TRACE("enabled=" + std::to_string(enabled));
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = enabled;
    options.avoid_flush_during_shutdown = true;
    DestroyAndReopen(options);
    WriteBatch batch;
    std::string garbage(1024, 'g');
    garbage[0] = '\x7f';  // unsupported wide column version
    ASSERT_OK(
        WriteBatchInternal::PutEntitySerialized(&batch, 0, "bad", garbage));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Put("good", std::string(600, 'g')));
    Reopen(options);
    PinnableWideColumns columns;
    ASSERT_EQ(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "bad",
                             &columns)
                  .code(),
              Status::Code::kCorruption);
    ASSERT_EQ(Get("good"), std::string(600, 'g'));
  }
}

// A V2 entity whose column names do not decode (here out of order) is opaque
// to replay even if a column has the shape of a blob index naming the
// replayed WAL or another file: it is inserted as written, like any value
// that does not decode, and does not affect the entries after it.
TEST_F(DBBlobDirectWriteV2Test, MalformedEntityIsNotAReference) {
  struct Case {
    bool other_file;
    WALRecoveryMode mode;
  };
  for (const Case& c : {Case{true, WALRecoveryMode::kAbsoluteConsistency},
                        Case{false, WALRecoveryMode::kSkipAnyCorruptedRecords},
                        Case{false, WALRecoveryMode::kPointInTimeRecovery}}) {
    SCOPED_TRACE("other_file=" + std::to_string(c.other_file) +
                 " mode=" + std::to_string(static_cast<int>(c.mode)));
    Options options = BdwV2Options();
    options.avoid_flush_during_shutdown = true;
    options.wal_recovery_mode = c.mode;
    DestroyAndReopen(options);
    std::string encoded_index;
    BlobIndex::EncodeBlob(
        &encoded_index,
        dbfull()->TEST_LogfileNumber() + (c.other_file ? 1000 : 0),
        /*offset=*/128, /*size=*/16, kNoCompression);
    BlobIndex index;
    ASSERT_OK(index.DecodeFrom(encoded_index));
    const WideColumns input{{"a", "placeholder"}, {"b", "small"}};
    std::string entity;
    ASSERT_OK(
        WideColumnSerialization::SerializeV2(input, {{0, index}}, entity));
    // The names section ends just before the values section, which holds the
    // blob index and then "small".
    const size_t names_end = entity.size() - encoded_index.size() - 5;
    ASSERT_EQ(entity.substr(names_end - 2, 2), "ab");
    entity.replace(names_end - 2, 2, "ba");
    WideColumns columns;
    std::vector<std::pair<size_t, BlobIndex>> blob_columns;
    ASSERT_EQ(
        WideColumnSerialization::Deserialize(entity, columns, &blob_columns)
            .code(),
        Status::Code::kCorruption);

    WriteBatch batch;
    ASSERT_OK(
        WriteBatchInternal::PutEntitySerialized(&batch, 0, "bad", entity));
    ASSERT_OK(batch.Put("good", "survives"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    const Status s = TryReopen(options);
    EXPECT_OK(s);
    if (!s.ok()) {
      continue;
    }
    EXPECT_EQ(Get("good"), "survives");
    PinnableWideColumns read;
    EXPECT_EQ(
        db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "bad", &read)
            .code(),
        Status::Code::kCorruption);
  }
}

// Damage to a batch's blob records in the middle of a blog WAL, by recovery
// mode. Blob records are handled like any other record: kAbsoluteConsistency
// and kTolerateCorruptedTailRecords fail the open and kPointInTimeRecovery
// stops at the damage. kSkipAnyCorruptedRecords skips the damaged records and
// replays the batch, so a read of a damaged blob fails with Corruption, as
// for a BlobIndex into a damaged blob file, while its other entries read. With
// streaming WAL compression, damage confined to a blob record's payload, whose
// authenticated prefix shows it is outside the stream, leaves the stream
// intact; other skipped damage (here, the preamble's escape sequences) may have
// hidden streamed bytes, so the streamed batches after it and the rest of the
// file are dropped instead.
TEST_P(DBBlobDirectWriteV2RecoveryTest, DamagedBlobsFailReads) {
  const WALRecoveryMode mode = GetParam();
  enum class Damage {
    kOneBlob,
    kPreambleStart,
    // The preamble start and every blob record of the batch.
    kWholePreamble,
  };
  for (bool streaming : {false, true}) {
    if (streaming && !ZSTD_Supported()) {
      continue;
    }
    for (Damage damage :
         {Damage::kOneBlob, Damage::kPreambleStart, Damage::kWholePreamble}) {
      SCOPED_TRACE("streaming=" + std::to_string(streaming) +
                   " damage=" + std::to_string(static_cast<int>(damage)));
      Options options = BdwV2Options();
      if (streaming) {
        options.wal_compression = kZSTD;
        options.blog_wal_streaming_compression = true;
      }
      DestroyAndReopen(options);

      const std::string v1(500, '1');
      const std::string va(600, 'a');
      const std::string vb(600, 'b');
      const std::string v3(700, '3');
      ASSERT_OK(Put("first", v1));
      WriteBatch batch;
      ASSERT_OK(batch.Put("middle_a", va));
      ASSERT_OK(batch.Put("middle_b", vb));
      ASSERT_OK(batch.Put("middle_small", "s"));
      ASSERT_OK(db_->Write(WriteOptions(), &batch));
      ASSERT_OK(Put("last", v3));
      BlobIndex blob_a;
      BlobIndex blob_b;
      ASSERT_TRUE(
          GetStoredBlobIndex(db_->DefaultColumnFamily(), "middle_a", &blob_a));
      ASSERT_TRUE(
          GetStoredBlobIndex(db_->DefaultColumnFamily(), "middle_b", &blob_b));
      ASSERT_LT(blob_a.offset(), blob_b.offset());
      const std::string path = ActiveBlogPath();
      Close();

      // The batch's preamble start (the last one before its first blob) and
      // its WriteBatch record (the first one after its last blob).
      uint64_t preamble_offset = 0;
      uint64_t batch_offset = 0;
      for (const auto& [type, offset] : ReadRecordOffsets(path)) {
        if (type == kBlogPreambleStartRecord && offset < blob_a.offset()) {
          preamble_offset = offset;
        }
        if (type == kBlogWriteBatchRecord && offset > blob_b.offset() &&
            batch_offset == 0) {
          batch_offset = offset;
        }
      }
      ASSERT_GT(preamble_offset, 0u);
      ASSERT_GT(batch_offset, blob_b.offset());
      switch (damage) {
        case Damage::kOneBlob:
          DamageFile(path, blob_a.offset() + 10, 1);
          break;
        case Damage::kPreambleStart:
          DamageFile(path, preamble_offset, 1);
          break;
        case Damage::kWholePreamble:
          DamageFile(path, preamble_offset,
                     lossless_cast<size_t>(batch_offset - preamble_offset));
          break;
      }

      options.wal_recovery_mode = mode;
      Status s = TryReopen(options);
      if (mode == WALRecoveryMode::kAbsoluteConsistency ||
          mode == WALRecoveryMode::kTolerateCorruptedTailRecords) {
        // Damage followed by intact records is not a torn tail.
        ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
        continue;
      }
      ASSERT_OK(s);
      ASSERT_EQ(Get("first"), v1);
      std::string value;
      if (mode == WALRecoveryMode::kPointInTimeRecovery ||
          (streaming && damage != Damage::kOneBlob)) {
        for (const char* key :
             {"middle_a", "middle_b", "middle_small", "last"}) {
          Status get_s = db_->Get(ReadOptions(), key, &value);
          ASSERT_TRUE(get_s.IsNotFound()) << key << " " << get_s.ToString();
        }
        continue;
      }
      ASSERT_EQ(Get("middle_small"), "s");
      ASSERT_EQ(Get("last"), v3);
      const bool a_damaged = damage != Damage::kPreambleStart;
      const bool b_damaged = damage == Damage::kWholePreamble;
      std::array<Slice, 2> keys = {"middle_a", "middle_b"};
      std::array<PinnableSlice, 2> values;
      std::array<Status, 2> statuses;
      db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), keys.size(),
                    keys.data(), values.data(), statuses.data());
      for (size_t i = 0; i < keys.size(); ++i) {
        const bool damaged = i == 0 ? a_damaged : b_damaged;
        const std::string& expected = i == 0 ? va : vb;
        SCOPED_TRACE(keys[i].ToString());
        Status get_s = db_->Get(ReadOptions(), keys[i], &value);
        if (damaged) {
          ASSERT_EQ(get_s.code(), Status::Code::kCorruption)
              << get_s.ToString();
          ASSERT_EQ(statuses[i].code(), Status::Code::kCorruption)
              << statuses[i].ToString();
        } else {
          ASSERT_OK(get_s);
          ASSERT_EQ(value, expected);
          ASSERT_OK(statuses[i]);
          ASSERT_EQ(values[i], expected);
        }
      }
      // An iterator stops with Corruption at a damaged blob.
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->Seek("middle_a");
      if (a_damaged) {
        ASSERT_FALSE(iter->Valid());
        ASSERT_EQ(iter->status().code(), Status::Code::kCorruption)
            << iter->status().ToString();
      } else {
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ(iter->value(), va);
      }
    }
  }
}

INSTANTIATE_TEST_CASE_P(
    DBBlobDirectWriteV2RecoveryTest, DBBlobDirectWriteV2RecoveryTest,
    ::testing::Values(WALRecoveryMode::kTolerateCorruptedTailRecords,
                      WALRecoveryMode::kAbsoluteConsistency,
                      WALRecoveryMode::kPointInTimeRecovery,
                      WALRecoveryMode::kSkipAnyCorruptedRecords));

// A failure while writing the group's blobs fails every writer of the group.
TEST_F(DBBlobDirectWriteV2Test, FailedBlobAppendFailsWholeGroup) {
  Options options = BdwV2Options();
  options.allow_concurrent_memtable_write = true;
  Reopen(options);

  std::atomic<int> appends{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlogBlobSeparator::WriteBlob:AfterAddBlobRecord", [&](void* arg) {
        if (appends.fetch_add(1) == 0) {
          *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
        }
      });
  constexpr int kWriters = 6;
  std::map<std::string, std::string> expected;
  // WriteInOneGroup() enables and clears sync point processing.
  for (const Status& s : WriteInOneGroup(kWriters, &expected)) {
    ASSERT_EQ(s.code(), Status::Code::kIOError);
  }
  ASSERT_EQ(appends.load(), 1);

  auto verify_absent = [&]() {
    for (const auto& [key, value] : expected) {
      std::string result;
      ASSERT_TRUE(db_->Get(ReadOptions(), key, &result).IsNotFound()) << key;
    }
  };
  verify_absent();
  Reopen(options);
  verify_absent();
}

// The WriteBatch append failing after the group's blobs were appended fails
// the write the same way: nothing reaches the memtable, and recovery ignores
// whatever reached the file.
TEST_F(DBBlobDirectWriteV2Test, FailedBatchAppendAfterBlobs) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  Options options = BdwV2Options();
  options.env = fault_env.get();
  Reopen(options);

  const std::string before(300, 'b');
  ASSERT_OK(Put("before", before));

  std::atomic<int> blobs_appended{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlogBlobSeparator::WriteBlob:AfterAddBlobRecord", [&](void* arg) {
        if (static_cast<IOStatus*>(arg)->ok()) {
          blobs_appended.fetch_add(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // Blob records stay buffered until the batch record pushes them out, so the
  // first file write to fail is the batch's.
  fault_fs->SetFilesystemActive(false, IOStatus::IOError("injected"));
  WriteBatch batch;
  ASSERT_OK(batch.Put("x", std::string(200, 'x')));
  ASSERT_OK(batch.Put("y", std::string(200, 'y')));
  ASSERT_EQ(db_->Write(WriteOptions(), &batch).code(), Status::Code::kIOError);
  fault_fs->SetFilesystemActive(true);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(blobs_appended.load(), 2);

  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), "x", &value).IsNotFound());
  ASSERT_TRUE(db_->Get(ReadOptions(), "y", &value).IsNotFound());
  ASSERT_EQ(Get("before"), before);

  Reopen(options);
  ASSERT_TRUE(db_->Get(ReadOptions(), "x", &value).IsNotFound());
  ASSERT_TRUE(db_->Get(ReadOptions(), "y", &value).IsNotFound());
  ASSERT_EQ(Get("before"), before);
  ASSERT_OK(Put("after", before));
  ASSERT_EQ(Get("after"), before);
  Close();
}

// The sequence gap filler of a recycled-WAL configuration comes before a
// group's blob preamble, never between the preamble and its batch.
TEST_F(DBBlobDirectWriteV2Test, GapFillerPrecedesPreamble) {
  Options options = BdwV2Options();
  options.recycle_log_file_num = 1;
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("seed", "s"));
  ASSERT_OK(Flush());
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "unlogged", "u"));
  const std::string value(600, 'v');
  ASSERT_OK(Put("logged", value));
  BlobIndex blob_index;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "logged", &blob_index));
  const std::vector<BlogRecordType> expected{
      kBlogWriteBatchRecord, kBlogPreambleStartRecord, kBlogBlobRecord,
      kBlogWriteBatchRecord};
  ASSERT_EQ(ReadRecordTypes(ActiveBlogPath(), /*header=*/nullptr), expected);
  Reopen(options);
  ASSERT_EQ(Get("logged"), value);
}

// An invalid PutEntity fails alone, with the status it gets without
// blob_direct_write_v2, before any of its values reaches the WAL; the DB keeps
// running, and a writer leading a group at the time is not affected.
TEST_F(DBBlobDirectWriteV2Test, InvalidEntityFailsOnlyItself) {
  const std::string large_value(600, 'v');
  const WideColumns bad{{"x", large_value}, {"x", "small"}};
  for (bool attribute_groups : {false, true}) {
    Status expected;
    for (bool enabled : {false, true}) {
      SCOPED_TRACE("attribute_groups=" + std::to_string(attribute_groups) +
                   " enabled=" + std::to_string(enabled));
      Options options = BdwV2Options();
      options.blob_direct_write_v2 = enabled;
      DestroyAndReopen(options);
      auto put_bad = [&]() {
        return attribute_groups
                   ? db_->PutEntity(WriteOptions(), "bad",
                                    AttributeGroups{AttributeGroup(
                                        db_->DefaultColumnFamily(), bad)})
                   : db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(),
                                    "bad", bad);
      };
      // A healthy writer leads a group until the bad write has returned.
      std::atomic<bool> bad_returned{false};
      std::atomic<bool> leader_held{false};
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::WriteImpl:BeforeLeaderEnters", [&](void*) {
            if (!leader_held.exchange(true)) {
              const auto deadline =
                  std::chrono::steady_clock::now() + std::chrono::minutes(5);
              while (!bad_returned.load() &&
                     std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
              }
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      Status leader_s;
      std::thread leader([&]() { leader_s = Put("leader", large_value); });
      while (!leader_held.load()) {
        std::this_thread::yield();
      }
      const Status bad_s = put_bad();
      bad_returned.store(true);
      leader.join();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();

      ASSERT_OK(leader_s);
      if (!enabled) {
        expected = bad_s;
        ASSERT_EQ(bad_s.code(), Status::Code::kCorruption);
        continue;
      }
      ASSERT_EQ(bad_s.code(), expected.code());
      ASSERT_EQ(bad_s.ToString(), expected.ToString());
      ASSERT_OK(dbfull()->TEST_GetBGError());
      ASSERT_OK(Put("healthy", large_value));
      // Only the two healthy writes started a preamble.
      const std::vector<BlogRecordType> types =
          ReadRecordTypes(ActiveBlogPath(), /*header=*/nullptr);
      ASSERT_EQ(
          std::count(types.begin(), types.end(), kBlogPreambleStartRecord), 2);
      Reopen(options);
      ASSERT_EQ(Get("healthy"), large_value);
      ASSERT_EQ(Get("leader"), large_value);
      ASSERT_EQ(Get("bad"), "NOT_FOUND");
    }
  }
}

// A deferred PutEntity gets the size limits of building a batch: a column
// value or a key over the limit, given as a Slice whose bytes are never read,
// fails before joining a write group, with or without blob_direct_write_v2.
TEST_F(DBBlobDirectWriteV2Test, DeferredEntityLimitsMatchUpstream) {
  const char byte = 'x';
  const Slice huge(&byte, size_t{std::numeric_limits<uint32_t>::max()} + 1);
  for (bool enabled : {false, true}) {
    SCOPED_TRACE("enabled=" + std::to_string(enabled));
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = enabled;
    DestroyAndReopen(options);
    Status s = db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "key",
                              WideColumns{{"c", huge}});
    ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);
    // A key over the limit, given the same way, with a separable column.
    s = db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), huge,
                       WideColumns{{"c", std::string(600, 'l')}});
    ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);
    ASSERT_OK(Put("healthy", "ok"));
  }
}

// A protected caller batch whose bytes changed after protection was computed
// gets the outcome it gets without blob_direct_write_v2: Corruption and the
// background error, with nothing of the group written to the WAL (not even a
// due sequence gap filler); in a group of two, led by either writer, both
// fail.
TEST_F(DBBlobDirectWriteV2Test, ProtectedBatchCorruptionMatchesUpstream) {
  // 0: alone; 1: leads a healthy writer; 2: follows a healthy leader.
  for (int group : {0, 1, 2}) {
    for (bool enabled : {false, true}) {
      SCOPED_TRACE("group=" + std::to_string(group) +
                   " enabled=" + std::to_string(enabled));
      Options options = BdwV2Options();
      options.blob_direct_write_v2 = enabled;
      options.recycle_log_file_num = 1;
      DestroyAndReopen(options);
      // The next WAL's first batch then needs a sequence gap filler.
      ASSERT_OK(Put("seed", "s"));
      ASSERT_OK(Flush());
      WriteOptions no_wal;
      no_wal.disableWAL = true;
      ASSERT_OK(db_->Put(no_wal, "unlogged", "u"));
      const std::string wal_path = ActiveBlogPath();
      uint64_t wal_file_size = 0;
      ASSERT_OK(env_->GetFileSize(wal_path, &wal_file_size));
      const uint64_t wals_total_size = dbfull()->TEST_wals_total_size();
      WriteOptions write_options;
      write_options.protection_bytes_per_key = 8;
      WriteBatch corrupted(0, 0, 8, 0);
      ASSERT_OK(corrupted.Put("corrupted", std::string(300, 'p')));
      // Memory corruption of the value's last byte; framing stays valid.
      const_cast<std::string&>(corrupted.Data()).back() = 'q';
      WriteBatch healthy(0, 0, 8, 0);
      ASSERT_OK(healthy.Put("healthy", std::string(300, 'h')));
      std::vector<std::function<Status()>> writes{
          [&]() { return db_->Write(write_options, &corrupted); }};
      if (group > 0) {
        writes.emplace_back(
            [&]() { return db_->Write(write_options, &healthy); });
      }
      if (group == 2) {
        std::swap(writes[0], writes[1]);
      }
      for (const Status& s : WriteInOneGroup(writes)) {
        ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
        ASSERT_EQ(s.ToString(), "Corruption: ProtectionInfo mismatch");
      }
      ASSERT_EQ(dbfull()->TEST_GetBGError().code(), Status::Code::kCorruption);
      ASSERT_EQ(dbfull()->TEST_wals_total_size(), wals_total_size);
      uint64_t size_after = 0;
      ASSERT_OK(env_->GetFileSize(wal_path, &size_after));
      ASSERT_EQ(size_after, wal_file_size);
      Reopen(options);
      ASSERT_EQ(Get("corrupted"), "NOT_FOUND");
      ASSERT_EQ(Get("healthy"), "NOT_FOUND");
      ASSERT_EQ(Get("seed"), "s");
    }
  }
}

// inplace_callback with blob files is not supported with blob_direct_write_v2:
// the callback updates only an inline value in place, while the write path
// replaces a separated value with a BlobIndex before the memtable insert.
// DB::Open and CreateColumnFamily return NotSupported for a column family with
// enable_blob_files, inplace_update_support and an inplace_callback, and
// SetOptions for turning blob files on in one. Without blob files, such a
// column family works as usual next to one that separates values.
TEST_F(DBBlobDirectWriteV2Test, InplaceCallbackWithBlobFilesNotSupported) {
  Options options = BdwV2Options();
  options.allow_concurrent_memtable_write = false;
  Options callback_blob = options;
  callback_blob.inplace_update_support = true;
  callback_blob.inplace_callback =
      +[](char*, uint32_t*, Slice delta, std::string* merged) {
        *merged = "callback:" + delta.ToString();
        return UpdateStatus::UPDATED;
      };
  Options callback_plain = callback_blob;
  callback_plain.enable_blob_files = false;

  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  Status s = TryReopen(callback_blob);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_NE(s.ToString().find("inplace_callback"), std::string::npos);
  Reopen(options);
  ColumnFamilyHandle* handle = nullptr;
  s = db_->CreateColumnFamily(callback_blob, "callback", &handle);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_EQ(handle, nullptr);
  CreateColumnFamilies({"callback"}, callback_plain);
  s = db_->SetOptions(handles_[0], {{"enable_blob_files", "true"}});
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_FALSE(dbfull()->GetOptions(handles_[0]).enable_blob_files);

  const std::string delta(128, 'd');
  ASSERT_OK(db_->Put(WriteOptions(), handles_[0], "key", delta));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), handles_[0], "key", &value));
  ASSERT_EQ(value, "callback:" + delta);
  ASSERT_OK(Put("other", delta));
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "other");
  ASSERT_EQ(Get("other"), delta);
}

// Contents the separator cannot decode get the outcome they get without
// blob_direct_write_v2: an undecodable entity is written and fails on read;
// a truncated record is written to the WAL and fails at the memtable with
// the background error, also when it follows a value that would be
// separated.
TEST_F(DBBlobDirectWriteV2Test, UndecodableContentsMatchUpstream) {
  enum class Damage { kEntity, kTruncatedFirst, kTruncatedAfterLarge };
  for (Damage damage : {Damage::kEntity, Damage::kTruncatedFirst,
                        Damage::kTruncatedAfterLarge}) {
    std::vector<Status::Code> expected;
    SequenceNumber expected_sequence = 0;
    int expected_batch_records = 0;
    for (bool enabled : {false, true}) {
      SCOPED_TRACE("damage=" + std::to_string(static_cast<int>(damage)) +
                   " enabled=" + std::to_string(enabled));
      Options options = BdwV2Options();
      options.blob_direct_write_v2 = enabled;
      options.paranoid_checks = true;
      DestroyAndReopen(options);
      WriteBatch batch;
      if (damage == Damage::kEntity) {
        std::string garbage(1024, 'g');
        garbage[0] = '\x7f';  // unsupported wide column version
        ASSERT_OK(
            WriteBatchInternal::PutEntitySerialized(&batch, 0, "bad", garbage));
      } else {
        if (damage == Damage::kTruncatedAfterLarge) {
          ASSERT_OK(batch.Put("large", std::string(600, 'l')));
        }
        ASSERT_OK(batch.Put("bad", std::string(600, 'b')));
        std::string rep = batch.Data();
        rep.resize(rep.size() - 1);
        ASSERT_OK(WriteBatchInternal::SetContents(&batch, rep));
      }
      const Status write_s = db_->Write(WriteOptions(), &batch);
      const Status bg_s = dbfull()->TEST_GetBGError();
      PinnableWideColumns columns;
      const Status read_s = db_->GetEntity(
          ReadOptions(), db_->DefaultColumnFamily(), "bad", &columns);
      std::string value;
      const Status large_s = db_->Get(ReadOptions(), "large", &value);
      const std::vector<Status::Code> observed{write_s.code(), bg_s.code(),
                                               read_s.code(), large_s.code()};
      const SequenceNumber sequence = db_->GetLatestSequenceNumber();
      int batch_records = 0;
      for (const auto& [type, offset] : ReadRecordOffsets(ActiveBlogPath())) {
        batch_records += type == kBlogWriteBatchRecord ? 1 : 0;
      }
      if (!enabled) {
        expected = observed;
        expected_sequence = sequence;
        expected_batch_records = batch_records;
        if (damage == Damage::kEntity) {
          ASSERT_OK(write_s);
          ASSERT_EQ(read_s.code(), Status::Code::kCorruption);
        } else {
          ASSERT_EQ(bg_s.code(), Status::Code::kCorruption);
        }
      } else {
        ASSERT_EQ(observed, expected);
        ASSERT_EQ(sequence, expected_sequence);
        ASSERT_EQ(batch_records, expected_batch_records);
      }
    }
  }
}

// Separation is transparent: one random sequence of writes gives the same
// statuses, background error, sequence numbers, keys written, callbacks and
// contents (also after reopen) with and without blob_direct_write_v2.
TEST_F(DBBlobDirectWriteV2Test, SeparationIsTransparent) {
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  struct FailingCallback : public WriteCallback {
    Status Callback(DB*) override { return Status::Busy("callback"); }
    bool AllowWriteBatching() override { return true; }
  };
  struct CountingUserCallback : public UserWriteCallback {
    int calls = 0;
    void OnWriteEnqueued() override { ++calls; }
    void OnWalWriteFinish() override { ++calls; }
  };
  for (int run = 0; run < 4; ++run) {
    const bool inplace = rnd.OneIn(3);
    const size_t max_successive_merges = rnd.OneIn(2) ? 2 : 0;
    const bool protect = rnd.OneIn(2);
    const int num_ops = 40 + static_cast<int>(rnd.Uniform(40));
    const uint32_t ops_seed = rnd.Next();
    SCOPED_TRACE("run=" + std::to_string(run));
    std::vector<std::string> results[2];
    for (int enabled = 0; enabled < 2; ++enabled) {
      Options options = BdwV2Options();
      options.blob_direct_write_v2 = enabled;
      options.statistics = CreateDBStatistics();
      options.merge_operator = MergeOperators::CreateStringAppendOperator();
      options.max_successive_merges = max_successive_merges;
      options.allow_concurrent_memtable_write = !inplace;
      options.inplace_update_support = inplace;
      options.avoid_flush_during_shutdown = true;
      Options nb_options = options;
      nb_options.enable_blob_files = false;
      DestroyAndReopen(options);
      CreateColumnFamilies({"nb"}, nb_options);
      ReopenWithColumnFamilies({kDefaultColumnFamilyName, "nb"},
                               std::vector<Options>{options, nb_options});
      std::vector<std::string>& out = results[enabled];
      Random op_rnd(ops_seed);
      const size_t kSizes[] = {0, 10, 63, 64, 200, 1000};
      auto value = [&]() {
        return op_rnd.RandomString(static_cast<int>(kSizes[op_rnd.Uniform(6)]));
      };
      auto key = [&]() { return "k" + std::to_string(op_rnd.Uniform(10)); };
      CountingUserCallback user_cb;
      for (int i = 0; i < num_ops; ++i) {
        WriteOptions wo;
        wo.sync = op_rnd.OneIn(8);
        wo.low_pri = op_rnd.OneIn(8);
        wo.protection_bytes_per_key = protect && op_rnd.OneIn(2) ? 8 : 0;
        ColumnFamilyHandle* cf = handles_[op_rnd.Uniform(2)];
        Status s;
        switch (op_rnd.Uniform(10)) {
          case 0:
            s = db_->Put(wo, cf, key(), value());
            break;
          case 1:
            s = db_->PutEntity(wo, cf, key(),
                               WideColumns{{"a", value()}, {"b", value()}});
            break;
          case 2:
            s = db_->PutEntity(
                wo, key(),
                AttributeGroups{AttributeGroup(handles_[0], {{"c", value()}}),
                                AttributeGroup(handles_[1], {{"d", value()}})});
            break;
          case 3:
            s = db_->Merge(wo, cf, key(), value());
            break;
          case 4:
            s = db_->Delete(wo, cf, key());
            break;
          case 5:
          case 6: {
            WriteBatch batch(0, 0, wo.protection_bytes_per_key, 0);
            EXPECT_OK(batch.Put(cf, key(), value()));
            EXPECT_OK(batch.Put(handles_[0], key(), value()));
            EXPECT_OK(batch.Merge(cf, key(), value()));
            EXPECT_OK(batch.PutEntity(cf, key(), {{"e", value()}}));
            EXPECT_OK(batch.TimedPut(cf, key(), value(), 100));
            EXPECT_OK(batch.Delete(cf, key()));
            if (op_rnd.OneIn(3)) {
              FailingCallback callback;
              s = dbfull()->WriteWithCallback(wo, &batch, &callback);
            } else {
              s = db_->WriteWithCallback(wo, &batch, &user_cb);
            }
            break;
          }
          case 7: {
            const std::string v = value();
            s = db_->PutEntity(wo, cf, key(), WideColumns{{"x", v}, {"x", v}});
            break;
          }
          case 8: {
            WriteBatch batch;
            std::string garbage = value() + "garbage";
            garbage[0] = '\x7f';  // unsupported wide column version
            EXPECT_OK(WriteBatchInternal::PutEntitySerialized(
                &batch, cf->GetID(), "malformed", garbage));
            s = db_->Write(wo, &batch);
            break;
          }
          default: {
            // Without ignore_missing_column_families the memtable insert
            // fails, which stops writes.
            WriteBatch batch;
            EXPECT_OK(WriteBatchInternal::Put(&batch, 99, key(), value()));
            EXPECT_OK(batch.Put(handles_[0], key(), value()));
            wo.ignore_missing_column_families = true;
            s = db_->Write(wo, &batch);
            break;
          }
        }
        out.push_back(std::to_string(i) + ": " + s.ToString());
      }
      if (protect) {
        WriteBatch corrupted(0, 0, 8, 0);
        ASSERT_OK(corrupted.Put("corrupted", std::string(300, 'p')));
        const_cast<std::string&>(corrupted.Data()).back() = 'q';
        WriteOptions wo;
        wo.protection_bytes_per_key = 8;
        out.push_back("corrupted: " + db_->Write(wo, &corrupted).ToString());
      }
      out.push_back("bg: " + dbfull()->TEST_GetBGError().ToString());
      out.push_back("seq: " + std::to_string(db_->GetLatestSequenceNumber()));
      out.push_back("keys: " +
                    std::to_string(options.statistics->getTickerCount(
                        NUMBER_KEYS_WRITTEN)));
      out.push_back(
          "bytes: " +
          std::to_string(options.statistics->getTickerCount(BYTES_WRITTEN)) +
          " " + options.statistics->getHistogramString(BYTES_PER_WRITE));
      out.push_back("callbacks: " + std::to_string(user_cb.calls));
      for (int reopen = 0; reopen < 2; ++reopen) {
        if (reopen) {
          const Status reopen_s = TryReopenWithColumnFamilies(
              {kDefaultColumnFamilyName, "nb"},
              std::vector<Options>{options, nb_options});
          out.push_back("reopen: " + reopen_s.ToString());
          if (!reopen_s.ok()) {
            break;
          }
        }
        for (ColumnFamilyHandle* handle : handles_) {
          std::unique_ptr<Iterator> iter(
              db_->NewIterator(ReadOptions(), handle));
          for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
            std::string row = handle->GetName() + " " + iter->key().ToString();
            for (const WideColumn& column : iter->columns()) {
              row += " " + column.name().ToString() + "=" +
                     column.value().ToString();
            }
            out.push_back(row);
          }
          out.push_back(handle->GetName() +
                        " end: " + iter->status().ToString());
        }
      }
    }
    for (size_t i = 0; i < std::max(results[0].size(), results[1].size());
         ++i) {
      ASSERT_LT(i, results[0].size());
      ASSERT_LT(i, results[1].size());
      ASSERT_EQ(results[0][i], results[1][i]) << "row " << i;
    }
  }
}

// Regression tests: max_successive_merges reads a separated base value at
// insert, and a TimedPut value stays inline.
TEST_F(DBBlobDirectWriteV2Test, MaxSuccessiveMergesOverSeparatedBase) {
  for (bool enabled : {false, true}) {
    SCOPED_TRACE("enabled=" + std::to_string(enabled));
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = enabled;
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    options.max_successive_merges = 2;
    DestroyAndReopen(options);
    const std::string base(1024, 'a');
    ASSERT_OK(Put("k", base));
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(db_->Merge(WriteOptions(), "k", "x"));
    }
    ASSERT_EQ(Get("k"), base + ",x,x,x");
  }
}

TEST_F(DBBlobDirectWriteV2Test, TimedPutStaysInline) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  WriteBatch batch;
  ASSERT_OK(batch.TimedPut(db_->DefaultColumnFamily(), "k",
                           std::string(1024, 't'), /*write_unix_time=*/100));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  AssertInline(db_->DefaultColumnFamily(), "k");
  ASSERT_EQ(Get("k"), std::string(1024, 't'));
}

// The Put() fast path charges low-priority write throttling for the value it
// defers, like the regular path does for a batch holding the value.
TEST_F(DBBlobDirectWriteV2Test, LowPriWriteChargesDeferredValue) {
  Options options = BdwV2Options();
  Reopen(options);

  std::atomic<int> rate_limiter_requests{0};
  SyncPoint::GetInstance()->SetCallBack(
      "GenericRateLimiter::Request:1",
      [&](void*) { rate_limiter_requests.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<WriteControllerToken> compaction_pressure =
      dbfull()->TEST_write_controler().GetCompactionPressureToken();
  WriteOptions low_pri;
  low_pri.low_pri = true;
  // More than one refill period of the low-priority rate limiter.
  const std::string large(256 << 10, 'x');
  ASSERT_OK(db_->Put(low_pri, "k", large));
  compaction_pressure.reset();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(rate_limiter_requests.load(), 1);
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "k");
}

// The PutEntity() fast path validates every target column family before
// deferring its ops, as appending them to a batch would.
TEST_F(DBBlobDirectWriteV2Test, PutEntityValidatesColumnFamilies) {
  Options options = BdwV2Options();
  Reopen(options);
  Options no_writes_options = options;
  no_writes_options.disallow_memtable_writes = true;
  CreateColumnFamilies({"no_writes"}, no_writes_options);

  const WideColumns columns{{kDefaultWideColumnName, std::string(100, 'v')}};
  ASSERT_EQ(db_->PutEntity(WriteOptions(), "key",
                           {AttributeGroup(db_->DefaultColumnFamily(), columns),
                            AttributeGroup(handles_[0], columns)})
                .code(),
            Status::Code::kInvalidArgument);
  PinnableWideColumns result;
  ASSERT_TRUE(
      db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "key", &result)
          .IsNotFound());
}

TEST_F(DBBlobDirectWriteV2Test, ReadableAfterOptionTurnedOff) {
  Options options = BdwV2Options();
  Reopen(options);
  const std::string large(700, 'z');
  ASSERT_OK(Put("k", large));
  Close();

  // Invariant I6: replayed blog WALs stay readable with the option off.
  options.blob_direct_write_v2 = false;
  Reopen(options);
  ASSERT_EQ(Get("k"), large);
  VerifyContents(db_->DefaultColumnFamily(), {{"k", large}});
}

// Replaying blog-format WALs without blob records registers nothing, also
// WALs written with blob_direct_write_v2 on.
TEST_F(DBBlobDirectWriteV2Test, ReplayWithoutBlobRecordsRegistersNothing) {
  for (bool written_with_option : {false, true}) {
    SCOPED_TRACE("written_with_option=" + std::to_string(written_with_option));
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = written_with_option;
    DestroyAndReopen(options);
    ASSERT_OK(Put("small", "s"));
    Close();
    options.blob_direct_write_v2 = false;
    Reopen(options);
    ASSERT_EQ(Get("small"), "s");
    ASSERT_FALSE(
        dbfull()->TEST_blog_file_registry().HasEverRegisteredBlogFile());
  }
}

TEST_F(DBBlobDirectWriteV2Test, SharedBlogReaderSurvivesColumnFamilyDrop) {
  Options options = BdwV2Options();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  ColumnFamilyHandle* cf_a = nullptr;
  ColumnFamilyHandle* cf_b = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(options, "a", &cf_a));
  ASSERT_OK(db_->CreateColumnFamily(options, "b", &cf_b));

  const std::string val_a(256, 'a');
  const std::string val_b(256, 'b');
  ASSERT_OK(db_->Put(WriteOptions(), cf_a, "ka", val_a));
  ASSERT_OK(db_->Put(WriteOptions(), cf_b, "kb", val_b));

  // Reading through "a" caches the shared blog WAL reader in the table cache.
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), cf_a, "ka", &value));
  ASSERT_EQ(value, val_a);

  // Dropping and destroying "a" frees its ColumnFamilyData and histograms.
  ASSERT_OK(db_->DropColumnFamily(cf_a));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(cf_a));

  // Reading through "b" reuses the cached reader without touching "a"'s state.
  ASSERT_OK(db_->Get(ReadOptions(), cf_b, "kb", &value));
  ASSERT_EQ(value, val_b);

  ASSERT_OK(db_->DestroyColumnFamilyHandle(cf_b));
}

namespace {

constexpr char kBdwV1ChildDbEnv[] = "ROCKSDB_TEST_BDW_V1_CHILD_DB";
constexpr int kBdwV1Keys = 60;

Options BdwV1Options(Env* env) {
  Options options;
  options.env = env;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.allow_concurrent_memtable_write = false;
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.blob_direct_write_partitions = 1;
  options.min_blob_size = 32;
  return options;
}

std::string BdwV1Key(int i) { return "key" + std::to_string(i); }

std::string BdwV1Value(int i) {
  return std::string(1000, static_cast<char>('a' + i % 26)) + std::to_string(i);
}

// Writes values (or entities with one blob column) with blob direct write
// (v1), none flushed, then kills the process.
void WriteBdwV1AndKill(bool entities) {
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* const dir = getenv(kBdwV1ChildDbEnv);
  if (dir == nullptr) {
    ROCKSDB_GTEST_BYPASS("Only runs in a child process");
    return;
  }
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(BdwV1Options(Env::Default()), dir, &db));
  WriteOptions write_options;
  write_options.sync = true;
  for (int i = 0; i < kBdwV1Keys; ++i) {
    if (entities) {
      ASSERT_OK(db->PutEntity(write_options, db->DefaultColumnFamily(),
                              BdwV1Key(i), {{"column", BdwV1Value(i)}}));
    } else {
      ASSERT_OK(db->Put(write_options, BdwV1Key(i), BdwV1Value(i)));
    }
  }
  test::KillThisProcess();
}

}  // namespace

TEST(DBBlobDirectWriteV2Child, WriteBdwV1ValuesAndKill) {
  WriteBdwV1AndKill(/*entities=*/false);
}

TEST(DBBlobDirectWriteV2Child, WriteBdwV1EntitiesAndKill) {
  WriteBdwV1AndKill(/*entities=*/true);
}

// A DB that crashed with blob direct write (v1) data only in its WAL and in
// blob files the MANIFEST does not list cannot be opened with
// blob_direct_write_v2, also read-only or as a secondary. Nothing is deleted,
// and the DB reopens with blob direct write.
TEST_F(DBBlobDirectWriteV2Test, OpenRefusesUnregisteredBlobDirectWriteData) {
  if (mem_env_ || encrypted_env_) {
    ROCKSDB_GTEST_SKIP("Child process uses Env::Default()");
    return;
  }
  auto data_files = [this]() {
    std::map<std::string, uint64_t> files;
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type;
      if (ParseFileName(child, &number, &type) &&
          (type == kBlobFile || type == kWalFile || type == kTableFile)) {
        EXPECT_OK(env_->GetFileSize(dbname_ + "/" + child, &files[child]));
      }
    }
    return files;
  };
  for (const bool entities : {false, true}) {
    SCOPED_TRACE("entities=" + std::to_string(entities));
    const Options v1_options = BdwV1Options(env_);
    Destroy(v1_options);
    const Status s = test::RunKilledTestsInChildProcess(
        entities ? "DBBlobDirectWriteV2Child.WriteBdwV1EntitiesAndKill"
                 : "DBBlobDirectWriteV2Child.WriteBdwV1ValuesAndKill",
        std::string(kBdwV1ChildDbEnv) + "=" + dbname_);
    if (s.IsNotSupported()) {
      ROCKSDB_GTEST_BYPASS("Needs child processes");
      return;
    }
    ASSERT_OK(s);
    const std::map<std::string, uint64_t> files = data_files();
    ASSERT_FALSE(files.empty());

    Options v2_options = BdwV2Options();
    v2_options.create_if_missing = false;
    Status open_s = TryReopen(v2_options);
    ASSERT_EQ(open_s.code(), Status::Code::kNotSupported) << open_s.ToString();
    ASSERT_NE(open_s.ToString().find("close cleanly"), std::string::npos);
    open_s = ReadOnlyReopen(v2_options);
    ASSERT_EQ(open_s.code(), Status::Code::kNotSupported) << open_s.ToString();
    std::unique_ptr<DB> secondary;
    open_s = DB::OpenAsSecondary(v2_options, dbname_, dbname_ + "_secondary",
                                 &secondary);
    ASSERT_EQ(open_s.code(), Status::Code::kNotSupported) << open_s.ToString();
    ASSERT_EQ(data_files(), files);

    Options reopen_options = v1_options;
    // A recovery flush would move the entities into SSTs, where their blob
    // columns resolve only through the Version.
    reopen_options.avoid_flush_during_recovery = entities;
    Reopen(reopen_options);
    for (int i = 0; i < kBdwV1Keys; ++i) {
      PinnableWideColumns columns;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                               BdwV1Key(i), &columns));
      ASSERT_TRUE(columns.columns() ==
                  WideColumns({{entities ? "column" : kDefaultWideColumnName,
                                BdwV1Value(i)}}))
          << BdwV1Key(i);
    }
    // The reads leave the unregistered file's reader cached, which the close
    // check of ASAN builds would report as an obsolete file; it skips the
    // check while file deletions are disabled.
    ASSERT_OK(db_->DisableFileDeletions());
    Close();
  }
}

// After a clean close with blob direct write (v1), the DB opens with
// blob_direct_write_v2 and reads every value.
TEST_F(DBBlobDirectWriteV2Test, OpensAfterCleanBlobDirectWriteClose) {
  DestroyAndReopen(BdwV1Options(env_));
  for (int i = 0; i < kBdwV1Keys; ++i) {
    ASSERT_OK(Put(BdwV1Key(i), BdwV1Value(i)));
  }
  Close();
  Reopen(BdwV2Options());
  for (int i = 0; i < kBdwV1Keys; ++i) {
    ASSERT_TRUE(Get(BdwV1Key(i)) == BdwV1Value(i)) << BdwV1Key(i);
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
