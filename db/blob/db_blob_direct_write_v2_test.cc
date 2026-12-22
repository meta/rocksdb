//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Blob direct write v2: large values separated into the active blog WAL
// (write path, reads of unflushed data, replay), and flushes recording the
// blog WALs as blob files (promotion, file lifetime). The tests of the
// write path keep data in memtables, with a large write buffer and
// avoid_flush_during_recovery; DBBlobDirectWriteV2PromotionTest flushes.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cache/cache_helpers.h"
#include "db/blob/blob_contents.h"
#include "db/blob/blob_file_cache.h"
#include "db/blob/blob_file_reader.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/blog/blog_format.h"
#include "db/blog/blog_reader.h"
#include "db/blog_wal_reader.h"
#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/wide/wide_column_serialization.h"
#include "db/write_batch_internal.h"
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
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/object_registry.h"
#include "rocksdb/utilities/options_util.h"
#include "rocksdb/utilities/replayer.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "rocksdb/wal_filter.h"
#include "rocksdb/wal_iterator.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/compression.h"
#include "util/defer.h"
#include "util/random.h"
#include "util/xxhash.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// The current path of blog WAL file `number` in `dir`: NNNNNN.blob once it was
// renamed from NNNNNN.log, when its WAL role ended.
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

  // Waits for the purges that background jobs started, which rename former
  // WALs to blob files.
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

  // Overwrites with zeros the first blob preamble of the blog file at `path`
  // and its blob records, up to the WriteBatch record after them.
  void ZeroFirstPreamble(const std::string& path) {
    uint64_t preamble_offset = 0;
    uint64_t batch_offset = 0;
    for (const auto& [type, offset] : ReadRecordOffsets(path)) {
      if (type == kBlogPreambleStartRecord && preamble_offset == 0) {
        preamble_offset = offset;
      } else if (type == kBlogWriteBatchRecord && preamble_offset != 0 &&
                 batch_offset == 0) {
        batch_offset = offset;
      }
    }
    ASSERT_GT(preamble_offset, 0u);
    ASSERT_GT(batch_offset, preamble_offset);
    std::string contents;
    ASSERT_OK(ReadFileToString(env_, path, &contents));
    contents.replace(preamble_offset, batch_offset - preamble_offset,
                     batch_offset - preamble_offset, '\0');
    ASSERT_OK(WriteStringToFile(env_, contents, path, /*should_sync=*/true));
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
  bool ReaderCached(uint64_t number) { return ReaderCached(dbfull(), number); }

  static bool ReaderCached(DBImpl* db, uint64_t number) {
    Cache* const cache = db->TEST_table_cache();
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

    // The ingestion flushes this memtable together with its own.
    const uint64_t first_blog = dbfull()->TEST_LogfileNumber();
    std::map<std::string, std::string> expected;
    expected["a_before"] = large + "a";
    ASSERT_OK(Put("a_before", expected["a_before"]));
    if (enable_blob_files) {
      AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "a_before");
    }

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
    if (enable_blob_files) {
      // The flush promotes the blog WAL, and writes the ingested large value to
      // a new blob file as usual.
      ColumnFamilyMetaData meta;
      db_->GetColumnFamilyMetaData(&meta);
      ASSERT_EQ(meta.blob_files.size(), 2U);
      ASSERT_EQ(meta.blob_files[0].blob_file_number, first_blog);
      ASSERT_EQ(meta.blob_files[0].blob_file_name,
                BlogPath(env_, dbname_, first_blog).substr(dbname_.size()));
    }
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

// At reopen, a replayed blog WAL is registered when its first entry is
// inserted, so that recovery flushes can read it. Recovery truncates the last
// replayed blog WAL later (trimming preallocated space, never a record), while
// no reader of it exists yet; reads then go through a fresh reader.
TEST_F(DBBlobDirectWriteV2Test, RecoveryRegistersBlogBeforeTruncatingIt) {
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
      "DBImpl::RecoverLogFiles:RegisterBlog", [&](void* arg) {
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
      "register " + std::to_string(blog_number), "size"};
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

constexpr std::array<WALRecoveryMode, 4> kWalRecoveryModes = {
    WALRecoveryMode::kTolerateCorruptedTailRecords,
    WALRecoveryMode::kAbsoluteConsistency,
    WALRecoveryMode::kPointInTimeRecovery,
    WALRecoveryMode::kSkipAnyCorruptedRecords};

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

// Damage to a batch's blob records in the middle of a blog WAL, by recovery
// mode. Blob records are handled like any other record: kAbsoluteConsistency
// and kTolerateCorruptedTailRecords fail the open and kPointInTimeRecovery
// stops at the damage. kSkipAnyCorruptedRecords skips the damaged records and
// replays the batch entry by entry: an entry whose blob is lost is dropped,
// the others are replayed. With streaming WAL compression, damage confined
// to a blob record's payload, whose authenticated prefix shows it is outside
// the stream, leaves the stream intact; other skipped damage (here, the
// preamble's escape sequences) may have hidden streamed bytes, so the
// streamed batches after it and the rest of the file are dropped instead.
TEST_P(DBBlobDirectWriteV2RecoveryTest, DamagedBlobsDropOnlyTheirEntries) {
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
          ASSERT_TRUE(get_s.IsNotFound()) << get_s.ToString();
          ASSERT_TRUE(statuses[i].IsNotFound()) << statuses[i].ToString();
        } else {
          ASSERT_OK(get_s);
          ASSERT_EQ(value, expected);
          ASSERT_OK(statuses[i]);
          ASSERT_EQ(values[i], expected);
        }
      }
      // An iterator skips the dropped entries.
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->Seek("middle_a");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), a_damaged
                                 ? (b_damaged ? "middle_small" : "middle_b")
                                 : "middle_a");
      ASSERT_OK(iter->status());
    }
  }
}

// Under kSkipAnyCorruptedRecords a blob record whose payload fails its
// checksum is skipped without breaking the WAL's WriteBatch stream: its
// authenticated prefix shows that it is outside the stream. The streamed
// batches before, with and after the damaged blob are replayed; only the
// entry referencing the damaged blob is dropped.
TEST_F(DBBlobDirectWriteV2Test, BlobPayloadDamagePreservesStreamingBatches) {
  if (!ZSTD_Streaming_Supported()) {
    ROCKSDB_GTEST_SKIP("Requires ZSTD streaming support");
    return;
  }
  for (bool damage : {false, true}) {
    SCOPED_TRACE("damage=" + std::to_string(damage));
    Options options = BdwV2Options();
    options.wal_compression = kZSTD;
    options.blog_wal_streaming_compression = true;
    options.blob_compression_type = kNoCompression;
    options.avoid_flush_during_shutdown = true;
    DestroyAndReopen(options);
    const std::string damaged_value(600, 'a');
    ASSERT_OK(Put("first", "f"));
    WriteBatch batch;
    ASSERT_OK(batch.Put("damaged", damaged_value));
    ASSERT_OK(batch.Put("healthy_in_batch", "s"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Put("healthy_later", "t"));
    BlobIndex index;
    ASSERT_TRUE(
        GetStoredBlobIndex(db_->DefaultColumnFamily(), "damaged", &index));
    ASSERT_EQ(index.size(), damaged_value.size());
    const std::string path = ActiveBlogPath();
    Close();
    if (damage) {
      DamageFile(path, index.offset() + 10, 1);
    }

    options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
    ASSERT_OK(TryReopen(options));
    ASSERT_EQ(Get("first"), "f");
    ASSERT_EQ(Get("healthy_in_batch"), "s");
    ASSERT_EQ(Get("healthy_later"), "t");
    ASSERT_EQ(Get("damaged"), damage ? "NOT_FOUND" : damaged_value);
  }
}

// Under kSkipAnyCorruptedRecords an entry whose blob is lost is dropped and
// the rest of the WAL is replayed. Replay retains only the offsets of blob
// records, in every recovery mode.
TEST_P(DBBlobDirectWriteV2RecoveryTest, DamagedBlobAffectsOnlyItsEntry) {
  const WALRecoveryMode mode = GetParam();
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  WriteBatch batch;
  ASSERT_OK(batch.Put("a_damaged", std::string(600, 'a')));
  ASSERT_OK(batch.Put("b_healthy", std::string(600, 'b')));
  ASSERT_OK(batch.Put("c_inline", "c"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(Put("later", "later"));
  ASSERT_OK(Put("later_blob", std::string(600, 'l')));
  BlobIndex blob_a;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "a_damaged", &blob_a));
  const std::string path = ActiveBlogPath();
  Close();
  DamageFile(path, blob_a.offset() + 10, 1);

  options.wal_recovery_mode = mode;
  std::set<WalBlobRetention> retentions;
  SyncPoint::GetInstance()->SetCallBack(
      "BlogWalReader::SetRetainPreambleBlobs", [&](void* arg) {
        retentions.insert(*static_cast<WalBlobRetention*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status::Code code = TryReopen(options).code();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(retentions, std::set<WalBlobRetention>{WalBlobRetention::kOffsets});
  if (mode == WALRecoveryMode::kSkipAnyCorruptedRecords) {
    ASSERT_EQ(code, Status::Code::kOk);
    ASSERT_EQ(Get("a_damaged"), "NOT_FOUND");
    ASSERT_EQ(Get("b_healthy"), std::string(600, 'b'));
    ASSERT_EQ(Get("c_inline"), "c");
    ASSERT_EQ(Get("later"), "later");
    ASSERT_EQ(Get("later_blob"), std::string(600, 'l'));
  }
  Close();
}

// A batch whose preamble and blob records were zeroed (a zero run longer than
// kBlogMaxPaddingSize, 4 bytes, is reported as corruption by BlogReader rather
// than skipped as padding) holds references that nothing resolves.
// The batch is classified whole before any entry is inserted:
// kAbsoluteConsistency and kTolerateCorruptedTailRecords fail the open and
// kPointInTimeRecovery stops before the batch, keeping none of it, while
// kSkipAnyCorruptedRecords salvages it per entry, dropping only the entry
// whose blob is lost. Either way the recovery flush, if any, persists only
// what replay kept.
TEST_P(DBBlobDirectWriteV2RecoveryTest, ZeroedPreambleBatchIsReplayedWhole) {
  const WALRecoveryMode mode = GetParam();
  for (bool avoid_flush_during_recovery : {false, true}) {
    SCOPED_TRACE("avoid_flush_during_recovery=" +
                 std::to_string(avoid_flush_during_recovery));
    Options options = BdwV2Options();
    options.avoid_flush_during_shutdown = true;
    options.avoid_flush_during_recovery = avoid_flush_during_recovery;
    DestroyAndReopen(options);
    ASSERT_OK(Put("initial", "i"));
    WriteBatch batch;
    ASSERT_OK(batch.Put("batch_inline_before", "before"));
    ASSERT_OK(batch.Put("batch_blob", std::string(1000, 'v')));
    ASSERT_OK(batch.Put("batch_inline_after", "after"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Put("later", "l"));
    const std::string path = ActiveBlogPath();
    Close();
    ASSERT_NO_FATAL_FAILURE(ZeroFirstPreamble(path));

    options.wal_recovery_mode = mode;
    const Status s = TryReopen(options);
    if (mode == WALRecoveryMode::kAbsoluteConsistency ||
        mode == WALRecoveryMode::kTolerateCorruptedTailRecords) {
      ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
      continue;
    }
    ASSERT_OK(s);
    ASSERT_EQ(Get("initial"), "i");
    if (mode == WALRecoveryMode::kPointInTimeRecovery) {
      for (const char* key : {"batch_inline_before", "batch_blob",
                              "batch_inline_after", "later"}) {
        ASSERT_EQ(Get(key), "NOT_FOUND") << key;
      }
    } else {
      ASSERT_EQ(Get("batch_inline_before"), "before");
      ASSERT_EQ(Get("batch_blob"), "NOT_FOUND");
      ASSERT_EQ(Get("batch_inline_after"), "after");
      ASSERT_EQ(Get("later"), "l");
    }
    Close();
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

// paranoid_checks=false is not supported with blob_direct_write_v2: it keeps
// what a batch inserts up to an error, while a batch referencing blob records
// of its WAL must be validated whole first. DB::Open with both returns
// NotSupported. With the option off, replaying a batch that references blob
// records of its own WAL with paranoid_checks=false returns NotSupported at
// that batch, in every recovery mode and also for a read-only open, until
// those WALs are flushed. WALs written with the option that hold only inline
// values replay as usual.
TEST_P(DBBlobDirectWriteV2RecoveryTest, ParanoidChecksDisabledNotSupported) {
  const WALRecoveryMode mode = GetParam();
  Options options = BdwV2Options();
  options.avoid_flush_during_shutdown = true;
  options.paranoid_checks = false;
  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  Status s = TryReopen(options);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_NE(s.ToString().find("paranoid_checks"), std::string::npos);

  options.paranoid_checks = true;
  Reopen(options);
  ASSERT_OK(Put("inline", "i"));
  Close();
  Options off = options;
  off.blob_direct_write_v2 = false;
  off.paranoid_checks = false;
  off.wal_recovery_mode = mode;
  Reopen(off);
  ASSERT_EQ(Get("inline"), "i");
  Close();

  Reopen(options);
  ASSERT_OK(Put("large", std::string(1000, 'v')));
  const std::string path = ActiveBlogPath();
  Close();
  s = TryReopen(off);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_NE(s.ToString().find(path.substr(path.rfind('/') + 1)),
            std::string::npos)
      << s.ToString();
  s = ReadOnlyReopen(off);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  off.paranoid_checks = true;
  Reopen(off);
  ASSERT_EQ(Get("large"), std::string(1000, 'v'));
}

// Feature off, for comparison: a replayed batch that cannot be
// decoded fails the open in every recovery mode, whatever paranoid_checks.
TEST_P(DBBlobDirectWriteV2RecoveryTest, FeatureOffUndecodableBatch) {
  const WALRecoveryMode mode = GetParam();
  for (bool paranoid_checks : {false, true}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = CurrentOptions();
    options.create_if_missing = true;
    options.avoid_flush_during_shutdown = true;
    options.avoid_flush_during_recovery = true;
    DestroyAndReopen(options);
    WriteBatch batch;
    ASSERT_OK(batch.Put("batch_before", "before"));
    ASSERT_OK(batch.Put("batch_mid", "m"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Put("later", "l"));
    Close();

    options.wal_recovery_mode = mode;
    options.paranoid_checks = paranoid_checks;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
        [&](void* arg) {
          WriteBatch* replayed = static_cast<WriteBatch*>(arg);
          if (WriteBatchInternal::Count(replayed) != 2) {
            return;
          }
          std::string contents = replayed->Data();
          // The tag of the second entry, after the header and the first.
          const size_t tag = WriteBatchInternal::kHeader + 1 + 1 +
                             strlen("batch_before") + 1 + strlen("before");
          contents[tag] = 0x7f;
          ASSERT_OK(WriteBatchInternal::SetContents(replayed, contents));
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status s = TryReopen(options);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
  }
}

// A read-only open keeps no part of a batch whose references nothing
// resolves: under kPointInTimeRecovery it stops before the batch.
TEST_F(DBBlobDirectWriteV2Test, ReadOnlyReplayZeroedBatchWhole) {
  const std::vector<std::string> keys = {"batch_inline_before", "batch_blob",
                                         "batch_inline_after"};
  const auto write_batch = [&]() {
    WriteBatch batch;
    ASSERT_OK(batch.Put(keys[0], "before"));
    ASSERT_OK(batch.Put(keys[1], std::string(1000, 'v')));
    ASSERT_OK(batch.Put(keys[2], "after"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
  };
  const auto expect_none = [&](DB* db) {
    for (const std::string& key : keys) {
      std::string value;
      const Status read = db->Get(ReadOptions(), key, &value);
      ASSERT_EQ(read.code(), Status::Code::kNotFound) << key;
    }
  };
  Options options = BdwV2Options();
  options.avoid_flush_during_shutdown = true;
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  DestroyAndReopen(options);
  ASSERT_OK(Put("initial", "i"));
  write_batch();
  const std::string path = ActiveBlogPath();
  Close();
  ASSERT_NO_FATAL_FAILURE(ZeroFirstPreamble(path));
  std::unique_ptr<DB> read_only;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only));
  std::string value;
  ASSERT_OK(read_only->Get(ReadOptions(), "initial", &value));
  ASSERT_EQ(value, "i");
  expect_none(read_only.get());
}

// Rewrites a BlobIndex offset/size in a replayed batch via sync point so
// BlogReader delivers the batch intact and replay reaches
// ClassifyReplayedBlobReferences() end-to-end across every WAL recovery mode
// and read-only open.
TEST_F(DBBlobDirectWriteV2Test, UnresolvedBlobReferenceClassifiedEndToEnd) {
  auto prepare_db = [&](Options* options, BlobIndex* orig_blob) {
    *options = BdwV2Options();
    options->avoid_flush_during_shutdown = true;
    options->avoid_flush_during_recovery = true;
    DestroyAndReopen(*options);
    ASSERT_OK(Put("initial", "i"));
    WriteBatch batch;
    ASSERT_OK(batch.Put("batch_inline_before", "before"));
    ASSERT_OK(batch.Put("batch_blob", std::string(1000, 'v')));
    ASSERT_OK(batch.Put("batch_inline_after", "after"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    ASSERT_OK(Put("later", "l"));
    ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "batch_blob",
                                   orig_blob));
    Close();
  };

  auto run_with_rewritten_blob_index =
      [&](const BlobIndex& orig_blob, const std::function<void()>& open_fn) {
        bool rewritten_this_record = false;
        uint64_t rewritten_checksum = 0;
        int rewrites = 0;
        int classify_calls = 0;
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
            [&](void* arg) {
              rewritten_this_record = false;
              WriteBatch* replayed = static_cast<WriteBatch*>(arg);
              if (WriteBatchInternal::Count(replayed) != 3) {
                return;
              }
              WriteBatch modified;
              WriteBatchInternal::SetSequence(
                  &modified, WriteBatchInternal::Sequence(replayed));
              ASSERT_OK(modified.Put("batch_inline_before", "before"));
              std::string bad_index;
              BlobIndex::EncodeBlob(
                  &bad_index, orig_blob.file_number(), orig_blob.offset() + 1,
                  orig_blob.size() + 1, orig_blob.compression());
              ASSERT_OK(WriteBatchInternal::PutBlobIndex(
                  &modified, /*column_family_id=*/0, "batch_blob", bad_index));
              ASSERT_OK(modified.Put("batch_inline_after", "after"));
              ASSERT_OK(
                  WriteBatchInternal::SetContents(replayed, modified.Data()));
              rewritten_checksum =
                  XXH3_64bits(replayed->Data().data(), replayed->Data().size());
              rewritten_this_record = true;
              ++rewrites;
            });
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:checksum",
            [&](void* arg) {
              if (rewritten_this_record) {
                *static_cast<uint64_t*>(arg) = rewritten_checksum;
              }
            });
        SyncPoint::GetInstance()->SetCallBack(
            "MemTableInserter::ClassifyReplayedBlobReferences",
            [&](void*) { ++classify_calls; });
        SyncPoint::GetInstance()->EnableProcessing();
        open_fn();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        ASSERT_EQ(rewrites, 1);
        ASSERT_GE(classify_calls, 2);
      };

  for (WALRecoveryMode mode : kWalRecoveryModes) {
    SCOPED_TRACE("mode=" + std::to_string(static_cast<int>(mode)));
    Options options;
    BlobIndex orig_blob;
    ASSERT_NO_FATAL_FAILURE(prepare_db(&options, &orig_blob));
    options.wal_recovery_mode = mode;

    Status open_status;
    ASSERT_NO_FATAL_FAILURE(run_with_rewritten_blob_index(
        orig_blob, [&]() { open_status = TryReopen(options); }));

    if (mode == WALRecoveryMode::kAbsoluteConsistency ||
        mode == WALRecoveryMode::kTolerateCorruptedTailRecords) {
      ASSERT_EQ(open_status.code(), Status::Code::kCorruption)
          << open_status.ToString();
      continue;
    }
    ASSERT_OK(open_status);
    ASSERT_EQ(Get("initial"), "i");
    if (mode == WALRecoveryMode::kPointInTimeRecovery) {
      for (const char* key : {"batch_inline_before", "batch_blob",
                              "batch_inline_after", "later"}) {
        ASSERT_EQ(Get(key), "NOT_FOUND") << key;
      }
    } else {
      ASSERT_EQ(mode, WALRecoveryMode::kSkipAnyCorruptedRecords);
      ASSERT_EQ(Get("batch_inline_before"), "before");
      ASSERT_EQ(Get("batch_blob"), "NOT_FOUND");
      ASSERT_EQ(Get("batch_inline_after"), "after");
      ASSERT_EQ(Get("later"), "l");
    }
    Close();
  }

  // Read-only open (kPointInTimeRecovery): keeps earlier batches and none of
  // the unresolved batch or later batches.
  {
    Options options;
    BlobIndex orig_blob;
    ASSERT_NO_FATAL_FAILURE(prepare_db(&options, &orig_blob));
    options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;

    std::unique_ptr<DB> read_only;
    Status open_status;
    ASSERT_NO_FATAL_FAILURE(run_with_rewritten_blob_index(orig_blob, [&]() {
      open_status = DB::OpenForReadOnly(options, dbname_, &read_only);
    }));
    ASSERT_OK(open_status);
    std::string value;
    ASSERT_OK(read_only->Get(ReadOptions(), "initial", &value));
    ASSERT_EQ(value, "i");
    for (const char* key :
         {"batch_inline_before", "batch_blob", "batch_inline_after", "later"}) {
      const Status read = read_only->Get(ReadOptions(), key, &value);
      ASSERT_EQ(read.code(), Status::Code::kNotFound) << key;
    }
  }
}

// A dropped entry keeps its sequence number: every other entry keeps its
// own, and the next sequence number is unchanged.
TEST_F(DBBlobDirectWriteV2Test, SkipAnyDropKeepsSequenceNumbers) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  ASSERT_OK(Put("first", std::string(300, 'f')));
  WriteBatch batch;
  ASSERT_OK(batch.Put("a", "small"));
  ASSERT_OK(batch.Put("b_damaged", std::string(600, 'b')));
  ASSERT_OK(batch.Put("c", std::string(600, 'c')));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(Put("last", "l"));
  BlobIndex blob_b;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "b_damaged", &blob_b));
  std::vector<KeyVersion> before;
  ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(), 100, &before));
  const SequenceNumber latest = db_->GetLatestSequenceNumber();
  const std::string path = ActiveBlogPath();
  Close();
  DamageFile(path, blob_b.offset() + 10, 1);
  options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
  Reopen(options);
  ASSERT_EQ(db_->GetLatestSequenceNumber(), latest);
  std::vector<KeyVersion> after;
  ASSERT_OK(GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(), 100, &after));
  std::map<std::string, SequenceNumber> expected;
  for (const KeyVersion& version : before) {
    if (version.user_key != "b_damaged") {
      expected[version.user_key] = version.sequence;
    }
  }
  std::map<std::string, SequenceNumber> actual;
  for (const KeyVersion& version : after) {
    actual[version.user_key] = version.sequence;
  }
  ASSERT_EQ(actual, expected);
  ASSERT_OK(Put("next", "n"));
  ASSERT_EQ(db_->GetLatestSequenceNumber(), latest + 1);
}

// Random batches with lost blobs under kSkipAnyCorruptedRecords: every
// healthy entry keeps its value and sequence number, and the latest sequence
// number ends the last batch.
TEST_F(DBBlobDirectWriteV2Test, SkipAnyRandomDamageKeepsSequenceNumbers) {
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  struct Entry {
    std::string key;
    std::string value;
    bool damaged = false;
  };
  for (int round = 0; round < 8; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    std::vector<std::vector<Entry>> batches(1 + rnd.Uniform(5));
    int next_key = 0;
    for (std::vector<Entry>& batch : batches) {
      batch.resize(1 + rnd.Uniform(5));
      for (Entry& e : batch) {
        e.key = "k" + std::to_string(round) + "_" + std::to_string(next_key++);
        const bool large = rnd.OneIn(2);
        e.value = rnd.RandomString(large ? 100 + rnd.Uniform(600)
                                         : 1 + rnd.Uniform(20));
        e.damaged = large && rnd.OneIn(3);
      }
    }
    Options options = BdwV2Options();
    DestroyAndReopen(options);
    std::vector<SequenceNumber> starts;
    for (const std::vector<Entry>& batch : batches) {
      WriteBatch wb;
      for (const Entry& e : batch) {
        ASSERT_OK(wb.Put(e.key, e.value));
      }
      ASSERT_OK(db_->Write(WriteOptions(), &wb));
      starts.push_back(db_->GetLatestSequenceNumber() + 1 - batch.size());
    }
    std::vector<uint64_t> damage_offsets;
    for (const std::vector<Entry>& batch : batches) {
      for (const Entry& e : batch) {
        BlobIndex blob_index;
        if (e.damaged) {
          ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), e.key,
                                         &blob_index));
          damage_offsets.push_back(blob_index.offset() + 10);
        }
      }
    }
    const SequenceNumber latest = db_->GetLatestSequenceNumber();
    const std::string path = ActiveBlogPath();
    Close();
    for (uint64_t offset : damage_offsets) {
      DamageFile(path, offset, 1);
    }

    options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
    Reopen(options);
    std::vector<KeyVersion> recovered;
    ASSERT_OK(
        GetAllKeyVersions(db_.get(), OptSlice(), OptSlice(), 1000, &recovered));
    std::map<std::string, std::pair<SequenceNumber, std::string>> actual;
    for (const KeyVersion& v : recovered) {
      actual[v.user_key] = {v.sequence, Get(v.user_key)};
    }
    std::map<std::string, std::pair<SequenceNumber, std::string>> expected;
    for (size_t b = 0; b < batches.size(); ++b) {
      for (size_t i = 0; i < batches[b].size(); ++i) {
        const Entry& e = batches[b][i];
        if (!e.damaged) {
          expected[e.key] = {starts[b] + i, e.value};
        }
      }
    }
    ASSERT_EQ(actual, expected);
    ASSERT_EQ(db_->GetLatestSequenceNumber(), latest);
    Close();
  }
}

// A WalFilter that changes nothing and counts the records it sees. It reads
// each batch as an ordinary filter does, with a handler that takes PutCF()
// only, and reports a batch it cannot read as corrupted: a BlobIndex entry
// fails its iteration (WriteBatch::Handler::PutBlobIndexCF()).
class CountingWalFilter : public WalFilter {
 public:
  WalProcessingOption LogRecordFound(unsigned long long /*log_number*/,
                                     const std::string& /*log_file_name*/,
                                     const WriteBatch& batch,
                                     WriteBatch* /*new_batch*/,
                                     bool* /*batch_changed*/) override {
    struct PutHandler : public WriteBatch::Handler {
      Status PutCF(uint32_t, const Slice&, const Slice&) override {
        return Status::OK();
      }
    } handler;
    ++records;
    if (!batch.Iterate(&handler).ok()) {
      ++unreadable_records;
      return WalProcessingOption::kCorruptedRecord;
    }
    return WalProcessingOption::kContinueProcessing;
  }
  const char* Name() const override { return "CountingWalFilter"; }
  int records = 0;
  int unreadable_records = 0;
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

// A WAL written with blob_direct_write_v2 whose batches reference none of its
// blob records (inline values only) replays with a WalFilter.
TEST_F(DBBlobDirectWriteV2Test, WalFilterAcceptsWalWithoutBlobReferences) {
  for (bool filtered : {false, true}) {
    SCOPED_TRACE("filtered=" + std::to_string(filtered));
    Options options = BdwV2Options();
    DestroyAndReopen(options);
    ASSERT_OK(Put("small", "ok"));
    AssertInline(db_->DefaultColumnFamily(), "small");
    Close();
    options.blob_direct_write_v2 = false;
    CountingWalFilter filter;
    options.wal_filter = filtered ? &filter : nullptr;
    ASSERT_OK(TryReopen(options));
    EXPECT_EQ(Get("small"), "ok");
    EXPECT_EQ(filter.records, filtered ? 1 : 0);
    Close();
  }
}

// With a WalFilter, the first replayed batch that references blob records of
// its WAL fails DB::Open with NotSupported in every recovery mode, before the
// filter sees it. Without the filter the DB opens with every key intact.
TEST_P(DBBlobDirectWriteV2RecoveryTest, WalFilterRejectsWalWithBlobReferences) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  ASSERT_OK(Put("before", "b"));
  const std::string large(600, 'x');
  ASSERT_OK(Put("large", large));
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "large");
  ASSERT_OK(Put("after", "a"));
  const std::string path = ActiveBlogPath();
  Close();
  options.blob_direct_write_v2 = false;
  options.wal_recovery_mode = GetParam();
  CountingWalFilter filter;
  options.wal_filter = &filter;
  const Status s = TryReopen(options);
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  ASSERT_NE(s.ToString().find("wal_filter"), std::string::npos);
  ASSERT_NE(s.ToString().find("blob_direct_write_v2"), std::string::npos);
  ASSERT_NE(s.ToString().find(path.substr(path.rfind('/') + 1)),
            std::string::npos);
  ASSERT_EQ(filter.records, 1);
  options.wal_filter = nullptr;
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("before"), "b");
  ASSERT_EQ(Get("large"), large);
  ASSERT_EQ(Get("after"), "a");
}

// A WalFilter rejection in the middle of replay persists nothing: the
// recovery flushes before it leave the MANIFEST unchanged, and the next open
// without the filter recovers every key and keeps no table it did not record.
TEST_F(DBBlobDirectWriteV2Test, WalFilterRejectionPersistsNothing) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 1000; ++i) {
    const std::string key = "inline" + std::to_string(i);
    expected[key] = std::string(kMinBlobSize - 1, 'i');
    ASSERT_OK(Put(key, expected[key]));
  }
  expected["large"] = std::string(600, 'x');
  ASSERT_OK(Put("large", expected["large"]));
  expected["after"] = "a";
  ASSERT_OK(Put("after", "a"));
  Close();
  auto manifest = [&]() {
    std::string current;
    EXPECT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current));
    uint64_t size = 0;
    EXPECT_OK(env_->GetFileSize(
        dbname_ + "/" + current.substr(0, current.size() - 1), &size));
    return current + std::to_string(size);
  };
  auto table_files = [&]() {
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    std::set<std::string> tables;
    for (const std::string& child : children) {
      if (Slice(child).ends_with(".sst")) {
        tables.insert(child);
      }
    }
    return tables;
  };
  const std::string manifest_before = manifest();
  ASSERT_TRUE(table_files().empty());

  options.blob_direct_write_v2 = false;
  options.avoid_flush_during_recovery = false;
  options.write_buffer_size = 64 << 10;
  CountingWalFilter filter;
  options.wal_filter = &filter;
  ASSERT_EQ(TryReopen(options).code(), Status::Code::kNotSupported);
  ASSERT_EQ(filter.records, 1000);
  // Recovery flushed before the rejection.
  ASSERT_FALSE(table_files().empty());
  ASSERT_EQ(manifest(), manifest_before);

  options.wal_filter = nullptr;
  ASSERT_OK(TryReopen(options));
  for (const auto& [key, value] : expected) {
    ASSERT_EQ(Get(key), value) << key;
  }
  dbfull()->TEST_DeleteObsoleteFiles();
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  std::set<std::string> live_tables;
  for (const LiveFileMetaData& file : live) {
    if (file.file_type == kTableFile) {
      live_tables.insert(file.relative_filename);
    }
  }
  ASSERT_EQ(table_files(), live_tables);
}

// Blog-format WALs without blob_direct_write_v2 work with a WalFilter
// exactly as legacy WALs do: the filter sees every batch, large values
// included (they stay inline), and its ignored, changed and stopped records
// replay alike.
TEST_F(DBBlobDirectWriteV2Test, WalFilterWithBlogWalsMatchesLegacy) {
  class EditingFilter : public WalFilter {
   public:
    WalProcessingOption LogRecordFound(unsigned long long /*log_number*/,
                                       const std::string& /*log_file_name*/,
                                       const WriteBatch& batch,
                                       WriteBatch* new_batch,
                                       bool* batch_changed) override {
      seen.push_back(batch.Data().substr(WriteBatchInternal::kHeader));
      switch (seen.size()) {
        case 2:
          return WalProcessingOption::kIgnoreCurrentRecord;
        case 3:
          EXPECT_OK(new_batch->Put("changed", "c"));
          *batch_changed = true;
          return WalProcessingOption::kContinueProcessing;
        case 4:
          return WalProcessingOption::kStopReplay;
        default:
          return WalProcessingOption::kContinueProcessing;
      }
    }
    const char* Name() const override { return "EditingFilter"; }
    std::vector<std::string> seen;
  };
  const std::vector<std::string> keys{"a", "b", "c", "d", "e", "changed"};
  std::vector<std::string> results[2];
  for (bool blog : {false, true}) {
    SCOPED_TRACE("blog=" + std::to_string(blog));
    Options options = BdwV2Options();
    options.blob_direct_write_v2 = false;
    options.use_blog_format_for_wals = blog;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", std::string(600, 'a')));
    ASSERT_OK(Put("b", "b"));
    ASSERT_OK(Put("c", std::string(600, 'c')));
    ASSERT_OK(Put("d", "d"));
    ASSERT_OK(Put("e", "e"));
    Close();
    EditingFilter filter;
    options.wal_filter = &filter;
    ASSERT_OK(TryReopen(options));
    results[blog] = filter.seen;
    for (const std::string& key : keys) {
      results[blog].push_back(key + "=" + Get(key));
    }
    Close();
  }
  ASSERT_EQ(results[1], results[0]);
  ASSERT_EQ(results[0].size(), 4 + keys.size());
  const std::vector<std::string> values(results[0].begin() + 4,
                                        results[0].end());
  ASSERT_EQ(values,
            (std::vector<std::string>{
                "a=" + std::string(600, 'a'), "b=NOT_FOUND", "c=NOT_FOUND",
                "d=NOT_FOUND", "e=NOT_FOUND", "changed=c"}));
}

// A replayed WAL registered for a reference that then is not inserted (here
// its memtable insert fails and point-in-time recovery stops there) is
// released when recovery ends with no data, and deleted like any obsolete
// WAL.
TEST_F(DBBlobDirectWriteV2Test, RegisteredWalWithoutDataReleased) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  ASSERT_OK(Put("large", std::string(600, 'x')));
  const uint64_t number = dbfull()->TEST_LogfileNumber();
  Close();
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  bool corrupted = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::Add:Encoded", [&](void* arg) {
        if (!corrupted) {
          corrupted = true;
          Slice encoded = *static_cast<Slice*>(arg);
          const_cast<char*>(encoded.data())[1] ^= 1;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(corrupted);
  ASSERT_EQ(Get("large"), "NOT_FOUND");
  dbfull()->TEST_DeleteObsoleteFiles();
  WaitForPurges();
  ASSERT_FALSE(dbfull()->TEST_blog_file_registry().IsBlogFile(number));
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, number)).IsNotFound());
}

// A WAL whose first preamble and its blob records were zeroed (read as
// padding, which no recovery mode stops at): GetUpdatesSince() fails with
// Corruption at the batch that references them instead of delivering its
// BlobIndex entries, as recovery fails in kAbsoluteConsistency.
TEST_F(DBBlobDirectWriteV2Test, HistoryRejectsZeroedPreamble) {
  Options options = BdwV2Options();
  options.wal_recovery_mode = WALRecoveryMode::kAbsoluteConsistency;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", std::string(600, 'b')));
  ZeroFirstPreamble(ActiveBlogPath());
  std::unique_ptr<WalIterator> iter;
  const Status history_status = db_->GetUpdatesSince(1, &iter);
  ASSERT_EQ(history_status.code(), Status::Code::kCorruption)
      << history_status.ToString();
  iter.reset();
  Close();
  ASSERT_EQ(TryReopen(options).code(), Status::Code::kCorruption);
}

// A WAL iterator (GetUpdatesSince()) that reads a write group's blob records,
// reaches the end of the WAL before the group's WriteBatch, and reads the
// batch at a later Next() resolves the batch's references with the records
// read before.
TEST_F(DBBlobDirectWriteV2Test, HistoryResolvesBatchAfterEndOfInput) {
  // Calls `hook` before each append to a WAL.
  class AppendHookFS : public FileSystemWrapper {
   public:
    explicit AppendHookFS(const std::shared_ptr<FileSystem>& base)
        : FileSystemWrapper(base) {}
    const char* Name() const override { return "AppendHookFS"; }
    IOStatus NewWritableFile(const std::string& fname,
                             const FileOptions& file_opts,
                             std::unique_ptr<FSWritableFile>* result,
                             IODebugContext* dbg) override {
      IOStatus s = target()->NewWritableFile(fname, file_opts, result, dbg);
      if (s.ok() && Slice(fname).ends_with(".log")) {
        result->reset(new HookedFile(std::move(*result), this));
      }
      return s;
    }
    std::function<void()> hook;

   private:
    class HookedFile : public FSWritableFileOwnerWrapper {
     public:
      HookedFile(std::unique_ptr<FSWritableFile>&& file, AppendHookFS* fs)
          : FSWritableFileOwnerWrapper(std::move(file)), fs_(fs) {}
      IOStatus Append(const Slice& data, const IOOptions& options,
                      IODebugContext* dbg) override {
        fs_->CallHook();
        return target()->Append(data, options, dbg);
      }
      IOStatus Append(const Slice& data, const IOOptions& options,
                      const DataVerificationInfo& verification_info,
                      IODebugContext* dbg) override {
        fs_->CallHook();
        return target()->Append(data, options, verification_info, dbg);
      }

     private:
      AppendHookFS* const fs_;
    };
    void CallHook() {
      if (hook) {
        hook();
      }
    }
  };
  const std::shared_ptr<AppendHookFS> fs =
      std::make_shared<AppendHookFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Options options = BdwV2Options();
  options.env = fs_env.get();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  // The batch below, larger than the buffer, is appended after the buffered
  // preamble and its blob record went to the file.
  options.writable_file_max_buffer_size = 4096;
  Defer close_db([this]() { Close(); });
  DestroyAndReopen(options);
  ASSERT_OK(Put("small", "s"));
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(db_->GetLatestSequenceNumber(), &iter));
  ASSERT_TRUE(iter->Valid());
  // Reads to the end of the WAL before each append of the write below, so
  // that one read ends after the blob record and before the batch.
  std::vector<Status> reads;
  fs->hook = [&]() {
    iter->Next();
    EXPECT_FALSE(iter->Valid());
    reads.push_back(iter->status());
  };
  const std::string value(1000, 'v');
  const std::string operand(64 << 10, 'm');
  WriteBatch batch;
  ASSERT_OK(batch.Put("large", value));
  ASSERT_OK(batch.Merge("merged", operand));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  fs->hook = nullptr;
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "large");
  ASSERT_GE(reads.size(), 2);
  for (const Status& s : reads) {
    ASSERT_OK(s);
  }
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  WriteBatch expected;
  ASSERT_OK(expected.Put("large", value));
  ASSERT_OK(expected.Merge("merged", operand));
  ASSERT_EQ(iter->GetBatch().writeBatchPtr->Data().substr(
                WriteBatchInternal::kHeader),
            expected.Data().substr(WriteBatchInternal::kHeader));
}

// An entity with a lost blob column is dropped whole.
TEST_F(DBBlobDirectWriteV2Test, SkipAnyDropsDamagedEntityWhole) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  const std::string large1(600, '1');
  const std::string large2(700, '2');
  WriteBatch batch;
  ASSERT_OK(batch.PutEntity(db_->DefaultColumnFamily(), "entity",
                            {{"a", large1}, {"b", large2}, {"c", "small"}}));
  ASSERT_OK(batch.Put("peer", large1));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  const std::vector<std::pair<BlogRecordType, uint64_t>> records =
      ReadRecordOffsets(ActiveBlogPath());
  uint64_t second_blob = 0;
  int blobs = 0;
  for (const auto& [type, offset] : records) {
    if (type == kBlogBlobRecord && ++blobs == 2) {
      second_blob = offset;
    }
  }
  ASSERT_GT(second_blob, 0u);
  const std::string path = ActiveBlogPath();
  Close();
  DamageFile(path, second_blob + 20, 1);
  options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
  Reopen(options);
  PinnableWideColumns columns;
  ASSERT_TRUE(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             "entity", &columns)
                  .IsNotFound());
  ASSERT_EQ(Get("peer"), large1);
}

// Blob garbage collection after such a recovery meets no reference to a lost
// blob.
TEST_F(DBBlobDirectWriteV2Test, GcAfterSkipAnyRecoveryReadsNoDanglingIndex) {
  Options options = BdwV2Options();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  ASSERT_OK(Put("damaged", std::string(600, 'd')));
  ASSERT_OK(Put("healthy", std::string(600, 'h')));
  BlobIndex blob;
  ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "damaged", &blob));
  const std::string path = ActiveBlogPath();
  Close();
  DamageFile(path, blob.offset() + 10, 1);
  options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
  Reopen(options);
  ASSERT_OK(Flush());
  ASSERT_OK(Put("other", "o"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(Get("damaged"), "NOT_FOUND");
  ASSERT_EQ(Get("healthy"), std::string(600, 'h'));
}

// A replayed WAL is registered at its first resolved reference, even when the
// blob records before it were all lost; one whose only references were
// dropped is not registered.
TEST_F(DBBlobDirectWriteV2Test,
       SkipAnyDamagedLeadingPreambleRegistersFromContents) {
  // Damage to the whole first preamble, or to its blob record only (the
  // preamble start is still read).
  for (bool whole_preamble : {true, false}) {
    for (bool later_batch : {true, false}) {
      SCOPED_TRACE("whole_preamble=" + std::to_string(whole_preamble) +
                   " later_batch=" + std::to_string(later_batch));
      Options options = BdwV2Options();
      DestroyAndReopen(options);
      ASSERT_OK(Put("first", std::string(600, 'f')));
      if (later_batch) {
        ASSERT_OK(Put("second", std::string(600, 's')));
      }
      const uint64_t number = dbfull()->TEST_LogfileNumber();
      const std::string path = ActiveBlogPath();
      uint64_t preamble = 0;
      uint64_t blob = 0;
      uint64_t first_batch = 0;
      for (const auto& [type, offset] : ReadRecordOffsets(path)) {
        if (type == kBlogPreambleStartRecord && preamble == 0) {
          preamble = offset;
        }
        if (type == kBlogBlobRecord && blob == 0) {
          blob = offset;
        }
        if (type == kBlogWriteBatchRecord && first_batch == 0) {
          first_batch = offset;
        }
      }
      ASSERT_GT(first_batch, blob);
      ASSERT_GT(blob, preamble);
      Close();
      const uint64_t damage_from = whole_preamble ? preamble : blob;
      DamageFile(path, damage_from,
                 lossless_cast<size_t>(first_batch - damage_from));
      options.wal_recovery_mode = WALRecoveryMode::kSkipAnyCorruptedRecords;
      Reopen(options);
      ASSERT_EQ(Get("first"), "NOT_FOUND");
      ASSERT_EQ(BlogRegistered(number), later_batch);
      if (later_batch) {
        ASSERT_EQ(Get("second"), std::string(600, 's'));
      }
    }
  }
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

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteV2RecoveryTest,
                        DBBlobDirectWriteV2RecoveryTest,
                        ::testing::ValuesIn(kWalRecoveryModes));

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

// A write group that fails after starting its blob preamble ends it, and its
// blob records stay unreferenced: the DB closes and reopens, and later groups
// write the records due before their batch (a timestamp size record, a
// sequence gap filler) and separate values.
TEST_F(DBBlobDirectWriteV2Test, FailedSeparationDoesNotBlockLaterGroups) {
  Options options = BdwV2Options();
  options.recycle_log_file_num = 1;
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  const std::string value(600, 'v');
  ASSERT_OK(Put("seed", "s"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->SetCallBack(
      "BlogBlobSeparator::WriteBlob:AfterAddBlobRecord", [&](void* arg) {
        *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Put("failed", value).code(), Status::Code::kIOError);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Reopen(options);

  // A column family with user-defined timestamps needs a timestamp size
  // record before its first batch in the WAL.
  Options ts_options = options;
  ts_options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  ColumnFamilyHandle* ts_cf = nullptr;
  ASSERT_OK(
      db_->CreateColumnFamily(ColumnFamilyOptions(ts_options), "ts", &ts_cf));
  std::string ts;
  PutFixed64(&ts, 1);
  ASSERT_OK(db_->Put(WriteOptions(), ts_cf, "ts_key", ts, value));
  ASSERT_OK(Put("separated", value));
  BlobIndex blob_index;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "separated", &blob_index));
  // A sequence gap in a new WAL needs a filler.
  ASSERT_OK(Flush());
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "unlogged", "u"));
  ASSERT_OK(Put("after_gap", value));
  const std::vector<BlogRecordType> expected{
      kBlogUserDefinedTimestampSizeRecord, kBlogWriteBatchRecord,
      kBlogPreambleStartRecord, kBlogBlobRecord, kBlogWriteBatchRecord};
  ASSERT_EQ(ReadRecordTypes(ActiveBlogPath(), /*header=*/nullptr), expected);
  ASSERT_OK(db_->DestroyColumnFamilyHandle(ts_cf));

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "ts"},
                           std::vector<Options>{options, ts_options});
  std::string result;
  ASSERT_TRUE(db_->Get(ReadOptions(), "failed", &result).IsNotFound());
  ASSERT_EQ(Get("separated"), value);
  ASSERT_EQ(Get("after_gap"), value);
  Slice read_ts(ts);
  ReadOptions read_options;
  read_options.timestamp = &read_ts;
  ASSERT_OK(db_->Get(read_options, handles_[1], "ts_key", &result));
  ASSERT_EQ(result, value);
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

// inplace_update_support without a callback does not depend on the value at
// insert, so values still separate and in-place updates of the BlobIndex read
// back correctly from the memtable, after flush and after reopen.
TEST_F(DBBlobDirectWriteV2Test, InplaceUpdateWithoutCallbackSeparates) {
  Options options = BdwV2Options();
  options.allow_concurrent_memtable_write = false;
  options.inplace_update_support = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", std::string(1024, 'a')));
  ASSERT_OK(Put("k", std::string(1024, 'b')));
  BlobIndex blob_index;
  ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "k", &blob_index));
  ASSERT_EQ(Get("k"), std::string(1024, 'b'));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("k"), std::string(1024, 'b'));
  Reopen(options);
  ASSERT_EQ(Get("k"), std::string(1024, 'b'));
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

// A flush records the blog WALs its memtables reference as blob files of the
// column family (promotion), with no copy; the files then live as long as
// anything references them.
class DBBlobDirectWriteV2PromotionTest : public DBBlobDirectWriteV2Test {
 protected:
  Options PromotionOptions() {
    Options options = BdwV2Options();
    options.avoid_flush_during_recovery = false;
    return options;
  }

  // The blob files that the current Version of `column_family` records, by
  // number.
  std::map<uint64_t, BlobMetaData> BlobFiles(
      ColumnFamilyHandle* column_family) {
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(column_family, &meta);
    std::map<uint64_t, BlobMetaData> files;
    for (const BlobMetaData& blob : meta.blob_files) {
      files[blob.blob_file_number] = blob;
    }
    return files;
  }

  bool BlogExists(uint64_t number) {
    return env_->FileExists(BlogPath(env_, dbname_, number)).ok();
  }

  // Rewrites every file of `column_family`, so blob GC (with an age cutoff
  // of 1.0) relocates every live blob, even from a single file, and waits
  // until the files this makes obsolete are purged.
  void CompactWithGarbageCollection(ColumnFamilyHandle* column_family) {
    CompactRangeOptions compact_range_options;
    compact_range_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(compact_range_options, column_family, nullptr,
                                nullptr));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
  }

  uint32_t BlogReferences(uint64_t number) {
    return dbfull()
        ->TEST_blog_file_registry()
        .BlogFileRegistry::TEST_GetReferences(number);
  }

  // The writes of the history tests: "1" into a WAL archived with BDWv2 off;
  // then, reopened with `bdwv2` and archival off and with file deletions
  // disabled, `big` into a WAL whose WAL role a flush ends (with BDWv2 it
  // records it as a blob file), still named NNNNNN.log, and "3" into the live
  // WAL. Sets `*archived` and `*wal` to the first two WALs' numbers.
  void WriteAcrossArchivedAndFlushedWal(bool bdwv2, const std::string& big,
                                        uint64_t* archived, uint64_t* wal) {
    Options options = PromotionOptions();
    options.blob_direct_write_v2 = false;
    options.WAL_ttl_seconds = 1000;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "1"));
    *archived = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    WaitForPurges();
    ASSERT_OK(env_->FileExists(ArchivedLogFileName(dbname_, *archived)));

    options.blob_direct_write_v2 = bdwv2;
    options.WAL_ttl_seconds = 0;
    Reopen(options);
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(Put("b", big));
    *wal = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    ASSERT_OK(Put("c", "3"));
    WaitForPurges();
    ASSERT_OK(env_->FileExists(LogFileName(dbname_, *wal)));
  }

  // Destroys the DB and reopens it with `options`, its new WAL declaring
  // `manager_name` for its blob records, as only a WAL written without the
  // refusal of other managers does.
  void DestroyAndReopenDeclaringBlobManager(const Options& options,
                                            const std::string& manager_name) {
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::CreateWAL:BlobCompressionCompatibilityName",
        [&](void* arg) { *static_cast<std::string*>(arg) = manager_name; });
    SyncPoint::GetInstance()->EnableProcessing();
    DestroyAndReopen(options);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // Checks that GetUpdatesSince(1) returns batches 1, 2, ... (each once, in
  // order) with Put values `values`.
  void VerifyWalHistory(const std::vector<std::string>& values) {
    struct Handler : public WriteBatch::Handler {
      std::vector<std::string> values;
      Status PutCF(uint32_t, const Slice&, const Slice& value) override {
        values.push_back(value.ToString());
        return Status::OK();
      }
    } handler;
    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(db_->GetUpdatesSince(1, &iter));
    SequenceNumber expected_sequence = 1;
    for (; iter->Valid(); iter->Next()) {
      BatchResult batch = iter->GetBatch();
      ASSERT_EQ(batch.sequence, expected_sequence++);
      ASSERT_OK(batch.writeBatchPtr->Iterate(&handler));
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(handler.values, values);
  }

  // The numbers of the ".blob" files in the DB directory, other than WALs
  // renamed to blob files.
  std::vector<uint64_t> BlobFileNumbersOnDisk() {
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    std::vector<uint64_t> numbers;
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type;
      if (ParseFileName(child, &number, &type) && type == kBlobFile &&
          !BlogRegistered(number)) {
        numbers.push_back(number);
      }
    }
    return numbers;
  }
};

// Fails the renames of WALs to blob files while `fail` is set.
class BlogRenameFailingFS : public FileSystemWrapper {
 public:
  explicit BlogRenameFailingFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  static const char* kClassName() { return "BlogRenameFailingFS"; }
  const char* Name() const override { return kClassName(); }
  IOStatus RenameFile(const std::string& src, const std::string& dst,
                      const IOOptions& options, IODebugContext* dbg) override {
    if (fail.load() && Slice(dst).ends_with(".blob")) {
      return IOStatus::IOError("injected rename failure");
    }
    return target()->RenameFile(src, dst, options, dbg);
  }
  std::atomic<bool> fail{false};
};

TEST_F(DBBlobDirectWriteV2PromotionTest, FlushPromotesBlog) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);

  std::map<std::string, std::string> expected;
  Random rnd(17);
  for (int i = 0; i < 5; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = rnd.RandomString(200 + 100 * i);
    ASSERT_OK(Put(key, expected[key]));
  }
  expected["small"] = "s";
  ASSERT_OK(Put("small", expected["small"]));
  // Dropped by the flush: garbage of the promoted file from the start.
  expected["k0"] = rnd.RandomString(300);
  ASSERT_OK(Put("k0", expected["k0"]));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  // Read before the flush: the reader of the WAL is cached.
  ASSERT_EQ(Get("k1"), expected["k1"]);
  ASSERT_TRUE(ReaderCached(blog_number));
  ASSERT_OK(Flush());
  WaitForPurges();
  // No longer a WAL: renamed to a blob file in place, its reader evicted.
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_FALSE(ReaderCached(blog_number));
  VerifyContents(db_->DefaultColumnFamily(), expected);

  std::map<uint64_t, BlobMetaData> files =
      BlobFiles(db_->DefaultColumnFamily());
  ASSERT_EQ(files.size(), 1);
  const BlobMetaData& promoted = files[blog_number];
  ASSERT_EQ(promoted.blob_file_number, blog_number);
  ASSERT_EQ(promoted.blob_file_path, dbname_);
  ASSERT_EQ(promoted.blob_file_name, BlobFileName("", blog_number));
  ASSERT_EQ(promoted.total_blob_count, 6);
  ASSERT_EQ(promoted.garbage_blob_count, 1);
  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(BlobFileName(dbname_, blog_number), &file_size));
  ASSERT_LE(promoted.blob_file_size, file_size);
  // No copy: the flush wrote no blob file.
  ASSERT_TRUE(BlobFileNumbersOnDisk().empty());
  // Its Version's reference only: the WAL is obsolete, and the flushed
  // memtable is freed.
  ASSERT_EQ(BlogReferences(blog_number), 1);

  // After a reopen the file is no longer replayed; the MANIFEST says where it
  // is and how to decode it.
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).size(), 1);
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_EQ(BlogReferences(blog_number), 1);
}

// With file deletions disabled (as while a backup or checkpoint copies
// files), a WAL whose WAL role ended keeps its name: the rename to a blob
// file waits until deletions are enabled again.
TEST_F(DBBlobDirectWriteV2PromotionTest, RenameWaitsForFileDeletions) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
}

// Records whether each random-access open of a WAL or blob file got a direct
// I/O file, and runs the hook set by SetOnClose() when such a file is closed.
class WalReaderRecordingFS : public FileSystemWrapper {
 public:
  explicit WalReaderRecordingFS(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}
  static const char* kClassName() { return "WalReaderRecordingFS"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    IOStatus s = target()->NewRandomAccessFile(fname, file_opts, result, dbg);
    uint64_t number = 0;
    FileType type = kTempFile;
    if (s.ok() &&
        ParseFileName(fname.substr(fname.rfind('/') + 1), &number, &type) &&
        (type == kWalFile || type == kBlobFile)) {
      MutexLock l(&mutex_);
      opens_[number].push_back((*result)->use_direct_io());
      result->reset(new ClosingFile(std::move(*result), this, number));
    }
    return s;
  }

  // Whether each random-access open of file `number` since the last call got
  // a direct I/O file.
  std::vector<bool> TakeOpens(uint64_t number) {
    MutexLock l(&mutex_);
    std::vector<bool> opens = std::move(opens_[number]);
    opens_.erase(number);
    return opens;
  }

  // Runs `on_close` in the thread that closes a file of number `number`.
  void SetOnClose(uint64_t number, std::function<void()> on_close) {
    MutexLock l(&mutex_);
    on_close_number_ = number;
    on_close_ = std::move(on_close);
  }

 private:
  class ClosingFile : public FSRandomAccessFileOwnerWrapper {
   public:
    ClosingFile(std::unique_ptr<FSRandomAccessFile>&& file,
                WalReaderRecordingFS* fs, uint64_t number)
        : FSRandomAccessFileOwnerWrapper(std::move(file)),
          fs_(fs),
          number_(number) {}
    ~ClosingFile() override { fs_->OnClose(number_); }

   private:
    WalReaderRecordingFS* const fs_;
    const uint64_t number_;
  };

  void OnClose(uint64_t number) {
    std::function<void()> on_close;
    {
      MutexLock l(&mutex_);
      if (number == on_close_number_) {
        on_close = on_close_;
      }
    }
    if (on_close) {
      on_close();
    }
  }

  port::Mutex mutex_;
  std::map<uint64_t, std::vector<bool>> opens_;
  uint64_t on_close_number_ = 0;
  std::function<void()> on_close_;
};

// With use_direct_reads, a blog WAL is read buffered while it is still the
// active WAL, and with direct I/O once its body is final: after the WAL
// switch (before the rename), after the rename, and after a reopen.
TEST_F(DBBlobDirectWriteV2PromotionTest, DirectReadsOnceBodyIsFinal) {
  if (!IsDirectIOSupported()) {
    ROCKSDB_GTEST_BYPASS("This test requires direct IO support");
    return;
  }
  auto fs = std::make_shared<WalReaderRecordingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  // Closes the DB before `env` goes away, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = env.get();
  options.use_direct_reads = true;
  DestroyAndReopen(options);

  const std::string v1(500, 'a');
  const std::string v2(700, 'b');
  ASSERT_OK(Put("k1", v1));
  ASSERT_OK(Put("k2", v2));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  auto verify_reads = [&]() {
    ASSERT_EQ(Get("k1"), v1);
    ASSERT_EQ(MultiGet({"k1", "k2"}), (std::vector<std::string>{v1, v2}));
  };
  verify_reads();
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{false});

  // Deletions disabled: the file keeps its WAL name, so only the WAL switch
  // replaces the cached buffered reader.
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  verify_reads();
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{true});

  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  verify_reads();
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{true});

  Reopen(options);
  verify_reads();
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{true});
}

// The WAL switch closes the buffered reader it replaces only after it
// releases the DB mutex.
TEST_F(DBBlobDirectWriteV2PromotionTest, ReplacedWalReaderClosedOutsideMutex) {
  if (!IsDirectIOSupported()) {
    ROCKSDB_GTEST_BYPASS("This test requires direct IO support");
    return;
  }
  auto fs = std::make_shared<WalReaderRecordingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  // Closes the DB before `env` goes away, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = env.get();
  options.use_direct_reads = true;
  DestroyAndReopen(options);

  const std::string value(500, 'a');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_EQ(Get("k"), value);
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{false});

  // No flush is scheduled, so no background job holds the DB mutex while the
  // hook probes it.
  InstrumentedMutex* db_mutex = dbfull()->mutex();
  int closes = 0;
  int closes_under_db_mutex = 0;
  fs->SetOnClose(blog_number, [&]() {
    ++closes;
    if (db_mutex->TryLock()) {
      db_mutex->Unlock();
    } else {
      ++closes_under_db_mutex;
    }
  });
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  fs->SetOnClose(blog_number, nullptr);
  ASSERT_EQ(closes, 1);
  ASSERT_EQ(closes_under_db_mutex, 0);

  ASSERT_EQ(Get("k"), value);
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{true});
}

// Waits on `cv` (with its mutex held) until `pred()` holds or a generous
// 5-minute deadline expires. Uses port::CondVar::TimedWait
// (pthread_cond_timedwait) rather than std::condition_variable::wait_for
// (pthread_cond_clockwait), which GCC 11 libtsan does not intercept.
static bool WaitWithTestTimeout(Env* env, port::CondVar* cv,
                                const std::function<bool()>& pred) {
  const uint64_t deadline = env->NowMicros() + uint64_t{300} * 1000 * 1000;
  while (!pred() && !cv->TimedWait(deadline)) {
  }
  return pred();
}

// Two column families read the active WAL through one table cache entry. A
// reader that one of them inserts while the WAL switch holds the DB mutex
// replaces the reader the other one cached; the switch closes neither under
// the mutex.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       ConcurrentlyReplacedWalReaderClosedOutsideMutex) {
  if (!IsDirectIOSupported()) {
    ROCKSDB_GTEST_BYPASS("This test requires direct IO support");
    return;
  }
  // After Arm(path), holds the next successful open of `path`, before its
  // reader is cached, until Release().
  class PausingFS : public WalReaderRecordingFS {
   public:
    PausingFS(Env* env, const std::shared_ptr<FileSystem>& target)
        : WalReaderRecordingFS(target), env_(env), cv_(&mutex_) {}

    IOStatus NewRandomAccessFile(const std::string& fname,
                                 const FileOptions& file_opts,
                                 std::unique_ptr<FSRandomAccessFile>* result,
                                 IODebugContext* dbg) override {
      IOStatus s = WalReaderRecordingFS::NewRandomAccessFile(fname, file_opts,
                                                             result, dbg);
      MutexLock l(&mutex_);
      if (s.ok() && armed_ && fname == path_) {
        armed_ = false;
        paused_ = true;
        cv_.SignalAll();
        EXPECT_TRUE(
            WaitWithTestTimeout(env_, &cv_, [this]() { return released_; }));
      }
      return s;
    }

    void Arm(const std::string& path) {
      MutexLock l(&mutex_);
      path_ = path;
      armed_ = true;
    }
    bool WaitUntilPaused() {
      MutexLock l(&mutex_);
      return WaitWithTestTimeout(env_, &cv_, [this]() { return paused_; });
    }
    void Release() {
      MutexLock l(&mutex_);
      released_ = true;
      cv_.SignalAll();
    }

   private:
    Env* env_;
    port::Mutex mutex_;
    port::CondVar cv_;
    std::string path_;
    bool armed_ = false;
    bool paused_ = false;
    bool released_ = false;
  };
  auto fs = std::make_shared<PausingFS>(env_, env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  // Closes the DB before `env` goes away, also when an assertion fails.
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = env.get();
  options.use_direct_reads = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);

  const std::string value(700, 'v');
  ASSERT_OK(Put(0, "a", value));
  ASSERT_OK(Put(1, "b", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  // Column family 1 misses in the table cache and opens its reader, which
  // is held before it is cached.
  fs->Arm(LogFileName(dbname_, blog_number));
  Status other_status;
  std::string other_value;
  port::Mutex other_mutex;
  port::CondVar other_cv(&other_mutex);
  bool other_read_done = false;
  std::thread other([&]() {
    other_status = db_->Get(ReadOptions(), handles_[1], "b", &other_value);
    MutexLock l(&other_mutex);
    other_read_done = true;
    other_cv.SignalAll();
  });
  Defer join_other([&]() {
    fs->Release();
    if (other.joinable()) {
      other.join();
    }
  });
  ASSERT_TRUE(fs->WaitUntilPaused());
  // Column family 0 opens and caches its own reader.
  ASSERT_EQ(Get(0, "a"), value);
  ASSERT_EQ(fs->TakeOpens(blog_number), (std::vector<bool>{false, false}));

  // While the switch holds the DB mutex, column family 1 caches its reader,
  // replacing the one column family 0 cached, and finishes its read.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:WalReaderEvictionDeferred", [&](void*) {
        fs->Release();
        MutexLock l(&other_mutex);
        EXPECT_TRUE(WaitWithTestTimeout(env_, &other_cv,
                                        [&]() { return other_read_done; }));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  // The other thread holds no DB mutex when it drops the reader it
  // replaced, so only closes in this thread are checked.
  const std::thread::id switch_thread = std::this_thread::get_id();
  InstrumentedMutex* db_mutex = dbfull()->mutex();
  std::atomic<int> closes{0};
  int closes_under_db_mutex = 0;
  fs->SetOnClose(blog_number, [&]() {
    ++closes;
    if (std::this_thread::get_id() != switch_thread) {
      return;
    }
    if (db_mutex->TryLock()) {
      db_mutex->Unlock();
    } else {
      ++closes_under_db_mutex;
    }
  });
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  fs->SetOnClose(blog_number, nullptr);
  other.join();
  ASSERT_OK(other_status);
  ASSERT_EQ(other_value, value);
  ASSERT_EQ(closes.load(), 2);
  ASSERT_EQ(closes_under_db_mutex, 0);

  ASSERT_EQ(Get(0, "a"), value);
  ASSERT_EQ(Get(1, "b"), value);
  ASSERT_EQ(fs->TakeOpens(blog_number), std::vector<bool>{true});
}

// Refuses direct reads under `dir`. Elsewhere it opens files buffered, so
// tests using it do not need direct I/O support.
class NoDirectReadsInDirFS : public FileSystemWrapper {
 public:
  NoDirectReadsInDirFS(const std::shared_ptr<FileSystem>& target,
                       const std::string& dir)
      : FileSystemWrapper(target), prefix_(dir + "/") {}
  const char* Name() const override { return "NoDirectReadsInDirFS"; }
  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    if (!file_opts.use_direct_reads) {
      return target()->NewRandomAccessFile(fname, file_opts, result, dbg);
    }
    if (Slice(fname).starts_with(prefix_)) {
      return IOStatus::InvalidArgument("direct reads not supported", fname);
    }
    FileOptions buffered(file_opts);
    buffered.use_direct_reads = false;
    return target()->NewRandomAccessFile(fname, buffered, result, dbg);
  }

 private:
  const std::string prefix_;
};

// With BDWv2 and use_direct_reads, DB::Open fails if a separate wal_dir does
// not support direct reads, as it fails for the DB directory.
TEST_F(DBBlobDirectWriteV2PromotionTest, OpenChecksDirectReadsInWalDir) {
  auto fs = std::make_shared<NoDirectReadsInDirFS>(env_->GetFileSystem(),
                                                   alternative_wal_dir_);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });

  struct Case {
    bool bdwv2;
    bool use_direct_reads;
    bool separate_wal_dir;
    bool open_ok;
  };
  const Case cases[] = {
      {true, true, true, false},
      {false, true, true, true},
      {true, false, true, true},
      {true, true, false, true},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE("bdwv2=" + std::to_string(c.bdwv2) +
                 " use_direct_reads=" + std::to_string(c.use_direct_reads) +
                 " separate_wal_dir=" + std::to_string(c.separate_wal_dir));
    Options options = PromotionOptions();
    options.env = env.get();
    options.blob_direct_write_v2 = c.bdwv2;
    options.use_direct_reads = c.use_direct_reads;
    if (c.separate_wal_dir) {
      options.wal_dir = alternative_wal_dir_;
    }
    Destroy(options);
    const Status s = TryReopen(options);
    if (c.open_ok) {
      ASSERT_OK(s);
      ASSERT_OK(Put("k", std::string(500, 'v')));
      ASSERT_OK(Flush());
      WaitForPurges();
      ASSERT_EQ(Get("k"), std::string(500, 'v'));
    } else {
      ASSERT_EQ(s.code(), Status::kInvalidArgument);
      ASSERT_NE(s.ToString().find("wal_dir"), std::string::npos);
    }
    Close();
  }
}

// With BDWv2 off, blog WALs from a run with it on stay readable while the DB
// references them, with direct I/O under use_direct_reads, so DB::Open checks
// a separate wal_dir as it does with BDWv2 on: for a WAL recorded as a blob
// file before the reopen, one that the recovery flush records, and one
// replayed into a memtable that stays.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       OpenChecksDirectReadsInWalDirWithOptionOff) {
  auto fs = std::make_shared<NoDirectReadsInDirFS>(env_->GetFileSystem(),
                                                   alternative_wal_dir_);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  struct Case {
    const char* name;
    bool flush_before_close;
    bool avoid_flush_during_recovery;
  };
  const Case cases[] = {
      {"recorded before the reopen", true, false},
      {"recorded by the recovery flush", false, false},
      {"replayed into a memtable", false, true},
  };
  const std::string value(700, 'v');
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = PromotionOptions();
    options.env = env.get();
    options.wal_dir = alternative_wal_dir_;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", value));
    if (c.flush_before_close) {
      ASSERT_OK(Flush());
      WaitForPurges();
      ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).size(), 1);
    }
    Close();

    options.blob_direct_write_v2 = false;
    options.use_direct_reads = true;
    options.avoid_flush_during_recovery = c.avoid_flush_during_recovery;
    const Status s = TryReopen(options);
    ASSERT_EQ(s.code(), Status::kInvalidArgument);
    ASSERT_NE(s.ToString().find(
                  "Direct I/O is not supported by the specified wal_dir"),
              std::string::npos);

    options.use_direct_reads = false;
    Reopen(options);
    ASSERT_EQ(Get("k"), value);
    Close();
  }
}

// Once no blog WAL from a run with BDWv2 stays readable, DB::Open with BDWv2
// off and use_direct_reads does not check a separate wal_dir, also while the
// MANIFEST's history still records such a file as a blob file, or while
// recovery replays a WAL whose blob values were all deleted.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       OpenSkipsWalDirCheckWithoutReadableBlogFiles) {
  auto fs = std::make_shared<NoDirectReadsInDirFS>(env_->GetFileSystem(),
                                                   alternative_wal_dir_);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  struct Case {
    const char* name;
    bool compact_away;
  };
  const Case cases[] = {
      {"compacted away and purged", true},
      {"deleted before the recovery flush", false},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = PromotionOptions();
    options.env = env.get();
    options.wal_dir = alternative_wal_dir_;
    DestroyAndReopen(options);
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Put("k", std::string(700, 'v')));
    if (c.compact_away) {
      ASSERT_OK(Flush());
      WaitForPurges();
      ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
    }
    ASSERT_OK(Delete("k"));
    if (c.compact_away) {
      ASSERT_OK(Flush());
      CompactWithGarbageCollection(db_->DefaultColumnFamily());
      ASSERT_TRUE(BlobFiles(db_->DefaultColumnFamily()).empty());
      ASSERT_TRUE(
          env_->FileExists(BlogPath(env_, alternative_wal_dir_, blog_number))
              .IsNotFound());
    }
    Close();

    options.blob_direct_write_v2 = false;
    options.use_direct_reads = true;
    ASSERT_OK(TryReopen(options));
    // Recovery registered the file, from the MANIFEST or from replay.
    ASSERT_TRUE(
        dbfull()->TEST_blog_file_registry().HasEverRegisteredBlogFile());
    ASSERT_EQ(Get("k"), "NOT_FOUND");
    Close();
  }
}

// A failed rename keeps the file under its WAL name, readable, also through
// full scans of the WAL directory, which retry the rename.
TEST_F(DBBlobDirectWriteV2PromotionTest, FailedRenameKeepsWal) {
  auto fs = std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = fs_env.get();
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  fs->fail = true;
  ASSERT_OK(Flush());
  WaitForPurges();
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_EQ(Get("k"), value);

  fs->fail = false;
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
  Reopen(options);
  ASSERT_EQ(Get("k"), value);
}

// With track_and_verify_wals, losing the only live WAL is Corruption, also
// while a former WAL that a column family records as a blob file remains:
// renamed, or still named as a WAL after a crash before its rename, which the
// open finishes before it lists WALs.
TEST_F(DBBlobDirectWriteV2PromotionTest, WalVerificationIgnoresFormerWal) {
  auto fs = std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  for (bool renamed : {true, false}) {
    SCOPED_TRACE("renamed=" + std::to_string(renamed));
    Options options = PromotionOptions();
    options.env = fs_env.get();
    options.track_and_verify_wals = true;
    options.track_and_verify_wals_in_manifest = false;
    DestroyAndReopen(options);
    fs->fail = !renamed;
    ASSERT_OK(Put("persisted_blob", std::string(600, 'p')));
    const uint64_t promoted = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    WaitForPurges();
    ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, promoted)).ok(), renamed);
    WriteOptions sync_write;
    sync_write.sync = true;
    ASSERT_OK(db_->Put(sync_write, "lost_wal_key", "durable"));
    const uint64_t live_wal = dbfull()->TEST_LogfileNumber();
    Close();
    fs->fail = false;
    ASSERT_OK(env_->DeleteFile(LogFileName(dbname_, live_wal)));

    const Status s = TryReopen(options);
    ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, promoted)));
  }
}

// The writer of a WAL is closed before the WAL leaves the WAL list, so a WAL
// then renamed to a blob file does not change after the rename, even when
// writers of inactive WALs are otherwise closed in the background, after the
// purge that renames them.
TEST_F(DBBlobDirectWriteV2PromotionTest, WriterClosedBeforeRename) {
  // Releases the iterator, and so the last reference to the SuperVersion from
  // before the flush, right after the flush: the cleanup finds the obsolete
  // WAL and purges it with writer closes left to the background.
  class IteratorReleasingListener : public EventListener {
   public:
    void OnFlushCompleted(DB* /*db*/, const FlushJobInfo& /*info*/) override {
      iter.reset();
    }
    std::unique_ptr<Iterator> iter;
  };
  auto listener = std::make_shared<IteratorReleasingListener>();
  Options options = PromotionOptions();
  options.background_close_inactive_wals = true;
  options.listeners.push_back(listener);
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", std::string(500, 'v')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  const std::string blob_path = BlobFileName(dbname_, blog_number);
  ReadOptions read_options;
  read_options.background_purge_on_iterator_cleanup = true;
  listener->iter.reset(db_->NewIterator(read_options));
  std::atomic<uint64_t> size_at_rename{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RenameFormerBlogWals:Renamed", [&](void* arg) {
        uint64_t size = 0;
        if (static_cast<Status*>(arg)->ok() &&
            env_->GetFileSize(blob_path, &size).ok()) {
          size_at_rename = size;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(listener->iter, nullptr);
  ASSERT_GT(size_at_rename.load(), 0);
  uint64_t size = 0;
  ASSERT_OK(env_->GetFileSize(blob_path, &size));
  ASSERT_EQ(size, size_at_rename.load());
  Close();
  ASSERT_OK(env_->GetFileSize(blob_path, &size));
  ASSERT_EQ(size, size_at_rename.load());
}

// A WAL recorded as a blob file before a reopen, and replayed only for
// another column family's entries written before its blob records, is not
// registered as replayed; once no longer a WAL it is renamed by the first
// full purge.
TEST_F(DBBlobDirectWriteV2PromotionTest, RenamedAfterReplayWithoutBlobRecords) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(1, "small", "x"));
  const std::string big(600, 'b');
  ASSERT_OK(Put(0, "big", big));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush(0));
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"}, options);
  WaitForPurges();
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get(0, "big"), big);
  ASSERT_EQ(Get(1, "small"), "x");
}

// DestroyDB() deletes the blob files in a separate WAL directory that were
// WALs.
TEST_F(DBBlobDirectWriteV2PromotionTest, DestroyDBRemovesRenamedBlogFiles) {
  Options options = PromotionOptions();
  options.wal_dir = alternative_wal_dir_;
  DestroyAndReopen(options);
  ASSERT_OK(Put("k", std::string(500, 'v')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(BlobFileName(alternative_wal_dir_, blog_number)));
  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  ASSERT_TRUE(env_->FileExists(BlobFileName(alternative_wal_dir_, blog_number))
                  .IsNotFound());
}

// GetUpdatesSince() reads WALs as it does without BDWv2: the files named
// NNNNNN.log in the WAL directory and in its archive. A WAL archived before
// BDWv2 was enabled stays listed and read, as an existing archive stays while
// archival is off without BDWv2. A WAL that a column family records as a blob
// file stays in the history, its values expanded, while it is named
// NNNNNN.log, also after its WAL role ends while file deletions are
// disabled, and leaves the history when it is renamed to NNNNNN.blob, as a
// WAL deleted when its WAL role ends does with archival off (the control,
// BDWv2 off): the same writes give the same history, which stops at the gap
// with NotFound.
TEST_F(DBBlobDirectWriteV2PromotionTest, HistoryExcludesRenamedWals) {
  const std::string big(500, 'b');
  for (bool bdwv2 : {true, false}) {
    SCOPED_TRACE("blob_direct_write_v2=" + std::to_string(bdwv2));
    uint64_t archived = 0;
    uint64_t wal = 0;
    ASSERT_NO_FATAL_FAILURE(
        WriteAcrossArchivedAndFlushedWal(bdwv2, big, &archived, &wal));
    const std::string archived_path = ArchivedLogFileName(dbname_, archived);
    ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(wal), bdwv2 ? 1 : 0);
    VerifyWalHistory({"1", big, "3"});

    ASSERT_OK(db_->EnableFileDeletions());
    WaitForPurges();
    ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, wal)).IsNotFound());
    ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, wal)).ok(), bdwv2);
    ASSERT_OK(env_->FileExists(archived_path));
    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(db_->GetUpdatesSince(1, &iter));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->GetBatch().sequence, 1);
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_EQ(iter->status().code(), Status::Code::kNotFound)
        << iter->status().ToString();
    ASSERT_OK(db_->GetUpdatesSince(3, &iter));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->GetBatch().sequence, 3);
    iter.reset();
    ASSERT_EQ(Get("b"), big);
    Close();
  }
}

// A WAL renamed to NNNNNN.blob while a history iterator uses it (the rename's
// sync point counts the rename) behaves exactly as a WAL deleted then without
// BDWv2, with archival off (the control): an iterator reading the WAL keeps
// its open file handle, reads the WAL to its end and goes on to the next one;
// an iterator that reaches the WAL after the rename opens it by name, finds
// no file (nor one in the archive), and stops with that error. "1" is in a WAL
// archived before BDWv2 was enabled, `big` in the WAL renamed, and "3" in the
// live WAL.
TEST_F(DBBlobDirectWriteV2PromotionTest, HistoryOfWalRenamedWhileRead) {
  const std::string big(500, 'b');
  for (bool reading_it : {true, false}) {
    std::vector<std::pair<SequenceNumber, std::string>> observed[2];
    Status final_status[2];
    for (bool bdwv2 : {true, false}) {
      SCOPED_TRACE("reading_it=" + std::to_string(reading_it) +
                   " blob_direct_write_v2=" + std::to_string(bdwv2));
      uint64_t archived = 0;
      uint64_t wal = 0;
      ASSERT_NO_FATAL_FAILURE(
          WriteAcrossArchivedAndFlushedWal(bdwv2, big, &archived, &wal));
      const std::string log_path = LogFileName(dbname_, wal);

      std::unique_ptr<WalIterator> iter;
      ASSERT_OK(db_->GetUpdatesSince(reading_it ? 2 : 1, &iter));
      auto take = [&]() {
        for (; iter->Valid(); iter->Next()) {
          struct Handler : public WriteBatch::Handler {
            std::string value;
            Status PutCF(uint32_t, const Slice&, const Slice& v) override {
              value = v.ToString();
              return Status::OK();
            }
          } handler;
          BatchResult batch = iter->GetBatch();
          ASSERT_OK(batch.writeBatchPtr->Iterate(&handler));
          observed[bdwv2].emplace_back(batch.sequence, handler.value);
          if (observed[bdwv2].size() == 1) {
            // Positioned in the archived WAL, or in the WAL renamed below.
            return;
          }
        }
      };
      take();
      ASSERT_EQ(observed[bdwv2].size(), 1);

      int renames = 0;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::RenameFormerBlogWals:Renamed", [&](void* arg) {
            ASSERT_OK(*static_cast<Status*>(arg));
            ++renames;
          });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(db_->EnableFileDeletions());
      WaitForPurges();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_EQ(renames, bdwv2 ? 1 : 0);
      ASSERT_TRUE(env_->FileExists(log_path).IsNotFound());
      ASSERT_EQ(env_->FileExists(BlobFileName(dbname_, wal)).ok(), bdwv2);

      iter->Next();
      take();
      final_status[bdwv2] = iter->status();
      iter.reset();
      ASSERT_EQ(Get("b"), big);
      if (reading_it) {
        const std::vector<std::pair<SequenceNumber, std::string>> expected = {
            {2, big}, {3, "3"}};
        ASSERT_EQ(observed[bdwv2], expected);
        ASSERT_OK(final_status[bdwv2]);
      } else {
        const std::vector<std::pair<SequenceNumber, std::string>> expected = {
            {1, "1"}};
        ASSERT_EQ(observed[bdwv2], expected);
        ASSERT_TRUE(final_status[bdwv2].IsNotFound() ||
                    final_status[bdwv2].IsPathNotFound())
            << final_status[bdwv2].ToString();
      }
      Close();
    }
    ASSERT_EQ(observed[true], observed[false]);
    ASSERT_EQ(final_status[true].code(), final_status[false].code());
    ASSERT_EQ(final_status[true].subcode(), final_status[false].subcode());
  }
}

// Names that file-listing APIs return while file deletions are disabled stay
// valid, even when a purge already in progress would rename a file; the
// rename runs once deletions are enabled.
class DBBlobDirectWriteV2NameStabilityTest
    : public DBBlobDirectWriteV2PromotionTest {
 protected:
  // Runs `list` with deletions disabled at the start of the purge after the
  // flush that ends the WAL role of the file it returns, checks that each
  // name `list` returns for that file exists in `*dir`, then enables
  // deletions and checks the rename.
  void CheckNamesStable(const std::function<void(std::vector<std::string>*,
                                                 std::string*)>& list) {
    DestroyAndReopen(PromotionOptions());
    ASSERT_OK(Put("big", std::string(600, 'b')));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    std::vector<std::string> names;
    std::string dir = dbname_;
    bool ran = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::PurgeObsoleteFiles:Begin", [&](void* /*arg*/) {
          if (!ran) {
            ran = true;
            ASSERT_OK(db_->DisableFileDeletions());
            list(&names, &dir);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Flush());
    WaitForPurges();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(ran);
    size_t listed = 0;
    for (const std::string& name : names) {
      uint64_t number = 0;
      FileType type;
      const std::string base = name[0] == '/' ? name.substr(1) : name;
      if (ParseFileName(base, &number, &type) && number == blog_number) {
        ++listed;
        std::string path = dir;
        path.push_back('/');
        path.append(base);
        ASSERT_OK(env_->FileExists(path)) << base;
      }
    }
    ASSERT_EQ(listed, 1);
    ASSERT_OK(db_->EnableFileDeletions());
    WaitForPurges();
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  }
};

TEST_F(DBBlobDirectWriteV2NameStabilityTest, GetLiveFiles) {
  CheckNamesStable([&](std::vector<std::string>* names, std::string*) {
    uint64_t manifest_size = 0;
    ASSERT_OK(
        db_->GetLiveFiles(*names, &manifest_size, /*flush_memtable=*/false));
  });
}

TEST_F(DBBlobDirectWriteV2NameStabilityTest, GetColumnFamilyMetaData) {
  CheckNamesStable([&](std::vector<std::string>* names, std::string* dir) {
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    for (const BlobMetaData& blob : meta.blob_files) {
      names->push_back(blob.blob_file_name);
      *dir = blob.blob_file_path;
    }
  });
}

TEST_F(DBBlobDirectWriteV2NameStabilityTest, GetAllColumnFamilyMetaData) {
  CheckNamesStable([&](std::vector<std::string>* names, std::string* dir) {
    std::vector<ColumnFamilyMetaData> metas;
    db_->GetAllColumnFamilyMetaData(&metas);
    for (const ColumnFamilyMetaData& meta : metas) {
      for (const BlobMetaData& blob : meta.blob_files) {
        names->push_back(blob.blob_file_name);
        *dir = blob.blob_file_path;
      }
    }
  });
}

// DisableFileDeletions() returns only after a rename in progress is done.
TEST_F(DBBlobDirectWriteV2NameStabilityTest, DisableWaitsForRename) {
  DestroyAndReopen(PromotionOptions());
  ASSERT_OK(Put("big", std::string(600, 'b')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  port::Mutex mutex;
  port::CondVar cv(&mutex);
  bool waiting = false;
  bool disabled = false;
  std::string path_after_disable;
  std::thread disabler;
  const auto set = [&](bool* flag) {
    MutexLock lock(&mutex);
    *flag = true;
    cv.SignalAll();
  };
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::DisableFileDeletionsWithLock:WaitForRenames",
      [&](void*) { set(&waiting); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RenameFormerBlogWals:Renamed", [&](void*) {
        disabler = std::thread([&]() {
          ASSERT_OK(db_->DisableFileDeletions());
          path_after_disable =
              dbfull()->TEST_blog_file_registry().GetPath("", blog_number);
          set(&disabled);
        });
        // Minutes: only a regression waits this out.
        const uint64_t deadline = env_->NowMicros() + 300 * 1000 * 1000;
        MutexLock lock(&mutex);
        while (!waiting && !disabled && !cv.TimedWait(deadline)) {
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush());
  WaitForPurges();
  disabler.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(waiting);
  ASSERT_EQ(path_after_disable, BlobFileName("", blog_number));
  ASSERT_OK(db_->EnableFileDeletions());
}

// Reaches a sync point before each rename to a blob file, where a test can
// block the rename.
class BlockingRenameFS : public FileSystemWrapper {
 public:
  explicit BlockingRenameFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  const char* Name() const override { return "BlockingRenameFS"; }
  IOStatus RenameFile(const std::string& src, const std::string& dst,
                      const IOOptions& options, IODebugContext* dbg) override {
    if (Slice(dst).ends_with(".blob")) {
      TEST_SYNC_POINT("BlockingRenameFS::RenameFile:Begin");
    }
    return target()->RenameFile(src, dst, options, dbg);
  }
};

// GetLiveFilesStorageInfo() lists the OPTIONS file current when its snapshot
// starts, after any wait for a rename: a column family created during the
// wait is in the listed OPTIONS file as it is in the listed MANIFEST.
TEST_F(DBBlobDirectWriteV2Test, LiveFilesOptionsMatchSnapshotAfterRenameWait) {
  const std::shared_ptr<BlockingRenameFS> fs =
      std::make_shared<BlockingRenameFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Options options = BdwV2Options();
  options.env = fs_env.get();
  Defer close_db([this]() { Close(); });
  DestroyAndReopen(options);
  ASSERT_OK(Put("large", std::string(600, 'x')));
  std::vector<LiveFileStorageInfo> files;
  std::thread lister;
  ColumnFamilyHandle* created = nullptr;
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::DisableFileDeletionsWithLock:WaitForRenames",
        "LiveFilesOptionsMatchSnapshotAfterRenameWait:Rename"}});
  SyncPoint::GetInstance()->SetCallBack(
      "BlockingRenameFS::RenameFile:Begin", [&](void* /*arg*/) {
        lister = std::thread([&]() {
          // No flush: the rename blocks a flush thread.
          LiveFilesStorageInfoOptions opts;
          opts.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
          ASSERT_OK(db_->GetLiveFilesStorageInfo(opts, &files));
        });
        TEST_SYNC_POINT("LiveFilesOptionsMatchSnapshotAfterRenameWait:Rename");
        ASSERT_OK(db_->CreateColumnFamily(options, "created", &created));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_TRUE(lister.joinable());
  lister.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();
  ASSERT_NE(created, nullptr);
  handles_.push_back(created);
  size_t options_files = 0;
  for (const LiveFileStorageInfo& file : files) {
    if (file.file_type != kOptionsFile) {
      continue;
    }
    ++options_files;
    DBOptions stored_db_options;
    std::vector<ColumnFamilyDescriptor> stored_cfs;
    ConfigOptions config_options(options);
    ASSERT_OK(LoadOptionsFromFile(config_options,
                                  file.directory + "/" + file.relative_filename,
                                  &stored_db_options, &stored_cfs));
    bool found = false;
    for (const ColumnFamilyDescriptor& cf : stored_cfs) {
      found |= cf.name == "created";
    }
    ASSERT_TRUE(found);
  }
  ASSERT_EQ(options_files, 1);
}

// A name handed out with file deletions enabled may stop resolving when the
// file is renamed while live; the file is resolved by its number again.
TEST_F(DBBlobDirectWriteV2PromotionTest, LiveFileResolvedByNumber) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  // One WAL holds column family 1's small write and 0's separated value.
  ASSERT_OK(Put(1, "keep", "x"));
  ASSERT_OK(Put(0, "big", std::string(600, 'c')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  const auto path_of = [&]() {
    const BlobMetaData blob = BlobFiles(handles_[0]).at(blog_number);
    return blob.blob_file_path + blob.blob_file_name;
  };
  ASSERT_OK(Flush(0));
  WaitForPurges();
  const std::string handed_out = path_of();
  ASSERT_EQ(handed_out, LogFileName(dbname_, blog_number));
  ASSERT_OK(env_->FileExists(handed_out));
  // Column family 1's flush ends the WAL role; 0 still references the file.
  ASSERT_OK(Flush(1));
  WaitForPurges();
  ASSERT_TRUE(env_->FileExists(handed_out).IsNotFound());
  ASSERT_EQ(path_of(), BlobFileName(dbname_, blog_number));
  ASSERT_OK(env_->FileExists(path_of()));
}

// Fails existence checks on `fail_exists_path`, and the next rename to
// `rename_dst` (after doing it if `rename_takes_effect`) with IOError, or
// PathNotFound if `rename_path_not_found`.
class FileErrorFS : public FileSystemWrapper {
 public:
  explicit FileErrorFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  const char* Name() const override { return "FileErrorFS"; }
  IOStatus FileExists(const std::string& path, const IOOptions& options,
                      IODebugContext* dbg) override {
    if (path == fail_exists_path) {
      ++exists_failures;
      return IOStatus::IOError("injected existence failure");
    }
    return target()->FileExists(path, options, dbg);
  }
  IOStatus RenameFile(const std::string& src, const std::string& dst,
                      const IOOptions& options, IODebugContext* dbg) override {
    if (!rename_dst.empty() && dst == rename_dst) {
      rename_dst.clear();
      ++rename_failures;
      if (rename_takes_effect) {
        EXPECT_OK(target()->RenameFile(src, dst, options, dbg));
      }
      if (rename_path_not_found) {
        return IOStatus::PathNotFound("injected rename failure");
      }
      return IOStatus::IOError("injected rename failure");
    }
    return target()->RenameFile(src, dst, options, dbg);
  }
  std::string fail_exists_path;
  std::string rename_dst;
  bool rename_takes_effect = false;
  bool rename_path_not_found = false;
  int exists_failures = 0;
  int rename_failures = 0;
};

// A file operation or its check fails; the outcome follows the file's
// observed state.
class DBBlobDirectWriteV2FileErrorTest
    : public DBBlobDirectWriteV2PromotionTest {
 protected:
  const std::string big_ = std::string(600, 'b');

  void SetUp() override {
    DBBlobDirectWriteV2PromotionTest::SetUp();
    fs_ = std::make_shared<FileErrorFS>(env_->GetFileSystem());
    fs_env_.reset(new CompositeEnvWrapper(env_, fs_));
  }
  void TearDown() override {
    Close();
    DBBlobDirectWriteV2PromotionTest::TearDown();
  }

  bool Tracked(const Options& options, const std::string& path) {
    return options.sst_file_manager->GetTrackedFiles().count(path) != 0;
  }

  std::shared_ptr<FileErrorFS> fs_;
  std::unique_ptr<Env> fs_env_;
};

// The rename of a retired WAL to N.blob fails: after taking effect, before
// it, or after it while the existence check of N.log fails too. The rename
// is done (the file resolves as N.blob, its reader is evicted, it is charged)
// once N.log is gone and N.blob exists; otherwise it stays pending, and the
// next purge finishes it.
TEST_F(DBBlobDirectWriteV2FileErrorTest, BlobRenameFailure) {
  struct Case {
    const char* name;
    bool takes_effect;
    bool fail_log_exists;
  };
  const Case cases[] = {
      {"completed, then IOError", true, false},
      {"IOError, no effect", false, false},
      {"completed, then IOError; N.log existence check fails", true, true},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = PromotionOptions();
    options.env = fs_env_.get();
    options.sst_file_manager.reset(NewSstFileManager(fs_env_.get()));
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", big_));
    const uint64_t number = dbfull()->TEST_LogfileNumber();
    ASSERT_EQ(Get("k"), big_);
    ASSERT_TRUE(ReaderCached(number));
    const std::string log_path = LogFileName(dbname_, number);
    const std::string blob_path = BlobFileName(dbname_, number);
    const BlogFileRegistry& registry = dbfull()->TEST_blog_file_registry();
    fs_->rename_dst = blob_path;
    fs_->rename_takes_effect = c.takes_effect;
    fs_->rename_path_not_found = false;
    fs_->rename_failures = 0;
    fs_->exists_failures = 0;
    if (c.fail_log_exists) {
      fs_->fail_exists_path = log_path;
    }
    ASSERT_OK(Flush());
    WaitForPurges();
    fs_->fail_exists_path.clear();
    ASSERT_EQ(fs_->rename_failures, 1);
    ASSERT_EQ(fs_->exists_failures > 0, c.fail_log_exists);
    ASSERT_EQ(env_->FileExists(blob_path).ok(), c.takes_effect);
    const bool done = c.takes_effect && !c.fail_log_exists;
    EXPECT_EQ(registry.GetPath("", number),
              done ? BlobFileName("", number) : LogFileName("", number));
    EXPECT_EQ(ReaderCached(number), !done);
    EXPECT_EQ(Tracked(options, blob_path), done);
    ASSERT_EQ(Get("k"), big_);
    // The next purge, here a full one.
    ASSERT_OK(db_->DisableFileDeletions());
    ASSERT_OK(db_->EnableFileDeletions());
    WaitForPurges();
    ASSERT_TRUE(env_->FileExists(log_path).IsNotFound());
    ASSERT_OK(env_->FileExists(blob_path));
    EXPECT_EQ(registry.GetPath("", number), BlobFileName("", number));
    if (!done) {
      // Cached under the WAL name by the read above.
      EXPECT_FALSE(ReaderCached(number));
    }
    EXPECT_TRUE(Tracked(options, blob_path));
    ASSERT_EQ(Get("k"), big_);
    Close();
  }
}

// An error other than NotFound from checking either name of a former WAL
// fails the open and leaves the file as it is; the next open succeeds. Taking
// the error for a missing name would record the file as renamed while it is
// still N.log, so live-file listings would name a file that does not exist.
TEST_F(DBBlobDirectWriteV2FileErrorTest, RollForwardNameCheckErrorFailsOpen) {
  struct Case {
    const char* name;
    // The file is N.blob on disk, else N.log (a crash before the rename).
    bool renamed;
    // The existence check of N.log fails, else that of N.blob.
    bool fail_log_check;
    bool read_only;
  };
  const Case cases[] = {
      {"N.log, its check fails", false, true, false},
      {"N.blob, the N.log check fails", true, true, false},
      {"N.blob, its check fails", true, false, false},
      {"read-only, N.log, its check fails", false, true, true},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Options options = PromotionOptions();
    options.env = fs_env_.get();
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", big_));
    const uint64_t number = dbfull()->TEST_LogfileNumber();
    if (!c.renamed) {
      ASSERT_OK(db_->DisableFileDeletions());
    }
    ASSERT_OK(Flush());
    WaitForPurges();
    const std::string log_path = LogFileName(dbname_, number);
    const std::string blob_path = BlobFileName(dbname_, number);
    ASSERT_EQ(env_->FileExists(log_path).ok(), !c.renamed);
    ASSERT_EQ(env_->FileExists(blob_path).ok(), c.renamed);
    Close();

    fs_->fail_exists_path = c.fail_log_check ? log_path : blob_path;
    fs_->exists_failures = 0;
    Status s = c.read_only ? ReadOnlyReopen(options) : TryReopen(options);
    fs_->fail_exists_path.clear();
    EXPECT_GT(fs_->exists_failures, 0);
    ASSERT_EQ(s.code(), Status::Code::kIOError) << s.ToString();
    ASSERT_EQ(env_->FileExists(log_path).ok(), !c.renamed);
    ASSERT_EQ(env_->FileExists(blob_path).ok(), c.renamed);

    if (c.read_only) {
      ASSERT_OK(ReadOnlyReopen(options));
    } else {
      ASSERT_OK(TryReopen(options));
      ASSERT_TRUE(env_->FileExists(log_path).IsNotFound());
      ASSERT_OK(env_->FileExists(blob_path));
    }
    ASSERT_EQ(Get("k"), big_);
    std::vector<LiveFileStorageInfo> files;
    ASSERT_OK(
        db_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(), &files));
    Close();
  }
}

// A WAL whose WAL role ended stops counting toward the WAL size before its
// rename, and is charged to the SstFileManager from the rename on.
TEST_F(DBBlobDirectWriteV2PromotionTest, WalAccountingEndsBeforeRename) {
  Options options = PromotionOptions();
  options.sst_file_manager.reset(NewSstFileManager(env_));
  DestroyAndReopen(options);
  ASSERT_OK(Put("big", std::string(600, 'b')));
  const uint64_t number = dbfull()->TEST_LogfileNumber();
  const uint64_t before = dbfull()->TEST_wals_total_size();
  uint64_t after = before;
  bool ran = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PurgeObsoleteFiles:Begin", [&](void*) {
        if (!ran) {
          ran = true;
          ASSERT_OK(db_->DisableFileDeletions());
          after = dbfull()->TEST_wals_total_size();
          ASSERT_OK(env_->FileExists(LogFileName(dbname_, number)));
          ASSERT_TRUE(
              env_->FileExists(BlobFileName(dbname_, number)).IsNotFound());
          ASSERT_EQ(options.sst_file_manager->GetTrackedFiles().count(
                        BlobFileName(dbname_, number)),
                    0);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush());
  WaitForPurges();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(ran);
  ASSERT_LT(after, before);
  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, number)));
  ASSERT_EQ(options.sst_file_manager->GetTrackedFiles().count(
                BlobFileName(dbname_, number)),
            1);
}

// Opens random-access files without file handle sizes, and runs
// `before_path_size` before the next GetFileSize() of `armed_path`.
class PathSizeFS : public FileSystemWrapper {
 public:
  explicit PathSizeFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  const char* Name() const override { return "PathSizeFS"; }
  IOStatus NewRandomAccessFile(const std::string& path, const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    class NoHandleSizeFile : public FSRandomAccessFileOwnerWrapper {
     public:
      using FSRandomAccessFileOwnerWrapper::FSRandomAccessFileOwnerWrapper;
      IOStatus GetFileSize(uint64_t*) override {
        return IOStatus::NotSupported();
      }
    };
    IOStatus s = target()->NewRandomAccessFile(path, opts, result, dbg);
    if (s.ok()) {
      result->reset(new NoHandleSizeFile(std::move(*result)));
    }
    return s;
  }
  IOStatus GetFileSize(const std::string& path, const IOOptions& opts,
                       uint64_t* size, IODebugContext* dbg) override {
    if (path == armed_path) {
      armed_path.clear();
      before_path_size();
    }
    return target()->GetFileSize(path, opts, size, dbg);
  }
  std::string armed_path;
  std::function<void()> before_path_size;
};

// A cached reader of a file renamed since it was opened updates its size
// from the registry, not by its old path.
TEST_F(DBBlobDirectWriteV2PromotionTest, CachedReaderSizeAcrossRename) {
  const std::shared_ptr<PathSizeFS> fs =
      std::make_shared<PathSizeFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = fs_env.get();
  DestroyAndReopen(options);
  const std::string first(1000, 'a');
  const std::string second(2000, 'b');
  ASSERT_OK(Put("first", first));
  ASSERT_EQ(Get("first"), first);
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_TRUE(ReaderCached(blog_number));
  ASSERT_OK(Put("second", second));
  fs->before_path_size = [&]() {
    ASSERT_OK(Flush());
    WaitForPurges();
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  };
  fs->armed_path = LogFileName(dbname_, blog_number);
  ASSERT_EQ(Get("second"), second);
  ASSERT_TRUE(fs->armed_path.empty());
}

// FlushJobInfo names a promoted file by its current path.
TEST_F(DBBlobDirectWriteV2PromotionTest, FlushJobInfoNamesCurrentPath) {
  class Listener : public EventListener {
   public:
    explicit Listener(Env* env) : env_(env) {}
    void OnFlushCompleted(DB* /*db*/, const FlushJobInfo& info) override {
      for (const BlobFileAdditionInfo& blob : info.blob_file_addition_infos) {
        paths.push_back(blob.blob_file_path);
        EXPECT_OK(env_->FileExists(blob.blob_file_path));
      }
    }
    Env* env_;
    std::vector<std::string> paths;
  };
  const std::shared_ptr<Listener> listener = std::make_shared<Listener>(env_);
  Options options = PromotionOptions();
  options.listeners.push_back(listener);
  DestroyAndReopen(options);
  ASSERT_OK(Put("big", std::string(600, 'b')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_EQ(listener->paths,
            std::vector<std::string>({LogFileName(dbname_, blog_number)}));
}

// Without blob_direct_write_v2, GetUpdatesSince() takes no DB mutex.
TEST_F(DBBlobDirectWriteV2Test, FeatureOffHistoryTakesNoDBMutex) {
  Options options = CurrentOptions();
  options.blob_direct_write_v2 = false;
  options.use_blog_format_for_wals = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", "value"));
  const PerfLevel old_level = GetPerfLevel();
  Defer restore_perf([old_level]() { SetPerfLevel(old_level); });
  SetPerfLevel(PerfLevel::kEnableTime);
  get_perf_context()->Reset();
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(1, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(get_perf_context()->db_mutex_lock_nanos, 0);
}

// GetUpdatesSince() stops at a damaged blob record in the middle of a WAL and
// never delivers a raw BlobIndex into the WAL.
TEST_F(DBBlobDirectWriteV2Test, HistoryStopsAtDamagedBlob) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  ASSERT_OK(Put("first", "f"));
  ASSERT_OK(Put("damaged", std::string(600, 'd')));
  ASSERT_OK(Put("after", std::string(600, 'a')));
  BlobIndex blob;
  ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(), "damaged", &blob));
  DamageFile(ActiveBlogPath(), blob.offset() + 10, 1);
  struct Counter : public WriteBatch::Handler {
    std::vector<std::string> keys;
    int indexes = 0;
    Status PutCF(uint32_t, const Slice& key, const Slice&) override {
      keys.push_back(key.ToString());
      return Status::OK();
    }
    Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
      ++indexes;
      return Status::OK();
    }
  } counter;
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(1, &iter));
  for (; iter->Valid(); iter->Next()) {
    ASSERT_OK(iter->GetBatch().writeBatchPtr->Iterate(&counter));
  }
  // As at the tail of a live WAL.
  ASSERT_TRUE(iter->status().IsTryAgain()) << iter->status().ToString();
  ASSERT_EQ(counter.indexes, 0);
  ASSERT_EQ(counter.keys, std::vector<std::string>{"first"});
}

// With blog-format WALs but without blob_direct_write_v2, replay and
// GetUpdatesSince() each scan every batch once for references, copying
// nothing.
TEST_F(DBBlobDirectWriteV2Test, FeatureOffWalConsumersScanEachBatchOnce) {
  Options options = BdwV2Options();
  options.blob_direct_write_v2 = false;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", std::string(600, 'v')));
  ASSERT_OK(db_->Merge(WriteOptions(), "key", "m"));
  ASSERT_OK(Delete("other"));
  std::atomic<int> scans{0};
  std::atomic<int> replay_scans{0};
  SyncPoint::GetInstance()->SetCallBack("ResolveWalBlobReferences",
                                        [&](void*) { scans.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "MemTableInserter::ClassifyReplayedBlobReferences",
      [&](void*) { replay_scans.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(1, &iter));
  int batches = 0;
  for (; iter->Valid(); iter->Next()) {
    ++batches;
  }
  ASSERT_TRUE(iter->status().ok() || iter->status().IsTryAgain())
      << iter->status().ToString();
  ASSERT_EQ(batches, 3);
  iter.reset();
  Reopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(Get("key"), std::string(600, 'v') + ",m");
  ASSERT_EQ(scans.load(), batches);
  ASSERT_EQ(replay_scans.load(), batches);
}

// When PurgeObsoleteFiles(..., /*schedule_only=*/true) runs (for example,
// iterator destruction with background_purge_on_iterator_cleanup=true), pending
// blog WAL renames are deferred to BackgroundCallPurge() rather than running
// RenameFile() / wal_dir fsync synchronously on the calling thread, even when
// purge_files_ is empty.
TEST_F(DBBlobDirectWriteV2PromotionTest, IteratorBackgroundPurgeDefersRename) {
  std::shared_ptr<BlogRenameFailingFS> fs =
      std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  std::mutex mu;
  std::thread::id rename_thread;
  int rename_calls = 0;
  Defer cleanup([this]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    Close();
  });
  Options options = PromotionOptions();
  options.env = fs_env.get();
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  // Pin the pre-flush SuperVersion so destroying the iterator triggers
  // CleanupIteratorSuperVersion -> PurgeObsoleteFiles(..., schedule_only=true).
  ReadOptions read_options;
  read_options.background_purge_on_iterator_cleanup = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

  // Leave the promoted WAL in kPendingRename so the iterator cleanup's purge
  // has only this blog WAL rename to perform (purge_files_ is empty).
  fs->fail = true;
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());

  fs->fail = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RenameFormerBlogWals:Renamed", [&](void* arg) {
        if (static_cast<Status*>(arg)->ok()) {
          std::lock_guard<std::mutex> lock(mu);
          rename_thread = std::this_thread::get_id();
          ++rename_calls;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const std::thread::id caller_thread = std::this_thread::get_id();
  iter.reset();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  ASSERT_EQ(rename_calls, 1);
  ASSERT_NE(rename_thread, std::thread::id{});
  ASSERT_NE(rename_thread, caller_thread);
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
}

// If DisableFileDeletions() is taken while a deferred blog WAL rename is queued
// in blog_wals_to_rename_queue_, BackgroundCallPurge() skips the queued batch
// without renaming or spinning, and EnableFileDeletions() completes the rename.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       IteratorBackgroundPurgeRespectsDisableFileDeletions) {
  std::shared_ptr<BlogRenameFailingFS> fs =
      std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  port::Mutex mu;
  port::CondVar cv(&mu);
  bool pause_bg_purge = false;
  bool bg_purge_at_lock = false;
  bool release_bg_purge = false;
  Defer cleanup([&]() {
    {
      MutexLock lock(&mu);
      pause_bg_purge = false;
      release_bg_purge = true;
      cv.SignalAll();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    Close();
  });

  Options options = PromotionOptions();
  options.env = fs_env.get();
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  ReadOptions read_options;
  read_options.background_purge_on_iterator_cleanup = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

  fs->fail = true;
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());

  fs->fail = false;
  // Pause every BackgroundCallPurge invocation while pause_bg_purge is set so
  // the test stays deterministic even when the HIGH thread pool has more than
  // one thread (iterator cleanup schedules two purge jobs).
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallPurge:beforeMutexLock", [&](void*) {
        MutexLock lock(&mu);
        if (!pause_bg_purge) {
          return;
        }
        bg_purge_at_lock = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_bg_purge; });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  {
    MutexLock lock(&mu);
    pause_bg_purge = true;
  }

  iter.reset();
  bool reached_bg_purge = false;
  {
    MutexLock lock(&mu);
    reached_bg_purge =
        WaitWithTestTimeout(env_, &cv, [&]() { return bg_purge_at_lock; });
  }
  ASSERT_TRUE(reached_bg_purge);

  // Disable file deletions while blog_number is sitting in
  // blog_wals_to_rename_queue_, then let all BackgroundCallPurge() workers
  // drain.
  ASSERT_OK(db_->DisableFileDeletions());
  {
    MutexLock lock(&mu);
    pause_bg_purge = false;
    release_bg_purge = true;
    cv.SignalAll();
  }
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());

  // Re-enabling file deletions forces a full scan that completes the rename.
  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
}

namespace {

// Ensures dropped ColumnFamilyHandles retained for a close-time race test are
// always destroyed before DBImpl::CloseHelper() tears down VersionSet, even if
// a sync point never fires, an assertion fails early, or a timed close pause
// expires while a manual deletion is in flight.
class LateCloseCFHandleCleanupListener : public EventListener {
 public:
  LateCloseCFHandleCleanupListener(port::Mutex* mu, port::CondVar* cv,
                                   std::vector<ColumnFamilyHandle*>* handles,
                                   int* active_deletions)
      : mu_(mu),
        cv_(cv),
        handles_(handles),
        active_deletions_(active_deletions) {}

  void OnColumnFamilyHandleDeletionStarted(
      ColumnFamilyHandle* handle) override {
    if (handle->GetID() != 0) {
      return;
    }
    std::vector<ColumnFamilyHandle*> to_delete;
    {
      MutexLock lock(mu_);
      to_delete.swap(*handles_);
    }
    for (ColumnFamilyHandle* cfh : to_delete) {
      delete cfh;
    }
    {
      MutexLock lock(mu_);
      while (*active_deletions_ > 0) {
        cv_->Wait();
      }
    }
  }

 private:
  port::Mutex* mu_;
  port::CondVar* cv_;
  std::vector<ColumnFamilyHandle*>* handles_;
  int* active_deletions_;
};

void TakeAndDeleteCFHandle(port::Mutex* mu, port::CondVar* cv,
                           std::vector<ColumnFamilyHandle*>* handles,
                           int* active_deletions, ColumnFamilyHandle* target) {
  ColumnFamilyHandle* to_delete = nullptr;
  {
    MutexLock lock(mu);
    const std::vector<ColumnFamilyHandle*>::iterator it =
        std::find(handles->begin(), handles->end(), target);
    if (it != handles->end()) {
      ++(*active_deletions);
      to_delete = *it;
      handles->erase(it);
    }
  }
  if (to_delete != nullptr) {
    delete to_delete;
    MutexLock lock(mu);
    --(*active_deletions);
    cv->SignalAll();
  }
}

}  // namespace

// A late background blog WAL rename queued during CloseHelper()'s unlocked
// window and paused before MarkRenamed() / SstFileManager::OnAddFile() must
// finish at CloseHelper()'s rename fence before UntrackDataFiles() runs,
// leaving an external SstFileManager with zero tracked files and zero bytes
// after DB::Close().
TEST_F(DBBlobDirectWriteV2PromotionTest,
       ExternalSstFileManagerUntracksLateCloseRename) {
  std::shared_ptr<BlogRenameFailingFS> fs =
      std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  std::shared_ptr<SstFileManager> sfm(NewSstFileManager(fs_env.get()));

  port::Mutex mu;
  port::CondVar cv(&mu);
  bool close_at_cf_unlock = false;
  bool release_cf_cleanup = false;
  bool rename_paused = false;
  bool release_rename = false;
  bool close_at_rename_fence = false;
  bool close_past_untrack = false;
  bool closer_done = false;
  std::atomic<bool> pause_first_rename{false};
  std::vector<ColumnFamilyHandle*> cf_handles;
  int active_deletions = 0;
  std::thread closer;
  Defer cleanup([&]() {
    {
      MutexLock lock(&mu);
      release_cf_cleanup = true;
      release_rename = true;
      cv.SignalAll();
    }
    if (closer.joinable()) {
      closer.join();
    }
    std::vector<ColumnFamilyHandle*> remaining;
    {
      MutexLock lock(&mu);
      remaining.swap(cf_handles);
    }
    for (ColumnFamilyHandle* cfh : remaining) {
      delete cfh;
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    Close();
  });

  Options options = PromotionOptions();
  options.env = fs_env.get();
  options.sst_file_manager = sfm;
  options.avoid_unnecessary_blocking_io = true;
  options.listeners.push_back(
      std::make_shared<LateCloseCFHandleCleanupListener>(&mu, &cv, &cf_handles,
                                                         &active_deletions));
  DestroyAndReopen(options);

  ColumnFamilyHandle* dropme_cfh = nullptr;
  ASSERT_OK(
      db_->CreateColumnFamily(ColumnFamilyOptions(), "dropme", &dropme_cfh));
  {
    MutexLock lock(&mu);
    cf_handles.push_back(dropme_cfh);
  }
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->Put(WriteOptions(), dropme_cfh, "k_drop", "v_drop"));

  // Leave the promoted blog WAL pending rename so a late close-time purge picks
  // it up and queues it to BackgroundCallPurge().
  fs->fail = true;
  ASSERT_OK(Flush());
  ASSERT_OK(db_->Flush(FlushOptions(), dropme_cfh));
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());

  // Drop the secondary CF while keeping its handle alive; destroying the handle
  // during CloseHelper()'s unlocked window schedules a late background purge.
  ASSERT_OK(db_->DropColumnFamily(dropme_cfh));
  WaitForPurges();
  fs->fail = false;

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:CFHandleCleanupUnlocked", [&](void*) {
        MutexLock lock(&mu);
        close_at_cf_unlock = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_cf_cleanup; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RenameFormerBlogWals:Renamed", [&](void* arg) {
        if (!static_cast<Status*>(arg)->ok() ||
            !pause_first_rename.exchange(false)) {
          return;
        }
        MutexLock lock(&mu);
        rename_paused = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_rename; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:WaitForBlogRenames", [&](void*) {
        MutexLock lock(&mu);
        close_at_rename_fence = true;
        cv.SignalAll();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:BeforeFinalPurgeDrain", [&](void*) {
        MutexLock lock(&mu);
        close_past_untrack = true;
        cv.SignalAll();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  closer = std::thread([&]() {
    Defer mark_done([&]() {
      MutexLock lock(&mu);
      closer_done = true;
      cv.SignalAll();
    });
    db_.reset();
  });

  bool reached_cf_unlock = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv,
                        [&]() { return close_at_cf_unlock || closer_done; });
    reached_cf_unlock = close_at_cf_unlock;
  }
  ASSERT_TRUE(reached_cf_unlock);

  // Destroy the dropped CF handle during CloseHelper()'s unlocked window so
  // PurgeObsoleteFiles(..., schedule_only=true) queues blog_number to
  // BackgroundCallPurge().
  pause_first_rename.store(true);
  TakeAndDeleteCFHandle(&mu, &cv, &cf_handles, &active_deletions, dropme_cfh);

  bool reached_rename_pause = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv,
                        [&]() { return rename_paused || closer_done; });
    reached_rename_pause = rename_paused;
    // Let CloseHelper() advance past its synchronous purge and reach the
    // close-time rename fence before UntrackDataFiles() while worker A is still
    // paused before MarkRenamed() / OnAddFile().
    release_cf_cleanup = true;
    cv.SignalAll();
  }
  ASSERT_TRUE(reached_rename_pause);

  bool reached_rename_fence = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv, [&]() {
      return close_at_rename_fence || close_past_untrack || closer_done;
    });
    reached_rename_fence = close_at_rename_fence;
    release_rename = true;
    cv.SignalAll();
  }

  closer.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  EXPECT_TRUE(reached_rename_fence);
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_TRUE(sfm->GetTrackedFiles().empty());
  ASSERT_EQ(sfm->GetTotalSize(), 0U);
}

// Under ASAN with an external SstFileManager, a blog file whose reader is
// cached in table_cache_ can lose its last non-pin reference while a late
// close-time background rename holds its exclusive pin and then genuinely
// fails. Because UntrackDataFiles() snapshots renamed entries without consuming
// retired_, the entry stays registered for TEST_VerifyNoObsoleteFilesCached()
// and Close() completes without aborting.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       ExternalSstFileManagerCloseAfterFailedPinnedRenameAsan) {
  std::shared_ptr<BlogRenameFailingFS> fs =
      std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  std::shared_ptr<SstFileManager> sfm(NewSstFileManager(fs_env.get()));

  port::Mutex mu;
  port::CondVar cv(&mu);
  bool close_at_cf_unlock = false;
  bool release_cf_cleanup = false;
  bool rename_paused = false;
  bool release_rename = false;
  bool close_at_rename_fence = false;
  bool close_past_untrack = false;
  bool closer_done = false;
  std::atomic<bool> pause_first_failed_rename{false};
  std::vector<ColumnFamilyHandle*> cf_handles;
  int active_deletions = 0;
  std::thread closer;
  Defer cleanup([&]() {
    {
      MutexLock lock(&mu);
      release_cf_cleanup = true;
      release_rename = true;
      cv.SignalAll();
    }
    if (closer.joinable()) {
      closer.join();
    }
    std::vector<ColumnFamilyHandle*> remaining;
    {
      MutexLock lock(&mu);
      remaining.swap(cf_handles);
    }
    for (ColumnFamilyHandle* cfh : remaining) {
      delete cfh;
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    Close();
  });

  Options options = PromotionOptions();
  options.env = fs_env.get();
  options.sst_file_manager = sfm;
  options.avoid_unnecessary_blocking_io = true;
  options.listeners.push_back(
      std::make_shared<LateCloseCFHandleCleanupListener>(&mu, &cv, &cf_handles,
                                                         &active_deletions));
  DestroyAndReopen(options);

  ColumnFamilyHandle* trigger_cfh = nullptr;
  ColumnFamilyHandle* dropme_cfh = nullptr;
  ASSERT_OK(
      db_->CreateColumnFamily(ColumnFamilyOptions(), "trigger", &trigger_cfh));
  {
    MutexLock lock(&mu);
    cf_handles.push_back(trigger_cfh);
  }
  ASSERT_OK(db_->CreateColumnFamily(ColumnFamilyOptions(options), "dropme",
                                    &dropme_cfh));
  {
    MutexLock lock(&mu);
    cf_handles.push_back(dropme_cfh);
  }

  // Record a promoted blog WAL referenced only by `dropme_cfh` and leave it in
  // kPendingRename via a genuine rename failure.
  const std::string value(500, 'v');
  ASSERT_OK(db_->Put(WriteOptions(), dropme_cfh, "k_drop", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->Put(WriteOptions(), trigger_cfh, "k_trig", "v_trig"));

  fs->fail = true;
  ASSERT_OK(db_->Flush(FlushOptions(), dropme_cfh));
  ASSERT_OK(db_->Flush(FlushOptions(), trigger_cfh));
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());

  // Populate table_cache_ with a reader for blog_number while it is still
  // named N.log.
  std::string got;
  ASSERT_OK(db_->Get(ReadOptions(), dropme_cfh, "k_drop", &got));
  ASSERT_EQ(got, value);

  ASSERT_OK(db_->DropColumnFamily(trigger_cfh));
  ASSERT_OK(db_->DropColumnFamily(dropme_cfh));
  WaitForPurges();

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:CFHandleCleanupUnlocked", [&](void*) {
        MutexLock lock(&mu);
        close_at_cf_unlock = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_cf_cleanup; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RenameFormerBlogWals:Renamed", [&](void* arg) {
        if (static_cast<Status*>(arg)->ok() ||
            !pause_first_failed_rename.exchange(false)) {
          return;
        }
        MutexLock lock(&mu);
        rename_paused = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_rename; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:WaitForBlogRenames", [&](void*) {
        MutexLock lock(&mu);
        close_at_rename_fence = true;
        cv.SignalAll();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CloseHelper:BeforeFinalPurgeDrain", [&](void*) {
        MutexLock lock(&mu);
        close_past_untrack = true;
        cv.SignalAll();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  closer = std::thread([&]() {
    Defer mark_done([&]() {
      MutexLock lock(&mu);
      closer_done = true;
      cv.SignalAll();
    });
    db_.reset();
  });

  bool reached_cf_unlock = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv,
                        [&]() { return close_at_cf_unlock || closer_done; });
    reached_cf_unlock = close_at_cf_unlock;
  }
  ASSERT_TRUE(reached_cf_unlock);

  // Trigger a late background purge that pins blog_number and fails its rename,
  // pausing while holding the exclusive rename pin.
  pause_first_failed_rename.store(true);
  TakeAndDeleteCFHandle(&mu, &cv, &cf_handles, &active_deletions, trigger_cfh);

  bool reached_rename_pause = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv,
                        [&]() { return rename_paused || closer_done; });
    reached_rename_pause = rename_paused;
  }
  ASSERT_TRUE(reached_rename_pause);

  // Release the last non-pin reference to blog_number while the failing rename
  // holds its pin, so neither this scan nor CloseHelper()'s synchronous scan
  // retires or evicts blog_number's cached reader.
  TakeAndDeleteCFHandle(&mu, &cv, &cf_handles, &active_deletions, dropme_cfh);
  {
    MutexLock lock(&mu);
    release_cf_cleanup = true;
    cv.SignalAll();
  }

  bool reached_rename_fence = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv, [&]() {
      return close_at_rename_fence || close_past_untrack || closer_done;
    });
    reached_rename_fence = close_at_rename_fence;
    release_rename = true;
    cv.SignalAll();
  }

  closer.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  EXPECT_TRUE(reached_rename_fence);
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_TRUE(
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_TRUE(sfm->GetTrackedFiles().empty());
  ASSERT_EQ(sfm->GetTotalSize(), 0U);
}

// With background_close_inactive_wals=true and recycling off, SyncClosedWals()
// leaves the inactive WAL's writer open for FindObsoleteFiles() to close. A
// concurrent purge that picks up the pending rename after EndWalRole() but
// before the closing purge finishes Close() must not rename N.log early, and
// the closing purge must still complete the rename once Close() finishes.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       ConcurrentPurgeWaitsForWriterCloseBeforeRename) {
  Options options = PromotionOptions();
  options.background_close_inactive_wals = true;
  options.recycle_log_file_num = 0;
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  port::Mutex mu;
  port::CondVar cv(&mu);
  std::thread::id purge_b_id;
  bool purge_b_started = false;
  bool purge_b_at_pending_renames = false;
  bool purge_b_done = false;
  bool release_purge_b = false;
  bool flush_at_wal_close = false;
  bool flush_done = false;
  bool release_flush_close = false;
  std::atomic<int> renames_seen{0};
  Status flush_status;
  std::thread purge_b;
  std::thread flush_thread;
  Defer cleanup([&]() {
    {
      MutexLock lock(&mu);
      purge_b_started = true;
      release_purge_b = true;
      release_flush_close = true;
      cv.SignalAll();
    }
    if (purge_b.joinable()) {
      purge_b.join();
    }
    if (flush_thread.joinable()) {
      flush_thread.join();
    }
    flush_status.PermitUncheckedError();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    Close();
  });

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FindObsoleteFiles:BeforeGetPendingRenames", [&](void*) {
        MutexLock lock(&mu);
        WaitWithTestTimeout(env_, &cv, [&]() { return purge_b_started; });
        if (std::this_thread::get_id() != purge_b_id) {
          return;
        }
        purge_b_at_pending_renames = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_purge_b; });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FindObsoleteFiles:BeforeWalClose", [&](void*) {
        MutexLock lock(&mu);
        flush_at_wal_close = true;
        cv.SignalAll();
        WaitWithTestTimeout(env_, &cv, [&]() { return release_flush_close; });
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::RenameFormerBlogWals:Renamed",
                                        [&](void* arg) {
                                          if (static_cast<Status*>(arg)->ok()) {
                                            renames_seen.fetch_add(1);
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();

  // Purge B enters FindObsoleteFiles() before the flush commits (so its
  // min_log_number <= blog_number) and pauses just before GetPendingRenames().
  purge_b = std::thread([&]() {
    Defer mark_done([&]() {
      MutexLock lock(&mu);
      purge_b_done = true;
      cv.SignalAll();
    });
    {
      MutexLock lock(&mu);
      purge_b_id = std::this_thread::get_id();
      purge_b_started = true;
      cv.SignalAll();
    }
    dbfull()->TEST_DeleteObsoleteFiles();
  });

  bool purge_b_arrived = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv, [&]() {
      return purge_b_at_pending_renames || purge_b_done;
    });
    purge_b_arrived = purge_b_at_pending_renames;
  }
  ASSERT_TRUE(purge_b_arrived);

  // Flush promotes blog_number, calls EndWalRole(blog_number), and pauses just
  // before closing the WAL writer.
  flush_thread = std::thread([&]() {
    Defer mark_done([&]() {
      MutexLock lock(&mu);
      flush_done = true;
      cv.SignalAll();
    });
    flush_status = Flush();
  });

  bool flush_arrived = false;
  {
    MutexLock lock(&mu);
    WaitWithTestTimeout(env_, &cv,
                        [&]() { return flush_at_wal_close || flush_done; });
    flush_arrived = flush_at_wal_close;
    // Let Purge B resume while the writer is still open: it sees blog_number in
    // GetPendingRenames(), skips the logs_ close loop (its min_log_number <=
    // blog_number), and enters RenameFormerBlogWals().
    release_purge_b = true;
    cv.SignalAll();
  }

  purge_b.join();

  // Capture pre-release observations and release/join flush_thread before any
  // fatal assertions so an assertion failure never destroys a joinable thread
  // or leaves an unchecked Status on the stack.
  const int renames_before_close = renames_seen.load();
  const bool log_existed_before_close =
      env_->FileExists(LogFileName(dbname_, blog_number)).ok();
  const bool blob_not_found_before_close =
      env_->FileExists(BlobFileName(dbname_, blog_number)).IsNotFound();
  {
    MutexLock lock(&mu);
    release_flush_close = true;
    cv.SignalAll();
  }
  flush_thread.join();

  ASSERT_TRUE(flush_arrived);
  // Purge B must not have renamed blog_number while its writer was still open.
  ASSERT_EQ(renames_before_close, 0);
  ASSERT_TRUE(log_existed_before_close);
  ASSERT_TRUE(blob_not_found_before_close);

  ASSERT_OK(flush_status);
  WaitForPurges();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  ASSERT_EQ(renames_seen.load(), 1);
  ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_EQ(Get("k"), value);
}

// A column family with blob files may use any compression manager: blob
// records in WALs use the built-in one, as legacy blob files do, and stay
// readable after replay, promotion and reopen. The column family's manager
// compresses its SST files and the blog-format blob files that garbage
// collection writes, which declare it.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       CustomCompressionManagerWithBlobFiles) {
  const CompressionType blob_compression = SupportedBlobCompression();
  if (blob_compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("Requires a blob compression library");
    return;
  }
  if (!test::CompressorCustomAlg<kCustomCompression8A>::Supported()) {
    ROCKSDB_GTEST_SKIP("The custom compression manager requires LZ4");
    return;
  }
  constexpr const char* kManagerName = "BdwV2TestManager";
  const std::string builtin_name =
      GetBuiltinV2CompressionManager()->CompatibilityName();
  Options options = PromotionOptions();
  options.avoid_flush_during_recovery = true;
  options.compression_manager =
      std::make_shared<test::CustomAlgCompressionManager>(kManagerName);
  options.compression = blob_compression;
  options.blob_compression_type = blob_compression;
  options.use_blog_format_for_blobs = true;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 4; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = std::string(1000, static_cast<char>('a' + i));
    ASSERT_OK(Put(key, expected[key]));
    AssertSeparatedWithCompression(db_->DefaultColumnFamily(), key,
                                   expected[key].size(), blob_compression);
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  AssertActiveBlogCompressionProperties(nullptr, builtin_name.c_str());
  ASSERT_EQ(ReadBlobRecordCompressionTypes(ActiveBlogPath()),
            std::vector<CompressionType>(expected.size(), blob_compression));
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);

  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  TablePropertiesCollection tables;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&tables));
  ASSERT_FALSE(tables.empty());
  for (const auto& [name, properties] : tables) {
    ASSERT_NE(properties->compression_name.find(kManagerName),
              std::string::npos)
        << name << ": " << properties->compression_name;
  }

  CompactWithGarbageCollection(db_->DefaultColumnFamily());
  ASSERT_FALSE(BlogExists(blog_number));
  const std::map<uint64_t, BlobMetaData> blob_files =
      BlobFiles(db_->DefaultColumnFamily());
  ASSERT_FALSE(blob_files.empty());
  for (const auto& [number, meta] : blob_files) {
    const std::string path = BlobFileName(meta.blob_file_path, number);
    BlogFileHeader header;
    ReadRecordTypes(path, &header);
    ASSERT_EQ(header.GetProperty(kBlogPropBlobCompressionCompatibilityName),
              kManagerName);
    for (CompressionType type : ReadBlobRecordCompressionTypes(path)) {
      ASSERT_EQ(type, kCustomCompression8A);
    }
  }
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// blob_direct_write_v2 writes blob records with the built-in compression
// manager only. A WAL whose header declares another one for its blob records
// is refused with NotSupported wherever they would be decoded: reads,
// GetUpdatesSince(), replay (with the option on or off), and the WAL recorded
// as a blob file in the MANIFEST.
TEST_F(DBBlobDirectWriteV2PromotionTest, RefusesCustomBlobManagerDeclaration) {
  const CompressionType blob_compression = SupportedBlobCompression();
  if (blob_compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("Requires a blob compression library");
    return;
  }
  constexpr char kManagerName[] = "BdwV2TestManager";
  Options options = PromotionOptions();
  options.blob_compression_type = blob_compression;
  for (bool flush : {false, true}) {
    SCOPED_TRACE("flush=" + std::to_string(flush));
    DestroyAndReopenDeclaringBlobManager(options, kManagerName);
    AssertActiveBlogCompressionProperties(nullptr, kManagerName);
    ASSERT_OK(Put("k", std::string(2000, 'a')));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    const std::string path = ActiveBlogPath();
    std::string value;
    AssertCustomBlobManagerRefused(db_->Get(ReadOptions(), "k", &value),
                                   kManagerName, path);
    std::unique_ptr<WalIterator> iter;
    Status s = db_->GetUpdatesSince(1, &iter);
    AssertCustomBlobManagerRefused(s.ok() ? iter->status() : s, kManagerName,
                                   "WAL #" + std::to_string(blog_number));
    iter.reset();
    if (flush) {
      ASSERT_OK(Flush());
      ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
    }
    Close();
    for (bool v2 : {true, false}) {
      SCOPED_TRACE("blob_direct_write_v2=" + std::to_string(v2));
      Options reopen_options = options;
      reopen_options.blob_direct_write_v2 = v2;
      AssertCustomBlobManagerRefused(
          TryReopen(reopen_options), kManagerName,
          flush ? "blog WAL file #" + std::to_string(blog_number) : path);
    }
  }
}

// The declaration is refused for uncompressed blob records too: history
// delivers no value from such a WAL.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       HistoryRefusesCustomDeclarationOfUncompressedBlobs) {
  constexpr char kManagerName[] = "BdwV2TestManager";
  Options options = PromotionOptions();
  options.blob_compression_type = kNoCompression;
  DestroyAndReopenDeclaringBlobManager(options, kManagerName);
  ASSERT_OK(Put("k", std::string(2000, 'v')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  std::string value;
  AssertCustomBlobManagerRefused(db_->Get(ReadOptions(), "k", &value),
                                 kManagerName, ActiveBlogPath());
  std::unique_ptr<WalIterator> iter;
  const Status s = db_->GetUpdatesSince(1, &iter);
  AssertCustomBlobManagerRefused(s.ok() ? iter->status() : s, kManagerName,
                                 "WAL #" + std::to_string(blog_number));
}

// Only the WAL-backed blob files of the current Versions have their
// declarations checked at open: once every file declaring another manager is
// gone, the MANIFEST's history of it fails no open, including a secondary
// one.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       OpenIgnoresDeclarationOfRemovedWalBlobFile) {
  constexpr char kManagerName[] = "BdwV2TestManager";
  Options options = PromotionOptions();
  options.blob_compression_type = kNoCompression;
  options.disable_auto_compactions = true;
  options.enable_blob_garbage_collection = false;
  DestroyAndReopenDeclaringBlobManager(options, kManagerName);
  ASSERT_OK(Put("k", std::string(2000, 'v')));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  ASSERT_OK(Delete("k"));
  ASSERT_OK(Flush());
  CompactRangeOptions compact_range_options;
  compact_range_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_range_options, nullptr, nullptr));
  WaitForPurges();
  ASSERT_TRUE(BlobFiles(db_->DefaultColumnFamily()).empty());
  ASSERT_FALSE(BlogExists(blog_number));

  Options off = options;
  off.blob_direct_write_v2 = false;
  off.compression_manager =
      std::make_shared<test::CustomAlgCompressionManager>(kManagerName);
  off.max_open_files = -1;
  std::unique_ptr<DB> other;
  ASSERT_OK(DB::OpenForReadOnly(off, dbname_, &other));
  ASSERT_OK(other->Close());
  other.reset();
  ASSERT_OK(DB::OpenAsSecondary(off, dbname_, dbname_ + "_secondary", &other));
  std::string value;
  ASSERT_TRUE(other->Get(ReadOptions(), "k", &value).IsNotFound());
  ASSERT_OK(other->Close());
  other.reset();
  Close();
  Reopen(off);
  ASSERT_EQ(Get("k"), "NOT_FOUND");
}

// The DB-wide blob file properties count a file that several column
// families record once, by number, with the size its first column family
// records, and otherwise equal the sum of the per-column-family values.
class DBBlobDirectWriteV2AggregatedPropertiesTest
    : public DBBlobDirectWriteV2PromotionTest {
 protected:
  // Checks the three DB-wide properties against that rule, computed from
  // every column family's Versions, and returns the number of files the
  // per-column-family values count more than once.
  uint64_t CheckAggregatedProperties() {
    std::map<uint64_t, uint64_t> current_files;
    std::map<uint64_t, uint64_t> all_files;
    dbfull()->TEST_LockMutex();
    for (ColumnFamilyData* cfd :
         *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
      for (const auto& meta : cfd->current()->storage_info()->GetBlobFiles()) {
        current_files.emplace(meta->GetBlobFileNumber(),
                              meta->GetBlobFileSize());
      }
      Version* const dummy_versions = cfd->dummy_versions();
      for (Version* v = dummy_versions->Next(); v != dummy_versions;
           v = v->Next()) {
        for (const auto& meta : v->storage_info()->GetBlobFiles()) {
          all_files.emplace(meta->GetBlobFileNumber(), meta->GetBlobFileSize());
        }
      }
    }
    dbfull()->TEST_UnlockMutex();
    uint64_t live_size = 0;
    for (const auto& file : current_files) {
      live_size += file.second;
    }
    uint64_t total_size = 0;
    for (const auto& file : all_files) {
      total_size += file.second;
    }
    uint64_t value = 0;
    EXPECT_TRUE(
        db_->GetAggregatedIntProperty(DB::Properties::kNumBlobFiles, &value));
    EXPECT_EQ(value, current_files.size());
    EXPECT_TRUE(db_->GetAggregatedIntProperty(DB::Properties::kLiveBlobFileSize,
                                              &value));
    EXPECT_EQ(value, live_size);
    EXPECT_TRUE(db_->GetAggregatedIntProperty(
        DB::Properties::kTotalBlobFileSize, &value));
    EXPECT_EQ(value, total_size);

    uint64_t per_cf_files = 0;
    for (ColumnFamilyHandle* handle : handles_) {
      EXPECT_TRUE(
          db_->GetIntProperty(handle, DB::Properties::kNumBlobFiles, &value));
      per_cf_files += value;
    }
    return per_cf_files - current_files.size();
  }

  Options AggregatedPropertiesOptions() {
    Options options = PromotionOptions();
    options.enable_blob_garbage_collection = true;
    options.blob_garbage_collection_age_cutoff = 1.0;
    return options;
  }
};

TEST_F(DBBlobDirectWriteV2AggregatedPropertiesTest, SharedAndUnsharedFiles) {
  CreateAndReopenWithCF({"one"}, AggregatedPropertiesOptions());
  const std::string big(500, 'b');
  // One blog WAL that both column families record.
  ASSERT_OK(Put(0, "shared0", big));
  ASSERT_OK(Put(1, "shared1", big));
  const uint64_t shared_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(CheckAggregatedProperties(), 1U);
  // One that only column family "one" records.
  ASSERT_OK(Put(1, "only1", big));
  ASSERT_OK(Put(0, "small", "s"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(CheckAggregatedProperties(), 1U);

  // Garbage collection rewrites the blobs into regular blob files, so the
  // current Versions mix regular and blog WAL files, and the shared file
  // stays only in old Versions that iterators pin.
  std::unique_ptr<Iterator> pin0(db_->NewIterator(ReadOptions(), handles_[0]));
  CompactWithGarbageCollection(handles_[0]);
  ASSERT_EQ(CheckAggregatedProperties(), 0U);
  std::unique_ptr<Iterator> pin1(db_->NewIterator(ReadOptions(), handles_[1]));
  CompactWithGarbageCollection(handles_[1]);
  ASSERT_EQ(CheckAggregatedProperties(), 0U);
  ASSERT_TRUE(BlogRegistered(shared_number));
  pin0.reset();
  pin1.reset();
  WaitForPurges();
  ASSERT_FALSE(BlogRegistered(shared_number));
  ASSERT_EQ(CheckAggregatedProperties(), 0U);
}

// The duplicate counts follow atomic and separate flushes, a column family
// dropped while a handle keeps it, the handle's release, and a reopen.
TEST_F(DBBlobDirectWriteV2AggregatedPropertiesTest, DroppedAndReopened) {
  Options options = AggregatedPropertiesOptions();
  options.atomic_flush = true;
  CreateAndReopenWithCF({"one", "two"}, options);
  const std::string big(500, 'b');
  for (int cf = 0; cf < 3; ++cf) {
    ASSERT_OK(Put(cf, "shared" + std::to_string(cf), big));
  }
  ASSERT_OK(Flush({0, 1, 2}));
  ASSERT_EQ(CheckAggregatedProperties(), 2U);
  ASSERT_OK(db_->DropColumnFamily(handles_[2]));
  // Still counted while the handle keeps the column family.
  ASSERT_EQ(CheckAggregatedProperties(), 2U);
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[2]));
  handles_.pop_back();
  ASSERT_EQ(CheckAggregatedProperties(), 1U);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "one"}, options);
  ASSERT_EQ(CheckAggregatedProperties(), 1U);
}

// Each Version install checks the duplicate counts against a recount.
TEST_F(DBBlobDirectWriteV2AggregatedPropertiesTest, CountsCheckedAtInstall) {
  CreateAndReopenWithCF({"one"}, AggregatedPropertiesOptions());
  const std::string big(500, 'b');
  ASSERT_OK(Put(0, "shared0", big));
  ASSERT_OK(Put(1, "shared1", big));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  VersionSet* const versions = dbfull()->GetVersionSet();
  dbfull()->TEST_LockMutex();
  EXPECT_TRUE(versions->CurrentBlogWalBlobFilesMatch());
  versions->TEST_AddDuplicateBlogWalBlobFiles(1);
  EXPECT_FALSE(versions->CurrentBlogWalBlobFilesMatch());
  versions->TEST_AddDuplicateBlogWalBlobFiles(
      std::numeric_limits<uint64_t>::max());
  EXPECT_TRUE(versions->CurrentBlogWalBlobFilesMatch());
  dbfull()->TEST_UnlockMutex();
}

TEST_F(DBBlobDirectWriteV2AggregatedPropertiesTest, FeatureOff) {
  Options options = AggregatedPropertiesOptions();
  options.blob_direct_write_v2 = false;
  CreateAndReopenWithCF({"one"}, options);
  ASSERT_OK(Put(0, "k0", std::string(500, 'a')));
  ASSERT_OK(Put(1, "k1", std::string(500, 'b')));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  ASSERT_FALSE(dbfull()->TEST_blog_file_registry().HasEverRegisteredBlogFile());
  ASSERT_EQ(CheckAggregatedProperties(), 0U);
  uint64_t value = 0;
  ASSERT_TRUE(
      db_->GetAggregatedIntProperty(DB::Properties::kNumBlobFiles, &value));
  ASSERT_EQ(value, 2U);
}

class BlogFileRegistryTest : public testing::Test {
 protected:
  static uint32_t GetReferences(const BlogFileRegistry& registry,
                                uint64_t file_number) {
    return registry.BlogFileRegistry::TEST_GetReferences(file_number);
  }
};

// BlogFileRegistry range functions and RefBlogFiles() against a model: the
// files referenced, the reference counts, and the range queries.
TEST_F(BlogFileRegistryTest, RangeFunctionsMatchModel) {
  const uint32_t seed = static_cast<uint32_t>(Env::Default()->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 rnd(seed);
  for (int round = 0; round < 20; ++round) {
    BlogFileRegistry registry;
    // File number -> references, with each file's own (WAL) reference.
    std::map<uint64_t, uint32_t> model;
    uint64_t number = 0;
    const int num_files = 1 + static_cast<int>(rnd.Uniform(200));
    for (int i = 0; i < num_files; ++i) {
      number += 1 + rnd.Uniform(5);
      BlogFileRegistry::FileInfo info;
      info.schema_version = static_cast<uint8_t>(1 + rnd.Uniform(3));
      registry.AddCreatedBlogFile(number, info);
      model[number] = 1;
    }
    const uint64_t max_number = number + 3;
    auto random_number = [&]() { return rnd.Uniform(max_number + 2); };
    auto in_range = [&](uint64_t lo, uint64_t hi) {
      std::vector<uint64_t> numbers;
      for (const auto& file : model) {
        if (file.first >= lo && file.first <= hi) {
          numbers.push_back(file.first);
        }
      }
      return numbers;
    };
    // Several holders (memtables), each referencing ranges repeatedly.
    std::vector<UnorderedSet<uint64_t>> holders(4);
    for (int op = 0; op < 60; ++op) {
      UnorderedSet<uint64_t>& held = holders[rnd.Uniform(4)];
      uint64_t lo = random_number();
      uint64_t hi =
          rnd.OneIn(5) ? std::numeric_limits<uint64_t>::max() : random_number();
      if (rnd.OneIn(3)) {
        hi = lo;
      }
      std::set<uint64_t> expected(held.begin(), held.end());
      if (rnd.OneIn(2)) {
        for (uint64_t n : in_range(lo, hi)) {
          if (expected.insert(n).second) {
            ++model[n];
          }
        }
        registry.RefBlogFilesInRange(lo, hi, &held);
      } else {
        // A random increasing subset of [0, max_number + 1], unregistered
        // numbers included.
        std::vector<uint64_t> numbers;
        for (uint64_t n = 0; n <= max_number + 1; ++n) {
          if (rnd.OneIn(3)) {
            numbers.push_back(n);
          }
        }
        for (uint64_t n : numbers) {
          if (model.count(n) > 0 && expected.insert(n).second) {
            ++model[n];
          }
        }
        registry.RefBlogFiles(numbers, &held);
      }
      ASSERT_EQ(std::set<uint64_t>(held.begin(), held.end()), expected);
      for (uint64_t n : in_range(lo, hi)) {
        BlogFileRegistry::FileInfo info;
        ASSERT_TRUE(registry.GetFileInfo(n, &info));
        uint8_t schema_version = 0;
        ASSERT_TRUE(registry.GetSchemaVersion(n, &schema_version));
        ASSERT_EQ(schema_version, info.schema_version);
      }
      if (rnd.OneIn(8)) {
        for (uint64_t n : held) {
          ASSERT_EQ(registry.UnrefBlogFile(n), --model[n] > 0);
        }
        held.clear();
      }
    }
    for (const auto& file : model) {
      ASSERT_EQ(GetReferences(registry, file.first), file.second);
    }
  }
}

// GetSortedWalFiles() lists only WALs: a WAL renamed to a blob file is
// neither listed nor read, even damaged.
TEST_F(DBBlobDirectWriteV2PromotionTest, WalListSkipsRenamedBlog) {
  Options options = PromotionOptions();
  options.paranoid_checks = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("blob_only", std::string(600, 'b')));
  BlobIndex blob;
  ASSERT_TRUE(
      GetStoredBlobIndex(db_->DefaultColumnFamily(), "blob_only", &blob));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(Put("healthy_wal", "ok"));
  Close();
  DamageFile(BlobFileName(dbname_, blog_number), blob.offset() + 10, 1);

  Reopen(options);
  ASSERT_EQ(Get("healthy_wal"), "ok");
  VectorWalPtr files;
  ASSERT_OK(db_->GetSortedWalFiles(files));
  ASSERT_FALSE(files.empty());
  for (const auto& wal : files) {
    ASSERT_NE(wal->LogNumber(), blog_number);
  }
}

// A read-only instance, which does not own the files, reads a former WAL
// whether or not the primary has renamed it yet.
TEST_F(DBBlobDirectWriteV2PromotionTest, ReadOnlyReadsBeforeAndAfterRename) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  auto verify_read_only = [&]() {
    std::unique_ptr<DB> read_only;
    ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only));
    std::string result;
    ASSERT_OK(read_only->Get(ReadOptions(), "k", &result));
    ASSERT_EQ(result, value);
  };
  verify_read_only();
  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  verify_read_only();
}

// A read-only instance keeps the N.log name of a former WAL whose rename the
// primary deferred (file deletions disabled), so the file names it lists
// exist.
TEST_F(DBBlobDirectWriteV2PromotionTest, ReadOnlyListsDeferredRenameName) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  const std::string value(600, 'x');
  ASSERT_OK(Put("large", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));

  std::unique_ptr<DB> read_only;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only));
  std::string result;
  ASSERT_OK(read_only->Get(ReadOptions(), "large", &result));
  ASSERT_EQ(result, value);
  LiveFilesStorageInfoOptions live_options;
  live_options.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
  std::vector<LiveFileStorageInfo> files;
  ASSERT_OK(read_only->GetLiveFilesStorageInfo(live_options, &files));
  size_t listed = 0;
  for (const LiveFileStorageInfo& file : files) {
    listed += file.file_number == blog_number ? 1 : 0;
    ASSERT_OK(env_->FileExists(file.directory + "/" + file.relative_filename))
        << file.relative_filename;
  }
  ASSERT_EQ(listed, 1);
  std::vector<std::string> names;
  uint64_t manifest_size = 0;
  ASSERT_OK(read_only->GetLiveFiles(names, &manifest_size,
                                    /*flush_memtable=*/false));
  for (const std::string& name : names) {
    ASSERT_OK(env_->FileExists(dbname_ + name)) << name;
  }
  read_only.reset();
  ASSERT_OK(db_->EnableFileDeletions());
  WaitForPurges();
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
}

// Blob GC compaction relocates the live blobs of a promoted blog WAL into blob
// files; the blog WAL goes once the last reference to it does.
TEST_F(DBBlobDirectWriteV2PromotionTest, GarbageCollectionRetiresBlog) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);

  std::map<std::string, std::string> expected;
  Random rnd(23);
  for (int i = 0; i < 8; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = rnd.RandomString(300);
    ASSERT_OK(Put(key, expected[key]));
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  // An iterator from before the flush reads the flushed memtable, which then
  // holds the only reference that outlives the compaction.
  std::unique_ptr<Iterator> memtable_iter(db_->NewIterator(ReadOptions()));
  ASSERT_OK(Flush());
  // An iterator from after the flush pins a Version that records the file.
  std::unique_ptr<Iterator> version_iter(db_->NewIterator(ReadOptions()));
  ASSERT_EQ(BlogReferences(blog_number), 2);

  CompactWithGarbageCollection(db_->DefaultColumnFamily());
  VerifyContents(db_->DefaultColumnFamily(), expected);
  std::map<uint64_t, BlobMetaData> files =
      BlobFiles(db_->DefaultColumnFamily());
  ASSERT_EQ(files.size(), 1);
  ASSERT_EQ(files.count(blog_number), 0);
  ASSERT_EQ(BlobFileNumbersOnDisk().size(), 1);
  ASSERT_TRUE(BlogExists(blog_number));

  for (Iterator* iter : {memtable_iter.get(), version_iter.get()}) {
    auto it = expected.begin();
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++it) {
      ASSERT_NE(it, expected.end());
      ASSERT_EQ(iter->key(), it->first);
      ASSERT_EQ(iter->value(), it->second);
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(it, expected.end());
  }
  version_iter.reset();
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_EQ(BlogReferences(blog_number), 1);
  memtable_iter.reset();
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_FALSE(BlogRegistered(blog_number));

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A renamed blog WAL whose last reference goes is deleted, also when the
// deletion is left to the background purge.
TEST_F(DBBlobDirectWriteV2PromotionTest, RenamedBlogDeletedOnLastRelease) {
  for (bool avoid_unnecessary_blocking_io : {false, true}) {
    SCOPED_TRACE("avoid_unnecessary_blocking_io=" +
                 std::to_string(avoid_unnecessary_blocking_io));
    Options options = PromotionOptions();
    options.enable_blob_garbage_collection = true;
    options.blob_garbage_collection_age_cutoff = 1.0;
    options.avoid_unnecessary_blocking_io = avoid_unnecessary_blocking_io;
    DestroyAndReopen(options);

    std::map<std::string, std::string> expected;
    Random rnd(31);
    for (int i = 0; i < 4; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[key] = rnd.RandomString(300);
      ASSERT_OK(Put(key, expected[key]));
    }
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    WaitForPurges();
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));

    CompactWithGarbageCollection(db_->DefaultColumnFamily());
    ASSERT_FALSE(BlogExists(blog_number));
    ASSERT_FALSE(BlogRegistered(blog_number));
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
}

// Counts the Read() calls on files opened for random access at `path`.
class RandomReadCountingFS : public FileSystemWrapper {
 public:
  RandomReadCountingFS(const std::shared_ptr<FileSystem>& base,
                       std::string path)
      : FileSystemWrapper(base), path_(std::move(path)) {}
  static const char* kClassName() { return "RandomReadCountingFS"; }
  const char* Name() const override { return kClassName(); }
  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    IOStatus s = target()->NewRandomAccessFile(fname, file_opts, result, dbg);
    if (s.ok() && fname == path_) {
      result->reset(new CountingFile(std::move(*result), &reads));
    }
    return s;
  }
  std::atomic<int> reads{0};

 private:
  class CountingFile : public FSRandomAccessFileOwnerWrapper {
   public:
    CountingFile(std::unique_ptr<FSRandomAccessFile>&& file,
                 std::atomic<int>* reads)
        : FSRandomAccessFileOwnerWrapper(std::move(file)), reads_(reads) {}
    IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                  Slice* result, char* scratch,
                  IODebugContext* dbg) const override {
      reads_->fetch_add(1);
      return target()->Read(offset, n, options, result, scratch, dbg);
    }

   private:
    std::atomic<int>* const reads_;
  };
  const std::string path_;
};

// The check that a full purge runs for an unreferenced blob file that blob
// direct write (v1) may still be writing reads only the footer of a legacy
// file that has one, which it then deletes. With blob_direct_write_v2 there
// is nothing to check, and nothing is read.
TEST_F(DBBlobDirectWriteV2Test, BlobFilePurgeCheckReads) {
  // Below the next file number, so only the check could keep it.
  constexpr uint64_t kNumber = 1;
  const std::string path = BlobFileName(dbname_, kNumber);
  const auto fs =
      std::make_shared<RandomReadCountingFS>(env_->GetFileSystem(), path);
  std::unique_ptr<Env> counting_env(new CompositeEnvWrapper(env_, fs));
  // Closes the DB before `counting_env` goes, also on a failed assertion.
  Defer close_db([this]() { Close(); });
  for (const bool v2 : {false, true}) {
    SCOPED_TRACE("blob_direct_write_v2=" + std::to_string(v2));
    Options options = v2 ? BdwV2Options() : CurrentOptions();
    options.env = counting_env.get();
    options.enable_blob_files = true;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", "v"));
    ASSERT_OK(Flush());
    Close();

    std::string contents;
    BlobLogHeader(/*_column_family_id=*/0, kNoCompression, /*_has_ttl=*/false,
                  ExpirationRange())
        .EncodeTo(&contents);
    contents.append(100, '\0');
    std::string footer;
    BlobLogFooter().EncodeTo(&footer);
    contents.append(footer);
    ASSERT_OK(WriteStringToFile(env_, contents, path, /*should_sync=*/true));
    fs->reads.store(0);
    // The open runs a full purge.
    Reopen(options);
    ASSERT_EQ(Get("k"), "v");
    ASSERT_TRUE(env_->FileExists(path).IsNotFound());
    ASSERT_EQ(fs->reads.load(), v2 ? 0 : 1);
  }
}

// One blog WAL holds the blobs of several column families. Each column family
// that flushes blobs from it records it with its own counts; the file stays
// until the last of them, flushed in any order or dropped, lets it go.
TEST_F(DBBlobDirectWriteV2PromotionTest, ColumnFamiliesShareBlog) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one", "two", "three"}, options);

  std::array<std::map<std::string, std::string>, 4> expected;
  Random rnd(29);
  for (int cf = 0; cf < 4; ++cf) {
    for (int i = 0; i <= cf; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[cf][key] = rnd.RandomString(200 + cf);
      ASSERT_OK(Put(cf, key, expected[cf][key]));
    }
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Put(0, "small", "s"));
  expected[0]["small"] = "s";

  // "three" first. It has the most blobs; its count covers only its own.
  ASSERT_OK(Flush(3));
  std::map<uint64_t, BlobMetaData> files = BlobFiles(handles_[3]);
  ASSERT_EQ(files.size(), 1);
  ASSERT_EQ(files[blog_number].total_blob_count, 4);
  // Still a live WAL for the other column families, and recorded by one.
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_EQ(BlogReferences(blog_number), 2);

  // Then "one". "two" never flushes and is dropped with an iterator open,
  // which keeps reading its memtable.
  ASSERT_OK(Flush(1));
  ASSERT_EQ(BlobFiles(handles_[1])[blog_number].total_blob_count, 2);
  std::unique_ptr<Iterator> dropped_iter(
      db_->NewIterator(ReadOptions(), handles_[2]));
  ASSERT_OK(db_->DropColumnFamily(handles_[2]));
  ASSERT_OK(Flush(0));
  ASSERT_EQ(BlobFiles(handles_[0])[blog_number].total_blob_count, 1);
  for (int cf : {0, 1, 3}) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ASSERT_TRUE(BlogExists(blog_number));

  // Relocating every column family's blobs leaves the dropped column
  // family's memtable as the last reference.
  for (int cf : {3, 0, 1}) {
    CompactWithGarbageCollection(handles_[cf]);
    ASSERT_EQ(BlobFiles(handles_[cf]).count(blog_number), 0);
    ASSERT_TRUE(BlogExists(blog_number));
  }
  auto it = expected[2].begin();
  for (dropped_iter->SeekToFirst(); dropped_iter->Valid();
       dropped_iter->Next(), ++it) {
    ASSERT_NE(it, expected[2].end());
    ASSERT_EQ(dropped_iter->key(), it->first);
    ASSERT_EQ(dropped_iter->value(), it->second);
  }
  ASSERT_OK(dropped_iter->status());
  ASSERT_EQ(it, expected[2].end());
  // The dropped column family's memtable lives until its iterator and its
  // handle are gone.
  dropped_iter.reset();
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[2]));
  handles_.erase(handles_.begin() + 2);
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_FALSE(BlogRegistered(blog_number));

  ReopenWithColumnFamilies({"default", "one", "three"}, options);
  VerifyContents(handles_[0], expected[0]);
  VerifyContents(handles_[1], expected[1]);
  VerifyContents(handles_[2], expected[3]);
}

// A crash at each point of a flush that promotes a blog WAL: before the closed
// blog WAL is synced, between that sync and the MANIFEST commit, and after the
// commit. Nothing synced is lost, and the file is a blob file exactly when
// the MANIFEST says so.
TEST_F(DBBlobDirectWriteV2PromotionTest, CrashDuringPromotion) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  // Before `fault_env` goes.
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = fault_env.get();
  options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
  // A crashed process does not resume.
  options.max_bgerror_resume_count = 0;
  for (const std::string sync_point :
       {"DBImpl::SyncClosedWals:Start", "FlushJob::InstallResults",
        "DBImpl::FlushMemTableToOutputFile:Finish"}) {
    SCOPED_TRACE(sync_point);
    DestroyAndReopen(options);
    std::map<std::string, std::string> synced;
    std::map<std::string, std::string> unsynced;
    Random rnd(31);
    for (int i = 0; i < 10; ++i) {
      const std::string key = "k" + std::to_string(i);
      const std::string value = rnd.RandomString(150 + i);
      WriteOptions write_options;
      write_options.sync = i == 4;
      ASSERT_OK(db_->Put(write_options, key, value));
      (i <= 4 ? synced : unsynced)[key] = value;
    }
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

    // Nothing reaches the file system from the crash point on. It comes back
    // for closing the files, which leaves unsynced data for
    // DropUnsyncedFileData() but syncs nothing.
    SyncPoint::GetInstance()->SetCallBack(
        sync_point, [&](void*) { fault_fs->SetFilesystemActive(false); });
    SyncPoint::GetInstance()->EnableProcessing();
    // Fails at the first two points, before the commit, with the inactive
    // file system's error (Corruption, "Not active").
    const Status flush_status = Flush();
    const Status wait_status = dbfull()->TEST_WaitForBackgroundWork();
    if (sync_point == "DBImpl::FlushMemTableToOutputFile:Finish") {
      ASSERT_OK(flush_status);
      ASSERT_OK(wait_status);
    } else {
      ASSERT_EQ(flush_status.code(), Status::Code::kCorruption)
          << flush_status.ToString();
      ASSERT_EQ(wait_status.code(), Status::Code::kCorruption)
          << wait_status.ToString();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs->SetFilesystemActive(true);
    Close();
    ASSERT_OK(fault_fs->DropUnsyncedFileData());

    Reopen(options);
    const bool synced_before_crash =
        sync_point != "DBImpl::SyncClosedWals:Start";
    for (const auto& [key, value] : synced) {
      ASSERT_EQ(Get(key), value) << key;
    }
    // Before the sync the unsynced writes may be lost, but only as a suffix.
    // (The failed sync keeps the file system from dropping them here.)
    bool lost = false;
    for (const auto& [key, value] : unsynced) {
      const std::string result = Get(key);
      if (synced_before_crash || !lost) {
        lost = result == "NOT_FOUND";
        if (!lost || synced_before_crash) {
          ASSERT_EQ(result, value) << key;
        }
      } else {
        ASSERT_EQ(result, "NOT_FOUND") << key;
      }
    }
    // Promoted by the flush that committed, or by the recovery flush of the
    // replayed file. Either way a blob file now, so a reopen does not replay
    // it again.
    ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
    ASSERT_EQ(BlogReferences(blog_number), 1);
    Reopen(options);
    ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
    for (const auto& [key, value] : synced) {
      ASSERT_EQ(Get(key), value) << key;
    }
  }
}

// Records the files synced by path (FileSystem::SyncFile()) and the
// directories synced. Refuses to reopen WALs for writing, as some file
// systems do.
class SyncRecordingFS : public FileSystemWrapper {
 public:
  explicit SyncRecordingFS(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}
  static const char* kClassName() { return "SyncRecordingFS"; }
  const char* Name() const override { return kClassName(); }

  IOStatus ReopenWritableFile(const std::string& fname,
                              const FileOptions& options,
                              std::unique_ptr<FSWritableFile>* result,
                              IODebugContext* dbg) override {
    uint64_t number = 0;
    FileType type = kTempFile;
    if (ParseFileName(fname.substr(fname.rfind('/') + 1), &number, &type) &&
        type == kWalFile) {
      return IOStatus::NotSupported("WALs are not reopened for writing");
    }
    return target()->ReopenWritableFile(fname, options, result, dbg);
  }

  IOStatus SyncFile(const std::string& fname, const FileOptions& file_opts,
                    const IOOptions& io_opts, bool use_fsync,
                    IODebugContext* dbg) override {
    IOStatus s = target()->SyncFile(fname, file_opts, io_opts, use_fsync, dbg);
    Record(s, fname);
    return s;
  }

  IOStatus NewDirectory(const std::string& name, const IOOptions& options,
                        std::unique_ptr<FSDirectory>* result,
                        IODebugContext* dbg) override {
    IOStatus s = target()->NewDirectory(name, options, result, dbg);
    if (s.ok()) {
      result->reset(new RecordingDirectory(std::move(*result), name, this));
    }
    return s;
  }

  bool Synced(const std::string& fname) {
    std::lock_guard<std::mutex> lock(mutex_);
    return synced_.count(fname) > 0;
  }
  void Clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    synced_.clear();
  }

 private:
  class RecordingDirectory : public FSDirectoryWrapper {
   public:
    RecordingDirectory(std::unique_ptr<FSDirectory>&& dir, std::string name,
                       SyncRecordingFS* fs)
        : FSDirectoryWrapper(std::move(dir)), name_(std::move(name)), fs_(fs) {}
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      IOStatus s = FSDirectoryWrapper::Fsync(options, dbg);
      fs_->Record(s, name_);
      return s;
    }
    IOStatus FsyncWithDirOptions(
        const IOOptions& options, IODebugContext* dbg,
        const DirFsyncOptions& dir_fsync_options) override {
      IOStatus s = FSDirectoryWrapper::FsyncWithDirOptions(options, dbg,
                                                           dir_fsync_options);
      fs_->Record(s, name_);
      return s;
    }

   private:
    const std::string name_;
    SyncRecordingFS* const fs_;
  };

  void Record(const IOStatus& s, const std::string& name) {
    if (s.ok()) {
      std::lock_guard<std::mutex> lock(mutex_);
      synced_.insert(name);
    }
  }

  std::mutex mutex_;
  std::set<std::string> synced_;
};

// A replayed WAL may hold bytes, and a directory entry, that the crashed
// process never synced. Recovery syncs both, by path (FileSystem::SyncFile(),
// as file systems that do not reopen WALs for writing need), before any
// MANIFEST write can record it as a blob file, whether the recovery flush
// does that or a later flush does, also with a separate wal_dir.
TEST_F(DBBlobDirectWriteV2PromotionTest, ReplayedBlogSyncedBeforePromotion) {
  auto recording_fs = std::make_shared<SyncRecordingFS>(env_->GetFileSystem());
  std::unique_ptr<Env> recording_env(
      new CompositeEnvWrapper(env_, recording_fs));
  Defer close_db([this]() { Close(); });
  for (bool separate_wal_dir : {false, true}) {
    for (bool avoid_flush_during_recovery : {false, true}) {
      SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir) +
                   " avoid_flush_during_recovery=" +
                   std::to_string(avoid_flush_during_recovery));
      Options options = PromotionOptions();
      options.env = recording_env.get();
      options.avoid_flush_during_recovery = avoid_flush_during_recovery;
      const std::string wal_dir = separate_wal_dir ? dbname_ + "_wal" : dbname_;
      if (separate_wal_dir) {
        options.wal_dir = wal_dir;
      }
      DestroyAndReopen(options);
      recording_fs->Clear();
      std::map<std::string, std::string> expected;
      Random rnd(37);
      for (int i = 0; i < 6; ++i) {
        const std::string key = "k" + std::to_string(i);
        expected[key] = rnd.RandomString(200);
        ASSERT_OK(Put(key, expected[key]));
      }
      const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
      const std::string path = LogFileName(wal_dir, blog_number);
      // As after a process crash: nothing synced the file.
      Close();
      ASSERT_FALSE(recording_fs->Synced(path));
      recording_fs->Clear();

      std::atomic<bool> manifest_written{false};
      std::atomic<bool> synced_before_manifest_write{false};
      std::atomic<bool> dir_synced_before_manifest_write{false};
      SyncPoint::GetInstance()->SetCallBack(
          "VersionSet::LogAndApply:WriteManifest", [&](void*) {
            if (!manifest_written.exchange(true)) {
              synced_before_manifest_write = recording_fs->Synced(path);
              dir_synced_before_manifest_write = recording_fs->Synced(wal_dir);
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      Reopen(options);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_TRUE(manifest_written.load());
      ASSERT_TRUE(synced_before_manifest_write.load());
      ASSERT_TRUE(dir_synced_before_manifest_write.load());
      if (avoid_flush_during_recovery) {
        ASSERT_TRUE(BlobFiles(db_->DefaultColumnFamily()).empty());
        ASSERT_OK(Flush());
      }
      std::map<uint64_t, BlobMetaData> files =
          BlobFiles(db_->DefaultColumnFamily());
      ASSERT_EQ(files.count(blog_number), 1);
      ASSERT_EQ(files[blog_number].blob_file_path, wal_dir);
      VerifyContents(db_->DefaultColumnFamily(), expected);
      Close();
      ASSERT_OK(DestroyDB(dbname_, options));
    }
  }
}

// Only an unreferenced WAL is recycled: a promoted one is renamed to a blob
// file when its WAL role ends, and deleted once its last reference goes.
TEST_F(DBBlobDirectWriteV2PromotionTest, RecyclesOnlyUnreferencedBlog) {
  Options options = PromotionOptions();
  options.recycle_log_file_num = 1;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);

  std::map<std::string, std::string> expected;
  expected["large"] = std::string(500, 'l');
  ASSERT_OK(Put("large", expected["large"]));
  const uint64_t promoted = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  // Holds no blob records, so nothing references it once it is obsolete.
  expected["small"] = "s";
  ASSERT_OK(Put("small", expected["small"]));
  const uint64_t unreferenced = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  // The WAL after next reuses the unreferenced one.
  expected["large2"] = std::string(600, 'm');
  ASSERT_OK(Put("large2", expected["large2"]));
  const uint64_t promoted2 = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  BlogFileHeader header;
  ReadRecordTypes(ActiveBlogPath(), &header);
  ASSERT_TRUE(header.is_recycled());
  ASSERT_FALSE(BlogExists(unreferenced));
  ASSERT_TRUE(BlogExists(promoted));
  ASSERT_TRUE(BlogExists(promoted2));

  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, promoted)));
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, promoted2)));

  // Once GC moves their last blobs, the promoted files are retired and
  // deleted, not recycled.
  CompactWithGarbageCollection(db_->DefaultColumnFamily());
  ASSERT_FALSE(BlogRegistered(promoted));
  ASSERT_FALSE(BlogRegistered(promoted2));
  ASSERT_FALSE(BlogExists(promoted));
  ASSERT_FALSE(BlogExists(promoted2));
  expected["large3"] = std::string(700, 'n');
  ASSERT_OK(Put("large3", expected["large3"]));
  ASSERT_OK(Flush());
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A WAL recorded as a blob file is never recycled, also when blob GC moves
// its last blob while another column family still needs it as a WAL, so it
// retires without being renamed: an instance that does not own the files
// (here a read-only one) may have opened it as a blob file, and must not read
// another WAL's bytes through that reader. WALs never recorded are recycled
// (RecycledBlogFile); WALs from before an open never are.
TEST_F(DBBlobDirectWriteV2PromotionTest, RecordedWalNeverRecycled) {
  Options options = PromotionOptions();
  options.recycle_log_file_num = 1;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"b"}, options);
  const std::string value(500, 'l');
  ASSERT_OK(Put(0, "large", value));
  ASSERT_OK(Put(1, "small", "s"));
  const uint64_t recorded = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush(0));
  ASSERT_EQ(BlobFiles(handles_[0]).count(recorded), 1);

  std::unique_ptr<DB> read_only;
  std::vector<ColumnFamilyHandle*> read_only_handles;
  ASSERT_OK(DB::OpenForReadOnly(
      options, dbname_, {{kDefaultColumnFamilyName, options}, {"b", options}},
      &read_only_handles, &read_only));
  std::string result;
  ASSERT_OK(
      read_only->Get(ReadOptions(), read_only_handles[0], "large", &result));
  ASSERT_EQ(result, value);

  // Unreferenced as a blob file, then no longer a WAL of "b": retired.
  CompactWithGarbageCollection(handles_[0]);
  ASSERT_EQ(BlobFiles(handles_[0]).count(recorded), 0);
  ASSERT_OK(Flush(1));
  WaitForPurges();
  EXPECT_FALSE(BlogRegistered(recorded));
  EXPECT_FALSE(BlogExists(recorded));
  // The next WALs are new files, written over nothing the read-only instance
  // reads.
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(Put(1, "next" + std::to_string(i), std::string(4000, 'x')));
    ASSERT_OK(Flush(1));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  }
  result.clear();
  EXPECT_OK(
      read_only->Get(ReadOptions(), read_only_handles[0], "large", &result));
  EXPECT_EQ(result, value);
  for (ColumnFamilyHandle* handle : read_only_handles) {
    ASSERT_OK(read_only->DestroyColumnFamilyHandle(handle));
  }
  ASSERT_OK(read_only->Close());
}

TEST_F(BlogFileRegistryTest, WriterClosedGatesPinForRename) {
  auto make_addition = [](uint64_t file_number, const std::string& identity,
                          uint64_t body_size) {
    BlobFileAddition add(file_number, /*total_blob_count=*/1,
                         /*total_blob_bytes=*/50, /*checksum_method=*/"",
                         /*checksum_value=*/"",
                         /*physical_blob_file_size=*/0, /*schema_version=*/1,
                         identity);
    add.SetBlogWalFile(body_size,
                       /*blob_compression_compatibility_name=*/"");
    return add;
  };

  BlogFileRegistry registry;
  const std::string id10(kBlobFileIdentitySize, 'a');
  BlogFileRegistry::FileInfo info;
  info.schema_version = 1;
  info.file_identity = id10;
  info.logical_body_size = 100;

  // Live WAL: writer is open until MarkWriterClosed().
  registry.AddCreatedBlogFile(10, info);
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(10, id10, 100)));
  ASSERT_TRUE(registry.EndWalRole(10));
  BlogFileRegistry::FileInfo pinned;
  // Cannot pin before writer closes; stays pending.
  ASSERT_FALSE(registry.PinBlogFileForRename(10, &pinned));
  std::vector<uint64_t> pending;
  registry.GetPendingRenames(&pending);
  ASSERT_EQ(pending, std::vector<uint64_t>({10}));
  // Closing the writer reports that a rename is pending, and unblocks pin.
  ASSERT_TRUE(registry.MarkWriterClosed(10));
  // Repeated MarkWriterClosed() is a no-op and returns false.
  ASSERT_FALSE(registry.MarkWriterClosed(10));
  ASSERT_TRUE(registry.PinBlogFileForRename(10, &pinned));
  // A second concurrent pin on the same file is rejected while rename is in
  // progress.
  ASSERT_FALSE(registry.PinBlogFileForRename(10, &pinned));
  // Simulated rename failure: unpinning without MarkRenamed() lets a later
  // caller pin and complete the rename.
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(10));
  ASSERT_TRUE(registry.PinBlogFileForRename(10, &pinned));
  registry.MarkRenamed(10);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(10));
  pending.clear();
  registry.GetPendingRenames(&pending);
  ASSERT_TRUE(pending.empty());

  // Closing the writer BEFORE EndWalRole() returns false (not yet pending),
  // and pinning succeeds immediately once EndWalRole() runs.
  const std::string id15(kBlobFileIdentitySize, 'd');
  BlogFileRegistry::FileInfo info15;
  info15.schema_version = 1;
  info15.file_identity = id15;
  info15.logical_body_size = 150;
  registry.AddCreatedBlogFile(15, info15);
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(15, id15, 150)));
  ASSERT_FALSE(registry.MarkWriterClosed(15));
  ASSERT_TRUE(registry.EndWalRole(15));
  ASSERT_TRUE(registry.PinBlogFileForRename(15, &pinned));
  registry.MarkRenamed(15);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(15));

  // Unknown and unreferenced files return false from MarkWriterClosed().
  ASSERT_FALSE(registry.MarkWriterClosed(999));
  const std::string id18(kBlobFileIdentitySize, 'e');
  BlogFileRegistry::FileInfo info18;
  info18.schema_version = 1;
  info18.file_identity = id18;
  info18.logical_body_size = 180;
  registry.AddCreatedBlogFile(18, info18);
  ASSERT_FALSE(registry.EndWalRole(18));
  ASSERT_FALSE(registry.MarkWriterClosed(18));
  std::vector<BlogFileRegistry::RetiredFile> retired;
  registry.TakeRetiredBlogFiles(&retired);
  ASSERT_EQ(retired.size(), 1U);
  ASSERT_EQ(retired[0].file_number, 18U);
  ASSERT_FALSE(retired[0].renamed);

  // Open-time recovery-flush branch: EndWalRole() drops references 1 -> 0, then
  // RefPromotedBlogFile() re-references it before TakeRetiredBlogFiles(). The
  // file must stay registered and remain in pending_.
  const std::string id25(kBlobFileIdentitySize, 'f');
  BlogFileRegistry::FileInfo info25;
  info25.schema_version = 1;
  info25.file_identity = id25;
  info25.logical_body_size = 250;
  ASSERT_OK(registry.AddReplayedBlogFile(25, info25));
  ASSERT_FALSE(registry.EndWalRole(25));
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(25, id25, 250)));
  retired.clear();
  registry.TakeRetiredBlogFiles(&retired);
  ASSERT_TRUE(retired.empty());
  pending.clear();
  registry.GetPendingRenames(&pending);
  ASSERT_EQ(pending, std::vector<uint64_t>({25}));
  ASSERT_TRUE(registry.PinBlogFileForRename(25, &pinned));
  registry.MarkRenamed(25);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(25));

  // Replayed WAL: no active writer, so pinning succeeds immediately after
  // EndWalRole().
  const std::string id20(kBlobFileIdentitySize, 'b');
  BlogFileRegistry::FileInfo replayed_info;
  replayed_info.schema_version = 1;
  replayed_info.file_identity = id20;
  replayed_info.logical_body_size = 200;
  ASSERT_OK(registry.AddReplayedBlogFile(20, replayed_info));
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(20, id20, 200)));
  ASSERT_TRUE(registry.EndWalRole(20));
  ASSERT_TRUE(registry.PinBlogFileForRename(20, &pinned));
  registry.MarkRenamed(20);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(20));

  // MANIFEST-recovered promoted WAL (no active writer): pin succeeds right
  // away.
  const std::string id30(kBlobFileIdentitySize, 'c');
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(30, id30, 300)));
  ASSERT_TRUE(registry.PinBlogFileForRename(30, &pinned));
  registry.MarkRenamed(30);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(30));
}

TEST_F(BlogFileRegistryTest, GetRenamedBlogFilesReadOnly) {
  auto make_addition = [](uint64_t file_number, const std::string& identity,
                          uint64_t body_size) {
    BlobFileAddition add(file_number, /*total_blob_count=*/1,
                         /*total_blob_bytes=*/50, /*checksum_method=*/"",
                         /*checksum_value=*/"",
                         /*physical_blob_file_size=*/0, /*schema_version=*/1,
                         identity);
    add.SetBlogWalFile(body_size,
                       /*blob_compression_compatibility_name=*/"");
    return add;
  };

  BlogFileRegistry registry;
  BlogFileRegistry::FileInfo info;
  info.schema_version = 1;
  info.logical_body_size = 100;

  // File 10: still kWal (excluded).
  info.file_identity = std::string(kBlobFileIdentitySize, 'a');
  registry.AddCreatedBlogFile(10, info);

  // File 20: kPendingRename, unreferenced/retired (excluded, must stay in
  // files_ and retired_).
  info.file_identity = std::string(kBlobFileIdentitySize, 'b');
  ASSERT_OK(registry.AddReplayedBlogFile(20, info));
  ASSERT_FALSE(registry.EndWalRole(20));

  // File 30: kBlobOnly, still referenced (included).
  const std::string id30(kBlobFileIdentitySize, 'c');
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(30, id30, 300)));
  BlogFileRegistry::FileInfo pinned;
  ASSERT_TRUE(registry.PinBlogFileForRename(30, &pinned));
  registry.MarkRenamed(30);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(30));

  // File 40: kBlobOnly, retired (included, and must stay in files_ / retired_).
  const std::string id40(kBlobFileIdentitySize, 'd');
  ASSERT_OK(registry.RefPromotedBlogFile(make_addition(40, id40, 400)));
  ASSERT_TRUE(registry.PinBlogFileForRename(40, &pinned));
  registry.MarkRenamed(40);
  ASSERT_TRUE(registry.UnpinBlogFileAfterRename(40));
  ASSERT_FALSE(registry.UnrefBlogFile(40));

  std::vector<uint64_t> renamed = registry.GetRenamedBlogFiles();
  std::sort(renamed.begin(), renamed.end());
  ASSERT_EQ(renamed, std::vector<uint64_t>({30, 40}));

  // GetRenamedBlogFiles() is read-only: entries remain registered and retired_
  // is not consumed.
  ASSERT_TRUE(registry.IsBlogFile(20));
  ASSERT_TRUE(registry.IsBlogFile(40));
  std::vector<BlogFileRegistry::RetiredFile> retired;
  registry.TakeRetiredBlogFiles(&retired);
  std::sort(retired.begin(), retired.end(),
            [](const BlogFileRegistry::RetiredFile& a,
               const BlogFileRegistry::RetiredFile& b) {
              return a.file_number < b.file_number;
            });
  ASSERT_EQ(retired.size(), 2U);
  ASSERT_EQ(retired[0].file_number, 20U);
  ASSERT_FALSE(retired[0].renamed);
  ASSERT_EQ(retired[1].file_number, 40U);
  ASSERT_TRUE(retired[1].renamed);
}

// With file deletions disabled, a promoted blog WAL that nothing else
// references stays (as a live WAL) until they are enabled again.
TEST_F(DBBlobDirectWriteV2PromotionTest, DisableFileDeletionsAroundPromotion) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);

  const std::string value(500, 'v');
  ASSERT_OK(Put("k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  CompactWithGarbageCollection(db_->DefaultColumnFamily());
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 0);
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_TRUE(BlogRegistered(blog_number));
  ASSERT_EQ(Get("k"), value);

  ASSERT_OK(db_->EnableFileDeletions());
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_FALSE(BlogRegistered(blog_number));
  ASSERT_EQ(Get("k"), value);
}

// A promoted blog WAL needs no footer: missing or torn, the file opens and
// reads, as long as its body is whole.
TEST_F(DBBlobDirectWriteV2PromotionTest, MissingOrTornFooter) {
  Options options = PromotionOptions();
  for (int footer_bytes_kept : {0, 7}) {
    SCOPED_TRACE("footer_bytes_kept=" + std::to_string(footer_bytes_kept));
    DestroyAndReopen(options);
    std::map<std::string, std::string> expected;
    for (int i = 0; i < 4; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[key] = std::string(200 + i, static_cast<char>('a' + i));
      ASSERT_OK(Put(key, expected[key]));
    }
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    // A clean close writes the active WAL's footer; the recovery flush then
    // promotes the file with it, and the open renames it.
    Reopen(options);
    const std::string path = BlobFileName(dbname_, blog_number);
    std::map<uint64_t, BlobMetaData> files =
        BlobFiles(db_->DefaultColumnFamily());
    ASSERT_EQ(files.count(blog_number), 1);
    const uint64_t body_size = files[blog_number].blob_file_size;
    uint64_t file_size = 0;
    ASSERT_OK(env_->GetFileSize(path, &file_size));
    ASSERT_GT(file_size, body_size + footer_bytes_kept);
    Close();

    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(env_->GetFileSystem()->ReopenWritableFile(path, FileOptions(),
                                                        &file, nullptr));
    ASSERT_OK(
        file->Truncate(body_size + footer_bytes_kept, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
    Reopen(options);
    VerifyContents(db_->DefaultColumnFamily(), expected);

    // Shorter than the body: the reader refuses it.
    Close();
    ASSERT_OK(env_->GetFileSystem()->ReopenWritableFile(path, FileOptions(),
                                                        &file, nullptr));
    ASSERT_OK(file->Truncate(body_size - 1, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
    Reopen(options);
    std::string value;
    const Status s = db_->Get(ReadOptions(), "k0", &value);
    ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
  }
}

// A promoted WAL counts toward the SstFileManager's space usage from when it
// is renamed to a blob file, at the end of its WAL role, until it is retired,
// the same way before and after a reopen. While still a WAL (here, of column
// family "b") it is not charged.
TEST_F(DBBlobDirectWriteV2PromotionTest, SstFileManagerTracksPromotedBlog) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.avoid_flush_during_recovery = true;
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"b"}, options);

  ASSERT_OK(Put(0, "k", std::string(500, 'v')));
  ASSERT_OK(Put(1, "b_key", "b"));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  const std::string log_path = LogFileName(dbname_, blog_number);
  const std::string blob_path = BlobFileName(dbname_, blog_number);
  ASSERT_OK(Flush(0));
  WaitForPurges();
  ASSERT_EQ(BlobFiles(handles_[0]).count(blog_number), 1);
  auto charged = [&](const std::string& path) {
    return options.sst_file_manager->GetTrackedFiles().count(path);
  };
  ASSERT_EQ(charged(log_path), 0);
  ASSERT_EQ(charged(blob_path), 0);
  // A fresh SstFileManager on reopen: the same.
  options.sst_file_manager.reset(NewSstFileManager(env_));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
  ASSERT_EQ(charged(log_path), 0);
  ASSERT_EQ(charged(blob_path), 0);

  ASSERT_OK(Flush(1));
  WaitForPurges();
  ASSERT_OK(env_->FileExists(blob_path));
  ASSERT_EQ(charged(log_path), 0);
  ASSERT_EQ(options.sst_file_manager->GetTrackedFiles()[blob_path],
            BlobFiles(handles_[0])[blog_number].blob_file_size);
  options.sst_file_manager.reset(NewSstFileManager(env_));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
  ASSERT_EQ(options.sst_file_manager->GetTrackedFiles()[blob_path],
            BlobFiles(handles_[0])[blog_number].blob_file_size);

  CompactWithGarbageCollection(handles_[0]);
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_EQ(charged(blob_path), 0);
}

// The tests below tell whether a flush thread holds the DB mutex from its
// perf context, which builds without perf context (NPERF_CONTEXT) do not
// measure.
#ifndef NPERF_CONTEXT

// Counts the per-file steps of flushes: in all, and those run while the
// thread running them holds the DB mutex, so other threads holding it do not
// count. A flush thread holds it if it locked it since it last unlocked it:
// with time measurement on, each DB mutex lock adds to the thread's
// PerfContext::db_mutex_lock_nanos, and each unlock runs the existing
// unlock sync point.
class FlushStepCounter {
 public:
  static constexpr const char* kPrepare =
      "FlushJob::PrepareMeteredBlobFiles:File";
  static constexpr const char* kRecord =
      "BlogFileRegistry::RefPromotedBlogFile";
  static constexpr const char* kSwitch =
      "VersionSet::SwitchCurrentBlogWalBlobFiles:File";
  static constexpr const char* kPin = "BlogFileRegistry::RefBlogFiles:Lookup";
  // Runs a preparation step, calling `count` to count it.
  using PrepareHook = std::function<void(const std::function<void()>& count)>;

  explicit FlushStepCounter(InstrumentedMutex* db_mutex)
      : db_mutex_(db_mutex) {}

  // Sets the sync point callbacks; `prepare_hook` may be empty. Wait for
  // background work before disabling them, so each flush thread's perf
  // level is restored.
  void Install(const PrepareHook& prepare_hook) {
    SyncPoint* const sync_point = SyncPoint::GetInstance();
    // Before the flush thread first locks the DB mutex, and after its last
    // step.
    sync_point->SetCallBack("DBImpl::BackgroundCallFlush:start",
                            [this](void*) { StartTracking(); });
    sync_point->SetCallBack("DBImpl::BackgroundCallFlush:ContextCleanedUp",
                            [this](void*) { StopTracking(); });
    sync_point->SetCallBack("InstrumentedMutex::Unlock:AfterUnlock",
                            [this](void* arg) {
                              if (arg == db_mutex_) {
                                NoteUnlock();
                              }
                            });
    sync_point->SetCallBack(kPrepare, [this, prepare_hook](void*) {
      const std::function<void()> count = [this]() { Count(kPrepare); };
      if (prepare_hook) {
        prepare_hook(count);
      } else {
        count();
      }
    });
    for (const char* step : {kRecord, kSwitch, kPin}) {
      sync_point->SetCallBack(step, [this, step](void*) { Count(step); });
    }
  }

  bool HeldByThisThread() {
    std::lock_guard<std::mutex> lock(mutex_);
    return HeldByThisThreadLocked();
  }
  std::map<std::string, int> Steps() {
    std::lock_guard<std::mutex> lock(mutex_);
    return steps_;
  }
  std::map<std::string, int> StepsUnderMutex() {
    std::lock_guard<std::mutex> lock(mutex_);
    return steps_under_mutex_;
  }
  // `files` steps of each kind, all of them under the DB mutex but the
  // preparation. Counts the steps done under the mutex with
  // `only_under_mutex`, otherwise all steps.
  static std::map<std::string, int> Expected(int files, bool only_under_mutex) {
    return {{kPrepare, only_under_mutex ? 0 : files},
            {kRecord, files},
            {kSwitch, files},
            {kPin, files}};
  }

 private:
  struct Tracked {
    PerfLevel previous_level;
    // db_mutex_lock_nanos at the thread's last unlock (or start).
    uint64_t lock_nanos_at_unlock;
  };

  void StartTracking() {
    const PerfLevel previous_level = GetPerfLevel();
    SetPerfLevel(PerfLevel::kEnableTime);
    std::lock_guard<std::mutex> lock(mutex_);
    tracked_[std::this_thread::get_id()] = {
        previous_level, get_perf_context()->db_mutex_lock_nanos};
  }
  void StopTracking() {
    std::lock_guard<std::mutex> lock(mutex_);
    const std::map<std::thread::id, Tracked>::iterator it =
        tracked_.find(std::this_thread::get_id());
    if (it != tracked_.end()) {
      SetPerfLevel(it->second.previous_level);
      tracked_.erase(it);
    }
  }
  void NoteUnlock() {
    std::lock_guard<std::mutex> lock(mutex_);
    const std::map<std::thread::id, Tracked>::iterator it =
        tracked_.find(std::this_thread::get_id());
    if (it != tracked_.end()) {
      it->second.lock_nanos_at_unlock = get_perf_context()->db_mutex_lock_nanos;
    }
  }
  bool HeldByThisThreadLocked() {
    const std::map<std::thread::id, Tracked>::const_iterator it =
        tracked_.find(std::this_thread::get_id());
    return it != tracked_.end() && get_perf_context()->db_mutex_lock_nanos >
                                       it->second.lock_nanos_at_unlock;
  }
  void Count(const std::string& step) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++steps_[step];
    steps_under_mutex_[step] += HeldByThisThreadLocked() ? 1 : 0;
  }

  InstrumentedMutex* const db_mutex_;
  std::mutex mutex_;
  std::map<std::thread::id, Tracked> tracked_;
  std::map<std::string, int> steps_;
  std::map<std::string, int> steps_under_mutex_;
};

// The number of files each flush below records.
static constexpr int kFlushFiles = 4;

// Under the DB mutex, a flush does upstream's own work (including its walk
// over the new Version's files) plus, for BDWv2, constant work per file that
// walk already visits and per file the flush records. No work grows with
// registered files outside the Version. A flush recording kFlushFiles files
// records and pins each of them once under the mutex and prepares their
// records without it; making its Version current takes at most one step per
// WAL-backed blob file of that Version, so files that another column family
// recorded add none.
TEST_F(DBBlobDirectWriteV2PromotionTest, FlushPerFileWorkUnderMutexIsBounded) {
  const std::string value(200, 'x');
  // The steps other than making the Version current.
  auto without_switch = [](std::map<std::string, int> steps) {
    steps.erase(FlushStepCounter::kSwitch);
    return steps;
  };
  struct Case {
    int earlier;
    // The column family recording the earlier files: 1, the one flushed, or
    // 3, another one.
    int earlier_cf;
  };
  for (const Case& c : {Case{0, 1}, Case{16, 1}, Case{16, 3}}) {
    SCOPED_TRACE("earlier=" + std::to_string(c.earlier) +
                 " earlier_cf=" + std::to_string(c.earlier_cf));
    Options options = PromotionOptions();
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"cold", "hot", "other"}, options);
    for (int i = 0; i < c.earlier; ++i) {
      ASSERT_OK(Put(c.earlier_cf, "earlier" + std::to_string(i), value));
      ASSERT_OK(Flush(c.earlier_cf));
    }
    for (int i = 0; i < kFlushFiles; ++i) {
      ASSERT_OK(Put(1, "cold" + std::to_string(i), value));
      ASSERT_OK(Put(2, "hot" + std::to_string(i), "h"));
      ASSERT_OK(Flush(2));
    }
    FlushStepCounter counter(dbfull()->TEST_Mutex());
    counter.Install(nullptr);
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Flush(1));
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    const int version_files =
        c.earlier_cf == 1 ? c.earlier + kFlushFiles : kFlushFiles;
    ASSERT_EQ(BlobFiles(handles_[1]).size(),
              static_cast<size_t>(version_files));
    ASSERT_EQ(BlobFiles(handles_[3]).size(),
              static_cast<size_t>(c.earlier_cf == 3 ? c.earlier : 0));
    std::map<std::string, int> under_mutex = counter.StepsUnderMutex();
    const int switched = under_mutex[FlushStepCounter::kSwitch];
    ASSERT_EQ(
        without_switch(under_mutex),
        without_switch(FlushStepCounter::Expected(kFlushFiles,
                                                  /*only_under_mutex=*/true)));
    ASSERT_EQ(without_switch(counter.Steps()),
              without_switch(FlushStepCounter::Expected(
                  kFlushFiles, /*only_under_mutex=*/false)));
    ASSERT_GE(switched, kFlushFiles);
    ASSERT_LE(switched, version_files);
    for (int i = 0; i < kFlushFiles; ++i) {
      ASSERT_EQ(Get(1, "cold" + std::to_string(i)), value);
    }
  }
}

// Another thread holds the DB mutex during each preparation step, which still
// counts as done without it: only the flush thread's own holding counts.
TEST_F(DBBlobDirectWriteV2PromotionTest, FlushMutexOracleWithCompetingOwner) {
  const std::string value(200, 'x');
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"cold", "hot"}, options);
  for (int i = 0; i < kFlushFiles; ++i) {
    ASSERT_OK(Put(1, "cold" + std::to_string(i), value));
    ASSERT_OK(Put(2, "hot" + std::to_string(i), "h"));
    ASSERT_OK(Flush(2));
  }
  FlushStepCounter counter(dbfull()->TEST_Mutex());
  int competed = 0;
  counter.Install([&](const std::function<void()>& count) {
    if (counter.HeldByThisThread()) {
      // Another thread would wait for the flush; the count fails the test.
      count();
      return;
    }
    std::mutex gate;
    std::condition_variable cv;
    bool acquired = false;
    bool release = false;
    std::thread owner([&]() {
      dbfull()->TEST_Mutex()->Lock();
      std::unique_lock<std::mutex> lock(gate);
      acquired = true;
      cv.notify_all();
      cv.wait(lock, [&]() { return release; });
      dbfull()->TEST_Mutex()->Unlock();
    });
    {
      std::unique_lock<std::mutex> lock(gate);
      cv.wait(lock, [&]() { return acquired; });
    }
    count();
    {
      std::lock_guard<std::mutex> lock(gate);
      release = true;
      cv.notify_all();
    }
    owner.join();
    ++competed;
  });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush(1));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(competed, kFlushFiles);
  ASSERT_EQ(counter.StepsUnderMutex(),
            FlushStepCounter::Expected(kFlushFiles, /*only_under_mutex=*/true));
  for (int i = 0; i < kFlushFiles; ++i) {
    ASSERT_EQ(Get(1, "cold" + std::to_string(i)), value);
  }
}

// A flush whose memtables already hold their references, from an attempt
// that took them and then failed (its MANIFEST write, or, with atomic flush,
// another column family's table build), retries with the same constant work
// per file under the DB mutex: the references it holds are looked up in a
// hash set, once per file.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       FlushRetryPerFileWorkUnderMutexIsBounded) {
  constexpr int kFiles = 16;
  const std::string value(200, 'v');
  const std::shared_ptr<FaultInjectionTestFS> fault_fs =
      std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  // Before `fault_env` goes.
  Defer close_db([this]() { Close(); });
  for (bool atomic_flush : {false, true}) {
    SCOPED_TRACE("atomic_flush=" + std::to_string(atomic_flush));
    Options options = PromotionOptions();
    options.env = fault_env.get();
    options.atomic_flush = atomic_flush;
    options.max_bgerror_resume_count = 0;
    options.max_write_buffer_number = 64;
    options.max_total_wal_size = uint64_t{1} << 40;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"rotating"}, options);
    ColumnFamilyData* const rotating =
        static_cast_with_check<ColumnFamilyHandleImpl>(handles_[1])->cfd();
    // One memtable of "default" references kFiles WALs.
    std::vector<uint64_t> wals;
    for (int i = 0; i < kFiles; ++i) {
      ASSERT_OK(Put(0, "blob" + std::to_string(i), value));
      wals.push_back(dbfull()->TEST_LogfileNumber());
      ASSERT_OK(Put(1, "inline" + std::to_string(i), "i"));
      if (i + 1 < kFiles) {
        ASSERT_OK(dbfull()->TEST_SwitchMemtable(rotating));
      }
    }
    IOStatus error = IOStatus::IOError("injected");
    error.SetRetryable(true);
    std::atomic<int> builds{0};
    if (atomic_flush) {
      SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [&](void*) {
        if (builds.fetch_add(1) == 1) {
          fault_fs->SetFilesystemActive(false, error);
        }
      });
    } else {
      SyncPoint::GetInstance()->SetCallBack(
          "FlushJob::InstallResults",
          [&](void*) { fault_fs->SetFilesystemActive(false, error); });
    }
    SyncPoint::GetInstance()->EnableProcessing();
    const Status failed = atomic_flush
                              ? dbfull()->Flush(FlushOptions(), handles_)
                              : dbfull()->Flush(FlushOptions(), handles_[0]);
    fault_fs->SetFilesystemActive(true);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(failed.code(), Status::Code::kIOError) << failed.ToString();
    // The WAL's reference and the failed attempt's.
    for (uint64_t wal : wals) {
      ASSERT_EQ(BlogReferences(wal), 2) << wal;
    }

    FlushStepCounter counter(dbfull()->TEST_Mutex());
    counter.Install(nullptr);
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(dbfull()->Resume());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(counter.StepsUnderMutex(),
              FlushStepCounter::Expected(kFiles, /*only_under_mutex=*/true));
    ASSERT_EQ(BlobFiles(handles_[0]).size(), static_cast<size_t>(kFiles));
    for (int i = 0; i < kFiles; ++i) {
      ASSERT_EQ(Get(0, "blob" + std::to_string(i)), value);
    }
  }
}

// Renames stay pending after rename errors. A flush of another column family
// collects them for its purge without the DB mutex, so it does no work under
// the mutex for files outside its Version, and a purge after the renames can
// succeed again renames them.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       OtherColumnFamilyFlushCollectsPendingRenamesWithoutMutex) {
  const std::shared_ptr<BlogRenameFailingFS> fs =
      std::make_shared<BlogRenameFailingFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  // Before `fs_env` goes.
  Defer close_db([this]() { Close(); });
  for (int files : {4, 8}) {
    SCOPED_TRACE("files=" + std::to_string(files));
    Options options = PromotionOptions();
    options.env = fs_env.get();
    options.disable_auto_compactions = true;
    // No full scan during the test.
    options.delete_obsolete_files_period_micros = 3600000000ULL;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"b"}, options);
    ASSERT_OK(db_->SetOptions(handles_[0], {{"enable_blob_files", "false"}}));
    ASSERT_OK(Put(0, "initial", "inline"));
    ASSERT_OK(Flush(0));
    WaitForPurges();
    fs->fail = true;
    for (int i = 0; i < files; ++i) {
      ASSERT_OK(Put(1, "blob" + std::to_string(i), std::string(500, 'v')));
      ASSERT_OK(Flush(1));
      WaitForPurges();
    }
    const std::map<uint64_t, BlobMetaData> pending = BlobFiles(handles_[1]);
    ASSERT_EQ(pending.size(), static_cast<size_t>(files));
    for (const auto& [number, meta] : pending) {
      ASSERT_OK(env_->FileExists(LogFileName(dbname_, number)));
    }
    ASSERT_TRUE(BlobFiles(handles_[0]).empty());

    ASSERT_OK(Put(0, "measured", "inline"));
    FlushStepCounter counter(dbfull()->TEST_Mutex());
    counter.Install(nullptr);
    std::atomic<int> visits{0};
    std::atomic<int> visits_under_mutex{0};
    SyncPoint::GetInstance()->SetCallBack(
        "BlogFileRegistry::GetPendingRenames:File", [&](void* arg) {
          if (pending.count(*static_cast<uint64_t*>(arg)) != 0) {
            ++visits;
            visits_under_mutex += counter.HeldByThisThread() ? 1 : 0;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(Flush(0));
    WaitForPurges();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // Collected by the flush's purge, outside the DB mutex.
    ASSERT_EQ(visits.load(), files);
    ASSERT_EQ(visits_under_mutex.load(), 0);

    fs->fail = false;
    ASSERT_OK(Put(0, "after", "inline"));
    ASSERT_OK(Flush(0));
    WaitForPurges();
    for (const auto& [number, meta] : pending) {
      ASSERT_TRUE(env_->FileExists(LogFileName(dbname_, number)).IsNotFound());
      ASSERT_OK(env_->FileExists(BlobFileName(dbname_, number)));
    }
    for (int i = 0; i < files; ++i) {
      ASSERT_EQ(Get(1, "blob" + std::to_string(i)), std::string(500, 'v'));
    }
  }
}
#endif  // !NPERF_CONTEXT

// The rename that charges a promoted WAL to the SstFileManager also checks
// max_allowed_space, as a flush does after adding its files: once the WAL
// crosses it, the background error is SpaceLimit and writes fail.
TEST_F(DBBlobDirectWriteV2PromotionTest, PromotedWalEnforcesSpaceLimit) {
  Options options = PromotionOptions();
  std::shared_ptr<SstFileManager> manager(NewSstFileManager(env_));
  constexpr uint64_t kMaxAllowedSpace = 32 << 10;
  manager->SetMaxAllowedSpaceUsage(kMaxAllowedSpace);
  options.sst_file_manager = manager;
  DestroyAndReopen(options);
  ASSERT_OK(Put("large", std::string(64 << 10, 'v')));
  // The flush's own check passes (its SST is small); the purge after it
  // renames the WAL, possibly while Flush() still waits.
  // Waiting returns the background error, once set.
  for (const Status& s : {Flush(), dbfull()->TEST_WaitForBackgroundWork(),
                          dbfull()->TEST_WaitForPurge()}) {
    if (!s.ok()) {
      ASSERT_EQ(s.subcode(), Status::SubCode::kSpaceLimit) << s.ToString();
    }
  }
  ASSERT_GT(manager->GetTotalSize(), kMaxAllowedSpace);
  const Status bg_error = dbfull()->TEST_GetBGError();
  ASSERT_EQ(bg_error.subcode(), Status::SubCode::kSpaceLimit)
      << bg_error.ToString();
  const Status s = Put("after_limit", "small");
  ASSERT_EQ(s.subcode(), Status::SubCode::kSpaceLimit) << s.ToString();
}

// With the option off, a memtable replayed from a blog WAL may hold blob
// indexes into it; MemPurge would keep those in memtables no reference
// covers, so that memtable is flushed normally. Once it is flushed, flush and
// MemPurge behave as for a DB that never used the option, although the DB
// still has blob files that were WALs.
TEST_F(DBBlobDirectWriteV2PromotionTest, NoMemPurgeWithBlogBlobIndexes) {
  for (bool used_option : {false, true}) {
    SCOPED_TRACE("used_option=" + std::to_string(used_option));
    Options options = PromotionOptions();
    options.blob_direct_write_v2 = used_option;
    DestroyAndReopen(options);
    std::map<std::string, std::string> expected;
    expected["promoted"] = std::string(500, 'p');
    ASSERT_OK(Put("promoted", expected["promoted"]));
    ASSERT_OK(Flush());
    expected["large"] = std::string(500, 'l');
    ASSERT_OK(Put("large", expected["large"]));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

    options.blob_direct_write_v2 = false;
    options.avoid_flush_during_recovery = true;
    options.experimental_mempurge_threshold = 10.0;
    options.write_buffer_size = 1 << 20;
    Reopen(options);
    ColumnFamilyData* const cfd =
        static_cast_with_check<ColumnFamilyHandleImpl>(
            db_->DefaultColumnFamily())
            ->cfd();
    ASSERT_EQ(cfd->mem()->ReferencesBlogFiles(), used_option);
    // For each flush that wrote an SST, whether its memtables reference blog
    // WAL files.
    std::mutex mutex;
    std::vector<bool> flushed;
    std::atomic<int> mempurges{0};
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::WriteLevel0Table", [&](void* arg) {
          const auto* mems = static_cast<autovector<ReadOnlyMemTable*>*>(arg);
          bool references = false;
          for (ReadOnlyMemTable* mem : *mems) {
            references = references || mem->ReferencesBlogFiles();
          }
          std::lock_guard<std::mutex> lock(mutex);
          flushed.push_back(references);
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::FlushJob:MemPurgeSuccessful",
        [&](void* /*arg*/) { mempurges.fetch_add(1); });
    SyncPoint::GetInstance()->EnableProcessing();
    Random rnd(41);
    for (int i = 0; i < 600; ++i) {
      // Overwritten, which would make MemPurge worthwhile.
      const std::string key = "small" + std::to_string(i % 10);
      expected[key] = rnd.RandomString(10 << 10);
      ASSERT_OK(Put(key, expected[key]));
    }
    // A MemPurge output stays an immutable memtable, so wait for the flush
    // jobs rather than for the memtables to be flushed.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    if (used_option) {
      ASSERT_FALSE(flushed.empty());
      ASSERT_TRUE(flushed[0]);
      ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
    }
    for (size_t i = used_option ? 1 : 0; i < flushed.size(); ++i) {
      ASSERT_FALSE(flushed[i]) << i;
    }
    ASSERT_GT(mempurges.load(), 0);
    ASSERT_FALSE(cfd->mem()->ReferencesBlogFiles());
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
}

// After a WAL write error, the WALs up to the failed one can no longer be
// synced, so the recovery flush cannot record their blobs as blob files: it
// fails, and a reopen recovers what reached the files.
TEST_F(DBBlobDirectWriteV2PromotionTest, WalWriteErrorNeedsReopen) {
  Options options = PromotionOptions();
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);

  const std::string accepted(500, 'a');
  ASSERT_OK(Put("accepted", accepted));
  const uint64_t failed_wal = dbfull()->TEST_LogfileNumber();
  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError("injected file-scoped WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status write_status = Put("failed", std::string(400, 'x'));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected.load());
  ASSERT_EQ(write_status.code(), Status::Code::kIOError)
      << write_status.ToString();

  const Status resume_status = dbfull()->Resume();
  ASSERT_EQ(resume_status.code(), Status::Code::kNotSupported)
      << resume_status.ToString();
  ASSERT_TRUE(BlobFiles(db_->DefaultColumnFamily()).empty());
  ASSERT_TRUE(BlogExists(failed_wal));

  Reopen(options);
  ASSERT_EQ(Get("accepted"), accepted);
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(failed_wal), 1);
}

// A WAL write error leaves Resume() working when the
// memtables hold no blob value that the recovery flush would record from a
// quarantined WAL: inline values only (with or without the option or blob
// files, as without the option), or a separated value the flush drops.
TEST_F(DBBlobDirectWriteV2PromotionTest,
       WalWriteErrorWithoutQuarantinedBlobResumes) {
  struct Case {
    bool blob_direct_write_v2;
    bool enable_blob_files;
    bool shadowed_blob;
  };
  for (const Case& c : {Case{false, false, false}, Case{false, true, false},
                        Case{true, false, false}, Case{true, true, false},
                        Case{true, true, true}}) {
    SCOPED_TRACE(
        "blob_direct_write_v2=" + std::to_string(c.blob_direct_write_v2) +
        " enable_blob_files=" + std::to_string(c.enable_blob_files) +
        " shadowed_blob=" + std::to_string(c.shadowed_blob));
    Options options = PromotionOptions();
    options.blob_direct_write_v2 = c.blob_direct_write_v2;
    options.enable_blob_files = c.enable_blob_files;
    options.min_blob_size = c.shadowed_blob ? kMinBlobSize : 1 << 20;
    options.max_bgerror_resume_count = 0;
    DestroyAndReopen(options);

    if (c.shadowed_blob) {
      ASSERT_OK(Put("accepted", std::string(500, 'b')));
    }
    ASSERT_OK(Put("accepted", "accepted-inline"));
    std::atomic<bool> injected{false};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
          if (!injected.exchange(true)) {
            IOStatus error =
                IOStatus::IOError("injected file-scoped WAL error");
            error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
            error.SetRetryable(true);
            *static_cast<IOStatus*>(arg) = error;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    const Status write_status = Put("failed", "failed-inline");
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(injected.load());
    ASSERT_EQ(write_status.code(), Status::Code::kIOError)
        << write_status.ToString();

    ASSERT_OK(dbfull()->Resume());
    ASSERT_OK(Put("after", "a"));
    ASSERT_EQ(Get("accepted"), "accepted-inline");
    Reopen(options);
    ASSERT_EQ(Get("accepted"), "accepted-inline");
    ASSERT_EQ(Get("after"), "a");
  }
}

// A blob file missing at DB::Open. Opening the DB or a read-only DB does not
// check blob files: the open succeeds and reads of the file fail. A blog WAL
// recorded as a blob file behaves the same as a blob file written by flush.
TEST_F(DBBlobDirectWriteV2PromotionTest, MissingBlobFileAtOpen) {
  const auto read = [](DB* db) {
    std::string value;
    const Status missing = db->Get(ReadOptions(), "k", &value);
    const Status inline_value = db->Get(ReadOptions(), "k2", &value);
    return " read " + std::to_string(missing.code()) + "/" +
           std::to_string(missing.subcode()) + " " +
           (inline_value.ok() ? value : inline_value.ToString());
  };
  std::string outcome[2];
  for (bool v2 : {false, true}) {
    SCOPED_TRACE("v2=" + std::to_string(v2));
    Options options = PromotionOptions();
    options.blob_direct_write_v2 = v2;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", std::string(600, 'v')));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    ASSERT_OK(Put("k2", "v2"));
    ASSERT_OK(Flush());
    WaitForPurges();
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    ASSERT_EQ(meta.blob_files.size(), 1u);
    const uint64_t number = meta.blob_files[0].blob_file_number;
    ASSERT_EQ(number == blog_number, v2);
    Close();
    ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, number)));

    ASSERT_OK(TryReopen(options));
    outcome[v2] += "open" + read(db_.get());
    Close();
    ASSERT_OK(ReadOnlyReopen(options));
    outcome[v2] += " read-only open" + read(db_.get());
    Close();
  }
  ASSERT_EQ(outcome[1], outcome[0]);
  // The read of the missing file fails with IOError.
  ASSERT_NE(
      outcome[0].find(" read " + std::to_string(Status::Code::kIOError) + "/"),
      std::string::npos)
      << outcome[0];
}

// Atomic flush promotes the shared blog WAL for every column family it flushes,
// in one MANIFEST commit.
TEST_F(DBBlobDirectWriteV2PromotionTest, AtomicFlush) {
  Options options = PromotionOptions();
  options.atomic_flush = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  std::array<std::map<std::string, std::string>, 2> expected;
  for (int cf = 0; cf < 2; ++cf) {
    for (int i = 0; i < 3; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[cf][key] =
          std::string(100 + cf * 10 + i, static_cast<char>('a' + cf));
      ASSERT_OK(Put(cf, key, expected[cf][key]));
    }
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(dbfull()->Flush(FlushOptions(), handles_));
  for (int cf = 0; cf < 2; ++cf) {
    ASSERT_EQ(BlobFiles(handles_[cf])[blog_number].total_blob_count, 3);
    VerifyContents(handles_[cf], expected[cf]);
  }
  ASSERT_EQ(BlogReferences(blog_number), 2);
  ReopenWithColumnFamilies({"default", "one"}, options);
  for (int cf = 0; cf < 2; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// The flush at DB::Open promotes every replayed blog WAL its memtables
// reference, including through flushes in the middle of replay (a small
// write buffer), with each column family's own counts, combined over those
// flushes.
TEST_F(DBBlobDirectWriteV2PromotionTest, RecoveryFlushPromotesReplayedBlogs) {
  Options options = PromotionOptions();
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  std::array<std::map<std::string, std::string>, 2> expected;
  std::map<uint64_t, uint64_t> default_blobs_per_blog;
  Random rnd(43);
  for (int round = 0; round < 3; ++round) {
    for (int i = 0; i < 20; ++i) {
      for (int cf = 0; cf < 2; ++cf) {
        const std::string key = "k" + std::to_string(round * 20 + i);
        expected[cf][key] = rnd.RandomString(1000);
        ASSERT_OK(Put(cf, key, expected[cf][key]));
      }
      ++default_blobs_per_blog[dbfull()->TEST_LogfileNumber()];
      // Inline, with long keys, to fill memtables during replay.
      const std::string filler_key =
          std::string(4000, 'f') + std::to_string(round * 20 + i);
      expected[0][filler_key] = "inline";
      ASSERT_OK(Put(0, filler_key, expected[0][filler_key]));
    }
    // Rotates the WAL; the default column family's memtable spans them all.
    ASSERT_OK(Flush(1));
  }
  ASSERT_EQ(default_blobs_per_blog.size(), 3);
  Close();

  options.avoid_flush_during_recovery = false;
  // Memtables fill up during replay.
  options.write_buffer_size = 64 << 10;
  ReopenWithColumnFamilies({"default", "one"}, options);
  ASSERT_GT(NumTableFilesAtLevel(0, 0), 1);
  std::map<uint64_t, BlobMetaData> files = BlobFiles(handles_[0]);
  ASSERT_EQ(files.size(), default_blobs_per_blog.size());
  for (const auto& [blog_number, blobs] : default_blobs_per_blog) {
    ASSERT_EQ(files[blog_number].total_blob_count, blobs) << blog_number;
    ASSERT_EQ(files[blog_number].total_blob_bytes,
              blobs * ComputeBlogRecordSize(1000, /*compact_eligible=*/true))
        << blog_number;
    ASSERT_EQ(files[blog_number].garbage_blob_count, 0) << blog_number;
    ASSERT_TRUE(
        env_->FileExists(LogFileName(dbname_, blog_number)).IsNotFound())
        << blog_number;
    ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)))
        << blog_number;
  }
  for (int cf = 0; cf < 2; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ReopenWithColumnFamilies({"default", "one"}, options);
  for (int cf = 0; cf < 2; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// Merging operands onto a base value in a blog WAL reads the blob, also in the
// flush at DB::Open, before the replayed file is promoted. The flush writes
// the merge result elsewhere (here a regular blob file), so the base value
// becomes garbage.
TEST_F(DBBlobDirectWriteV2PromotionTest, MergeOntoBlobBaseAtFlush) {
  Options options = PromotionOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  for (bool recovery_flush : {false, true}) {
    SCOPED_TRACE("recovery_flush=" + std::to_string(recovery_flush));
    DestroyAndReopen(options);
    const std::string base(300, 'b');
    ASSERT_OK(Put("merged", base));
    ASSERT_OK(Merge("merged", "op"));
    ASSERT_OK(Put("kept", base));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    if (recovery_flush) {
      Reopen(options);
    } else {
      ASSERT_OK(Flush());
    }
    std::map<uint64_t, BlobMetaData> files =
        BlobFiles(db_->DefaultColumnFamily());
    ASSERT_EQ(files[blog_number].total_blob_count, 2);
    ASSERT_EQ(files[blog_number].garbage_blob_count, 1);
    VerifyContents(db_->DefaultColumnFamily(),
                   {{"kept", base}, {"merged", base + ",op"}});
  }
}

// A failed footer write at close leaves a file promoted before it, or by the
// recovery flush after it, readable.
TEST_F(DBBlobDirectWriteV2PromotionTest, FailedFooterWrite) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = fault_env.get();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  const std::string value(500, 'v');
  ASSERT_OK(Put(0, "k", value));
  ASSERT_OK(Put(1, "k", value));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  // Promoted for "one" while still a live WAL of the default column family.
  ASSERT_OK(Flush(1));
  ASSERT_EQ(BlobFiles(handles_[1]).count(blog_number), 1);
  ASSERT_TRUE(BlogExists(blog_number));

  // Every WAL write of this thread fails from here on: the footers that the
  // close writes.
  fault_fs->SetInjectWriteFaultsOnlyOnWAL(true);
  fault_fs->SetThreadLocalErrorContext(FaultInjectionIOType::kWrite,
                                       /*seed=*/7, /*one_in=*/1,
                                       /*retryable=*/false,
                                       /*has_data_loss=*/false);
  fault_fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
  for (ColumnFamilyHandle* handle : handles_) {
    ASSERT_OK(db_->DestroyColumnFamilyHandle(handle));
  }
  handles_.clear();
  const Status close_status = db_->Close();
  fault_fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
  db_.reset();
  // DB::Close() reports the failed footer write (ClearWriter()), though the
  // DB closed and nothing depends on the footer.
  ASSERT_EQ(close_status.code(), Status::Code::kIOError)
      << close_status.ToString();

  ReopenWithColumnFamilies({"default", "one"}, options);
  ASSERT_EQ(BlobFiles(handles_[0]).count(blog_number), 1);
  ASSERT_EQ(Get(0, "k"), value);
  ASSERT_EQ(Get(1, "k"), value);
}

// A reader cached while the blog WAL was the active WAL saw only part of it.
// After promotion, Version reads through it refresh its size in place, as
// memtable reads do, instead of failing past its stale size.
TEST_F(DBBlobDirectWriteV2PromotionTest, ReaderCachedBeforePromotion) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  const std::string v1(300, 'a');
  const std::string v2(400, 'b');
  ASSERT_OK(Put("k1", v1));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  // Caches a reader that covers only k1.
  ASSERT_EQ(Get("k1"), v1);
  ASSERT_TRUE(ReaderCached(blog_number));
  ASSERT_OK(Put("k2", v2));
  // Keeps the file a WAL, not renamed, after the flush.
  ASSERT_OK(db_->DisableFileDeletions());
  ASSERT_OK(Flush());
  ASSERT_TRUE(ReaderCached(blog_number));

  std::atomic<int> opens{0};
  CountReaderOpens(&opens);
  SyncPoint::GetInstance()->EnableProcessing();
  VerifyContents(db_->DefaultColumnFamily(), {{"k1", v1}, {"k2", v2}});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(opens.load(), 0);
  ASSERT_OK(db_->EnableFileDeletions());
}

// Reads stay correct while writes, flushes (promotion) and blob GC
// compactions (retirement) run concurrently.
TEST_F(DBBlobDirectWriteV2PromotionTest, ConcurrentReadsDuringLifetime) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 0.5;
  options.write_buffer_size = 1 << 20;
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  constexpr int kKeys = 200;
  constexpr int kWriters = 2;
  constexpr int kReaders = 3;
  constexpr int kRoundsPerWriter = 5000;
  // Values are self-describing, so a reader can check any version it sees.
  auto value_for = [](int key, int version) {
    return std::string(100 + (version % 7) * 50,
                       static_cast<char>('a' + key % 26)) +
           ":" + std::to_string(key);
  };
  for (int k = 0; k < kKeys; ++k) {
    ASSERT_OK(Put("key" + std::to_string(k), value_for(k, 0)));
  }
  std::atomic<int> writers_done{0};
  std::atomic<bool> failed{false};
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  std::vector<std::thread> threads;
  threads.reserve(kWriters + kReaders);
  for (int w = 0; w < kWriters; ++w) {
    threads.emplace_back([&, w]() {
      Random rnd(seed + w);
      for (int i = 0; i < kRoundsPerWriter && !failed; ++i) {
        const int k = static_cast<int>(rnd.Uniform(kKeys));
        if (!Put("key" + std::to_string(k), value_for(k, i)).ok()) {
          failed = true;
        }
      }
      writers_done.fetch_add(1);
    });
  }
  for (int r = 0; r < kReaders; ++r) {
    threads.emplace_back([&, r]() {
      Random rnd(seed + kWriters + r);
      while (writers_done.load() < kWriters && !failed) {
        const int k = static_cast<int>(rnd.Uniform(kKeys));
        std::string value;
        const Status s =
            db_->Get(ReadOptions(), "key" + std::to_string(k), &value);
        const std::string suffix = ":" + std::to_string(k);
        if (!s.ok() || value.size() < suffix.size() ||
            value.compare(value.size() - suffix.size(), suffix.size(),
                          suffix) != 0 ||
            value[0] != static_cast<char>('a' + k % 26)) {
          failed = true;
        }
      }
    });
  }
  threads.emplace_back([&]() {
    while (writers_done.load() < kWriters && !failed) {
      if (!Flush().ok() ||
          !db_->CompactRange(CompactRangeOptions(), nullptr, nullptr).ok()) {
        failed = true;
      }
    }
  });
  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_FALSE(failed.load());
  Reopen(options);
  for (int k = 0; k < kKeys; ++k) {
    const std::string value = Get("key" + std::to_string(k));
    ASSERT_EQ(value.substr(value.size() - std::to_string(k).size() - 1),
              ":" + std::to_string(k));
  }
}

// A failed WAL append leaves the writer's view of the blog WAL ahead of the
// file. A later promotion records only what reached the file, which covers
// every published blob.
TEST_F(DBBlobDirectWriteV2PromotionTest, FailedAppendBeforePromotion) {
  auto fault_fs = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
  std::unique_ptr<Env> fault_env(new CompositeEnvWrapper(env_, fault_fs));
  Defer close_db([this]() { Close(); });
  Options options = PromotionOptions();
  options.env = fault_env.get();
  options.max_bgerror_resume_count = 0;
  options.writable_file_max_buffer_size = 32768;
  DestroyAndReopen(options);

  WriteOptions write_options;
  write_options.sync = true;
  const std::string accepted(500, 'a');
  ASSERT_OK(db_->Put(write_options, "accepted", accepted));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  IOStatus append_error = IOStatus::IOError("retryable WAL append error");
  append_error.SetRetryable(true);
  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::Flush:BeforeAppend", [&](void*) {
        if (!injected.exchange(true)) {
          fault_fs->SetFilesystemActive(false, append_error);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status write_status =
      db_->Put(write_options, "failed", std::string(128 << 10, 'x'));
  fault_fs->SetFilesystemActive(true);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected.load());
  ASSERT_EQ(write_status.code(), Status::Code::kIOError)
      << write_status.ToString();

  // Recovery flushes the memtable, promoting the file.
  ASSERT_OK(dbfull()->Resume());
  std::map<uint64_t, BlobMetaData> files =
      BlobFiles(db_->DefaultColumnFamily());
  ASSERT_EQ(files.count(blog_number), 1);
  uint64_t file_size = 0;
  ASSERT_OK(
      env_->GetFileSize(BlogPath(env_, dbname_, blog_number), &file_size));
  ASSERT_LE(files[blog_number].blob_file_size, file_size);
  ASSERT_EQ(Get("accepted"), accepted);
  ASSERT_EQ(Get("failed"), "NOT_FOUND");
  Reopen(options);
  ASSERT_EQ(Get("accepted"), accepted);
  ASSERT_EQ(Get("failed"), "NOT_FOUND");
}

// A column family whose Version is the last to record a promoted blog WAL keeps
// it after the column family is dropped, while its iterators and handle can
// still read it; a full scan does not delete it meanwhile.
TEST_F(DBBlobDirectWriteV2PromotionTest, DroppedColumnFamilyKeepsPromotedBlog) {
  Options options = PromotionOptions();
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  const std::string value0(300, 'a');
  const std::string value1(400, 'b');
  ASSERT_OK(Put(0, "k", value0));
  ASSERT_OK(Put(1, "k", value1));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(BlogReferences(blog_number), 2);
  CompactWithGarbageCollection(handles_[0]);
  ASSERT_EQ(BlobFiles(handles_[0]).count(blog_number), 0);
  // Only "one"'s Version records it now.
  ASSERT_EQ(BlogReferences(blog_number), 1);

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[1]));
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_TRUE(BlogExists(blog_number));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value(), value1);
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_TRUE(BlogExists(blog_number));
  ASSERT_EQ(BlogReferences(blog_number), 1);

  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  handles_.pop_back();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_FALSE(BlogRegistered(blog_number));

  // The MANIFEST records and then drops it; the reopen registers nothing.
  ReopenWithColumnFamilies({kDefaultColumnFamilyName}, options);
  ASSERT_FALSE(BlogRegistered(blog_number));
  ASSERT_EQ(Get("k"), value0);
}

// A failed atomic flush leaves the references its memtables took to be
// released with the memtables, and the retried flush promotes the shared
// blog WAL for every column family once.
TEST_F(DBBlobDirectWriteV2PromotionTest, FailedAtomicFlushThenRetry) {
  Options options = PromotionOptions();
  options.atomic_flush = true;
  options.max_bgerror_resume_count = 0;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one"}, options);
  std::array<std::map<std::string, std::string>, 2> expected;
  for (int cf = 0; cf < 2; ++cf) {
    for (int i = 0; i < 3; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[cf][key] =
          std::string(100 + cf * 10 + i, static_cast<char>('a' + cf));
      ASSERT_OK(Put(cf, key, expected[cf][key]));
    }
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();

  // The second column family's table build fails, after the first one's
  // memtables took their references.
  std::atomic<int> builds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:s", [&](void* arg) {
        if (builds.fetch_add(1) == 1) {
          IOStatus error = IOStatus::IOError("injected");
          error.SetRetryable(true);
          *static_cast<Status*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status flush_status = dbfull()->Flush(FlushOptions(), handles_);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(builds.load(), 2);
  ASSERT_EQ(flush_status.code(), Status::Code::kIOError)
      << flush_status.ToString();
  for (int cf = 0; cf < 2; ++cf) {
    ASSERT_TRUE(BlobFiles(handles_[cf]).empty());
    VerifyContents(handles_[cf], expected[cf]);
  }

  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  for (int cf = 0; cf < 2; ++cf) {
    ASSERT_EQ(BlobFiles(handles_[cf])[blog_number].total_blob_count, 3);
    VerifyContents(handles_[cf], expected[cf]);
  }
  // The Versions' references only.
  ASSERT_EQ(BlogReferences(blog_number), 2);
  for (int cf = 0; cf < 2; ++cf) {
    CompactWithGarbageCollection(handles_[cf]);
  }
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_FALSE(BlogRegistered(blog_number));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "one"}, options);
  for (int cf = 0; cf < 2; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// One flush of several memtables, each written to its own blog WAL, promotes
// each file with the counts of its own blobs; a blog WAL whose every blob the
// flush drops is not recorded and goes when its WAL does.
TEST_F(DBBlobDirectWriteV2PromotionTest, OneFlushOfSeveralMemtables) {
  Options options = PromotionOptions();
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  std::map<std::string, std::string> expected;
  ASSERT_OK(Put("a", std::string(200, 'a')));
  expected["d"] = std::string(210, 'd');
  ASSERT_OK(Put("d", expected["d"]));
  const uint64_t first = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("c", std::string(230, 'c')));
  const uint64_t second = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  // Drops "a"'s first value and the only blob of the second file.
  expected["a"] = std::string(220, 'A');
  ASSERT_OK(Put("a", expected["a"]));
  expected["c"] = "inline";
  ASSERT_OK(Put("c", expected["c"]));
  const uint64_t third = dbfull()->TEST_LogfileNumber();
  ASSERT_NE(first, second);
  ASSERT_NE(second, third);
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_EQ(NumTableFilesAtLevel(0), 1);

  std::map<uint64_t, BlobMetaData> files =
      BlobFiles(db_->DefaultColumnFamily());
  ASSERT_EQ(files.size(), 2);
  ASSERT_EQ(files.count(first), 1);
  ASSERT_EQ(files[first].total_blob_count, 2);
  ASSERT_EQ(files[first].garbage_blob_count, 1);
  // Blog record sizes, though blob files default to the legacy format: the
  // flush knows each file's schema version.
  const uint64_t a_bytes =
      ComputeBlogRecordSize(200, /*compact_eligible=*/true);
  ASSERT_EQ(files[first].total_blob_bytes,
            a_bytes + ComputeBlogRecordSize(210, /*compact_eligible=*/true));
  ASSERT_EQ(files[first].garbage_blob_bytes, a_bytes);
  ASSERT_EQ(files.count(second), 0);
  ASSERT_FALSE(BlogExists(second));
  ASSERT_FALSE(BlogRegistered(second));
  ASSERT_EQ(files.count(third), 1);
  ASSERT_EQ(files[third].total_blob_count, 1);
  ASSERT_EQ(files[third].garbage_blob_count, 0);
  ASSERT_EQ(files[third].total_blob_bytes,
            ComputeBlogRecordSize(220, /*compact_eligible=*/true));
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A flushed memtable that stays readable references exactly the blog WAL
// files it holds BlobIndex entries into, not every WAL written while it was
// active.
TEST_F(DBBlobDirectWriteV2PromotionTest, FlushPinsOnlyReferencedBlogFiles) {
  Options options = PromotionOptions();
  options.max_total_wal_size = uint64_t{1} << 40;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"slow", "rotating"}, options);
  const std::string value(200, 'x');
  ASSERT_OK(Put(1, "slow", value));
  const uint64_t referenced = dbfull()->TEST_LogfileNumber();
  // Each flush switches the WAL, while "slow" keeps its memtable and its log
  // number.
  ASSERT_OK(Put(0, "inline", "i"));
  ASSERT_OK(Flush(0));
  std::vector<uint64_t> unrelated;
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Put(2, "key" + std::to_string(i), value));
    unrelated.push_back(dbfull()->TEST_LogfileNumber());
    ASSERT_OK(Flush(2));
  }
  std::unique_ptr<Iterator> retained(
      db_->NewIterator(ReadOptions(), handles_[1]));
  retained->SeekToFirst();
  ASSERT_TRUE(retained->Valid());
  ASSERT_OK(retained->status());

  ASSERT_OK(Flush(1));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  // "slow"'s Version and its retained memtable reference the file holding
  // its blob; each other file keeps only "rotating"'s Version reference.
  ASSERT_EQ(BlogReferences(referenced), 2);
  for (uint64_t number : unrelated) {
    SCOPED_TRACE("unrelated=" + std::to_string(number));
    ASSERT_EQ(BlogReferences(number), 1);
  }
  ASSERT_EQ(retained->value(), value);
  retained.reset();
  ASSERT_EQ(BlogReferences(referenced), 1);
}

// A flushed memtable referencing many blog WAL files takes its references in
// one call with the file numbers sorted, whatever order the flush found them
// in, so the cost under the DB mutex stays linear in the number of files.
TEST_F(DBBlobDirectWriteV2PromotionTest, FlushPinsBlogFilesInOneSortedCall) {
  Options options = PromotionOptions();
  options.max_total_wal_size = uint64_t{1} << 40;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"slow", "rotating"}, options);
  const std::string value(200, 'x');
  // "slow" keeps one memtable while each flush of "rotating", which holds
  // only inline values, switches the WAL.
  std::vector<uint64_t> referenced;
  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(Put(1, "slow" + std::to_string(i), value));
    referenced.push_back(dbfull()->TEST_LogfileNumber());
    ASSERT_OK(Put(2, "inline" + std::to_string(i), "i"));
    ASSERT_OK(Flush(2));
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  std::unique_ptr<Iterator> retained(
      db_->NewIterator(ReadOptions(), handles_[1]));
  retained->SeekToFirst();
  ASSERT_TRUE(retained->Valid());
  ASSERT_OK(retained->status());

  std::vector<std::vector<uint64_t>> calls;
  SyncPoint::GetInstance()->SetCallBack(
      "BlogFileRegistry::RefBlogFiles", [&](void* arg) {
        calls.push_back(*static_cast<std::vector<uint64_t>*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush(1));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(calls, std::vector<std::vector<uint64_t>>({referenced}));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  for (uint64_t number : referenced) {
    SCOPED_TRACE("referenced=" + std::to_string(number));
    ASSERT_EQ(BlogReferences(number), 2);
  }
  retained.reset();
  for (uint64_t number : referenced) {
    SCOPED_TRACE("referenced=" + std::to_string(number));
    ASSERT_EQ(BlogReferences(number), 1);
  }
}

// A full scan of the WAL directory keeps every registered blog WAL, promoted or
// not, and deletes an unregistered one below the WAL threshold.
TEST_F(DBBlobDirectWriteV2PromotionTest, FullScanKeepsOnlyRegisteredBlogs) {
  Options options = PromotionOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("dropped", std::string(300, 'd')));
  ASSERT_OK(Delete("dropped"));
  const uint64_t unreferenced = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k", std::string(300, 'k')));
  const uint64_t promoted = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_FALSE(BlogExists(unreferenced));
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(promoted), 1);

  // A leftover in place of the retired file, as after a crash before its
  // deletion.
  ASSERT_OK(WriteStringToFile(env_, "leftover",
                              BlogPath(env_, dbname_, unreferenced)));
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_TRUE(BlogExists(promoted));
  ASSERT_FALSE(BlogExists(unreferenced));
  ASSERT_EQ(Get("k"), std::string(300, 'k'));
}

// A renamed blog WAL left behind by a crash after the MANIFEST dropped it is
// deleted at the next open: with the option on, and with it off, also once
// the blog WAL marker is cleared. Such a file may have no footer: a WAL that
// a crash left without one and that recovery promoted never gets one.
TEST_F(DBBlobDirectWriteV2PromotionTest, LeftoverRenamedBlogDeletedAtOpen) {
  for (const bool v2 : {true, false}) {
    SCOPED_TRACE("blob_direct_write_v2=" + std::to_string(v2));
    Options options = PromotionOptions();
    options.enable_blob_garbage_collection = true;
    options.blob_garbage_collection_age_cutoff = 1.0;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k", std::string(300, 'k')));
    const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
    ASSERT_OK(Flush());
    WaitForPurges();
    const std::string path = BlobFileName(dbname_, blog_number);
    ASSERT_OK(env_->FileExists(path));
    const uint64_t body_size =
        BlobFiles(db_->DefaultColumnFamily())[blog_number].blob_file_size;
    // As a crash would: the MANIFEST drops the file, which stays.
    ASSERT_OK(db_->DisableFileDeletions());
    CompactWithGarbageCollection(db_->DefaultColumnFamily());
    ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 0);
    Close();
    std::string contents;
    ASSERT_OK(ReadFileToString(env_, path, &contents));
    ASSERT_LT(body_size, contents.size());
    // Without its footer.
    ASSERT_OK(WriteStringToFile(env_, contents.substr(0, body_size), path));

    if (!v2) {
      options.blob_direct_write_v2 = false;
      options.use_blog_format_for_wals = false;
      // Clear the marker while the file is away.
      const std::string saved = path + ".saved";
      ASSERT_OK(env_->RenameFile(path, saved));
      Reopen(options);
      Reopen(options);
      ASSERT_FALSE(dbfull()->GetVersionSet()->blog_wals_may_exist());
      Close();
      ASSERT_OK(env_->RenameFile(saved, path));
    }
    Reopen(options);
    ASSERT_TRUE(env_->FileExists(path).IsNotFound());
    ASSERT_EQ(Get("k"), std::string(300, 'k'));
  }
}

namespace {

constexpr char kBlobOutputChildDbEnv[] = "ROCKSDB_TEST_BDW_V2_CHILD_DB";
constexpr int kBlobOutputKeys = 40;

Options BlobOutputCrashOptions(Env* env) {
  Options options;
  options.env = env;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 64 << 20;
  options.use_blog_format_for_wals = true;
  options.blob_direct_write_v2 = true;
  options.enable_blob_files = true;
  options.min_blob_size = 1024;
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  return options;
}

std::string BlobOutputKey(int i) { return "key" + std::to_string(i); }

std::string BlobOutputValue(int i) {
  return std::string(64 << 10, static_cast<char>('a' + i % 26)) +
         std::to_string(i);
}

// Writes values (promoted by a flush), then kills the process in the middle
// of writing a blob file: one that a flush writes for values written without
// the WAL (`compaction` false), or one that blob GC writes.
void WriteBlobOutputAndKill(bool compaction) {
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* const dir = getenv(kBlobOutputChildDbEnv);
  if (dir == nullptr) {
    ROCKSDB_GTEST_BYPASS("Only runs in a child process");
    return;
  }
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(BlobOutputCrashOptions(Env::Default()), dir, &db));
  for (int i = 0; i < kBlobOutputKeys; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), BlobOutputKey(i), BlobOutputValue(i)));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  std::atomic<int> records{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileBuilder::WriteBlobToFile:AddRecord", [&](void*) {
        if (++records == 30) {
          test::KillThisProcess();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  if (compaction) {
    CompactRangeOptions compact_range_options;
    compact_range_options.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    ASSERT_OK(db->CompactRange(compact_range_options, nullptr, nullptr));
  } else {
    WriteOptions write_options;
    write_options.disableWAL = true;
    for (int i = 0; i < kBlobOutputKeys; ++i) {
      ASSERT_OK(db->Put(write_options, "unlogged" + std::to_string(i),
                        BlobOutputValue(i)));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  FAIL() << "Not killed";
}

}  // namespace

TEST(DBBlobDirectWriteV2Child, WriteFlushBlobOutputAndKill) {
  WriteBlobOutputAndKill(/*compaction=*/false);
}

TEST(DBBlobDirectWriteV2Child, WriteCompactionBlobOutputAndKill) {
  WriteBlobOutputAndKill(/*compaction=*/true);
}

// After a crash in the middle of writing a blob file, by a flush or by blob
// GC, the next open deletes the partial file, and the durable data reads back.
TEST_F(DBBlobDirectWriteV2Test, PartialBlobOutputDeletedAfterCrash) {
  if (mem_env_ || encrypted_env_) {
    ROCKSDB_GTEST_SKIP("Child process uses Env::Default()");
    return;
  }
  auto blob_files_on_disk = [this]() {
    std::set<uint64_t> numbers;
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type;
      if (ParseFileName(child, &number, &type) && type == kBlobFile) {
        numbers.insert(number);
      }
    }
    return numbers;
  };
  auto live_blob_files = [this]() {
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    std::set<uint64_t> numbers;
    for (const BlobMetaData& blob : meta.blob_files) {
      numbers.insert(blob.blob_file_number);
    }
    return numbers;
  };
  for (const bool compaction : {false, true}) {
    SCOPED_TRACE("compaction=" + std::to_string(compaction));
    const Options options = BlobOutputCrashOptions(env_);
    Destroy(options);
    const Status s = test::RunKilledTestsInChildProcess(
        compaction ? "DBBlobDirectWriteV2Child.WriteCompactionBlobOutputAndKill"
                   : "DBBlobDirectWriteV2Child.WriteFlushBlobOutputAndKill",
        std::string(kBlobOutputChildDbEnv) + "=" + dbname_);
    if (s.IsNotSupported()) {
      ROCKSDB_GTEST_BYPASS("Needs child processes");
      return;
    }
    ASSERT_OK(s);
    const std::set<uint64_t> before = blob_files_on_disk();

    Reopen(options);
    const std::set<uint64_t> live = live_blob_files();
    // The partial file was there.
    ASSERT_FALSE(
        std::includes(live.begin(), live.end(), before.begin(), before.end()));
    ASSERT_EQ(blob_files_on_disk(), live);
    for (int i = 0; i < kBlobOutputKeys; ++i) {
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), BlobOutputKey(i), &value));
      ASSERT_TRUE(value == BlobOutputValue(i)) << BlobOutputKey(i);
    }
    Close();
  }
}

// A full purge while a flush writes a blob file keeps that file, a pending
// output.
TEST_F(DBBlobDirectWriteV2Test, FullPurgeKeepsBlobFileBeingWritten) {
  Options options = BdwV2Options();
  DestroyAndReopen(options);
  WriteOptions write_options;
  write_options.disableWAL = true;
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db_->Put(write_options, "k" + std::to_string(i),
                       std::string(kMinBlobSize * 4, 'v')));
  }
  std::vector<std::string> before;
  std::vector<std::string> after;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileBuilder::WriteBlobToFile:AddRecord", [&](void*) {
        if (!before.empty()) {
          return;
        }
        ASSERT_OK(env_->GetChildren(dbname_, &before));
        dbfull()->TEST_DeleteObsoleteFiles();
        ASSERT_OK(env_->GetChildren(dbname_, &after));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  const std::vector<uint64_t> live = GetBlobFileNumbers();
  ASSERT_EQ(live.size(), 1);
  const std::string written = BlobFileName("", live.front()).substr(1);
  ASSERT_NE(std::find(before.begin(), before.end(), written), before.end());
  ASSERT_NE(std::find(after.begin(), after.end(), written), after.end());
  for (int i = 0; i < 4; ++i) {
    ASSERT_EQ(Get("k" + std::to_string(i)), std::string(kMinBlobSize * 4, 'v'));
  }
}

// max_blog_wal_file_size: the active blog WAL stops growing at about the cap.
class DBBlobDirectWriteV2FlushTriggerTest
    : public DBBlobDirectWriteV2PromotionTest {
 protected:
  static constexpr size_t kValueSize = 1024;
  // Room for one write group of a single kValueSize value (record framing
  // and preamble included) and a footer written at close.
  static constexpr uint64_t kGroupAndFooterSlack = kValueSize + 1024;

  // Counts the memtable switches the cap triggers.
  class CapSwitchCounter {
   public:
    CapSwitchCounter() {
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::SwitchFullBlogWal",
          [this](void*) { count_.fetch_add(1, std::memory_order_relaxed); });
      SyncPoint::GetInstance()->EnableProcessing();
    }
    ~CapSwitchCounter() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    }
    size_t count() const { return count_.load(std::memory_order_relaxed); }

   private:
    std::atomic<size_t> count_{0};
  };

  // Records the reason and column family of every flush.
  class FlushReasonListener : public EventListener {
   public:
    void OnFlushBegin(DB* /*db*/, const FlushJobInfo& info) override {
      std::lock_guard<std::mutex> lock(mutex_);
      flushes_.emplace_back(info.cf_name, info.flush_reason);
    }
    // Number of flushes of `cf_name` (any column family if empty) with
    // `reason`.
    size_t Count(const std::string& cf_name, FlushReason reason) {
      std::lock_guard<std::mutex> lock(mutex_);
      size_t n = 0;
      for (const auto& [name, r] : flushes_) {
        if ((cf_name.empty() || name == cf_name) && r == reason) {
          ++n;
        }
      }
      return n;
    }
    size_t Total() {
      std::lock_guard<std::mutex> lock(mutex_);
      return flushes_.size();
    }

   private:
    std::mutex mutex_;
    std::vector<std::pair<std::string, FlushReason>> flushes_;
  };

  Options CapOptions(uint64_t cap) {
    Options options = PromotionOptions();
    options.max_blog_wal_file_size = cap;
    listener_ = std::make_shared<FlushReasonListener>();
    options.listeners.push_back(listener_);
    return options;
  }

  // Sizes of the WALs, and of the WALs renamed to blob files, in the DB
  // directory, by number.
  std::map<uint64_t, uint64_t> BlogSizes() {
    std::vector<std::string> children;
    EXPECT_OK(env_->GetChildren(dbname_, &children));
    std::map<uint64_t, uint64_t> sizes;
    for (const std::string& child : children) {
      uint64_t number = 0;
      FileType type;
      if (ParseFileName(child, &number, &type) &&
          (type == kWalFile || type == kBlobFile)) {
        EXPECT_OK(env_->GetFileSize(dbname_ + "/" + child, &sizes[number]));
      }
    }
    return sizes;
  }

  // Asserts that every blog WAL but the active one reached `cap`, and that none
  // grew more than `slack` (a write group and a footer) past it.
  void AssertBlogSizesBounded(uint64_t cap, uint64_t slack) {
    const uint64_t active = dbfull()->TEST_LogfileNumber();
    for (const auto& [number, size] : BlogSizes()) {
      ASSERT_LT(size, cap + slack) << number;
      if (number != active) {
        ASSERT_GE(size, cap) << number;
      }
    }
  }

  // Puts `count` kValueSize values into column family `cf` (an index into
  // handles_, or the default column family while handles_ is empty) under
  // keys `prefix`<i>.
  void PutValues(int cf, const std::string& prefix, int count,
                 std::map<std::string, std::string>* expected) {
    ColumnFamilyHandle* const column_family =
        handles_.empty() ? db_->DefaultColumnFamily() : handles_[cf];
    Random rnd(301 + count + cf);
    for (int i = 0; i < count; ++i) {
      const std::string key = prefix + std::to_string(i);
      (*expected)[key] = rnd.RandomString(kValueSize);
      ASSERT_OK(db_->Put(WriteOptions(), column_family, key, (*expected)[key]));
    }
  }

  std::shared_ptr<FlushReasonListener> listener_;
};

// Many writes: every closed blog WAL reached the cap and stopped within one
// write group past it and became a blob file; the flushes report
// FlushReason::kWalFull, and the values read back before and after reopen.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, CapBoundsBlogSize) {
  constexpr uint64_t kCap = 32 * 1024;
  Options options = CapOptions(kCap);
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  std::map<std::string, std::string> expected;
  PutValues(0, "k", 400, &expected);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());

  // 400 KiB of values over 32 KiB files.
  ASSERT_GE(switches.count(), 10U);
  ASSERT_LE(switches.count(), 14U);
  // One flush job may take several of the switched memtables.
  const size_t flushes = listener_->Total();
  ASSERT_GE(flushes, 1U);
  ASSERT_LE(flushes, switches.count());
  ASSERT_EQ(listener_->Count("default", FlushReason::kWalFull), flushes);
  AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
  // Each closed blog WAL is a blob file now.
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).size(), switches.count());
  VerifyContents(db_->DefaultColumnFamily(), expected);

  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A cap of 1 byte gives every write group its own blog WAL, including a group
// of several writers.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, TinyCapOneWriteGroupPerFile) {
  Options options = CapOptions(1);
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  std::map<std::string, std::string> expected;
  std::set<uint64_t> files;
  Random rnd(7);
  for (int i = 0; i < 5; ++i) {
    const std::string key = "single" + std::to_string(i);
    expected[key] = rnd.RandomString(kValueSize);
    ASSERT_OK(Put(key, expected[key]));
    AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), key);
    files.insert(dbfull()->TEST_LogfileNumber());
  }
  ASSERT_EQ(files.size(), 5U);
  ASSERT_EQ(switches.count(), 4U);

  // One group of four writers shares one file.
  const uint64_t before_group = dbfull()->TEST_LogfileNumber();
  constexpr int kWriters = 4;
  std::map<std::string, std::string> group_expected;
  for (const Status& s : WriteInOneGroup(kWriters, &group_expected)) {
    ASSERT_OK(s);
  }
  const uint64_t group_file = dbfull()->TEST_LogfileNumber();
  ASSERT_NE(group_file, before_group);
  // Writers 0, 2 and 3 used Put and batch writes; 1 used PutEntity.
  for (int t : {0, 2, 3}) {
    BlobIndex blob_index;
    ASSERT_TRUE(GetStoredBlobIndex(db_->DefaultColumnFamily(),
                                   "key" + std::to_string(t), &blob_index));
    ASSERT_EQ(blob_index.file_number(), group_file);
  }
  expected.insert(group_expected.begin(), group_expected.end());

  ASSERT_OK(Put("last", "v"));
  expected["last"] = "v";
  ASSERT_NE(dbfull()->TEST_LogfileNumber(), group_file);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// SetDBOptions() changes the cap from the next write group on, lowering and
// raising it, and persists it.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, SetDBOptionsAppliesAtNextWrite) {
  Options options = CapOptions(0);
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  std::map<std::string, std::string> expected;
  PutValues(0, "a", 64, &expected);
  const uint64_t first = dbfull()->TEST_LogfileNumber();
  ASSERT_EQ(switches.count(), 0U);
  ASSERT_GT(BlogSizes()[first], 64 * kValueSize);

  // Lowered below the current size: the next write group switches first.
  ASSERT_OK(dbfull()->SetDBOptions({{"max_blog_wal_file_size", "16384"}}));
  ASSERT_EQ(dbfull()->GetDBOptions().max_blog_wal_file_size, 16384U);
  ASSERT_EQ(dbfull()->TEST_LogfileNumber(), first);
  ASSERT_EQ(switches.count(), 0U);
  expected["b"] = std::string(kValueSize, 'b');
  ASSERT_OK(Put("b", expected["b"]));
  ASSERT_EQ(switches.count(), 1U);
  const uint64_t second = dbfull()->TEST_LogfileNumber();
  ASSERT_NE(second, first);
  AssertSeparatedIntoActiveWal(db_->DefaultColumnFamily(), "b");

  // Raised above what the file reaches: no further switch.
  ASSERT_OK(dbfull()->SetDBOptions({{"max_blog_wal_file_size", "1048576"}}));
  PutValues(0, "c", 64, &expected);
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_EQ(dbfull()->TEST_LogfileNumber(), second);

  // Lowered again to below the current size, then back to 0 (no cap) before
  // the next write: that write does not switch.
  ASSERT_OK(dbfull()->SetDBOptions({{"max_blog_wal_file_size", "1024"}}));
  ASSERT_OK(dbfull()->SetDBOptions({{"max_blog_wal_file_size", "0"}}));
  PutValues(0, "d", 8, &expected);
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_EQ(dbfull()->TEST_LogfileNumber(), second);

  ASSERT_OK(dbfull()->SetDBOptions({{"max_blog_wal_file_size", "65536"}}));
  DBOptions loaded;
  ConfigOptions config_options;
  config_options.env = env_;
  std::vector<ColumnFamilyDescriptor> cf_descs;
  ASSERT_OK(LoadLatestOptions(config_options, dbname_, &loaded, &cf_descs));
  ASSERT_EQ(loaded.max_blog_wal_file_size, 65536U);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// Column families sharing the active blog WAL: a switch at the cap covers every
// column family whose memtable holds data, and none whose memtable is empty.
// Each records the closed blog WAL as its blob file.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, ColumnFamiliesShareFullBlog) {
  constexpr uint64_t kCap = 64 * 1024;
  Options options = CapOptions(kCap);
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one", "two", "three"}, options);
  CapSwitchCounter switches;

  std::array<std::map<std::string, std::string>, 4> expected;
  const uint64_t blog = dbfull()->TEST_LogfileNumber();
  // "one" and "two" fill the file together; "three" writes only a small
  // inline value; the default column family writes nothing.
  ASSERT_OK(Put(3, "small", "s"));
  expected[3]["small"] = "s";
  int i = 0;
  while (dbfull()->TEST_LogfileNumber() == blog) {
    const int cf = 1 + (i % 2);
    const std::string key = "k" + std::to_string(i++);
    expected[cf][key] = std::string(kValueSize, cf == 1 ? 'b' : 'c');
    ASSERT_OK(Put(cf, key, expected[cf][key]));
  }
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  for (const char* name : {"one", "two", "three"}) {
    ASSERT_EQ(listener_->Count(name, FlushReason::kWalFull), 1U) << name;
  }
  ASSERT_EQ(listener_->Total(), 3U);
  for (int cf : {1, 2}) {
    std::map<uint64_t, BlobMetaData> files = BlobFiles(handles_[cf]);
    ASSERT_EQ(files.size(), 1U);
    ASSERT_EQ(files.count(blog), 1U);
  }
  ASSERT_TRUE(BlobFiles(handles_[3]).empty());
  ASSERT_EQ(NumTableFilesAtLevel(0, 0), 0);
  // The closed blog WAL is no longer a live WAL; only the Versions of "one" and
  // "two" reference it.
  ASSERT_EQ(BlogReferences(blog), 2U);
  AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
  for (int cf = 0; cf < 4; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ReopenWithColumnFamilies({"default", "one", "two", "three"}, options);
  for (int cf = 0; cf < 4; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// With atomic_flush, a switch at the cap flushes the column families with
// data as one atomic flush.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, AtomicFlush) {
  constexpr uint64_t kCap = 64 * 1024;
  Options options = CapOptions(kCap);
  options.atomic_flush = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one", "two", "three"}, options);
  CapSwitchCounter switches;
  std::atomic<int> atomic_flush_installs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AtomicFlushMemTablesToOutputFiles:WaitToCommit",
      [&](void*) { atomic_flush_installs.fetch_add(1); });

  std::array<std::map<std::string, std::string>, 4> expected;
  const uint64_t blog = dbfull()->TEST_LogfileNumber();
  int i = 0;
  while (dbfull()->TEST_LogfileNumber() == blog) {
    const int cf = 1 + (i % 2);
    const std::string key = "k" + std::to_string(i++);
    expected[cf][key] = std::string(kValueSize, cf == 1 ? 'b' : 'c');
    ASSERT_OK(Put(cf, key, expected[cf][key]));
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_EQ(atomic_flush_installs.load(), 1);
  for (const char* name : {"one", "two"}) {
    ASSERT_EQ(listener_->Count(name, FlushReason::kWalFull), 1U) << name;
  }
  ASSERT_EQ(listener_->Total(), 2U);
  for (int cf : {1, 2}) {
    ASSERT_EQ(BlobFiles(handles_[cf]).count(blog), 1U);
  }
  AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
  for (int cf = 0; cf < 4; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ReopenWithColumnFamilies({"default", "one", "two", "three"}, options);
  for (int cf = 0; cf < 4; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// A WAL holding only records that skip the memtable still rotates at the
// cap, by switching the default column family's empty memtable.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, WalOnlyRecordsRotateWal) {
  for (bool atomic_flush : {false, true}) {
    SCOPED_TRACE("atomic_flush=" + std::to_string(atomic_flush));
    constexpr uint64_t kCap = 16 * 1024;
    Options options = CapOptions(kCap);
    options.atomic_flush = atomic_flush;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"one"}, options);
    CapSwitchCounter switches;

    const uint64_t blog = dbfull()->TEST_LogfileNumber();
    int writes = 0;
    while (dbfull()->TEST_LogfileNumber() == blog) {
      WriteBatch batch;
      ASSERT_OK(batch.PutLogData(std::string(kValueSize, 'l')));
      ASSERT_OK(db_->Write(WriteOptions(), &batch));
      ASSERT_LT(++writes, 100);
    }
    ASSERT_EQ(switches.count(), 1U);
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(listener_->Count("default", FlushReason::kWalFull), 1U);
    ASSERT_EQ(listener_->Total(), 1U);
    AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
    // The next write does not switch again.
    ASSERT_OK(Put(1, "k", std::string(kValueSize, 'k')));
    ASSERT_EQ(switches.count(), 1U);
    ASSERT_EQ(Get(1, "k"), std::string(kValueSize, 'k'));
  }
}

// Whichever trigger fires first switches memtables; a switch by
// write_buffer_size or max_total_wal_size starts a new WAL, so the cap does
// not switch again for the old one.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, OtherTriggersFireFirst) {
  {
    SCOPED_TRACE("write_buffer_size");
    // Inline values fill the memtable before the WAL reaches the cap.
    Options options = CapOptions(1 << 20);
    options.write_buffer_size = 64 * 1024;
    options.min_blob_size = 1 << 20;
    DestroyAndReopen(options);
    CapSwitchCounter switches;
    std::map<std::string, std::string> expected;
    PutValues(0, "k", 400, &expected);
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(switches.count(), 0U);
    ASSERT_GE(listener_->Count("default", FlushReason::kWriteBufferFull), 1U);
    ASSERT_EQ(listener_->Count("", FlushReason::kWalFull), 0U);
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
  {
    SCOPED_TRACE("cap before write_buffer_size");
    // Same memtable size, separated values: the cap fires first.
    Options options = CapOptions(64 * 1024);
    options.write_buffer_size = 64 * 1024;
    DestroyAndReopen(options);
    CapSwitchCounter switches;
    std::map<std::string, std::string> expected;
    PutValues(0, "k", 400, &expected);
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_GT(switches.count(), 2U);
    ASSERT_GE(listener_->Count("default", FlushReason::kWalFull), 1U);
    ASSERT_EQ(listener_->Count("", FlushReason::kWriteBufferFull), 0U);
    AssertBlogSizesBounded(64 * 1024, kGroupAndFooterSlack);
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
  {
    SCOPED_TRACE("max_total_wal_size");
    // With two column families, max_total_wal_size below the cap switches
    // memtables before the cap does.
    constexpr uint64_t kCap = 1 << 20;
    Options options = CapOptions(kCap);
    options.max_total_wal_size = 32 * 1024;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"one"}, options);
    CapSwitchCounter switches;
    std::map<std::string, std::string> expected;
    // max_total_wal_size does not switch while the flush releasing the
    // oldest WAL runs, so waiting for each flush makes the switches
    // independent of flush timing: one per max_total_wal_size of writes.
    Random rnd(301);
    for (int i = 0; i < 200; ++i) {
      const std::string key = "k" + std::to_string(i);
      expected[key] = rnd.RandomString(kValueSize);
      ASSERT_OK(Put(1, key, expected[key]));
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    }
    ASSERT_EQ(switches.count(), 0U);
    ASSERT_GE(listener_->Count("one", FlushReason::kWalFull), 1U);
    // Each WAL max_total_wal_size closed became a blob file of "one".
    ASSERT_GE(BlobFiles(handles_[1]).size(), 3U);
    for (const auto& [number, size] : BlogSizes()) {
      ASSERT_LT(size, kCap) << number;
    }
    VerifyContents(handles_[1], expected);
  }
}

// The option does nothing without blob_direct_write_v2: blog-format .log
// WALs are not capped.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, IgnoredWithoutBlobDirectWriteV2) {
  Options options = CapOptions(1);
  options.blob_direct_write_v2 = false;
  DestroyAndReopen(options);
  CapSwitchCounter switches;
  const uint64_t wal = dbfull()->TEST_LogfileNumber();
  std::map<std::string, std::string> expected;
  PutValues(0, "k", 50, &expected);
  ASSERT_EQ(switches.count(), 0U);
  ASSERT_EQ(dbfull()->TEST_LogfileNumber(), wal);
  ASSERT_EQ(listener_->Total(), 0U);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// Replay at DB::Open does not apply the cap, and the WAL created at open
// starts empty, so the first write after reopen does not switch.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, NotAppliedDuringReplay) {
  for (bool avoid_flush_during_recovery : {false, true}) {
    SCOPED_TRACE("avoid_flush_during_recovery=" +
                 std::to_string(avoid_flush_during_recovery));
    Options options = CapOptions(0);
    options.avoid_flush_during_recovery = avoid_flush_during_recovery;
    DestroyAndReopen(options);
    std::map<std::string, std::string> expected;
    PutValues(0, "k", 100, &expected);
    const uint64_t replayed = dbfull()->TEST_LogfileNumber();

    options.max_blog_wal_file_size = 8 * 1024;
    CapSwitchCounter switches;
    Reopen(options);
    ASSERT_EQ(switches.count(), 0U);
    ASSERT_GT(BlogSizes()[replayed], 100 * kValueSize);
    VerifyContents(db_->DefaultColumnFamily(), expected);
    const uint64_t created_at_open = dbfull()->TEST_LogfileNumber();
    ASSERT_NE(created_at_open, replayed);
    expected["after"] = std::string(kValueSize, 'x');
    ASSERT_OK(Put("after", expected["after"]));
    ASSERT_EQ(switches.count(), 0U);
    ASSERT_EQ(dbfull()->TEST_LogfileNumber(), created_at_open);
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
}

// Switches at the cap obey the existing write stall conditions: with flushes
// held, they stop at max_write_buffer_number and writes stall, as a full
// memtable would.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, CapSwitchesRespectMemtableStall) {
  constexpr uint64_t kCap = 8 * 1024;
  Options options = CapOptions(kCap);
  options.max_write_buffer_number = 2;
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  test::SleepingBackgroundTask sleeping_task;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                 Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();

  WriteOptions no_slowdown;
  no_slowdown.no_slowdown = true;
  std::map<std::string, std::string> expected;
  Status s;
  int i = 0;
  for (; i < 100; ++i) {
    const std::string key = "k" + std::to_string(i);
    const std::string value(kValueSize, 'v');
    s = db_->Put(no_slowdown, key, value);
    if (!s.ok()) {
      break;
    }
    expected[key] = value;
  }
  ASSERT_EQ(s.code(), Status::Code::kIncomplete) << s.ToString();
  // The second switch made the immutable memtable count reach
  // max_write_buffer_number, which stopped the write that triggered it.
  ASSERT_EQ(switches.count(), 2U);
  ASSERT_TRUE(dbfull()->TEST_write_controler().IsStopped());

  sleeping_task.WakeUp();
  sleeping_task.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put("after", "a"));
  expected["after"] = "a";
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// Where the cap does not fire, it changes no stall counter: the same
// workload stalls the same way with the cap at its default and with no cap.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, StallCountersUnchangedBelowCap) {
  std::map<std::string, std::string> counters[2];
  for (int run = 0; run < 2; ++run) {
    Options options =
        CapOptions(run == 0 ? 0 : Options().max_blog_wal_file_size);
    options.write_buffer_size = 32 * 1024;
    options.max_write_buffer_number = 2;
    options.min_blob_size = 1 << 20;
    DestroyAndReopen(options);
    CapSwitchCounter switches;

    test::SleepingBackgroundTask sleeping_task;
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &sleeping_task,
                   Env::Priority::HIGH);
    sleeping_task.WaitUntilSleeping();
    WriteOptions no_slowdown;
    no_slowdown.no_slowdown = true;
    Status s;
    int writes = 0;
    for (; writes < 1000; ++writes) {
      s = db_->Put(no_slowdown, "k" + std::to_string(writes),
                   std::string(kValueSize, 'v'));
      if (!s.ok()) {
        break;
      }
    }
    ASSERT_EQ(s.code(), Status::Code::kIncomplete) << s.ToString();
    sleeping_task.WakeUp();
    sleeping_task.WaitUntilDone();
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(switches.count(), 0U);
    ASSERT_TRUE(db_->GetMapProperty(DB::Properties::kCFWriteStallStats,
                                    &counters[run]));
    counters[run]["writes"] = std::to_string(writes);
  }
  ASSERT_EQ(counters[0], counters[1]);
  ASSERT_NE(counters[0]["memtable-limit-stops"], "0");
}

// Frequent switches under concurrent load: concurrent writers into three
// column families with a small cap, background flushes promoting the closed
// files, and GC compaction afterwards. Blog file sizes stay bounded and every
// value reads back throughout, after GC, and after reopen.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, InvariantsUnderFrequentSwitches) {
  constexpr uint64_t kCap = 16 * 1024;
  Options options = CapOptions(kCap);
  options.enable_blob_garbage_collection = true;
  options.blob_garbage_collection_age_cutoff = 1.0;
  options.max_background_flushes = 2;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"one", "two"}, options);
  CapSwitchCounter switches;

  constexpr int kThreads = 6;
  constexpr int kWritesPerThread = 150;
  std::array<std::map<std::string, std::string>, kThreads> written;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  std::atomic<bool> failed{false};
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t]() {
      Random rnd(seed + t);
      for (int i = 0; i < kWritesPerThread && !failed.load(); ++i) {
        const std::string key =
            "t" + std::to_string(t) + "_" + std::to_string(i);
        const std::string value =
            rnd.RandomString(i % 4 == 0 ? 16 : 256 + rnd.Uniform(2048));
        if (!db_->Put(WriteOptions(), handles_[t % 3], key, value).ok()) {
          failed.store(true);
          return;
        }
        written[t][key] = value;
        // Read back a recent write, through whatever file holds it now.
        PinnableSlice result;
        if (!db_->Get(ReadOptions(), handles_[t % 3], key, &result).ok() ||
            result != value) {
          failed.store(true);
          return;
        }
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }
  ASSERT_FALSE(failed.load());
  ASSERT_GT(switches.count(), 20U);

  std::array<std::map<std::string, std::string>, 3> expected;
  for (int t = 0; t < kThreads; ++t) {
    expected[t % 3].insert(written[t].begin(), written[t].end());
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  // A write group holds up to one value of at most 2.3 KiB per writer.
  AssertBlogSizesBounded(kCap, kThreads * (2304 + 1024));
  for (int cf = 0; cf < 3; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  for (int cf = 0; cf < 3; ++cf) {
    CompactWithGarbageCollection(handles_[cf]);
  }
  for (int cf = 0; cf < 3; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
  ReopenWithColumnFamilies({"default", "one", "two"}, options);
  for (int cf = 0; cf < 3; ++cf) {
    VerifyContents(handles_[cf], expected[cf]);
  }
}

// A failed switch at the cap fails the write that triggered it and stops
// writes, as a failed switch by any other trigger does; the full blog WAL does
// not grow meanwhile, and after Resume() the cap applies again.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, FailedSwitchStopsWrites) {
  constexpr uint64_t kCap = 16 * 1024;
  Options options = CapOptions(kCap);
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  CapSwitchCounter switches;
  std::atomic<bool> inject{true};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:AfterCreateWAL", [&](void* arg) {
        if (inject.exchange(false)) {
          IOStatus error = IOStatus::IOError("injected");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });

  const uint64_t blog = dbfull()->TEST_LogfileNumber();
  std::map<std::string, std::string> expected;
  Random rnd(11);
  Status s;
  for (int i = 0; i < 100 && s.ok(); ++i) {
    const std::string key = "k" + std::to_string(i);
    const std::string value = rnd.RandomString(kValueSize);
    s = Put(key, value);
    if (s.ok()) {
      expected[key] = value;
    }
  }
  ASSERT_EQ(s.code(), Status::Code::kIOError) << s.ToString();
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_EQ(dbfull()->TEST_LogfileNumber(), blog);
  ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kHardError);
  const uint64_t full_size = BlogSizes()[blog];
  ASSERT_GE(full_size, kCap);
  ASSERT_EQ(Put("stopped", "v").code(), Status::Code::kIOError);
  ASSERT_EQ(switches.count(), 1U);
  ASSERT_EQ(BlogSizes()[blog], full_size);

  ASSERT_OK(db_->Resume());
  ASSERT_NE(dbfull()->TEST_LogfileNumber(), blog);
  PutValues(0, "after", 40, &expected);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_GE(switches.count(), 3U);
  AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// A recycled blog WAL is capped by the bytes written into it since it was
// reused, not by the size the old file had.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, RecycledBlogFileCapped) {
  constexpr uint64_t kCap = 16 * 1024;
  Options options = CapOptions(kCap);
  options.recycle_log_file_num = 4;
  // Inline values: a closed blog WAL holds no blob and becomes recyclable once
  // its memtable is flushed.
  options.min_blob_size = 1 << 20;
  DestroyAndReopen(options);
  CapSwitchCounter switches;
  std::atomic<int> reused{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CreateWAL:BeforeReuseWritableFile1",
      [&](void*) { reused.fetch_add(1); });

  std::map<std::string, std::string> expected;
  Random rnd(13);
  uint64_t file = dbfull()->TEST_LogfileNumber();
  int writes_in_file = 0;
  for (int i = 0; i < 150; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = rnd.RandomString(kValueSize);
    ASSERT_OK(Put(key, expected[key]));
    if (dbfull()->TEST_LogfileNumber() == file) {
      ++writes_in_file;
      continue;
    }
    // Each file, new or reused, took about kCap of values before the cap
    // switched away from it.
    ASSERT_GE(writes_in_file, static_cast<int>(kCap / kValueSize) - 1) << i;
    file = dbfull()->TEST_LogfileNumber();
    writes_in_file = 1;
    // Make the closed file recyclable before the next switch.
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
  }
  ASSERT_GE(switches.count(), 7U);
  ASSERT_GE(reused.load(), 3);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// With streaming WAL compression the cap applies to the compressed bytes in
// the file.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, StreamingCompressedBlogCapped) {
  if (!ZSTD_Streaming_Supported()) {
    ROCKSDB_GTEST_SKIP("Requires ZSTD streaming");
    return;
  }
  constexpr uint64_t kCap = 16 * 1024;
  Options options = CapOptions(kCap);
  options.wal_compression = kZSTD;
  options.blog_wal_streaming_compression = true;
  options.min_blob_size = 1 << 20;
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  // Compressible inline values: 2 MiB before compression would switch more
  // than 100 times uncompressed.
  constexpr int kWrites = 2048;
  std::map<std::string, std::string> expected;
  for (int i = 0; i < kWrites; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = std::string(kValueSize, static_cast<char>('a' + i % 26));
    ASSERT_OK(Put(key, expected[key]));
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_GE(switches.count(), 1U);
  ASSERT_LT(switches.count(), kWrites * kValueSize / kCap / 4);
  AssertBlogSizesBounded(kCap, kGroupAndFooterSlack);
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// SetDBOptions() changing the cap while writers run: every file stops within
// one write group of the larger cap, and every write reads back.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, ConcurrentSetDBOptions) {
  constexpr uint64_t kSmallCap = 8 * 1024;
  constexpr uint64_t kLargeCap = 32 * 1024;
  Options options = CapOptions(kSmallCap);
  DestroyAndReopen(options);
  CapSwitchCounter switches;

  std::atomic<bool> stop{false};
  std::thread setter([&]() {
    for (int i = 0; !stop.load(); ++i) {
      const uint64_t cap = i % 2 == 0 ? kLargeCap : kSmallCap;
      EXPECT_OK(dbfull()->SetDBOptions(
          {{"max_blog_wal_file_size", std::to_string(cap)}}));
      std::this_thread::yield();
    }
  });
  constexpr int kThreads = 4;
  constexpr int kWritesPerThread = 200;
  std::array<std::map<std::string, std::string>, kThreads> written;
  std::vector<std::thread> writers;
  writers.reserve(kThreads);
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  for (int t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t]() {
      Random rnd(seed + t);
      for (int i = 0; i < kWritesPerThread; ++i) {
        const std::string key =
            "t" + std::to_string(t) + "_" + std::to_string(i);
        const std::string value = rnd.RandomString(kValueSize);
        ASSERT_OK(db_->Put(WriteOptions(), key, value));
        written[t][key] = value;
      }
    });
  }
  for (std::thread& writer : writers) {
    writer.join();
  }
  stop.store(true);
  setter.join();

  ASSERT_GE(switches.count(), 10U);
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  const uint64_t active = dbfull()->TEST_LogfileNumber();
  for (const auto& [number, size] : BlogSizes()) {
    ASSERT_LT(size, kLargeCap + kThreads * kGroupAndFooterSlack) << number;
    if (number != active) {
      ASSERT_GE(size, kSmallCap) << number;
    }
  }
  std::map<std::string, std::string> expected;
  for (const auto& w : written) {
    expected.insert(w.begin(), w.end());
  }
  VerifyContents(db_->DefaultColumnFamily(), expected);
  Reopen(options);
  VerifyContents(db_->DefaultColumnFamily(), expected);
}

// blog WALs closed by the cap but not yet flushed when the DB closes (with
// avoid_flush_during_shutdown) are all replayed at the next open.
TEST_F(DBBlobDirectWriteV2FlushTriggerTest, UnflushedSwitchesReplayed) {
  for (bool avoid_flush_during_recovery : {false, true}) {
    SCOPED_TRACE("avoid_flush_during_recovery=" +
                 std::to_string(avoid_flush_during_recovery));
    constexpr uint64_t kCap = 16 * 1024;
    Options options = CapOptions(kCap);
    options.avoid_flush_during_shutdown = true;
    options.avoid_flush_during_recovery = avoid_flush_during_recovery;
    options.max_write_buffer_number = 16;
    DestroyAndReopen(options);
    ASSERT_OK(db_->PauseBackgroundWork());
    std::map<std::string, std::string> expected;
    size_t num_switches = 0;
    {
      CapSwitchCounter switches;
      PutValues(0, "k", 100, &expected);
      num_switches = switches.count();
    }
    ASSERT_GE(num_switches, 5U);
    ASSERT_EQ(listener_->Total(), 0U);
    ASSERT_TRUE(BlobFiles(db_->DefaultColumnFamily()).empty());
    const std::map<uint64_t, uint64_t> blogs = BlogSizes();
    ASSERT_EQ(blogs.size(), num_switches + 1);

    Reopen(options);
    VerifyContents(db_->DefaultColumnFamily(), expected);
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    if (!avoid_flush_during_recovery) {
      // The recovery flush made each replayed blog WAL a blob file.
      std::map<uint64_t, BlobMetaData> files =
          BlobFiles(db_->DefaultColumnFamily());
      ASSERT_EQ(files.size(), blogs.size());
      for (const auto& [number, size] : blogs) {
        ASSERT_EQ(files.count(number), 1U) << number;
      }
    }
    Reopen(options);
    VerifyContents(db_->DefaultColumnFamily(), expected);
  }
}

// Consumers of blog WALs that hold blobs, other than the DB's own reads:
// live-file listings, checkpoints, backups, read-only instances, the refusal
// of secondary instances and followers, GetUpdatesSince(), WalFilter refusal
// and the DB-wide blob properties.
// Each runs against a blog WAL shared by two column families in each of its
// states (BlogState).
class DBBlobDirectWriteV2CompatibilityTest
    : public DBBlobDirectWriteV2PromotionTest {
 protected:
  enum class BlogState {
    // The active WAL of both column families.
    kActive,
    // Recorded as a blob file of "default", still the WAL of "b".
    kPromotedAndLive,
    // Recorded as a blob file of both, no longer a WAL, renamed to
    // NNNNNN.blob.
    kPromoted,
    // Blob GC moved every blob to blob files and the file is gone.
    kGarbageCollected,
    // As kPromoted, but its WAL role ended while file deletions were
    // disabled, so it keeps its NNNNNN.log name (its rename waits). File
    // deletions stay disabled until the caller enables them. Not in
    // kBlogStates.
    kPromotedRenameWaits,
  };
  static constexpr std::array<BlogState, 4> kBlogStates = {
      BlogState::kActive, BlogState::kPromotedAndLive, BlogState::kPromoted,
      BlogState::kGarbageCollected};

  static std::string BlogStateName(BlogState state) {
    switch (state) {
      case BlogState::kActive:
        return "active";
      case BlogState::kPromotedAndLive:
        return "promoted and live";
      case BlogState::kPromoted:
        return "promoted";
      case BlogState::kGarbageCollected:
        return "garbage collected";
      case BlogState::kPromotedRenameWaits:
        return "promoted, rename waits";
    }
    return "?";
  }

  static constexpr int kNumColumnFamilies = 2;
  using Contents = std::array<std::map<std::string, std::string>, 2>;

  Options CompatibilityOptions() {
    Options options = PromotionOptions();
    options.enable_blob_garbage_collection = true;
    options.blob_garbage_collection_age_cutoff = 1.0;
    return options;
  }

  std::vector<ColumnFamilyDescriptor> ColumnFamilies(const Options& options) {
    return {{kDefaultColumnFamilyName, options}, {"b", options}};
  }

  // Builds `state` in a fresh DB with column families "default" and "b",
  // whose large values share WAL `*blog_number`, and fills `*expected`.
  // Unless `write_after`, the active WAL holds no data afterwards (except in
  // kActive and kPromotedAndLive, where it is the shared file).
  void BuildBlogState(const Options& options, BlogState state, bool write_after,
                      uint64_t* blog_number, Contents* expected) {
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"b"}, options);
    Random rnd(301);
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      (*expected)[cf].clear();
      for (int i = 0; i < 4; ++i) {
        const std::string key = "k" + std::to_string(cf) + std::to_string(i);
        (*expected)[cf][key] = rnd.RandomString(300 + i);
        ASSERT_OK(Put(cf, key, (*expected)[cf][key]));
      }
      const std::string small_key = "s" + std::to_string(cf);
      (*expected)[cf][small_key] = "small";
      ASSERT_OK(Put(cf, small_key, "small"));
    }
    *blog_number = dbfull()->TEST_LogfileNumber();
    if (state == BlogState::kActive) {
      return;
    }
    ASSERT_OK(Flush(0));
    const bool rename_waits = state == BlogState::kPromotedRenameWaits;
    if (rename_waits) {
      WaitForPurges();
      // The purge after the flush that ends the WAL role starts with
      // deletions disabled.
      bool disabled = false;
      SyncPoint::GetInstance()->SetCallBack(
          "DBImpl::PurgeObsoleteFiles:Begin", [&](void* /*arg*/) {
            if (!disabled) {
              disabled = true;
              ASSERT_OK(db_->DisableFileDeletions());
            }
          });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_OK(Flush(1));
      WaitForPurges();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      ASSERT_TRUE(disabled);
    } else if (state != BlogState::kPromotedAndLive) {
      ASSERT_OK(Flush(1));
    }
    // A flush returns before its purge, which renames a file whose WAL role
    // ended.
    WaitForPurges();
    if (state == BlogState::kPromoted || rename_waits) {
      const std::string wal_dir =
          options.wal_dir.empty() ? dbname_ : options.wal_dir;
      ASSERT_EQ(env_->FileExists(BlobFileName(wal_dir, *blog_number)).ok(),
                !rename_waits);
      ASSERT_EQ(env_->FileExists(LogFileName(wal_dir, *blog_number)).ok(),
                rename_waits);
    }
    if (state == BlogState::kGarbageCollected) {
      CompactWithGarbageCollection(handles_[0]);
      CompactWithGarbageCollection(handles_[1]);
      ASSERT_FALSE(BlogRegistered(*blog_number));
      // Renamed to a blob file when its WAL role ended, so never recycled.
      ASSERT_FALSE(BlogExists(*blog_number));
    } else {
      ASSERT_EQ(BlobFiles(handles_[0]).count(*blog_number), 1);
      ASSERT_EQ(BlobFiles(handles_[1]).count(*blog_number),
                state == BlogState::kPromoted || rename_waits ? 1 : 0);
    }
    if (write_after) {
      const std::string key = "after";
      (*expected)[0][key] = rnd.RandomString(400);
      ASSERT_OK(Put(0, key, (*expected)[0][key]));
    }
  }

  static void VerifyDb(DB* db, ColumnFamilyHandle* column_family,
                       const std::map<std::string, std::string>& expected) {
    for (const auto& [key, value] : expected) {
      PinnableSlice result;
      ASSERT_OK(db->Get(ReadOptions(), column_family, key, &result)) << key;
      ASSERT_EQ(result, value) << key;
    }
    std::unique_ptr<Iterator> iter(
        db->NewIterator(ReadOptions(), column_family));
    auto it = expected.begin();
    for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++it) {
      ASSERT_NE(it, expected.end());
      ASSERT_EQ(iter->key(), it->first);
      ASSERT_EQ(iter->value(), it->second);
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(it, expected.end());
  }

  // Opens the DB at `path` (its WALs in `path` too), verifies it holds
  // `expected`, and closes it.
  void OpenAndVerify(const std::string& path, const Options& options,
                     const Contents& expected) {
    Options open_options = options;
    open_options.wal_dir.clear();
    open_options.create_if_missing = false;
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(open_options, path, ColumnFamilies(open_options),
                       &handles, &db));
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      VerifyDb(db.get(), handles[cf], expected[cf]);
    }
    for (ColumnFamilyHandle* handle : handles) {
      ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
    }
    ASSERT_OK(db->Close());
  }

  // Destroys the copy of the DB at `path`, whose WALs are in `path` too.
  void DestroyCopy(const std::string& path) {
    Options options;
    options.env = env_;
    ASSERT_OK(DestroyDB(path, options));
  }

  // Leaves WAL `*retained_wal` alive for an inline value of "default" only:
  // it also holds a separated value of "b", which is flushed past the WAL and
  // relocated by blob GC, so that no current Version records the WAL.
  // `before_separated` runs before the separated value is written.
  void BuildRetainedWalWithFlushedReferences(
      const Options& options, const std::function<void()>& before_separated,
      uint64_t* retained_wal) {
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"b"}, options);
    ASSERT_OK(Put(0, "cold", "inline"));
    before_separated();
    ASSERT_OK(Put(1, "large", std::string(500, 'v')));
    *retained_wal = dbfull()->TEST_LogfileNumber();
    RetainWalForDefaultOnly(*retained_wal);
  }

  // As BuildRetainedWalWithFlushedReferences(), with both values in one
  // batch.
  void BuildRetainedWalWithMixedBatch(const Options& options) {
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"b"}, options);
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[0], "cold", "inline"));
    ASSERT_OK(batch.Put(handles_[1], "large", std::string(500, 'v')));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    RetainWalForDefaultOnly(dbfull()->TEST_LogfileNumber());
  }

  // Flushes "b" past the active WAL `retained_wal` and relocates its blobs.
  void RetainWalForDefaultOnly(uint64_t retained_wal) {
    ASSERT_OK(Flush(1));
    ASSERT_EQ(BlobFiles(handles_[1]).count(retained_wal), 1);
    CompactWithGarbageCollection(handles_[1]);
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      ColumnFamilyData* cfd =
          static_cast_with_check<ColumnFamilyHandleImpl>(handles_[cf])->cfd();
      ASSERT_TRUE(
          cfd->current()->storage_info()->GetBlogWalBlobFiles().empty());
      ASSERT_EQ(cfd->GetLogNumber() > retained_wal, cf == 1);
    }
    ASSERT_OK(env_->FileExists(LogFileName(dbname_, retained_wal)));
  }

  // The logical body size that the MANIFEST records for `blog_number`.
  uint64_t RecordedBlogSize(uint64_t blog_number) {
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      std::map<uint64_t, BlobMetaData> files = BlobFiles(handles_[cf]);
      const auto it = files.find(blog_number);
      if (it != files.end()) {
        return it->second.blob_file_size;
      }
    }
    ADD_FAILURE() << "#" << blog_number << " is not a blob file";
    return 0;
  }
};

TEST_F(DBBlobDirectWriteV2CompatibilityTest, LiveFilesListBlogOnce) {
  Options options = CompatibilityOptions();
  for (BlogState state : kBlogStates) {
    SCOPED_TRACE(BlogStateName(state));
    uint64_t blog_number = 0;
    Contents expected;
    BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                   &expected);
    const bool promoted =
        state == BlogState::kPromotedAndLive || state == BlogState::kPromoted;
    const bool wal =
        state == BlogState::kActive || state == BlogState::kPromotedAndLive;

    LiveFilesStorageInfoOptions no_flush;
    no_flush.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
    std::vector<LiveFileStorageInfo> infos;
    ASSERT_OK(db_->GetLiveFilesStorageInfo(no_flush, &infos));
    int listed = 0;
    for (const LiveFileStorageInfo& info : infos) {
      uint64_t number = 0;
      FileType type = kTempFile;
      ASSERT_TRUE(ParseFileName(info.relative_filename, &number, &type))
          << info.relative_filename;
      if (number != blog_number) {
        continue;
      }
      ++listed;
      ASSERT_EQ("/" + info.relative_filename,
                BlogPath(env_, dbname_, blog_number).substr(dbname_.size()));
      ASSERT_EQ(info.directory, dbname_);
      if (!promoted) {
        ASSERT_EQ(info.file_type, kWalFile);
        continue;
      }
      ASSERT_EQ(info.file_type, kBlobFile);
      if (state == BlogState::kPromoted) {
        // Renamed, immutable, handled whole.
        ASSERT_EQ(info.relative_filename, BlobFileName(blog_number));
        ASSERT_GE(info.size, RecordedBlogSize(blog_number));
        ASSERT_FALSE(info.trim_to_size);
      } else {
        ASSERT_GE(info.size, RecordedBlogSize(blog_number));
      }
    }
    ASSERT_EQ(listed, state == BlogState::kGarbageCollected ? 0 : 1);

    std::vector<std::string> live_files;
    uint64_t manifest_size = 0;
    ASSERT_OK(db_->GetLiveFiles(live_files, &manifest_size,
                                /*flush_memtable=*/false));
    ASSERT_EQ(std::count(live_files.begin(), live_files.end(),
                         LogFileName("", blog_number)),
              state == BlogState::kPromotedAndLive ? 1 : 0);
    ASSERT_EQ(std::count(live_files.begin(), live_files.end(),
                         BlobFileName("", blog_number)),
              state == BlogState::kPromoted ? 1 : 0);

    VectorWalPtr wals;
    ASSERT_OK(db_->GetSortedWalFiles(wals));
    ASSERT_EQ(std::count_if(wals.begin(), wals.end(),
                            [&](const std::unique_ptr<WalFile>& w) {
                              return w->LogNumber() == blog_number;
                            }),
              wal ? 1 : 0);

    // DB-wide blob properties count the shared file once.
    std::set<uint64_t> numbers;
    uint64_t live_size = 0;
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      for (const auto& [number, meta] : BlobFiles(handles_[cf])) {
        if (numbers.insert(number).second) {
          live_size += meta.blob_file_size;
        }
      }
    }
    uint64_t value = 0;
    ASSERT_TRUE(
        db_->GetAggregatedIntProperty(DB::Properties::kNumBlobFiles, &value));
    ASSERT_EQ(value, numbers.size());
    ASSERT_TRUE(db_->GetAggregatedIntProperty(DB::Properties::kLiveBlobFileSize,
                                              &value));
    ASSERT_EQ(value, live_size);
    ASSERT_TRUE(db_->GetAggregatedIntProperty(
        DB::Properties::kTotalBlobFileSize, &value));
    ASSERT_EQ(value, live_size);

    // A flush moves everything out of the WALs: the file is then listed once
    // at its recorded size.
    if (state != BlogState::kGarbageCollected) {
      ASSERT_OK(
          db_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(), &infos));
      ASSERT_EQ(std::count_if(infos.begin(), infos.end(),
                              [&](const LiveFileStorageInfo& info) {
                                return info.file_number == blog_number &&
                                       info.file_type == kBlobFile &&
                                       info.size >=
                                           RecordedBlogSize(blog_number);
                              }),
                1);
    }
  }
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, LiveFilesWithSeparateWalDir) {
  Options options = CompatibilityOptions();
  options.wal_dir = alternative_wal_dir_;
  uint64_t blog_number = 0;
  Contents expected;
  BuildBlogState(options, BlogState::kPromoted, /*write_after=*/true,
                 &blog_number, &expected);
  std::vector<std::string> live_files;
  uint64_t manifest_size = 0;
  ASSERT_EQ(db_->GetLiveFiles(live_files, &manifest_size,
                              /*flush_memtable=*/false)
                .code(),
            Status::Code::kNotSupported);
  std::vector<LiveFileStorageInfo> infos;
  ASSERT_OK(
      db_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(), &infos));
  ASSERT_EQ(std::count_if(infos.begin(), infos.end(),
                          [&](const LiveFileStorageInfo& info) {
                            return info.file_number == blog_number &&
                                   info.file_type == kBlobFile &&
                                   info.directory == alternative_wal_dir_;
                          }),
            1);

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  DestroyCopy(checkpoint_dir);
  Checkpoint* checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
  std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  OpenAndVerify(checkpoint_dir, options, expected);
  DestroyCopy(checkpoint_dir);
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, CheckpointOpensAndVerifies) {
  for (int variant = 0; variant < 3; ++variant) {
    Options options = CompatibilityOptions();
    // Copies must cover the synced sizes the MANIFEST records for WALs, and
    // recycled WALs are copied whole.
    options.track_and_verify_wals_in_manifest = variant == 1;
    options.recycle_log_file_num = variant == 2 ? 2 : 0;
    for (BlogState state :
         {BlogState::kActive, BlogState::kPromotedAndLive, BlogState::kPromoted,
          BlogState::kPromotedRenameWaits, BlogState::kGarbageCollected}) {
      for (uint64_t log_size_for_flush :
           {uint64_t{0}, std::numeric_limits<uint64_t>::max()}) {
        SCOPED_TRACE("variant=" + std::to_string(variant) +
                     " state=" + BlogStateName(state) + " log_size_for_flush=" +
                     std::to_string(log_size_for_flush));
        uint64_t blog_number = 0;
        Contents expected;
        BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                       &expected);
        const std::string checkpoint_dir = dbname_ + "_checkpoint";
        DestroyCopy(checkpoint_dir);
        Checkpoint* checkpoint = nullptr;
        ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
        std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
        ASSERT_OK(
            checkpoint->CreateCheckpoint(checkpoint_dir, log_size_for_flush));
        const bool rename_waits = state == BlogState::kPromotedRenameWaits;
        const bool promoted = state == BlogState::kPromoted || rename_waits;
        const std::string log_path = LogFileName(checkpoint_dir, blog_number);
        const std::string blob_path = BlobFileName(checkpoint_dir, blog_number);
        if (promoted) {
          // Copied under its name in the DB, which is stable while the
          // checkpoint has file deletions disabled.
          uint64_t size = 0;
          ASSERT_OK(
              env_->GetFileSize(rename_waits ? log_path : blob_path, &size));
          ASSERT_GE(size, RecordedBlogSize(blog_number));
          ASSERT_TRUE(env_->FileExists(rename_waits ? blob_path : log_path)
                          .IsNotFound());
        }
        OpenAndVerify(checkpoint_dir, options, expected);
        if (promoted) {
          // The first open renames a copied NNNNNN.log.
          ASSERT_TRUE(env_->FileExists(log_path).IsNotFound());
          ASSERT_OK(env_->FileExists(blob_path));
        }
        // Twice: the first open may promote replayed files.
        OpenAndVerify(checkpoint_dir, options, expected);
        DestroyCopy(checkpoint_dir);
        if (rename_waits) {
          ASSERT_OK(db_->EnableFileDeletions());
          WaitForPurges();
          ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
        }
      }
    }
  }
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, BackupRestores) {
  Options options = CompatibilityOptions();
  const std::string restore_dir = dbname_ + "_restore";
  int backup_round = 0;
  for (BlogState state : kBlogStates) {
    for (int sharing = 0; sharing < 3; ++sharing) {
      for (bool flush_before_backup : {false, true}) {
        for (bool backup_log_files : {true, false}) {
          if (!backup_log_files && !flush_before_backup) {
            // Unflushed data is only in the WALs.
            continue;
          }
          SCOPED_TRACE("state=" + BlogStateName(state) + " sharing=" +
                       std::to_string(sharing) + " flush_before_backup=" +
                       std::to_string(flush_before_backup) +
                       " backup_log_files=" + std::to_string(backup_log_files));
          uint64_t blog_number = 0;
          Contents expected;
          BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                         &expected);
          const std::string backup_dir =
              dbname_ + "_backup_" + std::to_string(++backup_round);
          ASSERT_OK(DestroyDir(env_, backup_dir));
          DestroyCopy(restore_dir);
          BackupEngineOptions backup_options(backup_dir);
          backup_options.backup_log_files = backup_log_files;
          // Shared with checksum naming, shared (blog WAL still uses checksum
          // naming), or private.
          backup_options.share_table_files = sharing != 2;
          backup_options.share_files_with_checksum = sharing == 0;
          BackupEngine* backup_engine = nullptr;
          ASSERT_OK(BackupEngine::Open(env_, backup_options, &backup_engine));
          std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
          CreateBackupOptions create_options;
          create_options.flush_before_backup = flush_before_backup;
          ASSERT_OK(backup_engine->CreateNewBackup(create_options, db_.get()));
          ASSERT_OK(
              backup_engine->VerifyBackup(1, /*verify_with_checksum=*/true));
          ASSERT_OK(backup_engine->RestoreDBFromLatestBackup(restore_dir,
                                                             restore_dir));
          OpenAndVerify(restore_dir, options, expected);
          ASSERT_OK(DestroyDir(env_, backup_dir));
        }
      }
    }
  }
  DestroyCopy(restore_dir);
}

// While file deletions are disabled, a promoted file whose WAL role ended
// keeps its NNNNNN.log name (its rename waits). Copies list it as a blob file
// in wal_dir, copied up to its logical body size; opening a copy renames it
// to NNNNNN.blob and every key reads back.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, CopiesWhileRenameWaits) {
  class LinkRefusingFS : public FileSystemWrapper {
   public:
    explicit LinkRefusingFS(const std::shared_ptr<FileSystem>& base)
        : FileSystemWrapper(base) {}
    const char* Name() const override { return "LinkRefusingFS"; }
    IOStatus LinkFile(const std::string& src, const std::string& dst,
                      const IOOptions& options, IODebugContext* dbg) override {
      if (refuse_links) {
        return IOStatus::NotSupported("links refused");
      }
      return target()->LinkFile(src, dst, options, dbg);
    }
    bool refuse_links = false;
  };
  const std::shared_ptr<LinkRefusingFS> fs =
      std::make_shared<LinkRefusingFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  Options options = CompatibilityOptions();
  options.env = fs_env.get();
  uint64_t blog_number = 0;
  Contents expected;
  BuildBlogState(options, BlogState::kPromotedRenameWaits,
                 /*write_after=*/false, &blog_number, &expected);
  const uint64_t logical_body_size = RecordedBlogSize(blog_number);

  std::vector<LiveFileStorageInfo> infos;
  ASSERT_OK(
      db_->GetLiveFilesStorageInfo(LiveFilesStorageInfoOptions(), &infos));
  std::vector<LiveFileStorageInfo> listed;
  std::copy_if(infos.begin(), infos.end(), std::back_inserter(listed),
               [&](const LiveFileStorageInfo& info) {
                 return info.file_number == blog_number;
               });
  ASSERT_EQ(listed.size(), 1);
  EXPECT_EQ(listed[0].file_type, kBlobFile);
  EXPECT_EQ(listed[0].directory, dbname_);
  EXPECT_EQ(listed[0].relative_filename,
            LogFileName("", blog_number).substr(1));
  // Not the live-WAL sizing: the logical body size, which covers every blob.
  EXPECT_EQ(listed[0].size, logical_body_size);
  EXPECT_TRUE(listed[0].trim_to_size);

  const auto verify_copy = [&](const std::string& path) {
    uint64_t copied_size = 0;
    ASSERT_OK(env_->GetFileSize(LogFileName(path, blog_number), &copied_size));
    ASSERT_EQ(copied_size, logical_body_size);
    OpenAndVerify(path, options, expected);
    ASSERT_TRUE(env_->FileExists(LogFileName(path, blog_number)).IsNotFound());
    ASSERT_OK(env_->FileExists(BlobFileName(path, blog_number)));
    OpenAndVerify(path, options, expected);
  };
  const std::string backup_dir = dbname_ + "_backup";
  const std::string restore_dir = dbname_ + "_restore";
  for (bool flush_before_backup : {false, true}) {
    SCOPED_TRACE("flush_before_backup=" + std::to_string(flush_before_backup));
    ASSERT_OK(DestroyDir(env_, backup_dir));
    DestroyCopy(restore_dir);
    BackupEngineOptions backup_options(backup_dir);
    backup_options.backup_log_files = false;
    BackupEngine* backup_engine = nullptr;
    ASSERT_OK(BackupEngine::Open(env_, backup_options, &backup_engine));
    std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
    CreateBackupOptions create_options;
    create_options.flush_before_backup = flush_before_backup;
    ASSERT_OK(backup_engine->CreateNewBackup(create_options, db_.get()));
    ASSERT_OK(backup_engine->VerifyBackup(1, /*verify_with_checksum=*/true));
    ASSERT_OK(
        backup_engine->RestoreDBFromLatestBackup(restore_dir, restore_dir));
    verify_copy(restore_dir);
  }
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  for (bool refuse_links : {false, true}) {
    SCOPED_TRACE("refuse_links=" + std::to_string(refuse_links));
    fs->refuse_links = refuse_links;
    DestroyCopy(checkpoint_dir);
    Checkpoint* checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
    std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
    ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
    verify_copy(checkpoint_dir);
  }
  fs->refuse_links = false;
  ASSERT_OK(env_->FileExists(LogFileName(dbname_, blog_number)));
  ASSERT_OK(db_->EnableFileDeletions());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_OK(env_->FileExists(BlobFileName(dbname_, blog_number)));
  ASSERT_OK(DestroyDir(env_, backup_dir));
  DestroyCopy(restore_dir);
  DestroyCopy(checkpoint_dir);
  Close();
}

// GetLiveFilesStorageInfo() waits for a rename in progress before it builds
// its list, so every name it returns exists.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, LiveFilesWaitForRename) {
  const std::shared_ptr<BlockingRenameFS> fs =
      std::make_shared<BlockingRenameFS>(env_->GetFileSystem());
  const std::unique_ptr<Env> fs_env(new CompositeEnvWrapper(env_, fs));
  Defer close_db([this]() { Close(); });
  Options options = CompatibilityOptions();
  options.env = fs_env.get();
  uint64_t blog_number = 0;
  Contents expected;
  BuildBlogState(options, BlogState::kPromotedAndLive, /*write_after=*/false,
                 &blog_number, &expected);
  std::vector<LiveFileStorageInfo> infos;
  std::thread lister;
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::DisableFileDeletionsWithLock:WaitForRenames",
        "LiveFilesWaitForRename:Rename"}});
  SyncPoint::GetInstance()->SetCallBack(
      "BlockingRenameFS::RenameFile:Begin", [&](void* /*arg*/) {
        lister = std::thread([&]() {
          // No flush: the rename blocks a flush thread.
          LiveFilesStorageInfoOptions opts;
          opts.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
          ASSERT_OK(db_->GetLiveFilesStorageInfo(opts, &infos));
        });
        TEST_SYNC_POINT("LiveFilesWaitForRename:Rename");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Flush(1));
  WaitForPurges();
  lister.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();
  size_t listed = 0;
  for (const LiveFileStorageInfo& info : infos) {
    if (info.file_number == blog_number) {
      ++listed;
      EXPECT_EQ(info.relative_filename,
                BlobFileName("", blog_number).substr(1));
    }
    ASSERT_OK(env_->FileExists(info.directory + "/" + info.relative_filename))
        << info.relative_filename;
  }
  ASSERT_EQ(listed, 1);
}

// BackupEngine cannot restore a blob file that was a WAL into a separate
// wal_dir, so it refuses to back up a DB whose wal_dir is not the DB
// directory while one exists, and changes nothing.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, BackupRefusesSeparateWalDir) {
  Options options = CompatibilityOptions();
  options.wal_dir = alternative_wal_dir_;
  const std::string backup_dir = dbname_ + "_backup";
  for (BlogState state : {BlogState::kPromotedAndLive, BlogState::kPromoted}) {
    for (bool backup_log_files : {true, false}) {
      SCOPED_TRACE("state=" + BlogStateName(state) +
                   " backup_log_files=" + std::to_string(backup_log_files));
      uint64_t blog_number = 0;
      Contents expected;
      BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                     &expected);
      ASSERT_OK(DestroyDir(env_, backup_dir));
      BackupEngineOptions backup_options(backup_dir);
      backup_options.backup_log_files = backup_log_files;
      BackupEngine* backup_engine = nullptr;
      ASSERT_OK(BackupEngine::Open(env_, backup_options, &backup_engine));
      std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
      CreateBackupOptions create_options;
      create_options.flush_before_backup = true;
      const Status s =
          backup_engine->CreateNewBackup(create_options, db_.get());
      ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
      std::vector<BackupInfo> infos;
      backup_engine->GetBackupInfo(&infos);
      ASSERT_TRUE(infos.empty());
      for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
        VerifyDb(db_.get(), handles_[cf], expected[cf]);
      }
    }
  }
  ASSERT_OK(DestroyDir(env_, backup_dir));
}

// A backup of a DB with the default wal_dir, restored with a separate
// wal_dir: a WAL renamed to a blob file is restored into the DB directory,
// while the MANIFEST says it is in the WAL directory. As for any missing blob
// file, the open succeeds and reads of its values fail; moving the file to
// the WAL directory makes them readable again.
TEST_F(DBBlobDirectWriteV2CompatibilityTest,
       RestoreIntoSeparateWalDirMissesBlobFile) {
  Options options = CompatibilityOptions();
  const std::string backup_dir = dbname_ + "_backup";
  const std::string restore_dir = dbname_ + "_restore";
  const std::string restore_wal_dir = dbname_ + "_restore_wal";
  uint64_t blog_number = 0;
  Contents expected;
  BuildBlogState(options, BlogState::kPromoted, /*write_after=*/true,
                 &blog_number, &expected);
  ASSERT_OK(DestroyDir(env_, backup_dir));
  DestroyCopy(restore_dir);
  ASSERT_OK(DestroyDir(env_, restore_wal_dir));
  BackupEngine* backup_engine = nullptr;
  ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(backup_dir),
                               &backup_engine));
  std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
  CreateBackupOptions create_options;
  create_options.flush_before_backup = true;
  ASSERT_OK(backup_engine->CreateNewBackup(create_options, db_.get()));
  ASSERT_OK(
      backup_engine->RestoreDBFromLatestBackup(restore_dir, restore_wal_dir));
  ASSERT_OK(env_->FileExists(BlobFileName(restore_dir, blog_number)));
  ASSERT_TRUE(env_->FileExists(BlobFileName(restore_wal_dir, blog_number))
                  .IsNotFound());

  Options open_options = options;
  open_options.wal_dir = restore_wal_dir;
  open_options.create_if_missing = false;
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(open_options, restore_dir, ColumnFamilies(open_options),
                     &handles, &db));
  // Written before the file was recorded as a blob file.
  std::string value;
  const Status s = db->Get(ReadOptions(), handles[0], "k00", &value);
  ASSERT_EQ(s.code(), Status::Code::kIOError) << s.ToString();
  for (ColumnFamilyHandle* handle : handles) {
    ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  }
  handles.clear();
  db.reset();

  ASSERT_OK(env_->RenameFile(BlobFileName(restore_dir, blog_number),
                             BlobFileName(restore_wal_dir, blog_number)));
  ASSERT_OK(DB::Open(open_options, restore_dir, ColumnFamilies(open_options),
                     &handles, &db));
  for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
    VerifyDb(db.get(), handles[cf], expected[cf]);
  }
  for (ColumnFamilyHandle* handle : handles) {
    ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  }
  db.reset();
  ASSERT_OK(DestroyDir(env_, backup_dir));
  DestroyCopy(restore_dir);
  ASSERT_OK(DestroyDir(env_, restore_wal_dir));
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, IncrementalBackupSharesBlog) {
  Options options = CompatibilityOptions();
  const std::string backup_dir = dbname_ + "_backup";
  ASSERT_OK(DestroyDir(env_, backup_dir));
  uint64_t blog_number = 0;
  Contents expected;
  BuildBlogState(options, BlogState::kPromoted, /*write_after=*/false,
                 &blog_number, &expected);
  BackupEngineOptions backup_options(backup_dir);
  BackupEngine* backup_engine = nullptr;
  ASSERT_OK(BackupEngine::Open(env_, backup_options, &backup_engine));
  std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(backup_engine->CreateNewBackup(db_.get()));
  }
  std::vector<std::string> shared;
  ASSERT_OK(env_->GetChildren(backup_dir + "/shared_checksum", &shared));
  // Renamed, so named and shared as a blob file.
  const std::string prefix = BlobFileName(blog_number).substr(0, 6) + "_";
  uint64_t blog_copies = 0;
  for (const std::string& name : shared) {
    if (name.rfind(prefix, 0) == 0) {
      ++blog_copies;
      ASSERT_EQ(name.substr(name.size() - 5), ".blob");
    }
  }
  ASSERT_EQ(blog_copies, 1);
  std::vector<BackupInfo> infos;
  backup_engine->GetBackupInfo(&infos, /*include_file_details=*/true);
  ASSERT_EQ(infos.size(), 3);
  for (const BackupInfo& info : infos) {
    uint64_t blog_size = 0;
    for (const BackupFileInfo& file : info.file_details) {
      if (file.relative_filename.find("/" + prefix) != std::string::npos) {
        blog_size += file.size;
      }
    }
    ASSERT_GE(blog_size, RecordedBlogSize(blog_number));
  }
  ASSERT_OK(DestroyDir(env_, backup_dir));
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, BackupRestoreDuringWrites) {
  Options options = CompatibilityOptions();
  options.max_blog_wal_file_size = 16 << 10;
  const std::string backup_dir = dbname_ + "_backup";
  const std::string restore_dir = dbname_ + "_restore";
  ASSERT_OK(DestroyDir(env_, backup_dir));
  DestroyAndReopen(options);
  auto value_of = [](int i) {
    return std::string(200 + i % 300, static_cast<char>('a' + i % 26)) +
           std::to_string(i);
  };
  std::atomic<bool> stop{false};
  std::atomic<int> written{0};
  std::thread writer([&]() {
    for (int i = 0; !stop.load(); ++i) {
      ASSERT_OK(Put(Key(i), value_of(i)));
      written.store(i + 1);
    }
  });
  BackupEngine* backup_engine = nullptr;
  ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(backup_dir),
                               &backup_engine));
  std::unique_ptr<BackupEngine> backup_engine_guard(backup_engine);
  std::vector<int> written_before;
  for (int i = 0; i < 4; ++i) {
    while (written.load() < (i + 1) * 300) {
      std::this_thread::yield();
    }
    written_before.push_back(written.load());
    CreateBackupOptions create_options;
    create_options.flush_before_backup = i % 2 == 1;
    ASSERT_OK(backup_engine->CreateNewBackup(create_options, db_.get()));
  }
  stop.store(true);
  writer.join();
  std::vector<BackupInfo> infos;
  backup_engine->GetBackupInfo(&infos);
  ASSERT_EQ(infos.size(), written_before.size());
  for (size_t b = 0; b < infos.size(); ++b) {
    SCOPED_TRACE("backup " + std::to_string(infos[b].backup_id));
    DestroyCopy(restore_dir);
    ASSERT_OK(backup_engine->RestoreDBFromBackup(infos[b].backup_id,
                                                 restore_dir, restore_dir));
    Options open_options = options;
    open_options.create_if_missing = false;
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(open_options, restore_dir, &db));
    // A prefix of the writes, at least those done before the backup began.
    std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
    int count = 0;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ++count;
    }
    ASSERT_OK(iter->status());
    ASSERT_GE(count, written_before[b]);
    iter.reset();
    for (int i = 0; i < count; ++i) {
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(), Key(i), &value)) << i;
      ASSERT_EQ(value, value_of(i)) << i;
    }
    ASSERT_OK(db->Close());
  }
  ASSERT_OK(DestroyDir(env_, backup_dir));
  DestroyCopy(restore_dir);
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, ReadOnlyOpen) {
  Options options = CompatibilityOptions();
  for (BlogState state : kBlogStates) {
    SCOPED_TRACE(BlogStateName(state));
    uint64_t blog_number = 0;
    Contents expected;
    BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                   &expected);
    Close();
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::OpenForReadOnly(options, dbname_, ColumnFamilies(options),
                                  &handles, &db));
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      VerifyDb(db.get(), handles[cf], expected[cf]);
    }
    for (ColumnFamilyHandle* handle : handles) {
      ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
    }
    db.reset();
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
  }
}

// error_if_wal_file_exists ignores a blog WAL that is only a blob file, but
// not one that a column family still replays.
TEST_F(DBBlobDirectWriteV2CompatibilityTest,
       ReadOnlyWalCheckIgnoresBlobOnlyBlog) {
  Options options = CompatibilityOptions();
  for (BlogState state : {BlogState::kPromotedAndLive, BlogState::kPromoted}) {
    SCOPED_TRACE(BlogStateName(state));
    uint64_t blog_number = 0;
    Contents expected;
    BuildBlogState(options, state, /*write_after=*/false, &blog_number,
                   &expected);
    Close();
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> db;
    Status s = DB::OpenForReadOnly(options, dbname_, ColumnFamilies(options),
                                   &handles, &db,
                                   /*error_if_wal_file_exists=*/true);
    if (state == BlogState::kPromoted) {
      ASSERT_OK(s);
      for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
        VerifyDb(db.get(), handles[cf], expected[cf]);
      }
    } else {
      ASSERT_EQ(s.code(), Status::Code::kCorruption) << s.ToString();
    }
    for (ColumnFamilyHandle* handle : handles) {
      ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
    }
    db.reset();
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
  }
}

// error_if_data_exists_in_wals ignores a blog WAL that is only a blob file,
// so a fully flushed single-file DB qualifies for the compacted read-only DB,
// which does not resolve blob references: it must open as a regular
// read-only DB.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, ReadOnlyOpenOfCompactedDB) {
  Options options = PromotionOptions();
  options.max_open_files = -1;
  DestroyAndReopen(options);
  Random rnd(301);
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 3; ++i) {
    const std::string key = "k" + std::to_string(i);
    expected[key] = rnd.RandomString(500);
    ASSERT_OK(Put(key, expected[key]));
  }
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  ASSERT_OK(Flush());
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  Close();

  std::unique_ptr<DB> db;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &db));
  ASSERT_EQ(db->Put(WriteOptions(), "new", "value").ToString(),
            "Not implemented: Not supported operation in read only mode.");
  VerifyDb(db.get(), db->DefaultColumnFamily(), expected);
}

TEST_F(DBBlobDirectWriteV2CompatibilityTest, WalTrackingAcrossStates) {
  for (bool in_manifest : {true, false}) {
    Options options = CompatibilityOptions();
    options.track_and_verify_wals_in_manifest = in_manifest;
    options.track_and_verify_wals = !in_manifest;
    for (BlogState state : kBlogStates) {
      SCOPED_TRACE(BlogStateName(state) +
                   " in_manifest=" + std::to_string(in_manifest));
      uint64_t blog_number = 0;
      Contents expected;
      BuildBlogState(options, state, /*write_after=*/true, &blog_number,
                     &expected);
      for (int i = 0; i < 2; ++i) {
        ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
        for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
          VerifyDb(db_.get(), handles_[cf], expected[cf]);
        }
      }
    }
  }
}

// Best-efforts recovery of a DB whose blog WAL is recorded as a blob file. As
// without the option, best-efforts recovery replays no WAL, so only flushed
// data survives, and a missing blob file makes it fall back to an earlier
// point in time.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, BestEffortsRecovery) {
  for (BlogState state : {BlogState::kPromoted, BlogState::kPromotedAndLive}) {
    for (bool remove_file : {false, true}) {
      if (remove_file && state != BlogState::kPromoted) {
        continue;
      }
      SCOPED_TRACE(BlogStateName(state) +
                   " remove_file=" + std::to_string(remove_file));
      Options options = CompatibilityOptions();
      uint64_t blog_number = 0;
      Contents expected;
      BuildBlogState(options, state, /*write_after=*/false, &blog_number,
                     &expected);
      Close();
      if (remove_file) {
        ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, blog_number)));
      }
      options.best_efforts_recovery = true;
      ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"},
                                            options));
      for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
        const bool kept =
            !remove_file && (cf == 0 || state == BlogState::kPromoted);
        for (const auto& [key, value] : expected[cf]) {
          ASSERT_EQ(Get(cf, key), kept ? value : "NOT_FOUND") << cf << key;
        }
      }
      Close();
    }
  }
}

// Secondary instances do not support WAL-backed blob files: OpenAsSecondary()
// returns NotSupported while the current Version of a column family records a
// WAL as a blob file, or when a tailed WAL holds a batch with an entry that
// replay inserts referencing its blob records. Once blob GC has removed the
// file, the DB opens as a secondary although its MANIFEST still records the
// file's history. DB followers refuse to read such files.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, SecondaryRefusesBlogWalBlobFiles) {
  Options options = CompatibilityOptions();
  for (BlogState state : kBlogStates) {
    SCOPED_TRACE(BlogStateName(state));
    uint64_t blog_number = 0;
    Contents expected;
    BuildBlogState(options, state, /*write_after=*/false, &blog_number,
                   &expected);
    Options secondary_options = options;
    secondary_options.max_open_files = -1;
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> secondary;
    const Status s = DB::OpenAsSecondary(
        secondary_options, dbname_, dbname_ + "_secondary",
        ColumnFamilies(secondary_options), &handles, &secondary);
    if (state != BlogState::kGarbageCollected) {
      ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
      ASSERT_NE(s.ToString().find(std::to_string(blog_number)),
                std::string::npos)
          << s.ToString();
    } else {
      ASSERT_OK(s);
      for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
        VerifyDb(secondary.get(), handles[cf], expected[cf]);
      }
      for (ColumnFamilyHandle* handle : handles) {
        ASSERT_OK(secondary->DestroyColumnFamilyHandle(handle));
      }
      ASSERT_OK(secondary->Close());
    }
    if (state != BlogState::kPromoted) {
      continue;
    }
    std::unique_ptr<DB> follower;
    ASSERT_OK(DB::OpenAsFollower(options, dbname_ + "_follower", dbname_,
                                 ColumnFamilies(options), &handles, &follower));
    std::string value;
    const Status read = follower->Get(ReadOptions(), handles[0],
                                      expected[0].begin()->first, &value);
    ASSERT_EQ(read.code(), Status::Code::kNotSupported) << read.ToString();
    for (ColumnFamilyHandle* handle : handles) {
      ASSERT_OK(follower->DestroyColumnFamilyHandle(handle));
    }
    ASSERT_OK(follower->Close());
  }
}

// A secondary opened before any blob record is written follows the DB until
// one is: TryCatchUpWithPrimary() returns NotSupported from the first batch
// that references blob records of its WAL on, and while the current Version
// records that WAL as a blob file. Once the primary has flushed the WAL and
// blob GC has removed the file, catch-ups succeed again.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, SecondaryCatchUpRefusesBlogWal) {
  Options options = CompatibilityOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("small", "s"));
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  std::unique_ptr<DB> secondary;
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, dbname_,
                                dbname_ + "_secondary", &secondary));
  auto secondary_get = [&](const std::string& key) {
    std::string value;
    const Status s = secondary->Get(ReadOptions(), key, &value);
    return s.ok() ? value : s.ToString();
  };
  ASSERT_OK(Put("small2", "s2"));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  ASSERT_EQ(secondary_get("small2"), "s2");

  const std::string large(500, 'l');
  ASSERT_OK(Put("large", large));
  const uint64_t blog_number = dbfull()->TEST_LogfileNumber();
  for (int i = 0; i < 2; ++i) {
    const Status s = secondary->TryCatchUpWithPrimary();
    ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
  }
  ASSERT_EQ(secondary_get("large"), Status::NotFound().ToString());
  ASSERT_OK(Flush());
  ASSERT_EQ(BlobFiles(db_->DefaultColumnFamily()).count(blog_number), 1);
  Status s = secondary->TryCatchUpWithPrimary();
  ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();

  CompactWithGarbageCollection(db_->DefaultColumnFamily());
  ASSERT_FALSE(BlogExists(blog_number));
  ASSERT_OK(Put("small3", "s3"));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  ASSERT_EQ(secondary_get("large"), large);
  ASSERT_EQ(secondary_get("small3"), "s3");
  ASSERT_OK(secondary->Close());
}

// A secondary on an otherwise inline-only DB scans no column family at an
// idle catch-up.
TEST_F(DBBlobDirectWriteV2CompatibilityTest,
       IdleSecondaryCatchUpScansNoColumnFamilies) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  DestroyAndReopen(options);
  std::vector<std::string> names;
  names.reserve(32);
  for (int i = 0; i < 32; ++i) {
    names.push_back("cf" + std::to_string(i));
  }
  CreateAndReopenWithCF(names, options);
  names.insert(names.begin(), kDefaultColumnFamilyName);
  options.max_open_files = -1;
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.reserve(names.size());
  for (const std::string& name : names) {
    column_families.emplace_back(name, options);
  }
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<DB> secondary;
  ASSERT_OK(DB::OpenAsSecondary(options, dbname_, dbname_ + "_secondary",
                                column_families, &handles, &secondary));
  int scans = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImplSecondary::CheckNoBlogWalBlobFiles:Scan",
      [&](void* /*arg*/) { ++scans; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  ASSERT_OK(Put(1, "k", "v"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(scans, 0);
  for (ColumnFamilyHandle* handle : handles) {
    ASSERT_OK(secondary->DestroyColumnFamilyHandle(handle));
  }
  ASSERT_OK(secondary->Close());
}

// Replay skips the entries of a column family flushed past their WAL, so
// their references to the WAL's blob records refuse nothing. Run for a
// secondary opened after the WAL is written, and for one that catches up.
class DBBlobDirectWriteV2RetainedWalTest
    : public DBBlobDirectWriteV2CompatibilityTest,
      public testing::WithParamInterface<bool> {};

TEST_P(DBBlobDirectWriteV2RetainedWalTest,
       SecondaryReplaysWalWithFlushedReferences) {
  const bool catch_up = GetParam();
  Options options = CompatibilityOptions();
  options.max_open_files = -1;
  std::unique_ptr<DB> secondary;
  std::vector<ColumnFamilyHandle*> handles;
  auto open_secondary = [&]() {
    return DB::OpenAsSecondary(options, dbname_, dbname_ + "_secondary",
                               ColumnFamilies(options), &handles, &secondary);
  };
  uint64_t retained_wal = 0;
  BuildRetainedWalWithFlushedReferences(
      options,
      [&]() {
        if (catch_up) {
          ASSERT_OK(open_secondary());
        }
      },
      &retained_wal);
  ASSERT_OK(catch_up ? secondary->TryCatchUpWithPrimary() : open_secondary());
  std::string value;
  ASSERT_OK(secondary->Get(ReadOptions(), handles[0], "cold", &value));
  ASSERT_EQ(value, "inline");
  ASSERT_OK(secondary->Get(ReadOptions(), handles[1], "large", &value));
  ASSERT_EQ(value, std::string(500, 'v'));
  for (ColumnFamilyHandle* handle : handles) {
    ASSERT_OK(secondary->DestroyColumnFamilyHandle(handle));
  }
  ASSERT_OK(secondary->Close());
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteV2RetainedWalTest,
                        DBBlobDirectWriteV2RetainedWalTest, testing::Bool());

// With paranoid_checks=false and the option off, the retained WAL replays
// like any WAL: entries of a column family flushed past their WAL are
// skipped, sequence numbers included, and nothing is lost, also when one
// batch holds both an inline value to replay and a reference to skip. The
// reopen after the lenient one finds the same contents.
TEST_F(DBBlobDirectWriteV2CompatibilityTest,
       LenientReplaySkipsFlushedReferences) {
  for (bool mixed_batch : {false, true}) {
    for (WALRecoveryMode mode : kWalRecoveryModes) {
      SCOPED_TRACE("mixed_batch=" + std::to_string(mixed_batch) +
                   " mode=" + std::to_string(static_cast<int>(mode)));
      Options options = CompatibilityOptions();
      if (mixed_batch) {
        BuildRetainedWalWithMixedBatch(options);
      } else {
        uint64_t retained_wal = 0;
        BuildRetainedWalWithFlushedReferences(options, []() {}, &retained_wal);
      }
      const SequenceNumber latest = db_->GetLatestSequenceNumber();
      Close();
      options.blob_direct_write_v2 = false;
      options.wal_recovery_mode = mode;
      for (bool paranoid_checks : {false, true}) {
        options.paranoid_checks = paranoid_checks;
        ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"},
                                              options));
        ASSERT_EQ(db_->GetLatestSequenceNumber(), latest);
        ASSERT_EQ(Get(0, "cold"), "inline");
        ASSERT_EQ(Get(1, "large"), std::string(500, 'v'));
        Close();
      }
    }
  }
}

// A WalFilter never sees a BlobIndex: a batch that references blob records
// of its own WAL fails the open with NotSupported before the filter sees it,
// also when every such reference belongs to a column family flushed past the
// WAL, and also when the batch holds an inline value replay needs. Without
// the filter the DB opens with every key intact.
TEST_F(DBBlobDirectWriteV2CompatibilityTest,
       WalFilterRefusesBatchWithFlushedReferences) {
  for (bool mixed_batch : {false, true}) {
    SCOPED_TRACE("mixed_batch=" + std::to_string(mixed_batch));
    Options options = CompatibilityOptions();
    if (mixed_batch) {
      BuildRetainedWalWithMixedBatch(options);
    } else {
      uint64_t retained_wal = 0;
      BuildRetainedWalWithFlushedReferences(options, []() {}, &retained_wal);
    }
    Close();
    options.blob_direct_write_v2 = false;
    options.wal_recovery_mode = mixed_batch
                                    ? WALRecoveryMode::kSkipAnyCorruptedRecords
                                    : WALRecoveryMode::kAbsoluteConsistency;
    CountingWalFilter filter;
    options.wal_filter = &filter;
    const Status s =
        TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
    ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
    ASSERT_NE(s.ToString().find("wal_filter"), std::string::npos);
    // With separate batches the filter sees the inline batch first; with a
    // mixed batch, refusal comes before the filter sees any batch.
    ASSERT_EQ(filter.records, mixed_batch ? 0 : 1);
    ASSERT_EQ(filter.unreadable_records, 0);
    options.wal_filter = nullptr;
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
    ASSERT_EQ(Get(0, "cold"), "inline");
    ASSERT_EQ(Get(1, "large"), std::string(500, 'v'));
    Close();
  }
}

// GetUpdatesSince() creates the decoder getter of a WAL's blob records at the
// first value it takes from them: reading a legacy WAL, or a blog WAL whose
// batches reference none of its blob records, creates none.
TEST_F(DBBlobDirectWriteV2Test,
       HistoryCreatesBlobDecoderGetterAtFirstReference) {
  struct Case {
    bool blog_format;
    bool separate;
    int expected_getters;
  };
  for (const Case& c :
       {Case{false, false, 0}, Case{true, false, 0}, Case{true, true, 1}}) {
    SCOPED_TRACE("blog_format=" + std::to_string(c.blog_format) +
                 " separate=" + std::to_string(c.separate));
    Options options = c.separate ? BdwV2Options() : CurrentOptions();
    options.create_if_missing = true;
    options.use_blog_format_for_wals = c.blog_format;
    DestroyAndReopen(options);
    const std::string value(c.separate ? 600 : 10, 'v');
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(Put("key" + std::to_string(i), value));
    }
    std::atomic<int> getters{0};
    SyncPoint::GetInstance()->SetCallBack("NewWalBlobDecompressorGetter",
                                          [&](void*) { ++getters; });
    SyncPoint::GetInstance()->EnableProcessing();
    std::unique_ptr<WalIterator> iter;
    ASSERT_OK(db_->GetUpdatesSince(1, &iter));
    int batches = 0;
    for (; iter->Valid(); iter->Next()) {
      ++batches;
    }
    ASSERT_OK(iter->status());
    iter.reset();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(batches, 3);
    ASSERT_EQ(getters.load(), c.expected_getters);
    Close();
  }
}

// With the sequence gap filler before the blob preamble, GetUpdatesSince()
// delivers the value of the batch after the filler.
TEST_F(DBBlobDirectWriteV2Test, GapFillerKeepsHistoryExpanded) {
  struct Counter : public WriteBatch::Handler {
    std::map<std::string, std::string> puts;
    int indexes = 0;
    Status PutCF(uint32_t, const Slice& key, const Slice& v) override {
      puts[key.ToString()] = v.ToString();
      return Status::OK();
    }
    Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
      ++indexes;
      return Status::OK();
    }
  };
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

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(3, &iter));
  ASSERT_TRUE(iter->Valid());
  BatchResult result = iter->GetBatch();
  ASSERT_EQ(result.sequence, 3U);
  Counter history;
  ASSERT_OK(result.writeBatchPtr->Iterate(&history));
  ASSERT_EQ(history.indexes, 0);
  ASSERT_EQ(history.puts,
            (std::map<std::string, std::string>{{"logged", value}}));
  iter.reset();

  Reopen(options);
  ASSERT_EQ(Get("logged"), value);
}

// GetUpdatesSince() delivers the values of BlobIndex entries into blog WALs
// named NNNNNN.log: the shared file in each state that keeps that name, and a
// later WAL recorded as a blob file, both kept by disabling file deletions
// before the flushes that end their WAL role. A file renamed to NNNNNN.blob,
// or garbage collected, is not in the history, which then starts at the next
// WAL; once file deletions are enabled, the renames leave only the active WAL.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, GetUpdatesSinceExpandsValues) {
  // A Put, a PutEntity or a BlobIndex the iterator delivered.
  struct Update {
    uint32_t cf;
    std::string key;
    std::string value;
    bool operator==(const Update& other) const {
      return cf == other.cf && key == other.key && value == other.value;
    }
  };
  struct Collector : public WriteBatch::Handler {
    std::vector<Update>* updates = nullptr;
    int* blob_indexes = nullptr;
    Status PutCF(uint32_t cf, const Slice& key, const Slice& value) override {
      updates->push_back({cf, key.ToString(), value.ToString()});
      return Status::OK();
    }
    Status PutEntityCF(uint32_t cf, const Slice& key,
                       const Slice& entity) override {
      WideColumns columns;
      Status s = WideColumnSerialization::DeserializeSimple(entity, columns);
      if (!s.ok()) {
        return s;
      }
      std::string flattened;
      for (const WideColumn& column : columns) {
        flattened +=
            column.name().ToString() + "=" + column.value().ToString() + ";";
      }
      updates->push_back({cf, key.ToString(), flattened});
      return Status::OK();
    }
    Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
      ++*blob_indexes;
      return Status::OK();
    }
  };

  for (bool compress : {false, true}) {
    if (compress && SupportedBlobCompression() == kNoCompression) {
      continue;
    }
    Options options = CompatibilityOptions();
    if (compress) {
      options.blob_compression_type = SupportedBlobCompression();
    }
    for (BlogState state :
         {BlogState::kActive, BlogState::kPromotedAndLive,
          BlogState::kPromotedRenameWaits, BlogState::kPromoted,
          BlogState::kGarbageCollected}) {
      SCOPED_TRACE(BlogStateName(state) +
                   " compress=" + std::to_string(compress));
      uint64_t blog_number = 0;
      Contents expected;
      BuildBlogState(options, state, /*write_after=*/false, &blog_number,
                     &expected);
      if (state != BlogState::kPromotedRenameWaits) {
        ASSERT_OK(db_->DisableFileDeletions());
      }
      // Then a WAL with an entity with a large column, recorded as a blob
      // file by its flush while the shared file may still be one, and the
      // active WAL.
      Random rnd(5);
      const std::string column_value = rnd.RandomString(700);
      ASSERT_OK(db_->PutEntity(WriteOptions(), handles_[0], "entity",
                               {{"big", column_value}, {"small", "x"}}));
      ASSERT_OK(Flush(0));
      ASSERT_OK(Flush(1));
      const std::string last_value = rnd.RandomString(600);
      ASSERT_OK(Put(1, "last", last_value));
      ASSERT_OK(dbfull()->TEST_WaitForPurge());

      std::vector<Update> want;
      for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
        for (int i = 0; i < 4; ++i) {
          const std::string key = "k" + std::to_string(cf) + std::to_string(i);
          want.push_back({lossless_cast<uint32_t>(cf), key, expected[cf][key]});
        }
        const std::string small_key = "s" + std::to_string(cf);
        want.push_back({lossless_cast<uint32_t>(cf), small_key, "small"});
      }
      // BuildBlogState() writes all of "default", then all of "b".
      const bool shared_file_gone = state == BlogState::kPromoted ||
                                    state == BlogState::kGarbageCollected;
      ASSERT_EQ(env_->FileExists(LogFileName(dbname_, blog_number)).ok(),
                !shared_file_gone);
      std::vector<Update> in_write_order;
      if (!shared_file_gone) {
        in_write_order = want;
      }
      in_write_order.push_back(
          {0, "entity", "big=" + column_value + ";small=x;"});
      in_write_order.push_back({1, "last", last_value});

      auto verify_history = [&](bool from_start,
                                const std::vector<Update>& want_updates) {
        std::vector<Update> updates;
        int blob_indexes = 0;
        std::unique_ptr<WalIterator> iter;
        ASSERT_OK(db_->GetUpdatesSince(1, &iter));
        // Any start unless it is the first WAL's; contiguous from there.
        SequenceNumber expected_seq = from_start ? 1 : 0;
        for (; iter->Valid(); iter->Next()) {
          BatchResult batch = iter->GetBatch();
          if (expected_seq != 0) {
            ASSERT_EQ(batch.sequence, expected_seq);
          }
          expected_seq = batch.sequence +
                         WriteBatchInternal::Count(batch.writeBatchPtr.get());
          Collector collector;
          collector.updates = &updates;
          collector.blob_indexes = &blob_indexes;
          ASSERT_OK(batch.writeBatchPtr->Iterate(&collector));
        }
        ASSERT_OK(iter->status());
        ASSERT_EQ(blob_indexes, 0);
        ASSERT_EQ(updates.size(), want_updates.size());
        for (size_t i = 0; i < updates.size(); ++i) {
          ASSERT_TRUE(updates[i] == want_updates[i])
              << i << ": " << updates[i].key << " vs " << want_updates[i].key;
        }
      };
      verify_history(!shared_file_gone, in_write_order);
      ASSERT_OK(db_->EnableFileDeletions());
      ASSERT_OK(dbfull()->TEST_WaitForPurge());
      verify_history(/*from_start=*/false, {in_write_order.back()});
    }
  }
}

// A WalFilter is refused while a blog WAL whose batches reference its blob
// records is replayed (kActive: by both column families; kPromotedAndLive:
// by "b"), and accepted once no column family replays it (kPromoted). The
// DB then opens without the filter with every value intact.
TEST_F(DBBlobDirectWriteV2CompatibilityTest, WalFilterRefusedWhileReplayed) {
  for (BlogState state : {BlogState::kActive, BlogState::kPromotedAndLive,
                          BlogState::kPromoted}) {
    SCOPED_TRACE(BlogStateName(state));
    Options options = CompatibilityOptions();
    uint64_t blog_number = 0;
    Contents expected;
    BuildBlogState(options, state, /*write_after=*/false, &blog_number,
                   &expected);
    Close();
    options.blob_direct_write_v2 = false;
    options.avoid_flush_during_recovery = true;
    CountingWalFilter filter;
    options.wal_filter = &filter;
    const Status s =
        TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
    if (state == BlogState::kPromoted) {
      ASSERT_OK(s);
    } else {
      ASSERT_EQ(s.code(), Status::Code::kNotSupported) << s.ToString();
      options.wal_filter = nullptr;
      ReopenWithColumnFamilies({kDefaultColumnFamilyName, "b"}, options);
    }
    for (int cf = 0; cf < kNumColumnFamilies; ++cf) {
      VerifyContents(handles_[cf], expected[cf]);
    }
    Close();
  }
}

// ResolveWalBlobReferences(), which builds the batch GetUpdatesSince()
// delivers, keeps the type of each begin-prepare marker,
// including WritePrepared's (kTypeBeginPersistedPrepareXID), which
// WriteBatch::Handler::MarkBeginPrepare() does not tell from WriteCommitted's.
// No write path separates values of the 2PC policies that use it today
// (seq_per_batch), so the batch is built here.
TEST(DBBlobDirectWriteV2WalExpansionTest, KeepsBeginPrepareMarkerTypes) {
  constexpr uint64_t kWalNumber = 7;
  constexpr uint64_t kPayloadOffset = 100;
  const std::string value = "separated value";
  BlogPreambleBlobs blobs;
  blobs.Add(kPayloadOffset, kNoCompression, value, WalBlobRetention::kPayloads);
  std::string blob_index;
  BlobIndex::EncodeBlob(&blob_index, kWalNumber, kPayloadOffset, value.size(),
                        kNoCompression);

  // A plain separated value, then one prepare section per write policy and
  // a commit marker, as one WAL record can hold them. The expected batch has
  // the value inline.
  WriteBatch built;
  WriteBatch expected;
  ASSERT_OK(WriteBatchInternal::PutBlobIndex(&built, 0, "plain", blob_index));
  ASSERT_OK(WriteBatchInternal::Put(&expected, 0, "plain", value));
  struct Policy {
    bool write_after_commit;
    bool unprepared;
  };
  // WriteCommitted, WritePrepared, WriteUnprepared.
  const std::array<Policy, 3> policies = {
      {{true, false}, {false, false}, {false, true}}};
  for (size_t i = 0; i < policies.size(); ++i) {
    const std::string key = "k" + std::to_string(i);
    const std::string xid = "xid" + std::to_string(i);
    for (WriteBatch* b : {&built, &expected}) {
      ASSERT_OK(WriteBatchInternal::InsertBeginPrepare(
          b, policies[i].write_after_commit, policies[i].unprepared));
      ASSERT_OK(b == &built
                    ? WriteBatchInternal::PutBlobIndex(b, 0, key, blob_index)
                    : WriteBatchInternal::Put(b, 0, key, value));
      ASSERT_OK(WriteBatchInternal::InsertEndPrepare(b, xid));
    }
  }
  for (WriteBatch* b : {&built, &expected}) {
    ASSERT_OK(WriteBatchInternal::MarkCommit(b, "xid0"));
    WriteBatchInternal::SetSequence(b, 42);
  }
  // As read from a WAL.
  WriteBatch batch;
  ASSERT_OK(WriteBatchInternal::SetContents(&batch, built.Data()));

  WriteBatch expanded;
  bool references_wal = false;
  ASSERT_OK(ResolveWalBlobReferences(batch, kWalNumber, blobs,
                                     /*decompressor=*/nullptr, &expanded,
                                     &references_wal));
  ASSERT_TRUE(references_wal);
  ASSERT_EQ(expanded.Data(), expected.Data());
}

// ResolveWalBlobReferences() by case: a batch without references to the WAL
// is not copied; resolved references become values; an unresolved reference
// fails the call; references to other files and values that do not decode
// are copied.
TEST(DBBlobDirectWriteV2WalExpansionTest, ResolvesReferencesPerEntry) {
  constexpr uint64_t kWal = 7;
  const std::string v1 = "value one";
  const std::string v2 = "value two";
  BlogPreambleBlobs blobs;
  blobs.Add(100, kNoCompression, v1, WalBlobRetention::kPayloads);
  blobs.Add(200, kNoCompression, v2, WalBlobRetention::kPayloads);
  const BlogPreambleBlobs no_blobs;
  auto index = [](uint64_t file, uint64_t offset, uint64_t size) {
    std::string encoded;
    BlobIndex::EncodeBlob(&encoded, file, offset, size, kNoCompression);
    return encoded;
  };
  BlobIndex other_file;
  ASSERT_OK(other_file.DecodeFrom(index(5, 100, v1.size())));
  BlobIndex wal_column;
  ASSERT_OK(wal_column.DecodeFrom(index(kWal, 200, v2.size())));
  BlobIndex lost_column;
  ASSERT_OK(lost_column.DecodeFrom(index(kWal, 300, 4)));
  auto entity = [](const std::vector<std::pair<size_t, BlobIndex>>& blob_cols) {
    std::string encoded;
    EXPECT_OK(WideColumnSerialization::SerializeV2(
        WideColumns{{"a", "inline"}, {"b", ""}, {"c", ""}}, blob_cols,
        encoded));
    return encoded;
  };
  std::string resolved_entity;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      WideColumns{{"a", "inline"}, {"b", v2}, {"c", ""}},
      std::vector<std::pair<size_t, BlobIndex>>{{2, other_file}},
      resolved_entity));

  struct Case {
    const char* name;
    std::function<void(WriteBatch*)> build;
    const BlogPreambleBlobs* pool;
    bool references_wal;
    // Expected batch; null: Corruption.
    std::function<void(WriteBatch*)> expected;
  };
  auto other = [&](WriteBatch* b) {
    ASSERT_OK(WriteBatchInternal::Put(b, 0, "put", "p"));
    ASSERT_OK(WriteBatchInternal::PutBlobIndex(b, 0, "other",
                                               index(5, 100, v1.size())));
    ASSERT_OK(WriteBatchInternal::PutBlobIndex(b, 0, "bad", "x"));
  };
  auto resolved = [&](WriteBatch* b) {
    other(b);
    ASSERT_OK(WriteBatchInternal::Put(b, 1, "k1", v1));
    ASSERT_OK(
        WriteBatchInternal::PutEntitySerialized(b, 0, "e", resolved_entity));
  };
  auto with_refs = [&](WriteBatch* b) {
    other(b);
    ASSERT_OK(WriteBatchInternal::PutBlobIndex(b, 1, "k1",
                                               index(kWal, 100, v1.size())));
    ASSERT_OK(WriteBatchInternal::PutEntitySerialized(
        b, 0, "e", entity({{1, wal_column}, {2, other_file}})));
  };
  auto with_lost = [&](WriteBatch* b) {
    with_refs(b);
    ASSERT_OK(WriteBatchInternal::PutEntitySerialized(
        b, 0, "lost_entity", entity({{1, lost_column}})));
    ASSERT_OK(
        WriteBatchInternal::PutBlobIndex(b, 0, "lost", index(kWal, 9, 9)));
  };
  const std::vector<Case> cases{
      {"no references", other, &blobs, false, nullptr},
      {"all resolved", with_refs, &blobs, true, resolved},
      {"some lost", with_lost, &blobs, true, nullptr},
      {"empty pool", with_refs, &no_blobs, true, nullptr},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    WriteBatch input;
    c.build(&input);
    WriteBatchInternal::SetSequence(&input, 42);
    WriteBatch expanded;
    ASSERT_OK(WriteBatchInternal::Put(&expanded, 0, "untouched", "u"));
    const std::string before = expanded.Data();
    bool references_wal = false;
    Status s = ResolveWalBlobReferences(input, kWal, *c.pool, nullptr,
                                        &expanded, &references_wal);
    ASSERT_EQ(references_wal, c.references_wal);
    ASSERT_EQ(BatchReferencesWal(input.Data(), kWal), c.references_wal);
    if (!c.references_wal) {
      ASSERT_OK(s);
      ASSERT_EQ(expanded.Data(), before);
      continue;
    }
    if (!c.expected) {
      ASSERT_EQ(s.code(), Status::Code::kCorruption);
      continue;
    }
    ASSERT_OK(s);
    WriteBatch expected;
    c.expected(&expected);
    WriteBatchInternal::SetSequence(&expected, 42);
    ASSERT_EQ(expanded.Data(), expected.Data());
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
