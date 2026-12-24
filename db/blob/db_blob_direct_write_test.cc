//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cache/compressed_secondary_cache.h"
#include "db/blob/blob_constants.h"
#include "db/blob/blob_file_addition.h"
#include "db/blob/blob_file_garbage.h"
#include "db/blob/blob_file_meta.h"
#include "db/blob/blob_file_partition_manager.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/blob/blob_log_sequential_reader.h"
#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/db_with_timestamp_test_util.h"
#include "db/memtable_list.h"
#include "db/version_set.h"
#include "db/wide/wide_column_test_util.h"
#include "env/composite_env_wrapper.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "file/random_access_file_reader.h"
#include "port/stack_trace.h"
#include "rocksdb/blob_file_partition_strategy.h"
#include "rocksdb/comparator.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#include "rocksdb/iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/sst_file_manager.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/status.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/trace_reader_writer.h"
#include "rocksdb/trace_record.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/options_util.h"
#include "rocksdb/utilities/replayer.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/wal_filter.h"
#include "rocksdb/wide_columns.h"
#include "rocksdb/write_batch.h"
#include "rocksdb/write_buffer_manager.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/cast_util.h"
#include "util/compression.h"
#include "util/defer.h"
#include "utilities/fault_injection_env.h"
#include "utilities/fault_injection_fs.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

class FixedBlobDirectWritePartitionStrategy : public BlobFilePartitionStrategy {
 public:
  using BlobFilePartitionStrategy::SelectPartition;

  explicit FixedBlobDirectWritePartitionStrategy(uint32_t partition)
      : partition_(partition) {}

  const char* Name() const override {
    return "FixedBlobDirectWritePartitionStrategy";
  }

  uint32_t SelectPartition(uint32_t /*num_partitions*/,
                           uint32_t /*column_family_id*/, const Slice& /*key*/,
                           const Slice& /*value*/) override {
    return partition_;
  }

 private:
  const uint32_t partition_;
};

class RecordingBlobDirectWritePartitionStrategy
    : public BlobFilePartitionStrategy {
 public:
  using BlobFilePartitionStrategy::SelectPartition;

  struct Call {
    uint32_t num_partitions = 0;
    uint32_t column_family_id = 0;
    std::string key;
    std::string value;
    uint32_t selected_partition = 0;
    uint64_t call_count = 0;
  };

  explicit RecordingBlobDirectWritePartitionStrategy(uint32_t partition)
      : partition_(partition) {}

  const char* Name() const override {
    return "RecordingBlobDirectWritePartitionStrategy";
  }

  uint32_t SelectPartition(uint32_t num_partitions, uint32_t column_family_id,
                           const Slice& key, const Slice& value) override {
    std::lock_guard<std::mutex> lock(mutex_);
    calls_.push_back({num_partitions, column_family_id, key.ToString(),
                      value.ToString(), partition_,
                      static_cast<uint64_t>(calls_.size()) + 1});
    return partition_;
  }

  std::vector<Call> GetCalls() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return calls_;
  }

 private:
  const uint32_t partition_;
  mutable std::mutex mutex_;
  std::vector<Call> calls_;
};

namespace {

// Compares user keys without regard to ASCII case, so "Key" and "key" are the
// same user key with different bytes. Tests use it to check that blob reads
// verify the key bytes that were written, not the bytes of the lookup key.
class CaseInsensitiveComparator : public Comparator {
 public:
  const char* Name() const override {
    return "DBBlobDirectWriteTest.CaseInsensitiveComparator";
  }

  int Compare(const Slice& a, const Slice& b) const override {
    const size_t min_size = std::min(a.size(), b.size());
    for (size_t i = 0; i < min_size; ++i) {
      const int ca = std::tolower(static_cast<unsigned char>(a[i]));
      const int cb = std::tolower(static_cast<unsigned char>(b[i]));
      if (ca != cb) {
        return ca < cb ? -1 : 1;
      }
    }
    if (a.size() == b.size()) {
      return 0;
    }
    return a.size() < b.size() ? -1 : 1;
  }

  // Leaving the keys unchanged is always a valid separator and successor.
  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}
  void FindShortSuccessor(std::string* /*key*/) const override {}
};

// Matches BlobDB file names so the test filesystem can special-case only active
// blob files without changing unrelated file opens.
bool IsBlobFilePath(const std::string& fname) {
  const size_t basename_pos = fname.find_last_of("/\\");
  const std::string basename = basename_pos == std::string::npos
                                   ? fname
                                   : fname.substr(basename_pos + 1);
  uint64_t file_number = 0;
  FileType file_type = kWalFile;
  return ParseFileName(basename, &file_number, &file_type) &&
         file_type == kBlobFile;
}

class BlobFileChecksumCapturingFileSystem : public FileSystemWrapper {
 public:
  explicit BlobFileChecksumCapturingFileSystem(
      const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}

  static const char* kClassName() {
    return "BlobFileChecksumCapturingFileSystem";
  }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    if (IsBlobFilePath(fname)) {
      std::lock_guard<std::mutex> lock(mu_);
      file_checksum_ = opts.file_checksum;
      file_checksum_func_name_ = opts.file_checksum_func_name;
      ++capture_count_;
    }
    return target()->NewRandomAccessFile(fname, opts, result, dbg);
  }

  void Reset() {
    std::lock_guard<std::mutex> lock(mu_);
    file_checksum_.clear();
    file_checksum_func_name_.clear();
    capture_count_ = 0;
  }

  std::string GetFileChecksum() const {
    std::lock_guard<std::mutex> lock(mu_);
    return file_checksum_;
  }

  std::string GetFileChecksumFuncName() const {
    std::lock_guard<std::mutex> lock(mu_);
    return file_checksum_func_name_;
  }

  int GetCaptureCount() const {
    std::lock_guard<std::mutex> lock(mu_);
    return capture_count_;
  }

 private:
  mutable std::mutex mu_;
  std::string file_checksum_;
  std::string file_checksum_func_name_;
  int capture_count_ = 0;
};

// Keeps track of when an active blob file stops being writer-visible so the
// test filesystem can model current-size visibility only while the file remains
// active.
class ActiveBlobVisibilityWritableFile : public FSWritableFileOwnerWrapper {
 public:
  ActiveBlobVisibilityWritableFile(std::unique_ptr<FSWritableFile>&& target,
                                   std::function<void()> on_close)
      : FSWritableFileOwnerWrapper(std::move(target)),
        on_close_(std::move(on_close)) {}

  ~ActiveBlobVisibilityWritableFile() override { DeactivateOnce(); }

  IOStatus Close(const IOOptions& options, IODebugContext* dbg) override {
    IOStatus s = target()->Close(options, dbg);
    DeactivateOnce();
    return s;
  }

 private:
  void DeactivateOnce() {
    if (on_close_) {
      on_close_();
      on_close_ = nullptr;
    }
  }

  std::function<void()> on_close_;
};

// Simulates a remote readable file whose GetFileSize() either exposes the live
// on-disk size for default-contract active blobs or hides it for
// append-only-no-readers files.
class ActiveBlobVisibilityRandomAccessFile
    : public FSRandomAccessFileOwnerWrapper {
 public:
  ActiveBlobVisibilityRandomAccessFile(
      std::unique_ptr<FSRandomAccessFile>&& target, bool expose_current_size,
      std::shared_ptr<FileSystem> underlying_fs, std::string fname)
      : FSRandomAccessFileOwnerWrapper(std::move(target)),
        expose_current_size_(expose_current_size),
        underlying_fs_(std::move(underlying_fs)),
        fname_(std::move(fname)) {}

  IOStatus GetFileSize(uint64_t* result) override {
    if (!expose_current_size_) {
      *result = 0;
      return IOStatus::OK();
    }
    // Delegate to the underlying FS path-level GetFileSize (bypassing the
    // wrapper that reports 0 for active blobs) to simulate a remote FS that
    // exposes the current file size through the open handle.
    return underlying_fs_->GetFileSize(fname_, IOOptions(), result,
                                       /*dbg=*/nullptr);
  }

 private:
  const bool expose_current_size_;
  std::shared_ptr<FileSystem> underlying_fs_;
  std::string fname_;
};

// Models a remote filesystem where active direct-write blobs are only
// reader-visible when the writer does not promise no concurrent readers.
class RemoteBlobVisibilityFileSystem : public FileSystemWrapper {
 public:
  explicit RemoteBlobVisibilityFileSystem(const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}

  static const char* kClassName() { return "RemoteBlobVisibilityFileSystem"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewWritableFile(const std::string& fname, const FileOptions& opts,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    std::unique_ptr<FSWritableFile> file;
    IOStatus s = target()->NewWritableFile(fname, opts, &file, dbg);
    if (!s.ok() || !IsBlobFilePath(fname)) {
      *result = std::move(file);
      return IOStatus(std::move(s));
    }

    const bool has_no_reopen_for_write_contract = HasFileOpenContract(
        opts.open_contract, FileOpenContract::kNoReopenForWrite);
    const bool has_no_readers_while_open_for_write_contract =
        HasFileOpenContract(opts.open_contract,
                            FileOpenContract::kNoReadersWhileOpenForWrite);
    {
      std::lock_guard<std::mutex> lock(mu_);
      saw_no_reopen_for_write_writer_contract_ |=
          has_no_reopen_for_write_contract;
      saw_no_readers_while_open_for_write_writer_contract_ |=
          has_no_readers_while_open_for_write_contract;
      if (!has_no_readers_while_open_for_write_contract) {
        active_blob_paths_.insert(fname);
      }
    }

    if (has_no_readers_while_open_for_write_contract) {
      *result = std::move(file);
      return IOStatus::OK();
    }

    result->reset(new ActiveBlobVisibilityWritableFile(
        std::move(file), [this, tracked_path = std::string(fname)]() {
          DeactivateBlobPath(tracked_path);
        }));
    return IOStatus::OK();
  }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    std::unique_ptr<FSRandomAccessFile> file;
    IOStatus s = target()->NewRandomAccessFile(fname, opts, &file, dbg);
    if (!s.ok() || !IsBlobFilePath(fname)) {
      *result = std::move(file);
      return IOStatus(std::move(s));
    }

    const bool has_no_readers_while_open_for_write_contract =
        HasFileOpenContract(opts.open_contract,
                            FileOpenContract::kNoReadersWhileOpenForWrite);
    const bool active_blob = IsActiveBlobPath(fname);
    {
      std::lock_guard<std::mutex> lock(mu_);
      saw_no_readers_while_open_for_write_reader_contract_ |=
          has_no_readers_while_open_for_write_contract;
    }

    if (!active_blob) {
      *result = std::move(file);
      return IOStatus::OK();
    }

    result->reset(new ActiveBlobVisibilityRandomAccessFile(
        std::move(file), !has_no_readers_while_open_for_write_contract, target_,
        fname));
    return IOStatus::OK();
  }

  IOStatus GetFileSize(const std::string& fname, const IOOptions& options,
                       uint64_t* file_size, IODebugContext* dbg) override {
    if (IsActiveBlobPath(fname)) {
      *file_size = 0;
      return IOStatus::OK();
    }
    return target()->GetFileSize(fname, options, file_size, dbg);
  }

  bool SawNoReopenForWriteWriterContract() const {
    std::lock_guard<std::mutex> lock(mu_);
    return saw_no_reopen_for_write_writer_contract_;
  }

  bool SawNoReadersWhileOpenForWriteWriterContract() const {
    std::lock_guard<std::mutex> lock(mu_);
    return saw_no_readers_while_open_for_write_writer_contract_;
  }

  bool SawNoReadersWhileOpenForWriteReaderContract() const {
    std::lock_guard<std::mutex> lock(mu_);
    return saw_no_readers_while_open_for_write_reader_contract_;
  }

 private:
  void DeactivateBlobPath(const std::string& fname) {
    std::lock_guard<std::mutex> lock(mu_);
    active_blob_paths_.erase(fname);
  }

  bool IsActiveBlobPath(const std::string& fname) const {
    std::lock_guard<std::mutex> lock(mu_);
    return active_blob_paths_.find(fname) != active_blob_paths_.end();
  }

  mutable std::mutex mu_;
  bool saw_no_reopen_for_write_writer_contract_ = false;
  bool saw_no_readers_while_open_for_write_writer_contract_ = false;
  bool saw_no_readers_while_open_for_write_reader_contract_ = false;
  std::unordered_set<std::string> active_blob_paths_;
};

// Sets `callback` on both blob file sync points: BlobLogWriter::Sync() (a
// seal, or a sync under the manager mutex) and
// BlobLogWriter::SyncWithoutFlush() (a sync without the manager mutex, see
// BlobFilePartitionManager).
void SetBlobFileSyncCallBack(const std::function<void(void*)>& callback) {
  SyncPoint::GetInstance()->SetCallBack("BlobLogWriter::Sync", callback);
  SyncPoint::GetInstance()->SetCallBack("BlobLogWriter::SyncWithoutFlush",
                                        callback);
}

}  // namespace

class DBBlobDirectWriteTest : public DBTestBase {
 protected:
  DBBlobDirectWriteTest()
      : DBTestBase("db_blob_direct_write_test", /* env_do_fsync */ false) {}

  Options GetBlobDirectWriteCompatibleOptions() {
    return wide_column_test_util::GetBlobDirectWriteCompatibleOptions(
        GetDefaultOptions());
  }

  Options GetDirectWriteOptions() {
    return wide_column_test_util::GetDirectWriteOptions(GetDefaultOptions());
  }

  // Calls GetMergeOperands() for `key` in the default column family, with
  // room for `max_operands` operands, and returns the operands as strings.
  Status GetMergeOperandsForTest(const ReadOptions& read_options,
                                 const std::string& key, int max_operands,
                                 std::vector<std::string>* operands) {
    std::vector<PinnableSlice> slices(static_cast<size_t>(max_operands));
    GetMergeOperandsOptions merge_operands_options;
    merge_operands_options.expected_max_number_of_operands = max_operands;
    int number_of_operands = 0;
    const Status s = db_->GetMergeOperands(
        read_options, db_->DefaultColumnFamily(), key, slices.data(),
        &merge_operands_options, &number_of_operands);
    operands->clear();
    if (s.ok()) {
      for (int i = 0; i < number_of_operands; ++i) {
        operands->push_back(slices[i].ToString());
      }
    }
    return s;
  }

  // Returns how many times `fn` syncs a blob file (BlobLogWriter::Sync() or
  // BlobLogWriter::SyncWithoutFlush()).
  // Sealing a file syncs it once, in AppendFooter().
  int CountBlobFileSyncs(const std::function<void()>& fn) {
    std::atomic<int> syncs{0};
    SetBlobFileSyncCallBack([&](void* /*arg*/) { ++syncs; });
    SyncPoint::GetInstance()->EnableProcessing();
    fn();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    return syncs.load();
  }

  size_t CountBlobFiles() {
    std::vector<std::string> files;
    EXPECT_OK(env_->GetChildren(dbname_, &files));

    size_t blob_files = 0;
    for (const auto& file : files) {
      if (file.size() > 5 && file.substr(file.size() - 5) == ".blob") {
        ++blob_files;
      }
    }
    return blob_files;
  }

  Status ReadBlobFileHeader(uint64_t blob_file_number, BlobLogHeader* header) {
    assert(header != nullptr);

    std::unique_ptr<FSRandomAccessFile> file;
    FileOptions file_options;
    constexpr IODebugContext* dbg = nullptr;
    const std::string blob_file_path = BlobFileName(dbname_, blob_file_number);
    FileSystem* fs = env_->GetFileSystem().get();
    SystemClock* clock = env_->GetSystemClock().get();

    Status s =
        fs->NewRandomAccessFile(blob_file_path, file_options, &file, dbg);
    if (!s.ok()) {
      return s;
    }

    std::unique_ptr<RandomAccessFileReader> file_reader(
        new RandomAccessFileReader(std::move(file), blob_file_path, clock));
    BlobLogSequentialReader reader(std::move(file_reader), clock,
                                   /*statistics=*/nullptr);
    return reader.ReadHeader(header);
  }

  Status ReadBlobFileRecords(uint64_t blob_file_number, size_t num_records,
                             std::vector<BlobLogRecord>* records) {
    assert(records != nullptr);
    records->clear();

    std::unique_ptr<FSRandomAccessFile> file;
    FileOptions file_options;
    constexpr IODebugContext* dbg = nullptr;
    const std::string blob_file_path = BlobFileName(dbname_, blob_file_number);
    FileSystem* fs = env_->GetFileSystem().get();
    SystemClock* clock = env_->GetSystemClock().get();

    Status s =
        fs->NewRandomAccessFile(blob_file_path, file_options, &file, dbg);
    if (!s.ok()) {
      return s;
    }

    std::unique_ptr<RandomAccessFileReader> file_reader(
        new RandomAccessFileReader(std::move(file), blob_file_path, clock));
    BlobLogSequentialReader reader(std::move(file_reader), clock,
                                   /*statistics=*/nullptr);

    BlobLogHeader header;
    s = reader.ReadHeader(&header);
    if (!s.ok()) {
      return s;
    }

    records->reserve(num_records);
    for (size_t i = 0; i < num_records; ++i) {
      BlobLogRecord record;
      s = reader.ReadRecord(&record,
                            BlobLogSequentialReader::kReadHeaderKeyBlob);
      if (!s.ok()) {
        return s;
      }
      records->push_back(std::move(record));
    }

    return Status::OK();
  }
  CompressionType GetSupportedCompressedBlobCompression() {
    static constexpr std::array<CompressionType, 6> kCandidates{
        kSnappyCompression, kLZ4Compression,   kZSTD,
        kZlibCompression,   kBZip2Compression, kLZ4HCCompression};
    for (CompressionType compression : kCandidates) {
      if (CompressionTypeSupported(compression)) {
        return compression;
      }
    }
    return kNoCompression;
  }

  void AssertOrderedTraceStoresLogicalPut(const Options& options,
                                          bool expect_blob_files) {
    const std::string trace_file = dbname_ + "/rocksdb.trace";
    Reopen(options);

    TraceOptions trace_options;
    trace_options.preserve_write_order = true;

    std::unique_ptr<TraceWriter> trace_writer;
    ASSERT_OK(
        NewFileTraceWriter(env_, EnvOptions(), trace_file, &trace_writer));
    ASSERT_OK(db_->StartTrace(trace_options, std::move(trace_writer)));

    const std::string key = "bdw-key";
    const std::string value(64, 'x');
    ASSERT_OK(Put(key, value));
    ASSERT_OK(db_->EndTrace());

    ASSERT_EQ(Get(key), value);
    if (expect_blob_files) {
      ASSERT_GT(CountBlobFiles(), 0U);
    } else {
      ASSERT_EQ(CountBlobFiles(), 0U);
    }

    std::unique_ptr<TraceReader> trace_reader;
    ASSERT_OK(
        NewFileTraceReader(env_, EnvOptions(), trace_file, &trace_reader));

    std::vector<ColumnFamilyHandle*> handles{db_->DefaultColumnFamily()};
    std::unique_ptr<Replayer> replayer;
    ASSERT_OK(
        db_->NewDefaultReplayer(handles, std::move(trace_reader), &replayer));
    ASSERT_OK(replayer->Prepare());

    std::unique_ptr<TraceRecord> record;
    ASSERT_OK(replayer->Next(&record));
    ASSERT_NE(record, nullptr);
    ASSERT_EQ(record->GetTraceType(), kTraceWrite);

    auto* write_record = dynamic_cast<WriteQueryTraceRecord*>(record.get());
    ASSERT_NE(write_record, nullptr);

    class SingleWriteInspector : public WriteBatch::Handler {
     public:
      Status PutCF(uint32_t, const Slice& key, const Slice& value) override {
        saw_put = true;
        key_ = key.ToString();
        value_ = value.ToString();
        return Status::OK();
      }

      Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
        saw_put_blob_index = true;
        return Status::OK();
      }

      bool saw_put = false;
      bool saw_put_blob_index = false;
      std::string key_;
      std::string value_;
    };

    WriteBatch traced_batch(write_record->GetWriteBatchRep().ToString());
    SingleWriteInspector inspector;
    ASSERT_OK(traced_batch.Iterate(&inspector));
    ASSERT_TRUE(inspector.saw_put);
    ASSERT_FALSE(inspector.saw_put_blob_index);
    ASSERT_EQ(inspector.key_, key);
    ASSERT_EQ(inspector.value_, value);
  }
};

TEST_F(
    DBBlobDirectWriteTest,
    DirectWriteDefaultRoundRobinSpreadsWriteBatchAcrossPartitionsBeforeAndAfterFlush) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  options.blob_direct_write_partitions = 4;
  options.min_blob_size = 32;
  options.use_direct_reads = true;
  options.use_direct_io_for_flush_and_compaction = true;
  ASSERT_EQ(options.blob_direct_write_partition_strategy, nullptr);

  Status s = TryReopen(options);
  if (s.IsInvalidArgument()) {
    ROCKSDB_GTEST_SKIP("This test requires direct IO support");
    return;
  }
  ASSERT_OK(s);

  const std::array<std::string, 5> keys{
      "blob_key_0", "blob_key_1", "blob_key_2", "blob_key_3", "inline_key"};
  const std::array<std::string, 5> values{
      std::string(256, 'a'), std::string(256, 'b'), std::string(256, 'c'),
      std::string(256, 'd'), "tiny"};

  WriteBatch batch;
  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(batch.Put(keys[i], values[i]));
  }
  ASSERT_OK(batch.Delete("deleted_key"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }

  const std::array<Slice, 5> key_slices{Slice(keys[0]), Slice(keys[1]),
                                        Slice(keys[2]), Slice(keys[3]),
                                        Slice(keys[4])};
  auto assert_multiget = [&]() {
    std::array<PinnableSlice, 5> results;
    std::array<Status, 5> statuses;
    db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), key_slices.size(),
                  key_slices.data(), results.data(), statuses.data());
    for (size_t i = 0; i < key_slices.size(); ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(results[i], values[i]);
    }
  };
  assert_multiget();

  for (size_t i = 0; i < 4; ++i) {
    std::string value;
    bool value_found = true;
    ASSERT_TRUE(db_->KeyMayExist(ReadOptions(), db_->DefaultColumnFamily(),
                                 keys[i], &value, &value_found));
    ASSERT_FALSE(value_found);
  }

  std::string inline_value;
  bool inline_value_found = false;
  ASSERT_TRUE(db_->KeyMayExist(ReadOptions(), db_->DefaultColumnFamily(),
                               keys[4], &inline_value, &inline_value_found));
  ASSERT_TRUE(inline_value_found);
  ASSERT_EQ(inline_value, values[4]);

  ASSERT_OK(Flush());
  assert_multiget();

  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  size_t blob_files = 0;
  for (const auto& f : files) {
    if (f.size() > 5 && f.substr(f.size() - 5) == ".blob") {
      ++blob_files;
    }
  }
  ASSERT_EQ(blob_files, 4);

  Close();
  Reopen(options);

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCustomPartitionStrategyRoutesWritesToOneBlobFile) {
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.blob_file_size = 1 << 20;
  options.blob_direct_write_partition_strategy =
      std::make_shared<FixedBlobDirectWritePartitionStrategy>(3);

  Reopen(options);

  const std::array<std::string, 4> keys{
      "strategy_blob_key_0", "strategy_blob_key_1", "strategy_blob_key_2",
      "strategy_blob_key_3"};
  const std::array<std::string, 4> values{
      std::string(128, 'a'), std::string(128, 'b'), std::string(128, 'c'),
      std::string(128, 'd')};

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }

  ASSERT_EQ(CountBlobFiles(), 1U);
  ASSERT_OK(Flush());
  ASSERT_EQ(CountBlobFiles(), 1U);

  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(cf_meta.blob_file_count, 1U);
  ASSERT_EQ(cf_meta.blob_files.size(), 1U);

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCustomPartitionStrategyReceivesOriginalWriteParameters) {
  const CompressionType compression = GetSupportedCompressedBlobCompression();
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("This test requires a supported blob compression");
    return;
  }

  auto strategy =
      std::make_shared<RecordingBlobDirectWritePartitionStrategy>(7);
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.blob_file_size = 1 << 20;
  options.blob_compression_type = compression;
  options.blob_direct_write_partition_strategy = strategy;

  Reopen(options);

  const std::string key = "strategy_params_key";
  const std::string value(256, 'z');

  ASSERT_OK(Put(key, value));
  ASSERT_OK(Flush());
  ASSERT_EQ(Get(key), value);

  const std::vector<RecordingBlobDirectWritePartitionStrategy::Call> calls =
      strategy->GetCalls();
  ASSERT_EQ(calls.size(), 1U);
  const auto& call = calls.front();
  ASSERT_EQ(call.num_partitions, 4U);
  ASSERT_EQ(call.column_family_id, db_->DefaultColumnFamily()->GetID());
  ASSERT_EQ(call.key, key);
  ASSERT_EQ(call.value, value);
  ASSERT_EQ(call.selected_partition, 7U);
  ASSERT_EQ(call.call_count, 1U);

  const std::vector<uint64_t> blob_file_numbers = GetBlobFileNumbers();
  ASSERT_EQ(blob_file_numbers.size(), 1U);

  BlobLogHeader header;
  ASSERT_OK(ReadBlobFileHeader(blob_file_numbers[0], &header));
  ASSERT_EQ(header.column_family_id, db_->DefaultColumnFamily()->GetID());
  ASSERT_EQ(header.compression, compression);
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCustomPartitionStrategyAppliesModuloToOutOfRangeReturns) {
  struct TestCase {
    uint32_t raw_partition;
    const char* suffix;
  };

  const std::array<TestCase, 3> cases{{
      {4, "equal"},
      {9, "greater"},
      {std::numeric_limits<uint32_t>::max(), "max"},
  }};

  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.suffix);

    Options options = GetDirectWriteOptions();
    options.create_if_missing = true;
    options.blob_direct_write_partitions = 4;
    options.blob_file_size = 1 << 20;
    options.blob_direct_write_partition_strategy =
        std::make_shared<FixedBlobDirectWritePartitionStrategy>(
            test_case.raw_partition);

    DestroyAndReopen(options);

    const std::string key =
        std::string("partition_mod_key_") + test_case.suffix;
    const std::string value(128, test_case.suffix[0]);

    ASSERT_OK(Put(key, value));
    ASSERT_EQ(CountBlobFiles(), 1U);
    ASSERT_OK(Flush());
    ASSERT_EQ(CountBlobFiles(), 1U);
    ASSERT_EQ(Get(key), value);
  }
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCustomPartitionStrategyCalledForEachBlobInWriteBatch) {
  auto strategy =
      std::make_shared<RecordingBlobDirectWritePartitionStrategy>(2);
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.blob_file_size = 1 << 20;
  options.blob_direct_write_partition_strategy = strategy;

  Reopen(options);

  const std::array<std::string, 3> blob_keys{
      "batch_blob_key_0", "batch_blob_key_1", "batch_blob_key_2"};
  const std::array<std::string, 3> blob_values{
      std::string(128, 'a'), std::string(128, 'b'), std::string(128, 'c')};
  const std::string inline_key = "batch_inline_key";
  const std::string inline_value = "tiny";

  WriteBatch batch;
  for (size_t i = 0; i < blob_keys.size(); ++i) {
    ASSERT_OK(
        batch.Put(db_->DefaultColumnFamily(), blob_keys[i], blob_values[i]));
  }
  ASSERT_OK(batch.Put(db_->DefaultColumnFamily(), inline_key, inline_value));
  ASSERT_OK(batch.Delete(db_->DefaultColumnFamily(), "batch_deleted_key"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  const auto calls = strategy->GetCalls();
  ASSERT_EQ(calls.size(), blob_keys.size());
  for (size_t i = 0; i < blob_keys.size(); ++i) {
    ASSERT_EQ(calls[i].num_partitions, 4U);
    ASSERT_EQ(calls[i].column_family_id, db_->DefaultColumnFamily()->GetID());
    ASSERT_EQ(calls[i].key, blob_keys[i]);
    ASSERT_EQ(calls[i].value, blob_values[i]);
    ASSERT_EQ(calls[i].selected_partition, 2U);
    ASSERT_EQ(calls[i].call_count, i + 1);
    ASSERT_EQ(Get(blob_keys[i]), blob_values[i]);
  }

  ASSERT_EQ(Get(inline_key), inline_value);
  ASSERT_EQ(CountBlobFiles(), 1U);
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteSharedCustomPartitionStrategyAcrossColumnFamilies) {
  Reopen(GetBlobDirectWriteCompatibleOptions());

  auto strategy =
      std::make_shared<RecordingBlobDirectWritePartitionStrategy>(1);
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.blob_file_size = 1 << 20;
  options.blob_direct_write_partition_strategy = strategy;

  ColumnFamilyHandle* first_cfh = nullptr;
  ColumnFamilyHandle* second_cfh = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(options, "bdw_one", &first_cfh));
  ASSERT_OK(db_->CreateColumnFamily(options, "bdw_two", &second_cfh));

  const std::string first_key = "shared_cf_key_0";
  const std::string second_key = "shared_cf_key_1";
  const std::string first_value(128, 'x');
  const std::string second_value(128, 'y');

  ASSERT_OK(db_->Put(WriteOptions(), first_cfh, first_key, first_value));
  ASSERT_OK(db_->Put(WriteOptions(), second_cfh, second_key, second_value));

  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), first_cfh, first_key, &value));
  ASSERT_EQ(value, first_value);
  ASSERT_OK(db_->Get(ReadOptions(), second_cfh, second_key, &value));
  ASSERT_EQ(value, second_value);

  const auto calls = strategy->GetCalls();
  ASSERT_EQ(calls.size(), 2U);
  std::set<uint32_t> seen_cf_ids;
  std::set<std::string> seen_keys;
  for (const auto& call : calls) {
    ASSERT_EQ(call.num_partitions, 4U);
    ASSERT_EQ(call.selected_partition, 1U);
    seen_cf_ids.insert(call.column_family_id);
    seen_keys.insert(call.key);
  }
  ASSERT_EQ(seen_cf_ids.size(), 2U);
  ASSERT_TRUE(seen_cf_ids.count(first_cfh->GetID()) > 0);
  ASSERT_TRUE(seen_cf_ids.count(second_cfh->GetID()) > 0);
  ASSERT_TRUE(seen_keys.count(first_key) > 0);
  ASSERT_TRUE(seen_keys.count(second_key) > 0);

  ASSERT_OK(db_->DestroyColumnFamilyHandle(first_cfh));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(second_cfh));
}
TEST_F(DBBlobDirectWriteTest,
       DirectWriteCloseFlushesWhenShutdownFlushIsDisabled) {
  Options options = GetDefaultOptions();
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  options.blob_direct_write_partitions = 4;
  options.min_blob_size = 32;
  options.avoid_flush_during_shutdown = true;

  Reopen(options);

  const std::array<std::string, 4> keys{"close_blob_key_0", "close_blob_key_1",
                                        "close_blob_key_2", "close_blob_key_3"};
  const std::array<std::string, 4> values{
      std::string(128, 'a'), std::string(128, 'b'), std::string(128, 'c'),
      std::string(128, 'd')};

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }

  Close();
  Reopen(options);

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_EQ(Get(keys[i]), values[i]);
  }
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteAutoFlushPreservesBlobGenerationOrder) {
  Options options = GetDirectWriteOptions();
  options.allow_concurrent_memtable_write = false;
  options.disable_auto_compactions = true;
  options.arena_block_size = 4096;
  options.write_buffer_size = 500000;
  options.max_write_buffer_number = 4;
  options.write_buffer_manager =
      std::make_shared<WriteBufferManager>(100, nullptr, false);

  Reopen(options);

  WriteOptions write_options;
  write_options.disableWAL = true;

  const std::string first_value(128, 'a');
  const std::string second_value(128, 'b');

  ASSERT_OK(db_->Put(write_options, "first_key", first_value));
  ASSERT_OK(db_->Put(write_options, "second_key", second_value));

  // The tiny shared write buffer forces the first write to queue a flush. The
  // second write then goes through PreprocessWrite(), which can switch
  // memtables before the transformed batch is inserted. By the time the test
  // inspects DB state, that auto flush may already have finished, so wait for
  // any in-flight auto flush instead of asserting on an instantaneous imm
  // count.
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(Flush());

  ASSERT_EQ(Get("first_key"), first_value);
  ASSERT_EQ(Get("second_key"), second_value);

  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(cf_meta.blob_files.size(), 2U);

  std::vector<uint64_t> blob_file_numbers;
  blob_file_numbers.reserve(cf_meta.blob_files.size());
  for (const auto& blob_meta : cf_meta.blob_files) {
    blob_file_numbers.push_back(blob_meta.blob_file_number);
  }
  std::sort(blob_file_numbers.begin(), blob_file_numbers.end());

  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  ASSERT_EQ(live_files.size(), 2U);
  std::sort(live_files.begin(), live_files.end(),
            [](const LiveFileMetaData& lhs, const LiveFileMetaData& rhs) {
              return lhs.smallest_seqno < rhs.smallest_seqno;
            });

  ASSERT_EQ(live_files[0].oldest_blob_file_number, blob_file_numbers[0]);
  ASSERT_EQ(live_files[1].oldest_blob_file_number, blob_file_numbers[1]);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteCreateMissingColumnFamilyOnOpen) {
  Reopen(GetBlobDirectWriteCompatibleOptions());

  Options default_options = GetBlobDirectWriteCompatibleOptions();
  default_options.create_if_missing = false;
  default_options.create_missing_column_families = true;

  Options direct_write_options = GetDirectWriteOptions();
  direct_write_options.create_if_missing = false;
  direct_write_options.create_missing_column_families = true;

  const std::vector<std::string> cfs{kDefaultColumnFamilyName, "bdw"};
  const std::vector<Options> options{default_options, direct_write_options};
  ASSERT_OK(TryReopenWithColumnFamilies(cfs, options));

  ASSERT_EQ(handles_.size(), 2U);
  ASSERT_TRUE(dbfull()->HasAnyBlobDirectWriteColumnFamily());

  const std::string key = "cf_key";
  const std::string value(128, 'd');
  ASSERT_OK(db_->Put(WriteOptions(), handles_[1], key, value));
  ASSERT_EQ(Get(1, key), value);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteRejectsMemPurge) {
  Options options = GetDirectWriteOptions();
  options.experimental_mempurge_threshold = 1.0;
  ASSERT_TRUE(TryReopen(options).IsNotSupported());

  options.experimental_mempurge_threshold = 0.0;
  ASSERT_OK(TryReopen(options));
  ASSERT_TRUE(db_->SetOptions(db_->DefaultColumnFamily(),
                              {{"experimental_mempurge_threshold", "1.0"}})
                  .IsNotSupported());
}

TEST_F(DBBlobDirectWriteTest, DirectWriteRejectsUnsupportedWriteModes) {
  auto assert_rejected = [&](const Options& options,
                             const std::string& expected_substr) {
    Status s = TryReopen(options);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_NE(s.ToString().find(expected_substr), std::string::npos)
        << s.ToString();
  };

  Options options = GetDirectWriteOptions();
  options.enable_pipelined_write = true;
  assert_rejected(options, "pipelined writes");

  options = GetDirectWriteOptions();
  options.allow_concurrent_memtable_write = true;
  assert_rejected(options, "concurrent memtable writes");

  options = GetDirectWriteOptions();
  options.unordered_write = true;
  assert_rejected(options, "unordered writes");

  options = GetDirectWriteOptions();
  options.two_write_queues = true;
  assert_rejected(options, "two write queues");
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteIteratorMixedValuesBeforeAndAfterFlush) {
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 20;

  Reopen(options);

  const std::array<std::string, 4> keys{"a_small", "b_large", "c_small",
                                        "d_large"};
  const std::array<std::string, 4> values{"tiny", std::string(80, 'B'), "mini",
                                          std::string(80, 'D')};

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }

  auto verify_iteration = [&]() {
    ReadOptions read_options;
    std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));

    iter->SeekToFirst();
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_EQ(iter->value(), values[i]);
      iter->Next();
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    iter->SeekToLast();
    for (size_t i = keys.size(); i-- > 0;) {
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), keys[i]);
      ASSERT_EQ(iter->value(), values[i]);
      iter->Prev();
    }
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    iter->Seek("b_large");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), keys[1]);
    ASSERT_EQ(iter->value(), values[1]);
  };

  verify_iteration();
  ASSERT_OK(Flush());
  verify_iteration();
}

TEST_F(DBBlobDirectWriteTest, DirectWriteImmutableMemtableRead) {
  Options options = GetDirectWriteOptions();

  Reopen(options);

  constexpr size_t kNumKeys = 6;
  std::array<std::string, kNumKeys> keys;
  std::array<std::string, kNumKeys> values;
  for (size_t i = 0; i < kNumKeys; ++i) {
    keys[i] = "imm_key_" + std::to_string(i);
    values[i] = std::string(96 + i, static_cast<char>('A' + i));
    ASSERT_OK(Put(keys[i], values[i]));
  }

  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  auto verify_reads = [&]() {
    std::array<Slice, kNumKeys> key_slices{Slice(keys[0]), Slice(keys[1]),
                                           Slice(keys[2]), Slice(keys[3]),
                                           Slice(keys[4]), Slice(keys[5])};
    std::array<PinnableSlice, kNumKeys> results;
    std::array<Status, kNumKeys> statuses;

    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_EQ(Get(keys[i]), values[i]);
    }

    db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), key_slices.size(),
                  key_slices.data(), results.data(), statuses.data());
    for (size_t i = 0; i < kNumKeys; ++i) {
      ASSERT_OK(statuses[i]);
      ASSERT_EQ(results[i], values[i]);
    }
  };

  verify_reads();
  ASSERT_OK(dbfull()->TEST_FlushMemTable(true));
  verify_reads();
}

// Verifies active blob direct-write files promise no write reopen without also
// promising no concurrent readers.
TEST_F(DBBlobDirectWriteTest, DirectWriteUsesReadableContractForRemoteFile) {
  auto remote_fs =
      std::make_shared<RemoteBlobVisibilityFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> remote_env(new CompositeEnvWrapper(env_, remote_fs));

  Options options = GetDirectWriteOptions();
  options.env = remote_env.get();
  Reopen(options);

  const std::string key = "remote_blob_key";
  const std::string value(128, 'w');

  ASSERT_OK(Put(key, value));
  ASSERT_TRUE(remote_fs->SawNoReopenForWriteWriterContract());
  ASSERT_FALSE(remote_fs->SawNoReadersWhileOpenForWriteWriterContract());

  ASSERT_EQ(Get(key), value);
  ASSERT_FALSE(remote_fs->SawNoReadersWhileOpenForWriteReaderContract());

  Close();
}

TEST_F(DBBlobDirectWriteTest, DirectWriteRefreshesReaderAfterFlush) {
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 1;

  Reopen(options);

  const std::string first_key = "first_key";
  const std::string second_key = "second_key";
  const std::string third_key = "third_key";
  const std::string first_value(128, 'a');
  const std::string second_value(128, 'b');
  const std::string third_value(128, 'c');

  ASSERT_OK(Put(first_key, first_value));
  // This read opens and caches an in-flight direct-write reader before the
  // blob file is sealed by flush.
  ASSERT_EQ(Get(first_key), first_value);

  ASSERT_OK(Put(second_key, second_value));
  ASSERT_OK(Put(third_key, third_value));
  ASSERT_OK(Flush());

  ASSERT_EQ(Get(second_key), second_value);
  ASSERT_EQ(Get(third_key), third_value);

  const std::array<std::string, 2> keys{second_key, third_key};
  const std::array<std::string, 2> values{second_value, third_value};
  const std::array<Slice, 2> key_slices{Slice(keys[0]), Slice(keys[1])};
  std::array<PinnableSlice, 2> results;
  std::array<Status, 2> statuses;

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), key_slices.size(),
                key_slices.data(), results.data(), statuses.data());
  for (size_t i = 0; i < key_slices.size(); ++i) {
    ASSERT_OK(statuses[i]);
    ASSERT_EQ(results[i], values[i]);
  }
}

TEST_F(DBBlobDirectWriteTest, DirectWriteRefreshesReaderWhileFileIsGrowing) {
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 1;

  Reopen(options);

  const std::string first_key = "active_first_key";
  const std::string second_key = "active_second_key";
  const std::string third_key = "active_third_key";
  const std::string first_value(128, 'x');
  const std::string second_value(128, 'y');
  const std::string third_value(128, 'z');

  ASSERT_OK(Put(first_key, first_value));
  // This read caches a reader for the current active direct-write file before
  // more blob records extend the file.
  ASSERT_EQ(Get(first_key), first_value);

  ASSERT_OK(Put(second_key, second_value));
  ASSERT_OK(Put(third_key, third_value));

  ASSERT_EQ(Get(second_key), second_value);
  ASSERT_EQ(Get(third_key), third_value);

  const std::array<std::string, 2> keys{second_key, third_key};
  const std::array<std::string, 2> values{second_value, third_value};
  const std::array<Slice, 2> key_slices{Slice(keys[0]), Slice(keys[1])};
  std::array<PinnableSlice, 2> results;
  std::array<Status, 2> statuses;

  db_->MultiGet(ReadOptions(), db_->DefaultColumnFamily(), key_slices.size(),
                key_slices.data(), results.data(), statuses.data());
  for (size_t i = 0; i < key_slices.size(); ++i) {
    ASSERT_OK(statuses[i]);
    ASSERT_EQ(results[i], values[i]);
  }
}

TEST_F(DBBlobDirectWriteTest, DirectWriteBlobFileRotationSinglePartition) {
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 512;

  Reopen(options);

  constexpr size_t kNumKeys = 12;
  for (size_t i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put("rot_key_" + std::to_string(i),
                  std::string(120, static_cast<char>('a' + i))));
  }

  for (size_t i = 0; i < kNumKeys; ++i) {
    ASSERT_EQ(Get("rot_key_" + std::to_string(i)),
              std::string(120, static_cast<char>('a' + i)));
  }

  ASSERT_OK(Flush());
  ASSERT_GT(CountBlobFiles(), 1U);

  Close();
  Reopen(options);

  for (size_t i = 0; i < kNumKeys; ++i) {
    ASSERT_EQ(Get("rot_key_" + std::to_string(i)),
              std::string(120, static_cast<char>('a' + i)));
  }
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCompressionUpdateReusesCachedCompressorAndRotatesFiles) {
  const CompressionType compressed = GetSupportedCompressedBlobCompression();
  if (compressed == kNoCompression) {
    return;
  }

  std::string compressed_option_value;
  ASSERT_OK(GetStringFromCompressionType(&compressed_option_value, compressed));

  Options options = GetDirectWriteOptions();
  options.blob_file_size = 1 << 20;
  options.blob_compression_type = compressed;

  Reopen(options);

  const std::string first_key = "compressed_before_update";
  const std::string second_key = "uncompressed_between_updates";
  const std::string third_key = "compressed_after_update";
  const std::string first_value(256, 'a');
  const std::string second_value(256, 'b');
  const std::string third_value(256, 'c');

  ASSERT_OK(Put(first_key, first_value));
  ASSERT_EQ(Get(first_key), first_value);

  ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                            {{"blob_compression_type", "kNoCompression"}}));
  ASSERT_OK(Put(second_key, second_value));
  ASSERT_EQ(Get(first_key), first_value);
  ASSERT_EQ(Get(second_key), second_value);

  ASSERT_OK(
      db_->SetOptions(db_->DefaultColumnFamily(),
                      {{"blob_compression_type", compressed_option_value}}));
  ASSERT_OK(Put(third_key, third_value));
  ASSERT_EQ(Get(first_key), first_value);
  ASSERT_EQ(Get(second_key), second_value);
  ASSERT_EQ(Get(third_key), third_value);

  ASSERT_OK(Flush());
  ASSERT_EQ(CountBlobFiles(), 3U);

  const std::vector<uint64_t> blob_file_numbers = GetBlobFileNumbers();
  ASSERT_EQ(blob_file_numbers.size(), 3U);

  BlobLogHeader header;
  ASSERT_OK(ReadBlobFileHeader(blob_file_numbers[0], &header));
  ASSERT_EQ(header.compression, compressed);

  ASSERT_OK(ReadBlobFileHeader(blob_file_numbers[1], &header));
  ASSERT_EQ(header.compression, kNoCompression);

  ASSERT_OK(ReadBlobFileHeader(blob_file_numbers[2], &header));
  ASSERT_EQ(header.compression, compressed);

  Close();
  Reopen(options);

  ASSERT_EQ(Get(first_key), first_value);
  ASSERT_EQ(Get(second_key), second_value);
  ASSERT_EQ(Get(third_key), third_value);
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCompressionOptionsUpdateRebuildsCachedCompressor) {
#ifndef ZSTD
  ROCKSDB_GTEST_SKIP("This test requires ZSTD support");
  return;
#else
  // Goal: verify BDW picks up dynamic blob_compression_opts updates instead of
  // reusing a stale per-thread compressor keyed only by compression type.
  // We toggle the ZSTD frame checksum flag on and off, then inspect the raw
  // blob records in one blob file. With identical inputs and level, enabling
  // checksum should add exactly 4 bytes to the stored compressed blob.
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 1 << 20;
  options.blob_compression_type = kZSTD;
  options.blob_compression_opts.level = 1;
  options.blob_compression_opts.checksum = false;

  Reopen(options);

  const std::string first_key = "checksum_off_before_update";
  const std::string second_key = "checksum_on_after_update";
  const std::string third_key = "checksum_off_after_second_update";
  const std::string value(256, 'v');

  ASSERT_OK(Put(first_key, value));
  ASSERT_EQ(Get(first_key), value);

  ASSERT_OK(
      db_->SetOptions(db_->DefaultColumnFamily(),
                      {{"blob_compression_opts", "{level=1;checksum=true}"}}));
  ASSERT_OK(Put(second_key, value));
  ASSERT_EQ(Get(second_key), value);

  ASSERT_OK(
      db_->SetOptions(db_->DefaultColumnFamily(),
                      {{"blob_compression_opts", "{level=1;checksum=false}"}}));
  ASSERT_OK(Put(third_key, value));
  ASSERT_EQ(Get(third_key), value);

  ASSERT_OK(Flush());
  ASSERT_EQ(CountBlobFiles(), 1U);

  const std::vector<uint64_t> blob_file_numbers = GetBlobFileNumbers();
  ASSERT_EQ(blob_file_numbers.size(), 1U);

  std::vector<BlobLogRecord> records;
  ASSERT_OK(
      ReadBlobFileRecords(blob_file_numbers[0], /*num_records=*/3, &records));
  ASSERT_EQ(records.size(), 3U);
  ASSERT_EQ(records[0].key.ToString(), first_key);
  ASSERT_EQ(records[1].key.ToString(), second_key);
  ASSERT_EQ(records[2].key.ToString(), third_key);
  ASSERT_EQ(records[0].value.size(), records[2].value.size());
  ASSERT_EQ(records[1].value.size(), records[0].value.size() + 4);

  Close();
  Reopen(options);

  ASSERT_EQ(Get(first_key), value);
  ASSERT_EQ(Get(second_key), value);
  ASSERT_EQ(Get(third_key), value);
#endif  // ZSTD
}

TEST_F(DBBlobDirectWriteTest, DirectWriteFailedBatchTrackedAsInitialGarbage) {
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 1 << 20;
  options.blob_compression_type = kNoCompression;

  Reopen(options);

  const std::string failed_key = "failed_key";
  const std::string failed_value(128, 'f');
  const uint64_t failed_record_bytes =
      BlobLogRecord::kHeaderSize + failed_key.size() + failed_value.size();

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:AfterBlobDirectWrite", [](void* arg) {
        auto* status = static_cast<Status*>(arg);
        assert(status != nullptr);
        *status = Status::IOError("Injected post-BDW failure");
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_TRUE(Put(failed_key, failed_value).IsIOError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  const std::string good_key = "good_key";
  const std::string good_value(96, 'g');
  const uint64_t good_record_bytes =
      BlobLogRecord::kHeaderSize + good_key.size() + good_value.size();

  ASSERT_OK(Put(good_key, good_value));
  ASSERT_EQ(Get(failed_key), "NOT_FOUND");
  ASSERT_EQ(Get(good_key), good_value);

  ASSERT_OK(Flush());

  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(cf_meta.blob_file_count, 1U);
  ASSERT_EQ(cf_meta.blob_files.size(), 1U);

  const BlobMetaData& blob_meta = cf_meta.blob_files[0];
  ASSERT_EQ(blob_meta.total_blob_count, 2U);
  ASSERT_EQ(blob_meta.total_blob_bytes,
            failed_record_bytes + good_record_bytes);
  ASSERT_EQ(blob_meta.garbage_blob_count, 1U);
  ASSERT_EQ(blob_meta.garbage_blob_bytes, failed_record_bytes);

  Close();
  Reopen(options);

  ASSERT_EQ(Get(failed_key), "NOT_FOUND");
  ASSERT_EQ(Get(good_key), good_value);

  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(cf_meta.blob_file_count, 1U);
  ASSERT_EQ(cf_meta.blob_files.size(), 1U);
  ASSERT_EQ(cf_meta.blob_files[0].total_blob_count, 2U);
  ASSERT_EQ(cf_meta.blob_files[0].garbage_blob_count, 1U);
  ASSERT_EQ(cf_meta.blob_files[0].garbage_blob_bytes, failed_record_bytes);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteRollbackMismatchReturnsCorruption) {
  Reopen(GetDirectWriteOptions());

  ASSERT_TRUE(dbfull()->HasAnyBlobDirectWriteColumnFamily());

  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      db_->DefaultColumnFamily());
  auto* mgr = cfh->cfd()->blob_partition_manager();
  ASSERT_NE(mgr, nullptr);

  Status s =
      mgr->MarkBlobWriteAsGarbage(/*file_number=*/123456789,
                                  /*blob_count=*/1,
                                  /*blob_bytes=*/BlobLogRecord::kHeaderSize);
  ASSERT_TRUE(s.IsCorruption());
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteCountTracksCreatedAndDroppedColumnFamily) {
  Reopen(GetBlobDirectWriteCompatibleOptions());

  ASSERT_FALSE(dbfull()->HasAnyBlobDirectWriteColumnFamily());

  ColumnFamilyHandle* bdw_cfh = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(GetDirectWriteOptions(), "bdw", &bdw_cfh));
  ASSERT_NE(bdw_cfh, nullptr);
  ASSERT_TRUE(dbfull()->HasAnyBlobDirectWriteColumnFamily());

  const std::string key = "cf_key";
  const std::string value(128, 'c');
  ASSERT_OK(db_->Put(WriteOptions(), bdw_cfh, key, value));

  PinnableSlice read_value;
  ASSERT_OK(db_->Get(ReadOptions(), bdw_cfh, key, &read_value));
  ASSERT_EQ(read_value.ToString(), value);

  ASSERT_OK(db_->DropColumnFamily(bdw_cfh));
  ASSERT_FALSE(dbfull()->HasAnyBlobDirectWriteColumnFamily());
  ASSERT_OK(db_->DestroyColumnFamilyHandle(bdw_cfh));
}

TEST_F(DBBlobDirectWriteTest,
       DirectWritePreparedGenerationsStayReusableUntilCommit) {
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 1 << 20;

  Reopen(options);

  ASSERT_TRUE(dbfull()->HasAnyBlobDirectWriteColumnFamily());

  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      db_->DefaultColumnFamily());
  auto* mgr = cfh->cfd()->blob_partition_manager();
  ASSERT_NE(mgr, nullptr);

  const std::string key = "retry_key";
  const std::string value(128, 'r');
  ASSERT_OK(Put(key, value));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable(cfh->cfd()));

  std::vector<BlobFileAddition> additions1;
  std::vector<BlobFileGarbage> garbages1;
  // Simulate a flush retry: prepare once, skip commit, then prepare the same
  // generation again and verify it reuses the already sealed blob file.
  const std::vector<uint64_t> memtable_ids = {
      cfh->cfd()->imm()->GetEarliestMemTableID()};
  ASSERT_OK(mgr->PrepareFlushAdditions(WriteOptions(), memtable_ids,
                                       &additions1, &garbages1));
  ASSERT_EQ(additions1.size(), 1U);
  ASSERT_TRUE(garbages1.empty());
  ASSERT_EQ(Get(key), value);
  ASSERT_EQ(CountBlobFiles(), 1U);

  std::vector<BlobFileAddition> additions2;
  std::vector<BlobFileGarbage> garbages2;
  ASSERT_OK(mgr->PrepareFlushAdditions(WriteOptions(), memtable_ids,
                                       &additions2, &garbages2));
  ASSERT_EQ(additions2.size(), 1U);
  ASSERT_TRUE(garbages2.empty());
  ASSERT_EQ(additions2[0].GetBlobFileNumber(),
            additions1[0].GetBlobFileNumber());
  ASSERT_EQ(additions2[0].GetTotalBlobCount(),
            additions1[0].GetTotalBlobCount());
  ASSERT_EQ(additions2[0].GetTotalBlobBytes(),
            additions1[0].GetTotalBlobBytes());

  ASSERT_EQ(Get(key), value);
  ASSERT_OK(Flush());
  ASSERT_EQ(Get(key), value);
  ASSERT_EQ(CountBlobFiles(), 1U);

  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(cf_meta.blob_file_count, 1U);
  ASSERT_EQ(cf_meta.blob_files.size(), 1U);
  ASSERT_EQ(cf_meta.blob_files[0].total_blob_count, 1U);

  Close();
  Reopen(options);

  ASSERT_EQ(Get(key), value);
  ASSERT_EQ(CountBlobFiles(), 1U);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteBoundaryValues) {
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 20;

  Reopen(options);

  const std::string below(19, 'b');
  const std::string exact(20, 'e');
  const std::string above(21, 'a');

  ASSERT_OK(Put("below", below));
  ASSERT_OK(Put("exact", exact));
  ASSERT_OK(Put("above", above));

  ASSERT_EQ(Get("below"), below);
  ASSERT_EQ(Get("exact"), exact);
  ASSERT_EQ(Get("above"), above);

  ASSERT_OK(Flush());
  ASSERT_EQ(CountBlobFiles(), 1U);
  ASSERT_EQ(Get("below"), below);
  ASSERT_EQ(Get("exact"), exact);
  ASSERT_EQ(Get("above"), above);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteWriteBatchNoQualifyingValues) {
  Options options = GetDirectWriteOptions();
  options.min_blob_size = 1024;

  Reopen(options);

  WriteBatch batch;
  ASSERT_OK(batch.Put("k1", "small_v1"));
  ASSERT_OK(batch.Put("k2", "small_v2"));
  ASSERT_OK(batch.Delete("k3"));
  ASSERT_OK(batch.SingleDelete("k4"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));

  ASSERT_EQ(Get("k1"), "small_v1");
  ASSERT_EQ(Get("k2"), "small_v2");
  ASSERT_EQ(Get("k3"), "NOT_FOUND");
  ASSERT_EQ(CountBlobFiles(), 0U);

  ASSERT_OK(Flush());
  ASSERT_EQ(Get("k1"), "small_v1");
  ASSERT_EQ(Get("k2"), "small_v2");
  ASSERT_EQ(CountBlobFiles(), 0U);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteDeleteAndReput) {
  Options options = GetDirectWriteOptions();

  Reopen(options);

  const std::string first_value(96, '1');
  const std::string second_value(128, '2');

  ASSERT_OK(Put("reput_key", first_value));
  ASSERT_EQ(Get("reput_key"), first_value);

  ASSERT_OK(Delete("reput_key"));
  ASSERT_EQ(Get("reput_key"), "NOT_FOUND");

  ASSERT_OK(Put("reput_key", second_value));
  ASSERT_EQ(Get("reput_key"), second_value);

  ASSERT_OK(Flush());
  ASSERT_EQ(Get("reput_key"), second_value);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteSnapshotIsolation) {
  Options options = GetDirectWriteOptions();

  Reopen(options);

  const std::string first_value(96, '1');
  const std::string second_value(128, '2');

  ASSERT_OK(Put("snap_key", first_value));
  const Snapshot* snapshot = db_->GetSnapshot();

  ASSERT_OK(Put("snap_key", second_value));
  ASSERT_OK(Put("snap_new_key", second_value));

  ASSERT_EQ(Get("snap_key"), second_value);
  ASSERT_EQ(Get("snap_new_key"), second_value);

  ReadOptions read_options;
  read_options.snapshot = snapshot;
  std::string value;

  ASSERT_OK(
      db_->Get(read_options, db_->DefaultColumnFamily(), "snap_key", &value));
  ASSERT_EQ(value, first_value);
  ASSERT_TRUE(
      db_->Get(read_options, db_->DefaultColumnFamily(), "snap_new_key", &value)
          .IsNotFound());

  db_->ReleaseSnapshot(snapshot);
}

// Verifies point reads, GetMergeOperands() and iterators when the base value of
// a merge is stored in a blob file by direct write. Until a flush, the memtable
// holds only a blob reference for the base value, so a read must fetch the base
// value from the blob file. Get(), MultiGet(), GetEntity() and iterators then
// apply the merge operands, and GetMergeOperands() returns the base value as
// the oldest operand. Each case puts the blob reference in the active
// memtable, in an immutable memtable or in an SST, and keeps the operands in
// the active memtable. The test then flushes and checks the same results
// again.
TEST_F(DBBlobDirectWriteTest, DirectWriteMergeOnBlobBaseValue) {
  enum class BaseLocation { kActiveMemtable, kImmutableMemtable, kSst };
  struct TestCase {
    BaseLocation base_location;
    const char* name;
  };
  const std::array<TestCase, 3> test_cases{{
      {BaseLocation::kActiveMemtable, "ActiveMemtable"},
      {BaseLocation::kImmutableMemtable, "ImmutableMemtable"},
      {BaseLocation::kSst, "Sst"},
  }};

  for (const TestCase& test_case : test_cases) {
    SCOPED_TRACE(test_case.name);

    Options options = GetDirectWriteOptions();
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    // TEST_SwitchMemtable() schedules no flush for the immutable memtable. With
    // the default limit of 2 memtables, a later manual flush would wait for
    // that flush to avoid a write stall, and would wait forever. A limit of 4
    // leaves room for the immutable memtable, the active memtable and the
    // memtable that the manual flush switches to.
    options.max_write_buffer_number = 4;
    DestroyAndReopen(options);

    // The base value is at least min_blob_size (32 bytes), so direct write
    // stores it in a blob file. Merge operands always stay inline. The keys
    // "a" and "z" around "key" make the iterators step over "key" in both
    // directions.
    const std::string base_value(96, 'b');
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Put("key", base_value));
    ASSERT_OK(Put("z", "vz"));
    if (test_case.base_location == BaseLocation::kImmutableMemtable) {
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    } else if (test_case.base_location == BaseLocation::kSst) {
      ASSERT_OK(Flush());
    }
    ASSERT_OK(Merge("key", "op1"));
    ASSERT_OK(Merge("key", "op2"));

    const std::string expected = base_value + ",op1,op2";
    auto verify_reads = [&]() {
      ASSERT_EQ(Get("key"), expected);

      std::vector<std::string> values;
      const std::vector<Status> statuses =
          db_->MultiGet(ReadOptions(), {"key"}, &values);
      ASSERT_OK(statuses[0]);
      ASSERT_EQ(values[0], expected);

      PinnableWideColumns columns;
      ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(), "key",
                               &columns));
      ASSERT_EQ(columns.columns(),
                WideColumns({{kDefaultWideColumnName, expected}}));

      // A flush can merge the operands into one value, so join the returned
      // operands the same way the merge operator does.
      std::vector<std::string> operands;
      ASSERT_OK(GetMergeOperandsForTest(ReadOptions(), "key",
                                        /*max_operands=*/3, &operands));
      std::string joined_operands;
      for (size_t i = 0; i < operands.size(); ++i) {
        if (i > 0) {
          joined_operands += ',';
        }
        joined_operands += operands[i];
      }
      ASSERT_EQ(joined_operands, expected);

      // Contents() scans forward and backward and checks that both agree.
      const std::string expected_scan = "(a->va)(key->" + expected + ")(z->vz)";
      ASSERT_EQ(Contents(), expected_scan);
      // Makes reverse iteration seek to the newest version of "key" instead
      // of stepping over its older versions, then restores the default (8).
      ASSERT_OK(
          dbfull()->SetOptions({{"max_sequential_skip_in_iterations", "1"}}));
      ASSERT_EQ(Contents(), expected_scan);
      ASSERT_OK(dbfull()->SetOptions(
          {{"max_sequential_skip_in_iterations",
            std::to_string(options.max_sequential_skip_in_iterations)}}));

      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->SeekForPrev("key");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "key");
      ASSERT_EQ(iter->value(), expected);
      iter->Prev();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "a");
      ASSERT_OK(iter->status());
    };

    {
      SCOPED_TRACE("before flush");
      verify_reads();
    }
    ASSERT_OK(Flush());
    {
      SCOPED_TRACE("after flush");
      verify_reads();
    }
  }
}

// Verifies GetMergeOperands() when the newest entry of a key is a blob
// reference in the memtable with no merge operand on top. It returns the value
// from the blob file as the only operand.
TEST_F(DBBlobDirectWriteTest, DirectWriteGetMergeOperandsOnBlobValue) {
  Options options = GetDirectWriteOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  // At least min_blob_size (32 bytes), so direct write stores it in a blob
  // file.
  const std::string value(96, 'b');
  ASSERT_OK(Put("key", value));

  std::vector<std::string> operands;
  ASSERT_OK(GetMergeOperandsForTest(ReadOptions(), "key", /*max_operands=*/1,
                                    &operands));
  ASSERT_EQ(operands, std::vector<std::string>({value}));
}

// Verifies a merge read on top of a blob base value in the memtable with
// inplace_update_support. The read releases the memtable lock of the key
// before it reads the blob, so it must use its own copy of the blob reference.
TEST_F(DBBlobDirectWriteTest, DirectWriteMergeOnBlobBaseValueInplaceUpdate) {
  Options options = GetDirectWriteOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.inplace_update_support = true;
  DestroyAndReopen(options);

  const std::string base_value(96, 'b');
  ASSERT_OK(Put("key", base_value));
  ASSERT_OK(Merge("key", "op1"));

  ASSERT_EQ(Get("key"), base_value + ",op1");
  std::vector<std::string> operands;
  ASSERT_OK(GetMergeOperandsForTest(ReadOptions(), "key", /*max_operands=*/2,
                                    &operands));
  ASSERT_EQ(operands, std::vector<std::string>({base_value, "op1"}));
}

// Verifies that a merge read checks the blob record against the key that was
// written. With a case-insensitive comparator, the base value is written as
// "Key" and read through "key", which is the same user key with different
// bytes.
TEST_F(DBBlobDirectWriteTest, DirectWriteMergeOnBlobBaseValueUsesStoredKey) {
  static CaseInsensitiveComparator comparator;
  Options options = GetDirectWriteOptions();
  options.comparator = &comparator;
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  const std::string base_value(96, 'b');
  ASSERT_OK(Put("Key", base_value));
  ASSERT_OK(Merge("key", "op1"));

  ReadOptions read_options;
  read_options.verify_checksums = true;
  std::string value;
  ASSERT_OK(db_->Get(read_options, db_->DefaultColumnFamily(), "key", &value));
  ASSERT_EQ(value, base_value + ",op1");

  std::vector<std::string> operands;
  ASSERT_OK(GetMergeOperandsForTest(read_options, "key", /*max_operands=*/2,
                                    &operands));
  ASSERT_EQ(operands, std::vector<std::string>({base_value, "op1"}));
}

// Verifies that a merge read on top of a blob base value in the memtable
// returns Incomplete with kBlockCacheTier. The blob file is still open for
// direct write, and reading such a file needs I/O, which kBlockCacheTier does
// not allow. KeyMayExist() uses kBlockCacheTier too, so it must report that it
// did not find the value.
TEST_F(DBBlobDirectWriteTest, DirectWriteMergeOnBlobBaseValueBlockCacheTier) {
  Options options = GetDirectWriteOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);

  ASSERT_OK(Put("key", std::string(96, 'b')));
  ASSERT_OK(Merge("key", "op1"));

  ReadOptions read_options;
  read_options.read_tier = kBlockCacheTier;
  std::string value;
  ASSERT_EQ(
      db_->Get(read_options, db_->DefaultColumnFamily(), "key", &value).code(),
      Status::kIncomplete);

  std::vector<std::string> operands;
  ASSERT_EQ(GetMergeOperandsForTest(read_options, "key", /*max_operands=*/2,
                                    &operands)
                .code(),
            Status::kIncomplete);

  bool value_found = true;
  ASSERT_TRUE(db_->KeyMayExist(ReadOptions(), db_->DefaultColumnFamily(), "key",
                               &value, &value_found));
  ASSERT_FALSE(value_found);
}

TEST_F(DBBlobDirectWriteTest,
       DirectWriteLazyIteratorReadSurvivesCompactionWithMultiplePartitions) {
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.disable_auto_compactions = true;

  Reopen(options);

  const std::array<std::string, 4> keys{"lazy_iter_key_0", "lazy_iter_key_1",
                                        "lazy_iter_key_2", "lazy_iter_key_3"};
  const std::array<std::string, 4> values{
      std::string(96, 'a'), std::string(96, 'b'), std::string(96, 'c'),
      std::string(96, 'd')};
  const std::array<std::string, 4> new_values{
      std::string(128, 'w'), std::string(128, 'x'), std::string(128, 'y'),
      std::string(128, 'z')};

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }
  ASSERT_OK(Flush());

  auto get_blob_file_number = [this](const std::string& key) -> uint64_t {
    PinnableSlice value;
    bool is_blob_index = false;
    DBImpl::GetImplOptions get_impl_options;
    get_impl_options.column_family = db_->DefaultColumnFamily();
    get_impl_options.value = &value;
    get_impl_options.is_blob_index = &is_blob_index;
    Status s = dbfull()->GetImpl(ReadOptions(), key, get_impl_options);
    EXPECT_OK(s);
    EXPECT_TRUE(is_blob_index);
    if (!s.ok() || !is_blob_index) {
      return kInvalidBlobFileNumber;
    }

    BlobIndex blob_index;
    s = blob_index.DecodeFrom(value);
    EXPECT_OK(s);
    if (!s.ok()) {
      return kInvalidBlobFileNumber;
    }
    return blob_index.file_number();
  };

  std::array<uint64_t, 4> original_blob_files{};
  for (size_t i = 0; i < keys.size(); ++i) {
    original_blob_files[i] = get_blob_file_number(keys[i]);
    ASSERT_NE(original_blob_files[i], kInvalidBlobFileNumber);
  }

  const uint64_t oldest_blob_file =
      *std::min_element(original_blob_files.begin(), original_blob_files.end());
  size_t target_idx = 0;
  while (target_idx < original_blob_files.size() &&
         original_blob_files[target_idx] == oldest_blob_file) {
    ++target_idx;
  }
  ASSERT_LT(target_idx, original_blob_files.size());

  ReadOptions read_options;
  read_options.allow_unprepared_value = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek(keys[target_idx]);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), keys[target_idx]);
  ASSERT_TRUE(iter->value().empty());
  ASSERT_OK(iter->status());

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], new_values[i]));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                              /*end=*/nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForPurge());

  auto get_live_blob_file_numbers = [this]() -> std::set<uint64_t> {
    std::set<uint64_t> blob_file_numbers;

    VersionSet* const versions = dbfull()->GetVersionSet();
    EXPECT_NE(versions, nullptr);
    if (versions == nullptr || versions->GetColumnFamilySet() == nullptr) {
      return blob_file_numbers;
    }

    ColumnFamilyData* const cfd = versions->GetColumnFamilySet()->GetDefault();
    EXPECT_NE(cfd, nullptr);
    if (cfd == nullptr) {
      return blob_file_numbers;
    }

    Version* const dummy_versions = cfd->dummy_versions();
    EXPECT_NE(dummy_versions, nullptr);
    if (dummy_versions == nullptr) {
      return blob_file_numbers;
    }

    for (Version* v = dummy_versions->Next(); v != dummy_versions;
         v = v->Next()) {
      EXPECT_NE(v, nullptr);
      if (v == nullptr) {
        continue;
      }
      for (const auto& meta : v->storage_info()->GetBlobFiles()) {
        EXPECT_NE(meta, nullptr);
        if (meta == nullptr) {
          continue;
        }
        blob_file_numbers.insert(meta->GetBlobFileNumber());
      }
    }

    return blob_file_numbers;
  };

  const auto live_blob_files = get_live_blob_file_numbers();
  ASSERT_TRUE(live_blob_files.find(original_blob_files[target_idx]) !=
              live_blob_files.end());

  ASSERT_TRUE(iter->PrepareValue());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value().ToString(), values[target_idx]);
}

TEST_F(
    DBBlobDirectWriteTest,
    DirectWriteLazyIteratorFromMemtableSurvivesFlushCompactionWithMultiplePartitions) {
  Options options = GetDirectWriteOptions();
  options.blob_direct_write_partitions = 4;
  options.disable_auto_compactions = true;

  Reopen(options);

  const std::array<std::string, 4> keys{
      "mem_lazy_iter_key_0", "mem_lazy_iter_key_1", "mem_lazy_iter_key_2",
      "mem_lazy_iter_key_3"};
  const std::array<std::string, 4> values{
      std::string(96, 'a'), std::string(96, 'b'), std::string(96, 'c'),
      std::string(96, 'd')};
  const std::array<std::string, 4> new_values{
      std::string(128, 'w'), std::string(128, 'x'), std::string(128, 'y'),
      std::string(128, 'z')};

  auto get_blob_file_number = [this](const std::string& key) -> uint64_t {
    PinnableSlice value;
    bool is_blob_index = false;
    DBImpl::GetImplOptions get_impl_options;
    get_impl_options.column_family = db_->DefaultColumnFamily();
    get_impl_options.value = &value;
    get_impl_options.is_blob_index = &is_blob_index;
    Status s = dbfull()->GetImpl(ReadOptions(), key, get_impl_options);
    EXPECT_OK(s);
    EXPECT_TRUE(is_blob_index);
    if (!s.ok() || !is_blob_index) {
      return kInvalidBlobFileNumber;
    }

    BlobIndex blob_index;
    s = blob_index.DecodeFrom(value);
    EXPECT_OK(s);
    if (!s.ok()) {
      return kInvalidBlobFileNumber;
    }
    return blob_index.file_number();
  };

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], values[i]));
  }

  std::array<uint64_t, 4> original_blob_files{};
  for (size_t i = 0; i < keys.size(); ++i) {
    original_blob_files[i] = get_blob_file_number(keys[i]);
    ASSERT_NE(original_blob_files[i], kInvalidBlobFileNumber);
  }

  const uint64_t oldest_blob_file =
      *std::min_element(original_blob_files.begin(), original_blob_files.end());
  size_t target_idx = 0;
  while (target_idx < original_blob_files.size() &&
         original_blob_files[target_idx] == oldest_blob_file) {
    ++target_idx;
  }
  ASSERT_LT(target_idx, original_blob_files.size());

  ReadOptions read_options;
  read_options.allow_unprepared_value = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek(keys[target_idx]);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), keys[target_idx]);
  ASSERT_TRUE(iter->value().empty());
  ASSERT_OK(iter->status());

  ASSERT_OK(Flush());

  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_OK(Put(keys[i], new_values[i]));
  }
  ASSERT_OK(Flush());

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), /*begin=*/nullptr,
                              /*end=*/nullptr));
  ASSERT_OK(dbfull()->TEST_WaitForPurge());

  ASSERT_TRUE(iter->PrepareValue());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value().ToString(), values[target_idx]);
}

TEST_F(DBBlobDirectWriteTest, DirectWriteDelayedReadUsesFinalizedFileChecksum) {
  auto capturing_fs = std::make_shared<BlobFileChecksumCapturingFileSystem>(
      env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, capturing_fs));

  Options options = GetDirectWriteOptions();
  options.env = env.get();
  options.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  Defer close_db([this]() { Close(); });
  Reopen(options);

  const std::string key = "delayed-read-key";
  const std::string value(96, 'v');
  ASSERT_OK(Put(key, value));

  ReadOptions read_options;
  read_options.allow_unprepared_value = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek(key);
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), key);
  ASSERT_TRUE(iter->value().empty());

  ASSERT_OK(Flush());

  std::vector<ColumnFamilyMetaData> column_family_metadata;
  db_->GetAllColumnFamilyMetaData(&column_family_metadata);
  ASSERT_EQ(column_family_metadata.size(), 1);
  ASSERT_EQ(column_family_metadata[0].blob_files.size(), 1);
  const BlobMetaData& blob_metadata = column_family_metadata[0].blob_files[0];
  ASSERT_FALSE(blob_metadata.checksum_value.empty());
  ASSERT_EQ(blob_metadata.checksum_method, "FileChecksumCrc32c");

  capturing_fs->Reset();
  ASSERT_TRUE(iter->PrepareValue());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->value().ToString(), value);
  ASSERT_GT(capturing_fs->GetCaptureCount(), 0);
  ASSERT_EQ(capturing_fs->GetFileChecksum(), blob_metadata.checksum_value);
  ASSERT_EQ(capturing_fs->GetFileChecksumFuncName(),
            blob_metadata.checksum_method);

  const int capture_count = capturing_fs->GetCaptureCount();
  ASSERT_EQ(Get(key), value);
  ASSERT_EQ(capturing_fs->GetCaptureCount(), capture_count);
}

TEST_F(DBBlobDirectWriteTest, OrderedTraceUsesLogicalBatchForBlobDirectWrite) {
  AssertOrderedTraceStoresLogicalPut(GetDirectWriteOptions(),
                                     /*expect_blob_files=*/true);
}

TEST_F(DBBlobDirectWriteTest,
       OrderedTraceUsesLogicalBatchForBlobDirectWritePipelinedWrite) {
  Options options = GetDirectWriteOptions();
  options.enable_pipelined_write = true;

  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();

  options.enable_blob_direct_write = false;
  AssertOrderedTraceStoresLogicalPut(options, /*expect_blob_files=*/false);
}

TEST_F(DBBlobDirectWriteTest, OverlappingFlushesPublishTheirOwnBlobFiles) {
  for (bool atomic_flush : {false, true}) {
    SCOPED_TRACE("atomic_flush=" + std::to_string(atomic_flush));
    Options options = GetDirectWriteOptions();
    options.atomic_flush = atomic_flush;
    options.max_background_jobs = 8;
    options.max_write_buffer_number = 4;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    const std::string value(1024, 'v');

    // The flush of the memtable holding "key1" waits while it writes its
    // table file, until a second flush, of the memtable holding "key2", has
    // finished its own table file.
    std::atomic<int> table_writes{0};
    std::atomic<bool> released{false};
    std::promise<void> first_flush_writing;
    std::promise<void> release_first_flush;
    std::shared_future<void> release_first_flush_future =
        release_first_flush.get_future().share();
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::WriteLevel0Table:num_memtables", [&](void*) {
          if (table_writes.fetch_add(1) == 0) {
            first_flush_writing.set_value();
            release_first_flush_future.wait();
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        atomic_flush ? "DBImpl::AtomicFlushMemTablesToOutputFiles:WaitCV"
                     : "DBImpl::FlushMemTableToOutputFile:Finish",
        [&](void*) {
          if (!released.exchange(true)) {
            release_first_flush.set_value();
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    FlushOptions no_wait;
    no_wait.wait = false;
    no_wait.allow_write_stall = true;
    ASSERT_OK(Put("key1", value));
    ASSERT_OK(db_->Flush(no_wait));
    first_flush_writing.get_future().wait();
    ASSERT_OK(Put("key2", value));
    ASSERT_OK(db_->Flush(no_wait));

    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_EQ(2, NumTableFilesAtLevel(0));

    Reopen(options);
    ASSERT_EQ(value, Get("key1"));
    ASSERT_EQ(value, Get("key2"));
  }
}

TEST_F(DBBlobDirectWriteTest, RetryAfterOlderOverlappingFlushFails) {
  Options options = GetDirectWriteOptions();
  options.max_background_jobs = 8;
  options.max_write_buffer_number = 4;
  options.disable_auto_compactions = true;
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  const std::string value(1024, 'v');

  // The flush of the memtable holding "key2" finishes while the older flush,
  // of the memtable holding "key1", is still writing its table file. The
  // newer flush's results wait to be installed after the older one's, but the
  // older flush fails, which rolls the newer memtable back too.
  std::atomic<int> table_writes{0};
  std::atomic<bool> released{false};
  std::atomic<bool> failed{false};
  std::promise<void> first_flush_writing;
  std::promise<void> release_first_flush;
  std::shared_future<void> release_first_flush_future =
      release_first_flush.get_future().share();
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:num_memtables", [&](void*) {
        if (table_writes.fetch_add(1) == 0) {
          first_flush_writing.set_value();
          release_first_flush_future.wait();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushMemTableToOutputFile:Finish", [&](void*) {
        if (!released.exchange(true)) {
          release_first_flush.set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:s", [&](void* arg) {
        if (released.load() && !failed.exchange(true)) {
          IOStatus injected = IOStatus::IOError("injected");
          injected.SetRetryable(true);
          *static_cast<Status*>(arg) = injected;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  FlushOptions no_wait;
  no_wait.wait = false;
  no_wait.allow_write_stall = true;
  ASSERT_OK(Put("key1", value));
  ASSERT_OK(db_->Flush(no_wait));
  first_flush_writing.get_future().wait();
  ASSERT_OK(Put("key2", value));
  ASSERT_OK(db_->Flush(no_wait));

  ASSERT_NOK(dbfull()->TEST_WaitForFlushMemTable());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(failed.load());

  // Retrying the flush must still find the blob files of both memtables.
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(dbfull()->TEST_GetBGError());

  Reopen(options);
  ASSERT_EQ(value, Get("key1"));
  ASSERT_EQ(value, Get("key2"));
}

class BlobFileCreationStatusListener : public EventListener {
 public:
  void OnBlobFileCreated(const BlobFileCreationInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex_);
    statuses_.push_back(info.status.ToString());
  }

  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* /*auto_recovery*/) override {
    bg_error.PermitUncheckedError();
  }

  std::vector<std::string> GetStatuses() {
    std::lock_guard<std::mutex> lock(mutex_);
    return statuses_;
  }

 private:
  std::mutex mutex_;
  std::vector<std::string> statuses_;
};

TEST_F(DBBlobDirectWriteTest, SpaceLimitWhileSealingKeepsBlobFile) {
  Options options = GetDirectWriteOptions();
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  auto listener = std::make_shared<BlobFileCreationStatusListener>();
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key", value));

  // The flush seals the blob file holding "key" and reaches the space limit.
  // It still commits the file, and then writes stop. As for an SST file,
  // Flush() returns the background error set after the commit.
  sst_file_manager->SetMaxAllowedSpaceUsage(1);
  ASSERT_EQ(Status::kSpaceLimit, Flush().subcode());
  ASSERT_EQ(Status::kSpaceLimit, dbfull()->TEST_GetBGError().subcode());
  ASSERT_NOK(Put("key2", "x"));

  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(1U, cf_meta.blob_files.size());
  ASSERT_EQ(value, Get("key"));
  ASSERT_EQ(std::vector<std::string>{"OK"}, listener->GetStatuses());
}

TEST_F(DBBlobDirectWriteTest,
       SpaceLimitWhileSealingDoesNotBlockMemtableSwitch) {
  Options options = GetDirectWriteOptions();
  options.max_write_buffer_number = 4;
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key1", value));

  // While the flush reports the space limit for the blob file holding "key1",
  // a concurrent memtable switch holds the DB mutex and rotates the blob
  // generation.
  port::Thread switch_thread;
  std::atomic<bool> switch_started{false};
  std::promise<void> switch_holds_db_mutex;
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBBlobDirectWriteTest::SpaceLimitWhileSealing:SecondPut",
        "DBImpl::BackgroundCallFlush:start"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:BeforeRotateBlobGeneration", [&](void*) {
        if (switch_started.exchange(false)) {
          switch_holds_db_mutex.set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileCompletionCallback::CallBack::MaxAllowedSpaceReached",
      [&](void*) {
        if (switch_thread.joinable()) {
          return;
        }
        switch_started = true;
        switch_thread = port::Thread([&]() {
          FlushOptions no_wait;
          no_wait.wait = false;
          no_wait.allow_write_stall = true;
          db_->Flush(no_wait).PermitUncheckedError();
        });
        switch_holds_db_mutex.get_future().wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  sst_file_manager->SetMaxAllowedSpaceUsage(1);
  FlushOptions no_wait;
  no_wait.wait = false;
  ASSERT_OK(db_->Flush(no_wait));
  ASSERT_OK(Put("key2", value));
  TEST_SYNC_POINT("DBBlobDirectWriteTest::SpaceLimitWhileSealing:SecondPut");

  dbfull()->TEST_WaitForBackgroundWork().PermitUncheckedError();
  ASSERT_TRUE(switch_thread.joinable());
  switch_thread.join();
  dbfull()->TEST_WaitForBackgroundWork().PermitUncheckedError();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(value, Get("key1"));
  ASSERT_EQ(value, Get("key2"));
}

class IgnoreFlushNoWALErrorListener : public EventListener {
 public:
  void OnBackgroundError(BackgroundErrorReason reason,
                         Status* bg_error) override {
    std::lock_guard<std::mutex> lock(mutex_);
    reasons_.push_back(reason);
    if (reason == BackgroundErrorReason::kFlushNoWAL) {
      *bg_error = Status::OK();
    }
  }

  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* /*auto_recovery*/) override {
    bg_error.PermitUncheckedError();
  }

  std::vector<BackgroundErrorReason> GetReasons() {
    std::lock_guard<std::mutex> lock(mutex_);
    return reasons_;
  }

 private:
  std::mutex mutex_;
  std::vector<BackgroundErrorReason> reasons_;
};

TEST_F(DBBlobDirectWriteTest, SpaceLimitWhileSealingStopsWrites) {
  Options options = GetDirectWriteOptions();
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  auto listener = std::make_shared<IgnoreFlushNoWALErrorListener>();
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key1", value));

  // The space limit is reported for the blob file the flush seals, with the
  // reason kFlush, so a listener that ignores kFlushNoWAL errors still stops
  // writes.
  sst_file_manager->SetMaxAllowedSpaceUsage(1);
  FlushOptions no_wait;
  no_wait.wait = false;
  ASSERT_OK(db_->Flush(no_wait));
  dbfull()->TEST_WaitForBackgroundWork().PermitUncheckedError();
  const std::vector<BackgroundErrorReason> reasons = listener->GetReasons();
  ASSERT_GT(
      std::count(reasons.begin(), reasons.end(), BackgroundErrorReason::kFlush),
      0);
  ASSERT_NOK(Put("key2", value));
}

TEST_F(DBBlobDirectWriteTest, SpaceLimitWhileWriteSealsBlobFile) {
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 2048;
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(env_));
  options.sst_file_manager = sst_file_manager;
  auto listener = std::make_shared<BlobFileCreationStatusListener>();
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key1", value));

  // "key2" does not fit in the blob file holding "key1", so the write seals
  // that file and reaches the space limit. The write still succeeds, and then
  // writes stop.
  sst_file_manager->SetMaxAllowedSpaceUsage(1);
  ASSERT_OK(Put("key2", value));
  ASSERT_EQ(Status::kSpaceLimit, dbfull()->TEST_GetBGError().subcode());
  ASSERT_NOK(Put("key3", "x"));

  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_EQ(2U, CountBlobFiles());
  ASSERT_EQ(value, Get("key1"));
  ASSERT_EQ(value, Get("key2"));
  ASSERT_EQ(std::vector<std::string>{"OK"}, listener->GetStatuses());
}

class FailNthBlobFileOpenFileSystem : public FileSystemWrapper {
 public:
  FailNthBlobFileOpenFileSystem(const std::shared_ptr<FileSystem>& fs,
                                int failing_open)
      : FileSystemWrapper(fs), failing_open_(failing_open) {}

  static const char* kClassName() { return "FailNthBlobFileOpenFileSystem"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewWritableFile(const std::string& fname,
                           const FileOptions& file_opts,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    if (IsBlobFilePath(fname) && ++blob_file_opens_ == failing_open_) {
      return IOStatus::IOError("Injected blob file open error");
    }
    return target()->NewWritableFile(fname, file_opts, result, dbg);
  }

 private:
  const int failing_open_;
  std::atomic<int> blob_file_opens_{0};
};

TEST_F(DBBlobDirectWriteTest, FailedBatchAfterSealCountsGarbageInSealedFile) {
  auto fs = std::make_shared<FailNthBlobFileOpenFileSystem>(
      env_->GetFileSystem(), /*failing_open=*/3);
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Options options = GetDirectWriteOptions();
  options.env = env.get();
  options.blob_file_size = 2048;
  Defer close_db([this]() { Close(); });
  DestroyAndReopen(options);
  const std::string value(1024, 'v');

  // An SST refers to the first blob file, so a later blob file that no SST
  // refers to is dropped only once all its blobs are garbage.
  ASSERT_OK(Put("x", value));
  ASSERT_OK(Flush());

  // "b" does not fit in the blob file holding "a" from the same batch, so the
  // batch seals that file and then fails to open the next one. "a" is garbage
  // in the sealed file, so the flush drops that file.
  WriteBatch batch;
  ASSERT_OK(batch.Put("a", value));
  ASSERT_OK(batch.Put("b", value));
  ASSERT_TRUE(db_->Write(WriteOptions(), &batch).IsIOError());

  ASSERT_OK(Put("c", value));
  ASSERT_OK(Flush());
  ColumnFamilyMetaData cf_meta;
  db_->GetColumnFamilyMetaData(&cf_meta);
  ASSERT_EQ(2U, cf_meta.blob_files.size());
  ASSERT_EQ("NOT_FOUND", Get("a"));
  ASSERT_EQ(value, Get("x"));
  ASSERT_EQ(value, Get("c"));
}

class FailBlobFileSizeFileSystem : public FileSystemWrapper {
 public:
  explicit FailBlobFileSizeFileSystem(const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}

  static const char* kClassName() { return "FailBlobFileSizeFileSystem"; }
  const char* Name() const override { return kClassName(); }

  IOStatus GetFileSize(const std::string& fname, const IOOptions& options,
                       uint64_t* file_size, IODebugContext* dbg) override {
    if (IsBlobFilePath(fname)) {
      return IOStatus::IOError("Injected blob file size error");
    }
    return target()->GetFileSize(fname, options, file_size, dbg);
  }
};

TEST_F(DBBlobDirectWriteTest, SealedBlobFilesTrackedWhenSizeLookupFails) {
  Options options = GetDirectWriteOptions();
  options.blob_file_size = 2048;
  // Only the SstFileManager fails to look up blob file sizes.
  std::shared_ptr<SstFileManager> sst_file_manager(NewSstFileManager(
      env_,
      std::make_shared<FailBlobFileSizeFileSystem>(env_->GetFileSystem())));
  options.sst_file_manager = sst_file_manager;
  DestroyAndReopen(options);
  const std::string value(1024, 'v');

  // "key2" does not fit in the blob file holding "key1", so the write seals
  // that file, and the flush seals the one holding "key2".
  ASSERT_OK(Put("key1", value));
  ASSERT_OK(Put("key2", value));
  ASSERT_OK(Flush());
  ASSERT_EQ(2U, CountBlobFiles());

  std::unordered_map<std::string, uint64_t> blob_file_sizes;
  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  for (const auto& file : files) {
    const std::string path = dbname_ + "/" + file;
    if (IsBlobFilePath(path)) {
      ASSERT_OK(env_->GetFileSize(path, &blob_file_sizes[path]));
    }
  }
  std::unordered_map<std::string, uint64_t> tracked_blob_file_sizes;
  for (const auto& [path, size] : sst_file_manager->GetTrackedFiles()) {
    if (IsBlobFilePath(path)) {
      tracked_blob_file_sizes[path] = size;
    }
  }
  ASSERT_EQ(blob_file_sizes, tracked_blob_file_sizes);

  Reopen(options);
  ASSERT_EQ(value, Get("key1"));
  ASSERT_EQ(value, Get("key2"));
}

class DisableAutoRecoveryListener : public EventListener {
 public:
  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* auto_recovery) override {
    bg_error.PermitUncheckedError();
    *auto_recovery = false;
  }
};

TEST_F(DBBlobDirectWriteTest, FailedBlobSealLeavesMemtableFlushable) {
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(env_));
  Options options = GetDirectWriteOptions();
  options.env = fault_env.get();
  options.listeners.emplace_back(
      std::make_shared<DisableAutoRecoveryListener>());
  for (bool atomic_flush : {false, true}) {
    SCOPED_TRACE("atomic_flush=" + std::to_string(atomic_flush));
    options.atomic_flush = atomic_flush;
    DestroyAndReopen(options);
    Defer close_db([this]() { Close(); });
    const std::string value(1024, 'v');
    ASSERT_OK(Put("key", value));
    // Sync the blob file now. An atomic flush first syncs the closed WALs and,
    // before them, the blob files. With nothing left to sync, the first blob
    // sync of the flush is the footer sync of the seal.
    ASSERT_OK(db_->SyncWAL());

    // The flush fails to sync the footer of the blob file holding "key".
    SetBlobFileSyncCallBack([&](void*) {
      fault_env->SetFilesystemActive(false, Status::NoSpace("injected"));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_NOK(Flush());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_env->SetFilesystemActive(true);

    uint64_t flush_pending = 0;
    ASSERT_TRUE(db_->GetIntProperty(DB::Properties::kMemTableFlushPending,
                                    &flush_pending));
    ASSERT_EQ(1U, flush_pending);
  }
}

// Writes "first", then "second". With a tiny blob_file_size, "second" rolls
// the file of "first" over, and the seal of that file fails. If
// `sync_before_seal`, SyncWAL() runs before "second", so the failed file has
// no unsynced records. Sets `*seal_status` to the error of the failed Put()
// and returns the status of the SyncWAL() that follows.
Status SyncWALAfterFailedRolloverSeal(DBTestBase* test, bool sync_before_seal,
                                      Status* seal_status) {
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(test->env_));
  Options options =
      wide_column_test_util::GetDirectWriteOptions(test->CurrentOptions());
  options.env = fault_env.get();
  options.blob_file_size = 1;
  options.listeners.emplace_back(
      std::make_shared<DisableAutoRecoveryListener>());
  test->DestroyAndReopen(options);
  Defer close_db([test]() { test->Close(); });
  const std::string value(1024, 'v');
  EXPECT_OK(test->Put("first", value));
  if (sync_before_seal) {
    EXPECT_OK(test->db_->SyncWAL());
  }

  // The seal of the full file fails to sync its footer.
  SetBlobFileSyncCallBack([&](void*) {
    fault_env->SetFilesystemActive(false, Status::NoSpace("injected"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  *seal_status = test->Put("second", value);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_env->SetFilesystemActive(true);
  return test->db_->SyncWAL();
}

// A file whose seal failed cannot be synced again. While it has unsynced
// records, SyncWAL() must fail with the seal error, so that no WAL record
// that points to those records becomes durable.
TEST_F(DBBlobDirectWriteTest, SyncWALReturnsErrorOfFailedRolloverSeal) {
  Status seal_status;
  Status s = SyncWALAfterFailedRolloverSeal(this, /*sync_before_seal=*/false,
                                            &seal_status);
  ASSERT_TRUE(seal_status.IsNoSpace()) << seal_status.ToString();
  ASSERT_EQ(s.code(), seal_status.code()) << s.ToString();
  ASSERT_TRUE(s.IsNoSpace()) << s.ToString();
}

// An earlier SyncWAL() already synced every record of the file whose seal
// failed, so the file needs no sync, and the next SyncWAL() succeeds.
TEST_F(DBBlobDirectWriteTest, SyncWALSkipsFailedSealOfSyncedFile) {
  Status seal_status;
  Status s = SyncWALAfterFailedRolloverSeal(this, /*sync_before_seal=*/true,
                                            &seal_status);
  ASSERT_TRUE(seal_status.IsNoSpace()) << seal_status.ToString();
  ASSERT_OK(s);
}

// A flush of "default" syncs the closed WAL and, before it, the blob files of
// "other", without the DB mutex. "other" is dropped and its handle destroyed
// during that blob sync. Its manager and the BlobFileCache that the manager
// uses must stay alive until the sync ends; ASAN reports a
// heap-use-after-free otherwise. The blob files of the test Env report a sync
// that is not thread safe, so this blob sync runs under the manager mutex; see
// DropColumnFamilyDuringUnlockedBlobFsync for the fsync without it.
TEST_F(DBBlobDirectWriteTest, DropColumnFamilyDuringBlobSyncBeforeWalSync) {
  Options options = GetDirectWriteOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "large", std::string(1024, 'v')));
  ASSERT_OK(Put(0, "small", "s"));

  std::atomic<bool> dropped{false};
  SetBlobFileSyncCallBack([&](void*) {
    if (dropped.exchange(true)) {
      return;
    }
    EXPECT_OK(db_->DropColumnFamily(handles_[1]));
    EXPECT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  // The callback captures locals, so clear it also when an assertion fails.
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(Flush(0));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  handles_.resize(1);
  ASSERT_TRUE(dropped);
  ASSERT_EQ(Get("small"), "s");
}

// With the WAL off, no WAL file is ever closed, so the closed-WAL sync before
// a flush in a DB with 2 column families syncs no WAL. It must then sync no
// blob file either: "other" keeps its unsynced blob file, and the flush of
// "default", which has no blob file to seal, syncs no blob file.
TEST_F(DBBlobDirectWriteTest, ClosedWalSyncWithWalOffSkipsBlobSync) {
  Options options = GetDirectWriteOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, handles_[1], "large", std::string(1024, 'v')));
  ASSERT_OK(db_->Put(no_wal, handles_[0], "small", "s"));
  ASSERT_EQ(CountBlobFileSyncs([&]() { ASSERT_OK(Flush(0)); }), 0);
}

// An atomic flush runs the closed-WAL sync with any number of column
// families. With the WAL off it syncs no WAL, so the only blob sync of the
// flush is the seal of the one blob file.
TEST_F(DBBlobDirectWriteTest, AtomicFlushWithWalOffSkipsBlobSync) {
  Options options = GetDirectWriteOptions();
  options.atomic_flush = true;
  DestroyAndReopen(options);
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "large", std::string(1024, 'v')));
  ASSERT_EQ(CountBlobFileSyncs([&]() { ASSERT_OK(Flush()); }), 1);
}

// The WAL is on. The flush of "default" switches the WAL and syncs the closed
// WAL. A large value then goes to "other" without a WAL record, so the current
// WAL stays empty, and the flush of "other" switches no WAL. Its closed-WAL
// sync finds no WAL left to sync, so the only blob sync of that flush is the
// seal of the blob file of "other".
TEST_F(DBBlobDirectWriteTest, ClosedWalSyncOfSyncedWalsSkipsBlobSync) {
  Options options = GetDirectWriteOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", "s"));
  ASSERT_OK(Put(1, "b", "s"));
  ASSERT_OK(Flush(0));
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, handles_[1], "large", std::string(1024, 'v')));
  ASSERT_EQ(CountBlobFileSyncs([&]() { ASSERT_OK(Flush(1)); }), 1);
}

TEST_F(DBBlobDirectWriteTest, FailedBlobFooterSyncFailsRetriedFlush) {
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(env_));
  Options options = GetDirectWriteOptions();
  options.env = fault_env.get();
  options.listeners.emplace_back(
      std::make_shared<DisableAutoRecoveryListener>());
  DestroyAndReopen(options);
  Defer close_db([this]() { Close(); });
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key", value));

  // The flush fails to sync the footer of the blob file holding "key".
  SetBlobFileSyncCallBack([&](void*) {
    fault_env->SetFilesystemActive(false, Status::NoSpace("injected"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_env->SetFilesystemActive(true);

  // That blob file can no longer be sealed, so retrying the flush must fail
  // rather than install a table file that references it.
  ASSERT_NOK(dbfull()->Resume());
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(value, Get("key"));
}

TEST_F(DBBlobDirectWriteTest, CloseAfterFailedBlobSeal) {
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(env_));
  Options options = GetDirectWriteOptions();
  options.env = fault_env.get();
  options.blob_file_size = 2048;
  options.listeners.emplace_back(
      std::make_shared<DisableAutoRecoveryListener>());
  for (bool seal_on_write : {false, true}) {
    SCOPED_TRACE("seal_on_write=" + std::to_string(seal_on_write));
    DestroyAndReopen(options);
    Defer close_db([this]() { Close(); });
    const std::string value(1024, 'v');
    ASSERT_OK(Put("key1", value));

    // Sealing the blob file holding "key1" fails, either in the write that
    // does not fit in it or in the flush. The DB closes without retrying.
    SetBlobFileSyncCallBack([&](void*) {
      fault_env->SetFilesystemActive(false, Status::NoSpace("injected"));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_NOK(seal_on_write ? Put("key2", value) : Flush());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_env->SetFilesystemActive(true);
  }
}

// A blob sync fails, either in a write with sync=true or in SyncWAL(). The
// blob file of that sync can then never be sealed, so no flush of the
// memtable that refers to it can succeed. With paranoid_checks=false, the
// flush error alone does not stop the DB, so a caller that waits for the flush
// would wait forever: a manual Flush(), or the flush that Close() always runs
// with blob direct write. The flush error must stop the DB, so that Flush()
// and Close() return. With paranoid_checks=true, the failed blob sync already
// stopped the DB, and the flush does not change that error. The single column
// family flush and the atomic flush have separate code for this, so the test
// runs both.
TEST_F(DBBlobDirectWriteTest, FailedBlobSyncDoesNotHangFlushOrClose) {
  // One env for all cases: DestroyAndReopen() destroys the DB of the previous
  // case with the options, and so the env, of that case.
  std::unique_ptr<FaultInjectionTestEnv> fault_env(
      new FaultInjectionTestEnv(env_));
  for (bool atomic_flush : {false, true}) {
    for (bool paranoid_checks : {false, true}) {
      for (bool use_sync_wal : {false, true}) {
        for (bool flush_before_close : {false, true}) {
          SCOPED_TRACE(
              "atomic_flush=" + std::to_string(atomic_flush) +
              " paranoid_checks=" + std::to_string(paranoid_checks) +
              " use_sync_wal=" + std::to_string(use_sync_wal) +
              " flush_before_close=" + std::to_string(flush_before_close));
          Options options = GetDirectWriteOptions();
          options.env = fault_env.get();
          options.atomic_flush = atomic_flush;
          options.paranoid_checks = paranoid_checks;
          options.listeners.emplace_back(
              std::make_shared<DisableAutoRecoveryListener>());
          DestroyAndReopen(options);
          Defer close_db([this]() { Close(); });
          const std::string value(1024, 'v');
          ASSERT_OK(Put("key1", value));

          // The first blob sync fails. The blob file holding "key1" keeps the
          // error.
          std::atomic<bool> failed{false};
          SetBlobFileSyncCallBack([&](void* /*arg*/) {
            if (!failed.exchange(true)) {
              fault_env->SetFilesystemActive(false,
                                             Status::NoSpace("injected"));
            }
          });
          SyncPoint::GetInstance()->EnableProcessing();
          // The callback captures locals, so clear it also when an assertion
          // fails.
          Defer clear_sync_points([]() {
            SyncPoint::GetInstance()->DisableProcessing();
            SyncPoint::GetInstance()->ClearAllCallBacks();
          });
          if (use_sync_wal) {
            ASSERT_NOK(db_->SyncWAL());
          } else {
            WriteOptions sync_write;
            sync_write.sync = true;
            ASSERT_NOK(db_->Put(sync_write, "key2", value));
          }
          SyncPoint::GetInstance()->DisableProcessing();
          SyncPoint::GetInstance()->ClearAllCallBacks();
          fault_env->SetFilesystemActive(true);
          const Status error_before_flush = dbfull()->TEST_GetBGError();
          ASSERT_EQ(paranoid_checks, !error_before_flush.ok())
              << error_before_flush.ToString();

          if (flush_before_close) {
            ASSERT_NOK(Flush());
            const Status bg_error = dbfull()->TEST_GetBGError();
            if (paranoid_checks) {
              ASSERT_EQ(error_before_flush.ToString(), bg_error.ToString());
              ASSERT_EQ(error_before_flush.severity(), bg_error.severity());
            } else {
              ASSERT_EQ(Status::Severity::kFatalError, bg_error.severity())
                  << bg_error.ToString();
            }
            ASSERT_NOK(Put("key3", value));
          }
          Close();
        }
      }
    }
  }
}

// Lets one thread wait, without polling, until another thread reports that
// an event happened.
class TestEvent {
 public:
  TestEvent() : cv_(&mu_) {}

  void Set() {
    mu_.Lock();
    set_ = true;
    cv_.SignalAll();
    mu_.Unlock();
  }

  // Returns false if the event is not set within kTimeoutMicros, so that a
  // broken test fails instead of hanging. The 5 minutes are far more than the
  // tests need, and less than a typical test runner timeout.
  bool Wait() {
    constexpr uint64_t kTimeoutMicros = 5ULL * 60 * 1000 * 1000;
    const uint64_t deadline =
        SystemClock::Default()->NowMicros() + kTimeoutMicros;
    mu_.Lock();
    while (!set_ && !cv_.TimedWait(deadline)) {
    }
    const bool set = set_;
    mu_.Unlock();
    return set;
  }

 private:
  port::Mutex mu_;
  port::CondVar cv_;
  bool set_ = false;
};

// Runs `fn` on a helper thread and waits for it. If `fn` does not return
// within TestEvent's timeout (kTimeoutMicros, 5 minutes), the test cannot
// recover (the hung thread holds DB locks, so closing the DB would hang too),
// so this reports the failure and aborts the process. A regression then fails
// the test instead of hanging it.
void RunOrAbortOnHang(const std::function<void()>& fn) {
  TestEvent done;
  port::Thread thread([&]() {
    fn();
    done.Set();
  });
  if (!done.Wait()) {
    fprintf(stderr, "The DB call did not return; aborting the test\n");
    std::abort();
  }
  thread.join();
}

// Fails the next sync of a blob file once fail_next_blob_sync_ is set, with an
// IOError of file scope.
class FailBlobSyncFileSystem : public FileSystemWrapper {
 public:
  explicit FailBlobSyncFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailBlobSyncFileSystem"; }

  IOStatus NewWritableFile(const std::string& fname, const FileOptions& opts,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    IOStatus s = target()->NewWritableFile(fname, opts, result, dbg);
    uint64_t number = 0;
    FileType type = kWalFile;
    const size_t separator = fname.rfind(kFilePathSeparator);
    if (s.ok() && ParseFileName(fname.substr(separator + 1), &number, &type) &&
        type == kBlobFile) {
      result->reset(new FailingBlobFile(std::move(*result), this));
    }
    return s;
  }

  std::atomic<bool> fail_next_blob_sync_{false};
  // Makes the injected error retryable, without a file scope, instead of a
  // file-scoped error.
  bool retryable_ = false;
  // If set, makes the injected status, instead of the IOError above.
  std::function<IOStatus()> injected_status_;

 private:
  class FailingBlobFile : public FSWritableFileOwnerWrapper {
   public:
    FailingBlobFile(std::unique_ptr<FSWritableFile>&& target,
                    FailBlobSyncFileSystem* fs)
        : FSWritableFileOwnerWrapper(std::move(target)), fs_(fs) {}

    IOStatus Sync(const IOOptions& options, IODebugContext* dbg) override {
      if (fs_->fail_next_blob_sync_.exchange(false)) {
        if (fs_->injected_status_) {
          return fs_->injected_status_();
        }
        IOStatus error = IOStatus::IOError("injected blob sync error");
        if (fs_->retryable_) {
          error.SetRetryable(true);
        } else {
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
        }
        return error;
      }
      return FSWritableFileOwnerWrapper::Sync(options, dbg);
    }
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      return Sync(options, dbg);
    }

   private:
    FailBlobSyncFileSystem* const fs_;
  };
};

// A blob sync failure in SyncWAL() is a blob error. Even with a file-scope
// IOError and paranoid_checks=true, it must not quarantine the current WAL,
// which a WAL error of file scope would do. It still sets a background error.
TEST_F(DBBlobDirectWriteTest, BlobSyncFailureInSyncWALDoesNotQuarantineWal) {
  auto fs = std::make_shared<FailBlobSyncFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
  Options options = GetDirectWriteOptions();
  options.env = fail_env.get();
  options.paranoid_checks = true;
  options.listeners.emplace_back(
      std::make_shared<DisableAutoRecoveryListener>());
  DestroyAndReopen(options);
  // Close the DB and forget `fail_env` before it is destroyed, also when an
  // assertion fails, because the test cleanup uses the last options.
  Defer forget_fail_env([&]() {
    Close();
    last_options_ = GetDirectWriteOptions();
  });

  ASSERT_OK(Put("large", std::string(1024, 'v')));
  fs->fail_next_blob_sync_ = true;
  ASSERT_NOK(db_->SyncWAL());
  ASSERT_EQ(0U, dbfull()->TEST_GetWALRecoveryCutoff());
  ASSERT_NOK(dbfull()->TEST_GetBGError());
}

// Counts the automatic recoveries that the DB starts.
class CountRecoveryBeginListener : public EventListener {
 public:
  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/,
                            Status /*bg_error*/,
                            bool* /*auto_recovery*/) override {
    ++recovery_begins_;
  }
  std::atomic<int> recovery_begins_{0};
};

// A blob file sync fails on the write path, in SyncWAL() or in a write with
// sync=true, with a retryable error. The file keeps the error, so it can never
// be synced or sealed again, and an automatic recovery would fail at the flush
// seal. As in the flush (see FailedBlobSealInFlushIsFatal), the write path sets
// kFatalError and starts no automatic recovery. (A failed fsync of the blob
// directory keeps the normal mapping; see FailedBlobDirectorySyncRecovers.)
TEST_F(DBBlobDirectWriteTest, FailedBlobSyncOnWritePathIsFatal) {
  for (bool use_sync_wal : {true, false}) {
    SCOPED_TRACE("use_sync_wal=" + std::to_string(use_sync_wal));
    auto fs = std::make_shared<FailBlobSyncFileSystem>(env_->GetFileSystem());
    fs->retryable_ = true;
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    auto listener = std::make_shared<CountRecoveryBeginListener>();
    Options options = GetDirectWriteOptions();
    options.env = fail_env.get();
    options.paranoid_checks = true;
    options.listeners.emplace_back(listener);
    options.statistics = CreateDBStatistics();
    // Automatic recovery is on, with a short wait between attempts.
    options.max_bgerror_resume_count = 10;
    options.bgerror_resume_retry_interval = 1000;  // 1 ms
    DestroyAndReopen(options);
    // Close the DB and forget `fail_env` before it is destroyed, also when an
    // assertion fails, because the test cleanup uses the last options.
    Defer forget_fail_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });

    const std::string value(1024, 'v');
    ASSERT_OK(Put("large", value));
    fs->fail_next_blob_sync_ = true;
    if (use_sync_wal) {
      ASSERT_NOK(db_->SyncWAL());
    } else {
      const SequenceNumber seq_before = db_->GetLatestSequenceNumber();
      WriteOptions sync_write;
      sync_write.sync = true;
      ASSERT_NOK(db_->Put(sync_write, "large2", value));
      // The failed write left no WAL record, so its sequence number is not
      // used.
      ASSERT_EQ(db_->GetLatestSequenceNumber(), seq_before);
    }
    const Status bg_error = dbfull()->TEST_GetBGError();
    ASSERT_EQ(Status::Severity::kFatalError, bg_error.severity())
        << bg_error.ToString();
    ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());
    ASSERT_EQ(listener->recovery_begins_.load(), 0);
    // The IO error is counted in both error counters.
    ASSERT_EQ(options.statistics->getTickerCount(ERROR_HANDLER_BG_ERROR_COUNT),
              1U);
    ASSERT_EQ(
        options.statistics->getTickerCount(ERROR_HANDLER_BG_IO_ERROR_COUNT),
        1U);
    ASSERT_EQ(Get("large"), value);
  }
}

// A blob file fails to seal in a flush with a file-scoped IOError, which
// ErrorHandler treats as retryable and would recover from automatically. The
// blob file holds the only copy of its values, so a retry cannot fix it: the
// flush sets kFatalError, starts no automatic recovery, and DB::Resume()
// fails. With paranoid_checks on and off, Flush() returns the error instead of
// waiting. After a reopen, WAL replay restores the value.
TEST_F(DBBlobDirectWriteTest, FailedBlobSealInFlushIsFatal) {
  for (bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    auto fs = std::make_shared<FailBlobSyncFileSystem>(env_->GetFileSystem());
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    Options options = GetDirectWriteOptions();
    options.env = fail_env.get();
    options.paranoid_checks = paranoid_checks;
    // Automatic recovery is on, with a short wait between attempts.
    options.max_bgerror_resume_count = 10;
    options.bgerror_resume_retry_interval = 1000;  // 1 ms
    DestroyAndReopen(options);
    // Close the DB and forget `fail_env` before it is destroyed, also when an
    // assertion fails, because the test cleanup uses the last options.
    Defer forget_fail_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });

    const std::string value(1024, 'v');
    ASSERT_OK(Put("large", value));
    // The only blob sync in this flush is the footer sync of the seal.
    fs->fail_next_blob_sync_ = true;
    Status flush_status;
    RunOrAbortOnHang([&]() { flush_status = Flush(); });
    ASSERT_NOK(flush_status);
    const Status bg_error = dbfull()->TEST_GetBGError();
    ASSERT_EQ(Status::Severity::kFatalError, bg_error.severity())
        << bg_error.ToString();
    ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());
    ASSERT_NOK(dbfull()->Resume());
    ASSERT_NOK(Put("after", value));
    ASSERT_EQ(Get("large"), value);

    // After a reopen, WAL replay reads the value back from the blob file that
    // failed to seal, which is not in the MANIFEST.
    Close();
    Options reopen_options = options;
    reopen_options.env = env_;
    Reopen(reopen_options);
    ASSERT_EQ(Get("large"), value);
    ASSERT_OK(Flush());
    ASSERT_EQ(Get("large"), value);
  }
}

// Gives every directory the default FSDirectory::Close(), which returns
// NotSupported.
class NoDirCloseFileSystem : public FileSystemWrapper {
 public:
  explicit NoDirCloseFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "NoDirCloseFileSystem"; }

  IOStatus NewDirectory(const std::string& name, const IOOptions& io_opts,
                        std::unique_ptr<FSDirectory>* result,
                        IODebugContext* dbg) override {
    IOStatus s = target()->NewDirectory(name, io_opts, result, dbg);
    if (s.ok()) {
      result->reset(new NoCloseDirectory(std::move(*result)));
    }
    return s;
  }

 private:
  class NoCloseDirectory : public FSDirectoryWrapper {
   public:
    explicit NoCloseDirectory(std::unique_ptr<FSDirectory>&& target)
        : FSDirectoryWrapper(std::move(target)) {}

    IOStatus Close(const IOOptions& /*options*/,
                   IODebugContext* /*dbg*/) override {
      return IOStatus::NotSupported("Close");
    }
  };
};

// FSDirectory::Close() is optional, and its default returns NotSupported. The
// blob directory sync must accept that, so sync writes and SyncWAL() work on
// such a file system.
TEST_F(DBBlobDirectWriteTest, BlobDirectorySyncAcceptsUnsupportedClose) {
  auto fs = std::make_shared<NoDirCloseFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> no_close_env = NewCompositeEnv(fs);
  Options options = GetDirectWriteOptions();
  options.env = no_close_env.get();
  DestroyAndReopen(options);
  // Close the DB and forget `no_close_env` before it is destroyed, also when
  // an assertion fails, because the test cleanup uses the last options.
  Defer forget_env([&]() {
    Close();
    last_options_ = GetDirectWriteOptions();
  });
  WriteOptions sync_write;
  sync_write.sync = true;
  // Each write creates a blob file in a new partition, so each sync also
  // syncs the blob directory.
  ASSERT_OK(db_->Put(sync_write, "large1", std::string(1024, 'a')));
  ASSERT_OK(Put("large2", std::string(1024, 'b')));
  ASSERT_OK(db_->SyncWAL());
  ASSERT_EQ(Get("large1"), std::string(1024, 'a'));
}

// Fails the next directory fsync once fail_next_dir_fsync_ is set.
class FailDirFsyncFileSystem : public FileSystemWrapper {
 public:
  explicit FailDirFsyncFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailDirFsyncFileSystem"; }

  IOStatus NewDirectory(const std::string& name, const IOOptions& io_opts,
                        std::unique_ptr<FSDirectory>* result,
                        IODebugContext* dbg) override {
    IOStatus s = target()->NewDirectory(name, io_opts, result, dbg);
    if (s.ok()) {
      result->reset(new FailingDirectory(std::move(*result), this));
    }
    return s;
  }

  std::atomic<bool> fail_next_dir_fsync_{false};
  std::atomic<int> failed_dir_fsyncs_{0};
  // Makes the injected error retryable.
  bool retryable_ = false;
  // If set, makes the injected status, instead of the IOError above.
  std::function<IOStatus()> injected_status_;

 private:
  class FailingDirectory : public FSDirectoryWrapper {
   public:
    FailingDirectory(std::unique_ptr<FSDirectory>&& target,
                     FailDirFsyncFileSystem* fs)
        : FSDirectoryWrapper(std::move(target)), fs_(fs) {}

    IOStatus FsyncWithDirOptions(const IOOptions& options, IODebugContext* dbg,
                                 const DirFsyncOptions& dir_options) override {
      if (fs_->fail_next_dir_fsync_.exchange(false)) {
        ++fs_->failed_dir_fsyncs_;
        if (fs_->injected_status_) {
          return fs_->injected_status_();
        }
        IOStatus s = IOStatus::IOError("injected directory fsync error");
        s.SetRetryable(fs_->retryable_);
        return s;
      }
      return FSDirectoryWrapper::FsyncWithDirOptions(options, dbg, dir_options);
    }

   private:
    FailDirFsyncFileSystem* const fs_;
  };
};

// A failed fsync of the blob directory does not leave a blob file writer in a
// failed state. But with paranoid_checks=false, the failed flush is not tried
// again by itself, so a Flush() that waits for it would wait forever. The flush
// whose closed-WAL sync hits the error must stop the DB instead, as for a
// failed file sync. With paranoid_checks=true, see
// FailedBlobDirectorySyncRecovers.
TEST_F(DBBlobDirectWriteTest, FailedBlobDirectorySyncStopsDB) {
  auto fs = std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
  Options options = GetDirectWriteOptions();
  options.env = fail_env.get();
  options.paranoid_checks = false;
  DestroyAndReopen(options);
  // Close the DB and forget `fail_env` before it is destroyed, also when an
  // assertion fails, because the test cleanup uses the last options.
  Defer forget_fail_env([&]() {
    Close();
    last_options_ = GetDirectWriteOptions();
  });
  CreateAndReopenWithCF({"other"}, options);

  // "other" creates a blob file, so its blob directory needs a sync. The
  // flush of "default" syncs the closed WAL and, before it, the blob files and
  // the blob directory of "other".
  const std::string value(1024, 'v');
  ASSERT_OK(Put(1, "large", value));
  ASSERT_OK(Put(0, "small", "s"));
  fs->fail_next_dir_fsync_ = true;
  Status flush_status;
  RunOrAbortOnHang([&]() { flush_status = Flush(0); });
  ASSERT_EQ(1, fs->failed_dir_fsyncs_.load());
  ASSERT_NOK(flush_status);
  ASSERT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_NOK(dbfull()->Resume());
  ASSERT_EQ(Get(1, "large"), value);
}

// With paranoid_checks=true, a failed fsync of the blob directory gets the
// normal background error mapping, as for a failed WAL sync: a retryable error
// becomes a hard error, and automatic recovery runs the flush again, which
// syncs the directory again. The DB then accepts writes, and the flushed
// value is readable.
TEST_F(DBBlobDirectWriteTest, FailedBlobDirectorySyncRecovers) {
  auto fs = std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
  fs->retryable_ = true;
  std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
  Options options = GetDirectWriteOptions();
  options.env = fail_env.get();
  options.paranoid_checks = true;
  DestroyAndReopen(options);
  Defer forget_fail_env([&]() {
    Close();
    last_options_ = GetDirectWriteOptions();
  });
  CreateAndReopenWithCF({"other"}, options);

  const std::string value(1024, 'v');
  ASSERT_OK(Put(1, "large", value));
  ASSERT_OK(Put(0, "small", "s"));
  // Automatic recovery starts only after Flush(0) returned and the error was
  // checked. Otherwise a recovery that finishes first can make Flush(0)
  // return OK.
  SyncPoint::GetInstance()->LoadDependency(
      {{"FailedBlobDirectorySyncRecovers:Checked",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FailedBlobDirectorySyncRecovers:Recovered"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->LoadDependency({});
  });
  fs->fail_next_dir_fsync_ = true;
  Status flush_status;
  RunOrAbortOnHang([&]() { flush_status = Flush(0); });
  ASSERT_EQ(1, fs->failed_dir_fsyncs_.load());
  ASSERT_NOK(flush_status);
  // A fatal error would stop the DB with no recovery to wait for.
  ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kHardError);
  TEST_SYNC_POINT("FailedBlobDirectorySyncRecovers:Checked");
  RunOrAbortOnHang(
      [&]() { TEST_SYNC_POINT("FailedBlobDirectorySyncRecovers:Recovered"); });
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(Put(0, "after", "a"));
  ASSERT_OK(Flush(1));
  ASSERT_EQ(Get(1, "large"), value);
  ASSERT_EQ(Get(0, "after"), "a");
  ASSERT_EQ(1, fs->failed_dir_fsyncs_.load());
}

// A failed fsync of the blob directory on the write path, in SyncWAL() or a
// write with sync=true, with paranoid_checks=true, keeps the normal background
// error mapping: a retryable error is not fatal, and DB::Resume() recovers.
// (A failed blob file sync is fatal; see FailedBlobSyncOnWritePathIsFatal.)
TEST_F(DBBlobDirectWriteTest, FailedBlobDirectorySyncOnWritePathIsRetryable) {
  for (bool use_sync_wal : {true, false}) {
    SCOPED_TRACE("use_sync_wal=" + std::to_string(use_sync_wal));
    auto fs = std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
    fs->retryable_ = true;
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    Options options = GetDirectWriteOptions();
    options.env = fail_env.get();
    options.paranoid_checks = true;
    // No automatic recovery: the test resumes the DB itself.
    options.max_bgerror_resume_count = 0;
    DestroyAndReopen(options);
    Defer forget_fail_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });

    // The write creates a blob file, so the next WAL sync fsyncs the blob
    // directory.
    const std::string value(1024, 'v');
    ASSERT_OK(Put("large", value));
    fs->fail_next_dir_fsync_ = true;
    if (use_sync_wal) {
      ASSERT_NOK(db_->SyncWAL());
    } else {
      WriteOptions sync_write;
      sync_write.sync = true;
      ASSERT_NOK(db_->Put(sync_write, "small", "s"));
    }
    ASSERT_EQ(1, fs->failed_dir_fsyncs_.load());
    const Status bg_error = dbfull()->TEST_GetBGError();
    ASSERT_NOK(bg_error);
    ASSERT_LT(bg_error.severity(), Status::Severity::kFatalError)
        << bg_error.ToString();
    ASSERT_OK(dbfull()->Resume());
    ASSERT_OK(db_->SyncWAL());
    ASSERT_EQ(Get("large"), value);
  }
}

// A failed fsync of the blob directory leaves the directory marked for a sync,
// so the next blob sync must run and fsync it again, although no blob file has
// unsynced records then. The blob sync runs in the flush of DB::Resume() or in
// the next SyncWAL(). Otherwise that call would return OK while the new blob
// file's directory entry is still not durable.
TEST_F(DBBlobDirectWriteTest, FailedBlobDirectorySyncIsRetried) {
  for (bool resume : {true, false}) {
    SCOPED_TRACE("resume=" + std::to_string(resume));
    auto fs = std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
    fs->retryable_ = true;
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    Options options = GetDirectWriteOptions();
    options.env = fail_env.get();
    options.paranoid_checks = true;
    // No automatic recovery, which would sync the directory by itself.
    options.max_bgerror_resume_count = 0;
    DestroyAndReopen(options);
    Defer forget_fail_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });
    ASSERT_OK(Put("large", std::string(1024, 'v')));
    fs->fail_next_dir_fsync_ = true;
    ASSERT_NOK(db_->SyncWAL());
    ASSERT_EQ(1, fs->failed_dir_fsyncs_.load());

    std::atomic<int> dir_syncs{0};
    SyncPoint::GetInstance()->SetCallBack(
        "BlobFilePartitionManager::SyncBlobDirectory",
        [&](void* /*arg*/) { ++dir_syncs; });
    SyncPoint::GetInstance()->EnableProcessing();
    Defer clear_sync_points([]() {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });
    if (resume) {
      ASSERT_OK(dbfull()->Resume());
    } else {
      ASSERT_OK(db_->SyncWAL());
    }
    ASSERT_EQ(dir_syncs.load(), 1);
  }
}

// Calls SyncWAL() from the first OnBackgroundError.
class SyncWALOnBackgroundErrorListener : public EventListener {
 public:
  void OnBackgroundError(BackgroundErrorReason /*reason*/,
                         Status* /*bg_error*/) override {
    if (db_ != nullptr && !called_.exchange(true)) {
      sync_status_ = db_->SyncWAL();
    }
  }
  DB* db_ = nullptr;
  std::atomic<bool> called_{false};
  Status sync_status_;
};

// The blob sync of a write with sync=true fails, and an OnBackgroundError
// listener calls SyncWAL(). The listener runs on the write's own thread. The
// write marked its WALs as being synced, and SyncWAL() waits for such marks,
// so the write must clear them before it reports the error. A failed file sync
// fails again in the listener's SyncWAL(); a failed directory fsync is retried
// there and succeeds.
TEST_F(DBBlobDirectWriteTest, SyncWALInListenerOfFailedBlobSyncDoesNotHang) {
  for (bool fail_dir : {false, true}) {
    SCOPED_TRACE("fail_dir=" + std::to_string(fail_dir));
    auto dir_fs =
        std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
    dir_fs->retryable_ = true;
    auto fs = std::make_shared<FailBlobSyncFileSystem>(dir_fs);
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    auto listener = std::make_shared<SyncWALOnBackgroundErrorListener>();
    Options options = GetDirectWriteOptions();
    options.env = fail_env.get();
    options.paranoid_checks = true;
    options.max_bgerror_resume_count = 0;
    options.listeners.emplace_back(listener);
    DestroyAndReopen(options);
    Defer forget_fail_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });
    listener->db_ = db_.get();

    const SequenceNumber seq_before = db_->GetLatestSequenceNumber();
    fs->fail_next_blob_sync_ = !fail_dir;
    dir_fs->fail_next_dir_fsync_ = fail_dir;
    WriteOptions sync_write;
    sync_write.sync = true;
    Status write_status;
    RunOrAbortOnHang([&]() {
      write_status = db_->Put(sync_write, "large", std::string(1024, 'v'));
    });
    ASSERT_NOK(write_status);
    ASSERT_TRUE(listener->called_);
    if (fail_dir) {
      ASSERT_OK(listener->sync_status_);
    } else {
      ASSERT_NOK(listener->sync_status_);
    }
    ASSERT_NOK(dbfull()->TEST_GetBGError());
    ASSERT_EQ(db_->GetLatestSequenceNumber(), seq_before);
  }
}

// Which blob sync errors on the write path set a background error.
// - IOFenced sets one also with paranoid_checks=false, as for a WAL error:
//   another process owns the files now, so this DB must stop.
// - Busy from a blob file sync is fatal with paranoid_checks=true, as every
//   error of a file sync: the file writer keeps any error, so the file can
//   never be synced again.
// - Busy from the fsync of the blob directory sets none, as for a WAL error:
//   the directory stays marked, and the next WAL sync tries it again.
TEST_F(DBBlobDirectWriteTest, BlobSyncErrorsThatSetBackgroundError) {
  struct TestCase {
    bool fail_dir;
    bool fenced;  // IOFenced, otherwise Busy
    bool paranoid_checks;
    bool stops_db;
  };
  for (const TestCase& c :
       {TestCase{false, true, false, true}, TestCase{true, true, false, true},
        TestCase{false, false, true, true}, TestCase{true, false, true, false},
        TestCase{false, false, false, false}}) {
    for (bool use_sync_wal : {true, false}) {
      SCOPED_TRACE("fail_dir=" + std::to_string(c.fail_dir) +
                   " fenced=" + std::to_string(c.fenced) +
                   " paranoid_checks=" + std::to_string(c.paranoid_checks) +
                   " use_sync_wal=" + std::to_string(use_sync_wal));
      const auto injected = [&c]() {
        return c.fenced ? IOStatus::IOFenced("injected")
                        : IOStatus::Busy("injected");
      };
      auto dir_fs =
          std::make_shared<FailDirFsyncFileSystem>(env_->GetFileSystem());
      dir_fs->injected_status_ = injected;
      auto fs = std::make_shared<FailBlobSyncFileSystem>(dir_fs);
      fs->injected_status_ = injected;
      std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
      Options options = GetDirectWriteOptions();
      options.env = fail_env.get();
      options.paranoid_checks = c.paranoid_checks;
      options.max_bgerror_resume_count = 0;
      DestroyAndReopen(options);
      Defer forget_fail_env([&]() {
        Close();
        last_options_ = GetDirectWriteOptions();
      });

      ASSERT_OK(Put("large", std::string(1024, 'v')));
      fs->fail_next_blob_sync_ = !c.fail_dir;
      dir_fs->fail_next_dir_fsync_ = c.fail_dir;
      if (use_sync_wal) {
        ASSERT_NOK(db_->SyncWAL());
      } else {
        WriteOptions sync_write;
        sync_write.sync = true;
        ASSERT_NOK(db_->Put(sync_write, "small", "s"));
      }
      const Status bg_error = dbfull()->TEST_GetBGError();
      if (c.stops_db) {
        ASSERT_NOK(bg_error);
        ASSERT_GE(bg_error.severity(), Status::Severity::kFatalError)
            << bg_error.ToString();
      } else {
        ASSERT_OK(bg_error);
      }
      if (c.fail_dir) {
        // The failed fsync is tried again and succeeds.
        ASSERT_OK(db_->SyncWAL());
      } else {
        // The file cannot be synced any more, whatever the error was.
        ASSERT_NOK(db_->SyncWAL());
      }
    }
  }
}

namespace {
// Wraps writable blob files so that IsSyncThreadSafe() returns `thread_safe`.
// Other files keep their own answer: SyncWAL() needs a WAL file with a
// thread-safe sync.
class SyncThreadSafetyFileSystem : public FileSystemWrapper {
 public:
  SyncThreadSafetyFileSystem(const std::shared_ptr<FileSystem>& target,
                             bool thread_safe)
      : FileSystemWrapper(target), thread_safe_(thread_safe) {}

  const char* Name() const override { return "SyncThreadSafetyFileSystem"; }

  IOStatus NewWritableFile(const std::string& name, const FileOptions& options,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* dbg) override {
    IOStatus s = target()->NewWritableFile(name, options, result, dbg);
    // Blob file names end with ".blob" (see BlobFileName()).
    const Slice suffix(".blob");
    if (s.ok() && Slice(name).ends_with(suffix)) {
      result->reset(new File(std::move(*result), thread_safe_));
    }
    return s;
  }

 private:
  class File : public FSWritableFileOwnerWrapper {
   public:
    File(std::unique_ptr<FSWritableFile>&& target, bool thread_safe)
        : FSWritableFileOwnerWrapper(std::move(target)),
          thread_safe_(thread_safe) {}
    bool IsSyncThreadSafe() const override { return thread_safe_; }

   private:
    const bool thread_safe_;
  };

  const bool thread_safe_;
};
}  // namespace

// Runs a DB whose blob files have a thread-safe sync, so the blob sync runs
// without the manager mutex. The blob files of the test Env (SpecialEnv)
// report IsSyncThreadSafe() as false, although SpecialEnv only passes Append()
// and Sync() through to the base file, whose sync is thread safe. So these
// tests wrap the test Env's file system (also the encrypted one of the
// ENCRYPTED_ENV build) and make its blob files report a thread-safe sync.
class DBBlobDirectWriteUnlockedSyncTest : public DBBlobDirectWriteTest {
 protected:
  DBBlobDirectWriteUnlockedSyncTest()
      : env_with_thread_safe_sync_(
            NewCompositeEnv(std::make_shared<SyncThreadSafetyFileSystem>(
                env_->GetFileSystem(), /*thread_safe=*/true))) {}

  ~DBBlobDirectWriteUnlockedSyncTest() override {
    Close();
    last_options_ = GetDirectWriteOptions();
  }

  Options GetUnlockedSyncOptions() {
    Options options = GetDirectWriteOptions();
    options.env = env_with_thread_safe_sync_.get();
    return options;
  }

  std::unique_ptr<Env> env_with_thread_safe_sync_;
};

// The blob sync of SyncWAL() runs its file fsync without the manager mutex. A
// memtable switch, which takes the manager mutex while it holds the DB mutex,
// completes while that fsync is blocked.
TEST_F(DBBlobDirectWriteUnlockedSyncTest,
       MemtableSwitchDoesNotWaitForBlobFsync) {
  Options options = GetUnlockedSyncOptions();
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key", value));

  std::atomic<int> unlocked_syncs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobLogWriter::SyncWithoutFlush",
      [&](void* /*arg*/) { ++unlocked_syncs; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"BlobFilePartitionManager::SyncAllOpenFiles:Unlocked",
        "MemtableSwitchDoesNotWaitForBlobFsync:Switch"},
       {"MemtableSwitchDoesNotWaitForBlobFsync:Switched",
        "BlobLogWriter::SyncWithoutFlush"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->LoadDependency({});
  });
  Status sync_status;
  port::Thread syncer([&]() { sync_status = db_->SyncWAL(); });
  TEST_SYNC_POINT("MemtableSwitchDoesNotWaitForBlobFsync:Switch");
  RunOrAbortOnHang([&]() { ASSERT_OK(dbfull()->TEST_SwitchMemtable()); });
  TEST_SYNC_POINT("MemtableSwitchDoesNotWaitForBlobFsync:Switched");
  syncer.join();
  ASSERT_OK(sync_status);
  ASSERT_EQ(unlocked_syncs.load(), 1);
  SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("key"), value);
}

// A rollover seal closes the writer of the file, so it waits while the blob
// sync of SyncWAL() fsyncs that file without the manager mutex. The fsync
// below finishes only after the seal waits, and both calls then complete.
TEST_F(DBBlobDirectWriteUnlockedSyncTest, SealWaitsForBlobFsync) {
  Options options = GetUnlockedSyncOptions();
  // The second value does not fit in the file of the first one, so its write
  // seals that file.
  options.blob_file_size = 1500;
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key1", value));

  std::atomic<int> waits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::WaitForSyncLocked:Wait",
      [&](void* /*arg*/) { ++waits; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"BlobFilePartitionManager::SyncAllOpenFiles:Unlocked",
        "SealWaitsForBlobFsync:Write"},
       {"BlobFilePartitionManager::WaitForSyncLocked:Wait",
        "BlobFilePartitionManager::SyncAllOpenFiles:AfterUnlockedSync"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->LoadDependency({});
  });
  Status sync_status;
  port::Thread syncer([&]() { sync_status = db_->SyncWAL(); });
  TEST_SYNC_POINT("SealWaitsForBlobFsync:Write");
  RunOrAbortOnHang([&]() { ASSERT_OK(Put("key2", value)); });
  syncer.join();
  ASSERT_OK(sync_status);
  ASSERT_GE(waits.load(), 1);
  SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("key1"), value);
  ASSERT_EQ(Get("key2"), value);
}

// A write creates a blob file in another partition while the blob sync of
// SyncWAL() fsyncs the blob directory without the manager mutex. That fsync
// may not cover the new file's directory entry, so the sync must leave the
// directory marked, and the next SyncWAL() fsyncs the directory again.
TEST_F(DBBlobDirectWriteUnlockedSyncTest,
       FileCreatedDuringDirFsyncKeepsDirFlag) {
  Options options = GetUnlockedSyncOptions();
  // The default strategy picks the partitions in turn, so the second write
  // creates a second blob file.
  options.blob_direct_write_partitions = 2;
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("first", value));

  bool written = false;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::SyncBlobDirectory", [&](void* /*arg*/) {
        if (written) {
          return;
        }
        written = true;
        port::Thread writer([&]() { EXPECT_OK(Put("second", value)); });
        writer.join();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SyncWAL());
  ASSERT_TRUE(written);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::atomic<int> dir_syncs{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::SyncBlobDirectory",
      [&](void* /*arg*/) { ++dir_syncs; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->SyncWAL());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(dir_syncs.load(), 1);
  ASSERT_EQ(Get("first"), value);
  ASSERT_EQ(Get("second"), value);
}

// While the blob sync of SyncWAL() fsyncs a blob file without the manager
// mutex, a write appends to that file, and a memtable switch then moves the
// file to a pending generation. The fsync may not cover the append, so the next
// SyncWAL() must sync the file again, although no active file is unsynced.
TEST_F(DBBlobDirectWriteUnlockedSyncTest,
       AppendAndMemtableSwitchDuringBlobFsync) {
  Options options = GetUnlockedSyncOptions();
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  ASSERT_OK(Put("key1", value));

  bool switched = false;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::SyncAllOpenFiles:Unlocked",
      [&](void* /*arg*/) {
        if (switched) {
          return;
        }
        switched = true;
        port::Thread writer([&]() {
          EXPECT_OK(Put("key2", value));
          EXPECT_OK(dbfull()->TEST_SwitchMemtable());
        });
        writer.join();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SyncWAL());
  ASSERT_TRUE(switched);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ(CountBlobFileSyncs([&]() { ASSERT_OK(db_->SyncWAL()); }), 1);
  ASSERT_OK(Flush());
  ASSERT_EQ(Get("key1"), value);
  ASSERT_EQ(Get("key2"), value);
}

// A flush seal closes the writer of the file, so it waits while the blob sync
// of SyncWAL() fsyncs that file without the manager mutex. The writes skip the
// WAL, so the flush has no closed WAL to sync and does not wait for the sync
// of SyncWAL() before its seal. The fsync below finishes only after the seal
// waits, and both calls then complete.
TEST_F(DBBlobDirectWriteUnlockedSyncTest, FlushSealWaitsForBlobFsync) {
  Options options = GetUnlockedSyncOptions();
  DestroyAndReopen(options);
  const std::string value(1024, 'v');
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "key", value));

  std::atomic<int> waits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::WaitForSyncLocked:Wait",
      [&](void* /*arg*/) { ++waits; });
  SyncPoint::GetInstance()->LoadDependency(
      {{"BlobFilePartitionManager::SyncAllOpenFiles:Unlocked",
        "FlushSealWaitsForBlobFsync:Flush"},
       {"BlobFilePartitionManager::WaitForSyncLocked:Wait",
        "BlobFilePartitionManager::SyncAllOpenFiles:AfterUnlockedSync"}});
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->LoadDependency({});
  });
  Status sync_status;
  port::Thread syncer([&]() { sync_status = db_->SyncWAL(); });
  TEST_SYNC_POINT("FlushSealWaitsForBlobFsync:Flush");
  RunOrAbortOnHang([&]() { ASSERT_OK(Flush()); });
  syncer.join();
  ASSERT_OK(sync_status);
  ASSERT_GE(waits.load(), 1);
  SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_EQ(Get("key"), value);
}

// As DropColumnFamilyDuringBlobSyncBeforeWalSync, but "other" is dropped and
// its handle destroyed while its blob file is fsynced without the manager
// mutex. The manager and the writer must stay alive until the fsync ends.
TEST_F(DBBlobDirectWriteUnlockedSyncTest,
       DropColumnFamilyDuringUnlockedBlobFsync) {
  Options options = GetUnlockedSyncOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "large", std::string(1024, 'v')));
  ASSERT_OK(Put(0, "small", "s"));

  std::atomic<bool> dropped{false};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobLogWriter::SyncWithoutFlush", [&](void* /*arg*/) {
        if (dropped.exchange(true)) {
          return;
        }
        EXPECT_OK(db_->DropColumnFamily(handles_[1]));
        EXPECT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(Flush(0));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  handles_.resize(1);
  ASSERT_TRUE(dropped);
  ASSERT_EQ(Get("small"), "s");
}

// A blob file whose sync is thread safe is synced without the manager mutex
// (BlobLogWriter::SyncWithoutFlush()). A file whose sync is not thread safe is
// synced under it (BlobLogWriter::Sync()).
TEST_F(DBBlobDirectWriteUnlockedSyncTest, BlobSyncPathDependsOnThreadSafety) {
  for (bool thread_safe : {true, false}) {
    SCOPED_TRACE("thread_safe=" + std::to_string(thread_safe));
    std::unique_ptr<Env> env =
        NewCompositeEnv(std::make_shared<SyncThreadSafetyFileSystem>(
            env_->GetFileSystem(), thread_safe));
    Options options = GetDirectWriteOptions();
    options.env = env.get();
    DestroyAndReopen(options);
    Defer forget_env([&]() {
      Close();
      last_options_ = GetDirectWriteOptions();
    });
    const std::string value(1024, 'v');
    ASSERT_OK(Put("key", value));

    std::atomic<int> locked_syncs{0};
    std::atomic<int> unlocked_syncs{0};
    SyncPoint::GetInstance()->SetCallBack(
        "BlobLogWriter::Sync", [&](void* /*arg*/) { ++locked_syncs; });
    SyncPoint::GetInstance()->SetCallBack(
        "BlobLogWriter::SyncWithoutFlush",
        [&](void* /*arg*/) { ++unlocked_syncs; });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_OK(db_->SyncWAL());
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(locked_syncs.load(), thread_safe ? 0 : 1);
    ASSERT_EQ(unlocked_syncs.load(), thread_safe ? 1 : 0);
    Reopen(options);
    ASSERT_EQ(Get("key"), value);
  }
}

// Runs the DB on FaultInjectionTestFS. SimulatePowerLoss() closes the DB,
// drops all data that was not synced, and deletes files whose directory entry
// was not synced. A value that survives was durable before the power loss.
class DBBlobDirectWritePowerLossTest : public DBBlobDirectWriteTest {
 public:
  ~DBBlobDirectWritePowerLossTest() override { Close(); }

 protected:
  DBBlobDirectWritePowerLossTest()
      : fault_fs_(
            std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem())),
        fault_env_(NewCompositeEnv(fault_fs_)) {
    fault_fs_->SetInjectUnsyncedDataLoss(true);
  }

  Options GetPowerLossOptions() {
    Options options = GetDirectWriteOptions();
    options.env = fault_env_.get();
    return options;
  }

  // DBTestBase sets wal_recovery_mode to kTolerateCorruptedTailRecords. These
  // tests use kPointInTimeRecovery, the RocksDB default and the mode the crash
  // test uses, so that a WAL record whose blob value is lost ends replay
  // instead of failing the open.
  Options GetWalRecoveryOptions() {
    Options options = GetPowerLossOptions();
    options.wal_recovery_mode = WALRecoveryMode::kPointInTimeRecovery;
    return options;
  }

  void SimulatePowerLoss() {
    fault_fs_->SetFilesystemActive(false);
    Close();
    fault_fs_->SetFilesystemActive(true);
    ASSERT_OK(fault_fs_->DropUnsyncedFileData());
    ASSERT_OK(
        fault_fs_->DeleteFilesCreatedAfterLastDirSync(IOOptions(), nullptr));
  }

  void AssertDefaultColumnFamilyScanOk() {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    }
    ASSERT_OK(iter->status());
  }

  std::shared_ptr<FaultInjectionTestFS> fault_fs_;
  std::unique_ptr<Env> fault_env_;
};

// SyncWAL() does not keep writers out. In this test a write ("overlap") runs
// between the blob sync and the WAL fsync of SyncWAL(): its blob value is
// appended after the blob sync, and its WAL record is appended before the WAL
// fsync. The sync does not cover the blob value of "overlap". After a power
// loss, the WAL record survives but its blob value is lost, so recovery
// treats the record as corrupted:
// - kPointInTimeRecovery (also with track_and_verify_wals_in_manifest, whose
//   recorded synced size ends before the record) and
//   kTolerateCorruptedTailRecords stop replay there. The open succeeds, the
//   write made before SyncWAL() started survives, and "overlap" is lost.
// - kAbsoluteConsistency fails the open.
enum class OverlapRecoveryMode {
  kPointInTime,
  kPointInTimeTrackWals,
  kTolerateCorruptedTailRecords,
  kAbsoluteConsistency,
};

class DBBlobDirectWriteSyncWALOverlapTest
    : public DBBlobDirectWritePowerLossTest,
      public testing::WithParamInterface<OverlapRecoveryMode> {};

TEST_P(DBBlobDirectWriteSyncWALOverlapTest, WriteDuringSyncWALIsNotCovered) {
  const OverlapRecoveryMode mode = GetParam();
  Options options = GetWalRecoveryOptions();
  options.track_and_verify_wals_in_manifest =
      mode == OverlapRecoveryMode::kPointInTimeTrackWals;
  DestroyAndReopen(options);
  const std::string value(200, 'v');
  ASSERT_OK(Put("before", value));

  bool overlap_written = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:BeforeSyncWAL", [&](void* /*arg*/) {
        if (overlap_written) {
          return;
        }
        overlap_written = true;
        // The write does not wait for SyncWAL(), so join it here, before the
        // WAL fsync.
        port::Thread writer([&]() { EXPECT_OK(Put("overlap", value)); });
        writer.join();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Status sync_status;
  RunOrAbortOnHang([&]() { sync_status = db_->SyncWAL(); });
  ASSERT_OK(sync_status);
  ASSERT_TRUE(overlap_written);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  SimulatePowerLoss();
  Options reopen_options = options;
  if (mode == OverlapRecoveryMode::kAbsoluteConsistency) {
    reopen_options.wal_recovery_mode = WALRecoveryMode::kAbsoluteConsistency;
    Status s = TryReopen(reopen_options);
    ASSERT_TRUE(s.IsCorruption()) << s.ToString();
    return;
  }
  if (mode == OverlapRecoveryMode::kTolerateCorruptedTailRecords) {
    reopen_options.wal_recovery_mode =
        WALRecoveryMode::kTolerateCorruptedTailRecords;
  }
  Reopen(reopen_options);
  ASSERT_EQ(Get("before"), value);
  ASSERT_EQ(Get("overlap"), "NOT_FOUND");
  AssertDefaultColumnFamilyScanOk();
}

INSTANTIATE_TEST_CASE_P(
    DBBlobDirectWriteSyncWALOverlapTest, DBBlobDirectWriteSyncWALOverlapTest,
    ::testing::Values(OverlapRecoveryMode::kPointInTime,
                      OverlapRecoveryMode::kPointInTimeTrackWals,
                      OverlapRecoveryMode::kTolerateCorruptedTailRecords,
                      OverlapRecoveryMode::kAbsoluteConsistency));

// A WAL sync skips a blob file manager that has nothing to sync. A write that
// appends to a blob file which an earlier WAL sync already synced must make the
// next WAL sync sync that file again. Otherwise SyncWAL() returns OK, and a
// power loss loses the value.
TEST_F(DBBlobDirectWritePowerLossTest, AppendToSyncedBlobFileIsSynced) {
  Options options = GetPowerLossOptions();
  DestroyAndReopen(options);
  const std::string value(200, 'v');
  ASSERT_OK(Put("first", value));
  ASSERT_OK(db_->SyncWAL());
  ASSERT_OK(Put("second", value));
  ASSERT_EQ(CountBlobFiles(), 1U);
  ASSERT_OK(db_->SyncWAL());

  SimulatePowerLoss();
  Reopen(options);
  ASSERT_EQ(Get("first"), value);
  ASSERT_EQ(Get("second"), value);
}

// A write ("second") appends to the blob file while the blob sync of SyncWAL()
// fsyncs that file without the manager mutex. The sync must leave the file
// marked as not synced, so the next SyncWAL() syncs it again, and "second"
// survives a power loss after that.
TEST_F(DBBlobDirectWritePowerLossTest, AppendDuringBlobFsyncIsSyncedLater) {
  Options options = GetPowerLossOptions();
  DestroyAndReopen(options);
  const std::string value(200, 'v');
  ASSERT_OK(Put("first", value));

  bool written = false;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFilePartitionManager::SyncAllOpenFiles:Unlocked",
      [&](void* /*arg*/) {
        if (written) {
          return;
        }
        written = true;
        port::Thread writer([&]() { EXPECT_OK(Put("second", value)); });
        writer.join();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(db_->SyncWAL());
  ASSERT_TRUE(written);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  std::atomic<int> blob_syncs{0};
  SetBlobFileSyncCallBack([&](void* /*arg*/) { ++blob_syncs; });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->SyncWAL());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(blob_syncs.load(), 1);

  SimulatePowerLoss();
  Reopen(options);
  ASSERT_EQ(Get("first"), value);
  ASSERT_EQ(Get("second"), value);
}

enum class WalSyncTrigger {
  kSyncWAL,
  kFlushWALWithSync,
  kSyncWriteWithoutBlob,
  kSyncWriteToOtherColumnFamily,
  kFlushOtherColumnFamily,
};

class DBBlobDirectWriteWalSyncTest
    : public DBBlobDirectWritePowerLossTest,
      public testing::WithParamInterface<WalSyncTrigger> {};

TEST_P(DBBlobDirectWriteWalSyncTest, PersistsEarlierDirectWrite) {
  const WalSyncTrigger trigger = GetParam();
  Options options = GetPowerLossOptions();
  options.manual_wal_flush = trigger == WalSyncTrigger::kFlushWALWithSync;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);

  const std::string value(200, 'v');
  ASSERT_OK(Put(0, "key", value));
  WriteOptions sync_write;
  sync_write.sync = true;
  switch (trigger) {
    case WalSyncTrigger::kSyncWAL:
      ASSERT_OK(db_->SyncWAL());
      break;
    case WalSyncTrigger::kFlushWALWithSync:
      ASSERT_OK(db_->FlushWAL(/*sync=*/true));
      break;
    case WalSyncTrigger::kSyncWriteWithoutBlob:
      ASSERT_OK(db_->Put(sync_write, handles_[0], "small", "s"));
      break;
    case WalSyncTrigger::kSyncWriteToOtherColumnFamily:
      ASSERT_OK(db_->Put(sync_write, handles_[1], "other", value));
      break;
    case WalSyncTrigger::kFlushOtherColumnFamily:
      ASSERT_OK(Put(1, "other", value));
      ASSERT_OK(Flush(1));
      break;
  }
  SimulatePowerLoss();

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ(Get(0, "key"), value);
  AssertDefaultColumnFamilyScanOk();
}

INSTANTIATE_TEST_CASE_P(
    DBBlobDirectWriteWalSyncTest, DBBlobDirectWriteWalSyncTest,
    ::testing::Values(WalSyncTrigger::kSyncWAL,
                      WalSyncTrigger::kFlushWALWithSync,
                      WalSyncTrigger::kSyncWriteWithoutBlob,
                      WalSyncTrigger::kSyncWriteToOtherColumnFamily,
                      WalSyncTrigger::kFlushOtherColumnFamily));

// A sync write whose blob sync fails must write no WAL record. Otherwise,
// with paranoid_checks=false, the next write reuses the sequence numbers of
// the failed write in the same WAL, a later WAL sync makes both records
// durable, and the next open fails on the sequence numbers going back. Here a
// blob directory fsync fails once for a sync batch with two large values, and
// the next sync write succeeds.
TEST_F(DBBlobDirectWritePowerLossTest, FailedBlobSyncWritesNoWalRecord) {
  auto fail_fs = std::make_shared<FailDirFsyncFileSystem>(fault_fs_);
  std::unique_ptr<Env> fail_env = NewCompositeEnv(fail_fs);
  Options options = GetPowerLossOptions();
  options.env = fail_env.get();
  options.paranoid_checks = false;
  DestroyAndReopen(options);
  // Close the DB and forget `fail_env` before it is destroyed, also when an
  // assertion fails, because the test cleanup uses the last options.
  Defer forget_fail_env([&]() {
    Close();
    last_options_ = GetPowerLossOptions();
  });

  WriteOptions sync_write;
  sync_write.sync = true;
  // The batch creates the first blob file, so the blob sync also fsyncs the
  // blob directory, and that fsync fails.
  WriteBatch failed_batch;
  ASSERT_OK(failed_batch.Put("large1", std::string(1024, 'a')));
  ASSERT_OK(failed_batch.Put("large2", std::string(1024, 'b')));
  fail_fs->fail_next_dir_fsync_ = true;
  ASSERT_NOK(db_->Write(sync_write, &failed_batch));
  ASSERT_EQ(1, fail_fs->failed_dir_fsyncs_.load());
  ASSERT_OK(db_->Put(sync_write, "small", "s"));

  SimulatePowerLoss();
  options.env = fault_env_.get();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ(Get("small"), "s");
  ASSERT_EQ(Get("large1"), "NOT_FOUND");
  ASSERT_EQ(Get("large2"), "NOT_FOUND");
}

TEST_F(DBBlobDirectWritePowerLossTest,
       SyncWritePersistsBlobFileRotatedAtMemtableSwitch) {
  Options options = GetPowerLossOptions();
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);

  test::SleepingBackgroundTask blocked_flush;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocked_flush,
                 Env::Priority::HIGH);
  blocked_flush.WaitUntilSleeping();
  const std::string rotated_value(200, 'r');
  const std::string synced_value(200, 's');
  ASSERT_OK(Put("rotated", rotated_value));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "synced", synced_value));

  // The rotated file of the switched memtable is a deferred file. The blocked
  // flush did not seal it, so only the sync write can have synced it.
  // Deactivate the file system before the flush runs, so the flush cannot
  // seal and sync the file either.
  fault_fs_->SetFilesystemActive(false);
  blocked_flush.WakeUp();
  blocked_flush.WaitUntilDone();
  SimulatePowerLoss();

  Reopen(options);
  ASSERT_EQ(Get("rotated"), rotated_value);
  ASSERT_EQ(Get("synced"), synced_value);
  AssertDefaultColumnFamilyScanOk();
}

TEST_F(DBBlobDirectWritePowerLossTest,
       SyncWritePersistsNewBlobFileWithSeparateWalDir) {
  Options options = GetPowerLossOptions();
  options.wal_dir = alternative_wal_dir_;
  DestroyAndReopen(options);

  const std::string value(200, 'v');
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "key", value));
  SimulatePowerLoss();

  Reopen(options);
  ASSERT_EQ(Get("key"), value);
  AssertDefaultColumnFamilyScanOk();
}

// Tests for WAL replay of values in blob files that are not in the MANIFEST
// yet ("unregistered blob files"). Each test writes with the WAL on, crashes
// before the memtable is flushed, and checks what the next open recovers.
class DBBlobDirectWriteWalRecoveryTest : public DBBlobDirectWritePowerLossTest {
 protected:
  DBBlobDirectWriteWalRecoveryTest() {
    // Write through to the real files, so that a simulated process crash
    // keeps the unsynced data, and the tests can change the files directly.
    // In this mode, SimulatePowerLoss() cannot drop unsynced data. Tests that
    // need a real power loss use DBBlobDirectWriteWalRecoveryPowerLossTest.
    fault_fs_->SetInjectUnsyncedDataLoss(false);
  }

  // Stops the DB like a killed process: unsynced data stays in the files.
  void SimulateProcessCrash() {
    fault_fs_->SetFilesystemActive(false);
    Close();
    fault_fs_->SetFilesystemActive(true);
  }

  std::set<uint64_t> BlobFilesOnDisk() {
    std::vector<std::string> files;
    EXPECT_OK(env_->GetChildren(dbname_, &files));
    std::set<uint64_t> result;
    for (const auto& file : files) {
      uint64_t number = 0;
      FileType type = kWalFile;
      if (ParseFileName(file, &number, &type) && type == kBlobFile) {
        result.insert(number);
      }
    }
    return result;
  }

  // Blob files on disk that no column family's current Version has.
  std::set<uint64_t> UnregisteredBlobFiles() {
    std::set<uint64_t> result = BlobFilesOnDisk();
    for (auto* cfd : *dbfull()->GetVersionSet()->GetColumnFamilySet()) {
      for (const auto& meta : cfd->current()->storage_info()->GetBlobFiles()) {
        result.erase(meta->GetBlobFileNumber());
      }
    }
    return result;
  }

  // Simulates a power loss that kept only the header of blob file
  // `file_number`, which was not synced. Every value in the file then ends
  // past the end of the file, so recovery finds an unwritten tail.
  void LoseBlobFileData(uint64_t file_number) {
    const std::string path = BlobFileName(dbname_, file_number);
    ASSERT_OK(test::TruncateFile(env_, path, BlobLogHeader::kSize));
    ForgetSyncState(path);
  }

  // Call after a test changes file `path` directly. fault_fs_ remembers how
  // far the old file was synced, and with that state a read past the new end
  // of the file fails with "raced with sync" instead of returning a short
  // read.
  void ForgetSyncState(const std::string& path) {
    fault_fs_->UntrackFile(path);
  }

  static std::string LargeValue(int i) {
    return std::string(200, static_cast<char>('a' + i % 26)) +
           std::to_string(i);
  }
  static std::string Key(int i) { return "key" + std::to_string(i); }
};

class DBBlobDirectWriteWalRecoveryAvoidFlushTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<bool> {};

// Values in unregistered blob files come back after a crash. With a flush
// during recovery, the values move to new blob files and the old files are
// deleted. Without it, the old files stay until the WAL that refers to them
// is obsolete, so a second crash recovers the same values again.
TEST_P(DBBlobDirectWriteWalRecoveryAvoidFlushTest, RecoversValuesFromWal) {
  const bool avoid_flush_during_recovery = GetParam();
  Options options = GetWalRecoveryOptions();
  options.avoid_flush_during_recovery = avoid_flush_during_recovery;
  options.blob_direct_write_partitions = 2;
  DestroyAndReopen(options);

  // Keys 0..9 end up in MANIFEST blob files, keys 10..29 in unregistered ones.
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Put(Key(i), LargeValue(i)));
  }
  ASSERT_OK(Flush());
  for (int i = 10; i < 30; ++i) {
    ASSERT_OK(Put(Key(i), LargeValue(i)));
  }
  ASSERT_OK(Put("small", "s"));
  ASSERT_OK(Delete(Key(3)));
  ASSERT_OK(Put(Key(11), LargeValue(111)));

  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_FALSE(unregistered.empty());
  SimulateProcessCrash();

  auto verify = [&]() {
    for (int i = 0; i < 30; ++i) {
      if (i == 3) {
        ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
      } else {
        ASSERT_EQ(Get(Key(i)), LargeValue(i == 11 ? 111 : i)) << i;
      }
    }
    ASSERT_EQ(Get("small"), "s");
    AssertDefaultColumnFamilyScanOk();
  };

  Reopen(options);
  verify();
  dbfull()->TEST_DeleteObsoleteFiles();
  std::set<uint64_t> on_disk = BlobFilesOnDisk();
  for (uint64_t file_number : unregistered) {
    ASSERT_EQ(on_disk.count(file_number) > 0, avoid_flush_during_recovery)
        << file_number;
  }

  if (avoid_flush_during_recovery) {
    // The WAL is still live, so a second crash replays it again.
    SimulateProcessCrash();
    Reopen(options);
    verify();
    ASSERT_OK(Flush());
    dbfull()->TEST_DeleteObsoleteFiles();
    on_disk = BlobFilesOnDisk();
    for (uint64_t file_number : unregistered) {
      ASSERT_EQ(on_disk.count(file_number), 0U) << file_number;
    }
  }

  Reopen(options);
  verify();
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteWalRecoveryAvoidFlushTest,
                        DBBlobDirectWriteWalRecoveryAvoidFlushTest,
                        ::testing::Bool());

class DBBlobDirectWriteWalRecoveryModeTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<WALRecoveryMode> {};

// A WAL record whose blob record is torn is handled like a corrupted WAL
// record.
TEST_P(DBBlobDirectWriteWalRecoveryModeTest, TornBlobRecord) {
  const WALRecoveryMode mode = GetParam();
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = mode;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "b"));
  ASSERT_OK(Put("first", LargeValue(1)));
  ASSERT_OK(Put("second", LargeValue(2)));
  ASSERT_OK(Put("after", "a"));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();

  // Cut the last byte of the blob record of "second".
  const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(blob_file, &file_size));
  ASSERT_OK(test::TruncateFile(env_, blob_file, file_size - 1));

  Status s = TryReopen(options);
  switch (mode) {
    case WALRecoveryMode::kAbsoluteConsistency:
      ASSERT_TRUE(s.IsCorruption()) << s.ToString();
      return;
    case WALRecoveryMode::kTolerateCorruptedTailRecords:
    case WALRecoveryMode::kPointInTimeRecovery:
      ASSERT_OK(s);
      // Replay stops before "second", so the later "after" is gone too.
      ASSERT_EQ(Get("after"), "NOT_FOUND");
      break;
    case WALRecoveryMode::kSkipAnyCorruptedRecords:
      ASSERT_OK(s);
      // Only the bad record is skipped, so the later "after" is there.
      ASSERT_EQ(Get("after"), "a");
      break;
  }
  ASSERT_EQ(Get("before"), "b");
  ASSERT_EQ(Get("first"), LargeValue(1));
  ASSERT_EQ(Get("second"), "NOT_FOUND");
  AssertDefaultColumnFamilyScanOk();
  Reopen(options);
  ASSERT_EQ(Get("first"), LargeValue(1));
  ASSERT_EQ(Get("second"), "NOT_FOUND");
}

// With paranoid_checks=false, a WAL record whose blob record is torn is
// skipped in every recovery mode, and the later records are kept.
TEST_P(DBBlobDirectWriteWalRecoveryModeTest,
       TornBlobRecordWithoutParanoidChecks) {
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = GetParam();
  options.paranoid_checks = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "b"));
  ASSERT_OK(Put("first", LargeValue(1)));
  ASSERT_OK(Put("second", LargeValue(2)));
  ASSERT_OK(Put("after", "a"));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();

  // Cut the last byte of the blob record of "second".
  const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(blob_file, &file_size));
  ASSERT_OK(test::TruncateFile(env_, blob_file, file_size - 1));

  Reopen(options);
  ASSERT_EQ(Get("before"), "b");
  ASSERT_EQ(Get("first"), LargeValue(1));
  ASSERT_EQ(Get("second"), "NOT_FOUND");
  ASSERT_EQ(Get("after"), "a");
  AssertDefaultColumnFamilyScanOk();
}

// With track_and_verify_wals_in_manifest, the MANIFEST records the synced size
// of a WAL that was closed when it was synced. kTolerateCorruptedTailRecords
// then fails the open for a missing blob file of a record below that size:
// the record was synced, so the loss is not an unwritten tail. Without the
// option, the same loss stops replay quietly. The test pauses background work
// so that the flush that the WAL switch schedules does not add the blob file
// to the MANIFEST.
TEST_F(DBBlobDirectWriteWalRecoveryTest, MissingBlobFileOfSyncedWalRecord) {
  for (bool track_wals : {false, true}) {
    SCOPED_TRACE("track_wals=" + std::to_string(track_wals));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
    options.track_and_verify_wals_in_manifest = track_wals;
    DestroyAndReopen(options);
    ASSERT_OK(Put("before", "b"));
    ASSERT_OK(Put("first", LargeValue(1)));
    const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
    ASSERT_EQ(unregistered.size(), 1U);
    ASSERT_OK(db_->PauseBackgroundWork());
    ASSERT_OK(dbfull()->TEST_SwitchWAL());
    ASSERT_OK(db_->SyncWAL());
    {
      InstrumentedMutexLock l(dbfull()->mutex());
      ASSERT_EQ(dbfull()->GetVersionSet()->GetWalSet().GetWals().empty(),
                !track_wals);
    }
    // Crash: stop the file system first, then let the held flush run. It
    // cannot write the MANIFEST, so the blob file stays unregistered.
    fault_fs_->SetFilesystemActive(false);
    ASSERT_OK(db_->ContinueBackgroundWork());
    Close();
    fault_fs_->SetFilesystemActive(true);
    ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *unregistered.begin())));

    Status s = TryReopen(options);
    if (track_wals) {
      ASSERT_TRUE(s.IsCorruption()) << s.ToString();
      continue;
    }
    ASSERT_OK(s);
    ASSERT_EQ(Get("before"), "b");
    ASSERT_EQ(Get("first"), "NOT_FOUND");
  }
}

// A WAL record whose blob file is gone is handled like a corrupted WAL record.
// Only the WAL refers to the file, so kTolerateCorruptedTailRecords treats it
// as an unwritten tail and stops replay there, as kPointInTimeRecovery does.
TEST_P(DBBlobDirectWriteWalRecoveryModeTest, MissingBlobFile) {
  const WALRecoveryMode mode = GetParam();
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = mode;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "b"));
  ASSERT_OK(Put("first", LargeValue(1)));
  ASSERT_OK(Put("after", "a"));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *unregistered.begin())));

  Status s = TryReopen(options);
  switch (mode) {
    case WALRecoveryMode::kAbsoluteConsistency:
      ASSERT_TRUE(s.IsCorruption()) << s.ToString();
      ASSERT_NE(s.ToString().find("neither in the MANIFEST nor on disk"),
                std::string::npos)
          << s.ToString();
      return;
    case WALRecoveryMode::kTolerateCorruptedTailRecords:
    case WALRecoveryMode::kPointInTimeRecovery:
      ASSERT_OK(s);
      ASSERT_EQ(Get("after"), "NOT_FOUND");
      break;
    case WALRecoveryMode::kSkipAnyCorruptedRecords:
      ASSERT_OK(s);
      // Only the bad record is skipped, so the later "after" is there.
      ASSERT_EQ(Get("after"), "a");
      break;
  }
  ASSERT_EQ(Get("before"), "b");
  ASSERT_EQ(Get("first"), "NOT_FOUND");
  AssertDefaultColumnFamilyScanOk();
}

// Replay stops at a WAL record whose blob value is an unwritten tail, also
// with kTolerateCorruptedTailRecords. The column family "other" was flushed
// after that record, so its SST files hold data from after the point where
// replay stopped, and the open fails with "Column family inconsistency", as
// for other corrupted WAL records.
TEST_P(DBBlobDirectWriteWalRecoveryModeTest,
       UnwrittenBlobTailWithNewerDataInOtherColumnFamily) {
  const WALRecoveryMode mode = GetParam();
  if (mode != WALRecoveryMode::kPointInTimeRecovery &&
      mode != WALRecoveryMode::kTolerateCorruptedTailRecords) {
    ROCKSDB_GTEST_BYPASS("only the modes that stop replay");
    return;
  }
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = mode;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);

  ASSERT_OK(Put(0, "first", LargeValue(1)));
  ASSERT_OK(Put(1, "later", "l"));
  ASSERT_OK(Flush(1));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();
  LoseBlobFileData(*unregistered.begin());

  Status s =
      TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_NE(s.ToString().find("Column family inconsistency"), std::string::npos)
      << s.ToString();
}

// Without allow_2pc, a recovery that drops a record also flushes every
// column family (the forced flush) and writes their new log numbers and
// flushed files, also with avoid_flush_during_recovery, which otherwise writes
// no flush edits. With reuse_manifest_on_open, these edits are appended to the
// MANIFEST one record each. A crash in the middle of that append must not keep
// only some of them: a column family whose new log number reached the
// MANIFEST without its flushed file would lose data, and one whose log number
// did not would replay the records after the dropped record. The test stops
// the file system right before the last record of the recovery edits. The
// next open must make the same decision as an open without the crash:
// "before" is kept, and "after", written after the dropped record, stays
// dropped. (Base recovery without a dropped record writes its flush edits the
// same way and has the same partial-append problem; that is not covered here.)
TEST_F(DBBlobDirectWriteWalRecoveryTest, CrashDuringAppendedForcedFlushEdit) {
  Options options = GetWalRecoveryOptions();
  options.reuse_manifest_on_open = true;
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "before", "b"));
  ASSERT_OK(Put(0, "large", LargeValue(1)));
  ASSERT_OK(Put(1, "after", "a"));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();
  LoseBlobFileData(*unregistered.begin());

  std::atomic<bool> crashed{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open:BeforeLogAndApplyForRecovery", [&](void* /*arg*/) {
        SyncPoint::GetInstance()->SetCallBack(
            "VersionSet::ProcessManifestWrites:BeforeWriteLastVersionEdit:0",
            [&](void* /*arg*/) {
              if (!crashed.exchange(true)) {
                fault_fs_->SetFilesystemActive(false);
              }
            });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NOK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                         options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(crashed);
  Close();
  fault_fs_->SetFilesystemActive(true);

  for (int open = 0; open < 2; ++open) {
    SCOPED_TRACE("open=" + std::to_string(open));
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
    ASSERT_EQ(Get(1, "before"), "b");
    ASSERT_EQ(Get(0, "large"), "NOT_FOUND");
    ASSERT_EQ(Get(1, "after"), "NOT_FOUND");
    SimulateProcessCrash();
  }
}

// Recovery drops a WAL record because its blob value is lost. The next open
// keeps the WALs (avoid_flush_during_recovery, and "other" has replayed data),
// so the dropped record stays in a live WAL. The open must not reuse the
// sequence numbers of the dropped record, and a later open must not apply
// part of it or stop at it again: the second session's synced writes survive
// a third open, and the dropped batch does not come back.
TEST_F(DBBlobDirectWriteWalRecoveryTest, DroppedRecordInLiveWalIsNotReplayed) {
  struct Mode {
    WALRecoveryMode mode;
    bool paranoid_checks;
  };
  for (const Mode& m :
       {Mode{WALRecoveryMode::kPointInTimeRecovery, true},
        Mode{WALRecoveryMode::kTolerateCorruptedTailRecords, true},
        Mode{WALRecoveryMode::kSkipAnyCorruptedRecords, true},
        Mode{WALRecoveryMode::kPointInTimeRecovery, false}}) {
    SCOPED_TRACE("mode=" + std::to_string(static_cast<int>(m.mode)) +
                 " paranoid_checks=" + std::to_string(m.paranoid_checks));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = m.mode;
    options.paranoid_checks = m.paranoid_checks;
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"other"}, options);
    ASSERT_OK(Put(1, "small", "s"));
    WriteBatch batch;
    ASSERT_OK(batch.Put(handles_[0], "large", LargeValue(1)));
    ASSERT_OK(batch.Put(handles_[1], "batch_small", "b"));
    ASSERT_OK(db_->Write(WriteOptions(), &batch));
    const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
    ASSERT_EQ(unregistered.size(), 1U);
    SimulateProcessCrash();
    LoseBlobFileData(*unregistered.begin());

    // Second session: the record of the batch is dropped.
    Options second = options;
    second.avoid_flush_during_recovery = true;
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, second);
    ASSERT_EQ(Get(1, "small"), "s");
    ASSERT_EQ(Get(0, "large"), "NOT_FOUND");
    ASSERT_EQ(Get(1, "batch_small"), "NOT_FOUND");
    WriteOptions sync_write;
    sync_write.sync = true;
    ASSERT_OK(db_->Put(sync_write, handles_[1], "second1", "1"));
    ASSERT_OK(db_->Put(sync_write, handles_[0], "second2", "2"));
    SimulateProcessCrash();

    // Third session.
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
    ASSERT_EQ(Get(1, "small"), "s");
    ASSERT_EQ(Get(1, "second1"), "1");
    ASSERT_EQ(Get(0, "second2"), "2");
    ASSERT_EQ(Get(0, "large"), "NOT_FOUND");
    ASSERT_EQ(Get(1, "batch_small"), "NOT_FOUND");
    Close();
  }
}

// Recovery with a prepared transaction (TransactionDB, WriteCommitted) in the
// WAL of a record whose blob value is lost. Session 1 prepares "xid1", writes
// "large" (a blob value) and "after_large" to the same WAL, and crashes; the
// blob file then loses its data (LoseBlobFileData()). Session 2 drops the
// record of "large" and every later record. The forced flush cannot make that
// WAL obsolete, because the prepared transaction keeps it, so the open records
// a WAL replay cutoff (see WalReplayCutoff) in the MANIFEST. Later opens
// replay that WAL only up to the dropped record.
class DBBlobDirectWriteWalReplayCutoffTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<WALRecoveryMode> {
 protected:
  Options GetCutoffOptions() {
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = GetParam();
    return options;
  }

  Status OpenTxnDB(const Options& options) {
    TransactionDB* raw_txn_db = nullptr;
    Status s = TransactionDB::Open(options, TransactionDBOptions(), dbname_,
                                   &raw_txn_db);
    txn_db_.reset(raw_txn_db);
    return s;
  }

  // Stops the TransactionDB like a killed process. A prepared transaction
  // stays prepared in the WAL.
  void CrashTxnDB() {
    fault_fs_->SetFilesystemActive(false);
    txn_.reset();
    txn_db_.reset();
    fault_fs_->SetFilesystemActive(true);
  }

  DBImpl* TxnDBImpl() {
    return static_cast_with_check<DBImpl>(txn_db_->GetRootDB());
  }

  std::vector<WalReplayCutoff> LiveCutoffs() {
    InstrumentedMutexLock l(TxnDBImpl()->mutex());
    return TxnDBImpl()->GetVersionSet()->GetLiveWalReplayCutoffs();
  }

  std::string TxnGet(const std::string& key) {
    std::string value;
    Status s = txn_db_->Get(ReadOptions(), key, &value);
    return s.IsNotFound() ? "NOT_FOUND" : (s.ok() ? value : s.ToString());
  }

  // Session 1: see the class comment.
  void RunFirstSession(const Options& options) {
    Close();
    ASSERT_OK(DestroyDB(dbname_, options));
    ASSERT_OK(OpenTxnDB(options));
    txn_.reset(txn_db_->BeginTransaction(WriteOptions()));
    ASSERT_OK(txn_->SetName("xid1"));
    ASSERT_OK(txn_->Put("prepared", "p"));
    ASSERT_OK(txn_->Prepare());
    ASSERT_OK(txn_db_->Put(WriteOptions(), "large", LargeValue(1)));
    ASSERT_OK(txn_db_->Put(WriteOptions(), "after_large", "a"));
    const std::set<uint64_t> blob_files = BlobFilesOnDisk();
    ASSERT_EQ(blob_files.size(), 1U);
    CrashTxnDB();
    LoseBlobFileData(*blob_files.begin());
  }

  // Checks the state after an open that honors the cutoff.
  void CheckRecoveredState() {
    std::vector<Transaction*> prepared;
    txn_db_->GetAllPreparedTransactions(&prepared);
    ASSERT_EQ(prepared.size(), 1U);
    txn_.reset(prepared[0]);
    ASSERT_EQ(txn_->GetName(), "xid1");
    ASSERT_EQ(TxnGet("prepared"), "NOT_FOUND");
    ASSERT_EQ(TxnGet("large"), "NOT_FOUND");
    ASSERT_EQ(TxnGet("after_large"), "NOT_FOUND");
  }

  std::unique_ptr<TransactionDB> txn_db_;
  std::unique_ptr<Transaction> txn_;
};

// The cutoff keeps the prepared transaction and drops the rest of the WAL.
// Writes of the second session survive a crash and a third open, repeated
// opens stop quietly at the cutoff (no "Column family inconsistency" after a
// flush), and the cutoff goes away once the transaction is committed and its
// WAL is obsolete.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, PreparedTransactionKeepsWal) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  ASSERT_NO_FATAL_FAILURE(RunFirstSession(options));

  // Session 2: drops the record and records the cutoff.
  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  const std::vector<WalReplayCutoff> cutoffs = LiveCutoffs();
  ASSERT_EQ(cutoffs.size(), 1U);
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(txn_db_->Put(sync_write, "second1", "1"));
  ASSERT_OK(txn_db_->Put(sync_write, "second2", "2"));
  CrashTxnDB();

  // Sessions 3 and 4: the cutoff is honored again; a flush between them
  // moves the column family's log number past the WAL of the cutoff.
  for (int session = 3; session <= 4; ++session) {
    SCOPED_TRACE("session=" + std::to_string(session));
    ASSERT_OK(OpenTxnDB(options));
    ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
    ASSERT_EQ(TxnGet("second1"), "1");
    ASSERT_EQ(TxnGet("second2"), "2");
    ASSERT_EQ(LiveCutoffs(), cutoffs);
    if (session == 3) {
      ASSERT_OK(txn_db_->Flush(FlushOptions()));
    }
    CrashTxnDB();
  }

  // Commit the prepared transaction. Its WAL becomes obsolete at the next
  // flush, and the cutoff with it.
  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_OK(txn_->Commit());
  txn_.reset();
  ASSERT_EQ(TxnGet("prepared"), "p");
  ASSERT_OK(txn_db_->Flush(FlushOptions()));
  ASSERT_TRUE(LiveCutoffs().empty());
  txn_db_.reset();
  // A new MANIFEST does not write the cutoff of the obsolete WAL again.
  ASSERT_OK(OpenTxnDB(options));
  {
    InstrumentedMutexLock l(TxnDBImpl()->mutex());
    ASSERT_EQ(TxnDBImpl()->GetVersionSet()->TEST_NumWalReplayCutoffs(), 0U);
  }
  ASSERT_EQ(TxnGet("prepared"), "p");
  ASSERT_EQ(TxnGet("second1"), "1");
  ASSERT_EQ(TxnGet("large"), "NOT_FOUND");
  txn_db_.reset();
}

// allow_2pc without a prepared transaction in or before the dropped record's
// WAL: that WAL gets no cutoff, because no prepared transaction keeps it. The
// forced flush must make that WAL obsolete in the MANIFEST
// (min_log_number_to_keep), as it does without allow_2pc. Otherwise the WAL
// stays live, and an open after a crash before the next flush replays it
// again past the dropped record, which then counts as flushed, and fails with
// "Sequence number is being set backwards". The second case also prepares a
// transaction after the dropped record; replay stops before it, so it is not
// recovered, now or later.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, DroppedRecordWithoutPreparedTxn) {
  for (bool prepare_after : {false, true}) {
    SCOPED_TRACE("prepare_after=" + std::to_string(prepare_after));
    Options options = GetCutoffOptions();
    options.allow_2pc = true;
    Close();
    ASSERT_OK(DestroyDB(dbname_, options));
    ASSERT_OK(OpenTxnDB(options));
    ASSERT_OK(txn_db_->Put(WriteOptions(), "before", "b"));
    ASSERT_OK(txn_db_->Put(WriteOptions(), "large", LargeValue(1)));
    ASSERT_OK(txn_db_->Put(WriteOptions(), "after_large", "a"));
    if (prepare_after) {
      txn_.reset(txn_db_->BeginTransaction(WriteOptions()));
      ASSERT_OK(txn_->SetName("xid_after"));
      ASSERT_OK(txn_->Put("prepared_after", "p"));
      ASSERT_OK(txn_->Prepare());
    }
    const std::set<uint64_t> blob_files = BlobFilesOnDisk();
    ASSERT_EQ(blob_files.size(), 1U);
    CrashTxnDB();
    LoseBlobFileData(*blob_files.begin());

    // Session 2: drops "large" and every later record, with no cutoff.
    // Sessions 3 and 4: open after a crash, with no flush in between.
    for (int session = 2; session <= 4; ++session) {
      SCOPED_TRACE("session=" + std::to_string(session));
      ASSERT_OK(OpenTxnDB(options));
      ASSERT_EQ(TxnGet("before"), "b");
      ASSERT_EQ(TxnGet("large"), "NOT_FOUND");
      ASSERT_EQ(TxnGet("after_large"), "NOT_FOUND");
      ASSERT_TRUE(LiveCutoffs().empty());
      std::vector<Transaction*> prepared;
      txn_db_->GetAllPreparedTransactions(&prepared);
      ASSERT_TRUE(prepared.empty());
      if (session == 2) {
        WriteOptions sync_write;
        sync_write.sync = true;
        ASSERT_OK(txn_db_->Put(sync_write, "second", "s"));
      } else {
        ASSERT_EQ(TxnGet("second"), "s");
      }
      CrashTxnDB();
    }
  }
}

// With reuse_manifest_on_open, the open appends its recovery edits to the
// existing MANIFEST, one record per edit. A crash in the middle of that append
// must not keep the forced flush's log numbers without the WAL replay cutoff:
// the next open would then treat the dropped record and the records after it
// as flushed. The test stops the file system right before the last record of
// the recovery edits, so the records before it reach the MANIFEST and the last
// one does not. The next open must make the same decision as an open without
// the crash, and record the cutoff.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, CrashDuringAppendedRecoveryEdit) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  options.reuse_manifest_on_open = true;
  ASSERT_NO_FATAL_FAILURE(RunFirstSession(options));

  std::atomic<bool> crashed{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open:BeforeLogAndApplyForRecovery", [&](void* /*arg*/) {
        SyncPoint::GetInstance()->SetCallBack(
            "VersionSet::ProcessManifestWrites:BeforeWriteLastVersionEdit:0",
            [&](void* /*arg*/) {
              if (!crashed.exchange(true)) {
                fault_fs_->SetFilesystemActive(false);
              }
            });
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_NOK(OpenTxnDB(options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(crashed);
  txn_db_.reset();
  fault_fs_->SetFilesystemActive(true);

  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_EQ(LiveCutoffs().size(), 1U);
  CrashTxnDB();
  // A later open honors the cutoff too.
  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_EQ(LiveCutoffs().size(), 1U);
  txn_.reset();
  txn_db_.reset();
}

// The open stops right before it writes its recovery edit, like a crash at
// that point. The MANIFEST is unchanged, and the next open makes the same
// decision and records the same cutoff.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, CrashBeforeRecoveryEdit) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  ASSERT_NO_FATAL_FAILURE(RunFirstSession(options));

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::Open:BeforeLogAndApplyForRecovery", [&](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected crash");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_TRUE(OpenTxnDB(options).IsIOError());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_EQ(LiveCutoffs().size(), 1U);
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(txn_db_->Put(sync_write, "second1", "1"));
  CrashTxnDB();
  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_EQ(TxnGet("second1"), "1");
  CrashTxnDB();
}

// A read-only open honors the cutoff: it stops at the dropped record and
// replays the second session's writes.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, ReadOnlyOpenHonorsCutoff) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  ASSERT_NO_FATAL_FAILURE(RunFirstSession(options));
  ASSERT_OK(OpenTxnDB(options));
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(txn_db_->Put(sync_write, "second1", "1"));
  CrashTxnDB();

  std::unique_ptr<DB> read_only_db;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only_db));
  std::string value;
  ASSERT_OK(read_only_db->Get(ReadOptions(), "second1", &value));
  ASSERT_EQ(value, "1");
  ASSERT_TRUE(
      read_only_db->Get(ReadOptions(), "after_large", &value).IsNotFound());
  ASSERT_TRUE(read_only_db->Get(ReadOptions(), "large", &value).IsNotFound());
}

// A secondary instance of a primary with a cutoff. Session 1 also switches to
// a new WAL after "after_large" and writes "in_next_wal" there, so the cutoff
// covers that WAL (in (N, M]). While the primary of session 2 runs, the
// secondary sees the second session's write, but neither the records after
// the cutoff in WAL N nor the skipped WAL. The secondary does not read the
// cutoff, and needs none: it reads these WALs, because the prepared
// transaction keeps min_log_number_to_keep() low, but its insert skips every
// record of a WAL below a column family's log number, and the forced flush
// moved every column family's log number past M.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, SecondaryHonorsCutoff) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  options.max_open_files = -1;
  Close();
  ASSERT_OK(DestroyDB(dbname_, options));
  ASSERT_OK(OpenTxnDB(options));
  txn_.reset(txn_db_->BeginTransaction(WriteOptions()));
  ASSERT_OK(txn_->SetName("xid1"));
  ASSERT_OK(txn_->Put("prepared", "p"));
  ASSERT_OK(txn_->Prepare());
  ASSERT_OK(txn_db_->Put(WriteOptions(), "large", LargeValue(1)));
  ASSERT_OK(txn_db_->Put(WriteOptions(), "after_large", "a"));
  // TEST_SwitchWAL() schedules a flush. Keep it from running before the
  // crash, so the blob file stays out of the MANIFEST.
  ASSERT_OK(txn_db_->PauseBackgroundWork());
  ASSERT_OK(TxnDBImpl()->TEST_SwitchWAL());
  ASSERT_OK(txn_db_->Put(WriteOptions(), "in_next_wal", "n"));
  const std::set<uint64_t> blob_files = BlobFilesOnDisk();
  ASSERT_EQ(blob_files.size(), 1U);
  {
    InstrumentedMutexLock l(TxnDBImpl()->mutex());
    for (auto* cfd : *TxnDBImpl()->GetVersionSet()->GetColumnFamilySet()) {
      ASSERT_EQ(cfd->current()->storage_info()->GetBlobFileMetaData(
                    *blob_files.begin()),
                nullptr);
    }
  }
  // Crash: stop the file system first, then let the held flush run. It cannot
  // write the MANIFEST, so the blob file stays unregistered, and the close does
  // not wait for paused background work.
  fault_fs_->SetFilesystemActive(false);
  ASSERT_OK(txn_db_->ContinueBackgroundWork());
  txn_.reset();
  txn_db_.reset();
  fault_fs_->SetFilesystemActive(true);
  LoseBlobFileData(*blob_files.begin());

  ASSERT_OK(OpenTxnDB(options));
  ASSERT_NO_FATAL_FAILURE(CheckRecoveredState());
  ASSERT_EQ(TxnGet("in_next_wal"), "NOT_FOUND");
  const std::vector<WalReplayCutoff> cutoffs = LiveCutoffs();
  ASSERT_EQ(cutoffs.size(), 1U);
  ASSERT_GT(cutoffs[0].max_wal_number, cutoffs[0].wal_number);
  ASSERT_OK(txn_db_->Put(WriteOptions(), "second1", "1"));
  ASSERT_OK(txn_db_->FlushWAL(/*sync=*/false));

  const std::string secondary_path = dbname_ + "_secondary";
  ASSERT_OK(DestroyDir(env_, secondary_path));
  std::unique_ptr<DB> secondary;
  ASSERT_OK(DB::OpenAsSecondary(options, dbname_, secondary_path, &secondary));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  std::string value;
  ASSERT_OK(secondary->Get(ReadOptions(), "second1", &value));
  ASSERT_EQ(value, "1");
  ASSERT_TRUE(
      secondary->Get(ReadOptions(), "after_large", &value).IsNotFound());
  ASSERT_TRUE(
      secondary->Get(ReadOptions(), "in_next_wal", &value).IsNotFound());
  secondary.reset();
  ASSERT_OK(DestroyDir(env_, secondary_path));
  txn_.reset();
  txn_db_.reset();
}

// A checkpoint with allow_2pc copies the WALs from before its flush and the
// MANIFEST with the cutoff, so the copy keeps the prepared transaction and
// does not replay the dropped record.
TEST_P(DBBlobDirectWriteWalReplayCutoffTest, CheckpointCopiesCutoff) {
  Options options = GetCutoffOptions();
  options.allow_2pc = true;
  ASSERT_NO_FATAL_FAILURE(RunFirstSession(options));
  ASSERT_OK(OpenTxnDB(options));
  ASSERT_OK(txn_db_->Put(WriteOptions(), "second1", "1"));

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  ASSERT_OK(DestroyDB(checkpoint_dir, options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(txn_db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  txn_.reset();
  txn_db_.reset();

  TransactionDB* raw_copy = nullptr;
  ASSERT_OK(TransactionDB::Open(options, TransactionDBOptions(), checkpoint_dir,
                                &raw_copy));
  std::unique_ptr<TransactionDB> copy(raw_copy);
  std::vector<Transaction*> prepared;
  copy->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(prepared.size(), 1U);
  std::unique_ptr<Transaction> copy_txn(prepared[0]);
  ASSERT_EQ(copy_txn->GetName(), "xid1");
  std::string value;
  ASSERT_OK(copy->Get(ReadOptions(), "second1", &value));
  ASSERT_TRUE(copy->Get(ReadOptions(), "after_large", &value).IsNotFound());
  ASSERT_OK(copy_txn->Commit());
  ASSERT_OK(copy->Get(ReadOptions(), "prepared", &value));
  ASSERT_EQ(value, "p");
}

INSTANTIATE_TEST_CASE_P(
    DBBlobDirectWriteWalReplayCutoffTest, DBBlobDirectWriteWalReplayCutoffTest,
    ::testing::Values(WALRecoveryMode::kPointInTimeRecovery,
                      WALRecoveryMode::kTolerateCorruptedTailRecords));

// The modes that do not stop replay at the dropped record cannot keep the
// valid WAL prefix: the open fails with an error that says what to do.
TEST_F(DBBlobDirectWriteWalRecoveryTest, WalReplayCutoffNeedsStoppingMode) {
  struct Mode {
    WALRecoveryMode mode;
    bool paranoid_checks;
  };
  for (const Mode& m : {Mode{WALRecoveryMode::kSkipAnyCorruptedRecords, true},
                        Mode{WALRecoveryMode::kPointInTimeRecovery, false}}) {
    SCOPED_TRACE("mode=" + std::to_string(static_cast<int>(m.mode)) +
                 " paranoid_checks=" + std::to_string(m.paranoid_checks));
    Options options = GetWalRecoveryOptions();
    options.allow_2pc = true;
    Close();
    ASSERT_OK(DestroyDB(dbname_, options));
    TransactionDB* raw_txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, TransactionDBOptions(), dbname_,
                                  &raw_txn_db));
    std::unique_ptr<TransactionDB> txn_db(raw_txn_db);
    std::unique_ptr<Transaction> txn(txn_db->BeginTransaction(WriteOptions()));
    ASSERT_OK(txn->SetName("xid1"));
    ASSERT_OK(txn->Put("prepared", "p"));
    ASSERT_OK(txn->Prepare());
    ASSERT_OK(txn_db->Put(WriteOptions(), "large", LargeValue(1)));
    const std::set<uint64_t> blob_files = BlobFilesOnDisk();
    ASSERT_EQ(blob_files.size(), 1U);
    fault_fs_->SetFilesystemActive(false);
    txn.reset();
    txn_db.reset();
    fault_fs_->SetFilesystemActive(true);
    ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *blob_files.begin())));

    Options reopen = options;
    reopen.wal_recovery_mode = m.mode;
    reopen.paranoid_checks = m.paranoid_checks;
    Status s = TransactionDB::Open(reopen, TransactionDBOptions(), dbname_,
                                   &raw_txn_db);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_NE(s.ToString().find("prepared transaction keeps that WAL"),
              std::string::npos)
        << s.ToString();
  }
}

// The reopen turns blob direct write off and keeps blob files on. A read-write
// open then checks the WAL records too, so a WAL record whose blob file is
// gone is handled like a corrupted WAL record: kPointInTimeRecovery stops
// replay there, and the later "after" is not applied. Without the check, the
// BlobIndex of "first" would stay and every read of it would fail.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       MissingBlobFileWithBlobDirectWriteOff) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "b"));
  ASSERT_OK(Put("first", LargeValue(1)));
  ASSERT_OK(Put("after", "a"));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *unregistered.begin())));

  options.enable_blob_direct_write = false;
  ASSERT_TRUE(options.enable_blob_files);
  Reopen(options);
  ASSERT_EQ(Get("before"), "b");
  ASSERT_EQ(Get("first"), "NOT_FOUND");
  ASSERT_EQ(Get("after"), "NOT_FOUND");
  AssertDefaultColumnFamilyScanOk();
}

// The open creates the WAL record check (the blob recovery resolver) only for
// a DB that can have blob files: here with blob files on, and not for a DB
// that never used blob files.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       BlobRecoveryResolverOnlyWithBlobFiles) {
  for (bool blob_files : {false, true}) {
    SCOPED_TRACE("blob_files=" + std::to_string(blob_files));
    Options options = GetWalRecoveryOptions();
    options.enable_blob_files = blob_files;
    options.enable_blob_direct_write = false;
    DestroyAndReopen(options);
    ASSERT_OK(Put("key", LargeValue(1)));
    SimulateProcessCrash();

    int created = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::MaybeCreateBlobRecoveryResolver:Created",
        [&](void* /*arg*/) { ++created; });
    SyncPoint::GetInstance()->EnableProcessing();
    Reopen(options);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_EQ(created, blob_files ? 1 : 0);
    ASSERT_EQ(Get("key"), LargeValue(1));
  }
}

INSTANTIATE_TEST_CASE_P(
    DBBlobDirectWriteWalRecoveryModeTest, DBBlobDirectWriteWalRecoveryModeTest,
    ::testing::Values(WALRecoveryMode::kTolerateCorruptedTailRecords,
                      WALRecoveryMode::kAbsoluteConsistency,
                      WALRecoveryMode::kPointInTimeRecovery,
                      WALRecoveryMode::kSkipAnyCorruptedRecords));

// kTolerateCorruptedTailRecords stops replay quietly at a WAL record whose
// blob value is an unwritten tail of its blob file, which a power loss can
// cause when the blob file was not synced. The cases cut the blob record of
// "second" off the file, cut only its last byte, or turn it into zero bytes up
// to the end of the file.
TEST_F(DBBlobDirectWriteWalRecoveryTest, UnwrittenBlobTailStopsTolerateReplay) {
  enum class Tail { kValuePastEnd, kRecordPartlyPresent, kZeroPadded };
  for (Tail tail :
       {Tail::kValuePastEnd, Tail::kRecordPartlyPresent, Tail::kZeroPadded}) {
    SCOPED_TRACE("tail=" + std::to_string(static_cast<int>(tail)));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
    DestroyAndReopen(options);
    WriteOptions sync_write;
    sync_write.sync = true;
    ASSERT_OK(db_->Put(sync_write, "before", "b"));
    ASSERT_OK(db_->Put(sync_write, "first", LargeValue(1)));
    const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
    ASSERT_EQ(unregistered.size(), 1U);
    const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
    uint64_t size_after_first = 0;
    ASSERT_OK(env_->GetFileSize(blob_file, &size_after_first));
    ASSERT_OK(Put("second", LargeValue(2)));
    ASSERT_OK(Put("after", "a"));
    SimulateProcessCrash();

    uint64_t file_size = 0;
    ASSERT_OK(env_->GetFileSize(blob_file, &file_size));
    ASSERT_GT(file_size, size_after_first);
    switch (tail) {
      case Tail::kValuePastEnd:
        ASSERT_OK(test::TruncateFile(env_, blob_file, size_after_first));
        break;
      case Tail::kRecordPartlyPresent:
        ASSERT_OK(test::TruncateFile(env_, blob_file, file_size - 1));
        break;
      case Tail::kZeroPadded: {
        std::string contents;
        ASSERT_OK(ReadFileToString(env_, blob_file, &contents));
        const size_t tail_size = contents.size() - size_after_first;
        contents.replace(size_after_first, tail_size,
                         std::string(tail_size, '\0'));
        ASSERT_OK(WriteStringToFile(env_, contents, blob_file));
        break;
      }
    }
    ForgetSyncState(blob_file);

    Reopen(options);
    ASSERT_EQ(Get("before"), "b");
    ASSERT_EQ(Get("first"), LargeValue(1));
    ASSERT_EQ(Get("second"), "NOT_FOUND");
    ASSERT_EQ(Get("after"), "NOT_FOUND");
    AssertDefaultColumnFamilyScanOk();
  }
}

// kTolerateCorruptedTailRecords fails the open when a blob value cannot be
// read for a reason other than an unwritten tail: a flipped byte in the last
// synced blob record or in an earlier one, or zero bytes that do not reach the
// end of the file. A power loss alone does not cause these, and stopping
// replay would quietly drop later synced writes.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CorruptedBlobRecordFailsTolerateOpen) {
  enum class Damage { kFlipLastRecord, kFlipEarlierRecord, kZerosBeforeEnd };
  for (Damage damage : {Damage::kFlipLastRecord, Damage::kFlipEarlierRecord,
                        Damage::kZerosBeforeEnd}) {
    SCOPED_TRACE("damage=" + std::to_string(static_cast<int>(damage)));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
    DestroyAndReopen(options);
    WriteOptions sync_write;
    sync_write.sync = true;
    ASSERT_OK(db_->Put(sync_write, "first", LargeValue(1)));
    const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
    ASSERT_EQ(unregistered.size(), 1U);
    const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
    uint64_t size_after_first = 0;
    ASSERT_OK(env_->GetFileSize(blob_file, &size_after_first));
    ASSERT_OK(db_->Put(sync_write, "second", LargeValue(2)));
    ASSERT_OK(db_->Put(sync_write, "after", "a"));
    SimulateProcessCrash();

    std::string contents;
    ASSERT_OK(ReadFileToString(env_, blob_file, &contents));
    ASSERT_GT(contents.size(), size_after_first);
    // A blob record ends with its value, so the byte 5 bytes before the end of
    // a record is inside its value.
    switch (damage) {
      case Damage::kFlipLastRecord:
        contents[contents.size() - 5] ^= 0x1;
        break;
      case Damage::kFlipEarlierRecord:
        contents[size_after_first - 5] ^= 0x1;
        break;
      case Damage::kZerosBeforeEnd: {
        // The record of "first" starts right after the file header.
        const size_t record_size = size_after_first - BlobLogHeader::kSize;
        contents.replace(BlobLogHeader::kSize, record_size,
                         std::string(record_size, '\0'));
        break;
      }
    }
    ASSERT_OK(WriteStringToFile(env_, contents, blob_file));
    ForgetSyncState(blob_file);

    Status s = TryReopen(options);
    ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  }
}

// A value that ends past the end of a sealed blob file is not an unwritten
// tail: the seal synced the file, so kTolerateCorruptedTailRecords fails the
// open. The test seals a file at a rollover, then cuts the last record out of
// it and keeps the footer, so the footer is still valid.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ValueMissingFromSealedBlobFile) {
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
  // The file header and one record of LargeValue() take about 270 bytes, and
  // each later record about 240 bytes. So "first" and "second" fit in 600
  // bytes, and "third" goes to a new file and seals the first one.
  options.blob_file_size = 600;
  DestroyAndReopen(options);
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "first", LargeValue(1)));
  const std::set<uint64_t> first_files = UnregisteredBlobFiles();
  ASSERT_EQ(first_files.size(), 1U);
  const std::string sealed_file = BlobFileName(dbname_, *first_files.begin());
  uint64_t size_after_first = 0;
  ASSERT_OK(env_->GetFileSize(sealed_file, &size_after_first));
  ASSERT_OK(db_->Put(sync_write, "second", LargeValue(2)));
  ASSERT_OK(db_->Put(sync_write, "third", LargeValue(3)));
  ASSERT_EQ(UnregisteredBlobFiles().size(), 2U);
  SimulateProcessCrash();

  std::string contents;
  ASSERT_OK(ReadFileToString(env_, sealed_file, &contents));
  ASSERT_GT(contents.size(), size_after_first + BlobLogFooter::kSize);
  BlobLogFooter footer;
  ASSERT_OK(footer.DecodeFrom(
      Slice(contents.data() + contents.size() - BlobLogFooter::kSize,
            BlobLogFooter::kSize)));
  // Keep the header, the record of "first" and the footer.
  contents = contents.substr(0, size_after_first) +
             contents.substr(contents.size() - BlobLogFooter::kSize);
  ASSERT_OK(WriteStringToFile(env_, contents, sealed_file));
  ForgetSyncState(sealed_file);

  Status s = TryReopen(options);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
}

// Counts reads of blob files, and the reads whose IOOptions::io_activity is
// not Env::IOActivity::kDBOpen. db_stress asserts that every read during DB
// open has that tag (DbStressRandomAccessFileWrapper).
class BlobReadActivityFileSystem : public FileSystemWrapper {
 public:
  explicit BlobReadActivityFileSystem(const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}

  static const char* kClassName() { return "BlobReadActivityFileSystem"; }
  const char* Name() const override { return kClassName(); }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    IOStatus s = target()->NewRandomAccessFile(fname, file_opts, result, dbg);
    if (s.ok() && IsBlobFilePath(fname)) {
      result->reset(new File(std::move(*result), this));
    }
    return s;
  }

  int reads() const { return reads_.load(); }
  int reads_not_db_open() const { return reads_not_db_open_.load(); }

 private:
  class File : public FSRandomAccessFileOwnerWrapper {
   public:
    File(std::unique_ptr<FSRandomAccessFile>&& target,
         BlobReadActivityFileSystem* fs)
        : FSRandomAccessFileOwnerWrapper(std::move(target)), fs_(fs) {}

    IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                  Slice* result, char* scratch,
                  IODebugContext* dbg) const override {
      ++fs_->reads_;
      if (options.io_activity != Env::IOActivity::kDBOpen) {
        ++fs_->reads_not_db_open_;
      }
      return target()->Read(offset, n, options, result, scratch, dbg);
    }

   private:
    BlobReadActivityFileSystem* const fs_;
  };

  std::atomic<int> reads_{0};
  std::atomic<int> reads_not_db_open_{0};
};

// Only kTolerateCorruptedTailRecords with paranoid_checks=true uses the
// unwritten-tail check. kSkipAnyCorruptedRecords and paranoid_checks=false
// keep replaying after each unreadable record, so the check would read the
// rest of the blob file once per record. The blob file is zeroed after the
// first record, so every later record fails. The open must read each record
// once and nothing more (kNumKeys reads, plus a few for the file header).
TEST_F(DBBlobDirectWriteWalRecoveryTest, NoUnwrittenTailCheckInSkippingModes) {
  constexpr int kNumKeys = 20;
  for (bool paranoid_checks : {true, false}) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(paranoid_checks));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = paranoid_checks
                                    ? WALRecoveryMode::kSkipAnyCorruptedRecords
                                    : WALRecoveryMode::kPointInTimeRecovery;
    options.paranoid_checks = paranoid_checks;
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(0), LargeValue(0)));
    const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
    ASSERT_EQ(unregistered.size(), 1U);
    const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
    uint64_t size_after_first = 0;
    ASSERT_OK(env_->GetFileSize(blob_file, &size_after_first));
    for (int i = 1; i < kNumKeys; ++i) {
      ASSERT_OK(Put(Key(i), LargeValue(i)));
    }
    SimulateProcessCrash();
    std::string contents;
    ASSERT_OK(ReadFileToString(env_, blob_file, &contents));
    const size_t tail_size = contents.size() - size_after_first;
    contents.replace(size_after_first, tail_size, std::string(tail_size, '\0'));
    ASSERT_OK(WriteStringToFile(env_, contents, blob_file));
    ForgetSyncState(blob_file);

    auto fs =
        std::make_shared<BlobReadActivityFileSystem>(env_->GetFileSystem());
    std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
    Options counting = options;
    counting.env = env.get();
    Reopen(counting);
    const int reads = fs->reads();
    ASSERT_EQ(Get(Key(0)), LargeValue(0));
    ASSERT_EQ(Get(Key(1)), "NOT_FOUND");
    Close();
    // The next DestroyAndReopen() uses the last options, whose env is gone.
    last_options_ = options;
    ASSERT_GE(reads, kNumKeys);
    ASSERT_LE(reads, kNumKeys + 3);
  }
}

// The check for an unwritten tail reads the blob file during DB open, so its
// reads carry the kDBOpen tag, like the blob value read before it. The zero
// padded tail makes the check read the footer and the rest of the file.
TEST_F(DBBlobDirectWriteWalRecoveryTest, UnwrittenTailCheckTagsReadsAsDBOpen) {
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
  DestroyAndReopen(options);
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "first", LargeValue(1)));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
  uint64_t size_after_first = 0;
  ASSERT_OK(env_->GetFileSize(blob_file, &size_after_first));
  ASSERT_OK(Put("second", LargeValue(2)));
  SimulateProcessCrash();
  std::string contents;
  ASSERT_OK(ReadFileToString(env_, blob_file, &contents));
  const size_t tail_size = contents.size() - size_after_first;
  contents.replace(size_after_first, tail_size, std::string(tail_size, '\0'));
  ASSERT_OK(WriteStringToFile(env_, contents, blob_file));
  ForgetSyncState(blob_file);

  auto fs = std::make_shared<BlobReadActivityFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Options counting = options;
  counting.env = env.get();
  Reopen(counting);
  // Read the counters before any Get(), whose reads carry another tag.
  const int reads = fs->reads();
  const int reads_not_db_open = fs->reads_not_db_open();
  ASSERT_EQ(Get("first"), LargeValue(1));
  ASSERT_EQ(Get("second"), "NOT_FOUND");
  Close();
  // The reads of "first" and "second", plus the footer and zero checks.
  ASSERT_GE(reads, 3);
  ASSERT_EQ(reads_not_db_open, 0);
}

// An I/O error while recovery reads a blob value fails the open, also with
// kTolerateCorruptedTailRecords. A later open without the error recovers
// every write. This covers the I/O error path: an I/O error is not a
// Corruption, so it never reaches the unwritten-tail rule.
TEST_F(DBBlobDirectWriteWalRecoveryTest, BlobReadIOErrorFailsTolerateOpen) {
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
  DestroyAndReopen(options);
  ASSERT_OK(Put("first", LargeValue(1)));
  ASSERT_OK(Put("after", "a"));
  ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);
  SimulateProcessCrash();

  auto fs = std::make_shared<FailBlobFileSizeFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  Options failing = options;
  failing.env = env.get();
  Status s = TryReopen(failing);
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  ASSERT_NE(s.ToString().find("Injected blob file size error"),
            std::string::npos)
      << s.ToString();

  Reopen(options);
  ASSERT_EQ(Get("first"), LargeValue(1));
  ASSERT_EQ(Get("after"), "a");
}

// A failed blob read leaves the whole WAL record out, even when an earlier
// entry of the same batch could be read.
TEST_F(DBBlobDirectWriteWalRecoveryTest, TornBlobDropsWholeBatch) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);

  WriteBatch batch;
  ASSERT_OK(batch.Put("small", "s"));
  ASSERT_OK(batch.Put("first", LargeValue(1)));
  ASSERT_OK(batch.Put("second", LargeValue(2)));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();

  const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
  uint64_t file_size = 0;
  ASSERT_OK(env_->GetFileSize(blob_file, &file_size));
  ASSERT_OK(test::TruncateFile(env_, blob_file, file_size - 1));

  Reopen(options);
  ASSERT_EQ(Get("small"), "NOT_FOUND");
  ASSERT_EQ(Get("first"), "NOT_FOUND");
  ASSERT_EQ(Get("second"), "NOT_FOUND");
}

// Wide-column entities with blob columns come back with all columns inline.
TEST_F(DBBlobDirectWriteWalRecoveryTest, RecoversWideColumnEntity) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);

  // WideColumn keeps Slices, so the values must outlive `columns`.
  const std::string default_value = LargeValue(1);
  const std::string large_value = LargeValue(2);
  const WideColumns columns{{kDefaultWideColumnName, default_value},
                            {"large", large_value},
                            {"small", "x"}};
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "entity",
                           columns));
  ASSERT_FALSE(UnregisteredBlobFiles().empty());
  SimulateProcessCrash();

  auto verify = [&]() {
    PinnableWideColumns result;
    ASSERT_OK(db_->GetEntity(ReadOptions(), db_->DefaultColumnFamily(),
                             "entity", &result));
    ASSERT_EQ(result.columns(), columns);
  };
  Reopen(options);
  verify();
  Reopen(options);
  verify();
}

// Recovery flushes write new files while the WAL is replayed. They must not
// take the number of an unregistered blob file that a later WAL record reads.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       FlushDuringReplayDoesNotReuseBlobFileNumbers) {
  Options options = GetWalRecoveryOptions();
  // The memtable holds only BlobIndex entries before the crash, but raw values
  // during replay, so replay fills it many times.
  options.write_buffer_size = 64 << 10;
  options.max_write_buffer_number = 8;
  options.blob_file_size = 1 << 20;
  DestroyAndReopen(options);

  const int kNumKeys = 400;
  const std::string value_suffix(2000, 'v');
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), LargeValue(i) + value_suffix));
  }
  ASSERT_FALSE(UnregisteredBlobFiles().empty());
  SimulateProcessCrash();

  Reopen(options);
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_EQ(Get(Key(i)), LargeValue(i) + value_suffix) << i;
  }
  Reopen(options);
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_EQ(Get(Key(i)), LargeValue(i) + value_suffix) << i;
  }
}

// Each column family resolves only its own records. One column family is
// flushed before the crash, so its WAL records are skipped at replay.
TEST_F(DBBlobDirectWriteWalRecoveryTest, MultipleColumnFamilies) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);

  ASSERT_OK(Put(0, "a", LargeValue(1)));
  ASSERT_OK(Put(1, "b", LargeValue(2)));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put(1, "c", LargeValue(3)));
  ASSERT_OK(Put(0, "d", LargeValue(4)));
  SimulateProcessCrash();

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ(Get(0, "a"), LargeValue(1));
  ASSERT_EQ(Get(1, "b"), LargeValue(2));
  ASSERT_EQ(Get(1, "c"), LargeValue(3));
  ASSERT_EQ(Get(0, "d"), LargeValue(4));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ(Get(0, "a"), LargeValue(1));
  ASSERT_EQ(Get(1, "c"), LargeValue(3));
}

// One WAL record has large values for two column families. Column family
// "other" is flushed after the write, so replay skips its entry and resolves
// only the entry of the default column family. Before the crash, blob garbage
// collection also deletes the blob file of "other"'s entry. Replay must skip
// that entry by the log number of "other" and not report the missing file,
// which would drop the whole record, including the value of the default
// column family.
TEST_F(DBBlobDirectWriteWalRecoveryTest, BatchWithSkippedColumnFamily) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);

  WriteBatch batch;
  ASSERT_OK(batch.Put(handles_[0], "a", LargeValue(1)));
  ASSERT_OK(batch.Put(handles_[1], "b", LargeValue(2)));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  ASSERT_OK(Flush(1));
  ColumnFamilyMetaData other_meta;
  db_->GetColumnFamilyMetaData(handles_[1], &other_meta);
  ASSERT_EQ(other_meta.blob_files.size(), 1U);
  const uint64_t other_blob_file = other_meta.blob_files[0].blob_file_number;

  // Overwrite "b" with a small value, then compact "other" with blob garbage
  // collection, so that the blob file of the old "b" becomes obsolete.
  ASSERT_OK(Put(1, "b", "small"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(db_->SetOptions(handles_[1],
                            {{"enable_blob_garbage_collection", "true"},
                             {"blob_garbage_collection_age_cutoff", "1.0"}}));
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(compact_options, handles_[1], nullptr, nullptr));
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_EQ(BlobFilesOnDisk().count(other_blob_file), 0U);
  SimulateProcessCrash();

  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                          options));
    ASSERT_EQ(Get(0, "a"), LargeValue(1));
    ASSERT_EQ(Get(1, "b"), "small");
  }
}

// A DB with integrated blob files but without blob direct write has a blob
// file that is not in the MANIFEST (for example, the partial output of a
// crashed flush). No WAL record refers to it. Recovery without a flush keeps
// only the unregistered blob files that a replayed record referred to, so the
// purge deletes this file although the WAL is still live.
TEST_F(DBBlobDirectWriteWalRecoveryTest, UnreferencedBlobFileIsNotKept) {
  Options options = GetWalRecoveryOptions();
  options.enable_blob_direct_write = false;
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("large", LargeValue(1)));
  ASSERT_OK(Flush());
  const std::set<uint64_t> blob_files = BlobFilesOnDisk();
  ASSERT_EQ(blob_files.size(), 1U);
  // Example number, above every number that the DB used so far.
  constexpr uint64_t kLeftoverBlobFile = 9999;
  std::string contents;
  ASSERT_OK(ReadFileToString(env_, BlobFileName(dbname_, *blob_files.begin()),
                             &contents));
  ASSERT_OK(WriteStringToFile(env_, contents,
                              BlobFileName(dbname_, kLeftoverBlobFile)));
  ASSERT_OK(Put("small", "s"));
  SimulateProcessCrash();

  Reopen(options);
  ASSERT_EQ(Get("small"), "s");
  ASSERT_EQ(Get("large"), LargeValue(1));
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_EQ(BlobFilesOnDisk().count(kLeftoverBlobFile), 0U);
  ASSERT_EQ(BlobFilesOnDisk().count(*blob_files.begin()), 1U);
}

// Fails every listing of one directory.
class FailListDirFileSystem : public FileSystemWrapper {
 public:
  FailListDirFileSystem(const std::shared_ptr<FileSystem>& target,
                        const std::string& dir)
      : FileSystemWrapper(target), dir_(NormalizePath(dir)) {}

  const char* Name() const override { return "FailListDirFileSystem"; }

  IOStatus GetChildren(const std::string& dir, const IOOptions& options,
                       std::vector<std::string>* result,
                       IODebugContext* dbg) override {
    if (NormalizePath(dir) == dir_) {
      return IOStatus::IOError("injected listing error for " + dir);
    }
    return target()->GetChildren(dir, options, result, dbg);
  }

 private:
  const std::string dir_;
};

// Blob discovery in a read-only open adds no directory listing: a process may
// read files by name without the right to list a directory. Here the SST
// files are in a separate data path whose listing fails, with blob files off
// and with integrated blob files on (blob direct write off). The read-only open
// and the reads succeed.
TEST_F(DBBlobDirectWriteTest, ReadOnlyOpenDoesNotListDataDirectory) {
  const std::string data_dir = dbname_ + "_data_path";
  for (bool enable_blob_files : {false, true}) {
    SCOPED_TRACE("enable_blob_files=" + std::to_string(enable_blob_files));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.enable_blob_files = enable_blob_files;
    options.db_paths = {{data_dir, std::numeric_limits<uint64_t>::max()}};
    DestroyDir(env_, data_dir).PermitUncheckedError();
    DestroyAndReopen(options);
    ASSERT_OK(Put("flushed", std::string(1024, 'f')));
    ASSERT_OK(Flush());
    // This write stays in the WAL, so the read-only open replays it.
    ASSERT_OK(Put("in_wal", "w"));
    Close();

    auto fs = std::make_shared<FailListDirFileSystem>(env_->GetFileSystem(),
                                                      data_dir);
    std::unique_ptr<Env> fail_env = NewCompositeEnv(fs);
    Options read_only_options = options;
    read_only_options.env = fail_env.get();
    {
      // Close the DB and forget `fail_env` before it is destroyed, also when
      // an assertion fails, because the test cleanup uses the last options.
      Defer forget_fail_env([&]() {
        Close();
        last_options_ = options;
      });
      ASSERT_OK(ReadOnlyReopen(read_only_options));
      ASSERT_EQ(Get("flushed"), std::string(1024, 'f'));
      ASSERT_EQ(Get("in_wal"), "w");
    }
  }
  DestroyDir(env_, data_dir).PermitUncheckedError();
}

// Returns PathNotFound once from NewRandomAccessFile() for a blob file, as a
// remote file system can do for a file that exists.
class FailBlobReadOpenOnceFileSystem : public FileSystemWrapper {
 public:
  explicit FailBlobReadOpenOnceFileSystem(
      const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailBlobReadOpenOnceFileSystem"; }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    if (IsBlobFilePath(fname) && !failed_.exchange(true)) {
      return IOStatus::PathNotFound("injected transient NotFound");
    }
    return target()->NewRandomAccessFile(fname, opts, result, dbg);
  }

  bool failed() const { return failed_.load(); }

 private:
  std::atomic<bool> failed_{false};
};

// Returns PathNotFound from GetFileSize() for a blob file once, after a test
// arms it.
class FailBlobFileSizeOnceFileSystem : public FileSystemWrapper {
 public:
  explicit FailBlobFileSizeOnceFileSystem(
      const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailBlobFileSizeOnceFileSystem"; }

  IOStatus GetFileSize(const std::string& fname, const IOOptions& options,
                       uint64_t* file_size, IODebugContext* dbg) override {
    if (IsBlobFilePath(fname) && armed_.exchange(false)) {
      failed_ = true;
      return IOStatus::PathNotFound("injected transient NotFound");
    }
    return target()->GetFileSize(fname, options, file_size, dbg);
  }

  std::atomic<bool> armed_{false};
  std::atomic<bool> failed_{false};
};

// The unwritten-tail check fails the open on any error, also on a NotFound
// from GetFileSize(): recovery found and opened the file, so the NotFound can
// be transient, and the record (here with a flipped byte, which is real
// corruption) must not be dropped as a lost file. The test arms the error
// right before the read of the damaged record, so the next GetFileSize() of a
// blob file is the one of the check.
TEST_F(DBBlobDirectWriteWalRecoveryTest, TailCheckFailsOnFileSizeError) {
  Options options = GetWalRecoveryOptions();
  options.wal_recovery_mode = WALRecoveryMode::kTolerateCorruptedTailRecords;
  DestroyAndReopen(options);
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "first", LargeValue(1)));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  const std::string blob_file = BlobFileName(dbname_, *unregistered.begin());
  uint64_t size_after_first = 0;
  ASSERT_OK(env_->GetFileSize(blob_file, &size_after_first));
  ASSERT_OK(db_->Put(sync_write, "second", LargeValue(2)));
  SimulateProcessCrash();
  std::string contents;
  ASSERT_OK(ReadFileToString(env_, blob_file, &contents));
  // A blob record ends with its value, so this byte is in the value of
  // "first".
  contents[size_after_first - 5] ^= 0x1;
  ASSERT_OK(WriteStringToFile(env_, contents, blob_file));
  ForgetSyncState(blob_file);

  auto fs =
      std::make_shared<FailBlobFileSizeOnceFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileReader::GetBlob:ReadFromFile",
      [&](void* /*arg*/) { fs->armed_ = true; });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Options failing = options;
  failing.env = env.get();
  Status s = TryReopen(failing);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(fs->failed_);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  Close();
  last_options_ = options;
}

// Recovery found the blob file in its directory listing, but opening it
// returns NotFound once. The open fails with an I/O error in every recovery
// mode, instead of dropping the records as if the file were lost, and a later
// open recovers every synced write.
TEST_F(DBBlobDirectWriteWalRecoveryTest, TransientNotFoundForFoundBlobFile) {
  for (WALRecoveryMode mode : {WALRecoveryMode::kPointInTimeRecovery,
                               WALRecoveryMode::kTolerateCorruptedTailRecords,
                               WALRecoveryMode::kSkipAnyCorruptedRecords}) {
    SCOPED_TRACE("mode=" + std::to_string(static_cast<int>(mode)));
    Options options = GetWalRecoveryOptions();
    options.wal_recovery_mode = mode;
    DestroyAndReopen(options);
    ASSERT_OK(Put("k1", LargeValue(1)));
    ASSERT_OK(Put("k2", LargeValue(2)));
    ASSERT_OK(Put("k3", LargeValue(3)));
    ASSERT_OK(db_->SyncWAL());
    ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);
    SimulateProcessCrash();

    auto fs =
        std::make_shared<FailBlobReadOpenOnceFileSystem>(env_->GetFileSystem());
    std::unique_ptr<Env> env(new CompositeEnvWrapper(env_, fs));
    Options failing = options;
    failing.env = env.get();
    Status s = TryReopen(failing);
    ASSERT_TRUE(fs->failed());
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    Close();

    Reopen(options);
    ASSERT_EQ(Get("k1"), LargeValue(1));
    ASSERT_EQ(Get("k2"), LargeValue(2));
    ASSERT_EQ(Get("k3"), LargeValue(3));
  }
}

// Fails NewSequentialFile() once for the WAL with number fail_wal_number_.
class FailWalOpenOnceFileSystem : public FileSystemWrapper {
 public:
  explicit FailWalOpenOnceFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}

  const char* Name() const override { return "FailWalOpenOnceFileSystem"; }

  IOStatus NewSequentialFile(const std::string& fname, const FileOptions& opts,
                             std::unique_ptr<FSSequentialFile>* result,
                             IODebugContext* dbg) override {
    uint64_t number = 0;
    FileType type = kTableFile;
    const size_t separator = fname.rfind(kFilePathSeparator);
    if (ParseFileName(fname.substr(separator + 1), &number, &type) &&
        type == kWalFile && number == fail_wal_number_.load() &&
        !failed_.exchange(true)) {
      return IOStatus::IOError("injected WAL open error");
    }
    return target()->NewSequentialFile(fname, opts, result, dbg);
  }

  std::atomic<uint64_t> fail_wal_number_{0};

 private:
  std::atomic<bool> failed_{false};
};

// With paranoid_checks=false, an open ignores an error that keeps it from
// opening a WAL, and the WAL stays live without being read. The open must
// keep the blob files that the unread WAL can refer to, so that the next
// open, which can read the WAL, recovers its value.
TEST_F(DBBlobDirectWriteWalRecoveryTest, UnreadWalKeepsBlobFiles) {
  Options options = GetWalRecoveryOptions();
  options.paranoid_checks = false;
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "small", "s"));
  // Flushing "other" switches to a new WAL for every column family.
  ASSERT_OK(Put(1, "other_key", "o"));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put(0, "large", LargeValue(1)));
  const uint64_t last_wal = dbfull()->TEST_GetCurrentLogNumber();
  SimulateProcessCrash();

  auto fail_fs = std::make_shared<FailWalOpenOnceFileSystem>(fault_fs_);
  fail_fs->fail_wal_number_ = last_wal;
  std::unique_ptr<Env> fail_env = NewCompositeEnv(fail_fs);
  Options fail_options = options;
  fail_options.env = fail_env.get();
  {
    // Close the DB and forget `fail_env` before it is destroyed, also when an
    // assertion fails, because the test cleanup uses the last options.
    Defer forget_fail_env([&]() {
      SimulateProcessCrash();
      last_options_ = options;
    });
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, fail_options);
    ASSERT_EQ(Get(0, "small"), "s");
  }

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ(Get(0, "large"), LargeValue(1));
}

// After the WAL that recovery replayed becomes obsolete, FindObsoleteFiles()
// drops the set of kept blob files. It must hand the set to the purge job,
// which releases it without the DB mutex, instead of destroying it while it
// holds the DB mutex.
TEST_F(DBBlobDirectWriteWalRecoveryTest, KeptBlobFilesReleasedByPurgeJob) {
  Options options = GetWalRecoveryOptions();
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("large", LargeValue(1)));
  SimulateProcessCrash();
  Reopen(options);

  // The number of references to the set when FindObsoleteFiles() retired it.
  std::atomic<long> retired_use_count{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FindObsoleteFiles:RetiredWalReplayBlobFiles", [&](void* arg) {
        auto* job_context = static_cast<JobContext*>(arg);
        if (job_context->retired_wal_replay_blob_files != nullptr) {
          retired_use_count =
              job_context->retired_wal_replay_blob_files.use_count();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // The flush makes the replayed WAL obsolete.
  ASSERT_OK(Flush());
  dbfull()->TEST_DeleteObsoleteFiles();
  // The job held the only reference, so it destroyed the set in Clean().
  ASSERT_EQ(1, retired_use_count.load());
  ASSERT_EQ(Get("large"), LargeValue(1));
}

// Stops WAL replay at the record with index `stop_index` (0 for the first
// record).
class StopReplayAtRecordFilter : public WalFilter {
 public:
  explicit StopReplayAtRecordFilter(int stop_index) : stop_index_(stop_index) {}

  WalProcessingOption LogRecord(const WriteBatch& /*batch*/,
                                WriteBatch* /*new_batch*/,
                                bool* /*batch_changed*/) const override {
    return records_seen_++ == stop_index_
               ? WalProcessingOption::kStopReplay
               : WalProcessingOption::kContinueProcessing;
  }

  const char* Name() const override { return "StopReplayAtRecordFilter"; }

 private:
  const int stop_index_;
  mutable int records_seen_ = 0;
};

// A WAL filter stops replay at the second of three records, and nothing is
// flushed, so the WAL stays live. The third record has its value in a blob
// file that replay did not read. The open must keep that file, so that the
// next open, without the filter, replays all three records.
TEST_F(DBBlobDirectWriteWalRecoveryTest, StopReplayKeepsUnreadBlobFiles) {
  Options options = GetWalRecoveryOptions();
  // Each large value fills a blob file, so each record uses its own file.
  options.blob_file_size = 1;
  options.avoid_flush_during_recovery = true;
  DestroyAndReopen(options);
  for (int i = 1; i <= 3; ++i) {
    ASSERT_OK(Put("key" + std::to_string(i), LargeValue(i)));
  }
  ASSERT_EQ(UnregisteredBlobFiles().size(), 3U);
  SimulateProcessCrash();

  StopReplayAtRecordFilter filter(/*stop_index=*/1);
  Options filter_options = options;
  filter_options.wal_filter = &filter;
  Reopen(filter_options);
  ASSERT_EQ(Get("key1"), LargeValue(1));
  ASSERT_EQ(Get("key3"), "NOT_FOUND");
  SimulateProcessCrash();

  Reopen(options);
  for (int i = 1; i <= 3; ++i) {
    ASSERT_EQ(Get("key" + std::to_string(i)), LargeValue(i));
  }
}

// Counts the directory listings of one directory and the FileExists() calls
// for blob files.
class CountingFileSystem : public FileSystemWrapper {
 public:
  CountingFileSystem(const std::shared_ptr<FileSystem>& target,
                     const std::string& counted_dir)
      : FileSystemWrapper(target), counted_dir_(NormalizePath(counted_dir)) {}

  const char* Name() const override { return "CountingFileSystem"; }

  IOStatus GetChildren(const std::string& dir, const IOOptions& options,
                       std::vector<std::string>* result,
                       IODebugContext* dbg) override {
    if (NormalizePath(dir) == counted_dir_) {
      ++dir_listings_;
    }
    return target()->GetChildren(dir, options, result, dbg);
  }

  IOStatus FileExists(const std::string& path, const IOOptions& options,
                      IODebugContext* dbg) override {
    uint64_t number = 0;
    FileType type = kWalFile;
    const size_t separator = path.rfind(kFilePathSeparator);
    if (ParseFileName(path.substr(separator + 1), &number, &type) &&
        type == kBlobFile) {
      ++blob_file_exists_calls_;
    }
    return target()->FileExists(path, options, dbg);
  }

  int dir_listings() const { return dir_listings_.load(); }
  int blob_file_exists_calls() const { return blob_file_exists_calls_.load(); }

 private:
  const std::string counted_dir_;
  std::atomic<int> dir_listings_{0};
  std::atomic<int> blob_file_exists_calls_{0};
};

// With a separate wal_dir, a read-write open finds the unregistered blob
// files in the listing of the DB directory that it already makes to set the
// next file number. It does not list the DB directory again before replay.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ReadWriteOpenReusesDbDirListing) {
  Options options = GetWalRecoveryOptions();
  options.wal_dir = dbname_ + "_wal";
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  SimulateProcessCrash();

  auto counting_fs = std::make_shared<CountingFileSystem>(fault_fs_, dbname_);
  std::unique_ptr<Env> counting_env = NewCompositeEnv(counting_fs);
  Options counting_options = options;
  counting_options.env = counting_env.get();
  // Close the DB and forget `counting_env` before it is destroyed, also when
  // an assertion fails, because the test cleanup uses the last options.
  Defer forget_counting_env([&]() {
    Close();
    last_options_ = options;
  });
  // The listings before the first WAL record is replayed.
  int listings_before_replay = -1;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void* /*arg*/) {
        if (listings_before_replay < 0) {
          listings_before_replay = counting_fs->dir_listings();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(counting_options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // The DBImpl constructor and MaybeUpdateNextFileNumber() each list the DB
  // directory once. The resolver reuses the second listing.
  ASSERT_EQ(2, listings_before_replay);
  ASSERT_EQ(Get("a"), LargeValue(1));
}

// A read-write open does not look on disk for a blob file that is neither in
// the MANIFEST nor in the directory listing: no other writer can create it.
// The record that refers to it is reported as corrupted.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       ReadWriteOpenDoesNotRecheckMissingFile) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();
  ASSERT_OK(env_->DeleteFile(BlobFileName(dbname_, *unregistered.begin())));

  auto counting_fs = std::make_shared<CountingFileSystem>(fault_fs_, dbname_);
  std::unique_ptr<Env> counting_env = NewCompositeEnv(counting_fs);
  Options counting_options = options;
  counting_options.env = counting_env.get();
  // Close the DB and forget `counting_env` before it is destroyed, also when
  // an assertion fails, because the test cleanup uses the last options.
  Defer forget_counting_env([&]() {
    Close();
    last_options_ = options;
  });
  Reopen(counting_options);
  ASSERT_EQ(0, counting_fs->blob_file_exists_calls());
  ASSERT_EQ(Get("a"), "NOT_FOUND");
}

// A read-only open replays the WAL into memory and keeps the files.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ReadOnlyOpen) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  const std::set<uint64_t> unregistered = UnregisteredBlobFiles();
  ASSERT_EQ(unregistered.size(), 1U);
  SimulateProcessCrash();

  ASSERT_OK(ReadOnlyReopen(options));
  ASSERT_EQ(Get("a"), LargeValue(1));
  Close();
  ASSERT_EQ(BlobFilesOnDisk().count(*unregistered.begin()), 1U);

  Reopen(options);
  ASSERT_EQ(Get("a"), LargeValue(1));
}

class DBBlobDirectWriteWalRecoveryReadOnlyTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<bool> {};

// A read-only open of a DB that another DB instance keeps writing. During the
// read-only replay, the primary writes one more large value. The log reader
// reads the WAL one block (log::kBlockSize, 32 KB) at a time. The new record
// goes into a block that the reader has not read yet, so the replay still
// reads it. With `new_blob_file`, the value goes to a blob file that did not
// exist when recovery listed the directory. Otherwise it goes to the end of a
// blob file that the replay has already opened.
TEST_P(DBBlobDirectWriteWalRecoveryReadOnlyTest, OpenWhilePrimaryWrites) {
  const bool new_blob_file = GetParam();
  Options options = GetWalRecoveryOptions();
  if (new_blob_file) {
    // Each value fills its blob file, so the next value opens a new file.
    options.blob_file_size = 1;
  }
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  // Fill more than one WAL block (log::kBlockSize, 32 KB) with records whose
  // values are small, so they stay inline.
  const std::string long_key_suffix(1000, 'k');
  for (int i = 0; i < 40; ++i) {
    ASSERT_OK(Put(Key(i) + long_key_suffix, "f"));
  }

  int records_seen = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch",
      [&](void* /*arg*/) {
        // The second record comes after "a", so the replay has already read
        // "a" from its blob file.
        if (++records_seen == 2) {
          ASSERT_OK(Put("c", LargeValue(3)));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<DB> read_only_db;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only_db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_GE(records_seen, 2);

  auto verify = [&](const std::map<std::string, std::string>& expected) {
    for (const auto& [key, expected_value] : expected) {
      std::string value;
      ASSERT_OK(read_only_db->Get(ReadOptions(), key, &value)) << key;
      ASSERT_EQ(value, expected_value) << key;
    }
  };
  verify({{"a", LargeValue(1)}, {"c", LargeValue(3)}});
  read_only_db.reset();

  // A second read-only open, after one more write, sees all values.
  ASSERT_OK(Put("d", LargeValue(4)));
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &read_only_db));
  verify({{"a", LargeValue(1)}, {"c", LargeValue(3)}, {"d", LargeValue(4)}});
  read_only_db.reset();
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteWalRecoveryReadOnlyTest,
                        DBBlobDirectWriteWalRecoveryReadOnlyTest,
                        ::testing::Bool());

// Replay reads values from more unregistered blob files than the resolver
// keeps open at the same time (64), so it must close readers on the way.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ManyUnregisteredBlobFiles) {
  Options options = GetWalRecoveryOptions();
  // Each value fills its blob file, so every value gets its own file.
  options.blob_file_size = 1;
  DestroyAndReopen(options);
  const int kNumKeys = 100;
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), LargeValue(i)));
  }
  ASSERT_GT(UnregisteredBlobFiles().size(), 64U);
  SimulateProcessCrash();

  // The most readers that were open at the same time.
  size_t max_open_readers = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobDirectWriteRecoveryResolver::GetReader:OpenReaders", [&](void* arg) {
        max_open_readers =
            std::max(max_open_readers, *static_cast<size_t*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Reopen(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(64U, max_open_readers);
  for (int round = 0; round < 2; ++round) {
    for (int i = 0; i < kNumKeys; ++i) {
      ASSERT_EQ(Get(Key(i)), LargeValue(i)) << i;
    }
    Reopen(options);
  }
}

// WAL replay with a non-default first path for the column family:
// cf_paths={alt} or db_paths={alt} (first parameter true or false), with or
// without avoid_flush_during_recovery (second parameter). Recovery must find
// the unregistered blob files in alt, and keep them there until the WAL that
// refers to them is obsolete.
class DBBlobDirectWriteWalRecoveryPathTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<std::tuple<bool, bool>> {
 protected:
  std::set<uint64_t> BlobFilesIn(const std::string& dir) {
    std::vector<std::string> files;
    EXPECT_OK(env_->GetChildren(dir, &files));
    std::set<uint64_t> result;
    for (const auto& file : files) {
      uint64_t number = 0;
      FileType type = kWalFile;
      if (ParseFileName(file, &number, &type) && type == kBlobFile) {
        result.insert(number);
      }
    }
    return result;
  }
};

TEST_P(DBBlobDirectWriteWalRecoveryPathTest, RecoversValuesInFirstPath) {
  const bool use_cf_paths = std::get<0>(GetParam());
  const bool avoid_flush_during_recovery = std::get<1>(GetParam());
  Options options = GetWalRecoveryOptions();
  options.avoid_flush_during_recovery = avoid_flush_during_recovery;
  const std::string alt_dir = dbname_ + "_blob_path";
  // DestroyDB() does not clean this directory, so remove the files that an
  // earlier test left there.
  DestroyDir(env_, alt_dir).PermitUncheckedError();
  if (use_cf_paths) {
    options.cf_paths = {{alt_dir, std::numeric_limits<uint64_t>::max()}};
  } else {
    options.db_paths = {{alt_dir, std::numeric_limits<uint64_t>::max()}};
  }
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_OK(Put("b", LargeValue(2)));
  const std::set<uint64_t> replayed_files = BlobFilesIn(alt_dir);
  ASSERT_FALSE(replayed_files.empty());
  ASSERT_TRUE(BlobFilesIn(dbname_).empty());
  SimulateProcessCrash();

  Reopen(options);
  ASSERT_EQ(Get("a"), LargeValue(1));
  ASSERT_EQ(Get("b"), LargeValue(2));
  dbfull()->TEST_DeleteObsoleteFiles();
  for (uint64_t file_number : replayed_files) {
    // Without a flush during recovery, the WAL is still live and a second
    // crash would replay it again, so the file must stay.
    ASSERT_EQ(BlobFilesIn(alt_dir).count(file_number) > 0,
              avoid_flush_during_recovery)
        << file_number;
  }
  if (avoid_flush_during_recovery) {
    ASSERT_OK(Flush());
    dbfull()->TEST_DeleteObsoleteFiles();
    for (uint64_t file_number : replayed_files) {
      ASSERT_EQ(BlobFilesIn(alt_dir).count(file_number), 0U) << file_number;
    }
  }
  ASSERT_TRUE(BlobFilesIn(dbname_).empty());

  Reopen(options);
  ASSERT_EQ(Get("a"), LargeValue(1));
  ASSERT_EQ(Get("b"), LargeValue(2));
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteWalRecoveryPathTest,
                        DBBlobDirectWriteWalRecoveryPathTest,
                        ::testing::Combine(::testing::Bool(),
                                           ::testing::Bool()));

// Opens the checkpoint in `checkpoint_dir` read-only and returns the value of
// `key`, or "NOT_FOUND".
std::string GetFromCheckpoint(const Options& options,
                              const std::string& checkpoint_dir,
                              const std::string& key) {
  std::unique_ptr<DB> checkpoint_db;
  Status s = DB::OpenForReadOnly(options, checkpoint_dir, &checkpoint_db);
  if (!s.ok()) {
    return "OPEN_FAILED: " + s.ToString();
  }
  std::string value;
  s = checkpoint_db->Get(ReadOptions(), key, &value);
  if (s.IsNotFound()) {
    return "NOT_FOUND";
  }
  return s.ok() ? value : s.ToString();
}

// Opens the copy in `checkpoint_dir` with the column families "default" and
// "other", read-only or read-write, and reads `keys`. Each key is a pair of a
// column family index (0 or 1) and a user key. Returns one string per key: the
// value, "NOT_FOUND", or the error. If the open fails, returns one string with
// the error.
std::vector<std::string> GetFromTwoColumnFamilyCopy(
    const Options& options, const std::string& checkpoint_dir, bool read_only,
    const std::vector<std::pair<int, std::string>>& keys) {
  std::vector<ColumnFamilyDescriptor> column_families = {
      {kDefaultColumnFamilyName, options}, {"other", options}};
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<DB> copy;
  Status s = read_only ? DB::OpenForReadOnly(options, checkpoint_dir,
                                             column_families, &handles, &copy)
                       : DB::Open(options, checkpoint_dir, column_families,
                                  &handles, &copy);
  if (!s.ok()) {
    return {"OPEN_FAILED: " + s.ToString()};
  }
  std::vector<std::string> results;
  for (const auto& [cf_index, key] : keys) {
    std::string value;
    s = copy->Get(ReadOptions(), handles[cf_index], key, &value);
    results.push_back(s.IsNotFound() ? "NOT_FOUND"
                                     : (s.ok() ? value : s.ToString()));
  }
  for (ColumnFamilyHandle* handle : handles) {
    s = copy->DestroyColumnFamilyHandle(handle);
    if (!s.ok()) {
      results.push_back("CLOSE_FAILED: " + s.ToString());
    }
  }
  return results;
}

// Checks a checkpoint of a DB with the column families "default" and "other":
// the copy opens read-only and read-write, with blob direct write on and off,
// and `keys` have the `expected` results (see GetFromTwoColumnFamilyCopy()).
void VerifyTwoColumnFamilyCopy(
    const Options& options, const std::string& checkpoint_dir,
    const std::vector<std::pair<int, std::string>>& keys,
    const std::vector<std::string>& expected) {
  for (bool blob_direct_write : {true, false}) {
    for (bool read_only : {true, false}) {
      SCOPED_TRACE("blob_direct_write=" + std::to_string(blob_direct_write) +
                   " read_only=" + std::to_string(read_only));
      Options copy_options = options;
      copy_options.enable_blob_direct_write = blob_direct_write;
      ASSERT_EQ(GetFromTwoColumnFamilyCopy(copy_options, checkpoint_dir,
                                           read_only, keys),
                expected);
    }
  }
}

// The scenario of a checkpoint without a flush request after WAL replay
// without a flush: two column families use blob direct write, the reopen sets
// avoid_flush_during_recovery, and only "other" is flushed before the
// checkpoint. The replayed value of "a" is in a blob file that the MANIFEST
// does not have. The checkpoint flushes all column families even without a
// flush request (log_size_for_flush is UINT64_MAX), so the copy has every
// value and opens with blob direct write on and off.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointAfterReplayWithoutFlush) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", LargeValue(1)));
  ASSERT_OK(Put(1, "x", LargeValue(2)));
  SimulateProcessCrash();

  options.avoid_flush_during_recovery = true;
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_FALSE(UnregisteredBlobFiles().empty());
  ASSERT_OK(Flush(1));

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(
      checkpoint_dir,
      /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max()));
  VerifyTwoColumnFamilyCopy(checkpoint_options, checkpoint_dir,
                            {{0, "a"}, {1, "x"}},
                            {LargeValue(1), LargeValue(2)});
}

// Known limitation: the reopen turns blob direct write off, so no column
// family uses it and the checkpoint works as without blob direct write. WAL
// replay without a flush keeps the unregistered blob file, and the MANIFEST
// does not have it. A checkpoint without a flush copies the WAL but not that
// file, and the copy's WAL recovery handles the record by wal_recovery_mode:
// with kPointInTimeRecovery it stops replay there, and the value is lost in
// the copy. A checkpoint with a flush writes the value into the copied files.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       CheckpointAfterReplayWithBlobDirectWriteOff) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);
  SimulateProcessCrash();

  options.avoid_flush_during_recovery = true;
  options.enable_blob_direct_write = false;
  Reopen(options);
  ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);

  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  ASSERT_OK(checkpoint->CreateCheckpoint(
      checkpoint_dir,
      /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max()));
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            "NOT_FOUND");

  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir,
                                         /*log_size_for_flush=*/0));
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
}

// A read-only open with blob direct write cannot flush the data that it
// replayed from the WALs, so a checkpoint returns NotSupported, with or
// without a flush request (log_size_for_flush 0 or UINT64_MAX). When the
// read-only open turns both blob options off, the checkpoint works as without
// blob direct write and the value is lost in the copy (the known limitation
// of CheckpointAfterReplayWithBlobDirectWriteOff). After a read-write open
// flushed the replayed data, a read-only open has nothing to flush, and its
// checkpoint has the value.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointAfterReadOnlyReplay) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);
  SimulateProcessCrash();

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  for (bool blob_options_off : {false, true}) {
    SCOPED_TRACE("blob_options_off=" + std::to_string(blob_options_off));
    Options read_only_options = options;
    if (blob_options_off) {
      read_only_options.enable_blob_files = false;
      read_only_options.enable_blob_direct_write = false;
    }
    ASSERT_OK(ReadOnlyReopen(read_only_options));
    ASSERT_EQ(Get("a"), LargeValue(1));
    Checkpoint* raw_checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
    std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
    for (uint64_t log_size_for_flush :
         {std::numeric_limits<uint64_t>::max(), uint64_t{0}}) {
      SCOPED_TRACE("log_size_for_flush=" + std::to_string(log_size_for_flush));
      ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
      Status s =
          checkpoint->CreateCheckpoint(checkpoint_dir, log_size_for_flush);
      if (blob_options_off) {
        ASSERT_OK(s);
        ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
                  "NOT_FOUND");
      } else {
        ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
        ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());
      }
    }
  }

  Reopen(options);
  Close();
  ASSERT_OK(ReadOnlyReopen(options));
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  ASSERT_OK(checkpoint->CreateCheckpoint(
      checkpoint_dir,
      /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max()));
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
}

// A secondary instance cannot flush, so its checkpoint works only while its
// memtables are empty: the copy then has every flushed value. Once the
// secondary has read a write from the primary's WAL into a memtable, the copy
// would miss that write, so the call returns NotSupported and leaves no
// checkpoint.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointOfSecondary) {
  Options options = GetWalRecoveryOptions();
  // A secondary instance needs max_open_files=-1.
  options.max_open_files = -1;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_OK(Flush());

  const std::string secondary_path = dbname_ + "_secondary";
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options copy_options = options;
  copy_options.env = env_;
  // With max_open_files=-1, a read-only open of this copy uses CompactedDBImpl,
  // which cannot read values from blob files.
  copy_options.max_open_files = 100;
  ASSERT_OK(DestroyDB(checkpoint_dir, copy_options));
  Defer destroy_copies([&]() {
    EXPECT_OK(DestroyDB(checkpoint_dir, copy_options));
    DestroyDir(env_, secondary_path).PermitUncheckedError();
  });
  std::unique_ptr<DB> secondary;
  ASSERT_OK(DB::OpenAsSecondary(options, dbname_, secondary_path, &secondary));
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(secondary.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);

  // Nothing in the memtables.
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  ASSERT_EQ(GetFromCheckpoint(copy_options, checkpoint_dir, "a"),
            LargeValue(1));
  ASSERT_OK(DestroyDB(checkpoint_dir, copy_options));

  // The secondary reads "b" from the primary's WAL.
  ASSERT_OK(Put("b", "b"));
  ASSERT_OK(secondary->TryCatchUpWithPrimary());
  std::string value;
  ASSERT_OK(secondary->Get(ReadOptions(), "b", &value));
  ASSERT_EQ(value, "b");
  for (uint64_t log_size_for_flush :
       {std::numeric_limits<uint64_t>::max(), uint64_t{0}}) {
    SCOPED_TRACE("log_size_for_flush=" + std::to_string(log_size_for_flush));
    const Status s =
        checkpoint->CreateCheckpoint(checkpoint_dir, log_size_for_flush);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    // Other calls on a secondary return NotSupported too. Check that this one
    // is about the data in the memtables.
    ASSERT_NE(s.ToString().find("cannot flush the data"), std::string::npos)
        << s.ToString();
    ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());
  }
  checkpoint.reset();
  secondary.reset();
}

// A checkpoint of a read-only DB copies no WAL, also with allow_2pc, as a
// read-only checkpoint without blob direct write copies none. A read-only DB
// cannot tell which WAL is complete, and a primary that still writes can
// extend a WAL. The copy opens and has every flushed value.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ReadOnlyCheckpointCopiesNoWal) {
  Options options = GetWalRecoveryOptions();
  options.allow_2pc = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_OK(Flush());
  Close();

  ASSERT_OK(ReadOnlyReopen(options));
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(
      checkpoint_dir,
      /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max()));
  Close();

  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(checkpoint_dir, &files));
  for (const std::string& file : files) {
    uint64_t number = 0;
    FileType type = kTableFile;
    ASSERT_FALSE(ParseFileName(file, &number, &type) && type == kWalFile)
        << file;
  }
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
}

// A checkpoint in a DB with two column families that use blob direct write,
// without atomic_flush. A write ("w") runs after the checkpoint's flush
// switched the memtables, so its value goes into a new active blob file and
// its record into a new WAL. The checkpoint flushes all column families at one
// point and copies no WAL, so every write made before the checkpoint is in the
// copy and "w" is not.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       CheckpointFlushIsAtomicWithBlobDirectWrite) {
  Options options = GetWalRecoveryOptions();
  ASSERT_FALSE(options.atomic_flush);
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", LargeValue(1)));
  ASSERT_OK(Put(1, "x", LargeValue(2)));

  bool written = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AtomicFlushMemTables:AfterScheduleFlush", [&](void* /*arg*/) {
        if (written) {
          return;
        }
        written = true;
        EXPECT_OK(db_->Put(WriteOptions(), handles_[0], "w", LargeValue(3)));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(
      checkpoint_dir,
      /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max()));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(written);
  ASSERT_EQ(Get(0, "w"), LargeValue(3));

  VerifyTwoColumnFamilyCopy(checkpoint_options, checkpoint_dir,
                            {{0, "a"}, {1, "x"}, {0, "w"}},
                            {LargeValue(1), LargeValue(2), "NOT_FOUND"});
}

// The checkpoint takes its files and MANIFEST size when its atomic flush
// installs. After that, a write ("w") goes to the first column family, and a
// flush of the second column family installs a write ("y") that comes after
// "w". That flush is not in the copy: a copy that had "y" without "w" would
// not be the DB at one point in time.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       CheckpointIgnoresFlushAfterAtomicFlush) {
  Options options = GetWalRecoveryOptions();
  ASSERT_FALSE(options.atomic_flush);
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", LargeValue(1)));
  ASSERT_OK(Put(1, "x", LargeValue(2)));

  bool raced = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush",
      [&](void* /*arg*/) {
        if (raced) {
          return;
        }
        raced = true;
        EXPECT_OK(db_->Put(WriteOptions(), handles_[0], "w", LargeValue(3)));
        EXPECT_OK(db_->Put(WriteOptions(), handles_[1], "y", "small"));
        EXPECT_OK(db_->Flush(FlushOptions(), handles_[1]));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir,
                                         /*log_size_for_flush=*/0));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(raced);
  ASSERT_EQ(Get(1, "y"), "small");

  VerifyTwoColumnFamilyCopy(
      checkpoint_options, checkpoint_dir,
      {{0, "a"}, {1, "x"}, {0, "w"}, {1, "y"}},
      {LargeValue(1), LargeValue(2), "NOT_FOUND", "NOT_FOUND"});
}

// If other flush jobs keep taking the memtables of the checkpoint's flush, the
// checkpoint flushes again at most 10 times, then returns Busy and creates no
// copy. The test clears the capture after each flush to act as if that
// happened.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointReturnsBusyAfterTenFlushes) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));

  int flushes = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush", [&](void* arg) {
        ++flushes;
        *static_cast<bool*>(arg) = false;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  Status s = checkpoint->CreateCheckpoint(checkpoint_dir);
  ASSERT_TRUE(s.IsBusy()) << s.ToString();
  ASSERT_EQ(flushes, 10);
  ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());

  // Without the injected loss, the next checkpoint succeeds.
  SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
}

// Another flush job flushes memtables of the checkpoint's atomic flush together
// with a later memtable. The checkpoint must not take the files then: the
// copy would have a later write without an earlier one. The test holds the
// checkpoint's flush job before it picks its memtables (at the sync of closed
// WALs, which runs without the DB mutex and is the first one after the
// checkpoint starts), writes "w1" and then
// "w2" after the memtable switch, and flushes the column family of "w2" in
// another job. The copy must have both or neither.
// - Parameter false: both column families have data at the checkpoint.
// - Parameter true: "other" is empty at the checkpoint, so the atomic flush
//   does not switch it.
class DBBlobDirectWriteCheckpointRaceTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<bool> {};

TEST_P(DBBlobDirectWriteCheckpointRaceTest,
       OtherFlushTakesCheckpointMemtables) {
  const bool other_empty = GetParam();
  Options options = GetWalRecoveryOptions();
  ASSERT_FALSE(options.atomic_flush);
  options.max_background_flushes = 2;
  // The other flush adds a memtable while the checkpoint's memtables are not
  // flushed yet; it must not wait for a write stall.
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", LargeValue(1)));
  if (!other_empty) {
    ASSERT_OK(Put(1, "x", LargeValue(2)));
  }
  // "w1" goes to the column family that the other flush does not flush, and
  // "w2" to the one it flushes.
  const int w1_cf = other_empty ? 0 : 1;
  const int w2_cf = other_empty ? 1 : 0;

  TestEvent release_checkpoint_flush;
  std::atomic<bool> held{false};
  std::atomic<bool> raced{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start", [&](void* /*arg*/) {
        if (!held.exchange(true)) {
          EXPECT_TRUE(release_checkpoint_flush.Wait());
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AtomicFlushMemTables:AfterScheduleFlush", [&](void* /*arg*/) {
        if (raced.exchange(true)) {
          return;
        }
        EXPECT_OK(db_->Put(WriteOptions(), handles_[w1_cf], "w1", "1"));
        EXPECT_OK(db_->Put(WriteOptions(), handles_[w2_cf], "w2", "2"));
        port::Thread flusher([&]() {
          FlushOptions flush_options;
          flush_options.allow_write_stall = true;
          EXPECT_OK(db_->Flush(flush_options, handles_[w2_cf]));
        });
        flusher.join();
        release_checkpoint_flush.Set();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(raced);

  const std::vector<std::string> results = GetFromTwoColumnFamilyCopy(
      checkpoint_options, checkpoint_dir, /*read_only=*/true,
      {{0, "a"}, {w1_cf, "w1"}, {w2_cf, "w2"}});
  ASSERT_EQ(results.size(), 3U) << results[0];
  ASSERT_EQ(results[0], LargeValue(1));
  // Point in time: "w2" was written after "w1", so the copy cannot have "w2"
  // without "w1". The checkpoint flushes again after the race, and that
  // flush includes both.
  ASSERT_TRUE(held);
  ASSERT_EQ(results[1], "1") << "w2=" << results[2];
  ASSERT_EQ(results[2], "2");
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteCheckpointRaceTest,
                        DBBlobDirectWriteCheckpointRaceTest, ::testing::Bool());

// An IngestExternalFile() or DeleteFilesInRange() installs between the
// checkpoint's memtable switch and its capture. A write "b" runs before it, in
// the same window, and is still in a memtable. The copy must not have the
// ingested "c" (or miss the deleted "d") without "b". The test holds the
// checkpoint's flush job at the sync of closed WALs, as
// OtherFlushTakesCheckpointMemtables does. Parameter: false = ingestion, true
// = DeleteFilesInRange().
class DBBlobDirectWriteCheckpointInstallTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<bool> {};

TEST_P(DBBlobDirectWriteCheckpointInstallTest, InstallAfterSwitchRetries) {
  const bool delete_files = GetParam();
  Options options = GetWalRecoveryOptions();
  options.max_write_buffer_number = 4;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  // "d" is in its own file below L0, which DeleteFilesInRange() can delete
  // (it does not delete L0 files).
  ASSERT_OK(Put("d", "d"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  ASSERT_OK(Put("a", LargeValue(1)));

  const std::string sst_path = dbname_ + "_ingest.sst";
  if (!delete_files) {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(sst_path));
    ASSERT_OK(writer.Put("c", "c"));
    ASSERT_OK(writer.Finish());
  }

  TestEvent release_checkpoint_flush;
  std::atomic<bool> held{false};
  std::atomic<bool> raced{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start", [&](void* /*arg*/) {
        if (!held.exchange(true)) {
          EXPECT_TRUE(release_checkpoint_flush.Wait());
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AtomicFlushMemTables:AfterScheduleFlush", [&](void* /*arg*/) {
        if (raced.exchange(true)) {
          return;
        }
        EXPECT_OK(db_->Put(WriteOptions(), "b", "b"));
        if (delete_files) {
          Slice begin("d");
          Slice end("d");
          EXPECT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(),
                                       &begin, &end));
        } else {
          IngestExternalFileOptions ingest_options;
          EXPECT_OK(db_->IngestExternalFile({sst_path}, ingest_options));
        }
        release_checkpoint_flush.Set();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(raced);
  ASSERT_TRUE(held);

  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
  // The checkpoint flushes again after the install, and that flush has "b".
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "b"), "b");
  if (delete_files) {
    ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "d"),
              "NOT_FOUND");
  } else {
    ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "c"), "c");
  }
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteCheckpointInstallTest,
                        DBBlobDirectWriteCheckpointInstallTest,
                        ::testing::Bool());

// A column family drop or create after the checkpoint's capture, while the
// checkpoint thread waits to list the files, must not change the copy: the
// copy is the DB at the capture. So the dropped column family is still in the
// copy, with its files, and the created one is in neither the copied MANIFEST
// nor the copied OPTIONS file. The copy opens with the column families of its
// OPTIONS file and has the dropped column family's value.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ColumnFamilyChangeAfterCapture) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"dropped"}, options);
  ASSERT_OK(Put(1, "x", LargeValue(2)));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put("a", LargeValue(1)));

  ColumnFamilyHandle* created = nullptr;
  std::atomic<bool> changed{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush",
      [&](void* /*arg*/) {
        if (changed.exchange(true)) {
          return;
        }
        EXPECT_OK(db_->DropColumnFamily(handles_[1]));
        EXPECT_OK(db_->CreateColumnFamily(options, "created", &created));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(changed);
  ASSERT_NE(created, nullptr);
  ASSERT_OK(db_->DestroyColumnFamilyHandle(created));

  DBOptions copy_db_options;
  std::vector<ColumnFamilyDescriptor> copy_cfs;
  ConfigOptions config_options;
  config_options.env = env_;
  ASSERT_OK(LoadLatestOptions(config_options, checkpoint_dir, &copy_db_options,
                              &copy_cfs));
  std::vector<std::string> names;
  for (const ColumnFamilyDescriptor& cf : copy_cfs) {
    names.push_back(cf.name);
  }
  ASSERT_EQ(names,
            (std::vector<std::string>{kDefaultColumnFamilyName, "dropped"}));
  copy_db_options.env = env_;
  std::vector<ColumnFamilyHandle*> copy_handles;
  std::unique_ptr<DB> copy;
  ASSERT_OK(DB::OpenForReadOnly(copy_db_options, checkpoint_dir, copy_cfs,
                                &copy_handles, &copy));
  std::string value;
  ASSERT_OK(copy->Get(ReadOptions(), copy_handles[0], "a", &value));
  ASSERT_EQ(value, LargeValue(1));
  ASSERT_OK(copy->Get(ReadOptions(), copy_handles[1], "x", &value));
  ASSERT_EQ(value, LargeValue(2));
  for (ColumnFamilyHandle* handle : copy_handles) {
    ASSERT_OK(copy->DestroyColumnFamilyHandle(handle));
  }
}

// A subset checkpoint generates its own OPTIONS file. It must list the
// captured column families, as the copied MANIFEST does: an included column
// family dropped after the capture is still in the copy, with its files, so
// the copy opens read-write with the column families of its OPTIONS file.
TEST_F(DBBlobDirectWriteWalRecoveryTest, SubsetCheckpointDropAfterCapture) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"inc", "exc"}, options);
  ASSERT_OK(Put(1, "x", LargeValue(2)));
  ASSERT_OK(Flush(1));
  ASSERT_OK(Put(2, "y", "y"));
  ASSERT_OK(Put("a", LargeValue(1)));

  std::atomic<bool> dropped{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush",
      [&](void* /*arg*/) {
        if (!dropped.exchange(true)) {
          EXPECT_OK(db_->DropColumnFamily(handles_[1]));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  std::unique_ptr<CheckpointEngine> engine;
  ASSERT_OK(CheckpointEngine::Open(CheckpointEngineOptions(), &engine));
  CreateCheckpointOptions create_options;
  create_options.column_families = {handles_[1]};
  ASSERT_OK(engine->CreateCheckpoint(db_.get(), checkpoint_dir,
                                     /*sequence_number_ptr=*/nullptr,
                                     create_options));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(dropped);

  DBOptions copy_db_options;
  std::vector<ColumnFamilyDescriptor> copy_cfs;
  ConfigOptions config_options;
  config_options.env = env_;
  ASSERT_OK(LoadLatestOptions(config_options, checkpoint_dir, &copy_db_options,
                              &copy_cfs));
  std::vector<std::string> names;
  for (const ColumnFamilyDescriptor& cf : copy_cfs) {
    names.push_back(cf.name);
  }
  ASSERT_EQ(names, (std::vector<std::string>{kDefaultColumnFamilyName, "inc"}));
  copy_db_options.env = env_;
  std::vector<ColumnFamilyHandle*> copy_handles;
  std::unique_ptr<DB> copy;
  ASSERT_OK(DB::Open(copy_db_options, checkpoint_dir, copy_cfs, &copy_handles,
                     &copy));
  std::string value;
  ASSERT_OK(copy->Get(ReadOptions(), copy_handles[0], "a", &value));
  ASSERT_EQ(value, LargeValue(1));
  ASSERT_OK(copy->Get(ReadOptions(), copy_handles[1], "x", &value));
  ASSERT_EQ(value, LargeValue(2));
  for (ColumnFamilyHandle* handle : copy_handles) {
    ASSERT_OK(copy->DestroyColumnFamilyHandle(handle));
  }
}

// A column family drop between the checkpoint's memtable switch and its
// capture also makes the checkpoint flush again. Otherwise the copy would miss
// the dropped column family while it also misses "b", a write made before the
// drop. The test holds the checkpoint's flush job at the sync of closed WALs,
// as InstallAfterSwitchRetries does.
TEST_F(DBBlobDirectWriteWalRecoveryTest, DropColumnFamilyAfterSwitchRetries) {
  Options options = GetWalRecoveryOptions();
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"dropped"}, options);
  ASSERT_OK(Put("a", LargeValue(1)));

  TestEvent release_checkpoint_flush;
  std::atomic<bool> held{false};
  std::atomic<bool> raced{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start", [&](void* /*arg*/) {
        if (!held.exchange(true)) {
          EXPECT_TRUE(release_checkpoint_flush.Wait());
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AtomicFlushMemTables:AfterScheduleFlush", [&](void* /*arg*/) {
        if (raced.exchange(true)) {
          return;
        }
        EXPECT_OK(db_->Put(WriteOptions(), "b", "b"));
        EXPECT_OK(db_->DropColumnFamily(handles_[1]));
        release_checkpoint_flush.Set();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(raced);
  ASSERT_TRUE(held);

  // The copy is taken after the drop, so it also has "b".
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "b"), "b");
}

// As InstallAfterSwitchRetries, but the checkpoint's flush leads the MANIFEST
// batch that also holds the other change's edit. The flush then installs both
// edits and captures the files before the other thread returns from
// LogAndApply(). The test holds a compaction at its MANIFEST write, so that
// the checkpoint's flush edit and then the other edit queue behind it.
// Parameter: the change (an ingestion, a DeleteFilesInRange(), or a
// CreateColumnFamilyWithImport()).
enum class BatchedChange { kIngest, kDeleteRange, kImport };

class DBBlobDirectWriteCheckpointBatchTest
    : public DBBlobDirectWriteWalRecoveryTest,
      public testing::WithParamInterface<BatchedChange> {};

TEST_P(DBBlobDirectWriteCheckpointBatchTest, InstallInSameManifestBatch) {
  const BatchedChange change = GetParam();
  Options options = GetWalRecoveryOptions();
  options.max_write_buffer_number = 4;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("d", "d"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  // "e" is in an L0 file that the held compaction moves down.
  ASSERT_OK(Put("e", "e"));
  ASSERT_OK(Flush());
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  std::string e_file;
  for (const LiveFileMetaData& meta : live) {
    if (meta.level == 0) {
      e_file = meta.name;
    }
  }
  ASSERT_FALSE(e_file.empty());
  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);

  // Prepare the ingestion now: the prepare writes the MANIFEST to reserve
  // file numbers, so only the commit queues behind the held compaction.
  std::unique_ptr<FileIngestionHandle> ingestion;
  if (change == BatchedChange::kIngest) {
    const std::string sst_path = dbname_ + "_ingest.sst";
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(sst_path));
    ASSERT_OK(writer.Put("c", "c"));
    ASSERT_OK(writer.Finish());
    ASSERT_OK(db_->PrepareFileIngestion(db_->DefaultColumnFamily(), {sst_path},
                                        IngestExternalFileOptions(),
                                        &ingestion));
  }
  // The import source: column family "source" with "i", exported.
  std::unique_ptr<ExportImportFilesMetaData> export_metadata;
  const std::string export_dir = dbname_ + "_export";
  DestroyDir(env_, export_dir).PermitUncheckedError();
  Defer destroy_export(
      [&]() { DestroyDir(env_, export_dir).PermitUncheckedError(); });
  if (change == BatchedChange::kImport) {
    ColumnFamilyHandle* source = nullptr;
    ASSERT_OK(db_->CreateColumnFamily(options, "source", &source));
    ASSERT_OK(db_->Put(WriteOptions(), source, "i", "i"));
    ASSERT_OK(db_->Flush(FlushOptions(), source));
    ExportImportFilesMetaData* raw_metadata = nullptr;
    ASSERT_OK(
        checkpoint->ExportColumnFamily(source, export_dir, &raw_metadata));
    export_metadata.reset(raw_metadata);
    ASSERT_OK(db_->DropColumnFamily(source));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(source));
  }

  // Once armed: the 1st MANIFEST writer (the compaction) is held at its
  // MANIFEST write, and the 2nd writer (the checkpoint's flush) and the 3rd
  // (the other change) queue behind it.
  std::atomic<bool> armed{false};
  TestEvent blocker_held;
  TestEvent release_blocker;
  TestEvent checkpoint_queued;
  TestEvent other_queued;
  TestEvent import_ready;
  TestEvent import_go;
  std::atomic<int> manifest_writes{0};
  std::atomic<int> queued_writers{0};
  // Set right before the other change's LogAndApply() that commits its files.
  std::atomic<bool> other_committing{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void* /*arg*/) { other_committing = true; });
  // The import creates its column family and reserves file numbers (each a
  // MANIFEST write) before this point; it waits here until it may commit.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CreateColumnFamilyWithImport:BeforeInstall", [&](void* /*arg*/) {
        import_ready.Set();
        EXPECT_TRUE(import_go.Wait());
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void* /*arg*/) {
        if (armed && manifest_writes.fetch_add(1) == 0) {
          blocker_held.Set();
          EXPECT_TRUE(release_blocker.Wait());
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void* /*arg*/) {
        if (!armed) {
          return;
        }
        const int n = queued_writers.fetch_add(1);
        if (n == 1) {
          checkpoint_queued.Set();
        } else if (n >= 2 && other_committing) {
          other_queued.Set();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });

  Status other_s;
  ColumnFamilyHandle* imported = nullptr;
  port::Thread import_thread;
  if (change == BatchedChange::kImport) {
    import_thread = port::Thread([&]() {
      other_s = db_->CreateColumnFamilyWithImport(options, "imported",
                                                  ImportColumnFamilyOptions(),
                                                  *export_metadata, &imported);
    });
    ASSERT_TRUE(import_ready.Wait());
  }

  armed = true;
  Status compaction_s;
  port::Thread compaction_thread([&]() {
    compaction_s = db_->CompactFiles(CompactionOptions(), {e_file},
                                     /*output_level=*/1);
  });
  ASSERT_TRUE(blocker_held.Wait());
  ASSERT_OK(Put("a", LargeValue(1)));
  Status checkpoint_s;
  port::Thread checkpoint_thread(
      [&]() { checkpoint_s = checkpoint->CreateCheckpoint(checkpoint_dir); });
  ASSERT_TRUE(checkpoint_queued.Wait());
  // "b" goes to the memtable after the checkpoint's switch.
  ASSERT_OK(Put("b", "b"));
  port::Thread other_thread;
  switch (change) {
    case BatchedChange::kIngest:
      other_thread = port::Thread([&]() {
        other_s = db_->CommitFileIngestionHandle(std::move(ingestion));
      });
      break;
    case BatchedChange::kDeleteRange:
      // DeleteFilesInRange() writes the MANIFEST once.
      other_committing = true;
      other_thread = port::Thread([&]() {
        Slice begin("d");
        Slice end("d");
        other_s = DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(),
                                     &begin, &end);
      });
      break;
    case BatchedChange::kImport:
      // The import's next MANIFEST write commits its files.
      other_committing = true;
      import_go.Set();
      break;
  }
  ASSERT_TRUE(other_queued.Wait());
  release_blocker.Set();
  compaction_thread.join();
  checkpoint_thread.join();
  if (other_thread.joinable()) {
    other_thread.join();
  }
  if (import_thread.joinable()) {
    import_thread.join();
  }
  ASSERT_OK(compaction_s);
  ASSERT_OK(checkpoint_s);
  ASSERT_OK(other_s);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  if (imported != nullptr) {
    ASSERT_OK(db_->DestroyColumnFamilyHandle(imported));
  }

  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
  // The copy has the change from after the switch only together with "b".
  bool has_change = false;
  switch (change) {
    case BatchedChange::kIngest:
      has_change =
          GetFromCheckpoint(checkpoint_options, checkpoint_dir, "c") == "c";
      break;
    case BatchedChange::kDeleteRange:
      has_change = GetFromCheckpoint(checkpoint_options, checkpoint_dir, "d") ==
                   "NOT_FOUND";
      break;
    case BatchedChange::kImport: {
      std::vector<std::string> names;
      ASSERT_OK(
          DB::ListColumnFamilies(checkpoint_options, checkpoint_dir, &names));
      has_change =
          std::find(names.begin(), names.end(), "imported") != names.end();
      break;
    }
  }
  ASSERT_TRUE(has_change);
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "b"), "b");
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWriteCheckpointBatchTest,
                        DBBlobDirectWriteCheckpointBatchTest,
                        ::testing::Values(BatchedChange::kIngest,
                                          BatchedChange::kDeleteRange,
                                          BatchedChange::kImport));

// The checkpoint's forced flush does not wait for a write stall to end, like
// the flushes of error recovery and ingestion. Two L0 files reach
// level0_slowdown_writes_trigger, and the compaction that would remove them is
// held, so one more L0 file would slow writes down. The checkpoint must not
// reach the stall wait in WaitUntilFlushWouldNotStallWrites(). If it does, the
// test releases the compaction so that it does not hang, and fails.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointFlushIgnoresWriteStall) {
  Options options = GetWalRecoveryOptions();
  options.level0_file_num_compaction_trigger = 2;
  options.level0_slowdown_writes_trigger = 2;
  options.level0_stop_writes_trigger = 10;
  DestroyAndReopen(options);

  TestEvent release_compaction;
  std::atomic<bool> stall_wait{false};
  SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0",
      [&](void* /*arg*/) { EXPECT_TRUE(release_compaction.Wait()); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WaitUntilFlushWouldNotStallWrites:StallWait",
      [&](void* /*arg*/) {
        stall_wait = true;
        release_compaction.Set();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Defer clear_sync_points([&]() {
    release_compaction.Set();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_OK(Put("x", "x"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("y", "y"));
  ASSERT_OK(Flush());
  ASSERT_EQ(NumTableFilesAtLevel(0), 2);
  ASSERT_OK(Put("a", LargeValue(1)));

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir,
                                         /*log_size_for_flush=*/UINT64_MAX));
  ASSERT_FALSE(stall_wait);
  release_compaction.Set();
  ASSERT_EQ(GetFromCheckpoint(checkpoint_options, checkpoint_dir, "a"),
            LargeValue(1));
}

// A background error stopped the DB, so no flush can run. When every value is
// already in the files, a checkpoint and a backup still work, as they do
// without blob direct write when no flush is asked for: the files are captured
// although the forced flush returns the background error. When a memtable has
// data, its value is in a blob file that is not in the MANIFEST, so the call
// must return the error and leave no checkpoint.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointAndBackupOfStoppedDB) {
  for (bool unflushed_data : {false, true}) {
    SCOPED_TRACE("unflushed_data=" + std::to_string(unflushed_data));
    Options options = GetWalRecoveryOptions();
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", LargeValue(1)));
    ASSERT_OK(Flush());
    if (unflushed_data) {
      ASSERT_OK(Put("b", LargeValue(2)));
    }
    dbfull()->TEST_SetBGError(IOStatus::IOError("injected background error"),
                              BackgroundErrorReason::kFlush);
    ASSERT_NOK(dbfull()->TEST_GetBGError());

    const std::string checkpoint_dir = dbname_ + "_checkpoint";
    const std::string backup_dir = dbname_ + "_backup";
    const std::string restore_dir = dbname_ + "_restore";
    Options copy_options = options;
    copy_options.env = env_;
    ASSERT_OK(DestroyDB(checkpoint_dir, copy_options));
    Defer destroy_copies([&]() {
      EXPECT_OK(DestroyDB(checkpoint_dir, copy_options));
      EXPECT_OK(DestroyDB(restore_dir, copy_options));
      DestroyDir(env_, backup_dir).PermitUncheckedError();
    });
    Checkpoint* raw_checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
    std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
    const Status checkpoint_s = checkpoint->CreateCheckpoint(
        checkpoint_dir,
        /*log_size_for_flush=*/std::numeric_limits<uint64_t>::max());

    BackupEngineOptions backup_options(backup_dir, env_);
    backup_options.destroy_old_data = true;
    BackupEngine* raw_backup_engine = nullptr;
    ASSERT_OK(BackupEngine::Open(env_, backup_options, &raw_backup_engine));
    std::unique_ptr<BackupEngine> backup_engine(raw_backup_engine);
    const Status backup_s = backup_engine->CreateNewBackup(
        db_.get(), /*flush_before_backup=*/false);

    if (unflushed_data) {
      ASSERT_TRUE(checkpoint_s.IsIOError()) << checkpoint_s.ToString();
      ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());
      ASSERT_TRUE(backup_s.IsIOError()) << backup_s.ToString();
    } else {
      ASSERT_OK(checkpoint_s);
      ASSERT_EQ(GetFromCheckpoint(copy_options, checkpoint_dir, "a"),
                LargeValue(1));
      ASSERT_OK(backup_s);
      ASSERT_OK(
          backup_engine->RestoreDBFromLatestBackup(restore_dir, restore_dir));
      ASSERT_EQ(GetFromCheckpoint(copy_options, restore_dir, "a"),
                LargeValue(1));
    }
  }
}

// A LiveFilesPinRequest keeps the files that GetLiveFilesStorageInfo() lists.
// With blob direct write, the listed files come from the Version captured at
// the checkpoint's flush, which can be older than the current Version. The
// test compacts the captured table files away after the capture, before the
// listing, so only the pin keeps them on disk after the call returns.
TEST_F(DBBlobDirectWriteWalRecoveryTest, PinRequestHoldsCapturedFiles) {
  Options options = GetWalRecoveryOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", LargeValue(1)));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", LargeValue(2)));

  bool compacted = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush",
      [&](void* /*arg*/) {
        if (compacted) {
          return;
        }
        compacted = true;
        CompactRangeOptions cro;
        cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
        ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  LiveFilesStorageInfoOptions opts;
  opts.wal_size_for_flush = std::numeric_limits<uint64_t>::max();
  std::vector<LiveFileStorageInfo> infos;
  Cleanable pin;
  std::set<std::string> pinned_paths;
  {
    LiveFilesPinRequest pin_request(&pin);
    ASSERT_OK(db_->GetLiveFilesStorageInfo(opts, &infos));
    ASSERT_TRUE(pin_request.pinned());
    pinned_paths = std::set<std::string>(pin_request.pinned_files().begin(),
                                         pin_request.pinned_files().end());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(compacted);

  std::set<std::string> listed_paths;
  for (const LiveFileStorageInfo& info : infos) {
    if (info.file_type == kTableFile || info.file_type == kBlobFile) {
      listed_paths.insert(info.directory + "/" + info.relative_filename);
    }
  }
  ASSERT_EQ(pinned_paths, listed_paths);
  // The two flushes wrote two table files, which the compaction replaced.
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  for (const LiveFileMetaData& meta : live) {
    if (meta.file_type == kTableFile) {
      ASSERT_EQ(
          pinned_paths.count(meta.directory + "/" + meta.relative_filename),
          0U);
    }
  }
  // A purge would delete the compacted files without the pin.
  ASSERT_OK(Put("c", "c"));
  ASSERT_OK(Flush());
  dbfull()->TEST_DeleteObsoleteFiles();
  for (const std::string& path : pinned_paths) {
    ASSERT_OK(env_->FileExists(path)) << path;
  }
  pin.Reset();
  Close();
}

// With nothing in the memtables, the checkpoint's flush has nothing to flush
// and installs no result. The files are then captured while the flush holds
// the write thread, and the copy has every value.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       CheckpointWithEmptyMemtablesAndBlobDirectWrite) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "a", LargeValue(1)));
  ASSERT_OK(Put(1, "x", LargeValue(2)));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Flush(1));

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Options checkpoint_options = options;
  checkpoint_options.env = env_;
  ASSERT_OK(DestroyDB(checkpoint_dir, checkpoint_options));
  Defer destroy_checkpoint(
      [&]() { EXPECT_OK(DestroyDB(checkpoint_dir, checkpoint_options)); });
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir,
                                         /*log_size_for_flush=*/0));
  VerifyTwoColumnFamilyCopy(checkpoint_options, checkpoint_dir,
                            {{0, "a"}, {1, "x"}},
                            {LargeValue(1), LargeValue(2)});
}

// WAL tracking expects WALs that a blob direct write copy does not have, so a
// checkpoint and a backup return NotSupported with track_and_verify_wals or
// track_and_verify_wals_in_manifest, and the message names the option.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CheckpointAndBackupRejectWalTracking) {
  for (bool in_manifest : {false, true}) {
    const std::string option_name = in_manifest
                                        ? "track_and_verify_wals_in_manifest"
                                        : "track_and_verify_wals";
    SCOPED_TRACE(option_name);
    Options options = GetWalRecoveryOptions();
    options.track_and_verify_wals = !in_manifest;
    options.track_and_verify_wals_in_manifest = in_manifest;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", LargeValue(1)));

    const std::string checkpoint_dir = dbname_ + "_checkpoint";
    ASSERT_OK(DestroyDB(checkpoint_dir, options));
    Checkpoint* raw_checkpoint = nullptr;
    ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
    std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
    Status s = checkpoint->CreateCheckpoint(checkpoint_dir);
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_NE(s.ToString().find(option_name + " yet"), std::string::npos)
        << s.ToString();
    ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());

    const std::string backup_dir = dbname_ + "_backup";
    ASSERT_OK(DestroyDir(env_, backup_dir));
    BackupEngine* raw_backup_engine = nullptr;
    ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(backup_dir),
                                 &raw_backup_engine));
    std::unique_ptr<BackupEngine> backup_engine(raw_backup_engine);
    s = backup_engine->CreateNewBackup(CreateBackupOptions(), db_.get());
    ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
    ASSERT_NE(s.ToString().find(option_name + " yet"), std::string::npos)
        << s.ToString();
    backup_engine.reset();
    ASSERT_OK(DestroyDir(env_, backup_dir));
  }
}

// A crash with the WAL off leaves a footer-less blob file that no WAL record
// refers to, and the next open has no WAL to replay. The open still moves the
// next file number past that file (MaybeUpdateNextFileNumber()), so the files
// it creates get larger numbers, and the purge deletes the leftover file. The
// test gives the leftover file a number above every number in the MANIFEST,
// as if the crashed session allocated it after its last MANIFEST write. A
// blob file does not store its own number, so a rename is enough.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       LeftoverBlobFileWithoutWalIsDeletedAndNumberNotReused) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  WriteOptions no_wal;
  no_wal.disableWAL = true;
  ASSERT_OK(db_->Put(no_wal, "a", LargeValue(1)));
  const std::set<uint64_t> leftover = UnregisteredBlobFiles();
  ASSERT_EQ(leftover.size(), 1U);
  const uint64_t leftover_number =
      dbfull()->GetVersionSet()->current_next_file_number() + 100;
  SimulateProcessCrash();
  ASSERT_OK(env_->RenameFile(BlobFileName(dbname_, *leftover.begin()),
                             BlobFileName(dbname_, leftover_number)));

  // The WAL files hold no records. Delete them, so that the next open has no
  // WAL to replay.
  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  for (const auto& file : files) {
    uint64_t number = 0;
    FileType type = kTableFile;
    if (ParseFileName(file, &number, &type) && type == kWalFile) {
      ASSERT_OK(env_->DeleteFile(dbname_ + "/" + file));
    }
  }

  Reopen(options);
  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_OK(Put("b", LargeValue(2)));
  ASSERT_OK(Flush());
  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  ASSERT_FALSE(live_files.empty());
  for (const auto& meta : live_files) {
    ASSERT_GT(meta.file_number, leftover_number);
  }
  for (uint64_t number : BlobFilesOnDisk()) {
    if (number != leftover_number) {
      ASSERT_GT(number, leftover_number);
    }
  }
  dbfull()->TEST_DeleteObsoleteFiles();
  ASSERT_EQ(BlobFilesOnDisk().count(leftover_number), 0U);
  ASSERT_EQ(Get("b"), LargeValue(2));
}

// The values come back even if the next open turns blob direct write off, or
// turns blob files off. With a separate WAL directory, recovery must still
// list the DB directory to find the unregistered blob file.
TEST_F(DBBlobDirectWriteWalRecoveryTest, ReopenWithoutBlobDirectWrite) {
  for (bool separate_wal_dir : {false, true}) {
    for (bool enable_blob_files : {true, false}) {
      SCOPED_TRACE("separate_wal_dir=" + std::to_string(separate_wal_dir) +
                   " enable_blob_files=" + std::to_string(enable_blob_files));
      Options options = GetWalRecoveryOptions();
      if (separate_wal_dir) {
        options.wal_dir = alternative_wal_dir_;
      }
      DestroyAndReopen(options);
      ASSERT_OK(Put("a", LargeValue(1)));
      ASSERT_EQ(UnregisteredBlobFiles().size(), 1U);
      SimulateProcessCrash();

      options.enable_blob_direct_write = false;
      options.enable_blob_files = enable_blob_files;
      Reopen(options);
      ASSERT_EQ(Get("a"), LargeValue(1));
      Reopen(options);
      ASSERT_EQ(Get("a"), LargeValue(1));
      Close();
    }
  }
}

// Like DBBlobDirectWriteWalRecoveryTest, but the file system keeps unsynced
// data in memory, so SimulatePowerLoss() drops it.
class DBBlobDirectWriteWalRecoveryPowerLossTest
    : public DBBlobDirectWriteWalRecoveryTest {
 protected:
  DBBlobDirectWriteWalRecoveryPowerLossTest() {
    fault_fs_->SetInjectUnsyncedDataLoss(true);
  }
};

// After a power loss, synced writes come back and unsynced ones are lost, but
// the DB opens and every recovered key is readable.
TEST_F(DBBlobDirectWriteWalRecoveryPowerLossTest, PowerLossKeepsSyncedWrites) {
  Options options = GetWalRecoveryOptions();
  options.blob_direct_write_partitions = 4;
  DestroyAndReopen(options);

  WriteOptions sync_write;
  sync_write.sync = true;
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(db_->Put(i % 5 == 0 ? sync_write : WriteOptions(), Key(i),
                       LargeValue(i)));
  }
  SimulatePowerLoss();

  Reopen(options);
  // Point-in-time recovery keeps a prefix of the writes that includes every
  // synced write.
  bool lost = false;
  for (int i = 0; i < 20; ++i) {
    std::string value = Get(Key(i));
    if (value == "NOT_FOUND") {
      lost = true;
    } else {
      ASSERT_FALSE(lost) << "key " << i << " survived after a lost key";
      ASSERT_EQ(value, LargeValue(i));
    }
    if (i <= 15 && i % 5 == 0) {
      ASSERT_FALSE(lost) << i;
    }
  }
  // No write after key 15 was synced, so the power loss dropped the last
  // keys.
  ASSERT_TRUE(lost);
  AssertDefaultColumnFamilyScanOk();
  Reopen(options);
  AssertDefaultColumnFamilyScanOk();
}

// A batch with per-key checksums whose large value changed after the Put():
// the transform must not write the changed value into a blob file with new
// checksums. It verifies the original checksums first and fails the write
// with Corruption, and nothing of the batch is written.
TEST_F(DBBlobDirectWriteWalRecoveryTest, CorruptedProtectedBatchIsRejected) {
  DestroyAndReopen(GetWalRecoveryOptions());
  WriteBatch batch(/*reserved_bytes=*/0, /*max_bytes=*/0,
                   /*protection_bytes_per_key=*/8, /*default_cf_ts_sz=*/0);
  ASSERT_OK(batch.Put("key", LargeValue(1)));
  // Flip the last byte of the batch, which is the last byte of the value.
  std::string* rep = const_cast<std::string*>(&batch.Data());
  rep->back() ^= 1;
  Status s = db_->Write(WriteOptions(), &batch);
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  ASSERT_EQ(Get("key"), "NOT_FOUND");
}

// A WAL write group can merge a transformed batch (large value) with a batch
// that has only small values. Both batches carry protection info, and both
// writes come back after a crash.
TEST_F(DBBlobDirectWriteWalRecoveryTest, WriteGroupMixesProtectedBatches) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);

  WriteOptions write_options;
  write_options.protection_bytes_per_key = 8;
  TestEvent follower_joined;
  port::Thread follower_thread;
  SyncPoint::GetInstance()->SetCallBack(
      "WriteThread::JoinBatchGroup:Wait2", [&](void* /*arg_leader*/) {
        SyncPoint::GetInstance()->SetCallBack(
            "WriteThread::JoinBatchGroup:Wait", [&](void* /*arg_follower*/) {
              SyncPoint::GetInstance()->DisableProcessing();
              follower_joined.Set();
            });
        follower_thread = port::Thread(
            [&]() { ASSERT_OK(db_->Put(write_options, "small", "s")); });
        // The leader waits until the follower is in its write group.
        ASSERT_TRUE(follower_joined.Wait());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->Put(write_options, "large", LargeValue(1)));
  follower_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  SimulateProcessCrash();
  Reopen(options);
  ASSERT_EQ(Get("large"), LargeValue(1));
  ASSERT_EQ(Get("small"), "s");
}

// A 2PC transaction with a large value is committed, then the process
// crashes. Recovery must bring the value back as committed, and must not
// rebuild the transaction as a prepared one.
TEST_F(DBBlobDirectWriteWalRecoveryTest, TwoPhaseCommit) {
  Options options = GetWalRecoveryOptions();
  Destroy(options);
  const TransactionDBOptions txn_db_options;
  auto open_txn_db = [&]() {
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_db_options, dbname_, &txn_db));
    db_.reset(txn_db);
  };
  ASSERT_NO_FATAL_FAILURE(open_txn_db());
  auto* txn_db = static_cast<TransactionDB*>(db_.get());
  std::unique_ptr<Transaction> txn(txn_db->BeginTransaction(WriteOptions()));
  ASSERT_OK(txn->SetName("xid"));
  ASSERT_OK(txn->Put("key", LargeValue(1)));
  ASSERT_OK(txn->Prepare());
  ASSERT_OK(txn->Commit());
  txn.reset();
  SimulateProcessCrash();

  for (int i = 0; i < 2; ++i) {
    ASSERT_NO_FATAL_FAILURE(open_txn_db());
    txn_db = static_cast<TransactionDB*>(db_.get());
    std::vector<Transaction*> prepared;
    txn_db->GetAllPreparedTransactions(&prepared);
    ASSERT_TRUE(prepared.empty());
    ASSERT_EQ(Get("key"), LargeValue(1));
    Close();
  }
}

// The next open after a crash turns on user-defined timestamps that only the
// memtable keeps (persist_user_defined_timestamps=false), and turns blob direct
// write off, as timestamps require. Replay adds the minimum timestamp to every
// key. Recovery must read each value of an unregistered blob file with the key
// as it was written, because the blob file stores that key with the value.
TEST_F(DBBlobDirectWriteWalRecoveryTest,
       TurnOnMemtableOnlyTimestampsAfterCrash) {
  Options options = GetWalRecoveryOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("key1", LargeValue(1)));
  ASSERT_OK(Put("key2", LargeValue(2)));
  SimulateProcessCrash();

  options.enable_blob_direct_write = false;
  options.comparator = BytewiseComparatorWithU64Ts();
  options.persist_user_defined_timestamps = false;
  options.allow_concurrent_memtable_write = false;
  Reopen(options);
  ReadOptions read_options;
  const Slice read_ts = MaxU64Ts();
  read_options.timestamp = &read_ts;
  for (int i = 1; i <= 2; ++i) {
    std::string value;
    ASSERT_OK(db_->Get(read_options, "key" + std::to_string(i), &value));
    ASSERT_EQ(LargeValue(i), value);
  }
}

// In a WriteCommitted TransactionDB, the prepare of a transaction and a
// direct write of another writer join one write group, so one WAL record
// holds the prepare section and then a BlobIndex. After a crash, recovery
// rewrites the BlobIndex to a raw value and keeps the prepare markers, so the
// open succeeds, the transaction comes back as prepared, and the other write
// is present.
TEST_F(DBBlobDirectWriteWalRecoveryTest, WriteGroupMixesPrepareAndDirectWrite) {
  Options options = GetWalRecoveryOptions();
  Destroy(options);
  const TransactionDBOptions txn_db_options;
  auto open_txn_db = [&]() {
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(TransactionDB::Open(options, txn_db_options, dbname_, &txn_db));
    db_.reset(txn_db);
  };
  ASSERT_NO_FATAL_FAILURE(open_txn_db());
  auto* txn_db = static_cast<TransactionDB*>(db_.get());
  std::unique_ptr<Transaction> txn(txn_db->BeginTransaction(WriteOptions()));
  ASSERT_OK(txn->SetName("xid"));
  ASSERT_OK(txn->Put("in_txn", "t"));

  // The prepare leads the write group. Its follower writes a large value.
  TestEvent follower_joined;
  port::Thread follower_thread;
  SyncPoint::GetInstance()->SetCallBack(
      "WriteThread::JoinBatchGroup:Wait2", [&](void* /*arg_leader*/) {
        SyncPoint::GetInstance()->SetCallBack(
            "WriteThread::JoinBatchGroup:Wait", [&](void* /*arg_follower*/) {
              SyncPoint::GetInstance()->DisableProcessing();
              follower_joined.Set();
            });
        follower_thread = port::Thread([&]() {
          ASSERT_OK(txn_db->Put(WriteOptions(), "large", LargeValue(1)));
        });
        ASSERT_TRUE(follower_joined.Wait());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(txn->Prepare());
  follower_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  txn.reset();
  SimulateProcessCrash();

  ASSERT_NO_FATAL_FAILURE(open_txn_db());
  txn_db = static_cast<TransactionDB*>(db_.get());
  ASSERT_EQ(Get("large"), LargeValue(1));
  std::vector<Transaction*> prepared;
  txn_db->GetAllPreparedTransactions(&prepared);
  ASSERT_EQ(1U, prepared.size());
  std::unique_ptr<Transaction> recovered(prepared[0]);
  ASSERT_EQ("xid", recovered->GetName());
  ASSERT_OK(recovered->Commit());
  recovered.reset();
  ASSERT_EQ(Get("in_txn"), "t");
  Close();
}

// Blob direct write with a non-default first path for the column family:
// cf_paths={alt} (GetParam() is true) or db_paths={alt} (false). Its blob
// files must be written, synced, read and purged in that directory.
// Checkpoints stay unsupported for such a DB.
class DBBlobDirectWritePathTest : public DBBlobDirectWritePowerLossTest,
                                  public testing::WithParamInterface<bool> {
 protected:
  // Only a power-loss test needs the fault injection file system.
  Options GetPathOptions(bool power_loss = false) {
    Options options =
        power_loss ? GetPowerLossOptions() : GetDirectWriteOptions();
    alt_dir_ = dbname_ + "_blob_path";
    // DestroyDB() does not clean this directory, so remove the files that an
    // earlier test left there.
    DestroyDir(env_, alt_dir_).PermitUncheckedError();
    if (GetParam()) {
      options.cf_paths = {{alt_dir_, std::numeric_limits<uint64_t>::max()}};
    } else {
      options.db_paths = {{alt_dir_, std::numeric_limits<uint64_t>::max()}};
    }
    return options;
  }

  std::set<uint64_t> BlobFilesIn(const std::string& dir) {
    std::vector<std::string> files;
    EXPECT_OK(env_->GetChildren(dir, &files));
    std::set<uint64_t> result;
    for (const auto& file : files) {
      uint64_t number = 0;
      FileType type = kWalFile;
      if (ParseFileName(file, &number, &type) && type == kBlobFile) {
        result.insert(number);
      }
    }
    return result;
  }

  // Checks "key" and "entity" with Get(), MultiGet(), GetEntity() and an
  // iterator.
  void VerifyValues(DB* db, const std::string& value,
                    const WideColumns& columns) {
    std::string result;
    ASSERT_OK(db->Get(ReadOptions(), "key", &result));
    ASSERT_EQ(result, value);
    std::vector<std::string> keys{"key"};
    std::vector<Slice> key_slices(keys.begin(), keys.end());
    std::vector<std::string> values;
    std::vector<Status> statuses =
        db->MultiGet(ReadOptions(), key_slices, &values);
    ASSERT_OK(statuses[0]);
    ASSERT_EQ(values[0], value);
    PinnableWideColumns entity;
    ASSERT_OK(db->GetEntity(ReadOptions(), db->DefaultColumnFamily(), "entity",
                            &entity));
    ASSERT_EQ(entity.columns(), columns);
    std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
    iter->Seek("key");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->value(), value);
    ASSERT_OK(iter->status());
  }

  std::string alt_dir_;
};

TEST_P(DBBlobDirectWritePathTest, ReadsFromFirstPath) {
  Options options = GetPathOptions();
  DestroyAndReopen(options);
  const std::string value(200, 'v');
  const std::string column_value(200, 'c');
  const WideColumns columns{{kDefaultWideColumnName, column_value},
                            {"small", "s"}};
  ASSERT_OK(Put("key", value));
  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), "entity",
                           columns));
  VerifyValues(db_.get(), value, columns);
  ASSERT_FALSE(BlobFilesIn(alt_dir_).empty());
  ASSERT_TRUE(BlobFilesIn(dbname_).empty());

  ASSERT_OK(Flush());
  VerifyValues(db_.get(), value, columns);
  Reopen(options);
  VerifyValues(db_.get(), value, columns);
  ASSERT_TRUE(BlobFilesIn(dbname_).empty());
}

// A sync write syncs the blob file and the directory entry in alt, so both
// survive a power loss.
TEST_P(DBBlobDirectWritePathTest, SyncWriteSurvivesPowerLoss) {
  Options options = GetPathOptions(/*power_loss=*/true);
  DestroyAndReopen(options);
  const std::string value(200, 'v');
  WriteOptions sync_write;
  sync_write.sync = true;
  ASSERT_OK(db_->Put(sync_write, "key", value));
  SimulatePowerLoss();

  Reopen(options);
  ASSERT_EQ(Get("key"), value);
}

// The blob files of a dropped column family are obsolete. The purge must find
// and delete them in alt.
TEST_P(DBBlobDirectWritePathTest, ObsoleteBlobFilesArePurged) {
  Options options = GetPathOptions();
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "key", std::string(200, 'v')));
  ASSERT_OK(Flush(1));
  const std::set<uint64_t> dropped_files = BlobFilesIn(alt_dir_);
  ASSERT_FALSE(dropped_files.empty());

  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
  handles_.resize(1);
  dbfull()->TEST_DeleteObsoleteFiles();
  for (uint64_t file_number : dropped_files) {
    ASSERT_EQ(BlobFilesIn(alt_dir_).count(file_number), 0U) << file_number;
  }
}

// Checkpoints do not support db_paths or cf_paths, also with blob direct
// write.
TEST_P(DBBlobDirectWritePathTest, CheckpointIsNotSupported) {
  Options options = GetPathOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put("key", std::string(200, 'v')));

  const std::string checkpoint_dir = dbname_ + "_checkpoint";
  Checkpoint* raw_checkpoint = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &raw_checkpoint));
  std::unique_ptr<Checkpoint> checkpoint(raw_checkpoint);
  Status s = checkpoint->CreateCheckpoint(checkpoint_dir,
                                          /*log_size_for_flush=*/0);
  ASSERT_TRUE(s.IsNotSupported()) << s.ToString();
}

INSTANTIATE_TEST_CASE_P(DBBlobDirectWritePathTest, DBBlobDirectWritePathTest,
                        ::testing::Bool());

class DBBlobDirectWriteWithTimestampTest : public DBBasicTestWithTimestampBase {
 protected:
  DBBlobDirectWriteWithTimestampTest()
      : DBBasicTestWithTimestampBase(
            "db_blob_direct_write_with_timestamp_test") {}
};

TEST_F(DBBlobDirectWriteWithTimestampTest,
       DirectWriteRejectsUserDefinedTimestamps) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_direct_write = true;
  options.allow_concurrent_memtable_write = false;
  options.min_blob_size = 32;
  const size_t kTimestampSize = Timestamp(0, 0).size();
  TestComparator test_cmp(kTimestampSize);
  options.comparator = &test_cmp;

  ASSERT_TRUE(TryReopen(options).IsNotSupported());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
