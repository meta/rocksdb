//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <utility>

#include "db/db_test_util.h"
#include "db/snapshot_impl.h"
#include "db/version_edit.h"
#include "file/filename.h"
#include "port/port.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/lazy_wide_columns.h"
#include "rocksdb/options.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/optimistic_transaction_db.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "test_util/mock_time_env.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/defer.h"
#include "util/file_checksum_helper.h"
#include "util/random.h"
#include "utilities/fault_injection_env.h"

#if USE_COROUTINES
#include "folly/coro/BlockingWait.h"
#endif  // USE_COROUTINES

namespace ROCKSDB_NAMESPACE {

class ExternalSSTFileBasicTest : public DBTestBase,
                                 public ::testing::WithParamInterface<bool> {
 public:
  ExternalSSTFileBasicTest()
      : DBTestBase("external_sst_file_basic_test", /*env_do_fsync=*/true) {
    sst_files_dir_ = dbname_ + "_sst_files/";
    fault_injection_test_env_.reset(new FaultInjectionTestEnv(env_));
    DestroyAndRecreateExternalSSTFilesDir();

    // Check if the Env supports RandomRWFile
    std::string file_path = sst_files_dir_ + "test_random_rw_file";
    std::unique_ptr<WritableFile> wfile;
    assert(env_->NewWritableFile(file_path, &wfile, EnvOptions()).ok());
    wfile.reset();
    std::unique_ptr<RandomRWFile> rwfile;
    Status s = env_->NewRandomRWFile(file_path, &rwfile, EnvOptions());
    if (s.IsNotSupported()) {
      random_rwfile_supported_ = false;
    } else {
      EXPECT_OK(s);
      random_rwfile_supported_ = true;
    }
    rwfile.reset();
    EXPECT_OK(env_->DeleteFile(file_path));
  }

  void DestroyAndRecreateExternalSSTFilesDir() {
    ASSERT_OK(DestroyDir(env_, sst_files_dir_));
    ASSERT_OK(env_->CreateDir(sst_files_dir_));
  }

  Status DeprecatedAddFile(const std::vector<std::string>& files,
                           bool move_files = false,
                           bool skip_snapshot_check = false) {
    IngestExternalFileOptions opts;
    opts.move_files = move_files;
    opts.snapshot_consistency = !skip_snapshot_check;
    opts.allow_global_seqno = false;
    opts.allow_blocking_flush = false;
    return db_->IngestExternalFile(files, opts);
  }

  Status AddFileWithFileChecksum(
      const std::vector<std::string>& files,
      const std::vector<std::string>& files_checksums,
      const std::vector<std::string>& files_checksum_func_names,
      bool verify_file_checksum = true, bool move_files = false,
      bool skip_snapshot_check = false, bool allow_global_seqno = false) {
    IngestExternalFileOptions opts;
    opts.move_files = move_files;
    opts.snapshot_consistency = !skip_snapshot_check;
    opts.allow_global_seqno = allow_global_seqno;
    opts.allow_blocking_flush = false;
    opts.verify_file_checksum = verify_file_checksum;

    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = files;
    arg.options = opts;
    arg.files_checksums = files_checksums;
    arg.files_checksum_func_names = files_checksum_func_names;
    return db_->IngestExternalFiles({arg});
  }

  Status GenerateAndAddExternalFile(
      const Options& options, std::vector<int> keys,
      const std::vector<ValueType>& value_types,
      std::vector<std::pair<int, int>> range_deletions, int file_id,
      bool verify_checksums_before_ingest,
      std::map<std::string, std::string>* true_data) {
    assert(value_types.size() == 1 || keys.size() == value_types.size());
    std::string file_path = sst_files_dir_ + std::to_string(file_id);
    SstFileWriter sst_file_writer(EnvOptions(), options);

    Status s = sst_file_writer.Open(file_path);
    if (!s.ok()) {
      return s;
    }
    for (size_t i = 0; i < range_deletions.size(); i++) {
      // Account for the effect of range deletions on true_data before
      // all point operators, even though sst_file_writer.DeleteRange
      // must be called before other sst_file_writer methods. This is
      // because point writes take precedence over range deletions
      // in the same ingested sst. This precedence is part of
      // `SstFileWriter::DeleteRange()`'s API contract.
      std::string start_key = Key(range_deletions[i].first);
      std::string end_key = Key(range_deletions[i].second);
      s = sst_file_writer.DeleteRange(start_key, end_key);
      if (!s.ok()) {
        sst_file_writer.Finish();
        return s;
      }
      auto start_key_it = true_data->find(start_key);
      if (start_key_it == true_data->end()) {
        start_key_it = true_data->upper_bound(start_key);
      }
      auto end_key_it = true_data->find(end_key);
      if (end_key_it == true_data->end()) {
        end_key_it = true_data->upper_bound(end_key);
      }
      true_data->erase(start_key_it, end_key_it);
    }
    for (size_t i = 0; i < keys.size(); i++) {
      std::string key = Key(keys[i]);
      std::string value = Key(keys[i]) + std::to_string(file_id);
      ValueType value_type =
          (value_types.size() == 1 ? value_types[0] : value_types[i]);
      if (value_type == ValueType::kTypeValue) {
        s = sst_file_writer.Put(key, value);
        (*true_data)[key] = value;
      } else if (value_type == ValueType::kTypeMerge) {
        s = sst_file_writer.Merge(key, value);
        // we only use TestPutOperator in this test
        (*true_data)[key] = value;
      } else if (value_type == ValueType::kTypeDeletion) {
        s = sst_file_writer.Delete(key);
        true_data->erase(key);
      } else {
        return Status::InvalidArgument("Value type is not supported");
      }
      if (!s.ok()) {
        sst_file_writer.Finish();
        return s;
      }
    }
    s = sst_file_writer.Finish();

    if (s.ok()) {
      IngestExternalFileOptions ifo;
      ifo.allow_global_seqno = true;
      ifo.verify_checksums_before_ingest = verify_checksums_before_ingest;
      s = db_->IngestExternalFile({file_path}, ifo);
    }
    return s;
  }

  Status GenerateAndAddExternalFile(
      const Options& options, std::vector<int> keys,
      const std::vector<ValueType>& value_types, int file_id,
      bool verify_checksums_before_ingest,
      std::map<std::string, std::string>* true_data) {
    return GenerateAndAddExternalFile(options, std::move(keys), value_types, {},
                                      file_id, verify_checksums_before_ingest,
                                      true_data);
  }

  Status GenerateAndAddExternalFile(
      const Options& options, std::vector<int> keys, const ValueType value_type,
      int file_id, bool verify_checksums_before_ingest,
      std::map<std::string, std::string>* true_data) {
    return GenerateAndAddExternalFile(
        options, std::move(keys), std::vector<ValueType>(1, value_type),
        file_id, verify_checksums_before_ingest, true_data);
  }

  void VerifyInputFilesInternalStatsForOutputLevel(
      int output_level, int num_input_files_in_non_output_levels,
      int num_input_files_in_output_level,
      int num_filtered_input_files_in_non_output_levels,
      int num_filtered_input_files_in_output_level,
      uint64_t bytes_skipped_non_output_levels,
      uint64_t bytes_skipped_output_level) {
    ColumnFamilyHandleImpl* cfh =
        static_cast<ColumnFamilyHandleImpl*>(dbfull()->DefaultColumnFamily());
    ColumnFamilyData* cfd = cfh->cfd();
    const InternalStats* internal_stats_ptr = cfd->internal_stats();
    const std::vector<InternalStats::CompactionStats>& comp_stats =
        internal_stats_ptr->TEST_GetCompactionStats();

    EXPECT_EQ(num_input_files_in_non_output_levels,
              comp_stats[output_level].num_input_files_in_non_output_levels);
    EXPECT_EQ(num_input_files_in_output_level,
              comp_stats[output_level].num_input_files_in_output_level);
    EXPECT_EQ(
        num_filtered_input_files_in_non_output_levels,
        comp_stats[output_level].num_filtered_input_files_in_non_output_levels);
    EXPECT_EQ(
        num_filtered_input_files_in_output_level,
        comp_stats[output_level].num_filtered_input_files_in_output_level);
    EXPECT_EQ(bytes_skipped_non_output_levels,
              comp_stats[output_level].bytes_skipped_non_output_levels);
    EXPECT_EQ(bytes_skipped_output_level,
              comp_stats[output_level].bytes_skipped_output_level);
  }

  ~ExternalSSTFileBasicTest() override {
    DestroyDir(env_, sst_files_dir_).PermitUncheckedError();
  }

 protected:
  std::string sst_files_dir_;
  std::unique_ptr<FaultInjectionTestEnv> fault_injection_test_env_;
  bool random_rwfile_supported_;
};

TEST_F(ExternalSSTFileBasicTest, ReopenWithoutFinishIsRejected) {
  Options options = CurrentOptions();
  SstFileWriter sst_file_writer(EnvOptions(), options);

  ASSERT_OK(sst_file_writer.Open(sst_files_dir_ + "reopen1.sst"));
  ASSERT_OK(sst_file_writer.Put(Key(0), "val"));

  // Re-opening would drop a TableBuilder that has had neither Finish() nor
  // Abandon() called on it.
  ASSERT_TRUE(
      sst_file_writer.Open(sst_files_dir_ + "reopen2.sst").IsInvalidArgument());

  // The first file is still the open one and can still be finished.
  ExternalSstFileInfo file_info;
  ASSERT_OK(sst_file_writer.Finish(&file_info));
  ASSERT_EQ(file_info.num_entries, 1);
}

TEST_F(ExternalSSTFileBasicTest, Basic) {
  Options options = CurrentOptions();

  SstFileWriter sst_file_writer(EnvOptions(), options);

  // Current file size should be 0 after sst_file_writer init and before open a
  // file.
  ASSERT_EQ(sst_file_writer.FileSize(), 0);

  // file1.sst (0 => 99)
  std::string file1 = sst_files_dir_ + "file1.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  for (int k = 0; k < 100; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file1_info;
  Status s = sst_file_writer.Finish(&file1_info);
  ASSERT_OK(s) << s.ToString();

  // Current file size should be non-zero after success write.
  ASSERT_GT(sst_file_writer.FileSize(), 0);

  ASSERT_EQ(file1_info.file_path, file1);
  ASSERT_EQ(file1_info.num_entries, 100);
  ASSERT_EQ(file1_info.smallest_key, Key(0));
  ASSERT_EQ(file1_info.largest_key, Key(99));
  ASSERT_EQ(file1_info.num_range_del_entries, 0);
  ASSERT_EQ(file1_info.smallest_range_del_key, "");
  ASSERT_EQ(file1_info.largest_range_del_key, "");
  ASSERT_EQ(file1_info.file_checksum, kUnknownFileChecksum);
  ASSERT_EQ(file1_info.file_checksum_func_name, kUnknownFileChecksumFuncName);
  // sst_file_writer already finished, cannot add this value
  s = sst_file_writer.Put(Key(100), "bad_val");
  ASSERT_NOK(s) << s.ToString();
  s = sst_file_writer.DeleteRange(Key(100), Key(200));
  ASSERT_NOK(s) << s.ToString();

  DestroyAndRecreateExternalSSTFilesDir();
}

TEST_F(ExternalSSTFileBasicTest, AlignedBufferedWrite) {
  class AlignedWriteFS : public FileSystemWrapper {
   public:
    explicit AlignedWriteFS(const std::shared_ptr<FileSystem>& _target)
        : FileSystemWrapper(_target) {}
    ~AlignedWriteFS() override {}
    const char* Name() const override { return "AlignedWriteFS"; }

    IOStatus NewWritableFile(const std::string& fname, const FileOptions& opts,
                             std::unique_ptr<FSWritableFile>* result,
                             IODebugContext* dbg) override {
      class AlignedWritableFile : public FSWritableFileOwnerWrapper {
       public:
        explicit AlignedWritableFile(std::unique_ptr<FSWritableFile>& file)
            : FSWritableFileOwnerWrapper(std::move(file)), last_write_(false) {}

        using FSWritableFileOwnerWrapper::Append;
        IOStatus Append(const Slice& data, const IOOptions& options,
                        IODebugContext* dbg) override {
          EXPECT_FALSE(last_write_);
          if ((data.size() & (data.size() - 1)) != 0) {
            last_write_ = true;
          }
          return target()->Append(data, options, dbg);
        }

       private:
        bool last_write_;
      };

      std::unique_ptr<FSWritableFile> file;
      IOStatus s = target()->NewWritableFile(fname, opts, &file, dbg);
      if (s.ok()) {
        result->reset(new AlignedWritableFile(file));
      }
      return s;
    }
  };

  Options options = CurrentOptions();
  std::shared_ptr<AlignedWriteFS> aligned_fs =
      std::make_shared<AlignedWriteFS>(env_->GetFileSystem());
  std::unique_ptr<Env> wrap_env(
      new CompositeEnvWrapper(options.env, aligned_fs));
  options.env = wrap_env.get();

  EnvOptions env_options;
  env_options.writable_file_max_buffer_size = 64 * 1024 * 1024;

  SstFileWriter sst_file_writer(env_options, options);

  // Current file size should be 0 after sst_file_writer init and before open a
  // file.
  ASSERT_EQ(sst_file_writer.FileSize(), 0);

  // file1.sst (0 => 99)
  std::string file1 = sst_files_dir_ + "file1.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  Random r(301);
  for (int k = 0; k < 16 * 1024; k++) {
    uint32_t num = 4096 + r.Uniform(8192);
    std::string random_string = r.RandomString(num);
    ASSERT_OK(sst_file_writer.Put(Key(k), random_string));
  }
  Status s = sst_file_writer.Finish();
  ASSERT_OK(s) << s.ToString();

  // Current file size should be non-zero after success write.
  ASSERT_GT(sst_file_writer.FileSize(), 0);

  DestroyAndRecreateExternalSSTFilesDir();
}

class ChecksumVerifyHelper {
 private:
  Options options_;

 public:
  explicit ChecksumVerifyHelper(Options& options) : options_(options) {}
  ~ChecksumVerifyHelper() = default;

  Status GetSingleFileChecksumAndFuncName(
      const std::string& file_path, std::string* file_checksum,
      std::string* file_checksum_func_name,
      const std::string& requested_func_name = {}) {
    Status s;
    EnvOptions soptions;
    std::unique_ptr<SequentialFile> file_reader;
    s = options_.env->NewSequentialFile(file_path, &file_reader, soptions);
    if (!s.ok()) {
      return s;
    }
    std::unique_ptr<char[]> scratch(new char[2048]);
    Slice result;
    FileChecksumGenFactory* file_checksum_gen_factory =
        options_.file_checksum_gen_factory.get();
    if (file_checksum_gen_factory == nullptr) {
      *file_checksum = kUnknownFileChecksum;
      *file_checksum_func_name = kUnknownFileChecksumFuncName;
      return Status::OK();
    } else {
      FileChecksumGenContext gen_context;
      gen_context.file_name = file_path;
      gen_context.requested_checksum_func_name = requested_func_name;
      std::unique_ptr<FileChecksumGenerator> file_checksum_gen =
          file_checksum_gen_factory->CreateFileChecksumGenerator(gen_context);
      *file_checksum_func_name = file_checksum_gen->Name();
      s = file_reader->Read(2048, &result, scratch.get());
      if (!s.ok()) {
        return s;
      }
      while (result.size() != 0) {
        file_checksum_gen->Update(scratch.get(), result.size());
        s = file_reader->Read(2048, &result, scratch.get());
        if (!s.ok()) {
          return s;
        }
      }
      file_checksum_gen->Finalize();
      *file_checksum = file_checksum_gen->GetChecksum();
    }
    return Status::OK();
  }
};

TEST_F(ExternalSSTFileBasicTest, BasicWithFileChecksumCrc32c) {
  Options options = CurrentOptions();
  options.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  ChecksumVerifyHelper checksum_helper(options);

  SstFileWriter sst_file_writer(EnvOptions(), options);

  // Current file size should be 0 after sst_file_writer init and before open a
  // file.
  ASSERT_EQ(sst_file_writer.FileSize(), 0);

  // file1.sst (0 => 99)
  std::string file1 = sst_files_dir_ + "file1.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  for (int k = 0; k < 100; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file1_info;
  Status s = sst_file_writer.Finish(&file1_info);
  ASSERT_OK(s) << s.ToString();
  std::string file_checksum;
  std::string file_checksum_func_name;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file1, &file_checksum, &file_checksum_func_name));

  // Current file size should be non-zero after success write.
  ASSERT_GT(sst_file_writer.FileSize(), 0);

  ASSERT_EQ(file1_info.file_path, file1);
  ASSERT_EQ(file1_info.num_entries, 100);
  ASSERT_EQ(file1_info.smallest_key, Key(0));
  ASSERT_EQ(file1_info.largest_key, Key(99));
  ASSERT_EQ(file1_info.num_range_del_entries, 0);
  ASSERT_EQ(file1_info.smallest_range_del_key, "");
  ASSERT_EQ(file1_info.largest_range_del_key, "");
  ASSERT_EQ(file1_info.file_checksum, file_checksum);
  ASSERT_EQ(file1_info.file_checksum_func_name, file_checksum_func_name);
  // sst_file_writer already finished, cannot add this value
  s = sst_file_writer.Put(Key(100), "bad_val");
  ASSERT_NOK(s) << s.ToString();
  s = sst_file_writer.DeleteRange(Key(100), Key(200));
  ASSERT_NOK(s) << s.ToString();

  DestroyAndReopen(options);
  // Add file using file path
  s = DeprecatedAddFile({file1});
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(db_->GetLatestSequenceNumber(), 0U);
  for (int k = 0; k < 100; k++) {
    ASSERT_EQ(Get(Key(k)), Key(k) + "_val");
  }

  DestroyAndRecreateExternalSSTFilesDir();
}

namespace {
class VariousFileChecksumGenerator : public FileChecksumGenCrc32c {
 public:
  explicit VariousFileChecksumGenerator(const std::string& name)
      : FileChecksumGenCrc32c({}), name_(name) {}

  const char* Name() const override { return name_.c_str(); }

  std::string GetChecksum() const override {
    return FileChecksumGenCrc32c::GetChecksum() + "_" + name_;
  }

 private:
  const std::string name_;
};

class VariousFileChecksumGenFactory : public FileChecksumGenFactory {
 public:
  std::unique_ptr<FileChecksumGenerator> CreateFileChecksumGenerator(
      const FileChecksumGenContext& context) override {
    static RelaxedAtomic<int> counter{0};
    if (Slice(context.requested_checksum_func_name).starts_with("Various")) {
      return std::make_unique<VariousFileChecksumGenerator>(
          context.requested_checksum_func_name);
    } else if (context.requested_checksum_func_name.empty()) {
      // Lacking a specific request, use a different function name for each
      // result.
      return std::make_unique<VariousFileChecksumGenerator>(
          "Various" + std::to_string(counter.FetchAddRelaxed(1)));
    } else {
      return nullptr;
    }
  }

  static const char* kClassName() { return "VariousFileChecksumGenFactory"; }
  const char* Name() const override { return kClassName(); }
};
}  // namespace

TEST_F(ExternalSSTFileBasicTest, IngestFileWithFileChecksum) {
  Options old_options = CurrentOptions();
  Options options = CurrentOptions();
  options.file_checksum_gen_factory =
      std::make_shared<VariousFileChecksumGenFactory>();
  const ImmutableCFOptions ioptions(options);
  ChecksumVerifyHelper checksum_helper(options);

  SstFileWriter sst_file_writer(EnvOptions(), options);

  // file01.sst (1000 => 1099)
  std::string file1 = sst_files_dir_ + "file01.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  for (int k = 1000; k < 1100; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file1_info;
  Status s = sst_file_writer.Finish(&file1_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file1_info.file_path, file1);
  ASSERT_EQ(file1_info.num_entries, 100);
  ASSERT_EQ(file1_info.smallest_key, Key(1000));
  ASSERT_EQ(file1_info.largest_key, Key(1099));
  std::string file_checksum1;
  std::string file_checksum_func_name1;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file1, &file_checksum1, &file_checksum_func_name1,
      file1_info.file_checksum_func_name));
  ASSERT_EQ(file1_info.file_checksum, file_checksum1);
  ASSERT_EQ(file1_info.file_checksum_func_name, file_checksum_func_name1);

  // file02.sst (1100 => 1299)
  std::string file2 = sst_files_dir_ + "file02.sst";
  ASSERT_OK(sst_file_writer.Open(file2));
  for (int k = 1100; k < 1300; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file2_info;
  s = sst_file_writer.Finish(&file2_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file2_info.file_path, file2);
  ASSERT_EQ(file2_info.num_entries, 200);
  ASSERT_EQ(file2_info.smallest_key, Key(1100));
  ASSERT_EQ(file2_info.largest_key, Key(1299));
  std::string file_checksum2;
  std::string file_checksum_func_name2;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file2, &file_checksum2, &file_checksum_func_name2,
      file2_info.file_checksum_func_name));
  ASSERT_EQ(file2_info.file_checksum, file_checksum2);
  ASSERT_EQ(file2_info.file_checksum_func_name, file_checksum_func_name2);

  // file03.sst (1300 => 1499)
  std::string file3 = sst_files_dir_ + "file03.sst";
  ASSERT_OK(sst_file_writer.Open(file3));
  for (int k = 1300; k < 1500; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val_overlap"));
  }
  ExternalSstFileInfo file3_info;
  s = sst_file_writer.Finish(&file3_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file3_info.file_path, file3);
  ASSERT_EQ(file3_info.num_entries, 200);
  ASSERT_EQ(file3_info.smallest_key, Key(1300));
  ASSERT_EQ(file3_info.largest_key, Key(1499));
  std::string file_checksum3;
  std::string file_checksum_func_name3;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file3, &file_checksum3, &file_checksum_func_name3,
      file3_info.file_checksum_func_name));
  ASSERT_EQ(file3_info.file_checksum, file_checksum3);
  ASSERT_EQ(file3_info.file_checksum_func_name, file_checksum_func_name3);

  // file04.sst (1500 => 1799)
  std::string file4 = sst_files_dir_ + "file04.sst";
  ASSERT_OK(sst_file_writer.Open(file4));
  for (int k = 1500; k < 1800; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val_overlap"));
  }
  ExternalSstFileInfo file4_info;
  s = sst_file_writer.Finish(&file4_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file4_info.file_path, file4);
  ASSERT_EQ(file4_info.num_entries, 300);
  ASSERT_EQ(file4_info.smallest_key, Key(1500));
  ASSERT_EQ(file4_info.largest_key, Key(1799));
  std::string file_checksum4;
  std::string file_checksum_func_name4;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file4, &file_checksum4, &file_checksum_func_name4,
      file4_info.file_checksum_func_name));
  ASSERT_EQ(file4_info.file_checksum, file_checksum4);
  ASSERT_EQ(file4_info.file_checksum_func_name, file_checksum_func_name4);

  // file05.sst (1800 => 1999)
  std::string file5 = sst_files_dir_ + "file05.sst";
  ASSERT_OK(sst_file_writer.Open(file5));
  for (int k = 1800; k < 2000; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val_overlap"));
  }
  ExternalSstFileInfo file5_info;
  s = sst_file_writer.Finish(&file5_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file5_info.file_path, file5);
  ASSERT_EQ(file5_info.num_entries, 200);
  ASSERT_EQ(file5_info.smallest_key, Key(1800));
  ASSERT_EQ(file5_info.largest_key, Key(1999));
  std::string file_checksum5;
  std::string file_checksum_func_name5;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file5, &file_checksum5, &file_checksum_func_name5,
      file5_info.file_checksum_func_name));
  ASSERT_EQ(file5_info.file_checksum, file_checksum5);
  ASSERT_EQ(file5_info.file_checksum_func_name, file_checksum_func_name5);

  // file06.sst (2000 => 2199)
  std::string file6 = sst_files_dir_ + "file06.sst";
  ASSERT_OK(sst_file_writer.Open(file6));
  for (int k = 2000; k < 2200; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val_overlap"));
  }
  ExternalSstFileInfo file6_info;
  s = sst_file_writer.Finish(&file6_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file6_info.file_path, file6);
  ASSERT_EQ(file6_info.num_entries, 200);
  ASSERT_EQ(file6_info.smallest_key, Key(2000));
  ASSERT_EQ(file6_info.largest_key, Key(2199));
  std::string file_checksum6;
  std::string file_checksum_func_name6;
  ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
      file6, &file_checksum6, &file_checksum_func_name6,
      file6_info.file_checksum_func_name));
  ASSERT_EQ(file6_info.file_checksum, file_checksum6);
  ASSERT_EQ(file6_info.file_checksum_func_name, file_checksum_func_name6);

  s = AddFileWithFileChecksum({file1}, {file_checksum1, "xyz"},
                              {file_checksum1}, true, false, false);
  // does not care the checksum input since db does not enable file checksum
  ASSERT_OK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file1));
  std::vector<LiveFileMetaData> live_files;
  dbfull()->GetLiveFilesMetaData(&live_files);
  std::set<std::string> set1;
  for (const auto& f : live_files) {
    set1.insert(f.name);
    ASSERT_EQ(f.file_checksum, kUnknownFileChecksum);
    ASSERT_EQ(f.file_checksum_func_name, kUnknownFileChecksumFuncName);
  }

  // check the temperature of the file being ingested
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(&metadata);
  ASSERT_EQ(1, metadata.file_count);
  ASSERT_EQ(Temperature::kUnknown, metadata.levels[6].files[0].temperature);
  auto size = GetSstSizeHelper(Temperature::kUnknown);
  ASSERT_GT(size, 0);
  size = GetSstSizeHelper(Temperature::kWarm);
  ASSERT_EQ(size, 0);
  size = GetSstSizeHelper(Temperature::kHot);
  ASSERT_EQ(size, 0);
  size = GetSstSizeHelper(Temperature::kCold);
  ASSERT_EQ(size, 0);

  // Reopen Db with checksum enabled
  Reopen(options);
  // Enable verify_file_checksum option
  // The checksum vector does not match, fail the ingestion
  s = AddFileWithFileChecksum({file2}, {file_checksum2, "xyz"},
                              {file_checksum_func_name2}, true, false, false);
  ASSERT_NOK(s) << s.ToString();

  // Enable verify_file_checksum option
  // The checksum name does not match, fail the ingestion
  s = AddFileWithFileChecksum({file2}, {file_checksum2}, {"xyz"}, true, false,
                              false);
  ASSERT_NOK(s) << s.ToString();

  // Enable verify_file_checksum option
  // The checksum itself does not match, fail the ingestion
  s = AddFileWithFileChecksum({file2}, {"xyz"}, {file_checksum_func_name2},
                              true, false, false);
  ASSERT_NOK(s) << s.ToString();

  // Enable verify_file_checksum option
  // All matches, ingestion is successful
  s = AddFileWithFileChecksum({file2}, {file_checksum2},
                              {file_checksum_func_name2}, true, false, false);
  ASSERT_OK(s) << s.ToString();
  std::vector<LiveFileMetaData> live_files1;
  dbfull()->GetLiveFilesMetaData(&live_files1);
  for (const auto& f : live_files1) {
    if (set1.find(f.name) == set1.end()) {
      ASSERT_EQ(f.file_checksum, file_checksum2);
      ASSERT_EQ(f.file_checksum_func_name, file_checksum_func_name2);
      set1.insert(f.name);
    }
  }
  ASSERT_OK(env_->FileExists(file2));

  // Enable verify_file_checksum option. No checksum information is provided,
  // so it is generated when ingesting. The configured checksum factory will
  // use a different function than before.
  s = AddFileWithFileChecksum({file3}, {}, {}, true, false, false);
  ASSERT_OK(s) << s.ToString();
  std::vector<LiveFileMetaData> live_files2;
  dbfull()->GetLiveFilesMetaData(&live_files2);
  for (const auto& f : live_files2) {
    if (set1.find(f.name) == set1.end()) {
      // Recomputed checksum, different function
      EXPECT_NE(f.file_checksum_func_name, file_checksum_func_name3);
      std::string cur_checksum3;
      std::string cur_checksum_func_name3;
      ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
          dbname_ + f.name, &cur_checksum3, &cur_checksum_func_name3,
          f.file_checksum_func_name));
      EXPECT_EQ(f.file_checksum, cur_checksum3);
      EXPECT_EQ(f.file_checksum_func_name, cur_checksum_func_name3);
      set1.insert(f.name);
    }
  }
  ASSERT_OK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file3));

  // Does not enable verify_file_checksum options
  // The checksum name does not match, fail the ingestion
  s = AddFileWithFileChecksum({file4}, {file_checksum4}, {"xyz"}, false, false,
                              false);
  ASSERT_NOK(s) << s.ToString();

  // Does not enable verify_file_checksum options
  // Checksum function name is recognized, so store the checksum being ingested.
  std::string file_checksum_func_name4alt = "VariousABCD";
  s = AddFileWithFileChecksum({file4}, {"asd"}, {file_checksum_func_name4alt},
                              false, false, false);
  ASSERT_OK(s) << s.ToString();
  std::vector<LiveFileMetaData> live_files3;
  dbfull()->GetLiveFilesMetaData(&live_files3);
  for (const auto& f : live_files3) {
    if (set1.find(f.name) == set1.end()) {
      ASSERT_FALSE(f.file_checksum == file_checksum4);
      ASSERT_EQ(f.file_checksum, "asd");
      ASSERT_EQ(f.file_checksum_func_name, file_checksum_func_name4alt);
      set1.insert(f.name);
    }
  }
  ASSERT_OK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file4));

  // Assign a global sequence number through the MANIFEST without changing the
  // ingested SST or its checksum.
  const Snapshot* snapshot = db_->GetSnapshot();
  s = AddFileWithFileChecksum({file5}, {file_checksum5},
                              {file_checksum_func_name5}, true, false, false,
                              true);
  ASSERT_OK(s) << s.ToString();
  db_->ReleaseSnapshot(snapshot);
  ASSERT_GT(db_->GetLatestSequenceNumber(), 0);
  Reopen(options);
  ASSERT_EQ(Get(Key(1800)), Key(1800) + "_val_overlap");
  std::vector<LiveFileMetaData> live_files4;
  dbfull()->GetLiveFilesMetaData(&live_files4);
  for (const auto& f : live_files4) {
    if (set1.find(f.name) == set1.end()) {
      ASSERT_EQ(f.file_checksum, file_checksum5);
      ASSERT_EQ(f.file_checksum_func_name, file_checksum_func_name5);
      std::string cur_checksum5;
      std::string cur_checksum_func_name5;
      ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
          dbname_ + f.name, &cur_checksum5, &cur_checksum_func_name5,
          f.file_checksum_func_name));
      EXPECT_EQ(f.file_checksum, cur_checksum5);
      EXPECT_EQ(f.file_checksum_func_name, cur_checksum_func_name5);
      set1.insert(f.name);
    }
  }
  ASSERT_OK(env_->FileExists(file5));

  // Does not enable verify_file_checksum options and also the ingested file
  // checksum information is empty. DB will generate and store file checksum
  // in Manifest, which could be different from the previous invocation.
  s = AddFileWithFileChecksum({file6}, {}, {}, false, false, false);
  ASSERT_OK(s) << s.ToString();
  std::vector<LiveFileMetaData> live_files6;
  dbfull()->GetLiveFilesMetaData(&live_files6);
  for (const auto& f : live_files6) {
    if (set1.find(f.name) == set1.end()) {
      // Recomputed checksum, different function
      EXPECT_NE(f.file_checksum_func_name, file_checksum_func_name6);
      std::string cur_checksum6;
      std::string cur_checksum_func_name6;
      ASSERT_OK(checksum_helper.GetSingleFileChecksumAndFuncName(
          dbname_ + f.name, &cur_checksum6, &cur_checksum_func_name6,
          f.file_checksum_func_name));
      EXPECT_EQ(f.file_checksum, cur_checksum6);
      EXPECT_EQ(f.file_checksum_func_name, cur_checksum_func_name6);
      set1.insert(f.name);
    }
  }
  ASSERT_OK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file6));
  db_->GetColumnFamilyMetaData(&metadata);
  size = GetSstSizeHelper(Temperature::kUnknown);
  ASSERT_GT(size, 0);
  size = GetSstSizeHelper(Temperature::kWarm);
  ASSERT_EQ(size, 0);
  size = GetSstSizeHelper(Temperature::kHot);
  ASSERT_EQ(size, 0);
  size = GetSstSizeHelper(Temperature::kCold);
  ASSERT_EQ(size, 0);
}

TEST_F(ExternalSSTFileBasicTest, NoCopy) {
  Options options = CurrentOptions();
  const ImmutableCFOptions ioptions(options);

  SstFileWriter sst_file_writer(EnvOptions(), options);

  // file1.sst (0 => 99)
  std::string file1 = sst_files_dir_ + "file1.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  for (int k = 0; k < 100; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file1_info;
  Status s = sst_file_writer.Finish(&file1_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file1_info.file_path, file1);
  ASSERT_EQ(file1_info.num_entries, 100);
  ASSERT_EQ(file1_info.smallest_key, Key(0));
  ASSERT_EQ(file1_info.largest_key, Key(99));

  // file2.sst (100 => 299)
  std::string file2 = sst_files_dir_ + "file2.sst";
  ASSERT_OK(sst_file_writer.Open(file2));
  for (int k = 100; k < 300; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
  }
  ExternalSstFileInfo file2_info;
  s = sst_file_writer.Finish(&file2_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file2_info.file_path, file2);
  ASSERT_EQ(file2_info.num_entries, 200);
  ASSERT_EQ(file2_info.smallest_key, Key(100));
  ASSERT_EQ(file2_info.largest_key, Key(299));

  // file3.sst (110 => 124) .. overlap with file2.sst
  std::string file3 = sst_files_dir_ + "file3.sst";
  ASSERT_OK(sst_file_writer.Open(file3));
  for (int k = 110; k < 125; k++) {
    ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val_overlap"));
  }
  ExternalSstFileInfo file3_info;
  s = sst_file_writer.Finish(&file3_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file3_info.file_path, file3);
  ASSERT_EQ(file3_info.num_entries, 15);
  ASSERT_EQ(file3_info.smallest_key, Key(110));
  ASSERT_EQ(file3_info.largest_key, Key(124));

  s = DeprecatedAddFile({file1}, true /* move file */);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(Status::NotFound(), env_->FileExists(file1));

  s = DeprecatedAddFile({file2}, false /* copy file */);
  ASSERT_OK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file2));

  // This file has overlapping values with the existing data
  s = DeprecatedAddFile({file3}, true /* move file */);
  ASSERT_NOK(s) << s.ToString();
  ASSERT_OK(env_->FileExists(file3));

  for (int k = 0; k < 300; k++) {
    ASSERT_EQ(Get(Key(k)), Key(k) + "_val");
  }
}

TEST_P(ExternalSSTFileBasicTest, IngestFileWithGlobalSeqnoPickedSeqno) {
  bool verify_checksums_before_ingest = GetParam();
  do {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);
    std::map<std::string, std::string> true_data;

    int file_id = 1;

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 2, 3, 4, 5, 6}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {10, 11, 12, 13}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 4, 6}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {11, 15, 19}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {120, 130}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 130}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 3);

    // Write some keys through normal write path
    for (int i = 0; i < 50; i++) {
      ASSERT_OK(Put(Key(i), "memtable"));
      true_data[Key(i)] = "memtable";
    }
    SequenceNumber last_seqno = dbfull()->GetLatestSequenceNumber();

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {60, 61, 62}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {40, 41, 42}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {20, 30, 40}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 2);

    const Snapshot* snapshot = db_->GetSnapshot();

    // We will need a seqno for the file regardless if the file overwrite
    // keys in the DB or not because we have a snapshot
    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1000, 1002}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {2000, 3002}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 4);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 20, 40, 100, 150}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    db_->ReleaseSnapshot(snapshot);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {5000, 5001}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // No snapshot anymore, no need to assign a seqno
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    size_t kcnt = 0;
    VerifyDBFromMap(true_data, &kcnt, false);
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_P(ExternalSSTFileBasicTest, IngestFileWithMultipleValueType) {
  bool verify_checksums_before_ingest = GetParam();
  do {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.merge_operator = std::make_shared<TestPutOperator>();
    DestroyAndReopen(options);
    std::map<std::string, std::string> true_data;

    int file_id = 1;

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 2, 3, 4, 5, 6}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {10, 11, 12, 13}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 4, 6}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {11, 15, 19}, ValueType::kTypeDeletion, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {120, 130}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 130}, ValueType::kTypeDeletion, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {120}, {ValueType::kTypeValue}, {{120, 135}}, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 4);

    ASSERT_OK(
        GenerateAndAddExternalFile(options, {}, {}, {{110, 120}}, file_id++,
                                   verify_checksums_before_ingest, &true_data));
    // The range deletion ends on a key, but it doesn't actually delete
    // this key because the largest key in the range is exclusive. Still,
    // it counts as an overlap so a new seqno will be assigned.
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 5);

    ASSERT_OK(
        GenerateAndAddExternalFile(options, {}, {}, {{100, 109}}, file_id++,
                                   verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 5);

    // Write some keys through normal write path
    for (int i = 0; i < 50; i++) {
      ASSERT_OK(Put(Key(i), "memtable"));
      true_data[Key(i)] = "memtable";
    }
    SequenceNumber last_seqno = dbfull()->GetLatestSequenceNumber();

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {60, 61, 62}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {40, 41, 42}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {20, 30, 40}, ValueType::kTypeDeletion, file_id++,
        verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 2);

    const Snapshot* snapshot = db_->GetSnapshot();

    // We will need a seqno for the file regardless if the file overwrite
    // keys in the DB or not because we have a snapshot
    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1000, 1002}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {2000, 3002}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 4);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 20, 40, 100, 150}, ValueType::kTypeMerge, file_id++,
        verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    db_->ReleaseSnapshot(snapshot);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {5000, 5001}, ValueType::kTypeValue, file_id++,
        verify_checksums_before_ingest, &true_data));
    // No snapshot anymore, no need to assign a seqno
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    size_t kcnt = 0;
    VerifyDBFromMap(true_data, &kcnt, false);
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_P(ExternalSSTFileBasicTest, IngestFileWithMixedValueType) {
  bool verify_checksums_before_ingest = GetParam();
  do {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.merge_operator = std::make_shared<TestPutOperator>();
    DestroyAndReopen(options);
    std::map<std::string, std::string> true_data;

    int file_id = 1;

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 2, 3, 4, 5, 6},
        {ValueType::kTypeValue, ValueType::kTypeMerge, ValueType::kTypeValue,
         ValueType::kTypeMerge, ValueType::kTypeValue, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {10, 11, 12, 13},
        {ValueType::kTypeValue, ValueType::kTypeMerge, ValueType::kTypeValue,
         ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 0);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 4, 6},
        {ValueType::kTypeDeletion, ValueType::kTypeValue,
         ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {11, 15, 19},
        {ValueType::kTypeDeletion, ValueType::kTypeMerge,
         ValueType::kTypeValue},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {120, 130}, {ValueType::kTypeValue, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 2);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 130}, {ValueType::kTypeMerge, ValueType::kTypeDeletion},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {150, 151, 152},
        {ValueType::kTypeValue, ValueType::kTypeMerge,
         ValueType::kTypeDeletion},
        {{150, 160}, {180, 190}}, file_id++, verify_checksums_before_ingest,
        &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {150, 151, 152},
        {ValueType::kTypeValue, ValueType::kTypeMerge, ValueType::kTypeValue},
        {{200, 250}}, file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 4);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {300, 301, 302},
        {ValueType::kTypeValue, ValueType::kTypeMerge,
         ValueType::kTypeDeletion},
        {{1, 2}, {152, 154}}, file_id++, verify_checksums_before_ingest,
        &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), 5);

    // Write some keys through normal write path
    for (int i = 0; i < 50; i++) {
      ASSERT_OK(Put(Key(i), "memtable"));
      true_data[Key(i)] = "memtable";
    }
    SequenceNumber last_seqno = dbfull()->GetLatestSequenceNumber();

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {60, 61, 62},
        {ValueType::kTypeValue, ValueType::kTypeMerge, ValueType::kTypeValue},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File doesn't overwrite any keys, no seqno needed
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {40, 41, 42},
        {ValueType::kTypeValue, ValueType::kTypeDeletion,
         ValueType::kTypeDeletion},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 1);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {20, 30, 40},
        {ValueType::kTypeDeletion, ValueType::kTypeDeletion,
         ValueType::kTypeDeletion},
        file_id++, verify_checksums_before_ingest, &true_data));
    // File overwrites some keys, a seqno will be assigned
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 2);

    const Snapshot* snapshot = db_->GetSnapshot();

    // We will need a seqno for the file regardless if the file overwrite
    // keys in the DB or not because we have a snapshot
    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1000, 1002}, {ValueType::kTypeValue, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 3);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {2000, 3002}, {ValueType::kTypeValue, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 4);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {1, 20, 40, 100, 150},
        {ValueType::kTypeDeletion, ValueType::kTypeDeletion,
         ValueType::kTypeValue, ValueType::kTypeMerge, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // A global seqno will be assigned anyway because of the snapshot
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    db_->ReleaseSnapshot(snapshot);

    ASSERT_OK(GenerateAndAddExternalFile(
        options, {5000, 5001}, {ValueType::kTypeValue, ValueType::kTypeMerge},
        file_id++, verify_checksums_before_ingest, &true_data));
    // No snapshot anymore, no need to assign a seqno
    ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno + 5);

    size_t kcnt = 0;
    VerifyDBFromMap(true_data, &kcnt, false);
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_F(ExternalSSTFileBasicTest, FadviseTrigger) {
  Options options = CurrentOptions();
  const int kNumKeys = 10000;

  size_t total_fadvised_bytes = 0;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "SstFileWriter::Rep::InvalidatePageCache", [&](void* arg) {
        size_t fadvise_size = *(static_cast<size_t*>(arg));
        total_fadvised_bytes += fadvise_size;
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  std::unique_ptr<SstFileWriter> sst_file_writer;

  std::string sst_file_path = sst_files_dir_ + "file_fadvise_disable.sst";
  sst_file_writer.reset(
      new SstFileWriter(EnvOptions(), options, nullptr, false));
  ASSERT_OK(sst_file_writer->Open(sst_file_path));
  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(sst_file_writer->Put(Key(i), Key(i)));
  }
  ASSERT_OK(sst_file_writer->Finish());
  // fadvise disabled
  ASSERT_EQ(total_fadvised_bytes, 0);

  sst_file_path = sst_files_dir_ + "file_fadvise_enable.sst";
  sst_file_writer.reset(
      new SstFileWriter(EnvOptions(), options, nullptr, true));
  ASSERT_OK(sst_file_writer->Open(sst_file_path));
  for (int i = 0; i < kNumKeys; i++) {
    ASSERT_OK(sst_file_writer->Put(Key(i), Key(i)));
  }
  ASSERT_OK(sst_file_writer->Finish());
  // fadvise enabled
  ASSERT_EQ(total_fadvised_bytes, sst_file_writer->FileSize());
  ASSERT_GT(total_fadvised_bytes, 0);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(ExternalSSTFileBasicTest, SyncFailure) {
  Options options;
  options.create_if_missing = true;
  options.env = fault_injection_test_env_.get();

  std::vector<std::pair<std::string, std::string>> test_cases = {
      {"ExternalSstFileIngestionJob::BeforeSyncIngestedFile",
       "ExternalSstFileIngestionJob::AfterSyncIngestedFile"},
      {"ExternalSstFileIngestionJob::BeforeSyncDir",
       "ExternalSstFileIngestionJob::AfterSyncDir"}};

  for (size_t i = 0; i < test_cases.size(); i++) {
    bool no_sync = false;
    SyncPoint::GetInstance()->SetCallBack(test_cases[i].first, [&](void*) {
      fault_injection_test_env_->SetFilesystemActive(false);
    });
    SyncPoint::GetInstance()->SetCallBack(test_cases[i].second, [&](void*) {
      fault_injection_test_env_->SetFilesystemActive(true);
    });
    if (i == 0) {
      SyncPoint::GetInstance()->SetCallBack(
          "ExternalSstFileIngestionJob::CheckSyncReturnCode", [&](void* s) {
            Status* status = static_cast<Status*>(s);
            if (status->IsNotSupported()) {
              no_sync = true;
            }
          });
    }
    SyncPoint::GetInstance()->EnableProcessing();

    DestroyAndReopen(options);

    Options sst_file_writer_options;
    sst_file_writer_options.env = fault_injection_test_env_.get();
    std::unique_ptr<SstFileWriter> sst_file_writer(
        new SstFileWriter(EnvOptions(), sst_file_writer_options));
    std::string file_name =
        sst_files_dir_ + "sync_failure_test_" + std::to_string(i) + ".sst";
    ASSERT_OK(sst_file_writer->Open(file_name));
    ASSERT_OK(sst_file_writer->Put("bar", "v2"));
    ASSERT_OK(sst_file_writer->Finish());

    IngestExternalFileOptions ingest_opt;
    if (i == 0) {
      ingest_opt.move_files = true;
    }
    const Snapshot* snapshot = db_->GetSnapshot();
    Status s = db_->IngestExternalFile({file_name}, ingest_opt);
    if (no_sync) {
      ASSERT_OK(s);
    } else {
      ASSERT_NOK(s);
    }
    db_->ReleaseSnapshot(snapshot);

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    Destroy(options);
  }
}

TEST_F(ExternalSSTFileBasicTest, SyncFileNotSupported) {
  Options options;
  options.create_if_missing = true;
  options.env = env_;

  SyncPoint::GetInstance()->SetCallBack(
      "ExternalSstFileIngestionJob::CheckSyncReturnCode", [&](void* arg) {
        Status* s = static_cast<Status*>(arg);
        *s = Status::NotSupported();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  DestroyAndReopen(options);

  Options sst_file_writer_options;
  sst_file_writer_options.env = env_;
  std::unique_ptr<SstFileWriter> sst_file_writer(
      new SstFileWriter(EnvOptions(), sst_file_writer_options));
  std::string file_name =
      sst_files_dir_ + "sync_file_not_supported_test_" + ".sst";
  ASSERT_OK(sst_file_writer->Open(file_name));
  ASSERT_OK(sst_file_writer->Put("bar", "v2"));
  ASSERT_OK(sst_file_writer->Finish());

  IngestExternalFileOptions ingest_opt;
  ingest_opt.move_files = true;
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->IngestExternalFile({file_name}, ingest_opt));
  db_->ReleaseSnapshot(snapshot);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Destroy(options);
}

TEST_F(ExternalSSTFileBasicTest, VerifyChecksumReadahead) {
  Options options;
  options.create_if_missing = true;
  SpecialEnv senv(env_);
  options.env = &senv;
  DestroyAndReopen(options);

  Options sst_file_writer_options;
  sst_file_writer_options.env = env_;
  std::unique_ptr<SstFileWriter> sst_file_writer(
      new SstFileWriter(EnvOptions(), sst_file_writer_options));
  std::string file_name = sst_files_dir_ + "verify_checksum_readahead_test.sst";
  ASSERT_OK(sst_file_writer->Open(file_name));
  Random rnd(301);
  std::string value = rnd.RandomString(4000);
  for (int i = 0; i < 5000; i++) {
    ASSERT_OK(sst_file_writer->Put(DBTestBase::Key(i), value));
  }
  ASSERT_OK(sst_file_writer->Finish());

  // Ingest it once without verifying checksums to see the baseline
  // preads.
  IngestExternalFileOptions ingest_opt;
  ingest_opt.move_files = false;
  senv.count_random_reads_ = true;
  senv.random_read_bytes_counter_ = 0;
  ASSERT_OK(db_->IngestExternalFile({file_name}, ingest_opt));

  auto base_num_reads = senv.random_read_counter_.Read();
  // Make sure the counter is enabled.
  ASSERT_GT(base_num_reads, 0);

  // Ingest again and observe the reads made for for readahead.
  ingest_opt.move_files = false;
  ingest_opt.verify_checksums_before_ingest = true;
  ingest_opt.verify_checksums_readahead_size = size_t{2 * 1024 * 1024};

  senv.count_random_reads_ = true;
  senv.random_read_bytes_counter_ = 0;
  ASSERT_OK(db_->IngestExternalFile({file_name}, ingest_opt));

  // Make sure the counter is enabled.
  ASSERT_GT(senv.random_read_counter_.Read() - base_num_reads, 0);

  // The SST file is about 20MB. Readahead size is 2MB.
  // Give a conservative 15 reads for metadata blocks, the number
  // of random reads should be within 20 MB / 2MB + 15 = 25.
  ASSERT_LE(senv.random_read_counter_.Read() - base_num_reads, 40);

  Destroy(options);
}

TEST_F(ExternalSSTFileBasicTest, ReadOldValueOfIngestedKeyBug) {
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleUniversal;
  options.disable_auto_compactions = true;
  options.num_levels = 3;
  options.preserve_internal_time_seconds = 36000;
  DestroyAndReopen(options);

  // To create the following LSM tree to trigger the bug:
  // L0
  // L1 with seqno [1, 2]
  // L2 with seqno [3, 4]

  // To create L1 shape
  ASSERT_OK(
      db_->Put(WriteOptions(), db_->DefaultColumnFamily(), "k1", "seqno1"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(
      db_->Put(WriteOptions(), db_->DefaultColumnFamily(), "k1", "seqno2"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ColumnFamilyMetaData meta_1;
  db_->GetColumnFamilyMetaData(&meta_1);
  auto& files_1 = meta_1.levels[0].files;
  ASSERT_EQ(files_1.size(), 2);
  std::string file1 = files_1[0].db_path + files_1[0].name;
  std::string file2 = files_1[1].db_path + files_1[1].name;
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {file1, file2}, 1));
  // To confirm L1 shape
  ColumnFamilyMetaData meta_2;
  db_->GetColumnFamilyMetaData(&meta_2);
  ASSERT_EQ(meta_2.levels[0].files.size(), 0);
  ASSERT_EQ(meta_2.levels[1].files.size(), 1);
  // Seqno starts from non-zero due to seqno reservation for
  // preserve_internal_time_seconds greater than 0;
  ASSERT_EQ(meta_2.levels[1].files[0].largest_seqno, 102);
  ASSERT_EQ(meta_2.levels[2].files.size(), 0);
  // To create L2 shape
  ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), "k2overlap",
                     "old_value"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), "k2overlap",
                     "old_value"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ColumnFamilyMetaData meta_3;
  db_->GetColumnFamilyMetaData(&meta_3);
  auto& files_3 = meta_3.levels[0].files;
  std::string file3 = files_3[0].db_path + files_3[0].name;
  std::string file4 = files_3[1].db_path + files_3[1].name;
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {file3, file4}, 2));
  // To confirm L2 shape
  ColumnFamilyMetaData meta_4;
  db_->GetColumnFamilyMetaData(&meta_4);
  ASSERT_EQ(meta_4.levels[0].files.size(), 0);
  ASSERT_EQ(meta_4.levels[1].files.size(), 1);
  ASSERT_EQ(meta_4.levels[2].files.size(), 1);
  ASSERT_EQ(meta_4.levels[2].files[0].largest_seqno, 104);

  // Ingest a file with new value of the key "k2overlap"
  SstFileWriter sst_file_writer(EnvOptions(), options);
  std::string f = sst_files_dir_ + "f.sst";
  ASSERT_OK(sst_file_writer.Open(f));
  ASSERT_OK(sst_file_writer.Put("k2overlap", "new_value"));
  ExternalSstFileInfo f_info;
  ASSERT_OK(sst_file_writer.Finish(&f_info));
  ASSERT_OK(db_->IngestExternalFile({f}, IngestExternalFileOptions()));

  // To verify new value of the key "k2overlap" is correctly returned
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "k2overlap", &value));
  // Before the fix, the value would be "old_value" and assertion failed
  ASSERT_EQ(value, "new_value");
}

TEST_F(ExternalSSTFileBasicTest, IngestRangeDeletionTombstoneWithGlobalSeqno) {
  for (int i = 5; i < 25; i++) {
    ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), Key(i),
                       Key(i) + "_val"));
  }

  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  Reopen(options);
  SstFileWriter sst_file_writer(EnvOptions(), options);

  // file.sst (delete 0 => 30)
  std::string file = sst_files_dir_ + "file.sst";
  ASSERT_OK(sst_file_writer.Open(file));
  ASSERT_OK(sst_file_writer.DeleteRange(Key(0), Key(30)));
  ExternalSstFileInfo file_info;
  ASSERT_OK(sst_file_writer.Finish(&file_info));
  ASSERT_EQ(file_info.file_path, file);
  ASSERT_EQ(file_info.num_entries, 0);
  ASSERT_EQ(file_info.smallest_key, "");
  ASSERT_EQ(file_info.largest_key, "");
  ASSERT_EQ(file_info.num_range_del_entries, 1);
  ASSERT_EQ(file_info.smallest_range_del_key, Key(0));
  ASSERT_EQ(file_info.largest_range_del_key, Key(30));

  IngestExternalFileOptions ifo;
  ifo.move_files = true;
  ifo.snapshot_consistency = true;
  ifo.allow_global_seqno = true;
  ifo.verify_checksums_before_ingest = false;
  ASSERT_OK(db_->IngestExternalFile({file}, ifo));

  for (int i = 5; i < 25; i++) {
    std::string res;
    ASSERT_TRUE(db_->Get(ReadOptions(), Key(i), &res).IsNotFound());
  }
}

TEST_P(ExternalSSTFileBasicTest, IngestionWithRangeDeletions) {
  int kNumLevels = 7;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.num_levels = kNumLevels;
  Reopen(options);

  std::map<std::string, std::string> true_data;
  int file_id = 1;
  // prevent range deletions from being dropped due to becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();

  // range del [0, 50) in L6 file, [50, 100) in L0 file, [100, 150) in memtable
  for (int i = 0; i < 3; i++) {
    if (i != 0) {
      ASSERT_OK(db_->Flush(FlushOptions()));
      if (i == 1) {
        MoveFilesToLevel(kNumLevels - 1);
      }
    }
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(50 * i), Key(50 * (i + 1))));
  }
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 1));

  bool verify_checksums_before_ingest = GetParam();
  // overlaps with L0 file but not memtable, so flush is skipped and file is
  // ingested into L0
  SequenceNumber last_seqno = dbfull()->GetLatestSequenceNumber();
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {60, 90}, {ValueType::kTypeValue, ValueType::kTypeValue},
      {{65, 70}, {70, 85}}, file_id++, verify_checksums_before_ingest,
      &true_data));
  ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), ++last_seqno);
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(options.num_levels - 1));

  // overlaps with L6 file but not memtable or L0 file, so flush is skipped and
  // file is ingested into L5
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {10, 40}, {ValueType::kTypeValue, ValueType::kTypeValue},
      file_id++, verify_checksums_before_ingest, &true_data));
  ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), ++last_seqno);
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(options.num_levels - 1));

  // overlaps with L5 file but not memtable or L0 file, so flush is skipped and
  // file is ingested into L4
  ASSERT_OK(GenerateAndAddExternalFile(options, {}, {}, {{5, 15}}, file_id++,
                                       verify_checksums_before_ingest,
                                       &true_data));
  ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), ++last_seqno);
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(options.num_levels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(options.num_levels - 1));

  // ingested file overlaps with memtable, so flush is triggered before the file
  // is ingested such that the ingested data is considered newest. So L0 file
  // count increases by two.
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {100, 140}, {ValueType::kTypeValue, ValueType::kTypeValue},
      file_id++, verify_checksums_before_ingest, &true_data));
  ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), ++last_seqno);
  ASSERT_EQ(4, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(options.num_levels - 1));

  // snapshot unneeded now that all range deletions are persisted
  db_->ReleaseSnapshot(snapshot);

  // overlaps with nothing, so places at bottom level and skips incrementing
  // seqnum.
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {151, 175}, {ValueType::kTypeValue, ValueType::kTypeValue},
      {{160, 200}}, file_id++, verify_checksums_before_ingest, &true_data));
  ASSERT_EQ(dbfull()->GetLatestSequenceNumber(), last_seqno);
  ASSERT_EQ(4, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(2, NumTableFilesAtLevel(options.num_levels - 1));
  VerifyDBFromMap(true_data);
}

TEST_F(ExternalSSTFileBasicTest, AdjacentRangeDeletionTombstones) {
  Options options = CurrentOptions();
  SstFileWriter sst_file_writer(EnvOptions(), options);

  // file8.sst (delete 300 => 400)
  std::string file8 = sst_files_dir_ + "file8.sst";
  ASSERT_OK(sst_file_writer.Open(file8));
  ASSERT_OK(sst_file_writer.DeleteRange(Key(300), Key(400)));
  ExternalSstFileInfo file8_info;
  Status s = sst_file_writer.Finish(&file8_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file8_info.file_path, file8);
  ASSERT_EQ(file8_info.num_entries, 0);
  ASSERT_EQ(file8_info.smallest_key, "");
  ASSERT_EQ(file8_info.largest_key, "");
  ASSERT_EQ(file8_info.num_range_del_entries, 1);
  ASSERT_EQ(file8_info.smallest_range_del_key, Key(300));
  ASSERT_EQ(file8_info.largest_range_del_key, Key(400));

  // file9.sst (delete 400 => 500)
  std::string file9 = sst_files_dir_ + "file9.sst";
  ASSERT_OK(sst_file_writer.Open(file9));
  ASSERT_OK(sst_file_writer.DeleteRange(Key(400), Key(500)));
  ExternalSstFileInfo file9_info;
  s = sst_file_writer.Finish(&file9_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file9_info.file_path, file9);
  ASSERT_EQ(file9_info.num_entries, 0);
  ASSERT_EQ(file9_info.smallest_key, "");
  ASSERT_EQ(file9_info.largest_key, "");
  ASSERT_EQ(file9_info.num_range_del_entries, 1);
  ASSERT_EQ(file9_info.smallest_range_del_key, Key(400));
  ASSERT_EQ(file9_info.largest_range_del_key, Key(500));

  // Range deletion tombstones are exclusive on their end key, so these SSTs
  // should not be considered as overlapping.
  s = DeprecatedAddFile({file8, file9});
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(db_->GetLatestSequenceNumber(), 0U);
  DestroyAndRecreateExternalSSTFilesDir();
}

TEST_F(ExternalSSTFileBasicTest, UnorderedRangeDeletions) {
  int kNumLevels = 7;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.num_levels = kNumLevels;
  Reopen(options);

  std::map<std::string, std::string> true_data;
  int file_id = 1;

  // prevent range deletions from being dropped due to becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();

  // Range del [0, 50) in memtable
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(50)));

  // Out of order range del overlaps memtable, so flush is required before file
  // is ingested into L0
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {60, 90}, {ValueType::kTypeValue, ValueType::kTypeValue},
      {{65, 70}, {45, 50}}, file_id++,
      true /* verify_checksums_before_ingest */, &true_data));
  ASSERT_EQ(2, true_data.size());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(kNumLevels - 1));
  VerifyDBFromMap(true_data);

  // Compact to L6
  MoveFilesToLevel(kNumLevels - 1);
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 1));
  VerifyDBFromMap(true_data);

  // Ingest a file containing out of order range dels that cover nothing
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {151, 175}, {ValueType::kTypeValue, ValueType::kTypeValue},
      {{160, 200}, {120, 180}}, file_id++,
      true /* verify_checksums_before_ingest */, &true_data));
  ASSERT_EQ(4, true_data.size());
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(2, NumTableFilesAtLevel(kNumLevels - 1));
  VerifyDBFromMap(true_data);

  // Ingest a file containing out of order range dels that cover keys in L6
  ASSERT_OK(GenerateAndAddExternalFile(
      options, {}, {}, {{190, 200}, {170, 180}, {55, 65}}, file_id++,
      true /* verify_checksums_before_ingest */, &true_data));
  ASSERT_EQ(2, true_data.size());
  ASSERT_EQ(1, NumTableFilesAtLevel(kNumLevels - 2));
  ASSERT_EQ(2, NumTableFilesAtLevel(kNumLevels - 1));
  VerifyDBFromMap(true_data);

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(ExternalSSTFileBasicTest, RangeDeletionEndComesBeforeStart) {
  Options options = CurrentOptions();
  SstFileWriter sst_file_writer(EnvOptions(), options);

  // "file.sst"
  // Verify attempt to delete 300 => 200 fails.
  // Then, verify attempt to delete 300 => 300 succeeds but writes nothing.
  // Afterwards, verify attempt to delete 300 => 400 works normally.
  std::string file = sst_files_dir_ + "file.sst";
  ASSERT_OK(sst_file_writer.Open(file));
  ASSERT_TRUE(
      sst_file_writer.DeleteRange(Key(300), Key(200)).IsInvalidArgument());
  ASSERT_OK(sst_file_writer.DeleteRange(Key(300), Key(300)));
  ASSERT_OK(sst_file_writer.DeleteRange(Key(300), Key(400)));
  ExternalSstFileInfo file_info;
  Status s = sst_file_writer.Finish(&file_info);
  ASSERT_OK(s) << s.ToString();
  ASSERT_EQ(file_info.file_path, file);
  ASSERT_EQ(file_info.num_entries, 0);
  ASSERT_EQ(file_info.smallest_key, "");
  ASSERT_EQ(file_info.largest_key, "");
  ASSERT_EQ(file_info.num_range_del_entries, 1);
  ASSERT_EQ(file_info.smallest_range_del_key, Key(300));
  ASSERT_EQ(file_info.largest_range_del_key, Key(400));
}

TEST_P(ExternalSSTFileBasicTest, IngestFileWithBadBlockChecksum) {
  bool verify_checksums_before_ingest = GetParam();
  if (!verify_checksums_before_ingest) {
    ROCKSDB_GTEST_BYPASS("Bypassing test when !verify_checksums_before_ingest");
    return;
  }
  bool change_checksum_called = false;
  const auto& change_checksum = [&](void* arg) {
    if (!change_checksum_called) {
      char* buf = static_cast<char*>(arg);
      assert(nullptr != buf);
      buf[0] ^= 0x1;
      change_checksum_called = true;
    }
  };
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::WriteMaybeCompressedBlock:TamperWithChecksum",
      change_checksum);
  SyncPoint::GetInstance()->EnableProcessing();
  int file_id = 0;
  do {
    Options options = CurrentOptions();
    DestroyAndReopen(options);
    std::map<std::string, std::string> true_data;
    Status s = GenerateAndAddExternalFile(
        options, {1, 2, 3, 4, 5, 6}, ValueType::kTypeValue, file_id++,
        /*verify_checksums_before_ingest=*/true, &true_data);
    ASSERT_NOK(s);
    change_checksum_called = false;
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_P(ExternalSSTFileBasicTest, IngestFileWithCorruptedDataBlock) {
  if (!random_rwfile_supported_) {
    ROCKSDB_GTEST_SKIP("Test requires NewRandomRWFile support");
    return;
  }
  SyncPoint::GetInstance()->DisableProcessing();
  int file_id = 0;
  EnvOptions env_options;
  Random rnd(301);
  do {
    Options options = CurrentOptions();
    options.compression = kNoCompression;
    BlockBasedTableOptions table_options;
    table_options.block_size = 4 * 1024;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    std::string file_path = sst_files_dir_ + std::to_string(file_id++);
    SstFileWriter sst_file_writer(env_options, options);
    Status s = sst_file_writer.Open(file_path);
    ASSERT_OK(s);
    // This should write more than 2 data blocks.
    for (int i = 0; i != 100; ++i) {
      std::string key = Key(i);
      std::string value = rnd.RandomString(200);
      ASSERT_OK(sst_file_writer.Put(key, value));
    }
    ASSERT_OK(sst_file_writer.Finish());
    {
      // Get file size
      uint64_t file_size = 0;
      ASSERT_OK(env_->GetFileSize(file_path, &file_size));
      ASSERT_GT(file_size, 8);
      std::unique_ptr<RandomRWFile> rwfile;
      ASSERT_OK(env_->NewRandomRWFile(file_path, &rwfile, EnvOptions()));
      // Corrupt the second data block.
      // We need to corrupt a non-first and non-last data block
      // since we access them to get smallest and largest internal
      // key in the file in GetIngestedFileInfo().
      const uint64_t offset = 5000;
      char scratch[8] = {0};
      Slice buf;
      ASSERT_OK(rwfile->Read(offset, sizeof(scratch), &buf, scratch));
      scratch[0] ^= 0xff;  // flip one bit
      ASSERT_OK(rwfile->Write(offset, buf));
    }
    // Ingest file.
    IngestExternalFileOptions ifo;
    ifo.verify_checksums_before_ingest = GetParam();
    s = db_->IngestExternalFile({file_path}, ifo);
    if (ifo.verify_checksums_before_ingest) {
      ASSERT_NOK(s);
    } else {
      ASSERT_OK(s);
    }
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_P(ExternalSSTFileBasicTest, IngestExternalFileWithCorruptedPropsBlock) {
  bool verify_checksums_before_ingest = GetParam();
  if (!verify_checksums_before_ingest) {
    ROCKSDB_GTEST_BYPASS("Bypassing test when !verify_checksums_before_ingest");
    return;
  }
  if (!random_rwfile_supported_) {
    ROCKSDB_GTEST_SKIP("Test requires NewRandomRWFile support");
    return;
  }
  uint64_t props_block_offset = 0;
  size_t props_block_size = 0;
  const auto& get_props_block_offset = [&](void* arg) {
    props_block_offset = *static_cast<uint64_t*>(arg);
  };
  const auto& get_props_block_size = [&](void* arg) {
    props_block_size = *static_cast<uint64_t*>(arg);
  };
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::WritePropertiesBlock:GetPropsBlockOffset",
      get_props_block_offset);
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTableBuilder::WritePropertiesBlock:GetPropsBlockSize",
      get_props_block_size);
  SyncPoint::GetInstance()->EnableProcessing();
  int file_id = 0;
  Random64 rand(time(nullptr));
  do {
    std::string file_path = sst_files_dir_ + std::to_string(file_id++);
    Options options = CurrentOptions();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    Status s = sst_file_writer.Open(file_path);
    ASSERT_OK(s);
    for (int i = 0; i != 100; ++i) {
      std::string key = Key(i);
      std::string value = Key(i) + std::to_string(0);
      ASSERT_OK(sst_file_writer.Put(key, value));
    }
    ASSERT_OK(sst_file_writer.Finish());

    {
      std::unique_ptr<RandomRWFile> rwfile;
      ASSERT_OK(env_->NewRandomRWFile(file_path, &rwfile, EnvOptions()));
      // Manually corrupt the file
      ASSERT_GT(props_block_size, 8);
      uint64_t offset =
          props_block_offset + rand.Next() % (props_block_size - 8);
      char scratch[8] = {0};
      Slice buf;
      ASSERT_OK(rwfile->Read(offset, sizeof(scratch), &buf, scratch));
      scratch[0] ^= 0xff;  // flip one bit
      ASSERT_OK(rwfile->Write(offset, buf));
    }

    // Ingest file.
    IngestExternalFileOptions ifo;
    ifo.verify_checksums_before_ingest = true;
    s = db_->IngestExternalFile({file_path}, ifo);
    ASSERT_NOK(s);
  } while (ChangeOptionsForFileIngestionTest());
}

TEST_F(ExternalSSTFileBasicTest, OverlappingFiles) {
  Options options = CurrentOptions();

  std::vector<std::string> files;
  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file1 = sst_files_dir_ + "file1.sst";
    ASSERT_OK(sst_file_writer.Open(file1));
    ASSERT_OK(sst_file_writer.Put("a", "a1"));
    ASSERT_OK(sst_file_writer.Put("i", "i1"));
    ExternalSstFileInfo file1_info;
    ASSERT_OK(sst_file_writer.Finish(&file1_info));
    files.push_back(std::move(file1));
  }
  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.Put("i", "i2"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));
  }

  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file3 = sst_files_dir_ + "file3.sst";
    ASSERT_OK(sst_file_writer.Open(file3));
    ASSERT_OK(sst_file_writer.Put("k", "k1"));
    ASSERT_OK(sst_file_writer.Put("m", "m1"));
    ExternalSstFileInfo file3_info;
    ASSERT_OK(sst_file_writer.Finish(&file3_info));
    files.push_back(std::move(file3));
  }

  // This could be ingested to the same level as file3 and file4, but the
  // greedy/simple overlap check relegates it to a later level
  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file4 = sst_files_dir_ + "file4.sst";
    ASSERT_OK(sst_file_writer.Open(file4));
    ASSERT_OK(sst_file_writer.Put("j", "j1"));
    ExternalSstFileInfo file4_info;
    ASSERT_OK(sst_file_writer.Finish(&file4_info));
    files.push_back(std::move(file4));
  }

  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file5 = sst_files_dir_ + "file5.sst";
    ASSERT_OK(sst_file_writer.Open(file5));
    ASSERT_OK(sst_file_writer.Put("i", "i3"));
    ExternalSstFileInfo file5_info;
    ASSERT_OK(sst_file_writer.Finish(&file5_info));
    files.push_back(std::move(file5));
  }

  IngestExternalFileOptions ifo;
  ifo.allow_global_seqno = false;
  ASSERT_NOK(db_->IngestExternalFile(files, ifo));
  ifo.allow_global_seqno = true;
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  ASSERT_EQ(Get("a"), "a1");
  ASSERT_EQ(Get("i"), "i3");
  ASSERT_EQ(Get("j"), "j1");
  ASSERT_EQ(Get("k"), "k1");
  ASSERT_EQ(Get("m"), "m1");

  int total_keys = 0;
  Iterator* iter = db_->NewIterator(ReadOptions());
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_OK(iter->status());
    total_keys++;
  }
  ASSERT_OK(iter->status());
  delete iter;
  ASSERT_EQ(total_keys, 5);

  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  ASSERT_EQ(2, NumTableFilesAtLevel(5));
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
}

class CompactionJobStatsCheckerForFilteredFiles : public EventListener {
 public:
  CompactionJobStatsCheckerForFilteredFiles(
      int num_input_files, int num_input_files_at_output_level,
      int num_filtered_input_files,
      int num_filtered_input_files_at_output_level)
      : num_input_files_(num_input_files),
        num_input_files_at_output_level_(num_input_files_at_output_level),
        num_filtered_input_files_(num_filtered_input_files),
        num_filtered_input_files_at_output_level_(
            num_filtered_input_files_at_output_level) {}

  void OnCompactionCompleted(DB* /*db*/, const CompactionJobInfo& ci) override {
    std::lock_guard<std::mutex> lock(mutex_);
    ASSERT_EQ(num_input_files_, ci.stats.num_input_files);
    ASSERT_EQ(num_input_files_at_output_level_,
              ci.stats.num_input_files_at_output_level);
    ASSERT_EQ(num_filtered_input_files_, ci.stats.num_filtered_input_files);
    ASSERT_EQ(num_filtered_input_files_at_output_level_,
              ci.stats.num_filtered_input_files_at_output_level);
    ASSERT_EQ(ci.stats.total_skipped_input_bytes,
              expected_compaction_skipped_file_size_);
  }

  void SetExpectedCompactionSkippedFileSize(uint64_t expected_size) {
    std::lock_guard<std::mutex> lock(mutex_);
    expected_compaction_skipped_file_size_ = expected_size;
  }

 private:
  int num_input_files_ = 0;
  int num_input_files_at_output_level_ = 0;
  int num_filtered_input_files_ = 0;
  int num_filtered_input_files_at_output_level_ = 0;
  std::mutex mutex_;
  uint64_t expected_compaction_skipped_file_size_ = 0;
};

TEST_F(ExternalSSTFileBasicTest, AtomicReplaceDataWithStandaloneRangeDeletion) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  int kCompactionNumInputFiles = 1;
  int kCompactionNumInputFilesAtOutputLevel = 0;
  int kCompactionNumFilteredInputFiles = 2;
  int kCompactionNumFilteredInputFilesAtOutputLevel = 2;
  auto compaction_listener =
      std::make_shared<CompactionJobStatsCheckerForFilteredFiles>(
          kCompactionNumInputFiles, kCompactionNumInputFilesAtOutputLevel,
          kCompactionNumFilteredInputFiles,
          kCompactionNumFilteredInputFilesAtOutputLevel);
  options.listeners.push_back(compaction_listener);
  DestroyAndReopen(options);

  size_t compaction_skipped_file_size = 0;
  std::vector<std::string> files;
  {
    // Writes first version of data in range partitioned files.
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file1 = sst_files_dir_ + "file1.sst";
    ASSERT_OK(sst_file_writer.Open(file1));
    ASSERT_OK(sst_file_writer.Put("a", "a1"));
    ASSERT_OK(sst_file_writer.Put("b", "b1"));
    ExternalSstFileInfo file1_info;
    ASSERT_OK(sst_file_writer.Finish(&file1_info));
    compaction_skipped_file_size += file1_info.file_size;
    files.push_back(std::move(file1));

    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.Put("x", "x1"));
    ASSERT_OK(sst_file_writer.Put("y", "y1"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    compaction_skipped_file_size += file2_info.file_size;
    files.push_back(std::move(file2));
    compaction_listener->SetExpectedCompactionSkippedFileSize(
        compaction_skipped_file_size);
  }

  IngestExternalFileOptions ifo;
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  ASSERT_EQ(Get("a"), "a1");
  ASSERT_EQ(Get("b"), "b1");
  ASSERT_EQ(Get("x"), "x1");
  ASSERT_EQ(Get("y"), "y1");
  ASSERT_EQ(2, NumTableFilesAtLevel(6));

  {
    // Atomically delete old version of data with one range delete file.
    // And a new batch of range partitioned files with new version of data.
    files.clear();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.DeleteRange("a", "z"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));

    std::string file3 = sst_files_dir_ + "file3.sst";
    ASSERT_OK(sst_file_writer.Open(file3));
    ASSERT_OK(sst_file_writer.Put("a", "a2"));
    ASSERT_OK(sst_file_writer.Put("b", "b2"));
    ExternalSstFileInfo file3_info;
    ASSERT_OK(sst_file_writer.Finish(&file3_info));
    files.push_back(std::move(file3));

    std::string file4 = sst_files_dir_ + "file4.sst";
    ASSERT_OK(sst_file_writer.Open(file4));
    ASSERT_OK(sst_file_writer.Put("x", "x2"));
    ASSERT_OK(sst_file_writer.Put("y", "y2"));
    ExternalSstFileInfo file4_info;
    ASSERT_OK(sst_file_writer.Finish(&file4_info));
    files.push_back(std::move(file4));
  }

  const Snapshot* snapshot = db_->GetSnapshot();

  auto seqno_before_ingestion = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  // Overlapping files each occupy one new sequence number.
  ASSERT_EQ(db_->GetLatestSequenceNumber(), seqno_before_ingestion + 3);

  // Check old version of data, big range deletion, new version of data are
  // on separate levels.
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
  ASSERT_EQ(1, NumTableFilesAtLevel(5));
  ASSERT_EQ(2, NumTableFilesAtLevel(6));

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
  ASSERT_EQ(1, NumTableFilesAtLevel(5));
  ASSERT_EQ(2, NumTableFilesAtLevel(6));

  bool compaction_iter_input_checked = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::MakeInputIterator:NewCompactionMergingIterator",
      [&](void* arg) {
        size_t* num_input_files = static_cast<size_t*>(arg);
        EXPECT_EQ(1, *num_input_files);
        compaction_iter_input_checked = true;
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();
  db_->ReleaseSnapshot(snapshot);

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_EQ(0, NumTableFilesAtLevel(6));
  ASSERT_TRUE(compaction_iter_input_checked);

  ASSERT_EQ(Get("a"), "a2");
  ASSERT_EQ(Get("b"), "b2");
  ASSERT_EQ(Get("x"), "x2");
  ASSERT_EQ(Get("y"), "y2");

  VerifyInputFilesInternalStatsForOutputLevel(
      /*output_level*/ 6,
      kCompactionNumInputFiles - kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFiles -
          kCompactionNumFilteredInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFilesAtOutputLevel,
      /*bytes_skipped_non_output_levels*/ 0,
      /*bytes_skipped_output_level*/ compaction_skipped_file_size);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(ExternalSSTFileBasicTest,
       PartiallyReplaceDataWithOneStandaloneRangeDeletion) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  int kCompactionNumInputFiles = 2;
  int kCompactionNumInputFilesAtOutputLevel = 1;
  int kCompactionNumFilteredInputFiles = 1;
  int kCompactionNumFilteredInputFilesAtOutputLevel = 1;
  auto compaction_listener =
      std::make_shared<CompactionJobStatsCheckerForFilteredFiles>(
          kCompactionNumInputFiles, kCompactionNumInputFilesAtOutputLevel,
          kCompactionNumFilteredInputFiles,
          kCompactionNumFilteredInputFilesAtOutputLevel);
  options.listeners.push_back(compaction_listener);
  DestroyAndReopen(options);

  std::vector<std::string> files;
  size_t compaction_skipped_file_size = 0;
  {
    // Writes first version of data in range partitioned files.
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file1 = sst_files_dir_ + "file1.sst";
    ASSERT_OK(sst_file_writer.Open(file1));
    ASSERT_OK(sst_file_writer.Put("a", "a1"));
    ASSERT_OK(sst_file_writer.Put("b", "b1"));
    ExternalSstFileInfo file1_info;
    ASSERT_OK(sst_file_writer.Finish(&file1_info));
    compaction_skipped_file_size += file1_info.file_size;
    files.push_back(std::move(file1));
    compaction_listener->SetExpectedCompactionSkippedFileSize(
        compaction_skipped_file_size);

    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.Put("x", "x1"));
    ASSERT_OK(sst_file_writer.Put("y", "y"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));
  }

  IngestExternalFileOptions ifo;
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  ASSERT_EQ(Get("a"), "a1");
  ASSERT_EQ(Get("b"), "b1");
  ASSERT_EQ(Get("x"), "x1");
  ASSERT_EQ(Get("y"), "y");
  ASSERT_EQ(2, NumTableFilesAtLevel(6));

  {
    // Partially delete old version of data with one range delete file. And
    // add new version of data for deleted range.
    files.clear();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.DeleteRange("a", "y"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));
    std::string file3 = sst_files_dir_ + "file3.sst";
    ASSERT_OK(sst_file_writer.Open(file3));
    ASSERT_OK(sst_file_writer.Put("a", "a2"));
    ASSERT_OK(sst_file_writer.Put("b", "b2"));
    ExternalSstFileInfo file3_info;
    ASSERT_OK(sst_file_writer.Finish(&file3_info));
    files.push_back(std::move(file3));
    std::string file4 = sst_files_dir_ + "file4.sst";
    ASSERT_OK(sst_file_writer.Open(file4));
    ASSERT_OK(sst_file_writer.Put("h", "h1"));
    ASSERT_OK(sst_file_writer.Put("x", "x2"));
    ExternalSstFileInfo file4_info;
    ASSERT_OK(sst_file_writer.Finish(&file4_info));
    files.push_back(std::move(file4));
  }

  bool compaction_iter_input_checked = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::MakeInputIterator:NewCompactionMergingIterator",
      [&](void* arg) {
        size_t* num_input_files = static_cast<size_t*>(arg);
        EXPECT_EQ(2, *num_input_files);
        compaction_iter_input_checked = true;
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_->IngestExternalFile(files, ifo));

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  ASSERT_TRUE(compaction_iter_input_checked);

  ASSERT_EQ(Get("a"), "a2");
  ASSERT_EQ(Get("b"), "b2");
  ASSERT_EQ(Get("h"), "h1");
  ASSERT_EQ(Get("x"), "x2");
  ASSERT_EQ(Get("y"), "y");

  VerifyInputFilesInternalStatsForOutputLevel(
      /*output_level*/ 6,
      kCompactionNumInputFiles - kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFiles -
          kCompactionNumFilteredInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFilesAtOutputLevel,
      /*bytes_skipped_non_output_levels*/ 0,
      /*bytes_skipped_output_level*/ compaction_skipped_file_size);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceRangeGeneratesTombstoneForPartialOverlap) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  DestroyAndReopen(options);

  SstFileWriter sst_file_writer(EnvOptions(), options);
  std::vector<std::string> old_files;
  for (const auto& file_contents :
       std::vector<std::vector<std::pair<std::string, std::string>>>{
           {{"a", "old-a"}, {"c", "old-c"}},
           {{"d", "old-d"}},
           {{"e", "old-e"}, {"f", "old-f"}, {"h", "old-h"}}}) {
    std::string file_path =
        sst_files_dir_ + "old-" + std::to_string(old_files.size()) + ".sst";
    ASSERT_OK(sst_file_writer.Open(file_path));
    for (const auto& [key, value] : file_contents) {
      ASSERT_OK(sst_file_writer.Put(key, value));
    }
    ASSERT_OK(sst_file_writer.Finish());
    old_files.push_back(std::move(file_path));
  }
  ASSERT_OK(db_->IngestExternalFile(old_files, IngestExternalFileOptions()));
  ASSERT_EQ("0,0,0,0,0,0,3", FilesPerLevel());

  const std::string replacement_file = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(sst_file_writer.Open(replacement_file));
  ASSERT_OK(sst_file_writer.Put("b", "new-b"));
  ASSERT_OK(sst_file_writer.Put("e", "new-e"));
  ASSERT_OK(sst_file_writer.Finish());

  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {replacement_file};
  arg.options.snapshot_consistency = false;
  arg.atomic_replace_range = {{"b", "f"}};

  arg.options.allow_global_seqno = false;
  Status status = db_->IngestExternalFiles({arg});
  ASSERT_TRUE(status.IsInvalidArgument()) << status.ToString();

  arg.options.allow_global_seqno = true;
  arg.options.fail_if_not_bottommost_level = true;
  status = db_->IngestExternalFiles({arg});
  ASSERT_TRUE(status.IsTryAgain()) << status.ToString();

  arg.options.fail_if_not_bottommost_level = false;
  const Snapshot* snapshot = db_->GetSnapshot();
  const SequenceNumber seqno_before_ingestion = db_->GetLatestSequenceNumber();
  ASSERT_OK(db_->IngestExternalFiles({arg}));
  ASSERT_EQ(seqno_before_ingestion + 2, db_->GetLatestSequenceNumber());

  ASSERT_EQ("old-a", Get("a"));
  ASSERT_EQ("new-b", Get("b"));
  ASSERT_EQ("NOT_FOUND", Get("c"));
  ASSERT_EQ("NOT_FOUND", Get("d"));
  ASSERT_EQ("new-e", Get("e"));
  ASSERT_EQ("old-f", Get("f"));
  ASSERT_EQ("old-h", Get("h"));
  ASSERT_EQ("0,0,0,0,1,1,2", FilesPerLevel());

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,1,1,2", FilesPerLevel());

  ReadOptions snapshot_read_options;
  snapshot_read_options.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db_->Get(snapshot_read_options, "c", &value));
  ASSERT_EQ("old-c", value);
  ASSERT_OK(db_->Get(snapshot_read_options, "e", &value));
  ASSERT_EQ("old-e", value);

  db_->ReleaseSnapshot(snapshot);
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ("0,0,0,0,1,0,1", FilesPerLevel());
  ASSERT_EQ("NOT_FOUND", Get("c"));
  ASSERT_EQ("new-e", Get("e"));
  ASSERT_EQ("old-f", Get("f"));
}

// A universal L0->L0 compaction (always the case with num_levels=1) must not
// pick a file that a concurrent atomic-replace ingestion is deleting while the
// ingestion has released the DB mutex to write its MANIFEST record.
TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceRangeRacesWithIntraL0UniversalCompaction) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  options.num_levels = 1;
  options.level0_file_num_compaction_trigger = 3;
  options.force_consistency_checks = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Put("b", "old-b"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("c", "old-c"));
  ASSERT_OK(Put("d", "old-d"));
  ASSERT_OK(Flush());

  std::atomic<bool> committing{false};
  const auto ingest_thread_id = std::this_thread::get_id();
  SyncPoint::GetInstance()->LoadDependency(
      {{"AtomicReplaceRangeCompactionRace:ManifestWrite",
        "BackgroundCallCompaction:0"},
       {"DBImpl::BackgroundCompaction():AfterPickCompaction",
        "AtomicReplaceRangeCompactionRace:CompactionPicked"}});
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (!committing.load() ||
            std::this_thread::get_id() != ingest_thread_id) {
          return;
        }
        // DB mutex is released here. Let the queued background compaction
        // pick from the current version, which still contains the file this
        // ingestion is deleting.
        TEST_SYNC_POINT("AtomicReplaceRangeCompactionRace:ManifestWrite");
        // The picker can return no compaction when the replaced file is busy.
        TEST_SYNC_POINT("AtomicReplaceRangeCompactionRace:CompactionPicked");
      });
  // Only the MANIFEST write of the commit phase, not of the prepare phase.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AddFile:MutexLock", [&](void*) {
        if (std::this_thread::get_id() == ingest_thread_id) {
          committing.store(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // The third L0 file triggers a compaction that is held before picking.
  ASSERT_OK(Put("x", "old-x"));
  ASSERT_OK(Put("y", "old-y"));
  ASSERT_OK(Flush());

  SstFileWriter sst_file_writer(EnvOptions(), options);
  const std::string replacement_file = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(sst_file_writer.Open(replacement_file));
  ASSERT_OK(sst_file_writer.Put("c", "new-c"));
  ASSERT_OK(sst_file_writer.Finish());

  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {replacement_file};
  arg.options.snapshot_consistency = false;
  // Fully contains the L0 file with "c" and "d", so it is deleted.
  arg.atomic_replace_range = {{"c", "e"}};
  ASSERT_OK(db_->IngestExternalFiles({arg}));
  committing.store(false);

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ("old-a", Get("a"));
  ASSERT_EQ("new-c", Get("c"));
  ASSERT_EQ("NOT_FOUND", Get("d"));
  ASSERT_EQ("old-x", Get("x"));
}

TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceFullRangeRacesWithDeleteFilesInRanges) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  options.num_levels = 2;
  options.disable_auto_compactions = true;
  options.force_consistency_checks = true;
  DestroyAndReopen(options);

  SstFileWriter sst_file_writer(EnvOptions(), options);
  std::vector<std::string> old_files;
  for (const auto& file_contents :
       std::vector<std::vector<std::pair<std::string, std::string>>>{
           {{"a", "old-a"}, {"b", "old-b"}},
           {{"c", "old-c"}, {"d", "old-d"}}}) {
    std::string file_path =
        sst_files_dir_ + "old-" + std::to_string(old_files.size()) + ".sst";
    ASSERT_OK(sst_file_writer.Open(file_path));
    for (const auto& [key, value] : file_contents) {
      ASSERT_OK(sst_file_writer.Put(key, value));
    }
    ASSERT_OK(sst_file_writer.Finish());
    old_files.push_back(std::move(file_path));
  }
  ASSERT_OK(db_->IngestExternalFile(old_files, IngestExternalFileOptions()));
  ASSERT_EQ("0,2", FilesPerLevel());

  const std::string replacement_file = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(sst_file_writer.Open(replacement_file));
  ASSERT_OK(sst_file_writer.Put("c", "new-c"));
  ASSERT_OK(sst_file_writer.Finish());

  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {replacement_file};
  arg.options.snapshot_consistency = false;
  arg.atomic_replace_range = {{nullptr, nullptr}};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareFileIngestion({arg}, &handle));
  std::vector<std::unique_ptr<FileIngestionHandle>> handles;
  handles.push_back(std::move(handle));

  Status ingestion_status;
  ColumnFamilyMetaData metadata;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        SyncPoint::GetInstance()->DisableProcessing();
        // Commit while deletion owns the file and has released the DB mutex.
        ingestion_status = db_->CommitFileIngestionHandles(std::move(handles));
        db_->GetColumnFamilyMetaData(&metadata);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const RangeOpt range{"c", "e"};
  ASSERT_OK(dbfull()->DeleteFilesInRanges(db_->DefaultColumnFamily(), &range, 1,
                                          /*include_end=*/false));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_TRUE(ingestion_status.IsInvalidArgument())
      << ingestion_status.ToString();
  ASSERT_EQ(2U, metadata.levels[1].files.size());
  ASSERT_FALSE(metadata.levels[1].files[0].being_compacted);
  ASSERT_TRUE(metadata.levels[1].files[1].being_compacted);
  ASSERT_EQ("old-a", Get("a"));
  ASSERT_EQ("NOT_FOUND", Get("c"));
  ASSERT_OK(dbfull()->TEST_GetBGError());

  ASSERT_OK(db_->IngestExternalFiles({arg}));
  ASSERT_EQ("NOT_FOUND", Get("a"));
  ASSERT_EQ("new-c", Get("c"));
  ASSERT_OK(dbfull()->TEST_GetBGError());
}

namespace {
using KVs = std::vector<std::pair<std::string, std::string>>;

// Writes `kvs` (in key order) into a new SST file at `path`.
Status WriteSstFile(const Options& options, const std::string& path,
                    const KVs& kvs) {
  SstFileWriter writer(EnvOptions(), options);
  Status s = writer.Open(path);
  for (const auto& [key, value] : kvs) {
    if (s.ok()) {
      s = writer.Put(key, value);
    }
  }
  if (s.ok()) {
    s = writer.Finish();
  }
  return s;
}

// Replaces all SST files of `cfh` with the file at `path`, keeping the old
// files for older snapshots.
Status ReplaceKeepHistory(DBImpl* db, ColumnFamilyHandle* cfh,
                          const std::string& path) {
  IngestExternalFileArg arg;
  arg.column_family = cfh;
  arg.external_files = {path};
  arg.atomic_replace_range = {{nullptr, nullptr}};
  return db->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
}

size_t NumReplacedVersions(DBImpl* db, ColumnFamilyHandle* cfh) {
  InstrumentedMutexLock l(db->mutex());
  return static_cast_with_check<ColumnFamilyHandleImpl>(cfh)
      ->cfd()
      ->NumReplacedVersions();
}

// ReleaseSnapshot() takes no DB mutex, so it leaves the drop of unused
// replaced Versions to the next DB mutex holder that processes snapshot
// releases. WaitForCompact() is one of them. The purge then deletes the files
// of the dropped Versions.
void DropAfterRelease(DBImpl* db) {
  ASSERT_OK(db->WaitForCompact(WaitForCompactOptions()));
  db->TEST_DeleteObsoleteFiles();
  ASSERT_OK(db->TEST_WaitForPurge());
}

std::vector<std::string> LiveSstFiles(DB* db, ColumnFamilyHandle* cfh) {
  ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(cfh, &meta);
  std::vector<std::string> files;
  for (const auto& level : meta.levels) {
    for (const auto& file : level.files) {
      files.push_back(file.directory + "/" + file.relative_filename);
    }
  }
  return files;
}
}  // namespace

// A snapshot taken before a whole-CF replacement keeps reading the old data,
// including a key that only the old data has, and does not see a key that
// only the replacement has. Newer snapshots and reads without a snapshot read
// the replacement and later writes. Another column family is not affected.
TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryGetRoutesBySnapshot) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"other"}, options);

  ASSERT_OK(Put(0, "a", "old-a"));
  ASSERT_OK(Put(0, "b", "old-b"));
  ASSERT_OK(Flush(0));
  // Unflushed write: the replacement flushes it into the old data.
  ASSERT_OK(Put(0, "m", "old-m"));
  ASSERT_OK(Put(1, "x", "other-x"));
  const std::vector<std::string> old_files =
      LiveSstFiles(db_.get(), handles_[0]);
  ASSERT_EQ(1U, old_files.size());

  const Snapshot* s1 = db_->GetSnapshot();

  const std::string replacement = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(
      WriteSstFile(options, replacement, {{"b", "new-b"}, {"c", "new-c"}}));

  // The public API with the default snapshot_consistency = true.
  IngestExternalFileArg arg;
  arg.column_family = handles_[0];
  arg.external_files = {replacement};
  arg.atomic_replace_range = {{nullptr, nullptr}};
  ASSERT_TRUE(arg.options.snapshot_consistency);
  ASSERT_OK(db_->IngestExternalFiles({arg}));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  // The cutoff C is the first sequence number after s1. The replacement
  // reserves it; the file keeps the base sequence number 0. A snapshot taken
  // now is at exactly C.
  const SequenceNumber cutoff = s1->GetSequenceNumber() + 1;
  ASSERT_EQ(cutoff, db_->GetLatestSequenceNumber());
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  for (const auto& file : live) {
    if (file.column_family_name == kDefaultColumnFamilyName) {
      ASSERT_EQ(0U, file.smallest_seqno);
      ASSERT_EQ(0U, file.largest_seqno);
    }
  }
  const Snapshot* s_cutoff = db_->GetSnapshot();
  ASSERT_EQ(cutoff, s_cutoff->GetSequenceNumber());
  ASSERT_OK(Put(0, "d", "post-d"));
  const Snapshot* s2 = db_->GetSnapshot();

  // Exactly at the cutoff: the replacement, without later writes.
  ASSERT_EQ("NOT_FOUND", Get(0, "a", s_cutoff));
  ASSERT_EQ("new-b", Get(0, "b", s_cutoff));
  ASSERT_EQ("NOT_FOUND", Get(0, "d", s_cutoff));
  db_->ReleaseSnapshot(s_cutoff);

  // A routed read reports a newer version (the replacement) and returns the
  // old value. A read that is not routed tracks as in base.
  {
    ReadOptions ro;
    ro.snapshot = s1;
    OutputMetadata metadata;
    metadata.WantNewerVersionPresent();
    std::string value;
    ASSERT_OK(db_->GetWithMetadata(ro, handles_[0], "b", &value, &metadata));
    ASSERT_EQ("old-b", value);
    ASSERT_TRUE(metadata.newer_version_present.value());
    ro.snapshot = s2;
    metadata.WantNewerVersionPresent();
    ASSERT_OK(db_->GetWithMetadata(ro, handles_[0], "b", &value, &metadata));
    ASSERT_EQ("new-b", value);
    ASSERT_FALSE(metadata.newer_version_present.value());
  }

  // Old snapshot: old data only.
  ASSERT_EQ("old-a", Get(0, "a", s1));
  ASSERT_EQ("old-b", Get(0, "b", s1));
  ASSERT_EQ("old-m", Get(0, "m", s1));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", s1));
  ASSERT_EQ("NOT_FOUND", Get(0, "d", s1));
  ASSERT_EQ("other-x", Get(1, "x", s1));

  // New snapshot and latest: replacement plus later writes.
  for (const Snapshot* snap : {s2, static_cast<const Snapshot*>(nullptr)}) {
    SCOPED_TRACE(snap == nullptr ? "latest" : "s2");
    ASSERT_EQ("NOT_FOUND", Get(0, "a", snap));
    ASSERT_EQ("new-b", Get(0, "b", snap));
    ASSERT_EQ("new-c", Get(0, "c", snap));
    ASSERT_EQ("post-d", Get(0, "d", snap));
    ASSERT_EQ("NOT_FOUND", Get(0, "m", snap));
    ASSERT_EQ("other-x", Get(1, "x", snap));
  }

  // The old file stays while s1 lives, and is deleted after.
  ASSERT_OK(env_->FileExists(old_files[0]));
  db_->ReleaseSnapshot(s2);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_OK(env_->FileExists(old_files[0]));
  db_->ReleaseSnapshot(s1);
  // The release itself drops nothing.
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  // The old file is deleted.
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files[0]).code());
  ASSERT_EQ("new-b", Get(0, "b"));
}

// Without a snapshot, the replaced Version is dropped at once. The
// replacement still gets a new sequence number, the cutoff.
TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryWithoutSnapshot) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());
  const std::vector<std::string> old_files =
      LiveSstFiles(db_.get(), db_->DefaultColumnFamily());
  ASSERT_EQ(1U, old_files.size());
  const SequenceNumber last_seq = db_->GetLatestSequenceNumber();

  const std::string replacement = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(WriteSstFile(options, replacement, {{"b", "new-b"}}));
  ASSERT_OK(
      ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), replacement));

  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), db_->DefaultColumnFamily()));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files[0]).code());
  // The cutoff is reserved and published, and survives a reopen; the file
  // keeps sequence number 0.
  ASSERT_EQ(last_seq + 1, db_->GetLatestSequenceNumber());
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  ASSERT_EQ(1U, live.size());
  ASSERT_EQ(0U, live[0].smallest_seqno);
  ASSERT_EQ(0U, live[0].largest_seqno);
  ASSERT_EQ("NOT_FOUND", Get("a"));
  ASSERT_EQ("new-b", Get("b"));
  Reopen(options);
  ASSERT_GE(db_->GetLatestSequenceNumber(), last_seq + 1);
  ASSERT_EQ("new-b", Get("b"));
}

// With allow_blocking_flush = false, the replacement fails when only an
// immutable memtable has data (its flush is held), because the replaced
// Version must hold every write below the cutoff. The column family keeps its
// state, and no entry is added.
TEST_F(ExternalSSTFileBasicTest,
       ReplaceKeepHistoryNoBlockingFlushWithImmutableMemtable) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());

  // Hold the background flush until the replacement has returned.
  SyncPoint::GetInstance()->LoadDependency(
      {{"ExternalSSTFileBasicTest::NoBlockingFlush:Returned",
        "DBImpl::BGWorkFlush"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put("i", "old-i"));
  FlushOptions no_wait;
  no_wait.wait = false;
  ASSERT_OK(db_->Flush(no_wait));
  const Snapshot* s1 = db_->GetSnapshot();

  const std::string replacement = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(WriteSstFile(options, replacement, {{"b", "new-b"}}));
  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {replacement};
  arg.atomic_replace_range = {{nullptr, nullptr}};
  arg.options.allow_blocking_flush = false;
  const Status s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  TEST_SYNC_POINT("ExternalSSTFileBasicTest::NoBlockingFlush:Returned");
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();

  ASSERT_EQ(Status::Code::kInvalidArgument, s.code());
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), db_->DefaultColumnFamily()));
  ASSERT_EQ("old-a", Get("a", s1));
  ASSERT_EQ("old-i", Get("i", s1));
  ASSERT_EQ("old-a", Get("a"));
  ASSERT_EQ("old-i", Get("i"));
  ASSERT_EQ("NOT_FOUND", Get("b"));
  db_->ReleaseSnapshot(s1);
}

// Data that is only in an immutable memtable (its flush is held) must be
// flushed before the replacement: the old snapshot reads it, and the held
// flush does not add an old file to the new Version.
TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryFlushesImmutableMemtable) {
  auto run = [&](bool atomic_flush) {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.atomic_flush = atomic_flush;
    DestroyAndReopen(options);

    ASSERT_OK(Put("a", "old-a"));
    ASSERT_OK(Flush());

    // Hold the background flush until the replacement has decided to flush.
    bool need_flush = false;
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::IngestExternalFile:NeedFlush", "DBImpl::BGWorkFlush"}});
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::IngestExternalFile:NeedFlush",
        [&](void* arg) { need_flush = *static_cast<bool*>(arg); });
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_OK(Put("i", "old-i"));
    FlushOptions no_wait;
    no_wait.wait = false;
    ASSERT_OK(db_->Flush(no_wait));
    const Snapshot* s1 = db_->GetSnapshot();

    const std::string replacement = sst_files_dir_ + "replacement.sst";
    ASSERT_OK(WriteSstFile(options, replacement, {{"b", "new-b"}}));
    ASSERT_OK(
        ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), replacement));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->ClearTrace();
    ASSERT_TRUE(need_flush);

    ASSERT_EQ("old-a", Get("a", s1));
    ASSERT_EQ("old-i", Get("i", s1));
    ASSERT_EQ("NOT_FOUND", Get("b", s1));
    ASSERT_EQ("NOT_FOUND", Get("i"));
    ASSERT_EQ("new-b", Get("b"));
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_EQ(1U, LiveSstFiles(db_.get(), db_->DefaultColumnFamily()).size());
    ASSERT_EQ("NOT_FOUND", Get("i"));
    db_->ReleaseSnapshot(s1);
  };
  for (bool atomic_flush : {false, true}) {
    SCOPED_TRACE(atomic_flush ? "atomic_flush" : "no atomic_flush");
    ASSERT_NO_FATAL_FAILURE(run(atomic_flush));
  }
}

// Repeated replacements keep one Version per interval that a live snapshot
// needs. Each snapshot reads the state of its own interval.
TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryRepeated) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = db_->DefaultColumnFamily();

  ASSERT_OK(Put("k", "v0"));
  ASSERT_OK(Put("only0", "x"));
  ASSERT_OK(Flush());
  const Snapshot* s0 = db_->GetSnapshot();
  const Snapshot* s0b = db_->GetSnapshot();

  const std::string file1 = sst_files_dir_ + "r1.sst";
  ASSERT_OK(WriteSstFile(options, file1, {{"k", "v1"}, {"only1", "x"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), cf, file1));
  const Snapshot* s1 = db_->GetSnapshot();

  const std::string file2 = sst_files_dir_ + "r2.sst";
  ASSERT_OK(WriteSstFile(options, file2, {{"k", "v2"}, {"only2", "x"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), cf, file2));
  ASSERT_EQ(2U, NumReplacedVersions(dbfull(), cf));

  auto check_s0 = [&](const Snapshot* snap) {
    ASSERT_EQ("v0", Get("k", snap));
    ASSERT_EQ("x", Get("only0", snap));
    ASSERT_EQ("NOT_FOUND", Get("only1", snap));
    ASSERT_EQ("NOT_FOUND", Get("only2", snap));
  };
  check_s0(s0);
  check_s0(s0b);
  ASSERT_EQ("v1", Get("k", s1));
  ASSERT_EQ("NOT_FOUND", Get("only0", s1));
  ASSERT_EQ("x", Get("only1", s1));
  ASSERT_EQ("NOT_FOUND", Get("only2", s1));
  ASSERT_EQ("v2", Get("k"));
  ASSERT_EQ("NOT_FOUND", Get("only1"));
  ASSERT_EQ("x", Get("only2"));

  // The first interval still has s0b.
  db_->ReleaseSnapshot(s0);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(2U, NumReplacedVersions(dbfull(), cf));
  // Dropping the second interval keeps the routing of s0b correct.
  db_->ReleaseSnapshot(s1);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), cf));
  check_s0(s0b);
  db_->ReleaseSnapshot(s0b);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), cf));
  ASSERT_EQ(1U, LiveSstFiles(db_.get(), cf).size());
  ASSERT_EQ("v2", Get("k"));
}

TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryRejectsUnsupported) {
  Options options = CurrentOptions();
  // FIFO compaction needs max_open_files = -1.
  options.max_open_files = -1;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());
  const std::string replacement = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(WriteSstFile(options, replacement, {{"b", "new-b"}}));

  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {replacement};
  arg.atomic_replace_range = {{"a", "z"}};
  Status s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();

  arg.atomic_replace_range = {{nullptr, nullptr}};
  arg.options.snapshot_consistency = false;
  s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();

  arg.options.snapshot_consistency = true;
  arg.options.allow_db_generated_files = true;
  s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  arg.options.allow_db_generated_files = false;

  // User-defined timestamps.
  ColumnFamilyOptions udt_options(options);
  udt_options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  ColumnFamilyHandle* udt_cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(udt_options, "udt", &udt_cf));
  arg.column_family = udt_cf;
  s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  ASSERT_OK(db_->DropColumnFamily(udt_cf));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(udt_cf));

  // FIFO compaction.
  ColumnFamilyOptions fifo_options(options);
  fifo_options.compaction_style = kCompactionStyleFIFO;
  ColumnFamilyHandle* fifo_cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(fifo_options, "fifo", &fifo_cf));
  arg.column_family = fifo_cf;
  s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  ASSERT_OK(db_->DropColumnFamily(fifo_cf));
  ASSERT_OK(db_->DestroyColumnFamilyHandle(fifo_cf));
  arg.column_family = db_->DefaultColumnFamily();

  // ingest_behind.
  arg.options.ingest_behind = true;
  s = dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kInvalidArgument, s.code()) << s.ToString();
  arg.options.ingest_behind = false;

  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), db_->DefaultColumnFamily()));
  ASSERT_EQ("old-a", Get("a"));

  // WritePrepared transactions use a snapshot checker.
  Close();
  TransactionDBOptions txn_db_options;
  txn_db_options.write_policy = TxnDBWritePolicy::WRITE_PREPARED;
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(TransactionDB::Open(options, txn_db_options, dbname_, &txn_db));
  arg.column_family = txn_db->DefaultColumnFamily();
  s = static_cast_with_check<DBImpl>(txn_db->GetRootDB())
          ->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  delete txn_db;

  // Read-only and secondary instances.
  std::unique_ptr<DB> ro_db;
  ASSERT_OK(DB::OpenForReadOnly(options, dbname_, &ro_db));
  arg.column_family = ro_db->DefaultColumnFamily();
  std::string current_before;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_before));
  s = static_cast_with_check<DBImpl>(ro_db.get())
          ->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  // OpenForReadOnly() returns a CompactedDBImpl here. It has no
  // PrepareFileIngestion() override, so CheckReplaceKeepHistory() rejects the
  // request before anything is written.
  ASSERT_NE(std::string::npos, s.ToString().find("read-only or secondary"))
      << s.ToString();
  std::string current_after;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_after));
  ASSERT_EQ(current_before, current_after);
  ro_db.reset();
  Options secondary_options = options;
  secondary_options.max_open_files = -1;
  std::unique_ptr<DB> secondary_db;
  ASSERT_OK(DB::OpenAsSecondary(secondary_options, dbname_,
                                dbname_ + "_secondary", &secondary_db));
  arg.column_family = secondary_db->DefaultColumnFamily();
  s = static_cast_with_check<DBImpl>(secondary_db.get())
          ->TEST_ReplaceColumnFamilyFilesKeepHistory({arg});
  // A secondary instance rejects every ingestion.
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  secondary_db.reset();
}

// A dropped column family keeps its replaced Versions, so a snapshot read
// through its handle still returns the data at the snapshot.
TEST_F(ExternalSSTFileBasicTest, ReplaceKeepHistoryDropColumnFamily) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(1, "a", "old-a"));
  ASSERT_OK(Flush(1));
  const std::vector<std::string> old_files =
      LiveSstFiles(db_.get(), handles_[1]);
  ASSERT_EQ(1U, old_files.size());
  const Snapshot* s1 = db_->GetSnapshot();

  const std::string replacement = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(WriteSstFile(options, replacement, {{"b", "new-b"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], replacement));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ("old-a", Get(1, "a", s1));

  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_EQ("old-a", Get(1, "a", s1));
  ASSERT_EQ("NOT_FOUND", Get(1, "b", s1));
  ASSERT_EQ("NOT_FOUND", Get(1, "a"));
  ASSERT_EQ("new-b", Get(1, "b"));
  ASSERT_OK(env_->FileExists(old_files[0]));
  db_->ReleaseSnapshot(s1);
  // The entry of the dropped column family is dropped like any other, and
  // the purge deletes its old file.
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files[0]).code());
}

// Fixture for the read-path tests of a whole-CF replacement that keeps the
// replaced Version. Prepare() builds this state for the tests that call it:
//   default CF before the replacement: a=old-a, b=old-b (flushed)
//   default CF replacement:            b=new-b, c=new-c
//   "other" CF:                        x=other-x (memtable)
// s1 is a snapshot taken before the replacement.
class ExternalSSTFileReplaceKeepHistoryTest : public ExternalSSTFileBasicTest {
 protected:
  void Prepare(Options options) {
    options.disable_auto_compactions = true;
    CreateAndReopenWithCF({"other"}, options);
    ASSERT_OK(Put(0, "a", "old-a"));
    ASSERT_OK(Put(0, "b", "old-b"));
    ASSERT_OK(Flush(0));
    ASSERT_OK(Put(1, "x", "other-x"));
    old_files_ = LiveSstFiles(db_.get(), handles_[0]);
    ASSERT_EQ(1U, old_files_.size());
    s1_ = db_->GetSnapshot();
    replacement_ = sst_files_dir_ + "replacement.sst";
    // FaultInjectionTestEnv refuses to create a file that already exists.
    const Status del = env_->DeleteFile(replacement_);
    ASSERT_TRUE(del.ok() || del.IsPathNotFound()) << del.ToString();
    ASSERT_OK(
        WriteSstFile(options, replacement_, {{"b", "new-b"}, {"c", "new-c"}}));
  }

  void Replace() {
    ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], replacement_));
  }

  // Reads `iter` from the first key and returns its entries as "key=value;"
  // pairs.
  static std::string Scan(Iterator* iter) {
    std::string seen;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      seen += iter->key().ToString() + "=" + iter->value().ToString() + ";";
    }
    EXPECT_OK(iter->status());
    return seen;
  }

  ReadOptions AtS1() const {
    ReadOptions ro;
    ro.snapshot = s1_;
    return ro;
  }

  const std::string kOldScan = "a=old-a;b=old-b;";
  const std::string kNewScan = "b=new-b;c=new-c;";
  std::vector<std::string> old_files_;
  std::string replacement_;
  const Snapshot* s1_ = nullptr;
};

// Get, GetEntity and GetMergeOperands route by snapshot, also in a column
// family with a merge operator.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, GetRoutingWithMergeOperator) {
  Options options = CurrentOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "v0"));
  ASSERT_OK(Merge("a", "m1"));
  ASSERT_OK(Flush());
  const Snapshot* s1 = db_->GetSnapshot();
  const std::string file = sst_files_dir_ + "merge.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"a", "new"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
  ASSERT_OK(Merge("a", "m2"));

  ASSERT_EQ("v0,m1", Get("a", s1));
  ASSERT_EQ("new,m2", Get("a"));

  ReadOptions ro;
  ro.snapshot = s1;
  PinnableWideColumns columns;
  ASSERT_OK(db_->GetEntity(ro, db_->DefaultColumnFamily(), "a", &columns));
  ASSERT_EQ(WideColumns({{kDefaultWideColumnName, "v0,m1"}}),
            columns.columns());

  std::vector<PinnableSlice> operands(4);
  GetMergeOperandsOptions merge_opts;
  merge_opts.expected_max_number_of_operands = 4;
  int num_operands = 0;
  ASSERT_OK(db_->GetMergeOperands(ro, db_->DefaultColumnFamily(), "a",
                                  operands.data(), &merge_opts, &num_operands));
  // The flush merged the old operands into one value.
  ASSERT_EQ(1, num_operands);
  ASSERT_EQ("v0,m1", operands[0]);
  ASSERT_OK(db_->GetMergeOperands(ReadOptions(), db_->DefaultColumnFamily(),
                                  "a", operands.data(), &merge_opts,
                                  &num_operands));
  ASSERT_EQ(2, num_operands);
  ASSERT_EQ("new", operands[0]);
  ASSERT_EQ("m2", operands[1]);
  db_->ReleaseSnapshot(s1);
}

// MultiGet at s1 reads the old state of the replaced column family: vector and
// batched multi-CF MultiGet, with and without async_io, where the other column
// family reads its current state, and single-CF batched MultiGet, also with
// newer-version metadata. At latest it reads the replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, MultiGetMultiCF) {
  Prepare(CurrentOptions());
  Replace();
  const std::vector<std::string> keys = {"a", "b", "c", "x"};
  const std::vector<std::string> old_expected = {"old-a", "old-b", "NOT_FOUND",
                                                 "other-x"};
  const std::vector<std::string> new_expected = {"NOT_FOUND", "new-b", "new-c",
                                                 "other-x"};
  const std::vector<int> cfs = {0, 0, 0, 1};
  for (bool batched : {false, true}) {
    for (bool async : {false, true}) {
      SCOPED_TRACE(std::string(batched ? "batched" : "vector") +
                   (async ? " async" : ""));
      ASSERT_EQ(old_expected, MultiGet(cfs, keys, s1_, batched, async));
      ASSERT_EQ(new_expected, MultiGet(cfs, keys, nullptr, batched, async));
    }
  }

  // Single column family batched MultiGet.
  std::array<Slice, 3> slices{Slice("a"), Slice("b"), Slice("c")};
  std::array<PinnableSlice, 3> values;
  std::array<Status, 3> statuses;
  db_->MultiGet(AtS1(), handles_[0], slices.size(), slices.data(),
                values.data(), statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("old-a", values[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("old-b", values[1]);
  ASSERT_EQ(Status::Code::kNotFound, statuses[2].code())
      << statuses[2].ToString();

  // As for Get, a routed MultiGet reports a newer version for every key and
  // returns the old values.
  MultiGetOutputMetadata metadata;
  metadata.WantNewerVersionPresent();
  db_->MultiGetWithMetadata(AtS1(), handles_[0], slices.size(), slices.data(),
                            values.data(), statuses.data(), &metadata);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("old-a", values[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("old-b", values[1]);
  ASSERT_EQ(Status::Code::kNotFound, statuses[2].code())
      << statuses[2].ToString();
  ASSERT_EQ(std::vector<uint8_t>({1, 1, 1}),
            metadata.newer_version_present.value());
  db_->ReleaseSnapshot(s1_);
}

// Newer-version metadata at a snapshot older than the replacement. The
// replacement counts as a later write for every key of the replaced column
// family, so each of its keys reports true. The flag never comes from the
// view: the view holds only the old state, so it would report false for "a"
// and "b". Keys of the column family that is not replaced track as in base,
// also in the same MultiGet. The input lists the other column family first,
// but MultiGet sorts keys by column family ID, so the replaced default column
// family is still read first; ReplaceNonFirstColumnFamily covers the other
// order.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, NewerVersionMetadata) {
  Prepare(CurrentOptions());
  Replace();
  // A later write in each column family.
  ASSERT_OK(Put(0, "b", "post-b"));
  ASSERT_OK(Put(1, "y", "other-y"));

  auto get = [&](int cf, const std::string& key, std::string* result) {
    OutputMetadata metadata;
    metadata.WantNewerVersionPresent();
    std::string value;
    Status s =
        db_->GetWithMetadata(AtS1(), handles_[cf], key, &value, &metadata);
    *result = s.IsNotFound() ? "NOT_FOUND" : s.ok() ? value : s.ToString();
    return metadata.newer_version_present.value();
  };
  std::string value;
  // Replaced column family: the old values, each with a newer version.
  ASSERT_TRUE(get(0, "a", &value));
  ASSERT_EQ("old-a", value);
  ASSERT_TRUE(get(0, "b", &value));
  ASSERT_EQ("old-b", value);
  ASSERT_TRUE(get(0, "c", &value));
  ASSERT_EQ("NOT_FOUND", value);
  // Other column family: base tracking.
  ASSERT_FALSE(get(1, "x", &value));
  ASSERT_EQ("other-x", value);
  ASSERT_TRUE(get(1, "y", &value));
  ASSERT_EQ("NOT_FOUND", value);

  std::array<ColumnFamilyHandle*, 5> cfs{handles_[1], handles_[0], handles_[1],
                                         handles_[0], handles_[0]};
  std::array<Slice, 5> keys{Slice("x"), Slice("a"), Slice("y"), Slice("b"),
                            Slice("c")};
  std::array<PinnableSlice, 5> values;
  std::array<Status, 5> statuses;
  MultiGetOutputMetadata metadata;
  metadata.WantNewerVersionPresent();
  db_->MultiGetWithMetadata(AtS1(), cfs.size(), cfs.data(), keys.data(),
                            values.data(), statuses.data(), &metadata);
  std::vector<std::string> result;
  result.reserve(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    result.push_back(statuses[i].IsNotFound() ? "NOT_FOUND"
                     : statuses[i].ok()       ? values[i].ToString()
                                              : statuses[i].ToString());
  }
  ASSERT_EQ(std::vector<std::string>(
                {"other-x", "old-a", "NOT_FOUND", "old-b", "NOT_FOUND"}),
            result);
  ASSERT_EQ(std::vector<uint8_t>({0, 1, 1, 1, 1}),
            metadata.newer_version_present.value());

  // A snapshot after the replacement is not routed: base tracking.
  const Snapshot* s2 = db_->GetSnapshot();
  ASSERT_OK(Put(0, "c", "post-c"));
  ReadOptions ro;
  ro.snapshot = s2;
  for (const char* key : {"b", "c"}) {
    SCOPED_TRACE(key);
    OutputMetadata single;
    single.WantNewerVersionPresent();
    ASSERT_OK(db_->GetWithMetadata(ro, handles_[0], key, &value, &single));
    ASSERT_EQ(std::string(key) == "c", single.newer_version_present.value());
  }
  db_->ReleaseSnapshot(s2);
  db_->ReleaseSnapshot(s1_);
}

// A multi-CF MultiGet without a snapshot that races with the replacement
// sees one state: here the replacement runs after the read took its
// sequence number and before it referenced the SuperVersions, so the base
// ingestion retry gives the new state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, MultiGetRaceNoSnapshot) {
  Prepare(CurrentOptions());
  bool replaced = false;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::MultiCFSnapshot::BeforeRefSV",
                                        [&](void*) {
                                          if (!replaced) {
                                            replaced = true;
                                            Replace();
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  const std::vector<std::string> values =
      MultiGet({0, 0, 0, 1}, {"a", "b", "c", "x"}, nullptr, /*batched=*/true);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(replaced);
  ASSERT_EQ(
      std::vector<std::string>({"NOT_FOUND", "new-b", "new-c", "other-x"}),
      values);
  db_->ReleaseSnapshot(s1_);
}

// The lazy batched MultiGetEntity shares one SuperVersion across the batch;
// at s1 it is the view of the old state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, MultiGetEntityLazy) {
  Options options = CurrentOptions();
  options.max_open_files = -1;
  Prepare(options);
  Replace();
  std::array<Slice, 3> slices{Slice("a"), Slice("b"), Slice("c")};
  std::array<Status, 3> statuses;
  LazyWideColumnsBatch batch;
  db_->MultiGetEntityLazy(AtS1(), handles_[0], slices.size(), slices.data(),
                          &batch, statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ(Status::Code::kNotFound, statuses[2].code())
      << statuses[2].ToString();
  ASSERT_EQ(3U, batch.size());
  ASSERT_EQ("old-a", batch[0][0].inline_value()->ToString());
  ASSERT_EQ("old-b", batch[1][0].inline_value()->ToString());
  batch.Reset();
  db_->ReleaseSnapshot(s1_);
}

// A view must never be cached in the thread-local SuperVersion slot: reads
// at latest on the same thread after a read at s1 see the replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, NoThreadLocalLeak) {
  Prepare(CurrentOptions());
  Replace();
  auto check_latest = [&]() {
    ASSERT_EQ("NOT_FOUND", Get(0, "a"));
    ASSERT_EQ("new-c", Get(0, "c"));
  };
  for (int i = 0; i < 10; ++i) {
    ASSERT_EQ("old-a", Get(0, "a", s1_));
    check_latest();
    std::array<Slice, 1> slices{Slice("a")};
    std::array<PinnableSlice, 1> values;
    std::array<Status, 1> statuses;
    db_->MultiGet(AtS1(), handles_[0], 1, slices.data(), values.data(),
                  statuses.data());
    ASSERT_OK(statuses[0]);
    ASSERT_EQ("old-a", values[0]);
    check_latest();
    std::unique_ptr<Iterator> iter(db_->NewIterator(AtS1(), handles_[0]));
    ASSERT_EQ(kOldScan, Scan(iter.get()));
    iter.reset();
    check_latest();
  }
  db_->ReleaseSnapshot(s1_);
}

// A Get without a snapshot that races with the replacement keeps its own
// SuperVersion and returns a value of one state. In a column family with a
// merge operator, the base ingestion retry gives the new state.
//
// The replacement runs on the reading thread while Get() holds the
// thread-local SuperVersion slot. That works only because the file number
// reservation of the ingestion installs a SuperVersion, which clears the
// slot, before the ingestion references a SuperVersion itself.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, GetRaceNoSnapshot) {
  for (bool with_merge : {false, true}) {
    SCOPED_TRACE(with_merge ? "merge" : "no merge");
    Options options = CurrentOptions();
    if (with_merge) {
      options.merge_operator = MergeOperators::CreateStringAppendOperator();
    }
    DestroyAndReopen(options);
    Prepare(options);
    bool replaced = false;
    SyncPoint::GetInstance()->SetCallBack("DBImpl::GetImpl:1", [&](void*) {
      if (!replaced) {
        replaced = true;
        Replace();
      }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    const std::string value = Get(0, "b");
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_TRUE(replaced);
    if (with_merge) {
      ASSERT_EQ("new-b", value);
    } else {
      ASSERT_TRUE(value == "old-b" || value == "new-b") << value;
    }
    ASSERT_EQ("new-b", Get(0, "b"));
    db_->ReleaseSnapshot(s1_);
  }
}

// A view has no memtable, and an iterator over it gets no active memtable, so
// it converts no range tombstone into the column family's memtable.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ViewNoMemtableEffects) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Put("k" + std::to_string(i + 10), "v"));
  }
  ASSERT_OK(Flush());
  for (int i = 0; i < 19; ++i) {
    ASSERT_OK(Delete("k" + std::to_string(i + 10)));
  }
  ASSERT_OK(Flush());
  const Snapshot* s1 = db_->GetSnapshot();
  const std::string file = sst_files_dir_ + "r.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"z", "new"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));

  ReadOptions ro;
  ro.snapshot = s1;
  std::unique_ptr<Iterator> iter(
      db_->NewIterator(ro, db_->DefaultColumnFamily()));
  ASSERT_EQ("k29=v;", Scan(iter.get()));
  iter.reset();

  // An iterator with an active memtable would try to convert the run of
  // deletes, and add one of these tickers whether or not the memtable takes
  // the range tombstone. An iterator over the view has no active memtable, so
  // it adds neither. The view itself has no memtable.
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_DISCARDED));
  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd();
  SuperVersion* current = cfd->GetReferencedSuperVersion(dbfull());
  SuperVersion* view =
      dbfull()->GetReplacedVersionView(cfd, s1->GetSequenceNumber(), current);
  ASSERT_NE(nullptr, view);
  ASSERT_EQ(nullptr, view->mem);
  ASSERT_EQ(nullptr, view->imm);
  dbfull()->CleanupSuperVersion(current);
  dbfull()->CleanupSuperVersion(view);
  db_->ReleaseSnapshot(s1);
}

// A routed read reads only the SST and blob files of the old Version: its view
// has no memtable. In this example, the old state is two flushed files: one
// with a, b1 and b2, and one with the range tombstone [b1, b2), which hides b1.
// After the replacement (new-a only), unflushed writes add b1 and d without the
// WAL. At s1, Get and single-CF MultiGet see a and b2 from the old files at
// every read tier (they ignore kMemtableTier), and the tombstone still hides
// b1. GetEntity, a MultiGet over two column families, an iterator and
// Refresh(s1) see the same state with the default read tier. A kMemtableTier
// iterator at s1 finds nothing. The test runs with a skip list and a hash skip
// list memtable, and with and without async_io.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, RoutedReadSstOnly) {
  for (bool hash_skip_list : {false, true}) {
    for (bool async_io : {false, true}) {
      SCOPED_TRACE("hash_skip_list=" + std::to_string(hash_skip_list) +
                   " async_io=" + std::to_string(async_io));
      Options options = CurrentOptions();
      options.disable_auto_compactions = true;
      // kBlockCacheTier reads need the blocks in a block cache. Set one, so
      // the test does not depend on the default table options of the build.
      BlockBasedTableOptions table_options;
      table_options.block_cache = NewLRUCache(size_t{8} << 20);
      options.table_factory.reset(NewBlockBasedTableFactory(table_options));
      if (hash_skip_list) {
        options.allow_concurrent_memtable_write = false;
        options.prefix_extractor.reset(NewFixedPrefixTransform(1));
        options.memtable_factory.reset(NewHashSkipListRepFactory());
      }
      DestroyAndReopen(options);
      CreateAndReopenWithCF({"other"}, options);
      ASSERT_OK(Put(0, "a", "old-a"));
      ASSERT_OK(Put(0, "b1", "old-b1"));
      ASSERT_OK(Put(0, "b2", "old-b2"));
      ASSERT_OK(Flush(0));
      ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[0], "b1", "b2"));
      ASSERT_OK(Flush(0));
      ASSERT_OK(Put(1, "x", "other-x"));
      const Snapshot* s1 = db_->GetSnapshot();
      const std::string file = sst_files_dir_ + "r.sst";
      ASSERT_OK(WriteSstFile(options, file, {{"a", "new-a"}}));
      ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], file));
      WriteOptions no_wal;
      no_wal.disableWAL = true;
      ASSERT_OK(db_->Put(no_wal, handles_[0], "b1", "new-b1"));
      ASSERT_OK(db_->Put(no_wal, handles_[0], "d", "new-d"));

      const std::vector<std::string> keys = {"a", "b1", "b2", "d"};
      const std::vector<std::string> expected = {"old-a", "", "old-b2", ""};
      // kMemtableTier: Get and MultiGet ignore it, as in base, and read the
      // old files.
      for (ReadTier tier :
           {kReadAllTier, kPersistedTier, kBlockCacheTier, kMemtableTier}) {
        SCOPED_TRACE("read_tier=" + std::to_string(tier));
        ReadOptions ro;
        ro.snapshot = s1;
        ro.async_io = async_io;
        ro.read_tier = tier;
        for (size_t i = 0; i < keys.size(); ++i) {
          std::string value;
          Status s = db_->Get(ro, handles_[0], keys[i], &value);
          if (expected[i].empty()) {
            ASSERT_EQ(Status::Code::kNotFound, s.code())
                << keys[i] << ": " << s.ToString();
          } else {
            // The kReadAllTier pass reads first, so the blocks are cached
            // for kBlockCacheTier.
            ASSERT_OK(s);
            ASSERT_EQ(expected[i], value);
          }
        }
        std::vector<Slice> key_slices(keys.begin(), keys.end());
        std::vector<PinnableSlice> values(keys.size());
        std::vector<Status> statuses(keys.size());
        db_->MultiGet(ro, handles_[0], keys.size(), key_slices.data(),
                      values.data(), statuses.data());
        for (size_t i = 0; i < keys.size(); ++i) {
          if (expected[i].empty()) {
            ASSERT_EQ(Status::Code::kNotFound, statuses[i].code()) << keys[i];
          } else {
            ASSERT_OK(statuses[i]);
            ASSERT_EQ(expected[i], values[i].ToString());
          }
        }
      }

      ReadOptions ro;
      ro.snapshot = s1;
      ro.async_io = async_io;
      ro.total_order_seek = true;
      PinnableWideColumns columns;
      ASSERT_OK(db_->GetEntity(ro, handles_[0], "a", &columns));
      ASSERT_EQ(WideColumns({{kDefaultWideColumnName, "old-a"}}),
                columns.columns());

      // A MultiGet over two column families: only the default one is routed.
      std::vector<ColumnFamilyHandle*> cfs = {handles_[0], handles_[1]};
      std::vector<Slice> two_keys = {"a", "x"};
      std::vector<PinnableSlice> two_values(2);
      std::vector<Status> two_statuses(2);
      db_->MultiGet(ro, 2, cfs.data(), two_keys.data(), two_values.data(),
                    two_statuses.data());
      ASSERT_OK(two_statuses[0]);
      ASSERT_EQ("old-a", two_values[0].ToString());
      ASSERT_OK(two_statuses[1]);
      ASSERT_EQ("other-x", two_values[1].ToString());

      // Iterators: the old files with the tombstone, then Refresh(s1), then
      // Refresh() to the latest state, which includes the memtable.
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[0]));
      ASSERT_EQ("a=old-a;b2=old-b2;", Scan(iter.get()));
      ASSERT_OK(iter->Refresh(s1));
      ASSERT_EQ("a=old-a;b2=old-b2;", Scan(iter.get()));
      ASSERT_OK(iter->Refresh());
      ASSERT_EQ("a=new-a;b1=new-b1;d=new-d;", Scan(iter.get()));
      iter.reset();

      // A kMemtableTier iterator at s1 reads no file and finds nothing.
      ReadOptions mem_ro = ro;
      mem_ro.read_tier = kMemtableTier;
      SetPerfLevel(PerfLevel::kEnableCount);
      get_perf_context()->Reset();
      iter.reset(db_->NewIterator(mem_ro, handles_[0]));
      iter->SeekToFirst();
      ASSERT_FALSE(iter->Valid());
      ASSERT_OK(iter->status());
      EXPECT_EQ(0, get_perf_context()->block_read_count);
      EXPECT_EQ(0, get_perf_context()->block_cache_hit_count);
      SetPerfLevel(PerfLevel::kDisable);
      iter.reset();
      db_->ReleaseSnapshot(s1);
    }
  }
}

// A routed read uses the prefix extractor of the replaced Version, so a later
// SetOptions() of the prefix extractor does not apply to it, as for an iterator
// created before the SetOptions(). In this example, the old state is two L0
// files written with the prefix extractor fixed:2 and a Bloom filter: one with
// ab1 and ac1, and one with ac2. After the replacement, SetOptions() clears the
// prefix extractor. An iterator at s1 with prefix_same_as_start seeks "ab" and
// returns only ab1, by the old extractor.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, RoutedReadUsesReplacedOptions) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(2));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  ASSERT_OK(Put("ab1", "old-ab1"));
  ASSERT_OK(Put("ac1", "old-ac1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("ac2", "old-ac2"));
  ASSERT_OK(Flush());
  ASSERT_EQ("2", FilesPerLevel());
  const Snapshot* s1 = db_->GetSnapshot();
  const std::string file = sst_files_dir_ + "r.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"ab1", "new-ab1"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
  ASSERT_OK(dbfull()->SetOptions({{"prefix_extractor", "nullptr"}}));

  ReadOptions ro;
  ro.snapshot = s1;
  ro.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  std::string result;
  for (iter->Seek("ab"); iter->Valid(); iter->Next()) {
    result += iter->key().ToString() + "=" + iter->value().ToString() + ";";
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ("ab1=old-ab1;", result);
  iter.reset();
  db_->ReleaseSnapshot(s1);
}

// A routed read takes its options, except the prefix extractor, from the
// caller's SuperVersion, together with its seqno-to-time mapping.
// SuperVersion::Init() checks in debug builds that the options and the mapping
// agree on time tracking (preserve_internal_time_seconds). In this example,
// SetOptions() turns time tracking on (0 to 3600 seconds) or off (3600 to 0)
// after the replacement, and a Get and an iterator at s1 still read the old
// state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest,
       RoutedReadAfterTimeTrackingChange) {
  const std::vector<std::pair<uint64_t, std::string>> changes = {{0, "3600"},
                                                                 {3600, "0"}};
  for (const auto& [before, after] : changes) {
    SCOPED_TRACE("preserve_internal_time_seconds " + std::to_string(before) +
                 " to " + after);
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.preserve_internal_time_seconds = before;
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "old-a"));
    ASSERT_OK(Flush());
    const Snapshot* s1 = db_->GetSnapshot();
    const std::string file = sst_files_dir_ + "r.sst";
    ASSERT_OK(WriteSstFile(options, file, {{"a", "new-a"}}));
    ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
    ASSERT_OK(
        dbfull()->SetOptions({{"preserve_internal_time_seconds", after}}));

    ReadOptions ro;
    ro.snapshot = s1;
    std::string value;
    ASSERT_OK(db_->Get(ro, "a", &value));
    ASSERT_EQ("old-a", value);
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("old-a", iter->value().ToString());
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter.reset();
    ASSERT_EQ("new-a", Get("a"));
    db_->ReleaseSnapshot(s1);
  }
}

// An iterator created before the replacement keeps its SuperVersion from
// before the replacement, with or without a snapshot. An iterator at s1
// created after the replacement reads the old state too. The old file stays
// while a reader needs it.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, PinnedIterators) {
  Prepare(CurrentOptions());
  std::unique_ptr<Iterator> latest_before(
      db_->NewIterator(ReadOptions(), handles_[0]));
  std::unique_ptr<Iterator> s1_before(db_->NewIterator(AtS1(), handles_[0]));
  Replace();
  std::unique_ptr<Iterator> s1_after(db_->NewIterator(AtS1(), handles_[0]));
  std::unique_ptr<Iterator> latest_after(
      db_->NewIterator(ReadOptions(), handles_[0]));

  ASSERT_EQ(kOldScan, Scan(latest_before.get()));
  ASSERT_EQ(kOldScan, Scan(s1_before.get()));
  ASSERT_EQ(kOldScan, Scan(s1_after.get()));
  ASSERT_EQ(kNewScan, Scan(latest_after.get()));
  s1_after->Seek("c");
  ASSERT_FALSE(s1_after->Valid());
  ASSERT_OK(s1_after->status());

  // Without s1, the pinned iterator alone keeps the old file.
  s1_before.reset();
  s1_after.reset();
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_OK(env_->FileExists(old_files_[0]));
  ASSERT_EQ(kOldScan, Scan(latest_before.get()));
  latest_before.reset();
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());
  ASSERT_EQ(kNewScan, Scan(latest_after.get()));
}

// A tailing iterator ignores its snapshot and reads the latest state, also
// through NewIterators() with a snapshot below a cutoff.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TailingIgnoresSnapshot) {
  Prepare(CurrentOptions());
  Replace();
  ReadOptions ro = AtS1();
  ro.tailing = true;
  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(ro, {handles_[0], handles_[1]}, &iters));
  ASSERT_EQ(2U, iters.size());
  std::unique_ptr<Iterator> tailing(iters[0]);
  std::unique_ptr<Iterator> other(iters[1]);
  ASSERT_EQ(kNewScan, Scan(tailing.get()));
  ASSERT_EQ("x=other-x;", Scan(other.get()));
  std::unique_ptr<Iterator> single(db_->NewIterator(ro, handles_[0]));
  ASSERT_EQ(kNewScan, Scan(single.get()));
  tailing.reset();
  other.reset();
  single.reset();
  db_->ReleaseSnapshot(s1_);
}

// Refresh() moves to the current state; Refresh(snapshot) routes by that
// snapshot, also for an iterator that was created at latest after the
// replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, Refresh) {
  Prepare(CurrentOptions());
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[0]));
  Replace();
  const Snapshot* s2 = db_->GetSnapshot();

  ASSERT_EQ(kOldScan, Scan(iter.get()));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(kNewScan, Scan(iter.get()));
  ASSERT_OK(iter->Refresh(s1_));
  ASSERT_EQ(kOldScan, Scan(iter.get()));
  ASSERT_OK(iter->Refresh(s2));
  ASSERT_EQ(kNewScan, Scan(iter.get()));
  ASSERT_OK(iter->Refresh(s1_));
  ASSERT_EQ(kOldScan, Scan(iter.get()));
  // From a view back to latest.
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(kNewScan, Scan(iter.get()));

  std::unique_ptr<Iterator> after(db_->NewIterator(ReadOptions(), handles_[0]));
  ASSERT_EQ(kNewScan, Scan(after.get()));
  ASSERT_OK(after->Refresh(s1_));
  ASSERT_EQ(kOldScan, Scan(after.get()));

  iter.reset();
  after.reset();
  db_->ReleaseSnapshot(s2);
  db_->ReleaseSnapshot(s1_);
}

// An iterator that refreshes from the latest state to a view and back still
// converts runs of point tombstones into range tombstones in the active
// memtable (min_tombstones_for_range_conversion). The rebuild onto the view
// has no active memtable, so DoRefresh() keeps the setting for the next
// rebuild.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, RefreshKeepsTombstoneConversion) {
  Options options = CurrentOptions();
  options.statistics = CreateDBStatistics();
  options.min_tombstones_for_range_conversion = 3;
  Prepare(options);
  Replace();
  for (const char* key : {"d1", "d2", "d3", "d4", "d5"}) {
    ASSERT_OK(Delete(0, key));
  }
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[0]));
  ASSERT_OK(iter->Refresh(s1_));
  ASSERT_EQ(kOldScan, Scan(iter.get()));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(kNewScan, Scan(iter.get()));
  ASSERT_EQ(1, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  iter.reset();
  db_->ReleaseSnapshot(s1_);
}

// An auto-refreshing iterator at s1 keeps reading the old state when the
// replacement happens during its scan, and rebuilds once per SuperVersion
// change, not on every operation.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, AutoRefreshWithSnapshot) {
  Prepare(CurrentOptions());
  int rebuilds = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ArenaWrappedDBIter::DoRefresh:AfterRefSV", [&](void*) { ++rebuilds; });
  SyncPoint::GetInstance()->EnableProcessing();

  ReadOptions ro = AtS1();
  ro.auto_refresh_iterator_with_snapshot = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[0]));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("a", iter->key());
  Replace();
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("b", iter->key());
  ASSERT_EQ("old-b", iter->value());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(1, rebuilds);
  for (int i = 0; i < 3; ++i) {
    iter->Seek("a");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("old-a", iter->value());
    iter->Seek("c");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(1, rebuilds);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  iter.reset();
  db_->ReleaseSnapshot(s1_);
}

// Refresh of an iterator on a dropped column family with no handle left
// (base db_iterator_test RefreshAfterCfDropAndHandleDestroy), when the
// iterator reads a replaced Version view. Destroying the last handle removes
// the installed SuperVersion unless something else still holds the column
// family. A view holds the SuperVersion it was built from, so Refresh() to
// latest goes back to that SuperVersion, as in base, and Refresh(s1) builds a
// new view from it. The cases vary:
// - when the iterator becomes a view: by Refresh(s1) after the handle is
//   gone, or at creation at s1, before the drop;
// - a flush of the column family after the iterator was created, so the
//   iterator holds an older SuperVersion than the installed one;
// - auto-refresh with the snapshot, which rebuilds the view after the flush;
// - background_purge_on_iterator_cleanup, so the purge thread frees the
//   iterator's view and its base.
// Run under ASAN to check the lifetimes.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest,
       RefreshAfterDropAndHandleDestroy) {
  struct Case {
    const char* name;
    bool view_before_drop;
    bool flush_before_drop;
    bool auto_refresh;
    bool background_purge;
  };
  const std::vector<Case> cases = {
      {"view after drop", false, false, false, false},
      {"view before drop", true, false, false, false},
      {"view after drop, older sv", false, true, false, false},
      {"view before drop, older sv", true, true, false, false},
      {"auto-refresh, older sv", true, true, true, false},
      {"view after drop, background purge", false, false, false, true},
      {"view before drop, older sv, background purge", true, true, false, true},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    Prepare(CurrentOptions());
    // Replace the "other" column family; s1 keeps its old state.
    const std::string file = sst_files_dir_ + "other.sst";
    ASSERT_OK(WriteSstFile(CurrentOptions(), file, {{"y", "new-y"}}));
    ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], file));
    ReadOptions ro;
    if (c.view_before_drop) {
      ro.snapshot = s1_;
    }
    ro.auto_refresh_iterator_with_snapshot = c.auto_refresh;
    ro.background_purge_on_iterator_cleanup = c.background_purge;
    const std::string old_scan = "x=other-x;";
    std::string latest_scan = "y=new-y;";
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[1]));
    ASSERT_EQ(c.view_before_drop ? old_scan : latest_scan, Scan(iter.get()));
    if (c.flush_before_drop) {
      ASSERT_OK(Put(1, "w", "post-w"));
      ASSERT_OK(Flush(1));
      latest_scan.insert(0, "w=post-w;");
    }
    ASSERT_OK(db_->DropColumnFamily(handles_[1]));
    ASSERT_OK(db_->DestroyColumnFamilyHandle(handles_[1]));
    handles_.pop_back();
    if (c.auto_refresh) {
      // The flush installed a newer SuperVersion, so the scan rebuilds the
      // iterator at s1.
      ASSERT_EQ(old_scan, Scan(iter.get()));
    }
    ASSERT_OK(iter->Refresh(s1_));
    ASSERT_EQ(old_scan, Scan(iter.get()));
    ASSERT_OK(iter->Refresh());
    ASSERT_EQ(latest_scan, Scan(iter.get()));
    ASSERT_OK(iter->Refresh(s1_));
    ASSERT_EQ(old_scan, Scan(iter.get()));
    iter.reset();
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    db_->ReleaseSnapshot(s1_);
    DestroyAndReopen(CurrentOptions());
  }
}

// MultiGet ignores ReadOptions::tailing, so a MultiGet with tailing = true at
// s1 is routed like any other.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, MultiGetTailingIsRouted) {
  Prepare(CurrentOptions());
  Replace();
  ReadOptions ro = AtS1();
  ro.tailing = true;
  std::vector<ColumnFamilyHandle*> cfs = {handles_[0], handles_[0],
                                          handles_[1]};
  std::vector<Slice> keys = {"a", "c", "x"};
  std::vector<std::string> values;
  std::vector<Status> statuses = db_->MultiGet(ro, cfs, keys, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("old-a", values[0]);
  ASSERT_EQ(Status::Code::kNotFound, statuses[1].code());
  ASSERT_OK(statuses[2]);
  ASSERT_EQ("other-x", values[2]);
  std::array<PinnableSlice, 3> pinned;
  std::array<Status, 3> batched;
  db_->MultiGet(ro, keys.size(), cfs.data(), keys.data(), pinned.data(),
                batched.data());
  ASSERT_OK(batched[0]);
  ASSERT_EQ("old-a", pinned[0]);
  ASSERT_EQ(Status::Code::kNotFound, batched[1].code());
  db_->ReleaseSnapshot(s1_);
}

// The other read paths at s1: single-CF MultiGetEntity and
// WriteBatchWithIndex MultiGet (both through MultiGetWithCallbackImpl()),
// KeyMayExist, and non-tailing NewIterators over two column families.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, OtherReadPaths) {
  Prepare(CurrentOptions());
  Replace();
  std::array<Slice, 2> keys{Slice("a"), Slice("c")};
  std::array<PinnableWideColumns, 2> entities;
  std::array<Status, 2> statuses;
  db_->MultiGetEntity(AtS1(), handles_[0], keys.size(), keys.data(),
                      entities.data(), statuses.data());
  ASSERT_OK(statuses[0]);
  ASSERT_EQ(WideColumns({{kDefaultWideColumnName, "old-a"}}),
            entities[0].columns());
  ASSERT_EQ(Status::Code::kNotFound, statuses[1].code());

  WriteBatchWithIndex wbwi;
  ASSERT_OK(wbwi.Put(handles_[0], "z", "batch-z"));
  std::array<Slice, 3> wkeys{Slice("a"), Slice("c"), Slice("z")};
  std::array<PinnableSlice, 3> wvalues;
  std::array<Status, 3> wstatuses;
  wbwi.MultiGetFromBatchAndDB(db_.get(), AtS1(), handles_[0], wkeys.size(),
                              wkeys.data(), wvalues.data(), wstatuses.data(),
                              /*sorted_input=*/false);
  ASSERT_OK(wstatuses[0]);
  ASSERT_EQ("old-a", wvalues[0]);
  ASSERT_EQ(Status::Code::kNotFound, wstatuses[1].code());
  ASSERT_OK(wstatuses[2]);
  ASSERT_EQ("batch-z", wvalues[2]);

  std::string value;
  bool value_found = false;
  ASSERT_TRUE(db_->KeyMayExist(AtS1(), handles_[0], "a", &value, &value_found));
  if (value_found) {
    ASSERT_EQ("old-a", value);
  }

  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(AtS1(), {handles_[0], handles_[1]}, &iters));
  std::unique_ptr<Iterator> it0(iters[0]);
  std::unique_ptr<Iterator> it1(iters[1]);
  ASSERT_EQ(kOldScan, Scan(it0.get()));
  ASSERT_EQ("x=other-x;", Scan(it1.get()));
  it0.reset();
  it1.reset();

  // A kPersistedTier multi-CF MultiGet takes the DB mutex path of
  // MultiCFSnapshot() and is routed too.
  ReadOptions persisted = AtS1();
  persisted.read_tier = kPersistedTier;
  std::vector<std::string> pvalues;
  std::vector<Status> pstatuses =
      db_->MultiGet(persisted, {handles_[0], handles_[0], handles_[1]},
                    {"a", "c", "x"}, &pvalues);
  ASSERT_OK(pstatuses[0]);
  ASSERT_EQ("old-a", pvalues[0]);
  ASSERT_EQ(Status::Code::kNotFound, pstatuses[1].code());
  db_->ReleaseSnapshot(s1_);
}

// A replacement that keeps the replaced Version always leads its own MANIFEST
// write. If another writer (here a flush of "other") wrote the replacement's
// edit for it, a third thread could install a SuperVersion with the new files
// before the cutoff is published. A read without a snapshot would then see the
// new files, and a snapshot taken right after it would get a number below the
// cutoff and read the old Version. In this example the flush is the MANIFEST
// leader:
//   1. the replacement reserves its file numbers and waits at BeforeJobsRun;
//   2. the flush becomes the leader and, before it groups writers, waits
//      until the replacement has queued its commit;
//   3. if the replacement's commit is written by the flush, the replacement
//      wakes up as a follower; there SetOptions() installs a SuperVersion of
//      the default column family, a Get without a snapshot reads the new
//      value, and a Get at a snapshot taken right after must read it too.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ReplacementLeadsManifestWrite) {
  Options options = CurrentOptions();
  Prepare(options);
  db_->ReleaseSnapshot(s1_);

  std::atomic<bool> armed{false};
  std::thread::id flush_thread;
  std::thread::id replace_thread;
  std::promise<void> replace_reserved;
  std::promise<void> leader_waiting;
  std::promise<void> replace_queued;
  bool replace_queued_set = false;
  bool wait_timed_out = false;
  bool replace_was_follower = false;
  std::string latest_value;
  std::string snapshot_value;

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeJobsRun:0", [&](void*) {
        if (replace_thread != std::thread::id()) {
          return;
        }
        replace_thread = std::this_thread::get_id();
        replace_reserved.set_value();
        if (leader_waiting.get_future().wait_for(std::chrono::minutes(5)) !=
            std::future_status::ready) {
          wait_timed_out = true;
        }
      });
  // The flush is the leader. It waits, without the DB mutex, until the
  // replacement has queued its commit, and then groups the queued writers.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
        if (!armed.load() || flush_thread != std::thread::id()) {
          return;
        }
        flush_thread = std::this_thread::get_id();
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        mu->Unlock();
        leader_waiting.set_value();
        if (replace_queued.get_future().wait_for(std::chrono::minutes(5)) !=
            std::future_status::ready) {
          wait_timed_out = true;
        }
        mu->Lock();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        if (!armed.load() || replace_queued_set ||
            replace_thread != std::this_thread::get_id()) {
          return;
        }
        replace_queued_set = true;
        replace_queued.set_value();
      });
  // Runs only for a writer whose edit another writer committed.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndDone", [&](void* arg) {
        if (!armed.load() || replace_thread != std::this_thread::get_id() ||
            replace_was_follower) {
          return;
        }
        replace_was_follower = true;
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        mu->Unlock();
        port::Thread reader([&]() {
          ASSERT_OK(db_->SetOptions(
              handles_[0], {{"level0_file_num_compaction_trigger", "5"}}));
          latest_value = Get(0, "b");
          const Snapshot* snapshot = db_->GetSnapshot();
          snapshot_value = Get(0, "b", snapshot);
          db_->ReleaseSnapshot(snapshot);
        });
        reader.join();
        mu->Lock();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // EXPECT, not ASSERT, until the thread is joined: returning with a joinable
  // thread would abort the test binary.
  port::Thread replacer([&]() { Replace(); });
  EXPECT_EQ(std::future_status::ready,
            replace_reserved.get_future().wait_for(std::chrono::minutes(5)));
  armed.store(true);
  FlushOptions flush_options;
  flush_options.wait = false;
  EXPECT_OK(db_->Flush(flush_options, handles_[1]));
  replacer.join();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable(handles_[1]));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_FALSE(wait_timed_out);
  ASSERT_NE(std::thread::id(), flush_thread);
  if (replace_was_follower) {
    // A snapshot taken after a read of the new value must read it too.
    ASSERT_EQ("new-b", latest_value);
    ASSERT_EQ("new-b", snapshot_value);
  }
  ASSERT_FALSE(replace_was_follower);
  ASSERT_EQ("new-b", Get(0, "b"));
  ASSERT_EQ("other-x", Get(1, "x"));
}

// The other order: the replacement leads, and a writer without the mark (here
// a CompactFiles() of "other") joins its batch as a follower. The leader keeps
// the DB mutex from the MANIFEST apply until it has published its cutoff, so a
// follower that wakes up already sees the published cutoff: a Get without a
// snapshot and a Get at a snapshot taken right after both read the new value.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, WriterJoinsReplacementBatch) {
  Options options = CurrentOptions();
  Prepare(options);
  db_->ReleaseSnapshot(s1_);
  ASSERT_OK(Flush(1));
  std::vector<std::string> other_files;
  {
    std::vector<LiveFileMetaData> live;
    db_->GetLiveFilesMetaData(&live);
    for (const LiveFileMetaData& file : live) {
      if (file.column_family_name == "other") {
        other_files.push_back(file.name);
      }
    }
  }
  ASSERT_EQ(1U, other_files.size());

  std::atomic<bool> armed{false};
  std::atomic<bool> commit_started{false};
  std::thread::id replace_thread;
  std::thread::id compact_thread;
  std::promise<void> compact_queued;
  bool leader_waited = false;
  bool wait_timed_out = false;
  bool compact_was_follower = false;
  std::string latest_value;
  std::string snapshot_value;
  port::Thread compactor;

  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply", [&](void*) {
        if (armed.load()) {
          replace_thread = std::this_thread::get_id();
          commit_started.store(true);
        }
      });
  // The replacement is the leader. Before it groups writers, it starts a
  // CompactFiles() of "other" and waits until that writer is queued.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndNotDone", [&](void* arg) {
        if (!commit_started.load() || leader_waited ||
            replace_thread != std::this_thread::get_id()) {
          return;
        }
        leader_waited = true;
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        mu->Unlock();
        compactor = port::Thread([&]() {
          ASSERT_OK(db_->CompactFiles(CompactionOptions(), handles_[1],
                                      other_files, /*output_level=*/1));
        });
        if (compact_queued.get_future().wait_for(std::chrono::minutes(5)) !=
            std::future_status::ready) {
          wait_timed_out = true;
        }
        mu->Lock();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        if (!commit_started.load() || !leader_waited ||
            compact_thread != std::thread::id() ||
            replace_thread == std::this_thread::get_id()) {
          return;
        }
        compact_thread = std::this_thread::get_id();
        compact_queued.set_value();
      });
  // Runs only for a writer whose edit another writer committed.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndDone", [&](void* arg) {
        if (!commit_started.load() || compact_was_follower ||
            compact_thread != std::this_thread::get_id()) {
          return;
        }
        compact_was_follower = true;
        auto* mu = static_cast<InstrumentedMutex*>(arg);
        mu->Unlock();
        port::Thread reader([&]() {
          latest_value = Get(0, "b");
          const Snapshot* snapshot = db_->GetSnapshot();
          snapshot_value = Get(0, "b", snapshot);
          db_->ReleaseSnapshot(snapshot);
        });
        reader.join();
        mu->Lock();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  armed.store(true);
  Replace();
  if (compactor.joinable()) {
    compactor.join();
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_FALSE(wait_timed_out);
  ASSERT_TRUE(leader_waited);
  ASSERT_TRUE(compact_was_follower);
  ASSERT_EQ("new-b", latest_value);
  ASSERT_EQ("new-b", snapshot_value);
  ASSERT_EQ("other-x", Get(1, "x"));
}

// A replacement keeps the replaced Version also when no snapshot exists when
// it starts. In this example, no snapshot exists at the call, and a snapshot
// is taken while the replacement writes the MANIFEST, when the DB mutex is
// released. That snapshot gets the last sequence number before the cutoff, so
// after the install it reads the old state: old-a and old-b, and no c.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest,
       SnapshotInManifestWriteWithoutEarlierSnapshot) {
  Prepare(CurrentOptions());
  db_->ReleaseSnapshot(s1_);
  uint64_t num_snapshots = 0;
  ASSERT_TRUE(
      db_->GetIntProperty(DB::Properties::kNumSnapshots, &num_snapshots));
  ASSERT_EQ(0U, num_snapshots);
  const SequenceNumber before = db_->GetLatestSequenceNumber();
  const Snapshot* in_window = nullptr;
  // Other MANIFEST writes happen before the replacement's own (for example,
  // the file number reservation), so arm at the replacement's LogAndApply().
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack("VersionSet::LogAndApply:WriteManifest",
                                        [&](void*) {
                                          if (armed) {
                                            armed = false;
                                            in_window = db_->GetSnapshot();
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  Replace();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_NE(nullptr, in_window);
  ASSERT_EQ(before, in_window->GetSequenceNumber());

  ASSERT_EQ("old-a", Get(0, "a", in_window));
  ASSERT_EQ("old-b", Get(0, "b", in_window));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", in_window));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("new-b", Get(0, "b"));
  db_->ReleaseSnapshot(in_window);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
}

// Only the "other" column family (ID 1) is replaced, so a multi-CF read lists
// a column family without a view (default, ID 0) before the routed one.
// MultiCFSnapshot() must still route every later column family: NewIterators()
// and the kPersistedTier MultiGet (DB mutex path) hold independent
// SuperVersion references, so they skip a column family without a view and go
// on to the next. A MultiGet with newer-version metadata reads the routed
// column family after the default one, so its routed branch must use the key
// range of that column family.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ReplaceNonFirstColumnFamily) {
  Options options = CurrentOptions();
  Prepare(options);
  const std::string file = sst_files_dir_ + "other.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"y", "new-y"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], file));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));

  std::vector<Iterator*> iters;
  ASSERT_OK(db_->NewIterators(AtS1(), {handles_[0], handles_[1]}, &iters));
  std::unique_ptr<Iterator> it0(iters[0]);
  std::unique_ptr<Iterator> it1(iters[1]);
  ASSERT_EQ(kOldScan, Scan(it0.get()));
  ASSERT_EQ("x=other-x;", Scan(it1.get()));
  it0.reset();
  it1.reset();

  ReadOptions persisted = AtS1();
  persisted.read_tier = kPersistedTier;
  std::vector<std::string> values;
  std::vector<Status> statuses =
      db_->MultiGet(persisted, {handles_[0], handles_[1], handles_[1]},
                    {"a", "x", "y"}, &values);
  ASSERT_OK(statuses[0]);
  ASSERT_EQ("old-a", values[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_EQ("other-x", values[1]);
  ASSERT_EQ(Status::Code::kNotFound, statuses[2].code());

  // The same keys with newer-version metadata. MultiGet sorts keys by column
  // family ID, so here the routed column family is the second group of
  // sorted keys: its keys report a newer version, and "a" in the default
  // column family, which has no later write, does not.
  std::array<ColumnFamilyHandle*, 3> meta_cfs{handles_[0], handles_[1],
                                              handles_[1]};
  std::array<Slice, 3> meta_keys{Slice("a"), Slice("x"), Slice("y")};
  std::array<PinnableSlice, 3> meta_values;
  std::array<Status, 3> meta_statuses;
  MultiGetOutputMetadata metadata;
  metadata.WantNewerVersionPresent();
  db_->MultiGetWithMetadata(AtS1(), meta_cfs.size(), meta_cfs.data(),
                            meta_keys.data(), meta_values.data(),
                            meta_statuses.data(), &metadata);
  ASSERT_OK(meta_statuses[0]);
  ASSERT_EQ("old-a", meta_values[0].ToString());
  ASSERT_OK(meta_statuses[1]);
  ASSERT_EQ("other-x", meta_values[1].ToString());
  ASSERT_EQ(Status::Code::kNotFound, meta_statuses[2].code());
  ASSERT_EQ(std::vector<uint8_t>({0, 1, 1}),
            metadata.newer_version_present.value());

  // Reads without a snapshot see the replacement of "other".
  ASSERT_EQ("NOT_FOUND", Get(1, "x"));
  ASSERT_EQ("new-y", Get(1, "y"));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
}

// Two column families keep entries at the same time. In this example, s0 is
// below every cutoff and s1 is between the two cutoffs of "other":
//   1. take s0; replace default (cutoff C1); replace "other" (cutoff C2);
//   2. take s1; replace "other" again (cutoff C3), so C1 < C2 <= s1 < C3.
// Releasing s1, and the next processing of releases, must drop the middle
// entry of "other" and delete its file. In one pass, the drop pass checks each
// interval of both column families with the original previous cutoff of that
// column family.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TwoColumnFamilyHistory) {
  Options options = CurrentOptions();
  Prepare(options);
  const Snapshot* s0 = s1_;
  Replace();
  const std::string other1 = sst_files_dir_ + "other1.sst";
  ASSERT_OK(WriteSstFile(options, other1, {{"y", "y1"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], other1));
  const std::vector<std::string> middle_files =
      LiveSstFiles(db_.get(), handles_[1]);
  ASSERT_EQ(1U, middle_files.size());
  const Snapshot* s1 = db_->GetSnapshot();
  const std::string other2 = sst_files_dir_ + "other2.sst";
  ASSERT_OK(WriteSstFile(options, other2, {{"y", "y2"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], other2));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(2U, NumReplacedVersions(dbfull(), handles_[1]));

  ASSERT_EQ("other-x", Get(1, "x", s0));
  ASSERT_EQ("NOT_FOUND", Get(1, "y", s0));
  ASSERT_EQ("NOT_FOUND", Get(1, "x", s1));
  ASSERT_EQ("y1", Get(1, "y", s1));
  ASSERT_EQ("y2", Get(1, "y"));

  db_->ReleaseSnapshot(s1);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(middle_files[0]).code());
  ASSERT_EQ("old-a", Get(0, "a", s0));
  ASSERT_EQ("other-x", Get(1, "x", s0));

  db_->ReleaseSnapshot(s0);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
}

// A pinned single-key GetEntityLazy() result keeps the old Version after its
// snapshot is released. The old file is deleted when the result goes, also
// with avoid_unnecessary_blocking_io (background purge).
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, LazyPinOutlivesSnapshot) {
  for (bool avoid_blocking_io : {false, true}) {
    SCOPED_TRACE(avoid_blocking_io ? "avoid_unnecessary_blocking_io"
                                   : "default");
    Options options = CurrentOptions();
    options.max_open_files = -1;
    options.avoid_unnecessary_blocking_io = avoid_blocking_io;
    DestroyAndReopen(options);
    Prepare(options);
    Replace();
    {
      LazyWideColumns lazy;
      ASSERT_OK(db_->GetEntityLazy(AtS1(), handles_[0], "a", &lazy));
      ASSERT_EQ("old-a", lazy[0].inline_value()->ToString());
      db_->ReleaseSnapshot(s1_);
      ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
      ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
      ASSERT_OK(dbfull()->TEST_WaitForPurge());
      ASSERT_OK(env_->FileExists(old_files_[0]));
      ASSERT_EQ("old-a", lazy[0].inline_value()->ToString());
    }
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());
  }
}

// Every read of a replaced Version builds its own view. These tests check which
// thread deletes the view when an option asks for a background purge (see
// SuperVersion::DeletesOnlyView()). Purge jobs run in the HIGH priority pool,
// like flushes. The pool has one thread here.
class ExternalSSTFileReplaceKeepHistoryPurgeTest
    : public ExternalSSTFileReplaceKeepHistoryTest {
 protected:
  // Runs the pending purge work, then blocks the only thread of the pool. Purge
  // jobs that are scheduled later stay in the queue of the pool, where a test
  // can count them.
  void BlockPurgeJobs() {
    ASSERT_EQ(1, env_->GetBackgroundThreads(Env::Priority::HIGH));
    dbfull()->TEST_DeleteObsoleteFiles();
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
    blocker_.Reset();
    env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker_,
                   Env::Priority::HIGH);
    blocker_.WaitUntilSleeping();
    ASSERT_EQ(0U, NumQueuedPurgeJobs());
  }

  unsigned int NumQueuedPurgeJobs() const {
    return env_->GetThreadPoolQueueLen(Env::Priority::HIGH);
  }

  void UnblockPurgeJobs() {
    blocker_.WakeUp();
    blocker_.WaitUntilDone();
    ASSERT_OK(dbfull()->TEST_WaitForPurge());
  }

  test::SleepingBackgroundTask blocker_;
};

// A flush starts while another thread keeps reading at s1_, the snapshot from
// before the replacement. A purge job deletes SuperVersions until its queue is
// empty, so it would keep the only thread of the pool if the reads put their
// views into that queue.
//
// The test fixes the order. A purge job for one SuperVersion that is not a view
// starts first, and the flush waits behind it. Before the job deletes a
// SuperVersion, it waits until the flush is queued and the reader has finished
// a read that started after the job took the SuperVersion from its queue. So if
// that read had queued its view, the job would find the view and continue. The
// reader stops when the flush starts. If the flush does not start, the reader
// stops after kMaxDeletes deletions, and the test fails.
TEST_F(ExternalSSTFileReplaceKeepHistoryPurgeTest, FlushStartsDuringReads) {
  Options options = CurrentOptions();
  options.avoid_unnecessary_blocking_io = true;
  Prepare(options);
  Replace();
  ASSERT_EQ(1, env_->GetBackgroundThreads(Env::Priority::HIGH));
  // After the flush, only `iter` holds the SuperVersion that it reads.
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), handles_[0]));
  ASSERT_OK(iter->status());
  ASSERT_OK(Put(0, "d", "post-d"));
  ASSERT_OK(Flush(0));
  ASSERT_OK(dbfull()->TEST_WaitForPurge());

  // Ends the reads when the job does not end, so that the test fails instead of
  // running forever. The job has only a few SuperVersions to delete before the
  // flush starts, so 100 deletions mean that it does not end.
  constexpr int kMaxDeletes = 100;
  std::mutex mutex;
  std::condition_variable cv;
  int num_reads = 0;
  int num_deletes = 0;
  int num_deletes_before_flush = 0;
  bool flush_queued = false;
  bool stop_reads = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallPurge:BeforeDeleteSuperVersion", [&](void*) {
        std::unique_lock<std::mutex> lock(mutex);
        if (++num_deletes == kMaxDeletes) {
          stop_reads = true;
          cv.notify_all();
        }
        // The next read to finish can have started before the job took this
        // SuperVersion. The read after it started later, so wait for two reads.
        const int target = num_reads + 2;
        cv.wait(lock, [&]() {
          return stop_reads || (flush_queued && num_reads >= target);
        });
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::MaybeScheduleFlushOrCompaction:AfterSchedule:0", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        flush_queued = true;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallFlush:start", [&](void*) {
        std::lock_guard<std::mutex> lock(mutex);
        num_deletes_before_flush = num_deletes;
        stop_reads = true;
        cv.notify_all();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Starts the purge job.
  iter.reset();
  port::Thread reader([&]() {
    bool stop = false;
    while (!stop) {
      EXPECT_EQ("old-a", Get(0, "a", s1_));
      std::lock_guard<std::mutex> lock(mutex);
      ++num_reads;
      stop = stop_reads;
      cv.notify_all();
    }
  });
  EXPECT_OK(Put(0, "e", "post-e"));
  EXPECT_OK(Flush(0));
  {
    // Also ends the reads if the flush failed before it started.
    std::lock_guard<std::mutex> lock(mutex);
    stop_reads = true;
    cv.notify_all();
  }
  reader.join();
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(num_deletes_before_flush, 0);
  ASSERT_LT(num_deletes_before_flush, kMaxDeletes);
  db_->ReleaseSnapshot(s1_);
}

// No read type schedules a purge job in this test, because the reading thread
// deletes its view itself. PurgeJobDeletesViewBase tests the exception: a view
// that holds the last reference to its base, the SuperVersion it was built
// from. The first round sets avoid_unnecessary_blocking_io. The second round
// sets only background_purge_on_iterator_cleanup, which applies to iterators.
TEST_F(ExternalSSTFileReplaceKeepHistoryPurgeTest, ReadsScheduleNoPurge) {
  for (bool avoid_blocking_io : {true, false}) {
    SCOPED_TRACE(avoid_blocking_io ? "avoid_unnecessary_blocking_io"
                                   : "background_purge_on_iterator_cleanup");
    Options options = CurrentOptions();
    options.avoid_unnecessary_blocking_io = avoid_blocking_io;
    // GetEntityLazy() and MultiGetEntityLazy() need max_open_files = -1.
    options.max_open_files = -1;
    DestroyAndReopen(options);
    Prepare(options);
    // A large GetMergeOperands() result, here one operand of 64 KB, holds the
    // view until the caller frees the result (see
    // DBImpl::ShouldReferenceSuperVersion()).
    const std::string large(64 << 10, 'l');
    ASSERT_OK(Put(0, "l", large));
    db_->ReleaseSnapshot(s1_);
    s1_ = db_->GetSnapshot();
    Replace();

    ReadOptions latest;
    latest.background_purge_on_iterator_cleanup = !avoid_blocking_io;
    ReadOptions ro = latest;
    ro.snapshot = s1_;
    std::array<ColumnFamilyHandle*, 2> cfs{handles_[0], handles_[1]};
    const std::array<Slice, 2> keys{Slice("a"), Slice("x")};
    auto check_first = [](Iterator* iter, const std::string& value) {
      iter->SeekToFirst();
      ASSERT_OK(iter->status());
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(value, iter->value());
    };
    const std::vector<std::pair<std::string, std::function<void()>>> reads = {
        {"Get", [&]() { ASSERT_EQ("old-a", Get(0, "a", s1_)); }},
        {"MultiGet, two column families",
         [&]() {
           std::array<PinnableSlice, 2> values;
           std::array<Status, 2> statuses;
           db_->MultiGet(ro, keys.size(), cfs.data(), keys.data(),
                         values.data(), statuses.data());
           ASSERT_OK(statuses[0]);
           ASSERT_OK(statuses[1]);
           ASSERT_EQ("old-a", values[0]);
           ASSERT_EQ("other-x", values[1]);
         }},
        {"MultiGetEntity, one column family",
         [&]() {
           PinnableWideColumns entity;
           Status s;
           db_->MultiGetEntity(ro, handles_[0], 1, keys.data(), &entity, &s);
           ASSERT_OK(s);
           ASSERT_EQ(WideColumns({{kDefaultWideColumnName, "old-a"}}),
                     entity.columns());
         }},
        {"GetMergeOperands, large result",
         [&]() {
           PinnableSlice operand;
           GetMergeOperandsOptions merge_options;
           merge_options.expected_max_number_of_operands = 1;
           int num_operands = 0;
           ASSERT_OK(db_->GetMergeOperands(ro, handles_[0], "l", &operand,
                                           &merge_options, &num_operands));
           ASSERT_EQ(1, num_operands);
           ASSERT_EQ(large, operand);
         }},
        {"GetEntityLazy",
         [&]() {
           LazyWideColumns entity;
           ASSERT_OK(db_->GetEntityLazy(ro, handles_[0], "a", &entity));
           ASSERT_EQ("old-a", entity[0].inline_value()->ToString());
         }},
        {"MultiGetEntityLazy",
         [&]() {
           LazyWideColumnsBatch batch;
           Status s;
           db_->MultiGetEntityLazy(ro, handles_[0], 1, keys.data(), &batch, &s);
           ASSERT_OK(s);
           ASSERT_EQ("old-a", batch[0][0].inline_value()->ToString());
         }},
        {"iterator",
         [&]() {
           std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[0]));
           ASSERT_NO_FATAL_FAILURE(check_first(iter.get(), "old-a"));
         }},
        {"iterator without a seek",
         [&]() {
           std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[0]));
           ASSERT_OK(iter->status());
         }},
        {"NewIterators",
         [&]() {
           std::vector<Iterator*> iters;
           ASSERT_OK(db_->NewIterators(ro, {handles_[0], handles_[1]}, &iters));
           std::unique_ptr<Iterator> iter0(iters[0]);
           std::unique_ptr<Iterator> iter1(iters[1]);
           ASSERT_NO_FATAL_FAILURE(check_first(iter0.get(), "old-a"));
           ASSERT_NO_FATAL_FAILURE(check_first(iter1.get(), "other-x"));
         }},
        {"Refresh",
         [&]() {
           std::unique_ptr<Iterator> iter(
               db_->NewIterator(latest, handles_[0]));
           ASSERT_NO_FATAL_FAILURE(check_first(iter.get(), "new-b"));
           ASSERT_OK(iter->Refresh(s1_));
           ASSERT_NO_FATAL_FAILURE(check_first(iter.get(), "old-a"));
           // Releases the view of the first Refresh().
           ASSERT_OK(iter->Refresh(s1_));
           ASSERT_NO_FATAL_FAILURE(check_first(iter.get(), "old-a"));
         }},
    };

    ASSERT_NO_FATAL_FAILURE(BlockPurgeJobs());
    for (const auto& [name, read] : reads) {
      SCOPED_TRACE(name);
      for (int i = 0; i < 10; ++i) {
        ASSERT_NO_FATAL_FAILURE(read());
      }
      ASSERT_EQ(0U, NumQueuedPurgeJobs());
    }
    ASSERT_NO_FATAL_FAILURE(UnblockPurgeJobs());
    db_->ReleaseSnapshot(s1_);
  }
}

// A view holds a reference on its base, the SuperVersion it was built from.
// After a flush installs a new SuperVersion, the view can hold the last
// reference to its base. Deleting the view then also deletes the base and its
// memtable, so a purge job must delete the view.
TEST_F(ExternalSSTFileReplaceKeepHistoryPurgeTest, PurgeJobDeletesViewBase) {
  Options options = CurrentOptions();
  options.avoid_unnecessary_blocking_io = true;
  Prepare(options);
  Replace();
  // One entry for each SuperVersion that a purge job deletes. The entry is true
  // for a view that also deletes its base.
  std::vector<bool> deletes;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCallPurge:BeforeDeleteSuperVersion", [&](void* arg) {
        const SuperVersion* sv = static_cast<SuperVersion*>(arg);
        deletes.push_back(sv->is_replaced_version_view &&
                          sv->view_base_to_delete != nullptr);
      });
  // Runs while a view is alive. After the flush, only views hold the base,
  // whose memtable has the new key.
  auto flush_and_block = [&]() {
    ASSERT_OK(Put(0, "d", "post-d"));
    ASSERT_OK(Flush(0));
    ASSERT_NO_FATAL_FAILURE(BlockPurgeJobs());
    deletes.clear();
  };
  // Runs after the view was released.
  auto check_purge = [&]() {
    ASSERT_EQ(1U, NumQueuedPurgeJobs());
    ASSERT_NO_FATAL_FAILURE(UnblockPurgeJobs());
    ASSERT_EQ(std::vector<bool>{true}, deletes);
  };

  // The views of two iterators have the same base. The first iterator that
  // releases its view does not hold the last reference to the base, so it
  // schedules no purge job.
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Iterator> iter1(db_->NewIterator(AtS1(), handles_[0]));
  std::unique_ptr<Iterator> iter2(db_->NewIterator(AtS1(), handles_[0]));
  ASSERT_EQ(kOldScan, Scan(iter1.get()));
  ASSERT_EQ(kOldScan, Scan(iter2.get()));
  ASSERT_NO_FATAL_FAILURE(flush_and_block());
  iter1.reset();
  ASSERT_EQ(0U, NumQueuedPurgeJobs());
  iter2.reset();
  ASSERT_NO_FATAL_FAILURE(check_purge());

  // A Get() releases the view. The flush runs in the middle of the Get(), after
  // the Get() has built its view.
  bool flushed = false;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::GetImpl:3", [&](void*) {
    if (!flushed) {
      flushed = true;
      ASSERT_NO_FATAL_FAILURE(flush_and_block());
    }
  });
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_TRUE(flushed);
  ASSERT_NO_FATAL_FAILURE(check_purge());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  db_->ReleaseSnapshot(s1_);
}

// The replacement files keep the base sequence number assignment, so
// allow_global_seqno = false works for files that do not overlap each other.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, NoGlobalSeqnoWorks) {
  Prepare(CurrentOptions());
  IngestExternalFileArg arg;
  arg.column_family = handles_[0];
  arg.external_files = {replacement_};
  arg.atomic_replace_range = {{nullptr, nullptr}};
  arg.options.allow_global_seqno = false;
  ASSERT_OK(dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg}));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("NOT_FOUND", Get(0, "a"));
  ASSERT_EQ("new-c", Get(0, "c"));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", s1_));
  db_->ReleaseSnapshot(s1_);
}

// Replacement files that overlap each other get sequence numbers after the
// cutoff, as in the base replacement. No snapshot can be at the cutoff then,
// because the published sequence number goes from C-1 to the largest file
// sequence number. Reads at C-1 and after the replacement are unchanged, and
// the last sequence number covers the files after a reopen.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, OverlappingReplacementFiles) {
  Options options = CurrentOptions();
  Prepare(options);
  const SequenceNumber cutoff = s1_->GetSequenceNumber() + 1;
  const std::string file1 = sst_files_dir_ + "o1.sst";
  const std::string file2 = sst_files_dir_ + "o2.sst";
  ASSERT_OK(WriteSstFile(options, file1, {{"b", "new-b1"}, {"c", "new-c"}}));
  ASSERT_OK(WriteSstFile(options, file2, {{"b", "new-b2"}, {"d", "new-d"}}));
  IngestExternalFileArg arg;
  arg.column_family = handles_[0];
  arg.external_files = {file1, file2};
  arg.atomic_replace_range = {{nullptr, nullptr}};
  ASSERT_OK(dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg}));
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  SequenceNumber max_file_seqno = 0;
  for (const auto& file : live) {
    if (file.column_family_name == kDefaultColumnFamilyName) {
      // The files overlap each other, so every file gets a sequence number
      // after the cutoff.
      ASSERT_GT(file.smallest_seqno, cutoff);
      max_file_seqno = std::max(max_file_seqno, file.largest_seqno);
    }
  }
  ASSERT_GT(max_file_seqno, cutoff);
  ASSERT_EQ(max_file_seqno, db_->GetLatestSequenceNumber());
  const Snapshot* s_after = db_->GetSnapshot();
  ASSERT_EQ("old-b", Get(0, "b", s1_));
  ASSERT_EQ("NOT_FOUND", Get(0, "d", s1_));
  ASSERT_EQ("new-b2", Get(0, "b", s_after));
  ASSERT_EQ("new-c", Get(0, "c", s_after));
  ASSERT_EQ("new-b2", Get(0, "b"));
  db_->ReleaseSnapshot(s_after);
  db_->ReleaseSnapshot(s1_);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_GE(db_->GetLatestSequenceNumber(), max_file_seqno);
  ASSERT_EQ("new-b2", Get(0, "b"));
  ASSERT_EQ("new-d", Get(0, "d"));
}

// The last sequence number covers every file sequence number after a crash
// with no later write: replacement files that overlap each other get numbers
// after the cutoff. Checked for the keep-history replacement, the base
// whole-CF replacement and a plain ingestion.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, OverlapLastSequenceAfterCrash) {
  for (int mode = 0; mode < 3; ++mode) {
    SCOPED_TRACE(mode == 0   ? "keep-history replacement"
                 : mode == 1 ? "base whole-CF replacement"
                             : "plain ingestion");
    Options options = CurrentOptions();
    options.env = fault_injection_test_env_.get();
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "old-a"));
    ASSERT_OK(Put("b", "old-b"));
    ASSERT_OK(Flush());
    // FaultInjectionTestEnv refuses to create a file that already exists, so
    // each mode writes its own files.
    const std::string file1 =
        sst_files_dir_ + "o1_" + std::to_string(mode) + ".sst";
    const std::string file2 =
        sst_files_dir_ + "o2_" + std::to_string(mode) + ".sst";
    ASSERT_OK(WriteSstFile(options, file1, {{"b", "new-b1"}, {"c", "new-c"}}));
    ASSERT_OK(WriteSstFile(options, file2, {{"b", "new-b2"}, {"d", "new-d"}}));
    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = {file1, file2};
    if (mode == 0) {
      arg.atomic_replace_range = {{nullptr, nullptr}};
      ASSERT_OK(dbfull()->TEST_ReplaceColumnFamilyFilesKeepHistory({arg}));
    } else {
      if (mode == 1) {
        arg.atomic_replace_range = {{nullptr, nullptr}};
        arg.options.snapshot_consistency = false;
      }
      ASSERT_OK(db_->IngestExternalFiles({arg}));
    }
    SequenceNumber max_file_seqno = 0;
    std::vector<LiveFileMetaData> live;
    db_->GetLiveFilesMetaData(&live);
    for (const auto& file : live) {
      max_file_seqno = std::max(max_file_seqno, file.largest_seqno);
    }
    ASSERT_GT(max_file_seqno, 0U);
    // Crash with no later write. The file system is off while the DB
    // closes, so Close() cannot write or delete files.
    fault_injection_test_env_->SetFilesystemActive(false);
    Close();
    ASSERT_OK(fault_injection_test_env_->DropUnsyncedFileData());
    fault_injection_test_env_->SetFilesystemActive(true);
    Reopen(options);
    EXPECT_GE(db_->GetLatestSequenceNumber(), max_file_seqno);
    ASSERT_EQ("new-b2", Get("b"));
    Close();
  }
}

// With leveled automatic compaction, repeated replacements after the old
// snapshot is released all succeed, and no bottommost compaction runs: the
// replacement files keep sequence number 0, so there is nothing to zero, and
// no such compaction can block the next replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, RepeatedAfterRelease) {
  class ReasonListener : public EventListener {
   public:
    void OnCompactionBegin(DB*, const CompactionJobInfo& info) override {
      if (info.compaction_reason == CompactionReason::kBottommostFiles) {
        bottommost_.fetch_add(1);
      }
    }
    std::atomic<int> bottommost_{0};
  };
  std::shared_ptr<ReasonListener> listener = std::make_shared<ReasonListener>();
  Options options = CurrentOptions();
  options.compaction_style = kCompactionStyleLevel;
  options.listeners = {listener};
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "v0"));
  ASSERT_OK(Flush());
  for (int i = 1; i <= 5; ++i) {
    SCOPED_TRACE("replacement " + std::to_string(i));
    const Snapshot* snap = db_->GetSnapshot();
    const std::string file = sst_files_dir_ + "r" + std::to_string(i) + ".sst";
    ASSERT_OK(WriteSstFile(options, file, {{"a", "v" + std::to_string(i)}}));
    ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
    ASSERT_EQ("v" + std::to_string(i - 1), Get("a", snap));
    // A later write and the release make every replacement file older than
    // the oldest snapshot, and the flush recomputes the bottommost files
    // marked for compaction.
    ASSERT_OK(Put("w" + std::to_string(i), "x"));
    db_->ReleaseSnapshot(snap);
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
  }
  ASSERT_EQ(0, listener->bottommost_.load());
  ASSERT_EQ("v5", Get("a"));
}

// A transaction whose snapshot predates the replacement gets a conflict on
// a key that the replacement wrote and on a key that it removed, so it
// cannot write over the replacement with data it read from the old state.
// A transaction whose snapshot is after the replacement commits.
// Pessimistic (WriteCommitted) and optimistic.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TransactionConflict) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  const std::string file = sst_files_dir_ + "r.sst";
  auto prepare_files = [&]() {
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "old-a"));
    ASSERT_OK(Put("b", "old-b"));
    ASSERT_OK(Flush());
    // The replacement writes b and removes a.
    ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
    Close();
  };
  ASSERT_NO_FATAL_FAILURE(prepare_files());
  {
    TransactionDB* txn_db = nullptr;
    ASSERT_OK(
        TransactionDB::Open(options, TransactionDBOptions(), dbname_, &txn_db));
    std::unique_ptr<TransactionDB> owner(txn_db);
    TransactionOptions txn_options;
    txn_options.set_snapshot = true;
    std::unique_ptr<Transaction> old_txn(
        txn_db->BeginTransaction(WriteOptions(), txn_options));
    ASSERT_OK(
        ReplaceKeepHistory(static_cast_with_check<DBImpl>(txn_db->GetRootDB()),
                           txn_db->DefaultColumnFamily(), file));
    ReadOptions ro;
    ro.snapshot = old_txn->GetSnapshot();
    std::string value;
    for (const char* key : {"a", "b"}) {
      SCOPED_TRACE(key);
      ASSERT_OK(old_txn->Get(ro, key, &value));
      ASSERT_EQ(std::string("old-") + key, value);
      Status s = old_txn->GetForUpdate(ro, key, &value);
      ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
    }
    old_txn.reset();
    std::unique_ptr<Transaction> new_txn(
        txn_db->BeginTransaction(WriteOptions(), txn_options));
    ro.snapshot = new_txn->GetSnapshot();
    ASSERT_OK(new_txn->GetForUpdate(ro, "b", &value));
    ASSERT_EQ("new-b", value);
    ASSERT_OK(new_txn->Put("b", "txn-b"));
    ASSERT_OK(new_txn->Commit());
  }

  ASSERT_NO_FATAL_FAILURE(prepare_files());
  {
    OptimisticTransactionDB* otxn_db = nullptr;
    ASSERT_OK(OptimisticTransactionDB::Open(options, dbname_, &otxn_db));
    std::unique_ptr<OptimisticTransactionDB> owner(otxn_db);
    OptimisticTransactionOptions txn_options;
    txn_options.set_snapshot = true;
    // One transaction per key, both with a snapshot before the replacement.
    std::vector<std::unique_ptr<Transaction>> old_txns;
    for (const char* key : {"a", "b"}) {
      old_txns.emplace_back(
          otxn_db->BeginTransaction(WriteOptions(), txn_options));
      ReadOptions ro;
      ro.snapshot = old_txns.back()->GetSnapshot();
      std::string value;
      ASSERT_OK(old_txns.back()->GetForUpdate(ro, key, &value));
    }
    ASSERT_OK(ReplaceKeepHistory(
        static_cast_with_check<DBImpl>(otxn_db->GetBaseDB()->GetRootDB()),
        otxn_db->DefaultColumnFamily(), file));
    for (size_t i = 0; i < old_txns.size(); ++i) {
      SCOPED_TRACE(i == 0 ? "a" : "b");
      ASSERT_OK(old_txns[i]->Put(i == 0 ? "a" : "b", "txn"));
      Status s = old_txns[i]->Commit();
      ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
    }
    old_txns.clear();
    std::unique_ptr<Transaction> new_txn(
        otxn_db->BeginTransaction(WriteOptions(), txn_options));
    ReadOptions ro;
    ro.snapshot = new_txn->GetSnapshot();
    std::string value;
    ASSERT_OK(new_txn->GetForUpdate(ro, "b", &value));
    ASSERT_OK(new_txn->Put("b", "txn-b"));
    ASSERT_OK(new_txn->Commit());
  }
  Reopen(options);
  ASSERT_EQ("txn-b", Get("b"));
  ASSERT_EQ("NOT_FOUND", Get("a"));
}

// An optimistic transaction without a snapshot tracks a key at the sequence
// number of its read. No snapshot is alive here, so the replacement drops its
// entry at once. The conflict check still uses the cutoff of that replacement,
// so the transaction gets Busy for a key that the replacement wrote ("b") and
// for a key that it removed ("a"), with both validation policies.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TransactionNoSnapshot) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  const std::string file = sst_files_dir_ + "r.sst";
  for (OccValidationPolicy policy : {OccValidationPolicy::kValidateSerial,
                                     OccValidationPolicy::kValidateParallel}) {
    for (const char* key : {"a", "b"}) {
      SCOPED_TRACE(std::string(policy == OccValidationPolicy::kValidateSerial
                                   ? "serial "
                                   : "parallel ") +
                   key);
      DestroyAndReopen(options);
      ASSERT_OK(Put("a", "old-a"));
      ASSERT_OK(Put("b", "old-b"));
      ASSERT_OK(Flush());
      ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
      Close();
      OptimisticTransactionDBOptions occ_options;
      occ_options.validate_policy = policy;
      std::vector<ColumnFamilyHandle*> handles;
      OptimisticTransactionDB* otxn_db = nullptr;
      ASSERT_OK(OptimisticTransactionDB::Open(
          DBOptions(options), occ_options, dbname_,
          {ColumnFamilyDescriptor(kDefaultColumnFamilyName, options)}, &handles,
          &otxn_db));
      std::unique_ptr<OptimisticTransactionDB> owner(otxn_db);
      std::unique_ptr<ColumnFamilyHandle> handle(handles[0]);
      DBImpl* db_impl =
          static_cast_with_check<DBImpl>(otxn_db->GetBaseDB()->GetRootDB());
      std::unique_ptr<Transaction> txn(
          otxn_db->BeginTransaction(WriteOptions()));
      std::string value;
      ASSERT_OK(txn->GetForUpdate(ReadOptions(), handle.get(), key, &value));
      ASSERT_EQ(std::string("old-") + key, value);
      ASSERT_OK(ReplaceKeepHistory(db_impl, handle.get(), file));
      ASSERT_EQ(0U, NumReplacedVersions(db_impl, handle.get()));
      ASSERT_OK(txn->Put(handle.get(), key, "txn"));
      const Status s = txn->Commit();
      ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
      txn.reset();
      const Status get = otxn_db->Get(ReadOptions(), handle.get(), "a", &value);
      ASSERT_TRUE(get.IsNotFound()) << get.ToString();
      ASSERT_OK(otxn_db->Get(ReadOptions(), handle.get(), "b", &value));
      ASSERT_EQ("new-b", value);
    }
  }
}

// An optimistic transaction whose snapshot predates the replacement, with a
// write in the memtable before the replacement (so the replacement flushes).
// OptimisticTransactionDB keeps memtable history, so the memtable check still
// covers the transaction's snapshot and does not return TryAgain. The
// replaced-Version check makes the commit get Busy.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TransactionConflictAfterFlush) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("b", "old-b"));
  const std::string file = sst_files_dir_ + "r.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
  Close();
  OptimisticTransactionDB* otxn_db = nullptr;
  ASSERT_OK(OptimisticTransactionDB::Open(options, dbname_, &otxn_db));
  std::unique_ptr<OptimisticTransactionDB> owner(otxn_db);
  ASSERT_OK(otxn_db->Put(WriteOptions(), "m", "in-memtable"));
  OptimisticTransactionOptions txn_options;
  txn_options.set_snapshot = true;
  std::unique_ptr<Transaction> txn(
      otxn_db->BeginTransaction(WriteOptions(), txn_options));
  ReadOptions ro;
  ro.snapshot = txn->GetSnapshot();
  std::string value;
  ASSERT_OK(txn->GetForUpdate(ro, "b", &value));
  ASSERT_OK(ReplaceKeepHistory(
      static_cast_with_check<DBImpl>(otxn_db->GetBaseDB()->GetRootDB()),
      otxn_db->DefaultColumnFamily(), file));
  ASSERT_OK(txn->Put("b", "txn"));
  const Status s = txn->Commit();
  ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
  txn.reset();
}

namespace {
// Counts the files in `dir` whose name ends with `suffix`.
size_t CountFilesOnDisk(Env* env, const std::string& dir,
                        const std::string& suffix) {
  std::vector<std::string> children;
  EXPECT_OK(env->GetChildren(dir, &children));
  size_t count = 0;
  for (const auto& name : children) {
    if (name.size() > suffix.size() &&
        name.compare(name.size() - suffix.size(), suffix.size(), suffix) == 0) {
      ++count;
    }
  }
  return count;
}

std::set<uint64_t> LiveSstFileNumbers(DB* db, ColumnFamilyHandle* cfh) {
  ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(cfh, &meta);
  std::set<uint64_t> numbers;
  for (const auto& level : meta.levels) {
    for (const auto& file : level.files) {
      numbers.insert(file.file_number);
    }
  }
  return numbers;
}

// Checks that `after` is not empty and shares no file number with `before`,
// so a compaction rewrote every live file.
void AssertAllNewFiles(const std::set<uint64_t>& before,
                       const std::set<uint64_t>& after) {
  ASSERT_FALSE(after.empty());
  for (uint64_t number : after) {
    ASSERT_EQ(0U, before.count(number))
        << "file " << number << " not rewritten";
  }
}

// The sequence numbers of all entries of `key` in `cfh`, newest first.
std::vector<SequenceNumber> KeySequences(DB* db, ColumnFamilyHandle* cfh,
                                         const std::string& key) {
  std::vector<KeyVersion> versions;
  EXPECT_OK(GetAllKeyVersions(db, cfh, OptSlice(Slice(key)),
                              OptSlice(Slice(key)), 100, &versions));
  std::vector<SequenceNumber> seqs;
  seqs.reserve(versions.size());
  for (const auto& v : versions) {
    seqs.push_back(v.sequence);
  }
  return seqs;
}
}  // namespace

// Three replacements with live snapshots in several intervals, released out
// of order. Each snapshot reads the state of its own interval, including
// negative lookups, and after each release only the intervals that still
// have a snapshot keep their files on disk. The column family's file list
// (GetColumnFamilyMetaData()) shows only the current files.
//
// State i (i = 0..3) is {k = v<i>, only<i> = x}. State 0 is written and
// flushed; state i (i >= 1) is the result of replacement i. Snapshot s<i> is
// taken in state i.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, RepeatedIntervalsOutOfOrder) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = db_->DefaultColumnFamily();
  ASSERT_OK(Put("k", "v0"));
  ASSERT_OK(Put("only0", "x"));
  ASSERT_OK(Flush());

  std::vector<const Snapshot*> snaps;
  std::vector<std::set<uint64_t>> state_files;
  for (int i = 0; i <= 3; ++i) {
    if (i > 0) {
      const std::string file =
          sst_files_dir_ + "r" + std::to_string(i) + ".sst";
      ASSERT_OK(WriteSstFile(
          options, file,
          {{"k", "v" + std::to_string(i)}, {"only" + std::to_string(i), "x"}}));
      ASSERT_OK(ReplaceKeepHistory(dbfull(), cf, file));
    }
    state_files.push_back(LiveSstFileNumbers(db_.get(), cf));
    snaps.push_back(db_->GetSnapshot());
  }
  // s0, s1 and s2 each lie in the interval of one replacement, so all three
  // replaced Versions are kept. s3 reads the current state.
  ASSERT_EQ(3U, NumReplacedVersions(dbfull(), cf));

  auto check_state = [&](int i) {
    const Snapshot* snap = snaps[i];
    ASSERT_EQ("v" + std::to_string(i), Get("k", snap));
    for (int j = 0; j <= 3; ++j) {
      ASSERT_EQ(i == j ? "x" : "NOT_FOUND",
                Get("only" + std::to_string(j), snap));
    }
    ReadOptions ro;
    ro.snapshot = snap;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro, cf));
    ASSERT_EQ("k=v" + std::to_string(i) + ";only" + std::to_string(i) + "=x;",
              Scan(iter.get()));
  };
  auto check_files = [&](const std::vector<int>& live_states) {
    // Drop the unused intervals and delete their files.
    ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
    std::set<uint64_t> expected = state_files[3];
    for (int i : live_states) {
      expected.insert(state_files[i].begin(), state_files[i].end());
    }
    // Only the current files are in the file list of the column family.
    ASSERT_EQ(state_files[3], LiveSstFileNumbers(db_.get(), cf));
    // On disk: the current files plus those of the kept intervals.
    ASSERT_EQ(expected.size(), CountFilesOnDisk(env_, dbname_, ".sst"));
    for (uint64_t number : expected) {
      ASSERT_OK(env_->FileExists(MakeTableFileName(dbname_, number)));
    }
  };
  for (int i = 0; i <= 3; ++i) {
    SCOPED_TRACE("state " + std::to_string(i));
    ASSERT_NO_FATAL_FAILURE(check_state(i));
  }
  ASSERT_NO_FATAL_FAILURE(check_files({0, 1, 2}));

  // Release order: s1, s3, s0, s2.
  db_->ReleaseSnapshot(snaps[1]);
  ASSERT_NO_FATAL_FAILURE(check_state(0));
  ASSERT_NO_FATAL_FAILURE(check_state(2));
  ASSERT_NO_FATAL_FAILURE(check_files({0, 2}));
  db_->ReleaseSnapshot(snaps[3]);
  ASSERT_NO_FATAL_FAILURE(check_files({0, 2}));
  db_->ReleaseSnapshot(snaps[0]);
  ASSERT_NO_FATAL_FAILURE(check_state(2));
  ASSERT_NO_FATAL_FAILURE(check_files({2}));
  db_->ReleaseSnapshot(snaps[2]);
  ASSERT_NO_FATAL_FAILURE(check_files({}));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), cf));
}

// A race while the replacement writes the MANIFEST (with the DB mutex
// released): an unrelated snapshot is released, a drop pass runs, and then a
// new snapshot gets a sequence number below the cutoff. The pending entry must
// survive the drop pass, so the new snapshot reads the old state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, SnapshotRaceAtManifestWrite) {
  Prepare(CurrentOptions());
  // Only the snapshot taken in the window may keep the entry alive.
  db_->ReleaseSnapshot(s1_);
  const Snapshot* unrelated = db_->GetSnapshot();
  const SequenceNumber before = unrelated->GetSequenceNumber();
  const Snapshot* in_window = nullptr;
  std::atomic<int> drop_passes{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::DropUnusedReplacedVersions:Start",
      [&](void*) { drop_passes.fetch_add(1); });
  // Other MANIFEST writes happen before the replacement's own (for example,
  // the file number reservation), so arm at the replacement's LogAndApply().
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (!armed) {
          return;
        }
        armed = false;
        // The DB mutex is released here. ReleaseSnapshot() runs no drop;
        // WaitForCompact() processes the release and runs the drop pass,
        // which must keep the pending entry. Prepare() turns automatic
        // compactions off and no flush is requested, so WaitForCompact() has
        // no job to wait for. A flush or compaction here would wait for this
        // MANIFEST write, and the test would hang.
        const int drops_before = drop_passes.load();
        db_->ReleaseSnapshot(unrelated);
        ASSERT_OK(dbfull()->WaitForCompact(WaitForCompactOptions()));
        // The drop pass ran inside the window.
        ASSERT_GT(drop_passes.load(), drops_before);
        ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
        in_window = db_->GetSnapshot();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Replace();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(armed);
  ASSERT_NE(nullptr, in_window);
  ASSERT_EQ(before, in_window->GetSequenceNumber());

  ASSERT_EQ("old-a", Get(0, "a", in_window));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", in_window));
  // in_window alone keeps the old state.
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("old-b", Get(0, "b", in_window));
  db_->ReleaseSnapshot(in_window);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
}

// A pessimistic transaction whose snapshot predates the replacement calls
// GetForUpdate() on a key while the replacement writes the MANIFEST (with the
// DB mutex released). The replacement adds its pending entry before that
// write, so the conflict check already sees the new cutoff and returns Busy.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, TransactionInManifestWindow) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());
  const std::string file = sst_files_dir_ + "r.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
  Close();
  TransactionDB* txn_db = nullptr;
  ASSERT_OK(
      TransactionDB::Open(options, TransactionDBOptions(), dbname_, &txn_db));
  std::unique_ptr<TransactionDB> owner(txn_db);
  TransactionOptions txn_options;
  txn_options.set_snapshot = true;
  std::unique_ptr<Transaction> old_txn(
      txn_db->BeginTransaction(WriteOptions(), txn_options));
  ReadOptions ro;
  ro.snapshot = old_txn->GetSnapshot();
  // Other MANIFEST writes happen before the replacement's own (for example,
  // the file number reservation), so arm at the replacement's LogAndApply().
  // The DB mutex is released at WriteManifest, so the lock manager and the
  // conflict check can run here. The conflict check may take the DB mutex to
  // reference the current SuperVersion.
  bool armed = false;
  bool ran = false;
  Status in_window;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (!armed) {
          return;
        }
        armed = false;
        ran = true;
        std::string value;
        in_window = old_txn->GetForUpdate(ro, "a", &value);
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(
      ReplaceKeepHistory(static_cast_with_check<DBImpl>(txn_db->GetRootDB()),
                         txn_db->DefaultColumnFamily(), file));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(ran);
  ASSERT_EQ(Status::Code::kBusy, in_window.code()) << in_window.ToString();
  old_txn.reset();
}

// Four threads take a snapshot, read and release it in a loop while the
// main thread runs 20 replacements. Every read returns the state of the
// interval that its snapshot is in: a Get, a multi-CF MultiGet, and some
// iterators, new at the snapshot or refreshed to it. State i is
// {k = v<i>, only<i> = x}. Reader 0's first snapshot is taken before the
// first replacement and held until a replacement finishes, so its reads are
// routed to a replaced Version; that round always runs both iterators.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ConcurrentAcquireRelease) {
  const uint32_t seed = static_cast<uint32_t>(env_->NowMicros());
  SCOPED_TRACE("seed " + std::to_string(seed));
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  CreateAndReopenWithCF({"other"}, options);
  ASSERT_OK(Put(0, "k", "v0"));
  ASSERT_OK(Put(0, "only0", "x"));
  ASSERT_OK(Flush(0));

  constexpr int kReplacements = 20;
  constexpr int kThreads = 4;
  struct Observation {
    SequenceNumber seq = 0;
    // True for reader 0's first snapshot, which always runs both iterators.
    bool forced = false;
    std::string k;
    // Set only when this round made the iterator.
    std::optional<std::string> scan;
    std::string multiget_k;
    std::optional<std::string> refresh_scan;
    // The number of finished replacements before the reads.
    int replacements_before = 0;
  };
  std::atomic<int> replacements_done{0};
  std::vector<std::vector<Observation>> observed(kThreads);
  std::array<std::atomic<bool>, kThreads> first_read{};
  // Set when reader 0 holds its first snapshot.
  std::atomic<bool> reader0_snapshot{false};
  std::atomic<bool> done{false};
  std::vector<std::thread> readers;
  readers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    readers.emplace_back([&, t]() {
      SCOPED_TRACE("seed " + std::to_string(seed + t));
      Random rnd(seed + t);
      int n = 0;
      bool first_snapshot = true;
      while (!done.load()) {
        // A write per snapshot spreads the snapshot sequence numbers.
        EXPECT_OK(db_->Put(WriteOptions(), handles_[1],
                           "token" + std::to_string(t), std::to_string(n++)));
        const Snapshot* snap = db_->GetSnapshot();
        if (t == 0) {
          reader0_snapshot.store(true);
          // Reader 0 holds its snapshot until a replacement finishes, so
          // some of its reads are routed to a replaced Version.
          const int before = replacements_done.load();
          while (!done.load() && replacements_done.load() == before) {
            std::this_thread::yield();
          }
        }
        ReadOptions ro;
        ro.snapshot = snap;
        Observation obs;
        obs.forced = t == 0 && first_snapshot;
        first_snapshot = false;
        obs.seq = snap->GetSequenceNumber();
        obs.replacements_before = replacements_done.load();
        PinnableSlice value;
        Status s = db_->Get(ro, handles_[0], "k", &value);
        obs.k = s.ok() ? value.ToString() : s.ToString();
        if (obs.forced || rnd.OneIn(2)) {
          std::unique_ptr<Iterator> iter(db_->NewIterator(ro, handles_[0]));
          obs.scan = Scan(iter.get());
        }
        // A MultiGet over both column families at the same snapshot. Only
        // the default column family is replaced.
        const std::string token = "token" + std::to_string(t);
        std::array<ColumnFamilyHandle*, 2> cfs{handles_[0], handles_[1]};
        std::array<Slice, 2> keys{Slice("k"), Slice(token)};
        std::array<PinnableSlice, 2> values;
        std::array<Status, 2> statuses;
        db_->MultiGet(ro, cfs.size(), cfs.data(), keys.data(), values.data(),
                      statuses.data());
        obs.multiget_k =
            statuses[0].ok() ? values[0].ToString() : statuses[0].ToString();
        EXPECT_OK(statuses[1]);
        EXPECT_EQ(std::to_string(n - 1), values[1].ToString());
        // An iterator at the latest state refreshed to the snapshot.
        if (obs.forced || rnd.OneIn(2)) {
          std::unique_ptr<Iterator> iter(
              db_->NewIterator(ReadOptions(), handles_[0]));
          EXPECT_OK(iter->Refresh(snap));
          obs.refresh_scan = Scan(iter.get());
        }
        db_->ReleaseSnapshot(snap);
        observed[t].push_back(std::move(obs));
        first_read[t].store(true);
      }
    });
  }
  // Join the readers on every return: a joinable thread at the end of the
  // test would abort the test binary.
  Defer join_readers([&]() {
    done.store(true);
    for (auto& reader : readers) {
      if (reader.joinable()) {
        reader.join();
      }
    }
  });

  // Start the replacements only after readers 1..3 have read once and reader
  // 0 holds a snapshot, so the reads overlap the replacements. Reader 0 waits
  // for a replacement.
  while (true) {
    size_t started = 0;
    for (int t = 1; t < kThreads; ++t) {
      started += first_read[t].load() ? 1 : 0;
    }
    if (started == kThreads - 1 && reader0_snapshot.load()) {
      break;
    }
    std::this_thread::yield();
  }
  // cutoffs[i - 1] is the cutoff of replacement i, read when its entry is added
  // (the DB mutex is held there, and the newest cutoff is the new one).
  std::vector<SequenceNumber> cutoffs;
  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles_[0])->cfd();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { cutoffs.push_back(cfd->MaxReplacedCutoff()); });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 1; i <= kReplacements; ++i) {
    const std::string file = sst_files_dir_ + "r" + std::to_string(i) + ".sst";
    ASSERT_OK(WriteSstFile(
        options, file,
        {{"k", "v" + std::to_string(i)}, {"only" + std::to_string(i), "x"}}));
    ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], file));
    ASSERT_EQ(static_cast<size_t>(i), cutoffs.size());
    replacements_done.store(i);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  done.store(true);
  for (auto& reader : readers) {
    reader.join();
  }

  size_t num_observed = 0;
  size_t num_older = 0;
  size_t num_forced = 0;
  for (const auto& per_thread : observed) {
    for (const Observation& obs : per_thread) {
      ++num_observed;
      const int state = static_cast<int>(
          std::upper_bound(cutoffs.begin(), cutoffs.end(), obs.seq) -
          cutoffs.begin());
      SCOPED_TRACE("seq " + std::to_string(obs.seq));
      // A read whose snapshot is below the cutoff of a replacement that
      // finished before the reads started was routed to a replaced Version.
      num_older += state < obs.replacements_before ? 1 : 0;
      ASSERT_EQ("v" + std::to_string(state), obs.k);
      ASSERT_EQ("v" + std::to_string(state), obs.multiget_k);
      const std::string expected_scan = "k=v" + std::to_string(state) +
                                        ";only" + std::to_string(state) + "=x;";
      if (obs.scan.has_value()) {
        ASSERT_EQ(expected_scan, *obs.scan);
      }
      if (obs.refresh_scan.has_value()) {
        ASSERT_EQ(expected_scan, *obs.refresh_scan);
      }
      if (obs.forced) {
        // The forced round was routed and ran both iterators.
        ++num_forced;
        ASSERT_LT(state, obs.replacements_before);
        ASSERT_TRUE(obs.scan.has_value());
        ASSERT_TRUE(obs.refresh_scan.has_value());
      }
    }
  }
  ASSERT_GT(num_observed, 0U);
  ASSERT_EQ(1U, num_forced);
  // Some reads were routed.
  ASSERT_GT(num_older, 0U);
  // The test leaks no Versions or files.
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  ASSERT_EQ(live.size(), CountFilesOnDisk(env_, dbname_, ".sst"));
  ASSERT_EQ(1U, LiveSstFileNumbers(db_.get(), handles_[0]).size());
}

// ReleaseSnapshot() takes no DB mutex, also below a cutoff: here the test
// thread holds the DB mutex while it releases the old snapshot. The drop runs
// at the next DB mutex holder that processes snapshot releases, and only when
// a replaced Version exists.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ReleaseWithoutDbMutex) {
  Prepare(CurrentOptions());
  std::atomic<int> drop_calls{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::DropUnusedReplacedVersions:Start",
      [&](void*) { drop_calls.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  // No replaced Version exists yet, so no drop runs.
  db_->ReleaseSnapshot(db_->GetSnapshot());
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0, drop_calls.load());
  Replace();
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  const int after_replace = drop_calls.load();
  // s1 is below the cutoff. The release must not wait for the DB mutex.
  dbfull()->TEST_LockMutex();
  db_->ReleaseSnapshot(s1_);
  dbfull()->TEST_UnlockMutex();
  ASSERT_EQ(after_replace, drop_calls.load());
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(after_replace + 1, drop_calls.load());
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// Code that RocksDB runs with the DB mutex held releases a snapshot older
// than the replacement. Listener callbacks can do that: ReFitLevel() calls
// OnStallConditionsChanged() with the DB mutex held. Here a sync point in
// ReFitLevel(), also under the DB mutex, stands in for the callback, because
// a stall change at that point needs a compaction setup that the refit of
// one file cannot give. The release must not take the DB mutex, or the
// thread would lock it twice and hang. The sync point runs before the refit
// installs its SuperVersion, so that install processes the release and drops
// the entry. A release from a real OnStallConditionsChanged() callback runs
// after the install, so the next DB mutex holder that processes releases
// drops the entry. The purge at the end of the next flush deletes the old
// file.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ReleaseUnderDbMutexInRefit) {
  Options options = CurrentOptions();
  options.num_levels = 7;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "old-a"));
  ASSERT_OK(Flush());
  const Snapshot* s1 = db_->GetSnapshot();
  const std::vector<std::string> old_files =
      LiveSstFiles(db_.get(), db_->DefaultColumnFamily());
  ASSERT_EQ(1U, old_files.size());
  const std::string file = sst_files_dir_ + "r.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), db_->DefaultColumnFamily()));
  ASSERT_EQ("old-a", Get("a", s1));

  bool released = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ReFitLevel:PostRegisterCompaction", [&](void*) {
        dbfull()->mutex()->AssertHeld();
        db_->ReleaseSnapshot(s1);
        released = true;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 1;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(released);
  ASSERT_EQ("0,1", FilesPerLevel());
  // The SuperVersion install of the refit processed the release and dropped
  // the entry.
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), db_->DefaultColumnFamily()));
  ASSERT_OK(env_->FileExists(old_files[0]));

  // The purge at the end of the next flush deletes the old file. Flush()
  // returns once the flush is installed; its purge runs afterwards.
  ASSERT_OK(Put("c", "post-c"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files[0]).code());
  ASSERT_EQ("new-b", Get("b"));
}

// The coroutine reads at an old snapshot read the old state. The test calls
// DBImpl::MultiGetCoroutine(), GetCoroutine() and GetEntityCoroutine()
// directly. They run the coroutine builds of MultiGetCommon() and GetImpl(),
// which hold independent SuperVersion references (kExtraSvRef for
// MultiGet, GetReferencedSuperVersion() for Get), so routing frees each
// reference with CleanupSuperVersion(). The test also reads through the
// DBTestBase helpers with use_coroutine, which call CoroDB::CoGet() and
// CoMultiGet(). Those run the coroutine reads on the file system's read
// executor, and fall back to the synchronous reads when there is none. Only
// a coroutine build (USE_COROUTINES) has this path.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, MultiGetCoroutine) {
#if USE_COROUTINES
  Prepare(CurrentOptions());
  Replace();
  auto multi_get = [&](const Snapshot* snap) {
    ReadOptions ro;
    ro.snapshot = snap;
    std::array<ColumnFamilyHandle*, 4> cfs{handles_[0], handles_[0],
                                           handles_[0], handles_[1]};
    std::array<Slice, 4> keys{Slice("a"), Slice("b"), Slice("c"), Slice("x")};
    std::array<PinnableSlice, 4> values;
    std::array<Status, 4> statuses;
    folly::coro::blockingWait(dbfull()->MultiGetCoroutine(
        ro, keys.size(), cfs.data(), keys.data(), values.data(),
        /*timestamps=*/nullptr, statuses.data(), /*sorted_input=*/false));
    std::vector<std::string> result;
    result.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
      result.push_back(statuses[i].IsNotFound() ? "NOT_FOUND"
                       : statuses[i].ok()       ? values[i].ToString()
                                                : statuses[i].ToString());
    }
    return result;
  };
  auto get = [&](const Snapshot* snap, ColumnFamilyHandle* cf,
                 const std::string& key) {
    ReadOptions ro;
    ro.snapshot = snap;
    PinnableSlice value;
    const Status s = folly::coro::blockingWait(
        dbfull()->GetCoroutine(ro, cf, key, &value, /*timestamp=*/nullptr));
    return s.IsNotFound() ? std::string("NOT_FOUND")
                          : (s.ok() ? value.ToString() : s.ToString());
  };
  ASSERT_EQ(
      std::vector<std::string>({"old-a", "old-b", "NOT_FOUND", "other-x"}),
      multi_get(s1_));
  ASSERT_EQ("old-a", get(s1_, handles_[0], "a"));
  ASSERT_EQ("NOT_FOUND", get(s1_, handles_[0], "c"));
  ASSERT_EQ("new-c", get(nullptr, handles_[0], "c"));
  {
    ReadOptions ro;
    ro.snapshot = s1_;
    PinnableWideColumns columns;
    ASSERT_OK(folly::coro::blockingWait(
        dbfull()->GetEntityCoroutine(ro, handles_[0], "b", &columns)));
    ASSERT_EQ("old-b", columns.columns()[0].value());
  }
  ASSERT_EQ(
      std::vector<std::string>({"NOT_FOUND", "new-b", "new-c", "other-x"}),
      multi_get(nullptr));
  // A read at latest after the routed one still gets the current state, so
  // no view was cached.
  ASSERT_EQ("new-c", Get(0, "c"));

  // Now replace "other" too. At s2, taken between the two replacements,
  // default (listed first) has no view and "other" has one, so routing must
  // go on past default.
  const Snapshot* s2 = db_->GetSnapshot();
  const std::string file = sst_files_dir_ + "other.sst";
  ASSERT_OK(WriteSstFile(CurrentOptions(), file, {{"y", "new-y"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], file));
  ASSERT_EQ(
      std::vector<std::string>({"NOT_FOUND", "new-b", "new-c", "other-x"}),
      multi_get(s2));
  ASSERT_EQ("other-x", get(s2, handles_[1], "x"));
  ASSERT_EQ("NOT_FOUND", get(s2, handles_[1], "y"));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", s1_, /*use_coroutine=*/true));
  ASSERT_EQ(
      std::vector<std::string>({"old-a", "old-b", "NOT_FOUND", "other-x"}),
      MultiGet({0, 0, 0, 1}, {"a", "b", "c", "x"}, s1_, /*batched=*/true,
               /*async=*/false, /*use_coroutine=*/true));
  ASSERT_EQ(
      std::vector<std::string>({"NOT_FOUND", "new-b", "new-c", "NOT_FOUND"}),
      multi_get(nullptr));
  db_->ReleaseSnapshot(s2);
  db_->ReleaseSnapshot(s1_);
#else
  ROCKSDB_GTEST_SKIP("Needs a coroutine build (USE_COROUTINES)");
#endif  // USE_COROUTINES
}

// Close() with a snapshot below a cutoff returns Aborted, as for any
// unreleased snapshot, and the DB stays usable. After the release, Close()
// and reopen give the new state and the old files are gone. Destroying the
// DB object with the snapshot still open drops the replaced Versions too.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, CloseWithHistory) {
  Options options = CurrentOptions();
  Prepare(options);
  Replace();
  Status s = db_->Close();
  ASSERT_EQ(Status::Code::kAborted, s.code()) << s.ToString();
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  db_->ReleaseSnapshot(s1_);
  Close();
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ("NOT_FOUND", Get(0, "a"));
  ASSERT_EQ("new-b", Get(0, "b"));
  ASSERT_EQ("other-x", Get(1, "x"));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());

  // The DB destructor runs while a snapshot keeps a replaced Version.
  const std::vector<std::string> kept_files =
      LiveSstFiles(db_.get(), handles_[0]);
  ASSERT_EQ(1U, kept_files.size());
  const Snapshot* s2 = db_->GetSnapshot();
  const std::string file = sst_files_dir_ + "r2.sst";
  ASSERT_OK(WriteSstFile(options, file, {{"e", "newer-e"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], file));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_OK(env_->FileExists(kept_files[0]));
  Close();
  // The DB destructor (the fixture's Close()) dropped the entry before its
  // obsolete-file scan, so the kept file is gone before any reopen.
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(kept_files[0]).code());
  // The DB is gone, so the snapshot object can only be freed directly.
  delete static_cast<const SnapshotImpl*>(s2);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ("NOT_FOUND", Get(0, "b"));
  ASSERT_EQ("newer-e", Get(0, "e"));
  ASSERT_EQ(LiveSstFiles(db_.get(), handles_[0]).size() +
                LiveSstFiles(db_.get(), handles_[1]).size(),
            CountFilesOnDisk(env_, dbname_, ".sst"));
}

// An iterator at s1 keeps reading the old state after s1 is released. Its
// view holds a read reference on the old Version, so the old file is
// deleted only when the iterator is destroyed. The ReadOptions comment asks
// callers to keep the snapshot alive while the iterator lives; this test
// checks robustness, as DBRangeDelTest.ReleaseSnapshotAfterIteratorCreation
// does.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, IteratorOutlivesSnapshot) {
  Prepare(CurrentOptions());
  Replace();
  std::unique_ptr<Iterator> iter(db_->NewIterator(AtS1(), handles_[0]));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_OK(env_->FileExists(old_files_[0]));
  ASSERT_EQ(kOldScan, Scan(iter.get()));
  iter.reset();
  // The purge runs when the iterator frees its view.
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());
}

// Old values in blob files stay readable at s1, and their blob files are
// deleted after s1 is released, when the release is processed and the purge
// runs.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, BlobFiles) {
  Options options = CurrentOptions();
  options.enable_blob_files = true;
  options.min_blob_size = 0;
  Prepare(options);
  ASSERT_EQ(1U, CountFilesOnDisk(env_, dbname_, ".blob"));
  Replace();
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("old-b", Get(0, "b", s1_));
  ASSERT_EQ("new-b", Get(0, "b"));
  ASSERT_EQ(1U, CountFilesOnDisk(env_, dbname_, ".blob"));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, CountFilesOnDisk(env_, dbname_, ".blob"));
}

// A bottommost compaction of the new state while s1 lives. The new data
// keeps sequence number 0 (the replacement gave it no number), and s1 still
// reads the old state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, CompactionWithOldSnapshot) {
  Prepare(CurrentOptions());
  Replace();
  const std::set<uint64_t> before = LiveSstFileNumbers(db_.get(), handles_[0]);
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, handles_[0], nullptr, nullptr));
  // The compaction rewrote the new data: every live file is new.
  ASSERT_NO_FATAL_FAILURE(
      AssertAllNewFiles(before, LiveSstFileNumbers(db_.get(), handles_[0])));
  ASSERT_EQ(std::vector<SequenceNumber>{0},
            KeySequences(db_.get(), handles_[0], "c"));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("NOT_FOUND", Get(0, "c", s1_));
  ASSERT_EQ("new-c", Get(0, "c"));
  db_->ReleaseSnapshot(s1_);
}

// The new data has sequence number 0 while a snapshot in an older interval
// (s0) still lives: in the normal visibility rule, an entry with sequence
// number 0 is visible to every snapshot. Reads at s0 never consult the new
// Version, so the negative lookups at s0 stay NotFound (Get, MultiGet and
// Seek). This is the main safety argument of the replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, SeqZeroNewDataWithOldSnapshot) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ColumnFamilyHandle* cf = db_->DefaultColumnFamily();
  ASSERT_OK(Put("k", "v0"));
  ASSERT_OK(Flush());
  const Snapshot* s0 = db_->GetSnapshot();
  const std::string file1 = sst_files_dir_ + "r1.sst";
  ASSERT_OK(WriteSstFile(options, file1, {{"k", "v1"}, {"only1", "x"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), cf, file1));
  const Snapshot* s1 = db_->GetSnapshot();
  const std::string file2 = sst_files_dir_ + "r2.sst";
  ASSERT_OK(WriteSstFile(options, file2, {{"k", "v2"}, {"only2", "x"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), cf, file2));

  db_->ReleaseSnapshot(s1);
  const std::set<uint64_t> before = LiveSstFileNumbers(db_.get(), cf);
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, cf, nullptr, nullptr));
  // The compaction rewrote the new data: every live file is new.
  ASSERT_NO_FATAL_FAILURE(
      AssertAllNewFiles(before, LiveSstFileNumbers(db_.get(), cf)));
  ASSERT_EQ(std::vector<SequenceNumber>{0},
            KeySequences(db_.get(), cf, "only2"));

  ASSERT_EQ("v0", Get("k", s0));
  ASSERT_EQ("NOT_FOUND", Get("only1", s0));
  ASSERT_EQ("NOT_FOUND", Get("only2", s0));
  ASSERT_EQ(std::vector<std::string>({"v0", "NOT_FOUND", "NOT_FOUND"}),
            MultiGet({"k", "only1", "only2"}, s0));
  ReadOptions ro;
  ro.snapshot = s0;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro, cf));
  iter->Seek("only");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter.reset();

  db_->ReleaseSnapshot(s0);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ("v2", Get("k"));
  ASSERT_EQ("x", Get("only2"));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), cf));
}

// Automatic compaction after a replacement runs on the new state only and
// never picks a replaced file. The test runs with leveled and with universal
// compaction.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, AutoCompactionAfterReplacement) {
  class InputListener : public EventListener {
   public:
    void OnCompactionBegin(DB*, const CompactionJobInfo& info) override {
      std::lock_guard<std::mutex> lock(mutex_);
      for (const auto& input : info.input_file_infos) {
        inputs_.insert(input.file_number);
      }
    }
    std::set<uint64_t> Inputs() {
      std::lock_guard<std::mutex> lock(mutex_);
      return inputs_;
    }

   private:
    std::mutex mutex_;
    std::set<uint64_t> inputs_;
  };
  for (auto style : {kCompactionStyleLevel, kCompactionStyleUniversal}) {
    SCOPED_TRACE(style == kCompactionStyleLevel ? "leveled" : "universal");
    auto listener = std::make_shared<InputListener>();
    Options options = CurrentOptions();
    options.compaction_style = style;
    options.level0_file_num_compaction_trigger = 2;
    options.listeners = {listener};
    DestroyAndReopen(options);
    ASSERT_OK(Put("a", "old-a"));
    ASSERT_OK(Flush());
    const std::set<uint64_t> old_numbers =
        LiveSstFileNumbers(db_.get(), db_->DefaultColumnFamily());
    const Snapshot* s1 = db_->GetSnapshot();
    const std::string file = sst_files_dir_ + "r.sst";
    ASSERT_OK(WriteSstFile(options, file, {{"b", "new-b"}}));
    ASSERT_OK(ReplaceKeepHistory(dbfull(), db_->DefaultColumnFamily(), file));
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(Put("w" + std::to_string(i), "x"));
      ASSERT_OK(Flush());
    }
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    const std::set<uint64_t> inputs = listener->Inputs();
    ASSERT_FALSE(inputs.empty());
    for (uint64_t number : old_numbers) {
      ASSERT_EQ(0U, inputs.count(number));
    }
    ASSERT_EQ("old-a", Get("a", s1));
    ASSERT_EQ("NOT_FOUND", Get("w0", s1));
    ASSERT_EQ("new-b", Get("b"));
    ASSERT_EQ("x", Get("w2"));
    db_->ReleaseSnapshot(s1);
  }
}

// A flush of writes after the replacement, while s1 lives, keeps the
// older values that a newer snapshot needs. s1 still reads the old state.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest,
       FlushAfterReplacementWithOldSnapshot) {
  Prepare(CurrentOptions());
  Replace();
  ASSERT_OK(Put(0, "d", "d1"));
  const Snapshot* s_after = db_->GetSnapshot();
  ASSERT_OK(Put(0, "d", "d2"));
  ASSERT_OK(Flush(0));
  ASSERT_EQ("d1", Get(0, "d", s_after));
  ASSERT_EQ("d2", Get(0, "d"));
  ASSERT_EQ("NOT_FOUND", Get(0, "d", s1_));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  db_->ReleaseSnapshot(s_after);
  db_->ReleaseSnapshot(s1_);
}

// Checks that every SST file in the DB directory is a live file of the DB.
void AssertNoUnreferencedSst(DB* db, Env* env, const std::string& dbname) {
  std::vector<LiveFileMetaData> live;
  db->GetLiveFilesMetaData(&live);
  ASSERT_EQ(live.size(), CountFilesOnDisk(env, dbname, ".sst"));
}

// Crash and failure tests of a whole-CF replacement that keeps the replaced
// Version. The DB runs on FaultInjectionTestEnv. A crash makes the file
// system inactive at a point of the replacement, closes the DB, drops all
// unsynced file data, and reopens. The writes in PrepareCrash() are synced
// to the WAL. The sync also makes the earlier unsynced writes in the same
// WAL durable, such as x of CF "other" from Prepare().
//
// State before the replacement, in addition to Prepare():
//   default CF: m=old-m (WAL only)
//   "other" CF: y=other-y (WAL only)
class ExternalSSTFileReplaceKeepHistoryCrashTest
    : public ExternalSSTFileReplaceKeepHistoryTest {
 public:
  // The DB uses fault_injection_test_env_, which the base fixture destroys
  // before DBTestBase closes the DB, so close it first.
  ~ExternalSSTFileReplaceKeepHistoryCrashTest() override { Close(); }

 protected:
  // Options for the crash tests. Auto compactions stay off, as in Prepare().
  // WalAfterReplacement needs the merge operator for its Merge.
  Options CrashOptions() {
    Options options = CurrentOptions();
    options.env = fault_injection_test_env_.get();
    options.disable_auto_compactions = true;
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    return options;
  }

  void PrepareCrash(const Options& options) {
    ASSERT_NO_FATAL_FAILURE(Prepare(options));
    WriteOptions sync;
    sync.sync = true;
    ASSERT_OK(db_->Put(sync, handles_[0], "m", "old-m"));
    ASSERT_OK(db_->Put(sync, handles_[1], "y", "other-y"));
  }

  // Simulates a crash: the file system is off while the DB closes, so
  // Close() can neither write nor delete files. Then the unsynced data is
  // dropped and the file system is on again, as after a restart.
  void Crash() {
    fault_injection_test_env_->SetFilesystemActive(false);
    Close();
    ASSERT_OK(fault_injection_test_env_->DropUnsyncedFileData());
    fault_injection_test_env_->SetFilesystemActive(true);
  }

  // Simulates a crash, then reopens the DB.
  void CrashAndReopen(const Options& options) {
    ASSERT_NO_FATAL_FAILURE(Crash());
    ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  }

  // Checks after reopen: the default CF has the old or the new state, CF
  // "other" has all its data, no SST file outside the MANIFEST is left, and
  // writes work.
  void CheckAfterReopen(bool expect_new) {
    if (expect_new) {
      ASSERT_EQ("NOT_FOUND", Get(0, "a"));
      ASSERT_EQ("new-b", Get(0, "b"));
      ASSERT_EQ("new-c", Get(0, "c"));
      ASSERT_EQ("NOT_FOUND", Get(0, "m"));
    } else {
      ASSERT_EQ("old-a", Get(0, "a"));
      ASSERT_EQ("old-b", Get(0, "b"));
      ASSERT_EQ("NOT_FOUND", Get(0, "c"));
      ASSERT_EQ("old-m", Get(0, "m"));
    }
    ASSERT_EQ("other-x", Get(1, "x"));
    ASSERT_EQ("other-y", Get(1, "y"));
    ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_OK(Put(0, "after", "reopen"));
    ASSERT_EQ("reopen", Get(0, "after"));
  }

  // Makes the file system inactive at `point` during the replacement. With
  // `only_in_commit`, only after the replacement reached its MANIFEST write.
  void ArmCrash(const std::string& point, bool only_in_commit) {
    in_commit_ = !only_in_commit;
    crashed_ = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::IngestExternalFiles:BeforeLogAndApply",
        [&](void*) { in_commit_ = true; });
    SyncPoint::GetInstance()->SetCallBack(point, [&](void*) {
      if (in_commit_ && !crashed_) {
        crashed_ = true;
        fault_injection_test_env_->SetFilesystemActive(false);
      }
    });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void Disarm() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // The ArmCrash() callbacks set these flags: in_commit_ when the
  // replacement reaches its MANIFEST write, crashed_ when the file system
  // turns off.
  bool in_commit_ = false;
  bool crashed_ = false;
};

// A crash at each point of the replacement reopens to the old or the new
// state, never a mix. After the reopen, the old file exists only in the old
// state.
TEST_F(ExternalSSTFileReplaceKeepHistoryCrashTest, CrashPoints) {
  struct CrashPoint {
    const char* name;
    bool only_in_commit;
    bool expect_new;
  };
  const std::vector<CrashPoint> points = {
      // Before the flush of the column family.
      {"DBImpl::AddFile:MutexLock", false, false},
      // After the flush, before the MANIFEST write.
      {"DBImpl::IngestExternalFiles:BeforeLogAndApply", false, false},
      // The MANIFEST append fails, so the record is not written.
      {"VersionSet::ProcessManifestWrites:AddRecord", true, false},
      // After the MANIFEST write, before the publish and SuperVersion install.
      {"VersionSet::LogAndApply:WriteManifestDone", true, true},
  };
  for (const CrashPoint& point : points) {
    SCOPED_TRACE(point.name);
    Options options = CrashOptions();
    DestroyAndReopen(options);
    ASSERT_NO_FATAL_FAILURE(PrepareCrash(options));
    // The cutoff is the next sequence number: no write runs until the
    // replacement.
    const SequenceNumber cutoff = db_->GetLatestSequenceNumber() + 1;
    ArmCrash(point.name, point.only_in_commit);
    const Status s = ReplaceKeepHistory(dbfull(), handles_[0], replacement_);
    Disarm();
    ASSERT_TRUE(crashed_);
    if (!point.expect_new) {
      // The inactive file system fails writes with Corruption.
      ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
      ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    } else {
      // The MANIFEST record was written and synced before the file system
      // turned off. The rest of the commit runs in memory and cannot fail.
      ASSERT_OK(s);
      ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
    }
    db_->ReleaseSnapshot(s1_);
    ASSERT_NO_FATAL_FAILURE(CrashAndReopen(options));
    // Right after the reopen, before any write: the cutoff survives as the
    // last sequence number in the MANIFEST only in the new state.
    ASSERT_EQ(point.expect_new ? cutoff : cutoff - 1,
              db_->GetLatestSequenceNumber());
    ASSERT_NO_FATAL_FAILURE(CheckAfterReopen(point.expect_new));
    if (point.expect_new) {
      // The replacement file keeps sequence number 0.
      std::vector<LiveFileMetaData> live;
      db_->GetLiveFilesMetaData(&live);
      size_t default_files = 0;
      for (const auto& file : live) {
        if (file.column_family_name == kDefaultColumnFamilyName) {
          ++default_files;
          ASSERT_EQ(0U, file.smallest_seqno);
          ASSERT_EQ(0U, file.largest_seqno);
        }
      }
      ASSERT_EQ(1U, default_files);
    }
    ASSERT_EQ(point.expect_new, env_->FileExists(old_files_[0]).IsNotFound());
  }
}

// After a replacement, writes that are only in the WAL survive a crash, and
// no write of the column family from before the replacement replays on top
// of the new files. Unflushed writes of another column family from before
// the replacement also survive, because only the replaced column family's
// log number moved. A snapshot that was open at the crash leaves no history
// after reopen, and the old files are deleted at open.
TEST_F(ExternalSSTFileReplaceKeepHistoryCrashTest, WalAfterReplacement) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(PrepareCrash(options));
  db_->ReleaseSnapshot(s1_);
  // m is after s1, so take a snapshot that sees it.
  const Snapshot* s_pre = db_->GetSnapshot();
  ASSERT_NO_FATAL_FAILURE(Replace());
  WriteOptions sync;
  sync.sync = true;
  ASSERT_OK(db_->Put(sync, handles_[0], "p", "post-p"));
  ASSERT_OK(db_->Merge(sync, handles_[0], "b", "m1"));
  ASSERT_OK(db_->Put(sync, handles_[1], "z", "other-z"));
  ASSERT_EQ("old-m", Get(0, "m", s_pre));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  // Crash with s_pre still open. The DB object is gone after the crash, so
  // the snapshot object is freed directly.
  ASSERT_NO_FATAL_FAILURE(CrashAndReopen(options));
  delete static_cast<const SnapshotImpl*>(s_pre);

  ASSERT_EQ("post-p", Get(0, "p"));
  ASSERT_EQ("new-b,m1", Get(0, "b"));
  ASSERT_EQ("new-c", Get(0, "c"));
  ASSERT_EQ("NOT_FOUND", Get(0, "a"));
  ASSERT_EQ("NOT_FOUND", Get(0, "m"));
  ASSERT_EQ("other-x", Get(1, "x"));
  ASSERT_EQ("other-y", Get(1, "y"));
  ASSERT_EQ("other-z", Get(1, "z"));
  ASSERT_EQ(Status::Code::kNotFound, env_->FileExists(old_files_[0]).code());
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
}

// A failed MANIFEST append (no crash): the replacement fails, the
// replaced-Version entry is removed, and both s1 and latest read the old
// state. Then a replacement succeeds. FaultInjectionTestEnv fails the append
// with Corruption, not IOError, so no background error is set.
TEST_F(ExternalSSTFileReplaceKeepHistoryCrashTest, ManifestWriteFails) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(PrepareCrash(options));
  ArmCrash("VersionSet::ProcessManifestWrites:AddRecord", true);
  // The file system comes back before the failed replacement rolls back, so
  // the rollback can delete the copied replacement file.
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AddFile:MutexUnlock",
      [&](void*) { fault_injection_test_env_->SetFilesystemActive(true); });
  Status s = ReplaceKeepHistory(dbfull(), handles_[0], replacement_);
  Disarm();
  ASSERT_TRUE(crashed_);
  ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  fault_injection_test_env_->SetFilesystemActive(true);
  // The rollback deleted the copied replacement file.
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("old-a", Get(0, "a"));
  ASSERT_EQ("old-m", Get(0, "m"));
  ASSERT_EQ("NOT_FOUND", Get(0, "c"));

  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], replacement_));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("NOT_FOUND", Get(0, "a"));
  ASSERT_EQ("new-c", Get(0, "c"));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
}

// The MANIFEST record is written and synced, but the write reports a
// non-retryable IOError (injected after the sync). The call returns the
// error, leaves no replaced-Version entry, and the in-process state stays
// old. The failed commit then rolls back and deletes the copied file, which
// the durable MANIFEST record names. The error is fatal, so only a reopen
// clears it, and that reopen fails with Corruption because the copied file
// is missing. A plain ingestion (no replacement) does the same: this is a bug
// in existing ingestion code, checked here for both.
TEST_F(ExternalSSTFileReplaceKeepHistoryCrashTest, ManifestSyncedButFails) {
  for (bool replace : {true, false}) {
    SCOPED_TRACE(replace ? "keep-history replacement" : "base ingestion");
    Options options = CrashOptions();
    DestroyAndReopen(options);
    ASSERT_NO_FATAL_FAILURE(PrepareCrash(options));
    std::vector<std::string> files_before;
    ASSERT_OK(env_->GetChildren(dbname_, &files_before));
    bool in_commit = false;
    bool injected = false;
    bool sync_ok = false;
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::IngestExternalFiles:BeforeLogAndApply",
        [&](void*) { in_commit = true; });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
          if (in_commit && !injected) {
            injected = true;
            sync_ok = static_cast<IOStatus*>(arg)->ok();
            *static_cast<IOStatus*>(arg) = IOStatus::IOError("injected");
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    Status s;
    if (replace) {
      s = ReplaceKeepHistory(dbfull(), handles_[0], replacement_);
    } else {
      s = db_->IngestExternalFile(handles_[0], {replacement_},
                                  IngestExternalFileOptions());
    }
    Disarm();
    ASSERT_TRUE(injected);
    // The MANIFEST record was synced before the error was injected.
    ASSERT_TRUE(sync_ok);
    ASSERT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_EQ("old-a", Get(0, "a"));
    ASSERT_EQ("NOT_FOUND", Get(0, "c"));
    db_->ReleaseSnapshot(s1_);
    ASSERT_NO_FATAL_FAILURE(Crash());
    s = TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"},
                                    options);
    // When the rollback stops deleting a file that a durable MANIFEST record
    // may name, this reopen succeeds; change the check then.
    ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
    // The missing file is the copied file: a table file in the DB directory
    // that was not there before the call and is not there now. The search
    // starts after the DB path, so a directory name with ".sst" cannot match.
    const std::string msg = s.ToString();
    const std::string db_prefix = dbname_ + "/";
    const size_t prefix_pos = msg.find(db_prefix);
    ASSERT_NE(std::string::npos, prefix_pos) << msg;
    const size_t name_begin = prefix_pos + db_prefix.size();
    const size_t sst_end = msg.find(".sst", name_begin);
    ASSERT_NE(std::string::npos, sst_end) << msg;
    const std::string missing =
        msg.substr(name_begin, sst_end + 4 - name_begin);
    uint64_t missing_number = 0;
    FileType missing_type = kWalFile;
    ASSERT_TRUE(ParseFileName(missing, &missing_number, &missing_type)) << msg;
    ASSERT_EQ(kTableFile, missing_type) << msg;
    ASSERT_EQ(files_before.end(),
              std::find(files_before.begin(), files_before.end(), missing))
        << msg;
    ASSERT_EQ(Status::Code::kNotFound,
              env_->FileExists(dbname_ + "/" + missing).code())
        << msg;
  }
}

// The flush before the replacement fails when it switches the memtable: the
// file system is off, so creating the new WAL returns Corruption from
// FaultInjectionTestEnv, and no SST is written. The replacement fails with no
// replaced-Version entry and releases the write thread. The error stops
// writes until reopen, as in base. The data is intact before and after reopen.
TEST_F(ExternalSSTFileReplaceKeepHistoryCrashTest, MemtableSwitchFails) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(PrepareCrash(options));
  ArmCrash("DBImpl::AddFile:MutexLock", false);
  Status s = ReplaceKeepHistory(dbfull(), handles_[0], replacement_);
  Disarm();
  ASSERT_TRUE(crashed_);
  ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  fault_injection_test_env_->SetFilesystemActive(true);
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  // The write returns (the write thread was released) with the stored error.
  ASSERT_EQ(Status::Code::kCorruption, Put(0, "w", "after").code());
  ASSERT_EQ("old-m", Get(0, "m"));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("old-a", Get(0, "a"));
  ASSERT_EQ("NOT_FOUND", Get(0, "c"));
  db_->ReleaseSnapshot(s1_);
  Close();
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_NO_FATAL_FAILURE(CheckAfterReopen(/*expect_new=*/false));
}

// A replacement file that cannot be copied in (missing or not an SST file)
// fails. Nothing changes.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, BadReplacementFile) {
  ASSERT_NO_FATAL_FAILURE(Prepare(CurrentOptions()));
  const std::string garbage = sst_files_dir_ + "garbage.sst";
  ASSERT_OK(WriteStringToFile(env_, "not an sst file", garbage));
  for (const std::string& file : {sst_files_dir_ + "missing.sst", garbage}) {
    SCOPED_TRACE(file);
    ASSERT_NOK(ReplaceKeepHistory(dbfull(), handles_[0], file));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_EQ("old-a", Get(0, "a"));
    ASSERT_EQ("old-a", Get(0, "a", s1_));
  }
  ASSERT_OK(Put(0, "w", "after"));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
}

// A replacement that runs while a compaction of the column family is in
// progress fails in Run(), as the base replacement does. No replaced-Version
// entry is left and nothing changes.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, CompactionInProgress) {
  ASSERT_NO_FATAL_FAILURE(Prepare(CurrentOptions()));
  ASSERT_OK(Put(0, "a", "old-a2"));
  ASSERT_OK(Flush(0));
  Status replace_status;
  bool ran = false;
  // The replacement runs on the compaction thread after the compaction was
  // picked and before it runs, with the DB mutex released.
  auto replace_once = [&](void*) {
    if (!ran) {
      ran = true;
      replace_status = ReplaceKeepHistory(dbfull(), handles_[0], replacement_);
    }
  };
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:NonTrivial:BeforeRun", replace_once);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:NonTrivial:BeforeRunBottomPri",
      replace_once);

  SyncPoint::GetInstance()->EnableProcessing();
  // kForce makes a non-trivial compaction at the last level.
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, handles_[0], nullptr, nullptr));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(ran);
  ASSERT_EQ(Status::Code::kInvalidArgument, replace_status.code())
      << replace_status.ToString();
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ("old-a2", Get(0, "a"));
  ASSERT_EQ("old-a", Get(0, "a", s1_));
  ASSERT_EQ("NOT_FOUND", Get(0, "c"));
  // The copied replacement file was deleted by the rollback. The compaction
  // deletes its input files after it signals the waiter, so wait for the
  // background work before counting.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(dbfull()->TEST_WaitForPurge());
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
  db_->ReleaseSnapshot(s1_);
}

// Writes after the replacement land above the cutoff: visible at latest,
// invisible at s1. A Merge uses the new value as its base, a Delete removes
// a new-only key, and a DeleteRange covers new keys. Flush and compaction do
// not change the results.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, WritesAfterReplacement) {
  Options options = CurrentOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  ASSERT_NO_FATAL_FAILURE(Prepare(options));
  ASSERT_OK(WriteSstFile(
      options, replacement_,
      {{"b", "new-b"}, {"c", "new-c"}, {"d", "new-d"}, {"e", "new-e"}}));
  ASSERT_NO_FATAL_FAILURE(Replace());
  // The replacement publishes its cutoff; no write runs in between.
  const SequenceNumber cutoff = db_->GetLatestSequenceNumber();
  ASSERT_GT(cutoff, s1_->GetSequenceNumber());
  ASSERT_OK(Merge(0, "b", "m"));
  ASSERT_OK(Delete(0, "c"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), handles_[0], "d", "f"));
  ASSERT_OK(Put(0, "g", "post-g"));
  ASSERT_GT(db_->GetLatestSequenceNumber(), cutoff);

  auto check = [&]() {
    ASSERT_EQ("new-b,m", Get(0, "b"));
    ASSERT_EQ("NOT_FOUND", Get(0, "c"));
    ASSERT_EQ("NOT_FOUND", Get(0, "d"));
    ASSERT_EQ("NOT_FOUND", Get(0, "e"));
    ASSERT_EQ("post-g", Get(0, "g"));
    std::unique_ptr<Iterator> latest(
        db_->NewIterator(ReadOptions(), handles_[0]));
    ASSERT_EQ("b=new-b,m;g=post-g;", Scan(latest.get()));
    ASSERT_EQ("old-a", Get(0, "a", s1_));
    ASSERT_EQ("old-b", Get(0, "b", s1_));
    ASSERT_EQ("NOT_FOUND", Get(0, "d", s1_));
    ASSERT_EQ("NOT_FOUND", Get(0, "g", s1_));
    std::unique_ptr<Iterator> old(db_->NewIterator(AtS1(), handles_[0]));
    ASSERT_EQ(kOldScan, Scan(old.get()));
  };
  check();
  ASSERT_OK(Flush(0));
  check();
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, handles_[0], nullptr, nullptr));
  check();
  db_->ReleaseSnapshot(s1_);
}

// The replacement commits in one MANIFEST write (one LogAndApply() batch) and
// adds no range tombstone: after it, the column family has only the
// replacement file, with no deletions.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, OneManifestWriteNoTombstone) {
  ASSERT_NO_FATAL_FAILURE(Prepare(CurrentOptions()));
  int manifest_writes = 0;
  bool in_commit = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { in_commit = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (in_commit) {
          ++manifest_writes;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(Replace());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(1, manifest_writes);

  std::vector<LiveFileMetaData> live;
  db_->GetLiveFilesMetaData(&live);
  size_t default_files = 0;
  for (const auto& file : live) {
    if (file.column_family_name == kDefaultColumnFamilyName) {
      ++default_files;
      ASSERT_EQ(0U, file.num_deletions);
    }
  }
  ASSERT_EQ(1U, default_files);
  TablePropertiesCollection props;
  ASSERT_OK(db_->GetPropertiesOfAllTables(handles_[0], &props));
  ASSERT_EQ(1U, props.size());
  ASSERT_EQ(0U, props.begin()->second->num_range_deletions);
  db_->ReleaseSnapshot(s1_);
}

// A deadlock smoke test: a writer thread writes to both column families while
// five replacements run. Every finished write to the other column family
// survives, and the last replacement and a later write are visible at
// latest. The test does not control whether a write runs at the same time as
// a replacement.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, ConcurrentWriters) {
  ASSERT_NO_FATAL_FAILURE(Prepare(CurrentOptions()));
  db_->ReleaseSnapshot(s1_);
  std::atomic<bool> done{false};
  std::atomic<int> other_writes{0};
  std::thread writer([&]() {
    int n = 0;
    while (!done.load()) {
      EXPECT_OK(
          db_->Put(WriteOptions(), handles_[0], "w" + std::to_string(n), "x"));
      EXPECT_OK(
          db_->Put(WriteOptions(), handles_[1], "o" + std::to_string(n), "x"));
      other_writes.store(++n);
    }
  });
  // A failed ASSERT returns from the test early. Stop and join the writer then,
  // so that its std::thread is not destroyed while still joinable.
  Defer stop_writer([&]() {
    if (writer.joinable()) {
      done.store(true);
      writer.join();
    }
  });
  for (int i = 0; i < 5; ++i) {
    const std::string file = sst_files_dir_ + "r" + std::to_string(i) + ".sst";
    ASSERT_OK(
        WriteSstFile(CurrentOptions(), file, {{"k", "v" + std::to_string(i)}}));
    ManagedSnapshot snap(db_.get());
    ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[0], file));
    ASSERT_EQ("v" + std::to_string(i), Get(0, "k"));
  }
  done.store(true);
  writer.join();
  for (int n = 0; n < other_writes.load(); ++n) {
    ASSERT_EQ("x", Get(1, "o" + std::to_string(n)));
  }
  ASSERT_OK(Put(0, "after", "x"));
  ASSERT_EQ("x", Get(0, "after"));
  ASSERT_EQ("v4", Get(0, "k"));
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
}

// A smoke test with unordered_write and with two_write_queues: the
// replacement routes snapshot reads as with the default options. No write is
// pending when the replacement starts, so the wait for pending writes in the
// base ingestion path has nothing to wait for.
TEST_F(ExternalSSTFileReplaceKeepHistoryTest, WriteQueueOptions) {
  for (int mode = 0; mode < 2; ++mode) {
    SCOPED_TRACE(mode == 0 ? "unordered_write" : "two_write_queues");
    Options options = CurrentOptions();
    if (mode == 0) {
      options.unordered_write = true;
    } else {
      options.two_write_queues = true;
    }
    DestroyAndReopen(options);
    ASSERT_NO_FATAL_FAILURE(Prepare(options));
    ASSERT_OK(Put(0, "m", "old-m"));
    const Snapshot* s_pre = db_->GetSnapshot();
    ASSERT_NO_FATAL_FAILURE(Replace());
    ASSERT_OK(Put(0, "p", "post-p"));
    ASSERT_EQ("old-a", Get(0, "a", s1_));
    ASSERT_EQ("old-m", Get(0, "m", s_pre));
    ASSERT_EQ("NOT_FOUND", Get(0, "c", s_pre));
    ASSERT_EQ("NOT_FOUND", Get(0, "p", s_pre));
    ASSERT_EQ("NOT_FOUND", Get(0, "m"));
    ASSERT_EQ("new-c", Get(0, "c"));
    ASSERT_EQ("post-p", Get(0, "p"));
    ASSERT_EQ("other-x", Get(1, "x"));
    db_->ReleaseSnapshot(s_pre);
    db_->ReleaseSnapshot(s1_);
    ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  }
}

// Fixture for whole-CF replacements of several column families in one
// IngestExternalFiles() call (a group). Every arg uses the public path:
// atomic_replace_range = {nullptr, nullptr} and snapshot_consistency = true.
// PrepareGroup() builds two column families in this state:
//   default before: a=old-a, b=old-b, m=old-m (m unflushed)
//   other before:   x=other-x, y=other-y (both unflushed)
//   default after:  b=new-b, c=new-c
//   other after:    z=new-z
class ExternalSSTFileReplaceGroupTest
    : public ExternalSSTFileReplaceKeepHistoryCrashTest {
 protected:
  void PrepareGroup(const Options& options) {
    PrepareCrash(options);
    db_->ReleaseSnapshot(s1_);
    s1_ = db_->GetSnapshot();
    other_replacement_ = sst_files_dir_ + "other_replacement.sst";
    DeleteIfExists(other_replacement_);
    ASSERT_OK(WriteSstFile(options, other_replacement_, {{"z", "new-z"}}));
  }

  std::vector<IngestExternalFileArg> GroupArgs() {
    std::vector<IngestExternalFileArg> args(2);
    args[0].column_family = handles_[0];
    args[0].external_files = {replacement_};
    args[1].column_family = handles_[1];
    args[1].external_files = {other_replacement_};
    for (auto& arg : args) {
      arg.atomic_replace_range = {{nullptr, nullptr}};
      EXPECT_TRUE(arg.options.snapshot_consistency);
    }
    return args;
  }

  // Reads both column families at `snap` and returns "old", "new" or a
  // description of a mixed state.
  std::string GroupState(const Snapshot* snap) {
    const std::string old_state =
        "old-a,old-b,NOT_FOUND,old-m|other-x,other-y,NOT_FOUND";
    const std::string new_state =
        "NOT_FOUND,new-b,new-c,NOT_FOUND|NOT_FOUND,NOT_FOUND,new-z";
    std::string seen = Get(0, "a", snap) + "," + Get(0, "b", snap) + "," +
                       Get(0, "c", snap) + "," + Get(0, "m", snap) + "|" +
                       Get(1, "x", snap) + "," + Get(1, "y", snap) + "," +
                       Get(1, "z", snap);
    if (seen == old_state) {
      return "old";
    }
    if (seen == new_state) {
      return "new";
    }
    return seen;
  }

  // FaultInjectionTestEnv refuses to create a file that already exists.
  void DeleteIfExists(const std::string& path) {
    Status s = env_->FileExists(path);
    if (s.ok()) {
      ASSERT_OK(env_->DeleteFile(path));
    } else {
      ASSERT_EQ(Status::Code::kNotFound, s.code()) << s.ToString();
    }
  }

  SequenceNumber Cutoff(int cf) {
    InstrumentedMutexLock l(dbfull()->mutex());
    return static_cast_with_check<ColumnFamilyHandleImpl>(handles_[cf])
        ->cfd()
        ->MaxReplacedCutoff();
  }

  std::string other_replacement_;
};

// One group: a snapshot before the call, a snapshot taken while the group's
// MANIFEST write releases the DB mutex, and a snapshot after the call. The
// first two read the old state of both column families, the last one the new
// state of both. Both column families get the same cutoff. MultiGet and
// NewIterators across the two column families read one state.
TEST_F(ExternalSSTFileReplaceGroupTest, Snapshots) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  const Snapshot* in_window = nullptr;
  // A read in the window, at the snapshot taken there, with newer-version
  // metadata: because the group is not published yet, the read reports no
  // newer version, as for any write that is not published.
  Status window_status;
  std::string window_value;
  bool window_newer = true;
  bool armed = false;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::IngestExternalFiles:BeforeLogAndApply",
      [&](void*) { armed = true; });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (armed) {
          armed = false;
          in_window = db_->GetSnapshot();
          ReadOptions ro;
          ro.snapshot = in_window;
          OutputMetadata md;
          md.WantNewerVersionPresent();
          window_status =
              db_->GetWithMetadata(ro, handles_[0], "b", &window_value, &md);
          window_newer = md.newer_version_present.value();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(db_->IngestExternalFiles(GroupArgs()));
  Disarm();
  ASSERT_NE(nullptr, in_window);
  ASSERT_OK(window_status);
  ASSERT_EQ("old-b", window_value);
  ASSERT_FALSE(window_newer);
  const Snapshot* after = db_->GetSnapshot();

  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ(s1_->GetSequenceNumber() + 1, Cutoff(0));
  ASSERT_EQ(Cutoff(0), Cutoff(1));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("old", GroupState(in_window));
  ASSERT_EQ("new", GroupState(after));
  ASSERT_EQ("new", GroupState(nullptr));

  std::vector<ColumnFamilyHandle*> cfs = {handles_[1], handles_[0], handles_[1],
                                          handles_[0]};
  std::vector<Slice> keys = {"x", "b", "z", "c"};
  for (const Snapshot* snap : {s1_, after}) {
    SCOPED_TRACE(snap == s1_ ? "s1" : "after");
    ReadOptions ro;
    ro.snapshot = snap;
    std::vector<std::string> values;
    std::vector<Status> statuses = db_->MultiGet(ro, cfs, keys, &values);
    std::string seen;
    for (size_t i = 0; i < keys.size(); ++i) {
      seen += (statuses[i].IsNotFound() ? "NOT_FOUND" : values[i]) + ";";
    }
    ASSERT_EQ(snap == s1_ ? "other-x;old-b;NOT_FOUND;NOT_FOUND;"
                          : "NOT_FOUND;new-b;new-z;new-c;",
              seen);
    std::vector<Iterator*> iters;
    ASSERT_OK(db_->NewIterators(ro, {handles_[1], handles_[0]}, &iters));
    ASSERT_EQ(snap == s1_ ? "x=other-x;y=other-y;" : "z=new-z;",
              Scan(iters[0]));
    ASSERT_EQ(snap == s1_ ? kOldScan + "m=old-m;" : kNewScan, Scan(iters[1]));
    for (Iterator* iter : iters) {
      delete iter;
    }
  }
  db_->ReleaseSnapshot(after);
  db_->ReleaseSnapshot(in_window);
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
}

// The first column family of the group gets two replacement files that
// overlap each other, so they get sequence numbers after the shared cutoff,
// and the second column family gets one file. The call publishes the largest
// of these sequence numbers: the keys read their new values at latest and at a
// snapshot taken after the call, and again after reopen, and later writes to
// both column families win over the replacement files.
TEST_F(ExternalSSTFileReplaceGroupTest, OverlappingFilesInFirstMember) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  const std::string overlap = sst_files_dir_ + "overlap.sst";
  DeleteIfExists(overlap);
  ASSERT_OK(WriteSstFile(options, overlap, {{"b", "newer-b"}, {"d", "new-d"}}));
  std::vector<IngestExternalFileArg> args = GroupArgs();
  args[0].external_files.push_back(overlap);
  ASSERT_OK(db_->IngestExternalFiles(args));
  const SequenceNumber cutoff = Cutoff(0);
  ASSERT_EQ(cutoff, Cutoff(1));
  ASSERT_LT(cutoff, db_->GetLatestSequenceNumber());
  const Snapshot* after = db_->GetSnapshot();
  auto check_new = [&](const Snapshot* snap) {
    ASSERT_EQ("NOT_FOUND", Get(0, "a", snap));
    ASSERT_EQ("newer-b", Get(0, "b", snap));
    ASSERT_EQ("new-c", Get(0, "c", snap));
    ASSERT_EQ("new-d", Get(0, "d", snap));
    ASSERT_EQ("NOT_FOUND", Get(0, "m", snap));
    ASSERT_EQ("NOT_FOUND", Get(1, "x", snap));
    ASSERT_EQ("new-z", Get(1, "z", snap));
  };
  ASSERT_NO_FATAL_FAILURE(check_new(nullptr));
  ASSERT_NO_FATAL_FAILURE(check_new(after));
  ASSERT_EQ("old", GroupState(s1_));
  db_->ReleaseSnapshot(after);
  db_->ReleaseSnapshot(s1_);
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_NO_FATAL_FAILURE(check_new(nullptr));
  ASSERT_OK(Put(0, "b", "w-b"));
  ASSERT_OK(Put(1, "z", "w-z"));
  ASSERT_EQ("w-b", Get(0, "b"));
  ASSERT_EQ("w-z", Get(1, "z"));
  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "other"}, options);
  ASSERT_EQ("w-b", Get(0, "b"));
  ASSERT_EQ("w-z", Get(1, "z"));
  ASSERT_EQ("new-d", Get(0, "d"));
}

// A pessimistic transaction whose snapshot predates the group gets Busy for
// keys of both column families.
TEST_F(ExternalSSTFileReplaceGroupTest, Transaction) {
  Options options = CurrentOptions();
  options.create_if_missing = true;
  DestroyAndReopen(options);
  PrepareGroup(options);
  db_->ReleaseSnapshot(s1_);
  s1_ = nullptr;
  // The column family handles are set again after the reopen below.
  std::vector<IngestExternalFileArg> args = GroupArgs();
  Close();
  TransactionDB* txn_db = nullptr;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      {kDefaultColumnFamilyName, options}, {"other", options}};
  std::vector<ColumnFamilyHandle*> txn_handles;
  ASSERT_OK(TransactionDB::Open(options, TransactionDBOptions(), dbname_,
                                cf_descs, &txn_handles, &txn_db));
  std::unique_ptr<TransactionDB> owner(txn_db);
  // Destroys the handles before `owner` deletes the DB, also when an ASSERT
  // returns early.
  Defer destroy_handles([&] {
    for (auto* h : txn_handles) {
      EXPECT_OK(txn_db->DestroyColumnFamilyHandle(h));
    }
  });
  TransactionOptions txn_options;
  txn_options.set_snapshot = true;
  std::unique_ptr<Transaction> old_txn(
      txn_db->BeginTransaction(WriteOptions(), txn_options));
  args[0].column_family = txn_handles[0];
  args[1].column_family = txn_handles[1];
  ASSERT_OK(txn_db->IngestExternalFiles(args));
  ReadOptions ro;
  ro.snapshot = old_txn->GetSnapshot();
  std::string value;
  Status s = old_txn->GetForUpdate(ro, txn_handles[0], "b", &value);
  ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
  s = old_txn->GetForUpdate(ro, txn_handles[1], "x", &value);
  ASSERT_EQ(Status::Code::kBusy, s.code()) << s.ToString();
  old_txn.reset();
  std::unique_ptr<Transaction> new_txn(
      txn_db->BeginTransaction(WriteOptions(), txn_options));
  ro.snapshot = new_txn->GetSnapshot();
  ASSERT_OK(new_txn->GetForUpdate(ro, txn_handles[1], "z", &value));
  ASSERT_EQ("new-z", value);
  ASSERT_OK(new_txn->Put(txn_handles[1], "z", "txn-z"));
  ASSERT_OK(new_txn->Commit());
  new_txn.reset();
}

// A failed MANIFEST append of the group (no crash) removes the
// replaced-Version entries of both column families, and both keep the old
// state. FaultInjectionTestEnv fails the append with Corruption, not IOError,
// so no background error is set. A retry then succeeds for both.
TEST_F(ExternalSSTFileReplaceGroupTest, ManifestWriteFails) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  ArmCrash("VersionSet::ProcessManifestWrites:AddRecord", true);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::AddFile:MutexUnlock",
      [&](void*) { fault_injection_test_env_->SetFilesystemActive(true); });
  Status s = db_->IngestExternalFiles(GroupArgs());
  Disarm();
  ASSERT_TRUE(crashed_);
  ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  fault_injection_test_env_->SetFilesystemActive(true);
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("old", GroupState(nullptr));
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(db_->IngestExternalFiles(GroupArgs()));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("new", GroupState(nullptr));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
}

// A crash at each point of the group reopens to the old state of both column
// families or the new state of both, never a mix. The points are before the
// flush, before the MANIFEST write, before the first record of the group is
// written, between the two records of the group (the first one is not synced
// yet, so the crash drops it), and after the records are synced. So the
// MANIFEST holds none of the group or all of it; recovery of a MANIFEST that
// ends inside an atomic group is covered by VersionSetAtomicGroupTest
// (db/version_set_test.cc).
TEST_F(ExternalSSTFileReplaceGroupTest, CrashPoints) {
  struct CrashPoint {
    const char* name;
    bool only_in_commit;
    bool expect_new;
  };
  const std::vector<CrashPoint> points = {
      {"DBImpl::AddFile:MutexLock", false, false},
      {"DBImpl::IngestExternalFiles:BeforeLogAndApply", false, false},
      {"VersionSet::ProcessManifestWrites:AddRecord", true, false},
      {"VersionSet::ProcessManifestWrites:BeforeWriteLastVersionEdit:0", true,
       false},
      {"VersionSet::LogAndApply:WriteManifestDone", true, true},
  };
  for (const CrashPoint& point : points) {
    SCOPED_TRACE(point.name);
    Options options = CrashOptions();
    DestroyAndReopen(options);
    PrepareGroup(options);
    const SequenceNumber cutoff = db_->GetLatestSequenceNumber() + 1;
    ArmCrash(point.name, point.only_in_commit);
    const Status s = db_->IngestExternalFiles(GroupArgs());
    Disarm();
    ASSERT_TRUE(crashed_);
    if (!point.expect_new) {
      // The inactive file system fails writes with Corruption.
      ASSERT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
      ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
      ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
    } else {
      // The MANIFEST records were written and synced before the file system
      // turned off. The rest of the commit runs in memory and cannot fail.
      ASSERT_OK(s);
      ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
      ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));
    }
    db_->ReleaseSnapshot(s1_);
    s1_ = nullptr;
    CrashAndReopen(options);
    ASSERT_EQ(point.expect_new ? "new" : "old", GroupState(nullptr));
    if (point.expect_new) {
      ASSERT_GE(db_->GetLatestSequenceNumber(), cutoff);
    }
    ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  }
}

// After the group, dropping one member column family does not change the
// other: snapshot reads of both keep working, and the release drops both
// entries.
TEST_F(ExternalSSTFileReplaceGroupTest, DropOneMember) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  ASSERT_OK(db_->IngestExternalFiles(GroupArgs()));
  ASSERT_OK(db_->DropColumnFamily(handles_[1]));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("new", GroupState(nullptr));
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ("new", GroupState(nullptr));
}

// With atomic_flush, the flush before the group covers the unflushed writes
// of both column families, and the old snapshot still reads them.
TEST_F(ExternalSSTFileReplaceGroupTest, AtomicFlush) {
  Options options = CrashOptions();
  options.atomic_flush = true;
  DestroyAndReopen(options);
  PrepareGroup(options);
  ASSERT_OK(db_->IngestExternalFiles(GroupArgs()));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("new", GroupState(nullptr));
  db_->ReleaseSnapshot(s1_);
}

// Requests that a group does not support, and invalid requests that an
// earlier check rejects with its own status.
TEST_F(ExternalSSTFileReplaceGroupTest, Rejections) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  const std::string plain = sst_files_dir_ + "plain.sst";
  DeleteIfExists(plain);
  ASSERT_OK(WriteSstFile(options, plain, {{"p", "plain-p"}}));
  auto expect = [&](Status::Code code,
                    const std::vector<IngestExternalFileArg>& args,
                    const char* what, const char* message) {
    SCOPED_TRACE(what);
    Status s = db_->IngestExternalFiles(args);
    ASSERT_EQ(code, s.code()) << s.ToString();
    if (message != nullptr) {
      ASSERT_NE(std::string::npos, s.ToString().find(message)) << s.ToString();
    }
    ASSERT_EQ("old", GroupState(nullptr));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  };
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].atomic_replace_range.reset();
    args[1].external_files = {plain};
    expect(Status::Code::kNotSupported, args, "with a plain ingestion",
           "cannot be combined");
  }
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].options.snapshot_consistency = false;
    expect(Status::Code::kNotSupported, args,
           "with a replacement without snapshot_consistency",
           "cannot be combined");
  }
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].column_family = handles_[0];
    expect(Status::Code::kInvalidArgument, args, "duplicate column family",
           nullptr);
  }
  // An invalid mixed request gets the InvalidArgument of the request-level
  // check that runs first.
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].atomic_replace_range.reset();
    args[1].external_files.clear();
    expect(Status::Code::kInvalidArgument, args,
           "mixed request with an empty file list", nullptr);
  }
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].atomic_replace_range.reset();
    args[1].column_family = handles_[0];
    expect(Status::Code::kInvalidArgument, args,
           "mixed request with a duplicate column family", nullptr);
  }
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args[1].options.allow_db_generated_files = true;
    expect(Status::Code::kNotSupported, args, "allow_db_generated_files",
           nullptr);
  }
  {
    std::vector<IngestExternalFileArg> args = GroupArgs();
    args.pop_back();
    args[0].atomic_replace_range = {{"a", "z"}};
    expect(Status::Code::kNotSupported, args,
           "bounded range with snapshot_consistency", nullptr);
  }
  // Without snapshot_consistency, the group runs as an ordinary replacement
  // and keeps no history: the old snapshot reads the new files.
  std::vector<IngestExternalFileArg> args = GroupArgs();
  for (auto& arg : args) {
    arg.options.snapshot_consistency = false;
  }
  ASSERT_OK(db_->IngestExternalFiles(args));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ("new", GroupState(nullptr));
  ASSERT_EQ("new-c", Get(0, "c", s1_));
  db_->ReleaseSnapshot(s1_);
}

// The two-phase API: a prepared group commits with history. A handle of a
// group cannot commit together with a handle of a plain ingestion; the
// rejected handles roll back when they are destroyed. Abort() of a prepared
// group handle leaves the old state. A snapshot taken between the prepare
// and the commit, after a write made there, reads the old state including
// that write, because the cutoff is chosen at commit time. Two group handles,
// one per column family, commit together as one group.
TEST_F(ExternalSSTFileReplaceGroupTest, TwoPhase) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  const std::string plain = sst_files_dir_ + "plain.sst";
  DeleteIfExists(plain);
  ASSERT_OK(WriteSstFile(options, plain, {{"p", "plain-p"}}));

  std::vector<IngestExternalFileArg> group = GroupArgs();
  // A rejected commit destroys its handles, which delete their staged files,
  // so the DB directory holds only live SST files afterwards.
  std::unique_ptr<FileIngestionHandle> keep_handle;
  ASSERT_OK(db_->PrepareFileIngestion({group[0]}, &keep_handle));
  IngestExternalFileArg plain_arg;
  plain_arg.column_family = handles_[1];
  plain_arg.external_files = {plain};
  std::unique_ptr<FileIngestionHandle> plain_handle;
  ASSERT_OK(db_->PrepareFileIngestion({plain_arg}, &plain_handle));
  std::vector<std::unique_ptr<FileIngestionHandle>> handles;
  handles.push_back(std::move(keep_handle));
  handles.push_back(std::move(plain_handle));
  Status s = db_->CommitFileIngestionHandles(std::move(handles));
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  ASSERT_EQ("old", GroupState(nullptr));
  ASSERT_EQ("NOT_FOUND", Get(1, "p"));
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));
  // The same with the plain handle first.
  ASSERT_OK(db_->PrepareFileIngestion({group[0]}, &keep_handle));
  ASSERT_OK(db_->PrepareFileIngestion({plain_arg}, &plain_handle));
  handles.clear();
  handles.push_back(std::move(plain_handle));
  handles.push_back(std::move(keep_handle));
  s = db_->CommitFileIngestionHandles(std::move(handles));
  ASSERT_EQ(Status::Code::kNotSupported, s.code()) << s.ToString();
  ASSERT_EQ("old", GroupState(nullptr));
  ASSERT_EQ("NOT_FOUND", Get(1, "p"));
  ASSERT_NO_FATAL_FAILURE(AssertNoUnreferencedSst(db_.get(), env_, dbname_));

  {
    std::unique_ptr<FileIngestionHandle> aborted;
    ASSERT_OK(db_->PrepareFileIngestion(group, &aborted));
    ASSERT_OK(aborted->Abort());
    ASSERT_EQ("old", GroupState(nullptr));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[0]));
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[1]));
  }

  // One handle per column family, committed together.
  std::unique_ptr<FileIngestionHandle> handle0;
  std::unique_ptr<FileIngestionHandle> handle1;
  ASSERT_OK(db_->PrepareFileIngestion({group[0]}, &handle0));
  ASSERT_OK(db_->PrepareFileIngestion({group[1]}, &handle1));
  ASSERT_OK(Put(1, "q", "q-before-commit"));
  const Snapshot* between = db_->GetSnapshot();
  std::vector<std::unique_ptr<FileIngestionHandle>> group_handles;
  group_handles.push_back(std::move(handle0));
  group_handles.push_back(std::move(handle1));
  ASSERT_OK(db_->CommitFileIngestionHandles(std::move(group_handles)));
  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("old", GroupState(between));
  ASSERT_EQ("q-before-commit", Get(1, "q", between));
  ASSERT_EQ("NOT_FOUND", Get(1, "q", s1_));
  ASSERT_EQ("NOT_FOUND", Get(1, "q"));
  ASSERT_EQ("new", GroupState(nullptr));
  ASSERT_EQ(Cutoff(0), Cutoff(1));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[0]));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[1]));
  db_->ReleaseSnapshot(between);
  db_->ReleaseSnapshot(s1_);
}

// A group with a member column family that is empty before the call, and a
// member that already keeps a replaced Version from an earlier replacement.
// A snapshot before the first replacement, a snapshot between the two calls
// and a read after the group each see one consistent state across all
// members.
TEST_F(ExternalSSTFileReplaceGroupTest, EmptyAndRepeatedMembers) {
  Options options = CrashOptions();
  DestroyAndReopen(options);
  PrepareGroup(options);
  CreateColumnFamilies({"empty"}, options);
  ASSERT_EQ(3U, handles_.size());
  // First replacement: "other" alone. s1 keeps its old state.
  const std::string first = sst_files_dir_ + "first.sst";
  DeleteIfExists(first);
  ASSERT_OK(WriteSstFile(options, first, {{"w", "first-w"}}));
  ASSERT_OK(ReplaceKeepHistory(dbfull(), handles_[1], first));
  const Snapshot* between = db_->GetSnapshot();
  // The group: default, "other" (already has an entry) and "empty".
  const std::string fill = sst_files_dir_ + "fill.sst";
  DeleteIfExists(fill);
  ASSERT_OK(WriteSstFile(options, fill, {{"e", "new-e"}}));
  std::vector<IngestExternalFileArg> args = GroupArgs();
  args.emplace_back();
  args.back().column_family = handles_[2];
  args.back().external_files = {fill};
  args.back().atomic_replace_range = {{nullptr, nullptr}};
  ASSERT_OK(db_->IngestExternalFiles(args));
  ASSERT_EQ(Cutoff(0), Cutoff(1));
  ASSERT_EQ(Cutoff(0), Cutoff(2));
  ASSERT_EQ(2U, NumReplacedVersions(dbfull(), handles_[1]));
  ASSERT_EQ(1U, NumReplacedVersions(dbfull(), handles_[2]));

  ASSERT_EQ("old", GroupState(s1_));
  ASSERT_EQ("NOT_FOUND", Get(1, "w", s1_));
  ASSERT_EQ("NOT_FOUND", Get(2, "e", s1_));
  // Between the calls: default old, "other" after the first replacement,
  // "empty" still empty.
  ASSERT_EQ("old-a", Get(0, "a", between));
  ASSERT_EQ("first-w", Get(1, "w", between));
  ASSERT_EQ("NOT_FOUND", Get(1, "x", between));
  ASSERT_EQ("NOT_FOUND", Get(2, "e", between));
  // Latest: the group.
  ASSERT_EQ("new", GroupState(nullptr));
  ASSERT_EQ("NOT_FOUND", Get(1, "w"));
  ASSERT_EQ("new-e", Get(2, "e"));
  db_->ReleaseSnapshot(between);
  db_->ReleaseSnapshot(s1_);
  ASSERT_NO_FATAL_FAILURE(DropAfterRelease(dbfull()));
  for (int cf = 0; cf < 3; ++cf) {
    ASSERT_EQ(0U, NumReplacedVersions(dbfull(), handles_[cf]));
  }
}

TEST_F(ExternalSSTFileBasicTest, AtomicReplaceRangeDeletesReplacedFiles) {
  class DeletionListener : public EventListener {
   public:
    void OnTableFileDeleted(const TableFileDeletionInfo& info) override {
      std::lock_guard<std::mutex> lock(mutex_);
      deleted_.insert(TableFileNameToNumber(info.file_path));
    }
    std::set<uint64_t> Deleted() {
      std::lock_guard<std::mutex> lock(mutex_);
      return deleted_;
    }

   private:
    std::mutex mutex_;
    std::set<uint64_t> deleted_;
  };
  // With listeners, the ingestion also purges for its own files (see
  // DBImpl::listener_pending_outputs_)
  for (const bool with_listener : {false, true}) {
    for (const bool background_purge : {false, true}) {
      SCOPED_TRACE("with_listener=" + std::to_string(with_listener) +
                   " background_purge=" + std::to_string(background_purge));
      Options options = CurrentOptions();
      // Otherwise a compaction could delete the replaced files
      options.disable_auto_compactions = true;
      options.avoid_unnecessary_blocking_io = background_purge;
      auto listener = std::make_shared<DeletionListener>();
      if (with_listener) {
        options.listeners.push_back(listener);
      }
      DestroyAndReopen(options);

      SstFileWriter sst_file_writer(EnvOptions(), options);
      for (const std::string key : {"a", "c"}) {
        const std::string file_path = sst_files_dir_ + "old-" + key + ".sst";
        ASSERT_OK(sst_file_writer.Open(file_path));
        ASSERT_OK(sst_file_writer.Put(key, "old-" + key));
        ASSERT_OK(sst_file_writer.Finish());
        ASSERT_OK(
            db_->IngestExternalFile({file_path}, IngestExternalFileOptions()));
      }
      std::vector<LiveFileMetaData> old_files;
      db_->GetLiveFilesMetaData(&old_files);
      ASSERT_EQ(old_files.size(), 2U);

      const std::string replacement_file = sst_files_dir_ + "replacement.sst";
      ASSERT_OK(sst_file_writer.Open(replacement_file));
      ASSERT_OK(sst_file_writer.Put("b", "new-b"));
      ASSERT_OK(sst_file_writer.Finish());
      IngestExternalFileArg arg;
      arg.column_family = db_->DefaultColumnFamily();
      arg.external_files = {replacement_file};
      arg.options.snapshot_consistency = false;
      arg.atomic_replace_range = {{nullptr, nullptr}};
      ASSERT_OK(db_->IngestExternalFiles({arg}));
      if (background_purge) {
        ASSERT_OK(dbfull()->TEST_WaitForPurge());
      }

      const std::set<uint64_t> deleted = listener->Deleted();
      for (const LiveFileMetaData& old_file : old_files) {
        const std::string path =
            MakeTableFileName(dbname_, old_file.file_number);
        ASSERT_EQ(env_->FileExists(path).code(), Status::kNotFound) << path;
        ASSERT_EQ(deleted.count(old_file.file_number), with_listener ? 1U : 0U)
            << path;
      }
      ASSERT_EQ("NOT_FOUND", Get("a"));
      ASSERT_EQ("new-b", Get("b"));

      // A replaced file that an iterator still reads is kept until the iterator
      // is destroyed
      std::vector<LiveFileMetaData> replaced_files;
      db_->GetLiveFilesMetaData(&replaced_files);
      ASSERT_EQ(replaced_files.size(), 1U);
      const std::string replaced_path =
          MakeTableFileName(dbname_, replaced_files[0].file_number);
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      const std::string second_replacement_file =
          sst_files_dir_ + "second-replacement.sst";
      ASSERT_OK(sst_file_writer.Open(second_replacement_file));
      ASSERT_OK(sst_file_writer.Put("d", "new-d"));
      ASSERT_OK(sst_file_writer.Finish());
      arg.external_files = {second_replacement_file};
      ASSERT_OK(db_->IngestExternalFiles({arg}));
      if (background_purge) {
        ASSERT_OK(dbfull()->TEST_WaitForPurge());
      }
      ASSERT_OK(env_->FileExists(replaced_path));
      iter->SeekToFirst();
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), "b");
      iter.reset();
      if (background_purge) {
        ASSERT_OK(dbfull()->TEST_WaitForPurge());
      }
      ASSERT_EQ(env_->FileExists(replaced_path).code(), Status::kNotFound);
      ASSERT_EQ(listener->Deleted().count(replaced_files[0].file_number),
                with_listener ? 1U : 0U);

      // A replaced file flushed after the prepare is numbered above the
      // ingestion's file numbers, so with a listener only a purge after the
      // release of the ingestion's listener entry deletes it
      const std::string third_replacement_file =
          sst_files_dir_ + "third-replacement.sst";
      ASSERT_OK(sst_file_writer.Open(third_replacement_file));
      ASSERT_OK(sst_file_writer.Put("f", "new-f"));
      ASSERT_OK(sst_file_writer.Finish());
      arg.external_files = {third_replacement_file};
      std::unique_ptr<FileIngestionHandle> handle;
      ASSERT_OK(db_->PrepareFileIngestion({arg}, &handle));
      ASSERT_OK(Put("e", "flushed-after-prepare"));
      ASSERT_OK(Flush());
      ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
      std::vector<LiveFileMetaData> files_before_commit;
      db_->GetLiveFilesMetaData(&files_before_commit);
      ASSERT_EQ(files_before_commit.size(), 2U);
      ASSERT_OK(db_->CommitFileIngestionHandle(std::move(handle)));
      if (background_purge) {
        ASSERT_OK(dbfull()->TEST_WaitForPurge());
      }
      for (const LiveFileMetaData& f : files_before_commit) {
        const std::string path = MakeTableFileName(dbname_, f.file_number);
        ASSERT_EQ(env_->FileExists(path).code(), Status::kNotFound) << path;
      }
      ASSERT_EQ("NOT_FOUND", Get("e"));
      ASSERT_EQ("new-f", Get("f"));
    }
  }
}

TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceRangeNotSupportedWithFIFOCompaction) {
  for (bool replace_all : {false, true}) {
    SCOPED_TRACE(replace_all);
    Options options = CurrentOptions();
    options.compaction_style = kCompactionStyleFIFO;
    options.num_levels = 1;
    options.max_open_files = -1;
    options.disable_auto_compactions = true;
    DestroyAndReopen(options);

    ASSERT_OK(Put("c", "old-c"));
    ASSERT_OK(Put("d", "old-d"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put("x", "old-x"));
    ASSERT_OK(Flush());
    const auto old_files = GetLevelFileMetadatas(0);
    ASSERT_EQ(2U, old_files.size());

    SstFileWriter sst_file_writer(EnvOptions(), options);
    const std::string replacement_file = sst_files_dir_ + "replacement.sst";
    ASSERT_OK(sst_file_writer.Open(replacement_file));
    ASSERT_OK(sst_file_writer.Put("c", "new-c"));
    ASSERT_OK(sst_file_writer.Finish());

    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = {replacement_file};
    arg.options.snapshot_consistency = false;
    arg.options.move_files = true;
    arg.atomic_replace_range = RangeOpt{};
    if (!replace_all) {
      arg.atomic_replace_range = {{"c", "e"}};
    }
    std::unique_ptr<FileIngestionHandle> handle;
    ASSERT_TRUE(db_->PrepareFileIngestion({arg}, &handle).IsNotSupported());
    ASSERT_EQ(nullptr, handle);
    ASSERT_TRUE(db_->IngestExternalFiles({arg}).IsNotSupported());

    ASSERT_OK(env_->FileExists(replacement_file));
    ASSERT_EQ(old_files, GetLevelFileMetadatas(0));
    for (auto* f : old_files) {
      ASSERT_FALSE(f->being_compacted);
    }
    ASSERT_EQ("old-c", Get("c"));
    ASSERT_EQ("old-d", Get("d"));
    ASSERT_EQ("old-x", Get("x"));
    ASSERT_OK(dbfull()->TEST_GetBGError());

    arg.atomic_replace_range.reset();
    ASSERT_OK(db_->IngestExternalFiles({arg}));
    ASSERT_EQ("new-c", Get("c"));
    ASSERT_EQ("old-d", Get("d"));
    ASSERT_EQ("old-x", Get("x"));
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }
}

TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceRangeAvoidsRedundantTimestampScans) {
  class ModificationTimeCountingEnv : public EnvWrapper {
   public:
    explicit ModificationTimeCountingEnv(Env* base) : EnvWrapper(base) {}
    Status GetFileModificationTime(const std::string& fname,
                                   uint64_t* file_mtime) override {
      ++calls;
      return target()->GetFileModificationTime(fname, file_mtime);
    }
    std::atomic<int> calls{0};
  } counting_env(env_);
  Defer close_db([&] { Close(); });

  for (bool fail_commit : {false, true}) {
    SCOPED_TRACE(fail_commit);
    Options options = CurrentOptions();
    options.env = &counting_env;
    options.num_levels = 2;
    options.max_open_files = -1;
    options.paranoid_checks = true;
    options.disable_auto_compactions = true;
    options.periodic_compaction_seconds = 3600;
    DestroyAndReopen(options);

    bool seed_legacy_files = true;
    SyncPoint::GetInstance()->SetCallBack(
        "FileMetaData::FileMetaData", [&](void* p) {
          if (seed_legacy_files) {
            auto* f = static_cast<FileMetaData*>(p);
            f->file_creation_time = kUnknownFileCreationTime;
            f->oldest_ancestor_time = kUnknownOldestAncestorTime;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    Defer clear_sync_points([&] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });

    // Files written while the clock reads 0 record no creation time, like
    // SstFileWriter files from older versions
    auto zero_clock =
        std::make_shared<MockSystemClock>(counting_env.GetSystemClock());
    CompositeEnvWrapper legacy_writer_env(&counting_env, zero_clock);
    Options legacy_writer_options = options;
    legacy_writer_options.env = &legacy_writer_env;
    SstFileWriter sst_file_writer(EnvOptions(), legacy_writer_options);
    std::vector<std::string> old_files;
    for (const auto& contents :
         std::vector<std::vector<std::pair<std::string, std::string>>>{
             {{"c", "old-c"}, {"d", "old-d"}}, {{"x", "old-x"}}}) {
      std::string file_path =
          sst_files_dir_ + "old-" + std::to_string(old_files.size()) + ".sst";
      ASSERT_OK(sst_file_writer.Open(file_path));
      for (const auto& [key, value] : contents) {
        ASSERT_OK(sst_file_writer.Put(key, value));
      }
      ASSERT_OK(sst_file_writer.Finish());
      old_files.push_back(std::move(file_path));
    }
    ASSERT_OK(db_->IngestExternalFile(old_files, IngestExternalFileOptions()));
    seed_legacy_files = false;
    const auto legacy_files = GetLevelFileMetadatas(1);
    ASSERT_EQ(2U, legacy_files.size());
    for (auto* f : legacy_files) {
      ASSERT_EQ(kUnknownFileCreationTime, f->TryGetFileCreationTime());
      ASSERT_EQ(kUnknownOldestAncestorTime, f->TryGetOldestAncestorTime());
    }

    env_->SetMockSleep();
    env_->MockSleepForSeconds(3601);
    auto* cfd =
        static_cast<ColumnFamilyHandleImpl*>(db_->DefaultColumnFamily())->cfd();
    {
      InstrumentedMutexLock l(dbfull()->TEST_Mutex());
      auto* vstorage = cfd->current()->storage_info();
      vstorage->ComputeCompactionScore(cfd->ioptions(),
                                       cfd->GetLatestMutableCFOptions(),
                                       cfd->GetFullHistoryTsLow());
      ASSERT_EQ(2U, vstorage->FilesMarkedForPeriodicCompaction().size());
    }

    const std::string replacement_file = sst_files_dir_ + "replacement.sst";
    ASSERT_OK(sst_file_writer.Open(replacement_file));
    ASSERT_OK(sst_file_writer.Put("c", "new-c"));
    ASSERT_OK(sst_file_writer.Finish());
    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = {replacement_file};
    arg.options.snapshot_consistency = false;
    arg.atomic_replace_range = {{"c", "e"}};
    std::unique_ptr<FileIngestionHandle> handle;
    ASSERT_OK(db_->PrepareFileIngestion({arg}, &handle));

    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WriteManifest", [&](void*) {
          EXPECT_EQ(0, counting_env.calls.load());
          InstrumentedMutexLock l(dbfull()->TEST_Mutex());
          const auto& periodic_files = cfd->current()
                                           ->storage_info()
                                           ->FilesMarkedForPeriodicCompaction();
          ASSERT_EQ(1U, periodic_files.size());
          EXPECT_EQ(legacy_files[1], periodic_files[0].second);
          EXPECT_TRUE(legacy_files[0]->being_compacted);
          EXPECT_FALSE(legacy_files[1]->being_compacted);
        });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* p) {
          if (fail_commit) {
            *static_cast<Status*>(p) = Status::TryAgain("Failed ingestion");
          }
        });
    counting_env.calls.store(0);
    Status status = db_->CommitFileIngestionHandle(std::move(handle));
    if (fail_commit) {
      ASSERT_TRUE(status.IsTryAgain()) << status.ToString();
      EXPECT_EQ(2, counting_env.calls.load());
      for (auto* f : legacy_files) {
        ASSERT_FALSE(f->being_compacted);
      }
      {
        InstrumentedMutexLock l(dbfull()->TEST_Mutex());
        const auto& periodic_files =
            cfd->current()->storage_info()->FilesMarkedForPeriodicCompaction();
        ASSERT_EQ(2U, periodic_files.size());
      }
      ASSERT_EQ("old-c", Get("c"));
      ASSERT_EQ("old-d", Get("d"));
    } else {
      ASSERT_OK(status);
      EXPECT_EQ(1, counting_env.calls.load());
      ASSERT_EQ("new-c", Get("c"));
      ASSERT_EQ("NOT_FOUND", Get("d"));
    }
    ASSERT_EQ("old-x", Get("x"));
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }
}

// After a grouped MANIFEST write, a compaction that was a follower releases
// its inputs before it installs its SuperVersion. Atomic replace must select
// files and assign levels from the current Version, not that stale
// SuperVersion.
TEST_F(ExternalSSTFileBasicTest, AtomicReplaceRangeRacesWithGroupedCompaction) {
  Options options = CurrentOptions();
  options.num_levels = 2;
  options.disable_auto_compactions = true;
  options.max_background_compactions = 1;
  options.force_consistency_checks = true;
  DestroyAndReopen(options);
  // Deleting this file leads the grouped MANIFEST write.
  ASSERT_OK(Put("a", "leader-a"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  Options universal_options = options;
  universal_options.compaction_style = kCompactionStyleUniversal;
  universal_options.num_levels = 7;
  universal_options.level0_file_num_compaction_trigger = 2;
  universal_options.compression = kNoCompression;
  CreateColumnFamilies({"follower"}, universal_options);
  ColumnFamilyHandle* follower = handles_.back();
  // Too large to be compacted with the L0 files, which then go to L5.
  ASSERT_OK(
      db_->Put(WriteOptions(), follower, "z", std::string(64 * 1024, 'z')));
  ASSERT_OK(db_->Flush(FlushOptions(), follower));
  ColumnFamilyMetaData metadata;
  db_->GetColumnFamilyMetaData(follower, &metadata);
  const auto& lmax_file = metadata.levels[0].files[0];
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), follower,
                              {lmax_file.db_path + lmax_file.name}, 6));
  // The first L0 file partially overlaps [c, e), and the second is inside it.
  ASSERT_OK(db_->Put(WriteOptions(), follower, "a", "old-a"));
  ASSERT_OK(db_->Put(WriteOptions(), follower, "c", "old-c"));
  ASSERT_OK(db_->Flush(FlushOptions(), follower));
  ASSERT_OK(db_->Put(WriteOptions(), follower, "cc", "old-cc"));
  ASSERT_OK(db_->Put(WriteOptions(), follower, "d", "old-d"));
  ASSERT_OK(db_->Flush(FlushOptions(), follower));

  SstFileWriter sst_file_writer(EnvOptions(), universal_options);
  const std::string replacement_file = sst_files_dir_ + "replacement.sst";
  ASSERT_OK(sst_file_writer.Open(replacement_file));
  ASSERT_OK(sst_file_writer.Put("d", "new-d"));
  ASSERT_OK(sst_file_writer.Finish());
  IngestExternalFileArg arg;
  arg.column_family = follower;
  arg.external_files = {replacement_file};
  arg.options.snapshot_consistency = false;
  arg.atomic_replace_range = {{"c", "e"}};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareFileIngestion({arg}, &handle));

  std::atomic<bool> grouping{false};
  std::atomic<int> grouped_writers{0};
  std::atomic<bool> follower_held{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"GroupedCompactionRace:LeaderQueued", "BackgroundCallCompaction:0"},
       {"GroupedCompactionRace:FollowerQueued",
        "GroupedCompactionRace:BuildBatch"},
       {"GroupedCompactionRace:FollowerHeld", "GroupedCompactionRace:Commit"},
       {"GroupedCompactionRace:Committed",
        "GroupedCompactionRace:ReleaseFollower"}});
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        if (!grouping.load()) {
          return;
        }
        if (grouped_writers.fetch_add(1) == 0) {
          // Let the compaction queue before the leader builds its batch.
          dbfull()->TEST_UnlockMutex();
          TEST_SYNC_POINT("GroupedCompactionRace:LeaderQueued");
          TEST_SYNC_POINT("GroupedCompactionRace:BuildBatch");
          dbfull()->TEST_LockMutex();
        } else {
          TEST_SYNC_POINT("GroupedCompactionRace:FollowerQueued");
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WakeUpAndDone", [&](void* p) {
        if (follower_held.exchange(true)) {
          return;
        }
        // The compaction released its inputs but has not installed its SV.
        auto* mutex = static_cast<InstrumentedMutex*>(p);
        mutex->Unlock();
        TEST_SYNC_POINT("GroupedCompactionRace:FollowerHeld");
        TEST_SYNC_POINT("GroupedCompactionRace:ReleaseFollower");
        mutex->Lock();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Group only the MANIFEST writes after this options update.
  ASSERT_OK(db_->EnableAutoCompaction({follower}));
  grouping.store(true);
  port::Thread leader([&] {
    const RangeOpt range{"a", "c"};
    ASSERT_OK(dbfull()->DeleteFilesInRanges(db_->DefaultColumnFamily(), &range,
                                            1, /*include_end=*/false));
  });
  TEST_SYNC_POINT("GroupedCompactionRace:Commit");
  leader.join();
  grouping.store(false);
  {
    InstrumentedMutexLock l(dbfull()->TEST_Mutex());
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(follower)->cfd();
    ASSERT_NE(cfd->current(), cfd->GetSuperVersion()->current);
  }
  // Selecting from the stale SuperVersion would delete the second L0 file,
  // which the compaction already removed.
  ASSERT_OK(db_->CommitFileIngestionHandle(std::move(handle)));
  // Assigning levels from it would place the tombstone below the compaction
  // output in L5. Read before a later compaction can hide that.
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), follower, "c", &value).IsNotFound());
  ASSERT_OK(db_->Get(ReadOptions(), follower, "d", &value));
  ASSERT_EQ("new-d", value);
  TEST_SYNC_POINT("GroupedCompactionRace:Committed");
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(ExternalSSTFileBasicTest,
       PartiallyReplaceDataWithMultipleStandaloneRangeDeletions) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  int kCompactionNumInputFiles = 2;
  int kCompactionNumInputFilesAtOutputLevel = 0;
  int kCompactionNumFilteredInputFiles = 2;
  int kCompactionNumFilteredInputFilesAtOutputLevel = 2;
  // Two compactions each included on standalone range deletion file that
  // filters input file on the non start level.
  auto compaction_listener =
      std::make_shared<CompactionJobStatsCheckerForFilteredFiles>(
          kCompactionNumInputFiles / 2,
          kCompactionNumInputFilesAtOutputLevel / 2,
          kCompactionNumFilteredInputFiles / 2,
          kCompactionNumFilteredInputFilesAtOutputLevel / 2);
  options.listeners.push_back(compaction_listener);
  DestroyAndReopen(options);

  std::vector<std::string> files;
  ExternalSstFileInfo file1_info;
  ExternalSstFileInfo file3_info;
  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file1 = sst_files_dir_ + "file1.sst";
    ASSERT_OK(sst_file_writer.Open(file1));
    ASSERT_OK(sst_file_writer.Put("a", "a1"));
    ASSERT_OK(sst_file_writer.Finish(&file1_info));
    files.push_back(std::move(file1));
    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.Put("h", "h"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));
    std::string file3 = sst_files_dir_ + "file3.sst";
    ASSERT_OK(sst_file_writer.Open(file3));
    ASSERT_OK(sst_file_writer.Put("x", "x1"));
    ASSERT_OK(sst_file_writer.Finish(&file3_info));
    files.push_back(std::move(file3));
  }

  IngestExternalFileOptions ifo;
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  ASSERT_EQ(Get("a"), "a1");
  ASSERT_EQ(Get("h"), "h");
  ASSERT_EQ(Get("x"), "x1");
  ASSERT_EQ(3, NumTableFilesAtLevel(6));

  {
    files.clear();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file4 = sst_files_dir_ + "file4.sst";
    ASSERT_OK(sst_file_writer.Open(file4));
    ASSERT_OK(sst_file_writer.DeleteRange("a", "b"));
    ExternalSstFileInfo file4_info;
    ASSERT_OK(sst_file_writer.Finish(&file4_info));
    files.push_back(std::move(file4));
    std::string file5 = sst_files_dir_ + "file5.sst";
    ASSERT_OK(sst_file_writer.Open(file5));
    ASSERT_OK(sst_file_writer.DeleteRange("x", "y"));
    ExternalSstFileInfo file5_info;
    ASSERT_OK(sst_file_writer.Finish(&file5_info));
    files.push_back(std::move(file5));
    std::string file6 = sst_files_dir_ + "file6.sst";
    ASSERT_OK(sst_file_writer.Open(file6));
    ASSERT_OK(sst_file_writer.Put("a", "a2"));
    ExternalSstFileInfo file6_info;
    ASSERT_OK(sst_file_writer.Finish(&file6_info));
    files.push_back(std::move(file6));
    std::string file7 = sst_files_dir_ + "file7.sst";
    ASSERT_OK(sst_file_writer.Open(file7));
    ASSERT_OK(sst_file_writer.Put("x", "x2"));
    ExternalSstFileInfo file7_info;
    ASSERT_OK(sst_file_writer.Finish(&file7_info));
    files.push_back(std::move(file7));
  }

  int num_compactions = 0;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::MakeInputIterator:NewCompactionMergingIterator",
      [&](void* arg) {
        size_t* num_input_files = static_cast<size_t*>(arg);
        EXPECT_EQ(1, *num_input_files);
        num_compactions += 1;
        if (num_compactions == 2) {
          compaction_listener->SetExpectedCompactionSkippedFileSize(
              file3_info.file_size);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  compaction_listener->SetExpectedCompactionSkippedFileSize(
      file1_info.file_size);
  ASSERT_OK(db_->IngestExternalFile(files, ifo));

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(2, NumTableFilesAtLevel(4));
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  ASSERT_EQ(2, num_compactions);

  ASSERT_EQ(Get("a"), "a2");
  ASSERT_EQ(Get("h"), "h");
  ASSERT_EQ(Get("x"), "x2");
  VerifyInputFilesInternalStatsForOutputLevel(
      /*output_level*/ 6,
      kCompactionNumInputFiles - kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFiles -
          kCompactionNumFilteredInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFilesAtOutputLevel,
      /*bytes_skipped_non_output_levels*/ 0,
      /*bytes_skipped_output_level*/ file1_info.file_size +
          file3_info.file_size);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(ExternalSSTFileBasicTest, StandaloneRangeDeletionEndKeyIsExclusive) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  int kCompactionNumInputFiles = 2;
  int kCompactionNumInputFilesAtOutputLevel = 1;
  int kCompactionNumFilteredInputFiles = 0;
  int kCompactionNumFilteredInputFilesAtOutputLevel = 0;
  auto compaction_listener =
      std::make_shared<CompactionJobStatsCheckerForFilteredFiles>(
          kCompactionNumInputFiles, kCompactionNumInputFilesAtOutputLevel,
          kCompactionNumFilteredInputFiles,
          kCompactionNumFilteredInputFilesAtOutputLevel);
  options.listeners.push_back(compaction_listener);
  // No compaction input files are filtered because the range deletion file's
  // end is exclusive, so it cannot cover the whole file.
  compaction_listener->SetExpectedCompactionSkippedFileSize(0);
  DestroyAndReopen(options);

  std::vector<std::string> files;
  {
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file1 = sst_files_dir_ + "file1.sst";
    ASSERT_OK(sst_file_writer.Open(file1));
    ASSERT_OK(sst_file_writer.Put("a", "a"));
    ASSERT_OK(sst_file_writer.Put("b", "b"));
    ExternalSstFileInfo file1_info;
    ASSERT_OK(sst_file_writer.Finish(&file1_info));
    files.push_back(std::move(file1));
  }

  IngestExternalFileOptions ifo;
  ASSERT_OK(db_->IngestExternalFile(files, ifo));
  ASSERT_EQ(Get("a"), "a");
  ASSERT_EQ(Get("b"), "b");
  ASSERT_EQ(1, NumTableFilesAtLevel(6));

  {
    // A standalone range deletion with its exclusive end matching the range end
    // of file doesn't fully delete it.
    files.clear();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    std::string file2 = sst_files_dir_ + "file2.sst";
    ASSERT_OK(sst_file_writer.Open(file2));
    ASSERT_OK(sst_file_writer.DeleteRange("a", "b"));
    ExternalSstFileInfo file2_info;
    ASSERT_OK(sst_file_writer.Finish(&file2_info));
    files.push_back(std::move(file2));
  }

  bool compaction_iter_input_checked = false;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::MakeInputIterator:NewCompactionMergingIterator",
      [&](void* arg) {
        size_t* num_input_files = static_cast<size_t*>(arg);
        // Standalone range deletion file for ["a", "b") + file with ["a", "b"].
        EXPECT_EQ(2, *num_input_files);
        compaction_iter_input_checked = true;
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_->IngestExternalFile(files, ifo));

  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(0, NumTableFilesAtLevel(4));
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  ASSERT_TRUE(compaction_iter_input_checked);

  ASSERT_EQ(Get("a"), "NOT_FOUND");
  ASSERT_EQ(Get("b"), "b");

  VerifyInputFilesInternalStatsForOutputLevel(
      /*output_level*/ 6,
      kCompactionNumInputFiles - kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFiles -
          kCompactionNumFilteredInputFilesAtOutputLevel,
      kCompactionNumFilteredInputFilesAtOutputLevel,
      /*bytes_skipped_non_output_levels*/ 0,
      /*bytes_skipped_output_level*/ 0);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
}

// Background: in universal compaction, a compaction that starts with a
// standalone range deletion file leaves out the input files of the other levels
// that the deletion fully covers. The compaction then reads only the kept
// files, and it cuts the range tombstones of each kept file to the atomic
// compaction unit boundary of that file. These tests check that each kept file
// uses its own boundary, so that its range tombstone keeps hiding older data.
class ExternalSSTFileStandaloneRangeDelTest : public ExternalSSTFileBasicTest {
 protected:
  struct L5File {
    std::vector<std::pair<std::string, std::string>> puts;
    std::pair<std::string, std::string> range_tombstone;
  };

  // Writes an external SST file with `puts` (in key order) and at most one
  // range tombstone, and returns its path.
  std::string WriteFile(
      const Options& options, const std::string& name,
      const std::vector<std::pair<std::string, std::string>>& puts,
      const std::pair<std::string, std::string>& range_tombstone = {}) {
    SstFileWriter writer(EnvOptions(), options);
    const std::string path = sst_files_dir_ + name;
    EXPECT_OK(writer.Open(path));
    for (const auto& kv : puts) {
      EXPECT_OK(writer.Put(kv.first, kv.second));
    }
    if (!range_tombstone.first.empty()) {
      EXPECT_OK(
          writer.DeleteRange(range_tombstone.first, range_tombstone.second));
    }
    EXPECT_OK(writer.Finish());
    return path;
  }

  // Ingests a standalone range deletion [`del_begin`, `del_end`), waits for the
  // compaction it triggers, and checks that the compaction read
  // `expected_num_input_files` files and left nothing in L4.
  void IngestDeletionAndCompact(const Options& options,
                                const std::string& del_begin,
                                const std::string& del_end,
                                size_t expected_num_input_files) {
    num_input_files_ = 0;
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::MakeInputIterator:NewCompactionMergingIterator",
        [this](void* arg) { num_input_files_ = *static_cast<size_t*>(arg); });
    SyncPoint::GetInstance()->EnableProcessing();
    const std::string rangedel =
        WriteFile(options, "rangedel.sst", {}, {del_begin, del_end});
    Status s = db_->IngestExternalFile({rangedel}, IngestExternalFileOptions());
    if (s.ok()) {
      s = dbfull()->TEST_WaitForCompact();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(s);
    // The range deletion file plus the kept files.
    ASSERT_EQ(expected_num_input_files, num_input_files_);
    ASSERT_EQ(0, NumTableFilesAtLevel(4));
  }

  // Ingests `l6` into L6 and `l5_files` together into L5, then runs
  // IngestDeletionAndCompact(). The compaction writes into L5, so L6 keeps
  // the old values.
  void BuildAndCompact(
      const std::vector<std::pair<std::string, std::string>>& l6,
      const std::vector<L5File>& l5_files, const std::string& del_begin,
      const std::string& del_end, size_t expected_num_input_files) {
    Options options = CurrentOptions();
    options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
    DestroyAndReopen(options);
    ASSERT_OK(db_->IngestExternalFile({WriteFile(options, "l6.sst", l6)},
                                      IngestExternalFileOptions()));
    ASSERT_EQ(1, NumTableFilesAtLevel(6));
    std::vector<std::string> l5_names;
    l5_names.reserve(l5_files.size());
    for (size_t i = 0; i < l5_files.size(); i++) {
      l5_names.push_back(WriteFile(options, "l5_" + std::to_string(i) + ".sst",
                                   l5_files[i].puts,
                                   l5_files[i].range_tombstone));
    }
    ASSERT_OK(db_->IngestExternalFile(l5_names, IngestExternalFileOptions()));
    ASSERT_EQ(static_cast<int>(l5_files.size()), NumTableFilesAtLevel(5));
    ASSERT_NO_FATAL_FAILURE(IngestDeletionAndCompact(
        options, del_begin, del_end, expected_num_input_files));
    ASSERT_EQ(1, NumTableFilesAtLevel(6));
  }

  // Written by the sync point callback, so it lives as long as the fixture.
  size_t num_input_files_ = 0;
};

// L5 file 1 ["a", "b"] is covered by the deletion ["a", "d") and left out. File
// 2 ["c", "z"] is kept and has the range tombstone ["d", "e"), which hides "d0"
// in L6.
TEST_F(ExternalSSTFileStandaloneRangeDelTest, FirstFileFilteredOut) {
  ASSERT_NO_FATAL_FAILURE(
      BuildAndCompact({{"a", "a0"}, {"d", "d0"}, {"z", "z0"}},
                      {{{{"a", "a1"}, {"b", "b1"}}, {}},
                       {{{"c", "c1"}, {"z", "z1"}}, {"d", "e"}}},
                      "a", "d", /*expected_num_input_files=*/2));
  EXPECT_EQ("NOT_FOUND", Get("a"));
  EXPECT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ("NOT_FOUND", Get("c"));
  EXPECT_EQ("NOT_FOUND", Get("d"));
  EXPECT_EQ("z1", Get("z"));
}

// L5 file 2 ["c", "d"] is covered by the deletion ["b", "f") and left out. File
// 1 ["a", "b"] and file 3 ["e", "z"] are kept. File 3 has the range tombstone
// ["g", "h"), which hides "g0" in L6.
TEST_F(ExternalSSTFileStandaloneRangeDelTest, MiddleFileFilteredOut) {
  ASSERT_NO_FATAL_FAILURE(
      BuildAndCompact({{"a", "a0"}, {"g", "g0"}, {"z", "z0"}},
                      {{{{"a", "a1"}, {"b", "b1"}}, {}},
                       {{{"c", "c1"}, {"d", "d1"}}, {}},
                       {{{"e", "e1"}, {"z", "z1"}}, {"g", "h"}}},
                      "b", "f", /*expected_num_input_files=*/3));
  EXPECT_EQ("a1", Get("a"));
  EXPECT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ("NOT_FOUND", Get("c"));
  EXPECT_EQ("NOT_FOUND", Get("d"));
  EXPECT_EQ("NOT_FOUND", Get("e"));
  EXPECT_EQ("NOT_FOUND", Get("g"));
  EXPECT_EQ("z1", Get("z"));
}

// Control: the deletion ["aa", "d") covers no L5 file fully, so no file is
// left out.
TEST_F(ExternalSSTFileStandaloneRangeDelTest, NoFileFilteredOut) {
  ASSERT_NO_FATAL_FAILURE(
      BuildAndCompact({{"a", "a0"}, {"d", "d0"}, {"z", "z0"}},
                      {{{{"a", "a1"}, {"b", "b1"}}, {}},
                       {{{"c", "c1"}, {"z", "z1"}}, {"d", "e"}}},
                      "aa", "d", /*expected_num_input_files=*/3));
  EXPECT_EQ("a1", Get("a"));
  EXPECT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ("NOT_FOUND", Get("c"));
  EXPECT_EQ("NOT_FOUND", Get("d"));
  EXPECT_EQ("z1", Get("z"));
}

// The compaction writes into the last level, so no older data lies below it.
// The kept L6 file ["c", "z"] still holds an older version of "x" under its own
// range tombstone ["w", "y"), because a snapshot kept it when the file was
// written. The snapshot is released before the deletion ["a", "cc") leaves out
// the L6 file ["a", "b"]. The kept file's tombstone must still hide "x".
TEST_F(ExternalSSTFileStandaloneRangeDelTest, LastLevelFilteredOut) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  DestroyAndReopen(options);
  ASSERT_OK(db_->IngestExternalFile(
      {WriteFile(options, "l6.sst", {{"a", "a0"}, {"b", "b0"}})},
      IngestExternalFileOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));

  ASSERT_OK(Put("c", "c0"));
  ASSERT_OK(Put("x", "x0"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "w", "y"));
  ASSERT_OK(Put("z", "z0"));
  ASSERT_OK(Flush());
  std::vector<LiveFileMetaData> metas;
  db_->GetLiveFilesMetaData(&metas);
  std::string l0_name;
  for (const auto& meta : metas) {
    if (meta.level == 0) {
      l0_name = meta.name;
    }
  }
  ASSERT_FALSE(l0_name.empty());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), {l0_name}, 6));
  ASSERT_EQ(2, NumTableFilesAtLevel(6));
  ASSERT_EQ("x0", Get("x", snapshot));
  db_->ReleaseSnapshot(snapshot);
  ASSERT_EQ("NOT_FOUND", Get("x"));

  ASSERT_NO_FATAL_FAILURE(IngestDeletionAndCompact(
      options, "a", "cc", /*expected_num_input_files=*/2));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  EXPECT_EQ("NOT_FOUND", Get("a"));
  EXPECT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ("NOT_FOUND", Get("c"));
  EXPECT_EQ("NOT_FOUND", Get("x"));
  EXPECT_EQ("z0", Get("z"));
}

// A kept file is in one atomic compaction unit with a file that the deletion
// leaves out. In this example, L5 holds three files: ["b", "c"], then
// ["d", "e"@new] and ["e"@old, "m"]. The last two share the user key "e", so
// they form one unit ["d", "m"]. The third file has the range tombstone
// ["j", "l"), which hides "k0" in L6. The deletion ["b", "f") leaves out the
// first two files. The kept third file keeps the boundary of its whole unit
// ["d", "m"], which is wider than the file. The tombstone still hides "k0".
TEST_F(ExternalSSTFileStandaloneRangeDelTest, KeptFileInUnitWithFilteredFile) {
  Options options = CurrentOptions();
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  DestroyAndReopen(options);
  ASSERT_OK(db_->IngestExternalFile(
      {WriteFile(options, "l6.sst", {{"a", "a0"}, {"k", "k0"}, {"z", "z0"}})},
      IngestExternalFileOptions()));
  ASSERT_OK(db_->IngestExternalFile(
      {WriteFile(options, "l5_0.sst", {{"b", "b1"}, {"c", "c1"}})},
      IngestExternalFileOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(5));

  // The snapshot keeps "e"@old, so the compaction below can cut its output
  // between the two versions of "e".
  ASSERT_OK(Put("d", "d1"));
  ASSERT_OK(Put("e", "e_old"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "j", "l"));
  ASSERT_OK(Put("m", "m1"));
  const Snapshot* snapshot = db_->GetSnapshot();
  const SequenceNumber e_old_seqno = snapshot->GetSequenceNumber() - 2;
  ASSERT_OK(Put("e", "e_new"));
  ASSERT_OK(Flush());
  std::vector<LiveFileMetaData> metas;
  db_->GetLiveFilesMetaData(&metas);
  std::string l0_name;
  for (const auto& meta : metas) {
    if (meta.level == 0) {
      l0_name = meta.name;
    }
  }
  ASSERT_FALSE(l0_name.empty());
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionOutputs::ShouldStopBefore::manual_decision", [&](void* arg) {
        auto* pair = static_cast<std::pair<bool*, const Slice>*>(arg);
        if (ExtractUserKey(pair->second) == "e" &&
            GetInternalKeySeqno(pair->second) == e_old_seqno) {
          *(pair->first) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = db_->CompactFiles(CompactionOptions(), {l0_name}, 5);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(s);
  ASSERT_EQ(3, NumTableFilesAtLevel(5));
  db_->ReleaseSnapshot(snapshot);
  ASSERT_EQ("NOT_FOUND", Get("k"));

  ASSERT_NO_FATAL_FAILURE(IngestDeletionAndCompact(
      options, "b", "f", /*expected_num_input_files=*/2));
  ASSERT_EQ(1, NumTableFilesAtLevel(6));
  EXPECT_EQ("a0", Get("a"));
  EXPECT_EQ("NOT_FOUND", Get("b"));
  EXPECT_EQ("NOT_FOUND", Get("d"));
  EXPECT_EQ("NOT_FOUND", Get("e"));
  EXPECT_EQ("NOT_FOUND", Get("k"));
  EXPECT_EQ("m1", Get("m"));
  EXPECT_EQ("z0", Get("z"));
}

TEST_F(ExternalSSTFileBasicTest, IngestFileAfterDBPut) {
  // Repro https://github.com/meta/rocksdb/issues/6245.
  // Flush three files to L0. Ingest one more file to trigger L0->L1 compaction
  // via trivial move. The bug happened when L1 files were incorrectly sorted
  // resulting in an old value for "k" returned by `Get()`.
  Options options = CurrentOptions();

  ASSERT_OK(Put("k", "a"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k", "a"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("k", "a"));
  ASSERT_OK(Flush());
  SstFileWriter sst_file_writer(EnvOptions(), options);

  // Current file size should be 0 after sst_file_writer init and before open a
  // file.
  ASSERT_EQ(sst_file_writer.FileSize(), 0);

  std::string file1 = sst_files_dir_ + "file1.sst";
  ASSERT_OK(sst_file_writer.Open(file1));
  ASSERT_OK(sst_file_writer.Put("k", "b"));

  ExternalSstFileInfo file1_info;
  Status s = sst_file_writer.Finish(&file1_info);
  ASSERT_OK(s) << s.ToString();

  // Current file size should be non-zero after success write.
  ASSERT_GT(sst_file_writer.FileSize(), 0);

  IngestExternalFileOptions ifo;
  s = db_->IngestExternalFile({file1}, ifo);
  ASSERT_OK(s);
  ASSERT_OK(dbfull()->TEST_WaitForCompact());

  ASSERT_EQ(Get("k"), "b");
}

TEST_F(ExternalSSTFileBasicTest, IngestWithTemperature) {
  // Rather than doubling the running time of this test, this boolean
  // field gets a random starting value and then alternates between
  // true and false.
  bool alternate_hint = Random::GetTLSInstance()->OneIn(2);
  Destroy(CurrentOptions());

  for (std::string mode : {"ingest_behind", "fail_if_not", "neither"}) {
    SCOPED_TRACE("Mode: " + mode);

    Options options = CurrentOptions();

    auto test_fs =
        std::make_shared<FileTemperatureTestFS>(options.env->GetFileSystem());
    std::unique_ptr<Env> env(new CompositeEnvWrapper(options.env, test_fs));
    options.env = env.get();

    const ImmutableCFOptions ioptions(options);
    options.last_level_temperature = Temperature::kCold;
    options.default_write_temperature = Temperature::kHot;
    SstFileWriter sst_file_writer(EnvOptions(), options);
    options.level0_file_num_compaction_trigger = 2;
    bool cf_option = Random::GetTLSInstance()->OneIn(2);
    SCOPED_TRACE(std::string("Use ") + (cf_option ? "CF" : "DB") +
                 " option for ingest behind");
    if (cf_option) {
      options.cf_allow_ingest_behind = (mode == "ingest_behind");
    } else {
      options.allow_ingest_behind = (mode == "ingest_behind");
    }
    Reopen(options);
    Defer destroyer([&]() { Destroy(options); });

#define VERIFY_SST_COUNT(temp, expected_count_in_db,                       \
                         expected_count_outside_db)                        \
  {                                                                        \
    /* Partially verify against FileSystem */                              \
    ASSERT_EQ(                                                             \
        test_fs->CountCurrentSstFilesWithTemperature(temp),                \
        size_t{expected_count_in_db} + size_t{expected_count_outside_db}); \
    /* Partially verify against DB manifest */                             \
    if (expected_count_in_db == 0) {                                       \
      ASSERT_EQ(GetSstSizeHelper(temp), 0);                                \
    } else {                                                               \
      ASSERT_GE(GetSstSizeHelper(temp), 1);                                \
    }                                                                      \
  }

    size_t ex_unknown_in_db = 0;
    size_t ex_hot_in_db = 0;
    size_t ex_warm_in_db = 0;
    size_t ex_cold_in_db = 0;
    size_t ex_unknown_outside_db = 0;
    size_t ex_hot_outside_db = 0;
    size_t ex_warm_outside_db = 0;
    size_t ex_cold_outside_db = 0;
#define VERIFY_SST_COUNTS()                                                  \
  {                                                                          \
    VERIFY_SST_COUNT(Temperature::kUnknown, ex_unknown_in_db,                \
                     ex_unknown_outside_db);                                 \
    VERIFY_SST_COUNT(Temperature::kHot, ex_hot_in_db, ex_hot_outside_db);    \
    VERIFY_SST_COUNT(Temperature::kWarm, ex_warm_in_db, ex_warm_outside_db); \
    VERIFY_SST_COUNT(Temperature::kCold, ex_cold_in_db, ex_cold_outside_db); \
  }

    // Create sst file, using a name recognized by FileTemperatureTestFS and
    // specified temperature
    std::string file1 = sst_files_dir_ + "9000000.sst";
    ASSERT_OK(sst_file_writer.Open(file1, Temperature::kWarm));
    for (int k = 1000; k < 1100; k++) {
      ASSERT_OK(sst_file_writer.Put(Key(k), Key(k) + "_val"));
    }
    ExternalSstFileInfo file1_info;
    Status s = sst_file_writer.Finish(&file1_info);
    ASSERT_OK(s);

    ex_warm_outside_db++;
    VERIFY_SST_COUNTS();

    ASSERT_EQ(file1_info.file_path, file1);
    ASSERT_EQ(file1_info.num_entries, 100);
    ASSERT_EQ(file1_info.smallest_key, Key(1000));
    ASSERT_EQ(file1_info.largest_key, Key(1099));

    std::vector<std::string> files;
    std::vector<std::string> files_checksums;
    std::vector<std::string> files_checksum_func_names;

    files.push_back(file1);
    IngestExternalFileOptions in_opts;
    in_opts.move_files = false;
    in_opts.snapshot_consistency = true;
    in_opts.allow_global_seqno = false;
    in_opts.allow_blocking_flush = false;
    in_opts.verify_file_checksum = false;
    in_opts.ingest_behind = (mode == "ingest_behind");
    in_opts.fail_if_not_bottommost_level = (mode == "fail_if_not");
    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = files;
    arg.options = in_opts;
    arg.files_checksums = files_checksums;
    arg.files_checksum_func_names = files_checksum_func_names;
    alternate_hint = !alternate_hint;
    if (alternate_hint) {
      // Provide correct hint (for optimal file open performance)
      arg.file_temperature = Temperature::kWarm;
    } else {
      // No hint (also works because ingestion will read the temperature
      // according to storage)
      arg.file_temperature = Temperature::kUnknown;
    }
    s = db_->IngestExternalFiles({arg});
    ASSERT_OK(s);

    // check the temperature of the file ingested (copied)
    ColumnFamilyMetaData metadata;
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_EQ(1, metadata.file_count);

    if (mode != "neither") {
      ASSERT_EQ(Temperature::kCold, metadata.levels[6].files[0].temperature);
      ex_cold_in_db++;
    } else {
      // Currently, we are only able to use last_level_temperature for ingestion
      // when using an ingestion option that guarantees ingestion to last level.
      ASSERT_EQ(Temperature::kHot, metadata.levels[6].files[0].temperature);
      ex_hot_in_db++;
    }
    VERIFY_SST_COUNTS();

    // non-bottommost file still has kHot temperature
    ASSERT_OK(Put("foo", "bar"));
    ASSERT_OK(Put("bar", "bar"));
    ASSERT_OK(Flush());
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_EQ(2, metadata.file_count);
    ASSERT_EQ(Temperature::kHot, metadata.levels[0].files[0].temperature);

    ex_hot_in_db++;
    VERIFY_SST_COUNTS();

    // reopen and check the information is persisted
    Reopen(options);
    db_->GetColumnFamilyMetaData(&metadata);
    ASSERT_EQ(2, metadata.file_count);
    ASSERT_EQ(Temperature::kHot, metadata.levels[0].files[0].temperature);
    if (mode != "neither") {
      ASSERT_EQ(Temperature::kCold, metadata.levels[6].files[0].temperature);
    } else {
      ASSERT_EQ(Temperature::kHot, metadata.levels[6].files[0].temperature);
    }

    // (no change)
    VERIFY_SST_COUNTS();

    // check invalid temperature with DB property. Not sure why the original
    // author is testing this case, but perhaps so that downgrading DB with
    // new GetProperty code using a new Temperature will report something
    // reasonable and not an error.
    std::string prop;
    ASSERT_TRUE(dbfull()->GetProperty(
        DB::Properties::kLiveSstFilesSizeAtTemperature + std::to_string(22),
        &prop));
    ASSERT_EQ(std::atoi(prop.c_str()), 0);
#undef VERIFY_SST_COUNT
  }
}

// This tests an internal user's exact usage and expectation of the
// IngestExternalFiles APIs to bulk load and replace files.
TEST_F(ExternalSSTFileBasicTest,
       AtomicReplaceColumnFamilyWithIngestedVersionKey) {
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
  options.num_levels = 7;
  options.disallow_memtable_writes = false;

  DestroyAndReopen(options);
  SstFileWriter sst_file_writer(EnvOptions(), options);
  std::string data_file_original = sst_files_dir_ + "data_original";
  ASSERT_OK(sst_file_writer.Open(data_file_original));
  ASSERT_OK(sst_file_writer.Put("ukey1", "uval1_orig"));
  ASSERT_OK(sst_file_writer.Put("ukey2", "uval2_orig"));
  ASSERT_OK(sst_file_writer.Finish());
  ASSERT_OK(db_->IngestExternalFile(db_->DefaultColumnFamily(),
                                    {data_file_original},
                                    IngestExternalFileOptions()));

  ASSERT_OK(Put("data_version", "v_original"));
  ASSERT_OK(Flush());
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "data_version", &value));
  ASSERT_EQ(value, "v_original");
  ASSERT_OK(db_->Get(ReadOptions(), "ukey1", &value));
  ASSERT_EQ(value, "uval1_orig");
  ASSERT_OK(db_->Get(ReadOptions(), "ukey2", &value));
  ASSERT_EQ(value, "uval2_orig");
  // Set up a 1) data version key file on L0, and 2) a user data file on L6
  // to test the initial transitioning to use `atomic_replace_range`.
  ASSERT_EQ("1,0,0,0,0,0,1", FilesPerLevel());

  // Test multiple cycles of replacing by atomically ingest a data file and a
  // version key file while replace the whole range in the column family.
  for (int i = 0; i < 10; i++) {
    std::string version_file_path =
        sst_files_dir_ + "version" + std::to_string(i);
    ASSERT_OK(sst_file_writer.Open(version_file_path));
    ASSERT_OK(sst_file_writer.Put("data_version", "v" + std::to_string(i)));
    ASSERT_OK(sst_file_writer.Finish());

    std::string file_path = sst_files_dir_ + std::to_string(i);
    ASSERT_OK(sst_file_writer.Open(file_path));
    ASSERT_OK(sst_file_writer.Put("ukey1", "uval1" + std::to_string(i)));
    ASSERT_OK(sst_file_writer.Put("ukey2", "uval2" + std::to_string(i)));
    ASSERT_OK(sst_file_writer.Finish());

    IngestExternalFileArg arg;
    arg.column_family = db_->DefaultColumnFamily();
    arg.external_files = {version_file_path, file_path};
    arg.atomic_replace_range = {{nullptr, nullptr}};
    // Test both fail_if_not_bottomost_level: true and false
    arg.options.fail_if_not_bottommost_level = i % 2 == 0;
    arg.options.snapshot_consistency = false;
    // Ingest 1) a new data version file and 2) a new user data file while erase
    // the whole column family
    Status s = db_->IngestExternalFiles({arg});
    ASSERT_OK(s);

    // Check ingestion result and the expected LSM shape:
    // Two files on L6, 1) a data version file 2) a user data file.
    ASSERT_OK(db_->Get(ReadOptions(), "ukey1", &value));
    ASSERT_EQ(value, "uval1" + std::to_string(i));
    ASSERT_OK(db_->Get(ReadOptions(), "ukey2", &value));
    ASSERT_EQ(value, "uval2" + std::to_string(i));
    ASSERT_OK(db_->Get(ReadOptions(), "data_version", &value));
    ASSERT_EQ(value, "v" + std::to_string(i));
    ASSERT_EQ("0,0,0,0,0,0,2", FilesPerLevel());
  }

  Close();
}

TEST_F(ExternalSSTFileBasicTest, FailIfNotBottommostLevelAndDisallowMemtable) {
  for (bool disallow_memtable : {false, true}) {
    Options options = GetDefaultOptions();

    // First test with universal compaction
    options.create_if_missing = true;
    options.compaction_style = CompactionStyle::kCompactionStyleUniversal;
    DestroyAndReopen(options);

    // And a CF potentially disallowing memtable write
    options.disallow_memtable_writes = disallow_memtable;
    CreateColumnFamilies({"cf0"}, options);
    ASSERT_EQ(db_->GetOptions(handles_[0]).disallow_memtable_writes,
              disallow_memtable);

    // Ingest with snapshot consistency
    std::string file_path = sst_files_dir_ + std::to_string(1);
    std::string file_path2 = sst_files_dir_ + std::to_string(2);
    SstFileWriter sfw(EnvOptions(), options);

    ASSERT_OK(sfw.Open(file_path));
    ASSERT_OK(sfw.Put("b", "0"));
    ASSERT_OK(sfw.Finish());

    {
      const Snapshot* snapshot = db_->GetSnapshot();
      ManagedSnapshot snapshot_guard(db_.get(), snapshot);
      IngestExternalFileOptions ifo;
      ifo.fail_if_not_bottommost_level = true;
      ifo.snapshot_consistency = true;
      ASSERT_OK(db_->IngestExternalFile(handles_[0], {file_path}, ifo));
    }
    ASSERT_EQ(Get(0, "b"), "0");

    // Test level compaction
    options.compaction_style = CompactionStyle::kCompactionStyleLevel;
    options.num_levels = 2;
    CreateColumnFamilies({"cf1"}, options);
    ASSERT_EQ(db_->GetOptions(handles_[1]).disallow_memtable_writes,
              disallow_memtable);

    if (!disallow_memtable) {
      ASSERT_OK(Put(1, "a", "1"));
      ASSERT_OK(Put(1, "c", "3"));
      ASSERT_OK(Flush(1));

      ASSERT_OK(Put(1, "b", "2"));
      ASSERT_OK(Put(1, "d", "4"));
      ASSERT_OK(Flush(1));
    } else {
      // Memtable write disallowed
      EXPECT_EQ(Put(1, "a", "1").code(), Status::Code::kInvalidArgument);

      // Use ingestion to get to the same state as above
      ASSERT_OK(sfw.Open(file_path2));
      ASSERT_OK(sfw.Put("a", "1"));
      ASSERT_OK(sfw.Put("c", "3"));
      ASSERT_OK(sfw.Finish());
      ASSERT_OK(db_->IngestExternalFile(handles_[1], {file_path2}, {}));

      ASSERT_OK(sfw.Open(file_path2));
      ASSERT_OK(sfw.Put("b", "2"));
      ASSERT_OK(sfw.Put("d", "4"));
      ASSERT_OK(sfw.Finish());
      ASSERT_OK(db_->IngestExternalFile(handles_[1], {file_path2}, {}));
    }
    ASSERT_EQ(Get(1, "a"), "1");
    ASSERT_EQ(Get(1, "b"), "2");
    ASSERT_EQ(Get(1, "c"), "3");
    ASSERT_EQ(Get(1, "d"), "4");

    {
      // Test fail_if_not_bottommost_level, which fails if there's any overlap
      // anywhere, even with snapshot_consistency=false
      IngestExternalFileOptions ifo;
      ASSERT_FALSE(ifo.fail_if_not_bottommost_level);
      ifo.fail_if_not_bottommost_level = true;
      ifo.snapshot_consistency = false;
      // Fails with overlap on earlier level
      Status s = db_->IngestExternalFile(handles_[1], {file_path}, ifo);
      ASSERT_EQ(s.code(), Status::Code::kTryAgain);

      CompactRangeOptions cro;
      cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      ASSERT_OK(db_->CompactRange(cro, handles_[1], nullptr, nullptr));

      // Fails with overlap on last level
      s = db_->IngestExternalFile(handles_[1], {file_path}, ifo);
      ASSERT_EQ(s.code(), Status::Code::kTryAgain);

      // No change to data
      ASSERT_EQ(Get(1, "a"), "1");
      ASSERT_EQ(Get(1, "b"), "2");
      ASSERT_EQ(Get(1, "c"), "3");
      ASSERT_EQ(Get(1, "d"), "4");
    }

    if (!disallow_memtable) {
      // Test allow_blocking_flush=false (fail because of memtable overlap)
      IngestExternalFileOptions ifo;
      ASSERT_TRUE(ifo.allow_blocking_flush);
      ifo.allow_blocking_flush = false;
      ASSERT_OK(Put(1, "b", "42"));
      Status s = db_->IngestExternalFile(handles_[1], {file_path}, ifo);
      ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

      ASSERT_EQ(Get(1, "a"), "1");
      ASSERT_EQ(Get(1, "b"), "42");
      ASSERT_EQ(Get(1, "c"), "3");
      ASSERT_EQ(Get(1, "d"), "4");

      // Revert state
      ASSERT_OK(Put(1, "b", "2"));
      ASSERT_OK(Flush(1));
    }

    {
      // Test atomic_replace_range
      IngestExternalFileArg arg;
      arg.column_family = handles_[1];
      arg.external_files = {file_path};
      arg.atomic_replace_range = {{"a", "zzz"}};

      // start with some failure cases
      // TODO: support snapshot consistency with tombstone file
      ASSERT_TRUE(arg.options.snapshot_consistency);
      Status s = db_->IngestExternalFiles({arg});
      ASSERT_EQ(s.code(), Status::Code::kNotSupported);

      ASSERT_EQ(Get(1, "a"), "1");
      ASSERT_EQ(Get(1, "b"), "2");
      ASSERT_EQ(Get(1, "c"), "3");
      ASSERT_EQ(Get(1, "d"), "4");

      arg.options.snapshot_consistency = false;
      // Can usually be used with atomic_replace_range and
      // snapshot_consistency=false, except it requires no input overlap
      arg.options.fail_if_not_bottommost_level = true;

      // one-sided ranges not yet supported
      arg.atomic_replace_range = {{{}, "zzz"}};
      s = db_->IngestExternalFiles({arg});
      ASSERT_EQ(s.code(), Status::Code::kNotSupported);

      arg.atomic_replace_range = {{"a", {}}};
      s = db_->IngestExternalFiles({arg});
      ASSERT_EQ(s.code(), Status::Code::kNotSupported);

      // rejected because doesn't cover ingested file
      arg.atomic_replace_range = {{"x", "z"}};
      s = db_->IngestExternalFiles({arg});
      ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

      // rejected because of partial file overlap
      arg.atomic_replace_range = {{"a", "c"}};
      s = db_->IngestExternalFiles({arg});
      ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

      if (!disallow_memtable) {
        // memtable overlap with replace range
        ASSERT_OK(Put(1, "e", "5"));
        arg.options.allow_blocking_flush = false;

        // rejected because of memtable overlap
        arg.atomic_replace_range = {{"a", "z"}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // rejected because of memtable overlap
        arg.atomic_replace_range = {{nullptr, nullptr}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // The upper bound is exclusive, so the memtable key "e" does not
        // overlap the replacement range.
        arg.atomic_replace_range = {{"a", "e"}};
        ASSERT_OK(db_->IngestExternalFiles({arg}));

        ASSERT_EQ(Get(1, "e"), "5");
      } else {
        // rejected because of partial file overlap
        arg.atomic_replace_range = {{"b", "z"}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // no memtable complications
        arg.atomic_replace_range = {{"a", "z"}};
        ASSERT_OK(db_->IngestExternalFiles({arg}));

        ASSERT_EQ(Get(1, "e"), "NOT_FOUND");
      }
      ASSERT_EQ(Get(1, "a"), "NOT_FOUND");
      ASSERT_EQ(Get(1, "b"), "0");
      ASSERT_EQ(Get(1, "c"), "NOT_FOUND");
      ASSERT_EQ(Get(1, "d"), "NOT_FOUND");

      // The single ingested file replaced everything (except perhaps memtable)
      std::vector<LiveFileMetaData> live_files;
      db_->GetLiveFilesMetaData(&live_files);
      // One file in each CF
      ASSERT_EQ(live_files.size(), 2);

      ASSERT_OK(sfw.Open(file_path));
      ASSERT_OK(sfw.Put("f", "6"));
      ASSERT_OK(sfw.Finish());

      // Another file
      ASSERT_OK(sfw.Open(file_path2));
      ASSERT_OK(sfw.Put("f", "7"));
      ASSERT_OK(sfw.Put("g", "8"));
      ASSERT_OK(sfw.Finish());

      if (!disallow_memtable) {
        // rejected because of memtable overlap with range
        arg.atomic_replace_range = {{"e", "z"}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // allow blocking flush of "e" (which is then replaced), and the file
        // with just "b" is not replaced
        arg.options.allow_blocking_flush = true;
        ASSERT_OK(db_->IngestExternalFiles({arg}));

        ASSERT_EQ(Get(1, "b"), "0");
        ASSERT_EQ(Get(1, "e"), "NOT_FOUND");
        ASSERT_EQ(Get(1, "f"), "6");
        ASSERT_EQ(Get(1, "g"), "NOT_FOUND");

        // memtable overlap with replace range
        ASSERT_OK(Put(1, "e", "5"));
        arg.options.allow_blocking_flush = false;
        arg.external_files = {file_path2};

        // rejected because of memtable overlap
        arg.atomic_replace_range = {{nullptr, nullptr}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // Replace everything, including with memtable flush
        arg.options.allow_blocking_flush = true;
        ASSERT_OK(db_->IngestExternalFiles({arg}));

        ASSERT_EQ(Get(1, "b"), "NOT_FOUND");
        ASSERT_EQ(Get(1, "e"), "NOT_FOUND");
        ASSERT_EQ(Get(1, "f"), "7");
        ASSERT_EQ(Get(1, "g"), "8");
      } else {
        arg.external_files = {file_path2, file_path};

        // rejected because of overlap in files to ingest with fail_if_ = true
        arg.atomic_replace_range = {{"e", "z"}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kTryAgain);

        arg.options.fail_if_not_bottommost_level = false;

        // rejected because range doesn't cover ingested files
        // FIXME: upper bound should be exclusive "g" instead
        arg.atomic_replace_range = {{"e", "f2"}};
        s = db_->IngestExternalFiles({arg});
        ASSERT_EQ(s.code(), Status::Code::kInvalidArgument);

        // Loaded into different levels, and the file with just "b" is not
        // replaced
        arg.atomic_replace_range = {{"e", "z"}};
        ASSERT_OK(db_->IngestExternalFiles({arg}));

        ASSERT_EQ(Get(1, "b"), "0");
        ASSERT_EQ(Get(1, "f"), "6");  // earlier file listed later to ingest
        ASSERT_EQ(Get(1, "g"), "8");
      }
    }
  }
}

TEST_F(ExternalSSTFileBasicTest, VerifyChecksum) {
  const std::string kPutVal = "put_val";
  const std::string kIngestedVal = "ingested_val";

  ASSERT_OK(Put("k", kPutVal, WriteOptions()));
  ASSERT_OK(Flush());

  std::string external_file = sst_files_dir_ + "/file_to_ingest.sst";
  {
    SstFileWriter sst_file_writer{EnvOptions(), CurrentOptions()};

    ASSERT_OK(sst_file_writer.Open(external_file));
    ASSERT_OK(sst_file_writer.Put("k", kIngestedVal));
    ASSERT_OK(sst_file_writer.Finish());
  }

  ASSERT_OK(db_->IngestExternalFile(db_->DefaultColumnFamily(), {external_file},
                                    IngestExternalFileOptions()));

  ASSERT_OK(db_->VerifyChecksum());
}

TEST_F(ExternalSSTFileBasicTest, VerifySstUniqueId) {
  const std::string kPutVal = "put_val";
  const std::string kIngestedVal = "ingested_val";

  ASSERT_OK(Put("k", kPutVal, WriteOptions()));
  ASSERT_OK(Flush());

  std::string external_file = sst_files_dir_ + "/file_to_ingest.sst";
  {
    SstFileWriter sst_file_writer{EnvOptions(), CurrentOptions()};

    ASSERT_OK(sst_file_writer.Open(external_file));
    ASSERT_OK(sst_file_writer.Put("k", kIngestedVal));
    ASSERT_OK(sst_file_writer.Finish());
  }

  ASSERT_OK(db_->IngestExternalFile(db_->DefaultColumnFamily(), {external_file},
                                    IngestExternalFileOptions()));

  // Test ingest file without session_id and db_id (for example generated by an
  // older version of sst_writer)
  SyncPoint::GetInstance()->SetCallBack(
      "PropertyBlockBuilder::AddTableProperty:Start", [&](void* props_vs) {
        auto props = static_cast<TableProperties*>(props_vs);
        // update table property session_id to a different one
        props->db_session_id = "";
        props->db_id = "";
      });
  std::atomic_int skipped = 0;
  std::atomic_int passed = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Open::SkippedVerifyUniqueId",
      [&](void* /*arg*/) { skipped++; });
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::Open::PassedVerifyUniqueId",
      [&](void* /*arg*/) { passed++; });
  SyncPoint::GetInstance()->EnableProcessing();

  auto options = CurrentOptions();
  ASSERT_TRUE(options.verify_sst_unique_id_in_manifest);
  Reopen(options);
  ASSERT_EQ(skipped, 0);
  ASSERT_EQ(passed, 2);  // one flushed + one ingested

  external_file = sst_files_dir_ + "/file_to_ingest2.sst";
  {
    SstFileWriter sst_file_writer{EnvOptions(), CurrentOptions()};

    ASSERT_OK(sst_file_writer.Open(external_file));
    ASSERT_OK(sst_file_writer.Put("k", kIngestedVal));
    ASSERT_OK(sst_file_writer.Finish());
  }

  ASSERT_OK(db_->IngestExternalFile(db_->DefaultColumnFamily(), {external_file},
                                    IngestExternalFileOptions()));

  // Two table file opens skipping verification:
  // * ExternalSstFileIngestionJob::GetIngestedFileInfo
  // * TableCache::GetTableReader
  ASSERT_EQ(skipped, 2);
  ASSERT_EQ(passed, 2);

  // Check same after re-open (except no GetIngestedFileInfo)
  skipped = 0;
  passed = 0;
  Reopen(options);
  ASSERT_EQ(skipped, 1);
  ASSERT_EQ(passed, 2);
}

TEST_F(ExternalSSTFileBasicTest, StableSnapshotWhileLoggingToManifest) {
  const std::string kPutVal = "put_val";
  const std::string kIngestedVal = "ingested_val";

  ASSERT_OK(Put("k", kPutVal, WriteOptions()));
  ASSERT_OK(Flush());

  std::string external_file = sst_files_dir_ + "/file_to_ingest.sst";
  {
    SstFileWriter sst_file_writer{EnvOptions(), CurrentOptions()};
    ASSERT_OK(sst_file_writer.Open(external_file));
    ASSERT_OK(sst_file_writer.Put("k", kIngestedVal));
    ASSERT_OK(sst_file_writer.Finish());
  }

  const Snapshot* snapshot = nullptr;
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void* /* arg */) {
        // prevent background compaction job to call this callback
        ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
        snapshot = db_->GetSnapshot();
        ReadOptions read_opts;
        read_opts.snapshot = snapshot;
        std::string value;
        ASSERT_OK(db_->Get(read_opts, "k", &value));
        ASSERT_EQ(kPutVal, value);
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(db_->IngestExternalFile(db_->DefaultColumnFamily(), {external_file},
                                    IngestExternalFileOptions()));
  auto ingested_file_seqno = db_->GetLatestSequenceNumber();
  ASSERT_NE(nullptr, snapshot);
  // snapshot is taken before SST ingestion is done
  ASSERT_EQ(ingested_file_seqno, snapshot->GetSequenceNumber() + 1);

  ReadOptions read_opts;
  read_opts.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db_->Get(read_opts, "k", &value));
  ASSERT_EQ(kPutVal, value);
  db_->ReleaseSnapshot(snapshot);

  // After reopen, sequence number should be up current such that
  // ingested value is read
  Reopen(CurrentOptions());
  ASSERT_OK(db_->Get(ReadOptions(), "k", &value));
  ASSERT_EQ(kIngestedVal, value);

  // New write should get higher seqno compared to ingested file
  ASSERT_OK(Put("k", kPutVal, WriteOptions()));
  ASSERT_EQ(db_->GetLatestSequenceNumber(), ingested_file_seqno + 1);
}

TEST_F(ExternalSSTFileBasicTest, ConcurrentIngestionAndDropColumnFamily) {
  int kNumCFs = 10;
  Options options = CurrentOptions();
  CreateColumnFamilies({"cf_0", "cf_1", "cf_2", "cf_3", "cf_4", "cf_5", "cf_6",
                        "cf_7", "cf_8", "cf_9"},
                       options);

  IngestExternalFileArg ingest_arg;
  IngestExternalFileOptions ifo;
  std::string external_file = sst_files_dir_ + "/file_to_ingest.sst";
  SstFileWriter sst_file_writer{EnvOptions(), CurrentOptions()};
  ASSERT_OK(sst_file_writer.Open(external_file));
  ASSERT_OK(sst_file_writer.Put("key", "value"));
  ASSERT_OK(sst_file_writer.Finish());
  ifo.move_files = false;
  ingest_arg.external_files = {external_file};
  ingest_arg.options = ifo;

  std::vector<std::thread> threads;
  threads.reserve(2 * kNumCFs);
  std::atomic<int> success_ingestion_count = 0;
  std::atomic<int> failed_ingestion_count = 0;
  for (int i = 0; i < kNumCFs; i++) {
    threads.emplace_back(
        [this, i]() { ASSERT_OK(db_->DropColumnFamily(handles_[i])); });
    threads.emplace_back([this, i, ingest_arg, &success_ingestion_count,
                          &failed_ingestion_count]() {
      IngestExternalFileArg arg_copy = ingest_arg;
      arg_copy.column_family = handles_[i];
      Status s = db_->IngestExternalFiles({arg_copy});
      ReadOptions ropts;
      std::string value;
      if (s.ok()) {
        ASSERT_OK(db_->Get(ropts, handles_[i], "key", &value));
        ASSERT_EQ("value", value);
        success_ingestion_count.fetch_add(1);
      } else {
        ASSERT_TRUE(db_->Get(ropts, handles_[i], "key", &value).IsNotFound());
        failed_ingestion_count.fetch_add(1);
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  ASSERT_EQ(kNumCFs, success_ingestion_count + failed_ingestion_count);
  Close();
}

INSTANTIATE_TEST_CASE_P(ExternalSSTFileBasicTest, ExternalSSTFileBasicTest,
                        testing::Bool());

namespace {

struct DiscardFileState {
  uint64_t size = 0;
  bool synced = false;
  bool closed = false;
};

class CountingDiscardWritableFile : public FSWritableFile {
 public:
  explicit CountingDiscardWritableFile(
      const std::shared_ptr<DiscardFileState>& state)
      : state_(state) {}

  using FSWritableFile::Append;
  IOStatus Append(const Slice& data, const IOOptions& /*options*/,
                  IODebugContext* /*dbg*/) override {
    state_->size += data.size();
    return IOStatus::OK();
  }

  IOStatus Close(const IOOptions& /*options*/,
                 IODebugContext* /*dbg*/) override {
    state_->closed = true;
    return IOStatus::OK();
  }

  IOStatus Flush(const IOOptions& /*options*/,
                 IODebugContext* /*dbg*/) override {
    return IOStatus::OK();
  }

  IOStatus Sync(const IOOptions& /*options*/,
                IODebugContext* /*dbg*/) override {
    state_->synced = true;
    return IOStatus::OK();
  }

  uint64_t GetFileSize(const IOOptions& /*options*/,
                       IODebugContext* /*dbg*/) override {
    return state_->size;
  }

 private:
  std::shared_ptr<DiscardFileState> state_;
};

class CountingDiscardFileSystem : public FileSystemWrapper {
 public:
  explicit CountingDiscardFileSystem(const std::shared_ptr<FileSystem>& base)
      : FileSystemWrapper(base) {}

  const char* Name() const override { return "CountingDiscardFileSystem"; }

  IOStatus NewWritableFile(const std::string& /*fname*/,
                           const FileOptions& /*file_options*/,
                           std::unique_ptr<FSWritableFile>* result,
                           IODebugContext* /*dbg*/) override {
    last_file_state_ = std::make_shared<DiscardFileState>();
    result->reset(new CountingDiscardWritableFile(last_file_state_));
    return IOStatus::OK();
  }

  std::shared_ptr<DiscardFileState> GetLastFileState() const {
    return last_file_state_;
  }

 private:
  std::shared_ptr<DiscardFileState> last_file_state_;
};

}  // namespace

// Uses anonymous mmap (lazy-zeroed) so the large input itself doesn't consume
// physical memory. Table construction still needs substantial working memory,
// so the test retains the big-memory guard.
TEST_F(ExternalSSTFileBasicTest, LargeSizeSstFileWriter) {
  if (!test::HasBigMem()) {
    ROCKSDB_GTEST_BYPASS("insufficient memory for reliable continuous testing");
    return;
  }

  constexpr size_t kMaxKeySize =
      size_t{std::numeric_limits<uint32_t>::max()} - 8;
  constexpr size_t kMaxValueSize = size_t{std::numeric_limits<uint32_t>::max()};

  // Exercise the real table builder and SstFileWriter lifecycle without
  // materializing their multi-gigabyte output in the shared test tmpfs. This
  // test validates size boundaries, not the contents of the generated SST.
  auto discard_fs =
      std::make_shared<CountingDiscardFileSystem>(env_->GetFileSystem());
  std::unique_ptr<Env> discard_env(new CompositeEnvWrapper(env_, discard_fs));

  // --- Large key ---
  {
    Options options = CurrentOptions();
    options.env = discard_env.get();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    const std::string file_path = dbname_ + "/large_key.sst";
    ASSERT_OK(sst_file_writer.Open(file_path));

    MemMapping mm = MemMapping::AllocateLazyZeroed(kMaxKeySize + 1);
    ASSERT_NE(nullptr, mm.Get());

    // A key one byte over the limit should be rejected
    ASSERT_TRUE(sst_file_writer.Put(mm.AsSlice(), "val").IsInvalidArgument());

    // A key at the limit should be accepted
    ASSERT_OK(
        sst_file_writer.Put(Slice(mm.AsSlice().data(), kMaxKeySize), "val"));
    ExternalSstFileInfo file_info;
    ASSERT_OK(sst_file_writer.Finish(&file_info));

    const auto file_state = discard_fs->GetLastFileState();
    ASSERT_NE(nullptr, file_state);
    EXPECT_EQ(file_info.file_size, file_state->size);
    EXPECT_TRUE(file_state->synced);
    EXPECT_TRUE(file_state->closed);
    EXPECT_TRUE(env_->FileExists(file_path).IsNotFound());
  }

  // --- Large value ---
  {
    Options options = CurrentOptions();
    options.env = discard_env.get();
    SstFileWriter sst_file_writer(EnvOptions(), options);
    const std::string file_path = dbname_ + "/large_value.sst";
    ASSERT_OK(sst_file_writer.Open(file_path));

    MemMapping mm = MemMapping::AllocateLazyZeroed(kMaxValueSize + 1);
    ASSERT_NE(nullptr, mm.Get());

    // A value one byte over the limit should be rejected
    ASSERT_TRUE(sst_file_writer.Put("key", mm.AsSlice()).IsInvalidArgument());

    // A value at the limit should be accepted
    ASSERT_OK(
        sst_file_writer.Put("key", Slice(mm.AsSlice().data(), kMaxValueSize)));
    ExternalSstFileInfo file_info;
    ASSERT_OK(sst_file_writer.Finish(&file_info));

    const auto file_state = discard_fs->GetLastFileState();
    ASSERT_NE(nullptr, file_state);
    EXPECT_EQ(file_info.file_size, file_state->size);
    EXPECT_TRUE(file_state->synced);
    EXPECT_TRUE(file_state->closed);
    EXPECT_TRUE(env_->FileExists(file_path).IsNotFound());
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
