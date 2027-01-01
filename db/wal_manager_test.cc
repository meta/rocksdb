//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/wal_manager.h"

#include <algorithm>
#include <map>
#include <string>
#include <vector>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/log_writer.h"
#include "db/version_set.h"
#include "env/mock_env.h"
#include "file/writable_file_writer.h"
#include "rocksdb/cache.h"
#include "rocksdb/file_system.h"
#include "rocksdb/write_batch.h"
#include "rocksdb/write_buffer_manager.h"
#include "table/mock_table.h"
#include "test_util/mock_time_env.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {

// TODO(icanadi) mock out VersionSet
// TODO(icanadi) move other WalManager-specific tests from db_test here
class WalManagerTest : public testing::Test {
 public:
  WalManagerTest()
      : dbname_(test::PerThreadDBPath("wal_manager_test")),
        db_options_(),
        table_cache_(NewLRUCache(50000, 16)),
        write_buffer_manager_(db_options_.db_write_buffer_size),
        current_log_number_(0) {
    env_.reset(MockEnv::Create(Env::Default()));
    EXPECT_OK(DestroyDB(dbname_, Options()));
  }

  void Init(SystemClock* clock_override) {
    ASSERT_OK(env_->CreateDirIfMissing(dbname_));
    ASSERT_OK(env_->CreateDirIfMissing(ArchivalDirectory(dbname_)));
    db_options_.db_paths.emplace_back(dbname_,
                                      std::numeric_limits<uint64_t>::max());
    db_options_.wal_dir = dbname_;
    db_options_.env = env_.get();
    db_options_.fs = env_->GetFileSystem();
    if (clock_override == nullptr) {
      db_options_.clock = env_->GetSystemClock().get();
    } else {
      db_options_.clock = clock_override;
    }

    versions_.reset(new VersionSet(
        dbname_, &db_options_, MutableDBOptions{}, env_options_,
        table_cache_.get(), &write_buffer_manager_, &write_controller_,
        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
        /*db_id=*/"", /*db_session_id=*/"", /*daily_offpeak_time_utc=*/"",
        /*error_handler=*/nullptr, /*read_only=*/false));

    wal_manager_.reset(
        new WalManager(db_options_, env_options_, nullptr /*IOTracer*/));
  }

  void Reopen() {
    wal_manager_.reset(
        new WalManager(db_options_, env_options_, nullptr /*IOTracer*/));
  }

  // NOT thread safe
  void Put(const std::string& key, const std::string& value) {
    assert(current_log_writer_.get() != nullptr);
    uint64_t seq = versions_->LastSequence() + 1;
    WriteBatch batch;
    ASSERT_OK(batch.Put(key, value));
    WriteBatchInternal::SetSequence(&batch, seq);
    ASSERT_OK(current_log_writer_->AddRecord(
        WriteOptions(), WriteBatchInternal::Contents(&batch)));
    versions_->SetLastAllocatedSequence(seq);
    versions_->SetLastPublishedSequence(seq);
    versions_->SetLastSequence(seq);
  }

  // NOT thread safe
  void RollTheLog(bool /*archived*/) {
    current_log_number_++;
    std::string fname = ArchivedLogFileName(dbname_, current_log_number_);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    ASSERT_OK(WritableFileWriter::Create(fs, fname, env_options_, &file_writer,
                                         nullptr));
    current_log_writer_.reset(
        new log::Writer(std::move(file_writer), 0, false));
  }

  void CreateArchiveLogs(int num_logs, int entries_per_log) {
    for (int i = 1; i <= num_logs; ++i) {
      RollTheLog(true);
      for (int k = 0; k < entries_per_log; ++k) {
        Put(std::to_string(k), std::string(1024, 'a'));
      }
    }
  }

  std::unique_ptr<WalIterator> OpenWalIter(const SequenceNumber seq) {
    std::unique_ptr<WalIterator> iter;
    Status status = wal_manager_->GetUpdatesSince(
        seq, &iter, WalIterator::ReadOptions(), versions_.get());
    EXPECT_OK(status);
    return iter;
  }

  std::unique_ptr<MockEnv> env_;
  std::string dbname_;
  ImmutableDBOptions db_options_;
  WriteController write_controller_;
  EnvOptions env_options_;
  std::shared_ptr<Cache> table_cache_;
  WriteBufferManager write_buffer_manager_;
  std::unique_ptr<VersionSet> versions_;
  std::unique_ptr<WalManager> wal_manager_;

  std::unique_ptr<log::Writer> current_log_writer_;
  uint64_t current_log_number_;
};

TEST_F(WalManagerTest, ReadFirstRecordCache) {
  Init(nullptr /* clock_override */);
  std::string path = dbname_ + "/000001.log";
  std::unique_ptr<FSWritableFile> file;
  ASSERT_OK(env_->GetFileSystem()->NewWritableFile(path, FileOptions(), &file,
                                                   nullptr));

  SequenceNumber s;
  ASSERT_OK(wal_manager_->TEST_ReadFirstLine(path, 1 /* number */, &s));
  ASSERT_EQ(s, 0U);

  ASSERT_OK(
      wal_manager_->TEST_ReadFirstRecord(kAliveLogFile, 1 /* number */, &s));
  ASSERT_EQ(s, 0U);

  std::unique_ptr<WritableFileWriter> file_writer(
      new WritableFileWriter(std::move(file), path, FileOptions()));
  log::Writer writer(std::move(file_writer), 1,
                     db_options_.recycle_log_file_num > 0);
  WriteBatch batch;
  ASSERT_OK(batch.Put("foo", "bar"));
  WriteBatchInternal::SetSequence(&batch, 10);
  ASSERT_OK(
      writer.AddRecord(WriteOptions(), WriteBatchInternal::Contents(&batch)));

  // TODO(icanadi) move SpecialEnv outside of db_test, so we can reuse it here.
  // Waiting for lei to finish with db_test
  // env_->count_sequential_reads_ = true;
  // sequential_read_counter_ sanity test
  // ASSERT_EQ(env_->sequential_read_counter_.Read(), 0);

  ASSERT_OK(wal_manager_->TEST_ReadFirstRecord(kAliveLogFile, 1, &s));
  ASSERT_EQ(s, 10U);
  // did a read
  // TODO(icanadi) move SpecialEnv outside of db_test, so we can reuse it here
  // ASSERT_EQ(env_->sequential_read_counter_.Read(), 1);

  ASSERT_OK(wal_manager_->TEST_ReadFirstRecord(kAliveLogFile, 1, &s));
  ASSERT_EQ(s, 10U);
  // no new reads since the value is cached
  // TODO(icanadi) move SpecialEnv outside of db_test, so we can reuse it here
  // ASSERT_EQ(env_->sequential_read_counter_.Read(), 1);
}

namespace {
uint64_t GetLogDirSize(const std::string& dir_path, Env* env) {
  uint64_t dir_size = 0;
  std::vector<std::string> files;
  EXPECT_OK(env->GetChildren(dir_path, &files));
  const std::string dir_path_prefix = dir_path + "/";
  for (auto& f : files) {
    uint64_t number;
    FileType type;
    if (ParseFileName(f, &number, &type) && type == kWalFile) {
      std::string const file_path = dir_path_prefix + f;
      uint64_t file_size;
      EXPECT_OK(env->GetFileSize(file_path, &file_size));
      dir_size += file_size;
    }
  }
  return dir_size;
}
std::vector<std::uint64_t> ListSpecificFiles(
    Env* env, const std::string& path, const FileType expected_file_type) {
  std::vector<std::string> files;
  std::vector<uint64_t> file_numbers;
  uint64_t number;
  FileType type;
  EXPECT_OK(env->GetChildren(path, &files));
  for (size_t i = 0; i < files.size(); ++i) {
    if (ParseFileName(files[i], &number, &type)) {
      if (type == expected_file_type) {
        file_numbers.push_back(number);
      }
    }
  }
  return file_numbers;
}

int CountRecords(WalIterator* iter) {
  int count = 0;
  SequenceNumber lastSequence = 0;
  BatchResult res;
  while (iter->Valid()) {
    res = iter->GetBatch();
    EXPECT_TRUE(res.sequence > lastSequence);
    ++count;
    lastSequence = res.sequence;
    EXPECT_OK(iter->status());
    iter->Next();
  }
  EXPECT_OK(iter->status());
  return count;
}
}  // anonymous namespace

TEST_F(WalManagerTest, WALArchivalSizeLimit) {
  db_options_.WAL_ttl_seconds = 0;
  db_options_.WAL_size_limit_MB = 1000;
  Init(nullptr /* clock_override */);

  // TEST : Create WalManager with huge size limit and no ttl.
  // Create some archived files and call PurgeObsoleteWALFiles().
  // Count the archived log files that survived.
  // Assert that all of them did.
  // Change size limit. Re-open WalManager.
  // Assert that archive is not greater than WAL_size_limit_MB after
  // PurgeObsoleteWALFiles()
  // Set ttl and time_to_check_ to small values. Re-open db.
  // Assert that there are no archived logs left.

  std::string archive_dir = ArchivalDirectory(dbname_);
  CreateArchiveLogs(20, 5000);

  std::vector<std::uint64_t> log_files =
      ListSpecificFiles(env_.get(), archive_dir, kWalFile);
  ASSERT_EQ(log_files.size(), 20U);

  db_options_.WAL_size_limit_MB = 8;
  Reopen();
  wal_manager_->PurgeObsoleteWALFiles();

  uint64_t archive_size = GetLogDirSize(archive_dir, env_.get());
  ASSERT_TRUE(archive_size <= db_options_.WAL_size_limit_MB * 1024 * 1024);

  db_options_.WAL_ttl_seconds = 1;
  env_->SleepForMicroseconds(2 * 1000 * 1000);
  Reopen();
  wal_manager_->PurgeObsoleteWALFiles();

  log_files = ListSpecificFiles(env_.get(), archive_dir, kWalFile);
  ASSERT_TRUE(log_files.empty());
}

TEST_F(WalManagerTest, WALArchivalSizeLimitPreservesHistory) {
  db_options_.WAL_size_limit_MB = 1;
  Init(nullptr /* clock_override */);

  // Only one copy of the largest WAL fits, but all four WALs fit together.
  RollTheLog(true);
  Put("key", std::string(600 * 1024, 'a'));
  CreateArchiveLogs(3, 1);
  ASSERT_LT(GetLogDirSize(ArchivalDirectory(dbname_), env_.get()),
            1024 * 1024U);

  wal_manager_->PurgeObsoleteWALFiles();

  auto iter = OpenWalIter(1);
  ASSERT_EQ(4, CountRecords(iter.get()));
}

TEST_F(WalManagerTest, WALArchivalSizeLimitDeletesOldestFirst) {
  constexpr size_t kMiB = 1024 * 1024;
  db_options_.WAL_size_limit_MB = 1;
  Init(nullptr /* clock_override */);

  // Use exact file sizes and cross the point where lexicographic order
  // differs from WAL number order. The two newest nonempty WALs fit exactly.
  for (size_t second_size : {kMiB / 4, kMiB, kMiB + 1}) {
    SCOPED_TRACE(second_size);
    uint64_t number = 999998;
    for (size_t size :
         {kMiB / 4, second_size, kMiB / 4, 3 * kMiB / 4, size_t{0}}) {
      ASSERT_OK(WriteStringToFile(env_.get(), std::string(size, 'x'),
                                  ArchivedLogFileName(dbname_, number++)));
    }
    Reopen();
    wal_manager_->PurgeObsoleteWALFiles();

    auto logs =
        ListSpecificFiles(env_.get(), ArchivalDirectory(dbname_), kWalFile);
    std::sort(logs.begin(), logs.end());
    EXPECT_EQ((std::vector<uint64_t>{1000000, 1000001}), logs);
  }
}

TEST_F(WalManagerTest, WALArchivalSizeLimitOverflow) {
  // This limit would wrap to zero if converted directly to uint64_t bytes.
  db_options_.WAL_size_limit_MB = uint64_t{1} << 44;
  Init(nullptr /* clock_override */);
  CreateArchiveLogs(1, 1);
  RollTheLog(true);

  wal_manager_->PurgeObsoleteWALFiles();

  // The size limit still enables empty WAL cleanup.
  ASSERT_EQ(
      std::vector<uint64_t>{1},
      ListSpecificFiles(env_.get(), ArchivalDirectory(dbname_), kWalFile));
}

TEST_F(WalManagerTest, WALArchivalSizeLimitDeleteFailure) {
  class FailFirstDeleteEnv : public EnvWrapper {
   public:
    using EnvWrapper::EnvWrapper;
    Status DeleteFile(const std::string& path) override {
      if (++attempts == 1) {
        return Status::IOError("Injected WAL deletion failure");
      }
      return target()->DeleteFile(path);
    }
    int attempts = 0;
  };

  db_options_.WAL_size_limit_MB = 1;
  Init(nullptr /* clock_override */);
  RollTheLog(true);
  Put("key", std::string(1024 * 1024, 'a'));
  CreateArchiveLogs(2, 1);

  FailFirstDeleteEnv failing_env(env_.get());
  ImmutableDBOptions options = db_options_;
  options.env = &failing_env;
  WalManager manager(options, env_options_, nullptr /* io_tracer */);
  manager.PurgeObsoleteWALFiles();

  ASSERT_EQ(1, failing_env.attempts);
  ASSERT_EQ(3, CountRecords(OpenWalIter(1).get()));
}

TEST_F(WalManagerTest, WALArchivalTtl) {
  db_options_.WAL_ttl_seconds = 1000;
  Init(nullptr /* clock_override */);

  // TEST : Create WalManager with a ttl and no size limit.
  // Create some archived log files and call PurgeObsoleteWALFiles().
  // Assert that files are not deleted
  // Reopen db with small ttl.
  // Assert that all archived logs was removed.

  std::string archive_dir = ArchivalDirectory(dbname_);
  CreateArchiveLogs(20, 5000);

  std::vector<uint64_t> log_files =
      ListSpecificFiles(env_.get(), archive_dir, kWalFile);
  ASSERT_GT(log_files.size(), 0U);

  db_options_.WAL_ttl_seconds = 1;
  env_->SleepForMicroseconds(3 * 1000 * 1000);
  Reopen();
  wal_manager_->PurgeObsoleteWALFiles();

  log_files = ListSpecificFiles(env_.get(), archive_dir, kWalFile);
  ASSERT_TRUE(log_files.empty());
}

TEST_F(WalManagerTest, WALArchivalTtlClockGoesBackwards) {
  // This test used to trigger an unsigned underflow bug, where WAL files were
  // incorrectly deleted when the system time moved backwards between writing
  // to a WAL and running `WalManager::PurgeObsoleteWALFiles()`.
  constexpr int kNumLogs = 5;
  constexpr int kEntriesPerLog = 100;

  db_options_.WAL_ttl_seconds = 86400;  // One day

  // Configure mock clock to lag one second behind system time. That way, the
  // WAL file's mtime will appear to be in the future when
  // `WalManager::PurgeObsoleteWALFiles()` runs.
  int64_t now_seconds;
  ASSERT_OK(env_->GetSystemClock()->GetCurrentTime(&now_seconds));
  auto mock_clock = std::make_shared<MockSystemClock>(env_->GetSystemClock());
  mock_clock->SetCurrentTime(static_cast<uint64_t>(now_seconds - 1));
  db_options_.clock = mock_clock.get();

  Init(mock_clock.get() /* clock */);

  CreateArchiveLogs(kNumLogs, kEntriesPerLog);

  const std::string archive_dir = ArchivalDirectory(dbname_);
  ASSERT_EQ(kNumLogs,
            ListSpecificFiles(env_.get(), archive_dir, kWalFile).size());

  wal_manager_->PurgeObsoleteWALFiles();

  // All files must still be present because TTL has not elapsed.
  ASSERT_EQ(kNumLogs,
            ListSpecificFiles(env_.get(), archive_dir, kWalFile).size());
}

TEST_F(WalManagerTest, WalIteratorMoveOverZeroFiles) {
  Init(nullptr /* clock_override */);
  RollTheLog(false);
  Put("key1", std::string(1024, 'a'));
  // Create a zero record WAL file.
  RollTheLog(false);
  RollTheLog(false);

  Put("key2", std::string(1024, 'a'));

  auto iter = OpenWalIter(0);
  ASSERT_EQ(2, CountRecords(iter.get()));
}

TEST_F(WalManagerTest, WalIteratorJustEmptyFile) {
  Init(nullptr /* clock_override */);
  RollTheLog(false);
  auto iter = OpenWalIter(0);
  // Check that an empty iterator is returned
  ASSERT_TRUE(!iter->Valid());
}

TEST_F(WalManagerTest, WalIteratorNewFileWhileScanning) {
  Init(nullptr /* clock_override */);
  CreateArchiveLogs(2, 100);
  auto iter = OpenWalIter(0);
  CreateArchiveLogs(1, 100);
  int i = 0;
  for (; iter->Valid(); iter->Next()) {
    i++;
  }
  ASSERT_EQ(i, 200);
  // A new log file was added after the iterator was created.
  // TryAgain indicates a new iterator is needed to fetch the new data
  ASSERT_TRUE(iter->status().IsTryAgain());

  iter = OpenWalIter(0);
  i = 0;
  for (; iter->Valid(); iter->Next()) {
    i++;
  }
  ASSERT_EQ(i, 300);
  ASSERT_TRUE(iter->status().ok());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
